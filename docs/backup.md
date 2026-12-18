# S3 backup

The cluster keeps a mirror of the DANDI S3 bucket on the project partitions, and every job capsule reads its input
blob from it. The code that keeps it, `dandi_compute_code.backup` and `dandicompute backup ...`, was
[simple-s3-backup](https://github.com/dandi/simple-s3-backup) until it became part of DANDI Compute; that
repository is archived and keeps the history.

Monitor current status on the Status page of [DANDI Compute](https://dandi-compute.github.io/dandi-compute-page/), or in the dashboard on [the `backup-status` branch of its global logs](https://github.com/dandi-compute/dandi-compute-global-logs/tree/backup-status).

See also https://github.com/dandi/s3invsync for a more complicated approach that may be necessary for handling large Zarr stores.



## Crontab

The jobs are scheduled by the crontab of
[dandi-compute-runner](https://github.com/dandi-compute/dandi-compute-runner/blob/main/launcher/crontab),
the only crontab installed on the cluster's login node. It submits each of them through
[`launcher/backup.sh`](https://github.com/dandi-compute/dandi-compute-runner/blob/main/launcher/backup.sh):

```bash
0 22 * * * /orcd/data/dandi/001/dandi-compute/dandi-compute-runner/launcher/backup.sh blobs > /dev/null 2>&1
#0 19 * * 0,3 /orcd/data/dandi/001/dandi-compute/dandi-compute-runner/launcher/backup.sh zarr > /dev/null 2>&1  # Zarr was disabled in May 2026
0 18 * * * /orcd/data/dandi/001/dandi-compute/dandi-compute-runner/launcher/backup.sh nonblobs > /dev/null 2>&1
0 6 * * * /orcd/data/dandi/001/dandi-compute/dandi-compute-runner/launcher/backup.sh dashboard > /dev/null 2>&1
0 10 * * * /orcd/data/dandi/001/dandi-compute/dandi-compute-runner/launcher/backup.sh checksums > /dev/null 2>&1
30 11 * * * /orcd/data/dandi/001/dandi-compute/dandi-compute-runner/launcher/backup.sh verify-blobs > /dev/null 2>&1
```

`backup.sh` names the jobs (`dc-Backup-Blobs`, `dc-Backup-Nonblobs`, `dc-Update-Backup-Dashboard`, `dc-Verify-Checksums`, `dc-Verify-Blobs`),
keeps the per-kind `flock` around `sbatch`, and records each submission in DANDI Compute's global logs. It
passes `--output` and `--error` itself, which take precedence over the `#SBATCH` ones in these scripts, so
each job's output goes to `/orcd/data/dandi/001/backup/logs/{job name}-{job ID}.log` (or
`{job name}-{array job}_{task}.log`). The runner's Check backup workflow emails when one of these jobs fails
or the blob mirror stops growing.

The SLURM scripts are in [`src/dandi_compute_code/backup/slurm/`](https://github.com/dandi-compute/dandi-compute-core/tree/main/src/dandi_compute_code/backup/slurm),
and run `dandicompute backup ...` from the shared environment `/orcd/data/dandi/001/environments/name-dandi+compute_env`.

The scripts are run from cron's environment, which sets neither `MODULEPATH` nor most other variables. Each
turns on `set -u` only after `module load` and `conda activate`, since the cluster's module scripts read
`MODULEPATH` and bash would otherwise stop the job at once.

`backup_blobs_batch_deployment.sh` runs each task of the blob array for up to 48 hours, the most
`mit_preemptable` allows. s5cmd downloads a blob into a temporary file and cannot resume it, so a task killed
at its time limit throws away the blobs it was still downloading, and the next run downloads them again from
zero; at 12 hours every task was killed at its limit, and a blob that never fitted in what was left of one
was never mirrored. The array runs at most 4 of its 16 tasks at once (`--array 0-15%4`), since all 16
downloading together saturated the shared bandwidth. The others wait and start as earlier ones finish, in
ascending order, so tasks 10-15 (partition 002) start last. Since `backup.sh` submits nothing while any task
of a job with the same name is pending or running, one array can now span four rounds of up to two days
each, and the next is submitted at the first 22:00 after the whole array ends. A task that
is preempted is requeued and starts again from its first prefix, also losing the downloads it had in flight,
which is now the main reason a large blob is downloaded more than once. A task waits up to 15 minutes for
its head's lock, which a task SLURM has just killed may still hold, and fails if it does not get it.

Each task decides what to copy itself. It lists each of its head's 256 prefixes in the bucket anonymously.
That takes about one request per 1000 blobs. It then compares the size of each listed blob with the mirror's
copy. Once all 256 prefixes are listed, the blobs the mirror lacks, or holds at another size, go to one
`s5cmd run`, which downloads 8 of them at once (`S5CMD_WORKERS`). A head the mirror already holds whole does
not start s5cmd at all. Until December 2026 each prefix had its own `s5cmd run`. With about one new blob per
prefix, a task then downloaded one blob at a time, at about 10 MB/s, and a large blob held up the rest of the
walk for hours. s5cmd still prints a `cp s3://... <path>` line
for each blob it copies, and still downloads into a temporary file. Until December 2026 the task ran
`s5cmd cp --if-size-differ` on each prefix instead. That sends a HEAD request for every blob in the bucket,
close to a million a day, to copy a few hundred. When a prefix cannot be listed, the task still copies that
prefix the old way.

The mirror holds public blobs only. An embargoed blob is listed to anyone, but the bucket refuses to let anyone
without credentials read it. So before copying, each blob is asked for anonymously with one HEAD request. A blob
the bucket refuses is printed as `[EMBARGOED]` and not copied. Every s5cmd call of the backup, the dashboard
and the checksum verification also runs with `--no-sign-request`. So none can read an embargoed blob either,
and none needs AWS credentials. The priority blob backup copies the same way. A blob released from its embargo
becomes readable and is copied at the next run.

`backup_priority_blobs_deployment.sh` runs `dandicompute backup priority-blobs`. It fetches the content IDs
that qualify for the AIND ephys pipeline and copies each one the mirror does not hold yet, to the path
`resolve_blob_path` expects. A new qualifying asset then does not wait for the blob array, which can take
two days to reach its prefix. It lists each missing blob by its key, one request each, and copies the
missing ones with one `s5cmd run`. Its copies go into the ledger of blob copies like the array's. It never
checks the size of a blob the mirror already holds. The blob array does that. It is meant to run every few
hours, for example with this line in the crontab of dandi-compute-runner and a `priority-blobs` kind in
`backup.sh`:

```bash
15 */4 * * * /orcd/data/dandi/001/dandi-compute/dandi-compute-runner/launcher/backup.sh priority-blobs > /dev/null 2>&1
```

`verify_blobs_backup_deployment.sh` runs `dandicompute backup verify-blobs` every morning at 11:30. It lists
directories only, so it can run while the blob array is still copying. It fails, and the Check backup
workflow emails its log's tail, when a blob head is missing from its assigned partition or misplaced on
another one. It only lists the top of each partition's `blobs/` directory, never the files. It deletes
nothing: see below to fix a misplaced head. It can also be run by hand:

```bash
dandicompute backup verify-blobs
```


## Partitions

[`src/dandi_compute_code/backup/partitions.json`](https://github.com/dandi-compute/dandi-compute-core/blob/main/src/dandi_compute_code/backup/partitions.json) is the single source of
truth for where the mirror is (`mirror_root`), its partitions, and which partition holds each blob head and
Zarr head (the first hex digit of the blob ID, or of the Zarr ID). A blob is mirrored at
`{mirror_root}/{partition}/s3dandiarchive/blobs/{id[0:3]}/{id[3:6]}/{id}`. The backup, `verify-blobs`,
`cleanup-misplaced-blobs`, `verify-checksums`, the dashboard and `resolve_blob_path` read it from the installed
package, and dandi-compute-page reads the same file from GitHub. To move a head, change it there, and nowhere else.
It also holds `not_in_bucket_grace_days`, how long `verify-checksums` keeps a mirrored blob that is no
longer in the bucket before deleting it, which `dandicompute backup pending-deletions` reads too.


## Dashboard

`dandicompute backup dashboard` writes a README to `/orcd/data/dandi/001/backup/status/`, which the runner publishes
every hour to [the `backup-status` branch of the global logs](https://github.com/dandi-compute/dandi-compute-global-logs/tree/backup-status)
(it was [dandi/backup-status](https://github.com/dandi/backup-status) until December 2026), and, beside it, `data/disk.json`, `data/content.json`, `data/blob_heads.json` and `data/checksums.json` (see
[Checksum Coverage](#checksum-coverage)). `data/blob_heads.json` is what each blob
head should take, from the bucket, and where it is, from directory listings only, so that nothing has to walk
the mirror's files to know it:

```json
{
  "updated": "2026-11-20T06:12:00-05:00",
  "partitions": {"001": {"size_bytes": 0, "used_bytes": 0}, "002": {"size_bytes": 0, "used_bytes": 0}},
  "heads": [
    {"head": "0", "partition": "001", "remote_bytes": 0, "remote_objects": 0,
     "subdirectories": {"001": 4096, "002": 0}}
  ]
}
```

- `updated`: when it was written, in ISO 8601 with the offset of America/New_York.
- `partitions`: each partition's size and used bytes, from `df`.
- `heads`: one entry per head, `0` to `f` in order: the partition `partitions.json` assigns it, the size
  and object count of `s3://dandiarchive/blobs/{head}*` from `s5cmd du`, and the number of `blobs/{head}??`
  directories on each partition. A head is misplaced when another partition has any of them, and missing
  when its assigned partition has none.

The bucket's `blobs/` is listed once, one head at a time, and its total in the Content table is the sum of
the heads. The mirror's `blobs/` is never walked, on either partition: the Content table gives it no local
figures (`—`), and the Blob Heads table reports what each head should take instead, with whether it is on its
assigned partition. Everything else in the bucket, on partition 001, is small and still measured file by file.
The figures are cached for the day in `/orcd/data/dandi/001/display_cache/`.


## Fixing blob heads stranded on the wrong partition

Before the 001/002 split, heads a-f were backed up into partition `001`; they now route to `002`,
but `s5cmd cp` never deletes, so the old a-f copies stay behind in `001`. `verify-blobs` reports
these as `MISPLACED`. To clean them up safely:

```bash
# 1. Make sure the correct partition holds the data (the nightly backup already does this):
dandicompute backup blobs <task_id>        # for the affected heads, or just let the array run

# 2. Preview what would be deleted (dry run - deletes nothing):
dandicompute backup cleanup-misplaced-blobs

# 3. Actually delete the misplaced copies:
dandicompute backup cleanup-misplaced-blobs --apply
```

The cleanup only deletes a misplaced sub-directory once the correct partition holds a byte-for-byte
complete copy, so no data is lost; anything not yet fully copied is reported and skipped.


## Verifying the content of the blob mirror

The blob backup copies a blob only when the mirror lacks it or holds it at another size (blobs never change
once uploaded, so a truncated copy is copied again): a copy of the right size with the wrong content is
never replaced. `verify-checksums` compares the content of every mirrored blob with its object in the
bucket, one head (first hex digit) at a time:

```bash
dandicompute backup verify-checksums <task_id>                   # 0-15, as for `dandicompute backup blobs`
dandicompute backup verify-checksums <task_id> --repair          # also copy each blob that does not match again
dandicompute backup verify-checksums <task_id> --rehash-older-than 30   # re-read every 30 days instead of 90
```

It lists the bucket anonymously for each blob's size and ETag. DANDI uploads every blob in parts of
64 MiB (larger for a file that would otherwise take 10,000 parts or more), so the ETag is the MD5 of the
parts' MD5s followed by `-{number of parts}`. The local copy's ETag is computed the same way and compared.
A blob whose ETag shows other parts than DANDI's is reported as unverifiable, since its part sizes are
unknown.

Computing an ETag reads the whole file, so it is cached beside the blob as `.{blob_id}.checksum`, which
holds the ETag and the date it was computed, in UTC, e.g.
`0123456789abcdef0123456789abcdef-3 2026-11-21T10:00:00+00:00`. The cache file is given the blob's
modification time when it is written, so a blob changed since is read again at the next run. A blob that
keeps its modification time is read again once its checksum is 90 days old (`--rehash-older-than DAYS`
changes that; `0` re-reads everything), which catches what the modification time does not show: damage
below the filesystem, or a write after which the modification time was restored (`touch -d`, `cp -p`,
`rsync -a`). A cache written before the date was stored holds the ETag alone. It is taken as computed on
the day a run first sees it and rewritten with that date, without reading the blob, so these come due 90
days later. Each cache is one more file next to each blob, which doubles the file count of the blob
directories. The dashboard and `cleanup-misplaced-blobs` skip them.

Each run first lists the whole head, in the bucket and on the mirror, and checks every blob it can without
reading it: from its cached checksum, or because its size is wrong. Then it reads the others, in this order:
blobs never read or changed since, then those whose checksum is overdue, oldest first. When there is more to
read than a run gets through, the overdue ones wait, the longest-unread first, and new blobs are never held
up behind them; the cycle simply stretches to what the job can read. The run's summary says how much it
read and how fast (both while reading and over the whole run), how many blobs were never read and how many
overdue (with their size and the oldest date), how many of these it read and how many are still overdue,
and how fast the head would need to be read to read all of it once every interval. The same figures, so far,
are printed every 10 minutes while it reads. A SIGTERM, which SLURM sends at the time limit or on
preemption, stops the run between two reads or within one; it prints its summary, then dies of that signal.

A copy that does not match is deleted, with its cached checksum. The blob backup copies a missing blob
whatever its conditions, so the next one copies it afresh.

A file changed in the last hour may still be being written by the backup, so it is left for the next run.
The command also reports the blobs not mirrored yet and those mirrored but no longer in the bucket. It
exits 1 when part of the bucket could not be listed or a copy that does not match could be neither deleted
nor repaired, otherwise 3 when it deleted a copy that does not match (DANDI Compute's Check backup workflow
reports that exit code as a checksum mismatch, with the blobs named in the log's `[MISMATCH DELETED]` lines), and
otherwise 0.

Every mismatch is also recorded for good in the ledger `/orcd/data/dandi/001/backup/checksum_mismatches.tsv`,
one tab-separated line per event: `time`, `event`, `key`, `path`, `observed`, `expected` and `job` (the
SLURM job, `{array job}_{task}`, whose log has the rest, or `manual`). The events are `etag-mismatch` and
`size-mismatch` when a blob is found not to match, `deleted` or `delete-failed` when its copy is deleted for
the blob backup to copy again, `repaired` or `repair-failed` after `--repair` copies it again, and `resolved`
when a later run finds it matching without that, the backup having copied it again. A mismatch still
unresolved is not recorded again by the runs that find it unchanged, but its copy is deleted, and
`deleted` recorded, every time. The ledger is never
pruned; DANDI Compute's runner publishes it to the `checksum-mismatches` branch of
[its global logs](https://github.com/dandi-compute/dandi-compute-global-logs/blob/checksum-mismatches/checksum-mismatches.tsv).

`verify_checksums_batch_deployment.sh` runs it as a 16-task array, 4 tasks at a time. The first run reads
the whole mirror, which takes longer than the 12-hour limit, but a task that times out or is preempted
keeps what it has cached and the next day's run carries on from there. A task that finds the previous
day's task for its head still running leaves the head to it.

Reading the whole mirror, about 1.34 PB, once every 90 days is about 15 TB a day, or 170 MB/s around the
clock. Whether the job keeps up shows in its summaries: while the number still overdue at the end of each
task stays near 0, it does; while it grows, the job reads each blob less often than every 90 days, and
needs more tasks at once, longer ones, or a longer interval.

### Checksum Coverage

When it ends, also when SLURM stops it, each task writes how much of its head has a current checksum to
`/orcd/data/dandi/001/backup/checksum_coverage/{head}.json`. A blob is current when it matched the bucket by
a checksum computed in the last 90 days. The record also counts the blobs the task left never read or
overdue, with their size, the unverifiable blobs, the mismatches, and the date of the oldest checksum. It
comes from what the task already counts, so nothing else walks the mirror.

The dashboard gathers the sixteen records into `data/checksums.json` and its Checksum Coverage table, a row
per head and a total. A head whose last run ended more than 7 days ago, or that has no record, is flagged.
The Check backup email gives the total on one line, for example
`Checksums: 86% current (712 TB/820 TB) · 1.2 TB never read · 30 TB overdue · oldest 2026-08-01`. That line
warns only when a head is flagged.

### Blobs no longer in the bucket

Mirrored files missing from a fully listed prefix are handled in one of two ways:

- **Partial downloads** (a blob's UUID followed by 1-10 digits) are temporary files that s5cmd leaves
  behind when SLURM kills a backup task. They are removed once unchanged for a day.
- **Blobs deleted from the archive** are kept for 183 days (about 6 months) from when they were first
  found missing, then deleted with their cached checksum. A blob back in the bucket before then is
  forgotten.

The record of the latter is `/orcd/data/dandi/001/backup/not_in_bucket.tsv` (`time`, `event`, `key`,
`path`, `job`; events `missing`, `reappeared`, `deleted`, `gone`), published to the `not-in-bucket` branch of
[DANDI Compute's global logs](https://github.com/dandi-compute/dandi-compute-global-logs/blob/not-in-bucket/not-in-bucket.tsv).

## Blobs waiting to be deleted

`dandicompute backup pending-deletions` summarizes the blobs the record says are waiting to be deleted, for
the runner's disk usage snapshot: how many each partition holds, their size and share of its used space, and
how long they have left. With `--list-to DIR` it also writes their list, soonest first, to
`DIR/blobs-not-in-bucket.tsv`, and with `--cache FILE` it keeps their sizes until the record changes. With
`--overdue DAYS` it only checks that none is more than that many days past its deletion date, and exits 1 when
one is, which the runner's Check backup workflow emails about.
Until a blob is first found missing from the bucket the record does not exist, and the check reports that
nothing is pending and exits 0, but it still exits 2 when the record's directory is missing.

## Evicting blobs

The bucket outgrows the cluster. Heads 0–9 alone hold about 93% of partition 001. So the mirror keeps the blobs
that are used and lets the rest go ([#431](https://github.com/dandi-compute/dandi-compute-core/issues/431)).

### Policy

Each partition is kept at 90% of its disk. When a partition passes 92%, blobs are evicted until it is back at 90%.
The blobs evicted first are the largest, the least used and have been around the longest. In order:

1. **New blobs get in for free.** A blob uploaded in the last 6 months (182 days, `--grace`) is kept whatever its
   use.
2. **Small blobs get in for free.** A blob under 1 GB (`--small`) is kept whatever its use. Such blobs are about
   nine in ten blobs of the bucket but 6% of its bytes, about 90 TB.
3. **Every other blob gets a score, and the highest scores are evicted first.** The score is

   ```
   score = size in GB × age in years / (1 + accesses)
   ```

   Its accesses are how many times its asset was downloaded or viewed, over all the history
   dandi/access-summaries holds, back to 2021. So doubling a blob's size or its age doubles its score, and a
   blob accessed 9 times scores a tenth of one never accessed.

The blobs are kept from the lowest score up until the room for blobs is spent. A mirrored blob outside it is
evicted, highest score first. A blob not mirrored yet is never copied.

### Why this score

The score weighs what a blob costs against what it gives back. A blob costs more the bigger it is and the longer
it has sat on disk. It gives back each time someone downloads or views it. A high score means a lot of disk for
little use, so those blobs go first.

For example, a 100 GB blob uploaded 4 years ago and never accessed scores 100 × 4 / 1 = 400. The same blob
accessed 99 times scores 100 × 4 / 100 = 4, so it stays far longer. The `+ 1` is there so that a blob never
accessed still gets a score, and those blobs are then ranked by size and age alone.

It was checked against a sample of the bucket in December 2026: 12,812 blobs (19.1 TB, about 1.3% of the bucket),
of which 664 (13.2 TB) are old and large enough to be scored.

- **The scores spread widely and rarely tie.** They span about five orders of magnitude, from 0.003 to 800, with a
  median near 1. 663 of the 664 scores are distinct, so the order is decided by the data and not by ties.
- **Accesses decide most of the order.** The rank correlation of the score is 0.82 with fewer accesses, 0.31 with
  age and 0.26 with size. Size and age order the blobs that are used alike.
- **The first blobs to go are large, old and never accessed.** About 31% of the scored bytes were never accessed.
  Nearly all of them (251 of 253 blobs, 4.0 of 4.1 TB) are tied to no asset path in either dandi-cache
  mapping. Of those, 186 (3.0 TB, a median 5.2 years old) are public and in none of the archive's 2,044
  readable version manifests, drafts and published versions alike. So no version of any Dandiset uses them. The
  other 65 (1.0 TB) cannot be read anonymously, so they are most likely in embargoed Dandisets, whose use the
  summaries cannot count either.
  Evicting the top 5%, 10% or 20% of the scored bytes takes 6, 13 and 33 blobs, with a median size of 80 to 118 GB
  and a median age of 5 years. None of them was ever accessed. Bringing partition 001 from 93% to 90% takes about
  5% of its scored bytes.
- **The exact form matters little where the cut falls.** Weighting the accesses by their square root or their
  square instead evicts the same bytes up to the top 10%, and 82% to 100% of them at the top 25%. Leaving age out keeps 58% to 69% of them, all still
  never accessed. Counting accesses per GB rather than per blob would instead evict blobs used up to 311 times,
  since it penalizes large files that are downloaded regularly. So accesses are counted per blob.

### How it works

`dandicompute backup evict` (run every day at 20:00 by `slurm/evict_blobs_deployment.sh`) applies the policy to
every blob of each partition's heads, mirrored or not. The accesses are the `number_of_downloads` and
`number_of_views` of each Dandiset's `by_asset.tsv` in
[dandi/access-summaries](https://github.com/dandi/access-summaries). A count withheld as `<50` counts as 25. A few
Dandisets' tables have no counts, and an asset of theirs that sent any bytes counts as accessed once. Assets are
joined to blobs through
[dandi-cache/content-id-to-usage-dandiset-path](https://github.com/dandi-cache/content-id-to-usage-dandiset-path).
The summaries count accesses by path, so a path's accesses go to its newest blob, not to the older versions of
the asset. If fewer than 100,000 assets were ever accessed, the download likely went wrong. Then it stops and
plans nothing.

The room for blobs is the target (`--target`, 90%) of the partition, less what else it holds (mostly the Nextflow
cache). The ranking is strict. Once a blob does not fit, no blob ranked below it is kept, even a smaller one.

An embargoed blob is never copied (see the blob backup above), so it takes none of that room. Each blob not
mirrored is asked for anonymously with one HEAD request, 16 at a time. Those the bucket refuses are left out of
the plan, and each partition's totals count them separately.

The plan replaces `/orcd/data/dandi/001/backup/eviction_plan.tsv`, a line per blob to evict or skip with its
partition, size, upload time, accesses and score. The blob backup copies none of them. A prefix it cannot
list is copied whole only when the plan holds none of its blobs. A blob a later plan no longer lists, because it
is used again, is copied back.

Then, on each partition over the trigger (`--trigger`, 92%), it deletes the blobs to evict, highest score first,
until the partition is at the target. Each deletion takes the blob's cached checksum too, and is appended to
`/orcd/data/dandi/001/backup/evicted.tsv` (`time event key path size job`). A blob whose copy is gone, or is
not of the planned size, is left alone. The report of blob copies explains a copy that follows an eviction as
`evicted {time}`.

`--dry` writes the plan to `eviction_plan.dry-run.tsv` beside the real one instead, and deletes nothing.

## The ledger of blob copies

The blob backup copies a blob only when the mirror has no copy of the bucket's size, so each blob should be
copied once, ever. As it copies, `dandicompute backup blobs` records each blob s5cmd reports copying in
`/orcd/data/dandi/001/backup/blob_copies.tsv`, which is never pruned, one tab-separated line per copy:

| Column | What it holds |
|---|---|
| `copied_after`, `copied_before` | When it was copied, in UTC: when the backup found the blob missing, and the moment s5cmd reported it |
| `key` | The blob's key in the bucket, `blobs/...` |
| `job` | The SLURM array job and task, `{array job}_{task}`, or `manual` |
| `size` | The size of the local copy once copied, empty when it could not be read |
| `source` | `live` when recorded as it was made, `log` when recovered from a task's log |

A blob array task finds a blob missing when it starts listing the blob's prefix, and the priority blob backup
when it starts checking the blob. Each copies only once it has checked everything, maybe hours later. Copies
recorded before 0.13.20, and those of a prefix that could not be listed, start at the s5cmd command instead.

The tasks of every head append to it under a lock. The copies made before the backup recorded them itself are
recovered from the task logs still on the cluster (30 days of them) by `dandicompute backup copies backfill`,
which adds only the copies the ledger does not hold yet for the same job, so it can be run again safely. Such a
copy's time is between its task's start and its log's last change.

`dandicompute backup copies report [--days 3] [--repeats FILE]` orders each blob's copies and explains every
copy after the first by what happened in between:

- `checksum-deleted {time}`: `verify-checksums` deleted the copy before as not matching the bucket (a
  `deleted` event of the checksum mismatch ledger).
- `not-in-bucket-deleted {time}` or `not-in-bucket-gone {time}`: the copy before was deleted, or went, from
  the mirror as no longer in the bucket, and the blob came back.
- `size-changed {before} {now}`: the copy before had another size, so the blob changed in the bucket.
- `priority-race {job}`: the priority blob backup (job `{job}`) and a task of the blob array copied it at
  overlapping times, from finding it missing to copying it. Each found the blob missing before the other's
  copy was in place. The priority backup
  runs while the array does by design, so this is expected now and then.
- `unexplained`: none of those.

It says how many blobs were copied ever and in the window, and how many more than once, with examples, and
exits 1 when a copy in the window is unexplained. With `--repeats FILE` it also writes every later copy, with
the copy before it and its explanation, to that file, which the runner publishes to the `blob-copy-repeats`
branch of [its global logs](https://github.com/dandi-compute/dandi-compute-global-logs/blob/blob-copy-repeats/blob-copy-repeats.tsv).
The runner's Check backup workflow runs it every day and emails when it fails.

## The Check backup email

The runner's Check backup workflow emails when one of its checks fails. `dandicompute backup check-email`
composes that email from the workflow's `needs` context, given as JSON on standard input or with `--needs`.
Each check hands over what it found as tab-separated records. The subject is the verdict, and the body has a
line per check, problems first, then the details of what failed or warned. With `--output` it also appends
the subject and body to a GitHub Actions output file. What each line means is in the runner's README, under
[Reading the Check backup email](https://github.com/dandi-compute/dandi-compute-runner#reading-the-check-backup-email).

```bash
dandicompute backup check-email --needs tests/dandi_compute_code/backup/check_email/2026-12-05.json
```
