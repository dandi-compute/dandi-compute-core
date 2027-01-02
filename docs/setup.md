# Setup

DANDI Compute runs passively. Once it is installed and running, it finds qualifying assets, forms and dispatches job capsules, and reports on them without anyone driving it. This page covers installing it, and the commands for stepping in by hand when something needs attention.

## Installation

The orchestration side is a light install. It needs Python 3.10 or newer.

```bash
pip install git+https://github.com/dandi-compute/dandi-compute-core
```

On the cluster the package is installed editable from the `dandi-compute-core/` checkout inside the base directory (`{base}` below, see [Infrastructure](infrastructure.md)). Preparing a job records the commit of the checkout the package runs from, so it must be an editable install from a git checkout. The checkout's location and name do not matter.

```bash
cd {base}/dandi-compute-core
git pull
pip install -e .
```

The LFP pipeline's scientific stack (SpikeInterface, neuroconv, pynwb) is not part of this install. It lives in the LFP container. To reproduce that environment locally, install both projects:

```bash
pip install . ./src/dandi_compute_code/lfp_pipeline/envs
```

For development, the `dev`, `docs` and `schemas` dependency groups are available, and `all` pulls in every one of them:

```bash
pip install -e . --group all
```

## The command line

Everything is driven by the `dandicompute` command. Each command is a thin wrapper around a function in the public API, so see the [API reference](api/index.rst) for what each one does, and run any command with `--help` for its options.

## Stepping in by hand

Normal operation needs none of these. These commands are for debugging a single asset, rolling out a change, or cleaning up after failures.

### Process one asset by hand

Useful when debugging a single asset. Assets are addressed by content ID, or by Dandiset and path.

```bash
export DANDI_API_KEY=...

# Form the capsule and print the command that would submit it
dandicompute prepare aind --id 048d1ee9-83b7-491f-8f02-1ca615b1d455 --version v1.2.4

# Or address the asset by where it lives
dandicompute prepare aind --dandiset 000409 --dandipath sub-mouse01/sub-mouse01_ecephys.nwb --version v1.2.4

# Pick a registered parameter set and cluster config, and submit straight away
dandicompute prepare aind --id <content id> --version v1.2.4 --params no-motion --config default --submit
```

If a capsule already exists for that asset, parameter set, config and pipeline version, nothing is formed and the command says so. A capsule is never formed twice. Forming test capsules for the example asset, across every configured pipeline and parameter set, is one flag:

```bash
dandicompute prepare aind --test
```

### Keep the queue full

`jobs create` crosses every pipeline and parameter set in `pipeline_configs.json` with that pipeline's qualifying assets. Assets that already have a capsule for the combination are skipped. So are assets from a Dandiset the pipeline's `excluded_dandisets` lists (see [Configuration](data_model.md#configuration)). Each asset is given its capsules for every parameter set together, all with the one config, before the next asset is started. For `aind+ephys` that is one capsule per spike sorter.

```bash
dandicompute jobs create                     # every configured pipeline
dandicompute jobs create --pipeline lfp      # one pipeline
dandicompute jobs create --params lupin      # one parameter set, here the Lupin sorter
dandicompute jobs create --limit 20          # at most 20 new capsules
dandicompute jobs create --pipeline lfp --daily 5   # override one pipeline's daily cap
```

`--limit` samples round-robin across Dandisets, so a small limit spreads work over many datasets rather than exhausting the first one. Because an asset gets every parameter set before the next asset, a limit of 6 over three sorters covers two assets.

A pipeline may cap how many capsules it is given per UTC day with `max_new_capsules_per_day` in `pipeline_configs.json`. `lfp` is capped at 2, and `aind+ephys` has no daily cap. Capsules already created that day count against the cap. A capsule's creation time is when its `code/submit.sh` was uploaded, the `created_at` column of `jobs.tsv`. Running `jobs create` several times a day therefore never forms more than the cap in total. Assets are taken in the usual randomized round-robin order until the cap is reached. `--daily` overrides the cap for one run and requires `--pipeline`. `jobs creatable` applies the same cap, so a pipeline that has used up its day reports nothing to create. The cap applies to `--latest` too.

`--latest` deliberately ignores existing capsules and forms a new one for every qualifying asset against the newest local pipeline version. It is how a new pipeline release is rolled out over assets that were already processed.

### Run the queue

```bash
dandicompute jobs pending --silent && dandicompute jobs dispatch
```

`jobs dispatch` is safe to run repeatedly. A pipeline whose dispatcher is still on the cluster is skipped, so overlapping invocations never stack arrays. [Array dispatch](dispatch.md) explains the mechanism in full, including how array resources are sized.

```bash
dandicompute jobs dispatch --pipeline lfp --max 4   # one pipeline, overriding its limit
dandicompute jobs dispatch --jitter 0               # no random start delay
```

### Report on the queue

```bash
dandicompute jobs refresh       # jobs.tsv + paths.tsv in 001697 and 001873
dandicompute issues summarize   # issues_dump.json + issues_summary.json
dandicompute jobs coverage      # how many qualifying AIND assets are done, per Dandiset
```

The first two upload into the Dandiset's `derivatives/` directory, so the state of the queue can be browsed from the archive without cluster access. `jobs refresh` reads only from DANDI and uploads only the tables whose content changed, so it can run anywhere with `DANDI_API_KEY`, and as often as needed. Their formats are in [Data model](data_model.md). Aggregate figures, such as the number of capsules, the bytes processed or the total compute time, are sums over the columns of `jobs.tsv`.

`jobs coverage` prints its figures. It reads only public data, so it needs no `DANDI_API_KEY`, and it uploads nothing. `--output` also writes the figures to a [JSON file](data_model.md#coverage-report), and `--pipeline lfp` reports on the LFP pipeline. An asset counts as successful when any capsule of the pipeline succeeded for it, whatever its version, parameters or config. The column of each parameter set is narrower. It only counts capsules formed with the file the set's key points at now, so it starts over when a release points the key at a new file.

### Clear out failures

```bash
dandicompute archive add --job 260916a1b2c3                  # one capsule, by job ID
dandicompute archive add --job 260916a1b2c3,260917d4e5f6-2   # several, separated by commas
```

Capsules are archived only by job ID. Pick the ones to archive from the `job_id` and `status` columns of `jobs.tsv`. Give each ID without its `job-` prefix, as 12 hex characters with an optional `-N` counter. So the capsule `job-260916a1b2c3` is archived with `--job 260916a1b2c3`. An entry with the prefix, or in any other form, is rejected with every offending entry named. A job ID given to `--job` that is no longer in `001697` but is already in `001873` is reported as already archived and skipped. A job ID found in neither Dandiset is an error, and nothing is archived. The check happens before any capsule moves, so a typo never leaves a list half done. The archive's state is read only when some ID is missing from `001697`. Archiving preserves each capsule's path exactly and deletes it from the source only after the upload to the archive succeeds. The upload skips NWB validation, as the capsule's own upload did, so partial outputs of a failed run are archived too.

A capsule that fails to move is left in `001697` and the rest are still archived. The command then lists what moved and what failed, prints a `--job` command to retry the failures, and exits non-zero. The summary also lists any job IDs skipped as already archived. Rerunning the same `--job` list after a partial success is safe, since the moved capsules are skipped. A retry completes a capsule that an earlier attempt left half uploaded to the archive, in both Dandisets. Assets already there are skipped, the rest are uploaded, and only then is the source deleted. Once a failed capsule is archived, the next `jobs create` sees no capsule for that asset and forms a fresh one.

#### Retry failures after a release

A failed capsule keeps its asset from being given another one, even after a new pipeline version is out. `jobs retryable` lists the failed capsules that a newer version could get through, as the list `--job` takes.

```bash
dandicompute jobs retryable --pipeline lfp             # one pipeline
dandicompute jobs retryable --days 7                   # only capsules of the last week, instead of 30 days
```

It lists a capsule when it failed on an older version than new capsules would run now, and uses the parameters and config they would be given. A capsule with other parameters or another config does not stand in the way of a new one, so it is left out. So is one whose asset has another capsule that would remain. The command changes nothing.

Archiving the listed capsules does not start a retry by itself. It returns their assets to those `jobs create` picks from. `aind+ephys` has no daily cap, so its next run forms new capsules for all of them. `lfp` is capped at 2 capsules a day, picked at random from thousands of assets, so most of its failures wait for months.

Check that a listed `lfp` job is no longer running before archiving it. A preempted run uploads its logs, which reads as `failed`, while SLURM starts it again.

#### Copy, then prune

A faster, two-step alternative to `archive add` copies capsules into `001873` first and deletes them from `001697` only once the copy is confirmed.

```bash
dandicompute archive copy --job 260916a1b2c3,260917d4e5f6-2              # copy into 001873, 001697 untouched
dandicompute archive prune --job 260916a1b2c3,260917d4e5f6-2 --dry-run   # report what would be deleted, and why
dandicompute archive prune --job 260916a1b2c3,260917d4e5f6-2             # delete the confirmed capsules from 001697
```

Both take `--job` exactly as `archive add` does. Both read each capsule's assets from the live DANDI API, not from `assets.jsonld`, and handle capsules in parallel. `--workers` sets how many at once, 4 by default. A failure in one capsule never stops the others. Each prints a summary per capsule and exits non-zero when any capsule failed.

`archive copy` never modifies or deletes anything in `001697`. A blob asset is copied on the server. The new asset in `001873` reuses the same blob and the source's metadata, so nothing is downloaded. The server never lets one Dandiset reuse another's Zarr, so a Zarr asset is still downloaded and uploaded again. `001873`'s `dandiset.yaml` is read once per run for that, and only when there is a Zarr to copy. An asset already in `001873` at the same path with the same content is skipped. That is the same blob ID or digest, or for a Zarr the same checksum of a complete upload. An asset at the same path with other content is reported as a conflict and left alone. A rerun is therefore safe, and it completes a capsule left half moved by an earlier `archive add`.

`archive prune` only deletes from `001697`, and only what is confirmed in `001873`. Right before deleting, it reads both Dandisets from the live API. Every asset of the capsule in `001697` must have an asset in `001873` at the same path with identical content.

- A blob must have the same blob ID, or, if it was uploaded separately, the same SHA-256 or DANDI ETag digest.
- A Zarr must have the same checksum, and its upload to `001873` must be complete, not pending or ingesting.

If any asset fails the check, nothing of that capsule is deleted, and each failing asset is listed with the reason. Otherwise exactly the asset IDs that were checked are deleted. An asset added or replaced in `001697` after the check has a new ID, so it is never deleted, and the capsule is reported as failed so it can be pruned again. `--dry-run` runs every check and lists what would be deleted, without deleting anything. Giving the same Dandiset as source and target is refused.

Run `dandicompute jobs refresh` afterwards, as with `archive add`, to update both `jobs.tsv` tables.

To throw away capsules that were never claimed, for example after changing a parameter set, delete them instead of archiving:

```bash
dandicompute clean --unsubmitted
```

Each capsule's status is read from the live archive right before it is deleted, so one that was claimed in the meantime is kept. If the command fails part way through, run it again. It also deletes what is left of a capsule that was only partly deleted.

To clear capsules out of the failed runs archive itself, delete them by job ID, or by pipeline version:

```bash
dandicompute archive delete --job 260916a1b2c3,260917d4e5f6-2 --preview         # show the capsules and their provenance
dandicompute archive delete --job 260916a1b2c3,260917d4e5f6-2                   # delete them, if all are pending
dandicompute archive delete --job 260916a1b2c3 --force                          # delete it whatever its status
dandicompute archive delete --version v1.3.0 --pipeline aind+ephys --preview    # list every capsule of that pipeline's version
dandicompute archive delete --version v1.3.0 --pipeline aind+ephys              # delete them
```

The command only deletes from `001873`. Every capsule given to `--job` must be `pending`, so it was never claimed and holds no logs or outputs. If any is not, the command names each one with its status and deletes nothing. The status is read again from the live archive right before anything is deleted, so a capsule claimed in the meantime also stops the command. `--force` skips that check. An ID that is not in `001873` is skipped, so the same list can be run again after a failure part way through. A capsule that was only partly deleted may by then be `unknown`, and need `--force`. `--version` selects capsules of every status, including failed ones with logs. A version must always be paired with its pipeline, so one version number cannot clobber the capsules of every pipeline that shares it. The version is matched against the `version` column of its `jobs.tsv`, with or without the leading `v`. A version without build metadata, such as `v1.3.0`, also selects its builds, such as `v1.3.0+b268fd2`. `--preview` prints the provenance of each selected capsule (its job ID, status, source asset, pipeline, exact version, params, config and codebase) so you can check the selection before deleting. Run `dandicompute jobs refresh` afterwards so the archive's `jobs.tsv` drops the deleted capsules.

### Tidy the cluster

```bash
dandicompute clean --work              # empty work/ except its apptainer_cache/ and bazel/
dandicompute clean --dispatch          # remove dispatch directories with no live array
dandicompute clean --dispatch --age 6  # only those at least 6 hours old
```

## Using the Python API

Every command is a thin wrapper around the public API, so the same operations are available from Python.

```python
import dandi_compute_code.queue as queue

state = queue.PipelineQueue.from_dandi()      # the live queue, rebuilt from 001697
print(len(state), "capsules")
for capsule in state.failed + state.partial_success:
    print(capsule.job.job_id, capsule.job.within_dandiset_path)

queue.PipelineQueue.has_pending_jobs()       # same check as `jobs pending`
```

See the [API reference](api/index.rst) for every public function and class.
