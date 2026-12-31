# Job capsules

A job capsule is one run of one pipeline over one asset with one parameter set. It is a directory uploaded to the job capsules Dandiset (`001697`), and it holds everything needed to run, inspect and account for that run.

## Where a capsule lives

```text
derivatives/
├── jobs.tsv                           # one row per capsule (see Data model)
├── jobs.json                          # BIDS-style sidecar describing the jobs.tsv columns
├── paths.tsv                          # one row per asset path of each capsule
├── paths.json                         # BIDS-style sidecar describing the paths.tsv columns
├── issues_dump.json
├── issues_summary.json
└── dandisets-{first 3 digits}/
    └── dandiset-{dandiset_id}/
        └── {path of the asset, without .nwb}/
            └── pipeline-{pipeline}/
                └── job-{YYMMDD}{hash}/        # the capsule
                    ├── dataset_description.json
                    ├── code/
                    │   ├── submit.sh
                    │   ├── {parameters}.json
                    │   ├── submitted_date-YYYY+MM+DD_time-HH+MM+SS   # added when claimed
                    │   └── ...                                       # pipeline specific
                    ├── logs/
                    └── derivatives/                                  # added when Nextflow exits zero
```

For example, the capsule for `sub-mouse01/sub-mouse01_ecephys.nwb` in Dandiset `000409` might be:

```text
derivatives/dandisets-000/dandiset-000409/sub-mouse01/sub-mouse01_ecephys/pipeline-aind+ephys/job-260916a1b2c3/
```

The `dandisets-{first 3 digits}` level keeps any one directory from holding thousands of Dandisets.

### What each pipeline puts in a capsule

| Path | `aind+ephys` | `lfp` |
|---|---|---|
| `code/submit.sh` | Nextflow driver script | Apptainer script |
| `code/{parameters}.json` | The registered AIND parameter file | The registered LFP parameter file |
| `code/{config}.config` | The registered Nextflow config | Not used |
| `code/main_multi_backend.nf` or `code/main.nf` | Copy of the pipeline entry point at the capsule's release (`main.nf` from v1.5.0) | Not used |
| `code/process_versions.env` | Copy of the pipeline's pinned step versions (`capsule_versions.env` before release 1.4.1) | Not used |
| `logs/` | `nextflow.log`, `job-{id}_slurm.log`, Nextflow reports such as `timeline.html`, and from v1.5.0 the pipeline's `provenance.json`. After a failed run, its partial outputs under `logs/intermediate/` | `duct_*` resource usage, `job-{id}_slurm.log` |
| outputs | `derivatives/nwb/`, `derivatives/postprocessed/`, `derivatives/quality_control.json` and `derivatives/quality_control/{stream}/`, which holds the QC plots in one subfolder per stream. When the run publishes Figpack links, `derivatives/visualization/` also holds the `visualization/{recording}/` folders and `visualization_output.json`. Each tree is kept whole | `derivatives/nwb/{entities}_desc-lfp_ecephys.nwb` |

The LFP output keeps the BIDS entities of the source asset, such as `sub-` and `ses-`. Any `desc-` entity of the source gives way to `desc-lfp`, and the suffix is always `ecephys`. So `sub-01/sub-01_ses-a_desc-raw_ecephys.nwb` gives `sub-01_ses-a_desc-lfp_ecephys.nwb`. Capsules prepared before v0.12.21 named it `{asset}_desc-lfp`, with no `.nwb` suffix. Nothing in this repository reads the output by name, since any file under `derivatives/` marks a capsule successful, so both names still count.

## The job ID

The directory name is the job ID, `job-{YYMMDD}{hash}`.

- `YYMMDD` is the UTC date the capsule was prepared. It makes the name readable and separates re-attempts of one job across days.
- `hash` is the first six hex characters of an MD5 over the fields that identify the job. Those are the Dandiset ID, the asset's path and content ID, the pipeline and its version, and the parameters and config IDs.

For example:

| Job ID | What it is |
|---|---|
| `job-260916a1b2c3` | A job first prepared on 16 September 2026 |
| `job-260920a1b2c3` | The same job prepared again on 20 September, after the first capsule was archived |
| `job-260916a1b2c3-2` | The same job prepared a second time on 16 September |
| `job-2609167f04d9` | A different job prepared the same day, for example the same asset with other parameters |

The codebase version is left out on purpose. A job is the same logical job whichever release of this package formed it. That is how the queue decides a capsule already exists and must not be formed again.

Parameters and configs enter the hash by the MD5 of their contents rather than by their registry key. Two keys pointing at the same file therefore form the same job, and editing a file (and its registered checksum) forms a new one.

Two capsules can still share an ID when the same job is formed twice on the same day, for example by `jobs create --latest`. The second carries a `-2` suffix, the third `-3`, and so on. The queue reads through the suffix, so every spelling is recognised as the same job.

This job ID is the only capsule layout the package understands. Capsules prepared before it existed carry older names, and the queue does not see them until they are migrated.

## Provenance

The job ID alone does not say what was run. That is recorded in the capsule's `dataset_description.json`, under a `DandiCompute` key next to the standard BIDS fields.

```json
{
  "Name": "DANDI Compute: AIND Ephys pipeline output for Dandiset 000409",
  "BIDSVersion": "1.10",
  "DatasetType": "study",
  "GeneratedBy": [
    {"Name": "AIND Ephys Pipeline", "Version": "v1.2.4+<pipeline commit>", "CodeURL": "..."},
    {"Name": "DANDI Compute: Code", "Version": "v0.8.2+<codebase commit>", "CodeURL": "..."}
  ],
  "SourceDatasets": [{"URL": "https://dandiarchive.org/dandiset/000409/"}],
  "DandiCompute": {
    "job_id": "job-260916a1b2c3",
    "dandiset_id": "000409",
    "within_dandiset_path": "sub-mouse01/sub-mouse01_ecephys.nwb",
    "content_id": "048d1ee9-83b7-491f-8f02-1ca615b1d455",
    "pipeline": "aind+ephys",
    "version": "v1.2.4",
    "codebase": "v0.8.2",
    "params": "4e89ec7",
    "config": "7940dfd",
    "params_key": "default",
    "config_key": "default"
  }
}
```

`jobs refresh` reads this block back for every capsule to build `jobs.tsv`. Pipeline versions are written "BIDS-safe", with `-` replaced by `+`, so `v1.0.0-fixes` is recorded as `v1.0.0+fixes`.

## Lifecycle

A capsule's status is not stored in the capsule. It is derived each time the queue is read, from which of its files exist on the archive and, for a capsule with outputs, from its Nextflow `logs/trace.txt`. The checks run from the furthest point in the lifecycle backwards, so every capsule lands on exactly one status. `jobs refresh` records the result in the `status` column of `jobs.tsv`, which is the status the dashboard shows.

```mermaid
stateDiagram-v2
    direction LR
    [*] --> pending: prepared and uploaded<br/>(code/ exists)
    pending --> stalled: array task claims it<br/>(code/submitted_date-* uploaded)
    stalled --> failed: a log appears<br/>(logs/ holds a file)
    failed --> successful: outputs appear<br/>(derivatives/ exists, no failed step in trace.txt)
    pending --> [*]: clean --unsubmitted<br/>(deleted)
    pending --> archived: archive add --job ID
    stalled --> archived: archive add --job ID
    failed --> archived: archive add --job ID
    failed --> archived: archive copy, then archive prune
    archived --> [*]
    successful --> [*]
```

| Status | Observed on the archive | Meaning |
|---|---|---|
| `pending` | `code/` but no submitted marker | Formed and waiting for a dispatcher. |
| `stalled` | A `code/submitted*` marker, but no logs | Claimed by an array task, with no logs uploaded yet. Logs are uploaded when a run finishes, so a capsule sits here for its whole run. It also stays here if its task died before uploading anything. An AIND run cut short by its time limit or by preemption is requeued, up to six times, and stays here with its claim on the requeued task. Past that cap, or when stopped by `scancel`, it uploads its logs first, so it moves on to `failed`. |
| `failed` | Logs, but no `derivatives/`. Or `derivatives/` with a step in `logs/trace.txt` whose last attempt failed | Logs were uploaded without outputs. A run that uploads its logs part way through reads the same, and nothing on the archive tells the two apart, so they share one status. A capsule whose trace shows a failed step is failed even when it has outputs. Those outputs are partial, and were uploaded by runs from before the submission script checked Nextflow's exit status. Newer AIND runs keep their partial outputs under `logs/intermediate/` instead. |
| `successful` | `derivatives/`, and no failed step in `logs/trace.txt` | Every step ended done and the outputs were uploaded. |
| `unknown` | None of the above | Also the fallback for a status cell in `jobs.tsv` that is empty or unrecognised. |

`archived` is not a status. An archived capsule has moved to `001873`, where it keeps whichever status it had. Asking `archive add --job` to archive a capsule that is already in `001873` and no longer in `001697` is not an error. The capsule is reported as already archived and skipped. `archive copy` followed by `archive prune` reaches the same state in two steps, and deletes from `001697` only what is confirmed in `001873` (see [Setup](setup.md)).

### Failed steps

Each step of a Nextflow run is settled by its last attempt, on the same rule the dashboard applies to the same file. Rows of `trace.txt` that share a `name` are attempts of one step, or parallel instances of it, such as one per probe. A later row retries a failed one when it is that attempt's successor by `attempt`. Without attempts it is a retry when it was submitted after the failed attempt ended, and otherwise by `task_id` order alone. A step whose last attempt is `FAILED` or `ABORTED` fails the run. `COMPLETED` and `CACHED` are done.

The `failure_step` column of `jobs.tsv` lists the names of those steps, comma separated. It is filled in for every capsule whose trace shows a failed step, with or without outputs. `jobs refresh` downloads each trace once per refresh, keyed by its content ID.

### Timestamps

`jobs.tsv` records three timestamps, each read from the `dateModified` of an asset on the archive.

| Column | Taken from |
|---|---|
| `created_at` | `code/submit.sh` |
| `job_submission_time` | The earliest `code/submitted*` marker. A resubmitted capsule can carry several. |
| `job_completion_time` | The latest file under `logs/` |

`queue_wait_seconds` and `run_duration_seconds` are the differences between consecutive pairs. They are derived when the table is written and ignored when it is read back.

`process_wall_time_seconds` sums the duration of every process in the capsule's Nextflow `logs/timeline.html`. `jobs refresh` downloads each report to fill it in, and leaves it empty for a capsule with no readable report.

`claim` is the `{array job}_{task}` ID of the dispatch task that claimed a stalled capsule, read from its newest `code/submitted_date-*` marker. `jobs refresh` reads it for stalled capsules only. A reader can look that task up in the SLURM queue to tell a capsule that is still running from one whose task died before uploading anything. A task requeued after its time limit or a preemption keeps its ID, so its capsule reads as pending or running in the queue rather than lost.

## From preparation to results

```mermaid
sequenceDiagram
    autonumber
    participant Op as jobs create / prepare
    participant Proc as processing/prepare-job-*/
    participant DANDI as 001697
    participant Task as array task
    participant Run as submit.sh

    Op->>DANDI: list existing capsules under pipeline-{name}/
    alt a capsule with this hash exists
        Op-->>Op: skip (unless forced)
    else new job
        Op->>Proc: download 001697's dandiset.yaml only
        Op->>Proc: render code/submit.sh, copy params and config, write dataset_description.json
        Op->>DANDI: dandi upload the capsule directory
    end

    Task->>DANDI: dandi download --preserve-tree {capsule}/code/
    Task->>DANDI: upload code/submitted_date-* (claim)
    Task->>Run: bash code/submit.sh, tee to the capsule's SLURM log path
    Run->>Proc: run in and write to the preparation tree
    Run->>DANDI: dandi upload
    Run->>Proc: append the tree's name to processing/done.txt
```

The submission script refers to the preparation tree by absolute path. That tree, `processing/prepare-job-*/001697/{capsule}/`, is where the pipeline writes its intermediate results, logs and outputs, and where its closing `dandi upload` uploads them from. The copy an array task downloads is used only to read `submit.sh` and to claim the capsule. Preparation trees therefore have to outlive the capsule's run, and nothing removes them automatically. `processing/done.txt` lists the ones whose script ran to completion, including the closing upload. When that upload fails, the job fails and the outputs stay in the tree to be uploaded by hand.

## Formation rules

- A capsule is never formed twice. Before preparing, the code lists existing capsules under the asset's `pipeline-{name}/` directory in `001697` and stops if one has the same hash, whatever its date or status.
- `jobs create` additionally skips any asset whose `(pipeline, params, config, content_id)` already has a capsule of any pipeline version. New pipeline versions are only rolled out with `--latest`.
- `jobs create` takes assets one at a time and forms a capsule for each of the pipeline's parameter sets, all against the one config, before moving to the next asset. For `aind+ephys` the parameter sets are the spike sorters, so an asset gets its Kilosort 4, DARTsort and Lupin capsules together. `--params` narrows creation to one of them.
- `jobs create` forms at most a pipeline's `max_new_capsules_per_day` capsules per UTC day, counting the ones whose `created_at` already falls on that day. `lfp` is capped at 2.
- `jobs creatable` runs the same check without forming anything, also skipping content IDs that map to no Dandiset path, as creation does. It prints how many capsules creation would form and exits 0 when there are any, 1 when there are none and 2 when the check fails, so a crontab can gate creation on it: `dandicompute jobs creatable --silent && dandicompute jobs create ...`.
- New capsules always target the latest version available on the machine. For `aind+ephys` that is the highest `vX.Y.Z` tag in the local pipeline checkout. For `lfp` it is this package's own version, which also picks the container tag.
- An AIND parameter file declares the pipeline version it was written for. Preparation refuses a requested version in a different major series, or one older than the file's.
- An asset whose content ID is missing from the `content-id-to-usage-dandiset-path` cache is skipped with a warning. When a content ID is used at several paths, the first one listed is used.
- An asset is also skipped with a warning when its path holds anything but letters, digits, spaces, slashes and `._,()&#+~=-`, or has a component that is empty, `.`, `..` or starts with a dash. Every path on the archive passed this on 2026-12-26.

## An LFP capsule from generic-stamped-capsule

This is a demonstration, not the way capsules are formed today. [generic-stamped-capsule](https://github.com/CodyCBakerPhD/generic-stamped-capsule) forms, runs and records one STAMPED capsule from a TOML specification. `write_lfp_capsule_specification` writes that specification for one LFP job, with the asset's one-record manifest and the registered parameters file beside it. It needs the `capsule` extra (`pip install "dandi-compute-code[capsule]"`, Python 3.11 or later).

```bash
generic-stamped-capsule execute {directory}/capsule.toml --capsule {capsule}
```

The framework then takes over what the LFP submission template does for one run.

- It pulls the image and records its SHA-256 in the capsule, so every capsule of a version is known to have run the same image.
- It mints the asset as `sourcedata/{dandiset_id}/{path}`, a git-annex key whose content stays on S3. The run reads it from there, so it needs no mirror of the archive and no bind paths into it.
- It writes the same `code/submitted_date-*` claim marker, runs the pipeline under duct with `datalad containers-run`, and commits the outputs and logs with a record of the run that `datalad rerun` can repeat.
- It writes `dataset_description.json` with the same `DandiCompute` block, so the queue reads such a capsule as it reads any other.

What stays this repository's own is everything around one run.

- The registries of parameters and their checksums.
- The job ID, its hash and its `-2` suffixes.
- The queue, `jobs create` and the SLURM arrays that claim capsules.
- The upload to `001697`, including the removal of a failed run's partial output before it.

The asset reaches the image in one of two ways.

- By default it is mounted with datalad-fuse. Every byte the pipeline reads is fetched from S3 as it is read, through one Python process that serves the mount, on every run.
- With `download=True`, git-annex downloads it whole before the run and checks it against its SHA-256. The run then reads a local file, at the cost of holding the whole asset on disk.

On Dandiset `001849`'s `sourcedata/aind-sample.nwb` (580 MB) both ways took under a minute and wrote identical LFP. A recording of many gigabytes is where the two differ, and where the cluster's mirror is still the faster source.

Three things differ from a capsule formed by `jobs create`.

- The framework records `DatasetType` as `study`, where an LFP capsule from `jobs create` records `derivative`. It also adds its own `GeneratedBy` entries and a `StampedCapsule` block.
- It keeps outputs in git rather than in git-annex. That suits small files, but not NWB files of many gigabytes.
- The capsule is a DataLad dataset, so it also holds `.datalad/`, `.gitattributes` and a `sourcedata/` tree that `dandi upload` would have to skip.
