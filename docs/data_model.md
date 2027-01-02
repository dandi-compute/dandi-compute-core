# Data model

This page maps the structures the package reads, writes and passes around, and how they relate. The authoritative definitions are the LinkML schemas under `src/dandi_compute_code/schemas/`. The diagrams here follow them field for field.

## How it fits together

```mermaid
erDiagram
    PIPELINES_CONFIG ||--|{ PIPELINE : "declares"
    PIPELINE ||--o{ ASSET_OVERRIDE : "overrides"
    PIPELINE ||--o| DISPATCH : "limits"
    PIPELINE ||--o{ PARAMS_DISPATCH : "dispatches apart"
    PIPELINE }o--o{ REGISTRY_ENTRY : "forms capsules for params"
    REGISTRY ||--|{ REGISTRY_ENTRY : "maps key to file"
    JOB_CAPSULE }o--|| PIPELINE : "runs"
    JOB_CAPSULE }o--|| REGISTRY_ENTRY : "params and config, by MD5"
    JOB_CAPSULE }o--o| SOURCE_ASSET : "processes (content_id)"
    JOB_CAPSULE ||--o{ PATH_ENTRY : "uploads"
    DISPATCH_RESULT ||--o{ DISPATCHED_ARRAY : "submits"
    DISPATCHED_ARRAY }o--|| CAPSULE_RESOURCES : "sized by"
    DISPATCHED_ARRAY ||--|{ JOB_CAPSULE : "runs (manifest)"
    ASSETS_JSONLD ||--|{ SOURCE_ASSET : "indexes"
```

Read it in three layers.

- **Configuration** is packaged with the code. `pipeline_configs.json` names the pipelines and their parameter sets, and each pipeline's registries pin those names to checksummed files.
- **Job state** lives on the archive. Each capsule is a `jobs.tsv` row and a set of `paths.tsv` rows, rebuilt from `assets.jsonld` on demand.
- **Dispatch records** are produced by `jobs dispatch` and kept under the base directory's `processing/derivatives/logs/`.

## Configuration

```mermaid
erDiagram
    PIPELINES_CONFIG {
        map pipelines "name to Pipeline"
    }
    PIPELINE {
        string name PK "e.g. aind+ephys, lfp"
        string_list params "registry keys to form capsules for"
        int max_new_capsules_per_day "creation cap per UTC day, none if omitted"
    }
    ASSET_OVERRIDE {
        string asset_id PK "content ID"
        string override "null means skip the asset"
    }
    EXCLUDED_DANDISET {
        string dandiset_id PK "six digits"
        string reason "usually an issue URL"
    }
    DISPATCH {
        int max_concurrent "SLURM %n throttle, default 2"
        int max_array_tasks "capsules per array, default 500, null for no cap"
    }
    PARAMS_DISPATCH {
        string params PK "registry key, e.g. lupin"
        int max_concurrent "this parameter set's own throttle"
        int max_array_tasks "falls back to the pipeline's"
    }
    REGISTRY {
        map entries "key to RegistryEntry"
    }
    REGISTRY_ENTRY {
        string key PK "e.g. default, no-motion"
        string path "file under params/ or configs/"
        string md5 "full checksum the file must match"
        string description "optional"
    }
    PIPELINES_CONFIG ||--|{ PIPELINE : ""
    PIPELINE ||--o{ ASSET_OVERRIDE : ""
    PIPELINE ||--o{ EXCLUDED_DANDISET : ""
    PIPELINE ||--o| DISPATCH : ""
    PIPELINE ||--o{ PARAMS_DISPATCH : ""
    REGISTRY ||--|{ REGISTRY_ENTRY : ""
    PIPELINE }o--o{ REGISTRY_ENTRY : "params keys"
```

`asset_overrides` is validated when the configuration loads, but capsule formation does not consult it yet. An asset listed there with a null override is still processed.

`max_new_capsules_per_day` caps how many capsules `jobs create` forms for the pipeline per UTC day. `lfp` is capped at 2. A pipeline that omits it has no daily cap. See [Keep the queue full](setup.md#keep-the-queue-full).

`excluded_dandisets` lists Dandisets whose data a pipeline cannot process. Each entry maps a Dandiset ID to the reason, usually the URL of the issue that reports the problem. A qualifying asset used in a listed Dandiset gets no capsules from `jobs create`. Content IDs requested explicitly are not filtered. Dandisets 000897 and 001275 are excluded from both pipelines, because their raw ElectricalSeries hold int16 bytes in a float64 dataset ([qualifying-aind-content-ids#84](https://github.com/dandi-cache/qualifying-aind-content-ids/issues/84)).

`params` lists the parameter sets each asset is given a capsule for. For `aind+ephys` those are one per spike sorter: `default` (Kilosort 4), `dartsort` and `lupin`. `params_dispatch` names the ones run by a dispatcher of their own, which is how `lupin`, a CPU sorter, runs more capsules at once than the GPU sorters. See [Array dispatch](dispatch.md).

The registries in use are:

| Registry file | Maps keys to | Used by |
|---|---|---|
| `aind_ephys_pipeline/registries/registered_params.json` | `aind_ephys_pipeline/params/*.json` | `--params`, `pipeline_configs.json` |
| `aind_ephys_pipeline/registries/registered_configs.json` | `aind_ephys_pipeline/configs/*.config` | `--config` |
| `lfp_pipeline/registries/registered_params.json` | `lfp_pipeline/params/*.json` | `pipeline_configs.json`, `python -m dandi_compute_code.lfp_pipeline --params` |

Several keys may point at one file, which is how `default` tracks the current recommendation while versioned keys such as `deterministic-v1.2.4` stay fixed. Because a capsule records the file's MD5 prefix rather than its key, re-pointing `default` at a new file forms new capsules, while adding an alias for an existing file does not.

## Job state

```mermaid
erDiagram
    JOB_CAPSULE {
        string job_id PK "job-YYMMDDhash[-n]"
        string dandiset_id "six digits"
        string within_dandiset_path "source asset path"
        string pipeline
        string version "pipeline release, BIDS-safe"
        string params "MD5[:7] of the params file"
        string config "MD5[:7] of the config, empty for LFP"
        string codebase "this package's version"
        string content_id FK "null if unresolved"
        int asset_size_bytes "null if unresolved"
        enum status "pending, stalled, failed, partial_success, successful, unknown"
        string failure_step "failed steps in logs/trace.txt, null if none"
        datetime created_at
        datetime job_submission_time
        datetime job_completion_time
        int queue_wait_seconds "derived"
        int run_duration_seconds "derived"
        int process_wall_time_seconds "summed from logs/timeline.html"
        string claim "array task that claimed a stalled capsule"
    }
    PATH_ENTRY {
        string job_id FK
        string path "relative to the Dandiset root"
        string content_id "of the asset at path"
    }
    SOURCE_ASSET {
        string path PK "within its Dandiset"
        string content_id
        int content_size
        datetime date_modified
    }
    JOB_CAPSULE ||--o{ PATH_ENTRY : "dataset description, outputs, logs"
    JOB_CAPSULE }o--o| SOURCE_ASSET : "content_id"
```

`JOB_CAPSULE` is one row of `derivatives/jobs.tsv`, in the column order shown. In code it is a {class}`~dandi_compute_code.queue.JobCapsule` wrapping the immutable identity fields of a {class}`~dandi_compute_code.queue.JobInfo`, and a {class}`~dandi_compute_code.queue.PipelineQueue` is the list of them.

`PATH_ENTRY` is one row of `derivatives/paths.tsv`. Paths are kept out of `jobs.tsv` so that table stays narrow enough to browse. Where a path sits beneath the capsule says what it is:

| Path under the capsule | Held in the `JobCapsule` field |
|---|---|
| `dataset_description.json` | `dataset_description_path` |
| `derivatives/...` | `output_paths` |
| `logs/...` | `log_paths` |

Each table is accompanied by a BIDS-style JSON sidecar, `derivatives/jobs.json` and `derivatives/paths.json`. The sidecar gives every column its `Description`, read from the job capsule LinkML schema. It also lists the permissible `status` values as `Levels` and the `Units` of the size and duration columns.

`content_id` and `asset_size_bytes` describe the *source* asset. `content_id` is the one recorded in the capsule's provenance, since a content ID never changes while a path in a draft Dandiset can be renamed or overwritten. `asset_size_bytes` is looked up by that content ID in the source Dandiset's own `assets.jsonld`, so a renamed source still resolves. Content that is no longer in the draft at all is still in the archive's blob store, which gives its size. A capsule whose provenance records no content ID falls back to the asset at `within_dandiset_path`, and both fields are left null with a warning when that path no longer exists.

### Example rows

`jobs.tsv`:

```text
job_id              dandiset_id  within_dandiset_path                  pipeline    version  params   config   codebase  content_id                            asset_size_bytes  status      failure_step  created_at            job_submission_time   job_completion_time   queue_wait_seconds  run_duration_seconds  process_wall_time_seconds  claim
job-260916a1b2c3    000409       sub-mouse01/sub-mouse01_ecephys.nwb   aind+ephys  v1.2.4   4e89ec7  7940dfd  v0.8.2    048d1ee9-83b7-491f-8f02-1ca615b1d455  1073741824        successful                2026-09-16T10:02:11Z  2026-09-16T10:15:40Z  2026-09-16T14:48:02Z  809                 16342                 51234
```

`paths.tsv`:

```text
job_id              path                                                                          content_id
job-260916a1b2c3    derivatives/dandisets-000/dandiset-000409/.../job-260916a1b2c3/dataset_description.json   <content id>
job-260916a1b2c3    derivatives/dandisets-000/dandiset-000409/.../job-260916a1b2c3/derivatives/nwb/...        <content id>
job-260916a1b2c3    derivatives/dandisets-000/dandiset-000409/.../job-260916a1b2c3/logs/nextflow.log          <content id>
```

## The archive index

Every query about job state starts from a Dandiset's `assets.jsonld`, fetched from `https://dandiarchive.s3.amazonaws.com/dandisets/{dandiset_id}/draft/assets.jsonld`. It is indexed two ways, since the queue looks assets up both by where they live and by what they contain.

```mermaid
erDiagram
    ASSETS_JSONLD_METADATA {
        map path_to_asset_metadata "path to AssetMetadata"
        map content_id_to_asset "content ID to raw AssetRecord"
    }
    ASSET_METADATA {
        string path PK
        datetime date_modified
        int content_size
        string content_id "last segment of the blob or zarr contentUrl"
    }
    ASSET_RECORD {
        string path
        string contentSize
        string dateModified
        string_list contentUrl
        any other "every other field, passed through"
    }
    ASSETS_JSONLD_METADATA ||--|{ ASSET_METADATA : "by path"
    ASSETS_JSONLD_METADATA ||--|{ ASSET_RECORD : "by content ID"
    ASSET_METADATA ||--|| ASSET_RECORD : "same asset"
```

The raw records are kept whole so that callers can reach a field the index does not model. For example, reading a capsule's `submit.sh` or `dataset_description.json` back uses the record's `contentUrl`, with no download of the Dandiset.

## Dispatch records

```mermaid
erDiagram
    DISPATCH_CONFIG {
        string pipeline PK
        string params_key "null for the pipeline's own dispatcher"
        int max_concurrent
        int max_array_tasks
        string memory "template fallback"
        int cpus_per_task "template fallback"
        string partition "template fallback"
        string time_limit "template fallback"
    }
    DISPATCH_RESULT {
        string pipeline
        string params_key "null for the pipeline's own dispatcher"
        enum status "dispatched, no-pending, dispatcher-active"
        string_list active_job_ids "when dispatcher-active"
        string dispatch_directory
        string log_directory
    }
    DISPATCHED_ARRAY {
        string array_job_id PK
        int task_count
        int max_concurrent "this array's share of the limit"
        string manifest_file_path
        string script_file_path
    }
    CAPSULE_RESOURCES {
        string memory "e.g. 16GB"
        int cpus_per_task
        string partition
        string time_limit "e.g. 48:00:00"
    }
    DISPATCH_CONFIG ||--o{ DISPATCH_RESULT : "configures"
    DISPATCH_RESULT ||--o{ DISPATCHED_ARRAY : "one per resource group"
    DISPATCHED_ARRAY }o--|| CAPSULE_RESOURCES : "requests"
```

`DispatchConfig` extends `CapsuleResources`. Its resource fields are read from the pipeline's packaged submission template, and only apply to a capsule whose own `submit.sh` cannot be read back. A pipeline has one `DispatchConfig` of its own and one more per parameter set in its `params_dispatch`, each producing its own `DispatchResult`. [Array dispatch](dispatch.md) covers how capsules are grouped and how the limit is shared across arrays.

## Reports uploaded to the archive

Besides the two tables, two JSON reports are written into `001697`'s `derivatives/`. Each is rebuilt from scratch when its command runs.

There is no separate statistics report. Every aggregate is a sum or count over `jobs.tsv`, except for the [coverage](#coverage-report). The number of capsules is its row count, the bytes processed are the `asset_size_bytes` of its `successful` rows, and the total compute time is the sum of `process_wall_time_seconds`.

`issues_dump.json`, from `dandicompute issues dump`:

```json
{
  "generated_at": "2026-09-23T03:05:40+00:00",
  "capsule_count": 1,
  "records": [
    {
      "capsule_path": "derivatives/dandisets-000/dandiset-000409/.../job-260916a1b2c3",
      "nextflow_log": "derivatives/.../job-260916a1b2c3/logs/nextflow.log",
      "nextflow_errors": ["ERROR ~ Error executing process > 'spikesort_kilosort4 (1)'"],
      "slurm_errors": {"job-900_slurm.log": ["slurmstepd: error: Detected 1 oom_kill event"]}
    }
  ]
}
```

An error line is any non-empty line of `logs/nextflow.log` or `logs/*slurm.log` that contains `error`, in any case. Only capsules with at least one are listed.

`issues_summary.json`, from `dandicompute issues summarize`, groups every distinct error line by how often it occurs, most frequent first:

```json
{
  "generated_at": "2026-09-23T03:05:44+00:00",
  "summary": {
    "37": ["slurmstepd: error: Detected 1 oom_kill event"],
    "4": ["ERROR ~ Error executing process > 'spikesort_kilosort4 (1)'"]
  }
}
```

## Coverage report

`dandicompute jobs coverage --output coverage.json` counts how many of a pipeline's qualifying assets have a `successful` capsule. `jobs.tsv` alone cannot give this, since it does not list the qualifying assets that have no capsule. The file is written locally and is not uploaded.

When a capsule's `dataset_description.json` or `logs/trace.txt` cannot be read, the command stops with an error rather than count without it, and leaves an earlier file as it was. A download that fails is tried twice more first, unless the archive answers that the file is missing.

```json
{
  "generated_at": "2026-12-24T03:05:40+00:00",
  "pipeline": "aind+ephys",
  "params": ["default", "lupin"],
  "total": {"qualifying": 40, "successful": 12, "successful_by_params": {"default": 9, "lupin": 5}},
  "dandisets": [
    {
      "dandiset_id": "000409",
      "qualifying": 40,
      "successful": 12,
      "successful_by_params": {"default": 9, "lupin": 5}
    }
  ]
}
```

`dandisets` has one record for every Dandiset with a qualifying asset, sorted by `dandiset_id`. `successful` counts an asset once, whatever the version, parameters or config of its successful capsules. `successful_by_params` only counts capsules formed with the file each parameter set's key points at now.
