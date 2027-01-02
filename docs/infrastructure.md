# Infrastructure

DANDI Compute runs on [MIT Engaging](https://orcd-docs.mit.edu), the MIT Office of Research Computing and Data's SLURM cluster. This page describes what it depends on there and elsewhere, and where each piece lives.

## Where things run

```mermaid
flowchart TB
    subgraph login["Login node"]
        CLI["dandicompute"]
    end

    subgraph slurm["SLURM"]
        direction TB
        subgraph normal["mit_normal or mit_preemptable"]
            NF["Nextflow process jobs<br/>up to 16 CPU / 256 GB"]
        end
        subgraph gpu["mit_normal_gpu"]
            KS["Kilosort and DARTsort jobs<br/>1 GPU / 16 CPU / 64 GB"]
        end
        subgraph pre["mit_preemptable"]
            AARR["aind+ephys array tasks<br/>1 CPU / 1 GB / 48 h"]
            LARR["lfp array tasks<br/>1 CPU / 16 GB / 48 h"]
        end
    end

    subgraph storage["/orcd/data/dandi"]
        direction LR
        BASE["001/dandi-compute<br/>(base directory)"]
        ENVS["001/environments"]
        BLOB1["001/s3dandiarchive/blobs"]
        BLOB2["002/s3dandiarchive/blobs"]
    end

    CLI -- "sbatch --array" --> AARR & LARR
    AARR -- "nextflow run" --> NF & KS
    AARR & LARR & NF & KS --- storage
```

The login node only prepares and submits. Everything heavy runs as SLURM jobs, and every job reads its input from the cluster's local mirror of the archive's blobs rather than downloading it.

## The base directory

Every command takes `--base`, defaulting to `/orcd/data/dandi/001/dandi-compute`. Its layout is fixed.

```text
/orcd/data/dandi/001/dandi-compute/
├── dandi-compute-core/          # checkout of this repository, installed with pip -e (not read by path)
├── aind-ephys-pipeline/         # checkout of the AIND ephys pipeline, tags checked out per job
├── work/                        # Nextflow work directories
│   ├── job-{id}/                # one per AIND capsule
│   ├── apptainer_cache/         # container images, AIND and LFP, kept by `clean --work`
│   └── bazel/                   # Bazel's output root, kept by `clean --work`
└── processing/
    ├── prepare-job-XXXXXXXX/    # one preparation tree per capsule (see below)
    │   └── 001697/
    │       ├── dandiset.yaml
    │       └── derivatives/.../job-{id}/
    ├── move-capsule-XXXXXXXX/   # temporary, while `archive add` moves a capsule
    ├── copy-capsules-XXXXXXXX/  # temporary, while `archive copy` copies Zarr assets
    ├── dc-dispatch-{pipeline}-{YYYYMMDD-HHMMSS}/   # one per dispatch
    │   └── task-{array job}-{task}/
    ├── derivatives/logs/dc-dispatch-{pipeline}/   # manifests, scripts, array logs
    └── done.txt                 # preparation trees whose script ran to completion
```

| Path | Written by | Removed by |
|---|---|---|
| `dandi-compute-core/` | Kept up to date by hand with `git pull` | Never |
| `aind-ephys-pipeline/` | Kept up to date by hand. Each AIND job runs `git checkout {version}` in it before starting. | Never |
| `work/` | Nextflow | `dandicompute clean --work` |
| `work/bazel/` | Bazel, run by some pipeline step. The cluster user's `~/.bazelrc` points it here instead of the home directory. | dandi-compute-runner's `launcher/clean_bazel.sh`, every 15 minutes, once an output base has been idle for an hour |
| `processing/prepare-job-*` | `prepare aind`, `jobs create` | Nothing automatic |
| `processing/dc-dispatch-*` | `jobs dispatch` | `dandicompute clean --dispatch`, once no dispatcher is live and the directory is old enough |
| `processing/derivatives/logs/` | `jobs dispatch` and its array tasks | Never. It is the permanent dispatch record. |
| temporary trees from `jobs refresh`, `issues`, `archive add`, `archive copy` | Those commands | The same command on success. Kept with `--test`, or when a step fails. |

:::{important}
A capsule's `submit.sh` runs against its **preparation tree**, by absolute path. The pipeline writes its intermediate results, logs and outputs there, and its closing `dandi upload` uploads from there. The copy of `code/` an array task downloads is used only to claim the capsule and read the script. A preparation tree must therefore stay in place until its capsule has run.
:::

Because the AIND submission script checks out a tag in the shared `aind-ephys-pipeline/` checkout, two AIND capsules targeting different pipeline versions should not start at the same moment. In practice every new capsule targets the latest tag, so they agree.

## Software on the cluster

| Component | Where | Used for |
|---|---|---|
| Environment modules | `/etc/profile.d/modules.sh` | Loading `apptainer` in every submission script, and `miniforge` in AIND ones |
| Conda environment `name-nextflow_version-25+10+4_python-3+13_environment` | `/orcd/data/dandi/001/environments/` | Nextflow 25.10.4, Python 3.13 and the DANDI CLI for AIND capsules. The Update codebase workflow of dandi-compute-runner provisions it and installs the `nf-schema` plugin. Python is pinned because the DANDI CLI's compiled dependencies have no wheels for Python 3.15. Capsules formed before it keep the environment their `submit.sh` names. |
| Apptainer | module | Running every pipeline container |
| DANDI CLI | the environment running `dandicompute`, the AIND Nextflow environment and the LFP image | Downloads from the archive, uploads to it, and the delete at the end of `archive add`. AIND capsules upgrade it with `pip install -U dandi` before uploading. |
| `sbatch`, `squeue` | SLURM | Submitting arrays, detecting live dispatchers |

The AIND ephys pipeline also needs `NUMBA_CACHE_DIR` to be set in `~/.bashrc` to the shared `work/` directory, which holds each capsule's own Nextflow work directory. Its Nextflow config passes `FIGPACK_API_KEY`, `FIGPACK_UPLOAD`, `FIGPACK_BUCKET`, `NUMBA_CACHE_DIR`, `HDF5_USE_FILE_LOCKING` and `HF_HOME` through to the containers when they are set. The visualization step publishes its interactive views through [Figpack](https://figpack.org/) and skips itself when `FIGPACK_API_KEY` is not set. The quality control figures do not need it. Configs before revision 10 passed `KACHERY_ZONE` and `KACHERY_API_KEY` instead, which only releases before 1.4.1 read.

### AIND ephys execution

Each AIND capsule's `submit.sh` is a small driver. It activates the Nextflow environment, checks out the capsule's pipeline version, and runs the release's SLURM entry point with the capsule's `.config` and parameter file. That entry point is `main_multi_backend.nf` up to v1.4.1 and `main.nf` from v1.5.0, which merged the two. Nextflow then submits each pipeline step as its own SLURM job using the resources in the registered config.

Each capsule has its own Nextflow work directory, `work/job-{id}/`. From v1.5.0 the pipeline writes the job's full parameters, input path included, to the top of its work directory, so capsules running at the same time cannot share one. A requeued capsule finds its own work directory again and resumes from the steps already finished. Release v1.5.0 also validates the parameters with the `nf-schema` plugin before any step runs, which needs Nextflow 25.10 or later.

| Nextflow process | CPUs | Memory on attempt 1 | Partition |
|---|---|---|---|
| `save_provenance` | 1 | 2 GB | `mit_normal` or `mit_preemptable` |
| `job_dispatch` | 4 | 16 GB | `mit_normal` or `mit_preemptable` |
| `preprocessing` | 16 | 16 GB | `mit_normal` or `mit_preemptable` |
| `spikesort_kilosort4`, `spikesort_kilosort25`, `spikesort_dartsort` | 16 + 1 GPU | 16 GB | `mit_normal_gpu` |
| `spikesort_spykingcircus2` | 16 | 16 GB | `mit_normal` or `mit_preemptable` |
| `spikesort_lupin` | 16 | 64 GB | `mit_normal` or `mit_preemptable`, or `mit_preemptable` alone above 12 hours |
| `postprocessing` | 16 | 64 GB | `mit_normal` or `mit_preemptable` |
| `quality_control` | 16 | 32 GB | `mit_normal` or `mit_preemptable` |
| `nwb_ecephys` | 4 | 16 GB | `mit_normal` or `mit_preemptable` |
| `curation`, `visualization`, `results_collector`, `quality_control_collector`, `nwb_subject`, `nwb_units` | 4 | 16 GB | `mit_normal` or `mit_preemptable` |

These figures come from `configs/name-mit+engaging_revision-17.config`, which the `default` config key points to. Most steps ask for 16 GB on their first attempt. A step doubles its memory each time it runs out, so a step that starts at 16 GB goes to 32, 64, 128 and then 256 GB. `save_provenance` starts at 2 GB instead, since it never uses more than a few MB. `resourceLimits` caps every request at 16 CPUs, 256 GB and 36 hours. Only `spikesort_lupin` can ask for more than 12 hours, for a recording longer than 2 hours. A retry stops once an attempt has run at the 256 GB cap. `maxRetries` allows eight retries. Four are what reaching the cap takes, and the rest leave room for a step lost at launch or preempted (see below). Any other failure still stops the capsule.

A step is lost at launch when its SLURM job dies before it writes an exit status. Nextflow then reports that the step "terminated for an unknown reason", with the exit status `Integer.MAX_VALUE`. Revision 12 retries such a step, even at the cap, since the failure has nothing to do with memory. Up to revision 14 the retry still doubled the step's memory, because every request scaled with the attempt number. Revision 12 also gives Nextflow 10 minutes to find a finished job's exit file, instead of the default 270 seconds. Revision 11 stopped the capsule on the first step lost at launch. Under Nextflow 25.10.4, with stand-in `sbatch` and `squeue` commands whose job ran and then vanished, revision 12 retried and finished, a step that kept vanishing stopped after six attempts, and an exit status of 2 still stopped the capsule at once.

Revision 13 sends every CPU step to `mit_normal,mit_preemptable`. SLURM starts the job on whichever partition has room first. Before it, CPU steps went to `mit_normal` alone, where DANDI's fairshare sits near the bottom of all users. From 2026-12-14 to 2026-12-17 the five-minute monitor snapshots show no step starting there, while about 1,150 other jobs waited ahead of ours. A step on `mit_preemptable` can be preempted. SLURM then writes `DUE TO PREEMPTION` to the job's output, which Nextflow keeps as `.command.log`, and revision 13 retries the step. A step stopped at its time limit is not retried. The GPU sorters still go to `mit_normal_gpu`.

Revision 14 gives every step a `/tmp` of its own. The config makes a folder in the node's `/tmp` before the step starts, binds it over `/tmp` in the container, and removes it when the step ends. A step killed outright leaves its folder behind. Pipeline release 1.5.3 puts each step's `HOME` in `/tmp`, and its containers hold a release of `platformdirs` (4.14.9 or later) that refuses a cache folder below a shared `/tmp` owned by an unknown user. Apptainer's user namespace shows the node's `/tmp`, which root owns, as owned by uid 65534. So `import pynwb` failed with `PermissionError: /tmp, owned by uid 65534`, and no capsule of 1.5.3 got past `job_dispatch`. Under Nextflow 25.10.4 and Apptainer 1.4.5, a step importing `pynwb` with the `HOME` of release 1.5.3 failed with that error on revision 13 and finished on revision 14.

Revision 15 raises the memory of a retry only when the previous attempt ran out of it. The `memory` closure reads the previous attempt's exit status, requested memory and work directory from `task.previousTrace`. A step that was preempted or lost at launch asks for the same memory again. Before it, both doubled the request. On 2026-12-23, job `2612235662ab` had one out-of-memory kill at 16 GB and two preemptions, at 32 and 64 GB, so its fourth attempt asked for 128 GB. It peaked at 83.8 GB. The closure checks for a preemption first, since stopping a step can also end it with 137, or with 1 and `BrokenProcessPool`.

Revision 15 also gives `spikesort_lupin` 36 hours, on `mit_preemptable` alone. `mit_normal` allows 12 hours, and SLURM can be set to refuse a job that exceeds the limit of any partition it names. Job `2611153ee055`, a 3.3 hour Neuropixels recording, had reached the 12 hour limit. Its template matching had in fact already failed (see the [2026-12-28 assessment](https://github.com/dandi-compute/dandi-compute-core/blob/main/docs/assessments/2026-12-28.md)), so more time would not have helped it. 36 hours leaves 12 of the 48 hours of the capsule's own job for the steps before and after the sort. A sort that is still running when that job ends starts over in the requeued run. A sort that hangs now also holds its place for 36 hours before it stops. A sort does not start when its 36 hours would run into a maintenance reservation. Under Nextflow 25.10.4, with stand-in `sbatch` and `squeue` commands, out-of-memory failures doubled the request, and preemptions and lost jobs left it as it was. A step still stopped after running out of memory at 256 GB, and at its time limit.

Revision 16 starts `spikesort_lupin` and `postprocessing` at 64 GB and `quality_control` at 32 GB. The values come from replaying the single-recording capsules of revisions 11 to 15 in Dandisets `001697` and `001873`, as they stood on 2027-01-01. An exit status of 137 counts as running out of memory.

| Nextflow process | Capsules | Out-of-memory kills from 16 GB | Kills from the new start | Memory held, in GB-hours |
|---|---|---|---|---|
| `spikesort_lupin` | 35 | 37 | 5 | +14% |
| `postprocessing` | 49 | 41 | 1 | +20% |
| `quality_control` | 48 | 31 | 3 | about the same |

Seven of the 35 Lupin sorts never finished, so their real need is unknown and the 5 could be as high as 20. A larger first request did not cost queue time. Across 1,073 steps submitted from 2026-12-22 on, the median wait was 8.4 minutes at 16 GB, 7.5 at 32 GB and 7.4 at 64 GB. Only 15 of them asked for more than 64 GB. A start scaled by recording length and channel count did no better for Lupin than a flat 64 GB. `preprocessing` stays at 16 GB, since 71 of its 87 runs fit and a kill there costs about 3 minutes.

Revision 17 limits `spikesort_lupin` to six times the longest recording, between 2 and 36 hours. In the capsules uploaded by 2027-01-01, 117 Lupin sorts had finished, and the slowest took 3.8 times its recording. Four others ran the full 36 hours of revision 15 without finishing. Three of those recordings were shorter than 2 hours, and now get 3 to 10 hours. A sort that asks for 12 hours or less may start on either CPU partition again. A sort stopped at its limit, which exits 140, is retried with double the memory if it had less than 128 GB, since a sort can hang after one of its workers is killed.

Revision 17 also sets `executor.retry.maxAttempts` to 1. An `sbatch` that times out may still have queued the job. By default Nextflow sends it again from the same task directory, where two jobs can then run at once ([#458](https://github.com/dandi-compute/dandi-compute-core/issues/458)). Now the submission fails, and `errorStrategy` retries the step in a directory of its own with the same memory. It recognises such a step by its trace, which has no SLURM job id. If SLURM did queue the first job, that job still runs, alone in the old directory, and its result is not used. Under Nextflow 25.10.4, with stand-in `sbatch` and `squeue` commands, each of these cases behaved as described, and an `sbatch` that kept timing out stopped the capsule after eight retries.

Nextflow counts a step as out of memory in two cases.

| Exit status | Also needs | What happened |
|---|---|---|
| 137 | Nothing | SLURM's cgroup killed the step itself. Its `.command.err` ends with a shell `Killed` line. |
| 1 | `.command.err` matches `BrokenProcessPool`, `MemoryError`, `_ArrayMemoryError` or `Killed` | SLURM killed a worker inside a process pool, and the step's Python process exited with `BrokenProcessPool`. A step that cannot allocate an array exits the same way with `MemoryError`, or numpy's `_ArrayMemoryError`. |

`MemoryError` is matched as a whole word, so the CUDA `torch.OutOfMemoryError` of a GPU sorter does not count, since more host memory would not help it. A `BrokenProcessPool` with any other exit status does not count either. Exit 140 is SLURM's time limit, for example. The `errorStrategy` closure reads `.command.err` through `task.workDir`, which Nextflow sets before it evaluates the closure. Under `NXF_SYNTAX_PARSER=v1` with Nextflow 25.10.4, each of these cases retries or stops as described. The status page labels exit 137 and `BrokenProcessPool` failures as memory retries, which covers every match seen in past capsules.

The GPU sorters retry the same way. The ORCD documentation gives each GPU 256 GB of its node's memory, on both the L40S and the H200 nodes of `mit_normal_gpu`, so the same 256 GB cap applies there. Whether SLURM enforces a lower per-job or per-user cap on that partition has not been measured.

The cap matters because SLURM limits how much memory one user's jobs may hold at once. On `mit_normal`, DANDI never had more than 384 GB running at once, and a second 256 GB step always waited with the reason `QOSMaxMemoryPerUser` while one ran. The per-user cap is therefore below 512 GB, and revision 8's 256 GB requests ran about one at a time across every capsule. `sacctmgr show qos format=name,maxtrespu%60` on the cluster shows the exact cap. 256 GB is the largest request seen to run there, so no retry asks for more.

The `peak_rss` column of the `trace.txt` in each capsule's `logs/` shows how many attempts a step takes. The table counts the finished runs on revisions 5 through 10 in Dandisets `001697` and `001873`, by the first attempt whose memory is at least the run's peak when every step starts at 16 GB.

| Nextflow process | Runs | Median peak | 90th percentile | Runs by attempts, 1 / 2 / 3 / 4 / 5 / over the cap | Typical attempts |
|---|---|---|---|---|---|
| `job_dispatch` | 70 | 1.0 GB | 13.6 GB | 65 / 5 / 0 / 0 / 0 / 0 | 1 |
| `preprocessing` | 81 | 10.6 GB | 53.2 GB | 63 / 7 / 6 / 2 / 3 / 0 | 1 |
| `spikesort_kilosort4` | 48 | 4.2 GB | 14.9 GB | 45 / 1 / 2 / 0 / 0 / 0 | 1 |
| `spikesort_lupin` | 17 | 13.6 GB | 106.5 GB | 11 / 2 / 0 / 3 / 1 / 0 | 1 |
| `postprocessing` | 60 | 38.1 GB | 145.0 GB | 19 / 9 / 9 / 16 / 5 / 2 | 3 |
| `curation` | 58 | 1.5 GB | 11.6 GB | 56 / 2 / 0 / 0 / 0 / 0 | 1 |
| `visualization` | 50 | 4.8 GB | 22.9 GB | 36 / 14 / 0 / 0 / 0 / 0 | 1 |
| `quality_control` | 41 | 7.4 GB | 33.2 GB | 23 / 13 / 5 / 0 / 0 / 0 | 1 |
| `nwb_ecephys` | 62 | 32.5 GB | 99.8 GB | 17 / 12 / 11 / 22 / 0 / 0 | 3 |
| `nwb_units`, `results_collector`, `quality_control_collector` | 36 or more | 1 GB or less | 5 GB or less | all on 1 | 1 |

No Kilosort 2.5, Spyking Circus 2 or DARTsort run has finished yet with a trace. Nextflow sums the peak of every process in a step's tree, so `peak_rss` overstates steps with many workers. The `postprocessing` counts are therefore pessimistic. Its two runs over the cap finished on revision 5, which gave it 64 GB. Retries scale from the memory the failed attempt asked for rather than from its `task.previousTrace.peak_rss`, since that field is empty after an out-of-memory kill. The step never writes its trace.

A requeued capsule resumes with `-resume`. Its finished steps are cached, but a step that had not finished starts again at attempt 1 with its base memory. It climbs back to the memory it needs through the same retries, so a requeue can repeat an out-of-memory failure that the earlier run had already passed. The `process_wall_time_seconds` of a capsule counts its failed attempts too, since its timeline lists them.

Revision 8 binds the blob mirror of partition `002` into the containers, as earlier revisions already do for `001`, and otherwise keeps revision 7. From v1.5.0 a capsule's input folder only links to its blob, so the steps reach the blob through these binds (see [Reading input data](#reading-input-data)). Revision 7 adds the two spike sorters pipeline v1.5.0 introduced, giving `spikesort_lupin` the CPU allocation of Spyking Circus 2 and `spikesort_dartsort` the GPU allocation of Kilosort, and otherwise keeps revision 6. That revision loads the `nf-schema` plugin, sets `PYTHONNOUSERSITE` so the containers ignore packages in the user's home, and otherwise keeps the resources of revision 5. That revision runs `nwb_ecephys` on 4 CPUs instead of 16. The capsule starts one worker per CPU, and each worker holds about three minutes of padded data while it filters the LFP, because the 0.1 Hz highpass pads every 60 second chunk with 50 seconds on each side. Memory therefore grows with the worker count, not the recording length. Revisions 4 through 8 gave this step 256 GB. Revisions 3 through 8 gave `preprocessing` 256 GB, up from 128 GB, before DREDge motion estimation could run in its online batching mode. Pipeline v1.4.0 supports that mode, and the `default` parameters from v1.4.0 turn it on with one hour chunks. Time limits follow the partition maximums, 12 hours on `mit_normal` and 6 hours on the GPU partition. The Nextflow driver that submits these jobs runs on `mit_preemptable` for up to 48 hours, since the steps it submits have to queue and run inside its own time limit.

Which sorter a capsule runs is chosen by its parameter file, through `spikesorting.sorter`. The registered `default` parameters leave it null, which the pipeline takes as Kilosort 4. The `lupin` and `dartsort` parameters are the same file with that one field set, so every asset is given a capsule per sorter against the one config. Lupin and Spyking Circus 2 run in the pipeline's base image. DARTsort has an image of its own, `aind-ephys-spikesort-dartsort`, which dandi-compute-runner caches alongside the others.

The `default`, `lupin` and `dartsort` keys point to the files written for v1.5.3. That release replaced `job_dispatch.skip_timestamps_check` with `timestamps_strategy`. Its default, `reset`, resets faulty timestamps so they start at 0 and are regularly sampled. It also removed the `--n_jobs` option, so each step uses the `cpus` its process is given in the cluster config. Release v1.5.2 moved the job settings every step shares into `global_job_kwargs`. Through it, preprocessing, quality control and NWB ecephys use `forkserver` instead of `spawn`. A parameter file may not be newer than the release a capsule runs. A capsule for v1.5.2 therefore takes the `default-v1.5.2`, `lupin-v1.5.2` or `dartsort-v1.5.2` keys, and one for v1.5.0 or v1.5.1 takes the `-v1.5.0` keys.

When Nextflow finishes, the script moves the results out of `intermediate/` into the capsule's `derivatives/`, moves Nextflow's reports into `logs/`, deletes `intermediate/` and uploads the capsule. From v1.5.0 the pipeline also writes `provenance.json`, with the commit of every step, the container tag and the effective parameters. It goes into `logs/` too.

When Nextflow exits non-zero, a step failed for good, and the outputs of the other steps are partial. The script then moves Nextflow's reports and `provenance.json` into `logs/`, and the rest of `intermediate/`, with the partial outputs in it, into `logs/intermediate/` for debugging. Nothing goes under `derivatives/`, so the capsule reads as `failed`, or as `partial_success` when a postprocessed Zarr or a spike sorting NWB file is among the partial outputs, and its `logs/trace.txt` names the step. A requeued run that fails again replaces the earlier `logs/intermediate/`. A run stopped early, whether requeued or failed, still deletes its partial outputs, since they may be mid-write. Capsules run before this check uploaded their partial outputs as `derivatives/`. `jobs refresh` still records them as `failed` or `partial_success` from their trace (see [Lifecycle](job_capsules.md#lifecycle)).

### AIND time limit and preemption

The Nextflow driver waits inside its own 48 hour limit for the steps it submits. When those steps sit in the queue, the driver can reach that limit with work still to do. Ten minutes before the limit, SLURM sends it USR1 (`#SBATCH --signal=B:USR1@600`). Inside a dispatch array, SLURM sends the warning to the array task's batch shell, which passes it on to the capsule (see [Dispatch](dispatch.md)).

On the warning, the script stops Nextflow, which cancels the steps it submitted, and gives it up to five minutes to do so. It then removes `intermediate/` and asks SLURM to requeue the array task with `scontrol requeue {array job}_{task}`. Outside an array it requeues its own job. The work directory is kept. The requeued task keeps its IDs, finds its own claim and runs the capsule again, and `-resume` reuses every step that had finished. Steps that were still queued or running start again. Both the array task and the capsule append to the same logs, so the earlier attempt's output is kept. The capsule exits with status 75, and the array task keeps its working tree for the next attempt.

Nothing is uploaded on a requeue, since any file under `logs/` marks a capsule `failed`. The capsule therefore stays `stalled`, and its `claim` names a task that `squeue` shows as pending or running again.

A run is requeued at most six times, counted by `SLURM_RESTART_COUNT`. That count also includes requeues SLURM made on its own, after a node failure for example. The seventh warning falls back to the earlier behaviour. The script removes `intermediate/`, uploads the logs and exits with status 1, so the capsule reads as `failed`. It does the same when SLURM refuses the requeue. A capsule whose steps keep waiting in the queue therefore runs for at most seven 48 hour attempts, about two weeks, before it fails. An attempt SLURM started under a shortened limit ahead of a maintenance reservation counts the same, which can bring that down to seven 12 hour attempts (see [Starting before a maintenance reservation](dispatch.md#starting-before-a-maintenance-reservation)). Each requeue also loses the queue position of the steps Nextflow cancelled.

Preemption takes the same path, within the same cap. SLURM sends TERM when it stops the job early, whether for preemption or `scancel`. The script asks `scontrol show job` which one it was. A job with a `PreemptTime` is being preempted, so the script stops Nextflow and requeues the task itself. That covers a partition that cancels preempted jobs as well as one that requeues them. A job that SLURM has already put back in the queue (`JobState` of `REQUEUED` or `PENDING`) is only stopped. Any other TERM, such as `scancel`, uploads the logs and fails the capsule as before, so `scancel` still stops a capsule for good. Nextflow gets only ten seconds after TERM, since the grace period may be short. Both templates ask for `#SBATCH --requeue`, so the requeue does not depend on the cluster's default.

### LFP execution

Each LFP capsule's `submit.sh` runs `python -m dandi_compute_code.lfp_pipeline` inside the `dandi-compute-lfp` image with `apptainer exec`. `duct` runs inside the container around it to record resource usage into `logs/`. The closing `dandi upload` runs from the image too. LFP capsules load only the `apptainer` module and use no conda environment. The upload token reaches the container as `APPTAINERENV_DANDI_API_KEY`, since `--cleanenv` keeps the rest of the job's environment out. The container image tag is the version of this package that prepared the capsule. The image is kept in `work/apptainer_cache/` under the name Nextflow gives the AIND images there. The first capsule of a version that finds it missing pulls it, and every later one reuses it. Both blob partitions are bound into the container, since the input blob is outside the capsule. The output goes to `derivatives/nwb/`.

The script uploads the capsule from a trap on exit, so it is uploaded however the script ends. A failure in any step, including loading the module, still puts the capsule's logs on the archive, so the capsule reads as `failed` rather than `stalled`. The upload runs from the image when it is in place. A capsule whose image could not be pulled uploads with the DANDI CLI of the job's own environment instead, which is the one the array task uses to fetch the capsule. Only a job with no DANDI CLI on its `PATH` at all leaves its failure on the cluster alone. A run that SLURM stops with TERM is treated the same way. Any partial output is removed before a failed capsule is uploaded, since a file under `derivatives/` marks a capsule successful.

## The LFP container

| Property | Value |
|---|---|
| Image | `ghcr.io/dandi-compute/dandi-compute-lfp:{version}` |
| Dockerfile | `src/dandi_compute_code/lfp_pipeline/containers/lfp.Dockerfile` |
| Base | `neurodebian:trixie` |
| Contents | This package plus `src/dandi_compute_code/lfp_pipeline/envs`, in a virtual environment at `/opt/venv`. That includes the DANDI CLI and con-duct, which the submission script also runs from the image. |
| Built by | The `Build and upload LFP container image` workflow, on every push to `main` that touches `src/` or `pyproject.toml`. It can also be dispatched by hand. A build on `main` tags the image `latest`, the commit SHA and `v{version}` from `pyproject.toml`. A build on any other branch is tagged only with its commit SHA. |

Since the image tag follows the package version, every version merged to `main` gets its own image. Each such push bumps the version, so no capsule is prepared against a version without one. Capsules prepared in the few minutes before the build finishes fail to pull the image, and they upload their logs and read as `failed`.

The `LFP end-to-end tests` workflow runs a capsule's own `submit.sh` on a GitHub runner, inside the image built from the checkout, on the example asset `sourcedata/aind-sample.nwb`. Only the module system and the archive are stubbed. The workflow checks that the output holds the LFP at the resampled rate over the whole recording, that duct left its logs, and that the upload ran from the image. A second capsule names an image tag that does not exist, and the workflow checks that it fails and still uploads its logs. On its weekly schedule the workflow also checks that the image for `main`'s version is published.

## Reading input data

Capsules never download their input. The cluster keeps a mirror of the archive's S3 blobs, and a capsule's script points straight at the blob by content ID:

```text
/orcd/data/dandi/{partition}/s3dandiarchive/blobs/{id[0:3]}/{id[3:6]}/{content_id}
```

The mirror is kept by the backup jobs of [simple-s3-backup](https://github.com/dandi/simple-s3-backup), which the dandi-compute-runner crontab schedules. They split the blobs across partitions by the first hex digit of the content ID. The split and the mirror root are specified only by simple-s3-backup's [`partitions.json`](https://github.com/dandi/simple-s3-backup/blob/main/src/simple_s3_backup/partitions.json), and this package keeps no copy of them. simple-s3-backup is not a dependency of this package. On the cluster, the capsule code therefore reads the file from the simple-s3-backup checkout at `/orcd/data/dandi/001/backup/simple-s3-backup/src/simple_s3_backup/partitions.json`. That is the copy the backup jobs run with, and dandi-compute-runner's Update codebase workflow keeps it on `main`. Elsewhere the file is fetched from GitHub. It is read the first time a blob path is resolved. If it can be read from neither place, preparing the capsule fails rather than guessing a split. That split has changed before, so a capsule is pointed at whichever partition holds the blob when it is prepared. A blob that is on neither has not been mirrored yet. The capsule then expects it under the current split, and preparation logs a warning, since the capsule will fail unless the backup copies the blob before it runs. Only blob assets are supported. Zarr assets cannot be processed yet.

Up to v1.4.1, an AIND capsule passes the blob to the job dispatch step as `--nwb-files` and gives the pipeline the blob's directory as its input. Release v1.5.0 checks those arguments against its parameters schema, which has no `nwb_files`, so the run would stop before any step started. From v1.5.0 the capsule's `submit.sh` therefore links the blob into its own input folder, `work/job-{id}/input/{content_id}.nwb`, and gives the pipeline that folder. The job dispatch step reads the one `.nwb` file it finds there. The link is made once, so a requeued run keeps the same input and Nextflow can resume its finished steps. Nextflow mounts only the input folder into the containers, not the blob it links to, so these capsules need a config that binds both blob partitions. That is revision 8 or later.

## External services

| Service | Address | Used for |
|---|---|---|
| DANDI Archive API | `dandiarchive.org` | Uploading, downloading and moving capsules, through the DANDI CLI and its Python client. `archive copy`, `archive prune`, `archive delete` and `clean --unsubmitted` call its REST API directly. |
| DANDI S3 bucket | `dandiarchive.s3.amazonaws.com/dandisets/{id}/draft/assets.jsonld` | The full asset listing of a Dandiset, read by every queue command |
| `dandi-cache/qualifying-aind-content-ids` | GitHub raw, `qualifying_aind_content_ids.jsonl.gz` | Which assets qualify for `aind+ephys` |
| `dandi-cache/qualifying-lfp-content-ids` | GitHub raw, `qualifying_lfp_content_ids.jsonl.gz` | Which assets qualify for `lfp`. A looser superset of the AIND list. |
| `dandi-cache/content-id-to-usage-dandiset-path` | GitHub raw, `content_id_to_usage_dandiset_path.jsonl.gz` | Resolving a content ID to the Dandiset and path it is used at |
| GitHub Container Registry | `ghcr.io/dandi-compute` | The LFP container image |

The login node therefore needs outbound HTTPS to GitHub and to the DANDI Archive and its bucket. The compute nodes need the DANDI Archive, and GHCR for LFP capsules.

## Dandisets

| Dandiset | Contents |
|---|---|
| `001697` | Every live job capsule, `jobs.tsv`, `paths.tsv` and the queue reports |
| `001873` | Archived capsules and their own `jobs.tsv` and `paths.tsv` |

Both are written as draft Dandisets with `dandi upload --allow-any-path`, since capsule paths do not follow the layouts DANDI validates. The account behind `DANDI_API_KEY` needs owner rights on both.

## Continuous integration

| Workflow | Runs on | What it does |
|---|---|---|
| `Deploy tests` | Pull requests, merge queue | The test suite on Ubuntu with Python 3.13, plus a job with the LFP scientific stack installed |
| `Daily tests` | Every day at 12:00 UTC | The test suite on Python 3.11 to 3.14 and schema validation, with an email on failure |
| `Validate LinkML schemas` | Pull requests, merge queue, daily | Compiles every schema and validates every packaged data file against it with the full LinkML toolchain |
| `Build documentation` | Pull requests, pushes to `main` | Builds these docs with warnings as errors |
| `Version Check` | Pull requests touching `src/` or `pyproject.toml` | Fails unless the package version was bumped |
| `Build and upload LFP container image` | Manual | Builds and pushes the LFP container to GHCR |

The documentation is hosted on Read the Docs from `.readthedocs.yaml`.

```{toctree}
:hidden:

setup
dispatch
```
