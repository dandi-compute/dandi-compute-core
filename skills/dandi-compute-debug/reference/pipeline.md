# aind-ephys-pipeline: what you need to read a dandi-compute failure

The pipeline is [AllenNeuralDynamics/aind-ephys-pipeline](https://github.com/AllenNeuralDynamics/aind-ephys-pipeline): one Nextflow DSL2 file, `pipeline/main.nf`, that runs SpikeInterface-based steps. dandi-compute runs it on SLURM with `job_dispatch.input = "nwb"` and its own config from dandi-compute-core (`src/dandi_compute_code/aind_ephys_pipeline/configs/name-mit+engaging_revision-N.config`). That config sets fixed task times (e.g. 6 h for GPU sorters) and an `errorStrategy` that retries on exit 137 / OOM. From revision 12 it also retries a step lost at launch, and waits 10 min instead of Nextflow's default 270 s for a finished task's exit file.

## Steps

Each process clones its step repo from GitHub at a pinned commit and runs it in a container.

| Process | Step repo (github.com/AllenNeuralDynamics/…) | Container | Runs |
|---|---|---|---|
| `job_dispatch` | aind-ephys-job-dispatch | base | once. One `job_*.json` per probe/shank/segment |
| `preprocessing` | aind-ephys-preprocessing | base | per job. Filter, bad channels, CMR, motion |
| `spikesort_<sorter>` | aind-ephys-spikesort-{kilosort4, kilosort25, spykingcircus2, lupin, dartsort} | ks4 / ks25 / dartsort (GPU); sc2 and lupin use base | per job |
| `postprocessing` | aind-ephys-postprocessing | base | per job |
| `curation` | aind-ephys-curation | base | per job |
| `visualization` | aind-ephys-visualization | base | per job |
| `results_collector` | aind-ephys-results-collector | base | once |
| `quality_control` / `quality_control_collector` | aind-ephys-processing-qc / aind-ephys-qc-collector | base | per job / once |
| `nwb_ecephys` | aind-ecephys-nwb | nwb | once (raw/LFP to NWB) |
| `nwb_units` | aind-units-nwb | nwb | once |

- **Images:** `ghcr.io/allenneuraldynamics/aind-ephys-pipeline-base:<tag>`, `aind-ephys-spikesort-{kilosort4,kilosort25,dartsort}:<tag>`, and `aind-ephys-pipeline-nwb:<tag>`. The tag is the pipeline version (`pipeline/pipeline_version.txt`), and PR builds use `<version>-dev`. Package versions per image are in `environment/package-versions.txt` at that git tag.
- **Pinned commits:** `pipeline/process_versions.env` at the pipeline tag, or for one run, `provenance.json` → `steps.<step>.commit`.
- **Inside a task:** it creates `capsule/{data,results,scratch}`, stages inputs into `capsule/data/` and the merged params as `capsule/params.json`, clones the step repo into `capsule/code`, then runs `capsule/code/run` (`run_capsule.py`).
- **Params:** `pipeline/default_params.json` has one section per step (`job_dispatch`, `preprocessing`, `spikesorting.<sorter>`, `postprocessing`, …). The effective, merged params of a run are in `provenance.json` → `parameters.effective_params`.
- **Joins:** `main.nf` joins per-recording channels with `failOnMismatch`. When the head is stopped (SIGTERM), the joins raise `Join mismatch for the following entries: …` for recordings whose steps didn't finish. That is the symptom, not the cause. In pipeline 1.5.3 and later the message reads `Recording <id>: <step> produced no output`.

## Running it locally

Get the pipeline: `git clone https://github.com/AllenNeuralDynamics/aind-ephys-pipeline && git -C aind-ephys-pipeline checkout <version tag>`.

- Use the template `tests/test_pipeline_local_nwb.sh`: the local config (`pipeline/nextflow_local.config`), Docker, and `DATA_PATH` set to the folder that holds the NWB.
- Pass `--params_file <absolute path to the effective_params JSON>`. For a quick run, add `--job_dispatch.debug=true` (30 s of data).
- **Never launch Nextflow from inside the repo.** It writes `.nextflow/`, `work/` and logs into the launch directory. Run `cd "$(mktemp -d)" && NXF_SYNTAX_PARSER=v1 nextflow run <repo>/pipeline/main.nf …`. `NXF_SYNTAX_PARSER=v1` is needed because the strict parser rejects `main.nf`. Nextflow >= 25.10.

## Where fixes go

- **Step repos:** PR to `main`, then bump the commit in `pipeline/process_versions.env`.
- **aind-ephys-pipeline:** PR to `dev`, never `main`. A PR that edits release notes `docs/source/releases/{V}.rst` must also set `pipeline/pipeline_version.txt` to `{V}`.
- **Containers:** `environment/Dockerfile_*` in aind-ephys-pipeline.
- **Upstream:** SpikeInterface (`SpikeInterface/spikeinterface`, `main`), sorters (e.g. `cwindolf/dartsort`).
- **dandi-compute config and the page:** the dandi-compute maintainers. Configs and the SLURM wrapper are in dandi-compute-core, under `src/dandi_compute_code/aind_ephys_pipeline/` (`configs/`, `templates/submission_template.txt`). The page is dandi-compute-page.
