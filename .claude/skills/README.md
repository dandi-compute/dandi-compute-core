# Agent skills

Two Claude Code skills for investigating [aind-ephys-pipeline](https://github.com/AllenNeuralDynamics/aind-ephys-pipeline) failures on DANDI, as reported by [dandi-compute](https://dandi-compute.github.io/dandi-compute-page/?view=issues). Claude Code loads them for any session started in this repository.

- **dandi-compute-debug** handles one job or issue group. It fetches the logs and metadata from the public DANDI bucket (no browser, no credentials), streams the source NWB, finds the error, reproduces it, and writes a report with a verdict. The verdict is DATA, PIPELINE or INFRA.
- **dandi-compute-report** covers the whole Common Issues page, optionally filtered by pipeline version and a date interval. It triages the failed jobs, plans parallel investigations with subagents, and builds one combined report. The report is kept as a record in [`docs/assessments/`](../../docs/assessments/README.md) and is ready to post as a GitHub issue comment.

Example prompts:

- "Why did job-261129dc00e5 fail?"
- "Plan an investigation for failed jobs with pipeline version 1.5.2 between 2026-11-20 and 2026-11-30."

## Contents

```
dandi-compute-debug/
  SKILL.md
  scripts/fetch_job.py      # job id or dashboard URL -> jobs/<id>/ (job.json, logs/, optionally every file)
  scripts/issues.py         # rebuild the Common Issues groups; --version, --since, --until, --archive
  scripts/check_nwb.py      # dtype / non-finite / LFP-chain check of an NWB ElectricalSeries, local or streamed
  scripts/build_report.py   # per-issue reports -> one combined report with collapsed sections
  reference/pipeline.md     # what the pipeline does, provenance, containers, how to run it, where fixes go
  reference/known-issues.md # causes found so far, with signatures and quick checks
  reference/report-template.md
dandi-compute-report/
  SKILL.md                  # uses the scripts and reference files of dandi-compute-debug
```

Keep the two skill folders side by side, because `dandi-compute-report` finds the scripts at `../dandi-compute-debug/`.

## Workspace

Working files go to a workspace folder. It holds `jobs/` (downloaded logs, which can be large), `reports/`, `repro/`, `drafts/`, and a `README.md` index. The scripts use `$DANDI_DEBUG_DIR` if it is set, else `dandi-compute-debug/` at the root of this repository, which Git ignores. Only the finished record in `docs/assessments/`, its row in the index there and new rows of `known-issues.md` are meant to be committed.

## Requirements

- **Triage and the combined report:** `fetch_job.py`, `issues.py` and `build_report.py` need only Python 3.9+ and internet access to `dandiarchive.s3.amazonaws.com`.
- **Checking NWB files:** `check_nwb.py` also needs `numpy`, `scipy`, `h5py`, `remfile` and `spikeinterface` 0.105 or later, the version line of the 1.5.2 investigation (0.105.5).
- **Reproducing failures:**
  - Docker, with the `ghcr.io/allenneuraldynamics/*` images (public);
  - `git`, to read step repos and spikeinterface at the pinned commits;
  - optionally Nextflow >= 25.10 for full pipeline runs.
- **Posting the report:** the `gh` CLI, logged in. The skills never post without asking.
- **Parallel investigations:** Claude Code's subagent (Agent) tool.

## Self-check

```bash
cd "$(mktemp -d)" && DANDI_DEBUG_DIR=$PWD/ws python3 -I <this repository>/.claude/skills/dandi-compute-debug/scripts/issues.py --version 1.5.2 --since 2026-11-30 --until 2026-11-30
```

This should print a few failure groups of jobs that failed that day and write `ws/jobs/issues.json`. The tests in `tests/skills/` cover `fetch_job.py`, `issues.py` and `build_report.py` offline.
