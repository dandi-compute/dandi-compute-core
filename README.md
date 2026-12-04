# DANDI Compute: Orchestration code

Contains essential code for orchestrating computation submission and queue management for processing pipelines acting on DANDI assets.

## Agent skills

`skills/` holds agent skills that assess failed pipeline jobs and keep each assessment as a record in `docs/assessments/`. After cloning, install them where agents look for them:

```bash
pip install apm-cli
apm install --frozen
```

This restores `.agents/skills/` and `.claude/skills/` from `apm.lock.yaml`. Both are generated and ignored by git (see "Skills" in `AGENTS.md`). From another checkout, add this repository as a Claude Code plugin marketplace instead:

```text
/plugin marketplace add dandi-compute/dandi-compute-core
/plugin install pipeline-assessment@dandi-compute-core
```
