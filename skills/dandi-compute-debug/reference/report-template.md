# <Error as shown on the page> (<process>)

- **Verdict:** DATA | PIPELINE (<repo or project>) | INFRA. <One or two sentences: the root cause.>
- **Status:** <only if not fully confirmed, e.g. "Not yet reproduced on the real data: …">
- **Seen before:** <only for something new about a cause a record already gives: [<date> cause <#>](<date>.md#cause-<#>). Report only what is new here, and repeat nothing from that record.>
- **Issue page group:** `<signature>`
- **Error:** `<exact final error line>`
- **Process:** `<process>`, exit <n>. Pipeline <version>, sorter <sorter>, spikeinterface <version>. Investigated <YYYY-MM-DD>.

## Affected jobs

| Job | Asset | <a column that tells the jobs apart, e.g. duration, channels, where it raised> | Source NWB |
|---|---|---|---|
| job-… | <dandiset> `<path>` | … | [blob](https://dandiarchive.s3.amazonaws.com/blobs/…) (<size> GB) |

<Say whether every job was checked, or only a sample.>

## Evidence

- <What the log shows: traceback, exit status, trace.txt, SLURM log lines.>
- <What the data shows: dtype, geometry, values, measured with check_nwb.py / h5py.>
- <The code: file and line at the pinned commit or tag, and why it fails there.>

## Reproduce

```bash
DANDI_DEBUG_DIR=<WS> python3 -I <SKILL_DIR>/scripts/fetch_job.py job-…
python3 <WS>/repro/NNN_<name>.py <args>     # expected: <the error>
```

## Actions

- [ ] **<owner> (<repo>, PR to <branch>):** <the fix, file and line>.
- [ ] Optional hardening: <earlier or clearer failure>.
- [ ] Rerun the affected jobs once <the fix> is released.

## Not verified

- <What you did not check and why.>

<!-- Two unrelated causes in one report: a table of all jobs with their verdicts up front, then one
"## A. <title>" / "## B. <title>" section per cause, each with its own ### Evidence / ### Reproduce / ### Actions. -->
