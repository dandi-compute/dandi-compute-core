---
name: dandi-compute-report
description: Investigate the dandi-compute "Common Issues" for the aind-ephys-pipeline end to end and write one combined markdown report (summary, actions by owner, confidence, one collapsed section per issue) ready to post as a GitHub issue comment. Takes an optional pipeline version and an optional date interval (job creation dates) to filter failed runs. Use when the user asks to "plan investigations for failed jobs", "look at the common issues for version X", "report on dandi-compute failures since <date>", or to turn the per-issue reports into one report. For debugging a single job or issue group, use the dandi-compute-debug skill instead.
---

# dandi-compute common-issues report

This skill orchestrates. The per-issue method (fetching logs, streaming the NWB, reproducing, verdicts, the report template) and the scripts belong to the **dandi-compute-debug** skill, which sits next to this one: `DEBUG_DIR` = `<this skill's folder>/../dandi-compute-debug`. Read `DEBUG_DIR/SKILL.md` first. It also defines the workspace `WS`, where `jobs/`, `reports/`, `repro/`, `drafts/` and `README.md` live, and the `DANDI_DEBUG_DIR=<WS>` prefix for the scripts.

`REPO` is the dandi-compute-core checkout that holds this skill (`<this skill's folder>/../../..`). The finished report is kept there as a record in `REPO/docs/assessments/`. That folder's `README.md` sets the record's file name and its provenance block, and indexes the records.

All inputs are optional:
- **Version(s):** e.g. `1.5.2`; a leading `v` is fine.
- **Date interval:** `--since YYYY-MM-DD` and `--until YYYY-MM-DD`, inclusive, on the job's `created_at`. Convert wording like "last week" to dates and say which dates you used.

With no inputs, every failed main-queue job is in scope.

## 1. Triage

```bash
DANDI_DEBUG_DIR=<WS> python3 -I DEBUG_DIR/scripts/issues.py --version 1.5.2 --since 2026-11-20 --until 2026-11-30
```

This prints the failed jobs grouped by final error, with their job ids, and writes `WS/jobs/issues.json`. Then:

- **Known issues:** compare each group with `DEBUG_DIR/reference/known-issues.md`, the reports table in `WS/README.md` and the latest record in `REPO/docs/assessments/`. For a group that matches, run the listed quick check on its new jobs instead of a full investigation. Add matching jobs to the existing report, or cite the known issue in the new report.
- **Join mismatch and "no error details":** triage these yourself (dandi-compute-debug, section 1b). A SIGTERM with `failedCount=0` plus `Time limit is near` is the head-job 48 h stop. That's INFRA, and dandi-compute requeues those jobs. Don't hand them to an agent.
- **Everything else:** cluster by likely root cause, not by message.
  - Infra kills (exit 137/140, "terminated for an unknown reason") form one cluster.
  - Each distinct step traceback forms its own.
  - Singletons from different steps can share one agent, with one section each.

## 2. Plan, ask, launch

Show the user one line per cluster: jobs, signature, first hypothesis, the report number it will get. **Ask before launching.** Then start one subagent per cluster in parallel (about 5 at most). Write each brief so it stands alone. It contains:

- the absolute paths of DEBUG_DIR and WS, and "follow `DEBUG_DIR/SKILL.md` steps 2-6";
- the job ids and the signature;
- "write `WS/reports/NNN-<slug>.md`" with a pre-assigned NNN (the next free numbers);
- for unrelated causes in one report, "one `## A. …` / `## B. …` section per cause". The combined report nests these.
- "don't edit `WS/README.md`, pipeline or step code; don't commit";
- **a time budget:** "stream only for quick checks. If a reproduction runs over about 20 min, stop it, write the report with what you have, mark the claim *not yet reproduced*, and give the exact command to rerun on a downloaded file." Otherwise an agent waiting on a slow streamed run blocks for an hour or more.
- "keep the scripts the report needs in `WS/repro/NNN_<name>.py`";
- "return the verdict, the evidence, the fix location, and what was not verified".

While the agents run, answer status questions by checking each agent's output and its running processes (`ps`, `docker ps`). Don't guess.

## 3. Collect

For each report:
- **Spot-check its key claim yourself:** the cited file and line at the pinned commit (`git show <commit>:<path>`), or one command from its Reproduce section.
- **Check the paths:** its reproduce commands must point at `WS/repro/`, not a scratch dir.
- **Index it:** add its row to the `WS/README.md` table yourself.
- **Record new causes:** if a cause is new, add a row to `DEBUG_DIR/reference/known-issues.md`. Give it the next free number in that table, which may differ from its report number in this run.

## 4. Write the combined report

Write `WS/report-v<version>-intro.md` (or `report-<since>_<until>-intro.md` for a date-only scope). The readers are the dandi-compute maintainers and the pipeline team.

1. `# Report: v<version> common issues investigation`, then the provenance block of `REPO/docs/assessments/README.md`, filled as that file says. Note the `queue snapshot:` lines that `issues.py` printed in step 1 for it. Then one paragraph of scope: version, date interval, queue, excluded test dandiset 001849, number of failed jobs, investigation date.
2. `## Summary`: one row per root cause, with `| # | Error on the page | Process | Verdict | Root cause | Jobs |`. Number the rows by report, using `4A`/`4B` for parts. Then give the counts by verdict, and check that the job counts add up to the triage total.
3. `## Actions by owner`: checkboxes grouped by owner, each item ending with its report number. Owners: aind-ephys-pipeline (PRs to `dev`), step repos (PRs to `main`), upstream (spikeinterface, dartsort, …), dandi-compute infra and config, dataset owners.
4. `## Confidence`: which verdicts were confirmed by running code, which come from logs only, which are not yet reproduced, and which are inferred.

Then build it into the record, named as `REPO/docs/assessments/README.md` says:

```bash
python3 -I DEBUG_DIR/scripts/build_report.py --intro WS/report-v1.5.2-intro.md \
  --out REPO/docs/assessments/2026-12-07-v1.5.2-common-issues.md WS/reports/00{1,2,3,4,5}-*.md
```

It adds a plain-text Contents list and appends each report as a collapsed `<details>` section, with `## A.`/`## B.` parts and every Evidence section collapsed inside it.

To change a report, edit `reports/NNN-*.md` and rebuild. Never edit the combined file by hand, or the next rebuild loses the edit. Rebuilding this run's record is fine, but never write over a record from an earlier assessment.

## 5. Post (only if asked)

The record is written to be pasted into a GitHub issue comment (for aind-ephys-pipeline: the "DANDI compute AIND issues" issue, #156). Posting or editing a comment is outward-facing, so confirm with the user first. Once it is posted, put the comment's link in the record's row of the index (step 6).

- **No in-page links.** Issue comments get no heading ids, and the issue page does not scroll to `<a name>` anchors inside a comment, even though they appear in the HTML. That's why the Contents list is plain text. Only `#issuecomment-<id>` links to other comments work.
- **Size:** at most 65,536 characters per comment. `build_report.py` prints the total.
- **Updating a comment the user already posted:** first diff its current body (`gh api repos/<owner>/<repo>/issues/comments/<id> --jq .body`) against the local file. The user may have edited it on GitHub, e.g. adding an `FYI: @someone` line, so keep their additions. Then run:
  ```bash
  gh api -X PATCH repos/<owner>/<repo>/issues/comments/<id> -F body=@<file>
  ```
  Verify with `gh api …/comments/<id> -H "Accept: application/vnd.github.html+json" --jq .body_html`: the numbers of `<details` and `</details>` tags should match.
- **Mentions:** write `@name` only for real GitHub logins that are meant to be notified.
- **Upstream issue drafts** go in `WS/drafts/` and are posted by the user.

## 6. Keep the record

- Add the record's row to the table in `REPO/docs/assessments/README.md`. Write `not posted` under Posted until a comment exists.
- Commit only when the request says to, as a scheduled routine may. Then commit the record, its index row and any new rows of `known-issues.md` together. Leave `WS` out: the default workspace, `REPO/dandi-compute-debug/`, is git-ignored.
