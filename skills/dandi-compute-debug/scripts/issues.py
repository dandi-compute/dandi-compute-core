"""Recompute the dandi-compute "Common Issues" groups: failed jobs grouped by normalized final error.

usage: python -I issues.py [--version 1.5.2 ...] [--since YYYY-MM-DD] [--until YYYY-MM-DD] [--archive]
                           [--records DIR] [--json OUT]

--since and --until select jobs by the day they failed (job_completion_time), inclusive.
--records names the folder of earlier records (docs/assessments/). Each group then lists the jobs a record
already names, with the cause anchor (2026-11-30.md#cause-2) where the record shows it.

Port of extractLogFailure / normalizeIssueSignature / groupIssues from
dandi-compute-page src/app.js. Main queue only by default (the test dandiset and other pipelines are skipped);
--archive adds the archive queue. Prints one block per group with its job ids,
and writes the groups to --json (default: jobs/issues.json).
"""

import argparse
import collections
import concurrent.futures
import json
import pathlib
import re
import sys

sys.path.insert(0, str(pathlib.Path(__file__).parent))  # python -I drops the script dir
from fetch_job import QUEUES, WORKSPACE, blob_url, get, load_queue

TEST_DANDISETS = {"001849"}
# the main queue also holds the LFP pipeline's capsules
PIPELINE = "aind+ephys"
# a partial success also has a step that failed for good; it only kept a postprocessed Zarr or an NWB file
FAILED_STATUSES = {"failed", "partial_success"}
SECTIONS = {"Caused by:", "Command executed:", "Command exit status:", "Command output:", "Command error:"}
BLOCK_END = re.compile(r"^(Work dir:|Container:|Tip:)")
LOG_PREFIX = re.compile(r"^\w{3}-\d{2} \d{2}:\d{2}:\d{2}\.\d{3} \[[^\]]*\] \w+\s+\S+ - ")
EXCEPTION = re.compile(
    r"^(?:[A-Za-z_][\w.]*\.)?(?:[A-Z]\w*(?:Error|Exception|Warning|Interrupt|Exit)|Exception"
    r"|BrokenProcessPool|StopIteration)\b:?(?:\s|$)"
)
ANSI = re.compile(r"\x1b\[[0-9;]*[A-Za-z]")
GENERIC = re.compile(r"\b(error|fatal|failed|exception|killed|denied|not found|no such|traceback)\b", re.I)
EXIT_LABELS = {137: "Killed (exit status 137 — likely out of memory)", 140: "Time limit exceeded (exit status 140)"}
SYNTHETIC = re.compile(r"^(?:Killed|Time limit exceeded|Exit status \d+) \(")
MAX_LEN = 400
# some job ids carry a numeric suffix, as in job-26070516c9af-2
JOB_ID = re.compile(r"\bjob-[0-9a-f]{12}(?:-\d+)?\b")
# a record heads each cause "### Cause 4" or "#### Cause 4A", which GitHub anchors as #cause-4 and #cause-4a
CAUSE_HEADING = re.compile(r"^#{2,6} Cause (\d+[A-Z]?)\s*$")
CAUSE_LINK = re.compile(r"\]\((\d{4}-\d{2}-\d{2}(?:-\d+)?\.md#cause-[0-9a-z]+)\)")


def clean(line, /):
    return LOG_PREFIX.sub("", ANSI.sub("", line or "")).removeprefix("+ ").strip()


def key_line(lines, /):
    for i, line in enumerate(lines):
        if line.startswith("Exception ignored in"):
            lines = lines[:i]
            break
    for pat in (EXCEPTION, GENERIC):
        for line in reversed(lines):
            if pat.search(line) if pat is GENERIC else pat.match(line):
                return line
    return None


def extract_failure(text, /):
    if not text:
        return None, None, None
    lines = text.split("\n")
    start = next((i for i in range(len(lines) - 1, -1, -1) if "Error executing process" in lines[i]), -1)
    if start == -1:
        for raw in reversed(lines):
            line = clean(raw)
            if line and (EXCEPTION.match(line) or re.search(r"\bERROR\b", raw)):
                return None, None, line[:MAX_LEN]
        return None, None, None
    m = re.search(r"Error executing process > '([^']+)'", lines[start])
    process = (m.group(1).split("(")[0].strip() if m else "") or None
    sections, cur = {}, None
    for raw in lines[start + 1 :]:
        t = raw.strip()
        if BLOCK_END.match(t):
            break
        if t in SECTIONS:
            cur = t
            sections[cur] = []
        elif cur and t:
            sections[cur].append(t)
    exit_text = (sections.get("Command exit status:") or [None])[0]
    exit_status = int(exit_text) if exit_text and re.fullmatch(r"-?\d+", exit_text) else None
    msg = key_line(sections.get("Command error:", [])) or key_line(sections.get("Command output:", []))
    if not (msg and EXCEPTION.match(msg)) and exit_status in EXIT_LABELS:
        msg = EXIT_LABELS[exit_status]
    elif msg is None:
        msg = (
            f"Exit status {exit_status} (no error message in log)"
            if exit_status is not None
            else (sections.get("Caused by:") or [None])[0]
        )
    return process, exit_status, clean(msg)[:MAX_LEN] if msg else None


def signature(msg, /):
    if not msg:
        return None
    if SYNTHETIC.match(msg):
        return msg
    if "Join mismatch for the following entries" in msg or "produced no output" in msg:
        # differs from the page: drop the per-recording key/paths so these form one group.
        # Pipeline 1.5.3 and later report the same head-job stop as "Recording <id>: <step> produced no output".
        return "nextflow.exception.AbortOperationException: Join mismatch for the following entries: <recording>"
    s = clean(msg)
    s = re.sub(r"https?://\S+", "<url>", s)
    s = re.sub(r"(^|[\s\"'`=:(,])/[^\s\"'`),]+", r"\1<path>", s)
    s = re.sub(r"\b[0-9a-f]{8}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{12}\b", "<id>", s, flags=re.I)
    s = re.sub(r"\b0x[0-9a-f]+\b", "<addr>", s, flags=re.I)
    s = re.sub(r"\b[0-9a-f]{7,}\b", "<hash>", s, flags=re.I)
    s = re.sub(r"\b\d+(?:\.\d+)*\b", "<n>", s)
    return re.sub(r"\s+", " ", s).strip()


def listed_before(directory, /):
    """Job id -> where the records in this folder already name it: "<record>#cause-<n>", else "<record>"."""
    listed = {}
    for path in sorted(pathlib.Path(directory).glob("*.md")):
        if path.name == "README.md":
            continue
        section = None
        for line in path.read_text().splitlines():
            heading = CAUSE_HEADING.match(line)
            if heading:
                section = f"cause-{heading.group(1).lower()}"
            # a "Seen before" line names its jobs beside a link to the record that holds their cause
            link = CAUSE_LINK.search(line)
            where = link.group(1) if link else f"{path.name}#{section}" if section else path.name
            for job_id in JOB_ID.findall(line):
                listed.setdefault(job_id, set()).add(where)
    return {job_id: sorted(places) for job_id, places in listed.items()}


def scan(job, /):
    names = [p.rsplit("/", 1)[1] for p in job["logs"]]
    name = (
        "nextflow.log"
        if "nextflow.log" in names
        else next(iter(sorted(n for n in names if n.endswith("_slurm.log"))), None)
    )
    text = fetch_error = None
    if name:
        try:
            text = get(blob_url(job["logs"][f"{job['prefix']}logs/{name}"])).decode(errors="replace")
        except Exception as error:
            # one unreadable log must not stop the triage, nor pass for a job with no error details
            fetch_error = f"{name} not read: {type(error).__name__}: {error}"
    process, exit_status, msg = extract_failure(text)
    msg = msg or fetch_error
    return dict(job, log=name, process=process, exit_status=exit_status, message=msg, signature=signature(msg))


def main():
    ap = argparse.ArgumentParser()
    ap.add_argument("--archive", action="store_true", help="also scan the archive queue")
    ap.add_argument("--version", nargs="+", help="only jobs run with these pipeline versions (leading 'v' optional)")
    ap.add_argument("--since", help="only jobs that failed on or after this date (YYYY-MM-DD)")
    ap.add_argument("--until", help="only jobs that failed on or before this date (YYYY-MM-DD)")
    ap.add_argument("--records", help="folder of earlier records, to flag the jobs they already name")
    ap.add_argument("--json", default=str(WORKSPACE / "jobs" / "issues.json"))
    args = ap.parse_args()
    listed = listed_before(args.records) if args.records else {}

    versions = {v.lstrip("v") for v in args.version or []}
    jobs = []
    for source in ["main", "archive"] if args.archive else ["main"]:
        rows, paths = load_queue(QUEUES[source])
        by_job = {}
        for p in paths:
            by_job.setdefault(p["job_id"], []).append(p)
        for r in rows:
            if r["status"] not in FAILED_STATUSES or (source == "main" and r["dandiset_id"] in TEST_DANDISETS):
                continue
            if r.get("pipeline", PIPELINE) != PIPELINE:
                continue
            if versions and r["version"].lstrip("v") not in versions:
                continue
            # a job can fail weeks after it was created, after its time-limit requeues;
            # the timestamps are ISO, so date strings compare in order
            day = (r.get("job_completion_time") or r["created_at"])[:10]
            if (args.since and day < args.since) or (args.until and day > args.until):
                continue
            ps = by_job.get(r["job_id"], [])
            prefix = ps[0]["path"].split(f"/{r['job_id']}/")[0] + f"/{r['job_id']}/" if ps else ""
            logs = {p["path"]: p["content_id"] for p in ps if p["path"].startswith(prefix + "logs/")}
            jobs.append(
                dict(
                    job_id=r["job_id"],
                    source=source,
                    dandiset=r["dandiset_id"],
                    asset=r["within_dandiset_path"],
                    version=r["version"],
                    created=r["created_at"][:10],
                    failed=day,
                    prefix=prefix,
                    logs=logs,
                )
            )

    if not jobs:
        # an empty list, so an issues.json left by an earlier run is not taken for this one
        pathlib.Path(args.json).parent.mkdir(parents=True, exist_ok=True)
        pathlib.Path(args.json).write_text("[]\n")
        print("no failed jobs match")
        return
    with concurrent.futures.ThreadPoolExecutor(6) as ex:
        scanned = list(ex.map(scan, jobs))

    groups = {}
    for j in scanned:
        j.pop("logs"), j.pop("prefix")
        j["listed_before"] = listed.get(j["job_id"], [])
        groups.setdefault(j["signature"], []).append(j)
    ordered = sorted(groups.items(), key=lambda kv: (kv[0] is None, -len(kv[1]), str(kv[0])))
    out = []
    for rank, (sig, js) in enumerate(ordered, 1):
        g = dict(
            rank=rank,
            signature=sig,
            example=js[0]["message"],
            count=len(js),
            processes=collections.Counter(j["process"] for j in js),
            exit_statuses=collections.Counter(j["exit_status"] for j in js),
            versions=collections.Counter(j["version"] for j in js),
            dandisets=collections.Counter(j["dandiset"] for j in js),
            first=min(j["failed"] for j in js),
            last=max(j["failed"] for j in js),
            jobs=js,
        )
        out.append(g)
        print(f"#{rank} [{len(js)} jobs, {100 * len(js) / len(scanned):.0f}%] {g['example'] or '(no error details)'}")
        print(
            f"   process {dict(g['processes'])} exit {dict(g['exit_statuses'])} version {dict(g['versions'])} "
            f"dandisets {dict(g['dandisets'])} {g['first']} -> {g['last']}"
        )
        print("   jobs: " + " ".join(j["job_id"] for j in js))
        named = {}
        for j in js:
            for place in j["listed_before"]:
                named.setdefault(place, []).append(j["job_id"])
        for place, job_ids in sorted(named.items()):
            print(f"   already in {place}: " + " ".join(job_ids))
    pathlib.Path(args.json).parent.mkdir(parents=True, exist_ok=True)
    pathlib.Path(args.json).write_text(json.dumps(out, indent=2, default=str))
    print(f"\n{len(scanned)} failed jobs, {len(out)} groups -> {args.json}")


if __name__ == "__main__":
    main()
