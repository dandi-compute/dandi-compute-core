"""
The email of the runner's Check backup workflow, composed from what its checks found.

The checks of dandi-compute-runner's `.github/workflows/check-backup.yml` hand over what they found
as tab-separated records (their `data` outputs) and, for `dandicompute backup copies report` and
`dandicompute backup pending-deletions`, the command's own text. This lays it out as a verdict for
the subject and a line per check for the body, then the details of what failed or warned. What
fails a check and what only warns is decided by the workflow. The marks here follow it.

- ❌ a check that fails its job, and so sends the email.
- ⚠️ what the workflow only warns about.
- ✅ the rest, and ❔ a check that did not run or did not report.
"""

import collections
import dataclasses
import json
import re

import beartype

_FAIL, _WARN, _OK, _UNKNOWN = "❌", "⚠️", "✅", "❔"

# The short names of the backup jobs, in the order of the email.
_JOB_NAMES = {
    "dc-Backup-Blobs": "Blobs",
    "dc-Backup-Nonblobs": "Nonblobs",
    "dc-Update-Backup-Dashboard": "Update-Dashboard",
    "dc-Verify-Checksums": "Verify-Checksums",
    "dc-Verify-Blobs": "Verify-Blobs",
    "dc-Backup-Priority-Blobs": "Priority-Blobs",
}
_STATE_WORDS = {
    "TIMEOUT": "timed out",
    "PREEMPTED": "preempted",
    "CANCELLED": "cancelled",
    "NODE_FAIL": "lost their node",
    "BOOT_FAIL": "failed to boot",
    "OUT_OF_MEMORY": "out of memory",
    "DEADLINE": "hit their deadline",
    "FAILED": "failed",
}
# How many job IDs, blobs and log lines the details show.
_IDS_SHOWN = 12
_ITEMS_SHOWN = 5
_LOG_LINES_SHOWN = 3
_LINE_WIDTH = 160


@beartype.beartype
@dataclasses.dataclass(frozen=True)
class CheckEmail:
    """The subject and plain-text body of the Check backup email."""

    subject: str
    body: str


@beartype.beartype
@dataclasses.dataclass
class _Line:
    mark: str
    text: str


@beartype.beartype
@dataclasses.dataclass
class _Report:
    lines: list[_Line] = dataclasses.field(default_factory=list)
    # The details of each line, by the line's position.
    details: dict[int, list[str]] = dataclasses.field(default_factory=dict)

    def add(self, *, mark: str, text: str) -> list[str]:
        """Add a line, and return the list its details go in."""
        self.lines.append(_Line(mark=mark, text=text))
        return self.details.setdefault(len(self.lines) - 1, [])


@beartype.beartype
def _records(text: str | None, /) -> list[list[str]]:
    """The tab-separated records of a `data` output."""
    return [line.split("\t") for line in (text or "").splitlines() if line.strip()]


@beartype.beartype
def _number(value: str | int, /) -> str:
    return f"{int(value):,}"


@beartype.beartype
def _clip(*, text: str, width: int = _LINE_WIDTH) -> str:
    text = text.rstrip()
    return text if len(text) <= width else text[: width - 1] + "…"


@beartype.beartype
def _hours(elapsed: str, /) -> float:
    """SLURM's [D-]HH:MM:SS in hours."""
    days, _, clock = elapsed.rpartition("-")
    parts = [int(part) for part in clock.split(":")] if clock else [0]
    while len(parts) < 3:
        parts.insert(0, 0)
    return int(days or 0) * 24 + parts[0] + parts[1] / 60 + parts[2] / 3600


@beartype.beartype
def _duration(elapsed: str, /) -> str:
    value = _hours(elapsed)
    if value < 1:
        return f"{max(1, round(value * 60))} min"
    return f"{round(value)} h"


@beartype.beartype
def _short_date(timestamp: str, /) -> str:
    """2026-12-03T22:00:05 as 12-03 22:00."""
    match = re.match(r"\d{4}-(\d\d-\d\d)T(\d\d:\d\d)", timestamp or "")
    return f"{match[1]} {match[2]}" if match else (timestamp or "?")


@beartype.beartype
def _compact_ids(ids: list[str], /) -> str:
    """At most _IDS_SHOWN job IDs, those of an array job's tasks as 31419544_[0,4,7]."""
    shown, hidden = ids[:_IDS_SHOWN], len(ids) - _IDS_SHOWN
    groups: dict[str, list[str]] = {}
    for job_id in shown:
        array, _, task = job_id.partition("_")
        groups.setdefault(array, []).append(task)
    parts = []
    for array, tasks in groups.items():
        if tasks == [""]:
            parts.append(array)
        elif len(tasks) == 1:
            parts.append(f"{array}_{tasks[0]}")
        else:
            parts.append(f"{array}_[{','.join(tasks)}]")
    return ", ".join(parts) + (f" +{hidden} more" if hidden > 0 else "")


@beartype.beartype
def _describe_tasks(tasks: list[list[str]], /) -> list[str]:
    """Tasks ([id, state, exit, elapsed]) grouped by how they ended, e.g. "5 timed out at 48 h"."""
    by_state: dict[str, list[list[str]]] = collections.OrderedDict()
    for task in tasks:
        by_state.setdefault(task[1].split(" ")[0], []).append(task)
    phrases = []
    for state, group in by_state.items():
        words = _STATE_WORDS.get(state, state.lower())
        if state == "FAILED":
            codes = sorted({task[2] for task in group})
            words += f" (exit {', '.join(codes)})"
        spans = sorted({_duration(task[3]) for task in group}, key=lambda span: _hours_of(span))
        span = f"at {spans[0]}" if len(spans) == 1 else f"after {spans[0]}–{spans[-1]}"
        if len(group) == 1:
            phrases.append(f"{words} after {spans[0]} ({group[0][0]})")
        else:
            phrases.append(f"{len(group)} {words} {span}")
    return phrases


@beartype.beartype
def _hours_of(span: str, /) -> float:
    value, unit = span.split(" ")
    return float(value) / (60 if unit == "min" else 1)


@beartype.beartype
def _no_report(*, name: str, result: str) -> _Line:
    if result in ("skipped", "cancelled", ""):
        return _Line(mark=_UNKNOWN, text=f"{name}: not run ({result or 'no result'})")
    return _Line(mark=_FAIL if result == "failure" else _UNKNOWN, text=f"{name}: no report ({result}); see the run")


@beartype.beartype
def _backup_jobs(*, job: dict, report: _Report) -> None:
    result = job.get("result", "")
    outputs = job.get("outputs") or {}
    data = _records(outputs.get("data"))
    if not data:
        report.lines.append(_no_report(name="Backup jobs", result=result))
        return
    jobs = [row[1:] for row in data if row[0] == "job"]
    tasks: dict[str, dict[str, list[list[str]]]] = collections.defaultdict(lambda: collections.defaultdict(list))
    for row in data:
        if row[0] == "task":
            tasks[row[1]][row[2]].append(row[3:])
    logs: dict[tuple[str, str], list[str]] = collections.OrderedDict()
    for row in data:
        if row[0] == "log":
            logs.setdefault((row[1], row[2]), []).append(row[3] if len(row) > 3 else "")
        elif row[0] == "nolog":
            logs.setdefault((row[1], row[2]), [])
    placement = {row[1]: row[2] == "1" for row in data if row[0] == "placement"}
    mismatch_count = next((int(row[1]) for row in data if row[0] == "mismatches"), 0)
    window = next((row[1] for row in data if row[0] == "window"), "24")

    mismatches = [line.strip() for line in (outputs.get("mismatches") or "").splitlines() if line.strip()]

    passed = []
    for name, state, completed, mismatch_tasks, failed, others, in_progress, earliest in jobs:
        short = _JOB_NAMES.get(name, name.removeprefix("dc-"))
        failed_tasks = tasks[name]["failed"]
        other_tasks = tasks[name]["other"]
        running = f"{in_progress} running" if int(in_progress) else ""
        if state == "missing":
            text = f"{short}: not submitted in {window} h"
            if int(in_progress):
                text += f"; the one submitted {_short_date(earliest)} is still pending or running"
            report.add(mark=_FAIL, text=text).append(
                f"{short}: check the crontab and the last backup.sh submission in the global logs."
            )
            continue
        if state == "waiting":
            passed.append(f"{short} running since {_short_date(earliest)}")
            continue
        problems = []
        if int(failed):
            if name in placement:
                problems.append("misplaced or missing blob heads" if placement[name] else "the check itself failed")
            problems.extend(_describe_tasks(failed_tasks) or [f"{failed} failed"])
            if int(failed) > len(failed_tasks) > 0:
                problems.append(f"+{int(failed) - len(failed_tasks)} more failed")
        if int(mismatch_tasks):
            problems.append(
                f"{_number(mismatch_count)} blob{'' if mismatch_count == 1 else 's'} mismatched, copies deleted"
            )
        if int(others):
            problems.extend(_describe_tasks(other_tasks) or [f"{others} ended early"])
            if int(others) > len(other_tasks) > 0:
                problems.append(f"+{int(others) - len(other_tasks)} more ended early")
        if not problems:
            passed.append(f"{short} {completed}" + (f" (+{running})" if running else ""))
            continue
        mark = _FAIL if int(failed) or int(mismatch_tasks) else _WARN
        counts = [f"{completed} done"]
        if name == "dc-Verify-Checksums" and not int(mismatch_tasks):
            counts.append("0 mismatches")
        if running:
            counts.append(running)
        details = report.add(mark=mark, text=f"{short}: " + " · ".join(problems + counts))

        if int(failed) and placement.get(name):
            details.append(
                f"{short}: the log's [MISPLACED]/[MISSING] lines name the heads; nothing was deleted. "
                "The blob backup refills missing heads. For misplaced ones run the Cleanup misplaced blobs workflow "
                "(dry run, then apply)."
            )
        if len(failed_tasks) > 1:
            details.append(f"{short} failed: {_compact_ids([task[0] for task in failed_tasks])}")
        if len(other_tasks) > 1:
            states = {task[1].split(" ")[0] for task in other_tasks}
            label = _STATE_WORDS.get(states.pop(), "ended early") if len(states) == 1 else "ended early"
            details.append(f"{short} {label}: {_compact_ids([task[0] for task in other_tasks])}")
        for (log_job, task_id), tail in logs.items():
            if log_job != name:
                continue
            if not tail:
                details.append(f"{short} {task_id}: no log")
                continue
            details.append(f"{short} {task_id} log tail:")
            details.extend(f"    | {_clip(text=line)}" for line in tail[-_LOG_LINES_SHOWN:])
        if int(mismatch_tasks) and mismatches:
            details.append("Mismatched blobs, recopied by the next blob backup:")
            details.extend(
                f"    {_clip(text=line)}" for line in mismatches[:_ITEMS_SHOWN] if not line.startswith("...")
            )
            if mismatch_count > _ITEMS_SHOWN:
                details.append(f"    +{_number(mismatch_count - _ITEMS_SHOWN)} more in the checksum mismatch ledger")
    if passed:
        report.add(mark=_OK, text=" · ".join(passed))


_LEDGER_WINDOW = re.compile(r"^In the last (\S+) days: (\d+) copies of (\d+) distinct blobs\.", re.M)
_LEDGER_REPEATS = re.compile(
    r"^(\d+) blobs were ever copied more than once, in (\d+) later copies: (\d+) unexplained", re.M
)
_LEDGER_RECENT = re.compile(r"^(\d+) unexplained copies of blobs copied before, in the last", re.M)


@beartype.beartype
def _mirror_growth(*, job: dict, report: _Report) -> None:
    result = job.get("result", "")
    outputs = job.get("outputs") or {}
    data = {row[0]: row[1:] for row in _records(outputs.get("data"))}
    if not data:
        report.lines.append(_no_report(name="Copies", result=result))
        return
    days = data.get("days", ["3"])[0]
    log_count, arrays, log_copies, log_distinct = (data.get("logs") or ["0", "0", "0", "0"])[:4]
    ledger = outputs.get("ledger") or ""
    ledger_status = int((data.get("ledger_status") or ["0"])[0])
    mark = _OK
    parts = []

    window = _LEDGER_WINDOW.search(ledger)
    if window:
        copies = f"{_number(window[2])} blobs"
        if window[2] != window[3]:
            copies += f" ({_number(window[3])} distinct)"
        parts.append(copies)
    else:
        parts.append(f"{_number(log_copies)} blobs in logs")
    repeats = _LEDGER_REPEATS.search(ledger)
    recent = _LEDGER_RECENT.search(ledger)
    if ledger_status == 1:
        mark = _FAIL
        parts.append(f"{recent[1] if recent else 'some'} unexplained repeats in {days} d")
    elif ledger_status:
        mark = _WARN
        parts.append(f"ledger unreadable (exit {ledger_status})")
    elif repeats:
        text = f"{_number(repeats[2])} repeats ever, {repeats[3]} unexplained"
        if "The latest unexplained ones" in ledger:
            mark = _WARN
        parts.append(text)
    elif "No blob was ever copied more than once" in ledger:
        parts.append("0 repeats")

    if "bucket" in data:
        then, now = int(data["bucket"][0]), int(data["bucket"][1])
        parts.append(f"bucket {now - then:+,}")
    else:
        mark = _WARN if mark == _OK else mark
        parts.append("bucket growth unknown")
    if "backfill_failed" in data:
        mark = _WARN if mark == _OK else mark
        parts.append("ledger not backfilled")
    if "not_growing" in data:
        mark = _FAIL
        parts.insert(0, "NOT GROWING")
    details = report.add(mark=mark, text=f"Copies ({days} d): " + " · ".join(parts))

    if mark == _OK:
        return
    if "not_growing" in data:
        details.append(
            f"Copies: {log_count} task logs of {arrays} blob arrays in {days} d show {_number(log_copies)} copies"
            f" ({_number(log_distinct)} distinct)."
            + (" No `cp s3://` lines may mean s5cmd's output no longer reaches the logs." if int(log_count) else "")
        )
    if "bucket" not in data and data.get("bucket_note"):
        details.append(f"Bucket growth unknown: {data['bucket_note'][0]}")
    if ledger_status or repeats:
        # The ledger's own list of repeats, as dandicompute writes it, kept short.
        listed = [line.strip() for line in ledger.splitlines() if line.startswith("  ")]
        if ledger_status and not listed:
            listed = [line for line in ledger.splitlines() if line.strip()]
        if listed:
            details.append("Repeats:")
            details.extend(f"    {_clip(text=line)}" for line in listed[:_ITEMS_SHOWN])


@beartype.beartype
def _deletions(*, job: dict, report: _Report) -> None:
    result = job.get("result", "")
    outputs = job.get("outputs") or {}
    text = (outputs.get("report") or "").strip()
    status = outputs.get("status", "")
    if not text:
        report.lines.append(_no_report(name="Deletions", result=result))
        return
    first = text.splitlines()[0]
    if first.startswith("No blob found missing from the bucket yet"):
        report.add(mark=_OK, text="Deletions: none pending")
    elif match := re.match(r"No mirrored blob is more than (\S+) days past its deletion date \((.*)\)\.$", first):
        report.add(mark=_OK, text=f"Deletions: none overdue ({match[2]})")
    elif match := re.match(r"(\d+) mirrored blobs? (?:is|are) more than (\S+) days past", first):
        details = report.add(mark=_FAIL, text=f"Deletions: {match[1]} overdue by >{match[2]} d")
        listed = [line.strip() for line in text.splitlines()[1:] if line.strip()]
        details.append("Overdue deletions:")
        details.extend(f"    {_clip(text=line)}" for line in listed[:_ITEMS_SHOWN])
    else:
        mark = _OK if status == "0" or (not status and result == "success") else _FAIL
        report.add(mark=mark, text=f"Deletions: {_clip(text=first, width=100)}")


@beartype.beartype
def _dashboard(*, job: dict, report: _Report) -> None:
    result = job.get("result", "")
    data = _records((job.get("outputs") or {}).get("data"))
    if not data:
        report.lines.append(_no_report(name="Dashboard", result=result))
        return
    mark = _OK
    parts = []
    checksums = None
    for row in data:
        if row[0] == "checksums":
            checksums = row[1] if len(row) > 1 else ""
        elif row[0] == "unreadable":
            report.add(mark=_FAIL, text="Dashboard: could not be read")
            return
        if row[0] == "updated":
            updated, stale, stale_days = row[1], row[2] == "1", row[3]
            if stale:
                mark = _FAIL
                parts.append(f"NOT UPDATED for >{stale_days} d (last {_short_date(updated) if updated else 'never'})")
            else:
                parts.append(f"updated {_short_date(updated)}")
        elif row[0] == "partition":
            partition, usage, percent, over = row[1], row[2], row[3], row[4] == "1"
            if not percent:
                mark = _FAIL
                parts.append(f"{partition} unreadable ({usage})")
            else:
                text = f"{partition} {float(percent):.1f}%"
                if over:
                    mark = _FAIL
                    text += f" FULL (>{row[5]}%)"
                parts.append(text)
    report.add(mark=mark, text="Dashboard: " + " · ".join(parts))
    if checksums is not None:
        _checksum_coverage(total_json=checksums, report=report)


@beartype.beartype
def _size(number_of_bytes: int, /) -> str:
    """A size in at most three significant digits, e.g. 712 TB or 1.2 TB."""
    value = float(number_of_bytes)
    for unit in ("B", "kB", "MB", "GB", "TB"):
        if value < 999.5:
            return f"{value:.3g} {unit}"
        value /= 1000
    return f"{value:.3g} PB"


@beartype.beartype
def _checksum_coverage(*, total_json: str, report: _Report) -> None:
    """One line from the total of the dashboard's data/checksums.json, warning only of heads not run lately."""
    try:
        total = json.loads(total_json)
        mirrored, current = int(total["mirrored_bytes"]), int(total["current_bytes"])
    except (ValueError, KeyError, TypeError):
        report.add(mark=_WARN, text="Checksums: coverage unreadable")
        return
    stale = total.get("stale_heads") or []
    if mirrored == 0:
        report.add(mark=_WARN, text="Checksums: no coverage recorded")
        return
    # Rounded down, so that 100% means every blob is current.
    percent = int(current * 100 // mirrored)
    parts = [f"{percent}% current ({_size(current)}/{_size(mirrored)})"]
    if int(total.get("never_read_bytes") or 0):
        parts.append(f"{_size(int(total['never_read_bytes']))} never read")
    if int(total.get("overdue_bytes") or 0):
        parts.append(f"{_size(int(total['overdue_bytes']))} overdue")
    if total.get("oldest_checksum"):
        parts.append(f"oldest {total['oldest_checksum'][:10]}")
    mark = _OK
    if stale:
        mark = _WARN
        heads = ", ".join(stale) if len(stale) <= 4 else f"{len(stale)} heads"
        parts.append(f"no run in {total.get('stale_days', '?')} d: {heads}")
    details = report.add(mark=mark, text="Checksums: " + " · ".join(parts))
    if stale:
        details.append(
            f"Checksums: head{'s' if len(stale) > 1 else ''} {', '.join(stale)} recorded no run lately. Check the "
            "dc-Verify-Checksums tasks of those heads and their logs, verify_checksums_batch_*.out."
        )


@beartype.beartype
def compose_check_email(needs: dict, /) -> CheckEmail:
    report = _Report()
    if (needs.get("CheckEngaging") or {}).get("outputs", {}).get("online") == "false":
        report.add(mark=_UNKNOWN, text="Runner offline: jobs, copies and deletions not checked")
        on_runner = False
    else:
        on_runner = True
    if on_runner:
        _backup_jobs(job=needs.get("CheckBackupJobs") or {}, report=report)
        _mirror_growth(job=needs.get("CheckMirrorGrowth") or {}, report=report)
        _deletions(job=needs.get("CheckDeletions") or {}, report=report)
    _dashboard(job=needs.get("CheckDashboard") or {}, report=report)

    # Problems first, in the order of their checks, and their details in the same order.
    order = {_FAIL: 0, _WARN: 1, _UNKNOWN: 2, _OK: 3}
    positions = sorted(range(len(report.lines)), key=lambda position: order[report.lines[position].mark])
    lines = [report.lines[position] for position in positions]
    details = [detail for position in positions for detail in report.details.get(position, [])]
    counts = collections.Counter(line.mark for line in lines)

    verdict = []
    if counts[_FAIL]:
        names = [line.text.split(":")[0].split(" (")[0] for line in lines if line.mark == _FAIL]
        verdict.append(f"{counts[_FAIL]} failed" + (f" ({', '.join(names)})" if len(names) <= 2 else ""))
    if counts[_WARN]:
        verdict.append(f"{counts[_WARN]} warning" + ("s" if counts[_WARN] > 1 else ""))
    if counts[_UNKNOWN]:
        verdict.append(f"{counts[_UNKNOWN]} not checked")
    subject = "Backup check: " + (", ".join(verdict) or "all passed")

    body = [f"{line.mark} {line.text}" for line in lines]
    if details:
        body += ["", "Details"]
        body += [detail if detail.startswith("    ") else f"- {detail}" for detail in details]
    email = CheckEmail(subject=subject, body="\n".join(body) + "\n")
    return email
