"""Combine per-issue reports into one markdown record, kept in docs/assessments/ and fit to post as an issue comment.

usage: python3 -I build_report.py --intro v1.5.2-intro.md --out 2026-12-07.md \
           reports/001-*.md reports/002-*.md ...

Pass the reports of new causes only, or none when every cause was seen before.

intro.md holds the title, the scope paragraph and the cross-report sections (Summary, Seen before,
Actions by owner, Confidence). The script adds a plain-text Contents list before the intro's first "## " heading,
then a "## Reports" section with one "### Cause <n>" heading per report and one "#### Cause <n><part>" per
"## A./B." part. GitHub anchors those headings as #cause-4 and #cause-4a, so later records link a cause as
2026-11-30.md#cause-4a. The headings stay visible. Everything from one heading to the next is collapsed under the
report's or the part's title, and Evidence and Reproduce are collapsed again inside it. A "---" rule separates
each cause from the next, the parts of a report included.
GitHub issue comments have no working in-page anchors, so the Contents list has no links.
"""

import argparse
import pathlib
import re

COLLAPSED = ("Evidence", "Reproduce")


def collapse(*, text, number):
    """One report -> "Cause <n>" and "Cause <n><part>" headings, each over a collapsed section of its own."""
    cause = str(int(number))
    out, stack, fence = [], [], False  # stack: heading levels of the open <details>

    def close(level, /):
        while stack and stack[-1] >= level:
            stack.pop()
            out.extend(["", "</details>", ""])

    title, parts = None, []
    for line in text.splitlines():
        if line.startswith("```"):
            fence = not fence
        m = None if fence else re.match(r"^(#+) (.*)", line)
        if m:
            level, head = len(m.group(1)), m.group(2)
            part = re.match(r"([A-Z])\. (.*)", head) if level == 2 else None
            # a cause heading sits outside every <details>, so a link to it lands on something visible
            close(1 if part else level)
            if level == 1:
                # the heading stays this short so GitHub's anchor for it is exactly cause-<n>
                title = f"Cause {cause}: {head}"
                out += [f"### Cause {cause}", "", f"<details><summary><b>{head}</b></summary>", ""]
                stack.append(1)
                continue
            if part:
                parts.append(f"Cause {cause}{part.group(1)}: {part.group(2)}")
                out += [
                    "---",
                    "",
                    f"#### Cause {cause}{part.group(1)}",
                    "",
                    f"<details><summary><b>{part.group(2)}</b></summary>",
                    "",
                ]
                stack.append(2)
                continue
            if any(word in head for word in COLLAPSED):
                out += [f"<details><summary><b>{head}</b></summary>", ""]
                stack.append(level)
                continue
            line = "##" + line  # two levels down: reports sit under the record's "## Reports"
        elif not fence and line.strip() == "---":
            continue  # separators are redundant between headed sections
        out.append(line)
    close(1)
    assert title, f"report {number} has no '# ' title"
    return title, parts, "\n".join(out)


def main():
    ap = argparse.ArgumentParser()
    ap.add_argument("--intro", required=True)
    ap.add_argument("--out", required=True)
    ap.add_argument("reports", nargs="*")
    args = ap.parse_args()

    intro = pathlib.Path(args.intro).read_text().rstrip() + "\n"
    blocks, contents = [], []
    for path in sorted(args.reports):
        title, parts, block = collapse(text=pathlib.Path(path).read_text(), number=pathlib.Path(path).name[:3])
        blocks.append(block.strip("\n"))
        contents += [f"  - {title}"] + [f"    - {p}" for p in parts]

    sections = re.findall(r"^## (.+)$", intro, re.M)
    toc = "## Contents\n\n" + "".join(f"- {s}\n" for s in sections)
    if contents:
        toc += "- Reports, one section per new cause:\n" + "\n".join(contents) + "\n"
    toc += "\n"
    first = re.search(r"^## ", intro, re.M)
    intro = intro[: first.start()] + toc + intro[first.start() :] if first else intro + "\n" + toc
    body = "\n\n---\n\n".join(blocks)
    record = intro.rstrip() + "\n"
    if blocks:
        record = intro + "\n## Reports\n\nOne section per new cause. Click a title to expand it.\n\n" + body + "\n"
    pathlib.Path(args.out).write_text(record)
    assert body.count("<details>") == body.count("</details>")
    print(
        f"{args.out}: {len(blocks)} reports, {len(body):,} chars of reports, {len(intro) + len(body):,} total "
        "(a GitHub comment holds at most 65,536)"
    )


if __name__ == "__main__":
    main()
