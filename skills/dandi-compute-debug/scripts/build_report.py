"""Combine per-issue reports into one markdown report that reads well as a GitHub issue comment.

usage: python3 -I build_report.py --intro v1.5.2-intro.md --out 2026-12-07-v1.5.2-common-issues.md \
           reports/001-*.md reports/002-*.md ...

Pass the reports of new causes only, or none when every cause was seen before.

intro.md holds the title, the scope paragraph and the cross-report sections (Summary, Seen before,
Actions by owner, Confidence). The script adds a plain-text Contents list before the intro's first "## " heading,
then appends every report as a collapsed <details> section: "A./B." parts nested inside it, and every
"Evidence" section collapsed too. GitHub issue comments have no working in-page anchors, so there are no links.
Each report opens with one anchor per Summary row (cause-4, cause-4a, cause-4b), outside its <details>, so later
records can link to it, as in 2026-11-30.md#cause-4a, from the repository's rendered file.
"""

import argparse
import pathlib
import re


def collapse(*, text, number):
    """One report -> a <details> block, its A./B. parts and Evidence sections nested <details>."""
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
            if level == 1:
                title = f"{number}. {head}"
                out += [f"<details><summary><b>{title}</b></summary>", ""]
                stack.append(1)
                continue
            close(level)
            if level == 2 and re.match(r"[A-Z]\. ", head):
                parts.append(head)
                out += [f"<details><summary><b>{head}</b></summary>", ""]
                stack.append(level)
                continue
            if "Evidence" in head:
                out += [f"<details><summary><b>{head}</b></summary>", ""]
                stack.append(level)
                continue
            line = "#" + line  # one level down: reports sit under the combined title
        elif not fence and line.strip() == "---":
            continue  # separators are redundant between collapsed sections
        out.append(line)
    close(1)
    assert title, f"report {number} has no '# ' title"
    return title, parts, "\n".join(out)


def anchors(*, number, parts):
    """The anchors a report opens with: its number, then one per part, as the Summary numbers them."""
    cause = str(int(number))
    names = [cause] + [cause + part[0].lower() for part in parts]
    line = "".join(f'<a name="cause-{name}"></a>' for name in names)
    return line


def main():
    ap = argparse.ArgumentParser()
    ap.add_argument("--intro", required=True)
    ap.add_argument("--out", required=True)
    ap.add_argument("reports", nargs="*")
    args = ap.parse_args()

    intro = pathlib.Path(args.intro).read_text().rstrip() + "\n"
    blocks, contents = [], []
    for path in sorted(args.reports):
        number = pathlib.Path(path).name[:3]
        title, parts, block = collapse(text=pathlib.Path(path).read_text(), number=number)
        blocks.append(anchors(number=number, parts=parts) + "\n\n" + block)
        contents += [f"  - {title}"] + [f"    - {p}" for p in parts]

    sections = re.findall(r"^## (.+)$", intro, re.M)
    toc = "## Contents\n\n" + "".join(f"- {s}\n" for s in sections)
    if contents:
        toc += "- Detailed reports, below (click a title to expand):\n" + "\n".join(contents) + "\n"
    toc += "\n"
    first = re.search(r"^## ", intro, re.M)
    intro = intro[: first.start()] + toc + intro[first.start() :] if first else intro + "\n" + toc
    body = "\n\n".join(blocks)
    record = intro.rstrip() + "\n"
    if blocks:
        record = (
            intro + "\n---\n\nThe detailed reports follow, one collapsed section per report. "
            "Click a title to expand it.\n\n" + body
        )
    pathlib.Path(args.out).write_text(record)
    assert body.count("<details>") == body.count("</details>")
    print(
        f"{args.out}: {len(blocks)} reports, {len(body):,} chars of reports, {len(intro) + len(body):,} total "
        "(a GitHub comment holds at most 65,536)"
    )


if __name__ == "__main__":
    main()
