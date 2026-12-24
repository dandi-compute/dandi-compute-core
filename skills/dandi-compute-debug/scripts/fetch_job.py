"""Fetch a dandi-compute job's metadata and logs, and print its first Nextflow error.

usage: python -I fetch_job.py <job_id | dandi-compute page URL> ... [--all] [--out DIR]

A page URL (e.g. ?view=dashboard&dandiset=001428&subject=aged-mice&session=after&status=failed)
selects every main-queue job matching its dandiset/subject/session/status/job filters, and implies --all.
It must set at least one of dandiset, subject, session or job.
Looks each job up in the main queue (Dandiset 001697) and the archive (001873),
downloads every file under the job's logs/ into <out>/<job_id>/logs/ (with --all, every
file of the job into <out>/<job_id>/ at its path in the capsule; Zarr assets are only listed), writes
<out>/<job_id>/job.json, and prints the source NWB S3 URL plus the failed-process block.
Stdlib only, no credentials: everything is on the public dandiarchive bucket.
"""

import argparse
import csv
import io
import json
import os
import pathlib
import re
import sys
import urllib.parse
import urllib.request


def find_checkout(directory, /):
    """The nearest directory, from this one up, that holds a .git entry, else this one."""
    for candidate in (directory, *directory.parents):
        if (candidate / ".git").exists():
            return candidate
    return directory


# the workspace (jobs/, reports/, repro/, drafts/): $DANDI_DEBUG_DIR, else dandi-compute-debug/ at the root of the
# current Git checkout, so a command run from inside the workspace still finds the same one
WORKSPACE = pathlib.Path(
    os.environ.get("DANDI_DEBUG_DIR", find_checkout(pathlib.Path.cwd()) / "dandi-compute-debug")
).resolve()

QUEUES = {"main": "001697", "archive": "001873"}
S3 = "https://dandiarchive.s3.amazonaws.com"


def get(url, /):
    with urllib.request.urlopen(url, timeout=120) as r:
        return r.read()


def blob_url(blob_id, /):
    return f"{S3}/blobs/{blob_id[:3]}/{blob_id[3:6]}/{blob_id}"


def load_queue(dandiset, /):
    """Return (jobs rows, paths rows) of a queue Dandiset, via its draft assets.jsonld."""
    assets = json.loads(get(f"{S3}/dandisets/{dandiset}/draft/assets.jsonld"))
    entries = {a["path"]: a for a in assets if a.get("path") in ("derivatives/jobs.tsv", "derivatives/paths.tsv")}
    urls = {p: next(u for u in a["contentUrl"] if u.startswith(S3 + "/")) for p, a in entries.items()}
    # the blob pins the queue state read, and its time bounds the failure days it can hold
    print(
        f"queue snapshot: {dandiset} derivatives/jobs.tsv {urls['derivatives/jobs.tsv']} "
        f"modified {entries['derivatives/jobs.tsv'].get('dateModified')}",
        file=sys.stderr,
    )
    tables = {}
    for p, u in urls.items():
        tables[p] = list(csv.DictReader(io.StringIO(get(u).decode()), delimiter="\t"))
    return tables["derivatives/jobs.tsv"], tables["derivatives/paths.tsv"]


def first_error_block(log_text, /):
    """The 'Error executing process' block up to 'Work dir:' (the task's stderr is inside)."""
    m = re.search(
        r"ERROR nextflow\.processor\.TaskProcessor - Error executing process.*?(?=\nWork dir:|\Z)", log_text, re.S
    )
    if m:
        return m.group(0)
    errs = [line for line in log_text.splitlines() if " ERROR " in line]
    return "\n".join(errs[:20]) or "(no ERROR lines found)"


# a partial success did not succeed either, and differs from a failed run only in the outputs it kept.
# The page shows both as failed.
FAILED_STATUSES = {"failed", "partial_success"}
PAGE_TO_TSV_STATUSES = {"success": {"successful"}, "queued": {"pending"}, "failed": FAILED_STATUSES}
# a page link must narrow the selection with one of these, since it implies --all
PAGE_FILTERS = {"dandiset", "subject", "session", "job"}


def matches_page_filter(*, row, query):
    """Same fields the page filters on: subject/session come from sub-<x>/sub-<x>_ses-<y>_*.nwb."""
    path = row["within_dandiset_path"]
    subject = re.search(r"(?:^|/)sub-([^/_]+)", path)
    session = re.search(r"_ses-([^_/]+)", path)
    want = {k: v[0] for k, v in query.items()}
    status = want.get("status")
    return (
        want.get("dandiset", row["dandiset_id"]) == row["dandiset_id"]
        and want.get("subject", subject and subject.group(1)) == (subject and subject.group(1))
        and want.get("session", session and session.group(1)) == (session and session.group(1))
        and (status is None or row["status"] in PAGE_TO_TSV_STATUSES.get(status, {status}))
        and want.get("job", row["job_id"]) == row["job_id"]
    )


def main():
    ap = argparse.ArgumentParser()
    ap.add_argument("job_ids", nargs="+")
    ap.add_argument("--all", action="store_true", help="download every file of the job, not only logs/")
    ap.add_argument("--out", default=str(WORKSPACE / "jobs"))
    args = ap.parse_args()

    queries = {}
    for arg in args.job_ids:
        if arg.startswith("http"):
            query = urllib.parse.parse_qs(urllib.parse.urlparse(arg).query)
            if not PAGE_FILTERS & query.keys():
                sys.exit(f"{arg}: no dandiset, subject, session or job filter; pass a narrower link or job ids")
            queries[arg] = query
    args.all = args.all or bool(queries)

    queues = {name: load_queue(ds) for name, ds in QUEUES.items()}
    job_ids = []
    for arg in args.job_ids:
        if arg not in queries:
            job_ids.append(arg)
            continue
        # the dashboard only shows the main queue; archived runs are fetched by explicit job id
        hits = [r["job_id"] for r in queues["main"][0] if matches_page_filter(row=r, query=queries[arg])]
        print(f"{arg}\n  -> {len(hits)} job(s): {' '.join(hits) or '-'}")
        job_ids += hits
    for job_id in dict.fromkeys(job_ids):
        found = [(q, row) for q, (jobs, _) in queues.items() for row in jobs if row["job_id"] == job_id]
        if not found:
            print(f"{job_id}: not found in {list(QUEUES)}", file=sys.stderr)
            continue
        queue, row = found[0]
        paths = [p for p in queues[queue][1] if p["job_id"] == job_id]
        out = pathlib.Path(args.out) / job_id
        (out / "logs").mkdir(parents=True, exist_ok=True)

        row = dict(
            row,
            queue=queue,
            source_nwb_s3_url=blob_url(row["content_id"]),
            dandi_url=f"https://dandiarchive.org/dandiset/{row['dandiset_id']}/draft/files?location="
            + row["within_dandiset_path"].rsplit("/", 1)[0],
            asset_paths={p["path"]: p["content_id"] for p in paths},
        )
        (out / "job.json").write_text(json.dumps(row, indent=2))

        for p in paths:
            rel = p["path"].split(f"/{job_id}/", 1)[1]
            if rel.endswith(".zarr"):
                # a Zarr asset's content_id is a DANDI Zarr id: a whole store, not one blob
                print(f"zarr (not downloaded): {rel} -> s3://dandiarchive/zarr/{p['content_id']}/")
            elif not (out / rel).resolve().is_relative_to(out.resolve()):
                print(f"skipped, outside the job folder: {rel}", file=sys.stderr)
            elif args.all or rel.startswith("logs/"):
                (out / rel).parent.mkdir(parents=True, exist_ok=True)
                (out / rel).write_bytes(get(blob_url(p["content_id"])))

        print(
            f"=== {job_id} [{queue}] {row['dandiset_id']}/{row['within_dandiset_path']} "
            f"v{row['version']} status={row['status']}"
        )
        print(f"source NWB: {row['source_nwb_s3_url']}  ({int(row['asset_size_bytes']) / 1e9:.1f} GB)")
        print(f"saved to:   {out}")
        log = out / "logs" / "nextflow.log"
        if log.exists():
            print(first_error_block(log.read_text(errors="replace")))
        else:
            print("(no nextflow.log; check the *_slurm.log files)")


if __name__ == "__main__":
    main()
