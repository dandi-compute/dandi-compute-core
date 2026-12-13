import gzip
import io
import json
import tarfile

import pytest

from dandi_compute_code.backup import (
    Candidate,
    PartitionPlan,
    _eviction,
    credit_usage,
    describe_plan,
    evict_blobs,
    load_asset_accesses,
    load_usage_paths,
    plan_eviction,
    rank_partition,
)
from dandi_compute_code.backup._checksums import S3Object

_OLD = "2025-01-01T00:00:00.000Z"
_NEWER = "2025-06-01T00:00:00.000Z"


def _candidate(
    name: str, *, size: int = 10, accesses: int = 0, age_days: float = 365.0, mirrored: bool = True, **fields
) -> Candidate:
    values = dict(
        key=f"blobs/000/000/{name}",
        size=size,
        mirrored=mirrored,
        last_modified=_OLD,
        age_days=age_days,
        accesses=accesses,
        protected=False,
    )
    values.update(fields)
    return Candidate(**values)


def _names(rows: list[Candidate]) -> list[str]:
    return sorted(row.key.rsplit("/", 1)[-1] for row in rows)


@pytest.mark.ai_generated
@pytest.mark.parametrize(
    ("candidates", "expected_kept", "expected_evict", "expected_skip"),
    [
        # Room for two of the four at 10 bytes each: the two most accessed stay.
        (
            [
                _candidate("a", accesses=50),
                _candidate("b", accesses=5),
                _candidate("c", accesses=500),
                _candidate("d"),
            ],
            ["a", "c"],
            ["b", "d"],
            [],
        ),
        # A protected blob stays whatever its use, and takes its room first.
        (
            [_candidate("a", accesses=50), _candidate("b", protected=True), _candidate("c", accesses=500)],
            ["b", "c"],
            ["a"],
            [],
        ),
        # An unused blob not mirrored yet is skipped, not evicted.
        (
            [_candidate("a", accesses=50), _candidate("b", accesses=40), _candidate("c", mirrored=False)],
            ["a", "b"],
            [],
            ["c"],
        ),
        # Between blobs as large and as used, the older goes first.
        (
            [_candidate("a", age_days=100.0), _candidate("b", age_days=500.0), _candidate("c", accesses=500)],
            ["a", "c"],
            ["b"],
            [],
        ),
        # Between blobs as old and as used, the larger goes first.
        (
            [_candidate("a", size=15), _candidate("b", size=5), _candidate("c", size=5)],
            ["b", "c"],
            ["a"],
            [],
        ),
        # Strictly by rank: once one does not fit, a smaller one ranked below it does not stay either.
        (
            [
                _candidate("a", size=15, accesses=150),
                _candidate("b", size=10, accesses=50),
                _candidate("c", size=2),
            ],
            ["a"],
            ["b", "c"],
            [],
        ),
    ],
)
def test_rank_partition_keeps_the_most_used_within_the_target(
    candidates: list[Candidate], expected_kept: list[str], expected_evict: list[str], expected_skip: list[str]
) -> None:
    # 100 bytes used of 100, 80 of them other data: at a target of 100% that leaves 20 bytes for blobs.
    mirrored = sum(candidate.size for candidate in candidates if candidate.mirrored)
    plan = rank_partition(partition="001", candidates=candidates, disk=(80 + mirrored, 100), target=1.0, trigger=0.9)

    assert _names(plan.kept) == expected_kept
    assert _names(plan.evict) == expected_evict
    assert _names(plan.skip) == expected_skip
    assert plan.other_bytes == 80
    assert plan.budget_bytes == 20


@pytest.mark.ai_generated
def test_rank_partition_keeps_everything_that_fits() -> None:
    plan = rank_partition(
        partition="002", candidates=[_candidate("a"), _candidate("b")], disk=(20, 100), target=0.9, trigger=0.92
    )

    assert _names(plan.kept) == ["a", "b"]
    assert plan.evict == []
    assert plan.cutoff is None
    assert plan.triggered is False
    assert "Evict 0 blobs" in describe_plan(plan)


@pytest.mark.ai_generated
def test_load_asset_accesses_counts_downloads_and_views(tmp_path) -> None:
    tables = {
        "000123": (
            "asset_path\tbytes_sent\tnumber_of_requests\tnumber_of_downloads\tnumber_of_views\n"
            "sub-1/a.nwb\t1000\t900\t30\t12\n"
            "sub-2/b.nwb\t10\t5\t<50\t0\n"
            "sub-3/c.nwb\t0\t0\t0\t0\n"
        ),
        # A table without the counts: an asset that sent any bytes counts as accessed once.
        "000456": "asset_path\tbytes_sent\nd.nwb\t500\ne.nwb\t0\n",
    }
    archive = tmp_path / "content.tar.gz"
    with tarfile.open(archive, "w:gz") as tar:
        for dandiset_id, table in tables.items():
            data = table.encode()
            member = tarfile.TarInfo(f"content/summaries/{dandiset_id}/by_asset.tsv")
            member.size = len(data)
            tar.addfile(member, io.BytesIO(data))

    accesses = load_asset_accesses(archive.as_uri())

    assert accesses == {("000123", "sub-1/a.nwb"): 42, ("000123", "sub-2/b.nwb"): 25, ("000456", "d.nwb"): 1}


@pytest.mark.ai_generated
def test_load_usage_paths_reads_each_blobs_dandiset_and_path(tmp_path) -> None:
    mapping = tmp_path / "content_id_to_usage_dandiset_path.jsonl.gz"
    lines = [{"aaa": {"000123": "sub-1/a.nwb"}}, {"bbb": {"000123": "sub-2/b.nwb"}}]
    mapping.write_bytes(gzip.compress("".join(json.dumps(line) + "\n" for line in lines).encode()))

    usage_paths = load_usage_paths(mapping.as_uri())

    assert usage_paths == {"aaa": ("000123", "sub-1/a.nwb"), "bbb": ("000123", "sub-2/b.nwb")}


@pytest.mark.ai_generated
def test_credit_usage_gives_a_paths_use_to_its_newest_blob() -> None:
    # Two versions of one asset share its path; a third blob's path was not used.
    candidates = [_candidate("v1"), _candidate("v2", last_modified=_NEWER), _candidate("other")]
    usage_paths = {"v1": ("000123", "a.nwb"), "v2": ("000123", "a.nwb"), "other": ("000123", "b.nwb")}

    credited = credit_usage(candidates=candidates, usage_paths=usage_paths, asset_accesses={("000123", "a.nwb"): 42})

    assert [candidate.accesses for candidate in credited] == [0, 42, 0]


@pytest.mark.ai_generated
@pytest.mark.parametrize(
    ("small_bytes", "expected_actions", "expected_kept"),
    [
        (
            1,
            [
                ("blobs/000/111/unused", "evict"),
                ("blobs/000/111/used", "evict"),
                ("blobs/0ff/222/not-mirrored", "skip"),
            ],
            ["pinned"],
        ),
        # Every blob is under 11 bytes, so every one is kept whatever its use.
        (11, [], ["not-mirrored", "pinned", "unused", "used"]),
    ],
)
def test_plan_eviction_writes_the_blobs_to_evict_and_skip(
    tmp_path, monkeypatch, small_bytes, expected_actions, expected_kept
) -> None:
    mirror_root = tmp_path / "mirror"
    blobs = mirror_root / "001" / "s3dandiarchive" / "blobs"
    bucket = {
        "blobs/000/111/used": 10,
        "blobs/000/111/unused": 10,
        "blobs/000/111/pinned": 10,
        "blobs/0ff/222/not-mirrored": 10,
    }
    for key in ("blobs/000/111/used", "blobs/000/111/unused", "blobs/000/111/pinned"):
        path = blobs / key.removeprefix("blobs/")
        path.parent.mkdir(parents=True, exist_ok=True)
        path.write_bytes(b"x" * 10)

    def list_s3_objects(prefix):
        return [
            S3Object(key=key, size=size, etag="0" * 32, last_modified=_OLD)
            for key, size in bucket.items()
            if key.startswith(prefix)
        ]

    monkeypatch.setattr(_eviction, "MIRROR_ROOT", mirror_root)
    monkeypatch.setattr(_eviction, "BLOBS_HEAD_TO_PARTITION", {0: "001"})
    monkeypatch.setattr(_eviction, "list_s3_objects", list_s3_objects)
    monkeypatch.setattr(_eviction, "is_embargoed", lambda key: False)
    # 30 of 50 bytes are the three mirrored blobs; a target of 60% leaves them 30 - 20 = 10 bytes.
    monkeypatch.setattr(_eviction, "partition_disk", lambda partition: (50, 50))
    output = tmp_path / "eviction_plan.tsv"

    plans = plan_eviction(
        target=0.6,
        small_bytes=small_bytes,
        output=output,
        asset_accesses={("000123", "used.nwb"): 1000},
        usage_paths={"used": ("000123", "used.nwb")},
        pinned={"pinned"},
    )

    rows = [line.split("\t") for line in output.read_text().splitlines()]
    assert rows[0] == ["key", "partition", "action", "size", "last_modified", "accesses", "score"]
    actions = sorted((row[0], row[2]) for row in rows[1:])
    assert actions == expected_actions
    assert _names(plans[0].kept) == expected_kept
    assert plans[0].triggered is True


@pytest.mark.ai_generated
def test_plan_eviction_refuses_too_little_usage(tmp_path, monkeypatch) -> None:
    monkeypatch.setattr(_eviction, "load_asset_accesses", lambda: {("000123", "used.nwb"): 1000})
    output = tmp_path / "eviction_plan.tsv"

    with pytest.raises(RuntimeError, match="likely incomplete"):
        plan_eviction(output=output, usage_paths={}, pinned=set())

    assert not output.exists()


def _plan(*, evict: list[Candidate], triggered: bool = True) -> PartitionPlan:
    plan = PartitionPlan(
        partition="001",
        size_bytes=100,
        used_bytes=100,
        other_bytes=0,
        budget_bytes=90,
        triggered=triggered,
        kept=[],
        evict=evict,
        skip=[],
        cutoff=0.0,
    )
    return plan


@pytest.fixture
def evict_mirror(tmp_path, monkeypatch):
    """A mirror under tmp_path whose partition 001 counts as 100 bytes, using what its blobs hold plus 60."""
    mirror_root = tmp_path / "mirror"
    blobs = mirror_root / "001" / "s3dandiarchive" / "blobs"
    blobs.mkdir(parents=True)

    def partition_disk(partition):
        used = 60 + sum(path.stat().st_size for path in blobs.rglob("*") if path.is_file())
        return used, 100

    monkeypatch.setattr(_eviction, "MIRROR_ROOT", mirror_root)
    monkeypatch.setattr(_eviction, "partition_disk", partition_disk)
    return blobs


def _mirror_blob(blobs, name: str, size: int = 10):
    path = blobs / "000" / name[:3] / name
    path.parent.mkdir(parents=True, exist_ok=True)
    path.write_bytes(b"x" * size)
    return path


@pytest.mark.ai_generated
def test_evict_blobs_deletes_the_least_used_until_the_target(evict_mirror, tmp_path) -> None:
    # 60 + 4 x 10 = 100 bytes used; the target of 90% needs one blob gone.
    paths = {name: _mirror_blob(evict_mirror, name) for name in ("aaa-unused", "bbb-used", "ccc-old", "ddd-kept")}
    cache = paths["ccc-old"].parent / ".ccc-old.checksum"
    cache.touch()
    evict = [
        _candidate("aaa-unused", key="blobs/000/aaa/aaa-unused", age_days=100.0),
        _candidate("bbb-used", key="blobs/000/bbb/bbb-used", accesses=500),
        _candidate("ccc-old", key="blobs/000/ccc/ccc-old", age_days=500.0),
    ]
    ledger = tmp_path / "evicted.tsv"

    evictions = evict_blobs(plans=[_plan(evict=evict)], target=0.9, ledger_path=ledger)

    assert sorted(path.name for path in evict_mirror.rglob("*") if path.is_file()) == [
        "aaa-unused",
        "bbb-used",
        "ddd-kept",
    ]
    assert not cache.parent.exists()
    rows = [line.split("\t") for line in ledger.read_text().splitlines()]
    assert rows[0] == ["time", "event", "key", "path", "size", "job"]
    assert [(row[1], row[2], row[4]) for row in rows[1:]] == [("evicted", "blobs/000/ccc/ccc-old", "10")]
    assert (evictions[0].evicted, evictions[0].evicted_bytes, evictions[0].share_after) == (1, 10, 0.9)


@pytest.mark.ai_generated
@pytest.mark.parametrize(
    ("triggered", "size", "expected_gone", "expected_resized"),
    [(False, 10, 0, 0), (True, 7, 0, 1)],
)
def test_evict_blobs_leaves_a_partition_under_its_trigger_and_a_resized_copy(
    evict_mirror, tmp_path, triggered, size, expected_gone, expected_resized
) -> None:
    path = _mirror_blob(evict_mirror, "aaa-blob", size=size)
    _mirror_blob(evict_mirror, "bbb-blob", size=30)
    candidate = _candidate("aaa-blob", key="blobs/000/aaa/aaa-blob")
    ledger = tmp_path / "evicted.tsv"

    evictions = evict_blobs(plans=[_plan(evict=[candidate], triggered=triggered)], target=0.9, ledger_path=ledger)

    assert path.exists()
    assert ledger.read_text() == "time\tevent\tkey\tpath\tsize\tjob\n"
    assert (evictions[0].evicted, evictions[0].gone, evictions[0].resized) == (0, expected_gone, expected_resized)


@pytest.mark.ai_generated
def test_plan_eviction_gives_no_room_to_embargoed_blobs(tmp_path, monkeypatch) -> None:
    mirror_root = tmp_path / "mirror"
    blobs = mirror_root / "001" / "s3dandiarchive" / "blobs"
    mirrored = blobs / "000" / "111" / "used"
    mirrored.parent.mkdir(parents=True)
    mirrored.write_bytes(b"x" * 10)
    bucket = {"blobs/000/111/used": 10, "blobs/000/222/embargoed": 10, "blobs/000/333/public": 10}

    def list_s3_objects(prefix):
        return [
            S3Object(key=key, size=size, etag="0" * 32, last_modified=_OLD)
            for key, size in bucket.items()
            if key.startswith(prefix)
        ]

    asked = []

    def is_embargoed(key):
        asked.append(key)
        return key == "blobs/000/222/embargoed"

    monkeypatch.setattr(_eviction, "MIRROR_ROOT", mirror_root)
    monkeypatch.setattr(_eviction, "BLOBS_HEAD_TO_PARTITION", {0: "001"})
    monkeypatch.setattr(_eviction, "list_s3_objects", list_s3_objects)
    monkeypatch.setattr(_eviction, "is_embargoed", is_embargoed)
    # 10 of 30 bytes used, all the mirrored blob: at 70% that leaves 21 bytes, room for two blobs but not three.
    monkeypatch.setattr(_eviction, "partition_disk", lambda partition: (10, 30))
    output = tmp_path / "eviction_plan.tsv"

    plans = plan_eviction(
        target=0.7,
        small_bytes=1,
        output=output,
        asset_accesses={("000123", "used.nwb"): 1000},
        usage_paths={"used": ("000123", "used.nwb")},
        pinned=set(),
    )

    assert sorted(asked) == ["blobs/000/222/embargoed", "blobs/000/333/public"]
    assert _names(plans[0].kept) == ["public", "used"]
    assert _names(plans[0].embargoed) == ["embargoed"]
    assert output.read_text().splitlines()[1:] == []
    assert "Embargoed, never copied and given no room: 1 blobs" in describe_plan(plans[0])
