"""
Tests for the wal_archive offline archive plugin.

Covers:
* happy-path upload / list / version listing / download
* complete state fidelity (schema, indexes, rows, BLOBs)
* every commit point independently, later commits cannot alter early results
* restart persistence without the original upload machine
* truncated WAL header / mid-frame tails / uncommitted trailing frames
* bad magic, page-size mismatch, salt and checksum failures, including
  corruption placed after the last legal commit
* failed archives leave nothing listable and never disturb existing archives
* disk peak stays under 4x the main database size
* concurrent checkpoint + commit downloads
"""

from __future__ import annotations

import asyncio
import shutil
import sqlite3
from pathlib import Path

import pytest

from datasette.app import Datasette
from tests.wal_archive_data import corrupt
from tests.wal_archive_data.fixtures import build_archive_pair
from wal_archive import plugin as wap
from wal_archive.store import ArchiveStore, InvalidArchive
from wal_archive.wal import (
    WAL_HEADER_SIZE,
    WalError,
    read_main_page_size,
    scan_wal,
)

# ---------------------------------------------------------------------------
# Fixtures
# ---------------------------------------------------------------------------


@pytest.fixture
def work_dir(tmp_path: Path) -> Path:
    return tmp_path


@pytest.fixture
def pair_dir(work_dir: Path) -> Path:
    d = work_dir / "pair"
    build_archive_pair(d, commit_count=6, blobs=4, mutate_schema=True)
    return d


@pytest.fixture
def store_root(work_dir: Path) -> Path:
    root = work_dir / "archive_root"
    root.mkdir()
    return root


def make_ds(store_root: Path) -> Datasette:
    ds = Datasette(
        memory=True,
        config={"plugins": {"wal_archive": {"root": str(store_root)}}},
    )
    if ds.pm.get_plugin("wal_archive") is None:
        ds.pm.register(wap, name="wal_archive")
    return ds


async def upload(ds: Datasette, main_path: Path, wal_path: Path, **data) -> tuple:
    # Test helper: httpx streams these handles; blocking open in a test is fine.
    with open(main_path, "rb") as fm, open(wal_path, "rb") as fw:  # noqa: ASYNC230
        files = {
            "main": ("main.db", fm, "application/octet-stream"),
            "wal": ("wal.bin", fw, "application/octet-stream"),
        }
        resp = await ds.client.post(
            "/-/wal-archive/archives", files=files, data=data or None
        )
    return resp


def open_db(path: Path) -> sqlite3.Connection:
    # URI readonly mode guarantees no -wal/-shm sidecars are created.
    uri = "file:" + str(path) + "?mode=ro&immutable=1"
    return sqlite3.connect(uri, uri=True)


# ---------------------------------------------------------------------------
# WAL format unit tests
# ---------------------------------------------------------------------------


def test_scan_reports_all_commits(pair_dir: Path):
    main = pair_dir / "main.db"
    wal = pair_dir / "wal.bin"
    scan = scan_wal(wal, read_main_page_size(main))
    assert len(scan.commits) == 6
    assert [c.commit_index for c in scan.commits] == [1, 2, 3, 4, 5, 6]
    # Frames exist beyond commits (index updates etc.), all fully validated.
    assert scan.total_frames >= 6
    assert scan.frame_size == 24 + scan.page_size


def test_truncated_header_rejected(work_dir: Path, pair_dir: Path):
    bad = work_dir / "short-wal.bin"
    corrupt.truncate_header(pair_dir / "wal.bin", bad, keep=16)
    with pytest.raises(WalError, match="Truncated WAL file header"):
        scan_wal(bad, read_main_page_size(pair_dir / "main.db"))


def test_bad_magic_rejected(work_dir: Path, pair_dir: Path):
    bad = work_dir / "bad-magic.bin"
    corrupt.corrupt_magic(pair_dir / "wal.bin", bad)
    with pytest.raises(WalError, match="Bad WAL magic"):
        scan_wal(bad, read_main_page_size(pair_dir / "main.db"))


def test_page_size_mismatch_rejected(work_dir: Path, pair_dir: Path):
    bad = work_dir / "bad-pagesize.bin"
    corrupt.corrupt_page_size(pair_dir / "wal.bin", bad)
    with pytest.raises(WalError, match="page size"):
        scan_wal(bad, read_main_page_size(pair_dir / "main.db"))


def test_salt_mismatch_rejected_even_on_first_frame(work_dir: Path, pair_dir: Path):
    bad = work_dir / "bad-salt.bin"
    corrupt.corrupt_frame_salt(pair_dir / "wal.bin", bad, frame_index=0)
    with pytest.raises(WalError, match="salt"):
        scan_wal(bad, read_main_page_size(pair_dir / "main.db"))


def test_checksum_mismatch_rejected(work_dir: Path, pair_dir: Path):
    bad = work_dir / "bad-cksum.bin"
    corrupt.corrupt_frame_checksum(pair_dir / "wal.bin", bad, frame_index=0)
    with pytest.raises(WalError, match="checksum"):
        scan_wal(bad, read_main_page_size(pair_dir / "main.db"))


def test_page_corruption_detected_via_checksum(work_dir: Path, pair_dir: Path):
    bad = work_dir / "bad-page.bin"
    corrupt.corrupt_page_content(pair_dir / "wal.bin", bad, frame_index=0)
    with pytest.raises(WalError, match="checksum"):
        scan_wal(bad, read_main_page_size(pair_dir / "main.db"))


def test_truncated_final_frame_is_ignored(work_dir: Path, pair_dir: Path):
    cut = work_dir / "cut-wal.bin"
    corrupt.truncate_mid_last_frame(pair_dir / "wal.bin", cut)
    scan = scan_wal(cut, read_main_page_size(pair_dir / "main.db"))
    # All six commits ended in earlier complete frames.
    assert len(scan.commits) == 6


def test_trailing_uncommitted_frames_ignored(work_dir: Path):
    d = work_dir / "uncommitted"
    main, wal = build_archive_pair(
        d, commit_count=3, leave_uncommitted=True
    )
    scan = scan_wal(wal, read_main_page_size(main))
    assert len(scan.commits) == 3
    # The open transaction contributed extra frames after the last commit.
    assert scan.total_frames > scan.commits[-1].frame_count


def test_corruption_after_last_commit_still_fails(work_dir: Path):
    d = work_dir / "tail-corrupt"
    main, wal = build_archive_pair(d, commit_count=3)
    bad = work_dir / "garbage.bin"
    corrupt.append_garbage_frame(wal, bad)
    with pytest.raises(WalError):
        scan_wal(bad, read_main_page_size(main))


def test_checksum_failure_after_last_commit_still_fails(work_dir: Path):
    # The damage must be reported even when it sits after every legal commit.
    from tests.wal_archive_data import synth

    d = work_dir / "tail-cksum"
    main, wal = build_archive_pair(d, commit_count=3)
    bad = work_dir / "tail-cksum.bin"
    synth.corrupt_checksum_after_last_commit(wal, bad)
    good_scan = scan_wal(wal, read_main_page_size(main))
    assert len(good_scan.commits) == 3
    with pytest.raises(WalError, match="checksum"):
        scan_wal(bad, read_main_page_size(main))


def test_big_endian_checksum_wal_parses_and_rebuilds(work_dir: Path):
    from tests.wal_archive_data import synth
    from wal_archive.wal import build_snapshot

    d = work_dir / "be"
    main, wal = build_archive_pair(d, commit_count=3, blobs=2)
    be_wal = work_dir / "be-wal.bin"
    synth.flip_to_big_endian_checksums(wal, be_wal)

    page_size = read_main_page_size(main)
    scan = scan_wal(be_wal, page_size)
    assert scan.big_endian_checksum is True
    assert len(scan.commits) == 3

    out = work_dir / "be-v2.db"
    build_snapshot(main, be_wal, scan, scan.commits[1], out)
    conn = open_db(out)
    try:
        assert conn.execute("PRAGMA integrity_check").fetchone()[0] == "ok"
        assert conn.execute("SELECT count(*) FROM records").fetchone()[0] == 4
    finally:
        conn.close()


def test_valid_archive_id_rules():
    from wal_archive.store import valid_archive_id

    assert valid_archive_id("incident-2026_01")
    assert valid_archive_id("A1.b-c")
    assert not valid_archive_id("")
    assert not valid_archive_id(".")
    assert not valid_archive_id("..")
    assert not valid_archive_id("a/b")
    assert not valid_archive_id("a\\b")
    assert not valid_archive_id("-leading-dash")
    assert not valid_archive_id("x" * 129)


def test_main_without_sqlite_header_rejected(work_dir: Path, pair_dir: Path):
    fake = work_dir / "fake.db"
    fake.write_bytes(b"not a sqlite database" * 10)
    with pytest.raises(WalError, match="not a SQLite file"):
        read_main_page_size(fake)


# ---------------------------------------------------------------------------
# Store-level tests
# ---------------------------------------------------------------------------


def test_store_persists_and_reloads(work_dir: Path, store_root: Path, pair_dir: Path):
    store = ArchiveStore(store_root)
    staging = store.staging_paths("arc-1")
    shutil.copyfile(pair_dir / "main.db", staging["main"])
    shutil.copyfile(pair_dir / "wal.bin", staging["wal"])
    meta = store.commit_staging(
        "arc-1",
        main_path=staging["main"],
        wal_path=staging["wal"],
        label="incident",
    )
    assert meta["commit_count"] == 6
    assert len(meta["versions"]) == 7
    assert not staging["dir"].exists()

    # A brand-new store over the same root sees the archive after restart.
    reloaded = ArchiveStore(store_root)
    again = reloaded.get_meta("arc-1")
    assert again["archive_id"] == "arc-1"
    assert [v["seq"] for v in again["versions"]] == list(range(7))

    snap = reloaded.ensure_snapshot("arc-1", 3)
    conn = open_db(snap)
    try:
        # 4 blob rows + 3 committed inserts
        assert conn.execute("SELECT count(*) FROM records").fetchone()[0] == 7
    finally:
        conn.close()


def test_store_rejects_corrupt_and_keeps_prior_archive(
    work_dir: Path, store_root: Path, pair_dir: Path
):
    store = ArchiveStore(store_root)
    good_staging = store.staging_paths("good")
    shutil.copyfile(pair_dir / "main.db", good_staging["main"])
    shutil.copyfile(pair_dir / "wal.bin", good_staging["wal"])
    store.commit_staging(
        "good",
        main_path=good_staging["main"],
        wal_path=good_staging["wal"],
        label=None,
    )

    bad_wal = work_dir / "bad.bin"
    corrupt.corrupt_magic(pair_dir / "wal.bin", bad_wal)
    bad_staging = store.staging_paths("bad")
    shutil.copyfile(pair_dir / "main.db", bad_staging["main"])
    shutil.copyfile(bad_wal, bad_staging["wal"])
    with pytest.raises(InvalidArchive):
        store.commit_staging(
            "bad",
            main_path=bad_staging["main"],
            wal_path=bad_staging["wal"],
            label=None,
        )

    assert {a["archive_id"] for a in store.list_archives()} == {"good"}
    # No junk archive directory or staging data remains.
    assert not (store_root / "bad").exists()
    assert not (store_root / ".staging" / "bad").exists()

    # The process can immediately accept another valid archive.
    next_staging = store.staging_paths("good2")
    shutil.copyfile(pair_dir / "main.db", next_staging["main"])
    shutil.copyfile(pair_dir / "wal.bin", next_staging["wal"])
    store.commit_staging(
        "good2",
        main_path=next_staging["main"],
        wal_path=next_staging["wal"],
        label=None,
    )
    assert {a["archive_id"] for a in store.list_archives()} == {"good", "good2"}


def test_store_rejects_wal_without_any_commit(work_dir: Path, store_root: Path):
    from tests.wal_archive_data.fixtures import make_checkpoint

    main = work_dir / "main.db"
    make_checkpoint(main)
    # A 32-byte WAL header alone has zero frames and therefore zero commits.
    wal = work_dir / "empty-wal.bin"

    data = bytearray()
    # Build a structurally valid header by copying a real one then truncating.
    pair = work_dir / "p"
    build_archive_pair(pair, commit_count=1)
    data = (pair / "wal.bin").read_bytes()[:WAL_HEADER_SIZE]
    wal.write_bytes(data)

    store = ArchiveStore(store_root)
    staging = store.staging_paths("empty")
    shutil.copyfile(main, staging["main"])
    shutil.copyfile(wal, staging["wal"])
    with pytest.raises(InvalidArchive, match="no complete commit"):
        store.commit_staging(
            "empty",
            main_path=staging["main"],
            wal_path=staging["wal"],
            label=None,
        )
    assert store.list_archives() == []


# ---------------------------------------------------------------------------
# HTTP API tests
# ---------------------------------------------------------------------------


@pytest.mark.asyncio
async def test_upload_list_and_describe(store_root: Path, pair_dir: Path):
    ds = make_ds(store_root)
    await ds.invoke_startup()
    resp = await upload(
        ds, pair_dir / "main.db", pair_dir / "wal.bin",
        archive_id="inc-1", label="night-shift",
    )
    assert resp.status_code == 201
    body = resp.json()
    assert body["ok"] is True
    archive = body["archive"]
    assert archive["archive_id"] == "inc-1"
    assert archive["label"] == "night-shift"
    assert archive["commit_count"] == 6
    kinds = [(v["seq"], v["kind"]) for v in archive["versions"]]
    assert kinds[0] == (0, "checkpoint")
    assert [k[1] for k in kinds[1:]] == ["commit"] * 6

    listed = await ds.client.get("/-/wal-archive/archives")
    assert listed.status_code == 200
    assert [a["archive_id"] for a in listed.json()["archives"]] == ["inc-1"]

    detail = await ds.client.get("/-/wal-archive/archives/inc-1")
    assert detail.status_code == 200
    versions = await ds.client.get("/-/wal-archive/archives/inc-1/versions")
    assert versions.status_code == 200
    assert len(versions.json()["versions"]) == 7


@pytest.mark.asyncio
async def test_download_every_version_is_self_contained(
    store_root: Path, pair_dir: Path, work_dir: Path
):
    ds = make_ds(store_root)
    await ds.invoke_startup()
    resp = await upload(ds, pair_dir / "main.db", pair_dir / "wal.bin")
    aid = resp.json()["archive"]["archive_id"]

    for seq in range(7):
        r = await ds.client.get(
            f"/-/wal-archive/archives/{aid}/download/{seq}"
        )
        assert r.status_code == 200
        assert r.headers["content-type"] == "application/vnd.sqlite3"
        assert "attachment" in r.headers["content-disposition"]
        out = work_dir / f"v{seq}.db"
        out.write_bytes(r.content)

        # No sidecar files may be needed; the download opens on its own.
        conn = open_db(out)
        try:
            # Integrity check proves structure/indexes/BLOB pages are coherent.
            integrity = conn.execute("PRAGMA integrity_check").fetchone()[0]
            assert integrity == "ok"
            rows = conn.execute("SELECT count(*) FROM records").fetchone()[0]
            # 4 checkpoint blob rows + one insert per commit.
            assert rows == 4 + seq
            log_rows = conn.execute("SELECT count(*) FROM schema_log").fetchone()[0]
            assert log_rows == 1 + seq
            indexes = {
                row[1]
                for row in conn.execute("PRAGMA index_list(records)")
            }
            assert "idx_records_note" in indexes
        finally:
            conn.close()

        # BLOB round trip at an early commit point.
        if seq >= 1:
            conn = open_db(out)
            try:
                blob = conn.execute(
                    "SELECT payload FROM records WHERE note='commit-1'"
                ).fetchone()[0]
                assert blob == b"blob-1" * 4
            finally:
                conn.close()

    # The mid-WAL schema change is present from that commit onward only.
    def has_mid_life(seq: int) -> bool:
        conn = open_db(work_dir / f"v{seq}.db")
        try:
            row = conn.execute(
                "SELECT 1 FROM sqlite_master WHERE name='mid_life'"
            ).fetchone()
            return row is not None
        finally:
            conn.close()

    assert not has_mid_life(2)
    assert has_mid_life(3)


@pytest.mark.asyncio
async def test_later_commits_cannot_change_early_download(
    store_root: Path, pair_dir: Path, work_dir: Path
):
    ds = make_ds(store_root)
    await ds.invoke_startup()
    resp = await upload(ds, pair_dir / "main.db", pair_dir / "wal.bin")
    aid = resp.json()["archive"]["archive_id"]

    first = await ds.client.get(f"/-/wal-archive/archives/{aid}/download/2")
    # Trigger the latest build too, then re-fetch the early version.
    await ds.client.get(f"/-/wal-archive/archives/{aid}/download/6")
    second = await ds.client.get(f"/-/wal-archive/archives/{aid}/download/2")
    assert first.content == second.content

    early = work_dir / "early.db"
    early.write_bytes(first.content)
    conn = open_db(early)
    try:
        assert conn.execute("SELECT count(*) FROM records").fetchone()[0] == 6
    finally:
        conn.close()


@pytest.mark.asyncio
async def test_restart_retains_archive_and_downloads(
    store_root: Path, pair_dir: Path
):
    ds1 = make_ds(store_root)
    await ds1.invoke_startup()
    resp = await upload(ds1, pair_dir / "main.db", pair_dir / "wal.bin")
    aid = resp.json()["archive"]["archive_id"]
    # Build one snapshot before restart.
    pre = await ds1.client.get(f"/-/wal-archive/archives/{aid}/download/4")
    assert pre.status_code == 200
    ds1.close()

    # Simulate a fresh service process pointing at the same storage root.
    ds2 = make_ds(store_root)
    await ds2.invoke_startup()
    listed = await ds2.client.get("/-/wal-archive/archives")
    assert [a["archive_id"] for a in listed.json()["archives"]] == [aid]
    post = await ds2.client.get(f"/-/wal-archive/archives/{aid}/download/4")
    assert post.status_code == 200
    assert post.content == pre.content
    # A version never built before the restart also works.
    fresh = await ds2.client.get(f"/-/wal-archive/archives/{aid}/download/1")
    assert fresh.status_code == 200
    ds2.close()


@pytest.mark.asyncio
async def test_bad_uploads_are_rejected_over_http(
    store_root: Path, pair_dir: Path, work_dir: Path
):
    ds = make_ds(store_root)
    await ds.invoke_startup()

    # Seed a known-good archive first.
    good = await upload(ds, pair_dir / "main.db", pair_dir / "wal.bin",
                        archive_id="survivor")
    assert good.status_code == 201

    cases = {
        "magic": corrupt.corrupt_magic(
            pair_dir / "wal.bin", work_dir / "magic.bin"
        ),
        "salt": corrupt.corrupt_frame_salt(
            pair_dir / "wal.bin", work_dir / "salt.bin"
        ),
        "checksum": corrupt.corrupt_frame_checksum(
            pair_dir / "wal.bin", work_dir / "cksum.bin"
        ),
        "pagesize": corrupt.corrupt_page_size(
            pair_dir / "wal.bin", work_dir / "ps.bin"
        ),
        "header": corrupt.truncate_header(
            pair_dir / "wal.bin", work_dir / "hdr.bin"
        ),
        "tail": corrupt.append_garbage_frame(
            pair_dir / "wal.bin", work_dir / "tail.bin"
        ),
    }
    for name, bad_wal in cases.items():
        resp = await upload(
            ds, pair_dir / "main.db", bad_wal, archive_id=f"bad-{name}"
        )
        assert resp.status_code == 400, name
        assert resp.json()["ok"] is False, name

    # Only the good archive remains; the service still accepts valid work.
    listed = await ds.client.get("/-/wal-archive/archives")
    assert [a["archive_id"] for a in listed.json()["archives"]] == ["survivor"]
    again = await upload(
        ds, pair_dir / "main.db", pair_dir / "wal.bin", archive_id="after-bad"
    )
    assert again.status_code == 201


@pytest.mark.asyncio
async def test_truncated_wal_archives_only_complete_commits(
    store_root: Path, pair_dir: Path, work_dir: Path
):
    cut = work_dir / "cut.bin"
    corrupt.truncate_mid_last_frame(pair_dir / "wal.bin", cut)
    ds = make_ds(store_root)
    await ds.invoke_startup()
    resp = await upload(ds, pair_dir / "main.db", cut, archive_id="cut")
    assert resp.status_code == 201
    versions = resp.json()["archive"]["versions"]
    assert len(versions) == 7  # checkpoint + six commits, partial frame ignored
    last = await ds.client.get("/-/wal-archive/archives/cut/download/6")
    assert last.status_code == 200


@pytest.mark.asyncio
async def test_missing_file_parts_are_400(store_root: Path, pair_dir: Path):
    ds = make_ds(store_root)
    await ds.invoke_startup()
    with open(pair_dir / "main.db", "rb") as fm:  # noqa: ASYNC230
        resp = await ds.client.post(
            "/-/wal-archive/archives",
            files={"main": ("main.db", fm, "application/octet-stream")},
        )
    assert resp.status_code == 400


@pytest.mark.asyncio
async def test_unknown_archive_and_version_are_404(
    store_root: Path, pair_dir: Path
):
    ds = make_ds(store_root)
    await ds.invoke_startup()
    resp = await upload(ds, pair_dir / "main.db", pair_dir / "wal.bin")
    aid = resp.json()["archive"]["archive_id"]
    assert (await ds.client.get("/-/wal-archive/archives/ghost")).status_code == 404
    bad_seq = await ds.client.get(
        f"/-/wal-archive/archives/{aid}/download/99"
    )
    assert bad_seq.status_code == 404


@pytest.mark.asyncio
async def test_big_endian_wal_uploads_and_downloads(
    store_root: Path, work_dir: Path
):
    from tests.wal_archive_data import synth

    d = work_dir / "be-pair"
    main, wal = build_archive_pair(d, commit_count=3, blobs=2)
    be_wal = work_dir / "be.bin"
    synth.flip_to_big_endian_checksums(wal, be_wal)
    ds = make_ds(store_root)
    await ds.invoke_startup()
    resp = await upload(ds, main, be_wal, archive_id="be-arc")
    assert resp.status_code == 201
    dl = await ds.client.get("/-/wal-archive/archives/be-arc/download/3")
    assert dl.status_code == 200
    out = work_dir / "be-dl.db"
    out.write_bytes(dl.content)
    conn = open_db(out)
    try:
        assert conn.execute("SELECT count(*) FROM records").fetchone()[0] == 5
    finally:
        conn.close()


@pytest.mark.asyncio
async def test_invalid_archive_id_rejected(store_root: Path, pair_dir: Path):
    ds = make_ds(store_root)
    await ds.invoke_startup()
    for bad_id in ("../escape", "a/b", "", ".."):
        resp = await upload(
            ds, pair_dir / "main.db", pair_dir / "wal.bin", archive_id=bad_id
        )
        assert resp.status_code == 400, bad_id
    assert store_root.exists()
    # No archive directory was created for the rejected ids.
    assert not list(store_root.iterdir()) or all(
        p.name == ".staging" for p in store_root.iterdir()
    )


@pytest.mark.asyncio
async def test_duplicate_archive_id_conflicts(store_root: Path, pair_dir: Path):
    ds = make_ds(store_root)
    await ds.invoke_startup()
    first = await upload(
        ds, pair_dir / "main.db", pair_dir / "wal.bin", archive_id="dup"
    )
    assert first.status_code == 201
    second = await upload(
        ds, pair_dir / "main.db", pair_dir / "wal.bin", archive_id="dup"
    )
    assert second.status_code == 409
    listed = await ds.client.get("/-/wal-archive/archives")
    assert [a["archive_id"] for a in listed.json()["archives"]] == ["dup"]


# ---------------------------------------------------------------------------
# Concurrency and disk budget
# ---------------------------------------------------------------------------


@pytest.mark.asyncio
async def test_concurrent_checkpoint_and_commit_downloads(
    store_root: Path, pair_dir: Path
):
    ds = make_ds(store_root)
    await ds.invoke_startup()
    resp = await upload(ds, pair_dir / "main.db", pair_dir / "wal.bin")
    aid = resp.json()["archive"]["archive_id"]

    async def grab(seq: int) -> bytes:
        r = await ds.client.get(
            f"/-/wal-archive/archives/{aid}/download/{seq}"
        )
        assert r.status_code == 200
        return r.content

    checkpoint, commit5 = await asyncio.gather(grab(0), grab(5))
    assert len(checkpoint) == (pair_dir / "main.db").stat().st_size
    conn = open_db_capture(commit5)
    try:
        assert conn.execute("SELECT count(*) FROM records").fetchone()[0] == 9
    finally:
        conn.close()


def open_db_capture(blob: bytes) -> sqlite3.Connection:
    # sqlite3 can open bytes via an in-memory deserialization through temp.
    import tempfile

    with tempfile.NamedTemporaryFile(suffix=".db", delete=False) as tmp:
        tmp.write(blob)
        name = tmp.name
    return sqlite3.connect(name)


def test_disk_peak_under_four_times_main_size(
    store_root: Path, work_dir: Path
):
    # Scale the main database with incompressible random BLOB history.
    big_dir = work_dir / "big"
    target_main_bytes = 8 * 1024 * 1024  # 8 MiB keeps the test quick
    blobs = target_main_bytes // 1024
    main, wal = build_archive_pair(
        big_dir, commit_count=32, blobs=blobs
    )
    main_size = main.stat().st_size
    assert main_size >= target_main_bytes * 0.9

    store = ArchiveStore(store_root)
    staging = store.staging_paths("big-arc")
    shutil.copyfile(main, staging["main"])
    shutil.copyfile(wal, staging["wal"])
    peak = store.disk_usage()
    meta = store.commit_staging(
        "big-arc",
        main_path=staging["main"],
        wal_path=staging["wal"],
        label=None,
    )
    assert meta["commit_count"] == 32
    peak = max(peak, store.disk_usage())

    snapshot_dir = store_root / "big-arc" / "snapshots"
    # Build every commit point one at a time, releasing each snapshot as an
    # HTTP download would; measure the high-water mark along the way.
    for seq in range(1, 33):
        path = store.ensure_snapshot("big-arc", seq)
        peak = max(peak, store.disk_usage())
        # While the snapshot exists it is a full database-sized file.
        assert path.stat().st_size <= main_size
        store.release_snapshot("big-arc", seq, path)
        assert not path.exists()

    assert peak < 4 * main_size, (peak, 4 * main_size)
    # Steady state after every release: only the two immutable inputs remain,
    # so all 32 commit points stay available without per-version snapshots.
    assert store.disk_usage() < 2 * main_size
    assert not any(snapshot_dir.iterdir())


@pytest.mark.asyncio
async def test_concurrent_downloads_share_single_snapshot_build(
    store_root: Path, pair_dir: Path
):
    ds = make_ds(store_root)
    await ds.invoke_startup()
    resp = await upload(ds, pair_dir / "main.db", pair_dir / "wal.bin")
    aid = resp.json()["archive"]["archive_id"]

    results = await asyncio.gather(
        *[
            ds.client.get(f"/-/wal-archive/archives/{aid}/download/3")
            for _ in range(4)
        ]
    )
    assert all(r.status_code == 200 for r in results)
    assert len({r.content for r in results}) == 1
    # All responses have been sent and their finally-blocks run, so the
    # transient snapshot is released and the snapshots dir is empty again.
    snapshot_dir = store_root / aid / "snapshots"
    assert not any(snapshot_dir.iterdir())


# ---------------------------------------------------------------------------
# Endianness / page-size coverage
# ---------------------------------------------------------------------------


@pytest.mark.parametrize("page_size", [1024, 4096, 8192])
@pytest.mark.asyncio
async def test_alternative_page_sizes(work_dir: Path, store_root: Path, page_size):
    d = work_dir / f"ps-{page_size}"
    main, wal = build_archive_pair(d, commit_count=2, page_size=page_size)
    assert read_main_page_size(main) == page_size
    ds = make_ds(store_root)
    await ds.invoke_startup()
    resp = await upload(ds, main, wal, archive_id=f"ps{page_size}")
    assert resp.status_code == 201
    dl = await ds.client.get(
        f"/-/wal-archive/archives/ps{page_size}/download/2"
    )
    assert dl.status_code == 200
