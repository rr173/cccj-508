"""
Business-rule tests for the inspection-batch online-merge plugin.

These run entirely in-process against Datasette's ASGI test client and the
plugin loaded from ``plugin/inspection_merge.py`` via ``--plugins-dir``
equivalent (``Datasette(plugins_dir=...)``).
"""

from __future__ import annotations

import importlib.util
import json
import os
import sys
from pathlib import Path

import pytest

from datasette.app import Datasette

PLUGIN_DIR = Path(__file__).resolve().parent.parent / "plugin"
PLUGIN_FILE = PLUGIN_DIR / "inspection_merge.py"

# Load the plugin module by path so we can use its schema helpers directly.
spec = importlib.util.spec_from_file_location("inspection_merge_under_test", PLUGIN_FILE)
im = importlib.util.module_from_spec(spec)
sys.modules["inspection_merge_under_test"] = im
spec.loader.exec_module(im)

API = "/api/inspection/v1"
ADMIN_TOKEN = "test-admin-token"


@pytest.fixture(autouse=True)
def _env(monkeypatch):
    monkeypatch.setenv("INSPECTION_ADMIN_TOKEN", ADMIN_TOKEN)
    monkeypatch.setenv("INSPECTION_BUSY_TIMEOUT_MS", "5000")


def make_ds(db_path: Path, station: str) -> Datasette:
    os.environ["INSPECTION_STATION"] = station
    ds = Datasette([str(db_path)], plugins_dir=str(PLUGIN_DIR))
    return ds


@pytest.fixture
async def north_ds(tmp_path):
    db = tmp_path / "north.db"
    im.initialize_database_file(str(db), "north", seed=True)
    ds = make_ds(db, "north")
    try:
        yield ds
    finally:
        ds.close()


@pytest.fixture
async def south_ds(tmp_path):
    db = tmp_path / "south.db"
    im.initialize_database_file(str(db), "south", seed=True)
    ds = make_ds(db, "south")
    try:
        yield ds
    finally:
        ds.close()


def auth_headers():
    return {"X-Admin-Token": ADMIN_TOKEN, "Content-Type": "application/json"}


# ---------------------------------------------------------------------------
# Reads and station isolation
# ---------------------------------------------------------------------------


async def test_read_seeded_batch_with_findings(north_ds):
    r = await north_ds.client.get(f"{API}/stations/north/batches/7")
    assert r.status_code == 200, r.text
    body = r.json()
    assert body["ok"] is True
    batch = body["batch"]
    assert batch["station"] == "north"
    assert batch["id"] == 7
    assert batch["sample_id"] == "SAMPLE-N-HANDOVER"
    assert batch["version"] == 3
    assert batch["status"] == "open"
    assert len(batch["findings"]) == 3
    assert [f["id"] for f in batch["findings"]] == [101, 102, 103]
    assert all(f["batch_id"] == 7 for f in batch["findings"])


async def test_same_numbered_batch_in_south_is_independent(north_ds, south_ds):
    rn = await north_ds.client.get(f"{API}/stations/north/batches/1")
    rs = await south_ds.client.get(f"{API}/stations/south/batches/1")
    assert rn.status_code == rs.status_code == 200
    nb = rn.json()["batch"]
    sb = rs.json()["batch"]
    # Same local number 1, but distinct stations, versions and findings.
    assert nb["id"] == sb["id"] == 1
    assert nb["station"] != sb["station"]
    assert nb["version"] == 2
    assert sb["version"] == 3
    n_contents = {f["content"] for f in nb["findings"]}
    s_contents = {f["content"] for f in sb["findings"]}
    assert n_contents.isdisjoint(s_contents)
    # Finding local ids overlap (both have id=1) but are distinguishable by
    # station and belong to their own batch.
    assert nb["findings"][0]["id"] == sb["findings"][0]["id"] == 1
    assert nb["findings"][0]["content"] != sb["findings"][0]["content"]


async def test_get_missing_batch_is_explicit_404(north_ds):
    r = await north_ds.client.get(f"{API}/stations/north/batches/999")
    assert r.status_code == 404
    body = r.json()
    assert body["ok"] is False
    assert body["error"] == "batch_not_found"


async def test_list_batches(north_ds):
    r = await north_ds.client.get(f"{API}/stations/north/batches")
    assert r.status_code == 200
    ids = {b["id"] for b in r.json()["batches"]}
    assert {1, 2, 7, 8, 9} <= ids
    r2 = await north_ds.client.get(f"{API}/stations/north/batches?status=signed")
    assert {b["id"] for b in r2.json()["batches"]} == {9}


# ---------------------------------------------------------------------------
# Append + version increment
# ---------------------------------------------------------------------------


async def test_append_increments_version_and_persists_finding(north_ds):
    payload = {"request_id": "req-append-1", "content": "移交期间确认的新发现"}
    r = await north_ds.client.post(
        f"{API}/stations/north/batches/7/findings", json=payload
    )
    assert r.status_code == 200, r.text
    body = r.json()
    assert body["ok"] is True
    assert body["result"] == "finding_appended"
    assert body["previous_version"] == 3
    assert body["version"] == 4
    assert body["batch"]["version"] == 4
    assert body["finding"]["content"] == "移交期间确认的新发现"
    assert body["finding"]["added_version"] == 4
    # Station-local finding numbers are a station-wide sequence: seeded
    # north findings reach id 302, so the next is 303.
    assert body["finding"]["id"] == 303

    # Read back through the business API: version 4 with the new finding.
    g = await north_ds.client.get(f"{API}/stations/north/batches/7")
    batch = g.json()["batch"]
    assert batch["version"] == 4
    assert len(batch["findings"]) == 4
    assert batch["findings"][-1]["content"] == "移交期间确认的新发现"


async def test_append_to_signed_batch_rejected(north_ds):
    r = await north_ds.client.post(
        f"{API}/stations/north/batches/9/findings",
        json={"request_id": "req-append-signed", "content": "试图追加"},
    )
    assert r.status_code == 409
    body = r.json()
    assert body["error"] == "batch_signed"
    assert body["details"]["signed_version"] == 2
    assert body["details"]["batch"]["status"] == "signed"
    # Nothing was added.
    g = await north_ds.client.get(f"{API}/stations/north/batches/9")
    assert g.json()["batch"]["version"] == 2
    assert len(g.json()["batch"]["findings"]) == 2


# ---------------------------------------------------------------------------
# Idempotency / request numbers
# ---------------------------------------------------------------------------


async def test_same_request_id_same_content_replays_original(north_ds):
    payload = {"request_id": "idem-1", "content": "幂等写入内容"}
    r1 = await north_ds.client.post(
        f"{API}/stations/north/batches/1/findings", json=payload
    )
    assert r1.status_code == 200
    first = r1.json()
    assert first["idempotent_replay"] is False
    assert r1.headers.get("x-idempotent-replay") == "0"

    # Resend the exact same request (simulating a retry after cutover).
    r2 = await north_ds.client.post(
        f"{API}/stations/north/batches/1/findings", json=payload
    )
    assert r2.status_code == 200
    second = r2.json()
    assert second["idempotent_replay"] is True
    assert r2.headers.get("x-idempotent-replay") == "1"
    # Original result preserved: same version transition and same finding id.
    assert second["version"] == first["version"] == 3
    assert second["finding"]["id"] == first["finding"]["id"]
    assert second["finding"]["content"] == first["finding"]["content"]

    # Only one finding was actually added.
    g = await north_ds.client.get(f"{API}/stations/north/batches/1")
    batch = g.json()["batch"]
    assert batch["version"] == 3  # seeded at 2 + one append
    assert len(batch["findings"]) == 3
    assert [f["content"] for f in batch["findings"]].count("幂等写入内容") == 1


async def test_same_request_id_different_content_conflicts(north_ds):
    r1 = await north_ds.client.post(
        f"{API}/stations/north/batches/2/findings",
        json={"request_id": "dup-key", "content": "内容 A"},
    )
    assert r1.status_code == 200
    r2 = await north_ds.client.post(
        f"{API}/stations/north/batches/2/findings",
        json={"request_id": "dup-key", "content": "内容 B（不同）"},
    )
    assert r2.status_code == 409
    body = r2.json()
    assert body["error"] == "request_id_content_mismatch"
    # The conflicting write did not land.
    g = await north_ds.client.get(f"{API}/stations/north/batches/2")
    contents = [f["content"] for f in g.json()["batch"]["findings"]]
    assert "内容 A" in contents
    assert "内容 B（不同）" not in contents


async def test_idempotency_is_scoped_per_station(north_ds, south_ds):
    payload_n = {"request_id": "shared-req-id", "content": "北站内容"}
    payload_s = {"request_id": "shared-req-id", "content": "南站内容"}
    rn = await north_ds.client.post(
        f"{API}/stations/north/batches/1/findings", json=payload_n
    )
    rs = await south_ds.client.post(
        f"{API}/stations/south/batches/1/findings", json=payload_s
    )
    assert rn.status_code == rs.status_code == 200
    # Same request number in the other station is independent.
    gn = await north_ds.client.get(f"{API}/stations/north/batches/1")
    gs = await south_ds.client.get(f"{API}/stations/south/batches/1")
    assert any(f["content"] == "北站内容" for f in gn.json()["batch"]["findings"])
    assert any(f["content"] == "南站内容" for f in gs.json()["batch"]["findings"])


# ---------------------------------------------------------------------------
# Sign-off rules and the version-3 -> 4 scenario
# ---------------------------------------------------------------------------


async def test_signoff_requires_current_version_and_pins(north_ds):
    # Batch 8 starts at version 1.
    r_bad = await north_ds.client.post(
        f"{API}/stations/north/batches/8/signoff",
        json={"request_id": "sign-bad", "version": 99},
    )
    assert r_bad.status_code == 409
    assert r_bad.json()["error"] == "version_conflict"
    assert r_bad.json()["details"]["submitted_version"] == 99
    assert r_bad.json()["details"]["current_version"] == 1

    r_ok = await north_ds.client.post(
        f"{API}/stations/north/batches/8/signoff",
        json={"request_id": "sign-ok", "version": 1},
    )
    assert r_ok.status_code == 200, r_ok.text
    body = r_ok.json()
    assert body["result"] == "batch_signed"
    assert body["signed_version"] == 1
    assert body["batch"]["status"] == "signed"
    assert body["batch"]["signed_version"] == 1
    assert body["finding_count"] == 1

    # After sign-off, appends are rejected and a fresh sign-off conflicts.
    r_app = await north_ds.client.post(
        f"{API}/stations/north/batches/8/findings",
        json={"request_id": "after-sign", "content": "签核后追加"},
    )
    assert r_app.status_code == 409
    assert r_app.json()["error"] == "batch_signed"

    r_sign2 = await north_ds.client.post(
        f"{API}/stations/north/batches/8/signoff",
        json={"request_id": "sign-again", "version": 1},
    )
    assert r_sign2.status_code == 409
    assert r_sign2.json()["error"] == "already_signed"


async def test_stale_version_signoff_after_handover_append(north_ds):
    # The exact acceptance example: batch 7 is at version 3; a confirmed
    # handover append moves it to version 4.
    r_app = await north_ds.client.post(
        f"{API}/stations/north/batches/7/findings",
        json={"request_id": "handover-append", "content": "移交期间确认追加：版本4发现"},
    )
    assert r_app.status_code == 200
    assert r_app.json()["version"] == 4

    # Sign-off officer still uses the old address with reviewed version 3.
    r_sign = await north_ds.client.post(
        f"{API}/stations/north/batches/7/signoff",
        json={"request_id": "stale-signoff-v3", "version": 3},
    )
    assert r_sign.status_code == 409
    conflict = r_sign.json()
    assert conflict["error"] == "version_conflict"
    assert conflict["details"]["submitted_version"] == 3
    assert conflict["details"]["current_version"] == 4

    # They can read the version-4 findings through the same address.
    g = await north_ds.client.get(f"{API}/stations/north/batches/7")
    batch = g.json()["batch"]
    assert batch["version"] == 4
    assert batch["status"] == "open"
    assert any(f["content"] == "移交期间确认追加：版本4发现" for f in batch["findings"])

    # Signing at the current version succeeds and fixes version 4.
    r_ok = await north_ds.client.post(
        f"{API}/stations/north/batches/7/signoff",
        json={"request_id": "fresh-signoff-v4", "version": 4},
    )
    assert r_ok.status_code == 200
    assert r_ok.json()["batch"]["signed_version"] == 4
    assert r_ok.json()["finding_count"] == 4


async def test_conflicted_signoff_request_is_replayable(north_ds):
    # First sign-off with a stale version yields a version conflict which is
    # itself the stored original result for that request number.
    body = {"request_id": "conflict-sign-req", "version": 1}
    r1 = await north_ds.client.post(
        f"{API}/stations/north/batches/7/signoff", json=body
    )
    assert r1.status_code == 409
    assert r1.json()["error"] == "version_conflict"
    # Advance the batch so the state changes, then resend the same request.
    await north_ds.client.post(
        f"{API}/stations/north/batches/7/findings",
        json={"request_id": "advance", "content": "又一条发现"},
    )
    r2 = await north_ds.client.post(
        f"{API}/stations/north/batches/7/signoff", json=body
    )
    # The original conflict result is replayed verbatim, not re-evaluated.
    assert r2.status_code == 409
    assert r2.json()["error"] == "version_conflict"
    assert r2.json()["details"]["current_version"] == 3  # batch 7 seeded at v3


# ---------------------------------------------------------------------------
# Request validation
# ---------------------------------------------------------------------------


async def test_invalid_bodies_return_400(north_ds):
    r = await north_ds.client.post(
        f"{API}/stations/north/batches/1/findings", json={"content": "no request id"}
    )
    assert r.status_code == 400
    assert r.json()["error"] == "invalid_request"

    r = await north_ds.client.post(
        f"{API}/stations/north/batches/1/findings",
        json={"request_id": "x", "content": ""},
    )
    assert r.status_code == 400

    r = await north_ds.client.post(
        f"{API}/stations/north/batches/8/signoff",
        json={"request_id": "y", "version": "not-an-int"},
    )
    assert r.status_code == 400

    r = await north_ds.client.post(
        f"{API}/stations/north/batches/1/findings", content=b"not json",
        headers={"content-type": "application/json"},
    )
    assert r.status_code == 400


async def test_admin_endpoints_require_token(north_ds):
    r = await north_ds.client.get(f"{API}/admin/stations/north/export")
    assert r.status_code == 401
    r = await north_ds.client.get(
        f"{API}/admin/stations/north/export", headers={"X-Admin-Token": "wrong"}
    )
    assert r.status_code == 401
    r = await north_ds.client.get(
        f"{API}/admin/stations/north/export", headers=auth_headers()
    )
    assert r.status_code == 200


# ---------------------------------------------------------------------------
# Legacy (auto-increment, same-named) schema adoption
# ---------------------------------------------------------------------------


def _create_legacy_db(path: Path) -> None:
    import sqlite3

    conn = sqlite3.connect(str(path))
    conn.executescript(
        """
        CREATE TABLE batches (
            id INTEGER PRIMARY KEY AUTOINCREMENT,
            sample_id TEXT,
            version INTEGER DEFAULT 1,
            signed INTEGER DEFAULT 0
        );
        CREATE TABLE findings (
            id INTEGER PRIMARY KEY AUTOINCREMENT,
            batch_id INTEGER,
            content TEXT
        );
        INSERT INTO batches(sample_id, version, signed) VALUES ('LEGACY-N-1', 2, 0);
        INSERT INTO batches(sample_id, version, signed) VALUES ('LEGACY-N-9', 1, 1);
        INSERT INTO findings(batch_id, content) VALUES (1, '旧库保留发现 A');
        INSERT INTO findings(batch_id, content) VALUES (1, '旧库保留发现 B');
        INSERT INTO findings(batch_id, content) VALUES (2, '旧库已签核批次发现');
        """
    )
    conn.commit()
    conn.close()


async def test_legacy_autoinc_schema_is_migrated_and_preserved(tmp_path, monkeypatch):
    db = tmp_path / "legacy.db"
    _create_legacy_db(db)
    monkeypatch.setenv("INSPECTION_STATION", "north")
    ds = Datasette([str(db)], plugins_dir=str(PLUGIN_DIR))
    try:
        r = await ds.client.get(f"{API}/stations/north/batches/1")
        assert r.status_code == 200, r.text
        b = r.json()["batch"]
        assert b["sample_id"] == "LEGACY-N-1"
        assert b["version"] == 2
        assert b["status"] == "open"
        assert [f["content"] for f in b["findings"]] == ["旧库保留发现 A", "旧库保留发现 B"]

        r9 = await ds.client.get(f"{API}/stations/north/batches/2")
        b9 = r9.json()["batch"]
        assert b9["status"] == "signed"
        assert b9["signed_version"] == 1

        # Appending continues the station-local finding sequence.
        ra = await ds.client.post(
            f"{API}/stations/north/batches/1/findings",
            json={"request_id": "legacy-append", "content": "迁移后新发现"},
        )
        assert ra.status_code == 200, ra.text
        assert ra.json()["version"] == 3
        assert ra.json()["finding"]["id"] == 4  # legacy findings had ids 1..3
    finally:
        ds.close()


# ---------------------------------------------------------------------------
# Online merge: export from north -> merge into south -> replay
# ---------------------------------------------------------------------------


async def test_export_merge_and_replay_flow(north_ds, south_ds):
    # Produce pre-cutover writes on north, including a conflict outcome.
    await north_ds.client.post(
        f"{API}/stations/north/batches/7/findings",
        json={"request_id": "n-req-1", "content": "切流前追加 1"},
    )
    await north_ds.client.post(
        f"{API}/stations/north/batches/7/findings",
        json={"request_id": "n-req-2", "content": "切流前追加 2"},
    )
    stale = await north_ds.client.post(
        f"{API}/stations/north/batches/7/signoff",
        json={"request_id": "n-sign-stale", "version": 3},
    )
    assert stale.status_code == 409

    # Baseline export (consistent snapshot).
    exp_r = await north_ds.client.get(
        f"{API}/admin/stations/north/export", headers=auth_headers()
    )
    assert exp_r.status_code == 200
    export = exp_r.json()["export"]
    assert export["station"] == "north"
    north_max_seq = export["max_seq"]
    assert north_max_seq >= 3
    north_batch7 = next(b for b in export["batches"] if b["id"] == 7)
    assert north_batch7["version"] == 5  # seeded 3 + 2 appends

    # Merge baseline into the south instance under station namespace north.
    m = await south_ds.client.post(
        f"{API}/admin/stations/north/merge",
        json=export, headers=auth_headers(),
    )
    assert m.status_code == 200, m.text
    assert m.json()["counts"]["batches"] >= 5

    # South now serves the migrated north batch through the same API shape.
    g = await south_ds.client.get(f"{API}/stations/north/batches/7")
    assert g.status_code == 200
    sb7 = g.json()["batch"]
    assert sb7["version"] == 5
    assert any(f["content"] == "切流前追加 1" for f in sb7["findings"])
    assert any(f["content"] == "切流前追加 2" for f in sb7["findings"])

    # South's own station data is untouched and still independent.
    gs = await south_ds.client.get(f"{API}/stations/south/batches/7")
    assert gs.json()["batch"]["version"] == 2

    # A pre-cutover request number resubmitted at the merged south store
    # replays the original result (the stale signoff conflict).
    replay = await south_ds.client.post(
        f"{API}/stations/north/batches/7/signoff",
        json={"request_id": "n-sign-stale", "version": 3},
    )
    assert replay.status_code == 409
    assert replay.json()["error"] == "version_conflict"
    # The migrated journal row returns the ORIGINAL stored envelope.
    assert replay.headers.get("x-idempotent-replay") == "1"

    # Tail journal after the snapshot is empty here (all writes were in the
    # snapshot); a new write on north after the export is picked by after_seq.
    await north_ds.client.post(
        f"{API}/stations/north/batches/1/findings",
        json={"request_id": "n-req-tail", "content": "快照之后的尾部写入"},
    )
    tail = await north_ds.client.get(
        f"{API}/admin/stations/north/export?after_seq={north_max_seq}",
        headers=auth_headers(),
    )
    new_reqs = tail.json()["export"]["requests"]
    assert [r["request_id"] for r in new_reqs] == ["n-req-tail"]

    # Replay the tail write through the south business API.
    row = new_reqs[0]
    rr = await south_ds.client.post(
        row["path"].replace(API, API),  # path already includes full prefix
        json=json.loads(row["request_json"]),
        headers={"Content-Type": "application/json"},
    )
    assert rr.status_code == 200, rr.text
    g2 = await south_ds.client.get(f"{API}/stations/north/batches/1")
    assert any(f["content"] == "快照之后的尾部写入" for f in g2.json()["batch"]["findings"])


async def test_merge_is_idempotent(north_ds, south_ds):
    exp = (await north_ds.client.get(
        f"{API}/admin/stations/north/export", headers=auth_headers()
    )).json()["export"]
    r1 = await south_ds.client.post(
        f"{API}/admin/stations/north/merge", json=exp, headers=auth_headers()
    )
    r2 = await south_ds.client.post(
        f"{API}/admin/stations/north/merge", json=exp, headers=auth_headers()
    )
    assert r1.status_code == r2.status_code == 200
    # No duplicated north rows after a second merge.
    g = await south_ds.client.get(f"{API}/stations/north/batches")
    ids = [b["id"] for b in g.json()["batches"]]
    assert sorted(ids) == sorted({1, 2, 7, 8, 9})


async def test_merge_survives_seq_pk_collision_with_south_journal(north_ds, south_ds):
    # South's own traffic has already advanced the AUTOINCREMENT journal seq
    # (the real topology runs both clients concurrently).  The North export
    # carries its own seq 1..N which must NOT be inserted as the merged PK.
    for i in range(6):
        r = await south_ds.client.post(
            f"{API}/stations/south/batches/1/findings",
            json={"request_id": f"south-local-{i}", "content": f"南站本地写入 {i}"},
        )
        assert r.status_code == 200, r.text
    # North traffic with low source seqs.
    for i in range(5):
        r = await north_ds.client.post(
            f"{API}/stations/north/batches/2/findings",
            json={"request_id": f"north-lowseq-{i}", "content": f"北站低序号写入 {i}"},
        )
        assert r.status_code == 200, r.text
    exp = (await north_ds.client.get(
        f"{API}/admin/stations/north/export", headers=auth_headers()
    )).json()["export"]
    m = await south_ds.client.post(
        f"{API}/admin/stations/north/merge", json=exp, headers=auth_headers()
    )
    assert m.status_code == 200, m.text
    # Every North request id must now be present and replayable on South.
    for i in range(5):
        rr = await south_ds.client.post(
            f"{API}/stations/north/batches/2/findings",
            json={"request_id": f"north-lowseq-{i}", "content": f"北站低序号写入 {i}"},
        )
        assert rr.status_code == 200, rr.text
        assert rr.headers.get("x-idempotent-replay") == "1"
    g = await south_ds.client.get(f"{API}/stations/north/batches/2")
    contents = [f["content"] for f in g.json()["batch"]["findings"]]
    for i in range(5):
        assert f"北站低序号写入 {i}" in contents
    # South's own namespace is unaffected.
    gs = await south_ds.client.get(f"{API}/stations/south/batches/1")
    assert any(f"南站本地写入 {i}" in [x["content"] for x in gs.json()["batch"]["findings"]]
               for i in range(6))


async def test_alias_prefixes_work(north_ds):
    for prefix in (
        "/api/inspection",
        "/inspection/v1",
        "/api/stations",
    ):
        r = await north_ds.client.get(f"{prefix}/stations/north/batches/1")
        assert r.status_code == 200, (prefix, r.text)
    # Natural direct-station aliases.
    for path in ("/api/north/batches/1", "/api/v1/north/batches/1", "/v1/north/batches/1"):
        r = await north_ds.client.get(path)
        assert r.status_code == 200, (path, r.text)
        assert r.json()["batch"]["station"] == "north"


async def test_index_lists_contract(north_ds):
    r = await north_ds.client.get(API)
    assert r.status_code == 200
    assert "endpoints" in r.json()
