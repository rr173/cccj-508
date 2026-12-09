"""
In-process tests for the metering-release plugin.

Runs Datasette's ASGI test client with the plugin loaded from
``plugin/metering_release.py`` (the same --plugins-dir mechanism used by the
real launcher), plus direct checks of the seed/contract helpers.

The slow-export pinning test drives a streaming CSV through httpx's
ASGI transport and publishes a new release while the export is open.
"""

from __future__ import annotations

import asyncio
import csv
import io
import sys
from pathlib import Path

import httpx
import pytest

from datasette.app import Datasette

ROOT = Path(__file__).resolve().parent.parent
PLUGIN_DIR = ROOT / "plugin"
TOOLS_DIR = ROOT / "tools"
sys.path.insert(0, str(TOOLS_DIR))

import metering_seed as seed  # noqa: E402

API = "/-/metering"
TOKEN = "test-admin-token"


# ---------------------------------------------------------------------------
# Fixtures
# ---------------------------------------------------------------------------


@pytest.fixture
def scenario(tmp_path, monkeypatch):
    work = tmp_path / "seed"
    manifest = seed.seed_all(work, n_points=80)
    state_dir = tmp_path / "state"
    monkeypatch.setenv("METERING_STATE_DIR", str(state_dir))
    monkeypatch.setenv("METERING_ADMIN_TOKEN", TOKEN)
    monkeypatch.setenv("METERING_INITIAL_VERSION", "v1")
    monkeypatch.setenv("METERING_ADMIN_ENABLED", "1")

    v1 = manifest["versions"]["v1"]
    ds = Datasette(
        [v1["readings_path"], v1["coefficients_path"]],
        plugins_dir=str(PLUGIN_DIR),
        crossdb=True,
    )
    yield ds, manifest, state_dir
    ds.close()


@pytest.fixture
async def live(scenario):
    ds, manifest, state_dir = scenario
    r = await ds.client.get(f"{API}/health")
    assert r.status_code == 200, r.text
    return ds, manifest, state_dir


def auth(token: str = TOKEN) -> dict:
    return {"X-Admin-Token": token}


def parse_csv(text: str):
    rows = list(csv.reader(io.StringIO(text)))
    if not rows:
        return [], []
    return rows[0], [tuple(row) for row in rows[1:]]


# ---------------------------------------------------------------------------
# Seed / contract helpers
# ---------------------------------------------------------------------------


def test_seed_headline_invariant_and_expected_rows(scenario):
    _ds, manifest, _state = scenario
    v1_dir = manifest["versions"]["v1"]["dir"]
    v2_dir = manifest["versions"]["v2"]["dir"]
    assert seed.point1_row(v1_dir) == (1, 8, 2, 16)
    assert seed.point1_row(v2_dir) == (1, 15, 3, 45)
    v3_dir = manifest["versions"]["v3"]["dir"]
    assert seed.point1_row(v3_dir) == (1, 16, 4, 64)
    # No mixed pairing is possible inside expected rows: identity holds.
    for pair_dir in (v1_dir, v2_dir, v3_dir):
        for pid, reading, coeff, result in seed.expected_report_rows(pair_dir):
            assert result == reading * coeff


# ---------------------------------------------------------------------------
# Baseline serving + version identification
# ---------------------------------------------------------------------------


async def test_health_and_current(live):
    ds, _m, _s = live
    r = await ds.client.get(f"{API}/health")
    body = r.json()
    assert r.status_code == 200
    assert body["current_version"] == "v1"
    assert r.headers["x-metering-release"] == "v1"

    r = await ds.client.get(f"{API}/current")
    assert r.status_code == 200
    assert r.json()["release"]["version"] == "v1"


async def test_idle_status_reports_zero_readers_excluding_self(live):
    """A status poll of the current release must not count its own lease."""
    ds, _m, _s = live
    for _ in range(20):
        r = await ds.client.get(f"{API}/releases")
        rel = next(x for x in r.json()["releases"] if x["version"] == "v1")
        if rel["active_readers"] == 0:
            break
        await asyncio.sleep(0.05)
    assert r.status_code == 200
    assert rel["active_readers"] == 0, rel
    assert rel["active_lease_kinds"] == {}
    # The current release is never drainable.
    assert rel["drainable"] is False


async def test_report_json_v1_is_16_and_carries_version(live):
    ds, _m, _s = live
    r = await ds.client.get(f"{API}/report.json")
    assert r.status_code == 200, r.text
    assert r.headers["x-metering-release"] == "v1"
    body = r.json()
    assert body["release_version"] == "v1"
    assert body["release"]["version"] == "v1"
    p1 = next(row for row in body["rows"] if row["point_id"] == 1)
    assert p1 == {"point_id": 1, "reading": 8, "coefficient": 2, "result": 16}
    assert body["row_count"] == 80
    assert all(row["result"] == row["reading"] * row["coefficient"] for row in body["rows"])


async def test_report_csv_v1_matches_seed_exactly(live):
    ds, manifest, _s = live
    r = await ds.client.get(f"{API}/report.csv")
    assert r.status_code == 200, r.text[:300]
    assert r.headers["x-metering-release"] == "v1"
    header, rows = parse_csv(r.text)
    assert header == ["point_id", "reading", "coefficient", "result"]
    expected = [
        (str(a), str(b), str(c), str(d))
        for a, b, c, d in seed.expected_report_rows(manifest["versions"]["v1"]["dir"])
    ]
    assert rows == expected
    assert next(row for row in rows if row[0] == "1") == ("1", "8", "2", "16")


async def test_leases_drain_after_json_html_csv_requests(live):
    """Regression: report view leases (and middleware request leases) must be
    released once a response completes, otherwise old versions can never be
    drained/evicted."""
    ds, _m, _s = live
    manager = ds._metering_manager
    await ds.client.get(f"{API}/report.json")
    await ds.client.get(f"{API}/report.html")
    r = await ds.client.get(f"{API}/report.csv")
    assert r.status_code == 200

    for _ in range(40):
        rel = manager.releases["v1"]
        if rel.reader_count == 0 and rel.export_count == 0:
            break
        await asyncio.sleep(0.05)
    rel = manager.releases["v1"]
    assert rel.reader_count == 0, rel.lease_kind_counts()
    assert rel.export_count == 0


async def test_html_report_shows_version_badge(live):
    ds, _m, _s = live
    r = await ds.client.get(f"{API}/report.html")
    assert r.status_code == 200
    assert "发布版本 v1" in r.text
    assert r.headers["x-metering-release"] == "v1"
    assert ">16<" in r.text  # point-1 result cell


async def test_native_table_and_crossdb_entry_keep_working_with_version_header(live):
    ds, _m, _s = live
    r = await ds.client.get("/readings/readings.json?_size=3")
    assert r.status_code == 200, r.text[:300]
    assert r.headers["x-metering-release"] == "v1"
    assert r.json()["rows"][0]["point_id"] == 1  # first row is point 1
    assert r.json()["rows"][0]["reading"] == 8

    r = await ds.client.get("/coefficients/coefficients.json?_size=3")
    assert r.status_code == 200
    assert r.headers["x-metering-release"] == "v1"
    assert r.json()["rows"][0]["point_id"] == 1
    assert r.json()["rows"][0]["coefficient"] == 2

    import urllib.parse

    sql = (
        "SELECT r.point_id, r.reading, c.coefficient, r.reading*c.coefficient "
        "FROM readings.readings r JOIN coefficients.coefficients c ON c.point_id=r.point_id "
        "ORDER BY r.point_id LIMIT 3"
    )
    r = await ds.client.get(
        f"/_memory/-/query.json?_shape=arrays&sql={urllib.parse.quote(sql)}"
    )
    assert r.status_code == 200, r.text[:500]
    assert r.headers["x-metering-release"] == "v1"
    first = r.json()["rows"][0]
    assert first == [1, 8, 2, 16]


# ---------------------------------------------------------------------------
# Auth + publish success
# ---------------------------------------------------------------------------


async def test_publish_requires_admin_token(live):
    ds, manifest, _s = live
    v2 = manifest["versions"]["v2"]
    r = await ds.client.post(
        f"{API}/releases",
        json={"version": "v2", "readings_path": v2["readings_path"],
              "coefficients_path": v2["coefficients_path"]},
    )
    assert r.status_code == 401
    assert r.json()["error"] == "unauthorized"

    r = await ds.client.post(
        f"{API}/releases",
        json={"version": "v2", "readings_path": v2["readings_path"],
              "coefficients_path": v2["coefficients_path"]},
        headers=auth("nope"),
    )
    assert r.status_code == 401


async def test_publish_v2_atomically_switches_pair_and_reports_45(live):
    ds, manifest, state_dir = live
    v2 = manifest["versions"]["v2"]
    r = await ds.client.post(
        f"{API}/releases",
        json={"version": "v2", "readings_path": v2["readings_path"],
              "coefficients_path": v2["coefficients_path"], "note": "correct point 1"},
        headers=auth(),
    )
    assert r.status_code == 201, r.text
    body = r.json()
    assert body["published"] is True
    assert body["previous_version"] == "v1"
    assert r.headers["x-metering-release"] == "v2"

    r = await ds.client.get(f"{API}/report.json")
    assert r.headers["x-metering-release"] == "v2"
    p1 = next(row for row in r.json()["rows"] if row["point_id"] == 1)
    assert p1 == {"point_id": 1, "reading": 15, "coefficient": 3, "result": 45}

    # Native URLs immediately serve the new generation and advertise v2.
    r = await ds.client.get("/readings/readings.json?_size=1")
    assert r.headers["x-metering-release"] == "v2"
    assert r.json()["rows"][0]["point_id"] == 1
    assert r.json()["rows"][0]["reading"] == 15

    # Status: current v2; v1 retained but drainable (no in-flight readers).
    r = await ds.client.get(f"{API}/releases")
    status = r.json()
    assert status["current_version"] == "v2"
    by_version = {rel["version"]: rel for rel in status["releases"]}
    assert by_version["v2"]["current"] is True
    assert by_version["v1"]["current"] is False
    assert by_version["v1"]["drainable"] is True
    # Snapshot files exist under the state dir.
    assert (state_dir / "releases" / "v2" / "readings.db").is_file()
    assert (state_dir / "releases" / "v2" / "coefficients.db").is_file()


async def test_publish_multipart_upload(live):
    ds, manifest, _s = live
    v2 = manifest["versions"]["v2"]
    files = {
        "readings": ("readings.db", Path(v2["readings_path"]).read_bytes(), "application/octet-stream"),
        "coefficients": ("coefficients.db", Path(v2["coefficients_path"]).read_bytes(),
                          "application/octet-stream"),
    }
    r = await ds.client.post(
        f"{API}/releases",
        data={"version": "v2-upload", "note": "uploaded pair"},
        files=files,
        headers={"X-Admin-Token": TOKEN},
    )
    assert r.status_code == 201, r.text
    assert r.json()["current_version"] == "v2-upload"
    r = await ds.client.get(f"{API}/report.json")
    p1 = next(row for row in r.json()["rows"] if row["point_id"] == 1)
    assert p1["result"] == 45
    assert r.headers["x-metering-release"] == "v2-upload"


# ---------------------------------------------------------------------------
# Validation all-or-nothing
# ---------------------------------------------------------------------------


@pytest.mark.parametrize(
    "fixture_key,version,expected_code",
    [
        ("bad-table", "v-bad-table", "missing_table"),
        ("bad-column", "v-bad-column", "missing_column"),
        ("bad-notsqlite", "v-bad-notsqlite", "file_unreadable"),
    ],
)
async def test_invalid_pairs_rejected_and_v1_kept(live, fixture_key, version, expected_code):
    ds, manifest, state_dir = live
    bad = manifest["bad"][fixture_key]
    v1 = manifest["versions"]["v1"]
    r = await ds.client.post(
        f"{API}/releases",
        json={"version": version,
              "readings_path": v1["readings_path"],
              "coefficients_path": bad["coefficients"]},
        headers=auth(),
    )
    assert r.status_code == 422, r.text
    body = r.json()
    assert body["ok"] is False
    assert body["error"] == "validation_failed"
    codes = [e["code"] for e in body["errors"]]
    assert expected_code in codes
    assert body["details"]["current_version"] == "v1"

    # Both online libraries still serve the original 16.
    r = await ds.client.get(f"{API}/report.json")
    assert r.headers["x-metering-release"] == "v1"
    p1 = next(row for row in r.json()["rows"] if row["point_id"] == 1)
    assert p1["result"] == 16

    # No release directory or staging leftovers.
    assert not (state_dir / "releases" / version).exists()
    leftovers = list((state_dir / "releases").glob(".staging-*"))
    assert leftovers == []


async def test_missing_file_and_missing_role_are_clear_failures(live):
    ds, manifest, _s = live
    v1 = manifest["versions"]["v1"]
    r = await ds.client.post(
        f"{API}/releases",
        json={"version": "v-missing",
              "readings_path": "/tmp/does-not-exist-metering/readings.db",
              "coefficients_path": v1["coefficients_path"]},
        headers=auth(),
    )
    assert r.status_code == 422
    assert "file_not_found" in [e["code"] for e in r.json()["errors"]]

    r = await ds.client.post(
        f"{API}/releases",
        json={"version": "v-one-file", "readings_path": v1["readings_path"]},
        headers=auth(),
    )
    assert r.status_code == 400
    assert "coefficients" in r.json()["message"]


async def test_duplicate_version_conflicts(live):
    ds, manifest, _s = live
    v2 = manifest["versions"]["v2"]
    payload = {"version": "v1", "readings_path": v2["readings_path"],
               "coefficients_path": v2["coefficients_path"]}
    r = await ds.client.post(f"{API}/releases", json=payload, headers=auth())
    assert r.status_code == 409
    assert r.json()["error"] == "version_exists"


# ---------------------------------------------------------------------------
# Slow export pinning across a publish (in-process ASGI streaming)
# ---------------------------------------------------------------------------


async def test_slow_csv_export_stays_on_old_version_across_publish(live):
    ds, manifest, _s = live
    v2 = manifest["versions"]["v2"]

    transport = httpx.ASGITransport(app=ds.app())
    async with httpx.AsyncClient(transport=transport, base_url="http://metering") as http:
        req = http.build_request("GET", f"{API}/report.csv")
        resp = await http.send(req, stream=True)
        assert resp.status_code == 200
        assert resp.headers["x-metering-release"] == "v1"
        aiter = resp.aiter_bytes(4096)
        first = await anext(aiter)
        assert b"point_id" in first

        # Publish v2 while the old export is only partially read.
        pr = await ds.client.post(
            f"{API}/releases",
            json={"version": "v2", "readings_path": v2["readings_path"],
                  "coefficients_path": v2["coefficients_path"]},
            headers=auth(),
        )
        assert pr.status_code == 201, pr.text

        # A new request already sees v2...
        jr = await ds.client.get(f"{API}/report.json")
        assert jr.headers["x-metering-release"] == "v2"
        assert next(r for r in jr.json()["rows"] if r["point_id"] == 1)["result"] == 45

        # ...while the held-open v1 export drains to its exact v1 content.
        chunks = [first]
        async for chunk in aiter:
            chunks.append(chunk)
        await resp.aclose()

    text = b"".join(chunks).decode("utf-8")
    header, rows = parse_csv(text)
    expected = [
        (str(a), str(b), str(c), str(d))
        for a, b, c, d in seed.expected_report_rows(manifest["versions"]["v1"]["dir"])
    ]
    assert header == ["point_id", "reading", "coefficient", "result"]
    assert rows == expected
    assert next(row for row in rows if row[0] == "1") == ("1", "8", "2", "16")


# ---------------------------------------------------------------------------
# Drain / evict lifecycle
# ---------------------------------------------------------------------------


async def test_evict_lifecycle_and_current_protection(live):
    ds, manifest, state_dir = live
    v2 = manifest["versions"]["v2"]
    v3 = manifest["versions"]["v3"]

    async def publish(version, info):
        r = await ds.client.post(
            f"{API}/releases",
            json={"version": version, "readings_path": info["readings_path"],
                  "coefficients_path": info["coefficients_path"]},
            headers=auth(),
        )
        assert r.status_code == 201, r.text

    await publish("v2", v2)
    await publish("v3", v3)

    # Current cannot be evicted.
    r = await ds.client.post(f"{API}/releases/v3/release", headers=auth())
    assert r.status_code == 409 and r.json()["error"] == "cannot_release_current"

    # v1 and v2 are drained (all short requests finished) -> evict both.
    for version in ("v1", "v2"):
        r = await ds.client.post(f"{API}/releases/{version}/release", headers=auth())
        assert r.status_code == 200, r.text
        assert r.json()["released"] is True
        assert not (state_dir / "releases" / version).exists()
        # Idempotent.
        r = await ds.client.post(f"{API}/releases/{version}/release", headers=auth())
        assert r.status_code == 200 and r.json()["already_released"] is True

    # Unknown version.
    r = await ds.client.post(f"{API}/releases/nope/release", headers=auth())
    assert r.status_code == 404

    # Live report unaffected and still v3 = 64.
    r = await ds.client.get(f"{API}/report.json")
    assert r.headers["x-metering-release"] == "v3"
    assert next(row for row in r.json()["rows"] if row["point_id"] == 1)["result"] == 64

    status = (await ds.client.get(f"{API}/releases")).json()
    assert status["current_version"] == "v3"
    states = {rel["version"]: rel["state"] for rel in status["releases"]}
    assert states == {"v1": "released", "v2": "released", "v3": "current"}


async def test_evict_busy_version_refused(live):
    """A superseded release with an active reader lease cannot be evicted;
    once the lease closes, eviction succeeds.  The HTTP-level slow-export
    version of this invariant is exercised by tools/acceptance.py against a
    real uvicorn server with TCP backpressure."""
    ds, manifest, _s = live
    manager = ds._metering_manager
    v2 = manifest["versions"]["v2"]
    v3 = manifest["versions"]["v3"]

    r = await ds.client.post(
        f"{API}/releases",
        json={"version": "v2", "readings_path": v2["readings_path"],
              "coefficients_path": v2["coefficients_path"], "note": "second correction"},
        headers=auth(),
    )
    assert r.status_code == 201, r.text
    assert r.json()["release"]["note"] == "second correction"  # note/meta ordering

    r = await ds.client.post(
        f"{API}/releases",
        json={"version": "v3", "readings_path": v3["readings_path"],
              "coefficients_path": v3["coefficients_path"]},
        headers=auth(),
    )
    assert r.status_code == 201

    # Simulate a still-running v2 CSV export holding a reader lease.
    lease = manager.acquire("v2", kind="csv-export")
    assert manager.releases["v2"].export_count == 1

    r = await ds.client.post(f"{API}/releases/v2/release", headers=auth())
    assert r.status_code == 409, r.text
    body = r.json()
    assert body["error"] == "release_busy"
    assert body["details"]["active_readers"] >= 1

    # The release is still present and serving.
    r = await ds.client.get(f"{API}/releases/v2")
    assert r.status_code == 200 and r.json()["release"]["state"] == "serving"

    lease.close()
    r = await ds.client.post(f"{API}/releases/v2/release", headers=auth())
    assert r.status_code == 200, r.text
    assert r.json()["release"]["state"] == "released"


# ---------------------------------------------------------------------------
# Multiple Datasette instances in one process get independent managers
# ---------------------------------------------------------------------------


async def test_two_instances_have_independent_managers(tmp_path):
    """Two Datasette instances in one process must keep separate managers.

    Per-instance plugin *config* (not process-global env) gives each its own
    state directory, mirroring two embedders in one Python process.
    """
    work_a = tmp_path / "a"
    manifest_a = seed.seed_all(work_a / "seed", n_points=20)
    state_a = tmp_path / "state-a"
    ds_a = Datasette(
        [manifest_a["versions"]["v1"]["readings_path"],
         manifest_a["versions"]["v1"]["coefficients_path"]],
        plugins_dir=str(PLUGIN_DIR),
        crossdb=True,
        config={"plugins": {"metering_release": {"state_dir": str(state_a),
                                                 "admin_token": TOKEN}}},
    )
    try:
        work_b = tmp_path / "b"
        manifest_b = seed.seed_all(work_b / "seed", n_points=20)
        state_b = tmp_path / "state-b"
        ds_b = Datasette(
            [manifest_b["versions"]["v1"]["readings_path"],
             manifest_b["versions"]["v1"]["coefficients_path"]],
            plugins_dir=str(PLUGIN_DIR),
            crossdb=True,
            config={"plugins": {"metering_release": {"state_dir": str(state_b),
                                                     "admin_token": TOKEN}}},
        )
        try:
            ra = await ds_a.client.get(f"{API}/report.json")
            rb = await ds_b.client.get(f"{API}/report.json")
            assert ra.status_code == rb.status_code == 200, (ra.text, rb.text)
            assert ra.json()["release_version"] == "v1"
            assert rb.json()["release_version"] == "v1"
            assert ds_a._metering_manager is not ds_b._metering_manager
            assert ds_a._metering_manager.state_dir == state_a
            assert ds_b._metering_manager.state_dir == state_b
            assert (state_a / "releases" / "v1" / "readings.db").is_file()
            assert (state_b / "releases" / "v1" / "readings.db").is_file()
        finally:
            ds_b.close()
    finally:
        ds_a.close()
