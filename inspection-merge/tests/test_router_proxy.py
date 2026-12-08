"""
Tests for the reloadable router proxy: prefix rewriting, atomic generation
swap, and per-upstream stats used by the cutover drain.
"""

from __future__ import annotations

import json
import threading
import time
import urllib.error
import urllib.request
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from pathlib import Path

import importlib.util

TOOLS = Path(__file__).resolve().parent.parent / "tools"
spec = importlib.util.spec_from_file_location("router_proxy_under_test", TOOLS / "router_proxy.py")
rp = importlib.util.module_from_spec(spec)
spec.loader.exec_module(rp)


class UpstreamHandler(BaseHTTPRequestHandler):
    label = "old"

    def log_message(self, *a):
        return

    def do_GET(self):
        body = json.dumps({"upstream": self.server.label, "path": self.path}).encode()
        self.send_response(200)
        self.send_header("Content-Type", "application/json")
        self.send_header("Content-Length", str(len(body)))
        self.end_headers()
        self.wfile.write(body)


def _start_upstream(label: str) -> tuple[ThreadingHTTPServer, int, threading.Thread]:
    srv = ThreadingHTTPServer(("127.0.0.1", 0), UpstreamHandler)
    srv.label = label
    srv.daemon_threads = True
    t = threading.Thread(target=srv.serve_forever, daemon=True)
    t.start()
    return srv, srv.server_address[1], t


def _free_port() -> int:
    import socket
    with socket.socket() as s:
        s.bind(("127.0.0.1", 0))
        return s.getsockname()[1]


def test_router_prefix_rewrite_and_reload(tmp_path):
    old_srv, old_port, old_t = _start_upstream("old-north")
    new_srv, new_port, new_t = _start_upstream("new-south")
    proxy_port = _free_port()
    admin_port = _free_port()
    cfg_path = tmp_path / "routes.json"
    cfg = {
        "listen": f"127.0.0.1:{proxy_port}",
        "admin_listen": f"127.0.0.1:{admin_port}",
        "routes": [
            {"name": "north", "prefix": "/north/v1",
             "upstream": f"http://127.0.0.1:{old_port}",
             "upstream_prefix": "/api/inspection/v1/stations/north"},
        ],
    }
    cfg_path.write_text(json.dumps(cfg))

    router = rp.Router(str(cfg_path))
    proxy = ThreadingHTTPServer(("127.0.0.1", proxy_port), rp.make_proxy_handler(router))
    proxy.daemon_threads = True
    threading.Thread(target=proxy.serve_forever, daemon=True).start()

    import urllib.request
    try:
        # Initial routing + prefix rewrite.
        with urllib.request.urlopen(
            f"http://127.0.0.1:{proxy_port}/north/v1/batches/7", timeout=5
        ) as r:
            data = json.loads(r.read())
        assert data["upstream"] == "old-north"
        assert data["path"] == "/api/inspection/v1/stations/north/batches/7"

        # Atomically repoint the route and reload.
        cfg["routes"][0]["upstream"] = f"http://127.0.0.1:{new_port}"
        cfg_path.write_text(json.dumps(cfg))
        st = router.reload()
        assert st["generation"] == 1
        with urllib.request.urlopen(
            f"http://127.0.0.1:{proxy_port}/north/v1/batches/1", timeout=5
        ) as r:
            data = json.loads(r.read())
        assert data["upstream"] == "new-south"
        assert data["path"] == "/api/inspection/v1/stations/north/batches/1"

        # Unknown prefix -> explicit 404 JSON, not a crash.
        try:
            urllib.request.urlopen(f"http://127.0.0.1:{proxy_port}/unknown/x", timeout=5)
            raise AssertionError("expected 404")
        except urllib.error.HTTPError as exc:  # noqa: F821
            assert exc.code == 404
            assert json.loads(exc.read())["error"] == "no_route"

        # Upstream stats expose the old URL for drain waiting.
        status = router.status()
        assert f"http://127.0.0.1:{old_port}" in status["upstreams"]
        assert status["upstreams"][f"http://127.0.0.1:{old_port}"]["total"] >= 1
    finally:
        proxy.shutdown()
        old_srv.shutdown()
        new_srv.shutdown()
