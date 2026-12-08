#!/usr/bin/env python3
"""
inspection-merge router: a dependency-free HTTP reverse proxy with atomic
route-table reload and in-flight request pinning.

Behavior that matters for the online cutover acceptance:

* The route table is loaded from a JSON config file and swapped atomically
  (polled by mtime, also reloadable over the admin port / SIGHUP).
* A request resolves its route and upstream ONCE when it arrives and keeps
  using that upstream for the whole exchange.  Requests that entered the
  old routing generation before a reload therefore finish against the OLD
  upstream -- exactly the graceful-drain semantics of ``nginx -s reload``
  (old worker keeps serving in-flight requests while new traffic uses the
  new config).
* Per-upstream in-flight counters are exposed on the admin port so the
  migration supervisor can wait for the old route to drain.

Config JSON::

    {
      "listen": "0.0.0.0:8080",
      "admin_listen": "0.0.0.0:8081",
      "upstream_timeout": 30,
      "routes": [
        {"name": "north", "prefix": "/north/v1",
         "upstream": "http://north-ds:8001",
         "upstream_prefix": "/api/inspection/v1/stations/north"},
        {"name": "south", "prefix": "/south/v1",
         "upstream": "http://south-ds:8001",
         "upstream_prefix": "/api/inspection/v1/stations/south"}
      ]
    }
"""

from __future__ import annotations

import argparse
import http.client
import json
import os
import socket
import sys
import threading
import time
import urllib.parse
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer

HOP_BY_HOP = {
    "connection",
    "keep-alive",
    "proxy-authenticate",
    "proxy-authorization",
    "te",
    "trailers",
    "transfer-encoding",
    "upgrade",
    "proxy-connection",
    "accept-encoding",  # we relay plain bodies
    "content-length",   # we recompute / forward our own framing
}


class UpstreamStats:
    def __init__(self, url: str):
        self.url = url
        self.active = 0
        self.total = 0
        self.errors = 0
        self._lock = threading.Lock()

    def enter(self):
        with self._lock:
            self.active += 1
            self.total += 1

    def leave(self, error: bool = False):
        with self._lock:
            self.active -= 1
            if error:
                self.errors += 1

    def snapshot(self) -> dict:
        with self._lock:
            return {"url": self.url, "active": self.active,
                    "total": self.total, "errors": self.errors}


class Route:
    def __init__(self, spec: dict, stats: UpstreamStats):
        self.name = spec["name"]
        self.prefix = spec["prefix"].rstrip("/")
        self.upstream = spec["upstream"].rstrip("/")
        self.upstream_prefix = spec.get("upstream_prefix", "").rstrip("/")
        self.stats = stats

    def matches(self, path: str) -> bool:
        return path == self.prefix or path.startswith(self.prefix + "/")

    def upstream_path(self, path: str, query: str) -> str:
        rest = path[len(self.prefix):]  # starts with "/" or is ""
        target = self.upstream_prefix + rest
        if query:
            target += "?" + query
        return target


class RouterState:
    def __init__(self, config: dict, stats_registry: dict[str, UpstreamStats]):
        self.generation = int(config.get("_generation", 0))
        self.config = config
        self.timeout = float(config.get("upstream_timeout", 30))
        self.routes: list[Route] = []
        for spec in config.get("routes", []):
            url = spec["upstream"].rstrip("/")
            stats = stats_registry.get(url)
            if stats is None:
                stats = UpstreamStats(url)
                stats_registry[url] = stats
            self.routes.append(Route(spec, stats))

    def resolve(self, path: str) -> Route | None:
        for route in self.routes:  # order = config order (first match wins)
            if route.matches(path):
                return route
        return None

    def status(self, registry: dict[str, UpstreamStats]) -> dict:
        return {
            "generation": self.generation,
            "routes": [
                {
                    "name": r.name,
                    "prefix": r.prefix,
                    "upstream": r.upstream,
                    "upstream_prefix": r.upstream_prefix,
                    "active": r.stats.active,
                }
                for r in self.routes
            ],
            "upstreams": {url: s.snapshot() for url, s in registry.items()},
        }


class Router:
    def __init__(self, config_path: str):
        self.config_path = config_path
        self._registry: dict[str, UpstreamStats] = {}
        self._lock = threading.RLock()
        self.state = self._load(generation=0)
        self._mtime = self._current_mtime()
        self._stop = threading.Event()

    def _current_mtime(self) -> float:
        try:
            return os.path.getmtime(self.config_path)
        except OSError:
            return 0.0

    def _read_config(self) -> dict:
        with open(self.config_path, "r", encoding="utf-8") as f:
            return json.load(f)

    def _load(self, generation: int) -> RouterState:
        cfg = self._read_config()
        cfg["_generation"] = generation
        return RouterState(cfg, self._registry)

    def reload(self) -> dict:
        with self._lock:
            new_state = self._load(self.state.generation + 1)
            old_gen = self.state.generation
            self.state = new_state
            self._mtime = self._current_mtime()
            print(
                f"[router] config reloaded generation {old_gen} -> {new_state.generation}: "
                + ", ".join(f"{r.name}->{r.upstream}" for r in new_state.routes),
                file=sys.stderr, flush=True,
            )
            return new_state.status(self._registry)

    def maybe_reload(self) -> bool:
        try:
            mtime = self._current_mtime()
            if mtime and mtime != self._mtime:
                self.reload()
                return True
        except Exception as exc:  # noqa: BLE001
            print(f"[router] config poll error: {exc}", file=sys.stderr, flush=True)
        return False

    def watch(self, interval: float = 0.2):
        while not self._stop.wait(interval):
            self.maybe_reload()

    def status(self) -> dict:
        with self._lock:
            st = self.state.status(self._registry)
            st["config_path"] = self.config_path
            st["config_mtime"] = self._mtime
            return st


def _parse_listen(value: str, default_host: str, default_port: int) -> tuple[str, int]:
    if ":" in value:
        host, port_s = value.rsplit(":", 1)
        return host or default_host, int(port_s)
    return value, default_port


def make_proxy_handler(router: Router):
    class ProxyHandler(BaseHTTPRequestHandler):
        protocol_version = "HTTP/1.1"
        server_version = "inspection-router/1.0"

        def log_message(self, fmt, *args):  # quiet default logging; we log ourselves
            return

        def _send_json(self, status: int, obj: dict, extra_headers=None):
            body = json.dumps(obj, ensure_ascii=False).encode("utf-8")
            self.send_response(status)
            self.send_header("Content-Type", "application/json; charset=utf-8")
            self.send_header("Content-Length", str(len(body)))
            self.send_header("Connection", "close")
            if extra_headers:
                for k, v in extra_headers.items():
                    self.send_header(k, v)
            self.end_headers()
            try:
                self.wfile.write(body)
            except (BrokenPipeError, ConnectionResetError):
                pass
            self.close_connection = True

        def _handle(self):
            started = time.monotonic()
            try:
                parsed = urllib.parse.urlsplit(self.path)
                path = parsed.path or "/"
                query = parsed.query or ""
                # Resolve against the current generation snapshot; the Route
                # object is captured for the lifetime of this exchange.
                state = router.state
                route = state.resolve(path)
                if route is None:
                    self._send_json(404, {"ok": False, "error": "no_route",
                                          "message": f"路由器没有匹配 {path} 的站点前缀"})
                    return

                length = int(self.headers.get("Content-Length") or 0)
                body = self.rfile.read(length) if length > 0 else b""

                fwd_headers = {}
                for k, v in self.headers.items():
                    if k.lower() in HOP_BY_HOP:
                        continue
                    fwd_headers[k] = v
                upstream_url = urllib.parse.urlsplit(route.upstream)
                upstream_host = upstream_url.hostname or "127.0.0.1"
                upstream_port = upstream_url.port or (443 if upstream_url.scheme == "https" else 80)
                fwd_headers["Host"] = f"{upstream_host}:{upstream_port}"
                fwd_headers["Content-Length"] = str(len(body))

                target = route.upstream_path(path, query)
                route.stats.enter()
                error = False
                try:
                    if upstream_url.scheme == "https":
                        conn = http.client.HTTPSConnection(
                            upstream_host, upstream_port, timeout=state.timeout,
                            context=__import__("ssl").create_default_context(),
                        )
                    else:
                        conn = http.client.HTTPConnection(
                            upstream_host, upstream_port, timeout=state.timeout
                        )
                    try:
                        conn.request(self.command, target, body=body, headers=fwd_headers)
                        resp = conn.getresponse()
                        resp_body = resp.read()
                    finally:
                        conn.close()
                except (OSError, http.client.HTTPException, socket.timeout) as exc:
                    error = True
                    self._send_json(
                        502,
                        {"ok": False, "error": "upstream_unavailable",
                         "message": f"上游 {route.upstream} 不可用: {exc}",
                         "route": route.name, "upstream": route.upstream},
                    )
                    print(
                        f"[router] {self.command} {path} route={route.name} "
                        f"-> {route.upstream} STATUS=502 err={exc} "
                        f"ms={int((time.monotonic() - started) * 1000)}",
                        file=sys.stderr, flush=True,
                    )
                    return
                finally:
                    route.stats.leave(error=error)

                # Relay the upstream response.
                self.send_response(resp.status, resp.reason)
                relayed = {}
                for k, v in resp.getheaders():
                    if k.lower() in HOP_BY_HOP or k.lower() in ("content-encoding",):
                        continue
                    relayed[k] = v
                for k, v in relayed.items():
                    self.send_header(k, v)
                self.send_header("Content-Length", str(len(resp_body)))
                self.send_header("Connection", "close")
                self.send_header("X-Router-Route", route.name)
                self.send_header("X-Router-Generation", str(state.generation))
                self.end_headers()
                try:
                    self.wfile.write(resp_body)
                except (BrokenPipeError, ConnectionResetError):
                    pass
                self.close_connection = True
                ms = int((time.monotonic() - started) * 1000)
                print(
                    f"[router] {self.command} {path} route={route.name} "
                    f"gen={state.generation} -> {route.upstream}{target.split('?')[0]} "
                    f"STATUS={resp.status} bytes={len(resp_body)} ms={ms} "
                    f"active={route.stats.active}",
                    file=sys.stderr, flush=True,
                )
            except Exception as exc:  # noqa: BLE001 - never crash the proxy
                try:
                    self._send_json(500, {"ok": False, "error": "router_error",
                                          "message": str(exc)})
                except Exception:
                    pass
                print(f"[router] handler error: {exc!r}", file=sys.stderr, flush=True)

        do_GET = _handle
        do_POST = _handle
        do_PUT = _handle
        do_PATCH = _handle
        do_DELETE = _handle
        do_OPTIONS = _handle

    return ProxyHandler


def make_admin_handler(router: Router):
    class AdminHandler(BaseHTTPRequestHandler):
        protocol_version = "HTTP/1.1"

        def log_message(self, fmt, *args):
            return

        def _json(self, status: int, obj: dict):
            body = json.dumps(obj, ensure_ascii=False).encode("utf-8")
            self.send_response(status)
            self.send_header("Content-Type", "application/json; charset=utf-8")
            self.send_header("Content-Length", str(len(body)))
            self.send_header("Connection", "close")
            self.end_headers()
            self.wfile.write(body)
            self.close_connection = True

        def do_GET(self):
            path = urllib.parse.urlsplit(self.path).path
            if path in ("/status", "/__router/admin/status"):
                self._json(200, {"ok": True, **router.status()})
            elif path in ("/health", "/__router/admin/health"):
                self._json(200, {"ok": True, "service": "inspection-router-admin"})
            else:
                self._json(404, {"ok": False, "error": "not_found"})

        def do_POST(self):
            path = urllib.parse.urlsplit(self.path).path
            if path in ("/reload", "/__router/admin/reload"):
                try:
                    status = router.reload()
                    self._json(200, {"ok": True, **status})
                except Exception as exc:  # noqa: BLE001
                    self._json(500, {"ok": False, "error": "reload_failed",
                                     "message": str(exc)})
            else:
                self._json(404, {"ok": False, "error": "not_found"})

    return AdminHandler


def main(argv=None) -> int:
    parser = argparse.ArgumentParser(description="inspection-merge reloadable router")
    parser.add_argument("--config", default=os.environ.get("ROUTER_CONFIG", "routes.json"))
    parser.add_argument("--host", default=None)
    parser.add_argument("--port", type=int, default=None)
    parser.add_argument("--admin-host", default=None)
    parser.add_argument("--admin-port", type=int, default=None)
    args = parser.parse_args(argv)

    router = Router(args.config)
    listen = router.state.config.get("listen", "0.0.0.0:8080")
    admin_listen = router.state.config.get("admin_listen", "0.0.0.0:8081")
    host, port = _parse_listen(listen, "0.0.0.0", 8080)
    ahost, aport = _parse_listen(admin_listen, "0.0.0.0", 8081)
    if args.host:
        host = args.host
    if args.port:
        port = args.port
    if args.admin_host:
        ahost = args.admin_host
    if args.admin_port:
        aport = args.admin_port

    proxy_server = ThreadingHTTPServer((host, port), make_proxy_handler(router))
    proxy_server.daemon_threads = True
    admin_server = ThreadingHTTPServer((ahost, aport), make_admin_handler(router))
    admin_server.daemon_threads = True

    watcher = threading.Thread(target=router.watch, name="router-config-watch", daemon=True)
    watcher.start()
    threading.Thread(target=admin_server.serve_forever, name="router-admin", daemon=True).start()

    print(f"[router] proxy listening on http://{host}:{port} (config {args.config})",
          file=sys.stderr, flush=True)
    print(f"[router] admin listening on http://{ahost}:{aport}",
          file=sys.stderr, flush=True)

    stop = threading.Event()

    def _shutdown(signum, frame):  # noqa: ARG001
        print(f"[router] received signal {signum}, shutting down", file=sys.stderr, flush=True)
        stop.set()

    try:
        import signal

        signal.signal(signal.SIGTERM, _shutdown)
        signal.signal(signal.SIGINT, _shutdown)
        signal.signal(signal.SIGHUP, lambda *a: router.reload())
    except (ValueError, OSError):
        pass  # not main thread / unsupported platform

    proxy_thread = threading.Thread(target=proxy_server.serve_forever, name="router-proxy",
                                    daemon=True)
    proxy_thread.start()
    stop.wait()
    proxy_server.shutdown()
    admin_server.shutdown()
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
