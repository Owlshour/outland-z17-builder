"""Local HTTP + SSE Telemetry Server for Outland Maps Final-5 Ultra-HD (z17) Tracker.

Bound strictly to 127.0.0.1:8788 (loopback only, runs cleanly alongside 127.0.0.1:8787).
Endpoints:
  GET  /                -> Real-time GUI frontend (dashboard/static/index.html)
  GET  /static/<file>   -> Static local assets (CSS/JS/SVG)
  GET  /api/live        -> Full in-memory live telemetry JSON snapshot
  GET  /api/state/<st>  -> Detailed per-state region & part matrix + R2 file inventory
  GET  /api/stream      -> Server-Sent Events (SSE) live push stream every 2 seconds
  GET  /api/health      -> Fast health probe for watchdog & launcher
  POST /api/refresh     -> Trigger immediate background telemetry poll
"""
from __future__ import annotations

import argparse
import http.server
import json
import logging
import logging.handlers
import mimetypes
import os
import re
import signal
import sys
import threading
import urllib.parse
from pathlib import Path
from typing import Any

ROOT = Path(__file__).resolve().parents[1]
if str(ROOT) not in sys.path:
    sys.path.insert(0, str(ROOT))

from dashboard.telemetry import TARGET_5_STATES, Z17TelemetryCollector, redact_secrets, utc_now_iso

STATIC_DIR = Path(__file__).resolve().parent / "static"
RUNS_DIR = ROOT / "runs"
SERVER_PID_FILE = RUNS_DIR / "z17_gui_server.pid"
SERVER_LOG_FILE = RUNS_DIR / "z17_gui_server.log"

_ALLOWED_HOSTS = frozenset({"127.0.0.1", "localhost", "::1"})
_LOOPBACK_HOST_RE = re.compile(
    r"^(?:127\.0\.0\.1|localhost|\[::1\])(?::(\d{1,5}))?\Z",
    re.IGNORECASE,
)
_STATE_ROUTE_RE = re.compile(r"^/api/state/([a-zA-Z]{2})$")


def _parse_loopback_host(host_header: str | None) -> tuple[str, int | None] | None:
    """Return (normalized_host, port_or_None) if host_header is a valid loopback Host, else None."""
    if not host_header or "\r" in host_header or "\n" in host_header:
        return None
    raw = host_header.strip(" \t")
    m = _LOOPBACK_HOST_RE.match(raw)
    if not m:
        return None
    port_str = m.group(1)
    port: int | None = None
    if port_str is not None:
        port = int(port_str)
        if port < 1 or port > 65535:
            return None
        host_part = raw[: -(len(port_str) + 1)]
    else:
        host_part = raw
    return host_part.lower(), port


def _is_valid_same_origin(origin_header: str | None, expected_host: tuple[str, int | None]) -> bool:
    """Validate that an HTTP Origin header is a loopback origin matching expected_host."""
    if not origin_header or "\r" in origin_header or "\n" in origin_header:
        return False
    raw = origin_header.strip(" \t")
    if not raw or raw.lower() == "null":
        return False
    parsed = urllib.parse.urlsplit(raw)
    if parsed.scheme.lower() != "http":
        return False
    if parsed.path not in ("", "/") or parsed.query or parsed.fragment:
        return False
    if parsed.username is not None or parsed.password is not None:
        return False
    origin_host = _parse_loopback_host(parsed.netloc)
    if origin_host is None:
        return False
    norm_origin = (origin_host[0], 80 if origin_host[1] is None else origin_host[1])
    norm_expected = (expected_host[0], 80 if expected_host[1] is None else expected_host[1])
    return norm_origin == norm_expected


def _configure_logging() -> logging.Logger:
    RUNS_DIR.mkdir(parents=True, exist_ok=True)
    logger = logging.getLogger("outland.z17gui")
    logger.setLevel(logging.INFO)
    if not logger.handlers:
        fh = logging.handlers.RotatingFileHandler(
            SERVER_LOG_FILE,
            maxBytes=1_048_576,
            backupCount=2,
            encoding="utf-8",
        )
        fmt = logging.Formatter("%(asctime)s [%(levelname)s] %(name)s: %(message)s")
        fh.setFormatter(fmt)
        logger.addHandler(fh)
        if sys.stderr is not None and not getattr(sys, "frozen", False):
            sh = logging.StreamHandler(sys.stderr)
            sh.setFormatter(fmt)
            logger.addHandler(sh)
    return logger


class Z17TrackerHTTPServer(http.server.ThreadingHTTPServer):
    allow_reuse_address = True
    daemon_threads = True

    def __init__(
        self,
        server_address: tuple[str, int],
        handler_cls: type[http.server.BaseHTTPRequestHandler],
        collector: Z17TelemetryCollector,
        watchdog_pid: int | None = None,
    ) -> None:
        super().__init__(server_address, handler_cls)
        self.collector = collector
        self.watchdog_pid = watchdog_pid
        self.shutdown_event = threading.Event()


class Z17RequestHandler(http.server.BaseHTTPRequestHandler):
    protocol_version = "HTTP/1.1"
    server: Z17TrackerHTTPServer  # type: ignore[assignment]

    def log_message(self, format: str, *args: Any) -> None:
        logging.getLogger("outland.z17gui.http").debug("%s - " + format, self.address_string(), *args)

    def _send_bytes(self, status: int, body: bytes, content_type: str, *, cache_control: str = "no-store") -> None:
        self.send_response(status)
        self.send_header("Content-Type", content_type)
        self.send_header("Content-Length", str(len(body)))
        self.send_header("Cache-Control", cache_control)
        self.send_header("X-Content-Type-Options", "nosniff")
        self.send_header("Referrer-Policy", "no-referrer")
        self.send_header("Connection", "close")
        self.end_headers()
        if body:
            self.wfile.write(body)

    def _send_json(self, status: int, payload: Any) -> None:
        raw = json.dumps(payload, ensure_ascii=False, separators=(",", ":")).encode("utf-8")
        self._send_bytes(status, raw, "application/json; charset=utf-8", cache_control="no-store")

    def _serve_static(self, rel_path: str) -> None:
        clean = rel_path.lstrip("/").replace("\\", "/")
        if not clean or ".." in clean.split("/"):
            self._send_json(400, {"error": "Invalid static path"})
            return
        target = (STATIC_DIR / clean).resolve()
        static_root = STATIC_DIR.resolve()
        if static_root not in target.parents or not target.exists() or not target.is_file():
            self._send_json(404, {"error": "Static asset not found"})
            return

        ctype, _ = mimetypes.guess_type(str(target))
        if target.suffix.lower() == ".js":
            ctype = "application/javascript; charset=utf-8"
        elif target.suffix.lower() == ".css":
            ctype = "text/css; charset=utf-8"
        elif target.suffix.lower() == ".html":
            ctype = "text/html; charset=utf-8"
        elif target.suffix.lower() == ".svg":
            ctype = "image/svg+xml"
        else:
            ctype = ctype or "application/octet-stream"

        data = target.read_bytes()
        cache = "no-cache" if target.suffix.lower() in (".html", ".js", ".css") else "public, max-age=3600"
        self._send_bytes(200, data, ctype, cache_control=cache)

    def _handle_sse(self) -> None:
        self.send_response(200)
        self.send_header("Content-Type", "text/event-stream; charset=utf-8")
        self.send_header("Cache-Control", "no-cache, no-store, must-revalidate")
        self.send_header("Connection", "keep-alive")
        self.send_header("X-Accel-Buffering", "no")
        self.send_header("X-Content-Type-Options", "nosniff")
        self.end_headers()

        try:
            self.wfile.write(b"retry: 2500\n")
            while not self.server.shutdown_event.is_set():
                snap = self.server.collector.get_live_snapshot()
                payload = json.dumps(snap, ensure_ascii=False, separators=(",", ":"))
                frame = f"event: snapshot\ndata: {payload}\n\n".encode("utf-8")
                self.wfile.write(frame)
                self.wfile.flush()
                if self.server.shutdown_event.wait(timeout=2.0):
                    break
        except (BrokenPipeError, ConnectionResetError, ConnectionAbortedError, OSError):
            return

    def _validate_loopback_host(self) -> tuple[str, int | None] | None:
        parsed_host = _parse_loopback_host(self.headers.get("Host"))
        if parsed_host is None:
            self._send_json(403, {"error": "Forbidden: invalid or non-loopback Host header"})
            return None
        return parsed_host

    def _validate_same_origin(self, req_host: tuple[str, int | None]) -> bool:
        if "Origin" not in self.headers:
            return True
        if not _is_valid_same_origin(self.headers.get("Origin"), req_host):
            self._send_json(403, {"error": "Forbidden: cross-origin request rejected"})
            return False
        return True

    def do_GET(self) -> None:  # noqa: N802
        if self._validate_loopback_host() is None:
            return

        parsed = urllib.parse.urlsplit(self.path)
        path = parsed.path

        if path in ("/", "/index.html"):
            self._serve_static("index.html")
            return
        if path == "/favicon.ico":
            svg = STATIC_DIR / "favicon.svg"
            if svg.exists():
                self._serve_static("favicon.svg")
            else:
                self._send_bytes(204, b"", "image/x-icon")
            return
        if path.startswith("/static/"):
            self._serve_static(path[len("/static/"):])
            return
        if path == "/api/health":
            self._send_json(200, self.server.collector.get_health(watchdog_pid=self.server.watchdog_pid))
            return
        if path == "/api/live":
            self._send_json(200, self.server.collector.get_live_snapshot())
            return
        if path == "/api/stream":
            self._handle_sse()
            return

        m_st = _STATE_ROUTE_RE.match(path)
        if m_st:
            st = m_st.group(1).lower()
            if st not in TARGET_5_STATES:
                self._send_json(404, {"error": f"State '{st}' is not in the final-5 z17 list ({', '.join(TARGET_5_STATES)})"})
                return
            detail = self.server.collector.get_state_detail(st)
            if detail is None:
                self._send_json(404, {"error": f"State '{st}' not loaded yet"})
                return
            self._send_json(200, detail)
            return

        self._send_json(404, {"error": "Endpoint not found"})

    def do_POST(self) -> None:  # noqa: N802
        req_host = self._validate_loopback_host()
        if req_host is None:
            return
        if not self._validate_same_origin(req_host):
            return

        parsed = urllib.parse.urlsplit(self.path)
        if parsed.path == "/api/refresh":
            raw_cl = self.headers.get("Content-Length")
            if raw_cl is not None:
                try:
                    cl = int(raw_cl.strip())
                except (TypeError, ValueError):
                    self._send_json(400, {"error": "Invalid Content-Length header"})
                    return
                if cl < 0:
                    self._send_json(400, {"error": "Negative Content-Length header"})
                    return
                if cl > 65536:
                    self._send_json(413, {"error": "Request body too large"})
                    return
                if cl > 0:
                    self.rfile.read(cl)
            triggered = self.server.collector.trigger_refresh()
            self._send_json(200, {"ok": True, "triggered": triggered, "ts_utc": utc_now_iso()})
            return
        self._send_json(404, {"error": "Endpoint not found"})


def run_server(
    *,
    host: str = "127.0.0.1",
    port: int = 8788,
    r2_poll_sec: float = 8.0,
    gh_poll_sec: float = 12.0,
    watchdog_pid: int | None = None,
) -> int:
    logger = _configure_logging()
    bind_host = (host or "127.0.0.1").strip().lower()
    if bind_host not in _ALLOWED_HOSTS:
        raise ValueError(f"Refusing non-loopback bind host {bind_host!r}")

    RUNS_DIR.mkdir(parents=True, exist_ok=True)
    SERVER_PID_FILE.write_text(str(os.getpid()), encoding="utf-8")

    collector = Z17TelemetryCollector(r2_poll_sec=r2_poll_sec, gh_poll_sec=gh_poll_sec)
    logger.info("Starting Outland Final-5 z17 GUI Tracker pid=%s on http://%s:%d", os.getpid(), bind_host, port)
    collector.start()

    httpd = Z17TrackerHTTPServer(
        (bind_host, int(port)),
        Z17RequestHandler,
        collector=collector,
        watchdog_pid=watchdog_pid,
    )

    def _request_shutdown(signum: int, _frame: Any) -> None:
        logger.info("Received signal %s; shutting down z17 tracker server...", signum)
        httpd.shutdown_event.set()
        threading.Thread(target=httpd.shutdown, daemon=True).start()

    for sig_name in ("SIGINT", "SIGTERM"):
        sig = getattr(signal, sig_name, None)
        if sig is not None:
            try:
                signal.signal(sig, _request_shutdown)
            except Exception:
                pass

    try:
        httpd.serve_forever(poll_interval=0.5)
    except KeyboardInterrupt:
        pass
    except Exception as exc:
        logger.error("Server loop error: %s", redact_secrets(str(exc)))
        return 1
    finally:
        httpd.shutdown_event.set()
        collector.stop()
        httpd.server_close()
        try:
            if SERVER_PID_FILE.exists() and SERVER_PID_FILE.read_text(encoding="utf-8").strip() == str(os.getpid()):
                SERVER_PID_FILE.unlink(missing_ok=True)
        except Exception:
            pass
        logger.info("z17 tracker server pid=%s stopped cleanly.", os.getpid())
    return 0


def main(argv: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser(description="Outland Maps Final-5 Ultra-HD (z17) Live GUI Server")
    parser.add_argument("--host", default="127.0.0.1")
    parser.add_argument("--port", type=int, default=8788)
    parser.add_argument("--r2-poll-sec", type=float, default=8.0)
    parser.add_argument("--gh-poll-sec", type=float, default=12.0)
    parser.add_argument("--watchdog-pid", type=int, default=None)
    args = parser.parse_args(argv)
    return run_server(
        host=args.host,
        port=args.port,
        r2_poll_sec=args.r2_poll_sec,
        gh_poll_sec=args.gh_poll_sec,
        watchdog_pid=args.watchdog_pid,
    )


if __name__ == "__main__":
    raise SystemExit(main())
