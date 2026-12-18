"""Persistent Background Watchdog Supervisor for Outland Maps Final-5 z17 GUI Tracker.

Keeps `dashboard/server.py` permanently alive on http://127.0.0.1:8788 (detached, zero console).
Supports `--daemon`, `--status`, `--stop`.
"""
from __future__ import annotations

import argparse
import ctypes
import datetime
import json
import logging
import logging.handlers
import os
import signal
import subprocess
import sys
import tempfile
import time
import urllib.request
from pathlib import Path
from typing import Any

ROOT = Path(__file__).resolve().parents[1]
if str(ROOT) not in sys.path:
    sys.path.insert(0, str(ROOT))

from dashboard.telemetry import redact_secrets

DASHBOARD_DIR = Path(__file__).resolve().parent
SERVER_SCRIPT = DASHBOARD_DIR / "server.py"
RUNS_DIR = ROOT / "runs"
WATCHDOG_PID_FILE = RUNS_DIR / "z17_gui_watchdog.pid"
SERVER_PID_FILE = RUNS_DIR / "z17_gui_server.pid"
WATCHDOG_STATE_FILE = RUNS_DIR / "z17_gui_watchdog.json"
WATCHDOG_LOG_FILE = RUNS_DIR / "z17_gui_watchdog.log"

_CREATE_NO_WINDOW = getattr(subprocess, "CREATE_NO_WINDOW", 0x08000000) if os.name == "nt" else 0
_DETACHED_PROCESS = getattr(subprocess, "DETACHED_PROCESS", 0x00000008) if os.name == "nt" else 0
_CREATE_NEW_PROCESS_GROUP = getattr(subprocess, "CREATE_NEW_PROCESS_GROUP", 0x00000200) if os.name == "nt" else 0


def _utc_now_iso() -> str:
    return datetime.datetime.now(datetime.timezone.utc).strftime("%Y-%m-%dT%H:%M:%SZ")


def _configure_logging() -> logging.Logger:
    RUNS_DIR.mkdir(parents=True, exist_ok=True)
    logger = logging.getLogger("outland.z17gui.watchdog")
    logger.setLevel(logging.INFO)
    if not logger.handlers:
        fh = logging.handlers.RotatingFileHandler(
            WATCHDOG_LOG_FILE,
            maxBytes=1_048_576,
            backupCount=2,
            encoding="utf-8",
        )
        fh.setFormatter(logging.Formatter("%(asctime)s [%(levelname)s] %(message)s"))
        logger.addHandler(fh)
    return logger


def _resolve_pythonw() -> str:
    exe = Path(sys.executable)
    if os.name == "nt":
        if exe.name.lower() == "pythonw.exe":
            return str(exe)
        cand = exe.with_name("pythonw.exe")
        if cand.exists():
            return str(cand)
    return str(exe)


def is_pid_alive(pid: int | None) -> bool:
    if not pid or pid <= 0:
        return False
    if os.name == "nt":
        try:
            PROCESS_QUERY_LIMITED_INFORMATION = 0x1000
            STILL_ACTIVE = 259
            kernel32 = ctypes.windll.kernel32
            handle = kernel32.OpenProcess(PROCESS_QUERY_LIMITED_INFORMATION, False, int(pid))
            if not handle:
                return False
            try:
                code = ctypes.c_ulong(0)
                if kernel32.GetExitCodeProcess(handle, ctypes.byref(code)):
                    return int(code.value) == STILL_ACTIVE
                return False
            finally:
                kernel32.CloseHandle(handle)
        except Exception:
            return False
    try:
        os.kill(int(pid), 0)
        return True
    except OSError:
        return False


def _terminate_pid(pid: int | None) -> bool:
    if not pid or not is_pid_alive(pid):
        return False
    if os.name == "nt":
        try:
            subprocess.run(
                ["taskkill", "/PID", str(int(pid)), "/T", "/F"],
                capture_output=True,
                text=True,
                timeout=8.0,
                creationflags=_CREATE_NO_WINDOW,
            )
            return True
        except Exception:
            return False
    try:
        os.kill(int(pid), signal.SIGTERM)
        return True
    except OSError:
        return False


def _read_pid_file(path: Path) -> int | None:
    if not path.exists():
        return None
    try:
        return int(path.read_text(encoding="utf-8").strip())
    except Exception:
        return None


def probe_health(host: str = "127.0.0.1", port: int = 8788, timeout: float = 2.5) -> dict[str, Any] | None:
    url = f"http://{host}:{port}/api/health"
    req = urllib.request.Request(url, headers={"Accept": "application/json"})
    try:
        with urllib.request.urlopen(req, timeout=timeout) as resp:
            if resp.status == 200:
                return json.loads(resp.read().decode("utf-8"))
    except Exception:
        return None
    return None


def _atomic_write_json(path: Path, payload: dict[str, Any]) -> None:
    path.parent.mkdir(parents=True, exist_ok=True)
    fd, tmp_path = tempfile.mkstemp(
        dir=str(path.parent),
        prefix=f".{path.name}.",
        suffix=".tmp",
    )
    fh = None
    try:
        fh = os.fdopen(fd, "w", encoding="utf-8")
        with fh:
            fh.write(json.dumps(payload, indent=2) + "\n")
            fh.flush()
        os.replace(tmp_path, path)
    except Exception:
        if fh is None:
            try:
                os.close(fd)
            except OSError:
                pass
        try:
            os.unlink(tmp_path)
        except OSError:
            pass
        raise


def _write_watchdog_state(
    *,
    host: str,
    port: int,
    server_pid: int | None,
    restarts: int,
    status: str,
    started_at_utc: str,
) -> None:
    try:
        payload = {
            "watchdog_pid": os.getpid(),
            "server_pid": server_pid,
            "status": status,
            "url": f"http://{host}:{port}",
            "restarts": restarts,
            "started_at_utc": started_at_utc,
            "updated_at_utc": _utc_now_iso(),
        }
        _atomic_write_json(WATCHDOG_STATE_FILE, payload)
    except Exception:
        pass


def get_status(host: str = "127.0.0.1", port: int = 8788) -> dict[str, Any]:
    wd_pid = _read_pid_file(WATCHDOG_PID_FILE)
    srv_pid = _read_pid_file(SERVER_PID_FILE)
    health = probe_health(host, port)
    return {
        "url": f"http://{host}:{port}",
        "watchdog_pid": wd_pid,
        "watchdog_alive": is_pid_alive(wd_pid),
        "server_pid": health.get("pid") if health else srv_pid,
        "server_healthy": health is not None,
        "health": health,
    }


def stop_tracker(host: str = "127.0.0.1", port: int = 8788) -> dict[str, Any]:
    wd_pid = _read_pid_file(WATCHDOG_PID_FILE)
    srv_pid = _read_pid_file(SERVER_PID_FILE)
    health = probe_health(host, port, timeout=1.5)
    if health and isinstance(health.get("pid"), int):
        srv_pid = int(health["pid"])
    killed_wd = _terminate_pid(wd_pid)
    killed_srv = _terminate_pid(srv_pid)
    time.sleep(0.5)
    WATCHDOG_PID_FILE.unlink(missing_ok=True)
    SERVER_PID_FILE.unlink(missing_ok=True)
    return {
        "ok": True,
        "stopped_watchdog_pid": wd_pid if killed_wd else None,
        "stopped_server_pid": srv_pid if killed_srv else None,
    }


def spawn_detached_watchdog(host: str = "127.0.0.1", port: int = 8788, wait_sec: float = 35.0) -> dict[str, Any]:
    existing_wd = _read_pid_file(WATCHDOG_PID_FILE)
    existing_health = probe_health(host, port, timeout=2.0)
    if existing_wd and is_pid_alive(existing_wd) and existing_health:
        return {
            "ok": True,
            "already_running": True,
            "url": f"http://{host}:{port}",
            "watchdog_pid": existing_wd,
            "server_pid": existing_health.get("pid"),
            "health": existing_health,
        }

    if existing_wd and not is_pid_alive(existing_wd):
        WATCHDOG_PID_FILE.unlink(missing_ok=True)

    pyw = _resolve_pythonw()
    cmd = [pyw, str(Path(__file__).resolve()), "--host", host, "--port", str(int(port))]
    creation_flags = (_CREATE_NO_WINDOW | _DETACHED_PROCESS | _CREATE_NEW_PROCESS_GROUP) if os.name == "nt" else 0
    subprocess.Popen(
        cmd,
        cwd=str(ROOT),
        stdin=subprocess.DEVNULL,
        stdout=subprocess.DEVNULL,
        stderr=subprocess.DEVNULL,
        close_fds=True,
        creationflags=creation_flags,
    )

    deadline = time.time() + float(wait_sec)
    health = None
    while time.time() < deadline:
        health = probe_health(host, port, timeout=2.0)
        if health:
            break
        time.sleep(0.6)

    return {
        "ok": health is not None,
        "already_running": False,
        "url": f"http://{host}:{port}",
        "watchdog_pid": _read_pid_file(WATCHDOG_PID_FILE),
        "server_pid": health.get("pid") if health else _read_pid_file(SERVER_PID_FILE),
        "health": health,
    }


def run_watchdog_loop(*, host: str = "127.0.0.1", port: int = 8788) -> int:
    logger = _configure_logging()
    bind_host = (host or "127.0.0.1").strip().lower()
    if bind_host not in ("127.0.0.1", "localhost"):
        raise ValueError(f"Watchdog only permits loopback host, got {bind_host!r}")

    existing_pid = _read_pid_file(WATCHDOG_PID_FILE)
    if existing_pid and existing_pid != os.getpid() and is_pid_alive(existing_pid):
        return 0

    RUNS_DIR.mkdir(parents=True, exist_ok=True)
    WATCHDOG_PID_FILE.write_text(str(os.getpid()), encoding="utf-8")
    started_at_utc = _utc_now_iso()
    logger.info("Z17 WATCHDOG START pid=%s supervising http://%s:%d", os.getpid(), bind_host, port)

    stop_flag = False
    child: subprocess.Popen | None = None

    def _on_signal(signum: int, _frame: Any) -> None:
        nonlocal stop_flag
        stop_flag = True

    for sig_name in ("SIGINT", "SIGTERM"):
        sig = getattr(signal, sig_name, None)
        if sig is not None:
            try:
                signal.signal(sig, _on_signal)
            except Exception:
                pass

    pyw = _resolve_pythonw()
    restarts = 0
    backoff_sec = 1.0

    try:
        while not stop_flag:
            stale_srv = _read_pid_file(SERVER_PID_FILE)
            if stale_srv and is_pid_alive(stale_srv) and (child is None or child.pid != stale_srv):
                _terminate_pid(stale_srv)
                time.sleep(0.5)

            cmd = [
                pyw,
                str(SERVER_SCRIPT),
                "--host", bind_host,
                "--port", str(int(port)),
                "--watchdog-pid", str(os.getpid()),
            ]
            child = subprocess.Popen(
                cmd,
                cwd=str(ROOT),
                stdin=subprocess.DEVNULL,
                stdout=subprocess.DEVNULL,
                stderr=subprocess.DEVNULL,
                close_fds=True,
                creationflags=_CREATE_NO_WINDOW if os.name == "nt" else 0,
            )
            child_start = time.time()
            consec_fails = 0
            _write_watchdog_state(host=bind_host, port=port, server_pid=child.pid, restarts=restarts, status="running", started_at_utc=started_at_utc)

            while not stop_flag:
                rc = child.poll()
                if rc is not None:
                    logger.warning("z17 server pid=%s exited with code %s; restarting.", child.pid, rc)
                    break

                uptime = time.time() - child_start
                if uptime >= 25.0:
                    health = probe_health(bind_host, port, timeout=3.0)
                    if health is None:
                        consec_fails += 1
                        if consec_fails >= 3:
                            _terminate_pid(child.pid)
                            try:
                                child.wait(timeout=5.0)
                            except Exception:
                                pass
                            break
                    else:
                        consec_fails = 0
                        if uptime >= 35.0:
                            backoff_sec = 1.0
                        _write_watchdog_state(host=bind_host, port=port, server_pid=child.pid, restarts=restarts, status="healthy", started_at_utc=started_at_utc)
                time.sleep(5.0)

            if stop_flag:
                break
            restarts += 1
            time.sleep(backoff_sec)
            backoff_sec = min(10.0, backoff_sec * 2.0)
    except Exception as exc:
        logger.error("Watchdog fatal error: %s", redact_secrets(str(exc)))
        return 1
    finally:
        if child is not None and child.poll() is None:
            _terminate_pid(child.pid)
        try:
            if WATCHDOG_PID_FILE.exists() and WATCHDOG_PID_FILE.read_text(encoding="utf-8").strip() == str(os.getpid()):
                WATCHDOG_PID_FILE.unlink(missing_ok=True)
        except Exception:
            pass
    return 0


def main(argv: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser(description="Persistent Watchdog for Outland Final-5 z17 GUI Tracker")
    parser.add_argument("--host", default="127.0.0.1")
    parser.add_argument("--port", type=int, default=8788)
    parser.add_argument("--daemon", action="store_true")
    parser.add_argument("--status", action="store_true")
    parser.add_argument("--stop", action="store_true")
    args = parser.parse_args(argv)

    if args.status:
        print(json.dumps(get_status(host=args.host, port=args.port), indent=2))
        return 0
    if args.stop:
        print(json.dumps(stop_tracker(host=args.host, port=args.port), indent=2))
        return 0
    if args.daemon:
        res = spawn_detached_watchdog(host=args.host, port=args.port)
        print(json.dumps(res, indent=2))
        return 0 if res.get("ok") else 1
    return run_watchdog_loop(host=args.host, port=args.port)


if __name__ == "__main__":
    raise SystemExit(main())
