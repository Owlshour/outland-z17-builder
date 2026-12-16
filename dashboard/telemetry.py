"""Live ground-truth telemetry collector for Outland Maps Final-5 Ultra-HD (z17) Downloads.

Fuses read-only live sources into an in-memory snapshot served instantaneously
by /api/live, /api/state/<st>, and /api/stream (SSE):
  1. Cloudflare R2 live buckets (`outland-{nv,sd,ia,oh,va}-packs`, list_objects_v2 ONLY),
     plus periodic light fleet totals across the 10 already-completed z17 states.
  2. GitHub Actions cloud runners (`Owlshour/outland-z17-builder` active/recent jobs
     with cached plan-log state mapping + read-only 20-slot capacity check on sibling repos).
  3. Exact mathematical z17 tile & part grid from `regions/registry.json` (`160,000` tiles/part),
     yielding exact done/planned part counts, per-region part matrices (`part0000..part00XX`),
     real measured GiB/part projections, live throughput sparklines, and ETA.

Security & Isolation Invariants:
  - Strictly read-only against R2 (`list_objects_v2` only).
  - Strictly read-only against GitHub (`gh api` GET requests only).
  - Never returns or logs credentials, secret keys, tokens, or env vars.
"""
from __future__ import annotations

import collections
import concurrent.futures
import configparser
import datetime
import json
import logging
import math
import os
import re
import subprocess
import tempfile
import threading
import time
from pathlib import Path
from typing import Any

LOGGER = logging.getLogger("outland.z17gui.telemetry")

ROOT = Path(__file__).resolve().parents[1]
REGISTRY_PATH = ROOT / "regions" / "registry.json"
RUNS_DIR = ROOT / "runs"
HISTORY_FILE = RUNS_DIR / "z17_gui_history.json"
RUN_STATE_CACHE_FILE = RUNS_DIR / "z17_gui_run_states.json"

Z17_REPO = "Owlshour/outland-z17-builder"
OTHER_REPOS = (
    "Owlshour/outland-35state-pipeline",
    "Owlshour/MontanaFree",
    "Owlshour/OutlandMaps-CrossPlatform",
)
ACCOUNT_SLOT_CAP = 20
MAX_TILES_PER_PART = 160_000

TARGET_5_STATES: tuple[str, ...] = ("nv", "sd", "ia", "oh", "va")
COMPLETED_10_STATES: tuple[dict[str, Any], ...] = (
    {"code": "mt", "postal": "MT", "name": "Montana", "bucket": "outland-mt-packs", "fallback_gib": 65.0},
    {"code": "id", "postal": "ID", "name": "Idaho", "bucket": "outland-id-packs", "fallback_gib": 43.91},
    {"code": "wy", "postal": "WY", "name": "Wyoming", "bucket": "outland-wy-packs", "fallback_gib": 23.79},
    {"code": "co", "postal": "CO", "name": "Colorado", "bucket": "outland-co-packs", "fallback_gib": 52.78},
    {"code": "nm", "postal": "NM", "name": "New Mexico", "bucket": "outland-nm-packs", "fallback_gib": 43.11},
    {"code": "ut", "postal": "UT", "name": "Utah", "bucket": "outland-ut-packs", "fallback_gib": 29.85},
    {"code": "az", "postal": "AZ", "name": "Arizona", "bucket": "outland-az-packs", "fallback_gib": 47.72},
    {"code": "wi", "postal": "WI", "name": "Wisconsin", "bucket": "outland-wi-packs", "fallback_gib": 38.67},
    {"code": "fl", "postal": "FL", "name": "Florida", "bucket": "outland-fl-packs", "fallback_gib": 25.30},
    {"code": "in", "postal": "IN", "name": "Indiana", "bucket": "outland-in-packs", "fallback_gib": 22.33},
)

_Z17_FILE_RE = re.compile(r"^([a-z]{2})_sat_(r\d+[a-z]?)_z17(?:-part(\d+))?\.pmtiles$", re.IGNORECASE)
_PLAN_STATE_RE = re.compile(r"Planned\s+z17\s+regions\s+for\s+([a-z]{2})\s*:", re.IGNORECASE)
_BUILD_JOB_REG_RE = re.compile(r"build-z17\s*\([^)]*\b(r\d+[a-z]?)(?:-p\d+)?\b", re.IGNORECASE)
_SECRET_RE = re.compile(
    r"(?i)(aws_secret_access_key|secret_access_key|access_key_id|authorization|bearer|token|sig|skt|ske|sks|password)"
    r"([=:\s'\"]+)([^\s'\",&;]{4,})"
)

_CREATE_NO_WINDOW = getattr(subprocess, "CREATE_NO_WINDOW", 0x08000000) if os.name == "nt" else 0


def redact_secrets(text: str) -> str:
    return _SECRET_RE.sub(r"\1\2REDACTED", str(text or ""))


def _safe_error(exc: Exception | str) -> str:
    msg = str(exc).strip()
    if not msg and isinstance(exc, BaseException):
        msg = type(exc).__name__
    return redact_secrets(msg)[:300]


def utc_now() -> datetime.datetime:
    return datetime.datetime.now(datetime.timezone.utc)


def utc_now_iso() -> str:
    return utc_now().strftime("%Y-%m-%dT%H:%M:%SZ")


def parse_iso_ts(raw: str | None) -> float | None:
    if not raw:
        return None
    s = str(raw).strip()
    if not s:
        return None
    try:
        if s.endswith("Z"):
            s = s[:-1] + "+00:00"
        return datetime.datetime.fromisoformat(s).timestamp()
    except Exception:
        return None


def _lon2x(lon: float, z: int) -> int:
    return int(math.floor(((lon + 180.0) / 360.0) * (1 << z)))


def _lat2y(lat: float, z: int) -> int:
    rad = math.radians(lat)
    return int(math.floor((1.0 - math.log(math.tan(rad) + 1.0 / math.cos(rad)) / math.pi) / 2.0 * (1 << z)))


def _atomic_write_json(path: Path, data: Any) -> None:
    try:
        path.parent.mkdir(parents=True, exist_ok=True)
        fd, tmp = tempfile.mkstemp(dir=str(path.parent), prefix=f".{path.name}.", suffix=".tmp")
        try:
            with os.fdopen(fd, "w", encoding="utf-8") as fh:
                json.dump(data, fh, ensure_ascii=False)
            os.replace(tmp, path)
        except Exception:
            try:
                os.unlink(tmp)
            except OSError:
                pass
    except Exception:
        pass


def load_r2_credentials() -> tuple[str, str, str]:
    """Resolve (endpoint_url, access_key_id, secret_access_key) from env or rclone.conf."""
    acct = os.environ.get("R2_ACCOUNT_ID", "").strip()
    ak = os.environ.get("R2_ACCESS_KEY_ID", "").strip()
    sk = os.environ.get("R2_SECRET_ACCESS_KEY", "").strip()
    endpoint = os.environ.get("R2_ENDPOINT_URL", "").strip()
    if not endpoint and acct:
        endpoint = f"https://{acct}.r2.cloudflarestorage.com"

    if not (ak and sk and endpoint):
        candidates: list[Path] = []
        env_rclone = os.environ.get("RCLONE_CONFIG", "").strip()
        if env_rclone:
            candidates.append(Path(env_rclone))
        appdata = os.environ.get("APPDATA", "").strip()
        if appdata:
            candidates.append(Path(appdata) / "rclone" / "rclone.conf")
        candidates.append(Path.home() / ".config" / "rclone" / "rclone.conf")

        for cand in candidates:
            if not cand.exists() or not cand.is_file():
                continue
            cp = configparser.ConfigParser(interpolation=None)
            cp.read(cand, encoding="utf-8")
            sections = list(cp.sections())
            if "r2" in sections:
                sections.remove("r2")
                sections.insert(0, "r2")
            for sec in sections:
                ep = cp.get(sec, "endpoint", fallback="").strip()
                if "r2.cloudflarestorage.com" in ep.lower():
                    endpoint = ep
                    ak = cp.get(sec, "access_key_id", fallback="").strip()
                    sk = cp.get(sec, "secret_access_key", fallback="").strip()
                    break
            if ak and sk and endpoint:
                break

    if not (ak and sk and endpoint):
        raise RuntimeError("Missing R2 credentials in environment or rclone.conf")
    if not endpoint.startswith("https://"):
        endpoint = "https://" + endpoint.lstrip("/")
    return endpoint, ak, sk


def create_r2_client():
    import boto3
    from botocore.config import Config

    endpoint, ak, sk = load_r2_credentials()
    cfg = Config(
        region_name="auto",
        retries={"max_attempts": 4, "mode": "adaptive"},
        max_pool_connections=16,
        connect_timeout=20,
        read_timeout=60,
        s3={"addressing_style": "path"},
    )
    return boto3.client(
        "s3",
        endpoint_url=endpoint,
        aws_access_key_id=ak,
        aws_secret_access_key=sk,
        config=cfg,
    )


def _gh_api_json(endpoint: str, timeout: float = 15.0) -> Any:
    proc = subprocess.run(
        ["gh", "api", endpoint],
        capture_output=True,
        text=True,
        encoding="utf-8",
        errors="replace",
        timeout=timeout,
        creationflags=_CREATE_NO_WINDOW,
    )
    if proc.returncode != 0:
        raise RuntimeError(_safe_error(proc.stderr.strip() or f"gh api {endpoint} exited {proc.returncode}"))
    return json.loads(proc.stdout or "{}")


def _gh_api_text(endpoint: str, timeout: float = 12.0) -> str:
    proc = subprocess.run(
        ["gh", "api", "--allow-escape-sequences", endpoint],
        capture_output=True,
        text=True,
        encoding="utf-8",
        errors="replace",
        timeout=timeout,
        creationflags=_CREATE_NO_WINDOW,
    )
    if proc.returncode != 0:
        return ""
    return proc.stdout or ""


def load_5state_catalog() -> dict[str, dict[str, Any]]:
    """Compute exact planned z17 parts & tile counts for NV, SD, IA, OH, VA from regions/registry.json."""
    reg = json.loads(REGISTRY_PATH.read_text(encoding="utf-8"))
    catalog: dict[str, dict[str, Any]] = {}
    for st in TARGET_5_STATES:
        cfg = reg[st]
        regions_out: list[dict[str, Any]] = []
        total_parts = 0
        total_tiles = 0
        for r in cfg.get("regions") or []:
            rid = str(r["id"]).lower()
            bb = r["bbox"]
            x1, x2 = _lon2x(bb[0], 17), _lon2x(bb[2], 17)
            y1, y2 = _lat2y(bb[3], 17), _lat2y(bb[1], 17)
            tiles = max(1, (x2 - x1 + 1) * (y2 - y1 + 1))
            n_parts = max(1, math.ceil(tiles / MAX_TILES_PER_PART))
            expected_files = (
                [f"{st}_sat_{rid}_z17.pmtiles"]
                if n_parts == 1
                else [f"{st}_sat_{rid}_z17-part{idx:04d}.pmtiles" for idx in range(n_parts)]
            )
            regions_out.append({
                "id": rid,
                "title": str(r.get("title") or rid.upper()),
                "short_title": str(r.get("title") or rid.upper()).split("—", 1)[-1].strip(),
                "subtitle": str(r.get("subtitle") or ""),
                "bbox": bb,
                "tiles": tiles,
                "parts_planned": n_parts,
                "expected_files": expected_files,
            })
            total_parts += n_parts
            total_tiles += tiles

        catalog[st] = {
            "code": st,
            "postal": st.upper(),
            "name": str(cfg.get("name") or st.upper()),
            "agency": str(cfg.get("agency") or ""),
            "bucket": f"outland-{st}-packs",
            "regions": regions_out,
            "region_count": len(regions_out),
            "parts_planned": total_parts,
            "tiles_planned": total_tiles,
        }
    return catalog


class Z17TelemetryCollector:
    """Thread-safe live telemetry collector for the Final 5 z17 states."""

    def __init__(
        self,
        *,
        r2_poll_sec: float = 8.0,
        gh_poll_sec: float = 12.0,
        fleet_poll_sec: float = 300.0,
    ) -> None:
        self.r2_poll_sec = max(4.0, float(r2_poll_sec))
        self.gh_poll_sec = max(6.0, float(gh_poll_sec))
        self.fleet_poll_sec = max(60.0, float(fleet_poll_sec))

        self.started_at = time.time()
        self.started_at_utc = utc_now_iso()

        self._lock = threading.Lock()
        self._stop_event = threading.Event()
        self._refresh_event = threading.Event()
        self._last_manual_refresh = 0.0

        self._catalog = load_5state_catalog()
        self._r2_client = None

        # Live R2 data for the 5 target states
        self._r2_by_state: dict[str, list[dict[str, Any]]] = {st: [] for st in TARGET_5_STATES}
        self._r2_last_ok_ts: float | None = None
        self._r2_error: str | None = None

        # Fleet summary for the 10 already-completed states
        self._completed_10: list[dict[str, Any]] = [
            {
                "code": s["code"],
                "postal": s["postal"],
                "name": s["name"],
                "bucket": s["bucket"],
                "z17_files": 0,
                "z17_gib": s["fallback_gib"],
                "verified": False,
            }
            for s in COMPLETED_10_STATES
        ]
        self._fleet_last_ok_ts: float | None = None

        # GitHub Actions state
        self._gh_data: dict[str, Any] = {
            "active_jobs": [],
            "recent_jobs": [],
            "isolation": {
                "account_slot_cap": ACCOUNT_SLOT_CAP,
                "z17_running": 0,
                "z17_queued": 0,
                "pipeline_35_running": 0,
                "pipeline_35_queued": 0,
                "other_running": 0,
                "free_slots": ACCOUNT_SLOT_CAP,
            },
        }
        self._gh_last_ok_ts: float | None = None
        self._gh_error: str | None = None
        self._run_state_cache: dict[int, str] = {}
        self._completed_run_jobs_cache: dict[int, list[dict[str, Any]]] = {}
        self._load_run_state_cache()

        # Rolling throughput history (up to 60 samples)
        self._history: collections.deque[dict[str, Any]] = collections.deque(maxlen=60)
        self._load_history()

        # Compiled live snapshot & per-state inspector details
        self._live_snapshot: dict[str, Any] = {}
        self._state_details: dict[str, dict[str, Any]] = {}
        self._snapshot_seq: int = 0

        self._thread: threading.Thread | None = None

    def _load_history(self) -> None:
        if not HISTORY_FILE.exists():
            return
        try:
            raw = json.loads(HISTORY_FILE.read_text(encoding="utf-8"))
            if isinstance(raw, list):
                for item in raw[-60:]:
                    if isinstance(item, dict) and "ts" in item and "total_bytes" in item:
                        self._history.append(item)
        except Exception:
            pass

    def _save_history(self) -> None:
        _atomic_write_json(HISTORY_FILE, list(self._history))

    def _load_run_state_cache(self) -> None:
        if not RUN_STATE_CACHE_FILE.exists():
            return
        try:
            raw = json.loads(RUN_STATE_CACHE_FILE.read_text(encoding="utf-8"))
            if isinstance(raw, dict):
                for k, v in raw.items():
                    if str(k).isdigit() and isinstance(v, str) and len(v) == 2:
                        self._run_state_cache[int(k)] = v.lower()
        except Exception:
            pass

    def _save_run_state_cache(self) -> None:
        # Keep most recent 150 run mappings (snapshot under lock to avoid concurrent mutation race)
        with self._lock:
            items = sorted(self._run_state_cache.items(), key=lambda kv: kv[0])[-150:]
        _atomic_write_json(RUN_STATE_CACHE_FILE, {str(k): v for k, v in items})

    def start(self) -> None:
        if self._thread and self._thread.is_alive():
            return
        self._poll_all(force_r2=True, force_gh=True, force_fleet=True)
        self._thread = threading.Thread(target=self._run_loop, name="z17-telemetry-collector", daemon=True)
        self._thread.start()

    def stop(self) -> None:
        self._stop_event.set()
        self._refresh_event.set()
        if self._thread and self._thread.is_alive():
            self._thread.join(timeout=3.0)

    def trigger_refresh(self) -> bool:
        now = time.time()
        if now - self._last_manual_refresh < 3.0:
            return False
        self._last_manual_refresh = now
        self._refresh_event.set()
        return True

    def get_live_snapshot(self) -> dict[str, Any]:
        with self._lock:
            return dict(self._live_snapshot)

    def get_state_detail(self, state_code: str) -> dict[str, Any] | None:
        st = (state_code or "").strip().lower()
        with self._lock:
            item = self._state_details.get(st)
            return dict(item) if item is not None else None

    def get_health(self, watchdog_pid: int | None = None) -> dict[str, Any]:
        with self._lock:
            hero = (self._live_snapshot or {}).get("hero") or {}
            return {
                "ok": True,
                "service": "outland-z17-final5-gui-tracker",
                "pid": os.getpid(),
                "watchdog_pid": watchdog_pid,
                "uptime_sec": round(time.time() - self.started_at, 1),
                "started_at_utc": self.started_at_utc,
                "snapshot_seq": self._snapshot_seq,
                "r2_ok": self._r2_error is None and self._r2_last_ok_ts is not None,
                "gh_ok": self._gh_error is None and self._gh_last_ok_ts is not None,
                "parts_done": hero.get("parts_done", 0),
                "parts_planned": hero.get("parts_planned", 159),
                "live_gib": hero.get("live_gib", 0.0),
                "active_runners": hero.get("active_runners", 0),
            }

    def _run_loop(self) -> None:
        last_r2 = time.time()
        last_gh = time.time()
        last_fleet = time.time()

        while not self._stop_event.is_set():
            triggered = self._refresh_event.wait(timeout=1.5)
            if self._stop_event.is_set():
                break
            now = time.time()
            do_r2 = triggered or (now - last_r2 >= self.r2_poll_sec)
            do_gh = triggered or (now - last_gh >= self.gh_poll_sec)
            do_fleet = (now - last_fleet >= self.fleet_poll_sec)
            if triggered:
                self._refresh_event.clear()

            if do_r2 or do_gh or do_fleet:
                self._poll_all(force_r2=do_r2, force_gh=do_gh, force_fleet=do_fleet)
                t_done = time.time()
                if do_r2:
                    last_r2 = t_done
                if do_gh:
                    last_gh = t_done
                if do_fleet:
                    last_fleet = t_done

    def _poll_all(self, *, force_r2: bool, force_gh: bool, force_fleet: bool) -> None:
        with concurrent.futures.ThreadPoolExecutor(max_workers=3) as pool:
            futs: dict[str, concurrent.futures.Future] = {}
            if force_r2:
                futs["r2"] = pool.submit(self._poll_r2_5states)
            if force_gh:
                futs["gh"] = pool.submit(self._poll_github)
            if force_fleet:
                futs["fleet"] = pool.submit(self._poll_completed_10_fleet)

            for name, fut in futs.items():
                try:
                    fut.result(timeout=28.0)
                except Exception as exc:
                    LOGGER.warning("Collector task %s failed: %s", name, _safe_error(exc))

        self._rebuild_snapshot(record_sample=force_r2)

    # ------------------------------------------------------------------
    # Source 1: Cloudflare R2 (outland-{nv,sd,ia,oh,va}-packs, READ-ONLY)
    # ------------------------------------------------------------------
    def _get_r2_client(self):
        with self._lock:
            if self._r2_client is None:
                self._r2_client = create_r2_client()
            return self._r2_client

    def _reset_r2_client(self, failed_client: Any = None) -> None:
        with self._lock:
            if failed_client is None or self._r2_client is failed_client:
                self._r2_client = None

    def _list_bucket(self, bucket: str) -> list[dict[str, Any]]:
        client = self._get_r2_client()
        items: list[dict[str, Any]] = []
        token: str | None = None
        while True:
            kw: dict[str, Any] = {"Bucket": bucket}
            if token:
                kw["ContinuationToken"] = token
            resp = client.list_objects_v2(**kw)
            for obj in resp.get("Contents") or []:
                key = str(obj["Key"])
                lm = obj.get("LastModified")
                lm_iso = (
                    lm.astimezone(datetime.timezone.utc).strftime("%Y-%m-%dT%H:%M:%SZ")
                    if hasattr(lm, "astimezone")
                    else (str(lm) if lm else None)
                )
                lm_ts = lm.timestamp() if hasattr(lm, "timestamp") else (parse_iso_ts(lm_iso) or 0.0)
                items.append({
                    "key": key,
                    "name": key.rsplit("/", 1)[-1],
                    "size_bytes": int(obj.get("Size", 0)),
                    "last_modified": lm_iso,
                    "last_modified_ts": float(lm_ts),
                })
            if not resp.get("IsTruncated"):
                break
            token = resp.get("NextContinuationToken")
        return items

    def _poll_r2_5states(self) -> None:
        client = None
        try:
            client = self._get_r2_client()

            results: dict[str, list[dict[str, Any]]] = {}
            with concurrent.futures.ThreadPoolExecutor(max_workers=5) as pool:
                futs = {st: pool.submit(self._list_bucket, f"outland-{st}-packs") for st in TARGET_5_STATES}
                for st, fut in futs.items():
                    results[st] = fut.result(timeout=20.0)

            with self._lock:
                self._r2_by_state = results
                self._r2_last_ok_ts = time.time()
                self._r2_error = None
        except Exception as exc:
            self._reset_r2_client(client)
            with self._lock:
                self._r2_error = _safe_error(exc)

    def _poll_completed_10_fleet(self) -> None:
        try:
            self._get_r2_client()

            updated: list[dict[str, Any]] = []
            with concurrent.futures.ThreadPoolExecutor(max_workers=5) as pool:
                futs = {s["code"]: pool.submit(self._list_bucket, s["bucket"]) for s in COMPLETED_10_STATES}
                for s in COMPLETED_10_STATES:
                    code = s["code"]
                    try:
                        objs = futs[code].result(timeout=18.0)
                        z17 = [o for o in objs if "_z17" in o["name"] or (code == "mt" and "naip" in o["name"].lower() and o["name"].endswith(".pmtiles"))]
                        if code == "mt" and not z17:
                            # Montana bucket may store satellite packs under sat_ / z17 naming
                            z17 = [o for o in objs if "_sat_" in o["name"] and o["name"].endswith(".pmtiles")]
                        gib = sum(o["size_bytes"] for o in z17) / (1024.0 ** 3)
                        updated.append({
                            "code": code,
                            "postal": s["postal"],
                            "name": s["name"],
                            "bucket": s["bucket"],
                            "z17_files": len(z17),
                            "z17_gib": round(gib if gib > 1.0 else s["fallback_gib"], 2),
                            "verified": True,
                        })
                    except Exception:
                        updated.append({
                            "code": code,
                            "postal": s["postal"],
                            "name": s["name"],
                            "bucket": s["bucket"],
                            "z17_files": 0,
                            "z17_gib": s["fallback_gib"],
                            "verified": False,
                        })
            with self._lock:
                self._completed_10 = updated
                self._fleet_last_ok_ts = time.time()
        except Exception as exc:
            LOGGER.debug("Fleet poll skipped: %s", _safe_error(exc))

    # ------------------------------------------------------------------
    # Source 2: GitHub Actions (Owlshour/outland-z17-builder, READ-ONLY)
    # ------------------------------------------------------------------
    def _resolve_run_state(self, run_id: int, plan_job_id: int | None) -> str | None:
        with self._lock:
            cached = self._run_state_cache.get(run_id)
        if cached is not None:
            return cached
        if not plan_job_id:
            return None
        try:
            txt = _gh_api_text(f"repos/{Z17_REPO}/actions/jobs/{plan_job_id}/logs", timeout=10.0)
            m = _PLAN_STATE_RE.search(txt)
            if m:
                st = m.group(1).lower()
                with self._lock:
                    self._run_state_cache[run_id] = st
                self._save_run_state_cache()
                return st
        except Exception:
            pass
        return None

    def _poll_other_repo_slots(self, repo: str) -> dict[str, Any]:
        running = 0
        queued = 0
        seen: set[int] = set()
        for st in ("in_progress", "queued"):
            try:
                data = _gh_api_json(f"repos/{repo}/actions/runs?status={st}&per_page=15", timeout=10.0)
            except Exception:
                continue
            for r in data.get("workflow_runs") or []:
                rid = int(r["id"])
                if rid in seen:
                    continue
                seen.add(rid)
                try:
                    jd = _gh_api_json(f"repos/{repo}/actions/runs/{rid}/jobs?per_page=50", timeout=10.0)
                    jobs = jd.get("jobs") or []
                    jr = sum(1 for j in jobs if j.get("status") == "in_progress")
                    jq = sum(1 for j in jobs if j.get("status") in ("queued", "waiting", "pending"))
                    if jr == 0 and jq == 0:
                        if r.get("status") == "in_progress":
                            jr = 1
                        else:
                            jq = 1
                except Exception:
                    jr = 1 if r.get("status") == "in_progress" else 0
                    jq = 0 if r.get("status") == "in_progress" else 1
                running += jr
                queued += jq
        return {"repo": repo, "running": running, "queued": queued}

    def _parse_job(self, job: dict[str, Any], run_obj: dict[str, Any], state_code: str | None, now_ts: float) -> dict[str, Any]:
        jname = str(job.get("name") or "")
        status = str(job.get("status") or "queued")
        conclusion = job.get("conclusion")
        started_at = job.get("started_at")
        completed_at = job.get("completed_at")
        started_ts = parse_iso_ts(started_at)
        completed_ts = parse_iso_ts(completed_at)
        elapsed_sec = 0
        if started_ts:
            end_t = completed_ts if (completed_ts and status == "completed") else now_ts
            elapsed_sec = max(0, int(end_t - started_ts))

        m_reg = _BUILD_JOB_REG_RE.search(jname)
        region_id = m_reg.group(1).lower() if m_reg else None
        is_manifest = jname.lower() == "publish-manifest"
        is_plan = jname.lower() == "plan"

        reg_title = None
        if state_code and state_code in self._catalog and region_id:
            reg_cfg = next((rg for rg in self._catalog[state_code]["regions"] if rg["id"] == region_id), None)
            if reg_cfg:
                reg_title = reg_cfg["short_title"]

        raw_steps = job.get("steps") or []
        meaningful = [
            s for s in raw_steps
            if not str(s.get("name") or "").startswith("Post ") and str(s.get("name") or "") != "Complete job"
        ] or raw_steps
        steps_total = max(1, len(meaningful))
        steps_done = sum(1 for s in meaningful if s.get("status") == "completed")
        current_step = "Queued for GitHub runner..."
        for s in meaningful:
            if s.get("status") == "in_progress":
                current_step = str(s.get("name") or "Running...")
                break
        if status == "completed":
            current_step = "Completed" if conclusion == "success" else f"Finished ({conclusion or 'done'})"

        st_upper = state_code.upper() if state_code else "Z17"
        if region_id:
            shard_label = f"{st_upper} • {region_id.upper()}" + (f" — {reg_title}" if reg_title else "")
        elif is_manifest:
            shard_label = f"{st_upper} • Publish R2 manifest.json"
        else:
            shard_label = f"{st_upper} • {jname}"

        return {
            "id": int(job.get("id") or 0),
            "run_id": int(run_obj.get("id") or 0),
            "name": jname,
            "state": state_code,
            "region": region_id,
            "region_title": reg_title,
            "kind": "manifest" if is_manifest else ("plan" if is_plan else "z17"),
            "shard_label": shard_label,
            "status": status,
            "conclusion": conclusion,
            "started_at": started_at,
            "completed_at": completed_at,
            "elapsed_sec": elapsed_sec,
            "steps_done": steps_done,
            "steps_total": steps_total,
            "current_step": current_step,
            "html_url": job.get("html_url") or run_obj.get("html_url") or "",
            "is_helper_job": is_plan,
        }

    def _poll_github(self) -> None:
        now_ts = time.time()
        try:
            runs_resp = _gh_api_json(f"repos/{Z17_REPO}/actions/runs?per_page=20", timeout=15.0)
            runs = runs_resp.get("workflow_runs") or []

            active_runs = [r for r in runs if r.get("status") in ("in_progress", "queued", "waiting", "pending")]
            completed_runs = [r for r in runs if r.get("status") == "completed"][:8]

            def _fetch_run_jobs(run_obj: dict[str, Any], is_completed: bool) -> list[dict[str, Any]]:
                rid = int(run_obj["id"])
                if is_completed:
                    with self._lock:
                        cached_jobs = self._completed_run_jobs_cache.get(rid)
                    if cached_jobs is not None:
                        return list(cached_jobs)
                jd = _gh_api_json(f"repos/{Z17_REPO}/actions/runs/{rid}/jobs?per_page=50", timeout=15.0)
                jobs = jd.get("jobs") or []
                plan_j = next((j for j in jobs if str(j.get("name") or "").lower() == "plan" and j.get("status") == "completed"), None)
                st_code = self._resolve_run_state(rid, int(plan_j["id"]) if plan_j else None)
                parsed = [self._parse_job(j, run_obj, st_code, now_ts) for j in jobs]
                if is_completed:
                    with self._lock:
                        self._completed_run_jobs_cache[rid] = parsed
                        if len(self._completed_run_jobs_cache) > 40:
                            self._completed_run_jobs_cache.pop(next(iter(self._completed_run_jobs_cache)), None)
                return parsed

            active_jobs: list[dict[str, Any]] = []
            recent_jobs: list[dict[str, Any]] = []

            with concurrent.futures.ThreadPoolExecutor(max_workers=8) as pool:
                run_futs = (
                    [(r, False, pool.submit(_fetch_run_jobs, r, False)) for r in active_runs]
                    + [(r, True, pool.submit(_fetch_run_jobs, r, True)) for r in completed_runs]
                )
                other_futs = [pool.submit(self._poll_other_repo_slots, repo) for repo in OTHER_REPOS]

                for _r, _comp, fut in run_futs:
                    try:
                        for pj in fut.result(timeout=18.0):
                            if pj["is_helper_job"]:
                                continue
                            if pj["status"] in ("in_progress", "queued", "waiting", "pending"):
                                active_jobs.append(pj)
                            elif pj["status"] == "completed":
                                recent_jobs.append(pj)
                    except Exception:
                        continue

                other_res = []
                for fut in other_futs:
                    try:
                        other_res.append(fut.result(timeout=16.0))
                    except Exception:
                        pass

            active_jobs.sort(key=lambda j: (
                0 if j["status"] == "in_progress" else 1,
                TARGET_5_STATES.index(j["state"]) if j["state"] in TARGET_5_STATES else 99,
                j["region"] or "zz",
            ))
            recent_jobs.sort(key=lambda j: -(parse_iso_ts(j["completed_at"]) or 0))
            recent_jobs = recent_jobs[:25]

            z17_running = sum(1 for j in active_jobs if j["status"] == "in_progress")
            z17_queued = sum(1 for j in active_jobs if j["status"] != "in_progress")
            p35 = next((x for x in other_res if x["repo"] == "Owlshour/outland-35state-pipeline"), None)
            p35_run = int(p35["running"]) if p35 else 0
            p35_que = int(p35["queued"]) if p35 else 0
            other_run = sum(int(x["running"]) for x in other_res if x["repo"] != "Owlshour/outland-35state-pipeline")
            free_slots = max(0, ACCOUNT_SLOT_CAP - z17_running - p35_run - other_run)

            with self._lock:
                self._gh_data = {
                    "active_jobs": active_jobs,
                    "recent_jobs": recent_jobs,
                    "isolation": {
                        "account_slot_cap": ACCOUNT_SLOT_CAP,
                        "z17_running": z17_running,
                        "z17_queued": z17_queued,
                        "pipeline_35_running": p35_run,
                        "pipeline_35_queued": p35_que,
                        "other_running": other_run,
                        "free_slots": free_slots,
                    },
                }
                self._gh_last_ok_ts = time.time()
                self._gh_error = None
        except Exception as exc:
            with self._lock:
                self._gh_error = _safe_error(exc)

    # ------------------------------------------------------------------
    # Snapshot Compilation
    # ------------------------------------------------------------------
    def _rebuild_snapshot(self, *, record_sample: bool) -> None:
        now_ts = time.time()
        with self._lock:
            r2_by_state = {st: list(objs) for st, objs in self._r2_by_state.items()}
            gh_data = {
                "active_jobs": [dict(j) for j in self._gh_data.get("active_jobs") or []],
                "recent_jobs": [dict(j) for j in self._gh_data.get("recent_jobs") or []],
                "isolation": dict(self._gh_data.get("isolation") or {}),
            }
            completed_10 = [dict(c) for c in self._completed_10]
            r2_last_ok = self._r2_last_ok_ts
            r2_err = self._r2_error
            gh_last_ok = self._gh_last_ok_ts
            gh_err = self._gh_error

        # Map active runners by (state, region)
        active_by_st_reg: dict[tuple[str, str], list[dict[str, Any]]] = {}
        active_by_state: dict[str, list[dict[str, Any]]] = {st: [] for st in TARGET_5_STATES}
        for j in gh_data["active_jobs"]:
            st = j.get("state")
            rg = j.get("region")
            if st in active_by_state:
                active_by_state[st].append(j)
            if st and rg:
                active_by_st_reg.setdefault((st, rg), []).append(j)

        all_z17_arrivals: list[dict[str, Any]] = []
        states_summary: list[dict[str, Any]] = []
        state_details: dict[str, dict[str, Any]] = {}
        region_matrix: list[dict[str, Any]] = []

        total_parts_planned = 0
        total_parts_done = 0
        total_regions_planned = 0
        total_regions_done = 0
        total_bytes_live = 0
        total_est_bytes = 0.0
        total_tiles_planned = 0
        total_tiles_done = 0

        for st in TARGET_5_STATES:
            cat = self._catalog[st]
            objs = r2_by_state.get(st) or []
            obj_by_name = {o["name"]: o for o in objs}
            manifest_obj = obj_by_name.get("manifest.json")

            z17_objs: list[dict[str, Any]] = []
            by_reg_files: dict[str, dict[str, dict[str, Any]]] = {rg["id"]: {} for rg in cat["regions"]}

            expected_state_files = {fname for rg in cat["regions"] for fname in rg["expected_files"]}

            for o in objs:
                m = _Z17_FILE_RE.match(o["name"])
                if not m or m.group(1).lower() != st or int(o.get("size_bytes", 0)) < 100_000:
                    continue
                if o["name"] not in expected_state_files:
                    continue
                rid = m.group(2).lower()
                z17_objs.append({
                    **o,
                    "state": st,
                    "postal": st.upper(),
                    "region": rid,
                    "part_idx": int(m.group(3)) if m.group(3) is not None else 0,
                    "age_sec": max(0, int(now_ts - o["last_modified_ts"])) if o["last_modified_ts"] else 0,
                })
                by_reg_files.setdefault(rid, {})[o["name"]] = o

            all_z17_arrivals.extend(z17_objs)

            st_bytes = sum(o["size_bytes"] for o in z17_objs)
            st_parts_planned = cat["parts_planned"]
            regions_summary: list[dict[str, Any]] = []
            st_regions_done = 0
            st_tiles_done = 0
            st_parts_done = 0

            for rg in cat["regions"]:
                rid = rg["id"]
                live_map = by_reg_files.get(rid) or {}
                expected = rg["expected_files"]
                parts_chips: list[dict[str, Any]] = []
                reg_bytes = 0
                done_cnt = 0
                for idx, fname in enumerate(expected):
                    hit = live_map.get(fname)
                    if hit:
                        done_cnt += 1
                        reg_bytes += hit["size_bytes"]
                        parts_chips.append({
                            "idx": idx,
                            "label": f"p{idx:02d}",
                            "filename": fname,
                            "done": True,
                            "size_bytes": hit["size_bytes"],
                            "last_modified": hit["last_modified"],
                        })
                    else:
                        parts_chips.append({
                            "idx": idx,
                            "label": f"p{idx:02d}",
                            "filename": fname,
                            "done": False,
                            "size_bytes": 0,
                            "last_modified": None,
                        })

                st_parts_done += done_cnt
                reg_planned = rg["parts_planned"]
                reg_pct = min(100.0, round((done_cnt / max(1, reg_planned)) * 100.0, 1))
                reg_complete = done_cnt >= reg_planned
                if reg_complete:
                    st_regions_done += 1
                st_tiles_done += int(rg["tiles"] * (done_cnt / max(1, reg_planned)))

                reg_runners = active_by_st_reg.get((st, rid)) or []
                is_running = any(r["status"] == "in_progress" for r in reg_runners)
                is_queued = (not is_running) and len(reg_runners) > 0
                reg_status = "complete" if reg_complete else ("active" if is_running else ("queued" if is_queued else "pending"))

                reg_entry = {
                    "id": rid,
                    "title": rg["title"],
                    "short_title": rg["short_title"],
                    "subtitle": rg["subtitle"],
                    "parts_done": done_cnt,
                    "parts_planned": reg_planned,
                    "parts_remaining": max(0, reg_planned - done_cnt),
                    "pct": reg_pct,
                    "bytes": reg_bytes,
                    "gib": round(reg_bytes / (1024.0 ** 3), 2),
                    "tiles": rg["tiles"],
                    "status": reg_status,
                    "is_active": is_running,
                    "runner_url": reg_runners[0]["html_url"] if reg_runners else None,
                    "runner_elapsed_sec": reg_runners[0]["elapsed_sec"] if reg_runners else 0,
                    "parts": parts_chips,
                }
                regions_summary.append(reg_entry)
                region_matrix.append({
                    "state": st,
                    "postal": st.upper(),
                    "state_name": cat["name"],
                    **{k: v for k, v in reg_entry.items() if k != "parts"},
                })

            # Real measured average bytes/part for this state (fallback 1.15 GiB/part if 0 parts yet)
            avg_part_bytes = (st_bytes / st_parts_done) if st_parts_done > 0 else (1.15 * (1024.0 ** 3))
            st_est_bytes = max(float(st_bytes), avg_part_bytes * st_parts_planned)

            st_pct = min(100.0, round((st_parts_done / max(1, st_parts_planned)) * 100.0, 1))
            st_runners = active_by_state.get(st) or []
            st_live_runners = sum(1 for r in st_runners if r["status"] == "in_progress")
            st_complete = st_parts_done >= st_parts_planned
            st_status = "complete" if st_complete else ("active" if st_live_runners > 0 else "partial")

            # Attach real region progress onto active runner rows
            for r in st_runners:
                rid = r.get("region")
                if rid:
                    match_reg = next((rg for rg in regions_summary if rg["id"] == rid), None)
                    if match_reg:
                        r["parts_done"] = match_reg["parts_done"]
                        r["parts_planned"] = match_reg["parts_planned"]
                        r["region_pct"] = match_reg["pct"]
                        r["region_gib"] = match_reg["gib"]
                        # Smoothly reflect part progress + slight in-flight credit so bar moves visibly
                        in_flight_credit = min(0.85, (r["elapsed_sec"] % 1800) / 2100.0) if r["status"] == "in_progress" else 0.0
                        r["display_pct"] = min(
                            99.0 if match_reg["parts_done"] < match_reg["parts_planned"] else 100.0,
                            round(((match_reg["parts_done"] + in_flight_credit) / max(1, match_reg["parts_planned"])) * 100.0, 1),
                        )

            total_parts_planned += st_parts_planned
            total_parts_done += st_parts_done
            total_regions_planned += cat["region_count"]
            total_regions_done += st_regions_done
            total_bytes_live += st_bytes
            total_est_bytes += st_est_bytes
            total_tiles_planned += cat["tiles_planned"]
            total_tiles_done += st_tiles_done

            summary_obj = {
                "code": st,
                "postal": st.upper(),
                "name": cat["name"],
                "agency": cat["agency"],
                "bucket": cat["bucket"],
                "status": st_status,
                "is_active": st_live_runners > 0,
                "active_runners": st_live_runners,
                "parts_done": st_parts_done,
                "parts_planned": st_parts_planned,
                "parts_remaining": max(0, st_parts_planned - st_parts_done),
                "regions_done": st_regions_done,
                "regions_planned": cat["region_count"],
                "pct": st_pct,
                "live_bytes": st_bytes,
                "live_gib": round(st_bytes / (1024.0 ** 3), 2),
                "est_gib": round(st_est_bytes / (1024.0 ** 3), 1),
                "avg_part_gib": round(avg_part_bytes / (1024.0 ** 3), 2),
                "tiles_done": st_tiles_done,
                "tiles_planned": cat["tiles_planned"],
                "has_manifest": manifest_obj is not None,
                "manifest_updated": manifest_obj["last_modified"] if manifest_obj else None,
                "regions": [{k: v for k, v in rg.items() if k != "parts"} for rg in regions_summary],
            }
            states_summary.append(summary_obj)

            z17_sorted = sorted(z17_objs, key=lambda x: -(x["last_modified_ts"] or 0))
            state_details[st] = {
                **summary_obj,
                "regions": regions_summary,
                "active_runner_list": st_runners,
                "files": z17_sorted,
            }

        # Ensure any non-5-state active jobs also get a sensible display_pct
        for j in gh_data["active_jobs"]:
            if "display_pct" not in j:
                j["display_pct"] = round((j["steps_done"] / max(1, j["steps_total"])) * 100.0, 1)

        # Sort arrivals newest-first across all 5 buckets
        all_z17_arrivals.sort(key=lambda x: -(x["last_modified_ts"] or 0))
        recent_arrivals = all_z17_arrivals[:30]

        # Real arrival-based deltas from R2 LastModified timestamps (works immediately on boot!)
        cutoff_15m = now_ts - 900.0
        cutoff_60m = now_ts - 3600.0
        cutoff_3h = now_ts - 10800.0

        arr_15m = [a for a in all_z17_arrivals if a["last_modified_ts"] >= cutoff_15m]
        arr_60m = [a for a in all_z17_arrivals if a["last_modified_ts"] >= cutoff_60m]
        arr_3h = [a for a in all_z17_arrivals if a["last_modified_ts"] >= cutoff_3h]

        bytes_15m = sum(a["size_bytes"] for a in arr_15m)
        bytes_60m = sum(a["size_bytes"] for a in arr_60m)
        bytes_3h = sum(a["size_bytes"] for a in arr_3h)

        # Build 60-minute sparkline directly from 2-minute R2 arrival buckets (30 bins smoothed)
        spark_bins = 30
        bin_sec = 120.0
        bin_bytes = [0] * spark_bins
        for a in all_z17_arrivals:
            age = now_ts - a["last_modified_ts"]
            if 0 <= age < spark_bins * bin_sec:
                idx = spark_bins - 1 - int(age // bin_sec)
                if 0 <= idx < spark_bins:
                    bin_bytes[idx] += a["size_bytes"]
        # Moving 3-bin average so sparse 1.2 GiB part completions render as a clean speed curve
        spark_history: list[dict[str, Any]] = []
        for i in range(spark_bins):
            lo = max(0, i - 1)
            hi = min(spark_bins, i + 2)
            win_b = sum(bin_bytes[lo:hi])
            win_sec = (hi - lo) * bin_sec
            mb_s = (win_b / (1024.0 ** 2)) / max(1.0, win_sec)
            spark_history.append({"bin": i, "mb_s": round(mb_s, 3), "gib": round(bin_bytes[i] / (1024.0 ** 3), 2)})

        # Compute live throughput & ETA from best available rolling window (60m -> 3h -> 15m)
        gib_15m = bytes_15m / (1024.0 ** 3)
        gib_60m = bytes_60m / (1024.0 ** 3)
        gib_3h = bytes_3h / (1024.0 ** 3)

        if len(arr_60m) >= 2:
            parts_per_hr = float(len(arr_60m))
            live_gib_hr = gib_60m
            eta_basis = f"live {parts_per_hr:.1f} parts/hr (1h)"
        elif len(arr_3h) >= 2:
            parts_per_hr = len(arr_3h) / 3.0
            live_gib_hr = gib_3h / 3.0
            eta_basis = f"3h avg {parts_per_hr:.1f} parts/hr"
        elif len(arr_15m) >= 1:
            parts_per_hr = len(arr_15m) * 4.0
            live_gib_hr = gib_15m * 4.0
            eta_basis = f"15m pace {parts_per_hr:.1f} parts/hr"
        else:
            parts_per_hr = 0.0
            live_gib_hr = 0.0
            eta_basis = "measuring"

        live_mb_s = (live_gib_hr * 1024.0) / 3600.0
        parts_remaining = max(0, total_parts_planned - total_parts_done)
        eta_hours: float | None = None
        if parts_remaining == 0:
            eta_hours = 0.0
            eta_basis = "100% complete"
        elif parts_per_hr > 0:
            eta_hours = round(parts_remaining / parts_per_hr, 2)

        # Record rolling history sample
        if record_sample:
            self._history.append({
                "ts": round(now_ts, 1),
                "total_bytes": total_bytes_live,
                "parts_done": total_parts_done,
                "mb_s": round(live_mb_s, 3),
            })
            self._save_history()

        # Fleet 15-state rollup (10 completed + 5 active)
        completed_10_gib = sum(float(c["z17_gib"]) for c in completed_10)
        completed_5_count = sum(1 for s in states_summary if s["status"] == "complete")
        fleet_states_done = 10 + completed_5_count
        fleet_live_gib = round(completed_10_gib + (total_bytes_live / (1024.0 ** 3)), 2)
        fleet_est_gib = round(completed_10_gib + (total_est_bytes / (1024.0 ** 3)), 1)
        fleet_pct = min(100.0, round(((10.0 + (total_parts_done / max(1, total_parts_planned)) * 5.0) / 15.0) * 100.0, 1))

        overall_pct = min(100.0, round((total_parts_done / max(1, total_parts_planned)) * 100.0, 1))
        iso = gh_data["isolation"]

        with self._lock:
            self._snapshot_seq += 1
            seq = self._snapshot_seq
            self._state_details = state_details
            self._live_snapshot = {
                "schema_version": 1,
                "seq": seq,
                "generated_at_utc": utc_now_iso(),
                "repo": Z17_REPO,
                "buckets": [f"outland-{st}-packs" for st in TARGET_5_STATES],
                "collector_health": {
                    "r2_ok": r2_err is None and r2_last_ok is not None,
                    "r2_error": r2_err,
                    "r2_age_sec": round(now_ts - r2_last_ok, 1) if r2_last_ok else None,
                    "gh_ok": gh_err is None and gh_last_ok is not None,
                    "gh_error": gh_err,
                    "gh_age_sec": round(now_ts - gh_last_ok, 1) if gh_last_ok else None,
                },
                "hero": {
                    "parts_done": total_parts_done,
                    "parts_planned": total_parts_planned,
                    "parts_remaining": parts_remaining,
                    "parts_pct": overall_pct,
                    "regions_done": total_regions_done,
                    "regions_planned": total_regions_planned,
                    "live_bytes": total_bytes_live,
                    "live_gib": round(total_bytes_live / (1024.0 ** 3), 2),
                    "est_gib": round(total_est_bytes / (1024.0 ** 3), 1),
                    "tiles_done": total_tiles_done,
                    "tiles_planned": total_tiles_planned,
                    "bytes_last_15m_gib": round(gib_15m, 2),
                    "parts_last_15m": len(arr_15m),
                    "bytes_last_60m_gib": round(gib_60m, 2),
                    "parts_last_60m": len(arr_60m),
                    "live_gib_hr": round(live_gib_hr, 2),
                    "live_mb_s": round(live_mb_s, 2),
                    "parts_per_hr": round(parts_per_hr, 1),
                    "eta_hours": eta_hours,
                    "eta_basis": eta_basis,
                    "active_runners": iso.get("z17_running", 0),
                    "queued_runners": iso.get("z17_queued", 0),
                },
                "fleet": {
                    "states_done": fleet_states_done,
                    "states_total": 15,
                    "fleet_pct": fleet_pct,
                    "live_gib": fleet_live_gib,
                    "est_gib": fleet_est_gib,
                    "completed_10_gib": round(completed_10_gib, 2),
                    "completed_10": completed_10,
                },
                "throughput_history": spark_history,
                "states": states_summary,
                "regions": region_matrix,
                "runners": gh_data,
                "recent_arrivals": recent_arrivals,
            }
