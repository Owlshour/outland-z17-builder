#!/usr/bin/env python3
"""
Unified Resume-Safe Ultra-HD (z17) USDA NAIP PMTiles Builder for Outland Maps LLC.

Supports all 14 states (id, wy, co, nm, ut, wi, az, nv, sd, ia, in, oh, fl, va):
- Uses exact buffered regional polygons (regions/{st}_regions_buffered.geojson) when present
  for id, wy, co, nm, ut so zero out-of-state tiles are fetched.
- Uses regions/registry.json bounding boxes for wi, az, nv, sd, ia, in, oh, fl, va.
- Streams newest public-domain USDA NAIP Cloud-Optimized GeoTIFFs (2023-2025, 30cm-60cm)
  directly from Microsoft Planetary Computer Azure Blob Storage via GDAL/rasterio WarpedVRT
  overviews (zero slow ImageServer timeouts, multi-Gbps Azure backbone to GitHub Actions),
  composites quad seams cleanly, encodes crisp WebP z17 tiles, verifies with go-pmtiles,
  and uploads directly to private Cloudflare R2 buckets with idempotent --check-r2 resume.
"""
import argparse
import concurrent.futures
import datetime
import email.utils
import hashlib
import io
import json
import math
import os
import re
import shutil
import sqlite3
import subprocess
import sys
import tempfile
import threading
import time
from collections import OrderedDict
from pathlib import Path

MPC_STAC_SEARCH_URL = "https://planetarycomputer.microsoft.com/api/stac/v1/search"
MPC_SAS_TOKEN_URL = "https://planetarycomputer.microsoft.com/api/sas/v1/token/naip"
REPO_ROOT = Path(__file__).resolve().parents[1]
REGIONS_DIR = REPO_ROOT / "regions"
REGISTRY_PATH = REGIONS_DIR / "registry.json"

HALF_WM = 20037508.342789244
QUAD_KEY_RE = re.compile(r"(m_\d{7}_[ns][ew])", re.IGNORECASE)


def lon2x(lon: float, z: int) -> int:
    return int(math.floor(((lon + 180.0) / 360.0) * (2 ** z)))


def lat2y(lat: float, z: int) -> int:
    rad = math.radians(lat)
    return int(math.floor((1.0 - math.log(math.tan(rad) + 1.0 / math.cos(rad)) / math.pi) / 2.0 * (2 ** z)))


def tile_bbox_ll(z: int, x: int, y: int):
    n = 1 << z
    w = x / n * 360.0 - 180.0
    e = (x + 1) / n * 360.0 - 180.0
    no = math.degrees(math.atan(math.sinh(math.pi * (1.0 - 2.0 * y / n))))
    so = math.degrees(math.atan(math.sinh(math.pi * (1.0 - 2.0 * (y + 1) / n))))
    return w, so, e, no


def bbox_intersects(a, b) -> bool:
    return a[0] < b[2] and a[2] > b[0] and a[1] < b[3] and a[3] > b[1]


def get_r2_s3_client():
    import boto3

    acct = os.environ.get("R2_ACCOUNT_ID", "").strip()
    ak = os.environ.get("R2_ACCESS_KEY_ID", "").strip()
    sk = os.environ.get("R2_SECRET_ACCESS_KEY", "").strip()
    if not (acct and ak and sk):
        raise RuntimeError("Missing R2_ACCOUNT_ID / R2_ACCESS_KEY_ID / R2_SECRET_ACCESS_KEY env vars.")
    return boto3.client(
        "s3",
        endpoint_url=f"https://{acct}.r2.cloudflarestorage.com",
        aws_access_key_id=ak,
        aws_secret_access_key=sk,
        region_name="auto",
    )


MIN_PMTILES_BYTES = 100_000


def remote_object_exists(s3, bucket: str, remote_key: str, min_bytes: int = MIN_PMTILES_BYTES) -> int | None:
    try:
        head = s3.head_object(Bucket=bucket, Key=remote_key)
        sz = int(head.get("ContentLength", 0))
        return sz if sz >= min_bytes else None
    except Exception:
        return None


def compute_sha256(path: Path, chunk_size: int = 4 * 1024 * 1024) -> str:
    h = hashlib.sha256()
    with path.open("rb") as f:
        while True:
            chunk = f.read(chunk_size)
            if not chunk:
                break
            h.update(chunk)
    return h.hexdigest()


def upload_verify_and_cleanup(local_path: Path, bucket: str, remote_key: str):
    from boto3.s3.transfer import TransferConfig

    local_size = local_path.stat().st_size
    if local_size < MIN_PMTILES_BYTES:
        raise RuntimeError(
            f"Refusing to upload unexpectedly small z17 file: {local_path} ({local_size} B < {MIN_PMTILES_BYTES} B)"
        )
    pmtiles_bin = shutil.which("pmtiles")
    if not pmtiles_bin:
        raise RuntimeError("`pmtiles` CLI is required on PATH.")
    subprocess.run([pmtiles_bin, "verify", str(local_path)], check=True)

    sha_hex = compute_sha256(local_path)
    s3 = get_r2_s3_client()
    cfg = TransferConfig(multipart_threshold=32 * 1024 * 1024, multipart_chunksize=32 * 1024 * 1024, max_concurrency=8)
    t0 = time.time()
    print(f"[UPLOAD] {remote_key} ({local_size:,} bytes, sha256={sha_hex[:12]}...) -> r2://{bucket}/{remote_key}", flush=True)
    s3.upload_file(str(local_path), bucket, remote_key, ExtraArgs={"Metadata": {"sha256": sha_hex}}, Config=cfg)
    head = s3.head_object(Bucket=bucket, Key=remote_key)
    remote_len = int(head["ContentLength"])
    if remote_len != local_size:
        raise RuntimeError(f"Remote Content-Length mismatch: {remote_len} != {local_size}")
    mb_s = (local_size / (1024.0 * 1024.0)) / max(0.1, time.time() - t0)
    print(f"[VERIFIED] HEAD={remote_len:,} ({mb_s:.1f} MB/s) for {remote_key}", flush=True)
    os.remove(local_path)


def load_state_regions(state_code: str, load_geometry: bool = True) -> tuple[str, list[dict]]:
    geo_path = REGIONS_DIR / f"{state_code}_regions_buffered.geojson"
    if geo_path.exists():
        shape_fn = None
        if load_geometry:
            from shapely.geometry import shape as shape_fn

        fc = json.loads(geo_path.read_text(encoding="utf-8"))
        by_id: dict[str, tuple[int, dict]] = {}
        for feat in fc.get("features", []):
            props = feat.get("properties") or {}
            rid = str(
                props.get("regionId")
                or props.get("id")
                or props.get("region_id")
                or ""
            ).strip().lower()
            if not rid:
                num = props.get("regionNum") or props.get("region_num") or props.get("REGION")
                if num is None:
                    raise ValueError(f"Feature in {geo_path.name} missing regionId/regionNum: {props}")
                rid = f"r{num}"
            kind = str(props.get("kind") or "").strip().lower()
            # Prefer buffered_2mi polygons over exact polygons when both exist in the same GeoJSON (e.g. Idaho).
            priority = 2 if "buffered" in kind else (1 if kind == "" else 0)
            title = str(props.get("regionName") or props.get("title") or props.get("name") or rid.upper())
            if load_geometry and shape_fn is not None:
                geom = shape_fn(feat["geometry"])
                minx, miny, maxx, maxy = geom.bounds
                bbox = [minx, miny, maxx, maxy]
            else:
                geom = None
                bbox = props.get("bbox") or [0.0, 0.0, 0.0, 0.0]
            entry = {"id": rid, "title": title, "bbox": bbox, "geom": geom}
            prev = by_id.get(rid)
            if prev is None or priority >= prev[0]:
                by_id[rid] = (priority, entry)

        def region_sort_key(r: dict):
            s = r["id"]
            if s.startswith("r") and s[1:].isdigit():
                return (0, int(s[1:]), s)
            return (1, 0, s)

        out = [pair[1] for pair in by_id.values()]
        out.sort(key=region_sort_key)
        names = {"id": "Idaho", "wy": "Wyoming", "co": "Colorado", "nm": "New Mexico", "ut": "Utah"}
        return names.get(state_code, state_code.upper()), out

    reg = json.loads(REGISTRY_PATH.read_text(encoding="utf-8"))
    if state_code not in reg:
        raise ValueError(f"Unsupported state code: {state_code}")
    cfg = reg[state_code]
    out = [{"id": r["id"], "title": r["title"], "bbox": r["bbox"], "geom": None} for r in cfg["regions"]]
    return cfg["name"], out


def enumerate_z17_tiles(region: dict) -> list[tuple[int, int, int, int]]:
    z = 17
    bbox = region["bbox"]
    x1, x2 = lon2x(bbox[0], z), lon2x(bbox[2], z)
    y1, y2 = lat2y(bbox[3], z), lat2y(bbox[1], z)
    n = 1 << z
    geom = region.get("geom")

    if geom is None:
        kept = []
        for y in range(y1, y2 + 1):
            tms_y = (n - 1) - y
            for x in range(x1, x2 + 1):
                kept.append((z, x, y, tms_y))
        return kept

    from shapely.geometry import box
    from shapely.prepared import prep

    pg = prep(geom)
    kept = []
    # Coarse super-tile (8x8 z17 tiles = 1 z14 tile) polygon pruning makes enumeration instant.
    sx1, sx2 = x1 >> 3, x2 >> 3
    sy1, sy2 = y1 >> 3, y2 >> 3
    for sy in range(sy1, sy2 + 1):
        for sx in range(sx1, sx2 + 1):
            sw, ss, se, sn = tile_bbox_ll(14, sx, sy)
            sbox = box(sw, ss, se, sn)
            if not pg.intersects(sbox):
                continue
            full_inside = pg.contains(sbox)
            bx0, by0 = sx << 3, sy << 3
            for dy in range(8):
                y = by0 + dy
                if y < y1 or y > y2:
                    continue
                tms_y = (n - 1) - y
                for dx in range(8):
                    x = bx0 + dx
                    if x < x1 or x > x2:
                        continue
                    if full_inside:
                        kept.append((z, x, y, tms_y))
                    else:
                        tw, ts, te, tn = tile_bbox_ll(z, x, y)
                        if pg.intersects(box(tw, ts, te, tn)):
                            kept.append((z, x, y, tms_y))
    return kept


def partition_jobs(jobs, max_tiles_per_part: int):
    if max_tiles_per_part <= 0 or len(jobs) <= max_tiles_per_part:
        return [jobs]
    sorted_jobs = sorted(jobs, key=lambda t: (t[2], t[1]))
    num_parts = math.ceil(len(sorted_jobs) / max_tiles_per_part)
    part_size = math.ceil(len(sorted_jobs) / num_parts)
    return [sorted_jobs[i:i + part_size] for i in range(0, len(sorted_jobs), part_size)]


def compute_jobs_bbox(jobs, fallback_bbox):
    if not jobs:
        return fallback_bbox
    min_w, min_s, max_e, max_n = 180.0, 90.0, -180.0, -90.0
    for z, x, y, _ in jobs:
        w, s, e, n = tile_bbox_ll(z, x, y)
        if w < min_w:
            min_w = w
        if s < min_s:
            min_s = s
        if e > max_e:
            max_e = e
        if n > max_n:
            max_n = n
    return [round(min_w, 6), round(min_s, 6), round(max_e, 6), round(max_n, 6)]


def _parse_retry_after(header_val: str | None, max_wait: float = 120.0) -> float | None:
    """Parse HTTP Retry-After header (delta-seconds or HTTP-date) into bounded seconds."""
    if not header_val:
        return None
    raw = str(header_val).strip()
    if not raw:
        return None
    try:
        sec = float(raw)
        if math.isfinite(sec) and sec >= 0.0:
            return min(sec, max_wait)
        return None
    except ValueError:
        pass
    try:
        dt = email.utils.parsedate_to_datetime(raw)
        if dt.tzinfo is None:
            dt = dt.replace(tzinfo=datetime.timezone.utc)
        delta = (dt - datetime.datetime.now(datetime.timezone.utc)).total_seconds()
        return min(max(0.0, delta), max_wait)
    except Exception:
        return None


class SasTokenManager:
    """Thread-safe Planetary Computer NAIP SAS token fetcher with automatic refresh and force-refresh cooldown."""

    def __init__(self, refresh_sec: int = 1800, force_cooldown_sec: float = 15.0):
        self._lock = threading.Lock()
        self._token = ""
        self._fetched_at: float | None = None
        self._refresh_sec = refresh_sec
        self._force_cooldown_sec = force_cooldown_sec

    def get_token(self, force: bool = False, failed_token: str | None = None) -> str:
        import requests

        with self._lock:
            now = time.monotonic()
            if self._token and self._fetched_at is not None:
                age = now - self._fetched_at
                if not force and age < self._refresh_sec:
                    return self._token
                if force:
                    if failed_token and self._token != failed_token:
                        return self._token
                    if age < self._force_cooldown_sec:
                        return self._token
            for attempt in range(5):
                delay = min(60.0, 1.5 * (2 ** attempt))
                try:
                    r = requests.get(MPC_SAS_TOKEN_URL, timeout=20)
                    if r.status_code == 200:
                        tok = r.json()["token"]
                        self._token = tok
                        self._fetched_at = time.monotonic()
                        return tok
                    if r.status_code == 429:
                        ra = _parse_retry_after(r.headers.get("Retry-After"))
                        if ra is not None:
                            delay = ra
                except Exception:
                    pass
                if attempt + 1 < 5:
                    time.sleep(delay)
            raise RuntimeError("Failed to obtain Planetary Computer NAIP SAS token.")


def query_newest_naip_cogs(
    bbox_ll: list[float],
    *,
    max_pages: int = 200,
    max_attempts: int = 6,
    base_backoff: float = 2.0,
) -> list[dict]:
    """
    Query Planetary Computer STAC for all USDA NAIP COGs overlapping bbox_ll,
    deduplicating per USGS DOQQ quad to keep only the newest acquisition year (2023-2025).
    """
    import requests

    pad = 0.02
    search_bbox = [bbox_ll[0] - pad, bbox_ll[1] - pad, bbox_ll[2] + pad, bbox_ll[3] + pad]

    end_utc = (datetime.datetime.now(datetime.timezone.utc) + datetime.timedelta(days=365)).strftime(
        "%Y-%m-%dT%H:%M:%SZ"
    )
    body = {
        "collections": ["naip"],
        "bbox": search_bbox,
        "datetime": f"2018-01-01T00:00:00Z/{end_utc}",
        "limit": 1000,
    }

    best_by_quad: dict[str, dict] = {}
    url = MPC_STAC_SEARCH_URL
    method = "POST"
    pages = 0

    with requests.Session() as session:
        session.headers.update({"User-Agent": "OutlandMaps-Z17Builder/2.0"})

        while url:
            if pages >= max_pages:
                raise RuntimeError(
                    f"Planetary Computer STAC search exceeded page cap ({max_pages} pages) with remaining 'next' link; "
                    f"refusing to silently truncate NAIP items."
                )
            pages += 1
            resp = None
            for attempt in range(max_attempts):
                delay = min(60.0, base_backoff * (2 ** attempt))
                try:
                    if method == "POST":
                        resp = session.post(url, json=body, timeout=40)
                    else:
                        resp = session.get(url, timeout=40)
                    if resp.status_code == 200:
                        break
                    if resp.status_code == 429 or 500 <= resp.status_code < 600:
                        if resp.status_code in (429, 503):
                            ra = _parse_retry_after((resp.headers or {}).get("Retry-After"))
                            if ra is not None:
                                delay = ra
                    else:
                        # Non-retryable 4xx client error.
                        break
                except Exception:
                    resp = None
                if attempt + 1 < max_attempts:
                    time.sleep(delay)

            if resp is None or resp.status_code != 200:
                status_detail = f"HTTP {resp.status_code}" if resp is not None else "network error"
                raise RuntimeError(f"Planetary Computer STAC search failed (page {pages}, {status_detail})")

            data = resp.json()
            for feat in data.get("features") or []:
                href = (feat.get("assets") or {}).get("image", {}).get("href")
                fbb = feat.get("bbox")
                if not href or not fbb or len(fbb) != 4:
                    continue
                fid = str(feat.get("id") or "")
                props = feat.get("properties") or {}
                try:
                    year = int(str(props.get("naip:year") or "0").strip())
                except Exception:
                    year = 0
                dt = str(props.get("datetime") or "")
                gsd = float(props.get("gsd") or 1.0)
                m = QUAD_KEY_RE.search(fid)
                if m:
                    qkey = m.group(1).lower()
                else:
                    qkey = f"{round((fbb[0]+fbb[2])/2, 3)}_{round((fbb[1]+fbb[3])/2, 3)}"
                cand = {
                    "id": fid,
                    "quad": qkey,
                    "href": href,
                    "bbox": [float(fbb[0]), float(fbb[1]), float(fbb[2]), float(fbb[3])],
                    "year": year,
                    "dt": dt,
                    "gsd": gsd,
                }
                prev = best_by_quad.get(qkey)
                # Prefer newest NAIP year, then higher resolution (lower gsd), then latest datetime.
                if prev is None or (cand["year"], -cand["gsd"], cand["dt"]) > (prev["year"], -prev["gsd"], prev["dt"]):
                    best_by_quad[qkey] = cand

            next_link = None
            for lk in data.get("links") or []:
                if lk.get("rel") == "next":
                    next_link = lk
                    break
            if not next_link:
                break
            url = next_link.get("href")
            if not url:
                break
            if next_link.get("method", "GET").upper() == "POST":
                method = "POST"
                next_body = next_link.get("body")
                if isinstance(next_body, dict):
                    if next_link.get("merge"):
                        body = {**body, **next_body}
                    else:
                        body = next_body
            else:
                method = "GET"

    cogs = list(best_by_quad.values())
    cogs.sort(key=lambda c: (-c["year"], c["gsd"], c["id"]))
    return cogs


class ThreadLocalCogCache:
    """Per-worker LRU cache of open rasterio datasets + WarpedVRTs (EPSG:3857) for fast Azure COG reads."""

    def __init__(self, sas_mgr: SasTokenManager, max_open: int = 8):
        self._sas_mgr = sas_mgr
        self._max_open = max_open
        self._local = threading.local()
        self._all_lock = threading.Lock()
        self._all_caches: list[OrderedDict] = []

    def _cache(self) -> OrderedDict:
        c = getattr(self._local, "cache", None)
        if c is None:
            c = OrderedDict()
            self._local.cache = c
            with self._all_lock:
                self._all_caches.append(c)
        return c

    def get_vrt(self, href: str, force_reopen: bool = False):
        import rasterio
        from rasterio.enums import Resampling
        from rasterio.vrt import WarpedVRT

        prev_token: str | None = None
        cache = self._cache()
        if not force_reopen and href in cache:
            entry = cache.pop(href)
            # Reopen if SAS token is older than 25 minutes.
            if (time.time() - entry["opened_at"]) < 1500:
                cache[href] = entry
                return entry["vrt"]
            prev_token = entry.get("token")
            self._close_entry(entry)
        elif href in cache:
            old_entry = cache.pop(href)
            prev_token = old_entry.get("token")
            self._close_entry(old_entry)

        while len(cache) >= self._max_open:
            _, old = cache.popitem(last=False)
            self._close_entry(old)

        tok = self._sas_mgr.get_token(force=force_reopen, failed_token=prev_token)
        signed_url = f"{href}?{tok}"
        src = rasterio.open(signed_url)
        try:
            vrt = WarpedVRT(
                src,
                crs="EPSG:3857",
                resampling=Resampling.bilinear,
                src_nodata=0,
                nodata=0,
            )
        except Exception:
            try:
                src.close()
            except Exception:
                pass
            raise
        entry = {"src": src, "vrt": vrt, "opened_at": time.time(), "token": tok}
        cache[href] = entry
        return vrt

    def close_all(self):
        with self._all_lock:
            for cache in self._all_caches:
                for entry in list(cache.values()):
                    self._close_entry(entry)
                cache.clear()
            self._all_caches.clear()

    @staticmethod
    def _close_entry(entry: dict):
        try:
            entry["vrt"].close()
        except Exception:
            pass
        try:
            entry["src"].close()
        except Exception:
            pass


def build_z17_part(state_code, state_name, bucket, region, jobs, out_name, quality, threads, check_r2):
    import numpy as np
    import rasterio
    from PIL import Image
    from rasterio.windows import Window, from_bounds

    if check_r2 and remote_object_exists(get_r2_s3_client(), bucket, out_name) is not None:
        print(f"[SKIP-R2] {out_name} already live in R2", flush=True)
        return

    pmtiles_bin = shutil.which("pmtiles")
    if not pmtiles_bin:
        raise RuntimeError("`pmtiles` CLI is required on PATH.")

    part_bbox = compute_jobs_bbox(jobs, region["bbox"])
    t_stac = time.time()
    cogs = query_newest_naip_cogs(part_bbox)
    years = sorted({c["year"] for c in cogs})
    print(f"[STAC] {out_name}: found {len(cogs):,} newest NAIP COGs (years={years}) in {time.time()-t_stac:.1f}s", flush=True)
    if not cogs:
        raise RuntimeError(f"No NAIP COGs found in Planetary Computer STAC for {out_name} ({part_bbox})")

    # Build a simple spatial grid index (0.125 deg cells) for O(1) super-tile -> COG lookup.
    grid: dict[tuple[int, int], list[dict]] = {}
    cell = 0.125
    for cog in cogs:
        w, s, e, n = cog["bbox"]
        gx1, gx2 = int(math.floor(w / cell)), int(math.floor(e / cell))
        gy1, gy2 = int(math.floor(s / cell)), int(math.floor(n / cell))
        for gx in range(gx1, gx2 + 1):
            for gy in range(gy1, gy2 + 1):
                grid.setdefault((gx, gy), []).append(cog)

    def overlapping_cogs(w: float, s: float, e: float, n: float) -> list[dict]:
        gx1, gx2 = int(math.floor(w / cell)), int(math.floor(e / cell))
        gy1, gy2 = int(math.floor(s / cell)), int(math.floor(n / cell))
        seen = set()
        hits = []
        for gx in range(gx1, gx2 + 1):
            for gy in range(gy1, gy2 + 1):
                for c in grid.get((gx, gy), ()):
                    cid = c["id"]
                    if cid not in seen and bbox_intersects([w, s, e, n], c["bbox"]):
                        seen.add(cid)
                        hits.append(c)
        hits.sort(key=lambda c: (-c["year"], c["gsd"], c["id"]))
        return hits

    groups = {}
    for item in jobs:
        z, x, y, tms_y = item
        groups.setdefault((x >> 3, y >> 3), []).append(item)

    # Sort super-tiles spatially (by primary COG quad, then py, px) to maximize COG LRU & VSI cache hits!
    super_entries = []
    for (px, py), sub_items in groups.items():
        sw, ss, se, sn = tile_bbox_ll(14, px, py)
        hits = overlapping_cogs(sw, ss, se, sn)
        if not hits:
            continue
        super_entries.append((hits[0]["id"], py, px, hits, sub_items))
    super_entries.sort(key=lambda item: (item[0], item[1], item[2]))

    print(
        f"=== Building {out_name} ({len(jobs):,} z17 tiles across {len(super_entries):,} NAIP super-tiles) ===",
        flush=True,
    )

    sas_mgr = SasTokenManager()
    sas_mgr.get_token()
    cog_cache = ThreadLocalCogCache(sas_mgr, max_open=8)
    span14 = (2.0 * HALF_WM) / (1 << 14)

    gdal_env = {
        "GDAL_DISABLE_READDIR_ON_OPEN": "EMPTY_DIR",
        "GDAL_HTTP_MERGE_CONSECUTIVE_RANGES": "YES",
        "GDAL_HTTP_MULTIPLEX": "YES",
        "GDAL_HTTP_MAX_RETRY": "4",
        "GDAL_HTTP_RETRY_DELAY": "1",
        "VSI_CACHE": True,
        "VSI_CACHE_SIZE": 67108864,
        "GDAL_CACHEMAX": 256 * 1024 * 1024,
    }
    for k, v in gdal_env.items():
        os.environ[k] = "TRUE" if v is True else ("FALSE" if v is False else str(v))

    err_lock = threading.Lock()
    err_logged = [0]

    with tempfile.TemporaryDirectory(prefix=f"z17_{state_code}_{region['id']}_") as td:
        td_path = Path(td)
        mbtiles = td_path / f"{out_name}.mbtiles"
        pmtiles_file = td_path / out_name

        conn = sqlite3.connect(str(mbtiles))
        try:
            cur = conn.cursor()
            cur.execute("PRAGMA journal_mode=OFF;")
            cur.execute("PRAGMA synchronous=OFF;")
            cur.execute("CREATE TABLE metadata (name TEXT, value TEXT);")
            cur.execute("""
                CREATE TABLE tiles (
                    zoom_level INTEGER, tile_column INTEGER, tile_row INTEGER, tile_data BLOB,
                    PRIMARY KEY (zoom_level, tile_column, tile_row)
                );
            """)
            meta = {
                "name": f"{state_name} {region['title']} Ultra-HD NAIP (z17)",
                "format": "webp",
                "type": "baselayer",
                "bounds": f"{part_bbox[0]},{part_bbox[1]},{part_bbox[2]},{part_bbox[3]}",
                "minzoom": "17",
                "maxzoom": "17",
                "attribution": "USDA NAIP (Public Domain) via Planetary Computer",
            }
            cur.executemany("INSERT INTO metadata(name, value) VALUES (?, ?)", meta.items())
            conn.commit()

            def render_super(entry):
                _, py, px, hits, sub_items = entry
                xmin = -HALF_WM + px * span14
                xmax = xmin + span14
                ymax = HALF_WM - py * span14
                ymin = ymax - span14

                canvas = np.zeros((2048, 2048, 3), dtype=np.uint8)
                filled = np.zeros((2048, 2048), dtype=bool)
                had_transient_err = False

                for cog in hits[:4]:
                    if filled.all():
                        break
                    href = cog["href"]
                    arr = None
                    last_exc = None
                    for attempt in range(3):
                        try:
                            vrt = cog_cache.get_vrt(href, force_reopen=(attempt > 0))
                            win = from_bounds(xmin, ymin, xmax, ymax, transform=vrt.transform)
                            full_win = Window(0, 0, vrt.width, vrt.height)
                            try:
                                inter = win.intersection(full_win)
                            except Exception:
                                arr = None
                                last_exc = None
                                break
                            if inter.width < 1.0 or inter.height < 1.0:
                                arr = None
                                last_exc = None
                                break
                            cx0 = max(0, min(2048, int(round((inter.col_off - win.col_off) * 2048.0 / win.width))))
                            cx1 = max(0, min(2048, int(round((inter.col_off + inter.width - win.col_off) * 2048.0 / win.width))))
                            cy0 = max(0, min(2048, int(round((inter.row_off - win.row_off) * 2048.0 / win.height))))
                            cy1 = max(0, min(2048, int(round((inter.row_off + inter.height - win.row_off) * 2048.0 / win.height))))
                            if cx1 <= cx0 or cy1 <= cy0:
                                arr = None
                                last_exc = None
                                break
                            sub = vrt.read(
                                indexes=[1, 2, 3],
                                window=inter,
                                out_shape=(3, cy1 - cy0, cx1 - cx0),
                            )
                            arr = np.zeros((3, 2048, 2048), dtype=np.uint8)
                            arr[:, cy0:cy1, cx0:cx1] = sub
                            last_exc = None
                            break
                        except Exception as exc:
                            last_exc = exc
                            with err_lock:
                                if err_logged[0] < 12:
                                    err_logged[0] += 1
                                    safe_err = re.sub(r"([?&](?:sig|se|sp|st|skt|ske|sks|skv)=)[^&\s'\"]+", r"\1REDACTED", str(exc))
                                    print(f"  [COG-ERR #{err_logged[0]}] attempt={attempt+1} {cog['id']}: {type(exc).__name__}: {safe_err}", flush=True)
                            low_msg = str(exc).lower()
                            if "404" in low_msg or "does not exist" in low_msg or "not found" in low_msg:
                                break
                            time.sleep(1.0 * (attempt + 1))
                    if last_exc is not None:
                        low_msg = str(last_exc).lower()
                        if not ("404" in low_msg or "does not exist" in low_msg or "not found" in low_msg):
                            had_transient_err = True
                    if arr is None or arr.shape != (3, 2048, 2048):
                        continue
                    rgb = np.transpose(arr, (1, 2, 0))
                    valid = (rgb[:, :, 0] | rgb[:, :, 1] | rgb[:, :, 2]) > 0
                    write_mask = valid & (~filled)
                    if write_mask.any():
                        canvas[write_mask] = rgb[write_mask]
                        filled |= write_mask

                if not filled.any():
                    n_sub = len(sub_items)
                    return ([], n_sub, 0) if had_transient_err else ([], 0, n_sub)

                rows = []
                for z, x, y, tms_y in sub_items:
                    dx, dy = x - (px << 3), y - (py << 3)
                    y0, x0 = dy * 256, dx * 256
                    tile_mask = filled[y0:y0 + 256, x0:x0 + 256]
                    if not tile_mask.any():
                        continue
                    im = Image.fromarray(canvas[y0:y0 + 256, x0:x0 + 256], mode="RGB")
                    buf = io.BytesIO()
                    im.save(buf, format="WEBP", quality=quality, method=1)
                    rows.append((z, x, tms_y, buf.getvalue()))
                missing = len(sub_items) - len(rows)
                err_tiles = missing if (missing > 0 and had_transient_err) else 0
                nodata_tiles = missing if (missing > 0 and not had_transient_err) else 0
                return (rows, err_tiles, nodata_tiles)

            attempted_cog_tiles = sum(len(e[4]) for e in super_entries)
            written = 0
            http_errors = 0
            no_data_404 = len(jobs) - attempted_cog_tiles
            done_tiles = 0
            t0 = time.time()
            workers = max(1, min(threads, 8))

            with rasterio.Env(**gdal_env):
                try:
                    with concurrent.futures.ThreadPoolExecutor(max_workers=workers) as ex:
                        for i in range(0, len(super_entries), 32):
                            slice_sup = super_entries[i:i + 32]
                            futs = [ex.submit(render_super, e) for e in slice_sup]
                            batch = []
                            for fut in concurrent.futures.as_completed(futs):
                                rows, err_cnt, nd_cnt = fut.result()
                                http_errors += err_cnt
                                no_data_404 += nd_cnt
                                if rows:
                                    batch.extend(rows)
                            if batch:
                                cur.executemany("INSERT OR REPLACE INTO tiles VALUES (?,?,?,?)", batch)
                                conn.commit()
                                written += len(batch)
                            done_tiles += sum(len(e[4]) for e in slice_sup)
                            if done_tiles >= 1500 and written == 0 and http_errors > 0:
                                raise RuntimeError(f"Fail-fast: 0/{done_tiles} tiles written ({http_errors} transient errors) for {out_name} — check [COG-ERR] logs above")
                            if (i // 32) % 3 == 0 or (i + 32) >= len(super_entries):
                                rate = done_tiles / max(1.0, time.time() - t0)
                                print(
                                    f"  [{out_name}] {done_tiles:,}/{attempted_cog_tiles:,} "
                                    f"({100.0 * done_tiles / max(1, attempted_cog_tiles):.1f}%) | "
                                    f"{written:,} ok | {http_errors:,} err | {no_data_404:,} nodata | {rate:.1f} t/s",
                                    flush=True,
                                )
                finally:
                    cog_cache.close_all()
        finally:
            conn.close()
        max_allowed_errors = max(25, int(attempted_cog_tiles * 0.05))
        if written == 0 or http_errors > max_allowed_errors:
            raise RuntimeError(
                f"Aborting {out_name}: written={written:,}/{attempted_cog_tiles:,} attempted COG tiles "
                f"(total bbox jobs={len(jobs):,}), http_errors={http_errors:,} (limit={max_allowed_errors:,}), "
                f"no_data_404={no_data_404:,}"
            )
        subprocess.run([pmtiles_bin, "convert", str(mbtiles), str(pmtiles_file)], check=True)
        os.remove(mbtiles)
        upload_verify_and_cleanup(pmtiles_file, bucket, out_name)


def main(argv: list[str] | None = None):
    ap = argparse.ArgumentParser()
    ap.add_argument("--state", required=True)
    ap.add_argument("--regions", default="all")
    ap.add_argument("--list-regions", action="store_true")
    ap.add_argument("--quality", type=int, default=74)
    ap.add_argument("--threads", type=int, default=4)
    ap.add_argument("--max-tiles-per-part", type=int, default=160000)
    ap.add_argument("--part-index", type=int, default=None, help="Build only this 0-based part index within the region")
    ap.add_argument("--check-r2", action="store_true")
    args = ap.parse_args(argv)

    if args.part_index is not None and args.part_index < 0:
        print(f"ERROR: --part-index must be >= 0 (got {args.part_index})", file=sys.stderr, flush=True)
        sys.exit(2)

    st = args.state.strip().lower()
    state_name, regions = load_state_regions(st, load_geometry=not args.list_regions)
    if args.list_regions:
        print(json.dumps([r["id"] for r in regions]))
        return

    bucket = f"outland-{st}-packs"
    reg_map = {r["id"]: r for r in regions}
    wanted = (
        [r["id"] for r in regions]
        if args.regions.strip().lower() == "all"
        else [x.strip().lower() for x in args.regions.split(",") if x.strip()]
    )

    for rid in wanted:
        if rid not in reg_map:
            print(f"ERROR: unknown region '{rid}' for state '{st}'", file=sys.stderr, flush=True)
            sys.exit(2)
        reg = reg_map[rid]
        jobs = enumerate_z17_tiles(reg)
        parts = partition_jobs(jobs, args.max_tiles_per_part)
        print(f"State={st} Region={rid} -> {len(jobs):,} z17 tiles across {len(parts)} part(s)", flush=True)
        if args.part_index is not None and not (0 <= args.part_index < len(parts)):
            print(
                f"ERROR: --part-index {args.part_index} is out of range for {st}/{rid} "
                f"(valid range: 0..{len(parts) - 1}, total_parts={len(parts)})",
                file=sys.stderr,
                flush=True,
            )
            sys.exit(2)
        for idx, pjobs in enumerate(parts):
            if args.part_index is not None and idx != args.part_index:
                continue
            name = f"{st}_sat_{rid}_z17.pmtiles" if len(parts) == 1 else f"{st}_sat_{rid}_z17-part{idx:04d}.pmtiles"
            build_z17_part(st, state_name, bucket, reg, pjobs, name, args.quality, args.threads, args.check_r2)


if __name__ == "__main__":
    main()
