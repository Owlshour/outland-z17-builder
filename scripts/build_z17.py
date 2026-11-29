#!/usr/bin/env python3
"""
Unified Resume-Safe Ultra-HD (z17) USDA NAIP PMTiles Builder for Outland Maps LLC.

Supports all 14 states (id, wy, co, nm, ut, wi, az, nv, sd, ia, in, oh, fl, va):
- Uses exact buffered regional polygons (regions/{st}_regions_buffered.geojson) when present
  for id, wy, co, nm, ut so zero out-of-state tiles are fetched.
- Uses regions/registry.json bounding boxes for wi, az, nv, sd, ia, in, oh, fl, va.
- Fetches 2048x2048 super-tiles (64 z17 tiles per HTTP call) from public-domain USGSNAIPPlus,
  re-encodes to crisp WebP, converts & verifies with go-pmtiles, and uploads straight to
  private Cloudflare R2 buckets with idempotent --check-r2 resume.
"""
import argparse
import concurrent.futures
import io
import json
import math
import os
import shutil
import sqlite3
import subprocess
import tempfile
import time
from pathlib import Path

USGS_NAIP_PLUS_EXPORT_URL = "https://imagery.nationalmap.gov/arcgis/rest/services/USGSNAIPPlus/ImageServer/exportImage"
REPO_ROOT = Path(__file__).resolve().parents[1]
REGIONS_DIR = REPO_ROOT / "regions"
REGISTRY_PATH = REGIONS_DIR / "registry.json"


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


def remote_object_exists(s3, bucket: str, remote_key: str, min_bytes: int = 1_000_000) -> int | None:
    try:
        head = s3.head_object(Bucket=bucket, Key=remote_key)
        sz = int(head.get("ContentLength", 0))
        return sz if sz >= min_bytes else None
    except Exception:
        return None


def upload_verify_and_cleanup(local_path: Path, bucket: str, remote_key: str):
    from boto3.s3.transfer import TransferConfig

    local_size = local_path.stat().st_size
    assert local_size > 100_000, f"Refusing to upload unexpectedly small z17 file: {local_path} ({local_size} B)"
    pmtiles_bin = shutil.which("pmtiles")
    if not pmtiles_bin:
        raise RuntimeError("`pmtiles` CLI is required on PATH.")
    subprocess.run([pmtiles_bin, "verify", str(local_path)], check=True)

    s3 = get_r2_s3_client()
    cfg = TransferConfig(multipart_threshold=32 * 1024 * 1024, multipart_chunksize=32 * 1024 * 1024, max_concurrency=8)
    t0 = time.time()
    print(f"[UPLOAD] {remote_key} ({local_size:,} bytes) -> r2://{bucket}/{remote_key}", flush=True)
    s3.upload_file(str(local_path), bucket, remote_key, Config=cfg)
    head = s3.head_object(Bucket=bucket, Key=remote_key)
    remote_len = int(head["ContentLength"])
    assert remote_len == local_size, f"Remote Content-Length mismatch: {remote_len} != {local_size}"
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
    # Coarse super-tile (8x8 z17 tiles = 1 z14 tile) polygon pruning makes enumeration instant!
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
        if w < min_w: min_w = w
        if s < min_s: min_s = s
        if e > max_e: max_e = e
        if n > max_n: max_n = n
    return [round(min_w, 6), round(min_s, 6), round(max_e, 6), round(max_n, 6)]


def build_z17_part(state_code, state_name, bucket, region, jobs, out_name, quality, threads, check_r2):
    import requests
    from PIL import Image

    if check_r2 and remote_object_exists(get_r2_s3_client(), bucket, out_name) is not None:
        print(f"[SKIP-R2] {out_name} already live in R2", flush=True)
        return

    pmtiles_bin = shutil.which("pmtiles")
    if not pmtiles_bin:
        raise RuntimeError("`pmtiles` CLI is required on PATH.")

    part_bbox = compute_jobs_bbox(jobs, region["bbox"])
    with tempfile.TemporaryDirectory(prefix=f"z17_{state_code}_{region['id']}_") as td:
        td_path = Path(td)
        mbtiles = td_path / f"{out_name}.mbtiles"
        pmtiles_file = td_path / out_name

        conn = sqlite3.connect(str(mbtiles))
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
            "format": "webp", "type": "baselayer",
            "bounds": f"{part_bbox[0]},{part_bbox[1]},{part_bbox[2]},{part_bbox[3]}",
            "minzoom": "17", "maxzoom": "17",
            "attribution": "USDA NAIP / USGS National Map",
        }
        cur.executemany("INSERT INTO metadata(name, value) VALUES (?, ?)", meta.items())
        conn.commit()

        groups = {}
        for item in jobs:
            z, x, y, tms_y = item
            groups.setdefault((x >> 3, y >> 3), []).append(item)
        super_keys = list(groups.items())
        print(f"=== Building {out_name} ({len(jobs):,} z17 tiles in {len(super_keys):,} super-tiles) ===", flush=True)

        session = requests.Session()
        session.headers.update({"User-Agent": "OutlandMaps-Z17Builder/1.0"})
        naip_workers = max(1, min(threads, 6))
        adapter = requests.adapters.HTTPAdapter(pool_connections=naip_workers * 2, pool_maxsize=naip_workers * 2)
        session.mount("https://", adapter)

        half_wm = 20037508.342789244
        span14 = (2.0 * half_wm) / (1 << 14)

        def fetch_super(pair):
            (px, py), sub_items = pair
            xmin = -half_wm + px * span14
            xmax = xmin + span14
            ymax = half_wm - py * span14
            ymin = ymax - span14
            params = {
                "bbox": f"{xmin:.2f},{ymin:.2f},{xmax:.2f},{ymax:.2f}",
                "bboxSR": "3857", "imageSR": "3857", "size": "2048,2048", "format": "jpg", "f": "image",
            }
            for attempt in range(5):
                try:
                    r = session.get(USGS_NAIP_PLUS_EXPORT_URL, params=params, timeout=50)
                    if r.status_code == 200 and len(r.content) > 1024:
                        im = Image.open(io.BytesIO(r.content)).convert("RGB")
                        rows = []
                        for z, x, y, tms_y in sub_items:
                            dx, dy = x - (px << 3), y - (py << 3)
                            crop = im.crop((dx * 256, dy * 256, (dx + 1) * 256, (dy + 1) * 256))
                            buf = io.BytesIO()
                            crop.save(buf, format="WEBP", quality=quality, method=4)
                            rows.append((z, x, tms_y, buf.getvalue()))
                        return rows
                except Exception:
                    time.sleep(1.5 * (attempt + 1))
            return []

        written = 0
        done_tiles = 0
        t0 = time.time()
        with concurrent.futures.ThreadPoolExecutor(max_workers=naip_workers) as ex:
            for i in range(0, len(super_keys), 24):
                slice_sup = super_keys[i:i + 24]
                futs = [ex.submit(fetch_super, p) for p in slice_sup]
                batch = []
                for fut in concurrent.futures.as_completed(futs):
                    res = fut.result()
                    if res:
                        batch.extend(res)
                if batch:
                    cur.executemany("INSERT OR REPLACE INTO tiles VALUES (?,?,?,?)", batch)
                    conn.commit()
                    written += len(batch)
                done_tiles += sum(len(sub) for _, sub in slice_sup)
                if (i // 24) % 8 == 0 or done_tiles >= len(jobs):
                    rate = done_tiles / max(1.0, time.time() - t0)
                    print(f"  [{out_name}] {done_tiles:,}/{len(jobs):,} ({100.0*done_tiles/max(1,len(jobs)):.1f}%) | {written:,} ok | {rate:.1f} t/s", flush=True)

        conn.close()
        if written < int(len(jobs) * 0.50):
            raise RuntimeError(f"Too few tiles fetched for {out_name}: {written}/{len(jobs)} — aborting upload to avoid partial file")
        subprocess.run([pmtiles_bin, "convert", str(mbtiles), str(pmtiles_file)], check=True)
        os.remove(mbtiles)
        upload_verify_and_cleanup(pmtiles_file, bucket, out_name)


def main():
    ap = argparse.ArgumentParser()
    ap.add_argument("--state", required=True)
    ap.add_argument("--regions", default="all")
    ap.add_argument("--list-regions", action="store_true")
    ap.add_argument("--quality", type=int, default=74)
    ap.add_argument("--threads", type=int, default=6)
    ap.add_argument("--max-tiles-per-part", type=int, default=160000)
    ap.add_argument("--check-r2", action="store_true")
    args = ap.parse_args()

    st = args.state.strip().lower()
    state_name, regions = load_state_regions(st, load_geometry=not args.list_regions)
    if args.list_regions:
        print(json.dumps([r["id"] for r in regions]))
        return

    bucket = f"outland-{st}-packs"
    reg_map = {r["id"]: r for r in regions}
    wanted = [r["id"] for r in regions] if args.regions.strip().lower() == "all" else [x.strip().lower() for x in args.regions.split(",") if x.strip()]

    for rid in wanted:
        reg = reg_map[rid]
        jobs = enumerate_z17_tiles(reg)
        parts = partition_jobs(jobs, args.max_tiles_per_part)
        print(f"State={st} Region={rid} -> {len(jobs):,} z17 tiles across {len(parts)} part(s)", flush=True)
        for idx, pjobs in enumerate(parts):
            name = f"{st}_sat_{rid}_z17.pmtiles" if len(parts) == 1 else f"{st}_sat_{rid}_z17-part{idx:04d}.pmtiles"
            build_z17_part(st, state_name, bucket, reg, pjobs, name, args.quality, args.threads, args.check_r2)


if __name__ == "__main__":
    main()
