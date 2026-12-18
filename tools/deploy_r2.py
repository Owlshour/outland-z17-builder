#!/usr/bin/env python3
"""
Multi-state Cloudflare R2 manifest generator and publisher for Outland MT & Outland ID.

Usage:
  python tools/deploy_r2.py --state mt    # Inspects outland-mt-packs -> uploads /manifest.json (default)
  python tools/deploy_r2.py --state id    # Inspects outland-id-packs -> uploads /id/manifest.json

Uses rclone if available on PATH (matching existing Montana workflow) or falls back cleanly
to boto3/S3 using R2_ACCOUNT_ID / R2_ACCESS_KEY_ID / R2_SECRET_ACCESS_KEY (or rclone.conf).
"""
import argparse
import concurrent.futures
import configparser
import copy
import datetime
import hashlib
import json
import math
import os
import re
import shutil
import subprocess
import tempfile
import time
import urllib.error
import urllib.request
from pathlib import Path

WORKER_BASE = os.environ.get("OUTLAND_WORKER_BASE", "https://packs.outlandmaps.com").strip().rstrip("/")
SHA256_RE = re.compile(r"^[0-9a-f]{64}\Z")
PRESERVED_MANIFEST_SECTIONS = ("trailsRec", "prospect", "refreshOffer")

STATE_CONFIGS = {
    "mt": {
        "bucket": "outland-mt-packs",
        "worker_prefix": "",
        "user_agent": "OutlandMT/2.3.1",
        "core_title": "Montana Core Pack",
        "core_subtitle": "Statewide parcels, public lands, GMUs, trails, search & base map",
        "core_files": [
            "mt_basemap.pmtiles",
            "mt_parcels.pmtiles",
            "mt_public_hunt.pmtiles",
            "mt_sat_base_z0_13.pmtiles",
            "mt_search.db",
            "mt_terrain_z0_12.pmtiles",
        ],
        "regions": [
            ("r1", "Region 1 \u2014 Northwest", "Kalispell, Flathead, Glacier, Libby, Thompson Falls", [-116.05, 47.00, -112.90, 49.00]),
            ("r2", "Region 2 \u2014 West-Central", "Missoula, Bitterroot, Blackfoot, Scapegoat, Anaconda", [-115.20, 45.40, -112.20, 47.55]),
            ("r3", "Region 3 \u2014 Southwest", "Bozeman, Helena, Butte, Dillon, Ennis, Gallatin", [-114.60, 44.35, -110.00, 46.85]),
            ("r4", "Region 4 \u2014 North-Central", "Great Falls, Rocky Mtn Front, Choteau, Lewistown", [-113.40, 46.50, -108.00, 49.00]),
            ("r5", "Region 5 \u2014 South-Central", "Billings, Beartooths, Red Lodge, Big Timber, Roundup", [-110.50, 44.95, -107.40, 47.30]),
            ("r6", "Region 6 \u2014 Northeast", "Havre, Glasgow, Fort Peck, Malta, Hi-Line", [-110.30, 47.10, -104.04, 49.00]),
            ("r7", "Region 7 \u2014 Southeast", "Miles City, Glendive, Broadus, Powder River, Custer NF", [-107.80, 44.95, -104.04, 47.80]),
        ],
    },
    "id": {
        "bucket": "outland-id-packs",
        "worker_prefix": "/id",
        "user_agent": "OutlandID/1.0.0",
        "core_title": "Idaho Core Pack",
        "core_subtitle": "Statewide parcels, BLM/USFS/IDL public lands, 99 GMUs, Elk Zones, trails & offline search",
        "core_files": [
            "id_basemap.pmtiles",
            "id_parcels.pmtiles",
            "id_public_hunt.pmtiles",
            "id_sat_base_z0_13.pmtiles",
            "id_search.db",
            "id_terrain_z0_12.pmtiles",
        ],
        "regions": [
            ("r1", "Region 1 \u2014 Panhandle", "Coeur d'Alene, Sandpoint, Bonners Ferry, St. Joe, Priest Lake", [-117.085, 46.881, -115.025, 49.030]),
            ("r2", "Region 2 \u2014 Clearwater", "Lewiston, Moscow, Orofino, Grangeville, Selway-Bitterroot", [-117.104, 45.165, -114.277, 47.160]),
            ("r3", "Region 3 \u2014 Southwest", "Boise, McCall, Cascade, Hells Canyon, Owyhee Mountains", [-117.283, 41.967, -114.556, 45.599]),
            ("r4", "Region 4 \u2014 Magic Valley", "Twin Falls, Sun Valley, Ketchum, Fairfield, South Hills", [-115.853, 41.959, -112.616, 43.952]),
            ("r5", "Region 5 \u2014 Southeast", "Pocatello, Soda Springs, Bear Lake, Caribou-Targhee", [-113.283, 41.968, -111.003, 43.656]),
            ("r6", "Region 6 \u2014 Upper Snake", "Idaho Falls, Rexburg, Driggs, Island Park, Palisades", [-114.458, 43.008, -111.004, 44.784]),
            ("r7", "Region 7 \u2014 Salmon", "Salmon, Challis, Stanley, Lemhi, Frank Church Wilderness", [-115.493, 43.759, -112.958, 45.733]),
        ],
    },
    "wy": {
        "bucket": "outland-wy-packs",
        "worker_prefix": "/wy",
        "user_agent": "OutlandWY/1.0.0",
        "core_title": "Wyoming Core Pack",
        "core_subtitle": "All 23 WY counties parcels, BLM/USFS/OSLI public lands, WGFD Hunt Areas, Walk-In/HMAs & offline search",
        "core_files": [
            "wy_basemap.pmtiles",
            "wy_parcels.pmtiles",
            "wy_public_hunt.pmtiles",
            "wy_sat_base_z0_13.pmtiles",
            "wy_search.db",
            "wy_terrain_z0_12.pmtiles",
        ],
        "regions": [
            ("r1", "Region 1 \u2014 Jackson", "Yellowstone NP, Jackson Hole, Teton, Bridger-Teton, Gros Ventre, Star Valley", [-111.06, 42.45, -109.78, 45.01]),
            ("r2", "Region 2 \u2014 Cody", "Cody, Shoshone NF, Absaroka, Bighorn Basin, Worland, Thermopolis", [-110.20, 43.45, -107.15, 45.03]),
            ("r3", "Region 3 \u2014 Sheridan", "Sheridan, Bighorn Mountains, Buffalo, Gillette, Devils Tower, Black Hills", [-107.60, 43.45, -104.02, 45.03]),
            ("r4", "Region 4 \u2014 Pinedale", "Pinedale, Wind River Range West, Wyoming Range, Hoback, Big Piney", [-110.95, 42.15, -109.05, 43.45]),
            ("r5", "Region 5 \u2014 Lander", "Lander, Dubois, Riverton, Wind River East, Shoshoni, Sweetwater Rocks", [-110.10, 42.20, -107.10, 44.05]),
            ("r6", "Region 6 \u2014 Green River", "Rock Springs, Kemmerer, Evanston, Flaming Gorge, Red Desert", [-111.08, 40.97, -107.55, 42.65]),
            ("r7", "Region 7 \u2014 Casper", "Casper, Douglas, Lusk, Newcastle, Shirley Basin, Laramie Peak", [-107.60, 42.10, -104.02, 43.95]),
            ("r8", "Region 8 \u2014 Laramie", "Laramie, Cheyenne, Rawlins, Saratoga, Snowy Range, Medicine Bow", [-107.95, 40.97, -104.02, 42.45]),
        ],
    },
    "co": {
        "bucket": "outland-co-packs",
        "worker_prefix": "/co",
        "user_agent": "OutlandCO/1.0.0",
        "core_title": "Colorado Core Pack",
        "core_subtitle": "Statewide CO parcels (2.6M), BLM/USFS/SLB public lands, 186 CPW GMUs, Walk-In/SWAs & offline search",
        "core_files": [
            "co_basemap.pmtiles",
            "co_parcels.pmtiles",
            "co_public_hunt.pmtiles",
            "co_sat_base_z0_13.pmtiles",
            "co_search.db",
            "co_terrain_z0_12.pmtiles",
        ],
        "regions": [
            ("r1", "Region 1 \u2014 Northwest & Flat Tops", "Meeker, Craig, Steamboat Springs, Flat Tops, White River NF", [-109.10, 39.65, -106.55, 41.05]),
            ("r2", "Region 2 \u2014 Grand Mesa & Middle Park", "Grand Junction, Grand Mesa, Glenwood Springs, Vail, Kremmling", [-109.10, 38.75, -105.60, 40.50]),
            ("r3", "Region 3 \u2014 Gunnison & Uncompahgre", "Gunnison, Montrose, Uncompahgre Plateau, Crested Butte, Telluride", [-109.10, 37.80, -106.10, 39.25]),
            ("r4", "Region 4 \u2014 San Juans & San Luis", "Durango, Pagosa Springs, Silverton, Alamosa, Monte Vista, Rio Grande NF", [-109.10, 36.95, -105.10, 38.45]),
            ("r5", "Region 5 \u2014 North Front Range & North Park", "Fort Collins, Walden, North Park, Estes Park, Boulder, Denver", [-106.75, 39.20, -103.65, 41.05]),
            ("r6", "Region 6 \u2014 Northeast Plains", "Sterling, Brush, Fort Morgan, Julesburg, Pawnee National Grassland", [-104.20, 39.50, -102.00, 41.05]),
            ("r7", "Region 7 \u2014 Arkansas Valley & South Park", "Salida, Buena Vista, Leadville, Fairplay, Colorado Springs, Pikes Peak", [-106.75, 38.25, -102.00, 39.65]),
            ("r8", "Region 8 \u2014 Southeast & Sangre de Cristo", "Pueblo, Trinidad, Walsenburg, La Junta, Lamar, Comanche Grassland", [-105.90, 36.95, -102.00, 38.70]),
        ],
    },
    "nm": {
        "bucket": "outland-nm-packs",
        "worker_prefix": "/nm",
        "user_agent": "OutlandNM/1.0.0",
        "core_title": "New Mexico Core Pack",
        "core_subtitle": "15 NM open-data counties (920k+ parcels), BLM/USFS/NMSLO public lands, 70 NMDGF GMUs, Open Gate/WMAs & search",
        "core_files": [
            "nm_basemap.pmtiles",
            "nm_parcels.pmtiles",
            "nm_public_hunt.pmtiles",
            "nm_sat_base_z0_13.pmtiles",
            "nm_search.db",
            "nm_terrain_z0_12.pmtiles",
        ],
        "regions": [
            ("r1", "Region 1 \u2014 Northwest & San Juan", "Farmington, Chama, Cuba, Grants, Gallup, Jemez, Carson West", [-109.10, 34.65, -106.55, 37.05]),
            ("r2", "Region 2 \u2014 North-Central & Sangre de Cristo", "Santa Fe, Taos, Las Vegas, Raton, Cimarron, Pecos Wilderness", [-106.85, 35.05, -103.00, 37.05]),
            ("r3", "Region 3 \u2014 West-Central & Gila", "Reserve, Silver City, Magdalena, Quemado, Gila NF & Wilderness (Units 12-17, 21-24)", [-109.10, 32.45, -106.95, 34.80]),
            ("r4", "Region 4 \u2014 Central & Lincoln", "Albuquerque, Socorro, Truth or Consequences, Ruidoso, Capitan, Cibola & Lincoln NF", [-107.25, 33.00, -104.90, 35.30]),
            ("r5", "Region 5 \u2014 Southwest & Sacramento", "Las Cruces, Deming, Lordsburg, Alamogordo, Sacramento Mtns (Unit 34), Organ Mtns", [-109.10, 31.30, -105.00, 33.30]),
            ("r6", "Region 6 \u2014 East Plains & Pecos", "Roswell, Carlsbad, Hobbs, Clovis, Artesia, Guadalupe Mountains", [-105.25, 31.95, -103.00, 35.30]),
        ],
    },
    "ut": {
        "bucket": "outland-ut-packs",
        "worker_prefix": "/ut",
        "user_agent": "OutlandUT/1.0.0",
        "core_title": "Utah Core Pack",
        "core_subtitle": "All 29 UT counties (1.6M parcels), SITLA/BLM/USFS public lands, 152 UDWR Hunt Units, CWMUs & offline search",
        "core_files": [
            "ut_basemap.pmtiles",
            "ut_parcels.pmtiles",
            "ut_public_hunt.pmtiles",
            "ut_sat_base_z0_13.pmtiles",
            "ut_search.db",
            "ut_terrain_z0_12.pmtiles",
        ],
        "regions": [
            ("r1", "Region 1 \u2014 Northern", "Ogden, Logan, Brigham City, Bear Lake, Cache, Wasatch-Cache NF", [-114.10, 40.75, -110.95, 42.05]),
            ("r2", "Region 2 \u2014 Central", "Salt Lake City, Provo, Heber, Tooele, Wasatch Back, West Desert", [-114.10, 39.25, -110.70, 41.00]),
            ("r3", "Region 3 \u2014 Northeastern", "Vernal, Roosevelt, Duchesne, Flaming Gorge, High Uintas, Book Cliffs", [-111.15, 39.40, -109.00, 41.05]),
            ("r4", "Region 4 \u2014 Southeastern", "Price, Moab, Monticello, Blanding, La Sal & Abajo Mtns, San Rafael Swell", [-111.55, 36.95, -109.00, 39.85]),
            ("r5", "Region 5 \u2014 Southern", "Cedar City, St. George, Richfield, Panguitch, Fishlake & Dixie NF, Henry Mtns", [-114.10, 36.95, -110.50, 39.55]),
        ],
    },
}


def tile_bbox(z: int, x: int, y: int):
    n = 2.0 ** z
    w, e = (x / n) * 360.0 - 180.0, ((x + 1) / n) * 360.0 - 180.0
    no = math.degrees(math.atan(math.sinh(math.pi * (1.0 - 2.0 * y / n))))
    so = math.degrees(math.atan(math.sinh(math.pi * (1.0 - 2.0 * (y + 1) / n))))
    return [w, so, e, no]


def overlap(a, b) -> bool:
    return a[0] < b[2] and a[2] > b[0] and a[1] < b[3] and a[3] > b[1]


def load_r2_s3_client():
    import boto3

    acct = os.environ.get("R2_ACCOUNT_ID", "").strip()
    ak = os.environ.get("R2_ACCESS_KEY_ID", "").strip()
    sk = os.environ.get("R2_SECRET_ACCESS_KEY", "").strip()
    endpoint = f"https://{acct}.r2.cloudflarestorage.com" if acct else ""

    if not (ak and sk and endpoint):
        for cand in [
            Path(os.environ.get("APPDATA", "")) / "rclone" / "rclone.conf",
            Path.home() / ".config" / "rclone" / "rclone.conf",
        ]:
            if cand.exists():
                cp = configparser.ConfigParser(interpolation=None)
                cp.read(cand, encoding="utf-8")
                for sec in cp.sections():
                    ep = cp.get(sec, "endpoint", fallback="").strip()
                    if "r2.cloudflarestorage.com" in ep.lower():
                        endpoint = ep
                        ak = cp.get(sec, "access_key_id", fallback="").strip()
                        sk = cp.get(sec, "secret_access_key", fallback="").strip()
                        break
            if ak and sk and endpoint:
                break

    if not (ak and sk and endpoint):
        raise RuntimeError("Missing R2 S3 credentials (set R2_ACCOUNT_ID/R2_ACCESS_KEY_ID/R2_SECRET_ACCESS_KEY or configure rclone [r2]).")

    return boto3.client(
        "s3",
        endpoint_url=endpoint,
        aws_access_key_id=ak,
        aws_secret_access_key=sk,
        region_name="auto",
    )


def list_bucket_objects(bucket: str, s3=None) -> list[dict]:
    if s3 is None and shutil.which("rclone"):
        raw = subprocess.run(
            ["rclone", "lsjson", f"r2:{bucket}", "--files-only"],
            capture_output=True, text=True, check=True,
        ).stdout
        items = json.loads(raw)
        return sorted([{"Name": x["Name"], "Size": int(x["Size"])} for x in items], key=lambda x: x["Name"])

    client = s3 or load_r2_s3_client()
    items = []
    token = None
    while True:
        kw = {"Bucket": bucket}
        if token:
            kw["ContinuationToken"] = token
        resp = client.list_objects_v2(**kw)
        for obj in resp.get("Contents") or []:
            items.append({"Name": obj["Key"], "Size": int(obj["Size"])})
        if not resp.get("IsTruncated"):
            break
        token = resp.get("NextContinuationToken")
    return sorted(items, key=lambda x: x["Name"])


def compute_sha256(path: Path, chunk_size: int = 4 * 1024 * 1024) -> str:
    h = hashlib.sha256()
    with path.open("rb") as f:
        while True:
            chunk = f.read(chunk_size)
            if not chunk:
                break
            h.update(chunk)
    return h.hexdigest()


def upload_file_to_r2(
    local_path: Path,
    bucket: str,
    remote_key: str,
    content_type: str | None = None,
    s3=None,
) -> str:
    from boto3.s3.transfer import TransferConfig

    sha_hex = compute_sha256(local_path)
    extra_args: dict = {"Metadata": {"sha256": sha_hex}}
    if content_type:
        extra_args["ContentType"] = content_type
    client = s3 or load_r2_s3_client()
    cfg = TransferConfig(
        multipart_threshold=32 * 1024 * 1024,
        multipart_chunksize=32 * 1024 * 1024,
        max_concurrency=8,
    )
    client.upload_file(
        str(local_path),
        bucket,
        remote_key,
        ExtraArgs=extra_args,
        Config=cfg,
    )
    return sha_hex


def extract_existing_sha256_map(existing_manifest: dict | None) -> dict[tuple[str, int], str]:
    """Extract verified (name, sizeBytes) -> sha256 mappings from all sections of an existing manifest.

    Walks core.files, regions[].{hdFiles,lidarFiles,ultraZ17Files}, trailsRec.files,
    prospect.files, and any nested file entries.
    """
    out: dict[tuple[str, int], str] = {}
    if not isinstance(existing_manifest, dict):
        return out

    def _walk(node) -> None:
        if isinstance(node, dict):
            name = node.get("name")
            size = node.get("sizeBytes")
            sha = node.get("sha256")
            if (
                isinstance(name, str)
                and name
                and isinstance(size, int)
                and not isinstance(size, bool)
                and isinstance(sha, str)
            ):
                s = sha.strip().lower()
                if SHA256_RE.match(s):
                    out[(name, size)] = s
            for v in node.values():
                if isinstance(v, (dict, list)):
                    _walk(v)
        elif isinstance(node, list):
            for item in node:
                if isinstance(item, (dict, list)):
                    _walk(item)

    _walk(existing_manifest)
    return out


def fetch_object_sha256_map(
    bucket: str,
    keys: list[str],
    local_sha_map: dict[str, str] | None = None,
    *,
    existing_manifest: dict | None = None,
    size_by_name: dict[str, int] | None = None,
    s3=None,
    strict: bool = False,
) -> dict[str, str]:
    out: dict[str, str] = {}
    if local_sha_map:
        for k, v in local_sha_map.items():
            s = str(v or "").strip().lower()
            if SHA256_RE.match(s):
                out[k] = s

    if existing_manifest and size_by_name:
        existing_pairs = extract_existing_sha256_map(existing_manifest)
        for k in keys:
            if k == "manifest.json" or k in out or k not in size_by_name:
                continue
            prev_sha = existing_pairs.get((k, int(size_by_name[k])))
            if prev_sha:
                out[k] = prev_sha

    pending = [k for k in keys if k != "manifest.json" and k not in out]
    if not pending:
        return out

    try:
        client = s3 or load_r2_s3_client()
    except Exception as exc:
        raise RuntimeError(
            f"Failed to initialize R2 S3 client to verify sha256 metadata for {len(pending)} object(s) in '{bucket}': {exc}"
        ) from exc

    def head_one(key: str):
        try:
            head = client.head_object(Bucket=bucket, Key=key)
            meta = head.get("Metadata") or {}
            raw = meta.get("sha256")
            if raw is None:
                for mk, mv in meta.items():
                    if str(mk).lower() == "sha256":
                        raw = mv
                        break
            s = str(raw or "").strip().lower()
            if SHA256_RE.match(s):
                return key, s, None
            return key, None, None
        except Exception as exc:
            return key, None, exc

    errors: list[tuple[str, Exception]] = []
    missing: list[str] = []
    with concurrent.futures.ThreadPoolExecutor(max_workers=8) as ex:
        for k, sha, exc in ex.map(head_one, pending):
            if exc is not None:
                errors.append((k, exc))
            elif sha:
                out[k] = sha
            else:
                missing.append(k)

    if errors:
        sample = ", ".join(f"{k} ({type(e).__name__}: {e})" for k, e in errors[:5])
        raise RuntimeError(
            f"head_object failed for {len(errors)}/{len(pending)} object(s) in '{bucket}': {sample}"
        ) from errors[0][1]

    if strict and missing:
        raise RuntimeError(
            f"Missing verified sha256 metadata on R2 for {len(missing)} object(s) in '{bucket}': {', '.join(missing[:10])}"
        )
    return out


def _is_precondition_failed(exc: Exception) -> bool:
    resp = getattr(exc, "response", None)
    if isinstance(resp, dict):
        err = resp.get("Error") or {}
        code = str(err.get("Code") or "")
        status = (resp.get("ResponseMetadata") or {}).get("HTTPStatusCode")
        if code in ("PreconditionFailed", "412") or status == 412:
            return True
    msg = str(exc)
    return "PreconditionFailed" in msg or "(412)" in msg or "status code: 412" in msg.lower()


def fetch_existing_manifest_with_etag(bucket: str, s3=None) -> tuple[dict | None, str | None]:
    """Load existing live manifest.json and its ETag from R2."""
    try:
        client = s3 or load_r2_s3_client()
    except Exception:
        if s3 is None and shutil.which("rclone"):
            proc = subprocess.run(
                ["rclone", "cat", f"r2:{bucket}/manifest.json"],
                capture_output=True, text=True, encoding="utf-8", errors="replace",
            )
            if proc.returncode == 0 and proc.stdout.strip():
                data = json.loads(proc.stdout.lstrip("\ufeff"))
                return (data if isinstance(data, dict) else None), None
            err_low = (proc.stderr or "").lower()
            if "not found" in err_low or "object not found" in err_low:
                return None, None
        raise

    try:
        resp = client.get_object(Bucket=bucket, Key="manifest.json")
        raw = resp["Body"].read().decode("utf-8-sig")
        data = json.loads(raw)
        etag = str(resp.get("ETag") or "").strip() or None
        return (data if isinstance(data, dict) else None), etag
    except Exception as exc:
        resp_dict = getattr(exc, "response", None)
        code = str(resp_dict.get("Error", {}).get("Code", "")) if isinstance(resp_dict, dict) else ""
        status = resp_dict.get("ResponseMetadata", {}).get("HTTPStatusCode") if isinstance(resp_dict, dict) else None
        if code in ("NoSuchKey", "404", "NotFound") or status == 404:
            return None, None
        raise


def fetch_existing_manifest(bucket: str, s3=None) -> dict | None:
    """Load existing live manifest.json from R2 so non-regenerated sections (trailsRec, prospect, refreshOffer) are preserved."""
    data, _ = fetch_existing_manifest_with_etag(bucket, s3=s3)
    return data


def upload_manifest(
    bucket: str,
    manifest_path: Path,
    *,
    if_match: str | None = None,
    s3=None,
) -> str:
    manifest_bytes = manifest_path.read_bytes()
    sha_hex = hashlib.sha256(manifest_bytes).hexdigest()
    etag = if_match.strip() if isinstance(if_match, str) and if_match.strip() else None

    try:
        client = s3 or load_r2_s3_client()
    except Exception:
        if s3 is None and etag is None and shutil.which("rclone"):
            subprocess.run(
                [
                    "rclone", "copyto", str(manifest_path), f"r2:{bucket}/manifest.json",
                    "--metadata", "--metadata-set", f"sha256={sha_hex}",
                ],
                check=True,
            )
            return sha_hex
        raise

    put_kwargs: dict = {
        "Bucket": bucket,
        "Key": "manifest.json",
        "Body": manifest_bytes,
        "ContentType": "application/json; charset=utf-8",
        "Metadata": {"sha256": sha_hex},
    }
    if etag:
        put_kwargs["IfMatch"] = etag
    client.put_object(**put_kwargs)
    return sha_hex


def get_state_config(state_code: str, repo_root: Path) -> dict:
    if state_code in STATE_CONFIGS:
        return STATE_CONFIGS[state_code]
    for reg_path in (
        repo_root / "regions" / "registry.json",
        repo_root / "scripts" / "states" / "registry.json",
    ):
        if reg_path.exists():
            reg = json.loads(reg_path.read_text(encoding="utf-8"))
            if state_code in reg:
                c = reg[state_code]
                return {
                    "bucket": f"outland-{state_code}-packs",
                    "worker_prefix": f"/{state_code}",
                    "user_agent": f"Outland{state_code.upper()}/1.0.0",
                    "core_title": f"{c['name']} Core Pack",
                    "core_subtitle": c["coreSubtitle"],
                    "core_files": [
                        f"{state_code}_basemap.pmtiles",
                        f"{state_code}_parcels.pmtiles",
                        f"{state_code}_public_hunt.pmtiles",
                        f"{state_code}_sat_base_z0_13.pmtiles",
                        f"{state_code}_search.db",
                        f"{state_code}_terrain_z0_12.pmtiles",
                    ],
                    "regions": [(r["id"], r["title"], r["subtitle"], r["bbox"]) for r in c["regions"]],
                }
    raise KeyError(f"Unknown state code: {state_code}")


def build_manifest(
    state_code: str,
    items: list[dict],
    repo_root: Path,
    sha_map: dict[str, str] | None = None,
    existing_manifest: dict | None = None,
    *,
    allow_missing_sha256: bool = False,
) -> dict:
    cfg = get_state_config(state_code, repo_root)
    by_name = {x["Name"]: int(x["Size"]) for x in items}
    shas: dict[str, str] = {}
    if sha_map:
        for k, v in sha_map.items():
            s = str(v or "").strip().lower()
            if SHA256_RE.match(s):
                shas[k] = s
    existing_shas = extract_existing_sha256_map(existing_manifest)
    missing_sha256: list[str] = []

    def file_entry(name: str, size_bytes: int) -> dict:
        sz = int(size_bytes)
        entry: dict = {"name": name, "sizeBytes": sz}
        sha = shas.get(name) or existing_shas.get((name, sz))
        if sha:
            entry["sha256"] = sha
        else:
            missing_sha256.append(name)
        return entry

    core_files = [file_entry(n, by_name[n]) for n in cfg["core_files"] if n in by_name]

    # Index LiDAR tiles by zoom level so split z7 parents are suppressed whenever ANY z8 child exists.
    lidar_re = re.compile(rf"^{re.escape(state_code)}_terrain_hd_(\d+)-(\d+)-(\d+)\.pmtiles\Z")
    z8_lidar: dict[tuple[int, int], dict] = {}
    z7_lidar: dict[tuple[int, int], dict] = {}
    other_lidar: list[tuple[list[float], dict]] = []
    for x in items:
        m = lidar_re.match(x["Name"])
        if not m:
            continue
        z, tx, ty = map(int, m.groups())
        raw_tile = {"name": x["Name"], "sizeBytes": int(x["Size"])}
        if z == 8:
            z8_lidar[(tx, ty)] = raw_tile
        elif z == 7:
            z7_lidar[(tx, ty)] = raw_tile
        else:
            other_lidar.append((tile_bbox(z, tx, ty), raw_tile))

    def _select_lidar(bbox: list[float], rid: str) -> list[dict]:
        chosen_by_name: dict[str, dict] = {}
        for (x8, y8), tile in sorted(z8_lidar.items()):
            if overlap(bbox, tile_bbox(8, x8, y8)):
                chosen_by_name[tile["name"]] = file_entry(tile["name"], tile["sizeBytes"])
        for (x7, y7), tile in sorted(z7_lidar.items()):
            parent_was_split = any(
                (x7 * 2 + dx, y7 * 2 + dy) in z8_lidar
                for dx in (0, 1)
                for dy in (0, 1)
            )
            if parent_was_split:
                continue
            if overlap(bbox, tile_bbox(7, x7, y7)):
                chosen_by_name[tile["name"]] = file_entry(tile["name"], tile["sizeBytes"])
        for tb, tile in other_lidar:
            if overlap(bbox, tb):
                chosen_by_name[tile["name"]] = file_entry(tile["name"], tile["sizeBytes"])
        # Legacy region-named LiDAR files require an explicit delimiter ('_' or '.') after rid (prevents r1/r10 or r3/r3a collisions).
        legacy_exact = f"{state_code}_lidar_{rid}.pmtiles"
        legacy_dot_prefix = f"{state_code}_lidar_{rid}."
        legacy_under_prefix = f"{state_code}_lidar_{rid}_"
        for x in items:
            fname = x["Name"]
            if fname == legacy_exact or (
                (fname.startswith(legacy_under_prefix) or fname.startswith(legacy_dot_prefix))
                and fname.endswith(".pmtiles")
            ):
                chosen_by_name[fname] = file_entry(fname, int(x["Size"]))
        return sorted(chosen_by_name.values(), key=lambda e: e["name"])

    # Prefer exact 2-mile buffered bboxes from state regions GeoJSON if present
    geo_bboxes = {}
    geo_candidates = [
        repo_root / "regions" / f"{state_code}_regions_buffered.geojson",
        {
            "id": repo_root / "scripts" / "idaho" / "id_regions_buffered.geojson",
            "wy": repo_root / "scripts" / "wyoming" / "wy_regions_buffered.geojson",
            "co": repo_root / "scripts" / "colorado" / "co_regions_buffered.geojson",
            "nm": repo_root / "scripts" / "newmexico" / "nm_regions_buffered.geojson",
            "ut": repo_root / "scripts" / "utah" / "ut_regions_buffered.geojson",
        }.get(state_code),
    ]
    for geo_path in geo_candidates:
        if geo_path and geo_path.exists():
            fc = json.loads(geo_path.read_text(encoding="utf-8"))
            for feat in fc.get("features") or []:
                p = feat.get("properties") or {}
                if p.get("kind") == "buffered_2mi" and len(p.get("bbox") or []) == 4:
                    geo_bboxes[p["regionId"]] = [round(float(v), 4) for v in p["bbox"]]
            break

    regions = []
    for rid, title, sub, default_bb in cfg["regions"]:
        bb = geo_bboxes.get(rid, default_bb)
        hd = [
            file_entry(x["Name"], int(x["Size"]))
            for x in items
            if (
                x["Name"].startswith(f"{state_code}_sat_{rid}_z14_16")
                or x["Name"].startswith(f"{state_code}_sat_{rid}_z14_15")
                or x["Name"] == f"{rid}_sat_hd.pmtiles"
            )
            and x["Name"].endswith(".pmtiles")
        ]
        z17 = [
            file_entry(x["Name"], int(x["Size"]))
            for x in items
            if x["Name"].startswith(f"{state_code}_sat_{rid}_z17") and x["Name"].endswith(".pmtiles")
        ]
        ld = _select_lidar(bb, rid)

        regions.append({
            "id": rid,
            "title": title,
            "subtitle": sub,
            "bbox": bb,
            "hdFiles": hd,
            "lidarFiles": ld,
            "ultraZ17Files": z17,
        })

    if missing_sha256 and not allow_missing_sha256:
        missing_unique = sorted(set(missing_sha256))
        raise RuntimeError(
            f"Refusing to build manifest for '{state_code}': missing verified sha256 for "
            f"{len(missing_unique)} file(s): {', '.join(missing_unique[:10])}"
        )

    manifest = {
        "version": datetime.datetime.now(datetime.timezone.utc).strftime("%Y-%m-%d-%H%M"),
        "core": {
            "id": "core",
            "title": cfg["core_title"],
            "subtitle": cfg["core_subtitle"],
            "files": core_files,
        },
        "regions": regions,
    }
    if isinstance(existing_manifest, dict):
        for section_key in PRESERVED_MANIFEST_SECTIONS:
            if section_key in existing_manifest and existing_manifest[section_key] is not None:
                manifest[section_key] = copy.deepcopy(existing_manifest[section_key])
    return manifest


def publish_state_manifest(
    state_code: str,
    repo_root: Path,
    *,
    dry_run: bool = False,
    max_retries: int = 5,
    retry_delay_sec: float = 0.5,
    s3=None,
) -> tuple[dict, dict[str, str], list[dict]]:
    """Read R2 state, build manifest preserving verified sha256s, and upload with conditional IfMatch CAS retry."""
    cfg = get_state_config(state_code, repo_root)
    bucket = cfg["bucket"]

    for attempt in range(1, max(1, max_retries) + 1):
        items = list_bucket_objects(bucket, s3=s3)
        existing_manifest, etag = fetch_existing_manifest_with_etag(bucket, s3=s3)
        size_by_name = {x["Name"]: int(x["Size"]) for x in items}
        sha_map = fetch_object_sha256_map(
            bucket,
            [x["Name"] for x in items],
            existing_manifest=existing_manifest,
            size_by_name=size_by_name,
            s3=s3,
        )
        manifest = build_manifest(
            state_code,
            items,
            repo_root,
            sha_map=sha_map,
            existing_manifest=existing_manifest,
        )
        if dry_run:
            return manifest, sha_map, items

        with tempfile.TemporaryDirectory(prefix=f"outland_manifest_{state_code}_") as td:
            tmp_manifest = Path(td) / "manifest.json"
            tmp_manifest.write_text(json.dumps(manifest, indent=2) + "\n", encoding="utf-8")
            try:
                upload_manifest(bucket, tmp_manifest, if_match=etag, s3=s3)
                return manifest, sha_map, items
            except Exception as exc:
                if _is_precondition_failed(exc):
                    if attempt >= max_retries:
                        raise RuntimeError(
                            f"Failed to publish manifest.json to r2://{bucket} after {max_retries} attempt(s) "
                            f"due to HTTP 412 PreconditionFailed (concurrent write conflict)"
                        ) from exc
                    print(
                        f"  [CAS-RETRY {attempt}/{max_retries}] HTTP 412 PreconditionFailed on r2://{bucket}/manifest.json; "
                        f"re-reading latest manifest & re-merging...",
                        flush=True,
                    )
                    if retry_delay_sec > 0:
                        time.sleep(retry_delay_sec * attempt)
                    continue
                raise

    raise RuntimeError(f"Unreachable CAS loop exit for r2://{bucket}/manifest.json")


def main():
    ap = argparse.ArgumentParser(description="Generate and publish R2 manifest.json for Outland Maps states.")
    ap.add_argument("--state", choices=["mt", "id", "wy", "co", "nm", "ut", "wi", "az", "nv", "sd", "ia", "in", "oh", "fl", "va"], default="mt", help="Target state bucket (default: mt)")
    ap.add_argument("--dry-run", action="store_true", help="Print manifest summary without uploading")
    ap.add_argument("--skip-verify", action="store_true", help="Skip live HTTP Worker verification after R2 upload")
    args = ap.parse_args()

    repo_root = Path(__file__).resolve().parents[1]
    cfg = get_state_config(args.state, repo_root)
    bucket = cfg["bucket"]

    print(f"1/3 Reading R2 bucket '{bucket}' (state={args.state})...")
    if not args.dry_run:
        print(f"2/3 Building & uploading manifest.json -> r2://{bucket}/manifest.json (with IfMatch CAS)...")
    manifest, sha_map, items = publish_state_manifest(
        args.state,
        repo_root,
        dry_run=args.dry_run,
    )

    gib = 1024.0 ** 3
    core_files = manifest["core"]["files"]
    preserved = [k for k in PRESERVED_MANIFEST_SECTIONS if k in manifest]
    print(f"  Version: {manifest['version']} (sha256 metadata present on {len(sha_map)}/{len(items)} objects)")
    if preserved:
        print(f"  Preserved sections from live manifest.json: {', '.join(preserved)}")
    print(f"  Core: {len(core_files)} files ({sum(x['sizeBytes'] for x in core_files) / gib:.2f} GiB)")
    for r in manifest["regions"]:
        hd_sz = sum(x["sizeBytes"] for x in r["hdFiles"] + r["lidarFiles"]) / gib
        z17_sz = sum(x["sizeBytes"] for x in r["ultraZ17Files"]) / gib
        print(f"  {r['id'].upper()}: {len(r['hdFiles'])} HD + {len(r['lidarFiles'])} LiDAR ({hd_sz:.2f} GiB) / {len(r['ultraZ17Files'])} z17 ({z17_sz:.2f} GiB)")

    if args.dry_run:
        print("Dry run complete -- manifest not uploaded.")
        return

    if args.skip_verify or not WORKER_BASE:
        print(f"3/3 Manifest v{manifest['version']} uploaded to r2://{bucket}/manifest.json (HTTP verify skipped).")
        return

    verify_url = f"{WORKER_BASE}{cfg['worker_prefix']}/manifest.json"
    print(f"3/3 Verifying live Cloudflare Worker: {verify_url}")
    req = urllib.request.Request(verify_url, headers={"User-Agent": cfg["user_agent"]})
    with urllib.request.urlopen(req, timeout=20) as resp:
        live = json.loads(resp.read().decode("utf-8"))
    if live.get("version") != manifest["version"]:
        raise RuntimeError(f"Version mismatch: live={live.get('version')} expected={manifest['version']}")
    print(f"Worker live! Manifest v{live['version']} ({len(live['core']['files'])} core files, {len(live['regions'])} regions)")


if __name__ == "__main__":
    main()

