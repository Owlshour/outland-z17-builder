"""Comprehensive unit test suite for outland-z17-builder (zero live network/R2 required)."""
from __future__ import annotations

import ast
import http.client
import io
import json
import os
import re
import shutil
import subprocess
import sys
import tempfile
import threading
import unittest
from pathlib import Path
from unittest import mock

REPO_ROOT = Path(__file__).resolve().parents[1]
if str(REPO_ROOT) not in sys.path:
    sys.path.insert(0, str(REPO_ROOT))
if str(REPO_ROOT / "tools") not in sys.path:
    sys.path.insert(0, str(REPO_ROOT / "tools"))
if str(REPO_ROOT / "scripts") not in sys.path:
    sys.path.insert(0, str(REPO_ROOT / "scripts"))

import build_z17  # noqa: E402
import deploy_r2  # noqa: E402
from dashboard import server as dash_server  # noqa: E402
from dashboard import watchdog as dash_watchdog  # noqa: E402

SHA_A = "a" * 64
SHA_B = "b" * 64
SHA_C = "c" * 64
SHA_D = "d" * 64
SHA_E = "e" * 64
SHA_F = "f" * 64


class FakeClientError(Exception):
    def __init__(self, code: str, status: int, message: str = ""):
        super().__init__(message or f"{code} ({status})")
        self.response = {
            "Error": {"Code": code, "Message": message or code},
            "ResponseMetadata": {"HTTPStatusCode": status},
        }


class FakeS3Bucket:
    """Minimal in-memory S3 mock supporting list_objects_v2, get_object, head_object, put_object with IfMatch."""

    def __init__(self) -> None:
        self.objects: dict[str, dict] = {}
        self.head_calls: list[str] = []
        self.put_calls: list[dict] = []
        self.on_put_hook = None
        self._etag_seq = 0

    def seed_object(self, key: str, body: bytes, *, sha256: str | None = None, etag: str | None = None) -> None:
        self._etag_seq += 1
        meta = {"sha256": sha256} if sha256 is not None else {}
        self.objects[key] = {
            "Body": body,
            "Size": len(body),
            "Metadata": meta,
            "ETag": etag or f'"etag-{self._etag_seq}"',
        }

    def list_objects_v2(self, Bucket: str, ContinuationToken: str | None = None):  # noqa: N803
        contents = [{"Key": k, "Size": v["Size"]} for k, v in sorted(self.objects.items())]
        return {"Contents": contents, "IsTruncated": False}

    def get_object(self, Bucket: str, Key: str):  # noqa: N803
        obj = self.objects.get(Key)
        if obj is None:
            raise FakeClientError("NoSuchKey", 404, f"Key not found: {Key}")
        return {"Body": io.BytesIO(obj["Body"]), "ETag": obj["ETag"], "Metadata": dict(obj["Metadata"])}

    def head_object(self, Bucket: str, Key: str):  # noqa: N803
        self.head_calls.append(Key)
        obj = self.objects.get(Key)
        if obj is None:
            raise FakeClientError("404", 404, f"Not found: {Key}")
        return {"ContentLength": obj["Size"], "Metadata": dict(obj["Metadata"]), "ETag": obj["ETag"]}

    def put_object(self, **kwargs):
        self.put_calls.append(dict(kwargs))
        if self.on_put_hook is not None:
            self.on_put_hook(self, kwargs)
        key = kwargs["Key"]
        if_match = kwargs.get("IfMatch")
        existing = self.objects.get(key)
        if if_match is not None:
            if existing is None or existing["ETag"] != if_match:
                raise FakeClientError("PreconditionFailed", 412, "At least one of the pre-conditions you specified did not hold")
        self._etag_seq += 1
        body = kwargs["Body"]
        self.objects[key] = {
            "Body": body,
            "Size": len(body),
            "Metadata": dict(kwargs.get("Metadata") or {}),
            "ETag": f'"etag-{self._etag_seq}"',
        }
        return {"ETag": self.objects[key]["ETag"]}


class TestDeployR2ManifestAndCAS(unittest.TestCase):
    def test_preserves_existing_sha256_across_all_manifest_sections(self):
        existing = {
            "version": "2026-01-01-0000",
            "core": {
                "id": "core",
                "files": [
                    {"name": "mt_basemap.pmtiles", "sizeBytes": 1000, "sha256": SHA_A},
                ],
            },
            "regions": [
                {
                    "id": "r1",
                    "hdFiles": [{"name": "mt_sat_r1_z14_16.pmtiles", "sizeBytes": 2000, "sha256": SHA_B}],
                    "lidarFiles": [{"name": "mt_lidar_r1.pmtiles", "sizeBytes": 3000, "sha256": SHA_C}],
                    "ultraZ17Files": [{"name": "mt_sat_r1_z17-part0000.pmtiles", "sizeBytes": 4000, "sha256": SHA_D}],
                },
            ],
            "trailsRec": {
                "files": [{"name": "mt_trails_rec.pmtiles", "sizeBytes": 5000, "sha256": SHA_E}],
            },
            "prospect": {
                "files": [{"name": "mt_prospect.pmtiles", "sizeBytes": 6000, "sha256": SHA_F}],
            },
            "refreshOffer": {"enabled": True, "priceUsd": 9.99},
        }

        extracted = deploy_r2.extract_existing_sha256_map(existing)
        self.assertEqual(extracted[("mt_basemap.pmtiles", 1000)], SHA_A)
        self.assertEqual(extracted[("mt_sat_r1_z14_16.pmtiles", 2000)], SHA_B)
        self.assertEqual(extracted[("mt_lidar_r1.pmtiles", 3000)], SHA_C)
        self.assertEqual(extracted[("mt_sat_r1_z17-part0000.pmtiles", 4000)], SHA_D)
        self.assertEqual(extracted[("mt_trails_rec.pmtiles", 5000)], SHA_E)
        self.assertEqual(extracted[("mt_prospect.pmtiles", 6000)], SHA_F)

        items = [
            {"Name": "mt_basemap.pmtiles", "Size": 1000},
            {"Name": "mt_sat_r1_z14_16.pmtiles", "Size": 2000},
            {"Name": "mt_lidar_r1.pmtiles", "Size": 3000},
            {"Name": "mt_sat_r1_z17-part0000.pmtiles", "Size": 4000},
        ]
        manifest = deploy_r2.build_manifest(
            "mt", items, REPO_ROOT, sha_map={}, existing_manifest=existing
        )
        self.assertEqual(manifest["core"]["files"][0]["sha256"], SHA_A)
        r1 = next(r for r in manifest["regions"] if r["id"] == "r1")
        self.assertEqual(r1["hdFiles"][0]["sha256"], SHA_B)
        self.assertEqual(r1["lidarFiles"][0]["sha256"], SHA_C)
        self.assertEqual(r1["ultraZ17Files"][0]["sha256"], SHA_D)
        self.assertEqual(manifest["trailsRec"], existing["trailsRec"])
        self.assertEqual(manifest["prospect"], existing["prospect"])
        self.assertEqual(manifest["refreshOffer"], existing["refreshOffer"])

    def test_fail_closed_when_new_or_changed_file_lacks_sha256(self):
        existing = {
            "core": {"files": [{"name": "mt_basemap.pmtiles", "sizeBytes": 1000, "sha256": SHA_A}]},
            "regions": [],
        }

        # Case 1: brand-new file lacking sha256 fails closed.
        items_new = [
            {"Name": "mt_basemap.pmtiles", "Size": 1000},
            {"Name": "mt_sat_r1_z17-part0000.pmtiles", "Size": 5555},
        ]
        with self.assertRaises(RuntimeError) as cm:
            deploy_r2.build_manifest("mt", items_new, REPO_ROOT, sha_map={}, existing_manifest=existing)
        self.assertIn("mt_sat_r1_z17-part0000.pmtiles", str(cm.exception))

        # Case 2: changed file (same name, different sizeBytes) must NOT reuse stale sha256.
        items_changed = [{"Name": "mt_basemap.pmtiles", "Size": 1001}]
        with self.assertRaises(RuntimeError) as cm2:
            deploy_r2.build_manifest("mt", items_changed, REPO_ROOT, sha_map={}, existing_manifest=existing)
        self.assertIn("mt_basemap.pmtiles", str(cm2.exception))

        # Providing verified sha256 for the changed file succeeds.
        manifest_ok = deploy_r2.build_manifest(
            "mt", items_changed, REPO_ROOT, sha_map={"mt_basemap.pmtiles": SHA_B}, existing_manifest=existing
        )
        self.assertEqual(manifest_ok["core"]["files"][0]["sha256"], SHA_B)

    def test_fetch_object_sha256_map_fails_closed_and_skips_unchanged_head_calls(self):
        # boto3 client failure must raise RuntimeError (never return {}).
        with mock.patch.object(deploy_r2, "load_r2_s3_client", side_effect=RuntimeError("no R2 creds")):
            with self.assertRaises(RuntimeError):
                deploy_r2.fetch_object_sha256_map("outland-mt-packs", ["mt_basemap.pmtiles"])

        # head_object failure must raise RuntimeError (never silently swallow).
        failing_s3 = mock.Mock()
        failing_s3.head_object.side_effect = FakeClientError("AccessDenied", 403, "Access Denied")
        with self.assertRaises(RuntimeError) as cm:
            deploy_r2.fetch_object_sha256_map("outland-mt-packs", ["mt_basemap.pmtiles"], s3=failing_s3)
        self.assertIn("mt_basemap.pmtiles", str(cm.exception))

        # Matching (name, sizeBytes) from existing_manifest avoids head_object; new/changed files DO call head_object.
        fake_s3 = FakeS3Bucket()
        fake_s3.seed_object("mt_basemap.pmtiles", b"x" * 1000, sha256=None)  # No R2 metadata, relies on existing_manifest
        fake_s3.seed_object("mt_sat_r1_z17-part0000.pmtiles", b"y" * 2000, sha256=SHA_B)
        existing = {
            "core": {"files": [{"name": "mt_basemap.pmtiles", "sizeBytes": 1000, "sha256": SHA_A}]},
            "regions": [],
        }
        shas = deploy_r2.fetch_object_sha256_map(
            "outland-mt-packs",
            ["manifest.json", "mt_basemap.pmtiles", "mt_sat_r1_z17-part0000.pmtiles"],
            existing_manifest=existing,
            size_by_name={"mt_basemap.pmtiles": 1000, "mt_sat_r1_z17-part0000.pmtiles": 2000},
            s3=fake_s3,
        )
        self.assertEqual(shas["mt_basemap.pmtiles"], SHA_A)
        self.assertEqual(shas["mt_sat_r1_z17-part0000.pmtiles"], SHA_B)
        self.assertEqual(fake_s3.head_calls, ["mt_sat_r1_z17-part0000.pmtiles"])

    def test_if_match_conditional_put_and_412_retry_remerge(self):
        fake_s3 = FakeS3Bucket()
        fake_s3.seed_object("mt_basemap.pmtiles", b"b" * 1000, sha256=SHA_A)
        fake_s3.seed_object("mt_sat_r1_z17-part0000.pmtiles", b"1" * 2000, sha256=SHA_B)
        v1_manifest = {
            "version": "2026-01-01-0001",
            "core": {"id": "core", "files": [{"name": "mt_basemap.pmtiles", "sizeBytes": 1000, "sha256": SHA_A}]},
            "regions": [],
            "trailsRec": {"files": [{"name": "mt_trails.pmtiles", "sizeBytes": 500, "sha256": SHA_E}]},
        }
        fake_s3.seed_object(
            "manifest.json",
            json.dumps(v1_manifest).encode("utf-8"),
            sha256=SHA_C,
            etag='"etag-v1"',
        )

        # Simulate concurrent writer modifying bucket + manifest right before first put_object lands.
        state = {"fired": False}

        def concurrent_race(bucket: FakeS3Bucket, put_kwargs: dict):
            if not state["fired"]:
                state["fired"] = True
                self.assertEqual(put_kwargs.get("IfMatch"), '"etag-v1"')
                bucket.seed_object("mt_sat_r2_z17-part0000.pmtiles", b"2" * 3000, sha256=SHA_D)
                v2_manifest = dict(v1_manifest)
                v2_manifest["version"] = "2026-01-01-0002"
                v2_manifest["prospect"] = {"files": [{"name": "mt_prospect.pmtiles", "sizeBytes": 600, "sha256": SHA_F}]}
                bucket.seed_object(
                    "manifest.json",
                    json.dumps(v2_manifest).encode("utf-8"),
                    sha256=SHA_C,
                    etag='"etag-v2"',
                )

        fake_s3.on_put_hook = concurrent_race

        manifest, _, _ = deploy_r2.publish_state_manifest(
            "mt", REPO_ROOT, max_retries=4, retry_delay_sec=0.0, s3=fake_s3
        )
        self.assertEqual(len(fake_s3.put_calls), 2)
        self.assertEqual(fake_s3.put_calls[0].get("IfMatch"), '"etag-v1"')
        self.assertEqual(fake_s3.put_calls[1].get("IfMatch"), '"etag-v2"')

        r1 = next(r for r in manifest["regions"] if r["id"] == "r1")
        r2 = next(r for r in manifest["regions"] if r["id"] == "r2")
        self.assertEqual([f["name"] for f in r1["ultraZ17Files"]], ["mt_sat_r1_z17-part0000.pmtiles"])
        self.assertEqual([f["name"] for f in r2["ultraZ17Files"]], ["mt_sat_r2_z17-part0000.pmtiles"])
        self.assertIn("trailsRec", manifest)
        self.assertIn("prospect", manifest)

    def test_412_bounded_retry_exhaustion_raises_runtime_error(self):
        fake_s3 = FakeS3Bucket()
        fake_s3.seed_object("mt_basemap.pmtiles", b"b" * 1000, sha256=SHA_A)
        fake_s3.seed_object(
            "manifest.json",
            json.dumps({"version": "v1", "core": {"files": []}, "regions": []}).encode("utf-8"),
            etag='"etag-old"',
        )

        def always_conflict(bucket: FakeS3Bucket, put_kwargs: dict):
            raise FakeClientError("PreconditionFailed", 412, "ETag mismatch")

        fake_s3.on_put_hook = always_conflict
        with self.assertRaises(RuntimeError) as cm:
            deploy_r2.publish_state_manifest(
                "mt", REPO_ROOT, max_retries=3, retry_delay_sec=0.0, s3=fake_s3
            )
        self.assertIn("412", str(cm.exception))
        self.assertEqual(len(fake_s3.put_calls), 3)

    def test_if_match_omitted_when_no_existing_manifest(self):
        fake_s3 = FakeS3Bucket()
        fake_s3.seed_object("mt_basemap.pmtiles", b"b" * 1000, sha256=SHA_A)
        deploy_r2.publish_state_manifest("mt", REPO_ROOT, max_retries=2, retry_delay_sec=0.0, s3=fake_s3)
        self.assertEqual(len(fake_s3.put_calls), 1)
        self.assertNotIn("IfMatch", fake_s3.put_calls[0])

    def test_lidar_delimiter_check_prevents_prefix_collisions(self):
        custom_cfg = {
            "bucket": "outland-zz-packs",
            "worker_prefix": "/zz",
            "user_agent": "OutlandZZ/1.0.0",
            "core_title": "Test Core",
            "core_subtitle": "Test",
            "core_files": ["zz_basemap.pmtiles"],
            "regions": [
                ("r1", "Region 1", "R1", [-116.0, 47.0, -115.0, 48.0]),
                ("r10", "Region 10", "R10", [-115.0, 47.0, -114.0, 48.0]),
                ("r3", "Region 3", "R3", [-114.0, 47.0, -113.0, 48.0]),
                ("r3a", "Region 3A", "R3A", [-113.0, 47.0, -112.0, 48.0]),
            ],
        }
        items = [
            {"Name": "zz_basemap.pmtiles", "Size": 100},
            {"Name": "zz_lidar_r1.pmtiles", "Size": 101},
            {"Name": "zz_lidar_r1_part0.pmtiles", "Size": 102},
            {"Name": "zz_lidar_r10.pmtiles", "Size": 103},
            {"Name": "zz_lidar_r10_part0.pmtiles", "Size": 104},
            {"Name": "zz_lidar_r3.pmtiles", "Size": 105},
            {"Name": "zz_lidar_r3a.pmtiles", "Size": 106},
            {"Name": "zz_lidar_r3a_sub.pmtiles", "Size": 107},
        ]
        shas = {it["Name"]: SHA_A for it in items}
        with mock.patch.dict(deploy_r2.STATE_CONFIGS, {"zz": custom_cfg}):
            manifest = deploy_r2.build_manifest("zz", items, REPO_ROOT, sha_map=shas)
        by_rid = {r["id"]: [f["name"] for f in r["lidarFiles"]] for r in manifest["regions"]}
        self.assertEqual(by_rid["r1"], ["zz_lidar_r1.pmtiles", "zz_lidar_r1_part0.pmtiles"])
        self.assertEqual(by_rid["r10"], ["zz_lidar_r10.pmtiles", "zz_lidar_r10_part0.pmtiles"])
        self.assertEqual(by_rid["r3"], ["zz_lidar_r3.pmtiles"])
        self.assertEqual(by_rid["r3a"], ["zz_lidar_r3a.pmtiles", "zz_lidar_r3a_sub.pmtiles"])

    def test_lidar_z7_to_z8_parent_split_suppression(self):
        # Compute two distinct z7 tiles that both overlap Montana Region 1 ([-116.05, 47.00, -112.90, 49.00]).
        r1_bbox = deploy_r2.STATE_CONFIGS["mt"]["regions"][0][3]
        x7_split = build_z17.lon2x(-115.5, 7)
        x7_unsplit = build_z17.lon2x(-113.5, 7)
        y7 = build_z17.lat2y(48.0, 7)
        self.assertNotEqual(x7_split, x7_unsplit)
        self.assertTrue(deploy_r2.overlap(r1_bbox, deploy_r2.tile_bbox(7, x7_split, y7)))
        self.assertTrue(deploy_r2.overlap(r1_bbox, deploy_r2.tile_bbox(7, x7_unsplit, y7)))

        split_parent = f"mt_terrain_hd_7-{x7_split}-{y7}.pmtiles"
        # Use child (dx=1, dy=1) to verify ANY of the 4 z8 children triggers parent suppression.
        z8_child = f"mt_terrain_hd_8-{x7_split * 2 + 1}-{y7 * 2 + 1}.pmtiles"
        self.assertTrue(deploy_r2.overlap(r1_bbox, deploy_r2.tile_bbox(8, x7_split * 2 + 1, y7 * 2 + 1)))
        unsplit_sibling = f"mt_terrain_hd_7-{x7_unsplit}-{y7}.pmtiles"

        items = [
            {"Name": "mt_basemap.pmtiles", "Size": 1000},
            {"Name": split_parent, "Size": 2000},
            {"Name": z8_child, "Size": 2100},
            {"Name": unsplit_sibling, "Size": 2200},
        ]
        # Intentionally omit split_parent from sha_map: because it is suppressed, build_manifest must still succeed!
        shas = {
            "mt_basemap.pmtiles": SHA_A,
            z8_child: SHA_B,
            unsplit_sibling: SHA_C,
        }
        manifest = deploy_r2.build_manifest("mt", items, REPO_ROOT, sha_map=shas)
        r1 = next(r for r in manifest["regions"] if r["id"] == "r1")
        lidar_names = [f["name"] for f in r1["lidarFiles"]]
        self.assertNotIn(split_parent, lidar_names)
        self.assertIn(z8_child, lidar_names)
        self.assertIn(unsplit_sibling, lidar_names)


class TestBuildZ17Hardening(unittest.TestCase):
    def test_out_of_range_part_index_exits_nonzero(self):
        # Negative --part-index exits non-zero before doing work.
        with self.assertRaises(SystemExit) as cm_neg:
            build_z17.main(["--state", "nv", "--regions", "r1", "--part-index", "-1"])
        self.assertNotEqual(cm_neg.exception.code, 0)

        fake_regions = [{"id": "r1", "title": "R1", "bbox": [-115.0, 36.0, -114.9, 36.1], "geom": None}]
        fake_jobs = [(17, i, 100, 100) for i in range(10)]  # With max_tiles_per_part=5 -> 2 parts (0, 1)

        with (
            mock.patch.object(build_z17, "load_state_regions", return_value=("Nevada", fake_regions)),
            mock.patch.object(build_z17, "enumerate_z17_tiles", return_value=fake_jobs),
            mock.patch.object(build_z17, "build_z17_part") as mock_build,
        ):
            with self.assertRaises(SystemExit) as cm_oob:
                build_z17.main([
                    "--state", "nv",
                    "--regions", "r1",
                    "--max-tiles-per-part", "5",
                    "--part-index", "2",
                ])
            self.assertNotEqual(cm_oob.exception.code, 0)
            mock_build.assert_not_called()

            # Valid in-range --part-index 1 invokes build_z17_part exactly once for part0001.
            build_z17.main([
                "--state", "nv",
                "--regions", "r1",
                "--max-tiles-per-part", "5",
                "--part-index", "1",
            ])
            mock_build.assert_called_once()
            self.assertEqual(mock_build.call_args.args[5], "nv_sat_r1_z17-part0001.pmtiles")

    def test_remote_object_exists_min_bytes_and_explicit_runtime_errors(self):
        fake_s3 = FakeS3Bucket()
        fake_s3.seed_object("small.pmtiles", b"x" * 99_999)
        fake_s3.seed_object("exact.pmtiles", b"x" * 100_000)

        self.assertIsNone(build_z17.remote_object_exists(fake_s3, "b", "small.pmtiles"))
        self.assertEqual(build_z17.remote_object_exists(fake_s3, "b", "exact.pmtiles"), 100_000)

        # Ensure scripts/build_z17.py has zero runtime assert statements (immune to python -O).
        tree = ast.parse((REPO_ROOT / "scripts" / "build_z17.py").read_text(encoding="utf-8"))
        assert_nodes = [n for n in ast.walk(tree) if isinstance(n, ast.Assert)]
        self.assertEqual(assert_nodes, [], "Runtime assert statements must be replaced with explicit checks")

        with tempfile.TemporaryDirectory() as td:
            too_small = Path(td) / "tiny.pmtiles"
            too_small.write_bytes(b"0" * 99_999)
            with self.assertRaises(RuntimeError):
                build_z17.upload_verify_and_cleanup(too_small, "outland-nv-packs", "tiny.pmtiles")

            valid_file = Path(td) / "ok.pmtiles"
            valid_file.write_bytes(b"0" * 100_000)
            bad_s3 = mock.Mock()
            bad_s3.head_object.return_value = {"ContentLength": 99_999}
            with (
                mock.patch.object(build_z17.shutil, "which", return_value="/usr/bin/pmtiles"),
                mock.patch.object(build_z17.subprocess, "run"),
                mock.patch.object(build_z17, "get_r2_s3_client", return_value=bad_s3),
            ):
                with self.assertRaises(RuntimeError) as cm:
                    build_z17.upload_verify_and_cleanup(valid_file, "outland-nv-packs", "ok.pmtiles")
                self.assertIn("Content-Length mismatch", str(cm.exception))

    def test_stac_pagination_merge_true_page_cap_and_429_retry_after(self):
        class FakeResp:
            def __init__(self, status_code: int, payload: dict | None = None, headers: dict | None = None):
                self.status_code = status_code
                self._payload = payload or {}
                self.headers = headers or {}

            def json(self):
                return self._payload

        # 1) Test POST next link with merge: True + quad dedup + Session close.
        posted_bodies: list[dict] = []
        session_closed = {"closed": False}

        class MergeSession:
            def __init__(self):
                self.headers = {}
                self._page = 0

            def __enter__(self):
                return self

            def __exit__(self, *exc):
                session_closed["closed"] = True

            def post(self, url, json=None, timeout=None):
                posted_bodies.append(dict(json or {}))
                self._page += 1
                if self._page == 1:
                    return FakeResp(
                        200,
                        {
                            "features": [
                                {
                                    "id": "nv_m_3911901_nw_11_060_20220701",
                                    "bbox": [-119.1, 39.0, -119.0, 39.1],
                                    "properties": {"naip:year": "2022", "gsd": 0.6, "datetime": "2022-07-01T00:00:00Z"},
                                    "assets": {"image": {"href": "https://blob.example/old.tif"}},
                                }
                            ],
                            "links": [
                                {
                                    "rel": "next",
                                    "href": build_z17.MPC_STAC_SEARCH_URL,
                                    "method": "POST",
                                    "merge": True,
                                    "body": {"token": "next:page2"},
                                }
                            ],
                        },
                    )
                return FakeResp(
                    200,
                    {
                        "features": [
                            {
                                "id": "nv_m_3911901_nw_11_030_20240715",
                                "bbox": [-119.1, 39.0, -119.0, 39.1],
                                "properties": {"naip:year": "2024", "gsd": 0.3, "datetime": "2024-07-15T00:00:00Z"},
                                "assets": {"image": {"href": "https://blob.example/new.tif"}},
                            }
                        ],
                        "links": [],
                    },
                )

        with mock.patch("requests.Session", return_value=MergeSession()):
            cogs = build_z17.query_newest_naip_cogs([-119.1, 39.0, -119.0, 39.1])
        self.assertTrue(session_closed["closed"])
        self.assertEqual(len(posted_bodies), 2)
        self.assertEqual(posted_bodies[1]["token"], "next:page2")
        self.assertEqual(posted_bodies[1]["collections"], ["naip"])
        self.assertEqual(posted_bodies[1]["limit"], 1000)
        self.assertEqual(len(cogs), 1)
        self.assertEqual(cogs[0]["year"], 2024)
        self.assertEqual(cogs[0]["href"], "https://blob.example/new.tif")

        # 2) Test page-cap failure (must raise RuntimeError, never silently truncate).
        class InfiniteSession:
            def __init__(self):
                self.headers = {}

            def __enter__(self):
                return self

            def __exit__(self, *exc):
                pass

            def post(self, url, json=None, timeout=None):
                return FakeResp(
                    200,
                    {
                        "features": [],
                        "links": [{"rel": "next", "href": url, "method": "POST", "merge": True, "body": {"token": "more"}}],
                    },
                )

        with mock.patch("requests.Session", return_value=InfiniteSession()):
            with self.assertRaises(RuntimeError) as cm_cap:
                build_z17.query_newest_naip_cogs([-119.1, 39.0, -119.0, 39.1], max_pages=2)
            self.assertIn("page cap", str(cm_cap.exception).lower())

        # 3) Test HTTP 429 Retry-After header + 503 exponential backoff.
        responses = [
            FakeResp(429, headers={"Retry-After": "7"}),
            FakeResp(503, headers={}),
            FakeResp(
                200,
                {
                    "features": [
                        {
                            "id": "nv_m_3911902_ne_11_030_20240715",
                            "bbox": [-119.1, 39.0, -119.0, 39.1],
                            "properties": {"naip:year": "2024", "gsd": 0.3, "datetime": "2024-07-15T00:00:00Z"},
                            "assets": {"image": {"href": "https://blob.example/ok.tif"}},
                        }
                    ],
                    "links": [],
                },
            ),
        ]
        sleep_calls: list[float] = []

        class RetrySession:
            def __init__(self):
                self.headers = {}

            def __enter__(self):
                return self

            def __exit__(self, *exc):
                pass

            def post(self, url, json=None, timeout=None):
                return responses.pop(0)

        with (
            mock.patch("requests.Session", return_value=RetrySession()),
            mock.patch.object(build_z17.time, "sleep", side_effect=lambda s: sleep_calls.append(s)),
        ):
            cogs_retry = build_z17.query_newest_naip_cogs([-119.1, 39.0, -119.0, 39.1], base_backoff=2.0)
        self.assertEqual(len(cogs_retry), 1)
        self.assertEqual(sleep_calls, [7.0, 4.0])

    def test_sas_token_manager_force_cooldown_prevents_thundering_herd(self):
        clock = {"now": 100.0}
        fetch_count = {"n": 0}

        def fake_get(url, timeout=20):
            fetch_count["n"] += 1
            tok = f"sv=2024&sig=tok-{fetch_count['n']}"
            resp = mock.Mock()
            resp.status_code = 200
            resp.headers = {}
            resp.json.return_value = {"token": tok}
            return resp

        mgr = build_z17.SasTokenManager(refresh_sec=1800, force_cooldown_sec=15.0)
        with (
            mock.patch("requests.get", side_effect=fake_get),
            mock.patch.object(build_z17.time, "monotonic", side_effect=lambda: clock["now"]),
        ):
            t1 = mgr.get_token()
            self.assertEqual(t1, "sv=2024&sig=tok-1")
            self.assertEqual(fetch_count["n"], 1)

            # Move past cooldown so a forced refresh is allowed, then race 8 threads at once.
            clock["now"] = 120.0
            barrier = threading.Barrier(8)
            results: list[str] = []
            res_lock = threading.Lock()

            def worker():
                barrier.wait()
                tok = mgr.get_token(force=True)
                with res_lock:
                    results.append(tok)

            threads = [threading.Thread(target=worker) for _ in range(8)]
            for th in threads:
                th.start()
            for th in threads:
                th.join(timeout=10)

            self.assertEqual(len(results), 8)
            self.assertTrue(all(r == "sv=2024&sig=tok-2" for r in results))
            self.assertEqual(fetch_count["n"], 2)  # Only 1 refresh across all 8 concurrent callers!

            # Passing failed_token from an earlier epoch returns the already-refreshed token even with cooldown=0.
            mgr._force_cooldown_sec = 0.0
            t_stale_caller = mgr.get_token(force=True, failed_token="sv=2024&sig=tok-1")
            self.assertEqual(t_stale_caller, "sv=2024&sig=tok-2")
            self.assertEqual(fetch_count["n"], 2)

            # Once cooldown elapses and failed_token matches current token, a fresh token is fetched.
            clock["now"] = 200.0
            t3 = mgr.get_token(force=True, failed_token="sv=2024&sig=tok-2")
            self.assertEqual(t3, "sv=2024&sig=tok-3")
            self.assertEqual(fetch_count["n"], 3)

    def test_sqlite_conn_closed_in_finally_before_tempdir_cleanup(self):
        created_dirs: list[Path] = []
        orig_tempdir = tempfile.TemporaryDirectory

        class TrackingTempDir(orig_tempdir):
            def __enter__(self):
                d = super().__enter__()
                created_dirs.append(Path(d))
                return d

        class BoomEnv:
            def __init__(self, **kwargs):
                pass

            def __enter__(self):
                raise RuntimeError("simulated mid-build failure")

            def __exit__(self, *exc):
                return False

        fake_region = {"id": "r1", "title": "R1", "bbox": [-115.0, 36.0, -114.99, 36.01], "geom": None}
        jobs = [(17, build_z17.lon2x(-114.995, 17), build_z17.lat2y(36.005, 17), 100)]
        fake_cogs = [
            {
                "id": "nv_m_3611501_nw_11_030_20240701",
                "quad": "m_3611501_nw",
                "href": "https://blob.example/test.tif",
                "bbox": [-115.1, 35.9, -114.9, 36.1],
                "year": 2024,
                "dt": "2024-07-01T00:00:00Z",
                "gsd": 0.3,
            }
        ]

        import rasterio

        with (
            mock.patch.object(build_z17.shutil, "which", return_value="/usr/bin/pmtiles"),
            mock.patch.object(build_z17, "query_newest_naip_cogs", return_value=fake_cogs),
            mock.patch.object(build_z17.SasTokenManager, "get_token", return_value="sv=test"),
            mock.patch.object(build_z17.tempfile, "TemporaryDirectory", TrackingTempDir),
            mock.patch.object(rasterio, "Env", BoomEnv),
        ):
            with self.assertRaises(RuntimeError) as cm:
                build_z17.build_z17_part(
                    "nv", "Nevada", "outland-nv-packs", fake_region, jobs, "nv_sat_r1_z17.pmtiles", 74, 2, False
                )
            self.assertIn("simulated mid-build failure", str(cm.exception))

        self.assertEqual(len(created_dirs), 1)
        # On Windows, an unclosed sqlite3 connection causes WinError 32 here and leaves the temp dir behind.
        self.assertFalse(created_dirs[0].exists(), f"Temp directory was not cleaned up: {created_dirs[0]}")


class StubCollector:
    def __init__(self) -> None:
        self.refresh_calls = 0

    def trigger_refresh(self) -> bool:
        self.refresh_calls += 1
        return True

    def get_health(self, watchdog_pid: int | None = None) -> dict:
        return {"ok": True, "pid": os.getpid(), "watchdog_pid": watchdog_pid}

    def get_live_snapshot(self) -> dict:
        return {"seq": 1}

    def get_state_detail(self, st: str) -> dict | None:
        return {"code": st}


class TestDashboardHardening(unittest.TestCase):
    def setUp(self):
        self.collector = StubCollector()
        self.httpd = dash_server.Z17TrackerHTTPServer(
            ("127.0.0.1", 0),
            dash_server.Z17RequestHandler,
            collector=self.collector,
        )
        self.port = self.httpd.server_port
        self.thread = threading.Thread(target=self.httpd.serve_forever, kwargs={"poll_interval": 0.05}, daemon=True)
        self.thread.start()

    def tearDown(self):
        self.httpd.shutdown_event.set()
        self.httpd.shutdown()
        self.httpd.server_close()
        self.thread.join(timeout=5)

    def _request(self, method: str, path: str, headers: dict[str, str]) -> tuple[int, dict]:
        conn = http.client.HTTPConnection("127.0.0.1", self.port, timeout=5)
        try:
            conn.putrequest(method, path, skip_host=True)
            for k, v in headers.items():
                conn.putheader(k, v)
            if method == "POST":
                conn.putheader("Content-Length", "0")
            conn.endheaders()
            resp = conn.getresponse()
            raw = resp.read().decode("utf-8")
            return resp.status, json.loads(raw) if raw else {}
        finally:
            conn.close()

    def test_post_refresh_accepts_loopback_same_origin_and_rejects_foreign_origin_or_host(self):
        # Valid loopback same-origin requests succeed.
        for host_hdr, origin_hdr in [
            (f"127.0.0.1:{self.port}", f"http://127.0.0.1:{self.port}"),
            (f"localhost:{self.port}", f"http://localhost:{self.port}"),
            (f"[::1]:{self.port}", f"http://[::1]:{self.port}"),
        ]:
            status, body = self._request("POST", "/api/refresh", {"Host": host_hdr, "Origin": origin_hdr})
            self.assertEqual(status, 200, f"Expected 200 for Host={host_hdr} Origin={origin_hdr}: {body}")
            self.assertTrue(body.get("ok"))

        # Valid loopback Host with no Origin header succeeds.
        status, body = self._request("POST", "/api/refresh", {"Host": f"127.0.0.1:{self.port}"})
        self.assertEqual(status, 200)
        self.assertEqual(self.collector.refresh_calls, 4)

        # Foreign / mismatched / null Origin headers are rejected with 403 and do NOT trigger refresh.
        for bad_origin in [
            "https://evil.example",
            f"http://evil.example:{self.port}",
            "http://127.0.0.1:9999",
            f"https://127.0.0.1:{self.port}",
            "null",
            "",
        ]:
            status, _ = self._request(
                "POST",
                "/api/refresh",
                {"Host": f"127.0.0.1:{self.port}", "Origin": bad_origin},
            )
            self.assertEqual(status, 403, f"Expected 403 for Origin={bad_origin!r}")

        # Non-loopback Host headers (DNS rebinding) are rejected with 403 on both POST and GET.
        for bad_host in [
            f"evil.example:{self.port}",
            "localhost.evil.example",
            "127.0.0.1.evil.example:8788",
            "192.168.1.50:8788",
        ]:
            st_post, _ = self._request("POST", "/api/refresh", {"Host": bad_host})
            self.assertEqual(st_post, 403, f"Expected 403 on POST for Host={bad_host!r}")
            st_get, _ = self._request("GET", "/api/health", {"Host": bad_host})
            self.assertEqual(st_get, 403, f"Expected 403 on GET for Host={bad_host!r}")

        # Valid loopback GET /api/health succeeds and rejected POSTs never invoked refresh.
        st_ok, health = self._request("GET", "/api/health", {"Host": f"127.0.0.1:{self.port}"})
        self.assertEqual(st_ok, 200)
        self.assertTrue(health.get("ok"))
        self.assertEqual(self.collector.refresh_calls, 4)

    def test_watchdog_atomic_write_leaves_no_temp_files(self):
        with tempfile.TemporaryDirectory() as td:
            state_path = Path(td) / "z17_gui_watchdog.json"
            with mock.patch.object(dash_watchdog, "WATCHDOG_STATE_FILE", state_path):
                dash_watchdog._write_watchdog_state(
                    host="127.0.0.1",
                    port=8788,
                    server_pid=12345,
                    restarts=0,
                    status="running",
                    started_at_utc="2026-01-01T00:00:00Z",
                )
                dash_watchdog._write_watchdog_state(
                    host="127.0.0.1",
                    port=8788,
                    server_pid=12346,
                    restarts=1,
                    status="healthy",
                    started_at_utc="2026-01-01T00:00:00Z",
                )
            self.assertTrue(state_path.exists())
            data = json.loads(state_path.read_text(encoding="utf-8"))
            self.assertEqual(data["status"], "healthy")
            self.assertEqual(data["server_pid"], 12346)
            self.assertEqual(data["restarts"], 1)
            self.assertEqual(data["url"], "http://127.0.0.1:8788")
            leftover_tmps = [p.name for p in Path(td).iterdir() if p.suffix == ".tmp"]
            self.assertEqual(leftover_tmps, [])

            # Verify temp file is cleaned up if os.replace fails.
            with mock.patch.object(dash_watchdog.os, "replace", side_effect=OSError("simulated replace error")):
                with self.assertRaises(OSError):
                    dash_watchdog._atomic_write_json(state_path, {"status": "failed"})
            leftover_tmps_after_err = [p.name for p in Path(td).iterdir() if p.suffix == ".tmp"]
            self.assertEqual(leftover_tmps_after_err, [])

    def test_app_js_safe_https_url_guard_and_workflow_gitignore_hardening(self):
        app_js = (REPO_ROOT / "dashboard" / "static" / "app.js").read_text(encoding="utf-8")
        self.assertIn("function safeHttpsUrl(", app_js)
        # Every rendered href attribute must go through safeHttpsUrl (jobUrl / runnerUrl / rgRunnerUrl).
        hrefs = re.findall(r'href="([^"]+)"', app_js)
        self.assertGreaterEqual(len(hrefs), 3)
        for h in hrefs:
            self.assertIn("escHtml(", h)
            self.assertNotIn("j.html_url", h)
            self.assertNotIn("r.runner_url", h)
            self.assertNotIn("rg.runner_url", h)

        node_bin = shutil.which("node")
        if node_bin:
            m = re.search(r"function safeHttpsUrl\(val\)\s*\{[\s\S]*?\n  \}", app_js)
            self.assertIsNotNone(m)
            js_test = (
                m.group(0)
                + "\n"
                + "const assert = require('assert');\n"
                + "assert.strictEqual(safeHttpsUrl('https://github.com/Owlshour/outland-z17-builder/actions/runs/1'), 'https://github.com/Owlshour/outland-z17-builder/actions/runs/1');\n"
                + "assert.strictEqual(safeHttpsUrl('javascript:alert(1)'), null);\n"
                + "assert.strictEqual(safeHttpsUrl('http://github.com/a'), null);\n"
                + "assert.strictEqual(safeHttpsUrl('data:text/html,<script>alert(1)</script>'), null);\n"
                + "assert.strictEqual(safeHttpsUrl('//evil.example/x'), null);\n"
                + "assert.strictEqual(safeHttpsUrl(''), null);\n"
                + "assert.strictEqual(safeHttpsUrl(null), null);\n"
            )
            proc = subprocess.run([node_bin, "-e", js_test], capture_output=True, text=True)
            self.assertEqual(proc.returncode, 0, proc.stderr)

        # Verify both GitHub workflows enforce per-state concurrency and set -euo pipefail.
        for wf_name in ("build-z17.yml", "build-z17-parts.yml"):
            wf_txt = (REPO_ROOT / ".github" / "workflows" / wf_name).read_text(encoding="utf-8")
            self.assertIn("group: z17-${{ inputs.state }}", wf_txt, wf_name)
            self.assertNotIn("group: z17-${{ inputs.state }}-${{ inputs.regions", wf_txt, wf_name)
            self.assertIn("cancel-in-progress: false", wf_txt, wf_name)
            self.assertIn("set -euo pipefail", wf_txt, wf_name)

        # Verify hardened .gitignore patterns.
        gi_lines = {
            line.strip()
            for line in (REPO_ROOT / ".gitignore").read_text(encoding="utf-8").splitlines()
            if line.strip() and not line.strip().startswith("#")
        }
        for pat in (
            "*.key",
            "*.pem",
            "*.p8",
            "*.pmtiles",
            "*.tmp",
            "*.log",
            ".pytest_cache/",
            "*credentials*.json",
            "*service*account*.json",
        ):
            self.assertIn(pat, gi_lines)


if __name__ == "__main__":
    unittest.main()
