# Copyright 2026 Antfly, Inc.
# SPDX-License-Identifier: Apache-2.0
#
# Licensed under the Apache License, Version 2.0 (the "License");
# you may not use this file except in compliance with the License.
# You may obtain a copy of the License at
#
#     http://www.apache.org/licenses/LICENSE-2.0
#
# Unless required by applicable law or agreed to in writing, software
# distributed under the License is distributed on an "AS IS" BASIS,
# WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
# See the License for the specific language governing permissions and
# limitations under the License.

# /// script
# requires-python = ">=3.11"
# dependencies = ["pyarrow>=18,<24", "google-cloud-storage>=3,<4"]
# ///
import gzip
import hashlib
import json
import tempfile
import unittest
from pathlib import Path
from unittest.mock import Mock, patch

try:
    import pyarrow.parquet as pq
    from google.api_core.exceptions import NotFound
except ModuleNotFoundError as exc:
    raise unittest.SkipTest(
        "Run uv run test_release_data.py with inline dependencies"
    ) from exc
from release_data import audit, build, copy_inventory, publish, sha, withdraw, write


class TestRelease(unittest.TestCase):
    def setUp(self):
        self.tmp = tempfile.TemporaryDirectory()
        self.addCleanup(self.tmp.cleanup)
        self.root = Path(self.tmp.name)
        self.config = {"release": "2026-12-18.1", "notes": "Fixture", "collections": []}
        for media in ("pdf", "transcription", "images"):
            spool = self.root / media
            spool.mkdir()
            key = hashlib.sha256(media.encode()).hexdigest()
            self.config["collections"].append(
                {
                    "collection": media,
                    "publication": key,
                    "bucket": "private",
                    "spool": spool,
                }
            )
            write(spool / "inventory.jsonl", key)
            write(
                spool / "complete.json",
                {
                    "publication": key,
                    "inventory": sha(spool / "inventory.jsonl"),
                    "records": 1,
                    "profile": media,
                    "artifact": "document_units_v1",
                    "at": "2026-12-18",
                },
            )
            row = {
                "id": media,
                "ordinal": 1,
                "page": 1,
                "generation": 2**60,
                "text": "café",
                "model": "reader",
                "revision": "abc",
                "quality": "accepted",
                "verified": False,
                "start_ms": None,
                "end_ms": None,
                "timing": "",
                "correction": "confirmed" if media == "pdf" else "",
                "secret": "private",
            }
            path = spool / (key + ".jsonl")
            path.write_text(json.dumps(row) + "\n")
            write(
                spool / (key + ".json"),
                {
                    "id": media,
                    "version": key + ":1",
                    "generation": row["generation"],
                    "digest": sha(path),
                    "original": f"gs://private/objects/sha256/{key}.pdf?generation=1",
                    "qualification": {
                        "page_quality": {"needs_review": 0},
                        "ocr_failed": 0,
                        "pages": 1,
                        "transcript_segments": 0,
                        "grounded_blocks": 0,
                        "records": 1,
                        "units": 1,
                        "incomplete_units": 0,
                    },
                },
            )

    def test_files(self):
        digest = build(self.config, self.root)
        root = self.root / self.config["release"]
        self.assertEqual(digest, sha(root / "approval.json"))
        files = root / "files"
        manifest = json.loads((files / "manifest.json").read_text())
        self.assertEqual(len(manifest["coverage"]["collections"]), 3)
        for entry in manifest["files"]:
            p = files / entry["name"]
            self.assertEqual(sha(p), entry["sha256"])
            if p.suffix == ".parquet":
                data = pq.read_table(p).to_pylist()
                with gzip.open(p.with_suffix(".jsonl.gz")) as f:
                    self.assertEqual(data, [json.loads(line) for line in f])
                self.assertNotIn("private", json.dumps(data))
        with self.assertRaises(ValueError):
            build(self.config, self.root)

    def test_generated_description_export(self):
        item = self.config["collections"][0]
        spool, key = item["spool"], item["publication"]
        path = spool / "complete.json"
        meta = json.loads(path.read_text())
        meta.update(profile="captions", artifact="document_units_captions_v1")
        write(path, meta)
        path = spool / (key + ".jsonl")
        row = json.loads(path.read_text())
        row.update(
            generated=True,
            caption_method="visual_page_description",
            correction="",
            regions=[{"bbox": [1, 2, 3, 4], "span": [0, 5]}],
        )
        path.write_text(json.dumps(row) + "\n")
        receipt = spool / (key + ".json")
        rec = json.loads(receipt.read_text())
        rec["digest"] = sha(path)
        rec["qualification"]["captioned_pages"] = 1
        write(receipt, rec)
        build(self.config, self.root)
        files = self.root / self.config["release"] / "files"
        result = pq.read_table(next(files.glob("pdf-units-*.parquet"))).to_pylist()[0]
        schemas = json.loads((files / "schema.json").read_text())
        self.assertIn("regions_json", schemas["caption_units"])
        self.assertNotIn("regions_json", schemas["units"])
        self.assertTrue(result["generated"])
        self.assertEqual(result["caption_method"], "visual_page_description")
        self.assertEqual(json.loads(result["regions_json"]), row["regions"])

    def test_interrupted_catalog_commit_and_resume(self):
        digest = build(self.config, self.root)
        release = self.config["release"]
        root = self.root / release
        objects = {}
        interrupted = True

        class Blob:
            generation = 0

            def __init__(self, name):
                self.name = name

            def exists(self):
                return self.generation != 0

            def reload(self):
                if not self.exists():
                    raise NotFound(self.name)

            def download_as_bytes(self, if_generation_match=None):
                if if_generation_match not in (None, self.generation):
                    raise AssertionError("wrong generation")
                return self.body

            def upload_from_string(self, body, if_generation_match, **kwargs):
                if if_generation_match != self.generation:
                    raise AssertionError("unconditional overwrite")
                if self.name == "releases.json" and interrupted:
                    raise InterruptedError()
                self.body = body if isinstance(body, bytes) else body.encode()
                self.size = len(self.body)
                self.generation += 1

        with (
            patch("google.cloud.storage.Client") as client,
            patch("release_data.copy_inventory"),
        ):
            bucket = client.return_value.bucket.return_value
            bucket.blob.side_effect = lambda name: objects.setdefault(name, Blob(name))
            bucket.get_blob.side_effect = objects.get
            with self.assertRaises(InterruptedError):
                publish(root, "release", digest)
            catalog = objects["releases.json"]
            self.assertFalse(catalog.exists())
            for path in (root / "files").iterdir():
                obj = objects[f"releases/{release}/{path.name}"]
                self.assertEqual(obj.body, path.read_bytes())
                self.assertEqual(obj.metadata["sha256"], sha(path))
            interrupted = False
            publish(root, "release", digest)
            self.assertEqual(json.loads(catalog.body)["latest"], release)
            withdraw(bucket, release, catalog.generation)
            generation = catalog.generation
            withdraw(bucket, release, generation)
            self.assertEqual(generation, catalog.generation)
            with self.assertRaisesRegex(ValueError, "unknown release"):
                withdraw(bucket, "2026-12-18.2", generation)
            with self.assertRaisesRegex(ValueError, "stale or duplicate"):
                publish(root, "release", digest)

    def test_resume_rejects_other_approval(self):
        digest = build(self.config, self.root)
        with patch("google.cloud.storage.Client") as client:
            destination = client.return_value.bucket.return_value
            catalog, lock = Mock(), Mock()
            destination.blob.side_effect = [catalog, lock]
            catalog.download_as_bytes.return_value = b'{"releases":[]}'
            lock.download_as_bytes.return_value = b"other"
            with self.assertRaisesRegex(ValueError, "release approval changed"):
                publish(self.root / self.config["release"], "release", digest)
            catalog.upload_from_string.assert_not_called()

    def test_withdraw_and_audit(self):
        dest = Mock()
        blob = dest.blob.return_value
        blob.download_as_bytes.return_value = (
            b'{"releases":["2026-12-18.1","2026-12-17.1"]}'
        )
        withdraw(dest, self.config["release"], 7)
        args, kwargs = blob.upload_from_string.call_args
        self.assertEqual(kwargs["if_generation_match"], 7)
        self.assertEqual(json.loads(args[0])["latest"], "2026-12-17.1")
        path = self.root / "audit.json"
        row = {
            "collection": "pdf",
            "publication": "a" * 64,
            "artifact": "document_units_v1",
            "qualified_records": 8,
            "unverified_records": 2,
            "published_records": 10,
        }
        report = {"at": "2026-12-18T12:00:00Z", "collections": [row]}
        write(path, report)
        audit(dest, path, sha(path), 5)
        blob.upload_from_string.assert_called_with(
            path.read_bytes(), content_type="application/json", if_generation_match=5
        )
        row["published_records"] = 11
        write(path, report)
        with self.assertRaises(ValueError):
            audit(dest, path, sha(path), 6)

    def test_busy_spool(self):
        (self.root / "pdf" / ".lock").mkdir()
        with self.assertRaises(FileExistsError):
            build(self.config, self.root)
        self.assertTrue((self.root / "pdf" / ".lock").exists())

    def test_pinned_rewrite(self):
        client, dest = Mock(), Mock()
        source = client.bucket.return_value.blob.return_value
        source.size = 9
        source.crc32c = "CRC"
        dest.get_blob.return_value = None
        copy, marker = Mock(size=9, crc32c="CRC"), Mock()
        copy.rewrite.side_effect = [("next", 4, 9), (None, 9, 9)]
        dest.blob.side_effect = [copy, marker]
        url = json.dumps(
            "gs://private/objects/sha256/" + "a" * 64 + ".pdf?generation=45"
        )
        copy_inventory(client, dest, "2026-12-18.1", [url, url])
        copy.rewrite.assert_called_with(
            source, token="next", if_generation_match=0, if_source_generation_match=45
        )
        marker.upload_from_string.assert_called_once_with(b"", if_generation_match=0)

    def test_tampered_partition_stops_before_copy(self):
        digest = build(self.config, self.root)
        root = self.root / self.config["release"]
        next((root / "files").glob("*.parquet")).write_bytes(b"changed")
        with (
            patch("google.cloud.storage.Client") as client,
            self.assertRaisesRegex(ValueError, "changed file"),
        ):
            publish(root, "release", digest)
        client.assert_not_called()

    def test_incomplete(self):
        next((self.root / "pdf").glob("*.jsonl")).write_text("")
        with self.assertRaises(ValueError):
            build(self.config, self.root)
        self.assertFalse((self.root / self.config["release"]).exists())


if __name__ == "__main__":
    unittest.main()
