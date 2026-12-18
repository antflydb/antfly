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

import json
import tempfile
import unittest
from pathlib import Path
from types import SimpleNamespace
from unittest.mock import patch

from vdb_compare import compare, inserted
from vdb_scale import parse_args
from vdb_snapshot import clone, fingerprint, load_seed, restore_seed, volume


class SnapshotTests(unittest.TestCase):
    def setUp(self):
        temp = tempfile.TemporaryDirectory()
        self.addCleanup(temp.cleanup)
        self.root = Path(temp.name)
        self.src = self.root / "src"
        self.dst = self.root / "dst"
        self.src.mkdir()
        self.dst.mkdir()
        (self.src / "db").mkdir()
        self.file = self.src / "db" / "leaf"
        self.file.write_bytes(b"payload")
        self.space = patch(
            "vdb_snapshot.shutil.disk_usage",
            return_value=SimpleNamespace(free=30 * 2**30),
        )
        self.space.start()
        self.addCleanup(self.space.stop)

    def test_verify_seed_detects_same_size_drift(self):
        from vdb_snapshot import verify_seed

        def corrupt(*args):
            self.file.write_bytes(b"changed")

        with (
            patch("vdb_snapshot.os.fsync") as flush,
            patch("vdb_snapshot.os.POSIX_FADV_DONTNEED", 4, create=True),
            patch("vdb_snapshot.os.posix_fadvise", side_effect=corrupt, create=True),
            self.assertRaisesRegex(ValueError, "unstable snapshot source"),
        ):
            verify_seed(self.src)
        flush.assert_called_once()

    def test_verify_seed_preserves_identity(self):
        from vdb_snapshot import verify_seed

        with (
            patch("vdb_snapshot.os.POSIX_FADV_DONTNEED", 4, create=True),
            patch("vdb_snapshot.os.posix_fadvise", create=True) as release,
        ):
            self.assertEqual(verify_seed(self.src), fingerprint(self.src))
        release.assert_called_once()

    def test_copy_checked_after_release(self):
        expected = fingerprint(self.src)

        def corrupt(stream):
            Path(stream.name).write_bytes(b"changed")

        with (
            patch("vdb_snapshot.flush_and_release", side_effect=corrupt),
            self.assertRaisesRegex(ValueError, "copy mismatch"),
        ):
            clone(self.src, self.dst, expected, cold_read=True)
        self.assertEqual(fingerprint(self.src), expected)

    def test_independent_copy(self):
        expected = fingerprint(self.src)
        clone(self.src, self.dst, expected)
        self.assertEqual(fingerprint(self.dst), expected)
        (self.dst / "db" / "leaf").write_bytes(b"mutation")
        self.assertEqual(fingerprint(self.src), expected)
        with self.assertRaisesRegex(ValueError, "empty"):
            clone(self.src, self.dst, expected)

    def test_corruption(self):
        expected = fingerprint(self.src)
        self.file.write_bytes(b"changed")
        with self.assertRaisesRegex(ValueError, "source drift"):
            clone(self.src, self.dst, expected)

    def test_copy_corruption_does_not_implicate_seed(self):
        expected = fingerprint(self.src)

        def bad_copy(source, destination, **kwargs):
            (destination / "db").mkdir()
            (destination / "db" / "leaf").write_bytes(b"changed")

        with (
            patch("vdb_snapshot.shutil.copytree", side_effect=bad_copy),
            self.assertRaisesRegex(ValueError, "copy mismatch"),
        ):
            clone(self.src, self.dst, expected)
        self.assertEqual(fingerprint(self.src), expected)

    def test_space(self):
        with (
            patch(
                "vdb_snapshot.shutil.disk_usage",
                return_value=SimpleNamespace(free=18 * 2**30),
            ),
            self.assertRaises(OSError),
        ):
            clone(self.src, self.dst, fingerprint(self.src))
        self.assertFalse(any(self.dst.iterdir()))

    def test_helper_passes_script_and_mounts_seed_read_only(self):
        from vdb_snapshot import helper

        with patch("vdb_snapshot.subprocess.check_output", return_value=b"{}") as call:
            helper("source", "target", {"bytes": 1, "sha256": "abc"})
        args = call.call_args.args[0]
        self.assertIn("-i", args)
        self.assertIn("type=volume,src=source,dst=/source,readonly", args)
        self.assertIn("type=volume,src=target,dst=/target", args)
        self.assertIn(b"def clone(", call.call_args.kwargs["input"])

    def test_no_live_snapshot(self):
        for state, code in (("running", 0), ("exited", 137)):
            data = [{"State": {"Status": state, "ExitCode": code}}]
            with (
                patch(
                    "vdb_snapshot.subprocess.check_output",
                    return_value=json.dumps(data),
                ),
                self.assertRaises(ValueError),
            ):
                volume("af-scale-" + "a" * 12, "exited")

    def test_wrong_manifest_and_bad_id_map(self):
        seed = {
            "rows": 1000000,
            "preload": 65536,
            "version": 1,
            "input_manifest_sha256": "abc",
            "ids_sha256": "bad",
        }
        (self.root / "seed.json").write_text(json.dumps(seed))
        with self.assertRaisesRegex(ValueError, "incompatible"):
            load_seed(self.root, 65536, "wrong")
        (self.root / "ids.bin").write_bytes(b"123")
        with self.assertRaisesRegex(ValueError, "ID mismatch"):
            restore_seed(self.root, seed, "trial", 3)

    def test_seeded_schedule(self):
        args = parse_args(
            [
                "--dataset",
                "a",
                "--binary",
                "b",
                "--output",
                "c",
                "--rows",
                "1250000",
                "--prefix-oracle",
                "d",
                "--snapshot",
                "e",
                "--arm",
                "shipping",
            ]
        )
        r = {"rows": args.rows, "initial_rows": 1000000, "seed_sha256": "a"}
        self.assertEqual(inserted(r), 250000)
        with self.assertRaisesRegex(ValueError, "unmatched seed"):
            compare(
                {
                    "shipping": (r, {}),
                    "candidate": (r, {}),
                    "incremental": ({**r, "seed_sha256": "b"}, {}),
                }
            )
        with self.assertRaisesRegex(ValueError, "invalid seed"):
            inserted({**r, "initial_rows": 999999})
