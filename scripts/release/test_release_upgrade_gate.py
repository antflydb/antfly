#!/usr/bin/env python3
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

"""Execute the release upgrade gate with tiny archives and a stand-in harness."""

import hashlib
import io
import os
import subprocess
import tarfile
import tempfile
import textwrap
import unittest
from pathlib import Path

ROOT = Path(__file__).resolve().parents[2]
WORKFLOW = (ROOT / ".github/workflows/antfly-artifact-build.yml").read_text()
STEP = WORKFLOW.split(
    "      - name: Qualify in-place upgrade from released v0.3.0 data\n", 1
)[1].split("      - name:", 1)[0]
SCRIPT = textwrap.dedent(STEP.split("        run: |\n", 1)[1])
PIN = "3ac909e8a4ba5dee9187a1a427e86d347eb9d18861e68ce3a611dffa03bfeedb"


class ReleaseUpgradeGateTests(unittest.TestCase):
    def run_gate(self, *, corrupt=False, harness_exit=0):
        with tempfile.TemporaryDirectory() as directory:
            root = Path(directory)
            archive = root / "old.tar.gz"

            def pack(path, data):
                path.parent.mkdir(parents=True, exist_ok=True)
                with tarfile.open(path, "w:gz") as tar:
                    entry = tarfile.TarInfo("antfly")
                    entry.size = len(data)
                    tar.addfile(entry, io.BytesIO(data))

            pack(archive, b"released-v030")
            digest = hashlib.sha256(archive.read_bytes()).hexdigest()
            if corrupt:
                archive.write_bytes(b"corrupt download")
            pack(
                root
                / "dist/release-archives/antfly_0.4.0-rc.1_Linux_x86_64_gnu.tar.gz",
                b"candidate-rc1",
            )
            commands = root / "commands"
            commands.mkdir()
            curl = commands / "curl"
            curl.write_text('#!/bin/bash\nset -eu\ncp "$FIXTURE_ARCHIVE" "${@: -1}"\n')
            curl.chmod(0o755)
            harness = root / "scripts/ci/qualify-v03-server-upgrade.py"
            harness.parent.mkdir(parents=True)
            harness.write_text(
                textwrap.dedent("""\
                import argparse
                from pathlib import Path
                p = argparse.ArgumentParser()
                p.add_argument('--lite-only', action='store_true')
                p.add_argument('--old-bin', required=True)
                p.add_argument('--new-bin', required=True, type=Path)
                p.add_argument('--work-dir', required=True, type=Path)
                args = p.parse_args()
                release, old = args.old_bin.split('=', 1)
                assert release == 'v0.3.0'
                assert Path(old).read_bytes() == b'released-v030'
                assert args.new_bin.read_bytes() == b'candidate-rc1'
                assert args.lite_only == (args.work_dir.name == 'lite')
                args.work_dir.mkdir(parents=True)
                (args.work_dir / 'called').write_text('verified')
                """)
                + f"raise SystemExit({harness_exit})\n"
            )
            result = subprocess.run(
                ["bash", "-c", SCRIPT.replace(PIN, digest)],
                cwd=root,
                env={
                    **os.environ,
                    "PATH": f"{commands}:{os.environ['PATH']}",
                    "RUNNER_TEMP": str(root / "runner temp"),
                    "RELEASE_TAG": "v0.4.0-rc.1",
                    "FIXTURE_ARCHIVE": str(archive),
                },
                capture_output=True,
                text=True,
            )
            called = (root / "runner temp/v03-upgrade/evidence/called").exists()
            if result.returncode == 0:
                self.assertTrue(
                    (root / "runner temp/v03-upgrade/evidence/lite/called").exists()
                )
            return result, called

    def test_built_archive_reaches_official_harness(self):
        result, called = self.run_gate()
        self.assertEqual(result.returncode, 0, result.stderr)
        self.assertTrue(called)

    def test_corrupt_download_stops_before_harness(self):
        result, called = self.run_gate(corrupt=True)
        self.assertNotEqual(result.returncode, 0)
        self.assertFalse(called)

    def test_harness_failure_fails_release_gate(self):
        result, called = self.run_gate(harness_exit=17)
        self.assertEqual(result.returncode, 17, result.stderr)
        self.assertTrue(called)

    def test_gate_and_evidence_cover_v04_and_maintenance_releases(self):
        job = WORKFLOW.split("  test-linux-upgrade:\n", 1)[1].split(
            "\n  package-cli-artifacts:", 1
        )[0]
        self.assertIn("runs-on: ubuntu-latest", job)
        self.assertIn("name: antfly-zig-linux-amd64-gnu", job)
        self.assertIn(
            "    if: ${{ inputs.release_line == '0.3' || inputs.release_line == '0.4' "
            "|| inputs.release_line == 'nightly' }}",
            job,
        )
        self.assertIn(
            "      - name: Upload in-place upgrade evidence\n        if: ${{ always() }}",
            job,
        )

    def test_upgrade_is_required_before_recording_release(self):
        self.assertNotIn("continue-on-error", STEP)
        record = WORKFLOW.split("  release-request:\n", 1)[1]
        self.assertIn("      - test-linux-upgrade\n", record)


if __name__ == "__main__":
    unittest.main()
