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

"""Qualify reduced prerelease bundles and historical full-build recovery."""

import json
import os
import subprocess
import sys
import tempfile
import unittest
from pathlib import Path
from unittest import mock

import build_release_payload as payload
from recover_release_payload import recover_payload
from release_channels import build_release_spec, load_policy
from release_lines import resolve_tag
from release_platforms import load_policy as platform_policy, select_profile
from release_profiles import (
    expected_runtime_names,
    products_for_profile,
    profile_outputs,
)
from test_release_scope_materialization import workflow_step
from verify_release_ledger import verify_payload

ROOT = Path(__file__).resolve().parents[2]
TAG = "v0.3.8-rc.1"
VERSION = TAG.removeprefix("v")
COMMIT = "a" * 40
CONTROLLER = "b" * 40


class ReleaseProfileTests(unittest.TestCase):
    def spec(self, profile="prerelease", tag=TAG):
        return build_release_spec(
            tag,
            "auto",
            COMMIT,
            CONTROLLER,
            release_line="0.3",
            source_ref=resolve_tag(tag).source_ref,
            source_ref_head=COMMIT,
            build_contract_schema=7,
            build_profile=profile,
        ).document()

    def test_profile_targets_and_products(self):
        policy = platform_policy()
        self.assertEqual(len(select_profile(policy, "full")["platforms"]), 5)
        selected = select_profile(policy, "prerelease")["platforms"]
        self.assertEqual(
            {p["id"] for p in selected},
            {
                "linux-x64-gnu",
                "linux-arm64-gnu",
                "darwin-arm64",
            },
        )
        self.assertEqual(products_for_profile(7, "prerelease"), ("server",))
        self.assertEqual(products_for_profile(7, None), ("server", "embedded"))
        with self.assertRaises(SystemExit):
            select_profile({**policy, "platforms": selected[:-1]}, "prerelease")
        for profile in ("unknown", "", False):
            with self.subTest(profile=profile), self.assertRaises(SystemExit):
                products_for_profile(7, profile)

    def test_full_and_reduced_build_outputs(self):
        self.assertEqual(
            profile_outputs(7, "prerelease"),
            {
                "build_profile": "prerelease",
                "runtime_products": '["server"]',
                "build_cli_snapshot": "false",
                "embedded_zig_source": "false",
            },
        )
        for channel in load_policy()["channels"].values():
            profile = "prerelease" if channel["tag_kind"] == "prerelease" else "full"
            outputs = profile_outputs(7, profile)
            self.assertEqual(
                outputs["build_cli_snapshot"],
                str(channel["tag_kind"] != "prerelease").lower(),
            )
        self.assertEqual(len(expected_runtime_names(VERSION, 7, "full")), 11)

    def test_specs_record_profile_without_reinterpreting_historical_rcs(self):
        with tempfile.TemporaryDirectory() as directory:
            path = Path(directory) / "request.json"
            for profile in (None, "full", "prerelease"):
                document = self.spec(profile)
                path.write_text(json.dumps(document))
                self.assertEqual(
                    payload.verify_release_spec(path, TAG, COMMIT), document
                )
                self.assertEqual("build_profile" in document, profile is not None)
            document["build_profile"] = "unknown"
            path.write_text(json.dumps(document))
            with self.assertRaises(SystemExit):
                payload.verify_release_spec(path, TAG, COMMIT)
        with self.assertRaisesRegex(SystemExit, "prerelease channel"):
            self.spec("prerelease", tag="v0.3.8")

    def fixture(self, root):
        archives, source, output = (
            root / p for p in ("archives", "source", "dist/release-payload")
        )
        archives.mkdir()
        source.mkdir()
        for name in expected_runtime_names(VERSION, 7, "prerelease"):
            (archives / name).write_bytes(name.encode())
        artifacts = []
        for name in ("install.sh", "openapi.yaml"):
            path = source / name
            path.write_text(name)
            artifacts.append(
                {
                    "name": name,
                    "size": path.stat().st_size,
                    "sha256": payload.sha256(path),
                }
            )
        (source / "source-snapshot.json").write_text(
            json.dumps(
                {
                    "schema_version": 1,
                    "commit": COMMIT,
                    "artifacts": artifacts,
                }
            )
        )
        spec = root / "request.json"
        spec.write_text(json.dumps(self.spec()))
        args = [
            "build_release_payload.py",
            "--tag",
            TAG,
            "--commit",
            COMMIT,
            "--archive-dir",
            str(archives),
            "--source-dir",
            str(source),
            "--release-spec",
            str(spec),
            "--promotion-controller-commit",
            CONTROLLER,
            "--out-dir",
            str(output),
        ]
        with (
            mock.patch.object(sys, "argv", args),
            mock.patch.dict(os.environ, SOURCE_DATE_EPOCH="1234567890"),
        ):
            self.assertEqual(payload.main(), 0)
        return output, output / "artifacts.json"

    def test_reduced_bundle_sealing_scope_materialization_and_recovery(self):
        with tempfile.TemporaryDirectory() as directory:
            root = Path(directory)
            source, ledger = self.fixture(root)
            document = json.loads(ledger.read_text())
            self.assertEqual(document["build_profile"], "prerelease")
            self.assertEqual(document["registry_versions"]["npm"], VERSION)
            self.assertFalse(any(a["scope"] == "cli" for a in document["artifacts"]))
            checksum = payload.sha256(ledger)
            verify_payload(ledger, source, TAG, COMMIT, checksum)
            (root / "scripts").symlink_to(ROOT / "scripts", target_is_directory=True)
            (root / "bin").mkdir()
            (root / "bin/python").symlink_to(sys.executable)
            result = subprocess.run(
                ["bash", "-c", workflow_step()],
                cwd=root,
                env={
                    **os.environ,
                    "PATH": str(root / "bin") + os.pathsep + os.environ["PATH"],
                    "RELEASE_TAG": TAG,
                    "RELEASE_VERSION": VERSION,
                    "RELEASE_COMMIT": COMMIT,
                    "LEDGER_SHA256": checksum,
                },
                capture_output=True,
                text=True,
            )
            self.assertEqual(result.returncode, 0, result.stdout + result.stderr)
            self.assertEqual(
                {p.name for p in (root / "dist/release-runtime").iterdir()},
                expected_runtime_names(VERSION, 7, "prerelease"),
            )
            self.assertFalse(list((root / "dist/verified-cli-snapshot").iterdir()))

            class Reader:
                def read(self, name):
                    return (source / name).read_bytes()

                def list_names(self):
                    return {p.name for p in source.iterdir()}

            restored = root / "recovered"
            recover_payload([("fixture", Reader)], restored, TAG, COMMIT, checksum)
            self.assertEqual(
                (restored / "artifacts.json").read_bytes(), ledger.read_bytes()
            )

    def test_profile_rejects_missing_extra_and_embedded_archives(self):
        for corruption in ("missing", "musl", "embedded"):
            with (
                self.subTest(corruption=corruption),
                tempfile.TemporaryDirectory() as directory,
            ):
                root = Path(directory)
                source, ledger = self.fixture(root)
                archives = root / "archives"
                if corruption == "missing":
                    name = next(iter(expected_runtime_names(VERSION, 7, "prerelease")))
                    (archives / name).unlink()
                else:
                    name = (
                        f"antfly_{VERSION}_Linux_x86_64.tar.gz"
                        if corruption == "musl"
                        else f"antfly-embedded_{VERSION}_Darwin_arm64.tar.gz"
                    )
                    (archives / name).write_bytes(b"unexpected")
                with self.assertRaisesRegex(SystemExit, "archive set mismatch"):
                    payload.collect_runtime_archives(archives, 7, "prerelease", VERSION)
                document = json.loads(ledger.read_text())
                if corruption == "missing":
                    document["artifacts"] = [
                        a for a in document["artifacts"] if a["name"] != name
                    ]
                else:
                    document["artifacts"].append(
                        {"name": name, "kind": "runtime-archive", "scope": "runtime"}
                    )
                ledger.write_text(json.dumps(document))
                with self.assertRaisesRegex(SystemExit, "build profile"):
                    verify_payload(ledger, source, TAG, COMMIT, payload.sha256(ledger))

    def test_reduced_profile_rejects_cli_entries_in_a_resealed_ledger(self):
        with tempfile.TemporaryDirectory() as directory:
            source, ledger = self.fixture(Path(directory))
            document = json.loads(ledger.read_text())
            document["artifacts"].append(
                {
                    "name": "unexpected.tgz",
                    "kind": "npm-package",
                    "scope": "cli",
                }
            )
            ledger.write_text(json.dumps(document))
            with self.assertRaisesRegex(SystemExit, "CLI scope"):
                verify_payload(ledger, source, TAG, COMMIT, payload.sha256(ledger))

    def test_ledger_rejects_explicit_null_or_unknown_profiles(self):
        with tempfile.TemporaryDirectory() as directory:
            source, ledger = self.fixture(Path(directory))
            document = json.loads(ledger.read_text())
            for profile in (None, "unknown", False):
                document["build_profile"] = profile
                ledger.write_text(json.dumps(document))
                with (
                    self.subTest(profile=profile),
                    self.assertRaisesRegex(SystemExit, "invalid build profile"),
                ):
                    verify_payload(ledger, source, TAG, COMMIT, payload.sha256(ledger))

    def test_real_payload_handoff_omits_package_snapshot_inputs(self):
        from test_source_artifact_handoffs import PROMOTION, script, step

        with tempfile.TemporaryDirectory() as directory:
            root = Path(directory)
            (root / "bin").mkdir()
            calls = root / "calls.jsonl"
            stub = root / "bin/python"
            stub.write_text(
                f"#!{sys.executable}\n"
                "import json, os, sys\n"
                "with open(os.environ['CALLS'], 'a') as output:\n"
                "    output.write(json.dumps(sys.argv[1:]) + '\\n')\n"
            )
            stub.chmod(0o755)
            result = subprocess.run(
                [
                    "bash",
                    "-eu",
                    "-c",
                    script(
                        step(PROMOTION, "Build the schema-versioned release payload")
                    ),
                ],
                cwd=root,
                capture_output=True,
                text=True,
                env={
                    **os.environ,
                    "PATH": str(root / "bin") + os.pathsep + os.environ["PATH"],
                    "CALLS": str(calls),
                    "BUILD_CLI_SNAPSHOT": "false",
                    "EMBEDDED_ZIG_SOURCE": "false",
                    "RELEASE_TAG": TAG,
                    "RELEASE_VERSION": VERSION,
                    "RELEASE_COMMIT": COMMIT,
                    "PROMOTION_CONTROLLER_COMMIT": CONTROLLER,
                },
            )
            self.assertEqual(result.returncode, 0, result.stdout + result.stderr)
            arguments = [json.loads(line) for line in calls.read_text().splitlines()]
            self.assertEqual(len(arguments), 1)
            self.assertEqual(
                arguments[0][0], "scripts/release/build_release_payload.py"
            )
            self.assertNotIn("--extra-dir", arguments[0])
            self.assertNotIn("--embedded-source-dir", arguments[0])


if __name__ == "__main__":
    unittest.main()
