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

"""Tests for immutable release storage and the unified release ledger."""

from __future__ import annotations

import hashlib
import importlib.util
import io
import json
import os
import shutil
import subprocess
import textwrap
import sys
import tempfile
import unittest
import urllib.error
from datetime import datetime, timedelta, timezone
from pathlib import Path
from unittest import mock

RELEASE_DIR = Path(__file__).resolve().parent
COMMIT = "0123456789abcdef0123456789abcdef01234567"
SOURCE_HEAD = "1" * 40
sys.path.insert(0, str(RELEASE_DIR))


def load_module(name: str, filename: str):
    path = RELEASE_DIR / filename
    spec = importlib.util.spec_from_file_location(name, path)
    if spec is None or spec.loader is None:
        raise RuntimeError(f"failed to load {path}")
    module = importlib.util.module_from_spec(spec)
    sys.modules[spec.name] = module
    spec.loader.exec_module(module)
    return module


class ReleasePromotionTests(unittest.TestCase):
    def test_qualification_builds_use_the_production_archive_invocation(self) -> None:
        root = RELEASE_DIR.parents[1]

        def invocation(name):
            text = (root / ".github/workflows" / name).read_text()
            checkout = text.split("          sparse-checkout: |\n", 1)[1].split(
                "          sparse-checkout-cone-mode:", 1
            )[0]
            for tool in (
                "build_zig_release_archive.sh",
                "stage_server_symbols.sh",
                "verify_native_archives.py",
            ):
                self.assertIn("scripts/packaging/" + tool, checkout)
            step = text.split(
                "      - name: Build source-declared runtime archives\n", 1
            )[1].split("\n      - ", 1)[0]
            controller = (
                "release-controller"
                if name == "antfly-artifact-build.yml"
                else ".ci-dependency-policy"
            )
            self.assertIn(f"path: {controller}\n", text)
            self.assertIn(f"CONTROLLER_ROOT: {controller}\n", step)
            self.assertIn("ANTFLY_RELEASE_SYMBOLS_DIR:", step)
            self.assertIn("PLATFORM: ${{ toJSON(matrix) }}", step)
            self.assertIn(".outputs.build_contract_schema }}", step)
            compiler = text.split("      - name: Install glibc-linked Zig\n", 1)[
                1
            ].split("\n      - ", 1)[0]
            self.assertIn("nix-build '<nixpkgs>' -A \"$ZIG_NIX_ATTRIBUTE\"", compiler)
            self.assertIn('echo "$zig_path/bin" >> "$GITHUB_PATH"', compiler)
            _, command = step.split("        run: |\n", 1)
            return command.strip()

        self.assertEqual(
            invocation("antfly-artifact-build.yml"),
            invocation("qualify-release-archives.yml"),
        )

    def test_release_qualification_matrix_selects_every_production_target(self) -> None:
        platforms = load_module("qualification_platforms_test", "release_platforms.py")
        policy = platforms.load_policy()
        selected = []
        for archive_os, count in (("Linux", 4), ("Darwin", 1)):
            result = subprocess.run(
                [
                    sys.executable,
                    str(RELEASE_DIR / "release_platforms.py"),
                    "github-matrix",
                    "--archive-os",
                    archive_os,
                ],
                check=True,
                capture_output=True,
                text=True,
            )
            matrix = json.loads(result.stdout)["include"]
            self.assertEqual(len(matrix), count)
            self.assertTrue(all(entry["archive_os"] == archive_os for entry in matrix))
            selected.extend(matrix)
        self.assertCountEqual(selected, platforms.github_matrix(policy)["include"])

    def test_platform_policy_rejects_invalid_optimization_modes(self) -> None:
        platforms = load_module(
            "release_platform_optimization_test", "release_platforms.py"
        )
        policy = platforms.load_policy()
        with tempfile.TemporaryDirectory() as directory:
            path = Path(directory) / "platforms.json"
            for mode in ("ReleaseFast", "FAST", "", "unknown"):
                with self.subTest(mode=mode):
                    policy["platforms"][0]["optimize"] = mode
                    path.write_text(json.dumps(policy))
                    with self.assertRaisesRegex(SystemExit, "invalid optimize mode"):
                        platforms.load_policy(path)

    def test_declared_source_contract_paths_exist_in_repository(self) -> None:
        contract = load_module(
            "validate_source_contract_paths_test", "validate_source_contract.py"
        )
        repo_root = RELEASE_DIR.parents[1]
        document = json.loads((RELEASE_DIR / "build-contract.json").read_text())

        self.assertEqual(
            set(document["required_source_paths"]), contract.APPLE_PROVIDER_PATHS
        )
        missing = [
            path
            for path in document["required_source_paths"]
            if not (repo_root / path).is_file()
        ]
        self.assertEqual(missing, [])

    def test_source_commit_must_declare_a_supported_build_contract(self) -> None:
        contract = load_module(
            "validate_source_contract_test", "validate_source_contract.py"
        )
        document = {
            "schema_version": 1,
            "required_source_paths": sorted(contract.LEGACY_REQUIRED_PATHS),
        }

        def read_object(_root: Path, _commit: str, path: str) -> bytes:
            if path == contract.CONTRACT_PATH:
                return json.dumps(document).encode()
            return b"present"

        with mock.patch.object(contract, "git_object", side_effect=read_object):
            self.assertEqual(contract.validate(RELEASE_DIR, COMMIT), 1)

        document["schema_version"] = 999
        with (
            mock.patch.object(contract, "git_object", side_effect=read_object),
            self.assertRaisesRegex(SystemExit, "unsupported release build contract"),
        ):
            contract.validate(RELEASE_DIR, COMMIT)

    def test_apache_source_contract_requires_products_and_package_inputs(self) -> None:
        contract = load_module(
            "validate_apache_source_contract_test", "validate_source_contract.py"
        )
        document = {
            "schema_version": 2,
            "runtime_products": ["server", "lite", "inference"],
            "required_source_paths": sorted(contract.SPLIT_REQUIRED_PATHS),
        }

        def read_object(_root: Path, _commit: str, path: str) -> bytes:
            return (
                json.dumps(document).encode()
                if path == contract.CONTRACT_PATH
                else b"present"
            )

        with mock.patch.object(contract, "git_object", side_effect=read_object):
            self.assertEqual(contract.validate(RELEASE_DIR, COMMIT), 2)
            document["runtime_products"] = ["server", "lite"]
            with self.assertRaisesRegex(SystemExit, "invalid runtime products"):
                contract.validate(RELEASE_DIR, COMMIT)
            document["runtime_products"] = ["server", "lite", "inference"]
            document["required_source_paths"].remove(
                "scripts/packaging/package_lite_release.py"
            )
            with self.assertRaisesRegex(SystemExit, "required builder inputs"):
                contract.validate(RELEASE_DIR, COMMIT)

    def test_combined_source_contract_requires_embedded_product_and_readme(
        self,
    ) -> None:
        contract = load_module(
            "combined_source_contract_test", "validate_source_contract.py"
        )
        document = json.loads((RELEASE_DIR / "build-contract.json").read_text())

        def read_object(_root: Path, _commit: str, path: str) -> bytes:
            return (
                json.dumps(document).encode()
                if path == contract.CONTRACT_PATH
                else b"present"
            )

        with mock.patch.object(contract, "git_object", side_effect=read_object):
            self.assertEqual(contract.validate(RELEASE_DIR, COMMIT), 7)
            document["runtime_products"] = ["server", "lite", "inference"]
            with self.assertRaisesRegex(SystemExit, "invalid runtime products"):
                contract.validate(RELEASE_DIR, COMMIT)
            document["runtime_products"] = ["server", "embedded"]
            document["required_source_paths"].remove(
                "scripts/packaging/embedded-release-README.md"
            )
            with self.assertRaisesRegex(SystemExit, "required builder inputs"):
                contract.validate(RELEASE_DIR, COMMIT)

    def test_historical_combined_source_contract_is_preserved(self) -> None:
        contract = load_module(
            "historical_combined_contract_test", "validate_source_contract.py"
        )
        document = {
            "schema_version": 3,
            "runtime_products": ["server", "embedded"],
            "required_source_paths": sorted(contract.COMBINED_REQUIRED_PATHS),
        }

        def read_object(_root, _commit, path):
            return (
                json.dumps(document).encode()
                if path == contract.CONTRACT_PATH
                else b"present"
            )

        with mock.patch.object(contract, "git_object", side_effect=read_object):
            self.assertEqual(contract.validate(RELEASE_DIR, COMMIT), 3)

    def test_runtime_archives_follow_source_contract_and_fail_closed(self) -> None:
        payload = load_module(
            "build_contract_runtime_archives_test", "build_release_payload.py"
        )
        with tempfile.TemporaryDirectory() as directory:
            archive_dir = Path(directory)
            server = archive_dir / "antfly_0.3.0_Linux_x86_64_gnu.tar.gz"
            server.write_bytes(b"server")
            self.assertEqual(payload.collect_runtime_archives(archive_dir, 1), [server])
            with self.assertRaisesRegex(SystemExit, "missing matching antfly-lite"):
                payload.collect_runtime_archives(archive_dir, 2)
            lite = archive_dir / "antfly-lite_0.3.0_Linux_x86_64_gnu.tar.gz"
            lite.write_bytes(b"lite")
            with self.assertRaisesRegex(
                SystemExit, "missing matching antfly-inference"
            ):
                payload.collect_runtime_archives(archive_dir, 2)
            inference = archive_dir / "antfly-inference_0.3.0_Linux_x86_64_gnu.tar.gz"
            inference.write_bytes(b"inference")
            self.assertEqual(
                payload.collect_runtime_archives(archive_dir, 2),
                sorted([server, lite, inference]),
            )
            with self.assertRaisesRegex(SystemExit, "missing matching antfly-embedded"):
                payload.collect_runtime_archives(archive_dir, 3)
            embedded = archive_dir / "antfly-embedded_0.3.0_Linux_x86_64_gnu.tar.gz"
            embedded.write_bytes(b"combined database and inference")
            self.assertEqual(
                payload.collect_runtime_archives(archive_dir, 3),
                sorted([server, embedded]),
            )
            self.assertEqual(payload.artifact_kind(embedded), "runtime-archive")
            with self.assertRaisesRegex(
                SystemExit, "unsupported release build contract"
            ):
                payload.collect_runtime_archives(archive_dir, 999)

    @unittest.skipUnless(shutil.which("jq"), "jq is required by the release workflow")
    def test_archive_workflow_dispatches_legacy_and_apache_products(self) -> None:
        workflow = (
            RELEASE_DIR.parents[1] / ".github/workflows/antfly-artifact-build.yml"
        ).read_text()
        step = workflow.split(
            "      - name: Build source-declared runtime archives\n", 1
        )[1].split("      - uses:", 1)[0]
        script = textwrap.dedent(step.split("        run: |\n", 1)[1])
        for key, value in {
            "archive_os": "Linux",
            "archive_arch": "x86_64",
            "archive_suffix": "_gnu",
            "zig_target": "x86_64-linux-gnu",
            "zig_optimize": "fast",
            "metal": "false",
            "system_blas": "false",
        }.items():
            script = script.replace("${{ matrix." + key + " }}", value)
        contract = load_module(
            "workflow_dispatch_source_contract_test", "validate_source_contract.py"
        )
        for schema, jobs in (
            (1, ""),
            (1, "2"),
            (2, ""),
            (2, "2"),
            (3, ""),
            (3, "2"),
            (4, ""),
            (4, "2"),
            (5, ""),
            (5, "2"),
            (6, ""),
            (6, "2"),
            (7, "2"),
        ):
            with (
                self.subTest(schema=schema, jobs=jobs),
                tempfile.TemporaryDirectory() as directory,
            ):
                root = Path(directory)
                controller = root / "release-controller"
                packaging = (controller if schema == 7 else root) / "scripts/packaging"
                packaging.mkdir(parents=True)
                command = packaging / "build_zig_release_archive.sh"
                if schema == 7:
                    (packaging / "verify_native_archives.py").write_text(
                        "import sys, pathlib\npathlib.Path('verified').write_text(' '.join(sys.argv))\n"
                    )
                # Record actual workflow invocations instead of compiling native artifacts.
                command.write_text("#!/bin/sh\nprintf '%s\\n' \"$*\" >> calls.txt\n")
                command.chmod(0o755)
                subprocess.run(
                    ["bash", "-c", script.replace("${{ matrix.zig_jobs }}", jobs)],
                    cwd=root,
                    check=True,
                    env={
                        **os.environ,
                        "RELEASE_TAG": "v0.3.0",
                        "BUILD_CONTRACT_SCHEMA": str(schema),
                        "CONTROLLER_ROOT": "release-controller",
                        "PLATFORM": '{"archive_os":"Linux"}',
                        "RUNTIME_PRODUCTS": json.dumps(
                            contract.runtime_products(schema)
                        ),
                    },
                )
                calls = (root / "calls.txt").read_text().splitlines()
                self.assertEqual(len(calls), len(contract.runtime_products(schema)))
                self.assertEqual("--jobs 2" in calls[0], bool(jobs))
                if schema == 7:
                    self.assertIn(f"--source-root {root.resolve()}", calls[0])
                    self.assertIn(
                        '"apple_providers":false', (root / "verified").read_text()
                    )
                else:
                    self.assertNotIn("--source-root", calls[0])
                self.assertNotIn("--product", calls[0])
                self.assertIn(
                    "--archive-name antfly_0.3.0_Linux_x86_64_gnu.tar.gz", calls[0]
                )
                for product, call in zip(
                    contract.runtime_products(schema)[1:], calls[1:]
                ):
                    self.assertIn(f"--product {product}", call)
                    self.assertIn(
                        f"--archive-name antfly-{product}_0.3.0_Linux_x86_64_gnu.tar.gz",
                        call,
                    )

    def test_release_spec_records_the_validated_source_contract(self) -> None:
        channels = load_module("apache_release_spec_test", "release_channels.py")
        payload = load_module(
            "apache_release_spec_payload_test", "build_release_payload.py"
        )
        for schema in (1, 2, 3, 4, 5, 6, 7):
            with (
                self.subTest(schema=schema),
                tempfile.TemporaryDirectory() as directory,
            ):
                document = channels.build_release_spec(
                    "v0.3.0",
                    "stable",
                    COMMIT,
                    "f" * 40,
                    release_line="0.3",
                    source_ref="refs/heads/main",
                    source_ref_head=SOURCE_HEAD,
                    build_contract_schema=schema,
                ).document()
                path = Path(directory) / "release-request.json"
                path.write_text(json.dumps(document))
                self.assertEqual(
                    payload.verify_release_spec(path, "v0.3.0", COMMIT)[
                        "build_contract_schema"
                    ],
                    schema,
                )

    def test_release_source_snapshot_is_extracted_from_the_exact_commit(self) -> None:
        stage = load_module("stage_release_source_test", "stage_release_source.py")
        with tempfile.TemporaryDirectory() as raw_tmp:
            output = Path(raw_tmp) / "source"
            objects = {
                "scripts/install.sh": b"#!/bin/sh\n",
                "openapi.yaml": b"openapi: 3.1.0\n",
            }
            with mock.patch.object(
                stage,
                "git_object",
                side_effect=lambda _root, commit, source: (
                    objects[source] if commit == COMMIT else b"wrong commit"
                ),
            ):
                manifest_path = stage.stage_source(RELEASE_DIR, COMMIT, output)

            manifest = json.loads(manifest_path.read_text())
            self.assertEqual(manifest["commit"], COMMIT)
            self.assertEqual(
                {entry["name"] for entry in manifest["artifacts"]},
                {"install.sh", "openapi.yaml"},
            )
            self.assertEqual(
                (output / "install.sh").read_bytes(), objects["scripts/install.sh"]
            )

    def test_release_spec_records_trusted_release_line_provenance(self) -> None:
        channels = load_module(
            "release_channels_provenance_test", "release_channels.py"
        )
        document = channels.build_release_spec(
            "v0.2.1-rc.4",
            "auto",
            COMMIT,
            "f" * 40,
            release_line="0.2",
            source_ref="refs/heads/main",
            source_ref_head=SOURCE_HEAD,
        ).document()

        self.assertEqual(document["schema_version"], 5)
        self.assertEqual(document["release_line"], "0.2")
        self.assertEqual(document["source_ref"], "refs/heads/main")
        self.assertEqual(document["source_ref_head"], SOURCE_HEAD)

    def test_schema_five_ledger_enforces_controller_release_line(self) -> None:
        verifier = load_module(
            "verify_release_ledger_provenance_test", "verify_release_ledger.py"
        )
        with tempfile.TemporaryDirectory() as raw_tmp:
            root = Path(raw_tmp)
            artifact = root / "antfly.tar.gz"
            artifact.write_bytes(b"release")
            ledger_path = root / "artifacts.json"
            ledger = {
                "schema_version": 5,
                "tag": "v0.2.1-rc.4",
                "commit": COMMIT,
                "release_line": "0.2",
                "source_ref": "refs/heads/main",
                "source_ref_head": SOURCE_HEAD,
                "build_controller_commit": "e" * 40,
                "promotion_controller_commit": "f" * 40,
                "artifacts": [
                    {
                        "name": artifact.name,
                        "size": artifact.stat().st_size,
                        "sha256": verifier.sha256(artifact),
                        "scope": "runtime",
                    }
                ],
            }
            ledger_path.write_text(json.dumps(ledger))
            verifier.verify_payload(
                ledger_path,
                root,
                "v0.2.1-rc.4",
                COMMIT,
                verifier.sha256(ledger_path),
                None,
            )

            ledger["source_ref"] = "refs/heads/v0.3.x"
            ledger_path.write_text(json.dumps(ledger))
            with self.assertRaisesRegex(SystemExit, "release-line provenance"):
                verifier.verify_payload(
                    ledger_path,
                    root,
                    "v0.2.1-rc.4",
                    COMMIT,
                    verifier.sha256(ledger_path),
                    None,
                )

    def test_schema_five_ledger_survives_release_line_handoff(self) -> None:
        verifier = load_module(
            "verify_release_ledger_handoff_test", "verify_release_ledger.py"
        )
        release_lines = load_module("release_lines_handoff_test", "release_lines.py")
        policy = release_lines.load_policy()

        with tempfile.TemporaryDirectory() as raw_tmp:
            root = Path(raw_tmp)
            artifact = root / "antfly.tar.gz"
            artifact.write_bytes(b"release")
            ledger_path = root / "artifacts.json"
            ledger = {
                "schema_version": 5,
                "tag": "v0.2.1",
                "commit": COMMIT,
                "release_line": "0.2",
                "source_ref": "refs/heads/main",
                "source_ref_head": SOURCE_HEAD,
                "build_controller_commit": "e" * 40,
                "promotion_controller_commit": "f" * 40,
                "artifacts": [
                    {
                        "name": artifact.name,
                        "size": artifact.stat().st_size,
                        "sha256": verifier.sha256(artifact),
                        "scope": "runtime",
                    }
                ],
            }
            ledger_path.write_text(json.dumps(ledger))

            verifier.verify_payload(
                ledger_path,
                root,
                "v0.2.1",
                COMMIT,
                verifier.sha256(ledger_path),
                None,
                policy,
            )

    def test_schema_four_release_spec_remains_compatible(self) -> None:
        channels = load_module("release_channels_v4_compat_test", "release_channels.py")
        payload = load_module(
            "build_release_payload_v4_compat_test", "build_release_payload.py"
        )
        with tempfile.TemporaryDirectory() as raw_tmp:
            path = Path(raw_tmp) / "release-request.json"
            document = channels.build_release_spec(
                "v1.2.3", "stable", COMMIT, "f" * 40
            ).document()
            path.write_text(json.dumps(document))

            self.assertEqual(document["schema_version"], 4)
            self.assertEqual(
                payload.verify_release_spec(path, "v1.2.3", COMMIT), document
            )

    def test_release_channel_policy_resolves_all_supported_channels(self) -> None:
        channels = load_module("release_channels_test", "release_channels.py")
        policy = channels.load_policy()

        stable_name, stable = channels.resolve_channel("v1.2.3", "auto", policy)
        next_name, next_channel = channels.resolve_channel(
            "v1.3.0-rc.2", "auto", policy
        )
        nightly_name, nightly = channels.resolve_channel(
            "v0.0.0-dev.123", "nightly", policy
        )

        self.assertEqual((stable_name, stable["npm_tag"]), ("stable", "latest"))
        self.assertTrue(stable["publish_npm"])
        self.assertEqual(stable["retention"], {"mode": "forever"})
        self.assertEqual(
            stable["bootstrap_sources"],
            ["github-latest", "npm", "object-storage", "homebrew"],
        )
        self.assertEqual(
            stable["recovery_sources"], ["github-release", "object-storage"]
        )
        self.assertEqual((next_name, next_channel["npm_tag"]), ("next", None))
        self.assertFalse(next_channel["publish_npm"])
        self.assertEqual(next_channel["bootstrap_sources"], ["object-storage"])
        self.assertEqual(next_channel["retention"]["grace_days"], 90)
        self.assertEqual(
            (nightly_name, nightly["npm_tag"], nightly["github_release"]),
            ("nightly", None, "none"),
        )
        self.assertFalse(nightly["publish_npm"])
        self.assertEqual(nightly["bootstrap_sources"], ["object-storage"])
        self.assertEqual(
            nightly["retention"],
            {"mode": "age-and-count", "days": 30, "minimum_count": 10},
        )
        self.assertGreater(
            channels.compare_channel_tags(
                "v0.0.0-dev.10", "v0.0.0-dev.2", "nightly", policy
            ),
            0,
        )
        identity = channels.github_outputs(next_name, next_channel, "v1.3.0-rc.2")
        self.assertEqual(identity["publish_npm"], "false")
        self.assertEqual(identity["npm_tag"], "")
        self.assertEqual(
            {
                key: identity[key]
                for key in ("npm_version", "python_version", "container_tag")
            },
            {
                "npm_version": "1.3.0-rc.2",
                "python_version": "1.3.0rc2",
                "container_tag": "v1.3.0-rc.2",
            },
        )
        with self.assertRaisesRegex(SystemExit, "requires the nightly channel"):
            channels.resolve_channel("v0.0.0-dev.123", "auto", policy)
        for legacy in ("v1.2.3-rc2", "v1.2.3-pre.2", "v1.2.3-preview2"):
            with (
                self.subTest(legacy=legacy),
                self.assertRaisesRegex(SystemExit, "canonical tag syntax"),
            ):
                channels.resolve_channel(legacy, "next", policy)
            self.assertEqual(
                channels.resolve_channel(legacy, "next", policy, allow_legacy=True)[0],
                "next",
            )
        for unsupported in (
            "v1.2",
            "v1.2.3+build.1",
            "v1.2.3-experimental.1",
        ):
            with self.subTest(unsupported=unsupported), self.assertRaises(SystemExit):
                channels.resolve_channel(unsupported, "auto", policy)

    def test_channel_discovery_only_treats_missing_aliases_as_empty(self) -> None:
        discovery = load_module("discover_channel_tag_test", "discover_channel_tag.py")

        class Response(io.BytesIO):
            def __enter__(self):
                return self

            def __exit__(self, *_args):
                self.close()

        def response(document: dict):
            return Response(json.dumps(document).encode())

        self.assertEqual(
            discovery.discover_github_latest(
                "antflydb/antfly",
                "token",
                lambda *_args, **_kwargs: response({"tag_name": "v1.2.3"}),
            ),
            "v1.2.3",
        )
        self.assertEqual(
            discovery.discover_npm_tag(
                "@antfly/cli",
                "next",
                lambda *_args, **_kwargs: response({"next": "1.3.0-rc.2"}),
            ),
            "v1.3.0-rc.2",
        )
        self.assertEqual(
            discovery.discover_npm_integrity(
                "@antfly/cli",
                "1.3.0-rc.2",
                lambda *_args, **_kwargs: response(
                    {
                        "versions": {
                            "1.3.0-rc.2": {"dist": {"integrity": "sha512-exact"}}
                        }
                    }
                ),
            ),
            "sha512-exact",
        )

        def http_error(code: int):
            raise urllib.error.HTTPError("https://registry", code, "error", {}, None)

        self.assertEqual(
            discovery.discover_npm_tag(
                "@antfly/cli", "nightly", lambda *_args, **_kwargs: http_error(404)
            ),
            "",
        )
        with self.assertRaisesRegex(SystemExit, "HTTP 500"):
            discovery.discover_npm_tag(
                "@antfly/cli", "next", lambda *_args, **_kwargs: http_error(500)
            )

    def test_channel_bootstrap_reconciles_every_observed_projection(self) -> None:
        discovery = load_module(
            "discover_channel_reconcile_test", "discover_channel_tag.py"
        )
        channels = load_module("release_channels_reconcile_test", "release_channels.py")
        policy = channels.load_policy()

        self.assertEqual(
            discovery.reconcile_bootstrap_observations(
                "stable",
                {
                    "github-latest": "v1.2.3",
                    "npm": "v1.2.3",
                    "object-storage": "",
                    "homebrew": "v1.2.3",
                },
                policy,
            ),
            "v1.2.3",
        )
        with self.assertRaisesRegex(SystemExit, "bootstrap sources disagree"):
            discovery.reconcile_bootstrap_observations(
                "stable",
                {"github-latest": "v1.2.2", "npm": "v1.2.3"},
                policy,
            )
        with self.assertRaisesRegex(SystemExit, "only partially initialized"):
            discovery.reconcile_bootstrap_observations(
                "stable",
                {
                    "npm:@antfly/cli": "v1.2.3",
                    "npm:@antfly/cli-linux-x64": "",
                },
                policy,
            )

        stored = type(
            "Stored", (), {"etag": '"1"', "document": {"current": {"tag": "v1.2.3"}}}
        )()
        self.assertEqual(discovery.journal_current(stored, "stable", policy), "v1.2.3")

        observations = {
            "github-latest": "v1.2.3",
            "npm:@antfly/cli": "v1.2.3",
            "object-storage": "v1.2.3",
            "homebrew": "v1.2.3",
        }
        self.assertEqual(
            discovery.reconcile_journal_observations(
                stored, "stable", observations, policy
            ),
            "v1.2.3",
        )

        discovery.require_channel_observations("stable", "v1.2.3", observations, policy)
        with self.assertRaisesRegex(SystemExit, "unconverged projections"):
            discovery.require_channel_observations(
                "stable",
                "v1.2.3",
                {**observations, "object-storage": ""},
                policy,
            )

        class ObjectReader:
            def __init__(self, objects: dict[str, bytes]) -> None:
                self.objects = objects

            def read(self, key: str) -> bytes:
                return self.objects[key]

            def read_optional(self, key: str) -> bytes | None:
                return self.objects.get(key)

            def list_names(self, prefix: str) -> set[str]:
                base = f"{prefix}/"
                return {
                    key.removeprefix(base)
                    for key in self.objects
                    if key.startswith(base)
                }

        static_files = policy["channels"]["stable"]["object_static_files"]
        install = (RELEASE_DIR.parents[1] / static_files["install.sh"]).read_bytes()
        object_reader = ObjectReader(
            {
                "antfly/latest/metadata.json": b'{"tag":"v1.2.3"}',
                "antfly/latest/install.sh": install,
            }
        )
        discovery.require_object_projection(
            object_reader, "latest", "v1.2.3", static_files
        )
        object_reader.objects["antfly/latest/stale.tar.gz"] = b"old"
        with self.assertRaisesRegex(SystemExit, "member set differs"):
            discovery.require_object_projection(
                object_reader, "latest", "v1.2.3", static_files
            )
        del object_reader.objects["antfly/latest/stale.tar.gz"]
        object_reader.objects["antfly/latest/install.sh"] = b"drifted"
        with self.assertRaisesRegex(SystemExit, "static file differs"):
            discovery.require_object_projection(
                object_reader, "latest", "v1.2.3", static_files
            )

        class Response(io.BytesIO):
            def __enter__(self):
                return self

            def __exit__(self, *_args):
                self.close()

        def release_response(document: dict):
            return Response(json.dumps(document).encode())

        discovery.require_github_release_mode(
            "stable",
            "v1.2.3",
            "antflydb/antfly",
            "token",
            policy,
            lambda *_args, **_kwargs: release_response(
                {"tag_name": "v1.2.3", "draft": False, "prerelease": False}
            ),
        )
        with self.assertRaisesRegex(SystemExit, "does not match channel mode"):
            discovery.require_github_release_mode(
                "stable",
                "v1.2.3",
                "antflydb/antfly",
                "token",
                policy,
                lambda *_args, **_kwargs: release_response(
                    {"tag_name": "v1.2.3", "draft": False, "prerelease": True}
                ),
            )
        with self.assertRaisesRegex(SystemExit, "projection npm:@antfly/cli"):
            discovery.reconcile_journal_observations(
                stored,
                "stable",
                {**observations, "npm:@antfly/cli": "v1.2.4"},
                policy,
            )
        self.assertEqual(
            discovery.reconcile_journal_observations(
                stored,
                "stable",
                {**observations, "object-storage": ""},
                policy,
            ),
            "v1.2.3",
        )

        pending = type(
            "Stored",
            (),
            {
                "etag": '"2"',
                "document": {
                    "channel": "stable",
                    "current": {"tag": "v1.2.3"},
                    "pending": {"tag": "v1.2.4"},
                },
            },
        )()
        self.assertEqual(
            discovery.reconcile_journal_observations(
                pending,
                "stable",
                {
                    "github-latest": "v1.2.3",
                    "npm:@antfly/cli": "v1.2.4",
                    "object-storage": "",
                    "homebrew": "v1.2.3",
                },
                policy,
            ),
            "v1.2.3",
        )

    def test_npm_bootstrap_requires_all_packages_to_agree(self) -> None:
        discovery = load_module(
            "discover_npm_reconcile_test", "discover_channel_tag.py"
        )
        with (
            mock.patch.object(
                discovery,
                "discover_npm_tag",
                side_effect=["v1.2.3", "v1.2.3", "", "v1.2.3"],
            ),
            self.assertRaisesRegex(SystemExit, "partially initialized"),
        ):
            discovery.discover_npm_channel("latest", mock.Mock())

    def test_object_storage_recovery_restores_exact_ledger_members(self) -> None:
        download = load_module(
            "download_objectstorage_test", "download_objectstorage.py"
        )
        with tempfile.TemporaryDirectory() as raw_tmp:
            root = Path(raw_tmp)
            prefix = root / "release" / "antfly" / "v0.0.0-dev.123"
            prefix.mkdir(parents=True)
            tag = "v0.0.0-dev.123"
            metadata = b'{"tag":"v0.0.0-dev.123"}'
            artifact = b"snapshot"
            ledger = {
                "schema_version": 1,
                "tag": tag,
                "commit": COMMIT,
                "artifacts": [
                    {
                        "name": "metadata.json",
                        "size": len(metadata),
                        "sha256": hashlib.sha256(metadata).hexdigest(),
                    },
                    {
                        "name": "artifact.tgz",
                        "size": len(artifact),
                        "sha256": hashlib.sha256(artifact).hexdigest(),
                    },
                ],
            }
            ledger_bytes = json.dumps(ledger).encode()
            ledger_sha256 = hashlib.sha256(ledger_bytes).hexdigest()
            (prefix / "artifacts.json").write_bytes(ledger_bytes)
            (prefix / "metadata.json").write_bytes(metadata)
            (prefix / "artifact.tgz").write_bytes(artifact)
            (prefix / "unledgered.bin").write_bytes(b"unexpected")
            out_dir = root / "restored"

            with self.assertRaisesRegex(SystemExit, "member set differs"):
                download.restore_payload(
                    download.LocalReader(root, "release"),
                    "antfly/v0.0.0-dev.123",
                    out_dir,
                    tag,
                    COMMIT,
                    ledger_sha256,
                )
            (prefix / "unledgered.bin").unlink()
            download.restore_payload(
                download.LocalReader(root, "release"),
                "antfly/v0.0.0-dev.123",
                out_dir,
                tag,
                COMMIT,
                ledger_sha256,
            )

            self.assertEqual(
                {path.name for path in out_dir.iterdir()},
                {"artifacts.json", "metadata.json", "artifact.tgz"},
            )
            self.assertEqual((out_dir / "artifact.tgz").read_bytes(), b"snapshot")
            self.assertEqual(
                download.LocalReader(root, "release").list_names(
                    "antfly/v0.0.0-dev.123"
                ),
                {"artifacts.json", "metadata.json", "artifact.tgz"},
            )

    def test_recovery_falls_back_only_to_a_fully_verified_mirror(self) -> None:
        recovery = load_module(
            "recover_release_payload_test", "recover_release_payload.py"
        )

        class MemoryReader:
            def __init__(self, objects: dict[str, bytes]) -> None:
                self.objects = objects

            def read(self, name: str) -> bytes:
                return self.objects[name]

            def list_names(self) -> set[str]:
                return set(self.objects)

        artifact = b"immutable"
        ledger = json.dumps(
            {
                "schema_version": 1,
                "tag": "v1.2.3",
                "commit": COMMIT,
                "artifacts": [
                    {
                        "name": "artifact.bin",
                        "size": len(artifact),
                        "sha256": hashlib.sha256(artifact).hexdigest(),
                    }
                ],
            }
        ).encode()
        digest = hashlib.sha256(ledger).hexdigest()
        with tempfile.TemporaryDirectory() as raw_tmp:
            out_dir = Path(raw_tmp) / "payload"
            source = recovery.recover_payload(
                [
                    (
                        "github-release",
                        lambda: MemoryReader(
                            {
                                "artifacts.json": ledger,
                                "artifact.bin": artifact,
                                "unledgered.bin": b"unexpected",
                            }
                        ),
                    ),
                    (
                        "object-storage",
                        lambda: MemoryReader(
                            {"artifacts.json": ledger, "artifact.bin": artifact}
                        ),
                    ),
                ],
                out_dir,
                "v1.2.3",
                COMMIT,
                digest,
            )

            self.assertEqual(source, "object-storage")
            self.assertEqual((out_dir / "artifact.bin").read_bytes(), artifact)

    def test_release_channel_store_uses_atomic_create_and_update(self) -> None:
        channel = load_module("release_channel_store_test", "release_channel_state.py")

        class FakeClient:
            def __init__(self) -> None:
                self.requests: list[dict] = []

            def put_object(self, **request) -> None:
                self.requests.append(request)

        store = channel.S3ChannelStore.__new__(channel.S3ChannelStore)
        store.bucket = "releases"
        store.key = "antfly/channels/stable.json"
        store.client = FakeClient()
        store.client_error = Exception
        document = {"schema_version": 1, "current": None, "pending": None}

        store.compare_and_swap(channel.StoredState(document, None), document)
        self.assertEqual(store.client.requests[-1]["IfNoneMatch"], "*")
        self.assertNotIn("IfMatch", store.client.requests[-1])

        store.compare_and_swap(channel.StoredState(document, '"etag"'), document)
        self.assertEqual(store.client.requests[-1]["IfMatch"], '"etag"')
        self.assertNotIn("IfNoneMatch", store.client.requests[-1])

    def test_published_github_release_never_returns_to_draft(self) -> None:
        github = load_module(
            "create_github_release_state_test", "create_github_release.py"
        )
        published = {"id": 1, "draft": False, "assets": []}
        with (
            mock.patch.object(github, "get_release_by_tag", return_value=published),
            mock.patch.object(github, "github_api") as api,
        ):
            actual = github.create_or_update_release(
                "antflydb/antfly", "v1.2.3", "token", {"draft": True}
            )

        self.assertIs(actual, published)
        api.assert_not_called()

    def test_draft_github_release_lookup_is_fully_paginated(self) -> None:
        github = load_module(
            "create_github_release_pagination_test", "create_github_release.py"
        )

        def api(_method: str, _repo: str, path: str, _token: str, _body=None):
            if path.startswith("/releases/tags/"):
                raise github.GitHubError("failed with 404")
            if path.endswith("page=1"):
                return [{"tag_name": f"v0.0.{index}"} for index in range(100)]
            if path.endswith("page=2"):
                return [{"tag_name": "v1.2.3", "draft": True}]
            self.fail(path)

        with mock.patch.object(github, "github_api", side_effect=api):
            release = github.get_release_by_tag("antflydb/antfly", "v1.2.3", "token")
        self.assertEqual(release, {"tag_name": "v1.2.3", "draft": True})

    def test_stable_channel_transaction_is_monotonic_and_resumable(self) -> None:
        channel = load_module("release_channel_state_test", "release_channel_state.py")

        class MemoryStore:
            def __init__(self, document: dict) -> None:
                self.document = document
                self.etag = "1"
                self.writes = 0
                self.completions = {}

            def load(self):
                return channel.StoredState(
                    json.loads(json.dumps(self.document)), self.etag
                )

            def compare_and_swap(self, previous, document: dict) -> None:
                self.assert_etag(previous.etag)
                self.document = json.loads(json.dumps(document))
                self.writes += 1
                self.etag = str(self.writes + 1)

            def assert_etag(self, etag: str) -> None:
                if etag != self.etag:
                    raise AssertionError("stale channel state")

            def create_completion(self, document: dict) -> None:
                key = channel.completion_key(document["ledger_sha256"])
                existing = self.completions.get(key)
                if existing is not None and existing != document:
                    raise AssertionError("completion changed")
                self.completions[key] = document

        previous = {
            "tag": "v1.2.2",
            "commit": "1" * 40,
            "ledger_sha256": "2" * 64,
        }
        candidate = channel.release_identity(
            "v1.2.3",
            COMMIT,
            "3" * 64,
            container_digest=f"sha256:{'a' * 64}",
        )
        store = MemoryStore({"schema_version": 1, "current": previous, "pending": None})

        channel.begin_promotion(store, candidate, None)
        self.assertEqual(store.document["pending"], candidate)
        self.assertEqual(store.writes, 1)
        channel.begin_promotion(store, candidate, None)
        self.assertEqual(store.writes, 1, "same transaction should resume")
        completed = datetime(2026, 9, 1, tzinfo=timezone.utc)
        channel.finish_promotion(store, candidate, now=completed)
        committed = {**candidate, "committed_at": "2026-09-01T00:00:00Z"}
        self.assertEqual(
            store.document,
            {
                "schema_version": 1,
                "channel": "stable",
                "current": committed,
                "pending": None,
            },
        )
        store.completions.clear()
        channel.begin_promotion(store, candidate, None)
        self.assertEqual(store.writes, 2, "committed transaction should not reopen")
        channel.finish_promotion(store, candidate, now=completed + timedelta(days=1))
        self.assertEqual(store.writes, 2, "committed transaction should replay")
        self.assertEqual(len(store.completions), 1)
        self.assertEqual(
            next(iter(store.completions.values()))["committed_at"],
            "2026-09-01T00:00:00Z",
        )
        self.assertEqual(
            channel.journaled_container_digest(store, candidate),
            f"sha256:{'a' * 64}",
        )

        older = channel.release_identity("v1.2.1", "4" * 40, "5" * 64)
        with self.assertRaisesRegex(SystemExit, "cannot move backward"):
            channel.begin_promotion(store, older, None)

    def test_unpublished_abort_is_exact_and_prevents_reservation_replay(self) -> None:
        channel = load_module("release_channel_abort_test", "release_channel_state.py")

        class MemoryStore:
            def __init__(self, document: dict) -> None:
                self.document = document
                self.etag = "1"

            def load(self):
                return channel.StoredState(
                    json.loads(json.dumps(self.document)), self.etag
                )

            def compare_and_swap(self, previous, document: dict) -> None:
                if previous.etag != self.etag:
                    raise AssertionError("stale channel state")
                self.document = json.loads(json.dumps(document))
                self.etag = "2"

        current = channel.release_identity("v1.2.3", COMMIT, "1" * 64)
        pending = channel.release_identity(
            "v1.2.4", "2" * 40, "3" * 64, container_digest=f"sha256:{'4' * 64}"
        )
        successor = channel.release_identity("v1.2.5", "5" * 40, "6" * 64)
        store = MemoryStore(
            {
                "schema_version": 1,
                "channel": "stable",
                "current": current,
                "pending": pending,
            }
        )
        with self.assertRaisesRegex(SystemExit, "no exact pending identity"):
            channel.abort_promotion(store, {**pending, "ledger_sha256": "7" * 64}, 42)
        self.assertEqual(store.document["pending"], pending)
        channel.abort_promotion(
            store, pending, 42, now=datetime(2026, 9, 28, tzinfo=timezone.utc)
        )
        self.assertIsNone(store.document["pending"])
        self.assertEqual(
            store.document["aborted"],
            [{**pending, "cancelled_run": 42, "aborted_at": "2026-09-28T00:00:00Z"}],
        )
        with self.assertRaisesRegex(SystemExit, "was aborted"):
            channel.preflight_promotion(store, pending, "v1.2.3")
        with self.assertRaisesRegex(SystemExit, "was aborted"):
            channel.begin_promotion(store, pending, "v1.2.3")
        channel.begin_promotion(store, successor, "v1.2.3")
        self.assertEqual(store.document["pending"], successor)
        self.assertEqual(store.document["aborted"][0]["tag"], "v1.2.4")

    def test_unpublished_abort_requires_empty_publication_steps(self) -> None:
        recovery = load_module("release_v024_abort_test", "abort_unpublished_v024.py")
        run = {
            "name": "Release promotion",
            "status": "completed",
            "conclusion": "cancelled",
            "event": "workflow_run",
            "head_sha": "9234abce4836b2c83325954eebee854ee89df2d1",
            "run_attempt": 1,
        }
        jobs = [
            {
                "name": name,
                "status": "completed",
                "conclusion": "cancelled",
                "steps": [],
            }
            for name in recovery.PUBLICATION_JOBS
        ]
        jobs.append(
            {"name": "Reserve complete release identity", "conclusion": "success"}
        )
        with (
            mock.patch.object(
                recovery, "github_api", side_effect=[run, {"jobs": jobs}]
            ),
        ):
            recovery.verify_cancelled_run("token")
        jobs[0]["steps"] = [{"name": "possibly published"}]
        with (
            mock.patch.object(
                recovery, "github_api", side_effect=[run, {"jobs": jobs}]
            ),
            self.assertRaisesRegex(SystemExit, "may have run"),
        ):
            recovery.verify_cancelled_run("token")

    def test_unpublished_abort_rejects_other_active_promotions(self) -> None:
        recovery = load_module(
            "release_v024_abort_active_test", "abort_unpublished_v024.py"
        )
        with (
            mock.patch.object(
                recovery,
                "github_api",
                return_value={"workflow_runs": [{"id": 99, "status": "in_progress"}]},
            ),
            self.assertRaisesRegex(SystemExit, "still active"),
        ):
            recovery.verify_no_active_promotions("token")

    def test_channel_preflight_is_read_only_and_enforces_precedence(self) -> None:
        channel = load_module(
            "release_channel_preflight_test", "release_channel_state.py"
        )

        class MemoryStore:
            def __init__(self) -> None:
                self.document = {
                    "schema_version": 1,
                    "channel": "stable",
                    "current": {"tag": "v1.2.2"},
                    "pending": None,
                }
                self.writes = 0

            def load(self):
                return channel.StoredState(self.document, "1")

            def compare_and_swap(self, _previous, _document: dict) -> None:
                self.writes += 1

        store = MemoryStore()
        candidate = channel.release_identity("v1.2.3", COMMIT, "3" * 64)
        channel.preflight_promotion(store, candidate, "v1.2.2")
        self.assertEqual(store.writes, 0)
        older = channel.release_identity("v1.2.1", "4" * 40, "5" * 64)
        with self.assertRaisesRegex(SystemExit, "cannot move backward"):
            channel.preflight_promotion(store, older, "v1.2.2")
        self.assertEqual(store.writes, 0)

    def test_channel_preflight_allows_an_exact_pending_resume(self) -> None:
        channel = load_module(
            "release_channel_preflight_pending_test", "release_channel_state.py"
        )
        pending = channel.release_identity(
            "v1.2.3",
            COMMIT,
            "3" * 64,
            container_digest=f"sha256:{'a' * 64}",
        )

        class MemoryStore:
            def load(self):
                return channel.StoredState(
                    {
                        "schema_version": 1,
                        "channel": "stable",
                        "current": {"tag": "v1.2.2"},
                        "pending": pending,
                    },
                    "1",
                )

        core = channel.release_identity("v1.2.3", COMMIT, "3" * 64)
        channel.preflight_promotion(MemoryStore(), core, "v1.2.2")

    def test_stable_channel_blocks_a_different_incomplete_promotion(self) -> None:
        channel = load_module(
            "release_channel_pending_test", "release_channel_state.py"
        )

        class MemoryStore:
            def __init__(self, document: dict) -> None:
                self.document = document

            def load(self):
                return channel.StoredState(self.document, "1")

            def compare_and_swap(self, _previous, document: dict) -> None:
                self.document = document

        pending = channel.release_identity("v1.2.3", COMMIT, "3" * 64)
        store = MemoryStore({"schema_version": 1, "current": None, "pending": pending})
        different = channel.release_identity("v1.2.4", "4" * 40, "5" * 64)
        with self.assertRaisesRegex(SystemExit, "is incomplete"):
            channel.begin_promotion(store, different, None)

    def test_stable_channel_binds_digest_to_pending_core_identity(self) -> None:
        channel = load_module(
            "release_channel_pending_upgrade_test", "release_channel_state.py"
        )

        class MemoryStore:
            def __init__(self, document: dict) -> None:
                self.document = document

            def load(self):
                return channel.StoredState(self.document, "1")

            def compare_and_swap(self, _previous, document: dict) -> None:
                self.document = document

        legacy = channel.release_identity("v1.2.3", COMMIT, "3" * 64)
        candidate = channel.release_identity(
            "v1.2.3",
            COMMIT,
            "3" * 64,
            container_digest=f"sha256:{'a' * 64}",
        )
        store = MemoryStore({"schema_version": 1, "current": None, "pending": legacy})
        channel.begin_promotion(store, candidate, None)
        self.assertEqual(store.document["pending"], candidate)

    def test_stable_channel_rejects_observed_alias_drift(self) -> None:
        channel = load_module("release_channel_alias_test", "release_channel_state.py")

        class MemoryStore:
            def load(self):
                return channel.StoredState(
                    {
                        "schema_version": 1,
                        "current": {"tag": "v1.2.3"},
                        "pending": None,
                    },
                    "1",
                )

            def compare_and_swap(self, _previous, _document: dict) -> None:
                raise AssertionError("drifted aliases must not be promoted")

        candidate = channel.release_identity("v1.2.5", COMMIT, "3" * 64)
        with self.assertRaisesRegex(SystemExit, "observed alias is v1.2.4"):
            channel.begin_promotion(MemoryStore(), candidate, "v1.2.4")

    def test_stable_channel_rejects_identity_drift_for_current_tag(self) -> None:
        channel = load_module(
            "release_channel_identity_test", "release_channel_state.py"
        )

        class MemoryStore:
            def load(self):
                return channel.StoredState(
                    {
                        "schema_version": 1,
                        "current": {
                            "tag": "v1.2.3",
                            "commit": COMMIT,
                            "ledger_sha256": "3" * 64,
                        },
                        "pending": None,
                    },
                    "1",
                )

            def compare_and_swap(self, _previous, _document: dict) -> None:
                raise AssertionError("identity drift must not be written")

        drifted = channel.release_identity("v1.2.3", COMMIT, "4" * 64)
        with self.assertRaisesRegex(SystemExit, "different ledger_sha256"):
            channel.begin_promotion(MemoryStore(), drifted, None)

    def test_stable_channel_rejects_container_digest_drift(self) -> None:
        channel = load_module(
            "release_channel_container_test", "release_channel_state.py"
        )
        current = channel.release_identity(
            "v1.2.3",
            COMMIT,
            "3" * 64,
            container_digest=f"sha256:{'a' * 64}",
        )

        class MemoryStore:
            def load(self):
                return channel.StoredState(
                    {"schema_version": 1, "current": current, "pending": None},
                    "1",
                )

            def compare_and_swap(self, _previous, _document: dict) -> None:
                raise AssertionError("container drift must not be written")

        drifted = channel.release_identity(
            "v1.2.3",
            COMMIT,
            "3" * 64,
            container_digest=f"sha256:{'b' * 64}",
        )
        with self.assertRaisesRegex(SystemExit, "different container_digest"):
            channel.begin_promotion(MemoryStore(), drifted, None)

    def test_next_channel_uses_semver_prerelease_precedence(self) -> None:
        channel = load_module("release_channel_next_test", "release_channel_state.py")

        class MemoryStore:
            def __init__(self) -> None:
                self.document = {
                    "schema_version": 1,
                    "current": {"tag": "v1.3.0-rc.2"},
                    "pending": None,
                }

            def load(self):
                return channel.StoredState(self.document, "1")

            def compare_and_swap(self, _previous, document: dict) -> None:
                self.document = document

        candidate = channel.release_identity("v1.3.0-rc.10", COMMIT, "3" * 64, "next")
        store = MemoryStore()
        channel.begin_promotion(store, candidate, None, "next")
        self.assertEqual(store.document["pending"], candidate)

        store.document = {
            "schema_version": 1,
            "current": {"tag": "v1.3.0-rc.10"},
            "pending": None,
        }
        older = channel.release_identity("v1.3.0-rc.3", "4" * 40, "5" * 64, "next")
        with self.assertRaisesRegex(SystemExit, "cannot move backward"):
            channel.begin_promotion(store, older, None, "next")

        store.document = {
            "schema_version": 1,
            "current": {"tag": "v1.3.0-rc10"},
            "pending": None,
        }
        with self.assertRaisesRegex(SystemExit, "precedence collision"):
            channel.begin_promotion(store, candidate, None, "next")

    def test_nightly_channel_uses_numeric_run_sequence(self) -> None:
        channel = load_module(
            "release_channel_nightly_test", "release_channel_state.py"
        )

        class MemoryStore:
            def __init__(self) -> None:
                self.document = {
                    "schema_version": 1,
                    "channel": "nightly",
                    "current": {"tag": "v0.0.0-dev.9"},
                    "pending": None,
                }

            def load(self):
                return channel.StoredState(self.document, "1")

            def compare_and_swap(self, _previous, document: dict) -> None:
                self.document = document

        candidate = channel.release_identity(
            "v0.0.0-dev.10", COMMIT, "3" * 64, "nightly"
        )
        store = MemoryStore()
        channel.begin_promotion(store, candidate, None, "nightly")
        self.assertEqual(store.document["pending"], candidate)

        store.document = {
            "schema_version": 1,
            "channel": "nightly",
            "current": {"tag": "v0.0.0-dev.10"},
            "pending": None,
        }
        older = channel.release_identity("v0.0.0-dev.9", "4" * 40, "5" * 64, "nightly")
        with self.assertRaisesRegex(SystemExit, "cannot move backward"):
            channel.begin_promotion(store, older, None, "nightly")

    def test_github_asset_is_compare_or_fail(self) -> None:
        github = load_module("create_github_release_test", "create_github_release.py")
        with tempfile.TemporaryDirectory() as raw_tmp:
            artifact = Path(raw_tmp) / "artifact.bin"
            artifact.write_bytes(b"immutable")
            release = {
                "id": 1,
                "assets": [
                    {
                        "id": 1,
                        "name": artifact.name,
                        "state": "uploaded",
                        "digest": f"sha256:{github.sha256(artifact)}",
                    }
                ],
            }
            with mock.patch.object(github, "post_asset") as upload:
                github.upload_asset(
                    "antflydb/antfly", release, artifact, "token", False, True
                )
                upload.assert_not_called()

            release["assets"][0]["digest"] = f"sha256:{'0' * 64}"
            with self.assertRaisesRegex(SystemExit, "immutable release asset differs"):
                github.upload_asset(
                    "antflydb/antfly", release, artifact, "token", False, True
                )

            with (
                mock.patch.object(github, "github_api") as api,
                mock.patch.object(github, "post_asset") as upload,
            ):
                github.upload_asset(
                    "antflydb/antfly",
                    release,
                    artifact,
                    "token",
                    False,
                    False,
                    repair_assets=True,
                )
                api.assert_called_once_with(
                    "DELETE", "antflydb/antfly", "/releases/assets/1", "token"
                )
                upload.assert_called_once()

            release["assets"].append(
                {
                    "id": 2,
                    "name": "unledgered.bin",
                    "state": "uploaded",
                    "digest": f"sha256:{'1' * 64}",
                }
            )
            with self.assertRaisesRegex(SystemExit, "unledgered assets"):
                github.reconcile_release_asset_names(
                    "antflydb/antfly",
                    release,
                    {artifact.name},
                    "token",
                    repair_assets=False,
                )
            with mock.patch.object(github, "github_api") as api:
                reconciled = github.reconcile_release_asset_names(
                    "antflydb/antfly",
                    release,
                    {artifact.name},
                    "token",
                    repair_assets=True,
                )
                api.assert_called_once_with(
                    "DELETE", "antflydb/antfly", "/releases/assets/2", "token"
                )
                self.assertEqual(
                    [asset["name"] for asset in reconciled["assets"]],
                    [artifact.name],
                )

    def test_local_versioned_object_is_compare_or_fail(self) -> None:
        storage = load_module("publish_objectstorage_test", "publish_objectstorage.py")
        with tempfile.TemporaryDirectory() as raw_tmp:
            root = Path(raw_tmp)
            artifact = root / "artifact.bin"
            artifact.write_bytes(b"immutable")
            publisher = storage.LocalPublisher(root / "objects", "releases")
            publisher.upload(artifact, "v1/artifact.bin", False, immutable=True)
            publisher.upload(artifact, "v1/artifact.bin", False, immutable=True)
            artifact.write_bytes(b"different")
            with self.assertRaisesRegex(SystemExit, "immutable object differs"):
                publisher.upload(artifact, "v1/artifact.bin", False, immutable=True)

            storage.require_exact_prefix(publisher, "v1", {"artifact.bin"})
            extra = root / "objects" / "releases" / "v1" / "unledgered.bin"
            extra.write_bytes(b"unexpected")
            with self.assertRaisesRegex(SystemExit, "member set differs"):
                storage.require_exact_prefix(publisher, "v1", {"artifact.bin"})

    def test_s3_immutable_object_uses_atomic_create_and_compare(self) -> None:
        storage = load_module(
            "publish_objectstorage_s3_test", "publish_objectstorage.py"
        )

        class ConditionalConflict(Exception):
            def __init__(self) -> None:
                self.response = {
                    "Error": {"Code": "PreconditionFailed"},
                    "ResponseMetadata": {"HTTPStatusCode": 412},
                }

        class FakeS3:
            def __init__(self, digest: str) -> None:
                self.digest = digest
                self.put_args = None

            def put_object(self, **kwargs):
                self.put_args = kwargs
                raise ConditionalConflict()

            def head_object(self, **_kwargs):
                return {"Metadata": {"sha256": self.digest}}

        with tempfile.TemporaryDirectory() as raw_tmp:
            artifact = Path(raw_tmp) / "artifact.bin"
            artifact.write_bytes(b"immutable")
            client = FakeS3(storage.sha256(artifact))
            publisher = storage.S3Publisher.__new__(storage.S3Publisher)
            publisher.bucket = "releases"
            publisher.client = client
            publisher.client_error = ConditionalConflict

            publisher.upload(artifact, "v1/artifact.bin", False, immutable=True)
            self.assertEqual(client.put_args["IfNoneMatch"], "*")

            client.digest = "0" * 64
            with self.assertRaisesRegex(SystemExit, "immutable object differs"):
                publisher.upload(artifact, "v1/artifact.bin", False, immutable=True)

    def test_mutable_aliases_wait_for_every_immutable_object(self) -> None:
        storage = load_module(
            "publish_objectstorage_order_test", "publish_objectstorage.py"
        )

        class RecordingPublisher:
            def __init__(self) -> None:
                self.calls: list[tuple[str, bool]] = []

            def upload(
                self, path: Path, key: str, dry_run: bool, immutable: bool = False
            ) -> None:
                self.calls.append((key, immutable))
                if key == "versions/v1/artifact-b.bin":
                    raise SystemExit("immutable object differs")

        with tempfile.TemporaryDirectory() as raw_tmp:
            root = Path(raw_tmp)
            first, second, metadata = (
                root / "artifact-a.bin",
                root / "artifact-b.bin",
                root / "metadata.json",
            )
            first.write_bytes(b"a")
            second.write_bytes(b"b")
            metadata.write_text('{"tag":"v1"}\n')
            publisher = RecordingPublisher()
            argv = [
                "publish_objectstorage.py",
                "--provider",
                "local",
                "--bucket",
                "release",
                "--prefix",
                "versions/v1",
                "--content-addressed-prefix",
                "artifacts",
                "--channel",
                "stable",
                str(first),
                str(second),
                str(metadata),
            ]
            with (
                mock.patch.object(sys, "argv", argv),
                mock.patch.object(storage, "build_publisher", return_value=publisher),
                self.assertRaisesRegex(SystemExit, "immutable object differs"),
            ):
                storage.main()

            self.assertFalse(
                any(key.startswith("antfly/latest/") for key, _ in publisher.calls)
            )
            self.assertTrue(all(immutable for _, immutable in publisher.calls))

    def test_latest_metadata_pointer_is_published_last(self) -> None:
        storage = load_module(
            "publish_objectstorage_pointer_test", "publish_objectstorage.py"
        )

        class RecordingPublisher:
            def __init__(self) -> None:
                self.calls: list[tuple[str, bool]] = []
                self.names = {"metadata.json", "stale-artifact.bin"}

            def upload(
                self, path: Path, key: str, dry_run: bool, immutable: bool = False
            ) -> None:
                self.calls.append((key, immutable))
                if key.startswith("antfly/latest/"):
                    self.names.add(key.removeprefix("antfly/latest/"))

            def list_names(self, prefix: str) -> set[str]:
                self.assert_prefix(prefix)
                return set(self.names)

            def delete(self, key: str) -> None:
                self.calls.append((key, False))
                self.names.discard(key.removeprefix("antfly/latest/"))

            @staticmethod
            def assert_prefix(prefix: str) -> None:
                if prefix != "antfly/latest":
                    raise AssertionError(prefix)

        with tempfile.TemporaryDirectory() as raw_tmp:
            root = Path(raw_tmp)
            artifact, metadata = root / "artifact.bin", root / "metadata.json"
            artifact.write_bytes(b"artifact")
            metadata.write_text('{"tag":"v1"}\n')
            publisher = RecordingPublisher()
            argv = [
                "publish_objectstorage.py",
                "--provider",
                "local",
                "--bucket",
                "release",
                "--prefix",
                "versions/v1",
                "--channel",
                "stable",
                str(artifact),
                str(metadata),
            ]
            with (
                mock.patch.object(sys, "argv", argv),
                mock.patch.object(storage, "build_publisher", return_value=publisher),
            ):
                self.assertEqual(storage.main(), 0)

            self.assertEqual(
                publisher.calls[-1], ("antfly/latest/metadata.json", False)
            )
            self.assertIn(("antfly/latest/stale-artifact.bin", False), publisher.calls)
            self.assertNotIn(("antfly/latest/artifact.bin", False), publisher.calls)
            self.assertEqual(publisher.names, {"install.sh", "metadata.json"})
            immutable_calls = [call for call in publisher.calls if call[1]]
            self.assertEqual(len(immutable_calls), 2)

    def test_release_ledger_is_deterministic_and_includes_registry_artifacts(
        self,
    ) -> None:
        self.assert_release_ledger(2)

    def test_combined_release_ledger_checksums_and_promotion_scope(self) -> None:
        self.assert_release_ledger(3)

    def test_pkgconfig_release_ledger(self) -> None:
        self.assert_release_ledger(4)

    def test_fetchable_source_release_ledger(self) -> None:
        self.assert_release_ledger(5)

    def test_native_library_only_release_ledger(self) -> None:
        self.assert_release_ledger(6)

    def test_historical_pkgconfig_source_contract_is_preserved(self) -> None:
        contract = load_module(
            "historical_pkgconfig_contract_test", "validate_source_contract.py"
        )
        document = {
            "schema_version": 4,
            "runtime_products": ["server", "embedded"],
            "required_source_paths": sorted(contract.PKGCONFIG_REQUIRED_PATHS),
        }
        with mock.patch.object(
            contract,
            "git_object",
            side_effect=lambda _root, _commit, path: (
                json.dumps(document).encode()
                if path == contract.CONTRACT_PATH
                else b"present"
            ),
        ):
            self.assertEqual(contract.validate(RELEASE_DIR, COMMIT), 4)

    def test_source_package_identity_and_digests_fail_closed(self) -> None:
        payload = load_module("source_package_payload_test", "build_release_payload.py")
        with tempfile.TemporaryDirectory() as raw:
            root = Path(raw)
            manifest = self.source_package_fixture(root, payload)
            self.assertEqual(
                len(payload.verify_embedded_source(root, "0.2.1", COMMIT)), 3
            )
            for field, value in {
                "commit": "f" * 40,
                "version": "0.3.0",
                "working_tree": True,
                "sha256": "0" * 64,
                "zig_hash": "not-a-zig-hash",
            }.items():
                changed = dict(manifest, **{field: value})
                (root / "embedded-zig-source.json").write_text(json.dumps(changed))
                with self.subTest(field=field), self.assertRaises(SystemExit):
                    payload.verify_embedded_source(root, "0.2.1", COMMIT)
            (root / "embedded-zig-source.json").write_text(json.dumps(manifest))
            (root / "unexpected").write_text("stale")
            with self.assertRaisesRegex(SystemExit, "artifact set"):
                payload.verify_embedded_source(root, "0.2.1", COMMIT)

    def source_package_fixture(self, root: Path, payload) -> dict:
        root.mkdir(exist_ok=True)
        archive = root / "antfly-embedded-source_0.2.1.tar.gz"
        archive.write_bytes(b"Apache source fixture")
        zig_hash = "antfly_embedded-0.2.1-fixtureHash"
        (root / (archive.name + ".zig-hash")).write_text(zig_hash + "\n")
        manifest = {
            "schema_version": 1,
            "version": "0.2.1",
            "commit": COMMIT,
            "working_tree": False,
            "archive": archive.name,
            "sha256": payload.sha256(archive),
            "zig_hash": zig_hash,
        }
        (root / "embedded-zig-source.json").write_text(json.dumps(manifest))
        return manifest

    def test_npm_only_cli_snapshot_enters_the_ledger(self) -> None:
        self.assert_release_ledger(5, npm_only=True)

    def assert_release_ledger(self, schema: int, npm_only: bool = False) -> None:
        payload = load_module("build_release_payload_test", "build_release_payload.py")
        products = (
            ("antfly-lite", "antfly-inference") if schema == 2 else ("antfly-embedded",)
        )
        with tempfile.TemporaryDirectory() as raw_tmp:
            root = Path(raw_tmp)
            archives, extras, source, output = (
                root / "archives",
                root / "extras",
                root / "source",
                root / "output",
            )
            archives.mkdir()
            extras.mkdir()
            source.mkdir()
            (archives / "antfly_0.2.1_Linux_x86_64_gnu.tar.gz").write_bytes(b"native")
            for product in products:
                (archives / f"{product}_0.2.1_Linux_x86_64_gnu.tar.gz").write_bytes(
                    product.encode()
                )
            (extras / "antfly-cli-0.2.1.tgz").write_bytes(b"npm")
            (extras / "cli-snapshot.json").write_text(
                json.dumps(
                    {
                        "schema_version": 2 if npm_only else 1,
                        "version": "0.2.1",
                        "commit": COMMIT,
                        "registry_versions": {
                            "npm": "0.2.1",
                            **({} if npm_only else {"python": "0.2.1"}),
                        },
                    }
                )
            )
            source_artifacts = []
            for name, content in (
                ("install.sh", b"#!/bin/sh\n"),
                ("openapi.yaml", b"openapi: 3.1.0\n"),
            ):
                path = source / name
                path.write_bytes(content)
                source_artifacts.append(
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
                        "artifacts": source_artifacts,
                    }
                )
            )
            with self.assertRaisesRegex(SystemExit, "does not match"):
                payload.verify_source_snapshot(source, "f" * 40)
            release_spec = root / "release-request.json"
            release_spec.write_text(
                json.dumps(
                    {
                        "schema_version": 5,
                        "tag": "v0.2.1",
                        "version": "0.2.1",
                        "channel": "stable",
                        "source_commit": COMMIT,
                        "release_line": "0.2",
                        "source_ref": "refs/heads/main",
                        "source_ref_head": SOURCE_HEAD,
                        "build_controller_commit": "f" * 40,
                        "build_contract_schema": schema,
                        "registry_versions": {
                            "npm": "0.2.1",
                            "python": "0.2.1",
                            "container": "v0.2.1",
                        },
                    }
                )
            )
            argv = [
                "build_release_payload.py",
                "--tag",
                "v0.2.1",
                "--commit",
                COMMIT,
                "--archive-dir",
                str(archives),
                "--extra-dir",
                str(extras),
                "--source-dir",
                str(source),
                "--out-dir",
                str(output),
                "--release-spec",
                str(release_spec),
                "--promotion-controller-commit",
                "e" * 40,
            ]
            if schema >= 5:
                source_package = root / "embedded-source"
                self.source_package_fixture(source_package, payload)
                missing_source_argv = argv.copy()
                missing_source_argv[missing_source_argv.index(str(output))] = str(
                    root / "missing-source-output"
                )
                with (
                    mock.patch.object(sys, "argv", missing_source_argv),
                    self.assertRaisesRegex(
                        SystemExit, f"schema {schema} requires Apache Zig source"
                    ),
                ):
                    payload.main()
                argv.extend(["--embedded-source-dir", str(source_package)])
            with (
                mock.patch.object(sys, "argv", argv),
                mock.patch.dict("os.environ", {"SOURCE_DATE_EPOCH": "0"}),
            ):
                self.assertEqual(payload.main(), 0)
            ledger = json.loads((output / "artifacts.json").read_text())
            self.assertEqual(ledger["schema_version"], 5)
            self.assertEqual(ledger["release_line"], "0.2")
            self.assertEqual(ledger["source_ref"], "refs/heads/main")
            self.assertEqual(ledger["source_ref_head"], SOURCE_HEAD)
            self.assertEqual(ledger["build_controller_commit"], "f" * 40)
            self.assertEqual(ledger["promotion_controller_commit"], "e" * 40)
            self.assertEqual(ledger["generated_at"], "1970-01-01T00:00:00Z")
            self.assertEqual(
                ledger["registry_versions"],
                {"npm": "0.2.1", "python": "0.2.1", "container": "v0.2.1"},
            )
            kinds = {artifact["kind"] for artifact in ledger["artifacts"]}
            self.assertIn("runtime-archive", kinds)
            runtime_names = {
                artifact["name"]
                for artifact in ledger["artifacts"]
                if artifact["kind"] == "runtime-archive"
            }
            self.assertEqual(
                runtime_names,
                {
                    "antfly_0.2.1_Linux_x86_64_gnu.tar.gz",
                    *(["antfly-embedded-source_0.2.1.tar.gz"] if schema >= 5 else []),
                    *(
                        f"{product}_0.2.1_Linux_x86_64_gnu.tar.gz"
                        for product in products
                    ),
                },
            )
            checksums = (output / "antfly_zig_checksums.txt").read_text()
            self.assertEqual(
                {line.split("  ", 1)[1] for line in checksums.splitlines()},
                runtime_names,
            )
            self.assertIn("npm-package", kinds)
            self.assertIn("cli-manifest", kinds)
            self.assertIn("source-manifest", kinds)
            self.assertIn("release-spec", kinds)
            scopes = {artifact["scope"] for artifact in ledger["artifacts"]}
            self.assertEqual(scopes, {"runtime", "cli", "support"})

            for product in products:
                missing_archive = archives / f"{product}_0.2.1_Linux_x86_64_gnu.tar.gz"
                contents = missing_archive.read_bytes()
                missing_archive.unlink()
                missing_archive_argv = argv.copy()
                missing_archive_argv[missing_archive_argv.index(str(output))] = str(
                    root / f"missing-{product}-output"
                )
                with (
                    self.subTest(missing=product),
                    mock.patch.object(sys, "argv", missing_archive_argv),
                    self.assertRaisesRegex(SystemExit, f"missing matching {product}"),
                ):
                    payload.main()
                missing_archive.write_bytes(contents)

            verifier = load_module(
                "verify_release_ledger_test", "verify_release_ledger.py"
            )
            runtime = root / "runtime"
            runtime.mkdir()
            for name in runtime_names:
                (runtime / name).write_bytes((output / name).read_bytes())
            runtime_argv = [
                "verify_release_ledger.py",
                "--ledger",
                str(output / "artifacts.json"),
                "--payload-dir",
                str(runtime),
                "--scope",
                "runtime",
                "--tag",
                "v0.2.1",
                "--commit",
                COMMIT,
                "--ledger-sha256",
                verifier.sha256(output / "artifacts.json"),
            ]
            with mock.patch.object(sys, "argv", runtime_argv):
                self.assertEqual(verifier.main(), 0)
            (runtime / f"{products[0]}_0.2.1_Linux_x86_64_gnu.tar.gz").unlink()
            with (
                mock.patch.object(sys, "argv", runtime_argv),
                self.assertRaisesRegex(SystemExit, "release runtime scope mismatch"),
            ):
                verifier.main()

            promotion = root / "promotion"
            promotion.mkdir()
            promoted_package = promotion / "antfly-cli-0.2.1.tgz"
            promoted_package.write_bytes((output / promoted_package.name).read_bytes())
            promoted_manifest = promotion / "cli-snapshot.json"
            promoted_manifest.write_bytes(
                (output / promoted_manifest.name).read_bytes()
            )
            verify_argv = [
                "verify_release_ledger.py",
                "--ledger",
                str(output / "artifacts.json"),
                "--payload-dir",
                str(promotion),
                "--scope",
                "cli",
                "--tag",
                "v0.2.1",
                "--commit",
                COMMIT,
                "--ledger-sha256",
                verifier.sha256(output / "artifacts.json"),
            ]
            with mock.patch.object(sys, "argv", verify_argv):
                self.assertEqual(verifier.main(), 0)

            # Control-plane files live in the ledger scope, never beside CLI
            # payload bytes. This covers the production recovery layout.
            misplaced_ledger = promotion / "artifacts.json"
            misplaced_ledger.write_bytes((output / "artifacts.json").read_bytes())
            with (
                mock.patch.object(sys, "argv", verify_argv),
                self.assertRaisesRegex(SystemExit, "release cli scope mismatch"),
            ):
                verifier.main()
            misplaced_ledger.unlink()

            promoted_package.write_bytes(b"drift")
            with (
                mock.patch.object(sys, "argv", verify_argv),
                self.assertRaisesRegex(
                    SystemExit, "promoted artifact differs from release ledger"
                ),
            ):
                verifier.main()


if __name__ == "__main__":
    unittest.main()
