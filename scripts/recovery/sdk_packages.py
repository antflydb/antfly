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

"""Exercise encrypted backup and signed restore with local packages and optional released readers."""

import argparse
import io
import json
import os
import shutil
import subprocess
import sys
import tarfile
import tempfile
import tomllib
import xml.etree.ElementTree as ET
from datetime import UTC, datetime
from pathlib import Path

from . import go_restore_package, local_transport as local, python_restore_package

MATRIX = {
    "test_managed_enrollment": {
        "test_native_encrypted_document_lifecycle": (
            "signed-cold-worker",
            "signed-cold-worker-quepaxa",
        ),
    }
}
CLIENTS = {"zig-cli", "go-module", "python-wheel", "npm-esm", "npm-cjs", "rust-crate"}

RELEASE_READS = {
    "jobs-and-documents": ["read-completed-restore-job", "read-cold-document-version"],
    "documents": ["read-cold-document-version"],
}


def run(command, cwd, **options):
    subprocess.run(command, cwd=cwd, stdout=sys.stderr, check=True, **options)


def build_node(root: Path, output: Path):
    sdk = root / "ts/packages/sdk"
    package = json.loads((sdk / "package.json").read_text())
    # pnpm pack invokes the SDK's prepare script, rebuilding both entry points.
    run(
        [
            "node",
            "scripts/run-pinned-toolchain.mjs",
            "pnpm",
            "--filter",
            "@antfly/sdk",
            "pack",
            "--pack-destination",
            output,
        ],
        root / "ts",
    )
    (archive,) = output.glob("antfly-sdk-*.tgz")
    (output / "package.json").write_text('{"private":true}\n')
    run(
        [
            "npm",
            "install",
            "--ignore-scripts",
            "--no-audit",
            "--no-fund",
            "--prefer-offline",
            archive,
        ],
        output,
    )
    installed = output / "node_modules/@antfly/sdk"
    if installed.resolve(strict=True) != installed:
        raise ValueError("npm resolved a workspace link")
    with tarfile.open(archive, "r:gz") as tar:
        packed = json.load(tar.extractfile("package/package.json"))
        for key in ("name", "version", "exports"):
            if packed[key] != package[key]:
                raise ValueError(f"unexpected npm package {key}")
        for kind in ("import", "require"):
            entry = Path(packed["exports"]["."][kind])
            if entry.is_absolute() or ".." in entry.parts:
                raise ValueError("invalid npm package entry point")
            data = tar.extractfile(f"package/{entry}").read()
            if (installed / entry).read_bytes() != data or (
                sdk / entry
            ).read_bytes() != data:
                raise ValueError(
                    f"npm {kind} entry point differs from build or tarball"
                )
    return archive, output / "package-lock.json"


def build_rust(root: Path, output: Path):
    rs = root / "rs"
    target = rs / "target"
    version = tomllib.loads((rs / "crates/sdk/Cargo.toml").read_text())["package"][
        "version"
    ]
    package = f"antfly-sdk-{version}"
    env = dict(os.environ, CARGO_TARGET_DIR=str(target))
    run(["cargo", "package", "--locked", "-j1", "-p", "antfly-sdk"], rs, env=env)
    unpacked = target / "package" / package
    archive = output / f"{package}.crate"
    shutil.copyfile(target / "package" / archive.name, archive)
    with tarfile.open(archive, "r:gz") as tar:
        for name in (
            "openapi.yaml",
            "src/lib.rs",
            "build.rs",
            "examples/restore_replay.rs",
        ):
            data = tar.extractfile(f"{package}/{name}").read()
            if (
                data != (unpacked / name).read_bytes()
                or data != (rs / "crates/sdk" / name).read_bytes()
            ):
                raise ValueError(f"Rust SDK package differs from source: {name}")
            if name == "openapi.yaml" and data != (root / name).read_bytes():
                raise ValueError("packaged Rust SDK spec differs from the public API")
    messages = subprocess.check_output(
        [
            "cargo",
            "build",
            "--locked",
            "-j1",
            "--manifest-path",
            unpacked / "Cargo.toml",
            "--example",
            "restore_replay",
            "--message-format=json-render-diagnostics",
        ],
        cwd=rs,
        env=env,
        text=True,
    )
    (example,) = [
        message["executable"]
        for line in messages.splitlines()
        if (message := json.loads(line)).get("reason") == "compiler-artifact"
        and message["target"]["src_path"]
        == str(unpacked / "examples/restore_replay.rs")
        and message.get("executable")
    ]
    binary = output / "restore-replay"
    shutil.copy2(example, binary)
    return archive, binary


def verify_replays(report, *, released_reads=None):
    # Bind the manifest receipts and every packaged client to the same report.
    data = Path(report).read_bytes()
    cases, timings = local.verify_results(io.BytesIO(data), MATRIX)
    root = ET.fromstring(data)
    pending = {
        p
        for p in root.iter("property")
        if p.get("name", "").startswith("packaged_")
        or p.get("name") == "released_python_cold_read"
    }
    for case in root.iter("testcase"):
        _verify_case(case, released_reads, pending)
    if pending:
        raise ValueError("misplaced or unexpected packaged SDK receipt")
    return cases, timings


def _verify_case(case, released_reads, pending):
    def receipts(name):
        entries = case.findall(f"./properties/property[@name='{name}']")
        pending.difference_update(entries)
        return [p.get("value") for p in entries]

    for action in ("restore", "backup", "admission"):
        observed = receipts(f"packaged_{action}_client")
        if set(observed) != CLIENTS or len(observed) != len(CLIENTS):
            raise ValueError(
                f"{case.get('name')}: incomplete or repeated packaged {action} clients: {observed}"
            )
    observers = receipts("released_python_cold_read")
    expected = (
        {f"{released_reads}/{client}" for client in CLIENTS}
        if released_reads
        else set()
    )
    if set(observers) != expected or len(observers) != len(expected):
        raise ValueError(
            f"{case.get('name')}: unexpected, missing or repeated released Python SDK cold reads"
        )


def qualify(binary, library, *, released_python=None, released_reads=None):
    if released_python:
        released_reads = released_reads or "jobs-and-documents"
        if released_reads not in RELEASE_READS:
            raise ValueError("invalid released Python read selection")
    elif released_reads is not None:
        raise ValueError("a released reader requires a pinned wheel")
    tools = {
        "antfly": binary.resolve(strict=True),
        "libcrypto": local.manifest_library(library),
    }
    env = local.local_environment(
        tools, (("openssl", "ANTFLY_PQ_OPENSSL"), ("node", None))
    )
    env.pop("NODE_PATH", None)
    env.pop("NODE_OPTIONS", None)
    env["ANTFLY_PQ_OPENSSL_LIBRARY"] = str(tools["libcrypto"])
    started = datetime.now(UTC)
    with tempfile.TemporaryDirectory(prefix="sdk-replay-", dir=local.OUT) as directory:
        stage = Path(directory)
        if released_python:
            dest = stage / "released-python"
            dest.mkdir()
            wheel, consumer = python_restore_package.build(
                local.ROOT, dest, release=released_python
            )
            tools["released_python_wheel"] = wheel
            tools["released_python_consumer"] = consumer
            env["ANTFLY_RESTORE_RELEASED_PYTHON"] = released_python.version
            env["ANTFLY_RESTORE_RELEASED_READS"] = released_reads
        for name, build in (
            ("go", go_restore_package.build),
            ("python", python_restore_package.build),
            ("node", build_node),
            ("rust", build_rust),
        ):
            dest = stage / name
            dest.mkdir()
            archive, consumer = build(local.ROOT, dest)
            tools[archive.name] = archive
            tools[name + ("_lock" if name == "node" else "_consumer")] = consumer
        builds = {name: local.fingerprint(path) for name, path in tools.items()}
        if (
            released_python
            and builds["released_python_wheel"][1] != released_python.sha256
        ):
            raise ValueError("released SDK wheel changed before qualification")
        env["ANTFLY_RESTORE_SDK_PACKAGES"] = str(stage)
        env["ANTFLY_E2E_QUEPAXA"] = "1"
        report = stage / "results.xml"
        run(
            [
                sys.executable,
                "-m",
                "pytest",
                "-q",
                "-rs",
                "--tb=short",
                "--rootdir=.",
                "-o",
                "junit_family=xunit1",
                f"--junitxml={report}",
                *sorted(local.expected_cases(MATRIX)),
            ],
            local.E2E,
            env=env,
        )
        cases, timings = verify_replays(report, released_reads=released_reads)
        result = {
            **local.report_run(
                "local-loopback/packaged-signed-restore",
                tools,
                builds,
                started,
                cases,
                timings,
            ),
            "clients": sorted(CLIENTS),
            "operations": [
                "portable-encrypted-backup",
                "signed-restore-replay",
                "signed-restore-admission",
            ],
        }
        if released_python:
            result["released_python"] = {
                "source": "caller-pinned-wheel",
                "version": released_python.version,
                "sha256": released_python.sha256,
                "operations": RELEASE_READS[released_reads],
                "writers": sorted(CLIENTS),
            }
        return result


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--binary", type=Path, default=local.OUT / "bin/antfly")
    parser.add_argument("--openssl-library", type=Path, required=True)
    parser.add_argument(
        "--released-python-wheel",
        type=Path,
        help="Also read the completed jobs and restored rows with this previously released SDK wheel",
    )
    parser.add_argument(
        "--released-python-sha256", help="Trusted release digest of the supplied wheel"
    )
    parser.add_argument(
        "--released-python-reads",
        choices=RELEASE_READS,
        help="Default to jobs-and-documents. Use documents for a reader predating the durable result enum.",
    )
    args = parser.parse_args()
    if args.released_python_reads and not args.released_python_wheel:
        parser.error("--released-python-reads requires --released-python-wheel")
    if (args.released_python_wheel is None) != (args.released_python_sha256 is None):
        parser.error("supply both --released-python-wheel and --released-python-sha256")
    release = None
    if args.released_python_wheel is not None:
        release = python_restore_package.ReleasedWheel.pinned(
            args.released_python_wheel, args.released_python_sha256
        )
    result = qualify(
        args.binary,
        args.openssl_library,
        released_python=release,
        released_reads=args.released_python_reads,
    )
    print(json.dumps(result, sort_keys=True, indent=2))


if __name__ == "__main__":
    main()
