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

import hashlib
import subprocess
import sys
import xml.etree.ElementTree as ET
import zipfile
from pathlib import Path

import pytest

from recovery import python_restore_package as wheels
from recovery import sdk_packages as packages


CASES = {
    "raft": "test_native_encrypted_document_lifecycle[signed-cold-worker]",
    "quepaxa": "test_native_encrypted_document_lifecycle[signed-cold-worker-quepaxa]",
}
SELECTORS = sorted(f"test_managed_enrollment.py::{name}" for name in CASES.values())


def report(tmp_path, *, backend="raft", action=None, clients=(), released_reads=None):
    root = ET.Element("testsuite")
    cases = {}
    for mode, name in CASES.items():
        cases[mode] = ET.SubElement(
            root, "testcase", classname="test_managed_enrollment", name=name
        )
        properties = ET.SubElement(cases[mode], "properties")
        ET.SubElement(
            properties,
            "property",
            name="native_manifest_signatures",
            value="ML-DSA-87+SLH-DSA-SHA2-256s",
        )
        ET.SubElement(
            properties, "property", name="native_manifest_verifier", value="independent"
        )
        for role in ("backup", "restore", "admission"):
            writers = (
                clients if mode == backend and role == action else packages.CLIENTS
            )
            for client in writers:
                ET.SubElement(
                    properties, "property", name=f"packaged_{role}_client", value=client
                )
        if released_reads:
            for client in packages.CLIENTS:
                ET.SubElement(
                    properties,
                    "property",
                    name="released_python_cold_read",
                    value=f"{released_reads}/{client}",
                )
    path = tmp_path / "replay.xml"
    ET.ElementTree(root).write(path)
    return root, cases[backend], path


@pytest.mark.parametrize("backend", CASES)
@pytest.mark.parametrize("action", ["backup", "restore", "admission"])
def test_package_drill_requires_every_entry_point(tmp_path, backend, action):
    clients = [
        "go-module",
        "python-wheel",
        "npm-esm",
        "npm-cjs",
        "rust-crate",
        "zig-cli",
    ]
    assert packages.CLIENTS == set(clients)
    _, _, path = report(tmp_path)
    cases, timings = packages.verify_replays(path)
    assert cases == SELECTORS
    assert sorted(timings["native_manifests"]) == SELECTORS
    for client in clients:
        for altered in (
            [item for item in clients if item != client],
            clients + [client],
            ["checkout" if item == client else item for item in clients],
        ):
            _, _, path = report(
                tmp_path, backend=backend, action=action, clients=altered
            )
            with pytest.raises(ValueError, match=f"packaged {action} clients"):
                packages.verify_replays(path)


@pytest.mark.parametrize("backend", CASES)
@pytest.mark.parametrize("outcome", ["failure", "error", "skipped"])
def test_package_drill_rejects_partial_success(tmp_path, backend, outcome):
    root, case, path = report(tmp_path, backend=backend)
    ET.SubElement(case, outcome)
    ET.ElementTree(root).write(path)
    with pytest.raises(ValueError, match="required test did not pass"):
        packages.verify_replays(path)


@pytest.mark.parametrize("backend", CASES)
def test_package_drill_requires_both_exact_signed_cold_workers(tmp_path, backend):
    root, case, path = report(tmp_path, backend=backend)
    root.remove(case)
    ET.ElementTree(root).write(path)
    with pytest.raises(ValueError, match="missing required tests"):
        packages.verify_replays(path)
    case.set("name", root.find("testcase").get("name"))
    root.append(case)
    ET.ElementTree(root).write(path)
    with pytest.raises(ValueError, match="repeated test"):
        packages.verify_replays(path)
    case.set("name", "test_native_encrypted_document_lifecycle[unsigned]")
    ET.ElementTree(root).write(path)
    with pytest.raises(ValueError, match="unexpected"):
        packages.verify_replays(path)


@pytest.mark.parametrize("backend", CASES)
def test_package_drill_requires_independent_verification(tmp_path, backend):
    root, case, path = report(tmp_path, backend=backend)
    case.find("./properties/property[@name='native_manifest_verifier']").set(
        "value", "writer"
    )
    ET.ElementTree(root).write(path)
    with pytest.raises(ValueError, match="native manifest evidence"):
        packages.verify_replays(path)


@pytest.mark.parametrize(
    "name", ["packaged_restore_client", "released_python_cold_read"]
)
def test_package_drill_binds_receipts_to_one_case(tmp_path, name):
    root, first, path = report(tmp_path, released_reads="documents")
    second = root.findall("testcase")[1]
    receipt = first.find(f"./properties/property[@name='{name}']")
    first.find("properties").remove(receipt)
    second.find("properties").append(receipt)
    ET.ElementTree(root).write(path)
    # The combined inventory is complete, but one backend has no receipt.
    with pytest.raises(ValueError, match="signed-cold-worker"):
        packages.verify_replays(path, released_reads="documents")
    first.find("properties").append(receipt)
    second.find("properties").remove(receipt)
    ET.SubElement(root, "properties").append(receipt)
    ET.ElementTree(root).write(path)
    with pytest.raises(ValueError, match="misplaced"):
        packages.verify_replays(path, released_reads="documents")


@pytest.mark.parametrize("backend", CASES)
@pytest.mark.parametrize("scope", packages.RELEASE_READS)
def test_released_python_reader_requires_each_cold_destination(
    tmp_path, backend, scope
):
    clients = sorted(f"{scope}/{client}" for client in packages.CLIENTS)
    for observations in (
        clients,
        [],
        clients[:-1],
        clients + clients[:1],
        [*clients[1:], "other"],
    ):
        root, case, path = report(tmp_path, backend=backend, released_reads=scope)
        properties = case.find("properties")
        for entry in properties.findall("property[@name='released_python_cold_read']"):
            properties.remove(entry)
        for client in observations:
            ET.SubElement(
                properties,
                "property",
                name="released_python_cold_read",
                value=client,
            )
        ET.ElementTree(root).write(path)
        if observations == clients:
            packages.verify_replays(path, released_reads=scope)
        else:
            with pytest.raises(ValueError, match="released Python SDK cold reads"):
                packages.verify_replays(path, released_reads=scope)
        other = next(name for name in packages.RELEASE_READS if name != scope)
        with pytest.raises(ValueError, match="released Python SDK cold reads"):
            packages.verify_replays(path, released_reads=other)
        if observations:
            with pytest.raises(ValueError, match="released Python SDK cold reads"):
                packages.verify_replays(path)


def _sample_wheel(tmp_path, name="antfly-sdk", version="0.3.1"):
    archive = tmp_path / "antfly_sdk-0.3.1-py3-none-any.whl"
    with zipfile.ZipFile(archive, "w") as wheel:
        wheel.writestr(
            "antfly_sdk-0.3.1.dist-info/METADATA", f"Name: {name}\nVersion: {version}\n"
        )
        wheel.writestr("antfly/__init__.py", "origin = 'fixture'\n")
    return archive, hashlib.sha256(archive.read_bytes()).hexdigest()


@pytest.mark.parametrize("scope", [None, *packages.RELEASE_READS])
def test_package_drill_dispatches_both_backends_on_one_build(
    tmp_path, monkeypatch, scope
):
    binary = tmp_path / "antfly"
    library = tmp_path / "crypto"
    binary.write_bytes(b"cli")
    library.write_bytes(b"library")
    release = wheels.ReleasedWheel.pinned(*_sample_wheel(tmp_path)) if scope else None
    monkeypatch.setattr(packages.local, "OUT", tmp_path)
    monkeypatch.setattr(packages.local, "local_environment", lambda tools, required: {})
    builds = []

    def stage(root, dest, *, release=None):
        builds.append(dest.name)
        archive = dest / f"{dest.name}.pkg"
        archive.write_bytes(release.path.read_bytes() if release else b"package")
        consumer = dest / "consumer"
        consumer.write_bytes(b"consumer")
        return archive, consumer

    monkeypatch.setattr(packages.go_restore_package, "build", stage)
    monkeypatch.setattr(packages.python_restore_package, "build", stage)
    monkeypatch.setattr(packages, "build_node", stage)
    monkeypatch.setattr(packages, "build_rust", stage)

    def dispatch(command, cwd, *, env):
        assert cwd == packages.local.E2E
        assert env["ANTFLY_E2E_QUEPAXA"] == "1"
        assert env.get("ANTFLY_RESTORE_RELEASED_READS") == scope
        assert command[-2:] == SELECTORS
        folder = Path(env["ANTFLY_RESTORE_SDK_PACKAGES"])
        assert f"--junitxml={folder / 'results.xml'}" in command
        _, _, path = report(folder, released_reads=scope)
        path.rename(folder / "results.xml")

    monkeypatch.setattr(packages, "run", dispatch)
    result = packages.qualify(
        binary, library, released_python=release, released_reads=scope
    )
    assert sorted(builds) == sorted(
        ["go", "python", "node", "rust"] + (["released-python"] if scope else [])
    )
    assert result["passed"] == sorted(result["native_manifests"]) == SELECTORS
    assert result["clients"] == sorted(packages.CLIENTS)
    assert result["sha256"]["antfly"] == hashlib.sha256(b"cli").hexdigest()
    if release:
        assert result["sha256"]["released_python_wheel"] == release.sha256
        assert result["released_python"]["operations"] == packages.RELEASE_READS[scope]
    else:
        assert "released_python" not in result


def test_released_python_reader_binds_distribution_version_and_digest(tmp_path):
    path, digest = _sample_wheel(tmp_path)
    with pytest.raises(ValueError, match="pinned SHA-256"):
        wheels.ReleasedWheel.pinned(path, "8" * 64)
    pin = wheels.ReleasedWheel.pinned(path, digest)
    assert pin.version == "0.3.1"
    stage = tmp_path / "zig/zig-out/reader"
    stage.mkdir(parents=True)
    for name, version in (("other", "0.3.1"), ("antfly-sdk", "0.3.2")):
        path, digest = _sample_wheel(tmp_path, name, version)
        with pytest.raises(ValueError, match="metadata differs"):
            wheels.ReleasedWheel.pinned(path, digest)
    with pytest.raises(ValueError, match="changed while staging"):
        wheels.build(tmp_path, stage, release=pin)


def test_released_python_reader_uses_locked_offline_dependencies(tmp_path, monkeypatch):
    path, digest = _sample_wheel(tmp_path)
    pin = wheels.ReleasedWheel.pinned(path, digest)
    stage = tmp_path / "zig/zig-out/reader"
    stage.mkdir(parents=True)
    commands = []

    def capture(command, **kwargs):
        commands.append((command, kwargs))
        return "dependency==1 --hash=sha256:" + "b" * 64

    monkeypatch.setattr(subprocess, "run", capture)
    monkeypatch.setattr(subprocess, "check_output", capture)
    wheel, python = wheels.build(tmp_path, stage, release=pin)
    create, export, install, verify = commands
    for command, _ in (create, export, install):
        assert command[:3] == ["uv", "--offline", "--no-python-downloads"]
    assert "--locked" in export[0] and "--no-emit-project" in export[0]
    assert "--require-hashes" in install[0] and "--no-build" in install[0]
    assert (
        f"antfly-sdk @ {wheel.as_uri()} --hash=sha256:{digest}" in install[1]["input"]
    )
    assert verify[0][:2] == [python, "-I"]
    assert verify[0][-2:] == [digest, pin.version]


def test_released_python_reader_checks_installed_modules_against_the_wheel(tmp_path):
    path, digest = _sample_wheel(tmp_path)
    env = tmp_path / "venv"
    env.mkdir()
    with zipfile.ZipFile(path) as archive:
        archive.extractall(env)
    source = tmp_path / "checkout"
    (source / "antfly").mkdir(parents=True)
    (source / "antfly/__init__.py").write_text("origin = 'checkout'\n")
    # Model an isolated install without uv or any dependency downloads.
    prelude = "import sys; sys.prefix = sys.argv[2]; sys.path.insert(0, sys.prefix)\n"

    def probe(release):
        return subprocess.run(
            [
                sys.executable,
                "-IB",
                "-c",
                prelude + wheels._VERIFY,
                path,
                env,
                source,
                digest,
                release,
            ],
            capture_output=True,
            text=True,
        )

    probe("0.3.1").check_returncode()
    assert "SDK module provenance mismatch" in probe("").stderr
    assert "installed SDK version differs" in probe("0.3.0").stderr
    (env / "antfly/__init__.py").write_text("origin = 'edited'\n")
    assert "SDK module provenance mismatch" in probe("0.3.1").stderr
