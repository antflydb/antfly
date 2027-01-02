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

"""Check native qualification without executing Linux binaries on other hosts."""

import hashlib
from io import BytesIO
import tarfile
from pathlib import Path

import pytest

from ci import qualify_embedded_upgrade as upgrade


@pytest.mark.parametrize(
    "machine,loader,target",
    [
        ("x86_64", "ld-linux-x86-64.so.2", "x86_64_gnu"),
        ("x86_64", "ld-musl-x86_64.so.1", "x86_64"),
        ("aarch64", "ld-linux-aarch64.so.1", "arm64_gnu"),
        ("aarch64", "ld-musl-aarch64.so.1", "arm64"),
        ("aarch64", "ld-linux-x86-64.so.2", None),
        ("x86_64", "ld-musl-aarch64.so.1", None),
        ("aarch64", "", None),
    ],
)
def test_runtime_comes_from_the_native_python_process(
    monkeypatch, machine, loader, target
):
    monkeypatch.setattr(upgrade.platform, "machine", lambda: machine)
    monkeypatch.setattr(upgrade.sys, "platform", "linux")
    monkeypatch.setattr(
        upgrade.subprocess,
        "check_output",
        lambda *args, **kwargs: (
            f"[Requesting program interpreter: /lib/{loader}]" if loader else ""
        ),
    )
    if target is None:
        with pytest.raises(ValueError, match="interpreter"):
            upgrade.native_target()
    else:
        assert upgrade.native_target() == target


def archive(path, raw, *, copies=1, link=False):
    with tarfile.open(path, "w:gz") as handle:
        for _ in range(copies):
            entry = tarfile.TarInfo("./lib/libantfly.so")
            if link:
                entry.type = tarfile.SYMTYPE
                entry.linkname = "/outside"
                handle.addfile(entry)
            else:
                entry.size = len(raw)
                handle.addfile(entry, BytesIO(raw))
    return hashlib.sha256(path.read_bytes()).hexdigest()


@pytest.mark.parametrize("fault", ["wrong-archive", "link", "missing", "duplicate"])
def test_invalid_archive_never_supplies_a_library(tmp_path, fault):
    path = tmp_path / "input.tar.gz"
    pin = archive(
        path,
        b"writer",
        copies={"duplicate": 2, "missing": 0}.get(fault, 1),
        link=fault == "link",
    )
    if fault == "wrong-archive":
        pin = "0" * 64
    with pytest.raises(ValueError):
        upgrade.unpack(path, tmp_path / "library", pin)


@pytest.mark.parametrize(
    "fault",
    [
        "none",
        "different-runtime",
        "other-abi",
        "subset",
        "missing",
        "mutated",
        "version",
    ],
)
def test_native_upgrade_binds_inputs_to_the_complete_writer_report(
    tmp_path, monkeypatch, fault
):
    target = "arm64"
    previous = archive(
        tmp_path / "antfly-embedded_0.3.12_Linux_arm64.tar.gz", b"writer"
    )
    candidate = archive(
        tmp_path / "antfly-embedded_0.0.0-qualification_Linux_arm64.tar.gz",
        b"candidate",
    )
    monkeypatch.setitem(
        upgrade.WRITERS, target, previous if fault != "other-abi" else "a" * 64
    )
    monkeypatch.setattr(
        upgrade,
        "native_target",
        lambda: "arm64_gnu" if fault == "different-runtime" else target,
    )
    calls = []
    local = upgrade.local
    focus = local.EMBEDDED_WRITER_FOCUS
    cases = sorted(local.expected_cases(local.FOCUSED[focus]))
    assert len(cases) == 3

    def run(binary, scope, *, released, embedded_library, released_sha256):
        calls.append(scope)
        assert binary is None and scope == focus
        assert embedded_library.read_bytes() == b"candidate"
        assert released.read_bytes() == b"writer"
        assert released_sha256 == hashlib.sha256(b"writer").hexdigest()
        _, binding, driver = local.embedded_storage_inputs(focus)
        result = {
            "version": 1,
            "scope": "local-loopback/" + focus,
            "passed": cases[:],
            "sha256": {
                "embedded": local.fingerprint(embedded_library)[1],
                "released_embedded": released_sha256,
                "python_sdk_source": local._source_digest(binding),
                "upgrade_driver": local._source_digest(driver),
            },
            "embedded_writer": {
                "release": "0.3.12",
                "binding": "python-source-tree",
                "expected_cases": cases,
            },
        }
        if fault == "subset":
            result["selection"] = {}
        elif fault == "missing":
            result["passed"].pop()
        elif fault == "mutated":
            result["sha256"]["embedded"] = released_sha256
        elif fault == "version":
            result["embedded_writer"]["release"] = "other"
        return result

    monkeypatch.setattr(local, "qualify_focused", run)
    commit = "a" * 40
    if fault == "none":
        result = upgrade.qualify(tmp_path, target, commit)
        assert result["archive_sha256"] == {"candidate": candidate, "v0.3.12": previous}
        assert result["source_commit"] == commit
        assert result["target"] == "Linux_arm64"
        assert result["upgrade"]["passed"] == cases
    else:
        with pytest.raises(ValueError):
            upgrade.qualify(tmp_path, target, commit)
    assert calls == ([] if fault in ("different-runtime", "other-abi") else [focus])


def test_qualification_runs_on_the_archive_architecture_and_preserves_evidence():
    root = Path(__file__).resolve().parents[1]
    workflow = (root / ".github/workflows/qualify-release-archives.yml").read_text()
    job = workflow.split("\n  embedded-upgrade:\n", 1)[1]
    assert "needs: [plan, archives]" in job
    assert "inputs.archive_os == 'Linux'" in job
    assert "matrix.archive_arch == 'arm64' && 'ubuntu-24.04-arm'" in job
    assert "matrix.zig_arch" not in job
    assert "matrix.archive_suffix == '_gnu' && 'gnu' || 'musl'" in job
    assert "qualification-${{ matrix.artifact_name }}" in job
    assert "embedded-upgrade-${{ matrix.artifact_name }}" in job
    assert "scripts/ci/qualify_embedded_upgrade.py" in job
    assert "id-token: write" not in job
    assert "container:" not in job and "docker" not in job


def test_native_upgrade_uses_controller_policy_before_candidate_checkout():
    root = Path(__file__).resolve().parents[1]
    workflow = (root / ".github/workflows/qualify-release-archives.yml").read_text()
    plan = workflow.split("\n  plan:\n", 1)[1].split("\n  archives:\n", 1)[0]
    job = workflow.split("\n  embedded-upgrade:\n", 1)[1]
    assert plan.index("ref: ${{ github.workflow_sha }}") < plan.index(
        "uses: ./.github/actions/load-toolchain-policy"
    )
    assert "python_build: ${{ steps.toolchain.outputs.python_build }}" in plan
    assert "PYTHON_BUILD: ${{ needs.plan.outputs.python_build }}" in job
    assert "uses: ./" not in job
    checkout = job.index("uses: actions/checkout@")
    assert job.index("enable-cache: false") < job.index("uv python install") < checkout
    assert job.index("gh release download") < checkout
    assert job.index("sudo apt-get install") < checkout
    assert job.count("uses: actions/checkout@") == 1
    assert "ref: ${{ inputs.source_commit }}" in job[checkout:]
    assert "persist-credentials: false" in job[checkout:]
    assert job.index('test "$(git rev-parse HEAD)" = "$SOURCE_COMMIT"') < job.index(
        "uv sync"
    )
    assert "PYTHON: ${{ steps.runtime.outputs.python }}" in job
    assert '--no-install-project --python "$PYTHON"' in job
