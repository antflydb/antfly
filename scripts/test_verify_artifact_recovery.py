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
import os
import json
import shutil
import subprocess

import pytest

import verify_artifact_recovery as recovery
import verify_key_retirement_evidence as fleet
import verify_retained_backup_keys as audit
from recovery import artifact_roots as retention, generations


@pytest.fixture(autouse=True)
def verification_cli(tmp_path, monkeypatch):
    binary = tmp_path / "test-bin" / "antfly"
    binary.parent.mkdir()
    binary.write_text("#!/bin/sh\nexit 1\n")
    binary.chmod(0o700)
    monkeypatch.setenv("PATH", str(binary.parent), prepend=os.pathsep)
    return binary


@pytest.fixture
def drill(tmp_path, monkeypatch):
    scopes = {}
    proofs = {}
    for name, fmt in (("lake", "artifact_root"), ("cdc", "pgwire_spool")):
        root = tmp_path / name
        root.mkdir()
        for file in ("artifact.key", "artifact.key.lock", "identity", "data"):
            (root / file).write_bytes(b"1234")
        ring = tmp_path / f"{name}.keys"
        ring.write_text("private")
        pin = dict(
            format=fmt, namespace="cd" * 32, sha256="ab" * 32, envelope_sha256="ee" * 32
        )
        proofs[name] = dict(
            **pin,
            wrapping_key_id=name,
            data_key_id="artifact-data:v1:" + "a2" * 32,
            file_count=4,
            logical_bytes=1,
            physical_bytes=16,
            verified_object_count=1,
            envelope_cipher="aes256-gcm",
            object_cipher_counts={"aes256-gcm": 1},
        )
        inventory = tmp_path / f"{name}.json"
        inventory.write_text(
            json.dumps(
                dict(
                    version=1,
                    copies=[
                        dict(**pin, ref="today", path="source-" + name),
                        dict(
                            **pin,
                            ref="expired",
                            path="removed",
                            disposition="destroyed",
                        ),
                    ],
                )
            )
        )
        scopes[name] = dict(
            inventory=inventory.name,
            inventory_sha256=hashlib.sha256(inventory.read_bytes()).hexdigest(),
            roots=dict(today=dict(path=name, keyring=ring.name)),
        )
    plan = tmp_path / "mounts.json"

    def run(limit=16):
        plan.write_text(json.dumps(dict(version=1, scopes=scopes)))
        return recovery.main(
            [
                str(plan),
                "--recovery-identity",
                "reader",
                "--max-input-bytes",
                str(limit),
            ]
        )

    calls = []

    def native(command, timeout):
        calls.append(command)
        return {**proofs[command[3].name], "untrusted_extra": "private"}

    monkeypatch.setattr(retention, "native_report", native)
    return scopes, proofs, calls, run


def test_workflow_recovery_binds_owner_and_independent_namespace(
    drill, tmp_path, capsys
):
    scopes, proofs, calls, run = drill
    path = tmp_path / "cdc.json"
    inventory = json.loads(path.read_bytes())
    owner = "sessions/17"
    del scopes["lake"]
    inventory["copies"] = [
        dict(inventory["copies"][0], format="workflow_artifacts", owner=owner)
    ]
    shutil.copytree(tmp_path / "cdc", tmp_path / "source-cdc")
    path.write_text(json.dumps(inventory))
    scopes["cdc"]["inventory_sha256"] = hashlib.sha256(path.read_bytes()).hexdigest()
    proof = proofs["cdc"]
    proof.update(
        format="workflow_artifacts",
        key_dependency=dict(
            version=1,
            role="root_envelope",
            scope="antfly/artifact-store/root/v1",
            member="255e0e2fab43d56f75a6521116f63461d01512f3266a3bf82396c42780454fa9",
            revision=1,
            key_reference="cdc",
            key_version=None,
            cipher="aes256-gcm",
            recovery="cold_reopen_and_read",
        ),
    )
    proofs["source-cdc"] = proof
    assert (
        audit.main(
            [
                str(path),
                "--workflow-keyring",
                str(tmp_path / "cdc.keys"),
                "--retiring-key",
                "cdc",
            ]
        )
        == 1
    )
    retained = json.loads(capsys.readouterr().out)
    assert retained["copies"][0]["status"] == "requires_key"
    assert retained["copies"][0]["owner"] == owner
    assert run() == 0
    assert calls[-1][2:5] == ["verify-workflow-artifacts", tmp_path / "cdc", owner]
    raw = capsys.readouterr().out.encode()
    row = json.loads(raw)["copies"][0]
    assert row["verification"] == dict(proof, owner=owner)
    plan = dict(sha256=hashlib.sha256(raw).hexdigest(), recovery_identity="reader")
    reports = {
        "cdc": (
            dict(scopes["cdc"], audit=fleet.LOCAL),
            retained,
            fleet.FleetEvidence({"cdc"}),
        )
    }
    now = fleet.timestamp(row["recovered_at"])
    assert fleet.match_artifact_recovery(plan, raw, reports, now)["copy_count"] == 1
    retained["copies"][0]["owner"] = "sessions/99"
    with pytest.raises(ValueError):
        fleet.match_artifact_recovery(plan, raw, reports, now)
    for change in (
        {"namespace": "dd" * 32},
        {"key_dependency": None},
        {"key_dependency": dict(proof["key_dependency"], member="aa" * 32)},
    ):
        proofs["cdc"] = dict(proof, **change)
        assert run() == 2
        assert "copies" not in json.loads(capsys.readouterr().out)


def test_reopen_every_scope_with_its_own_ring(drill, capsys, tmp_path):
    scopes, proofs, calls, run = drill
    assert run() == 0
    report = json.loads(capsys.readouterr().out)
    assert report["recovery_identity"] == "reader"
    assert len(calls) == len(report["copies"]) == 2
    for row, command in zip(report["copies"], calls, strict=True):
        name = row["scope_id"]
        assert row["verification"] == proofs[name]
        assert row["inventory_sha256"] == scopes[name]["inventory_sha256"]
        assert row["ref"] == "today"
        assert command == [
            str(tmp_path / "test-bin" / "antfly"),
            "storage",
            retention.ARTIFACT_ROOTS[proofs[name]["format"]][0],
            tmp_path / name,
            "cd" * 32,
            tmp_path / f"{name}.keys",
            "--max-input-bytes",
            "16",
        ]


@pytest.mark.parametrize(
    "change",
    [
        lambda s: s.clear(),
        lambda s: s["cdc"].update(inventory_sha256="ef" * 32),
        lambda s: s["cdc"]["roots"].clear(),
        lambda s: s["cdc"]["roots"].update(other=dict(path="a", keyring="b")),
        lambda s: s["cdc"]["roots"]["today"].update(path="lake"),
        lambda s: s["cdc"]["roots"]["today"].update(path="source-cdc"),
        lambda s: s["cdc"]["roots"]["today"].update(keyring=" "),
    ],
)
def test_invalid_mount_plan_never_starts_a_scan(drill, change, capsys):
    scopes, _, calls, run = drill
    change(scopes)
    assert run() == 2
    assert calls == []
    assert "copies" not in json.loads(capsys.readouterr().out)


@pytest.mark.parametrize("path", ["mounts.json", "lake/data", "lake.json", "lake.keys"])
def test_earlier_input_changes_invalidate_entire_drill(
    drill, tmp_path, monkeypatch, path, capsys
):
    _, _, calls, run = drill
    original = retention.native_report

    def changed(command, timeout):
        if command[3].name == "cdc":
            (tmp_path / path).write_text("changed")
        return original(command, timeout)

    monkeypatch.setattr(retention, "native_report", changed)
    assert run() == 2
    assert len(calls) == 2
    assert "copies" not in json.loads(capsys.readouterr().out)


@pytest.mark.parametrize(
    "change",
    [
        dict(verified_object_count=True),
        dict(data_key_id="wrong"),
        dict(sha256="aa" * 32),
        dict(namespace="cc" * 32),
        dict(envelope_sha256="dd" * 32),
        dict(physical_bytes=14),
        dict(wrapping_key_id=""),
        dict(format="artifact_root"),
    ],
)
def test_mismatched_native_proof_prevents_partial_report(drill, change, capsys):
    _, proofs, _, run = drill
    proofs["cdc"].update(change)
    assert run() == 2
    assert "copies" not in json.loads(capsys.readouterr().out)


def test_cli_failure_omits_private_paths(drill, monkeypatch, capsys):
    _, _, _, run = drill

    def timeout(command, seconds):
        raise subprocess.TimeoutExpired(command, seconds)

    monkeypatch.setattr(retention, "native_report", timeout)
    assert run() == 2
    out = capsys.readouterr().out
    assert ".keys" not in out
    assert json.loads(out)["status"] == "unverified"


@pytest.mark.parametrize(
    "later", ["cdc", "cdc.keys", "cdc/data", "cdc.json", "mounts.json"]
)
def test_replaced_pending_mount_or_ring_rejects_report(
    drill, tmp_path, monkeypatch, later, capsys
):
    _, _, calls, run = drill
    original = retention.native_report

    def replaced(command, timeout):
        if command[3].name == "lake":
            path = tmp_path / later
            old = path.rename(tmp_path / "previous")
            if old.is_dir():
                shutil.copytree(old, path)
            else:
                shutil.copyfile(old, path)
        return original(command, timeout)

    monkeypatch.setattr(retention, "native_report", replaced)
    assert run() == 2
    assert len(calls) == 1
    assert "copies" not in json.loads(capsys.readouterr().out)


@pytest.mark.parametrize("member", ["artifact.key", "data", "artifact.key.lock"])
def test_linked_restore_is_not_independent(drill, tmp_path, capsys, member):
    _, _, calls, run = drill
    source = tmp_path / "source-lake"
    source.mkdir()
    (source / member).hardlink_to(tmp_path / "lake" / member)
    assert run() == 2
    assert not calls
    assert "copies" not in json.loads(capsys.readouterr().out)


def test_mirrors_cannot_share_a_member(drill, tmp_path, capsys):
    _, _, calls, run = drill
    member = tmp_path / "cdc" / "data"
    member.unlink()
    member.hardlink_to(tmp_path / "lake" / "data")
    assert run() == 2
    assert not calls
    assert "copies" not in json.loads(capsys.readouterr().out)


def test_bind_mounted_original_is_not_a_restore(drill, tmp_path, monkeypatch, capsys):
    _, _, calls, run = drill
    source = tmp_path / "source-cdc"
    source.mkdir()
    # Different canonical names, same directory identity on the host.
    original = type(source).stat

    def same_directory(path, *args, **kwargs):
        if path == source:
            path = tmp_path / "lake"
        return original(path, *args, **kwargs)

    monkeypatch.setattr(type(source), "stat", same_directory)
    assert run() == 2
    assert not calls
    assert "copies" not in json.loads(capsys.readouterr().out)


def test_restore_rechecks_links_without_dropping_retained_dependencies(
    tmp_path, monkeypatch
):
    root = tmp_path / "restored"
    nested = root / "objects"
    nested.mkdir(parents=True)
    member = nested / "payload"
    member.write_bytes(b"data")
    # Even on filesystems where ctime granularity hides the link creation,
    # a later check must still enforce the restore's isolation requirement.
    original = generations.file_generation
    monkeypatch.setattr(
        generations, "file_generation", lambda info: original(info)[:-1]
    )
    restored = retention.root_generation(root, 4, independent=True)
    (tmp_path / "mirror").hardlink_to(member)
    assert not restored.matches(root)
    retained = retention.root_generation(root, 4)
    assert retained.files == 1 and retained.matches(root)


def test_artifact_scan_rejects_changed_executable(
    drill, verification_cli, monkeypatch, capsys
):
    _, _, calls, run = drill
    original = retention.native_report

    def replace(*args, **kwargs):
        proof = original(*args, **kwargs)
        verification_cli.write_bytes(b"replacement")
        return proof

    monkeypatch.setattr(retention, "native_report", replace)
    assert run() == 2
    assert len(calls) == 1
    assert json.loads(capsys.readouterr().out) == {
        "status": "unverified",
        "reason": "artifact_recovery_failed",
    }


def test_pending_member_write_without_directory_change_stops_dispatch(
    drill, tmp_path, monkeypatch, capsys
):
    _, _, calls, run = drill
    original = retention.native_report

    def write_pending(command, timeout):
        (tmp_path / "cdc/data").write_bytes(b"5678")
        return original(command, timeout)

    monkeypatch.setattr(retention, "native_report", write_pending)
    assert run() == 2
    assert len(calls) == 1
    assert "copies" not in json.loads(capsys.readouterr().out)


def test_later_oversized_tree_rejected_before_any_scan(drill, tmp_path, capsys):
    _, _, calls, run = drill
    (tmp_path / "cdc/data").write_bytes(b"extra")
    assert run() == 2
    assert not calls
    assert "copies" not in json.loads(capsys.readouterr().out)


@pytest.mark.parametrize(
    "parent,child", [("source-lake", "cdc"), ("lake", "cdc"), ("cdc", "source-lake")]
)
def test_nested_restore_is_not_independent(drill, tmp_path, capsys, parent, child):
    scopes, _, calls, run = drill
    if child == "source-lake":
        (tmp_path / child).symlink_to(tmp_path / parent / "nested")
        (tmp_path / parent / "nested").mkdir()
    else:
        (tmp_path / parent).mkdir(exist_ok=True)
        (tmp_path / child).rename(tmp_path / parent / child)
        scopes[child]["roots"]["today"]["path"] = f"{parent}/{child}"
    assert run(limit=32) == 2
    assert not calls
    assert "copies" not in json.loads(capsys.readouterr().out)


@pytest.mark.parametrize("present", [True, False])
def test_source_alias_after_scan_withholds_receipts(
    drill, tmp_path, monkeypatch, capsys, present
):
    _, _, calls, run = drill
    source = tmp_path / "source-cdc"
    if present:
        source.mkdir()
    native = retention.native_report

    def remount(command, timeout):
        result = native(command, timeout)
        if len(calls) == 2:
            if present:
                source.rmdir()
            source.symlink_to(tmp_path / "lake")
        return result

    monkeypatch.setattr(retention, "native_report", remount)
    assert run() == 2
    assert len(calls) == 2
    assert "copies" not in json.loads(capsys.readouterr().out)


@pytest.mark.parametrize("member", ["artifact.key", "objects", "objects/data"])
def test_restore_rejects_nested_filesystem(
    drill, tmp_path, monkeypatch, capsys, member
):
    _, _, calls, run = drill
    root = tmp_path / "cdc"
    (root / "objects").mkdir()
    (root / "data").rename(root / "objects/data")
    graft = root / member
    generation = generations.file_generation
    identities = {generation(path.stat())[:2] for path in (graft, *graft.rglob("*"))}

    def other_device(info):
        token = generation(info)
        if token[:2] in identities:
            return (token[0] + 1, *token[1:])
        return token

    monkeypatch.setattr(generations, "file_generation", other_device)
    # Multi-volume retained copies still contribute all their dependencies.
    retained = generations.root_generation(root, 16)
    assert retained.files == 4 and retained.matches(root)
    assert run() == 2
    assert not calls
    assert "copies" not in json.loads(capsys.readouterr().out)
