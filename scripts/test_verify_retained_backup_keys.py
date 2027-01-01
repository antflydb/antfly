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

"""Retention checks must describe the same file before and after a native scan."""

import hashlib
import json
import os
import subprocess
from pathlib import Path
from types import SimpleNamespace

import pytest
import verify_key_retirement_evidence as fleet
import verify_retained_backup_keys as retention
from recovery import (
    artifact_roots,
    generations,
    native,
    operation_control,
    repository,
    index_controls,
    retained_bindings,
)
from recovery.key_dependency import require_descriptors
from recovery import retained_dependencies as retained_model
from recovery.index_controls import SOURCE_CONTROL_NAMES
from recovery.key_dependency import cohort_identity, primary_identity, snapshot_identity


@pytest.fixture(autouse=True)
def verification_cli(tmp_path, monkeypatch):
    binary = tmp_path / "test-bin" / "antfly"
    binary.parent.mkdir()
    binary.write_text("#!/bin/sh\nexit 1\n")
    binary.chmod(0o700)
    monkeypatch.setenv("PATH", str(binary.parent), prepend=os.pathsep)
    original = subprocess.run
    bounded = native._bounded_report

    def command(argv, **options):
        if subprocess.run is original:
            return bounded(argv, **options)
        # Native receipt fixtures below supply their own process runner.
        budget = operation_control.current()
        assert 0 < options.pop("deadline") <= budget.deadline
        assert 0 < options.pop("memory_bytes") <= budget.memory_bytes
        if budget.disposable_readers:
            options.pop("read_check")()
        return subprocess.run(argv, **options)

    monkeypatch.setattr(native, "_bounded_report", command)
    return binary


def _native_policy(path, generation):
    policy = {
        "version": 1,
        "repository_id": "a1" * 32,
        "generation": generation,
        "mldsa_public_key": "b1" * 2592,
        "slhdsa_public_key": "c1" * 64,
    }
    path.write_text(json.dumps(policy))
    return dict(
        repository_id=policy["repository_id"],
        generation=generation,
        mldsa_key_sha256=hashlib.sha256(bytes.fromhex("b1" * 2592)).hexdigest(),
        slhdsa_key_sha256=hashlib.sha256(bytes.fromhex("c1" * 64)).hexdigest(),
        signature_set_sha256=hashlib.sha256(b"signed").hexdigest(),
    )


def _cli_trust(command):
    # Model the verifier's receipt from its own inputs, independently of
    # the roster under test. No encrypted blob is opened by this operation.
    policy = json.loads(Path(command[command.index("--policy") + 1]).read_bytes())
    signatures = Path(command[command.index("--signature-set") + 1]).read_bytes()
    return dict(
        repository_id=policy["repository_id"],
        generation=policy["generation"],
        mldsa_key_sha256=hashlib.sha256(
            bytes.fromhex(policy["mldsa_public_key"])
        ).hexdigest(),
        slhdsa_key_sha256=hashlib.sha256(
            bytes.fromhex(policy["slhdsa_public_key"])
        ).hexdigest(),
        signature_set_sha256=hashlib.sha256(signatures).hexdigest(),
    )


@pytest.fixture
def native_inventory(tmp_path, monkeypatch):
    root = tmp_path / "repo"
    (root / "manifests").mkdir(parents=True)
    (root / "blobs" / "sha256").mkdir(parents=True)
    trust = _native_policy(tmp_path / "active-policy", 1)
    (tmp_path / "manifest.sigset").write_bytes(b"signed")
    (tmp_path / "crypto").write_bytes(b"library")
    (tmp_path / "cli").write_bytes(b"cli")
    (tmp_path / "catalog").write_text("{}")
    (tmp_path / "shards").write_text("{}")
    objects, blobs, reports = [], [], {}
    for logical_path, role, key in (
        ("catalog.afe", "catalog", "catalog-recovery"),
        ("shard-4.afe", "encrypted_shard", "archive-recovery"),
    ):
        wire = logical_path.encode()
        digest = hashlib.sha256(wire).hexdigest()
        path = root / "blobs" / "sha256" / digest
        path.write_bytes(wire)
        objects.append(
            dict(
                logical_path=logical_path,
                role=role,
                content_sha256=digest,
                logical_size_bytes=len(wire),
            )
        )
        blobs.append(
            dict(
                content_sha256=digest,
                storage_sha256=digest,
                stored_size_bytes=len(wire),
                compression="none",
            )
        )
        reports[path] = dict(
            format="afe",
            payload_format="other",
            cipher="aes256-gcm",
            envelope_cipher="aes256-gcm",
            sha256=digest,
            size_bytes=len(wire),
            wrapping_key_id=key,
            stream_id="ab" * 16,
        )
    manifest = json.dumps(
        {
            "backup_id": "daily",
            "representation": "portable",
            "mode": "full",
            "compatibility": {"storage_engine": "native-encrypted-portable"},
            "compression": "none",
            "catalog_sha256": objects[0]["content_sha256"],
            "shards": [{"group_id": 4, "object_paths": ["shard-4.afe"]}],
            "objects": objects,
            "blobs": blobs,
        }
    ).encode()
    digest = hashlib.sha256(manifest).hexdigest()
    (root / "manifests" / digest).write_bytes(manifest)
    inventory = tmp_path / "inventory.json"
    inventory.write_text(
        json.dumps(
            {
                "version": 1,
                "copies": [
                    {
                        "ref": "daily:1",
                        "format": "native_repository",
                        "path": root.name,
                        "sha256": digest,
                        "policy": "active-policy",
                        "signature_set": "manifest.sigset",
                        "manifest_trust": trust,
                    }
                ],
            }
        )
    )
    calls = []

    def native_scan(command, **kwargs):
        calls.append(command)
        if command[3] == "verify-manifest":
            assert command[command.index("--manifest-sha256") + 1] == digest
            assert (
                command[command.index("--signature-set") + 1]
                == tmp_path / "manifest.sigset"
            )
            report = dict(
                manifest_sha256=digest,
                backup_id="daily",
                policy_generation=1,
                manifest_trust=_cli_trust(command),
            )
        else:
            report = reports[command[command.index("--input") + 1]]
            expected = (
                "catalog"
                if report["wrapping_key_id"] == "catalog-recovery"
                else "shards"
            )
            assert Path(command[command.index("--keyring") + 1]) == tmp_path / expected
        return subprocess.CompletedProcess(command, 0, stdout=json.dumps(report))

    monkeypatch.setattr(retention.subprocess, "run", native_scan)
    return inventory, reports, calls, native_scan


def native_audit_args(inventory, retiring):
    args = [
        str(inventory),
        "--archive-keyring",
        str(inventory.parent / "shards"),
        "--native-catalog-keyring",
        str(inventory.parent / "catalog"),
        "--manifest-openssl-library",
        str(inventory.parent / "crypto"),
    ]
    return args if retiring is None else [*args, "--retiring-key", retiring]


def test_native_audit_shares_input_limit_across_manifest_and_blobs(
    native_inventory, capsys
):
    inventory, reports, calls, _ = native_inventory
    args = native_audit_args(inventory, "other")
    (manifest,) = (inventory.parent / "repo" / "manifests").iterdir()
    total = manifest.stat().st_size + sum(path.stat().st_size for path in reports)
    assert retention.main([*args, "--max-bytes", str(total - 1)]) == 2
    report = json.loads(capsys.readouterr().out)
    assert report["status"] == "unverified"
    assert "byte budget" in report["reason"]
    assert [c[3] for c in calls] == ["verify-manifest", "verify"]
    calls.clear()
    assert retention.main([*args, "--max-bytes", str(total)]) == 0
    assert json.loads(capsys.readouterr().out)["status"] == "verified_clear"
    assert len(calls) == 3
    assert operation_control.current() is None


def test_late_detached_worker_cannot_start_a_fresh_clock(native_inventory, capsys):
    inventory, _, calls, _ = native_inventory
    args = native_audit_args(inventory, "other")
    assert retention.main([*args, "--controller-deadline", "0"]) == 2
    assert "deadline" in json.loads(capsys.readouterr().out)["reason"]
    assert not calls and operation_control.current() is None


def test_native_audit_checks_pinned_manifest_limit_before_read(
    native_inventory, monkeypatch, capsys
):
    from contextlib import contextmanager

    inventory, _, calls, _ = native_inventory
    opened = repository.open_pinned

    @contextmanager
    def oversized(pins):
        with opened(pins) as (_, size):
            assert size > 1
            # No read is permitted on an oversized pinned file.
            yield None, size

    monkeypatch.setattr(repository, "MAX_REPOSITORY_MANIFEST_BYTES", 1)
    monkeypatch.setattr(repository, "open_pinned", oversized)
    assert retention.main(native_audit_args(inventory, "retiring")) == 2
    result = json.loads(capsys.readouterr().out)
    assert result["copies"][0]["reason"] == "input_limit_exceeded"
    assert not calls


def test_native_audit_rejects_remounted_verifier_library(
    native_inventory, monkeypatch, capsys
):
    inventory, _, _, scan = native_inventory
    mount = inventory.parent / "crypto"
    target = mount.with_suffix(".original")
    mount.rename(target)
    mount.symlink_to(target.name)

    def remount(command, **kwargs):
        if command[3] == "verify-manifest":
            assert command[command.index("--openssl-library") + 1] == target.resolve()
            mount.unlink()
            mount.write_bytes(target.read_bytes())
        return scan(command, **kwargs)

    monkeypatch.setattr(retention.subprocess, "run", remount)
    assert retention.main(native_audit_args(inventory, "retiring")) == 2
    result = json.loads(capsys.readouterr().out)
    assert result["status"] == "unverified"
    assert result["copies"][0]["reason"] == "source_changed"


@pytest.mark.parametrize(
    "field",
    [
        "repository_id",
        "generation",
        "mldsa_public_key",
        "slhdsa_public_key",
        "signature_set",
        "equivalent_json",
        "mounted_policy",
    ],
)
def test_native_repository_pins_both_verifiers_and_signature_before_open(
    native_inventory, capsys, field
):
    inventory, _, calls, _ = native_inventory
    path = inventory.parent / "active-policy"
    policy = json.loads(path.read_text())
    if field == "signature_set":
        (path.parent / "manifest.sigset").write_bytes(b"second")
    elif field == "generation":
        policy[field] += 1
    elif field == "mounted_policy":
        mounted = path.with_suffix(".json")
        path.rename(mounted)
        path.symlink_to(mounted.name)
    elif field != "equivalent_json":
        policy[field] = "f" * len(policy[field])
    path.write_text(json.dumps(policy, sort_keys=True, indent=2))
    args = native_audit_args(inventory, "retiring")
    if field in {"equivalent_json", "mounted_policy"}:
        assert retention.main(args) == 0
        row = json.loads(capsys.readouterr().out)["copies"][0]
        assert (
            row["manifest_trust"]
            == json.loads(inventory.read_bytes())["copies"][0]["manifest_trust"]
        )
    else:
        assert retention.main(args) == 2
        assert [cmd[3] for cmd in calls] == ["verify-manifest"]
        assert json.loads(capsys.readouterr().out)["status"] == "unverified"


@pytest.mark.parametrize(
    "field,value",
    [
        ("generation", True),
        ("generation", 1.0),
        ("generation", 0),
        ("generation", 2**64),
        ("mldsa_key_sha256", "0" * 64),
        ("slhdsa_key_sha256", None),
        ("signature_set_sha256", "AB" * 32),
        ("repository_id", "aa" * 31),
        ("other", 0),
        ("missing", None),
        ("conflicting", None),
    ],
)
def test_native_repository_rejects_invalid_trust_roster(native_inventory, field, value):
    inventory, *_ = native_inventory
    doc = json.loads(inventory.read_bytes())
    row = doc["copies"][0]
    if field == "missing":
        del row["manifest_trust"]
    elif field == "conflicting":
        changed = dict(row["manifest_trust"], mldsa_key_sha256="ab" * 32)
        doc["copies"].append(dict(row, ref="daily:2", manifest_trust=changed))
    else:
        row["manifest_trust"][field] = value
    with pytest.raises(ValueError, match="trust pin|verifier keys"):
        retention.inventory(json.dumps(doc))


@pytest.mark.parametrize(
    "name", ["catalog", "shards", "active-policy", "manifest.sigset"]
)
def test_native_rechecks_trust_inputs_after_coverage(
    native_inventory, monkeypatch, capsys, name
):
    inventory, _, _, _ = native_inventory
    original = retention.reconcile_native_repositories

    def change_after_scan(*args):
        coverage = original(*args)
        (inventory.parent / name).write_bytes(b"changed")
        return coverage

    monkeypatch.setattr(retention, "reconcile_native_repositories", change_after_scan)
    args = [
        *native_audit_args(inventory, "retiring"),
        "--require-complete-native-repositories",
    ]
    assert retention.main(args) == 2
    report = json.loads(capsys.readouterr().out)
    assert report["status"] == "unverified"
    assert report["copies"][0]["reason"] == "source_changed"
    assert report["repository_coverage"][0]["status"] == "unverified"


@pytest.mark.parametrize(
    "change",
    [
        "ambiguous",
        "replaced",
        "duplicate_blob",
        "wrong_path",
        "wrong_size",
        "bool_size",
        "bool_shard",
    ],
)
def test_native_repository_requires_unambiguous_pinned_manifest(
    native_inventory, monkeypatch, capsys, change
):
    inventory, _, calls, _ = native_inventory
    doc = json.loads(inventory.read_bytes())
    item = doc["copies"][0]
    manifest = inventory.parent / item["path"] / "manifests" / item["sha256"]
    if change != "replaced":
        data = json.loads(manifest.read_bytes())
        if change == "duplicate_blob":
            data["blobs"].append(data["blobs"][0])
        elif change == "wrong_path":
            data["blobs"][0]["representative_object_path"] = "shard-4.afe"
        elif change == "wrong_size":
            data["blobs"][0]["logical_size_bytes"] = 99
        elif change == "bool_size":
            data["objects"][0]["logical_size_bytes"] = True
            data["blobs"][0]["stored_size_bytes"] = 1
        elif change == "bool_shard":
            data["shards"][0].update(group_id=True, object_paths=["shard-True.afe"])
            data["objects"][1]["logical_path"] = "shard-True.afe"
        raw = json.dumps(data).encode()
        if change == "ambiguous":
            raw = b'{"backup_id":"other",' + raw[1:]
        item["sha256"] = hashlib.sha256(raw).hexdigest()
        manifest.with_name(item["sha256"]).write_bytes(raw)
        inventory.write_text(json.dumps(doc))
    else:
        opened = repository.open_pinned

        def replace_before_open(observed):
            replacement = manifest.with_suffix(".new")
            replacement.write_bytes(manifest.read_bytes())
            replacement.replace(manifest)
            return opened(observed)

        monkeypatch.setattr(repository, "open_pinned", replace_before_open)
    assert retention.main(native_audit_args(inventory, "retiring")) == 2
    assert json.loads(capsys.readouterr().out)["status"] == "unverified"
    assert not calls


def test_pinned_native_repository_reconciles_independently_verified_streams(
    native_inventory, capsys
):
    inventory, reports, _, _ = native_inventory
    args = [*native_audit_args(inventory, "other"), "--require-key-descriptors"]
    for index, report in enumerate(reports.values(), 1):
        report["stream_id"] = f"{index:032x}"
        report["key_dependency"] = dict(
            version=1,
            role="backup_stream",
            scope="antfly/backup-stream-key/v1",
            member=report["stream_id"],
            revision=1,
            key_reference=report["wrapping_key_id"],
            key_version=None,
            cipher=report["envelope_cipher"],
            recovery="restore_and_read",
        )
    assert retention.main(args) == 0
    copy = json.loads(capsys.readouterr().out)["copies"][0]
    assert copy["status"] == "verified_other_key"
    assert {row["key_dependency"]["member"] for row in copy["wrappers"]} == {
        report["stream_id"] for report in reports.values()
    }

    # Both envelopes still match their individual verifier reports, but the
    # signed cut must not account for two different objects as one stream.
    catalog, shard = reports.values()
    shard["stream_id"] = shard["key_dependency"]["member"] = catalog["stream_id"]
    assert retention.main(args) == 2
    rejected = json.loads(capsys.readouterr().out)["copies"][0]
    assert rejected["status"] == "unverified"


@pytest.mark.parametrize(
    ("retiring", "exit_code"),
    [("catalog-recovery", 1), ("archive-recovery", 1), ("other", 0)],
)
def test_native_backup_audit_checks_signed_manifest_and_every_afe(
    native_inventory, capsys, retiring, exit_code
):
    inventory, _, calls, _ = native_inventory
    assert retention.main(native_audit_args(inventory, retiring)) == exit_code
    copy = json.loads(capsys.readouterr().out)["copies"][0]
    assert [command[3] for command in calls] == ["verify-manifest", "verify", "verify"]
    assert [(item["path"], item["wrapping_key_id"]) for item in copy["wrappers"]] == [
        ("catalog.afe", "catalog-recovery"),
        ("shard-4.afe", "archive-recovery"),
    ]
    assert copy["manifest_sha256"] == copy["expected_sha256"]
    assert copy["manifest_policy_generation"] == 1
    assert all(
        w["payload_format"] == "other" and w["size_bytes"] > 0 for w in copy["wrappers"]
    )
    assert copy["scope"] == "archive_wrapping_keys"
    assert copy["verified_object_count"] == 2
    assert [item["role"] for item in copy["wrappers"]] == ["catalog", "encrypted_shard"]


@pytest.mark.parametrize(
    ("scenario", "exit_code", "reason"),
    [
        ("complete", 0, None),
        ("empty_publish_locks", 0, None),
        ("omitted_manifest", 2, "incomplete_repository_manifests"),
        ("omitted_blob", 2, "incomplete_repository_blobs"),
        ("verified_orphan", 1, None),
        ("unverified_orphan", 2, "incomplete_repository_blobs"),
        ("changed_during_verification", 2, "repository_contents_changed"),
        ("changed_publish_lock", 2, "repository_contents_changed"),
        ("symlink_blob", 2, "invalid_repository_layout"),
        ("nonempty_publish_lock", 2, "invalid_repository_layout"),
    ],
)
def test_exhaustive_native_repository_audit_requires_every_retained_member(
    native_inventory, monkeypatch, capsys, scenario, exit_code, reason
):
    inventory, reports, _, scan = native_inventory
    root = inventory.parent / "repo"
    extra = b"unreferenced archive ciphertext"
    digest = hashlib.sha256(extra).hexdigest()
    blob = root / "blobs" / "sha256" / digest
    if scenario == "omitted_manifest":
        (root / "manifests" / digest).write_bytes(extra)
    if scenario == "symlink_blob":
        linked = inventory.parent / "linked"
        linked.write_bytes(extra)
        blob.symlink_to(linked)
    if scenario == "empty_publish_locks":
        for directory in (root / "manifests", blob.parent):
            (directory / f"{digest}.publish.lock").touch()
    if scenario == "nonempty_publish_lock":
        blob.with_name(f"{digest}.publish.lock").write_bytes(extra)
    if scenario == "changed_publish_lock":
        blob.with_name(f"{digest}.publish.lock").touch()
    if scenario in ("omitted_blob", "verified_orphan", "unverified_orphan"):
        blob.write_bytes(extra)
    if scenario in ("verified_orphan", "unverified_orphan"):
        entries = json.loads(inventory.read_text())
        entries["copies"].append(
            dict(
                ref="orphan",
                format="afe",
                path=str(blob.relative_to(inventory.parent)),
                sha256=digest,
            )
        )
        inventory.write_text(json.dumps(entries))
        if scenario == "verified_orphan":
            reports[blob] = dict(
                format="afe",
                payload_format="other",
                sha256=digest,
                size_bytes=len(extra),
                cipher="aes256-gcm",
                envelope_cipher="aes256-gcm",
                wrapping_key_id="retiring",
                stream_id="ab" * 16,
            )

    def verify(command, **kwargs):
        if scenario == "unverified_orphan" and blob in command:
            raise subprocess.CalledProcessError(1, command)
        reply = scan(command, **kwargs)
        if (
            scenario == "changed_during_verification"
            and command[3] == "verify-manifest"
        ):
            blob.write_bytes(extra)
        if scenario == "changed_publish_lock" and command[3] == "verify-manifest":
            blob.with_name(f"{digest}.publish.lock").write_bytes(extra)
        return reply

    monkeypatch.setattr(retention.subprocess, "run", verify)
    assert (
        retention.main(
            [
                *native_audit_args(inventory, "retiring"),
                "--require-complete-native-repositories",
            ]
        )
        == exit_code
    )
    result = json.loads(capsys.readouterr().out)
    (coverage,) = result["repository_coverage"]
    assert coverage["path"] == str(root)
    if reason is None:
        assert coverage["status"] == "verified"
        assert coverage["manifest_count"] == 1
        assert coverage["blob_count"] == (3 if scenario == "verified_orphan" else 2)
    else:
        assert coverage["status"] == "unverified"
        assert coverage["reason"] == reason
    assert result["copies"][0]["status"] == "verified_other_key"
    if scenario == "verified_orphan":
        assert result["copies"][1]["status"] == "requires_key"


PROTECTED_STORES = (
    "group-1/table-db.frozen-import-" + "a" * 64,
    "group-1/table-db/frozen-archive-" + "b" * 64,
    "api-transaction-sessions",
    "api-transaction-sessions.restore-stage-2a-F",
    "data-apply-store",
    "metadata/metadata-apply-store",
    "data-apply-groups/group-1",
    "group-1/node-4/wal",
    "group-1/other/indexes/full_text_index_v0/wal",
    "wal.restore-stage-f-1",
    "group-1/table-db.restore-stage-1-f",
    "group-1/table-db.restore-stage-2-a/change_journal",
)


def test_ordinary_raft_inventory_does_not_cover_sibling_vector_stores(tmp_path):
    root = tmp_path.resolve()
    node = root / "node"
    source = node / "snapshots/source-vectors"
    source.mkdir(parents=True)
    (source / "CURRENT").write_bytes(b"member")
    item = dict(
        format="raft_ordinary_state",
        path=node.name,
        descriptor={"group": 1},
        sha256="ab" * 32,
    )
    receipt = dict(status="verified", files=1)

    def verify():
        _, _, generations, _ = retention.directory_envelope_members(root)
        retention.check_vector_coverage(root, generations, [item], [receipt], root)

    verify()
    sibling = node / "table-db/source-vectors"
    sibling.mkdir(parents=True)
    (sibling / "CURRENT").write_bytes(b"unlisted")
    with pytest.raises(ValueError, match="unlisted mounted vector member"):
        verify()


@pytest.mark.parametrize(
    "layout",
    [
        "table-db",
        "table-db.restore-stage-a-1",
        "table-db.frozen-import-" + "a" * 64,
        "primary-lsm",
    ],
)
def test_unmarked_physical_primary_still_needs_full_coverage(tmp_path, capsys, layout):
    entry = dict(
        ref="primary",
        path=f"{layout}/directory.key",
        owner="table",
        sha256="ab" * 32,
        format="directory_key",
    )
    inventory = tmp_path / "inventory.json"
    inventory.write_text(json.dumps(dict(version=1, copies=[entry])))
    # A primary-lsm-only root cannot attest the sibling indexes directory.
    root = (
        tmp_path / layout if layout == "primary-lsm" else tmp_path / layout / "indexes"
    )
    root.mkdir(parents=True)
    with pytest.raises(SystemExit) as error:
        retention.main(
            [
                str(inventory),
                "--retiring-key",
                "old",
                "--directory-envelope-root",
                str(root),
            ]
        )
    assert error.value.code == 2
    assert "requires a covering directory root" in capsys.readouterr().err


@pytest.mark.parametrize("with_issuer", [False, True])
def test_missing_voter_volume_reports_unverified_issuer_scope(
    tmp_path, capsys, with_issuer
):
    root = tmp_path / "lost-voter"
    owner = "antfly/data-sessions/v1/" + "a1" * 16
    stores = {"api-transaction-sessions": owner}
    if with_issuer:
        stores["api-artifact-reprocess-jobs"] = hashlib.sha256(
            f"antfly/api-workflow/v1/artifact_reprocess/{owner}".encode()
        ).hexdigest()
    copies = [
        dict(
            ref=name,
            path=str(root / name / "directory.key"),
            owner=identity,
            sha256="ab" * 32,
            format="directory_key",
        )
        for name, identity in stores.items()
    ]
    path = tmp_path / "inventory.json"
    path.write_text(json.dumps(dict(version=1, copies=copies)))
    with pytest.raises(ValueError, match="artifact reprocess mount"):
        retention.inventory(path.read_bytes(), mount_pins={}, key_descriptors=True)
    args = [
        str(path),
        "--retiring-key",
        "old",
        "--require-key-descriptors",
        "--directory-envelope-root",
        str(root),
    ]
    assert retention.main(args) == 2
    captured = capsys.readouterr()
    assert captured.out, captured.err
    report = json.loads(captured.out)
    assert report["status"] == "unverified"
    assert {c["ref"]: c["status"] for c in report["copies"]} == dict.fromkeys(
        stores, "unverified"
    )
    (coverage,) = report["directory_envelope_coverage"]
    assert coverage["reason"] == "invalid_directory_envelope_layout"


@pytest.mark.parametrize("role", ["data", "metadata", "table", "wal"])
@pytest.mark.parametrize("account", [False, True])
def test_missing_default_voter_and_auth_mounts_block_retirement(
    tmp_path, capsys, role, account
):
    from recovery.replica_directories import (
        raft_catalog_targets,
        table_directories,
        transaction_sessions,
    )

    base = tmp_path.resolve() / "volume"
    # Table-only and WAL-only cuts have no issuer parent to pin the root
    # before the account inventory discovers a missing volume.
    if role in ("metadata", "wal"):
        root = base / "metadata" / "replicas"
        targets = raft_catalog_targets(2)
        if role == "wal":
            targets = targets[:1]
    else:
        root = base / "data" / "replicas"
        targets = (
            table_directories("raft", "a1" * 16, 1)
            if role == "table"
            else [transaction_sessions("a1" * 16)]
        )
    stores = {root / target.path: target.owner for target in targets}
    roots = [root]
    if account:
        auth = base / "metadata" / "auth"
        roots.append(auth)
        stores[auth] = "antfly/auth-store/v1/" + "b2" * 16
    copies = [
        dict(
            ref=f"store-{i}",
            path=str(store / "directory.key"),
            format="directory_key",
            sha256="ab" * 32,
            owner=owner,
        )
        for i, (store, owner) in enumerate(stores.items())
    ]
    path = tmp_path / "inventory.json"
    path.write_text(json.dumps(dict(version=1, copies=copies)))
    args = [
        str(path),
        "--retiring-key",
        "old",
        "--require-key-descriptors",
        *(
            arg
            for directory in roots
            for arg in ("--directory-envelope-root", str(directory))
        ),
    ]
    assert retention.main(args) == 2
    captured = capsys.readouterr()
    assert captured.out, captured.err
    report = json.loads(captured.out)
    assert report["status"] == "unverified"
    assert {row["ref"]: row["status"] for row in report["copies"]} == {
        row["ref"]: "unverified" for row in copies
    }
    assert {
        row["path"]: row["reason"] for row in report["directory_envelope_coverage"]
    } == {str(mount): "invalid_directory_envelope_layout" for mount in roots}


def test_reappearing_and_replaced_account_mounts_cannot_satisfy_a_lost_pin(tmp_path):
    from recovery.metadata_auth import AuthMount
    from recovery.retained_inventory import pin_inventory_mount

    root = tmp_path.resolve() / "auth"
    pins = {}
    assert not pin_inventory_mount(root, pins)
    with pytest.raises(FileNotFoundError):
        AuthMount(
            root, 1, 1, "antfly/auth-store/v1/" + "ab" * 16, "auth"
        ).check_publication()
    root.mkdir()
    assert not pin_inventory_mount(root, pins)
    assert pins[root] is None
    fresh = {}
    assert pin_inventory_mount(root, fresh)
    previous = root.with_name("previous")
    root.rename(previous)
    root.mkdir()
    assert not pin_inventory_mount(root, fresh)
    assert fresh[root] is None


def test_secondary_inventory_requires_covered_primary(tmp_path, capsys):
    entry = dict(
        ref="primary",
        path="table-db/directory.key",
        owner="table",
        sha256="ab" * 32,
        format="directory_key",
        secondary_index_version=6,
    )
    path = tmp_path / "inventory.json"
    path.write_text(json.dumps(dict(version=1, copies=[entry])))
    for roots in ([], ["--directory-envelope-root", str(tmp_path / "other")]):
        with pytest.raises(SystemExit) as error:
            retention.main([str(path), "--retiring-key", "old", *roots])
        assert error.value.code == 2
        assert "requires a covering directory root" in capsys.readouterr().err
    for version in (True, None, 1, 2, 3, 4, 5, 7, "6"):
        entry["secondary_index_version"] = version
        with pytest.raises(ValueError, match="secondary index inventory version"):
            retention.inventory(json.dumps(dict(version=1, copies=[entry])))


@pytest.mark.parametrize(
    ("scenario", "exit_code", "reason"),
    [
        ("complete", 0, None),
        ("historical", 1, None),
        ("shared_store_id", 2, None),
        ("omitted", 2, "incomplete_directory_envelopes"),
        ("missing_enrolled", 2, "incomplete_directory_envelopes"),
        ("missing_index_owner", 2, "incomplete_directory_envelopes"),
        ("orphan_text_segment", 2, "incomplete_directory_envelopes"),
        ("orphan_repair_graph", 2, "incomplete_directory_envelopes"),
        ("orphan_split_graph", 2, "incomplete_directory_envelopes"),
        ("orphan_split_wal", 2, "incomplete_directory_envelopes"),
        ("invalid_split_root", 2, "invalid_directory_envelope_layout"),
        ("split_index", 0, None),
        ("repaired_index", 0, None),
        ("omitted_secondary", 2, "incomplete_secondary_inventory"),
        ("nested_wal", 2, "incomplete_directory_envelopes"),
        ("unknown_artifact", 2, "incomplete_secondary_inventory"),
        ("unmarked_secondary", 2, "incomplete_secondary_inventory"),
        ("omitted_vector", 2, "incomplete_vector_inventory"),
        ("orphan_control", 2, "incomplete_vector_inventory"),
        ("unfinished_vector", 2, "incomplete_vector_inventory"),
        ("empty_vector_wal", 0, None),
        ("appended_vector_wal", 2, "directory_envelope_contents_changed"),
        ("missing_repair_stage", 2, "incomplete_directory_envelopes"),
        ("unknown_repair_root", 2, "incomplete_directory_envelopes"),
        ("partial_table", 2, "unverified_directory_envelope"),
        ("partial_journal", 2, "unverified_directory_envelope"),
        ("partial_stage", 2, "unverified_directory_envelope"),
        ("missing_archive", 2, "incomplete_directory_envelopes"),
        ("missing_raft_wal", 2, "incomplete_directory_envelopes"),
        ("missing_frozen_import", 2, "incomplete_directory_envelopes"),
        ("missing_frozen_image", 2, "incomplete_directory_envelopes"),
        ("missing_frozen_archive", 2, "incomplete_directory_envelopes"),
        ("invalid_frozen_import", 2, "invalid_directory_envelope_layout"),
        *((store, 2, "incomplete_directory_envelopes") for store in PROTECTED_STORES),
        ("duplicate", 2, "incomplete_directory_envelopes"),
        ("changed", 2, "directory_envelope_contents_changed"),
        ("new_envelope", 2, "directory_envelope_contents_changed"),
        ("late_rotation", 2, "unverified_directory_envelope"),
        ("bad_digest", 2, "unverified_directory_envelope"),
        ("active_checkpoint", 2, "unverified_directory_envelope"),
        ("invalid_checkpoint_inventory", 2, "unverified_directory_envelope"),
        ("symlink", 2, "invalid_directory_envelope_layout"),
        ("empty", 2, "empty_directory_envelope_root"),
        ("aliased_entry", 2, "unexpected_directory_envelope_path"),
    ],
)
def test_directory_envelope_coverage(
    tmp_path, monkeypatch, capsys, scenario, exit_code, reason
):
    root = tmp_path / "replica"
    group = root / "group-1"
    primary = group / "table-db"
    journal = primary / "change_journal"
    journal.mkdir(parents=True)
    (group / "table-directory-key.enrolled").touch()
    if scenario == "missing_frozen_image":
        image = (
            group
            / ("table-db.frozen-import-" + "ac" * 32 + ".generation-images")
            / ("ab" * 32)
        )
        image.mkdir(parents=True)
        (image / "generation-image.json").touch()
    if scenario == "missing_frozen_archive":
        image = primary / ("frozen-archive-" + "ac" * 32)
        image.mkdir(parents=True)
        (image / "manifest.bin").touch()
    if scenario in ("missing_frozen_import", "invalid_frozen_import"):
        digest = "ac" * 32 if scenario == "missing_frozen_import" else "bad"
        (group / f"table-db.frozen-import-{digest}.enrolled").touch()
    vector_member = {
        "omitted_vector": "indexes/vector-blocks/block-2-1.afvb",
        "orphan_control": "source-vectors/SOURCE_DIRECTORY",
        "unfinished_vector": "indexes/dense/posting-segments/segment-9.afps.tmp-7",
        "empty_vector_wal": "source-vectors/wal-3.afvw",
        "appended_vector_wal": "source-vectors/wal-3.afvw",
    }.get(scenario)
    if vector_member:
        vector_path = primary / ".repair-shadow-123-0" / vector_member
        vector_path.parent.mkdir(parents=True)
        vector_path.write_bytes(b"" if scenario.endswith("_wal") else b"retained")
    first = primary / "directory.key"
    second = journal / "directory.key"
    first.write_bytes(b"encrypted primary")
    second.write_bytes(b"encrypted journal")
    ring = tmp_path / "keyring"
    ring.touch()
    entries = [
        {
            "ref": ref,
            "format": "directory_key",
            "path": str(path.relative_to(tmp_path)),
            "owner": ref,
            "sha256": hashlib.sha256(path.read_bytes()).hexdigest(),
        }
        for ref, path in (("primary", first), ("journal", second))
    ]
    if scenario == "omitted":
        entries.pop()
    # Index WALs inherit protection from the primary.
    index_owner = primary
    if scenario in ("missing_index_owner", "partial_stage"):
        index_owner = group / "table-db.restore-stage-f-1"
    if scenario == "partial_stage":
        index_owner.mkdir()
        staged = index_owner / "directory.key"
        staged.write_bytes(first.read_bytes())
        entries.append(dict(entries[0], ref="stage", path=str(staged)))
    orphan = {
        "orphan_text_segment": "indexes/text/segments/1.seg",
        "orphan_repair_graph": ".repair-shadow-123-0/indexes/dense/leann.store",
        "orphan_split_graph": ".shadow-123/indexes/dense/leann.replica",
        "orphan_split_wal": ".shadow-123/indexes/body/wal/wal.protection",
    }.get(scenario)
    if orphan:
        member = group / "table-db.restore-stage-1-a" / orphan
        member.parent.mkdir(parents=True)
        member.write_bytes(b"retained without a WAL")
    if scenario == "split_index":
        index_owner = primary / ".shadow-123"
    if scenario == "invalid_split_root":
        index_owner = primary / ".shadow-123.partial"
    if scenario == "missing_repair_stage":
        index_owner = group / "table-db.restore-stage-1-a" / ".repair-shadow-123-0"
    if scenario == "unknown_repair_root":
        index_owner = primary / ".repair-shadow-other"
    if scenario == "repaired_index":
        for generation in ("123-0", "fresh-1efe8d1c4698-1", "ab" * 16):
            wal = primary / f".repair-shadow-{generation}" / "indexes" / "body" / "wal"
            wal.mkdir(parents=True)
            (wal / "wal.protection").write_bytes(bytes(64))
    index_wal = index_owner / "indexes" / "full_text_index_v0" / "wal"
    index_wal.mkdir(parents=True)
    if scenario not in ("partial_stage", "late_rotation"):
        (index_wal / "wal.protection").write_bytes(bytes(64))
    if scenario in ("omitted_secondary", "unmarked_secondary"):
        if scenario == "omitted_secondary":
            entries[0]["secondary_index_version"] = 6
        (index_wal / "wal").mkdir()
        (index_wal / "wal/00000000000000000001.log").write_bytes(b"omitted")
    if scenario == "nested_wal":
        nested = index_wal.parent / "nested/wal"
        nested.mkdir(parents=True)
        (nested / "wal.protection").write_bytes(bytes(64))
    if scenario == "unknown_artifact":
        (index_wal.parent / "future-format").write_bytes(b"unverified")
    if scenario in PROTECTED_STORES:
        store = root / scenario
        store.mkdir(parents=True)
        (store / "wal.protection").touch()
    if scenario == "missing_raft_wal":
        wal = group / "node-4" / "raft-log" / "state-wal"
        wal.mkdir(parents=True)
        (wal / "wal.protection").touch()
    if scenario == "missing_archive":
        archived = root / "quepaxa-history-archives" / "42-1" / "wal"
        archived.mkdir(parents=True)
        (archived / "wal.protection").touch()
    if scenario == "missing_enrolled":
        entries.pop()
        second.unlink()
    if scenario == "duplicate":
        entries.append({**entries[1], "ref": "journal-duplicate"})
    if scenario == "bad_digest":
        entries[1]["sha256"] = "0" * 64
    if scenario == "symlink":
        (group / "follow").symlink_to(tmp_path, target_is_directory=True)
    if scenario == "empty":
        # A declared physical primary without its covering root is rejected
        # at argument validation. Keep an unrelated copy for the empty scan.
        entries = entries[1:]
        root = tmp_path / "wrong-root"
        root.mkdir()
    if scenario == "aliased_entry":
        other = tmp_path / "elsewhere"
        (other / "deep").mkdir(parents=True)
        # The copy's spelling normalizes to the actual journal entry but
        # resolving through a symlink and .. reads a different physical file.
        alias_outside = tmp_path / "alias"
        alias_outside.symlink_to(other / "deep", target_is_directory=True)
        entries[1]["path"] = str(
            tmp_path
            / "alias"
            / ".."
            / root.name
            / "group-1"
            / "table-db"
            / "change_journal"
            / "directory.key"
        )
        alternate = other / "replica" / "group-1" / "table-db" / "change_journal"
        alternate.mkdir(parents=True)
        (alternate / "directory.key").write_bytes(second.read_bytes())

    if scenario not in ("empty", "unmarked_secondary", "symlink"):
        entries[0]["secondary_index_version"] = 6
        for marker in primary.glob("**/indexes/*/wal/wal.protection"):
            name = marker.parent.parent.name
            marker.write_bytes(hashlib.sha512(name.encode()).digest())
            entries.append(
                dict(
                    ref=str(marker),
                    format="directory_manifest_artifact",
                    path=str(marker),
                    kind="wal_protection",
                    manifest_id=0,
                    sequence=0,
                    lsm_scope="text_wal",
                    index_name=name,
                    owner="primary",
                    envelope=str(first),
                    envelope_sha256=entries[0]["sha256"],
                    sha256=hashlib.sha256(marker.read_bytes()).hexdigest(),
                )
            )

    journal_receipts = {}
    if second.exists() and scenario not in ("empty", "omitted", "aliased_entry"):
        (journal / "wal").mkdir()
        for name, kind, contents in (
            ("wal.protection", "wal_protection", bytes(64)),
            ("wal/index", "wal_current", bytes(16) + bytes([1]) + bytes(51)),
            ("manifest.bin", "sealed", b"AFDMCK03" + bytes(80)),
        ):
            path = journal / name
            path.write_bytes(contents)
            fields = dict(
                format="directory_manifest_artifact",
                kind=kind,
                manifest_id=0,
                sequence=0,
                envelope_sha256=entries[1]["sha256"],
                sha256=hashlib.sha256(contents).hexdigest(),
            )
            entries.append(
                dict(
                    fields,
                    ref=str(path),
                    path=str(path),
                    owner="journal",
                    envelope=str(second),
                )
            )
            journal_receipts[path] = dict(
                fields,
                size_bytes=len(contents),
                aes256_gcm_frames=int(kind == "sealed"),
                store_id=entries[1]["sha256"][:32],
                wrapping_key_id="old",
            )

    def verify_envelope(command, **_):
        requested = Path(command[3])
        digest = hashlib.sha256(requested.read_bytes()).hexdigest()
        if requested in journal_receipts:
            return subprocess.CompletedProcess(
                command, 0, stdout=json.dumps(journal_receipts[requested])
            )
        if command[2] == "verify-directory-manifest":
            report = dict(
                format="directory_manifest_artifact",
                kind="wal_protection",
                manifest_id=0,
                sequence=0,
                sha256=digest,
                envelope_sha256=entries[0]["sha256"],
                index_name=requested.parent.parent.name,
                lsm_scope="text_wal",
                size_bytes=64,
                aes256_gcm_frames=0,
                store_id=entries[0]["sha256"][:32],
                wrapping_key_id="successor",
            )
            return subprocess.CompletedProcess(command, 0, stdout=json.dumps(report))
        if requested == first and scenario == "appended_vector_wal":
            vector_path.write_bytes(b"new frame")
        if requested == first and scenario == "changed":
            first.write_bytes(b"replacement envelope")
        if requested == first and scenario == "new_envelope":
            (group / "directory.key").write_bytes(b"unlisted during audit")
        primary_only = {
            "partial_table": first,
            "partial_journal": second,
            "partial_stage": index_owner / "directory.key",
        }.get(scenario)
        report = {
            "format": "directory_key",
            "sha256": digest,
            "index_format": "primary" if requested == primary_only else "graph",
            "required_wal_cipher": "aes256-gcm",
            "store_id": "12" * 16 if scenario == "shared_store_id" else digest[:32],
            "wrapping_key_id": "old" if requested == second else "successor",
        }
        if requested == first:
            if scenario == "active_checkpoint":
                report["pinned_checkpoints"] = [
                    {"wrapping_key_id": "retired", "pins": 1}
                ]
            elif scenario == "invalid_checkpoint_inventory":
                report["pinned_checkpoints"] = False
        return subprocess.CompletedProcess(command, 0, stdout=json.dumps(report))

    inventory = tmp_path / "inventory.json"
    inventory.write_text(json.dumps(dict(version=1, copies=entries)))
    monkeypatch.setattr(retention.subprocess, "run", verify_envelope)
    if scenario == "late_rotation":
        original = retention.reconcile_directory_envelopes

        def rotate(*args, **kwargs):
            coverage = original(*args, **kwargs)
            ring.write_bytes(b"new keyring")
            return coverage

        monkeypatch.setattr(retention, "reconcile_directory_envelopes", rotate)
    assert (
        retention.main(
            [
                str(inventory),
                "--directory-keyring",
                str(ring),
                "--retiring-key",
                "old" if scenario == "historical" else "retired",
                "--directory-envelope-root",
                str(root),
            ]
        )
        == exit_code
    )
    report = json.loads(capsys.readouterr().out)
    (coverage,) = report["directory_envelope_coverage"]
    if scenario == "complete":
        for row in report["copies"]:
            if row["format"] == "directory_key":
                assert row["index_format"] == "graph"
                assert row["required_wal_cipher"] == "aes256-gcm"
    if scenario == "shared_store_id":
        assert report["reason"] == "conflicting_directory_evidence"
        assert report["status"] == "unverified"
    if reason is None:
        assert coverage["status"] == "verified"
        assert coverage["envelope_count"] == 2
    else:
        assert coverage["status"] == "unverified"
        assert coverage["reason"] == reason
    if scenario == "omitted":
        assert coverage["unlisted_envelopes"] == [
            "group-1/table-db/change_journal/directory.key"
        ]
    if scenario == "missing_index_owner":
        assert coverage["missing_enrollment_envelopes"] == [
            "group-1/table-db.restore-stage-f-1/directory.key"
        ]
    if scenario == "missing_raft_wal":
        assert coverage["missing_enrollment_envelopes"] == [
            "group-1/node-4/raft-log/state-wal/directory.key"
        ]
    if scenario == "missing_archive":
        assert coverage["missing_enrollment_envelopes"] == [
            "quepaxa-history-archives/42-1/wal/directory.key"
        ]
    if scenario == "missing_enrolled":
        assert coverage["missing_enrollment_envelopes"] == [
            "group-1/table-db/change_journal/directory.key"
        ]


@pytest.mark.parametrize("failure", ["signature", "digest", "replacement"])
def test_native_backup_audit_rejects_incomplete_or_changed_evidence(
    native_inventory, monkeypatch, capsys, failure
):
    inventory, reports, calls, native_scan = native_inventory
    catalog, shard = reports
    if failure == "digest":
        reports[shard]["sha256"] = "0" * 64

    def intervene(command, **kwargs):
        if failure == "signature" and command[3] == "verify-manifest":
            raise subprocess.CalledProcessError(1, command)
        result = native_scan(command, **kwargs)
        if (
            failure == "replacement"
            and command[3] == "verify"
            and command[command.index("--input") + 1] == shard
        ):
            with catalog.open("ab") as file:
                file.write(b"changed")
        return result

    monkeypatch.setattr(retention.subprocess, "run", intervene)
    assert retention.main(native_audit_args(inventory, "archive-recovery")) == 2
    copy = json.loads(capsys.readouterr().out)["copies"][0]
    assert copy["status"] == "unverified"
    assert "wrappers" not in copy
    assert len(calls) == (0 if failure == "signature" else 3)


@pytest.mark.parametrize("replace_keyring", [False, True])
def test_native_reuses_only_unchanged_archive_and_keyring_verification(
    native_inventory, monkeypatch, capsys, replace_keyring
):
    inventory, _, calls, native_scan = native_inventory
    contents = json.loads(inventory.read_text())
    contents["copies"].append({**contents["copies"][0], "ref": "daily:2"})
    inventory.write_text(json.dumps(contents))

    def rotate_recovery_keyring(command, **kwargs):
        result = native_scan(command, **kwargs)
        if replace_keyring and len(calls) == 4:
            (inventory.parent / "shards").write_text('{"rotated":true}')
        return result

    monkeypatch.setattr(retention.subprocess, "run", rotate_recovery_keyring)
    assert retention.main(native_audit_args(inventory, "archive-recovery")) == (
        2 if replace_keyring else 1
    )
    copies = json.loads(capsys.readouterr().out)["copies"]
    if replace_keyring:
        assert [entry["status"] for entry in copies] == ["unverified", "unverified"]
    else:
        assert [entry["status"] for entry in copies] == ["requires_key", "requires_key"]
    assert [command[3] for command in calls] == [
        "verify-manifest",
        "verify",
        "verify",
        "verify-manifest",
    ]


@pytest.mark.parametrize("fault", [None, "unknown_profile", "reused_signatures"])
def test_native_profiles_bind_each_copy_to_its_policy_and_role_keyrings(
    native_inventory, monkeypatch, capsys, fault
):
    manifest, reports, _, _ = native_inventory
    root = manifest.parent
    profile_path = root / "profiles.json"
    profile_path.write_text(
        json.dumps(
            {
                "previous": dict(
                    policy="previous-policy",
                    catalog_keyring="previous-catalog",
                    shard_keyring="shards",
                ),
                "current": dict(
                    policy="active-policy",
                    catalog_keyring="catalog",
                    shard_keyring="shards",
                ),
            }
        )
    )
    for name in ("previous-policy", "previous-catalog"):
        (root / name).touch()
    inventory = json.loads(manifest.read_text())
    copy = inventory["copies"][0]
    copy.pop("policy")
    previous_pin = _native_policy(root / "previous-policy", 1)
    current_pin = _native_policy(root / "active-policy", 2)
    previous = dict(
        copy, ref="previous", recovery_profile="previous", manifest_trust=previous_pin
    )
    if fault != "reused_signatures":
        previous["signature_set"] = "previous.sigset"
        (root / previous["signature_set"]).write_bytes(b"previous signatures")
        previous_pin["signature_set_sha256"] = hashlib.sha256(
            b"previous signatures"
        ).hexdigest()
    inventory["copies"] = [
        previous,
        dict(
            copy, ref="current", recovery_profile="current", manifest_trust=current_pin
        ),
    ]
    if fault == "unknown_profile":
        inventory["copies"].append(
            dict(
                copy,
                ref="unknown",
                recovery_profile="unknown",
                manifest_trust=current_pin,
            )
        )
    manifest.write_text(json.dumps(inventory))
    commands = []

    def scan(command, **kwargs):
        if command[3] == "verify-manifest":
            used = command[command.index("--policy") + 1]
            assert used.parent == root
            previous = used.name == "previous-policy"
            report = dict(
                manifest_sha256=copy["sha256"],
                backup_id="daily",
                policy_generation=1 if previous else 2,
                manifest_trust=_cli_trust(command),
            )
        else:
            used = command[command.index("--keyring") + 1]
            assert used.parent == root
            report = reports[command[command.index("--input") + 1]]
        commands.append(used.name)
        return subprocess.CompletedProcess(command, 0, stdout=json.dumps(report))

    monkeypatch.setattr(retention.subprocess, "run", scan)
    assert retention.main(
        [
            *native_audit_args(manifest, "archive-recovery"),
            "--native-recovery-profiles",
            str(profile_path),
        ]
    ) == (2 if fault else 1)
    assert commands == [
        "previous-policy",
        "previous-catalog",
        "shards",
        "active-policy",
        "catalog",
    ]
    audit = json.loads(capsys.readouterr().out)
    result = audit["copies"]
    assert [entry["manifest_policy_generation"] for entry in result[:2]] == [1, 2]
    assert [entry["status"] for entry in result[:2]] == ["requires_key"] * 2
    if fault == "unknown_profile":
        assert result[-1]["reason"] == "missing_recovery_configuration"
    elif fault == "reused_signatures":
        assert audit["reason"] == "conflicting_retained_evidence"


@pytest.mark.parametrize(
    "scenario", ["complete", "missing_payload", "missing_envelope"]
)
def test_native_audit_checks_both_ciphers_across_all_signed_objects(
    native_inventory, capsys, scenario
):
    inventory, reports, _, _ = native_inventory
    missing_cipher = scenario.startswith("missing")
    if missing_cipher:
        reports[next(iter(reports))].pop(
            "cipher" if scenario == "missing_payload" else "envelope_cipher"
        )
    args = [
        *native_audit_args(inventory, None),
        "--retiring-archive-cipher",
        "aes256-gcm",
    ]
    assert retention.main(args) == (2 if missing_cipher else 1)
    result = json.loads(capsys.readouterr().out)
    assert result["retiring_archive_ciphers"] == ["aes256-gcm"]
    copy = result["copies"][0]
    if missing_cipher:
        assert copy["reason"] == "archive_cipher_unverified"
    else:
        assert copy["status"] == "uses_retiring_archive_cipher"
        assert copy["matched_archive_ciphers"] == ["aes256-gcm"]
        for field in ("archive_cipher", "envelope_cipher"):
            assert [wrapper[field] for wrapper in copy["wrappers"]] == [
                "aes256-gcm",
                "aes256-gcm",
            ]


@pytest.mark.parametrize(
    ("costs", "timeouts"),
    [((4, 0, 0), []), ((1, 3, 0), [3]), ((1, 1, 2), [3, 2])],
    ids=["authority", "manifest", "catalog"],
)
def test_per_copy_deadline_covers_native_dispatch_and_retry(
    native_inventory, monkeypatch, costs, timeouts
):
    from recovery import native

    inventory, _, calls, scan = native_inventory
    (copy,) = retention.inventory(inventory.read_bytes())
    args = SimpleNamespace(
        inventory=inventory,
        antfly="antfly",
        native_catalog_keyring=inventory.parent / "catalog",
        archive_keyring=inventory.parent / "shards",
        manifest_openssl_library=inventory.parent / "crypto",
        retiring_keys={"old"},
        timeout=4,
        max_input_bytes=None,
        max_expanded_bytes=None,
    )
    args.authority_pins = retention.pin_recovery_authorities([copy], args)
    now = 10
    clock = SimpleNamespace(monotonic=lambda: now)
    for module in (retention, repository, native):
        monkeypatch.setattr(module, "time", clock)
    current = retention.current_generations
    budgets = []

    def check(pins):
        nonlocal now
        if not calls:
            now += costs[0]
        return current(pins)

    def dispatch(command, **kwargs):
        nonlocal now
        budgets.append(kwargs["timeout"])
        result = scan(command, **kwargs)
        if len(calls) < len(costs):
            now += costs[len(calls)]
        return result

    monkeypatch.setattr(retention, "current_generations", check)
    monkeypatch.setattr(retention.subprocess, "run", dispatch)
    sources, cache = {}, {"prior": {}}
    result = retention.verify_with_deadline(copy, args, sources, cache)
    assert result == {"status": "unverified", "reason": "verification_timeout"}
    assert budgets == timeouts
    assert not sources and not cache

    # A new attempt gets its own budget and must authenticate every blob.
    costs = (1, 1, 1)
    calls.clear()
    budgets.clear()
    result = retention.verify_with_deadline(copy, args, sources, cache)
    assert result["status"] == "verified_other_key"
    assert budgets == [3, 2, 1]
    assert copy["ref"] in sources and len(cache) == 2


def test_per_copy_deadline_expires_during_cache_pinning(tmp_path, monkeypatch):
    from recovery import native

    marker = tmp_path / "cache" / "encrypted-v1" / "lake-range.key"
    marker.parent.mkdir(parents=True)
    marker.write_bytes(b"marker")
    ring = tmp_path / "ring"
    ring.write_bytes(b"ring")
    copy = {
        "ref": "cache",
        "path": "cache",
        "format": "lake_cache_key",
        "owner": "ab" * 32,
        "sha256": hashlib.sha256(marker.read_bytes()).hexdigest(),
    }
    args = SimpleNamespace(
        inventory=tmp_path / "inventory",
        timeout=1,
        antfly="antfly",
        max_input_bytes=None,
        lake_cache_keyring=ring,
    )
    args.authority_pins = retention.pin_recovery_authorities([copy], args)
    now = 10
    clock = SimpleNamespace(monotonic=lambda: now)
    pin = retention.recovery_generation

    def slow_pin(path):
        nonlocal now
        now += 1
        return pin(path)

    def late_scan(*args, **kwargs):
        pytest.fail("started a native verifier after the copy deadline")

    monkeypatch.setattr(retention, "time", clock)
    monkeypatch.setattr(native, "time", clock)
    monkeypatch.setattr(retention, "recovery_generation", slow_pin)
    monkeypatch.setattr(retention.subprocess, "run", late_scan)
    assert retention.verify_with_deadline(copy, args, {}, {}) == {
        "status": "unverified",
        "reason": "verification_timeout",
    }


def test_per_copy_deadline_charges_scratch_mount_probe(tmp_path, monkeypatch):
    from recovery import native

    now = 10
    probe = native.scratch_environment

    def slow_probe(root):
        nonlocal now
        now += 1
        return probe(root)

    def late_scan(*args, **kwargs):
        pytest.fail("started a native verifier after the staging probe timed out")

    monkeypatch.setattr(native, "time", SimpleNamespace(monotonic=lambda: now))
    monkeypatch.setattr(native, "scratch_environment", slow_probe)
    monkeypatch.setattr(native.subprocess, "run", late_scan)
    with pytest.raises(subprocess.TimeoutExpired):
        native.native_report(["antfly"], 1, scratch=tmp_path)


@pytest.mark.parametrize("elapsed", [0.9, 1.0, 1.1])
def test_per_copy_deadline_includes_cleanup_and_cache_publication(monkeypatch, elapsed):
    now = 10.0
    sources = {}
    cache = {}

    def scan(copy, args, verified_sources, blob_reports):
        nonlocal now
        verified_sources[copy["ref"]] = ["generation"]
        blob_reports["blob"] = "authenticated"
        now += elapsed
        return {"status": "verified_clear"}

    monkeypatch.setattr(retention, "time", SimpleNamespace(monotonic=lambda: now))
    monkeypatch.setattr(retention, "verify", scan)
    result = retention.verify_with_deadline(
        {"ref": "scan", "format": "native_repository"},
        SimpleNamespace(timeout=1, authority_pins={"scan": ()}),
        sources,
        cache,
    )
    if elapsed < 1:
        assert result == {"status": "verified_clear"}
        assert sources and cache
    else:
        assert result == {"status": "unverified", "reason": "verification_timeout"}
        assert not sources and not cache


@pytest.mark.parametrize(
    ("payload_format", "reason"),
    [
        (None, "archive_payload_unverified"),
        ("unknown_embedded", "archive_payload_unverified"),
        ("managed_embedded", "managed_inventory_required"),
    ],
)
def test_plain_archive_retirement_requires_non_managed_evidence(
    tmp_path, monkeypatch, capsys, payload_format, reason
):
    archive = tmp_path / "test.afe"
    archive.write_bytes(b"retained ciphertext")
    keyring = tmp_path / "keys"
    keyring.write_text("{}")
    digest = hashlib.sha256(archive.read_bytes()).hexdigest()
    inventory = tmp_path / "inventory.json"
    inventory.write_text(
        json.dumps(
            dict(
                version=1,
                copies=[
                    dict(ref="test", format="afe", path=archive.name, sha256=digest),
                ],
            )
        )
    )
    report = dict(
        format="afe", sha256=digest, stream_id="ab" * 16, wrapping_key_id="outer"
    )
    if payload_format is not None:
        report["payload_format"] = payload_format
    monkeypatch.setattr(
        retention.subprocess,
        "run",
        lambda command, **kwargs: subprocess.CompletedProcess(
            command, 0, stdout=json.dumps(report)
        ),
    )
    assert (
        retention.main(
            [
                str(inventory),
                "--archive-keyring",
                str(keyring),
                "--retiring-key",
                "inner",
            ]
        )
        == 2
    )
    assert json.loads(capsys.readouterr().out)["copies"][0]["reason"] == reason


def test_file_cipher_audit_uses_native_evidence_and_fails_closed_for_other_formats(
    tmp_path, monkeypatch, capsys
):
    source = tmp_path / "image"
    source.write_bytes(b"retained ciphertext")
    archive_keyring = tmp_path / "archive-keyring"
    file_keyring = tmp_path / "file-keyring"
    for keyring in (archive_keyring, file_keyring):
        keyring.write_text("{}")
    digest = hashlib.sha256(source.read_bytes()).hexdigest()
    manifest = tmp_path / "inventory.json"
    copy = dict(ref="copy:1", path=source.name, format="afe", sha256=digest)
    archive = dict(cipher="aes256-gcm", envelope_cipher="aes256-gcm")
    lite_cipher = {
        "cipher": "aes256-gcm",
        "envelope_cipher": "aes256-gcm",
    }

    directory = dict(
        format="directory_key",
        store_id="ab" * 16,
        sha256=digest,
        wrapping_key_id="active-key",
        index_format="graph",
        required_wal_cipher="aes256-gcm",
    )

    def native_scan(command, **kwargs):
        if "verify-directory-key" in command:
            return subprocess.CompletedProcess(command, 0, stdout=json.dumps(directory))
        if command[3] == "inspect":
            report = {
                "completeness": {"scan_complete": True},
                "inventory": {"documents": 3},
                "source": {
                    "format": "lite",
                    "sha256": digest,
                    "file_protection": {
                        "file_id": "ab" * 16,
                        "wrapping_key_id": "active-key",
                        **lite_cipher,
                    },
                },
            }
        else:
            report = dict(
                format="afe",
                payload_format="other",
                sha256=digest,
                stream_id="ab" * 16,
                wrapping_key_id="active-key",
                **archive,
            )
        return subprocess.CompletedProcess(command, 0, stdout=json.dumps(report))

    monkeypatch.setattr(retention.subprocess, "run", native_scan)
    manifest.write_text(json.dumps(dict(version=1, copies=[copy])))
    args = [
        str(manifest),
        "--archive-keyring",
        str(archive_keyring),
        "--retiring-archive-cipher",
    ]
    assert retention.main([*args, "aes256-gcm", "--retiring-key", "active-key"]) == 1
    result = json.loads(capsys.readouterr().out)["copies"][0]
    assert result["status"] == "requires_key"
    assert result["matched_archive_ciphers"] == ["aes256-gcm"]
    archive["envelope_cipher"] = "aes256-gcm"
    assert retention.main([*args, "aes256-gcm"]) == 1
    entry = json.loads(capsys.readouterr().out)["copies"][0]
    assert entry["archive_cipher"] == "aes256-gcm"
    assert entry["envelope_cipher"] == "aes256-gcm"
    assert entry["matched_archive_ciphers"] == ["aes256-gcm"]
    del archive["envelope_cipher"]
    assert retention.main([*args, "aes256-gcm"]) == 2
    assert (
        json.loads(capsys.readouterr().out)["copies"][0]["reason"]
        == "archive_cipher_unverified"
    )
    assert retention.main([*args[:-1], "--retiring-key", "active-key"]) == 1
    assert json.loads(capsys.readouterr().out)["copies"][0]["status"] == "requires_key"
    copy["format"] = "aflite"
    manifest.write_text(json.dumps(dict(version=1, copies=[copy])))
    physical_args = [
        "--file-keyring",
        str(file_keyring),
        "--staging-dir",
        str(tmp_path),
    ]
    assert retention.main([*args, "aes256-gcm", *physical_args]) == 1
    entry = json.loads(capsys.readouterr().out)["copies"][0]
    assert entry["envelope_cipher"] == "aes256-gcm"
    assert entry["archive_cipher"] == "aes256-gcm"
    assert entry["matched_archive_ciphers"] == ["aes256-gcm"]
    assert entry["status"] == "uses_retiring_archive_cipher"
    assert retained_model.local_dependencies(entry, True)[1] == {
        "aes256-gcm",
    }
    del entry["envelope_cipher"]
    with pytest.raises(ValueError):
        retained_model.local_dependencies(entry, True)
    del lite_cipher["envelope_cipher"]
    assert retention.main([*args, "aes256-gcm", *physical_args]) == 2
    assert (
        json.loads(capsys.readouterr().out)["copies"][0]["reason"]
        == "archive_cipher_unverified"
    )
    lite_cipher.clear()
    assert retention.main([*args, "aes256-gcm", *physical_args]) == 2
    assert (
        json.loads(capsys.readouterr().out)["copies"][0]["reason"]
        == "archive_cipher_unverified"
    )
    copy.update(format="directory_key", owner="directory-owner")
    manifest.write_text(json.dumps(dict(version=1, copies=[copy])))
    directory_args = [*args, "aes256-gcm", "--directory-keyring", str(file_keyring)]
    assert retention.main(directory_args) == 2
    assert (
        json.loads(capsys.readouterr().out)["copies"][0]["reason"]
        == "archive_cipher_unverified"
    )
    directory["envelope_cipher"] = "aes256-gcm"
    assert retention.main(directory_args) == 1
    blocked = json.loads(capsys.readouterr().out)["copies"][0]
    assert blocked["matched_archive_ciphers"] == ["aes256-gcm"]
    assert blocked["cipher_scope_complete"] is False
    assert retained_model.local_dependencies(blocked, True) == (
        {"active-key"},
        {"aes256-gcm"},
        False,
    )
    with pytest.raises(ValueError):
        retained_model.local_dependencies(
            {**blocked, "cipher_scope_complete": True}, True
        )


def _directory_envelope_fields(mode):
    if mode == "missing_envelope_cipher":
        return {}
    return {
        "envelope_cipher": {
            "envelope_only": "aes256-gcm",
            # Valid for a run but never for the wrapping record.
            "invalid_envelope_cipher": "chacha20-poly1305",
        }.get(mode, "aes256-gcm")
    }


@pytest.mark.parametrize(
    ("retiring", "mode", "exit_code", "status"),
    [
        ("aes256-gcm", "envelope_only", 1, "uses_retiring_archive_cipher"),
        ("aes256-gcm", "missing_envelope_cipher", 2, "unverified"),
        ("aes256-gcm", "invalid_envelope_cipher", 2, "unverified"),
        ("aes256-gcm", "wrong_envelope_digest", 2, "unverified"),
        ("aes256-gcm", "complete", 1, "uses_retiring_archive_cipher"),
        ("aes256-gcm", "changed_run", 2, "unverified"),
        ("aes256-gcm", "wrong_order_member", 2, "unverified"),
        ("aes256-gcm", "missing_run_ids", 2, "unverified"),
        ("aes256-gcm", "wrong_manifest_digest", 2, "unverified"),
        ("aes256-gcm", "boolean_run_id", 2, "unverified"),
        ("aes256-gcm", "missing_run_evidence", 2, "unverified"),
        ("aes256-gcm", "different_digest", 2, "unverified"),
    ],
)
@pytest.mark.parametrize(
    "scope", [None, "text_catalog", "graph_forward", "graph_reverse", "change_journal"]
)
def test_directory_checkpoint_audits_manifest_and_runs(
    tmp_path, monkeypatch, capsys, retiring, mode, exit_code, status, scope
):
    source = tmp_path / "checkpoint"
    runs = source / "runs"
    runs.mkdir(parents=True)
    run = runs / "1.tbl"
    envelope = tmp_path / "directory.key" if scope else source / "directory.key"
    # Distinguish the embedded envelope digest from the other cut members.
    envelope.write_bytes(b"wrappedkey")
    (source / "manifest.bin").write_bytes(b"manifest")
    run.write_bytes(b"retained-run")
    ring = tmp_path / "keyring"
    ring.touch()
    inventory = tmp_path / "inventory.json"
    envelope_digest = hashlib.sha256(envelope.read_bytes()).hexdigest()
    checkpoint_format = (
        "directory_index_checkpoint" if scope else "directory_primary_checkpoint"
    )
    name = "change_journal" if scope == "change_journal" else "profiles"
    identity = (
        {"lsm_scope": scope, "index_name": name, "envelope_sha256": envelope_digest}
        if scope
        else {}
    )
    inventory.write_text(
        json.dumps(
            {
                "version": 1,
                "copies": [
                    {
                        "ref": "cut1",
                        "path": source.name,
                        "format": checkpoint_format,
                        "owner": "primary",
                        "sha256": "ab" * 32,
                        **(
                            {
                                "envelope": envelope.name,
                                "manifest_sha256": hashlib.sha256(
                                    b"manifest"
                                ).hexdigest(),
                                **identity,
                            }
                            if scope
                            else {}
                        ),
                    }
                ],
            }
        )
    )

    def scan(command, **kwargs):
        expected = [
            "storage",
            "verify-directory-index-checkpoint"
            if scope
            else "verify-directory-checkpoint",
            source,
        ]
        if scope:
            expected.append(envelope)
        expected.extend(("primary", str(ring)))
        if scope:
            expected.extend(("--lsm-scope", scope, "--index-name", name))
        assert command[1:] == expected + ["--max-input-bytes", "100"]
        if mode == "changed_run":
            run.write_bytes(b"different bytes")
        report = dict(
            run_ids={"wrong_order_member": [2], "boolean_run_id": [True]}.get(
                mode, [1]
            ),
            format=checkpoint_format,
            manifest_cipher="aes256-gcm",
            size_bytes=30,
            store_id="cd" * 16,
            wrapping_key_id="key",
            sha256=("ff" if mode == "different_digest" else "ab") * 32,
            aes256_gcm_runs=int(mode != "missing_run_evidence"),
            **identity,
            **_directory_envelope_fields(mode),
        )
        if mode == "missing_run_ids":
            del report["run_ids"]
        if mode == "wrong_manifest_digest":
            report["manifest_sha256"] = "ff" * 32
        if mode == "wrong_envelope_digest":
            report["envelope_sha256"] = "ff" * 32
        elif mode != "missing_envelope_cipher":
            report["envelope_sha256"] = envelope_digest
        return subprocess.CompletedProcess(command, 0, stdout=json.dumps(report))

    monkeypatch.setattr(retention.subprocess, "run", scan)
    args = [
        str(inventory),
        "--directory-keyring",
        str(ring),
        "--max-input-bytes",
        "100",
    ]
    assert retention.main([*args, "--retiring-archive-cipher", retiring]) == exit_code
    result = json.loads(capsys.readouterr().out)["copies"][0]
    assert result["status"] == status
    if mode in ("complete", "envelope_only"):
        assert result["manifest_cipher"] == "aes256-gcm"
        assert result["envelope_cipher"] == ("aes256-gcm")
        assert result["run_ids"] == [1]
        assert result["run_cipher_counts"] == {"aes256-gcm": 1}
        assert result["envelope_sha256"] == envelope_digest
        for field, value in identity.items():
            assert result[field] == value
        assert result["matched_archive_ciphers"] == (
            [retiring] if exit_code == 1 else []
        )
        assert result["manifest_sha256"] == hashlib.sha256(b"manifest").hexdigest()
        # Keep the aggregate receipt unchanged. A different manifest
        # component must independently fail the pinned-file check.
        document = json.loads(inventory.read_bytes())
        document["copies"][0]["manifest_sha256"] = "ff" * 32
        inventory.write_text(json.dumps(document))
        assert retention.main([*args, "--retiring-key", "key"]) == 2
        mismatch = json.loads(capsys.readouterr().out)["copies"][0]
        assert mismatch["reason"] == "digest_mismatch"
    else:
        assert "run_cipher_counts" not in result
        if mode == "missing_envelope_cipher":
            # Older receipts can still prove wrapping-key dependencies.
            assert retention.main([*args, "--retiring-key", "key"]) == 1
            legacy = json.loads(capsys.readouterr().out)["copies"][0]
            assert legacy["status"] == "requires_key"
            assert "envelope_cipher" not in legacy


@pytest.mark.parametrize(
    "name", ["SOURCE_CHECKPOINT", "SOURCE_DIRECTORY", "GC_DEADLINE"]
)
@pytest.mark.parametrize("same_name", [True, False])
def test_directory_source_control_requires_original_name(
    tmp_path, monkeypatch, capsys, name, same_name
):
    control, envelope, keyring = (
        tmp_path / name for name in ("retained", "directory.key", "keys")
    )
    for path in (control, envelope, keyring):
        path.write_bytes(b"ciphertext")
    inventory = tmp_path / "inventory.json"
    copy = dict(
        ref="source",
        path=control.name,
        format="directory_source_control",
        owner="primary",
        envelope=envelope.name,
        sha256="aa" * 32,
        envelope_sha256="bb" * 32,
        control_name=name,
    )
    inventory.write_text(json.dumps({"version": 1, "copies": [copy]}))

    def scan(command, **kwargs):
        assert command[1:] == [
            "storage",
            "verify-directory-source-control",
            control,
            envelope,
            "primary",
            str(keyring),
            name,
            "--max-input-bytes",
            "200",
        ]
        report = dict(
            format=copy["format"],
            size_bytes=10,
            store_id="cc" * 16,
            wrapping_key_id="wrapping",
            sha256=copy["sha256"],
            envelope_sha256=copy["envelope_sha256"],
            control_cipher="aes256-gcm",
            envelope_cipher="aes256-gcm",
            control_name=name
            if same_name
            else next(other for other in SOURCE_CONTROL_NAMES if other != name),
        )
        return subprocess.CompletedProcess(command, 0, stdout=json.dumps(report))

    monkeypatch.setattr(retention.subprocess, "run", scan)
    assert retention.main(
        [
            str(inventory),
            "--directory-keyring",
            str(keyring),
            "--retiring-archive-cipher",
            "aes256-gcm",
            "--max-input-bytes",
            "200",
        ]
    ) == (1 if same_name else 2)
    report = json.loads(capsys.readouterr().out)["copies"][0]
    if same_name:
        assert report["status"] == "uses_retiring_archive_cipher"
        assert report["control_name"] == name
        assert retained_model.local_dependencies(report, True)[1] == {
            "aes256-gcm",
            "aes256-gcm",
        }
    else:
        assert report["reason"] == "invalid_identity"


@pytest.mark.parametrize("kind", ["exact_vector", "source_vector", "hbc_posting"])
@pytest.mark.parametrize(
    ("mode", "failure"),
    [
        ("complete", None),
        ("legacy_posting_checksum", None),
        ("native_complete", None),
        ("native_displaced_wal", "index_control_path_mismatch"),
        ("native_displaced_segment", "index_control_path_mismatch"),
        ("native_swapped_wals", "index_control_path_mismatch"),
        ("relabel_active", "index_control_wal_path_mismatch"),
        ("relabel_sealed", "index_control_wal_path_mismatch"),
        ("empty_active", None),
        ("missing_active", "index_control_extent_mismatch"),
        ("wrong_length", "index_control_extent_mismatch"),
        ("frames_only", "index_control_extent_mismatch"),
        ("physical_prefix", "index_control_extent_mismatch"),
        ("physical_end", "index_control_extent_mismatch"),
        ("wrong_store", "index_control_extent_mismatch"),
        ("wrong_wal_cipher", "index_control_extent_mismatch"),
        ("wrong_segment_cipher", "index_control_segment_mismatch"),
        ("duplicate_extent", "index_control_extent_mismatch"),
        ("extra_extent", "index_control_extent_mismatch"),
        ("unlinked_extent", "index_control_extent_mismatch"),
        ("missing_segment", "index_control_segment_mismatch"),
        ("wrong_segment_identity", "index_control_segment_mismatch"),
        ("wrong_segment_descriptor", "index_control_segment_mismatch"),
        ("wrong_segment_checksum", "index_control_segment_mismatch"),
        ("duplicate_segment", "index_control_segment_mismatch"),
        ("extra_segment", "index_control_segment_mismatch"),
        ("invalid_metadata", "invalid_identity"),
        ("changed_control", "source_changed"),
    ],
)
def test_index_control_requires_authenticated_member_inventory(
    tmp_path, monkeypatch, capsys, kind, mode, failure
):
    native = mode.startswith("native_")
    root = tmp_path
    if native:
        root /= {
            "exact_vector": "vector-blocks",
            "source_vector": "source-vectors",
            "hbc_posting": "indexes/profiles/posting-segments",
        }[kind]
        root.mkdir(parents=True)
    control = root / "CURRENT"
    envelope = tmp_path / "directory.key"
    keyring = tmp_path / "keyring"
    for path in (control, envelope, keyring):
        path.write_bytes(b"retained")
    index = {"index_name": "profiles"} if kind == "hbc_posting" else {}
    identity = {
        "kind": kind,
        "owner": "primary",
        "envelope": envelope.name,
        "sha256": hashlib.sha256(control.read_bytes()).hexdigest(),
        "envelope_sha256": "bb" * 32,
        **index,
    }
    copies = [
        dict(
            identity,
            ref="control",
            path=str(control.relative_to(tmp_path)),
            format="directory_index_control",
        )
    ]
    sealed = {
        "generation": 3 if mode != "invalid_metadata" else 4,
        "committed_bytes": 20,
    }
    active = {
        "generation": 4,
        "committed_bytes": 0 if mode in ("empty_active", "relabel_active") else 10,
    }
    entries = [(3, 21 if mode == "wrong_length" else 20)]
    if mode not in ("empty_active", "missing_active"):
        entries.append((4, 10))
    if mode == "duplicate_extent":
        entries.append((3, 20))
    if mode == "extra_extent":
        entries.append((5, 10))
    wal_copies = {}
    for number, (generation, committed_bytes) in enumerate(entries):
        relabel = (mode, generation) in (("relabel_active", 4), ("relabel_sealed", 3))
        segment = (
            index_controls.wal_member_path(control, kind, generation)
            if relabel
            else tmp_path / f"{number}.log"
        )
        if native:
            filename_generation = (
                7 - generation if mode == "native_swapped_wals" else generation
            )
            segment = index_controls.wal_member_path(control, kind, filename_generation)
            if mode == "native_displaced_wal":
                segment = tmp_path / segment.name
        segment.write_bytes(f"wal-{number:04}".encode())
        copy = dict(
            identity,
            ref=f"wal-{number}",
            sha256=hashlib.sha256(segment.read_bytes()).hexdigest(),
            path=str(segment.relative_to(tmp_path)),
            format="directory_index_wal",
            generation=generation,
            committed_bytes=committed_bytes,
        )
        if not relabel and (mode != "unlinked_extent" or number != 0):
            copy["control_ref"] = "control"
        copies.append(copy)
        wal_copies[segment] = copy
    sharded = kind != "hbc_posting"
    segment_descriptor = {
        "generation": 9,
        **({"shard": 2, "logical_bytes": 19} if sharded else {}),
    }
    if not sharded and mode == "legacy_posting_checksum":
        segment_descriptor["segment_checksum"] = 31
    else:
        segment_descriptor["admission_checksum"] = 73
    segment_copies = {}
    segment_ids = [] if mode == "missing_segment" else [9]
    if mode == "duplicate_segment":
        segment_ids.append(9)
    if mode == "extra_segment":
        segment_ids.append(10)
    if mode == "wrong_segment_identity" or (
        mode == "wrong_segment_descriptor" and not sharded
    ):
        segment_ids = [10]
    for number, segment_id in enumerate(segment_ids):
        path = tmp_path / f"{number}.segment"
        if native:
            path = root / (
                f"block-{segment_id}-2.afvb"
                if sharded
                else f"segment-{segment_id}.afps"
            )
            if mode == "native_displaced_segment":
                path = tmp_path / path.name
        path.write_bytes(f"seg-{number:04}".encode())
        entry = dict(
            identity,
            ref=f"segment-{number}",
            sha256=hashlib.sha256(path.read_bytes()).hexdigest(),
            path=str(path.relative_to(tmp_path)),
            format="directory_index_artifact",
            kind=index_controls.CONTROL_SEGMENT_KINDS[kind],
            artifact_id=segment_id,
            control_ref="control",
        )
        if sharded:
            entry["shard"] = 2
        segment_copies[path] = entry
        copies.append(entry)
    inventory = tmp_path / "inventory.json"
    inventory.write_text(json.dumps({"version": 1, "copies": copies}))

    def scan(command, **kwargs):
        source = command[3]
        if source == control:
            expected = [
                "storage",
                "verify-directory-index-control",
                control,
                envelope,
                "primary",
                str(keyring),
                kind,
            ]
            report = dict(
                format="directory_index_control",
                control_cipher="aes256-gcm",
                active_extent=active,
                sealed_extents=[sealed],
                segments=[segment_descriptor],
            )
        elif source in segment_copies:
            copy = segment_copies[source]
            expected = [
                "storage",
                "verify-directory-index-artifact",
                source,
                envelope,
                "primary",
                str(keyring),
                copy["kind"],
                str(copy["artifact_id"]),
                str(copy["shard"]) if sharded else index["index_name"],
            ]
            report = dict(
                format=copy["format"],
                artifact_id=copy["artifact_id"],
                index_cipher="aes256-gcm",
                logical_bytes=20 if mode == "wrong_segment_descriptor" else 19,
                admission_checksum=74 if mode == "wrong_segment_checksum" else 73,
            )
            if sharded:
                report["shard"] = copy["shard"]
            else:
                report["segment_checksum"] = 31
        else:
            copy = wal_copies[source]
            expected = [
                "storage",
                "verify-directory-index-wal",
                source,
                envelope,
                "primary",
                str(keyring),
                kind,
                str(copy["generation"]),
                str(copy["committed_bytes"]),
            ]
            report = dict(
                format="directory_index_wal",
                generation=copy["generation"],
                committed_bytes=copy["committed_bytes"],
                aes256_gcm_records=1,
            )
            if mode == "physical_end":
                report["checkpoint_at_eof"] = True
            if mode == "physical_prefix":
                report["checkpoint_prefix"] = copy["committed_bytes"]
            if mode == "frames_only":
                # A physical scan cannot establish a control boundary,
                # even if a caller attaches the expected logical length.
                report["format"] = "directory_index_wal_frames"
            if mode == "changed_control":
                control.write_bytes(b"changed control")
        if index and source not in segment_copies:
            expected.extend(("--index-name", index["index_name"]))
        assert command[1:] == expected
        report.update(
            kind=segment_copies[source]["kind"] if source in segment_copies else kind,
            size_bytes=8,
            store_id=("dd" if mode == "wrong_store" and source != control else "cc")
            * 16,
            wrapping_key_id="key",
            sha256=hashlib.sha256(source.read_bytes()).hexdigest(),
            envelope_sha256="bb" * 32,
            envelope_cipher="aes256-gcm",
            **index,
        )
        if (mode == "wrong_wal_cipher" and source in wal_copies) or (
            mode == "wrong_segment_cipher" and source in segment_copies
        ):
            # Same envelope digest and key ID cannot imply different suites.
            report["envelope_cipher"] = "unsupported"
        return subprocess.CompletedProcess(command, 0, stdout=json.dumps(report))

    monkeypatch.setattr(retention.subprocess, "run", scan)
    assert retention.main(
        [
            str(inventory),
            "--directory-keyring",
            str(keyring),
            "--retiring-archive-cipher",
            "aes256-gcm",
        ]
    ) == (2 if failure else 1)
    report = json.loads(capsys.readouterr().out)
    if not failure:
        fleet.match_local_inventory(inventory.read_bytes(), report)
    result, *member_results = report["copies"]
    if failure:
        assert result["reason"] == failure
        assert "active_extent" not in result
        assert all(
            member["status"] == "unverified" and "control_ref" not in member
            for member, copy in zip(member_results, copies[1:])
            if "control_ref" in copy
        )
    else:
        assert result["status"] == "uses_retiring_archive_cipher"
        assert all(row["envelope_cipher"] == "aes256-gcm" for row in report["copies"])
        assert result["active_extent"] == active
        assert result["sealed_extents"] == [sealed]
        assert result["segments"] == [segment_descriptor]
        assert all(
            member["status"] == "uses_retiring_archive_cipher"
            and member["control_ref"] == "control"
            for member in member_results
        )


@pytest.mark.parametrize(
    ("mode", "exit_code", "status"),
    [
        ("mixed", 2, "unverified"),
        ("aes_only", 1, "uses_retiring_archive_cipher"),
        ("envelope_only", 1, "uses_retiring_archive_cipher"),
        ("missing_envelope_cipher", 2, "unverified"),
        ("invalid_envelope_cipher", 2, "unverified"),
        ("wrong_envelope", 2, "unverified"),
        ("changed_segment", 2, "unverified"),
        ("wrong_position", 2, "unverified"),
    ],
)
@pytest.mark.parametrize("kind", [None, "exact_vector", "source_vector", "hbc_posting"])
def test_directory_wal_retirement_requires_exact_envelope_and_segment(
    tmp_path, monkeypatch, capsys, mode, exit_code, status, kind
):
    segment = tmp_path / "segment.log"
    envelope = tmp_path / "directory.key"
    keyring = tmp_path / "keyring"
    for path in (segment, envelope, keyring):
        path.write_bytes(b"retained")
    format_name = "directory_index_wal" if kind else "directory_wal_segment"
    identity = (
        {"kind": kind, "generation": 4, "committed_bytes": 3}
        if kind
        else {"lane": "changefeed", "segment": 4}
    )
    if kind == "hbc_posting":
        identity["index_name"] = "profiles"
    manifest = tmp_path / "inventory.json"
    manifest.write_text(
        json.dumps(
            {
                "version": 1,
                "copies": [
                    {
                        "ref": "frozen-wal",
                        "path": segment.name,
                        "format": format_name,
                        "envelope": envelope.name,
                        "sha256": "aa" * 32,
                        "envelope_sha256": "bb" * 32,
                        "owner": "primary",
                        **identity,
                    }
                ],
            }
        )
    )

    def scan(command, **kwargs):
        expected = [
            "storage",
            "verify-directory-index-wal" if kind else "verify-directory-wal-segment",
            segment,
            envelope,
            "primary",
            str(keyring),
        ]
        expected.extend((kind, "4", "3") if kind else ("changefeed", "4"))
        if kind == "hbc_posting":
            expected.extend(("--index-name", "profiles"))
        assert command[1:] == expected + ["--max-input-bytes", "100"]
        if mode == "changed_segment":
            segment.write_bytes(b"different contents")
        report = dict(
            format=format_name,
            size_bytes=8,
            store_id="cc" * 16,
            wrapping_key_id="key",
            sha256="aa" * 32,
            envelope_sha256=("dd" if mode == "wrong_envelope" else "bb") * 32,
            aes256_gcm_records=1,
            **({"xchacha20_poly1305_records": 1} if mode == "mixed" else {}),
            **identity,
            **_directory_envelope_fields(mode),
        )
        if mode == "wrong_position":
            report["committed_bytes" if kind else "segment"] += 1
        return subprocess.CompletedProcess(command, 0, stdout=json.dumps(report))

    monkeypatch.setattr(retention.subprocess, "run", scan)
    assert (
        retention.main(
            [
                str(manifest),
                "--directory-keyring",
                str(keyring),
                "--retiring-archive-cipher",
                "aes256-gcm",
                "--max-input-bytes",
                "100",
            ]
        )
        == exit_code
    )
    result = json.loads(capsys.readouterr().out)["copies"][0]
    assert result["status"] == status
    if mode in ("aes_only", "envelope_only"):
        assert result["envelope_sha256"] == "bb" * 32
        assert result["envelope_cipher"] == ("aes256-gcm")
        assert result["matched_archive_ciphers"] == (["aes256-gcm"])
        assert result["wal_cipher_counts"]["aes256-gcm"] == 1
    else:
        assert "wal_cipher_counts" not in result


@pytest.mark.parametrize(
    ("kind", "mode", "exit_code", "status"),
    [
        ("sealed", "verified", 1, "uses_retiring_archive_cipher"),
        ("sealed", "wrong_count", 2, "unverified"),
        ("sealed", "wrong_sequence", 2, "unverified"),
        ("descriptor", "verified", 1, "uses_retiring_archive_cipher"),
        ("next", "verified", 1, "uses_retiring_archive_cipher"),
        ("next", "wrong_sequence", 2, "unverified"),
        ("descriptor", "wrong_count", 2, "unverified"),
        ("journal", "verified", 1, "uses_retiring_archive_cipher"),
        ("checkpoint", "verified", 1, "uses_retiring_archive_cipher"),
        ("journal", "wrong_sequence", 2, "unverified"),
        ("checkpoint", "wrong_count", 2, "unverified"),
        ("journal", "wrong_envelope", 2, "unverified"),
    ],
)
def test_directory_manifest_audit_covers_controls_and_payloads(
    tmp_path, monkeypatch, capsys, kind, mode, exit_code, status
):
    artifact = tmp_path / "manifest"
    envelope = tmp_path / "directory.key"
    keyring = tmp_path / "keyring"
    for path in (artifact, envelope, keyring):
        path.write_bytes(b"retained")
    size = {"descriptor": 64, "next": 56}.get(kind, 8)
    artifact.write_bytes(bytes(size))
    manifest_id = 0 if kind == "sealed" else 4
    sequence = 5 if kind == "next" else 0
    frames = 0 if kind in ("descriptor", "next") else 1
    inventory = tmp_path / "inventory.json"
    inventory.write_text(
        json.dumps(
            {
                "version": 1,
                "copies": [
                    {
                        "ref": "manifest:4",
                        "path": artifact.name,
                        "format": "directory_manifest_artifact",
                        "envelope": envelope.name,
                        "sha256": "aa" * 32,
                        "envelope_sha256": "bb" * 32,
                        "owner": "primary",
                        "kind": kind,
                        "manifest_id": manifest_id,
                        "sequence": sequence,
                    }
                ],
            }
        )
    )

    def scan(command, **kwargs):
        assert command[1:] == [
            "storage",
            "verify-directory-manifest",
            artifact,
            envelope,
            "primary",
            str(keyring),
            kind,
            str(manifest_id),
            str(sequence),
        ]
        report = dict(
            format="directory_manifest_artifact",
            size_bytes=size,
            store_id="cc" * 16,
            wrapping_key_id="key",
            kind=kind,
            manifest_id=manifest_id,
            sequence=sequence + int(mode == "wrong_sequence"),
            sha256="aa" * 32,
            envelope_sha256=("dd" if mode == "wrong_envelope" else "bb") * 32,
            envelope_cipher="aes256-gcm",
            aes256_gcm_frames=2 if mode == "wrong_count" else frames,
        )
        return subprocess.CompletedProcess(command, 0, stdout=json.dumps(report))

    monkeypatch.setattr(retention.subprocess, "run", scan)
    assert (
        retention.main(
            [
                str(inventory),
                "--directory-keyring",
                str(keyring),
                "--retiring-archive-cipher",
                "aes256-gcm",
            ]
        )
        == exit_code
    )
    result = json.loads(capsys.readouterr().out)["copies"][0]
    assert result["status"] == status
    if mode == "verified":
        assert result["envelope_cipher"] == "aes256-gcm"
        assert result["manifest_cipher_counts"] == {
            "aes256-gcm": frames,
        }
        (item,) = json.loads(inventory.read_bytes())["copies"]
        fleet.match_local_artifact(item, result)
        for invalid in (
            None,
            {"aes256-gcm": True},
            {"aes256-gcm": frames, "other": 0},
            {"aes256-gcm": 2**64 if kind == "journal" else 1 - frames},
        ):
            with pytest.raises(ValueError, match="manifest frame evidence"):
                fleet.match_local_artifact(
                    item, dict(result, manifest_cipher_counts=invalid)
                )
        if kind == "journal":
            with pytest.raises(ValueError, match="manifest frame evidence"):
                fleet.match_local_artifact(
                    dict(item, sequence=2**64 - 1), dict(result, sequence=2**64 - 1)
                )
        assert result["sequence"] == sequence
    else:
        assert "manifest_cipher_counts" not in result


@pytest.mark.parametrize(
    ("kind", "cipher", "valid_selector", "exit_code"),
    [
        ("text_segment", "aes256-gcm", True, 1),
        ("leann_graph", "aes256-gcm", True, 1),
        ("active_index_root", "aes256-gcm", True, 1),
        ("active_index_root", "aes256-gcm", False, 2),
        ("exact_vector_block", "aes256-gcm", True, 1),
        ("source_vector_block", "aes256-gcm", True, 1),
        ("hbc_posting_segment", "aes256-gcm", True, 1),
        ("exact_vector_block", "aes256-gcm", False, 2),
        ("source_vector_block", "aes256-gcm", False, 2),
        ("text_segment", "aes256-gcm", False, 2),
    ],
)
def test_directory_index_audit_requires_the_format_specific_scope(
    tmp_path, monkeypatch, capsys, kind, cipher, valid_selector, exit_code
):
    artifact, envelope, keyring = (
        tmp_path / name for name in ("artifact", "directory.key", "keyring")
    )
    for path in (artifact, envelope, keyring):
        path.write_bytes(b"retained")
    inventory = tmp_path / "inventory.json"
    vector = kind in ("exact_vector_block", "source_vector_block")
    identity = 0 if kind in ("leann_graph", "active_index_root") else 4
    selector = "shard" if vector else "index_name"
    expected_selector = 7 if vector else "profiles"
    selector_report = (
        expected_selector if valid_selector else (8 if vector else "visits")
    )
    manifest = {
        "ref": "index:4",
        "path": artifact.name,
        "format": "directory_index_artifact",
        "envelope": envelope.name,
        "sha256": "aa" * 32,
        "envelope_sha256": "bb" * 32,
        "owner": "primary",
        "kind": kind,
        "artifact_id": identity,
        selector: expected_selector,
    }
    inventory.write_text(json.dumps({"version": 1, "copies": [manifest]}))

    def scan(command, **kwargs):
        assert command[1:] == [
            "storage",
            "verify-directory-index-artifact",
            artifact,
            envelope,
            "primary",
            str(keyring),
            kind,
            str(identity),
            str(expected_selector),
        ]
        report = dict(
            format="directory_index_artifact",
            size_bytes=8,
            store_id="cc" * 16,
            wrapping_key_id="key",
            kind=kind,
            artifact_id=identity,
            sha256="aa" * 32,
            envelope_sha256="bb" * 32,
            envelope_cipher="aes256-gcm",
            index_cipher=cipher,
            **{selector: selector_report},
        )
        if kind == "active_index_root":
            report.update(target_sha256="cd" * 32, native_v2=False)
        return subprocess.CompletedProcess(command, 0, stdout=json.dumps(report))

    monkeypatch.setattr(retention.subprocess, "run", scan)
    assert (
        retention.main(
            [
                str(inventory),
                "--directory-keyring",
                str(keyring),
                "--retiring-archive-cipher",
                "aes256-gcm",
            ]
        )
        == exit_code
    )
    result = json.loads(capsys.readouterr().out)["copies"][0]
    if exit_code == 2:
        assert result["reason"] == "invalid_identity"
        assert "index_cipher" not in result
    else:
        if kind == "active_index_root":
            assert result["target_sha256"] == "cd" * 32
        assert result["index_cipher"] == cipher
        assert retained_model.local_dependencies(result, True)[1] == {
            cipher,
            "aes256-gcm",
        }
        assert result[selector] == expected_selector
        assert result["matched_archive_ciphers"] == ([cipher] if exit_code == 1 else [])


@pytest.mark.parametrize(
    ("format_name", "scope", "reported_scope", "exit_code"),
    [
        ("directory_wal_segment", "text_wal", "text_wal", 1),
        ("directory_manifest_artifact", "text_catalog", "text_catalog", 1),
        ("directory_index_artifact", "sparse", "sparse", 1),
        ("directory_index_artifact", "hbc_compatibility", "sparse", 2),
        ("directory_wal_segment", "text_wal", None, 2),
        ("directory_wal_segment", "graph_forward", "graph_forward", 1),
        ("directory_wal_segment", "graph_reverse", "graph_reverse", 1),
        ("directory_wal_segment", "graph_reverse", "graph_forward", 2),
        ("directory_manifest_artifact", "graph_forward", "graph_forward", 1),
        ("directory_manifest_artifact", "graph_reverse", "graph_reverse", 1),
        ("directory_manifest_artifact", "graph_forward", "graph_reverse", 2),
        ("directory_index_artifact", "graph_forward", "graph_forward", 1),
        ("directory_index_artifact", "graph_reverse", "graph_reverse", 1),
        ("directory_index_artifact", "graph_reverse", "graph_forward", 2),
        ("directory_wal_segment", "change_journal", "change_journal", 1),
        ("directory_manifest_artifact", "change_journal", "change_journal", 1),
        ("directory_index_artifact", "change_journal", "change_journal", 1),
        ("directory_index_artifact", "change_journal", "text_wal", 2),
    ],
)
def test_derived_index_lsm_audit_requires_scope_and_logical_index_name(
    tmp_path, monkeypatch, capsys, format_name, scope, reported_scope, exit_code
):
    artifact, envelope, keyring = (
        tmp_path / name for name in ("artifact", "directory.key", "keyring")
    )
    for path in (artifact, envelope, keyring):
        path.write_bytes(b"retained")
    inventory = tmp_path / "inventory.json"
    name = "change_journal" if scope == "change_journal" else "profiles"
    common = {
        "ref": "index",
        "path": artifact.name,
        "format": format_name,
        "envelope": envelope.name,
        "sha256": "aa" * 32,
        "envelope_sha256": "bb" * 32,
        "owner": "primary",
        "lsm_scope": scope,
        "index_name": name,
    }
    position = {
        "directory_wal_segment": {"lane": "main", "segment": 4},
        "directory_manifest_artifact": {
            "kind": "journal",
            "manifest_id": 6,
            "sequence": 9,
        },
        "directory_index_artifact": {"kind": "lsm_run", "artifact_id": 12},
    }[format_name]
    inventory.write_text(json.dumps({"version": 1, "copies": [{**common, **position}]}))
    command_tail = {
        "directory_wal_segment": [
            "main",
            "4",
            "--lsm-scope",
            scope,
            "--index-name",
            name,
        ],
        "directory_manifest_artifact": [
            "journal",
            "6",
            "9",
            "--lsm-scope",
            scope,
            "--index-name",
            name,
        ],
        "directory_index_artifact": ["lsm_run", "12", name, "--lsm-scope", scope],
    }[format_name]
    command_name = {
        "directory_wal_segment": "verify-directory-wal-segment",
        "directory_manifest_artifact": "verify-directory-manifest",
        "directory_index_artifact": "verify-directory-index-artifact",
    }[format_name]

    def scan(command, **kwargs):
        assert command[1:] == [
            "storage",
            command_name,
            artifact,
            envelope,
            "primary",
            str(keyring),
            *command_tail,
        ]
        report = {
            **common,
            **position,
            "lsm_scope": reported_scope,
            "size_bytes": 8,
            "store_id": "cc" * 16,
            "wrapping_key_id": "key",
            "envelope_cipher": "aes256-gcm",
            **{
                "directory_wal_segment": {"aes256_gcm_records": 1},
                "directory_manifest_artifact": {"aes256_gcm_frames": 1},
                "directory_index_artifact": {"index_cipher": "aes256-gcm"},
            }[format_name],
        }
        return subprocess.CompletedProcess(command, 0, stdout=json.dumps(report))

    monkeypatch.setattr(retention.subprocess, "run", scan)
    assert (
        retention.main(
            [
                str(inventory),
                "--directory-keyring",
                str(keyring),
                "--retiring-archive-cipher",
                "aes256-gcm",
            ]
        )
        == exit_code
    )
    result = json.loads(capsys.readouterr().out)["copies"][0]
    if exit_code == 1:
        assert result["lsm_scope"] == scope and result["index_name"] == name
        assert result["matched_archive_ciphers"] == ["aes256-gcm"]
        if scope in ("graph_forward", "graph_reverse", "change_journal"):
            (dependency,) = retained_model.retained_dependencies(
                result, True
            ).components
            assert dependency.role == scope
            assert dependency.member == name
            assert dependency.key_reference == "key"
            assert dependency.ciphers == {"aes256-gcm"}
        if scope == "change_journal":
            bad = {**common, **position, "index_name": "some-index"}
            with pytest.raises(ValueError, match="invalid index LSM scope"):
                retention.inventory(json.dumps({"version": 1, "copies": [bad]}))
            for invalid in ({"format": "directory_key"}, {"index_name": "some-index"}):
                with pytest.raises(ValueError, match="invalid index LSM scope"):
                    retained_model.retained_dependencies({**result, **invalid}, True)
    else:
        assert result["reason"] == "invalid_identity"
        assert "lsm_scope" not in result


@pytest.mark.parametrize(
    ("format_name", "ordinary_tables"),
    [
        ("managed_afe", "ordinary"),
        ("managed_afe", ["ordinary", "ordinary"]),
        ("managed_afe", ["reports"]),
        ("afe", ["ordinary"]),
    ],
)
def test_mixed_archive_inventory_rejects_invalid_classification(
    format_name, ordinary_tables
):
    copy = dict(
        ref="mixed",
        path="archive.afe",
        format=format_name,
        sha256="ab" * 32,
        tables=["reports"],
        ordinary_tables=ordinary_tables,
    )
    with pytest.raises(ValueError, match="managed_afe"):
        retention.inventory(json.dumps(dict(version=1, copies=[copy])))


MANAGED_TABLE_CIPHERS = (
    "file_cipher",
    "file_envelope_cipher",
    "file_scope_cipher",
    "field_envelope_cipher",
    "field_value_cipher",
)


@pytest.mark.parametrize(
    ("mode", "exit_code", "status"),
    [
        ("complete", 1, "requires_key"),
        ("changed_keyring", 2, "unverified"),
        ("failed_restore", 2, "unverified"),
        ("late_restore", 2, "unverified"),
        ("unexpected_tables", 2, "unverified"),
        ("unexpected_key", 2, "unverified"),
        ("invalid_field_value_cipher", 2, "unverified"),
        ("retiring_cipher", 1, "uses_retiring_archive_cipher"),
        *[
            (f"missing_{field}", 2, "unverified")
            for field in ("envelope_cipher", *MANAGED_TABLE_CIPHERS)
        ],
    ],
)
def test_managed_archive_audits_restored_keys_and_cleans_scratch(
    tmp_path, monkeypatch, capsys, mode, exit_code, status
):
    source = tmp_path / "table.afe"
    source.write_bytes(b"retained ciphertext")
    digest = hashlib.sha256(source.read_bytes()).hexdigest()
    manifest = tmp_path / "inventory.json"
    manifest.write_text(
        json.dumps(
            dict(
                version=1,
                copies=[
                    dict(
                        ref="copy:1",
                        path=source.name,
                        format="managed_afe",
                        sha256=digest,
                        tables=["reports"],
                    )
                ],
            )
        )
    )
    options = tmp_path / "options.json"
    options.write_text(json.dumps(dict(file_keyring="file", field_keyring="field")))
    for name in ("file", "field", "archive", "operator"):
        (tmp_path / name).touch()
    scratch = tmp_path / "scratch"
    scratch.mkdir()

    target = "aes256-gcm"
    cipher_audit = mode.endswith("_cipher")
    now = 100
    if mode == "late_restore":
        monkeypatch.setattr(retention.time, "monotonic", lambda: now)

    def scan(command, **kwargs):
        nonlocal now
        if Path(command[2]).name == "managed_restore_worker.py":
            assert Path(command[5]).parent == scratch
            assert all(
                kwargs["env"][key] == str(command[5])
                for key in ("TMPDIR", "TMP", "TEMP")
            )
            assert command[7] == digest
            sent_options, tables, ordinary_tables = json.loads(kwargs["input"])
            assert tables == ["reports"]
            assert ordinary_tables == []
            assert sent_options["field_keyring"] == str(tmp_path / "field")
            (Path(command[5]) / "temporary-database").touch()
            if mode == "failed_restore":
                raise subprocess.TimeoutExpired(command, kwargs["timeout"])
            if mode == "late_restore":
                now += kwargs["timeout"]
            if mode == "changed_keyring":
                (tmp_path / "field").write_bytes(b"changed")
            report = (
                []
                if mode == "unexpected_tables"
                else [
                    dict(
                        file_id="cd" * 16,
                        policy_id="ef" * 16,
                        file_wrapping_key_id="file",
                        field_wrapping_key_id="retiring",
                    )
                ]
            )
            if mode == "unexpected_key":
                report[0].update(
                    field_wrapping_key_id="field", wrapping_key_id="retiring"
                )
            if cipher_audit:
                for field in MANAGED_TABLE_CIPHERS:
                    if mode != f"missing_{field}":
                        report[0][field] = target
                if mode == "invalid_field_value_cipher":
                    report[0]["field_value_cipher"] = "unsupported"
        else:
            report = dict(
                format="afe",
                sha256=digest,
                stream_id="ab" * 16,
                wrapping_key_id="archive",
                cipher=target,
            )
            if mode != "missing_envelope_cipher":
                report["envelope_cipher"] = target
        return subprocess.CompletedProcess(command, 0, stdout=json.dumps(report))

    monkeypatch.setattr(retention.subprocess, "run", scan)
    retirement = (
        ["--retiring-archive-cipher", target]
        if cipher_audit
        else ["--retiring-key", "retiring"]
    )
    assert (
        retention.main(
            [
                str(manifest),
                "--archive-keyring",
                str(tmp_path / "archive"),
                "--managed-options",
                str(options),
                "--managed-operator-secret",
                str(tmp_path / "operator"),
                "--staging-dir",
                str(scratch),
                *retirement,
            ]
        )
        == exit_code
    )
    assert list(scratch.iterdir()) == []
    result = json.loads(capsys.readouterr().out)["copies"][0]
    assert result["status"] == status
    if mode == "complete":
        assert result["wrapping_key_id"] == "archive"
        assert result["tables"] == [
            dict(
                table="reports",
                file_id="cd" * 16,
                policy_id="ef" * 16,
                file_wrapping_key_id="file",
                field_wrapping_key_id="retiring",
            )
        ]
    elif mode == "late_restore":
        assert result["reason"] == "verification_timeout"
        assert "tables" not in result and "wrapping_key_id" not in result
    elif mode.startswith("missing_"):
        assert result["reason"] == "archive_cipher_unverified"
    elif mode == "invalid_field_value_cipher":
        assert "tables" not in result
    elif cipher_audit:
        assert result["archive_cipher"] == result["envelope_cipher"] == target
        for field in MANAGED_TABLE_CIPHERS:
            assert result["tables"][0][field] == target
        assert result["matched_archive_ciphers"] == ([target] if exit_code == 1 else [])
    else:
        assert "tables" not in result and "wrapping_key_id" not in result


@pytest.mark.parametrize(
    "changed", [None, "archive", "operator", "options", "field", "file"]
)
def test_managed_recovery_profiles_require_the_inventorys_exact_selection(
    tmp_path, monkeypatch, capsys, changed
):
    source = tmp_path / "table.afe"
    source.write_bytes(b"retained ciphertext")
    digest = hashlib.sha256(source.read_bytes()).hexdigest()
    trusted = tmp_path / "trusted"
    trusted.mkdir()
    profiles = {}
    for name in ("historical", "active"):
        home = trusted / name
        home.mkdir()
        profiles[name] = dict(
            archive_keyring=f"{name}/archive",
            options=f"{name}/options",
            operator_secret=f"{name}/operator",
        )
        (home / "options").write_text(
            json.dumps(dict(file_keyring="file", field_keyring="field"))
        )
        for file in ("archive", "operator", "file", "field"):
            (home / file).touch()
    config = trusted / "profiles.json"
    config.write_text(json.dumps(profiles))
    entries = [
        dict(
            ref=name,
            path=source.name,
            format="managed_afe",
            sha256=digest,
            tables=["reports"],
            recovery_profile=name,
        )
        for name in ("historical", "active", "unknown")
    ]
    manifest = tmp_path / "inventory.json"
    manifest.write_text(json.dumps(dict(version=1, copies=entries)))
    calls = []

    def scan(command, **kwargs):
        if Path(command[2]).name == "managed_restore_worker.py":
            name = Path(command[4]).parent.name
            assert Path(command[6]) == trusted / name / "operator"
            sent_options, _, ordinary_tables = json.loads(kwargs["input"])
            assert ordinary_tables == []
            assert sent_options["field_keyring"] == str(trusted / name / "field")
            report = [
                dict(
                    file_id="cd" * 16,
                    policy_id="ef" * 16,
                    file_wrapping_key_id="file",
                    field_wrapping_key_id=name,
                )
            ]
        else:
            name = Path(command[command.index("--keyring") + 1]).parent.name
            calls.append(name)
            if changed and name == "historical":
                path = trusted / "active" / changed
                replacement = tmp_path / "replacement"
                replacement.write_bytes(path.read_bytes())
                replacement.replace(path)
            report = dict(
                format="afe",
                sha256=digest,
                stream_id="ab" * 16,
                wrapping_key_id="archive",
            )
        return subprocess.CompletedProcess(command, 0, stdout=json.dumps(report))

    monkeypatch.setattr(retention.subprocess, "run", scan)
    assert (
        retention.main(
            [
                str(manifest),
                "--managed-recovery-profiles",
                str(config),
                "--staging-dir",
                str(tmp_path),
                "--retiring-key",
                "historical",
                "--archive-keyring",
                "unused-default",
                "--managed-options",
                "unused-default",
                "--managed-operator-secret",
                "unused-default",
            ]
        )
        == 2
    )
    report = json.loads(capsys.readouterr().out)["copies"]
    assert calls == (["historical"] if changed else ["historical", "active"])
    assert [copy["recovery_profile"] for copy in report] == [
        "historical",
        "active",
        "unknown",
    ]
    assert [copy["status"] for copy in report] == [
        "requires_key",
        "unverified" if changed else "verified_other_key",
        "unverified",
    ]
    if changed:
        assert report[1]["reason"] == "source_changed"
    assert report[-1]["reason"] == "missing_recovery_configuration"


@pytest.mark.parametrize("fmt", ["directory_key", "afe", "aflite"])
def test_per_copy_keyring_profile_checks_only_its_selected_keyring(
    tmp_path, monkeypatch, capsys, fmt
):
    source = tmp_path / "retained"
    source.write_bytes(b"retained ciphertext")
    sha = hashlib.sha256(source.read_bytes()).hexdigest()
    catalog = tmp_path / "retention.json"
    catalog.write_text(
        json.dumps(
            dict(
                version=1,
                copies=[
                    dict(
                        ref=name,
                        format=fmt,
                        owner="owner",
                        path=source.name,
                        sha256=sha,
                        recovery_profile=name,
                    )
                    for name in ("historical", "unknown")
                ],
            )
        )
    )
    selected = tmp_path / "historical.keys"
    selected.touch()
    profiles = tmp_path / "profiles.json"
    profiles.write_text(json.dumps(dict(historical=dict(keyring=selected.name))))
    common = dict(sha256=sha, wrapping_key_id="historical")
    identity = "aa" * 16
    evidence = {
        "directory_key": dict(
            format=fmt,
            store_id=identity,
            index_format="primary",
            required_wal_cipher="aes256-gcm",
            **common,
        ),
        "afe": dict(format=fmt, stream_id=identity, payload_format="other", **common),
        "aflite": dict(
            completeness=dict(scan_complete=True),
            inventory=dict(documents=0),
            source=dict(
                format="lite",
                sha256=sha,
                file_protection=dict(file_id=identity, wrapping_key_id="historical"),
            ),
        ),
    }
    calls = []

    def scan(command, **kwargs):
        calls.append(command)
        assert selected in command and "unused-default" not in command
        return subprocess.CompletedProcess(command, 0, stdout=json.dumps(evidence[fmt]))

    monkeypatch.setattr(retention.subprocess, "run", scan)
    assert (
        retention.main(
            [
                str(catalog),
                "--keyring-profiles",
                str(profiles),
                "--staging-dir",
                str(tmp_path),
                "--archive-keyring",
                "unused-default",
                "--file-keyring",
                "unused-default",
                "--directory-keyring",
                "unused-default",
                "--retiring-key",
                "historical",
            ]
        )
        == 2
    )
    assert len(calls) == 1
    verified, missing = json.loads(capsys.readouterr().out)["copies"]
    assert (
        verified["status"] == "requires_key"
        and verified["wrapping_key_id"] == "historical"
    )
    if fmt in ("aflite", "afe"):
        assert verified["size_bytes"] == source.stat().st_size
    if fmt == "aflite":
        assert verified["documents"] == 0
    if fmt == "afe":
        assert verified["payload_format"] == "other"
    assert missing["reason"] == "missing_recovery_configuration"


@pytest.mark.parametrize(
    ("mode", "reason"),
    [
        ("verified", None),
        ("native", None),
        ("missing", "missing_destruction_record"),
        ("wrong_copy", "invalid_destruction_record"),
        ("future", "invalid_destruction_record"),
        ("changed_receipt", "destruction_receipt_digest_mismatch"),
        ("still_present", "copy_still_present"),
        ("reappeared", "source_changed"),
    ],
)
def test_destruction_records_require_matching_stable_evidence(
    tmp_path, monkeypatch, capsys, mode, reason
):
    source = tmp_path / "copy"
    digest = "01" * 32
    fmt = "native_repository" if mode == "native" else "afe"
    if mode == "native":
        (source / "manifests").mkdir(parents=True)
    if mode == "still_present":
        source.write_bytes(b"still here")
    receipt = tmp_path / "receipt.txt"
    receipt.write_text("confirmed destruction")
    record = dict(
        sha256=digest,
        format=fmt,
        receipt=receipt.name,
        receipt_sha256=hashlib.sha256(receipt.read_bytes()).hexdigest(),
        confirmed_at="2001-01-01T00:00:00Z",
    )
    if mode == "wrong_copy":
        record["sha256"] = "02" * 32
    if mode == "future":
        record["confirmed_at"] = "2099-01-01T00:00:00Z"
    if mode == "changed_receipt":
        receipt.write_text("different receipt")
    records = tmp_path / "trusted-destruction.json"
    records.write_text(
        json.dumps({"other" if mode == "missing" else "removed": record})
    )
    copies = [
        dict(
            ref="removed",
            format=fmt,
            path=source.name,
            sha256=digest,
            disposition="destroyed",
        )
    ]
    if mode == "reappeared":
        later = tmp_path / "later.afe"
        later.write_bytes(b"another retained backup")
        later_digest = hashlib.sha256(later.read_bytes()).hexdigest()
        copies.append(
            dict(ref="later", format="afe", path=later.name, sha256=later_digest)
        )
    keyring = tmp_path / "recovery"
    keyring.write_text("{}")

    def native_scan(command, **kwargs):
        assert mode == "reappeared"
        source.write_bytes(b"copy reappeared during verification")
        report = dict(
            format="afe",
            payload_format="other",
            sha256=later_digest,
            stream_id="ab" * 16,
            wrapping_key_id="active",
        )
        return subprocess.CompletedProcess(command, 0, stdout=json.dumps(report))

    monkeypatch.setattr(retention.subprocess, "run", native_scan)
    catalog = tmp_path / "retention.json"
    catalog.write_text(json.dumps(dict(version=1, copies=copies)))
    assert retention.main(
        [
            str(catalog),
            "--destruction-records",
            str(records),
            "--archive-keyring",
            str(keyring),
            "--retiring-key",
            "historic",
        ]
    ) == (0 if reason is None else 2)
    report = json.loads(capsys.readouterr().out)
    assert (
        report["destruction_records_sha256"]
        == hashlib.sha256(records.read_bytes()).hexdigest()
    )
    evidence = report["copies"][0]
    if reason is None:
        assert evidence["status"] == "destruction_confirmed"
        assert evidence["destruction_receipt_sha256"] == record["receipt_sha256"]
    else:
        assert evidence["status"] == "unverified" and evidence["reason"] == reason
        assert "destruction_receipt" not in evidence


@pytest.mark.parametrize("fmt", ["directory_key", "afe", "aflite"])
@pytest.mark.parametrize("replaced_input", ["copy", "keyring"])
def test_native_result_cannot_certify_replaced_inputs(
    tmp_path, monkeypatch, fmt, replaced_input
):
    source = tmp_path / "copy"
    source.write_bytes(b"original")
    keyring = tmp_path / "recovery.json"
    keyring.write_text("{}")
    original = source if replaced_input == "copy" else keyring
    replacement = tmp_path / "replacement"
    replacement.write_bytes(original.read_bytes())
    digest = hashlib.sha256(source.read_bytes()).hexdigest()
    common = {"wrapping_key_id": "new-key"}
    object_id = "ab" * 16
    reports = {
        "directory_key": {
            "format": fmt,
            "index_format": "graph",
            "required_wal_cipher": "aes256-gcm",
            "store_id": object_id,
            "sha256": digest,
            **common,
        },
        "afe": {
            "format": fmt,
            "stream_id": object_id,
            "sha256": digest,
            "payload_format": "other",
            **common,
        },
        "aflite": {
            "completeness": {"scan_complete": True},
            "inventory": {"documents": 3},
            "source": {
                "format": "lite",
                "sha256": digest,
                "file_protection": {"file_id": object_id, **common},
            },
        },
    }

    def native_scan(command, **kwargs):
        if replacement.exists():
            os.replace(replacement, original)
        return subprocess.CompletedProcess(command, 0, stdout=json.dumps(reports[fmt]))

    monkeypatch.setattr(retention.subprocess, "run", native_scan)
    args = SimpleNamespace(
        inventory=tmp_path / "inventory.json",
        retiring_keys={"old-key"},
        antfly="antfly",
        file_keyring=str(keyring),
        archive_keyring=str(keyring),
        directory_keyring=str(keyring),
        staging_dir=tmp_path,
        max_input_bytes=None,
        max_expanded_bytes=None,
        timeout=1,
    )
    copy = {
        "ref": "copy:1",
        "format": fmt,
        "path": source.name,
        "owner": "directory-owner",
        "sha256": digest,
    }
    assert retention.verify(copy, args, {}) == {
        "status": "unverified",
        "reason": "source_changed",
    }
    assert retention.verify(copy, args, {})["status"] == "verified_other_key"


def test_multiple_retiring_ids_are_checked_against_one_inventory(
    tmp_path, monkeypatch, capsys
):
    source = tmp_path / "copy.afe"
    source.write_bytes(b"retained data")
    digest = hashlib.sha256(source.read_bytes()).hexdigest()
    manifest = tmp_path / "retention.json"
    manifest.write_text(
        json.dumps(
            {
                "version": 1,
                "copies": [
                    {
                        "ref": "copy:1",
                        "format": "afe",
                        "path": source.name,
                        "sha256": digest,
                    }
                ],
            }
        )
    )
    calls = []

    def native_scan(command, **kwargs):
        calls.append(command)
        return subprocess.CompletedProcess(
            command,
            0,
            stdout=json.dumps(
                {
                    "format": "afe",
                    "payload_format": "other",
                    "sha256": digest,
                    "stream_id": "ab" * 16,
                    "wrapping_key_id": "alias-used-by-copy",
                }
            ),
        )

    monkeypatch.setattr(retention.subprocess, "run", native_scan)
    keyring = tmp_path / "recovery.json"
    keyring.write_text("{}")
    common = [str(manifest), "--archive-keyring", str(keyring)]
    assert retention.main([*common, "--retiring-key", "primary-id"]) == 0
    single = json.loads(capsys.readouterr().out)
    assert single["retiring_key"] == "primary-id"
    assert "retiring_keys" not in single

    assert (
        retention.main(
            [
                *common,
                "--retiring-key",
                "primary-id",
                "--retiring-key",
                "alias-used-by-copy",
            ]
        )
        == 1
    )
    multiple = json.loads(capsys.readouterr().out)
    assert multiple["inventory_sha256"] == single["inventory_sha256"]
    assert multiple["retiring_keys"] == ["primary-id", "alias-used-by-copy"]
    assert multiple["copies"][0]["status"] == "requires_key"
    assert len(calls) == 2


@pytest.mark.parametrize("replaced_input", ["copy", "keyring"])
def test_inventory_rechecks_previous_copies_at_end(
    tmp_path, monkeypatch, capsys, replaced_input
):
    first = tmp_path / "first.afe"
    second = tmp_path / "second.afe"
    keyring = tmp_path / "recovery.json"
    keyring.write_text("{}")
    replacement = tmp_path / "replacement"
    for path in (first, second):
        path.write_bytes(b"immutable version")
    original = first if replaced_input == "copy" else keyring
    replacement.write_bytes(original.read_bytes())
    digest = hashlib.sha256(first.read_bytes()).hexdigest()
    manifest = tmp_path / "retention.json"
    manifest.write_text(
        json.dumps(
            {
                "version": 1,
                "copies": [
                    {
                        "ref": source.stem,
                        "format": "afe",
                        "path": source.name,
                        "sha256": digest,
                    }
                    for source in (first, second)
                ],
            }
        )
    )

    def native_scan(command, **kwargs):
        path = command[command.index("--input") + 1]
        if path == second:
            os.replace(replacement, original)
        return subprocess.CompletedProcess(
            command,
            0,
            stdout=json.dumps(
                {
                    "format": "afe",
                    "payload_format": "other",
                    "sha256": digest,
                    "stream_id": "ab" * 16,
                    "wrapping_key_id": "other-key" if path == first else "retiring-key",
                }
            ),
        )

    monkeypatch.setattr(retention.subprocess, "run", native_scan)
    assert (
        retention.main(
            [
                str(manifest),
                "--archive-keyring",
                str(keyring),
                "--retiring-key",
                "retiring-key",
            ]
        )
        == 2
    )
    report = json.loads(capsys.readouterr().out)
    replaced, retained = report["copies"]
    assert replaced == {
        "ref": "first",
        "format": "afe",
        "expected_sha256": digest,
        "status": "unverified",
        "reason": "source_changed",
    }
    if replaced_input == "keyring":
        assert retained["status"] == "unverified"
        assert retained["reason"] == "source_changed"
    else:
        assert retained["status"] == "requires_key"
        assert retained["wrapping_key_id"] == "retiring-key"


@pytest.mark.parametrize(
    ("retiring", "expected_code"),
    [
        ("wal", 1),
        ("manifest", 1),
        ("projection", 1),
        ("primary", 1),
        ("unrelated", 0),
        (None, 1),
    ],
)
def test_raft_cohort_snapshot_checks_every_wrapper(
    tmp_path, monkeypatch, capsys, retiring, expected_code
):
    snapshot = tmp_path / "retained.snap"
    snapshot.write_bytes(b"retained managed cohort snapshot")
    snapshot_keys = tmp_path / "wal-keys.json"
    transfer_keys = tmp_path / "transfer-keys.json"
    for path in (snapshot_keys, transfer_keys):
        path.write_text("{}")
    profiles = tmp_path / "profiles.json"
    profiles.write_text(json.dumps({"transfer-2026": {"keyring": transfer_keys.name}}))
    identity = dict(
        owner="wal-owner",
        group=17,
        term=2,
        index=27,
        donor=5,
        cohort="31" * 32,
        scope="12" * 16,
    )
    digest = hashlib.sha256(snapshot.read_bytes()).hexdigest()
    copy = dict(
        ref="snapshot-27",
        path=snapshot.name,
        format="raft_cohort_snapshot",
        sha256=digest,
        transfer_recovery_profile="transfer-2026",
        **identity,
    )
    inventory = tmp_path / "inventory.json"
    inventory.write_text(json.dumps({"version": 1, "copies": [copy]}))
    report = dict(
        format=copy["format"],
        sha256=digest,
        **identity,
        **{
            role: {
                "wrapping_key_id": wrapper,
                "cipher": "aes256-gcm",
            }
            for role, wrapper in zip(
                retention.RAFT_COHORT_ROLES,
                ("wal", "manifest", "projection", "primary"),
            )
        },
    )
    streams = ("snapshot", "projection", "primary")
    if retiring is None:
        for role in streams:
            report[role]["envelope_cipher"] = "aes256-gcm"
    calls = []

    def native_scan(command, **_):
        calls.append(command)
        return subprocess.CompletedProcess(command, 0, stdout=json.dumps(report))

    monkeypatch.setattr(retention.subprocess, "run", native_scan)
    args = [
        str(inventory),
        "--directory-keyring",
        str(snapshot_keys),
        "--keyring-profiles",
        str(profiles),
        "--max-input-bytes",
        "1024",
        *(
            ("--retiring-key", retiring)
            if retiring
            else ("--retiring-archive-cipher", "aes256-gcm")
        ),
    ]
    assert retention.main(args) == expected_code
    result = json.loads(capsys.readouterr().out)["copies"][0]
    assert [item["wrapping_key_id"] for item in result["wrappers"]] == [
        "wal",
        "manifest",
        "projection",
        "primary",
    ]
    assert calls == [
        [
            str(tmp_path / "test-bin" / "antfly"),
            "storage",
            "verify-raft-cohort-snapshot",
            snapshot,
            "wal-owner",
            str(snapshot_keys),
            transfer_keys,
            "17",
            "2",
            "27",
            "5",
            identity["cohort"],
            identity["scope"],
            "--max-input-bytes",
            "1024",
        ]
    ]

    if retiring is None:
        assert retention.main(args) == 1
        capsys.readouterr()
        for role in streams:
            del report[role]["envelope_cipher"]
            assert retention.main(args) == 2
            assert (
                json.loads(capsys.readouterr().out)["copies"][0]["status"]
                == "unverified"
            )
            report[role]["envelope_cipher"] = "aes256-gcm"
            assert retention.main(args) == 1
            row = json.loads(capsys.readouterr().out)["copies"][0]
            assert row["matched_archive_ciphers"] == ["aes256-gcm"]
            wrapper = next(w for w in row["wrappers"] if w["role"] == role)
            assert wrapper["envelope_cipher"] == "aes256-gcm"
            assert wrapper["cipher"] == "aes256-gcm"
            report[role]["envelope_cipher"] = "aes256-gcm"

    # Validate before projecting CLI rows. An unrecognized layer cannot
    # disappear during collection, even when checking only key references.
    report["manifest"]["envelope_cipher"] = "aes256-gcm"
    assert retention.main(args) == 2
    assert json.loads(capsys.readouterr().out)["copies"][0]["status"] == "unverified"
    del report["manifest"]["envelope_cipher"]

    strict = [*args, "--require-key-descriptors"]
    assert retention.main(strict) == 2
    capsys.readouterr()
    for role in retention.RAFT_COHORT_ROLES:
        if role in streams:
            report[role]["envelope_cipher"] = "aes256-gcm"
        add_cohort_descriptor(report, role)
    assert retention.main(strict) == expected_code
    strict_copy = json.loads(capsys.readouterr().out)["copies"][0]
    for row in strict_copy["wrappers"]:
        assert row["key_dependency"] == report[row["role"]]["key_dependency"]
    del report["primary"]["key_dependency"]
    assert retention.main(args) == 2
    capsys.readouterr()

    report["index"] = 28
    assert retention.main(args) == 2
    assert (
        json.loads(capsys.readouterr().out)["copies"][0]["reason"] == "invalid_identity"
    )
    report["index"] = 27
    report["sha256"] = "ab" * 32
    assert retention.main(args) == 2
    assert (
        json.loads(capsys.readouterr().out)["copies"][0]["reason"] == "digest_mismatch"
    )
    report["sha256"] = digest
    del report["projection"]
    assert retention.main(args) == 2
    assert json.loads(capsys.readouterr().out)["copies"][0]["status"] == "unverified"
    inventory.write_text(
        json.dumps(
            {"version": 1, "copies": [{**copy, "transfer_recovery_profile": "unknown"}]}
        )
    )
    assert retention.main(args) == 2
    assert (
        json.loads(capsys.readouterr().out)["copies"][0]["reason"]
        == "missing_recovery_configuration"
    )
    inventory.write_text(json.dumps({"version": 1, "copies": [{**copy, "term": True}]}))
    assert retention.main(args) == 2
    assert "invalid Raft cohort snapshot identity" in capsys.readouterr().err


def add_cohort_descriptor(report, role):
    scope, member = cohort_identity(report, role)
    row = report[role]
    row["key_dependency"] = dict(
        version=1,
        role="raft_" + role,
        scope=scope,
        member=member,
        revision=1,
        key_reference=row["wrapping_key_id"],
        key_version=None,
        cipher=row.get("envelope_cipher", row["cipher"]),
        recovery="cold_reopen_and_read",
    )


@pytest.mark.parametrize("fmt", ["raft_cohort_selection", "raft_rotation_capture"])
def test_raft_rotation_control_audit_checks_wrapper_and_retained_identity(
    tmp_path, monkeypatch, capsys, fmt
):
    source = tmp_path / "retained"
    keyring = tmp_path / "keys.json"
    keyring.write_text("{}")
    if fmt == "raft_cohort_selection":
        source.write_bytes(b"encrypted selection")
        identity = dict(
            group=17, enrollment="11" * 32, cohort="22" * 32, file_id="33" * 16
        )
        roles = ("selection",)
        extra = {"phase": "fenced"}
        components = [source]
        keyring_flag = "--directory-keyring"
    else:
        source.mkdir()
        components = [source / name for name in retention.RAFT_CAPTURE_FILES]
        for path in components:
            path.write_bytes(path.name.encode())
        identity = dict(
            group=17,
            term=2,
            index=27,
            donor=5,
            cohort="22" * 32,
            scope="34" * 16,
            sequence=1,
        )
        roles = ("manifest", "projection", "primary")
        extra = {}
        keyring_flag = "--snapshot-transfer-keyring"
    digest = "ab" * 32
    entry = dict(
        ref="test-control", path=source.name, format=fmt, sha256=digest, **identity
    )
    inventory = tmp_path / "inventory.json"
    inventory.write_text(json.dumps({"version": 1, "copies": [entry]}))
    report = dict(format=fmt, sha256=digest, **identity, **extra)
    for index, role in enumerate(roles):
        report[role] = dict(
            wrapping_key_id="retiring" if index == len(roles) - 1 else "current",
            cipher="aes256-gcm",
        )
    change = False

    def native_scan(command, **_):
        assert command == [
            str(tmp_path / "test-bin" / "antfly"),
            "storage",
            f"verify-{fmt.replace('_', '-')}",
            source,
            str(keyring),
            *(str(value) for value in identity.values()),
        ]
        if change:
            components[-1].write_bytes(b"replacement")
        return subprocess.CompletedProcess(command, 0, stdout=json.dumps(report))

    monkeypatch.setattr(retention.subprocess, "run", native_scan)
    args = [str(inventory), keyring_flag, str(keyring), "--retiring-key", "retiring"]
    assert retention.main(args) == 1
    result = json.loads(capsys.readouterr().out)["copies"][0]
    assert result["status"] == "requires_key"
    assert [item["role"] for item in result["wrappers"]] == list(roles)
    assert all(result[field] == value for field, value in extra.items())

    cipher_args = [*args[:-2], "--retiring-archive-cipher", "aes256-gcm"]
    if fmt == "raft_rotation_capture":
        report["projection"]["envelope_cipher"] = "aes256-gcm"
        assert retention.main(cipher_args) == 2
        capsys.readouterr()
        report["primary"]["envelope_cipher"] = "aes256-gcm"
        assert retention.main(cipher_args) == 1
        row = json.loads(capsys.readouterr().out)["copies"][0]
        assert row["matched_archive_ciphers"] == ["aes256-gcm"]
        report["primary"]["envelope_cipher"] = "aes256-gcm"
    for role in roles:
        add_cohort_descriptor(report, role)
    assert retention.main([*args, "--require-key-descriptors"]) == 1
    strict_copy = json.loads(capsys.readouterr().out)["copies"][0]
    assert all(
        row["key_dependency"] == report[row["role"]]["key_dependency"]
        for row in strict_copy["wrappers"]
    )
    assert retention.main(cipher_args) == 1
    capsys.readouterr()

    report["group"] += 1
    assert retention.main(args) == 2
    assert (
        json.loads(capsys.readouterr().out)["copies"][0]["reason"] == "invalid_identity"
    )
    report["group"] -= 1
    change = True
    assert retention.main(args) == 2
    assert (
        json.loads(capsys.readouterr().out)["copies"][0]["reason"] == "source_changed"
    )


@pytest.mark.parametrize(
    ("scenario", "exit_code", "expected"),
    [
        ("valid", 1, "requires_key"),
        ("missing", 2, "incomplete_scan"),
        ("duplicate", 2, "incomplete_scan"),
        ("changed", 2, "source_changed"),
    ],
)
def test_physical_generation_requires_complete_stable_wrapper_inventory(
    tmp_path, monkeypatch, capsys, scenario, exit_code, expected
):
    source = tmp_path / "generation"
    source.mkdir()
    member = source / "primary.aflite"
    member.write_bytes(b"primary")
    keyring = tmp_path / "keys.json"
    keyring.write_text("{}")
    descriptor = {
        "group": 17,
        "snapshots": [{"path": "snapshots/state-27-2.snap"}],
    }
    digest = "ab" * 32
    copy = dict(
        ref="physical",
        path=source.name,
        format="raft_physical_generation",
        sha256=digest,
        descriptor=descriptor,
    )
    inventory = tmp_path / "inventory.json"
    inventory.write_text(json.dumps({"version": 1, "copies": [copy]}))
    wrappers = [
        dict(
            role=role,
            path=path,
            wrapping_key_id="old" if role == "primary_field" else "new",
        )
        for role, path in sorted(retention.physical_wrapper_locations(descriptor))
    ]

    def scan(command, **kwargs):
        assert command == [
            str(tmp_path / "test-bin" / "antfly"),
            "storage",
            "verify-raft-physical-generation",
            source,
            str(keyring),
            str(keyring),
            str(keyring),
        ]
        assert json.loads(kwargs["input"]) == descriptor
        if scenario == "changed":
            member.write_bytes(b"replacement")
        if scenario == "missing":
            wrappers.pop()
        if scenario == "duplicate":
            wrappers.append(wrappers[0])
        return subprocess.CompletedProcess(
            command,
            0,
            stdout=json.dumps(
                dict(
                    format=copy["format"],
                    sha256=digest,
                    descriptor=descriptor,
                    files=20,
                    wrappers=wrappers,
                )
            ),
        )

    monkeypatch.setattr(retention.subprocess, "run", scan)
    args = [
        str(inventory),
        "--directory-keyring",
        str(keyring),
        "--field-keyring",
        str(keyring),
        "--snapshot-transfer-keyring",
        str(keyring),
        "--retiring-key",
        "old",
    ]
    assert retention.main(args) == exit_code
    result = json.loads(capsys.readouterr().out)["copies"][0]
    assert result.get("reason", result["status"]) == expected


@pytest.mark.parametrize("fmt", ["raft_ordinary_state", "raft_physical_generation"])
@pytest.mark.parametrize(
    ("scenario", "exit_code"),
    [
        ("wal", 1),
        ("manifest", 1),
        ("sealed", 1),
        ("run", 1),
        ("snapshot", 1),
        ("snapshot_envelope", 1),
        ("projection_envelope", 1),
        ("primary_envelope", 1),
        ("missing_envelope", 2),
        ("invalid_envelope", 2),
        ("checkpoint_unknown", 1),
        ("checkpoint_unknown_with_match", 1),
        ("pinned_history", 1),
        ("missing_pinned_history", 2),
        ("missing_wrapper", 2),
        ("missing_cipher", 2),
        ("missing_wal", 2),
        ("missing_manifest", 2),
        ("missing_run", 2),
        ("missing_counter", 2),
        ("missing_sealed_counter", 2),
        ("missing_manifest_owner", 2),
        ("missing_journal", 2),
        ("missing_frames", 2),
        ("extra_xchacha", 2),
        ("missing_sealed_frames", 2),
        ("missing_checkpoint_frames", 2),
        ("insufficient_files", 2),
        ("records_without_segments", 2),
        ("negative_count", 2),
        ("boolean_count", 2),
        ("overflow_count", 2),
        ("unknown_counter", 2),
    ],
)
def test_raft_directory_cipher_retirement(
    tmp_path, monkeypatch, capsys, fmt, scenario, exit_code
):
    ordinary = fmt == "raft_ordinary_state"
    source = tmp_path / "replica"
    source.mkdir()
    for tree in ("raft-log", "managed-apply", "snapshots"):
        (source / tree).mkdir()
    keyring = tmp_path / "keys.json"
    keyring.write_text("{}")
    cut = dict(index=27, term=2, donor=4)
    descriptor = dict(
        group=17,
        wal_owner="wal",
        apply_scope="ab" * 16,
        cohort="cd" * 32,
        scope="ef" * 16,
        snapshots=[dict(path="snapshots/state-27-2.snap", cut=cut)],
    )
    if not ordinary:
        descriptor.update(
            kind="document", primary_binding="cc" * 32, file_id="dd" * 16, base_cut=cut
        )
    if scenario in ("pinned_history", "missing_pinned_history"):
        descriptor["historical_checkpoints"] = [
            dict(path="raft-log/state-wal/manifest-7.checkpoint", sequence=5)
        ]
    digest = "01" * 32
    copy = dict(
        ref="copy", format=fmt, path=source.name, sha256=digest, descriptor=descriptor
    )
    inventory = tmp_path / "inventory.json"
    inventory.write_text(json.dumps(dict(version=1, copies=[copy])))
    target = "aes256-gcm"
    wrappers = [
        dict(role=role, path=path, wrapping_key_id="new", cipher=target)
        for role, path in sorted(
            retention.physical_wrapper_locations(descriptor, ordinary=ordinary)
        )
    ]
    roles = {w["role"]: w for w in wrappers}
    for role in ("snapshot", "projection", "primary"):
        roles[role]["envelope_cipher"] = target
    if not ordinary:
        roles["primary_file"].update(envelope_cipher=target, scope_cipher=target)
        roles["primary_field"]["value_cipher"] = "aes256-gcm"
    unknown = scenario.startswith("checkpoint_unknown")
    counters = dict(
        wal_ciphers=dict(
            segments=2,
            aes256_gcm_records=4,
        ),
        manifest_ciphers=dict(
            journals=3,
            checkpoints=3,
            sealed_manifests=0,
            unverified_checkpoints=int(unknown),
            links=3,
            aes256_gcm_frames=3,
        ),
        run_ciphers=dict(
            aes256_gcm_files=2,
        ),
    )
    manifest = counters["manifest_ciphers"]
    if scenario == "pinned_history":
        manifest.update(checkpoints=4, aes256_gcm_frames=4)
    if scenario == "sealed":
        manifest.update(
            journals=0,
            checkpoints=0,
            links=0,
            sealed_manifests=3,
            aes256_gcm_frames=3,
        )
        counters["run_ciphers"]["aes256_gcm_files"] = 0
    if scenario == "snapshot":
        roles["snapshot"]["cipher"] = target
    elif scenario == "missing_wrapper":
        wrappers.remove(roles["apply_group"])
    elif scenario == "missing_cipher":
        del roles["projection"]["cipher"]
    elif scenario == "missing_envelope":
        del roles["primary"]["envelope_cipher"]
    elif scenario == "invalid_envelope":
        roles["snapshot"]["envelope_cipher"] = "chacha20-poly1305"
    elif scenario in ("missing_wal", "missing_manifest", "missing_run"):
        del counters[scenario.removeprefix("missing_") + "_ciphers"]
    elif scenario == "missing_counter":
        del counters["manifest_ciphers"]["unverified_checkpoints"]
    elif scenario == "missing_sealed_counter":
        del manifest["sealed_manifests"]
    elif scenario == "missing_manifest_owner":
        manifest["checkpoints"] = 2
    elif scenario == "missing_journal":
        manifest["journals"] = 2
    elif scenario == "missing_frames":
        manifest.update(checkpoints=2, sealed_manifests=1, aes256_gcm_frames=2)
    elif scenario == "extra_xchacha":
        manifest["xchacha20_poly1305_frames"] = 1
    elif scenario == "missing_sealed_frames":
        manifest.update(
            checkpoints=1,
            sealed_manifests=2,
            aes256_gcm_frames=1,
        )
    elif scenario == "missing_checkpoint_frames":
        manifest.update(
            checkpoints=2,
            sealed_manifests=1,
            aes256_gcm_frames=1,
        )
    elif scenario == "records_without_segments":
        counters["wal_ciphers"]["segments"] = 0
    elif scenario == "negative_count":
        counters["wal_ciphers"]["segments"] = -1
    elif scenario == "overflow_count":
        manifest["aes256_gcm_frames"] = 2**64
    elif scenario == "boolean_count":
        counters["run_ciphers"]["aes256_gcm_files"] = True
    elif scenario == "unknown_counter":
        counters["manifest_ciphers"]["future_frames"] = 3

    # 3 keys, 1 snapshot, 3 manifests, 9 links/journals/checkpoints,
    # 2 runs and 2 WAL segments, plus the physical primary and cohort.
    minimum_files = 20 if ordinary else 22
    files = {"clear": minimum_files, "insufficient_files": minimum_files - 1}.get(
        scenario, 36
    )

    def scan(command, **kwargs):
        assert command[:4] == [
            str(tmp_path / "test-bin" / "antfly"),
            "storage",
            "verify-" + fmt.replace("_", "-"),
            source,
        ]
        assert command[4:-3] == [str(keyring)] * (2 if ordinary else 3)
        assert sorted(command[-3:]) == [
            "--audit-manifest-ciphers",
            "--audit-run-ciphers",
            "--audit-wal-ciphers",
        ]
        assert json.loads(kwargs["input"]) == descriptor
        report = dict(
            format=fmt,
            sha256=digest,
            descriptor=descriptor,
            files=files,
            wrappers=wrappers,
            **counters,
        )
        return subprocess.CompletedProcess(command, 0, stdout=json.dumps(report))

    monkeypatch.setattr(retention.subprocess, "run", scan)
    args = [
        str(inventory),
        "--directory-keyring",
        str(keyring),
        "--snapshot-transfer-keyring",
        str(keyring),
        "--retiring-archive-cipher",
        target,
    ]
    if not ordinary:
        args.extend(("--field-keyring", str(keyring)))
    assert retention.main(args) == exit_code
    result = json.loads(capsys.readouterr().out)["copies"][0]
    assert (
        result["status"]
        == ("verified", "uses_retiring_archive_cipher", "unverified")[exit_code]
    )
    if exit_code == 2 and not unknown:
        return
    assert result["matched_archive_ciphers"] == ([target] if exit_code == 1 else [])
    assert result["cipher_scope_complete"] is not unknown
    assert {name: result[name] for name in counters} == counters
    assert fleet.local_dependencies(result, True)[2] is not unknown
    if scenario == "pinned_history":
        (pin,) = descriptor["historical_checkpoints"]
        for pins in (
            [],
            [pin, pin],
            [dict(pin, sequence=True)],
            [dict(pin, sequence=-1)],
            [
                dict(
                    pin,
                    path="managed-apply/data-apply-groups/group-18/manifest-7.checkpoint",
                )
            ],
            [dict(pin, path="raft-log/state-wal/../manifest-7.checkpoint")],
        ):
            with pytest.raises(ValueError):
                retention.physical_wrapper_locations(
                    dict(descriptor, historical_checkpoints=pins), ordinary=ordinary
                )
    if not ordinary and scenario == "clear":
        by_role = {w["role"]: w for w in result["wrappers"]}
        for role, field in (
            ("primary_file", "envelope_cipher"),
            ("primary_file", "scope_cipher"),
            ("primary_field", "value_cipher"),
        ):
            wrapper = by_role[role]
            value = wrapper.pop(field)
            with pytest.raises(ValueError):
                fleet.local_dependencies(result, True)
            wrapper[field] = value
    result["cipher_scope_complete"] = unknown
    with pytest.raises(ValueError):
        fleet.local_dependencies(result, True)


PRIMARY_SUITES = {
    "page": ("primary_file", "cipher"),
    "envelope": ("primary_file", "envelope_cipher"),
    "scope": ("primary_file", "scope_cipher"),
    "field": ("primary_field", "cipher"),
    "value": ("primary_field", "value_cipher"),
}


@pytest.mark.parametrize(
    ("scenario", "exit_code", "expected"),
    [
        ("uses_old_field_key", 1, "requires_key"),
        ("authenticated_envelopes", 1, "requires_key"),
        *[
            case
            for name in PRIMARY_SUITES
            for case in (
                (f"cipher_{name}", 1, "uses_retiring_archive_cipher"),
                (f"missing_{name}", 2, "unverified"),
                (f"invalid_{name}", 2, "unverified"),
            )
        ],
        ("changed_primary_identity", 2, "invalid_identity"),
        ("missing_field_wrapper", 2, "verification_failed"),
    ],
)
def test_managed_primary_retirement_checks_file_and_field_wrappers(
    tmp_path, monkeypatch, capsys, scenario, exit_code, expected
):
    primary = tmp_path / "primary.aflite"
    primary.write_bytes(b"retained encrypted primary")
    directory_keys = tmp_path / "directory.keys"
    field_keys = tmp_path / "field.keys"
    for keyring in (directory_keys, field_keys):
        keyring.write_text("{}")
    identity = dict(kind="relational", primary_binding="ab" * 32, file_id="cd" * 16)
    entry = dict(
        ref="ordinary-primary",
        format="raft_managed_primary",
        path=primary.name,
        sha256="01" * 32,
        field_recovery_profile="predecessor",
        **identity,
    )
    inventory = tmp_path / "inventory.json"
    inventory.write_text(json.dumps({"version": 1, "copies": [entry]}))
    profiles = tmp_path / "profiles.json"
    profiles.write_text(json.dumps({"predecessor": {"keyring": str(field_keys)}}))
    report = dict(
        format=entry["format"],
        sha256=entry["sha256"],
        **identity,
        primary_file=dict(wrapping_key_id="new", cipher="aes256-gcm"),
        primary_field=dict(wrapping_key_id="old", cipher="aes256-gcm"),
    )
    if scenario == "authenticated_envelopes":
        for role, field in PRIMARY_SUITES.values():
            report[role][field] = "aes256-gcm"
        for role in ("primary_file", "primary_field"):
            scope, kind, member = primary_identity(identity, role)
            report[role].update(
                envelope_sha256=("a1" if kind == "file" else "b2") * 32,
                key_dependency=dict(
                    version=1,
                    scope=scope,
                    member=member,
                    role=kind,
                    revision=2 if kind == "file" else 1,
                    key_reference=report[role]["wrapping_key_id"],
                    key_version=None,
                    cipher="aes256-gcm",
                    recovery="cold_reopen_and_read",
                ),
            )
    if scenario == "changed_primary_identity":
        report["file_id"] = "ef" * 16
    if scenario == "missing_field_wrapper":
        del report["primary_field"]

    target = None
    operation, _, name = scenario.partition("_")
    if name in PRIMARY_SUITES:
        target = "aes256-gcm"
        for role, field in PRIMARY_SUITES.values():
            report[role][field] = target
        if operation == "missing":
            role, field = PRIMARY_SUITES[name]
            del report[role][field]
        elif operation == "invalid":
            role, field = PRIMARY_SUITES[name]
            report[role][field] = "unknown"

    def scan(command, **kwargs):
        assert command == [
            str(tmp_path / "test-bin" / "antfly"),
            "storage",
            "verify-raft-managed-primary",
            primary,
            str(directory_keys),
            field_keys,
            *identity.values(),
        ]
        assert kwargs["input"] is None
        return subprocess.CompletedProcess(command, 0, stdout=json.dumps(report))

    monkeypatch.setattr(retention.subprocess, "run", scan)
    args = [
        str(inventory),
        "--directory-keyring",
        str(directory_keys),
        "--keyring-profiles",
        str(profiles),
    ]
    if target:
        args.extend(["--retiring-archive-cipher", target])
    else:
        args.extend(["--retiring-key", "old"])
    assert retention.main(args) == exit_code
    result = json.loads(capsys.readouterr().out)["copies"][0]
    if target:
        assert result["status"] == expected
        if exit_code != 2:
            assert result["matched_archive_ciphers"] == ([target] if exit_code else [])
            wrappers = {w["role"]: w for w in result["wrappers"]}
            for role, field in PRIMARY_SUITES.values():
                assert wrappers[role][field] == report[role][field]
            dependencies = retained_model.retained_dependencies(result, True)
            for component in dependencies.components:
                assert component.ciphers == {
                    report[role][field]
                    for role, field in PRIMARY_SUITES.values()
                    if role == component.role
                }
        return
    assert result.get("reason", result["status"]) == expected
    if scenario == "authenticated_envelopes":
        require_descriptors(result)
        for wrapper in result["wrappers"]:
            assert (
                wrapper["envelope_sha256"] == report[wrapper["role"]]["envelope_sha256"]
            )
    if exit_code == 1:
        assert [item["wrapping_key_id"] for item in result["wrappers"]] == [
            "new",
            "old",
        ]


@pytest.mark.parametrize(
    ("scenario", "exit_code", "expected"),
    [
        ("without_snapshots", 1, "requires_key"),
        ("verified_snapshot", 1, "requires_key"),
        ("missing_snapshot_wrapper", 2, "incomplete_scan"),
        ("changed_wal", 2, "source_changed"),
    ],
)
def test_ordinary_raft_retirement_checks_wal_apply_and_snapshots(
    tmp_path, monkeypatch, capsys, scenario, exit_code, expected
):
    node = tmp_path / "node-4"
    wal = node / "raft-log" / "state-wal"
    wal.mkdir(parents=True)
    (node / "managed-apply").mkdir()
    (node / "snapshots").mkdir()
    member = wal / "manifest.bin"
    member.write_bytes(b"retained encrypted WAL manifest")
    # Rotation artifacts have their own inventory entries.
    (node / "cohort-rotation").mkdir()
    (node / "cohort-rotation" / "opaque").symlink_to("missing")
    directory_keys = tmp_path / "directory.keys"
    transfer_keys = tmp_path / "transfer.keys"
    directory_keys.write_text("{}")
    with_snapshot = scenario in ("verified_snapshot", "missing_snapshot_wrapper")
    descriptor = dict(
        group=17, wal_owner="ordinary-wal", apply_scope="ab" * 16, snapshots=[]
    )
    if with_snapshot:
        transfer_keys.write_text("{}")
        relative = "snapshots/state-27-2.snap"
        descriptor.update(
            cohort="cd" * 32,
            scope="ef" * 16,
            snapshots=[dict(path=relative, cut=dict(index=27, term=2, donor=4))],
        )
        (node / relative).write_bytes(b"retained encrypted snapshot")
    entry = dict(
        ref="ordinary-state",
        format="raft_ordinary_state",
        path=node.name,
        sha256="01" * 32,
        descriptor=descriptor,
    )
    inventory = tmp_path / "inventory.json"
    inventory.write_text(json.dumps({"version": 1, "copies": [entry]}))
    locations = [
        ("consensus_wal", "raft-log/state-wal/directory.key"),
        ("apply_sentinel", "managed-apply/data-apply-store/directory.key"),
        ("apply_group", "managed-apply/data-apply-groups/group-17/directory.key"),
    ]
    if with_snapshot:
        locations.extend(
            (role, relative)
            for role in ("snapshot", "manifest", "projection", "primary")
        )
    if scenario == "missing_snapshot_wrapper":
        locations.pop()

    def scan(command, **kwargs):
        assert command == [
            str(tmp_path / "test-bin" / "antfly"),
            "storage",
            "verify-raft-ordinary-state",
            node,
            str(directory_keys),
            str(transfer_keys) if with_snapshot else "-",
        ]
        request = {"cohort": None, "scope": None, **descriptor}
        assert json.loads(kwargs["input"]) == request
        if scenario == "changed_wal":
            member.write_bytes(b"replacement")
        return subprocess.CompletedProcess(
            command,
            0,
            stdout=json.dumps(
                dict(
                    format=entry["format"],
                    sha256=entry["sha256"],
                    descriptor=request,
                    files=5,
                    wrappers=[
                        dict(role=role, path=path, wrapping_key_id="old")
                        for role, path in locations
                    ],
                )
            ),
        )

    monkeypatch.setattr(retention.subprocess, "run", scan)
    args = [
        str(inventory),
        "--directory-keyring",
        str(directory_keys),
        "--retiring-key",
        "old",
    ]
    if with_snapshot:
        args.extend(("--snapshot-transfer-keyring", str(transfer_keys)))
    assert retention.main(args) == exit_code
    result = json.loads(capsys.readouterr().out)["copies"][0]
    assert result.get("reason", result["status"]) == expected


@pytest.mark.parametrize(
    ("receipt_change", "exit_code", "status", "reason"),
    [
        (None, 1, "requires_key", None),
        ("empty_count", 1, "requires_key", None),
        ("maximum_count", 1, "requires_key", None),
        ("partial_count", 1, "requires_key", None),
        ("legacy_count", 1, "requires_key", None),
        ("missing_count", 2, "unverified", "verification_failed"),
        ("boolean_count", 2, "unverified", "verification_failed"),
        ("negative_count", 2, "unverified", "verification_failed"),
        ("overflow_count", 2, "unverified", "verification_failed"),
        ("invalid_completeness", 2, "unverified", "verification_failed"),
        ("missing_group", 2, "unverified", "incomplete_native_primary_inventory"),
        ("digest_mismatch", 2, "unverified", "digest_mismatch"),
        ("incomplete_scan", 2, "unverified", "incomplete_scan"),
        ("cipher_run", 1, "uses_retiring_archive_cipher", None),
        ("cipher_outer_envelope", 1, "uses_retiring_archive_cipher", None),
        ("cipher_projection", 1, "uses_retiring_archive_cipher", None),
        ("cipher_wal", 1, "uses_retiring_archive_cipher", None),
        ("cipher_zero_extents", 1, "uses_retiring_archive_cipher", None),
        ("cipher_missing_extents", 1, "uses_retiring_archive_cipher", None),
        ("cipher_invalid_extents", 1, "uses_retiring_archive_cipher", None),
        ("cipher_invalid_projection", 1, "uses_retiring_archive_cipher", None),
        ("cipher_complete", 1, "uses_retiring_archive_cipher", None),
        ("cipher_control", 1, "uses_retiring_archive_cipher", None),
        ("cipher_invalid_control", 1, "uses_retiring_archive_cipher", None),
        ("cipher_unclassified", 1, "uses_retiring_archive_cipher", None),
        ("cipher_missing_run", 1, "uses_retiring_archive_cipher", None),
        ("cipher_missing_projection", 1, "uses_retiring_archive_cipher", None),
        ("cipher_missing_wal", 1, "uses_retiring_archive_cipher", None),
        ("cipher_missing_controls", 1, "uses_retiring_archive_cipher", None),
        ("cipher_future_run", 1, "uses_retiring_archive_cipher", None),
        ("cipher_partial_dependency", 1, "uses_retiring_archive_cipher", None),
        ("changed_keyring", 2, "unverified", "source_changed"),
        ("unrelated_key", 0, "verified_other_key", None),
    ],
)
def test_native_primary_archive_checks_inner_keys(
    tmp_path, monkeypatch, capsys, receipt_change, exit_code, status, reason
):
    archive = tmp_path / "sealed.afe"
    archive.write_bytes(b"test ciphertext")
    digest = hashlib.sha256(archive.read_bytes()).hexdigest()
    archive_ring = tmp_path / "archive-ring.json"
    archive_ring.write_text("{}")
    primary_ring = tmp_path / "primary-ring.json"
    primary_ring.write_text("{}")
    profiles = tmp_path / "profiles.json"
    profiles.write_text(json.dumps({"primary": {"keyring": primary_ring.name}}))
    bindings = [
        {"group_id": 7, "owner": "voter-1/shard-7"},
        {"group_id": 8, "owner": "voter-2/shard-8"},
    ]
    manifest = tmp_path / "inventory.json"
    manifest.write_text(
        json.dumps(
            {
                "version": 1,
                "copies": [
                    {
                        "ref": "archive/1",
                        "path": archive.name,
                        "format": "native_primary_afe",
                        "sha256": digest,
                        "native_primary_owners": bindings,
                        "primary_recovery_profile": "primary",
                    }
                ],
            }
        )
    )
    calls = []

    def scan(command, timeout, *, scratch):
        calls.append(command)
        assert command[command.index("--staging-dir") + 1] == scratch
        assert command[2:4] == ["backup", "inspect"]
        assert command[command.index("--keyring") + 1] == str(archive_ring)
        assert (
            Path(command[command.index("--native-primary-keyring") + 1]) == primary_ring
        )
        owner_path = command[command.index("--native-primary-owners") + 1]
        assert json.loads(owner_path.read_text()) == {"version": 1, "shards": bindings}
        if receipt_change == "changed_keyring":
            primary_ring.write_text('{"changed":true}')
        protection = {
            "envelope_cipher": "aes256-gcm",
            "projection_ciphers": {
                "wal_extents": 0,
                "wal_ciphers": {
                    "aes256_gcm_records": 0,
                },
                "cipher_free_controls": 0,
                "aes256_gcm_artifacts": 2 + int(receipt_change == "cipher_projection")
                if receipt_change != "cipher_invalid_projection"
                else -1,
            },
            "checkpoint_ciphers": {
                "manifest_cipher": "aes256-gcm",
                "aes256_gcm_runs": 1 + int(receipt_change == "cipher_run"),
            }
            if receipt_change != "cipher_missing_run"
            else None,
        }
        if receipt_change == "cipher_missing_projection":
            del protection["projection_ciphers"]
        if receipt_change == "cipher_missing_wal":
            del protection["projection_ciphers"]["wal_extents"]
            del protection["projection_ciphers"]["wal_ciphers"]
            del protection["projection_ciphers"]["cipher_free_controls"]
        if receipt_change == "cipher_missing_controls":
            del protection["projection_ciphers"]["cipher_free_controls"]
        if receipt_change == "cipher_future_run":
            protection["checkpoint_ciphers"]["future_cipher_runs"] = 1
        if receipt_change == "cipher_partial_dependency":
            del protection["checkpoint_ciphers"]
            protection["projection_ciphers"]["aes256_gcm_artifacts"] = 1
        if receipt_change in (
            "cipher_wal",
            "cipher_zero_extents",
            "cipher_missing_extents",
            "cipher_invalid_extents",
        ):
            projection = protection["projection_ciphers"]
            projection["wal_ciphers"]["aes256_gcm_records"] = 1
            if receipt_change == "cipher_missing_extents":
                del projection["wal_extents"]
            elif receipt_change == "cipher_invalid_extents":
                projection["wal_extents"] = True
            elif receipt_change == "cipher_wal":
                projection["wal_extents"] = 1
        if receipt_change in ("cipher_control", "cipher_invalid_control"):
            protection["projection_ciphers"].update(
                wal_extents=0,
                wal_ciphers={"aes256_gcm_records": 0},
                cipher_free_controls=1 if receipt_change == "cipher_control" else True,
            )
        completeness = {"scan_complete": receipt_change != "incomplete_scan"}
        if receipt_change != "legacy_count":
            completeness["counts_complete"] = receipt_change != "partial_count"
        if receipt_change == "invalid_completeness":
            completeness["counts_complete"] = 1
        count = {
            "empty_count": 0,
            "maximum_count": 2**64 - 1,
            "boolean_count": True,
            "negative_count": -1,
            "overflow_count": 2**64,
        }.get(receipt_change, 17)
        return {
            "completeness": completeness,
            "inventory": {}
            if receipt_change == "missing_count"
            else {"documents": count},
            "source": {
                "format": "native",
                "archive_protection": {
                    "ciphertext_sha256": "00" * 32
                    if receipt_change == "digest_mismatch"
                    else digest,
                    "ciphertext_size_bytes": archive.stat().st_size,
                    "stream_id": "22" * 16,
                    "wrapping_key_id": "outer",
                    "cipher": "aes256-gcm",
                    "envelope_cipher": "aes256-gcm"
                    if receipt_change == "cipher_outer_envelope"
                    else "aes256-gcm",
                },
                "native_cipher_unclassified_artifacts": (
                    2 if receipt_change in ("cipher_unclassified", "cipher_run") else 0
                ),
                "native_primary_protection": [
                    {
                        **protection,
                        "group_id": 7,
                        "wrapping_key_id": "inner-old",
                        "envelope_sha256": "33" * 32,
                    },
                    *(
                        []
                        if receipt_change == "missing_group"
                        else [
                            {
                                **protection,
                                "group_id": 8,
                                "wrapping_key_id": "inner-new",
                                "envelope_sha256": "44" * 32,
                            },
                        ]
                    ),
                ],
            },
        }

    monkeypatch.setattr(retention, "native_report", scan)
    cipher_audit = bool(receipt_change and receipt_change.startswith("cipher_"))
    flags = [
        str(manifest),
        "--archive-keyring",
        str(archive_ring),
        "--staging-dir",
        str(tmp_path),
        "--keyring-profiles",
        str(profiles),
        "--retiring-key",
        "unrelated"
        if cipher_audit or receipt_change == "unrelated_key"
        else "inner-old",
    ]
    if cipher_audit:
        target = "aes256-gcm"
        flags.extend(("--retiring-archive-cipher", target))
    assert retention.main(flags) == exit_code
    (copy,) = json.loads(capsys.readouterr().out)["copies"]
    assert copy["status"] == status
    assert copy.get("reason") == reason
    assert len(calls) == 1
    if status == "unverified" or receipt_change in ("legacy_count", "partial_count"):
        assert "row_count" not in copy
    else:
        assert copy["row_count"] == {"empty_count": 0, "maximum_count": 2**64 - 1}.get(
            receipt_change, 17
        )
    if receipt_change is None:
        for invalid in (None, True, -1, 2**64):
            with pytest.raises(ValueError, match="native primary archive row count"):
                retained_model.retained_dependencies(
                    dict(copy, row_count=invalid), False
                )
    if cipher_audit:
        assert copy["cipher_scope_complete"] is (
            receipt_change
            in (
                "cipher_complete",
                "cipher_projection",
                "cipher_wal",
                "cipher_control",
                "cipher_outer_envelope",
            )
        )
        assert copy["matched_archive_ciphers"] == (
            [target] if status == "uses_retiring_archive_cipher" else []
        )
    if status == "requires_key":
        assert copy["wrapping_key_id"] == "outer"
        assert [primary["wrapping_key_id"] for primary in copy["native_primaries"]] == [
            "inner-old",
            "inner-new",
        ]


def history_transfer(
    *, group=42, backend="quepaxa", index=28, scope="ab" * 16, native=None
):
    cipher = "aes256-gcm"
    store = dict(
        envelope_cipher=cipher, manifest_cipher=cipher, runs=1, aes256_gcm_runs=1
    )
    materialization = "cd" * 16
    cut = f"{scope}/group-{group}/index-{index}"

    def descriptor(role, domain, member):
        return dict(
            version=1,
            revision=1,
            cipher=cipher,
            key_reference=(native or role) if role in ("primary", "frozen") else role,
            key_version=None,
            member=member,
            scope=domain,
            role=f"raft_transfer_{role}",
            recovery="cold_reopen_and_read",
        )

    return dict(
        index=index,
        transfer_scope=scope,
        transfer_materialization=materialization,
        payload_key_id="payload",
        primary_key_id=native or "primary",
        frozen_key_id=native or "frozen",
        witness_key_id="witness",
        transfer_ciphers=dict(
            payload=dict(envelope_cipher=cipher, cipher=cipher),
            primary=store,
            frozen=store,
            witness=cipher,
        ),
        transfer_dependencies=dict(
            payload=descriptor("payload", "antfly/data-raft/apply-snapshot/v1", cut),
            witness=descriptor(
                "witness",
                "antfly/data-raft/apply-snapshot-witness/v1",
                f"{cut}/{materialization}",
            ),
            primary=descriptor(
                "primary",
                "antfly/directory-primary-key/v1",
                f"{backend}/native/{cut}/primary",
            ),
            frozen=descriptor(
                "frozen",
                "antfly/directory-primary-key/v1",
                f"{backend}/native/{cut}/frozen",
            ),
        ),
    )


@pytest.fixture
def sealed_history(tmp_path):
    root = tmp_path / "archive"
    wal = root / "wal"
    wal.mkdir(parents=True)
    (wal / "directory.key").write_bytes(b"envelope")
    (wal / "run.tbl").write_bytes(b"journal")
    (root / "archive.v1.json").write_bytes(b"manifest")
    ring = tmp_path / "ring"
    ring.write_text("{}")
    args = SimpleNamespace(
        inventory=tmp_path / "inventory.json",
        antfly="antfly",
        directory_keyring=str(ring),
        file_keyring=None,
        archive_keyring=None,
        retiring_keys={"old"},
        timeout=10,
        max_input_bytes=None,
    )
    pin = dict(
        manifest_sha256="ab" * 32,
        node=1,
        voters=3,
        compacted=True,
        snapshot_index=28,
        transfer_scope="ab" * 16,
        ready=dict(
            group=42,
            predecessor_epoch=7,
            plan_digest=[17] * 32,
            cut=dict(index=33, hash=[37] * 32),
        ),
    )
    copy = dict(
        ref="sealed",
        format="directory_key",
        path="archive/wal/directory.key",
        owner="quepaxa-history-archive/" + "ce" * 32 + "/2/42/7/1",
        sha256="ef" * 32,
        quepaxa_history=pin,
    )
    return args, copy, wal


@pytest.mark.parametrize(
    "fault",
    [
        "missing",
        "node",
        "hash",
        "path",
        "owner",
        "incarnation",
        "application",
        "application_overflow",
        "extra",
        "last_epoch",
        "system_group",
        "epoch",
        "voters",
        "compacted",
        "missing_scope",
        "zero_scope",
        "future_index",
        "boolean_index",
        "partial_handoff",
    ],
)
def test_invalid_history_pin_rejected(sealed_history, fault):
    _, copy, _ = sealed_history
    pin = copy["quepaxa_history"]
    if fault == "missing":
        del copy["quepaxa_history"]
    elif fault == "hash":
        pin["ready"]["cut"]["hash"][0] = True
    elif fault == "last_epoch":
        pin["ready"]["predecessor_epoch"] = 2**64 - 1
        copy["owner"] = copy["owner"].replace("/42/7/", f"/42/{2**64 - 1}/")
    elif fault == "system_group":
        pin["ready"]["group"] = 2**63
        copy["owner"] = copy["owner"].replace("/42/7/", f"/{2**63}/7/")
    elif fault == "epoch":
        pin["ready"]["predecessor_epoch"] = 8
    elif fault == "owner":
        copy["owner"] = "ordinary"
    elif fault == "incarnation":
        copy["owner"] = copy["owner"].replace("ce" * 32, "ce" * 31)
    elif fault in ("application", "application_overflow"):
        application = "02" if fault == "application" else str(2**64)
        copy["owner"] = copy["owner"].replace("/2/", f"/{application}/")
    elif fault == "path":
        copy["path"] = "directory.key"
    elif fault == "missing_scope":
        del pin["transfer_scope"]
    elif fault == "zero_scope":
        pin["transfer_scope"] = "00" * 16
    elif fault == "future_index":
        pin["snapshot_index"] = pin["ready"]["cut"]["index"] + 1
    elif fault == "boolean_index":
        pin["snapshot_index"] = True
    elif fault == "partial_handoff":
        pin["compacted"] = False
        del pin["snapshot_index"]
    else:
        pin[fault] = dict(node=True, voters=4, extra=1, compacted=1)[fault]
    with pytest.raises(ValueError):
        retention.inventory(json.dumps(dict(version=1, copies=[copy])))


@pytest.mark.parametrize(
    "change",
    [
        "rewrap",
        "later_epoch",
        "stale_index",
        "peer",
        "plan",
        "cut",
        "voters",
        "application",
        "manifest",
        "transfer",
        "package",
    ],
)
@pytest.mark.parametrize("retiring", ["old", "unused"])
def test_local_history_reconciles_verified_copies(
    sealed_history, monkeypatch, capsys, change, retiring
):
    args, first, _ = sealed_history
    second = json.loads(json.dumps(first))
    second.update(ref="other", path="other/wal/directory.key", sha256="ab" * 32)
    pin = second["quepaxa_history"]
    peer = change not in ("rewrap", "transfer", "package")
    if peer:
        pin.update(node=2, manifest_sha256="bc" * 32)
        second["owner"] = first["owner"][:-1] + "2"
    if change in ("later_epoch", "stale_index"):
        second["owner"] = second["owner"].replace("/42/7/", "/42/8/")
        pin["ready"]["predecessor_epoch"] += 1
        pin["ready"]["plan_digest"][0] += 1
        if change == "later_epoch":
            pin["ready"]["cut"]["index"] += 1
    if change == "plan":
        pin["ready"]["plan_digest"][0] += 1
    elif change == "cut":
        pin["ready"]["cut"]["index"] += 1
    elif change == "voters":
        pin["voters"] = 5
    elif change == "application":
        second["owner"] = second["owner"].replace("/2/42/", "/3/42/")
    elif change == "manifest":
        pin["manifest_sha256"] = first["quepaxa_history"]["manifest_sha256"]

    def verified(copy, *_):
        original = copy["ref"] == "sealed"
        transfer = history_transfer()
        if change == "transfer" and not original:
            transfer["primary_key_id"] = "different"
        return dict(
            status="requires_key"
            if original and retiring == "old"
            else "verified_other_key",
            object_id="aa" * 16 if original or not peer else "bb" * 16,
            wrapping_key_id="old" if original else "new",
            quepaxa_history=copy["quepaxa_history"],
            quepaxa_transfer=transfer,
            quepaxa_package_sha256=(
                "aa" if change == "package" and not original else "bb"
            )
            * 32,
        )

    monkeypatch.setattr(retention, "verify_with_deadline", verified)
    args.inventory.write_text(json.dumps(dict(version=1, copies=[first, second])))
    code = retention.main([str(args.inventory), "--retiring-key", retiring])
    report = json.loads(capsys.readouterr().out)
    assert report["copies"][0]["status"] == (
        "requires_key" if retiring == "old" else "verified_other_key"
    )
    if change in ("rewrap", "peer", "later_epoch"):
        if retiring == "old":
            assert code == 1 and report["status"] == "retirement_dependency"
        else:
            assert code == 0 and report["status"] == "verified_clear"
    else:
        assert code == 2 and report["status"] == "unverified"
        assert report["reason"] == "conflicting_directory_evidence"


@pytest.mark.parametrize("change", [None, "owner", "key"])
def test_local_native_archive_matches_direct_envelope(change):
    digest = "ab" * 32
    items = [
        dict(format="directory_key", owner="table", sha256=digest),
        dict(
            format="native_primary_afe",
            native_primary_owners=[
                dict(group_id=1, owner="other" if change == "owner" else "table")
            ],
        ),
    ]
    rows = [
        dict(status="verified_other_key", object_id="12" * 16, wrapping_key_id="new"),
        dict(
            status="verified_other_key",
            native_primaries=[
                dict(
                    group_id=1,
                    envelope_sha256=digest,
                    wrapping_key_id="other" if change == "key" else "new",
                )
            ],
        ),
    ]
    rows[0].update(format="directory_key", expected_sha256=digest)
    rows[1].update(
        format="native_primary_afe",
        expected_sha256="cd" * 32,
        object_id="34" * 16,
        wrapping_key_id="outer",
    )
    assert retention.retention_conflict(items, rows) == (
        "conflicting_directory_evidence" if change else None
    )


def test_unpinned_handoff_blocks_retirement(sealed_history, monkeypatch):
    args, copy, wal = sealed_history
    pin = copy["quepaxa_history"]
    pin["compacted"] = False
    del pin["snapshot_index"], pin["transfer_scope"]
    (wal.parent / "quepaxa-handoff-archive.v1").write_bytes(b"snapshot")
    retention.inventory(json.dumps(dict(version=1, copies=[copy])))
    monkeypatch.setattr(
        retention, "native_report", lambda *_: pytest.fail("unpinned handoff")
    )
    assert retention.verify(copy, args, {}) == dict(
        status="unverified", reason="history_package_mismatch"
    )


@pytest.mark.parametrize(
    "fault",
    [
        None,
        "changed",
        "utf8",
        "wrong_utf8",
        "wrong_plan",
        "wrong_node",
        "wrong_envelope",
        "missing_transfer",
        "partial_package",
        "unlisted_compaction",
        "missing_package",
        "changed_package",
        "stale_package_digest",
        "wrong_scope",
        "wrong_checkpoint",
        "wrong_member",
        "wrong_backend",
        "missing_primary",
        "changed_transfer_ring",
        "failed",
        "symlink",
        "limit",
    ],
)
@pytest.mark.parametrize("compacted", [True, False])
def test_history_needs_replay_and_stable_journal(
    sealed_history, monkeypatch, fault, compacted
):
    args, copy, wal = sealed_history
    pin = copy["quepaxa_history"]
    pin["compacted"] = compacted
    if fault != "missing_package":
        (wal.parent / "quepaxa-handoff-archive.v1").write_bytes(b"snapshot")
    if fault == "stale_package_digest":
        # The native replay must agree with preflight even if stat is unchanged.
        pin_file = retention.pin_inventory_file

        def stale_digest(path, generation, cache):
            prefix, digest = pin_file(path, generation, cache)
            if path.name == "quepaxa-handoff-archive.v1":
                digest = hashlib.sha256(b"replaced").hexdigest()
            return prefix, digest

        monkeypatch.setattr(retention, "pin_inventory_file", stale_digest)
    if fault == "partial_package":
        (wal.parent / "quepaxa-handoff-archive.v1.partial").write_bytes(b"staging")
    if fault == "unlisted_compaction":
        (wal.parent / "quepaxa-compaction-snapshot.v1").write_bytes(b"staging")
    retention.inventory(json.dumps(dict(version=1, copies=[copy])))
    envelope = dict(
        format="directory_key",
        index_format="primary",
        required_wal_cipher="aes256-gcm",
        store_id="aa" * 16,
        wrapping_key_id="new",
        sha256=copy["sha256"],
    )
    transfer_ring = wal.parent.parent / "transfer.json"
    transfer_ring.write_text("{}")
    monkeypatch.setenv("ANTFLY_QUEPAXA_DATA_SNAPSHOT_KEYRING", str(transfer_ring))
    calls = []
    if fault == "symlink":
        (wal / "alias").symlink_to(wal / "run.tbl")
    if fault == "limit":
        args.max_input_bytes = 10

    def native(command, timeout, *, request=None):
        calls.append(command[2])
        if command[2] == "verify-directory-key":
            assert command[4] == copy["owner"]
            return envelope
        assert command[3:] == [
            wal.parent,
            args.directory_keyring,
            pin["manifest_sha256"],
        ]
        assert json.loads(request) == pin["ready"]
        replay = json.loads(json.dumps(dict(version=1, envelope=envelope, **pin)))
        if fault != "missing_transfer":
            replay["transfer"] = history_transfer()
        if fault == "wrong_scope":
            replay["transfer"]["transfer_scope"] = "ef" * 16
        if fault == "wrong_checkpoint":
            replay["transfer"]["index"] = 29
        if fault == "wrong_member":
            replay["transfer"]["transfer_dependencies"]["payload"]["member"] = "other"
        if fault == "wrong_backend":
            primary = replay["transfer"]["transfer_dependencies"]["primary"]
            primary["member"] = primary["member"].replace("quepaxa/", "raft/")
        if fault == "missing_primary":
            replay["transfer"]["primary_key_id"] = None
        if fault == "changed_package":
            (wal.parent / "quepaxa-handoff-archive.v1").write_bytes(b"replaced")
        if fault == "changed_transfer_ring":
            transfer_ring.write_text("changed")
        if fault == "failed":
            raise subprocess.CalledProcessError(1, command)
        if fault == "changed":
            (wal / "run.tbl").write_bytes(b"changed journal")
        if fault in ("utf8", "wrong_utf8"):
            ready = replay["ready"]
            ready["plan_digest"] = bytes(ready["plan_digest"]).decode()
            ready["cut"]["hash"] = bytes(ready["cut"]["hash"]).decode()
            if fault == "wrong_utf8":
                ready["cut"]["hash"] = "x" * 32
        if fault == "wrong_plan":
            replay["ready"]["plan_digest"][0] ^= 1
        if fault == "wrong_node":
            replay["node"] = True
        if fault == "wrong_envelope":
            replay["envelope"]["store_id"] = "ee" * 16
        return replay

    monkeypatch.setattr(retention, "native_report", native)
    sources = {}
    result = retention.verify(copy, args, sources)
    if fault not in (None, "utf8"):
        assert result["status"] == "unverified"
        assert not sources
        return
    assert calls == ["verify-directory-key", "verify-quepaxa-history"]
    assert result["status"] == "verified_other_key"
    assert result["quepaxa_history"] == pin
    assert result["quepaxa_transfer"] == history_transfer()
    assert result["quepaxa_package_sha256"] == hashlib.sha256(b"snapshot").hexdigest()
    for key in ("primary", "payload", "witness", "frozen"):
        args.retiring_keys = {key}
        blocked = retention.verify(copy, args, {})
        assert blocked["status"] == "requires_key"
        assert (
            key
            in fleet.local_dependencies(dict(blocked, format="directory_key"), False)[0]
        )
    (wal / "run.tbl").write_bytes(b"later change")
    assert not retention.current_generations(sources["sealed"])


@pytest.mark.parametrize(
    "relative,body",
    [
        ("snapshots/locator.v2.part", b""),
        ("snapshots/locator.v2", b"interrupted"),
        ("custom/17-1-4-27-2.v2.part", b""),
        ("custom/managed-79-" + "ab" * 32 + ".v2", b""),
        ("custom/cohort-v1-" + "cd" * 32 + ".v2.part", b""),
        ("custom/locator.v2.part", b"\x80"),
        ("custom/locator.v2.part", (0x80000000 + 4096).to_bytes(4, "little")),
        ("custom/locator.v2", bytes(4) + b"AFSNAP2\x00"),
    ],
)
def test_detached_raft_transport_requires_separate_verification(
    tmp_path, relative, body
):
    root = tmp_path / "detached"
    spool = root / relative
    spool.parent.mkdir(parents=True)
    # An interrupted upload can predate the first voter WAL or payload byte.
    spool.write_bytes(body)
    with pytest.raises(ValueError, match="unresolved Raft snapshot transfer"):
        retention.directory_envelope_members(root)


def test_raft_transport_probe_pins_unrelated_v2_generation(tmp_path):
    journal = tmp_path / "quepaxa-results.v2"
    journal.write_bytes(b"QRA4" + bytes(96))
    _, _, pins, _ = retention.directory_envelope_members(tmp_path)
    assert retention.current_generations(pins.items())
    journal.write_bytes(bytes(4) + b"AFSNAP2\x00")
    assert not retention.current_generations(pins.items())
    with pytest.raises(ValueError, match="unresolved Raft snapshot transfer"):
        retention.directory_envelope_members(tmp_path)


def test_raft_transport_probe_limits_sparse_reads_and_rejects_short_io(
    tmp_path, monkeypatch
):
    from contextlib import nullcontext

    from recovery import retained_inventory

    spool = tmp_path / "custom.v2"
    spool.touch()
    reads = []

    def probe(pins):
        assert pins[0][0] == spool

        def read1(limit):
            reads.append(limit)
            return bytes(11)

        return nullcontext((SimpleNamespace(read1=read1), 8 << 30))

    monkeypatch.setattr(retained_inventory, "open_pinned", probe)
    with pytest.raises(ValueError, match="short Raft snapshot transfer header"):
        retention.directory_envelope_members(tmp_path)
    assert reads == [12]


@pytest.mark.parametrize(
    ("change", "exit_code"),
    [
        ("rewrapped", 0),
        ("historical", 1),
        ("conflicting_alias", 2),
        ("omitted", 2),
        ("omitted_retained", 2),
        ("omitted_normalized", 2),
        ("duplicate", 2),
        ("wrong_voter", 2),
        ("wrong_group", 2),
        ("opaque_wal", 2),
        ("zero_reference", 2),
        ("uppercase_reference", 2),
        ("different_owner", 2),
        ("wrong_term", 2),
        ("different_size", 2),
        ("invalid_digest", 2),
        ("replaced_during_scan", 2),
        ("staged", 2),
        ("detached_stage", 2),
        ("detached_active", 2),
        ("detached_retained", 2),
        ("detached_bound", 1),
        ("orphan_named", 2),
        ("orphan_claimed", 2),
        ("orphan_bad_cut", 2),
        ("transport_spool", 2),
        ("unexpected_directory", 2),
        ("unexpected_retained_directory", 2),
        ("narrow_root", 2),
    ],
)
def test_raft_snapshot_audit_includes_current_and_retained_paths(
    tmp_path, monkeypatch, capsys, change, exit_code
):
    node = tmp_path / "group-17" / "node-4"
    wal = node / "raft-log" / "state-wal"
    wal.mkdir(parents=True)
    (wal / "wal.protection").touch()
    envelope = wal / "directory.key"
    envelope.write_bytes(b"envelope")
    current = node / "snapshots" / "state-27-2.snap"
    current.parent.mkdir()
    current.write_bytes(b"snapshot")
    reference = {"zero_reference": "00", "uppercase_reference": "AF"}.get(change, "af")
    retained = current.parent / "retained" / (reference * 32 + ".snap")
    retained.parent.mkdir()
    if change == "historical":
        retained.write_bytes(b"old-wrap")
    else:
        retained.hardlink_to(current)
    keys = tmp_path / "keys"
    keys.touch()
    owner = f"antfly/data-raft/wal/v1/{'ab' * 16}/17/4"
    copies = [
        {
            "ref": "wal",
            "path": str(envelope),
            "format": "directory_key",
            "owner": owner,
            "sha256": hashlib.sha256(envelope.read_bytes()).hexdigest(),
        }
    ]
    for ref, path in (("current", current), ("retained", retained)):
        copies.append(
            {
                "ref": ref,
                "path": str(path),
                "format": "raft_snapshot",
                "owner": owner,
                "sha256": hashlib.sha256(path.read_bytes()).hexdigest(),
                "index": 27,
                "term": 2,
            }
        )
    if change == "omitted":
        copies.pop(1)
    if change in ("omitted_retained", "omitted_normalized"):
        copies.pop()
    if change == "omitted_normalized":
        copies[0]["path"] = str(wal / ".." / "state-wal" / "directory.key")
    if change == "duplicate":
        copies.append({**copies[-1], "ref": "alias"})
    if change == "different_owner":
        copies[-1]["owner"] = owner[:-1] + "5"
    if change in ("wrong_voter", "wrong_group"):
        # Internally consistent receipts still need to match the voter path.
        for item in copies:
            item["owner"] = (
                owner[:-1] + "5"
                if change == "wrong_voter"
                else owner.replace("/17/", "/18/")
            )
    if change == "opaque_wal":
        # Changing the WAL owner must not turn sibling snapshots into
        # detached files outside the required enrollment scan.
        copies = [dict(copies[0], owner="opaque")]
    if change == "staged":
        current.with_suffix(".snap.tmp-1").touch()
    extra = None
    if change.startswith(("detached_", "orphan_")):
        # The WAL is absent from the copied subtree. Even identical bytes
        # need their own audit because rewrap can later split the names.
        relative = {
            "detached_stage": "detached/snapshots/state-27-2.snap.tmp-1",
            "detached_active": "detached/snapshots/state-27-2.snap",
            "detached_retained": f"detached/snapshots/retained/{retained.name}",
            "detached_bound": "archive/group-17/node-4/snapshots/state-27-2.snap",
            "orphan_named": "group-18/node-4/snapshots/interrupted",
            "orphan_claimed": "group-18/node-4/snapshots/state-27-2.snap",
            "orphan_bad_cut": "archive/snapshots/state-28-2.snap",
        }[change]
        extra = node / relative
        extra.parent.mkdir(parents=True)
        if change == "detached_bound":
            extra.write_bytes(b"old-wrap")
        else:
            extra.hardlink_to(current)
        if change in ("orphan_claimed", "orphan_bad_cut", "detached_bound"):
            copies.append(
                dict(
                    copies[1],
                    ref="detached",
                    path=str(extra),
                    sha256=hashlib.sha256(extra.read_bytes()).hexdigest(),
                )
            )
    if change == "transport_spool":
        # The HTTP store is rooted beside the group tree. Fully verified
        # state and retained receipts cannot clear its separate transfer.
        transport = tmp_path / "snapshots"
        transport.mkdir()
        (transport / "17-1-4-27-2.v2.part").touch()
    if change in ("unexpected_directory", "unexpected_retained_directory"):
        parent = (
            retained.parent
            if change == "unexpected_retained_directory"
            else current.parent
        )
        (parent / "nested").mkdir()
        (parent / "nested" / current.name).hardlink_to(current)

    def verify(command, timeout):
        assert timeout > 0
        path = command[3]
        report = {
            "sha256": hashlib.sha256(path.read_bytes()).hexdigest(),
            "wrapping_key_id": "old"
            if (change in ("historical", "conflicting_alias") and path == retained)
            or (change == "detached_bound" and path == extra)
            else "current",
        }
        if path.name == "directory.key":
            return dict(
                **report,
                format="directory_key",
                store_id="ff" * 16,
                index_format="primary",
                required_wal_cipher="aes256-gcm",
            )
        assert command[1:3] == ["storage", "verify-raft-snapshot"]
        assert command[5:] == [str(keys), "27", "2", "--max-input-bytes", "100"]
        if change == "replaced_during_scan" and path == retained:
            retained.unlink()
            retained.write_bytes(b"replacement")
        return dict(
            **report,
            format="raft_snapshot",
            owner=command[4],
            term=True if change == "wrong_term" else 2,
            index=27,
            digest="11" * 32,
            ciphertext_digest="bad" if change == "invalid_digest" else "22" * 32,
            changed=False,
            cipher="aes256-gcm",
            size_bytes=9 if change == "different_size" else 8,
        )

    monkeypatch.setattr(retention, "native_report", verify)
    inventory = tmp_path / "inventory.json"
    inventory.write_text(json.dumps({"version": 1, "copies": copies}))
    root = {"narrow_root": wal, "transport_spool": tmp_path}.get(change, node)
    assert (
        retention.main(
            [
                str(inventory),
                "--retiring-key",
                "old",
                "--directory-keyring",
                str(keys),
                "--directory-envelope-root",
                str(root),
                "--max-input-bytes",
                "100",
            ]
        )
        == exit_code
    )
    report = json.loads(capsys.readouterr().out)
    (coverage,) = report["directory_envelope_coverage"]
    if change == "conflicting_alias":
        assert coverage["status"] == "verified"
        assert report["reason"] == "conflicting_retained_evidence"
        assert report["copies"][-1]["status"] == "requires_key"
    elif exit_code == 2:
        assert coverage["status"] == "unverified"
        if change.startswith(("detached_", "orphan_")):
            assert coverage["reason"] == "incomplete_raft_snapshots"
    else:
        assert coverage["status"] == "verified"
        refs = ["current", "retained"]
        if change == "detached_bound":
            refs.insert(1, "detached")
        assert coverage["raft_snapshot_refs"] == refs
        assert coverage["envelope_count"] == 1
        fleet.match_local_inventory(
            inventory.read_bytes(), report, inventory_dir=tmp_path
        )
        scan = fleet.FleetEvidence({"old"})
        assert (
            fleet.local_status(
                report,
                {"repository_roots": [], "directory_envelope_roots": [str(node)]},
                {"old"},
                set(),
                scan,
            )
            == report["status"]
        )
        retiring = {"historical": ["retained"], "detached_bound": ["detached"]}
        assert [r["ref"] for _, r in scan.matches] == retiring.get(change, [])
        with pytest.raises(ValueError):
            fleet.local_dependencies(report["copies"][-1], True)
        # A replay may have no access to the original disk. It must still
        # reject an entire internally consistent cut moved to a different voter.
        relocated = node.with_name("node-5")
        coverage["path"] = str(relocated)
        for item in copies:
            item["path"] = str(relocated / Path(item["path"]).relative_to(node))
        with pytest.raises(ValueError, match="Raft WAL owner differs"):
            fleet.match_local_inventory(
                json.dumps(dict(version=1, copies=copies)).encode(),
                report,
                inventory_dir=tmp_path,
            )


@pytest.mark.parametrize(
    ("change", "expected"),
    [
        ("payload", 1),
        ("witness", 1),
        ("primary", 1),
        ("frozen", 1),
        ("shared", 1),
        ("logical", 0),
        ("uncertified_stage", 2),
        ("missing_primary", 2),
        ("missing_frozen", 2),
        ("invalid_primary", 2),
        ("invalid_frozen", 2),
        ("orphan_witness", 2),
        ("orphan_frozen", 2),
        ("unwitnessed", 2),
        ("unwitnessed_frozen", 2),
        ("named", 0),
        ("unknown_profile", 2),
        ("missing_keyring", 2),
        ("missing_witness", 2),
        ("invalid_witness", 2),
        ("invalid_payload", 2),
        ("wrong_scope", 2),
        ("outer_only", 2),
        ("changed_keyring", 2),
        ("changed_profile", 2),
    ],
)
def test_raft_snapshot_transfer_keys(tmp_path, monkeypatch, capsys, change, expected):
    snapshot = tmp_path / "state-27-2.snap"
    if change == "uncertified_stage":
        snapshot = tmp_path / "snapshots/state-27-2.snap.tmp-123"
        snapshot.parent.mkdir()
    snapshot.write_bytes(b"encrypted snapshot")
    wal = tmp_path / "wal.json"
    transfer = tmp_path / "transfer.json"
    profiles = tmp_path / "profiles.json"
    wal.touch()
    transfer.touch()
    profiles.write_text(json.dumps({"next": {"keyring": transfer.name}}))
    identity = {
        "format": "raft_snapshot",
        "owner": f"antfly/data-raft/wal/v1/{'ab' * 16}/17/4",
        "index": 27,
        "term": 2,
        "sha256": hashlib.sha256(snapshot.read_bytes()).hexdigest(),
    }
    scope = "cd" * 16
    copy = dict(
        **identity,
        ref="cut",
        path=str(snapshot.relative_to(tmp_path)),
        transfer_scope=scope,
    )
    inventory = tmp_path / "inventory.json"
    args = [str(inventory), "--retiring-key", "old", "--directory-keyring", str(wal)]
    if change != "missing_keyring":
        args.extend(["--snapshot-transfer-keyring", str(transfer)])
    if change in ("named", "unknown_profile", "changed_profile"):
        copy["transfer_recovery_profile"] = (
            "bad" if change == "unknown_profile" else "next"
        )
        args[-1] = str(wal)
        args.extend(["--keyring-profiles", str(profiles)])
    inventory.write_text(json.dumps({"version": 1, "copies": [copy]}))

    def verify(command, timeout):
        assert timeout > 0 and change not in ("missing_keyring", "unknown_profile")
        assert change != "uncertified_stage"
        assert command[1:8] == [
            "storage",
            "verify-raft-snapshot",
            snapshot,
            identity["owner"],
            str(wal),
            "27",
            "2",
        ]
        assert list(map(str, command[8:])) == [
            "--transfer-keyring",
            str(transfer),
            "--transfer-scope",
            scope,
        ]
        receipt = dict(
            **identity,
            changed=False,
            wrapping_key_id="wal",
            size_bytes=snapshot.stat().st_size,
            digest="ab" * 32,
            ciphertext_digest="cc" * 32,
            cipher="aes256-gcm",
        )
        if change != "outer_only":
            receipt.update(
                transfer_scope=scope if change != "wrong_scope" else "ef" * 16,
                payload_key_id="old" if change == "payload" else "new",
                witness_key_id=None,
                primary_key_id=None,
                frozen_key_id=None,
            )
        if change in ("primary", "witness", "frozen", "shared"):
            receipt.update(
                primary_key_id="old" if change in ("primary", "shared") else "live",
                frozen_key_id="old" if change in ("frozen", "shared") else None,
                witness_key_id="old" if change in ("witness", "shared") else "new",
            )
        if change in ("unwitnessed", "unwitnessed_frozen"):
            receipt["primary_key_id"] = "live"
            if change == "unwitnessed_frozen":
                receipt["frozen_key_id"] = "archive"
        if change in ("orphan_witness", "orphan_frozen"):
            receipt[change.removeprefix("orphan_") + "_key_id"] = "other"
        if change in ("missing_witness", "missing_primary", "missing_frozen"):
            del receipt[change.removeprefix("missing_") + "_key_id"]
        if change in ("invalid_witness", "invalid_primary", "invalid_frozen"):
            receipt.update(primary_key_id="live", witness_key_id="new")
            receipt[change.removeprefix("invalid_") + "_key_id"] = False
        if change == "invalid_payload":
            receipt["payload_key_id"] = " "
        if change == "changed_keyring":
            transfer.write_text("changed")
        if change == "changed_profile":
            profiles.write_text("changed")
        return receipt

    monkeypatch.setattr(retention, "native_report", verify)
    assert retention.main(args) == expected
    report = json.loads(capsys.readouterr().out)
    row = report["copies"][0]
    if expected == 2:
        assert row["status"] == "unverified"
    else:
        fleet.match_local_inventory(inventory.read_bytes(), report)
        if change == "logical":
            interrupted = dict(copy, path="snapshots/state-27-2.snap.tmp-123")
            with pytest.raises(ValueError, match="detached Raft snapshot"):
                fleet.match_local_inventory(
                    json.dumps(dict(version=1, copies=[interrupted])).encode(), report
                )
        references, _, _ = fleet.local_dependencies(row, False)
        if change == "shared":
            assert retained_bindings.raft_transfer_keys(row) == ("new", "old")
        assert (
            references
            == {
                "payload": {"wal", "old"},
                "witness": {"wal", "old", "new", "live"},
                "primary": {"wal", "old", "new"},
                "frozen": {"wal", "old", "new", "live"},
                "shared": {"wal", "old", "new"},
                "logical": {"wal", "new"},
                "named": {"wal", "new"},
            }[change]
        )


@pytest.mark.parametrize(
    "layer,target,code",
    [
        ("wal", "aes256-gcm", 1),
        ("logical", "aes256-gcm", 1),
        ("native", "aes256-gcm", 1),
    ],
)
def test_raft_snapshot_cipher_retirement(
    tmp_path, monkeypatch, capsys, layer, target, code
):
    snapshot = tmp_path / "state-27-2.snap"
    snapshot.write_bytes(b"encrypted snapshot")
    wal = tmp_path / "wal.json"
    transfer = tmp_path / "transfer.json"
    wal.touch()
    transfer.touch()
    identity = dict(
        format="raft_snapshot",
        owner=f"antfly/data-raft/wal/v1/{'ab' * 16}/17/4",
        index=27,
        term=2,
        sha256=hashlib.sha256(snapshot.read_bytes()).hexdigest(),
    )
    if layer != "wal":
        identity["transfer_scope"] = "cd" * 16
    inventory = tmp_path / "inventory.json"
    inventory.write_text(
        json.dumps(
            dict(version=1, copies=[dict(**identity, ref="cut", path=snapshot.name)])
        )
    )
    receipt = dict(
        **identity,
        changed=False,
        wrapping_key_id="wal",
        size_bytes=snapshot.stat().st_size,
        digest="ab" * 32,
        ciphertext_digest="cc" * 32,
        cipher="aes256-gcm",
        envelope_cipher="aes256-gcm",
    )
    if layer != "wal":
        receipt.update(
            payload_key_id="payload",
            primary_key_id=None,
            frozen_key_id=None,
            witness_key_id=None,
            transfer_ciphers=dict(
                payload=dict(cipher="aes256-gcm", envelope_cipher="aes256-gcm"),
                primary=None,
                frozen=None,
                witness=None,
            ),
        )
    if layer == "native":
        receipt.update(
            primary_key_id="live", frozen_key_id="base", witness_key_id="payload"
        )
        checkpoint = dict(
            envelope_cipher="aes256-gcm",
            manifest_cipher="aes256-gcm",
            runs=1,
            aes256_gcm_runs=1,
        )
        receipt["transfer_ciphers"].update(
            primary=checkpoint,
            frozen=dict(checkpoint, runs=2, aes256_gcm_runs=2),
            witness="aes256-gcm",
        )

    def verify(command, timeout):
        assert ("--transfer-scope" in command) == (layer != "wal")
        return receipt

    monkeypatch.setattr(retention, "native_report", verify)
    args = [
        str(inventory),
        "--directory-keyring",
        str(wal),
        "--snapshot-transfer-keyring",
        str(transfer),
        "--retiring-archive-cipher",
        target,
    ]
    scope_name, member = snapshot_identity(identity)
    receipt["key_dependency"] = dict(
        version=1,
        role="raft_snapshot",
        scope=scope_name,
        member=member,
        revision=1,
        key_reference="wal",
        key_version=None,
        cipher=receipt["envelope_cipher"],
        recovery="cold_reopen_and_read",
    )
    if layer != "wal":
        receipt["transfer_materialization"] = "ef" * 16
        cut = f"{identity['transfer_scope']}/group-17/index-27"
        evidence = receipt["transfer_dependencies"] = {}
        for role, suite in receipt["transfer_ciphers"].items():
            if suite is None:
                evidence[role] = None
                continue
            scope, name = "antfly/directory-primary-key/v1", f"raft/native/{cut}/{role}"
            if role == "payload":
                scope, name = "antfly/data-raft/apply-snapshot/v1", cut
            if role == "witness":
                scope = "antfly/data-raft/apply-snapshot-witness/v1"
                name = f"{cut}/{receipt['transfer_materialization']}"
            evidence[role] = dict(
                receipt["key_dependency"],
                role=f"raft_transfer_{role}",
                scope=scope,
                member=name,
                key_reference=receipt[f"{role}_key_id"],
                cipher=suite if role == "witness" else suite["envelope_cipher"],
            )
    args.append("--require-key-descriptors")
    assert retention.main(args) == code
    report = json.loads(capsys.readouterr().out)
    (row,) = report["copies"]
    assert row["key_dependency"] == receipt["key_dependency"]
    assert row["cipher_scope_complete"] is (layer != "wal")
    assert row["matched_archive_ciphers"] == ([target] if code == 1 else [])
    with pytest.raises(ValueError):
        fleet.local_dependencies(dict(row, cipher_scope_complete=layer == "wal"), True)
    legacy = dict(row)
    del legacy["envelope_cipher"]
    with pytest.raises(ValueError):
        fleet.local_dependencies(legacy, True)
    scope = {"repository_roots": [], "directory_envelope_roots": []}
    if code == 2:
        assert row["reason"] == "archive_cipher_unverified"
        with pytest.raises(ValueError):
            fleet.local_status(report, scope, set(), {target}, None)
    else:
        fleet.match_local_inventory(inventory.read_bytes(), report)
        assert (
            fleet.local_status(report, scope, set(), {target}, None) == report["status"]
        )
    if layer != "wal":
        assert row["transfer_dependencies"] == evidence
        require_descriptors(row)
        legacy = dict(row)
        del legacy["transfer_dependencies"], legacy["transfer_materialization"]
        with pytest.raises(ValueError):
            require_descriptors(legacy)
        with pytest.raises(ValueError, match="missing required transfer"):
            retained_model.retained_dependencies(legacy, False)
        del legacy["key_dependency"]
        assert retained_model.retained_dependencies(legacy, False).keys == (
            retained_model.retained_dependencies(row, False).keys
        )
        for field in (
            "transfer_dependencies",
            "transfer_materialization",
            "transfer_ciphers",
            "key_dependency",
        ):
            incomplete = dict(row)
            del incomplete[field]
            with pytest.raises(ValueError):
                retained_model.retained_dependencies(incomplete, False)
        for role, descriptor in evidence.items():
            if descriptor is None:
                continue
            for field, wrong in (
                ("role", "raft_snapshot"),
                ("key_reference", "different"),
                ("member", "stale"),
                ("scope", "other"),
                ("revision", 2),
                ("cipher", "wrong"),
            ):
                changed = dict(evidence)
                changed[role] = {**descriptor, field: wrong}
                with pytest.raises(ValueError):
                    fleet.local_dependencies(
                        dict(row, transfer_dependencies=changed), False
                    )
    if layer == "native":
        with pytest.raises(ValueError):
            retained_model.retained_dependencies(
                dict(row, transfer_materialization="bc" * 16), False
            )
        assert {
            item.role: item.envelope.role
            for item in retained_model.retained_dependencies(row, True).components
        } == {
            "wal": "raft_snapshot",
            **{role: "raft_transfer_" + role for role in evidence},
        }
    if layer == "native":
        # Both voters can present internally consistent descriptors. Identical
        # logical digests must still agree about the witness materialization.
        mirror = json.loads(json.dumps(row))
        targets = {"old"}
        rows = {"source": row, "mirror": mirror}
        reports = {
            name: (
                {"audit": fleet.LOCAL, "inventory": name},
                {"copies": [copy]},
                fleet.FleetEvidence(targets),
            )
            for name, copy in rows.items()
        }
        results = {name: {"status": fleet.CLEAR} for name in rows}
        assert not fleet.fleet_status(targets, reports, results)["unverified_scopes"]
        mirror["transfer_materialization"] = "bc" * 16
        mirror["transfer_dependencies"]["witness"]["member"] = f"{cut}/{'bc' * 16}"
        require_descriptors(mirror)
        assert set(
            fleet.fleet_status(targets, reports, results)["unverified_scopes"]
        ) == set(rows)
        dependencies = retained_model.retained_dependencies(row, True)
        assert {entry.role: entry.ciphers for entry in dependencies.components} == {
            "wal": {"aes256-gcm"},
            "payload": {"aes256-gcm"},
            "primary": {"aes256-gcm"},
            "frozen": set(retention.RETIREMENT_CIPHERS),
            "witness": {"aes256-gcm"},
        }


@pytest.mark.parametrize(
    "change",
    [
        "extra_role",
        "missing_none",
        "orphan_witness",
        "omitted_witness",
        "missing_primary",
        "unknown_witness",
        "extra_field",
        "missing_envelope",
        "bad_manifest",
        "boolean",
        "negative",
        "too_many",
        "under_count",
        "over_count",
        "missing_count",
        "unscoped",
    ],
)
def test_raft_snapshot_rejects_inconsistent_transfer_ciphers(change):
    checkpoint = dict(
        envelope_cipher="aes256-gcm",
        manifest_cipher="aes256-gcm",
        runs=1,
        aes256_gcm_runs=1,
    )
    transfer = dict(
        payload=dict(cipher="aes256-gcm", envelope_cipher="aes256-gcm"),
        primary=checkpoint,
        frozen=None,
        witness="aes256-gcm",
    )
    row = dict(
        format="raft_snapshot",
        wrapping_key_id="wal",
        cipher="aes256-gcm",
        envelope_cipher="aes256-gcm",
        transfer_ciphers=transfer,
    )
    if change != "unscoped":
        row.update(
            transfer_scope="ab" * 16,
            payload_key_id="p",
            primary_key_id="primary",
            frozen_key_id=None,
            witness_key_id="witness",
        )
    if change == "extra_role":
        transfer["secondary"] = None
    elif change == "missing_none":
        del transfer["frozen"]
    elif change == "orphan_witness":
        row["witness_key_id"] = None
    elif change == "omitted_witness":
        row["witness_key_id"] = None
        transfer["witness"] = None
    elif change == "missing_primary":
        transfer["primary"] = None
    elif change == "unknown_witness":
        transfer["witness"] = "chacha20-poly1305"
    elif change == "extra_field":
        checkpoint["extra"] = 0
    elif change == "missing_envelope":
        del transfer["payload"]["envelope_cipher"]
    elif change == "bad_manifest":
        checkpoint["manifest_cipher"] = None
    elif change == "boolean":
        checkpoint["aes256_gcm_runs"] = True
    elif change == "negative":
        checkpoint["aes256_gcm_runs"] = -1
    elif change == "too_many":
        checkpoint.update(runs=999999, aes256_gcm_runs=999999)
    elif change == "under_count":
        checkpoint["runs"] = 2
    elif change == "over_count":
        checkpoint["runs"] = 0
    elif change == "missing_count":
        del checkpoint["aes256_gcm_runs"]
    for check in (True, False):
        with pytest.raises(ValueError):
            retained_model.retained_dependencies(row, check)


def test_raft_snapshot_transfer_inventory_requires_complete_scopes():
    copy = {
        "ref": "cut",
        "path": "state-27-2.snap",
        "format": "raft_snapshot",
        "owner": f"antfly/data-raft/wal/v1/{'ab' * 16}/17/4",
        "index": 27,
        "term": 2,
        "sha256": "ab" * 32,
    }
    for fields in [
        {"transfer_scope": value}
        for value in ("00" * 16, "DD" * 16, "ab" * 15, None, False)
    ] + [{"transfer_recovery_profile": "next"}]:
        with pytest.raises(ValueError, match="transfer scope"):
            retention.inventory(
                json.dumps({"version": 1, "copies": [{**copy, **fields}]})
            )
    link = {**copy, "ref": "link", "path": "retained.snap", "transfer_scope": "ef" * 16}
    with pytest.raises(ValueError, match="transfer coverage"):
        retention.inventory(json.dumps({"version": 1, "copies": [copy, link]}))


def test_retirement_never_reinterprets_a_managed_archive_as_a_plain_stream():
    args = SimpleNamespace(retiring_keys={"historical-field-key"})
    stream = dict(format="afe", wrapping_key_id="current")
    assert (
        retention.retirement_result(args, stream, stream)["status"]
        == "verified_other_key"
    )
    result = retention.retirement_result(args, {"format": "managed_afe"}, stream)
    assert result == {"status": "unverified", "reason": "verification_failed"}


def test_managed_keys_keep_role_and_cipher_across_local_and_s3_reports():
    tables = [
        dict(
            table="invoices",
            file_wrapping_key_id="shared",
            field_wrapping_key_id="shared",
            **dict.fromkeys(MANAGED_TABLE_CIPHERS, "aes256-gcm"),
        )
    ]
    local = dict(
        format="managed_afe",
        wrapping_key_id="archive-v12",
        archive_cipher="aes256-gcm",
        envelope_cipher="aes256-gcm",
        tables=tables,
    )
    cloud = dict(
        format="managed_afe",
        wrapping_key_id="archive-v12",
        cipher="aes256-gcm",
        envelope_cipher="aes256-gcm",
        tables=["invoices"],
        managed_tables=tables,
        kms_key_arn="provider",
        version_id="object-version",
    )
    dependencies = retained_model.retained_dependencies(local, True)
    uploaded = retained_model.s3_dependencies(cloud, True)
    assert uploaded.components[:-1] == dependencies.components
    assert uploaded.keys == {"provider", "shared", "archive-v12"}
    archive, file, field, provider = uploaded.components
    assert provider.member == "object-version"
    assert all(item.key_version is None for item in uploaded.components)
    assert all(item.scope == "managed_afe" for item in uploaded.components)
    assert all(
        item.recovery_checks == {"restored", "cold_reopen", "data_verified"}
        for item in uploaded.components
    )
    assert archive.ciphers == {"aes256-gcm"}
    assert file.member == field.member == "invoices"
    assert (file.role, field.role, provider.role) == ("file", "field", "s3_kms")
    assert file.ciphers == field.ciphers == {"aes256-gcm"}
    assert not provider.ciphers
    # The object version and the suffix of the opaque archive ID are
    # independent of the wrapping key version.
    assert archive.key_reference == "archive-v12"
    args = SimpleNamespace(
        retiring_keys={"shared"}, retiring_archive_ciphers=["aes256-gcm"]
    )
    report = retention.retirement_result(args, local, local)
    assert report["status"] == "requires_key"
    assert report["matched_archive_ciphers"] == ["aes256-gcm"]
    assert fleet.local_dependencies(report, True) == (
        dependencies.keys,
        dependencies.ciphers,
        True,
    )


def test_snapshot_role_bindings_survive_key_deduplication():
    receipt = dict(
        format="raft_snapshot",
        wrapping_key_id="wal",
        cipher="aes256-gcm",
        transfer_scope="ab" * 16,
        payload_key_id="shared",
        witness_key_id="shared",
        frozen_key_id=None,
        primary_key_id="shared",
    )
    deps = retained_model.retained_dependencies(receipt, False)
    assert deps.keys == {"wal", "shared"}
    assert deps.cipher_scope_complete is None
    wal, *inner = deps.components
    assert wal.ciphers == {"aes256-gcm"}
    assert {item.role for item in inner} == {"payload", "witness", "primary"}
    assert all(item.member == receipt["transfer_scope"] for item in inner)
    assert all(not item.ciphers and not item.recovery_checks for item in inner)
    with pytest.raises(ValueError, match="cannot establish cipher coverage"):
        retained_model.retained_dependencies(receipt, True)


def test_partial_cipher_evidence_stays_with_the_correct_native_primary():
    evidence = dict(
        format="native_primary_afe",
        wrapping_key_id="archive",
        archive_cipher="aes256-gcm",
        envelope_cipher="aes256-gcm",
        native_unclassified_artifacts=1,
        native_primaries=[
            dict(
                group_id=3,
                wrapping_key_id="key-a",
                envelope_cipher="aes256-gcm",
            ),
            dict(group_id=5, wrapping_key_id="key-b"),
        ],
    )
    deps = retained_model.retained_dependencies(evidence, True)
    with pytest.raises(ValueError):
        retained_model.retained_dependencies(
            {k: v for k, v in evidence.items() if k != "envelope_cipher"}, True
        )
    _, first, second = deps.components
    assert first.member == 3 and first.ciphers == {"aes256-gcm"}
    assert second.member == 5 and not second.ciphers
    assert deps.cipher_scope_complete is False
    args = SimpleNamespace(
        retiring_keys=set(), retiring_archive_ciphers=["chacha20-poly1305"]
    )
    report = retention.retirement_result(args, evidence, evidence)
    assert report["status"] == "unverified"
    assert report["cipher_scope_complete"] is False
    assert fleet.local_dependencies(report, True)[2] is False
    report["cipher_scope_complete"] = True
    with pytest.raises(ValueError, match="inconsistent native cipher coverage"):
        fleet.local_dependencies(report, True)


@pytest.mark.parametrize("fmt", ["artifact_root", "pgwire_spool", "workflow_artifacts"])
def test_retained_root_reconciliation(tmp_path, monkeypatch, fmt):
    root = tmp_path / "root"
    root.mkdir()
    for name in ("artifact.key", "artifact.key.lock", "identity", "payload"):
        (root / name).write_bytes(b"example")
    ring = tmp_path / "keyring"
    ring.write_text("{}")
    copy = dict(
        ref="daily",
        format=fmt,
        path="root",
        sha256="ab" * 32,
        namespace="cd" * 32,
        envelope_sha256="ee" * 32,
    )
    if fmt == "workflow_artifacts":
        for owner in (None, "", " ", "a\x00b", "é" * 513):
            with pytest.raises(ValueError, match="workflow session owner"):
                retention.inventory(
                    json.dumps(dict(version=1, copies=[dict(copy, owner=owner)]))
                )
        copy["owner"] = "sessions/17"
    raw = json.dumps(dict(version=1, copies=[copy]))
    assert retention.inventory(raw) == [copy]
    for field in ("namespace", "envelope_sha256"):
        with pytest.raises(ValueError):
            retention.inventory(
                json.dumps(dict(version=1, copies=[{**copy, field: "00" * 32}]))
            )
    args = SimpleNamespace(
        inventory=tmp_path / "inventory",
        timeout=1,
        antfly="antfly",
        max_input_bytes=35,
        retiring_keys={"old"},
        retiring_archive_ciphers=["aes256-gcm"],
        keyring_profiles={},
        artifact_keyring=None,
        spool_keyring=None,
    )
    assert retention.verify(copy, args, {})["status"] == "unverified"
    command, option = retention.ARTIFACT_ROOTS[fmt]
    setattr(args, option, ring)
    report = dict(
        copy,
        wrapping_key_id="old",
        data_key_id="artifact-data:v1:" + "a1" * 32,
        envelope_cipher="aes256-gcm",
        object_cipher_counts={"aes256-gcm": 1},
        verified_object_count=1,
        file_count=4,
        logical_bytes=3,
        physical_bytes=28,
    )

    if fmt == "workflow_artifacts":
        del report["owner"]
        report["key_dependency"] = dict(
            version=1,
            role="root_envelope",
            scope="antfly/artifact-store/root/v1",
            member="255e0e2fab43d56f75a6521116f63461d01512f3266a3bf82396c42780454fa9",
            revision=1,
            key_reference="old",
            key_version=None,
            cipher="aes256-gcm",
            recovery="cold_reopen_and_read",
        )

    def native(argv, timeout):
        assert argv == [
            "antfly",
            "storage",
            command,
            root,
            copy.get("owner", copy["namespace"]),
            ring,
            "--max-input-bytes",
            "35",
        ]
        return report

    monkeypatch.setattr(artifact_roots, "native_report", native)
    sources = {}
    row = {
        **copy,
        "expected_sha256": copy["sha256"],
        **retention.verify(copy, args, sources),
    }
    assert row["status"] == "requires_key"
    assert row["matched_archive_ciphers"] == ["aes256-gcm"]
    assert retention.current_generations(sources["daily"])
    assert (
        len(sources["daily"]) == 2
    )  # One keyring and one root, independent of file count.
    assert isinstance(sources["daily"][-1][1], retention.RootGeneration)
    fleet.match_local_artifact(copy, row)
    with pytest.raises(ValueError):
        fleet.match_local_artifact(copy, dict(row, namespace="ff" * 32))
    if fmt == "workflow_artifacts":
        assert row["owner"] == copy["owner"]
        with pytest.raises(ValueError):
            fleet.match_local_artifact(dict(copy, owner="sessions/99"), row)
        with pytest.raises(ValueError):
            fleet.match_local_artifact(copy, dict(row, owner="sessions/99"))
        with monkeypatch.context() as patch:
            patch.delitem(report, "key_dependency")
            assert retention.verify(copy, args, {})["status"] == "unverified"
        with monkeypatch.context() as patch:
            patch.setitem(report["key_dependency"], "member", "01" * 32)
            assert retention.verify(copy, args, {})["status"] == "unverified"
    bindings = dict(
        fleet.retained_bindings(
            {"audit": fleet.LOCAL, "inventory": "plan"},
            {"copies": [row]},
            SimpleNamespace(envelope_bindings=[]),
        )
    )
    assert bindings[copy["envelope_sha256"]] == (
        fmt,
        copy["namespace"],
        report["data_key_id"],
        "old",
        "aes256-gcm",
    )
    assert bindings[copy["sha256"]][1]["verified_object_count"] == 1
    # Rewrapping changes both inventory digests. Independent scopes must
    # still agree on the data key behind the same authenticated namespace.
    rewrapped = dict(
        row,
        wrapping_key_id="new",
        envelope_sha256="ae" * 32,
        expected_sha256="bb" * 32,
    )
    if fmt == "workflow_artifacts":
        rewrapped["key_dependency"] = dict(row["key_dependency"], key_reference="new")
    reports = {
        name: (
            {"audit": fleet.LOCAL, "inventory": name},
            {"copies": [item]},
            fleet.FleetEvidence({"unrelated"}),
        )
        for name, item in (("before", row), ("after", rewrapped))
    }
    results = {name: {"status": fleet.CLEAR} for name in reports}
    assert (
        fleet.fleet_status({"unrelated"}, reports, results)["unverified_scopes"] == []
    )
    # A standalone spool may advance its inventory under the same key.
    # A workflow tree carrying a spool is still one workflow envelope.
    # Separate pgwire and workflow envelopes cannot share a data key.
    with monkeypatch.context() as patch:
        patch.setitem(rewrapped, "namespace", "da" * 32)
        if fmt != "pgwire_spool":
            patch.setitem(rewrapped, "format", "pgwire_spool")
            patch.delitem(rewrapped, "owner", raising=False)
            patch.delitem(rewrapped, "key_dependency", raising=False)
        retained_model.retained_dependencies(rewrapped, True)
        scopes = {name: {"status": fleet.CLEAR} for name in reports}
        verdict = fleet.fleet_status({"unrelated"}, reports, scopes)
        if fmt == "pgwire_spool":
            assert verdict["unverified_scopes"] == []
        else:
            assert set(verdict["unverified_scopes"]) == set(reports)
            assert verdict["keys"][0]["status"] == fleet.UNVERIFIED
    rewrapped["data_key_id"] = "artifact-data:v1:" + "de" * 32
    verdict = fleet.fleet_status({"unrelated"}, reports, results)
    assert set(verdict["unverified_scopes"]) == set(reports)
    assert verdict["keys"][0]["status"] == fleet.UNVERIFIED
    deps = retained_model.retained_dependencies(row, True)
    assert {dep.role: dep.ciphers for dep in deps.components} == {
        "root_envelope": {"aes256-gcm"},
        "root_data": {"aes256-gcm"},
    }
    args.retiring_keys = {report["data_key_id"]}
    assert retention.verify(copy, args, {})["status"] == "requires_key"
    args.retiring_keys = {"other"}
    assert retention.verify(copy, args, {})["status"] == "uses_retiring_archive_cipher"
    args.retiring_archive_ciphers = []
    assert retention.verify(copy, args, {})["status"] == "verified_other_key"
    for field, value in (
        ("verified_object_count", True),
        ("object_cipher_counts", {"aes256-gcm": 1, "unknown": 0}),
        ("data_key_id", None),
        ("data_key_id", "artifact-data:v1:" + "00" * 32),
        ("data_key_id", "artifact-data:v1:" + "AA" * 32),
        ("data_key_id", "artifact-data:v1:1234"),
        ("file_count", 5),
        ("physical_bytes", 29),
        ("sha256", "ff" * 32),
        ("namespace", "ff" * 32),
        ("envelope_sha256", "ff" * 32),
        ("format", "other"),
        ("envelope_cipher", "unknown"),
    ):
        with monkeypatch.context() as patch:
            patch.setitem(report, field, value)
            assert retention.verify(copy, args, {})["status"] == "unverified"
    (root / "late").write_bytes(b"late")
    assert not retention.current_generations(sources["daily"])
    (root / "late").unlink()

    def mutate(argv, timeout):
        (root / "payload").write_bytes(b"changed")
        return report

    monkeypatch.setattr(artifact_roots, "native_report", mutate)
    assert retention.verify(copy, args, {})["reason"] == "source_changed"
    (root / "link").symlink_to(ring)
    assert retention.verify(copy, args, {})["status"] == "unverified"


def test_root_generation_nested_members_and_limits(tmp_path):
    root = tmp_path / "store"
    nested = root / "objects" / "private"
    nested.mkdir(parents=True)
    (root / "empty").mkdir()
    (root / "lock").touch()
    payload = nested / "payload"
    payload.write_bytes(b"old")
    pin = generations.root_generation(root, 3, 2)
    assert (pin.files, pin.size) == (2, 3)
    assert pin.matches(root)
    with pytest.raises(ValueError, match="scan limits"):
        generations.root_generation(root, 2, 2)
    with pytest.raises(ValueError, match="scan limits"):
        generations.root_generation(root, 3, 1)
    # Preserve the length and mtime. A replacement still changes the generation.
    replacement = tmp_path / "replacement"
    replacement.write_bytes(b"new")
    stamp = payload.stat().st_mtime_ns
    os.utime(replacement, ns=(stamp, stamp))
    replacement.replace(payload)
    assert not pin.matches(root)
    pin = generations.root_generation(root, 3)
    (root / "empty").rmdir()
    assert not pin.matches(root)
    pin = generations.root_generation(root, 3)
    (nested / "alias").symlink_to(payload)
    assert not retention.current_generations([(root, pin)])
    with pytest.raises(ValueError, match="unexpected artifact"):
        generations.root_generation(root, 3)
    alias = tmp_path / "alias"
    alias.symlink_to(root, target_is_directory=True)
    assert not pin.matches(alias)


def test_root_generation_detects_mutation_during_enumeration(tmp_path, monkeypatch):
    root = tmp_path / "store"
    root.mkdir()
    (root / "file").touch()
    scan = os.scandir

    def change_directory(path):
        (root / "late").touch()
        os.utime(root, ns=(0, 0))
        return scan(path)

    monkeypatch.setattr(retention.os, "scandir", change_directory)
    with pytest.raises(ValueError, match="directory changed"):
        generations.root_generation(root, 100)


def test_lake_cache_retirement_pins_and_profile(tmp_path, monkeypatch):
    root = tmp_path / "cache"
    marker = root / "encrypted-v1" / "lake-range.key"
    marker.parent.mkdir(parents=True)
    marker.write_bytes(b"marker")
    ring = tmp_path / "ring"
    ring.write_bytes(b"ring")
    profiles = tmp_path / "profiles"
    profiles.write_bytes(b"profiles")
    copy = {
        "format": "lake_cache_key",
        "ref": "reader",
        "path": "cache",
        "sha256": hashlib.sha256(marker.read_bytes()).hexdigest(),
        "owner": "ab" * 32,
        "recovery_profile": "reader",
    }
    assert retention.inventory(json.dumps({"version": 1, "copies": [copy]})) == [copy]
    for owner in (None, "0" * 64, "AB" * 32, "ab"):
        with pytest.raises(ValueError, match="cache owner"):
            retention.inventory(
                json.dumps({"version": 1, "copies": [dict(copy, owner=owner)]})
            )
    args = SimpleNamespace(
        inventory=tmp_path / "inventory",
        timeout=1,
        antfly="antfly",
        retiring_keys={"old"},
        max_input_bytes=6,
        keyring_profiles={"reader": {"keyring": ring}},
        keyring_profiles_generation=retention.recovery_generation(profiles),
    )
    proof = {
        "scope": "antfly/lake-range-cache/v1",
        "revision": 1,
        "owner": copy["owner"],
        "sha256": copy["sha256"],
        "wrapping_key_id": "new",
        "cipher": "aes256-gcm",
        "recovery": "disposable",
    }

    def verify(command, timeout):
        assert command == ["antfly", "storage", "verify-lake-cache-key", root, ring]
        return proof

    monkeypatch.setattr(retention, "native_report", verify)
    sources = {}
    result = retention.verify(copy, args, sources)
    assert result["status"] == "verified_other_key"
    assert {path for path, _ in sources["reader"]} == {profiles, ring, marker}
    for field, bad in (
        ("owner", "cd" * 32),
        ("sha256", "ee" * 32),
        ("revision", True),
        ("scope", "antfly/lake-range-cache/v2"),
        ("cipher", "unknown"),
        ("wrapping_key_id", ""),
        ("recovery", "required"),
    ):
        with monkeypatch.context() as patch:
            patch.setitem(proof, field, bad)
            observed = {}
            assert retention.verify(copy, args, observed)["status"] == "unverified"
            assert not observed

    args.retiring_archive_ciphers = {"aes256-gcm"}
    result = retention.verify(copy, args, {})
    assert result["status"] == "uses_retiring_archive_cipher"
    assert result["matched_archive_ciphers"] == sorted(args.retiring_archive_ciphers)
    args.max_input_bytes = 5
    assert retention.verify(copy, args, {})["reason"] == "input_limit_exceeded"
    args.max_input_bytes = 6

    def replace_marker(command, timeout):
        marker.write_bytes(b"replacement")
        return proof

    monkeypatch.setattr(retention, "native_report", replace_marker)
    assert retention.verify(copy, args, {})["reason"] == "source_changed"
    assert not retention.current_generations(sources["reader"])


def interrupt_staging_after_rename(patch, dest):
    from recovery import staging as workspace

    sync = workspace.sync_directory

    def stop_after_rename(path):
        if (dest / "refs").exists():
            raise OSError("sync interrupted")
        sync(path)

    patch.setattr(workspace, "sync_directory", stop_after_rename)


@pytest.mark.parametrize(
    "case",
    [
        "bounded_copy",
        "pending_truncate",
        "pending_replace",
        "pending_cancelled",
        "pending_first_cancelled",
        "cancel_pending",
        "cancel_planned",
        "cancel_published",
        "cancel_marker_changed",
        "cancel_terminal_changed",
        "admission_rows",
        "admission_bytes",
        "admission_signal",
        "admission_deadline",
        "admission_before_rename",
        "admission_after_rename",
        "interrupted_transfer",
        "interrupted_sync",
        "interrupted_corrupt",
        "timeout_manifest",
        "timeout_blob",
        "timeout_cancel",
        "timeout_corrupt",
        "timeout_after_scan",
        "timeout_offline",
        "timeout_offline_approved",
        "timeout_offline_replaced",
        "timeout_offline_corrupt",
        "timeout_offline_partial",
        "timeout_offline_missing",
        "invalid_timeout",
        "invalid_budget",
        "resume_partial",
        "resume_corrupt",
        "resume_extra",
        "resume_link",
        "resume_alias",
        "resume_wrong_plan",
        "resume_busy",
        "resume_published",
        "resume_published_approved",
        "recheck_complete",
        "recheck_final_sync",
        "recheck_detached",
        "recheck_detached_revision",
        "recheck_detached_receipt",
        "recheck_detached_signature",
        "recheck_detached_corrupt",
        "recheck_detached_keyring",
        "recheck_detached_extra",
        "recheck_detached_reference",
        "recheck_corrupt",
        "recheck_missing_blob",
        "recheck_missing_refs",
        "recheck_mismatch",
        "recheck_extra",
        "recheck_marker",
        "recheck_link",
        "recheck_budget",
        "recheck_keyring_change",
        "recheck_signature",
        *(
            f"sync_{phase}_{member}"
            for phase in ("renamed", "released")
            for member in ("keyring", "blob", "reference", "refs", "root")
        ),
        "published",
        "retained_ref",
        "stale_inventory",
        "missing_seal",
        "wrong_seal",
        "changed_ref",
        "existing",
        "bad_signature",
        "stale_signature_plan",
        "stale_signature_copy",
        "generation_mismatch",
        "changed_blob",
        "cli_rotated",
        "library_rotated",
        "keyring_rotated_during_copy",
        "source_rotated",
        "wrong_digest",
        "staged_seal_changed",
        "input_limit",
        "profile",
    ],
)
def test_stage_signed_generation(native_inventory, tmp_path, monkeypatch, capsys, case):
    import stage_native_recovery as staging

    inventory, reports, _, _ = native_inventory
    doc = json.loads(inventory.read_bytes())
    copy = doc["copies"][0]
    digest = copy["sha256"]
    copy["manifest_trust"] = _native_policy(tmp_path / "active-policy", 42)
    inventory.write_text(json.dumps(doc))
    root = tmp_path / "repo"
    dest = tmp_path / "staged"
    (root / "seals").mkdir()
    (root / "refs").mkdir()
    seal = root / "seals" / digest
    seal.write_bytes(
        staging.canonical(
            dict(
                schema_version=1,
                manifest_sha256=digest,
                blob_count=len(reports),
                representation="portable",
            )
        )
    )
    ref = root / "refs/daily"
    original = staging.canonical(
        dict(
            schema_version=1,
            backup_id="daily",
            manifest_sha256=digest,
            generation=2,
            updated_at_unix_ns=123,
        )
    )
    ref.write_bytes(original)
    (root / "refs/unrelated").write_text("unrelated")
    extra = []
    if case == "profile":
        profile = tmp_path / "profiles.json"
        profile.write_text(
            json.dumps(
                {
                    "archived": dict(
                        policy=copy.pop("policy"),
                        catalog_keyring="catalog",
                        shard_keyring="shards",
                    )
                }
            )
        )
        copy["recovery_profile"] = "archived"
        inventory.write_text(json.dumps(doc))
        extra = ["--native-recovery-profiles", str(profile)]
    if case == "input_limit":
        extra = ["--max-input-bytes", "1"]
    if case == "missing_seal":
        seal.unlink()
    if case == "wrong_seal":
        seal.write_bytes(
            seal.read_bytes().replace(b'"blob_count":2', b'"blob_count":1')
        )
    if case in ("changed_ref", "retained_ref"):
        ref.write_bytes(original.replace(digest.encode(), b"0" * 64))
        if case == "retained_ref":
            retained = tmp_path / "retained"
            retained.write_bytes(original)
            extra = ["--reference-file", str(retained)]
    if case == "existing":
        dest.mkdir()
        (dest / "preserve").write_text("keep")
    if case == "changed_blob":
        path = next(iter(reports))
        path.write_bytes(b"x" * path.stat().st_size)

    if case == "keyring_rotated_during_copy":
        copy_generation = staging.copy_generation

        def change_keys(*args):
            result = copy_generation(*args)
            (tmp_path / "shards").write_text("{}")
            return result

        monkeypatch.setattr(staging, "copy_generation", change_keys)

    rechecking = False
    checked = []

    def verify(command, timeout):
        assert case != "keyring_rotated_during_copy"
        if rechecking:
            checked.append(command[3])
            if case in ("recheck_keyring_change", "recheck_detached_keyring"):
                (tmp_path / "shards").write_bytes(b"replaced")
            if case == "recheck_signature":
                raise subprocess.CalledProcessError(1, command)
        assert command[0] == (tmp_path / "cli").resolve()
        if command[3] == "verify-manifest":
            if case == "cli_rotated":
                (tmp_path / "cli").write_bytes(b"replacement")
            if case == "library_rotated":
                (tmp_path / "crypto").write_bytes(b"replacement")
        assert timeout > 0
        if not rechecking:
            assert not (dest / "refs/daily").exists()
        if command[3] == "verify-manifest":
            assert (
                command[command.index("--manifest") + 1] == dest / "manifests" / digest
            )
            assert (
                command[command.index("--signature-set") + 1].read_bytes() == b"signed"
            )
            if case == "bad_signature":
                raise subprocess.CalledProcessError(1, command)
            return dict(
                manifest_sha256=digest,
                backup_id="daily",
                policy_generation=43 if case == "generation_mismatch" else 42,
                manifest_trust=_cli_trust(command),
            )
        blob = command[command.index("--input") + 1]
        assert blob.parent == dest / "blobs/sha256"
        if case == "staged_seal_changed":
            (dest / "seals" / digest).write_bytes(b"{}")
        if case == "source_rotated":
            ref.write_bytes(original)
        return {
            **reports[root / "blobs/sha256" / blob.name],
            "sha256": hashlib.sha256(blob.read_bytes()).hexdigest(),
        }

    monkeypatch.setattr(repository, "native_report", verify)
    pin = hashlib.sha256(inventory.read_bytes()).hexdigest()
    if case == "wrong_digest":
        (root / "manifests" / digest).write_bytes(b"{}")
    if case == "stale_inventory":
        inventory.write_bytes(inventory.read_bytes() + b" ")
    arguments = [
        str(inventory),
        "--inventory-sha256",
        pin,
        "--ref",
        "daily:1",
        "--destination",
        str(dest),
        "--antfly",
        str(tmp_path / "cli"),
        "--manifest-openssl-library",
        str(tmp_path / "crypto"),
        "--native-catalog-keyring",
        str(tmp_path / "catalog"),
        "--archive-keyring",
        str(tmp_path / "shards"),
        *extra,
    ]
    if case.startswith("admission_"):
        import signal

        size = sum(path.stat().st_size for path in reports)
        if case == "admission_bytes":
            for flags in ([], ["--dry-run"]):
                assert (
                    staging.main([*arguments, "--max-bytes", str(size - 1), *flags])
                    == 2
                )
                assert not capsys.readouterr().out
                assert not dest.exists()
            assert staging.main([*arguments, "--max-bytes", str(size)]) == 0
            assert json.loads(capsys.readouterr().out)["status"] == "staged"
            return

        if case in ("admission_before_rename", "admission_after_rename"):
            # The final independent inventory check can block across the
            # deadline. Keep the marker until a fresh invocation verifies
            # either side of the atomic refs rename.
            renamed = case == "admission_after_rename"
            publish = staging.NativeStage.publish
            now = 100.0

            def late_validation(workspace, validate):
                def delayed():
                    nonlocal now
                    result = validate()
                    if (dest / "refs").exists() == renamed:
                        now += 31
                    return result

                return publish(workspace, delayed)

            with monkeypatch.context() as fault:
                fault.setattr(staging.time, "monotonic", lambda: now)
                fault.setattr(staging.NativeStage, "publish", late_validation)
                assert staging.main([*arguments, "--timeout-seconds", "30"]) == 2
                assert not capsys.readouterr().out
            assert (dest / "refs").exists() == renamed
            assert list(dest.glob(".antfly-stage-*"))
            rechecking = True
            assert staging.main([*arguments, "--resume"]) == 0
            assert "verify-manifest" in checked and "verify" in checked
            assert json.loads(capsys.readouterr().out)["status"] == "staged"
            assert (dest / "refs/daily").read_bytes() == original
            return

        turn = [*arguments, "--max-rows", "1", "--timeout-seconds", "30"]
        if case == "admission_rows":
            assert staging.main(turn) == 3
            assert json.loads(capsys.readouterr().out)["status"] == "pending"
        else:
            # A deferred signal or expiry after a synced blob preserves
            # the exact first generation, never an unverified reference.
            saved = signal.getsignal(signal.SIGTERM)
            write = staging.NativeStage.blob
            now = 100.0

            def interrupt(*args, **kwargs):
                nonlocal now
                result = write(*args, **kwargs)
                if case == "admission_signal":
                    assert signal.getsignal(signal.SIGTERM) != saved
                    signal.raise_signal(signal.SIGTERM)
                else:
                    now += 31
                return result

            with monkeypatch.context() as fault:
                fault.setattr(staging.time, "monotonic", lambda: now)
                fault.setattr(staging.NativeStage, "blob", interrupt)
                assert staging.main(turn) == 2
                assert not capsys.readouterr().out
            assert signal.getsignal(signal.SIGTERM) == saved

        assert not (dest / "refs").exists()
        (blob,) = (dest / "blobs/sha256").iterdir()
        inode = blob.stat().st_ino
        assert staging.main([*turn, "--resume"]) == 0
        assert json.loads(capsys.readouterr().out)["status"] == "staged"
        assert blob.stat().st_ino == inode
        assert (dest / "refs/daily").read_bytes() == original
        return
    if case.startswith("stale_signature_"):
        (inventory.parent / copy["signature_set"]).write_bytes(b"stale!")
        mode = (
            ["--dry-run"]
            if case == "stale_signature_plan"
            else ["--max-copy-bytes", "1"]
        )
        assert staging.main([*arguments, *mode]) == 2
        assert not capsys.readouterr().out
        assert not dest.exists()
        return
    if case.startswith("cancel_"):
        cancel = arguments[: arguments.index("--antfly")] + ["--cancel"]
        if case == "cancel_published":
            assert staging.main(arguments) == 0
            receipt = capsys.readouterr().out
            assert staging.main(cancel) == 2
            assert not capsys.readouterr().out
            rechecking = True
            assert staging.main([*arguments, "--verify-published"]) == 0
            assert capsys.readouterr().out == receipt
            return
        if case == "cancel_planned":
            assert staging.main([*arguments, "--dry-run"]) == 0
            plan = capsys.readouterr().out
            approved = [
                "--expect-plan-sha256",
                hashlib.sha256(plan.encode()).hexdigest(),
            ]
            arguments.extend(approved)
        assert staging.main([*arguments, "--max-copy-bytes", "4"]) == 3
        assert json.loads(capsys.readouterr().out)["status"] == "pending"
        partial = {p.name: p.read_bytes() for p in (dest / "blobs/sha256").iterdir()}
        assert sum(map(len, partial.values())) == 4
        for option, value in (
            ("--max-copy-bytes", "1"),
            ("--published-receipt-sha256", "a" * 64),
            ("--reference-file", str(tmp_path / "other")),
        ):
            assert staging.main([*cancel, option, value]) == 2
            assert not capsys.readouterr().out
        # No source reads or key material are needed to stop publication.
        root.rename(tmp_path / "offline")
        if case == "cancel_planned":
            assert staging.main(cancel) == 2
            assert not capsys.readouterr().out
            cancel.extend(approved)
        if case in ("cancel_marker_changed", "cancel_terminal_changed"):
            (marker,) = dest.glob(".antfly-stage-v1-*")
            terminal = marker / "cancelled"
            extra = (marker if case == "cancel_marker_changed" else terminal) / "extra"
            fsync = os.fsync

            def change_marker(fd):
                fsync(fd)
                if os.path.samestat(os.fstat(fd), marker.stat()):
                    extra.write_bytes(b"preserve")

            with monkeypatch.context() as patch:
                patch.setattr(os, "fsync", change_marker)
                assert staging.main(cancel) == 2
                assert not capsys.readouterr().out
            assert terminal.is_dir() and not (dest / "refs").exists()
            assert staging.main(cancel) == 2
            assert not capsys.readouterr().out
            assert extra.read_bytes() == b"preserve"
            extra.unlink()
        assert staging.main(cancel) == 0
        receipt = capsys.readouterr().out
        report = json.loads(receipt)
        assert report["status"] == "cancelled" and report["retained_workspace"] is True
        assert report["inventory_sha256"] == pin and report["refs"] == ["daily:1"]
        assert (
            dest / (".antfly-stage-v1-" + report["plan_sha256"]) / "cancelled"
        ).is_dir()
        assert staging.main(cancel) == 0
        assert capsys.readouterr().out == receipt
        (tmp_path / "offline").rename(root)
        for mode in ([], ["--resume"], ["--verify-published"]):
            assert staging.main([*arguments, *mode]) == 2
            assert not capsys.readouterr().out
        assert not (dest / "refs").exists()
        assert partial == {
            p.name: p.read_bytes() for p in (dest / "blobs/sha256").iterdir()
        }
        assert not checked
        return
    if case.startswith("sync_"):
        from recovery import staging as workspace

        _, phase, member = case.split("_")
        sync = workspace.sync_directory
        changed = []

        def change_during_sync(path):
            sync(path)
            if path != dest or not (dest / "refs").exists():
                return
            marker = list(dest.glob(".antfly-stage-*"))
            if bool(marker) != (phase == "renamed"):
                return
            target = {
                "keyring": tmp_path / "shards",
                "blob": next((dest / "blobs/sha256").iterdir()),
                "reference": dest / "refs/daily",
                "refs": dest / "refs/late",
                "root": dest / "late",
            }[member]
            previous = target.read_bytes() if target.exists() else None
            changed.append((target, previous))
            target.write_bytes(b"x" * len(previous) if previous else b"late")

        with monkeypatch.context() as patch:
            patch.setattr(workspace, "sync_directory", change_during_sync)
            assert staging.main(arguments) == 2
            assert not capsys.readouterr().out
        assert len(changed) == 1
        assert (dest / "refs").is_dir()
        assert bool(list(dest.glob(".antfly-stage-*"))) == (phase == "renamed")
        # A lost reply after either sync can be resolved by reauthenticating
        # the exact original selection. No archive bytes need recopying.
        target, previous = changed[0]
        if previous is None:
            target.unlink()
        else:
            target.write_bytes(previous)
        rechecking = True
        mode = "--resume" if phase == "renamed" else "--verify-published"
        assert staging.main([*arguments, mode]) == 0
        assert json.loads(capsys.readouterr().out)["verified_object_count"] == 2
        assert checked == ["verify-manifest", "verify", "verify"]
        assert not list(dest.glob(".antfly-stage-*"))
        return
    if case == "recheck_final_sync":
        import errno

        sync = os.fsync
        failures = []

        def interrupted(fd):
            if (
                (dest / "refs").is_dir()
                and not list(dest.glob(".antfly-stage-*"))
                and os.path.samestat(os.fstat(fd), dest.stat())
            ):
                failures.append(True)
                raise OSError(errno.EIO, "final directory sync failed")
            sync(fd)

        with monkeypatch.context() as patch:
            patch.setattr(os, "fsync", interrupted)
            assert staging.main(arguments) == 2
            assert not capsys.readouterr().out
            assert (dest / "refs/daily").read_bytes() == original
            assert not list(dest.glob(".antfly-stage-*"))
            assert len(failures) == 1
            (root / "blobs").rename(tmp_path / "offline")
            rechecking = True
            retry = [*arguments, "--verify-published"]
            assert staging.main(retry) == 2
            assert not capsys.readouterr().out
            assert len(failures) == 2

        checked.clear()
        assert staging.main(retry) == 0
        assert json.loads(capsys.readouterr().out)["verified_object_count"] == 2
        assert checked == ["verify-manifest", "verify", "verify"]
        return
    if case.startswith("recheck_"):
        assert staging.main(arguments) == 0
        receipt = capsys.readouterr().out
        rechecking = True
        # The original archive bytes can now be offline. The approved
        # metadata and verifier inputs remain mounted.
        (root / "blobs").rename(tmp_path / "offline")
        blob = next((dest / "blobs/sha256").iterdir())
        if case.startswith("recheck_detached"):
            receipt_pin = hashlib.sha256(receipt.encode()).hexdigest()
            assert (
                staging.main([*arguments, "--published-receipt-sha256", receipt_pin])
                == 2
            )
            assert not capsys.readouterr().out
            (inventory.parent / copy["signature_set"]).unlink()
            root.rename(tmp_path / "detached")
            if case == "recheck_detached_receipt":
                receipt_pin = "ab" * 32
            if case == "recheck_detached_signature":
                (dest / "attestations/v1/2a" / digest).write_bytes(b"stale!")
            if case == "recheck_detached_revision":
                (dest / "refs/daily").write_bytes(
                    original.replace(b'"generation":2', b'"generation":3')
                )
            if case == "recheck_detached_extra":
                (dest / "refs/other").write_bytes(original)
            if case == "recheck_detached_reference":
                arguments.extend(["--reference-file", str(dest / "refs/daily")])
            arguments.extend(["--published-receipt-sha256", receipt_pin])
        if case in ("recheck_corrupt", "recheck_detached_corrupt"):
            blob.write_bytes(b"x" * blob.stat().st_size)
        elif case == "recheck_missing_blob":
            blob.unlink()
        elif case == "recheck_missing_refs":
            (dest / "refs").rename(dest / "refs.pending")
        elif case == "recheck_mismatch":
            ref.write_bytes(original.replace(b'"generation":2', b'"generation":3'))
        elif case == "recheck_extra":
            (dest / "refs/extra").write_bytes(original)
        elif case == "recheck_marker":
            (dest / (".antfly-stage-v1-" + "a" * 64)).mkdir(mode=0o700)
        elif case == "recheck_link":
            os.link(blob, tmp_path / "alias")
        elif case == "recheck_budget":
            arguments.extend(["--max-copy-bytes", "1"])

        def snapshot():
            return {
                path: (path.stat().st_ino, path.stat().st_ctime_ns)
                for path in (dest, *dest.rglob("*"))
            }

        before = snapshot()
        status = staging.main([*arguments, "--verify-published"])
        console = capsys.readouterr()
        assert snapshot() == before
        if case in ("recheck_complete", "recheck_detached"):
            assert status == 0 and console.out == receipt
            assert checked == ["verify-manifest", "verify", "verify"]
        else:
            assert status == 2 and not console.out
            if case == "recheck_detached_signature":
                assert not checked
        return
    if case == "invalid_timeout":

        def no_copy(*args, **kwargs):
            pytest.fail("staged bytes with an invalid authentication budget")

        monkeypatch.setattr(staging.NativeStage, "metadata", no_copy)
        arguments.extend(["--timeout", "0"])
    if case.startswith("timeout_"):
        from recovery import staging as workspace

        offline = case.startswith("timeout_offline")
        if offline and case != "timeout_offline":
            assert staging.main([*arguments, "--dry-run"]) == 0
            approval = hashlib.sha256(capsys.readouterr().out.encode()).hexdigest()
            arguments.extend(["--expect-plan-sha256", approval])
        scanned = []
        clock = SimpleNamespace(now=0)

        def interrupt(command, timeout):
            scanned.append(command[3])
            if case == "timeout_manifest" or len(scanned) == 3:
                if case == "timeout_after_scan":
                    clock.now += 900
                else:
                    raise subprocess.TimeoutExpired(command, timeout)
            return verify(command, timeout)

        with monkeypatch.context() as patch:
            patch.setattr(repository, "native_report", interrupt)
            patch.setattr(
                repository, "time", SimpleNamespace(monotonic=lambda: clock.now)
            )
            assert staging.main(arguments) == 2
            assert not capsys.readouterr().out
        assert scanned == (
            ["verify-manifest"]
            if case == "timeout_manifest"
            else ["verify-manifest", "verify", "verify"]
        )
        assert not (dest / "refs").exists()
        assert (dest / "refs.pending/daily").read_bytes() == original
        paths = [dest / "blobs/sha256" / donor.name for donor in reports]
        inodes = [path.stat().st_ino for path in paths]
        assert [path.read_bytes() for path in paths] == [
            donor.read_bytes() for donor in reports
        ]

        def no_read(*args):
            pytest.fail("retry re-read a complete donor blob")

        monkeypatch.setattr(workspace, "open_pinned", no_read)
        if case == "timeout_cancel":
            cancel = arguments[: arguments.index("--antfly")] + ["--cancel"]
            assert staging.main(cancel) == 0
            cancelled = capsys.readouterr().out
            assert json.loads(cancelled)["status"] == "cancelled"
            assert staging.main(cancel) == 0 and capsys.readouterr().out == cancelled
        if offline:
            (root / "blobs").rename(tmp_path / "offline")
        if case == "timeout_offline_approved":
            assert (
                staging.main([*arguments, "--resume", "--max-expanded-bytes", "1024"])
                == 2
            )
            assert not capsys.readouterr().out and not (dest / "refs").exists()
        if case == "timeout_offline_replaced":
            preview = staging.preview

            def replace_after_plan(*args, **kwargs):
                proposed = preview(*args, **kwargs)
                other = tmp_path / "replacement"
                other.write_bytes(paths[-1].read_bytes())
                other.replace(paths[-1])
                return proposed

            monkeypatch.setattr(staging, "preview", replace_after_plan)
        if case in ("timeout_corrupt", "timeout_offline_corrupt"):
            paths[-1].write_bytes(b"x" * paths[-1].stat().st_size)
        if case == "timeout_offline_partial":
            paths[-1].write_bytes(paths[-1].read_bytes()[:-1])
        if case == "timeout_offline_missing":
            paths[-1].unlink()
        scanned.clear()

        def record(command, timeout):
            scanned.append(command[3])
            return verify(command, timeout)

        monkeypatch.setattr(repository, "native_report", record)
        status = staging.main([*arguments, "--resume", "--max-copy-bytes", "1"])
        if case in (
            "timeout_offline_partial",
            "timeout_offline_missing",
            "timeout_offline_replaced",
        ):
            assert status == 2 and not capsys.readouterr().out and not scanned
            assert not (dest / "refs").exists()
            return
        assert inodes == [path.stat().st_ino for path in paths]
        assert scanned == (
            [] if case == "timeout_cancel" else ["verify-manifest", "verify", "verify"]
        )
        if case in ("timeout_cancel", "timeout_corrupt", "timeout_offline_corrupt"):
            assert status == 2 and not capsys.readouterr().out
            assert not (dest / "refs").exists()
        else:
            assert status == 0
            assert json.loads(capsys.readouterr().out)["verified_object_count"] == 2
            assert (dest / "refs/daily").read_bytes() == original
        return
    if case == "invalid_budget":
        arguments.extend(["--max-copy-bytes", "0"])
    if case.startswith("pending_"):
        first = case == "pending_first_cancelled"
        if not first:
            assert staging.main([*arguments, "--max-copy-bytes", "2"]) == 3
            assert json.loads(capsys.readouterr().out)["copied_blob_bytes"] == 2
        catalog, shard = reports
        completed = dest / "blobs/sha256" / catalog.name
        partial = dest / "blobs/sha256" / shard.name
        validate = staging.current_generations
        changed = []

        def replace_during_validation(observed):
            valid = validate(observed)
            if partial.is_file() and not changed:
                assert partial.read_bytes() == shard.read_bytes()[:3]
                if case == "pending_truncate":
                    partial.write_bytes(partial.read_bytes()[:1])
                elif case == "pending_replace":
                    # The same budget finished the catalog and started the
                    # shard. Both must still name the synced files.
                    replacement = tmp_path / "replacement"
                    replacement.write_bytes(completed.read_bytes())
                    replacement.chmod(0o600)
                    replacement.replace(completed)
                else:
                    marker = next(dest.glob(".antfly-stage-v1-*"))
                    (marker / "cancelled").mkdir(mode=0o700)
                changed.append(case)
            return valid

        retry = [*arguments, "--resume"]
        command = arguments if first else retry
        budget = str(catalog.stat().st_size + (3 if first else 1))
        with monkeypatch.context() as patch:
            patch.setattr(staging, "current_generations", replace_during_validation)
            assert staging.main([*command, "--max-copy-bytes", budget]) == 2
        assert changed == [case] and not capsys.readouterr().out
        assert not (dest / "refs").exists()
        assert (dest / "refs.pending/daily").read_bytes() == original
        if case.endswith("_cancelled"):
            assert partial.read_bytes() == shard.read_bytes()[:3]
            assert staging.main(retry) == 2 and not capsys.readouterr().out
        else:
            # Resume uses actual lengths and authenticates the full selection.
            assert staging.main(retry) == 0
            assert json.loads(capsys.readouterr().out)["verified_object_count"] == 2
            assert partial.read_bytes() == shard.read_bytes()
        return
    if case == "bounded_copy":
        total = sum(path.stat().st_size for path in reports)
        arguments.extend(["--max-copy-bytes", "4"])
        for copied in range(4, total, 4):
            assert staging.main(arguments) == 3
            progress = json.loads(capsys.readouterr().out)
            assert progress == dict(
                version=1,
                status="pending",
                ref="daily:1",
                inventory_sha256=pin,
                copied_blob_bytes=4,
            )
            assert not (dest / "refs").exists()
            assert (
                sum(p.stat().st_size for p in (dest / "blobs/sha256").iterdir())
                == copied
            )
            if copied == 4:
                arguments.append("--resume")
        case = "published"
    if case.startswith("interrupted_"):
        import errno
        from contextlib import contextmanager
        from recovery import staging as workspace

        # Fail with the catalog already copied and a partial shard on disk.
        # The first invocation did not opt into cooperative copy budgeting.
        catalog, shard = reports
        completed = dest / "blobs/sha256" / catalog.name
        partial = dest / "blobs/sha256" / shard.name
        open_source = workspace.open_pinned
        sync = os.fsync
        reads = []

        @contextmanager
        def observe(pins):
            with open_source(pins) as (reader, size):
                source = pins[-1][0]
                reads.append(source)
                if source == shard and len(reads) == 2 and case != "interrupted_sync":
                    read = reader.readinto

                    def interrupt(buffer):
                        if reader.tell():
                            raise OSError(errno.EIO, "source temporarily unavailable")
                        return read(buffer[:3])

                    reader.readinto = interrupt
                yield reader, size

        def fail_sync(fd):
            if partial.exists() and os.path.samestat(os.fstat(fd), partial.stat()):
                raise OSError(errno.ENOSPC, "no space during fsync")
            sync(fd)

        monkeypatch.setattr(workspace, "open_pinned", observe)
        with monkeypatch.context() as patch:
            if case == "interrupted_sync":
                patch.setattr(os, "fsync", fail_sync)
            assert staging.main(arguments) == 2
            assert not capsys.readouterr().out
        assert not (dest / "refs").exists()
        assert (dest / "refs.pending/daily").read_bytes() == original
        assert completed.read_bytes() == catalog.read_bytes()
        assert reads == [catalog, shard]
        if case == "interrupted_sync":
            assert partial.read_bytes() == shard.read_bytes()
        else:
            assert partial.read_bytes() == shard.read_bytes()[:3]
        if case == "interrupted_corrupt":
            partial.write_bytes(b"bad")
        inodes = [p.stat().st_ino for p in (completed, partial)]
        arguments.extend(
            ["--resume", "--max-copy-bytes", str(shard.stat().st_size - 3)]
        )
        reads.clear()
        resumed = staging.main(arguments)
        assert [p.stat().st_ino for p in (completed, partial)] == inodes
        assert reads == ([] if case == "interrupted_sync" else [shard])
        if case == "interrupted_corrupt":
            assert resumed == 2 and not capsys.readouterr().out
            assert not (dest / "refs").exists()
            return
        assert resumed == 0
        assert json.loads(capsys.readouterr().out)["verified_object_count"] == 2
        assert (dest / "refs/daily").read_bytes() == original
        assert partial.read_bytes() == shard.read_bytes()
        assert not list(dest.glob(".antfly-stage-*"))
        return
    if case.startswith("resume_"):

        def stop(*args):
            raise KeyboardInterrupt

        with monkeypatch.context() as patch:
            if case.startswith("resume_published"):
                if case == "resume_published_approved":
                    assert staging.main([*arguments, "--dry-run"]) == 0
                    plan = capsys.readouterr().out.encode()
                    approval = hashlib.sha256(plan).hexdigest()
                    arguments.extend(["--expect-plan-sha256", approval])
                interrupt_staging_after_rename(patch, dest)
                assert staging.main(arguments) == 2
                assert (dest / "refs/daily").read_bytes() == original
                capsys.readouterr()
            else:
                patch.setattr(staging, "verify_native_repository", stop)
                with pytest.raises(KeyboardInterrupt):
                    staging.main(arguments)
                assert not (dest / "refs").exists()
        arguments.append("--resume")
        blob = next((dest / "blobs/sha256").iterdir())
        inode = blob.stat().st_ino
        data = blob.read_bytes()
        if case.startswith("resume_published"):
            # The donor payloads can disappear after the atomic refs rename.
            # Do not recopy, cancel, change an approval or trust local bytes.
            rechecking = True
            (root / "blobs").rename(tmp_path / "offline")
            assert staging.main([*arguments[:-1], "--cancel"]) == 2
            if case == "resume_published_approved":
                assert staging.main([*arguments, "--max-expanded-bytes", "1024"]) == 2
            assert not checked and not capsys.readouterr().out
            blob.write_bytes(b"x" * len(data))
            assert staging.main(arguments) == 2
            assert not capsys.readouterr().out and list(dest.glob(".antfly-stage-*"))
            assert "verify" in checked
            checked.clear()
            blob.write_bytes(data)
        elif case == "resume_partial":
            blob.write_bytes(data[:2])
            (dest / "refs.pending/daily").write_bytes(original[:8])
        elif case == "resume_corrupt":
            blob.write_bytes(b"x" * len(data))
        elif case == "resume_extra":
            (dest / "refs.pending/other").write_bytes(original)
        elif case == "resume_link":
            blob.unlink()
            blob.symlink_to(root / "blobs/sha256" / blob.name)
        elif case == "resume_alias":
            os.link(blob, tmp_path / "alias")
        elif case == "resume_wrong_plan":
            arguments.extend(["--reference-file", str(ref)])
        elif case == "resume_busy":
            import fcntl

            fd = os.open(dest, os.O_DIRECTORY)
            try:
                fcntl.flock(fd, fcntl.LOCK_EX)
                assert staging.main(arguments) == 2
                assert not (dest / "refs").exists()
                capsys.readouterr()
            finally:
                os.close(fd)
    status = staging.main(arguments)
    if case.startswith("resume_published"):
        assert checked == ["verify-manifest", "verify", "verify"]
        case = "resume_published"
    if case in ("resume_partial", "resume_published", "resume_busy"):
        assert blob.stat().st_ino == inode
        assert blob.read_bytes() == data
        assert not list(dest.glob(".antfly-stage-*"))
        case = "published"
    console = capsys.readouterr()
    if case in ("published", "retained_ref", "profile"):
        assert status == 0, console.err
        report = json.loads(console.out)
        assert report["verified_object_count"] == 2
        assert report["status"] == "staged"
        assert report["manifest_trust"] == copy["manifest_trust"]
        published = {
            path.relative_to(dest).as_posix(): dict(
                size_bytes=path.stat().st_size,
                sha256=hashlib.sha256(path.read_bytes()).hexdigest(),
            )
            for path in dest.rglob("*")
            if path.is_file()
        }
        assert len(published) == 6
        assert report["reference_revision"] == dict(
            generation=2, updated_at_unix_ns=123
        )
        assert report["generation_sha256"] == staging.generation_digest(published)
        assert (dest / "refs/daily").read_bytes() == original
        assert (dest / "attestations/v1/2a" / digest).read_bytes() == b"signed"
        assert not (dest / "refs/unrelated").exists()
        assert (dest / "seals" / digest).read_bytes() == seal.read_bytes()
    else:
        assert status == 2
        assert not console.out
        assert str(tmp_path) not in console.err
        if case.startswith("resume_"):
            assert dest.is_dir()
            assert not (dest / "refs").exists()
        elif case == "existing":
            assert (dest / "preserve").read_text() == "keep"
        else:
            assert not dest.exists()


def test_native_staging_preserves_published_copy_on_lost_refs(tmp_path, monkeypatch):
    from recovery import staging

    root = tmp_path / "stage"
    stage = staging.NativeStage(root, "selection", False, None)
    sync = staging.sync_directory

    def lose_refs(path):
        sync(path)
        if path == root and (root / "refs").exists():
            (root / "refs").rename(tmp_path / "detached")

    monkeypatch.setattr(staging, "sync_directory", lose_refs)
    with pytest.raises(ValueError, match="directory changed"), stage.locked():
        stage.metadata(stage.refs / "daily", b"approved")
        stage.metadata("blobs/sha256/object", b"archive")
        stage.publish(lambda: True)
    # A lost selection after rename must never trigger fresh-copy cleanup.
    assert stage.marker.is_dir()
    assert (root / "blobs/sha256/object").read_bytes() == b"archive"
    assert (tmp_path / "detached/daily").read_bytes() == b"approved"


def test_native_staging_cancellation_lost_reply(tmp_path):
    import sys

    from recovery.staging import NativeStage

    root = tmp_path / "stage"
    stage = NativeStage(root, "selection", False, None)
    with stage.locked():
        stage.metadata(Path("refs.pending/backup"), b"private")
        stage.sync()
        with pytest.raises(BlockingIOError):
            NativeStage(root, "selection", True, None).cancel(lambda: True)
    result = subprocess.run(
        [
            sys.executable,
            "-c",
            """
import os
import sys
from pathlib import Path
from recovery.staging import NativeStage

make = os.mkdir
def crash(name, *args, **kwargs):
    make(name, *args, **kwargs)
    if name == "cancelled":
        os._exit(74)

os.mkdir = crash
NativeStage(Path(sys.argv[1]), "selection", True, None).cancel(lambda: True)
""",
            str(root),
        ],
        cwd=Path(__file__).resolve().parent,
        check=False,
        timeout=15,
    )
    assert result.returncode == 74
    for _ in range(2):
        with (
            pytest.raises(ValueError, match="cancelled"),
            NativeStage(root, "selection", True, None).locked(),
        ):
            pytest.fail("cancelled staging resumed")
        NativeStage(root, "selection", True, None).cancel(lambda: True)
        assert (root / "refs.pending/backup").read_bytes() == b"private"
        assert not (root / "refs").exists()


@pytest.mark.parametrize("fault", ["stale", "published", "linked", "extra", "replaced"])
def test_native_staging_cancellation_checks_private_plan(tmp_path, fault):
    from recovery.staging import NativeStage

    root = tmp_path / "stage"
    with NativeStage(root, "selection", False, None).locked():
        pass
    retry = NativeStage(root, "selection", True, None)
    terminal = retry.marker / "cancelled"
    outside = tmp_path / "other"
    outside.mkdir(mode=0o700)
    if fault == "linked":
        terminal.symlink_to(outside)
    if fault == "published":
        # Publication may have committed just before a crash. The private
        # marker can still exist even though the final name is present.
        (root / "refs").mkdir(mode=0o700)
    if fault == "extra":
        (retry.marker / "unrelated").touch()

    def validate():
        if fault == "replaced":
            retry.marker.rename(tmp_path / "prior")
            retry.marker.mkdir(mode=0o700)
        return fault != "stale"

    with pytest.raises(ValueError):
        retry.cancel(validate)
    assert not list(outside.iterdir())
    if fault != "linked":
        assert not terminal.exists()


def test_native_staging_resume_requires_durable_workspace(tmp_path, monkeypatch):
    import errno
    import sys

    from recovery import staging

    root = tmp_path / "stage"
    # Simulate a process exit between the two fsyncs during creation.
    result = subprocess.run(
        [
            sys.executable,
            "-c",
            """
import os
import sys
from pathlib import Path
from recovery import staging

root = Path(sys.argv[1])
sync = staging.sync_directory
def crash(path):
    if path == root.parent:
        os._exit(75)
    sync(path)

staging.sync_directory = crash
with staging.NativeStage(root, "plan", False, None).locked():
    raise AssertionError("missed crash boundary")
""",
            str(root),
        ],
        cwd=Path(__file__).resolve().parent,
        check=False,
        timeout=15,
    )
    assert result.returncode == 75
    sync = staging.sync_directory

    def unavailable(path):
        if path == root.parent:
            raise OSError(errno.EIO, "parent sync failed")
        sync(path)

    retry = staging.NativeStage(root, "plan", True, None)
    with monkeypatch.context() as patch:
        patch.setattr(staging, "sync_directory", unavailable)
        with pytest.raises(OSError, match="parent sync failed"), retry.locked():
            pytest.fail("resume allowed writes before the workspace was durable")
    assert retry.marker.is_dir()
    assert not (root / "refs").exists()

    resumed = staging.NativeStage(root, "plan", True, None)
    with resumed.locked():
        resumed.metadata(resumed.refs / "daily", b"approved")
        resumed.publish(lambda: True)
    assert (root / "refs" / "daily").read_bytes() == b"approved"
    assert not resumed.marker.exists()


@pytest.mark.parametrize("metadata", [False, True])
@pytest.mark.parametrize("short", [False, True])
def test_native_staging_resumes_partial_first_write(
    tmp_path, monkeypatch, metadata, short
):
    import errno
    from contextlib import contextmanager

    from recovery import staging
    from recovery.authority import pin_file

    source = tmp_path / "source"
    data = b"partial transfer"
    source.write_bytes(data)
    pins = pin_file(source)
    root = tmp_path / "stage"
    first = staging.NativeStage(root, "plan", False, None)
    output = first.output

    @contextmanager
    def interrupted(relative, size):
        with output(relative, size) as stream:
            write = stream.write

            def partial(chunk):
                write(chunk[:3])
                stream.flush()
                if short:
                    return 3
                raise OSError(errno.ENOSPC, "partial write")

            stream.write = partial
            yield stream

    monkeypatch.setattr(first, "output", interrupted)
    with pytest.raises(OSError, match="partial write"), first.locked():
        if metadata:
            first.metadata("archive", data)
        else:
            first.blob("archive", pins, len(data))
    assert first.marker.is_dir()
    assert (root / "archive").read_bytes() == data[:3]
    resumed = staging.NativeStage(root, "plan", True, len(data) - 3)
    with resumed.locked():
        if metadata:
            resumed.metadata("archive", data)
            assert resumed.copied == 0
        else:
            assert resumed.blob("archive", pins, len(data))
            assert resumed.copied == len(data) - 3
    assert (root / "archive").read_bytes() == data


def test_native_staging_reuses_bounded_buffer_across_resume(tmp_path, monkeypatch):
    from recovery import staging
    from recovery.authority import pin_file

    monkeypatch.setattr(staging, "TRANSFER_BYTES", 17)
    data = bytes(range(256)) * 5
    source = tmp_path / "source"
    source.write_bytes(data)
    pins = pin_file(source)
    root = tmp_path / "stage"
    first = staging.NativeStage(root, "plan", False, 35)
    with first.locked():
        first.metadata("manifest", data[:51])
        assert not first.blob("archive", pins, len(data))
        assert first.copied == 35
    resumed = staging.NativeStage(root, "plan", True, len(data) - 35)
    with resumed.locked():
        resumed.metadata("manifest", data)
        scratch = resumed.transfer_buffer()
        assert len(scratch) == 17
        assert resumed.blob("archive", pins, len(data))
        assert resumed.transfer_buffer().obj is scratch.obj
        assert resumed.copied == len(data) - 35
    assert (root / "manifest").read_bytes() == data
    assert (root / "archive").read_bytes() == data
    # A mismatch in the final short chunk must leave the ref unpublished.
    retry = staging.NativeStage(root, "plan", True, None)
    with retry.locked(), pytest.raises(ValueError, match="metadata differs"):
        retry.metadata("manifest", data[:-1] + b"x")
    assert not (root / "refs").exists()


def test_native_staging_resumes_large_unbudgeted_transfer(tmp_path, monkeypatch):
    import errno
    from contextlib import contextmanager

    from recovery import staging
    from recovery.authority import pin_file

    # Exercise the real transfer size and an unaligned interruption. Avoid
    # materializing the source or the staged copy in the test process.
    source = tmp_path / "source"
    size = 16 * staging.TRANSFER_BYTES + 19
    stop = 9 * staging.TRANSFER_BYTES + 7
    with source.open("wb") as stream:
        stream.seek(stop - 2)
        stream.write(b"boundary")
        stream.seek(size - 1)
        stream.write(b"!")
    pins = pin_file(source)
    root = tmp_path / "stage"
    original = staging.open_pinned
    starts = []

    @contextmanager
    def tracked(pins):
        with original(pins) as (reader, info):
            read = reader.readinto
            scratch = None

            def bounded(buffer):
                nonlocal scratch
                if scratch is None:
                    starts.append(reader.tell())
                    scratch = buffer.obj
                assert buffer.obj is scratch
                assert len(scratch) == staging.TRANSFER_BYTES
                if len(starts) == 1:
                    remaining = stop - reader.tell()
                    if not remaining:
                        raise OSError(errno.ETIMEDOUT, "interrupted download")
                    buffer = buffer[:remaining]
                return read(buffer)

            reader.readinto = bounded
            yield reader, info

    monkeypatch.setattr(staging, "open_pinned", tracked)
    first = staging.NativeStage(root, "plan", False, None)
    with pytest.raises(TimeoutError), first.locked():
        first.blob("archive", pins, size)
    assert (root / "archive").stat().st_size == stop
    assert not (root / "refs").exists()
    resumed = staging.NativeStage(root, "plan", True, None)
    with resumed.locked():
        assert resumed.blob("archive", pins, size)
        assert resumed.copied == size - stop
    assert starts == [0, stop]
    with source.open("rb") as before, (root / "archive").open("rb") as after:
        assert (
            hashlib.file_digest(before, "sha256").digest()
            == hashlib.file_digest(after, "sha256").digest()
        )


def test_native_generation_digest_merges_sorted_controls_and_blobs():
    from recovery.native import generation_digest

    controls = {
        "refs/example": dict(size_bytes=12, sha256="aa" * 32),
        "attestations/v1/2a/example": dict(size_bytes=16, sha256="bb" * 32),
    }
    objects = [
        dict(content_sha256=f"{i:064x}", logical_size_bytes=i) for i in (8, 1, 512, 17)
    ]
    members = dict(controls)
    for obj in objects:
        digest = obj["content_sha256"]
        members["blobs/sha256/" + digest] = dict(
            size_bytes=obj["logical_size_bytes"], sha256=digest
        )
    expected = hashlib.sha256(b"antfly/native-repository/generation/v1\x00")
    for name, row in sorted(members.items()):
        expected.update(f'["{name}",{row["size_bytes"]},"{row["sha256"]}"]\n'.encode())
    assert generation_digest(controls, blobs=objects) == expected.hexdigest()
    assert generation_digest(members) == expected.hexdigest()
    with pytest.raises(ValueError, match="duplicate"):
        generation_digest(controls, blobs=objects + objects[:1])
    with pytest.raises(ValueError, match="duplicate"):
        generation_digest(members, blobs=objects)


@pytest.mark.parametrize(
    "case",
    [
        "bounded_set",
        "bounded_approved",
        "bounded_revised",
        "bounded_changed",
        "shared",
        "separate_keys",
        "changed_first_ref",
        "changed_first_blob",
        "changed_pending_ref",
        "second_signature",
        "reused_signature",
        "duplicate",
        "same_backup_id",
        "mixed_roots",
        "mixed_repository_ids",
        "ambiguous_reference",
        "unknown",
    ],
)
def test_stage_native_set_publishes_only_complete_selection(
    native_inventory, tmp_path, monkeypatch, capsys, case
):
    import stage_native_recovery as staging

    inventory, reports, _, _ = native_inventory
    document = json.loads(inventory.read_bytes())
    first = document["copies"][0]
    root = tmp_path / first["path"]
    dest = tmp_path / "selection"
    (root / "refs").mkdir()
    (root / "seals").mkdir()
    manifest = json.loads((root / "manifests" / first["sha256"]).read_bytes())
    if case != "same_backup_id":
        manifest["backup_id"] = "weekly"
    if case.startswith("bounded_"):
        # One shared catalog and two distinct shard archives. Only the
        # second shard should need source reads during the second batch.
        data = b"shard-5.afe"
        new_digest = hashlib.sha256(data).hexdigest()
        obj = manifest["objects"][1]
        old_path = root / "blobs/sha256" / obj["content_sha256"]
        new_path = old_path.with_name(new_digest)
        new_path.write_bytes(data)
        reports[new_path] = dict(reports[old_path], sha256=new_digest)
        obj["content_sha256"] = new_digest
        manifest["blobs"][1].update(
            content_sha256=new_digest, storage_sha256=new_digest
        )
    encoded = json.dumps(manifest).encode()
    digest = hashlib.sha256(encoded).hexdigest()
    second = dict(
        first,
        ref="weekly:1",
        sha256=digest,
        policy="next-policy",
        manifest_trust=_native_policy(tmp_path / "next-policy", 2),
    )
    if case != "reused_signature":
        second["signature_set"] = "weekly.sigset"
        detached = tmp_path / second["signature_set"]
        detached.write_bytes(b"weekly signatures")
        second["manifest_trust"]["signature_set_sha256"] = hashlib.sha256(
            detached.read_bytes()
        ).hexdigest()
    if case == "mixed_roots":
        second["path"] = "other"
    if case == "mixed_repository_ids":
        second["manifest_trust"]["repository_id"] = "aa" * 32
        policy = tmp_path / second["policy"]
        policy.write_text(
            json.dumps(dict(json.loads(policy.read_text()), repository_id="aa" * 32))
        )
    if case == "separate_keys":
        for copy, profile in ((first, "a"), (second, "b")):
            del copy["policy"]
            copy["recovery_profile"] = profile
    document["copies"].append(second)
    inventory.write_text(json.dumps(document))
    (root / "manifests" / digest).write_bytes(encoded)
    for item, name in ((first, "daily"), (second, manifest["backup_id"])):
        (root / "refs" / name).write_bytes(
            staging.canonical(
                dict(
                    schema_version=1,
                    backup_id=name,
                    manifest_sha256=item["sha256"],
                    generation=1,
                    updated_at_unix_ns=1,
                )
            )
        )
        (root / "seals" / item["sha256"]).write_bytes(
            staging.canonical(
                dict(
                    schema_version=1,
                    manifest_sha256=item["sha256"],
                    blob_count=len(manifest["blobs"]),
                    representation="portable",
                )
            )
        )
    verified = []
    scans = []

    rechecking = False

    def verify(command, timeout):
        assert (dest / "refs").exists() == rechecking
        if command[3] == "verify-manifest":
            path = command[command.index("--manifest") + 1]
            backup_id = json.loads(path.read_bytes())["backup_id"]
            verified.append(backup_id)
            if backup_id == "weekly":
                if case == "second_signature":
                    raise subprocess.CalledProcessError(1, command)
                if case == "changed_first_ref":
                    (root / "refs/daily").write_bytes(b"changed")
                if case == "changed_published_ref":
                    (dest / "refs/daily").write_bytes(b"changed")
                if case == "changed_first_blob":
                    (dest / "blobs/sha256" / next(iter(reports)).name).write_bytes(
                        b"changed"
                    )
                if case == "changed_pending_ref":
                    (dest / "refs.pending/daily").write_bytes(b"changed")
            return dict(
                manifest_sha256=path.name,
                backup_id=backup_id,
                policy_generation=len(verified),
                manifest_trust=_cli_trust(command),
            )
        blob = command[command.index("--input") + 1]
        scans.append(blob.name)
        return reports[root / "blobs/sha256" / blob.name]

    monkeypatch.setattr(repository, "native_report", verify)
    other = {"duplicate": first["ref"], "unknown": "absent"}.get(case, second["ref"])
    args = [
        str(inventory),
        "--inventory-sha256",
        hashlib.sha256(inventory.read_bytes()).hexdigest(),
        "--destination",
        str(dest),
        "--antfly",
        str(tmp_path / "cli"),
        "--manifest-openssl-library",
        str(tmp_path / "crypto"),
        "--ref",
        first["ref"],
        "--ref",
        other,
    ]
    if case == "separate_keys":
        (tmp_path / "other-shards").write_text("{}")
        profiles = tmp_path / "profiles.json"
        profiles.write_text(
            json.dumps(
                {
                    name: dict(
                        policy="active-policy" if name == "a" else "next-policy",
                        catalog_keyring="catalog",
                        shard_keyring=shards,
                    )
                    for name, shards in (("a", "shards"), ("b", "other-shards"))
                }
            )
        )
        args.extend(["--native-recovery-profiles", str(profiles)])
    else:
        args.extend(
            [
                "--archive-keyring",
                str(tmp_path / "shards"),
                "--native-catalog-keyring",
                str(tmp_path / "catalog"),
            ]
        )
    if case == "ambiguous_reference":
        args.extend(["--reference-file", str(root / "refs/daily")])
    if case in {
        "same_backup_id",
        "duplicate",
        "mixed_repository_ids",
        "unknown",
        "reused_signature",
    }:
        assert staging.main([*args, "--dry-run"]) == 2
        assert not dest.exists() and not capsys.readouterr().out
    if case in {"bounded_approved", "bounded_revised"}:
        # Planning never creates a workspace or opens a payload. Planning
        # and execution must deduplicate the same cross-generation blobs.
        from recovery import staging as workspace

        with monkeypatch.context() as patch:
            patch.setattr(
                workspace, "open_pinned", lambda _: pytest.fail("payload read")
            )
            assert staging.main([*args, "--dry-run"]) == 0
        proposed = capsys.readouterr().out
        plan = json.loads(proposed)
        assert plan["status"] == "planned"
        assert plan["blob_count"] == len(reports) == 3
        assert plan["blob_bytes"] == sum(path.stat().st_size for path in reports)
        assert [g["backup_id"] for g in plan["generations"]] == ["daily", "weekly"]
        assert not dest.exists() and not verified and not scans
        approval = [
            "--expect-plan-sha256",
            hashlib.sha256(proposed.encode()).hexdigest(),
        ]
        for change in (
            ["--max-expanded-bytes", "100000"],
            ["--destination", str(tmp_path / "changed")],
            ["--expect-plan-sha256", "a" * 64],
        ):
            assert staging.main([*args, *approval, *change]) == 2
            assert not capsys.readouterr().out
            assert not dest.exists() and not (tmp_path / "changed").exists()
        unpinned = args.copy()
        args.extend(approval)
    if case.startswith("bounded_"):
        budget = sum(path.stat().st_size for path in reports) - 1
        assert staging.main([*args, "--max-copy-bytes", str(budget)]) == 3
        progress = json.loads(capsys.readouterr().out)
        assert progress["ref"] == second["ref"]
        assert progress["copied_blob_bytes"] == budget
        assert not verified and not scans
        assert not (dest / "refs").exists()
        if case in {"bounded_approved", "bounded_revised"}:
            assert staging.main([*unpinned, "--resume"]) == 2
            assert not capsys.readouterr().out
            assert not (dest / "refs").exists()
            # The shared catalog and first shard are complete. Resume still
            # needs the final byte of the second shard and both pinned refs.
            for donor in reports:
                if donor != new_path:
                    donor.unlink()
        if case == "bounded_revised":
            # The second ref changes revision without changing its manifest.
            ref = root / "refs/weekly"
            ref.write_bytes(
                ref.read_bytes().replace(b'"generation":1', b'"generation":2')
            )
            before = sum(p.stat().st_size for p in (dest / "blobs/sha256").iterdir())
            assert staging.main([*args, "--resume"]) == 2
            assert not capsys.readouterr().out
            assert not verified and not scans and not (dest / "refs").exists()
            assert before == sum(
                p.stat().st_size for p in (dest / "blobs/sha256").iterdir()
            )
            return
        if case == "bounded_changed":
            (dest / "refs.pending/daily").write_bytes(b"changed")
            assert staging.main([*args, "--resume"]) == 2
            assert not (dest / "refs").exists()
            assert not verified and not scans
            return
        from recovery import staging as workspace

        source_reads = []
        original_open = workspace.open_pinned

        def track_open(pins):
            source_reads.append(pins[0][0])
            return original_open(pins)

        monkeypatch.setattr(workspace, "open_pinned", track_open)
        args.extend(["--resume", "--max-copy-bytes", "1"])
        case = "shared"
    if case == "separate_keys":
        # A visible refs set is still unconfirmed until a fresh process
        # rechecks both generations under their own historical keyrings.
        with monkeypatch.context() as patch:
            interrupt_staging_after_rename(patch, dest)
            assert staging.main(args) == 2
            assert not capsys.readouterr().out
        assert verified == ["daily", "weekly"] and len(scans) == len(reports) + 1
        verified.clear()
        scans.clear()
        rechecking = True
        (root / "blobs").rename(tmp_path / "offline")
        status = staging.main([*args, "--resume"])
    else:
        status = staging.main(args)
    output = capsys.readouterr()
    if "--resume" in args:
        assert source_reads == [new_path]
    if case not in ("shared", "separate_keys"):
        assert status == 2 and not output.out and not dest.exists()
        if case in {"mixed_repository_ids", "reused_signature"}:
            assert not verified and not scans
        if case.startswith("changed_") or case == "second_signature":
            assert verified == ["daily", "weekly"]
        return
    assert status == 0, output.err
    report = json.loads(output.out)
    assert report["blob_count"] == len(reports)
    if "--expect-plan-sha256" in args:
        for before, after in zip(
            plan["generations"], report["generations"], strict=True
        ):
            assert before.items() <= after.items()
    assert verified == ["daily", "weekly"]
    assert [row["ref"] for row in report["generations"]] == [
        first["ref"],
        second["ref"],
    ]
    assert len(scans) == len(reports) + int(case == "separate_keys")
    assert {p.name for p in (dest / "refs").iterdir()} == set(verified)
    for generation, item in enumerate((first, second), 1):
        installed = dest / "attestations/v1" / str(generation) / item["sha256"]
        assert installed.read_bytes() == (tmp_path / item["signature_set"]).read_bytes()

    if case == "separate_keys":
        # Shared ciphertext must still be authenticated separately under
        # each historical keyring when recovering a lost batch receipt.
        for fault in (None, "second_signature", "changed_first_ref"):
            verified.clear()
            scans.clear()
            case = fault
            status = staging.main([*args, "--verify-published"])
            rechecked = capsys.readouterr()
            assert verified == ["daily", "weekly"]
            if fault is None:
                assert status == 0 and rechecked.out == output.out
                assert len(scans) == len(reports) + 1
            else:
                assert status == 2 and not rechecked.out

        for signature in {first["signature_set"], second["signature_set"]}:
            (inventory.parent / signature).unlink()
        root.rename(tmp_path / "detached")
        detached = [
            *args,
            "--verify-published",
            "--published-receipt-sha256",
            hashlib.sha256(output.out.encode()).hexdigest(),
        ]
        for fault in (None, "second_signature", "changed_published_ref"):
            case = fault
            verified.clear()
            scans.clear()
            status = staging.main(detached)
            rechecked = capsys.readouterr()
            assert verified == ["daily", "weekly"]
            if fault is None:
                assert status == 0 and rechecked.out == output.out
                assert len(scans) == len(reports) + 1
            else:
                assert status == 2 and not rechecked.out


@pytest.mark.parametrize("pin", [None, "", "ab" * 31, "AB" * 32, "0" * 64, 42])
def test_directory_source_artifact_requires_valid_pin(pin):
    item = dict(
        format="directory_source_artifact",
        ref="source",
        path="retained",
        owner="primary",
        envelope="directory.key",
        sha256="aa" * 32,
        envelope_sha256="bb" * 32,
        source_pin=pin,
    )
    with pytest.raises(ValueError, match="source pin"):
        retention.inventory(json.dumps(dict(version=1, copies=[item])))


@pytest.mark.parametrize(
    "logical,change",
    [
        (4096, {}),
        (65536, {}),
        (65537, {}),
        (4096, {"source_pin": "ab" * 32}),
        (4096, {"source_cipher": "other"}),
        (4096, {"envelope_cipher": "other"}),
        (4096, {"sha256": "ab" * 32}),
        (4096, {"envelope_sha256": "ab" * 32}),
        (4096, {"logical_bytes": True}),
        (4096, {"logical_bytes": 0}),
        (4096, {"logical_bytes": 105, "size_bytes": 201}),
        (65537, {"logical_bytes": 65536}),
        (4096, {"key_dependency": None}),
        (4096, {"key_dependency": {"member": "other"}}),
        (4096, {"key_dependency": {"key_reference": "other"}}),
        (4096, {"key_dependency": {"cipher": "unsupported"}}),
        (4096, {"key_dependency": {"recovery": "disposable"}}),
        (4096, {"wrapping_key_id": "other"}),
        (4096, {"envelope_cipher": "unsupported"}),
        (4096, {"size_bytes": 4193, "logical_bytes": 4097}),
        (65537, {"size_bytes": 65672}),
    ],
)
def test_directory_source_artifact_binds_pages_and_envelope(
    tmp_path, monkeypatch, capsys, logical, change
):
    source, envelope, keyring = (
        tmp_path / name for name in ("retained", "directory.key", "keys")
    )
    envelope.write_bytes(b"envelope")
    keyring.write_bytes(b"keys")
    size = logical + (96 if logical <= 65536 else 136)
    source.write_bytes(b"x" * size)
    item = dict(
        ref="source",
        path=source.name,
        format="directory_source_artifact",
        owner="primary",
        envelope=envelope.name,
        sha256="aa" * 32,
        envelope_sha256="bb" * 32,
        source_pin="dc" * 32,
    )
    inventory = tmp_path / "inventory.json"
    inventory.write_text(json.dumps(dict(version=1, copies=[item])))

    def scan(command, **kwargs):
        assert command[1:] == [
            "storage",
            "verify-directory-source-artifact",
            source,
            envelope,
            "primary",
            str(keyring),
            item["source_pin"],
            "--max-input-bytes",
            "70000",
        ]
        report = dict(
            format=item["format"],
            source_pin=item["source_pin"],
            size_bytes=size,
            logical_bytes=logical,
            store_id="cc" * 16,
            wrapping_key_id="wrapping",
            sha256=item["sha256"],
            envelope_sha256=item["envelope_sha256"],
            source_cipher="aes256-gcm",
            envelope_cipher="aes256-gcm",
            key_dependency=dict(
                version=1,
                scope="antfly/directory-primary-key/v1",
                role="directory",
                member="primary",
                revision=1,
                key_reference="wrapping",
                key_version=None,
                cipher="aes256-gcm",
                recovery="cold_reopen_and_read",
            ),
        )
        if "key_dependency" in change:
            if change["key_dependency"] is None:
                del report["key_dependency"]
            else:
                report["key_dependency"].update(change["key_dependency"])
        else:
            report.update(change)
        return subprocess.CompletedProcess(command, 0, stdout=json.dumps(report))

    monkeypatch.setattr(retention.subprocess, "run", scan)
    args = [
        str(inventory),
        "--directory-keyring",
        str(keyring),
        "--max-input-bytes",
        "70000",
    ]
    # Key-only audits must also verify the page framing and owner binding.
    assert retention.main([*args, "--retiring-key", "wrapping"]) == (2 if change else 1)
    key_row = json.loads(capsys.readouterr().out)["copies"][0]
    assert key_row["status"] == ("unverified" if change else "requires_key")
    assert retention.main([*args, "--retiring-archive-cipher", "aes256-gcm"]) == (
        2 if change else 1
    )
    row = json.loads(capsys.readouterr().out)["copies"][0]
    if change:
        assert row["status"] == "unverified"
    else:
        assert row["status"] == "uses_retiring_archive_cipher"
        (component,) = retained_model.local_components(row, True).components
        assert component.member == item["source_pin"]
        assert component.envelope.member == "primary"
        assert component.key_reference == "wrapping"
        assert component.ciphers == {"aes256-gcm"}
        assert row["logical_bytes"] == logical and row["size_bytes"] == size


@pytest.mark.parametrize("version", [1, 2])
def test_managed_probe_observes_each_proof_generation(tmp_path, version):
    from recovery.drills import load_managed_recovery_checks

    path = tmp_path / "checks.json"
    probe = dict(
        table="records",
        key="row",
        proof_file="decrypt",
        public_sha256="ab" * 32,
        decrypted_json_sha256="cd" * 32,
        private_columns_sha256=None,
    )
    (tmp_path / "decrypt").write_bytes(b"decrypt grant")
    if version == 2:
        probe["public_proof_file"] = "public"
        (tmp_path / "public").write_bytes(b"read grant")
    path.write_text(
        json.dumps(dict(version=version, tables=["records"], probes=[probe]))
    )
    observed = []
    config, digest = load_managed_recovery_checks(path, observed)
    assert digest == hashlib.sha256(path.read_bytes()).hexdigest()
    assert retention.current_generations(observed)
    assert config["probes"][0]["proof_file"] == str(tmp_path / "decrypt")
    if version == 2:
        assert config["probes"][0]["public_proof_file"] == str(tmp_path / "public")
    (tmp_path / ("public" if version == 2 else "decrypt")).write_bytes(b"new grant")
    assert not retention.current_generations(observed)


@pytest.mark.parametrize("change", ["missing", "null", "alias", "downgrade", "unknown"])
def test_reject_ambiguous_managed_public_proof(tmp_path, change):
    from recovery.drills import VerificationError, load_managed_recovery_checks

    path = tmp_path / "checks.json"
    probe = dict(
        table="reports",
        key="row",
        proof_file="decrypt",
        public_proof_file="public",
        public_sha256="ab" * 32,
        decrypted_json_sha256="cd" * 32,
        private_columns_sha256={"notes": "ab" * 32},
    )
    (tmp_path / "decrypt").write_bytes(b"grant")
    if change == "alias":
        (tmp_path / "public").hardlink_to(tmp_path / "decrypt")
    else:
        (tmp_path / "public").write_bytes(b"public grant")
    config = dict(version=2, tables=["reports"], probes=[probe])
    if change == "missing":
        del probe["public_proof_file"]
    elif change == "null":
        probe["public_proof_file"] = None
    elif change == "downgrade":
        config["version"] = 1
    elif change == "unknown":
        config["version"] = 3
    path.write_text(json.dumps(config))
    with pytest.raises(VerificationError):
        load_managed_recovery_checks(path, [])


def test_managed_checks_count_distinct_grant_pairs_once(tmp_path):
    from recovery.drills import VerificationError, load_managed_recovery_checks

    path = tmp_path / "checks.json"
    for name in ("reader-a", "reader-b", "decrypt"):
        (tmp_path / name).write_text(name)
    probe = dict(
        table="reports",
        key="row",
        proof_file="decrypt",
        public_sha256="ab" * 32,
        decrypted_json_sha256="cd" * 32,
        private_columns_sha256=None,
    )
    probes = [dict(probe, public_proof_file=f"reader-{name}") for name in ("a", "b")]
    config = dict(version=2, tables=["reports"], probes=probes)
    path.write_text(json.dumps(config))
    assert len(load_managed_recovery_checks(path, [])[0]["probes"]) == 2
    (tmp_path / "same-reader").hardlink_to(tmp_path / "reader-a")
    probes[1]["public_proof_file"] = "same-reader"
    path.write_text(json.dumps(config))
    with pytest.raises(VerificationError, match="duplicate"):
        load_managed_recovery_checks(path, [])


@pytest.mark.parametrize(
    "fields",
    [
        retention.RUN_CIPHERS,
        retained_model.WAL_CIPHERS,
        retained_model.MANIFEST_CIPHERS,
    ],
)
def test_directory_counters_require_exact_suite_inventory(fields):
    (field,) = fields
    report = {field: 1, "size_bytes": 100}
    assert retained_model.directory_cipher_counts(report, fields) == {"aes256-gcm": 1}
    for suffix in ("runs", "records", "frames"):
        for count in (0, 1):
            with pytest.raises(ValueError):
                retained_model.directory_cipher_counts(
                    {**report, f"unknown_{suffix}": count}, fields
                )
    with pytest.raises(ValueError):
        retained_model.directory_cipher_counts({}, fields)


@pytest.mark.parametrize("change", [None, "key", "stream", "size", "rewrap"])
@pytest.mark.parametrize("retiring", ["old", "unused"])
def test_local_archive_mirrors_reconcile_before_retirement(
    tmp_path, monkeypatch, capsys, change, retiring
):
    copies = [
        dict(ref=name, format="afe", path=name + ".afe", sha256="ab" * 32)
        for name in ("original", "mirror")
    ]
    if change == "rewrap":
        copies[1]["sha256"] = "cd" * 32
    inventory = tmp_path / "inventory.json"
    inventory.write_text(json.dumps(dict(version=1, copies=copies)))

    def verified(copy, *_):
        other = copy["ref"] == "mirror"
        key = "new" if other and change in ("key", "rewrap") else "old"
        return dict(
            status="requires_key" if key == retiring else "verified_other_key",
            wrapping_key_id=key,
            object_id="bb" * 16 if other and change == "stream" else "aa" * 16,
            size_bytes=101 if other and change == "size" else 100,
        )

    monkeypatch.setattr(retention, "verify_with_deadline", verified)
    code = retention.main([str(inventory), "--retiring-key", retiring])
    report = json.loads(capsys.readouterr().out)
    assert report["copies"][0]["status"] == (
        "requires_key" if retiring == "old" else "verified_other_key"
    )
    if change in (None, "rewrap"):
        assert code == (1 if retiring == "old" else 0)
    else:
        assert code == 2 and report["status"] == "unverified"
        assert report["reason"] == "conflicting_retained_evidence"


@pytest.mark.parametrize(
    "project,observed,target,status",
    [
        ("my-project", "/cryptoKeyVersions/7", "", "requires_key"),
        ("my-project", "/cryptoKeyVersions/7", "/cryptoKeyVersions/7", "requires_key"),
        (
            "my-project",
            "/cryptoKeyVersions/7",
            "/cryptoKeyVersions/8",
            "verified_other_key",
        ),
        ("my-project", "", "/cryptoKeyVersions/7", "unverified"),
        ("12345", "/cryptoKeyVersions/7", "/cryptoKeyVersions/7", "unverified"),
        ("12345", "/cryptoKeyVersions/7", "/cryptoKeyVersions/8", "verified_other_key"),
    ],
)
def test_retained_key_versions(project, observed, target, status):
    family = "projects/my-project/locations/us/keyRings/r/cryptoKeys/archive"
    key = family.replace("my-project", project) + observed
    result = retention.retirement_result(
        SimpleNamespace(retiring_keys=[family + target]),
        {"format": "directory_key"},
        {"wrapping_key_id": key},
    )
    assert result["status"] == status
    assert result["wrapping_key_id"] == key
    if status == "unverified":
        assert result["reason"] == "unresolved_key_reference"


@pytest.mark.parametrize("worker", ["native", "drill"])
def test_recovery_workers_inherit_staging_volume(tmp_path, monkeypatch, worker):
    import sys
    from recovery.drills import recovery_cli

    monkeypatch.chdir(tmp_path)
    for variable in ("TMPDIR", "TMP", "TEMP"):
        monkeypatch.setenv(variable, str(tmp_path / "ambient"))
    scratch = Path("private scratch")
    scratch.mkdir(mode=0o700)
    probe = """
import json, os, tempfile
with tempfile.NamedTemporaryFile() as file:
    print(json.dumps([os.environ[key] for key in ("TMPDIR", "TMP", "TEMP")] + [os.path.dirname(file.name)]))
"""

    def run():
        if worker == "native":
            return retention.native_report(
                [sys.executable, "-c", probe], 10, scratch=scratch
            )
        cli = recovery_cli(
            SimpleNamespace(antfly=sys.executable, timeout_seconds=10), scratch
        )
        return json.loads(cli("-c", probe).stdout)

    assert run() == [str(scratch.absolute())] * 4
    assert os.environ["TMPDIR"] == str(tmp_path / "ambient")
    scratch.rmdir()
    with pytest.raises(FileNotFoundError):
        run()


def test_directory_scope_members_preserve_overlaps_and_enclosing_cuts(tmp_path):
    from recovery.index_controls import directory_scope_members

    outer = tmp_path / "replica"
    inner = outer / "group-17/table-db"
    other = tmp_path / "replica-2"
    rows = [
        dict(path="replica/group-17", format="cut"),
        dict(path="replica/group-17/table-db/directory.key", format="directory_key"),
        dict(
            path="replica/group-17/table-db/indexes/a/segments/1.seg",
            format="directory_index_artifact",
        ),
        dict(
            path="replica/group-17/table-db/history",
            format="afe",
            disposition="destroyed",
        ),
        dict(path="replica/other", format="afe"),
        dict(path="replica-2", format="cut"),
    ]
    grouped = directory_scope_members(
        [outer, inner, other], tmp_path, rows, tree_formats={"cut"}
    )
    assert grouped[outer] == [rows[0], rows[1], rows[2], rows[4]]
    assert grouped[inner] == [rows[1], rows[2], rows[0]]
    assert grouped[other] == [rows[5]]
    assert directory_scope_members([inner], tmp_path, rows)[inner] == rows[1:3]


@pytest.mark.parametrize("fault", ["transient", "rotation"])
def test_shared_managed_profile_keeps_first_observation(tmp_path, monkeypatch, fault):
    for name in ("archive", "operator", "file", "field"):
        (tmp_path / name).write_bytes(b"fixture")
    config = tmp_path / "options"
    config.write_text(json.dumps(dict(file_keyring="file", field_keyring="field")))
    args = SimpleNamespace(
        archive_keyring=tmp_path / "archive",
        managed_options=config,
        managed_operator_secret=tmp_path / "operator",
        timeout=5,
    )
    copies = [dict(ref=name, format="managed_afe") for name in ("first", "second")]
    original = retention.managed_inputs
    attempts = 0

    def load(profile):
        nonlocal attempts
        attempts += 1
        if attempts == 1 and fault == "transient":
            raise ValueError("temporarily unavailable")
        inputs = original(profile)
        replacement = tmp_path / "replacement"
        replacement.write_bytes(b"fixture")
        replacement.replace(tmp_path / "field")
        return inputs

    monkeypatch.setattr(retention, "managed_inputs", load)
    args.authority_pins = retention.pin_recovery_authorities(copies, args)
    assert attempts == 1
    monkeypatch.setattr(retention, "verify", lambda *_: pytest.fail("unexpected scan"))
    for copy in copies:
        result = retention.verify_with_deadline(copy, args, {}, {})
        assert result["status"] == "unverified"
        assert result["reason"] == (
            "source_changed"
            if fault == "rotation"
            else "invalid_recovery_configuration"
        )


def test_rotated_authority_discards_native_cache_before_next_copy(
    tmp_path, monkeypatch
):
    key = tmp_path / "key"
    key.write_bytes(b"fixture")
    args = SimpleNamespace(
        timeout=5, authority_pins={"scan": [retention.recovery_generation(key)]}
    )
    sources, cache = {}, {}

    def scan(copy, args, verified_sources, blob_reports):
        verified_sources["scan"] = []
        blob_reports["blob"] = "authenticated"
        key.unlink()
        return {"status": "verified_clear"}

    monkeypatch.setattr(retention, "verify", scan)
    result = retention.verify_with_deadline(
        dict(ref="scan", format="native_repository"), args, sources, cache
    )
    assert result == dict(status="unverified", reason="source_changed")
    assert not sources and not cache


def test_native_audit_rechecks_executable_after_coverage(
    native_inventory, verification_cli, monkeypatch, capsys
):
    inventory, _, _, _ = native_inventory
    original = retention.reconcile_native_repositories

    def replace(*args):
        coverage = original(*args)
        verification_cli.write_bytes(b"replacement")
        return coverage

    monkeypatch.setattr(retention, "reconcile_native_repositories", replace)
    assert (
        retention.main(
            [
                *native_audit_args(inventory, "other"),
                "--require-complete-native-repositories",
            ]
        )
        == 2
    )
    report = json.loads(capsys.readouterr().out)
    assert report["status"] == "unverified"
    assert report["reason"] == "executable_changed"


@pytest.mark.parametrize(
    "change", ["identical", "envelope", "rewrapped", "direction", "name", "format"]
)
def test_local_checkpoint_mirrors_bind_envelope_and_index_identity(
    tmp_path, monkeypatch, capsys, change
):
    ring = tmp_path / "keyring"
    ring.touch()
    copies = []
    reports = {}
    for ref in ("cut", "mirror"):
        fault = change if ref == "mirror" else "identical"
        root = tmp_path / ref
        root.mkdir()
        (root / "manifest.bin").write_bytes(b"manifest")
        envelope = root / "directory.key"
        replaced = fault in ("envelope", "rewrapped")
        envelope.write_bytes(b"replacement" if replaced else b"original")
        digest = hashlib.sha256(envelope.read_bytes()).hexdigest()
        item = dict(
            ref=ref,
            path=ref,
            owner="table",
            format="directory_primary_checkpoint",
            sha256=("01" if fault == "rewrapped" else "02") * 32,
        )
        identity = {}
        if fault != "format":
            identity = dict(
                index_name="other" if fault == "name" else "profiles",
                lsm_scope="graph_reverse" if fault == "direction" else "graph_forward",
            )
            item.update(
                format="directory_index_checkpoint",
                manifest_sha256=hashlib.sha256(b"manifest").hexdigest(),
                envelope=str(envelope),
                envelope_sha256=digest,
                **identity,
            )
        copies.append(item)
        reports[root] = dict(
            format=item["format"],
            sha256=item["sha256"],
            store_id="ab" * 16,
            wrapping_key_id="replacement" if replaced else "current",
            envelope_sha256=digest,
            envelope_cipher="aes256-gcm",
            manifest_cipher="aes256-gcm",
            size_bytes=8 + envelope.stat().st_size,
            run_ids=[],
            aes256_gcm_runs=0,
            **identity,
        )

    inventory = tmp_path / "inventory.json"
    inventory.write_text(json.dumps(dict(version=1, copies=copies)))
    monkeypatch.setattr(
        retention, "native_report", lambda command, timeout: reports[command[3]]
    )
    code = retention.main(
        [str(inventory), "--directory-keyring", str(ring), "--retiring-key", "previous"]
    )
    result = json.loads(capsys.readouterr().out)
    assert [row["status"] for row in result["copies"]] == ["verified_other_key"] * 2
    if change in ("identical", "rewrapped"):
        assert code == 0 and result["status"] == "verified_clear"
    else:
        assert code == 2 and result["status"] == "unverified"
        assert result["reason"] == "conflicting_retained_evidence"


@pytest.mark.parametrize(
    "fault",
    [
        None,
        "stale",
        "moved",
        "tamper",
        "unlisted",
        "changed",
        "wrong_owner",
        "wrong_cut",
        "wrong_key",
        "bad_nested",
        "limit",
        "wrong_selector",
        "missing_transfer",
    ],
)
def test_compaction_requires_pinned_nested_keys(sealed_history, monkeypatch, fault):
    from blake3 import blake3

    args, copy, old = sealed_history
    root = old.parent.parent / "group-42/node-1-quepaxa-epoch-7"
    gen_id = bytes(range(16))
    generation = root / ("quepaxa-wal-" + gen_id.hex())
    wal = generation / "wal"
    wal.mkdir(parents=True)
    (wal / "directory.key").write_bytes(b"envelope")
    package = generation / "quepaxa-compaction-snapshot.v1"
    package.write_bytes(b"snapshot")
    selector = root / "quepaxa-voter-wal.v1"
    raw = (
        b"QWG3"
        + gen_id
        + (33).to_bytes(8, "little")
        + b"C" * 32
        + (28).to_bytes(8, "little")
        + b"S" * 32
    )
    selector.write_bytes(raw + blake3(raw).digest())
    ring = old.parent.parent / "transfer.json"
    ring.write_text("{}")
    monkeypatch.setenv("ANTFLY_QUEPAXA_DATA_SNAPSHOT_KEYRING", str(ring))
    anchors = dict(
        group=42,
        id=gen_id.hex(),
        cut_index=33,
        cut_hash=(b"C" * 32).hex(),
        snapshot_index=28,
        snapshot_hash=(b"S" * 32).hex(),
    )
    pin = dict(
        anchors,
        selector_sha256=hashlib.sha256(selector.read_bytes()).hexdigest(),
        transfer_scope="ab" * 16,
    )
    copy.pop("quepaxa_history")
    copy.update(
        owner="quepaxa-wal/" + "ce" * 32 + "/2/42/7/1",
        path=str(wal / "directory.key"),
        quepaxa_generation=pin,
        quepaxa_package_sha256=hashlib.sha256(b"snapshot").hexdigest(),
    )
    if fault == "stale":
        pin["id"] = "ff" * 16
    if fault == "moved":
        selector.unlink()
    if fault == "tamper":
        package.write_bytes(b"different")
    if fault == "unlisted":
        (root / "quepaxa-snapshot-download.v1.partial").write_bytes(b"partial")
    if fault == "limit":
        args.max_input_bytes = 24
    if fault == "wrong_selector":
        pin["selector_sha256"] = "ff" * 32

    def native(command, timeout):
        if command[2] == "verify-directory-key":
            return dict(
                format="directory_key",
                index_format="primary",
                required_wal_cipher="aes256-gcm",
                store_id="aa" * 16,
                wrapping_key_id="new",
                sha256=copy["sha256"],
            )
        assert command[2:] == [
            "verify-quepaxa-compaction",
            root,
            "ce" * 32,
            "2",
            "42",
            "7",
        ]
        report = dict(
            anchors,
            version=1,
            incarnation="ce" * 32,
            application=2,
            epoch=7,
            transfer=history_transfer(),
        )
        if fault == "changed":
            selector.write_bytes(b"replaced")
        if fault == "wrong_owner":
            report["application"] = 3
        if fault == "wrong_cut":
            report["snapshot_index"] = 27
        if fault == "wrong_key":
            report["transfer"]["transfer_scope"] = "ff" * 16
        if fault == "bad_nested":
            report["transfer"]["transfer_dependencies"]["payload"]["member"] = "other"
        if fault == "missing_transfer":
            report.pop("transfer")
        return report

    monkeypatch.setattr(retention, "native_report", native)
    sources = {}
    result = retention.verify(copy, args, sources)
    if fault is not None:
        assert result["status"] == "unverified"
        assert not sources
        return
    assert result["status"] == "verified_other_key", result
    assert result["quepaxa_generation"] == pin
    assert result["quepaxa_transfer"] == history_transfer()
    for key in ("payload", "witness", "primary", "frozen"):
        args.retiring_keys = {key}
        assert retention.verify(copy, args, {})["status"] == "requires_key"
    package.write_bytes(b"replaced")
    assert not retention.current_generations(sources["sealed"])


@pytest.mark.parametrize("reclaimed", [False, True])
def test_retained_quepaxa_donors_remain_independent_in_fleet(
    tmp_path, sealed_history, reclaimed, monkeypatch, capsys
):
    """Reclaiming a predecessor cannot erase its independently retained donor."""
    import shutil
    from datetime import UTC, datetime, timedelta

    from recovery.quepaxa_history import collect_archive

    args, first, _ = sealed_history
    pin = first["quepaxa_history"]
    scope = first["owner"].split("/")[1]
    relative = Path("quepaxa-history-archives", scope, "42-7")
    live = tmp_path / "sealed" / relative
    saved = tmp_path / "retained" / relative
    (live / "wal").mkdir(parents=True)
    (live / "wal/directory.key").write_bytes(b"same WAL envelope")
    (live / "archive.v1.json").write_bytes(b"same sealed manifest")
    (live / "quepaxa-handoff-archive.v1").write_bytes(b"same transfer")
    pin["manifest_sha256"] = hashlib.sha256(
        (live / "archive.v1.json").read_bytes()
    ).hexdigest()
    shutil.copytree(live, saved)
    if reclaimed:
        shutil.rmtree(live)
    roots = [saved] if reclaimed else [saved, live]
    copies = [
        collect_archive(root.parents[2], 1, scope, 2, pin, ref=root.parents[2].name)[
            "copies"
        ][0]
        for root in roots
    ]
    args.inventory.write_text(json.dumps({"version": 1, "copies": copies}))
    monkeypatch.setenv("ANTFLY_QUEPAXA_DATA_SNAPSHOT_KEYRING", args.directory_keyring)
    envelope = {
        "format": "directory_key",
        "store_id": "aa" * 16,
        "sha256": copies[0]["sha256"],
        "index_format": "primary",
        "required_wal_cipher": "aes256-gcm",
        "wrapping_key_id": "WAL",
        "envelope_cipher": "aes256-gcm",
        "key_dependency": {
            "version": 1,
            "revision": 1,
            "scope": "antfly/directory-primary-key/v1",
            "role": "directory",
            "member": first["owner"],
            "cipher": "aes256-gcm",
            "key_reference": "WAL",
            "key_version": None,
            "recovery": "cold_reopen_and_read",
        },
    }
    replayed = []

    def native(command, timeout, *, request=None):
        if command[2] == "verify-directory-key":
            return envelope
        assert command[2] == "verify-quepaxa-history"
        assert json.loads(request) == pin["ready"]
        replayed.append(command[3])
        return {
            "version": 1,
            "envelope": envelope,
            **pin,
            "transfer": history_transfer(),
        }

    monkeypatch.setattr(retention, "native_report", native)
    keys = ["WAL", "payload"]
    code = retention.main(
        [
            str(args.inventory),
            "--directory-keyring",
            args.directory_keyring,
            "--require-key-descriptors",
            *[arg for key in keys for arg in ("--retiring-key", key)],
            *[
                arg
                for root in roots
                for arg in ("--directory-envelope-root", str(root))
            ],
        ]
    )
    report = json.loads(capsys.readouterr().out)
    assert code == 1, report
    assert replayed == roots
    audit = tmp_path / "audit.json"
    audit.write_text(json.dumps(report))
    now = datetime.now(UTC)
    plan = tmp_path / "plan.json"
    plan.write_text(
        json.dumps(
            {
                "version": 3,
                "require_audit_pins": True,
                "not_before": report["started_at"],
                "valid_until": (now + timedelta(minutes=5)).strftime(
                    "%Y-%m-%dT%H:%M:%SZ"
                ),
                "fleet_retiring_keys": keys,
                "scopes": [
                    {
                        "id": "voter",
                        "audit": "retained-backup-keys",
                        "key_dependency_version": 1,
                        "scope": {
                            "repository_roots": [],
                            "directory_envelope_roots": list(map(str, roots)),
                        },
                        "inventory": args.inventory.name,
                        "inventory_sha256": hashlib.sha256(
                            args.inventory.read_bytes()
                        ).hexdigest(),
                        "report": audit.name,
                        "report_sha256": hashlib.sha256(audit.read_bytes()).hexdigest(),
                        "retiring_keys": keys,
                        "retiring_archive_ciphers": [],
                    }
                ],
            }
        )
    )
    decision = fleet.reconcile(plan, lambda: now, dependency_manifest=True)
    assert decision["status"] == fleet.DEPENDENCY, decision
    manifest = decision["dependency_manifest"]
    resources = manifest["scopes"][0]["resources"]
    for row in resources:
        assert row["directory_policy"] == {
            "index_format": "primary",
            "required_wal_cipher": "aes256-gcm",
        }
    for key in keys:
        refs = [
            resources[use["resource_index"]]["resource"]["ref"]
            for entry in manifest["key_index"]
            if entry["key_reference"] == key
            for use in entry["resources"]
        ]
        assert sorted(refs) == sorted(copy["ref"] for copy in copies)


@pytest.mark.parametrize("published", [False, True])
@pytest.mark.parametrize(
    "change",
    [
        "extra_ref",
        "nested_blob",
        "replace_refs",
        "shared_blob",
        "public_blob",
        "linked_blob",
    ],
)
def test_native_stage_checks_roster_through_final_validation(
    tmp_path, published, change
):
    from recovery.staging import NativeStage

    root = tmp_path / "stage"

    def populate(stage):
        stage.metadata(stage.refs / "daily", b"approved")
        return stage.metadata(Path("blobs/sha256/object"), b"archive")

    if published:
        first = NativeStage(root, "plan", False, None)
        with first.locked():
            populate(first)
            first.publish(lambda: True)

    stage = NativeStage(root, "plan", False, None, verify_published=published)
    with stage.locked():
        blob = populate(stage)
        refs = root / stage.refs
        if change == "shared_blob":
            os.link(blob, tmp_path / "alias")
        elif change == "public_blob":
            blob.chmod(0o644)
        elif change == "linked_blob":
            outside = tmp_path / "object"
            blob.rename(outside)
            blob.symlink_to(outside)

        def validate():
            if change == "extra_ref":
                (refs / "other").write_bytes(b"unapproved")
            elif change == "nested_blob":
                (blob.parent / "unexpected").write_bytes(b"unapproved")
            elif change == "replace_refs":
                refs.rename(tmp_path / "prior")
                refs.mkdir(mode=0o700)
            return True

        with pytest.raises(
            ValueError,
            match="staging directory changed|shared staged file|unsafe staging path",
        ):
            stage.publish(validate)
        if not published:
            assert not (root / "refs").exists()
            assert stage.marker.is_dir()


@pytest.mark.parametrize("lite", [False, True])
def test_standalone_inventory_binds_workflow_roles_to_session(lite):
    root = "/mount/native"
    owner = "antfly/data-sessions/v1/" + "a1" * 16
    roles = {
        "api-restore-jobs": "restore",
        "api-research-jobs": "research",
        "incoming-graph-routes": "incoming_graph",
    }
    if not lite:
        roles.update({"api-repair-jobs": "repair", "api-transaction-sessions": None})
    copies = [
        dict(
            ref=name,
            path=f"{root}/{name}/directory.key",
            format="directory_key",
            owner=hashlib.sha256(
                f"antfly/api-workflow/v1/{role}/{owner}".encode()
            ).hexdigest()
            if role
            else owner,
            sha256=hashlib.sha256(name.encode()).hexdigest(),
        )
        for name, role in roles.items()
    ]
    roster = dict(root=root, session_owner=owner, lite=lite)
    document = dict(version=1, standalone_workflows=[roster], copies=copies)
    for parse in (retention.inventory, fleet.local_inventory):
        assert parse(json.dumps(document)) == copies
        with pytest.raises(ValueError, match="requires key descriptors"):
            parse(json.dumps(document), key_descriptors=False)
        for invalid in (
            dict(standalone_workflows=[]),
            dict(standalone_workflows=[roster, roster]),
            dict(standalone_workflows=[dict(roster, lite=1)]),
            dict(standalone_workflows=[dict(roster, session_owner=owner[:-1] + "2")]),
            dict(copies=copies[1:]),
            dict(copies=[*copies, dict(copies[0], ref="duplicate")]),
            dict(copies=[dict(copies[0], owner=copies[1]["owner"]), *copies[1:]]),
        ):
            with pytest.raises(ValueError, match="standalone workflow"):
                parse(json.dumps(document | invalid))


@pytest.mark.parametrize("metadata", [False, True])
def test_standby_auth_seed_retirement(tmp_path, monkeypatch, metadata):
    fmt = "metadata_seed" if metadata else "auth_seed"
    validated = "metadata_validated" if metadata else "credentials_validated"
    seed = tmp_path / ("standalone-metadata.afe" if metadata else "auth-seed.afe")
    seed.write_bytes(b"encrypted")
    ring = tmp_path / "keyring"
    ring.write_bytes(b"keyring")
    item = dict(
        ref="ha",
        format=fmt,
        path=seed.name,
        generation="ha-1",
        sha256=hashlib.sha256(seed.read_bytes()).hexdigest(),
    )

    def inventory(row):
        return retention.inventory(json.dumps({"version": 1, "copies": [row]}))

    assert inventory(item) == [item]
    for invalid in (None, "", "x\x00y"):
        with pytest.raises(ValueError):
            inventory(dict(item, generation=invalid))
    args = SimpleNamespace(
        inventory=tmp_path / "inventory",
        timeout=5,
        antfly="antfly",
        auth_seed_keyring=tmp_path / "auth" if metadata else ring,
        retiring_keys={"seed-key"},
        max_input_bytes=9,
    )
    if metadata:
        monkeypatch.delenv("ANTFLY_STANDALONE_METADATA_KEYRING", raising=False)
        assert (
            retention.verify(item, args, {})["reason"]
            == "missing_recovery_configuration"
        )
        monkeypatch.setenv("ANTFLY_STANDALONE_METADATA_KEYRING", str(ring))
    dependency = dict(
        version=1,
        revision=1,
        key_reference="seed-key",
        key_version=None,
        cipher="aes256-gcm",
        role="backup_stream",
        recovery="restore_and_read",
        scope="antfly/standby/metadata-seed/v1"
        if metadata
        else "antfly/standby/auth-seed/v1",
        member=hashlib.sha256(b"ha-1").hexdigest(),
    )
    proof = dict(
        format=fmt,
        generation="ha-1",
        size_bytes=9,
        payload_bytes=0 if metadata else 3,
        extra_secret_field="must-not-survive",
        stream_id="aa" * 16,
        sha256=item["sha256"],
        cipher="aes256-gcm",
        envelope_cipher="aes256-gcm",
        wrapping_key_id="seed-key",
        key_dependency=dependency,
    )

    proof[validated] = True
    if metadata:
        proof["manifest_bytes"] = 8
        proof["checkpoint_sha256"] = hashlib.sha256(b"AFMCHK01").hexdigest()

    def verify(command, timeout):
        assert command == [
            "antfly",
            "storage",
            "verify-metadata-seed" if metadata else "verify-auth-seed",
            seed,
            "ha-1",
            str(ring) if metadata else ring,
            "--max-input-bytes",
            "9",
        ]
        return proof

    monkeypatch.setattr(retention, "native_report", verify)
    sources = {}
    row = retention.verify(item, args, sources)
    assert row["status"] == "requires_key", row
    assert "must-not-survive" not in json.dumps(row)
    assert str(ring) not in json.dumps(row)
    if metadata:
        assert row["manifest_bytes"] == 8 and row["payload_bytes"] == 0
        assert row["checkpoint_sha256"] == proof["checkpoint_sha256"]
        for field, bad in (
            ("checkpoint_sha256", item["sha256"]),
            ("checkpoint_sha256", "0" * 64),
            ("checkpoint_sha256", None),
            ("manifest_bytes", True),
            ("manifest_bytes", 9),
            ("payload_bytes", -1),
            ("payload_bytes", 1),
        ):
            with monkeypatch.context() as patch:
                patch.setitem(proof, field, bad)
                assert retention.verify(item, args, {})["status"] == "unverified", field
        for field in ("manifest_bytes", "checkpoint_sha256"):
            with monkeypatch.context() as patch:
                patch.delitem(proof, field)
                assert retention.verify(item, args, {})["status"] == "unverified"
    assert {path for path, _ in sources["ha"]} == {seed, ring}
    args.retiring_keys = {"other"}
    assert retention.verify(item, args, {})["status"] == "verified_other_key"
    args.retiring_archive_ciphers = ["aes256-gcm"]
    assert retention.verify(item, args, {})["status"] == "uses_retiring_archive_cipher"
    for field, bad in (
        ("generation", "ha-2"),
        ("size_bytes", 7),
        ("payload_bytes", True),
        (validated, 1),
        (validated, False),
        ("sha256", "aa" * 32),
        ("format", "afe"),
        ("cipher", "unknown"),
        ("key_dependency", dict(dependency, member="ab" * 32)),
        ("key_dependency", dict(dependency, role="file")),
        (
            "key_dependency",
            dict(
                dependency,
                scope="antfly/standby/auth-seed/v1"
                if metadata
                else "antfly/standby/metadata-seed/v1",
            ),
        ),
    ):
        with monkeypatch.context() as patch:
            patch.setitem(proof, field, bad)
            assert retention.verify(item, args, {})["status"] == "unverified", field
    with monkeypatch.context() as patch:
        patch.delitem(proof, validated)
        assert retention.verify(item, args, {})["status"] == "unverified"
    del proof["key_dependency"]
    assert retention.verify(item, args, {})["status"] == "unverified"


def test_auth_enrollment_binds_owner_to_mounted_generation(tmp_path):
    import zlib
    from recovery.evidence import data_root_id

    root = tmp_path.resolve() / "custom"
    root.mkdir()
    incarnation = bytes(range(16))
    prefix = b"AFROOTI1" + (1).to_bytes(4, "little") + incarnation
    encoded = prefix + zlib.crc32(prefix).to_bytes(4, "little")
    identity = root / "root_identity.checkpoint"
    identity.write_bytes(encoded)
    owner = "antfly/auth-store/v1/" + data_root_id(encoded).hex()
    item = dict(
        format="directory_key",
        ref="account",
        path=str(root / "directory.key"),
        sha256="ac" * 32,
        owner=owner,
    )
    raw = json.dumps(dict(version=1, copies=[item]))
    pins = {}
    assert retention.inventory(raw, key_descriptors=True, mount_pins=pins) == [item]
    assert {identity, root, root.parent} <= pins.keys()
    snapshot = fleet.SnapshotPaths()
    snapshot.register(tmp_path, item, {})
    assert snapshot.payloads[identity] == hashlib.sha256(encoded).hexdigest()
    for parse in (retention.inventory, fleet.local_inventory):
        with pytest.raises(ValueError):
            parse(raw, key_descriptors=False)
        for bad in (
            "antfly/auth-store/v1/" + "00" * 16,
            "antfly/auth-store/v1/" + "AB" * 16,
            owner + "0",
        ):
            with pytest.raises(ValueError):
                parse(raw.replace(owner, bad), key_descriptors=True)
    with pytest.raises(ValueError, match="data root checkpoint"):
        retention.inventory(raw.replace(incarnation.hex(), "ab" * 16), mount_pins={})
    (root / ".antfly-generation-publication-v2").touch()
    with pytest.raises(ValueError, match="pending auth directory publication"):
        retention.inventory(raw, mount_pins={})
