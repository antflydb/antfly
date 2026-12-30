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
import json
import os
import re
import secrets
import subprocess
from datetime import UTC, datetime, timedelta
from pathlib import Path
from types import SimpleNamespace

import pytest
import verify_key_retirement_evidence as retirement
import verify_retained_backup_keys as local
from recovery import retained_dependencies as retained_model
from recovery import drills
from recovery.evidence import RecoveryReceiptIndex
from recovery.key_dependency import (
    DIRECTORY_PHYSICAL_ONLY,
    DIRECTORY_REPORTS,
    RETAINED_FORMATS,
    EnvelopeDependency,
    KeyDependency,
    RetainedDependencies,
    require_descriptors,
)

STREAM = "ab" * 16


def test_key_only_audit_cannot_clear_cipher_retirement():
    from recovery.retirement_targets import RetirementTargets

    keys = RetirementTargets(["old"])
    dependencies = RetainedDependencies((KeyDependency("afe", None, "new"),), None)
    assert dependencies.local_verdict("afe", keys, [])["status"] == "verified_other_key"
    verdict = dependencies.local_verdict("afe", keys, ["aes256-gcm"])
    assert verdict["status"] == "unverified"
    assert verdict["reason"] == "archive_cipher_unverified"
    # Positive dependency evidence always blocks retirement.
    assert (
        dependencies.local_verdict("afe", RetirementTargets(["new"]), ["aes256-gcm"])[
            "status"
        ]
        == "requires_key"
    )


@pytest.mark.parametrize("scope", sorted(RETAINED_FORMATS))
def test_legacy_manifest_recovery_requirement_is_not_a_receipt(scope):
    record = KeyDependency(scope, None, "local").manifest_record()
    expected = {
        "afe": "restore_and_read",
        "managed_afe": "restore_and_read",
        "native_primary_afe": "restore_and_read",
        "native_repository": "restore_and_read",
        "lake_cache_key": "disposable",
    }
    assert record["recovery"] == expected.get(scope, "cold_reopen_and_read")
    assert record["envelope"] is None
    assert record["key_version"] is None
    assert record["ciphers"] == []


def test_native_primary_recovery_requires_both_restore_and_reopen():
    archive = KeyDependency("native_primary_afe", "archive", "shared")
    primary = KeyDependency("native_primary_afe", "primary", "shared", member=1)
    assert archive.recovery == "restore_and_read"
    assert primary.recovery == "cold_reopen_and_read"
    assert archive.recovery_checks == primary.recovery_checks


def test_manifest_receipts_require_one_match_by_location_and_digest():
    index = RecoveryReceiptIndex()
    source = {"ref": "daily"}
    row = {"resource": dict(source, format="aflite"), "sha256": "ab" * 32}
    index.register(row)
    with pytest.raises(ValueError, match="duplicate backup_recovery manifest resource"):
        index.register(row)
    proof = ("backup_recovery", "ff" * 32, "2026-12-15T01:02:03Z")
    for location, digest in (({"ref": "offline"}, row["sha256"]), (source, "cd" * 32)):
        with pytest.raises(
            ValueError, match="differs from backup_recovery manifest resource"
        ):
            index.backup(location, digest, *proof)
        assert "backup_recovery" not in row
    index.backup(source, row["sha256"], *proof)
    index.require_complete("backup_recovery")
    with pytest.raises(
        ValueError, match="differs from backup_recovery manifest resource"
    ):
        index.backup(source, row["sha256"], *proof)


def test_unlinked_revision_blocks_only_the_requested_backup_drill():
    index = RecoveryReceiptIndex()
    index.register({"resource": {"mirror_ref": "absent"}, "sha256": "ab" * 32})
    index.require_complete("voter_recovery")
    with pytest.raises(ValueError, match="unverified backup_recovery"):
        index.require_complete("backup_recovery")


def test_azure_revision_requires_a_distinct_matching_mirror_receipt():
    digest = "ab" * 32
    proof = ("backup_recovery", "ff" * 32, "2026-12-15T01:02:03Z")
    for fault in ("missing", "duplicate", "digest", None):
        index = RecoveryReceiptIndex()
        mirrors = []
        revisions = []
        for ref in ("daily", "offline"):
            mirror = {"resource": {"ref": ref, "format": "aflite"}, "sha256": digest}
            revision = {
                "resource": {
                    "mirror_ref": "daily" if fault == "duplicate" else ref,
                    "revision": ref,
                },
                "sha256": "cd" * 32 if fault == "digest" else digest,
            }
            index.register(revision)
            index.register(mirror)
            mirrors.append(mirror)
            revisions.append(revision)
        if fault in ("duplicate", "digest"):
            with pytest.raises(ValueError, match="distinct matching restore"):
                index.backup({"ref": "daily"}, digest, *proof)
            assert all("backup_recovery" not in r for r in mirrors + revisions)
            continue
        index.backup({"ref": "daily"}, digest, *proof)
        assert revisions[0]["backup_recovery"] == mirrors[0]["backup_recovery"]
        assert "backup_recovery" not in revisions[1]
        if fault == "missing":
            with pytest.raises(ValueError, match="unverified backup_recovery"):
                index.require_complete("backup_recovery")
            continue
        index.backup({"ref": "offline"}, digest, *proof, lite_scan={"documents": 2})
        index.require_complete("backup_recovery")
        assert revisions[1]["backup_recovery"]["lite_restore"] == {"documents": 2}
        assert "lite_restore" not in revisions[0]["backup_recovery"]


def test_recovery_receipts_cannot_cross_formats_or_drill_types():
    index = RecoveryReceiptIndex()
    digest = "ab" * 32
    report = "cd" * 32
    root = {"resource": {"ref": "ledger", "format": "pgwire_spool"}, "sha256": digest}
    index.register(root)
    index.require_complete("backup_recovery")
    receipt = {
        "ref": "ledger",
        "recovered_at": "2026-12-15T01:02:03Z",
        "verification": {"sha256": digest, "format": "artifact_root"},
    }
    with pytest.raises(ValueError, match="differs from artifact format"):
        index.artifact(receipt, report)
    with pytest.raises(ValueError, match="differs from voter_recovery"):
        index.retained({"ref": "ledger", "expected_sha256": digest})
    with pytest.raises(ValueError, match="unverified artifact_recovery"):
        index.require_complete("artifact_recovery")
    assert "artifact_recovery" not in root and "directory_use" not in root
    receipt["verification"]["format"] = "pgwire_spool"
    index.artifact(receipt, report)
    index.require_complete("artifact_recovery")
    assert root["artifact_recovery"]["report_sha256"] == report


def envelope(**change):
    return {
        "version": 1,
        "role": "backup_stream",
        "scope": "antfly/backup-stream-key/v1",
        "member": STREAM,
        "revision": 1,
        "key_reference": "historical-9",
        "key_version": None,
        "cipher": "aes256-gcm",
        "recovery": "restore_and_read",
        **change,
    }


@pytest.mark.parametrize("pins", [None, False, 0, {}, "", [None], [{"pins": 0}]])
def test_checkpoint_inventory_fails_closed_on_key_only_audits(pins):
    from recovery.retained_inventory import inventory

    row = dict(
        ref="checkpoint",
        path="directory.key",
        owner="node",
        format="directory_key",
        sha256="aa" * 32,
        wrapping_key_id="current",
        pinned_checkpoints=pins,
    )
    with pytest.raises(ValueError, match="pinned checkpoint"):
        inventory(json.dumps(dict(version=1, copies=[row])))
    with pytest.raises(ValueError, match="pinned checkpoint"):
        EnvelopeDependency.retained_directory_policy(row)
    with pytest.raises(ValueError, match="pinned checkpoint"):
        retained_model.retained_dependencies(row, False)
    with pytest.raises(ValueError, match="pinned checkpoint"):
        require_descriptors(row)


def test_no_checkpoint_pins_is_a_directory_only_receipt_claim():
    row = dict(index_format="primary", required_wal_cipher="aes256-gcm")
    EnvelopeDependency.check_replica_policy(row, "detached")
    row["pinned_checkpoints"] = []
    EnvelopeDependency.check_replica_policy(row, "detached")
    with pytest.raises(ValueError, match="pinned checkpoint"):
        require_descriptors(dict(archive(), pinned_checkpoints=[]))


def archive():
    return dict(
        format="afe",
        payload_format="embedded",
        size_bytes=7,
        stream_id=STREAM,
        cipher="aes256-gcm",
        envelope_cipher="aes256-gcm",
        wrapping_key_id="historical-9",
        key_dependency=envelope(),
        sha256=hashlib.sha256(b"archive").hexdigest(),
    )


@pytest.mark.parametrize(
    "change",
    [
        {"version": True},
        {"version": 2},
        {"version": 1.0},
        {"revision": True},
        {"revision": 2},
        {"scope": "antfly/directory-primary-key/v1"},
        {"member": "cd" * 16},
        {"key_reference": "successor"},
        {"key_version": "9"},
        {"role": "directory"},
        {"recovery": "disposable"},
        {"cipher": "unsupported"},
        {"unexpected": False},
    ],
)
def test_conflicting_native_archive_claim_blocks_local_cloud_and_restore(change):
    row = archive()
    row["key_dependency"].update(change)
    with pytest.raises(ValueError):
        retained_model.retained_dependencies(row, False)
    with pytest.raises(ValueError):
        retained_model.s3_dependencies(
            dict(row, object_id=STREAM, version_id="1", kms_key_arn="provider"), False
        )

    def cli(*args):
        return subprocess.CompletedProcess(args, 0, stdout=json.dumps(row))

    with pytest.raises(drills.VerificationError):
        drills.verify_recovery_archive(cli, "copy", "ring", 7, row["sha256"])


@pytest.mark.parametrize("digest", ["0" * 64, hashlib.sha256(b"").hexdigest()])
def test_empty_pins_cannot_identify_archives_or_restore_checks(digest):
    from recovery.archives import lite_probe_digest, validate_managed_probe

    def cli(*args):
        row = dict(archive(), sha256=digest)
        return subprocess.CompletedProcess(args, 0, stdout=json.dumps(row))

    retained = archive()
    del retained["sha256"]
    with pytest.raises(ValueError):
        retained_model.retained_dependencies(
            dict(retained, expected_sha256=digest), False
        )
    with pytest.raises(ValueError):
        retained_model.s3_dependencies(
            dict(
                retained,
                object_id=STREAM,
                version_id="1",
                sha256=digest,
                kms_key_arn="provider",
            ),
            False,
        )
    with pytest.raises(drills.VerificationError):
        drills.verify_recovery_archive(cli, "copy", "ring", 7, digest)
    with pytest.raises(drills.VerificationError):
        drills.lite_restore_evidence({}, digest)
    with pytest.raises(ValueError):
        lite_probe_digest("canary", digest)
    with pytest.raises(ValueError):
        validate_managed_probe({"probe_count": 1, "managed_checks_sha256": digest})


def test_new_recovery_requires_an_authenticated_stream_dependency():
    row = archive()

    def cli(*args):
        return subprocess.CompletedProcess(args, 0, stdout=json.dumps(row))

    assert drills.verify_recovery_archive(cli, "copy", "ring", 7, row["sha256"]) == row
    del row["key_dependency"]
    with pytest.raises(drills.VerificationError, match="archive dependency"):
        drills.verify_recovery_archive(cli, "copy", "ring", 7, row["sha256"])


@pytest.mark.parametrize(
    "field",
    [
        "restore_spools",
        "quepaxa_generation",
        "quepaxa_history",
        "quepaxa_package_sha256",
        "quepaxa_transfer",
        "transfer_scope",
        "payload_key_id",
        "witness_key_id",
        "primary_key_id",
        "frozen_key_id",
        "transfer_dependencies",
        "transfer_materialization",
        "transfer_ciphers",
    ],
)
def test_nested_dependency_fields_must_have_an_owning_decoder(field):
    row = archive()
    row[field] = "retained"

    def cli(*args):
        return subprocess.CompletedProcess(args, 0, stdout=json.dumps(row))

    with pytest.raises(drills.VerificationError, match="archive dependency"):
        drills.verify_recovery_archive(cli, "copy", "ring", 7, row["sha256"])
    with pytest.raises(ValueError, match="unexpected"):
        require_descriptors(row)
    with pytest.raises(ValueError, match="unexpected"):
        retained_model.retained_dependencies(row, False)
    with pytest.raises(ValueError, match="unexpected"):
        retained_model.s3_dependencies(
            dict(row, object_id=STREAM, version_id="1", kms_key_arn="provider"), False
        )


def native_repository():
    catalog = archive()
    del catalog["format"]
    catalog.update(
        path="catalog.afe",
        role="catalog",
        archive_cipher=catalog.pop("cipher"),
        content_sha256=catalog.pop("sha256"),
    )
    shard = dict(
        catalog,
        path="shard-42.afe",
        role="encrypted_shard",
        stream_id="cd" * 16,
        key_dependency=envelope(member="cd" * 16),
        content_sha256="ef" * 32,
    )
    return dict(
        format="native_repository",
        wrappers=[catalog, shard],
        verified_object_count=2,
    )


@pytest.mark.parametrize(
    "index,change",
    [
        (0, dict(path="shard-42.afe", role="encrypted_shard")),
        (0, dict(path="shard-43.afe", role="encrypted_shard")),
        (1, dict(path="catalog.afe", role="catalog")),
        (1, dict(path="shard-042.afe")),
        (1, dict(path="shard-18446744073709551616.afe")),
        (0, dict(role="encrypted_shard")),
        (0, dict(content_sha256="ef" * 32)),
        (0, dict(content_sha256=hashlib.sha256(b"").hexdigest())),
        (0, dict(stream_id="cd" * 16, key_dependency=envelope(member="cd" * 16))),
    ],
)
@pytest.mark.parametrize("pinned", [False, True])
def test_repository_member_reconciliation_blocks_key_retirement(index, change, pinned):
    repository = native_repository()
    args = SimpleNamespace(require_key_descriptors=pinned, retiring_keys={"old"})
    assert (
        local.retirement_result(args, repository, repository)["status"]
        == "verified_other_key"
    )
    repository["wrappers"][index].update(change)
    with pytest.raises(ValueError):
        require_descriptors(repository)
    assert (
        local.retirement_result(args, repository, repository)["status"] == "unverified"
    )


@pytest.mark.parametrize("missing", [0, 1])
def test_repository_optional_descriptors_are_all_or_none(missing):
    repository = native_repository()
    del repository["wrappers"][missing]["key_dependency"]
    with pytest.raises(ValueError):
        retained_model.retained_dependencies(repository, False)

    del repository["wrappers"][1 - missing]["key_dependency"]
    components = retained_model.retained_dependencies(repository, False).components
    assert [(c.role, c.member, c.envelope) for c in components] == [
        ("catalog", "catalog.afe", None),
        ("encrypted_shard", "shard-42.afe", None),
    ]
    with pytest.raises(ValueError):
        require_descriptors(repository)


@pytest.mark.parametrize("count", [0, 1, 2.0, True, 3])
def test_repository_descriptors_require_a_complete_cut(count):
    repository = native_repository()
    repository["verified_object_count"] = count
    if count in (0, 1):
        repository["wrappers"] = repository["wrappers"][: int(count)]
    with pytest.raises(ValueError):
        require_descriptors(repository)


def test_versioned_archive_lifecycle_separates_provider_versions_and_payload_cipher():
    row = archive()
    archive_key, kms = retained_model.s3_dependencies(
        dict(row, object_id=STREAM, version_id="99", kms_key_arn="provider"), True
    ).components
    assert isinstance(archive_key, KeyDependency)
    assert archive_key.envelope == EnvelopeDependency(**envelope())
    assert archive_key.envelope.key_version is None
    assert kms.member == "99" and kms.envelope is None
    assert archive_key.ciphers == {"aes256-gcm"}
    assert drills.lite_archive_evidence(row)["key_dependency"] == envelope()
    repository = native_repository()
    require_descriptors(repository)
    dependency, shard = retained_model.retained_dependencies(
        repository, True
    ).components
    assert shard.envelope.member == "cd" * 16
    assert dependency.envelope == archive_key.envelope
    assert dependency.member == "catalog.afe" and dependency.role == "catalog"
    del repository["wrappers"][0]["key_dependency"]
    with pytest.raises(ValueError, match="missing required"):
        require_descriptors(repository)


def test_cannot_strip_or_replace_descriptor_with_null_under_version_pin(
    tmp_path, monkeypatch, capsys
):
    row = archive()

    def cli(command, **kwargs):
        return subprocess.CompletedProcess(command, 0, stdout=json.dumps(row))

    monkeypatch.setattr("recovery.native._bounded_report", cli)
    # Executable identity is pinned before the mocked subprocess is reached.
    binary = tmp_path / "antfly"
    binary.touch()
    monkeypatch.setenv("PATH", "")
    inventory = tmp_path / "inventory"
    (tmp_path / "file.afe").write_bytes(b"archive")
    ring = tmp_path / "ring"
    ring.write_text("{}")
    inventory.write_text(
        json.dumps(
            dict(
                version=1,
                copies=[
                    dict(ref="a", format="afe", path="file.afe", sha256=row["sha256"])
                ],
            )
        )
    )
    args = [
        str(inventory),
        "--antfly",
        str(binary),
        "--archive-keyring",
        str(ring),
        "--retiring-key",
        "historical-9",
    ]

    def verify(code, *flags):
        assert local.main([*args, *flags]) == code
        return json.loads(capsys.readouterr().out)["copies"][0]

    result = verify(1, "--require-key-descriptors")
    assert result["key_dependency"] == envelope()
    assert result["status"] == "requires_key"
    row["key_dependency"] = None
    assert verify(2)["status"] == "unverified"
    del row["key_dependency"]
    assert verify(2, "--require-key-descriptors")["status"] == "unverified"
    assert "key_dependency" not in verify(1)


def test_descriptor_owner_and_scope_are_bound_even_without_cipher_retirement():
    for fmt in DIRECTORY_REPORTS:
        row = dict(
            format=fmt,
            wrapping_key_id="historical-9",
            envelope_cipher="aes256-gcm",
            key_dependency=envelope(
                scope="antfly/directory-primary-key/v1",
                member="node",
                role="directory",
                recovery="cold_reopen_and_read",
            ),
        )
        if fmt in ("directory_primary_checkpoint", "directory_index_checkpoint"):
            with pytest.raises(ValueError, match="manifest"):
                require_descriptors(row)
            row.update(manifest_sha256="01" * 32, run_cipher_counts={"aes256-gcm": 0})
            with pytest.raises(ValueError, match="run inventory"):
                require_descriptors(row)
            row["run_ids"] = []
        require_descriptors(row)
        assert EnvelopeDependency.read(row, fmt, owner="node").member == "node"
        with pytest.raises(ValueError):
            EnvelopeDependency.read(row, fmt, owner="other")
    row["key_dependency"].update(
        role="root_envelope",
        scope="antfly/artifact-store/root/v1",
        member="antfly/filesystem-objects/root/v1",
    )
    assert EnvelopeDependency.read(row, "artifact_root").role == "root_envelope"
    with pytest.raises(ValueError):
        EnvelopeDependency.read(row, "pgwire_spool")
    row["key_dependency"].update(
        role="cache_envelope",
        scope="antfly/lake-range-cache/v1",
        member="cache",
        recovery="disposable",
    )
    row["owner"] = "cache"
    assert EnvelopeDependency.read(row, "lake_cache_key").recovery == "disposable"


@pytest.mark.parametrize(
    "change", ["binary", "keyring", "segment", "late_wal", "control"]
)
def test_index_probe_rechecks_full_generation(tmp_path, monkeypatch, change):
    from recovery import encrypted_indexes as indexes

    primary = tmp_path / "primary"
    posting = primary / "indexes/dense/posting-segments"
    posting.mkdir(parents=True)
    files = {
        "binary": tmp_path / "antfly",
        "keyring": tmp_path / "ring",
        "control": posting / "CURRENT",
        "segment": posting / "segment-1.afps",
    }
    for path in files.values():
        path.write_bytes(b"original")

    def probe(*args):
        if args[5] == "index-control":
            return dict(
                kind="hbc_posting",
                control_cipher="aes256-gcm",
                segments=[dict(generation=1, admission_checksum=17)],
                sealed_extents=[],
                active_extent=dict(generation=2, committed_bytes=0),
            )
        if change == "late_wal":
            (posting / "wal-2.afpw").touch()
        else:
            target = files[change]
            other = tmp_path / "replacement"
            other.write_bytes(target.read_bytes())
            other.replace(target)
        return dict(
            kind="hbc_posting_segment",
            index_cipher="aes256-gcm",
            artifact_id=1,
            admission_checksum=17,
        )

    monkeypatch.setattr(indexes, "_verify_index_file", probe)
    with pytest.raises(ValueError, match="index recovery inputs changed"):
        indexes.verify_dense_postings(
            files["binary"], primary, "owner", files["keyring"], "dense"
        )


@pytest.mark.parametrize("extra", [{}, {"checkpoint_prefix": 32}])
def test_index_frame_probe_verifies_owner_without_proving_recovery(extra):
    fmt = "directory_index_wal_frames"
    row = dict(
        format=fmt,
        wrapping_key_id="historical-9",
        envelope_cipher="aes256-gcm",
        key_dependency=envelope(
            scope="antfly/directory-primary-key/v1",
            member="node",
            role="directory",
            recovery="cold_reopen_and_read",
        ),
    )
    row.update(extra)
    probe = EnvelopeDependency.index_probe
    assert probe(row, owner="node", expected_format=fmt).member == "node"
    with pytest.raises(ValueError, match="unregistered"):
        require_descriptors(row)
    with pytest.raises(ValueError):
        probe(row, owner="peer", expected_format=fmt)
    with pytest.raises(ValueError, match="unexpected"):
        probe(row, owner="node", expected_format="directory_index_wal")
    with pytest.raises(ValueError, match="committed"):
        probe(dict(row, committed_bytes=128), owner="node", expected_format=fmt)
    del row["key_dependency"]
    with pytest.raises(ValueError, match="missing"):
        probe(row, owner="node", expected_format=fmt)


def test_zig_inventory_writers_and_python_directory_formats_stay_in_sync():
    root = Path(__file__).resolve().parents[1] / "zig/pkg"
    embedded = root / "antfly-embedded/src"
    # The versioned serializer owns wrapping_key_id. Adding a new retained
    # directory format also requires teaching the reader its envelope scope.
    writers = [
        embedded / "common/backup_files.zig",
        embedded / "common/directory_key.zig",
        root / "antfly/src/api/restore_spool.zig",
        embedded / "storage/db/managed_primary_transfer.zig",
    ]
    formats = set()
    for path in writers:
        text = path.read_text()
        formats.update(re.findall(r'"(directory_[a-z_]+)"', text))
        if path == embedded / "common/directory_key.zig":
            # The stopped verifier and the mounted journal use the same
            # typed receipt. Both must use the directory role.
            assert "Inventory.capture(alloc, view, encoded, &parent)" in text
            assert "self.dependency.writeReport(stream, .directory," in text
        else:
            assert ".reportJson(" in text
        assert ".wrapping_key_id =" not in text
    preflight = (embedded / "storage/lite/backup_preflight.zig").read_text()
    projections = re.findall(
        r"pub const (\w+Protection) = struct \{(.*?)\n\};", preflight, re.S
    )
    roles = {
        "FileProtection": "file",
        "ArchiveProtection": "backup_stream",
        "NativePrimaryProtection": "directory",
    }
    assert {name for name, _ in projections} == roles.keys()
    for name, body in projections:
        assert f".writeReport(writer, .{roles[name]}," in body
        assert "wrapping_key_id:" not in body
    assert formats == DIRECTORY_REPORTS | DIRECTORY_PHYSICAL_ONLY
    assert DIRECTORY_PHYSICAL_ONLY.isdisjoint(RETAINED_FORMATS)
    assert "result.reportJson(" in (root / "antfly/src/cmd/cli/backup.zig").read_text()
    assert (
        ".root_envelope,"
        in (root / "antfly/src/serverless/artifacts/root_audit.zig").read_text()
    )
    assert ".cache_envelope," in (embedded / "common/lake_cache_key.zig").read_text()


@pytest.mark.parametrize(
    "row",
    [
        {"found": False, "_id": "record", "_source": {"value": "marker"}},
        {"found": True, "_id": "other", "_source": {"value": "marker"}},
        {"found": True, "_id": "record", "_source": {"value": "marker", "extra": 1}},
    ],
)
def test_cold_read_binds_identity_and_complete_document(row):
    with pytest.raises(drills.VerificationError):
        drills.verify_lite_document(
            json.dumps(row), "record", drills.document_digest({"value": "marker"})
        )


@pytest.mark.skipif(
    not os.environ.get("ANTFLY_BIN"), reason="requires the packaged CLI"
)
def test_packaged_lite_recovery_with_independent_destination_key(tmp_path):
    cli = Path(os.environ["ANTFLY_BIN"]).resolve()
    archive = tmp_path / "retained.afe"
    source = tmp_path / "original.aflite"
    for name in ("writer", "archive", "reader"):
        ring = tmp_path / name
        ring.touch(mode=0o600)
        ring.write_text(
            json.dumps(
                dict(active=name, keys=[dict(id=name, key=secrets.token_hex(32))])
            )
        )
    canary = {"value": "cold", "nested": {"order": [2, 1]}}
    batch = tmp_path / "batch.json"
    batch.write_text(json.dumps({"inserts": {"record": canary}}))
    for command in (
        ("init", source),
        ("batch", source, "--file", batch),
        ("backup", source, "--out", archive, "--keyring", tmp_path / "archive"),
    ):
        subprocess.run(
            [cli, "lite", "--file-keyring", tmp_path / "writer", *command],
            check=True,
            capture_output=True,
        )
    source.unlink()
    (tmp_path / "writer").unlink()
    args = SimpleNamespace(
        antfly=cli,
        timeout_seconds=30,
        archive_size=archive.stat().st_size,
        archive_sha256=hashlib.sha256(archive.read_bytes()).hexdigest(),
        document_key="record",
        document_sha256=drills.document_digest(canary),
    )
    archive_ring, reader_ring, observed = drills.recovery_keyrings(
        tmp_path / "archive", tmp_path / "reader"
    )
    evidence = drills.restore_lite_archive(
        args, tmp_path, archive, archive_ring, reader_ring, observed
    )
    assert local.recovery_generation(archive) in observed
    assert local.current_generations(observed)
    assert evidence["archive"]["wrapping_key_id"] == "archive"
    proof = evidence["lite_restore"]["file_protection"]
    assert proof["wrapping_key_id"] == "reader"
    assert proof["documents"] == 1
    assert (
        proof["sha256"]
        == hashlib.sha256((tmp_path / "recovered.aflite").read_bytes()).hexdigest()
    )
    # Replacing the inspected file invalidates the observation even when
    # the replacement has the same ciphertext and size.
    destination = tmp_path / "recovered.aflite"
    replacement = tmp_path / "copy.aflite"
    replacement.write_bytes(destination.read_bytes())
    replacement.replace(destination)
    assert not local.current_generations(observed)


@pytest.mark.skipif(
    not os.environ.get("ANTFLY_BIN"), reason="requires the packaged CLI"
)
def test_packaged_archive_and_lite_descriptors_match_manifest(tmp_path, capsys):
    cli = Path(os.environ["ANTFLY_BIN"]).resolve()
    db = tmp_path / "source.aflite"
    output = tmp_path / "backup.afe"
    ring = tmp_path / "ring.json"
    ring.touch(mode=0o600)
    ring.write_text(
        json.dumps(
            dict(active="test", keys=[dict(id="test", key=secrets.token_hex(32))])
        )
    )
    for command in (
        ("init", db),
        ("backup", db, "--out", output, "--keyring", ring, "--cipher", "aes256-gcm"),
    ):
        subprocess.run(
            [cli, "lite", "--file-keyring", ring, *command],
            check=True,
            capture_output=True,
        )
    projections = {}
    for path, credentials, kind in (
        (db, "--file-keyring", "file"),
        (output, "--keyring", "archive"),
    ):
        report = local.native_report(
            [
                cli,
                "--no-agent",
                "backup",
                "inspect",
                "--input",
                path,
                credentials,
                ring,
                "--staging-dir",
                tmp_path,
            ],
            30,
        )
        assert report["completeness"]["scan_complete"], report
        projection = report["source"][kind + "_protection"]
        if kind == "archive":
            assert (
                projection["ciphertext_sha256"]
                == hashlib.sha256(path.read_bytes()).hexdigest()
            )
            assert projection["ciphertext_size_bytes"] == path.stat().st_size
        dependency = EnvelopeDependency.read(
            projection,
            "aflite" if kind == "file" else "afe",
            required=True,
        )
        projections[kind] = dependency
        assert dependency.key_reference == "test"
        assert (
            dependency.member
            == projection["file_id" if kind == "file" else "stream_id"]
        )
    row = local.native_report(
        [cli, "backup", "verify", "--input", output, "--keyring", ring], 30
    )
    descriptor = EnvelopeDependency.read(row, "afe", required=True)
    assert row["wrapping_key_id"] == "test"
    assert descriptor.key_reference == "test" and descriptor.member == row["stream_id"]
    assert descriptor == projections["archive"]
    check_packaged_manifest(tmp_path, cli, ring, db, output, capsys, projections)


def check_packaged_manifest(tmp_path, cli, ring, db, output, capsys, projections):
    inventory = tmp_path / "inventory.json"
    copies = [
        dict(
            ref=fmt,
            format=fmt,
            path=path.name,
            sha256=hashlib.sha256(path.read_bytes()).hexdigest(),
        )
        for fmt, path in (("aflite", db), ("afe", output))
    ]
    inventory.write_text(json.dumps(dict(version=1, copies=copies)))
    report = tmp_path / "report.json"
    start = datetime.now(UTC) - timedelta(minutes=1)
    capsys.readouterr()
    code = local.main(
        [
            str(inventory),
            "--antfly",
            str(cli),
            "--staging-dir",
            str(tmp_path),
            "--file-keyring",
            str(ring),
            "--archive-keyring",
            str(ring),
            "--require-key-descriptors",
            "--retiring-key",
            "test",
        ]
    )
    audit = capsys.readouterr().out
    assert code == 1, audit
    report.write_text(audit)
    scope = dict(
        id="local",
        audit=retirement.LOCAL,
        scope=dict(repository_roots=[], directory_envelope_roots=[]),
        inventory=inventory.name,
        report=report.name,
        key_dependency_version=1,
        retained_roots={
            str(db): dict(kind="aflite", refs=["aflite"]),
            str(output): dict(kind="afe", refs=["afe"]),
        },
        inventory_sha256=hashlib.sha256(inventory.read_bytes()).hexdigest(),
        retiring_keys=["test"],
        retiring_archive_ciphers=[],
    )
    plan = tmp_path / "plan.json"
    plan.write_text(
        json.dumps(
            dict(
                version=3,
                not_before=start.strftime("%Y-%m-%dT%H:%M:%SZ"),
                valid_until=(datetime.now(UTC) + timedelta(minutes=1)).strftime(
                    "%Y-%m-%dT%H:%M:%SZ"
                ),
                fleet_retiring_keys=["test"],
                scopes=[scope],
            )
        )
    )
    code = retirement.main(["--dependency-manifest", str(plan)])
    result = json.loads(capsys.readouterr().out)
    assert code == 1 and result["status"] == retirement.DEPENDENCY, result
    manifest = result["dependency_manifest"]
    resources = manifest["scopes"][0]["resources"]
    assert manifest["key_index"] == [
        dict(
            key_reference="test",
            key_version=None,
            resources=[
                dict(scope_id="local", resource_index=i, component_indices=[0])
                for i in range(2)
            ],
        )
    ]
    assert len(resources) == 2
    by_ref = {r["resource"]["ref"]: r for r in resources}
    for row in json.loads(audit)["copies"]:
        resource = by_ref[row["ref"]]
        assert "backup_recovery" not in resource
        assert resource["sha256"] == row["expected_sha256"]
        (component,) = resource["components"]
        assert component["key_reference"] == "test"
        assert component["matched_retiring_keys"] == ["test"]
        assert component["envelope"] == row["key_dependency"]
        kind = {"aflite": "file", "afe": "archive"}[row["ref"]]
        assert EnvelopeDependency(**component["envelope"]) == projections[kind]


def cohort_snapshot():
    # Match the Zig retained cohort fixture, independently of the verifier.
    group = 12345
    base = "07" * 16 + "/group-12345/index-27"
    cut = base + "/term-8/donor-7"
    snapshot_member = hashlib.sha256(
        b"antfly/raft/snapshot/replica-cut/v1\0"
        + bytes.fromhex("1b000000000000000800000000000000")
        + b"local-consensus-wal"
    ).hexdigest()
    wrappers = []
    for role, scope, member in [
        ("snapshot", "raft/snapshot/file-key", snapshot_member),
        ("manifest", "data-raft/cohort-checkpoint", cut),
        ("projection", "data-raft/apply-snapshot", base),
        ("primary", "data-raft/cohort-primary", cut + "/" + "09" * 32),
    ]:
        key = role + "-key"
        row = dict(role=role, wrapping_key_id=key, cipher="aes256-gcm")
        if role != "manifest":
            row["envelope_cipher"] = "aes256-gcm"
        row["key_dependency"] = envelope(
            role="raft_" + role,
            scope="antfly/" + scope + "/v1",
            member=member,
            key_reference=key,
            cipher=row.get("envelope_cipher", row["cipher"]),
            recovery="cold_reopen_and_read",
        )
        wrappers.append(row)
    return dict(
        format="raft_cohort_snapshot",
        owner="local-consensus-wal",
        group=group,
        index=27,
        term=8,
        donor=7,
        cohort="09" * 32,
        scope="07" * 16,
        wrappers=wrappers,
    )


@pytest.mark.parametrize(
    "field,replacement",
    [
        ("owner", "other"),
        ("index", 28),
        ("term", 9),
        ("donor", 8),
        ("cohort", "0a" * 32),
        ("group", 12346),
        ("scope", "08" * 16),
    ],
)
def test_cohort_members_bound_to_pinned_snapshot(field, replacement):
    row = cohort_snapshot()
    require_descriptors(row)
    keys = retained_model.retained_dependencies(row, True)
    assert all(component.envelope is not None for component in keys.components)
    assert keys.ciphers == {"aes256-gcm"}
    row[field] = replacement
    with pytest.raises(ValueError):
        retained_model.retained_dependencies(row, False)


@pytest.mark.parametrize(
    "field,replacement",
    [
        ("role", "raft_manifest"),
        ("member", "other"),
        ("key_reference", "new"),
        ("scope", "antfly/raft/snapshot/file-key/v1"),
        ("cipher", "unsupported"),
        ("recovery", "disposable"),
    ],
)
def test_nested_descriptor_rejects_inconsistent_projection(field, replacement):
    row = cohort_snapshot()
    row["wrappers"][2]["key_dependency"][field] = replacement
    with pytest.raises(ValueError):
        retained_model.retained_dependencies(row, False)


@pytest.mark.parametrize(
    "field,wrong",
    [
        ("term", 9),
        ("index", 28),
        ("owner", "another"),
        ("wrapping_key_id", "other"),
        ("envelope_cipher", "unsupported"),
    ],
)
def test_ordinary_raft_snapshot_pins_outer_envelope_but_needs_transfer_audit(
    field, wrong
):
    cohort = cohort_snapshot()
    row = dict(
        cohort["wrappers"][0],
        format="raft_snapshot",
        owner=cohort["owner"],
        term=cohort["term"],
        index=cohort["index"],
    )
    del row["role"]
    require_descriptors(row)
    observed = retained_model.retained_dependencies(row, True)
    assert observed.cipher_scope_complete is False
    assert observed.components[0].envelope.role == "raft_snapshot"
    with pytest.raises(ValueError):
        retained_model.retained_dependencies({**row, field: wrong}, False)
    del row["key_dependency"]
    with pytest.raises(ValueError):
        require_descriptors(row)


def physical_fixture(ordinary=False, relational=False):
    snapshot = cohort_snapshot()
    cut = {name: snapshot[name] for name in ("index", "term", "donor")}
    path = "snapshots/state-27-8.snap"
    desc = dict(
        group=snapshot["group"],
        wal_owner=snapshot["owner"],
        apply_scope="11" * 16,
        scope=snapshot["scope"],
        cohort=snapshot["cohort"],
        snapshots=[dict(path=path, cut=cut)],
    )
    wrappers = [dict(row, path=path) for row in snapshot["wrappers"]]
    root = "antfly/data-raft/apply/v1/" + "11" * 16
    for role, owner, member in [
        ("consensus_wal", snapshot["owner"], "raft-log/state-wal"),
        ("apply_sentinel", root + "/root", "managed-apply/data-apply-store"),
        (
            "apply_group",
            root + "/group-12345",
            "managed-apply/data-apply-groups/group-12345",
        ),
    ]:
        wrappers.append(
            dict(
                role=role,
                path=member + "/directory.key",
                store_id=hashlib.sha256(role.encode()).hexdigest()[:32],
                envelope_sha256=hashlib.sha256(member.encode()).hexdigest(),
                wrapping_key_id=role,
                cipher="aes256-gcm",
                key_dependency=envelope(
                    role="directory",
                    member=owner,
                    scope="antfly/directory-primary-key/v1",
                    key_reference=role,
                    cipher="aes256-gcm",
                    recovery="cold_reopen_and_read",
                ),
            )
        )
    if ordinary:
        return dict(format="raft_ordinary_state", descriptor=desc, wrappers=wrappers)
    desc.update(
        base_cut=dict(cut),
        primary_binding="22" * 32,
        file_id="33" * 16,
        kind="relational" if relational else "document",
    )
    manifest = snapshot["wrappers"][1]
    wrappers.append(
        dict(
            manifest,
            path="cohort.manifest",
            role="cohort_manifest",
            key_dependency=dict(manifest["key_dependency"]),
        )
    )
    kind = "column" if relational else "document"
    field_scope = f"antfly/protected-{kind}/field-key/v1"
    field_id = hashlib.sha256(
        field_scope.encode() + b"\0" + bytes([34]) * 32 + bytes([51]) * 16
    ).hexdigest()
    wrappers.extend(
        [
            dict(
                role="primary_file",
                envelope_sha256="a1" * 32,
                path="primary.aflite",
                wrapping_key_id="disk",
                cipher="aes256-gcm",
                envelope_cipher="aes256-gcm",
                scope_cipher="aes256-gcm",
                key_dependency=envelope(
                    role="file",
                    revision=2,
                    member="22" * 32 + "/" + "33" * 16,
                    scope=f"antfly/lite/protected-{kind}-file/v2",
                    key_reference="disk",
                    recovery="cold_reopen_and_read",
                ),
            ),
            dict(
                role="primary_field",
                envelope_sha256="b2" * 32,
                path="primary.aflite",
                wrapping_key_id="field",
                cipher="aes256-gcm",
                value_cipher="aes256-gcm",
                key_dependency=envelope(
                    role="field",
                    member=field_id,
                    scope=field_scope,
                    cipher="aes256-gcm",
                    key_reference="field",
                    recovery="cold_reopen_and_read",
                ),
            ),
        ]
    )
    return dict(format="raft_physical_generation", descriptor=desc, wrappers=wrappers)


@pytest.mark.parametrize("ordinary", [False, True])
def test_retained_generation_requires_complete_authenticated_members(ordinary):
    copy = physical_fixture(ordinary)
    require_descriptors(copy)
    components = retained_model.retained_dependencies(copy, False).components
    assert len(components) == (7 if ordinary else 10)
    assert all(dep.envelope for dep in components)
    for wrapper in copy["wrappers"]:
        dep = wrapper.pop("key_dependency")
        with pytest.raises(ValueError):
            retained_model.retained_dependencies(copy, False)
        wrapper["key_dependency"] = dict(dep, member="wrong")
        with pytest.raises(ValueError):
            require_descriptors(copy)
        wrapper["key_dependency"] = dep
    for row in copy["wrappers"]:
        del row["key_dependency"]
        row.pop("envelope_sha256", None)
        row.pop("store_id", None)
    retained_model.retained_dependencies(copy, False)
    with pytest.raises(ValueError):
        require_descriptors(copy)


@pytest.mark.parametrize("relational", [True, False])
@pytest.mark.parametrize(
    "change", ["revision", "page", "scope", "file_id", "kind", "binding", "field"]
)
def test_managed_primary_descriptor_tracks_inner_provider(relational, change):
    copy = physical_fixture(relational=relational)
    file, field = copy["wrappers"][-2:]
    primary = dict(
        copy["descriptor"], format="raft_managed_primary", wrappers=[file, field]
    )
    require_descriptors(primary)
    disk, values = retained_model.retained_dependencies(primary, True).components
    assert disk.envelope.cipher == file["scope_cipher"] and disk.envelope.revision == 2
    assert values.envelope.cipher == field["cipher"]
    if change == "revision":
        file["key_dependency"]["revision"] = 1
    elif change == "page":
        file["cipher"] = "unsupported"
    elif change == "scope":
        file["scope_cipher"] = "unsupported"
    elif change == "file_id":
        primary["file_id"] = "55" * 16
    elif change == "kind":
        primary["kind"] = "document" if relational else "relational"
    elif change == "binding":
        primary["primary_binding"] = "99" * 32
    elif change == "field":
        field["key_dependency"]["cipher"] = "unsupported"
    with pytest.raises(ValueError):
        retained_model.retained_dependencies(primary, False)


@pytest.mark.parametrize(
    "change",
    [
        "cut",
        "wrong_path",
        "duplicate",
        "null_owner",
        "base_cut",
        "apply_scope",
        "substitution",
    ],
)
def test_generation_descriptor_rejects_misbound_inventory(change):
    copy = physical_fixture()
    desc = copy["descriptor"]
    snapshot = desc["snapshots"][0]
    if change == "cut":
        snapshot["cut"]["donor"] += 1
    elif change == "wrong_path":
        wrong = "snapshots/state-28-8.snap"
        for wrapper in copy["wrappers"]:
            if wrapper["path"] == snapshot["path"]:
                wrapper["path"] = wrong
        snapshot["path"] = wrong
    elif change == "duplicate":
        copy["wrappers"].append(copy["wrappers"][0])
    elif change == "null_owner":
        desc["wal_owner"] = None
    elif change == "base_cut":
        desc["base_cut"]["term"] += 1
    elif change == "apply_scope":
        desc["apply_scope"] = "12" * 16
    elif change == "substitution":
        rows = {row["role"]: row for row in copy["wrappers"]}
        rows["apply_group"]["key_dependency"] = rows["apply_sentinel"]["key_dependency"]
        rows["apply_group"]["wrapping_key_id"] = rows["apply_sentinel"][
            "wrapping_key_id"
        ]
    with pytest.raises(ValueError):
        require_descriptors(copy)


@pytest.mark.parametrize(
    "suite,scope",
    [
        ("aes256-gcm", "antfly/lite-file-key/aes256-gcm/v1"),
    ],
)
def test_lite_descriptor_binds_identity_and_separates_page_and_wrapper(suite, scope):
    row = {
        "format": "aflite",
        "object_id": STREAM,
        "wrapping_key_id": "historical-9",
        "archive_cipher": suite,
        "envelope_cipher": "aes256-gcm",
    }
    with pytest.raises(ValueError):
        require_descriptors(row)
    row["key_dependency"] = envelope(
        role="file",
        scope=scope,
        recovery="cold_reopen_and_read",
    )
    require_descriptors(row)
    dependencies = retained_model.retained_dependencies(row, True)
    assert dependencies.keys == {"historical-9"}
    assert dependencies.ciphers == {suite, "aes256-gcm"}
    assert dependencies.components[0].envelope.member == STREAM
    for change in (
        {"member": "ac" * 16},
        {"role": "backup_stream"},
        {"scope": "antfly/lite-file-key/v2"},
        {"revision": 2},
        {"key_reference": "current"},
        {"cipher": "unsupported"},
    ):
        with pytest.raises(ValueError):
            retained_model.retained_dependencies(
                dict(row, key_dependency={**row["key_dependency"], **change}), False
            )


def test_strict_descriptor_policy_rejects_unregistered_formats():
    with pytest.raises(ValueError, match="unregistered"):
        require_descriptors({"format": "future_index"})


@pytest.mark.parametrize("layout", ["cohort", "ordinary", "physical"])
@pytest.mark.parametrize(
    "suffix",
    [
        "ab" * 16 + "/12346/3",
        "ab" * 16 + "/012345/3",
        "ab" * 16 + "/12345/0",
        "ab" * 16 + "/12345/18446744073709551616",
        "00" * 16 + "/12345/3",
    ],
)
def test_raft_dependencies_bind_the_wal_replica_to_the_retained_group(layout, suffix):
    row = (
        cohort_snapshot()
        if layout == "cohort"
        else physical_fixture(ordinary=layout == "ordinary")
    )

    def bind_owner(tail):
        owner = "antfly/data-raft/wal/v1/" + tail
        if layout == "cohort":
            row["owner"] = owner
        else:
            row["descriptor"]["wal_owner"] = owner
        # Recompute both members so only the independently recorded group
        # and the production WAL owner grammar can reject a mismatched cut.
        for wrapper in row["wrappers"]:
            if wrapper["role"] == "consensus_wal":
                wrapper["key_dependency"]["member"] = owner
            if wrapper["role"] == "snapshot":
                wrapper["key_dependency"]["member"] = hashlib.sha256(
                    b"antfly/raft/snapshot/replica-cut/v1\0"
                    + bytes.fromhex("1b000000000000000800000000000000")
                    + owner.encode()
                ).hexdigest()

    # The local replica need not be the donor.
    bind_owner("ab" * 16 + "/12345/3")
    require_descriptors(row)
    retained_model.retained_dependencies(row, False)
    bind_owner(suffix)
    with pytest.raises(ValueError, match="WAL owner"):
        require_descriptors(row)
    with pytest.raises(ValueError, match="WAL owner"):
        retained_model.retained_dependencies(row, False)
    for wrapper in row["wrappers"]:
        del wrapper["key_dependency"]
        wrapper.pop("envelope_sha256", None)
        wrapper.pop("store_id", None)
    with pytest.raises(ValueError, match="WAL owner"):
        retained_model.retained_dependencies(row, False)


@pytest.mark.parametrize(
    "role,extra",
    [
        ("primary_file", "value_cipher"),
        ("primary_field", "scope_cipher"),
        ("primary_field", "envelope_cipher"),
        ("apply_group", "envelope_cipher"),
        ("cohort_manifest", "value_cipher"),
        ("manifest", "envelope_cipher"),
        ("projection", "unknown_cipher"),
    ],
)
def test_retained_roles_reject_unregistered_cipher_layers(role, extra):
    copy = physical_fixture()
    wrapper = next(item for item in copy["wrappers"] if item["role"] == role)
    wrapper[extra] = "aes256-gcm"
    with pytest.raises(ValueError, match="unexpected Raft wrapper cipher layer"):
        require_descriptors(copy)
    for item in copy["wrappers"]:
        del item["key_dependency"]
        item.pop("envelope_sha256", None)
        item.pop("store_id", None)
    with pytest.raises(ValueError, match="unexpected Raft wrapper cipher layer"):
        retained_model.retained_dependencies(copy, False)


@pytest.mark.parametrize(
    "owner",
    [
        "antfly/metadata-raft/wal/v1/9223372036854775809/3",
        "antfly/metadata-raft/apply/v1/9223372036854775809/3",
        f"antfly/data-raft/wal/v1/{'ab' * 16}/42/3",
        f"antfly/data-raft/apply/v1/{'ab' * 16}/root",
        f"antfly/data-raft/apply/v1/{'ab' * 16}/group-42",
        f"antfly/data-sessions/v1/{'ab' * 16}",
        f"quepaxa-wal/{'cd' * 32}/7/42/1/3",
    ],
)
def test_detached_replica_enrollment_requires_primary(owner):
    row = {"index_format": "primary", "required_wal_cipher": "aes256-gcm"}
    EnvelopeDependency.check_replica_policy(row, "detached", owner=owner)
    row["index_format"] = "graph"
    with pytest.raises(ValueError, match="standalone replica"):
        EnvelopeDependency.check_replica_policy(row, "detached", owner=owner)
    with pytest.raises(ValueError, match="standalone replica"):
        EnvelopeDependency.check_replica_policy(row, "replicas/metadata-apply-store")


@pytest.mark.parametrize(
    "fmt,details,indexed",
    [
        ("directory_index_artifact", {"kind": "leann_graph"}, True),
        ("directory_index_artifact", {"kind": "exact_vector_block"}, True),
        ("directory_index_artifact", {"kind": "directory_run"}, False),
        ("directory_index_artifact", {"kind": "index_repair"}, False),
        ("directory_wal_segment", {"lsm_scope": "graph_reverse"}, True),
        ("directory_wal_segment", {"lsm_scope": "change_journal"}, False),
        ("directory_index_wal", {}, True),
        ("directory_index_control", {}, True),
        ("directory_source_control", {}, True),
        ("directory_source_artifact", {}, False),
    ],
)
def test_retained_enrollment_matches_native_child_requirements(fmt, details, indexed):
    from recovery.retained_bindings import directory_bindings

    digest = "cc" * 32
    row = dict(
        object_id="12" * 16,
        wrapping_key_id="current",
        envelope_sha256=digest,
        **details,
    )
    bindings = dict(directory_bindings(dict(format=fmt, owner="voter"), row))
    assert bindings.get(("store_index_format", row["object_id"])) == (
        "graph" if indexed else None
    )


def test_archive_vault_references_preserve_unknown_versions():
    from recovery.retirement_targets import RetirementTargets

    family = "https://archive.vault.azure.net/keys/storage"
    old, new = (family + "/" + digit * 32 for digit in "ab")
    keys = RetirementTargets([family, old, new])
    assert keys.application([old.upper() + "/"]) == ({family, old}, set())
    assert keys.application([family]) == ({family}, {old, new})
    assert keys.application([family, old]) == ({family, old}, {new})
    with pytest.raises(ValueError, match="unresolved"):
        keys.required_keys([KeyDependency("afe", None, family)])


@pytest.mark.parametrize("index", [-2, -1])
def test_primary_envelope_reconciliation(index):
    from recovery.key_dependency import managed_envelope_bindings
    from recovery.retained_bindings import local_copy_bindings, retention_conflict

    generation = dict(
        physical_fixture(), expected_sha256="76" * 32, status="verified_other_key"
    )
    file, field = generation["wrappers"][-2:]
    details = dict(
        file=file["key_dependency"],
        field=field["key_dependency"],
        file_envelope_sha256=file["envelope_sha256"],
        field_envelope_sha256=field["envelope_sha256"],
    )
    bindings = dict(local_copy_bindings(generation))
    for digest, claim in managed_envelope_bindings(details):
        assert bindings[digest] == claim

    other = dict(generation, wrappers=physical_fixture()["wrappers"])
    rows = [generation, other]
    assert retention_conflict(rows, rows) is None
    wrapper = other["wrappers"][index]
    wrapper["envelope_sha256"] = "cd" * 32
    assert retention_conflict(rows, rows) == "conflicting_retained_evidence"
    other["expected_sha256"] = "77" * 32
    assert retention_conflict(rows, rows) is None
    wrapper["envelope_sha256"] = generation["wrappers"][index]["envelope_sha256"]
    wrapper["key_dependency"]["key_reference"] = wrapper["wrapping_key_id"] = "other"
    require_descriptors(other)
    assert retention_conflict(rows, rows) == "conflicting_retained_evidence"
    for invalid in (None, "A" * 64, "abc", 1):
        wrapper["envelope_sha256"] = invalid
        with pytest.raises(ValueError):
            require_descriptors(other)
    del wrapper["envelope_sha256"]
    with pytest.raises(ValueError):
        require_descriptors(other)


@pytest.mark.parametrize("ordinary", [False, True])
@pytest.mark.parametrize("role", ["consensus_wal", "apply_sentinel", "apply_group"])
def test_raft_envelope_matches_standalone_directory(ordinary, role):
    from recovery.retained_bindings import retention_conflict

    generation = dict(
        physical_fixture(ordinary),
        expected_sha256="76" * 32,
        status="verified_other_key",
    )
    require_descriptors(generation)
    wrapper = next(w for w in generation["wrappers"] if w["role"] == role)
    item = dict(
        format="directory_key",
        owner=wrapper["key_dependency"]["member"],
        sha256=wrapper["envelope_sha256"],
    )
    standalone = dict(
        format="directory_key",
        status="verified_other_key",
        object_id=wrapper["store_id"],
        expected_sha256=item["sha256"],
        wrapping_key_id=wrapper["wrapping_key_id"],
        envelope_cipher="aes256-gcm",
    )

    def conflict():
        return retention_conflict([generation, item], [generation, standalone])

    assert conflict() is None
    standalone.update(index_format="graph", required_wal_cipher="aes256-gcm")
    assert conflict() == "conflicting_directory_evidence"
    standalone["index_format"] = "primary"
    assert conflict() is None
    for name, replacement in (("object_id", "cf" * 16), ("wrapping_key_id", "other")):
        previous = standalone[name]
        standalone[name] = replacement
        assert conflict() == "conflicting_directory_evidence"
        standalone[name] = previous
    item["sha256"] = standalone["expected_sha256"] = "cd" * 32
    standalone["wrapping_key_id"] = "replacement"
    assert conflict() is None
    item["owner"] = "other"
    assert conflict() == "conflicting_directory_evidence"
    for name in ("store_id", "envelope_sha256"):
        original = wrapper.pop(name)
        with pytest.raises(ValueError):
            require_descriptors(generation)
        for invalid in (None, True, "invalid", original.upper()):
            wrapper[name] = invalid
            with pytest.raises(ValueError):
                require_descriptors(generation)
        wrapper[name] = original
