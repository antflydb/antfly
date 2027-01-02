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
import time
from contextlib import contextmanager
from copy import deepcopy
from datetime import UTC, datetime, timedelta
from types import SimpleNamespace

import pytest
import verify_key_retirement_evidence as verifier
from recovery import operation_control
from recovery import retirement as evidence
from recovery import retained_dependencies as retained_model
from recovery import snapshots as snapshot_audit
from recovery.evidence import RecoveryDeadlineExceeded, canonical_json_sha256


def manifest_trust():
    return dict(
        repository_id="ab" * 32,
        generation=3,
        mldsa_key_sha256="dc" * 32,
        slhdsa_key_sha256="ea" * 32,
        signature_set_sha256="14" * 32,
    )


@pytest.fixture
def retirement(tmp_path):
    now = datetime.now(UTC).replace(microsecond=0)
    utc = "%Y-%m-%dT%H:%M:%SZ"
    start = (now - timedelta(minutes=5)).strftime(utc)
    end = (now + timedelta(minutes=5)).strftime(utc)
    timestamp = (now - timedelta(minutes=1)).strftime(utc)
    plan = dict(version=1, not_before=start, valid_until=end, scopes=[])
    reports = {}
    target = "old"

    def scope(id_, mode, identity, content, keys=(target,), ciphers=()):
        digest = f"{len(reports) + 1:02x}" * 32
        plan["scopes"].append(
            dict(
                id=id_,
                audit=mode,
                scope=identity,
                inventory_sha256=digest,
                report=id_ + ".json",
                retiring_keys=list(keys),
                retiring_archive_ciphers=list(ciphers),
            )
        )
        reports[id_] = dict(
            **content,
            audit=mode,
            status="verified_clear",
            started_at=timestamp,
            completed_at=timestamp,
            inventory_sha256=digest,
            retiring_keys=list(keys),
            retiring_archive_ciphers=list(ciphers),
        )

    roots = [str(tmp_path / "replica")]
    scope(
        "local",
        evidence.LOCAL,
        dict(repository_roots=[], directory_envelope_roots=roots),
        dict(
            copies=[
                dict(
                    ref="generation",
                    format="directory_key",
                    wrapping_key_id="current",
                    status="verified_other_key",
                )
            ],
            directory_envelope_coverage=[dict(path=roots[0], status="verified")],
        ),
    )
    reports["local"]["retiring_key"] = reports["local"].pop("retiring_keys")[0]
    account = dict(
        account_id="111111111111", region="us-west-2", audit_principal="audit"
    )
    scope(
        "ebs",
        evidence.EBS,
        account,
        dict(
            **account,
            ebs_default_kms_key_arn="current",
            volumes=[],
            snapshots=[
                dict(
                    snapshot_id="snap-1",
                    kms_key_arn="current",
                    associated_kms_key_arns=[],
                    required_retiring_keys=[],
                )
            ],
        ),
    )
    vault_arn = "arn:aws:backup:us-west-2:111111111111:backup-vault:owner"
    owner = dict(
        vault_arn=vault_arn,
        source_vault_arn=None,
        kms_key_arn="current",
        required_retiring_keys=[],
        recovery_points=[],
    )
    scope("vaults", evidence.VAULTS, account, dict(**account, vaults=[owner]))
    other = {**account, "account_id": "222222222222"}
    view = {
        **owner,
        "vault_arn": "arn:aws:backup:us-west-2:222222222222:backup-vault:view",
        "source_vault_arn": vault_arn,
        "kms_key_arn": None,
    }
    scope("view", evidence.VAULTS, other, dict(**other, vaults=[view]))
    bucket = dict(
        bucket="backup",
        bucket_owner="111111111111",
        region="us-west-2",
        prefix="vault/",
        recovery_role_id="recovery",
    )
    s3_copy = dict(
        object_key="vault/backup",
        version_id="pinned",
        object_encryption="aws:kms",
        object_bucket_key_enabled=False,
        kms_key_arn="current",
        wrapping_key_id="current",
        cipher="aes256-gcm",
        envelope_cipher="aes256-gcm",
        format="managed_afe",
        tables=["documents", "relations"],
        ordinary_tables=["ordinary"],
        uses_retiring_archive_cipher=False,
        required_retiring_keys=[],
        managed_tables=[
            dict(
                table=name,
                file_wrapping_key_id="current",
                field_wrapping_key_id="current",
                file_cipher="aes256-gcm",
                file_envelope_cipher="aes256-gcm",
                file_scope_cipher="aes256-gcm",
                field_envelope_cipher="aes256-gcm",
                field_value_cipher="aes256-gcm",
            )
            for name in ("documents", "relations")
        ],
    )
    scope(
        "s3",
        evidence.S3,
        bucket,
        dict(
            **bucket,
            bucket_key_arn="current",
            bucket_encryption="aws:kms",
            bucket_key_enabled=False,
            copies=[s3_copy],
            latest_versions=[
                dict(
                    object_key="vault/backup", version_id="pinned", delete_marker=False
                )
            ],
            delete_marker_count=0,
            pending_multipart_uploads=0,
        ),
    )

    def write():
        path = tmp_path / "plan.json"
        path.write_text(json.dumps(plan))
        for id_, report in reports.items():
            (tmp_path / (id_ + ".json")).write_text(json.dumps(report))
        return path

    return plan, reports, write, now


MANAGED_TABLE_CIPHERS = (
    "file_cipher",
    "file_envelope_cipher",
    "file_scope_cipher",
    "field_envelope_cipher",
    "field_value_cipher",
)


@pytest.mark.parametrize("field", MANAGED_TABLE_CIPHERS)
def test_all_scopes_clear_or_report_dependency(retirement, capsys, field):
    plan, reports, write, _ = retirement
    assert verifier.main([str(write())]) == 0
    verified = json.loads(capsys.readouterr().out)
    assert len(verified["scopes"]) == 5
    assert all(row["status"] == "verified_clear" for row in verified["scopes"])
    copy = reports["s3"]["copies"][0]
    table = copy["managed_tables"][0]
    scope = next(s for s in plan["scopes"] if s["id"] == "s3")
    scope["retiring_archive_ciphers"] = reports["s3"]["retiring_archive_ciphers"] = [
        "aes256-gcm"
    ]
    del table[field]
    assert verifier.main([str(write())]) == 2
    assert json.loads(capsys.readouterr().out)["status"] == evidence.UNVERIFIED
    table[field] = "aes256-gcm"
    assert verifier.main([str(write())]) == 2
    assert json.loads(capsys.readouterr().out)["status"] == evidence.UNVERIFIED
    copy["uses_retiring_archive_cipher"] = True
    reports["s3"]["status"] = "retirement_dependency"
    assert verifier.main([str(write())]) == 1
    checked = json.loads(capsys.readouterr().out)
    assert checked["scopes"][-1]["status"] == "retirement_dependency"


@pytest.mark.parametrize(
    ("audit", "change"),
    [
        ("s3", {"prefix": "wrong/"}),
        ("s3", {"recovery_role_id": "wrong"}),
        ("s3", {"inventory_sha256": "ff" * 32}),
        ("s3", {"retiring_keys": ["different"]}),
        ("s3", {"retiring_archive_ciphers": ["aes256-gcm"]}),
        ("local", {"started_at": "2000-01-01T00:00:00Z"}),
        ("local", {"completed_at": "2999-01-01T00:00:00Z"}),
        ("local", {"directory_envelope_coverage": []}),
        ("ebs", {"status": "unverified"}),
        ("ebs", {"ebs_default_kms_key_arn": "old"}),
        ("ebs", {"ebs_default_kms_key_arn": None}),
        ("ebs", {"ebs_default_key_reference": "alias/aws/ebs"}),
        ("ebs", {"ebs_default_uses_retiring_key": True}),
        ("ebs", {"ebs_default_uses_retiring_key": 0}),
        ("ebs", {"audit_principal": "wrong"}),
        ("vaults", {"vaults": []}),
        ("s3", {"audit": "retained-backup-keys"}),
        ("s3", {"bucket_key_arn": None}),
        ("s3", {"bucket_default_uses_retiring_key": True}),
        ("s3", {"bucket_default_uses_retiring_key": 0}),
    ],
)
def test_missing_or_mismatched_evidence_fails_closed(retirement, audit, change):
    _, reports, write, now = retirement
    reports[audit].update(change)
    report = evidence.reconcile(write(), lambda: now)
    assert report["status"] == "unverified"
    rejected = {row["id"] for row in report["scopes"] if row["status"] == "unverified"}
    assert rejected == ({"view"} if audit == "vaults" else {audit})


def test_audit_window_includes_endpoints_but_requires_canonical_utc(retirement):
    plan, reports, write, now = retirement
    local = reports["local"]
    local.update(
        started_at=plan["not_before"], completed_at=now.strftime("%Y-%m-%dT%H:%M:%SZ")
    )
    assert evidence.reconcile(write(), lambda: now)["status"] == evidence.CLEAR
    # A non-ASCII year can parse as the same instant but sort after a newer receipt.
    year = local["started_at"][:4]
    non_ascii_year = year.translate(str.maketrans("0123456789", "０１２３４５６７８９"))
    local["started_at"] = non_ascii_year + local["started_at"][4:]
    assert evidence.reconcile(write(), lambda: now)["status"] == evidence.UNVERIFIED


@pytest.mark.parametrize(
    "change", ("missing", "duplicate", "ordinary", "unkeyed", "plain", "unknown")
)
def test_s3_requires_complete_managed_table_evidence(retirement, change):
    _, reports, write, now = retirement
    copy = reports["s3"]["copies"][0]
    tables = copy["managed_tables"]
    if change == "missing":
        tables.pop()
    elif change == "duplicate":
        tables[1]["table"] = tables[0]["table"]
    elif change == "ordinary":
        tables[1]["table"] = copy["ordinary_tables"][0]
    elif change == "unkeyed":
        tables[1]["field_wrapping_key_id"] = None
    elif change == "plain":
        copy.pop("format")
    else:
        copy["format"] = "unknown"

    reconciled = evidence.reconcile(write(), lambda: now)
    assert reconciled["status"] == "unverified"
    rejected = [
        row["id"] for row in reconciled["scopes"] if row["status"] == "unverified"
    ]
    assert rejected == ["s3"]


@pytest.mark.parametrize(
    ("audit", "nested", "claim"),
    [
        ("local", False, {"managed_tables": [{"file_wrapping_key_id": "old"}]}),
        ("local", False, {"data_key_id": "old"}),
        ("local", False, {"field_wrapping_key_id": "old"}),
        ("s3", False, {"wrappers": [{"wrapping_key_id": "old"}]}),
        ("s3", False, {"native_primaries": [{"wrapping_key_id": "old"}]}),
        ("s3", False, {"stream_id": "ab" * 16, "object_id": "cd" * 16}),
        ("s3", False, {"archive_cipher": "unknown"}),
        ("s3", True, {"wrapping_key_id": "old"}),
        ("s3", True, {"key_dependency": {"key_reference": "old"}}),
        ("s3", True, {"restore_spools": {"scope": {"wrapping_key_id": "old"}}}),
    ],
)
def test_retirement_rejects_key_claims_outside_their_component(
    retirement, audit, nested, claim
):
    _, reports, write, now = retirement
    copy = reports[audit]["copies"][0]
    target = copy["managed_tables"][0] if nested else copy
    target.update(claim)
    checked = evidence.reconcile(write(), lambda: now)
    assert checked["status"] == evidence.UNVERIFIED
    assert [
        row["id"] for row in checked["scopes"] if row["status"] == "unverified"
    ] == [audit]


def test_s3_key_only_audit_accepts_managed_tables_without_cipher_evidence(retirement):
    plan, reports, write, now = retirement
    scope = next(s for s in plan["scopes"] if s["id"] == "s3")
    scope["retiring_archive_ciphers"] = []
    reports["s3"]["retiring_archive_ciphers"] = []
    copy = reports["s3"]["copies"][0]
    del copy["envelope_cipher"]
    for table in copy["managed_tables"]:
        for field in MANAGED_TABLE_CIPHERS:
            del table[field]
    assert evidence.reconcile(write(), lambda: now)["status"] == evidence.CLEAR


def test_s3_retains_support_for_plain_archive_evidence(retirement):
    _, reports, write, now = retirement
    copy = reports["s3"]["copies"][0]
    for field in ("format", "tables", "ordinary_tables", "managed_tables"):
        del copy[field]
    assert evidence.reconcile(write(), lambda: now)["status"] == "verified_clear"


def test_missing_report_does_not_hide_other_dependency(retirement):
    _, reports, write, now = retirement
    reports["local"].update(
        status="retirement_dependency",
        copies=[
            dict(
                ref="generation",
                format="directory_key",
                wrapping_key_id="old",
                status="requires_key",
            )
        ],
    )
    path = write()
    (path.parent / "s3.json").unlink()
    report = evidence.reconcile(path, lambda: now)
    assert report["status"] == "unverified"
    assert {row["id"]: row["status"] for row in report["scopes"]}[
        "local"
    ] == "retirement_dependency"


def test_restore_access_requires_owning_scope_to_cover_same_keys(retirement):
    plan, reports, write, now = retirement
    reports["vaults"]["retiring_keys"] = ["other"]
    next(scope for scope in plan["scopes"] if scope["id"] == "vaults")[
        "retiring_keys"
    ] = ["other"]
    report = evidence.reconcile(write(), lambda: now)
    assert report["status"] == "unverified"
    view = next(row for row in report["scopes"] if row["id"] == "view")
    assert view["source_vaults"] == [reports["view"]["vaults"][0]["source_vault_arn"]]


@pytest.mark.parametrize("boundary", ["ebs", "vaults", "view", "s3"])
def test_cancelled_aws_retirement_rechecks_every_scope(
    retirement, monkeypatch, boundary
):
    plan, reports, write, now = retirement
    path = write()
    expected = hashlib.sha256(path.read_bytes()).hexdigest()
    order = [entry["id"] for entry in plan["scopes"]]
    audits = []
    report = evidence.match_report

    def audit(entry, *args):
        audits.append(entry["id"])
        return report(entry, *args)

    def cancel():
        if boundary in audits:
            raise InterruptedError("withdrawn")

    monkeypatch.setattr(evidence, "match_report", audit)
    with pytest.raises(InterruptedError, match="withdrawn"):
        evidence.reconcile(
            path, lambda: now, check_current=cancel, expect_plan_sha256=expected
        )
    assert audits == order[: order.index(boundary) + 1]

    # The plan digest can remain valid while a previously checked audit goes stale.
    audits.clear()
    reports[boundary]["completed_at"] = "2000-01-01T00:00:00Z"
    retry = evidence.reconcile(write(), lambda: now, expect_plan_sha256=expected)
    assert retry["status"] == evidence.UNVERIFIED
    assert audits == order


def test_report_cannot_change_between_scans(retirement, monkeypatch):
    _, _, write, now = retirement
    path = write()
    check = evidence.current_generations

    def mutate(sources):
        if sources[0][0].name == "s3.json":
            with sources[0][0].open("a") as stream:
                stream.write(" ")
        return check(sources)

    monkeypatch.setattr(evidence, "current_generations", mutate)
    report = evidence.reconcile(path, lambda: now)
    assert report["status"] == "unverified"
    assert report["scopes"][-1]["reason"] == "evidence report changed"


@pytest.mark.parametrize("seconds", [-1, 3600])
def test_retirement_rechecks_clock_at_decision(retirement, seconds):
    plan, _, write, now = retirement
    readings = iter(
        [now] * (1 + len(plan["scopes"])) + [now + timedelta(seconds=seconds)]
    )
    with pytest.raises(ValueError, match="clock moved backwards|window expired"):
        evidence.reconcile(write(), lambda: next(readings))


def test_expired_plan_and_duplicate_scope_are_not_accepted(retirement):
    plan, _, write, now = retirement
    with pytest.raises(ValueError, match="outside its evidence window"):
        evidence.reconcile(write(), lambda: now + timedelta(minutes=10))
    first = plan["scopes"][0]
    plan["scopes"].append({**first, "id": "copy", "report": "other.json"})
    with pytest.raises(ValueError, match="duplicate evidence report or scope"):
        evidence.reconcile(write(), lambda: now)


@pytest.mark.parametrize(
    "details",
    [
        {"format": "directory_key", "wrapping_key_id": "old"},
        {"format": "afe"},
        {
            "format": "afe",
            "wrapping_key_id": "current",
            "tables": [
                {
                    "table": "omitted",
                    "file_wrapping_key_id": "current",
                    "field_wrapping_key_id": "old",
                }
            ],
        },
        {
            "format": "managed_afe",
            "wrapping_key_id": "current",
            "tables": [
                {
                    "table": "records",
                    "file_wrapping_key_id": "current",
                    "field_wrapping_key_id": "old",
                },
            ],
        },
        {
            "format": "native_primary_afe",
            "wrapping_key_id": "current",
            "native_primaries": [{"group_id": 3, "wrapping_key_id": "old"}],
        },
        {
            "format": "native_repository",
            "verified_object_count": 2,
            "wrappers": [{"path": "catalog.afe", "wrapping_key_id": "current"}],
        },
        {
            "format": "raft_managed_primary",
            "wrappers": [
                {"role": "primary_file", "wrapping_key_id": "current"},
                {"role": "primary_field", "wrapping_key_id": "old"},
            ],
        },
        {
            "format": "raft_cohort_snapshot",
            "wrappers": [
                {"role": "primary", "wrapping_key_id": "current"},
            ],
        },
        {
            "format": "raft_ordinary_state",
            "descriptor": {"group": 1, "snapshots": []},
            "wrappers": [
                {
                    "role": "consensus_wal",
                    "path": "raft-log/state-wal/directory.key",
                    "wrapping_key_id": "current",
                }
            ],
        },
        {"format": "unknown", "wrapping_key_id": "current"},
    ],
)
def test_local_clear_requires_consistent_wrappers(retirement, details):
    _, reports, write, now = retirement
    reports["local"]["copies"] = [
        dict(ref="copy", status="verified_other_key", **details)
    ]
    assert evidence.reconcile(write(), lambda: now)["status"] == "unverified"


def test_s3_archive_envelope_is_recomputed(retirement):
    plan, reports, write, now = retirement
    scope = next(s for s in plan["scopes"] if s["id"] == "s3")
    scope["retiring_archive_ciphers"] = reports["s3"]["retiring_archive_ciphers"] = [
        "aes256-gcm"
    ]
    s3 = reports["s3"]
    copy = s3["copies"][0]
    del copy["envelope_cipher"]
    assert evidence.reconcile(write(), lambda: now)["status"] == evidence.UNVERIFIED
    copy["envelope_cipher"] = "aes256-gcm"
    assert evidence.reconcile(write(), lambda: now)["status"] == evidence.UNVERIFIED
    copy["uses_retiring_archive_cipher"] = True
    s3["status"] = evidence.DEPENDENCY
    assert evidence.reconcile(write(), lambda: now)["status"] == evidence.DEPENDENCY


@pytest.mark.parametrize("fmt", ["aflite", "afe"])
def test_envelope_dependency_is_recomputed_from_both_suites(retirement, fmt):
    plan, reports, write, now = retirement
    cipher = "aes256-gcm"
    local = reports["local"]
    local["retiring_archive_ciphers"] = plan["scopes"][0][
        "retiring_archive_ciphers"
    ] = [cipher]
    copy = dict(
        ref="physical",
        format=fmt,
        wrapping_key_id="current",
        archive_cipher="aes256-gcm",
        matched_archive_ciphers=[],
        status="verified_other_key",
    )
    local["copies"] = [copy]
    assert evidence.reconcile(write(), lambda: now)["status"] == evidence.UNVERIFIED
    copy["envelope_cipher"] = cipher
    assert evidence.reconcile(write(), lambda: now)["status"] == evidence.UNVERIFIED
    copy.update(status="uses_retiring_archive_cipher", matched_archive_ciphers=[cipher])
    local["status"] = evidence.DEPENDENCY
    assert evidence.reconcile(write(), lambda: now)["status"] == evidence.DEPENDENCY
    copy.update(
        envelope_cipher="aes256-gcm",
        status="verified_other_key",
        matched_archive_ciphers=[],
    )
    local["status"] = evidence.CLEAR
    assert evidence.reconcile(write(), lambda: now)["status"] == evidence.UNVERIFIED


@pytest.mark.parametrize("field", ["envelope_cipher", "scope_cipher", "value_cipher"])
def test_raft_primary_cipher_claims_are_recomputed(retirement, field):
    plan, reports, write, now = retirement
    local = reports["local"]
    target = "aes256-gcm"
    local["retiring_archive_ciphers"] = plan["scopes"][0][
        "retiring_archive_ciphers"
    ] = [target]
    file = dict(
        role="primary_file",
        wrapping_key_id="current",
        cipher=target,
        envelope_cipher=target,
        scope_cipher=target,
    )
    values = dict(
        role="primary_field",
        wrapping_key_id="current",
        cipher=target,
        value_cipher="aes256-gcm",
    )
    copy = dict(
        ref="primary",
        format="raft_managed_primary",
        status="verified_other_key",
        matched_archive_ciphers=[],
        wrappers=[file, values],
    )
    local["copies"] = [copy]
    wrapper = values if field == "value_cipher" else file
    del wrapper[field]
    assert evidence.reconcile(write(), lambda: now)["status"] == evidence.UNVERIFIED
    wrapper[field] = target
    assert evidence.reconcile(write(), lambda: now)["status"] == evidence.UNVERIFIED
    copy.update(status="uses_retiring_archive_cipher", matched_archive_ciphers=[target])
    local["status"] = evidence.DEPENDENCY
    assert evidence.reconcile(write(), lambda: now)["status"] == evidence.DEPENDENCY


@pytest.mark.parametrize("fmt", ["raft_cohort_snapshot", "raft_rotation_capture"])
def test_raft_stream_envelopes_are_recomputed(retirement, fmt):
    plan, reports, write, now = retirement
    local = reports["local"]
    target = "aes256-gcm"
    local["retiring_archive_ciphers"] = plan["scopes"][0][
        "retiring_archive_ciphers"
    ] = [target]
    wrappers = [
        dict(role=role, wrapping_key_id="current", cipher="aes256-gcm")
        for role in retained_model.RAFT_WRAPPER_ROLES[fmt]
    ]
    copy = dict(
        ref="retained",
        format=fmt,
        status="verified_other_key",
        matched_archive_ciphers=[],
        wrappers=wrappers,
    )
    local["copies"] = [copy]
    assert evidence.reconcile(write(), lambda: now)["status"] == evidence.UNVERIFIED
    for wrapper in wrappers:
        if wrapper["role"] != "manifest":
            wrapper["envelope_cipher"] = "aes256-gcm"
    assert evidence.reconcile(write(), lambda: now)["status"] == evidence.UNVERIFIED
    copy.update(status="uses_retiring_archive_cipher", matched_archive_ciphers=[target])
    local["status"] = evidence.DEPENDENCY
    assert evidence.reconcile(write(), lambda: now)["status"] == evidence.DEPENDENCY


def test_local_retired_run_cipher_is_recomputed(retirement):
    plan, reports, write, now = retirement
    cipher = "aes256-gcm"
    local = reports["local"]
    local["retiring_archive_ciphers"] = plan["scopes"][0][
        "retiring_archive_ciphers"
    ] = [cipher]
    copy = dict(
        ref="checkpoint",
        format="directory_primary_checkpoint",
        wrapping_key_id="current",
        envelope_cipher="aes256-gcm",
        manifest_cipher="aes256-gcm",
        manifest_sha256="ac" * 32,
        run_ids=[7, 3, 9],
        run_cipher_counts={"aes256-gcm": 3},
        matched_archive_ciphers=[],
        status="verified_other_key",
    )
    local["copies"] = [copy]
    assert evidence.reconcile(write(), lambda: now)["status"] == "unverified"
    copy.update(status="uses_retiring_archive_cipher", matched_archive_ciphers=[cipher])
    local["status"] = "retirement_dependency"
    assert evidence.reconcile(write(), lambda: now)["status"] == "retirement_dependency"
    copy["run_cipher_counts"][cipher] = True
    assert evidence.reconcile(write(), lambda: now)["status"] == "unverified"
    copy["run_cipher_counts"]["chacha20-poly1305"] = 1
    copy["run_cipher_counts"][cipher] = 0
    assert evidence.reconcile(write(), lambda: now)["status"] == "unverified"
    copy.update(status="verified_other_key", matched_archive_ciphers=[])
    local["status"] = "verified_clear"
    assert evidence.reconcile(write(), lambda: now)["status"] == "unverified"


@pytest.mark.parametrize(
    "fmt,fields",
    [
        (
            "directory_primary_checkpoint",
            dict(
                manifest_cipher="aes256-gcm",
                manifest_sha256="ac" * 32,
                run_ids=[3],
                run_cipher_counts={"aes256-gcm": 1},
            ),
        ),
        (
            "directory_wal_segment",
            dict(wal_cipher_counts={"aes256-gcm": 0}),
        ),
        ("directory_index_artifact", dict(index_cipher="aes256-gcm")),
        ("directory_source_control", dict(control_cipher="aes256-gcm")),
    ],
)
def test_directory_envelope_dependency_is_recomputed(retirement, fmt, fields):
    plan, reports, write, now = retirement
    target = "aes256-gcm"
    local = reports["local"]
    row = dict(
        ref="member",
        format=fmt,
        wrapping_key_id="current",
        status="verified_other_key",
        **fields,
    )
    local["copies"] = [row]
    # Legacy reports can still establish key-only coverage.
    assert evidence.reconcile(write(), lambda: now)["status"] == evidence.CLEAR
    row["envelope_cipher"] = "invalid"
    assert evidence.reconcile(write(), lambda: now)["status"] == evidence.UNVERIFIED
    del row["envelope_cipher"]
    local["retiring_archive_ciphers"] = plan["scopes"][0][
        "retiring_archive_ciphers"
    ] = [target]
    row["matched_archive_ciphers"] = []
    assert evidence.reconcile(write(), lambda: now)["status"] == evidence.UNVERIFIED
    row["envelope_cipher"] = "chacha20-poly1305"
    assert evidence.reconcile(write(), lambda: now)["status"] == evidence.UNVERIFIED
    row["envelope_cipher"] = "aes256-gcm"
    assert evidence.reconcile(write(), lambda: now)["status"] == evidence.UNVERIFIED
    row.update(status="uses_retiring_archive_cipher", matched_archive_ciphers=[target])
    local["status"] = evidence.DEPENDENCY
    assert evidence.reconcile(write(), lambda: now)["status"] == evidence.DEPENDENCY


def test_partial_native_cipher_scan_only_establishes_positive_dependency(retirement):
    plan, reports, write, now = retirement
    cipher = "aes256-gcm"
    local = reports["local"]
    local["retiring_archive_ciphers"] = plan["scopes"][0][
        "retiring_archive_ciphers"
    ] = [cipher]
    copy = dict(
        ref="primary",
        format="native_primary_afe",
        wrapping_key_id="current",
        archive_cipher="aes256-gcm",
        envelope_cipher="aes256-gcm",
        native_unclassified_artifacts=1,
        cipher_scope_complete=False,
        native_primaries=[
            dict(group_id=42, wrapping_key_id="current", envelope_cipher=cipher)
        ],
        matched_archive_ciphers=[cipher],
        status="uses_retiring_archive_cipher",
    )
    local.update(copies=[copy], status="retirement_dependency")
    assert evidence.reconcile(write(), lambda: now)["status"] == "retirement_dependency"
    copy["native_primaries"][0]["envelope_cipher"] = "aes256-gcm"
    copy.update(matched_archive_ciphers=[], status="verified_other_key")
    local["status"] = "verified_clear"
    assert evidence.reconcile(write(), lambda: now)["status"] == "unverified"
    copy["cipher_scope_complete"] = True
    assert evidence.reconcile(write(), lambda: now)["status"] == "unverified"


def test_local_destruction_requires_receipt_and_registry(retirement):
    _, reports, write, now = retirement
    local = reports["local"]
    copy = dict(ref="destroyed", format="afe", status="destruction_confirmed")
    local["copies"] = [copy]
    assert evidence.reconcile(write(), lambda: now)["status"] == "unverified"
    local["destruction_records_sha256"] = "ab" * 32
    copy.update(
        destruction_receipt="receipt",
        destruction_receipt_sha256="cd" * 32,
        destruction_confirmed_at=local["started_at"],
    )
    assert evidence.reconcile(write(), lambda: now)["status"] == "verified_clear"
    copy["wrapping_key_id"] = "old"
    assert evidence.reconcile(write(), lambda: now)["status"] == "unverified"


def fleet_plan(retirement, extra="previous", scope_id="s3"):
    plan, reports, write, now = retirement
    plan.update(version=2, fleet_retiring_keys=["old", extra])
    scope = next(item for item in plan["scopes"] if item["id"] == scope_id)
    scope["retiring_keys"].append(extra)
    reports[scope_id]["retiring_keys"].append(extra)
    return plan, reports, write, now


def test_fleet_recomputes_hidden_local_ebs_and_vault_dependencies(retirement, capsys):
    plan, reports, write, _ = fleet_plan(retirement)
    reports["local"]["copies"] = [
        dict(
            ref="cold-raft",
            format="raft_managed_primary",
            wrappers=[
                dict(role="primary_file", wrapping_key_id="current"),
                dict(role="primary_field", wrapping_key_id="previous"),
            ],
            status="verified_other_key",
        )
    ]
    # The EBS flag describes only its own scope. The fleet still has to
    # find this key, selected for retirement by a different scope.
    reports["ebs"].update(
        ebs_default_kms_key_arn="previous", ebs_default_uses_retiring_key=False
    )
    reports["ebs"]["snapshots"][0]["associated_kms_key_arns"] = ["previous"]
    vault = reports["vaults"]["vaults"][0]
    vault["recovery_points"] = [
        dict(
            recovery_point_arn="point-1",
            kms_key_arn="previous",
            required_retiring_keys=[],
        )
    ]
    assert verifier.main([str(write())]) == 1
    report = json.loads(capsys.readouterr().out)
    assert report["status"] == evidence.DEPENDENCY
    cleared, blocked = report["fleet"]["keys"]
    assert cleared == dict(
        key="old", status=evidence.CLEAR, dependencies=[], unresolved=[]
    )
    assert blocked["status"] == evidence.DEPENDENCY
    assert blocked["dependencies"] == [
        dict(scope_id="local", ref="cold-raft", format="raft_managed_primary"),
        dict(scope_id="ebs", snapshot_id="snap-1"),
        dict(scope_id="ebs", default="ebs"),
        dict(
            scope_id="vaults",
            vault_arn=vault["vault_arn"],
            recovery_point_arn="point-1",
        ),
    ]
    for row in report["scopes"][:3]:
        assert row["audit_status"] == evidence.CLEAR
        assert row["status"] == evidence.DEPENDENCY
    # Version 1 keeps the independent key namespaces of its original scopes.
    plan["version"] = 1
    del plan["fleet_retiring_keys"]
    assert verifier.main([str(write())]) == 0
    assert "fleet" not in json.loads(capsys.readouterr().out)


def test_fleet_checks_every_managed_s3_layer_without_counting_a_copy_twice(retirement):
    _, reports, write, now = fleet_plan(retirement, scope_id="ebs")
    copy = reports["s3"]["copies"][0]
    copy["managed_tables"][1]["field_wrapping_key_id"] = "previous"
    report = evidence.reconcile(write(), lambda: now)
    assert report["status"] == evidence.DEPENDENCY
    blocked = report["fleet"]["keys"][1]
    assert blocked["dependencies"] == [
        dict(scope_id="s3", object_key="vault/backup", version_id="pinned")
    ]
    copy["wrapping_key_id"] = "previous"
    assert evidence.reconcile(write(), lambda: now)["fleet"] == report["fleet"]


def test_fleet_invalid_scope_blocks_every_key_and_retains_other_findings(retirement):
    _, reports, write, now = fleet_plan(retirement)
    reports["ebs"]["ebs_default_kms_key_arn"] = "previous"
    reports["s3"]["copies"][0]["wrapping_key_id"] = None
    report = evidence.reconcile(write(), lambda: now)
    assert report["status"] == evidence.UNVERIFIED
    assert report["fleet"]["unverified_scopes"] == ["s3"]
    assert all(row["status"] == evidence.UNVERIFIED for row in report["fleet"]["keys"])
    assert report["fleet"]["keys"][1]["dependencies"] == [
        dict(scope_id="ebs", default="ebs")
    ]


@pytest.mark.parametrize(
    "targets", [[], ["old"], ["old", "previous", "extra"], ["old", "old", "previous"]]
)
def test_fleet_requires_explicit_coverage_of_every_key(retirement, targets):
    plan, _, write, now = fleet_plan(retirement)
    plan["fleet_retiring_keys"] = targets
    with pytest.raises(ValueError):
        evidence.reconcile(write(), lambda: now)


@pytest.mark.parametrize("default", [False, True])
def test_fleet_cloud_kms_versions_distinguish_exact_missing_and_unknown(
    retirement, default
):
    family = "projects/123/locations/us/keyRings/r/cryptoKeys/k"
    target = family + "/cryptoKeyVersions/7"
    other = family + "/cryptoKeyVersions/8"
    plan, reports, write, now = fleet_plan(retirement, extra=target)
    plan["fleet_retiring_keys"].append(other)
    scope = dict(project_number="123", bucket="test", prefix="cold/")
    plan["scopes"].append(
        dict(
            id="gcs",
            audit=evidence.GCS,
            scope=scope,
            inventory_sha256="bb" * 32,
            report="gcs.json",
            retiring_keys=[other],
            retiring_archive_ciphers=[],
        )
    )
    copy = dict(
        name="cold/backup",
        generation="1",
        state="soft_deleted",
        kms_key_name=target,
        required_retiring_keys=[],
        unresolved_retiring_keys=[],
    )
    reports["gcs"] = dict(
        **scope,
        audit=evidence.GCS,
        status=evidence.CLEAR,
        inventory_sha256="bb" * 32,
        started_at=reports["local"]["started_at"],
        completed_at=reports["local"]["completed_at"],
        retiring_keys=[other],
        incomplete_reasons=[],
        copies=[copy],
        bucket_default_kms_key_name=family,
        bucket_default_required_retiring_keys=[],
        bucket_default_unresolved_retiring_keys=[],
    )
    resource = dict(
        scope_id="gcs", name="cold/backup", generation="1", state="soft_deleted"
    )
    if default:
        reports["gcs"]["copies"] = []
        resource = dict(scope_id="gcs", default="bucket")
    for key_name, status in (
        (target, evidence.DEPENDENCY),
        (target.replace("projects/123/", "projects/my-project/"), evidence.UNVERIFIED),
        (family + "/cryptoKeyVersions/9", evidence.CLEAR),
    ):
        if default:
            reports["gcs"]["bucket_default_kms_key_name"] = key_name
        else:
            copy["kms_key_name"] = key_name
        report = evidence.reconcile(write(), lambda: now)
        assert report["status"] == status
        row = next(row for row in report["fleet"]["keys"] if row["key"] == target)
        assert row["status"] == status
        assert row["dependencies"] == (
            [resource] if status == evidence.DEPENDENCY else []
        )
        assert row["unresolved"] == (
            [resource] if status == evidence.UNVERIFIED else []
        )


def test_fleet_cannot_publish_after_report_changes(retirement, monkeypatch, capsys):
    _, _, write, _ = fleet_plan(retirement)
    path = write()
    summarize = evidence.fleet_status

    def mutate(*args):
        result = summarize(*args)
        with (path.parent / "s3.json").open("a") as stream:
            stream.write(" ")
        return result

    monkeypatch.setattr(evidence, "fleet_status", mutate)
    assert verifier.main([str(path)]) == 2
    report = json.loads(capsys.readouterr().out)
    assert report["status"] == evidence.UNVERIFIED
    assert "changed during fleet reconciliation" in report["reason"]
    assert "fleet" not in report


@pytest.fixture
def inventories(retirement, tmp_path):
    plan, reports, write, now = fleet_plan(retirement)
    plan["version"] = 3
    key = "arn:aws:kms:us-west-2:111111111111:key/current"
    account = dict(account_id="111111111111", region="us-west-2")
    snapshot = reports["ebs"]["snapshots"][0]
    snapshot.update(snapshot_id="snap-abcd1234", kms_key_arn=key)
    reports["ebs"].update(
        ebs_default_kms_key_arn=key, ebs_default_uses_retiring_key=False
    )
    owner = reports["vaults"]["vaults"][0]
    owner["kms_key_arn"] = key
    point = "arn:aws:backup:us-west-2:111111111111:recovery-point:one"
    owner["recovery_points"] = [
        dict(recovery_point_arn=point, kms_key_arn=key, required_retiring_keys=[])
    ]
    s3 = reports["s3"]
    s3.update(bucket_key_arn=key, bucket_default_uses_retiring_key=False)
    archive = s3["copies"][0]
    archive.update(
        size_bytes=64,
        sha256="ab" * 32,
        kms_key_arn=key,
        recovery_profile="cold",
        object_id="af" * 16,
    )
    local = reports["local"]["copies"][0]
    local.update(expected_sha256="cc" * 32, object_id="dd" * 16)
    gcs_scope = dict(project_number="123", bucket="test", prefix="cold/")
    gcs_key = "projects/123/locations/us/keyRings/r/cryptoKeys/k"
    plan["fleet_retiring_keys"].append(gcs_key)
    plan["scopes"].append(
        dict(
            id="gcs",
            audit=evidence.GCS,
            scope=gcs_scope,
            report="gcs.json",
            retiring_keys=[gcs_key],
            retiring_archive_ciphers=[],
        )
    )
    generation = dict(
        name="cold/one", generation="12", state="soft_deleted", restore_token="token"
    )
    reports["gcs"] = dict(
        **gcs_scope,
        audit=evidence.GCS,
        status=evidence.CLEAR,
        started_at=s3["started_at"],
        completed_at=s3["completed_at"],
        retiring_keys=[gcs_key],
        incomplete_reasons=[],
        copies=[
            dict(
                **generation,
                kms_key_name=None,
                required_retiring_keys=[],
                unresolved_retiring_keys=[],
            )
        ],
        bucket_default_kms_key_name=None,
        bucket_default_required_retiring_keys=[],
        bucket_default_unresolved_retiring_keys=[],
    )
    documents = {
        "local": dict(
            copies=[
                dict(
                    ref="generation",
                    format="directory_key",
                    path="directory.key",
                    sha256=local["expected_sha256"],
                    owner="node",
                )
            ]
        ),
        "ebs": dict(
            **account,
            volumes=[],
            snapshots=[dict(snapshot_id=snapshot["snapshot_id"], kms_key_arn=key)],
        ),
        "vaults": dict(
            **account,
            vaults=[
                dict(
                    vault_arn=owner["vault_arn"],
                    kms_key_arn=key,
                    recovery_points=[dict(recovery_point_arn=point, kms_key_arn=key)],
                )
            ],
        ),
        "view": dict(
            account_id="222222222222",
            region=account["region"],
            vaults=[
                dict(
                    vault_arn=reports["view"]["vaults"][0]["vault_arn"],
                    source_vault_arn=owner["vault_arn"],
                    kms_key_arn=None,
                    recovery_points=[],
                )
            ],
        ),
        "s3": dict(
            bucket=s3["bucket"],
            bucket_owner=s3["bucket_owner"],
            prefix=s3["prefix"],
            copies=[
                {
                    field: value
                    for field, value in archive.items()
                    if field
                    not in {
                        "required_retiring_keys",
                        "uses_retiring_archive_cipher",
                        "managed_tables",
                        "object_id",
                        "object_encryption",
                        "object_bucket_key_enabled",
                        "cipher",
                        "envelope_cipher",
                        "wrapping_key_id",
                    }
                }
            ],
        ),
        "gcs": dict(**gcs_scope, copies=[generation]),
    }
    for scope in plan["scopes"]:
        name = scope["id"]
        scope["inventory"] = f"{name}.inventory.json"
        raw = json.dumps(dict(version=1, **documents[name])).encode()
        (tmp_path / scope["inventory"]).write_bytes(raw)
        scope["inventory_sha256"] = reports[name]["inventory_sha256"] = hashlib.sha256(
            raw
        ).hexdigest()
    return plan, reports, write, now


def change_during_first_scope(monkeypatch, change):
    match = evidence.match_report
    changed = False

    def review(*args):
        nonlocal changed
        status = match(*args)
        if not changed:
            changed = True
            change()
        return status

    monkeypatch.setattr(evidence, "match_report", review)


def replace_identical(path):
    replacement = path.with_name(path.name + ".replacement")
    replacement.write_bytes(path.read_bytes())
    replacement.replace(path)


@pytest.mark.parametrize("field", ["report", "inventory"])
@pytest.mark.parametrize("absent", [False, True])
def test_fleet_pins_later_scope_before_first_audit(
    inventories, tmp_path, monkeypatch, field, absent
):
    plan, _, write, now = inventories
    plan_path = write()
    entry = next(row for row in plan["scopes"] if row["id"] == "gcs")
    path = tmp_path / entry[field]
    if absent:
        moved = path.rename(tmp_path / "withheld")
        change_during_first_scope(monkeypatch, lambda: moved.rename(path))
    else:
        change_during_first_scope(monkeypatch, lambda: replace_identical(path))
    report = evidence.reconcile(plan_path, lambda: now, dependency_manifest=True)
    assert report["status"] == evidence.UNVERIFIED
    assert report["fleet"]["unverified_scopes"] == ["gcs"]
    assert "dependency_manifest" not in report
    assert evidence.reconcile(plan_path, lambda: now)["status"] == evidence.CLEAR


def test_fleet_distinguishes_soft_deleted_gcs_copies(inventories, tmp_path):
    plan, reports, write, now = inventories
    scope = next(s for s in plan["scopes"] if s["id"] == "gcs")
    inventory_path = tmp_path / scope["inventory"]
    inventory = json.loads(inventory_path.read_bytes())
    inventory["copies"].append(dict(inventory["copies"][0], restore_token="other"))
    raw = json.dumps(inventory).encode()
    inventory_path.write_bytes(raw)
    report = reports["gcs"]
    scope["inventory_sha256"] = report["inventory_sha256"] = hashlib.sha256(
        raw
    ).hexdigest()
    target = report["retiring_keys"][0]
    report["copies"][0].update(kms_key_name=target, required_retiring_keys=[target])
    report["copies"].append(dict(report["copies"][0], restore_token="other"))
    report["status"] = evidence.DEPENDENCY

    result = evidence.reconcile(write(), lambda: now, dependency_manifest=True)
    assert result["status"] == evidence.DEPENDENCY
    key = next(k for k in result["fleet"]["keys"] if k["key"] == target)
    assert key["dependencies"] == [
        dict(scope_id="gcs", **copy) for copy in inventory["copies"]
    ]
    manifest = result["dependency_manifest"]
    gcs = next(s for s in manifest["scopes"] if s["id"] == "gcs")
    assert [
        row["resource"] for row in gcs["resources"] if "name" in row["resource"]
    ] == inventory["copies"]


def test_version_three_matches_independent_inventories(inventories, capsys):
    plan, reports, write, _ = inventories
    assert verifier.main([str(write())]) == 0
    result = json.loads(capsys.readouterr().out)
    assert [row["inventory_sha256"] for row in result["scopes"]] == [
        row["inventory_sha256"] for row in plan["scopes"]
    ]
    reports["s3"]["copies"][0]["managed_tables"][1]["field_wrapping_key_id"] = "old"
    reports["s3"]["copies"][0]["required_retiring_keys"] = ["old"]
    reports["s3"]["status"] = evidence.DEPENDENCY
    assert verifier.main([str(write())]) == 1
    result = json.loads(capsys.readouterr().out)
    assert result["fleet"]["keys"][0]["dependencies"][0]["scope_id"] == "s3"


@pytest.mark.parametrize(
    "arn,conflicts",
    [
        ("arn:aws:ec2:us-west-2::snapshot/snap-abcd1234", ["ebs", "vaults"]),
        (
            "arn:aws:ec2:us-west-2:111111111111:snapshot/snap-abcd1234",
            ["ebs", "vaults"],
        ),
        ("arn:aws:ec2:us-west-2:222222222222:snapshot/snap-abcd1234", []),
        ("arn:aws:ec2:us-east-1::snapshot/snap-abcd1234", []),
        ("arn:aws:ec2:us-west-2::snapshot/snap-abcd1235", []),
        ("arn:aws:backup:us-west-2:111111111111:recovery-point:one", ["vaults"]),
    ],
)
def test_reconcile_recovery_point_keys(inventories, tmp_path, arn, conflicts):
    plan, reports, write, now = inventories
    scope = next(s for s in plan["scopes"] if s["id"] == "vaults")
    report = reports["vaults"]
    path = tmp_path / scope["inventory"]
    inventory = json.loads(path.read_bytes())
    for document in (inventory, report):
        vault = deepcopy(document["vaults"][0])
        vault["vault_arn"] += "-other"
        vault["recovery_points"][0]["recovery_point_arn"] = arn
        document["vaults"].append(vault)

    def reconcile():
        raw = json.dumps(inventory).encode()
        path.write_bytes(raw)
        scope["inventory_sha256"] = report["inventory_sha256"] = hashlib.sha256(
            raw
        ).hexdigest()
        return evidence.reconcile(write(), lambda: now)

    assert reconcile()["status"] == evidence.CLEAR
    old = "arn:aws:kms:us-west-2:111111111111:key/previous"
    for document in (inventory, report):
        document["vaults"][1]["recovery_points"][0]["kms_key_arn"] = old
    # A conflict blocks even unrelated keys before the disputed key is selected.
    assert reconcile()["status"] == (
        evidence.UNVERIFIED if conflicts else evidence.CLEAR
    )

    plan["fleet_retiring_keys"].append(old)
    scope["retiring_keys"].append(old)
    report["retiring_keys"].append(old)
    report["status"] = evidence.DEPENDENCY
    report["vaults"][1]["recovery_points"][0]["required_retiring_keys"] = [old]
    result = reconcile()
    assert result["status"] == (
        evidence.UNVERIFIED if conflicts else evidence.DEPENDENCY
    )
    assert result["fleet"]["unverified_scopes"] == conflicts
    previous = next(k for k in result["fleet"]["keys"] if k["key"] == old)
    assert previous["dependencies"] == [
        {
            "scope_id": "vaults",
            "vault_arn": report["vaults"][1]["vault_arn"],
            "recovery_point_arn": arn,
        }
    ]


@pytest.mark.parametrize(
    "fault",
    [
        None,
        "cycle",
        "orphan",
        "missing_child",
        "unmarked_parent",
        "partial",
        "unencrypted_key",
        "unknown_state",
        "access",
        "different_children",
        "different_parent",
        "different_state",
    ],
)
def test_reconcile_composite_backup_membership(inventories, tmp_path, fault):
    _, reports, _, _ = inventories
    report = reports["vaults"]
    vault = report["vaults"][0]
    vault["vault_type"] = "BACKUP_VAULT"
    root = vault["recovery_points"][0]
    arn = root["recovery_point_arn"]
    root.update(
        parent_recovery_point_arn=None, is_parent=True, encrypted=True, status="PARTIAL"
    )
    middle = dict(root, recovery_point_arn=arn + "2", parent_recovery_point_arn=arn)
    leaf = dict(
        middle,
        recovery_point_arn=arn + "3",
        parent_recovery_point_arn=arn + "2",
        is_parent=False,
        status="COMPLETED",
    )
    vault["recovery_points"].extend([middle, leaf])
    mirror = deepcopy(vault)
    mirror["vault_arn"] += "-mirror"
    report["vaults"].append(mirror)
    if fault == "cycle":
        root["parent_recovery_point_arn"] = arn + "2"
    elif fault == "orphan":
        root["parent_recovery_point_arn"] = arn + "missing"
    elif fault == "missing_child":
        leaf["is_parent"] = True
    elif fault == "unmarked_parent":
        middle["is_parent"] = False
    elif fault == "partial":
        del middle["encrypted"]
    elif fault == "unencrypted_key":
        leaf["encrypted"] = False
    elif fault == "unknown_state":
        leaf["status"] = "CREATING"
    elif fault == "access":
        vault["vault_type"] = "RESTORE_ACCESS_BACKUP_VAULT"
    elif fault == "different_state":
        # A stale listing must not attest the same copy as both recoverable
        # and expired, even when its topology and wrapping key agree.
        leaf["status"] = "EXPIRED"
    elif fault == "different_children":
        leaf["recovery_point_arn"] += "-other"
    elif fault == "different_parent":
        # Both trees are independently valid and use exactly the same keys.
        root["recovery_point_arn"] += "-other"
        middle["parent_recovery_point_arn"] = root["recovery_point_arn"]
    result = reconcile_vault_reports(inventories, tmp_path)
    expected = evidence.UNVERIFIED if fault else evidence.CLEAR
    assert result["status"] == expected, result
    assert all(row["status"] == expected for row in result["fleet"]["keys"])
    assert ("dependency_manifest" in result) == (fault is None)


def reconcile_vault_reports(inventories, tmp_path):
    plan, reports, write, now = inventories
    scope = next(s for s in plan["scopes"] if s["id"] == "vaults")
    report = reports["vaults"]
    path = tmp_path / scope["inventory"]
    inventory = json.loads(path.read_bytes())
    inventory["vaults"] = [
        dict(
            vault_arn=v["vault_arn"],
            kms_key_arn=v["kms_key_arn"],
            recovery_points=[
                {key: p[key] for key in ("recovery_point_arn", "kms_key_arn")}
                for p in v["recovery_points"]
            ],
        )
        for v in report["vaults"]
    ]
    raw = json.dumps(inventory).encode()
    path.write_bytes(raw)
    scope["inventory_sha256"] = report["inventory_sha256"] = hashlib.sha256(
        raw
    ).hexdigest()
    return evidence.reconcile(write(), lambda: now, dependency_manifest=True)


@pytest.mark.parametrize(
    "case, expected",
    [
        ("same", evidence.CLEAR),
        ("same_parent", evidence.CLEAR),
        ("expired", evidence.UNVERIFIED),
        ("changed_parent", evidence.UNVERIFIED),
        ("duplicate", evidence.UNVERIFIED),
        ("other_account", evidence.CLEAR),
        ("other_region", evidence.CLEAR),
    ],
)
def test_fleet_reconciles_vault_point_aliases(inventories, tmp_path, case, expected):
    _, reports, _, _ = inventories
    report = reports["vaults"]
    vault = report["vaults"][0]
    vault["vault_type"] = "BACKUP_VAULT"
    point = vault["recovery_points"][0]
    parent = dict(
        point,
        parent_recovery_point_arn=None,
        is_parent=True,
        encrypted=True,
        status="COMPLETED",
    )
    point.update(
        recovery_point_arn="arn:aws:ec2:us-west-2::snapshot/snap-abcd1234",
        parent_recovery_point_arn=None,
        is_parent=False,
        encrypted=True,
        status="COMPLETED",
    )
    mirror = deepcopy(vault)
    mirror["vault_arn"] += "-mirror"
    other = mirror["recovery_points"][0]
    account = "222222222222" if case == "other_account" else report["account_id"]
    region = "us-east-1" if case == "other_region" else report["region"]
    other["recovery_point_arn"] = (
        f"arn:aws:ec2:{region}:{account}:snapshot/snap-abcd1234"
    )
    if case in ("expired", "other_account", "other_region"):
        other["status"] = "EXPIRED"
    if case in ("same_parent", "changed_parent"):
        mirror["recovery_points"].append(parent)
        other["parent_recovery_point_arn"] = parent["recovery_point_arn"]
        if case == "same_parent":
            vault["recovery_points"].append(parent)
            point["parent_recovery_point_arn"] = parent["recovery_point_arn"]
    if case == "duplicate":
        vault["recovery_points"].append(other)
    else:
        report["vaults"].append(mirror)
    result = reconcile_vault_reports(inventories, tmp_path)
    assert result["status"] == expected, result
    assert all(row["status"] == expected for row in result["fleet"]["keys"])
    assert ("dependency_manifest" in result) == (expected == evidence.CLEAR)


@pytest.mark.parametrize("provider", ["s3", "gcs"])
@pytest.mark.parametrize("same_bucket", [True, False])
def test_disjoint_prefixes_reconcile_bucket_defaults(
    inventories, tmp_path, provider, same_bucket
):
    plan, reports, write, now = inventories
    scope = deepcopy(next(s for s in plan["scopes"] if s["id"] == provider))
    inventory = json.loads((tmp_path / scope["inventory"]).read_bytes())
    report = reports["empty"] = deepcopy(reports[provider])
    scope.update(id="empty", report="empty.json", inventory="empty.inventory")
    plan["scopes"].append(scope)
    inventory["prefix"] = scope["scope"]["prefix"] = report["prefix"] = "empty/"
    if not same_bucket:
        inventory["bucket"] = scope["scope"]["bucket"] = report["bucket"] = "other"
    inventory["copies"] = report["copies"] = []
    if provider == "s3":
        report["latest_versions"] = []
    raw = json.dumps(inventory).encode()
    (tmp_path / scope["inventory"]).write_bytes(raw)
    scope["inventory_sha256"] = report["inventory_sha256"] = hashlib.sha256(
        raw
    ).hexdigest()
    assert evidence.reconcile(write(), lambda: now)["status"] == evidence.CLEAR
    if provider == "s3":
        report["delete_marker_count"] = 1
        assert evidence.reconcile(write(), lambda: now)["status"] == evidence.UNVERIFIED
        report["latest_versions"] = [
            dict(object_key="empty/removed", version_id="marker", delete_marker=True)
        ]
        assert evidence.reconcile(write(), lambda: now)["status"] == evidence.CLEAR
        for field, changed in (
            ("bucket_key_enabled", True),
            ("bucket_encryption", "aws:kms:dsse"),
        ):
            previous = report[field]
            report[field] = changed
            expected = evidence.UNVERIFIED if same_bucket else evidence.CLEAR
            assert evidence.reconcile(write(), lambda: now)["status"] == expected
            report[field] = previous
        report["bucket_key_arn"] = "arn:aws:kms:us-west-2:111111111111:key/other"
    else:
        report["bucket_default_kms_key_name"] = (
            "projects/123/locations/us/keyRings/r/cryptoKeys/other"
        )
    result = evidence.reconcile(write(), lambda: now)
    expected = evidence.UNVERIFIED if same_bucket else evidence.CLEAR
    assert result["status"] == expected
    assert all(row["status"] == expected for row in result["fleet"]["keys"])
    assert result["fleet"]["unverified_scopes"] == (
        [provider, "empty"] if same_bucket else []
    )


@pytest.mark.parametrize(
    "provider,change,conflict",
    [
        ("s3", {}, False),
        ("s3", {"object_bucket_key_enabled": True}, True),
        ("s3", {"version_id": "other", "object_bucket_key_enabled": True}, False),
        ("s3", {"sha256": "12" * 32}, True),
        ("s3", {"size_bytes": 65}, True),
        ("s3", {"version_id": "other", "size_bytes": 65}, True),
        ("s3", {"version_id": "other", "size_bytes": 65, "sha256": "12" * 32}, False),
        ("s3", {"kms_key_arn": "arn:aws:kms:us-west-2:111111111111:key/other"}, True),
        (
            "s3",
            {
                "version_id": "other",
                "kms_key_arn": "arn:aws:kms:us-west-2:111111111111:key/other",
            },
            False,
        ),
        ("gcs", {}, False),
        (
            "gcs",
            {"kms_key_name": "projects/123/locations/us/keyRings/r/cryptoKeys/other"},
            True,
        ),
        (
            "gcs",
            {
                "restore_token": "distinct",
                "kms_key_name": "projects/123/locations/us/keyRings/r/cryptoKeys/other",
            },
            False,
        ),
    ],
)
def test_overlapping_prefixes_bind_provider_versions(
    inventories, tmp_path, provider, change, conflict
):
    plan, reports, write, now = inventories
    scope = deepcopy(next(s for s in plan["scopes"] if s["id"] == provider))
    inventory = json.loads((tmp_path / scope["inventory"]).read_bytes())
    report = reports["overlap"] = deepcopy(reports[provider])
    scope.update(id="overlap", report="overlap.json", inventory="overlap.inventory")
    plan["scopes"].append(scope)
    prefix = "vault/b" if provider == "s3" else "cold/o"
    inventory["prefix"] = scope["scope"]["prefix"] = report["prefix"] = prefix
    if provider == "s3" and "version_id" in change:
        # Both scans have the same latest delete marker. Retained
        # versions can use distinct wrapping keys below that marker.
        for audit in (report, reports["s3"]):
            audit["latest_versions"][0].update(version_id="marker", delete_marker=True)
            audit["delete_marker_count"] = 1
    report["copies"][0].update(change)
    for key, value in change.items():
        if key in inventory["copies"][0]:
            inventory["copies"][0][key] = value
    if "version_id" in change or "restore_token" in change:
        # Compare independent versions within two complete listings. Both
        # prefixes must include the full set, even below a delete marker.
        primary = next(item for item in plan["scopes"] if item["id"] == provider)
        parent = json.loads((tmp_path / primary["inventory"]).read_bytes())
        for left, right in ((parent, inventory), (reports[provider], report)):
            left["copies"].append(deepcopy(right["copies"][0]))
            right["copies"].append(deepcopy(left["copies"][0]))
        raw = json.dumps(parent).encode()
        (tmp_path / primary["inventory"]).write_bytes(raw)
        primary["inventory_sha256"] = reports[provider]["inventory_sha256"] = (
            hashlib.sha256(raw).hexdigest()
        )
    raw = json.dumps(inventory).encode()
    (tmp_path / scope["inventory"]).write_bytes(raw)
    scope["inventory_sha256"] = report["inventory_sha256"] = hashlib.sha256(
        raw
    ).hexdigest()
    result = evidence.reconcile(write(), lambda: now)
    status = evidence.UNVERIFIED if conflict else evidence.CLEAR
    assert result["status"] == status
    assert all(row["status"] == status for row in result["fleet"]["keys"])
    assert result["fleet"]["unverified_scopes"] == (
        [provider, "overlap"] if conflict else []
    )


@pytest.mark.parametrize(
    "change",
    [
        lambda r: r.pop("latest_versions"),
        lambda r: r.update(latest_versions=[]),
        lambda r: r["latest_versions"].append(r["latest_versions"][0]),
        lambda r: r["latest_versions"][0].update(version_id="missing"),
        lambda r: r["latest_versions"][0].update(delete_marker=0),
        lambda r: r["latest_versions"][0].update(delete_marker=True),
        lambda r: r["latest_versions"][0].update(
            version_id="deleted", delete_marker=True
        ),
        lambda r: r.update(delete_marker_count=-1),
        lambda r: r.update(delete_marker_count=1),
        lambda r: r.update(noncurrent_delete_markers=None),
        lambda r: r.update(
            delete_marker_count=1,
            noncurrent_delete_markers=[
                dict(object_key="vault/backup", version_id="pinned")
            ],
        ),
        lambda r: r.update(
            delete_marker_count=1,
            noncurrent_delete_markers=[
                dict(object_key="vault/unknown", version_id="m")
            ],
        ),
        lambda r: r.update(
            delete_marker_count=2,
            noncurrent_delete_markers=[dict(object_key="vault/backup", version_id="m")]
            * 2,
        ),
        lambda r: r.update(
            delete_marker_count=1,
            noncurrent_delete_markers=[
                dict(object_key="vault/backup", version_id="m", delete_marker=False)
            ],
        ),
        lambda r: r.pop("pending_multipart_uploads"),
        lambda r: r.update(pending_multipart_uploads=False),
        lambda r: r.update(pending_multipart_uploads=1),
    ],
)
def test_s3_retirement_requires_consistent_head_evidence(inventories, change):
    _, reports, write, now = inventories
    change(reports["s3"])
    assert evidence.reconcile(write(), lambda: now)["status"] == evidence.UNVERIFIED


@pytest.mark.parametrize("missing", ["parent", "child"])
@pytest.mark.parametrize(
    "provider,marker", [("s3", False), ("s3", True), ("gcs", False)]
)
def test_overlapping_inventories_reject_missing_current_key(
    inventories, tmp_path, missing, provider, marker
):
    plan, reports, write, now = inventories
    parent = next(s for s in plan["scopes"] if s["id"] == provider)
    child = deepcopy(parent)
    child.update(id="overlap", report="overlap.json", inventory="overlap.inventory")
    child["scope"]["prefix"] = "vault/b" if provider == "s3" else "cold/o"
    plan["scopes"].append(child)
    reports["overlap"] = deepcopy(reports[provider])
    original = json.loads((tmp_path / parent["inventory"]).read_bytes())
    for name, scope in (("parent", parent), ("child", child)):
        report = reports[scope["id"]]
        inventory = deepcopy(original)
        inventory["prefix"] = report["prefix"] = scope["scope"]["prefix"]
        if name == missing or marker:
            inventory["copies"] = report["copies"] = []
        if provider == "gcs":
            if name != missing:
                for item in (inventory["copies"][0], report["copies"][0]):
                    item["state"] = "live"
                    item.pop("restore_token")
        elif name == missing:
            report["latest_versions"] = []
        elif marker:
            report["latest_versions"][0].update(
                version_id="deleted", delete_marker=True
            )
            report["delete_marker_count"] = 1
        raw = json.dumps(inventory).encode()
        (tmp_path / scope["inventory"]).write_bytes(raw)
        scope["inventory_sha256"] = report["inventory_sha256"] = hashlib.sha256(
            raw
        ).hexdigest()
    result = evidence.reconcile(write(), lambda: now)
    assert result["status"] == evidence.UNVERIFIED
    assert result["fleet"]["unverified_scopes"] == [provider, "overlap"]


@pytest.mark.parametrize("missing", ["parent", "child"])
@pytest.mark.parametrize("provider", ["s3", "gcs"])
def test_overlapping_inventories_require_complete_history(
    inventories, tmp_path, missing, provider
):
    plan, reports, write, now = inventories
    parent = next(s for s in plan["scopes"] if s["id"] == provider)
    child = deepcopy(parent)
    child.update(id="nested", report="nested.json", inventory="nested.inventory")
    child["scope"]["prefix"] = "vault/b" if provider == "s3" else "cold/o"
    plan["scopes"].append(child)
    reports["nested"] = deepcopy(reports[provider])
    original = json.loads((tmp_path / parent["inventory"]).read_bytes())
    sibling = deepcopy(parent)
    sibling.update(id="sibling", report="sibling.json", inventory="sibling.inventory")
    sibling["scope"]["prefix"] = "vault/c" if provider == "s3" else "cold/p"
    plan["scopes"].append(sibling)
    reports["sibling"] = deepcopy(reports[provider])
    for name, scope in (("parent", parent), ("child", child), ("sibling", sibling)):
        report = reports[scope["id"]]
        inventory = deepcopy(original)
        inventory["prefix"] = report["prefix"] = scope["scope"]["prefix"]
        if provider == "s3":
            report["latest_versions"][0].update(version_id="marker", delete_marker=True)
            report["delete_marker_count"] = 1
        if name == "sibling":
            report["copies"] = inventory["copies"] = []
            if provider == "s3":
                report.update(latest_versions=[], delete_marker_count=0)
        elif name != missing:
            for document in (inventory, report):
                extra = deepcopy(document["copies"][0])
                if provider == "s3":
                    extra["version_id"] = "archived"
                else:
                    extra["restore_token"] = "second"
                document["copies"].append(extra)
            if provider == "gcs":
                key = report["retiring_keys"][0]
                report["copies"][-1].update(
                    kms_key_name=key + "/cryptoKeyVersions/1",
                    required_retiring_keys=[key],
                )
                report["status"] = evidence.DEPENDENCY
        raw = json.dumps(inventory).encode()
        (tmp_path / scope["inventory"]).write_bytes(raw)
        scope["inventory_sha256"] = report["inventory_sha256"] = hashlib.sha256(
            raw
        ).hexdigest()
    result = evidence.reconcile(write(), lambda: now, dependency_manifest=True)
    assert result["status"] == evidence.UNVERIFIED
    assert result["fleet"]["unverified_scopes"] == [provider, "nested"]
    assert "dependency_manifest" not in result
    if provider == "gcs":
        target = next(row for row in result["fleet"]["keys"] if row["key"] == key)
        assert target["dependencies"] == [
            dict(
                scope_id="nested" if missing == "parent" else provider,
                name="cold/one",
                generation="12",
                state="soft_deleted",
                restore_token="second",
            )
        ]


@pytest.mark.parametrize("change", [None, "missing", "replacement", "same_as_head"])
@pytest.mark.parametrize("deleted", [False, True])
def test_overlapping_s3_historical_markers(inventories, tmp_path, change, deleted):
    plan, reports, write, now = inventories
    parent = next(s for s in plan["scopes"] if s["id"] == "s3")
    scope = deepcopy(parent)
    scope.update(id="nested", report="nested.json", inventory="nested.inventory")
    plan["scopes"].append(scope)
    report = reports["s3"]
    if deleted:
        report["latest_versions"][0].update(version_id="latest", delete_marker=True)
    report.update(
        delete_marker_count=2 + int(deleted),
        noncurrent_delete_markers=[
            dict(object_key="vault/backup", version_id=version)
            for version in ("older", "recent")
        ],
    )
    nested = reports["nested"] = deepcopy(report)
    inventory = json.loads((tmp_path / parent["inventory"]).read_bytes())
    inventory["prefix"] = scope["scope"]["prefix"] = nested["prefix"] = "vault/b"
    raw = json.dumps(inventory).encode()
    (tmp_path / scope["inventory"]).write_bytes(raw)
    scope["inventory_sha256"] = nested["inventory_sha256"] = hashlib.sha256(
        raw
    ).hexdigest()
    markers = nested["noncurrent_delete_markers"]
    markers.reverse()
    if change == "missing":
        markers.pop()
        nested["delete_marker_count"] -= 1
    elif change == "replacement":
        markers[0]["version_id"] = "different"
    elif change == "same_as_head":
        markers[0]["version_id"] = nested["latest_versions"][0]["version_id"]
    result = evidence.reconcile(write(), lambda: now, dependency_manifest=True)
    assert result["status"] == (
        evidence.CLEAR if change is None else evidence.UNVERIFIED
    )
    assert ("dependency_manifest" in result) == (change is None)
    if change in ("missing", "replacement"):
        assert result["fleet"]["unverified_scopes"] == ["s3", "nested"]


@pytest.mark.parametrize("deleted", [False, True])
def test_overlapping_s3_heads_must_agree(inventories, tmp_path, deleted):
    plan, reports, write, now = inventories
    scope = deepcopy(next(s for s in plan["scopes"] if s["id"] == "s3"))
    inventory = json.loads((tmp_path / scope["inventory"]).read_bytes())
    report = reports["overlap"] = deepcopy(reports["s3"])
    scope.update(id="overlap", report="overlap.json", inventory="overlap.inventory")
    plan["scopes"].append(scope)
    inventory["prefix"] = scope["scope"]["prefix"] = report["prefix"] = "vault/b"
    if deleted:
        report["delete_marker_count"] = 1
    else:
        inventory["copies"][0]["version_id"] = report["copies"][0]["version_id"] = "new"
    report["latest_versions"][0].update(version_id="new", delete_marker=deleted)
    raw = json.dumps(inventory).encode()
    (tmp_path / scope["inventory"]).write_bytes(raw)
    scope["inventory_sha256"] = report["inventory_sha256"] = hashlib.sha256(
        raw
    ).hexdigest()
    result = evidence.reconcile(write(), lambda: now)
    assert result["status"] == evidence.UNVERIFIED
    assert result["fleet"]["unverified_scopes"] == ["s3", "overlap"]


@pytest.mark.parametrize(
    "state,bucket_change,object_change,conflict",
    [
        ("soft_deleted", {}, {}, False),
        ("soft_deleted", {"bucket_created_at": "2026-03-02T00:00:00Z"}, {}, True),
        ("soft_deleted", {"bucket_metageneration": "4"}, {}, True),
        ("soft_deleted", {}, {"state": "noncurrent"}, True),
        ("soft_deleted", {}, {"deleted_at": "2026-05-03T09:00:00Z"}, True),
        ("soft_deleted", {}, {"metageneration": "6"}, True),
        ("soft_deleted", {}, {"size_bytes": 1025}, True),
        ("soft_deleted", {}, {"generation": "13", "size_bytes": 1025}, True),
        ("noncurrent", {}, {"generation": "13"}, True),
        ("live", {}, {}, False),
        ("live", {}, {"generation": "13"}, True),
        ("live", {}, {"generation": "13", "state": "noncurrent"}, True),
    ],
)
def test_gcs_fleet_reconciles_bucket_and_object_revisions(
    inventories, tmp_path, state, bucket_change, object_change, conflict
):
    plan, reports, write, now = inventories
    primary = next(s for s in plan["scopes"] if s["id"] == "gcs")
    inventory = json.loads((tmp_path / primary["inventory"]).read_bytes())
    original = reports["gcs"]
    original.update(bucket_created_at="2026-03-01T00:00:00Z", bucket_metageneration="3")
    original["copies"][0].update(metageneration="5", size_bytes=1024)
    # Retain the same provider identity across the state transition. A
    # separate soft-delete token identifies an independent recoverable copy.
    original["copies"][0]["state"] = inventory["copies"][0]["state"] = state
    original["copies"][0].pop("restore_token")
    inventory["copies"][0].pop("restore_token")
    raw = json.dumps(inventory).encode()
    (tmp_path / primary["inventory"]).write_bytes(raw)
    primary["inventory_sha256"] = original["inventory_sha256"] = hashlib.sha256(
        raw
    ).hexdigest()

    scope = deepcopy(primary)
    report = reports["overlap"] = deepcopy(original)
    scope.update(id="overlap", report="overlap.json", inventory="overlap.inventory")
    plan["scopes"].append(scope)
    inventory["prefix"] = scope["scope"]["prefix"] = report["prefix"] = ""
    report.update(bucket_change)
    report["copies"][0].update(object_change)
    for key, value in object_change.items():
        if key in inventory["copies"][0]:
            inventory["copies"][0][key] = value
    raw = json.dumps(inventory).encode()
    (tmp_path / scope["inventory"]).write_bytes(raw)
    scope["inventory_sha256"] = report["inventory_sha256"] = hashlib.sha256(
        raw
    ).hexdigest()
    result = evidence.reconcile(write(), lambda: now)
    status = evidence.UNVERIFIED if conflict else evidence.CLEAR
    assert result["status"] == status
    assert all(row["status"] == status for row in result["fleet"]["keys"])
    assert result["fleet"]["unverified_scopes"] == (
        ["gcs", "overlap"] if conflict else []
    )


@pytest.mark.parametrize(
    "scope,change",
    [
        ("local", lambda r: r["copies"][0].update(ref="other")),
        ("local", lambda r: r["copies"][0].update(expected_sha256="aa" * 32)),
        ("ebs", lambda r: r.update(snapshots=[])),
        ("ebs", lambda r: r.pop("ebs_default_uses_retiring_key")),
        ("ebs", lambda r: r.update(ebs_default_uses_retiring_key=True)),
        ("ebs", lambda r: r.update(ebs_default_kms_key_arn=None)),
        ("ebs", lambda r: r.update(ebs_default_kms_key_arn="alias/current")),
        ("ebs", lambda r: r.update(ebs_default_key_reference="alias/aws/ebs")),
        (
            "ebs",
            lambda r: r.update(
                ebs_default_key_reference="arn:aws:kms:us-west-2:111111111111:key/previous"
            ),
        ),
        ("s3", lambda r: r.update(bucket_key_arn="alias/current")),
        ("ebs", lambda r: r["snapshots"][0].update(kms_key_arn=None)),
        ("vaults", lambda r: r["vaults"][0].update(recovery_points=[])),
        ("view", lambda r: r.update(vaults=[])),
        ("s3", lambda r: r.update(copies=[])),
        ("s3", lambda r: r.pop("bucket_default_uses_retiring_key")),
        ("s3", lambda r: r.update(bucket_default_uses_retiring_key=True)),
        ("s3", lambda r: r["copies"][0].update(recovery_profile="other")),
        ("s3", lambda r: r["copies"][0].update(sha256="ab" * 31 + "cc")),
        ("gcs", lambda r: r.update(copies=[])),
        ("gcs", lambda r: r["copies"][0].update(restore_token="other")),
        ("gcs", lambda r: r.update(bucket_metageneration="2")),
        ("gcs", lambda r: r.update(bucket_created_at="2026-03-01T00:00:00Z")),
        ("gcs", lambda r: r["copies"][0].update(metageneration="0")),
        ("gcs", lambda r: r["copies"][0].update(size_bytes=True)),
        ("gcs", lambda r: r["copies"][0].update(size_bytes=-1)),
    ],
)
def test_version_three_rejects_incomplete_reports_with_valid_digests(
    inventories, scope, change
):
    _, reports, write, now = inventories
    change(reports[scope])
    result = evidence.reconcile(write(), lambda: now)
    assert result["status"] == evidence.UNVERIFIED
    assert scope in result["fleet"]["unverified_scopes"]
    assert all(row["status"] == evidence.UNVERIFIED for row in result["fleet"]["keys"])


@pytest.mark.parametrize("default", [False, True])
@pytest.mark.parametrize("region", ["us-west-2", "us-east-1"])
def test_s3_fleet_requires_regional_storage_keys(
    inventories, tmp_path, default, region
):
    plan, reports, write, now = inventories
    scope = next(s for s in plan["scopes"] if s["id"] == "s3")
    report = reports["s3"]
    # A different account may own the key. Even a multi-region key needs
    # a regional ARN, including when both audit and inventory agree.
    arn = f"arn:aws:kms:{region}:222222222222:key/mrk-shared"
    if default:
        report["bucket_key_arn"] = arn
    else:
        path = tmp_path / scope["inventory"]
        inventory = json.loads(path.read_bytes())
        inventory["copies"][0]["kms_key_arn"] = report["copies"][0]["kms_key_arn"] = arn
        raw = json.dumps(inventory).encode()
        path.write_bytes(raw)
        scope["inventory_sha256"] = report["inventory_sha256"] = hashlib.sha256(
            raw
        ).hexdigest()
    result = evidence.reconcile(write(), lambda: now, dependency_manifest=True)
    valid = region == report["region"]
    status = evidence.CLEAR if valid else evidence.UNVERIFIED
    assert result["status"] == status
    assert all(row["status"] == status for row in result["fleet"]["keys"])
    assert result["fleet"]["unverified_scopes"] == ([] if valid else ["s3"])
    assert ("dependency_manifest" in result) is valid


@pytest.mark.parametrize("explicit", [False, True])
@pytest.mark.parametrize("region", ["us-west-2", "us-east-1"])
def test_ebs_default_key_matches_audited_region(inventories, explicit, region):
    _, reports, write, now = inventories
    # A direct key may be shared by another account. An ARN from a different
    # region cannot establish the scoped default even if both fields agree.
    arn = f"arn:aws:kms:{region}:222222222222:key/current"
    reports["ebs"]["ebs_default_kms_key_arn"] = arn
    if explicit:
        reports["ebs"]["ebs_default_key_reference"] = arn
    result = evidence.reconcile(write(), lambda: now)
    expected = evidence.CLEAR if region == "us-west-2" else evidence.UNVERIFIED
    assert result["status"] == expected
    assert result["fleet"]["unverified_scopes"] == (
        [] if expected == evidence.CLEAR else ["ebs"]
    )
    assert all(row["status"] == expected for row in result["fleet"]["keys"])


@pytest.mark.parametrize("resolved", [False, True])
def test_fleet_recognizes_aws_managed_ebs_default(inventories, resolved):
    _, reports, write, now = inventories
    prefix = "arn:aws:kms:us-west-2:111111111111:"
    reports["ebs"].update(
        ebs_default_key_reference=(prefix if resolved else "") + "alias/aws/ebs",
        ebs_default_kms_key_arn=prefix + "key/abcdef" if resolved else None,
    )
    result = evidence.reconcile(write(), lambda: now, dependency_manifest=True)
    assert result["status"] == evidence.CLEAR, result
    default = manifest_scopes(result)["ebs"]["resources"][-1]
    assert default["resource"] == {"default": "ebs"}
    assert [component["key_reference"] for component in default["components"]] == (
        [prefix + "key/abcdef"] if resolved else []
    )


@pytest.mark.parametrize("flag", [False, 1, "true", None, True])
def test_fleet_pinning_requires_explicit_true_and_complete_pins(inventories, flag):
    plan, _, write, now = inventories
    plan["require_audit_pins"] = flag
    with pytest.raises(ValueError, match="audit digest" if flag is True else "version"):
        evidence.reconcile(write(), lambda: now)


@pytest.mark.parametrize("identity", ["local", "s3", "gcs", "ebs", "vaults", "view"])
def test_audit_digest_binds_exact_report_and_blocks_clearance(inventories, identity):
    plan, _, write, now = inventories
    path = write()
    entry = next(scope for scope in plan["scopes"] if scope["id"] == identity)
    report = path.parent / entry["report"]
    plan["require_audit_pins"] = True
    for scope in plan["scopes"]:
        scope["report_sha256"] = hashlib.sha256(
            (path.parent / scope["report"]).read_bytes()
        ).hexdigest()
    result = evidence.reconcile(write(), lambda: now, dependency_manifest=True)
    assert result["status"] == evidence.CLEAR
    assert manifest_scopes(result)[identity]["report_sha256"] == entry["report_sha256"]
    report.write_bytes(report.read_bytes() + b" ")
    result = evidence.reconcile(path, lambda: now, dependency_manifest=True)
    assert result["status"] == evidence.UNVERIFIED
    # A cross-account view also depends on its owning vault.
    expected = ["vaults", "view"] if identity == "vaults" else [identity]
    assert result["fleet"]["unverified_scopes"] == expected
    assert all(row["status"] == evidence.UNVERIFIED for row in result["fleet"]["keys"])
    assert "dependency_manifest" not in result
    entry["report_sha256"] = None
    with pytest.raises(ValueError, match="invalid or missing retirement audit digest"):
        evidence.reconcile(write(), lambda: now)


def test_version_three_requires_inventory_and_rechecks_its_digest(inventories):
    plan, reports, write, now = inventories
    path = write()
    (path.parent / "gcs.inventory.json").write_text("{}")
    reports["local"]["copies"][0]["wrapping_key_id"] = "previous"
    result = evidence.reconcile(write(), lambda: now)
    assert result["status"] == evidence.UNVERIFIED
    assert result["fleet"]["unverified_scopes"] == ["gcs"]
    assert result["fleet"]["keys"][1]["dependencies"][0]["scope_id"] == "local"
    del plan["scopes"][0]["inventory"]
    with pytest.raises(ValueError):
        evidence.reconcile(write(), lambda: now)


def test_version_three_rechecks_inventories_after_reconciliation(
    inventories, monkeypatch, capsys
):
    _, _, write, _ = inventories
    path = write()
    summarize = evidence.fleet_status

    def mutate(*args):
        result = summarize(*args)
        (path.parent / "ebs.inventory.json").write_text("{}")
        return result

    monkeypatch.setattr(evidence, "fleet_status", mutate)
    assert verifier.main(["--dependency-manifest", str(path)]) == 2
    result = json.loads(capsys.readouterr().out)
    assert result["status"] == evidence.UNVERIFIED
    assert "fleet" not in result
    assert "dependency_manifest" not in result


@pytest.mark.parametrize(
    "fmt,planned,actual,incomplete",
    [
        (
            "managed_afe",
            dict(tables=["a", "b"], ordinary_tables=["c"]),
            dict(tables=[{"table": "b"}, {"table": "a"}], ordinary_tables=["c"]),
            dict(tables=[{"table": "a"}]),
        ),
        (
            "native_primary_afe",
            dict(native_primary_owners=[dict(group_id=8, owner="node")]),
            dict(
                native_primaries=[
                    dict(group_id=8, envelope_sha256="42" * 32, wrapping_key_id="inner")
                ]
            ),
            dict(native_primaries=[dict(group_id=9)]),
        ),
        (
            "raft_ordinary_state",
            dict(descriptor=dict(group=42, snapshots=[])),
            dict(descriptor=dict(group=42, snapshots=[], cohort=None, scope=None)),
            dict(descriptor=dict(group=43, snapshots=[], cohort=None, scope=None)),
        ),
        (
            "afe",
            dict(disposition="destroyed"),
            dict(status="destruction_confirmed"),
            dict(status="verified_other_key"),
        ),
    ],
)
def test_local_inventory_binds_components_and_destruction(
    fmt, planned, actual, incomplete
):
    identity = dict(ref="retained", format=fmt)
    expected = dict(**identity, sha256="aa" * 32, path="copy", **planned)
    raw = json.dumps(dict(version=1, copies=[expected])).encode()
    row = dict(**identity, expected_sha256=expected["sha256"], object_id="ef" * 16)
    row.update(status="verified_other_key")
    row.update(actual)
    evidence.match_local_inventory(raw, {"copies": [row]})
    row.update(incomplete)
    with pytest.raises(ValueError):
        evidence.match_local_inventory(raw, {"copies": [row]})


@pytest.mark.parametrize(
    "change",
    [
        "signer",
        "manifest",
        "repository",
        "generation",
        "backup_id",
        "new_signatures",
        "new_policy",
    ],
)
def test_native_repository_generation_pins_one_signer_pair_across_scopes(
    inventories, tmp_path, change
):
    plan, reports, write, now = inventories
    original = next(entry for entry in plan["scopes"] if entry["id"] == "local")
    for name in ("daily", "weekly"):
        root = str(tmp_path / name)
        entry = dict(
            deepcopy(original),
            id=name,
            inventory=name + ".inventory.json",
            report=name + ".json",
        )
        entry["scope"].update(directory_envelope_roots=[], repository_roots=[root])
        report = reports[name] = dict(
            deepcopy(reports["local"]),
            directory_envelope_coverage=[],
            repository_coverage=[
                dict(path=root, status="verified", manifest_count=1, blob_count=2)
            ],
        )
        plan["scopes"].append(entry)
        manifest = hashlib.sha256(name.encode()).hexdigest()
        identity = dict(
            format="native_repository",
            ref=name,
            manifest_trust=dict(
                manifest_trust(),
                signature_set_sha256=hashlib.sha256(
                    (name + ".sigset").encode()
                ).hexdigest(),
            ),
        )
        item = dict(
            **identity,
            path=name,
            sha256=manifest,
            policy="policy",
            signature_set=name + ".sigset",
        )
        row = dict(
            **identity,
            backup_id=name,
            expected_sha256=manifest,
            manifest_sha256=manifest,
            verified_object_count=2,
            manifest_policy_generation=3,
            status="verified_other_key",
            wrappers=[
                dict(
                    path="catalog.afe",
                    role="catalog",
                    content_sha256="aa" * 32,
                    stream_id="aa" * 16,
                    wrapping_key_id="catalog",
                ),
                dict(
                    path="shard-1.afe",
                    role="encrypted_shard",
                    content_sha256="bb" * 32,
                    stream_id="bb" * 16,
                    wrapping_key_id="shard",
                ),
            ],
        )
        report["copies"] = [row]
        path = tmp_path / entry["inventory"]
        path.write_text(json.dumps(dict(version=1, copies=[item])))
        entry["inventory_sha256"] = report["inventory_sha256"] = hashlib.sha256(
            path.read_bytes()
        ).hexdigest()
    assert evidence.reconcile(write(), lambda: now)["status"] == evidence.CLEAR
    # Keep the second audit and its independent inventory consistent. The
    # conflict can only be detected by comparing the two retained scopes.
    first = reports["daily"]["copies"][0]
    trust = row["manifest_trust"]
    if change == "signer":
        trust["slhdsa_key_sha256"] = "fe" * 32
    else:
        if change != "manifest":
            row["manifest_sha256"] = row["expected_sha256"] = item["sha256"] = first[
                "manifest_sha256"
            ]
            if change != "backup_id":
                row["backup_id"] = first["backup_id"]
        if change in ("manifest", "repository", "generation"):
            trust["signature_set_sha256"] = first["manifest_trust"][
                "signature_set_sha256"
            ]
        if change == "repository":
            trust["repository_id"] = "fe" * 32
        elif change in ("generation", "new_policy"):
            trust["generation"] = row["manifest_policy_generation"] = 4
    path.write_text(json.dumps(dict(version=1, copies=[item])))
    entry["inventory_sha256"] = report["inventory_sha256"] = hashlib.sha256(
        path.read_bytes()
    ).hexdigest()
    result = evidence.reconcile(write(), lambda: now, dependency_manifest=True)
    if change in ("new_signatures", "new_policy"):
        assert result["status"] == evidence.CLEAR
        scopes = manifest_scopes(result)
        for name in ("daily", "weekly"):
            (entry,) = scopes[name]["resources"]
            (receipt,) = reports[name]["copies"]
            assert entry["manifest_trust"] == receipt["manifest_trust"]
            assert entry["backup_id"] == receipt["backup_id"]
            assert entry["sha256"] == receipt["manifest_sha256"]
        return
    assert result["status"] == evidence.UNVERIFIED
    assert "dependency_manifest" not in result
    assert set(result["fleet"]["unverified_scopes"]) == {"daily", "weekly"}


@pytest.mark.parametrize(
    "changed",
    ["object_id", "wrapping_key_id", "owner", "envelope_cipher", "index_format"],
)
def test_same_envelope_requires_one_fleet_binding(inventories, tmp_path, changed):
    from copy import deepcopy

    plan, reports, write, now = inventories
    original = next(entry for entry in plan["scopes"] if entry["id"] == "local")
    scope = deepcopy(original)
    root = str(tmp_path / "replica-two")
    scope.update(id="second", inventory="second.inventory.json", report="second.json")
    scope["scope"]["directory_envelope_roots"] = [root]
    plan["scopes"].append(scope)
    reports["local"]["copies"][0].update(
        envelope_cipher="aes256-gcm",
        index_format="primary",
        required_wal_cipher="aes256-gcm",
    )
    report = reports["second"] = deepcopy(reports["local"])
    report["directory_envelope_coverage"][0]["path"] = root
    raw = (tmp_path / original["inventory"]).read_bytes()
    path = tmp_path / scope["inventory"]
    path.write_bytes(raw)
    assert evidence.reconcile(write(), lambda: now)["status"] == evidence.CLEAR
    if changed == "envelope_cipher":
        report["copies"][0][changed] = "unsupported"
    elif changed == "index_format":
        report["copies"][0][changed] = "graph"
    elif changed == "owner":
        inventory = json.loads(raw)
        inventory["copies"][0]["owner"] = "another voter"
        raw = json.dumps(inventory).encode()
        path.write_bytes(raw)
        scope["inventory_sha256"] = report["inventory_sha256"] = hashlib.sha256(
            raw
        ).hexdigest()
    else:
        report["copies"][0][changed] = "ff" * 16
    result = evidence.reconcile(write(), lambda: now)
    assert result["status"] == evidence.UNVERIFIED
    assert set(result["fleet"]["unverified_scopes"]) == (
        {"second"} if changed == "envelope_cipher" else {"local", "second"}
    )
    assert all(key["status"] == evidence.UNVERIFIED for key in result["fleet"]["keys"])


def test_referenced_envelope_requires_one_generation_per_inventory(
    inventories, tmp_path
):
    plan, reports, write, now = inventories
    scope = next(item for item in plan["scopes"] if item["id"] == "local")
    inventory = tmp_path / scope["inventory"]
    document = json.loads(inventory.read_bytes())
    report = reports["local"]
    key = report["copies"][0]
    shared = dict(
        ref="segment",
        format="directory_wal_segment",
        lane="main",
        segment=9,
        envelope_sha256=key["expected_sha256"],
    )
    item = dict(
        **shared,
        path="segment",
        owner="node",
        envelope=document["copies"][0]["path"],
        sha256="da" * 32,
    )
    row = dict(
        **shared,
        expected_sha256=item["sha256"],
        object_id=key["object_id"],
        wrapping_key_id=key["wrapping_key_id"],
        status="verified_other_key",
        wal_cipher_counts={"aes256-gcm": 1},
    )
    document["copies"].append(item)
    report["copies"].append(row)

    def verify():
        raw = json.dumps(document).encode()
        inventory.write_bytes(raw)
        scope["inventory_sha256"] = report["inventory_sha256"] = hashlib.sha256(
            raw
        ).hexdigest()
        return evidence.reconcile(write(), lambda: now)

    assert verify()["status"] == evidence.CLEAR
    # Distinct pins are legitimate across rewraps, never within one audit.
    item["envelope_sha256"] = row["envelope_sha256"] = "db" * 32
    assert verify()["fleet"]["unverified_scopes"] == ["local"]


def test_payload_reference_still_conflicts_with_a_destroyed_mount(tmp_path):
    item = dict(
        format="directory_wal_segment",
        path="retained/segment",
        envelope="before/directory.key",
        sha256="01" * 32,
    )
    bindings = dict(
        snapshot_audit.retained_path_bindings(
            tmp_path, item, {"envelope_sha256": "02" * 32}, "03" * 32
        )
    )
    missing = ("retained_absence", tmp_path / "before")
    bindings[missing] = None
    # The payload survived elsewhere, but its envelope did not.
    assert set(evidence.inventory_walk_conflicts(bindings, set())) == {
        missing,
        ("retained_envelope", tmp_path / item["envelope"], "03" * 32),
    }


def test_payload_envelope_must_belong_to_the_covered_directory_walk(tmp_path):
    root = tmp_path / "stopped"
    path = root / "retained/wal/directory.key"
    item = dict(
        format="directory_wal_segment",
        path="detached/segment",
        envelope=str(path),
        sha256="01" * 32,
    )
    bindings = dict(
        snapshot_audit.retained_path_bindings(
            tmp_path, item, {"envelope_sha256": "02" * 32}, "03" * 32
        )
    )
    walk = ("directory_walk", root)
    bindings[walk] = frozenset({root / "live/directory.key"})
    assert set(evidence.inventory_walk_conflicts(bindings, set())) == {
        walk,
        ("retained_envelope", path, "03" * 32),
    }
    # An independent payload audit can precede a rewrap at this location.
    bindings[walk] |= {path}
    bindings[("retained_path", path)] = "04" * 32
    assert not list(evidence.inventory_walk_conflicts(bindings, set()))


def test_archive_walk_reconciles_other_approved_scopes(tmp_path):
    root = tmp_path / "cold"
    first = ("retained_path", root / "daily.afe")
    second = ("retained_path", root / "historical/offline.afe")
    walk = ("archive_walk", root)
    bindings = {
        first: "02" * 32,
        second: "02" * 32,
        ("retained_path", tmp_path / "elsewhere.afe"): "02" * 32,
        walk: frozenset({first[1]}),
    }
    assert set(evidence.inventory_walk_conflicts(bindings, set())) == {walk, second}
    bindings[walk] |= {second[1]}
    assert not list(evidence.inventory_walk_conflicts(bindings, set()))


def _assert_wal_files_survive_reconciliation(base, entry, report, files):
    bindings = dict(
        evidence.match_local_inventory(
            (base / entry["inventory"]).read_bytes(), report, inventory_dir=base
        )
    )
    assert not list(evidence.inventory_walk_conflicts(bindings, set()))
    for path, digest in files.items():
        live = ("retained_path", path)
        assert bindings[live] == digest
        # A separate destruction record cannot clear a selected image,
        # generation selector or archived cut while its WAL remains live.
        missing = ("retained_absence", path)
        conflict = evidence.inventory_walk_conflicts({**bindings, missing: None}, set())
        assert set(conflict) == {missing, live}


@pytest.mark.parametrize(
    "backend,member",
    [
        ("raft", "node-4/snapshots/state-28-3.snap.tmp-123"),
        ("raft", "node-4/snapshots/retained/interrupted.afe"),
        ("raft", "node-4/transport/17-1-4-27-2.v2.part"),
        ("raft", "node-4/transport/managed-79-" + "ab" * 32 + ".v2"),
        ("raft", "node-4/transport/cohort-v1-" + "cd" * 32 + ".v2.part/offline.afe"),
        ("raft", "node-4/retained/directory.key"),
        ("raft", "node-4/retained/directory.key/offline.afe"),
        ("quepaxa", "node-5/wal/directory.key"),
        ("quepaxa", "node-5-quepaxa-epoch-3/wal/directory.key/offline.afe"),
        ("quepaxa", "node-4/quepaxa-snapshot-download.v1.partial"),
        ("quepaxa", "node-4/quepaxa-learner-source.v1.partial/backup.afe"),
        ("quepaxa", "node-4/quepaxa-voter-wal.v1"),
        ("quepaxa", "node-4/quepaxa-compaction-snapshot.v1"),
        ("quepaxa", "node-5-learner.partial"),
        ("quepaxa", "node-5-learner.partial/backup.afe"),
        ("quepaxa", "node-5-learner-" + "ab" * 32 + ".snapshot"),
        ("quepaxa", "node-4-quepaxa-epoch-3/quepaxa-voter-snapshot.partial"),
        ("quepaxa", "node-4-quepaxa-epoch-3/wal/quepaxa-handoff-archive.v1"),
    ],
)
@pytest.mark.parametrize("kind", ["afe", "archives", "empty_archives"])
def test_complete_voter_walk_rejects_unlisted_detached_transfer(
    directory_walk_plan, tmp_path, backend, member, kind
):
    plan, reports, write, now = directory_walk_plan
    local = next(scope for scope in plan["scopes"] if scope["id"] == "local")
    mirror = deepcopy(local)
    mirror.update(id="mirror", inventory="mirror.inventory", report="mirror.json")
    mirror["scope"]["directory_envelope_roots"] = []
    plan["scopes"].insert(0, mirror)
    plan["require_audit_pins"] = True
    audit = reports["mirror"] = deepcopy(reports["local"])
    audit["directory_envelope_coverage"] = []
    group = tmp_path / "removed/group-17"
    voter = group / "node-4"
    inventory = tmp_path / local["inventory"]
    document = json.loads(inventory.read_bytes())
    wal = document["copies"][0]
    coverage = dict(path=str(voter), status="verified", envelope_count=1)
    if backend == "raft":
        wal.update(
            path=str(voter / "raft-log/state-wal/directory.key"),
            owner=f"antfly/data-raft/wal/v1/{'ef' * 16}/17/4",
        )
        coverage["raft_snapshot_refs"] = []
    else:
        wal.update(
            path=str(voter / "wal/directory.key"),
            owner=f"quepaxa-wal/{'61' * 32}/7/17/1/4",
        )
        coverage["quepaxa_siblings_sha256"] = canonical_json_sha256(
            {"node-4/wal/directory.key": [wal["sha256"], None, None]}
        )
    local["scope"]["directory_envelope_roots"].append(str(voter))
    reports["local"]["directory_envelope_coverage"].append(coverage)
    inventory.write_text(json.dumps(document))
    digest = hashlib.sha256(inventory.read_bytes()).hexdigest()
    local["inventory_sha256"] = reports["local"]["inventory_sha256"] = digest

    def reconcile(path):
        if kind == "empty_archives":
            # A directory at a reserved transfer name is an interruption
            # even when the only recovered file lives on another disk.
            empty = path
            empty.mkdir(parents=True, exist_ok=True)
            path = tmp_path / "offline.afe"
        path.parent.mkdir(parents=True, exist_ok=True)
        path.write_bytes(b"retained payload")
        sha = hashlib.sha256(path.read_bytes()).hexdigest()
        copy = dict(ref="offline", format="afe", path=str(path), sha256=sha)
        if kind == "empty_archives":
            mirror["retained_roots"] = {
                str(empty): dict(kind="archives", refs=[]),
                str(path): dict(kind="afe", refs=["offline"]),
            }
        else:
            root = path.parent if kind == "archives" else path
            mirror["retained_roots"] = {str(root): dict(kind=kind, refs=["offline"])}
        raw = json.dumps(dict(version=1, copies=[copy])).encode()
        (tmp_path / mirror["inventory"]).write_bytes(raw)
        mirror["inventory_sha256"] = audit["inventory_sha256"] = hashlib.sha256(
            raw
        ).hexdigest()
        audit["copies"] = [
            dict(
                ref="offline",
                format="afe",
                expected_sha256=sha,
                object_id="ef" * 16,
                wrapping_key_id="new",
                status="verified_other_key",
            )
        ]
        for entry in plan["scopes"]:
            entry["report_sha256"] = hashlib.sha256(
                json.dumps(reports[entry["id"]]).encode()
            ).hexdigest()
        return evidence.reconcile(write(), lambda: now, dependency_manifest=True)

    # The same independently approved file on a separate disk is valid.
    result = reconcile(tmp_path / "mirror/group-17" / member)
    assert result["status"] == evidence.CLEAR, result["scopes"]
    assert "dependency_manifest" in result
    result = reconcile(group / member)
    assert result["status"] == evidence.UNVERIFIED, result["scopes"]
    assert set(result["fleet"]["unverified_scopes"]) == {"local", "mirror"}
    assert "dependency_manifest" not in result

    if backend == "raft" and kind == "empty_archives" and "/snapshots/" in member:
        # Recovery plans use the per-WAL index for payloads. It must also
        # retain namespace evidence, including a voter with no current cut.
        bindings = dict(
            evidence.match_local_inventory(
                inventory.read_bytes(),
                reports["local"],
                inventory_dir=tmp_path,
                raft_packages=evidence.RaftSnapshotIndex(),
            )
        )
        root = voter / "snapshots"
        walk = ("archive_walk", group / member)
        assert set(
            evidence.inventory_walk_conflicts({**bindings, walk: frozenset()}, set())
        ) == {walk, ("raft_voter_snapshots", root)}
        for directory in (root, root / "retained"):
            allowed = {**bindings, ("archive_walk", directory): frozenset()}
            assert not list(evidence.inventory_walk_conflicts(allowed, set()))


@pytest.mark.parametrize(
    "change",
    [
        "relative",
        "parent",
        "overlap",
        "duplicate",
        "missing",
        "extra",
        "unknown",
        "null",
    ],
)
def test_rejects_ambiguous_retained_root_approvals(change):
    from recovery import retained_roots

    archive = dict(kind="archives", refs=["daily", "offline"])
    loose = dict(kind="afe", refs=["mirror"])
    roots = {"/cold": archive, "/other": loose}
    if change == "relative":
        roots["other"] = roots.pop("/other")
    elif change == "parent":
        roots["/cold/../other"] = roots.pop("/other")
    elif change == "overlap":
        roots["/cold/mirror.afe"] = roots.pop("/other")
    elif change == "duplicate":
        loose["refs"] = ["daily"]
    elif change == "missing":
        loose["refs"] = []
    elif change == "extra":
        loose["wildcard"] = True
    elif change == "unknown":
        archive["kind"] = "unsupported"
    elif change == "null":
        roots = None
    with pytest.raises(ValueError):
        retained_roots.validate(roots)


@pytest.mark.parametrize(
    "fmt,identity,details,change",
    [
        ("directory_wal_segment", dict(lane="main", segment=9), {}, dict(segment=8)),
        (
            "directory_wal_segment",
            dict(lane="main", segment=9, lsm_scope="graph_forward", index_name="links"),
            {},
            dict(lsm_scope="graph_reverse"),
        ),
        (
            "directory_manifest_artifact",
            dict(
                kind="journal",
                manifest_id=2,
                sequence=3,
                lsm_scope="graph_reverse",
                index_name="links",
            ),
            {},
            dict(lsm_scope="graph_forward"),
        ),
        (
            "directory_index_artifact",
            dict(
                kind="lsm_run",
                artifact_id=3,
                lsm_scope="graph_forward",
                index_name="links",
            ),
            dict(index_cipher="aes256-gcm"),
            dict(lsm_scope="graph_reverse"),
        ),
        (
            "directory_index_wal",
            dict(
                kind="hbc_posting", index_name="dense", generation=3, committed_bytes=64
            ),
            {},
            dict(index_name="other"),
        ),
        (
            "directory_manifest_artifact",
            dict(kind="journal", manifest_id=2, sequence=3),
            {},
            dict(sequence=4),
        ),
        (
            "directory_source_artifact",
            dict(source_pin="bc" * 32),
            dict(source_cipher="aes256-gcm", logical_bytes=4096, size_bytes=4192),
            dict(source_cipher="unsupported"),
        ),
        (
            "directory_source_artifact",
            dict(source_pin="bc" * 32),
            dict(source_cipher="aes256-gcm", logical_bytes=4096, size_bytes=4192),
            dict(source_pin="de" * 32),
        ),
        (
            "directory_source_control",
            dict(control_name="GC_DEADLINE"),
            dict(control_cipher="aes256-gcm"),
            dict(control_cipher="unsupported"),
        ),
        (
            "directory_index_control",
            dict(kind="exact_vector"),
            dict(
                control_cipher="aes256-gcm",
                active_extent=dict(generation=1, committed_bytes=0),
                sealed_extents=[],
                segments=[],
            ),
            dict(active_extent=dict(generation=2, committed_bytes=0)),
        ),
        (
            "directory_index_artifact",
            dict(kind="exact_vector_block", artifact_id=3, shard=4),
            dict(index_cipher="aes256-gcm", admission_checksum=7),
            dict(admission_checksum=8),
        ),
        (
            "directory_index_artifact",
            dict(kind="text_segment", artifact_id=2, index_name="body"),
            dict(index_cipher="aes256-gcm"),
            dict(object_id="03" * 16),
        ),
    ],
)
def test_identical_directory_artifacts_across_rewraps(
    inventories, tmp_path, fmt, identity, details, change
):
    plan, reports, write, now = inventories
    template = next(s for s in plan["scopes"] if s["id"] == "local")
    if fmt in ("directory_wal_segment", "directory_index_wal"):
        details = {"wal_cipher_counts": {"aes256-gcm": 1}}
    if fmt == "directory_manifest_artifact":
        details = {"manifest_cipher_counts": {"aes256-gcm": 1}}

    def add(name, digest, key):
        scope = deepcopy(template)
        scope.update(id=name, report=name + ".json", inventory=name + ".inventory")
        scope["scope"]["directory_envelope_roots"] = []
        scope["retained_roots"] = {str(tmp_path / name): {"kind": fmt, "refs": [name]}}
        plan["scopes"].append(scope)
        report = reports[name] = deepcopy(reports["local"])
        report["directory_envelope_coverage"] = []
        common = dict(ref=name, format=fmt, envelope_sha256=digest * 32, **identity)
        item = dict(
            **common,
            path=name,
            envelope="directory.key",
            owner="node",
            sha256="da" * 32,
        )
        row = dict(
            **common,
            **details,
            expected_sha256=item["sha256"],
            object_id="02" * 16,
            wrapping_key_id=key,
            status="verified_other_key",
        )
        report["copies"] = [row]

        def pin():
            raw = json.dumps(dict(version=1, copies=[item])).encode()
            (tmp_path / scope["inventory"]).write_bytes(raw)
            scope["inventory_sha256"] = report["inventory_sha256"] = hashlib.sha256(
                raw
            ).hexdigest()

        pin()
        return item, row, pin

    # The ciphertext and store survive a rewrap, but their authenticated
    # metadata cannot change even if both keys are current.
    first, original, pin_first = add("before", "db", "current")
    item, row, pin = add("after", "dc", "new")
    original["envelope_cipher"] = "aes256-gcm"
    row["envelope_cipher"] = "aes256-gcm"
    if fmt == "directory_source_artifact":
        for copy in (original, row):
            copy["key_dependency"] = dict(
                version=1,
                scope="antfly/directory-primary-key/v1",
                role="directory",
                member="node",
                revision=1,
                key_reference=copy["wrapping_key_id"],
                key_version=None,
                cipher=copy["envelope_cipher"],
                recovery="cold_reopen_and_read",
            )
        descriptor = row.pop("key_dependency")
        assert evidence.reconcile(write(), lambda: now)["status"] == evidence.UNVERIFIED
        row["key_dependency"] = dict(descriptor, member="another-node")
        assert evidence.reconcile(write(), lambda: now)["status"] == evidence.UNVERIFIED
        row["key_dependency"] = descriptor
        legacy = dict(next(s for s in plan["scopes"] if s["id"] == "after"))
        del legacy["inventory"]
        start = evidence.timestamp(plan["not_before"])
        with pytest.raises(ValueError, match="pinned inventory"):
            evidence.match_report(legacy, reports["after"], start, now, now, None)
    assert evidence.reconcile(write(), lambda: now)["status"] == evidence.CLEAR

    if fmt == "directory_wal_segment":
        original["size_bytes"] = 1024
        row["size_bytes"] = 1025
        assert evidence.reconcile(write(), lambda: now)["fleet"][
            "unverified_scopes"
        ] == ["before", "after"]
        del original["size_bytes"], row["size_bytes"]

    # Identical envelope bytes must report the same wrapping key.
    item["envelope_sha256"] = row["envelope_sha256"] = original["envelope_sha256"]
    pin()
    result = evidence.reconcile(write(), lambda: now)
    assert result["fleet"]["unverified_scopes"] == ["before", "after"]
    item["envelope_sha256"] = row["envelope_sha256"] = "dc" * 32
    row["wrapping_key_id"] = "new"
    if fmt == "directory_source_artifact":
        row["key_dependency"]["key_reference"] = "new"
    row.update(change)
    item.update({k: v for k, v in change.items() if k in identity})
    pin()
    result = evidence.reconcile(write(), lambda: now)
    assert result["status"] == evidence.UNVERIFIED
    assert result["fleet"]["unverified_scopes"] == (
        ["after"] if "unsupported" in change.values() else ["before", "after"]
    )

    # A conflicting observation cannot erase a known dependency selected
    # only by the S3 scope.
    original["wrapping_key_id"] = "previous"
    if fmt == "directory_source_artifact":
        original["key_dependency"]["key_reference"] = "previous"
    result = evidence.reconcile(write(), lambda: now)
    assert result["status"] == evidence.UNVERIFIED
    previous = next(key for key in result["fleet"]["keys"] if key["key"] == "previous")
    assert previous["dependencies"] == [
        dict(scope_id="before", ref="before", format=fmt)
    ]

    if fmt == "directory_wal_segment":
        # Independently created empty WALs at different positions can share
        # a digest. Their envelopes still count toward key retirement.
        for entry, copy, update in ((first, original, pin_first), (item, row, pin)):
            entry["sha256"] = copy["expected_sha256"] = hashlib.sha256(b"").hexdigest()
            copy["wal_cipher_counts"] = {"aes256-gcm": 0}
            update()
        assert evidence.reconcile(write(), lambda: now)["status"] == evidence.DEPENDENCY
        row["wal_cipher_counts"]["aes256-gcm"] = 1
        result = evidence.reconcile(write(), lambda: now)
        assert result["fleet"]["unverified_scopes"] == ["after"]
        row["wal_cipher_counts"]["aes256-gcm"] = 0
        item["envelope_sha256"] = row["envelope_sha256"] = original["envelope_sha256"]
        row["wrapping_key_id"] = original["wrapping_key_id"]
        pin()
        result = evidence.reconcile(write(), lambda: now)
        assert result["fleet"]["unverified_scopes"] == []


@pytest.mark.parametrize(
    "change",
    [
        "extent",
        "control",
        "shard",
        "length",
        "store",
        "missing",
        "duplicate",
        "type",
        "empty",
        "zero_records",
        "missing_records",
        "unknown_records",
        "boolean_records",
        "physical_prefix",
        "physical_end",
        "active_as_retained",
        "different_wal_directory",
        "different_block_directory",
        "different_block_filename",
        "wrong_store_directory",
        "duplicate_physical_block",
        "renamed_native_control",
        "detached_control_native_wal",
        "retained_wal_generation",
        "retained_block_shard",
        "retained_wrong_store",
        "retained_duplicate_path",
        "retained_posting_owner",
    ],
)
def test_replay_control_against_retained_members(change):
    copies, rows = [], []

    def add(ref, fmt, **fields):
        copies.append(
            dict(
                ref=ref,
                format=fmt,
                path=ref,
                owner="node",
                envelope="directory.key",
                envelope_sha256="bb" * 32,
                sha256="ab" * 32,
                **fields,
            )
        )
        row = dict(
            ref=ref,
            format=fmt,
            status="verified_other_key",
            expected_sha256="ab" * 32,
            wrapping_key_id="current",
            object_id="ff" * 16,
            envelope_sha256="bb" * 32,
            **fields,
        )
        rows.append(row)
        return row

    control = add("ctrl", "directory_index_control", kind="exact_vector")
    control.update(
        active_extent=dict(generation=1, committed_bytes=64),
        sealed_extents=[],
        segments=[dict(generation=2, shard=0, logical_bytes=42, admission_checksum=19)],
    )
    wal = add(
        "wal",
        "directory_index_wal",
        kind="exact_vector",
        generation=1,
        committed_bytes=64,
        control_ref="ctrl",
    )
    wal["wal_cipher_counts"] = {"aes256-gcm": 1}
    block = add(
        "block",
        "directory_index_artifact",
        kind="exact_vector_block",
        artifact_id=2,
        shard=0,
        control_ref="ctrl",
    )
    block.update(logical_bytes=42, admission_checksum=19)

    def verify():
        raw = json.dumps(dict(version=1, copies=copies)).encode()
        evidence.match_local_inventory(raw, {"copies": rows[::-1]})

    # Detached archives can rename their members. Native CURRENT files
    # additionally identify the location of every live member.
    verify()
    copies[0]["path"] = "vector-blocks/CURRENT"
    copies[1]["path"] = "vector-blocks/wal-1.afvw"
    copies[2]["path"] = "vector-blocks/block-2-0.afvb"
    verify()
    if change.startswith("retained_"):
        # A historical generation can survive without its CURRENT. Replay
        # must still bind its receipt to the declared native location.
        copies.pop(0)
        rows.pop(0)
        for item in (*copies, *rows):
            del item["control_ref"]
        verify()
        if change == "retained_wal_generation":
            copies[0]["path"] = "vector-blocks/wal-2.afvw"
        elif change == "retained_block_shard":
            copies[1]["path"] = "vector-blocks/block-2-1.afvb"
        elif change == "retained_wrong_store":
            copies[1]["path"] = "source-vectors/block-2-0.afvb"
        elif change == "retained_duplicate_path":
            copies.append(
                dict(copies[1], ref="other", path="old/../" + copies[1]["path"])
            )
            rows.append(dict(block, ref="other"))
        else:
            copies[0]["path"] = "indexes/live/posting-segments/wal-1.afpw"
            for item in (copies[0], wal):
                item.update(kind="hbc_posting", index_name="live")
            verify()
            copies[0]["path"] = "indexes/other/posting-segments/wal-1.afpw"
    elif change == "renamed_native_control":
        copies[0]["path"] = "vector-blocks/CURRENT.tmp-pending"
    elif change == "detached_control_native_wal":
        copies[0]["path"] = "archive/previous"
        verify()
        copies[1]["path"] = "vector-blocks/wal-2.afvw"
    elif change == "different_wal_directory":
        copies[1]["path"] = "old/vector-blocks/wal-1.afvw"
    elif change == "different_block_directory":
        copies[2]["path"] = "old/vector-blocks/block-2-0.afvb"
    elif change == "different_block_filename":
        copies[2]["path"] = "vector-blocks/block-2-1.afvb"
    elif change == "wrong_store_directory":
        for item in copies:
            item["path"] = item["path"].replace("vector-blocks", "source-vectors")
    elif change == "duplicate_physical_block":
        copies.append(dict(copies[2], ref="detached"))
        rows.append(dict(block, ref="detached"))
        del copies[-1]["control_ref"], rows[-1]["control_ref"]
    elif change == "extent":
        control["active_extent"]["committed_bytes"] += 1
    elif change == "control":
        wal["control_ref"] = "other"
    elif change == "shard":
        block["shard"] = 1
    elif change == "length":
        block["logical_bytes"] += 1
    elif change == "store":
        block["object_id"] = "ee" * 16
    elif change == "missing":
        # Both the inventory and the report omit an authenticated member.
        rows.pop()
        copies.pop()
    elif change == "duplicate":
        control["segments"] *= 2
    elif change == "empty":
        copies[1]["sha256"] = wal["expected_sha256"] = hashlib.sha256(b"").hexdigest()
    elif change == "zero_records":
        wal["wal_cipher_counts"] = {"aes256-gcm": 0}
    elif change == "missing_records":
        del wal["wal_cipher_counts"]
    elif change == "unknown_records":
        wal["wal_cipher_counts"] = {"unknown": 1}
    elif change == "physical_end":
        wal["checkpoint_at_eof"] = True
    elif change == "physical_prefix":
        wal["checkpoint_prefix"] = 64
    elif change == "active_as_retained":
        copies[0]["path"] = "vector-blocks/CURRENT"
        copies[1]["path"] = "vector-blocks/wal-1.afvw"
        control["active_extent"]["committed_bytes"] = 0
        del copies[1]["control_ref"], wal["control_ref"]
    elif change == "boolean_records":
        wal["wal_cipher_counts"] = {"aes256-gcm": True}
    else:
        wal["generation"] = True
    with pytest.raises(ValueError):
        verify()
    assert control["status"] == "verified_other_key"
    assert wal["status"] == "verified_other_key"


@pytest.mark.parametrize(
    "fmt,fields,change",
    [
        (
            "raft_cohort_snapshot",
            dict(
                owner="node",
                group=1,
                term=2,
                index=3,
                donor=4,
                cohort="aa" * 32,
                scope="bb" * 16,
            ),
            dict(donor=5),
        ),
        (
            "raft_cohort_selection",
            dict(group=1, enrollment="aa" * 32, cohort="bb" * 32, file_id="cc" * 16),
            dict(phase="unknown"),
        ),
        (
            "raft_rotation_capture",
            dict(
                group=1,
                term=2,
                index=3,
                donor=4,
                cohort="aa" * 32,
                scope="bb" * 16,
                sequence=1,
            ),
            dict(sequence=True),
        ),
        (
            "raft_managed_primary",
            dict(kind="document", primary_binding="aa" * 32, file_id="bb" * 16),
            dict(file_id="cc" * 16),
        ),
    ],
)
def test_raft_rotation_retention_requires_exact_identity(fmt, fields, change):
    identity = dict(ref="generation", format=fmt, **fields)
    raw = json.dumps(
        dict(version=1, copies=[dict(**identity, path="copy", sha256="ab" * 32)])
    ).encode()
    row = dict(**identity, status="verified_other_key", expected_sha256="ab" * 32)
    row["wrappers"] = [
        dict(role=role, wrapping_key_id="current", cipher="aes256-gcm")
        for role in retained_model.RAFT_WRAPPER_ROLES[fmt]
    ]
    if fmt == "raft_cohort_selection":
        row["phase"] = "selected"
    evidence.match_local_inventory(raw, {"copies": [row]})
    row.update(change)
    with pytest.raises(ValueError):
        evidence.match_local_inventory(raw, {"copies": [row]})


@pytest.fixture
def destroyed_fleet_copies(inventories, tmp_path, capsys):
    plan, reports, write, _ = inventories
    scope = next(item for item in plan["scopes"] if item["id"] == "local")
    copies = [
        dict(ref=fmt, format=fmt, path=fmt, disposition="destroyed", sha256=token * 32)
        for fmt, token in (("afe", "ab"), ("aflite", "cd"))
    ]
    reports["local"], registry, receipt = _audit_cleanup(
        scope, copies, tmp_path, capsys
    )
    return scope, reports["local"], write, registry, receipt


def _audit_cleanup(scope, copies, tmp_path, capsys):
    import verify_retained_backup_keys as local

    scope["scope"]["directory_envelope_roots"] = []
    inventory = tmp_path / scope["inventory"]
    inventory.write_text(json.dumps(dict(version=1, copies=copies)))
    registry = tmp_path / "records" / "destruction.json"
    registry.parent.mkdir()
    receipt = registry.with_name("batch-receipt")
    receipt.write_bytes(b"independently retained confirmation")
    records = {
        item["ref"]: dict(
            format=item["format"],
            sha256=item["sha256"],
            receipt=receipt.name,
            receipt_sha256=hashlib.sha256(receipt.read_bytes()).hexdigest(),
            confirmed_at="2024-01-01T00:00:00Z",
        )
        for item in copies
    }
    registry.write_text(json.dumps(records))
    scope.update(
        inventory_sha256=hashlib.sha256(inventory.read_bytes()).hexdigest(),
        destruction_records=str(registry.relative_to(tmp_path)),
        destruction_records_sha256=hashlib.sha256(registry.read_bytes()).hexdigest(),
    )
    assert (
        local.main(
            [
                str(inventory),
                "--destruction-records",
                str(registry),
                "--retiring-key",
                "old",
            ]
        )
        == 0
    )
    return json.loads(capsys.readouterr().out), registry, receipt


def test_receipt_generation_selected_before_scope_reads(
    destroyed_fleet_copies, monkeypatch
):
    _, _, write, _, receipt = destroyed_fleet_copies
    read = evidence.EvidenceRoster.read

    def replace_before_read(self, path, sources):
        monkeypatch.setattr(evidence.EvidenceRoster, "read", read)
        replacement = receipt.with_suffix(".new")
        replacement.write_bytes(receipt.read_bytes())
        replacement.replace(receipt)
        return read(self, path, sources)

    monkeypatch.setattr(evidence.EvidenceRoster, "read", replace_before_read)
    result = evidence.reconcile(
        write(), lambda: datetime.now(UTC), dependency_manifest=True
    )
    assert result["status"] == evidence.UNVERIFIED
    assert result["fleet"]["unverified_scopes"] == ["local"]
    assert "dependency_manifest" not in result


def test_fleet_authenticates_each_batch_receipt_once(
    destroyed_fleet_copies, monkeypatch
):
    scope, _, write, _, receipt = destroyed_fleet_copies
    calls = []
    digest = evidence.digest_pinned

    def count(pins):
        calls.append(pins[0][0])
        return digest(pins)

    monkeypatch.setattr(evidence, "digest_pinned", count)
    report = evidence.reconcile(write(), lambda: datetime.now(UTC))
    assert report["status"] == evidence.CLEAR
    local = next(item for item in report["scopes"] if item["id"] == "local")
    assert local["destruction_records_sha256"] == scope["destruction_records_sha256"]
    assert local["verified_destructions"] == 2
    assert calls == [receipt]


@pytest.mark.parametrize(
    "change",
    [
        "unpinned",
        "registry",
        "report_digest",
        "receipt",
        "absent",
        "wrong_copy",
        "wrong_format",
        "wrong_confirmed_at",
        "wrong_path",
        "wrong_hash",
        "missing_record",
    ],
)
def test_fleet_rejects_unbound_destruction(destroyed_fleet_copies, change):
    scope, report, write, registry, receipt = destroyed_fleet_copies
    if change == "unpinned":
        del scope["destruction_records"], scope["destruction_records_sha256"]
    elif change == "registry":
        registry.write_bytes(registry.read_bytes() + b"\n")
        report["destruction_records_sha256"] = hashlib.sha256(
            registry.read_bytes()
        ).hexdigest()
    elif change == "report_digest":
        report["destruction_records_sha256"] = "aa" * 32
    elif change == "receipt":
        receipt.write_bytes(b"changed")
    elif change == "absent":
        receipt.unlink()
    else:
        records = json.loads(registry.read_bytes())
        if change == "missing_record":
            del records["aflite"]
        else:
            records["aflite"].update(
                {
                    "wrong_copy": dict(sha256="ab" * 32),
                    "wrong_format": dict(format="afe"),
                    "wrong_confirmed_at": dict(confirmed_at="2024-01-01T00:00:01Z"),
                    "wrong_path": dict(receipt="not-the-receipt"),
                    "wrong_hash": dict(receipt_sha256="ab" * 32),
                }[change]
            )
        registry.write_text(json.dumps(records))
        scope["destruction_records_sha256"] = report["destruction_records_sha256"] = (
            hashlib.sha256(registry.read_bytes()).hexdigest()
        )
    verdict = evidence.reconcile(write(), lambda: datetime.now(UTC))
    assert verdict["status"] == evidence.UNVERIFIED
    assert verdict["fleet"]["unverified_scopes"] == ["local"]
    assert all(key["status"] == evidence.UNVERIFIED for key in verdict["fleet"]["keys"])


@pytest.mark.parametrize("source", ["registry", "receipt"])
def test_fleet_rechecks_destruction_files_after_reconciliation(
    destroyed_fleet_copies, source, monkeypatch
):
    _, _, write, registry, receipt = destroyed_fleet_copies
    summarize = evidence.fleet_status

    def mutate(*args):
        verdict = summarize(*args)
        (registry if source == "registry" else receipt).write_bytes(b"changed")
        return verdict

    monkeypatch.setattr(evidence, "fleet_status", mutate)
    with pytest.raises(ValueError, match="retirement evidence changed"):
        evidence.reconcile(write(), lambda: datetime.now(UTC))


@pytest.mark.parametrize(
    "field, invalid",
    [
        ("destruction_records", " "),
        ("destruction_records_sha256", "cd" * 31),
        ("destruction_records", None),
        ("destruction_records_sha256", None),
    ],
)
def test_destruction_registry_requires_path_and_pin(
    destroyed_fleet_copies, field, invalid
):
    scope, _, write, _, _ = destroyed_fleet_copies
    if invalid is None:
        del scope[field]
    else:
        scope[field] = invalid
    with pytest.raises(ValueError):
        evidence.reconcile(write(), lambda: datetime.now(UTC))


@pytest.fixture
def voter_plan(inventories, tmp_path, request):
    return add_voter_recovery(inventories, tmp_path, getattr(request, "param", 3))


def add_voter_recovery(inventories, tmp_path, count):
    plan, reports, write, now = inventories
    scope = next(s for s in plan["scopes"] if s["id"] == "local")
    report = reports["local"]
    inventory = tmp_path / scope["inventory"]
    documents = json.loads(inventory.read_bytes())
    report["directory_envelope_coverage"][0]["envelope_count"] = count
    roster, receipts = [], []
    for n in range(1, count + 1):
        ref = f"live-{n}"
        digest = f"{n:02x}" * 32
        store = f"{n:02x}" * 16
        documents["copies"].append(
            dict(
                ref=ref,
                format="directory_key",
                path=f"replica/{n}/directory.key",
                owner=f"node-{n}",
                sha256=digest,
            )
        )
        report["copies"].append(
            dict(
                ref=ref,
                format="directory_key",
                expected_sha256=digest,
                object_id=store,
                wrapping_key_id="new",
                status="verified_other_key",
            )
        )
        identity = dict(
            cluster="cluster-1", voter=str(n), rollout="rotation-7", scope_id="local"
        )
        roster.append(dict(**identity, stores={ref: "new"}))
        receipts.append(
            dict(
                **identity,
                cold_reopen=True,
                quorum_healthy=True,
                local_read=True,
                recovered_at=report["completed_at"],
                stores={
                    ref: dict(
                        store_id=store, envelope_sha256=digest, wrapping_key_id="new"
                    )
                },
            )
        )
    inventory.write_text(json.dumps(documents))
    scope["inventory_sha256"] = report["inventory_sha256"] = hashlib.sha256(
        inventory.read_bytes()
    ).hexdigest()
    for row in receipts:
        row["inventory_sha256"] = scope["inventory_sha256"]
    path = tmp_path / "recovery.json"
    plan.update(
        version=4,
        voter_recovery=dict(
            path=path.name,
            roster=roster,
            retained_directories={"local": ["generation"]},
        ),
    )

    def publish(document=None):
        if document is None:
            document = dict(version=1, voters=receipts)
        path.write_text(json.dumps(document))
        plan["voter_recovery"]["sha256"] = hashlib.sha256(path.read_bytes()).hexdigest()
        return write()

    return plan, reports, receipts, path, publish, now


def test_operator_journal_retirement_requires_actual_recovered_voters(
    voter_plan, tmp_path, monkeypatch, capsys
):
    from test_checkpoint_journal_retention import operator_store

    plan, reports, receipts, _, publish, _ = voter_plan
    control = operator_store(tmp_path / "control", monkeypatch, capsys)
    code, audit = control.collect("old")
    assert code == 0
    reports["operator"] = audit
    plan["scopes"].append(
        dict(
            id="operator",
            audit=evidence.LOCAL,
            scope=dict(
                repository_roots=[], directory_envelope_roots=[str(control.store)]
            ),
            inventory="control/retention.json",
            inventory_sha256=audit["inventory_sha256"],
            report="operator.json",
            retiring_keys=["old"],
            retiring_archive_ciphers=[],
            key_dependency_version=1,
        )
    )
    recovery = plan["voter_recovery"]
    retained = recovery["retained_directories"]
    retained["operator"] = ["control"]

    def run():
        return evidence.reconcile(
            publish(), lambda: datetime.now(UTC), dependency_manifest=True
        )

    valid = run()
    assert valid["status"] == evidence.CLEAR, valid
    resources = manifest_scopes(valid)["operator"]["resources"]
    journal = next(row for row in resources if row["resource"]["ref"] == "control")
    assert journal["directory_use"] == "retained"
    assert "voter_recovery" not in journal
    for name, invalid_value in (
        ("cold_reopen", False),
        ("recovered_at", plan["not_before"]),
    ):
        original = receipts[0][name]
        receipts[0][name] = invalid_value
        incomplete = run()
        assert incomplete["status"] == evidence.UNVERIFIED
        assert "dependency_manifest" not in incomplete
        receipts[0][name] = original

    # A timely observation of the right journal bytes is still not a
    # fourth recovered voter. Check this without the optional register.
    del retained["operator"]
    identity = dict(
        cluster="cluster-1", voter="4", rollout="rotation-7", scope_id="operator"
    )
    journal_key = control.journal["wrapping_key_id"]
    recovery["roster"].append(dict(**identity, stores={"control": journal_key}))
    receipts.append(
        dict(
            **identity,
            cold_reopen=True,
            local_read=True,
            quorum_healthy=True,
            recovered_at=audit["completed_at"],
            inventory_sha256=audit["inventory_sha256"],
            stores=dict(
                control=dict(
                    store_id=control.journal["store_id"],
                    envelope_sha256=control.journal["sha256"],
                    wrapping_key_id=journal_key,
                )
            ),
        )
    )
    invalid = run()
    assert invalid["status"] == evidence.UNVERIFIED
    assert "must be listed as retained" in invalid["fleet"]["voter_recovery"]["reason"]
    assert "dependency_manifest" not in invalid
    recovery["roster"].pop()
    receipts.pop()
    retained["operator"] = ["control"]
    assert run()["status"] == evidence.CLEAR


def test_voter_manifest_distinguishes_live_and_retained_directories(voter_plan):
    plan, reports, receipts, _, publish, now = voter_plan
    receipts.reverse()
    reports["local"]["copies"][0].update(wrapping_key_id="old", status="requires_key")
    reports["local"]["status"] = evidence.DEPENDENCY
    result = evidence.reconcile(publish(), lambda: now, dependency_manifest=True)
    assert result["status"] == evidence.DEPENDENCY
    rows = manifest_scopes(result)["local"]["resources"]
    by_ref = {row["resource"]["ref"]: row for row in rows}
    retained = by_ref["generation"]
    assert retained["directory_use"] == "retained"
    assert "voter_recovery" not in retained
    assert retained["components"][0]["matched_retiring_keys"] == ["old"]
    for receipt in receipts:
        for ref, store in receipt["stores"].items():
            row = by_ref[ref]
            assert row["directory_use"] == "live_voter"
            assert row["sha256"] == store["envelope_sha256"]
            assert row["voter_recovery"] == {
                "cluster": receipt["cluster"],
                "voter": receipt["voter"],
                "rollout": receipt["rollout"],
                "store_id": store["store_id"],
                "report_sha256": plan["voter_recovery"]["sha256"],
                "recovered_at": receipt["recovered_at"],
            }
    receipts.pop()
    result = evidence.reconcile(publish(), lambda: now, dependency_manifest=True)
    assert result["status"] == evidence.UNVERIFIED
    assert "dependency_manifest" not in result


def test_manifest_links_voter_restarts_to_final_membership(rolling_plan):
    plan, _, document, reconcile = rolling_plan
    result = reconcile(dependency_manifest=True)
    resources = manifest_scopes(result)["local"]["resources"]
    final = document["final"]["cluster-1"]
    proofs = [r["voter_recovery"] for r in resources if "voter_recovery" in r]
    assert {p["voter"] for p in proofs} == {"1", "2", "3"}
    for proof in proofs:
        assert proof["report_sha256"] == plan["voter_recovery"]["sha256"]
        assert proof["membership_sha256"] == final["membership_sha256"]
        assert proof["verified_at"] == final["verified_at"]
    final["local_reads"].pop()
    failed = reconcile(dependency_manifest=True)
    assert failed["status"] == evidence.UNVERIFIED
    assert "dependency_manifest" not in failed


def test_voter_recovery_and_retained_dependency(voter_plan, capsys):
    plan, reports, receipts, path, publish, now = voter_plan
    assert verifier.main([str(publish())]) == 0
    result = json.loads(capsys.readouterr().out)
    assert result["fleet"]["voter_recovery"] == dict(
        status="verified",
        voter_count=3,
        store_count=3,
        retained_directory_count=1,
        sha256=plan["voter_recovery"]["sha256"],
    )
    reports["local"]["copies"][0].update(wrapping_key_id="old", status="requires_key")
    reports["local"]["status"] = evidence.DEPENDENCY
    assert verifier.main([str(publish())]) == 1
    result = json.loads(capsys.readouterr().out)
    assert result["fleet"]["voter_recovery"]["status"] == "verified"
    receipts.pop()
    assert verifier.main([str(publish())]) == 2
    result = json.loads(capsys.readouterr().out)
    assert all(row["status"] == evidence.UNVERIFIED for row in result["fleet"]["keys"])
    assert any(
        d["ref"] == "generation"
        for row in result["fleet"]["keys"]
        for d in row["dependencies"]
    )


@pytest.mark.parametrize(
    "change",
    [
        lambda rows: rows.clear(),
        lambda rows: rows.append(rows[0]),
        lambda rows: rows[0].update(voter="4"),
        lambda rows: rows[0].update(cluster="other"),
        lambda rows: rows[0].update(scope_id="ebs"),
        lambda rows: rows[0].update(rollout="previous"),
        lambda rows: rows[0].update(inventory_sha256="00" * 32),
        lambda rows: rows[0].update(recovered_at="2000-01-01T00:00:00Z"),
        lambda rows: rows[0].update(recovered_at="2099-01-01T00:00:00Z"),
        lambda rows: rows[0].update(cold_reopen=1),
        lambda rows: rows[0].update(local_read=False),
        lambda rows: rows[0].update(quorum_healthy=False),
        lambda rows: rows[0]["stores"].clear(),
        lambda rows: rows[0]["stores"]["live-1"].update(store_id="bc" * 16),
        lambda rows: rows[0]["stores"]["live-1"].update(envelope_sha256="cc" * 32),
        lambda rows: rows[0]["stores"]["live-1"].update(wrapping_key_id="old"),
    ],
)
def test_incomplete_voter_evidence(voter_plan, change):
    plan, reports, receipts, path, publish, now = voter_plan
    change(receipts)
    result = evidence.reconcile(publish(), lambda: now)
    assert (
        result["status"]
        == result["fleet"]["voter_recovery"]["status"]
        == evidence.UNVERIFIED
    )


def test_voter_missing_from_both_plan_and_cold_receipts(voter_plan):
    plan, reports, receipts, _, publish, now = voter_plan
    plan["voter_recovery"]["roster"].pop()
    receipts.pop()
    reports["local"]["copies"][0].update(wrapping_key_id="old", status="requires_key")
    reports["local"]["status"] = evidence.DEPENDENCY
    result = evidence.reconcile(publish(), lambda: now)
    assert result["status"] == evidence.UNVERIFIED
    assert result["fleet"]["voter_recovery"]["status"] == evidence.UNVERIFIED
    assert all(row["status"] == evidence.UNVERIFIED for row in result["fleet"]["keys"])
    assert any(
        dep["ref"] == "generation"
        for key in result["fleet"]["keys"]
        for dep in key["dependencies"]
    )


@pytest.mark.parametrize(
    "invalid",
    [
        None,
        {},
        ["generation"],
        {"local": []},
        {"local": ["generation", "generation"]},
        {"local": ["generation", "live-1"]},
        {"local": ["generation", "unknown"]},
        {"local": ["generation"], "unknown": ["retained"]},
        {"ebs": ["generation"]},
    ],
)
def test_inexact_retained_directory_classification_blocks_retirement(
    voter_plan, invalid
):
    plan, _, _, _, publish, now = voter_plan
    plan["voter_recovery"]["retained_directories"] = invalid
    outcome = evidence.reconcile(publish(), lambda: now)
    assert outcome["status"] == evidence.UNVERIFIED
    assert outcome["fleet"]["voter_recovery"]["status"] == evidence.UNVERIFIED


def test_all_live_inventory_needs_no_retained_exceptions(voter_plan):
    plan, reports, receipts, path, publish, now = voter_plan
    scope = next(s for s in plan["scopes"] if s["id"] == "local")
    inventory = path.parent / scope["inventory"]
    docs = json.loads(inventory.read_bytes())
    docs["copies"].pop(0)
    inventory.write_text(json.dumps(docs))
    reports["local"]["copies"].pop(0)
    digest = hashlib.sha256(inventory.read_bytes()).hexdigest()
    scope["inventory_sha256"] = reports["local"]["inventory_sha256"] = digest
    for row in receipts:
        row["inventory_sha256"] = digest
    del plan["voter_recovery"]["retained_directories"]
    result = evidence.reconcile(publish(), lambda: now)
    assert result["status"] == evidence.CLEAR
    assert result["fleet"]["voter_recovery"]["retained_directory_count"] == 0


def _add_offline_scope(voter_plan, directory="offline", owner="node-offline"):
    plan, reports, _, path, _, _ = voter_plan
    scope = deepcopy(next(s for s in plan["scopes"] if s["id"] == "local"))
    scope.update(
        id="offline", report="offline.json", inventory="offline.inventory.json"
    )
    scope["scope"]["directory_envelope_roots"] = [str(path.parent / directory)]
    inventory = path.parent / scope["inventory"]
    item = dict(
        ref="live-1",
        format="directory_key",
        path=f"{directory}/directory.key",
        sha256="aa" * 32,
        owner=owner,
    )
    inventory.write_text(json.dumps(dict(version=1, copies=[item])))
    scope["inventory_sha256"] = hashlib.sha256(inventory.read_bytes()).hexdigest()
    plan["scopes"].append(scope)
    report = deepcopy(reports["local"])
    reports["offline"] = report
    report.update(
        inventory_sha256=scope["inventory_sha256"],
        copies=[
            dict(
                ref=item["ref"],
                format=item["format"],
                expected_sha256=item["sha256"],
                object_id="ab" * 16,
                wrapping_key_id="new",
                status="verified_other_key",
            )
        ],
        directory_envelope_coverage=[
            dict(path=str(path.parent / directory), status="verified", envelope_count=1)
        ],
    )
    return report


@pytest.fixture
def directory_walk_plan(voter_plan, inventories):
    # Keep the audited voter directories without requiring restart evidence.
    plan, _, _, _ = inventories
    plan["version"] = 3
    del plan["voter_recovery"]
    return inventories


@pytest.mark.parametrize(
    "change",
    ["same", "replaced", "released", "other_mount", "moved", "retiring", "successor"],
)
def test_fleet_reconciles_interrupted_restore_copies(inventories, tmp_path, change):
    from recovery.index_controls import secondary_commitment
    from recovery.key_dependency import restore_decoder_owner
    from recovery.retained_inventory import restore_spool_commitment
    from test_key_dependency import envelope
    from test_verify_retained_backup_keys import history_transfer

    plan, reports, publish, now = inventories
    local = next(s for s in plan["scopes"] if s["id"] == "local")
    mirror = deepcopy(local)
    mirror.update(id="mirror", report="mirror.json", inventory="mirror.inventory")
    reports["mirror"] = deepcopy(reports["local"])
    plan["scopes"].append(mirror)
    scope = "a" * 64
    for entry in (local, mirror):
        name = entry["id"]
        report = reports[name]
        row = report["copies"][0]
        second = name == "mirror"
        disk = tmp_path / ("second" if second and change == "other_mount" else "first")
        # The same directory has overlapping walks with different reference names.
        group = disk / "group-5"
        root = group if second else disk
        item = dict(ref=name, format="directory_key", sha256=row["expected_sha256"])
        row["ref"] = name
        if change == "successor":
            item.update(
                path=str(group / "node-1-quepaxa-epoch-7/wal/directory.key"),
                owner=f"quepaxa-wal/{'ce' * 32}/2/5/7/1",
            )
            if not second:
                pin = dict(
                    id=None,
                    selector_sha256=None,
                    cut_index=None,
                    cut_hash=None,
                    group=5,
                    snapshot_index=28,
                    snapshot_hash="33" * 32,
                    transfer_scope="ab" * 16,
                )
                item.update(quepaxa_generation=pin, quepaxa_package_sha256="af" * 32)
                row.update(
                    quepaxa_generation=pin,
                    quepaxa_package_sha256="af" * 32,
                    quepaxa_transfer=history_transfer(group=5),
                )
        else:
            item.update(path=str(group / "table-db/directory.key"), owner="primary")
            _handoff_directory(item, row)
            row["index_format"] = "graph"
            if not second or change != "released":
                slot = scope + (
                    ".vectors-staged"
                    if second and change == "moved"
                    else ".vectors-working"
                )
                key = "old" if second and change == "retiring" else "earlier"
                digest = (
                    "e"
                    if second and change in ("retiring", "replaced", "other_mount")
                    else "b"
                )
                row["restore_spools"] = {
                    slot: dict(
                        format="restore_spool_key",
                        sha256=digest * 64,
                        wrapping_key_id=key,
                        envelope_cipher="aes256-gcm",
                        key_dependency=envelope(
                            scope="antfly/restore/spool/key/v1",
                            role="restore_spool",
                            key_reference=key,
                            member=restore_decoder_owner(scope, "primary"),
                            recovery="cold_reopen_and_read",
                        ),
                    )
                }
                if key == "old":
                    row["status"] = "requires_key"
                    report["status"] = evidence.DEPENDENCY
        entry["scope"]["directory_envelope_roots"] = [str(root)]
        coverage = report["directory_envelope_coverage"][0]
        coverage.update(path=str(root), envelope_count=1)
        copies = {name: row}
        if change != "successor":
            coverage["secondary_index_sha256"] = secondary_commitment(
                root, tmp_path, [item], copies
            )
        if "restore_spools" in row:
            coverage["restore_spools_sha256"] = restore_spool_commitment(
                tmp_path, [item], copies
            )
        raw = json.dumps(dict(version=1, copies=[item])).encode()
        (tmp_path / entry["inventory"]).write_bytes(raw)
        entry["inventory_sha256"] = report["inventory_sha256"] = hashlib.sha256(
            raw
        ).hexdigest()
    plan["require_audit_pins"] = True
    for entry in plan["scopes"]:
        entry["report_sha256"] = hashlib.sha256(
            json.dumps(reports[entry["id"]]).encode()
        ).hexdigest()
    result = evidence.reconcile(publish(), lambda: now, dependency_manifest=True)
    if change in ("same", "other_mount"):
        assert result["status"] == evidence.CLEAR, result["scopes"]
        return
    assert result["status"] == evidence.UNVERIFIED, result["scopes"]
    assert set(result["fleet"]["unverified_scopes"]) == {"local", "mirror"}
    assert "dependency_manifest" not in result
    if change == "retiring":
        target = next(row for row in result["fleet"]["keys"] if row["key"] == "old")
        assert target["dependencies"] == [
            dict(scope_id="mirror", ref="mirror", format="directory_key")
        ]


@pytest.mark.parametrize(
    "change",
    [
        "same",
        "empty",
        "missing_active",
        "missing_link",
        "renamed_link",
        "rewrapped",
        "retiring",
        "other_disk",
        "single_link",
        "extra_link",
        "cleaned",
        "still_present",
        "pin_first",
        "pin_last",
    ],
)
def test_inventory_only_reconciles_raft_snapshot_walks(
    directory_walk_plan, tmp_path, capsys, change
):
    plan, reports, write, _ = directory_walk_plan
    local = next(s for s in plan["scopes"] if s["id"] == "local")
    original = json.loads((tmp_path / local["inventory"]).read_bytes())
    template = deepcopy(reports["local"])
    owner = f"antfly/data-raft/wal/v1/{'ef' * 16}/17/1"
    active = "state-27-2.snap"
    held = "retained/" + "ee" * 32 + ".snap"
    other = "retained/" + "ab" * 32 + ".snap"
    node = "replica/group-17/node-1"

    def audit(entry, paths, *, walk=True, voter=node):
        inventory = deepcopy(original)
        report = reports[entry["id"]] = deepcopy(template)
        if walk:
            inventory["copies"][1].update(
                path=f"{voter}/raft-log/state-wal/directory.key", owner=owner
            )
            root = report["directory_envelope_coverage"][0]
            root["raft_snapshot_refs"] = []
            if entry is not local:
                root.update(path=str(tmp_path / voter), envelope_count=1)
                entry["scope"]["directory_envelope_roots"] = [root["path"]]
        else:
            report["directory_envelope_coverage"] = []
            entry["scope"]["directory_envelope_roots"] = []
            inventory["copies"] = []
            report["copies"] = []
        for i, name in enumerate(paths):
            changed = (
                entry is not local
                and name == held
                and change in ("rewrapped", "retiring")
            )
            digest = ("bc" if changed else "ba") * 32
            ref = f"{entry['id']}-{i}"
            _add_transfer(inventory, report, voter, name, owner, digest, ref=ref)
            if changed:
                row = report["copies"][-1]
                row["wrapping_key_id"] = "next"
                if change == "retiring":
                    row.update(wrapping_key_id="old", status="requires_key")
                    report["status"] = evidence.DEPENDENCY
        raw = json.dumps(inventory).encode()
        (tmp_path / entry["inventory"]).write_bytes(raw)
        entry["inventory_sha256"] = report["inventory_sha256"] = hashlib.sha256(
            raw
        ).hexdigest()

    mirror = deepcopy(local)
    mirror.update(id="mirror", inventory="mirror.inventory", report="mirror.json")
    plan["scopes"].append(mirror)
    audit(local, [active, held])
    if change in ("cleaned", "still_present"):
        # An approved cleanup pins absence at exactly one physical location.
        filename = held if change == "still_present" else other
        copies = [
            dict(
                ref="old",
                format="raft_snapshot",
                path=f"{node}/snapshots/{filename}",
                disposition="destroyed",
                sha256="ba" * 32,
            )
        ]
        reports["mirror"], _, _ = _audit_cleanup(mirror, copies, tmp_path, capsys)
    elif change in ("pin_first", "pin_last"):
        # The file must appear in every complete roster, whatever the scan order.
        pin = deepcopy(local)
        pin.update(id="pin", inventory="pin.inventory", report="pin.json")
        plan["scopes"].append(pin)
        audit(mirror, [active])
        audit(pin, [held], walk=False)
        if change == "pin_first":
            plan["scopes"].reverse()
    elif change in ("single_link", "extra_link"):
        audit(mirror, [held if change == "single_link" else other], walk=False)
    elif change == "other_disk":
        audit(mirror, [active, held], voter="restored/group-17/node-1")
    else:
        paths = {
            "empty": [],
            "missing_active": [held],
            "missing_link": [active],
            "renamed_link": [active, other],
        }.get(change, [held, active])
        audit(mirror, paths)
    result = evidence.reconcile(
        write(), lambda: datetime.now(UTC), dependency_manifest=True
    )
    if change in ("same", "other_disk", "single_link", "cleaned"):
        assert result["status"] == evidence.CLEAR, result["scopes"]
        assert "dependency_manifest" in result
        return
    assert result["status"] == evidence.UNVERIFIED, result["scopes"]
    expected = {"local", "mirror"}
    if change in ("pin_first", "pin_last"):
        expected.add("pin")
    assert set(result["fleet"]["unverified_scopes"]) == expected
    assert "dependency_manifest" not in result
    if change == "retiring":
        key = next(row for row in result["fleet"]["keys"] if row["key"] == "old")
        assert key["dependencies"] == [
            dict(scope_id="mirror", ref="mirror-0", format="raft_snapshot")
        ]


@pytest.mark.parametrize("count", [None, True, 0, 2, 4, 3])
def test_inventory_only_replays_reported_directory_count(directory_walk_plan, count):
    _, reports, write, now = directory_walk_plan
    reports["local"]["directory_envelope_coverage"][0]["envelope_count"] = count
    result = evidence.reconcile(write(), lambda: now, dependency_manifest=True)
    if count == 3:
        assert result["status"] == evidence.CLEAR
        assert "dependency_manifest" in result
    else:
        assert result["status"] == evidence.UNVERIFIED
        assert result["fleet"]["unverified_scopes"] == ["local"]
        assert "dependency_manifest" not in result


@pytest.mark.parametrize("path", ["replica/1/./directory.key", "replica/2/other.key"])
def test_directory_walk_requires_distinct_envelope_files(
    directory_walk_plan, tmp_path, path
):
    plan, reports, write, now = directory_walk_plan
    local = next(s for s in plan["scopes"] if s["id"] == "local")
    file = tmp_path / local["inventory"]
    inventory = json.loads(file.read_bytes())
    inventory["copies"][2]["path"] = path
    raw = json.dumps(inventory).encode()
    file.write_bytes(raw)
    local["inventory_sha256"] = reports["local"]["inventory_sha256"] = hashlib.sha256(
        raw
    ).hexdigest()
    result = evidence.reconcile(write(), lambda: now)
    assert result["status"] == evidence.UNVERIFIED
    assert result["fleet"]["unverified_scopes"] == ["local"]


@pytest.mark.parametrize(
    "change",
    [
        "same",
        "rewrap",
        "other_member",
        "different_root",
        "nested",
        "nested_replaced",
        "nested_added",
        "nested_omitted",
        "standalone",
        "standalone_added",
        "standalone_changed",
    ],
)
def test_fleet_compares_directory_walks_without_mount_access(
    directory_walk_plan, tmp_path, change
):
    plan, reports, write, now = directory_walk_plan
    local = next(s for s in plan["scopes"] if s["id"] == "local")
    second = deepcopy(local)
    second.update(id="mirror", inventory="mirror.inventory", report="mirror.json")
    plan["scopes"].append(second)
    mirror = reports["mirror"] = deepcopy(reports["local"])
    inventory = json.loads((tmp_path / local["inventory"]).read_bytes())
    # Distinct inventory names and order do not change the covered stores.
    inventory["copies"].reverse()
    mirror["copies"].reverse()
    item, copy = inventory["copies"][0], mirror["copies"][0]
    item["ref"] = copy["ref"] = "mirror-store"
    if change == "rewrap":
        item["sha256"] = copy["expected_sha256"] = "ee" * 32
        copy.update(wrapping_key_id="old", status="requires_key")
        mirror["status"] = evidence.DEPENDENCY
        # An independently audited subdirectory still names the same file.
        root = str(tmp_path / "replica/3")
        second["scope"]["directory_envelope_roots"] = [root]
        mirror["directory_envelope_coverage"][0].update(path=root, envelope_count=1)
    elif change.startswith("standalone"):
        # A detached inventory can pin one of the files covered by a
        # different scope without asserting a complete walk of its own.
        second["scope"]["directory_envelope_roots"] = []
        mirror["directory_envelope_coverage"] = []
        inventory["copies"] = [item]
        mirror["copies"] = [copy]
        if change == "standalone_added":
            item["path"] = "replica/3/extra/directory.key"
        elif change == "standalone_changed":
            # The new generation can still use exactly the same wrapping key.
            item["sha256"] = copy["expected_sha256"] = "ee" * 32
    elif change.startswith("nested"):
        root = str(tmp_path / "replica/3")
        second["scope"]["directory_envelope_roots"] = [root]
        walk = mirror["directory_envelope_coverage"][0]
        walk.update(path=root, envelope_count=1)
        if change == "nested_replaced":
            item["path"] = "replica/3/extra/directory.key"
        elif change == "nested_added":
            inventory["copies"][1]["path"] = "replica/3/extra/directory.key"
            walk["envelope_count"] = 2
        elif change == "nested_omitted":
            file = tmp_path / local["inventory"]
            parent = json.loads(file.read_bytes())
            parent["copies"][2]["path"] = "replica/3/extra/directory.key"
            file.write_text(json.dumps(parent))
            local["inventory_sha256"] = reports["local"]["inventory_sha256"] = (
                hashlib.sha256(file.read_bytes()).hexdigest()
            )
    elif change == "other_member":
        item["path"] = "replica/other/directory.key"
    elif change == "different_root":
        root = str(tmp_path / "other")
        second["scope"]["directory_envelope_roots"] = [root]
        mirror["directory_envelope_coverage"][0]["path"] = root
        for member in inventory["copies"]:
            member["path"] = member["path"].replace("replica/", "other/")
        item["sha256"] = copy["expected_sha256"] = "ee" * 32
    raw = json.dumps(inventory).encode()
    (tmp_path / second["inventory"]).write_bytes(raw)
    second["inventory_sha256"] = mirror["inventory_sha256"] = hashlib.sha256(
        raw
    ).hexdigest()
    result = evidence.reconcile(write(), lambda: now, dependency_manifest=True)
    if change in ("same", "different_root", "nested", "standalone"):
        assert result["status"] == evidence.CLEAR
        return
    assert result["status"] == evidence.UNVERIFIED
    assert set(result["fleet"]["unverified_scopes"]) == {"local", "mirror"}
    assert all(row["status"] == evidence.UNVERIFIED for row in result["fleet"]["keys"])
    assert "dependency_manifest" not in result
    if change == "rewrap":
        key = next(row for row in result["fleet"]["keys"] if row["key"] == "old")
        assert key["dependencies"] == [
            dict(scope_id="mirror", ref="mirror-store", format="directory_key")
        ]


@pytest.mark.parametrize(
    "change",
    [
        "same",
        "rewrapped",
        "omitted",
        "nested",
        "nested_omitted",
        "detached",
        "retiring",
    ],
)
def test_fleet_reconciles_retained_capture_walks(
    voter_plan, rolling_plan, tmp_path, change
):
    plan, reports, document, reconcile = rolling_plan
    # Two audits of the same stopped voter can name a copy differently.
    report = _add_offline_scope(voter_plan, "offline/replica")
    source = plan["scopes"][-1]
    mirror = deepcopy(source)
    mirror.update(id="mirror", inventory="mirror.inventory", report="mirror.json")
    plan["scopes"].append(mirror)
    reports["mirror"] = deepcopy(report)
    original = json.loads((tmp_path / source["inventory"]).read_bytes())
    for entry in (source, mirror):
        name = entry["id"]
        plan["voter_recovery"]["retained_directories"][name] = ["live-1"]
        inventory = deepcopy(original)
        report = reports[name]
        walk = report["directory_envelope_coverage"][0]
        root = (
            "detached"
            if change == "detached" and entry is mirror
            else "offline/replica"
        )
        inventory["copies"][0]["path"] = f"{root}/directory.key"
        walk_root = (
            "offline" if change.startswith("nested") and entry is source else root
        )
        walk["path"] = str(tmp_path / walk_root)
        entry["scope"]["directory_envelope_roots"] = [walk["path"]]
        if entry is source or not change.endswith("omitted"):
            ref = f"{name}-capture"
            identity = dict(
                ref=ref,
                format="raft_rotation_capture",
                group=1,
                term=2,
                index=3,
                donor=4,
                cohort="aa" * 32,
                scope="bb" * 16,
                sequence=9,
            )
            path = f"{root}/group-1/node-4/cohort-rotation-input/capture-9"
            replaced = entry is mirror and change in ("rewrapped", "detached")
            digest = ("ee" if replaced else "fa") * 32
            inventory["copies"].append(dict(**identity, path=path, sha256=digest))
            retiring = change == "retiring"
            report["copies"].append(
                dict(
                    **identity,
                    expected_sha256=digest,
                    status="requires_key" if retiring else "verified_other_key",
                    wrappers=[
                        dict(
                            role=role,
                            wrapping_key_id="old"
                            if retiring and role == "primary"
                            else "current",
                            cipher="aes256-gcm",
                        )
                        for role in retained_model.RAFT_WRAPPER_ROLES[
                            identity["format"]
                        ]
                    ],
                )
            )
            if retiring:
                report["status"] = evidence.DEPENDENCY
            walk["managed_generation_refs"] = [ref]
        raw = json.dumps(inventory).encode()
        (tmp_path / entry["inventory"]).write_bytes(raw)
        entry["inventory_sha256"] = report["inventory_sha256"] = hashlib.sha256(
            raw
        ).hexdigest()

    # An inconsistent retained walk must stop the next voter and the
    # independent final decision, even when every live reopen succeeded.
    voters, final = document["voters"], document["final"]
    document.update(voters=voters[:1], final={})
    prior = tmp_path / "partial.json"
    progress = reconcile(rotation_progress=True, checkpoint_out=prior)
    document.update(voters=voters, final=final)
    if change == "rewrapped" or change.endswith("omitted"):
        assert progress["status"] == evidence.UNVERIFIED
        assert not prior.exists()
        result = reconcile(dependency_manifest=True)
        assert result["status"] == evidence.UNVERIFIED
        assert set(result["fleet"]["unverified_scopes"]) == {"offline", "mirror"}
        assert "dependency_manifest" not in result
        return

    assert progress["status"] == evidence.PROGRESS
    assert progress["retained_dependency"] is (change == "retiring")
    if change == "retiring":
        blockers = progress["retirement_blockers"]["keys"]["old"]
        assert {row["scope_id"] for row in blockers} == {"offline", "mirror"}
    checkpoint = tmp_path / "complete.json"
    options = dict(rotation_progress=True, resume_from=prior, checkpoint_out=checkpoint)
    completed = reconcile(**options)
    assert completed["status"] == evidence.PROGRESS
    assert completed["retirement_blockers"] == progress["retirement_blockers"]
    assert reconcile(**options, retry_checkpoint=True) == completed
    expected = evidence.DEPENDENCY if change == "retiring" else evidence.CLEAR
    assert reconcile(resume_from=checkpoint)["status"] == expected


@pytest.mark.parametrize("detached", [True, False])
def test_fleet_reconciles_live_siblings_before_retained_classification(
    voter_plan, detached
):
    plan, reports, receipts, path, publish, now = voter_plan
    local = next(s for s in plan["scopes"] if s["id"] == "local")
    inventory = path.parent / local["inventory"]
    documents = json.loads(inventory.read_bytes())
    session = next(item for item in documents["copies"] if item["ref"] == "live-1")
    root = "af" * 16
    session.update(
        path="replica/1/api-transaction-sessions/directory.key",
        owner=f"antfly/data-sessions/v1/{root}",
    )
    inventory.write_text(json.dumps(documents))
    digest = hashlib.sha256(inventory.read_bytes()).hexdigest()
    local["inventory_sha256"] = reports["local"]["inventory_sha256"] = digest
    for row in receipts:
        row["inventory_sha256"] = digest
    assert evidence.reconcile(publish(), lambda: now)["status"] == evidence.CLEAR
    disk = "offline" if detached else "replica/1"
    _add_offline_scope(
        voter_plan, f"{disk}/data-apply-store", f"antfly/data-raft/apply/v1/{root}/root"
    )
    plan["voter_recovery"]["retained_directories"]["offline"] = ["live-1"]
    result = evidence.reconcile(publish(), lambda: now, dependency_manifest=True)
    if detached:
        assert result["status"] == evidence.CLEAR
    else:
        assert result["fleet"]["voter_recovery"]["status"] == evidence.UNVERIFIED
        assert "dependency_manifest" not in result


@pytest.mark.parametrize("backend", ["raft", "quepaxa"])
@pytest.mark.parametrize("detached", [True, False])
def test_rolling_restart_binds_frozen_keys_without_rotation_plan(
    voter_plan, rolling_plan, tmp_path, backend, detached
):
    from recovery.evidence import table_owners

    plan, reports, document, reconcile = rolling_plan
    _, _, _, _, publish, _ = voter_plan
    recovery = plan["voter_recovery"]
    pin = recovery["rolling"]["cluster-1"]
    scope = next(s for s in plan["scopes"] if s["id"] == "local")
    assert "voter_rotations" not in scope
    inventory = tmp_path / scope["inventory"]
    documents = json.loads(inventory.read_bytes())
    root = "af" * 16
    recovery["roster"][0]["data_root_id"] = root
    wal = next(row for row in documents["copies"] if row["ref"] == "live-1")
    if backend == "raft":
        wal.update(
            path="replica/1/group-17/node-1/raft-log/state-wal/directory.key",
            owner=f"antfly/data-raft/wal/v1/{root}/17/1",
        )
        reports["local"]["directory_envelope_coverage"][0]["raft_snapshot_refs"] = []
    else:
        wal.update(
            path="replica/1/group-17/node-1/wal/directory.key",
            owner=f"quepaxa-wal/{'61' * 32}/7/17/1/1",
        )
    inventory.write_text(json.dumps(documents))
    _bind_live_owners(voter_plan, {})

    # The second inventory deliberately reuses the WAL reference. Physical
    # placement ties the frozen copy to a voter.
    if not detached:
        # The frozen archive has a separate walk on the same volume.
        # Scope the live audit to the voter journals it actually observed.
        roots = [
            str(tmp_path / name)
            for name in ("replica/1/group-17/node-1", "replica/2", "replica/3")
        ]
        scope["scope"]["directory_envelope_roots"] = roots
        walks = reports["local"]["directory_envelope_coverage"]
        walks[0].update(path=roots[0], envelope_count=1)
        if backend == "quepaxa":
            walks[0]["quepaxa_siblings_sha256"] = canonical_json_sha256(
                {"node-1/wal/directory.key": [wal["sha256"], None, None]}
            )
        walks.extend(
            dict(path=r, status="verified", envelope_count=1) for r in roots[1:]
        )
    disk = "detached" if detached else "replica/1"
    archive = f"{disk}/group-17/table-db/frozen-archive-{'ab' * 32}"
    frozen = table_owners(backend, root, 17, frozen=True)[0]
    report = _add_offline_scope(voter_plan, archive, frozen)
    report["copies"][0]["wrapping_key_id"] = "historical"
    report["directory_envelope_coverage"][0]["secondary_index_sha256"] = (
        evidence.secondary_commitment(
            tmp_path / archive,
            tmp_path,
            json.loads((tmp_path / "offline.inventory.json").read_bytes())["copies"],
            {"live-1": report["copies"][0]},
        )
    )
    recovery["retained_directories"]["offline"] = ["live-1"]
    plan["require_audit_pins"] = True
    publish(document)
    for entry in plan["scopes"]:
        entry["report_sha256"] = hashlib.sha256(
            (tmp_path / entry["report"]).read_bytes()
        ).hexdigest()

    receipts, final = document["voters"], document["final"]
    document.update(voters=[], final={})
    if not detached:
        blocked = reconcile(rotation_progress=True)
        assert blocked["status"] == evidence.UNVERIFIED, blocked
        assert "clusters" not in blocked
        pin["keyrings"]["1"].append("historical")
        receipts[0]["restart"]["available_keys"].append("historical")
        final["cluster-1"]["live_inputs"]["1"]["available_keys"].append("historical")
    progress = reconcile(rotation_progress=True)
    assert progress["status"] == evidence.PROGRESS, progress
    step = progress["clusters"]["cluster-1"]
    assert step["voter"] == "1"
    if detached:
        assert step["required_keys"] == ["new"]
        assert "historical" not in progress["voter_key_index"]
    else:
        assert step["required_keys"] == ["historical", "new"]
        assert progress["voter_key_index"]["historical"] == [
            dict(
                cluster="cluster-1",
                voter="1",
                restart_index=0,
                scope_id="offline",
                ref="live-1",
                store_id="ab" * 16,
                envelope_sha256="aa" * 32,
                retained=True,
            )
        ]
    checkpoint = tmp_path / "frozen-progress.json"
    checkpoint.write_text(json.dumps(progress))
    document["voters"] = receipts[:1]
    if not detached:
        altered = deepcopy(progress)
        altered["clusters"]["cluster-1"]["required_keys"].remove("historical")
        checkpoint.write_text(json.dumps(altered))
        with pytest.raises(ValueError, match="checkpoint"):
            reconcile(rotation_progress=True, resume_from=checkpoint)
        checkpoint.write_text(json.dumps(progress))
    next_step = reconcile(rotation_progress=True, resume_from=checkpoint)
    assert next_step["status"] == evidence.PROGRESS, next_step
    assert next_step["clusters"]["cluster-1"]["required_keys"] == ["new"]
    document.update(voters=receipts, final=final)
    result = reconcile(dependency_manifest=True)
    assert result["status"] == evidence.CLEAR, result
    (retained,) = manifest_scopes(result)["offline"]["resources"]
    assert retained["directory_use"] == "retained"
    assert "voter_recovery" not in retained

    # Completion of a mounted archive audit after the first restart cannot
    # prove the keys available when the voter was stopped.
    report["completed_at"] = receipts[0]["recovered_at"]
    publish(document)
    offline = next(s for s in plan["scopes"] if s["id"] == "offline")
    offline["report_sha256"] = hashlib.sha256(
        (tmp_path / offline["report"]).read_bytes()
    ).hexdigest()
    assert reconcile()["status"] == (
        evidence.CLEAR if detached else evidence.UNVERIFIED
    )


def _add_transfer(items, local, node, name, owner, digest, *, ref="cut"):
    identity = dict(
        ref=ref,
        format="raft_snapshot",
        owner=owner,
        index=27,
        term=2,
        transfer_scope="ba" * 16,
    )
    items["copies"].append(
        dict(**identity, path=f"{node}/snapshots/{name}", sha256=digest)
    )
    if coverage := local["directory_envelope_coverage"]:
        coverage[0].setdefault("raft_snapshot_refs", []).append(ref)
    local["copies"].append(
        dict(
            **identity,
            expected_sha256=digest,
            status="verified_other_key",
            wrapping_key_id="snapshot",
            digest="f1" * 32,
            ciphertext_digest="ec" * 32,
            cipher="aes256-gcm",
            size_bytes=777,
            payload_key_id="payload",
            primary_key_id="native",
            frozen_key_id="native",
            witness_key_id="witness",
        )
    )
    return identity


@pytest.mark.parametrize(
    "directory",
    ["active", "retained", "nested", "detached", "split_scope", "outer_only"],
)
def test_rolling_restart_requires_raft_snapshot_keys(
    voter_plan, rolling_plan, tmp_path, directory
):
    plan, reports, document, reconcile = rolling_plan
    _, _, _, _, publish, _ = voter_plan
    recovery = plan["voter_recovery"]
    pin = recovery["rolling"]["cluster-1"]
    scope = next(s for s in plan["scopes"] if s["id"] == "local")
    inventory = tmp_path / scope["inventory"]
    items = json.loads(inventory.read_bytes())
    root = "af" * 16
    recovery["roster"][0]["data_root_id"] = root
    owner = f"antfly/data-raft/wal/v1/{root}/17/1"
    node = "replica/1/group-17/node-1"
    wal = next(row for row in items["copies"] if row["ref"] == "live-1")
    wal.update(path=f"{node}/raft-log/state-wal/directory.key", owner=owner)
    name = "state-27-2.snap"
    if directory == "retained":
        name = "retained/" + "ee" * 32 + ".snap"
    if directory == "detached":
        node = "replica/archive/group-17/node-1"
    local = reports["local"]
    identity = _add_transfer(items, local, node, name, owner, "bb" * 32)
    inventory.write_text(json.dumps(items))
    if directory == "nested":
        scope["scope"]["directory_envelope_roots"].append(str(tmp_path / node))
        local["directory_envelope_coverage"].append(
            dict(
                local["directory_envelope_coverage"][0],
                path=str(tmp_path / node),
                envelope_count=1,
            )
        )
    if directory == "split_scope":
        # A second inventory claims an additional snapshot in the first
        # inventory's empty voter tree. Both reports are independently pinned.
        local["directory_envelope_coverage"][0]["raft_snapshot_refs"] = []
        offline = _add_offline_scope(voter_plan)
        recovery["retained_directories"]["offline"] = ["live-1"]
        other = next(s for s in plan["scopes"] if s["id"] == "offline")
        other_file = tmp_path / other["inventory"]
        other_items = json.loads(other_file.read_bytes())
        other_items["copies"].append(items["copies"].pop())
        offline["copies"].append(local["copies"].pop())
        other_file.write_text(json.dumps(other_items))
        other["inventory_sha256"] = offline["inventory_sha256"] = hashlib.sha256(
            other_file.read_bytes()
        ).hexdigest()
        inventory.write_text(json.dumps(items))
    if directory == "outer_only":
        del items["copies"][-1]["transfer_scope"]
        for field in (
            "transfer_scope",
            "payload_key_id",
            "primary_key_id",
            "frozen_key_id",
            "witness_key_id",
        ):
            del local["copies"][-1][field]
        inventory.write_text(json.dumps(items))
    _bind_live_owners(voter_plan, {})
    plan["require_audit_pins"] = True
    publish(document)
    for entry in plan["scopes"]:
        entry["report_sha256"] = hashlib.sha256(
            (tmp_path / entry["report"]).read_bytes()
        ).hexdigest()
    receipts, final = document["voters"], document["final"]
    document.update(voters=[], final={})
    if directory in ("split_scope", "outer_only"):
        reason = (
            "Raft snapshot outside its voter WAL audit"
            if directory == "split_scope"
            else "rolling Raft snapshots require pinned transfer scopes"
        )
        pin["keyrings"]["1"] = ["new", "snapshot", "native", "witness", "payload"]
        blocked = reconcile(rotation_progress=True)
        assert blocked["failures"] == [dict(check="voter_recovery", reason=reason)]
        assert "clusters" not in blocked
        document.update(voters=receipts, final=final)
        assert "dependency_manifest" not in reconcile(dependency_manifest=True)
        return
    keys = ["new"]
    if directory != "detached":
        keys += ["snapshot", "native", "payload", "witness"]
        pin["keyrings"]["1"] = keys
        unpinned = reconcile(rotation_progress=True)
        assert unpinned["status"] == evidence.UNVERIFIED
        assert unpinned["failures"] == [
            dict(
                check="voter_recovery",
                reason="rolling Raft snapshots require pinned transfer scopes",
            )
        ]
        scope["raft_snapshot_transfer_scopes"] = [identity["transfer_scope"]]
        for missing in keys[1:]:
            pin["keyrings"]["1"] = [key for key in keys if key != missing]
            blocked = reconcile(rotation_progress=True)
            assert blocked["status"] == evidence.UNVERIFIED, blocked
            assert "clusters" not in blocked
        pin["keyrings"]["1"] = keys
        receipts[0]["restart"]["available_keys"] = keys
        final["cluster-1"]["live_inputs"]["1"]["available_keys"] = keys
    progress = reconcile(rotation_progress=True)
    assert progress["status"] == evidence.PROGRESS, progress
    assert progress["clusters"]["cluster-1"]["required_keys"] == sorted(keys)
    index = progress["voter_key_index"]
    if directory != "detached":
        assert len(index["native"]) == 2
        assert {row["transfer_role"] for row in index["native"]} == {
            "primary",
            "frozen",
        }
        for key in keys[1:]:
            for use in index[key]:
                assert use["backend"] == "raft"
                assert use["group"] == 17
                assert use["transfer_scope"] == identity["transfer_scope"]
                assert use["snapshot_index"] == 27
                assert use["snapshot_term"] == 2
                assert use["snapshot_ref"] == "cut"
                assert use["ref"] == "live-1"
                assert use["package_sha256"] == "bb" * 32
    else:
        assert "native" not in index
    checkpoint = tmp_path / "raft-progress.json"
    checkpoint.write_text(json.dumps(progress))
    document["voters"] = receipts[:1]
    advanced = reconcile(rotation_progress=True, resume_from=checkpoint)
    assert advanced["clusters"]["cluster-1"]["required_keys"] == ["new"]
    document.update(voters=receipts, final=final)
    result = reconcile(dependency_manifest=True)
    assert result["status"] == evidence.CLEAR, result
    assert result["dependency_manifest"]["voter_key_index"] == index
    assert "voter_key_index" not in result["fleet"]["voter_recovery"]["rolling"]


def test_retained_only_scope_requires_its_own_inventory_accounting(voter_plan):
    plan, _, _, _, publish, now = voter_plan
    report = _add_offline_scope(voter_plan)
    # Reusing the same reference in the live scope cannot account for a
    # different physical copy in a scope with no planned voters.
    assert evidence.reconcile(publish(), lambda: now)["status"] == evidence.UNVERIFIED
    plan["voter_recovery"]["retained_directories"]["offline"] = ["live-1"]
    result = evidence.reconcile(publish(), lambda: now)
    assert result["status"] == evidence.CLEAR
    assert result["fleet"]["voter_recovery"]["retained_directory_count"] == 2
    report["directory_envelope_coverage"][0]["envelope_count"] = 2
    assert evidence.reconcile(publish(), lambda: now)["status"] == evidence.UNVERIFIED
    report["directory_envelope_coverage"][0]["status"] = "unverified"
    result = evidence.reconcile(publish(), lambda: now)
    assert result["fleet"]["voter_recovery"]["status"] == evidence.UNVERIFIED


def test_voter_store_cannot_be_reused(voter_plan):
    plan, reports, receipts, path, publish, now = voter_plan
    plan["voter_recovery"]["roster"][1]["stores"] = {"live-1": "new"}
    receipts[1]["stores"] = receipts[0]["stores"]
    assert evidence.reconcile(publish(), lambda: now)["status"] == evidence.UNVERIFIED


def test_recovery_is_independently_pinned_and_rechecked(voter_plan, monkeypatch):
    plan, reports, receipts, path, publish, now = voter_plan
    plan_path = publish()
    path.write_bytes(path.read_bytes() + b" ")
    assert evidence.reconcile(plan_path, lambda: now)["status"] == evidence.UNVERIFIED
    original = evidence.match_voter_recovery

    def mutate(*args, **kwargs):
        result = original(*args, **kwargs)
        path.write_text("{}")
        return result

    monkeypatch.setattr(evidence, "match_voter_recovery", mutate)
    with pytest.raises(ValueError, match="evidence changed"):
        evidence.reconcile(publish(), lambda: now)


def test_voter_requires_complete_audited_root(voter_plan):
    plan, reports, receipts, path, publish, now = voter_plan
    coverage = reports["local"]["directory_envelope_coverage"][0]
    coverage["envelope_count"] = 4
    assert evidence.reconcile(publish(), lambda: now)["status"] == evidence.UNVERIFIED
    coverage["envelope_count"] = 3
    plan["voter_recovery"]["roster"][0]["stores"] = {"generation": "current"}
    receipts[0]["stores"] = {
        "generation": dict(
            store_id="dd" * 16, wrapping_key_id="current", envelope_sha256="cc" * 32
        )
    }
    assert evidence.reconcile(publish(), lambda: now)["status"] == evidence.UNVERIFIED


def describe_managed_table(table, generation, *, file_id=None):
    from recovery.key_dependency import primary_identity

    table["file_id"] = file_id or f"{generation:032x}"
    table.setdefault("policy_id", f"{generation + 100:032x}")
    details = table["key_dependencies"] = {
        "kind": "document" if table["table"] == "documents" else "relational",
        "primary_binding": f"{generation:064x}",
        "file_envelope_sha256": f"{generation + 10:064x}",
        "field_envelope_sha256": f"{generation + 20:064x}",
    }
    for component in ("file", "field"):
        domain, role, member = primary_identity(
            {**details, "file_id": table["file_id"]}, "primary_" + component
        )
        details[component] = dict(
            version=1,
            revision=2 if component == "file" else 1,
            role=role,
            scope=domain,
            member=member,
            key_reference=table[component + "_wrapping_key_id"],
            key_version=None,
            cipher=table[
                "file_scope_cipher" if component == "file" else "field_envelope_cipher"
            ],
            recovery="cold_reopen_and_read",
        )


@pytest.fixture
def managed_directory_receipt(inventories, tmp_path):
    from recovery import managed

    plan, reports, write, now = inventories
    local = next(entry for entry in plan["scopes"] if entry["id"] == "local")
    directory = tmp_path / "live"
    files = directory / "embedded/tables"
    files.mkdir(parents=True)
    version = "11" * 16
    (files / f"2-{version}.aflite").touch()
    (files / "2.aflite").touch()
    active = deepcopy(reports["s3"]["copies"][0]["managed_tables"][0])
    describe_managed_table(active, 1)
    prior = deepcopy(active)
    prior.update(
        role="retired",
        version=None,
        presence="file",
        reclaim_plan_sha256=None,
        envelope_sha256="dd" * 32,
        file_wrapping_key_id="previous",
    )
    pair = prior["key_dependencies"]
    pair["file"]["key_reference"] = "previous"
    pair["file_envelope_sha256"] = prior["envelope_sha256"]
    receipt = dict(
        version=1,
        directory=str(directory),
        generation=managed._generation(directory).digest.hex(),
        ordinary_tables=[],
        tables=dict(
            documents=dict(active=active, retired=[prior], table_id=2, version=version)
        ),
    )

    def reconcile():
        raw = json.dumps(receipt).encode()
        (tmp_path / "managed.json").write_bytes(raw)
        local["managed_directories"] = [
            dict(
                directory="live",
                receipt="managed.json",
                sha256=hashlib.sha256(raw).hexdigest(),
                tables={
                    name: row["active"]["policy_id"]
                    for name, row in receipt["tables"].items()
                },
            )
        ]
        return evidence.reconcile(write(), lambda: now, dependency_manifest=True)

    return files, receipt, reconcile


@pytest.mark.parametrize(
    "fault",
    ["reserved_id", "exhausted_id", "duplicate_id", "active_zero", "retired_zero"],
)
def test_managed_directory_requires_native_generation_names(
    managed_directory_receipt, fault
):
    from recovery import managed

    files, receipt, reconcile = managed_directory_receipt
    table = receipt["tables"]["documents"]
    predecessor = table["retired"][0]
    predecessor["file_wrapping_key_id"] = "retained"
    predecessor["key_dependencies"]["file"]["key_reference"] = "retained"
    assert reconcile()["status"] == evidence.CLEAR
    active = files / f"2-{table['version']}.aflite"
    prior = files / "2.aflite"
    if fault == "duplicate_id":
        # Distinct filenames still represent two active owners of the same ID.
        other = dict(table["active"], table="orders", policy_id="12" * 16)
        describe_managed_table(other, 2)
        receipt["tables"]["orders"] = dict(
            active=other, table_id=2, version="22" * 16, retired=[]
        )
        (files / f"2-{'22' * 16}.aflite").touch()
    elif fault == "active_zero":
        table["version"] = "00" * 16
        active.rename(files / f"2-{table['version']}.aflite")
    elif fault == "retired_zero":
        table["retired"][0]["version"] = "00" * 16
        prior.rename(files / f"2-{'00' * 16}.aflite")
    else:
        number = table["table_id"] = 1 if fault == "reserved_id" else 2**64 - 1
        active.rename(files / f"{number}-{table['version']}.aflite")
        prior.rename(files / f"{number}.aflite")
    # Even a fresh tree digest and a matching filename census cannot make
    # an impossible catalog into proof that every retained owner was scanned.
    receipt["generation"] = managed._generation(files.parent.parent).digest.hex()
    result = reconcile()
    assert result["status"] == evidence.UNVERIFIED
    assert result["fleet"]["unverified_scopes"] == ["local"]
    assert "dependency_manifest" not in result


@pytest.mark.parametrize("digest", ["00" * 32, hashlib.sha256(b"").hexdigest()])
def test_missing_generation_requires_nonempty_approved_envelope(
    managed_directory_receipt, digest
):
    from recovery import managed

    files, receipt, reconcile = managed_directory_receipt
    table = receipt["tables"]["documents"]
    prior = table["retired"][0]
    (files / "2.aflite").unlink()
    receipt["generation"] = managed._generation(files.parent.parent).digest.hex()
    prior["presence"] = "missing"
    prior["reclaim_successor_file_id"] = table["active"]["file_id"]
    for field in ("key_dependencies", *managed.MANAGED_CIPHERS):
        prior.pop(field)

    def repin(envelope):
        prior["envelope_sha256"] = envelope
        prior["reclaim_plan_sha256"] = canonical_json_sha256(
            dict(
                operation="retire",
                table="documents",
                expected_file_id=prior["reclaim_successor_file_id"],
                version=prior["version"],
                envelope_sha256=envelope,
            )
        )
        return reconcile()

    assert repin(prior["envelope_sha256"])["status"] == evidence.CLEAR
    result = repin(digest)
    assert result["status"] == evidence.UNVERIFIED
    assert result["fleet"]["unverified_scopes"] == ["local"]
    assert "dependency_manifest" not in result


def cancelled_managed_generation():
    return dict(
        role="cancelled",
        version="33" * 16,
        presence="missing",
        file_id="44" * 16,
        envelope_sha256=None,
        reclaim_plan_sha256=None,
        file_wrapping_key_id="previous",
        field_wrapping_key_id="previous",
    )


@pytest.mark.parametrize(
    ("level", "claim"),
    [
        ("directory", {"wrappers": [{"wrapping_key_id": "previous"}]}),
        ("table", {"file_wrapping_key_id": "previous"}),
        ("active", {"wrapping_key_id": "previous"}),
        ("retired", {"key_dependency": {"key_reference": "previous"}}),
        ("cancelled", {"restore_spools": {"scope": {"wrapping_key_id": "previous"}}}),
    ],
)
def test_managed_directory_rejects_unaccounted_key_claims(
    managed_directory_receipt, level, claim
):
    _, receipt, reconcile = managed_directory_receipt
    table = receipt["tables"]["documents"]
    prior = table["retired"][0]
    prior["file_wrapping_key_id"] = "retained"
    prior["key_dependencies"]["file"]["key_reference"] = "retained"
    cancelled = cancelled_managed_generation()
    table["retired"].append(cancelled)
    assert reconcile()["status"] == evidence.CLEAR
    owner = dict(
        directory=receipt,
        table=table,
        active=table["active"],
        retired=prior,
        cancelled=cancelled,
    )
    # Even a newly approved digest cannot cover a component the verifier
    # would silently discard when projecting file and field dependency pairs.
    owner[level].update(claim)
    result = reconcile()
    assert result["status"] == evidence.UNVERIFIED
    assert result["fleet"]["unverified_scopes"] == ["local"]
    assert "dependency_manifest" not in result


def test_managed_directory_requires_cancelled_file_identity(managed_directory_receipt):
    _, receipt, reconcile = managed_directory_receipt
    cancelled = cancelled_managed_generation()
    receipt["tables"]["documents"]["retired"].append(cancelled)
    assert reconcile()["status"] == evidence.DEPENDENCY
    cancelled["file_id"] = "00" * 16
    result = reconcile()
    assert result["status"] == evidence.UNVERIFIED
    assert "dependency_manifest" not in result


def test_managed_directory_agrees_with_rekeyed_archive(
    managed_directory_receipt, inventories, tmp_path
):
    _, receipt, reconcile = managed_directory_receipt
    _, reports, _, _ = inventories
    pinned_managed_s3_receipt(reports["s3"], tmp_path)
    # A rekey can replace the entire file while retaining the catalog policy.
    table = reports["s3"]["copies"][0]["managed_tables"][0]
    describe_managed_table(table, 1, file_id="cc" * 16)
    pair = table["key_dependencies"]
    pair["file_envelope_sha256"] = "cd" * 32
    pair["field_envelope_sha256"] = "ce" * 32
    # Native retained rows may omit the policy and inherit it from the catalog.
    receipt["tables"]["documents"]["retired"][0].pop("policy_id")
    result = reconcile()
    assert result["status"] == evidence.DEPENDENCY
    scope = manifest_scopes(result)["local"]
    generations = [
        component["managed_generation"]
        for resource in scope["resources"]
        for component in resource["components"]
        if component["scope"] == "managed_directory"
    ]
    assert len(generations) == 4
    assert {row["policy_id"] for row in generations} == {table["policy_id"]}
    assert all(row["file_id"] != table["file_id"] for row in generations)
    receipt["tables"]["documents"]["active"]["policy_id"] = "cf" * 16
    result = reconcile()
    assert result["status"] == evidence.UNVERIFIED
    assert set(result["fleet"]["unverified_scopes"]) == {"local", "s3"}
    assert "dependency_manifest" not in result


@pytest.mark.parametrize("changed", ["active", "retired"])
def test_managed_retirement_requires_fresh_generation_inventory(
    managed_directory_receipt, monkeypatch, tmp_path, changed
):
    from recovery import managed

    files, receipt, reconcile = managed_directory_receipt
    table = receipt["tables"]["documents"]
    prior = table["retired"][0]
    recovered = deepcopy(prior)
    recovered["version"] = "10" * 16
    recovered_file = files / f"2-{recovered['version']}.aflite"
    # Rewrap preserves the file ID and field envelope across all three files.
    prior["file_wrapping_key_id"] = "retained"
    pair = prior["key_dependencies"]
    pair["file"]["key_reference"] = "retained"
    pair["file_envelope_sha256"] = prior["envelope_sha256"] = "ac" * 32

    def refresh():
        receipt["generation"] = managed._generation(files.parent.parent).digest.hex()

    def blocked():
        result = reconcile()
        assert result["status"] == evidence.UNVERIFIED
        assert result["fleet"]["unverified_scopes"] == ["local"]
        assert "dependency_manifest" not in result

    def inventory(result, expected):
        rows = manifest_scopes(result)["local"]["resources"]
        observed = sorted(
            (c["member"], c["role"], c["key_reference"])
            for row in rows
            for c in row["components"]
            if c["scope"] == "managed_directory"
        )
        assert observed == sorted(
            (member, role, key if role == "file" else "current")
            for member, key in expected.items()
            for role in ("file", "field")
        )

    active = f"2-{table['version']}.aflite"
    expected = {"2.aflite": "retained", active: "current"}
    assert reconcile()["status"] == evidence.CLEAR
    collect = managed.reconcile
    replacement = tmp_path / "replacement"
    replacement.touch()

    def change_after_scan(*args, **kwargs):
        count = collect(*args, **kwargs)
        assert count == 2
        # Same filename, length and file census after the managed scan.
        replacement.replace(files / (active if changed == "active" else "2.aflite"))
        return count

    with monkeypatch.context() as patch:
        patch.setattr(managed, "reconcile", change_after_scan)
        blocked()
    blocked()  # A retry still has the stale receipt.

    recovered_file.touch()
    refresh()
    blocked()  # Fresh digest, missing retained file in the catalog.
    table["retired"].append(recovered)
    result = reconcile()
    assert result["status"] == evidence.DEPENDENCY
    inventory(result, {**expected, recovered_file.name: "previous"})
    previous = next(key for key in result["fleet"]["keys"] if key["key"] == "previous")
    (blocker,) = previous["dependencies"]
    assert blocker["member"] == recovered_file.name and blocker["state"] == "retired"

    recovered_file.unlink()
    refresh()
    recovered["presence"] = "missing"
    for field in ("key_dependencies", *managed.MANAGED_CIPHERS):
        recovered.pop(field)
    blocked()  # Absence alone does not certify reclaim.
    recovered["reclaim_successor_file_id"] = table["active"]["file_id"]
    recovered["reclaim_plan_sha256"] = canonical_json_sha256(
        dict(
            operation="retire",
            table="documents",
            expected_file_id=table["active"]["file_id"],
            version=recovered["version"],
            envelope_sha256=recovered["envelope_sha256"],
        )
    )
    result = reconcile()
    assert result["status"] == evidence.CLEAR
    inventory(result, expected)


@pytest.mark.parametrize(
    "relative",
    ["embedded/tables/retained", "embedded/retained", "retained", "."],
)
def test_nested_managed_copy_requires_independent_evidence(
    managed_directory_receipt, relative
):
    from recovery import managed
    from recovery.generations import root_generation

    files, receipt, reconcile = managed_directory_receipt
    prior = receipt["tables"]["documents"]["retired"][0]
    prior["file_wrapping_key_id"] = "retained"
    prior["key_dependencies"]["file"]["key_reference"] = "retained"
    assert reconcile()["status"] == evidence.CLEAR
    # A retained copy sharing the active or retired basename is outside
    # the flat catalog census. Even a fresh tree digest cannot attest its keys.
    directory = files.parent.parent
    archive = directory / relative
    archive.mkdir(exist_ok=True)
    (archive / "2.aflite").write_bytes(b"retained generation")
    with pytest.raises(ValueError, match="untracked_managed_generation"):
        managed._generation(directory)
    # Replaying a previously collected inventory must enforce the same rule.
    generation = root_generation(directory, 4096, independent=True)
    receipt["generation"] = generation.digest.hex()
    result = reconcile()
    assert result["status"] == evidence.UNVERIFIED
    assert result["fleet"]["unverified_scopes"] == ["local"]
    assert "dependency_manifest" not in result


def test_unpublished_managed_generation_blocks_replay(managed_directory_receipt):
    files, _, reconcile = managed_directory_receipt
    assert reconcile()["status"] == evidence.DEPENDENCY
    stage = files / (".antfly-protected-" + "45" * 16)
    stage.mkdir()
    (stage / "table.aflite").write_bytes(b"pending")
    result = reconcile()
    assert result["status"] == evidence.UNVERIFIED
    assert result["fleet"]["unverified_scopes"] == ["local"]
    local = next(scope for scope in result["scopes"] if scope["id"] == "local")
    assert local["reason"] == "managed_generation_staging_incomplete"
    assert "dependency_manifest" not in result


def test_managed_directory_reconciles_reused_retained_field_envelope(
    managed_directory_receipt,
):
    _, receipt, reconcile = managed_directory_receipt
    prior = receipt["tables"]["documents"]["retired"][0]
    pair = prior["key_dependencies"]
    # Retiring the old file wrapper is blocked even though the field
    # envelope was preserved unchanged across the cutover.
    assert reconcile()["status"] == evidence.DEPENDENCY
    prior["field_wrapping_key_id"] = pair["field"]["key_reference"] = "other"
    result = reconcile()
    assert result["status"] == evidence.UNVERIFIED
    assert result["fleet"]["unverified_scopes"] == ["local"]
    assert "dependency_manifest" not in result
    pair["field_envelope_sha256"] = "fe" * 32
    assert reconcile()["status"] == evidence.DEPENDENCY


@pytest.mark.parametrize(
    "change",
    [
        "outer",
        "file",
        "field",
        "missing-layer",
        "shared-file",
        "shared-field",
        "shared-role",
        "shared-owner",
        "shared-policy",
        "managed-generation",
        "file_id",
        "policy_id",
        "invalid-policy",
        "size",
        "different-bytes",
        "stream",
        "cipher",
        "envelope-cipher",
        *MANAGED_TABLE_CIPHERS,
    ],
)
def test_local_and_s3_archive_bindings(inventories, tmp_path, change):
    plan, reports, write, now = inventories
    scope = next(s for s in plan["scopes"] if s["id"] == "local")
    scope["retained_roots"] = _fixture_roots(tmp_path, offline="managed_afe")
    inventory = tmp_path / scope["inventory"]
    document = json.loads(inventory.read_bytes())
    remote = reports["s3"]["copies"][0]
    local = dict(
        ref="offline",
        format="managed_afe",
        expected_sha256=remote["sha256"],
        size_bytes=remote["size_bytes"],
        object_id=remote["object_id"],
        archive_cipher=remote["cipher"],
        envelope_cipher=remote["envelope_cipher"],
        wrapping_key_id=remote["wrapping_key_id"],
        ordinary_tables=remote["ordinary_tables"],
        tables=[dict(t) for t in reversed(remote["managed_tables"])],
        status="verified_other_key",
    )
    reports["local"]["copies"].append(local)
    item = dict(
        ref="offline",
        format="managed_afe",
        path="offline.afe",
        sha256=remote["sha256"],
        tables=remote["tables"],
        ordinary_tables=remote["ordinary_tables"],
    )
    document["copies"].append(item)

    def reconcile():
        inventory.write_text(json.dumps(document))
        scope["inventory_sha256"] = reports["local"]["inventory_sha256"] = (
            hashlib.sha256(inventory.read_bytes()).hexdigest()
        )
        return evidence.reconcile(write(), lambda: now)

    if change == "managed-generation" or change.startswith("shared-"):
        local["key_dependency"] = remote["key_dependency"] = dict(
            version=1,
            revision=1,
            role="backup_stream",
            scope="antfly/backup-stream-key/v1",
            member=remote["object_id"],
            key_reference=remote["wrapping_key_id"],
            key_version=None,
            cipher=remote["envelope_cipher"],
            recovery="restore_and_read",
        )
        for i, table in enumerate(remote["managed_tables"], 1):
            describe_managed_table(table, i)
            describe_managed_table(local["tables"][-i], i)
    elif change in ("file_id", "policy_id", "invalid-policy"):
        for i, table in enumerate(remote["managed_tables"], 1):
            table.update(file_id=f"{i:032x}", policy_id=f"{i + 10:032x}")
            local["tables"][-i].update(table)
    # S3 storage encryption is independent of the archive's wrapping keys.
    assert reconcile()["status"] == evidence.CLEAR
    if change.startswith("shared-"):
        # Independent archive streams can contain the same authenticated
        # inner envelopes even when the backup stream key has changed.
        item["sha256"] = local["expected_sha256"] = "fa" * 32
        local["object_id"] = "fb" * 16
        local["wrapping_key_id"] = "other"
        local["key_dependency"] = dict(
            remote["key_dependency"], member=local["object_id"], key_reference="other"
        )
        assert reconcile()["status"] == evidence.CLEAR
        table = local["tables"][0]
        pair = table["key_dependencies"]
        if change == "shared-policy":
            # A rewrap and a fresh backup can change all three digests.
            # The primary still commits to the same immutable policy.
            pair["file_envelope_sha256"] = "e7" * 32
            pair["field_envelope_sha256"] = "e8" * 32
            assert reconcile()["status"] == evidence.CLEAR
            table["policy_id"] = "e9" * 16
        elif change == "shared-role":
            pair["file_envelope_sha256"] = pair["field_envelope_sha256"]
        elif change == "shared-owner":
            describe_managed_table(table, 3)
            table["key_dependencies"]["field_envelope_sha256"] = pair[
                "field_envelope_sha256"
            ]
        else:
            role = change.removeprefix("shared-")
            table[role + "_wrapping_key_id"] = pair[role]["key_reference"] = "previous"
            digest = role + "_envelope_sha256"
            original = pair[digest]
            pair[digest] = "fc" * 32
            # Rewrapping just this role can preserve the other envelope.
            assert reconcile()["status"] == evidence.DEPENDENCY
            pair[digest] = original
        result = evidence.reconcile(write(), lambda: now, dependency_manifest=True)
        assert result["status"] == evidence.UNVERIFIED
        assert set(result["fleet"]["unverified_scopes"]) == {"local", "s3"}
        assert "dependency_manifest" not in result
        if change in ("shared-file", "shared-field"):
            previous = next(
                k for k in result["fleet"]["keys"] if k["key"] == "previous"
            )
            assert previous["dependencies"] == [
                dict(scope_id="local", ref="offline", format="managed_afe")
            ]
        return
    if change == "managed-generation":
        for copy, tables in ((local, "tables"), (remote, "managed_tables")):
            outer = copy.pop("key_dependency")
            assert reconcile()["status"] == evidence.UNVERIFIED
            copy["key_dependency"] = outer
            inner = [t.pop("key_dependencies") for t in copy[tables]]
            assert reconcile()["status"] == evidence.UNVERIFIED
            for table, pair in zip(copy[tables], inner):
                table["key_dependencies"] = pair
        assert reconcile()["status"] == evidence.CLEAR
        pair = local["tables"][0]["key_dependencies"]
        for field in ("file_envelope_sha256", "field_envelope_sha256"):
            expected = pair[field]
            pair[field] = "ab" * 32
            result = reconcile()
            assert set(result["fleet"]["unverified_scopes"]) == {"local", "s3"}
            pair[field] = expected
        describe_managed_table(local["tables"][0], 3)
    elif change in ("file_id", "policy_id"):
        local["tables"][0][change] = "ab" * 16
    elif change == "invalid-policy":
        local["tables"][0]["policy_id"] = None
    elif change == "size":
        local["size_bytes"] += 1
    elif change == "stream":
        local["object_id"] = "ee" * 16
    elif change == "cipher":
        local["archive_cipher"] = "unsupported"
    elif change == "envelope-cipher":
        local["envelope_cipher"] = "unsupported"
    elif change in MANAGED_TABLE_CIPHERS:
        local["tables"][0][change] = "unsupported"
    elif change == "missing-layer":
        scope["retained_roots"] = _fixture_roots(tmp_path, offline="afe")
        for row in (local, item):
            row.update(format="afe")
            del row["tables"], row["ordinary_tables"]
    elif change in ("outer", "different-bytes"):
        local["wrapping_key_id"] = "another"
        if change == "different-bytes":
            item["sha256"] = local["expected_sha256"] = "fa" * 32
            assert reconcile()["status"] == evidence.CLEAR
            return
    else:
        local["tables"][0][change + "_wrapping_key_id"] = "previous"
    result = reconcile()
    assert result["status"] == evidence.UNVERIFIED
    # Reject unsupported suites before adding the report to the fleet.
    expected = (
        {"local"}
        if change
        in ("cipher", "envelope-cipher", "invalid-policy", *MANAGED_TABLE_CIPHERS)
        else {"local", "s3"}
    )
    assert set(result["fleet"]["unverified_scopes"]) == expected
    assert all(k["status"] == evidence.UNVERIFIED for k in result["fleet"]["keys"])
    if change in ("field", "file"):
        previous = next(k for k in result["fleet"]["keys"] if k["key"] == "previous")
        assert previous["dependencies"] == [
            dict(scope_id="local", ref="offline", format="managed_afe")
        ]


@pytest.mark.parametrize(
    "change",
    [
        "group",
        "digest",
        "envelope",
        "manifest",
        "projection",
        "wal",
        "unclassified",
        "size",
    ],
)
def test_same_scope_native_archive_requires_consistent_group_keys(
    inventories, tmp_path, change
):
    plan, reports, write, now = inventories
    scope = next(s for s in plan["scopes"] if s["id"] == "local")
    inventory = tmp_path / scope["inventory"]
    document = json.loads(inventory.read_bytes())
    for ref in ("first", "mirror"):
        identity = dict(ref=ref, format="native_primary_afe")
        document["copies"].append(
            dict(
                **identity,
                path=ref + ".afe",
                sha256="ef" * 32,
                native_primary_owners=[dict(group_id=g, owner="node") for g in (1, 2)],
            )
        )
        reports["local"]["copies"].append(
            dict(
                **identity,
                expected_sha256="ef" * 32,
                status="verified_other_key",
                native_unclassified_artifacts=0,
                wrapping_key_id="outer",
                object_id="ea" * 16,
                native_primaries=[
                    dict(
                        group_id=g,
                        wrapping_key_id=f"inner-{g}",
                        envelope_cipher="aes256-gcm",
                        checkpoint_ciphers={
                            "manifest_cipher": "aes256-gcm",
                            "aes256_gcm_runs": g,
                        },
                        projection_ciphers={
                            "aes256_gcm_artifacts": g,
                            "wal_extents": 1,
                            "wal_ciphers": {
                                "aes256_gcm_records": g,
                            },
                            "cipher_free_controls": 0,
                        },
                        envelope_sha256=f"{g:02x}" * 32,
                    )
                    for g in (1, 2)
                ],
            )
        )
    inventory.write_text(json.dumps(document))
    scope["inventory_sha256"] = reports["local"]["inventory_sha256"] = hashlib.sha256(
        inventory.read_bytes()
    ).hexdigest()
    mirror = reports["local"]["copies"][-1]["native_primaries"]
    mirror.reverse()
    assert evidence.reconcile(write(), lambda: now)["status"] == evidence.CLEAR
    if change == "group":
        # The same set of key IDs with swapped group assignments is inconsistent.
        mirror[0]["group_id"], mirror[1]["group_id"] = 1, 2
    elif change == "envelope":
        mirror[0]["envelope_cipher"] = "unsupported"
    elif change == "manifest":
        mirror[0]["checkpoint_ciphers"]["manifest_cipher"] = "unsupported"
    elif change == "projection":
        mirror[0]["projection_ciphers"]["aes256_gcm_artifacts"] += 1
    elif change == "wal":
        mirror[0]["projection_ciphers"]["wal_ciphers"]["aes256_gcm_records"] += 1
    elif change == "unclassified":
        reports["local"]["copies"][-1]["native_unclassified_artifacts"] = 1
    elif change == "size":
        reports["local"]["copies"][-1]["size_bytes"] = 0
    else:
        mirror[0]["envelope_sha256"] = "44" * 32
    result = evidence.reconcile(write(), lambda: now)
    assert result["status"] == evidence.UNVERIFIED
    assert result["fleet"]["unverified_scopes"] == ["local"]


def _retained_lite_scope(
    inventories, tmp_path, name, path, token, *, retiring=False, mount=""
):
    plan, reports, _, _ = inventories
    template = next(entry for entry in plan["scopes"] if entry["id"] == "local")
    scope = dict(
        deepcopy(template),
        id=name,
        inventory=os.path.join(mount, name + ".inventory.json"),
        report=name + ".json",
        scope={"directory_envelope_roots": [], "repository_roots": []},
    )
    scope.pop("destruction_records", None)
    scope.pop("destruction_records_sha256", None)
    item = {"ref": name, "format": "aflite", "path": str(path), "sha256": token * 32}
    raw = json.dumps({"version": 1, "copies": [item]}).encode()
    (tmp_path / mount).mkdir(exist_ok=True)
    (tmp_path / scope["inventory"]).write_bytes(raw)
    scope["inventory_sha256"] = hashlib.sha256(raw).hexdigest()
    plan["scopes"].append(scope)
    reports[name] = dict(
        deepcopy(reports["local"]),
        inventory_sha256=scope["inventory_sha256"],
        status=evidence.DEPENDENCY if retiring else evidence.CLEAR,
        directory_envelope_coverage=[],
        copies=[
            {
                "ref": name,
                "format": "aflite",
                "expected_sha256": item["sha256"],
                "status": "requires_key" if retiring else "verified_other_key",
                "wrapping_key_id": "old" if retiring else "active",
                "object_id": token * 16,
                "documents": 1,
                "envelope_cipher": "aes256-gcm",
            }
        ],
    )
    reports[name].pop("destruction_records_sha256", None)


@pytest.mark.parametrize("reverse", [False, True])
@pytest.mark.parametrize("mode", ["agree", "separate", "changed", "still_needed"])
def test_fleet_pins_local_generation_by_mount(inventories, tmp_path, reverse, mode):
    plan, _, write, now = inventories
    _retained_lite_scope(inventories, tmp_path, "first", "disk/copy.aflite", "65")
    _retained_lite_scope(inventories, tmp_path, "mirror", "disk/./copy.aflite", "65")
    detached = mode == "separate"
    _retained_lite_scope(
        inventories,
        tmp_path,
        "last",
        "disk/copy.aflite" if detached else tmp_path / "disk/copy.aflite",
        "65" if mode == "agree" else "66",
        retiring=mode == "still_needed",
        mount="detached" if detached else "",
    )
    if reverse:
        plan["scopes"].reverse()
    result = evidence.reconcile(write(), lambda: now, dependency_manifest=True)
    if mode in ("separate", "agree"):
        assert result["status"] == evidence.CLEAR, result
        return
    assert result["status"] == evidence.UNVERIFIED
    assert set(result["fleet"]["unverified_scopes"]) == {"first", "mirror", "last"}
    assert "dependency_manifest" not in result
    assert all(row["status"] == evidence.UNVERIFIED for row in result["fleet"]["keys"])
    if mode == "still_needed":
        old = next(row for row in result["fleet"]["keys"] if row["key"] == "old")
        assert any(row["scope_id"] == "last" for row in old["dependencies"])


@pytest.mark.parametrize("path", ["aflite", "aflite/recovered.aflite"])
def test_fleet_rejects_active_path_claimed_destroyed(
    inventories, destroyed_fleet_copies, tmp_path, path
):
    _, _, write, _ = inventories
    _retained_lite_scope(inventories, tmp_path, "survivor", path, "cd")
    result = evidence.reconcile(
        write(), lambda: datetime.now(UTC), dependency_manifest=True
    )
    assert result["status"] == evidence.UNVERIFIED
    assert set(result["fleet"]["unverified_scopes"]) == {"local", "survivor"}
    assert "dependency_manifest" not in result


@pytest.mark.parametrize(
    "field", ["wrapping_key_id", "object_id", "envelope_cipher", "documents"]
)
def test_same_lite_file_requires_one_key_and_identity(inventories, tmp_path, field):
    plan, reports, write, now = inventories
    scope = next(s for s in plan["scopes"] if s["id"] == "local")
    inventory = tmp_path / scope["inventory"]
    document = json.loads(inventory.read_bytes())
    for ref in ("live", "retained"):
        document["copies"].append(
            dict(ref=ref, format="aflite", path=ref + ".aflite", sha256="65" * 32)
        )
        reports["local"]["copies"].append(
            dict(
                ref=ref,
                format="aflite",
                expected_sha256="65" * 32,
                status="verified_other_key",
                wrapping_key_id="active",
                object_id="ab" * 16,
                documents=1,
                envelope_cipher="aes256-gcm",
            )
        )
    inventory.write_text(json.dumps(document))
    scope["inventory_sha256"] = reports["local"]["inventory_sha256"] = hashlib.sha256(
        inventory.read_bytes()
    ).hexdigest()
    assert evidence.reconcile(write(), lambda: now)["status"] == evidence.CLEAR
    mirror = reports["local"]["copies"][-1]
    mirror[field] = {
        "object_id": "cd" * 16,
        "documents": 2,
        "wrapping_key_id": "different",
        "envelope_cipher": "unsupported",
    }[field]
    result = evidence.reconcile(write(), lambda: now)
    assert result["status"] == evidence.UNVERIFIED
    assert result["fleet"]["unverified_scopes"] == ["local"]


@pytest.mark.parametrize(
    "fmt,change",
    [
        ("raft_ordinary_state", "descriptor"),
        ("raft_physical_generation", "descriptor"),
        ("raft_managed_primary", "descriptor"),
        ("raft_cohort_snapshot", "descriptor"),
        ("raft_rotation_capture", "descriptor"),
        ("raft_cohort_selection", "descriptor"),
        ("raft_cohort_snapshot", "role"),
        ("raft_cohort_snapshot", "cipher"),
        ("raft_cohort_snapshot", "stream_envelope"),
        ("raft_rotation_capture", "stream_envelope"),
        ("raft_physical_generation", "stream_envelope"),
        ("raft_ordinary_state", "stream_envelope"),
        ("raft_cohort_selection", "phase"),
        ("raft_cohort_selection", "selector_cut"),
        ("raft_rotation_capture", "sequence"),
        ("raft_managed_primary", "role"),
        ("raft_managed_primary", "envelope_cipher"),
        ("raft_managed_primary", "scope_cipher"),
        ("raft_managed_primary", "value_cipher"),
        ("raft_physical_generation", "path"),
        ("raft_physical_generation", "scope_cipher"),
        ("raft_physical_generation", "envelope_cipher"),
        ("raft_physical_generation", "value_cipher"),
        ("raft_physical_generation", "run_ciphers"),
        ("raft_ordinary_state", "cipher"),
        ("raft_ordinary_state", "wal_ciphers"),
        ("raft_ordinary_state", "manifest_ciphers"),
        ("raft_ordinary_state", "dependency"),
    ],
)
def test_raft_mirrors_bind_the_same_wrappers(inventories, tmp_path, fmt, change):
    from copy import deepcopy

    plan, reports, write, now = inventories
    scope = next(s for s in plan["scopes"] if s["id"] == "local")
    mirror = deepcopy(scope)
    mirror.update(
        id="replica", report="replica.json", inventory="replica.inventory.json"
    )
    mirror["scope"]["directory_envelope_roots"] = []
    plan["scopes"].append(mirror)
    reports["replica"] = deepcopy(reports["local"])
    reports["replica"].update(directory_envelope_coverage=[], copies=[])
    cut = dict(term=2, index=3, donor=4)
    common = dict(group=1, cohort="aa" * 32, scope="bb" * 16)
    primary = dict(kind="document", primary_binding="cc" * 32, file_id="dd" * 16)
    if fmt in evidence.RAFT_DIRECTORY_FORMATS:
        descriptor = dict(
            **common,
            wal_owner="node",
            apply_scope="ab" * 16,
            snapshots=[
                dict(path=f"snapshots/state-{i}-2.snap", cut={**cut, "index": i})
                for i in (3, 4)
            ],
        )
        ordinary = fmt == "raft_ordinary_state"
        if not ordinary:
            descriptor.update(**primary, base_cut=cut)
        fields = dict(descriptor=descriptor)
        locations = evidence.physical_wrapper_locations(descriptor, ordinary=ordinary)
        wrappers = [
            dict(
                role=role,
                path=path,
                wrapping_key_id=f"{role}-{path}",
                cipher="aes256-gcm",
            )
            for role, path in sorted(locations)
        ]
    else:
        fields = {
            "raft_cohort_snapshot": dict(**common, **cut, owner="node"),
            "raft_cohort_selection": dict(
                group=1,
                enrollment="ee" * 32,
                cohort=common["cohort"],
                file_id=primary["file_id"],
            ),
            "raft_rotation_capture": dict(**common, **cut, sequence=1),
            "raft_managed_primary": primary,
        }[fmt]
        wrappers = [
            dict(role=role, wrapping_key_id=role, cipher="aes256-gcm")
            for role in sorted(retained_model.RAFT_WRAPPER_ROLES[fmt])
        ]
    if change == "stream_envelope":
        for wrapper in wrappers:
            if wrapper["role"] in ("snapshot", "projection", "primary"):
                wrapper["envelope_cipher"] = "aes256-gcm"
    if fmt in ("raft_managed_primary", "raft_physical_generation"):
        by_role = {w["role"]: w for w in wrappers}
        by_role["primary_file"].update(
            envelope_cipher="aes256-gcm", scope_cipher="aes256-gcm"
        )
        by_role["primary_field"]["value_cipher"] = "aes256-gcm"

    def add(entry):
        report = reports[entry["id"]]
        path = tmp_path / entry["inventory"]
        doc = (
            json.loads(path.read_bytes())
            if path.exists()
            else dict(version=1, copies=[])
        )
        identity = dict(ref="retained", format=fmt, **deepcopy(fields))
        item = dict(**identity, path=entry["id"], sha256="ef" * 32)
        row = dict(
            **identity,
            expected_sha256=item["sha256"],
            status="verified_other_key",
            wrappers=deepcopy(wrappers),
        )
        if fmt == "raft_cohort_selection":
            row["phase"] = "selected"
            if change == "selector_cut":
                row.update(
                    index=3, term=2, manifest_sha256="ba" * 32, rotation_sequence=1
                )
        if fmt in evidence.RAFT_DIRECTORY_FORMATS and change.endswith("_ciphers"):
            row.update(
                files=32,
                wal_ciphers=dict(segments=1, aes256_gcm_records=1),
                manifest_ciphers=dict(
                    journals=3,
                    checkpoints=3,
                    sealed_manifests=0,
                    unverified_checkpoints=0,
                    links=3,
                    aes256_gcm_frames=3,
                ),
                run_ciphers=dict(aes256_gcm_files=1),
            )
        doc["copies"].append(item)
        report["copies"].append(row)

        def pin():
            path.write_text(json.dumps(doc))
            entry["inventory_sha256"] = report["inventory_sha256"] = hashlib.sha256(
                path.read_bytes()
            ).hexdigest()

        pin()
        return item, row, pin

    add(scope)
    item, row, pin = add(mirror)
    row["wrappers"].reverse()
    if "descriptor" in item:
        item["descriptor"]["snapshots"].reverse()
    pin()
    assert evidence.reconcile(write(), lambda: now)["status"] == evidence.CLEAR
    if change == "descriptor":
        from recovery.key_dependency import cohort_identity, primary_identity

        mirror["key_dependency_version"] = 1
        mirror["retained_roots"] = {
            str(tmp_path / "replica"): {"kind": fmt, "refs": ["retained"]}
        }
        assert evidence.reconcile(write(), lambda: now)["status"] == evidence.UNVERIFIED
        for wrapper in row["wrappers"]:
            role = wrapper["role"]
            if role in ("projection", "primary", "snapshot"):
                wrapper["envelope_cipher"] = "aes256-gcm"
                next(
                    w
                    for w in reports["local"]["copies"][-1]["wrappers"]
                    if w["role"] == role and w.get("path") == wrapper.get("path")
                )["envelope_cipher"] = "aes256-gcm"
            revision = 1
            if role in ("primary_file", "primary_field"):
                wrapper["envelope_sha256"] = (
                    "ac" * 32 if role == "primary_file" else "ad" * 32
                )
                native_scope, native_role, member = primary_identity(primary, role)
                if role == "primary_file":
                    revision = 2
            elif role in ("consensus_wal", "apply_sentinel", "apply_group"):
                wrapper["envelope_sha256"] = hashlib.sha256(role.encode()).hexdigest()
                wrapper["store_id"] = hashlib.sha256(
                    wrapper["path"].encode()
                ).hexdigest()[:32]
                native_scope, native_role = (
                    "antfly/directory-primary-key/v1",
                    "directory",
                )
                prefix = "antfly/data-raft/apply/v1/" + "ab" * 16
                member = {
                    "consensus_wal": "node",
                    "apply_sentinel": prefix + "/root",
                    "apply_group": prefix + "/group-1",
                }[role]
            else:
                source = item
                if fmt in evidence.RAFT_DIRECTORY_FORMATS:
                    if role == "cohort_manifest":
                        role = "manifest"
                        point = descriptor["base_cut"]
                    else:
                        point = next(
                            s["cut"]
                            for s in descriptor["snapshots"]
                            if s["path"] == wrapper["path"]
                        )
                    source = dict(
                        format="raft_cohort_snapshot", owner="node", **common, **point
                    )
                native_scope, member = cohort_identity(source, role)
                native_role = "raft_" + role
            wrapper["key_dependency"] = dict(
                version=1,
                scope=native_scope,
                member=member,
                revision=revision,
                role=native_role,
                key_reference=wrapper["wrapping_key_id"],
                key_version=None,
                cipher="aes256-gcm",
                recovery="cold_reopen_and_read",
            )
        assert evidence.reconcile(write(), lambda: now)["status"] == evidence.CLEAR
        row["wrappers"][0]["key_dependency"]["member"] = "wrong"
        assert evidence.reconcile(write(), lambda: now)["status"] == evidence.UNVERIFIED
        return
    if change == "stream_envelope":
        wrapper = next(w for w in row["wrappers"] if w["role"] == "projection")
        wrapper["envelope_cipher"] = "unsupported"
        if fmt not in evidence.RAFT_DIRECTORY_FORMATS:
            # Standalone roles have no path qualifier, even on another host.
            wrapper["path"] = "mirror"
    elif change == "cipher":
        row["wrappers"][0]["cipher"] = "unsupported"
    elif change in ("envelope_cipher", "scope_cipher", "value_cipher"):
        wrapper = next(w for w in row["wrappers"] if change in w)
        wrapper[change] = "unsupported"
    elif change.endswith("_ciphers"):
        counter = {
            "wal_ciphers": "aes256_gcm_records",
            "manifest_ciphers": "aes256_gcm_frames",
            "run_ciphers": "aes256_gcm_files",
        }[change]
        row[change][counter] += 1
    elif change == "phase":
        row["phase"] = "fenced"
    elif change == "selector_cut":
        row["rotation_sequence"] = 2
    elif change == "sequence":
        row["sequence"] = item["sequence"] = 2
    elif change == "dependency":
        row["wrappers"][0]["wrapping_key_id"] = "previous"
    else:
        # An unchanged set of keys still has to match each role and path.
        a, b = [
            w for w in row["wrappers"] if change == "role" or w["role"] == "snapshot"
        ][:2]
        a["wrapping_key_id"], b["wrapping_key_id"] = (
            b["wrapping_key_id"],
            a["wrapping_key_id"],
        )
    pin()
    result = evidence.reconcile(write(), lambda: now)
    assert result["status"] == evidence.UNVERIFIED
    if change in (
        "stream_envelope",
        "cipher",
        "envelope_cipher",
        "scope_cipher",
        "value_cipher",
    ):
        assert result["fleet"]["unverified_scopes"] == ["replica"]
        return
    assert set(result["fleet"]["unverified_scopes"]) == {"local", "replica"}
    if change == "dependency":
        previous = next(k for k in result["fleet"]["keys"] if k["key"] == "previous")
        assert previous["dependencies"] == [
            dict(scope_id="replica", ref="retained", format=fmt)
        ]
    else:
        item["sha256"] = row["expected_sha256"] = "fa" * 32
        pin()
        assert evidence.reconcile(write(), lambda: now)["status"] == evidence.CLEAR


@pytest.mark.parametrize(
    "change",
    [
        "manifest",
        "catalog",
        "digest",
        "stream",
        "key",
        "duplicate",
        "blob-size",
        "blob-payload",
        "blob-stream",
        "blob-cipher",
        "blob-envelope-cipher",
        "partial-descriptors",
        "invalid-backup-id",
        "null-backup-id",
    ],
)
def test_native_repository_blobs_reconcile_with_independent_afe(
    inventories, tmp_path, change
):
    plan, reports, write, now = inventories
    scope = next(s for s in plan["scopes"] if s["id"] == "local")
    inventory = tmp_path / scope["inventory"]
    document = json.loads(inventory.read_bytes())
    rows = reports["local"]["copies"]
    shard = dict(
        path="shard-42.afe",
        size_bytes=256,
        payload_format="other",
        role="encrypted_shard",
        content_sha256="bb" * 32,
        stream_id="ab" * 16,
        archive_cipher="aes256-gcm",
        envelope_cipher="aes256-gcm",
        wrapping_key_id="current",
    )
    catalog = dict(
        path="catalog.afe",
        role="catalog",
        content_sha256="bc" * 32,
        stream_id="ac" * 16,
        wrapping_key_id="catalog",
    )
    roots = [str(tmp_path / name) for name in ("first", "second")]
    scope["scope"]["repository_roots"] = roots
    reports["local"]["repository_coverage"] = [
        dict(path=root, status="verified", manifest_count=1, blob_count=2)
        for root in roots
    ]
    for ref, wrappers in (
        ("first", [shard, catalog]),
        ("second", [dict(catalog), dict(shard)]),
    ):
        identity = dict(
            ref=ref, format="native_repository", manifest_trust=manifest_trust()
        )
        document["copies"].append(
            dict(
                **identity,
                path=ref,
                sha256="fa" * 32,
                signature_set="signatures",
                policy="policy",
            )
        )
        rows.append(
            dict(
                **identity,
                expected_sha256="fa" * 32,
                manifest_sha256="fa" * 32,
                manifest_policy_generation=3,
                verified_object_count=2,
                wrappers=wrappers,
                status="verified_other_key",
            )
        )
    blob = dict(ref="blob", format="afe")
    document["copies"].append(
        dict(**blob, path="shard.afe", sha256=shard["content_sha256"])
    )
    rows.append(
        dict(
            **blob,
            expected_sha256=shard["content_sha256"],
            object_id=shard["stream_id"],
            size_bytes=shard["size_bytes"],
            payload_format=shard["payload_format"],
            archive_cipher=shard["archive_cipher"],
            envelope_cipher=shard["envelope_cipher"],
            wrapping_key_id=shard["wrapping_key_id"],
            status="verified_other_key",
        )
    )
    inventory.write_text(json.dumps(document))
    scope["inventory_sha256"] = reports["local"]["inventory_sha256"] = hashlib.sha256(
        inventory.read_bytes()
    ).hexdigest()
    assert evidence.reconcile(write(), lambda: now)["status"] == evidence.CLEAR
    if change == "partial-descriptors":
        for repository in rows[-3:-1]:
            for member in repository["wrappers"]:
                member["envelope_cipher"] = "aes256-gcm"
                member["key_dependency"] = dict(
                    version=1,
                    role="backup_stream",
                    scope="antfly/backup-stream-key/v1",
                    member=member["stream_id"],
                    revision=1,
                    key_reference=member["wrapping_key_id"],
                    key_version=None,
                    cipher=member["envelope_cipher"],
                    recovery="restore_and_read",
                )
        # The repository is covered, but its independent mirror must also
        # be approved when descriptors are nested inside native wrappers.
        assert evidence.reconcile(write(), lambda: now)["status"] == evidence.UNVERIFIED
        scope["retained_roots"] = _fixture_roots(tmp_path)
        scope["retained_roots"][str(tmp_path / "shard.afe")] = dict(
            kind="afe", refs=["blob"]
        )
        assert evidence.reconcile(write(), lambda: now)["status"] == evidence.CLEAR
        del catalog["key_dependency"]
    elif change == "manifest":
        rows[-2]["manifest_sha256"] = "ab" * 32
    elif change in ("invalid-backup-id", "null-backup-id"):
        rows[-2]["backup_id"] = "../mirror" if change == "invalid-backup-id" else None
    elif change == "catalog":
        catalog["role"] = "encrypted_shard"
    elif change == "digest":
        shard["content_sha256"] = "ba" * 32
    elif change == "duplicate":
        shard["content_sha256"] = catalog["content_sha256"]
    elif change == "blob-size":
        rows[-1]["size_bytes"] += 1
    elif change == "blob-payload":
        rows[-1]["payload_format"] = "embedded"
    elif change == "blob-stream":
        rows[-1]["object_id"] = "fe" * 16
    elif change == "blob-envelope-cipher":
        rows[-1]["envelope_cipher"] = "unsupported"
    elif change == "blob-cipher":
        rows[-1]["archive_cipher"] = "unsupported"
    elif change == "stream":
        shard["stream_id"] = "ad" * 16
    else:
        rows[-1]["wrapping_key_id"] = "previous"
    result = evidence.reconcile(write(), lambda: now)
    assert result["status"] == evidence.UNVERIFIED
    assert result["fleet"]["unverified_scopes"] == ["local"]
    if change == "key":
        previous = next(k for k in result["fleet"]["keys"] if k["key"] == "previous")
        assert previous["dependencies"] == [dict(scope_id="local", **blob)]


@pytest.mark.parametrize(
    "change",
    [
        "owner",
        "key",
        "digest",
        "missing",
        "independent",
        "envelope-cipher",
        "descriptors",
    ],
)
def test_native_primary_binding_survives_archive_reencryption(
    inventories, tmp_path, change
):
    from copy import deepcopy

    plan, reports, write, now = inventories
    local = next(s for s in plan["scopes"] if s["id"] == "local")
    scope = deepcopy(local)
    scope.update(
        id="archive", inventory="archive.inventory.json", report="archive.json"
    )
    scope["scope"]["directory_envelope_roots"] = []
    plan["scopes"].append(scope)
    report = reports["archive"] = deepcopy(reports["local"])
    report.update(directory_envelope_coverage=[], copies=[])
    copies = []
    for ref, digest in (("original", "23"), ("rewrapped", "24")):
        identity = dict(ref=ref, format="native_primary_afe")
        copies.append(
            dict(
                **identity,
                path=ref + ".afe",
                sha256=digest * 32,
                native_primary_owners=[dict(group_id=7, owner="node")],
            )
        )
        report["copies"].append(
            dict(
                **identity,
                expected_sha256=digest * 32,
                wrapping_key_id=ref,
                object_id="eb" * 16,
                status="verified_other_key",
                native_primaries=[
                    dict(
                        group_id=7,
                        wrapping_key_id="current",
                        envelope_sha256="cc" * 32,
                        envelope_cipher="aes256-gcm",
                        # Different cuts may reuse this envelope, with different runs.
                        checkpoint_ciphers={
                            "manifest_cipher": "aes256-gcm",
                            "aes256_gcm_runs": len(copies),
                        },
                    )
                ],
            )
        )

    def reconcile():
        raw = json.dumps(dict(version=1, copies=copies)).encode()
        (tmp_path / scope["inventory"]).write_bytes(raw)
        scope["inventory_sha256"] = report["inventory_sha256"] = hashlib.sha256(
            raw
        ).hexdigest()
        return evidence.reconcile(write(), lambda: now)

    assert reconcile()["status"] == evidence.CLEAR
    inner = report["copies"][1]["native_primaries"][0]
    if change == "descriptors":
        scope["key_dependency_version"] = 1
        scope["retained_roots"] = {
            str(tmp_path / f"{name}.afe"): {
                "kind": "native_primary_afe",
                "refs": [name],
            }
            for name in ("original", "rewrapped")
        }
        assert reconcile()["status"] == evidence.UNVERIFIED
        for row in report["copies"]:
            row["envelope_cipher"] = "aes256-gcm"
            row["key_dependency"] = {
                "version": 1,
                "revision": 1,
                "role": "backup_stream",
                "member": row["object_id"],
                "scope": "antfly/backup-stream-key/v1",
                "recovery": "restore_and_read",
                "key_reference": row["wrapping_key_id"],
                "key_version": None,
                "cipher": "aes256-gcm",
            }
            primary = row["native_primaries"][0]
            primary["key_dependency"] = dict(
                row["key_dependency"],
                role="directory",
                member="node",
                scope="antfly/directory-primary-key/v1",
                recovery="cold_reopen_and_read",
                key_reference=primary["wrapping_key_id"],
            )
        assert reconcile()["status"] == evidence.CLEAR
        inner["key_dependency"]["member"] = "other"
        assert reconcile()["status"] == evidence.UNVERIFIED
        del scope["key_dependency_version"]
        del inner["key_dependency"]
        assert reconcile()["status"] == evidence.UNVERIFIED
        return
    if change == "owner":
        copies[1]["native_primary_owners"][0]["owner"] = "different"
    elif change == "key":
        inner["wrapping_key_id"] = "previous"
    elif change == "digest":
        inner["envelope_sha256"] = "xx" * 32
    elif change == "missing":
        del inner["envelope_sha256"]
    elif change == "envelope-cipher":
        inner["envelope_cipher"] = "unsupported"
    else:
        inner.update(envelope_sha256="cd" * 32, wrapping_key_id="new")
        assert reconcile()["status"] == evidence.CLEAR
        return
    result = reconcile()
    assert result["status"] == evidence.UNVERIFIED
    if change in ("key", "owner"):
        assert set(result["fleet"]["unverified_scopes"]) == {"local", "archive"}
    if change == "key":
        previous = next(k for k in result["fleet"]["keys"] if k["key"] == "previous")
        assert previous["dependencies"] == [
            dict(scope_id="archive", ref="rewrapped", format="native_primary_afe")
        ]


@pytest.mark.parametrize(
    "change",
    [
        "missing",
        "malformed",
        "store",
        "key",
        "owner",
        "mirror",
        "manifest",
        "runs",
        "run-order",
        "envelope-cipher",
    ],
)
@pytest.mark.parametrize(
    "index", [None, "text_catalog", "graph_forward", "graph_reverse"]
)
def test_checkpoint_reconciles_directory_envelope(inventories, tmp_path, change, index):
    plan, reports, write, now = inventories
    scope = next(s for s in plan["scopes"] if s["id"] == "local")
    inventory = tmp_path / scope["inventory"]
    document = json.loads(inventory.read_bytes())
    copies = reports["local"]["copies"]
    live = copies[0]
    live.update(
        envelope_cipher="aes256-gcm",
        index_format="graph",
        required_wal_cipher="aes256-gcm",
    )
    for ref in ("cut", "mirror"):
        item = dict(
            ref=ref,
            format="directory_index_checkpoint"
            if index
            else "directory_primary_checkpoint",
            owner="node",
            path=ref,
            sha256="ab" * 31 + "01",
        )
        document["copies"].append(item)
        row = dict(
            ref=ref,
            format=item["format"],
            expected_sha256=item["sha256"],
            object_id=live["object_id"],
            envelope_sha256=live["expected_sha256"],
            envelope_cipher=live["envelope_cipher"],
            manifest_cipher="aes256-gcm",
            manifest_sha256="ac" * 32,
            run_ids=[3],
            run_cipher_counts={"aes256-gcm": 1},
            wrapping_key_id=live["wrapping_key_id"],
            status="verified_other_key",
        )
        if index:
            item.update(
                envelope="directory.key",
                lsm_scope=index,
                index_name="profiles",
                envelope_sha256=row["envelope_sha256"],
            )
            row["manifest_sha256"] = item["manifest_sha256"] = "ac" * 32
            row.update(lsm_scope=item["lsm_scope"], index_name=item["index_name"])
        copies.append(row)

    def reconcile(*, manifest=False):
        inventory.write_text(json.dumps(document))
        scope["inventory_sha256"] = reports["local"]["inventory_sha256"] = (
            hashlib.sha256(inventory.read_bytes()).hexdigest()
        )
        return evidence.reconcile(write(), lambda: now, dependency_manifest=manifest)

    assert reconcile()["status"] == evidence.CLEAR
    if change == "mirror":
        live["index_format"] = "primary"
        assert reconcile()["status"] == (
            evidence.UNVERIFIED if index else evidence.CLEAR
        )
        live["index_format"] = "graph"
    if change == "manifest":
        del row["manifest_sha256"]
        assert reconcile()["status"] == evidence.UNVERIFIED
        row["manifest_sha256"] = "ac" * 32
        del row["run_ids"]
        assert reconcile()["status"] == evidence.UNVERIFIED
        row["run_ids"] = [3]
    if index and change == "manifest":
        row["manifest_sha256"] = "bc" * 32
        assert reconcile()["status"] == evidence.UNVERIFIED
        item["manifest_sha256"] = row["manifest_sha256"]
        # Even matching inventory and receipt cannot supply two manifest
        # digests for mirrors of the same authenticated checkpoint.
        assert reconcile()["status"] == evidence.UNVERIFIED
        item["manifest_sha256"] = row["manifest_sha256"] = "ac" * 32
    if index == "graph_forward" and change == "mirror":
        # A mirrored checkpoint cannot change direction, even if both the
        # inventory and the corresponding report claim the new scope.
        row["lsm_scope"] = "graph_reverse"
        assert reconcile()["status"] == evidence.UNVERIFIED
        item["lsm_scope"] = "graph_reverse"
        assert reconcile()["status"] == evidence.UNVERIFIED
        item["lsm_scope"] = row["lsm_scope"] = index
    if change == "missing":
        del row["envelope_sha256"]
    elif change == "malformed":
        row["envelope_sha256"] = "invalid"
    elif change == "store":
        row["object_id"] = "fe" * 16
    elif change == "key":
        row["wrapping_key_id"] = "previous"
    elif change == "owner":
        item["owner"] = "another-owner"
    elif change == "envelope-cipher":
        live["envelope_cipher"] = "unsupported"
    elif change == "manifest":
        row["manifest_cipher"] = "unsupported"
    elif change == "runs":
        row["run_cipher_counts"]["aes256-gcm"] += 1
    elif change == "run-order":
        for replica in copies[-2:]:
            replica["run_cipher_counts"]["aes256-gcm"] = 2
            replica["run_ids"] = [7, 3]
        assert reconcile()["status"] == evidence.CLEAR
        row["run_ids"].reverse()
    elif change == "mirror":
        row["envelope_sha256"] = "fa" * 32
        if index:
            item.update(
                envelope="replacement.key", envelope_sha256=row["envelope_sha256"]
            )
    result = reconcile()
    assert result["status"] == evidence.UNVERIFIED
    assert result["fleet"]["unverified_scopes"] == ["local"]
    if change == "key":
        previous = next(k for k in result["fleet"]["keys"] if k["key"] == "previous")
        assert previous["dependencies"] == [
            dict(scope_id="local", ref="mirror", format=item["format"])
        ]
    if change == "mirror":
        # Rewrapping a checkpoint changes its aggregate digest, even if its
        # store identity, encrypted runs and manifest remain unchanged.
        item["sha256"] = row["expected_sha256"] = "fb" * 32
        row["wrapping_key_id"] = "replacement"
        row["envelope_cipher"] = "aes256-gcm"
        assert reconcile()["status"] == evidence.CLEAR
        # Both generations can survive rewrap only at distinct locations.
        # An index may retain the runs separately but share its envelope.
        location = "envelope" if index else "path"
        replacement = item[location]
        item[location] = "directory.key" if index else "cut"
        assert reconcile()["status"] == evidence.UNVERIFIED
        item[location] = replacement
        for replica in copies[-2:]:
            replica.update(run_ids=[7, 3], run_cipher_counts={"aes256-gcm": 2})

        def verified_cuts():
            result = reconcile(manifest=True)
            assert result["status"] == evidence.CLEAR
            # manifest_scopes also checks that every component is counted
            # exactly once in the key index, even after a rewrap.
            resources = manifest_scopes(result)["local"]["resources"]
            assert len(resources) == len(copies)
            by_ref = {r["resource"]["ref"]: r for r in resources}
            assert "checkpoint" not in by_ref[live["ref"]]
            for replica in copies[-2:]:
                resource = by_ref[replica["ref"]]
                assert resource["sha256"] == replica["expected_sha256"]
                (component,) = resource["components"]
                assert component["key_reference"] == replica["wrapping_key_id"]
                expected = dict(
                    store_id=replica["object_id"],
                    envelope_sha256=replica["envelope_sha256"],
                    manifest_sha256=replica["manifest_sha256"],
                    run_ids=replica["run_ids"],
                )
                if index:
                    expected.update(lsm_scope=index, index_name="profiles")
                assert resource["checkpoint"] == expected

        verified_cuts()
        row["run_ids"].reverse()
        denied = reconcile(manifest=True)
        assert denied["status"] == evidence.UNVERIFIED
        assert "dependency_manifest" not in denied
        # A different authenticated cut can contain a different run order.
        item["sha256"] = row["expected_sha256"] = "fc" * 32
        item["manifest_sha256"] = row["manifest_sha256"] = "bd" * 32
        verified_cuts()


@pytest.mark.parametrize("index", [True, False])
@pytest.mark.parametrize(
    "change", [None, "store", "scope", "name", "order", "count", "new-manifest"]
)
def test_fleet_reconciles_checkpoint_manifest_after_rewrap(change, index):
    original = dict(
        ref="cut",
        format="directory_primary_checkpoint",
        status="verified_other_key",
        object_id="ab" * 16,
        expected_sha256="11" * 32,
        envelope_sha256="22" * 32,
        wrapping_key_id="current",
        manifest_sha256="33" * 32,
        manifest_cipher="aes256-gcm",
        envelope_cipher="aes256-gcm",
        run_cipher_counts={"aes256-gcm": 2},
        run_ids=[7, 3],
    )
    identity = dict(
        format="directory_index_checkpoint",
        lsm_scope="graph_forward",
        index_name="profiles",
    )
    if index:
        original.update(identity)
    mirror = dict(
        original,
        expected_sha256="44" * 32,
        envelope_sha256="55" * 32,
        wrapping_key_id="replacement",
    )
    if change == "store":
        mirror["object_id"] = "cd" * 16
    elif change in ("scope", "name"):
        mirror.update(identity)
        if change == "scope":
            mirror["lsm_scope"] = "graph_reverse"
        else:
            mirror["index_name"] = "other"
    elif change == "order":
        mirror["run_ids"] = [3, 7]
    elif change == "count":
        mirror.update(run_ids=[7], run_cipher_counts={"aes256-gcm": 1})
    elif change == "new-manifest":
        mirror.update(manifest_sha256="66" * 32, run_ids=[17, 13])

    targets = {"previous"}
    reports = {}
    results = {}
    for name, copy in (("live", original), ("retained", mirror)):
        retained_model.local_dependencies(copy, True)
        reports[name] = (
            {"audit": evidence.LOCAL, "inventory": name},
            {"copies": [copy]},
            evidence.FleetEvidence(targets),
        )
        results[name] = {"status": evidence.CLEAR}
    fleet = evidence.fleet_status(targets, reports, results)
    expected = (
        evidence.CLEAR if change in (None, "new-manifest") else evidence.UNVERIFIED
    )
    assert fleet["keys"][0]["status"] == expected
    assert set(fleet["unverified_scopes"]) == (
        set() if expected == evidence.CLEAR else {"live", "retained"}
    )


@pytest.fixture
def two_generation_repository(inventories, tmp_path):
    plan, reports, write, now = inventories
    scope = next(s for s in plan["scopes"] if s["id"] == "local")
    inventory = tmp_path / scope["inventory"]
    document = json.loads(inventory.read_bytes())
    report = reports["local"]
    root = str(tmp_path / "repository")
    scope["scope"]["repository_roots"] = [root]
    coverage = dict(path=root, status="verified", manifest_count=2, blob_count=4)
    report["repository_coverage"] = [coverage]
    # Two manifests share a catalog, each references its own shard and a
    # separately retained orphan must still count toward physical coverage.
    catalog = dict(
        path="catalog.afe",
        role="catalog",
        content_sha256="aa" * 32,
        stream_id="aa" * 16,
        wrapping_key_id="catalog",
    )
    for ref, digest, shard in (("one", "d1", "b1"), ("two", "d2", "b2")):
        identity = dict(
            ref=ref,
            format="native_repository",
            manifest_trust=dict(
                manifest_trust(),
                signature_set_sha256=hashlib.sha256(
                    (ref + ".sigset").encode()
                ).hexdigest(),
            ),
        )
        document["copies"].append(
            dict(
                **identity,
                path="repository",
                sha256=digest * 32,
                policy="policy",
                signature_set=ref + ".sigset",
            )
        )
        report["copies"].append(
            dict(
                **identity,
                expected_sha256=digest * 32,
                manifest_sha256=digest * 32,
                manifest_policy_generation=3,
                verified_object_count=2,
                wrappers=[
                    catalog,
                    dict(
                        path="shard-1.afe",
                        role="encrypted_shard",
                        content_sha256=shard * 32,
                        stream_id=shard * 16,
                        wrapping_key_id="shard",
                    ),
                ],
                status="verified_other_key",
            )
        )
    orphan = "de" * 32
    document["copies"].append(
        dict(
            ref="orphan",
            format="afe",
            path=f"repository/blobs/sha256/{orphan}",
            sha256=orphan,
        )
    )
    report["copies"].append(
        dict(
            ref="orphan",
            format="afe",
            expected_sha256=orphan,
            object_id="de" * 16,
            wrapping_key_id="current",
            status="verified_other_key",
        )
    )

    def reconcile():
        inventory.write_text(json.dumps(document))
        scope["inventory_sha256"] = report["inventory_sha256"] = hashlib.sha256(
            inventory.read_bytes()
        ).hexdigest()
        return evidence.reconcile(write(), lambda: now)

    assert reconcile()["status"] == evidence.CLEAR
    return scope, document, report, coverage, catalog, reconcile


@pytest.mark.parametrize(
    "field", ["mldsa_key_sha256", "slhdsa_key_sha256", "signature_set_sha256"]
)
def test_native_repository_rejects_empty_trust_digest(two_generation_repository, field):
    _, document, report, _, _, reconcile = two_generation_repository
    # Keep the inventory and audit in agreement under a separate generation.
    for source in (document, report):
        pin = source["copies"][1]["manifest_trust"]
        pin["generation"] = 4
        pin[field] = hashlib.sha256(b"").hexdigest()
    report["copies"][1]["manifest_policy_generation"] = 4
    assert reconcile()["status"] == evidence.UNVERIFIED


def test_native_repository_manifest_keeps_historical_ids_optional(
    inventories, two_generation_repository
):
    _, _, write, now = inventories
    _, _, report, _, _, _ = two_generation_repository
    result = evidence.reconcile(write(), lambda: now, dependency_manifest=True)
    assert result["status"] == evidence.CLEAR
    resources = manifest_scopes(result)["local"]["resources"]
    for entry, receipt in zip(resources, report["copies"], strict=True):
        assert "backup_id" not in entry
        if receipt["format"] == "native_repository":
            assert entry["manifest_trust"] == receipt["manifest_trust"]
        else:
            assert "manifest_trust" not in entry


@pytest.mark.parametrize(
    "change",
    [
        "mirror",
        "mirror-manifest",
        "mirror-blob",
        "mirror-disputed",
        "mirror-disputed-reverse",
        "orphan",
        "extra-orphan",
        "extra-retiring",
        "extra-manifest",
        "extra-lite",
        "other-root",
        "wrong-path",
    ],
)
def test_reconcile_unmounted_repository_generations(
    inventories, tmp_path, two_generation_repository, change
):
    plan, reports, write, now = inventories
    scope, document, report, _, _, _ = two_generation_repository
    second = deepcopy(scope)
    second.update(id="external", inventory="external.inventory", report="external.json")
    second["scope"]["directory_envelope_roots"] = []
    plan["scopes"].append(second)
    other = reports["external"] = deepcopy(report)
    other["directory_envelope_coverage"] = []
    # The repository retains two generations under the same keys. Its
    # independently pinned inventories can choose different local refs.
    items = deepcopy(document["copies"][1:])
    other["copies"] = other["copies"][1:]
    for item, row in zip(items, other["copies"], strict=True):
        item["ref"] = row["ref"] = "other-" + item["ref"]
    if change == "mirror-manifest":
        item, row = items[1], other["copies"][1]
        item["sha256"] = row["manifest_sha256"] = row["expected_sha256"] = "fd" * 32
        item["manifest_trust"]["signature_set_sha256"] = "fc" * 32
        row["manifest_trust"] = item["manifest_trust"]
    if not change.startswith("mirror"):
        # A standalone archive can confirm an existing orphan, but
        # cannot retroactively add another generation to this walk.
        second["scope"]["repository_roots"] = []
        del other["repository_coverage"]
        items = items[-1:]
        other["copies"] = other["copies"][-1:]
    if change.startswith("mirror-disputed") or change in (
        "mirror-blob",
        "extra-orphan",
        "extra-retiring",
        "extra-lite",
    ):
        alternate = "fa" * 32
        items[-1].update(path=f"repository/blobs/sha256/{alternate}", sha256=alternate)
        other["copies"][-1].update(expected_sha256=alternate, object_id="fa" * 16)
    if change == "extra-lite":
        items[-1]["format"] = other["copies"][-1]["format"] = "aflite"
    if change == "extra-manifest":
        items[-1]["path"] = "repository/manifests/" + items[-1]["sha256"]
    if change == "other-root":
        items[-1]["path"] = "detached/blobs/sha256/" + items[-1]["sha256"]
    if change == "wrong-path":
        items[-1]["path"] = "repository/blobs/sha256/" + "f3" * 32
    if change == "extra-retiring":
        other["copies"][-1].update(wrapping_key_id="old", status="requires_key")
        other["status"] = evidence.DEPENDENCY
    raw = json.dumps(dict(version=1, copies=items)).encode()
    (tmp_path / second["inventory"]).write_bytes(raw)
    second["inventory_sha256"] = other["inventory_sha256"] = hashlib.sha256(
        raw
    ).hexdigest()
    disputed = {"local", "external"}
    if change.startswith("mirror-disputed"):
        # A third scope pins the first root's orphan, omitted by the second.
        # Conflicting walks must invalidate this pin in either input order.
        third = deepcopy(scope)
        third.update(id="partial", inventory="partial.inventory", report="partial.json")
        third["scope"].update(repository_roots=[], directory_envelope_roots=[])
        partial = reports["partial"] = deepcopy(report)
        partial["directory_envelope_coverage"] = []
        del partial["repository_coverage"]
        partial["copies"] = partial["copies"][-1:]
        raw = json.dumps(dict(version=1, copies=document["copies"][-1:])).encode()
        (tmp_path / third["inventory"]).write_bytes(raw)
        third["inventory_sha256"] = partial["inventory_sha256"] = hashlib.sha256(
            raw
        ).hexdigest()
        disputed.add("partial")
        plan["scopes"].append(third)
        if change.endswith("-reverse"):
            plan["scopes"].reverse()
    result = evidence.reconcile(write(), lambda: now, dependency_manifest=True)
    if change in ("mirror", "orphan", "other-root"):
        assert result["status"] == evidence.CLEAR, result
        manifest_scopes(result)
        return
    assert result["status"] == evidence.UNVERIFIED
    assert set(result["fleet"]["unverified_scopes"]) == disputed
    assert "dependency_manifest" not in result
    assert all(row["status"] == evidence.UNVERIFIED for row in result["fleet"]["keys"])
    if change == "extra-retiring":
        old = next(row for row in result["fleet"]["keys"] if row["key"] == "old")
        assert old["dependencies"] == [
            dict(scope_id="external", ref="other-orphan", format="afe")
        ]


def test_one_key_keeps_each_directory_repository_and_cloud_use(
    inventories, two_generation_repository, tmp_path
):
    local, _, report, _, _, publish = two_generation_repository
    report["copies"][0].update(wrapping_key_id="old", status="requires_key")
    for row in report["copies"][1:3]:
        row["wrappers"][0]["wrapping_key_id"] = "old"
        row["status"] = "requires_key"
    report["status"] = evidence.DEPENDENCY
    assert publish()["status"] == evidence.DEPENDENCY
    # All live voters recover under the replacement. The retained directory
    # and both historical generations still use the retiring key.
    plan, reports, _, _, write, now = add_voter_recovery(inventories, tmp_path, 3)

    # The same managed archive occupies two distinct object versions. Both
    # roles use the target key, so index both components of each copy.
    s3 = reports["s3"]
    entry = next(row for row in plan["scopes"] if row["id"] == "s3")
    path = tmp_path / entry["inventory"]
    contents = json.loads(path.read_bytes())
    contents["copies"].append(dict(contents["copies"][0], version_id="second"))
    path.write_text(json.dumps(contents))
    entry["inventory_sha256"] = s3["inventory_sha256"] = hashlib.sha256(
        path.read_bytes()
    ).hexdigest()
    original = s3["copies"][0]
    original["managed_tables"][0].update(
        file_wrapping_key_id="old", field_wrapping_key_id="old"
    )
    original["required_retiring_keys"] = ["old"]
    s3["copies"].append(dict(original, version_id="second"))
    s3["status"] = evidence.DEPENDENCY

    # This scope selects a provider KMS target only. A restore independently
    # establishes the additional application key needed by this generation.
    gcs, audit, source = live_gcs_generation(plan, reports, tmp_path, size=512)
    receipt, restored = pin_gcs_lite_recovery(tmp_path, gcs, audit, source)
    restored["archive"]["wrapping_key_id"] = "old"
    receipt.write_text(json.dumps(restored))
    pin = gcs["archive_recoveries"][0]
    pin["report_sha256"] = hashlib.sha256(receipt.read_bytes()).hexdigest()
    result = evidence.reconcile(write(), lambda: now, dependency_manifest=True)
    assert result["status"] == evidence.DEPENDENCY, result
    assert result["fleet"]["voter_recovery"]["status"] == "verified"
    assert result["fleet"]["voter_recovery"]["store_count"] == 3
    scopes = manifest_scopes(result)
    old = next(row for row in result["fleet"]["keys"] if row["key"] == "old")
    rows = next(
        key["resources"]
        for key in result["dependency_manifest"]["key_index"]
        if key["key_reference"] == "old"
    )
    assert len(rows) == len(old["dependencies"]) == 6
    assert [
        len(row["component_indices"]) for row in rows if row["scope_id"] == "s3"
    ] == [2, 2]
    assert {
        row["ref"] for row in old["dependencies"] if row["scope_id"] == local["id"]
    } == {"generation", "one", "two"}
    assert {
        row["version_id"] for row in old["dependencies"] if row["scope_id"] == "s3"
    } == {"pinned", "second"}
    assert any(
        row.get("generation") == source["generation"] and row["scope_id"] == "gcs"
        for row in old["dependencies"]
    )
    assert not scopes["gcs"]["provider_only"]

    pin["report_sha256"] = "ef" * 32
    blocked = evidence.reconcile(write(), lambda: now, dependency_manifest=True)
    assert blocked["status"] == evidence.UNVERIFIED
    assert "dependency_manifest" not in blocked
    remaining = next(row for row in blocked["fleet"]["keys"] if row["key"] == "old")
    assert remaining["dependencies"] == [
        row for row in old["dependencies"] if row["scope_id"] != "gcs"
    ]


@pytest.mark.parametrize("retained", [False, True])
def test_fleet_checks_destroyed_blob_against_retained_manifests(
    inventories, two_generation_repository, tmp_path, capsys, retained
):
    plan, reports, write, _ = inventories
    scope, _, _, _, catalog, _ = two_generation_repository
    cleanup = dict(
        deepcopy(scope),
        id="cleanup",
        inventory="cleanup.inventory.json",
        report="cleanup.json",
        scope={"directory_envelope_roots": [], "repository_roots": []},
    )
    # Both retained manifests reference this catalog blob. No standalone
    # copy of the blob exists in the repository inventory.
    digest = catalog["content_sha256"] if retained else "c5" * 32
    removed = {
        "ref": "removed",
        "format": "afe",
        "path": f"repository/blobs/sha256/{digest}",
        "sha256": digest,
        "disposition": "destroyed",
    }
    reports["cleanup"], _, _ = _audit_cleanup(cleanup, [removed], tmp_path, capsys)
    plan["scopes"].append(cleanup)
    result = evidence.reconcile(write(), lambda: datetime.now(UTC))
    if retained:
        assert result["status"] == evidence.UNVERIFIED
        assert set(result["fleet"]["unverified_scopes"]) == {"local", "cleanup"}
    else:
        assert result["status"] == evidence.CLEAR, result


@pytest.mark.parametrize(
    "change",
    [
        "manifest",
        "blob",
        "bool",
        "omission",
        "unlisted",
        "wrong-root",
        "detached",
        "shared-stream",
        "no-roots",
    ],
)
def test_replay_native_repository_coverage(two_generation_repository, change):
    scope, document, report, coverage, catalog, reconcile = two_generation_repository
    if change == "manifest":
        coverage["manifest_count"] += 1
    elif change == "blob":
        coverage["blob_count"] += 1
    elif change == "bool":
        coverage["manifest_count"] = True
    elif change == "omission":
        del coverage["blob_count"]
    elif change == "unlisted":
        coverage["unlisted_blob_count"] = 1
    elif change == "no-roots":
        scope["scope"]["repository_roots"] = []
        del report["repository_coverage"]
    elif change == "shared-stream":
        report["copies"][-2]["wrappers"][0] = dict(catalog, stream_id="fe" * 16)
    elif change == "wrong-root":
        document["copies"][1]["path"] = "elsewhere"
    else:
        document["copies"][-1]["path"] = "detached.afe"
    result = reconcile()
    assert result["status"] == evidence.UNVERIFIED
    assert result["fleet"]["unverified_scopes"] == ["local"]
    assert all(k["status"] == evidence.UNVERIFIED for k in result["fleet"]["keys"])


@pytest.mark.parametrize("value", [None, "", "ab" * 15, "EF" * 16, 42])
def test_s3_stream_identity_required_for_retirement(inventories, value):
    _, reports, write, now = inventories
    archive = reports["s3"]["copies"][0]
    if value is None:
        del archive["object_id"]
    else:
        archive["object_id"] = value
    result = evidence.reconcile(write(), lambda: now)
    assert result["status"] == evidence.UNVERIFIED
    assert result["fleet"]["unverified_scopes"] == ["s3"]


def _fixture_roots(tmp_path, **archives):
    return {
        str(tmp_path / "directory.key"): {
            "kind": "directory_key",
            "refs": ["generation"],
        },
        **{
            str(tmp_path / (ref + ".afe")): {"kind": kind, "refs": [ref]}
            for ref, kind in archives.items()
        },
    }


@pytest.fixture
def backup_plan(voter_plan, tmp_path):
    plan, reports, voters, _, write, now = voter_plan
    local = reports["local"]
    scope = next(s for s in plan["scopes"] if s["id"] == "local")
    inventory = tmp_path / scope["inventory"]
    document = json.loads(inventory.read_bytes())
    digest = "ce" * 32
    # A byte-identical retained copy still has its own recovery path.
    for ref in ("daily", "offline"):
        document["copies"].append(
            {"ref": ref, "format": "afe", "path": f"{ref}.afe", "sha256": digest}
        )
        local["copies"].append(
            {
                "ref": ref,
                "format": "afe",
                "expected_sha256": digest,
                "object_id": "ef" * 16,
                "wrapping_key_id": "new",
                "status": "verified_other_key",
            }
        )
    inventory.write_text(json.dumps(document))
    scope["inventory_sha256"] = local["inventory_sha256"] = hashlib.sha256(
        inventory.read_bytes()
    ).hexdigest()
    for voter in voters:
        voter["inventory_sha256"] = local["inventory_sha256"]
    s3_entry = next(e for e in plan["scopes"] if e["audit"] == evidence.S3)
    pin, receipt, receipt_path = pinned_managed_s3_receipt(reports["s3"], tmp_path)
    receipt_path.write_text(json.dumps(receipt))
    pin["report_sha256"] = hashlib.sha256(receipt_path.read_bytes()).hexdigest()
    s3_entry["archive_recoveries"] = [pin]
    archive = receipt["archive"]
    gcs_entry, audit, source = live_gcs_generation(
        plan, reports, tmp_path, size=archive["size_bytes"]
    )
    pin_gcs_recovery(
        tmp_path, gcs_entry, audit, source, archive, managed=receipt["managed_restore"]
    )
    copies = [
        {
            "scope_id": "local",
            "inventory_sha256": local["inventory_sha256"],
            "source": {"ref": ref},
            "sha256": digest,
            "lite_probe_sha256": "ad" * 32 if ref == "daily" else "bd" * 32,
            "lite_scan": dict(
                file_id=f"{index:032x}",
                sha256=f"{index:064x}",
                documents=1,
                cipher="aes256-gcm",
                envelope_cipher="aes256-gcm",
                wrapping_key_id=f"disposable-{index}",
            ),
            "recovered_at": local["completed_at"],
            "restored": True,
            "cold_reopen": True,
            "data_verified": True,
        }
        for index, ref in enumerate(("daily", "offline"), 1)
    ]
    report = {"version": 2, "recovery_identity": "operator", "copies": copies}
    path = tmp_path / "backup-recovery.json"
    plan.update(
        version=5,
        backup_recovery={
            "path": path.name,
            "recovery_identity": "operator",
            "lite_probes": {"local": {"daily": "ad" * 32, "offline": "bd" * 32}},
        },
    )

    def publish():
        path.write_text(json.dumps(report))
        plan["backup_recovery"]["sha256"] = hashlib.sha256(
            path.read_bytes()
        ).hexdigest()
        return write()

    return plan, reports, voters, report, path, publish, now


@pytest.mark.parametrize(
    "fault",
    [
        None,
        "extra",
        "misnamed",
        "fewer",
        "alias",
        "shared",
        "bytes",
        "disposition",
        "late",
        "over_budget",
        "split_budget",
        "undeclared_in_empty",
        "missing_empty",
    ],
)
def test_approved_retained_archive_roots_cover_versions(
    backup_plan, tmp_path, monkeypatch, fault
):
    from recovery import retained_roots

    plan, reports, voters, backups, _, publish, now = backup_plan
    entry = next(s for s in plan["scopes"] if s["id"] == "local")
    root = tmp_path / "cold"
    (root / "historical").mkdir(parents=True)
    daily = root / "daily.afe"
    offline = root / "historical/offline.afe"
    if fault == "split_budget":
        offline = tmp_path / "deep/offline.afe"
        offline.parent.mkdir()
    payload = b"retained bytes"
    for path in (daily, offline):
        path.write_bytes(payload)
    entry["retained_roots"] = {
        str(tmp_path / "directory.key"): {
            "kind": "directory_key",
            "refs": ["generation"],
        },
        str(root): {"kind": "archives", "refs": ["daily", "offline"]},
    }
    empty = tmp_path / "no-longer-in-use"
    empty.mkdir()
    entry["retained_roots"][str(empty)] = {"kind": "archives", "refs": []}
    if fault == "undeclared_in_empty":
        (empty / "interrupted.part").write_bytes(payload)
    elif fault == "missing_empty":
        empty.rmdir()
    if fault == "split_budget":
        entry["retained_roots"][str(root)]["refs"] = ["daily"]
        entry["retained_roots"][str(offline.parent)] = {
            "kind": "archives",
            "refs": ["offline"],
        }
    raw = tmp_path / entry["inventory"]
    inventory = json.loads(raw.read_bytes())
    by_ref = {row["ref"]: row for row in reports["local"]["copies"]}
    for item in inventory["copies"]:
        if item["ref"] in ("daily", "offline"):
            item["path"] = str(daily if item["ref"] == "daily" else offline)
            item["sha256"] = by_ref[item["ref"]]["expected_sha256"] = hashlib.sha256(
                payload
            ).hexdigest()
    raw.write_text(json.dumps(inventory))
    pin = hashlib.sha256(raw.read_bytes()).hexdigest()
    reports["local"]["inventory_sha256"] = entry["inventory_sha256"] = pin
    for voter in voters:
        voter["inventory_sha256"] = pin
    for row in backups["copies"]:
        row["inventory_sha256"] = pin
        row["sha256"] = hashlib.sha256(payload).hexdigest()
    if fault == "extra":
        (root / "interrupted.part").write_bytes(payload)
    elif fault == "misnamed":
        offline.rename(root / "other.afe")
    elif fault == "fewer":
        entry["retained_roots"][str(root)]["refs"].pop()
    elif fault == "alias":
        (root / "alias").symlink_to(root / "historical")
    elif fault == "shared":
        (tmp_path / "detached").hardlink_to(offline)
    elif fault == "bytes":
        offline.write_bytes(bytes(len(payload)))
    elif fault == "disposition":
        offline.unlink()
    elif fault == "late":
        observe = retained_roots.root_generation

        def add_after_scan(*args, **kwargs):
            snapshot = observe(*args, **kwargs)
            (root / "later.afe").write_bytes(payload)
            return snapshot

        monkeypatch.setattr(retained_roots, "root_generation", add_after_scan)
    result = evidence.reconcile(
        publish(),
        lambda: now,
        dependency_manifest=True,
        max_archive_bytes=len(payload) * 2
        - int(fault in ("over_budget", "split_budget")),
    )
    if fault:
        assert result["status"] == evidence.UNVERIFIED, result
        assert "dependency_manifest" not in result
    else:
        assert result["status"] == evidence.CLEAR, result
        assert result["fleet"]["backup_recovery"]["copy_count"] == 2


@pytest.mark.parametrize(
    "fault",
    [
        None,
        "flags_only",
        "conflicting_counts",
        "missing_count",
        "wrong_count",
        "missing_pin",
        "extra_pin",
        "other_group",
        "old_envelope",
        "replaced_after_restart",
        "missing_after_restart",
        "other_source_envelope",
        "live_envelope",
        "retained_envelope",
        "source_family",
        "source_alias",
        "source_unversioned",
        "different_version",
        "reused_drill",
        "source_key",
        "archive_key",
        "retiring_key",
        "downgrade",
    ],
)
def test_native_primary_receipts_bind_each_audited_mirror(backup_plan, tmp_path, fault):
    plan, reports, voters, summary, _, publish, now = backup_plan
    scope = next(s for s in plan["scopes"] if s["id"] == "local")
    inventory = tmp_path / scope["inventory"]
    document = json.loads(inventory.read_bytes())
    local = reports["local"]
    refs = ("daily", "offline")
    family = "projects/my-project/locations/us/keyRings/r/cryptoKeys/primary"
    source_key = {
        "source_family": family + "/cryptoKeyVersions/7",
        "source_alias": family + "/cryptoKeyVersions/7",
        "source_unversioned": family,
        "different_version": family + "/cryptoKeyVersions/7",
    }.get(fault, "primary")
    cross_copy = fault == "other_source_envelope"
    for item in document["copies"]:
        if item["ref"] in refs:
            if cross_copy and item["ref"] == "offline":
                item["sha256"] = "bb" * 32
            item.update(
                format="native_primary_afe",
                native_primary_owners=[dict(group_id=7, owner="node")],
            )
    inventory.write_text(json.dumps(document))
    scope["inventory_sha256"] = local["inventory_sha256"] = hashlib.sha256(
        inventory.read_bytes()
    ).hexdigest()
    for voter in voters:
        voter["inventory_sha256"] = local["inventory_sha256"]
    for copy in local["copies"]:
        if copy["ref"] in refs:
            copy.update(
                format="native_primary_afe",
                row_count=34 if fault == "wrong_count" else 33,
                native_primaries=[
                    dict(
                        group_id=7,
                        wrapping_key_id=source_key,
                        envelope_sha256="cd34" * 16,
                    )
                ],
            )
            if cross_copy and copy["ref"] == "offline":
                copy.update(expected_sha256="bb" * 32, object_id="bc" * 16)
                copy["native_primaries"][0]["envelope_sha256"] = "dd" * 32
            if fault == "conflicting_counts" and copy["ref"] == "offline":
                copy["row_count"] += 1
            if fault == "missing_count":
                del copy["row_count"]
    from recovery.native_primary import rows_digest

    summary["version"] = 1 if fault == "downgrade" else 2
    pins = {}
    del plan["backup_recovery"]["lite_probes"]
    plan["backup_recovery"]["native_primary_probes"] = {"local": pins}
    for index, row in enumerate(summary["copies"]):
        del row["lite_probe_sha256"], row["lite_scan"]
        row["inventory_sha256"] = local["inventory_sha256"]
        ref = row["source"]["ref"]
        if cross_copy and ref == "offline":
            row["sha256"] = "bb" * 32
        dest = {
            "source_family": family,
            "source_alias": family.replace("my-project", "12345")
            + "/cryptoKeyVersions/7",
            "source_unversioned": family + "/cryptoKeyVersions/7",
            "different_version": family + "/cryptoKeyVersions/8",
            "source_key": "primary",
            "archive_key": "new",
            "retiring_key": plan["fleet_retiring_keys"][0],
        }.get(fault, "drill")
        groups = [
            dict(
                group_id=1,
                row_count=33,
                rows_sha256="ab" * 32,
                successor_sha256="eb" * 32,
                voters=[
                    dict(
                        voter="a",
                        before_process="prior",
                        after_process="next",
                        successor_process="final",
                        successor_envelope_sha256=("dd" if not index else "ee") * 32,
                        written_count=34,
                        successor_count=34,
                        written_sha256="eb" * 32,
                        successor_sha256="eb" * 32,
                        envelope_sha256=("dd" if not index else "ee") * 32,
                        reopened_envelope_sha256=("dd" if not index else "ee") * 32,
                        wrapping_key_id=dest,
                        before_sha256="ab" * 32,
                        after_sha256="ab" * 32,
                        before_count=33,
                        after_count=33,
                    )
                ],
            )
        ]
        pins[ref] = dict(
            destination_key=dest,
            rows_sha256=rows_digest(groups),
            successor_rows_sha256=rows_digest(
                [dict(row_count=34, rows_sha256="eb" * 32)]
            ),
            row_count=33,
            voter_rosters=[["a"]],
        )
        row["native_primary_restore"] = dict(
            **{
                k: v
                for k, v in pins[ref].items()
                if k not in ("voter_rosters", "successor_rows_sha256")
            },
            job_id="9",
            source_groups=[7],
            destination_groups=groups,
        )
    first, second = summary["copies"][:2]
    proof = second["native_primary_restore"]
    if fault == "flags_only":
        del second["native_primary_restore"]
    elif fault == "missing_pin":
        del pins["daily"]
    elif fault == "extra_pin":
        pins["unused"] = pins["daily"]
    elif fault == "other_group":
        proof["source_groups"] = [8]
    elif fault == "replaced_after_restart":
        proof["destination_groups"][0]["voters"][0]["reopened_envelope_sha256"] = (
            "fa" * 32
        )
    elif fault == "missing_after_restart":
        del proof["destination_groups"][0]["voters"][0]["reopened_envelope_sha256"]
    elif fault == "old_envelope":
        proof["destination_groups"][0]["voters"][0].update(
            envelope_sha256="cd34" * 16,
            reopened_envelope_sha256="cd34" * 16,
            successor_envelope_sha256="cd34" * 16,
        )
    elif fault in ("live_envelope", "retained_envelope"):
        ref = "live-1" if fault == "live_envelope" else "generation"
        digest = next(
            copy["expected_sha256"] for copy in local["copies"] if copy["ref"] == ref
        )
        proof["destination_groups"][0]["voters"][0].update(
            envelope_sha256=digest,
            reopened_envelope_sha256=digest,
            successor_envelope_sha256=digest,
        )
    elif fault == "reused_drill":
        second["native_primary_restore"] = first["native_primary_restore"]
    elif fault == "retiring_key":
        with pytest.raises(ValueError, match="non-retiring destination"):
            evidence.reconcile(publish(), lambda: now)
        return
    result = evidence.reconcile(publish(), lambda: now, dependency_manifest=True)
    if fault == "conflicting_counts":
        audit = next(s for s in result["scopes"] if s["id"] == "local")
        assert audit["status"] == evidence.UNVERIFIED
        assert audit["reason"] == "conflicting fleet envelope bindings"
        assert "dependency_manifest" not in result
        return
    for scope_row in result["scopes"]:
        assert scope_row["status"] != evidence.UNVERIFIED, scope_row.get("reason")
    recovery = result["fleet"]["backup_recovery"]
    if fault in ("live_envelope", "retained_envelope"):
        assert recovery.get("reason") == "reused native primary restore envelope"
    if fault and fault != "different_version":
        assert recovery["status"] == evidence.UNVERIFIED
        assert "dependency_manifest" not in result
        assert all(
            row["status"] == evidence.UNVERIFIED for row in result["fleet"]["keys"]
        )
        return
    assert recovery["status"] == "verified", result
    resources = next(
        s for s in result["dependency_manifest"]["scopes"] if s["id"] == "local"
    )["resources"]
    summaries = [
        r["backup_recovery"]["native_primary_restore"]
        for r in resources
        if r["resource"]["ref"] in refs
    ]
    assert (
        summaries
        == [
            dict(
                job_id="9",
                source_groups=[7],
                destination_groups=[1],
                row_count=33,
                verified_voter_count=1,
                verified_write_count=1,
            )
        ]
        * 2
    )


@pytest.mark.parametrize("pin", [1, 3, "2", True, 2.0, None])
def test_lite_recovery_report_version_must_pin_integer_two(backup_plan, pin):
    plan, _, _, _, _, publish, now = backup_plan
    plan["backup_recovery"]["report_version"] = pin
    with pytest.raises(ValueError, match="backup recovery report version"):
        evidence.reconcile(publish(), lambda: now)


@pytest.mark.parametrize("digest", [None, False, "0" * 64, "af" * 31, "AB" * 32, []])
def test_invalid_lite_canary_pin(backup_plan, digest):
    plan, _, _, _, _, publish, now = backup_plan
    plan["backup_recovery"]["lite_probes"]["local"]["daily"] = digest
    with pytest.raises(ValueError, match="invalid Lite recovery probe"):
        evidence.reconcile(publish(), lambda: now)


def _describe_retained_lite(source, scan):
    from test_key_dependency import envelope

    source.update(
        archive_cipher="aes256-gcm",
        envelope_cipher="aes256-gcm",
        key_dependency=envelope(
            member=source["object_id"], key_reference=source["wrapping_key_id"]
        ),
    )
    scan["key_dependency"] = envelope(
        member=scan["file_id"],
        key_reference=scan["wrapping_key_id"],
        scope="antfly/lite-file-key/aes256-gcm/v1",
        role="file",
        recovery="cold_reopen_and_read",
    )


def test_local_lite_requires_descriptor_pair_without_version_pin(backup_plan, tmp_path):
    plan, reports, _, report, _, publish, now = backup_plan
    scope = next(s for s in plan["scopes"] if s["id"] == "local")
    sources = {row["ref"]: row for row in reports["local"]["copies"]}
    for drill in report["copies"]:
        source = sources[drill["source"]["ref"]]
        _describe_retained_lite(source, drill["lite_scan"])

    def replay():
        return evidence.reconcile(publish(), lambda: now, dependency_manifest=True)

    # Omitting the optional version pin cannot bypass independent approval
    # for a fleet report that supplies native dependency descriptors.
    assert replay()["status"] == evidence.UNVERIFIED
    legacy = dict(scope)
    del legacy["inventory"]
    with pytest.raises(ValueError, match="requires a pinned inventory"):
        evidence.match_report(
            legacy,
            reports["local"],
            evidence.timestamp(plan["not_before"]),
            now,
            now,
            None,
        )
    scope["retained_roots"] = _fixture_roots(tmp_path, daily="afe", offline="afe")
    assert replay()["status"] == evidence.CLEAR
    # Removing a descriptor from just one copy cannot fall back to a key
    # name, even when the other mirror and both pinned canaries are valid.
    mirror = report["copies"][1]
    for member in (sources[mirror["source"]["ref"]], mirror["lite_scan"]):
        descriptor = member.pop("key_dependency")
        result = replay()
        assert result["status"] == evidence.UNVERIFIED
        assert result["fleet"]["backup_recovery"]["status"] == evidence.UNVERIFIED
        assert "dependency_manifest" not in result
        member["key_dependency"] = descriptor
    assert replay()["status"] == evidence.CLEAR


@pytest.mark.parametrize(
    "fault",
    [
        None,
        "unapproved",
        "missing_pin",
        "extra_pin",
        "missing_commitment",
        "swapped",
        "count",
        "missing",
        "unknown_field",
        "zero_digest",
        "reused_file",
        "bool_count",
        "overflow_count",
        "downgrade",
    ],
)
def test_local_lite_scan_matches_mirrors_before_manifest(backup_plan, fault):
    plan, _, _, report, _, publish, now = backup_plan
    plan["backup_recovery"]["report_version"] = 2
    report["version"] = 2
    first, second = report["copies"]
    scan = second["lite_scan"]
    recovery = plan["backup_recovery"]
    pins = recovery["lite_probes"]["local"]
    if fault == "unapproved":
        del recovery["lite_probes"]
    elif fault == "missing_pin":
        del pins["daily"]
    elif fault == "extra_pin":
        pins["expired"] = pins["daily"]
    elif fault == "missing_commitment":
        del second["lite_probe_sha256"]
    elif fault == "swapped":
        first["lite_probe_sha256"], second["lite_probe_sha256"] = (
            second["lite_probe_sha256"],
            first["lite_probe_sha256"],
        )
    elif fault == "count":
        scan["documents"] = 2
    elif fault == "missing":
        del second["lite_scan"]
    elif fault == "unknown_field":
        scan["extra"] = True
    elif fault == "zero_digest":
        scan["sha256"] = "0" * 64
    elif fault == "reused_file":
        scan["sha256"] = first["lite_scan"]["sha256"]
    elif fault == "bool_count":
        scan["documents"] = True
    elif fault == "overflow_count":
        # Consistency across restores cannot legitimize an impossible count.
        first["lite_scan"]["documents"] = scan["documents"] = 2**64
    elif fault == "downgrade":
        report["version"] = 1
        del first["lite_scan"], second["lite_scan"]
    result = evidence.reconcile(publish(), lambda: now, dependency_manifest=True)
    if fault:
        assert result["status"] == evidence.UNVERIFIED
        assert result["fleet"]["backup_recovery"]["status"] == evidence.UNVERIFIED
        assert "dependency_manifest" not in result
    else:
        assert result["status"] == evidence.CLEAR, result
        assert "disposable-" not in json.dumps(result["dependency_manifest"])
        resources = manifest_scopes(result)["local"]["resources"]
        assert [
            row["backup_recovery"]["lite_restore"]
            for row in resources
            if row["resource"]["format"] == "afe"
        ] == [{"documents": 1}] * 2


@pytest.mark.parametrize(
    "bad",
    [
        None,
        {},
        {"local": {}},
        {"local": {"daily": {}}},
        *[
            {
                "local": {
                    "daily": dict(
                        {"managed_checks_sha256": "db" * 32, "probe_count": 2}, **change
                    )
                }
            }
            for change in (
                {"probe_count": False},
                {"probe_count": True},
                {"probe_count": 0},
                {"probe_count": 2**64},
                {"managed_checks_sha256": "0" * 64},
                {"managed_checks_sha256": "invalid"},
                {"extra": True},
            )
        ],
    ],
)
def test_invalid_local_managed_pins(backup_plan, bad):
    plan, _, _, _, _, publish, now = backup_plan
    plan["backup_recovery"]["managed_probes"] = bad
    with pytest.raises(ValueError, match="invalid managed recovery"):
        evidence.reconcile(publish(), lambda: now)


@pytest.mark.parametrize(
    "fault",
    [
        None,
        "unpinned",
        "missing_pin",
        "spare_pin",
        "wrong_scope",
        "changed_checks",
        "changed_count",
        "legacy_summary",
        "missing",
        "checks",
        "probes",
        "overflow",
        "bool",
        "few",
        "ordinary",
        "table",
        "generation",
        "both_generations",
        "policy",
        "wrapper",
        "cipher",
        "descriptor",
        "extra",
    ],
)
def test_local_managed_recovery_binds_each_cold_read(backup_plan, tmp_path, fault):
    plan, reports, voters, report, _, publish, now = backup_plan
    scope = next(s for s in plan["scopes"] if s["id"] == "local")
    scope["retained_roots"] = _fixture_roots(
        tmp_path, daily="managed_afe", offline="managed_afe"
    )
    inventory = tmp_path / scope["inventory"]
    document = json.loads(inventory.read_bytes())
    plan["backup_recovery"]["report_version"] = report["version"] = 2
    pins = {
        ref: dict(managed_checks_sha256="db" * 32, probe_count=2)
        for ref in ("daily", "offline")
    }
    recovery = plan["backup_recovery"]
    del recovery["lite_probes"]
    recovery["managed_probes"] = {"local": pins}
    remote = reports["s3"]["copies"][0]
    # The same managed primaries also appear in the pinned S3 receipt.
    tables = deepcopy(remote["managed_tables"])
    for row in document["copies"] + reports["local"]["copies"]:
        if row["ref"] in ("daily", "offline"):
            row.update(
                format="managed_afe",
                tables=remote["tables"] if "path" in row else tables,
                ordinary_tables=["ordinary"],
            )
            if "path" not in row:
                row.update(
                    archive_cipher="aes256-gcm",
                    envelope_cipher="aes256-gcm",
                    key_dependency=dict(
                        version=1,
                        revision=1,
                        role="backup_stream",
                        scope="antfly/backup-stream-key/v1",
                        member=row["object_id"],
                        key_reference=row["wrapping_key_id"],
                        key_version=None,
                        cipher="aes256-gcm",
                        recovery="restore_and_read",
                    ),
                )
    inventory.write_text(json.dumps(document))
    digest = hashlib.sha256(inventory.read_bytes()).hexdigest()
    scope["inventory_sha256"] = reports["local"]["inventory_sha256"] = digest
    for voter in voters:
        voter["inventory_sha256"] = digest
    first, second = report["copies"]
    for row in (first, second):
        del row["lite_probe_sha256"], row["lite_scan"]
        row.update(
            inventory_sha256=digest,
            managed_restore=dict(
                checks_sha256="db" * 32,
                directory_key_required=True,
                wrong_directory_owner_rejected=True,
                verified_probe_count=2,
                tables=deepcopy(tables),
                ordinary_tables=["ordinary"],
            ),
        )
    proof = second["managed_restore"]
    proof["tables"].reverse()
    table = proof["tables"][0]
    if fault == "unpinned":
        del recovery["managed_probes"]
    elif fault == "missing_pin":
        del pins["offline"]
    elif fault == "spare_pin":
        pins["other"] = pins["daily"]
    elif fault == "wrong_scope":
        recovery["managed_probes"] = {"other": pins}
    elif fault in ("changed_checks", "changed_count"):
        for row in (first, second):
            if fault == "changed_checks":
                row["managed_restore"]["checks_sha256"] = "ee" * 32
            else:
                row["managed_restore"]["verified_probe_count"] = 3
    elif fault == "legacy_summary":
        del recovery["managed_probes"], recovery["report_version"]
        report["version"] = 1
        for row in (first, second):
            del row["managed_restore"]
    elif fault == "missing":
        del second["managed_restore"]
    elif fault == "checks":
        proof["checks_sha256"] = "0" * 64
    elif fault == "probes":
        proof["verified_probe_count"] = 3
    elif fault == "overflow":
        first["managed_restore"]["verified_probe_count"] = proof[
            "verified_probe_count"
        ] = 2**64
    elif fault == "bool":
        proof["verified_probe_count"] = True
    elif fault == "few":
        proof["verified_probe_count"] = 1
    elif fault == "ordinary":
        proof["ordinary_tables"] = []
    elif fault == "table":
        proof["tables"].pop()
    elif fault in ("generation", "both_generations"):
        describe_managed_table(table, 3)
        if fault == "both_generations":
            # Matching receipts for both locations still need to match the
            # independent retained-key audit.
            first["managed_restore"] = deepcopy(proof)
    elif fault == "policy":
        table["policy_id"] = "ef" * 16
    elif fault == "wrapper":
        table["field_wrapping_key_id"] = table["key_dependencies"]["field"][
            "key_reference"
        ] = "other"
    elif fault == "cipher":
        table["file_cipher"] = "unsupported"
    elif fault == "descriptor":
        del table["key_dependencies"]
    elif fault == "extra":
        proof["probes"] = []
    result = evidence.reconcile(publish(), lambda: now, dependency_manifest=True)
    if fault:
        assert result["status"] == evidence.UNVERIFIED, result
        assert result["fleet"]["backup_recovery"]["status"] == evidence.UNVERIFIED
        assert "dependency_manifest" not in result
    else:
        assert result["status"] == evidence.CLEAR, result
        resources = manifest_scopes(result)["local"]["resources"]
        assert [
            row["backup_recovery"]["managed_restore"]
            for row in resources
            if row["resource"]["format"] == "managed_afe"
        ] == [
            dict(
                checks_sha256="db" * 32,
                directory_key_required=True,
                wrong_directory_owner_rejected=True,
                verified_probe_count=2,
                managed_table_count=2,
                ordinary_table_count=1,
            )
        ] * 2


def test_complete_backup_receipts_cannot_cover_missing_voter_store(backup_plan):
    plan, _, voters, _, _, publish, now = backup_plan
    roster = plan["voter_recovery"]["roster"]
    roster[0]["stores"].update(roster.pop()["stores"])
    voters[0]["stores"].update(voters.pop()["stores"])
    assert evidence.reconcile(publish(), lambda: now)["status"] == evidence.CLEAR
    # Both the roster and receipt retain the voter, but omit its other store.
    del roster[0]["stores"]["live-3"]
    del voters[0]["stores"]["live-3"]
    result = evidence.reconcile(publish(), lambda: now)
    assert result["status"] == evidence.UNVERIFIED
    assert result["fleet"]["voter_recovery"]["status"] == evidence.UNVERIFIED
    assert result["fleet"]["backup_recovery"]["status"] == "verified"
    plan["voter_recovery"]["retained_directories"]["local"].append("live-3")
    result = evidence.reconcile(publish(), lambda: now)
    assert result["status"] == evidence.CLEAR
    assert result["fleet"]["voter_recovery"]["retained_directory_count"] == 2


@pytest.mark.parametrize("fmt", ["afe", "aflite"])
def test_manifest_tracks_each_verified_backup_receipt(backup_plan, tmp_path, fmt):
    plan, reports, voters, report, _, publish, now = backup_plan
    local = reports["local"]
    scope = next(s for s in plan["scopes"] if s["id"] == "local")
    inventory = tmp_path / scope["inventory"]
    if fmt == "aflite":
        document = json.loads(inventory.read_bytes())
        for copy in document["copies"] + local["copies"]:
            if copy["ref"] in {"daily", "offline"}:
                copy["format"] = fmt
                if "path" in copy:
                    copy["path"] = copy["ref"] + ".aflite"
        inventory.write_text(json.dumps(document))
        digest = hashlib.sha256(inventory.read_bytes()).hexdigest()
        scope["inventory_sha256"] = local["inventory_sha256"] = digest
        for voter in voters:
            voter["inventory_sha256"] = digest
        for receipt in report["copies"]:
            if receipt["scope_id"] == "local":
                receipt["inventory_sha256"] = digest
                receipt["lite_scan"] = dict(
                    report["copies"][0]["lite_scan"],
                    sha256=receipt["sha256"],
                    file_id="ef" * 16,
                    wrapping_key_id="new",
                )

    # Same digest and recovery report, distinct recovery events, reverse order.
    report["copies"][1]["recovered_at"] = now.strftime("%Y-%m-%dT%H:%M:%SZ")
    report["copies"].reverse()
    path = publish()
    result = evidence.reconcile(path, lambda: now, dependency_manifest=True)
    assert result["status"] == evidence.CLEAR, result
    scopes = manifest_scopes(result)
    for receipt in report["copies"]:
        resources = scopes[receipt["scope_id"]]["resources"]
        source = receipt["source"]
        locator = {k: v for k, v in source.items() if k != "recovery_role_id"}
        (copy,) = [r for r in resources if locator.items() <= r["resource"].items()]
        assert copy["sha256"] == receipt["sha256"]
        assert copy["backup_recovery"] == {
            "method": "backup_recovery",
            "report_sha256": plan["backup_recovery"]["sha256"],
            "recovered_at": receipt["recovered_at"],
            "lite_restore": {"documents": 1},
        }
    assert not any(
        "backup_recovery" in row
        for row in scopes["local"]["resources"]
        if row["resource"]["format"] != fmt
    )
    # A duplicate cannot cover the other location even with identical bytes.
    report["copies"][-1]["source"] = report["copies"][-2]["source"]
    result = evidence.reconcile(publish(), lambda: now, dependency_manifest=True)
    assert result["status"] == evidence.UNVERIFIED
    assert "dependency_manifest" not in result


def test_backup_recovery_binds_every_copy_without_clearing_retained_keys(
    backup_plan, capsys
):
    plan, reports, voters, report, _, publish, _ = backup_plan
    report["copies"].reverse()
    assert verifier.main([str(publish())]) == 0
    result = json.loads(capsys.readouterr().out)
    assert result["fleet"]["backup_recovery"] == {
        "status": "verified",
        "copy_count": 2,
        "s3_archive_count": 1,
        "gcs_archive_count": 1,
        "sha256": plan["backup_recovery"]["sha256"],
    }
    assert result["fleet"]["voter_recovery"]["status"] == "verified"
    reports["local"]["copies"][0].update(wrapping_key_id="old", status="requires_key")
    reports["local"]["status"] = evidence.DEPENDENCY
    assert verifier.main([str(publish())]) == 1
    result = json.loads(capsys.readouterr().out)
    assert result["fleet"]["backup_recovery"]["status"] == "verified"
    voters.pop()
    assert verifier.main([str(publish())]) == 2
    result = json.loads(capsys.readouterr().out)
    assert result["fleet"]["voter_recovery"]["status"] == evidence.UNVERIFIED
    assert result["fleet"]["backup_recovery"]["status"] == "verified"
    assert all(row["status"] == evidence.UNVERIFIED for row in result["fleet"]["keys"])


@pytest.mark.parametrize(
    "change",
    [
        lambda r: r.update(version=True),
        lambda r: r.update(recovery_identity="writer"),
        lambda r: r["copies"].pop(),
        lambda r: r["copies"].pop(0),
        lambda r: r["copies"][0].update(source={"ref": "offline"}),
        lambda r: r["copies"][0].update(source={"ref": "generation"}),
        lambda r: r["copies"][0].update(scope_id="s3"),
        lambda r: r["copies"][1].update(inventory_sha256="ab" * 32),
        lambda r: r["copies"][1].update(sha256="ab" * 32),
        lambda r: r["copies"][0].update(restored=1),
        lambda r: r["copies"][1].update(cold_reopen=False),
        lambda r: r["copies"][0].pop("data_verified"),
        lambda r: r["copies"][0].update(recovered_at="2001-01-01T00:00:00Z"),
        lambda r: r["copies"][0].update(recovered_at="2999-01-01T00:00:00Z"),
    ],
)
def test_backup_recovery_gap_blocks_every_key_and_preserves_findings(
    backup_plan, change
):
    _, reports, _, report, _, publish, now = backup_plan
    change(report)
    reports["local"]["copies"][0].update(wrapping_key_id="old", status="requires_key")
    reports["local"]["status"] = evidence.DEPENDENCY
    result = evidence.reconcile(publish(), lambda: now)
    assert result["status"] == evidence.UNVERIFIED
    assert result["fleet"]["voter_recovery"]["status"] == "verified"
    assert result["fleet"]["backup_recovery"]["status"] == evidence.UNVERIFIED
    assert all(row["status"] == evidence.UNVERIFIED for row in result["fleet"]["keys"])
    assert any(
        d["ref"] == "generation"
        for row in result["fleet"]["keys"]
        for d in row["dependencies"]
    )


def test_backup_report_is_pinned_and_rechecked(backup_plan, monkeypatch):
    _, _, _, _, path, publish, now = backup_plan
    plan = publish()
    path.write_bytes(path.read_bytes() + b" ")
    assert evidence.reconcile(plan, lambda: now)["status"] == evidence.UNVERIFIED
    original = evidence.match_backup_recovery

    def change_report(*args, **kwargs):
        result = original(*args, **kwargs)
        path.write_text("{}")
        return result

    monkeypatch.setattr(evidence, "match_backup_recovery", change_report)
    with pytest.raises(ValueError, match="evidence changed"):
        evidence.reconcile(publish(), lambda: now)


@pytest.mark.parametrize(
    "change",
    [
        lambda p: p.pop("voter_recovery"),
        lambda p: p.pop("backup_recovery"),
        lambda p: p["backup_recovery"].update(recovery_identity=" "),
        lambda p: p["backup_recovery"].update(sha256="ab" * 31),
        lambda p: p.update(version=4),
    ],
)
def test_backup_plan_requires_independent_pins(backup_plan, change):
    _, _, _, _, _, publish, now = backup_plan
    path = publish()
    plan = json.loads(path.read_bytes())
    change(plan)
    path.write_text(json.dumps(plan))
    with pytest.raises(ValueError):
        evidence.reconcile(path, lambda: now)


@pytest.mark.parametrize(
    "fault", ["missing", "summary", "duplicate", "role", "object", "version", "checks"]
)
def test_nonrolling_recovery_requires_exact_s3_drills(backup_plan, tmp_path, fault):
    plan, reports, _, summary, _, publish, now = backup_plan
    entry = next(scope for scope in plan["scopes"] if scope["id"] == "s3")
    audit = reports["s3"]
    copy = audit["copies"][0]
    (pin,) = entry["archive_recoveries"]
    if fault in ("missing", "summary"):
        del entry["archive_recoveries"]
    if fault in ("summary", "duplicate"):
        summary["copies"].append(
            dict(
                scope_id="s3",
                inventory_sha256=entry["inventory_sha256"],
                source=dict(
                    object_key=copy["object_key"],
                    version_id=copy["version_id"],
                    recovery_role_id=audit["recovery_role_id"],
                ),
                sha256=copy["sha256"],
                recovered_at=audit["completed_at"],
                restored=True,
                cold_reopen=True,
                data_verified=True,
            )
        )
    if fault in ("role", "object", "version", "checks"):
        path = tmp_path / pin["report"]
        receipt = json.loads(path.read_bytes())
        if fault == "role":
            receipt["recovery_role_id"] = "writer"
        elif fault == "object":
            receipt["object_key"] = "vault/other"
        elif fault == "version":
            receipt["version"] = "latest"
        else:
            receipt["managed_restore"]["checks_sha256"] = "ec" * 32
        path.write_text(json.dumps(receipt))
        pin["report_sha256"] = hashlib.sha256(path.read_bytes()).hexdigest()
    result = evidence.reconcile(publish(), lambda: now, dependency_manifest=True)
    assert result["status"] == evidence.UNVERIFIED, result
    assert result["fleet"]["backup_recovery"]["status"] == evidence.UNVERIFIED
    assert all(row["status"] == evidence.UNVERIFIED for row in result["fleet"]["keys"])
    assert "dependency_manifest" not in result


@pytest.mark.parametrize("state", ["live", "noncurrent", "soft_deleted"])
def test_nonrolling_provider_listing_cannot_qualify_gcs_restore(
    backup_plan, tmp_path, state
):
    plan, reports, _, _, _, publish, now = backup_plan
    entry = next(s for s in plan["scopes"] if s["id"] == "gcs")
    del entry["archive_recoveries"]
    audit = reports["gcs"]
    copy = audit["copies"][0]
    inventory = tmp_path / entry["inventory"]
    contents = json.loads(inventory.read_bytes())
    for row in (copy, contents["copies"][0]):
        row["state"] = state
        if state == "soft_deleted":
            row["restore_token"] = "token"
    inventory.write_text(json.dumps(contents))
    entry["inventory_sha256"] = audit["inventory_sha256"] = hashlib.sha256(
        inventory.read_bytes()
    ).hexdigest()
    result = evidence.reconcile(publish(), lambda: now, dependency_manifest=True)
    assert result["status"] == evidence.UNVERIFIED
    assert (
        next(s for s in result["scopes"] if s["id"] == "gcs")["status"]
        == evidence.CLEAR
    )
    assert (
        "incomplete GCS archive recovery"
        in result["fleet"]["backup_recovery"]["reason"]
    )
    assert "dependency_manifest" not in result


def test_missing_s3_audit_cannot_reduce_required_recoveries(backup_plan):
    _, reports, _, _, _, publish, now = backup_plan
    reports["s3"]["copies"].clear()
    result = evidence.reconcile(publish(), lambda: now)
    assert result["status"] == evidence.UNVERIFIED
    assert result["fleet"]["backup_recovery"]["status"] == evidence.UNVERIFIED


def test_no_backups_is_not_a_recovery_drill(voter_plan):
    plan, _, _, path, publish, now = voter_plan
    plan["scopes"] = [s for s in plan["scopes"] if s["id"] == "local"]
    plan["fleet_retiring_keys"] = plan["scopes"][0]["retiring_keys"]
    backup = path.with_name("empty.json")
    backup.write_text(
        json.dumps({"version": 1, "recovery_identity": "operator", "copies": []})
    )
    plan.update(
        version=5,
        backup_recovery={
            "path": backup.name,
            "sha256": hashlib.sha256(backup.read_bytes()).hexdigest(),
            "recovery_identity": "operator",
        },
    )
    result = evidence.reconcile(publish(), lambda: now)
    assert result["status"] == evidence.UNVERIFIED
    assert result["fleet"]["voter_recovery"]["status"] == "verified"
    assert result["fleet"]["backup_recovery"]["status"] == evidence.UNVERIFIED


@pytest.mark.parametrize(
    "fmt", ["afe", "aflite", "managed_afe", "native_primary_afe", "native_repository"]
)
def test_backup_receipt_required_for_each_local_payload_format(fmt):
    # Exercise the receipt join independently of each format's inventory parser.
    now = datetime.now(UTC).replace(microsecond=0)
    stamp = now.strftime("%Y-%m-%dT%H:%M:%SZ")
    entry = {"audit": evidence.LOCAL, "inventory_sha256": "ef" * 32}
    artifact = {
        "ref": "saved",
        "format": fmt,
        "expected_sha256": "01" * 32,
        "status": "verified_other_key",
    }
    report = {
        "completed_at": stamp,
        "copies": [
            artifact,
            {**artifact, "ref": "expired", "status": "destruction_confirmed"},
        ],
    }
    receipt = {
        "scope_id": "local",
        "source": {"ref": "saved"},
        "inventory_sha256": entry["inventory_sha256"],
        "sha256": artifact["expected_sha256"],
        "recovered_at": stamp,
        "restored": True,
        "cold_reopen": True,
        "data_verified": True,
    }

    def check():
        raw = json.dumps(
            {"version": 1, "recovery_identity": "operator", "copies": [receipt]}
        ).encode()
        pin = {
            "sha256": hashlib.sha256(raw).hexdigest(),
            "recovery_identity": "operator",
        }
        return evidence.match_backup_recovery(
            pin, raw, {"local": (entry, report, None)}, now
        )

    if fmt != "native_repository":
        with pytest.raises(ValueError, match="requires version 2"):
            check()
    else:
        # A generic success receipt cannot substitute for the native drill.
        with pytest.raises(ValueError, match="invalid backup recovery observation"):
            check()
    receipt["source"]["ref"] = "expired"
    with pytest.raises(ValueError, match="unexpected or duplicate"):
        check()


@pytest.mark.parametrize(
    "fault",
    [
        None,
        "missing",
        "wrong_cut",
        "voter",
        "sealed",
        "behind",
        "application",
        "zero_app",
        "other_catalog",
        "successor",
    ],
)
def test_retained_history_needs_exact_replay_and_cannot_stand_for_voter(
    voter_plan, fault
):
    plan, reports, receipts, path, publish, now = voter_plan
    if fault in (
        "sealed",
        "behind",
        "application",
        "zero_app",
        "other_catalog",
        "successor",
    ):
        epoch = {"sealed": 7, "behind": 6, "other_catalog": 1}.get(fault, 8)
        app = {"application": 3, "zero_app": 0}.get(fault, 2)
        catalog = ("ab" if fault == "other_catalog" else "ce") * 32
        _bind_live_owners(
            voter_plan,
            {
                f"live-{node}": f"quepaxa-wal/{catalog}/{app}/42/{epoch}/{node}"
                for node in range(1, 4)
            },
        )
    scope = next(s for s in plan["scopes"] if s["id"] == "local")
    inventory = path.parent / scope["inventory"]
    documents = json.loads(inventory.read_bytes())
    if fault != "voter":
        reports["local"]["directory_envelope_coverage"][0]["envelope_count"] += 1
    ref = "live-1" if fault == "voter" else "generation"
    item = next(c for c in documents["copies"] if c["ref"] == ref)
    pin = dict(
        manifest_sha256="ab" * 32,
        node=1,
        voters=5,
        compacted=False,
        ready=dict(
            group=42,
            predecessor_epoch=7,
            plan_digest=[17] * 32,
            cut=dict(index=33, hash=[37] * 32),
        ),
    )
    item.update(
        path="replica/archive/wal/directory.key",
        owner="quepaxa-history-archive/" + "ce" * 32 + "/2/42/7/1",
        quepaxa_history=pin,
    )
    inventory.write_text(json.dumps(documents))
    report = reports["local"]
    digest = hashlib.sha256(inventory.read_bytes()).hexdigest()
    scope["inventory_sha256"] = report["inventory_sha256"] = digest
    for row in receipts:
        row["inventory_sha256"] = digest
    copy = next(c for c in report["copies"] if c["ref"] == ref)
    if fault != "missing":
        copy["quepaxa_history"] = pin
    if fault == "wrong_cut":
        pin["ready"]["cut"]["index"] += 1
    result = evidence.reconcile(publish(), lambda: now)
    valid = fault in (None, "other_catalog", "successor")
    assert result["status"] == ("verified_clear" if valid else "unverified")


@pytest.mark.parametrize(
    "change",
    [
        "plan",
        "index",
        "hash",
        "voters",
        "application",
        "node",
        "compaction",
        "catalog",
        "next_epoch",
        "reversed_index",
        "missing_slots",
        "changed_app",
        "package",
    ],
)
def test_quepaxa_archives_reconcile_predecessor_across_scopes(
    inventories, tmp_path, change
):
    plan, reports, write, now = inventories
    local = next(s for s in plan["scopes"] if s["id"] == "local")
    remote = deepcopy(local)
    remote.update(id="remote", inventory="remote.inventory", report="remote.json")
    remote["scope"]["directory_envelope_roots"] = [str(tmp_path / "remote")]
    plan["scopes"].append(remote)
    reports["remote"] = deepcopy(reports["local"])
    ready = dict(
        group=42,
        predecessor_epoch=7,
        plan_digest=[17] * 32,
        cut=dict(index=33, hash=[37] * 32),
    )
    first = dict(
        manifest_sha256="da" * 32,
        node=4,
        voters=5,
        compacted=False,
        ready=ready,
    )

    def pin(scope, history, application=2, catalog="ce" * 32):
        name = scope["id"]
        report = reports[name]
        row = report["copies"][0]
        row["quepaxa_history"] = history
        report["directory_envelope_coverage"][0].update(
            path=str(tmp_path / name), envelope_count=1
        )
        scope["scope"]["directory_envelope_roots"] = [str(tmp_path / name)]
        item = dict(
            ref=row["ref"],
            format="directory_key",
            path=f"{name}/wal/directory.key",
            sha256=row["expected_sha256"],
            quepaxa_history=history,
            owner=f"quepaxa-history-archive/{catalog}/{application}/42/{history['ready']['predecessor_epoch']}/{history['node']}",
        )
        raw = json.dumps(dict(version=1, copies=[item])).encode()
        (tmp_path / scope["inventory"]).write_bytes(raw)
        scope["inventory_sha256"] = report["inventory_sha256"] = hashlib.sha256(
            raw
        ).hexdigest()

    pin(local, first)
    second = deepcopy(first)
    copy = reports["remote"]["copies"][0]
    copy.update(expected_sha256="de" * 32, wrapping_key_id="replacement")
    pin(remote, second)
    # The same immutable archive can be rewrapped without changing its manifest.
    assert evidence.reconcile(write(), lambda: now)["status"] == evidence.CLEAR
    if change in ("next_epoch", "reversed_index", "missing_slots", "changed_app"):
        second["manifest_sha256"] = "dc" * 32
        copy["object_id"] = "ed" * 16
        second["ready"].update(predecessor_epoch=10, plan_digest=[23] * 32)
        second["ready"]["cut"].update(
            index={"reversed_index": 32, "missing_slots": 35}.get(change, 36),
            hash=[29] * 32,
        )
        pin(remote, second, application=3 if change == "changed_app" else 2)
        result = evidence.reconcile(write(), lambda: now)
        if change == "next_epoch":
            assert result["status"] == evidence.CLEAR
        else:
            assert result["status"] == evidence.UNVERIFIED
            assert set(result["fleet"]["unverified_scopes"]) == {"local", "remote"}
        return
    if change == "package":
        from test_verify_retained_backup_keys import history_transfer

        for entry, history in ((local, first), (remote, second)):
            history.update(compacted=True, snapshot_index=28, transfer_scope="ab" * 16)
            row = reports[entry["id"]]["copies"][0]
            row.update(
                quepaxa_package_sha256="bf" * 32, quepaxa_transfer=history_transfer()
            )
            pin(entry, history)
        assert evidence.reconcile(write(), lambda: now)["status"] == evidence.CLEAR
        _assert_wal_files_survive_reconciliation(
            tmp_path,
            local,
            reports["local"],
            {
                tmp_path / "local/archive.v1.json": first["manifest_sha256"],
                tmp_path / "local/quepaxa-handoff-archive.v1": "bf" * 32,
            },
        )
        # Two mirrors of the same manifest cannot substitute a package.
        copy["quepaxa_package_sha256"] = "cf" * 32
        assert evidence.reconcile(write(), lambda: now)["status"] == evidence.UNVERIFIED
        # A different voter can use a different package and different key.
        second.update(node=5, manifest_sha256="db" * 32)
        copy["object_id"] = "ed" * 16
        transfer = copy["quepaxa_transfer"]
        transfer["primary_key_id"] = transfer["transfer_dependencies"]["primary"][
            "key_reference"
        ] = "new_primary"
        pin(remote, second)
        assert evidence.reconcile(write(), lambda: now)["status"] == evidence.CLEAR
        # But it cannot claim different keys for identical package bytes.
        copy["quepaxa_package_sha256"] = "bf" * 32
        result = evidence.reconcile(write(), lambda: now, dependency_manifest=True)
        assert result["status"] == evidence.UNVERIFIED
        assert set(result["fleet"]["unverified_scopes"]) == {"local", "remote"}
        assert "dependency_manifest" not in result
        return
    if change in ("plan", "index", "hash", "voters", "application", "compaction"):
        from test_verify_retained_backup_keys import history_transfer

        second.update(compacted=True, snapshot_index=28, transfer_scope="ab" * 16)
        copy["quepaxa_transfer"] = history_transfer()
        copy["quepaxa_package_sha256"] = "bf" * 32
    if change in ("plan", "index", "hash", "voters", "application"):
        # A different voter's manifest and compaction state are independent.
        second.update(node=5, manifest_sha256="db" * 32)
        copy["object_id"] = "ed" * 16
        pin(remote, second)
        assert evidence.reconcile(write(), lambda: now)["status"] == evidence.CLEAR
        package = copy.pop("quepaxa_package_sha256")
        assert evidence.reconcile(write(), lambda: now)["status"] == evidence.UNVERIFIED
        copy["quepaxa_package_sha256"] = package
        transfer = copy.pop("quepaxa_transfer")
        assert evidence.reconcile(write(), lambda: now)["status"] == evidence.UNVERIFIED
        copy["quepaxa_transfer"] = transfer
    if change == "plan":
        second["ready"]["plan_digest"][0] += 1
    elif change == "index":
        second["ready"]["cut"]["index"] += 1
    elif change == "hash":
        second["ready"]["cut"]["hash"][0] += 1
    elif change == "voters":
        second["voters"] = 3
    elif change == "node":
        second["node"] += 1
    pin(
        remote,
        second,
        application=3 if change == "application" else 2,
        catalog="ca" * 32 if change == "catalog" else "ce" * 32,
    )
    assert evidence.reconcile(write(), lambda: now)["status"] == evidence.UNVERIFIED
    copy["wrapping_key_id"] = "previous"
    result = evidence.reconcile(write(), lambda: now)
    assert set(result["fleet"]["unverified_scopes"]) == {"local", "remote"}
    previous = next(k for k in result["fleet"]["keys"] if k["key"] == "previous")
    assert previous["dependencies"] == [
        dict(scope_id="remote", ref=copy["ref"], format="directory_key")
    ]
    # A different catalog can independently reuse a group and epoch,
    # but its archive has its own physical store identity.
    copy["object_id"] = "ed" * 16
    second["manifest_sha256"] = "dc" * 32
    pin(remote, second, catalog="ca" * 32)
    assert evidence.reconcile(write(), lambda: now)["status"] == evidence.DEPENDENCY


def restored_snapshot(plan, reports, tmp_path, i, name, scope, source, **keys):
    template = next(s for s in plan["scopes"] if s["id"] == "local")
    local = "restored-" + name
    root = str(tmp_path / local)
    entry = deepcopy(template)
    entry.update(id=local, report=local + ".json", inventory=local + ".inventory.json")
    entry["scope"]["directory_envelope_roots"] = [root]
    digest = f"{100 + i:02x}" * 32
    item = {
        "ref": "primary",
        "format": "directory_key",
        "owner": "voter",
        "path": local + "/directory.key",
        "sha256": digest,
    }
    inventory = tmp_path / entry["inventory"]
    inventory.write_text(json.dumps({"version": 1, "copies": [item]}))
    entry["inventory_sha256"] = hashlib.sha256(inventory.read_bytes()).hexdigest()
    plan["scopes"].append(entry)
    plan["voter_recovery"]["retained_directories"][local] = ["primary"]
    audit = deepcopy(reports["local"])
    audit.update(
        inventory_sha256=entry["inventory_sha256"],
        directory_envelope_coverage=[
            {"path": root, "status": "verified", "envelope_count": 1}
        ],
        copies=[
            {
                "ref": "primary",
                "format": "directory_key",
                "expected_sha256": digest,
                "object_id": digest[:32],
                "wrapping_key_id": "new",
                "status": "verified_other_key",
            }
        ],
    )
    reports[local] = audit
    return {
        "scope_id": scope,
        "inventory_sha256": reports[scope]["inventory_sha256"],
        "source": source,
        **keys,
        "local_scope_id": local,
        "local_inventory_sha256": entry["inventory_sha256"],
        "restored_at": reports[scope]["completed_at"],
        "recovered_at": audit["completed_at"],
        "cold_reopen": True,
        "restored": True,
        "data_verified": True,
    }


@pytest.fixture
def snapshot_plan(backup_plan, tmp_path):
    plan, reports, _, _, _, publish, now = backup_plan
    snapshot = reports["ebs"]["snapshots"][0]
    vault = reports["vaults"]["vaults"][0]
    point = vault["recovery_points"][0]
    rows = []
    for i, (scope, source, key) in enumerate(
        (
            ("ebs", {"snapshot_id": snapshot["snapshot_id"]}, snapshot["kms_key_arn"]),
            (
                "vaults",
                {
                    "vault_arn": vault["vault_arn"],
                    "recovery_point_arn": point["recovery_point_arn"],
                },
                point["kms_key_arn"],
            ),
        )
    ):
        rows.append(
            restored_snapshot(
                plan,
                reports,
                tmp_path,
                i,
                scope,
                scope,
                source,
                kms_key_arn=key,
                associated_kms_key_arns=[],
            )
        )
    path = tmp_path / "snapshot-drills.json"
    report = {"version": 1, "recovery_identity": "recovery-role", "copies": rows}
    plan.update(
        version=6,
        snapshot_recovery={"path": path.name, "recovery_identity": "recovery-role"},
    )

    def write():
        path.write_text(json.dumps(report))
        plan["snapshot_recovery"]["sha256"] = hashlib.sha256(
            path.read_bytes()
        ).hexdigest()
        return publish()

    return plan, reports, report, write, now


@pytest.mark.parametrize(
    "arn,shared",
    [
        ("arn:aws:ec2:us-west-2::snapshot/snap-abcd1234", True),
        ("arn:aws:ec2:us-west-2:111111111111:snapshot/snap-abcd1234", True),
        ("arn:aws:ec2:us-west-2:222222222222:snapshot/snap-abcd1234", False),
        ("arn:aws:ec2:us-east-1::snapshot/snap-abcd1234", False),
        ("arn:aws:ec2:us-west-2::snapshot/snap-abcd1235", False),
    ],
)
def test_snapshot_restores_agree_on_immutable_envelopes(
    snapshot_plan, tmp_path, arn, shared
):
    plan, reports, report, publish, now = snapshot_plan
    entries = {s["id"]: s for s in plan["scopes"]}
    _, vault_restore = report["copies"]

    def repin(scope, field, inventory):
        raw = json.dumps(inventory).encode()
        path = tmp_path / entries[scope]["inventory"]
        path.write_bytes(raw)
        digest = hashlib.sha256(raw).hexdigest()
        entries[scope]["inventory_sha256"] = digest
        reports[scope]["inventory_sha256"] = digest
        vault_restore[field] = digest

    vaults = json.loads((tmp_path / entries["vaults"]["inventory"]).read_bytes())
    for document in (vaults, reports["vaults"]):
        document["vaults"][0]["recovery_points"][0]["recovery_point_arn"] = arn
    vault_restore["source"]["recovery_point_arn"] = arn
    repin("vaults", "inventory_sha256", vaults)

    def check(expected):
        result = evidence.reconcile(publish(), lambda: now)
        assert result["status"] == expected
        fleet = result["fleet"]
        assert fleet["voter_recovery"]["status"] == "verified"
        assert fleet["snapshot_recovery"]["status"] == (
            evidence.UNVERIFIED if expected == evidence.UNVERIFIED else "verified"
        )
        if expected == evidence.UNVERIFIED:
            assert all(k["status"] == evidence.UNVERIFIED for k in fleet["keys"])
        return fleet

    # Every individual restore has valid evidence. Only cross-audit identity
    # reveals that the two mounts disagree on the underlying snapshot.
    check(evidence.UNVERIFIED if shared else evidence.CLEAR)
    audit = reports["restored-vaults"]
    audit["copies"][0].update(wrapping_key_id="old", status="requires_key")
    audit["status"] = evidence.DEPENDENCY
    report["copies"].reverse()
    fleet = check(evidence.UNVERIFIED if shared else evidence.DEPENDENCY)
    old = next(k for k in fleet["keys"] if k["key"] == "old")
    assert any(d["scope_id"] == "restored-vaults" for d in old["dependencies"])

    # Matching envelope bytes are sufficient even under independent mount
    # paths and reference names. Keep counting duplicates on either mount.
    audit["status"] = evidence.CLEAR
    row = audit["copies"][0]
    row.update(reports["restored-ebs"]["copies"][0], ref="independent")
    local = "restored-vaults"
    inventory = json.loads((tmp_path / entries[local]["inventory"]).read_bytes())
    item = inventory["copies"][0]
    item.update(ref=row["ref"], sha256=row["expected_sha256"])
    retained = plan["voter_recovery"]["retained_directories"][local]
    retained[:] = [row["ref"]]
    repin(local, "local_inventory_sha256", inventory)
    check(evidence.CLEAR)

    # Even a distinct snapshot cannot prove an inherited journal with
    # just a marker and no inventory of its manifest and WAL.
    marker = "inherited_journal_marker_sha256"
    item[marker] = row[marker] = "bc" * 32
    repin(local, "local_inventory_sha256", inventory)
    result = evidence.reconcile(publish(), lambda: now)
    assert result["status"] == evidence.UNVERIFIED
    assert local in result["fleet"]["unverified_scopes"]
    del item[marker], row[marker]

    inventory["copies"].append(
        {**item, "ref": "extra", "path": local + "/extra/directory.key"}
    )
    audit["copies"].append({**row, "ref": "extra"})
    audit["directory_envelope_coverage"][0]["envelope_count"] += 1
    retained.append("extra")
    repin(local, "local_inventory_sha256", inventory)
    check(evidence.UNVERIFIED if shared else evidence.CLEAR)


@pytest.mark.parametrize(
    "field",
    [
        "authority_sha256",
        "inherited_journal_marker_sha256",
        "quepaxa_history",
        "quepaxa_package_sha256",
    ],
)
@pytest.mark.parametrize("fault", [None, "changed", "missing", "swapped"])
def test_shared_snapshot_keeps_companion_digests_with_their_payload(field, fault):
    copies = []
    for byte, pin in (("aa", "bb"), ("cc", "dd")):
        row = dict(
            format="directory_key",
            expected_sha256=byte * 32,
            status="verified_other_key",
        )
        if field == "authority_sha256":
            row.update(
                format="directory_index_control",
                kind="hbc_posting",
                envelope_sha256="ef" * 32,
            )
        row[field] = (
            {"manifest_sha256": pin * 32} if field == "quepaxa_history" else pin * 32
        )
        copies.append(row)
    first, second = deepcopy(copies)
    if fault == "changed":
        first[field] = (
            {"manifest_sha256": "00" * 32} if field == "quepaxa_history" else "00" * 32
        )
    elif fault == "missing":
        del first[field]
    elif fault == "swapped":
        first[field], second[field] = second[field], first[field]
    # Receipt order and local names may change across independent restores.
    mirrors = [copies, [second, first]]
    if fault:
        with pytest.raises(ValueError, match="conflicting envelope or payload"):
            evidence.check_shared_contents(mirrors)
    else:
        evidence.check_shared_contents(mirrors)


@pytest.mark.parametrize(
    "layout",
    ["scoped", "unscoped", "detached", "generic", "epoch", "catalog", "pending"],
)
def test_snapshot_requires_published_quepaxa_history_identity(
    mixed_snapshots, tmp_path, layout
):
    from pathlib import Path

    plan, reports, receipts, reconcile = mixed_snapshots
    receipt = next(row for row in receipts if row["scope_id"] == "compute")
    local = receipt["local_scope_id"]
    scope = next(s for s in plan["scopes"] if s["id"] == local)
    inventory = tmp_path / scope["inventory"]
    documents = json.loads(inventory.read_bytes())
    report = reports[local]
    (item,) = documents["copies"]
    (row,) = report["copies"]
    catalog = "ce" * 32
    folder = "42-7"
    if layout == "epoch":
        folder = "42-8"
    elif layout == "pending":
        folder = ".pending-42-7"
    root = Path(local, "quepaxa-history-archives")
    if layout != "unscoped":
        root /= "cd" * 32 if layout == "catalog" else catalog
    if layout == "detached":
        root = Path(local, "archive")
    item["path"] = str(root / folder / "wal/directory.key")
    if layout != "generic":
        item["owner"] = f"quepaxa-history-archive/{catalog}/2/42/7/1"
        item["quepaxa_history"] = row["quepaxa_history"] = dict(
            manifest_sha256="ab" * 32,
            node=1,
            voters=5,
            compacted=False,
            ready=dict(
                group=42,
                predecessor_epoch=7,
                plan_digest=[17] * 32,
                cut=dict(index=33, hash=[37] * 32),
            ),
        )
    inventory.write_text(json.dumps(documents))
    digest = hashlib.sha256(inventory.read_bytes()).hexdigest()
    scope["inventory_sha256"] = report["inventory_sha256"] = digest
    receipt["local_inventory_sha256"] = digest
    result = reconcile()
    expected = (
        evidence.CLEAR
        if layout in ("scoped", "unscoped", "detached")
        else evidence.UNVERIFIED
    )
    assert result["status"] == expected


@pytest.mark.parametrize("fault", [None, "changed", "missing", "conflict", "late"])
def test_mounted_quepaxa_history_rechecks_approved_manifest(tmp_path, fault):
    archive = tmp_path.resolve() / "archive"
    envelope = archive / "wal/directory.key"
    envelope.parent.mkdir(parents=True)
    envelope.write_bytes(b"enrolled")
    manifest = archive / "archive.v1.json"
    manifest.write_bytes(b"approved")
    pin = dict(manifest_sha256=hashlib.sha256(manifest.read_bytes()).hexdigest())
    item = dict(
        format="directory_key",
        path="archive/wal/directory.key",
        sha256=hashlib.sha256(envelope.read_bytes()).hexdigest(),
        quepaxa_history=pin,
    )
    inventory = evidence.SnapshotPaths()
    inventory.register(tmp_path.resolve(), item, dict(quepaxa_history=pin))
    if fault == "conflict":
        other = evidence.SnapshotPaths()
        different = dict(manifest_sha256="ee" * 32)
        other.register(
            tmp_path.resolve(),
            dict(item, quepaxa_history=different),
            dict(quepaxa_history=different),
        )
        with pytest.raises(ValueError, match="conflicting mounted inventory"):
            inventory.include(other)
        return
    if fault == "changed":
        manifest.write_bytes(b"replaced")
    elif fault == "missing":
        manifest.unlink()
    args = ({archive: "restored"}, {"restored"}, inventory.envelopes)
    if fault == "late":
        generations = evidence.MountedGenerations()
        evidence.verify_mounted_files(
            *args, inventory=inventory, generations=generations
        )
        manifest.write_bytes(b"later")
        with pytest.raises(ValueError, match="mounted snapshot changed"):
            generations.check()
    elif fault:
        with pytest.raises(ValueError, match="mounted"):
            evidence.verify_mounted_files(*args, inventory=inventory)
    else:
        assert (
            evidence.verify_mounted_files(*args, inventory=inventory)[
                "verified_payloads"
            ]
            == 1
        )


@pytest.mark.parametrize(
    "fault",
    [
        None,
        "missing",
        "changed",
        "unlisted",
        "partial",
        "empty_pin",
        "invalid_pin",
        "absent_pin",
        "extra_pin",
    ],
)
def test_mounted_quepaxa_history_package_requires_exact_file(tmp_path, fault):
    archive = tmp_path.resolve() / "archive"
    envelope = archive / "wal/directory.key"
    envelope.parent.mkdir(parents=True)
    envelope.write_bytes(b"enrolled")
    (archive / "archive.v1.json").write_bytes(b"approved")
    package = archive / "quepaxa-handoff-archive.v1"
    package.write_bytes(b"authenticated transfer")
    pin = dict(manifest_sha256=hashlib.sha256(b"approved").hexdigest())
    if fault not in ("unlisted", "extra_pin"):
        pin["snapshot_index"] = 28
    item = dict(
        format="directory_key",
        path="archive/wal/directory.key",
        sha256=hashlib.sha256(envelope.read_bytes()).hexdigest(),
        quepaxa_history=pin,
    )
    audit = dict(quepaxa_history=pin)
    if fault not in ("unlisted", "absent_pin"):
        audit["quepaxa_package_sha256"] = hashlib.sha256(
            package.read_bytes()
        ).hexdigest()
    if fault == "empty_pin":
        audit["quepaxa_package_sha256"] = hashlib.sha256(b"").hexdigest()
    if fault == "invalid_pin":
        audit["quepaxa_package_sha256"] = "ab"
    inventory = evidence.SnapshotPaths()
    if fault in ("empty_pin", "invalid_pin", "absent_pin", "extra_pin"):
        with pytest.raises(ValueError, match="QuePaxa package digest"):
            inventory.register(tmp_path.resolve(), item, audit)
        return
    inventory.register(tmp_path.resolve(), item, audit)
    if fault == "changed":
        package.write_bytes(b"changed transfer")
    elif fault == "missing":
        package.unlink()
    elif fault == "partial":
        package.with_suffix(".v1.partial").write_bytes(b"older transfer")
    owners = dict.fromkeys(inventory.paths, "restored")
    args = (owners, {"restored"}, inventory.envelopes)
    if fault:
        with pytest.raises(ValueError, match="mounted"):
            evidence.verify_mounted_files(*args, inventory=inventory)
    else:
        assert (
            evidence.verify_mounted_files(*args, inventory=inventory)[
                "verified_payloads"
            ]
            == 2
        )


def test_same_recovery_point_in_two_vaults_requires_identical_restores(
    snapshot_plan, tmp_path
):
    plan, reports, report, publish, now = snapshot_plan
    plan["scopes"] = [s for s in plan["scopes"] if s["id"] != "ebs"]
    entry = next(s for s in plan["scopes"] if s["id"] == "vaults")
    path = tmp_path / entry["inventory"]
    inventory = json.loads(path.read_bytes())
    for doc in (inventory, reports["vaults"]):
        second = deepcopy(doc["vaults"][0])
        second["vault_arn"] += "-other"
        doc["vaults"].append(second)
    path.write_text(json.dumps(inventory))
    digest = hashlib.sha256(path.read_bytes()).hexdigest()
    entry["inventory_sha256"] = reports["vaults"]["inventory_sha256"] = digest
    first, other = report["copies"]
    first.update(scope_id="vaults", source=deepcopy(other["source"]))
    first["inventory_sha256"] = other["inventory_sha256"] = digest
    other["source"]["vault_arn"] = inventory["vaults"][1]["vault_arn"]
    result = evidence.reconcile(publish(), lambda: now)
    assert result["status"] == evidence.UNVERIFIED
    assert "conflicting envelope" in result["fleet"]["snapshot_recovery"]["reason"]


def test_restored_store_reconciles_owner_across_rewraps(snapshot_plan):
    plan, reports, report, publish, now = snapshot_plan
    mounted = "restored-ebs"
    scope = next(s for s in plan["scopes"] if s["id"] == mounted)
    inventory = publish().parent / scope["inventory"]
    document = json.loads(inventory.read_bytes())
    local = reports["local"]["copies"]
    live = next(row for row in local if row["ref"] == "live-1")
    restored = reports[mounted]["copies"][0]
    restored["object_id"] = live["object_id"]
    assert restored["expected_sha256"] != live["expected_sha256"]

    def reconcile(owner):
        document["copies"][0]["owner"] = owner
        inventory.write_text(json.dumps(document))
        digest = hashlib.sha256(inventory.read_bytes()).hexdigest()
        scope["inventory_sha256"] = reports[mounted]["inventory_sha256"] = digest
        report["copies"][0]["local_inventory_sha256"] = digest
        return evidence.reconcile(publish(), lambda: now)

    # A historical wrapper and its live successor can share a store ID
    # under the same owner even though both key ID and envelope changed.
    restored["wrapping_key_id"] = "historical"
    live.update(index_format="graph", required_wal_cipher="aes256-gcm")
    restored.update(index_format="primary", required_wal_cipher="aes256-gcm")
    result = reconcile("node-1")
    assert result["status"] == evidence.UNVERIFIED
    assert set(result["fleet"]["unverified_scopes"]) == {"local", mounted}
    assert result["fleet"]["snapshot_recovery"]["status"] == evidence.UNVERIFIED
    restored["index_format"] = "graph"
    assert reconcile("node-1")["status"] == evidence.CLEAR
    assert reconcile("node-2")["status"] == evidence.UNVERIFIED

    # A conflict must not discard a known dependency from either scope.
    restored.update(wrapping_key_id="old", status="requires_key")
    reports[mounted]["status"] = evidence.DEPENDENCY
    result = reconcile("node-2")
    fleet = result["fleet"]
    assert set(fleet["unverified_scopes"]) == {"local", mounted}
    assert fleet["voter_recovery"]["status"] == evidence.UNVERIFIED
    assert fleet["snapshot_recovery"]["status"] == evidence.UNVERIFIED
    assert all(key["status"] == evidence.UNVERIFIED for key in fleet["keys"])
    old = next(key for key in fleet["keys"] if key["key"] == "old")
    assert old["dependencies"] == [
        {"scope_id": mounted, "ref": "primary", "format": "directory_key"}
    ]

    # Data-key replacement creates a fresh store ID. It may have its own
    # owner, and a single owner can have several historical generations.
    restored.update(object_id="a1" * 16, index_format="primary")
    assert reconcile("node-2")["status"] == evidence.DEPENDENCY


def test_snapshot_drills_retain_inner_dependencies(snapshot_plan, capsys):
    plan, reports, report, publish, _ = snapshot_plan
    report["copies"].reverse()
    assert verifier.main([str(publish())]) == 0
    fleet = json.loads(capsys.readouterr().out)["fleet"]
    assert fleet["snapshot_recovery"] == {
        "status": "verified",
        "copy_count": 2,
        "envelope_count": 2,
        "sha256": plan["snapshot_recovery"]["sha256"],
    }
    assert fleet["voter_recovery"]["retained_directory_count"] == 3
    restored = reports["restored-ebs"]
    restored["copies"][0].update(wrapping_key_id="old", status="requires_key")
    restored["status"] = evidence.DEPENDENCY
    assert verifier.main([str(publish())]) == 1
    fleet = json.loads(capsys.readouterr().out)["fleet"]
    assert fleet["snapshot_recovery"]["status"] == "verified"
    assert (
        next(k for k in fleet["keys"] if k["key"] == "old")["status"]
        == evidence.DEPENDENCY
    )


@pytest.mark.parametrize(
    "change",
    [
        lambda r: r.update(recovery_identity="different"),
        lambda r: r["copies"].pop(),
        lambda r: r["copies"][0]["source"].update(snapshot_id="snap-00000000"),
        lambda r: r["copies"][1]["source"].update(vault_arn="wrong"),
        lambda r: r["copies"][1]["source"].update(recovery_point_arn="wrong"),
        lambda r: r["copies"][1].update(kms_key_arn="other"),
        lambda r: r["copies"][0].update(associated_kms_key_arns=["unknown"]),
        lambda r: r["copies"][1].update(inventory_sha256="ab" * 32),
        lambda r: r["copies"][0].update(local_inventory_sha256="ab" * 32),
        lambda r: r["copies"][0].update(restored_at="2020-01-01T00:00:00Z"),
        lambda r: r["copies"][0].update(recovered_at="2020-01-01T00:00:00Z"),
        lambda r: r["copies"][1].update(
            local_scope_id="restored-ebs",
            local_inventory_sha256=r["copies"][0]["local_inventory_sha256"],
        ),
        lambda r: r["copies"][0].update(restored=False),
        lambda r: r["copies"][0].update(cold_reopen=1),
        lambda r: r["copies"][1].update(data_verified=False),
    ],
)
def test_snapshot_recovery_gap_blocks_fleet(snapshot_plan, change):
    _, _, report, publish, now = snapshot_plan
    change(report)
    result = evidence.reconcile(publish(), lambda: now)
    assert result["status"] == evidence.UNVERIFIED
    assert result["fleet"]["snapshot_recovery"]["status"] == evidence.UNVERIFIED
    assert all(row["status"] == evidence.UNVERIFIED for row in result["fleet"]["keys"])


@pytest.mark.parametrize("field", ["started_at", "completed_at"])
def test_mounted_audit_must_fit_inside_snapshot_recovery(snapshot_plan, field):
    plan, reports, report, publish, now = snapshot_plan
    mounted = reports[report["copies"][0]["local_scope_id"]]
    # Still valid for the fleet audit, but outside this snapshot's restore.
    mounted[field] = (
        plan["not_before"]
        if field == "started_at"
        else now.strftime("%Y-%m-%dT%H:%M:%SZ")
    )
    result = evidence.reconcile(publish(), lambda: now)
    assert result["fleet"]["snapshot_recovery"]["status"] == evidence.UNVERIFIED
    assert result["status"] == evidence.UNVERIFIED


def test_snapshot_audit_cannot_be_replaced_by_live_store(snapshot_plan):
    _, reports, report, publish, now = snapshot_plan
    report["copies"][0].update(
        local_scope_id="local",
        local_inventory_sha256=reports["local"]["inventory_sha256"],
    )
    result = evidence.reconcile(publish(), lambda: now)
    assert result["fleet"]["snapshot_recovery"]["status"] == evidence.UNVERIFIED
    assert result["fleet"]["voter_recovery"]["status"] == "verified"


def test_snapshot_recovery_requires_pinned_report(snapshot_plan):
    plan, _, _, publish, now = snapshot_plan
    path = publish()
    report = path.parent / plan["snapshot_recovery"]["path"]
    report.write_bytes(report.read_bytes() + b" ")
    assert evidence.reconcile(path, lambda: now)["status"] == evidence.UNVERIFIED
    del plan["snapshot_recovery"]
    path.write_text(json.dumps(plan))
    with pytest.raises(ValueError):
        evidence.reconcile(path, lambda: now)


def test_snapshot_scope_rejects_nested_restore_root(snapshot_plan):
    plan, reports, _report, publish, now = snapshot_plan
    path = publish()
    entry = next(s for s in plan["scopes"] if s["id"] == "restored-ebs")
    root = str(path.parent)
    entry["scope"]["directory_envelope_roots"] = [root]
    reports["restored-ebs"]["directory_envelope_coverage"][0]["path"] = root
    result = evidence.reconcile(publish(), lambda: now)
    # The broader walk now contradicts the live and vault inventories
    # before either recovery receipt can qualify.
    assert result["status"] == evidence.UNVERIFIED
    assert set(result["fleet"]["unverified_scopes"]) == {
        "restored-ebs",
        "local",
        "restored-vaults",
    }
    assert result["fleet"]["voter_recovery"]["status"] == "unverified"
    assert result["fleet"]["snapshot_recovery"]["status"] == "unverified"

    # Even independent of envelope coverage, the mount admission check
    # must reject the overlap before inspecting any restored file.
    from recovery.snapshots import check_mounts

    scopes = [
        (s["id"], s["scope"], [])
        for s in plan["scopes"]
        if s["audit"] == evidence.LOCAL
    ]
    with pytest.raises(ValueError, match="overlapping restored audit paths"):
        check_mounts(scopes, {"restored-ebs", "restored-vaults"})


@pytest.mark.parametrize("fault", [None, "other_restore", "shared"])
def test_retained_archive_roots_cannot_borrow_a_restored_mount(
    snapshot_plan, tmp_path, fault
):
    plan, _, _, publish, now = snapshot_plan
    scopes = {s["id"]: s for s in plan["scopes"]}
    # The last archive is gone. No member file remains to expose overlapping
    # ownership, so the independently approved root must carry that boundary.
    owner = "restored-vaults" if fault == "other_restore" else "restored-ebs"
    root = tmp_path / owner / "archive"
    root.mkdir(parents=True)
    approval = {str(root): {"kind": "archives", "refs": []}}
    scopes["restored-ebs"]["retained_roots"] = approval
    if fault == "shared":
        scopes["restored-vaults"]["retained_roots"] = approval
    result = evidence.reconcile(publish(), lambda: now, dependency_manifest=True)
    if fault is None:
        assert result["status"] == evidence.CLEAR, result
    else:
        assert result["status"] == evidence.UNVERIFIED
        assert "restored audit path" in result["fleet"]["snapshot_recovery"]["reason"]
        assert "dependency_manifest" not in result


def test_snapshot_drill_without_any_archive_payload(snapshot_plan):
    plan, reports, _, publish, now = snapshot_plan
    path = publish()
    plan["scopes"] = [s for s in plan["scopes"] if s["id"] not in ("s3", "gcs")]
    plan["fleet_retiring_keys"] = sorted(
        {key for scope in plan["scopes"] for key in scope["retiring_keys"]}
    )
    scope = next(s for s in plan["scopes"] if s["id"] == "local")
    inventory = path.parent / scope["inventory"]
    doc = json.loads(inventory.read_bytes())
    for data in (doc, reports["local"]):
        data["copies"] = [c for c in data["copies"] if c["format"] == "directory_key"]
    inventory.write_text(json.dumps(doc))
    digest = hashlib.sha256(inventory.read_bytes()).hexdigest()
    scope["inventory_sha256"] = reports["local"]["inventory_sha256"] = digest
    path = publish()
    for kind, field in (("voter_recovery", "voters"), ("backup_recovery", "copies")):
        pin = plan[kind]
        file = path.parent / pin["path"]
        doc = json.loads(file.read_bytes())
        if field == "voters":
            for voter in doc[field]:
                voter["inventory_sha256"] = digest
        else:
            doc[field] = []
        file.write_text(json.dumps(doc))
        pin["sha256"] = hashlib.sha256(file.read_bytes()).hexdigest()
    path.write_text(json.dumps(plan))
    # An empty scope cannot satisfy probes left over from a prior plan.
    stale = evidence.reconcile(path, lambda: now)
    assert stale["fleet"]["backup_recovery"]["status"] == evidence.UNVERIFIED
    del plan["backup_recovery"]["lite_probes"]
    path.write_text(json.dumps(plan))
    result = evidence.reconcile(path, lambda: now)
    assert result["status"] == evidence.CLEAR
    assert result["fleet"]["backup_recovery"]["status"] == "not_applicable"
    assert result["fleet"]["snapshot_recovery"]["copy_count"] == 2


def test_missing_snapshot_audit_preserves_known_dependencies(snapshot_plan):
    _, reports, _, publish, now = snapshot_plan
    restored = reports["restored-vaults"]
    restored["copies"][0].update(wrapping_key_id="old", status="requires_key")
    restored["status"] = evidence.DEPENDENCY
    reports["ebs"]["snapshots"].clear()
    result = evidence.reconcile(publish(), lambda: now)
    assert result["fleet"]["snapshot_recovery"]["status"] == evidence.UNVERIFIED
    key = next(row for row in result["fleet"]["keys"] if row["key"] == "old")
    assert key["status"] == evidence.UNVERIFIED
    assert any(d["scope_id"] == "restored-vaults" for d in key["dependencies"])


@pytest.mark.parametrize(
    ("change", "status"),
    [
        ("hidden_dependency", evidence.DEPENDENCY),
        ("transfer_payload", evidence.DEPENDENCY),
        ("transfer_witness", evidence.DEPENDENCY),
        ("transfer_primary", evidence.DEPENDENCY),
        ("transfer_frozen", evidence.DEPENDENCY),
        ("transfer_shared", evidence.DEPENDENCY),
        ("transfer_swap", evidence.UNVERIFIED),
        ("transfer_pinned", evidence.CLEAR),
        ("transfer_wrong_pin", evidence.UNVERIFIED),
        ("transfer_missing_cut", evidence.UNVERIFIED),
        ("outer_only_pinned", evidence.UNVERIFIED),
        ("transfer_missing_frozen", evidence.UNVERIFIED),
        ("transfer_missing_primary", evidence.UNVERIFIED),
        ("transfer_mismatch", evidence.UNVERIFIED),
        ("transfer_omission", evidence.UNVERIFIED),
        ("transfer_unwitnessed", evidence.UNVERIFIED),
        ("transfer_scope", evidence.UNVERIFIED),
        ("rewrapped", evidence.CLEAR),
        ("changed_cut", evidence.UNVERIFIED),
        ("changed_payload", evidence.UNVERIFIED),
        ("empty_payload", evidence.CLEAR),
        ("wrong_owner", evidence.UNVERIFIED),
        ("missing_link", evidence.UNVERIFIED),
        ("legacy_receipt", evidence.UNVERIFIED),
        ("legacy_empty", evidence.UNVERIFIED),
    ],
)
def test_raft_snapshot_evidence_cross_checks_retained_voter_copies(
    voter_plan, change, status
):
    plan, reports, receipts, path, publish, now = voter_plan
    scope = next(s for s in plan["scopes"] if s["id"] == "local")
    inventory = path.parent / scope["inventory"]
    document = json.loads(inventory.read_bytes())
    if change in ("transfer_pinned", "outer_only_pinned"):
        scope["raft_snapshot_transfer_scopes"] = ["ba" * 16]
    if change == "transfer_wrong_pin":
        scope["raft_snapshot_transfer_scopes"] = ["bc" * 16]
    if change == "transfer_missing_cut":
        scope["raft_snapshot_transfer_scopes"] = ["ba" * 16, "bc" * 16]
    node = "replica/group-17/node-1"
    owner = f"antfly/data-raft/wal/v1/{'ef' * 16}/17/1"
    document["copies"][1].update(
        path=f"{node}/raft-log/state-wal/directory.key", owner=owner
    )
    local = reports["local"]
    coverage = local["directory_envelope_coverage"][0]
    if not change.startswith("legacy"):
        coverage["raft_snapshot_refs"] = (
            ["active", "link"] if change != "missing_link" else ["active"]
        )
    if change != "legacy_empty":
        for ref, relative in (
            ("active", "state-27-2.snap"),
            ("link", "retained/" + "ee" * 32 + ".snap"),
        ):
            link = ref == "link"
            sha = ("ba" if link else "bb") * 32
            identity = {
                "ref": ref,
                "format": "raft_snapshot",
                "owner": owner,
                "index": 27,
                "term": 2,
            }
            document["copies"].append(
                dict(**identity, path=f"{node}/snapshots/{relative}", sha256=sha)
            )
            local["copies"].append(
                dict(
                    **identity,
                    expected_sha256=sha,
                    status="verified_other_key",
                    wrapping_key_id="previous"
                    if link and change == "hidden_dependency"
                    else "new",
                    digest=(
                        "f0"
                        if link and change in ("changed_payload", "empty_payload")
                        else "f1"
                    )
                    * 32,
                    ciphertext_digest=evidence.EMPTY_SHA256
                    if change == "empty_payload"
                    else "ec" * 32,
                    cipher="aes256-gcm",
                    size_bytes=777 if link else 762,
                )
            )
            if change.startswith("transfer_"):
                document["copies"][-1]["transfer_scope"] = "ba" * 16
                row = local["copies"][-1]
                row.update(
                    transfer_scope="ba" * 16,
                    payload_key_id="previous"
                    if change == "transfer_payload"
                    else "current",
                    witness_key_id="previous"
                    if change == "transfer_witness"
                    else "current",
                    primary_key_id="previous"
                    if change in ("transfer_primary", "transfer_shared")
                    else "live",
                    frozen_key_id="previous"
                    if change in ("transfer_frozen", "transfer_shared")
                    else "archive",
                )
                if link and change == "transfer_swap":
                    row.update(primary_key_id="archive", frozen_key_id="live")
                if link and change in (
                    "transfer_missing_frozen",
                    "transfer_missing_primary",
                ):
                    del row[change.removeprefix("transfer_missing_") + "_key_id"]
                if link and change == "transfer_mismatch":
                    row["witness_key_id"] = "other"
                if link and change == "transfer_omission":
                    del row["witness_key_id"]
                if change == "transfer_unwitnessed":
                    # Even matching active and retained copies need a witness.
                    row["witness_key_id"] = None
                if change == "transfer_scope":
                    row["transfer_scope"] = "af" * 16
        if change == "wrong_owner":
            local["copies"][-1]["owner"] = owner[:-1] + "2"
        if change == "changed_cut":
            local["copies"][-1]["index"] = 28
    inventory.write_text(json.dumps(document))
    scope["inventory_sha256"] = local["inventory_sha256"] = hashlib.sha256(
        inventory.read_bytes()
    ).hexdigest()
    for row in receipts:
        row["inventory_sha256"] = scope["inventory_sha256"]
    outcome = evidence.reconcile(publish(), lambda: now)
    assert outcome["status"] == status, outcome
    if status != evidence.UNVERIFIED:
        assert outcome["fleet"]["voter_recovery"]["store_count"] == 3
    if change in ("transfer_primary", "transfer_frozen", "transfer_shared"):
        previous = next(k for k in outcome["fleet"]["keys"] if k["key"] == "previous")
        assert sorted(d["ref"] for d in previous["dependencies"]) == ["active", "link"]
    if change == "hidden_dependency":
        previous = next(k for k in outcome["fleet"]["keys"] if k["key"] == "previous")
        assert previous["dependencies"] == [
            {"scope_id": "local", "ref": "link", "format": "raft_snapshot"}
        ]


@pytest.mark.parametrize(
    "change,expected",
    [
        ({}, evidence.CLEAR),
        ({"payload_key_id": "previous"}, evidence.UNVERIFIED),
        ({"witness_key_id": None}, evidence.UNVERIFIED),
        ({"witness_key_id": "other"}, evidence.UNVERIFIED),
        ({"primary_key_id": "base", "frozen_key_id": "live"}, evidence.UNVERIFIED),
        ({"transfer_scope": "fe" * 16}, evidence.UNVERIFIED),
        ({"group": 18}, evidence.UNVERIFIED),
        ({"index": 28}, evidence.UNVERIFIED),
        ({"term": 3}, evidence.UNVERIFIED),
        ({"digest": "cd" * 32, "payload_key_id": "previous"}, evidence.DEPENDENCY),
    ],
)
def test_raft_transfer_keys_across_independent_wal_encryption(
    inventories, tmp_path, change, expected
):
    plan, reports, write, now = inventories
    template = next(scope for scope in plan["scopes"] if scope["id"] == "local")
    for node, name in enumerate(("sender", "receiver"), 1):
        # Transferring an identical payload to another voter changes both
        # the WAL owner and outer ciphertext, even at the same Raft cut.
        fields = dict(change) if name == "receiver" else {}
        group = fields.pop("group", 17)
        row = {
            "ref": "snapshot",
            "format": "raft_snapshot",
            "owner": f"antfly/data-raft/wal/v1/{'ef' * 16}/{group}/{node}",
            "index": 27,
            "term": 2,
            "expected_sha256": f"{node:02x}" * 32,
            "status": "verified_other_key",
            "wrapping_key_id": f"wal-{node}",
            "digest": "ab" * 32,
            "ciphertext_digest": f"{node + 2:02x}" * 32,
            "cipher": "aes256-gcm",
            "size_bytes": 777,
            "transfer_scope": "ba" * 16,
            "payload_key_id": "current",
            "witness_key_id": "witness",
            "primary_key_id": "live",
            "frozen_key_id": "base",
        }
        row.update(fields)
        item = {
            k: row[k]
            for k in ("ref", "format", "owner", "index", "term", "transfer_scope")
        }
        item.update(path=name + ".snap", sha256=row["expected_sha256"])
        raw = json.dumps({"version": 1, "copies": [item]}).encode()
        pin = hashlib.sha256(raw).hexdigest()
        scope = deepcopy(template)
        scope.update(
            id=name,
            report=name + ".json",
            inventory=name + ".inventory",
            inventory_sha256=pin,
        )
        scope["scope"]["directory_envelope_roots"] = []
        (tmp_path / scope["inventory"]).write_bytes(raw)
        plan["scopes"].append(scope)
        reports[name] = dict(
            reports["local"],
            inventory_sha256=pin,
            directory_envelope_coverage=[],
            copies=[row],
        )

    result = evidence.reconcile(write(), lambda: now, dependency_manifest=True)
    if result["status"] == evidence.UNVERIFIED:
        assert "dependency_manifest" not in result
    assert result["status"] == expected
    fleet = result["fleet"]
    if change == {"witness_key_id": None}:
        # Invalid even in isolation, before comparing it with the sender.
        assert fleet["unverified_scopes"] == ["receiver"]
    else:
        assert fleet["unverified_scopes"] == (
            ["sender", "receiver"] if expected == evidence.UNVERIFIED else []
        )
    if expected != evidence.UNVERIFIED:
        scopes = manifest_scopes(result)
        for ordinal, name in enumerate(("sender", "receiver"), 1):
            (resource,) = scopes[name]["resources"]
            roles = {c["role"]: c["key_reference"] for c in resource["components"]}
            assert roles["wal"] == f"wal-{ordinal}"
            assert roles["payload"] == reports[name]["copies"][0]["payload_key_id"]
            assert set(roles) == {"wal", "payload", "witness", "primary", "frozen"}
    if change.get("payload_key_id") == "previous":
        key = next(row for row in fleet["keys"] if row["key"] == "previous")
        assert key["status"] == expected
        assert key["dependencies"] == [
            {"scope_id": "receiver", "ref": "snapshot", "format": "raft_snapshot"}
        ]


@pytest.mark.parametrize("rewrap", [True, False])
@pytest.mark.parametrize("conflict", [None, "swap", "count", "witness", "envelope"])
def test_fleet_reconciles_transfer_ciphers_across_retained_snapshots(rewrap, conflict):
    targets = {"previous"}
    reports = {}
    results = {}
    for node, name in enumerate(("source", "copy"), 1):
        file_id = 1 if conflict == "envelope" else node
        voter = 1 if rewrap else file_id
        checkpoint = dict(
            envelope_cipher="aes256-gcm",
            manifest_cipher="aes256-gcm",
            runs=1,
            aes256_gcm_runs=1,
        )
        transfer = dict(
            payload=dict(cipher="aes256-gcm", envelope_cipher="aes256-gcm"),
            primary=checkpoint,
            frozen=dict(checkpoint, runs=3, aes256_gcm_runs=3),
            witness="aes256-gcm",
        )
        if node == 2:
            if conflict == "swap":
                transfer["primary"], transfer["frozen"] = (
                    transfer["frozen"],
                    transfer["primary"],
                )
            elif conflict == "count":
                checkpoint.update(runs=2, aes256_gcm_runs=2)
            elif conflict == "witness":
                transfer["witness"] = "unsupported"
        row = dict(
            ref="snapshot",
            format="raft_snapshot",
            status="verified_other_key",
            owner=f"antfly/data-raft/wal/v1/{'ab' * 16}/17/{voter}",
            index=27,
            term=2,
            expected_sha256=f"{file_id:02x}" * 32,
            digest="ff" * 32,
            ciphertext_digest=f"{voter + 4:02x}" * 32,
            cipher="aes256-gcm",
            envelope_cipher="aes256-gcm",
            wrapping_key_id=f"wal-{file_id}",
            size_bytes=800 + file_id,
            transfer_scope="bc" * 16,
            payload_key_id="current",
            witness_key_id="current",
            primary_key_id="current",
            frozen_key_id="current",
            transfer_ciphers=transfer,
            cipher_scope_complete=True,
        )
        if node == 2 and conflict in ("witness", "envelope"):
            if conflict == "envelope":
                row["envelope_cipher"] = "unsupported"
            with pytest.raises(ValueError):
                retained_model.local_dependencies(row, True)
            return
        _, suites, complete = retained_model.local_dependencies(row, True)
        assert complete and suites == {"aes256-gcm"}
        reports[name] = (
            {"audit": evidence.LOCAL, "inventory": name},
            {"copies": [row]},
            evidence.FleetEvidence(targets),
        )
        results[name] = {"status": evidence.CLEAR}
    fleet = evidence.fleet_status(targets, reports, results)
    assert fleet["keys"][0]["status"] == (
        evidence.UNVERIFIED if conflict else evidence.CLEAR
    )
    assert set(fleet["unverified_scopes"]) == (
        {"source", "copy"} if conflict else set()
    )


def test_fleet_rejects_outer_only_offline_voter_even_at_a_different_cut():
    targets = {"old-transfer"}
    reports = {}
    results = {}
    for index, name in enumerate(("live", "offline"), 1):
        snapshot = {
            "format": "raft_snapshot",
            "status": "verified_other_key",
            "owner": f"antfly/data-raft/wal/v1/{'ab' * 16}/17/{index}",
            "index": index,
            "term": 1,
            "expected_sha256": f"{index:02x}" * 32,
            "digest": f"{index + 2:02x}" * 32,
            "ciphertext_digest": f"{index + 4:02x}" * 32,
            "cipher": "aes256-gcm",
            "wrapping_key_id": "current",
            "size_bytes": 800,
        }
        if name == "live":
            snapshot.update(
                transfer_scope="ab" * 16,
                payload_key_id="new",
                witness_key_id=None,
                primary_key_id=None,
                frozen_key_id=None,
            )
        reports[name] = (
            {"audit": evidence.LOCAL, "inventory": name},
            {"copies": [snapshot]},
            evidence.FleetEvidence(targets),
        )
        results[name] = {"status": evidence.CLEAR}
    fleet = evidence.fleet_status(targets, reports, results)
    assert fleet["keys"][0]["status"] == evidence.UNVERIFIED
    assert set(fleet["unverified_scopes"]) == {"live", "offline"}


@pytest.mark.parametrize(
    "pins",
    [None, [], "ab" * 16, ["00" * 16], ["AB" * 16], ["ab" * 16] * 2, ["ab" * 15]],
)
def test_fleet_rejects_invalid_raft_transfer_pins(voter_plan, pins):
    plan, _, _, _, publish, now = voter_plan
    scope = next(s for s in plan["scopes"] if s["id"] == "local")
    scope["raft_snapshot_transfer_scopes"] = pins
    with pytest.raises(ValueError):
        evidence.reconcile(publish(), lambda: now)


@pytest.fixture
def lake_cache_plan(backup_plan, tmp_path):
    plan, reports, _, _, _, publish, now = backup_plan

    def add_node(node, digest="71" * 32):
        entry = deepcopy(next(s for s in plan["scopes"] if s["id"] == "local"))
        entry.update(id=node, report=f"{node}.json", inventory=f"{node}.inventory.json")
        entry["scope"] = {"directory_envelope_roots": [], "repository_roots": []}
        item = {"ref": node, "format": "lake_cache_key", "owner": "42" * 32}
        inventory = tmp_path / entry["inventory"]
        copies = [dict(**item, path="/var/cache/lake", sha256=digest)]
        inventory.write_text(json.dumps({"version": 1, "copies": copies}))
        row = dict(
            **item,
            expected_sha256=digest,
            scope="antfly/lake-range-cache/v1",
            revision=1,
            wrapping_key_id="active",
            envelope_cipher="aes256-gcm",
            payload_cipher="aes256-gcm",
            recovery="disposable",
            status="verified_other_key",
        )
        audit = deepcopy(reports["local"])
        audit.update(directory_envelope_coverage=[], copies=[row])
        audit["inventory_sha256"] = entry["inventory_sha256"] = hashlib.sha256(
            inventory.read_bytes()
        ).hexdigest()
        reports[node] = audit
        plan["scopes"].append(entry)
        return row

    def reconcile(**options):
        return evidence.reconcile(publish(), lambda: now, **options)

    return add_node, reconcile


def test_lake_cache_requires_inventory_even_in_legacy_plans(
    lake_cache_plan, backup_plan
):
    add_node, _ = lake_cache_plan
    add_node("cache")
    plan, reports, _, _, _, _, now = backup_plan
    entry = next(s for s in plan["scopes"] if s["id"] == "cache")
    del entry["inventory"]
    start = evidence.timestamp(plan["not_before"])
    with pytest.raises(ValueError, match="pinned inventory"):
        evidence.match_report(entry, reports["cache"], start, now, now, None)


def test_lake_cache_nodes_share_path_but_have_independent_keys(lake_cache_plan):
    add_node, reconcile = lake_cache_plan
    add_node("first")
    second = add_node("second", digest="72" * 32)
    second.update(wrapping_key_id="previous", envelope_cipher="aes256-gcm")
    result = reconcile()
    assert result["status"] == evidence.DEPENDENCY, result
    assert result["fleet"]["backup_recovery"]["copy_count"] == 2
    assert result["fleet"]["backup_recovery"]["s3_archive_count"] == 1
    previous = next(k for k in result["fleet"]["keys"] if k["key"] == "previous")
    assert previous["dependencies"] == [
        {"scope_id": "second", "ref": "second", "format": "lake_cache_key"}
    ]


@pytest.mark.parametrize(
    "change",
    [{"wrapping_key_id": "other"}, {"envelope_cipher": "unsupported"}],
)
def test_lake_cache_identical_markers_require_consistent_evidence(
    lake_cache_plan, change
):
    add_node, reconcile = lake_cache_plan
    add_node("first")
    second = add_node("second")
    assert reconcile()["status"] == evidence.CLEAR
    second.update(change)
    result = reconcile()
    assert result["status"] == evidence.UNVERIFIED
    assert result["fleet"]["unverified_scopes"] == (
        ["second"] if "envelope_cipher" in change else ["first", "second"]
    )


def test_lake_cache_owner_must_match_inventory(lake_cache_plan):
    add_node, reconcile = lake_cache_plan
    row = add_node("first")
    row["owner"] = "43" * 32
    result = reconcile()
    assert result["status"] == evidence.UNVERIFIED
    assert result["fleet"]["unverified_scopes"] == ["first"]


@pytest.mark.parametrize("fmt", ["artifact_root", "pgwire_spool"])
@pytest.mark.parametrize(
    "change",
    [
        dict(namespace="ac" * 32),
        dict(envelope_sha256="ab" * 32),
        dict(data_key_id="artifact-data:v1:" + "ad" * 32),
        dict(wrapping_key_id="other"),
        dict(envelope_cipher="unsupported"),
        dict(object_cipher_counts={"aes256-gcm": 0, "chacha20-poly1305": 1}),
        dict(verified_object_count=0),
    ],
)
def test_retained_artifact_mirrors_agree(inventories, tmp_path, fmt, change):
    plan, reports, write, now = inventories
    scope = next(s for s in plan["scopes"] if s["id"] == "local")
    inventory = tmp_path / scope["inventory"]
    document = json.loads(inventory.read_bytes())
    for ref in ("live", "retained"):
        identity = dict(
            ref=ref, format=fmt, namespace="cb" * 32, envelope_sha256="bc" * 32
        )
        document["copies"].append(dict(**identity, path=ref, sha256="ea" * 32))
        reports["local"]["copies"].append(
            dict(
                **identity,
                expected_sha256="ea" * 32,
                status="verified_other_key",
                wrapping_key_id="active",
                envelope_cipher="aes256-gcm",
                data_key_id="artifact-data:v1:" + "be" * 32,
                object_cipher_counts={"aes256-gcm": 1},
                verified_object_count=1,
                file_count=4,
                logical_bytes=123,
                physical_bytes=900,
            )
        )
    inventory.write_text(json.dumps(document))
    scope["inventory_sha256"] = reports["local"]["inventory_sha256"] = hashlib.sha256(
        inventory.read_bytes()
    ).hexdigest()
    assert evidence.reconcile(write(), lambda: now)["status"] == evidence.CLEAR
    reports["local"]["copies"][-1].update(change)
    result = evidence.reconcile(write(), lambda: now)
    assert result["status"] == evidence.UNVERIFIED
    assert result["fleet"]["unverified_scopes"] == ["local"]


@pytest.fixture
def artifact_plan(snapshot_plan, tmp_path):
    plan, reports, _, publish, now = snapshot_plan
    entry = deepcopy(next(s for s in plan["scopes"] if s["id"] == "local"))
    entry.update(id="roots", report="roots.json", inventory="roots.inventory.json")
    entry["scope"] = dict(directory_envelope_roots=[], repository_roots=[])
    audit = deepcopy(reports["local"])
    audit.update(directory_envelope_coverage=[], copies=[])
    items, rows = [], []
    for ref, fmt, tag in [
        ("lake", "artifact_root", "ab"),
        ("mirror", "artifact_root", "ab"),
        ("cdc", "pgwire_spool", "bd"),
    ]:
        item = dict(
            ref=ref, format=fmt, namespace=tag * 32, envelope_sha256="12" + tag * 31
        )
        digest = "34" + tag * 31
        items.append(dict(**item, path=ref, sha256=digest))
        proof = dict(
            wrapping_key_id="previous",
            envelope_cipher="aes256-gcm",
            data_key_id="artifact-data:v1:" + tag * 32,
            object_cipher_counts={"aes256-gcm": 1},
            verified_object_count=1,
            file_count=4,
            logical_bytes=123,
            physical_bytes=900,
        )
        audit["copies"].append(
            dict(**item, **proof, expected_sha256=digest, status="verified_other_key")
        )
        rows.append(
            dict(
                scope_id="roots",
                ref=ref,
                recovered_at=audit["completed_at"],
                verification=dict(
                    **proof,
                    format=fmt,
                    namespace=item["namespace"],
                    envelope_sha256=item["envelope_sha256"],
                    sha256=digest,
                ),
            )
        )
    inventory = tmp_path / entry["inventory"]
    inventory.write_text(json.dumps(dict(version=1, copies=items)))
    digest = hashlib.sha256(inventory.read_bytes()).hexdigest()
    audit["inventory_sha256"] = entry["inventory_sha256"] = digest
    for row in rows:
        row["inventory_sha256"] = digest
    reports["roots"] = audit
    plan["scopes"].append(entry)
    path = tmp_path / "roots.drill.json"
    report = dict(version=1, recovery_identity="drill", copies=rows)
    plan.update(
        version=7, artifact_recovery=dict(path=path.name, recovery_identity="drill")
    )

    def write():
        path.write_text(json.dumps(report))
        plan["artifact_recovery"]["sha256"] = hashlib.sha256(
            path.read_bytes()
        ).hexdigest()
        return publish()

    return plan, report, write, now


def test_artifact_recovery_preserves_every_dependency(artifact_plan):
    plan, report, write, now = artifact_plan
    report["copies"].reverse()
    for version in (7, 6):
        plan["version"] = version
        result = evidence.reconcile(write(), lambda: now)
        assert result["status"] == evidence.DEPENDENCY, result
        fleet = result["fleet"]
        assert fleet["artifact_recovery"]["copy_count"] == 3
        previous = next(k for k in fleet["keys"] if k["key"] == "previous")
        assert {
            row["ref"] for row in previous["dependencies"] if row["scope_id"] == "roots"
        } == {"lake", "mirror", "cdc"}


@pytest.mark.parametrize(
    "change",
    [
        lambda r: r.update(recovery_identity="writer"),
        lambda r: r["copies"].pop(),
        lambda r: r["copies"][1].update(ref="lake"),
        lambda r: r["copies"][0].update(scope_id="local"),
        lambda r: r["copies"][0].update(inventory_sha256="ee" * 32),
        lambda r: r["copies"][0].update(recovered_at="2001-01-01T00:00:00Z"),
        lambda r: r["copies"][0].update(recovered_at="2099-01-01T00:00:00Z"),
        lambda r: r["copies"][0]["verification"].update(verified_object_count=True),
        lambda r: r["copies"][0]["verification"].update(wrapping_key_id="new"),
        lambda r: r["copies"][0]["verification"].update(sha256="ef" * 32),
        lambda r: r["copies"][0]["verification"].update(namespace="fa" * 32),
        lambda r: r["copies"][0]["verification"].update(envelope_sha256="fb" * 32),
        lambda r: r["copies"][0]["verification"].update(envelope_cipher="unsupported"),
        lambda r: r["copies"][0]["verification"].update(format="pgwire_spool"),
        lambda r: r["copies"][0]["verification"].update(
            data_key_id="artifact-data:v1:" + "fe" * 32
        ),
        lambda r: r["copies"][0]["verification"].pop("data_key_id"),
        lambda r: r["copies"][0]["verification"].update(
            object_cipher_counts={"aes256-gcm": 0, "chacha20-poly1305": 1}
        ),
    ],
)
def test_artifact_recovery_gaps_block_all_keys(artifact_plan, change):
    _, report, write, now = artifact_plan
    change(report)
    result = evidence.reconcile(write(), lambda: now, dependency_manifest=True)
    assert "dependency_manifest" not in result
    assert result["status"] == evidence.UNVERIFIED
    fleet = result["fleet"]
    assert fleet["artifact_recovery"]["status"] == evidence.UNVERIFIED
    assert all(row["status"] == evidence.UNVERIFIED for row in fleet["keys"])
    previous = next(k for k in fleet["keys"] if k["key"] == "previous")
    assert any(row["scope_id"] == "roots" for row in previous["dependencies"])


def test_artifact_recovery_pin_required(artifact_plan):
    plan, _, write, now = artifact_plan
    path = write()
    (path.parent / plan["artifact_recovery"]["path"]).write_text("{}")
    result = evidence.reconcile(path, lambda: now)
    assert result["fleet"]["artifact_recovery"]["status"] == evidence.UNVERIFIED
    document = json.loads(path.read_bytes())
    del document["artifact_recovery"]
    path.write_text(json.dumps(document))
    with pytest.raises(ValueError):
        evidence.reconcile(path, lambda: now)


def test_artifact_recovery_can_clear_unrelated_keys(artifact_plan):
    _, report, write, now = artifact_plan
    for row in report["copies"]:
        row["verification"]["wrapping_key_id"] = "current"
    path = write()
    audit = path.parent / "roots.json"
    evidence_rows = json.loads(audit.read_bytes())
    for copy in evidence_rows["copies"]:
        copy["wrapping_key_id"] = "current"
    audit.write_text(json.dumps(evidence_rows))
    result = evidence.reconcile(path, lambda: now)
    assert result["status"] == evidence.CLEAR
    assert result["fleet"]["artifact_recovery"]["status"] == "verified"


def test_artifact_recovery_requires_an_actual_root(snapshot_plan, tmp_path):
    plan, _, _, write, now = snapshot_plan
    path = tmp_path / "empty-drill.json"
    path.write_text(json.dumps(dict(version=1, recovery_identity="drill", copies=[])))
    plan.update(
        version=7,
        artifact_recovery=dict(
            path=path.name,
            recovery_identity="drill",
            sha256=hashlib.sha256(path.read_bytes()).hexdigest(),
        ),
    )
    result = evidence.reconcile(write(), lambda: now)
    assert result["fleet"]["artifact_recovery"]["status"] == evidence.UNVERIFIED


def test_mixed_rollouts_cannot_establish_one_cluster_recovery(voter_plan):
    plan, _, voters, _, publish, now = voter_plan
    plan["voter_recovery"]["roster"][0]["rollout"] = voters[0]["rollout"] = "stale"
    outcome = evidence.reconcile(publish(), lambda: now)
    assert outcome["status"] == evidence.UNVERIFIED
    assert "mixed rollout" in outcome["fleet"]["voter_recovery"]["reason"]


@pytest.fixture
def rolling_plan(voter_plan, tmp_path):
    # Exercise voter-only plans with an audited empty prefix. A retained
    # generation requires its own drill, even if it is soft-deleted.
    plan, reports, document, reconcile = make_rolling_plan(voter_plan, "gcs")
    entry = next(scope for scope in plan["scopes"] if scope["id"] == "gcs")
    inventory = tmp_path / entry["inventory"]
    raw = json.dumps({"version": 1, **entry["scope"], "copies": []}).encode()
    inventory.write_bytes(raw)
    reports["gcs"]["copies"] = []
    entry["inventory_sha256"] = reports["gcs"]["inventory_sha256"] = hashlib.sha256(
        raw
    ).hexdigest()
    return plan, reports, document, reconcile


def make_rolling_plan(voter_plan, cloud=None):
    plan, reports, voters, _, publish, now = voter_plan
    if cloud is not None:
        plan["scopes"] = [
            scope for scope in plan["scopes"] if scope["id"] in ("local", cloud)
        ]
        if cloud == "local":
            plan["voter_recovery"].pop("volume_uses", None)
    plan["fleet_retiring_keys"] = sorted(
        {key for scope in plan["scopes"] for key in scope["retiring_keys"]}
    )
    membership = "ab" * 32
    ids = [row["voter"] for row in voters]
    pin = dict(
        membership_sha256=membership,
        order=list(ids),
        groups={"group-1": dict(voters=list(ids), quorum=len(ids) // 2 + 1)},
    )
    plan["voter_recovery"]["rolling"] = {"cluster-1": pin}

    def ago(seconds):
        return (now - timedelta(seconds=seconds)).strftime("%Y-%m-%dT%H:%M:%SZ")

    for i, row in enumerate(voters):
        row["restart"] = dict(
            started_at=ago(45 - 10 * i),
            membership_sha256=membership,
            available_keys=["new"],
            ready_before=list(ids),
            ready_during=[v for v in ids if v != row["voter"]],
            ready_after=list(ids),
        )
        row["recovered_at"] = ago(40 - 10 * i)
    final = dict(
        rollout="rotation-7",
        membership_sha256=membership,
        verified_at=ago(10),
        ready=list(ids),
        local_reads=list(ids),
    )
    document = dict(version=2, voters=voters, final={"cluster-1": final})
    bind_rolling_processes(plan, document)
    pin["keyrings"] = {v: ["new"] for v in ids}
    final["live_inputs"] = {
        row["voter"]: dict(stores=deepcopy(row["stores"]), available_keys=["new"])
        for row in voters
    }

    def reconcile(**options):
        return evidence.reconcile(publish(document), lambda: now, **options)

    return plan, reports, document, reconcile


@pytest.mark.parametrize(
    "fault",
    [
        "empty_rollout",
        "old_report",
        "stale",
        "order",
        "overlap",
        "zero_duration",
        "membership",
        "quorum",
        "no_margin",
        "member_missing",
        "extra_group_member",
        "old_key",
        "old_kms_version",
        "possible_alias",
        "missing_key",
        "missing_before",
        "outage_includes_target",
        "lost_majority",
        "missing_after",
        "early_final",
        "wrong_final_membership",
        "wrong_rollout",
        "missing_final_read",
        "missing_final_voter",
        "duplicate_final",
        "missing_final",
    ],
)
def test_rolling_rotation_rejects_incomplete_or_inconsistent_evidence(
    rolling_plan, fault
):
    plan, reports, document, reconcile = rolling_plan
    pin = plan["voter_recovery"]["rolling"]["cluster-1"]
    group = pin["groups"]["group-1"]
    final = document["final"]["cluster-1"]
    first, second, third = document["voters"]
    restart = first["restart"]
    kms = reports["gcs"]["retiring_keys"][0]
    if fault == "empty_rollout":
        plan["voter_recovery"]["rolling"] = {}
    elif fault == "old_report":
        document.update(version=1)
        del document["final"]
        for row in document["voters"]:
            del row["restart"]
    elif fault == "stale":
        restart["started_at"] = plan["not_before"]
    elif fault == "order":
        pin["order"].reverse()
    elif fault == "overlap":
        second["restart"]["started_at"] = first["recovered_at"]
    elif fault == "zero_duration":
        restart["started_at"] = first["recovered_at"]
    elif fault == "membership":
        restart["membership_sha256"] = "ff" * 32
    elif fault == "quorum":
        group["quorum"] = True
    elif fault == "no_margin":
        group["quorum"] = 3
    elif fault == "member_missing":
        pin["order"].pop()
    elif fault == "extra_group_member":
        group["voters"].append("4")
        group["quorum"] = 3
    elif fault == "old_key":
        restart["available_keys"].append("old")
    elif fault == "old_kms_version":
        restart["available_keys"].append(kms + "/cryptoKeyVersions/1")
    elif fault == "possible_alias":
        restart["available_keys"].append(kms.replace("/123/", "/tenant/"))
    elif fault == "missing_key":
        restart["available_keys"].clear()
    elif fault == "missing_before":
        restart["ready_before"].pop()
    elif fault == "outage_includes_target":
        restart["ready_during"].append("1")
    elif fault == "lost_majority":
        restart["ready_during"].pop()
    elif fault == "missing_after":
        restart["ready_after"].pop()
    elif fault == "early_final":
        final["verified_at"] = third["recovered_at"]
    elif fault == "wrong_final_membership":
        final["membership_sha256"] = "ff" * 32
    elif fault == "wrong_rollout":
        final["rollout"] = "old"
    elif fault == "missing_final_read":
        final["local_reads"].pop()
    elif fault == "missing_final_voter":
        final["ready"].pop()
    elif fault == "duplicate_final":
        final["ready"].append("2")
    else:
        del document["final"]["cluster-1"]
    if fault != "missing_final":
        progress = reconcile(rotation_progress=True)
        assert progress["status"] == evidence.UNVERIFIED
        assert "clusters" not in progress
    result = reconcile()
    assert (
        result["status"]
        == result["fleet"]["voter_recovery"]["status"]
        == evidence.UNVERIFIED
    )
    assert all(row["status"] == evidence.UNVERIFIED for row in result["fleet"]["keys"])


def assert_missing_rolling_drill(reconcile, name):
    result = reconcile(dependency_manifest=True)
    assert result["status"] == evidence.UNVERIFIED, result
    assert name in result["fleet"]["voter_recovery"]["reason"]
    assert all(row["status"] == evidence.UNVERIFIED for row in result["fleet"]["keys"])
    assert "dependency_manifest" not in result
    progress = reconcile(rotation_progress=True)
    assert progress["status"] == evidence.UNVERIFIED, progress
    assert "clusters" not in progress
    assert any(name in row["reason"] for row in progress["failures"])


@pytest.mark.parametrize(
    "scope,required",
    [
        ("gcs", "backup_recovery"),
        ("s3", "backup_recovery"),
        ("ebs", "snapshot_recovery"),
        ("vaults", "snapshot_recovery"),
    ],
)
def test_rolling_plan_requires_retained_cloud_drills(voter_plan, scope, required):
    _, _, _, reconcile = make_rolling_plan(voter_plan, scope)
    assert_missing_rolling_drill(reconcile, required)


def test_rolling_plan_requires_retained_local_drill(voter_plan, backup_plan):
    plan, _, _, reconcile = make_rolling_plan(voter_plan, "local")
    plan["version"] = 4
    del plan["backup_recovery"]
    assert_missing_rolling_drill(reconcile, "backup_recovery")


def test_rolling_empty_tenant_root_needs_no_restore(rolling_plan, tmp_path):
    plan, _, _, reconcile = rolling_plan
    scope = next(s for s in plan["scopes"] if s["id"] == "local")
    scope.update(tenant_backup_roots=["retained"], tenant_backups=[])
    (tmp_path / "retained").mkdir()
    assert reconcile(dependency_manifest=True)["status"] == evidence.CLEAR
    assert reconcile(rotation_progress=True)["status"] == evidence.PROGRESS


def test_local_recovery_formats_match_manifest():
    copies = [
        dict(format=fmt, status="verified_other_key")
        for fmt in (*evidence.BACKUP_FORMATS, *evidence.ARTIFACT_ROOTS, "directory_key")
    ]
    checks = {
        copy["format"]: kind
        for kind, copy in evidence.local_recovery_units({}, {"copies": copies})
    }
    assert checks == {
        **dict.fromkeys(evidence.BACKUP_FORMATS, "backup_recovery"),
        **dict.fromkeys(evidence.ARTIFACT_ROOTS, "artifact_recovery"),
        "directory_key": "voter_recovery",
    }


@pytest.mark.parametrize("segment", [False, True])
def test_rolling_tenant_only_backup_requires_drill(rolling_plan, tmp_path, segment):
    plan, reports, _, reconcile = rolling_plan
    pin = add_tenant_backup(plan, tmp_path, segment=segment)
    assert_missing_rolling_drill(reconcile, "backup_recovery")
    checkpoint = tmp_path / "progress.json"
    blocked = reconcile(rotation_progress=True, checkpoint_out=checkpoint)
    assert blocked["status"] == evidence.UNVERIFIED
    assert not checkpoint.exists()

    report = reports["local"]
    receipt = dict(
        scope_id="local",
        source={"ref": pin["ref"]},
        inventory_sha256=report["inventory_sha256"],
        sha256=pin["sha256"],
        recovered_at=report["completed_at"],
        restored=True,
        cold_reopen=True,
        data_verified=True,
    )
    probes, receipt["tenant_restore"] = tenant_drill(tmp_path, pin)
    path = tmp_path / "tenant-recovery.json"
    plan["version"] = 5

    def publish(version, rows):
        raw = json.dumps(
            dict(version=version, recovery_identity="operator", copies=rows)
        ).encode()
        path.write_bytes(raw)
        plan["backup_recovery"] = dict(
            path=path.name,
            tenant_probes=probes,
            recovery_identity="operator",
            sha256=hashlib.sha256(raw).hexdigest(),
        )

    for version, rows in (
        (1, [receipt]),
        (2, []),
        (2, [dict(receipt, sha256="ff" * 32)]),
    ):
        publish(version, rows)
        result = reconcile(dependency_manifest=True)
        assert result["status"] == evidence.UNVERIFIED
        assert result["fleet"]["backup_recovery"]["status"] == evidence.UNVERIFIED
        assert "dependency_manifest" not in result
        assert reconcile(rotation_progress=True)["status"] == evidence.UNVERIFIED

    publish(2, [receipt])
    result = reconcile(dependency_manifest=True)
    assert result["status"] == evidence.CLEAR, result
    assert result["fleet"]["backup_recovery"]["copy_count"] == 1
    local = manifest_scopes(result)["local"]
    tenant = next(
        row for row in local["resources"] if row["resource"].get("ref") == pin["ref"]
    )
    assert (
        tenant["backup_recovery"]["report_sha256"] == plan["backup_recovery"]["sha256"]
    )
    progress = reconcile(rotation_progress=True, checkpoint_out=checkpoint)
    assert progress["status"] == evidence.PROGRESS
    assert reconcile(resume_from=checkpoint)["status"] == evidence.CLEAR


def _live_compute_volumes(plan, reports):
    report = reports["compute"]
    plan["voter_recovery"]["volume_uses"] = [
        dict(
            scope_id="compute",
            source=dict(
                project=report["project"], resource=disk["resource"], id=disk["id"]
            ),
            use="live",
            local_scope_id="local",
            stores=["live-" + disk["id"]],
        )
        for disk in report["copies"]
        if "/disks/" in disk["resource"]
    ]


def test_rolling_compute_requires_drill_or_live_voter_store(voter_plan, compute_plan):
    _, reports, _, inventory, publish, _ = compute_plan
    plan, _, _, reconcile = make_rolling_plan(voter_plan, "compute")
    publish()
    assert_missing_rolling_drill(reconcile, "snapshot_recovery")
    del inventory["copies"][2:], reports["compute"]["copies"][2:]
    publish()
    assert_missing_rolling_drill(reconcile, "volume_uses")
    _live_compute_volumes(plan, reports)
    result = reconcile()
    assert result["status"] == evidence.CLEAR, result
    retained = plan["voter_recovery"]["volume_uses"][1]
    del retained["stores"]
    retained["use"] = "retained"
    assert_missing_rolling_drill(reconcile, "snapshot_recovery")


def test_rolling_compute_disks_require_fresh_voter_recovery(voter_plan, compute_plan):
    _, reports, _, inventory, publish, _ = compute_plan
    plan, _, document, reconcile = make_rolling_plan(voter_plan, "compute")
    del inventory["copies"][2:], reports["compute"]["copies"][2:]
    _live_compute_volumes(plan, reports)
    # The disk audit postdates the first store's successful cold read.
    # Later recoveries on different voters cannot stand in for that read.
    reports["compute"]["completed_at"] = document["voters"][1]["recovered_at"]
    publish()
    assert_missing_rolling_drill(reconcile, "predates its volume audit")
    reports["compute"]["completed_at"] = document["voters"][0]["recovered_at"]
    publish()
    assert reconcile()["status"] == evidence.CLEAR


def test_rolling_compute_requires_snapshot_coverage_for_each_regional_disk(
    voter_plan, compute_plan, tmp_path
):
    _, reports, entry, inventory, publish, _ = compute_plan
    plan, _, _, reconcile = make_rolling_plan(voter_plan, "compute")
    del inventory["copies"][2:], reports["compute"]["copies"][2:]
    _live_compute_volumes(plan, reports)
    output = tmp_path / "progress"

    def approve(regions):
        completed = ["global", *regions]
        entry["scope"]["completed_snapshot_scopes"] = completed
        reports["compute"]["completed_snapshot_scopes"] = completed
        publish()

    # Both the approval and the audit lost the disk's region. A different
    # region's empty listing cannot establish that no snapshots were retained.
    approve(["regions/us-east1"])
    result = reconcile(dependency_manifest=True)
    assert result["status"] == evidence.UNVERIFIED
    assert result["fleet"]["unverified_scopes"] == ["compute"]
    assert "dependency_manifest" not in result
    progress = reconcile(rotation_progress=True, checkpoint_out=output)
    assert progress["status"] == evidence.UNVERIFIED
    assert "clusters" not in progress and not output.exists()

    approve(["regions/us-east1", "regions/us-west1"])
    assert (
        reconcile(rotation_progress=True, checkpoint_out=output)["status"]
        == evidence.PROGRESS
    )
    assert (
        reconcile(resume_from=output, dependency_manifest=True)["status"]
        == evidence.CLEAR
    )
    first, second = plan["voter_recovery"]["volume_uses"]
    first["stores"], second["stores"] = second["stores"], first["stores"]
    with pytest.raises(ValueError, match="rotation plan, audit or checkpoint changed"):
        reconcile(resume_from=output, rotation_progress=True)
    with pytest.raises(ValueError, match="matching completed checkpoint"):
        reconcile(resume_from=output)


def local_rolling_summary(summary, version):
    summary["version"] = version
    if version == 2:
        for index, row in enumerate(summary["copies"], start=1):
            row["lite_scan"] = {
                "file_id": f"{index:032x}",
                "sha256": f"{index:064x}",
                "documents": 3,
                "cipher": "aes256-gcm",
                "envelope_cipher": "aes256-gcm",
                "wrapping_key_id": "temporary",
            }


def test_rolling_artifact_roots_require_drill_even_with_voter_receipts(
    voter_plan, artifact_plan, backup_plan
):
    _, _, publish, _ = artifact_plan
    _, _, _, summary, _, _, _ = backup_plan
    plan, _, _, reconcile = make_rolling_plan(voter_plan, "roots")
    plan["version"] = 5
    plan["voter_recovery"]["retained_directories"] = {"local": ["generation"]}
    local_rolling_summary(summary, 2)
    publish()
    del plan["snapshot_recovery"]
    verified = reconcile()
    assert verified["status"] == evidence.CLEAR, verified
    del plan["artifact_recovery"]
    assert_missing_rolling_drill(reconcile, "artifact_recovery")


@pytest.mark.parametrize("version", [1, 2])
def test_rolling_local_backup_recovery_requires_detailed_receipts(
    voter_plan, backup_plan, version
):
    plan, _, _, summary, _, publish, _ = backup_plan
    _, _, _, reconcile = make_rolling_plan(voter_plan, "local")
    local_rolling_summary(summary, version)
    # Neither plan explicitly pins a schema. The rolling policy sets the floor.
    assert "report_version" not in plan["backup_recovery"]
    publish()
    result = reconcile(dependency_manifest=True)
    progress = reconcile(rotation_progress=True)
    if version == 1:
        assert result["status"] == evidence.UNVERIFIED, result
        assert "version 2" in result["fleet"]["backup_recovery"]["reason"]
        assert "dependency_manifest" not in result
        assert progress["status"] == evidence.UNVERIFIED
        assert "clusters" not in progress
    else:
        assert result["status"] == evidence.CLEAR, result
        assert result["fleet"]["backup_recovery"]["copy_count"] == 2
        assert progress["status"] == evidence.PROGRESS, progress


def test_rolling_recovery_keeps_old_cloud_kms_versions_in_retirement_inventory(
    rolling_plan,
):
    plan, reports, document, reconcile = rolling_plan
    document["voters"].reverse()  # Chronology comes from timestamps, not report order.
    result = reconcile()
    assert result["status"] == evidence.CLEAR
    assert result["fleet"]["voter_recovery"]["rolling"] == {
        "cluster_count": 1,
        "group_count": 1,
    }
    kms = reports["gcs"]["retiring_keys"][0]
    retained = reports["local"]["copies"][0]
    retained["wrapping_key_id"] = kms + "/cryptoKeyVersions/3"
    result = reconcile()
    assert result["status"] == evidence.DEPENDENCY
    key = next(k for k in result["fleet"]["keys"] if k["key"] == kms)
    assert key["dependencies"] == [
        dict(scope_id="local", ref="generation", format="directory_key")
    ]
    retained["wrapping_key_id"] = kms.replace("/123/", "/tenant/")
    assert reconcile()["status"] == evidence.UNVERIFIED


def live_gcs_generation(plan, reports, tmp_path, *, size):
    entry = next(scope for scope in plan["scopes"] if scope["audit"] == evidence.GCS)
    audit = reports["gcs"]
    audit.update(bucket_created_at="2025-04-10T00:00:00Z", bucket_metageneration="17")
    source = audit["copies"][0]
    del source["restore_token"]
    source["state"] = "live"
    inventory = tmp_path / entry["inventory"]
    inventory.write_text(
        json.dumps(
            dict(
                version=1,
                **entry["scope"],
                copies=[
                    dict(
                        name=source["name"],
                        generation=source["generation"],
                        state="live",
                    )
                ],
            )
        )
    )
    audit["inventory_sha256"] = entry["inventory_sha256"] = hashlib.sha256(
        inventory.read_bytes()
    ).hexdigest()
    source.update(
        size_bytes=size,
        metageneration="2",
        kms_key_name=audit["retiring_keys"][0] + "-new/cryptoKeyVersions/1",
    )
    return entry, audit, source


def pin_gcs_recovery(
    tmp_path, entry, audit, source, archive, lite_restore=None, *, managed=None
):
    receipt = tmp_path / "gcs-recovery.json"
    if managed is None:
        payload = dict(lite_restore=lite_restore)
        checks = dict(lite_probe_sha256=lite_restore["lite_probe_sha256"])
    else:
        payload = dict(managed_restore=managed)
        checks = dict(
            tables=[row["table"] for row in managed["tables"]],
            ordinary_tables=managed["ordinary_tables"],
            managed_checks_sha256=managed["checks_sha256"],
            probe_count=managed["verified_probe_count"],
        )
    restore = dict(
        audit="gcs-restore",
        status="verified",
        credential_source="google_application_default",
        started_at=audit["completed_at"],
        completed_at=audit["completed_at"],
        **{
            key: audit[key]
            for key in (
                "project_number",
                "bucket",
                "bucket_created_at",
                "bucket_metageneration",
            )
        },
        object=source["name"],
        generation=source["generation"],
        state=source["state"],
        metageneration=source["metageneration"],
        kms_key_name=source["kms_key_name"],
        archive=archive,
        **payload,
    )
    receipt.write_text(json.dumps(restore))
    entry["archive_recoveries"] = [
        dict(
            name=source["name"],
            generation=source["generation"],
            archive_size=archive["size_bytes"],
            archive_sha256=archive["sha256"],
            **checks,
            report=receipt.name,
            report_sha256=hashlib.sha256(receipt.read_bytes()).hexdigest(),
        )
    ]
    return receipt, restore


def pin_gcs_lite_recovery(tmp_path, entry, audit, source):
    return pin_gcs_recovery(
        tmp_path,
        entry,
        audit,
        source,
        archive=dict(
            size_bytes=512,
            sha256="df" * 32,
            cipher="aes256-gcm",
            envelope_cipher="aes256-gcm",
            stream_id="df" * 16,
            wrapping_key_id="transport",
            payload_format="embedded",
        ),
        lite_restore=dict(
            file_key_required=True,
            lite_probe_sha256="cf" * 32,
            file_protection=dict(
                documents=10,
                file_id="cd" * 16,
                sha256="cd" * 32,
                wrapping_key_id="destination",
                cipher="aes256-gcm",
                envelope_cipher="aes256-gcm",
            ),
        ),
    )


@pytest.mark.parametrize(
    "change",
    [
        {"incomplete_reasons": ["provider_confirmation_failed"]},
        {"restore_token": "soft-deleted-copy"},
        {"credential_source": "unknown"},
        {"media_request": None},
    ],
)
def test_gcs_restore_rejects_conflicting_generation_evidence(
    inventories, tmp_path, change
):
    plan, reports, write, now = inventories
    entry, audit, source = live_gcs_generation(plan, reports, tmp_path, size=512)
    path, restore = pin_gcs_lite_recovery(tmp_path, entry, audit, source)
    assert evidence.reconcile(write(), lambda: now)["status"] == evidence.CLEAR
    restore.update(change)
    path.write_text(json.dumps(restore))
    entry["archive_recoveries"][0]["report_sha256"] = hashlib.sha256(
        path.read_bytes()
    ).hexdigest()
    report = evidence.reconcile(write(), lambda: now, dependency_manifest=True)
    assert report["status"] == evidence.UNVERIFIED
    assert report["fleet"]["unverified_scopes"] == ["gcs"]
    assert "dependency_manifest" not in report
    scope = next(row for row in report["scopes"] if row["id"] == "gcs")
    assert scope["archive_recovery_count"] == 0


@pytest.mark.parametrize(
    "fault",
    [
        None,
        "offline",
        "kind",
        "deployment",
        "run",
        "request",
        "resource",
        "endpoint",
        "unrequested",
        "duplicate_generation",
        "extra_generation",
        "before_audit",
        "after_restore",
        "outside",
        "late",
        "stale",
        "plan_digest",
        "evidence_digest",
        "replacement",
        "expiry",
    ],
)
def test_gcs_fleet_matches_actual_download_to_deployed_route(
    inventories, tmp_path, monkeypatch, fault
):
    from test_verify_gcs_backup_recovery import (
        gcs_transport_documents,
        pin_gcs_transport,
    )

    plan, reports, write, now = inventories
    entry, audit, source = live_gcs_generation(plan, reports, tmp_path, size=512)
    plan.update(scopes=[entry], fleet_retiring_keys=entry["retiring_keys"])
    receipt, restore = pin_gcs_lite_recovery(tmp_path, entry, audit, source)
    when = restore["started_at"]
    scope = dict(deployment="gke-fixture", run_id="run-42")
    media = dict(
        **scope,
        started_at=when,
        completed_at=when,
        request_id_sha256=hashlib.sha256(b"media-42").hexdigest(),
    )
    restore.update(environment="gcs", media_request=media)
    authority = "storage.googleapis.com:443"
    resource = "gs://test/cold/one#12"
    if fault == "resource":
        resource = "gs://test/cold/one#13"
    if fault == "endpoint":
        authority = "localhost:8443"
    inventory, events = gcs_transport_documents(
        scope, when, authority, resource, "media-42"
    )
    (row,) = events["hops"]
    pins = entry["recovery_transport"] = dict(scope)
    if fault == "offline":
        del restore["media_request"]
    elif fault == "kind":
        restore["environment"] = "kind"
    elif fault == "deployment":
        pins["deployment"] = "another-deployment"
    elif fault == "run":
        media["run_id"] = "old-run"
    elif fault == "request":
        media["request_id_sha256"] = hashlib.sha256(b"other-request").hexdigest()
    elif fault == "unrequested":
        del inventory["required_service_probes"]
    elif fault in ("duplicate_generation", "extra_generation"):
        other = dict(inventory["hops"][0]["client_request"])
        if fault == "extra_generation":
            other["resource_sha256"] = hashlib.sha256(
                b"gs://test/cold/one#13"
            ).hexdigest()
        second = dict(id="gcs-2", probe_id="copy-2")
        inventory["required_service_probes"].append("copy-2")
        inventory["hops"].append(
            dict(
                inventory["hops"][0],
                **second,
                client_request=other,
                server_request=other,
            )
        )
        paired = dict(row["client_request"], **other, request_id="media-43")
        events["hops"].append(
            dict(
                row,
                **second,
                connection_id="connection-2",
                client_request=paired,
                server_request=paired,
            )
        )
    elif fault == "before_audit":
        restore["started_at"] = plan["not_before"]
    elif fault == "after_restore":
        media["completed_at"] = now.strftime("%Y-%m-%dT%H:%M:%SZ")
    elif fault == "outside":
        media["started_at"] = audit["bucket_created_at"]
    elif fault == "late":
        row["server_request"]["observed_at"] = now.strftime("%Y-%m-%dT%H:%M:%SZ")
    elif fault == "stale":
        inventory["max_age_seconds"] = 59
    receipt.write_text(json.dumps(restore))
    entry["archive_recoveries"][0]["report_sha256"] = hashlib.sha256(
        receipt.read_bytes()
    ).hexdigest()
    pin_gcs_transport(tmp_path, pins, inventory, events)
    if fault in ("plan_digest", "evidence_digest"):
        path = tmp_path / pins[fault.removesuffix("_digest")]
        path.write_bytes(path.read_bytes() + b" ")
    if fault == "replacement":

        def replace():
            path = tmp_path / pins["evidence"]
            other = tmp_path / "other"
            other.write_bytes(path.read_bytes())
            other.replace(path)

        change_during_first_scope(monkeypatch, replace)
    if fault == "expiry":
        check = evidence.gcs_transport.verify

        def expire(*args):
            nonlocal now
            result = check(*args)
            now += timedelta(seconds=1)
            return result

        monkeypatch.setattr(evidence.gcs_transport, "verify", expire)
        with pytest.raises(ValueError, match="transport evidence expired"):
            evidence.reconcile(write(), lambda: now)
        return
    result = evidence.reconcile(write(), lambda: now, dependency_manifest=True)
    (status,) = result["scopes"]
    if fault:
        assert result["status"] == evidence.UNVERIFIED, result
        assert "recovery_transport" not in status
        assert "dependency_manifest" not in result
    else:
        assert result["status"] == evidence.CLEAR, result
        verified = status["recovery_transport"]
        assert verified["deployment"] == scope["deployment"]
        assert verified["run_id"] == scope["run_id"]
        assert verified["matched_generations"] == 1
        assert verified["evidence_sha256"] == pins["evidence_sha256"]
        assert verified["inventory_sha256"] == entry["inventory_sha256"]
        assert verified["audit_sha256"] == status["report_sha256"]
        (job,) = verified["recoveries"]
        assert job["operation"] == "storage.objects.get"
        assert job["resource_sha256"] == hashlib.sha256(resource.encode()).hexdigest()
        assert job["principal_sha256"] == row["client_request"]["principal_sha256"]
        assert job["request_id_sha256"] == media["request_id_sha256"]
        assert job["archive_sha256"] == restore["archive"]["sha256"]
        assert job["size_bytes"] == source["size_bytes"]
        assert job["report_sha256"] == entry["archive_recoveries"][0]["report_sha256"]
        assert "media-42" not in json.dumps(result)
        assert manifest_scopes(result)["gcs"][
            "recovery_transport_sha256"
        ] == canonical_json_sha256(verified)


@pytest.mark.parametrize(
    "case",
    [
        "overlap",
        "distinct",
        "rotated_principal",
        "overlap_without_route",
        "changed_generation_without_route",
        "changed_generation",
        "changed_listing",
        "changed_principal",
        "changed_deployment",
        "changed_run",
        "changed_route",
        "changed_report",
        "changed_session_group",
        "changed_session_client",
        "changed_session_alpn",
    ],
)
def test_gcs_fleet_binds_download_across_transport_plans(inventories, tmp_path, case):
    from test_verify_gcs_backup_recovery import (
        gcs_transport_documents,
        pin_gcs_transport,
    )

    plan, reports, write, now = inventories
    entry, audit, source = live_gcs_generation(plan, reports, tmp_path, size=512)
    other = deepcopy(entry)
    other.update(id="other", report="other.json", inventory="other.inventory")
    plan.update(scopes=[entry, other], fleet_retiring_keys=entry["retiring_keys"])
    duplicate = reports["other"] = deepcopy(audit)
    # Independent GETs on a shared TLS session have different request IDs,
    # generations and reports. Only the connection observations overlap.
    distinct = case in ("distinct", "changed_listing") or case.startswith(
        "changed_session_"
    )
    same_object = not distinct and not case.startswith("changed_generation")
    other["scope"]["prefix"] = duplicate["prefix"] = "" if same_object else "warm/"
    if not same_object:
        duplicate["copies"][0].update(name="warm/one", generation="13")
    if case == "changed_listing":
        # Both GETs verify independently. The broader inventory omitted
        # the retained generation seen in the nested prefix.
        other["scope"]["prefix"] = duplicate["prefix"] = ""
    # A new GET can use a separately approved recovery workload.
    second_read = distinct or case == "rotated_principal"
    item = duplicate["copies"][0]
    inventory = tmp_path / other["inventory"]
    inventory.write_text(
        json.dumps(
            dict(
                version=1,
                **other["scope"],
                copies=[{k: item[k] for k in ("name", "generation", "state")}],
            )
        )
    )
    duplicate["inventory_sha256"] = other["inventory_sha256"] = hashlib.sha256(
        inventory.read_bytes()
    ).hexdigest()
    for scope, report, copy, request in (
        (entry, audit, source, "media-42"),
        (other, duplicate, item, "media-43" if second_read else "media-42"),
    ):
        folder = tmp_path / scope["id"]
        folder.mkdir()
        receipt, restore = pin_gcs_lite_recovery(folder, scope, report, copy)
        pins = scope["recovery_transport"] = dict(deployment="fixture", run_id="run")
        if scope is other:
            if case == "changed_deployment":
                pins["deployment"] = "another-deployment"
            elif case == "changed_run":
                pins["run_id"] = "another-run"
            elif case == "changed_report":
                restore["completed_at"] = now.strftime("%Y-%m-%dT%H:%M:%SZ")
        when = restore["started_at"]
        restore.update(
            environment="gcs",
            media_request=dict(
                **pins,
                started_at=when,
                completed_at=when,
                request_id_sha256=hashlib.sha256(request.encode()).hexdigest(),
            ),
        )
        receipt.write_text(json.dumps(restore))
        scope["archive_recoveries"][0].update(
            report=str(receipt.relative_to(tmp_path)),
            report_sha256=hashlib.sha256(receipt.read_bytes()).hexdigest(),
        )
        if scope is other and case.endswith("_without_route"):
            # A plan may omit TLS qualification and still include the media
            # observation. One request ID still names one retained generation.
            del scope["recovery_transport"]
            continue
        route, events = gcs_transport_documents(
            pins,
            when,
            "storage.googleapis.com:443",
            f"gs://test/{copy['name']}#{copy['generation']}",
            request,
        )
        if scope is other and case in ("changed_principal", "rotated_principal"):
            for document in (route, events):
                for side in ("client_request", "server_request"):
                    document["hops"][0][side]["principal_sha256"] = "aa" * 32
        elif scope is other and case in ("changed_route", "changed_session_group"):
            events["hops"][0]["key_exchange"] = "SecP384r1MLKEM1024"
        elif scope is other and case == "changed_session_client":
            for document in (route, events):
                document["hops"][0]["client"] = "another-reader"
        elif case == "changed_session_alpn":
            for document in (route, events):
                document["hops"][0]["alpn_protocol"] = (
                    "http/1.1" if scope is other else "h2"
                )
        pin_gcs_transport(folder, pins, route, events)
        for field in ("plan", "evidence"):
            pins[field] = str((folder / pins[field]).relative_to(tmp_path))
    result = evidence.reconcile(write(), lambda: now, dependency_manifest=True)
    conflict = case.startswith("changed_")
    assert result["status"] == (evidence.UNVERIFIED if conflict else evidence.CLEAR), (
        result
    )
    assert ("dependency_manifest" in result) is not conflict
    if conflict:
        assert set(result["fleet"]["unverified_scopes"]) == {"gcs", "other"}
        assert all("recovery_transport" not in row for row in result["scopes"])
    elif case == "overlap_without_route":
        assert {
            row["id"] for row in result["scopes"] if "recovery_transport" in row
        } == {"gcs"}


@pytest.mark.parametrize("managed", [False, True])
def test_gcs_only_rolling_rotation_requires_complete_generation_recovery(
    voter_plan, tmp_path, managed
):
    plan, reports, document, reconcile = make_rolling_plan(voter_plan, "gcs")
    entry, audit, source = live_gcs_generation(plan, reports, tmp_path, size=512)
    local = tmp_path / "local-recovery.json"
    local.write_text(
        json.dumps(dict(version=1, recovery_identity="operator", copies=[]))
    )
    plan.update(
        version=5,
        backup_recovery=dict(
            path=local.name,
            sha256=hashlib.sha256(local.read_bytes()).hexdigest(),
            recovery_identity="operator",
        ),
    )
    assert reconcile()["status"] == evidence.UNVERIFIED
    receipt, restore = pin_gcs_lite_recovery(tmp_path, entry, audit, source)
    result = reconcile()
    assert result["status"] == evidence.CLEAR, result
    assert result["fleet"]["backup_recovery"] == dict(
        status="verified",
        copy_count=0,
        gcs_archive_count=1,
        sha256=plan["backup_recovery"]["sha256"],
    )
    resources = manifest_scopes(reconcile(dependency_manifest=True))["gcs"]["resources"]
    (verified,) = [row for row in resources if "backup_recovery" in row]
    assert verified["resource"]["generation"] == source["generation"]
    assert verified["backup_recovery"] == {
        "method": "gcs-restore",
        "report_sha256": hashlib.sha256(receipt.read_bytes()).hexdigest(),
        "recovered_at": restore["completed_at"],
        "lite_restore": {
            "documents": restore["lite_restore"]["file_protection"]["documents"]
        },
    }
    entry["key_dependency_version"] = 1
    assert reconcile()["status"] == evidence.UNVERIFIED
    archive = restore["archive"]
    descriptor = archive["key_dependency"] = dict(
        version=1,
        role="backup_stream",
        scope="antfly/backup-stream-key/v1",
        member=archive["stream_id"],
        key_reference=archive["wrapping_key_id"],
        key_version=None,
        revision=1,
        cipher=archive["envelope_cipher"],
        recovery="restore_and_read",
    )

    def repin():
        receipt.write_text(json.dumps(restore))
        entry["archive_recoveries"][0]["report_sha256"] = hashlib.sha256(
            receipt.read_bytes()
        ).hexdigest()
        return reconcile()["status"]

    assert repin() == evidence.UNVERIFIED
    if managed:
        pin = entry["archive_recoveries"][0]
        del pin["lite_probe_sha256"]
        pin.update(
            managed_checks_sha256="ab" * 32,
            probe_count=2,
            tables=["relations", "documents"],
            ordinary_tables=["ordinary"],
        )
        assert repin() == evidence.UNVERIFIED
        del restore["lite_restore"]
        archive["payload_format"] = "managed_embedded"
        tables = []
        for i, name in enumerate(reversed(pin["tables"]), 1):
            row = dict(
                table=name,
                file_cipher="aes256-gcm",
                file_envelope_cipher="aes256-gcm",
                file_scope_cipher="aes256-gcm",
                field_value_cipher="aes256-gcm",
                field_envelope_cipher="aes256-gcm",
                file_wrapping_key_id="disk",
                field_wrapping_key_id="field",
            )
            describe_managed_table(row, i)
            row["key_dependencies"]["field"]["cipher"] = row["field_envelope_cipher"]
            tables.append(row)
        recovery = restore["managed_restore"] = dict(
            checks_sha256=pin["managed_checks_sha256"],
            directory_key_required=True,
            wrong_directory_owner_rejected=True,
            verified_probe_count=2,
            ordinary_tables=["ordinary"],
            tables=tables,
        )
        assert repin() == evidence.CLEAR
        policy = tables[0].pop("policy_id")
        assert repin() == evidence.UNVERIFIED
        tables[0]["policy_id"] = policy
        pin["managed_checks_sha256"] = "0" * 64
        with pytest.raises(ValueError, match="invalid managed recovery checks digest"):
            repin()
        pin["managed_checks_sha256"] = recovery["checks_sha256"]
        pin["probe_count"] = recovery["verified_probe_count"] = 2**64
        with pytest.raises(ValueError, match="invalid managed recovery probe count"):
            repin()
        pin["probe_count"] = recovery["verified_probe_count"] = 2
        for field, value in (
            ("checks_sha256", "cd" * 32),
            ("directory_key_required", False),
            ("wrong_directory_owner_rejected", 1),
            ("verified_probe_count", 1),
            ("ordinary_tables", []),
            ("tables", tables[:1]),
        ):
            original = recovery[field]
            recovery[field] = value
            assert repin() == evidence.UNVERIFIED
            recovery[field] = original
        for role in ("file", "field"):
            table = tables[0]
            record = table["key_dependencies"][role]
            original = record["key_reference"]
            record["key_reference"] = "old"
            assert repin() == evidence.UNVERIFIED
            table[role + "_wrapping_key_id"] = "old"
            assert repin() == evidence.DEPENDENCY
            table[role + "_wrapping_key_id"] = record["key_reference"] = original
        assert repin() == evidence.CLEAR
        resources = manifest_scopes(reconcile(dependency_manifest=True))["gcs"]
        assert resources["provider_only"] is False
        applications = [r for r in resources["resources"] if "sha256" in r]
        assert len(applications) == 1
        assert applications[0]["sha256"] == archive["sha256"]
        assert applications[0]["components"][0]["envelope"] == descriptor
        assert (
            applications[0]["components"][1]["envelope"]
            == tables[0]["key_dependencies"]["file"]
        )
        entry["retiring_archive_ciphers"] = ["aes256-gcm"]
        assert repin() == evidence.DEPENDENCY
        progress = reconcile(rotation_progress=True)
        blockers = progress["retirement_blockers"]
        assert progress["retained_dependency"] is True
        assert blockers["archive_ciphers"]["aes256-gcm"] == [
            dict(
                scope_id="gcs",
                name=source["name"],
                generation=source["generation"],
                state=source["state"],
                format="managed_afe",
            )
        ]
        return
    lite = restore["lite_restore"]["file_protection"]
    lite["key_dependency"] = dict(
        descriptor,
        role="file",
        scope="antfly/lite-file-key/aes256-gcm/v1",
        member=lite["file_id"],
        key_reference=lite["wrapping_key_id"],
        cipher=lite["envelope_cipher"],
        recovery="cold_reopen_and_read",
    )
    assert repin() == evidence.CLEAR
    del entry["key_dependency_version"]
    for source in (archive, lite):
        original = source.pop("key_dependency")
        assert repin() == evidence.UNVERIFIED
        source["key_dependency"] = original
    assert repin() == evidence.CLEAR
    entry["key_dependency_version"] = 1
    lite["key_dependency"]["member"] = archive["stream_id"]
    assert repin() == evidence.UNVERIFIED
    lite["key_dependency"]["member"] = lite["file_id"]
    assert repin() == evidence.CLEAR
    descriptor["key_reference"] = "substituted"
    assert repin() == evidence.UNVERIFIED
    receipt.write_text("{}")
    result = reconcile(dependency_manifest=True)
    assert "dependency_manifest" not in result
    assert (
        result["status"]
        == result["fleet"]["backup_recovery"]["status"]
        == evidence.UNVERIFIED
    )


def test_global_majority_cannot_hide_lost_shard_quorum(rolling_plan):
    plan, reports, document, _ = rolling_plan
    cluster = "cluster-1"
    pins = plan["voter_recovery"]["rolling"]
    voters = ["1", "2", "3", "4", "5"]
    pins[cluster]["order"] = voters
    pins[cluster]["initial_processes"] = {v: f"old-{v}" for v in voters}
    pins[cluster]["keyrings"] = {v: ["new"] for v in voters}
    pins[cluster]["groups"]["group-2"] = dict(voters=voters[2:], quorum=2)
    first = document["voters"][0]
    bind_process_observations(document, pins[cluster]["initial_processes"].copy())
    first["restart"].update(
        ready_before=voters, ready_during=["3", "4", "5"], ready_after=voters
    )
    # The verifier must stop at the first restart. Group 1 has only voter 3.
    with pytest.raises(ValueError, match="lost group quorum"):
        evidence.check_rolling_recovery(
            pins,
            document["final"],
            {
                (cluster, v): {"scope_id": "local", "stores": {"primary": "new"}}
                for v in voters
            },
            {(cluster, "1"): first},
            {"local": (None, reports["local"])},
            {"old"},
            evidence.timestamp(document["final"][cluster]["verified_at"]),
            key_index={},
            audited_stores={(cluster, v): {"primary": "new"} for v in voters},
        )


@pytest.fixture
def compute_plan(inventories, tmp_path):
    plan, reports, write, now = inventories
    target = reports["gcs"]["retiring_keys"][0] + "-compute/cryptoKeyVersions/1"
    plan["fleet_retiring_keys"].append(target)
    scope = dict(
        project="database-a",
        require_cmek=True,
        require_key_versions=True,
        completed_snapshot_scopes=["global", "regions/us-west1"],
    )
    inventory = dict(
        version=1,
        project=scope["project"],
        copies=[
            dict(resource="zones/us-west1-a/disks/data", id="1"),
            dict(resource="regions/us-west1/disks/data", id="2"),
            dict(resource="global/snapshots/before", id="3"),
            dict(resource="regions/us-west1/snapshots/after", id="4"),
        ],
    )
    entry = dict(
        id="compute",
        audit=evidence.GCP_DISK,
        scope=scope,
        inventory="compute.inventory.json",
        report="compute.json",
        retiring_keys=[target],
        retiring_archive_ciphers=[],
    )
    plan["scopes"].append(entry)
    report = reports["compute"] = dict(
        **deepcopy(scope),
        audit=evidence.GCP_DISK,
        status=evidence.CLEAR,
        started_at=reports["gcs"]["started_at"],
        completed_at=reports["gcs"]["completed_at"],
        retiring_keys=[target],
        incomplete_reasons=[],
        copies=[
            dict(
                **copy,
                kms_key_name=target[:-1] + "2",
                required_retiring_keys=[],
                unresolved_retiring_keys=[],
            )
            for copy in inventory["copies"]
        ],
    )

    def publish():
        raw = json.dumps(inventory).encode()
        (tmp_path / entry["inventory"]).write_bytes(raw)
        entry["inventory_sha256"] = report["inventory_sha256"] = hashlib.sha256(
            raw
        ).hexdigest()
        entry["report_sha256"] = hashlib.sha256(json.dumps(report).encode()).hexdigest()
        return write()

    return plan, reports, entry, inventory, publish, now


@pytest.mark.parametrize("first", [True, False])
def test_unresolved_project_blocks_all_key_and_cipher_verdicts(compute_plan, first):
    plan, reports, compute, _, publish, now = compute_plan
    s3 = next(scope for scope in plan["scopes"] if scope["id"] == "s3")
    plan["scopes"] = [compute, s3] if first else [s3, compute]
    target = reports["gcs"]["retiring_keys"][0]
    s3["retiring_keys"].append(target)
    reports["s3"]["retiring_keys"].append(target)
    plan["fleet_retiring_archive_ciphers"] = ["aes256-gcm"]
    snapshot = reports["compute"]["copies"][-1]
    snapshot["kms_key_name"] = (
        target.replace("/123/", "/my-project/") + "/cryptoKeyVersions/1"
    )
    result = evidence.reconcile(publish(), lambda: now, dependency_manifest=True)
    assert result["status"] == evidence.UNVERIFIED
    assert "dependency_manifest" not in result
    fleet = result["fleet"]
    assert fleet["unverified_scopes"] == ["compute"]
    (cipher,) = fleet["archive_ciphers"]
    assert cipher["dependencies"] == [
        dict(scope_id="s3", object_key="vault/backup", version_id="pinned")
    ]
    assert all(row["status"] == evidence.UNVERIFIED for row in [*fleet["keys"], cipher])


def test_compute_fleet_metadata_and_cross_scope_keys(compute_plan):
    plan, reports, entry, inventory, publish, now = compute_plan

    def audit():
        return evidence.reconcile(publish(), lambda: now)

    result = audit()
    assert result["status"] == evidence.CLEAR, result
    assert "snapshot_recovery" not in result["fleet"]
    target = reports["gcs"]["retiring_keys"][0]
    snapshot = reports["compute"]["copies"][-1]
    snapshot["kms_key_name"] = target + "/cryptoKeyVersions/1"
    result = audit()
    assert result["status"] == evidence.DEPENDENCY
    row = next(k for k in result["fleet"]["keys"] if k["key"] == target)
    ref = dict(
        scope_id="compute", project=inventory["project"], **inventory["copies"][-1]
    )
    assert row["dependencies"] == [ref]
    snapshot["kms_key_name"] = snapshot["kms_key_name"].replace("/123/", "/my-project/")
    result = audit()
    assert result["status"] == evidence.UNVERIFIED
    row = next(k for k in result["fleet"]["keys"] if k["key"] == target)
    assert row["unresolved"] == [ref]
    assert result["fleet"]["unverified_scopes"] == ["compute"]
    # Fleet consumers must see the same failed cut even on unrelated keys.
    assert len(result["fleet"]["keys"]) > 1
    assert all(k["status"] == evidence.UNVERIFIED for k in result["fleet"]["keys"])
    snapshot["kms_key_name"] = entry["retiring_keys"][0]
    reports["compute"]["status"] = evidence.DEPENDENCY
    snapshot["required_retiring_keys"] = entry["retiring_keys"]
    assert audit()["status"] == evidence.DEPENDENCY
    reports["gcs"]["copies"][0]["kms_key_name"] = snapshot["kms_key_name"]
    result = audit()
    row = next(
        k for k in result["fleet"]["keys"] if k["key"] == snapshot["kms_key_name"]
    )
    assert {r["scope_id"] for r in row["dependencies"]} == {"compute", "gcs"}


@pytest.mark.parametrize(
    "change",
    [
        lambda r: r.update(project="database-b"),
        lambda r: r.update(require_cmek=1),
        lambda r: r.update(require_key_versions=False),
        lambda r: r.update(incomplete_reasons=["disks_listing_failed"]),
        lambda r: r.update(started_at="1999-12-31T23:59:59Z"),
        lambda r: r.update(completed_at="2099-12-31T23:59:59Z"),
        lambda r: r["completed_snapshot_scopes"].pop(),
        lambda r: r["copies"].append(r["copies"][0]),
        lambda r: r["copies"].pop(),
        lambda r: r["copies"][1].update(id="555"),
        lambda r: r["copies"][1].update(kms_key_name=None),
        lambda r: r["copies"][1].update(
            kms_key_name="projects/cryptoKeyVersions/locations/us/keyRings/r/cryptoKeys/other"
        ),
        lambda r: r["copies"][1].update(
            kms_key_name="projects/123/locations/us/keyRings/r/cryptoKeys/other"
        ),
        lambda r: r["copies"][1].update(kms_key_name=r["retiring_keys"][0]),
        lambda r: r["copies"][1].update(unresolved_retiring_keys=["unexpected"]),
        lambda r: r["copies"][1].update(required_retiring_keys=["unexpected"]),
    ],
)
def test_compute_fleet_rejects_partial_or_inconsistent_audit(compute_plan, change):
    _, reports, _, _, publish, now = compute_plan
    change(reports["compute"])
    result = evidence.reconcile(publish(), lambda: now)
    assert result["status"] == evidence.UNVERIFIED
    assert result["fleet"]["unverified_scopes"] == ["compute"]
    assert all(k["status"] == evidence.UNVERIFIED for k in result["fleet"]["keys"])


@pytest.mark.parametrize(
    "resource",
    [
        "zones/us-west1-a/instantSnapshots/fast",
        "zones/europe-west1-b/disks/copy",
        "regions/europe-west1/snapshots/copy",
        "global/images/data",
    ],
)
def test_compute_fleet_cannot_clear_unsupported_scope_in_matching_inventory(
    compute_plan, resource
):
    _, reports, _, inventory, publish, now = compute_plan
    inventory["copies"][0]["resource"] = reports["compute"]["copies"][0]["resource"] = (
        resource
    )
    assert evidence.reconcile(publish(), lambda: now)["status"] == evidence.UNVERIFIED


@pytest.mark.parametrize("mode", ["inventory", "report"])
def test_compute_fleet_requires_exact_report_and_inventory_bytes(compute_plan, mode):
    _, _, entry, _, publish, now = compute_plan
    path = publish()
    with (path.parent / entry[mode]).open("a") as stream:
        stream.write(" ")
    result = evidence.reconcile(path, lambda: now)
    assert result["status"] == evidence.UNVERIFIED
    assert result["fleet"]["unverified_scopes"] == ["compute"]


def test_compute_project_cannot_be_counted_twice_with_different_policy(compute_plan):
    plan, _, entry, _, publish, now = compute_plan
    publish()
    other = deepcopy(entry)
    other.update(id="alternate", report="alternate.json")
    other["scope"]["require_cmek"] = False
    plan["scopes"].append(other)
    with pytest.raises(ValueError, match="duplicate evidence"):
        evidence.reconcile(publish(), lambda: now)


def test_compute_family_cannot_clear_an_exact_version_selected_in_another_scope(
    compute_plan,
):
    plan, reports, entry, _, publish, now = compute_plan
    family = reports["gcs"]["retiring_keys"][0]
    version = family + "/cryptoKeyVersions/42"
    plan["fleet_retiring_keys"].remove(family)
    plan["fleet_retiring_keys"].append(version)
    next(s for s in plan["scopes"] if s["id"] == "gcs")["retiring_keys"] = [version]
    reports["gcs"]["retiring_keys"] = [version]
    entry["scope"]["require_key_versions"] = reports["compute"][
        "require_key_versions"
    ] = False
    row = reports["compute"]["copies"][0]
    row["kms_key_name"] = family
    result = evidence.reconcile(publish(), lambda: now)
    key = next(k for k in result["fleet"]["keys"] if k["key"] == version)
    assert key["status"] == evidence.UNVERIFIED
    assert key["unresolved"][0]["resource"] == row["resource"]
    row["kms_key_name"] = family + "/cryptoKeyVersions/43"
    assert evidence.reconcile(publish(), lambda: now)["status"] == evidence.CLEAR


@pytest.mark.parametrize("fmt", ["directory_key", "managed_afe"])
def test_pinned_native_descriptors_replayed_against_each_fleet_inventory(
    inventories, fmt, tmp_path
):
    plan, reports, write, now = inventories
    scope = "local" if fmt == "directory_key" else "s3"
    entry = next(s for s in plan["scopes"] if s["id"] == scope)
    entry["key_dependency_version"] = 1
    row = reports[scope]["copies"][0]
    if scope == "local":
        entry["scope"]["directory_envelope_roots"] = [str(tmp_path)]
        reports[scope]["directory_envelope_coverage"][0].update(
            path=str(tmp_path), envelope_count=1
        )

    def verdict():
        return evidence.reconcile(write(), lambda: now)["status"]

    assert verdict() == evidence.UNVERIFIED
    row["envelope_cipher"] = (
        "aes256-gcm" if scope == "local" else row["envelope_cipher"]
    )
    descriptor = row["key_dependency"] = dict(
        version=1,
        revision=1,
        role="directory" if scope == "local" else "backup_stream",
        scope="antfly/directory-primary-key/v1"
        if scope == "local"
        else "antfly/backup-stream-key/v1",
        member="node" if scope == "local" else row["object_id"],
        key_reference=row["wrapping_key_id"],
        key_version=None,
        cipher=row["envelope_cipher"],
        recovery="cold_reopen_and_read" if scope == "local" else "restore_and_read",
    )
    if scope == "local":
        assert verdict() == evidence.UNVERIFIED
        policy = dict(index_format="primary", required_wal_cipher="aes256-gcm")
        row.update(policy)
        result = evidence.reconcile(write(), lambda: now, dependency_manifest=True)
        (resource,) = manifest_scopes(result)["local"]["resources"]
        assert resource["directory_policy"] == policy
        # Only the enrollment was verified, not the historical WAL frames.
        assert resource["cipher_scope_complete"] is None
        # A rewrapped active envelope does not release a retained checkpoint.
        checkpoint = dict(
            key_dependency=dict(descriptor, key_reference="predecessor"),
            wrapping_key_id="predecessor",
            envelope_cipher="aes256-gcm",
            sha256="b3" * 32,
            size_bytes=256,
            pins=1,
        )
        row["pinned_checkpoints"] = [checkpoint]
        assert verdict() == evidence.UNVERIFIED
        row["pinned_checkpoints"] = None
        assert verdict() == evidence.UNVERIFIED
        row["pinned_checkpoints"] = []
        assert verdict() == evidence.CLEAR
        del row["pinned_checkpoints"]
        for summary in (
            reports[scope],
            reports[scope]["directory_envelope_coverage"][0],
        ):
            summary["pinned_checkpoints"] = [checkpoint]
            assert verdict() == evidence.UNVERIFIED
            del summary["pinned_checkpoints"]
        for field in policy:
            row[field] = "unknown"
            assert verdict() == evidence.UNVERIFIED
            del row[field]
            assert verdict() == evidence.UNVERIFIED
            row.update(policy)
    else:
        assert verdict() == evidence.UNVERIFIED
        for i, table in enumerate(row["managed_tables"], 1):
            describe_managed_table(table, i)
        assert verdict() == evidence.CLEAR
        first, second = (t["key_dependencies"] for t in row["managed_tables"])
        original = first["field"]
        first["field"] = second["field"]
        assert verdict() == evidence.UNVERIFIED
        first["field"] = original
        removed = second.pop("field")
        assert verdict() == evidence.UNVERIFIED
        del entry["key_dependency_version"]
        assert verdict() == evidence.UNVERIFIED
        entry["key_dependency_version"] = 1
        second["field"] = removed
    assert verdict() == evidence.CLEAR
    descriptor["member"] = "another-owner" if scope == "local" else "fe" * 16
    assert verdict() == evidence.UNVERIFIED
    del entry["key_dependency_version"]
    assert verdict() == evidence.UNVERIFIED
    entry["key_dependency_version"] = True
    with pytest.raises(ValueError, match="dependency version"):
        verdict()


def s3_recovery_receipt(audit, copy, principal, **recovery):
    managed = "managed_restore" in recovery
    return dict(
        audit="s3-managed-restore" if managed else "s3-restore",
        status="verified",
        started_at=audit["completed_at"],
        completed_at=audit["completed_at"],
        **{
            k: audit[k]
            for k in (
                "region",
                "bucket",
                "bucket_owner",
                "bucket_key_arn",
                "recovery_role_id",
            )
        },
        recovery_principal=principal,
        object_key=copy["object_key"],
        version=copy["version_id"],
        object_key_arn=copy["kms_key_arn"],
        bucket_encryption=audit["bucket_encryption"],
        bucket_key_enabled=audit["bucket_key_enabled"],
        object_encryption=copy["object_encryption"],
        object_bucket_key_enabled=copy["object_bucket_key_enabled"],
        verified_recovery_bytes=copy["size_bytes"],
        archive=dict(
            **{
                k: copy[k]
                for k in (
                    "size_bytes",
                    "sha256",
                    "cipher",
                    "envelope_cipher",
                    "wrapping_key_id",
                    "key_dependency",
                )
            },
            stream_id=copy["object_id"],
            payload_format="managed_embedded" if managed else "embedded",
        ),
        **recovery,
    )


def pinned_managed_s3_receipt(audit, tmp_path):
    role = "arn:aws:sts::111111111111:assumed-role/recovery/"
    audit["recovery_principal"] = role + "inventory"
    copy = audit["copies"][0]
    copy["key_dependency"] = dict(
        version=1,
        role="backup_stream",
        scope="antfly/backup-stream-key/v1",
        member=copy["object_id"],
        key_reference=copy["wrapping_key_id"],
        key_version=None,
        revision=1,
        cipher=copy["envelope_cipher"],
        recovery="restore_and_read",
    )
    for i, table in enumerate(copy["managed_tables"], 1):
        describe_managed_table(table, i)
    path = tmp_path / "managed-s3.json"
    pin = dict(
        object_key=copy["object_key"],
        version_id=copy["version_id"],
        managed_checks_sha256="ef" * 32,
        probe_count=2,
        report=path.name,
    )
    report = s3_recovery_receipt(
        audit,
        copy,
        role + "drill",
        managed_restore=dict(
            checks_sha256=pin["managed_checks_sha256"],
            directory_key_required=True,
            wrong_directory_owner_rejected=True,
            verified_probe_count=2,
            ordinary_tables=copy["ordinary_tables"],
            tables=deepcopy(copy["managed_tables"][::-1]),
        ),
    )

    return pin, report, path


@pytest.mark.parametrize(
    "change",
    ["session", "account", "role", "independent", "namesake", "replaced", "invalid"],
)
@pytest.mark.parametrize("retained", [False, True])
def test_s3_fleet_recovery_role_agrees_across_prefixes(
    inventories, tmp_path, change, retained
):
    plan, reports, write, now = inventories
    parent = next(s for s in plan["scopes"] if s["id"] == "s3")
    audit = reports["s3"]
    if retained:
        audit["status"] = evidence.DEPENDENCY
        copy = audit["copies"][0]
        copy["managed_tables"][0]["field_wrapping_key_id"] = "previous"
        copy["required_retiring_keys"] = ["previous"]
    pin, restored, path = pinned_managed_s3_receipt(audit, tmp_path)
    child = deepcopy(parent)
    child.update(id="nested", report="nested.json", inventory="nested.inventory")
    plan["scopes"].append(child)
    nested = reports["nested"] = deepcopy(audit)
    inventory = json.loads((tmp_path / parent["inventory"]).read_bytes())
    inventory["prefix"] = child["scope"]["prefix"] = nested["prefix"] = "vault/b"
    raw = json.dumps(inventory).encode()
    (tmp_path / child["inventory"]).write_bytes(raw)
    child["inventory_sha256"] = nested["inventory_sha256"] = hashlib.sha256(
        raw
    ).hexdigest()

    def attach(scope, report, path):
        path.write_text(json.dumps(report))
        scope["archive_recoveries"] = [
            dict(
                pin,
                report=path.name,
                report_sha256=hashlib.sha256(path.read_bytes()).hexdigest(),
            )
        ]

    attach(parent, restored, path)
    # A new STS session is valid. Independently pinned cross-account
    # recovery can use a namesake in another account. Replacing a role
    # in the same account preserves the ARN but changes the immutable ID.
    cross_account = change in ("account", "independent", "namesake")
    account = "222222222222" if cross_account else "111111111111"
    role = "other" if change in ("role", "independent") else "recovery"
    principal = f"arn:aws:sts::{account}:assumed-role/{role}/"
    nested["recovery_principal"] = (
        "invalid" if change == "invalid" else principal + "listing"
    )
    if change in ("independent", "namesake", "replaced"):
        nested["recovery_role_id"] = child["scope"]["recovery_role_id"] = "recovery2"
    second = dict(
        restored,
        recovery_principal=principal + "restore",
        recovery_role_id=nested["recovery_role_id"],
    )
    attach(child, second, tmp_path / "nested-restore.json")
    result = evidence.reconcile(write(), lambda: now, dependency_manifest=True)
    if change in ("session", "independent", "namesake"):
        assert result["status"] == (evidence.DEPENDENCY if retained else evidence.CLEAR)
    else:
        assert result["status"] == evidence.UNVERIFIED
        expected = ["nested"] if change == "invalid" else ["s3", "nested"]
        assert result["fleet"]["unverified_scopes"] == expected
        assert "dependency_manifest" not in result
    if retained:
        key = next(row for row in result["fleet"]["keys"] if row["key"] == "previous")
        assert {row["scope_id"] for row in key["dependencies"]} == {"s3", "nested"}


def test_managed_archive_generation_manifest(inventories, tmp_path):
    _, reports, write, now = inventories
    pinned_managed_s3_receipt(reports["s3"], tmp_path)
    tables = reports["s3"]["copies"][0]["managed_tables"]

    def reconcile():
        return evidence.reconcile(write(), lambda: now, dependency_manifest=True)

    result = reconcile()
    assert result["status"] == evidence.CLEAR
    scope = manifest_scopes(result)["s3"]
    pairs = {}
    for resource in scope["resources"]:
        for component in resource["components"]:
            if component["role"] not in ("file", "field"):
                assert "managed_generation" not in component
                continue
            pairs[component["member"], component["role"]] = component[
                "managed_generation"
            ]
    for table in tables:
        details = table["key_dependencies"]
        for role in ("file", "field"):
            assert pairs.pop((table["table"], role)) == dict(
                kind=details["kind"],
                primary_binding=details["primary_binding"],
                policy_id=table["policy_id"],
                file_id=table["file_id"],
                file_envelope_sha256=details["file_envelope_sha256"],
                field_envelope_sha256=details["field_envelope_sha256"],
            )
    assert not pairs
    for row, key, value in [
        (tables[0], "policy_id", None),
        (tables[0], "policy_id", "00" * 16),
        (tables[0]["key_dependencies"], "file_envelope_sha256", "00" * 32),
        (
            tables[0]["key_dependencies"],
            "field_envelope_sha256",
            hashlib.sha256(b"").hexdigest(),
        ),
    ]:
        original = row.pop(key)
        if value is not None:
            row[key] = value
        result = reconcile()
        assert result["status"] == evidence.UNVERIFIED
        assert "dependency_manifest" not in result
        row[key] = original


def test_s3_tls_checks_the_scoped_managed_restore(inventories, tmp_path):
    from test_verify_aws_storage_encryption import (
        replay_s3_transport,
        s3_transport_fixture,
    )

    _, reports, _, _ = inventories
    _, receipt, _ = pinned_managed_s3_receipt(reports["s3"], tmp_path)
    when = receipt["started_at"]
    receipt.update(
        environment="s3",
        media_request=dict(
            deployment="offline", run_id="restore-1", started_at=when, completed_at=when
        ),
    )
    fixture = s3_transport_fixture(receipt, "s3://backup/vault/backup?versionId=pinned")
    status, proof = replay_s3_transport(tmp_path, fixture)
    assert status == 0, proof
    assert (
        json.loads(proof)["recovery_transport"]["archive_sha256"]
        == receipt["archive"]["sha256"]
    )
    receipt["managed_restore"]["wrong_directory_owner_rejected"] = False
    assert replay_s3_transport(tmp_path, fixture)[0] == 1


@pytest.mark.parametrize(
    "fault",
    [
        None,
        "missing_principal",
        "zero_principal",
        "observer",
        "smaller_group",
        "classical_signature",
        "kms_version",
        "field_key",
        "checks",
    ],
)
def test_gcs_managed_restore_requires_independent_strict_request(
    inventories, tmp_path, fault
):
    from test_verify_gcs_backup_recovery import (
        gcs_transport_documents,
        pin_gcs_transport,
    )

    plan, reports, write, now = inventories
    # A valid managed archive and probe set still require independent
    # evidence of this provider's generation, principal and media GET.
    _, backup, _ = pinned_managed_s3_receipt(reports["s3"], tmp_path)
    archive = backup["archive"]
    entry, audit, source = live_gcs_generation(
        plan, reports, tmp_path, size=archive["size_bytes"]
    )
    plan.update(scopes=[entry], fleet_retiring_keys=entry["retiring_keys"])
    receipt, restore = pin_gcs_recovery(
        tmp_path, entry, audit, source, archive, managed=backup["managed_restore"]
    )
    scope = dict(deployment="gke-fixture", run_id="managed-restore")
    when = restore["started_at"]
    restore.update(
        environment="gcs",
        media_request=dict(
            **scope,
            started_at=when,
            completed_at=when,
            request_id_sha256=hashlib.sha256(b"media-managed").hexdigest(),
        ),
    )
    route, events = gcs_transport_documents(
        scope,
        when,
        "storage.googleapis.com:443",
        "gs://test/cold/one#12",
        "media-managed",
        strict=True,
    )
    (row,) = events["hops"]
    if fault in ("missing_principal", "zero_principal"):
        # Even matching telemetry and plan pins cannot prove an empty identity.
        digest = (
            hashlib.sha256(b"").hexdigest()
            if fault == "missing_principal"
            else "0" * 64
        )
        for document in (route, events):
            for side in ("client_request", "server_request"):
                document["hops"][0][side]["principal_sha256"] = digest
    elif fault == "observer":
        row["server_request"]["principal_sha256"] = hashlib.sha256(
            b"writer"
        ).hexdigest()
    elif fault == "smaller_group":
        row.update(key_exchange="X25519MLKEM768", mlkem768_rejected=False)
    elif fault == "classical_signature":
        row.update(server_signature="Ed25519", classical_signature_rejected=False)
    elif fault == "kms_version":
        restore["kms_key_name"] = source["kms_key_name"].rsplit("/", 1)[0] + "/2"
    elif fault == "field_key":
        restore["managed_restore"]["tables"][0]["key_dependencies"]["field"][
            "key_reference"
        ] = "other"
    elif fault == "checks":
        restore["managed_restore"]["checks_sha256"] = "ed" * 32
    receipt.write_text(json.dumps(restore))
    pin = entry["archive_recoveries"][0]
    pin["report_sha256"] = hashlib.sha256(receipt.read_bytes()).hexdigest()
    pin_gcs_transport(tmp_path, scope, route, events)
    entry.update(recovery_transport=scope, key_dependency_version=1)
    result = evidence.reconcile(write(), lambda: now, dependency_manifest=True)
    (status,) = result["scopes"]
    if fault:
        assert result["status"] == evidence.UNVERIFIED, result
        assert "dependency_manifest" not in result
        assert "recovery_transport" not in status
        return
    assert result["status"] == evidence.CLEAR, result
    (job,) = status["recovery_transport"]["recoveries"]
    assert job["principal_sha256"] == row["client_request"]["principal_sha256"]
    assert job["request_id_sha256"] == restore["media_request"]["request_id_sha256"]
    assert job["report_sha256"] == pin["report_sha256"]
    assert "media-managed" not in json.dumps(result)
    (proof,) = [
        row["backup_recovery"]
        for row in manifest_scopes(result)["gcs"]["resources"]
        if "backup_recovery" in row
    ]
    assert proof["report_sha256"] == job["report_sha256"]
    assert proof["managed_restore"]["checks_sha256"] == pin["managed_checks_sha256"]


@pytest.mark.parametrize("change", ["count", "managed", "ordinary"])
def test_managed_checks_bind_same_probes_across_clouds(inventories, tmp_path, change):
    plan, reports, write, now = inventories
    entry = next(scope for scope in plan["scopes"] if scope["audit"] == evidence.S3)
    pin, report, path = pinned_managed_s3_receipt(reports["s3"], tmp_path)
    path.write_text(json.dumps(report))
    pin["report_sha256"] = hashlib.sha256(path.read_bytes()).hexdigest()
    entry["archive_recoveries"] = [pin]
    # The same checks can run against different archives in different orders.
    archive = dict(report["archive"], sha256="76" * 32)
    managed = deepcopy(report["managed_restore"])
    managed["tables"].reverse()
    gcs = live_gcs_generation(plan, reports, tmp_path, size=archive["size_bytes"])

    def verify():
        pin_gcs_recovery(tmp_path, *gcs, archive, managed=managed)
        return evidence.reconcile(write(), lambda: now, dependency_manifest=True)

    result = verify()
    assert result["status"] == evidence.CLEAR
    scopes = manifest_scopes(result)
    for scope in ("s3", "gcs"):
        (proof,) = [
            row["backup_recovery"]
            for row in scopes[scope]["resources"]
            if "backup_recovery" in row
        ]
        assert proof["managed_restore"] == {
            "checks_sha256": pin["managed_checks_sha256"],
            "directory_key_required": True,
            "wrong_directory_owner_rejected": True,
            "verified_probe_count": pin["probe_count"],
            "managed_table_count": len(managed["tables"]),
            "ordinary_table_count": len(managed["ordinary_tables"]),
        }
        assert "lite_restore" not in proof
    if change == "count":
        managed["verified_probe_count"] += 1
    elif change == "managed":
        managed["tables"].pop()
    else:
        managed["ordinary_tables"] = []
    conflict = verify()
    assert conflict["status"] == evidence.UNVERIFIED
    assert set(conflict["fleet"]["unverified_scopes"]) == {"gcs", "s3"}
    assert "dependency_manifest" not in conflict
    managed["checks_sha256"] = "34" * 32
    assert verify()["status"] == evidence.CLEAR


def test_pinned_managed_s3_drill_replaces_summary_for_exact_version(
    voter_plan, tmp_path
):
    plan, reports, _, reconcile = make_rolling_plan(voter_plan, "s3")
    entry = next(scope for scope in plan["scopes"] if scope["audit"] == evidence.S3)
    audit = reports["s3"]
    copy = audit["copies"][0]
    pin, report, path = pinned_managed_s3_receipt(audit, tmp_path)
    summary = tmp_path / "backup-recovery.json"
    plan.update(
        version=5, backup_recovery=dict(path=summary.name, recovery_identity="operator")
    )

    def write_summary(copies):
        summary.write_text(
            json.dumps(dict(version=1, recovery_identity="operator", copies=copies))
        )
        plan["backup_recovery"]["sha256"] = hashlib.sha256(
            summary.read_bytes()
        ).hexdigest()

    write_summary(
        [
            dict(
                scope_id="s3",
                inventory_sha256=entry["inventory_sha256"],
                source=dict(
                    object_key=copy["object_key"],
                    version_id=copy["version_id"],
                    recovery_role_id=audit["recovery_role_id"],
                ),
                sha256=copy["sha256"],
                recovered_at=audit["completed_at"],
                restored=True,
                cold_reopen=True,
                data_verified=True,
            )
        ]
    )
    missing = reconcile()
    assert missing["status"] == evidence.UNVERIFIED
    assert (
        "incomplete S3 archive recovery"
        in missing["fleet"]["backup_recovery"]["reason"]
    )
    entry["archive_recoveries"] = [pin]

    def verify(receipt):
        path.write_text(json.dumps(receipt))
        pin["report_sha256"] = hashlib.sha256(path.read_bytes()).hexdigest()
        return reconcile()

    # The version is already accounted for by the drill and must not be double counted.
    assert verify(report)["status"] == evidence.UNVERIFIED
    write_summary([])
    result = verify(report)
    assert result["status"] == evidence.CLEAR, result
    outcome = result["fleet"]["backup_recovery"]
    assert outcome["copy_count"] == 0 and outcome["s3_archive_count"] == 1
    resources = manifest_scopes(reconcile(dependency_manifest=True))["s3"]["resources"]
    (verified,) = [row for row in resources if "backup_recovery" in row]
    assert verified["resource"]["version_id"] == copy["version_id"]
    assert verified["backup_recovery"] == {
        "method": "s3-managed-restore",
        "report_sha256": pin["report_sha256"],
        "recovered_at": report["completed_at"],
        "managed_restore": {
            "checks_sha256": pin["managed_checks_sha256"],
            "directory_key_required": True,
            "wrong_directory_owner_rejected": True,
            "verified_probe_count": pin["probe_count"],
            "managed_table_count": len(copy["managed_tables"]),
            "ordinary_table_count": len(copy["ordinary_tables"]),
        },
    }
    for key, value in [
        ("version", "different"),
        ("bucket_owner", "000000000000"),
        ("recovery_role_id", "wrong"),
        (
            "recovery_principal",
            report["recovery_principal"].replace("/recovery/", "/writer/"),
        ),
        ("started_at", "2000-01-01T00:00:00Z"),
        ("verified_recovery_bytes", True),
        ("object_key_arn", "other"),
        ("status", "unverified"),
        ("audit", "s3-restore"),
    ]:
        assert verify(dict(report, **{key: value}))["status"] == evidence.UNVERIFIED, (
            key
        )
    changed = deepcopy(report)
    changed["managed_restore"]["tables"][0]["unexpected"] = True
    assert verify(changed)["status"] == evidence.UNVERIFIED
    changed = deepcopy(report)
    describe_managed_table(changed["managed_restore"]["tables"][0], 3)
    assert verify(changed)["status"] == evidence.UNVERIFIED
    changed = deepcopy(report)
    changed["managed_restore"]["checks_sha256"] = "ab" * 32
    assert verify(changed)["status"] == evidence.UNVERIFIED
    entry["archive_recoveries"].append(pin)
    assert verify(report)["status"] == evidence.UNVERIFIED
    entry["archive_recoveries"].pop()
    assert verify(report)["status"] == evidence.CLEAR
    path.write_bytes(b"{}")
    assert reconcile()["status"] == evidence.UNVERIFIED


def manifest_scopes(result):
    manifest = result["dependency_manifest"]
    assert manifest["version"] == 1
    assert manifest["plan_sha256"] == result["plan_sha256"]
    scopes = {row["id"]: row for row in manifest["scopes"]}
    assert len(scopes) == len(result["scopes"])
    for entry in result["scopes"]:
        for field in ("audit", "report_sha256", "inventory_sha256"):
            assert scopes[entry["id"]][field] == entry[field]
    # Every role must be reachable exactly once, even for non-retiring keys.
    expected = {
        (scope_id, ri, ci): (component["key_reference"], component["key_version"])
        for scope_id, scope in scopes.items()
        for ri, resource in enumerate(scope["resources"])
        for ci, component in enumerate(resource["components"])
    }
    seen = set()
    for key in manifest["key_index"]:
        identity = key["key_reference"], key["key_version"]
        assert identity not in seen
        seen.add(identity)
        resources = set()
        for use in key["resources"]:
            ref = use["scope_id"], use["resource_index"]
            assert ref not in resources
            resources.add(ref)
            for ci in use["component_indices"]:
                assert expected.pop((*ref, ci)) == identity
    assert not expected
    return scopes


def test_manifest_key_index_keeps_unversioned_and_retained_copies_separate():
    def resource(*versions):
        return {
            "sha256": "a" * 64,
            "components": [
                {"key_reference": "shared", "key_version": v} for v in versions
            ],
        }

    index = evidence.key_reference_index(
        [
            {"id": "live", "resources": [resource(None, "17", None)]},
            {"id": "retained", "resources": [resource("17"), resource("17")]},
        ]
    )
    assert index == [
        dict(
            key_reference="shared",
            key_version=None,
            resources=[
                dict(scope_id="live", resource_index=0, component_indices=[0, 2])
            ],
        ),
        dict(
            key_reference="shared",
            key_version="17",
            resources=[
                dict(scope_id="live", resource_index=0, component_indices=[1]),
                dict(scope_id="retained", resource_index=0, component_indices=[0]),
                dict(scope_id="retained", resource_index=1, component_indices=[0]),
            ],
        ),
    ]


def test_manifest_preserves_roles_and_nonretiring_keys(inventories, capsys):
    _, reports, write, now = inventories
    plan = write()
    plain = evidence.reconcile(plan, lambda: now)
    assert "dependency_manifest" not in plain
    assert verifier.main(["--dependency-manifest", str(plan)]) == 0
    result = json.loads(capsys.readouterr().out)
    scopes = manifest_scopes(result)
    del result["dependency_manifest"]
    assert result == plain
    assert scopes["gcs"]["provider_only"] is True
    (local,) = scopes["local"]["resources"]
    assert local["resource"] == dict(ref="generation", format="directory_key")
    assert local["sha256"] == reports["local"]["copies"][0]["expected_sha256"]
    assert local["cipher_scope_complete"] is None
    assert local["components"][0]["role"] == "directory"
    assert local["components"][0]["recovery"] == "cold_reopen_and_read"
    assert scopes["ebs"]["resources"][0]["components"][0]["recovery"] is None
    assert scopes["view"]["resources"][0]["components"] == []
    assert scopes["ebs"]["resources"][0]["components"][0]["role"] == "kms"
    assert scopes["vaults"]["resources"][1]["resource"]["recovery_point_arn"]
    default, archive = scopes["s3"]["resources"]
    assert default["components"][0]["role"] == "default"
    assert default["components"][0]["recovery"] is None
    assert archive["resource"] == dict(object_key="vault/backup", version_id="pinned")
    assert archive["sha256"] == reports["s3"]["copies"][0]["sha256"]
    components = archive["components"]
    assert [(row["role"], row["member"]) for row in components] == [
        ("archive", None),
        ("file", "documents"),
        ("field", "documents"),
        ("file", "relations"),
        ("field", "relations"),
        ("s3_kms", "pinned"),
    ]
    assert [row["recovery"] for row in components] == [
        "restore_and_read",
        "cold_reopen_and_read",
        "cold_reopen_and_read",
        "cold_reopen_and_read",
        "cold_reopen_and_read",
        "restore_and_read",
    ]
    assert all(row["key_version"] is None for row in components)
    assert all(row["key_reference"] == "current" for row in components[:-1])
    assert components[0]["recovery_checks"] == sorted(evidence.BACKUP_RECOVERY_CHECKS)
    assert components[0]["ciphers"] == ["aes256-gcm"]
    reports["s3"]["copies"][0]["managed_tables"].pop()
    assert verifier.main(["--dependency-manifest", str(write())]) == 2
    assert "dependency_manifest" not in json.loads(capsys.readouterr().out)


def test_manifest_requires_independent_inventories(retirement, capsys):
    _, _, write, _ = fleet_plan(retirement)
    assert verifier.main(["--dependency-manifest", str(write())]) == 2
    result = json.loads(capsys.readouterr().out)
    assert "dependency_manifest" not in result
    assert "version 3" in result["reason"]


def test_manifest_tracks_compute_key_versions_separately(compute_plan):
    _, reports, _, _, publish, now = compute_plan
    family = reports["gcs"]["retiring_keys"][0]
    snapshot = reports["compute"]["copies"][-1]
    snapshot["kms_key_name"] = family + "/cryptoKeyVersions/17"
    result = evidence.reconcile(publish(), lambda: now, dependency_manifest=True)
    assert result["status"] == evidence.DEPENDENCY
    scope = manifest_scopes(result)["compute"]
    assert scope["provider_only"]
    resource = scope["resources"][-1]
    assert resource["resource"]["id"] == snapshot["id"]
    (key,) = resource["components"]
    assert key["key_reference"] == family and key["key_version"] == "17"
    assert key["matched_retiring_keys"] == [family]


def test_manifest_preserves_distinct_root_dependencies(artifact_plan):
    plan, observations, write, now = artifact_plan
    observations["copies"][1]["recovered_at"] = now.strftime("%Y-%m-%dT%H:%M:%SZ")
    observations["copies"].reverse()
    result = evidence.reconcile(write(), lambda: now, dependency_manifest=True)
    assert result["status"] == evidence.DEPENDENCY
    resources = manifest_scopes(result)["roots"]["resources"]
    uses = {r["resource"]["ref"]: r["components"] for r in resources}
    times = {r["ref"]: r["recovered_at"] for r in observations["copies"]}
    for resource in resources:
        assert resource["artifact_recovery"] == {
            "report_sha256": plan["artifact_recovery"]["sha256"],
            "recovered_at": times[resource["resource"]["ref"]],
        }
        assert "voter_recovery" not in resource
    for ref in ("lake", "mirror", "cdc"):
        assert [c["role"] for c in uses[ref]] == ["root_envelope", "root_data"]
        assert all(c["recovery"] == "cold_reopen_and_read" for c in uses[ref])
        assert uses[ref][1]["envelope"] is None


def test_manifest_separates_disposable_cache_from_retained_archives(lake_cache_plan):
    add_node, reconcile = lake_cache_plan
    node = add_node("cache")
    scopes = manifest_scopes(reconcile(dependency_manifest=True))
    (cache,) = scopes["cache"]["resources"]
    (key,) = cache["components"]
    assert key["role"] == "cache_envelope"
    assert key["member"] == node["owner"]
    assert key["recovery"] == "disposable"
    assert key["recovery_checks"] == []
    assert key["ciphers"] == ["aes256-gcm"]


def test_fleet_manifest_attributes_each_shared_key_use_once_per_resource(inventories):
    _, reports, write, now = inventories
    archive = reports["s3"]["copies"][0]
    for table in archive["managed_tables"]:
        table["field_wrapping_key_id"] = "previous"
    archive["required_retiring_keys"] = ["previous"]
    reports["s3"]["status"] = evidence.DEPENDENCY
    plan = write()
    plain = evidence.reconcile(plan, lambda: now)
    result = evidence.reconcile(plan, lambda: now, dependency_manifest=True)
    assert result["status"] == evidence.DEPENDENCY
    assert result["fleet"] == plain["fleet"]
    _, obj = manifest_scopes(result)["s3"]["resources"]
    for component in obj["components"]:
        expected = ["previous"] if component["role"] == "field" else []
        assert component["matched_retiring_keys"] == expected
    target = next(row for row in result["fleet"]["keys"] if row["key"] == "previous")
    assert target["dependencies"] == [dict(scope_id="s3", **obj["resource"])]


@pytest.mark.parametrize("change", ["version", "missing", "key", "index", "envelope"])
def test_rotation_resume_binds_pending_store_dependencies(
    rolling_plan, tmp_path, change
):
    _, _, document, reconcile = rolling_plan
    complete = deepcopy(document)
    document["voters"] = document["voters"][:1]
    document["final"].clear()
    previous = reconcile(rotation_progress=True)
    uses = previous["voter_key_index"]
    if change == "version":
        previous["version"] = 1
    elif change == "missing":
        uses["new"].pop()
    elif change == "key":
        uses["other"] = uses.pop("new")
    elif change == "index":
        uses["new"][2]["restart_index"] = 2.0
    else:
        uses["new"][2]["envelope_sha256"] = uses["new"][0]["envelope_sha256"]
    checkpoint = tmp_path / "checkpoint.json"
    checkpoint.write_text(json.dumps(previous))
    document.update(complete)
    with pytest.raises(ValueError, match="checkpoint"):
        reconcile(rotation_progress=True, resume_from=checkpoint)


@pytest.mark.parametrize(
    "field", ["snapshot_pins", "raft_packages", "decoder_pins", "data_owners"]
)
@pytest.mark.parametrize("retained", [False, True])
def test_restart_evidence_requires_live_owner_in_same_scope(field, retained):
    pins = {"cluster": {"order": ["1"]}}
    member = ("cluster", "1")
    planned = {member: {"scope_id": "live", "stores": {"wal": "new"}}}
    copy = dict(object_id="wal", expected_sha256="a" * 64, wrapping_key_id="new")
    stale = ("old", "wal")
    with pytest.raises(ValueError, match="restart evidence"):
        evidence.voter_key_index(
            pins,
            planned,
            {"live": {"wal": copy}},
            history={member: {stale: copy}} if retained else None,
            **{field: {stale: object()}},
        )


@pytest.mark.parametrize("fault", ["duplicate", "retained", "key"])
def test_restart_index_requires_single_owner_and_audited_key(fault):
    pins = {"cluster": {"order": ["1", "2"]}}
    planned = {
        ("cluster", node): {"scope_id": "local", "stores": {node: "new"}}
        for node in ("1", "2")
    }
    stores = {
        node: dict(object_id=node, expected_sha256="a" * 64, wrapping_key_id="new")
        for node in ("1", "2")
    }
    history = {}
    if fault == "key":
        stores["2"]["wrapping_key_id"] = "old"
    elif fault == "duplicate":
        planned["cluster", "2"]["stores"]["1"] = "new"
    else:
        history["cluster", "2"] = {("local", "1"): stores["1"]}
    with pytest.raises(ValueError, match="restart"):
        evidence.voter_key_index(pins, planned, {"local": stores}, history=history)


@pytest.mark.parametrize("fault", ["missing", "empty", "mixed"])
def test_restart_wal_requires_consistent_snapshot_dependencies(fault):
    wal = ("local", "wal")
    packages = {}
    if fault == "empty":
        packages[wal] = []
    if fault == "mixed":
        packages[wal] = [("snapshot", {"snapshot_ref": "package"})]
    copy = dict(object_id="wal", expected_sha256="a" * 64, wrapping_key_id="new")
    with pytest.raises(ValueError, match="snapshot dependencies|mixed consensus"):
        evidence.voter_key_index(
            {"cluster": {"order": ["1"]}},
            {("cluster", "1"): {"scope_id": "local", "stores": {"wal": "new"}}},
            {"local": {"wal": copy}},
            snapshot_pins={wal: {"plan_sha256": "b" * 64}},
            raft_packages=packages,
            data_owners={wal: "quepaxa-wal/1/2/3"} if fault == "mixed" else None,
        )


def test_rotation_index_uses_cluster_order_and_every_store():
    pins = {"b": {"order": ["1"]}, "a": {"order": ["2", "1"]}}
    planned = {
        ("a", "1"): {"scope_id": "x", "stores": {"one": "k", "two": "other"}},
        ("a", "2"): {"scope_id": "x", "stores": {"three": "k"}},
        ("b", "1"): {"scope_id": "y", "stores": {"one": "k"}},
    }
    audited = {member["scope_id"]: {} for member in planned.values()}
    for member in planned.values():
        for ref, key in member["stores"].items():
            audited[member["scope_id"]][ref] = {
                "object_id": ref,
                "expected_sha256": "a" * 64,
                "wrapping_key_id": key,
            }
    uses = evidence.voter_key_index(pins, planned, audited)
    assert [
        (row["cluster"], row["voter"], row["restart_index"], row["ref"])
        for row in uses["k"]
    ] == [("a", "2", 0, "three"), ("a", "1", 1, "one"), ("b", "1", 0, "one")]
    assert [row["ref"] for row in uses["other"]] == ["two"]


def test_rotation_progress_requires_a_contiguous_recovered_prefix(
    rolling_plan, tmp_path
):
    plan, reports, document, reconcile = rolling_plan
    receipts = document["voters"].copy()
    final = document["final"].pop("cluster-1")
    checkpoint = tmp_path / "checkpoint.json"
    previous = None
    for count in range(4):
        document["voters"] = receipts[:count][::-1]
        progress = reconcile(rotation_progress=True, resume_from=previous)
        assert progress["status"] == evidence.PROGRESS
        assert "fleet" not in progress and "scopes" not in progress
        assert progress["report_sha256"] == plan["voter_recovery"]["sha256"]
        assert progress["version"] == 3
        assert progress["voter_key_index"] == {
            "new": [
                {
                    "cluster": "cluster-1",
                    "voter": str(n),
                    "restart_index": n - 1,
                    "scope_id": "local",
                    "ref": f"live-{n}",
                    "store_id": f"{n:02x}" * 16,
                    "envelope_sha256": f"{n:02x}" * 32,
                }
                for n in (1, 2, 3)
            ]
        }
        step = progress["clusters"]["cluster-1"]
        assert step["completed"] == ["1", "2", "3"][:count]
        assert len(step["receipt_sha256"]) == count
        assert step["final_sha256"] is None
        assert step["required_ready"] == ["1", "2", "3"]
        if count < 3:
            assert step["restart_inputs_sha256"] == canonical_json_sha256(
                {
                    "cluster": "cluster-1",
                    "rolling": plan["voter_recovery"]["rolling"]["cluster-1"],
                    "voter_key_index_sha256": canonical_json_sha256(
                        progress["voter_key_index"]
                    ),
                }
            )
            assert step["next_check"] == "before_restart"
            assert step["voter"] == str(count + 1)
            assert step["required_keys"] == ["new"]
            assert step["group_quorums"] == {"group-1": 2}
        else:
            assert step["next_check"] == "final_local_reads"
        checkpoint.write_text(json.dumps(progress))
        previous = checkpoint
        assert reconcile(rotation_progress=True, resume_from=previous) == progress
        assert reconcile()["status"] == evidence.UNVERIFIED
    document["final"]["cluster-1"] = final
    finished = reconcile(rotation_progress=True, resume_from=previous)
    assert finished["status"] == evidence.PROGRESS
    assert finished["clusters"]["cluster-1"]["next_check"] == "verify_retirement"
    assert finished["rotation_sha256"] == progress["rotation_sha256"]
    assert finished["plan_sha256"] == reconcile()["plan_sha256"]
    assert reconcile()["status"] == evidence.CLEAR
    with pytest.raises(ValueError, match="completed checkpoint"):
        reconcile(resume_from=checkpoint)
    checkpoint.write_text(json.dumps(finished))
    assert reconcile(resume_from=checkpoint) == reconcile()
    assert (
        reconcile(resume_from=checkpoint, dependency_manifest=True)["status"]
        == evidence.CLEAR
    )
    document["final"].clear()
    with pytest.raises(ValueError, match="history changed"):
        reconcile(rotation_progress=True, resume_from=checkpoint)


@pytest.mark.parametrize(
    "fault", ["gap", "early_final", "pending_store", "unknown", "audit"]
)
def test_rotation_progress_withholds_next_check_on_bad_evidence(rolling_plan, fault):
    plan, reports, document, reconcile = rolling_plan
    document["voters"] = document["voters"][:2]
    if fault != "early_final":
        document["final"].clear()
    if fault == "gap":
        document["voters"].pop(0)
    elif fault == "pending_store":
        plan["voter_recovery"]["roster"][-1]["stores"] = {"omitted": "new"}
    elif fault == "unknown":
        document["voters"][0]["voter"] = "unplanned"
    elif fault == "audit":
        reports["gcs"]["incomplete_reasons"].append("listing_failed")
    result = reconcile(rotation_progress=True)
    assert result["status"] == evidence.UNVERIFIED
    assert result["failures"] and "clusters" not in result


@pytest.mark.parametrize(
    "count,field,value",
    [
        (0, "voter", "3"),
        (1, "scope_id", "other"),
        (1, "restart_inputs_sha256", "ff" * 32),
        (2, "restart_inputs_sha256", None),
        (1, "required_keys", ["previous"]),
        (1, "required_ready", ["1", "2"]),
        (1, "group_quorums", {"group-1": 1}),
        (1, "group_quorums", {"group-1": 2.0}),
        (2, "required_keys", None),
        (3, "required_ready", ["1", "2"]),
        (3, "voter", "3"),
    ],
)
def test_rotation_resume_reconstructs_prior_restart_requirements(
    rolling_plan, tmp_path, count, field, value
):
    _, _, document, reconcile = rolling_plan
    complete = deepcopy(document)
    document["voters"] = document["voters"][:count]
    document["final"].clear()
    previous = reconcile(rotation_progress=True)
    checkpoint = tmp_path / "checkpoint.json"
    checkpoint.write_text(json.dumps(previous))
    document.update(complete)
    # A later verification may have more than one additional receipt.
    assert reconcile(rotation_progress=True, resume_from=checkpoint) == reconcile(
        rotation_progress=True
    )
    step = previous["clusters"]["cluster-1"]
    if value is None:
        del step[field]
    else:
        step[field] = value
    checkpoint.write_text(json.dumps(previous))
    with pytest.raises(ValueError, match="history changed"):
        reconcile(rotation_progress=True, resume_from=checkpoint)


@pytest.mark.parametrize("change", ["rollback", "receipt", "plan", "audit"])
def test_rotation_resume_rejects_rewritten_history(rolling_plan, tmp_path, change):
    plan, reports, document, reconcile = rolling_plan
    document["final"].clear()
    document["voters"].pop()
    checkpoint = tmp_path / "checkpoint.json"
    checkpoint.write_text(json.dumps(reconcile(rotation_progress=True)))
    if change == "rollback":
        document["voters"].pop()
    elif change == "receipt":
        document["voters"][0]["restart"]["after_process"] = "another"
        bind_process_observations(
            document,
            plan["voter_recovery"]["rolling"]["cluster-1"]["initial_processes"].copy(),
        )
    elif change == "plan":
        plan["voter_recovery"]["rolling"]["cluster-1"]["groups"]["group-2"] = {
            "voters": ["1", "2", "3"],
            "quorum": 2,
        }
    else:
        reports["local"]["copies"].reverse()
    assert reconcile(rotation_progress=True)["status"] == evidence.PROGRESS
    with pytest.raises(ValueError, match="changed"):
        reconcile(rotation_progress=True, resume_from=checkpoint)


def test_rotation_progress_cli_never_clears_a_retained_dependency(
    voter_plan, rolling_plan, tmp_path, capsys
):
    plan, reports, document, _ = rolling_plan
    publish = voter_plan[4]
    reports["local"]["copies"][0]["wrapping_key_id"] = (
        reports["gcs"]["retiring_keys"][0] + "/cryptoKeyVersions/3"
    )
    path = publish(document)
    assert verifier.main(["--rotation-progress", str(path)]) == 3
    progress = json.loads(capsys.readouterr().out)
    assert progress["retained_dependency"] is True
    checkpoint = tmp_path / "checkpoint.json"
    checkpoint.write_text(json.dumps(progress))
    assert (
        verifier.main(
            ["--rotation-progress", "--resume-from", str(checkpoint), str(path)]
        )
        == 3
    )
    assert json.loads(capsys.readouterr().out) == progress
    assert verifier.main([str(path)]) == 1
    assert json.loads(capsys.readouterr().out)["status"] == evidence.DEPENDENCY
    assert verifier.main(["--resume-from", str(checkpoint), str(path)]) == 1
    assert json.loads(capsys.readouterr().out)["status"] == evidence.DEPENDENCY
    assert (
        verifier.main(["--rotation-progress", "--dependency-manifest", str(path)]) == 2
    )
    assert json.loads(capsys.readouterr().out)["status"] == evidence.UNVERIFIED
    progress["clusters"]["cluster-1"]["receipt_sha256"][0] = "00" * 32
    checkpoint.write_text(json.dumps(progress))
    assert verifier.main(["--resume-from", str(checkpoint), str(path)]) == 2
    assert json.loads(capsys.readouterr().out)["status"] == evidence.UNVERIFIED


@pytest.mark.parametrize(
    "boundary", ["provider", "quorum", "file", "directory", "retry", "retirement"]
)
def test_cancelled_fleet_verification_resumes_only_after_fresh_audits(
    voter_plan, rolling_plan, tmp_path, monkeypatch, boundary
):
    _, _, document, _ = rolling_plan
    plan = voter_plan[4](document)
    prior, output = tmp_path / "prior", tmp_path / "next"

    def clock():
        return voter_plan[5]

    approved = evidence.reconcile(
        plan, clock, rotation_progress=True, checkpoint_out=prior
    )
    acknowledged = prior.read_bytes()
    progress = boundary != "retirement"
    options = {"resume_from": prior}
    if progress:
        options.update(rotation_progress=True, checkpoint_out=output)
    if boundary == "retry":
        evidence.reconcile(plan, clock, **options)
        options["retry_checkpoint"] = True
    observed = []
    report = evidence.match_report
    quorum = evidence.match_voter_recovery
    sync = os.fsync

    def audit(entry, *args):
        result = report(entry, *args)
        observed.append("provider" if entry["audit"] == evidence.GCS else "local")
        return result

    def verify(*args, **kwargs):
        result = quorum(*args, **kwargs)
        observed.append("quorum")
        return result

    def barrier(fd):
        sync(fd)
        observed.append("directory" if "file" in observed else "file")

    def check_current():
        cut = {"retry": "directory", "retirement": "quorum"}.get(boundary, boundary)
        if cut in observed:
            raise InterruptedError("operator cancelled")

    monkeypatch.setattr(evidence, "match_report", audit)
    monkeypatch.setattr(evidence, "match_voter_recovery", verify)
    monkeypatch.setattr(os, "fsync", barrier)
    with pytest.raises(InterruptedError, match="operator cancelled"):
        evidence.reconcile(plan, clock, check_current=check_current, **options)
    assert prior.read_bytes() == acknowledged
    assert ("quorum" in observed) == (boundary != "provider")
    assert ("file" in observed) == (boundary in {"file", "directory", "retry"})
    assert not list(tmp_path.glob(".rotation-*"))
    assert output.exists() == (boundary in {"directory", "retry"})
    if output.exists():
        original = output.stat()
        options["retry_checkpoint"] = True
    observed.clear()
    result = evidence.reconcile(plan, clock, **options)
    assert {"local", "provider", "quorum"} <= set(observed)
    assert prior.read_bytes() == acknowledged
    if progress:
        assert result == approved and output.read_bytes() == acknowledged
        if boundary in {"directory", "retry"}:
            assert os.path.samestat(original, output.stat())
    else:
        assert result["status"] == evidence.CLEAR


def test_cancelled_quorum_wait_keeps_last_checkpoint_until_verified_rejoin(
    rolling_plan, tmp_path, monkeypatch
):
    _, _, document, reconcile = rolling_plan
    first = document["voters"][0]
    document.update(voters=[], final={})
    prior, output = tmp_path / "prior", tmp_path / "next"
    before = reconcile(rotation_progress=True, checkpoint_out=prior)
    assert before["clusters"]["cluster-1"]["voter"] == "1"
    acknowledged = prior.read_bytes()
    document["voters"].append(first)
    first["restart"]["ready_during"] = ["2"]
    options = dict(rotation_progress=True, resume_from=prior, checkpoint_out=output)
    quorum = evidence.match_voter_recovery
    waiting = False

    def verify(*args, **kwargs):
        nonlocal waiting
        waiting = True
        return quorum(*args, **kwargs)

    def cancel():
        if waiting:
            raise InterruptedError("operator cancelled")

    with monkeypatch.context() as fault:
        fault.setattr(evidence, "match_voter_recovery", verify)
        with pytest.raises(InterruptedError, match="operator cancelled"):
            reconcile(**options, check_current=cancel)
    assert prior.read_bytes() == acknowledged and not output.exists()

    # Reapproval alone cannot turn the lost quorum into a restart decision.
    failed = reconcile(**options)
    assert failed["status"] == evidence.UNVERIFIED and "clusters" not in failed
    assert not output.exists()
    first["restart"]["ready_during"] = ["2", "3"]
    after = reconcile(**options)
    assert after["clusters"]["cluster-1"]["voter"] == "2"
    assert (
        prior.read_bytes() == acknowledged and json.loads(output.read_bytes()) == after
    )


def test_rotation_rechecks_provider_after_lease_renewal(
    voter_plan, rolling_plan, tmp_path, monkeypatch
):
    plan, _, document, _ = rolling_plan
    path = voter_plan[4](document)
    report = next(row["report"] for row in plan["scopes"] if row["id"] == "gcs")
    output = tmp_path / "progress"
    quorum = evidence.match_voter_recovery
    verified = False

    def verify(*args, **kwargs):
        nonlocal verified
        result = quorum(*args, **kwargs)
        verified = True
        return result

    def renew():
        if verified:
            replace_identical(tmp_path / report)

    monkeypatch.setattr(evidence, "match_voter_recovery", verify)
    with pytest.raises(ValueError, match="evidence changed"):
        evidence.reconcile(
            path,
            lambda: voter_plan[5],
            rotation_progress=True,
            checkpoint_out=output,
            check_current=renew,
        )
    assert not output.exists()


def test_rotation_cli_binds_retry_to_approved_plan(
    voter_plan, rolling_plan, tmp_path, capsys, monkeypatch
):
    _, _, document, _ = rolling_plan
    path = voter_plan[4](document)
    approved = path.read_bytes()
    expected = hashlib.sha256(approved).hexdigest()
    prior, output = tmp_path / "prior", tmp_path / "next"
    assert (
        verifier.main(
            ["--rotation-progress", "--checkpoint-out", str(prior), str(path)]
        )
        == 3
    )
    capsys.readouterr()
    args = [
        "--rotation-progress",
        "--resume-from",
        str(prior),
        "--checkpoint-out",
        str(output),
        "--retry-checkpoint",
        "--expect-plan-sha256",
        expected,
        str(path),
    ]
    report = evidence.match_report
    seen = []

    def revoke(entry, *args):
        result = report(entry, *args)
        seen.append(entry["id"])
        if entry["audit"] == evidence.GCS:
            path.write_bytes(approved + b" ")
        return result

    with monkeypatch.context() as fault:
        fault.setattr(evidence, "match_report", revoke)
        fault.setattr(
            evidence,
            "match_voter_recovery",
            lambda *a, **kw: pytest.fail(
                "withdrawn approval reached voter verification"
            ),
        )
        assert verifier.main(args) == 2
        assert "changed" in json.loads(capsys.readouterr().out)["reason"]
        assert "gcs" in seen
        seen.clear()
        assert verifier.main(args) == 2
        assert "unapproved" in json.loads(capsys.readouterr().out)["reason"]
        assert not seen and not output.exists()
    path.write_bytes(approved)
    assert verifier.main(args) == 3
    assert output.read_bytes() == prior.read_bytes() == capsys.readouterr().out.encode()


def test_retry_checkpoint_revalidates_ambiguous_publication(
    voter_plan, rolling_plan, tmp_path, monkeypatch, capsys
):
    from recovery import rolling

    path = tmp_path / "progress"
    _, _, document, _ = rolling_plan
    plan = voter_plan[4](document)
    args = ["--rotation-progress", "--checkpoint-out", str(path), str(plan)]

    sync = rolling.os.fsync
    synced = []

    def fail_directory(fd):
        if synced:
            raise OSError("directory sync failed")
        sync(fd)
        synced.append(fd)

    with monkeypatch.context() as faults:
        faults.setattr(rolling.os, "fsync", fail_directory)
        assert verifier.main(args) == 2
    original = path.stat()
    capsys.readouterr()

    assert verifier.main(["--retry-checkpoint", *args]) == 3
    assert capsys.readouterr().out == path.read_text()
    assert original.st_ino == path.stat().st_ino
    assert verifier.main(args) == 2
    assert verifier.main(["--retry-checkpoint", "--resume-from", str(path), *args]) == 2
    assert verifier.main(["--rotation-progress", "--retry-checkpoint", str(plan)]) == 2
    document["final"].clear()
    voter_plan[4](document)
    assert verifier.main(["--retry-checkpoint", *args]) == 2
    assert path.stat().st_ino == original.st_ino


@pytest.mark.parametrize("stage", ["file", "directory", "retry"])
@pytest.mark.parametrize(
    "source", ["plan", "report", "inventory", "resume", "voters", "expiry"]
)
def test_rotation_progress_rechecks_evidence_through_sync(
    voter_plan, rolling_plan, tmp_path, capsys, monkeypatch, stage, source
):
    plan, _, document, _ = rolling_plan
    path = voter_plan[4](document)
    prior = tmp_path / "prior.json"
    output = tmp_path / "next.json"
    assert (
        verifier.main(
            ["--rotation-progress", "--checkpoint-out", str(prior), str(path)]
        )
        == 3
    )
    args = [
        "--rotation-progress",
        "--resume-from",
        str(prior),
        "--checkpoint-out",
        str(output),
        str(path),
    ]
    if stage == "retry":
        assert verifier.main(args) == 3
        args.append("--retry-checkpoint")
    capsys.readouterr()
    scope = next(row for row in plan["scopes"] if row["id"] == "gcs")
    sources = {
        "plan": path,
        "report": tmp_path / scope["report"],
        "inventory": tmp_path / scope["inventory"],
        "resume": prior,
        "voters": voter_plan[3],
    }
    sync = os.fsync
    calls = 0

    class Expired(datetime):
        @classmethod
        def now(cls, tz):
            return datetime.now(tz) + timedelta(days=2)

    def change(fd):
        nonlocal calls
        sync(fd)
        calls += 1
        if calls == (1 if stage == "file" else 2):
            if source == "expiry":
                monkeypatch.setattr(verifier, "datetime", Expired)
            else:
                original = sources[source]
                replacement = tmp_path / "replacement"
                replacement.write_bytes(original.read_bytes())
                replacement.replace(original)

    monkeypatch.setattr(os, "fsync", change)
    assert verifier.main(args) == 2
    result = json.loads(capsys.readouterr().out)
    assert result["status"] == evidence.UNVERIFIED
    assert "clusters" not in result
    assert ("expired" if source == "expiry" else "changed") in result["reason"]
    assert output.exists() == (stage != "file")
    assert not list(tmp_path.glob(".rotation-*"))


def test_rotation_progress_publishes_only_verified_checkpoints(
    voter_plan, rolling_plan, tmp_path, capsys
):
    _, _, document, _ = rolling_plan
    path = voter_plan[4](document)
    first = tmp_path / "first.json"
    second = tmp_path / "second.json"
    command = ["--checkpoint-out", str(first), str(path)]
    assert verifier.main(command) == 2
    assert not first.exists()
    capsys.readouterr()
    assert verifier.main(["--rotation-progress", *command]) == 3
    original = first.read_bytes()
    assert original == capsys.readouterr().out.encode()
    assert first.stat().st_mode & 0o077 == 0
    resume = ["--rotation-progress", "--resume-from", str(first)]
    assert verifier.main([*resume, *command]) == 2
    assert json.loads(capsys.readouterr().out)["status"] == evidence.UNVERIFIED
    assert first.read_bytes() == original
    assert verifier.main([*resume, "--checkpoint-out", str(second), str(path)]) == 3
    assert second.read_bytes() == original
    assert not list(tmp_path.glob(".rotation-*"))
    invalid = tmp_path / "unverified.json"
    assert verifier.main([*resume, "--checkpoint-out", str(invalid), str(first)]) == 2
    assert not invalid.exists()


@pytest.mark.parametrize("failure", ["file", "rename", "directory"])
def test_rotation_checkpoint_publication_failure(
    voter_plan, rolling_plan, tmp_path, capsys, monkeypatch, failure
):
    from recovery import evidence as publication, rolling

    _, _, document, _ = rolling_plan
    path = voter_plan[4](document)
    output = tmp_path / "next.json"
    synced = []
    original_sync = rolling.os.fsync

    def sync(fd):
        stage = "directory" if synced else "file"
        if stage == failure:
            raise OSError("sync failed")
        original_sync(fd)
        synced.append(stage)

    def fail_rename(*args, **kwargs):
        raise OSError("rename failed")

    with monkeypatch.context() as faults:
        faults.setattr(rolling.os, "fsync", sync)
        if failure == "rename":
            faults.setattr(publication, "_publish_new_checkpoint", fail_rename)
        assert (
            verifier.main(
                ["--rotation-progress", "--checkpoint-out", str(output), str(path)]
            )
            == 2
        )
    assert json.loads(capsys.readouterr().out)["status"] == evidence.UNVERIFIED
    assert not list(tmp_path.glob(".rotation-*"))
    if failure == "directory":
        assert json.loads(output.read_text())["status"] == evidence.PROGRESS
    else:
        assert not output.exists()


def test_rotation_progress_tracks_each_cluster_independently(rolling_plan):
    plan, reports, document, _ = rolling_plan
    recovery = plan["voter_recovery"]
    pins = recovery["rolling"]
    pins["cluster-2"] = dict(deepcopy(pins["cluster-1"]), membership_sha256="de" * 32)
    pins["cluster-2"]["order"].reverse()
    planned = {
        (cluster, row["voter"]): dict(row, cluster=cluster, rollout=cluster)
        for cluster in pins
        for row in recovery["roster"]
    }
    first = document["voters"][0]
    result = evidence.check_rolling_recovery(
        pins,
        {},
        planned,
        {("cluster-1", "1"): first},
        {"local": (None, reports["local"])},
        set(plan["fleet_retiring_keys"]),
        evidence.timestamp(document["final"]["cluster-1"]["verified_at"]),
        key_index={},
        audited_stores={key: row["stores"] for key, row in planned.items()},
        progress=True,
    )
    assert result["cluster_count"] == result["group_count"] == 2
    assert result["steps"]["cluster-1"]["completed"] == ["1"]
    assert result["steps"]["cluster-1"]["voter"] == "2"
    assert result["steps"]["cluster-2"]["completed"] == []
    assert result["steps"]["cluster-2"]["voter"] == "3"


@pytest.mark.parametrize("source", ["resume", "voter"])
def test_rolling_pins_restart_inputs_before_first_audit(
    rolling_plan, tmp_path, monkeypatch, source
):
    plan, _, document, reconcile = rolling_plan
    document["voters"].clear()
    document["final"].clear()
    checkpoint = tmp_path / "checkpoint.json"
    checkpoint.write_text(json.dumps(reconcile(rotation_progress=True)))
    path = (
        checkpoint if source == "resume" else tmp_path / plan["voter_recovery"]["path"]
    )
    change_during_first_scope(monkeypatch, lambda: replace_identical(path))
    output = tmp_path / "next.json"

    def run():
        return reconcile(
            rotation_progress=True, resume_from=checkpoint, checkpoint_out=output
        )

    if source == "resume":
        with pytest.raises(ValueError, match="changed before reading"):
            run()
    else:
        assert run()["status"] == evidence.UNVERIFIED
    assert not output.exists()


def test_resume_rechecks_checkpoint_file_at_completion(
    rolling_plan, tmp_path, monkeypatch
):
    _, _, document, reconcile = rolling_plan
    document["voters"].clear()
    document["final"].clear()
    checkpoint = tmp_path / "checkpoint.json"
    checkpoint.write_text(json.dumps(reconcile(rotation_progress=True)))
    original = evidence.match_voter_recovery

    def replace(*args, **kwargs):
        result = original(*args, **kwargs)
        checkpoint.write_text("{}")
        return result

    monkeypatch.setattr(evidence, "match_voter_recovery", replace)
    with pytest.raises(ValueError, match="evidence changed"):
        reconcile(rotation_progress=True, resume_from=checkpoint)


@pytest.fixture
def mixed_snapshots(snapshot_plan, compute_plan, tmp_path):
    plan, reports, receipts, write, now = snapshot_plan
    _, _, _, _, publish, _ = compute_plan
    publish()
    compute = reports["compute"]
    _live_compute_volumes(plan, reports)
    for i, copy in enumerate(compute["copies"][2:], 2):
        receipts["copies"].append(
            restored_snapshot(
                plan,
                reports,
                tmp_path,
                i,
                "compute-" + copy["id"],
                "compute",
                dict(
                    project=compute["project"], resource=copy["resource"], id=copy["id"]
                ),
                kms_key_name=copy["kms_key_name"],
            )
        )

    def reconcile(**kwargs):
        publish()
        return evidence.reconcile(
            write(), lambda: now, dependency_manifest=True, **kwargs
        )

    return plan, reports, receipts["copies"], reconcile


@pytest.fixture
def detached_volumes(mixed_snapshots, tmp_path):
    plan, reports, receipts, reconcile = mixed_snapshots
    _handoff_ebs_volume(tmp_path, plan, reports, {"copies": receipts})
    uses = plan["voter_recovery"]["volume_uses"]
    # Keep one live GCP disk. Reopen the second disk and the EBS volume
    # against their own local audits alongside the four snapshot restores.
    disk = uses.pop()
    ebs = reports["ebs"]["volumes"][0]
    for scope, source, keys in (
        (
            "compute",
            disk["source"],
            dict(kms_key_name=reports["compute"]["copies"][1]["kms_key_name"]),
        ),
        (
            "ebs",
            dict(volume_id=ebs["volume_id"]),
            dict(kms_key_arn=ebs["kms_key_arn"], associated_kms_key_arns=[]),
        ),
    ):
        row = restored_snapshot(
            plan,
            reports,
            tmp_path,
            len(receipts),
            "detached-" + scope,
            scope,
            source,
            **keys,
        )
        receipts.append(row)
        uses.append(
            dict(
                scope_id=scope,
                source=deepcopy(source),
                use="retained",
                local_scope_id=row["local_scope_id"],
            )
        )
    return plan, reports, receipts, reconcile


def test_retained_volumes_need_independent_recovery_and_keep_inner_keys(
    detached_volumes,
):
    plan, reports, receipts, reconcile = detached_volumes
    result = reconcile()
    assert result["status"] == evidence.CLEAR, result
    assert result["fleet"]["snapshot_recovery"]["copy_count"] == 6
    assert (
        result["dependency_manifest"]["volume_uses"]
        == plan["voter_recovery"]["volume_uses"]
    )
    scopes = manifest_scopes(result)
    for row in receipts[-2:]:
        local = row["local_scope_id"]
        assert scopes[local]["restored_from"]["resource"] == row["source"]
        assert scopes[local]["resources"][0]["directory_use"] == "retained"
        reports[local]["copies"][0].update(wrapping_key_id="old", status="requires_key")
        reports[local]["status"] = evidence.DEPENDENCY
    result = reconcile()
    assert result["status"] == evidence.DEPENDENCY
    assert result["fleet"]["snapshot_recovery"]["status"] == "verified"
    key = next(k for k in result["fleet"]["keys"] if k["key"] == "old")
    assert {r["scope_id"] for r in key["dependencies"]} == {
        r["local_scope_id"] for r in receipts[-2:]
    }


@pytest.mark.parametrize(
    "fault",
    [
        "missing_register",
        "omitted_disk",
        "duplicate_source",
        "changed_id",
        "reused_store",
        "retained_as_live",
        "reused_mount",
        "swapped_mounts",
        "missing_recovery",
        "duplicate_recovery",
        "snapshot_as_volume",
        "volume_as_snapshot",
        "changed_key",
        "failed_read",
        "no_cold_reopen",
    ],
)
def test_volume_omissions_and_reused_evidence_block_retirement(detached_volumes, fault):
    plan, _, receipts, reconcile = detached_volumes
    voter = plan["voter_recovery"]
    uses = voter["volume_uses"]
    live, disk, volume = uses
    if fault == "missing_register":
        del voter["volume_uses"]
    elif fault == "omitted_disk":
        uses.remove(disk)
    elif fault == "duplicate_source":
        disk["source"] = live["source"]
    elif fault == "changed_id":
        disk["source"]["id"] = "9"
    elif fault == "reused_store":
        disk.update(use="live", local_scope_id="local", stores=live["stores"])
        receipts.pop(-2)
    elif fault == "retained_as_live":
        volume.update(use="live", stores=["primary"])
        receipts.pop()
    elif fault == "reused_mount":
        volume["local_scope_id"] = disk["local_scope_id"]
    elif fault == "swapped_mounts":
        volume["local_scope_id"], disk["local_scope_id"] = (
            disk["local_scope_id"],
            volume["local_scope_id"],
        )
    elif fault == "missing_recovery":
        receipts.pop()
    elif fault == "duplicate_recovery":
        receipts[-2] = receipts[-1]
    elif fault == "snapshot_as_volume":
        receipts[0]["source"] = {"volume_id": receipts[0]["source"]["snapshot_id"]}
    elif fault == "volume_as_snapshot":
        receipts[-1]["source"] = {"snapshot_id": volume["source"]["volume_id"]}
    elif fault == "changed_key":
        receipts[-2]["kms_key_name"] = None
    elif fault == "failed_read":
        receipts[-2]["data_verified"] = False
    elif fault == "no_cold_reopen":
        receipts[-1]["cold_reopen"] = False
    result = reconcile()
    assert result["status"] == evidence.UNVERIFIED, result
    assert all(k["status"] == evidence.UNVERIFIED for k in result["fleet"]["keys"])
    assert "dependency_manifest" not in result


def test_detached_volume_cannot_replace_immutable_standby_snapshot(detached_volumes):
    _, reports, receipts, _ = detached_volumes
    for row in receipts[-2:]:
        with pytest.raises(ValueError, match="immutable snapshot"):
            list(
                snapshot_audit.snapshot_identities(
                    reports[row["scope_id"]], row["source"]
                )
            )


def test_compute_and_aws_snapshot_recovery_preserves_inner_keys(mixed_snapshots):
    _, reports, rows, reconcile = mixed_snapshots
    rows.reverse()
    result = reconcile()
    assert result["status"] == evidence.CLEAR, result
    recovery = result["fleet"]["snapshot_recovery"]
    assert recovery["copy_count"] == recovery["envelope_count"] == 4
    scopes = manifest_scopes(result)
    for row in rows:
        provider = scopes[row["scope_id"]]
        assert row["source"] in [r["resource"] for r in provider["resources"]]
        assert scopes[row["local_scope_id"]]["restored_from"] == {
            "scope_id": row["scope_id"],
            "resource": row["source"],
            "snapshot_recovery_sha256": recovery["sha256"],
            "restored_at": row["restored_at"],
            "recovered_at": row["recovered_at"],
        }
        for resource in scopes[row["local_scope_id"]]["resources"]:
            if resource["resource"]["format"] == "directory_key":
                assert resource["directory_use"] == "retained"
                assert "voter_recovery" not in resource
    assert "restored_from" not in scopes["local"]
    restored = reports["restored-compute-4"]
    restored["copies"][0].update(wrapping_key_id="old", status="requires_key")
    restored["status"] = evidence.DEPENDENCY
    result = reconcile()
    assert result["status"] == evidence.DEPENDENCY
    assert result["fleet"]["snapshot_recovery"]["status"] == "verified"
    resources = manifest_scopes(result)["restored-compute-4"]["resources"]
    assert resources[0]["components"][0]["matched_retiring_keys"] == ["old"]


@pytest.mark.parametrize(
    "fault",
    [
        "missing",
        "duplicate",
        "project",
        "resource",
        "id",
        "disk",
        "key",
        "provider",
        "shared_mount",
        "cold_reopen",
        "unverified_inventory",
        "digest",
        "old_restore",
    ],
)
def test_compute_snapshot_requires_independent_restored_copy(mixed_snapshots, fault):
    _, reports, rows, reconcile = mixed_snapshots
    row = rows[-1]
    if fault == "missing":
        rows.pop()
    elif fault == "duplicate":
        rows[-1] = rows[-2]
    elif fault in {"project", "resource", "id"}:
        row["source"][fault] += "1"
    elif fault == "disk":
        row["source"].update(resource="zones/us-west1-a/disks/data", id="1")
    elif fault == "key":
        row["kms_key_name"] = row["kms_key_name"].rsplit("/", 1)[0] + "/3"
    elif fault == "provider":
        row["kms_key_arn"] = row.pop("kms_key_name")
    elif fault == "shared_mount":
        for name in ("local_scope_id", "local_inventory_sha256"):
            row[name] = rows[0][name]
    elif fault == "cold_reopen":
        row["cold_reopen"] = False
    elif fault == "unverified_inventory":
        reports["compute"]["incomplete_reasons"] = ["missing snapshot region"]
    elif fault == "digest":
        row["inventory_sha256"] = "ab" * 32
    elif fault == "old_restore":
        row["restored_at"] = "2001-01-01T00:00:00Z"
    result = reconcile()
    assert result["status"] == evidence.UNVERIFIED
    assert result["fleet"]["snapshot_recovery"]["status"] == evidence.UNVERIFIED
    assert "dependency_manifest" not in result


def test_compute_snapshot_recovery_without_aws(mixed_snapshots, backup_plan):
    plan, reports, rows, reconcile = mixed_snapshots
    archive = backup_plan[3]
    archive["copies"] = [c for c in archive["copies"] if c["scope_id"] != "s3"]
    rows[:] = [r for r in rows if r["scope_id"] == "compute"]
    for name in ("restored-ebs", "restored-vaults"):
        del plan["voter_recovery"]["retained_directories"][name]
    plan["scopes"] = [
        s
        for s in plan["scopes"]
        if s["id"]
        in {"local", "gcs", "compute", "restored-compute-3", "restored-compute-4"}
    ]
    plan["fleet_retiring_keys"] = sorted(
        {k for s in plan["scopes"] for k in s["retiring_keys"]}
    )
    result = reconcile()
    assert result["status"] == evidence.CLEAR, result
    assert result["fleet"]["snapshot_recovery"]["copy_count"] == 2
    # A current local envelope cannot clear a retiring version of the provider key.
    compute = reports["compute"]
    target = compute["retiring_keys"][0]
    compute["copies"][-1].update(kms_key_name=target, required_retiring_keys=[target])
    compute["status"] = evidence.DEPENDENCY
    rows[-1]["kms_key_name"] = target
    result = reconcile()
    assert result["status"] == evidence.DEPENDENCY
    assert result["fleet"]["snapshot_recovery"]["status"] == "verified"


def test_compute_snapshot_without_cmek_still_requires_a_restore(mixed_snapshots):
    plan, reports, rows, reconcile = mixed_snapshots
    entry = next(s for s in plan["scopes"] if s["id"] == "compute")
    entry["scope"]["require_cmek"] = reports["compute"]["require_cmek"] = False
    reports["compute"]["copies"][-1]["kms_key_name"] = None
    rows[-1]["kms_key_name"] = None
    result = reconcile()
    assert result["status"] == evidence.CLEAR
    assert result["fleet"]["snapshot_recovery"]["copy_count"] == 4
    del rows[-1]["kms_key_name"]
    assert reconcile()["status"] == evidence.UNVERIFIED


def test_artifact_plan_cannot_omit_compute_snapshots(mixed_snapshots, artifact_plan):
    _, _, rows, reconcile = mixed_snapshots
    plan, _, write, _ = artifact_plan
    write()
    assert plan["version"] == 7
    result = reconcile()
    assert result["status"] == evidence.DEPENDENCY
    assert result["fleet"]["artifact_recovery"]["copy_count"] == 3
    assert result["fleet"]["snapshot_recovery"]["copy_count"] == 4
    rows.pop()
    assert reconcile()["status"] == evidence.UNVERIFIED


@pytest.mark.parametrize(
    "fault",
    [
        None,
        "missing",
        "duplicate",
        "digest",
        "shared_path",
        "live_envelope",
        "nested_path",
    ],
)
@pytest.mark.parametrize("fmt", ["directory_wal_segment", "directory_index_artifact"])
def test_shared_snapshot_checks_each_retained_payload(
    snapshot_plan, tmp_path, fmt, fault
):
    plan, reports, recovery, publish, now = snapshot_plan
    entries = {s["id"]: s for s in plan["scopes"]}
    first, second = recovery["copies"]

    def inventory(scope):
        return json.loads((tmp_path / entries[scope]["inventory"]).read_bytes())

    def repin(scope, doc):
        raw = json.dumps(doc).encode()
        (tmp_path / entries[scope]["inventory"]).write_bytes(raw)
        digest = hashlib.sha256(raw).hexdigest()
        entries[scope]["inventory_sha256"] = reports[scope]["inventory_sha256"] = digest
        return digest

    # EBS and the vault refer to the same immutable snapshot. Both mounts
    # contain the same directory.key, even when the payload audit differs.
    vault = inventory("vaults")
    arn = "arn:aws:ec2:us-west-2::snapshot/snap-abcd1234"
    for doc in vault, reports["vaults"]:
        doc["vaults"][0]["recovery_points"][0]["recovery_point_arn"] = arn
    second["source"]["recovery_point_arn"] = arn
    second["inventory_sha256"] = repin("vaults", vault)
    original = reports[first["local_scope_id"]]["copies"][0]
    for receipt in first, second:
        local = receipt["local_scope_id"]
        audit = reports[local]
        doc = inventory(local)
        audit["copies"][0].update(original)
        doc["copies"][0]["sha256"] = original["expected_sha256"]
        if fmt == "directory_wal_segment":
            fields = dict(lane="main", segment=9)
            details = dict(wal_cipher_counts={"aes256-gcm": 1})
        else:
            fields = dict(kind="text_segment", artifact_id=2, index_name="body")
            details = dict(index_cipher="aes256-gcm")
        item = dict(
            format=fmt,
            ref="payload-" + local,
            **fields,
            envelope_sha256=original["expected_sha256"],
        )
        source = local + "/payload"
        envelope = local + "/directory.key"
        digest = hashlib.sha256(b"payload").hexdigest()
        count = 1
        if receipt is second:
            if fault == "digest":
                digest = hashlib.sha256(b"changed").hexdigest()
            elif fault == "missing":
                count = 0
            elif fault == "duplicate":
                count = 2
            elif fault == "shared_path":
                source = first["local_scope_id"] + "/payload"
            elif fault == "nested_path":
                source = first["local_scope_id"] + "/other/payload"
            elif fault == "live_envelope":
                envelope = "replica/1/directory.key"
        for n in range(count):
            item["ref"] += str(n)
            doc["copies"].append(
                dict(
                    **item,
                    path=source + str(n),
                    envelope=envelope,
                    owner="voter",
                    sha256=digest,
                )
            )
            audit["copies"].append(
                dict(
                    **item,
                    **details,
                    expected_sha256=digest,
                    object_id=original["object_id"],
                    wrapping_key_id="new",
                    status="verified_other_key",
                )
            )
        receipt["local_inventory_sha256"] = repin(local, doc)
    result = evidence.reconcile(publish(), lambda: now, dependency_manifest=True)
    assert result["fleet"]["unverified_scopes"] == []
    assert result["fleet"]["voter_recovery"]["status"] == "verified"
    if fault:
        assert result["status"] == evidence.UNVERIFIED
        assert result["fleet"]["snapshot_recovery"]["status"] == evidence.UNVERIFIED
        assert "dependency_manifest" not in result
    else:
        assert result["status"] == evidence.CLEAR, result
        assert result["fleet"]["snapshot_recovery"]["status"] == "verified"


@pytest.mark.parametrize("ref", ["lake", "cdc"])
def test_compute_restored_artifact_requires_its_own_mount(
    mixed_snapshots, artifact_plan, tmp_path, ref
):
    plan, reports, rows, reconcile = mixed_snapshots
    _, artifact_report, write, _ = artifact_plan
    entries = {s["id"]: s for s in plan["scopes"]}
    local = rows[-1]["local_scope_id"]
    inventory = tmp_path / entries[local]["inventory"]
    doc = json.loads(inventory.read_bytes())
    roots = json.loads((tmp_path / entries["roots"]["inventory"]).read_bytes())
    item = next(row for row in roots["copies"] if row["ref"] == ref)
    doc["copies"].append(item)
    audit = reports[local]
    audit["copies"].append(
        next(r for r in reports["roots"]["copies"] if r["ref"] == ref)
    )
    proof = next(r for r in artifact_report["copies"] if r["ref"] == ref)
    receipt = dict(proof, scope_id=local)
    artifact_report["copies"].append(receipt)

    def check(path):
        item["path"] = path
        raw = json.dumps(doc).encode()
        inventory.write_bytes(raw)
        digest = hashlib.sha256(raw).hexdigest()
        entries[local]["inventory_sha256"] = audit["inventory_sha256"] = digest
        receipt["inventory_sha256"] = rows[-1]["local_inventory_sha256"] = digest
        write()
        return reconcile()

    # Independently verified copies with equal bytes must use disjoint mounts.
    result = check(ref)
    assert result["fleet"]["artifact_recovery"]["status"] == "verified"
    assert result["fleet"]["snapshot_recovery"]["status"] == evidence.UNVERIFIED
    assert "dependency_manifest" not in result
    result = check(local + "/" + ref)
    assert result["status"] == evidence.DEPENDENCY
    assert result["fleet"]["snapshot_recovery"]["status"] == "verified"
    mounted = manifest_scopes(result)[local]
    assert mounted["restored_from"]["scope_id"] == "compute"
    resource = next(r for r in mounted["resources"] if r["resource"]["ref"] == ref)
    assert resource["components"][0]["matched_retiring_keys"] == ["previous"]


@pytest.fixture
def mounted_plan(mixed_snapshots, voter_plan, backup_plan, tmp_path):
    plan, reports, receipts, reconcile = mixed_snapshots
    plan["snapshot_recovery"]["verify_mounted_files"] = True
    entries = {s["id"]: s for s in plan["scopes"]}
    # The same verifier process sees live and restored paths, even for
    # copies whose original audits were performed by different workers.
    inventory = tmp_path / entries["local"]["inventory"]
    doc = json.loads(inventory.read_bytes())
    local = reports["local"]
    copies = {copy["ref"]: copy for copy in local["copies"]}
    voters = voter_plan[2]
    for item in doc["copies"]:
        ref = item["ref"]
        if ref == "live-1":
            item["path"] = "replica/data-apply-groups/1/directory.key"
        path = tmp_path / item["path"]
        path.parent.mkdir(exist_ok=True, parents=True)
        path.write_bytes(b"mirror" if item["format"] == "afe" else ref.encode())
        digest = hashlib.sha256(path.read_bytes()).hexdigest()
        item["sha256"] = copies[ref]["expected_sha256"] = digest
        if item["format"] == "afe":
            for row in backup_plan[3]["copies"]:
                if row["source"].get("ref") == ref:
                    row["sha256"] = digest
        else:
            for voter in voters:
                if ref in voter["stores"]:
                    voter["stores"][ref]["envelope_sha256"] = digest
    inventory.write_text(json.dumps(doc))
    pin = hashlib.sha256(inventory.read_bytes()).hexdigest()
    entries["local"]["inventory_sha256"] = local["inventory_sha256"] = pin
    for row in voters + backup_plan[3]["copies"]:
        if row["scope_id"] == "local":
            row["inventory_sha256"] = pin
    for row in receipts:
        scope = row["local_scope_id"]
        root = tmp_path / scope
        root.mkdir()
        content = scope.encode()
        (root / "directory.key").write_bytes(content)
        digest = hashlib.sha256(content).hexdigest()
        entry = entries[scope]
        audit = reports[scope]
        inventory = tmp_path / entry["inventory"]
        doc = json.loads(inventory.read_bytes())
        doc["copies"][0]["sha256"] = audit["copies"][0]["expected_sha256"] = digest
        raw = json.dumps(doc).encode()
        inventory.write_bytes(raw)
        pin = hashlib.sha256(raw).hexdigest()
        entry["inventory_sha256"] = audit["inventory_sha256"] = row[
            "local_inventory_sha256"
        ] = pin
    return plan, reconcile


@pytest.mark.parametrize(
    "fault",
    [
        None,
        "external",
        "other_restore",
        "live",
        "symlink",
        "missing",
        "changed",
        "extra",
        "missing_live",
        "extra_artifact",
        "missing_session_key",
        "missing_table_keys",
        "missing_repaired_graph_key",
        "missing_sparse_key",
    ],
)
def test_verify_physical_snapshot_mounts(mounted_plan, tmp_path, fault):
    _, reconcile = mounted_plan
    root = tmp_path / "restored-compute-4"
    key = root / "directory.key"
    current = root / "current"
    current.write_bytes(b"payload")
    # Internal Raft links are legitimate when every link is accounted for.
    (root / "retained").hardlink_to(current)
    if fault == "external":
        (tmp_path / "outside").hardlink_to(current)
    elif fault == "other_restore":
        (tmp_path / "restored-ebs" / "shared").hardlink_to(current)
    elif fault == "live":
        (tmp_path / "replica" / "shared").hardlink_to(current)
    elif fault == "symlink":
        (root / "alias").symlink_to(current)
    elif fault == "missing":
        key.unlink()
    elif fault == "changed":
        key.write_bytes(b"replacement")
    elif fault == "extra":
        (root / "nested").mkdir()
        (root / "nested" / "directory.key").write_bytes(b"extra")
    elif fault == "missing_live":
        (tmp_path / "daily.afe").unlink()
    elif fault == "extra_artifact":
        (root / "artifact.key").write_bytes(b"unknown")
    elif fault == "missing_session_key":
        (root / "api-transaction-sessions").mkdir()
        (root / "api-transaction-sessions" / "wal.protection").touch()
    elif fault == "missing_table_keys":
        (root / "table-directory-key.enrolled").touch()
    elif fault in ("missing_repaired_graph_key", "missing_sparse_key"):
        # No table enrollment marker survived. A key at the volume root
        # cannot satisfy an index marker inside a different primary.
        primary = root / "group-7/table-db"
        index = primary / (
            "indexes/terms"
            if fault == "missing_sparse_key"
            else ".repair-shadow-123-0/indexes/links/reverse"
        )
        index.mkdir(parents=True)
        (index / "wal.protection").touch()
    result = reconcile()
    outcome = result["fleet"]["snapshot_recovery"]
    if fault:
        assert result["status"] == outcome["status"] == evidence.UNVERIFIED
        assert all(
            row["status"] == evidence.UNVERIFIED for row in result["fleet"]["keys"]
        )
        assert "dependency_manifest" not in result
    else:
        assert result["status"] == evidence.CLEAR, outcome
        assert outcome["mounted_files"]["verified_envelopes"] == 4
        assert outcome["mounted_files"]["checked_entries"] == 21


def _destroyed_detached_copy(mixed_snapshots, tmp_path, capsys, relative):
    plan, reports, _, _ = mixed_snapshots
    retired = tmp_path / relative
    entry = dict(
        id="detached",
        audit=evidence.LOCAL,
        scope=dict(repository_roots=[]),
        inventory="detached.inventory.json",
        report="detached.json",
        retiring_keys=["old"],
        retiring_archive_ciphers=[],
        retained_roots={str(retired): dict(kind="aflite", refs=["expired"])},
    )
    plan["scopes"].append(entry)
    item = dict(
        ref="expired",
        format="aflite",
        path=relative,
        sha256=hashlib.sha256(b"expired").hexdigest(),
        disposition="destroyed",
    )
    audit, _, _ = _audit_cleanup(entry, [item], tmp_path, capsys)
    # The fixture's fleet clock was captured before this new audit.
    audit["started_at"] = audit["completed_at"] = reports["local"]["completed_at"]
    reports["detached"] = audit
    return retired


@pytest.mark.parametrize(
    "relative",
    ["removed.aflite", "replica/removed.aflite", "restored-ebs/removed.aflite"],
)
def test_mounted_fleet_rechecks_detached_destruction(
    mounted_plan, mixed_snapshots, tmp_path, capsys, relative
):
    plan, reconcile = mounted_plan
    retired = _destroyed_detached_copy(mixed_snapshots, tmp_path, capsys, relative)
    if relative.startswith("restored-ebs/"):
        # Another mount's missing file cannot discharge this obligation.
        result = reconcile()
        assert result["status"] == evidence.UNVERIFIED
        assert "overlapping restored" in result["fleet"]["snapshot_recovery"]["reason"]
        return
    assert reconcile()["status"] == evidence.CLEAR
    retired.write_bytes(b"expired")
    result = reconcile()
    assert (
        result["status"]
        == result["fleet"]["snapshot_recovery"]["status"]
        == evidence.UNVERIFIED
    )
    assert "dependency_manifest" not in result
    del plan["snapshot_recovery"]["verify_mounted_files"]
    assert reconcile()["status"] == evidence.CLEAR


@pytest.mark.parametrize("stage", ["decision", "publication"])
@pytest.mark.parametrize("during", ["inventories", "plan"])
def test_destroyed_copy_returning_during_final_evidence_walk_blocks_retirement(
    mounted_plan, mixed_snapshots, tmp_path, capsys, monkeypatch, stage, during
):
    plan, reconcile = mounted_plan
    retired = _destroyed_detached_copy(
        mixed_snapshots, tmp_path, capsys, "removed.aflite"
    )
    # A complete fleet check sees both inventories in a single pass. The
    # absent leaf is outside every tree that can pin its parent listing.
    inventories = {
        tmp_path / entry["inventory"]
        for entry in plan["scopes"]
        if entry["id"] in ("detached", "local")
    }
    assert len(inventories) == 2
    if stage == "publication":
        checks = []
        assert reconcile(retain_check=checks.append)["status"] == evidence.CLEAR
        (finish,) = checks
    else:
        finish = reconcile
    check = evidence.current_generations
    walked = False

    def reappear(sources):
        nonlocal walked
        current = check(sources)
        paths = {path for path, _ in sources}
        if inventories <= paths:
            walked = True
        if walked and (during == "inventories" or tmp_path / "plan.json" in paths):
            retired.write_bytes(b"expired")
            walked = False
        return current

    monkeypatch.setattr(evidence, "current_generations", reappear)
    with pytest.raises(ValueError, match="mounted payload claimed destroyed"):
        finish()
    assert retired.is_file()


@pytest.mark.parametrize(
    "fault", [None, "changed", "retained", "extra", "marker_only", "directory"]
)
def test_mounted_live_envelopes_match_local_inventory(mounted_plan, tmp_path, fault):
    _, reconcile = mounted_plan
    group = tmp_path / "replica/data-apply-groups/1"
    key = group / "directory.key"
    if fault is None:
        (group / "wal.protection").touch()
    elif fault == "changed":
        key.write_bytes(b"wrong!")
    elif fault == "retained":
        (tmp_path / "directory.key").write_bytes(b"replacement")
    elif fault == "extra":
        (group.parent / "2").mkdir()
        (group.parent / "2/directory.key").write_bytes(key.read_bytes())
    elif fault == "marker_only":
        (group.parent / "2").mkdir()
        (group.parent / "2/wal.protection").touch()
    elif fault == "directory":
        key.unlink()
        key.mkdir()
    result = reconcile()
    outcome = result["fleet"]["snapshot_recovery"]
    if fault:
        assert result["status"] == outcome["status"] == evidence.UNVERIFIED
        assert "dependency_manifest" not in result
    else:
        assert result["status"] == evidence.CLEAR, outcome
        assert outcome["mounted_files"]["verified_local_envelopes"] == 4
        assert outcome["mounted_files"]["verified_local_payloads"] == 2


@pytest.mark.parametrize(
    "relative",
    [
        "replica/data-apply-groups/1/directory.key",
        "replica/2/directory.key",
        "replica/3/directory.key",
        "restored-compute-4/directory.key",
        "restored-ebs/directory.key",
        "daily.afe",
        "offline.afe",
    ],
)
def test_mounted_rolling_resume_rechecks_envelopes_and_archives(
    mounted_plan, voter_plan, backup_plan, snapshot_plan, tmp_path, relative
):
    plan, _ = mounted_plan
    plan["scopes"] = [
        scope for scope in plan["scopes"] if scope["id"] not in {"s3", "gcs"}
    ]
    local_rolling_summary(backup_plan[3], 2)
    snapshot_plan[3]()
    _, _, document, reconcile = make_rolling_plan(voter_plan)
    voters = document["voters"]
    document["voters"] = voters[:1]
    document["final"].clear()
    first = reconcile(rotation_progress=True)
    assert first["status"] == evidence.PROGRESS, first
    checkpoint = tmp_path / "progress.json"
    checkpoint.write_text(json.dumps(first))
    document["voters"] = voters[:2]
    options = {"rotation_progress": True, "resume_from": checkpoint}
    resumed = reconcile(**options)
    assert resumed["status"] == evidence.PROGRESS, resumed
    assert resumed["clusters"]["cluster-1"]["voter"] == "3"
    target = tmp_path / relative
    target.write_bytes(bytes(target.stat().st_size))
    rejected = reconcile(**options)
    assert rejected["status"] == evidence.UNVERIFIED, rejected
    assert "clusters" not in rejected
    assert [failure["check"] for failure in rejected["failures"]] == [
        "snapshot_recovery"
    ]


def test_live_restart_inventory_stays_pinned_through_checkpoint(
    mounted_plan, voter_plan, backup_plan, tmp_path, monkeypatch
):
    plan, _ = mounted_plan
    plan["version"] = 5
    del plan["snapshot_recovery"]
    plan["voter_recovery"]["retained_directories"] = {"local": ["generation"]}
    local_rolling_summary(backup_plan[3], 2)
    backup_plan[5]()
    _, _, document, reconcile = make_rolling_plan(voter_plan, "local")
    document.update(voters=[], final={})
    recovery = plan["voter_recovery"]
    for bad in (False, 1, None):
        recovery["verify_restart_files"] = bad
        with pytest.raises(ValueError, match="restart file verification"):
            reconcile(rotation_progress=True)
    recovery["verify_restart_files"] = True
    # Mutable user data on a serving replica is outside this targeted check.
    peer = tmp_path / "replica/3/directory.key"
    peer.with_name("current.log").write_bytes(b"live")
    checkpoint = tmp_path / "before-restart.json"
    options = dict(rotation_progress=True, checkpoint_out=checkpoint)
    original = peer.read_bytes()
    peer.write_bytes(b"changed")
    rejected = reconcile(**options)
    assert rejected["status"] == evidence.UNVERIFIED, rejected
    assert not checkpoint.exists()
    peer.write_bytes(original)

    publish = evidence.publish_checkpoint

    def replace_peer(*args, **kwargs):
        # Identical bytes on a different generation invalidate a pending cut.
        staged = tmp_path / "new-peer"
        staged.write_bytes(original)
        staged.replace(peer)
        return publish(*args, **kwargs)

    with monkeypatch.context() as patch:
        patch.setattr(evidence, "publish_checkpoint", replace_peer)
        with pytest.raises(ValueError, match="evidence changed"):
            reconcile(**options)
    assert not checkpoint.exists()
    # Resolve every retained file before opening the live checkpoint
    # interval. Reading a large archive after this point can outlive it.
    phases = []
    audit = evidence.RestartFiles.check_fleet
    check = evidence.check_rolling_recovery

    def audited(*args, **kwargs):
        result = audit(*args, **kwargs)
        phases.append("inventory")
        return result

    def sample(*args, **kwargs):
        phases.append("rolling")
        return check(*args, **kwargs)

    with monkeypatch.context() as patch:
        patch.setattr(evidence.RestartFiles, "check_fleet", audited)
        patch.setattr(evidence, "check_rolling_recovery", sample)
        verified = reconcile(**options)
    assert phases == ["inventory", "rolling"]
    assert verified["status"] == evidence.PROGRESS
    assert json.loads(checkpoint.read_bytes()) == verified


@pytest.mark.parametrize("voter_plan", [4], indirect=True)
def test_live_quepaxa_cursor_moves_after_checkpoint_rename(
    mounted_plan, voter_plan, backup_plan, tmp_path, monkeypatch
):
    plan, _ = mounted_plan
    plan["version"] = 5
    del plan["snapshot_recovery"]
    plan["voter_recovery"].update(
        retained_directories={"local": ["generation"]}, verify_restart_files=True
    )
    rolling = make_rolling_plan(voter_plan, "local")
    _, _, document, reconcile = rolling
    pin, _ = _configure_handoff(voter_plan, rolling, "quepaxa", True, False)
    document.update(voters=[], final={})
    (scope,) = plan["scopes"]
    inventory = tmp_path / scope["inventory"]
    items = json.loads(inventory.read_bytes())
    cursors = {}
    for voter in pin["order"]:
        copy = next(row for row in items["copies"] if row["ref"] == "live-" + voter)
        root = tmp_path / f"replica/{voter}/group-17/node-{voter}"
        key = root / "wal/directory.key"
        key.parent.mkdir(parents=True)
        (tmp_path / copy["path"]).rename(key)
        copy["path"] = str(key.relative_to(tmp_path))
        cursors[voter] = root / "quepaxa-applied.v1"
        cursors[voter].write_bytes(bytes.fromhex(_checkpoint(7)))
    inventory.write_text(json.dumps(items))
    _bind_live_owners(voter_plan, {})
    for row in backup_plan[3]["copies"]:
        row["inventory_sha256"] = scope["inventory_sha256"]
    backup_plan[5]()
    prior = tmp_path / "prior.json"
    options = dict(rotation_progress=True)
    initial = reconcile(**options, checkpoint_out=prior)
    assert initial["status"] == evidence.PROGRESS, initial
    options["resume_from"] = prior
    rejected = tmp_path / "unacknowledged.json"
    sync = os.fsync

    def advance(fd):
        sync(fd)
        if rejected.exists():
            cursors["2"].write_bytes(bytes.fromhex(_checkpoint(8)))

    with monkeypatch.context() as patch:
        patch.setattr(os, "fsync", advance)
        with pytest.raises(
            ValueError,
            match="application checkpoint changed during fleet reconciliation",
        ):
            reconcile(**options, checkpoint_out=rejected)
    original = rejected.read_bytes()
    assert json.loads(original) == initial
    # A fresh attempt must re-audit every peer, even one whose cursor stayed put.
    peer = cursors["3"].parent / "wal/directory.key"
    key = peer.read_bytes()
    peer.write_bytes(b"unapproved")
    fresh = tmp_path / "fresh.json"
    assert reconcile(**options, checkpoint_out=fresh)["status"] == evidence.UNVERIFIED
    assert not fresh.exists()
    peer.write_bytes(key)
    verified = reconcile(**options, checkpoint_out=fresh)
    assert verified == json.loads(fresh.read_bytes())
    assert verified["voter_key_index"] == initial["voter_key_index"]
    assert verified["clusters"]["cluster-1"]["mounted_data_checkpoints"]["2"] == {
        "17": _checkpoint(8)
    }
    assert rejected.read_bytes() == original == prior.read_bytes()

    # A cursor change cannot turn an independently failed backup into
    # the isolated race that permits the operator to repeat verification.
    backup_plan[3]["copies"][0]["data_verified"] = False
    backup_plan[5]()
    check = evidence.check_rolling_recovery

    def after_sample(*args, **kwargs):
        result = check(*args, **kwargs)
        cursors["2"].write_bytes(bytes.fromhex(_checkpoint(9)))
        return result

    monkeypatch.setattr(evidence, "check_rolling_recovery", after_sample)
    blocked = tmp_path / "blocked.json"
    failed = reconcile(**options, checkpoint_out=blocked)
    assert not blocked.exists()
    assert failed["status"] == evidence.UNVERIFIED
    assert {row["check"] for row in failed["failures"]} == {
        "backup_recovery",
        "voter_recovery",
    }


def test_local_only_rolling_mount_rechecks_pinned_copies(
    mounted_plan, voter_plan, backup_plan, tmp_path, monkeypatch
):
    plan, _ = mounted_plan
    plan["version"] = 5
    del plan["snapshot_recovery"]
    plan["voter_recovery"]["retained_directories"] = {"local": ["generation"]}
    plan["voter_recovery"]["verify_mounted_files"] = True
    local_rolling_summary(backup_plan[3], 2)
    backup_plan[5]()
    _, _, _, reconcile = make_rolling_plan(voter_plan, "local")
    result = reconcile(dependency_manifest=True)
    assert result["status"] == evidence.CLEAR, result
    counts = result["fleet"]["voter_recovery"]["mounted_files"]
    assert counts["verified_local_envelopes"] == 4
    assert counts["verified_local_payloads"] == 2
    archive = tmp_path / "offline.afe"
    index = evidence.key_reference_index

    def change_archive(scopes):
        result = index(scopes)
        archive.write_bytes(b"other!")
        return result

    with monkeypatch.context() as changes:
        changes.setattr(evidence, "key_reference_index", change_archive)
        with pytest.raises(ValueError, match="mounted snapshot changed"):
            reconcile(dependency_manifest=True)
    progress = reconcile(rotation_progress=True)
    assert progress["status"] == evidence.UNVERIFIED
    assert "clusters" not in progress


@pytest.mark.parametrize("provider", ["local", "compute", "ebs", "vaults"])
@pytest.mark.parametrize(
    "member",
    [
        "12-3/archive.v1.json",
        "12-3/quepaxa-handoff-archive.v1",
        ".pending-12-3/quepaxa-handoff-archive.v1.partial",
        ".pending-12-3/quepaxa-handoff-archive.v1",
    ],
)
def test_snapshot_mount_requires_declared_quepaxa_archives(
    mounted_plan, mixed_snapshots, tmp_path, provider, member
):
    _, _, receipts, reconcile = mixed_snapshots
    scope = (
        "replica"
        if provider == "local"
        else next(
            row["local_scope_id"] for row in receipts if row["scope_id"] == provider
        )
    )
    root = tmp_path / scope
    assert reconcile()["status"] == evidence.CLEAR
    # Native history publication can preserve a transfer before creating
    # the archive journal. There need not be a directory.key to discover.
    path = root / "quepaxa-history-archives" / ("ab" * 32) / member
    path.parent.mkdir(parents=True)
    path.write_bytes(b"retained predecessor")
    result = reconcile()
    outcome = result["fleet"]["snapshot_recovery"]
    assert result["status"] == outcome["status"] == evidence.UNVERIFIED
    assert "QuePaxa history" in outcome["reason"]
    assert "dependency_manifest" not in result
    assert all(key["status"] == evidence.UNVERIFIED for key in result["fleet"]["keys"])


@pytest.mark.parametrize("provider", ["compute", "ebs", "vaults"])
@pytest.mark.parametrize("member", ["directory.key", "nested", "nested/payload"])
def test_snapshot_mount_rejects_grafted_filesystems(
    mounted_plan, mixed_snapshots, tmp_path, monkeypatch, provider, member
):
    from recovery import snapshots

    _, _, receipts, reconcile = mixed_snapshots
    row = next(r for r in receipts if r["scope_id"] == provider)
    root = tmp_path / row["local_scope_id"]
    (root / "nested").mkdir()
    (root / "nested/payload").write_bytes(b"data")
    assert reconcile()["status"] == evidence.CLEAR

    # Simulate a different mounted device without privileged mount calls.
    # Keep path and open-descriptor observations consistent, with the exact
    # expected contents and unchanged metadata throughout the verification.
    graft = root / member
    members = [graft, *graft.rglob("*")] if graft.is_dir() else [graft]
    generation = snapshots.file_generation
    identities = {generation(path.stat())[:2] for path in members}

    def on_other_device(info):
        token = generation(info)
        if token[:2] in identities:
            return (token[0] + 1, *token[1:])
        return token

    monkeypatch.setattr(snapshots, "file_generation", on_other_device)
    result = reconcile()
    outcome = result["fleet"]["snapshot_recovery"]
    assert result["status"] == outcome["status"] == evidence.UNVERIFIED
    assert "crosses filesystem" in outcome["reason"]
    assert "dependency_manifest" not in result
    assert all(key["status"] == evidence.UNVERIFIED for key in result["fleet"]["keys"])


@pytest.mark.parametrize("provider", ["compute", "ebs", "vaults"])
@pytest.mark.parametrize("fault", [None, "changed", "directory", "replaced_after_hash"])
def test_snapshot_mount_rechecks_retained_payload(
    mounted_plan, mixed_snapshots, tmp_path, monkeypatch, provider, fault
):
    plan, reports, receipts, reconcile = mixed_snapshots
    row = next(r for r in receipts if r["scope_id"] == provider)
    scope = row["local_scope_id"]
    entry = next(s for s in plan["scopes"] if s["id"] == scope)
    inventory = tmp_path / entry["inventory"]
    doc = json.loads(inventory.read_bytes())
    audit = reports[scope]
    original = audit["copies"][0]
    path = tmp_path / scope / "segment"
    digest = hashlib.sha256(b"wal frames").hexdigest()
    fields = dict(
        format="directory_wal_segment",
        ref="wal",
        lane="main",
        segment=9,
        envelope_sha256=original["expected_sha256"],
    )
    doc["copies"].append(
        dict(
            **fields,
            path=scope + "/segment",
            envelope=scope + "/directory.key",
            owner="voter",
            sha256=digest,
        )
    )
    audit["copies"].append(
        dict(
            **fields,
            expected_sha256=digest,
            object_id=original["object_id"],
            wrapping_key_id="new",
            wal_cipher_counts={"aes256-gcm": 1},
            status="verified_other_key",
        )
    )
    raw = json.dumps(doc).encode()
    inventory.write_bytes(raw)
    pin = hashlib.sha256(raw).hexdigest()
    entry["inventory_sha256"] = audit["inventory_sha256"] = row[
        "local_inventory_sha256"
    ] = pin
    if fault == "directory":
        path.mkdir()
    else:
        path.write_bytes(b"old frames" if fault == "changed" else b"wal frames")
    if fault == "replaced_after_hash":
        read = snapshot_audit.hash_generation

        def replace(stream, size):
            result = read(stream, size)
            if result.hexdigest() == digest:
                path.write_bytes(b"new frames")
            return result

        monkeypatch.setattr(snapshot_audit, "hash_generation", replace)
    result = reconcile()
    outcome = result["fleet"]["snapshot_recovery"]
    if fault:
        assert result["status"] == outcome["status"] == evidence.UNVERIFIED
        assert "dependency_manifest" not in result
    else:
        assert result["status"] == evidence.CLEAR, outcome
        assert outcome["mounted_files"]["verified_payloads"] == 1


@pytest.mark.parametrize("value", [False, 1, "true", None])
def test_snapshot_mount_plan_requires_strict_opt_in(mounted_plan, value):
    plan, reconcile = mounted_plan
    plan["snapshot_recovery"]["verify_mounted_files"] = value
    with pytest.raises(ValueError, match="mounted file verification"):
        reconcile()


@pytest.mark.parametrize(
    "scope", ["restored-compute-4", "restored-ebs", "restored-vaults", "replica/2"]
)
@pytest.mark.parametrize("change", ["replace", "add", "remove"])
def test_fleet_rechecks_mounts_after_manifest_indexing(
    mounted_plan, tmp_path, monkeypatch, scope, change
):
    _, reconcile = mounted_plan
    root = tmp_path / scope
    key = root / "directory.key"
    index = evidence.key_reference_index

    def mutate(scopes):
        result = index(scopes)
        if change == "replace":
            replacement = tmp_path / "replacement"
            replacement.write_bytes(key.read_bytes())
            replacement.replace(key)
        elif change == "add":
            (root / "late").mkdir()
        else:
            key.unlink()
        return result

    monkeypatch.setattr(evidence, "key_reference_index", mutate)
    with pytest.raises(ValueError, match="mounted snapshot changed"):
        reconcile()


@pytest.mark.parametrize(
    "relative", ["restored-compute-4", "replica/data-apply-groups/1"]
)
def test_mounted_snapshot_rechecks_generation_after_key_read(
    mounted_plan, tmp_path, monkeypatch, relative
):
    _, reconcile = mounted_plan
    key = tmp_path / relative / "directory.key"
    expected = hashlib.sha256(key.read_bytes()).digest()
    read = snapshot_audit.hash_generation

    def replace_after_read(stream, size):
        digest = read(stream, size)
        if digest.digest() == expected:
            key.write_bytes(b"changed after hash")
        return digest

    monkeypatch.setattr(snapshot_audit, "hash_generation", replace_after_read)
    result = reconcile()
    assert result["status"] == evidence.UNVERIFIED
    assert (
        "changed during verification" in result["fleet"]["snapshot_recovery"]["reason"]
    )
    assert "dependency_manifest" not in result


def test_raft_transport_reserves_only_transfer_names_in_covered_trees(tmp_path):
    root = tmp_path / "disk"
    walk = ("directory_walk", root)
    bindings = {walk: frozenset()}
    for name in (
        "group-17/node-4/quepaxa-results.v2",
        "snapshots/notes.txt",
        "archive/cohort-v11-image.v2",
        "archive/managed-790-image.v2",
        "archive/17-1-4-27.v2",
        "archive/notes.v2",
    ):
        path = root / name
        path.parent.mkdir(exist_ok=True, parents=True)
        path.write_bytes(b"QRA4" + bytes(96))
        bindings[("retained_path", path)] = "ad" * 32
    assert not list(evidence.inventory_walk_conflicts(bindings, set()))
    evidence.verify_mounted_files({root: "restored"}, {"restored"}, {})

    # The detached transport directory has no voter to supply a WAL root.
    interrupted = root / "snapshots" / "custom.v2.part"
    interrupted.mkdir()
    archive = ("archive_walk", interrupted)
    assert set(
        evidence.inventory_walk_conflicts({**bindings, archive: frozenset()}, set())
    ) == {walk, archive}
    with pytest.raises(ValueError, match="unresolved Raft snapshot transfer"):
        evidence.verify_mounted_files({root: "restored"}, {"restored"}, {})


@pytest.mark.parametrize(
    "relative",
    [
        "snapshots/state-2-1.snap",
        "snapshots/state-2-1.snap.tmp-123",
        "snapshots/retained/" + "ef" * 32 + ".snap",
        "group-17/node-5/snapshots/new-transfer",
        "group-17/node-5/snapshots/retained/unknown",
    ],
)
def test_detached_raft_snapshot_without_wal_blocks_offline_and_mounted_walks(
    tmp_path, relative
):
    root = tmp_path / "disk"
    walk = ("directory_walk", root)
    other = root / "group-17/node-4/raft-log/state-wal/directory.key"
    bindings = {walk: frozenset([other])}
    # Unrelated disks have independent inventories. A verified sibling WAL
    # never proves ownership of a staged file on the same disk.
    outside = ("retained_path", tmp_path / "mirror" / relative)
    assert not list(
        evidence.inventory_walk_conflicts({**bindings, outside: "ac" * 32}, set())
    )
    member = root / relative
    member.parent.mkdir(parents=True)
    detached = ("retained_path", member)
    nested = ("retained_path", member / "archive.afe")
    empty = ("archive_walk", member)
    for key, value in (
        (detached, "ac" * 32),
        (nested, "af" * 32),
        (empty, frozenset()),
    ):
        assert set(
            evidence.inventory_walk_conflicts({**bindings, key: value}, set())
        ) == {walk, key}
    evidence.verify_mounted_files({root: "cold"}, {"cold"}, {})
    member.touch()
    with pytest.raises(ValueError, match="unlisted mounted Raft snapshot"):
        evidence.verify_mounted_files({root: "cold"}, {"cold"}, {})


@pytest.mark.parametrize("name", ["state-2-1.snap", "retained/" + "ab" * 32 + ".snap"])
def test_mounted_detached_raft_snapshot_pins_exact_owner_and_name(tmp_path, name):
    root = tmp_path.resolve()
    snapshots = root / "group-17/node-5/snapshots"
    member = snapshots / name
    member.parent.mkdir(parents=True)
    member.write_bytes(b"protected standalone image")
    item = dict(
        ref="offline",
        format="raft_snapshot",
        owner=f"antfly/data-raft/wal/v1/{'af' * 16}/17/5",
        index=2,
        term=1,
        sha256=hashlib.sha256(member.read_bytes()).hexdigest(),
        path=str(member),
    )
    for owner in ("unbound", item["owner"][:-1] + "4"):
        with pytest.raises(ValueError, match="detached Raft snapshot"):
            evidence.SnapshotPaths().register(root, dict(item, owner=owner), {})
    pins = evidence.SnapshotPaths()
    pins.register(root, item, {})
    combined = evidence.SnapshotPaths()
    combined.include(pins)
    args = ({root: "cold"}, {"cold"}, {})
    result = evidence.verify_mounted_files(*args, inventory=combined)
    assert result["verified_payloads"] == 1
    # Even a hard link to an approved copy needs its own dependency pin.
    (snapshots / "state-2-1.snap.tmp-1").hardlink_to(member)
    with pytest.raises(ValueError, match="unlisted mounted Raft snapshot"):
        evidence.verify_mounted_files(*args, inventory=combined)


@pytest.mark.parametrize(
    "relative",
    [
        "replica/snapshots/17-1-4-27-2.v2",
        "restored-compute-4/snapshots/locator.v2",
        "restored-ebs/custom/cohort-v1-" + "ab" * 32 + ".v2",
        "restored-compute-4/custom/locator.v2",
    ],
)
def test_mounted_raft_transport_blocks_retirement_until_removed(
    mounted_plan, tmp_path, relative
):
    _, reconcile = mounted_plan
    committed = tmp_path / relative
    committed.parent.mkdir(parents=True)
    part = committed.with_suffix(".v2.part")
    part.touch()

    def blocked():
        result = reconcile()
        outcome = result["fleet"]["snapshot_recovery"]
        assert result["status"] == outcome["status"] == evidence.UNVERIFIED
        assert "unresolved Raft snapshot transfer" in outcome["reason"]
        assert "dependency_manifest" not in result

    blocked()
    part.write_bytes((0x80000000 + 4096).to_bytes(4, "little") + b"AFSNAP2\x00")
    blocked()
    part.rename(committed)
    blocked()
    committed.unlink()
    assert reconcile()["status"] == evidence.CLEAR


@pytest.mark.parametrize("provider", ["compute", "ebs", "vaults"])
def test_mounted_raft_snapshot_requires_audit_for_every_name(
    mounted_plan, mixed_snapshots, tmp_path, provider
):
    plan, reports, receipts, reconcile = mixed_snapshots
    row = next(r for r in receipts if r["scope_id"] == provider)
    scope = row["local_scope_id"]
    entry = next(s for s in plan["scopes"] if s["id"] == scope)
    inventory = tmp_path / entry["inventory"]
    doc = json.loads(inventory.read_bytes())
    audit = reports[scope]
    root = tmp_path / scope
    key = root / "raft-log/state-wal/directory.key"
    key.parent.mkdir(parents=True)
    (root / "directory.key").rename(key)
    doc["copies"][0].update(
        path=str(key.relative_to(tmp_path)),
        owner=f"antfly/data-raft/wal/v1/{'ef' * 16}/17/1",
    )
    audit["directory_envelope_coverage"][0]["raft_snapshot_refs"] = []
    raw = json.dumps(doc).encode()
    inventory.write_bytes(raw)
    pin = hashlib.sha256(raw).hexdigest()
    entry["inventory_sha256"] = audit["inventory_sha256"] = row[
        "local_inventory_sha256"
    ] = pin
    snapshots = root / "snapshots"
    retained = snapshots / "retained"
    retained.mkdir(parents=True)
    result = reconcile()
    assert result["status"] == evidence.CLEAR, result
    for extra in (snapshots / "state-4-1.snap", retained / ("cd" * 32 + ".snap")):
        extra.write_bytes(b"new snapshot after audit")
        result = reconcile()
        outcome = result["fleet"]["snapshot_recovery"]
        assert result["status"] == outcome["status"] == evidence.UNVERIFIED
        assert "unlisted mounted Raft snapshot" in outcome["reason"]
        assert "dependency_manifest" not in result
        extra.unlink()


@pytest.mark.parametrize(
    "cut",
    [
        "absent",
        "no-links",
        "retained",
        "staging",
        "transport-absent",
        "transport-empty",
    ],
)
def test_mounted_raft_snapshot_keeps_listing_through_publication(
    tmp_path, monkeypatch, cut
):
    root = tmp_path.resolve()
    snapshots = root / "snapshots"
    retained = snapshots / "retained"
    pins = evidence.SnapshotPaths()
    transport = cut.startswith("transport-")
    if cut == "transport-empty":
        snapshots.mkdir()
    elif not transport and cut != "absent":
        snapshots.mkdir()
        current = snapshots / "state-4-1.snap"
        current.write_bytes(b"snapshot")
        pins.payloads[current] = hashlib.sha256(current.read_bytes()).hexdigest()
        if cut != "no-links":
            retained.mkdir()
    if not transport:
        pins.register_raft_snapshots([snapshots], pins.payloads)
    scan = evidence.MountedGenerations()
    evidence.verify_mounted_files(
        {root: "voter"}, {"voter"}, {}, inventory=pins, generations=scan
    )
    scan.check()

    # A new directory entry need not advance this filesystem's timestamps.
    original = snapshot_audit.file_generation
    by_identity = {tuple(values[:2]): values for values in scan.observed.values()}

    def coarse(info):
        return by_identity.get((info.st_dev, info.st_ino), original(info))

    monkeypatch.setattr(snapshot_audit, "file_generation", coarse)
    monkeypatch.setattr("recovery.generations.file_generation", coarse)
    if transport:
        snapshots.mkdir(exist_ok=True)
        extra = snapshots / "17-1-4-27-2.v2.part"
    else:
        retained.mkdir(parents=True, exist_ok=True)
        extra = (
            snapshots / "state-8-2.snap.tmp-31"
            if cut == "staging"
            else retained / ("ab" * 32 + ".snap")
        )
    extra.write_bytes(b"arrived after the walk")
    with pytest.raises(ValueError, match="mounted snapshot changed"):
        scan.check()


def test_mounted_raft_snapshot_preserves_pinned_hard_links(tmp_path, monkeypatch):
    root = tmp_path.resolve()
    snapshots = root / "snapshots"
    retained = snapshots / "retained"
    retained.mkdir(parents=True)
    active = snapshots / "state-4-1.snap"
    link = retained / ("cd" * 32 + ".snap")
    active.write_bytes(b"snapshot")
    link.hardlink_to(active)
    pins = evidence.SnapshotPaths()
    pins.register_raft_snapshots([snapshots], [active, link])
    pins.payloads = dict.fromkeys(
        [active, link], hashlib.sha256(b"snapshot").hexdigest()
    )
    args = ({root: "restore"}, {"restore"}, {})
    read = snapshot_audit.hash_generation
    calls = []

    def count_reads(stream, size):
        calls.append(size)
        return read(stream, size)

    monkeypatch.setattr(snapshot_audit, "hash_generation", count_reads)
    result = evidence.verify_mounted_files(*args, inventory=pins)
    assert result["verified_payloads"] == 2
    assert calls == [len(b"snapshot")]
    for path in (active, link):
        original = pins.payloads[path]
        pins.payloads[path] = "ff" * 32
        with pytest.raises(ValueError, match="differs from audit"):
            evidence.verify_mounted_files(*args, inventory=pins)
        pins.payloads[path] = original
    active.write_bytes(b"modified")
    with pytest.raises(ValueError, match="differs from audit"):
        evidence.verify_mounted_files(*args, inventory=pins)
    active.write_bytes(b"snapshot")
    (retained / ("ab" * 32 + ".snap")).hardlink_to(active)
    with pytest.raises(ValueError, match="unlisted mounted Raft snapshot"):
        evidence.verify_mounted_files(*args, inventory=pins)


@pytest.mark.parametrize(
    "relative",
    [
        "indexes/body/segments/1.seg",
        ".repair-shadow-123-0/indexes/dense/leann.store",
        ".shadow-123/indexes/dense/leann.replica",
        ".shadow-123/indexes/dense/leann.store.tmp-1",
        ".shadow-123/indexes/graph/forward/wal.protection",
        "indexes/graph/forward/manifest.bin",
        "indexes/text/segments/2.seg.tmp-1",
        "indexes/next-engine/future-format",
    ],
)
def test_mounted_orphan_index_requires_its_generation_envelope(tmp_path, relative):
    member = tmp_path / "table-db.restore-stage-1-a" / relative
    member.parent.mkdir(parents=True)
    member.write_bytes(b"orphan")
    with pytest.raises(ValueError, match="incomplete mounted enrollment"):
        evidence.verify_mounted_files({tmp_path: "restored"}, {"restored"}, {})


def test_mounted_snapshot_bounds_directory_walk(tmp_path):
    root = tmp_path / "restored"
    root.mkdir()
    (root / "member").touch()
    args = ({root: "restored"}, {"restored"}, {})
    with pytest.raises(ValueError, match="scan limit"):
        evidence.verify_mounted_files(*args, max_entries=1)
    assert evidence.verify_mounted_files(*args, max_entries=2)["checked_entries"] == 2


@pytest.mark.parametrize("phase", ["discovery", "restat", "listing"])
@pytest.mark.parametrize("stop", ["cancel", "deadline"])
def test_mounted_metadata_walk_stops_and_retries(tmp_path, monkeypatch, phase, stop):
    root = tmp_path.resolve() / "snapshots"
    root.mkdir()
    for i in range(12):
        (root / f"member-{i}").touch()
    args = ({root: "restored"}, {"restored"}, {})
    pins = evidence.MountedGenerations()
    evidence.verify_mounted_files(*args, generations=pins)
    visits = 0
    deadline = time.monotonic() + 60
    limits = dict(memory_bytes=4 << 20, max_bytes=1 << 20, max_rows=1, concurrency=1)
    scandir = os.scandir
    generation = snapshot_audit.file_generation

    def visited(entries):
        nonlocal visits
        for entry in entries:
            visits += 1
            yield entry

    @contextmanager
    def listing(directory):
        with scandir(directory) as entries:
            yield visited(entries)

    def restat(info):
        nonlocal visits
        visits += 1
        return generation(info)

    def monotonic():
        return deadline if visits >= 3 and stop == "deadline" else time.monotonic()

    expected = InterruptedError if stop == "cancel" else RecoveryDeadlineExceeded
    with monkeypatch.context() as patch:
        patch.setattr("recovery.evidence.time", SimpleNamespace(monotonic=monotonic))
        if phase == "restat":
            patch.setattr(snapshot_audit, "file_generation", restat)
        else:
            patch.setattr(os, "scandir", listing)
        with (
            pytest.raises(expected),
            operation_control.admitted(
                deadline, limits, cancelled=lambda: visits >= 3 and stop == "cancel"
            ),
        ):
            if phase == "discovery":
                evidence.verify_mounted_files(*args)
            else:
                pins.check()
    assert visits == 3
    pins.check()
    assert evidence.verify_mounted_files(*args)["checked_entries"] == 13


@pytest.mark.parametrize("voter_siblings", [False, True])
def test_mounted_metadata_budget_includes_unlisted_names(tmp_path, voter_siblings):
    group = tmp_path.resolve() / "group-42"
    group.mkdir()
    for i in range(512):
        (group / f"marker-{i}").touch()
    root = group
    envelopes = {}
    if voter_siblings:
        root = group / "node-1"
        key = root / "wal/directory.key"
        key.parent.mkdir(parents=True)
        key.write_bytes(b"verified")
        envelopes[key] = hashlib.sha256(key.read_bytes()).hexdigest()
    args = ({root: "restored"}, {"restored"}, envelopes)
    limits = dict(memory_bytes=4 << 20, max_bytes=1 << 20, max_rows=1, concurrency=1)
    with (
        operation_control.admitted(time.monotonic() + 60, limits),
        pytest.raises(ValueError, match="mounted snapshot scan exceeds memory budget"),
    ):
        evidence.verify_mounted_files(*args)
    with operation_control.admitted(
        time.monotonic() + 60, dict(limits, memory_bytes=16 << 20)
    ):
        result = evidence.verify_mounted_files(*args)
    assert result["checked_entries"] == (3 if voter_siblings else 513)


@pytest.fixture
def pinned_s3_versions(inventories, tmp_path):
    plan, reports, write, now = inventories
    entry = next(e for e in plan["scopes"] if e["audit"] == evidence.S3)
    audit = reports["s3"]
    principal = "arn:aws:sts::111111111111:assumed-role/recovery/"
    audit["recovery_principal"] = principal + "inventory"
    source = audit["copies"][0]
    inventory_path = tmp_path / entry["inventory"]
    inventory = json.loads(inventory_path.read_bytes())
    item = inventory["copies"][0]
    for row in (source, item):
        for field in ("tables", "ordinary_tables", "recovery_profile"):
            del row[field]
        row["format"] = "afe"
    del source["managed_tables"]
    inventory["copies"].append(dict(item, version_id="second"))
    inventory_path.write_text(json.dumps(inventory))
    entry["inventory_sha256"] = audit["inventory_sha256"] = hashlib.sha256(
        inventory_path.read_bytes()
    ).hexdigest()
    source["key_dependency"] = dict(
        version=1,
        revision=1,
        key_version=None,
        role="backup_stream",
        scope="antfly/backup-stream-key/v1",
        member=source["object_id"],
        key_reference=source["wrapping_key_id"],
        cipher=source["envelope_cipher"],
        recovery="restore_and_read",
    )
    second = dict(source, version_id="second")
    audit["copies"].append(second)
    receipts = []
    entry["archive_recoveries"] = []
    for i, copy in enumerate(audit["copies"], 1):
        pin = dict(
            object_key=copy["object_key"],
            version_id=copy["version_id"],
            lite_probe_sha256=f"{i:064x}",
            report=f"drill-{i}.json",
        )
        entry["archive_recoveries"].append(pin)
        # A fresh recovery file and a different canary are both legitimate.
        lite = dict(
            file_id=f"{i:032x}",
            sha256=f"{i + 5:064x}",
            documents=12,
            wrapping_key_id=f"temporary-{i}",
            cipher="aes256-gcm",
            envelope_cipher="aes256-gcm",
        )
        lite["key_dependency"] = dict(
            source["key_dependency"],
            role="file",
            scope="antfly/lite-file-key/aes256-gcm/v1",
            member=lite["file_id"],
            key_reference=lite["wrapping_key_id"],
            cipher=lite["envelope_cipher"],
            recovery="cold_reopen_and_read",
        )
        receipts.append(
            s3_recovery_receipt(
                audit,
                copy,
                principal + "restore",
                lite_restore=dict(
                    file_key_required=True,
                    lite_probe_sha256=pin["lite_probe_sha256"],
                    file_protection=lite,
                ),
            )
        )

    def verify():
        for pin, receipt in zip(entry["archive_recoveries"], receipts, strict=True):
            path = tmp_path / pin["report"]
            path.write_text(json.dumps(receipt))
            pin["report_sha256"] = hashlib.sha256(path.read_bytes()).hexdigest()
        return evidence.reconcile(write(), lambda: now, dependency_manifest=True)

    return plan, reports, receipts, verify


@pytest.mark.parametrize(
    "fault",
    [
        None,
        "kind",
        "unscoped",
        "different_run",
        "lost_data_event",
        "missing_route",
        "duplicate_version",
        "other_session",
        "other_role",
        "other_owner",
        "read_failed",
        "head_only",
        "range",
        "different_request",
        "reused_request",
        "out_of_scope_request",
        "different_group",
        "bad_retry",
        "unpinned_retry",
        "retry_host",
        "head_host",
        "retry_cipher",
        "different_version",
        "conflicting_export",
        "before_audit",
        "after_restore",
        "late",
        "stale",
        "log_digest",
        "evidence_digest",
        "replacement",
        "expiry",
    ],
)
def test_s3_fleet_requires_exact_tls_receipts_for_identical_versions(
    pinned_s3_versions, inventories, tmp_path, monkeypatch, fault
):
    from test_verify_aws_storage_encryption import s3_transport_fixture

    plan, _, receipts, verify = pinned_s3_versions
    _, _, write, now = inventories
    entry = next(s for s in plan["scopes"] if s["audit"] == evidence.S3)
    plan.update(scopes=[entry], fleet_retiring_keys=entry["retiring_keys"])
    scope = dict(deployment="offline", run_id="restore-1")
    config = entry["recovery_transport"] = dict(scope, cloudtrail=[])
    fixtures = []
    for report in receipts:
        when = report["started_at"]
        report.update(
            environment="s3",
            media_request=dict(**scope, started_at=when, completed_at=when),
        )
        resource = f"s3://backup/vault/backup?versionId={report['version']}"
        fixtures.append(s3_transport_fixture(report, resource, report["version"]))
    first, second = fixtures
    routes = first["plan"]
    events = first["evidence"]
    routes["max_age_seconds"] = 60
    routes["required_service_probes"].extend(second["plan"]["required_service_probes"])
    routes["hops"].extend(second["plan"]["hops"])
    events["hops"].extend(second["evidence"]["hops"])
    a, b = first["records"][1], second["records"][1]
    retry = deepcopy(a)
    retry.update(eventID="retry", requestID="attempt", errorCode="SlowDown")
    # A duplicate export is harmless. A second successful read is not.
    records = [[retry, a], [b, deepcopy(a)]]
    if fault == "kind":
        receipts[0]["environment"] = "kind"
    elif fault == "unscoped":
        del receipts[0]["media_request"]
    elif fault == "different_run":
        config["run_id"] = "other"
    elif fault == "lost_data_event":
        records[1].remove(b)
    elif fault == "missing_route":
        routes["required_service_probes"].pop()
        routes["hops"].pop()
        events["hops"].pop()
    elif fault == "duplicate_version":
        for doc in (routes, events):
            for side in ("client_request", "server_request"):
                doc["hops"][1][side]["resource_sha256"] = doc["hops"][0][side][
                    "resource_sha256"
                ]
    elif fault == "other_session":
        b["userIdentity"]["arn"] += "-earlier"
    elif fault == "other_role":
        b["userIdentity"]["principalId"] = "writer:restore"
    elif fault == "other_owner":
        b["recipientAccountId"] = "222222222222"
    elif fault == "read_failed":
        b["errorCode"] = "AccessDenied"
    elif fault == "head_only":
        b["eventName"] = "HeadObject"
    elif fault == "range":
        b["additionalEventData"]["bytesTransferredOut"] = 1
    elif fault == "different_request":
        b["requestID"] = "unrelated"
    elif fault == "reused_request":
        records[1].append(dict(b, eventID="same-request"))
    elif fault == "out_of_scope_request":
        collision = deepcopy(b)
        collision["eventID"] = "different-object"
        collision["requestParameters"]["key"] = "other.afe"
        collision["userIdentity"]["arn"] += "-other"
        records[0].insert(0, collision)
    elif fault == "different_group":
        b["tlsDetails"]["keyExchange"] = "X25519MLKEM768"
    elif fault == "bad_retry":
        retry["tlsDetails"]["keyExchange"] = "x25519"
    elif fault == "unpinned_retry":
        del retry["requestParameters"]["versionId"]
    elif fault in ("retry_host", "head_host"):
        retry["tlsDetails"]["clientProvidedHostHeader"] = "other-host"
        if fault == "head_host":
            retry["eventName"] = "HeadObject"
            del retry["errorCode"]
    elif fault == "retry_cipher":
        for doc in (routes, events):
            doc["hops"][0]["cipher_suite"] = "TLS_AES_256_GCM_SHA384"
        for row in (a, records[1][-1]):
            row["tlsDetails"]["cipherSuite"] = "TLS_AES_256_GCM_SHA384"
        retry["tlsDetails"]["cipherSuite"] = "TLS_AES_128_GCM_SHA256"
    elif fault == "different_version":
        b["requestParameters"]["versionId"] = a["requestParameters"]["versionId"]
    elif fault == "conflicting_export":
        records[1][-1]["extra"] = "changed"
    elif fault == "before_audit":
        receipts[0]["started_at"] = plan["not_before"]
    elif fault == "after_restore":
        receipts[0]["media_request"]["completed_at"] = now.strftime(
            "%Y-%m-%dT%H:%M:%SZ"
        )
    elif fault == "late":
        b["eventTime"] = now.strftime("%Y-%m-%dT%H:%M:%SZ")
    elif fault == "stale":
        routes["max_age_seconds"] = 59

    def pin(name, doc):
        path = tmp_path / (name + ".json")
        path.write_text(json.dumps(doc))
        return path.name, hashlib.sha256(path.read_bytes()).hexdigest()

    for field, doc in (("plan", routes), ("evidence", events)):
        config[field], config[field + "_sha256"] = pin("s3-" + field, doc)
    for index, rows in enumerate(records):
        path, sha = pin("log-" + str(index), {"Records": rows})
        config["cloudtrail"].append(dict(path=path, sha256=sha))
    if fault == "log_digest":
        config["cloudtrail"][1]["sha256"] = "ab" * 32
    elif fault == "evidence_digest":
        config["evidence_sha256"] = "ab" * 32
    elif fault == "replacement":

        def replace():
            path = tmp_path / config["cloudtrail"][0]["path"]
            other = tmp_path / "other-log"
            other.write_bytes(path.read_bytes())
            other.replace(path)

        change_during_first_scope(monkeypatch, replace)
    result = verify()
    if fault == "expiry":
        check = evidence.cloudtrail.verify_s3_recovery

        def expire(*args):
            nonlocal now
            result = check(*args)
            now += timedelta(seconds=1)
            return result

        monkeypatch.setattr(evidence.cloudtrail, "verify_s3_recovery", expire)
        with pytest.raises(ValueError, match="transport evidence expired"):
            evidence.reconcile(write(), lambda: now)
        return
    (status,) = result["scopes"]
    if fault:
        assert result["status"] == evidence.UNVERIFIED, result
        assert "recovery_transport" not in status
        assert "dependency_manifest" not in result
    else:
        assert result["status"] == evidence.CLEAR, result
        assert status["recovery_transport"]["matched_generations"] == 2
        assert status["recovery_transport"]["cloudtrail_log_sha256"] == sorted(
            row["sha256"] for row in config["cloudtrail"]
        )
        assert (
            status["recovery_transport"]["evidence_sha256"] == config["evidence_sha256"]
        )
        transport = status["recovery_transport"]
        assert transport["inventory_sha256"] == entry["inventory_sha256"]
        assert transport["audit_sha256"] == status["report_sha256"]
        assert manifest_scopes(result)["s3"][
            "recovery_transport_sha256"
        ] == canonical_json_sha256(transport)
        jobs = transport["recoveries"]
        assert len(jobs) == 2
        assert [job["resource_sha256"] for job in jobs] == sorted(
            hashlib.sha256(
                f"s3://backup/vault/backup?versionId={r['version']}".encode()
            ).hexdigest()
            for r in receipts
        )
        assert {job["operation"] for job in jobs} == {"s3:GetObject"}
        assert {job["report_sha256"] for job in jobs} == {
            pin["report_sha256"] for pin in entry["archive_recoveries"]
        }
        assert {job["event_sha256"] for job in jobs} == {
            canonical_json_sha256(event) for event in (a, b)
        }
        assert len({job["route_sha256"] for job in jobs}) == 2
        assert {job["archive_sha256"] for job in jobs} == {
            receipts[0]["archive"]["sha256"]
        }
        assert "s3-request" not in json.dumps(result)


@pytest.mark.parametrize(
    "case",
    [
        "overlap",
        "distinct",
        "swapped_requests",
        "swapped_events",
        "changed_export",
        "changed_event_id",
        "changed_head",
        "duplicate_report",
        "changed_route",
        "changed_report",
    ],
)
def test_s3_fleet_binds_download_across_transport_plans(
    pinned_s3_versions, tmp_path, case
):
    from test_verify_aws_storage_encryption import s3_transport_fixture

    plan, reports, receipts, verify = pinned_s3_versions
    entry = next(s for s in plan["scopes"] if s["audit"] == evidence.S3)
    plan.update(scopes=[entry], fleet_retiring_keys=entry["retiring_keys"])
    scope = dict(deployment="offline", run_id="restore-1")
    versions = [r["version"] for r in receipts]
    for report in receipts:
        when = report["started_at"]
        report.update(
            environment="s3",
            media_request=dict(**scope, started_at=when, completed_at=when),
        )

    def approve(target, *, second):
        fixtures = []
        for i, receipt in enumerate(receipts):
            version = receipt["version"]
            resource = f"s3://backup/vault/backup?versionId={version}"
            item = s3_transport_fixture(receipt, resource, version)
            event = item["records"][1]
            if second:
                if case in ("distinct", "duplicate_report", "swapped_events"):
                    request = "new-" + version
                elif case == "swapped_requests":
                    request = "s3-request" + versions[1 - i]
                else:
                    request = event["requestID"]
                for side in ("client_request", "server_request"):
                    item["evidence"]["hops"][0][side]["request_id"] = request
                event["requestID"] = request
                if case in (
                    "distinct",
                    "duplicate_report",
                    "swapped_requests",
                    "changed_event_id",
                ):
                    event["eventID"] = "new-event-" + version
                elif case == "swapped_events":
                    event["eventID"] = "reader" + versions[1 - i]
                elif case == "changed_export":
                    event["extra"] = "changed"
                elif case == "changed_route":
                    item["evidence"]["hops"][0]["connection_id"] = (
                        "different-" + version
                    )
            fixtures.append(item)
        first, last = fixtures
        first["plan"]["required_service_probes"].extend(
            last["plan"]["required_service_probes"]
        )
        config = target["recovery_transport"] = dict(scope)
        for field in ("plan", "evidence"):
            document = first[field]
            document["hops"].extend(last[field]["hops"])
            path = tmp_path / f"{target['id']}-{field}.json"
            path.write_text(json.dumps(document))
            config[field] = path.name
            config[field + "_sha256"] = hashlib.sha256(path.read_bytes()).hexdigest()
        log = tmp_path / f"{target['id']}-log.json"
        log.write_text(json.dumps(dict(Records=[f["records"][1] for f in fixtures])))
        config["cloudtrail"] = [
            dict(path=log.name, sha256=hashlib.sha256(log.read_bytes()).hexdigest())
        ]

    approve(entry, second=False)
    assert verify()["status"] == evidence.CLEAR
    nested = deepcopy(entry)
    nested.update(id="nested", report="nested.json", inventory="nested.inventory")
    inventory = json.loads((tmp_path / entry["inventory"]).read_bytes())
    audit = reports["nested"] = deepcopy(reports["s3"])
    inventory["prefix"] = nested["scope"]["prefix"] = audit["prefix"] = "vault/b"
    if case == "changed_head":
        # The same receipts prove both downloads, but the overlapping
        # inventories disagree on which version is current.
        audit["latest_versions"][0]["version_id"] = versions[1]
    path = tmp_path / nested["inventory"]
    path.write_text(json.dumps(inventory))
    nested["inventory_sha256"] = audit["inventory_sha256"] = hashlib.sha256(
        path.read_bytes()
    ).hexdigest()
    if case in ("distinct", "changed_report"):
        # A second restore opens a new destination. Each independent full
        # download needs its own pinned report, even for identical bytes.
        for index, (pin, receipt) in enumerate(
            zip(nested["archive_recoveries"], receipts, strict=True)
        ):
            fresh = deepcopy(receipt)
            file = fresh["lite_restore"]["file_protection"]
            file["file_id"] = file["key_dependency"]["member"] = f"{index + 20:032x}"
            file["sha256"] = f"{index + 22:064x}"
            path = tmp_path / ("nested-" + pin["report"])
            path.write_text(json.dumps(fresh))
            pin.update(
                report=path.name,
                report_sha256=hashlib.sha256(path.read_bytes()).hexdigest(),
            )
    approve(nested, second=True)
    plan["scopes"] = [nested]
    assert verify()["status"] == evidence.CLEAR
    plan["scopes"] = [entry, nested]
    result = verify()
    conflict = case not in ("overlap", "distinct")
    assert result["status"] == (evidence.UNVERIFIED if conflict else evidence.CLEAR)
    assert ("dependency_manifest" in result) is not conflict
    if conflict:
        assert set(result["fleet"]["unverified_scopes"]) == {"s3", "nested"}
        assert all("recovery_transport" not in row for row in result["scopes"])


def test_s3_incomplete_restore_does_not_discharge_version(pinned_s3_versions):
    _, _, receipts, verify = pinned_s3_versions
    receipts[0]["incomplete_reasons"] = ["version_confirmation_failed"]
    report = verify()
    assert report["status"] == evidence.UNVERIFIED
    assert report["fleet"]["unverified_scopes"] == ["s3"]
    assert "dependency_manifest" not in report
    scope = next(row for row in report["scopes"] if row["id"] == "s3")
    assert scope["archive_recovery_count"] == 1


@pytest.mark.parametrize("section", ["archive", "file_protection"])
def test_s3_restore_rejects_unreconciled_wrappers(pinned_s3_versions, section):
    _, _, receipts, verify = pinned_s3_versions
    row = receipts[0] if section == "archive" else receipts[0]["lite_restore"]
    row[section]["wrappers"] = [{"wrapping_key_id": "retired"}]
    report = verify()
    assert report["status"] == evidence.UNVERIFIED
    assert "dependency_manifest" not in report
    audited = next(row for row in report["scopes"] if row["id"] == "s3")
    assert audited["archive_recovery_count"] == 1


def test_replaced_s3_receipt_preserves_audited_versions(
    pinned_s3_versions, tmp_path, monkeypatch
):
    plan, reports, _, verify = pinned_s3_versions
    entry = next(row for row in plan["scopes"] if row["id"] == "s3")
    audit = reports["s3"]
    key = audit["bucket_key_arn"]
    plan["fleet_retiring_keys"].append(key)
    entry["retiring_keys"].append(key)
    audit["retiring_keys"].append(key)
    audit.update(status=evidence.DEPENDENCY, bucket_default_uses_retiring_key=True)
    for source in audit["copies"]:
        source["required_retiring_keys"] = [key]
    match = evidence.match_s3_archives

    def withdraw(*args, **kwargs):
        monkeypatch.setattr(evidence, "match_s3_archives", match)
        match(*args, **kwargs)
        replace_identical(tmp_path / entry["archive_recoveries"][1]["report"])

    monkeypatch.setattr(evidence, "match_s3_archives", withdraw)
    report = verify()
    assert report["status"] == evidence.UNVERIFIED
    assert report["fleet"]["unverified_scopes"] == ["s3"]
    assert "dependency_manifest" not in report
    row = next(row for row in report["fleet"]["keys"] if row["key"] == key)
    assert [d for d in row["dependencies"] if d["scope_id"] == "s3"] == [
        dict(scope_id="s3", default="bucket"),
        *[
            dict(
                scope_id="s3",
                object_key=copy["object_key"],
                version_id=copy["version_id"],
            )
            for copy in audit["copies"]
        ],
    ]
    scope = next(row for row in report["scopes"] if row["id"] == "s3")
    assert scope["archive_recovery_count"] == 1


@pytest.mark.parametrize("boundary", ["pin", "cancel", "reader", "expiry", "decision"])
def test_fleet_cancellation_stops_per_version(
    pinned_s3_versions, inventories, tmp_path, monkeypatch, boundary
):
    from time import monotonic

    plan, reports, write, now = inventories
    _, _, _, publish = pinned_s3_versions
    assert publish()["status"] == evidence.CLEAR
    gcs, audit, source = live_gcs_generation(plan, reports, tmp_path, size=512)
    pin_gcs_lite_recovery(tmp_path, gcs, audit, source)
    path = write()
    read = evidence.read_restore_receipt
    pin_file = evidence.pin_file
    attempted = []

    def pin_receipt(source):
        if boundary == "pin" and source.name == "drill-1.json":
            raise InterruptedError("interrupted while admitting receipt")
        return pin_file(source)

    def restore(pin, report, *args):
        attempted.append(report["audit"])
        if boundary == "reader" and report["audit"] == evidence.GCS:
            raise InterruptedError("stop reading GCS")
        return read(pin, report, *args)

    def check():
        if boundary == "cancel" and attempted:
            raise InterruptedError("stop before second S3 version")

    def clock():
        if boundary == "expiry" and attempted:
            return evidence.timestamp(plan["valid_until"]) + timedelta(seconds=1)
        return now

    def elapsed():
        # Advance only the monotonic clock, during final lease confirmation.
        return monotonic() + (
            600 if boundary == "decision" and len(attempted) == 3 else 0
        )

    monkeypatch.setattr(evidence, "read_restore_receipt", restore)
    monkeypatch.setattr(evidence, "pin_file", pin_receipt)
    monkeypatch.setattr(evidence, "monotonic", elapsed)
    if boundary in ("expiry", "decision"):
        with pytest.raises(ValueError, match="window expired"):
            evidence.reconcile(path, clock, check_current=check)
    else:
        with pytest.raises(InterruptedError):
            evidence.reconcile(path, clock, check_current=check)
    if boundary == "pin":
        assert attempted == []
    elif boundary in ("reader", "decision"):
        assert attempted == [evidence.S3, evidence.S3, evidence.GCS]
    else:
        assert attempted == [evidence.S3]
    attempted.clear()
    boundary = None
    result = evidence.reconcile(path, clock, check_current=check)
    assert result["status"] == evidence.CLEAR, result
    assert attempted == [evidence.S3, evidence.S3, evidence.GCS]


def test_fleet_pins_individual_restore_receipts_before_first_audit(
    pinned_s3_versions, tmp_path, monkeypatch
):
    plan, _, _, verify = pinned_s3_versions
    scope = next(row for row in plan["scopes"] if row["id"] == "s3")
    path = tmp_path / scope["archive_recoveries"][1]["report"]
    change_during_first_scope(monkeypatch, lambda: replace_identical(path))
    report = verify()
    assert report["status"] == evidence.UNVERIFIED
    assert report["fleet"]["unverified_scopes"] == ["s3"]
    assert "dependency_manifest" not in report
    audited = next(row for row in report["scopes"] if row["id"] == "s3")
    assert audited["archive_recovery_count"] == 1
    assert "changed before reading" in audited["reason"]


@pytest.mark.parametrize("change", ["matching", "missing", "extra", "swapped", "blank"])
def test_s3_version_profile_must_match_inventory(pinned_s3_versions, tmp_path, change):
    plan, reports, _, verify = pinned_s3_versions
    entry = next(s for s in plan["scopes"] if s["audit"] == evidence.S3)
    path = tmp_path / entry["inventory"]
    inventory = json.loads(path.read_bytes())
    audit = reports["s3"]
    profile = " " if change == "blank" else "historical"
    if change != "extra":
        inventory["copies"][0]["recovery_profile"] = profile
    if change != "missing":
        audit["copies"][int(change == "swapped")]["recovery_profile"] = profile
    path.write_text(json.dumps(inventory))
    entry["inventory_sha256"] = audit["inventory_sha256"] = hashlib.sha256(
        path.read_bytes()
    ).hexdigest()
    result = verify()
    if change == "matching":
        assert len(manifest_scopes(result)["s3"]["resources"]) >= 2
    else:
        assert result["status"] == evidence.UNVERIFIED
        assert "dependency_manifest" not in result


def test_standalone_s3_lite_needs_each_version_drill(pinned_s3_versions, tmp_path):
    plan, reports, receipts, verify = pinned_s3_versions
    entry = next(s for s in plan["scopes"] if s["audit"] == evidence.S3)
    entry["report_sha256"] = hashlib.sha256(
        json.dumps(reports["s3"]).encode()
    ).hexdigest()
    summary = tmp_path / "summary.json"
    summary.write_text(
        json.dumps(dict(version=1, recovery_identity="reader", copies=[]))
    )
    plan.update(
        scopes=[entry],
        fleet_retiring_keys=entry["retiring_keys"],
        backup_recovery=dict(
            path=summary.name,
            sha256=hashlib.sha256(summary.read_bytes()).hexdigest(),
            recovery_identity="reader",
        ),
    )
    verified = verify()
    assert verified["status"] == evidence.CLEAR, verified
    assert verified["fleet"]["backup_recovery"]["s3_archive_count"] == 2
    receipts.pop()
    entry["archive_recoveries"].pop()
    incomplete = verify()
    assert incomplete["status"] == evidence.UNVERIFIED
    assert "dependency_manifest" not in incomplete


def test_manifest_links_identical_s3_versions_by_location(pinned_s3_versions):
    plan, _, receipts, verify = pinned_s3_versions
    entry = next(s for s in plan["scopes"] if s["audit"] == evidence.S3)
    result = verify()
    rows = manifest_scopes(result)["s3"]["resources"]
    copies = {
        r["resource"]["version_id"]: r for r in rows if "version_id" in r["resource"]
    }
    assert len(copies) == 2
    assert len({row["sha256"] for row in copies.values()}) == 1
    for pin, receipt in zip(entry["archive_recoveries"], receipts, strict=True):
        assert copies[pin["version_id"]]["backup_recovery"] == {
            "method": "s3-restore",
            "report_sha256": pin["report_sha256"],
            "recovered_at": receipt["completed_at"],
            "lite_restore": {
                "documents": receipt["lite_restore"]["file_protection"]["documents"]
            },
        }


@pytest.mark.parametrize(
    "field,changed",
    [
        ("bucket_encryption", "aws:kms:dsse"),
        ("bucket_key_enabled", True),
        ("object_bucket_key_enabled", True),
        ("object_bucket_key_enabled", 0),
        ("bucket_key_enabled", 0),
    ],
)
def test_s3_restore_encryption_matches_audited_version(
    pinned_s3_versions, field, changed
):
    _, reports, receipts, verify = pinned_s3_versions
    receipts[0][field] = changed
    assert verify()["status"] == evidence.UNVERIFIED
    if type(changed) is int:
        return
    if field.startswith("bucket"):
        reports["s3"][field] = receipts[1][field] = changed
    else:
        reports["s3"]["copies"][0][field] = changed
    assert verify()["status"] == evidence.CLEAR
    del receipts[0][field]
    assert verify()["status"] == evidence.UNVERIFIED


def test_s3_identical_versions_require_consistent_recovery_evidence(pinned_s3_versions):
    _, reports, receipts, verify = pinned_s3_versions
    second = reports["s3"]["copies"][1]
    assert verify()["status"] == evidence.CLEAR
    receipts[1]["archive"]["payload_format"] = "other"
    conflict = verify()
    assert conflict["status"] == evidence.UNVERIFIED
    assert conflict["fleet"]["unverified_scopes"] == ["s3"]
    assert "dependency_manifest" not in conflict
    receipts[1]["archive"]["payload_format"] = "embedded"
    second["payload_format"] = "other"
    assert verify()["status"] == evidence.UNVERIFIED
    second["payload_format"] = "embedded"
    second["object_encryption"] = "aws:kms:dsse"
    assert verify()["status"] == evidence.UNVERIFIED
    receipts[1]["object_encryption"] = second["object_encryption"]
    assert verify()["status"] == evidence.CLEAR
    receipts[1]["lite_restore"]["file_protection"]["documents"] += 1
    assert verify()["status"] == evidence.UNVERIFIED


@pytest.mark.parametrize("count", [True, -1, 1.5, "1", None, 2**64])
def test_retained_lite_counts_require_unsigned_64_bit_integers(count):
    with pytest.raises(ValueError, match="document count"):
        retained_model.local_components(dict(format="aflite", documents=count), False)


def test_retained_lite_and_cloud_recovery_agree_on_identical_bytes(
    pinned_s3_versions, tmp_path
):
    plan, reports, receipts, verify = pinned_s3_versions
    lite = receipts[0]["lite_restore"]["file_protection"]
    scope = next(s for s in plan["scopes"] if s["id"] == "local")
    scope["retained_roots"] = _fixture_roots(tmp_path)
    scope["retained_roots"][str(tmp_path / "copy.aflite")] = {
        "kind": "aflite",
        "refs": ["retained"],
    }
    inventory = tmp_path / scope["inventory"]
    document = json.loads(inventory.read_bytes())
    document["copies"].append(
        dict(ref="retained", format="aflite", path="copy.aflite", sha256=lite["sha256"])
    )
    inventory.write_text(json.dumps(document))
    scope["inventory_sha256"] = reports["local"]["inventory_sha256"] = hashlib.sha256(
        inventory.read_bytes()
    ).hexdigest()
    retained = dict(
        ref="retained",
        format="aflite",
        status="verified_other_key",
        expected_sha256=lite["sha256"],
        object_id=lite["file_id"],
        wrapping_key_id=lite["wrapping_key_id"],
        archive_cipher=lite["cipher"],
        envelope_cipher=lite["envelope_cipher"],
        key_dependency=lite["key_dependency"],
    )
    reports["local"]["copies"].append(retained)
    assert verify()["status"] == evidence.CLEAR
    retained["documents"] = lite["documents"]
    assert verify()["status"] == evidence.CLEAR
    retained["documents"] += 1
    result = verify()
    assert result["status"] == evidence.UNVERIFIED
    assert set(result["fleet"]["unverified_scopes"]) == {"local", "s3"}
    assert "dependency_manifest" not in result


def test_cloud_lite_scan_cannot_cover_distinct_archives(pinned_s3_versions, tmp_path):
    plan, reports, receipts, verify = pinned_s3_versions
    archive = deepcopy(receipts[0]["archive"])
    archive["sha256"] = "e1" * 32
    archive["stream_id"] = archive["key_dependency"]["member"] = "e2" * 16
    lite = deepcopy(receipts[0]["lite_restore"])
    entry, audit, source = live_gcs_generation(
        plan, reports, tmp_path, size=archive["size_bytes"]
    )
    pin_gcs_recovery(tmp_path, entry, audit, source, archive, lite)
    result = verify()
    assert result["status"] == evidence.UNVERIFIED
    assert set(result["fleet"]["unverified_scopes"]) == {"gcs", "s3"}
    assert "dependency_manifest" not in result

    # A fresh download and recovery of the other stream can use the same canary.
    destination = lite["file_protection"]
    destination["sha256"] = "e3" * 32
    destination["file_id"] = destination["key_dependency"]["member"] = "e4" * 16
    pin_gcs_recovery(tmp_path, entry, audit, source, archive, lite)
    assert verify()["status"] == evidence.CLEAR


def test_local_lite_scan_cannot_cover_distinct_gcs_archive(backup_plan, tmp_path):
    plan, reports, _, report, _, publish, now = backup_plan
    entry = next(scope for scope in plan["scopes"] if scope["audit"] == evidence.GCS)
    audit = reports["gcs"]
    source = audit["copies"][0]
    source["size_bytes"] = 512
    _, receipt = pin_gcs_lite_recovery(tmp_path, entry, audit, source)
    lite = receipt["lite_restore"]["file_protection"]
    for row in report["copies"]:
        row["lite_scan"]["documents"] = lite["documents"]
    assert evidence.reconcile(publish(), lambda: now)["status"] == evidence.CLEAR
    report["copies"][0]["lite_scan"] = deepcopy(lite)
    result = evidence.reconcile(publish(), lambda: now, dependency_manifest=True)
    assert result["status"] == evidence.UNVERIFIED
    assert result["fleet"]["backup_recovery"]["status"] == evidence.UNVERIFIED
    assert "dependency_manifest" not in result


def test_s3_and_gcs_recovery_agree_on_identical_bytes(pinned_s3_versions, tmp_path):
    plan, reports, receipts, verify = pinned_s3_versions
    archive = deepcopy(receipts[0]["archive"])
    lite = deepcopy(receipts[0]["lite_restore"])
    entry, audit, source = live_gcs_generation(
        plan, reports, tmp_path, size=archive["size_bytes"]
    )
    pin_gcs_recovery(tmp_path, entry, audit, source, archive, lite)
    assert verify()["status"] == evidence.CLEAR
    archive["payload_format"] = "other"
    pin_gcs_recovery(tmp_path, entry, audit, source, archive, lite)
    result = verify()
    assert result["status"] == evidence.UNVERIFIED
    assert set(result["fleet"]["unverified_scopes"]) == {"gcs", "s3"}
    assert "dependency_manifest" not in result


@pytest.mark.skipif(
    not os.environ.get("ANTFLY_BIN"), reason="requires the packaged CLI"
)
def test_packaged_local_receipts_reconcile_with_fleet(voter_plan, tmp_path, capsys):
    import secrets
    import subprocess
    from pathlib import Path

    import verify_local_backup_recovery as local
    import verify_retained_backup_keys as retention
    from recovery.drills import document_digest

    def write(path, data):
        path.write_text(json.dumps(data))
        return hashlib.sha256(path.read_bytes()).hexdigest()

    # Keep the synthetic live voter evidence separate from real, CLI-produced
    # archive audits and recovery receipts.
    approved, reports, _, _, publish, _ = voter_plan
    tmp_path = tmp_path / "archives"
    tmp_path.mkdir()
    cli = Path(os.environ["ANTFLY_BIN"]).resolve()
    for name in ("writer", "archive", "recovery"):
        ring = tmp_path / name
        ring.touch(mode=0o600)
        write(
            ring, {"active": name, "keys": [{"id": name, "key": secrets.token_hex(32)}]}
        )
    source = tmp_path / "source.aflite"
    backup = tmp_path / "retained.afe"
    document = {"value": "known", "nested": [1, 2]}
    batch = tmp_path / "batch"
    write(batch, {"inserts": {"record": document, "other": document}})
    for command in (
        ("init", source),
        ("batch", source, "--file", batch),
        ("backup", source, "--out", backup, "--keyring", tmp_path / "archive"),
    ):
        subprocess.run(
            [cli, "lite", "--file-keyring", tmp_path / "writer", *command],
            check=True,
            capture_output=True,
        )
    mirror = tmp_path / "mirror.afe"
    mirror.write_bytes(backup.read_bytes())
    copies = [
        {
            "ref": p.name,
            "path": p.name,
            "format": p.suffix[1:],
            "sha256": hashlib.sha256(p.read_bytes()).hexdigest(),
        }
        for p in (source, backup, mirror)
    ]
    inventory = tmp_path / "inventory.json"
    pin = write(inventory, {"version": 1, "copies": copies})
    assert (
        retention.main(
            [
                str(inventory),
                "--antfly",
                str(cli),
                "--staging-dir",
                str(tmp_path),
                "--file-keyring",
                str(tmp_path / "writer"),
                "--archive-keyring",
                str(tmp_path / "archive"),
                "--require-key-descriptors",
                "--retiring-key",
                "archive",
            ]
        )
        == 1
    )
    audit = json.loads(capsys.readouterr().out)
    assert audit["inventory_sha256"] == pin
    assert next(c for c in audit["copies"] if c["format"] == "aflite")["documents"] == 2
    probes = {}
    for row in copies:
        probe = {
            "document_key": "record",
            "document_sha256": document_digest(document),
            "file_keyring": "writer",
        }
        if row["format"] == "afe":
            probe.update(archive_keyring="archive", file_keyring="recovery")
        probes[row["ref"]] = probe
    scope = {"inventory": inventory.name, "inventory_sha256": pin, "probes": probes}
    plan = tmp_path / "plan.json"
    config = {
        "version": 1,
        "recovery_identity": "isolated",
        "scopes": {"archives": scope},
    }
    write(plan, config)
    scratch = tmp_path / "scratch"
    scratch.mkdir()
    args = [str(plan), "--antfly", str(cli), "--scratch-dir", str(scratch)]
    assert local.main(args) == 0
    raw = capsys.readouterr().out.encode()
    restored = json.loads(raw)
    assert restored["version"] == 2
    scans = {row["source"]["ref"]: row["lite_scan"] for row in restored["copies"]}
    assert (
        scans[source.name]["sha256"] == hashlib.sha256(source.read_bytes()).hexdigest()
    )
    assert all(proof["documents"] == 2 for proof in scans.values())
    assert scans[backup.name]["sha256"] != scans[mirror.name]["sha256"]
    recovery = tmp_path / "receipts.json"
    recovery.write_bytes(raw)
    reports["archives"] = audit
    voters = next(entry for entry in approved["scopes"] if entry["id"] == "local")
    approved.update(
        version=5,
        scopes=[
            voters,
            {
                "id": "archives",
                "audit": evidence.LOCAL,
                "scope": {"repository_roots": [], "directory_envelope_roots": []},
                "inventory": "archives/inventory.json",
                "retained_roots": {
                    str(p): {"kind": p.suffix[1:], "refs": [p.name]}
                    for p in (source, backup, mirror)
                },
                "inventory_sha256": pin,
                "report": "archives.json",
                "retiring_keys": ["archive"],
                "retiring_archive_ciphers": [],
                "key_dependency_version": 1,
            },
        ],
        fleet_retiring_keys=[*voters["retiring_keys"], "archive"],
        backup_recovery={
            "report_version": 2,
            "lite_probes": {
                "archives": {
                    ref: evidence.canonical_json_sha256(
                        {
                            "document_key": "record",
                            "document_sha256": document_digest(document),
                        }
                    )
                    for ref in probes
                }
            },
            "path": "archives/receipts.json",
            "sha256": hashlib.sha256(raw).hexdigest(),
            "recovery_identity": "isolated",
        },
    )
    path = publish()
    result = evidence.reconcile(
        path, lambda: datetime.now(UTC), dependency_manifest=True
    )
    assert result["status"] == evidence.DEPENDENCY, result
    assert result["fleet"]["backup_recovery"]["copy_count"] == 3
    resources = manifest_scopes(result)["archives"]["resources"]
    assert {resource["resource"]["ref"] for resource in resources} == {
        row["ref"] for row in copies
    }
    for resource in resources:
        assert (
            resource["backup_recovery"]["report_sha256"]
            == approved["backup_recovery"]["sha256"]
        )
    # Replay just the real archive inventory with a fleet cipher policy,
    # independently of the synthetic voter directory envelopes.
    archive_scope = dict(
        approved["scopes"][1],
        report_sha256=hashlib.sha256(
            (tmp_path.parent / "archives.json").read_bytes()
        ).hexdigest(),
    )
    archive_plan = tmp_path.parent / "archive-plan.json"
    write(
        archive_plan,
        {
            "version": 3,
            "not_before": approved["not_before"],
            "valid_until": approved["valid_until"],
            "scopes": [archive_scope],
            "fleet_retiring_keys": ["archive"],
            "fleet_retiring_archive_ciphers": ["aes256-gcm"],
            "backup_recovery": {
                **approved["backup_recovery"],
                "verify_mounted_files": True,
            },
        },
    )
    fleet = evidence.reconcile(
        archive_plan, lambda: datetime.now(UTC), dependency_manifest=True
    )
    assert fleet["status"] == evidence.DEPENDENCY, fleet
    assert fleet["fleet"]["backup_recovery"]["copy_count"] == 3
    mounted = fleet["fleet"]["backup_recovery"]["mounted_files"]
    assert mounted["verified_local_payloads"] == 3
    for target in (source, backup, mirror):
        original = target.read_bytes()
        target.write_bytes(original[:-1] + bytes([original[-1] ^ 1]))
        changed = evidence.reconcile(
            archive_plan, lambda: datetime.now(UTC), dependency_manifest=True
        )
        assert changed["status"] == evidence.UNVERIFIED, changed
        assert "mounted file differs" in changed["fleet"]["backup_recovery"]["reason"]
        assert "dependency_manifest" not in changed
        target.write_bytes(original)
    for verdict in fleet["fleet"]["archive_ciphers"]:
        expected = {
            row["ref"]
            for row in audit["copies"]
            if verdict["cipher"] in (row["archive_cipher"], row["envelope_cipher"])
        }
        assert {dep["ref"] for dep in verdict["dependencies"]} == expected
        assert verdict["status"] == (
            evidence.DEPENDENCY if expected else evidence.CLEAR
        )
    for resource in manifest_scopes(fleet)["archives"]["resources"]:
        assert resource["cipher_scope_complete"] is True
    # Replay these real scans with a synthetic rolling voter roster. The
    # archive key must remain a blocker even after all voters have restarted.
    _, _, rolling, _ = make_rolling_plan(voter_plan, "archives")
    del approved["backup_recovery"]["report_version"]
    progress = evidence.reconcile(
        publish(rolling), lambda: datetime.now(UTC), rotation_progress=True
    )
    assert progress["status"] == evidence.PROGRESS, progress
    assert progress["retained_dependency"] is True
    assert "archive" in progress["retirement_blockers"]["keys"]
    # All three cold reads succeed against a different key with the same
    # value. Re-pinning the entire receipt cannot change the approved probe.
    for probe in probes.values():
        probe["document_key"] = "other"
    write(plan, config)
    assert local.main(args) == 0
    alternate = capsys.readouterr().out.encode()
    assert len(json.loads(alternate)["copies"]) == 3
    recovery.write_bytes(alternate)
    approved["backup_recovery"]["sha256"] = hashlib.sha256(alternate).hexdigest()
    denied = evidence.reconcile(
        publish(rolling), lambda: datetime.now(UTC), dependency_manifest=True
    )
    assert denied["status"] == evidence.UNVERIFIED
    assert "pinned canary" in denied["fleet"]["backup_recovery"]["reason"]
    assert "dependency_manifest" not in denied
    for probe in probes.values():
        probe["document_key"] = "record"
    write(plan, config)

    # An operator can pin a newly generated digest. The independent
    # snapshot and mirror bindings must still agree across the fleet.
    for fault in (
        "missing",
        "snapshot_count",
        "mirror_count",
        "identity",
        "descriptor",
        "downgrade",
    ):
        changed = deepcopy(restored)
        rows = {r["source"]["ref"]: r for r in changed["copies"]}
        if fault == "missing":
            del rows[backup.name]["lite_scan"]
        elif fault == "snapshot_count":
            rows[source.name]["lite_scan"]["documents"] += 1
        elif fault == "mirror_count":
            rows[mirror.name]["lite_scan"]["documents"] += 1
        elif fault == "identity":
            rows[source.name]["lite_scan"]["sha256"] = "1" * 64
        elif fault == "descriptor":
            del rows[backup.name]["lite_scan"]["key_dependency"]
        else:
            changed["version"] = 1
            for row in rows.values():
                del row["lite_scan"]
        approved["backup_recovery"]["sha256"] = write(recovery, changed)
        denied = evidence.reconcile(
            publish(rolling), lambda: datetime.now(UTC), dependency_manifest=True
        )
        assert denied["status"] == evidence.UNVERIFIED, (fault, denied)
        assert denied["fleet"]["backup_recovery"]["status"] == evidence.UNVERIFIED
        assert "dependency_manifest" not in denied

    # Re-pinning a partial report cannot authorize retirement.
    partial = json.loads(raw)
    partial["copies"].pop()
    approved["backup_recovery"]["sha256"] = write(recovery, partial)
    broken = evidence.reconcile(
        archive_plan, lambda: datetime.now(UTC), dependency_manifest=True
    )
    assert broken["status"] == evidence.UNVERIFIED
    assert all(
        row["status"] == evidence.UNVERIFIED
        for row in broken["fleet"]["archive_ciphers"]
    )
    assert "dependency_manifest" not in broken
    incomplete = evidence.reconcile(
        publish(), lambda: datetime.now(UTC), dependency_manifest=True
    )
    assert incomplete["status"] == evidence.UNVERIFIED
    assert "dependency_manifest" not in incomplete

    probes[mirror.name]["document_sha256"] = "f" * 64
    write(plan, config)
    assert local.main(args) == 2
    assert not capsys.readouterr().out
    assert not list(scratch.iterdir())


@pytest.mark.parametrize(
    "fault",
    [
        None,
        "missing",
        "extra",
        "scope",
        "generation",
        "verifier",
        "signature_change",
        "missing_publication_pin",
        "different_publication",
        "missing_publication",
        "zero_publication",
        "object_count",
        "backup_id",
        "cold_read",
        "missing_successor",
        "successor_pin",
        "successor_version",
        "successor_roster",
        "roster",
        "before_audit",
        "after_recovery",
        "stale",
        "destination",
        "substitution",
        "changed",
    ],
)
def test_fleet_replays_signed_native_recovery(
    backup_plan, tmp_path, monkeypatch, fault
):
    from recovery.drills import document_digest
    from recovery.native import drill

    plan, reports, voters, summary, _, publish, now = backup_plan
    plan["backup_recovery"]["report_version"] = summary["version"] = 2
    for index, receipt in enumerate(summary["copies"][:2], 1):
        receipt["lite_scan"] = dict(
            file_id=f"{index:032x}",
            sha256=f"{index:064x}",
            documents=1,
            cipher="aes256-gcm",
            envelope_cipher="aes256-gcm",
            wrapping_key_id="disposable",
        )
    publication = "c7" * 32
    scope = next(s for s in plan["scopes"] if s["id"] == "local")
    inventory = tmp_path / scope["inventory"]
    contents = json.loads(inventory.read_bytes())
    manifest = "ad" * 32
    identity = dict(
        ref="saved", format="native_repository", manifest_trust=manifest_trust()
    )
    contents["copies"].append(
        dict(
            **identity,
            path="repo",
            sha256=manifest,
            policy="policy",
            signature_set="sig",
        )
    )
    inventory.write_text(json.dumps(contents))
    digest = hashlib.sha256(inventory.read_bytes()).hexdigest()
    local = reports["local"]
    scope["inventory_sha256"] = local["inventory_sha256"] = digest
    for voter in voters:
        voter["inventory_sha256"] = digest
    for item in summary["copies"]:
        if item["scope_id"] == "local":
            item["inventory_sha256"] = digest
    audit = dict(
        **identity,
        backup_id="signed",
        expected_sha256=manifest,
        manifest_sha256=manifest,
        verified_object_count=2,
        manifest_policy_generation=3,
        status="verified_other_key",
        wrappers=[
            dict(
                path="catalog.afe",
                role="catalog",
                content_sha256="f2" * 32,
                stream_id="ac" * 16,
                wrapping_key_id="new",
            ),
            dict(
                path="shard-1.afe",
                role="encrypted_shard",
                content_sha256="f1" * 32,
                stream_id="ab" * 16,
                wrapping_key_id="new",
            ),
        ],
    )
    root = str(tmp_path / "repo")
    scope["scope"]["repository_roots"] = [root]
    local["repository_coverage"] = [
        dict(path=root, status="verified", manifest_count=1, blob_count=2)
    ]
    local["copies"].append(audit)
    destination = dict(
        table_name="docs",
        destination_primary_key_policy_id="ab" * 16,
        idempotency_key="restore-signed",
        manifest_policy_generation=3,
    )
    processes = {"metadata": "p1", "data": "p2"}
    document = {"value": 7}
    successor = document_digest({"value": 8})
    start_ms = int(evidence.timestamp(local["completed_at"]).timestamp()) * 1000
    report = drill(
        identity="operator",
        scope_id="local",
        expected=dict(
            **destination,
            generation_sha256=publication,
            voters=list(processes),
            document_key="row",
            document_sha256=document_digest({"value": 7}),
            successor_document_sha256=successor,
        ),
        copy=contents["copies"][-1],
        inventory_sha256=digest,
        staged=dict(
            version=1,
            status="staged",
            reference_revision=dict(generation=1, updated_at_unix_ns=123),
            ref="saved",
            inventory_sha256=digest,
            manifest_sha256=manifest,
            generation_sha256=publication,
            manifest_trust=manifest_trust(),
            backup_id="signed",
            manifest_policy_generation=3,
            verified_object_count=2,
        ),
        restore=lambda: dict(
            **destination,
            job_id="123",
            created_at_ms=start_ms - int(fault == "before_audit"),
            updated_at_ms=start_ms + (1000 if fault == "after_recovery" else 999),
            backup_id="signed",
            native_manifest_sha256=manifest,
            manifest_repository_id="ab" * 32,
            manifest_mldsa_key_sha256="dc" * 32,
            manifest_slhdsa_key_sha256="ea" * 32,
            scope="table",
            phase="succeeded",
            cancel_requested=False,
            total_table_count=1,
            published_table_count=1,
            completed_table_count=1,
            durability_pending_table_count=0,
            result=dict(restore="committed", durability="durable"),
        ),
        voters=lambda: dict(processes),
        read=lambda key: (dict(document), document["value"]),
        write_successor=lambda key: document.update(value=8),
        restart=lambda: processes.update(metadata="p5", data="p6"),
        detach_and_restart=lambda: processes.update(metadata="p3", data="p4"),
    )
    report["recovered_at"] = local["completed_at"]
    path = tmp_path / "native-observations.json"
    if fault == "cold_read":
        report["after"]["document_version"] += 1
    if fault == "missing_successor":
        del report["reopened"]
    if fault == "successor_version":
        report["reopened"]["document_version"] += 1
    if fault == "successor_roster":
        report["reopened"]["processes"]["metadata"] = "p1"
    if fault == "roster":
        report["after"]["processes"]["data"] = "p2"
    if fault == "zero_publication":
        publication = report["staged"]["generation_sha256"] = "0" * 64
    if fault == "different_publication":
        report["staged"]["generation_sha256"] = "cf" * 32
    if fault == "missing_publication":
        del report["staged"]["generation_sha256"]
    path.write_text(json.dumps(report))
    pin = dict(
        generation_sha256=publication,
        **destination,
        report=path.name,
        report_sha256=hashlib.sha256(path.read_bytes()).hexdigest(),
        voters=list(processes),
        document_key="row",
        document_sha256=document_digest({"value": 7}),
        successor_document_sha256=successor if fault != "successor_pin" else "de" * 32,
    )
    if fault == "missing_publication_pin":
        del pin["generation_sha256"]
    pins = plan["backup_recovery"]["native_probes"] = {"local": {"saved": pin}}
    row = dict(
        scope_id="local",
        inventory_sha256=digest,
        source={"ref": "saved"},
        sha256=manifest,
        native_report_sha256=pin["report_sha256"],
        recovered_at=report["recovered_at"],
        restored=True,
        cold_reopen=True,
        data_verified=True,
    )
    summary["copies"].append(row)
    if fault == "missing":
        del plan["backup_recovery"]["native_probes"]
    elif fault == "extra":
        pins["local"]["duplicate"] = pin
    elif fault == "scope":
        pins["other"] = pins.pop("local")
    elif fault == "generation":
        audit["manifest_policy_generation"] += 1
    elif fault in ("object_count", "signature_change", "verifier"):
        if fault == "object_count":
            report["staged"]["verified_object_count"] += 1
        else:
            field = (
                "signature_set_sha256"
                if fault == "signature_change"
                else "slhdsa_key_sha256"
            )
            report["staged"]["manifest_trust"][field] = "bb" * 32
        path.write_text(json.dumps(report))
        row["native_report_sha256"] = pin["report_sha256"] = hashlib.sha256(
            path.read_bytes()
        ).hexdigest()
    elif fault == "backup_id":
        audit["backup_id"] = "other"
    elif fault == "stale":
        row["recovered_at"] = now.strftime("%Y-%m-%dT%H:%M:%SZ")
    elif fault == "destination":
        pin["destination_primary_key_policy_id"] = "cc" * 16
    elif fault == "substitution":
        row["native_report_sha256"] = "ff" * 32
    elif fault == "changed":
        original = evidence.match_backup_recovery

        def change(*args, **kwargs):
            result = original(*args, **kwargs)
            path.write_text("{}")
            return result

        monkeypatch.setattr(evidence, "match_backup_recovery", change)
        with pytest.raises(ValueError, match="evidence changed"):
            evidence.reconcile(publish(), lambda: now)
        return
    result = evidence.reconcile(publish(), lambda: now, dependency_manifest=True)
    if fault:
        assert result["fleet"]["backup_recovery"]["status"] == evidence.UNVERIFIED
        assert all(
            key["status"] == evidence.UNVERIFIED for key in result["fleet"]["keys"]
        )
    else:
        assert result["status"] == evidence.CLEAR, json.dumps(result)
        assert result["fleet"]["backup_recovery"]["copy_count"] == 3
        assert result["fleet"]["backup_recovery"]["s3_archive_count"] == 1
        local_resources = manifest_scopes(result)["local"]["resources"]
        (link,) = [
            resource["backup_recovery"]["native_restore"]
            for resource in local_resources
            if "native_restore" in resource.get("backup_recovery", {})
        ]
        assert link == {
            "report_sha256": pin["report_sha256"],
            "job_id": "123",
            "successor_write_verified": True,
            "generation_sha256": publication,
            "manifest_policy_generation": 3,
            "manifest_trust": manifest_trust(),
            "destination_primary_key_policy_id": "ab" * 16,
        }
        # An identical signed generation can be compared to a cloud mirror
        # after the local drill. That earlier drill cannot cover the mirror.
        later = dict(
            scope_id="local",
            ref="saved",
            generation_sha256=publication,
            compared_at=(
                evidence.timestamp(local["completed_at"]) + timedelta(seconds=1)
            ).strftime("%Y-%m-%dT%H:%M:%SZ"),
        )
        raw = json.dumps(summary).encode()
        recovery = deepcopy(plan["backup_recovery"])
        recovery["native_probes"]["local"]["saved"]["report"] = str(path)
        with pytest.raises(
            ValueError, match="native recovery differs from independent audit"
        ):
            evidence.match_backup_recovery(
                recovery,
                raw,
                {"local": (scope, local, None)},
                now,
                provider_results=[{"signed_repositories": [later]}],
            )
        # A summary version change cannot remove the native publication pin.
        del plan["backup_recovery"]["report_version"], pin["generation_sha256"]
        summary["version"] = 1
        for receipt in summary["copies"][:2]:
            del receipt["lite_scan"]
        assert (
            evidence.reconcile(publish(), lambda: now)["status"] == evidence.UNVERIFIED
        )


@pytest.mark.parametrize(
    "fault", [None, "missing", "different", "scope", "ref", "duplicate"]
)
def test_native_cold_read_matches_each_signed_provider_copy(fault):
    from recovery.native import match_signed_publications

    pin = {"generation_sha256": "1a" * 32}
    probes = {("local", "daily"): pin}
    link = dict(
        scope_id="local",
        ref="daily",
        generation_sha256=pin["generation_sha256"],
        compared_at="2026-01-01T00:00:00Z",
    )
    scopes = [{}, {"signed_repositories": [link]}]
    if fault == "missing":
        del pin["generation_sha256"]
    elif fault == "different":
        link["generation_sha256"] = "1b" * 32
    elif fault == "scope":
        link["scope_id"] = "other"
    elif fault == "ref":
        link["ref"] = "offline"
    elif fault == "duplicate":
        scopes.append(
            {"signed_repositories": [dict(link, generation_sha256="ab" * 32)]}
        )
    if fault:
        with pytest.raises(ValueError, match="signed provider publication"):
            match_signed_publications(probes, scopes)
    else:
        later = dict(link, compared_at="2026-01-02T00:00:00Z")
        scopes.insert(0, {"signed_repositories": [later]})
        assert match_signed_publications(probes, scopes) == {
            ("local", "daily"): evidence.timestamp(later["compared_at"])
        }


@pytest.mark.parametrize("version", [1, 2])
def test_history_retirement_requires_pinned_owner(retirement, version):
    _, reports, write, now = fleet_plan(retirement) if version == 2 else retirement
    reports["local"]["copies"][0]["quepaxa_history"] = dict(
        manifest_sha256="ab" * 32,
        node=1,
        voters=3,
        compacted=False,
        ready=dict(
            group=42,
            predecessor_epoch=7,
            plan_digest=[17] * 32,
            cut=dict(index=33, hash=[37] * 32),
        ),
    )
    result = evidence.reconcile(write(), lambda: now)
    assert result["status"] == evidence.UNVERIFIED
    local = next(row for row in result["scopes"] if row["id"] == "local")
    assert local["reason"] == "artifact owner requires a pinned inventory"


@pytest.mark.parametrize("version", [1, 2])
def test_native_retirement_requires_replayable_inventory(retirement, version):
    _, reports, write, now = fleet_plan(retirement) if version == 2 else retirement
    reports["local"]["copies"].append(
        dict(
            ref="saved",
            format="native_repository",
            expected_sha256="f0" * 32,
            status="verified_other_key",
            verified_object_count=2,
            wrappers=[
                dict(role="catalog", path="catalog.afe", wrapping_key_id="new"),
                dict(role="encrypted_shard", path="shard-1.afe", wrapping_key_id="new"),
            ],
        )
    )
    result = evidence.reconcile(write(), lambda: now)
    assert result["status"] == evidence.UNVERIFIED
    local = next(row for row in result["scopes"] if row["id"] == "local")
    assert local["reason"] == "native retirement requires a pinned inventory"


@pytest.mark.parametrize(
    "fault",
    [
        None,
        "live",
        "missing_pin",
        "changed_audit",
        "missing_copy",
        "wrong_identity",
        "wrong_digest",
        "uncovered_gcs",
        "volume",
        "no_recovery",
        "missing_report",
    ],
)
def test_standalone_retained_archives_replay_pinned_audits(
    backup_plan, tmp_path, fault
):
    plan, reports, _, receipts, _, publish, now = backup_plan
    plan["version"] = 3
    selected = {"local", "s3"}
    if fault == "uncovered_gcs":
        selected.add("gcs")
        gcs = next(s for s in plan["scopes"] if s["id"] == "gcs")
        del gcs["archive_recoveries"]
    if fault == "volume":
        selected.add("ebs")
    plan["scopes"] = [row for row in plan["scopes"] if row["id"] in selected]
    plan["fleet_retiring_keys"] = sorted(
        {key for row in plan["scopes"] for key in row["retiring_keys"]}
    )
    local = next(row for row in plan["scopes"] if row["id"] == "local")
    if fault != "live":
        local["scope"]["directory_envelope_roots"] = []
        audit = reports["local"]
        del audit["directory_envelope_coverage"]
        inventory = tmp_path / local["inventory"]
        contents = json.loads(inventory.read_bytes())
        for source in (audit, contents):
            source["copies"] = [
                copy for copy in source["copies"] if copy["format"] == "afe"
            ]
        inventory.write_text(json.dumps(contents))
        digest = local["inventory_sha256"] = audit["inventory_sha256"] = hashlib.sha256(
            inventory.read_bytes()
        ).hexdigest()
        for row in receipts["copies"]:
            if row["scope_id"] == "local":
                row["inventory_sha256"] = digest
    publish()
    for row in plan["scopes"]:
        row["report_sha256"] = hashlib.sha256(
            (tmp_path / row["report"]).read_bytes()
        ).hexdigest()
    if fault == "missing_pin":
        del local["report_sha256"]
    elif fault == "changed_audit":
        local["report_sha256"] = "01" * 32
    elif fault == "missing_copy":
        receipts["copies"].pop(0)
    elif fault == "wrong_identity":
        receipts["recovery_identity"] = "writer"
    elif fault == "wrong_digest":
        receipts["copies"][0]["sha256"] = "aa" * 32
    path = publish()
    raw = json.loads(path.read_bytes())
    del raw["voter_recovery"]
    if fault == "no_recovery":
        del raw["backup_recovery"]
    path.write_text(json.dumps(raw))
    if fault == "missing_report":
        (tmp_path / plan["backup_recovery"]["path"]).unlink()
    if fault in {"missing_pin", "uncovered_gcs", "volume", "no_recovery"}:
        with pytest.raises(ValueError):
            evidence.reconcile(path, lambda: now)
        return
    result = evidence.reconcile(path, lambda: now, dependency_manifest=True)
    if fault:
        assert result["status"] == evidence.UNVERIFIED
        assert "dependency_manifest" not in result
    else:
        assert result["status"] == evidence.CLEAR, json.dumps(result)
        assert result["fleet"]["backup_recovery"]["copy_count"] == 2
        assert result["fleet"]["backup_recovery"]["s3_archive_count"] == 1
        assert "voter_recovery" not in result["fleet"]
        assert manifest_scopes(result).keys() == selected


@pytest.mark.parametrize(
    "match,fields",
    [
        (evidence.match_gcs_archives, ("name", "generation")),
        (evidence.match_s3_archives, ("object_key", "version_id")),
    ],
)
def test_duplicate_cloud_copy_cannot_be_verified(match, fields):
    row = {fields[0]: "backup", fields[1]: "1", "state": "live"}
    entry = {"archive_recoveries": [row], "retiring_archive_ciphers": []}
    result = {}
    match(entry, {"copies": [row, dict(row)]}, None, [], result, None)
    assert result["archive_recovery_count"] == 0
    assert result["status"] == evidence.UNVERIFIED
    assert "inventory identity" in result["reason"]


def test_archive_reconciliation_keeps_independent_evidence():
    verified = []

    def verify(pin, copy):
        if pin == 1:
            raise ValueError("stale receipt")
        verified.append(copy)

    count, errors = evidence.reconcile_archive_restores(
        [1, 2, 3, 4, 4],
        [1, 2, 2, 4],
        provider="fixture",
        identity=lambda value: value,
        verify=verify,
    )
    assert verified == [2] and count == 1
    assert errors == [
        "duplicate fixture inventory identity",
        "stale receipt",
        "unexpected or duplicate fixture restore",
        "unexpected or duplicate fixture restore",
        "missing fixture restore",
    ]


@pytest.mark.parametrize("fault", ["present", "directory", "link", "alias"])
def test_mounted_destruction_stays_absent_outside_a_walk(tmp_path, fault):
    base = tmp_path.resolve()
    root = base / "mounted"
    root.mkdir()
    path = base / "detached" / "expired.afe"
    identity = dict(ref="retired", format="afe")
    digest = hashlib.sha256(b"expired").hexdigest()
    copy = dict(
        **identity,
        path=str(path.relative_to(base)),
        sha256=digest,
        disposition="destroyed",
    )
    row = dict(**identity, expected_sha256=digest, status="destruction_confirmed")
    pins = evidence.SnapshotPaths()
    evidence.match_local_inventory(
        json.dumps(dict(version=1, copies=[copy])).encode(),
        dict(copies=[row]),
        inventory_dir=base,
        snapshot_paths=pins,
    )
    merged = evidence.SnapshotPaths()
    merged.include(pins)
    args = {root: "mounted"}, {"mounted"}, {}
    # The expired generation's parent can have been removed too.
    scan = evidence.MountedGenerations()
    evidence.verify_mounted_files(*args, inventory=merged, generations=scan)
    scan.check()
    if fault == "alias":
        # The leaf is still absent, but the approved physical location changed.
        path.parent.symlink_to(root, target_is_directory=True)
    else:
        path.parent.mkdir()
        if fault == "directory":
            path.mkdir()
        elif fault == "link":
            path.symlink_to(base / "missing")
        else:
            path.write_bytes(b"expired")
    with pytest.raises(ValueError, match="mounted"):
        scan.check()
    with pytest.raises(ValueError, match="mounted"):
        evidence.verify_mounted_files(*args, inventory=merged)


@pytest.mark.parametrize(
    "fault", ["manifest", "blob", "file", "missing", "other_scope"]
)
def test_mounted_repository_after_last_manifest_destroyed(tmp_path, fault):
    base = tmp_path.resolve()
    root = base / "repo"
    manifests = root / "manifests"
    blobs = root / "blobs" / "sha256"
    manifests.mkdir(parents=True)
    blobs.mkdir(parents=True)
    identity = dict(ref="retired", format="native_repository")
    digest = hashlib.sha256(b"manifest").hexdigest()
    copies = [dict(**identity, path=root.name, sha256=digest, disposition="destroyed")]
    rows = [dict(**identity, expected_sha256=digest, status="destruction_confirmed")]
    # The orphan is still required even after destruction of the last manifest.
    orphan = hashlib.sha256(b"orphan").hexdigest()
    (blobs / orphan).write_bytes(b"orphan")
    identity = dict(ref="orphan", format="afe")
    copies.append(
        dict(**identity, path=str((blobs / orphan).relative_to(base)), sha256=orphan)
    )
    rows.append(
        dict(
            **identity,
            expected_sha256=orphan,
            object_id="ab" * 16,
            status="verified_other_key",
        )
    )
    coverage = dict(path=str(root), status="verified", manifest_count=0, blob_count=1)
    pins = evidence.SnapshotPaths()
    evidence.match_local_inventory(
        json.dumps(dict(version=1, copies=copies)).encode(),
        dict(copies=rows, repository_coverage=[coverage]),
        inventory_dir=base,
        snapshot_paths=pins,
    )
    merged = evidence.SnapshotPaths()
    merged.include(pins)

    def verify():
        return evidence.verify_mounted_files(
            {root: "repo"}, {"repo"}, {}, inventory=merged
        )

    assert verify()["verified_payloads"] == 1
    if fault == "manifest":
        (manifests / digest).write_bytes(b"manifest")
    elif fault in {"blob", "other_scope"}:
        (blobs / digest).write_bytes(b"manifest")
        if fault == "other_scope":
            other = evidence.SnapshotPaths()
            other.register(blobs, dict(format="afe", path=digest, sha256=digest), {})
            merged.include(other)
    else:
        manifests.rmdir()
        if fault == "file":
            manifests.touch()
    with pytest.raises(ValueError, match="mounted (repository|payload)"):
        verify()


def test_overlapping_mounted_repository_audits_must_agree(tmp_path):
    root = tmp_path.resolve() / "repo"
    first = evidence.SnapshotPaths()
    second = evidence.SnapshotPaths()
    first.register_repository(root, (), ())
    second.register_repository(root, (), ["ab" * 32])
    with pytest.raises(ValueError, match="conflicting mounted inventory"):
        first.include(second)


@pytest.mark.parametrize(
    "fault", [None, "blob", "manifest", "missing", "unlisted", "lock"]
)
@pytest.mark.parametrize("restored", [True, False])
def test_mounted_repository_rechecks_registered_objects(tmp_path, fault, restored):
    root = tmp_path.resolve() / "restore"
    manifests = root / "manifests"
    blobs = root / "blobs" / "sha256"
    manifests.mkdir(parents=True)
    blobs.mkdir(parents=True)
    manifest = hashlib.sha256(b"manifest").hexdigest()
    blob = hashlib.sha256(b"shard").hexdigest()
    (manifests / manifest).write_bytes(b"manifest")
    (blobs / blob).write_bytes(b"shard")
    lock = blobs / (blob + ".publish.lock")
    lock.touch()
    pins = evidence.SnapshotPaths()
    pins.register(
        root.parent,
        dict(format="native_repository", path=root.name, sha256=manifest),
        dict(wrappers=[dict(content_sha256=blob)]),
    )
    if fault == "blob":
        (blobs / blob).write_bytes(b"other")
    elif fault == "manifest":
        (manifests / manifest).write_bytes(b"mismatch")
    elif fault == "missing":
        (blobs / blob).unlink()
    elif fault == "unlisted":
        (blobs / ("a" * 64)).write_bytes(b"unlisted")
    elif fault == "lock":
        lock.write_bytes(b"other")
    args = ({root: "repo"}, {"repo"} if restored else set(), {})
    if fault:
        with pytest.raises(ValueError):
            evidence.verify_mounted_files(*args, inventory=pins)
    else:
        result = evidence.verify_mounted_files(*args, inventory=pins)
        counter = "verified_payloads" if restored else "verified_local_payloads"
        assert result[counter] == 2


@pytest.mark.parametrize(
    "fault",
    ["missing", "extra", "empty", "duplicate", "old", "alias", "old_version", "null"],
)
def test_pending_keyring_must_be_approved_before_first_restart(rolling_plan, fault):
    plan, reports, document, reconcile = rolling_plan
    pin = plan["voter_recovery"]["rolling"]["cluster-1"]
    kms = reports["gcs"]["retiring_keys"][0]
    document.update(voters=[], final={})
    rings = pin["keyrings"] = {v: ["new"] for v in pin["order"]}
    if fault == "missing":
        del rings["3"]
    elif fault == "extra":
        rings["4"] = ["new"]
    elif fault == "empty":
        rings["3"] = []
    elif fault == "duplicate":
        rings["3"].append("new")
    elif fault == "old":
        rings["3"].append("old")
    elif fault == "alias":
        rings["3"].append(kms.replace("/123/", "/tenant/"))
    elif fault == "old_version":
        rings["3"].append(kms + "/cryptoKeyVersions/2")
    else:
        pin["keyrings"] = None
    result = reconcile(rotation_progress=True)
    assert result["status"] == evidence.UNVERIFIED
    assert "clusters" not in result


@pytest.mark.parametrize("progress", [True, False])
def test_recheck_trusted_checkpoint_after_rotation_decision(
    rolling_plan, tmp_path, monkeypatch, progress
):
    _, _, _, reconcile = rolling_plan
    previous = reconcile(rotation_progress=True)
    assert previous["status"] == evidence.PROGRESS
    checkpoint = tmp_path / "previous.json"
    checkpoint.write_text(json.dumps(previous))
    operation = "require_continuation" if progress else "checkpoint_digest"
    original = getattr(evidence, operation)

    def replace_checkpoint(*args):
        result = original(*args)
        checkpoint.write_text("{}")
        return result

    monkeypatch.setattr(evidence, operation, replace_checkpoint)
    with pytest.raises(ValueError, match="evidence changed during fleet"):
        reconcile(rotation_progress=progress, resume_from=checkpoint)


def test_exact_keyring_reconciles_observed_and_planned_stores(rolling_plan, tmp_path):
    plan, _, document, reconcile = rolling_plan
    pin = plan["voter_recovery"]["rolling"]["cluster-1"]
    pin["keyrings"] = {v: ["shared", "new"] for v in pin["order"]}
    complete = deepcopy(document)
    document.update(voters=[], final={})
    previous = reconcile(rotation_progress=True)
    first = previous["clusters"]["cluster-1"]
    assert first["required_keys"] == ["new"]
    assert first["expected_available_keys"] == ["new", "shared"]
    assert previous["retirement_blockers"] == {"keys": {}, "archive_ciphers": {}}
    document.update(complete)
    assert reconcile()["status"] == evidence.UNVERIFIED
    for row in document["voters"]:
        row["restart"]["available_keys"].append("shared")
    assert reconcile()["status"] == evidence.UNVERIFIED
    for live in document["final"]["cluster-1"]["live_inputs"].values():
        live["available_keys"].append("shared")
    checkpoint = tmp_path / "progress.json"
    checkpoint.write_text(json.dumps(previous))
    assert (
        reconcile(rotation_progress=True, resume_from=checkpoint)["status"]
        == evidence.PROGRESS
    )
    assert reconcile()["status"] == evidence.CLEAR
    first["expected_available_keys"].remove("shared")
    checkpoint.write_text(json.dumps(previous))
    with pytest.raises(ValueError, match="checkpoint"):
        reconcile(rotation_progress=True, resume_from=checkpoint)
    document["voters"][0]["restart"]["available_keys"].append("unexpected")
    assert reconcile()["status"] == evidence.UNVERIFIED


def test_progress_binds_cross_scope_retirement_blockers(rolling_plan, tmp_path):
    _, reports, _, reconcile = rolling_plan
    key = reports["gcs"]["retiring_keys"][0]
    reports["local"]["copies"][0]["wrapping_key_id"] = key + "/cryptoKeyVersions/3"
    progress = reconcile(rotation_progress=True)
    blockers = progress["retirement_blockers"]
    assert blockers["keys"] == {
        key: [dict(scope_id="local", ref="generation", format="directory_key")]
    }
    assert progress["retained_dependency"] is True
    checkpoint = tmp_path / "progress.json"
    blockers["keys"][key][0]["ref"] = "different-generation"
    checkpoint.write_text(json.dumps(progress))
    with pytest.raises(ValueError, match="checkpoint"):
        reconcile(rotation_progress=True, resume_from=checkpoint)
    with pytest.raises(ValueError, match="checkpoint"):
        reconcile(resume_from=checkpoint)


@pytest.mark.parametrize("index", [False, True])
@pytest.mark.parametrize(
    "fault",
    [
        None,
        "empty",
        "zero_pin",
        "empty_pin",
        "manifest_pin",
        "manifest_receipt",
        "manifest",
        "replaced_after_hash",
        "wrong_domain",
        "run",
        "order",
        "omitted",
        "extra",
        "missing",
        "duplicate",
        "unexpected",
        "envelope",
    ],
)
def test_mounted_checkpoint_replays_native_commitment(
    mounted_plan, mixed_snapshots, tmp_path, index, fault, monkeypatch
):
    plan, reports, receipts, reconcile = mixed_snapshots
    row = next(r for r in receipts if r["scope_id"] == "compute")
    scope = row["local_scope_id"]
    entry = next(s for s in plan["scopes"] if s["id"] == scope)
    inventory = tmp_path / entry["inventory"]
    doc = json.loads(inventory.read_bytes())
    audit = reports[scope]
    original = audit["copies"][0]
    root = tmp_path / scope
    envelope = root / "directory.key"
    cut = root / "index" if index else root
    cut.mkdir(exist_ok=True)
    manifest = cut / "manifest.bin"
    manifest.write_bytes(b"sealed manifest")
    (cut / "wal.lock").touch()
    item = dict(
        ref="checkpoint",
        owner="voter",
        path=str(cut.relative_to(tmp_path)),
        format="directory_index_checkpoint"
        if index
        else "directory_primary_checkpoint",
    )
    proof = dict(
        ref=item["ref"],
        format=item["format"],
        object_id=original["object_id"],
        wrapping_key_id=original["wrapping_key_id"],
        envelope_sha256=original["expected_sha256"],
        manifest_cipher="aes256-gcm",
        status="verified_other_key",
    )
    proof["manifest_sha256"] = hashlib.sha256(manifest.read_bytes()).hexdigest()
    if index:
        identity = dict(
            lsm_scope="graph_reverse",
            index_name="profiles",
            manifest_sha256=proof["manifest_sha256"],
        )
        item.update(
            envelope=scope + "/directory.key",
            envelope_sha256=original["expected_sha256"],
            **identity,
        )
        proof.update(identity)
        prefix = (
            b"antfly/directory-index-checkpoint/digest/v1\0graph_reverse\0"
            + hashlib.sha256(b"profiles").digest()
        )
    else:
        prefix = b"antfly/directory-primary-checkpoint/digest/v1\0"
    # Manifest order differs from both lexical and numeric traversal.
    runs = (
        {} if fault == "empty" else {31: b"sealed-31", 7: b"sealed-7", 18: b"sealed-18"}
    )
    commitment = (
        prefix
        + hashlib.sha256(envelope.read_bytes()).digest()
        + hashlib.sha256(manifest.read_bytes()).digest()
    )
    for run, contents in runs.items():
        (cut / "runs").mkdir(exist_ok=True)
        (cut / "runs" / f"{run}.tbl").write_bytes(contents)
        commitment += run.to_bytes(8, "little") + hashlib.sha256(contents).digest()
    item["sha256"] = proof["expected_sha256"] = hashlib.sha256(commitment).hexdigest()
    proof["run_ids"] = list(runs)
    proof["run_cipher_counts"] = {"aes256-gcm": len(runs)}
    if fault == "replaced_after_hash":
        original_digest = snapshot_audit.hash_generation

        def replace_after_hash(stream, size):
            result = original_digest(stream, size)
            if result.digest() == hashlib.sha256(b"sealed-18").digest():
                (cut / "runs" / "18.tbl").write_bytes(b"sealed-19")
            return result

        monkeypatch.setattr(snapshot_audit, "hash_generation", replace_after_hash)
    elif fault == "wrong_domain":
        if index:
            item["lsm_scope"] = proof["lsm_scope"] = "graph_forward"
        else:
            item["sha256"] = proof["expected_sha256"] = hashlib.sha256(
                commitment.replace(b"primary-checkpoint", b"index-checkpoint")
            ).hexdigest()
    elif fault == "order":
        proof["run_ids"].reverse()
    elif fault == "omitted":
        del proof["run_ids"]
    elif fault == "duplicate":
        proof["run_ids"][1] = 31
    elif fault in ("zero_pin", "empty_pin"):
        proof["manifest_sha256"] = (
            "00" * 32 if fault == "zero_pin" else hashlib.sha256(b"").hexdigest()
        )
        with pytest.raises(ValueError, match="invalid checkpoint manifest digest"):
            retained_model.local_dependencies(proof, False)
        item["manifest_sha256"] = proof["manifest_sha256"]
    elif fault == "manifest_pin":
        # Two agreeing pins still have to describe the mounted bytes.
        item["manifest_sha256"] = proof["manifest_sha256"] = "cf" * 32
    elif fault == "manifest_receipt":
        # An optional primary pin becomes mandatory once approved.
        item["manifest_sha256"] = hashlib.sha256(manifest.read_bytes()).hexdigest()
        proof.pop("manifest_sha256", None)
    elif fault == "manifest":
        if index:
            # Leave the original aggregate and mounted bytes intact.
            item["manifest_sha256"] = proof["manifest_sha256"] = "fe" * 32
        else:
            manifest.write_bytes(b"other manifest")
    elif fault == "run":
        (cut / "runs" / "18.tbl").write_bytes(b"other run")
    elif fault == "extra":
        (cut / "runs" / "100.tbl").touch()
    elif fault == "missing":
        (cut / "runs" / "31.tbl").unlink()
    elif fault == "unexpected":
        (cut / "unexpected").touch()
    elif fault == "envelope":
        envelope.write_bytes(b"other envelope")
    doc["copies"].append(item)
    audit["copies"].append(proof)
    raw = json.dumps(doc).encode()
    inventory.write_bytes(raw)
    entry["inventory_sha256"] = audit["inventory_sha256"] = row[
        "local_inventory_sha256"
    ] = hashlib.sha256(raw).hexdigest()
    result = reconcile()
    if fault in (None, "empty"):
        assert result["status"] == evidence.CLEAR, result
        assert (
            result["fleet"]["snapshot_recovery"]["mounted_files"][
                "verified_checkpoints"
            ]
            == 1
        )
    else:
        assert result["status"] == evidence.UNVERIFIED, result
        assert "dependency_manifest" not in result


@pytest.fixture(params=["artifact_root", "pgwire_spool"])
def packaged_artifact(request, tmp_path):
    if not os.environ.get("ANTFLY_BIN"):
        pytest.skip("requires the packaged CLI")
    fmt = request.param
    import struct
    import subprocess

    def storage(*args):
        return subprocess.check_output(
            [os.environ["ANTFLY_BIN"], "storage", *args], timeout=30
        )

    base = tmp_path.resolve()
    ring = base / "ring"
    ring.touch(mode=0o600)
    ring.write_text(
        json.dumps(
            dict(active="current", keys=[dict(id="current", key=os.urandom(32).hex())])
        )
    )
    root = base / "restored"
    if fmt == "pgwire_spool":
        namespace = (
            storage("provision-pgwire-spool", root, "--keyring", ring).decode().strip()
        )
        audit = json.loads(storage("verify-pgwire-spool", root, namespace, ring))
    else:
        source = base / "plaintext"
        relative = "buckets/docs/objects/segments/body"
        obj = source / relative
        obj.parent.mkdir(parents=True)
        payload = os.urandom(300001)
        mime = b"application/private-index"
        obj.write_bytes(
            b"AFOBJ001"
            + struct.pack("<QI", len(payload), len(mime))
            + hashlib.sha256(payload).hexdigest().encode()
            + mime
            + payload
        )
        audit = json.loads(storage("encrypt-artifacts", source, root, ring))
    item = dict(
        path=root.name,
        format=fmt,
        sha256=audit["sha256"],
        envelope_sha256=audit["envelope_sha256"],
    )
    item.update(ref="retained", namespace=audit["namespace"])
    target = root / ("artifact.key" if fmt == "pgwire_spool" else relative)
    return root, ring, item, audit, target


def test_packaged_mounted_artifact_retirement(packaged_artifact, retirement, capsys):
    import shutil

    import verify_artifact_recovery as recovery
    import verify_retained_backup_keys as retention

    root, ring, item, _, target = packaged_artifact
    base = root.parent
    cli = os.environ["ANTFLY_BIN"]
    inventory = base / "inventory.json"
    inventory.write_text(json.dumps({"version": 1, "copies": [item]}))
    digest = hashlib.sha256(inventory.read_bytes()).hexdigest()
    option = (
        "--spool-keyring" if item["format"] == "pgwire_spool" else "--artifact-keyring"
    )
    assert (
        retention.main(
            [
                str(inventory),
                "--antfly",
                cli,
                option,
                str(ring),
                "--retiring-key",
                "old",
            ]
        )
        == 0
    )
    plan, reports, publish, _ = retirement
    reports["local"] = json.loads(capsys.readouterr().out)
    entry = next(scope for scope in plan["scopes"] if scope["id"] == "local")
    entry.update(inventory=inventory.name, inventory_sha256=digest)
    entry["scope"]["directory_envelope_roots"] = []
    entry["retained_roots"] = {
        str(root): {"kind": item["format"], "refs": [item["ref"]]}
    }
    restored = shutil.copytree(root, base / "cold")
    drill = base / "drill.json"
    scope = {
        "inventory": inventory.name,
        "inventory_sha256": digest,
        "roots": {item["ref"]: {"path": restored.name, "keyring": ring.name}},
    }
    drill.write_text(json.dumps({"version": 1, "scopes": {"local": scope}}))
    assert (
        recovery.main([str(drill), "--antfly", cli, "--recovery-identity", "operator"])
        == 0
    )
    receipt = base / "receipt.json"
    receipt.write_text(capsys.readouterr().out)
    plan.update(
        version=3,
        scopes=[entry],
        fleet_retiring_keys=["old"],
        artifact_recovery={
            "path": receipt.name,
            "sha256": hashlib.sha256(receipt.read_bytes()).hexdigest(),
            "recovery_identity": "operator",
            "verify_mounted_files": True,
        },
    )

    def verify():
        return evidence.reconcile(
            publish(), lambda: datetime.now(UTC), dependency_manifest=True
        )

    result = verify()
    assert result["status"] == evidence.CLEAR, result
    assert (
        result["fleet"]["artifact_recovery"]["mounted_files"]["verified_artifact_roots"]
        == 1
    )
    target.write_bytes(bytes(target.stat().st_size))
    rejected = verify()
    assert rejected["status"] == evidence.UNVERIFIED
    assert "dependency_manifest" not in rejected


@pytest.mark.parametrize("restored", [True, False])
def test_mounted_native_artifact_inventory(packaged_artifact, restored):
    root, _, item, audit, target = packaged_artifact
    base = root.parent
    pins = evidence.SnapshotPaths()
    pins.register(base, item, audit)
    inventory = evidence.SnapshotPaths()
    inventory.include(pins)

    def verify():
        return evidence.verify_mounted_files(
            {root: "local"}, {"local"} if restored else set(), {}, inventory=inventory
        )

    assert verify()["verified_artifact_roots"] == 1
    original = target.read_bytes()
    target.write_bytes(original[:-1] + bytes([original[-1] ^ 1]))
    with pytest.raises(ValueError, match="mounted artifact .* differs"):
        verify()
    target.write_bytes(original)
    moved = target.rename(target.with_name("moved"))
    with pytest.raises(ValueError, match="mounted artifact"):
        verify()
    moved.rename(target)
    (root / "unlisted").touch()
    with pytest.raises(ValueError, match="mounted artifact"):
        verify()


@pytest.mark.parametrize(
    "fault", [None, "payload", "lock", "envelope", "count", "size"]
)
def test_snapshot_mount_rechecks_artifact(
    mounted_plan, mixed_snapshots, tmp_path, fault
):
    plan, reports, receipts, reconcile = mixed_snapshots
    scope = "restored-compute-4"
    row = next(r for r in receipts if r["local_scope_id"] == scope)
    entry = next(s for s in plan["scopes"] if s["id"] == scope)
    inventory = tmp_path / entry["inventory"]
    doc = json.loads(inventory.read_bytes())
    audit = reports[scope]
    root = tmp_path / scope / "artifacts"
    root.mkdir()
    files = {
        "artifact.key": b"key",
        "artifact.key.lock": b"lock" if fault == "lock" else b"",
        "body": b"payload",
    }
    leaves = []
    for name, content in files.items():
        (root / name).write_bytes(content)
        leaves.append(
            hashlib.sha256(name.encode() + hashlib.sha256(content).digest()).digest()
        )
    digest = hashlib.sha256(
        b"antfly/artifact-inventory/v1\0" + b"".join(sorted(leaves))
    ).hexdigest()
    fields = dict(
        format="artifact_root",
        ref="artifacts",
        namespace="ab" * 32,
        envelope_sha256=hashlib.sha256(
            b"bad" if fault == "envelope" else b"key"
        ).hexdigest(),
    )
    doc["copies"].append(dict(**fields, path=scope + "/artifacts", sha256=digest))
    audit["copies"].append(
        dict(
            **fields,
            expected_sha256=digest,
            status="verified_other_key",
            wrapping_key_id="new",
            envelope_cipher="aes256-gcm",
            data_key_id="artifact-data:v1:" + "ab" * 32,
            object_cipher_counts={"aes256-gcm": 1},
            verified_object_count=1,
            file_count=3 + (fault == "count"),
            logical_bytes=1,
            physical_bytes=sum(map(len, files.values())) + (fault == "size"),
        )
    )
    raw = json.dumps(doc).encode()
    inventory.write_bytes(raw)
    pin = hashlib.sha256(raw).hexdigest()
    entry["inventory_sha256"] = audit["inventory_sha256"] = row[
        "local_inventory_sha256"
    ] = pin
    if fault == "payload":
        (root / "body").write_bytes(b"changed")
    result = reconcile()
    outcome = result["fleet"]["snapshot_recovery"]
    if fault:
        assert result["status"] == outcome["status"] == evidence.UNVERIFIED
        assert "dependency_manifest" not in result
    else:
        assert result["status"] == evidence.CLEAR, outcome
        assert outcome["mounted_files"]["verified_artifact_roots"] == 1


@pytest.mark.parametrize("ordinary", [True, False])
@pytest.mark.parametrize(
    "fault",
    [
        None,
        "changed",
        "moved",
        "missing",
        "unlisted_lock",
        "missing_tree",
        "domain",
        "wrapper_digest",
        "wrapper_location",
        "partial_wrappers",
    ],
)
@pytest.mark.parametrize("restored", [True, False])
def test_mounted_raft_generation(tmp_path, ordinary, fault, restored):
    import struct

    root = tmp_path.resolve() / "node"
    contents = {
        "raft-log/state-wal/directory.key": b"log",
        "managed-apply/data-apply-store/directory.key": b"apply",
        "managed-apply/data-apply-groups/group-7/directory.key": b"group",
        "raft-log/state-wal/wal/1": b"first",
        "managed-apply/data-apply-store/manifest.bin": b"second",
    }
    (root / "snapshots").mkdir(parents=True)
    if ordinary:
        # Independently audited primary is outside the three voter trees.
        (root / "primary.aflite").write_bytes(b"primary")
    else:
        contents.update({"primary.aflite": b"primary", "cohort.manifest": b"cohort"})
        (root / "primary.aflite.aflite-lock").touch()
    domain = (
        b"ordinary-state" if ordinary != (fault == "domain") else b"physical-generation"
    )
    tree = hashlib.sha256(b"antfly/raft/retained-" + domain + b"/v1\0")
    envelopes = {}
    for relative, content in sorted(contents.items()):
        path = root / relative
        path.parent.mkdir(parents=True, exist_ok=True)
        path.write_bytes(content)
        digest = hashlib.sha256(content).digest()
        if path.name == "directory.key":
            envelopes[path] = digest.hex()
        tree.update(
            struct.pack(">IQ", len(relative), len(content)) + relative.encode() + digest
        )
    (root / "raft-log/state-wal/writer.lock").touch()
    target = root / "raft-log/state-wal/wal/1"
    if fault == "changed":
        target.write_bytes(b"other")
    elif fault == "moved":
        target.rename(target.with_name("2"))
    elif fault == "missing":
        target.unlink()
    elif fault == "unlisted_lock":
        (target.parent / "writer.lock").touch()
    elif fault == "missing_tree":
        (root / "snapshots").rmdir()
    from recovery.key_dependency import RAFT_STATE_LOCAL_ROLES, apply_group_key_path

    locations = dict(RAFT_STATE_LOCAL_ROLES, apply_group=apply_group_key_path(7))
    wrappers = [
        dict(role=role, path=path, envelope_sha256=envelopes[root / path])
        for role, path in locations.items()
    ]
    if fault == "wrapper_digest":
        wrappers[0]["envelope_sha256"] = "aa" * 32
    elif fault == "wrapper_location":
        wrappers[0]["path"] = wrappers[1]["path"]
    elif fault == "partial_wrappers":
        wrappers.pop()
    pins = evidence.SnapshotPaths()
    pins.register(
        root.parent,
        dict(
            path=root.name,
            format="raft_ordinary_state" if ordinary else "raft_physical_generation",
            sha256=tree.hexdigest(),
            descriptor=dict(group=7),
        ),
        dict(files=len(contents), wrappers=wrappers),
    )
    args = ({root: "local"}, {"local"} if restored else set(), envelopes)
    # An empty directory contributes no member to a physical generation.
    if fault and (ordinary or fault != "missing_tree"):
        with pytest.raises(ValueError, match="mounted"):
            evidence.verify_mounted_files(*args, inventory=pins)
    else:
        result = evidence.verify_mounted_files(*args, inventory=pins)
        assert result["verified_raft_generations"] == 1


@pytest.mark.parametrize("fmt", ["directory_key", "afe", "raft_rotation_capture"])
def test_shared_local_mount_rejects_conflicting_commitments(tmp_path, fmt):
    merged = evidence.SnapshotPaths()
    for digest in ("ab" * 32, "ab" * 32, "cd" * 32):
        pins = evidence.SnapshotPaths()
        pins.register(tmp_path, {"path": "same", "format": fmt, "sha256": digest}, {})
        if digest == "cd" * 32:
            with pytest.raises(ValueError, match="conflicting mounted inventory"):
                merged.include(pins)
        else:
            merged.include(pins)


@pytest.mark.parametrize(
    "store", ["vector-blocks", "source-vectors", "posting-segments"]
)
@pytest.mark.parametrize(
    "fault",
    [
        None,
        "late_control",
        "late_block",
        "late_wal",
        "missing_pin",
        "other_control",
        "other_directory",
        "wrong_name",
        "wrong_kind",
        "relabel_active",
        "overlapping_active",
        "empty_append",
    ],
)
@pytest.mark.parametrize("mode", ["local", "mounted"])
def test_vector_membership_is_bound_to_the_directory(tmp_path, store, fault, mode):
    import verify_retained_backup_keys as retention
    from recovery.index_controls import native_member

    root = tmp_path.resolve()
    posting = store == "posting-segments"
    directory = root / "indexes/dense" / store if posting else root / store
    directory.mkdir(parents=True)
    current = directory / "CURRENT"
    wal = directory / ("wal-8.afpw" if posting else "wal-8.afvw")
    block = directory / ("segment-3.afps" if posting else "block-3-1.afvb")
    audit = dict(
        sealed_extents=[],
        active_extent=dict(generation=8, committed_bytes=42),
        segments=[
            dict(
                generation=3,
                admission_checksum=9,
                **({} if posting else dict(shard=1, logical_bytes=56)),
            )
        ],
    )
    if fault == "relabel_active" or (fault == "overlapping_active" and mode == "local"):
        audit["active_extent"]["committed_bytes"] = 0
    pins = evidence.SnapshotPaths()
    for path in (wal, block, current):
        path.write_bytes(b"authenticated")
    if fault in {"late_wal", "empty_append"}:
        other = directory / ("wal-9.afpw" if posting else "wal-9.afvw")
        other.write_bytes(b"" if fault == "empty_append" else b"extra")
    if fault == "late_block":
        (directory / ("segment-4.afps" if posting else "block-4-1.afvb")).write_bytes(
            b"extra"
        )
    if fault == "late_control":
        late = root / "retained" / store
        late.mkdir(parents=True)
        (late / "CURRENT").write_bytes(current.read_bytes())

    def verify():
        items, rows = [], []
        for path in (wal, block, current):
            identity = native_member(path)
            if path == block:
                if fault == "missing_pin":
                    continue
                if fault == "wrong_name":
                    identity["artifact_id"] += 1
                if fault == "wrong_kind":
                    identity["kind"] = "text_segment"
                if fault == "other_directory":
                    elsewhere = root / "staged" / store / path.name
                    elsewhere.parent.mkdir(parents=True)
                    path.rename(elsewhere)
                    path = elsewhere
            item = dict(
                ref=path.name,
                path=str(path.relative_to(root)),
                sha256=hashlib.sha256(path.read_bytes()).hexdigest(),
                **identity,
            )
            if posting:
                item["index_name"] = "dense"
            if path != current:
                item["control_ref"] = (
                    "other" if fault == "other_control" else current.name
                )
            if fault == "relabel_active" and path == wal:
                del item["control_ref"]
            row = audit if path == current else {}
            if mode == "local":
                items.append(item)
                rows.append(dict(row, status="verified"))
            else:
                pins.register(root, item, row)
        if mode == "local":
            _, _, generations, _ = retention.directory_envelope_members(root)
            return retention.check_vector_coverage(root, generations, items, rows, root)
        combined = evidence.SnapshotPaths()
        combined.include(pins)
        # An overlapping live scope can use its own reference names.
        other = evidence.SnapshotPaths()
        if fault == "overlapping_active":
            audit["active_extent"]["committed_bytes"] = 0
        for path in (wal, block, current):
            item = dict(
                ref="scope2-" + path.name,
                path=str(path.relative_to(root)),
                sha256=hashlib.sha256(path.read_bytes()).hexdigest(),
                **native_member(path),
            )
            if posting:
                item["index_name"] = "dense"
            if path != current:
                item["control_ref"] = "scope2-CURRENT"
            if fault == "overlapping_active" and path == wal:
                continue
            other.register(root, item, audit if path == current else {})
        combined.include(other)
        return evidence.verify_mounted_files(
            {root: "restored"}, {"restored"}, {}, inventory=combined
        )

    if fault in (None, "empty_append"):
        result = verify()
        if mode == "mounted":
            assert result["verified_payloads"] == 3
    else:
        with pytest.raises(ValueError, match="vector"):
            verify()


@pytest.mark.parametrize("member", ["CURRENT", "wal-8.afpw", "segment-3.afps"])
@pytest.mark.parametrize("generation", ["", ".repair-shadow-5"])
def test_posting_inventory_matches_physical_owner(tmp_path, member, generation):
    from recovery.index_controls import VectorInventory, native_member

    path = tmp_path / generation / "indexes/dense/posting-segments" / member
    identity = native_member(path)
    item = dict(identity, index_name="other", ref=member)
    audit = dict(
        sealed_extents=[],
        active_extent=dict(generation=8, committed_bytes=42),
        segments=[dict(generation=3, admission_checksum=9)],
    )
    with pytest.raises(ValueError, match="posting index owner"):
        VectorInventory().register(path, identity, item, audit)


@pytest.mark.parametrize(
    "name", ["SOURCE_DIRECTORY", "GC_DEADLINE", "SOURCE_CHECKPOINT"]
)
def test_source_controls_must_be_pinned_to_native_names(tmp_path, name):
    root = tmp_path.resolve()
    store = root / "source-vectors"
    store.mkdir()
    path = store / name
    path.write_bytes(b"receipt")
    pins = evidence.SnapshotPaths()

    def check():
        return evidence.verify_mounted_files(
            {root: "restored"}, {"restored"}, {}, inventory=pins
        )

    with pytest.raises(ValueError, match="unlisted mounted vector"):
        check()
    item = dict(
        format="directory_source_control",
        path=str(path.relative_to(root)),
        control_name="different",
        sha256=hashlib.sha256(path.read_bytes()).hexdigest(),
    )
    with pytest.raises(ValueError, match="identity"):
        pins.register(root, item, {})
    item["control_name"] = name
    pins.register(root, item, {})
    assert check()["verified_payloads"] == 1


@pytest.mark.parametrize(
    "relative",
    [
        "vector-blocks/block-2-0.afvb.tmp-7",
        "source-vectors/SOURCE_CHECKPOINT.tmp-9",
        "source-vectors/wal-2.afvw.tmp-456",
        "posting-segments/CURRENT.tmp-7",
        "posting-segments/segment-3.afps.tmp-7",
        "vector-blocks/spool-123-0.tmp",
        "vector-blocks/compact-7-3.tmp",
    ],
)
def test_mounted_unfinished_vector_publication_blocks_retirement(tmp_path, relative):
    root = tmp_path.resolve()
    path = root / relative
    path.parent.mkdir()
    (path.parent / "notes.tmp-1").touch()

    def check():
        return evidence.verify_mounted_files({root: "restored"}, {"restored"}, {})

    check()
    path.write_bytes(b"staging")
    with pytest.raises(ValueError, match="unfinished vector"):
        check()


def test_mounted_inventory_requires_a_verifier_for_every_retained_format(tmp_path):
    from recovery.key_dependency import RETAINED_FORMATS

    for fmt in RETAINED_FORMATS:
        pins = evidence.SnapshotPaths()
        item = dict(format=fmt, path="copy", envelope="key", sha256="ab" * 32)
        if fmt in ("auth_seed", "metadata_seed"):
            item["generation"] = "ha-1"
        pins.register(tmp_path, item, dict(wrappers=[]))
        if fmt in ("auth_seed", "metadata_seed"):
            assert pins.standby_seeds == {tmp_path / "copy": (fmt, "ha-1")}
        assert fmt == "directory_key" or any(
            (pins.checkpoints, pins.payloads, pins.trees)
        ), fmt
    with pytest.raises(ValueError, match="missing mounted verification"):
        evidence.SnapshotPaths().register(
            tmp_path, dict(format="unknown", path="copy"), {}
        )


@pytest.mark.parametrize("fault", [None, "missing", "swapped", "extra"])
@pytest.mark.parametrize("restored", [True, False])
def test_mounted_rotation_capture(tmp_path, fault, restored):
    root = tmp_path.resolve() / "capture"
    root.mkdir()
    tree = hashlib.sha256(b"antfly/raft/retained-rotation-capture/v1\0")
    for name in ("rotation.json", "cohort.manifest", "projection.afe", "primary.afe"):
        body = name.encode()
        tree.update(hashlib.sha256(body).digest())
        (root / name).write_bytes(body)
    if fault == "missing":
        (root / "rotation.json").unlink()
    elif fault == "swapped":
        (root / "primary.afe").write_bytes(b"projection.afe")
        (root / "projection.afe").write_bytes(b"primary.afe")
    elif fault == "extra":
        (root / "unexpected").touch()
    pins = evidence.SnapshotPaths()
    pins.register(
        root.parent,
        dict(format="raft_rotation_capture", path=root.name, sha256=tree.hexdigest()),
        {},
    )
    args = ({root: "local"}, {"local"} if restored else set(), {})
    if fault:
        with pytest.raises(ValueError, match="mounted rotation capture"):
            evidence.verify_mounted_files(*args, inventory=pins)
    else:
        result = evidence.verify_mounted_files(*args, inventory=pins)
        assert result["verified_rotation_captures"] == 1


@pytest.mark.parametrize(
    "fmt",
    [
        "raft_managed_primary",
        "raft_cohort_snapshot",
        "raft_cohort_selection",
        "lake_cache_key",
    ],
)
def test_mounted_retained_file_digest(tmp_path, fmt):
    root = tmp_path.resolve()
    path = root / "retained"
    target = path
    if fmt == "lake_cache_key":
        target = path / "encrypted-v1/lake-range.key"
        target.parent.mkdir(parents=True)
    target.write_bytes(b"pinned")
    pins = evidence.SnapshotPaths()
    args = ({root: "restored"}, {"restored"}, {})
    if fmt == "lake_cache_key":
        with pytest.raises(ValueError, match="unlisted mounted lake cache key"):
            evidence.verify_mounted_files(*args, inventory=pins)
    pins.register(
        root,
        dict(format=fmt, path=path.name, sha256=hashlib.sha256(b"pinned").hexdigest()),
        {},
    )
    assert (
        evidence.verify_mounted_files(*args, inventory=pins)["verified_payloads"] == 1
    )
    target.write_bytes(b"edited")
    with pytest.raises(ValueError, match="mounted file differs"):
        evidence.verify_mounted_files(*args, inventory=pins)


@pytest.fixture
def standby_files(tmp_path):
    directory = tmp_path / "standbys"
    directory.mkdir()
    checkpoint = directory / "checkpoint"
    archive = directory / "roots.afver"
    inventory = directory / "inventory.json"
    checkpoint.write_bytes(b"metadata checkpoint")
    archive.write_bytes(b"independent verifier archive")
    copy = dict(
        ref="seed-a",
        checkpoint=checkpoint.name,
        archive=archive.name,
        checkpoint_sha256=hashlib.sha256(checkpoint.read_bytes()).hexdigest(),
        archive_sha256=hashlib.sha256(archive.read_bytes()).hexdigest(),
        enrollments=1,
        pq_verifiers=1,
    )
    document = dict(version=1, copies=[copy])

    def pin(binary):
        inventory.write_text(json.dumps(document))
        with binary.open("rb") as stream:
            digest = hashlib.file_digest(stream, "sha256").hexdigest()
        return dict(
            path=str(inventory.relative_to(tmp_path)),
            refs=["seed-a"],
            sha256=hashlib.sha256(inventory.read_bytes()).hexdigest(),
            antfly_sha256=digest,
        )

    return document, pin, checkpoint, archive


@pytest.fixture
def standby_plan(artifact_plan, standby_files):
    plan, _, publish, now = artifact_plan
    document, pin, checkpoint, archive = standby_files
    plan["version"] = 8

    def write(binary):
        plan["standby_recovery"] = pin(binary)
        return publish()

    return plan, document, write, now, checkpoint, archive


def _assert_standby_blocks_retirement(result):
    assert result["status"] == evidence.UNVERIFIED
    assert "dependency_manifest" not in result
    fleet = result["fleet"]
    assert fleet["standby_recovery"]["status"] == evidence.UNVERIFIED
    assert all(row["status"] == evidence.UNVERIFIED for row in fleet["keys"])
    previous = next(row for row in fleet["keys"] if row["key"] == "previous")
    assert any(dep["scope_id"] == "roots" for dep in previous["dependencies"])


@pytest.fixture
def standby_cli(standby_files, tmp_path, monkeypatch):
    import subprocess
    from pathlib import Path
    from recovery import native

    document, _, checkpoint, archive = standby_files
    binary = tmp_path / "antfly"
    binary.write_bytes(b"test verifier")
    binary.chmod(0o700)
    digest = document["copies"][0]["checkpoint_sha256"]
    report = dict(
        version=1,
        checkpoint_sha256=digest,
        output_sha256=digest,
        size_bytes=checkpoint.stat().st_size,
        enrollments=1,
        pq_verifiers=1,
        restored_rows=0,
    )

    def verify(args, **kwargs):
        assert Path(args[0]) == binary
        assert list(args[1:3]) == ["storage", "verify-checkpoint-verifiers"]
        assert Path(args[3]) == checkpoint and Path(args[4]) == archive
        assert 0 < kwargs["timeout"] <= 300
        assert args[5] == document["copies"][0]["checkpoint_sha256"]
        return subprocess.CompletedProcess(args, 0, json.dumps(report).encode())

    def bounded(args, **kwargs):
        assert kwargs["report_limit"] == 4096
        assert kwargs["stdout"] == subprocess.PIPE
        assert kwargs["stderr"] == subprocess.DEVNULL
        kwargs["read_check"]()
        return subprocess.run(args, **kwargs)

    monkeypatch.setattr(native, "_bounded_report", bounded)
    monkeypatch.setattr(subprocess, "run", verify)
    return binary, report


@pytest.mark.parametrize(("enrollments", "verifiers"), [(1, 0), (2, 1)])
def test_standby_retirement_requires_full_enrollment_even_when_cli_agrees(
    standby_plan, standby_cli, enrollments, verifiers
):
    _, document, write, now, _, _ = standby_plan
    binary, report = standby_cli
    for row in (document["copies"][0], report):
        row.update(enrollments=enrollments, pq_verifiers=verifiers)
    path = write(binary)
    _assert_standby_blocks_retirement(
        evidence.reconcile(path, lambda: now, antfly=binary, dependency_manifest=True)
    )


@pytest.mark.parametrize("version", [7, 8])
def test_standby_recovery_requires_pinned_evidence(standby_plan, standby_cli, version):
    plan, _, write, now, _, _ = standby_plan
    binary, _ = standby_cli
    plan["version"] = version
    path = write(binary)
    result = evidence.reconcile(
        path, lambda: now, antfly=binary, dependency_manifest=True
    )
    assert result["status"] == evidence.DEPENDENCY, result
    assert result["dependency_manifest"]["key_index"]
    assert result["fleet"]["standby_recovery"]["copy_count"] == 1
    (path.parent / plan["standby_recovery"]["path"]).write_text("{}")
    _assert_standby_blocks_retirement(
        evidence.reconcile(path, lambda: now, antfly=binary, dependency_manifest=True)
    )
    if version == 8:
        del plan["standby_recovery"]
        path.write_text(json.dumps(plan))
        with pytest.raises(ValueError):
            evidence.reconcile(path, lambda: now, antfly=binary)


@pytest.mark.parametrize(
    "change",
    [
        lambda rows: rows.clear(),
        lambda rows: rows.append(dict(rows[0])),
        lambda rows: rows[0].update(ref="seed-b"),
        lambda rows: rows[0].update(archive_sha256="ab" * 32),
        lambda rows: rows[0].update(checkpoint_sha256="ab" * 32),
        lambda rows: rows[0].update(enrollments=0),
        lambda rows: rows[0].update(enrollments=True),
        lambda rows: rows[0].update(pq_verifiers=0),
        lambda rows: rows[0].update(pq_verifiers=True),
    ],
)
def test_standby_inventory_gaps_block_all_keys(standby_plan, standby_cli, change):
    _, document, write, now, _, _ = standby_plan
    binary, _ = standby_cli
    change(document["copies"])
    result = evidence.reconcile(
        write(binary), lambda: now, antfly=binary, dependency_manifest=True
    )
    _assert_standby_blocks_retirement(result)


@pytest.mark.parametrize(
    "change",
    [
        dict(restored_rows=1),
        dict(restored_rows=False),
        dict(enrollments=True),
        dict(pq_verifiers=0),
        dict(size_bytes=1),
        dict(output_sha256="ab" * 32),
        dict(checkpoint_sha256="ab" * 32),
        dict(version=True),
    ],
)
def test_standby_verification_gaps_block_all_keys(standby_plan, standby_cli, change):
    _, _, write, now, _, _ = standby_plan
    binary, report = standby_cli
    report.update(change)
    result = evidence.reconcile(
        write(binary), lambda: now, antfly=binary, dependency_manifest=True
    )
    _assert_standby_blocks_retirement(result)


@pytest.mark.parametrize("target", ["checkpoint", "archive", "binary"])
def test_standby_inputs_are_pinned_before_first_scope(
    standby_plan, standby_cli, monkeypatch, target
):
    import subprocess

    _, _, write, now, checkpoint, archive = standby_plan
    binary, _ = standby_cli
    path = {"checkpoint": checkpoint, "archive": archive, "binary": binary}[target]
    read = evidence.EvidenceRoster.read
    replaced = False
    calls = []
    run = subprocess.run

    def dispatch(*args, **kwargs):
        calls.append(args)
        return run(*args, **kwargs)

    def read_scope(self, source, sources):
        nonlocal replaced
        raw = read(self, source, sources)
        if not replaced and source.parent != checkpoint.parent:
            replacement = path.with_suffix(".replacement")
            replacement.write_bytes(path.read_bytes())
            replacement.chmod(path.stat().st_mode)
            replacement.replace(path)
            replaced = True
        return raw

    monkeypatch.setattr(evidence.EvidenceRoster, "read", read_scope)
    monkeypatch.setattr(subprocess, "run", dispatch)
    result = evidence.reconcile(
        write(binary), lambda: now, antfly=binary, dependency_manifest=True
    )
    assert replaced
    _assert_standby_blocks_retirement(result)
    assert not calls


def test_standby_recovery_rejects_replaced_binary(standby_plan, standby_cli):
    _, _, write, now, _, _ = standby_plan
    binary, _ = standby_cli
    path = write(binary)
    binary.write_bytes(b"replacement")
    result = evidence.reconcile(
        path, lambda: now, antfly=binary, dependency_manifest=True
    )
    _assert_standby_blocks_retirement(result)


def _packaged_standby_pair(binary, document, checkpoint, archive, *, historical=False):
    import struct
    import subprocess

    public = hashlib.shake_256(b"test ML-DSA verifier").digest(2592)
    identity = dict(
        metadata_incarnation="0123456789abcdef0123456789abcdef",
        node_id=7,
        store_id=8,
        root_incarnation=100,
        public_key=list(
            bytes.fromhex(
                "d75a980182b10ab7d54bfed3c964073a0ee172f3daa62325af021a68f707511a"
            )
        ),
        pq_key_id=list(
            hashlib.sha256(b"antfly/root-key/v2/ml-dsa-87" + public).digest()
        ),
    )
    key = f"metadata:{21:016x}:store-root-enrollment:{8:016x}:{100:032x}".encode()
    if historical:
        del identity["pq_key_id"]
    rows = [(key, json.dumps(identity).encode())]
    if not historical:
        activation = dict(
            version=335,
            incarnation=identity["metadata_incarnation"],
            member_count=3,
            membership_fingerprint=[5] * 32,
        )
        rows.insert(
            0,
            (
                b"\0\0__metadata__:topology_activation_v1:21",
                json.dumps(activation).encode(),
            ),
        )
        rows.append((key + b":mldsa87", public))

    def checkpoint_bytes(entries):
        return b"AFMCHK01" + b"".join(
            struct.pack("<IQ", len(k), len(v)) + k + v for k, v in entries
        )

    checkpoint.write_bytes(checkpoint_bytes(rows))
    digest = hashlib.sha256(checkpoint.read_bytes()).hexdigest()
    archive.unlink()
    subprocess.check_output(
        [
            binary,
            "storage",
            "archive-checkpoint-verifiers",
            checkpoint,
            archive,
            digest,
        ],
        timeout=30,
    )
    copy = document["copies"][0]
    copy.update(
        pq_verifiers=0 if historical else 1,
        checkpoint_sha256=digest,
        archive_sha256=hashlib.sha256(archive.read_bytes()).hexdigest(),
    )
    # An incomplete seed must retain its private membership activation.
    return checkpoint_bytes([] if historical else rows[:1])


@pytest.mark.skipif(
    not os.environ.get("ANTFLY_BIN"), reason="requires the packaged CLI"
)
def test_historical_standby_remains_recoverable_without_retirement_clearance(
    standby_plan,
):
    import subprocess
    from pathlib import Path

    _, document, write, now, checkpoint, archive = standby_plan
    binary = Path(os.environ["ANTFLY_BIN"]).resolve()
    _packaged_standby_pair(binary, document, checkpoint, archive, historical=True)
    copy = document["copies"][0]
    incomplete = checkpoint.with_name("incomplete.checkpoint")
    incomplete.write_bytes(b"AFMCHK01")
    recovered = checkpoint.with_name("recovered.checkpoint")
    subprocess.check_output(
        [
            binary,
            "storage",
            "restore-checkpoint-verifiers",
            incomplete,
            archive,
            recovered,
            copy["checkpoint_sha256"],
        ],
        timeout=30,
    )
    assert recovered.read_bytes() == checkpoint.read_bytes()
    path = write(binary)
    _assert_standby_blocks_retirement(
        evidence.reconcile(path, lambda: now, antfly=binary, dependency_manifest=True)
    )


@pytest.mark.skipif(
    not os.environ.get("ANTFLY_BIN"), reason="requires the packaged CLI"
)
def test_standby_recovery_checks_hybrid_archive_before_clearance(
    standby_plan, artifact_plan
):
    from pathlib import Path

    _, document, write, now, checkpoint, archive = standby_plan
    _, report, _, _ = artifact_plan
    binary = Path(os.environ["ANTFLY_BIN"]).resolve()
    incomplete = _packaged_standby_pair(binary, document, checkpoint, archive)

    # Eliminate the independent artifact blocker to isolate the seed decision.
    for row in report["copies"]:
        row["verification"]["wrapping_key_id"] = "current"
    path = write(binary)
    audit = path.parent / "roots.json"
    rows = json.loads(audit.read_bytes())
    for row in rows["copies"]:
        row["wrapping_key_id"] = "current"
    audit.write_text(json.dumps(rows))

    def reconcile():
        return evidence.reconcile(
            path, lambda: now, antfly=binary, dependency_manifest=True
        )

    result = reconcile()
    assert result["status"] == evidence.CLEAR, result
    assert result["dependency_manifest"]["key_index"]
    recovery = result["fleet"]["standby_recovery"]
    assert recovery["status"] == "verified"
    assert recovery["copies"][0]["pq_verifiers"] == 1

    # A restorable seed still needs repair before it can authorize retirement.
    checkpoint.write_bytes(incomplete)
    blocked = reconcile()
    assert blocked["status"] == evidence.UNVERIFIED
    assert "dependency_manifest" not in blocked
    assert all(k["status"] == evidence.UNVERIFIED for k in blocked["fleet"]["keys"])


@pytest.fixture
def mounted_standby(mounted_plan, compute_plan, standby_files, tmp_path):
    if not os.environ.get("ANTFLY_BIN"):
        pytest.skip("requires the packaged CLI")
    from pathlib import Path

    plan, _ = mounted_plan
    binary = Path(os.environ["ANTFLY_BIN"]).resolve()
    document, pin, checkpoint, archive = standby_files
    _packaged_standby_pair(binary, document, checkpoint, archive)
    pair = {"checkpoint": "restored-compute-4", "archive": "restored-ebs"}
    for role, path in (("checkpoint", checkpoint), ("archive", archive)):
        target = path.rename(tmp_path / pair[role] / path.name)
        document["copies"][0][role] = str(target)
    plan["standby_recovery"] = dict(pin(binary), snapshot_scopes={"seed-a": pair})
    compute_plan[4]()

    return binary, pair


def test_standby_snapshot_key_retirement(mounted_standby, snapshot_plan):
    binary, pair = mounted_standby
    _, reports, _, publish, now = snapshot_plan

    def verify(manifest=True):
        return evidence.reconcile(
            publish(), lambda: now, antfly=binary, dependency_manifest=manifest
        )

    result = verify()
    assert result["status"] == evidence.CLEAR, result
    copies = result["dependency_manifest"]["standby_copies"]
    assert copies == result["fleet"]["standby_recovery"]["copies"]
    for role, scope in pair.items():
        source = copies[0]["restored_from"][role]
        assert source == {
            "local_scope_id": scope,
            **manifest_scopes(result)[scope]["restored_from"],
        }

    # The live stores are clear. A single retained envelope still prevents retirement.
    audit = reports[pair["checkpoint"]]
    audit["copies"][0].update(wrapping_key_id="old", status="requires_key")
    audit["status"] = evidence.DEPENDENCY
    assert verify(False)["status"] == evidence.DEPENDENCY
    result = verify()
    assert result["status"] == evidence.DEPENDENCY
    row = next(row for row in result["fleet"]["keys"] if row["key"] == "old")
    assert [d["scope_id"] for d in row["dependencies"]] == [pair["checkpoint"]]
    for scope in ("local", "missing", "restored-compute-3"):
        pair["checkpoint"] = scope
        for manifest in (False, True):
            rejected = verify(manifest)
            assert rejected["status"] == evidence.UNVERIFIED
            assert (
                rejected["fleet"]["standby_recovery"]["status"] == evidence.UNVERIFIED
            )
            assert "dependency_manifest" not in rejected

    pair["checkpoint"] = pair["archive"]
    with pytest.raises(ValueError, match="duplicate"):
        verify()


def test_standby_rejects_same_ebs_snapshot_in_two_services(tmp_path):
    from types import SimpleNamespace
    from recovery.standby import _snapshot_sources

    scope = {"scope": {"directory_envelope_roots": [str(tmp_path)]}}
    pair = {"checkpoint": "first", "archive": "second"}
    paths = {role: tmp_path / role for role in pair}
    mounts = SimpleNamespace(
        observed={p: (1, i) for i, p in enumerate([tmp_path, *paths.values()])}
    )
    ebs = {"scope_id": "ebs", "resource": {"snapshot_id": "snap-123"}}
    vault = {
        "scope_id": "vault",
        "resource": {
            "vault_arn": "arn:aws:backup:us-west-2:111111111111:backup-vault:owner",
            "recovery_point_arn": "arn:aws:ec2:us-west-2::snapshot/snap-123",
        },
    }
    reports = {
        "first": (scope, None, SimpleNamespace(restored_from=ebs)),
        "second": (scope, None, SimpleNamespace(restored_from=vault)),
        "ebs": (
            None,
            dict(audit=evidence.EBS, region="us-west-2", account_id="111111111111"),
            None,
        ),
        "vault": (None, dict(audit=evidence.VAULTS, account_id="111111111111"), None),
    }
    with pytest.raises(ValueError, match="shares its checkpoint snapshot"):
        _snapshot_sources(pair, paths, reports, mounts)


def test_standby_provider_key_blocks_retirement(
    mounted_standby, snapshot_plan, compute_plan
):
    binary, pair = mounted_standby
    _, reports, drill, publish, now = snapshot_plan
    target = reports["gcs"]["retiring_keys"][0]
    checkpoint = reports["compute"]["copies"][-1]
    checkpoint["kms_key_name"] = target + "/cryptoKeyVersions/1"
    row = next(r for r in drill["copies"] if r["local_scope_id"] == pair["checkpoint"])
    row["kms_key_name"] = checkpoint["kms_key_name"]
    compute_plan[4]()
    result = evidence.reconcile(
        publish(), lambda: now, antfly=binary, dependency_manifest=True
    )
    assert result["status"] == evidence.DEPENDENCY, result
    (copy,) = result["dependency_manifest"]["standby_copies"]
    source = copy["restored_from"]["checkpoint"]
    key = next(k for k in result["fleet"]["keys"] if k["key"] == target)
    assert key["dependencies"] == [
        {"scope_id": source["scope_id"], **source["resource"]}
    ]


@pytest.mark.parametrize("role", ["checkpoint", "archive"])
def test_standby_rotation_resume_rechecks_recovery_pair(
    mounted_standby,
    snapshot_plan,
    backup_plan,
    voter_plan,
    standby_files,
    tmp_path,
    role,
):
    from pathlib import Path

    binary, pair = mounted_standby
    plan, reports, _, publish, _ = snapshot_plan
    plan["scopes"] = [s for s in plan["scopes"] if s["id"] not in {"s3", "gcs"}]
    local_rolling_summary(backup_plan[3], 2)
    audit = reports[pair[role]]
    audit["copies"][0].update(wrapping_key_id="old", status="requires_key")
    audit["status"] = evidence.DEPENDENCY
    publish()
    _, _, document, reconcile = make_rolling_plan(voter_plan)
    voters = document["voters"]
    document["voters"] = voters[:1]
    final, document["final"] = document["final"], {}
    first = reconcile(antfly=binary, rotation_progress=True)
    assert first["status"] == evidence.PROGRESS, first
    assert first["retained_dependency"] is True
    (dependency,) = first["retirement_blockers"]["keys"]["old"]
    assert dependency["scope_id"] == pair[role]
    previous = tmp_path / "rotation.json"
    previous.write_text(json.dumps(first))
    document["voters"] = voters[:2]
    options = dict(antfly=binary, rotation_progress=True, resume_from=previous)
    resumed = reconcile(**options)
    assert resumed["clusters"]["cluster-1"]["voter"] == "3"

    # A matching resume checkpoint does not vouch for today's mounted files.
    target = Path(standby_files[0]["copies"][0][role])
    original = target.read_bytes()
    target.write_bytes(bytes(len(original)))
    rejected = reconcile(**options)
    assert rejected["status"] == evidence.UNVERIFIED, rejected
    assert "clusters" not in rejected
    assert [failure["check"] for failure in rejected["failures"]] == [
        "standby_recovery"
    ]

    # After recovery the rollout can finish, but its completed checkpoint
    # must still report the retained dependency at the final decision.
    target.write_bytes(original)
    previous.write_text(json.dumps(resumed))
    document.update(voters=voters, final=final)
    complete = reconcile(**options)
    assert complete["clusters"]["cluster-1"]["next_check"] == "verify_retirement"
    previous.write_text(json.dumps(complete))
    result = reconcile(antfly=binary, resume_from=previous, dependency_manifest=True)
    assert result["status"] == evidence.DEPENDENCY
    (copy,) = result["dependency_manifest"]["standby_copies"]
    assert copy["restored_from"][role]["local_scope_id"] == pair[role]


@pytest.fixture
def mounted_artifact_standby(
    mounted_standby, artifact_plan, snapshot_plan, packaged_artifact, tmp_path
):
    binary, _ = mounted_standby
    plan, drill, _, _ = artifact_plan
    _, reports, _, _, _ = snapshot_plan
    _, _, item, proof, target = packaged_artifact
    plan["version"] = 9
    scope = next(s for s in plan["scopes"] if s["id"] == "roots")
    scope["retained_roots"] = {
        str(tmp_path / item["path"]): {"kind": item["format"], "refs": [item["ref"]]}
    }
    local = next(s for s in plan["scopes"] if s["id"] == "local")
    local["retained_roots"] = _fixture_roots(tmp_path, daily="afe", offline="afe")
    # These mounted images have only the live directory envelope. The
    # checkpoint and archive are pinned through standby_recovery separately.
    for entry in plan["scopes"]:
        if entry["id"] in {
            "restored-compute-3",
            "restored-compute-4",
            "restored-ebs",
            "restored-vaults",
        }:
            entry["retained_roots"] = {}
    inventory = tmp_path / scope["inventory"]
    inventory.write_text(json.dumps({"version": 1, "copies": [item]}))
    audit = reports["roots"]
    digest = hashlib.sha256(inventory.read_bytes()).hexdigest()
    scope["inventory_sha256"] = audit["inventory_sha256"] = digest
    fields = {k: proof[k] for k in evidence.ROOT_EVIDENCE} | evidence.descriptor_fields(
        proof
    )
    audit["copies"] = [
        dict(
            ref=item["ref"],
            format=item["format"],
            expected_sha256=item["sha256"],
            status="verified_other_key",
            **fields,
        )
    ]
    drill["copies"] = [
        dict(
            scope_id="roots",
            ref=item["ref"],
            inventory_sha256=digest,
            recovered_at=audit["completed_at"],
            verification=dict(format=item["format"], sha256=item["sha256"], **fields),
        )
    ]
    return binary, target


def test_standby_version_nine_reconciles_encrypted_artifacts(
    mounted_artifact_standby, artifact_plan
):
    binary, target = mounted_artifact_standby
    _, _, publish, now = artifact_plan
    path = publish()
    result = evidence.reconcile(
        path, lambda: now, antfly=binary, dependency_manifest=True
    )
    assert result["status"] == evidence.CLEAR, result
    assert result["dependency_manifest"]["standby_copies"][0]["ref"] == "seed-a"
    target.write_bytes(bytes(target.stat().st_size))
    rejected = evidence.reconcile(
        path, lambda: now, antfly=binary, dependency_manifest=True
    )
    assert rejected["status"] == evidence.UNVERIFIED
    assert "dependency_manifest" not in rejected


def _handoff_directory(item, row):
    from test_key_dependency import envelope

    row.update(
        envelope_cipher="aes256-gcm",
        required_wal_cipher="aes256-gcm",
        index_format="graph" if item["ref"] == "frozen" else "primary",
        key_dependency=envelope(
            member=item["owner"],
            key_reference=row["wrapping_key_id"],
            role="directory",
            scope="antfly/directory-primary-key/v1",
            recovery="cold_reopen_and_read",
        ),
    )


def _handoff_wal_controls(tmp_path, item, row, inventory, local):
    import struct
    from pathlib import Path
    from recovery.envelope_rotation import control_inventory

    root = Path(item["path"]).parent
    controls = {}
    identity = bytes.fromhex(row["object_id"])
    index = struct.pack("<16sQQ36x", identity, 1, 0)
    for kind, path, data in (
        ("wal_current", root / "wal/index", index),
        ("wal_protection", root / "wal.protection", identity + bytes(48)),
    ):
        (tmp_path / path).parent.mkdir(parents=True, exist_ok=True)
        (tmp_path / path).write_bytes(data)
        controls[kind] = path, hashlib.sha256(data).hexdigest()
    for control in control_inventory(item, controls):
        inventory["copies"].append(control)
        receipt = dict(
            ref=control["ref"],
            format=control["format"],
            kind=control["kind"],
            manifest_id=0,
            sequence=0,
            envelope_sha256=item["sha256"],
            expected_sha256=control["sha256"],
            object_id=row["object_id"],
            wrapping_key_id=row["wrapping_key_id"],
            status="verified_other_key",
            manifest_cipher_counts={"aes256-gcm": 0},
            envelope_cipher="aes256-gcm",
            key_dependency=deepcopy(row["key_dependency"]),
        )
        if control["kind"] == "wal_current":
            receipt["wal_control_hex"] = index.hex()
        local["copies"].append(receipt)


def _handoff_ebs_volume(tmp_path, plan, reports, snapshots):
    entry = next(scope for scope in plan["scopes"] if scope["id"] == "ebs")
    report = reports["ebs"]
    path = tmp_path / entry["inventory"]
    inventory = json.loads(path.read_bytes())
    volume = dict(
        volume_id="vol-1234abcd",
        kms_key_arn="arn:aws:kms:us-west-2:111111111111:key/volume",
    )
    inventory["volumes"].append(volume)
    report["volumes"].append(
        dict(volume, associated_kms_key_arns=[], required_retiring_keys=[])
    )
    path.write_text(json.dumps(inventory))
    digest = hashlib.sha256(path.read_bytes()).hexdigest()
    entry["inventory_sha256"] = report["inventory_sha256"] = digest
    for row in snapshots["copies"]:
        if row["scope_id"] == "ebs":
            row["inventory_sha256"] = digest


def _check_handoff_dependencies(scopes, reports):
    from operator import itemgetter

    for name, scope in scopes.items():
        if scope["audit"] != evidence.LOCAL:
            continue
        audited = {row["ref"]: row for row in reports[name]["copies"]}
        for resource in scope["resources"]:
            source = audited.pop(resource["resource"]["ref"])
            transfer = source.get("quepaxa_transfer", source)
            expected = [
                source["key_dependency"],
                *transfer.get("transfer_dependencies", {}).values(),
            ]
            observed = [
                component["envelope"]
                for component in resource["components"]
                if component["envelope"] is not None
            ]
            assert sorted(observed, key=itemgetter("role")) == sorted(
                expected, key=itemgetter("role")
            )
        assert not audited

    # The final index must distinguish a live disk from a snapshot and
    # preserve each observed Cloud KMS version, even when the key is shared.
    disks = []
    for row in scopes["compute"]["resources"]:
        resource = row["resource"]
        (component,) = row["components"]
        key = (
            component["key_reference"]
            + "/cryptoKeyVersions/"
            + component["key_version"]
        )
        disks.append((resource["resource"], resource["id"], key))
    assert sorted(disks) == sorted(
        (row["resource"], row["id"], row["kms_key_name"])
        for row in reports["compute"]["copies"]
    )
    ebs = reports["ebs"]
    expected = {("default", "ebs"): ebs["ebs_default_kms_key_arn"]}
    for group, field in (("volumes", "volume_id"), ("snapshots", "snapshot_id")):
        for row in ebs[group]:
            expected[field, row[field]] = row["kms_key_arn"]
    for row in scopes["ebs"]["resources"]:
        (identity,) = row["resource"].items()
        (component,) = row["components"]
        assert component["key_reference"] == expected.pop(identity)
    assert not expected


def _check_handoff_audit_omissions(plan, reports, blocked):
    """An independently pinned incomplete audit must not authorize a restart."""
    assert plan["version"] == 9 and plan["require_audit_pins"]
    for entry in plan["scopes"]:
        scope = entry["id"]
        report = reports[scope]
        if entry["audit"] == evidence.EBS:
            groups = [report["volumes"], report["snapshots"]]
        elif entry["audit"] == evidence.VAULTS:
            groups = [vault["recovery_points"] for vault in report["vaults"]]
        else:
            groups = [report["copies"]]
        original = entry["report_sha256"]
        for rows in groups:
            for index in range(len(rows)):
                withheld = rows.pop(index)
                try:
                    # Re-pin just the shortened audit. Its digest is valid and the
                    # original inventory, files and recovery receipts are intact.
                    entry["report_sha256"] = hashlib.sha256(
                        json.dumps(report).encode()
                    ).hexdigest()
                    failures = blocked()
                    assert scope in failures, (scope, index)
                    assert failures[scope] != "audit digest differs from plan"
                finally:
                    rows.insert(index, withheld)
                    entry["report_sha256"] = original


@pytest.mark.parametrize("voter_plan", [4], indirect=True)
@pytest.mark.parametrize("backend", ["raft", "quepaxa"])
def test_retirement_across_mounted_handoff(
    backend,
    monkeypatch,
    mounted_artifact_standby,
    artifact_plan,
    snapshot_plan,
    backup_plan,
    voter_plan,
    standby_files,
    tmp_path,
):
    from pathlib import Path
    from recovery.evidence import table_owners
    from recovery.restart_files import RestartFiles
    from recovery.key_dependency import snapshot_identity
    from test_key_dependency import envelope
    from test_verify_retained_backup_keys import history_transfer

    binary, target = mounted_artifact_standby
    plan, _, publish, _ = artifact_plan
    plan["scopes"] = [s for s in plan["scopes"] if s["id"] not in {"s3", "gcs"}]
    local_rolling_summary(backup_plan[3], 2)
    rolling = make_rolling_plan(voter_plan)
    _, reports, document, reconcile = rolling
    pin, first = _configure_handoff(voter_plan, rolling, backend, True, False)
    scope = next(s for s in plan["scopes"] if s["id"] == "local")
    inventory = tmp_path / scope["inventory"]
    items = json.loads(inventory.read_bytes())
    # The last voter carries a snapshot with separately wrapped transfer layers.
    node = "replica/4/group-17/node-4"
    wal = next(item for item in items["copies"] if item["ref"] == "live-4")
    old = tmp_path / wal["path"]
    if backend == "raft":
        wal["path"] = f"{node}/raft-log/state-wal/directory.key"
        destination = tmp_path / wal["path"]
        destination.parent.mkdir(parents=True)
        old.rename(destination)
        snapshot = tmp_path / node / "snapshots/state-27-2.snap"
        snapshot.parent.mkdir()
        snapshot.write_bytes(b"x" * 777)
        transfer = _add_transfer(
            items,
            reports["local"],
            node,
            snapshot.name,
            wal["owner"],
            hashlib.sha256(snapshot.read_bytes()).hexdigest(),
        )
        cut = reports["local"]["copies"][-1]
        domain, member = snapshot_identity(cut)
        cut.update(
            envelope_cipher="aes256-gcm",
            key_dependency=envelope(
                scope=domain,
                member=member,
                role="raft_snapshot",
                key_reference=cut["wrapping_key_id"],
                recovery="cold_reopen_and_read",
            ),
            **history_transfer(
                group=17,
                backend=backend,
                index=cut["index"],
                scope=cut["transfer_scope"],
                native="native",
            ),
        )
        scope["raft_snapshot_transfer_scopes"] = [transfer["transfer_scope"]]
        keys = ["new", "snapshot", "payload", "native", "witness", "historical"]
        native = "native"
        sidecars = [snapshot]
    else:
        from test_compacted_dependencies import write_selected_generation

        destination, selector, snapshot, generation = write_selected_generation(
            tmp_path / node, 17
        )
        # All outage samples postdate the selected compaction cut.
        _add_placement_reports(pin, document, base_index=generation["cut_index"])
        old.rename(destination)
        selected = dict(
            quepaxa_generation=generation,
            quepaxa_package_sha256=hashlib.sha256(snapshot.read_bytes()).hexdigest(),
        )
        wal.update(path=str(destination.relative_to(tmp_path)), **selected)
        audit = next(r for r in reports["local"]["copies"] if r["ref"] == wal["ref"])
        audit.update(**deepcopy(selected), quepaxa_transfer=history_transfer(group=17))
        keys = ["new", "primary", "frozen", "payload", "witness", "historical"]
        native = "primary"
        sidecars = [selector, snapshot]
        cursors = {"4": snapshot.parent / "quepaxa-applied.v1"}
        for voter in ("1", "2", "3"):
            peer = next(c for c in items["copies"] if c["ref"] == "live-" + voter)
            root = tmp_path / f"replica/{voter}/group-17/node-{voter}"
            key = root / "wal/directory.key"
            key.parent.mkdir(parents=True)
            (tmp_path / peer["path"]).rename(key)
            peer["path"] = str(key.relative_to(tmp_path))
            cursors[voter] = root / "quepaxa-applied.v1"
        # Only the first three voters are serving before the joint handoff.
        for voter in ("1", "2", "3"):
            cursors[voter].write_bytes(bytes.fromhex(_checkpoint(40)))
    # An older frozen table image remains on the same disk after WAL rotation.
    frozen = (
        tmp_path
        / "replica/4/group-17/table-db"
        / ("frozen-archive-" + "ab" * 32)
        / "directory.key"
    )
    frozen.parent.mkdir(parents=True)
    frozen.write_bytes(b"retained-frozen")
    frozen.with_name("manifest.bin").write_bytes(b"sealed")
    digest = hashlib.sha256(frozen.read_bytes()).hexdigest()
    root = f"{4:032x}"
    recovery = plan["voter_recovery"]
    recovery["verify_restart_files"] = True
    recovery["roster"][-1]["data_root_id"] = root
    recovery["retained_directories"]["local"].append("frozen")
    items["copies"].append(
        dict(
            ref="frozen",
            format="directory_key",
            path=str(frozen.relative_to(tmp_path)),
            owner=table_owners(backend, root, 17, frozen=True)[0],
            sha256=digest,
        )
    )
    local = reports["local"]
    local["copies"].append(
        dict(
            ref="frozen",
            format="directory_key",
            expected_sha256=digest,
            object_id="ef" * 16,
            wrapping_key_id="historical",
            status="verified_other_key",
        )
    )
    for entry in plan["scopes"]:
        if entry["audit"] != evidence.LOCAL:
            continue
        entry["key_dependency_version"] = 1
        if entry["id"].startswith("restored-"):
            (item,) = json.loads((tmp_path / entry["inventory"]).read_bytes())["copies"]
            (row,) = reports[entry["id"]]["copies"]
            _handoff_directory(item, row)
    audits = {row["ref"]: row for row in local["copies"]}
    for item in list(items["copies"]):
        row = audits[item["ref"]]
        if row["format"] == "directory_key":
            _handoff_directory(item, row)
            if row["ref"].startswith("live-"):
                _handoff_wal_controls(tmp_path, item, row, items, local)
    coverage = local["directory_envelope_coverage"][0]
    coverage["replica_wal_refs"] = sorted(
        row["ref"]
        for row in local["copies"]
        if row["format"] == "directory_manifest_artifact"
    )
    coverage["envelope_count"] += 1
    coverage["secondary_index_sha256"] = evidence.secondary_commitment(
        tmp_path / "replica",
        tmp_path,
        items["copies"],
        {r["ref"]: r for r in local["copies"]},
    )
    inventory.write_text(json.dumps(items))
    _bind_live_owners(voter_plan, {})
    for row in backup_plan[3]["copies"]:
        row["inventory_sha256"] = scope["inventory_sha256"]
        _describe_retained_lite(audits[row["source"]["ref"]], row["lite_scan"])
    _handoff_ebs_volume(tmp_path, plan, reports, snapshot_plan[2])
    plan["voter_recovery"]["volume_uses"].append(
        dict(
            scope_id="ebs",
            source={"volume_id": reports["ebs"]["volumes"][0]["volume_id"]},
            use="live",
            local_scope_id="local",
            stores=["live-3"],
        )
    )
    publish()
    plan["require_audit_pins"] = True
    for entry in plan["scopes"]:
        entry["report_sha256"] = hashlib.sha256(
            (tmp_path / entry["report"]).read_bytes()
        ).hexdigest()
    voters, final = document["voters"], document["final"]
    document.update(voters=[], final={})
    options = dict(antfly=binary, rotation_progress=True)
    pin["keyrings"]["4"] = keys
    voters[-1]["restart"]["available_keys"] = keys
    for proof in [first, voters[2]["restart"]["transition"], final["cluster-1"]]:
        proof["live_inputs"]["4"]["available_keys"] = keys

    def blocked():
        unpublished = tmp_path / "unverified-progress.json"
        rejected = reconcile(
            **options,
            checkpoint_out=unpublished if options["rotation_progress"] else None,
        )
        assert not unpublished.exists()
        assert rejected["status"] == evidence.UNVERIFIED, rejected
        assert {"clusters", "dependency_manifest", "voter_key_index"}.isdisjoint(
            rejected
        )
        return {row["check"]: row["reason"] for row in rejected["failures"]}

    def check_live_pins(observation):
        # The departing voter still holds audited bytes. The incoming voter
        # must have the transfer keys even before its own restart.
        live = observation["live_inputs"]
        for row, field, changed in (
            (live["1"]["stores"]["live-1"], "envelope_sha256", digest),
            (live["4"], "available_keys", [k for k in keys if k != native]),
        ):
            with monkeypatch.context() as patch:
                patch.setitem(row, field, changed)
                assert (
                    blocked()["voter_recovery"]
                    == "live voter stores or keyring changed"
                )

    # The key selected by a vault operator can still be in use by a live
    # EBS volume, even if both independently scoped audits are clear.
    with monkeypatch.context() as patch:
        vaults = next(s for s in plan["scopes"] if s["id"] == "vaults")
        (volume,) = reports["ebs"]["volumes"]
        target_key = volume["kms_key_arn"]
        for record in (vaults, reports["vaults"]):
            patch.setitem(
                record, "retiring_keys", [*record["retiring_keys"], target_key]
            )
        patch.setitem(
            plan, "fleet_retiring_keys", [*plan["fleet_retiring_keys"], target_key]
        )
        patch.setitem(
            vaults,
            "report_sha256",
            hashlib.sha256(json.dumps(reports["vaults"]).encode()).hexdigest(),
        )
        retained = reconcile(**options)
        assert retained["status"] == evidence.PROGRESS, retained.get("failures")
        assert retained["retained_dependency"] is True
        assert retained["retirement_blockers"]["keys"][target_key] == [
            dict(scope_id="ebs", volume_id=volume["volume_id"])
        ]

    for missing in keys[1:]:
        pin["keyrings"]["4"] = [k for k in keys if k != missing]
        assert "voter_recovery" in blocked()
    pin["keyrings"]["4"] = keys
    if backend == "raft":
        scope["raft_snapshot_transfer_scopes"] = ["cd" * 16]
        assert "local" in blocked()
        scope["raft_snapshot_transfer_scopes"] = [transfer["transfer_scope"]]
    else:
        from blake3 import blake3

        # A valid selector for a different cut cannot replace the audited one,
        # even if the WAL generation and selected snapshot are unchanged.
        original = selector.read_bytes()
        body = original[:-32].replace(bytes.fromhex(generation["cut_hash"]), b"4" * 32)
        selector.write_bytes(body + blake3(body).digest())
        assert blocked()
        selector.write_bytes(original)
        # The mounted verifier checks the actual application cut, including
        # an unselected peer that has no selector or transfer dependencies.
        peer_cursor = cursors["2"]
        original_cursor = peer_cursor.read_bytes()
        for invalid in (
            _checkpoint(32),
            _checkpoint(33, prefix=b"x"),
            _checkpoint(40, prefix=b"x"),
        ):
            peer_cursor.write_bytes(bytes.fromhex(invalid))
            assert "voter_recovery" in blocked()
        peer_cursor.write_bytes(original_cursor)
    checkpoint = tmp_path / "progress-0.json"
    _check_handoff_audit_omissions(plan, reports, blocked)
    if backend == "quepaxa":
        publish_checkpoint = evidence.publish_checkpoint

        def advance_peer(*args, **kwargs):
            peer_cursor.write_bytes(bytes.fromhex(_checkpoint(75)))
            return publish_checkpoint(*args, **kwargs)

        with monkeypatch.context() as patch:
            patch.setattr(evidence, "publish_checkpoint", advance_peer)
            with pytest.raises(
                ValueError, match="mounted snapshot changed during verification"
            ):
                reconcile(**options, checkpoint_out=checkpoint)
        assert not checkpoint.exists()
        peer_cursor.write_bytes(original_cursor)
    initial = reconcile(**options, checkpoint_out=checkpoint)
    assert initial["status"] == evidence.PROGRESS, initial
    assert initial["clusters"]["cluster-1"]["voter"] == "1"
    original_checkpoint = checkpoint
    original_bytes = checkpoint.read_bytes()
    index = json.loads(original_bytes)["voter_key_index"]
    assert index == initial["voter_key_index"]
    if backend == "raft":
        assert {row["transfer_role"] for row in index["native"]} == {
            "primary",
            "frozen",
        }
    else:
        for role in ("primary", "frozen", "payload", "witness"):
            (use,) = index[role]
            assert use["backend"] == backend and use["voter"] == "4"
            assert use["transfer_role"] == role
            assert use["selector_sha256"] == generation["selector_sha256"]
            assert use["package_sha256"] == selected["quepaxa_package_sha256"]
    (retained,) = initial["voter_key_index"]["historical"]
    assert retained["retained"] and retained["voter"] == "4"
    # The handoff has not started. A peer can change after verification
    # but before the controller acts on the published restart decision.
    files = RestartFiles(tmp_path, plan["scopes"])
    files.check("cluster-1", pin["order"], index)
    if backend == "raft":
        extra = snapshot.with_name("state-28-2.snap")
        extra.write_bytes(snapshot.read_bytes())
        with pytest.raises(ValueError, match="unlisted Raft restart snapshot"):
            files.check("cluster-1", pin["order"], index)
        extra.unlink()
    else:
        for extra in (
            snapshot.with_suffix(".v1.partial"),
            selector.with_suffix(".v1.partial"),
        ):
            extra.write_bytes(b"incomplete")
            with pytest.raises(
                ValueError, match="unexpected restart selector or snapshot"
            ):
                files.check("cluster-1", pin["order"], index)
            extra.unlink()
    for member in (destination, frozen, *sidecars):
        original = member.read_bytes()
        member.write_bytes(bytes([original[0] ^ 1]) + original[1:])
        with pytest.raises(ValueError, match="restart file differs"):
            files.check("cluster-1", pin["order"], index)
        member.write_bytes(original)
    files.check("cluster-1", pin["order"], index)
    options["resume_from"] = checkpoint
    if backend == "quepaxa":
        mounted = initial["clusters"]["cluster-1"]["mounted_data_checkpoints"]
        assert mounted == {v: {"17": _checkpoint(40)} for v in ("1", "2", "3")}
        # Both cuts are above the audited WAL floor. Neither may displace the
        # stronger observation the operator saved with the prior decision.
        for bad in (_checkpoint(39), _checkpoint(40, prefix=b"x")):
            peer_cursor.write_bytes(bytes.fromhex(bad))
            assert "voter_recovery" in blocked()
        peer_cursor.write_bytes(bytes.fromhex(_checkpoint(41)))
        checkpoint = tmp_path / "progress-advanced.json"
        advanced = reconcile(**options, checkpoint_out=checkpoint)
        assert advanced["clusters"]["cluster-1"]["mounted_data_checkpoints"]["2"][
            "17"
        ] == _checkpoint(41)
        options["resume_from"] = checkpoint
        # No voter is at 41 any more. A lagging peer must still agree with
        # the prefix recorded there two verification passes ago.
        peer_cursor.write_bytes(bytes.fromhex(_checkpoint(42)))
        checkpoint = tmp_path / "progress-lag.json"
        lag = reconcile(**options, checkpoint_out=checkpoint)
        assert lag["clusters"]["cluster-1"]["mounted_data_prefixes"] == {
            "17": [[41, (b"h" * 32).hex()]]
        }
        options["resume_from"] = checkpoint
        cursors["3"].write_bytes(bytes.fromhex(_checkpoint(41, prefix=b"x")))
        assert "voter_recovery" in blocked()
        cursors["3"].write_bytes(bytes.fromhex(_checkpoint(41)))
        checkpoint = tmp_path / "progress-caught-up.json"
        caught = reconcile(**options, checkpoint_out=checkpoint)
        assert caught["clusters"]["cluster-1"]["mounted_data_prefixes"] == {}
        options["resume_from"] = checkpoint
        # A subsequent receipt cannot report a lower pre-stop cursor even
        # when the disk has caught up by the time the verifier runs.
        before = voters[0]["restart"]["data_checkpoints"]["before"]["2"]
        document["voters"] = voters[:1]
        original_before = before["17"]
        before["17"] = _checkpoint(40)
        for v in ("1", "2", "3"):
            cursors[v].write_bytes(bytes.fromhex(_checkpoint(44)))
        assert "voter_recovery" in blocked()
        before["17"] = original_before
        document["voters"] = []
    # Each boundary must be published before the following voter goes offline.
    for count, voter in enumerate(voters, 1):
        if "transition" in voter["restart"]:
            document["pending_transitions"] = {
                "cluster-1": voter["restart"]["transition"]
            }
            approved = tmp_path / f"handoff-{count}.json"
            if backend == "quepaxa" and count == 2:
                # The incoming voter now needs the prior committed prefix.
                assert "voter_recovery" in blocked()
                cursors["4"].write_bytes(bytes.fromhex(_checkpoint(34)))
                assert "voter_recovery" in blocked()
                cursors["4"].write_bytes(bytes.fromhex(_checkpoint(44)))
            if backend == "quepaxa" and count == 3:
                # The departing voter's envelope stays pinned, but the old
                # replica no longer needs to advance its application cursor.
                cursors["1"].unlink()
            check_live_pins(voter["restart"]["transition"])
            step = reconcile(**options, checkpoint_out=approved)
            assert step["status"] == evidence.PROGRESS, step
            assert step["clusters"]["cluster-1"]["voter"] == voter["voter"]
            options["resume_from"] = approved
            del document["pending_transitions"]
        if backend == "quepaxa":
            for v, cuts in voter["restart"]["data_checkpoints"]["after"].items():
                cursors[v].write_bytes(bytes.fromhex(cuts["17"]))
            if count == len(voters):
                # A final observation can be newer than the operator report.
                cursors["4"].write_bytes(bytes.fromhex(_checkpoint(75)))
        document["voters"] = voters[:count]
        if count == len(voters):
            document["final"] = final
        checkpoint = tmp_path / f"progress-{count}.json"
        progress = reconcile(**options, checkpoint_out=checkpoint)
        assert progress["status"] == evidence.PROGRESS, progress
        assert progress["voter_key_index"] == index
        options["resume_from"] = checkpoint
    assert progress["clusters"]["cluster-1"]["next_check"] == "verify_retirement"
    options.update(rotation_progress=False, dependency_manifest=True)
    check_live_pins(final["cluster-1"])
    # Re-pin each changed drill, leaving the provider audits, mounted bytes
    # and completed rolling checkpoint intact. Each half of the standby
    # pair must still join to its own exact provider snapshot.
    snapshot_sources = {
        row["local_scope_id"]: row["source"] for row in snapshot_plan[2]["copies"]
    }
    pair_scopes = plan["standby_recovery"]["snapshot_scopes"]["seed-a"]
    original_pin = plan["snapshot_recovery"]["sha256"]
    for role, field, changed in (
        ("checkpoint", "id", "42"),
        ("archive", "snapshot_id", "snap-abcd4321"),
    ):
        with monkeypatch.context() as patch:
            patch.setitem(snapshot_sources[pair_scopes[role]], field, changed)
            publish()
            assert plan["snapshot_recovery"]["sha256"] != original_pin
            assert (
                blocked()["snapshot_recovery"]
                == "missing, duplicate or inconsistent snapshot recovery"
            )
    publish()
    assert plan["snapshot_recovery"]["sha256"] == original_pin
    # A checkpoint with the same key names but a different cut is insufficient.
    altered = deepcopy(progress)
    altered["voter_key_index"][native][0]["transfer_scope"] = "cd" * 16
    changed = tmp_path / "altered.json"
    changed.write_text(json.dumps(altered))
    with pytest.raises(ValueError, match="matching completed checkpoint"):
        reconcile(**dict(options, resume_from=changed))
    # Recheck mounted bytes even with a complete, independently saved checkpoint.
    pair = standby_files[0]["copies"][0]
    for path in (
        destination,
        destination.parent / "wal/index",
        destination.parent / "wal.protection",
        *sidecars,
        frozen,
        tmp_path / "daily.afe",
        tmp_path / "offline.afe",
        target,
        Path(pair["checkpoint"]),
        Path(pair["archive"]),
        tmp_path / "restored-compute-4/directory.key",
        tmp_path / "restored-ebs/directory.key",
    ):
        away = path.rename(tmp_path / "withheld")
        try:
            assert blocked()
        finally:
            away.rename(path)
    if backend == "quepaxa":
        # A cursor below the final reported cut blocks retirement even
        # when its selector, package and envelope are still byte-identical.
        for bad in (_checkpoint(73), _checkpoint(74), _checkpoint(75, prefix=b"x")):
            cursors["4"].write_bytes(bytes.fromhex(bad))
            assert "voter_recovery" in blocked()
        cursors["4"].write_bytes(bytes.fromhex(_checkpoint(76)))
    result = reconcile(**options)
    assert result["status"] == evidence.CLEAR, result
    manifest = result["dependency_manifest"]
    assert original_checkpoint.read_bytes() == original_bytes
    assert manifest["voter_key_index"] == index
    scopes = manifest_scopes(result)
    _check_handoff_dependencies(scopes, reports)
    backups = {
        row["resource"]["ref"]: row["backup_recovery"]["report_sha256"]
        for row in scopes["local"]["resources"]
        if "backup_recovery" in row
    }
    assert backups == dict.fromkeys(
        ("daily", "offline"), plan["backup_recovery"]["sha256"]
    )
    (standby,) = manifest["standby_copies"]
    assert standby["ref"] == "seed-a"
    for role, source in pair_scopes.items():
        restored = standby["restored_from"][role]
        assert restored["local_scope_id"] == source
        assert restored["resource"] == snapshot_sources[source]
        assert restored["snapshot_recovery_sha256"] == original_pin


def test_version_nine_distinguishes_missing_retained_roots_from_explicit_approval(
    standby_plan, standby_cli
):
    plan, _, write, now, _, _ = standby_plan
    binary, _ = standby_cli
    plan["version"] = 9
    local = [entry for entry in plan["scopes"] if entry["audit"] == evidence.LOCAL]
    assert local
    for entry in local:
        entry["retained_roots"] = {}
    for entry in local:
        del entry["retained_roots"]
        with pytest.raises(ValueError, match="explicit retained root approvals"):
            evidence.reconcile(write(binary), lambda: now, antfly=binary)
        entry["retained_roots"] = {}


def test_standby_snapshot_scopes_mandatory_in_version_nine(standby_plan, standby_cli):
    plan, _, write, now, _, _ = standby_plan
    binary, _ = standby_cli
    plan["version"] = 9
    for entry in plan["scopes"]:
        if entry["audit"] == evidence.LOCAL:
            entry.setdefault("retained_roots", {})
    with pytest.raises(ValueError, match="mounted snapshot verification"):
        evidence.reconcile(write(binary), lambda: now, antfly=binary)
    plan["snapshot_recovery"]["verify_mounted_files"] = True
    with pytest.raises(ValueError, match="invalid standby_recovery"):
        evidence.reconcile(write(binary), lambda: now, antfly=binary)


@pytest.mark.parametrize(
    "change", [None, "both", "archive", "checkpoint", "enrollments", "swapped"]
)
def test_standby_mirrors_agree_before_dispatch(
    standby_plan, standby_cli, monkeypatch, change
):
    import subprocess

    plan, document, write, now, checkpoint, archive = standby_plan
    binary, report = standby_cli
    first = document["copies"][0]
    second = dict(first, ref="seed-b")
    for role, source in (("checkpoint", checkpoint), ("archive", archive)):
        target = source.with_name("second-" + source.name)
        payload = source.read_bytes()
        if change in (role, "both"):
            payload += b"other"
        elif change == "swapped":
            payload = (archive if source == checkpoint else checkpoint).read_bytes()
        target.write_bytes(payload)
        second[role] = target.name
        second[role + "_sha256"] = hashlib.sha256(payload).hexdigest()
    if change == "enrollments":
        second.update(enrollments=2, pq_verifiers=2)
    document["copies"].append(second)
    path = write(binary)
    plan["standby_recovery"]["refs"].append(second["ref"])
    path.write_text(json.dumps(plan))
    calls = []

    def verify(args, **kwargs):
        # Even if every report agrees with its own row, the pairings in
        # the independent roster must be possible for AFVER001.
        row = document["copies"][len(calls)]
        calls.append(args)
        digest = row["checkpoint_sha256"]
        observed = dict(
            report,
            checkpoint_sha256=digest,
            output_sha256=digest,
            size_bytes=(checkpoint.parent / row["checkpoint"]).stat().st_size,
            enrollments=row["enrollments"],
            pq_verifiers=row["pq_verifiers"],
        )
        return subprocess.CompletedProcess(args, 0, json.dumps(observed).encode())

    monkeypatch.setattr(subprocess, "run", verify)
    result = evidence.reconcile(
        path, lambda: now, antfly=binary, dependency_manifest=True
    )
    if change in (None, "both"):
        assert result["status"] == evidence.DEPENDENCY
        assert result["fleet"]["standby_recovery"]["copy_count"] == len(calls) == 2
    else:
        _assert_standby_blocks_retirement(result)
        assert not calls


def test_standby_recovery_rejects_hardlinked_archive(standby_plan, standby_cli):
    plan, document, write, now, checkpoint, archive = standby_plan
    binary, _ = standby_cli
    other = checkpoint.with_name("other")
    other.write_bytes(checkpoint.read_bytes())
    alias = archive.with_name("alias")
    alias.hardlink_to(archive)
    document["copies"].append(
        dict(
            document["copies"][0],
            ref="seed-b",
            checkpoint=other.name,
            archive=alias.name,
        )
    )
    path = write(binary)
    plan["standby_recovery"]["refs"].append("seed-b")
    path.write_text(json.dumps(plan))
    result = evidence.reconcile(
        path, lambda: now, antfly=binary, dependency_manifest=True
    )
    _assert_standby_blocks_retirement(result)
    assert "reused physical" in result["fleet"]["standby_recovery"]["reason"]


@pytest.mark.parametrize("target", ["checkpoint", "archive", "binary"])
def test_standby_recovery_rechecks_files_before_clearance(
    standby_plan, standby_cli, monkeypatch, target
):
    import subprocess

    _, _, write, now, checkpoint, archive = standby_plan
    binary, _ = standby_cli
    verify = subprocess.run

    def swap(*args, **kwargs):
        result = verify(*args, **kwargs)
        {"checkpoint": checkpoint, "archive": archive, "binary": binary}[
            target
        ].write_bytes(b"changed")

        # Even valid CLI output must be discarded before decoding when
        # the verifier, archive or checkpoint changed during the command.
        class Changed:
            @property
            def stdout(self):
                pytest.fail("accepted output from changed standby inputs")

            returncode = result.returncode

        return Changed()

    monkeypatch.setattr(subprocess, "run", swap)
    with pytest.raises(ValueError, match="changed during fleet reconciliation"):
        evidence.reconcile(
            write(binary), lambda: now, antfly=binary, dependency_manifest=True
        )


def test_standby_direct_cold_check_without_fleet_plan(standby_files, standby_cli):
    from recovery.authority import pin_file
    from recovery.standby import verify_standby

    _, pin, checkpoint, _ = standby_files
    binary, _ = standby_cli
    saved = pin(binary)
    saved["path"] = checkpoint.parent.parent / saved["path"]
    report = verify_standby(saved, saved["path"].read_bytes(), binary, pin_file)
    assert report["status"] == "verified" and report["copy_count"] == 1


def _standby_mirrors(standby_plan, binary):
    plan, document, write, _, checkpoint, archive = standby_plan
    second = checkpoint.with_name("second-checkpoint")
    sidecar = archive.with_name("second-archive")
    second.write_bytes(checkpoint.read_bytes())
    sidecar.write_bytes(archive.read_bytes())
    document["copies"].append(
        dict(
            document["copies"][0],
            ref="seed-b",
            checkpoint=second.name,
            archive=sidecar.name,
        )
    )
    path = write(binary)
    plan["standby_recovery"]["refs"].append("seed-b")
    path.write_text(json.dumps(plan))
    return path, second, sidecar


@pytest.mark.parametrize(
    "boundary", ["preflight", "cancel", "interrupted", "expired", "late", "budget"]
)
def test_standby_recovery_bounds_each_dispatch(
    standby_plan, standby_cli, monkeypatch, boundary
):
    import subprocess
    from time import monotonic
    from types import SimpleNamespace

    from recovery import evidence as shared
    from recovery import standby

    plan, _, _, _, checkpoint, archive = standby_plan
    binary, report = standby_cli
    path, second, sidecar = _standby_mirrors(standby_plan, binary)
    end = evidence.timestamp(plan["valid_until"])
    now = end - timedelta(seconds=45)
    calls, reads = [], []
    revoked = False
    hashed = standby.digest_pinned

    def digest(pins, **kwargs):
        value = hashed(pins, **kwargs)
        reads.append(pins[-1][0])
        return value

    def check():
        nonlocal revoked
        if not revoked and (
            (boundary == "preflight" and archive in reads)
            or (boundary == "cancel" and calls)
        ):
            revoked = True
            raise InterruptedError("lease withdrawn")

    def run(args, **kwargs):
        nonlocal now
        calls.append(kwargs["timeout"])
        pair = (checkpoint, archive) if len(calls) == 1 else (second, sidecar)
        assert args[3:5] == [str(member) for member in pair]
        if boundary == "interrupted":
            raise InterruptedError("interrupted verifier")
        if boundary == "expired":
            now = end + timedelta(seconds=1)
        if boundary == "late":
            # The subprocess reported success despite consuming its entire
            # timeout. A stationary wall clock must not revive this approval.
            monkeypatch.setattr(
                shared, "time", SimpleNamespace(monotonic=lambda: monotonic() + 60)
            )
        if boundary == "budget":
            now = end - timedelta(seconds=7)
        return subprocess.CompletedProcess(args, 0, json.dumps(report).encode())

    monkeypatch.setattr(subprocess, "run", run)
    monkeypatch.setattr(standby, "digest_pinned", digest)

    def reconcile():
        return evidence.reconcile(
            path,
            lambda: now,
            antfly=binary,
            check_current=check,
            dependency_manifest=True,
        )

    if boundary == "expired":
        with pytest.raises(ValueError, match="window expired"):
            reconcile()
        assert len(calls) == 1
        return
    if boundary == "late":
        _assert_standby_blocks_retirement(reconcile())
        assert len(calls) == 1
        return
    if boundary != "budget":
        with pytest.raises(InterruptedError):
            reconcile()
        if boundary == "preflight":
            assert not calls and reads == [binary, archive]
        else:
            assert len(calls) == 1
        # Resume the same pinned evidence after a one-shot interruption.
        # The unacknowledged attempt cannot satisfy either mirror.
        calls.clear()
        boundary = "budget"

    result = reconcile()
    assert result["status"] == evidence.DEPENDENCY, result
    assert result["fleet"]["standby_recovery"]["copy_count"] == 2
    assert len(calls) == 2 and 0 < calls[0] <= 45 and 0 < calls[1] <= 7


@pytest.mark.parametrize(
    "change",
    ["binary", "checkpoint", "archive", "unapproved_archive", "unapproved_checkpoint"],
)
def test_standby_rechecks_pending_pairs_before_dispatch(
    standby_plan, standby_cli, monkeypatch, change
):
    import subprocess

    _, _, _, now, _, _ = standby_plan
    binary, _ = standby_cli
    path, second, sidecar = _standby_mirrors(standby_plan, binary)
    verify = subprocess.run
    calls = []

    def swap(*args, **kwargs):
        calls.append(args)
        result = verify(*args, **kwargs)
        target = {"binary": binary, "checkpoint": second, "archive": sidecar}[change]
        original = target.read_bytes()
        target.rename(target.with_suffix(".previous"))
        target.write_bytes(original)
        return result

    monkeypatch.setattr(subprocess, "run", swap)
    if change.startswith("unapproved_"):
        target = second if change == "unapproved_checkpoint" else sidecar
        target.write_bytes(b"x" * target.stat().st_size)
        _assert_standby_blocks_retirement(
            evidence.reconcile(
                path, lambda: now, antfly=binary, dependency_manifest=True
            )
        )
        assert not calls
    else:
        with pytest.raises(ValueError, match="changed during fleet reconciliation"):
            evidence.reconcile(
                path, lambda: now, antfly=binary, dependency_manifest=True
            )
        assert len(calls) == 1


@pytest.mark.parametrize("role", ["checkpoint", "archive"])
def test_standby_pair_is_required_through_rotation_resume(
    rolling_plan, standby_files, standby_cli, tmp_path, role
):
    plan, _, document, reconcile = rolling_plan
    inventory, pin, seed, archive = standby_files
    target = seed if role == "checkpoint" else archive
    binary, report = standby_cli
    plan["standby_recovery"] = pin(binary)
    document["voters"] = document["voters"][:1]
    document["final"].clear()
    previous = reconcile(rotation_progress=True, antfly=binary)
    assert previous["status"] == evidence.PROGRESS, previous
    checkpoint = tmp_path / "progress.json"
    checkpoint.write_text(json.dumps(previous))
    options = dict(rotation_progress=True, antfly=binary, resume_from=checkpoint)
    assert reconcile(**options) == previous
    # Even if the verifier returns a cached success for the prior bytes,
    # the observed file must independently match the approved digest.
    target.write_bytes(b"x" * target.stat().st_size)
    result = reconcile(**options)
    assert result["status"] == evidence.UNVERIFIED
    assert [failure["check"] for failure in result["failures"]] == ["standby_recovery"]
    # Even a newly pinned pair needs an independent rotation checkpoint.
    digest = hashlib.sha256(target.read_bytes()).hexdigest()
    inventory["copies"][0][role + "_sha256"] = digest
    if role == "checkpoint":
        report.update(checkpoint_sha256=digest, output_sha256=digest)
    plan["standby_recovery"] = pin(binary)
    with pytest.raises(ValueError):
        reconcile(**options)


def test_fleet_cipher_reconciles_local_s3_and_gcs_copies(pinned_s3_versions, tmp_path):
    plan, reports, receipts, verify = pinned_s3_versions
    archive = receipts[0]["archive"]
    entry, audit, source = live_gcs_generation(
        plan, reports, tmp_path, size=archive["size_bytes"]
    )
    pin_gcs_recovery(
        tmp_path, entry, audit, source, archive, receipts[0]["lite_restore"]
    )
    local = next(s for s in plan["scopes"] if s["audit"] == evidence.LOCAL)
    local["scope"]["directory_envelope_roots"] = []
    report = reports["local"]
    report["directory_envelope_coverage"] = []
    item = dict(
        ref="offline", format="afe", path="offline.afe", sha256=archive["sha256"]
    )
    inventory = tmp_path / local["inventory"]
    inventory.write_text(json.dumps(dict(version=1, copies=[item])))
    local["inventory_sha256"] = report["inventory_sha256"] = hashlib.sha256(
        inventory.read_bytes()
    ).hexdigest()
    copy = dict(
        ref="offline",
        format="afe",
        expected_sha256=item["sha256"],
        archive_cipher=archive["cipher"],
        envelope_cipher=archive["envelope_cipher"],
        wrapping_key_id=archive["wrapping_key_id"],
        object_id=archive["stream_id"],
        status="verified_other_key",
    )
    report["copies"] = [copy]
    original = verify()
    assert original["status"] == evidence.CLEAR
    assert "archive_ciphers" not in original["fleet"]
    plan["fleet_retiring_archive_ciphers"] = ["aes256-gcm"]
    result = verify()
    assert result["status"] == evidence.DEPENDENCY
    (aes,) = result["fleet"]["archive_ciphers"]
    assert aes["status"] == evidence.DEPENDENCY
    assert aes["dependencies"] == [
        dict(scope_id="local", ref="offline", format="afe"),
        *[
            dict(scope_id="s3", object_key="vault/backup", version_id=v)
            for v in ("pinned", "second")
        ],
        dict(
            scope_id="gcs",
            name=source["name"],
            generation=source["generation"],
            state="live",
            format="afe",
        ),
    ]
    scopes = manifest_scopes(result)
    index = result["dependency_manifest"]["archive_cipher_index"]
    assert len(index) == 1
    assert index[0]["cipher"] == "aes256-gcm"
    assert len(index[0]["resources"]) == 4
    for use, expected in zip(index[0]["resources"], aes["dependencies"], strict=True):
        assert not use["directory"]
        scope_id = use["scope_id"]
        assert scope_id == expected["scope_id"]
        resource = scopes[scope_id]["resources"][use["resource_index"]]
        assert resource["resource"] == {
            k: v for k, v in expected.items() if k != "scope_id"
        }
        assert [
            resource["components"][i]["role"] for i in use["component_indices"]
        ] == ["archive"]
    assert all(row["status"] == evidence.CLEAR for row in result["fleet"]["keys"])
    assert (
        manifest_scopes(result)["local"]["resources"][0]["cipher_scope_complete"]
        is True
    )
    del copy["envelope_cipher"]
    partial = verify()
    assert partial["status"] == evidence.DEPENDENCY
    (known,) = partial["fleet"]["archive_ciphers"]
    assert known["unresolved"] == []
    assert known["dependencies"] == aes["dependencies"]
    assert all(row["status"] == evidence.CLEAR for row in partial["fleet"]["keys"])


def test_fleet_cipher_preserves_positive_matches_when_coverage_is_partial(inventories):
    plan, reports, write, now = inventories
    plan["fleet_retiring_archive_ciphers"] = ["aes256-gcm"]
    reports["local"]["copies"][0]["envelope_cipher"] = "aes256-gcm"
    result = evidence.reconcile(write(), lambda: now, dependency_manifest=True)
    assert result["status"] == evidence.UNVERIFIED
    assert set(result["fleet"]["unverified_scopes"]) == {"gcs"}
    (aes,) = result["fleet"]["archive_ciphers"]
    local = dict(scope_id="local", ref="generation", format="directory_key")
    deleted = dict(
        scope_id="gcs",
        name="cold/one",
        generation="12",
        state="soft_deleted",
        restore_token="token",
    )
    assert aes["unresolved"] == [deleted]
    assert aes["dependencies"] == [
        local,
        dict(scope_id="s3", object_key="vault/backup", version_id="pinned"),
    ]
    assert "dependency_manifest" not in result


@pytest.mark.parametrize("targets", [[], None, ["unknown"], ["aes256-gcm"] * 2])
def test_fleet_cipher_targets_must_cover_selected_suites(inventories, targets):
    plan, _, write, now = inventories
    plan["fleet_retiring_archive_ciphers"] = targets
    with pytest.raises(ValueError):
        evidence.reconcile(write(), lambda: now)


def test_fleet_cipher_requires_inventory(retirement):
    plan, _, write, now = fleet_plan(retirement)
    plan["fleet_retiring_archive_ciphers"] = ["aes256-gcm"]
    with pytest.raises(ValueError):
        evidence.reconcile(write(), lambda: now)


def test_fleet_cipher_blocks_progress_on_unobserved_store_layers(rolling_plan):
    plan, _, _, reconcile = rolling_plan
    plan["fleet_retiring_archive_ciphers"] = ["aes256-gcm"]
    progress = reconcile(rotation_progress=True)
    assert progress["status"] == evidence.UNVERIFIED
    assert "clusters" not in progress
    assert any(row["check"] == "local" for row in progress["failures"])


def test_fleet_cipher_failed_generation_keeps_other_version_dependencies(
    pinned_s3_versions, tmp_path
):
    plan, reports, receipts, verify = pinned_s3_versions
    archive = receipts[0]["archive"]
    entry, audit, source = live_gcs_generation(
        plan, reports, tmp_path, size=archive["size_bytes"]
    )
    pin_gcs_recovery(
        tmp_path, entry, audit, source, archive, receipts[0]["lite_restore"]
    )
    entry["archive_recoveries"][0]["report_sha256"] = "ff" * 32
    plan["fleet_retiring_archive_ciphers"] = ["aes256-gcm"]
    result = verify()
    assert result["status"] == evidence.UNVERIFIED
    (aes,) = result["fleet"]["archive_ciphers"]
    for verdict in (aes,):
        assert verdict["status"] == evidence.UNVERIFIED
        assert (
            dict(
                scope_id="gcs",
                name=source["name"],
                generation=source["generation"],
                state="live",
            )
            in verdict["unresolved"]
        )
    assert {row["version_id"] for row in aes["dependencies"]} == {
        "second",
        "pinned",
    }


def test_fleet_cipher_partial_positive_is_a_rotation_blocker(rolling_plan, tmp_path):
    plan, reports, _, reconcile = rolling_plan
    plan["scopes"] = [s for s in plan["scopes"] if s["id"] == "local"]
    plan["fleet_retiring_keys"] = plan["scopes"][0]["retiring_keys"]
    plan["fleet_retiring_archive_ciphers"] = ["aes256-gcm"]
    for copy in reports["local"]["copies"]:
        copy["envelope_cipher"] = "aes256-gcm"
    progress = reconcile(rotation_progress=True)
    assert progress["status"] == evidence.PROGRESS, progress
    assert progress["retained_dependency"] is True
    blockers = progress["retirement_blockers"]["archive_ciphers"]["aes256-gcm"]
    assert {b["ref"] for b in blockers} == {"generation", "live-1", "live-2", "live-3"}
    checkpoint = tmp_path / "progress.json"
    checkpoint.write_text(json.dumps(progress))
    assert reconcile(resume_from=checkpoint)["status"] == evidence.DEPENDENCY
    blockers.pop()
    checkpoint.write_text(json.dumps(progress))
    with pytest.raises(ValueError, match="checkpoint"):
        reconcile(resume_from=checkpoint)


def test_cipher_only_fleet_reconciles_managed_table_layers(inventories):
    plan, reports, write, now = inventories
    entry = next(e for e in plan["scopes"] if e["id"] == "s3")
    plan.update(
        scopes=[entry],
        fleet_retiring_keys=[],
        fleet_retiring_archive_ciphers=["aes256-gcm"],
    )
    entry["retiring_archive_ciphers"] = reports["s3"]["retiring_archive_ciphers"] = [
        "aes256-gcm"
    ]
    reports["s3"]["copies"][0]["uses_retiring_archive_cipher"] = True
    reports["s3"]["status"] = evidence.DEPENDENCY
    entry["retiring_keys"] = reports["s3"]["retiring_keys"] = []
    result = evidence.reconcile(write(), lambda: now, dependency_manifest=True)
    assert result["status"] == evidence.DEPENDENCY
    assert result["fleet"]["keys"] == []
    (aes,) = result["fleet"]["archive_ciphers"]
    assert aes["dependencies"] == [
        dict(scope_id="s3", object_key="vault/backup", version_id="pinned")
    ]
    assert manifest_scopes(result)["s3"]["resources"]
    # Removing the fleet gate cannot turn an empty key selection into clearance.
    del plan["fleet_retiring_archive_ciphers"]
    with pytest.raises(ValueError, match="fleet keys"):
        evidence.reconcile(write(), lambda: now)


def test_fleet_cipher_finds_nested_managed_layer_on_a_key_only_scope(inventories):
    plan, reports, write, now = inventories
    entry = next(e for e in plan["scopes"] if e["id"] == "s3")
    report = reports["s3"]
    plan.update(
        scopes=[entry],
        fleet_retiring_keys=entry["retiring_keys"],
        fleet_retiring_archive_ciphers=["aes256-gcm"],
    )
    entry["retiring_archive_ciphers"] = report["retiring_archive_ciphers"] = []
    table = report["copies"][0]["managed_tables"][1]
    assert evidence.reconcile(write(), lambda: now)["status"] == evidence.DEPENDENCY
    del table["field_value_cipher"]
    partial = evidence.reconcile(write(), lambda: now)
    assert partial["status"] == evidence.DEPENDENCY
    assert partial["fleet"]["archive_ciphers"][0]["unresolved"] == []
    table.update(field_value_cipher="aes256-gcm", file_scope_cipher="aes256-gcm")
    found = evidence.reconcile(write(), lambda: now)
    assert found["status"] == evidence.DEPENDENCY
    assert found["scopes"][0]["audit_status"] == evidence.CLEAR
    assert found["fleet"]["archive_ciphers"][0]["dependencies"] == [
        dict(scope_id="s3", object_key="vault/backup", version_id="pinned")
    ]


def test_fleet_cipher_index_keeps_directory_aggregates_separate():
    directory = dict(
        directory_ciphers=["aes256-gcm"],
        components=[
            dict(ciphers=["aes256-gcm"]),
            dict(ciphers=["aes256-gcm"]),
        ],
    )
    result = evidence.archive_cipher_index(
        [dict(id="raft", resources=[dict(components=[]), directory])]
    )
    assert result == [
        dict(
            cipher=suite,
            resources=[
                dict(
                    scope_id="raft",
                    resource_index=1,
                    component_indices=indices,
                    directory=aggregate,
                )
            ],
        )
        for suite, indices, aggregate in [
            ("aes256-gcm", [0, 1], True),
        ]
    ]


@pytest.fixture
def native_gcs_fleet(inventories, tmp_path):
    plan, reports, write, now = inventories
    entry = next(s for s in plan["scopes"] if s["audit"] == evidence.GCS)
    audit = reports["gcs"]
    key = audit["retiring_keys"][0]
    entry["scope"]["prefix"] = audit["prefix"] = "orgs/"
    audit.update(bucket_created_at="2026-03-01T00:00:00Z", bucket_metageneration="3")
    native = dict(
        version=1,
        project_number="123",
        bucket="test",
        organization_id="11111111-1111-4111-8111-111111111111",
        instance_id="22222222-2222-4222-8222-222222222222",
        record_id="33333333-3333-4333-8333-333333333333",
        backup_id="example-backup",
        objects={
            "manifest.json": dict(
                generation="1",
                metageneration="2",
                size_bytes=124,
                sha256="aa" * 32,
                kms_key_name=None,
            )
        },
        zip=dict(
            generation="2",
            metageneration="1",
            size_bytes=256,
            sha256="bb" * 32,
            kms_key_name=key + "/cryptoKeyVersions/2",
        ),
    )
    base = f"orgs/{native['organization_id']}/instances/{native['instance_id']}/"
    prefix = base + "backups/" + native["record_id"] + "/"
    bundle = base + "downloads/" + native["record_id"] + ".zip"
    audit["copies"] = [
        dict(
            name=prefix + "manifest.json",
            state="live",
            generation="1",
            metageneration="2",
            size_bytes=124,
            kms_key_name=None,
            required_retiring_keys=[],
            unresolved_retiring_keys=[],
        ),
        dict(
            name=bundle,
            state="live",
            generation="2",
            metageneration="1",
            size_bytes=256,
            kms_key_name=native["zip"]["kms_key_name"],
            required_retiring_keys=[key],
            unresolved_retiring_keys=[],
        ),
    ]
    audit["status"] = evidence.DEPENDENCY
    check = dict(
        audit="gcs-native-copies",
        status="verified",
        started_at=audit["completed_at"],
        completed_at=audit["completed_at"],
        credential_source="google_application_default",
        scratch_cipher="AES-256-GCM",
        bucket_created_at=audit["bucket_created_at"],
        bucket_metageneration="3",
        native_objects=1,
        native_bytes=124,
        zip_bytes=256,
        zip_generation="2",
        objects_with_kms_key=1,
        objects_without_kms_key=1,
    )
    pin = dict(inventory="native-inventory.json", report="native-copy.json")
    entry["native_copy_checks"] = [pin]

    def save(name, document):
        raw = json.dumps(document).encode()
        (tmp_path / name).write_bytes(raw)
        return hashlib.sha256(raw).hexdigest()

    def prepare():
        copies = [
            {k: row[k] for k in ("name", "generation", "state")}
            for row in audit["copies"]
        ]
        audit["inventory_sha256"] = entry["inventory_sha256"] = save(
            entry["inventory"], dict(version=1, **entry["scope"], copies=copies)
        )
        check["inventory_sha256"] = pin["inventory_sha256"] = save(
            pin["inventory"], native
        )
        pin["report_sha256"] = save(pin["report"], check)
        return write()

    return entry, audit, native, check, prepare, now


def test_gcs_native_binding_keeps_historical_versions_separate(native_gcs_fleet):
    entry, audit, _, _, prepare, now = native_gcs_fleet
    audit["copies"].append(dict(audit["copies"][1], generation="1", state="noncurrent"))
    result = evidence.reconcile(prepare(), lambda: now, dependency_manifest=True)
    assert result["status"] == evidence.DEPENDENCY, result["scopes"]
    scope = next(row for row in result["scopes"] if row["id"] == "gcs")
    assert scope["native_copy_checks"] == dict(
        backups=1, native_objects=1, zip_objects=1
    )
    manifest = next(
        row for row in result["dependency_manifest"]["scopes"] if row["id"] == "gcs"
    )
    assert manifest["provider_only"]
    rows = [row for row in manifest["resources"] if "name" in row["resource"]]
    assert [row.get("native_copy", {}).get("kind") for row in rows] == [
        "object",
        "zip",
        None,
    ]
    assert (
        rows[1]["native_copy"]["report_sha256"]
        == entry["native_copy_checks"][0]["report_sha256"]
    )
    key = next(
        row
        for row in result["fleet"]["keys"]
        if row["key"] == audit["retiring_keys"][0]
    )
    assert {row["generation"] for row in key["dependencies"]} == {"1", "2"}


@pytest.mark.parametrize(
    "fault",
    [
        "old_receipt",
        "foreign_bucket",
        "bucket_recreated",
        "bucket_revision",
        "missing_scratch",
        "unverified",
        "size",
        "generation",
        "metadata",
        "storage_key",
        "extra",
        "historical",
        "duplicate",
        "wrong_count",
        "inventory_digest",
        "report_digest",
    ],
)
def test_native_copy_mismatch_preserves_known_cloud_key(
    native_gcs_fleet, tmp_path, fault
):
    entry, audit, native, check, prepare, now = native_gcs_fleet
    if fault == "old_receipt":
        check["started_at"] = "2020-01-01T00:00:00Z"
    elif fault == "foreign_bucket":
        native["bucket"] = "other"
    elif fault == "bucket_recreated":
        check["bucket_created_at"] = "2020-01-01T00:00:00Z"
    elif fault == "bucket_revision":
        check["bucket_metageneration"] = "4"
    elif fault == "missing_scratch":
        del check["scratch_cipher"]
    elif fault == "unverified":
        check["status"] = "unverified"
    elif fault == "size":
        audit["copies"][1]["size_bytes"] += 1
    elif fault == "generation":
        audit["copies"][1]["generation"] = "5"
    elif fault == "metadata":
        audit["copies"][0]["metageneration"] = "4"
    elif fault == "storage_key":
        native["zip"]["kms_key_name"] = (
            audit["retiring_keys"][0] + "/cryptoKeyVersions/8"
        )
    elif fault == "extra":
        row = audit["copies"][0]
        audit["copies"].append(
            dict(row, name=row["name"].replace("manifest.json", "objects/extra"))
        )
    elif fault == "historical":
        audit["copies"][0]["state"] = "noncurrent"
    elif fault == "duplicate":
        entry["native_copy_checks"] *= 2
    elif fault == "wrong_count":
        check["native_objects"] = True
    path = prepare()
    if fault in ("inventory_digest", "report_digest"):
        name = entry["native_copy_checks"][0][fault.removesuffix("_digest")]
        with (tmp_path / name).open("ab") as f:
            f.write(b" ")
    result = evidence.reconcile(path, lambda: now, dependency_manifest=True)
    assert result["status"] == evidence.UNVERIFIED
    assert "dependency_manifest" not in result
    key = next(
        row
        for row in result["fleet"]["keys"]
        if row["key"] == audit["retiring_keys"][0]
    )
    assert key["dependencies"][0]["name"] == audit["copies"][1]["name"]


@pytest.mark.parametrize("changed", [None, "backup_id", "sha256"])
def test_overlapping_native_gcs_comparisons_must_agree(
    native_gcs_fleet, tmp_path, changed
):
    entry, audit, native, check, prepare, now = native_gcs_fleet
    path = prepare()
    plan = json.loads(path.read_bytes())
    overlap = deepcopy(entry)
    overlap.update(id="all", report="all.json", inventory="all-inventory.json")
    overlap["scope"]["prefix"] = ""
    plan["scopes"].append(overlap)

    def save(name, data):
        raw = json.dumps(data).encode()
        (tmp_path / name).write_bytes(raw)
        return hashlib.sha256(raw).hexdigest()

    generations = json.loads((tmp_path / entry["inventory"]).read_bytes())
    generations["prefix"] = ""
    overlap["inventory_sha256"] = save(overlap["inventory"], generations)
    save(
        overlap["report"],
        dict(audit, prefix="", inventory_sha256=overlap["inventory_sha256"]),
    )
    if changed == "backup_id":
        native["backup_id"] = "another-backup"
    elif changed == "sha256":
        native["objects"]["manifest.json"]["sha256"] = "fe" * 32
    pin = overlap["native_copy_checks"][0]
    pin.update(inventory="second-native.json", report="second-receipt.json")
    pin["inventory_sha256"] = save(pin["inventory"], native)
    pin["report_sha256"] = save(
        pin["report"], dict(check, inventory_sha256=pin["inventory_sha256"])
    )
    path.write_text(json.dumps(plan))
    result = evidence.reconcile(path, lambda: now)
    assert result["status"] == (evidence.UNVERIFIED if changed else evidence.DEPENDENCY)
    assert set(result["fleet"]["unverified_scopes"]) == (
        {"all", "gcs"} if changed else set()
    )


def add_managed_gcs_member(native_gcs_fleet, reports):
    _, audit, native, check, _, _ = native_gcs_fleet
    archive = reports["s3"]["copies"][0]
    archive["managed_tables"][0]["field_wrapping_key_id"] = "previous"
    archive["required_retiring_keys"] = ["previous"]
    reports["s3"]["status"] = evidence.DEPENDENCY
    audit["copies"][0]["name"] = audit["copies"][0]["name"].replace(
        "manifest.json", "objects/part.afe"
    )
    audit["copies"][0]["size_bytes"] = check["native_bytes"] = archive["size_bytes"]
    native["objects"]["objects/part.afe"] = dict(
        native["objects"].pop("manifest.json"),
        sha256=archive["sha256"],
        size_bytes=archive["size_bytes"],
    )
    return archive


@pytest.mark.parametrize("change", [None, "member", "path", "length", "repacked"])
def test_native_gcs_zip_mirrors_require_the_same_members(
    native_gcs_fleet, inventories, tmp_path, change
):
    plan, reports, write, _ = inventories
    entry, audit, native, check, prepare, now = native_gcs_fleet
    add_managed_gcs_member(native_gcs_fleet, reports)
    # Include an unrelated retained generation. A live comparison cannot
    # remove its storage dependency, even if the two live copies disagree.
    audit["copies"].append(dict(audit["copies"][1], generation="1", state="noncurrent"))
    prepare()

    def save(name, document):
        raw = json.dumps(document).encode()
        (tmp_path / name).write_bytes(raw)
        return hashlib.sha256(raw).hexdigest()

    # The same ZIP may legitimately have new provider versions and keys.
    mirror = deepcopy(entry)
    mirror.update(id="mirror", inventory="mirror-inventory.json", report="mirror.json")
    plan["scopes"].append(mirror)
    selection = deepcopy(native)
    selection["bucket"] = mirror["scope"]["bucket"] = "replica"
    member = selection["objects"]["objects/part.afe"]
    member.update(generation="8", metageneration="3")
    bundle = selection["zip"]
    bundle.update(
        generation="9", kms_key_name=audit["retiring_keys"][0] + "/cryptoKeyVersions/9"
    )
    obj, download = deepcopy(audit["copies"][:2])
    obj.update(generation=member["generation"], metageneration=member["metageneration"])
    download.update(
        generation=bundle["generation"], kms_key_name=bundle["kms_key_name"]
    )
    if change in ("member", "repacked"):
        member["sha256"] = "fe" * 32
        if change == "repacked":
            bundle["sha256"] = "fa" * 32
    elif change == "path":
        selection["objects"] = {"other.afe": member}
        obj["name"] = obj["name"].replace("objects/part.afe", "other.afe")
    elif change == "length":
        download["size_bytes"] = bundle["size_bytes"] = 257

    copies = [obj, download]
    mirror["inventory_sha256"] = save(
        mirror["inventory"],
        dict(
            version=1,
            **mirror["scope"],
            copies=[
                {k: row[k] for k in ("name", "generation", "state")} for row in copies
            ],
        ),
    )
    reports["mirror"] = dict(
        audit,
        bucket=selection["bucket"],
        copies=copies,
        inventory_sha256=mirror["inventory_sha256"],
    )
    pin = mirror["native_copy_checks"][0]
    pin.update(inventory="mirror-native.json", report="mirror-receipt.json")
    pin["inventory_sha256"] = save(pin["inventory"], selection)
    pin["report_sha256"] = save(
        pin["report"],
        dict(
            check,
            inventory_sha256=pin["inventory_sha256"],
            zip_generation=bundle["generation"],
            zip_bytes=bundle["size_bytes"],
        ),
    )
    result = evidence.reconcile(write(), lambda: now, dependency_manifest=True)
    conflict = change not in (None, "repacked")
    assert result["status"] == (
        evidence.UNVERIFIED if conflict else evidence.DEPENDENCY
    )
    assert ("dependency_manifest" in result) is not conflict
    assert set(result["fleet"]["unverified_scopes"]) == (
        {"gcs", "mirror"} if conflict else set()
    )
    key = next(
        row
        for row in result["fleet"]["keys"]
        if row["key"] == audit["retiring_keys"][0]
    )
    assert {(d["scope_id"], d["generation"]) for d in key["dependencies"]} == {
        ("gcs", "1"),
        ("gcs", "2"),
        ("mirror", "9"),
    }
    # Changing the membership claim alone must not silently drop the
    # mirror's field-key dependency or erase known uses on the source.
    field = next(row for row in result["fleet"]["keys"] if row["key"] == "previous")
    assert field["status"] == result["status"]
    uses = {d["scope_id"] for d in field["dependencies"]}
    assert {"s3", "gcs"} <= uses
    if not conflict:
        assert ("mirror" in uses) == (change != "repacked")


@pytest.mark.parametrize("field", ["inventory", "report"])
def test_native_gcs_pins_evidence_before_first_scope(
    native_gcs_fleet, tmp_path, monkeypatch, field
):
    entry, audit, _, _, prepare, now = native_gcs_fleet
    path = prepare()
    target = tmp_path / entry["native_copy_checks"][0][field]
    change_during_first_scope(monkeypatch, lambda: replace_identical(target))
    result = evidence.reconcile(path, lambda: now, dependency_manifest=True)
    assert result["status"] == evidence.UNVERIFIED
    assert result["fleet"]["unverified_scopes"] == ["gcs"]
    assert "dependency_manifest" not in result
    # Invalidated byte checks must preserve provider-level dependencies.
    key = next(
        row
        for row in result["fleet"]["keys"]
        if row["key"] == audit["retiring_keys"][0]
    )
    assert any(dep["scope_id"] == "gcs" for dep in key["dependencies"])


@pytest.mark.parametrize("field", ["inventory", "report"])
def test_native_gcs_replaced_after_read_preserves_provider_only(
    native_gcs_fleet, tmp_path, monkeypatch, field
):
    entry, audit, _, _, prepare, now = native_gcs_fleet
    target = tmp_path / entry["native_copy_checks"][0][field]
    match = evidence.gcs_native.match_copies

    def withdraw(*args, **kwargs):
        monkeypatch.setattr(evidence.gcs_native, "match_copies", match)
        summary = match(*args, **kwargs)
        replace_identical(target)
        return summary

    monkeypatch.setattr(evidence.gcs_native, "match_copies", withdraw)
    result = evidence.reconcile(prepare(), lambda: now, dependency_manifest=True)
    assert result["status"] == evidence.UNVERIFIED
    assert result["fleet"]["unverified_scopes"] == ["gcs"]
    assert "dependency_manifest" not in result
    key = next(
        row
        for row in result["fleet"]["keys"]
        if row["key"] == audit["retiring_keys"][0]
    )
    assert [d["generation"] for d in key["dependencies"] if d["scope_id"] == "gcs"] == [
        "2"
    ]
    scope = next(row for row in result["scopes"] if row["id"] == "gcs")
    assert "native_copy_checks" not in scope


def test_native_gcs_recheck_rejects_replaced_receipt(
    native_gcs_fleet, tmp_path, monkeypatch
):
    entry, _, _, _, prepare, now = native_gcs_fleet
    path = prepare()
    receipt = tmp_path / entry["native_copy_checks"][0]["report"]
    original = evidence.fleet_status

    def replace(*args):
        result = original(*args)
        replacement = tmp_path / "updated.json"
        replacement.write_bytes(receipt.read_bytes())
        replacement.replace(receipt)
        return result

    monkeypatch.setattr(evidence, "fleet_status", replace)
    with pytest.raises(ValueError, match="evidence changed"):
        evidence.reconcile(path, lambda: now, dependency_manifest=True)


@pytest.mark.parametrize("order", ["first", "last"])
def test_gcs_native_zip_inherits_managed_field_keys_without_s3_storage_key(
    native_gcs_fleet, inventories, order
):
    plan, reports, _, _ = inventories
    entry, audit, _, _, prepare, now = native_gcs_fleet
    if order == "first":
        plan["scopes"].remove(entry)
        plan["scopes"].insert(0, entry)
    archive = add_managed_gcs_member(native_gcs_fleet, reports)
    result = evidence.reconcile(prepare(), lambda: now, dependency_manifest=True)
    assert result["status"] == evidence.DEPENDENCY, result["scopes"]
    key = next(row for row in result["fleet"]["keys"] if row["key"] == "previous")
    deps = [row for row in key["dependencies"] if row["scope_id"] == "gcs"]
    assert [row["native_container"] for row in deps] == ["object", "zip"]
    assert [row["name"] for row in deps] == [copy["name"] for copy in audit["copies"]]
    scope = next(
        row for row in result["dependency_manifest"]["scopes"] if row["id"] == "gcs"
    )
    matches = [row for row in scope["resources"] if "native_member" in row["resource"]]
    assert len(matches) == 2
    for row in matches:
        assert row["authenticated_scopes"] == ["s3"]
        assert row["sha256"] == archive["sha256"]
        assert row["resource"]["native_member"] == "objects/part.afe"
        assert not any(c["role"] == "s3_kms" for c in row["components"])
        assert [
            (c["role"], c["member"])
            for c in row["components"]
            if c["key_reference"] == "previous"
        ] == [("field", "documents")]

    # Content agreement cannot discharge a generation's independent restore gate.
    plan["fleet_retiring_archive_ciphers"] = ["aes256-gcm"]
    result = evidence.reconcile(prepare(), lambda: now)
    assert result["status"] == evidence.UNVERIFIED
    suite = next(
        row
        for row in result["fleet"]["archive_ciphers"]
        if row["cipher"] == "aes256-gcm"
    )
    assert {
        row["native_container"]
        for row in suite["dependencies"]
        if row["scope_id"] == "gcs"
    } == {"object", "zip"}
    assert len([row for row in suite["unresolved"] if row["scope_id"] == "gcs"]) == 2


def test_native_gcs_indexes_repository_blobs_by_content_and_not_manifest():
    from recovery import gcs_native

    components = retained_model.local_components(
        dict(
            format="native_repository",
            verified_object_count=2,
            wrappers=[
                dict(
                    path="catalog.afe",
                    role="catalog",
                    content_sha256="aa" * 32,
                    stream_id="ab" * 16,
                    wrapping_key_id="catalog",
                ),
                dict(
                    path="shard.afe",
                    role="encrypted_shard",
                    content_sha256="bb" * 32,
                    stream_id="ac" * 16,
                    wrapping_key_id="shard",
                ),
            ],
        ),
        False,
    )
    index = {}
    gcs_native.index_archives(
        index,
        components,
        "ff" * 32,
        [
            dict(path="shard.afe", content_sha256="bb" * 32),
            dict(path="catalog.afe", content_sha256="aa" * 32),
        ],
    )
    assert {
        digest: [component.key_reference for component in uses]
        for digest, uses in index.items()
    } == {"aa" * 32: ["catalog"], "bb" * 32: ["shard"]}


@pytest.mark.parametrize(
    "fault",
    [
        "batch",
        "batch_pending",
        "batch_duplicate_ref",
        "batch_duplicate_backup",
        "batch_duplicate_manifest",
        "batch_duplicate_signature",
        "batch_mixed_inventory",
        "batch_mixed_repository",
        "batch_changed_signer",
        "batch_unknown_sibling",
        "batch_bad_count",
        "batch_bad_wrapper_count",
        "batch_mixed_header",
        None,
        "backup",
        "role",
        "scope",
        "stage_digest",
        "audit_digest",
        "scope_digest",
        "policy",
        "ref",
        "seal",
        "ref_revision",
        "ref_timestamp",
        "ref_generation_type",
        "ref_missing_revision",
        "ref_length",
        "seal_count",
        "seal_length",
        "manifest",
        "signature",
        "same_generation_new_signers",
        "decimal_path",
        "shard",
        "extra",
        "control",
        "missing",
        "legacy",
    ],
)
def test_complete_signed_native_generation_on_gcs(
    native_gcs_fleet, inventories, tmp_path, fault
):
    from recovery.native import generation_digest

    plan, reports, _, _ = inventories
    entry, audit, native, check, prepare, now = native_gcs_fleet
    local = reports["local"]
    owner = next(row for row in plan["scopes"] if row["id"] == "local")
    owner["retained_roots"] = _fixture_roots(tmp_path)
    root = str(tmp_path / "repo")
    owner["scope"]["repository_roots"] = [root]
    local["repository_coverage"] = [
        dict(path=root, status="verified", manifest_count=1, blob_count=2)
    ]
    identity = dict(
        ref="daily",
        format="native_repository",
        manifest_trust=dict(manifest_trust(), generation=42),
    )
    manifest = "ad" * 32
    path = tmp_path / owner["inventory"]
    document = json.loads(path.read_bytes())
    document["copies"].append(
        dict(
            **identity,
            path="repo",
            sha256=manifest,
            policy="trusted",
            signature_set="signed",
        )
    )
    path.write_text(json.dumps(document))
    owner["inventory_sha256"] = local["inventory_sha256"] = hashlib.sha256(
        path.read_bytes()
    ).hexdigest()
    wrappers = []
    seal = (
        '{"schema_version":1,"manifest_sha256":"' + manifest + '",'
        '"blob_count":2,"representation":"portable"}'
    ).encode()
    if fault == "seal_count":
        seal = seal.replace(b'"blob_count":2', b'"blob_count":3')
    reference = (
        '{"schema_version":1,"backup_id":"example-backup","manifest_sha256":"'
        + manifest
        + '","generation":1,"updated_at_unix_ns":-12}'
    ).encode()
    files = {
        "refs/example-backup": hashlib.sha256(reference).hexdigest(),
        "seals/" + manifest: hashlib.sha256(seal).hexdigest(),
        "manifests/" + manifest: manifest,
        "attestations/v1/2a/" + manifest: "14" * 32,
    }
    for i, (name, role) in enumerate(
        [("catalog.afe", "catalog"), ("shard-4.afe", "encrypted_shard")], 1
    ):
        stream = f"{i:032x}"
        content = f"{i:064x}"
        key = f"key-{i}"
        files["blobs/sha256/" + content] = content
        wrappers.append(
            dict(
                path=name,
                role=role,
                content_sha256=content,
                stream_id=stream,
                wrapping_key_id=key,
                size_bytes=124,
                archive_cipher="aes256-gcm",
                envelope_cipher="aes256-gcm",
                key_dependency=dict(
                    version=1,
                    role="backup_stream",
                    scope="antfly/backup-stream-key/v1",
                    member=stream,
                    revision=1,
                    key_reference=key,
                    key_version=None,
                    cipher="aes256-gcm",
                    recovery="restore_and_read",
                ),
            )
        )
    local["copies"].append(
        dict(
            **identity,
            scope="archive_wrapping_keys",
            backup_id=native["backup_id"],
            expected_sha256=manifest,
            manifest_sha256=manifest,
            manifest_policy_generation=42,
            verified_object_count=2,
            wrappers=wrappers,
            status="verified_other_key",
        )
    )
    template = native["objects"].pop("manifest.json")
    members = native["objects"] = {
        name: dict(template, sha256=digest) for name, digest in files.items()
    }
    members["refs/example-backup"]["size_bytes"] = len(reference) + (
        fault == "ref_length"
    )
    members["seals/" + manifest]["size_bytes"] = len(seal) + (fault == "seal_length")
    staged = dict(
        version=1,
        status="staged",
        ref="daily",
        reference_revision=dict(generation=1, updated_at_unix_ns=-12),
        backup_id=native["backup_id"],
        inventory_sha256=owner["inventory_sha256"],
        manifest_sha256=manifest,
        manifest_policy_generation=42,
        verified_object_count=2,
        generation_sha256=generation_digest(members),
        manifest_trust=dict(manifest_trust(), generation=42),
    )
    if fault == "ref_revision":
        staged["reference_revision"]["generation"] = 2
    elif fault == "ref_timestamp":
        staged["reference_revision"]["updated_at_unix_ns"] = 12
    elif fault == "ref_generation_type":
        staged["reference_revision"]["generation"] = True
    elif fault == "ref_missing_revision":
        del staged["reference_revision"]
    elif fault == "backup":
        native["backup_id"] = "unrelated"
    elif fault == "role":
        wrappers[1]["role"] = "catalog"
    elif fault == "scope_digest":
        staged["inventory_sha256"] = "fe" * 32
    elif fault == "policy":
        staged["manifest_policy_generation"] = True
    elif fault == "decimal_path":
        members["attestations/v1/42/" + manifest] = members.pop(
            "attestations/v1/2a/" + manifest
        )
        staged["generation_sha256"] = generation_digest(members)
    elif fault == "legacy":
        del staged["generation_sha256"]
    elif fault == "same_generation_new_signers":
        staged["manifest_trust"]["mldsa_key_sha256"] = "bb" * 32
    elif fault in ("ref", "seal", "manifest", "signature", "shard"):
        name = list(files)[dict(ref=0, seal=1, manifest=2, signature=3, shard=5)[fault]]
        members[name]["sha256"] = "ff" * 32
        if fault in ("manifest", "shard", "signature"):
            # Recomputing the generation digest must never replace the separately
            # approved signature pin in the local repository audit.
            staged["generation_sha256"] = generation_digest(members)
    elif fault == "control":
        members["control/repository.epoch"] = template
    elif fault == "extra":
        members["stale/secret"] = template
        staged["generation_sha256"] = generation_digest(members)
    elif fault == "missing":
        del members["seals/" + manifest]
        staged["generation_sha256"] = generation_digest(members)
    check.update(
        native_objects=len(members),
        native_bytes=sum(member["size_bytes"] for member in members.values()),
        objects_without_kms_key=len(members),
    )
    obj, download = audit["copies"]
    prefix = obj["name"].removesuffix("manifest.json")
    audit["copies"] = [
        dict(obj, name=prefix + name, size_bytes=member["size_bytes"])
        for name, member in members.items()
    ] + [download]
    report = staged
    if fault and fault.startswith("batch"):
        # Both manifests use the exact same two blobs. Only the second
        # publication is included in the provider comparison.
        sibling = deepcopy(staged)
        sibling.update(
            ref="weekly",
            backup_id="earlier",
            manifest_sha256="bf" * 32,
            generation_sha256="dc" * 32,
        )
        sibling["manifest_trust"]["signature_set_sha256"] = "ac" * 32
        if fault == "batch_duplicate_signature":
            sibling["manifest_trust"]["signature_set_sha256"] = staged[
                "manifest_trust"
            ]["signature_set_sha256"]
        document["copies"].append(
            dict(
                document["copies"][-1],
                ref="weekly",
                sha256=sibling["manifest_sha256"],
                signature_set="previous",
                manifest_trust=deepcopy(sibling["manifest_trust"]),
            )
        )
        path.write_text(json.dumps(document))
        inventory_digest = hashlib.sha256(path.read_bytes()).hexdigest()
        owner["inventory_sha256"] = local["inventory_sha256"] = inventory_digest
        staged["inventory_sha256"] = sibling["inventory_sha256"] = inventory_digest
        local["repository_coverage"][0]["manifest_count"] = 2
        local["copies"].append(
            dict(
                local["copies"][-1],
                ref="weekly",
                backup_id="earlier",
                expected_sha256=sibling["manifest_sha256"],
                manifest_sha256=sibling["manifest_sha256"],
                manifest_trust=deepcopy(sibling["manifest_trust"]),
            )
        )
        report = dict(
            version=1,
            status="staged",
            inventory_sha256=inventory_digest,
            blob_count=2,
            generations=[sibling, staged],
        )
        if fault == "batch_pending":
            report["status"] = "pending"
        elif fault == "batch_duplicate_ref":
            sibling["ref"] = staged["ref"]
        elif fault == "batch_duplicate_backup":
            sibling["backup_id"] = staged["backup_id"]
        elif fault == "batch_duplicate_manifest":
            sibling["manifest_sha256"] = manifest
        elif fault == "batch_mixed_inventory":
            sibling["inventory_sha256"] = "fe" * 32
        elif fault == "batch_mixed_repository":
            sibling["manifest_trust"]["repository_id"] = "fe" * 32
        elif fault == "batch_changed_signer":
            sibling["manifest_trust"]["mldsa_key_sha256"] = "fe" * 32
        elif fault == "batch_unknown_sibling":
            sibling["ref"] = "other"
        elif fault == "batch_bad_count":
            report["blob_count"] = 3
        elif fault == "batch_bad_wrapper_count":
            sibling["verified_object_count"] = 1
        elif fault == "batch_mixed_header":
            report.update(staged)
    stage = tmp_path / "stage.json"
    stage.write_text(json.dumps(report))
    pin = entry["native_copy_checks"][0]["signed_repository"] = dict(
        scope_id="local" if fault != "scope" else "gcs",
        ref="daily",
        stage=stage.name,
        audit_sha256=hashlib.sha256(json.dumps(local).encode()).hexdigest(),
        stage_sha256=hashlib.sha256(stage.read_bytes()).hexdigest(),
    )
    if fault in ("stage_digest", "audit_digest"):
        pin[fault.replace("_digest", "_sha256")] = "ff" * 32
    result = evidence.reconcile(prepare(), lambda: now, dependency_manifest=True)
    if fault not in (None, "batch"):
        assert result["status"] == evidence.UNVERIFIED
        assert "dependency_manifest" not in result
        assert "gcs" in result["fleet"]["unverified_scopes"]
        if fault == "batch_duplicate_signature":
            assert "local" in result["fleet"]["unverified_scopes"]
            key = next(
                row
                for row in result["fleet"]["keys"]
                if row["key"] == audit["retiring_keys"][0]
            )
            assert key["dependencies"] == [
                dict(
                    scope_id="gcs", name=download["name"], generation="2", state="live"
                )
            ]
        return
    assert result["status"] == evidence.DEPENDENCY, result["scopes"]
    scope = next(s for s in result["scopes"] if s["id"] == "gcs")
    provider_reports = {"gcs": (entry, audit, None)}
    # All live members have an independently authenticated local
    # publication. Its own cold drill is mandatory and counts only once.
    assert (
        evidence.cloud_archive_counts(
            [entry], provider_reports, {"gcs": scope}, rolling=False
        )
        == {}
    )
    with pytest.raises(ValueError, match="incomplete GCS"):
        evidence.cloud_archive_counts(
            [entry], provider_reports, {"gcs": scope}, rolling=True
        )
    with pytest.raises(ValueError, match="signed provider publication"):
        evidence.match_signed_publications({}, [scope])
    for state in ("live", "noncurrent", "soft_deleted"):
        extra = dict(audit["copies"][0], state=state, generation="999")
        more = {"gcs": (entry, dict(audit, copies=[*audit["copies"], extra]), None)}
        with pytest.raises(ValueError, match="incomplete GCS"):
            evidence.cloud_archive_counts([entry], more, {"gcs": scope}, rolling=False)
    (link,) = scope["signed_repositories"]
    assert link["compared_at"] == check["completed_at"]
    assert link["generation_sha256"] == staged["generation_sha256"]
    assert link["verified_object_count"] == 2
    assert link["stage_sha256"] == pin["stage_sha256"]
    resources = next(
        s for s in result["dependency_manifest"]["scopes"] if s["id"] == "gcs"
    )["resources"]
    assert [
        r["native_copy"]["signed_repository"] for r in resources if "native_copy" in r
    ] == [link] * 7
    attributed = [r for r in resources if "native_member" in r["resource"]]
    assert len(attributed) == 4
    for wrapper in wrappers:
        copies = [r for r in attributed if r["sha256"] == wrapper["content_sha256"]]
        assert {r["resource"]["native_container"] for r in copies} == {"object", "zip"}
        for row in copies:
            assert row["native_report_sha256"] == link["report_sha256"]
            assert row["signed_member"] == {
                "scope_id": "local",
                "ref": "daily",
                "manifest_sha256": manifest,
                "generation_sha256": staged["generation_sha256"],
                "path": wrapper["path"],
                "role": wrapper["role"],
                "stream_id": wrapper["stream_id"],
            }

    # The same bytes in another record still depend on the same keys, but
    # the signed publication pin belongs only to the selected record.
    second = dict(native, record_id="44444444-4444-4444-8444-444444444444")
    audit["copies"] += [
        dict(row, name=row["name"].replace(native["record_id"], second["record_id"]))
        for row in audit["copies"]
    ]
    inventory_path = tmp_path / "unbound.json"
    inventory_path.write_text(json.dumps(second))
    inventory_digest = hashlib.sha256(inventory_path.read_bytes()).hexdigest()
    receipt = tmp_path / "unbound-receipt.json"
    receipt.write_text(json.dumps(dict(check, inventory_sha256=inventory_digest)))
    unbound = hashlib.sha256(receipt.read_bytes()).hexdigest()
    entry["native_copy_checks"].append(
        dict(
            inventory=inventory_path.name,
            inventory_sha256=inventory_digest,
            report=receipt.name,
            report_sha256=unbound,
        )
    )
    result = evidence.reconcile(prepare(), lambda: now, dependency_manifest=True)
    assert result["status"] == evidence.DEPENDENCY, result["scopes"]
    resources = next(
        s for s in result["dependency_manifest"]["scopes"] if s["id"] == "gcs"
    )["resources"]
    partial = next(s for s in result["scopes"] if s["id"] == "gcs")
    with pytest.raises(ValueError, match="incomplete GCS"):
        evidence.cloud_archive_counts(
            [entry], provider_reports, {"gcs": partial}, rolling=False
        )
    other = [r for r in resources if r.get("native_report_sha256") == unbound]
    assert len(other) == 4
    assert all("signed_member" not in row for row in other)
    assert all(row["authenticated_scopes"] == ["local"] for row in other)
    assert sum("signed_member" in row for row in resources) == 4


def add_tenant_backup(plan, root, *, segment=True, ref="tenant", change=None):
    scope = next(s for s in plan["scopes"] if s["id"] == "local")
    scope.setdefault("tenant_backup_roots", ["retained"])
    (root / "retained").mkdir(exist_ok=True)
    pin = dict(ref=ref, inventory=ref + ".json")
    cursor = dict(scope="private-grant", after=7)
    report = dict(
        version=1,
        tenant_id="private-id",
        source_table="docs",
        cipher="aes256-gcm",
        base_rows=12,
        base_cursor=cursor,
        end=cursor.copy(),
    )
    for role in ("base", "segment") if segment else ("base",):
        pin[role] = "retained/" + ref + "." + role
        data = role.encode()
        (root / pin[role]).write_bytes(data)
        report[role] = dict(
            sha256=hashlib.sha256(data).hexdigest(),
            key_reference="current" if role == "base" else "previous",
            key_version="3" if role == "base" else "2",
        )
    if segment:
        report["end"]["after"] = 9
    if change:
        change(report)
    raw = json.dumps(report).encode()
    pin["sha256"] = hashlib.sha256(raw).hexdigest()
    (root / pin["inventory"]).write_bytes(raw)
    scope.setdefault("tenant_backups", []).append(pin)
    return pin


@pytest.mark.parametrize("field", ["inventory", "base", "segment"])
def test_fleet_pins_tenant_chain_before_replaying_audit(
    inventories, tmp_path, monkeypatch, field
):
    plan, _, write, now = inventories
    pin = add_tenant_backup(plan, tmp_path)
    change_during_first_scope(
        monkeypatch, lambda: replace_identical(tmp_path / pin[field])
    )
    result = evidence.reconcile(write(), lambda: now, dependency_manifest=True)
    assert result["status"] == evidence.UNVERIFIED
    assert result["fleet"]["unverified_scopes"] == ["local"]
    assert "dependency_manifest" not in result


@pytest.mark.parametrize("failure", ["missing", "changed"])
def test_failed_tenant_check_preserves_verified_directory_blockers(
    inventories, tmp_path, failure
):
    plan, reports, write, now = inventories
    plan["fleet_retiring_archive_ciphers"] = ["aes256-gcm"]
    reports["local"]["copies"][0].update(
        wrapping_key_id="previous", envelope_cipher="aes256-gcm"
    )
    pin = add_tenant_backup(plan, tmp_path)
    segment = tmp_path / pin["segment"]
    if failure == "missing":
        segment.unlink()
    else:
        segment.write_bytes(b"changed")
    result = evidence.reconcile(write(), lambda: now, dependency_manifest=True)
    assert result["status"] == evidence.UNVERIFIED
    assert "dependency_manifest" not in result
    fleet = result["fleet"]
    assert "local" in fleet["unverified_scopes"]
    expected = dict(scope_id="local", ref="generation", format="directory_key")
    key = next(row for row in fleet["keys"] if row["key"] == "previous")
    for row in (key, fleet["archive_ciphers"][0]):
        assert row["status"] == evidence.UNVERIFIED
        assert [d for d in row["dependencies"] if d["scope_id"] == "local"] == [
            expected
        ]


@pytest.mark.parametrize("role", ["base", "segment"])
@pytest.mark.parametrize("scope_id", ["local", "s3"])
def test_tenant_chain_cannot_relabel_identical_retained_bytes(
    inventories, tmp_path, role, scope_id
):
    plan, reports, write, now = inventories
    pin = add_tenant_backup(plan, tmp_path, segment=role == "segment")
    digest = hashlib.sha256((tmp_path / pin[role]).read_bytes()).hexdigest()
    scope = next(entry for entry in plan["scopes"] if entry["id"] == scope_id)
    path = tmp_path / scope["inventory"]
    inventory = json.loads(path.read_bytes())
    inventory["copies"][0]["sha256"] = digest
    field = "expected_sha256" if scope_id == "local" else "sha256"
    reports[scope_id]["copies"][0][field] = digest
    raw = json.dumps(inventory).encode()
    path.write_bytes(raw)
    scope["inventory_sha256"] = reports[scope_id]["inventory_sha256"] = hashlib.sha256(
        raw
    ).hexdigest()

    result = evidence.reconcile(write(), lambda: now, dependency_manifest=True)
    assert result["status"] == evidence.UNVERIFIED
    assert set(result["fleet"]["unverified_scopes"]) == {"local", scope_id}
    assert "dependency_manifest" not in result
    assert "private-" not in json.dumps(result)
    if role == "segment":
        key = next(k for k in result["fleet"]["keys"] if k["key"] == "previous")
        assert key["dependencies"] == [
            {"scope_id": "local", "ref": "tenant", "format": "tenant_snapshot"}
        ]


def test_tenant_chain_blocks_fleet_key_and_indexes_each_version(inventories, tmp_path):
    plan, _, write, now = inventories
    pin = add_tenant_backup(plan, tmp_path)
    result = evidence.reconcile(write(), lambda: now, dependency_manifest=True)
    assert result["status"] == evidence.DEPENDENCY
    key = next(k for k in result["fleet"]["keys"] if k["key"] == "previous")
    assert key["dependencies"] == [
        dict(scope_id="local", ref="tenant", format="tenant_snapshot")
    ]
    manifest = result["dependency_manifest"]
    local = next(s for s in manifest["scopes"] if s["id"] == "local")
    resource = next(
        r for r in local["resources"] if r["resource"].get("ref") == "tenant"
    )
    assert resource["sha256"] == pin["sha256"]
    assert [
        (c["role"], c["key_version"], c["matched_retiring_keys"])
        for c in resource["components"]
    ] == [("base", "3", []), ("segment", "2", ["previous"])]
    assert all(c["recovery"] == "restore_and_read" for c in resource["components"])
    assert "private-" not in json.dumps(result)
    plan["fleet_retiring_archive_ciphers"] = ["aes256-gcm"]
    result = evidence.reconcile(write(), lambda: now)
    assert any(
        d.get("ref") == "tenant"
        for d in result["fleet"]["archive_ciphers"][0]["dependencies"]
    )


@pytest.mark.parametrize(
    "fault",
    [
        "base",
        "segment",
        "inventory",
        "missing",
        "digest",
        "ref",
        "cursor",
        "cipher",
        "version",
        "conflict",
    ],
)
def test_tenant_inventory_fails_closed(inventories, tmp_path, fault):
    plan, _, write, now = inventories

    def change(row):
        if fault == "cursor":
            row["end"]["after"] = 1
        if fault == "cipher":
            row["cipher"] = "unknown"
        if fault == "version":
            row["version"] = True

    pin = add_tenant_backup(plan, tmp_path, change=change)
    if fault in ("base", "segment", "inventory"):
        (tmp_path / pin[fault]).write_bytes(b"changed")
    elif fault == "missing":
        del pin["segment"]
    elif fault == "digest":
        pin["sha256"] = "00" * 32
    elif fault == "ref":
        pin["ref"] = inventories[1]["local"]["copies"][0]["ref"]
    elif fault == "conflict":
        add_tenant_backup(
            plan,
            tmp_path,
            ref="duplicate",
            change=lambda report: report["base"].update(key_version="9"),
        )
    result = evidence.reconcile(write(), lambda: now, dependency_manifest=True)
    assert result["status"] == evidence.UNVERIFIED
    assert "dependency_manifest" not in result


def denied_source():
    return 403, {"error": "denied"}


def tenant_drill(root, pin):
    report = json.loads((root / pin["inventory"]).read_bytes())
    rows = [[i] for i in range(14 if "segment" in report else 12)]
    probe = dict(voters=["data", "meta"], **evidence.tenant_restore.row_summary(rows))
    proof = dict(
        members={k: report[k]["sha256"] for k in ("base", "segment") if k in report},
        end_after=report["end"]["after"],
        before=evidence.tenant_restore.observe_rows(
            lambda: dict(data="a", meta="b"), lambda: iter(rows), denied_source
        ),
        after=evidence.tenant_restore.observe_rows(
            lambda: dict(data="c", meta="d"), lambda: iter(rows), denied_source
        ),
    )
    return {"local": {pin["ref"]: probe}}, proof


@pytest.mark.parametrize(
    "segment,fault",
    [
        (segment, fault)
        for segment in (False, True)
        for fault in (
            None,
            "online",
            "early",
            "read",
            "suppressed",
            "base",
            "inventory",
            "link",
        )
    ]
    + [(True, "segment")],
)
def test_tenant_drill_offline_archive(tmp_path, segment, fault):
    from contextlib import contextmanager

    pin = add_tenant_backup({"scopes": [{"id": "local"}]}, tmp_path, segment=segment)
    probes, proof = tenant_drill(tmp_path, pin)
    expected = probes["local"]["tenant"]
    root = tmp_path / "retained"
    detached = tmp_path / "offline"
    roster = {"data": "a", "meta": "b"}

    @contextmanager
    def offline():
        if fault != "online":
            root.rename(detached)
        try:
            yield
        except ValueError:
            if fault != "suppressed":
                raise
        finally:
            if detached.exists():
                detached.rename(root)
        if fault in ("base", "inventory", "segment"):
            (tmp_path / pin[fault]).write_bytes(b"changed")
        elif fault == "link":
            path = tmp_path / pin["base"]
            path.rename(tmp_path / "copy")
            path.symlink_to(tmp_path / "copy")
        elif fault is None:
            replace_identical(tmp_path / pin["base"])

    def restart():
        assert not root.exists()
        roster.update(data="c", meta="d")
        if fault == "early":
            detached.rename(root)

    def read():
        if roster["data"] == "c":
            assert not root.exists()
            if fault in ("read", "suppressed"):
                detached.rename(root)
        return ([i] for i in range(expected["row_count"]))

    def issue():
        return evidence.tenant_backups.drill(
            scope_id="local",
            inventory_sha256="12" * 32,
            base=tmp_path,
            pin=pin,
            expected=expected,
            restore=lambda: {k: proof[k] for k in ("members", "end_after")},
            processes=lambda: roster,
            probe_source=lambda tenant, table: denied_source(),
            read=read,
            restart=restart,
            archive_offline=offline,
        )

    if fault:
        with pytest.raises(ValueError):
            issue()
    else:
        assert issue()["tenant_restore"] == proof


@pytest.mark.parametrize("segment", [False, True])
@pytest.mark.parametrize(
    "fault",
    [
        None,
        "source",
        "cursor",
        "first_read",
        "after_read",
        "process",
        "during_read",
        "before_denial",
        "after_denial",
        "denied_rows",
        "changed_during_denial",
        "during_restart",
    ],
)
def test_controller_tenant_drill(backup_plan, tmp_path, monkeypatch, segment, fault):
    plan, _, _, report, _, publish, now = backup_plan
    pin = add_tenant_backup(plan, tmp_path, segment=segment)
    probes, proof = tenant_drill(tmp_path, pin)
    expected = probes["local"]["tenant"]
    sample = report["copies"][0]
    monkeypatch.setattr(
        evidence.tenant_backups, "audit_timestamp", lambda: sample["recovered_at"]
    )
    calls = []
    roster = {"data": "a", "meta": "b"}

    def restore():
        calls.append("restore")
        return dict(
            members=proof["members"],
            end_after=proof["end_after"] + int(fault == "cursor"),
        )

    def probe_source(tenant, table):
        assert (tenant, table) == ("private-id", "docs")
        phase = "after_denial" if "restart" in calls else "before_denial"
        if fault == phase:
            return 200, {"rows": []}
        if fault == "denied_rows":
            return 403, {"rows": [["private"]]}
        if fault == "changed_during_denial":
            roster["data"] = "replacement"
        return denied_source()

    def read():
        phase = "after_read" if "restart" in calls else "first_read"
        calls.append(phase)
        if fault == "during_read":
            replace_identical(tmp_path / pin["base"])
        for i in range(expected["row_count"]):
            yield [i + int(fault == phase)]

    def restart():
        calls.append("restart")
        if fault == "during_restart":
            replace_identical(tmp_path / pin["inventory"])
        if fault != "process":
            roster.update(data="c", meta="d")

    if fault == "source":
        (tmp_path / pin["base"]).write_bytes(b"changed")

    def run():
        return evidence.tenant_backups.drill(
            scope_id="local",
            inventory_sha256=sample["inventory_sha256"],
            base=tmp_path,
            pin=pin,
            expected=expected,
            restore=restore,
            processes=lambda: roster,
            probe_source=probe_source,
            read=read,
            restart=restart,
        )

    if fault:
        with pytest.raises(ValueError):
            run()
        if fault == "source":
            assert not calls
        if fault == "cursor":
            assert calls == ["restore"]
        if fault in ("first_read", "during_read"):
            assert calls == ["restore", "first_read"]
        return

    receipt = run()
    assert calls == ["restore", "first_read", "restart", "after_read"]
    assert receipt["tenant_restore"] == proof
    plan["backup_recovery"]["tenant_probes"] = probes
    report["copies"].append(receipt)
    result = evidence.reconcile(publish(), lambda: now, dependency_manifest=True)
    assert result["status"] != evidence.UNVERIFIED, result
    assert "dependency_manifest" in result


@pytest.mark.parametrize(
    "entries,change,valid",
    [
        (0, 0, True),
        (0, -1, False),
        (0, 1, False),
        (1, -128, True),
        (1, 128, True),
        (1, -129, False),
        (1, 129, False),
        (2, 129, True),
        (2, 257, False),
        (-1, 0, False),
    ],
)
def test_tenant_recovery_count_matches_log_capacity(entries, change, valid):
    chain = dict(
        members={"base": "ab" * 32, "segment": "cd" * 32},
        base_rows=300,
        base_after=7,
        end_after=7 + entries,
    )
    pin = dict(voters=["data"], row_count=300 + change, rows_sha256="11" * 32)
    if valid:
        evidence.tenant_restore.check_chain(chain, pin)
    else:
        with pytest.raises(ValueError):
            evidence.tenant_restore.check_chain(chain, pin)


def test_tenant_empty_recovery_requires_empty_commitment_and_matching_base():
    restore = evidence.tenant_restore
    members = {"base": "ab" * 32}
    chain = dict(members=members, base_rows=0, base_after=0, end_after=0)
    pin = dict(voters=["data"], row_count=0, rows_sha256=hashlib.sha256().hexdigest())
    proof = dict(
        members=members,
        end_after=0,
        before=restore.observe_rows(lambda: dict(data="a"), lambda: [], denied_source),
        after=restore.observe_rows(lambda: dict(data="b"), lambda: [], denied_source),
    )
    assert restore.verify_restore(proof, chain, pin)["row_count"] == 0
    with pytest.raises(ValueError):
        restore.verify_restore(proof, dict(chain, base_rows=1), pin)
    for change in (
        dict(row_count=False),
        dict(rows_sha256="ab" * 32),
        dict(voters=[]),
        dict(voters=["data", "data"]),
    ):
        with pytest.raises(ValueError):
            restore.validate_probe(dict(pin, **change))


def test_tenant_read_checks_processes_after_last_row():
    roster = dict(data="a")

    def rows():
        yield ["document"]
        roster["data"] = "b"

    with pytest.raises(ValueError, match="changed"):
        evidence.tenant_restore.observe_rows(lambda: roster, rows, denied_source)


@pytest.mark.parametrize("segment", [True, False])
def test_tenant_recovery_requires_exact_chain_receipt(backup_plan, tmp_path, segment):
    plan, _, _, report, _, publish, now = backup_plan
    pin = add_tenant_backup(plan, tmp_path, segment=segment)

    def check():
        return evidence.reconcile(publish(), lambda: now, dependency_manifest=True)

    assert check()["status"] == evidence.UNVERIFIED
    receipt = dict(report["copies"][0], source={"ref": "tenant"})
    del receipt["lite_scan"], receipt["lite_probe_sha256"]
    report["copies"].append(receipt)
    assert check()["status"] == evidence.UNVERIFIED
    receipt["sha256"] = pin["sha256"]
    assert check()["status"] == evidence.UNVERIFIED
    probes, proof = tenant_drill(tmp_path, pin)
    receipt["tenant_restore"] = proof
    assert check()["status"] == evidence.UNVERIFIED
    plan["backup_recovery"]["tenant_probes"] = probes
    for bad in (
        None,
        dict(proof, members={"base": "aa" * 32}),
        dict(proof, end_after=0),
        dict(proof, after=dict(proof["after"], processes={"data": "c"})),
        dict(proof, after=dict(proof["after"], processes={"data": "b", "meta": "a"})),
        dict(proof, before=dict(proof["before"], row_count=True)),
        dict(proof, before=dict(proof["before"], source_status=200)),
        dict(proof, after=dict(proof["after"], source_status=403.0)),
        dict(
            proof,
            after={k: v for k, v in proof["after"].items() if k != "source_status"},
        ),
        dict(
            proof,
            before=dict(proof["before"], rows_sha256="aa" * 32),
            after=dict(proof["after"], rows_sha256="aa" * 32),
        ),
    ):
        receipt["tenant_restore"] = bad
        blocked = check()
        assert blocked["status"] == evidence.UNVERIFIED
        assert "dependency_manifest" not in blocked
    receipt["tenant_restore"] = proof
    probes["local"]["other"] = probes["local"]["tenant"]
    assert check()["status"] == evidence.UNVERIFIED
    del probes["local"]["other"]
    result = check()
    assert result["status"] != evidence.UNVERIFIED
    local = next(
        s for s in result["dependency_manifest"]["scopes"] if s["id"] == "local"
    )
    resource = next(
        r for r in local["resources"] if r["resource"].get("ref") == "tenant"
    )
    assert resource["backup_recovery"]["method"] == "backup_recovery"
    assert resource["backup_recovery"]["tenant_restore"] == dict(
        row_count=14 if segment else 12,
        member_count=2 if segment else 1,
        restarted_processes=2,
        source_status=403,
    )


@pytest.mark.parametrize(
    "version,status",
    [
        ("42", evidence.DEPENDENCY),
        ("43", evidence.CLEAR),
        ("latest", evidence.UNVERIFIED),
    ],
)
def test_tenant_versioned_cloud_key(inventories, tmp_path, version, status):
    plan, reports, write, now = inventories
    family = reports["gcs"]["retiring_keys"][0]
    target = family + "/cryptoKeyVersions/42"
    plan["fleet_retiring_keys"].remove(family)
    plan["fleet_retiring_keys"].append(target)
    next(s for s in plan["scopes"] if s["id"] == "gcs")["retiring_keys"] = [target]
    reports["gcs"]["retiring_keys"] = [target]
    add_tenant_backup(
        plan,
        tmp_path,
        segment=False,
        change=lambda r: r["base"].update(key_reference=family, key_version=version),
    )
    result = evidence.reconcile(write(), lambda: now)
    key = next(k for k in result["fleet"]["keys"] if k["key"] == target)
    assert key["status"] == status


@pytest.mark.parametrize("field", ["base", "segment", "report", "inventory"])
def test_tenant_recheck_generation(inventories, tmp_path, monkeypatch, field):
    plan, reports, write, now = inventories
    plan["fleet_retiring_archive_ciphers"] = ["aes256-gcm"]
    reports["local"]["copies"][0].update(
        wrapping_key_id="previous", envelope_cipher="aes256-gcm"
    )
    pin = add_tenant_backup(plan, tmp_path)
    entry = next(scope for scope in plan["scopes"] if scope["id"] == "local")
    supplement = field in ("base", "segment")
    target = tmp_path / (pin if supplement else entry)[field]
    original = evidence.match_tenant_backups

    def changed(*args, **kwargs):
        monkeypatch.setattr(evidence, "match_tenant_backups", original)
        count = original(*args, **kwargs)
        replace_identical(target)
        return count

    monkeypatch.setattr(evidence, "match_tenant_backups", changed)
    result = evidence.reconcile(write(), lambda: now, dependency_manifest=True)
    assert result["status"] == evidence.UNVERIFIED
    assert "dependency_manifest" not in result
    scope = next(row for row in result["scopes"] if row["id"] == "local")
    assert scope["reason"] == "local evidence or tenant backup root changed"
    assert "tenant_backup_count" not in scope
    fleet = result["fleet"]
    assert "local" in fleet["unverified_scopes"]
    key = next(row for row in fleet["keys"] if row["key"] == "previous")
    # A replaced tenant input invalidates the chain. A replaced primary
    # report or inventory also invalidates the independent directory use.
    expected = [dict(scope_id="local", ref="generation", format="directory_key")]
    for row in (key, fleet["archive_ciphers"][0]):
        assert row["status"] == evidence.UNVERIFIED
        local = [d for d in row["dependencies"] if d["scope_id"] == "local"]
        assert local == (expected if supplement else [])


@pytest.mark.parametrize(
    "fault",
    [
        "unlisted",
        "nested",
        "unlisted_chain",
        "link",
        "symlink",
        "outside",
        "missing_root",
        "duplicate",
        "fifo",
        "late",
    ],
)
def test_tenant_roots_must_cover_retained_files(
    inventories, tmp_path, monkeypatch, fault
):
    plan, _, write, now = inventories
    pin = add_tenant_backup(plan, tmp_path, segment=False)
    root = tmp_path / "retained"
    scope = next(s for s in plan["scopes"] if s["id"] == "local")
    base = tmp_path / pin["base"]
    if fault == "unlisted":
        (root / ".pending").write_bytes(base.read_bytes())
    elif fault == "nested":
        (root / "other").mkdir()
        (root / "other" / "unknown").write_bytes(b"unlisted")
    elif fault == "unlisted_chain":
        scope["tenant_backups"].clear()
    elif fault == "link":
        os.link(base, tmp_path / "outside")
    elif fault == "symlink":
        base.rename(tmp_path / "outside")
        base.symlink_to(tmp_path / "outside")
    elif fault == "outside":
        pin["base"] = "outside"
        base.rename(tmp_path / "outside")
    elif fault == "missing_root":
        root.rename(tmp_path / "missing")
    elif fault == "duplicate":
        scope["tenant_backups"].append(dict(pin, ref="second"))
    elif fault == "fifo":
        os.mkfifo(root / "pending")
    elif fault == "late":
        match = evidence.match_tenant_backups

        def change(*args, **kwargs):
            count = match(*args, **kwargs)
            (root / "late").write_bytes(b"retained")
            return count

        monkeypatch.setattr(evidence, "match_tenant_backups", change)
    result = evidence.reconcile(write(), lambda: now, dependency_manifest=True)
    if fault == "late":
        assert (root / "late").is_file()
    assert result["status"] == evidence.UNVERIFIED
    assert "dependency_manifest" not in result
    assert all(k["status"] == evidence.UNVERIFIED for k in result["fleet"]["keys"])


@pytest.mark.parametrize(
    "roots",
    [None, [], ["retained", "retained"], ["retained", "retained/subdir"], ["../other"]],
)
def test_tenant_roots_require_disjoint_plan_pins(inventories, tmp_path, roots):
    plan, _, write, now = inventories
    add_tenant_backup(plan, tmp_path)
    scope = next(s for s in plan["scopes"] if s["id"] == "local")
    if roots is None:
        del scope["tenant_backup_roots"]
    else:
        scope["tenant_backup_roots"] = roots
    with pytest.raises(ValueError, match="tenant backup root"):
        evidence.reconcile(write(), lambda: now)


def test_tenant_roots_empty_after_retirement(inventories, tmp_path):
    plan, _, write, now = inventories
    scope = next(s for s in plan["scopes"] if s["id"] == "local")
    (tmp_path / "retained").mkdir()
    scope.update(tenant_backup_roots=["retained"], tenant_backups=[])
    result = evidence.reconcile(write(), lambda: now)
    assert result["status"] == evidence.CLEAR
    local = next(s for s in result["scopes"] if s["id"] == "local")
    assert local["tenant_backup_files"] == local["tenant_backup_count"] == 0
    assert local["tenant_backup_root_count"] == 1


def test_tenant_roots_shared_base_hashed_once(inventories, tmp_path, monkeypatch):
    plan, _, write, now = inventories
    first = add_tenant_backup(plan, tmp_path, segment=False)
    second = add_tenant_backup(plan, tmp_path, ref="second")
    # Keep reports with the ciphertext on a separate retained mount.
    other = tmp_path / "other"
    nested = other / "subdir"
    nested.mkdir(parents=True)
    scope = next(s for s in plan["scopes"] if s["id"] == "local")
    scope["tenant_backup_roots"].append("other")
    for field in ("segment", "inventory"):
        path = tmp_path / second[field]
        path.rename(nested / path.name)
        second[field] = "other/subdir/" + path.name
    (tmp_path / second["base"]).unlink()
    second["base"] = first["base"]
    reads = []
    verify = evidence.tenant_backups.read_verified

    def record(path, *args, **kwargs):
        reads.append(path)
        return verify(path, *args, **kwargs)

    monkeypatch.setattr(evidence.tenant_backups, "read_verified", record)
    result = evidence.reconcile(write(), lambda: now, dependency_manifest=True)
    assert result["status"] == evidence.DEPENDENCY
    local = next(s for s in result["scopes"] if s["id"] == "local")
    assert local["tenant_backup_files"] == 3
    assert local["tenant_backup_count"] == local["tenant_backup_root_count"] == 2
    assert reads.count(tmp_path / first["base"]) == 1


@pytest.mark.parametrize("provider", ["local", "s3"])
def test_scope_recomputes_archive_kms_family_without_fleet_index(retirement, provider):
    plan, reports, write, now = retirement
    family = "projects/my-project/locations/us/keyRings/r/cryptoKeys/archive"
    scope = next(s for s in plan["scopes"] if s["id"] == provider)
    scope["retiring_keys"] = [family]
    report = reports[provider]
    report.pop("retiring_key", None)
    report["retiring_keys"] = [family]
    copy = report["copies"][0]
    row, field = (
        (copy, "wrapping_key_id")
        if provider == "local"
        else (copy["managed_tables"][1], "field_wrapping_key_id")
    )
    row[field] = family + "/cryptoKeyVersions/7"
    assert evidence.reconcile(write(), lambda: now)["status"] == evidence.UNVERIFIED
    report["status"] = evidence.DEPENDENCY
    if provider == "local":
        copy["status"] = "requires_key"
    else:
        copy["required_retiring_keys"] = [family]
    assert evidence.reconcile(write(), lambda: now)["status"] == evidence.DEPENDENCY
    row[field] = row[field].replace("my-project", "12345")
    assert evidence.reconcile(write(), lambda: now)["status"] == evidence.UNVERIFIED


def bind_rolling_processes(plan, document):
    pin = plan["voter_recovery"]["rolling"]["cluster-1"]
    initial = pin["initial_processes"] = {v: f"old-{v}" for v in pin["order"]}
    processes = initial.copy()
    for row in document["voters"]:
        voter = row["voter"]
        row["restart"].update(
            before_process=initial[voter], after_process=f"new-{voter}"
        )
    bind_process_observations(document, processes)
    return pin


def bind_process_observations(document, processes):
    for row in document["voters"]:
        restart = row["restart"]
        restart["processes_before_sha256"] = canonical_json_sha256(processes)
        processes[row["voter"]] = restart["after_process"]
        restart["processes_after_sha256"] = canonical_json_sha256(processes)
    if document["final"]:
        document["final"]["cluster-1"]["processes"] = processes


@pytest.mark.parametrize(
    "fault",
    [
        "absent_pin",
        "empty_pin",
        "missing_pending",
        "duplicate_initial",
        "missing_before",
        "wrong_before",
        "unchanged",
        "other_initial",
        "duplicate_after",
        "missing_after",
        "empty_after",
        "missing_final",
        "changed_final",
        "extra_final",
    ],
)
def test_rolling_process_continuity(rolling_plan, fault):
    plan, _, document, reconcile = rolling_plan
    pin = bind_rolling_processes(plan, document)
    restart = document["voters"][0]["restart"]
    final = document["final"]["cluster-1"]
    if fault == "absent_pin":
        del pin["initial_processes"]
    elif fault == "empty_pin":
        pin["initial_processes"] = None
    elif fault == "missing_pending":
        del pin["initial_processes"]["3"]
    elif fault == "duplicate_initial":
        pin["initial_processes"]["3"] = "old-1"
    elif fault == "missing_before":
        del restart["before_process"]
    elif fault == "wrong_before":
        restart["before_process"] = "old-2"
    elif fault == "unchanged":
        restart["after_process"] = "old-1"
    elif fault == "other_initial":
        restart["after_process"] = "old-3"
    elif fault == "duplicate_after":
        restart["after_process"] = "new-2"
    elif fault == "missing_after":
        del restart["after_process"]
    elif fault == "empty_after":
        restart["after_process"] = " "
    elif fault == "missing_final":
        del final["processes"]
    elif fault == "changed_final":
        final["processes"]["2"] = "newer-2"
    elif fault == "extra_final":
        final["processes"]["4"] = "new-4"
    verdict = reconcile(dependency_manifest=True)
    assert verdict["status"] == evidence.UNVERIFIED
    assert "dependency_manifest" not in verdict
    if fault in ("missing_pending", "duplicate_initial", "empty_pin"):
        document.update(voters=[], final={})
    progress = reconcile(rotation_progress=True)
    assert progress["status"] == evidence.UNVERIFIED
    assert "clusters" not in progress


@pytest.mark.parametrize("missing", ["initial_processes", "keyrings", "both"])
@pytest.mark.parametrize("complete", [False, True])
def test_rolling_rejects_reduced_plan_even_with_matching_receipts(
    rolling_plan, missing, complete
):
    plan, _, document, reconcile = rolling_plan
    pin = plan["voter_recovery"]["rolling"]["cluster-1"]
    final = document["final"]["cluster-1"]
    del final["live_inputs"]
    if missing != "keyrings":
        del pin["initial_processes"]
        del final["processes"]
        for row in document["voters"]:
            del row["restart"]["before_process"]
            del row["restart"]["after_process"]
    if missing != "initial_processes":
        del pin["keyrings"]
    if not complete:
        document.update(voters=[], final={})
    result = reconcile(rotation_progress=not complete, dependency_manifest=complete)
    assert result["status"] == evidence.UNVERIFIED
    assert "clusters" not in result and "dependency_manifest" not in result


def test_rolling_process_resume_and_manifest(rolling_plan, tmp_path):
    plan, _, document, reconcile = rolling_plan
    bind_rolling_processes(plan, document)
    complete = deepcopy(document)
    document.update(voters=document["voters"][:1], final={})
    cut = reconcile(rotation_progress=True)
    step = cut["clusters"]["cluster-1"]
    assert step["expected_before_process"] == "old-2"
    assert step["expected_processes"] == {"1": "new-1", "2": "old-2", "3": "old-3"}
    checkpoint = tmp_path / "prior.json"
    checkpoint.write_text(json.dumps(cut))
    document.update(complete)
    assert (
        reconcile(rotation_progress=True, resume_from=checkpoint)["status"]
        == evidence.PROGRESS
    )
    output = reconcile(dependency_manifest=True)
    assert output["status"] == evidence.CLEAR
    proofs = [
        row["voter_recovery"]
        for scope in output["dependency_manifest"]["scopes"]
        for row in scope["resources"]
        if "voter_recovery" in row
    ]
    assert {(p["before_process"], p["after_process"]) for p in proofs} == {
        (f"old-{v}", f"new-{v}") for v in (1, 2, 3)
    }
    step["expected_before_process"] = "another"
    checkpoint.write_text(json.dumps(cut))
    with pytest.raises(ValueError, match="checkpoint"):
        reconcile(rotation_progress=True, resume_from=checkpoint)


@pytest.mark.skipif(
    not os.environ.get("ANTFLY_LIBRARY"), reason="requires configured embedded library"
)
@pytest.mark.parametrize("mixed", [False, True])
def test_managed_live_and_retained_fleet(inventories, tmp_path, mixed, monkeypatch):
    import secrets
    import managed_lifecycle

    af = pytest.importorskip("antfly_embedded")

    directory_ring = tmp_path / "root.json"
    with os.fdopen(
        os.open(directory_ring, os.O_CREAT | os.O_EXCL | os.O_WRONLY, 0o600), "w"
    ) as stream:
        json.dump(
            dict(
                active="current", keys=[dict(id="current", key=secrets.token_hex(32))]
            ),
            stream,
        )
    mount = dict(directory_owner="node", directory_keyring=directory_ring)

    def create(path):
        options = dict(
            database="main", issuer="hospital", auth_revision=7, catalog_epoch=4
        )
        secret = secrets.token_bytes(32)
        for role in ("field", "file"):
            keyring = path.parent / (role + ".json")
            with os.fdopen(
                os.open(keyring, os.O_CREAT | os.O_EXCL | os.O_WRONLY, 0o600), "w"
            ) as out:
                json.dump(
                    dict(
                        active="old",
                        keys=[
                            dict(id=i, key=secrets.token_hex(32))
                            for i in ["old", "next"]
                        ],
                    ),
                    out,
                )
            options[role + "_keyring"] = str(keyring)
        with af.open(path, storage=af.Storage.DIRECTORY, **mount) as db:
            db.configure_protected_tables(options, signing_secret=secret)
            db.create_table(
                "reports",
                dict(
                    storage_mode="protected_document",
                    managed_encryption=dict(
                        field="notes", read_role="r", write_role="w", decrypt_role="d"
                    ),
                ),
            )
            if mixed:
                db.create_table("public_docs", {})
            t = db.protected_table("reports")
            t.rewrap_key("file", "next", operator_secret=secret)
            return (
                options,
                secret,
                t.key_dependencies(operator_secret=secret, include_descriptors=True)[
                    "policy_id"
                ],
            )

    plan, reports, write, now = inventories
    path = tmp_path / "live"
    options, secret, policy = create(path)
    local = next(s for s in plan["scopes"] if s["id"] == "local")
    receipt = tmp_path / "live.json"

    options_path = tmp_path / "options.json"
    options_path.write_text(json.dumps(options))
    private = tmp_path / "operator"
    with os.fdopen(
        os.open(private, os.O_CREAT | os.O_EXCL | os.O_WRONLY, 0o600), "wb"
    ) as out:
        out.write(secret)

    common = [
        "--directory",
        str(path),
        "--directory-owner",
        "node",
        "--directory-keyring",
        str(directory_ring),
        "--options",
        str(options_path),
        "--operator-secret-file",
        str(private),
    ]
    retire = tmp_path / "retire.json"
    checkpoint = tmp_path / "retire.checkpoint"
    proof = ["--reclaimed", str(retire), str(checkpoint)]

    ordinary = ["--ordinary-table", "public_docs"] if mixed else []
    if mixed:
        with pytest.raises(ValueError, match="missing from catalog"):
            managed_lifecycle.run(
                [*common, "inspect", *ordinary, "--ordinary-table", "unknown"]
            )
        with pytest.raises(af.errors.AntflyError):
            managed_lifecycle.run([*common, "inspect", "--ordinary-table", "reports"])

    def publish(*evidence):
        doc = managed_lifecycle.run([*common, "inspect", *ordinary, *evidence])
        raw = json.dumps(doc).encode()
        receipt.write_bytes(raw)
        local["managed_directories"] = [
            dict(
                directory="live",
                receipt="live.json",
                sha256=hashlib.sha256(raw).hexdigest(),
                tables=dict(reports=policy),
            )
        ]
        if mixed:
            local["managed_directories"][0]["ordinary_tables"] = ["public_docs"]
        return doc

    doc = publish()

    def check():
        return evidence.reconcile(write(), lambda: now, dependency_manifest=True)

    assert check()["status"] == evidence.UNVERIFIED
    inventory_path = tmp_path / local["inventory"]
    inventory = json.loads(inventory_path.read_bytes())
    sha = hashlib.sha256((path / "directory.key").read_bytes()).hexdigest()
    inventory["copies"][0].update(path="live/directory.key", sha256=sha)
    raw = json.dumps(inventory).encode()
    inventory_path.write_bytes(raw)
    local["inventory_sha256"] = reports["local"]["inventory_sha256"] = hashlib.sha256(
        raw
    ).hexdigest()
    reports["local"]["copies"][0]["expected_sha256"] = sha
    if mixed:
        assert check()["status"] == evidence.UNVERIFIED
        (envelope,) = list((path / "embedded/tables").glob("*/directory.key"))
        digest = hashlib.sha256(envelope.read_bytes()).hexdigest()
        inventory["copies"].append(
            dict(
                inventory["copies"][0],
                ref="ordinary",
                path=str(envelope.relative_to(tmp_path)),
                owner="ordinary",
                sha256=digest,
            )
        )
        reports["local"]["copies"].append(
            dict(
                reports["local"]["copies"][0],
                ref="ordinary",
                object_id="ab" * 16,
                expected_sha256=digest,
            )
        )
        raw = json.dumps(inventory).encode()
        inventory_path.write_bytes(raw)
        local["inventory_sha256"] = reports["local"]["inventory_sha256"] = (
            hashlib.sha256(raw).hexdigest()
        )
        pin = local["managed_directories"][0]
        del pin["ordinary_tables"]
        assert check()["status"] == evidence.UNVERIFIED
        pin["ordinary_tables"] = ["public_docs"]
    result = check()
    assert result["status"] == evidence.DEPENDENCY, result["scopes"]
    old = next(k for k in result["fleet"]["keys"] if k["key"] == "old")
    assert {
        d["state"]
        for d in old["dependencies"]
        if d.get("format") == "managed_directory"
    } == {"active", "retired"}
    resources = {
        item["resource"]["state"]: item
        for item in manifest_scopes(result)["local"]["resources"]
        if item["resource"].get("format") == "managed_directory"
    }
    assert resources.keys() == {"active", "retired"}
    original = doc["tables"]["reports"]["retired"][0]
    assert resources["active"]["resource"]["file_id"] == original["file_id"]
    active = resources["active"]["resource"]
    retired = resources["retired"]["resource"]
    assert retired["file_envelope_sha256"] == original["envelope_sha256"]
    assert active["file_envelope_sha256"] != retired["file_envelope_sha256"]
    assert active["field_envelope_sha256"] == retired["field_envelope_sha256"]
    for state, item in resources.items():
        envelopes = {c["role"]: c["envelope"] for c in item["components"]}
        assert envelopes["file"]["key_reference"] == (
            "old" if state == "retired" else "next"
        )
        assert envelopes["field"]["key_reference"] == "old"
        assert all(e["recovery"] == "cold_reopen_and_read" for e in envelopes.values())
    # An independent pin on a receipt cannot repair an incomplete pair or
    # make a successor wrapper describe the predecessor it replaced.
    pinned = local["managed_directories"][0]
    saved_receipt = receipt.read_bytes()
    for fault in ("omit", "substitute", "cipher", "field", "digest", "missing_digest"):
        changed = deepcopy(doc)
        prior = changed["tables"]["reports"]["retired"][0]
        if fault == "omit":
            del prior["key_dependencies"]
        elif fault == "substitute":
            prior["key_dependencies"] = changed["tables"]["reports"]["active"][
                "key_dependencies"
            ]
        elif fault == "digest":
            prior["key_dependencies"]["file_envelope_sha256"] = active[
                "file_envelope_sha256"
            ]
        elif fault == "missing_digest":
            del prior["key_dependencies"]["field_envelope_sha256"]
        elif fault == "cipher":
            prior["field_value_cipher"] = "unknown"
        else:
            prior["key_dependencies"]["field"]["member"] = "ee" * 32
        raw = json.dumps(changed).encode()
        receipt.write_bytes(raw)
        pinned["sha256"] = hashlib.sha256(raw).hexdigest()
        assert check()["status"] == evidence.UNVERIFIED
    receipt.write_bytes(saved_receipt)
    pinned["sha256"] = hashlib.sha256(saved_receipt).hexdigest()
    digest = original["envelope_sha256"]
    with af.open(path, storage=af.Storage.DIRECTORY, **mount) as db:
        db.configure_protected_tables(options, signing_secret=secret)
        table = db.protected_table("reports")
        table.rewrap_key("field", "next", operator_secret=secret)
    retire.write_text(
        json.dumps(
            dict(
                operation="retire",
                table="reports",
                expected_file_id=doc["tables"]["reports"]["active"]["file_id"],
                version=None,
                envelope_sha256=digest,
            )
        )
    )
    step = [*common, "advance", "--plan", str(retire), "--checkpoint", str(checkpoint)]
    assert managed_lifecycle.run(step)["phase"] == "verified"
    verified = checkpoint.read_bytes()
    with pytest.raises(ValueError, match="missing completed retirement"):
        publish(*proof)
    lifecycle = managed_lifecycle.lifecycle
    save = lifecycle._save

    def change_plan(*args):
        result = save(*args)
        if args[2]["phase"] == "reclaiming":
            retire.write_bytes(retire.read_bytes() + b" ")
        return result

    with monkeypatch.context() as fault:
        fault.setattr(lifecycle, "_save", change_plan)
        with pytest.raises(ValueError, match="managed authority changed"):
            managed_lifecycle.run([*step, "--reclaim"])
    # The approved predecessor must still be readable after an interrupted intent.
    assert publish()["tables"]["reports"]["retired"][0]["envelope_sha256"] == digest
    completed = managed_lifecycle.run([*step, "--reclaim"])
    assert completed["phase"] == "complete"
    assert check()["status"] == evidence.UNVERIFIED
    with pytest.raises(ValueError, match="predecessor"):
        publish()
    saved = checkpoint.read_bytes()
    checkpoint.write_bytes(verified)
    with pytest.raises(ValueError, match="missing completed retirement"):
        publish(*proof)
    checkpoint.write_bytes(saved)
    with pytest.raises(ValueError, match="duplicate reclaim"):
        publish(*proof, *proof)
    collect = managed_lifecycle.managed._collect

    def replace_receipt(*args):
        result = collect(*args)
        replacement = tmp_path / "replaced"
        replacement.write_bytes(saved)
        replacement.chmod(0o600)
        replacement.replace(checkpoint)
        return result

    with monkeypatch.context() as fault:
        fault.setattr(managed_lifecycle.managed, "_collect", replace_receipt)
        with pytest.raises(ValueError, match="reclaim evidence changed"):
            publish(*proof)
    restored = publish(*proof)
    assert "key_dependencies" not in restored["tables"]["reports"]["retired"][0]
    assert (
        restored["tables"]["reports"]["retired"][0]["reclaim_plan_sha256"]
        == completed["plan_sha256"]
    )
    result = check()
    assert result["status"] == evidence.CLEAR, result["scopes"]
    # Re-pinning a coherent document cannot substitute a different table's
    # completed reclaim, or turn an unrelated generation into its successor.
    saved_receipt = receipt.read_bytes()
    for fault in (
        "other_table",
        "version",
        "envelope",
        "unknown_successor",
        "no_successor",
        "cancelled_successor",
    ):
        replaced = deepcopy(restored)
        prior = replaced["tables"]["reports"]["retired"][0]
        approval = json.loads(retire.read_text())
        if fault == "other_table":
            approval["table"] = "unrelated"
        elif fault == "version":
            approval["version"] = "ff" * 16
        elif fault == "envelope":
            approval["envelope_sha256"] = "ff" * 32
        elif fault == "no_successor":
            del prior["reclaim_successor_file_id"]
        else:
            approval["expected_file_id"] = prior["reclaim_successor_file_id"] = (
                "ff" * 16
            )
            if fault == "cancelled_successor":
                replaced["tables"]["reports"]["retired"].append(
                    {
                        "file_id": "ff" * 16,
                        "version": "ff" * 16,
                        "role": "cancelled",
                        "presence": "missing",
                        "reclaim_plan_sha256": None,
                        "envelope_sha256": None,
                    }
                )
        prior["reclaim_plan_sha256"] = canonical_json_sha256(approval)
        data = json.dumps(replaced).encode()
        receipt.write_bytes(data)
        local["managed_directories"][0]["sha256"] = hashlib.sha256(data).hexdigest()
        rejected = check()
        assert rejected["status"] == evidence.UNVERIFIED, fault
        assert "dependency_manifest" not in rejected
    receipt.write_bytes(saved_receipt)
    local["managed_directories"][0]["sha256"] = hashlib.sha256(
        saved_receipt
    ).hexdigest()
    assert check()["status"] == evidence.CLEAR
    # A later rekey moves the successor into signed retirement history.
    # The older reclaim is still bound to that file, not today's active ID.
    with af.open(path, storage=af.Storage.DIRECTORY, **mount) as db:
        db.configure_protected_tables(options, signing_secret=secret)
        table = db.protected_table("reports")
        next_file = table.rekey_field(
            secrets.token_hex(16),
            active["file_id"],
            file_key_id="next",
            field_key_id="next",
            operator_secret=secret,
        )
        assert next_file["complete"] and next_file["file_id"] != active["file_id"]
    after = publish(*proof)["tables"]["reports"]
    missing, successor = after["retired"]
    assert (
        missing["reclaim_successor_file_id"]
        == successor["file_id"]
        == active["file_id"]
    )
    assert after["active"]["file_id"] == next_file["file_id"]
    assert check()["status"] == evidence.CLEAR
    (path / "embedded/tables/900.aflite").write_bytes(b"untracked")
    assert check()["status"] == evidence.UNVERIFIED
    with pytest.raises(ValueError, match="coverage"):
        publish(*proof)


def _placement_heartbeats(stage, applied):
    from recovery.replica_roster import voter_set_fingerprint

    group = stage["groups"]["17"]
    placement = stage["placement"]
    raft = placement["backend"] == "raft"
    fingerprint = list(voter_set_fingerprint(list(map(int, group["voters"]))))
    return {
        "17": {
            voter: dict(
                group_id=17,
                relocation_generation=placement["generations"]["17"].get(voter),
                local_voter=True,
                voter_set_known=True,
                voter_set_fingerprint=fingerprint,
                joint_consensus=False,
                transition_pending=False,
                voter_count=len(group["voters"]),
                raft_applied_index=applied if raft else 0,
                raft_membership_index=applied if raft else 0,
                **({} if raft else dict(raft_term=0, local_leader=False)),
            )
            for voter in group["voters"]
        }
    }


def _checkpoint(index, app=7, prefix=b"h"):
    from blake3 import blake3
    import struct

    payload = b"QPC4" + struct.pack("<QQQ", 17, app, index) + prefix * 32
    return (payload + blake3(payload).digest()).hex()


def _add_placement_reports(pin, document, *, base_index=0):
    stages = {pin["membership_sha256"]: pin}
    stages.update(
        {
            stage["membership_sha256"]: stage
            for stage in pin.get("membership_transitions", [])
        }
    )
    for row in document["voters"]:
        restart = row["restart"]
        stage = stages.get(restart["membership_sha256"], pin)
        if "outgoing" in stage["groups"]["17"]:
            sample = restart["transition"]["committed_placements"]
        else:
            sample = _placement_heartbeats(stage, 5 if stage is pin else 25)
        restart["placement_before"] = deepcopy(sample)
        restart["placement_after"] = deepcopy(sample)
        during = deepcopy(sample)
        during["17"].pop(row["voter"], None)
        restart["placement_during"] = during
        if stage["placement"]["backend"] == "quepaxa":
            cut = base_index + 10 * int(row["voter"])
            restart["data_checkpoints"] = {
                phase: {
                    node: {"17": _checkpoint(cut + offset)}
                    for node in restart["placement_" + phase]["17"]
                }
                for phase, offset in (("before", 0), ("during", 1), ("after", 1))
            }
            document["final"]["cluster-1"]["data_checkpoints"] = deepcopy(
                restart["data_checkpoints"]["after"]
            )
        if (
            "outgoing" in stage["groups"]["17"]
            and stage["placement"]["backend"] == "raft"
        ):
            for record in during["17"].values():
                record["applied_index"] = 15
            for record in restart["placement_after"]["17"].values():
                record["applied_index"] = 15
    document["final"]["cluster-1"]["placement_reports"] = deepcopy(sample)


def _configure_handoff(voter_plan, rolling_plan, backend, placements, between_restarts):
    plan, _, document, _ = rolling_plan
    pin = bind_rolling_processes(plan, document)
    order = pin["order"]
    pin["keyrings"] = {v: ["new"] for v in order}
    original = dict(voters=order[:3], quorum=2)
    incoming = dict(voters=order[1:], quorum=2)

    def bind_placement(stage):
        group = stage["groups"]["17"]
        current = set(group["voters"]) | set(
            group.get("outgoing", {}).get("voters", [])
        )
        stage["placement"] = dict(
            backend=backend, generations={"17": {v: int(v) for v in current}}
        )
        stage["membership_sha256"] = canonical_json_sha256(
            ["catalog-placements-v1", "cluster-1", stage["groups"], stage["placement"]]
        )
        return stage["membership_sha256"]

    if backend is None:
        pin["groups"]["shard"] = original
    else:
        _bind_live_owners(
            voter_plan,
            {
                f"live-{v}": (
                    f"antfly/data-raft/wal/v1/{int(v):032x}/17/{v}"
                    if backend == "raft"
                    else f"quepaxa-wal/{'61' * 32}/7/17/1/{v}"
                )
                for v in order
            },
        )
        pin.update(
            membership_format="catalog-groups-v1",
            groups={"17": original},
            nonvoting=[order[-1]],
        )
        pin["membership_sha256"] = canonical_json_sha256(["cluster-1", pin["groups"]])
    if placements:
        pin["membership_format"] = "catalog-placements-v1"
        bind_placement(pin)
    previous = pin["membership_sha256"]
    stages = pin["membership_transitions"] = []
    processes = pin["initial_processes"].copy()
    voters = document["voters"]

    def live_inputs():
        return {
            row["voter"]: dict(stores=deepcopy(row["stores"]), available_keys=["new"])
            for row in voters
        }

    voters[0]["restart"]["membership_sha256"] = previous
    for i, shard in enumerate([dict(incoming, outgoing=original), incoming], 1):
        if backend is None:
            groups = dict(pin["groups"], shard=shard)
            target = f"{i:02x}" * 32
        else:
            groups = {"17": shard}
            target = canonical_json_sha256(["cluster-1", groups])
        stages.append(dict(after_restarts=i, membership_sha256=target, groups=groups))
        if placements:
            target = bind_placement(stages[-1])
        if backend is not None and i == 2:
            stages[-1]["nonvoting"] = [order[0]]
        processes[order[i - 1]] = voters[i - 1]["restart"]["after_process"]
        voters[i]["restart"].update(
            membership_sha256=target,
            transition=dict(
                from_membership_sha256=previous,
                membership_sha256=target,
                verified_at=(
                    evidence.timestamp(voters[i]["restart"]["started_at"])
                    - timedelta(seconds=1)
                ).strftime("%Y-%m-%dT%H:%M:%SZ"),
                ready=order,
                local_reads=order,
                processes=processes.copy(),
                live_inputs=live_inputs(),
            ),
        )
        if placements:
            voters[i]["restart"]["transition"]["committed_placements"] = {
                "17": {
                    v: dict(
                        backend=backend,
                        generation=int(v),
                        voters=order[1:] if backend == "raft" else order[1:][::-1],
                        outgoing=order[:3] if i == 1 else [],
                        **(
                            dict(membership_index=i * 10, applied_index=i * 10 + int(v))
                            if backend == "raft"
                            else {}
                        ),
                    )
                    for v in (order if i == 1 else order[1:])
                }
            }
        previous = target
    voters[-1]["restart"]["membership_sha256"] = previous
    first = voters[1]["restart"]["transition"]
    if between_restarts:
        stages[1]["after_restarts"] = 1
        last = voters[2]["restart"].pop("transition")
        last.update(
            verified_at=first["verified_at"], processes=first["processes"].copy()
        )
        first["verified_at"] = (
            evidence.timestamp(last["verified_at"]) - timedelta(seconds=1)
        ).strftime("%Y-%m-%dT%H:%M:%SZ")
        voters[1]["restart"].update(
            membership_sha256=previous, transition=[first, last]
        )
    final = document["final"]
    final["cluster-1"].update(
        live_inputs=live_inputs(),
        membership_sha256=previous,
        verified_at=(
            evidence.timestamp(voters[-1]["recovered_at"]) + timedelta(seconds=1)
        ).strftime("%Y-%m-%dT%H:%M:%SZ"),
    )
    if placements:
        _add_placement_reports(pin, document)
    return pin, first


@pytest.mark.parametrize("voter_plan", [4], indirect=True)
@pytest.mark.parametrize(
    "backend,placements",
    [
        (None, False),
        ("raft", False),
        ("quepaxa", False),
        ("raft", True),
        ("quepaxa", True),
    ],
)
@pytest.mark.parametrize("between_restarts", [False, True])
def test_membership_handoff_keeps_departing_replica_in_manifest(
    voter_plan, rolling_plan, tmp_path, backend, placements, between_restarts
):
    plan, _, document, reconcile = rolling_plan
    pin, first = _configure_handoff(
        voter_plan, rolling_plan, backend, placements, between_restarts
    )
    voters, final = document["voters"], document["final"]
    stages = pin["membership_transitions"]
    order = pin["order"]
    previous = stages[-1]["membership_sha256"]
    document.update(voters=voters[:1], final={})
    checkpoint = tmp_path / "progress.json"
    if placements:
        # Even a later cut is validated before the first restart decision.
        for stage in stages:
            generation = stage["placement"]["generations"]["17"]
            generation["2"] += 1
            assert reconcile(rotation_progress=True)["status"] == evidence.UNVERIFIED
            generation["2"] -= 1
    cut = reconcile(rotation_progress=True)
    assert cut["clusters"]["cluster-1"]["next_check"] == "membership_transition"
    assert cut["clusters"]["cluster-1"]["expected_processes"] == first["processes"]
    checkpoint.write_text(json.dumps(cut))
    for i in (1,) if between_restarts else (1, 2):
        proof = voters[i]["restart"]["transition"]
        document["pending_transitions"] = {"cluster-1": deepcopy(proof)}
        if placements:
            pending = document["pending_transitions"]["cluster-1"]
            for entry in pending if between_restarts else [pending]:
                reports = entry["committed_placements"]["17"]
                voter = next(iter(reports))
                row = reports.pop(voter)
                assert (
                    reconcile(rotation_progress=True)["status"] == evidence.UNVERIFIED
                )
                reports[voter] = row
                for field, changed in (
                    ("backend", "raft" if backend == "quepaxa" else "quepaxa"),
                    ("generation", True),
                    ("voters", order[:3]),
                    ("outgoing", [] if row["outgoing"] else order[:3]),
                ):
                    reports[voter] = {**row, field: changed}
                    assert (
                        reconcile(rotation_progress=True)["status"]
                        == evidence.UNVERIFIED
                    )
                reports[voter] = row
                if backend == "raft":
                    for change in (
                        {"membership_index": True},
                        {"membership_index": row["membership_index"] - 1},
                        {"applied_index": row["membership_index"] - 1},
                        {"voters": list(reversed(row["voters"]))},
                    ):
                        reports[voter] = {**row, **change}
                        assert (
                            reconcile(rotation_progress=True)["status"]
                            == evidence.UNVERIFIED
                        )
                    reports[voter] = {
                        k: v for k, v in row.items() if k != "applied_index"
                    }
                    assert (
                        reconcile(rotation_progress=True)["status"]
                        == evidence.UNVERIFIED
                    )
                    reports[voter] = row
                    if not row["outgoing"]:
                        # Voter 1 was still in joint consensus at index 11.
                        # The stable configuration must come after that cut.
                        for report in reports.values():
                            report["membership_index"] = 11
                        assert (
                            reconcile(rotation_progress=True)["status"]
                            == evidence.UNVERIFIED
                        )
                        for report in reports.values():
                            report["membership_index"] = 20
        approved = reconcile(rotation_progress=True, resume_from=checkpoint)
        step = approved["clusters"]["cluster-1"]
        assert step["next_check"] == "before_restart"
        assert step["voter"] == order[i]
        checkpoint.write_text(json.dumps(approved))
        del document["pending_transitions"]
        document.update(voters=voters[: i + 1])
        # An otherwise valid handoff cannot replace the one checked before stopping.
        observation = proof[0] if between_restarts else proof
        observation["ready"] = list(reversed(order))
        with pytest.raises(ValueError, match="history"):
            reconcile(rotation_progress=True, resume_from=checkpoint)
        observation["ready"] = order
        cut = reconcile(rotation_progress=True, resume_from=checkpoint)
        checkpoint.write_text(json.dumps(cut))
    document.update(voters=voters, final=final)
    completed = reconcile(rotation_progress=True, resume_from=checkpoint)
    assert completed["clusters"]["cluster-1"]["next_check"] == "verify_retirement"
    assert (
        completed["clusters"]["cluster-1"]["expected_processes"]
        == (final["cluster-1"]["processes"])
    )
    if placements and backend == "raft":
        # Retirement revalidates the history even without a resume checkpoint.
        joint = first["committed_placements"]["17"]["1"]
        joint["applied_index"] = 20
        assert reconcile(dependency_manifest=True)["status"] == evidence.UNVERIFIED
        joint["applied_index"] = 11
    result = reconcile(dependency_manifest=True)
    assert result["status"] == evidence.CLEAR
    rows = manifest_scopes(result)["local"]["resources"]
    proofs = {
        row["voter_recovery"]["voter"]: row["voter_recovery"]
        for row in rows
        if "voter_recovery" in row
    }
    assert set(proofs) == set(order)
    assert proofs["1"]["restart_membership_sha256"] == pin["membership_sha256"]
    if between_restarts:
        assert "restart_membership_sha256" not in proofs["2"]
    else:
        assert (
            proofs["2"]["restart_membership_sha256"] == stages[0]["membership_sha256"]
        )
    assert {
        voter: row["transition_sha256"]
        for voter, row in proofs.items()
        if "transition_sha256" in row
    } == completed["clusters"]["cluster-1"]["transition_sha256"]
    assert all(p["membership_sha256"] == previous for p in proofs.values())
    pending = first["live_inputs"]["4"]["stores"]["live-4"]
    original = pending["envelope_sha256"]
    pending["envelope_sha256"] = "ff" * 32
    document.update(voters=voters[:2], final={})
    assert reconcile(rotation_progress=True)["status"] == evidence.UNVERIFIED
    pending["envelope_sha256"] = original
    document.update(voters=voters, final=final)
    first["local_reads"] = order[1:]
    assert reconcile()["status"] == evidence.UNVERIFIED


@pytest.mark.parametrize(
    "table",
    ["table-db", "table-db.restore-stage-1-a", "table-db/frozen-archive-" + "ab" * 32],
)
def test_fleet_requires_each_secondary_generation(
    retirement, tmp_path, table, monkeypatch
):
    import collect_vector_inventory as collector
    from recovery.encrypted_indexes import (
        verify_graph_inventory,
        verify_text_inventory,
        verify_vector_inventory,
    )
    from recovery.index_controls import SecondaryInventory
    from recovery.retained_inventory import directory_envelope_members

    root = tmp_path / "replica"
    primary = root / table
    retained = primary / ".repair-shadow-12-0"
    vector_block = "vector-blocks/block-1-0.afvb"
    payloads = (
        "indexes/body/segments/1.seg",
        "indexes/links/forward/runs/1.tbl",
        "indexes/links/reverse/runs/1.tbl",
        vector_block,
    )
    paths = set()
    for generation in primary, retained:
        for member in payloads:
            path = generation / member
            path.parent.mkdir(parents=True)
            contents = str(path.relative_to(primary)).encode()
            path.write_bytes(contents)
            paths.add(str(path))
            if path.suffix == ".tbl":
                store = path.parent.parent
                digest = hashlib.sha256(contents).digest()
                marker, manifest = store / "wal.protection", store / "manifest.bin"
                marker.write_bytes(digest * 2)
                manifest.write_bytes(b"AFDMCK04" + digest * 2)
                paths.update((str(marker), str(manifest)))
    (primary / "directory.key").write_bytes(b"wrapped key")
    binary, ring = tmp_path / "cli", tmp_path / "ring"
    binary.touch()
    ring.touch()
    # The active vector control covers only its own directory. The retained
    # block has the same generation and shard but no live control reference.
    control = primary / "vector-blocks/CURRENT"
    control.write_bytes(b"current")
    paths.add(str(control))
    block = dict(shard=0, logical_bytes=42, admission_checksum=19)
    checkpoint = dict(
        active_extent=dict(generation=2, committed_bytes=0),
        sealed_extents=[],
        segments=[dict(generation=1, **block)],
    )

    def probe(_binary, _primary, _owner, _ring, item, command):
        assert command == "index-control" and item["path"] == str(control)
        return dict(checkpoint, sha256=collector.file_sha256(control).hex())

    monkeypatch.setattr(collector, "_probe", probe)
    document = collector.collect(binary, primary, "node", ring)
    copies = document["copies"]
    assert {row["path"] for row in copies[1:]} == paths
    for row in copies:
        if row.get("kind") == "exact_vector_block":
            live = row["path"] == str(primary / vector_block)
            assert ("control_ref" in row) == live
    verify_vector_inventory([primary], copies)
    verify_text_inventory([primary], copies, "body")
    verify_graph_inventory([primary], copies)

    # Simulate verified native receipts. The collector, mounted comparison
    # and detached retirement review all use their production code.
    plan, reports, write, now = retirement
    local = next(s for s in plan["scopes"] if s["id"] == "local")
    plan.update(
        version=3, fleet_retiring_keys=["old"], scopes=[local], require_audit_pins=True
    )
    report = reports["local"]
    local["inventory"] = "local.inventory.json"
    results = {}
    for row in copies:
        receipt = dict(
            ref=row["ref"],
            format=row["format"],
            status="verified_other_key",
            wrapping_key_id="current",
            object_id="dd" * 16,
            expected_sha256=row["sha256"],
        )
        identity = ("kind", "index_name", "envelope_sha256", "lsm_scope", "control_ref")
        receipt.update({field: row[field] for field in identity if field in row})
        if row["format"] == "directory_index_control":
            receipt.update(checkpoint)
        if row["format"] == "directory_index_artifact":
            receipt.update(artifact_id=row["artifact_id"], index_cipher="aes256-gcm")
            if row["kind"] == "exact_vector_block":
                receipt.update(block)
        if row["format"] == "directory_manifest_artifact":
            receipt.update(
                manifest_id=0,
                sequence=0,
                manifest_cipher_counts={"aes256-gcm": int(row["kind"] == "sealed")},
            )
        results[row["ref"]] = receipt

    def check_mounted():
        mounted = SecondaryInventory()
        for item in copies:
            mounted.register(tmp_path, item, results[item["ref"]])
        mounted.verify(directory_envelope_members(root)[2])

    def reconcile():
        raw = json.dumps(document).encode()
        (tmp_path / local["inventory"]).write_bytes(raw)
        local["inventory_sha256"] = report["inventory_sha256"] = hashlib.sha256(
            raw
        ).hexdigest()
        report["copies"] = list(results.values())
        write()
        local["report_sha256"] = hashlib.sha256(
            (tmp_path / local["report"]).read_bytes()
        ).hexdigest()
        detached = root.rename(tmp_path / "detached")
        try:
            return evidence.reconcile(write(), lambda: now, dependency_manifest=True)
        finally:
            detached.rename(root)

    check_mounted()
    (coverage,) = report["directory_envelope_coverage"]
    coverage["secondary_index_sha256"] = evidence.secondary_commitment(
        root, tmp_path, copies, results
    )
    result = reconcile()
    assert result["status"] == evidence.CLEAR, result
    resources = manifest_scopes(result)["local"]["resources"]
    assert {entry["resource"]["ref"]: entry["sha256"] for entry in resources} == {
        row["ref"]: row["sha256"] for row in copies
    }
    assert all(
        [part["key_reference"] for part in entry["components"]] == ["current"]
        for entry in resources
    )

    # The live file with the same logical ID cannot stand in for a
    # retained payload omitted from both the inventory and its audit.
    for member in payloads:
        path = retained / member
        missing = next(row for row in copies if row["path"] == str(path))
        copies.remove(missing)
        receipt = results.pop(missing["ref"])
        mounted_error = "missing or duplicated index member"
        if missing["kind"] == "text_segment":
            with pytest.raises(ValueError, match="missing text segment"):
                verify_text_inventory([primary], copies, "body")
        elif missing["kind"] == "exact_vector_block":
            mounted_error = "missing vector member in physical primary scope"
            with pytest.raises(ValueError, match="missing vector member"):
                verify_vector_inventory([primary], copies)
        else:
            with pytest.raises(ValueError, match="missing retained graph"):
                verify_graph_inventory([primary], copies)
        with pytest.raises(ValueError, match=mounted_error):
            check_mounted()
        result = reconcile()
        assert result["status"] == evidence.UNVERIFIED
        assert result["scopes"][0]["reason"] == (
            "secondary index coverage differs from inventory"
        )
        assert "dependency_manifest" not in result
        copies.append(missing)
        results[missing["ref"]] = receipt
    assert reconcile()["status"] == evidence.CLEAR


def test_empty_table_index_scan_requires_pinned_fleet_report(inventories, tmp_path):
    from pathlib import Path

    plan, reports, write, now = inventories
    report = reports["local"]
    scope = next(s for s in plan["scopes"] if s["id"] == "local")
    inventory_path = tmp_path / scope["inventory"]
    doc = json.loads(inventory_path.read_bytes())
    (primary,) = doc["copies"]
    primary.update(path="replica/table-db/directory.key", secondary_index_version=6)
    raw = json.dumps(doc).encode()
    inventory_path.write_bytes(raw)
    scope["inventory_sha256"] = report["inventory_sha256"] = hashlib.sha256(
        raw
    ).hexdigest()
    (coverage,) = report["directory_envelope_coverage"]
    coverage["secondary_index_sha256"] = evidence.secondary_commitment(
        Path(coverage["path"]), tmp_path, doc["copies"], {}
    )

    def check(expected):
        result = evidence.reconcile(write(), lambda: now, dependency_manifest=True)
        assert result["status"] == expected, result
        assert ("dependency_manifest" in result) == (expected == evidence.CLEAR)

    check(evidence.UNVERIFIED)
    plan["require_audit_pins"] = True
    write()
    for entry in plan["scopes"]:
        entry["report_sha256"] = hashlib.sha256(
            (tmp_path / entry["report"]).read_bytes()
        ).hexdigest()
    check(evidence.CLEAR)
    del coverage["secondary_index_sha256"]
    write()
    scope["report_sha256"] = hashlib.sha256(
        (tmp_path / scope["report"]).read_bytes()
    ).hexdigest()
    check(evidence.UNVERIFIED)


def _bind_live_owners(voter_plan, owners):
    plan, reports, receipts, path, _, _ = voter_plan
    scope = next(s for s in plan["scopes"] if s["id"] == "local")
    inventory = path.parent / scope["inventory"]
    documents = json.loads(inventory.read_bytes())
    for item in documents["copies"]:
        if item["ref"] in owners:
            item["owner"] = owners[item["ref"]]
    inventory.write_text(json.dumps(documents))
    digest = hashlib.sha256(inventory.read_bytes()).hexdigest()
    scope["inventory_sha256"] = reports["local"]["inventory_sha256"] = digest
    for row in receipts:
        row["inventory_sha256"] = digest


@pytest.mark.parametrize("backend", ["raft", "quepaxa"])
@pytest.mark.parametrize(
    "fault", ["none", "wrong_group", "missing_owner", "extra_group"]
)
def test_catalog_membership_reconciles_audited_groups(
    voter_plan, rolling_plan, backend, fault
):
    plan, _, document, reconcile = rolling_plan
    cluster = "cluster-1"
    pin = plan["voter_recovery"]["rolling"][cluster]
    pin["membership_format"] = "catalog-groups-v1"
    group = pin["groups"].pop("group-1")
    pin["groups"]["17"] = group
    if fault == "extra_group":
        pin["groups"]["18"] = deepcopy(group)
    membership = canonical_json_sha256([cluster, pin["groups"]])
    pin["membership_sha256"] = membership
    document["final"][cluster]["membership_sha256"] = membership
    owners = {}
    for row in document["voters"]:
        row["restart"]["membership_sha256"] = membership
        voter = row["voter"]
        if voter == "3" and fault == "missing_owner":
            continue
        group_id = 18 if voter == "3" and fault == "wrong_group" else 17
        owners[f"live-{voter}"] = (
            f"antfly/data-raft/wal/v1/{int(voter):032x}/{group_id}/{voter}"
            if backend == "raft"
            else f"quepaxa-wal/{'61' * 32}/0/{group_id}/1/{voter}"
        )
    _bind_live_owners(voter_plan, owners)
    result = reconcile(dependency_manifest=True)
    assert result["status"] == (
        evidence.CLEAR if fault == "none" else evidence.UNVERIFIED
    )
    assert ("dependency_manifest" in result) == (fault == "none")
    document.update(voters=[], final={})
    result = reconcile(rotation_progress=True)
    assert result["status"] == (
        evidence.PROGRESS if fault == "none" else evidence.UNVERIFIED
    )
    assert ("clusters" in result) == (fault == "none")


@pytest.mark.parametrize("backend", ["raft", "quepaxa", "catalog", "agent"])
def test_fleet_pins_consensus_owners_before_first_restart(
    voter_plan, rolling_plan, backend
):
    from recovery.quepaxa import catalog_targets

    def owner(node):
        if backend == "raft":
            return f"antfly/data-raft/wal/v1/{node:032x}/17/{node}"
        if backend == "catalog":
            return catalog_targets(node, "61" * 32)[0].owner
        if backend == "agent":
            return f"quepaxa-metadata/{'61' * 32}/10/{2**63 + 2}/3/{node}"
        return f"quepaxa-wal/{'61' * 32}/0/17/1/{node}"

    _, _, document, reconcile = rolling_plan
    if backend == "catalog":
        _pair_catalog_voter(voter_plan, None)
        document["final"]["cluster-1"]["live_inputs"]["1"]["stores"] = deepcopy(
            document["voters"][0]["stores"]
        )
    else:
        _bind_live_owners(voter_plan, {f"live-{n}": owner(n) for n in (1, 2, 3)})
    initial = reconcile()
    if backend == "catalog":
        # A single paired catalog store cannot establish a rolling roster.
        assert initial["status"] == evidence.UNVERIFIED
        assert (
            "rolling QuePaxa catalog requires its audited voter set"
            in initial["fleet"]["voter_recovery"]["reason"]
        )
    else:
        assert initial["status"] == evidence.CLEAR
    # Every digest, receipt and key agrees. The approved identity must still
    # match the consensus node, even on a voter whose restart is pending.
    _bind_live_owners(
        voter_plan, {"live-1" if backend == "catalog" else "live-3": owner(4)}
    )
    changed = reconcile()
    assert changed["status"] == evidence.UNVERIFIED
    assert "differs from planned voter" in changed["fleet"]["voter_recovery"]["reason"]
    document["voters"] = []
    document["final"] = {}
    result = reconcile(rotation_progress=True)
    assert result["status"] == evidence.UNVERIFIED
    assert "clusters" not in result


@pytest.mark.parametrize("node", [None, True, 0, 2, 4, 2**64, 1])
def test_named_voter_requires_unique_planned_node(voter_plan, node):
    plan, _, receipts, _, publish, now = voter_plan
    member = plan["voter_recovery"]["roster"][0]
    member["voter"] = receipts[0]["voter"] = "store-west"
    if node is not None:
        member["node_id"] = node
    _bind_live_owners(
        voter_plan, {"live-1": f"antfly/data-raft/wal/v1/{'ef' * 16}/17/1"}
    )
    result = evidence.reconcile(publish(), lambda: now, dependency_manifest=True)
    expected = (
        evidence.CLEAR if type(node) is int and node == 1 else evidence.UNVERIFIED
    )
    assert result["status"] == expected
    if expected == evidence.CLEAR:
        rows = manifest_scopes(result)["local"]["resources"]
        live = {
            r["resource"]["ref"]: r["voter_recovery"]
            for r in rows
            if "voter_recovery" in r
        }
        assert live["live-1"]["node_id"] == 1
        assert live["live-1"]["voter"] == "store-west"
        assert "node_id" not in live["live-2"]
    else:
        assert "dependency_manifest" not in result


@pytest.mark.parametrize(
    "application,epoch,other_catalog,accepted",
    [
        (10, 1, False, True),
        (10, 2, False, True),
        (10, 3, False, False),
        (11, 1, False, False),
        (0, 1, False, False),
        (11, 3, True, True),
    ],
)
def test_fleet_matches_retained_wal_to_live_lineage(
    voter_plan, application, epoch, other_catalog, accepted
):
    plan, _, _, _, publish, now = voter_plan
    catalog = "61" * 32
    _bind_live_owners(
        voter_plan,
        {f"live-{n}": f"quepaxa-wal/{catalog}/10/17/2/{n}" for n in (1, 2, 3)},
    )
    if other_catalog:
        catalog = "62" * 32
    _add_offline_scope(
        voter_plan, owner=f"quepaxa-wal/{catalog}/{application}/17/{epoch}/4"
    )
    plan["voter_recovery"]["retained_directories"]["offline"] = ["live-1"]
    result = evidence.reconcile(publish(), lambda: now, dependency_manifest=True)
    assert result["status"] == (evidence.CLEAR if accepted else evidence.UNVERIFIED), (
        result
    )
    if not accepted:
        assert "dependency_manifest" not in result


@pytest.mark.parametrize(
    "change",
    ["incarnation", "application", "overflow", "zero_epoch", "version", "alias"],
)
def test_fleet_refuses_inconsistent_live_owners(voter_plan, change):
    plan, _, _, _, publish, now = voter_plan
    prefix = f"quepaxa-wal/{'61' * 32}"
    other = {
        "incarnation": f"quepaxa-wal/{'62' * 32}/10/17/1/2",
        "application": f"{prefix}/11/17/1/2",
        "overflow": f"{prefix}/{2**64}/17/1/2",
        "zero_epoch": f"{prefix}/10/17/0/2",
        "version": f"antfly/data-raft/wal/v2/{'ef' * 16}/17/2",
        "alias": f"{prefix}/10/17/1/2",
    }[change]
    if change == "alias":
        plan["voter_recovery"]["roster"][1]["node_id"] = 5
    _bind_live_owners(voter_plan, {"live-1": f"{prefix}/10/17/1/1", "live-2": other})
    assert evidence.reconcile(publish(), lambda: now)["status"] == evidence.UNVERIFIED


@pytest.mark.parametrize("fault", ["none", "epoch", "duplicate", "catalog_app"])
def test_live_group_owners_preserve_agent_incarnations(fault):
    from recovery.quepaxa import CATALOG_GROUP, catalog_targets
    from recovery.replica_roster import LiveReplicaOwners

    owners = LiveReplicaOwners()
    member = {"cluster": "production", "voter": "4"}
    for target in catalog_targets(4, "61" * 32):
        owners.record(member, target.owner)
    group = CATALOG_GROUP + 1
    agent = f"{'62' * 32}/10/{group}/3/4"
    owners.record(member, f"quepaxa-wal/{agent}")
    if fault == "none":
        owners.record(member, f"quepaxa-metadata/{agent}")
        return
    conflicting = {
        "epoch": f"quepaxa-metadata/{'62' * 32}/10/{group}/2/4",
        "duplicate": f"quepaxa-wal/{agent}",
        "catalog_app": f"quepaxa-wal/{'61' * 32}/10/{CATALOG_GROUP}/1/4",
    }
    with pytest.raises(ValueError):
        owners.record(member, conflicting[fault])


@pytest.mark.parametrize(
    "wal",
    [
        "group-17/node-4/branch/../raft-log/state-wal",
        "group-17/node-4/raft-log/state-wal",
        "group-17/node-4/wal",
        "group-17/node-4-quepaxa-epoch-3/quepaxa-wal-" + "a" * 32 + "/wal",
        "cohort-rotation/rotation-3/raft-log/state-wal",
    ],
)
def test_retained_wal_location_requires_coverage_with_opaque_owner(voter_plan, wal):
    plan, _, _, path, publish, now = voter_plan
    scope = next(s for s in plan["scopes"] if s["id"] == "local")
    inventory = path.parent / scope["inventory"]
    documents = json.loads(inventory.read_bytes())
    detached = documents["copies"][0]
    assert detached["ref"] == "generation"
    # An opaque historical key by itself is valid. At a replica WAL
    # location the same observation cannot cover the retained disk.
    assert evidence.reconcile(publish(), lambda: now)["status"] == evidence.CLEAR
    detached["path"] = str(path.parent / "removed" / wal / "directory.key")
    inventory.write_text(json.dumps(documents))
    _bind_live_owners(voter_plan, {})
    report = evidence.reconcile(publish(), lambda: now, dependency_manifest=True)
    assert report["status"] == evidence.UNVERIFIED
    assert report["fleet"]["voter_recovery"]["status"] == evidence.UNVERIFIED
    assert "dependency_manifest" not in report
    assert all(row["status"] == evidence.UNVERIFIED for row in report["fleet"]["keys"])


@pytest.mark.parametrize("fault", ["separate", "same_disk", "cloud", "copy"])
def test_quepaxa_sibling_walks_bind_physical_mounts(
    voter_plan, directory_walk_plan, tmp_path, fault
):
    plan, reports, publish, now = directory_walk_plan
    local = next(s for s in plan["scopes"] if s["id"] == "local")
    inventory = tmp_path / local["inventory"]
    docs = json.loads(inventory.read_bytes())
    item = docs["copies"][0]
    owner = f"quepaxa-wal/{'61' * 32}/7/17"
    item.update(path="removed/group-17/node-4/wal/directory.key", owner=owner + "/1/4")
    inventory.write_text(json.dumps(docs))
    _bind_live_owners(voter_plan, {})
    disk = tmp_path / ("removed" if fault == "same_disk" else "mirror")
    other = disk / "group-17/node-4-quepaxa-epoch-2"
    offline = _add_offline_scope(voter_plan, str(other / "wal"), owner + "/2/4")
    archive = next(s for s in plan["scopes"] if s["id"] == "offline")
    archive["scope"]["directory_envelope_roots"] = [str(other)]
    offline["directory_envelope_coverage"][0].update(
        path=str(other),
        quepaxa_siblings_sha256=canonical_json_sha256(
            {other.name + "/wal/directory.key": ["aa" * 32, None, None]}
        ),
    )
    voter = (tmp_path / item["path"]).parents[1]
    local["scope"]["directory_envelope_roots"].append(str(voter))
    reports["local"]["directory_envelope_coverage"].append(
        dict(
            path=str(voter),
            status="verified",
            envelope_count=1,
            quepaxa_siblings_sha256=canonical_json_sha256(
                {"node-4/wal/directory.key": [item["sha256"], None, None]}
            ),
        )
    )
    if fault == "copy":
        offline["copies"][0]["quepaxa_siblings_sha256"] = "aa" * 32
    if fault == "cloud":
        reports["ebs"]["directory_envelope_coverage"] = offline[
            "directory_envelope_coverage"
        ]
    plan["require_audit_pins"] = True
    for entry in plan["scopes"]:
        entry["report_sha256"] = hashlib.sha256(
            json.dumps(reports[entry["id"]]).encode()
        ).hexdigest()
    result = evidence.reconcile(publish(), lambda: now, dependency_manifest=True)
    if fault == "separate":
        assert result["status"] == evidence.CLEAR, result
    else:
        assert result["status"] == evidence.UNVERIFIED, result
        assert "dependency_manifest" not in result
        assert (
            set(result["fleet"]["unverified_scopes"])
            == (
                {
                    "cloud": {"ebs"},
                    "copy": {"offline"},
                    "same_disk": {"local", "offline"},
                }[fault]
            )
        )


@pytest.mark.parametrize("agent_group", [None, 42])
def test_retained_quepaxa_catalog_needs_transfer_coverage(voter_plan, agent_group):
    from recovery.quepaxa import catalog_targets

    plan, reports, _, path, publish, now = voter_plan
    scope = next(s for s in plan["scopes"] if s["id"] == "local")
    inventory = path.parent / scope["inventory"]
    documents = json.loads(inventory.read_bytes())
    item = documents["copies"][0]
    assert item["ref"] == "generation"
    disk = path.parent / "removed"
    wal, _ = catalog_targets(4, "61" * 32, agent_group=agent_group)
    item.update(owner=wal.owner, path=str(disk / wal.path / "directory.key"))
    inventory.write_text(json.dumps(documents))
    _bind_live_owners(voter_plan, {})

    roots = scope["scope"]["directory_envelope_roots"]
    roots.append(str(disk))
    coverage = dict(path=str(disk), status="verified", envelope_count=1)
    reports["local"]["directory_envelope_coverage"].append(coverage)
    assert evidence.reconcile(publish(), lambda: now)["status"] == evidence.CLEAR
    roots[-1] = coverage["path"] = str(disk / wal.path)
    result = evidence.reconcile(publish(), lambda: now, dependency_manifest=True)
    assert result["status"] == evidence.UNVERIFIED, result
    assert "dependency_manifest" not in result


@pytest.mark.parametrize("backend", ["raft", "quepaxa", "catalog_wal", "catalog_apply"])
def test_retained_voter_disk_needs_independent_directory_coverage(voter_plan, backend):
    from recovery.replica_directories import raft_catalog_stores

    plan, reports, receipts, path, publish, now = voter_plan
    scope = next(s for s in plan["scopes"] if s["id"] == "local")
    inventory = path.parent / scope["inventory"]
    documents = json.loads(inventory.read_bytes())
    item = documents["copies"][0]
    assert item["ref"] == "generation"
    disk = path.parent / "removed" / "group-17" / "node-4"
    if backend.startswith("catalog_"):
        disk = path.parent / "removed"
        target = raft_catalog_stores(4)[backend.removeprefix("catalog_")]
        item["owner"] = target.owner
        item["path"] = str(disk / target.path / "directory.key")
    elif backend == "raft":
        item["owner"] = f"antfly/data-raft/wal/v1/{'ac' * 16}/17/4"
        item["path"] = str(disk / "raft-log/state-wal/directory.key")
    else:
        item["owner"] = f"quepaxa-wal/{'61' * 32}/7/17/1/4"
        item["path"] = str(disk / "wal/directory.key")
    inventory.write_text(json.dumps(documents))
    _bind_live_owners(voter_plan, {})
    assert evidence.reconcile(publish(), lambda: now)["status"] == evidence.UNVERIFIED
    scope["scope"]["directory_envelope_roots"].append(str(disk))
    coverage = dict(path=str(disk), status="verified", envelope_count=1)
    reports["local"]["directory_envelope_coverage"].append(coverage)
    if backend == "quepaxa":
        # A WAL-only walk cannot cover snapshot packages beside the WAL.
        roots = scope["scope"]["directory_envelope_roots"]
        roots[-1] = coverage["path"] = str(disk / "wal")
        assert (
            evidence.reconcile(publish(), lambda: now)["status"] == evidence.UNVERIFIED
        )
        roots[-1] = coverage["path"] = str(disk)
        # A narrow walk now needs a pinned sibling claim. A full group
        # walk still works with older receipts that cover the same evidence.
        assert (
            evidence.reconcile(publish(), lambda: now)["status"] == evidence.UNVERIFIED
        )
        coverage["quepaxa_siblings_sha256"] = canonical_json_sha256(
            {"node-4/wal/directory.key": [item["sha256"], None, None]}
        )
        assert (
            evidence.reconcile(publish(), lambda: now)["status"] == evidence.UNVERIFIED
        )

        plan["require_audit_pins"] = True

        def pin():
            for entry in plan["scopes"]:
                entry["report_sha256"] = hashlib.sha256(
                    json.dumps(reports[entry["id"]]).encode()
                ).hexdigest()
            return evidence.reconcile(publish(), lambda: now)["status"]

        assert pin() == evidence.CLEAR
        coverage["quepaxa_siblings_sha256"] = "aa" * 32
        assert pin() == evidence.UNVERIFIED
        roots[-1] = coverage["path"] = str(disk.parent)
        assert pin() == evidence.UNVERIFIED
        del coverage["quepaxa_siblings_sha256"]
        assert pin() == evidence.CLEAR
        return
    if backend in ("raft", "catalog_wal"):
        assert (
            evidence.reconcile(publish(), lambda: now)["status"] == evidence.UNVERIFIED
        )
        coverage["raft_snapshot_refs"] = []
    assert evidence.reconcile(publish(), lambda: now)["status"] == evidence.CLEAR


@pytest.mark.parametrize("backend", ["raft", "quepaxa"])
@pytest.mark.parametrize(
    "change",
    [
        "valid",
        "primary",
        "journal",
        "other_backend",
        "staged",
        "swap_disk",
        "apply_group",
        "session",
        "missing_journal",
        "envelope_only",
        "misbound_journal",
        "root_pin",
        "wal_path",
        "wal_backend_path",
        "wal_opaque_owner",
        "retained_wal",
        "retained_session",
        "retained_apply_root",
        "retained_group_apply",
        "retained_table_pair",
        "retained_group",
        "live_frozen",
        "archive_ok",
        "archive_wrong_owner",
        "archive_primary_only",
        "journal_primary_only",
        "table_primary_only",
        "indexed_apply",
        "live_staged_wal",
        "wal_as_apply_owner",
        "wal_as_session_owner",
        "live_generation",
    ],
)
def test_fleet_binds_voter_data_directories(voter_plan, backend, change):
    from pathlib import Path
    from recovery.evidence import table_owners
    from recovery.quepaxa import Shard, data_directories

    plan, reports, receipts, path, publish, now = voter_plan
    scope = next(s for s in plan["scopes"] if s["id"] == "local")
    inventory = path.parent / scope["inventory"]
    documents = json.loads(inventory.read_bytes())
    root = "af" * 16
    group = 17
    shard = Shard(group, 9)
    directories = {
        item.path: item.owner for item in data_directories(1, "61" * 32, root, [shard])
    }
    if backend == "raft":
        del directories["group-17/node-1/wal"]
        directories["group-17/node-1/raft-log/state-wal"] = (
            f"antfly/data-raft/wal/v1/{root}/17/1"
        )
    primary = "group-17/table-db"
    journal = primary + "/change_journal"
    directories[primary], directories[journal] = table_owners(backend, root, group)
    if change == "primary":
        directories[primary] = table_owners(backend, "ef" * 16, group)[0]
    elif change == "journal":
        directories[journal] = table_owners(backend, root, 18)[1]
    elif change == "other_backend":
        other = "raft" if backend == "quepaxa" else "quepaxa"
        directories[primary], directories[journal] = table_owners(other, root, group)
    elif change == "session":
        directories["api-transaction-sessions"] = "antfly/data-sessions/v1/" + "da" * 16
    elif change == "apply_group":
        directories["data-apply-groups/group-17"] = (
            f"antfly/data-raft/apply/v1/{root}/group-18"
        )
    elif change == "missing_journal":
        del directories[journal]

    # The operator and plan agree on the reduced live set. A current
    # sibling of the live group cannot be declared a retired copy.
    archived = {
        "retained_wal": {
            name for name in directories if name.startswith("group-17/node-1/")
        },
        "retained_session": {"api-transaction-sessions"},
        "retained_apply_root": {"data-apply-store"},
        "retained_group_apply": {"data-apply-groups/group-17"},
        "retained_table_pair": {primary, journal},
        "retained_group": {primary, journal, "data-apply-groups/group-17"},
    }.get(change, set())
    if change == "wal_as_apply_owner":
        directories["data-apply-groups/group-17"] = (
            f"antfly/data-raft/wal/v1/{root}/18/1"
        )
    if change == "wal_as_session_owner":
        directories["api-transaction-sessions"] = f"quepaxa-wal/{'61' * 32}/9/18/1/1"
    if change == "live_generation":
        directories[
            f"{primary}.frozen-import-{'ac' * 32}.generation-images/{'ab' * 32}"
        ] = "historical"
    if change in ("archive_ok", "archive_wrong_owner", "archive_primary_only"):
        archive = f"{primary}/frozen-archive-{'ac' * 32}"
        directories[archive] = table_owners(
            backend, root, group, frozen=change != "archive_wrong_owner"
        )[0]
        archived.add(archive)
    if change == "live_frozen":
        directories[f"{primary}/frozen-archive-{'ac' * 32}"] = "historical"

    member = plan["voter_recovery"]["roster"][0]
    member["data_root_id"] = root if change != "root_pin" else "ad" * 16
    report = reports["local"]
    coverage = report["directory_envelope_coverage"][0]
    if backend == "raft":
        coverage["raft_snapshot_refs"] = []
    for i, name in enumerate(sorted(directories, reverse=True), start=10):
        owner = directories[name]
        if change == "staged":
            name = name.replace("table-db", "table-db.restore-stage-a-b")
        if change == "wal_path":
            name = name.replace("node-1", "node-2")
        if name.startswith("group-17/node-1/"):
            if change == "wal_backend_path":
                name = "group-17/node-1/" + (
                    "wal" if backend == "raft" else "raft-log/state-wal"
                )
            if change == "wal_opaque_owner":
                owner = "opaque"
            if change == "live_staged_wal":
                name += ".restore-stage-1-b"
        folder = 2 if change == "swap_disk" and name == journal else 1
        indexed = name.startswith(primary)
        if (
            (change == "archive_primary_only" and name in archived)
            or (change == "journal_primary_only" and name == journal)
            or (change == "table_primary_only" and name == primary)
            or (change == "indexed_apply" and name == "data-apply-store")
        ):
            indexed = not indexed
        ref, digest, store = f"disk-{i}", f"{i:02x}" * 32, f"{i:02x}" * 16
        documents["copies"].append(
            dict(
                ref=ref,
                format="directory_key",
                owner=owner,
                sha256=digest,
                path=f"replica/{folder}/{name}/directory.key",
            )
        )
        report["copies"].append(
            dict(
                ref=ref,
                format="directory_key",
                expected_sha256=digest,
                object_id=store,
                wrapping_key_id="new",
                status="verified_other_key",
                index_format="graph" if indexed else "primary",
                required_wal_cipher="aes256-gcm",
            )
        )
        coverage["envelope_count"] += 1
        if name == primary or name.endswith("table-db.restore-stage-a-b"):
            documents["copies"][-1]["secondary_index_version"] = 6
        if name.endswith("/change_journal"):
            import struct

            envelope = documents["copies"][-1]["path"]
            for filename, kind, data in (
                ("wal/index", "wal_current", struct.pack("<16xQQ36x", 1, 0)),
                ("manifest.bin", "sealed", b"AFDMCK03" + bytes(80)),
                ("wal.protection", "wal_protection", bytes(64)),
            ):
                shared = dict(
                    ref=f"journal-{kind}",
                    format="directory_manifest_artifact",
                    kind=kind,
                    manifest_id=0,
                    sequence=0,
                    envelope_sha256=digest,
                )
                checksum = hashlib.sha256(data).hexdigest()
                documents["copies"].append(
                    dict(
                        shared,
                        path=str(Path(envelope).parent / filename),
                        owner=owner,
                        envelope=envelope,
                        sha256=checksum,
                    )
                )
                row = dict(
                    shared,
                    expected_sha256=checksum,
                    object_id=store,
                    wrapping_key_id="new",
                    status="verified_other_key",
                    manifest_cipher_counts={"aes256-gcm": int(kind == "sealed")},
                )
                if kind == "wal_current":
                    row["wal_control_hex"] = data.hex()
                report["copies"].append(row)
        if name in archived:
            plan["voter_recovery"]["retained_directories"]["local"].append(ref)
            continue
        member["stores"][ref] = "new"
        receipts[0]["stores"][ref] = dict(
            store_id=store, envelope_sha256=digest, wrapping_key_id="new"
        )
    inventory.write_text(json.dumps(documents))
    _bind_live_owners(voter_plan, {})

    coverage["secondary_index_sha256"] = evidence.secondary_commitment(
        Path(coverage["path"]),
        path.parent,
        documents["copies"],
        {row["ref"]: row for row in report["copies"]},
    )
    if change == "envelope_only":
        # Re-pin the reduced inventory and matching report. Every directory
        # envelope still has its own voter read, but the journal evidence is gone.
        for document in (documents, report):
            document["copies"] = [
                row
                for row in document["copies"]
                if not row["ref"].startswith("journal-")
            ]
        inventory.write_text(json.dumps(documents))
        _bind_live_owners(voter_plan, {})
    elif change == "misbound_journal":
        control = next(
            row for row in report["copies"] if row["ref"] == "journal-wal_current"
        )
        control["object_id"] = "ff" * 16
    plan["require_audit_pins"] = True
    publish()
    for entry in plan["scopes"]:
        entry["report_sha256"] = hashlib.sha256(
            (path.parent / entry["report"]).read_bytes()
        ).hexdigest()
    result = evidence.reconcile(publish(), lambda: now, dependency_manifest=True)
    if change == "archive_ok":
        assert result["status"] == evidence.CLEAR, result["fleet"]["voter_recovery"]
    elif change == "valid":
        assert result["status"] == evidence.CLEAR, result["fleet"]["voter_recovery"]
        resources = manifest_scopes(result)["local"]["resources"]
        stores = [r for r in resources if r["resource"]["ref"].startswith("disk-")]
        assert len(stores) == len(directories)
        assert all(r["voter_recovery"]["node_id"] == 1 for r in stores)
        assert (
            sum(r["directory_policy"]["index_format"] == "graph" for r in stores) == 2
        )
    else:
        assert result["status"] == evidence.UNVERIFIED
        assert "dependency_manifest" not in result


@pytest.mark.parametrize("fault", ["duplicate_root", "epoch"])
def test_fleet_rejects_inconsistent_physical_roster(voter_plan, fault):
    _, _, _, _, publish, now = voter_plan
    if fault == "epoch":
        owners = {f"live-{n}": f"quepaxa-wal/{'61' * 32}/9/17/{n}/{n}" for n in (1, 2)}
    else:
        owners = {
            f"live-{n}": f"antfly/data-raft/wal/v1/{'ef' * 16}/17/{n}" for n in (1, 2)
        }
    _bind_live_owners(voter_plan, owners)
    assert evidence.reconcile(publish(), lambda: now)["status"] == evidence.UNVERIFIED


@pytest.mark.parametrize("backend", ["raft", "quepaxa"])
def test_table_only_recovery_needs_independent_root_id(backend):
    from recovery.evidence import table_owners
    from recovery.replica_roster import LiveReplicaOwners

    root = "a1" * 16
    primary, journal = table_owners(backend, root, 7)
    paths = {
        "journal": "group-7/table-db/change_journal/directory.key",
        "table": "group-7/table-db/directory.key",
    }
    owners = {"journal": journal, "table": primary}
    voter = dict(cluster="one", voter="5", stores={"journal": "key", "table": "key"})
    with pytest.raises(ValueError, match="incomplete live table"):
        LiveReplicaOwners().bind_member(voter, paths, owners)
    with pytest.raises(ValueError, match="owners differ"):
        LiveReplicaOwners().bind_member(
            dict(voter, data_root_id="ab" * 16), paths, owners
        )
    voter["data_root_id"] = root
    assert LiveReplicaOwners().bind_member(voter, paths, owners) == {
        "journal": 5,
        "table": 5,
    }


@pytest.mark.parametrize("value", [None, True, 1, "", "00" * 16, "AB" * 16, "a" * 31])
def test_planned_root_must_be_a_canonical_incarnation(voter_plan, value):
    plan, _, _, _, publish, now = voter_plan
    plan["voter_recovery"]["roster"][0]["data_root_id"] = value
    assert evidence.reconcile(publish(), lambda: now)["status"] == evidence.UNVERIFIED


@pytest.mark.parametrize("backend", ["raft", "quepaxa"])
@pytest.mark.parametrize("same_scope", [True, False])
def test_disjoint_groups_cannot_share_one_live_replica_root(backend, same_scope):
    from pathlib import Path

    from recovery.replica_roster import LiveReplicaOwners

    def bind(roster, node, base):
        group = 10 + node
        if backend == "raft":
            suffix = "raft-log/state-wal"
            owner = f"antfly/data-raft/wal/v1/{node:032x}/{group}/{node}"
        else:
            suffix = "wal"
            owner = f"quepaxa-wal/{'61' * 32}/7/{group}/1/{node}"
        ref = f"wal-{node}"
        member = dict(
            voter=str(node),
            cluster="one",
            scope_id="local" if same_scope else f"scope-{node}",
            stores={ref: "key"},
        )
        path = f"group-{group}/node-{node}/{suffix}/directory.key"
        roster.bind_member(member, {ref: path}, {ref: owner}, base)

    roster = LiveReplicaOwners()
    bind(roster, 1, Path("disk"))
    bind(roster, 2, Path("separate"))
    roster = LiveReplicaOwners()
    bind(roster, 1, Path("disk"))
    with pytest.raises(ValueError, match="replica directory claimed"):
        bind(roster, 2, Path("disk"))


@pytest.mark.parametrize("table_first", [False, True])
def test_bind_live_group_backend_across_wal_and_table_only_voters(table_first):
    from recovery.evidence import table_owners
    from recovery.replica_roster import LiveReplicaOwners

    root = "a1" * 16
    primary, journal = table_owners("quepaxa", root, 7)
    paths = {
        "journal": "group-7/table-db/change_journal/directory.key",
        "table": "group-7/table-db/directory.key",
        "wal": "group-7/node-6/raft-log/state-wal/directory.key",
    }
    owners = {
        "journal": journal,
        "table": primary,
        "wal": f"antfly/data-raft/wal/v1/{'b2' * 16}/7/6",
    }
    table = dict(
        cluster="one",
        voter="5",
        data_root_id=root,
        stores={"journal": "k", "table": "k"},
    )
    wal = dict(cluster="one", voter="6", stores={"wal": "k"})
    # A WAL-only voter must have a separate disk from the table-only
    # voter. On a single disk both stores belong to one live member.
    with pytest.raises(ValueError, match="live voter directory missing"):
        LiveReplicaOwners().bind_member(wal, paths, owners)
    paths["wal"] = "other-disk/" + paths["wal"]
    first, second = (table, wal) if table_first else (wal, table)
    roster = LiveReplicaOwners()
    roster.bind_member(first, paths, owners)
    with pytest.raises(ValueError, match="mixed consensus backends"):
        roster.bind_member(second, paths, owners)
    roster.bind_member(dict(second, cluster="two"), paths, owners)


@pytest.mark.parametrize("backend", ["raft", "quepaxa"])
@pytest.mark.parametrize(
    "sibling",
    [
        "api-transaction-sessions",
        "data-apply-store",
        "data-apply-groups/group-7",
        "group-7/table-db",
        "group-7/table-db/change_journal",
    ],
)
def test_live_voter_coverage_includes_other_local_scopes(tmp_path, backend, sibling):
    from recovery.replica_roster import LiveReplicaOwners

    disk = tmp_path / "disk"
    member = dict(cluster="one", scope_id="voters", voter="5", stores={"ref": "new"})
    if backend == "raft":
        wal = "group-7/node-5/raft-log/state-wal"
        owner = f"antfly/data-raft/wal/v1/{'a1' * 16}/7/5"
    else:
        wal = "group-7/node-5/wal"
        owner = f"quepaxa-wal/{'61' * 32}/7/7/1/5"
    paths = {"ref": f"{wal}/directory.key"}
    for detached in (False, True):
        roster = LiveReplicaOwners()
        # References are local to each scope. Identical labels cannot
        # transfer a cold-reopen receipt between independent inventories.
        directory = "backup" if detached else "disk"
        roster.index_scope(
            "history",
            {"ref": f"{directory}/{sibling}/directory.key"},
            tmp_path,
            {"ref": "old"},
        )
        roster.index_scope("voters", paths, disk, {"ref": owner})
        if detached:
            assert roster.bind_member(member, paths, {"ref": owner}, disk) == {"ref": 5}
        else:
            with pytest.raises(ValueError, match="live voter directory missing"):
                roster.bind_member(member, paths, {"ref": owner}, disk)


@pytest.mark.parametrize("backend", ["raft", "quepaxa"])
@pytest.mark.parametrize(
    "relative,frozen,journal",
    [
        ("table-db.restore-stage-a-b", False, False),
        ("table-db.restore-stage-a-b/change_journal", False, True),
        ("table-db/change_journal.restore-stage-1-a", False, True),
        (f"table-db.frozen-import-{'ab' * 32}", True, False),
        (
            f"table-db.frozen-import-{'ab' * 32}.restore-stage-1-a/change_journal",
            True,
            True,
        ),
        (
            f"table-db.frozen-import-{'ab' * 32}.generation-images/{'cd' * 32}",
            True,
            False,
        ),
        (f"table-db/frozen-archive-{'cd' * 32}", True, False),
    ],
)
def test_retained_table_in_separate_inventory(
    tmp_path, backend, relative, frozen, journal
):
    from recovery.evidence import table_owners
    from recovery.replica_roster import LiveReplicaOwners

    root = "ae" * 16
    parent = tmp_path / "disk" / "group-7"
    paths = {
        "ref": "table-db/directory.key",
        "log": "table-db/change_journal/directory.key",
    }
    owners = dict(zip(paths, table_owners(backend, root, 7), strict=True))
    member = dict(
        cluster="one",
        scope_id="live",
        voter="5",
        data_root_id=root,
        stores=dict.fromkeys(paths, "new"),
    )
    expected = table_owners(backend, root, 7, frozen=frozen)[journal]
    for owner in (
        expected,
        table_owners(backend, root, 8, frozen=frozen)[journal],
        table_owners(backend, root, 7, frozen=frozen)[not journal],
        table_owners(backend, root, 7, frozen=not frozen)[journal],
    ):
        roster = LiveReplicaOwners()
        roster.index_scope("live", paths, parent, owners)
        roster.index_scope(
            "history",
            {"ref": f"disk/group-7/{relative}/directory.key"},
            tmp_path,
            {"ref": owner},
        )
        if owner == expected:
            assert roster.bind_member(member, paths, owners, parent) == {
                "ref": 5,
                "log": 5,
            }
        else:
            with pytest.raises(ValueError, match="retained table owner"):
                roster.bind_member(member, paths, owners, parent)


def _pair_catalog_voter(voter_plan, omit):
    from recovery.quepaxa import catalog_targets

    plan, reports, receipts, path, publish, now = voter_plan
    scope = next(s for s in plan["scopes"] if s["id"] == "local")
    inventory = path.parent / scope["inventory"]
    documents = json.loads(inventory.read_bytes())
    copies = {row["ref"]: row for row in documents["copies"]}
    report = reports["local"]
    report["directory_envelope_coverage"][0]["envelope_count"] += 1
    audited = {row["ref"]: row for row in report["copies"]}
    recovery = plan["voter_recovery"]
    member = recovery["roster"][0]
    retained = []
    for target in catalog_targets(1, "61" * 32):
        ref = "live-1" if target.role == "wal" else "generation"
        copies[ref].update(
            path=f"replica/1/{target.path}/directory.key", owner=target.owner
        )
        if target.role == omit:
            retained.append(ref)
            member["stores"].pop(ref, None)
            receipts[0]["stores"].pop(ref, None)
        else:
            row = audited[ref]
            row["wrapping_key_id"] = "new"
            member["stores"][ref] = row["wrapping_key_id"]
            receipts[0]["stores"][ref] = dict(
                store_id=row["object_id"],
                wrapping_key_id=row["wrapping_key_id"],
                envelope_sha256=row["expected_sha256"],
            )
    recovery["retained_directories"] = {"local": retained} if retained else {}
    inventory.write_text(json.dumps(documents))
    _bind_live_owners(voter_plan, {})


@pytest.mark.parametrize("omit", [None, "wal", "metadata"])
def test_fleet_requires_both_catalog_stores(voter_plan, omit):
    _pair_catalog_voter(voter_plan, omit)
    _, _, _, _, publish, now = voter_plan
    outcome = evidence.reconcile(publish(), lambda: now, dependency_manifest=True)
    if omit:
        assert outcome["status"] == evidence.UNVERIFIED
        assert (
            "incomplete live QuePaxa catalog recovery"
            in outcome["fleet"]["voter_recovery"]["reason"]
        )
        assert "dependency_manifest" not in outcome
    else:
        assert outcome["status"] == evidence.CLEAR
        assert outcome["fleet"]["voter_recovery"]["store_count"] == 4


def test_fleet_requires_catalog_voter_transfer_root(voter_plan):
    _pair_catalog_voter(voter_plan, None)
    plan, reports, _, path, publish, now = voter_plan
    scope = next(s for s in plan["scopes"] if s["id"] == "local")
    base = path.parent / "replica"
    roots = scope["scope"]["directory_envelope_roots"]
    coverage = reports["local"]["directory_envelope_coverage"]

    def reconcile(walks):
        roots[:] = [str(base / name) for name, _ in walks]
        coverage[:] = [
            dict(path=root, status="verified", envelope_count=count)
            for root, (_, count) in zip(roots, walks, strict=True)
        ]
        return evidence.reconcile(publish(), lambda: now)["status"]

    # Correct cold-reopen receipts for both catalog stores still say
    # nothing about an interrupted repair above the two subdirectories.
    others = [("2", 1), ("3", 1)]
    assert reconcile([("1", 2), *others]) == evidence.CLEAR
    assert reconcile([("1/wal", 1), ("1/metadata", 1), *others]) == evidence.UNVERIFIED


@pytest.mark.parametrize(
    "agent_group,fault,retained",
    [
        (None, None, None),
        (42, None, None),
        (None, "epoch", None),
        (42, "epoch", None),
        (None, "opaque", None),
        (None, "data", None),
        (None, "opaque", "metadata"),
        (None, "opaque", "wal"),
    ],
)
def test_fleet_replays_native_metadata_identity(
    voter_plan, agent_group, fault, retained
):
    from recovery.quepaxa import catalog_targets

    _pair_catalog_voter(voter_plan, retained)
    _, _, _, _, publish, now = voter_plan
    owners = {}
    for target in catalog_targets(1, "61" * 32, agent_group=agent_group):
        owner = target.owner
        if fault == "epoch":
            owner = owner.removesuffix("/1/1") + "/2/1"
        elif fault == "opaque":
            owner = "unrelated-" + target.role
        elif fault == "data":
            owner = f"quepaxa-{target.role}/{'61' * 32}/10/42/1/1"
        owners["live-1" if target.role == "wal" else "generation"] = owner
    _bind_live_owners(voter_plan, owners)
    result = evidence.reconcile(publish(), lambda: now, dependency_manifest=True)
    if fault:
        assert result["status"] == evidence.UNVERIFIED
        assert "dependency_manifest" not in result
    else:
        assert result["status"] == evidence.CLEAR


@pytest.mark.parametrize("role", ["wal", "metadata"])
@pytest.mark.parametrize(
    "fault",
    [
        "none",
        "retained",
        "other_scope",
        "mixed_disk",
        "swapped",
        "wrong_owner",
        "duplicate",
        "standalone_duplicate",
        "renamed_both",
    ],
)
def test_catalog_recovery_binds_native_siblings(tmp_path, role, fault):
    from recovery.quepaxa import catalog_targets
    from recovery.replica_roster import LiveReplicaOwners

    disk = tmp_path / "catalog"
    targets = catalog_targets(4, "61" * 32)
    paths = {item.role: disk / item.path / "directory.key" for item in targets}
    owners = {item.role: item.owner for item in targets}
    roster = LiveReplicaOwners()
    member = dict(
        cluster="one", voter="4", scope_id="local", stores=dict.fromkeys(paths, "key")
    )
    if fault in ("retained", "other_scope"):
        del member["stores"][role]
        if fault == "other_scope":
            roster.index_scope("retained", {role: paths.pop(role)}, tmp_path, owners)
    if fault == "duplicate":
        roster.index_scope("archive", {role: paths[role]}, tmp_path, owners)
    if fault == "mixed_disk":
        paths[role] = tmp_path / "backup" / paths[role].relative_to(disk)
    if fault == "swapped":
        paths["wal"], paths["metadata"] = paths["metadata"], paths["wal"]
    if fault == "wrong_owner":
        owners[role] = "unrelated"
    if fault == "renamed_both":
        paths = {key: disk / ("saved-" + key) / "directory.key" for key in paths}
    if fault == "standalone_duplicate":
        paths["alias"] = paths[role]
    else:
        roster.index_scope("local", paths, tmp_path, owners)
    if fault == "none":
        assert roster.bind_member(member, paths, owners, tmp_path) == {
            "wal": 4,
            "metadata": 4,
        }
    else:
        with pytest.raises(ValueError):
            roster.bind_member(member, paths, owners, tmp_path)


@pytest.mark.parametrize("backend", ["raft", "quepaxa"])
@pytest.mark.parametrize("detached", [True, False])
@pytest.mark.parametrize("node", [None, 5, 6])
def test_live_table_requires_wal_from_other_inventory(
    tmp_path, backend, detached, node
):
    from recovery.replica_roster import LiveReplicaOwners
    from recovery.evidence import table_owners

    root = "ae" * 16
    disk = tmp_path / "live"
    paths = {
        "table": "group-7/table-db/directory.key",
        "journal": "group-7/table-db/change_journal/directory.key",
    }
    owners = dict(zip(paths, table_owners(backend, root, 7), strict=True))
    member = dict(
        cluster="one",
        voter="west",
        data_root_id=root,
        scope_id="local",
        stores=dict.fromkeys(paths, "key"),
    )
    if node is not None:
        member["node_id"] = node
    if backend == "raft":
        wal = "group-7/node-5/raft-log/state-wal"
        owner = f"antfly/data-raft/wal/v1/{root}/7/5"
    else:
        wal = "group-7/node-5-quepaxa-epoch-11/wal"
        owner = f"quepaxa-wal/{'61' * 32}/7/7/11/5"
    roster = LiveReplicaOwners()
    roster.index_scope("local", paths, disk, owners)
    roster.index_scope(
        "archive",
        {"table": wal + "/directory.key"},
        tmp_path / "copy" if detached else disk,
        {"table": owner},
    )
    if detached:
        assert roster.bind_member(member, paths, owners, disk) == {
            "table": node,
            "journal": node,
        }
    else:
        with pytest.raises(ValueError, match="live voter directory missing"):
            roster.bind_member(member, paths, owners, disk)


@pytest.mark.parametrize("epoch", [1, 9, 10, 11, 100])
@pytest.mark.parametrize("separate", [False, True])
def test_live_quepaxa_wal_checks_newest_physical_epoch(tmp_path, epoch, separate):
    from recovery.quepaxa import Shard
    from recovery.replica_roster import LiveReplicaOwners

    roster = LiveReplicaOwners()
    paths, owners = {}, {}
    for n, ref in ((10, "live"), (epoch, "retained")):
        paths[ref] = Shard.wal_path(7, 5, n) + "/directory.key"
        owners[ref] = Shard(7, 91, n).wal_owner(5, "61" * 32)
    if separate:
        for ref in paths:
            roster.index_scope(ref, {ref: paths[ref]}, tmp_path, {ref: owners[ref]})
    member = dict(cluster="one", voter="5", scope_id="live", stores={"live": "key"})
    if epoch < 10:
        assert roster.bind_member(member, paths, owners, tmp_path) == {"live": 5}
    else:
        with pytest.raises(ValueError, match="live voter directory missing"):
            roster.bind_member(member, paths, owners, tmp_path)


@pytest.mark.parametrize("reverse", [False, True])
def test_same_epoch_wal_on_multiple_nodes_in_one_group_is_ambiguous(tmp_path, reverse):
    from recovery.quepaxa import Shard
    from recovery.replica_roster import LiveReplicaOwners

    shard = Shard(7, 91, 3)
    nodes = [6, 5] if reverse else [5, 6]
    paths = {str(n): Shard.wal_path(7, n, 3) + "/directory.key" for n in nodes}
    owners = {str(n): shard.wal_owner(n, "61" * 32) for n in nodes}
    member = dict(cluster="one", voter="5", stores={"5": "key"})
    with pytest.raises(ValueError, match="ambiguous live voter WAL"):
        LiveReplicaOwners().bind_member(member, paths, owners, tmp_path)


@pytest.mark.parametrize("backend", ["raft", "quepaxa"])
def test_live_roster_allows_historical_siblings_and_detached_copies(backend):
    from recovery.evidence import table_owners
    from recovery.replica_roster import LiveReplicaOwners

    root = "a1" * 16
    primary, journal = table_owners(backend, root, 7)
    paths = {
        "journal": "disk/group-7/table-db/change_journal/directory.key",
        "table": "disk/group-7/table-db/directory.key",
        "apply": "disk/data-apply-store/directory.key",
        "removed": "disk/group-9/table-db/directory.key",
        "old_apply": "disk/data-apply-groups/group-9/directory.key",
        "stage": "disk/group-7/table-db.restore-stage-a-b/directory.key",
        "frozen": f"disk/group-7/table-db/frozen-archive-{'ac' * 32}/directory.key",
        "copy": "retained/group-7/table-db/directory.key",
        "other_disk": "retained/data-apply-store/directory.key",
        "old_epoch": "disk/group-7/node-5/wal/directory.key",
    }
    owners = {
        "journal": journal,
        "table": primary,
        "apply": f"antfly/data-raft/apply/v1/{root}/root",
    }
    if backend == "raft":
        paths["wal"] = "disk/group-7/node-5/raft-log/state-wal/directory.key"
        owners["wal"] = f"antfly/data-raft/wal/v1/{root}/7/5"
    else:
        paths["wal"] = "disk/group-7/node-5-quepaxa-epoch-2/wal/directory.key"
        owners["wal"] = f"quepaxa-wal/{'61' * 32}/7/7/2/5"
    voter = dict(
        cluster="one", scope_id="local", voter="5", stores=dict.fromkeys(owners, "key")
    )
    historical = dict(
        owners, stage=primary, frozen=table_owners(backend, root, 7, frozen=True)[0]
    )
    assert LiveReplicaOwners().bind_member(voter, paths, historical) == dict.fromkeys(
        owners, 5
    )


@pytest.mark.parametrize(
    "fault",
    ["plan", "completion", "duplicate", "empty", "unpinned", "descriptors", "provider"],
)
def test_rotation_inputs_pinned_before_scope_reads(inventories, tmp_path, fault):
    plan, _, write, _ = inventories
    write()
    plan["require_audit_pins"] = True
    for entry in plan["scopes"]:
        entry["report_sha256"] = hashlib.sha256(
            (tmp_path / entry["report"]).read_bytes()
        ).hexdigest()
    name = "s3" if fault == "provider" else "local"
    scope = next(entry for entry in plan["scopes"] if entry["id"] == name)
    scope["key_dependency_version"] = 1
    pin = dict(root=str(tmp_path / "voter"))
    for field in ("plan", "completion"):
        path = tmp_path / f"voter-{field}.json"
        path.write_bytes(b"{}")
        pin[field] = path.name
        pin[field + "_sha256"] = hashlib.sha256(path.read_bytes()).hexdigest()
    scope["voter_rotations"] = [pin]
    if fault == "duplicate":
        scope["voter_rotations"].append(pin)
    elif fault == "empty":
        scope["voter_rotations"].clear()
    elif fault == "unpinned":
        del plan["require_audit_pins"]
        for entry in plan["scopes"]:
            del entry["report_sha256"]
    elif fault == "descriptors":
        del scope["key_dependency_version"]
    if fault not in ("plan", "completion"):
        with pytest.raises(ValueError, match="rotation"):
            evidence.read_plan(json.dumps(plan), tmp_path)
        return
    entries, *_ = evidence.read_plan(json.dumps(plan), tmp_path)
    roster = evidence.EvidenceRoster(entries, {}, None)
    local = next(entry for entry in entries if entry["id"] == "local")
    observed = []
    roster.observe_supplements(local, observed)
    assert observed
    replace_identical(tmp_path / pin[fault])
    with pytest.raises(ValueError, match="inputs changed"):
        roster.observe_supplements(local, [])


@pytest.mark.parametrize("backend", ["raft", "quepaxa"])
@pytest.mark.parametrize(
    "fault",
    [
        "none",
        "backend",
        "stale",
        "missing",
        "duplicate",
        "boolean",
        "extra",
        "opaque",
        "wrong_final",
        "report_missing_before",
        "report_missing_during",
        "report_survivor_missing",
        "report_survivor_extra",
        "report_survivor_generation",
        "report_returning_behind",
        "report_missing_after",
        "report_missing_final",
        "report_generation",
        "report_fingerprint",
        "report_applied",
        "report_final_position",
        "report_between",
        "wrong_restart",
    ],
)
def test_stable_placement_pin_binds_physical_owners_and_receipts(
    voter_plan, rolling_plan, tmp_path, backend, fault
):
    from recovery.replica_roster import PLACEMENT_FORMAT

    plan, _, document, reconcile = rolling_plan
    cluster = "cluster-1"
    pin = plan["voter_recovery"]["rolling"][cluster]
    pin["groups"] = {"17": pin["groups"]["group-1"]}
    generations = {node: i for i, node in enumerate(pin["order"])}
    declared = (
        ("quepaxa" if backend == "raft" else "raft") if fault == "backend" else backend
    )
    pin.update(
        membership_format=PLACEMENT_FORMAT,
        placement=dict(backend=declared, generations={"17": generations}),
    )
    if fault == "missing":
        del generations["1"]
    elif fault == "duplicate":
        generations["01"] = generations.pop("1")
    elif fault == "boolean":
        generations["1"] = True
    elif fault == "extra":
        generations["4"] = 0
    elif fault == "opaque":
        del pin["membership_format"]
    digest = canonical_json_sha256(
        ["catalog-placements-v1", cluster, pin["groups"], pin["placement"]]
    )
    if fault == "stale":
        generations["1"] += 1
    pin["membership_sha256"] = digest
    document["final"][cluster]["membership_sha256"] = (
        "ab" * 32 if fault == "wrong_final" else digest
    )
    for row in document["voters"]:
        row["restart"]["membership_sha256"] = digest
    _add_placement_reports(pin, document)
    restart = document["voters"][0]["restart"]
    final = document["final"][cluster]
    if fault == "report_missing_before":
        del restart["placement_before"]
    elif fault == "report_missing_during":
        del restart["placement_during"]
    elif fault == "report_survivor_missing":
        del restart["placement_during"]["17"]["2"]
    elif fault == "report_survivor_extra":
        restart["placement_during"] = deepcopy(restart["placement_before"])
    elif fault == "report_survivor_generation":
        restart["placement_during"]["17"]["2"]["relocation_generation"] += 1
    elif fault == "report_returning_behind":
        restart["placement_during"]["17"]["2"]["raft_applied_index"] = 6
        restart["placement_after"]["17"]["2"]["raft_applied_index"] = 6
    elif fault == "report_missing_after":
        del restart["placement_after"]["17"]["2"]
    elif fault == "report_missing_final":
        del final["placement_reports"]
    elif fault == "report_generation":
        restart["placement_before"]["17"]["3"]["relocation_generation"] += 1
    elif fault == "report_fingerprint":
        restart["placement_after"]["17"]["2"]["voter_set_fingerprint"][0] ^= 1
    elif fault in {"report_applied", "report_final_position", "report_between"}:
        # Valid individual Raft observations must also advance across boundaries.
        # A QuePaxa public placement must never claim a Raft position.
        row = {
            "report_applied": restart["placement_before"],
            "report_final_position": document["voters"][-1]["restart"][
                "placement_after"
            ],
            "report_between": restart["placement_after"],
        }[fault]
        row["17"]["1"]["raft_applied_index"] = 6
    if fault == "wrong_restart":
        document["voters"][0]["restart"]["membership_sha256"] = "ab" * 32
    _bind_live_owners(
        voter_plan,
        {
            f"live-{v}": (
                f"antfly/data-raft/wal/v1/{int(v):032x}/17/{v}"
                if backend == "raft"
                else f"quepaxa-wal/{'61' * 32}/7/17/1/{v}"
            )
            for v in pin["order"]
        },
    )
    result = reconcile(dependency_manifest=True)
    assert result["status"] == (
        evidence.CLEAR if fault == "none" else evidence.UNVERIFIED
    )
    assert ("dependency_manifest" in result) == (fault == "none")
    if fault == "report_returning_behind" and backend == "raft":
        assert "returning Raft voter" in result["fleet"]["voter_recovery"]["reason"]
    document.update(voters=[], final={})
    result = reconcile(rotation_progress=True)
    valid_plan = fault.startswith("report_") or fault in {
        "none",
        "wrong_final",
        "wrong_restart",
    }
    assert result["status"] == (
        evidence.PROGRESS if valid_plan else evidence.UNVERIFIED
    )
    assert ("clusters" in result) == valid_plan
    if fault == "none":
        checkpoint = tmp_path / "placement-progress.json"
        checkpoint.write_text(json.dumps(result))
        assert reconcile(rotation_progress=True, resume_from=checkpoint) == result
        # Re-enrolling the same process roster at a new generation is a valid
        # fresh plan, but cannot resume an earlier placement's authorization.
        generations["2"] += 1
        pin["membership_sha256"] = canonical_json_sha256(
            ["catalog-placements-v1", cluster, pin["groups"], pin["placement"]]
        )
        assert reconcile(rotation_progress=True)["status"] == evidence.PROGRESS
        with pytest.raises(ValueError, match="changed"):
            reconcile(rotation_progress=True, resume_from=checkpoint)


@pytest.mark.parametrize(
    "change",
    [
        None,
        "missing_image",
        "missing_live",
        "swapped",
        "owner",
        "digest",
        "envelope",
        "changed_during_replay",
        "absent",
        "invalid_version",
    ],
)
def test_retirement_checks_independent_replica_envelopes(
    voter_plan, change, monkeypatch
):
    plan, reports, _, path, publish, now = voter_plan
    scope = next(s for s in plan["scopes"] if s["id"] == "local")
    register = path.parent / "replica-envelopes.json"
    old = str(path.parent / "directory.key")
    rows = {old: dict(owner="node", sha256="cc" * 32, use="retained")}
    for n in (1, 2, 3):
        rows[str(path.parent / f"replica/{n}/directory.key")] = dict(
            owner=f"node-{n}", sha256=f"{n:02x}" * 32, use="live"
        )
    if change == "missing_image":
        rows[str(path.parent / "older/directory.key")] = rows[old]
    elif change == "missing_live":
        del rows[str(path.parent / "replica/2/directory.key")]
    elif change == "swapped":
        rows[old]["use"] = "live"
    elif change == "owner":
        rows[old]["owner"] = "another"
    elif change == "envelope":
        rows[old]["sha256"] = "de" * 32
    raw = json.dumps(
        dict(version=True if change == "invalid_version" else 1, envelopes=rows)
    ).encode()
    register.write_bytes(raw)
    scope.update(
        replica_envelopes=register.name,
        replica_envelopes_sha256=hashlib.sha256(raw).hexdigest(),
    )
    if change == "digest":
        register.write_bytes(raw + b" ")
    elif change == "absent":
        register.unlink()
    elif change == "changed_during_replay":
        reports["local"]["copies"][0]["wrapping_key_id"] = "previous"
        finish = evidence.EnvelopeRegister.finish

        def replace(self):
            finish(self)
            register.write_bytes(raw + b" ")

        monkeypatch.setattr(evidence.EnvelopeRegister, "finish", replace)
    result = evidence.reconcile(publish(), lambda: now, dependency_manifest=True)
    if change:
        assert result["status"] == evidence.UNVERIFIED
        assert "dependency_manifest" not in result
        if change == "changed_during_replay":
            key = next(k for k in result["fleet"]["keys"] if k["key"] == "previous")
            assert key["status"] == evidence.UNVERIFIED
            assert key["dependencies"] == [
                dict(scope_id="local", ref="generation", format="directory_key")
            ]
            assert result["fleet"]["voter_recovery"]["status"] == evidence.UNVERIFIED
            local = next(row for row in result["scopes"] if row["id"] == "local")
            assert "replica_envelopes_sha256" not in local
    else:
        assert result["status"] == evidence.CLEAR
        assert (
            manifest_scopes(result)["local"]["replica_envelopes_sha256"]
            == scope["replica_envelopes_sha256"]
        )


@pytest.mark.parametrize(
    "fault",
    [
        None,
        "live",
        "missing_digest",
        "missing_register",
        "second_copy",
        "wrong_provider",
    ],
)
def test_retained_only_replica_register(inventories, tmp_path, fault):
    plan, reports, write, now = inventories
    scope = next(
        s
        for s in plan["scopes"]
        if s["id"] == ("s3" if fault == "wrong_provider" else "local")
    )
    rows = {
        str(tmp_path / "directory.key"): dict(
            owner="node",
            sha256="cc" * 32,
            use="live" if fault == "live" else "retained",
        )
    }
    if fault == "second_copy":
        rows[str(tmp_path / "archived" / "directory.key")] = next(iter(rows.values()))
        reports["local"]["copies"][0].update(
            wrapping_key_id="old", status="requires_key"
        )
        reports["local"]["status"] = evidence.DEPENDENCY
    register = tmp_path / "register.json"
    register.write_text(json.dumps(dict(version=1, envelopes=rows)))
    if fault != "missing_register":
        scope["replica_envelopes"] = register.name
    if fault != "missing_digest":
        scope["replica_envelopes_sha256"] = hashlib.sha256(
            register.read_bytes()
        ).hexdigest()
    if fault in ("missing_digest", "missing_register", "wrong_provider"):
        with pytest.raises(ValueError, match="replica envelope register"):
            evidence.reconcile(write(), lambda: now)
        return
    result = evidence.reconcile(write(), lambda: now, dependency_manifest=True)
    assert result["status"] == (evidence.UNVERIFIED if fault else evidence.CLEAR)
    if fault == "second_copy":
        assert any(row["dependencies"] for row in result["fleet"]["keys"])
        assert "dependency_manifest" not in result


@pytest.mark.parametrize("shared_mount", [False, True])
@pytest.mark.parametrize("register_live", [False, True])
def test_registered_replica_cannot_double_count_live_mount(
    voter_plan, shared_mount, register_live
):
    plan, reports, _, path, publish, now = voter_plan
    directory = "replica/1" if shared_mount else "archived"
    offline = _add_offline_scope(voter_plan, directory=directory, owner="node-1")
    plan["voter_recovery"]["retained_directories"]["offline"] = ["live-1"]
    scope = next(s for s in plan["scopes"] if s["id"] == "offline")
    inventory = path.parent / scope["inventory"]
    document = json.loads(inventory.read_bytes())
    # A retained image can legitimately contain the exact same bytes.
    live = reports["local"]["copies"][1]
    offline["copies"] = [deepcopy(live)]
    item = document["copies"][0]
    item["sha256"] = live["expected_sha256"]
    inventory.write_text(json.dumps(document))
    scope["inventory_sha256"] = offline["inventory_sha256"] = hashlib.sha256(
        inventory.read_bytes()
    ).hexdigest()
    for entry in plan["scopes"]:
        if entry["id"] != "offline" and not (register_live and entry["id"] == "local"):
            continue
        copies = json.loads((path.parent / entry["inventory"]).read_bytes())["copies"]
        retained = plan["voter_recovery"]["retained_directories"][entry["id"]]
        rows = {
            str(path.parent / copy["path"]): dict(
                owner=copy["owner"],
                sha256=copy["sha256"],
                use="retained" if copy["ref"] in retained else "live",
            )
            for copy in copies
        }
        register = path.parent / f"{entry['id']}-register.json"
        register.write_text(json.dumps(dict(version=1, envelopes=rows)))
        entry.update(
            replica_envelopes=register.name,
            replica_envelopes_sha256=hashlib.sha256(register.read_bytes()).hexdigest(),
        )
    result = evidence.reconcile(publish(), lambda: now, dependency_manifest=True)
    if shared_mount:
        assert result["status"] == evidence.UNVERIFIED
        assert "dependency_manifest" not in result
        assert {
            row["id"]
            for row in result["scopes"]
            if row.get("reason")
            == "registered replica mount claimed by multiple scopes"
        } == {"local", "offline"}
    else:
        assert result["status"] == evidence.CLEAR, result


def test_rotated_snapshot_checkpoint_matches_final_cold_receipt(
    voter_plan, rolling_plan, tmp_path
):
    """Replay the same audited snapshot through an empty and a complete rollout."""
    plan, reports, document, _ = rolling_plan
    now = voter_plan[-1]
    recovery = plan["voter_recovery"]
    scope = next(s for s in plan["scopes"] if s["id"] == "local")
    inventory = tmp_path / scope["inventory"]
    scope["inventory"] = inventory
    items = json.loads(inventory.read_bytes())
    root = "af" * 16
    recovery["roster"][0]["data_root_id"] = root
    owner = f"antfly/data-raft/wal/v1/{root}/17/1"
    node = "replica/1/group-17/node-1"
    wal = next(row for row in items["copies"] if row["ref"] == "live-1")
    wal.update(path=f"{node}/raft-log/state-wal/directory.key", owner=owner)
    local = reports["local"]
    identity = _add_transfer(items, local, node, "state-27-2.snap", owner, "bb" * 32)
    local["copies"][-1]["wrapping_key_id"] = "new"
    scope["raft_snapshot_transfer_scopes"] = [identity["transfer_scope"]]
    inventory.write_text(json.dumps(items))
    _bind_live_owners(voter_plan, {})
    keys = ["new", "payload", "native", "witness"]
    recovery["rolling"]["cluster-1"]["keyrings"]["1"] = keys
    document["voters"][0]["restart"]["available_keys"] = keys
    document["final"]["cluster-1"]["live_inputs"]["1"]["available_keys"] = keys

    scan = evidence.FleetEvidence(["old"], manifest=True)
    scan.envelope_bindings = evidence.match_local_inventory(
        inventory.read_bytes(),
        local,
        scan.directory_paths,
        inventory_dir=tmp_path,
        directory_owners=scan.directory_owners,
        raft_packages=scan.raft_packages,
    )
    resources = {}
    for copy in local["copies"]:
        row = dict(
            resource=dict(ref=copy["ref"], format=copy["format"]),
            sha256=copy["expected_sha256"],
        )
        resources[copy["ref"]] = row
        scan.receipts.register(row)
    pin = dict(plan_sha256="ca" * 32, completion_sha256="cb" * 32, device=11, inode=45)
    scan.snapshot_rotations = [
        dict(pin, owner=owner, wal="live-1", successor="new", snapshots=["cut"])
    ]

    def verify(progress):
        state = dict(version=2, voters=[], final={}) if progress else document
        raw = json.dumps(state).encode()
        return evidence.match_voter_recovery(
            dict(recovery, sha256=hashlib.sha256(raw).hexdigest()),
            raw,
            {"local": (scope, local, scan)},
            ["old"],
            now,
            progress=progress,
        )["rolling"]["voter_key_index"]

    checkpoint = verify(True)
    assert "voter_recovery" not in resources["live-1"]
    assert checkpoint == verify(False)
    assert [
        use["ref"]
        for use in checkpoint["new"]
        if use.get("raft_snapshot_rotation") == pin
    ] == ["live-1"]
    assert resources["live-1"]["voter_recovery"]["raft_snapshot_rotation"] == pin
    assert "raft_snapshot_rotation" not in resources["live-2"]["voter_recovery"]
    assert "voter_recovery" not in resources["cut"]
    scan.receipts.require_complete("voter_recovery")


def test_rolling_quepaxa_catalog_binds_live_owners_to_cut(voter_plan, rolling_plan):
    from recovery.quepaxa import CATALOG_GROUP, catalog_targets

    plan, reports, document, reconcile = rolling_plan
    recovery = plan["voter_recovery"]
    cluster = "a" * 32
    pin = recovery["rolling"].pop("cluster-1")
    recovery["rolling"][cluster] = pin
    final = document["final"].pop("cluster-1")
    document["final"][cluster] = final
    pin["membership_format"] = "catalog-groups-v1"
    pin["groups"] = {str(CATALOG_GROUP): pin["groups"].pop("group-1")}
    digest = canonical_json_sha256([cluster, pin["groups"]])
    pin["membership_sha256"] = final["membership_sha256"] = digest
    scope = next(s for s in plan["scopes"] if s["id"] == "local")
    inventory = voter_plan[3].parent / scope["inventory"]
    contents = json.loads(inventory.read_bytes())
    local = reports["local"]
    local["directory_envelope_coverage"][0]["envelope_count"] += 3

    def samples(index, offline=None):
        return [
            dict(
                version=1,
                node=n,
                members=[1, 2, 3],
                group=CATALOG_GROUP,
                epoch=1,
                incarnation=cluster,
                generation="",
                index=index,
                prefix=f"{index:064x}",
            )
            for n in (1, 2, 3)
            if n != offline
        ]

    for n, (member, row) in enumerate(
        zip(recovery["roster"], document["voters"], strict=True), 1
    ):
        member["cluster"] = row["cluster"] = cluster
        row["restart"].update(
            membership_sha256=digest,
            quepaxa_catalog=dict(
                before=samples(n), during=samples(n + 1, n), after=samples(n + 1)
            ),
        )
        wal, metadata = catalog_targets(n, cluster.encode().hex())
        source = next(c for c in contents["copies"] if c["ref"] == f"live-{n}")
        source.update(owner=wal.owner, path=f"replica/{n}/{wal.path}/directory.key")
        ref = f"projection-{n}"
        sha = f"{n + 10:02x}" * 32
        store = sha[:32]
        contents["copies"].append(
            dict(
                source,
                ref=ref,
                owner=metadata.owner,
                path=f"replica/{n}/{metadata.path}/directory.key",
                sha256=sha,
            )
        )
        local["copies"].append(
            dict(
                ref=ref,
                format="directory_key",
                expected_sha256=sha,
                object_id=store,
                wrapping_key_id="new",
                status="verified_other_key",
            )
        )
        member["stores"][ref] = "new"
        row["stores"][ref] = dict(
            store_id=store, envelope_sha256=sha, wrapping_key_id="new"
        )
        final["live_inputs"][str(n)]["stores"] = deepcopy(row["stores"])
    inventory.write_text(json.dumps(contents))
    _bind_live_owners(voter_plan, {})
    result = reconcile(dependency_manifest=True)
    assert result["status"] == evidence.CLEAR, result["fleet"]["voter_recovery"]
    document["voters"][1]["restart"]["quepaxa_catalog"]["after"][1]["prefix"] = (
        "bb" * 32
    )
    result = reconcile(dependency_manifest=True)
    assert result["status"] == evidence.UNVERIFIED
    assert "dependency_manifest" not in result


@pytest.mark.parametrize("voter_plan", [4], indirect=True)
@pytest.mark.parametrize("backend", ["raft", "quepaxa"])
@pytest.mark.parametrize("between", [True, False])
@pytest.mark.parametrize("after_handoff", [False, True])
def test_rolling_gate_replays_approved_placement_floor(
    voter_plan, rolling_plan, backend, between, after_handoff, tmp_path
):
    from recovery.rolling import prepare_restart
    from types import SimpleNamespace

    _, _, document, reconcile = rolling_plan
    pin, _ = _configure_handoff(voter_plan, rolling_plan, backend, True, between)
    voters = document["voters"]
    count = 3 if after_handoff else 1
    document.update(voters=voters[:count], final={})
    if after_handoff:
        prior = voters[count - 1]
    else:
        prior = voters[count]["restart"]["transition"]
        document["pending_transitions"] = {"cluster-1": prior}
    result = reconcile(rotation_progress=True)
    step = result["clusters"]["cluster-1"]
    next_voter = step["voter"]
    live = dict(
        membership_sha256=step["membership_sha256"],
        processes=step["expected_processes"],
        ready=pin["order"],
        keyrings=pin["keyrings"],
        placement_reports=deepcopy(voters[count]["restart"]["placement_before"]),
    )

    if backend == "quepaxa":
        live["data_checkpoints"] = deepcopy(
            voters[count]["restart"]["data_checkpoints"]["before"]
        )

    mounted = deepcopy(live.get("data_checkpoints"))

    def prepare(
        prior,
        data_receipt=voters[count - 1],
        *,
        observe=lambda: live,
        read_mount=None,
        check_current=None,
    ):
        return prepare_restart(
            step,
            pin,
            voter=next_voter,
            cluster="cluster-1",
            key_index=result["voter_key_index"],
            restart_files=SimpleNamespace(
                check=lambda *_: [],
                data_checkpoints=read_mount
                or (lambda *_, sources, cursor_sources: deepcopy(mounted)),
            ),
            observe=observe,
            check_current=check_current,
            prior_evidence=prior,
            prior_data_receipt=data_receipt
            if backend == "quepaxa" and not after_handoff
            else None,
        )

    def check(*args, **kwargs):
        return prepare(*args, **kwargs)[0]

    sample, capture = prepare(prior)
    assert sample == live
    if backend == "quepaxa":
        checkpoints = voters[count]["restart"]["data_checkpoints"]
        assert capture.during(checkpoints["during"]) == checkpoints["during"]
        assert capture.after(checkpoints["after"]) == checkpoints["after"]
    else:
        assert capture is None
    if backend == "quepaxa":
        # The first physical sample can lead the controller. A fresh probe
        # may advance both, but cannot change a witnessed historical prefix.
        boundary = 10 * (count + 1)
        mount_reads = []
        second = deepcopy(live)
        second["data_checkpoints"]["2"]["17"] = _checkpoint(boundary + 1)

        def observe():
            return second if mount_reads else live

        def read_mount(*_, sources, cursor_sources):
            mount_reads.append(len(mount_reads) + 1)
            result = deepcopy(mounted)
            result["2"]["17"] = _checkpoint(boundary + len(mount_reads))
            return result

        fresh, captured = prepare(prior, observe=observe, read_mount=read_mount)
        assert mount_reads == [1, 2]
        assert fresh["data_checkpoints"]["2"]["17"] == _checkpoint(boundary + 2)
        assert captured.before["2", "17"] == boundary + 2
        # The last cursor can advance while the retained file set is
        # checked. Only a new roster observation and a fully checked new
        # sample may replace it. Neither the floor nor the pins may reset.
        from recovery.evidence import file_generation

        cursor = tmp_path / "quepaxa-applied.v1"
        selector = tmp_path / "selector"
        calls = []

        def live_observation():
            calls.append(True)
            if len(calls) == 3 and fault == "roster":
                return dict(observe(), ready=[])
            return observe()

        def still_approved():
            if len(calls) == 3 and fault == "withdrawn":
                raise ValueError("approval withdrawn")

        def moving_mount(*args, sources, cursor_sources):
            batch = read_mount(*args, sources=sources, cursor_sources=cursor_sources)
            attempt = len(mount_reads)
            if attempt == 3 and fault == "regression":
                batch["2"]["17"] = _checkpoint(boundary + 1)
            cursor.write_bytes(bytes.fromhex(batch["2"]["17"]))
            pins = sources if cursor_sources is None else cursor_sources
            pins.append((cursor, file_generation(cursor.stat())))
            if attempt == 2 or fault == "continuous":
                successor = tmp_path / "successor"
                successor.write_bytes(
                    bytes.fromhex(_checkpoint(boundary + attempt + 1))
                )
                successor.replace(cursor)
            if attempt == 2 and fault == "selector":
                selector.write_bytes(b"generation")
                sources.append((selector, file_generation(selector.stat())))
                selector.write_bytes(b"replacement")
            return batch

        for fault, error, observations, reads in (
            ("advance", None, 3, 3),
            ("selector", "restart files changed", 2, 2),
            ("regression", "progress", 3, 3),
            ("continuous", "checkpoint changed", 4, 4),
            ("roster", "live roster", 3, 2),
            ("withdrawn", "approval withdrawn", 3, 2),
        ):
            mount_reads.clear()
            calls.clear()
            if error:
                with pytest.raises(ValueError, match=error):
                    prepare(
                        prior,
                        observe=live_observation,
                        read_mount=moving_mount,
                        check_current=still_approved,
                    )
            else:
                newer, new_capture = prepare(
                    prior, observe=live_observation, read_mount=moving_mount
                )
                assert newer["data_checkpoints"]["2"]["17"] == _checkpoint(boundary + 3)
                assert new_capture.before["2", "17"] == boundary + 3
            assert (len(calls), len(mount_reads)) == (observations, reads)
        mount_reads.clear()
        second["data_checkpoints"]["2"]["17"] = _checkpoint(boundary + 1, prefix=b"x")
        with pytest.raises(ValueError, match="prefix"):
            prepare(prior, observe=observe, read_mount=read_mount)
        mount_reads.clear()
        second["data_checkpoints"]["2"]["17"] = _checkpoint(boundary + 3)
        with pytest.raises(ValueError, match="progress"):
            prepare(prior, observe=observe, read_mount=read_mount)

        original = mounted["2"]["17"]
        mounted["2"]["17"] = _checkpoint(10 * (count + 1), prefix=b"x")
        with pytest.raises(ValueError, match="prefix"):
            check(prior)
        mounted["2"]["17"] = _checkpoint(1)
        with pytest.raises(ValueError, match="progress"):
            check(prior)
        mounted["2"]["17"] = _checkpoint(10 * (count + 1) + 1)
        assert check(prior)["data_checkpoints"] == mounted
        supplied = live.pop("data_checkpoints")
        assert check(prior)["data_checkpoints"] == mounted
        step["mounted_data_checkpoints"] = deepcopy(mounted)
        step["mounted_data_prefixes"] = {}
        mounted["2"]["17"] = original
        with pytest.raises(ValueError, match="progress"):
            check(prior)
        # The latest sample straddles a prefix observed on an earlier pass.
        # Check it before the operator takes the next voter offline.
        witness = 10 * (count + 1) + 1
        step["mounted_data_checkpoints"]["2"]["17"] = _checkpoint(witness + 1)
        step["mounted_data_prefixes"] = {"17": [[witness, (b"h" * 32).hex()]]}
        mounted["2"]["17"] = _checkpoint(witness + 1)
        mounted["3"]["17"] = _checkpoint(witness, prefix=b"x")
        with pytest.raises(ValueError, match="prefix"):
            check(prior)
        mounted["3"]["17"] = _checkpoint(witness)
        assert check(prior)["data_checkpoints"] == mounted
        mounted["3"]["17"] = original
        del step["mounted_data_checkpoints"]
        del step["mounted_data_prefixes"]
        live["data_checkpoints"] = supplied
        mounted["2"]["17"] = original
        if not after_handoff:
            with pytest.raises(ValueError, match="prior data receipt"):
                check(prior, None)
            with pytest.raises(ValueError, match="prior data receipt"):
                check(prior, voters[count])
            incoming = live["data_checkpoints"]["4"]["17"]
            live["data_checkpoints"]["4"]["17"] = _checkpoint(1)
            with pytest.raises(ValueError, match="handoff"):
                check(prior)
            live["data_checkpoints"]["4"]["17"] = incoming
        current = live["data_checkpoints"]["2"]["17"]
        live["data_checkpoints"]["2"]["17"] = _checkpoint(1)
        with pytest.raises(ValueError, match="progress"):
            check(prior)
        live["data_checkpoints"]["2"]["17"] = current
    if "placement" in pin:
        survivors = step.pop("required_placement_survivors")
        with pytest.raises(ValueError, match="placement survivors"):
            check(prior)
        step["required_placement_survivors"] = {"17": [next_voter]}
        with pytest.raises(ValueError, match="placement survivors"):
            check(prior)
        step["required_placement_survivors"] = survivors
    with pytest.raises(ValueError, match="prior placement"):
        check(voters[0])
    with pytest.raises(ValueError, match="prior placement"):
        check(None)
    report = live["placement_reports"]["17"]["2"]
    if backend == "raft":
        latest = deepcopy(live)
        field = "raft_applied_index" if between or after_handoff else "applied_index"
        latest["placement_reports"]["17"]["2"][field] += 1
        fresh = iter((live, latest))
        assert check(prior, observe=lambda: next(fresh)) == latest
        regressed = iter((latest, live))
        with pytest.raises(ValueError, match="placement applied progress regressed"):
            check(prior, observe=lambda: next(regressed))
        if between or after_handoff:
            report.update(raft_membership_index=20, raft_applied_index=20)
        else:
            report["applied_index"] = report["membership_index"]
    elif between or after_handoff:
        report["relocation_generation"] += 1
    else:
        report["outgoing"] = []
    with pytest.raises(ValueError, match="placement"):
        check(prior)


@pytest.mark.parametrize("voter_plan", [4], indirect=True)
@pytest.mark.parametrize("between", [True, False])
def test_raft_joint_entry_must_follow_last_applied_heartbeat(
    voter_plan, rolling_plan, between
):
    _, _, document, reconcile = rolling_plan
    _configure_handoff(voter_plan, rolling_plan, "raft", True, between)
    voters = document["voters"]
    document.update(
        voters=voters[:1],
        final={},
        pending_transitions={"cluster-1": voters[1]["restart"]["transition"]},
    )
    receipt = voters[0]["restart"]["placement_after"]["17"]["1"]
    receipt["raft_applied_index"] = 10
    result = reconcile(rotation_progress=True)
    assert result["status"] == evidence.UNVERIFIED
    assert "clusters" not in result
    receipt["raft_applied_index"] = 9
    assert reconcile(rotation_progress=True)["status"] == evidence.PROGRESS


@pytest.mark.parametrize("voter_plan", [4], indirect=True)
@pytest.mark.parametrize("boundary", ["placement_before", "placement_after"])
def test_joint_restart_cannot_substitute_earlier_configuration_entry(
    voter_plan, rolling_plan, boundary
):
    _, _, document, reconcile = rolling_plan
    _configure_handoff(voter_plan, rolling_plan, "raft", True, False)
    # Every voter still agrees on its membership and applied index.
    # Changing only the entry for the joint configuration must stop retirement.
    reports = document["voters"][1]["restart"][boundary]["17"]
    for report in reports.values():
        report["membership_index"] -= 1
    result = reconcile(dependency_manifest=True)
    assert result["status"] == evidence.UNVERIFIED
    assert "dependency_manifest" not in result
    assert "entry changed" in result["fleet"]["voter_recovery"]["reason"]


@pytest.mark.parametrize("voter_plan", [4], indirect=True)
@pytest.mark.parametrize(
    "fault",
    [
        None,
        "missing",
        "omitted",
        "extra",
        "entry",
        "generation",
        "behind",
        "shrunk",
        "lost_progress",
        "prior_cut",
    ],
)
def test_joint_raft_outage_gates_restart_and_retirement(
    voter_plan, rolling_plan, fault
):
    _, _, document, reconcile = rolling_plan
    _configure_handoff(voter_plan, rolling_plan, "raft", True, False)
    voters = document["voters"]
    restart = voters[1]["restart"]
    during = restart["placement_during"]["17"]
    assert set(during) == {"1", "3", "4"}
    if fault == "missing":
        del restart["placement_during"]
    elif fault == "omitted":
        del during["1"]
    elif fault == "extra":
        during["2"] = deepcopy(during["1"])
    elif fault == "entry":
        for row in during.values():
            row["membership_index"] = 11
    elif fault == "generation":
        during["4"]["generation"] += 1
    elif fault == "behind":
        restart["placement_after"]["17"]["2"]["applied_index"] = 14
    elif fault == "shrunk":
        during["1"]["outgoing"] = ["1", "3"]
    elif fault == "lost_progress":
        during["4"]["applied_index"] = 13
    elif fault == "prior_cut":
        restart["placement_before"]["17"]["2"]["applied_index"] = 16
        restart["placement_after"]["17"]["2"]["applied_index"] = 16
    result = reconcile(dependency_manifest=True)
    assert result["status"] == (evidence.UNVERIFIED if fault else evidence.CLEAR)
    assert ("dependency_manifest" in result) == (fault is None)
    document.update(voters=voters[:2], final={})
    progress = reconcile(rotation_progress=True)
    assert ("clusters" in progress) == (fault is None)
    if fault is None:
        document.update(
            voters=voters[:1], pending_transitions={"cluster-1": restart["transition"]}
        )
        decision = reconcile(rotation_progress=True)["clusters"]["cluster-1"]
        assert decision["required_placement_survivors"] == {"17": ["1", "3", "4"]}


@pytest.mark.parametrize("voter_plan", [4], indirect=True)
@pytest.mark.parametrize(
    "fault", [None, "omitted", "extra", "outgoing", "generation", "raft"]
)
def test_joint_quepaxa_restart_requires_surviving_placements(
    voter_plan, rolling_plan, fault
):
    _, _, document, reconcile = rolling_plan
    _configure_handoff(voter_plan, rolling_plan, "quepaxa", True, False)
    restart = document["voters"][1]["restart"]
    during = restart["placement_during"]["17"]
    assert set(during) == {"1", "3", "4"}
    if fault == "omitted":
        del during["1"]
    elif fault == "extra":
        during["2"] = restart["placement_before"]["17"]["2"]
    elif fault == "outgoing":
        during["4"]["outgoing"] = ["1", "3"]
    elif fault == "generation":
        during["3"]["generation"] += 1
    elif fault == "raft":
        during["1"].update(membership_index=10, applied_index=12)
    result = reconcile(dependency_manifest=True)
    assert result["status"] == (evidence.UNVERIFIED if fault else evidence.CLEAR)
    assert ("dependency_manifest" in result) == (fault is None)
    document.update(voters=document["voters"][:2], final={})
    assert ("clusters" in reconcile(rotation_progress=True)) == (fault is None)


@pytest.mark.parametrize("voter_plan", [4], indirect=True)
@pytest.mark.parametrize(
    "fault",
    [
        "missing",
        "checksum",
        "app",
        "surplus",
        "missing_peer",
        "stale",
        "fork",
        "regression",
        "prior",
        "final",
        "missing_final",
        "incoming",
        "idle",
    ],
)
def test_quepaxa_handoff_checks_durable_apply(voter_plan, rolling_plan, fault):
    _, _, document, reconcile = rolling_plan
    _configure_handoff(voter_plan, rolling_plan, "quepaxa", True, False)
    row = document["voters"][1]["restart"]
    cuts = row["data_checkpoints"]
    if fault == "missing":
        del row["data_checkpoints"]
    elif fault == "checksum":
        raw = bytearray.fromhex(cuts["during"]["1"]["17"])
        raw[-1] ^= 1
        cuts["during"]["1"]["17"] = raw.hex()
    elif fault == "app":
        cuts["during"]["1"]["17"] = _checkpoint(21, app=8)
    elif fault == "surplus":
        cuts["during"]["2"] = cuts["before"]["2"]
    elif fault == "missing_peer":
        del cuts["during"]["1"]
    elif fault == "stale":
        cuts["after"]["2"] = cuts["before"]["2"]
    elif fault == "fork":
        cuts["after"]["2"]["17"] = _checkpoint(21, prefix=b"x")
    elif fault == "regression":
        cuts["before"]["3"]["17"] = _checkpoint(1)
    elif fault == "prior":
        cuts["before"]["2"]["17"] = _checkpoint(22)
        cuts["after"]["2"]["17"] = _checkpoint(22)
    elif fault == "final":
        document["final"]["cluster-1"]["data_checkpoints"]["4"]["17"] = _checkpoint(1)
    elif fault == "missing_final":
        del document["final"]["cluster-1"]["data_checkpoints"]
    elif fault == "incoming":
        cuts["before"]["4"]["17"] = _checkpoint(1)
    elif fault == "idle":
        cuts["before"] = deepcopy(cuts["after"])
    result = reconcile(dependency_manifest=True)
    assert result["status"] == (
        evidence.CLEAR if fault == "idle" else evidence.UNVERIFIED
    )
    assert ("dependency_manifest" in result) == (fault == "idle")
    document.update(voters=document["voters"][:2], final={})
    result = reconcile(rotation_progress=True)
    assert ("clusters" in result) == (fault in {"idle", "final", "missing_final"})


@pytest.mark.parametrize("voter_plan", [4], indirect=True)
@pytest.mark.parametrize("fault", ["behind", "prefix", "caught_up", "other_catalog"])
def test_quepaxa_retained_generation_gates_handoff(
    voter_plan, rolling_plan, tmp_path, fault
):
    from test_compacted_dependencies import write_selected_generation
    from test_verify_retained_backup_keys import history_transfer

    plan, reports, document, reconcile = rolling_plan
    pin, _ = _configure_handoff(voter_plan, rolling_plan, "quepaxa", True, False)
    scope = next(s for s in plan["scopes"] if s["id"] == "local")
    path = tmp_path / scope["inventory"]
    inventory = json.loads(path.read_bytes())
    local = reports["local"]
    local["directory_envelope_coverage"][0]["envelope_count"] += 1
    item = next(r for r in inventory["copies"] if r["ref"] == "generation")
    row = next(r for r in local["copies"] if r["ref"] == item["ref"])
    wal, _, package, selected = write_selected_generation(
        tmp_path / "replica/offline/group-17/node-1", 17
    )
    catalog = "62" if fault == "other_catalog" else "61"
    anchors = dict(
        quepaxa_generation=selected,
        quepaxa_package_sha256=hashlib.sha256(package.read_bytes()).hexdigest(),
    )
    item.update(
        path=str(wal.relative_to(tmp_path)),
        owner=f"quepaxa-wal/{catalog * 32}/7/17/1/1",
        **anchors,
    )
    row.update(quepaxa_transfer=history_transfer(group=17), **anchors)
    path.write_text(json.dumps(inventory))
    _bind_live_owners(voter_plan, {})
    if fault in ("prefix", "caught_up"):
        _add_placement_reports(pin, document, base_index=23)
        if fault == "caught_up":
            for peer in document["voters"][0]["restart"]["data_checkpoints"][
                "before"
            ].values():
                peer["17"] = _checkpoint(33, prefix=b"2")
    result = reconcile(dependency_manifest=True)
    allowed = fault in ("caught_up", "other_catalog")
    assert result["status"] == (evidence.CLEAR if allowed else evidence.UNVERIFIED), (
        result.get("fleet", {}).get("voter_recovery")
    )
    assert ("dependency_manifest" in result) == allowed
    if not allowed:
        reason = result["fleet"]["voter_recovery"]["reason"]
        assert ("progress" if fault == "behind" else "prefix") in reason
    document.update(voters=[], final={})
    progress = reconcile(rotation_progress=True)
    assert progress["status"] == evidence.PROGRESS, progress
    active = [
        u for u in progress["voter_key_index"]["new"] if "quepaxa_data_owner" in u
    ]
    assert len(active) == 4
    for use in active:
        assert use.get("quepaxa_recovery_floor") == (
            None if fault == "other_catalog" else dict(index=33, prefix="32" * 32)
        )


@pytest.mark.parametrize(
    "case",
    [
        "same",
        "wrong_prefix",
        "past_seal",
        "different_app",
        "other_catalog",
        "gap",
        "next_seal",
    ],
)
def test_quepaxa_generation_reconciles_remote_seal(inventories, tmp_path, case):
    from test_compacted_dependencies import write_selected_generation
    from test_verify_retained_backup_keys import history_transfer

    plan, reports, publish, now = inventories
    local = next(s for s in plan["scopes"] if s["id"] == "local")
    remote = deepcopy(local)
    remote.update(id="remote", inventory="remote.inventory", report="remote.json")
    plan["scopes"].append(remote)
    reports["remote"] = deepcopy(reports["local"])
    wal, selector, package, pin = write_selected_generation(
        tmp_path / "local/group-42/node-1-quepaxa-epoch-7", 42
    )
    anchors = dict(
        quepaxa_generation=pin,
        quepaxa_package_sha256=hashlib.sha256(package.read_bytes()).hexdigest(),
    )
    reports["local"]["copies"][0].update(**anchors, quepaxa_transfer=history_transfer())
    epoch = 10 if case in ("gap", "next_seal") else 7
    index = {"past_seal": 32, "gap": 35, "next_seal": 36}.get(case, 33)
    prefix = 51 if case in ("wrong_prefix", "other_catalog") else 50
    history = dict(
        manifest_sha256="da" * 32,
        node=4,
        voters=5,
        compacted=False,
        ready=dict(
            group=42,
            predecessor_epoch=epoch,
            plan_digest=[17] * 32,
            cut=dict(index=index, hash=[prefix] * 32),
        ),
    )
    reports["remote"]["copies"][0].update(
        expected_sha256="de" * 32, object_id="ed" * 16, quepaxa_history=history
    )
    for scope in (local, remote):
        name = scope["id"]
        report = reports[name]
        row = report["copies"][0]
        report["directory_envelope_coverage"][0].update(
            path=str(tmp_path / name), envelope_count=1
        )
        scope["scope"]["directory_envelope_roots"] = [str(tmp_path / name)]
        item = dict(
            ref=row["ref"], format="directory_key", sha256=row["expected_sha256"]
        )
        if scope is local:
            item.update(
                path=str(wal.relative_to(tmp_path)),
                owner=f"quepaxa-wal/{'ce' * 32}/2/42/7/1",
                **anchors,
            )
        else:
            catalog = "ab" if case == "other_catalog" else "ce"
            app = 3 if case == "different_app" else 2
            item.update(
                path="remote/wal/directory.key",
                owner=f"quepaxa-history-archive/{catalog * 32}/{app}/42/{epoch}/4",
                quepaxa_history=history,
            )
        raw = json.dumps(dict(version=1, copies=[item])).encode()
        (tmp_path / scope["inventory"]).write_bytes(raw)
        scope["inventory_sha256"] = report["inventory_sha256"] = hashlib.sha256(
            raw
        ).hexdigest()
    result = evidence.reconcile(publish(), lambda: now, dependency_manifest=True)
    allowed = case in ("same", "other_catalog", "next_seal")
    if case == "same":
        _assert_wal_files_survive_reconciliation(
            tmp_path,
            local,
            reports["local"],
            {
                selector: pin["selector_sha256"],
                package: anchors["quepaxa_package_sha256"],
            },
        )
    assert result["status"] == (evidence.CLEAR if allowed else evidence.UNVERIFIED), (
        result.get("scopes")
    )
    assert ("dependency_manifest" in result) == allowed
    if not allowed:
        assert set(result["fleet"]["unverified_scopes"]) == {"local", "remote"}


AZURE_KEY = "https://archive.vault.azure.net/keys/storage"
AZURE_VERSION = AZURE_KEY + "/" + "a" * 32


@pytest.fixture
def azure_retention(inventories, tmp_path):
    plan, reports, write, now = inventories
    scope = next(row for row in plan["scopes"] if row["id"] == "local")
    local = reports["local"]
    path = tmp_path / scope["inventory"]
    doc = json.loads(path.read_bytes())
    digest = "de" * 32
    doc["copies"].append(
        {"ref": "mirror", "format": "afe", "path": "mirror.afe", "sha256": digest}
    )
    local["copies"].append(
        {
            "ref": "mirror",
            "format": "afe",
            "expected_sha256": digest,
            "size_bytes": 128,
            "object_id": "ef" * 16,
            "wrapping_key_id": "active",
            "status": "verified_other_key",
        }
    )
    path.write_text(json.dumps(doc))
    scope["inventory_sha256"] = local["inventory_sha256"] = hashlib.sha256(
        path.read_bytes()
    ).hexdigest()
    plan["require_audit_pins"] = True
    scope["retiring_keys"].append(AZURE_VERSION)
    local["retiring_keys"] = [local.pop("retiring_key"), AZURE_VERSION]
    plan["fleet_retiring_keys"].append(AZURE_VERSION)
    identity = {
        "account": "fixturestore",
        "container": "archive",
        "audit_principal": "collector",
        "download_principal": "operator",
    }
    pin = dict(**identity, inventory="azure.inventory", report="azure.report")
    scope["azure_retention"] = [pin]
    rows = [
        {
            "name": "cold/one",
            "kind": kind,
            "revision": revision,
            "current": current,
            "deleted": deleted,
            "sha256": digest,
            "size_bytes": 128,
        }
        for kind, revision, current, deleted in (
            ("version", "v1", False, False),
            ("version", "v2", True, False),
            ("snapshot", "s1", False, True),
        )
    ]
    inventory = dict(
        version=1, **identity, copies=[dict(**r, ref="mirror") for r in rows]
    )
    report = dict(
        version=1,
        **identity,
        complete=True,
        downloads_verified=True,
        started_at=local["started_at"],
        completed_at=local["completed_at"],
        coverage=["current", "versions", "snapshots", "deleted"],
        account_key="platform",
        copies=[dict(**r, storage_key="platform") for r in rows],
    )

    def prepare():
        for field, data in (("inventory", inventory), ("report", report)):
            raw = json.dumps(data).encode()
            (tmp_path / pin[field]).write_bytes(raw)
            pin[field + "_sha256"] = hashlib.sha256(raw).hexdigest()
            if field == "inventory":
                report["inventory_sha256"] = pin["inventory_sha256"]
        for item in plan["scopes"]:
            item["report_sha256"] = hashlib.sha256(
                json.dumps(reports[item["id"]]).encode()
            ).hexdigest()
        return write()

    return plan, scope, pin, inventory, report, prepare, now


@pytest.mark.parametrize(
    "where", ["none", "account", "old", "current", "deleted", "other_version"]
)
def test_azure_retirement_dependencies(azure_retention, where):
    _, _, pin, _, report, prepare, now = azure_retention
    if where == "account":
        report["account_key"] = AZURE_VERSION
    elif where == "other_version":
        report["copies"][0]["storage_key"] = AZURE_KEY + "/" + "b" * 32
    elif where != "none":
        report["copies"][["old", "current", "deleted"].index(where)]["storage_key"] = (
            AZURE_VERSION
        )
    result = evidence.reconcile(prepare(), lambda: now, dependency_manifest=True)
    expected = (
        evidence.CLEAR if where in ("none", "other_version") else evidence.DEPENDENCY
    )
    assert result["status"] == expected, result["scopes"]
    scope = manifest_scopes(result)["local"]
    assert scope["azure_retention"][0]["copy_count"] == 3
    assert scope["azure_retention"][0]["report_sha256"] == pin["report_sha256"]
    copies = [row for row in scope["resources"] if "mirror_ref" in row["resource"]]
    assert {row["resource"]["revision"] for row in copies} == {"v1", "v2", "s1"}
    assert all("backup_recovery" not in row for row in copies)
    target = next(row for row in result["fleet"]["keys"] if row["key"] == AZURE_VERSION)
    assert target["status"] == expected
    if where == "deleted":
        assert target["dependencies"][0]["revision"] == "s1"
        assert target["dependencies"][0]["deleted"] is True


@pytest.mark.parametrize(
    "fault",
    [
        "omit",
        "duplicate",
        "coverage",
        "stale",
        "principal",
        "mirror",
        "digest",
        "size",
        "deleted",
        "heads",
        "no_key",
        "unversioned",
        "incomplete",
        "ambiguous",
        "changed",
    ],
)
def test_azure_retirement_requires_complete_inventory(
    azure_retention, fault, tmp_path, monkeypatch
):
    _, _, pin, inventory, report, prepare, now = azure_retention
    row = report["copies"][0]
    if fault == "omit":
        report["copies"].pop()
    elif fault == "duplicate":
        report["copies"].append(row)
    elif fault == "coverage":
        report["coverage"].remove("deleted")
    elif fault == "stale":
        report["started_at"] = "2001-01-01T00:00:00Z"
    elif fault == "principal":
        report["audit_principal"] = "other"
    elif fault == "mirror":
        inventory["copies"][0]["ref"] = "generation"
    elif fault == "digest":
        row["sha256"] = inventory["copies"][0]["sha256"] = "00" * 32
    elif fault == "size":
        row["size_bytes"] = True
    elif fault == "deleted":
        report["copies"][-1]["deleted"] = False
    elif fault == "heads":
        row["current"] = inventory["copies"][0]["current"] = True
    elif fault == "no_key":
        del row["storage_key"]
    elif fault == "unversioned":
        row["storage_key"] = AZURE_KEY
    elif fault == "incomplete":
        report["complete"] = 1
    elif fault == "ambiguous":
        row["kind"] = "blob"
    elif fault == "changed":
        change_during_first_scope(
            monkeypatch, lambda: (tmp_path / pin["report"]).write_text("{}")
        )
    result = evidence.reconcile(prepare(), lambda: now, dependency_manifest=True)
    assert result["status"] == evidence.UNVERIFIED
    assert result["fleet"]["unverified_scopes"] == ["local"]
    assert "dependency_manifest" not in result


@pytest.mark.parametrize("fault", [None, "principal", "duplicate", "legacy", "late"])
def test_azure_retirement_cold_restore(backup_plan, tmp_path, fault):
    plan, reports, _, recovery, _, publish, now = backup_plan
    local = reports["local"]
    entry = next(row for row in plan["scopes"] if row["id"] == "local")
    mirrors = [row for row in local["copies"] if row["ref"] in ("daily", "offline")]
    identity = {
        "account": "fixturestore",
        "container": "archive",
        "audit_principal": "collector",
        "download_principal": "other" if fault == "principal" else "operator",
    }
    pin = dict(**identity, inventory="azure.inventory", report="azure.report")
    entry["azure_retention"] = [pin]
    inventory = dict(version=1, **identity, copies=[])
    report = dict(
        version=1,
        **identity,
        complete=True,
        downloads_verified=True,
        started_at=local["started_at"],
        completed_at=local["completed_at"],
        coverage=["current", "versions", "snapshots", "deleted"],
        account_key="platform",
        copies=[],
    )
    if fault == "late":
        report["completed_at"] = now.strftime("%Y-%m-%dT%H:%M:%SZ")
    for i, mirror in enumerate(mirrors, 1):
        mirror["size_bytes"] = 128
        row = {
            "name": "backup",
            "kind": "version",
            "revision": f"v{i}",
            "current": i == 2,
            "deleted": False,
            "sha256": mirror["expected_sha256"],
            "size_bytes": 128,
        }
        inventory["copies"].append(
            dict(**row, ref="daily" if fault == "duplicate" else mirror["ref"])
        )
        report["copies"].append(dict(**row, storage_key=AZURE_VERSION))
    for field, data in (("inventory", inventory), ("report", report)):
        raw = json.dumps(data).encode()
        (tmp_path / pin[field]).write_bytes(raw)
        pin[field + "_sha256"] = hashlib.sha256(raw).hexdigest()
        if field == "inventory":
            report["inventory_sha256"] = pin["inventory_sha256"]
    plan["require_audit_pins"] = True
    for item in plan["scopes"]:
        item["report_sha256"] = hashlib.sha256(
            json.dumps(reports[item["id"]]).encode()
        ).hexdigest()
    if fault == "legacy":
        recovery["version"] = 1
    else:
        plan["backup_recovery"]["report_version"] = recovery["version"] = 2
        for i, row in enumerate(recovery["copies"][:2], 1):
            row["lite_scan"] = {
                "file_id": f"{i:032x}",
                "sha256": f"{i:064x}",
                "documents": 1,
                "cipher": "aes256-gcm",
                "envelope_cipher": "aes256-gcm",
                "wrapping_key_id": f"disposable-{i}",
            }
    result = evidence.reconcile(publish(), lambda: now, dependency_manifest=True)
    if fault:
        assert result["status"] == evidence.UNVERIFIED
        assert result["fleet"]["backup_recovery"]["status"] == evidence.UNVERIFIED
        assert "dependency_manifest" not in result
    else:
        assert result["status"] == evidence.CLEAR, result["scopes"]
        resources = manifest_scopes(result)["local"]["resources"]
        linked = {
            r["resource"]["mirror_ref"]: r
            for r in resources
            if "mirror_ref" in r["resource"]
        }
        assert set(linked) == {"daily", "offline"}
        for ref, row in linked.items():
            source = next(r for r in resources if r["resource"].get("ref") == ref)
            assert source["backup_recovery"]["lite_restore"]["documents"] == 1
            assert row["backup_recovery"] == source["backup_recovery"]
            assert row["sha256"] == source["sha256"]
            assert row["components"][:-1] == source["components"]
            assert row["components"][-1]["key_reference"] == AZURE_KEY


@pytest.mark.parametrize(
    "target", [AZURE_KEY, AZURE_KEY.upper() + "/", AZURE_VERSION.upper()]
)
def test_azure_retirement_matches_vault_family_and_normalized_id(
    azure_retention, target
):
    _, _, _, _, report, prepare, now = azure_retention
    report["copies"][0]["storage_key"] = AZURE_VERSION
    # The identifier selected by another scope must still match this copy.
    path = prepare()
    doc = json.loads(path.read_bytes())
    doc["fleet_retiring_keys"].append(target)
    other = next(row for row in doc["scopes"] if row["id"] == "s3")
    other["retiring_keys"].append(target)
    audit = path.parent / other["report"]
    data = json.loads(audit.read_bytes())
    data["retiring_keys"].append(target)
    audit.write_text(json.dumps(data))
    other["report_sha256"] = hashlib.sha256(audit.read_bytes()).hexdigest()
    path.write_text(json.dumps(doc))
    result = evidence.reconcile(path, lambda: now, dependency_manifest=True)
    assert result["status"] == evidence.DEPENDENCY, result["scopes"]
    match = next(row for row in result["fleet"]["keys"] if row["key"] == target)
    assert [row["revision"] for row in match["dependencies"]] == ["v1"]


@pytest.mark.parametrize(
    "fault", ["duplicate", "unpinned", "invalid_container", "empty", "wrong_scope"]
)
def test_azure_retirement_requires_trusted_pins(azure_retention, fault):
    _, _, _, _, _, prepare, now = azure_retention
    path = prepare()
    plan = json.loads(path.read_bytes())
    entry = next(row for row in plan["scopes"] if row["id"] == "local")
    if fault == "duplicate":
        entry["azure_retention"] *= 2
    elif fault == "unpinned":
        del plan["require_audit_pins"]
        for row in plan["scopes"]:
            del row["report_sha256"]
    elif fault == "invalid_container":
        entry["azure_retention"][0]["container"] = "archive/prefix"
    elif fault == "empty":
        entry["azure_retention"] = []
    elif fault == "wrong_scope":
        other = next(row for row in plan["scopes"] if row["id"] == "s3")
        other["azure_retention"] = entry.pop("azure_retention")
    path.write_text(json.dumps(plan))
    with pytest.raises(ValueError, match="Azure"):
        evidence.reconcile(path, lambda: now)


@pytest.mark.parametrize("conflict", [False, True])
def test_azure_retirement_account_default_across_containers(azure_retention, conflict):
    _, _, original, _, _, prepare, now = azure_retention
    path = prepare()
    plan = json.loads(path.read_bytes())
    entry = next(row for row in plan["scopes"] if row["id"] == "local")
    pin = {**original, "container": "empty"}
    entry["azure_retention"].append(pin)
    for field in ("inventory", "report"):
        document = json.loads((path.parent / original[field]).read_bytes())
        document.update(container="empty", copies=[])
        if field == "report":
            document["inventory_sha256"] = pin["inventory_sha256"]
            if conflict:
                document["account_key"] = AZURE_VERSION
        raw = json.dumps(document).encode()
        pin[field] = f"other.{field}"
        pin[field + "_sha256"] = hashlib.sha256(raw).hexdigest()
        (path.parent / pin[field]).write_bytes(raw)
    path.write_text(json.dumps(plan))
    result = evidence.reconcile(path, lambda: now, dependency_manifest=True)
    if conflict:
        assert result["status"] == evidence.UNVERIFIED
        assert result["fleet"]["unverified_scopes"] == ["local"]
        assert "dependency_manifest" not in result
    else:
        assert result["status"] == evidence.CLEAR
        scopes = manifest_scopes(result)["local"]["azure_retention"]
        assert [row["copy_count"] for row in scopes] == [3, 0]


@pytest.mark.skipif(not os.environ.get("ANTFLY_BIN"), reason="requires packaged CLI")
def test_azure_retirement_packaged_archive_mirror(tmp_path):
    """Only the provider listing is simulated. Audit and recover real AFE bytes."""
    import subprocess
    import sys
    from pathlib import Path

    cli = Path(os.environ["ANTFLY_BIN"]).resolve()
    scripts = Path(__file__).resolve().parent

    def run(*args):
        return subprocess.run(
            args, cwd=tmp_path, capture_output=True, check=True, timeout=90
        ).stdout

    def save(name, content):
        data = content if isinstance(content, bytes) else json.dumps(content).encode()
        (tmp_path / name).write_bytes(data)
        return hashlib.sha256(data).hexdigest()

    def utc():
        return datetime.now(UTC).strftime("%Y-%m-%dT%H:%M:%SZ")

    started = utc()
    for key in ("archive", "restore"):
        save(key, {"active": key, "keys": [{"id": key, "key": os.urandom(32).hex()}]})
        (tmp_path / key).chmod(0o600)
    document = {"message": "azure-retirement-private-marker"}
    save("batch", {"inserts": {"doc": document}})
    run(cli, "lite", "init", "source.aflite")
    run(cli, "lite", "batch", "source.aflite", "--file", "batch")
    run(cli, "lite", "run-until-idle", "source.aflite")
    run(
        cli,
        "lite",
        "backup",
        "source.aflite",
        "--out",
        "copy.afe",
        "--keyring",
        "archive",
    )
    payload = (tmp_path / "copy.afe").read_bytes()
    assert document["message"].encode() not in payload
    (tmp_path / "source.aflite").unlink()
    digest = hashlib.sha256(payload).hexdigest()
    inventory = {
        "inventory": "local.json",
        "inventory_sha256": save(
            "local.json",
            {
                "version": 1,
                "copies": [
                    {
                        "ref": "mirror",
                        "format": "afe",
                        "sha256": digest,
                        "path": "copy.afe",
                    }
                ],
            },
        ),
    }
    identity = {
        "account": "fixturestore",
        "container": "archive",
        "audit_principal": "collector",
        "download_principal": "operator",
    }
    copy = {
        "name": "daily",
        "kind": "version",
        "current": True,
        "deleted": False,
        "revision": "v1",
        "sha256": digest,
        "size_bytes": len(payload),
    }
    pin = {**identity, "inventory": "azure.inventory", "report": "azure.report"}
    pin["inventory_sha256"] = save(
        pin["inventory"],
        {**identity, "version": 1, "copies": [{**copy, "ref": "mirror"}]},
    )
    pin["report_sha256"] = save(
        pin["report"],
        {
            **identity,
            "version": 1,
            "copies": [{**copy, "storage_key": AZURE_VERSION}],
            "account_key": "platform",
            "started_at": started,
            "completed_at": utc(),
            "complete": True,
            "downloads_verified": True,
            "inventory_sha256": pin["inventory_sha256"],
            "coverage": ["current", "versions", "snapshots", "deleted"],
        },
    )
    audit = run(
        sys.executable,
        scripts / "verify_retained_backup_keys.py",
        "local.json",
        "--antfly",
        cli,
        "--archive-keyring",
        tmp_path / "archive",
        "--retiring-key",
        AZURE_VERSION,
        "--require-key-descriptors",
    )
    scope = {
        **inventory,
        "id": "local",
        "audit": evidence.LOCAL,
        "scope": {"repository_roots": [], "directory_envelope_roots": []},
        "report": "local.audit",
        "report_sha256": save("local.audit", audit),
        "retiring_keys": [AZURE_VERSION],
        "retiring_archive_ciphers": [],
        "azure_retention": [pin],
        "key_dependency_version": 1,
        "retained_roots": {
            str(tmp_path / "copy.afe"): {"kind": "afe", "refs": ["mirror"]}
        },
    }
    probe = {
        "archive_keyring": "archive",
        "file_keyring": "restore",
        "document_key": "doc",
        "document_sha256": canonical_json_sha256(document),
    }
    save(
        "restore.plan",
        {
            "version": 1,
            "recovery_identity": "operator",
            "scopes": {"local": {**inventory, "probes": {"mirror": probe}}},
        },
    )
    recover = (
        sys.executable,
        scripts / "verify_local_backup_recovery.py",
        "restore.plan",
        "--antfly",
        cli,
        "--scratch-dir",
        tmp_path,
    )
    receipt = run(*recover)
    save(
        "plan",
        {
            "version": 3,
            "not_before": started,
            "valid_until": (datetime.now(UTC) + timedelta(minutes=5)).strftime(
                "%Y-%m-%dT%H:%M:%SZ"
            ),
            "fleet_retiring_keys": [AZURE_VERSION],
            "scopes": [scope],
            "backup_recovery": {
                "path": "receipt",
                "lite_probes": {
                    "local": {
                        "mirror": canonical_json_sha256(
                            {
                                "document_key": probe["document_key"],
                                "document_sha256": probe["document_sha256"],
                            }
                        )
                    }
                },
                "sha256": save("receipt", receipt),
                "report_version": 2,
                "recovery_identity": "operator",
            },
        },
    )
    result = evidence.reconcile(
        tmp_path / "plan", lambda: datetime.now(UTC), dependency_manifest=True
    )
    assert result["status"] == evidence.DEPENDENCY, result
    assert result["fleet"]["backup_recovery"]["status"] == "verified"
    assert result["fleet"]["keys"][0]["dependencies"][0]["revision"] == "v1"
    resources = manifest_scopes(result)["local"]["resources"]
    (revision,) = [r for r in resources if r["resource"].get("mirror_ref") == "mirror"]
    proof = revision["backup_recovery"]
    assert revision["sha256"] == digest
    assert (
        proof["report_sha256"]
        == hashlib.sha256((tmp_path / "receipt").read_bytes()).hexdigest()
    )
    assert proof["lite_restore"] == {"documents": 1}
    # A damaged download must not issue even a partial recovery receipt.
    (tmp_path / "copy.afe").write_bytes(payload[:-1] + bytes([payload[-1] ^ 1]))
    with pytest.raises(subprocess.CalledProcessError) as failed:
        run(*recover)
    assert failed.value.returncode == 2
    assert not failed.value.stdout


@pytest.mark.parametrize("role", ["base", "segment"])
@pytest.mark.parametrize(
    "target,reference,version,status",
    [
        (AZURE_VERSION, AZURE_KEY.upper() + "/", "A" * 32, evidence.DEPENDENCY),
        (AZURE_KEY.upper(), AZURE_KEY, "b" * 32, evidence.DEPENDENCY),
        (AZURE_VERSION, AZURE_KEY, "b" * 32, evidence.CLEAR),
        (AZURE_VERSION, AZURE_KEY, "latest", evidence.UNVERIFIED),
        (AZURE_VERSION, AZURE_VERSION, "b" * 32, evidence.UNVERIFIED),
    ],
)
def test_tenant_vault_key_retirement(
    inventories, tmp_path, role, target, reference, version, status
):
    plan, reports, write, now = inventories
    plan["fleet_retiring_keys"].append(target)
    next(s for s in plan["scopes"] if s["id"] == "s3")["retiring_keys"].append(target)
    reports["s3"]["retiring_keys"].append(target)
    add_tenant_backup(
        plan,
        tmp_path,
        change=lambda r: r[role].update(key_reference=reference, key_version=version),
    )
    result = evidence.reconcile(write(), lambda: now, dependency_manifest=True)
    key = next(k for k in result["fleet"]["keys"] if k["key"] == target)
    assert key["status"] == status, result["scopes"]


@pytest.mark.parametrize("scope", ["ebs", "vaults", "s3"])
def test_fleet_rejects_unconfirmed_aws_evidence_even_with_clear_status(
    inventories, scope
):
    _, reports, write, now = inventories
    assert reports[scope]["status"] == evidence.CLEAR
    reports[scope]["incomplete_reasons"] = ["confirmation_failed"]
    result = evidence.reconcile(write(), lambda: now)
    assert result["status"] == evidence.UNVERIFIED
    assert scope in result["fleet"]["unverified_scopes"]


@pytest.mark.parametrize("field", ["inventory", "report"])
def test_native_gcs_reads_exact_preflight_generation(
    native_gcs_fleet, tmp_path, monkeypatch, field
):
    entry, _, _, _, prepare, now = native_gcs_fleet
    path = prepare()
    original = evidence.gcs_native.match_copies
    target = tmp_path / entry["native_copy_checks"][0][field]

    def swap(*args, **kwargs):
        replace_identical(target)
        with pytest.raises(ValueError, match="changed before reading"):
            original(*args, **kwargs)
        raise ValueError("changed GCS supplement")

    monkeypatch.setattr(evidence.gcs_native, "match_copies", swap)
    result = evidence.reconcile(path, lambda: now, dependency_manifest=True)
    assert result["status"] == evidence.UNVERIFIED
    assert result["fleet"]["unverified_scopes"] == ["gcs"]
    assert "dependency_manifest" not in result


@pytest.mark.parametrize("field", ["inventory", "base", "segment"])
def test_tenant_reads_exact_preflight_generation(
    inventories, tmp_path, monkeypatch, field
):
    plan, _, write, now = inventories
    pin = add_tenant_backup(plan, tmp_path)
    original = evidence.tenant_backups.verify_chains

    def swap(*args, **kwargs):
        replace_identical(tmp_path / pin[field])
        with pytest.raises(ValueError, match="changed since preflight"):
            list(original(*args, **kwargs))
        raise ValueError("changed tenant supplement")

    monkeypatch.setattr(evidence.tenant_backups, "verify_chains", swap)
    result = evidence.reconcile(write(), lambda: now, dependency_manifest=True)
    assert result["status"] == evidence.UNVERIFIED
    assert result["fleet"]["unverified_scopes"] == ["local"]
    assert "dependency_manifest" not in result


def _standby_seed_scope(
    backup_plan, tmp_path, name, fmt, fault=None, *, kind="capture"
):
    metadata = fmt == "metadata_seed"
    validated = "metadata_validated" if metadata else "credentials_validated"
    plan, reports, *_ = backup_plan
    entry = deepcopy(next(s for s in plan["scopes"] if s["id"] == "local"))
    entry.update(id=name, report=f"{name}.json", inventory=f"{name}.inventory.json")
    entry["scope"] = {"directory_envelope_roots": [], "repository_roots": []}
    item = dict(ref="seed", format=fmt, generation="ha-1", topology_sha256="8f" * 32)
    entry["retained_roots"] = {
        str(tmp_path.resolve()): {"kind": kind, "refs": ["seed"]}
    }
    seed = (
        tmp_path.resolve()
        / "generations/ha-1"
        / ("content" if kind == "capture" else "")
        / ("standalone-metadata.afe" if metadata else "auth/auth-seed.afe")
    )
    inventory = tmp_path / entry["inventory"]
    digest = ("71" if metadata else "72") * 32
    inventory.write_text(
        json.dumps(
            {
                "version": 1,
                "copies": [dict(**item, path=str(seed), sha256=digest, size_bytes=256)],
                "standby_roots": {
                    str(tmp_path.resolve()): {"kind": kind, "seed_count": 1}
                },
            }
        )
    )
    row = dict(
        **item,
        expected_sha256=digest,
        object_id="ab" * 16,
        size_bytes=256,
        payload_bytes=100,
        wrapping_key_id="previous",
        archive_cipher="aes256-gcm",
        envelope_cipher="aes256-gcm",
        status="verified_other_key",
    )
    row[validated] = True
    if metadata:
        row["manifest_bytes"] = 8
        row["checkpoint_sha256"] = hashlib.sha256(b"metadata checkpoint").hexdigest()
    if fault == "generation":
        row["generation"] = "ha-2"
    elif fault == "topology":
        row["topology_sha256"] = "ab" * 32
    elif fault == "unchecked_credentials":
        row[validated] = 1
    elif fault == "missing_validation":
        del row[validated]
    elif fault == "omitted_topology":
        del row["topology_sha256"]
    elif fault == "size":
        row["size_bytes"] += 1
    if fault != "descriptor":
        row["key_dependency"] = dict(
            version=1,
            revision=1,
            key_reference="previous",
            key_version=None,
            cipher="aes256-gcm",
            role="backup_stream",
            recovery="restore_and_read",
            scope="antfly/standby/metadata-seed/v1"
            if metadata
            else "antfly/standby/auth-seed/v1",
            member=hashlib.sha256(row["generation"].encode()).hexdigest(),
        )
    audit = deepcopy(reports["local"])
    audit.update(directory_envelope_coverage=[], copies=[row])
    audit["inventory_sha256"] = entry["inventory_sha256"] = hashlib.sha256(
        inventory.read_bytes()
    ).hexdigest()
    return entry, audit


@pytest.mark.parametrize(
    "fault",
    [
        None,
        "generation",
        "descriptor",
        "missing_inventory",
        "topology",
        "omitted_topology",
        "unchecked_credentials",
        "missing_validation",
        "size",
    ],
)
@pytest.mark.parametrize("metadata", [False, True])
def test_standby_auth_retirement_requires_pinned_generation(
    backup_plan, tmp_path, fault, metadata
):
    fmt = "metadata_seed" if metadata else "auth_seed"
    plan, reports, _, _, _, publish, now = backup_plan
    entry, audit = _standby_seed_scope(backup_plan, tmp_path, "standby", fmt, fault)
    if fault == "missing_inventory":
        del entry["inventory"]
        with pytest.raises(ValueError, match="pinned inventory"):
            evidence.match_report(
                entry, audit, evidence.timestamp(plan["not_before"]), now, now, None
            )
        return
    reports["standby"] = audit
    plan["scopes"].append(entry)
    result = evidence.reconcile(publish(), lambda: now)
    if fault:
        assert result["status"] == evidence.UNVERIFIED, result
        return
    assert result["status"] == evidence.DEPENDENCY, result
    assert result["fleet"]["backup_recovery"]["copy_count"] == 2
    previous = next(k for k in result["fleet"]["keys"] if k["key"] == "previous")
    assert previous["dependencies"] == [
        {"scope_id": "standby", "ref": "seed", "format": fmt}
    ]


@pytest.mark.parametrize("change", ["topology", "role"])
def test_fleet_requires_one_topology_for_standby_seed_pair(
    backup_plan, tmp_path, change
):
    plan, reports, _, _, _, publish, now = backup_plan
    for name in ("auth", "metadata"):
        entry, audit = _standby_seed_scope(backup_plan, tmp_path, name, name + "_seed")
        plan["scopes"].append(entry)
        reports[name] = audit
    assert evidence.reconcile(publish(), lambda: now)["status"] == evidence.DEPENDENCY

    # Each audit still matches its own approved seed and credentials. The
    # two roles share one topology file in this retained standby generation.
    path = tmp_path / entry["inventory"]
    document = json.loads(path.read_bytes())
    item = document["copies"][0]
    if change == "topology":
        item["topology_sha256"] = audit["copies"][0]["topology_sha256"] = "8e" * 32
    else:
        # Both inventories pass alone, yet no root can act as both an
        # activation target and a capture namespace at the same time.
        root = str(tmp_path.resolve())
        entry["retained_roots"][root]["kind"] = "activation"
        document["standby_roots"][root]["kind"] = "activation"
        item["path"] = item["path"].replace("/ha-1/content/", "/ha-1/")
    path.write_text(json.dumps(document))
    entry["inventory_sha256"] = audit["inventory_sha256"] = hashlib.sha256(
        path.read_bytes()
    ).hexdigest()
    result = evidence.reconcile(publish(), lambda: now, dependency_manifest=True)
    assert result["status"] == evidence.UNVERIFIED
    assert set(result["fleet"]["unverified_scopes"]) == {"auth", "metadata"}
    assert "dependency_manifest" not in result


@pytest.mark.parametrize(
    "kind,location,pending",
    [
        ("capture", ".capturing-next/content", True),
        ("capture", "generations/.gc-old/content", True),
        ("activation", "generations/.installing-next", True),
        ("activation", "live-generations/.installing-next/metadata", True),
        ("activation", "generations/.gc-old", True),
        ("activation", "live-generations/.gc-old/metadata", True),
        ("capture", "detached/.capturing-next/content", False),
        ("capture", "generations/ha-1/content/.gc-old", False),
        ("capture", "live-generations/.installing-next", False),
        ("activation", "live-generations/ha-1/.installing-next", False),
        ("activation", "generations/.installingnext", False),
    ],
)
def test_fleet_reconciles_detached_copy_against_standby_root(
    backup_plan, tmp_path, kind, location, pending
):
    plan, reports, voters, backups, _, publish, now = backup_plan
    standby, reports["standby"] = _standby_seed_scope(
        backup_plan, tmp_path, "standby", "auth_seed", kind=kind
    )
    # Both audits have valid pins. One has independently recovered a detached
    # backup, while the standby audit observed a settled generation tree.
    local = next(s for s in plan["scopes"] if s["id"] == "local")
    path = tmp_path / local["inventory"]
    document = json.loads(path.read_bytes())
    offline = next(row for row in document["copies"] if row["ref"] == "offline")
    offline["path"] = str(tmp_path / location / "offline.afe")
    roots = _fixture_roots(tmp_path, daily="afe", offline="afe")
    roots[offline["path"]] = roots.pop(str(tmp_path / "offline.afe"))
    local["retained_roots"] = roots
    path.write_text(json.dumps(document))
    pin = hashlib.sha256(path.read_bytes()).hexdigest()
    local["inventory_sha256"] = reports["local"]["inventory_sha256"] = pin
    for item in (*voters, *backups["copies"]):
        item["inventory_sha256"] = pin
    plan["scopes"].append(standby)
    result = evidence.reconcile(publish(), lambda: now, dependency_manifest=True)
    previous = next(k for k in result["fleet"]["keys"] if k["key"] == "previous")
    assert previous["dependencies"] == [
        {"scope_id": "standby", "ref": "seed", "format": "auth_seed"}
    ]
    if pending:
        assert result["status"] == evidence.UNVERIFIED, result
        assert set(result["fleet"]["unverified_scopes"]) == {"standby", "local"}
        assert {k["status"] for k in result["fleet"]["keys"]} == {evidence.UNVERIFIED}
        assert "dependency_manifest" not in result
    else:
        assert result["status"] == evidence.DEPENDENCY, result
        assert result["fleet"]["unverified_scopes"] == []
        assert "dependency_manifest" in result


def test_fleet_rejects_even_an_empty_archive_under_pending_standby_capture(
    backup_plan, tmp_path
):
    plan, reports, _, _, _, publish, now = backup_plan
    standby, reports["standby"] = _standby_seed_scope(
        backup_plan, tmp_path, "standby", "auth_seed"
    )
    # No resource uses the retiring key. Verify the interruption alone blocks
    # retirement regardless of which inventory arrived first.
    seed = reports["standby"]["copies"][0]
    seed["wrapping_key_id"] = seed["key_dependency"]["key_reference"] = "new"
    plan["scopes"].insert(0, standby)
    local = next(s for s in plan["scopes"] if s["id"] == "local")
    roots = local["retained_roots"] = _fixture_roots(
        tmp_path, daily="afe", offline="afe"
    )
    assert evidence.reconcile(publish(), lambda: now)["status"] == evidence.CLEAR
    # An empty archive walk still proves the directory itself exists.
    archive = tmp_path / ".capturing-next/archives"
    archive.mkdir(parents=True)
    roots[str(archive)] = {"kind": "archives", "refs": []}
    result = evidence.reconcile(publish(), lambda: now, dependency_manifest=True)
    assert result["status"] == evidence.UNVERIFIED, result
    assert set(result["fleet"]["unverified_scopes"]) == {"standby", "local"}
    assert "dependency_manifest" not in result


def test_standby_interruption_distinguishes_destroyed_and_retained_envelopes(tmp_path):
    root = ("retained_root_role", tmp_path)
    location = tmp_path / "live-generations/.installing-next/old/directory.key"
    member = ("retained_envelope", location, "03" * 32)
    bindings = {root: "activation", member: "02" * 32}
    assert set(evidence.inventory_walk_conflicts(bindings, set())) == {root, member}
    # A verified absence under the same prefix is consistent with a settled tree.
    absent = ("retained_absence", location)
    bindings = {root: "activation", absent: None}
    assert not list(evidence.inventory_walk_conflicts(bindings, set()))


@pytest.mark.parametrize("change", ["absent", "empty", "activation", "root", "ref"])
def test_fleet_requires_separate_standby_root_approval(backup_plan, tmp_path, change):
    plan, reports, _, _, _, publish, now = backup_plan
    scope, reports["seed"] = _standby_seed_scope(
        backup_plan, tmp_path, "seed", "auth_seed"
    )
    plan["scopes"].append(scope)
    roots = scope["retained_roots"]
    key = str(tmp_path.resolve())
    if change == "absent":
        del scope["retained_roots"]
    elif change == "empty":
        roots.clear()
    elif change == "activation":
        roots[key]["kind"] = "activation"
    elif change == "root":
        roots[str(tmp_path.resolve() / "elsewhere")] = roots.pop(key)
    elif change == "ref":
        roots[key]["refs"] = ["other"]
    result = evidence.reconcile(publish(), lambda: now, dependency_manifest=True)
    assert result["status"] == evidence.UNVERIFIED, result
    assert result["fleet"]["unverified_scopes"] == ["seed"]
    assert "dependency_manifest" not in result
