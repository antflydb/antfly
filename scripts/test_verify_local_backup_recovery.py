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

"""Local recovery must prove every audited copy, including duplicate ciphertext."""

import hashlib
import json

import pytest
import verify_local_backup_recovery as local
from recovery import drills
from recovery.native_primary import rows_digest


def write(path, data):
    path.write_text(json.dumps(data))
    return hashlib.sha256(path.read_bytes()).hexdigest()


def valid_restore(prepared):
    return dict(
        file_protection=valid_scan(),
        file_key_required=True,
        lite_probe_sha256=prepared.lite_probe_sha256,
    )


def valid_scan():
    return dict(
        file_id="ab" * 16,
        wrapping_key_id="test",
        cipher="aes256-gcm",
        envelope_cipher="aes256-gcm",
        documents=1,
        sha256="12" * 32,
    )


@pytest.fixture
def files(tmp_path):
    (tmp_path / "archive").touch()
    (tmp_path / "destination").touch()
    source = tmp_path / "copy.afe"
    source.write_bytes(b"retained")
    inventory = tmp_path / "inventory.json"
    row = {
        "ref": "one",
        "path": source.name,
        "format": "afe",
        "sha256": hashlib.sha256(source.read_bytes()).hexdigest(),
    }
    pin = write(inventory, {"version": 1, "copies": [row]})
    check = {
        "file_keyring": "destination",
        "archive_keyring": "archive",
        "document_key": "doc",
        "document_sha256": "a" * 64,
    }
    scope = {
        "inventory": inventory.name,
        "inventory_sha256": pin,
        "probes": {"one": check},
    }
    plan = tmp_path / "plan.json"

    def run():
        write(
            plan,
            {"version": 1, "recovery_identity": "drill", "scopes": {"local": scope}},
        )
        return local.main(
            [
                str(plan),
                "--antfly",
                __file__,
                "--scratch-dir",
                str(tmp_path),
            ]
        )

    return scope, inventory, row, run


@pytest.mark.parametrize("scan", [None, {}, dict(valid_scan(), documents=0)])
def test_missing_scan_never_publishes(files, scan, capsys, monkeypatch):
    *_, run = files
    monkeypatch.setattr(
        local,
        "recover_copy",
        lambda options, prepared, observed: dict(
            valid_restore(prepared), file_protection=scan
        ),
    )
    assert run() == 2
    result = capsys.readouterr()
    assert not result.out and "unverified" in result.err


@pytest.mark.parametrize(
    "fault",
    ["missing", "extra", "digest", "duplicate", "replaced", "native", "managed"],
)
def test_incomplete_local_recovery_never_publishes(files, fault, capsys, monkeypatch):
    scope, inventory, row, run = files

    def unexpected(*args):
        pytest.fail("invalid scope reached recovery")

    if fault == "missing":
        scope["probes"].clear()
    elif fault == "extra":
        scope["probes"]["other"] = {}
    elif fault == "digest":
        scope["inventory_sha256"] = "b" * 64
    elif fault == "duplicate":
        scope["inventory_sha256"] = write(
            inventory, {"version": 1, "copies": [row, row]}
        )
    elif fault == "replaced":

        def change(options, prepared, observed):
            inventory.write_text("{}")
            return valid_restore(prepared)

        monkeypatch.setattr(local, "recover_copy", change)
    elif fault == "native":
        row["format"] = "native_repository"
        scope["inventory_sha256"] = write(inventory, {"version": 1, "copies": [row]})
    else:
        row.update(format="managed_afe", tables=["private"])
        scope["inventory_sha256"] = write(inventory, {"version": 1, "copies": [row]})
    if fault in {"missing", "extra", "digest", "duplicate"}:
        monkeypatch.setattr(local, "recover_copy", unexpected)
    assert run() == 2
    result = capsys.readouterr()
    assert not result.out and "unverified" in result.err


@pytest.mark.parametrize(
    ("section", "field", "value"),
    [
        (None, None, None),
        ("report", "scope_id", "other"),
        ("report", "recovery_identity", "writer"),
        ("report", "recovered_at", "2999-01-01T00:00:00Z"),
        ("staged", "inventory_sha256", "a" * 64),
        ("staged", "ref", "duplicate"),
        ("staged", "generation_sha256", "ce" * 32),
        ("probe", "generation_sha256", "0" * 64),
        ("probe", "generation_sha256", None),
        ("probe", "successor_document_sha256", None),
        ("probe", "successor_document_sha256", "0" * 64),
        ("report", "written", None),
        ("report", "reopened", None),
        ("written", "document_version", 7),
        ("written", "document_sha256", "a" * 64),
        ("written", "processes", {"data": "3", "metadata": "7"}),
        ("reopened", "processes", {"data": "5", "metadata": "1"}),
        ("reopened", "processes", {"data": "5", "metadata": "3"}),
        ("reopened", "processes", {"data": "5"}),
        ("reopened", "document_version", 9),
        ("reopened", "document_version", True),
        ("reopened", "document_key", "other"),
        ("reopened", "document_sha256", "b" * 64),
        ("staged", "manifest_policy_generation", True),
        ("staged", "manifest_trust", {}),
        ("staged", "verified_object_count", 1),
        ("job", "manifest_policy_generation", 2),
        ("job", "manifest_repository_id", "ef" * 32),
        ("job", "manifest_mldsa_key_sha256", "ba" * 32),
        ("job", "manifest_slhdsa_key_sha256", "ef" * 32),
        ("job", "manifest_slhdsa_key_sha256", None),
        ("job", "destination_primary_key_policy_id", "a" * 32),
        ("job", "native_manifest_sha256", "f" * 64),
        ("job", "idempotency_key", "other"),
        ("job", "table_name", "other"),
        ("job", "completed_table_count", True),
        ("job", "durability_pending_table_count", 1),
        ("job", "result", {"restore": "committed", "durability": "pending"}),
        ("before", "document_key", "other"),
        ("before", "document_sha256", "f" * 64),
        ("before", "processes", {"data": "1"}),
        ("after", "document_version", 8),
        ("after", "document_sha256", "b" * 64),
        ("after", "processes", {"data": "3"}),
        ("after", "processes", {"data": "2", "metadata": "4"}),
        ("after", "processes", {"data": "3", "metadata": "3"}),
        ("probe", "report_sha256", "b" * 64),
    ],
)
def test_native_recovery_requires_pinned_cold_observations(
    files, capsys, monkeypatch, section, field, value
):
    scope, inventory, row, run = files
    portable = dict(row, ref="portable")
    scope["probes"]["portable"] = scope["probes"]["one"]
    row.update(
        format="native_repository",
        path="repository",
        policy="policy",
        signature_set="signatures",
        manifest_trust=dict(
            repository_id="ab" * 32,
            generation=1,
            mldsa_key_sha256="dc" * 32,
            slhdsa_key_sha256="ea" * 32,
            signature_set_sha256="14" * 32,
        ),
    )
    pin = write(inventory, {"version": 1, "copies": [portable, row]})
    recovered = []

    def recover_portable(options, prepared, observed):
        recovered.append(prepared.source.name)
        return valid_restore(prepared)

    monkeypatch.setattr(local, "recover_copy", recover_portable)
    scope["inventory_sha256"] = pin
    from recovery.native import document_digest

    document = dict(document_key="row", document_sha256=document_digest({"value": 7}))
    successor = dict(document_key="row", document_sha256=document_digest({"value": 8}))
    destination = dict(
        table_name="restored",
        idempotency_key="restore-1",
        destination_primary_key_policy_id="b" * 32,
        manifest_policy_generation=1,
    )
    report = dict(
        version=1,
        recovery_identity="drill",
        scope_id="local",
        recovered_at="2025-01-01T00:00:00Z",
        staged=dict(
            version=1,
            status="staged",
            reference_revision=dict(generation=1, updated_at_unix_ns=123),
            inventory_sha256=pin,
            manifest_sha256=row["sha256"],
            generation_sha256="ed" * 32,
            ref="one",
            backup_id="signed",
            manifest_policy_generation=1,
            manifest_trust=row["manifest_trust"],
            verified_object_count=2,
        ),
        job=dict(
            **destination,
            job_id="123",
            backup_id="signed",
            native_manifest_sha256=row["sha256"],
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
        before=dict(
            **document, document_version=7, processes=dict(data="1", metadata="2")
        ),
        after=dict(
            **document, document_version=7, processes=dict(data="3", metadata="4")
        ),
        written=dict(
            **successor, document_version=8, processes=dict(data="3", metadata="4")
        ),
        reopened=dict(
            **successor, document_version=8, processes=dict(data="5", metadata="6")
        ),
    )
    if section == "report":
        report[field] = value
    elif section and section != "probe":
        report[section][field] = value
    # The controller must see the same refusal as offline replay before
    # reading protected rows or taking the repository and voters offline.
    expected = dict(
        **destination,
        **document,
        successor_document_sha256=successor["document_sha256"],
        voters=["metadata", "data"],
        generation_sha256="ed" * 32,
    )
    if (
        section in {"job", "staged", "before", "after", "written", "reopened"}
        and field != "document_key"
    ):
        from recovery.native import drill

        calls = []

        def restore():
            calls.append("restore")
            return report["job"]

        def restart():
            calls.append("restart")

        def current():
            if "reopen" in calls:
                return report["reopened"]
            if "write" in calls:
                return report["written"]
            return report["after" if "restart" in calls else "before"]

        def read(key):
            calls.append("read")
            digest = current()["document_sha256"]
            value = {
                document["document_sha256"]: 7,
                successor["document_sha256"]: 8,
            }.get(digest, 9)
            return {"value": value}, current()["document_version"]

        with pytest.raises(ValueError):
            drill(
                identity="drill",
                scope_id="local",
                staged=report["staged"],
                restore=restore,
                voters=lambda: current()["processes"],
                read=read,
                expected=expected,
                inventory_sha256=pin,
                copy=row,
                detach_and_restart=restart,
                write_successor=lambda key: calls.append("write"),
                restart=lambda: calls.append("reopen"),
            )
        expected_calls = {
            "staged": [],
            "job": ["restore"],
            "before": ["restore", "read"],
            "after": ["restore", "read", "restart", "read"],
            "written": ["restore", "read", "restart", "read", "write", "read"],
            "reopened": [
                "restore",
                "read",
                "restart",
                "read",
                "write",
                "read",
                "reopen",
                "read",
            ],
        }[section]
        if field == "processes":
            expected_calls.pop()  # Reject the voter set before reading the row.
        assert calls == expected_calls
    probe = scope["probes"]["one"] = dict(
        **expected,
        report="native.json",
        report_sha256=write(inventory.parent / "native.json", report),
    )
    if section == "probe":
        probe[field] = value
    if section:
        assert run() == 2
        assert not capsys.readouterr().out
    else:
        assert run() == 0
        copies = json.loads(capsys.readouterr().out)["copies"]
        assert [item["source"]["ref"] for item in copies] == ["portable", "one"]
        assert copies[1]["recovered_at"] == report["recovered_at"]
    assert recovered == ([] if section else ["copy.afe"])


@pytest.mark.parametrize(
    "fault",
    [
        "pending",
        "ambiguous",
        "absent",
        "wrong_target",
        "inconsistent_policy",
        "reused_signature",
        "empty_sibling_manifest",
        "missing_sibling_revision",
        "invalid_sibling_generation",
        "invalid_target_timestamp",
        "invalid_sibling_name",
        "unchanged_write",
        "missing_write",
    ],
)
def test_batch_receipt_rejected_before_native_restore(fault):
    from recovery.native import drill

    trust = dict(
        repository_id="ab" * 32,
        generation=1,
        mldsa_key_sha256="dc" * 32,
        slhdsa_key_sha256="ea" * 32,
        signature_set_sha256="14" * 32,
    )
    inventory = "1a" * 32
    first = dict(
        version=1,
        status="staged",
        reference_revision=dict(generation=1, updated_at_unix_ns=123),
        inventory_sha256=inventory,
        ref="one",
        backup_id="daily",
        manifest_sha256="ab" * 32,
        generation_sha256="ed" * 32,
        manifest_policy_generation=1,
        manifest_trust=dict(trust, signature_set_sha256="15" * 32),
        verified_object_count=2,
    )
    second = dict(
        first,
        ref="two",
        backup_id="weekly",
        manifest_trust=trust,
        manifest_sha256="bc" * 32,
        generation_sha256="ef" * 32,
    )
    batch = dict(
        version=1,
        status="staged",
        inventory_sha256=inventory,
        blob_count=3,
        generations=[first, second],
    )
    copy = dict(ref="two", sha256=second["manifest_sha256"], manifest_trust=trust)
    expected = dict(
        table_name="restored",
        idempotency_key="job",
        destination_primary_key_policy_id="ac" * 16,
        manifest_policy_generation=1,
        document_key="doc",
        document_sha256="dc" * 32,
        voters=["a"],
        generation_sha256=second["generation_sha256"],
        successor_document_sha256="ac" * 32,
    )
    if fault == "pending":
        batch["status"] = "pending"
    elif fault == "ambiguous":
        first["ref"] = "two"
    elif fault == "absent":
        copy["ref"] = "unknown"
    elif fault == "missing_sibling_revision":
        del first["reference_revision"]
    elif fault == "invalid_sibling_generation":
        first["reference_revision"] = dict(generation=True, updated_at_unix_ns=123)
    elif fault == "invalid_target_timestamp":
        second["reference_revision"] = dict(generation=2, updated_at_unix_ns=2**127)
    elif fault == "invalid_sibling_name":
        first["backup_id"] = ".."
    elif fault == "wrong_target":
        expected["generation_sha256"] = first["generation_sha256"]
    elif fault == "unchanged_write":
        expected["successor_document_sha256"] = expected["document_sha256"]
    elif fault == "missing_write":
        del expected["successor_document_sha256"]
    elif fault == "reused_signature":
        first["manifest_trust"] = trust
    elif fault == "empty_sibling_manifest":
        first["manifest_sha256"] = hashlib.sha256(b"").hexdigest()
    else:
        first["manifest_trust"]["slhdsa_key_sha256"] = "ff" * 32

    def unexpected(*args):
        pytest.fail("invalid staging selection reached the recovery controller")

    with pytest.raises(ValueError):
        drill(
            identity="disposable",
            scope_id="local",
            staged=batch,
            restore=unexpected,
            voters=unexpected,
            read=unexpected,
            expected=expected,
            inventory_sha256=inventory,
            copy=copy,
            detach_and_restart=unexpected,
            write_successor=unexpected,
            restart=unexpected,
        )


@pytest.mark.parametrize(
    "code,stdout,diagnostic",
    [
        (0, b"", b""),
        (1, b"", b""),
        (1, b"", b"antfly lite: missing (error.FileNotFound)"),
        (1, b"", b"antfly cli: failed (error.LiteFileKeyRequired)"),
        (1, b"unexpected output", b"antfly lite: failed (error.LiteFileKeyRequired)"),
        (1, b"", b"antfly lite: failed (error.LiteFileKeyRequired)\nother error"),
        (2, b"", b"antfly lite: failed (error.LiteFileKeyRequired)"),
        (-9, b"", b"antfly lite: failed (error.LiteFileKeyRequired)"),
    ],
)
def test_unrelated_status_failure_cannot_prove_file_key_required(
    code, stdout, diagnostic
):
    from subprocess import CompletedProcess

    def run(*args):
        assert args == ("lite", "status", "target")
        return CompletedProcess(args, code, stdout, diagnostic)

    with pytest.raises(local.VerificationError) as error:
        drills.check_lite_document(run, "target", "ring", "record", "digest", ())
    assert "unexpected output" not in str(error.value)
    assert "FileNotFound" not in str(error.value)


@pytest.mark.parametrize(
    "fault",
    [
        None,
        "version",
        "scope_id",
        "recovery_identity",
        "inventory_sha256",
        "ref",
        "sha256",
        "future",
        "unknown_field",
        "report_digest",
        "probe_field",
        "source_groups",
        "voters",
        "destination_key",
        "rows_sha256",
        "row_count",
        "legacy_probe",
        "before_sha256",
        "after_sha256",
        "before_count",
        "after_count",
        "duplicate_destination",
        "changed_envelope",
        "missing_reopen",
        "replaced",
    ],
)
def test_native_primary_cold_observations(files, fault, capsys, monkeypatch):
    scope, inventory, row, run = files
    row.update(
        format="native_primary_afe",
        native_primary_owners=[dict(group_id=9, owner="source")],
    )
    pin = scope["inventory_sha256"] = write(inventory, {"version": 1, "copies": [row]})
    report_path = inventory.parent / "primary.json"
    group = dict(
        group_id=7, row_count=3, rows_sha256="aa" * 32, successor_sha256="bc" * 32
    )
    probe = scope["probes"]["one"] = dict(
        destination_key="successor",
        rows_sha256=rows_digest([group]),
        successor_rows_sha256=rows_digest([dict(row_count=4, rows_sha256="bc" * 32)]),
        row_count=group["row_count"],
        voter_rosters=[["4", "5", "6"]],
        report=report_path.name,
    )
    group["voters"] = [
        dict(
            voter=voter,
            before_process=f"old-{voter}",
            after_process=f"new-{voter}",
            successor_process=f"final-{voter}",
            successor_envelope_sha256=voter * 64,
            written_count=4,
            successor_count=4,
            written_sha256="bc" * 32,
            successor_sha256="bc" * 32,
            envelope_sha256=voter * 64,
            reopened_envelope_sha256=voter * 64,
            wrapping_key_id=probe["destination_key"],
            before_sha256=group["rows_sha256"],
            after_sha256=group["rows_sha256"],
            before_count=group["row_count"],
            after_count=group["row_count"],
        )
        for voter in probe["voter_rosters"][0]
    ]
    proof = dict(
        job_id="42",
        source_groups=[9],
        destination_groups=[group],
        destination_key=probe["destination_key"],
        rows_sha256=probe["rows_sha256"],
        row_count=probe["row_count"],
    )
    report = dict(
        version=1,
        recovery_identity="drill",
        scope_id="local",
        inventory_sha256=pin,
        ref=row["ref"],
        sha256=row["sha256"],
        recovered_at="2025-01-01T00:00:00Z",
        native_primary_restore=proof,
    )
    if fault == "changed_envelope":
        group["voters"][1]["reopened_envelope_sha256"] = "b" * 64
    elif fault == "missing_reopen":
        del group["voters"][1]["reopened_envelope_sha256"]
    elif fault == "duplicate_destination":
        mirror = dict(row, ref="two", path="mirror.afe")
        pin = scope["inventory_sha256"] = write(
            inventory, {"version": 1, "copies": [row, mirror]}
        )
        report["inventory_sha256"] = pin
        other = inventory.parent / "second.json"
        scope["probes"]["two"] = dict(
            probe,
            report=other.name,
            report_sha256=write(other, dict(report, ref="two")),
        )
    elif fault == "version":
        report["version"] = True
    elif fault == "future":
        report["recovered_at"] = "2999-01-01T00:00:00Z"
    elif fault == "source_groups":
        proof["source_groups"] = [8]
    elif fault == "voters":
        group["voters"].pop()
    elif fault == "legacy_probe":
        probe["document_sha256"] = probe.pop("rows_sha256")
        del probe["row_count"]
    elif fault == "row_count":
        probe["row_count"] -= 1
    elif fault in ("before_count", "after_count"):
        group["voters"][1][fault] -= 1
    elif fault in ("before_sha256", "after_sha256"):
        group["voters"][1][fault] = "ff" * 32
    elif fault in ("destination_key", "rows_sha256"):
        probe[fault] = "ff" * 32
    elif fault == "probe_field":
        probe["extra"] = True
    elif fault == "replaced":
        verify = local.verify_primary_restore

        def replace(*args):
            result = verify(*args)
            original = report_path.read_bytes()
            report_path.rename(report_path.with_suffix(".old"))
            report_path.write_bytes(original)
            return result

        monkeypatch.setattr(local, "verify_primary_restore", replace)
    elif fault and fault != "report_digest":
        report[fault] = "ff" * 32

    probe["report_sha256"] = write(report_path, report)
    if fault == "report_digest":
        report_path.write_text("{}")

    if fault:
        assert run() == 2
        assert not capsys.readouterr().out
        if fault == "duplicate_destination":
            # The same two pinned copies succeed with independent envelopes.
            for voter in group["voters"]:
                voter.update(
                    envelope_sha256="c" * 64,
                    reopened_envelope_sha256="c" * 64,
                    successor_envelope_sha256="c" * 64,
                )
            scope["probes"]["two"]["report_sha256"] = write(
                other, dict(report, ref="two")
            )
            assert run() == 0
            assert len(json.loads(capsys.readouterr().out)["copies"]) == 2
        return
    assert run() == 0
    result = json.loads(capsys.readouterr().out)
    assert result["version"] == 2
    (receipt,) = result["copies"]
    assert receipt == dict(
        scope_id="local",
        inventory_sha256=pin,
        source={"ref": row["ref"]},
        sha256=row["sha256"],
        recovered_at=report["recovered_at"],
        native_primary_restore=proof,
        restored=True,
        cold_reopen=True,
        data_verified=True,
    )


@pytest.mark.parametrize("fault", ["truncated", "grew", "rotated", "stable"])
def test_snapshot_pins_size_and_key_mount(tmp_path, monkeypatch, fault):
    from types import SimpleNamespace

    source = tmp_path / "source.aflite"
    source.write_bytes(b"snapshot")
    ring = tmp_path / "resolved"
    ring.write_bytes(b"keyring")
    mount = tmp_path / "mounted"
    mount.symlink_to(ring)
    args = SimpleNamespace(
        file_keyring=mount,
        archive_size=source.stat().st_size,
        archive_sha256=hashlib.sha256(source.read_bytes()).hexdigest(),
        document_key="doc",
        document_sha256="ab" * 32,
        deadline=local.time.monotonic() + 30,
    )
    if fault == "truncated":
        source.write_bytes(b"short")
    elif fault == "grew":
        source.write_bytes(b"snapshot+")

    def check_time(_):
        if fault == "rotated":
            replacement = tmp_path / "other"
            replacement.write_bytes(ring.read_bytes())
            replacement.replace(mount)

    def inspect(cli, path, keyring):
        assert fault == "stable" and keyring == ring
        return {"sha256": args.archive_sha256}

    monkeypatch.setattr(drills, "remaining_seconds", check_time)
    monkeypatch.setattr(drills, "recovery_cli", lambda *_: None)
    monkeypatch.setattr(
        drills,
        "check_lite_document",
        lambda *_: local.lite_probe_digest(args.document_key, args.document_sha256),
    )
    monkeypatch.setattr(drills, "inspect_destination", inspect)
    args.file_keyring, observed = local.archive_authority(mount)
    if fault == "stable":
        local.restore_snapshot(args, local.pin_file(source), tmp_path, observed)
        assert {path for path, _ in observed} == {mount, ring}
    else:
        with pytest.raises(local.VerificationError, match="snapshot"):
            local.restore_snapshot(args, local.pin_file(source), tmp_path, observed)


@pytest.mark.parametrize("fmt", ["afe", "aflite"])
@pytest.mark.parametrize(
    "fault",
    [
        "missing",
        "source",
        "file_keyring",
        "antfly",
        "wrong_probe",
        "missing_probe",
        "stable",
    ],
)
def test_all_scopes_pinned_before_first_restore(
    files, tmp_path, monkeypatch, fmt, fault
):
    scope, _, row, _ = files
    source = tmp_path / "later"
    source.write_bytes(b"retained")
    ring = tmp_path / "later-keyring"
    ring.touch()
    second = dict(row, ref="two", path=source.name, format=fmt)
    probe = dict(scope["probes"]["one"], file_keyring=ring.name)
    if fmt == "aflite":
        del probe["archive_keyring"]
    other = dict(
        inventory="other.json",
        inventory_sha256=write(
            tmp_path / "other.json", dict(version=1, copies=[second])
        ),
        probes={"two": probe},
    )
    plan = tmp_path / "plan"
    write(
        plan, dict(version=1, recovery_identity="test", scopes={"a": scope, "b": other})
    )
    if fault == "missing":
        ring.unlink()
    calls = []

    def evidence(args):
        proof = {"file_protection": valid_scan(), "file_key_required": True}
        if len(calls) == 1 or fault != "missing_probe":
            key = (
                "other"
                if len(calls) == 2 and fault == "wrong_probe"
                else args.document_key
            )
            proof["lite_probe_sha256"] = local.lite_probe_digest(
                key, args.document_sha256
            )
        return {"lite_restore": proof}

    def restore(self, archive, confirm_provider, *, work):
        calls.append(archive.name)
        if len(calls) == 1 and fault in ("source", "file_keyring", "antfly"):
            target = {"source": source, "file_keyring": ring, "antfly": binary}[fault]
            replacement = tmp_path / "replacement"
            replacement.write_bytes(target.read_bytes())
            replacement.replace(target)
        confirm_provider()
        return evidence(self.args)

    def snapshot(args, source_pins, work, authority):
        calls.append(source_pins[-1][0].name)
        return evidence(args)

    monkeypatch.setattr(local.ArchiveRecovery, "restore", restore)
    monkeypatch.setattr(local, "restore_snapshot", snapshot)
    from types import SimpleNamespace

    binary = tmp_path / "antfly"
    binary.touch()
    options = SimpleNamespace(
        plan=plan, scratch_dir=tmp_path, antfly=binary, timeout_seconds=10
    )
    if fault == "stable":
        result = local.verify(options)
        assert [r["scope_id"] for r in result["copies"]] == ["a", "b"]
        assert calls == ["copy.afe", "later"]
    elif fault in ("wrong_probe", "missing_probe"):
        with pytest.raises(local.VerificationError, match="probe differs from plan"):
            local.verify(options)
        assert calls == ["copy.afe", "later"]
    elif fault == "missing":
        with pytest.raises(FileNotFoundError):
            local.verify(options)
        assert not calls
    else:
        # The executable is shared, so the first copy must fail its own recheck.
        stage = (
            "changed during recovery" if fault == "antfly" else "changed before restore"
        )
        with pytest.raises(local.VerificationError, match=stage):
            local.verify(options)
        assert calls == ["copy.afe"]
    assert not list(tmp_path.glob("antfly-local-*"))


@pytest.mark.parametrize("expiry", ["cleanup", "validation", None])
def test_local_snapshot_deadline_covers_final_checks(
    files, tmp_path, monkeypatch, capsys, expiry
):
    scope, inventory, row, run = files
    row["format"] = "aflite"
    del scope["probes"]["one"]["archive_keyring"]
    scope["probes"]["two"] = scope["probes"]["one"]
    later = dict(row, ref="two", path="later")
    (tmp_path / later["path"]).write_bytes((tmp_path / row["path"]).read_bytes())
    scope["inventory_sha256"] = write(inventory, dict(version=1, copies=[row, later]))
    current = local.current_generations
    valid = local.valid_lite_restore
    now = 10
    attempts = []
    validated = []

    def snapshot(args, source_pins, work, authority):
        attempts.append((work, args.deadline))
        return dict(
            lite_restore=dict(
                file_protection=valid_scan(),
                file_key_required=True,
                lite_probe_sha256=local.lite_probe_digest(
                    args.document_key, args.document_sha256
                ),
            )
        )

    def recheck(pins):
        nonlocal now
        result = current(pins)
        if expiry == "cleanup" and attempts and not attempts[-1][0].exists():
            now = attempts[-1][1]
        return result

    def validate(scan, probe):
        nonlocal now
        assert valid(scan, probe)
        validated.append(probe)
        if expiry == "validation":
            now = attempts[-1][1]
        elif expiry is None:
            # Spend nearly the entire budget on each successful copy.
            now = attempts[-1][1] - 1
        return True

    monkeypatch.setattr(local.time, "monotonic", lambda: now)
    monkeypatch.setattr(local, "restore_snapshot", snapshot)
    monkeypatch.setattr(local, "current_generations", recheck)
    monkeypatch.setattr(local, "valid_lite_restore", validate)
    if expiry:
        assert run() == 2
        result = capsys.readouterr()
        assert not result.out and "unverified" in result.err
        assert len(attempts) == 1
        assert len(validated) == int(expiry == "validation")
    else:
        assert run() == 0
        assert len(json.loads(capsys.readouterr().out)["copies"]) == 2
        assert attempts[1][1] > attempts[0][1]
    assert not list(tmp_path.glob("antfly-local-*"))


@pytest.mark.parametrize(
    "fault", ["replacement", "remount", "expired", "late", "late_eof"]
)
def test_local_snapshot_checks_pinned_reader_before_inspection(
    tmp_path, monkeypatch, fault
):
    from types import SimpleNamespace
    from contextlib import contextmanager

    target = tmp_path / "retained"
    target.write_bytes(b"ciphertext")
    mount = tmp_path / "source"
    mount.symlink_to(target)
    pins = local.pin_file(mount)
    now = 20 if fault == "expired" else 10
    args = SimpleNamespace(deadline=20, archive_size=10, file_keyring=tmp_path / "keys")
    work = tmp_path / "scratch"
    work.mkdir()
    monkeypatch.setattr(local.time, "monotonic", lambda: now)
    monkeypatch.setattr(
        drills, "recovery_cli", lambda *_: pytest.fail("unexpected CLI")
    )
    original = drills.open_pinned

    @contextmanager
    def opening(observed):
        assert observed == pins and fault != "expired"
        if fault == "replacement":
            replacement = tmp_path / "other"
            replacement.write_bytes(target.read_bytes())
            replacement.replace(target)
        with original(observed) as (stream, size):

            class Reader:
                def read1(self, limit):
                    nonlocal now
                    if fault == "late":
                        now = 20
                    if fault == "remount":
                        other = tmp_path / "other"
                        other.write_bytes(target.read_bytes())
                        mount.unlink()
                        mount.symlink_to(other)
                    return stream.read1(limit)

                def read(self, limit):
                    nonlocal now
                    if fault == "late_eof":
                        now = 20
                    return stream.read(limit)

            yield Reader(), size

    monkeypatch.setattr(drills, "open_pinned", opening)
    if fault in ("replacement", "remount"):
        with pytest.raises(ValueError, match="recovery file changed"):
            local.restore_snapshot(args, pins, work, ())
    else:
        with pytest.raises(local.VerificationError, match="deadline"):
            local.restore_snapshot(args, pins, work, ())
    staged = work / "recovered.aflite"
    if fault in ("expired", "replacement"):
        assert not staged.exists()
    elif fault == "late":
        assert staged.stat().st_size == 0


def test_archive_mount_checked_across_authentication(
    files, tmp_path, monkeypatch, capsys
):
    import subprocess

    _, _, row, run = files
    mount = tmp_path / row["path"]
    target = mount.rename(tmp_path / "resolved")
    mount.symlink_to(target)
    calls = []

    class ReplacedResult:
        returncode = 0

        @property
        def stdout(self):
            pytest.fail("authentication output consumed after mount change")

    def authenticate(command, **kwargs):
        calls.append(command)
        assert str(target) in command
        replacement = tmp_path / "other"
        replacement.write_bytes(target.read_bytes())
        mount.unlink()
        mount.symlink_to(replacement)
        return ReplacedResult()

    monkeypatch.setattr(subprocess, "run", authenticate)
    assert run() == 2
    assert len(calls) == 1
    assert not capsys.readouterr().out
    assert not list(tmp_path.glob("antfly-local-*"))


def test_local_copy_retry_keeps_authority_and_uses_fresh_work(
    files, tmp_path, monkeypatch
):
    from types import SimpleNamespace

    scope, _, row, _ = files
    options = SimpleNamespace(
        plan=tmp_path / "plan.json",
        scratch_dir=tmp_path,
        antfly=__file__,
        timeout_seconds=10,
    )
    prepared = local.prepare_copy(
        options, row, tmp_path / row["path"], scope["probes"]["one"]
    )
    late = tmp_path / "extra"
    late.touch()
    grant = drills.recovery_generation(late)
    attempts = []

    def restore(args, work, archive, source, target, observed):
        attempts.append(work)
        assert set(prepared.pins) <= set(observed)
        assert drills.scratch_identity(work, private=True) in observed
        dest = work / "recovered.aflite"
        dest.touch()
        observed.extend(
            [
                drills.recovery_generation(archive),
                drills.recovery_generation(dest),
                grant,
            ]
        )
        if len(attempts) == 1:
            raise KeyboardInterrupt
        return {"lite_restore": valid_restore(prepared)}

    monkeypatch.setattr(drills, "restore_lite_archive", restore)
    observed = list(prepared.pins)
    with pytest.raises(KeyboardInterrupt):
        local.recover_copy(options, prepared, observed)
    assert observed == list(prepared.pins)
    for _ in range(2):
        observed = list(prepared.pins)
        assert local.recover_copy(options, prepared, observed) == valid_restore(
            prepared
        )
        assert observed == [*prepared.pins, grant]
        assert not list(tmp_path.glob("antfly-local-*"))
    assert len(set(attempts)) == 3
    late.write_bytes(b"rotated")
    with pytest.raises(
        local.VerificationError, match="changed during archive acquisition"
    ):
        local.recover_copy(options, prepared, observed)
    assert len(attempts) == 3
