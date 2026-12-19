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


def write(path, data):
    path.write_text(json.dumps(data))
    return hashlib.sha256(path.read_bytes()).hexdigest()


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
                str(tmp_path / "unavailable"),
                "--scratch-dir",
                str(tmp_path),
            ]
        )

    return scope, inventory, row, run


@pytest.mark.parametrize("scan", [None, {}, dict(valid_scan(), documents=0)])
def test_missing_scan_never_publishes(files, scan, capsys, monkeypatch):
    *_, run = files
    monkeypatch.setattr(local, "recover_copy", lambda *args: scan)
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

        def change(*args):
            inventory.write_text("{}")
            return valid_scan()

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
        ("staged", "manifest_policy_generation", True),
        ("job", "manifest_policy_generation", 2),
        ("job", "destination_primary_key_policy_id", "a" * 32),
        ("job", "native_manifest_sha256", "f" * 64),
        ("job", "idempotency_key", "other"),
        ("job", "table_name", "other"),
        ("job", "completed_table_count", True),
        ("job", "durability_pending_table_count", 1),
        ("job", "result", {"restore": "committed", "durability": "pending"}),
        ("before", "document_key", "other"),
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
    )
    pin = write(inventory, {"version": 1, "copies": [portable, row]})
    recovered = []

    def recover_portable(options, copy, source, probe, observed):
        recovered.append(copy["ref"])
        return valid_scan()

    monkeypatch.setattr(local, "recover_copy", recover_portable)
    scope["inventory_sha256"] = pin
    document = dict(document_key="row", document_sha256="a" * 64)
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
            inventory_sha256=pin,
            manifest_sha256=row["sha256"],
            generation_sha256="ed" * 32,
            ref="one",
            backup_id="signed",
            manifest_policy_generation=1,
            verified_object_count=2,
        ),
        job=dict(
            **destination,
            job_id="123",
            backup_id="signed",
            native_manifest_sha256=row["sha256"],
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
    )
    if section == "report":
        report[field] = value
    elif section and section != "probe":
        report[section][field] = value
    probe = scope["probes"]["one"] = dict(
        **destination,
        **document,
        voters=["metadata", "data"],
        report="native.json",
        generation_sha256="ed" * 32,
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
    assert recovered == ["portable"]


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
        local.check_lite_document(run, "target", "ring", "record", "digest")
    assert "unexpected output" not in str(error.value)
    assert "FileNotFound" not in str(error.value)
