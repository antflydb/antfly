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
import os
import secrets
import subprocess
from datetime import UTC, datetime
from pathlib import Path

import pytest
import verify_key_retirement_evidence as fleet
import verify_local_backup_recovery as local
import verify_retained_backup_keys as retention
from recovery.drills import document_digest


def write(path, data):
    path.write_text(json.dumps(data))
    return hashlib.sha256(path.read_bytes()).hexdigest()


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


@pytest.mark.skipif(
    not os.environ.get("ANTFLY_BIN"), reason="requires the packaged CLI"
)
def test_packaged_local_receipts_reconcile_with_fleet(tmp_path, capsys):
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
    write(batch, {"inserts": {"record": document}})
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
    config = {"version": 1, "recovery_identity": "isolated", "scopes": {"local": scope}}
    write(plan, config)
    scratch = tmp_path / "scratch"
    scratch.mkdir()
    args = [str(plan), "--antfly", str(cli), "--scratch-dir", str(scratch)]
    assert local.main(args) == 0
    raw = capsys.readouterr().out.encode()
    reports = {
        "local": (
            {"audit": fleet.LOCAL, "inventory_sha256": pin},
            audit,
            None,
        )
    }
    assert fleet.match_backup_recovery(
        {"sha256": hashlib.sha256(raw).hexdigest(), "recovery_identity": "isolated"},
        raw,
        reports,
        datetime.now(UTC),
    ) == {"status": "verified", "copy_count": 3}
    probes[mirror.name]["document_sha256"] = "f" * 64
    write(plan, config)
    assert local.main(args) == 2
    assert not capsys.readouterr().out
    assert not list(scratch.iterdir())
