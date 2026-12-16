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
