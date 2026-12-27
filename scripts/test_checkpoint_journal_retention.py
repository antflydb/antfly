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

"""A managed replacement's operator journal uses ordinary retained directory controls."""

import copy
import fcntl
import hashlib
import json
from pathlib import Path
from types import SimpleNamespace

import pytest

import verify_key_retirement_evidence as fleet
import verify_retained_backup_keys as collector
from recovery.envelope_rotation import checkpoint_journal_inventory
from recovery.snapshots import SnapshotPaths, verify_mounted_files


@pytest.fixture
def operator(tmp_path, monkeypatch, capsys):
    base = tmp_path.resolve()
    store = base / "controller"
    (store / "wal").mkdir(parents=True)
    owner = "rollout/region-a"
    key = store / "directory.key"
    key.write_bytes(b"journal envelope")
    (store / "wal.protection").write_bytes(b"p" * 64)
    (store / "wal/index").write_bytes(b"i" * 68)
    binary = base / "antfly"
    binary.write_bytes(b"pinned CLI")
    binary.chmod(0o700)
    ring = base / "ring"
    ring.write_bytes(b"{}")
    profiles = base / "rings.json"
    profiles.write_text(json.dumps({"control": {"keyring": str(ring)}}))
    digest = hashlib.sha256(key.read_bytes()).hexdigest()
    common = dict(
        store_id="ab" * 16,
        wrapping_key_id="journal-before",
        envelope_cipher="aes256-gcm",
        key_dependency=dict(
            version=1,
            role="directory",
            scope="antfly/directory-primary-key/v1",
            member=owner,
            revision=1,
            key_reference="journal-before",
            key_version=None,
            cipher="aes256-gcm",
            recovery="cold_reopen_and_read",
        ),
    )
    journal = dict(
        format="directory_key",
        index_format="primary",
        required_wal_cipher="aes256-gcm",
        sha256=digest,
        size_bytes=key.stat().st_size,
        expected_inherited_journal_marker_sha256="aa" * 32,
        **common,
    )
    items = checkpoint_journal_inventory(
        store, owner, copy.deepcopy(journal), ref="control", recovery_profile="control"
    )
    calls = []

    def native(command, timeout):
        calls.append(command[2])
        source = Path(command[3])
        if command[2] == "verify-directory-key":
            assert source == key and command[4:] == [owner, ring]
            return journal
        assert command[2] == "verify-directory-manifest"
        assert Path(command[4]) == key
        assert command[5:7] == [owner, ring]
        return dict(
            format="directory_manifest_artifact",
            kind={"index": "wal_current", "wal.protection": "wal_protection"}[
                source.name
            ],
            manifest_id=0,
            sequence=0,
            envelope_sha256=digest,
            sha256=hashlib.sha256(source.read_bytes()).hexdigest(),
            size_bytes=source.stat().st_size,
            aes256_gcm_frames=0,
            **common,
        )

    monkeypatch.setattr(collector, "native_report", native)
    inventory = base / "retention.json"

    def collect(target="journal-before", *, root=True):
        calls.clear()
        inventory.write_text(json.dumps(dict(version=1, copies=items)))
        command = [
            str(inventory),
            "--antfly",
            str(binary),
            "--require-key-descriptors",
            "--keyring-profiles",
            str(profiles),
            "--retiring-key",
            target,
        ]
        if root:
            command.extend(("--directory-envelope-root", str(store)))
        code = collector.main(command)
        output = capsys.readouterr()
        assert output.out, output.err
        return code, json.loads(output.out)

    def replay(report):
        pins = SnapshotPaths()
        fleet.match_local_inventory(
            inventory.read_bytes(),
            report,
            inventory_dir=base,
            snapshot_paths=pins,
            require_voter_controls=True,
        )
        return verify_mounted_files(
            {store: "operator"}, {"operator"}, {key: digest}, inventory=pins
        )

    return SimpleNamespace(
        store=store,
        key=key,
        journal=journal,
        owner=owner,
        items=items,
        collect=collect,
        replay=replay,
        calls=calls,
    )


def test_operator_journal_reopens_approved_key_and_all_logged_controls(operator):
    code, report = operator.collect()
    assert (code, report["status"]) == (1, "retirement_dependency"), report
    assert operator.calls == [
        "verify-directory-key",
        "verify-directory-manifest",
        "verify-directory-manifest",
    ]
    assert {row["status"] for row in report["copies"]} == {"requires_key"}
    (walk,) = report["directory_envelope_coverage"]
    assert walk["operator_wal_refs"] == ["control/wal.protection", "control/wal/index"]
    assert operator.replay(report)["verified_envelopes"] == 1
    code, clear = operator.collect("unrelated")
    assert (code, clear["status"]) == (0, "verified_clear")
    (operator.store / "wal/index").write_bytes(b"new" * 20)
    with pytest.raises(ValueError):
        operator.replay(clear)


@pytest.mark.parametrize(
    "fault",
    ["owner", "graph", "digest", "destroyed", "descriptors", "legacy", "wrong_family"],
)
def test_operator_journal_requires_an_independently_approved_enrollment(
    operator, fault
):
    item = operator.items[0]
    if fault == "owner":
        item["owner"] = "different"
    elif fault == "graph":
        item["managed_checkpoint_journal"]["index_format"] = "graph"
    elif fault == "digest":
        item["sha256"] = "91" * 32
    elif fault == "destroyed":
        item["disposition"] = "destroyed"
    elif fault == "legacy":
        del item["managed_checkpoint_journal"]["key_dependency"]
    elif fault == "wrong_family":
        item["path"] = str(operator.store / "data-apply-store" / "directory.key")
    with pytest.raises(ValueError):
        collector.inventory(
            json.dumps(dict(version=1, copies=operator.items)),
            key_descriptors=fault != "descriptors",
        )


@pytest.mark.parametrize("fault", ["missing_control", "receipt", "envelope", "busy"])
def test_operator_journal_cannot_clear_from_a_saved_receipt(operator, fault):
    with (operator.store / "writer.lock").open("xb") as lock:
        if fault == "missing_control":
            operator.items.pop()
        elif fault == "receipt":
            operator.items[0]["managed_checkpoint_journal"]["store_id"] = "cd" * 16
        elif fault == "envelope":
            # Even a stale successful CLI reply cannot establish the bytes on disk.
            operator.key.write_bytes(b"renamed envelope")
        else:
            fcntl.flock(lock, fcntl.LOCK_EX)
        code, report = operator.collect("unrelated")
        assert (code, report["status"]) == (2, "unverified")
        assert (
            report["directory_envelope_coverage"][0]["reason"]
            == "incomplete_operator_wal_controls"
        )


def test_operator_journal_requires_directory_coverage_and_replays_exact_store(operator):
    with pytest.raises(SystemExit):
        operator.collect("unrelated", root=False)
    code, clear = operator.collect("unrelated")
    assert code == 0
    changed = copy.deepcopy(clear)
    changed["copies"][0]["object_id"] = "cd" * 16
    with pytest.raises(ValueError, match="envelope"):
        operator.replay(changed)
    clear["directory_envelope_coverage"][0]["operator_wal_refs"].pop()
    with pytest.raises(ValueError, match="operator WAL coverage"):
        operator.replay(clear)


def test_operator_journal_report_does_not_replace_missing_wal(operator):
    (operator.store / "wal/index").unlink()
    with pytest.raises(ValueError, match="required WAL"):
        checkpoint_journal_inventory(
            operator.store, operator.owner, operator.journal, ref="op"
        )
