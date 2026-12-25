#!/usr/bin/env python3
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

"""Exercise a real stopped table's repair state through the packaged verifier."""

import hashlib
import json
import os
from pathlib import Path
import secrets
import subprocess

import pytest

import collect_vector_inventory as collector
import verify_key_retirement_evidence as fleet
import verify_retained_backup_keys as retention
from recovery.encrypted_indexes import verify_index_repair
from recovery.snapshots import SnapshotPaths, verify_mounted_files


def test_retained_repair_checkpoint_survives_rewrap(tmp_path, capsys, monkeypatch):
    if not os.environ.get("ANTFLY_BIN") or not os.environ.get("ANTFLY_LIBRARY"):
        pytest.skip("requires packaged CLI and embedded library")
    import antfly_embedded as af

    root = tmp_path.resolve()
    binary = Path(os.environ["ANTFLY_BIN"]).resolve()
    owner = "documents"
    primary = root / "table-db"
    inventory = root / "inventory.json"
    checkpoint = primary / "index_repair.checkpoint"

    def keyring(name):
        path = root / name
        path.touch(mode=0o600)
        path.write_text(
            json.dumps(
                dict(active=name, keys=[dict(id=name, key=secrets.token_hex(32))])
            )
        )
        return path

    old = keyring("predecessor")
    new = keyring("successor")
    for directory in (primary, root / "sibling"):
        with af.open(
            directory,
            storage=af.Storage.DIRECTORY,
            directory_owner=owner,
            directory_keyring=old,
        ) as db:
            # An index over existing data requires a repair checkpoint.
            db.batch(
                [af.WriteIntent(key="one", value=b'{"title":"journal"}')], timestamp=1
            )
            db.add_index(
                dict(name="terms", kind="full_text", config_json='{"field":"title"}')
            )
            db.run_until_idle()

    wire = checkpoint.read_bytes()
    assert wire.startswith(b"AFDMCK04")
    digest = hashlib.sha256(wire).hexdigest()

    def retire(manifest, ring, expected):
        inventory.write_text(json.dumps(manifest))
        capsys.readouterr()
        code = retention.main(
            [
                str(inventory),
                "--antfly",
                str(binary),
                "--directory-keyring",
                str(ring),
                "--directory-envelope-root",
                str(primary),
                "--retiring-key",
                old.name,
                "--require-key-descriptors",
            ]
        )
        report = json.loads(capsys.readouterr().out)
        assert code == expected, report
        return report

    def verify(ring, expected):
        verify_index_repair(binary, primary, owner, ring)
        manifest = collector.collect(binary, primary, owner, ring)
        (entry,) = [
            row for row in manifest["copies"] if row.get("kind") == "index_repair"
        ]
        assert entry["artifact_id"] == 0
        assert Path(entry["path"]) == checkpoint
        assert entry["sha256"] == digest
        report = retire(manifest, ring, expected)
        (receipt,) = [row for row in report["copies"] if row["ref"] == entry["ref"]]
        assert receipt["index_cipher"] == "aes256-gcm"
        assert receipt["wrapping_key_id"] == ring.name
        assert receipt["envelope_sha256"] == entry["envelope_sha256"]
        assert receipt["expected_sha256"] == digest
        pins = SnapshotPaths()
        fleet.match_local_inventory(
            inventory.read_bytes(), report, inventory_dir=root, snapshot_paths=pins
        )
        verify_mounted_files(
            {primary: "replica"}, {"replica"}, pins.envelopes, inventory=pins
        )
        return manifest, receipt

    _, before = verify(old, 1)
    assert before["status"] == "requires_key"

    # Keep an independent sealed cut under the original envelope, with no
    # secondary payload besides the repair checkpoint.
    archive = root / "snapshot"
    archived = archive / "primary-lsm"
    archived.mkdir(parents=True)
    (archived / "directory.key").write_bytes((primary / "directory.key").read_bytes())
    (archive / checkpoint.name).write_bytes(wire)
    subprocess.run(
        [binary, "storage", "rewrap-directory-primary", primary, owner, old, new],
        check=True,
        capture_output=True,
        timeout=30,
    )
    assert checkpoint.read_bytes() == wire
    with pytest.raises(subprocess.CalledProcessError):
        verify_index_repair(binary, primary, owner, old)
    manifest, after = verify(new, 0)
    assert after["object_id"] == before["object_id"]
    assert after["envelope_sha256"] != before["envelope_sha256"]

    # A successful native probe cannot certify a replacement file even if
    # the replacement has the same bytes. Exercise both sides of the binding.
    probe = subprocess.check_output
    for member in (checkpoint, primary / "directory.key"):

        def swap_after_probe(*args, **kwargs):
            result = probe(*args, **kwargs)
            replacement = root / "same-bytes"
            replacement.write_bytes(member.read_bytes())
            replacement.chmod(0o600)
            replacement.replace(member)
            return result

        with monkeypatch.context() as patch:
            patch.setattr(subprocess, "check_output", swap_after_probe)
            with pytest.raises(
                ValueError, match="recovery file changed before reading"
            ):
                verify_index_repair(binary, primary, owner, new)
        verify_index_repair(binary, primary, owner, new)

    sealed = collector.collect_sealed_indexes(
        binary, archived, owner, old, "old", "cut/"
    )
    profiles = root / "profiles.json"
    profiles.write_text(json.dumps(dict(old=dict(keyring=str(old)))))
    inventory.write_text(json.dumps(sealed))
    capsys.readouterr()
    code = retention.main(
        [
            str(inventory),
            "--antfly",
            str(binary),
            "--keyring-profiles",
            str(profiles),
            "--directory-envelope-root",
            str(archive),
            "--retiring-key",
            old.name,
            "--require-key-descriptors",
        ]
    )
    report = json.loads(capsys.readouterr().out)
    assert code == 1, report
    (archived_repair,) = [
        row for row in sealed["copies"] if row.get("kind") == "index_repair"
    ]
    (retained,) = [
        row for row in report["copies"] if row["ref"] == archived_repair["ref"]
    ]
    assert retained["status"] == "requires_key"
    assert retained["envelope_sha256"] == before["envelope_sha256"]
    assert retained["expected_sha256"] == digest
    fleet.match_local_inventory(inventory.read_bytes(), report, inventory_dir=root)

    trimmed = dict(
        manifest,
        copies=[row for row in manifest["copies"] if row["ref"] != after["ref"]],
    )
    assert retire(trimmed, new, 2)["status"] == "unverified"

    # A crash can leave a second copy before the atomic rename. Neither
    # collection nor an existing retirement plan can ignore that file.
    for suffix in (".tmp-42", ".tmp-index-repair", ".tmp-unknown"):
        staging = checkpoint.with_name(checkpoint.name + suffix)
        staging.write_bytes(wire[:32])
        with pytest.raises(ValueError, match="unfinished or invalid index repair"):
            collector.collect(binary, primary, owner, new)
        assert retire(manifest, new, 2)["status"] == "unverified"
        staging.unlink()

    # Refresh the supplied file digest so only authenticated decoding can
    # distinguish modified bytes or another root's valid checkpoint.
    for invalid in (
        wire[:-1] + bytes([wire[-1] ^ 1]),
        (root / "sibling" / checkpoint.name).read_bytes(),
        (
            Path(__file__).resolve().parents[1]
            / "zig/pkg/antfly-embedded/src/storage/testdata/index-repair-v7.checkpoint"
        ).read_bytes(),
    ):
        checkpoint.write_bytes(invalid)
        fresh = collector.collect(binary, primary, owner, new)
        report = retire(fresh, new, 2)
        (bad,) = [row for row in report["copies"] if row["ref"] == after["ref"]]
        assert bad["status"] == "unverified"
        assert bad["expected_sha256"] == hashlib.sha256(invalid).hexdigest()
