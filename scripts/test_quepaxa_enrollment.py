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

"""Architecture and offline checks for the optional hosted QuePaxa adapter."""

import hashlib
import json
import os
from pathlib import Path

import pytest

from recovery import encryption_qualification as migration
from recovery import quepaxa_enrollment as enrollment
from recovery.quepaxa import Shard


def test_rolling_cases_are_additional_quepaxa_only_drills():
    assert set(enrollment.CASES) == {
        f"quepaxa-{mode}-{history}"
        for mode in migration.MODES
        for history in ("full", "compacted")
    }
    assert enrollment.FOCUS != migration.FOCUS
    assert not enrollment.CASES.keys() & migration.CASES.keys()
    assert enrollment.STORES == 6


@pytest.mark.parametrize("case", enrollment.CASES)
def test_role_dispatch_and_evidence_are_bound_to_mode_and_history(case):
    binary = Path("bin/antfly")
    mode, history = enrollment.CASES[case]
    args = enrollment._command(binary, Path("cluster"), mode, history)
    assert args.count(binary) == 3
    assert args[1:3] == ["-E", "-B"]
    assert args[args.index("--metadata-backend") + 1] == "quepaxa"
    assert "--quepaxa-data" in args and "--plaintext-predecessors" in args
    assert "--verify-encrypted-replacement" in args
    assert ("--relational-replacement" in args) is (mode == "relational")
    assert ("--repeated-compacted-voter-replacement" in args) is (
        history == "compacted"
    )
    assert ("--repeated-voter-replacement" in args) is (history == "full")
    assert "--plaintext-predecessor-data-binary" not in args
    # Require all reports in order, independent of unrelated progress output.
    lines = [message for _, message in enrollment._steps(mode, history)]
    enrollment._check_steps(["Retrying", *lines], mode, history, 0)
    for i in range(len(lines)):
        with pytest.raises(ValueError):
            enrollment._check_steps(lines[:i] + lines[i + 1 :], mode, history, 0)
    for bad in (lines[::-1], lines + lines[-1:], [lines[-1]]):
        with pytest.raises(ValueError):
            enrollment._check_steps(bad, mode, history, 0)
    with pytest.raises(ValueError):
        enrollment._check_steps(lines, mode, history, 1)
    record = enrollment._observations(mode, history, "f" * 64)
    assert enrollment.validate(case, record) == record
    for other in enrollment.CASES.keys() - {case}:
        with pytest.raises(ValueError):
            enrollment._check_steps(lines, *enrollment.CASES[other], 0)
        with pytest.raises(ValueError):
            enrollment.validate(other, record)
    for field, value in (
        ("backend", "raft"),
        ("cold_roster", [100, 103, 104]),
        ("authenticated_stores", 15),
        ("rolling_transfer_enrollment", 1),
        ("active_store_inventory_sha256", "0" * 64),
        ("extra", True),
    ):
        with pytest.raises(ValueError):
            enrollment.validate(case, dict(record, **{field: value}))


def test_drill_uses_private_keys_and_no_inherited_cluster(monkeypatch, tmp_path):
    monkeypatch.setenv("ANTFLY_QUEPAXA_PEER_KEY", "unused")
    monkeypatch.setenv("GOOGLE_APPLICATION_CREDENTIALS", "unused")
    env = enrollment._environment(Path("antfly"), tmp_path)
    assert "ANTFLY_QUEPAXA_PEER_KEY" not in env
    assert "GOOGLE_APPLICATION_CREDENTIALS" not in env
    keys = set()
    for kind in ("WAL", "METADATA", "DATA", "DATA_SNAPSHOT", "PRIMARY"):
        path = Path(env[f"ANTFLY_QUEPAXA_{kind}_KEYRING"])
        assert path.parent == tmp_path and path.stat().st_mode & 0o077 == 0
        keys.add(json.loads(path.read_text())["keys"][0]["key"])
    assert len(keys) == 5
    assert len(bytes.fromhex(env["ANTFLY_QUEPAXA_DATA_SNAPSHOT_SCOPE"])) == 16


def test_case_selection_and_pinned_package(monkeypatch, tmp_path):
    binary = tmp_path / "antfly"
    binary.write_bytes(b"package")
    binary.chmod(0o500)
    pin = hashlib.sha256(binary.read_bytes()).hexdigest()
    monkeypatch.setattr(enrollment.local, "OUT", tmp_path / "zig" / "zig-out")
    calls = []

    def run(executable, work, root, mode, history):
        assert executable == binary and not root.exists()
        calls.append((mode, history))

    def inventory(*_):
        return hashlib.sha256("/".join(calls[-1]).encode()).hexdigest()

    monkeypatch.setattr(enrollment, "_run", run)
    monkeypatch.setattr(enrollment, "_active_stores", inventory)
    case = "quepaxa-document-full"
    for selected in ([], [case, case], ["raft-document-full"]):
        with pytest.raises(ValueError):
            enrollment.qualify(binary, pin, selected)
    with pytest.raises(ValueError, match="digest"):
        enrollment.qualify(binary, "a" * 64)
    assert not calls
    report = enrollment.qualify(binary, pin, [case])
    assert report["passed"] == [case] and not report["complete"]
    assert report["sha256"]["antfly"] == pin
    assert calls == [("document", "full")]
    assert enrollment.qualify(binary, pin)["complete"]
    assert len(calls) == 5
    pair = [case, "quepaxa-document-compacted"]
    partial = enrollment.qualify(binary, pin, pair)
    assert partial["passed"] == pair and not partial["complete"]
    with pytest.raises(ValueError, match="incomplete QuePaxa enrollment"):
        enrollment.validate_enrollments(partial["quepaxa_enrollment"])
    monkeypatch.setattr(enrollment, "_active_stores", lambda *_: "1" * 64)
    for selected in (pair, [case, "quepaxa-relational-full"], None):
        with pytest.raises(ValueError, match="reused QuePaxa enrollment inventory"):
            enrollment.qualify(binary, pin, selected)
    assert list(enrollment.local.OUT.iterdir()) == []

    def replace(*args):
        alternate = tmp_path / "other"
        alternate.write_bytes(b"changed")
        os.replace(alternate, binary)

    monkeypatch.setattr(enrollment, "_run", replace)
    with pytest.raises(ValueError, match="changed"):
        enrollment.qualify(binary, pin, [case])


def test_stopped_inventory_requires_distinct_scopes_and_fresh_epoch(
    monkeypatch, tmp_path
):
    for n in (1, 2, 3):
        home = tmp_path / str(n)
        home.mkdir()
        (home / "profile.json").write_text(json.dumps({"incarnation": "2" * 32}))
    for n in (103, 104, 105):
        root = tmp_path / f"data-{n}/data/replicas"
        group = root / "group-7"
        group.mkdir(parents=True)
        (root / "root_identity.checkpoint").write_bytes(bytes([n]) * 16)
        (group / "table-directory-key.enrolled").touch()
        wal = root / Shard.wal_path(7, n, 4)
        wal.mkdir(parents=True)
        (wal.parent / "quepaxa-applied.v1").write_bytes(b"checkpoint")
        for role in ("primary", "data", "wal"):
            ring = tmp_path / f"replacement-{n}-{role}.json"
            ring.write_text(json.dumps({"active": ring.stem}))
    monkeypatch.setattr(enrollment, "data_root_id", lambda raw: raw)
    monkeypatch.setattr(enrollment, "applied_checkpoint", lambda *_: (8, 42))
    envelopes = {}
    monkeypatch.setattr(
        enrollment.local, "fingerprint", lambda path: (None, envelopes[path.parent])
    )
    owners = set()

    def verify(cli, path, owner, ring, allowed):
        assert allowed == (ring.stem,)
        owners.add(owner)
        return {"store_id": owner, "sha256": envelopes.setdefault(path, "a" * 64)}

    monkeypatch.setattr(enrollment, "verify", verify)
    first = enrollment._active_stores("antfly", tmp_path)
    assert len(first) == 64 and len(owners) == len(envelopes) == 18
    assert enrollment._active_stores("antfly", tmp_path) == first
    # Even identical membership and store IDs cannot hide a fresh envelope.
    changed = next(iter(envelopes))
    envelopes[changed] = "b" * 64
    assert enrollment._active_stores("antfly", tmp_path) != first
    envelopes[changed] = "a" * 64
    monkeypatch.setattr(
        enrollment, "verify", lambda *_: {"store_id": "same", "sha256": "a" * 64}
    )
    with pytest.raises(ValueError, match="incomplete independent"):
        enrollment._active_stores("antfly", tmp_path)
    monkeypatch.setattr(enrollment, "applied_checkpoint", lambda *_: (8, 0))
    with pytest.raises(ValueError, match="inconsistent"):
        enrollment._active_stores("antfly", tmp_path)
