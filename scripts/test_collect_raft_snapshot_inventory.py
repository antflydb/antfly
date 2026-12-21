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

import pytest

import collect_raft_snapshot_inventory as collector
from verify_retained_backup_keys import inventory


def voter(tmp_path, node):
    root = tmp_path.resolve() / "group-17" / f"node-{node}"
    wal = root / "raft-log/state-wal"
    wal.mkdir(parents=True)
    (wal / "directory.key").write_bytes(b"fixture")
    (wal / "wal.protection").touch()
    snapshots = root / "snapshots"
    (snapshots / "retained").mkdir(parents=True)
    header = b"AFRSPAY\x00" + (3).to_bytes(4, "little") + bytes(4)
    header += (27).to_bytes(8, "little") + (2).to_bytes(8, "little") + bytes(16)
    live = snapshots / "state-27-2.snap"
    live.write_bytes(header + b"frame" * 220000)
    (snapshots / "retained" / ("ab" * 32 + ".snap")).hardlink_to(live)
    return root, f"antfly/data-raft/wal/v1/{'af' * 16}/17/{node}", "cd" * 16


def test_links_and_voters_are_separate_dependencies(tmp_path):
    voters = [voter(tmp_path, node) for node in (4, 5)]
    rows = inventory(json.dumps(collector.collect(voters)))
    assert len({row["ref"] for row in rows}) == len(rows) == 6
    for root, owner, scope in voters:
        links = [
            r for r in rows if r["owner"] == owner and r["format"] == "raft_snapshot"
        ]
        assert len(links) == 2
        digest = hashlib.sha256(
            (root / "snapshots/state-27-2.snap").read_bytes()
        ).hexdigest()
        for row in links:
            assert row["sha256"] == digest
            assert (row["index"], row["term"], row["transfer_scope"]) == (27, 2, scope)


def test_hard_link_hashing_is_bounded(tmp_path, monkeypatch):
    target = voter(tmp_path, 4)
    opened = []
    original = collector.os.open

    def track(path, flags):
        opened.append(path)
        return original(path, flags)

    with monkeypatch.context() as patch:
        patch.setattr(collector.os, "open", track)
        rows = collector.collect([target])["copies"]
    assert len(rows) == 3
    assert len([path for path in opened if path.suffix == ".snap"]) == 1


def test_retained_volume_with_same_owner_is_counted_separately(tmp_path):
    current = voter(tmp_path / "current", 4)
    archived = voter(tmp_path / "retained", 4)
    copies = collector.collect([current, archived])["copies"]
    assert len({copy["ref"] for copy in copies}) == 6
    assert {copy["owner"] for copy in copies} == {current[1]}


@pytest.mark.parametrize(
    "fault",
    [
        "owner",
        "node",
        "scope",
        "duplicate",
        "missing",
        "extra",
        "alias",
        "cut",
        "header",
        "retained",
    ],
)
def test_reject_inconsistent_layout(tmp_path, fault):
    root, owner, scope = voter(tmp_path, 4)
    live = root / "snapshots/state-27-2.snap"
    if fault == "owner":
        owner = "opaque"
    elif fault == "node":
        owner = owner[:-1] + "5"
    elif fault == "scope":
        scope = "0" * 32
    elif fault == "missing":
        (root / "raft-log/state-wal/directory.key").unlink()
    elif fault == "extra":
        (root / "directory.key").touch()
    elif fault == "alias":
        (root / "snapshots/alias").symlink_to(live)
    elif fault == "cut":
        live.rename(live.with_name("state-28-2.snap"))
    elif fault == "header":
        live.write_bytes(b"incomplete")
    elif fault == "retained":
        (root / "snapshots/retained/copy.snap").hardlink_to(live)
    with pytest.raises(ValueError):
        collector.collect([(root, owner, scope)] * (2 if fault == "duplicate" else 1))


def test_recheck_earlier_voter_after_pinning_last(tmp_path, monkeypatch):
    first, last = (voter(tmp_path, node) for node in (4, 5))
    pin = collector._pin

    def mutate(path, generation, cache):
        if last[0] in path.parents:
            (first[0] / "raft-log/state-wal/directory.key").write_bytes(b"replacement")
        return pin(path, generation, cache)

    monkeypatch.setattr(collector, "_pin", mutate)
    with pytest.raises(ValueError, match="layout changed"):
        collector.collect([first, last])
