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
import shutil

import pytest

import collect_quepaxa_catalog_inventory as collector


SCOPE = "ab" * 16


def replica(tmp_path, node):
    root = tmp_path.resolve() / f"node-{node}"
    for part in ("wal", "metadata/metadata-apply-store"):
        path = root / part
        path.mkdir(parents=True)
        (path / "directory.key").write_bytes(f"{node}/{part}".encode())
        (path / "data").write_bytes(b"retained")
    return str(node), root, "wal-new", "metadata-new"


def test_pins_retained_and_live_copies_of_the_same_owner(tmp_path):
    voter = replica(tmp_path, 1)
    retained = shutil.copytree(voter[1], tmp_path.resolve() / "retained")
    old = ("1", retained, "wal-old", "metadata-old")
    result = collector.collect(SCOPE, [1], [voter], [old])
    rows = result["copies"]
    assert len(rows) == len({row["ref"] for row in rows}) == 4
    assert [row["recovery_profile"] for row in rows] == [
        "wal-new",
        "metadata-new",
        "wal-old",
        "metadata-old",
    ]
    app = int.from_bytes(b"AFMCATL1", "big")
    expected = f"quepaxa-wal/{SCOPE.encode().hex()}/{app}/{2**63 + 1}/1/1"
    assert rows[0]["owner"] == rows[2]["owner"] == expected
    assert rows[2]["sha256"] == hashlib.sha256(b"1/wal").hexdigest()


@pytest.mark.parametrize(
    "fault",
    [
        "missing",
        "extra",
        "symlink",
        "omitted",
        "duplicate",
        "other-node",
        "duplicate-root",
        "scope",
        "noncanonical",
        "profile",
        "snapshot",
    ],
)
def test_refuses_incomplete_catalog_inventory(tmp_path, fault):
    node, root, wal, projection = replica(tmp_path, 1)
    members = [1]
    scope = SCOPE
    retained = []
    if fault == "missing":
        (root / "wal/directory.key").unlink()
    elif fault == "extra":
        (root / "directory.key").touch()
    elif fault == "symlink":
        (root / "alias").symlink_to(root / "wal")
    elif fault == "omitted":
        members.append(2)
    elif fault == "other-node":
        node = "2"
    elif fault == "duplicate-root":
        retained.append((node, root, wal, projection))
    elif fault == "scope":
        scope = scope.upper()
    elif fault == "noncanonical":
        node = "01"
    elif fault == "profile":
        wal = ""
    elif fault == "snapshot":
        (root / "snapshots").mkdir()
        (root / "snapshots/untracked").touch()
    voters = [(node, root, wal, projection)] * (2 if fault == "duplicate" else 1)
    with pytest.raises(ValueError):
        collector.collect(scope, members, voters, retained)


def test_rechecks_first_voter_after_last_payload_pin(tmp_path, monkeypatch):
    first, last = [replica(tmp_path, node) for node in (1, 2)]
    from recovery import quepaxa_inventory

    pin = quepaxa_inventory.pin_inventory_file

    def change(path, generation, cache):
        if last[1] in path.parents:
            (first[1] / "wal/data").write_bytes(b"changed payload")
        return pin(path, generation, cache)

    monkeypatch.setattr(quepaxa_inventory, "pin_inventory_file", change)
    with pytest.raises(ValueError, match="changed during collection"):
        collector.collect(SCOPE, [1, 2], [first, last])
