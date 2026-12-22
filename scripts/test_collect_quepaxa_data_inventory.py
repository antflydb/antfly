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
import shutil
import sys
import zlib

import pytest

import collect_quepaxa_data_inventory as collector
from recovery.quepaxa import Shard
from verify_retained_backup_keys import inventory


SCOPE = "ab" * 16
ROOT = "01" * 16
SHARDS = [Shard(12, 91, 2), Shard(13, 92)]


def replica(tmp_path, node):
    disk = tmp_path.resolve() / f"disk-{node}"
    paths = ["data-apply-store", "api-transaction-sessions"]
    for group, suffix in ((12, "-quepaxa-epoch-2"), (13, "")):
        paths.extend(
            [
                f"group-{group}/node-{node}{suffix}/wal",
                f"data-apply-groups/group-{group}",
                f"group-{group}/table-db",
                f"group-{group}/table-db/change_journal",
            ]
        )
    for path in paths:
        store = disk / path
        store.mkdir(parents=True)
        (store / "directory.key").write_bytes(path.encode())
    raw = b"AFROOTI1" + (1).to_bytes(4, "little") + bytes.fromhex(ROOT)
    (disk / "root_identity.checkpoint").write_bytes(
        raw + zlib.crc32(raw).to_bytes(4, "little")
    )
    return str(node), disk, ROOT, "journal", "apply", "table"


def test_data_inventory_cli_retained_and_active(tmp_path, monkeypatch, capsys):
    voter = replica(tmp_path, 4)
    old = shutil.copytree(voter[1], tmp_path.resolve() / "old")
    args = [
        "collect",
        "--incarnation",
        SCOPE,
        "--members",
        "4",
        "--shard",
        "12",
        "91",
        "2",
        "--shard",
        "13",
        "92",
        "1",
        "--voter",
        *map(str, voter),
        "--retained",
        "4",
        str(old),
        ROOT,
        "previous",
        "apply",
        "table",
    ]
    monkeypatch.setattr(sys, "argv", args)
    collector.main()
    raw = capsys.readouterr().out
    inventory(raw)
    rows = json.loads(raw)["copies"]
    assert len(rows) == len({row["ref"] for row in rows}) == 20
    assert len({row["owner"] for row in rows}) == 10
    for offset, wal in [(0, "journal"), (10, "previous")]:
        assert [row["recovery_profile"] for row in rows[offset : offset + 10]] == [
            "apply",
            "table",
            wal,
            "apply",
            "table",
            "table",
            wal,
            "apply",
            "table",
            "table",
        ]
        assert (
            rows[offset + 2]["owner"] == f"quepaxa-wal/{SCOPE.encode().hex()}/91/12/2/4"
        )
        assert (
            rows[offset + 5]["sha256"]
            == hashlib.sha256(b"group-12/table-db/change_journal").hexdigest()
        )


@pytest.mark.parametrize(
    "fault", ["missing", "epoch", "unlisted", "shared", "invalid", "roster", "extra"]
)
def test_data_inventory_fails_closed(tmp_path, fault):
    voter = replica(tmp_path, 4)
    disk = voter[1]
    members = [4]
    voters = [voter]
    shards = SHARDS
    if fault == "missing":
        (disk / "group-12/table-db/change_journal/directory.key").unlink()
    elif fault == "epoch":
        shards = [Shard(12, 91), SHARDS[1]]
    elif fault == "unlisted":
        shards = SHARDS[:1]
    elif fault == "shared":
        voters.append(replica(tmp_path, 5))
        members.append(5)
    elif fault == "invalid":
        voters = [("4", disk, "0" * 32, *voter[3:])]
    elif fault == "roster":
        members = [4.0]
    elif fault == "extra":
        (disk / "group-12/table-db.restore-stage-a-b").mkdir()
        (disk / "group-12/table-db.restore-stage-a-b/directory.key").touch()
    with pytest.raises(ValueError):
        collector.collect(SCOPE, members, shards, voters)


@pytest.mark.parametrize("fault", ["missing", "checksum", "identity", "version"])
def test_reject_unverified_retained_root(tmp_path, fault):
    voter = replica(tmp_path, 4)
    old = shutil.copytree(voter[1], tmp_path.resolve() / "old")
    path = old / "root_identity.checkpoint"
    root_id = ROOT
    if fault == "missing":
        path.unlink()
    elif fault == "checksum":
        path.write_bytes(path.read_bytes()[:28] + bytes(4))
    elif fault == "identity":
        root_id = "02" * 16
    else:
        raw = bytearray(path.read_bytes()[:28])
        raw[8] = 2
        path.write_bytes(raw + zlib.crc32(raw).to_bytes(4, "little"))
    with pytest.raises(ValueError, match="checkpoint"):
        collector.collect(
            SCOPE, [4], SHARDS, [voter], [("4", old, root_id, *voter[3:])]
        )
