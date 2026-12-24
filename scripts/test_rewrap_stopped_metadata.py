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
import sys

import pytest
import rewrap_stopped_metadata as rotate


@pytest.fixture
def voter(tmp_path, monkeypatch):
    root = tmp_path.resolve() / "voter"
    command = [
        "--root",
        str(root),
        "--antfly",
        sys.executable,
        "--node",
        "2",
        "--incarnation",
        "ab" * 16,
    ]
    for i, target in enumerate(rotate.catalog_targets(2, "00" * 32)):
        directory = root / target.path
        directory.mkdir(parents=True)
        (directory / "directory.key").write_bytes(target.role.encode())
        (directory / "payload").write_bytes(b"data")
        command.append("--" + target.role)
        for j in (0, 1):
            name = f"{target.role}-{j}"
            path = tmp_path / name
            path.write_text(
                json.dumps(
                    dict(active=name, keys=[dict(id=name, key=f"{2 * i + j:02x}" * 32)])
                )
            )
            path.chmod(0o600)
            command.append(str(path))

    def verify(binary, path, owner, current, ids):
        return dict(
            store_id=owner,
            sha256=hashlib.sha256((path / "directory.key").read_bytes()).hexdigest(),
        )

    monkeypatch.setattr(rotate, "verify", verify)
    writes = []
    monkeypatch.setattr(rotate, "rewrap", lambda *args: writes.append(args))
    plan = tmp_path / "plan"
    plan.write_text(json.dumps(rotate.run(command)))
    approved = [
        *command,
        "--plan",
        str(plan),
        "--expect-plan-sha256",
        hashlib.sha256(plan.read_bytes()).hexdigest(),
    ]
    yield root, command, approved
    assert not writes


@pytest.mark.parametrize(
    "fault",
    [
        "plan",
        "role",
        "payload",
        "missing",
        "extra",
        "owner",
        "group",
        "node",
        "ring",
        "alias",
        "renamed",
    ],
)
def test_refuses_stale_or_incomplete_plan_before_writing(voter, fault):
    root, command, approved = voter
    work = root.parent
    if fault == "plan":
        with (work / "plan").open("a") as f:
            f.write(" ")
    elif fault == "role":
        approved[approved.index("--wal") + 1] = str(work / "metadata-0")
    elif fault == "payload":
        (root / "metadata/metadata-apply-store/payload").write_bytes(b"changed")
    elif fault == "missing":
        (root / "metadata/metadata-apply-store/directory.key").unlink()
    elif fault == "extra":
        (root / "directory.key").write_bytes(b"extra")
    elif fault == "owner":
        approved.extend(["--incarnation", "11" * 16])
    elif fault == "group":
        approved.extend(["--agent-group", "901"])
    elif fault == "node":
        approved.extend(["--node", "1"])
    elif fault == "ring":
        with (work / "wal-1").open("a") as f:
            f.write(" ")
    elif fault == "alias":
        ring = work / "metadata-1"
        data = json.loads(ring.read_bytes())
        data["keys"][0]["key"] = "00" * 32
        ring.write_text(json.dumps(data))
        with pytest.raises(rotate.InvalidRotation, match="independent"):
            rotate.run(command)
    else:
        root.rename(work / "moved")
        root.mkdir()
    with pytest.raises(rotate.InvalidRotation):
        rotate.run([*approved, "--advance"])


def test_advance_requires_approved_plan(voter):
    _, command, approved = voter
    with pytest.raises(rotate.InvalidRotation, match="pinned plan"):
        rotate.run([*command, "--advance"])
    assert rotate.run(approved)["pending"] == ["wal", "metadata"]


@pytest.mark.parametrize(
    "fault",
    [
        None,
        "pending",
        "pin",
        "owner",
        "role",
        "key",
        "audit",
        "payload",
        "group",
        "missing",
        "swapped",
        "node",
    ],
)
def test_fleet_matches_both_successors_to_cold_member(voter, fault):
    from recovery import voter_rotation as fleet

    root, _, _ = voter
    plan = json.loads((root.parent / "plan").read_bytes())
    targets = rotate.catalog_targets(2, plan["incarnation"].encode().hex())
    copies = []
    rows = []
    final = dict(plan, pending=[], stores={})
    member = dict(voter="2", stores={})
    for index, target in enumerate(targets):
        role = target.role
        owner = target.owner
        for i, document in enumerate((plan, final)):
            key = plan["rings"][role][i]["id"]
            row = document["stores"][role] = dict(
                format="directory_key",
                store_id=f"{index + 1:02x}" * 16,
                index_format="primary",
                envelope_cipher="aes256-gcm",
                required_wal_cipher="aes256-gcm",
                wrapping_key_id=key,
                sha256=f"{2 * index + i:02x}" * 32,
                key_dependency=dict(
                    version=1,
                    role="directory",
                    scope="antfly/directory-primary-key/v1",
                    member=owner,
                    revision=1,
                    key_reference=key,
                    key_version=None,
                    cipher="aes256-gcm",
                    recovery="cold_reopen_and_read",
                ),
            )
        copies.append(
            dict(
                path=str(root / target.path / "directory.key"),
                ref=role,
                format="directory_key",
                owner=owner,
                sha256=row["sha256"],
            )
        )
        rows.append(
            dict(
                ref=role,
                object_id=row["store_id"],
                wrapping_key_id=key,
                key_dependency=row["key_dependency"],
            )
        )
        member["stores"][role] = key
    pin = dict(root=str(root), plan="plan", completion="completion")
    docs = {"plan": json.dumps(plan).encode()}
    final["plan_sha256"] = pin["plan_sha256"] = hashlib.sha256(docs["plan"]).hexdigest()
    if fault == "pending":
        final["pending"] = ["metadata"]
    elif fault == "pin":
        final["plan_sha256"] = "0" * 64
    elif fault == "owner":
        copies[0]["owner"] = copies[1]["owner"]
    elif fault == "role":
        final["stores"]["wal"] = final["stores"]["metadata"]
    elif fault == "key":
        member["stores"]["metadata"] = "metadata-0"
    elif fault == "audit":
        rows[1]["object_id"] = "f" * 32
    elif fault == "payload":
        final["payload_generation_sha256"] = "0" * 64
    elif fault == "group":
        final["agent_group"] = 901
    elif fault == "missing":
        del member["stores"]["wal"]
    elif fault == "swapped":
        member["stores"] = {"metadata": "wal-1", "wal": "metadata-1"}
    elif fault == "node":
        member["voter"] = "3"
    docs["completion"] = json.dumps(final).encode()
    pin["completion_sha256"] = hashlib.sha256(docs["completion"]).hexdigest()
    entry = dict(
        voter_rotations=[pin], scope=dict(directory_envelope_roots=[str(root)])
    )

    def check():
        _, rotations = fleet.reconcile(
            entry, copies, dict(copies=rows), docs.__getitem__
        )
        assert rotations["metadata", 2].predecessors == {"wal-0", "metadata-0"}
        fleet.require_live_roster(rotations, [member])

    if fault:
        with pytest.raises(ValueError):
            check()
    else:
        check()
