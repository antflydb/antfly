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
