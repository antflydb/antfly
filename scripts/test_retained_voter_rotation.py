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

"""Detached proof of mixed live and retained rotation coverage."""

from copy import deepcopy
import hashlib
import json
from pathlib import Path
import sys

import pytest
import rewrap_stopped_voter as rotate
from recovery import voter_rotation
from recovery.evidence import table_owners
import test_rewrap_stopped_voter

voter = test_rewrap_stopped_voter.voter


@pytest.mark.parametrize(
    "fault",
    [
        None,
        "historical_key",
        "conflicting_ids",
        "unknown_group",
        "wrong_backend",
        "staging",
        "alias",
        "missing_journal",
        "missing_primary",
        "extra_journal",
        "live",
        "owner",
        "receipt",
        "envelope",
        "ring",
        "missing_ring",
        "unplanned",
        "missing_root",
        "missing_envelope",
    ],
)
def test_fleet_distinguishes_frozen_cuts_from_live_stores(voter, fault):
    plan = json.loads(voter.plan.read_bytes())
    final = rotate.run([*voter.command, "--max-envelopes", "5"])
    copies = rotate.run(
        [*voter.command, "--antfly", sys.executable, "--inventory-profile", "live"]
    )["copies"]
    live = {c["ref"] for c in copies if c["format"] == "directory_key"}
    roots = [str(p) for p in voter.paths if p.name != "change_journal"]
    plan["retained_keyring"] = plan["current"].copy()
    if fault in ("historical_key", "conflicting_ids"):
        plan["retained_keyring"]["id"] = "historical"
        if fault == "historical_key":
            plan["retained_keyring"]["sha256"] = "a" * 64
    retained = plan["retained_stores"] = {}
    group = "group-51"
    frozen = group + "/table-db.frozen-import-" + "a" * 64
    image = frozen + ".generation-images/" + "b" * 64
    archive = group + "/table-db/frozen-archive-" + "c" * 64
    archive = {
        "unknown_group": archive.replace(group, "group-50"),
        "staging": archive.replace("table-db", "table-db.restore-stage-2-ab"),
        "alias": group + "/../" + archive,
        "live": group + "/table-db",
        "extra_journal": archive + "/change_journal",
    }.get(fault, archive)
    backend = plan["backend"]
    if fault == "wrong_backend":
        backend = "quepaxa" if backend == "raft" else "raft"
    owners = table_owners(backend, plan["root_id"], 51, frozen=True)
    for name in (frozen, frozen + "/change_journal", image, archive):
        journal = name.endswith("/change_journal")
        if (fault == "missing_journal" and journal) or (
            fault == "missing_primary" and name == frozen
        ):
            continue
        owner = owners[journal]
        # Immutable images and archives legitimately retain the source store ID.
        source = "group-51/table-db" + ("/change_journal" if journal else "")
        row = deepcopy(plan["stores"][source])
        row["key_dependency"]["member"] = owner
        row["key_dependency"]["key_reference"] = row["wrapping_key_id"] = plan[
            "retained_keyring"
        ]["id"]
        row["sha256"] = hashlib.sha256(name.encode()).hexdigest()
        retained[name] = row
        copies.append(
            dict(
                ref=name,
                format="directory_key",
                path=str(voter.root / name / "directory.key"),
                owner=owner,
                sha256=row["sha256"],
                recovery_profile="history",
            )
        )
    roots.append(str(voter.root / frozen))
    if fault != "missing_root":
        roots.append(str(voter.root / image))
    if fault == "missing_envelope":
        copies.pop()
    rows = []
    for item in copies:
        envelope = Path(item.get("envelope", item["path"]))
        store = (final["stores"] | retained)[
            str(envelope.parent.relative_to(voter.root))
        ]
        rows.append(
            dict(
                ref=item["ref"],
                object_id=store["store_id"],
                wrapping_key_id=store["wrapping_key_id"],
                key_dependency=store["key_dependency"],
            )
        )
    if fault == "receipt":
        rows[-1]["wrapping_key_id"] = "new"
    elif fault == "owner":
        copies[-1]["owner"] = owners[1]
    elif fault == "envelope":
        copies[-1]["sha256"] = "d" * 64
    elif fault == "ring":
        plan["retained_keyring"] = plan["successor"]
    elif fault == "missing_ring":
        del plan["retained_keyring"]
    elif fault == "unplanned":
        del retained[archive]
    voter.plan.write_text(json.dumps(plan))
    final["plan_sha256"] = hashlib.sha256(voter.plan.read_bytes()).hexdigest()
    completed = voter.plan.with_name("completed.json")
    completed.write_text(json.dumps(final))
    pin = dict(
        root=str(voter.root),
        plan=voter.plan,
        plan_sha256=final["plan_sha256"],
        completion=completed,
        completion_sha256=hashlib.sha256(completed.read_bytes()).hexdigest(),
    )
    entry = dict(scope=dict(directory_envelope_roots=roots), voter_rotations=[pin])

    def replay():
        return voter_rotation.reconcile(
            entry, copies, dict(copies=rows), Path.read_bytes
        )

    if fault not in (None, "historical_key"):
        with pytest.raises((ValueError, KeyError)):
            replay()
    else:
        (summary,), rotated = replay()
        assert summary["retained_stores"] == 4
        assert rotated[plan["root_id"]].refs == live
