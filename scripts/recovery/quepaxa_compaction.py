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

"""Authenticate the selected generation for retirement and stopped rotation."""

import json
import os
import re
import time
from pathlib import Path

from .evidence import pin_inventory_file
from .generations import recovery_generation
from .key_dependency import quepaxa_transfer
from .quepaxa import parse_consensus_owner
from .quepaxa_journals import require_transfer_coverage, resolve_generation
from .retained_inventory import directory_envelope_members, match_history_pin


def verify_compaction(
    copy, binary, source, observed, deadline, native_report, max_input_bytes=None
):
    """Bind the selected WAL and its authenticated snapshot to one stopped voter."""
    incarnation, app, group, epoch, _, role = parse_consensus_owner(copy["owner"])
    if role != "wal" or not app or "quepaxa_history" in copy:
        raise ValueError("expected an active QuePaxa data WAL")
    root = (
        source.parents[1]
        if copy["quepaxa_generation"]["id"] is None
        else source.parents[2]
    )
    if epoch <= 1 and copy["quepaxa_generation"]["id"] is None:
        raise ValueError("expected a successor epoch")
    envelopes, required, generations, snapshots = directory_envelope_members(
        root, track_payloads=True
    )
    selected = resolve_generation(root, generations)
    # A private rewrite uses the same reserved name as a published generation.
    # As for restart, the stopped root must have only the selected directory.
    # Inspect the pinned walk, including stages that do not have a key yet.
    selected_key = selected.wal / "directory.key"
    initial = selected.generation_id is not None and (root / "wal") in generations
    unselected = sum(
        1
        for path in generations
        if re.fullmatch(r"quepaxa-wal-[0-9a-f]{32}", path.name)
        and path.parent == root
        and path != selected.wal.parent
    )
    if (
        selected.snapshot is None
        or source != selected_key
        or initial
        or unselected
        or envelopes != {source}
        or not required <= envelopes
        or snapshots
    ):
        # Report only fixed categories and counts. Member names can contain
        # operator-supplied identifiers and are unbounded in number.
        raise ValueError(
            "unexpected QuePaxa generation members "
            f"(missing_snapshot={selected.snapshot is None}, "
            f"wrong_source={source != selected_key}, "
            f"missing_key={selected_key not in envelopes}, "
            f"initial_wal={initial}, unselected_generations={unselected}, "
            f"extra_keys={len(envelopes) - int(selected_key in envelopes)}, "
            f"missing_dependencies={sum(key not in envelopes for key in required)}, "
            f"raft_snapshot_members={len(snapshots)})"
        )
    require_transfer_coverage(generations, [selected.snapshot])
    observed.extend(generations.items())
    observed.append(
        recovery_generation(Path(os.environ["ANTFLY_QUEPAXA_DATA_SNAPSHOT_KEYRING"]))
    )
    command = [
        binary,
        "storage",
        "verify-quepaxa-compaction",
        root,
        incarnation,
        str(app),
        str(group),
        str(epoch),
    ]
    if max_input_bytes is not None:
        if sum(member[2] for member in generations.values()) > max_input_bytes:
            raise ValueError("QuePaxa generation exceeds input limit")
        command.extend(("--max-input-bytes", str(max_input_bytes)))
    _, digest = pin_inventory_file(
        selected.snapshot, generations[selected.snapshot], {}
    )
    if digest != copy["quepaxa_package_sha256"]:
        raise ValueError("wrong QuePaxa generation package")
    report = native_report(command, deadline - time.monotonic())
    if not isinstance(report, dict):
        raise ValueError("invalid compaction receipt")
    transfer = report.pop("transfer")
    anchors = {
        "group": group,
        "id": selected.generation_id.hex()
        if selected.generation_id is not None
        else None,
        "cut_index": selected.cut_index,
        "cut_hash": selected.cut_hash.hex() if selected.cut_hash is not None else None,
        "snapshot_index": selected.snapshot_index,
        "snapshot_hash": selected.snapshot_hash.hex(),
    }
    expected = dict(
        anchors, version=1, incarnation=incarnation, application=app, epoch=epoch
    )
    if not isinstance(transfer, dict) or json.dumps(
        report, sort_keys=True
    ) != json.dumps(expected, sort_keys=True):
        raise ValueError("wrong QuePaxa compaction identity")
    row = {
        "quepaxa_generation": selected.pin(group, transfer["transfer_scope"]),
        "quepaxa_package_sha256": digest,
        "quepaxa_transfer": transfer,
    }
    match_history_pin(copy, row)
    quepaxa_transfer({**copy, **row})
    return row
