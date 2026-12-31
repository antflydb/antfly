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

from .evidence import check_catalog_generation, pin_inventory_file
from .generations import recovery_generation
from .key_dependency import quepaxa_transfer
from .quepaxa import CATALOG_GROUP, CATALOG_STORES, parse_consensus_owner
from .replica_directories import CATALOG_JOBS
from .quepaxa_journals import (
    require_transfer_coverage,
    resolve_generation,
    resolve_catalog_generation,
)
from .retained_inventory import (
    directory_envelope_members,
    match_history_pin,
    require_generation_pin,
)


def verify_compaction(
    copy,
    binary,
    source,
    observed,
    deadline,
    native_report,
    max_input_bytes=None,
    *,
    catalog_keyring=None,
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
    catalog = group == CATALOG_GROUP
    if catalog:
        require_generation_pin(copy)
        if not catalog_keyring:
            raise ValueError("missing catalog snapshot recovery authority")
        pin = copy["quepaxa_generation"]
        selected = resolve_catalog_generation(root, generations)
        check_catalog_generation(root, generations, pin["voter_generation"])
    else:
        if catalog_keyring is not None:
            raise ValueError("catalog keyring supplied for a data WAL")
        selected = resolve_generation(root, generations)
    # A private rewrite uses the same reserved name as a published generation.
    # As for restart, the stopped root must have only the selected directory.
    # Inspect the pinned walk, including stages that do not have a key yet.
    selected_key = selected.wal / "directory.key"
    expected_envelopes = {source}
    if catalog:
        expected_envelopes.add(root / CATALOG_STORES["metadata"] / "directory.key")
        if root / CATALOG_JOBS in generations:
            expected_envelopes.add(root / CATALOG_JOBS / "directory.key")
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
        or envelopes != expected_envelopes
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
            f"extra_keys={len(envelopes - expected_envelopes)}, "
            f"missing_dependencies={sum(key not in envelopes for key in required)}, "
            f"raft_snapshot_members={len(snapshots)})"
        )
    require_transfer_coverage(generations, [selected.snapshot])
    observed.extend(generations.items())
    observed.append(
        recovery_generation(
            Path(
                catalog_keyring
                if catalog
                else os.environ["ANTFLY_QUEPAXA_DATA_SNAPSHOT_KEYRING"]
            )
        )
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
    if catalog:
        command.extend(
            [
                "--catalog-node",
                str(pin["catalog_node"]),
                "--catalog-voters",
                ",".join(map(str, pin["catalog_voters"])),
            ]
        )
        if pin["voter_generation"] is not None:
            command.extend(["--voter-generation", pin["voter_generation"]])
        command.extend(["--catalog-keyring", str(catalog_keyring)])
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
    report = dict(report)
    transfer = report.pop("catalog_snapshot" if catalog else "transfer")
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
    if catalog:
        expected.update(
            {
                field: pin[field]
                for field in ("catalog_node", "catalog_voters", "voter_generation")
            }
        )
        if (
            not isinstance(transfer, dict)
            or transfer.get("size_bytes") != generations[selected.snapshot][2]
        ):
            raise ValueError("wrong QuePaxa catalog snapshot size")
    if not isinstance(transfer, dict) or json.dumps(
        report, sort_keys=True
    ) != json.dumps(expected, sort_keys=True):
        raise ValueError("wrong QuePaxa compaction identity")
    row = {
        "quepaxa_generation": (
            selected.catalog_pin(
                copy["owner"], pin["catalog_voters"], pin["voter_generation"]
            )
            if catalog
            else selected.pin(group, transfer["transfer_scope"])
        ),
        "quepaxa_package_sha256": digest,
        ("quepaxa_catalog_snapshot" if catalog else "quepaxa_transfer"): transfer,
    }
    match_history_pin(copy, row)
    quepaxa_transfer({**copy, **row})
    return row
