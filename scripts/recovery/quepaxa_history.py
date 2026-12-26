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

"""Pin sealed predecessor WALs to independently approved QuePaxa ready cuts."""

import json
from pathlib import Path
from typing import NamedTuple

from recovery.evidence import pin_inventory_file
from recovery.quepaxa import Shard
from recovery.quepaxa_journals import HISTORY_PACKAGE, require_transfer_coverage
from recovery.retained_inventory import (
    directory_envelope_members,
    inventory,
    require_history_pin,
)


class HistoryDirectory(NamedTuple):
    role: str
    path: str
    owner: str
    quepaxa_history: dict
    predecessor_owner: str


def history_targets(node, scope, histories):
    """Derive the same path as catalogPath and nameFor in quepaxa_history_archives.zig."""
    seen = set()
    for application, profile, pin in histories:
        if not isinstance(profile, str) or not profile.strip():
            raise ValueError("missing QuePaxa archive recovery profile")
        if not isinstance(pin, dict) or not isinstance(pin.get("ready"), dict):
            raise ValueError("missing QuePaxa history ready cut")
        ready = pin["ready"]
        shard = Shard(ready.get("group"), application, ready.get("predecessor_epoch"))
        owner = shard.history_owner(node, scope)
        path = f"quepaxa-history-archives/{scope}/{shard.group}-{shard.epoch}/wal"
        if path in seen:
            raise ValueError("duplicate QuePaxa history archive")
        seen.add(path)
        # Validate all pin fields, including node, transfer scope and voter count,
        # before using this archive to account for an enrollment.
        require_history_pin(
            {"path": f"{path}/directory.key", "owner": owner, "quepaxa_history": pin}
        )
        yield (
            path,
            HistoryDirectory("history", path, owner, pin, shard.wal_owner(node, scope)),
            profile,
        )


def history_fields(root, target, generations, cache):
    """Bind the manifest to the same filesystem snapshot as its directory key.

    Full replay and transfer verification are performed by the retained-key verifier.
    """
    manifest = Path(root, target.path).parent / "archive.v1.json"
    generation = generations.get(manifest)
    # The native verifyRetained reader rejects a full 4096-byte buffer.
    if generation is None or not 0 < generation[2] < 4096:
        raise ValueError("missing or invalid QuePaxa history manifest")
    _, digest = pin_inventory_file(manifest, generation, cache)
    if digest != target.quepaxa_history["manifest_sha256"]:
        raise ValueError("QuePaxa history manifest differs from the approved pin")
    return {"quepaxa_history": target.quepaxa_history}


def collect_archive(root, node, scope, application, pin, *, ref):
    """Inventory a single sealed archive for replay with an explicit keyring.

    Only the archive subtree is covered. A voter retirement still requires
    the entire stopped disk inventory, including its other generations.
    """
    ((_, target, _),) = history_targets(node, scope, [(application, "archive", pin)])
    root = Path(root).absolute()
    archive = (root / target.path).parent
    snapshot = directory_envelope_members(archive, track_payloads=True)
    envelopes, required, generations, snapshots = snapshot
    require_transfer_coverage(
        generations, [archive / HISTORY_PACKAGE] if "snapshot_index" in pin else ()
    )
    envelope = archive / "wal/directory.key"
    if envelopes != {envelope} or not required <= envelopes or snapshots:
        raise ValueError("expected a single sealed QuePaxa archive WAL")
    cache = {}
    _, digest = pin_inventory_file(envelope, generations[envelope], cache)
    row = dict(
        ref=ref,
        format="directory_key",
        path=str(envelope),
        owner=target.owner,
        sha256=digest,
        **history_fields(root, target, generations, cache),
    )
    manifest = {"version": 1, "copies": [row]}
    inventory(json.dumps(manifest))
    if directory_envelope_members(archive, track_payloads=True) != snapshot:
        raise ValueError("QuePaxa archive changed during collection")
    return manifest
