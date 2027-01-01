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

"""Bounded, path-free receipts for the three-voter QuePaxa compaction drill."""

from .evidence import canonical_json_sha256
from .key_dependency import quepaxa_generation, valid_nonempty_pin
from .replica_roster import quepaxa_catalog_cut
from .quepaxa import applied_checkpoint, require_install_claim

CATALOG_REBUILD = "quepaxa_catalog_rebuild"
REBUILD_MODULE = "test_catalog_rebuild_recovery"
REBUILD_TEST = "test_encrypted_quepaxa_compacted_catalog_rebuild_retry_and_rejoin"
REBUILD_CASE = f"{REBUILD_MODULE}.py::{REBUILD_TEST}"
REBUILD_ERROR = "invalid QuePaxa catalog rebuild evidence"


def _catalog_checkpoint_set(rows):
    if not isinstance(rows, list) or len(rows) != 3:
        raise ValueError(REBUILD_ERROR)
    stores = set()
    for node, row in enumerate(rows, start=1):
        if (
            not isinstance(row, dict)
            or row.keys() != {"pin", "package", "stores"}
            or not isinstance(row["pin"], dict)
            or not valid_nonempty_pin(row["package"])
            or not isinstance(row["stores"], dict)
            or row["stores"].keys() != {"wal", "metadata"}
            or not all(map(valid_nonempty_pin, row["stores"].values()))
        ):
            raise ValueError(REBUILD_ERROR)
        pin = quepaxa_generation({"quepaxa_generation": row["pin"]})
        if pin.get("catalog_node") != node or pin["catalog_voters"] != [1, 2, 3]:
            raise ValueError(REBUILD_ERROR)
        stores.update(row["stores"].values())
    if len(stores) != 6:
        raise ValueError(REBUILD_ERROR)
    return stores


def validate_catalog_rebuild(report):
    """Reconcile both cold quorums with the exact selected generation of the replacement."""
    receipt = report.get(CATALOG_REBUILD)
    if not isinstance(receipt, dict) or receipt.keys() != {
        "prior",
        "rebuilt",
        "rewrapped",
        "remounted",
        "quorums",
    }:
        raise ValueError(REBUILD_ERROR)
    prior = receipt["prior"]
    rebuilt = receipt["rebuilt"]
    _catalog_checkpoint_set(prior)
    live = _catalog_checkpoint_set(rebuilt)
    rows = prior + rebuilt
    pins = [r["pin"] for r in rows]
    anchor = rebuilt[2]["pin"]
    generation = anchor["voter_generation"]
    cut = (anchor["cut_index"], anchor["cut_hash"])
    if (
        not anchor["catalog_install"]
        or generation is None
        or any(p["voter_generation"] is not None for p in pins[:3])
        or any(p["voter_generation"] != generation for p in pins[3:])
        or len({p["catalog_owner"] for p in pins}) != 1
        or len({p["id"] for p in pins}) != 6
        or not valid_nonempty_pin(receipt["rewrapped"])
        or len({r["package"] for r in rows} | {receipt["rewrapped"]}) != 7
        or not live.isdisjoint(prior[2]["stores"].values())
        or receipt["remounted"] != receipt["rewrapped"]
        or any(
            (p["cut_index"], p["cut_hash"]) != cut or p["snapshot_index"] != cut[0]
            for p in pins[3:]
        )
    ):
        raise ValueError(REBUILD_ERROR)
    incarnation = bytes.fromhex(anchor["catalog_owner"].rsplit("/", 1)[-1]).decode()
    quorums = receipt["quorums"]
    if not isinstance(quorums, list) or len(quorums) != 2:
        raise ValueError(REBUILD_ERROR)
    # First cold read requires the replacement plus the lagging survivor.
    # The second uses the donor plus the replacement after another write.
    prefixes = {}
    for p in pins:
        for kind in ("cut", "snapshot"):
            index, prefix = p[f"{kind}_index"], p[f"{kind}_hash"]
            if index > cut[0] or prefixes.setdefault(index, prefix) != prefix:
                raise ValueError(REBUILD_ERROR)
    for offline, observed in zip((1, 2), quorums, strict=True):
        if not isinstance(observed, dict) or observed.keys() != {"quorum", "rejoined"}:
            raise ValueError(REBUILD_ERROR)
        group = [1, 2, 3]
        seen = quepaxa_catalog_cut(
            observed["quorum"], group, incarnation, generation, offline=offline
        )
        if seen != quepaxa_catalog_cut(
            observed["rejoined"], group, incarnation, generation
        ):
            raise ValueError(REBUILD_ERROR)
        index, prefix = seen
        if (
            (
                offline == 1
                and not pins[1]["cut_index"] < index <= pins[0]["snapshot_index"]
            )
            or (offline == 2 and index < cut[0])
            or prefixes.setdefault(index, prefix) != prefix
        ):
            raise ValueError(REBUILD_ERROR)


FIELD = "quepaxa_compaction_recovery"
TEST = "test_quepaxa_compacted_consensus_key_retirement"
MODES = ("local", "installed")
CASES = {f"test_backup_restore.py::{TEST}[{mode}]": mode for mode in MODES}
ERROR = "missing or invalid QuePaxa compaction recovery evidence"
CHECKS = ("cold_reopen", "local_read", "quorum_healthy")


def observe(mode, *, scope, group, transfer_scope, copies, dependencies, recovery):
    """Join the stopped selectors, verified restart dependencies and final cursors."""
    (manifest,) = dependencies["scopes"]
    (cluster,) = recovery["final"]
    final = recovery["final"][cluster]
    pins = {
        copy["owner"].rsplit("/", 1)[-1]: copy
        for copy in copies
        if "quepaxa_generation" in copy
    }
    uses = [
        use
        for items in dependencies["voter_key_index"].values()
        for use in items
        if "transfer_role" in use
    ]
    if (
        manifest["id"] != scope["id"]
        or manifest["inventory_sha256"] != scope["inventory_sha256"]
        or set(pins) != {"4", "5", "6"}
        or any(use["voter"] not in pins for use in uses)
    ):
        raise ValueError(ERROR)
    voters = []
    for position, member in enumerate(recovery["voters"]):
        node = member["voter"]
        source = pins[node]
        pin = source["quepaxa_generation"]
        roles = []
        for use in uses:
            if use["voter"] != node:
                continue
            if (
                use["backend"] != "quepaxa"
                or use["cluster"] != cluster
                or use["restart_index"] != position
                or use["scope_id"] != member["scope_id"]
                or use["ref"] != source["ref"]
                or use["group"] != pin["group"]
                or use["transfer_scope"] != pin["transfer_scope"]
                or use["generation_id"] != pin["id"]
                or use["selector_sha256"] != pin["selector_sha256"]
                or use["snapshot_index"] != pin["snapshot_index"]
                or use["package_sha256"] != source["quepaxa_package_sha256"]
            ):
                raise ValueError(ERROR)
            roles.append(use["transfer_role"])
        if (
            member["cluster"] != cluster
            or node not in final["local_reads"]
            or source["ref"] not in member["stores"]
        ):
            raise ValueError(ERROR)
        cursor = bytes.fromhex(final["data_checkpoints"][node][str(group)])
        _, applied = applied_checkpoint(cursor, group)
        require_install_claim(cursor, pin["snapshot_index"], pin.get("install_tag"))
        voters.append(
            {
                "voter": int(node),
                "installed": "install_tag" in pin,
                "generation_sha256": pin["selector_sha256"],
                "snapshot_index": pin["snapshot_index"],
                "recovered_index": applied,
                "dependency_scope_sha256": canonical_json_sha256(
                    [
                        member["scope_id"],
                        member["inventory_sha256"],
                        pin["group"],
                        pin["transfer_scope"],
                    ]
                ),
                "roles": sorted(roles),
                "store_count": len(member["stores"]),
                **{check: member[check] for check in CHECKS},
            }
        )
    return validate(
        {
            "mode": mode,
            "scope_sha256": canonical_json_sha256(
                [scope["id"], scope["inventory_sha256"], group, transfer_scope]
            ),
            "voters": voters,
        },
        mode,
    )


def validate(row, mode):
    """Accept precisely the observations this fixture can emit, on its own case."""
    if (
        row.keys() != {"mode", "scope_sha256", "voters"}
        or mode not in MODES
        or row["mode"] != mode
        or not valid_nonempty_pin(row["scope_sha256"])
        or not isinstance(row["voters"], list)
        or len(row["voters"]) != 3
    ):
        raise ValueError(ERROR)
    seen = set()
    for node, voter in enumerate(row["voters"], start=4):
        if (
            not isinstance(voter, dict)
            or voter.keys()
            != {
                "voter",
                "installed",
                "generation_sha256",
                "snapshot_index",
                "recovered_index",
                "dependency_scope_sha256",
                "roles",
                "store_count",
                *CHECKS,
            }
            or type(voter["voter"]) is not int
            or voter["voter"] != node
            or voter["installed"] is not (mode == "installed" and node == 6)
            or not valid_nonempty_pin(voter["generation_sha256"])
            or voter["generation_sha256"] in seen
            or type(voter["snapshot_index"]) is not int
            or type(voter["recovered_index"]) is not int
            or not 0 < voter["snapshot_index"] <= voter["recovered_index"] < 2**64
            or (
                voter["installed"]
                and voter["recovered_index"] == voter["snapshot_index"]
            )
            or voter["dependency_scope_sha256"] != row["scope_sha256"]
            or voter["roles"]
            not in (
                ["payload", "primary", "witness"],
                ["frozen", "payload", "primary", "witness"],
            )
            or type(voter["store_count"]) is not int
            or voter["store_count"] != 6
            or any(voter[check] is not True for check in CHECKS)
        ):
            raise ValueError(ERROR)
        seen.add(voter["generation_sha256"])
    return row
