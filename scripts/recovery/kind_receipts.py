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

"""Reconcile kind rotation receipts against the drill's QuePaxa topology."""

import hashlib
import re

from recovery.key_dependency import EnvelopeDependency, evidence_rows, valid_source_pin

CATALOG_GROUP = (1 << 63) | 1
_CATALOG_APP = int.from_bytes(b"AFMCATL1", "big")


CATALOG_STORES = {"wal": "wal", "metadata": "metadata/metadata-apply-store"}


def catalog_targets(node, incarnation):
    suffix = f"{incarnation}/{_CATALOG_APP}/{CATALOG_GROUP}/1/{node}"
    return [
        (role, path, f"quepaxa-{role}/{suffix}")
        for role, path in CATALOG_STORES.items()
    ]


def data_groups(report):
    """Preserve range order so a restored catalog cannot exchange two shards."""
    if "groups" in report:
        groups = report["groups"]
        if "group" in report or not isinstance(groups, list) or len(groups) != 3:
            raise ValueError("invalid kind shard roster")
    else:
        groups = [report.get("group")]
    return checked_groups(groups)


def checked_groups(groups):
    if len(groups) not in (1, 3):
        raise ValueError("invalid kind shard roster")
    if any(type(g) is not int or not 0 < g < 2**63 for g in groups):
        raise ValueError("invalid kind data group")
    if len(set(groups)) != len(groups):
        raise ValueError("duplicate kind data group")
    return tuple(groups)


def data_store_count(groups):
    return 2 + 4 * len(groups)


def data_targets(node, incarnation, applications, root):
    # Root projection and transaction sessions are shared across every shard.
    targets = [
        ("data", "data-apply-store", f"antfly/data-raft/apply/v1/{root}/root"),
        ("primary", "api-transaction-sessions", f"antfly/data-sessions/v1/{root}"),
    ]
    for group, application in applications.items():
        targets.extend(_shard_targets(node, incarnation, application, group, root))
    return targets


def _shard_targets(node, incarnation, application, group, root):
    table = f"group-{group}/table-db"
    primary = hashlib.sha256(
        b"antfly/embedded/directory-table-owner/v1\0"
        + f"antfly/quepaxa/table-root/v1/{root}".encode()
        + group.to_bytes(8, "little")
    ).hexdigest()
    journal = hashlib.sha256(
        b"antfly/quepaxa/change-journal/v1\0" + primary.encode()
    ).hexdigest()
    apply = f"antfly/data-raft/apply/v1/{root}"
    return [
        (
            "wal",
            f"group-{group}/node-{node}/wal",
            f"quepaxa-wal/{incarnation}/{application}/{group}/1/{node}",
        ),
        ("data", f"data-apply-groups/group-{group}", f"{apply}/group-{group}"),
        ("primary", table, primary),
        ("primary", table + "/change_journal", journal),
    ]


def _index(rows, voters, per_voter, stores, envelopes):
    indexed = {}
    if len(evidence_rows(rows)) != len(voters) * per_voter:
        raise ValueError("incomplete kind rotation inventory")
    for row in rows:
        node, path = row.get("voter"), row.get("store")
        store, envelope = row.get("store_id"), row.get("envelope_sha256")
        if (
            type(node) is not int
            or node not in voters
            or not isinstance(path, str)
            or (node, path) in indexed
            or not isinstance(store, str)
            or not re.fullmatch("[0-9a-f]{32}", store)
            or not int(store, 16)
            or store in stores
            or not valid_source_pin(envelope)
            or envelope in envelopes
            or row.get("old_key_rejected") is not True
            or not isinstance(row.get("key_dependency"), dict)
        ):
            raise ValueError("invalid or duplicate kind rotation receipt")
        indexed[node, path] = row
        stores.add(store)
        envelopes.add(envelope)
    return indexed


def _identity(index, node, path, pattern):
    member = index.get((node, path), {}).get("key_dependency", {}).get("member")
    match = re.fullmatch(pattern, member) if isinstance(member, str) else None
    if not match:
        raise ValueError("missing or invalid rotation owner")
    return match[1]


def _verify_targets(index, node, targets):
    for role, path, owner in targets:
        row = index.get((node, path))
        if (
            not row
            or row.get("wrapping_key_id") != f"{node}-{role}-2"
            or row.get("envelope_cipher") != "aes256-gcm"
        ):
            raise ValueError("missing store or wrong successor key")
        # The kind fixtures provision the default directory envelope suite.
        EnvelopeDependency.read(
            row,
            "directory_key",
            owner=owner,
            required=True,
        )


def verify_reopened(rows, node, targets):
    """Re-derive store owners from the recovered disk before accepting hashes."""
    index = _index(rows, [node], len(targets), set(), set())
    _verify_targets(index, node, targets)


def verify_receipts(report):
    """Check every successor owner, including shared WAL and per-replica identities."""
    audit = report.get("audit")
    data = audit in ("kind-data-rotation", "kind-volume-recovery")
    if not data and (audit != "kind-catalog-rotation" or "catalog_rotations" in report):
        raise ValueError("unexpected kind rotation inventory")
    stores, envelopes = set(), set()
    catalog = _index(
        report.get("catalog_rotations" if data else "rotations"),
        range(1, 4),
        2,
        stores,
        envelopes,
    )
    # The incarnation is a hex-encoded 32-character lowercase hex token.
    incarnation = _identity(
        catalog, 1, "wal", r"quepaxa-wal/((?:3[0-9]|6[1-6]){32})/.*"
    )
    for node in range(1, 4):
        _verify_targets(catalog, node, catalog_targets(node, incarnation))
    if not data:
        return
    groups = data_groups(report)
    index = _index(
        report.get("rotations"),
        range(4, 7),
        data_store_count(groups),
        stores,
        envelopes,
    )
    applications = {}
    for group in groups:
        application = int(
            _identity(
                index,
                4,
                f"group-{group}/node-4/wal",
                r"quepaxa-wal/[^/]+/([1-9][0-9]{0,19})/.*",
            )
        )
        if application >= 2**64:
            raise ValueError("invalid kind data application")
        applications[group] = application
    roots = set()
    for node in range(4, 7):
        root = _identity(
            index,
            node,
            "data-apply-store",
            r"antfly/data-raft/apply/v1/([0-9a-f]{32})/root",
        )
        if not int(root, 16) or root in roots:
            raise ValueError("invalid or duplicate kind data root")
        roots.add(root)
        _verify_targets(
            index, node, data_targets(node, incarnation, applications, root)
        )
