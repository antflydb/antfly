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

import pytest

from recovery.kind_receipts import data_targets, verify_receipts
from recovery.quepaxa import catalog_targets


def add_receipts(report, *, incarnation="ab" * 16, offset=0):
    incarnation = incarnation.encode().hex()
    sequence = offset

    def receipts(voters, targets):
        nonlocal sequence
        rows = []
        for node in voters:
            for role, path, owner in targets(node):
                sequence += 1
                key = f"{node}-{role}-2"
                rows.append(
                    dict(
                        voter=node,
                        store=path,
                        store_id=f"{sequence:032x}",
                        index_format="graph" if "/table-db" in path else "primary",
                        required_wal_cipher="aes256-gcm",
                        envelope_sha256=f"{sequence:064x}",
                        envelope_cipher="aes256-gcm",
                        wrapping_key_id=key,
                        old_key_rejected=True,
                        wal_controls=dict(
                            wal_protection="a" * 64, wal_current="b" * 64
                        ),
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
                )
        return rows

    catalog = receipts(range(1, 4), lambda n: catalog_targets(n, incarnation))
    if report["audit"] == "kind-catalog-rotation":
        report["rotations"] = catalog
    else:
        groups = report["groups"] if "groups" in report else [report["group"]]
        report["catalog_rotations"] = catalog
        report["rotations"] = receipts(
            range(4, 7),
            lambda n: data_targets(
                n,
                incarnation,
                {group: 17 + i for i, group in enumerate(groups)},
                f"{offset + n:032x}",
            ),
        )
    from recovery.kind import (
        control_digest,
        rotation_receipt_digest,
        volume_binding,
        volume_capture_digest,
        volume_reopen,
        volume_restore_digest,
    )
    from recovery.kind_wal import initial_wal_digest

    rows = report["rotations"] + report.get("catalog_rotations", [])
    for restart, rolling in zip(
        report.get("rotation_restarts", []),
        report.get("rolling_checks", []),
        strict=True,
    ):
        if "data_checkpoints" in rolling:
            before = rolling["data_checkpoints"]["before"][str(restart["voter"])]
            restart["initial_wals_sha256"] = initial_wal_digest(before)
        restart["wal_controls_sha256"] = control_digest(rows, restart["voter"])
        restart["rotation_receipts_sha256"] = rotation_receipt_digest(
            rows, restart, report["binary_sha256"]
        )
    for row in report.get("volumes", []):
        binding = volume_binding(bytes.fromhex(incarnation).decode(), report, row)
        row["capture_sha256"] = volume_capture_digest(binding, row)
        row["reopened"] = volume_reopen(row["voter"], rows, row["restored_auth_sha256"])
        row["restore_sha256"] = volume_restore_digest(report, row)
    return report


@pytest.mark.parametrize(
    "audit", ["kind-catalog-rotation", "kind-data-rotation", "kind-volume-recovery"]
)
def test_every_rotation_is_required_and_owner_bound(audit):
    report = add_receipts(dict(audit=audit, group=91))
    for field in ("rotations", "catalog_rotations"):
        if field not in report:
            continue
        rows = report[field]
        rows.reverse()
        verify_receipts(report)
        with pytest.raises(ValueError):
            verify_receipts(dict(report, **{field: rows[1:]}))
        for row in rows:
            dep = row["key_dependency"]
            old = dep["member"]
            dep["member"] += "/other"
            with pytest.raises(ValueError):
                verify_receipts(report)
            dep["member"] = old


@pytest.mark.parametrize(
    "field, value",
    [
        ("old_key_rejected", 1),
        ("wal_controls", {"wal_current": "b" * 64}),
        ("voter", 4.0),
        ("store", "api-transaction-sessions"),
        ("store_id", "0" * 32),
        ("store_id", f"{1:032x}"),
        ("envelope_sha256", f"{1:064x}"),
        ("wrapping_key_id", "4-wal-1"),
        ("envelope_cipher", "unsupported"),
        ("key_dependency", None),
    ],
)
def test_invalid_or_cross_inventory_receipt(field, value):
    report = add_receipts(dict(audit="kind-data-rotation", group=91))
    report["rotations"][0][field] = value
    with pytest.raises(ValueError):
        verify_receipts(report)


@pytest.mark.parametrize(
    "field, value",
    [
        ("cipher", "unsupported"),
        ("revision", True),
        ("recovery", "disposable"),
        ("key_reference", "1-wal-2"),
        ("key_version", "1"),
    ],
)
def test_wrong_successor_dependency(field, value):
    report = add_receipts(dict(audit="kind-volume-recovery", group=91))
    report["rotations"][0]["key_dependency"][field] = value
    with pytest.raises(ValueError):
        verify_receipts(report)


@pytest.mark.parametrize(
    "field, value",
    [
        ("group", True),
        ("group", 92),
        ("group", 2**64),
        ("audit", "kind-catalog-rotation"),
    ],
)
def test_unrelated_receipt_group(field, value):
    report = add_receipts(dict(audit="kind-data-rotation", group=91))
    report[field] = value
    with pytest.raises(ValueError):
        verify_receipts(report)


def test_each_shard_requires_a_matching_application_and_explicit_cipher():
    report = add_receipts(dict(audit="kind-volume-recovery", groups=[91, 92, 93]))
    receipt = next(
        row for row in report["rotations"] if row["store"] == "group-92/node-6/wal"
    )
    cipher = receipt.pop("envelope_cipher")
    with pytest.raises(ValueError):
        verify_receipts(report)
    receipt["envelope_cipher"] = cipher
    verify_receipts(report)
    dep = receipt["key_dependency"]
    dep["member"] = dep["member"].replace("/18/", "/17/")
    with pytest.raises(ValueError):
        verify_receipts(report)


def test_successor_inventory_keeps_only_the_active_epoch_per_group():
    from recovery.quepaxa import Shard, data_directories

    root = "01" * 16
    incarnation = "61" * 32
    parent = Shard(12, 91, 2)
    child = Shard(13, 92)
    stores = data_directories(103, incarnation, root, [parent, child])
    owners = {store.path: store.owner for store in stores}
    assert len(stores) == len(owners) == len(set(owners.values())) == 10
    assert (
        owners["group-12/node-103-quepaxa-epoch-2/wal"]
        == f"quepaxa-wal/{incarnation}/91/12/2/103"
    )
    assert owners["group-13/node-103/wal"] == f"quepaxa-wal/{incarnation}/92/13/1/103"
    assert owners["data-apply-store"] == f"antfly/data-raft/apply/v1/{root}/root"
    assert owners["api-transaction-sessions"] == f"antfly/data-sessions/v1/{root}"
    with pytest.raises(ValueError, match="duplicate"):
        data_directories(103, incarnation, root, [parent, Shard(12, 91)])
    with pytest.raises(ValueError):
        data_directories(103, incarnation, root, [])
    with pytest.raises(ValueError):
        data_directories(103, incarnation, "0" * 32, [child])


@pytest.mark.parametrize(
    "args",
    [
        (0, 1, 1),
        (2**63, 1, 1),
        (1, 0, 1),
        (1, 2**64, 1),
        (1, 2, True),
        (1, 1, 0),
        (1, 1, 2**64),
    ],
)
def test_active_inventory_rejects_invalid_shard_identity(args):
    from recovery.quepaxa import Shard

    with pytest.raises(ValueError):
        Shard(*args)


@pytest.mark.parametrize("suffix", ["", "/change_journal"])
def test_replayed_table_rotation_requires_indexed_mount(suffix):
    report = add_receipts(dict(audit="kind-data-rotation", group=91))
    verify_receipts(report)
    row = next(
        item
        for item in report["rotations"]
        if item["store"] == f"group-91/table-db{suffix}"
    )
    row["index_format"] = "primary"
    with pytest.raises(ValueError, match="graph enrollment"):
        verify_receipts(report)
