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

"""Reconcile local QuePaxa rotation, cold readers and replacement volumes."""

from .evidence import canonical_json_sha256 as digest
from .key_dependency import valid_nonempty_pin
from .local_receipts import (
    DataProgress,
    auth_receipt,
    data_groups,
    drill_identities,
    verify_receipts,
    verify_data_placement,
)
from .local_rotation import verify_progress
from .local_wal import initial_wal_digest


def _count(row, field, expected):
    if type(row.get(field)) is not int or row[field] != expected:
        raise ValueError(f"unexpected local {field}")


# A drill only verifies evidence emitted by its own scenario. In particular,
# a catalog restart cannot qualify a data disk or a retained volume archive.
_FLEET = {
    "rolling_checks",
    "rotation_restarts",
    "offline_writes",
    "rotations",
    "cold_catalog",
}
_DATA = _FLEET | {
    "writes",
    "catalog_rotations",
    "isolated_reopens",
    "post_recovery_writes",
    "data_placement",
    "placement_sha256",
    "post_recovery_placement",
    "post_recovery_checkpoints",
}
_CASES = {
    "catalog": ("local-catalog-rotation", _FLEET | {"backend", "catalog_writes"}),
    "data": ("local-data-rotation", _DATA),
    "volumes": (
        "local-volume-recovery",
        _DATA
        | {
            "volumes",
            "volume_reopens",
            "post_restore_writes",
            "restored_checkpoints",
            "post_restore_checkpoints",
            "post_restore_placement",
            "restore_sha256",
        },
    ),
}


def restart_digest(restart, binary):
    return digest(
        [
            "antfly/voter-restart/v1",
            binary,
            {k: v for k, v in restart.items() if k != "restart_sha256"},
        ]
    )


def verify_restarts(report, voters):
    rows = report["rotations"] + report.get("catalog_rotations", [])
    storage = {}
    for restart, check, voter in zip(
        report["rotation_restarts"], report["rolling_checks"], voters, strict=True
    ):
        _count(restart, "voter", voter)
        _count(check, "voter", voter)
        required = {"voter", "progress", "storage_sha256", "auth", "restart_sha256"}
        if voter > 3:
            required.add("initial_wals_sha256")
        if (
            restart.keys() != required
            or not valid_nonempty_pin(restart["storage_sha256"])
            or restart_digest(restart, report["binary_sha256"])
            != restart["restart_sha256"]
        ):
            raise ValueError("unexpected stopped voter binding")
        storage[voter] = restart["storage_sha256"]
        auth = restart["auth"]
        if auth_receipt(voter, auth["key_dependency"]["member"], auth) != auth:
            raise ValueError("unexpected voter auth inventory")
        verify_progress(restart["progress"], rows, report["binary_sha256"], voter)
    expected = {str(n): identity for n, identity in storage.items()}
    for check in report["rolling_checks"]:
        if check["storage"] != expected:
            raise ValueError("rolling voter storage changed")
    return storage


def archive_bindings(report):
    """Seal each copy against the observed rotation, placement and checkpoint."""
    return {
        row["voter"]: bytes.fromhex(
            digest(
                [
                    "antfly/local-voter-copy/v1",
                    report["binary_sha256"],
                    report["placement_sha256"],
                    list(data_groups(report)),
                    row["restart_sha256"],
                    report["post_recovery_checkpoints"].get(str(row["voter"])),
                ]
            )
        )
        for row in report["rotation_restarts"]
    }


def reopened_evidence(voter, rotations, auth_sha256):
    stores = {
        row["store"]: row["envelope_sha256"]
        for row in rotations
        if row["voter"] == voter
    }
    if not stores:
        raise ValueError("missing local volume reopen inventory")
    return dict(
        envelopes=1 + len(stores),
        envelopes_sha256=digest(
            ["antfly/local-volume-reopen/v1", voter, auth_sha256, stores]
        ),
    )


def restore_digest(report):
    return digest(
        [
            "antfly/local-volume-restore/v1",
            report["volumes"],
            report["volume_reopens"],
            report["restored_checkpoints"],
            report["post_restore_checkpoints"],
            report["post_restore_placement"],
        ]
    )


def _verify_volumes(report, sources, auth):
    from .local_volumes import verify_captures

    verify_captures(report["volumes"], sources, archive_bindings(report))
    rows = report["rotations"] + report["catalog_rotations"]
    expected = {str(n): reopened_evidence(n, rows, auth[n]) for n in sources}
    if digest(report["volume_reopens"]) != digest(expected) or report[
        "restore_sha256"
    ] != restore_digest(report):
        raise ValueError(
            "replacement volumes disagree with independently opened stores"
        )
    _count(report, "post_restore_writes", len(data_groups(report)))


def verify_fleet(report, case, shards=3):
    audit, fields = _CASES[case]
    fields = fields | {"audit", "binary_sha256"}
    if case != "catalog":
        fields.add("group" if shards == 1 else "groups")
    if (
        not isinstance(report, dict)
        or report.keys() != fields
        or report["audit"] != audit
    ):
        raise ValueError("unexpected recovery fields")
    if not valid_nonempty_pin(report["binary_sha256"]):
        raise ValueError("missing voter executable identity")
    catalog = audit == "local-catalog-rotation"
    volumes = audit == "local-volume-recovery"
    order = [1, 2, 3] if catalog else [4, 5, 6, 1, 2, 3]
    identity = verify_receipts(report)
    if not catalog:
        incarnation, applications = identity
        progress = DataProgress(applications)
    sources = verify_restarts(report, order)
    auth = {row["voter"]: row["auth"]["sha256"] for row in report["rotation_restarts"]}
    cold = report["cold_catalog"]
    seen = set()
    for identity in drill_identities(report):
        if identity in seen:
            raise ValueError("reused " + identity[0])
        seen.add(identity)
    if cold.get("auth_sha256") != [auth[n] for n in (1, 2, 3)]:
        raise ValueError("cold catalog auth inventory changed")
    if cold["storage"] != [sources[n] for n in (1, 2, 3)]:
        raise ValueError("cold catalog storage inventory changed")
    groups = () if catalog else data_groups(report)
    width = 1 if catalog else len(groups)
    if not catalog and width != shards:
        raise ValueError("unexpected shard count")
    _count(report, "offline_writes", 3 * width)
    # The fixture commits once before rotation and twice per data voter
    # (catalog voter for the catalog-only drill), then once after recovery.
    for index, (check, restart, voter) in enumerate(
        zip(report["rolling_checks"], report["rotation_restarts"], order, strict=True)
    ):
        _count(check, "voter", voter)
        committed = 1 + 2 * min(index + 1, 3)
        _count(check, "tables", committed if catalog else 1)
        if not catalog:
            if data_groups(check) != groups:
                raise ValueError("unexpected local group order")
            _count(check, "local_rows_per_voter", committed * width)
        if voter in (4, 5, 6):
            progress.restart(check.get("data_checkpoints"), voter)
            before = check["data_checkpoints"]["before"][str(voter)]
            if restart.get("initial_wals_sha256") != initial_wal_digest(before):
                raise ValueError("local WAL pins differ from pre-rotation checkpoints")
        elif "data_checkpoints" in check or "initial_wals_sha256" in restart:
            raise ValueError("unexpected catalog restart data checkpoints")
    _count(cold, "tables", 7 if catalog else 1)
    if catalog:
        if report["backend"] != "quepaxa-catalog":
            raise ValueError("unexpected catalog backend")
        _count(report, "catalog_writes", 8)
        return
    verify_data_placement(report, groups, incarnation)
    for row, voter in zip(report["isolated_reopens"], (4, 5, 6), strict=True):
        _count(row, "voter", voter)
        _count(row, "local_rows", 7 * width)
        if row["storage_sha256"] != sources[voter]:
            raise ValueError("isolated recovery storage changed")
        if row.get("auth_sha256") != auth[voter]:
            raise ValueError("isolated recovery auth changed")
    progress.after_isolation(report["isolated_reopens"])
    progress.after_write(report.get("post_recovery_checkpoints"))
    _count(report, "post_recovery_writes", width)
    _count(report, "writes", (9 if volumes else 8) * width)
    if volumes:
        progress.sample(report.get("restored_checkpoints"), (4, 5, 6))
        progress.after_write(report.get("post_restore_checkpoints"))
        _verify_volumes(report, sources, auth)
