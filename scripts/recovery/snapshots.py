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

"""Provider-specific identities for fleet snapshot recovery."""

from recovery.evidence import string_set

GCP_DISK = "gcp-disk-retirement"
EBS = "ebs-retirement"
VAULTS = "backup-vault-retirement"


def snapshot_identities(report, source):
    """Bind immutable provider identities across independent restore audits."""
    if report["audit"] == GCP_DISK:
        yield GCP_DISK, report["project"], source["resource"], source["id"]
        return
    if report["audit"] == EBS:
        yield EBS, report["region"], report["account_id"], source["snapshot_id"]
        return
    arn = source["recovery_point_arn"]
    yield VAULTS, arn
    # EC2 snapshot ARNs can omit the account. In an owning vault the
    # audit account identifies that snapshot owner.
    _, _, service, region, account, resource = arn.split(":", 5)
    if service == "ec2" and resource.startswith("snapshot/"):
        yield (
            EBS,
            region,
            account or report["account_id"],
            resource.removeprefix("snapshot/"),
        )


def snapshot_inventory(reports):
    """Index immutable recovery points, excluding live volumes and disks."""
    required = {}
    for scope, (entry, audit, _) in reports.items():
        if entry["audit"] == EBS:
            for snapshot in audit["snapshots"]:
                required[scope, snapshot["snapshot_id"]] = (
                    snapshot["kms_key_arn"],
                    sorted(snapshot["associated_kms_key_arns"]),
                )
        elif entry["audit"] == VAULTS:
            for vault in audit["vaults"]:
                for point in vault["recovery_points"]:
                    required[scope, vault["vault_arn"], point["recovery_point_arn"]] = (
                        point["kms_key_arn"],
                        [],
                    )
        elif entry["audit"] == GCP_DISK:
            for copy in audit["copies"]:
                if "/snapshots/" in copy["resource"]:
                    required[scope, audit["project"], copy["resource"], copy["id"]] = (
                        copy["kms_key_name"],
                        [],
                    )
    return required


def snapshot_observation(mode, row, fields):
    """Parse the provider-specific fields of a pinned restore receipt."""
    source = row["source"]
    scope = row["scope_id"]
    if not isinstance(source, dict):
        raise ValueError("invalid snapshot recovery observation")
    if mode == GCP_DISK:
        if row.keys() != fields | {"kms_key_name"} or source.keys() != {
            "project",
            "resource",
            "id",
        }:
            raise ValueError("invalid Compute Engine snapshot observation")
        return (scope, source["project"], source["resource"], source["id"]), (
            row["kms_key_name"],
            [],
        )
    if row.keys() != fields | {"kms_key_arn", "associated_kms_key_arns"}:
        raise ValueError("invalid snapshot recovery observation")
    if mode == EBS and source.keys() == {"snapshot_id"}:
        identity = scope, source["snapshot_id"]
    elif mode == VAULTS and source.keys() == {"vault_arn", "recovery_point_arn"}:
        identity = scope, source["vault_arn"], source["recovery_point_arn"]
    else:
        raise ValueError("invalid snapshot source")
    return identity, (
        row["kms_key_arn"],
        sorted(string_set(row["associated_kms_key_arns"])),
    )
