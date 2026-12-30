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

"""Reconcile trusted retirement audit reports against an independent scope plan.

Version 1 checks each scope's selected keys. Version 2 adds fleet_retiring_keys,
the exact union of those selections, and checks every listed key against every
scope. Version 3 additionally requires an inventory path on each scope and
replays coverage from those independent files before accepting a report.
Optionally set fleet_retiring_archive_ciphers on versions 3 through 9 to
check all application inventories against the same cipher targets.
For archive-only recovery, add backup_recovery and pin report_sha256 on
each version 3 archive scope. Live voters require a version 5 or later
plan to combine their recovery with backup drills.
For local inventories with destroyed copies, include destruction_records and
destruction_records_sha256 on the version 3 scope. Preserve each receipt at
the location specified in the independently pinned destruction registry.
For each version 9 local inventory and when using native key descriptors,
Raft snapshot transfers or standby generations, declare retained_roots next
to scope. Map each absolute path to {"kind": "...", "refs": ["..."]} using
independently approved references. Omit copies already covered by approved
directory envelopes, voter snapshot ownership or native repositories.
Use the inventory format as kind for a detached file or tree. Use archives
for a dedicated mounted backup directory, raft_transfers for snapshots/,
and capture or activation for a standby root with its seed references.
The archive walk checks every file and rejects unlisted versions. A
seedless activation must still declare its root with an empty refs array.
To reconcile individual disk images on a version 3 or later local scope, pin
replica_envelopes and replica_envelopes_sha256. Include every surviving
directory.key in the independent register, including historical copies.
Each registered mount path must be unique across all local inventories.
For a managed replacement, register private learner, pending successor and
operator journal envelopes as retained. A plan with voter recovery can
instead account for those copies through its retained_directories and
fresh recovery evidence. They cannot represent a recovered voter.
For stopped-voter rotation, use a dedicated local scope with voter_rotations,
key_dependency_version 1 and fleet-wide require_audit_pins. Pin both the
approved plan and final completion document for every rotated voter.
Targeting a predecessor requires live recovery of every rotated root,
including its session and change-journal envelopes.
Version 4 also reconciles cold recovery of the planned live directory stores
against an independently pinned operator report. List every other retained
directory_key under voter_recovery.retained_directories by scope ID.
In versions 4 through 9, classify every Compute Engine disk and EBS volume
under voter_recovery.volume_uses. Each entry binds scope_id and source
({project, resource, id} or {volume_id}) to a local_scope_id. For use "live"
list the voter store references under stores and provide fresh post-audit
voter reads for each store. For use "retained" supply
a dedicated restored local scope and a matching snapshot_recovery receipt
in version 6 or later. Plans without voter recovery audit provider keys only
for these resources and cannot establish recovery of their contents.
For a fully retired QuePaxa donor scope, pin its approved native return
digests under voter_recovery.retained_quepaxa_returns by scope ID. Require
the independent replica envelope register, require_audit_pins and native key
descriptors. The catalog keeps the source incarnation during cutover. The
returned group must keep its exact target roster throughout a rolling run.
Pin voter_recovery.rolling for a version 2 voter report with per-group
quorum checks, successor-only restarts and a final cluster-wide check.
Pin keyrings in each cluster for an exact available-key set per voter.
On a verifier with the live voter mounts, set voter_recovery.verify_restart_files
to true to recheck indexed envelopes, transfer files and serving QuePaxa
application checkpoints for catalog-placements-v1 at every rolling step.
Use verify_mounted_files for the complete walk of quiescent local inventories.
Version 5 further requires
restore, cold reopen and read evidence for retained local backup payloads
and every audited S3 object version. Rolling plans with retained local backups
require version 2 recovery receipts. Use stable, unique key identifiers
across the fleet for versions 2 through 9. Version 6 adds Compute Engine
snapshot, EBS snapshot and AWS Backup recovery point drills with independent
restored directory audits.
Version 7 requires artifact_recovery for every retained filesystem artifact
and replication spool root. Versions 3 through 6 can opt into this check.
Version 8 adds standby_recovery, a pinned inventory and CLI build for
retained standby verifier archives. Versions 3 through 7 can opt in.
Version 9 binds both files of every standby pair to distinct restored
snapshot scopes with mounted verification. Versions 6 through 8 can opt in.
"""

import argparse
import json
from datetime import UTC, datetime
from pathlib import Path

from recovery import lifecycle, operation_control
from recovery.evidence import VerificationError
from recovery.retirement import CLEAR, DEPENDENCY, PROGRESS, UNVERIFIED, reconcile

# Keep the historical Python entry points used by inventory and recovery
# fixtures. New callers should import the shared reconciler directly.
from recovery.retirement import (
    EvidenceRoster as EvidenceRoster,
    FleetEvidence as FleetEvidence,
    GCS as GCS,
    LOCAL as LOCAL,
    MountedGenerations as MountedGenerations,
    S3 as S3,
    SnapshotPaths as SnapshotPaths,
    check_local_mounts as check_local_mounts,
    check_mounts as check_mounts,
    current_generations as current_generations,
    fleet_status as fleet_status,
    local_dependencies as local_dependencies,
    local_inventory as local_inventory,
    local_status as local_status,
    match_artifact_recovery as match_artifact_recovery,
    match_backup_recovery as match_backup_recovery,
    match_gcs_archives as match_gcs_archives,
    match_gcs_restore as match_gcs_restore,
    match_inventory as match_inventory,
    match_local_artifact as match_local_artifact,
    match_local_inventory as match_local_inventory,
    match_report as match_report,
    match_s3_archives as match_s3_archives,
    match_tenant_backups as match_tenant_backups,
    match_voter_recovery as match_voter_recovery,
    read_plan as read_plan,
    retained_bindings as retained_bindings,
    secondary_commitment as secondary_commitment,
    timestamp as timestamp,
    verify_mounted_files as verify_mounted_files,
)


def main(argv=None):
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("plan", type=Path)
    parser.add_argument(
        "--expect-plan-sha256",
        help="require the approved plan digest for this invocation, including a retry after interruption",
    )
    parser.add_argument(
        "--antfly",
        type=Path,
        help="trusted local Antfly executable for pinned standby recovery",
    )
    parser.add_argument(
        "--dependency-manifest",
        action="store_true",
        help="include component keys and their resource index for reconciled v3+ inventories",
    )
    parser.add_argument(
        "--rotation-progress",
        action="store_true",
        help="verify the completed rolling restart prefix and report voter keys, retirement blockers and next checks (exit 3, never clearance)",
    )
    parser.add_argument(
        "--resume-from",
        type=Path,
        help="extend a trusted checkpoint in progress mode or require the exact completed checkpoint at retirement",
    )
    parser.add_argument(
        "--checkpoint-out",
        type=Path,
        help="durably publish verified rotation progress to a new file in trusted operator storage",
    )
    parser.add_argument(
        "--retry-checkpoint",
        action="store_true",
        help="retry --checkpoint-out after an interrupted sync, accepting only identical verified private output",
    )
    lifecycle.add_timeout_argument(parser)
    operation_control.add_limits(parser, rows=False)
    args = parser.parse_args(argv)
    try:
        with operation_control.offline(
            args, deadline=lifecycle.operation_deadline(args), disposable_readers=True
        ) as budget:
            publication_checks = []
            report = reconcile(
                args.plan,
                lambda: datetime.now(UTC),
                antfly=args.antfly,
                dependency_manifest=args.dependency_manifest,
                rotation_progress=args.rotation_progress,
                resume_from=args.resume_from,
                checkpoint_out=args.checkpoint_out,
                retry_checkpoint=args.retry_checkpoint,
                expect_plan_sha256=args.expect_plan_sha256,
                deadline=budget.deadline,
                retain_check=publication_checks.append,
            )
            encoded = operation_control.encode_report(report)
            for check in publication_checks:
                check()
    except (
        OSError,
        ValueError,
        TypeError,
        KeyError,
        RuntimeError,
        VerificationError,
    ) as error:
        report = {"status": UNVERIFIED, "reason": str(error)}
        encoded = json.dumps(report, sort_keys=True)
    print(encoded)
    return {CLEAR: 0, DEPENDENCY: 1, UNVERIFIED: 2, PROGRESS: 3}[report["status"]]


if __name__ == "__main__":
    raise SystemExit(main())
