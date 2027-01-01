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

"""Reconcile independent fleet inventories with pinned retirement evidence."""

import hashlib
import json
import os
import re
from functools import partial
from itertools import chain
from pathlib import Path
from time import monotonic
from types import SimpleNamespace

from recovery import (
    azure_inventory,
    cloudtrail,
    gcs_native,
    gcs_transport,
    managed,
    object_transport,
    operation_control,
    quepaxa_siblings,
    raft_rotation,
    raft_transfer,
    retained_return,
    retained_roots,
    return_lineage,
    s3_transport,
    tenant_backups,
    tenant_restore,
    transport,
    voter_rotation,
)
from recovery.archives import (
    archive_bindings,
    lite_scan_bindings,
    local_managed_bindings,
    local_probes,
    managed_table_inventory,
    match_archive_payload,
    reconcile_archive_restores,
    recovery_bindings,
    retained_archive_bindings,
    validate_managed_probe,
)
from recovery.authority import (
    digest_pinned,
    pin_file,
    read_bytes,
    read_verified_document,
)
from recovery.ebs import ebs_retirement_inventory, validate_default_key
from recovery.evidence import (
    audit_interval,
    RecoveryReceiptIndex,
    VerificationError,
    archive_cipher_index,
    canonical_json_sha256,
    key_reference_index,
    remaining_seconds,
    string_set,
    timestamp,
    unique_fields,
    raft_snapshot_uses,
    voter_key_index,
)
from recovery.generations import (
    current_generations,
    root_generation,
)
from recovery.index_controls import (
    directory_scope_members,
    index_control_members,
    require_secondary_roots,
    secondary_commitment,
    validated_index_wal_counts,
)
from recovery.key_dependency import (
    ARCHIVE_CIPHERS,
    BACKUP_FORMATS,
    BACKUP_RECOVERY_CHECKS,
    NATIVE_PRIMARY_AFE_FORMAT,
    NATIVE_RETURN_BUNDLE_FORMAT,
    ORDINARY_STATE_FORMAT,
    RAFT_DIRECTORY_FORMATS,
    RAFT_TRANSFER_FORMAT,
    EnvelopeDependency,
    RetainedDependencies,
    descriptor_fields,
    evidence_rows,
    native_archive_descriptors,
    require_no_checkpoint_pins,
    require_descriptors,
    restore_spool_descriptors,
    valid_source_pin,
    valid_transfer_scope,
)
from recovery.key_dependency import (
    physical_wrapper_locations as physical_wrapper_locations,
)
from recovery.manifest_trust import match_trust, policy_binding, trust_pin
from recovery.native import match_signed_publications, native_probes, replay_native
from recovery.native_primary import native_primary_probes, verify_primary_restore
from recovery.quepaxa import catalog_wal_owner, metadata_role
from recovery.replica_roster import LiveReplicaOwners, PLACEMENT_FORMAT
from recovery.replica_envelopes import (
    EnvelopeRegister,
    conflicting_mounts,
    retained_only,
)
from recovery.replica_directories import (
    live_table_root,
    managed_wal_path,
    replica_wal_path,
    voter_walk_root,
)
from recovery.envelope_rotation import (
    VOTER_CONTROL_FAMILIES,
    check_voter_controls,
    require_voter_roots,
)
from recovery.retained_dependencies import (
    local_components,
    local_dependencies,
    s3_dependencies,
    valid_manifest_frames,
    validate_root_evidence,
)
from recovery.retained_inventory import (
    predecessor_conflicts,
    restore_spool_commitment,
    ARTIFACT_ROOTS,
    LAKE_CACHE_FORMAT,
    check_detached_raft_snapshot,
    match_history_pin,
    native_primary_owner_groups,
    independent_raft_snapshots,
    raft_snapshot_members,
    RAFT_TRANSPORT_SUFFIXES,
    RaftSnapshotIndex,
    reserved_raft_snapshot_root,
    reserved_raft_transport,
)
from recovery.retained_inventory import (
    inventory as local_inventory,
)
from recovery.retirement_targets import (
    KMS_KEY as GCS_KMS_KEY,
)
from recovery.retirement_targets import (
    S3,
    RetirementTargets,
    application_dependencies,
    provider_dependencies,
)
from recovery.retirement_targets import (
    NUMBER as GCS_NUMBER,
)
from recovery.restart_files import RestartFiles
from recovery.rolling import (
    MountedCheckpoints,
    check_rolling_recovery,
    publish_checkpoint,
    require_continuation,
    rotation_blockers,
    rotation_digest,
    voter_rows,
)
from recovery.rolling import (
    digest as checkpoint_digest,
)
from recovery import managed_generations
from recovery.native_return import receipt_binding, source_binding
from recovery.standby_inventory import interrupted_member
from recovery.standby_seed import SEEDS
from recovery.snapshots import (
    EBS,
    GCP_DISK,
    HISTORY_MANIFEST,
    VAULTS,
    MountedGenerations,
    SnapshotPaths,
    check_mounts,
    check_shared_contents,
    match_volume_uses,
    retained_copy_identity,
    retained_path_bindings,
    snapshot_entries,
    snapshot_identities,
    snapshot_inventory,
    snapshot_observation,
    verify_mounted_files,
)
from recovery.standby import validate_pin as validate_standby_pin
from recovery.standby import pin_standby_inputs, verify_standby
from recovery.aws_inventory import (
    backup_vault_inventory,
    backup_point_bindings,
    validate_backup_vault_report,
    s3_encryption,
    s3_retirement_inventory,
    validate_s3_heads,
    validate_s3_key,
)
from recovery.compute_inventory import (
    NAME as COMPUTE_NAME,
)
from recovery.compute_inventory import (
    inventory_copies as compute_inventory,
    snapshot_coverage_complete,
)
from recovery.object_inventory import conflicting_object_versions
from recovery.retirement_targets import GCS
from recovery.gcs_inventory import (
    SCOPE as GCS_SCOPE,
)
from recovery.gcs_inventory import (
    generation_identities as gcs_generation_identities,
)
from recovery.gcs_inventory import (
    identity as gcs_identity,
)
from recovery.gcs_inventory import (
    inventory_copies as gcs_inventory,
    valid_bucket_revision,
)
from recovery.retained_bindings import (
    EMPTY_SHA256,
    RAFT_ARTIFACT_FIELDS,
    RETIREMENT_CIPHERS,
    ROOT_EVIDENCE as ROOT_EVIDENCE,
    root_evidence,
    directory_artifact_identity,
    directory_bindings,
    history_bindings,
    local_copy_bindings,
    match_native_return_bundle,
    match_raft_transfer,
    match_raft_snapshot,
    reconcile_index_control_members,
)

LOCAL = "retained-backup-keys"
ACCOUNT_SCOPE = ("account_id", "region", "audit_principal")
SCOPE_FIELDS = {
    LOCAL: ("repository_roots", "directory_envelope_roots"),
    EBS: ACCOUNT_SCOPE,
    VAULTS: ACCOUNT_SCOPE,
    S3: ("bucket", "bucket_owner", "region", "prefix", "recovery_role_id"),
    GCS: GCS_SCOPE,
    GCP_DISK: (
        "project",
        "require_cmek",
        "require_key_versions",
        "completed_snapshot_scopes",
    ),
}
CLEAR = "verified_clear"
DEPENDENCY = "retirement_dependency"
UNVERIFIED = "unverified"
PROGRESS = "rotation_progress"


def read_archive_pins(entry, base):
    """S3 inventory already pins size, digest and table names for each version."""
    gcs = entry["audit"] == GCS
    pins = evidence_rows(entry["archive_recoveries"])
    if not pins:
        raise ValueError("expected archive recovery pins")
    for pin in pins:
        fields = {"report", "report_sha256"}
        digests = {"report_sha256"}
        if gcs:
            fields.update(("name", "generation", "archive_sha256", "archive_size"))
            digests.add("archive_sha256")
            if (
                not isinstance(pin.get("name"), str)
                or not pin["name"]
                or not isinstance(pin.get("generation"), str)
                or not GCS_NUMBER.fullmatch(pin["generation"])
                or type(pin.get("archive_size")) is not int
                or pin["archive_size"] <= 0
            ):
                raise ValueError("invalid GCS archive recovery pin")
        else:
            fields.update(("object_key", "version_id"))
            if (
                any(
                    not isinstance(pin.get(k), str) or not pin[k]
                    for k in ("object_key", "version_id")
                )
                or pin["version_id"] == "null"
            ):
                raise ValueError("invalid S3 archive recovery pin")
        if "managed_checks_sha256" in pin:
            digests.add("managed_checks_sha256")
            fields.add("probe_count")
            minimum = 1
            if gcs:
                fields.update(("tables", "ordinary_tables"))
                minimum = len(managed_table_inventory(pin)[0])
            validate_managed_probe(pin, minimum=minimum)
        else:
            digests.add("lite_probe_sha256")
            if not valid_source_pin(pin.get("lite_probe_sha256")):
                raise ValueError("invalid archive recovery pin")
        if (
            pin.keys() != fields | digests
            or not isinstance(pin["report"], str)
            or not pin["report"].strip()
            or any(
                not isinstance(pin[k], str) or not re.fullmatch("[0-9a-f]{64}", pin[k])
                for k in digests
            )
        ):
            raise ValueError("invalid archive recovery pin")
        pin["report"] = (base / pin["report"]).absolute()


def read_plan(raw, base):
    plan = json.loads(raw, object_pairs_hook=unique_fields)
    fields = {"version", "not_before", "valid_until", "scopes"}
    if isinstance(plan, dict) and plan.get("version") in range(2, 10):
        fields.add("fleet_retiring_keys")
        if (
            plan["version"] >= 3
            and plan.get("require_audit_pins") is True
            and not (plan["version"] == 3 and "backup_recovery" in plan)
        ):
            fields.add("require_audit_pins")
        if plan["version"] >= 3 and "fleet_retiring_archive_ciphers" in plan:
            fields.add("fleet_retiring_archive_ciphers")
        if plan["version"] >= 8 or (
            plan["version"] >= 3 and "standby_recovery" in plan
        ):
            fields.add("standby_recovery")
        if plan["version"] >= 7 or (
            plan["version"] >= 3 and "artifact_recovery" in plan
        ):
            fields.add("artifact_recovery")
        if plan["version"] >= 4:
            fields.add("voter_recovery")
        if plan["version"] >= 6:
            fields.add("snapshot_recovery")
        if plan["version"] >= 5 or (plan["version"] == 3 and "backup_recovery" in plan):
            fields.add("backup_recovery")
    if (
        not isinstance(plan, dict)
        or plan.keys() != fields
        or type(plan["version"]) is not int
        or plan["version"] not in range(1, 10)
        or not isinstance(plan["scopes"], list)
        or not plan["scopes"]
    ):
        raise ValueError(
            "expected a version 1, 2, 3, 4, 5, 6, 7, 8 or 9 retirement plan with required scopes"
        )
    start, end = timestamp(plan["not_before"]), timestamp(plan["valid_until"])
    if start >= end:
        raise ValueError("invalid retirement evidence window")
    ids, paths, scopes = set(), set(), set()
    azure_containers = set()
    tenant_roots = set()
    managed_paths = set()
    rotation_roots = set()
    required = {
        "id",
        "audit",
        "scope",
        "inventory_sha256",
        "report",
        "retiring_keys",
        "retiring_archive_ciphers",
    }
    if plan["version"] >= 3:
        required.add("inventory")
    for entry in plan["scopes"]:
        if not isinstance(entry, dict):
            raise ValueError("invalid retirement scope")
        expected = required
        if (
            plan["version"] >= 3
            and entry.get("audit") in (GCS, S3)
            and "archive_recoveries" in entry
        ):
            expected = required | {"archive_recoveries"}
            if entry["audit"] == GCS and "retiring_archive_keys" in entry:
                expected.add("retiring_archive_keys")
                if not string_set(entry["retiring_archive_keys"]):
                    raise ValueError("expected GCS archive wrapping keys")
            read_archive_pins(entry, base)
            if "recovery_transport" in entry:
                expected.add("recovery_transport")
                object_transport.validate_pins(
                    entry["recovery_transport"], base, cloudtrail=entry["audit"] == S3
                )
        if "native_copy_checks" in entry:
            if (
                plan["version"] < 3
                or entry.get("audit") != GCS
                or "archive_recoveries" in entry
            ):
                raise ValueError(
                    "native copy checks require a separate GCS provider scope"
                )
            expected = required | {"native_copy_checks"}
            gcs_native.validate_pins(entry["native_copy_checks"], base)
        if (
            plan["version"] >= 3
            and entry.get("audit") == LOCAL
            and "destruction_records" in entry
        ):
            expected = required | {"destruction_records", "destruction_records_sha256"}
            records_path = entry["destruction_records"]
            digest = entry.get("destruction_records_sha256")
            if (
                not isinstance(records_path, str)
                or not records_path.strip()
                or not isinstance(digest, str)
                or not re.fullmatch("[0-9a-f]{64}", digest)
            ):
                raise ValueError("invalid destruction registry path or digest")
            entry["destruction_records"] = (base / records_path).absolute()
        if (
            plan["version"] >= 3
            and entry.get("audit") == LOCAL
            and "raft_snapshot_transfer_scopes" in entry
        ):
            expected = expected | {"raft_snapshot_transfer_scopes"}
            pins = string_set(entry["raft_snapshot_transfer_scopes"])
            if not pins or not all(valid_transfer_scope(pin) for pin in pins):
                raise ValueError("invalid Raft snapshot transfer scope pins")
        standalone = plan["version"] == 3 and "backup_recovery" in plan
        if standalone and (
            entry.get("audit") not in (LOCAL, S3, GCS)
            or (entry.get("audit") == GCS and "archive_recoveries" not in entry)
        ):
            raise ValueError("standalone backup recovery requires archive scopes")
        # A pinned inventory identifies the resources. Bind the independent
        # audit bytes uniformly across storage providers, retaining mandatory
        # pins for Compute Engine and standalone archive recovery.
        # Unsolicited report pins must remain invalid. In particular, dropping
        # backup_recovery must not turn a standalone restore plan into a
        # successful inventory-only decision.
        if (
            standalone
            or entry.get("audit") == GCP_DISK
            or plan.get("require_audit_pins")
        ):
            digest = entry.get("report_sha256")
            if (
                plan["version"] < 3
                or not isinstance(digest, str)
                or not re.fullmatch("[0-9a-f]{64}", digest)
            ):
                raise ValueError("invalid or missing retirement audit digest")
            expected = expected | {"report_sha256"}
        if "replica_envelopes" in entry or "replica_envelopes_sha256" in entry:
            register = entry.get("replica_envelopes")
            digest = entry.get("replica_envelopes_sha256")
            if (
                plan["version"] < 3
                or entry.get("audit") != LOCAL
                or not isinstance(register, str)
                or not register.strip()
                or not isinstance(digest, str)
                or not re.fullmatch("[0-9a-f]{64}", digest)
            ):
                raise ValueError("invalid local replica envelope register or digest")
            entry["replica_envelopes"] = (base / register).absolute()
            expected = expected | {"replica_envelopes", "replica_envelopes_sha256"}
        if "raft_snapshot_rotations" in entry:
            if (
                plan["version"] < 3
                or entry.get("audit") != LOCAL
                or not entry.get("raft_snapshot_transfer_scopes")
                or not plan.get("require_audit_pins")
                or entry.get("key_dependency_version") != 1
                or not plan.get("fleet_retiring_keys")
            ):
                raise ValueError(
                    "snapshot rotations require pinned local fleet evidence"
                )
            voter_rotation.validate_pins(
                entry["raft_snapshot_rotations"], base, rotation_roots
            )
            expected = expected | {"raft_snapshot_rotations"}
        if "voter_rotations" in entry:
            if (
                plan["version"] < 3
                or entry.get("audit") != LOCAL
                or not plan.get("require_audit_pins")
                or entry.get("key_dependency_version") != 1
                or not plan.get("fleet_retiring_keys")
            ):
                raise ValueError("voter rotations require pinned local fleet evidence")
            voter_rotation.validate_pins(entry["voter_rotations"], base, rotation_roots)
            expected = expected | {"voter_rotations"}
        if "managed_directories" in entry:
            if (
                plan["version"] < 3
                or entry.get("audit") != LOCAL
                or not plan.get("fleet_retiring_keys")
                or ("backup_recovery" in plan and "voter_recovery" not in plan)
            ):
                raise ValueError("managed directories require a local fleet scope")
            expected = expected | {"managed_directories"}
            managed.validate_pins(entry["managed_directories"], base, managed_paths)
        if "azure_retention" in entry:
            if entry.get("audit") != LOCAL or "report_sha256" not in expected:
                raise ValueError("Azure retention requires a pinned local audit")
            expected = expected | {"azure_retention"}
            azure_inventory.validate_pins(
                entry["azure_retention"], base, azure_containers
            )
        if "tenant_backups" in entry or "tenant_backup_roots" in entry:
            if plan["version"] < 3 or entry.get("audit") != LOCAL:
                raise ValueError("tenant backups require a pinned local fleet scope")
            expected = expected | {"tenant_backups", "tenant_backup_roots"}
            entry["tenant_backup_roots"] = tenant_backups.validate_roots(
                entry.get("tenant_backup_roots"), base, tenant_roots
            )
            tenant_backups.validate_pins(entry.get("tenant_backups"), base)
        if "key_dependency_version" in entry:
            if (
                plan["version"] < 3
                or type(entry["key_dependency_version"]) is not int
                or entry["key_dependency_version"] != 1
                or not (
                    entry.get("audit") in (LOCAL, S3)
                    or (entry.get("audit") == GCS and "archive_recoveries" in entry)
                )
            ):
                raise ValueError("invalid native key dependency version pin")
            expected = expected | {"key_dependency_version"}
        if "retained_roots" in entry:
            if plan["version"] < 3 or entry.get("audit") != LOCAL:
                raise ValueError("retained roots require a pinned local inventory")
            retained_roots.validate(entry["retained_roots"])
            expected = expected | {"retained_roots"}
        if entry.keys() != expected:
            raise ValueError("invalid retirement scope")
        identity, mode, scope, report_path = (
            entry[field] for field in ("id", "audit", "scope", "report")
        )
        if (
            not isinstance(identity, str)
            or not identity.strip()
            or identity in ids
            or mode not in SCOPE_FIELDS
            or not isinstance(scope, dict)
            or scope.keys() != set(SCOPE_FIELDS[mode])
            or not isinstance(report_path, str)
            or not report_path.strip()
            or not isinstance(entry["inventory_sha256"], str)
            or not re.fullmatch(r"[0-9a-f]{64}", entry["inventory_sha256"])
        ):
            raise ValueError("invalid or duplicate retirement scope")
        path = (base / report_path).absolute()
        if plan["version"] >= 3:
            name = entry["inventory"]
            if not isinstance(name, str) or not name.strip():
                raise ValueError("invalid independent retirement inventory path")
            entry["inventory"] = (base / name).absolute()
        if mode == LOCAL:
            # An operator can approve an empty roster. We cannot infer one
            # from an omitted field, even if the collector also saw no copies.
            if plan["version"] >= 9 and "retained_roots" not in entry:
                raise ValueError("version 9 requires explicit retained root approvals")
            for roots in scope.values():
                if any(not Path(root).is_absolute() for root in string_set(roots)):
                    raise ValueError("local coverage roots must be absolute")
                roots.sort()
        elif mode == GCP_DISK:
            completed = string_set(scope["completed_snapshot_scopes"])
            if (
                not isinstance(scope["project"], str)
                or not re.fullmatch(r"[a-z][-a-z0-9]{4,28}[a-z0-9]", scope["project"])
                or type(scope["require_cmek"]) is not bool
                or type(scope["require_key_versions"]) is not bool
                or "global" not in completed
                or len(completed) < 2
                or any(
                    not re.fullmatch(rf"regions/{COMPUTE_NAME}", name)
                    for name in completed - {"global"}
                )
            ):
                raise ValueError(
                    "invalid Compute Engine project policy or snapshot scope"
                )
            scope["completed_snapshot_scopes"].sort()
        elif any(
            not isinstance(value, str)
            or (not value.strip() and (mode, field, value) != (GCS, "prefix", ""))
            for field, value in scope.items()
        ):
            raise ValueError("invalid cloud scope identity")
        # Repeating a scope must not inflate evidence coverage.
        unique_scope = (
            mode,
            scope["project"]
            if mode == GCP_DISK
            else json.dumps(
                {
                    k: v
                    for k, v in scope.items()
                    if k not in ("audit_principal", "recovery_role_id")
                },
                sort_keys=True,
            ),
            entry["inventory_sha256"] if mode == LOCAL else "",
        )
        resolved_path = path.resolve()
        if resolved_path in paths or unique_scope in scopes:
            raise ValueError("duplicate evidence report or scope")
        keys = string_set(entry["retiring_keys"])
        ciphers = string_set(entry["retiring_archive_ciphers"])
        if (
            not (keys or ciphers or entry.get("retiring_archive_keys"))
            or ciphers.difference(
                RETIREMENT_CIPHERS if mode == LOCAL else ARCHIVE_CIPHERS
            )
            or (ciphers and mode in (EBS, VAULTS, GCP_DISK))
            or (ciphers and mode == GCS and "archive_recoveries" not in entry)
            or (
                mode in (GCS, GCP_DISK)
                and any(not GCS_KMS_KEY.fullmatch(key) for key in keys)
            )
        ):
            raise ValueError("invalid retirement targets for scope")
        ids.add(identity)
        paths.add(resolved_path)
        scopes.add(unique_scope)
        entry["report"] = path
    fleet = set()
    if plan["version"] in range(2, 10):
        fleet = string_set(plan["fleet_retiring_keys"])
        selected = {
            key
            for entry in plan["scopes"]
            for key in (
                *entry["retiring_keys"],
                *entry.get("retiring_archive_keys", ()),
            )
        }
        if fleet != selected or (
            not fleet and "fleet_retiring_archive_ciphers" not in plan
        ):
            raise ValueError("fleet keys must exactly cover selected retirement keys")
    fleet_ciphers = set()
    if "fleet_retiring_archive_ciphers" in plan:
        fleet_ciphers = string_set(plan["fleet_retiring_archive_ciphers"])
        if (
            not fleet_ciphers
            or fleet_ciphers.difference(RETIREMENT_CIPHERS)
            or not any(entry["audit"] in (LOCAL, S3, GCS) for entry in plan["scopes"])
            or any(
                not fleet_ciphers.issuperset(entry["retiring_archive_ciphers"])
                for entry in plan["scopes"]
            )
        ):
            raise ValueError("invalid fleet archive cipher targets")
    # One scan covers all local scopes. Snapshot plans also use the restore
    # identities for hard-link and physical isolation checks.
    mount_owner = next(
        (
            name
            for name in (
                "snapshot_recovery",
                "voter_recovery",
                "backup_recovery",
                "artifact_recovery",
            )
            if name in plan
        ),
        None,
    )
    recoveries = {}
    for name, extra in (
        ("voter_recovery", "roster"),
        ("backup_recovery", "recovery_identity"),
        ("snapshot_recovery", "recovery_identity"),
        ("artifact_recovery", "recovery_identity"),
        ("standby_recovery", "refs"),
    ):
        if name not in plan:
            continue
        recovery = plan[name]
        fields = {"path", "sha256", extra}
        if name == "standby_recovery":
            fields.add("antfly_sha256")
            if plan["version"] >= 9 or (
                isinstance(recovery, dict) and "snapshot_scopes" in recovery
            ):
                fields.add("snapshot_scopes")
                if not recoveries.get("snapshot_recovery", {}).get(
                    "verify_mounted_files"
                ):
                    raise ValueError(
                        "standby snapshot scopes require mounted snapshot verification"
                    )
        if (
            name == mount_owner
            and isinstance(recovery, dict)
            and "verify_mounted_files" in recovery
        ):
            if recovery["verify_mounted_files"] is not True:
                raise ValueError("mounted file verification must be explicitly enabled")
            fields.add("verify_mounted_files")
        if (
            name == "backup_recovery"
            and isinstance(recovery, dict)
            and "report_version" in recovery
        ):
            if (
                type(recovery["report_version"]) is not int
                or recovery["report_version"] != 2
            ):
                raise ValueError("invalid backup recovery report version")
            fields.add("report_version")
        if name == "backup_recovery" and isinstance(recovery, dict):
            for field in ("managed_probes", "lite_probes", "tenant_probes"):
                if field in recovery:
                    fields.add(field)
                    local_probes(recovery, field)
        if (
            name == "backup_recovery"
            and isinstance(recovery, dict)
            and "native_primary_probes" in recovery
        ):
            fields.add("native_primary_probes")
            retiring = RetirementTargets(fleet)
            for probe in native_primary_probes(recovery).values():
                used, unresolved = retiring.application([probe["destination_key"]])
                if used or unresolved:
                    raise ValueError(
                        "native primary recovery requires a non-retiring destination key"
                    )
        if (
            name == "backup_recovery"
            and isinstance(recovery, dict)
            and "native_probes" in recovery
        ):
            fields.add("native_probes")
            # Preserve relative path semantics even when the summary is in
            # a different directory from the trusted fleet plan.
            for probe in native_probes(recovery).values():
                probe["report"] = str((base / probe["report"]).absolute())
        if name == "voter_recovery" and isinstance(recovery, dict):
            fields.update(
                {"retained_directories", "rolling", "volume_uses"} & recovery.keys()
            )
            if retained_return.FIELD in recovery:
                fields.add(retained_return.FIELD)
                retained_return.validate_pins(recovery, plan["scopes"])
                if return_lineage.FIELD in recovery:
                    fields.add(return_lineage.FIELD)
            if "verify_restart_files" in recovery:
                if (
                    recovery["verify_restart_files"] is not True
                    or "rolling" not in recovery
                ):
                    raise ValueError(
                        "restart file verification requires an enabled rolling plan"
                    )
                fields.add("verify_restart_files")
        if (
            not isinstance(recovery, dict)
            or recovery.keys() != fields
            or not isinstance(recovery["path"], str)
            or not recovery["path"].strip()
            or not isinstance(recovery["sha256"], str)
            or not re.fullmatch("[0-9a-f]{64}", recovery["sha256"])
        ):
            raise ValueError(f"invalid {name} path, digest or {extra}")
        if name == "standby_recovery":
            validate_standby_pin(recovery)
        if extra == "recovery_identity":
            string_set([recovery[extra]])
        recovery["path"] = (base / recovery["path"]).absolute()
        recoveries[name] = recovery
    return plan["scopes"], start, end, fleet, fleet_ciphers, recoveries


class FleetEvidence:
    """Collect matches while independently validating one report's components."""

    def __init__(
        self,
        targets,
        *,
        manifest=False,
        retiring_ciphers=(),
        fleet_ciphers=(),
        index_archives=False,
    ):
        self.resources = [] if manifest else None
        self.receipts = RecoveryReceiptIndex() if manifest else None
        self.targets = (
            targets
            if isinstance(targets, RetirementTargets)
            else RetirementTargets(targets)
        )
        self.fleet_ciphers = set(fleet_ciphers)
        self.retiring_ciphers = self.fleet_ciphers or set(retiring_ciphers)
        self.cipher_unknown = []
        self.azure_mirrors = None
        self.azure_downloads = {}
        self.tenant_chains = {}
        self.pending_generations = {}
        self.archive_components = {} if index_archives else None
        self.native_members = []
        self.native_stages = []
        self.cipher_matches = []
        self.matches = []
        self.unresolved = []
        self.envelope_bindings = []
        self.directory_paths = {}
        self.raft_packages = RaftSnapshotIndex()
        self.directory_owners = {}
        self.retained_only_refs = set()
        self.retained_returns = {}
        self.rotated_voters = {}
        self.snapshot_rotations = []
        self.rotation_bindings = voter_rotation.RotationBindings()
        self.restored_from = None
        self.snapshot_paths = SnapshotPaths()

    def components(
        self,
        dependencies,
        *,
        digest,
        repository=None,
        directory_policy=None,
        checkpoint=None,
        standby_seed=None,
        **resource,
    ):
        if self.archive_components is not None:
            gcs_native.index_archives(
                self.archive_components,
                dependencies,
                digest,
                repository["wrappers"] if repository is not None else None,
            )
        if self.fleet_ciphers and dependencies.cipher_scope_complete is not True:
            self.cipher_unknown.extend(
                (cipher, resource)
                for cipher in sorted(self.fleet_ciphers - dependencies.ciphers)
            )
        for cipher in sorted(self.retiring_ciphers.intersection(dependencies.ciphers)):
            self.cipher_matches.append((cipher, resource))
        row = self._observe(
            dependencies.components,
            resource,
            sha256=digest,
            directory_ciphers=sorted(dependencies.directory_ciphers),
            cipher_scope_complete=dependencies.cipher_scope_complete,
        )
        if row is not None and standby_seed is not None:
            # Keep the authenticated generation in the dependency manifest.
            # The public key index continues to address a copy by ref/format.
            row["standby_seed"] = {
                k: standby_seed[k] for k in ("generation", "topology_sha256")
            }
            if standby_seed["format"] == "metadata_seed":
                row["standby_seed"]["checkpoint_sha256"] = standby_seed[
                    "checkpoint_sha256"
                ]
        if self.receipts is not None:
            if directory_policy is not None:
                row["directory_policy"] = directory_policy
            if checkpoint is not None:
                # A rewrap changes the envelope and aggregate digest, while the
                # encrypted manifest still identifies the same ordered runs.
                # Keep this binding on the verified copy, not as another key use.
                cut = {
                    "store_id": checkpoint["object_id"],
                    "envelope_sha256": checkpoint["envelope_sha256"],
                    "manifest_sha256": checkpoint["manifest_sha256"],
                    "run_ids": checkpoint["run_ids"],
                }
                if checkpoint["format"] == "directory_index_checkpoint":
                    cut["lsm_scope"] = checkpoint["lsm_scope"]
                    cut["index_name"] = checkpoint["index_name"]
                row["checkpoint"] = cut
            if repository is not None:
                # A retained manifest may be re-signed under another policy.
                # Keep each verified pair with its copy, outside the key index.
                row["manifest_trust"] = trust_pin(repository)
                if "backup_id" in repository:
                    row["backup_id"] = repository["backup_id"]
            self.receipts.register(row)

    def native_member(self, components, resource, digest, origins, receipt):
        # Positive evidence only. A byte match never dismisses a pending
        # generation or manufactures an independent recovery receipt.
        suites = {suite for component in components for suite in component.ciphers}
        for suite in sorted(self.retiring_ciphers.intersection(suites)):
            self.cipher_matches.append((suite, resource))
        self._observe(
            components,
            resource,
            sha256=digest,
            authenticated_scopes=sorted(origins),
            native_report_sha256=receipt,
        )

    def provider(self, components, **resource):
        self._observe(components, resource)

    def _observe(self, components, resource, **metadata):
        # Derive the verdict and the optional inventory from the same uses.
        # Preserve per-role attribution but count each resource once per target.
        matches, unresolved = set(), set()
        rows = [] if self.resources is not None else None
        for component in components:
            used, unknown = self.targets.match(component)
            matches.update(used)
            unresolved.update(unknown)
            if rows is not None:
                rows.append(
                    dict(
                        component.manifest_record(), matched_retiring_keys=sorted(used)
                    )
                )
        row = None
        if rows is not None:
            row = dict(resource=resource, components=rows, **metadata)
            self.resources.append(row)
        self.matches.extend((key, resource) for key in sorted(matches))
        self.unresolved.extend((key, resource) for key in sorted(unresolved - matches))
        return row


def retained_bindings(entry, report, scan):
    """Compare independently pinned versions as well as identical bytes."""
    yield from scan.envelope_bindings
    # Compare the primary key only. EBS separately records associated keys.
    if "inventory" in entry and entry["audit"] in (EBS, VAULTS):
        sources = (
            report["snapshots"]
            if entry["audit"] == EBS
            else (
                point
                for vault in report["vaults"]
                for point in vault["recovery_points"]
            )
        )
        if entry["audit"] == VAULTS:
            for vault in report["vaults"]:
                yield from backup_point_bindings(vault, report["account_id"])
        for source in sources:
            for identity in snapshot_identities(report, source):
                yield identity, source["kms_key_arn"]
        return
    # A bucket's owner, location and default key apply across prefixes,
    # even when no retained objects overlap. After a default-key change
    # require a consistent set of new audits before clearing the fleet.
    if "inventory" in entry and entry["audit"] in (S3, GCS):
        fields = (
            (
                "bucket_owner",
                "region",
                "bucket_key_arn",
                "bucket_encryption",
                "bucket_key_enabled",
            )
            if entry["audit"] == S3
            else (
                "project_number",
                "bucket_default_kms_key_name",
                "bucket_created_at",
                "bucket_metageneration",
            )
        )
        yield (
            ("bucket", entry["audit"], report["bucket"]),
            # Older GCS metadata-only reports lack both revision fields.
            # Do not combine them with a pinned bucket incarnation.
            tuple(report.get(field) for field in fields),
        )
    # Overlapping prefixes may audit the same object under different roles.
    # Bind storage keys to provider versions, never to ciphertext shared by
    # distinct versions. GCS restore tokens distinguish soft-deleted copies.
    if "inventory" in entry and entry["audit"] == GCS:
        for copy in report["copies"]:
            generation = (GCS, report["bucket"], *gcs_identity(copy)[:3])
            yield (
                generation,
                (
                    report["project_number"],
                    copy["kms_key_name"],
                    copy["state"],
                ),
            )
            # Size and metadata revision can be absent for a soft-deleted
            # generation. Compare each where the provider reported it.
            for field in ("size_bytes", "metageneration"):
                if field in copy:
                    yield (*generation, field), copy[field]
        return
    if "inventory" not in entry or entry["audit"] not in (S3, LOCAL):
        return
    local = entry["audit"] == LOCAL
    for copy in report["copies"]:
        if local:
            yield from local_copy_bindings(copy)
            continue
        version = (S3, report["bucket"], copy["object_key"], copy["version_id"])
        yield (
            version,
            (
                report["bucket_owner"],
                report["region"],
                copy["sha256"],
                copy["size_bytes"],
                copy["kms_key_arn"],
                copy["object_encryption"],
                copy["object_bucket_key_enabled"],
            ),
        )
        fmt = copy.get("format", "afe")
        if fmt in BACKUP_FORMATS:
            yield from retained_archive_bindings(copy, fmt, local=False)


def fleet_cipher_status(targets, reports, results):
    """Collect application uses before deriving the combined retirement gate."""
    rows = {
        cipher: {"cipher": cipher, "dependencies": [], "unresolved": []}
        for cipher in sorted(targets)
    }
    for identity, (_, report, scan) in reports.items():
        result = results[identity]
        for resource in scan.pending_generations.values():
            for row in rows.values():
                row["unresolved"].append({"scope_id": identity, **resource})
        incomplete = bool(scan.cipher_unknown or scan.pending_generations)
        for kind, findings in (
            ("dependencies", scan.cipher_matches),
            ("unresolved", scan.cipher_unknown),
        ):
            for cipher, resource in findings:
                rows[cipher][kind].append({"scope_id": identity, **resource})
        if result["status"] == UNVERIFIED:
            continue
        if incomplete or (scan.cipher_matches and result["status"] == CLEAR):
            result["audit_status"] = report["status"]
            if incomplete:
                result.update(
                    status=UNVERIFIED, reason="incomplete fleet cipher coverage"
                )
            else:
                result["status"] = DEPENDENCY
    return list(rows.values())


def conflicting_table_siblings(reports):
    """Reconcile narrow table audits with covered sibling keys across scopes."""
    claims = {}
    for scope, (entry, report, _) in reports.items():
        if entry["audit"] != LOCAL:
            continue
        for coverage in report.get("directory_envelope_coverage", ()):
            root = Path(coverage["path"])
            if live_table_root(root):
                claims.setdefault(root.parent, {})[scope] = coverage.get(
                    "table_siblings_sha256"
                )
    if not claims:
        return set()

    siblings = {group: {} for group in claims}
    conflicts = set()
    for scope, (entry, report, scan) in reports.items():
        if entry["audit"] != LOCAL or not scan.directory_paths:
            continue
        base = entry["inventory"].parent
        roots = {
            Path(row["path"]) for row in report.get("directory_envelope_coverage", ())
        }
        for row in report["copies"]:
            ref = row["ref"]
            if ref not in scan.directory_paths:
                continue
            path = base / scan.directory_paths[ref]
            if ".." in path.parts or roots.isdisjoint(path.parents):
                continue
            for group in path.parents:
                if group not in claims:
                    continue
                relative = path.relative_to(group)
                if relative.parts[0].startswith("table-db."):
                    previous = siblings[group].setdefault(
                        str(relative), row["expected_sha256"]
                    )
                    if previous != row["expected_sha256"]:
                        conflicts.update(claims[group])
                        conflicts.add(scope)
                break
    for group, scopes in claims.items():
        digest = canonical_json_sha256(siblings[group])
        conflicts.update(
            scope for scope, expected in scopes.items() if expected != digest
        )
    return conflicts


def _raft_transport_walks(path, bindings):
    # A file, a directory, or anything inside one at a reserved transport
    # name contradicts a settled disk walk. Scope this to the declared
    # roots. A sibling mirror may independently use the same file name.
    for depth, name in enumerate(reversed(path.parts)):
        if not name.endswith(RAFT_TRANSPORT_SUFFIXES):
            continue
        member = path.parents[depth - 1] if depth else path
        if reserved_raft_transport(member):
            for parent in (member, *member.parents):
                walk = ("directory_walk", parent)
                if walk in bindings:
                    yield walk


def _unowned_raft_snapshot_walks(path, bindings, *, directory):
    """Reconcile a detached copy against every enclosing physical walk."""
    if "snapshots" not in path.parts:
        return
    for member in (path, *path.parents):
        container = directory or member != path
        root = reserved_raft_snapshot_root(member, directory=container)
        if root is None:
            continue
        wal = root.parent / "raft-log/state-wal/directory.key"
        for parent in member.parents:
            walk = ("directory_walk", parent)
            files = bindings.get(walk)
            if files is None:
                continue
            # A voter audit checks the exact roster below. Independent
            # transfer or aggregate audits cover just the named files.
            if wal in files and (
                ("raft_transfer_tree", root) in bindings
                or ("raft_voter_snapshots", root) in bindings
            ):
                continue
            if not container and member in files:
                continue
            yield walk


def inventory_walk_conflicts(bindings, conflicts):
    """A complete walk must agree with individually pinned files in other scopes."""
    # Equal-root membership and exact file digests are already compared by
    # fleet_status. Look up only ancestors of observed paths, without opening
    # remote mounts or comparing every pair of independent inventories.
    absent = {
        key[1]
        for key in bindings
        if isinstance(key, tuple) and key[0] == "retained_absence"
    }
    families = {key[0] for key in bindings if isinstance(key, tuple)}
    archives = "archive_walk" in families
    transfers = "raft_transfer_tree" in families or "raft_voter_snapshots" in families
    journals = "directory_walk" in families or "quepaxa_walk" in families
    standby = {
        key[1]: role
        for key, role in bindings.items()
        if isinstance(key, tuple)
        and key[0] == "retained_root_role"
        and role in ("activation", "capture")
    }
    for key, digest in bindings.items():
        if not isinstance(key, tuple):
            continue
        if key[0] in ("directory_mount", "managed_member"):
            path = key[1]
            family, roots = "directory_walk", path.parents
            if voter := quepaxa_siblings.voter(path):
                walk = ("quepaxa_walk", voter.parent)
                if walk in bindings and path not in bindings[walk]:
                    yield walk
                    yield key
            if key[0] == "managed_member":
                # Only a walk at or above the replica root owns the full
                # generation set. A narrower journal audit cannot claim it.
                owner = digest[0]
                family, roots = "managed_walk", (owner, *owner.parents)
            for parent in roots:
                walk = (family, parent)
                if walk in bindings and path not in bindings[walk]:
                    yield walk
                    yield key
        elif key[0] in ("retained_path", "retained_envelope", "archive_walk"):
            # An inspected archive proves even an empty directory exists.
            # A destruction record and an empty voter snapshot roster do not.
            directory = key[0] == "archive_walk"
            # An absent root cannot contain a live generation. A separate
            # absence binding keeps this check independent of report order.
            path = key[1]
            # Complete walks own their reserved names regardless of how
            # another scope classified a detached or archived copy.
            if "directory_walk" in families:
                for walk in _raft_transport_walks(path, bindings):
                    yield walk
                    yield key
                for walk in _unowned_raft_snapshot_walks(
                    path, bindings, directory=directory
                ):
                    yield walk
                    yield key
            if journals:
                for member in quepaxa_siblings.controls(path):
                    # The physical walk requires a regular file at this
                    # name. Even a listed envelope cannot have descendants.
                    container = directory or member != path
                    if (group := quepaxa_siblings.control_group(member)) is not None:
                        walk = ("quepaxa_walk", group)
                        if walk in bindings and (
                            container or member not in bindings[walk]
                        ):
                            yield walk
                            yield key
                    for parent in member.parents:
                        walk = ("directory_walk", parent)
                        if walk in bindings and (
                            container or member not in bindings[walk]
                        ):
                            yield walk
                            yield key
            if not (absent or archives or transfers or standby):
                continue
            for parent in (path, *path.parents):
                if parent in standby and interrupted_member(
                    parent, path, activation=standby[parent] == "activation"
                ):
                    yield ("retained_root_role", parent)
                    yield key
                if parent in absent:
                    yield ("retained_absence", parent)
                    yield key
                if directory:
                    # The Raft snapshot store permits only the root and its
                    # direct retained/ subdirectory, even without a live cut.
                    if (
                        not transfers
                        or path == parent
                        or (path.parent == parent and path.name == "retained")
                    ):
                        continue
                    for family in ("raft_transfer_tree", "raft_voter_snapshots"):
                        walk = (family, parent)
                        if walk in bindings:
                            yield walk
                            yield key
                    continue
                walk = ("archive_walk", parent)
                if archives and walk in bindings and path not in bindings[walk]:
                    yield walk
                    yield key
                if transfers:
                    walk = ("raft_transfer_tree", parent)
                    if walk in bindings and (path, digest) not in bindings[walk]:
                        yield walk
                        yield key
        elif key[0] == "retained_absence":
            # Native wrappers can be known only through their repository.
            path = key[1]
            walk = ("repository_walk", path.parent)
            if walk in bindings and (walk in conflicts or path.name in bindings[walk]):
                yield walk
                yield key
        elif key[0] == "raft_snapshot_member":
            _, root, path = key
            walk = ("raft_transfer_tree", root)
            if walk in bindings and (
                key in conflicts
                or (digest is not None and (path, digest) not in bindings[walk])
            ):
                yield walk
                yield key
        elif key[0] == "repository_member":
            path = key[1]
            walk = ("repository_walk", path.parent)
            if walk in bindings and (
                key in conflicts or path.name != digest or digest not in bindings[walk]
            ):
                yield walk
                yield key


def fleet_status(targets, reports, results, fleet_ciphers=()):
    by_key = {
        key: {"key": key, "dependencies": [], "unresolved": []}
        for key in sorted(targets)
    }
    # Copies on different voters or retained volumes can share the exact
    # envelope bytes. Their independently authenticated identities must agree.
    gcs_native.attribute_members(reports)
    bindings, conflicts = {}, set()
    for scope in reports.values():
        for digest, binding in retained_bindings(*scope):
            if bindings.setdefault(digest, binding) != binding:
                conflicts.add(digest)
                if isinstance(digest, tuple) and digest[0] in (
                    "directory_walk",
                    "quepaxa_walk",
                    "managed_walk",
                    "repository_walk",
                    "archive_walk",
                    "raft_transfer_tree",
                ):
                    # Independent pins must appear in every complete walk,
                    # regardless of the order of three or more scopes.
                    bindings[digest] &= binding
    conflicts.update(transport.identity_conflicts(bindings, conflicts))
    conflicts.update(predecessor_conflicts(bindings))
    conflicts.update(inventory_walk_conflicts(bindings, conflicts))
    if conflicts:
        for scope_id, scope in reports.items():
            if any(digest in conflicts for digest, _ in retained_bindings(*scope)):
                results[scope_id].update(
                    status=UNVERIFIED, reason="conflicting fleet envelope bindings"
                )
    for scope_id in voter_rotation.conflicting_scopes(
        {
            name: scan.rotation_bindings
            for name, (_, _, scan) in reports.items()
            if scan.rotated_voters or scan.snapshot_rotations
        }
    ):
        results[scope_id].update(
            status=UNVERIFIED, reason="conflicting fleet voter rotations"
        )
    for scope_id in conflicting_mounts(reports):
        results[scope_id].update(
            status=UNVERIFIED,
            reason="registered replica mount claimed by multiple scopes",
        )
    for scope_id in conflicting_table_siblings(reports):
        results[scope_id].update(
            status=UNVERIFIED,
            reason="table sibling coverage differs from fleet inventory",
        )
    for scope_id in conflicting_object_versions(reports):
        results[scope_id].update(
            status=UNVERIFIED, reason="conflicting current or retained object versions"
        )
    cipher_rows = (
        fleet_cipher_status(fleet_ciphers, reports, results) if fleet_ciphers else []
    )
    for scope_id, (_, _, scan) in reports.items():
        if not scan.native_stages or results[scope_id]["status"] == UNVERIFIED:
            continue
        try:
            results[scope_id]["signed_repositories"] = gcs_native.link_repositories(
                scan, reports, results, local_audit=LOCAL, unverified=UNVERIFIED
            )
        except (KeyError, ValueError, TypeError) as error:
            results[scope_id].update(status=UNVERIFIED, reason=str(error))
    for identity, result in results.items():
        if identity not in reports:
            continue
        scan = reports[identity][2]
        for kind, findings in (
            ("dependencies", scan.matches),
            ("unresolved", scan.unresolved),
        ):
            for key, resource in findings:
                by_key[key][kind].append({"scope_id": identity, **resource})
        # Preserve reported dependencies when otherwise valid audits disagree.
        if result["status"] == UNVERIFIED:
            continue
        # Keep the original target-specific verdict when the wider check
        # changes it. An unresolved Cloud KMS alias cannot clear a key.
        if scan.unresolved or (scan.matches and result["status"] == CLEAR):
            result["audit_status"] = reports[identity][1]["status"]
            result["status"] = UNVERIFIED if scan.unresolved else DEPENDENCY
    # Cross-scope lookups can discover an unresolved provider alias even
    # after every scope-specific audit passed. Finalize the cut before
    # exposing any individual key or cipher verdict.
    missing = [
        identity
        for identity, result in results.items()
        if result["status"] == UNVERIFIED
    ]
    # A transfer can verify in isolation even when overlapping listings
    # disagree. Keep known dependencies, but publish a route receipt only
    # for a reconciled scope whose freshness will be checked at handoff.
    for identity in missing:
        results[identity].pop("recovery_transport", None)
    for row in (*by_key.values(), *cipher_rows):
        row["status"] = (
            UNVERIFIED
            if missing or row["unresolved"]
            else DEPENDENCY
            if row["dependencies"]
            else CLEAR
        )
    return {
        "unverified_scopes": missing,
        "keys": list(by_key.values()),
        **({"archive_ciphers": cipher_rows} if cipher_rows else {}),
    }


def local_status(report, scope, keys, ciphers, fleet):
    require_no_checkpoint_pins(report, None)
    targets = RetirementTargets(keys)
    for field, expected in (
        ("repository_coverage", scope["repository_roots"]),
        ("directory_envelope_coverage", scope["directory_envelope_roots"]),
    ):
        rows = report.get(field, [])
        if (
            not isinstance(rows, list)
            or string_set([row["path"] for row in rows]) != set(expected)
            or any(row["status"] != "verified" for row in rows)
        ):
            raise ValueError("local inventory coverage differs from plan")
        for row in rows:
            require_no_checkpoint_pins(row, None)
    copies = report["copies"]
    if not isinstance(copies, list) or not copies:
        raise ValueError("local report has no retained copies")
    string_set([copy["ref"] for copy in copies])
    dependency = False
    for copy in copies:
        if copy["status"] == "destruction_confirmed":
            require_no_checkpoint_pins(copy, None)
            if (
                not re.fullmatch("[0-9a-f]{64}", report["destruction_records_sha256"])
                or not re.fullmatch("[0-9a-f]{64}", copy["destruction_receipt_sha256"])
                or not isinstance(copy["destruction_receipt"], str)
                or not copy["destruction_receipt"].strip()
                or timestamp(copy["destruction_confirmed_at"])
                > timestamp(report["completed_at"])
                or copy.keys()
                & {
                    "wrapping_key_id",
                    "wrappers",
                    "tables",
                    "native_primaries",
                    "key_dependency",
                }
            ):
                raise ValueError("invalid destruction evidence")
            continue
        dependencies = application_dependencies(
            local_components, copy, ciphers, fleet and fleet.fleet_ciphers
        )
        policy = None
        if copy["format"] == "directory_key":
            policy = EnvelopeDependency.retained_directory_policy(
                copy, owner=copy.get("key_dependency", {}).get("member")
            )
        if fleet:
            if fleet.azure_mirrors is not None and copy["format"] in (
                "afe",
                "aflite",
                "managed_afe",
            ):
                fleet.azure_mirrors[copy["ref"]] = (copy, dependencies)
            fleet.components(
                dependencies,
                digest=copy.get("expected_sha256"),
                repository=copy if copy["format"] == "native_repository" else None,
                directory_policy=policy,
                checkpoint=copy
                if copy["format"]
                in ("directory_primary_checkpoint", "directory_index_checkpoint")
                else None,
                standby_seed=copy
                if copy["format"] in SEEDS and "topology_sha256" in copy
                else None,
                ref=copy["ref"],
                format=copy["format"],
            )
        verdict = dependencies.local_verdict(copy["format"], targets, ciphers)
        expected = verdict["status"]
        if expected == UNVERIFIED:
            raise ValueError(verdict["reason"])
        if ("matched_archive_ciphers" in copy) != bool(ciphers) or string_set(
            copy.get("matched_archive_ciphers", [])
        ) != set(verdict.get("matched_archive_ciphers", [])):
            raise ValueError("local retirement cipher evidence is inconsistent")
        dependency |= expected in ("requires_key", "uses_retiring_archive_cipher")
        if copy["status"] != expected:
            raise ValueError("local copy status differs from its evidence")
    return DEPENDENCY if dependency else CLEAR


def cloud_status(mode, report, keys, ciphers, fleet, *, pinned_inventory=False):
    targets = RetirementTargets(keys)

    def provider(references, *, require_version=False, **resource):
        # Match the approved scope and the wider fleet independently against
        # the same observed uses. Neither set of targets implies the other.
        components = provider_dependencies(
            mode, references, default="default" in resource
        )
        if require_version and any(c.key_version is None for c in components):
            raise ValueError("unverified Compute Engine key version")
        if fleet:
            fleet.provider(components, **resource)
        return targets.match_all(components)

    def selected(row, references, **resource):
        expected, unknown = provider(references, **resource)
        if unknown or string_set(row["required_retiring_keys"]) != expected:
            raise ValueError("cloud retirement key evidence is inconsistent")
        return bool(expected)

    def default_in_use(key, kind):
        # A default key is a dependency even on an empty scope. Older
        # reports can supply an opaque ID without a separate reference.
        # Only the explicit AWS-managed EBS alias permits a null key.
        if mode == EBS and (
            pinned_inventory or "ebs_default_key_reference" in report or key is None
        ):
            validate_default_key(
                report.get("ebs_default_key_reference", key),
                key,
                report["account_id"],
                report["region"],
            )
        elif mode == S3 and pinned_inventory:
            validate_s3_key(key, report["region"])
        else:
            string_set([key])
        expected, unknown = provider([key], default=kind)
        if unknown:
            raise ValueError("unresolved default key evidence")
        # Older scope-only reports can omit this field. If they supply it,
        # require the same boolean as a pinned inventory, even on empty scopes.
        flag = f"{kind}_default_uses_retiring_key"
        used = bool(expected)
        if (pinned_inventory or flag in report) and report.get(flag) is not used:
            raise ValueError("inconsistent default key dependency")
        return used

    matches = []
    if mode == EBS:
        for name, id_field in (("volumes", "volume_id"), ("snapshots", "snapshot_id")):
            rows = evidence_rows(report[name])
            string_set([row[id_field] for row in rows])
            matches.extend(
                selected(
                    row,
                    [
                        row["kms_key_arn"],
                        *sorted(string_set(row["associated_kms_key_arns"])),
                    ],
                    **{id_field: row[id_field]},
                )
                for row in rows
            )
        matches.append(default_in_use(report["ebs_default_kms_key_arn"], "ebs"))
    elif mode == VAULTS:
        vaults = evidence_rows(report["vaults"])
        string_set([vault["vault_arn"] for vault in vaults])
        for vault in vaults:
            source = vault["source_vault_arn"]
            points = evidence_rows(vault["recovery_points"])
            string_set([point["recovery_point_arn"] for point in points])
            validate_backup_vault_report(vault, points)
            if source is not None and (
                not isinstance(source, str)
                or not source
                or points
                or vault["kms_key_arn"] is not None
            ):
                raise ValueError("invalid restore-access vault evidence")
            matches.append(
                selected(vault, [vault["kms_key_arn"]], vault_arn=vault["vault_arn"])
            )
            matches.extend(
                selected(
                    point,
                    [point["kms_key_arn"]],
                    vault_arn=vault["vault_arn"],
                    recovery_point_arn=point["recovery_point_arn"],
                )
                for point in points
            )
    elif mode == GCP_DISK:
        if (
            report["incomplete_reasons"] != []
            or type(report["require_cmek"]) is not bool
            or type(report["require_key_versions"]) is not bool
        ):
            raise ValueError("incomplete Compute Engine evidence")
        copies = evidence_rows(report["copies"])
        resources = string_set([copy["resource"] for copy in copies])
        if not snapshot_coverage_complete(
            resources, report["completed_snapshot_scopes"]
        ):
            raise ValueError("incomplete Compute Engine snapshot scope coverage")
        for copy in copies:
            path = copy["resource"]
            key = copy["kms_key_name"]
            if "/instantSnapshots/" in path or (key is None and report["require_cmek"]):
                raise ValueError("unverified Compute Engine resource or key version")
            matched, unresolved = provider(
                [key],
                require_version=report["require_key_versions"],
                project=report["project"],
                resource=path,
                id=copy["id"],
            )
            if (
                unresolved
                or copy["unresolved_retiring_keys"] != []
                or string_set(copy["required_retiring_keys"]) != set(matched)
            ):
                raise ValueError("inconsistent Compute Engine key evidence")
            matches.append(bool(matched))
    elif mode == GCS:
        if report["incomplete_reasons"] != []:
            raise ValueError("GCS generation coverage is incomplete")
        completed_at = timestamp(report["completed_at"])
        created = report.get("bucket_created_at")
        if "bucket_created_at" in report or "bucket_metageneration" in report:
            if not valid_bucket_revision(
                created, report.get("bucket_metageneration"), completed_at=completed_at
            ):
                raise ValueError("invalid GCS bucket revision")
        copies = evidence_rows(report["copies"])
        gcs_generation_identities(
            copies, report["prefix"], created=created, completed_at=completed_at
        )
        matched, unresolved = provider(
            [report["bucket_default_kms_key_name"]], default="bucket"
        )
        if (
            unresolved
            or report["bucket_default_unresolved_retiring_keys"] != []
            or string_set(report["bucket_default_required_retiring_keys"])
            != set(matched)
        ):
            raise ValueError("GCS bucket default key evidence is inconsistent")
        matches.append(bool(matched))
        for copy in copies:
            if (
                "metageneration" in copy
                and not GCS_NUMBER.fullmatch(copy["metageneration"])
            ) or (
                "size_bytes" in copy
                and (type(copy["size_bytes"]) is not int or copy["size_bytes"] < 0)
            ):
                raise ValueError("invalid GCS generation metadata")
            # A soft-deleted name and generation can identify several copies.
            # Preserve the same identity used by inventory and fleet bindings.
            resource = {k: copy[k] for k in ("name", "generation", "state")}
            if copy.get("restore_token") is not None:
                resource["restore_token"] = copy["restore_token"]
            # Only a verified archive recovery can discharge this generation.
            # Keep soft-deleted identities and failed restores in the verdict.
            if fleet and fleet.fleet_ciphers:
                fleet.pending_generations[gcs_identity(copy)] = resource
            matched, unresolved = provider([copy["kms_key_name"]], **resource)
            if (
                unresolved
                or copy["unresolved_retiring_keys"] != []
                or string_set(copy["required_retiring_keys"]) != set(matched)
            ):
                raise ValueError("GCS generation key evidence is inconsistent")
            matches.append(bool(matched))
    else:
        copies = evidence_rows(report["copies"])
        identities = {(copy["object_key"], copy["version_id"]) for copy in copies}
        if len(identities) != len(copies):
            raise ValueError("duplicate S3 version evidence")
        validate_s3_heads(report, identities)
        matches.append(default_in_use(report["bucket_key_arn"], "bucket"))
        for copy in copies:
            dependencies = application_dependencies(
                s3_dependencies, copy, ciphers, fleet and fleet.fleet_ciphers
            )
            if fleet and (
                not isinstance(copy["object_key"], str)
                or not copy["object_key"].startswith(report["prefix"])
                or not isinstance(copy["version_id"], str)
                or not copy["version_id"].strip()
            ):
                raise ValueError("incomplete or out-of-scope S3 key evidence")
            used = bool(ciphers & dependencies.ciphers)
            if copy["uses_retiring_archive_cipher"] is not used:
                raise ValueError("S3 retirement cipher evidence is inconsistent")
            # S3 archive evidence also includes application envelopes.
            # Report the approved targets matching those envelopes.
            if fleet:
                fleet.components(
                    dependencies,
                    digest=copy.get("sha256"),
                    object_key=copy["object_key"],
                    version_id=copy["version_id"],
                )
            expected = targets.required_keys(dependencies.components)
            if string_set(copy["required_retiring_keys"]) != expected:
                raise ValueError("cloud retirement key evidence is inconsistent")
            matches.extend((bool(expected), used))
    return DEPENDENCY if any(matches) else CLEAR


def match_report(entry, report, start, end, now, fleet):
    if (
        not isinstance(report, dict)
        or report.get("status") == UNVERIFIED
        or report.get("incomplete_reasons", []) != []
    ):
        raise ValueError("audit did not verify its scope")
    mode, scope = entry["audit"], entry["scope"]
    if (
        report["audit"] != mode
        or report["inventory_sha256"] != entry["inventory_sha256"]
    ):
        raise ValueError("audit type or inventory digest differs from plan")
    audit_interval(
        report,
        not_before=start,
        not_after=min(now, end),
        error="audit is outside the evidence window",
    )
    keys = string_set(entry["retiring_keys"])
    ciphers = string_set(entry["retiring_archive_ciphers"])
    # The local auditor retains its original singular spelling for one key.
    if "retiring_key" in report and "retiring_keys" in report:
        raise ValueError("ambiguous retiring key evidence")
    reported_keys = report.get(
        "retiring_keys", [report["retiring_key"]] if "retiring_key" in report else []
    )
    # The GCS listing only authenticates provider metadata. Archive cipher
    # targets are checked separately against each pinned restore report.
    audit_ciphers = set() if mode == GCS else ciphers
    if keys != string_set(reported_keys) or audit_ciphers != string_set(
        report.get("retiring_archive_ciphers", [])
    ):
        raise ValueError("retirement targets differ from plan")
    if (
        quepaxa_siblings.FIELD in report
        or any(quepaxa_siblings.FIELD in row for row in report.get("copies", ()))
        or any(
            quepaxa_siblings.FIELD in row
            for row in report.get("directory_envelope_coverage", [])
        )
        and (mode != LOCAL or not {"inventory", "report_sha256"} <= entry.keys())
    ):
        raise ValueError("QuePaxa sibling coverage requires a pinned local voter walk")
    if raft_transfer.FIELD in report and (
        mode != LOCAL or not {"inventory", "report_sha256"} <= entry.keys()
    ):
        raise ValueError(
            "Raft transfer coverage requires pinned local inventory and audit"
        )
    if mode == LOCAL:
        if "azure_retention" in entry:
            fleet.azure_mirrors = {}
        status = local_status(report, scope, keys, ciphers, fleet)
        if not {"inventory", "report_sha256"} <= entry.keys() and any(
            "secondary_index_sha256" in row
            for row in report.get("directory_envelope_coverage", [])
        ):
            raise ValueError(
                "secondary index coverage requires pinned inventory and audit"
            )
        if not {"inventory", "report_sha256"} <= entry.keys() and any(
            row.get("format") == NATIVE_RETURN_BUNDLE_FORMAT for row in report["copies"]
        ):
            raise ValueError(
                "native return coverage requires pinned inventory and audit"
            )
        if not {
            "inventory",
            "report_sha256",
            "raft_snapshot_transfer_scopes",
        } <= entry.keys() and any(
            row.get("format") == RAFT_TRANSFER_FORMAT
            and row["status"] != "destruction_confirmed"
            for row in report["copies"]
        ):
            raise ValueError(
                "standalone Raft transfers require pinned inventory, audit and scopes"
            )
        if "inventory" not in entry and any(
            row.get("operator_wal_refs") or row.get("managed_generation_refs")
            for row in report.get("directory_envelope_coverage", [])
        ):
            raise ValueError("managed directory coverage requires a pinned inventory")
        if "inventory" not in entry and any(
            copy.get("format")
            in (LAKE_CACHE_FORMAT, "directory_source_artifact", *SEEDS)
            or retained_roots.requires_approval(copy)
            or "managed_checkpoint_verification" in copy
            or "quepaxa_history" in copy
            or "quepaxa_generation" in copy
            or "quepaxa_voter_generation" in copy
            for copy in report["copies"]
        ):
            raise ValueError("artifact owner requires a pinned inventory")
    else:
        if any(report.get(field) != value for field, value in scope.items()):
            raise ValueError("cloud scope or audit identity differs from plan")
        status = cloud_status(
            mode, report, keys, ciphers, fleet, pinned_inventory="inventory" in entry
        )
    if mode in (LOCAL, S3) and "key_dependency_version" in entry:
        for copy in report["copies"]:
            if mode != LOCAL or copy["status"] != "destruction_confirmed":
                require_descriptors(copy)
    expected_status = "inventory_verified" if mode == GCS and not keys else status
    if retained_return.FIELD in report:
        if (
            mode != LOCAL
            or fleet is None
            or entry.get("key_dependency_version") != 1
            or "replica_envelopes" not in entry
            or "inventory" not in entry
        ):
            raise ValueError("retained donors require a pinned fleet envelope audit")
        if status == CLEAR:
            expected_status = retained_return.PENDING
    if report["status"] != expected_status:
        raise ValueError("audit status differs from its evidence")
    return status


def match_local_artifact(item, row):
    """Compare authenticated identifiers without coercing boolean or float IDs."""
    fmt = item["format"]
    EnvelopeDependency.read(row, fmt, owner=item.get("owner"))
    restore_spool_descriptors(row, owner=item.get("owner"))
    # An authenticated journal envelope alone cannot establish which
    # source and converted manifests are needed during successor recovery.
    checkpoint = "managed_checkpoint_verification"
    if checkpoint in item or checkpoint in row:
        if (
            fmt != "directory_key"
            or checkpoint not in item
            or checkpoint not in row
            or canonical_json_sha256(item[checkpoint])
            != canonical_json_sha256(row[checkpoint])
        ):
            raise ValueError("checkpoint archive verification differs from inventory")
    field = "inherited_journal_marker_sha256"
    if (field in item) != (field in row) or item.get(field) != row.get(field):
        raise ValueError("inherited journal differs from inventory")
    match_history_pin(item, row)
    if fmt == NATIVE_RETURN_BUNDLE_FORMAT:
        match_native_return_bundle(item, row)
        return
    if fmt == RAFT_TRANSFER_FORMAT:
        match_raft_transfer(item, row)
        return
    if fmt == "raft_snapshot":
        match_raft_snapshot(item, row)
        return
    if fmt == "native_repository":
        wrappers = row["wrappers"]
        paths = string_set([w["path"] for w in wrappers])
        string_set([w["content_sha256"] for w in wrappers])
        if (
            row["manifest_sha256"] != item["sha256"]
            or "catalog.afe" not in paths
            or len(paths) < 2
        ):
            raise ValueError("incomplete native manifest evidence")
        for wrapper in wrappers:
            path = wrapper["path"]
            if (
                (path != "catalog.afe" and not re.fullmatch(r"shard-[0-9]+\.afe", path))
                or wrapper["role"]
                != ("catalog" if path == "catalog.afe" else "encrypted_shard")
                or not re.fullmatch("[0-9a-f]{64}", wrapper["content_sha256"])
                or not re.fullmatch("[0-9a-f]{32}", wrapper["stream_id"])
            ):
                raise ValueError("invalid native repository blob evidence")
        return
    if fmt in RAFT_ARTIFACT_FIELDS:
        fields = RAFT_ARTIFACT_FIELDS[fmt]
        if any(w.get("cipher") not in ARCHIVE_CIPHERS for w in row["wrappers"]):
            raise ValueError("invalid Raft wrapper cipher")
        if fmt == "raft_cohort_selection" and row.get("phase") not in (
            "selected",
            "fenced",
        ):
            raise ValueError("invalid retained selection phase")
    elif fmt in SEEDS:
        fields = ("generation",)
        if ("topology_sha256" in item) != ("topology_sha256" in row):
            raise ValueError("missing or unexpected standby topology binding")
        if "topology_sha256" in item:
            fields += ("size_bytes", "topology_sha256")
    elif fmt == LAKE_CACHE_FORMAT:
        fields = ("owner",)
    elif fmt in ARTIFACT_ROOTS:
        fields = ("namespace", "envelope_sha256")
        if fmt == "workflow_artifacts":
            fields += ("owner",)
    elif fmt == "directory_primary_checkpoint" and "manifest_sha256" in item:
        fields = ("manifest_sha256",)
    elif fmt == "directory_index_checkpoint":
        fields = ("envelope_sha256", "manifest_sha256", "lsm_scope", "index_name")
    elif fmt.startswith("directory_") and fmt not in (
        "directory_key",
        "directory_primary_checkpoint",
    ):
        _, _, identifiers = directory_artifact_identity(item)
        fields = ("envelope_sha256", *identifiers)
        for optional in ("lsm_scope", "index_name", "shard", "control_ref"):
            if (optional in item) != (optional in row):
                raise ValueError("unexpected or missing directory artifact qualifier")
        if "control_ref" in item:
            fields += ("control_ref",)
        if fmt == "directory_index_control":
            if ("authority_sha256" in item) != ("authority_sha256" in row) or item.get(
                "authority_sha256"
            ) != row.get("authority_sha256"):
                raise ValueError("posting authority differs from inventory")
            index_control_members(item, row)
        if fmt == "directory_index_wal":
            validated_index_wal_counts(row)
        if (
            fmt
            in (
                "directory_index_wal",
                "directory_index_control",
                "directory_index_artifact",
                "directory_source_control",
            )
            and item["sha256"] == EMPTY_SHA256
        ):
            raise ValueError("empty index artifact cannot prove recovery")
        if fmt == "directory_manifest_artifact" and (
            item["sha256"] == EMPTY_SHA256
            or not valid_manifest_frames(item, row.get("manifest_cipher_counts"))
        ):
            raise ValueError("invalid retained manifest frame evidence")
        if fmt == "directory_wal_segment" and "wal_cipher_counts" in row:
            counts = row["wal_cipher_counts"]
            nonempty = item["sha256"] != EMPTY_SHA256
            if not isinstance(counts, dict) or any(counts.values()) != nonempty:
                raise ValueError("WAL cipher counts disagree with content digest")
    else:
        return
    for field in fields:
        if type(row.get(field)) is not type(item[field]) or row[field] != item[field]:
            raise ValueError(f"retained {fmt} {field} differs from inventory")


def match_repository_coverage(
    inventory_dir, expected, copies, coverage, snapshot_paths=None
):
    """Recompute each covered repository's distinct retained objects."""
    manifests, blobs = {}, {}
    for item in expected:
        if item["format"] not in ("native_repository", "afe"):
            continue
        path = (inventory_dir / item["path"]).absolute()
        if item["format"] == "native_repository":
            # An entirely destroyed repository still has a root audit.
            members = manifests.setdefault(path, set())
            if item.get("disposition") != "destroyed":
                members.add(item["sha256"])
                blobs.setdefault(path, set()).update(
                    wrapper["content_sha256"]
                    for wrapper in copies[item["ref"]]["wrappers"]
                )
        elif (
            item.get("disposition") != "destroyed"
            and path.name == item["sha256"]
            and path.parent.parts[-2:] == ("blobs", "sha256")
        ):
            # Orphans only count at their exact content-addressed path.
            blobs.setdefault(path.parent.parent.parent, set()).add(path.name)
    if manifests.keys() != {Path(row["path"]) for row in coverage}:
        raise ValueError("native repository roots differ from inventory")
    bindings = []
    for row in coverage:
        root = Path(row["path"])
        if (
            row.keys() != {"path", "status", "manifest_count", "blob_count"}
            or type(row["manifest_count"]) is not int
            or type(row["blob_count"]) is not int
            or row["manifest_count"] != len(manifests[root])
            or row["blob_count"] != len(blobs.get(root, ()))
        ):
            raise ValueError("native repository coverage differs from inventory")
        if snapshot_paths is not None:
            snapshot_paths.register_repository(
                root, manifests[root], blobs.get(root, ())
            )
        # A second audit can observe the same counts after replacing one
        # generation, even under the same key. Bind both complete namespaces,
        # including orphaned blobs and a repository with no live manifest.
        for directory, names in (
            (root / "manifests", manifests[root]),
            (root / "blobs" / "sha256", blobs.get(root, ())),
        ):
            bindings.append(
                (
                    ("repository_walk", Path(os.path.abspath(directory))),
                    frozenset(names),
                )
            )
    return bindings


def match_local_inventory(
    raw,
    report,
    directory_paths=None,
    *,
    inventory_dir=None,
    snapshot_paths=None,
    directory_owners=None,
    raft_packages=None,
    rotation_members=None,
    retained_only_refs=None,
    retained_returns=None,
    require_voter_controls=False,
    verify_roots=None,
):
    copies = {row["ref"]: row for row in report["copies"]}
    donor_plans = {}
    expected = local_inventory(
        raw,
        base=inventory_dir or Path(),
        key_descriptors=require_voter_controls,
        retained_returns=donor_plans,
    )
    if donor_plans or retained_return.FIELD in report:
        if not donor_plans or sorted(donor_plans) != report.get(retained_return.FIELD):
            raise ValueError("retained donor approvals differ from inventory")
        if retained_returns is None:
            raise ValueError("retained donors require live Raft voter recovery")
    directory_claims = set()
    if copies.keys() != {item["ref"] for item in expected}:
        raise ValueError("local retention references differ from inventory")
    bindings = list(
        raft_transfer.match(expected, inventory_dir or Path(), report, snapshot_paths)
    )
    for digest, plan in donor_plans.items():
        bindings.append(source_binding(plan))
        bindings.append(
            receipt_binding(
                digest, plan["target_group"], plan["cut"], plan["receipts_sha256"]
            )
        )
    controls, members = [], []
    journal_files = {}
    for item in expected:
        row = copies[item["ref"]]
        destroyed = item.get("disposition") == "destroyed"
        if (
            row["format"] != item["format"]
            or row["expected_sha256"] != item["sha256"]
            or destroyed != (row["status"] == "destruction_confirmed")
            or any(
                row.get(field) != item.get(field)
                for field in (
                    "recovery_profile",
                    "transfer_recovery_profile",
                    "field_recovery_profile",
                    "primary_recovery_profile",
                    "catalog_recovery_profile",
                    "quepaxa_voter_generation",
                )
            )
        ):
            raise ValueError(
                "local copy identity or disposition differs from inventory"
            )
        if not destroyed:
            match_local_artifact(item, row)
            if item["format"] == "raft_snapshot":
                check_detached_raft_snapshot(
                    (inventory_dir or Path()) / item["path"], item
                )
        if inventory_dir is not None:
            bindings.extend(
                retained_path_bindings(
                    inventory_dir, item, row, report.get("inventory_sha256")
                )
            )
        # Live native repository members are registered from the complete
        # root audit below. A destroyed manifest still owns its absent path.
        if snapshot_paths is not None and (
            destroyed or item["format"] != "native_repository"
        ):
            snapshot_paths.register(inventory_dir, item, row)
        if destroyed:
            continue
        bindings.extend(history_bindings(item, row))
        if item["format"] == "directory_key":
            path = Path(os.path.abspath((inventory_dir or Path()) / item["path"]))
            # Replay the authenticated mount policy against the independent
            # physical inventory, including detached and retained generations.
            EnvelopeDependency.retained_directory_policy(
                row,
                path=path.parent,
                owner=item["owner"],
                required=require_voter_controls,
            )
            if inventory_dir is not None and path.name == "directory.key":
                # Overlapping inventories must agree on the whole recovery
                # point even when the operator is not remounting snapshots.
                bindings.append(
                    (("directory_mount", path), retained_copy_identity(row))
                )
                # A WAL's selector, snapshot and archive manifest also
                # occupy physical paths independently of the WAL key.
                for member, digest in quepaxa_siblings.control_files(path, row):
                    journal_files.setdefault(path, set()).add(member)
                    bindings.append((("retained_path", member), digest))
                if "quepaxa_history" in row:
                    manifest = path.parent.parent / HISTORY_MANIFEST
                    digest = row["quepaxa_history"]["manifest_sha256"]
                    bindings.append((("retained_path", manifest), digest))
            if retained_only_refs is not None and retained_only(item, path):
                retained_only_refs.add(item["ref"])
        if raft_packages is not None:
            raft_packages.register(inventory_dir, item)
        if item["format"] == "native_repository":
            bindings.append(policy_binding(match_trust(item, row)))
        if item["format"] in (
            "aflite",
            "afe",
            "managed_afe",
            NATIVE_PRIMARY_AFE_FORMAT,
        ) and not re.fullmatch("[0-9a-f]{32}", row["object_id"]):
            raise ValueError("invalid archive or Lite file identity")
        if directory_paths is not None and item["format"] == "directory_key":
            directory_paths[item["ref"]] = item["path"]
            if directory_owners is not None:
                directory_owners[item["ref"]] = item["owner"]
        if (
            item["format"]
            in (
                "directory_index_control",
                "directory_index_wal",
                "directory_index_artifact",
            )
            or "control_ref" in item
        ):
            controls.append(item)
            members.append(row.copy())
        if item["format"] in (
            "directory_primary_checkpoint",
            "directory_index_checkpoint",
        ):
            digest = row["envelope_sha256"]
            if not re.fullmatch("[0-9a-f]{64}", digest) or digest != item.get(
                "envelope_sha256", digest
            ):
                raise ValueError("invalid checkpoint envelope digest")
            # Both checkpoint formats hash the envelope into the cut. Two
            # mirrors cannot name different envelopes for the same digest.
            bindings.append(
                (
                    item["sha256"],
                    (
                        item["format"],
                        digest,
                        item.get("lsm_scope"),
                        item.get("index_name"),
                    ),
                )
            )
        if row["format"] == "managed_afe":
            actual = managed_table_inventory(
                {**row, "tables": [table["table"] for table in row["tables"]]}
            )
            if actual != managed_table_inventory(item):
                raise ValueError("managed table coverage differs from inventory")
        elif row["format"] == NATIVE_PRIMARY_AFE_FORMAT:
            groups = {primary["group_id"] for primary in row["native_primaries"]}
            if groups != native_primary_owner_groups(item["native_primary_owners"]):
                raise ValueError("native primary coverage differs from inventory")
            owners = {p["group_id"]: p["owner"] for p in item["native_primary_owners"]}
            native_archive_descriptors(row, owners=owners)
        elif row["format"] in RAFT_DIRECTORY_FORMATS:
            descriptor = item["descriptor"]
            if row["format"] == ORDINARY_STATE_FORMAT:
                descriptor = {"cohort": None, "scope": None, **descriptor}
            if row["descriptor"] != descriptor:
                raise ValueError("Raft generation differs from inventory")

        # Collapse repeated segment references without dropping distinct
        # claims about the same envelope or the history of its voter.
        directory_claims.update(directory_bindings(item, row))

    bindings.extend(directory_claims)
    if inventory_dir is not None:
        coverage_rows = report.get("directory_envelope_coverage", [])
        roots = [Path(row["path"]) for row in coverage_rows]
        bindings.extend(
            managed_generations.require_coverage(inventory_dir, expected, coverage_rows)
        )
        require_secondary_roots(expected, inventory_dir, roots)
        if require_voter_controls:
            require_voter_roots(expected, inventory_dir, roots)
        packages_by_wal = {} if raft_packages is not None else None
        scopes = directory_scope_members(roots, inventory_dir, expected)
        claims = quepaxa_siblings.walks(inventory_dir, expected, roots)
        groups = set()
        for root, coverage in zip(roots, coverage_rows, strict=True):
            if root in claims:
                digest, paths = claims[root]
                if coverage.get(quepaxa_siblings.FIELD) != digest:
                    raise ValueError("QuePaxa sibling coverage differs from inventory")
                # A group walk also observes incoming epochs before they
                # have a WAL. Only the audited images and selectors can
                # occupy reserved names, including on a detached disk.
                if root.parent not in groups:
                    groups.add(root.parent)
                    files = quepaxa_siblings.covered_files(paths, journal_files)
                    bindings.append((("quepaxa_walk", root.parent), files))
            elif quepaxa_siblings.FIELD in coverage:
                raise ValueError("unexpected QuePaxa sibling coverage")
            members_in_root = scopes[root]
            if coverage.get("restore_spools_sha256") != restore_spool_commitment(
                inventory_dir, members_in_root, copies
            ):
                raise ValueError("restore spool coverage differs from inventory")
            if require_voter_controls or "envelope_count" in coverage:
                # Reconcile observed walks even in inventory-only plans. A
                # count alone cannot distinguish two same-sized generations.
                envelopes = set()
                for item in members_in_root:
                    if item["format"] != "directory_key":
                        continue
                    path = Path(os.path.abspath(inventory_dir / item["path"]))
                    if (
                        path == root
                        or path.name != "directory.key"
                        or path in envelopes
                    ):
                        raise ValueError("invalid or duplicate directory envelope path")
                    envelopes.add(path)
                count = coverage.get("envelope_count")
                if type(count) is not int or count <= 0 or count != len(envelopes):
                    raise ValueError(
                        "directory envelope coverage differs from inventory"
                    )
                # The same root must have the same membership. Nested walks
                # may cover a subset, but must agree on every shared file.
                files = quepaxa_siblings.covered_files(envelopes, journal_files)
                files = files.union(
                    independent_raft_snapshots(inventory_dir, members_in_root)
                )
                bindings.append((("directory_walk", root), files))
            if require_voter_controls:
                for family in VOTER_CONTROL_FAMILIES:
                    refs = check_voter_controls(
                        inventory_dir, members_in_root, copies, family=family
                    )
                    if coverage.get(f"{family}_wal_refs", []) != refs:
                        raise ValueError(
                            f"{family} WAL coverage differs from inventory"
                        )
                    if refs and snapshot_paths is not None:
                        snapshot_paths.register_voter_wals(
                            inventory_dir, members_in_root, refs
                        )
            digest = secondary_commitment(root, inventory_dir, members_in_root, copies)
            if coverage.get("secondary_index_sha256") != digest:
                raise ValueError("secondary index coverage differs from inventory")
            voters, payloads = raft_snapshot_members(
                root,
                members_in_root,
                inventory_dir,
                by_wal=packages_by_wal,
                receipts=copies,
            )
            # Voter recovery enforces a stricter one-audit-per-WAL rule
            # through RaftSnapshotIndex.validate, including retained disks.
            if raft_packages is None:
                bindings.extend(raft_transfer.voter_bindings(voters, payloads))
            else:
                # The per-WAL index covers individual copies only. Retain
                # the namespace to reconcile separately inspected directories.
                bindings.extend(
                    (("raft_voter_snapshots", path), owner)
                    for path, owner in voters.items()
                )
            if snapshot_paths is not None:
                snapshot_paths.register_raft_snapshots(voters, payloads)
            # Older directory-only audits cannot attest even an empty
            # snapshot set for a protected ordinary voter.
            if (voters or payloads or "raft_snapshot_refs" in coverage) and string_set(
                coverage.get("raft_snapshot_refs")
            ) != {item["ref"] for item in payloads.values()}:
                raise ValueError("Raft snapshot coverage differs from inventory")
        if packages_by_wal:
            for wal, refs in packages_by_wal.items():
                raft_packages.by_wal[wal] = [copies[ref] for ref in sorted(refs)]
    if any(
        item["format"] == "native_repository" for item in expected
    ) and not report.get("repository_coverage"):
        raise ValueError("native retention requires complete repository coverage")
    if coverage := report.get("repository_coverage"):
        if inventory_dir is None:
            raise ValueError("missing native repository inventory location")
        bindings.extend(
            match_repository_coverage(
                inventory_dir, expected, copies, coverage, snapshot_paths
            )
        )
    # Replay control membership in inventory order. Never modify the supplied
    # evidence when the local auditor invalidates a control or a linked file.
    reconcile_index_control_members(controls, members, inventory_dir)
    if any(row["status"] == UNVERIFIED for row in members):
        raise ValueError("retained index control membership differs from inventory")
    if verify_roots is not None:
        # Reuse the reconciled replica and repository memberships. Do not
        # open an archive before its inventory and report agree.
        bindings.extend(verify_roots(expected, inventory_dir, report))
    if rotation_members is not None:
        rotation_members.extend(expected)
    if donor_plans:
        retained_returns.update(donor_plans)
    return bindings


def match_inventory(
    entry,
    report,
    raw,
    directory_paths=None,
    *,
    snapshot_paths=None,
    directory_owners=None,
    raft_packages=None,
    rotation_members=None,
    retained_only_refs=None,
    retained_returns=None,
    sources=None,
    archive_scan=None,
):
    """Replay each auditor's inventory parser after validating report uniqueness."""
    if hashlib.sha256(raw).hexdigest() != entry["inventory_sha256"]:
        raise ValueError("independent inventory digest differs from plan")
    mode, scope = entry["audit"], entry["scope"]
    if mode == LOCAL:
        if "raft_snapshot_transfer_scopes" in entry:
            # A separately approved plan must still reject an inventory and
            # report that both omitted every historical transfer dependency.
            observed = {
                row.get("transfer_scope")
                for row in report["copies"]
                if row["format"] in ("raft_snapshot", RAFT_TRANSFER_FORMAT)
                and row["status"] != "destruction_confirmed"
            }
            if observed != set(entry["raft_snapshot_transfer_scopes"]):
                raise ValueError("Raft transfer coverage differs from retirement plan")
        return match_local_inventory(
            raw,
            report,
            directory_paths,
            inventory_dir=entry["inventory"].parent,
            snapshot_paths=snapshot_paths,
            directory_owners=directory_owners,
            raft_packages=raft_packages,
            rotation_members=rotation_members,
            retained_only_refs=retained_only_refs,
            retained_returns=retained_returns,
            require_voter_controls=entry.get("key_dependency_version") == 1,
            verify_roots=partial(
                retained_roots.match,
                entry,
                sources=sources,
                archive_scan=archive_scan,
            ),
        )
    if mode == EBS:
        expected = ebs_retirement_inventory(raw, scope["account_id"], scope["region"])
        actual = tuple(
            {
                row[identity]: (
                    row["kms_key_arn"],
                    tuple(sorted(row["associated_kms_key_arns"])),
                )
                for row in report[name]
            }
            for name, identity in (
                ("volumes", "volume_id"),
                ("snapshots", "snapshot_id"),
            )
        )
    elif mode == VAULTS:
        expected = backup_vault_inventory(raw, scope["account_id"], scope["region"])
        actual = {
            vault["vault_arn"]: (
                vault["kms_key_arn"],
                vault["source_vault_arn"],
                {
                    point["recovery_point_arn"]: point["kms_key_arn"]
                    for point in vault["recovery_points"]
                },
            )
            for vault in report["vaults"]
        }
    elif mode == GCP_DISK:
        inventory = json.loads(raw, object_pairs_hook=unique_fields)
        expected = compute_inventory(inventory)
        if inventory["project"] != scope["project"]:
            raise ValueError("Compute Engine project differs from plan")
        actual = {row["resource"]: row["id"] for row in report["copies"]}
    elif mode == GCS:
        inventory = json.loads(raw, object_pairs_hook=unique_fields)
        expected = gcs_inventory(inventory)
        if any(inventory[field] != value for field, value in scope.items()):
            raise ValueError("GCS inventory scope differs from plan")
        actual = {gcs_identity(row) for row in report["copies"]}
    else:
        expected = s3_retirement_inventory(raw, SimpleNamespace(**scope))
        # S3 audits preserve the complete inventory row, including managed
        # table names and recovery profile, and add authenticated evidence.
        actual = {}
        for row in report["copies"]:
            identity = row["object_key"], row["version_id"]
            if identity not in expected or type(row["size_bytes"]) is not int:
                raise ValueError("unexpected S3 version evidence")
            if not re.fullmatch("[0-9a-f]{32}", row["object_id"]):
                raise ValueError("invalid S3 archive stream identity")
            actual[identity] = {field: row[field] for field in expected[identity]}
            for field in ("format", "ordinary_tables", "recovery_profile"):
                if field in row and field not in expected[identity]:
                    raise ValueError("unexpected S3 inventory metadata")
    if actual != expected:
        raise ValueError("retained resource evidence differs from inventory")


def match_tenant_backups(entry, report, sources, fleet, *, observations=pin_file):
    # Each standalone snapshot or snapshot plus increment is one recovery
    # unit. Keep both key uses and pin the receipt to the exact SDK report.
    refs = {copy["ref"] for copy in report["copies"]}
    pins = entry["tenant_backups"]
    count = tenant_backups.coverage(
        entry["tenant_backup_roots"], pins, sources, root_generation
    )
    for pin, components, identity in tenant_backups.verify_chains(
        pins, sources, observations=observations
    ):
        if pin["ref"] in refs:
            raise ValueError("tenant backup collides with local inventory")
        fleet.tenant_chains[pin["ref"]] = tenant_backups.restore_chain(
            components, identity
        )
        for component in components:
            binding = identity if component.role == "segment" else identity[:-1]
            # Tenant streams have their own framing. A digest reported as
            # a tenant base or segment cannot also identify a directory
            # envelope or portable archive in another retained inventory.
            fleet.envelope_bindings.append(
                (component.member, (tenant_backups.TENANT_SNAPSHOT, component, binding))
            )
        fleet.components(
            RetainedDependencies(tuple(components), True),
            digest=pin["sha256"],
            ref=pin["ref"],
            format=tenant_backups.TENANT_SNAPSHOT,
        )
    return count


def match_destruction_records(entry, report, sources, result, roster):
    """Replay the trusted receipt chain. The local auditor checks physical absence."""
    destroyed = [
        row for row in report["copies"] if row["status"] == "destruction_confirmed"
    ]
    if "destruction_records" not in entry:
        if destroyed:
            raise ValueError("missing independent destruction registry")
        return
    registry = entry["destruction_records"]
    digest = entry["destruction_records_sha256"]
    if digest != report.get("destruction_records_sha256"):
        raise ValueError("destruction registry digest differs from plan or report")
    records = roster.destruction_records(entry)
    receipts = {}
    for row in destroyed:
        # local_status validated receipt fields and timestamps. match_local_inventory
        # bound this row to the expected disposition, format, ref and content digest.
        record = records.get(row["ref"])
        if not isinstance(record, dict) or any(
            record.get(field) != row[reported]
            for field, reported in (
                ("format", "format"),
                ("sha256", "expected_sha256"),
                ("receipt", "destruction_receipt"),
                ("receipt_sha256", "destruction_receipt_sha256"),
                ("confirmed_at", "destruction_confirmed_at"),
            )
        ):
            raise ValueError("destruction record differs from retained copy evidence")
        # Use only receipt paths from the independently pinned registry. Batch
        # destruction can legitimately reference one receipt for many copies.
        path = registry.parent / record["receipt"]
        if path not in receipts:
            receipts[path] = digest_pinned(roster.observe_file(path, sources))
        if receipts[path] != record["receipt_sha256"]:
            raise ValueError("destruction receipt digest differs from registry")
    result["destruction_records_sha256"] = digest
    result["verified_destructions"] = len(destroyed)


def audited_directory_stores(entry, report, scan):
    """Only envelopes under audited roots can stand for live voter storage."""
    roots = {
        Path(row["path"]): row["envelope_count"]
        for row in report.get("directory_envelope_coverage", [])
    }
    members = {root: set() for root in roots}
    by_ref = {}
    for copy in report["copies"]:
        ref = copy["ref"]
        if ref not in scan.directory_paths:
            continue
        path = entry["inventory"].parent / scan.directory_paths[ref]
        if path.name != "directory.key" or ".." in path.parts:
            continue
        required = voter_walk_root(path.parent, scan.directory_owners[ref])
        for parent in path.parents:
            if parent in members:
                if path in members[parent]:
                    raise ValueError("duplicate voter directory path")
                members[parent].add(path)
                if required.is_relative_to(parent):
                    by_ref[ref] = copy
    for root, count in roots.items():
        if type(count) is not int or count <= 0 or count != len(members[root]):
            raise ValueError("voter directory coverage differs from inventory")
    return by_ref


def catalog_generation(member, scan, audited):
    """Resolve the enrollment at the audited WAL, then check the rotation receipt independently."""
    generations = []
    for ref in member["stores"]:
        if catalog_wal_owner(scan.directory_owners.get(ref)):
            row = audited[ref]
            if "quepaxa_generation" in row:
                generation = row["quepaxa_generation"]["voter_generation"]
            else:
                generation = row.get("quepaxa_voter_generation")
            generations.append(generation)
    if len(generations) != 1:
        raise ValueError("expected one live QuePaxa catalog WAL")
    (generation,) = generations
    rotation = scan.rotated_voters.get(voter_rotation.member_identity(member))
    if (
        isinstance(rotation, voter_rotation.RotatedMetadata)
        and rotation.voter_generation != generation
    ):
        raise ValueError("QuePaxa catalog generation differs from rotation")
    return generation or ""


def match_voter_recovery(
    recovery,
    raw,
    reports,
    targets,
    now,
    progress=False,
    record_steps=False,
    *,
    mounted_checkpoints=None,
    check_restart_inventory=None,
    volume_audits=None,
):
    """Join each operator observation to an independently audited live envelope."""
    if hashlib.sha256(raw).hexdigest() != recovery["sha256"]:
        raise ValueError("voter recovery digest differs from plan")
    document = json.loads(raw, object_pairs_hook=unique_fields)
    rolling = "rolling" in recovery
    fields = {"version", "voters", "final"} if rolling else {"version", "voters"}
    if (
        rolling
        and progress
        and isinstance(document, dict)
        and "pending_transitions" in document
    ):
        if (
            not isinstance(document["pending_transitions"], dict)
            or not document["pending_transitions"]
        ):
            raise ValueError("invalid pending membership transitions")
        fields.add("pending_transitions")
    if (
        not isinstance(document, dict)
        or document.keys() != fields
        or type(document["version"]) is not int
        or document["version"] != (2 if rolling else 1)
    ):
        raise ValueError("invalid voter recovery report")
    planned = voter_rows(recovery["roster"], observed=False)
    if progress and not rolling:
        raise ValueError("rotation progress requires a rolling plan")
    observed = (
        {}
        if progress and document["voters"] == []
        else voter_rows(document["voters"], observed=True, rolling=rolling)
    )
    if not observed.keys() <= planned.keys() or (
        not progress and planned.keys() != observed.keys()
    ):
        raise ValueError("voter recovery roster differs from plan")

    # Account for every directory envelope in the independent inventories.
    # The operator's observations cannot declare an omitted store historical.
    # Retained copies stay in the fleet-wide key dependency calculation.
    retained = recovery.get("retained_directories", {})
    if not isinstance(retained, dict):
        raise ValueError("invalid retained directory classification")
    remaining, indexes = {}, {}
    owners = LiveReplicaOwners()
    planned_by_scope = {}
    snapshot_locations = {}
    snapshot_pins = {}
    for member in planned.values():
        planned_by_scope.setdefault(member["scope_id"], []).append(member)
    for scope, (entry, report, scan) in reports.items():
        if entry["audit"] != LOCAL:
            continue
        if scan.snapshot_rotations:
            raft_rotation.require_live_roster(
                scan.snapshot_rotations,
                planned_by_scope.get(scope, ()),
                recovery.get("rolling"),
            )
            for rotation in scan.snapshot_rotations:
                snapshot_pins[scope, rotation["wal"]] = raft_rotation.restart_pin(
                    rotation
                )
        if scan.rotated_voters:
            voter_rotation.require_live_roster(
                scan.rotated_voters,
                planned_by_scope.get(scope, ()),
                rolling=recovery.get("rolling"),
            )
        owners.index_scope(
            scope,
            scan.directory_paths,
            entry["inventory"].parent,
            scan.directory_owners,
        )
        remaining[scope] = set(scan.directory_paths)
        if scan.retained_only_refs and not scan.retained_only_refs <= string_set(
            retained.get(scope, [])
        ):
            raise ValueError("managed handoff directories must be listed as retained")
        indexes[scope] = audited_directory_stores(entry, report, scan)
        for directory, refs in scan.raft_packages.locations.items():
            snapshot_locations.setdefault(directory, set()).update(
                (scope, ref) for ref in refs
            )
    # An additional audit must not silently expand the snapshot set under
    # another scope's WAL, including an offline disk with an empty set.
    for scope in indexes:
        entry, _, scan = reports[scope]
        scan.raft_packages.validate(
            scope, scan.directory_paths, entry["inventory"].parent, snapshot_locations
        )
    decoder_pins = {}
    voter_decoders = {}
    retained_count = 0
    for scope, refs in retained.items():
        selected = string_set(refs)
        if scope not in remaining or not selected or not selected <= remaining[scope]:
            raise ValueError("unexpected retained directory scope or reference")
        # A detached historical key can be inventoried by itself. A retained
        # consensus disk also needs its physical root walk, including Raft
        # snapshots next to the WAL, even if no voter will reopen that disk.
        scan = reports[scope][2]
        for ref in selected:
            path = reports[scope][0]["inventory"].parent / scan.directory_paths[ref]
            # Classify the same lexical mount as match_local_inventory.
            path = Path(os.path.abspath(path))
            # Older audits can omit key descriptors. A catalog journal or
            # projection still needs coverage, as does a WAL at a known
            # voter location even when its archived owner label is opaque.
            if ref not in indexes[scope] and (
                scan.directory_owners[ref].startswith(
                    (
                        "antfly/metadata-raft/",
                        "antfly/data-raft/wal/",
                        "quepaxa-wal/",
                        "quepaxa-metadata/",
                    )
                )
                or replica_wal_path(path.parent)
                or managed_wal_path(path.parent)
            ):
                raise ValueError("retained consensus store lacks directory coverage")
            match = re.fullmatch(
                r"table-db\.restore-source-([0-9a-f]{64})", path.parent.name
            )
            if match and ref in indexes[scope]:
                group = path.parent.parent
                pins = decoder_pins.setdefault(group, {})
                if match[1] in pins:
                    raise ValueError("duplicate retained restore decoder")
                pins[match[1]] = indexes[scope][ref]["expected_sha256"]
        remaining[scope] -= selected
        retained_count += len(selected)

    store_ids = set()
    audited_stores = {}
    consensus_nodes = {}
    raft_packages = {}
    retiring = RetirementTargets(targets)
    for identity, member in planned.items():
        row = observed.get(identity)
        scope = member["scope_id"]
        if scope not in reports or reports[scope][0]["audit"] != LOCAL:
            raise ValueError("missing audited local scope for voter")
        entry, report, scan = reports[scope]
        if row is not None and (
            row["scope_id"] != scope
            or row["rollout"] != member["rollout"]
            or row["inventory_sha256"] != entry["inventory_sha256"]
            or not timestamp(report["completed_at"])
            <= timestamp(row["recovered_at"])
            <= now
            or any(
                row[k] is not True
                for k in ("cold_reopen", "local_read", "quorum_healthy")
            )
            or row["stores"].keys() != member["stores"].keys()
        ):
            raise ValueError("incomplete or stale voter recovery")
        if row is not None and volume_audits:
            recovered = timestamp(row["recovered_at"])
            if any(
                volume_audits.get((scope, ref), recovered) > recovered
                for ref in member["stores"]
            ):
                raise ValueError("voter recovery predates its volume audit")
        # Even a pending voter must have an audited, successor-only store.
        used, unknown = retiring.application(member["stores"].values())
        if used or unknown:
            raise ValueError("missing, reused or mismatched voter store")
        stores = audited_stores[identity] = {}
        for ref, key in member["stores"].items():
            copy = indexes[scope].get(ref)
            if (
                copy is None
                or "quepaxa_history" in copy
                or ref not in remaining[scope]
                or copy["object_id"] in store_ids
                or key != copy["wrapping_key_id"]
            ):
                raise ValueError("missing, reused or mismatched voter store")
            directory = (entry["inventory"].parent / scan.directory_paths[ref]).parent
            if (
                rolling
                and live_table_root(directory)
                and directory.parent in decoder_pins
            ):
                # Decoder files are retained under the archived owner. Restart
                # pins their contents without mounting the retired archive key.
                voter_decoders[scope, ref] = decoder_pins[directory.parent]
            if rolling and (packages := scan.raft_packages.by_wal.get(ref)):
                # An outer-only audit cannot plan a restart.
                if not entry.get("raft_snapshot_transfer_scopes"):
                    raise ValueError(
                        "rolling Raft snapshots require pinned transfer scopes"
                    )
                raft_packages[scope, ref] = list(raft_snapshot_uses(packages))
            stores[ref] = {
                "store_id": copy["object_id"],
                "envelope_sha256": copy["expected_sha256"],
                "wrapping_key_id": key,
            }
            if row is not None and row["stores"][ref] != stores[ref]:
                raise ValueError("missing, reused or mismatched voter store")
            remaining[scope].remove(ref)
            store_ids.add(copy["object_id"])
        bound = owners.bind_member(
            member,
            scan.directory_paths,
            scan.directory_owners,
            entry["inventory"].parent,
        )
        if scan.receipts is not None:
            for ref, node in bound.items():
                consensus_nodes[scope, ref] = node
    if any(remaining.values()):
        raise ValueError(
            "directory envelope missing from voter roster or retained directories"
        )
    # Only the recovered roster asserts serving state. A stopped disk
    # collected during cutover can still hold its old WAL.
    for entry, _, scan in reports.values():
        if entry["audit"] == LOCAL:
            owners.check_quepaxa_history(scan.envelope_bindings)
    for scope, refs in retained.items():
        scan = reports[scope][2]
        for ref in refs:
            owners.check_retained_wal(scan.directory_owners[ref])
    result = {
        "status": PROGRESS if progress else "verified",
        "voter_count": len(planned),
        "retained_directory_count": retained_count,
        "store_count": len(store_ids),
    }
    if rolling:
        # Keep historical stores out of the live read roster. Each local
        # generation still needs a physical audit and a usable mounted key.
        history = {}
        for identity, refs in owners.history_refs.items():
            for source, ref in refs:
                copy = indexes[source].get(ref)
                if copy is None:
                    raise ValueError(
                        "retained voter generation lacks directory coverage"
                    )
                history.setdefault(identity, {})[source, ref] = copy
        if not isinstance(recovery["rolling"], dict):
            raise ValueError("incomplete rolling recovery coverage")
        data_owners = {}
        for (cluster, _), member in planned.items():
            pin = recovery["rolling"].get(cluster)
            if (
                not isinstance(pin, dict)
                or pin.get("membership_format") != PLACEMENT_FORMAT
            ):
                continue
            scope = member["scope_id"]
            for ref in member["stores"]:
                owner = reports[scope][2].directory_owners.get(ref, "")
                if (
                    isinstance(owner, str)
                    and owner.startswith("quepaxa-wal/")
                    and metadata_role(owner) is None
                ):
                    data_owners[scope, ref] = owner
        key_index = voter_key_index(
            recovery["rolling"],
            planned,
            indexes,
            data_owners=data_owners,
            data_floors=owners.quepaxa_recovery_floors,
            history=history,
            decoder_pins=voter_decoders,
            raft_packages=raft_packages,
            snapshot_pins=snapshot_pins,
        )
        catalog_generations = {}
        for cluster, voters in owners.quepaxa_catalogs.items():
            for voter in voters:
                member = planned[cluster, voter]
                scan = reports[member["scope_id"]][2]
                generation = catalog_generation(
                    member, scan, indexes[member["scope_id"]]
                )
                if catalog_generations.setdefault(cluster, generation) != generation:
                    raise ValueError("inconsistent QuePaxa catalog generations")
        # Retained images can take much longer to verify than the live
        # consensus checkpoint interval. Pin those files first, then
        # sample cursors, keeping both sets pinned through publication.
        if check_restart_inventory is not None:
            check_restart_inventory(key_index)
        result["rolling"] = check_rolling_recovery(
            recovery["rolling"],
            document["final"],
            planned,
            observed,
            reports,
            targets,
            now,
            audited_stores=audited_stores,
            raft_catalogs=owners.raft_catalogs,
            quepaxa_catalogs=owners.quepaxa_catalogs,
            catalog_generations=catalog_generations,
            key_index=key_index,
            pending_transitions=document.get("pending_transitions"),
            progress=progress,
            record_steps=record_steps,
            mounted_checkpoints=mounted_checkpoints,
        )
        owners.check_catalog_membership(recovery["rolling"])
        if (
            progress
            or record_steps
            or recovery.get("verify_restart_files")
            or any(scan.receipts is not None for _, _, scan in reports.values())
        ):
            result["rolling"]["voter_key_index"] = key_index
    retained_return.require_recovery(recovery, reports, planned, observed, owners)
    # Attach only after the complete roster and any rolling quorum checks
    # have passed. Historical directories are never live restart evidence.
    if not progress:
        for scope, (entry, report, scan) in reports.items():
            if scan.receipts is None or scope not in retained:
                continue
            refs = set(retained[scope])
            for copy in report["copies"]:
                if copy["ref"] in refs:
                    scan.receipts.retained(copy)
        for identity, receipt in observed.items():
            scan = reports[receipt["scope_id"]][2]
            index = scan.receipts
            if index is not None:
                final = document["final"][identity[0]] if rolling else None
                rotation = scan.rotated_voters.get(
                    voter_rotation.member_identity(planned[identity])
                )
                transition = receipt["restart"].get("transition") if rolling else None
                transition_sha256 = (
                    checkpoint_digest(transition) if transition is not None else None
                )
                for ref in receipt["stores"]:
                    index.voter(
                        ref,
                        receipt,
                        recovery["sha256"],
                        final,
                        node_id=consensus_nodes.get((receipt["scope_id"], ref)),
                        rotation_plan_sha256=rotation.plan_sha256
                        if rotation and ref in rotation.refs
                        else None,
                        snapshot_pin=snapshot_pins.get((receipt["scope_id"], ref)),
                        transition_sha256=transition_sha256,
                    )
    return result


class EvidenceAllowance:
    """Charge each file once before parsing any nested control documents.

    Checkpoint bodies, verifier archives and the executable are streamed.
    Other evidence may stay decoded through the final reconciliation.
    """

    def __init__(self, *, memory_bytes, max_bytes):
        self.remaining = max_bytes
        self.controls = min(memory_bytes // 12, max_bytes)

    def reserve(self, size, *, streamed=False):
        # The roster defers ordinary missing-file errors to individual
        # scopes. Resource exhaustion must stop the entire reconciliation.
        if size > self.remaining:
            raise VerificationError("retirement scan exceeds byte budget")
        if not streamed:
            if size > self.controls:
                raise VerificationError("retirement evidence exceeds memory budget")
            self.controls -= size
        self.remaining -= size

    def read_plan(self, pins):
        raw = read_bytes(pins, limit=self.controls)
        self.reserve(len(raw))
        return raw


class EvidenceRoster:
    """Hold initial file identities without retaining every report in memory."""

    def __init__(
        self,
        entries,
        recoveries,
        resume_from,
        *,
        antfly=None,
        allowance=None,
        check_budget=operation_control.check,
    ):
        self.files = {}
        self.allowance = allowance
        self.check_budget = check_budget
        for entry in entries:
            self.pin(entry["report"])
            if "inventory" in entry:
                self.pin(entry["inventory"])
            for receipt in entry.get("archive_recoveries", ()):
                self.pin(receipt["report"])
            if "recovery_transport" in entry:
                for field in ("plan", "evidence"):
                    self.pin(entry["recovery_transport"][field])
                for log in entry["recovery_transport"].get("cloudtrail", ()):
                    self.pin(log["path"])
            self.pin_supplements(entry)
        for recovery in recoveries.values():
            self.pin(recovery["path"])
            self.pin_supplements(recovery)
        if resume_from is not None:
            self.pin(resume_from.absolute())
        # Defer each error to its own scope so other scopes can still
        # report known dependencies.
        self.standby_error = None
        if standby := recoveries.get("standby_recovery"):
            try:
                pin_standby_inputs(
                    standby,
                    read_bytes(self.observations(standby["path"])),
                    antfly,
                    partial(self.pin, streamed=True),
                )
            except InterruptedError:
                raise
            except (OSError, ValueError) as error:
                self.standby_error = str(error)
        self.receipt_errors = {}
        for entry in entries:
            if "destruction_records" in entry:
                try:
                    self.pin_receipts(entry)
                except InterruptedError:
                    raise
                except (OSError, ValueError, KeyError, TypeError) as error:
                    self.receipt_errors[entry["id"]] = str(error)

    def pin_receipts(self, entry):
        # A registry can cover unrelated batches. Only follow receipt paths
        # selected by both the approved inventory and the approved registry.
        inventory = read_bytes(self.observations(entry["inventory"]))
        if hashlib.sha256(inventory).hexdigest() != entry["inventory_sha256"]:
            raise ValueError("inventory digest differs from plan")
        path = entry["destruction_records"]
        records = self.destruction_records(entry)
        for item in local_inventory(inventory):
            if item.get("disposition") == "destroyed":
                self.pin(path.parent / records[item["ref"]]["receipt"])

    def destruction_records(self, entry):
        records = read_verified_document(
            self.observations(entry["destruction_records"]),
            entry["destruction_records_sha256"],
            "destruction registry digest differs from plan",
        )
        if not isinstance(records, dict) or not records:
            raise ValueError("expected an object of destruction records")
        return records

    @staticmethod
    def supplements(scope):
        # These documents and payloads are read by specialized verifiers.
        # Pin only files named by the approved plan, never paths inferred
        # from as-yet unverified reports.
        if "destruction_records" in scope:
            yield scope["destruction_records"]
        if "replica_envelopes" in scope:
            yield scope["replica_envelopes"]
        for rotation in (
            *scope.get("voter_rotations", ()),
            *scope.get("raft_snapshot_rotations", ()),
        ):
            yield rotation["plan"]
            yield rotation["completion"]
        for directory in scope.get("managed_directories", ()):
            yield directory["receipt"]
        for container in scope.get("azure_retention", ()):
            yield container["inventory"]
            yield container["report"]
        for backup in scope.get("tenant_backups", ()):
            for field in ("inventory", "base", "segment"):
                if field in backup:
                    yield backup[field]
        for check in scope.get("native_copy_checks", ()):
            yield check["inventory"]
            yield check["report"]
            if "signed_repository" in check:
                yield check["signed_repository"]["stage"]
        for probe in native_probes(scope).values():
            yield Path(probe["report"])

    def pin_supplements(self, scope):
        for path in self.supplements(scope):
            self.pin(path)

    def pin(self, path, *, streamed=False):
        if path in self.files:
            return
        self.check_budget()
        try:
            self.files[path] = pin_file(path)
        except InterruptedError:
            raise
        except (OSError, ValueError) as error:
            # A missing document must stay missing for this run. Attribute the
            # error to its own scope so independent dependencies still surface.
            self.files[path] = str(error)
        else:
            if self.allowance is not None:
                self.allowance.reserve(self.files[path][0][1][2], streamed=streamed)

    def observations(self, path):
        pins = self.files[path]
        if isinstance(pins, str):
            raise ValueError(pins)
        return pins

    def observe_file(self, path, sources):
        pins = self.observations(path)
        if not current_generations(pins):
            raise ValueError("retirement inputs changed before verification")
        sources.extend(pins)
        return pins

    def observe_supplements(self, scope, sources):
        if "destruction_records" in scope and scope["id"] in self.receipt_errors:
            raise ValueError(self.receipt_errors[scope["id"]])
        observed = [
            pin
            for path in dict.fromkeys(self.supplements(scope))
            for pin in self.observations(path)
        ]
        if observed:
            if not current_generations(observed):
                raise ValueError("retirement inputs changed before verification")
            sources.extend(observed)

    def read(self, path, sources):
        pins = self.observations(path)
        raw = read_bytes(pins)
        sources.extend(pins)
        return raw


def read_restore_receipt(pin, audit, sources, now, roster=None):
    if roster is None:
        roster = EvidenceRoster([pin], {}, None)
    raw = roster.read(pin["report"], sources)
    if hashlib.sha256(raw).hexdigest() != pin["report_sha256"]:
        raise ValueError("restore report digest differs from plan")
    report = json.loads(raw, object_pairs_hook=unique_fields)
    error = "missing or stale successful archive restore"
    audit_interval(
        report,
        not_before=timestamp(audit["completed_at"]),
        not_after=now,
        error=error,
    )
    if report.get("status") != "verified" or report.get("incomplete_reasons", []) != []:
        raise ValueError(error)
    return report


def match_gcs_restore(pin, audit, copy, sources, now, roster=None):
    report = read_restore_receipt(pin, audit, sources, now, roster)
    if (
        report["audit"] != "gcs-restore"
        or report.get("environment", "gcs") != "gcs"
        or report["credential_source"] != "google_application_default"
        or any(
            report[k] != audit[k]
            for k in (
                "project_number",
                "bucket",
                "bucket_created_at",
                "bucket_metageneration",
            )
        )
        or not valid_bucket_revision(
            report["bucket_created_at"],
            report["bucket_metageneration"],
            completed_at=timestamp(audit["completed_at"]),
        )
        or report["object"] != copy["name"]
        or report["generation"] != copy["generation"]
        or report.get("restore_token") is not None
        or report["state"] != copy["state"]
        or ("deleted_at" in report) != (copy["state"] == "noncurrent")
        or ("deleted_at" in report) != ("deleted_at" in copy)
        or report.get("deleted_at") != copy.get("deleted_at")
        or report["metageneration"] != copy["metageneration"]
        or not GCS_NUMBER.fullmatch(report["metageneration"])
        or report["kms_key_name"] != copy["kms_key_name"]
        or not GCS_KMS_KEY.fullmatch(report["kms_key_name"])
    ):
        raise ValueError("GCS recovery differs from audited generation")
    return (*match_archive_payload(pin, report, copy), report)


def s3_recovery_role(report):
    """An assumed role stays fixed when the recovery job renews its session."""
    principal = report.get("recovery_principal")
    role = r"(arn:[^:]+:sts::[0-9]{12}:assumed-role/[^/]+)/[^/]+"
    if not isinstance(principal, str) or not (match := re.fullmatch(role, principal)):
        raise ValueError("invalid S3 recovery principal")
    return match[1]


def match_s3_restore(pin, audit, copy, sources, now, roster=None):
    """Compare the archive observed during recovery with the independent S3 audit."""
    report = read_restore_receipt(pin, audit, sources, now, roster)
    managed = "managed_checks_sha256" in pin
    fmt = "managed_afe" if managed else "afe"
    # The current default and the immutable version can legitimately differ.
    # Compare each observation to its own independently audited scope.
    try:
        bucket = s3_encryption(
            report["bucket_encryption"], report["bucket_key_enabled"]
        )
        version = s3_encryption(
            report["object_encryption"], report["object_bucket_key_enabled"]
        )
    except VerificationError as exc:
        raise ValueError("invalid S3 restore encryption evidence") from exc
    if (
        copy.get("format", "afe") != fmt
        or report["audit"] != ("s3-managed-restore" if managed else "s3-restore")
        or report.get("environment", "s3") != "s3"
        or any(
            report[k] != audit[k]
            for k in (
                "bucket",
                "bucket_owner",
                "bucket_key_arn",
                "region",
                "recovery_role_id",
            )
        )
        or report["object_key"] != copy["object_key"]
        or report["version"] != copy["version_id"]
        or report["object_key_arn"] != copy["kms_key_arn"]
        or bucket != (audit["bucket_encryption"], audit["bucket_key_enabled"])
        or version != (copy["object_encryption"], copy["object_bucket_key_enabled"])
        or type(report["verified_recovery_bytes"]) is not int
        or report["verified_recovery_bytes"] != copy["size_bytes"]
    ):
        raise ValueError("S3 restore differs from audited version or role")
    if s3_recovery_role(report) != s3_recovery_role(audit):
        raise ValueError("S3 recovery principal differs from audited role")
    expected = dict(pin, archive_size=copy["size_bytes"], archive_sha256=copy["sha256"])
    if managed:
        tables, ordinary = managed_table_inventory(copy)
        if pin["probe_count"] < len(tables):
            raise ValueError("missing S3 managed table probes")
        expected.update(tables=tables, ordinary_tables=ordinary)
    _, retained, lite = match_archive_payload(expected, report, copy)
    # Both observations must be complete. Reject different table generations,
    # wrapper identities or cipher requirements even for identical ciphertext.
    require_descriptors(copy)
    require_descriptors(retained)
    local_dependencies(retained, True)
    s3_dependencies(copy, True)
    if dict(archive_bindings(copy, fmt, local=False)) != dict(
        archive_bindings(retained, fmt, local=True)
    ):
        raise ValueError("S3 restored archive differs from audited dependencies")
    if lite is not None:
        EnvelopeDependency.read(lite, "aflite", required=True)
    return report


def match_archive_transport(entry, result, restores, roster, sources, now, bindings):
    # A missing or inconsistent route can block clearance, but must never
    # erase a provider or archive dependency already observed in this scope.
    verifier = (
        gcs_transport.verify if entry["audit"] == GCS else cloudtrail.verify_s3_recovery
    )
    try:
        result["recovery_transport"] = verifier(
            dict(
                entry["recovery_transport"],
                inventory_sha256=entry["inventory_sha256"],
                audit_sha256=result["report_sha256"],
            ),
            restores,
            partial(roster.observe_file, sources=sources),
            now,
            bindings,
        )
    except InterruptedError:
        raise
    except (OSError, ValueError, TypeError, KeyError, VerificationError) as error:
        result.update(status=UNVERIFIED, reason=str(error))


def match_s3_archives(
    entry, audit, scan, sources, result, now, *, roster=None, admit=None
):
    if roster is None and "recovery_transport" in entry:
        roster = EvidenceRoster([entry], {}, None)
    restores = []

    def verify(pin, copy):
        receipt = match_s3_restore(pin, audit, copy, sources, now, roster)
        if scan.receipts is not None:
            scan.receipts.verified_archive(pin, receipt)
        scan.envelope_bindings.extend(recovery_bindings(receipt))
        if "recovery_transport" in entry:
            restores.append(s3_transport.observation(receipt, pin["report_sha256"]))

    count, errors = reconcile_archive_restores(
        audit["copies"],
        entry["archive_recoveries"],
        provider="S3",
        identity=lambda row: (row["object_key"], row["version_id"]),
        verify=verify,
        admit=admit,
    )
    result["archive_recovery_count"] = count
    if errors:
        result.update(status=UNVERIFIED, reason=errors[0])
    elif "recovery_transport" in entry:
        if admit is not None:
            admit()
        match_archive_transport(
            entry, result, restores, roster, sources, now, scan.envelope_bindings
        )


def verify_lite_descriptors(entry, source, fmt, scan):
    # A detailed drill binds both the retained source and the recovered file.
    # An older unpinned plan may omit both descriptors, never just one.
    required = (
        "key_dependency_version" in entry
        or "key_dependency" in source
        or "key_dependency" in scan
    )
    EnvelopeDependency.read(source, fmt, required=required)
    EnvelopeDependency.read(scan, "aflite", required=required)


def match_gcs_archives(
    entry, audit, scan, sources, result, now, *, roster=None, admit=None
):
    # Never let a failed recovery erase known provider or archive dependencies.
    # Restoring a soft-deleted generation requires a distinct provider operation.
    if roster is None and "recovery_transport" in entry:
        roster = EvidenceRoster([entry], {}, None)
    required = [copy for copy in audit["copies"] if copy["state"] != "soft_deleted"]
    ciphers = set(entry["retiring_archive_ciphers"])
    dependencies = []
    restores = []

    def verify(pin, copy):
        archive, retained, lite, receipt = match_gcs_restore(
            pin, audit, copy, sources, now, roster
        )
        if lite is not None:
            verify_lite_descriptors(entry, archive, "afe", lite)
        components = local_components(retained, True)
        suites = components.ciphers
        for suite in sorted(suites.intersection(ciphers)):
            dependencies.append(
                {
                    "name": copy["name"],
                    "generation": copy["generation"],
                    "state": copy["state"],
                    "cipher": suite,
                }
            )
        scan.components(
            components,
            digest=archive["sha256"],
            name=copy["name"],
            generation=copy["generation"],
            state=copy["state"],
            format=retained["format"],
        )
        digest = archive["sha256"]
        if "media_request" in receipt:
            # One GCS media GET can support overlapping inventories of the
            # same restore, even if only one requires independent TLS evidence.
            object_transport.media_interval(receipt, now, require_request_id=True)
            request_id = receipt["media_request"]["request_id_sha256"]
            scan.envelope_bindings.append(
                (("gcs_media_request", request_id), pin["report_sha256"])
            )
        if scan.receipts is not None:
            scan.receipts.verified_archive(pin, receipt)
        scan.envelope_bindings.extend(
            archive_bindings(retained, retained["format"], local=True)
        )
        scan.envelope_bindings.append(
            (
                ("gcs_archive", audit["bucket"], *gcs_identity(copy)[:3]),
                (digest, archive["size_bytes"]),
            )
        )
        scan.envelope_bindings.extend(recovery_bindings(receipt))
        if "recovery_transport" in entry:
            restores.append(
                object_transport.observation(
                    receipt, pin["report_sha256"], "bucket", "object", "generation"
                )
            )
        if scan.fleet_ciphers:
            del scan.pending_generations[gcs_identity(copy)]

    count, errors = reconcile_archive_restores(
        required,
        entry["archive_recoveries"],
        provider="GCS",
        identity=lambda row: (row["name"], row["generation"]),
        verify=verify,
        admit=admit,
    )
    if len(required) != len(audit["copies"]):
        errors.insert(0, "soft-deleted GCS generation needs separate recovery")
    result["archive_recovery_count"] = count
    if ciphers:
        result["archive_cipher_dependencies"] = dependencies
        if dependencies:
            result["status"] = DEPENDENCY
    if errors:
        result.update(status=UNVERIFIED, reason=errors[0])
    elif "recovery_transport" in entry:
        if admit is not None:
            admit()
        match_archive_transport(
            entry, result, restores, roster, sources, now, scan.envelope_bindings
        )


def recovery_document(recovery, raw, *, versions=(1,)):
    if hashlib.sha256(raw).hexdigest() != recovery["sha256"]:
        raise ValueError("copy recovery digest differs from plan")
    document = json.loads(raw, object_pairs_hook=unique_fields)
    if (
        not isinstance(document, dict)
        or document.keys() != {"version", "recovery_identity", "copies"}
        or type(document["version"]) is not int
        or document["version"] not in versions
        or document["recovery_identity"] != recovery["recovery_identity"]
    ):
        raise ValueError("invalid copy recovery report or identity")
    return document["version"], evidence_rows(document["copies"])


def recovery_rows(recovery, raw):
    return recovery_document(recovery, raw)[1]


def match_snapshot_recovery(
    recovery, raw, reports, retained, now, *, volumes, generations=None
):
    """Join each restored snapshot or detached volume to its mounted copy's audit."""
    rows = recovery_rows(recovery, raw)
    if not isinstance(retained, dict):
        raise TypeError("invalid retained directories")
    required = snapshot_inventory(reports)
    required.update((identity, keys) for identity, (keys, _) in volumes.items())
    if not required or len(required) != len(rows):
        raise ValueError("snapshot recovery coverage differs from audited inventory")

    checks = BACKUP_RECOVERY_CHECKS
    fields = checks | {
        "scope_id",
        "inventory_sha256",
        "source",
        "restored_at",
        "recovered_at",
        "local_scope_id",
        "local_inventory_sha256",
    }
    used = set()
    restored_copies = {}
    envelope_count = 0
    for row in rows:
        entry, audit, _ = reports[row["scope_id"]]
        identity, keys = snapshot_observation(entry["audit"], row, fields)
        if (
            required.pop(identity, None) != keys
            or row["inventory_sha256"] != entry["inventory_sha256"]
            or any(row[check] is not True for check in checks)
        ):
            raise ValueError("missing, duplicate or inconsistent snapshot recovery")

        # Require a dedicated retained scope per restore. The normal local
        # audit contributes its inner key dependencies to the fleet decision.
        local = row["local_scope_id"]
        local_entry, local_audit, scan = reports[local]
        restored = timestamp(row["restored_at"])
        recovered = timestamp(row["recovered_at"])
        error = "missing, reused or stale restored directory audit"
        if (
            local in used
            or (identity in volumes and local != volumes[identity][1])
            or local_entry["audit"] != LOCAL
            or row["local_inventory_sha256"] != local_entry["inventory_sha256"]
            or not timestamp(audit["completed_at"]) <= restored <= recovered <= now
        ):
            raise ValueError(error)
        audit_interval(
            local_audit, not_before=restored, not_after=recovered, error=error
        )
        stores = audited_directory_stores(local_entry, local_audit, scan)
        if (
            not stores
            or stores.keys() != scan.directory_paths.keys()
            or stores.keys() != string_set(retained.get(local, []))
        ):
            raise ValueError("incomplete retained snapshot envelope coverage")
        # Detached disks retain dependencies but cannot vouch for an
        # immutable snapshot, including either side of a standby pair.
        if identity not in volumes:
            for provider_id in snapshot_identities(audit, row["source"]):
                restored_copies.setdefault(provider_id, []).append(
                    local_audit["copies"]
                )
        # Standby recovery needs this provenance even without manifest export.
        scan.restored_from = {
            "scope_id": row["scope_id"],
            "resource": row["source"],
            "snapshot_recovery_sha256": recovery["sha256"],
            "restored_at": row["restored_at"],
            "recovered_at": row["recovered_at"],
        }
        used.add(local)
        envelope_count += len(stores)

    for mounts in restored_copies.values():
        check_shared_contents(mounts)
    result = {
        "status": "verified",
        "copy_count": len(rows),
        "envelope_count": envelope_count,
    }
    check_local_mounts(
        reports, used, result, generations, recovery.get("verify_mounted_files")
    )
    return result


def check_local_mounts(reports, restored, result, generations, verify):
    def ownership(entry, scan):
        yield from scan.snapshot_paths.paths
        # A declared archive directory is itself a verified mount. The
        # last file can disappear without releasing the directory to a
        # different restored volume or snapshot.
        for path, approval in entry.get("retained_roots", {}).items():
            if approval["kind"] == "archives":
                yield Path(path)

    owners = check_mounts(
        (
            (scope, entry["scope"], ownership(entry, scan))
            for scope, (entry, _, scan) in reports.items()
            if entry["audit"] == LOCAL
        ),
        restored,
        absences={
            scope: scan.snapshot_paths.absences
            for scope, (entry, _, scan) in reports.items()
            if verify and entry["audit"] == LOCAL
        },
    )
    if not verify:
        return
    if not owners:
        raise ValueError("mounted verification requires a local inventory")
    inventory = SnapshotPaths()
    for entry, _, scan in reports.values():
        if entry["audit"] == LOCAL:
            inventory.include(scan.snapshot_paths)
    result["mounted_files"] = verify_mounted_files(
        owners,
        restored,
        inventory.envelopes,
        inventory=inventory,
        generations=generations,
    )
    for entry, _, scan in reports.values():
        if entry["audit"] == LOCAL:
            raft_rotation.check_mounts(scan.snapshot_rotations, generations.observed)
            voter_rotation.check_rotation_mounts(
                scan.rotated_voters, generations.observed
            )


def local_recovery_units(entry, report):
    """Use the same recovery units for drill selection and receipt matching."""
    # A tenant chain lives in the SDK inventory, outside the CLI copy list.
    # Its digest binds the base and any segment as one restore operation.
    for pin in entry.get("tenant_backups", ()):
        chain = {
            "format": tenant_backups.TENANT_SNAPSHOT,
            "ref": pin["ref"],
            "expected_sha256": pin["sha256"],
        }
        yield RecoveryReceiptIndex.recovery_kind(chain), chain
    for copy in report["copies"]:
        if copy["status"] == "destruction_confirmed":
            continue
        kind = RecoveryReceiptIndex.recovery_kind(copy)
        if kind is not None:
            yield kind, copy


def require_rolling_drills(reports, recoveries):
    """Derive mandatory evidence from audited copies, independent of plan version."""
    missing = set()
    if "snapshot_recovery" not in recoveries and any(snapshot_entries(reports)):
        missing.add("snapshot_recovery")
    for entry, report, _ in reports.values():
        if entry["audit"] == LOCAL:
            for check, _ in local_recovery_units(entry, report):
                if check not in recoveries:
                    missing.add(check)
        elif (
            entry["audit"] in (S3, GCS)
            and report["copies"]
            and "backup_recovery" not in recoveries
        ):
            missing.add("backup_recovery")
    if missing:
        raise ValueError("rolling inventory requires " + ", ".join(sorted(missing)))


def match_artifact_recovery(recovery, raw, reports, now):
    """Bind each cold-open verification to its own audited copy, even for mirrors."""
    rows = recovery_rows(recovery, raw)
    required = {}
    for scope_id, (entry, report, _) in reports.items():
        if entry["audit"] != LOCAL:
            continue
        for check, copy in local_recovery_units(entry, report):
            if check != "artifact_recovery":
                continue
            required[scope_id, copy["ref"]] = (
                entry["inventory_sha256"],
                timestamp(report["completed_at"]),
                {
                    "format": copy["format"],
                    "sha256": copy["expected_sha256"],
                    **descriptor_fields(copy),
                    **root_evidence(copy),
                },
            )
    if not required or len(rows) != len(required):
        raise ValueError("artifact recovery coverage differs from audited inventory")
    fields = {"scope_id", "ref", "inventory_sha256", "recovered_at", "verification"}
    for row in rows:
        if row.keys() != fields or not isinstance(row["verification"], dict):
            raise ValueError("invalid artifact recovery observation")
        expected = required.pop((row["scope_id"], row["ref"]), None)
        if expected is None:
            raise ValueError("unexpected or duplicate recovered artifact root")
        digest, completed, proof = expected
        verification = row["verification"]
        # Validate independently before comparison: JSON true equals 1 in Python.
        validate_root_evidence(verification)
        EnvelopeDependency.read(verification, proof["format"])
        if (
            row["inventory_sha256"] != digest
            or not completed <= timestamp(row["recovered_at"]) <= now
            or verification != proof
        ):
            raise ValueError("stale or mismatched artifact recovery")
        index = reports[row["scope_id"]][2].receipts
        if index is not None:
            index.artifact(row, recovery["sha256"])
    return {"status": "verified", "copy_count": len(rows)}


def cloud_archive_counts(entries, reports, results, *, rolling):
    """Count pinned cloud receipts separately from generic backup observations."""
    counts = {}
    for audit, field in ((S3, "s3_archive_count"), (GCS, "gcs_archive_count")):
        total = 0
        for entry in entries:
            if entry["audit"] != audit:
                continue
            scope = entry["id"]
            result = results[scope]
            count = result.get("archive_recovery_count", 0)
            provider = "S3" if audit == S3 else "GCS"
            if scope not in reports or result["status"] == UNVERIFIED:
                raise ValueError(f"incomplete {provider} archive recovery")
            copies = reports[scope][1]["copies"]
            if count != len(copies):
                if (
                    audit == GCS
                    and not rolling
                    and gcs_native.covered_by_signed_repositories(result, copies)
                ):
                    # Cold restore is checked separately against the linked
                    # local signed publication. Never count it as a direct
                    # restore of individual remote objects.
                    continue
                raise ValueError(f"incomplete {provider} archive recovery")
            total += count
        if total:
            counts[field] = total
    return counts


def match_backup_recovery(
    recovery,
    raw,
    reports,
    now,
    *,
    allow_empty=False,
    sources=None,
    rolling=False,
    provider_results=(),
    observations=pin_file,
):
    """Require a restore for every audited backup, even byte-identical copies."""
    managed_pins = local_probes(recovery, "managed_probes")
    tenant_pins = local_probes(recovery, "tenant_probes")
    lite_pins = local_probes(recovery, "lite_probes")
    versions = (
        (2,)
        if "report_version" in recovery
        or "native_primary_probes" in recovery
        or managed_pins
        or tenant_pins
        else (1, 2)
    )
    version, copies = recovery_document(recovery, raw, versions=versions)
    scans = {}
    native = native_probes(recovery)
    compared = match_signed_publications(native, provider_results)
    primary = native_primary_probes(recovery)
    reserved_envelopes = set()
    observed = sources if sources is not None else []
    # Derive the required set from the independently reconciled inventories.
    # A manifest represents the complete repository restore, not one blob.
    required = {}
    for scope_id, (entry, report, scan) in reports.items():
        if entry["audit"] != LOCAL:
            continue
        # A fresh drill must not claim a live or retained directory as
        # its destination. Use the same authenticated bindings as fleet
        # reconciliation, including envelopes referenced only by artifacts.
        if primary and scan is not None:
            reserved_envelopes.update(
                digest
                for digest, binding in scan.envelope_bindings
                if isinstance(digest, str) and binding[0] == "directory_key"
            )
        completed = timestamp(report["completed_at"])
        for check, copy in local_recovery_units(entry, report):
            if check != "backup_recovery":
                continue
            if rolling and version != 2:
                if copy["format"] == tenant_backups.TENANT_SNAPSHOT:
                    raise ValueError(
                        "rolling tenant recovery requires version 2 receipts"
                    )
                raise ValueError(
                    "rolling local backup recovery requires version 2 receipts"
                )
            # Index all sources before reading any restore observations.
            # A destination cannot reuse another retained copy's envelope.
            if version == 2 and copy["format"] == NATIVE_PRIMARY_AFE_FORMAT:
                reserved_envelopes.update(
                    member["envelope_sha256"] for member in copy["native_primaries"]
                )
            source = {"ref": copy["ref"]}
            digest = copy["expected_sha256"]
            # A provider comparison can finish after the local audit. Require
            # the native restore job to start after both, including mirrors.
            earliest = max(completed, compared.get((scope_id, copy["ref"]), completed))
            if entry.get("azure_retention") and copy["ref"] in scan.azure_downloads:
                downloads = scan.azure_downloads[copy["ref"]]
                if version != 2 or len(downloads) != 1:
                    raise ValueError(
                        "each Azure revision requires a distinct detailed restore"
                    )
                principal, downloaded = downloads[0]
                if principal != recovery["recovery_identity"]:
                    raise ValueError(
                        "Azure download principal differs from recovery identity"
                    )
                earliest = max(earliest, downloaded)
            required[scope_id, tuple(sorted(source.items()))] = (
                entry["inventory_sha256"],
                digest,
                earliest,
                copy,
            )
    if (
        not required
        and not copies
        and not native
        and not primary
        and not managed_pins
        and not tenant_pins
        and not lite_pins
        and allow_empty
    ):
        return {"status": "not_applicable", "copy_count": 0}
    if not required or len(copies) != len(required):
        raise ValueError("backup recovery coverage differs from audited inventory")
    checks = BACKUP_RECOVERY_CHECKS
    fields = checks | {
        "scope_id",
        "inventory_sha256",
        "source",
        "sha256",
        "recovered_at",
    }
    for row in copies:
        if not isinstance(row["source"], dict):
            raise ValueError("invalid backup recovery observation")
        identity = row["scope_id"], tuple(sorted(row["source"].items()))
        expected = required.pop(identity, None)
        if expected is None:
            raise ValueError("unexpected or duplicate recovered backup")
        inventory_digest, digest, completed, local = expected
        fmt = local["format"]
        manifest = local if fmt == "native_repository" else None
        expected_fields = fields
        bindings = ()
        tenant_summary = None
        primary_summary = None
        if manifest:
            expected_fields = fields | {"native_report_sha256"}
        elif fmt == tenant_backups.TENANT_SNAPSHOT:
            expected_fields = fields | {"tenant_restore"}
            tenant_summary = tenant_restore.verify_restore(
                row.get("tenant_restore"),
                reports[row["scope_id"]][2].tenant_chains[local["ref"]],
                tenant_pins.pop((row["scope_id"], local["ref"]), None),
            )
        elif fmt == NATIVE_PRIMARY_AFE_FORMAT:
            if version != 2:
                raise ValueError("native primary recovery requires version 2 receipts")
            expected_fields = fields | {"native_primary_restore"}
            proof = row.get("native_primary_restore")
            pin = primary.pop((row["scope_id"], local["ref"]), None)
            primary_summary = verify_primary_restore(
                proof,
                pin,
                (member["group_id"] for member in local["native_primaries"]),
                reserved_envelopes,
            )
            if local.get("row_count") != primary_summary["row_count"]:
                raise ValueError(
                    "native primary recovery count differs from archive inspection"
                )
            # Family-only references and possible project aliases cannot
            # establish that the replacement key differs from the source.
            destination = RetirementTargets([pin["destination_key"]])
            source_keys = (
                member["wrapping_key_id"] for member in local["native_primaries"]
            )
            used, unknown = destination.application(
                chain((local["wrapping_key_id"],), source_keys)
            )
            if used or unknown:
                raise ValueError(
                    "native primary recovery reused or could not distinguish source protection"
                )
        elif fmt == "managed_afe":
            if version != 2:
                raise ValueError("managed backup recovery requires version 2 receipts")
            expected_fields = fields | {"managed_restore"}
            pin = managed_pins.pop((row["scope_id"], local["ref"]), None)
            bindings = local_managed_bindings(row.get("managed_restore"), local, pin)
        elif fmt in ("afe", "aflite"):
            if version != 2:
                raise ValueError("Lite backup recovery requires version 2 receipts")
            expected_fields = fields | {"lite_scan", "lite_probe_sha256"}
            pin = lite_pins.pop((row["scope_id"], local["ref"]), None)
            if pin is None or row.get("lite_probe_sha256") != pin:
                raise ValueError("Lite restore differs from pinned canary")
            proof = row.get("lite_scan")
            scan_fields = {
                "file_id",
                "sha256",
                "documents",
                "cipher",
                "envelope_cipher",
                "wrapping_key_id",
            }
            if not isinstance(proof, dict) or proof.keys() not in (
                scan_fields,
                scan_fields | {"key_dependency"},
            ):
                raise ValueError("invalid local Lite recovery scan")
            if fmt == "aflite" and proof["sha256"] != digest:
                raise ValueError("snapshot recovery changed the retained file")
            verify_lite_descriptors(reports[row["scope_id"]][0], local, fmt, proof)
            bindings = lite_scan_bindings(proof, digest if fmt == "afe" else None)
        for key, value in bindings:
            if scans.setdefault(key, value) != value:
                raise ValueError("conflicting local recovery observations")
        if row.keys() != expected_fields:
            raise ValueError("invalid backup recovery observation")
        native_restore = None
        if manifest:
            native_restore = replay_native(
                native.pop((row["scope_id"], manifest["ref"]), None),
                row,
                manifest,
                completed,
                recovery["recovery_identity"],
                observed,
                observations=observations,
            )
        if (
            row["inventory_sha256"] != inventory_digest
            or row["sha256"] != digest
            or not completed <= timestamp(row["recovered_at"]) <= now
            or any(row[check] is not True for check in checks)
        ):
            raise ValueError("incomplete, stale or mismatched backup recovery")
        scan = reports[row["scope_id"]][2]
        if scan is not None and scan.receipts is not None:
            scan.receipts.backup(
                row["source"],
                digest,
                "backup_recovery",
                recovery["sha256"],
                row["recovered_at"],
                native_restore=native_restore,
                native_primary_restore=primary_summary,
                tenant_restore=tenant_summary,
                managed_restore=row.get("managed_restore"),
                lite_scan=row.get("lite_scan"),
            )
    if scans:
        # Recovery runs after fleet_status. Reconcile restored identities and
        # counts against all local mirrors and pinned provider observations
        # without treating an ephemeral destination as a retained key.
        for scope in reports.values():
            for key, value in retained_bindings(*scope):
                if key in scans and scans[key] != value:
                    raise ValueError("local recovery differs from retained evidence")
    if lite_pins or managed_pins or tenant_pins:
        raise ValueError("unexpected local recovery pins")
    if native or primary:
        raise ValueError("unexpected native recovery pins")
    if sources is None and not current_generations(observed):
        raise ValueError("native recovery evidence changed")
    return {"status": "verified", "copy_count": len(copies)}


def reconcile(
    plan_path,
    clock,
    *,
    dependency_manifest=False,
    rotation_progress=False,
    resume_from=None,
    antfly=None,
    checkpoint_out=None,
    retry_checkpoint=False,
    expect_plan_sha256=None,
    check_current=None,
    deadline=None,
    max_archive_bytes=None,
    retain_check=None,
):
    """Reconcile one cut. The operator callback raises if approval lapses.

    Check between audit and recovery jobs and at the publication barriers.
    A cancelled invocation cannot acknowledge a new checkpoint. Resume from
    the last acknowledged cut and revalidate any uncertain publication.
    A caller publishing its own receipt can retain the physical generation
    check through its final sync without retaining the decoded inventories.
    """
    # A lifecycle turn may be shorter than the approved evidence window.
    # Its monotonic deadline also bounds individual native verification calls.
    operation_control.check()
    allowance = None
    if budget := operation_control.current():
        deadline = budget.limit("deadline", deadline)
        allowance = EvidenceAllowance(
            memory_bytes=budget.memory_bytes, max_bytes=budget.max_bytes
        )
    if deadline is not None:
        remaining_seconds(deadline)
    if retry_checkpoint and checkpoint_out is None:
        raise ValueError("--retry-checkpoint requires --checkpoint-out")
    if checkpoint_out is not None and not rotation_progress:
        raise ValueError("--checkpoint-out requires --rotation-progress")
    plan_sources = pin_file(plan_path)
    raw = allowance.read_plan(plan_sources) if allowance else read_bytes(plan_sources)
    plan_digest = hashlib.sha256(raw).hexdigest()
    if expect_plan_sha256 is not None and plan_digest != expect_plan_sha256:
        raise ValueError("unapproved retirement plan")

    def require_plan():
        if not current_generations(plan_sources):
            raise ValueError("retirement plan changed during fleet reconciliation")

    def check_budget():
        operation_control.check_interrupted()
        if deadline is not None:
            remaining_seconds(deadline)

    def check_approval():
        check_budget()
        if check_current is not None:
            check_current()
        require_plan()
        check_budget()

    check_approval()
    entries, start, end, targets, fleet_ciphers, recoveries = read_plan(
        raw, plan_path.parent
    )
    verify_mounts = any(
        recovery.get("verify_mounted_files") for recovery in recoveries.values()
    )
    collect_mounts = "snapshot_recovery" in recoveries or verify_mounts
    if antfly is not None and "standby_recovery" not in recoveries:
        raise ValueError("--antfly requires a standby recovery inventory")
    if resume_from is not None and "rolling" not in recoveries.get(
        "voter_recovery", {}
    ):
        raise ValueError("resume-from requires a rolling plan")
    if rotation_progress and (
        dependency_manifest or "rolling" not in recoveries.get("voter_recovery", {})
    ):
        raise ValueError(
            "rotation progress requires a rolling plan without manifest export"
        )
    has_fleet = bool(targets or fleet_ciphers)
    if dependency_manifest and (
        not has_fleet or any("inventory" not in entry for entry in entries)
    ):
        raise ValueError(
            "dependency manifest requires a version 3 or newer fleet inventory"
        )
    approval_start = monotonic()
    now = clock()
    if not start <= now <= end:
        raise ValueError("retirement plan is outside its evidence window")

    def verification_time():
        nonlocal now
        current = clock()
        if current < now or current > end:
            raise ValueError(
                "retirement clock moved backwards or its evidence window expired"
            )
        now = current
        return current

    # All retained versions share one approval window. A wall-clock
    # jump may shorten it, but retrying a member cannot restart the budget.
    initial_limit = approval_start + (end - now).total_seconds()
    if deadline is not None:
        initial_limit = min(initial_limit, deadline)
    approval_until = None

    def admit_recovery():
        nonlocal approval_until
        check_approval()
        sampled = monotonic()
        remaining = (end - verification_time()).total_seconds()
        approval_until = min(
            initial_limit if approval_until is None else approval_until,
            sampled + remaining,
        )
        remaining_seconds(approval_until)
        return approval_until

    # Reconcile one evidence cut. In particular, a later scope cannot first
    # select a new generation while an earlier scope is being verified.
    roster = EvidenceRoster(
        entries,
        recoveries,
        resume_from,
        antfly=antfly,
        allowance=allowance,
        check_budget=check_budget,
    )
    if allowance is not None:
        max_archive_bytes = (
            allowance.remaining
            if max_archive_bytes is None
            else min(allowance.remaining, max_archive_bytes)
        )
    archive_scan = retained_roots.ArchiveScan(
        admit_recovery, verify_mounts, max_archive_bytes
    )
    results, reports, observed = {}, {}, {}
    index_archives = any("native_copy_checks" in entry for entry in entries)
    retiring = RetirementTargets(targets) if has_fleet else None

    def verify_scope(entry, *, local_audit_only=False):
        # Let cancellation propagate outside the per-scope error handler.
        check_approval()
        identity = entry["id"]
        result = {"id": identity, "audit": entry["audit"], "status": UNVERIFIED}
        results[identity] = result
        try:
            sources = []
            evidence = roster.read(entry["report"], sources)
            result["report_sha256"] = hashlib.sha256(evidence).hexdigest()
            if (
                "report_sha256" in entry
                and result["report_sha256"] != entry["report_sha256"]
            ):
                raise ValueError("audit digest differs from plan")
            report = json.loads(evidence, object_pairs_hook=unique_fields)
            fleet = (
                FleetEvidence(
                    retiring,
                    manifest=dependency_manifest,
                    index_archives=index_archives,
                    retiring_ciphers=entry["retiring_archive_ciphers"],
                    fleet_ciphers=fleet_ciphers,
                )
                if has_fleet
                else None
            )
            status = match_report(entry, report, start, end, verification_time(), fleet)
            if retained_return.FIELD in report and "voter_recovery" not in recoveries:
                raise ValueError("retained donors require live Raft voter recovery")
            if (
                "backup_recovery" in recoveries
                and "voter_recovery" not in recoveries
                and entry["audit"] == LOCAL
                and (
                    entry["scope"]["directory_envelope_roots"]
                    or any(
                        copy["format"] not in BACKUP_FORMATS
                        for copy in report["copies"]
                    )
                )
            ):
                raise ValueError(
                    "standalone backup recovery cannot qualify live stores"
                )
            if (
                entry["audit"] == LOCAL
                and "inventory" not in entry
                and any(
                    copy["format"] == "native_repository" for copy in report["copies"]
                )
            ):
                raise ValueError("native retirement requires a pinned inventory")
            if "inventory" in entry:
                replica_members = (
                    []
                    if entry.keys()
                    & {
                        "voter_rotations",
                        "replica_envelopes",
                        "raft_snapshot_rotations",
                    }
                    else None
                )
                bindings = match_inventory(
                    entry,
                    report,
                    roster.read(entry["inventory"], sources),
                    fleet.directory_paths
                    if fleet is not None and entry["audit"] == LOCAL
                    else None,
                    sources=sources,
                    archive_scan=archive_scan,
                    rotation_members=replica_members,
                    raft_packages=fleet.raft_packages
                    if "voter_recovery" in recoveries
                    else None,
                    snapshot_paths=fleet.snapshot_paths if collect_mounts else None,
                    directory_owners=fleet.directory_owners
                    if "voter_recovery" in recoveries
                    else None,
                    retained_only_refs=fleet.retained_only_refs
                    if fleet is not None and entry["audit"] == LOCAL
                    else None,
                    retained_returns=fleet.retained_returns
                    if "voter_recovery" in recoveries
                    else None,
                )
                if bindings:
                    fleet.envelope_bindings = bindings
                result["inventory_sha256"] = entry["inventory_sha256"]
                if entry["audit"] == LOCAL:
                    # The report and pinned inventory establish positive
                    # dependencies independently of supplemental receipts.
                    # Keep their generation checks live on every failure path.
                    # The scope stays unverified until all supplements pass.
                    reports[identity] = (entry, report, fleet)
                    observed[identity] = sources
                    if local_audit_only:
                        return
                    roster.observe_supplements(entry, sources)
                    match_destruction_records(entry, report, sources, result, roster)
                    if (
                        fleet.retained_only_refs
                        and entry.get("key_dependency_version") != 1
                    ):
                        raise ValueError(
                            "managed handoff requires native key descriptors"
                        )
                    if "replica_envelopes" in entry:
                        register = EnvelopeRegister(
                            roster.observations(entry["replica_envelopes"]),
                            entry["replica_envelopes_sha256"],
                        )
                        register.audit(
                            replica_members, entry, recoveries.get("voter_recovery")
                        )
                        result["replica_envelopes_sha256"] = entry[
                            "replica_envelopes_sha256"
                        ]
                    elif (
                        fleet.retained_only_refs and "voter_recovery" not in recoveries
                    ):
                        raise ValueError(
                            "managed handoff retirement requires a pinned replica "
                            "envelope register or verified voter recovery"
                        )
                    if "voter_rotations" in entry:
                        result["voter_rotations"], fleet.rotated_voters = (
                            voter_rotation.reconcile(
                                entry,
                                replica_members,
                                report,
                                lambda path: roster.read(path, sources),
                                bindings=fleet.rotation_bindings,
                            )
                        )
                    if "raft_snapshot_rotations" in entry:
                        fleet.snapshot_rotations = raft_rotation.reconcile(
                            entry,
                            replica_members,
                            report,
                            lambda pin, field: voter_rotation.rotation_document(
                                pin, field, lambda path: roster.read(path, sources)
                            ),
                            fleet.rotation_bindings.keyrings,
                        )
                        for rotation in fleet.snapshot_rotations:
                            store = rotation["store_id"]
                            owner = rotation["owner"]
                            if (
                                store in fleet.rotation_bindings.stores
                                or owner in fleet.rotation_bindings.raft_wals
                            ):
                                raise ValueError("duplicate rotated Raft WAL store")
                            fleet.rotation_bindings.stores.add(store)
                            fleet.rotation_bindings.raft_wals.add(owner)
                        result["raft_snapshot_rotations"] = fleet.snapshot_rotations
                    if replica_members is not None:
                        replica_members.clear()
                    if "managed_directories" in entry:
                        result["managed_generations"] = managed.reconcile(
                            entry["managed_directories"],
                            sources,
                            fleet,
                            entry["inventory"].parent,
                            report,
                            observations=roster.observations,
                        )
                    if "azure_retention" in entry:
                        result["azure_retention"] = azure_inventory.reconcile(
                            entry["azure_retention"],
                            fleet,
                            partial(roster.read, sources=sources),
                            start,
                            min(end, verification_time()),
                        )
                    if "tenant_backups" in entry:
                        roots = entry["tenant_backup_roots"]
                        result["tenant_backup_files"] = match_tenant_backups(
                            entry,
                            report,
                            sources,
                            fleet,
                            observations=roster.observations,
                        )
                        result["tenant_backup_root_count"] = len(roots)
                        result["tenant_backup_count"] = len(entry["tenant_backups"])
            result["status"] = status
            # Older inventory-only reports can omit the principal. A role
            # recreated under the same ARN has a new RoleId, so match both
            # directions across audits while allowing STS session renewal.
            if fleet and entry["audit"] == S3 and "recovery_principal" in report:
                try:
                    role = s3_recovery_role(report)
                except ValueError as error:
                    result.update(status=UNVERIFIED, reason=str(error))
                else:
                    role_id = report["recovery_role_id"]
                    fleet.envelope_bindings.extend(
                        [
                            (("s3_recovery_role", role_id), role),
                            (("s3_recovery_arn", role), role_id),
                        ]
                    )
            if "archive_recoveries" in entry:
                result["audit_status"] = report["status"]
                match = (
                    match_gcs_archives if entry["audit"] == GCS else match_s3_archives
                )
                match(
                    entry,
                    report,
                    fleet,
                    sources,
                    result,
                    verification_time(),
                    roster=roster,
                    admit=admit_recovery,
                )
            if "native_copy_checks" in entry:
                # A failed byte check blocks clearance but cannot erase a
                # provider key dependency already observed in this audit.
                try:
                    roster.observe_supplements(entry, sources)
                    result["native_copy_checks"] = gcs_native.match_copies(
                        entry["native_copy_checks"],
                        report,
                        fleet,
                        sources,
                        verification_time(),
                        observations=roster.observations,
                    )
                except InterruptedError:
                    raise
                except (OSError, ValueError, TypeError, KeyError) as error:
                    result.update(status=UNVERIFIED, reason=str(error))
            reports[identity] = (entry, report, fleet)
            observed[identity] = sources
        except InterruptedError:
            raise
        except (OSError, ValueError, TypeError, KeyError, VerificationError) as error:
            result.update(status=UNVERIFIED, reason=str(error))

    for entry in entries:
        verify_scope(entry)
    check_approval()
    for identity, sources in observed.items():
        try:
            if current_generations(sources):
                continue
        except InterruptedError:
            raise
        except OSError:
            pass
        entry = reports.pop(identity)[0]
        if entry["audit"] == LOCAL and "inventory" in entry:
            # Discard supplemental claims from the interrupted cut. Replay
            # only the original report and inventory so their independently
            # verified dependencies survive an unrelated receipt change.
            verify_scope(entry, local_audit_only=True)
        if {"archive_recoveries", "native_copy_checks"}.intersection(entry):
            # Replay only this cloud scope once against the original pins.
            # A withdrawn receipt cannot erase independent KMS observations
            # or other retained versions. A changed audit or inventory
            # invalidates them all. Never clear a scope after a race.
            verify_scope(entry)
            reason = "cloud audit, inventory or recovery report changed"
        elif "tenant_backup_roots" in entry:
            reason = "local evidence or tenant backup root changed"
        elif len(sources) > 2:
            reason = (
                "evidence report, inventory, destruction registry or receipt changed"
            )
        elif len(sources) == 2:
            reason = "evidence report or inventory changed"
        else:
            reason = "evidence report changed"
        results[identity].update(status=UNVERIFIED, reason=reason)

    # Restore-access views contain no independent copy. Require an audit of
    # their owning vault that checks every key selected in the view's scope.
    owned_vaults = {
        vault["vault_arn"]: set(entry["retiring_keys"])
        for entry, report, _ in reports.values()
        if entry["audit"] == VAULTS
        for vault in report["vaults"]
        if vault["source_vault_arn"] is None
    }
    for identity, (entry, report, _) in reports.items():
        if entry["audit"] != VAULTS:
            continue
        keys = set(entry["retiring_keys"])
        missing = {
            source
            for vault in report["vaults"]
            if (source := vault["source_vault_arn"]) is not None
            and not keys <= owned_vaults.get(source, set())
        }
        if missing:
            results[identity].update(
                status=UNVERIFIED,
                reason="missing source vault evidence",
                source_vaults=sorted(missing),
            )
    fleet_result = (
        fleet_status(targets, reports, results, fleet_ciphers) if has_fleet else None
    )
    recovery_sources = []
    checkpoint_sources = []
    mounted_checkpoints = None
    mounts = MountedGenerations()
    if resume_from is not None:
        previous = json.loads(
            roster.read(resume_from.absolute(), recovery_sources),
            object_pairs_hook=unique_fields,
        )
        if not isinstance(previous, dict):
            raise ValueError("invalid rolling checkpoint")

    def observe_standby(path):
        return roster.observe_file(path, recovery_sources)

    volumes = None
    for name, recovery in recoveries.items():
        check_approval()
        try:
            evidence = roster.read(recovery["path"], recovery_sources)
            roster.observe_supplements(recovery, recovery_sources)
            if name == "standby_recovery":
                if roster.standby_error is not None:
                    raise ValueError(roster.standby_error)
                if (
                    "snapshot_scopes" in recovery
                    and fleet_result["snapshot_recovery"]["status"] != "verified"
                ):
                    raise ValueError("missing verified snapshot recovery for standby")
                outcome = verify_standby(
                    recovery,
                    evidence,
                    antfly,
                    observe_standby,
                    admit=admit_recovery,
                    reports=reports,
                    mounts=mounts,
                )
            elif name in ("voter_recovery", "artifact_recovery"):
                if any(
                    entry["audit"] == LOCAL
                    and results[entry["id"]]["status"] == UNVERIFIED
                    for entry in entries
                ):
                    raise ValueError(
                        f"missing or inconsistent local audit for {name.replace('_', ' ')}"
                    )
                if name == "artifact_recovery":
                    outcome = match_artifact_recovery(
                        recovery, evidence, reports, verification_time()
                    )
                else:
                    if "rolling" in recovery:
                        require_rolling_drills(reports, recoveries)
                    live_volumes, volumes = match_volume_uses(reports, recovery)
                    if volumes and "snapshot_recovery" not in recoveries:
                        raise ValueError("retained volumes require snapshot_recovery")
                    check_inventory = None
                    if recovery.get("verify_restart_files"):

                        def verified_report(entry):
                            return reports[entry["id"]][1], roster.observations(
                                entry["report"]
                            )

                        files = RestartFiles(
                            plan_path.parent, entries, verified_report=verified_report
                        )
                        orders = {
                            cluster: pin["order"]
                            for cluster, pin in recovery["rolling"].items()
                        }

                        def check_inventory(index):
                            recovery_sources.extend(files.check_fleet(orders, index))

                        mounted_checkpoints = MountedCheckpoints(
                            partial(
                                files.data_checkpoints,
                                sources=recovery_sources,
                                cursor_sources=checkpoint_sources,
                            ),
                            previous if resume_from is not None else None,
                        )
                    outcome = match_voter_recovery(
                        recovery,
                        evidence,
                        reports,
                        targets,
                        verification_time(),
                        rotation_progress,
                        resume_from is not None,
                        mounted_checkpoints=mounted_checkpoints,
                        check_restart_inventory=check_inventory,
                        volume_audits=live_volumes,
                    )
            elif name == "snapshot_recovery":
                if volumes is None or any(
                    entry["audit"] in (LOCAL, EBS, VAULTS, GCP_DISK)
                    and results[entry["id"]]["status"] == UNVERIFIED
                    for entry in entries
                ):
                    raise ValueError(
                        "missing or inconsistent snapshot audit for recovery"
                    )
                outcome = match_snapshot_recovery(
                    recovery,
                    evidence,
                    reports,
                    recoveries["voter_recovery"].get("retained_directories", {}),
                    verification_time(),
                    volumes=volumes,
                    generations=mounts,
                )
            else:
                if any(
                    entry["audit"] in (LOCAL, S3)
                    and results[entry["id"]]["status"] == UNVERIFIED
                    for entry in entries
                ):
                    raise ValueError(
                        "missing or inconsistent backup audit for recovery"
                    )
                rolling = "rolling" in recoveries.get("voter_recovery", {})
                cloud = cloud_archive_counts(entries, reports, results, rolling=rolling)
                outcome = match_backup_recovery(
                    recovery,
                    evidence,
                    reports,
                    verification_time(),
                    provider_results=results.values(),
                    observations=roster.observations,
                    allow_empty="snapshot_recovery" in recoveries or bool(cloud),
                    sources=recovery_sources,
                    rolling=rolling,
                )
                if cloud:
                    outcome.update(cloud, status="verified")
            if name != "snapshot_recovery" and recovery.get("verify_mounted_files"):
                check_local_mounts(reports, set(), outcome, mounts, True)
            if dependency_manifest:
                for _, _, scan in reports.values():
                    scan.receipts.require_complete(name)
        except InterruptedError:
            # The operator can cancel during a single multi-file recovery.
            # Preserve that signal even when approval lapses only once.
            raise
        except (OSError, ValueError, TypeError, KeyError, VerificationError) as error:
            outcome = {"status": UNVERIFIED, "reason": str(error)}
            # Preserve known dependencies even when a recovery check fails.
            for row in (
                *fleet_result["keys"],
                *fleet_result.get("archive_ciphers", ()),
            ):
                row["status"] = UNVERIFIED
        fleet_result[name] = {**outcome, "sha256": recovery["sha256"]}
    statuses = {result["status"] for result in results.values()}
    # A version 3 dependency inventory can identify the successor, but
    # retirement of any predecessor also needs post-audit cold recovery.
    if "voter_recovery" not in recoveries and has_fleet:
        used, unknown = retiring.application(
            predecessor
            for _, _, scan in reports.values()
            for keys in (
                *(rotation.predecessors for rotation in scan.rotated_voters.values()),
                *(rotation["predecessors"] for rotation in scan.snapshot_rotations),
            )
            for predecessor in keys
        )
        if used or unknown:
            fleet_result["voter_recovery"] = {
                "status": UNVERIFIED,
                "reason": "retiring a rotated predecessor requires cold voter recovery",
            }
            statuses.add(UNVERIFIED)
            for row in (
                *fleet_result["keys"],
                *fleet_result.get("archive_ciphers", ()),
            ):
                row["status"] = UNVERIFIED
    if any(fleet_result[name]["status"] == UNVERIFIED for name in recoveries):
        statuses.add(UNVERIFIED)
    status = (
        UNVERIFIED
        if UNVERIFIED in statuses
        else DEPENDENCY
        if DEPENDENCY in statuses
        else CLEAR
    )
    manifest = None
    if dependency_manifest and status != UNVERIFIED:
        manifest = {
            "version": 1,
            "plan_sha256": plan_digest,
            "scopes": [
                {
                    "id": identity,
                    "audit": entry["audit"],
                    "inventory_sha256": results[identity]["inventory_sha256"],
                    "report_sha256": results[identity]["report_sha256"],
                    "resources": scan.resources,
                    **(
                        {
                            "recovery_transport_sha256": canonical_json_sha256(
                                results[identity]["recovery_transport"]
                            )
                        }
                        if "recovery_transport" in results[identity]
                        else {}
                    ),
                    **(
                        {"azure_retention": results[identity]["azure_retention"]}
                        if "azure_retention" in entry
                        else {}
                    ),
                    **(
                        {"replica_envelopes_sha256": entry["replica_envelopes_sha256"]}
                        if "replica_envelopes" in entry
                        else {}
                    ),
                    **(
                        {"raft_snapshot_rotations": scan.snapshot_rotations}
                        if scan.snapshot_rotations
                        else {}
                    ),
                    **(
                        {"voter_rotations": results[identity]["voter_rotations"]}
                        if "voter_rotations" in entry
                        else {}
                    ),
                    **(
                        {"restored_from": scan.restored_from}
                        if scan.restored_from
                        else {}
                    ),
                    "provider_only": entry["audit"] in (EBS, VAULTS, GCP_DISK)
                    or (entry["audit"] == GCS and "archive_recoveries" not in entry),
                }
                for identity, (entry, _, scan) in reports.items()
            ],
        }
        if "volume_uses" in recoveries.get("voter_recovery", {}):
            manifest["volume_uses"] = recoveries["voter_recovery"]["volume_uses"]
        if "snapshot_scopes" in recoveries.get("standby_recovery", {}):
            manifest["standby_copies"] = fleet_result["standby_recovery"]["copies"]
        manifest["key_index"] = key_reference_index(manifest["scopes"])
        if "rolling" in recoveries.get("voter_recovery", {}):
            rolling = fleet_result["voter_recovery"]["rolling"]
            # The resume check consumes this same independently rebuilt index.
            manifest["voter_key_index"] = rolling["voter_key_index"]
            if resume_from is None:
                del rolling["voter_key_index"]
        if fleet_ciphers:
            manifest["archive_cipher_index"] = archive_cipher_index(manifest["scopes"])

    # Keep only mount metadata, not decoded evidence, in the delayed check.
    # The control roster alone cannot detect a new archive member, changed
    # restart cursor or remounted checkpoint after reconciliation returns.
    inputs = [source for key in reports for source in observed[key]] + recovery_sources
    mounted = (
        mounts
        if any("mounted_files" in fleet_result[name] for name in recoveries)
        else None
    )
    cursor_error = "QuePaxa application checkpoint changed during fleet reconciliation"

    def check_generations():
        if mounted is not None:
            mounted.check()
        if not current_generations(inputs):
            raise ValueError("retirement evidence changed during fleet reconciliation")
        return not checkpoint_sources or current_generations(checkpoint_sources)

    def recheck_destroyed_copies():
        # A detached copy may have no surviving parent to pin. Its name can
        # return while the fleet walk, lease or plan checks are in progress.
        # Check the absent names again at the decision and publication cuts.
        if mounted is not None and mounted.absences:
            mounted.check_absences()
            check_budget()

    def check_publication():
        check_budget()
        if not check_generations():
            raise ValueError(cursor_error)
        require_plan()
        recheck_destroyed_copies()
        remaining_seconds(
            approval_until if approval_until is not None else initial_limit
        )
        check_budget()

    def check_evidence(*, failures=None):
        cursors_current = check_generations()
        check_approval()
        if check_current is not None:
            # Lease renewal can block or refresh a mounted generation.
            # Preserve a cursor race observed on either side of the callback.
            cursors_current = check_generations() and cursors_current
            require_plan()
        recheck_destroyed_copies()
        verified_at = verification_time()
        for result in results.values():
            if "recovery_transport" in result and result["status"] != UNVERIFIED:
                object_transport.check_freshness(
                    result["recovery_transport"], verified_at
                )
        if approval_until is not None and monotonic() >= approval_until:
            raise ValueError("retirement evidence window expired")
        if not cursors_current:
            if failures is None:
                raise ValueError(cursor_error)
            # A cursor race alone permits fresh sampling. Never hide a failed
            # audit or recovery behind that retryable classification.
            failures.append({"check": "voter_recovery", "reason": cursor_error})

    if rotation_progress or resume_from is not None:
        # Never expose a clearance (even per key) from partial restart evidence.
        # A retained dependency may persist until after the live rollout.
        if status == UNVERIFIED:
            failures = [
                {"check": name, "reason": row.get("reason", UNVERIFIED)}
                for name, row in [
                    *results.items(),
                    *((name, fleet_result[name]) for name in recoveries),
                ]
                if row["status"] == UNVERIFIED
            ]
            check_evidence(failures=failures)
            return {
                "status": UNVERIFIED,
                "plan_sha256": plan_digest,
                "failures": failures,
            }
        voters = fleet_result["voter_recovery"]
        progress = {
            "status": PROGRESS,
            "version": 3,
            "retirement_blockers": rotation_blockers(fleet_result["keys"], reports),
            "voter_key_index": voters["rolling"].pop("voter_key_index"),
            "rotation_sha256": rotation_digest(json.loads(raw), results),
            "plan_sha256": plan_digest,
            "report_sha256": voters["sha256"],
            "clusters": voters["rolling"].pop("steps"),
            "retained_dependency": status == DEPENDENCY,
        }
        if resume_from is not None and mounted_checkpoints is not None:
            previous = mounted_checkpoints.receipt_history()
        if rotation_progress:
            if resume_from is not None:
                require_continuation(previous, progress, recoveries["voter_recovery"])
            if mounted_checkpoints is not None:
                mounted_checkpoints.attach(progress)
            check_evidence()
            if checkpoint_out is not None:
                publish_checkpoint(
                    checkpoint_out,
                    progress,
                    retry=retry_checkpoint,
                    resume_from=resume_from,
                    check_current=check_evidence,
                )
            if retain_check is not None:
                retain_check(check_publication)
            return progress
        # The ordinary verifier already required the entire roster and final
        # reads. Demand the exact completed checkpoint for this approval.
        if checkpoint_digest(previous) != checkpoint_digest(progress):
            raise ValueError(
                "final verification requires the matching completed checkpoint"
            )
    check_evidence()
    if retain_check is not None and status != UNVERIFIED:
        retain_check(check_publication)
    return {
        "status": status,
        "plan_sha256": plan_digest,
        "scopes": list(results.values()),
        **({"fleet": fleet_result} if fleet_result else {}),
        **({"dependency_manifest": manifest} if manifest else {}),
    }
