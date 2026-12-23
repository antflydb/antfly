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

"""Check whether a retiring wrapping key is still required by any copy in a retention inventory."""

from __future__ import annotations

import argparse
import hashlib
import json
import os
import re
import stat
import subprocess
import sys
import tempfile
import time
from datetime import datetime, timezone
from pathlib import Path

from recovery.archives import (
    repository_member_digest,
    retained_archive_bindings,
    PLAIN_AFE_PAYLOADS,
    managed_table_inventory,
    validate_archive_metadata,
)
from recovery.evidence import canonical_json_sha256 as recovery_json_sha256
from recovery.evidence import (
    audit_timestamp,
    enrollment_envelopes,
    inherited_journal_marker,
    pin_inventory_file,
    file_generation,
    unique_fields,
)
from recovery.generations import (
    MAX_ROOT_FILES as MAX_ROOT_FILES,
    RootGeneration as RootGeneration,
    current_generations,
    path_absent,
    recovery_generation,
    root_generation,
    scratch_environment,
)
from recovery.index_controls import (
    CONTROL_SEGMENT_KINDS,
    INDEX_DIRECTORIES,
    VECTOR_SUFFIXES,
    SecondaryInventory,
    directory_scope_members,
    secondary_commitment,
    secondary_envelopes,
    posting_authority,
    validate_authority_pin,
    require_secondary_roots,
    wal_member_path,
    VectorInventory,
    native_member,
    SOURCE_CONTROL_NAMES,
    index_control_members,
    valid_checksum,
    validated_index_wal_counts,
)
from recovery.retirement_targets import RetirementTargets
from recovery.snapshots import MOUNTED_TREES
from recovery.key_dependency import (
    PARTIAL_CIPHER_FORMATS,
    RetainedDependencies,
    archive_ciphers,
    MANAGED_CIPHERS,
    PRIMARY_CIPHERS,
    managed_suites,
    raft_wrapper_cipher_fields,
    raft_wrapper_suites,
    validate_wrapper_layers,
    checkpoint_run_ids,
    valid_cipher_count,
    source_artifact_cipher,
    valid_source_pin,
    ARCHIVE_CIPHERS,
    RAFT_SNAPSHOT_OWNER,
    RUN_CIPHERS,
    RAFT_TRANSFER_FIELDS,
    valid_transfer_scope,
    raft_transfer_roles,
    raft_transfer_ciphers,
    transfer_descriptors,
    quepaxa_transfer,
    BACKUP_FORMATS,
    BACKUP_RECOVERY_CHECKS as BACKUP_RECOVERY_CHECKS,
    NATIVE_PRIMARY_AFE_FORMAT,
    RAFT_COHORT_COMPONENTS,
    cohort_descriptors,
    physical_descriptors,
    physical_wrapper_locations,
    evidence_rows,
    RAFT_COHORT_ROLES as RAFT_COHORT_ROLES,
    RAFT_CAPTURE_FILES,
    RAFT_RETENTION_ARTIFACTS,
    PHYSICAL_FORMAT,
    ORDINARY_STATE_FORMAT,
    ORDINARY_STATE_TREES,
    RAFT_DIRECTORY_FORMATS,
    MANAGED_PRIMARY_FORMAT,
    EnvelopeDependency,
    KeyDependency,
    descriptor_fields,
    require_descriptors,
    RETAINED_FORMATS,
    native_archive_descriptors,
    repository_descriptors,
    managed_descriptors,
)


MAX_REPOSITORY_MANIFEST_BYTES = 64 * 1024 * 1024
RETIREMENT_CIPHERS = ARCHIVE_CIPHERS
PROJECTION_CIPHERS = {
    "aes256_gcm_artifacts": "aes256-gcm",
}
WAL_CIPHERS = {
    "aes256_gcm_records": "aes256-gcm",
}
MANIFEST_CIPHERS = {
    "aes256_gcm_frames": "aes256-gcm",
}
MANIFEST_KINDS = ("journal", "checkpoint", "descriptor", "next", "sealed")
INDEX_ARTIFACT_KINDS = (
    "text_segment",
    "leann_graph",
    "exact_vector_block",
    "source_vector_block",
    "hbc_posting_segment",
    "lsm_run",
)
INDEX_LSM_SCOPES = (
    "text_catalog",
    "text_wal",
    "sparse",
    "hbc_compatibility",
    "graph_forward",
    "graph_reverse",
    "change_journal",
)
RAFT_COHORT_IDS = ("group", "term", "index", "donor")
RAFT_DIRECTORY_SCANS = {
    "wal_ciphers": "--audit-wal-ciphers",
    "manifest_ciphers": "--audit-manifest-ciphers",
    "run_ciphers": "--audit-run-ciphers",
}

LAKE_CACHE_FORMAT = "lake_cache_key"
LAKE_CACHE_EVIDENCE = (
    "scope",
    "revision",
    "owner",
    "wrapping_key_id",
    "envelope_cipher",
    "payload_cipher",
    "recovery",
)
ARTIFACT_ROOTS = {
    "artifact_root": ("verify-artifacts", "artifact_keyring"),
    "pgwire_spool": ("verify-pgwire-spool", "spool_keyring"),
}
ROOT_EVIDENCE = (
    "namespace",
    "data_key_id",
    "envelope_sha256",
    "wrapping_key_id",
    "envelope_cipher",
    "verified_object_count",
    "object_cipher_counts",
    "file_count",
    "logical_bytes",
    "physical_bytes",
)


def native_primary_owner_groups(shards):
    if not isinstance(shards, list) or not shards:
        raise ValueError("native primary archive requires owner bindings")
    groups = set()
    for shard in shards:
        if (
            not isinstance(shard, dict)
            or shard.keys() != {"group_id", "owner"}
            or type(shard["group_id"]) is not int
            or not 0 < shard["group_id"] < 2**64
            or shard["group_id"] in groups
            or not isinstance(shard["owner"], str)
            or not shard["owner"]
            or "\x00" in shard["owner"]
        ):
            raise ValueError("invalid native primary owner binding")
        groups.add(shard["group_id"])
    return groups


def require_history_pin(copy):
    """A retained QuePaxa WAL must be replayed at its independently approved cut."""
    pin = copy.get("quepaxa_history")
    path = Path(copy["path"])
    if (
        not isinstance(pin, dict)
        or pin.keys()
        != {"manifest_sha256", "ready", "node", "voters", "compacted"}
        | (
            {"transfer_scope", "snapshot_index"}
            if pin.get("compacted") or "snapshot_index" in pin
            else set()
        )
        or not isinstance(pin["manifest_sha256"], str)
        or not re.fullmatch("[0-9a-f]{64}", pin["manifest_sha256"])
        or path.parts[-2:] != ("wal", "directory.key")
        or ".." in path.parts
        or type(pin["voters"]) is not int
        or pin["voters"] not in (3, 5)
        or type(pin["compacted"]) is not bool
    ):
        raise ValueError("invalid QuePaxa history pin")
    ready = pin["ready"]
    if (
        not isinstance(ready, dict)
        or ready.keys() != {"group", "predecessor_epoch", "plan_digest", "cut"}
        or not isinstance(ready["cut"], dict)
        or ready["cut"].keys() != {"index", "hash"}
    ):
        raise ValueError("invalid QuePaxa ready cut")
    for value in (
        ready["group"],
        ready["predecessor_epoch"],
        ready["cut"]["index"],
        pin["node"],
    ):
        if type(value) is not int or not 0 < value < 2**64:
            raise ValueError("invalid QuePaxa history identity")
    if "snapshot_index" in pin and (
        not valid_transfer_scope(pin["transfer_scope"])
        or type(pin["snapshot_index"]) is not int
        or not 0 < pin["snapshot_index"] <= ready["cut"]["index"]
    ):
        raise ValueError("invalid QuePaxa transfer pin")
    for digest in (ready["plan_digest"], ready["cut"]["hash"]):
        if (
            not isinstance(digest, list)
            or len(digest) != 32
            or any(type(v) is not int or not 0 <= v <= 255 for v in digest)
            or not any(digest)
        ):
            raise ValueError("invalid QuePaxa history digest")
    # Match replica_wal.directoryOwner exactly. Fleet reconciliation uses
    # the catalog incarnation and application even for separately rewrapped WALs.
    owner = copy["owner"].split("/")
    if (
        len(owner) != 6
        or owner[0] != "quepaxa-history-archive"
        or not re.fullmatch("[0-9a-f]{64}", owner[1])
        or not re.fullmatch("[1-9][0-9]{0,19}", owner[2])
        or int(owner[2]) >= 2**64
        or owner[3:]
        != [
            str(ready["group"]),
            str(ready["predecessor_epoch"]),
            str(pin["node"]),
        ]
    ):
        raise ValueError("QuePaxa history pin differs from directory owner")


def match_history_pin(copy, row):
    # JSON comparisons preserve the difference between booleans and integer IDs.
    if "quepaxa_history" in copy or "quepaxa_history" in row:
        if "quepaxa_history" not in copy or json.dumps(
            copy["quepaxa_history"], sort_keys=True
        ) != json.dumps(row.get("quepaxa_history"), sort_keys=True):
            raise ValueError("QuePaxa history replay differs from inventory")


def valid_lsm_scope(copy):
    scope = copy["lsm_scope"]
    name = copy.get("index_name")
    return (
        copy["format"]
        in (
            "directory_wal_segment",
            "directory_manifest_artifact",
            "directory_index_artifact",
            "directory_index_checkpoint",
        )
        and (
            copy["format"] != "directory_index_artifact"
            or copy.get("kind") == "lsm_run"
        )
        and scope in INDEX_LSM_SCOPES
        and isinstance(name, str)
        and bool(name)
        and (scope != "change_journal" or name == "change_journal")
    )


def valid_cache_owner(owner):
    return (
        isinstance(owner, str)
        and re.fullmatch("[0-9a-f]{64}", owner) is not None
        and owner != "0" * 64
    )


def inventory(raw):
    manifest = json.loads(raw, object_pairs_hook=unique_fields)
    if (
        not isinstance(manifest, dict)
        or type(manifest.get("version")) is not int
        or manifest["version"] != 1
    ):
        raise ValueError("expected inventory version 1")
    copies = manifest.get("copies")
    if not isinstance(copies, list) or not copies:
        raise ValueError("expected a nonempty copies array")
    seen = set()
    for i, copy in enumerate(copies):
        if not isinstance(copy, dict) or any(
            not isinstance(copy.get(k), str) or not copy[k].strip()
            for k in ("ref", "format", "path", "sha256")
        ):
            raise ValueError(f"invalid copy at index {i}")
        fmt = copy["format"]
        if fmt not in RETAINED_FORMATS or not re.fullmatch(
            "[0-9a-f]{64}", copy["sha256"]
        ):
            raise ValueError(f"invalid format or SHA-256 at index {i}")
        validate_authority_pin(copy)
        if "secondary_index_version" in copy and (
            type(copy["secondary_index_version"]) is not int
            or copy["secondary_index_version"] != 1
            or fmt != "directory_key"
            or "disposition" in copy
            or Path(copy["path"]).name != "directory.key"
        ):
            raise ValueError("invalid secondary index inventory version")
        if "inherited_journal_marker_sha256" in copy:
            marker_digest = copy["inherited_journal_marker_sha256"]
            if (
                fmt != "directory_key"
                or "disposition" in copy
                or "quepaxa_history" in copy
                or not isinstance(marker_digest, str)
                or not re.fullmatch("[0-9a-f]{64}", marker_digest)
            ):
                raise ValueError("invalid inherited journal pin")
            inherited_journal_marker(Path(copy["path"]))
        if "quepaxa_history" in copy and (
            fmt != "directory_key" or "disposition" in copy
        ):
            raise ValueError("unexpected QuePaxa history pin")
        if copy["ref"] in seen:
            raise ValueError(f"duplicate retention reference at index {i}")
        seen.add(copy["ref"])
        if "control_ref" in copy and (
            (
                fmt != "directory_index_wal"
                and (
                    fmt != "directory_index_artifact"
                    or copy.get("kind") not in CONTROL_SEGMENT_KINDS.values()
                )
            )
            or "disposition" in copy
            or not isinstance(copy["control_ref"], str)
            or not copy["control_ref"].strip()
        ):
            raise ValueError(f"invalid index WAL control reference at index {i}")
        if "transfer_scope" in copy and (
            fmt != "raft_snapshot"
            or "disposition" in copy
            or not valid_transfer_scope(copy["transfer_scope"])
        ):
            raise ValueError(f"invalid Raft snapshot transfer scope at index {i}")
        if (
            fmt == "raft_snapshot"
            and "transfer_recovery_profile" in copy
            and "transfer_scope" not in copy
        ):
            raise ValueError(f"missing Raft snapshot transfer scope at index {i}")
        for key, formats in {
            "transfer_recovery_profile": (
                "raft_snapshot",
                "raft_cohort_snapshot",
                *RAFT_DIRECTORY_FORMATS,
            ),
            "field_recovery_profile": (PHYSICAL_FORMAT, MANAGED_PRIMARY_FORMAT),
            "primary_recovery_profile": (NATIVE_PRIMARY_AFE_FORMAT,),
        }.items():
            if key in copy and (
                fmt not in formats
                or "disposition" in copy
                or not isinstance(copy[key], str)
                or not copy[key].strip()
            ):
                raise ValueError(f"invalid {key} at index {i}")
        if "disposition" in copy:
            if copy["disposition"] != "destroyed" or "recovery_profile" in copy:
                raise ValueError(f"invalid destruction disposition at index {i}")
            continue
        if fmt == NATIVE_PRIMARY_AFE_FORMAT:
            native_primary_owner_groups(copy.get("native_primary_owners"))
        elif "native_primary_owners" in copy:
            raise ValueError(f"unexpected native primary owner bindings at index {i}")
        profile = copy.get("recovery_profile")
        if "recovery_profile" in copy and (
            not isinstance(profile, str) or not profile.strip()
        ):
            raise ValueError(f"invalid recovery profile at index {i}")
        required = {
            "directory_key": ("owner",),
            "raft_snapshot": ("owner",),
            "directory_primary_checkpoint": ("owner",),
            "directory_index_checkpoint": (
                "owner",
                "envelope",
                "envelope_sha256",
                "lsm_scope",
                "index_name",
            ),
            "directory_wal_segment": ("owner", "envelope", "envelope_sha256"),
            "directory_index_wal": ("owner", "envelope", "envelope_sha256"),
            "directory_index_control": ("owner", "envelope", "envelope_sha256"),
            "directory_source_control": ("owner", "envelope", "envelope_sha256"),
            "directory_source_artifact": ("owner", "envelope", "envelope_sha256"),
            "directory_manifest_artifact": ("owner", "envelope", "envelope_sha256"),
            "directory_index_artifact": ("owner", "envelope", "envelope_sha256"),
            "raft_cohort_snapshot": ("owner", "cohort", "scope"),
            "raft_cohort_selection": ("enrollment", "cohort", "file_id"),
            "raft_rotation_capture": ("cohort", "scope"),
            MANAGED_PRIMARY_FORMAT: ("kind", "primary_binding", "file_id"),
            "native_repository": ("policy", "signature_set")
            if profile is None
            else ("signature_set",),
        }
        for field in required.get(fmt, ()):
            if not isinstance(copy.get(field), str) or not copy[field].strip():
                raise ValueError(f"{fmt} requires {field} at index {i}")
        if fmt == LAKE_CACHE_FORMAT and not valid_cache_owner(copy.get("owner")):
            raise ValueError(f"invalid lake cache owner at index {i}")
        if fmt in ARTIFACT_ROOTS and any(
            not isinstance(copy.get(field), str)
            or not re.fullmatch("[0-9a-f]{64}", copy[field])
            or not int(copy[field], 16)
            for field in ("namespace", "envelope_sha256")
        ):
            raise ValueError(f"invalid retained root identity at index {i}")
        if fmt == "raft_snapshot":
            owner = RAFT_SNAPSHOT_OWNER.fullmatch(copy["owner"])
            if (
                not owner
                or int(owner[1], 16) == 0
                or any(int(owner[i]) >= 2**64 for i in (2, 3))
                or any(
                    type(copy.get(field)) is not int or not 0 < copy[field] < 2**64
                    for field in ("index", "term")
                )
            ):
                raise ValueError(f"invalid Raft snapshot identity at index {i}")
        if fmt == "directory_key":
            if copy["owner"].startswith("quepaxa-history-archive/"):
                require_history_pin(copy)
            elif "quepaxa_history" in copy:
                raise ValueError("unexpected QuePaxa history owner")
        if fmt in RAFT_DIRECTORY_FORMATS:
            physical_wrapper_locations(
                copy.get("descriptor"), ordinary=fmt == ORDINARY_STATE_FORMAT
            )
        if fmt == MANAGED_PRIMARY_FORMAT and (
            copy["kind"] not in ("document", "relational")
            or not re.fullmatch("[0-9a-f]{64}", copy["primary_binding"])
            or not re.fullmatch("[0-9a-f]{32}", copy["file_id"])
            or not int(copy["primary_binding"], 16)
            or not int(copy["file_id"], 16)
        ):
            raise ValueError(f"invalid managed primary identity at index {i}")

        if fmt in RAFT_RETENTION_ARTIFACTS:
            selection = fmt == "raft_cohort_selection"
            numbers = ("group",) if selection else RAFT_COHORT_IDS
            if fmt == "raft_rotation_capture":
                numbers += ("sequence",)
            hex_fields = (
                (("enrollment", 64), ("cohort", 64), ("file_id", 32))
                if selection
                else (("cohort", 64), ("scope", 32))
            )
            if any(
                type(copy.get(field)) is not int or not 0 < copy[field] < 2**64
                for field in numbers
            ) or any(
                not re.fullmatch(f"[0-9a-f]{{{width}}}", copy[field])
                or int(copy[field], 16) == 0
                for field, width in hex_fields
            ):
                label = fmt.removeprefix("raft_").replace("_", " ")
                raise ValueError(f"invalid Raft {label} identity at index {i}")
        if fmt == "directory_wal_segment" and (
            copy.get("lane") not in ("main", "changefeed")
            or type(copy.get("segment")) is not int
            or not 0 < copy["segment"] < 2**64
            or not re.fullmatch("[0-9a-f]{64}", copy["envelope_sha256"])
        ):
            raise ValueError(
                f"invalid WAL segment identity or envelope digest at index {i}"
            )
        if fmt in ("directory_index_wal", "directory_index_control"):
            if (
                copy.get("kind") not in CONTROL_SEGMENT_KINDS
                or not re.fullmatch("[0-9a-f]{64}", copy["envelope_sha256"])
                or fmt == "directory_index_wal"
                and any(
                    type(copy.get(field)) is not int or not 0 < copy[field] < 2**64
                    for field in ("generation", "committed_bytes")
                )
                or (
                    copy["kind"] == "hbc_posting"
                    and (
                        not isinstance(copy.get("index_name"), str)
                        or not copy["index_name"]
                    )
                )
                or (
                    copy["kind"] in ("exact_vector", "source_vector")
                    and "index_name" in copy
                )
            ):
                raise ValueError(
                    f"invalid index WAL identity or envelope digest at index {i}"
                )
        if fmt == "directory_source_artifact" and (
            not valid_source_pin(copy.get("source_pin"))
            or not re.fullmatch("[0-9a-f]{64}", copy["envelope_sha256"])
        ):
            raise ValueError(f"invalid source pin or envelope digest at index {i}")
        if fmt == "directory_source_control" and (
            copy.get("control_name") not in SOURCE_CONTROL_NAMES
            or not re.fullmatch("[0-9a-f]{64}", copy["envelope_sha256"])
        ):
            raise ValueError(
                f"invalid source control identity or envelope digest at index {i}"
            )
        if fmt == "directory_manifest_artifact" and (
            copy.get("kind") not in MANIFEST_KINDS
            or type(copy.get("manifest_id")) is not int
            or not 0 <= copy["manifest_id"] < 2**64
            or (copy["manifest_id"] == 0) != (copy["kind"] == "sealed")
            or (copy["kind"] == "sealed" and copy.get("sequence") != 0)
            or type(copy.get("sequence")) is not int
            or not 0 <= copy["sequence"] < 2**64
            or (copy["kind"] == "next" and copy["sequence"] <= copy["manifest_id"])
            or not re.fullmatch("[0-9a-f]{64}", copy["envelope_sha256"])
        ):
            raise ValueError(
                f"invalid manifest identity or envelope digest at index {i}"
            )
        if fmt == "directory_index_artifact":
            if (
                copy.get("kind") not in INDEX_ARTIFACT_KINDS
                or type(copy.get("artifact_id")) is not int
                or not 0 <= copy["artifact_id"] < 2**64
                or not re.fullmatch("[0-9a-f]{64}", copy["envelope_sha256"])
            ):
                raise ValueError(
                    f"invalid index artifact identity or envelope digest at index {i}"
                )
            if copy["kind"] in ("exact_vector_block", "source_vector_block"):
                if (
                    "index_name" in copy
                    or type(copy.get("shard")) is not int
                    or not 0 <= copy["shard"] < 2**32
                ):
                    raise ValueError(f"invalid vector shard at index {i}")
            elif (
                "shard" in copy
                or not isinstance(copy.get("index_name"), str)
                or not copy["index_name"]
            ):
                raise ValueError(f"invalid index name at index {i}")
            if (copy["kind"] == "lsm_run") != ("lsm_scope" in copy):
                raise ValueError(f"invalid index LSM scope at index {i}")
        if fmt == "directory_index_checkpoint" and not re.fullmatch(
            "[0-9a-f]{64}", copy["envelope_sha256"]
        ):
            raise ValueError(f"invalid index checkpoint envelope digest at index {i}")
        if "lsm_scope" in copy:
            if not valid_lsm_scope(copy):
                raise ValueError(f"invalid index LSM scope at index {i}")
        elif (
            fmt in ("directory_wal_segment", "directory_manifest_artifact")
            and "index_name" in copy
        ):
            raise ValueError(f"index name requires an index LSM scope at index {i}")
        if "ordinary_tables" in copy and fmt != "managed_afe":
            raise ValueError(f"ordinary_tables requires managed_afe at index {i}")
        if fmt == "managed_afe":
            managed_table_inventory(copy)
        if fmt == "native_repository" and profile is not None and "policy" in copy:
            raise ValueError(
                f"native recovery profile supplies the policy at index {i}"
            )
    # Do not let retained links silently fall back to outer-only evidence.
    transfer_modes = {
        "transfer_scope" in copy
        for copy in copies
        if copy["format"] == "raft_snapshot" and "disposition" not in copy
    }
    if len(transfer_modes) > 1:
        raise ValueError("incomplete Raft snapshot transfer coverage")
    controls = {
        copy["ref"]
        for copy in copies
        if copy["format"] == "directory_index_control" and "disposition" not in copy
    }
    for copy in copies:
        if "control_ref" in copy and copy["control_ref"] not in controls:
            raise ValueError(f"unknown index WAL control reference for {copy['ref']}")
    return copies


def native_report(command, timeout, *, request=None, scratch=None):
    if timeout <= 0:
        raise subprocess.TimeoutExpired(command, timeout)
    run = subprocess.run(
        command,
        stdin=subprocess.DEVNULL if request is None else None,
        input=request,
        env=scratch_environment(scratch) if scratch is not None else None,
        stdout=subprocess.PIPE,
        stderr=subprocess.DEVNULL,
        timeout=timeout,
        check=True,
    )
    return json.loads(run.stdout, object_pairs_hook=unique_fields)


def append_limits(command, args):
    if args.max_input_bytes is not None:
        command.extend(("--max-input-bytes", str(args.max_input_bytes)))
    if args.max_expanded_bytes is not None:
        command.extend(("--max-expanded-bytes", str(args.max_expanded_bytes)))


DEFAULT_ROOT_BYTES = 64 * 1024**3


RAFT_WRAPPER_ROLES = {
    MANAGED_PRIMARY_FORMAT: ("primary_file", "primary_field"),
    **RAFT_COHORT_COMPONENTS,
}


def local_archive_ciphers(protection, check_ciphers, *, require_payload=False):
    suites = archive_ciphers(
        protection,
        require_envelope=check_ciphers,
        require_payload=require_payload or check_ciphers,
    )
    if suites is not None:
        suites.update(descriptor_fields(protection))
        if "cipher" in suites:
            suites["archive_cipher"] = suites.pop("cipher")
    return suites


def directory_cipher_counts(report, fields):
    """Reject unknown suite counters before reducing a CLI report to its inventory."""
    counters = {key for key in report if key.endswith(("_runs", "_records", "_frames"))}
    if counters != fields.keys():
        raise ValueError("unexpected directory cipher counters")
    return {suite: report[name] for name, suite in fields.items()}


def valid_manifest_frames(item, counts):
    """Require the native frame semantics even during offline fleet replay."""
    if not isinstance(counts, dict) or counts.keys() != {"aes256-gcm"}:
        return False
    frames = counts["aes256-gcm"]
    if not valid_cipher_count(frames):
        return False
    if item["kind"] in ("descriptor", "next"):
        return frames == 0
    if item["kind"] in ("checkpoint", "sealed"):
        return frames == 1
    return item["kind"] == "journal" and item["sequence"] + frames < 2**64


def raft_directory_ciphers(copy):
    """Check all three owner scans before clearing a retained generation."""
    suites = set()

    def counters(name, fields, extra=()):
        row = copy[name]
        if (
            not isinstance(row, dict)
            or set(row) != set(fields).union(extra)
            or any(not valid_cipher_count(n) for n in row.values())
        ):
            raise ValueError("invalid Raft directory counters")
        suites.update(cipher for key, cipher in fields.items() if row[key])
        return row

    wal = counters("wal_ciphers", WAL_CIPHERS, ("segments",))
    runs = counters(
        "run_ciphers",
        {
            "aes256_gcm_files": "aes256-gcm",
        },
    )
    manifest = counters(
        "manifest_ciphers",
        MANIFEST_CIPHERS,
        (
            "checkpoints",
            "sealed_manifests",
            "journals",
            "links",
            "unverified_checkpoints",
        ),
    )
    # Each of the consensus, apply sentinel and apply group owners has a
    # sealed manifest or a descriptor with a current checkpoint and journal.
    sealed = manifest["sealed_manifests"]
    pinned = len(copy["descriptor"].get("historical_checkpoints", ()))
    current = manifest["checkpoints"] - pinned
    historical = manifest["unverified_checkpoints"] + pinned
    aes = manifest["aes256_gcm_frames"]
    if (
        current < 0
        or sealed + current != 3
        or manifest["journals"] < current
        or aes < 3 + pinned
        or (not wal["segments"] and any(wal.values()))
    ):
        raise ValueError("inconsistent Raft directory cipher coverage")
    # Count each snapshot once despite its four wrapper roles. A physical
    # generation also has a cohort manifest and a managed primary.
    minimum = (
        6
        + len(copy["descriptor"]["snapshots"])
        + (2 if copy["format"] == PHYSICAL_FORMAT else 0)
        + current
        + historical
        + manifest["journals"]
        + manifest["links"]
        + wal["segments"]
        + sum(runs.values())
    )
    if type(copy["files"]) is not int or not minimum <= copy["files"] <= 65_536:
        raise ValueError("inconsistent Raft member count")
    return frozenset(suites), manifest["unverified_checkpoints"] == 0


def retained_dependencies(copy, check_ciphers, *, owner=None):
    """Decode the authenticated components, never a reported retirement verdict."""
    fmt = copy["format"]
    validate_archive_metadata(fmt, copy)
    if "lsm_scope" in copy and not valid_lsm_scope(copy):
        raise ValueError("invalid index LSM scope")
    components = []
    directory_ciphers = frozenset()
    complete = True if check_ciphers else None

    if fmt == NATIVE_PRIMARY_AFE_FORMAT:
        if "row_count" in copy and not valid_cipher_count(copy["row_count"]):
            raise ValueError("invalid native primary archive row count")
        envelope, primary_descriptors = native_archive_descriptors(copy)
    else:
        envelope = EnvelopeDependency.read(copy, fmt, owner=owner)

    def add(role, key, member=None, suites=(), *, descriptor=None):
        components.append(
            KeyDependency(
                fmt,
                role,
                descriptor.key_reference if descriptor else key,
                member,
                ciphers=frozenset(suites),
                envelope=descriptor,
            )
        )

    def suite(value, allowed=ARCHIVE_CIPHERS):
        if value in allowed and value in ARCHIVE_CIPHERS:
            return {value}
        if value is not None or check_ciphers:
            raise ValueError("invalid local cipher evidence")
        return set()

    def backup_suites(row):
        # Rewrap can change the envelope without touching payload frames or pages.
        return suite(row.get("archive_cipher")) | suite(row.get("envelope_cipher"))

    def counts(field, names):
        if not check_ciphers and field not in copy:
            return set()
        values = copy[field]
        if not isinstance(values, dict) or set(values) != set(names.values()):
            raise ValueError("incomplete local cipher counts")
        if any(not valid_cipher_count(n) for n in values.values()):
            raise ValueError("invalid local cipher count")
        return {name for name, count in values.items() if count}

    wrapped = (
        fmt in RAFT_DIRECTORY_FORMATS
        or fmt in RAFT_WRAPPER_ROLES
        or fmt == "native_repository"
    )
    if (
        ("wrappers" in copy) != wrapped
        or ("wrapping_key_id" in copy) == wrapped
        or ("tables" in copy) != (fmt == "managed_afe")
        or ("native_primaries" in copy) != (fmt == NATIVE_PRIMARY_AFE_FORMAT)
    ):
        raise ValueError("local wrapper evidence differs from declared format")
    if wrapped:
        wrappers = evidence_rows(copy["wrappers"])
        if not wrappers:
            raise ValueError("missing retained wrappers")
        descriptors = {}
        if fmt in RAFT_COHORT_COMPONENTS:
            descriptors = cohort_descriptors(copy)
        elif fmt in RAFT_DIRECTORY_FORMATS or fmt == MANAGED_PRIMARY_FORMAT:
            descriptors = physical_descriptors(copy)
        elif fmt != "native_repository" and any(
            "key_dependency" in row for row in wrappers
        ):
            raise ValueError("unexpected nested key dependency")
        if fmt in RAFT_DIRECTORY_FORMATS:
            if check_ciphers:
                directory_ciphers, complete = raft_directory_ciphers(copy)
            for row in wrappers:
                add(
                    row["role"],
                    row["wrapping_key_id"],
                    row["path"],
                    raft_wrapper_suites(row, check_ciphers),
                    descriptor=descriptors.get((row["role"], row["path"])),
                )
        elif fmt == "native_repository":
            if type(copy["verified_object_count"]) is not int or copy[
                "verified_object_count"
            ] != len(wrappers):
                raise ValueError("incomplete native repository evidence")
            descriptors = repository_descriptors(copy)
            paths = [row["path"] for row in wrappers]
            if any(
                not isinstance(path, str) or not path.strip() for path in paths
            ) or len(set(paths)) != len(paths):
                raise ValueError("invalid repository paths")
            for row in wrappers:
                validate_archive_metadata("afe", row)
                add(
                    row.get("role"),
                    row["wrapping_key_id"],
                    row["path"],
                    backup_suites(row),
                    descriptor=descriptors.get(row["path"]),
                )
        else:
            roles = {row["role"] for row in wrappers}
            if len(roles) != len(wrappers) or roles != set(RAFT_WRAPPER_ROLES[fmt]):
                raise ValueError("incomplete Raft wrapper evidence")
            for row in wrappers:
                add(
                    row["role"],
                    row["wrapping_key_id"],
                    suites=raft_wrapper_suites(row, check_ciphers),
                    descriptor=descriptors.get(row["role"]),
                )
    elif fmt in BACKUP_FORMATS:
        suites = backup_suites(copy)
        add(
            "file" if fmt == "aflite" else "archive",
            copy["wrapping_key_id"],
            suites=suites,
            descriptor=envelope,
        )
        if fmt == "managed_afe":
            tables = evidence_rows(copy["tables"])
            managed_table_inventory(
                {**copy, "tables": [row["table"] for row in tables]}
            )
            # A single scan authenticates the stream and all restored keys.
            # Preserve legacy reports without descriptors, but a partial v1
            # set cannot fall back to wrapping IDs for a missing layer.
            pairs = managed_descriptors(tables, required=envelope is not None)
            if pairs and envelope is None:
                raise ValueError("missing managed archive stream descriptor")
            for table in tables:
                pair = pairs.get(table["table"], {})
                add(
                    "file",
                    table["file_wrapping_key_id"],
                    table["table"],
                    managed_suites(table, "primary_file", check_ciphers, flat=True),
                    descriptor=pair.get("file"),
                )
                add(
                    "field",
                    table["field_wrapping_key_id"],
                    table["table"],
                    managed_suites(table, "primary_field", check_ciphers, flat=True),
                    descriptor=pair.get("field"),
                )
        elif fmt == NATIVE_PRIMARY_AFE_FORMAT:
            for row in copy["native_primaries"]:
                inner, classified = native_primary_ciphers(row)
                add(
                    "primary",
                    row["wrapping_key_id"],
                    row["group_id"],
                    inner,
                    descriptor=primary_descriptors[row["group_id"]],
                )
                if check_ciphers:
                    complete = complete and classified
            if check_ciphers:
                unknown = copy["native_unclassified_artifacts"]
                complete = complete and type(unknown) is int and unknown == 0
    elif fmt == LAKE_CACHE_FORMAT:
        if (
            copy["scope"] != "antfly/lake-range-cache/v1"
            or type(copy["revision"]) is not int
            or copy["revision"] != 1
            or not valid_cache_owner(copy["owner"])
            or copy["envelope_cipher"] not in ARCHIVE_CIPHERS
            or copy["payload_cipher"] != "aes256-gcm"
            or copy["recovery"] != "disposable"
        ):
            raise ValueError("invalid lake cache evidence")
        add(
            "cache_envelope",
            copy["wrapping_key_id"],
            copy["owner"],
            {copy["envelope_cipher"], copy["payload_cipher"]},
            descriptor=envelope,
        )
    elif fmt in ARTIFACT_ROOTS:
        validate_root_evidence(copy)
        add(
            "root_envelope",
            copy["wrapping_key_id"],
            copy["namespace"],
            {copy["envelope_cipher"]},
            descriptor=envelope,
        )
        add(
            "root_data",
            copy["data_key_id"],
            copy["namespace"],
            counts("object_cipher_counts", RUN_CIPHERS),
        )
    elif fmt == "raft_snapshot":
        outer = archive_ciphers(copy, require_envelope=check_ciphers)
        if outer is None:
            raise ValueError("Raft WAL cannot establish cipher coverage")
        add("wal", copy["wrapping_key_id"], suites=outer.values(), descriptor=envelope)
        roles = raft_transfer_roles(copy)
        transfer = raft_transfer_ciphers(copy, roles, check_ciphers)
        if check_ciphers:
            # The outer WAL can prove a dependency on its own but cannot
            # clear a cipher without authenticating the nested transfer.
            complete = bool(roles)
        descriptors = transfer_descriptors(copy)
        for role, reference in roles:
            add(
                role,
                reference,
                copy["transfer_scope"],
                transfer.get(role, ()),
                descriptor=descriptors.get(role),
            )
    else:
        if fmt in ("directory_primary_checkpoint", "directory_index_checkpoint"):
            if "run_ids" in copy:
                checkpoint_run_ids(copy["run_ids"], copy.get("run_cipher_counts"))
            suites = suite(copy.get("manifest_cipher")) | counts(
                "run_cipher_counts", RUN_CIPHERS
            )
        elif fmt == "directory_index_wal":
            suites = validated_index_wal_counts(copy)
        elif fmt == "directory_wal_segment":
            suites = counts("wal_cipher_counts", WAL_CIPHERS)
        elif fmt == "directory_manifest_artifact":
            suites = counts("manifest_cipher_counts", MANIFEST_CIPHERS)
        elif fmt == "directory_source_artifact":
            suites = {source_artifact_cipher(copy)}
        elif fmt in ("directory_index_control", "directory_source_control"):
            suites = suite(copy.get("control_cipher"), WAL_CIPHERS.values())
        elif fmt == "directory_index_artifact":
            suites = suite(copy.get("index_cipher"), RUN_CIPHERS.values())
        elif fmt == "directory_key":
            descriptors, transfer_suites = quepaxa_transfer(copy)
            for name, descriptor in descriptors.items():
                add(
                    name,
                    descriptor.key_reference,
                    copy["quepaxa_history"]["transfer_scope"],
                    transfer_suites[name],
                    descriptor=descriptor,
                )
            # A positive envelope match blocks retirement. The writer policy
            # cannot establish historical WAL, run or index cipher coverage.
            suites = set()
            if check_ciphers:
                complete = False
        else:
            raise ValueError("unknown local artifact format")
        if check_ciphers or "envelope_cipher" in copy:
            if copy.get("envelope_cipher") not in ARCHIVE_CIPHERS:
                raise ValueError("invalid directory envelope cipher")
            suites.add(copy["envelope_cipher"])
        role = "directory"
        # A graph's two adjacency stores share the index name and wrapping
        # key. Keep their independently derived roles in the dependency set.
        if copy.get("lsm_scope") in (
            "graph_forward",
            "graph_reverse",
            "change_journal",
        ):
            role = copy["lsm_scope"]
        add(
            role,
            copy["wrapping_key_id"],
            copy["source_pin"]
            if fmt == "directory_source_artifact"
            else copy.get("index_name"),
            suites,
            descriptor=envelope,
        )
    result = RetainedDependencies(tuple(components), complete, directory_ciphers)
    if result.ciphers.difference(ARCHIVE_CIPHERS):
        raise ValueError("unsupported retained cipher")
    return result


def local_components(copy, check_ciphers):
    dependencies = retained_dependencies(copy, check_ciphers)
    if (
        check_ciphers
        and copy["format"] in PARTIAL_CIPHER_FORMATS
        and copy.get("cipher_scope_complete") is not dependencies.cipher_scope_complete
    ):
        raise ValueError("inconsistent native cipher coverage")
    return dependencies


def local_dependencies(copy, check_ciphers):
    dependencies = local_components(copy, check_ciphers)
    return (
        dependencies.keys,
        dependencies.ciphers if check_ciphers else set(),
        dependencies.cipher_scope_complete is not False,
    )


def s3_dependencies(copy, check_ciphers):
    """S3 reports name the archive suite and managed table list differently."""
    fmt = copy.get("format", "afe")
    validate_archive_metadata(fmt, copy)
    archive = {
        "format": fmt,
        "wrapping_key_id": copy["wrapping_key_id"],
        **descriptor_fields(copy),
        "object_id": copy.get("object_id"),
        "archive_cipher": copy["cipher"],
        "envelope_cipher": copy.get("envelope_cipher"),
    }
    if fmt == "managed_afe":
        tables, _ = managed_table_inventory(copy)
        archive["tables"] = evidence_rows(copy["managed_tables"])
        if sorted(row["table"] for row in archive["tables"]) != tables:
            raise ValueError("S3 managed table evidence differs from inventory")
    elif fmt != "afe" or copy.keys() & {
        "tables",
        "ordinary_tables",
        "managed_tables",
        "recovery_profile",
    }:
        raise ValueError("invalid S3 archive format evidence")
    dependencies = retained_dependencies(archive, check_ciphers)
    provider = KeyDependency(fmt, "s3_kms", copy["kms_key_arn"], copy["version_id"])
    return RetainedDependencies(
        (*dependencies.components, provider), dependencies.cipher_scope_complete
    )


def retirement_result(args, copy, evidence):
    retiring_ciphers = getattr(args, "retiring_archive_ciphers", ())
    try:
        row = {"format": copy["format"], **evidence}
        if getattr(args, "require_key_descriptors", False):
            require_descriptors(row)
        dependencies = retained_dependencies(
            row, bool(retiring_ciphers), owner=copy.get("owner")
        )
    except (ValueError, TypeError, KeyError):
        return {"status": "unverified", "reason": "verification_failed"}
    targets = getattr(args, "retirement_targets", None)
    if targets is None:
        targets = RetirementTargets(args.retiring_keys)
    return {
        **evidence,
        **dependencies.local_verdict(copy["format"], targets, retiring_ciphers),
    }


def native_objects(manifest):
    if (
        manifest["representation"] != "portable"
        or manifest["mode"] != "full"
        or manifest["compatibility"]["storage_engine"] != "native-encrypted-portable"
        or manifest["compression"] != "none"
        or manifest.get("encryption") is not None
    ):
        raise ValueError("unsupported native backup manifest")

    roles = {"catalog.afe": "catalog"}
    if not manifest["shards"]:
        raise ValueError("native backup must contain a shard")
    for shard in manifest["shards"]:
        path = f"shard-{shard['group_id']}.afe"
        if shard["object_paths"] != [path] or path in roles:
            raise ValueError("unexpected native shard inventory")
        roles[path] = "encrypted_shard"

    blobs = {blob["content_sha256"]: blob for blob in manifest["blobs"]}
    for obj in manifest["objects"]:
        path = obj["logical_path"]
        digest = obj["content_sha256"]
        blob = blobs.pop(digest)
        if (
            obj["role"] != roles.pop(path)
            or not re.fullmatch("[0-9a-f]{64}", digest)
            or blob["storage_sha256"] != digest
            or blob["compression"] != "none"
            or blob.get("encryption_key_id") is not None
            or obj["logical_size_bytes"] != blob["stored_size_bytes"]
            or (path == "catalog.afe" and digest != manifest["catalog_sha256"])
        ):
            raise ValueError("unexpected native backup object")
    if roles or blobs:
        raise ValueError("incomplete native backup inventory")
    return manifest["objects"]


def native_profile(copy, args):
    profile_name = copy.get("recovery_profile")
    if profile_name is None:
        profile = dict(
            policy=args.inventory.parent / copy["policy"],
            catalog_keyring=args.native_catalog_keyring,
            shard_keyring=args.archive_keyring,
        )
    else:
        profile = args.native_profiles.get(profile_name, {})
    return profile


def verify_native_repository(copy, args, root, verified_sources, blob_reports):
    profile_name = copy.get("recovery_profile")
    profile = native_profile(copy, args)
    if not (profile and all(profile.values()) and args.manifest_openssl_library):
        return {"status": "unverified", "reason": "missing_recovery_configuration"}
    expected = copy["sha256"]
    manifest_path = root / "manifests" / expected
    signature_path = args.inventory.parent / copy["signature_set"]
    policy_path = profile["policy"]
    keyrings = {
        "catalog": Path(profile["catalog_keyring"]),
        "encrypted_shard": Path(profile["shard_keyring"]),
    }
    deadline = time.monotonic() + args.timeout
    try:
        initial_sources = {}
        for path in (manifest_path, policy_path, signature_path, *keyrings.values()):
            info = path.stat()
            if not stat.S_ISREG(info.st_mode):
                return {"status": "unverified", "reason": "invalid_source_type"}
            initial_sources[path] = file_generation(info)
        sources = list(initial_sources.items())
        if profile_name is not None:
            sources.append(args.native_profiles_generation)
        with manifest_path.open("rb") as reader:
            encoded = reader.read(MAX_REPOSITORY_MANIFEST_BYTES + 1)
        if len(encoded) > MAX_REPOSITORY_MANIFEST_BYTES:
            return {"status": "unverified", "reason": "input_limit_exceeded"}
        if hashlib.sha256(encoded).hexdigest() != expected:
            return {"status": "unverified", "reason": "digest_mismatch"}
        verified = native_report(
            [
                args.antfly,
                "--no-agent",
                "backup",
                "verify-manifest",
                "--manifest",
                manifest_path,
                "--manifest-sha256",
                expected,
                "--policy",
                policy_path,
                "--signature-set",
                signature_path,
                "--openssl-library",
                args.manifest_openssl_library,
            ],
            deadline - time.monotonic(),
        )
        manifest = json.loads(encoded)
        if (
            verified["manifest_sha256"] != expected
            or verified["backup_id"] != manifest["backup_id"]
        ):
            return {"status": "unverified", "reason": "digest_mismatch"}
        policy_generation = verified["policy_generation"]
        if type(policy_generation) is not int or policy_generation <= 0:
            return {"status": "unverified", "reason": "invalid_identity"}
        new_reports = {}
        wrappers = []
        for obj in native_objects(manifest):
            digest = obj["content_sha256"]
            path = root / "blobs" / "sha256" / digest
            info = path.stat()
            if not stat.S_ISREG(info.st_mode):
                return {"status": "unverified", "reason": "invalid_source_type"}
            if args.max_input_bytes is not None and info.st_size > args.max_input_bytes:
                return {"status": "unverified", "reason": "input_limit_exceeded"}
            if info.st_size != obj["logical_size_bytes"]:
                return {"status": "unverified", "reason": "digest_mismatch"}
            observed = file_generation(info)
            sources.append((path, observed))
            keyring = keyrings[obj["role"]]
            # A fresh signature check is required for each retained policy. An
            # unchanged blob verified with the same recovery keyring can reuse
            # its authenticated wrapper report.
            cache_key = (path, observed, keyring, initial_sources[keyring])
            archive = blob_reports.get(cache_key)
            if archive is None:
                command = [
                    args.antfly,
                    "--no-agent",
                    "backup",
                    "verify",
                    "--input",
                    path,
                    "--keyring",
                    keyring,
                ]
                append_limits(command, args)
                archive = native_report(command, deadline - time.monotonic())
            if (
                archive["format"] != "afe"
                or archive["sha256"] != digest
                or archive["size_bytes"] != info.st_size
            ):
                return {"status": "unverified", "reason": "digest_mismatch"}
            if archive.get("payload_format") not in PLAIN_AFE_PAYLOADS:
                return {
                    "status": "unverified",
                    "reason": "native_archive_payload_unverified",
                }
            key, stream = archive["wrapping_key_id"], archive["stream_id"]
            if (
                not isinstance(key, str)
                or not key
                or not re.fullmatch("[0-9a-f]{32}", stream)
            ):
                return {"status": "unverified", "reason": "invalid_identity"}
            suites = local_archive_ciphers(
                archive, bool(getattr(args, "retiring_archive_ciphers", ()))
            )
            if suites is None:
                return {"status": "unverified", "reason": "archive_cipher_unverified"}
            new_reports[cache_key] = archive
            entry = {
                "path": obj["logical_path"],
                "role": obj["role"],
                "content_sha256": digest,
                "size_bytes": info.st_size,
                "payload_format": archive["payload_format"],
                "wrapping_key_id": key,
                "stream_id": stream,
            }
            wrappers.append({**entry, **suites})
        if not current_generations(sources):
            return {"status": "unverified", "reason": "source_changed"}
        if time.monotonic() >= deadline:
            return {"status": "unverified", "reason": "verification_timeout"}
    except (OSError, ValueError, KeyError, TypeError, subprocess.SubprocessError):
        return {"status": "unverified", "reason": "verification_failed"}
    verified_sources[copy["ref"]] = sources
    blob_reports.update(new_reports)
    return retirement_result(
        args,
        copy,
        {
            "scope": "archive_wrapping_keys",
            "manifest_sha256": expected,
            "backup_id": verified["backup_id"],
            "manifest_policy_generation": policy_generation,
            "verified_object_count": len(wrappers),
            "wrappers": wrappers,
        },
    )


def read_managed_proof(path):
    with Path(path).open("rb") as stream:
        proof = stream.read(64 * 1024 + 1)
    if not proof or len(proof) > 64 * 1024:
        raise ValueError("invalid managed recovery proof")
    return proof


def check_public_projection(table, proof, probe):
    visible, hidden = table.get(proof, probe["key"])
    if hidden is not None or recovery_json_sha256(visible) != probe["public_sha256"]:
        raise ValueError("recovered public projection differs from expected digest")


def check_managed_recovery_rows(db, probes):
    for probe in probes:
        table = db.protected_table(probe["table"])
        proof = read_managed_proof(probe["proof_file"])
        if "public_proof_file" in probe:
            from antfly_embedded.errors import InvalidArgumentError

            public = read_managed_proof(probe["public_proof_file"])
            if public == proof:
                raise ValueError("expected independent public and decrypt proofs")
            check_public_projection(table, public, probe)
            try:
                table.get(public, probe["key"], decrypt=True)
            except InvalidArgumentError:
                # A failed read with an expired proof cannot establish denial.
                check_public_projection(table, public, probe)
            else:
                raise ValueError("public recovery grant allowed decryption")
        check_public_projection(table, proof, probe)
        expected_columns = probe["private_columns_sha256"]
        if expected_columns is None:
            decrypted, private = table.get(proof, probe["key"], decrypt=True)
            if private is not None:
                raise ValueError("unexpected private columns in document probe")
        else:
            decrypted, columns = table.get_columns(proof, probe["key"], decrypt=True)
            actual = {
                name: hashlib.sha256(value).hexdigest()
                for name, value in (columns or {}).items()
            }
            if actual != expected_columns:
                raise ValueError(
                    "recovered private columns differ from expected digests"
                )
        if recovery_json_sha256(decrypted) != probe["decrypted_json_sha256"]:
            raise ValueError("recovered decrypted value differs from expected digest")


def managed_restore(archive, archive_keyring, scratch, operator_path, archive_sha256):
    """Run the SDK inside the verifier's bounded child process."""
    import antfly_embedded as af

    with Path(operator_path).open("rb") as stream:
        operator = stream.read(4097)
    if not 32 <= len(operator) <= 4096:
        raise ValueError("expected an operator secret of 32 to 4096 bytes")
    options, tables, ordinary_tables, *checks = json.load(sys.stdin)
    mount = {"storage": af.Storage.DIRECTORY}
    if checks:
        mount.update(checks[0]["mount"])
    database = Path(scratch) / "database"
    with af.open(database, **mount) as db:
        db.configure_protected_tables(options, signing_secret=operator)
        initial_tables = set(db.list_tables())
        if initial_tables.intersection([*tables, *ordinary_tables]):
            raise ValueError("expected explicitly named tables")
        db.import_encrypted_file(
            archive,
            keyring=archive_keyring,
            staging_dir=scratch,
            source_sha256=archive_sha256,
        )
    with af.open(database, mode=af.OpenMode.READONLY, **mount) as db:
        db.configure_protected_tables(options, signing_secret=operator)
        if set(db.list_tables()) != initial_tables.union(tables, ordinary_tables):
            raise ValueError("restored table inventory differs")
        for name in ordinary_tables:
            # Generic handles reject protected tables even with authority mounted.
            with db.open_table(name):
                pass
        dependencies = [
            db.protected_table(name).key_dependencies(
                operator_secret=operator, include_descriptors=True
            )
            for name in tables
        ]
        if checks:
            probes = checks[0]["probes"]
            check_managed_recovery_rows(db, probes)
            return {"tables": dependencies, "verified_probe_count": len(probes)}
        return dependencies


def load_destruction_records(path):
    path = path.absolute()
    observed = recovery_generation(path)
    raw = path.read_bytes()
    records = json.loads(raw, object_pairs_hook=unique_fields)
    if not isinstance(records, dict) or not records:
        raise ValueError("expected an object of destruction records")
    if not current_generations([observed]):
        raise ValueError("destruction records changed while loading")
    return records, observed, hashlib.sha256(raw).hexdigest()


def destruction_receipt_digest(path):
    digest = hashlib.sha256()
    with path.open("rb") as stream:
        for chunk in iter(lambda: stream.read(1024 * 1024), b""):
            digest.update(chunk)
    return digest.hexdigest()


def verify_destruction(copy, args, source_path, verified_sources):
    record = args.destruction_records.get(copy["ref"])
    if record is None:
        return {"status": "unverified", "reason": "missing_destruction_record"}
    if (
        not isinstance(record, dict)
        or record.get("sha256") != copy["sha256"]
        or record.get("format") != copy["format"]
        or not isinstance(record.get("receipt"), str)
        or not record["receipt"].strip()
        or not isinstance(record.get("receipt_sha256"), str)
        or not re.fullmatch("[0-9a-f]{64}", record["receipt_sha256"])
    ):
        return {"status": "unverified", "reason": "invalid_destruction_record"}
    try:
        confirmed = datetime.strptime(record.get("confirmed_at"), "%Y-%m-%dT%H:%M:%SZ")
        if confirmed.replace(tzinfo=timezone.utc) > datetime.now(timezone.utc):
            raise ValueError("future confirmation")
    except (ValueError, TypeError):
        return {"status": "unverified", "reason": "invalid_destruction_record"}
    if copy["format"] == "native_repository":
        source_path = source_path / "manifests" / copy["sha256"]
    try:
        if not path_absent(source_path):
            return {"status": "unverified", "reason": "copy_still_present"}
        registry = args.destruction_records_generation
        receipt = registry[0].parent / record["receipt"]
        sources = [registry, (source_path, None), recovery_generation(receipt)]
        if destruction_receipt_digest(receipt) != record["receipt_sha256"]:
            return {
                "status": "unverified",
                "reason": "destruction_receipt_digest_mismatch",
            }
        if not current_generations(sources):
            return {"status": "unverified", "reason": "source_changed"}
    except OSError:
        return {"status": "unverified", "reason": "verification_failed"}
    verified_sources[copy["ref"]] = sources
    return {
        "status": "destruction_confirmed",
        "destruction_receipt": record["receipt"],
        "destruction_receipt_sha256": record["receipt_sha256"],
        "destruction_confirmed_at": record["confirmed_at"],
    }


def load_recovery_profiles(path, field_names):
    path = path.absolute()
    observed = recovery_generation(path)
    document = json.loads(path.read_bytes(), object_pairs_hook=unique_fields)
    if not isinstance(document, dict) or not document:
        raise ValueError("expected a nonempty object of recovery profiles")
    profiles = {}
    for name, profile in document.items():
        if (
            not name.strip()
            or not isinstance(profile, dict)
            or profile.keys() != field_names
            or any(
                not isinstance(value, str) or not value.strip()
                for value in profile.values()
            )
        ):
            raise ValueError("invalid recovery profile")
        profiles[name] = {
            field: path.parent / value for field, value in profile.items()
        }
    if not current_generations([observed]):
        raise ValueError("recovery profiles changed while loading")
    return profiles, observed


def managed_inputs(profile):
    """Resolve the same authority files for preflight and native restore."""
    config = Path(profile["options"]).absolute()
    operator = Path(profile["operator_secret"]).absolute()
    observed = [recovery_generation(config), recovery_generation(operator)]
    options = json.loads(config.read_bytes(), object_pairs_hook=unique_fields)
    if not isinstance(options, dict):
        raise ValueError("expected protected table options")
    for field in ("file_keyring", "field_keyring"):
        path = config.parent / options[field]
        observed.append(recovery_generation(path))
        options[field] = str(path)
    return options, operator, observed


def managed_dependencies(copy, staging_dir, source, deadline, profile, *, checks=None):
    options, operator, observed = managed_inputs(profile)
    tables, ordinary_tables = managed_table_inventory(copy)
    request = [options, tables, ordinary_tables]
    if checks is not None:
        request.append(checks)
    with tempfile.TemporaryDirectory(
        prefix="retained-managed-", dir=staging_dir
    ) as scratch:
        dependencies = native_report(
            [
                sys.executable,
                str(Path(__file__).resolve()),
                "--managed-restore-worker",
                source,
                profile["archive_keyring"],
                scratch,
                operator,
                copy["sha256"],
            ],
            deadline - time.monotonic(),
            request=json.dumps(request).encode(),
            scratch=scratch,
        )
    if checks is not None:
        if dependencies["verified_probe_count"] != len(checks["probes"]):
            raise ValueError("incomplete managed recovery check")
        dependencies = dependencies["tables"]
    if not isinstance(dependencies, list) or len(dependencies) != len(tables):
        raise ValueError("incomplete managed dependency report")
    results = []
    for name, table in zip(tables, dependencies):
        file_id = table["file_id"]
        policy_id = table["policy_id"]
        file_key = table["file_wrapping_key_id"]
        field_key = table["field_wrapping_key_id"]
        if any(
            not isinstance(identity, str) or not re.fullmatch("[0-9a-f]{32}", identity)
            for identity in (file_id, policy_id)
        ):
            raise ValueError("invalid managed file or policy identity")
        if any(not isinstance(key, str) or not key for key in (file_key, field_key)):
            raise ValueError("invalid managed wrapping key identity")
        entry = dict(
            table=name,
            file_id=file_id,
            policy_id=policy_id,
            file_wrapping_key_id=file_key,
            field_wrapping_key_id=field_key,
        )
        for role in PRIMARY_CIPHERS:
            managed_suites(table, role, False, flat=True)
        entry.update(
            {field: table[field] for field in MANAGED_CIPHERS if field in table}
        )
        if "key_dependencies" in table:
            entry["key_dependencies"] = table["key_dependencies"]
        results.append(entry)
    managed_descriptors(results, required=checks is not None)
    return results, observed


def directory_envelope_ciphers(report, required):
    # Older receipts remain valid for key-only audits. A writer policy
    # cannot stand in for the authenticated envelope suite.
    if (
        "envelope_cipher" not in report
        and not required
        and "key_dependency" not in report
    ):
        return {}
    if report.get("envelope_cipher") not in ARCHIVE_CIPHERS:
        return None
    return {"envelope_cipher": report["envelope_cipher"], **descriptor_fields(report)}


def verify_directory_checkpoint(
    copy, args, source, keyring, profile_generation, verified_sources
):
    is_index = copy["format"] == "directory_index_checkpoint"
    envelope = (
        args.inventory.parent / copy["envelope"]
        if is_index
        else source / "directory.key"
    )
    try:
        observed = [recovery_generation(Path(keyring))]
        if profile_generation is not None:
            observed.append(profile_generation)
        root = source.lstat()
        if not stat.S_ISDIR(root.st_mode):
            return {"status": "unverified", "reason": "invalid_source_type"}
        observed.append((source, file_generation(root)))
        paths = [envelope, source / "manifest.bin"]
        runs = source / "runs"
        try:
            run_directory = runs.lstat()
        except FileNotFoundError:
            observed.append((runs, None))
        else:
            if not stat.S_ISDIR(run_directory.st_mode):
                return {"status": "unverified", "reason": "invalid_source_type"}
            observed.append((runs, file_generation(run_directory)))
            paths.extend(runs.iterdir())
        total = 0
        for path in paths:
            info = path.lstat()
            if not stat.S_ISREG(info.st_mode):
                return {"status": "unverified", "reason": "invalid_source_type"}
            total += info.st_size
            if args.max_input_bytes is not None and total > args.max_input_bytes:
                return {"status": "unverified", "reason": "input_limit_exceeded"}
            observed.append((path, file_generation(info)))
        command = [
            args.antfly,
            "storage",
            "verify-directory-index-checkpoint"
            if is_index
            else "verify-directory-checkpoint",
            source,
        ]
        if is_index:
            command.append(envelope)
        command.extend((copy["owner"], keyring))
        if is_index:
            command.extend(
                ("--lsm-scope", copy["lsm_scope"], "--index-name", copy["index_name"])
            )
        if args.max_input_bytes is not None:
            command.extend(("--max-input-bytes", str(args.max_input_bytes)))
        report = native_report(command, args.timeout)
        # The primary checkpoint digest covers its embedded directory.key.
        # Record that component separately while its file generation is pinned
        # so the fleet verifier can join it to independently audited copies.
        if not is_index:
            with envelope.open("rb") as stream:
                envelope_digest = hashlib.file_digest(stream, "sha256").hexdigest()
        if not current_generations(observed):
            return {"status": "unverified", "reason": "source_changed"}
        if report["format"] != copy["format"]:
            return {"status": "unverified", "reason": "unexpected_format"}
        if (
            report["sha256"] != copy["sha256"]
            or (is_index and report["envelope_sha256"] != copy["envelope_sha256"])
            or (
                not is_index
                and report.get("envelope_sha256", envelope_digest) != envelope_digest
            )
        ):
            return {"status": "unverified", "reason": "digest_mismatch"}
        envelope_suites = directory_envelope_ciphers(
            report, bool(getattr(args, "retiring_archive_ciphers", ()))
        )
        if envelope_suites is None:
            return {"status": "unverified", "reason": "archive_cipher_unverified"}
        object_id, key = report["store_id"], report["wrapping_key_id"]
        if (
            not isinstance(key, str)
            or not key
            or not isinstance(object_id, str)
            or not re.fullmatch("[0-9a-f]{32}", object_id)
            or is_index
            and (
                report.get("lsm_scope") != copy["lsm_scope"]
                or report.get("index_name") != copy["index_name"]
            )
        ):
            return {"status": "unverified", "reason": "invalid_identity"}
        manifest_cipher = report["manifest_cipher"]
        counts = directory_cipher_counts(report, RUN_CIPHERS)
        order = {}
        if "run_ids" in report:
            ids = checkpoint_run_ids(report["run_ids"], counts)
            if {f"{run}.tbl" for run in ids} != {path.name for path in paths[2:]}:
                raise ValueError("checkpoint members differ from manifest")
            order["run_ids"] = ids
        if manifest_cipher not in ARCHIVE_CIPHERS or any(
            not valid_cipher_count(count) for count in counts.values()
        ):
            return {"status": "unverified", "reason": "archive_cipher_unverified"}
        if (
            type(report["size_bytes"]) is not int
            or report["size_bytes"] != total
            or sum(counts.values()) != len(paths) - 2
        ):
            return {"status": "unverified", "reason": "incomplete_scan"}
    except (OSError, ValueError, KeyError, TypeError, subprocess.SubprocessError):
        return {"status": "unverified", "reason": "verification_failed"}
    verified_sources[copy["ref"]] = observed
    return retirement_result(
        args,
        copy,
        {
            **envelope_suites,
            "wrapping_key_id": key,
            "object_id": object_id,
            "manifest_cipher": manifest_cipher,
            "run_cipher_counts": counts,
            **order,
            **(
                {
                    field: report[field]
                    for field in ("envelope_sha256", "lsm_scope", "index_name")
                }
                if is_index
                else {"envelope_sha256": envelope_digest}
            ),
        },
    )


def directory_artifact_identity(copy):
    """Use the same positional and optional identifiers for CLI and fleet audits."""
    is_index_wal = copy["format"] == "directory_index_wal"
    is_index_control = copy["format"] == "directory_index_control"
    is_source_control = copy["format"] == "directory_source_control"
    is_wal = copy["format"] == "directory_wal_segment" or is_index_wal
    is_index = copy["format"] == "directory_index_artifact"
    if copy["format"] == "directory_source_artifact":
        command_name, position_fields = (
            "verify-directory-source-artifact",
            ("source_pin",),
        )
    elif is_source_control:
        command_name, position_fields = (
            "verify-directory-source-control",
            ("control_name",),
        )
    elif is_index_control:
        command_name, position_fields = "verify-directory-index-control", ("kind",)
    elif is_index_wal:
        command_name, position_fields = (
            "verify-directory-index-wal",
            ("kind", "generation", "committed_bytes"),
        )
    elif is_wal:
        command_name, position_fields = (
            "verify-directory-wal-segment",
            ("lane", "segment"),
        )
    elif is_index:
        selector = (
            "shard"
            if copy["kind"] in ("exact_vector_block", "source_vector_block")
            else "index_name"
        )
        command_name, position_fields = (
            "verify-directory-index-artifact",
            ("kind", "artifact_id", selector),
        )
    else:
        command_name, position_fields = (
            "verify-directory-manifest",
            ("kind", "manifest_id", "sequence"),
        )
    lsm_scope = copy.get("lsm_scope")
    identity_fields = position_fields
    if lsm_scope is not None:
        identity_fields += ("lsm_scope",) if is_index else ("lsm_scope", "index_name")
    named_index_log = (is_index_wal or is_index_control) and "index_name" in copy
    if named_index_log:
        identity_fields += ("index_name",)
    return command_name, position_fields, identity_fields


def verify_directory_artifact(
    copy, args, source, keyring, profile_generation, verified_sources
):
    is_index_wal = copy["format"] == "directory_index_wal"
    is_index_control = copy["format"] == "directory_index_control"
    is_source_control = copy["format"] == "directory_source_control"
    is_wal = copy["format"] == "directory_wal_segment" or is_index_wal
    is_index = copy["format"] == "directory_index_artifact"
    command_name, position_fields, identity_fields = directory_artifact_identity(copy)
    envelope = args.inventory.parent / copy["envelope"]
    lsm_scope = copy.get("lsm_scope")
    named_index_log = (is_index_wal or is_index_control) and "index_name" in copy
    try:
        observed = [recovery_generation(Path(keyring))]
        if profile_generation is not None:
            observed.append(profile_generation)
        initial, key_stat = source.lstat(), envelope.lstat()
        if not stat.S_ISREG(initial.st_mode) or not stat.S_ISREG(key_stat.st_mode):
            return {"status": "unverified", "reason": "invalid_source_type"}
        if (
            args.max_input_bytes is not None
            and initial.st_size + key_stat.st_size > args.max_input_bytes
        ):
            return {"status": "unverified", "reason": "input_limit_exceeded"}
        observed.extend(
            ((source, file_generation(initial)), (envelope, file_generation(key_stat)))
        )
        if (
            is_index_control
            and copy["kind"] == "hbc_posting"
            and source.name == "CURRENT"
        ):
            marker = source.with_name("AUTHORITY")
            try:
                info = marker.lstat()
            except FileNotFoundError:
                observed.append((marker, None))
            else:
                if (
                    not stat.S_ISREG(info.st_mode)
                    or info.st_size != 32
                    or "authority_sha256" not in copy
                ):
                    raise ValueError("unlisted posting authority")
                observed.append((marker, file_generation(info)))
        command = [
            args.antfly,
            "storage",
            command_name,
            source,
            envelope,
            copy["owner"],
            keyring,
            *(str(copy[field]) for field in position_fields),
        ]
        if lsm_scope is not None:
            command.extend(("--lsm-scope", lsm_scope))
            if not is_index:
                command.extend(("--index-name", copy["index_name"]))
        if named_index_log:
            command.extend(("--index-name", copy["index_name"]))
        if args.max_input_bytes is not None:
            command.extend(("--max-input-bytes", str(args.max_input_bytes)))
        report = native_report(command, args.timeout)
        if not current_generations(observed):
            return {"status": "unverified", "reason": "source_changed"}
        if report["format"] != copy["format"]:
            return {"status": "unverified", "reason": "unexpected_format"}
        if (
            report["sha256"] != copy["sha256"]
            or report["envelope_sha256"] != copy["envelope_sha256"]
        ):
            return {"status": "unverified", "reason": "digest_mismatch"}
        envelope_suites = directory_envelope_ciphers(
            report, bool(getattr(args, "retiring_archive_ciphers", ()))
        )
        if envelope_suites is None:
            return {"status": "unverified", "reason": "archive_cipher_unverified"}
        object_id, key = report["store_id"], report["wrapping_key_id"]
        if (
            not isinstance(key, str)
            or not key
            or not isinstance(object_id, str)
            or not re.fullmatch("[0-9a-f]{32}", object_id)
            or report.get("lsm_scope") != lsm_scope
            or (
                (is_index_wal or is_index_control)
                and report.get("index_name") != copy.get("index_name")
            )
            or any(
                type(report[field]) is not type(copy[field])
                or report[field] != copy[field]
                for field in identity_fields
            )
        ):
            return {"status": "unverified", "reason": "invalid_identity"}
        if copy["format"] == "directory_source_artifact":
            suite = source_artifact_cipher(report)
            counts = {suite: 1}
            details = {
                "source_cipher": suite,
                "logical_bytes": report["logical_bytes"],
                "size_bytes": report["size_bytes"],
            }
        elif is_index_control or is_source_control:
            suite = report["control_cipher"]
            if suite not in WAL_CIPHERS.values():
                return {"status": "unverified", "reason": "archive_cipher_unverified"}
            counts = {suite: 1}
            details = {"control_cipher": suite}
            if is_index_control:
                try:
                    if ("authority_sha256" in copy) != (
                        "authority_sha256" in report
                    ) or copy.get("authority_sha256") != report.get("authority_sha256"):
                        raise ValueError(
                            "posting authority differs from native receipt"
                        )
                    if "authority_sha256" in copy:
                        details["authority_sha256"] = copy["authority_sha256"]
                    details.update(index_control_members(copy, report))
                except ValueError:
                    return {"status": "unverified", "reason": "invalid_identity"}
        elif is_index:
            suite = report["index_cipher"]
            if suite not in RUN_CIPHERS.values():
                return {"status": "unverified", "reason": "archive_cipher_unverified"}
            counts = {suite: 1}
            details = {"index_cipher": suite}
            if "logical_bytes" in report:
                length = report["logical_bytes"]
                if type(length) is not int or not 0 <= length < 2**64:
                    return {"status": "unverified", "reason": "invalid_identity"}
                details["logical_bytes"] = length
            for field in ("admission_checksum", "segment_checksum"):
                if field in report:
                    if not valid_checksum(report[field]):
                        return {"status": "unverified", "reason": "invalid_identity"}
                    details[field] = report[field]
        else:
            names = WAL_CIPHERS if is_wal else MANIFEST_CIPHERS
            counts = directory_cipher_counts(report, names)
            details = {
                ("wal_cipher_counts" if is_wal else "manifest_cipher_counts"): counts
            }
        if any(not valid_cipher_count(count) for count in counts.values()):
            return {"status": "unverified", "reason": "archive_cipher_unverified"}
        if (
            type(report["size_bytes"]) is not int
            or report["size_bytes"] != initial.st_size
            or (is_wal and bool(sum(counts.values())) != bool(initial.st_size))
            or (is_index_wal and (not initial.st_size or "checkpoint_prefix" in report))
            or ((is_index_control or is_source_control) and not initial.st_size)
            or (is_index and not initial.st_size)
            or (
                copy["format"] == "directory_manifest_artifact"
                and (
                    not valid_manifest_frames(copy, counts)
                    or not initial.st_size
                    or (copy["kind"] == "descriptor" and initial.st_size != 64)
                    or (copy["kind"] == "next" and initial.st_size != 56)
                )
            )
        ):
            return {"status": "unverified", "reason": "incomplete_scan"}
    except (OSError, ValueError, KeyError, TypeError, subprocess.SubprocessError):
        return {"status": "unverified", "reason": "verification_failed"}
    verified_sources[copy["ref"]] = observed
    return retirement_result(
        args,
        copy,
        {
            **envelope_suites,
            "wrapping_key_id": key,
            "object_id": object_id,
            **{field: report[field] for field in identity_fields},
            "envelope_sha256": report["envelope_sha256"],
            **details,
        },
    )


RAFT_ARTIFACT_FIELDS = {
    MANAGED_PRIMARY_FORMAT: ("kind", "primary_binding", "file_id"),
    "raft_cohort_snapshot": ("owner", *RAFT_COHORT_IDS, "cohort", "scope"),
    "raft_rotation_capture": (*RAFT_COHORT_IDS, "cohort", "scope", "sequence"),
    "raft_cohort_selection": ("group", "enrollment", "cohort", "file_id"),
}


def snapshot_transfer_keyring(args, profile):
    if profile is None:
        return args.snapshot_transfer_keyring
    return args.keyring_profiles.get(profile, {}).get("keyring")


def verify_raft_retention_artifact(
    copy, args, source, keyring, profile_generation, verified_sources
):
    fmt = copy["format"]
    fields = RAFT_ARTIFACT_FIELDS[fmt]
    is_capture = fmt == "raft_rotation_capture"
    command = [args.antfly, "storage", f"verify-{fmt.replace('_', '-')}", source]
    transfer_profile = copy.get("transfer_recovery_profile")
    recovery_paths = [Path(keyring)]
    field_profile = copy.get("field_recovery_profile")
    if fmt == MANAGED_PRIMARY_FORMAT:
        field = managed_field_keyring(copy, args)
        if field is None:
            return {"status": "unverified", "reason": "missing_recovery_configuration"}
        command.extend((keyring, field, *(copy[field_name] for field_name in fields)))
        recovery_paths.append(Path(field))
    elif fmt == "raft_cohort_snapshot":
        transfer_keyring = snapshot_transfer_keyring(args, transfer_profile)
        if transfer_keyring is None:
            return {"status": "unverified", "reason": "missing_recovery_configuration"}
        command.extend(
            (
                copy["owner"],
                keyring,
                transfer_keyring,
                *(str(copy[field]) for field in fields[1:]),
            )
        )
        recovery_paths.append(Path(transfer_keyring))
    else:
        command.extend((keyring, *(str(copy[field]) for field in fields)))
    identity = {field: copy[field] for field in fields}
    if args.max_input_bytes is not None:
        command.extend(("--max-input-bytes", str(args.max_input_bytes)))

    try:
        initial = source.stat()
        if not (
            stat.S_ISDIR(initial.st_mode)
            if is_capture
            else stat.S_ISREG(initial.st_mode)
        ):
            return {"status": "unverified", "reason": "invalid_source_type"}
        observed = [(source, file_generation(initial))]
        if is_capture:
            observed.extend(
                recovery_generation(source / name) for name in RAFT_CAPTURE_FILES
            )
        observed.extend(
            recovery_generation(path) for path in dict.fromkeys(recovery_paths)
        )
        if (
            transfer_profile is not None
            or field_profile is not None
            or profile_generation is not None
        ):
            observed.append(args.keyring_profiles_generation)
        report = native_report(command, args.timeout)
        if not current_generations(observed):
            return {"status": "unverified", "reason": "source_changed"}
        if report["format"] != fmt or any(
            type(report[field]) is not type(expected) or report[field] != expected
            for field, expected in identity.items()
        ):
            return {"status": "unverified", "reason": "invalid_identity"}
        if report["sha256"] != copy["sha256"]:
            return {"status": "unverified", "reason": "digest_mismatch"}
        detail = {}
        if fmt == "raft_cohort_selection":
            if report["phase"] not in ("selected", "fenced"):
                return {"status": "unverified", "reason": "invalid_identity"}
            detail["phase"] = report["phase"]
        wrappers = []
        for role in RAFT_WRAPPER_ROLES[fmt]:
            validate_wrapper_layers(report[role], role)
            key, cipher = report[role]["wrapping_key_id"], report[role]["cipher"]
            if not isinstance(key, str) or not key or cipher not in ARCHIVE_CIPHERS:
                return {"status": "unverified", "reason": "incomplete_scan"}
            wrapper = {
                "role": role,
                "wrapping_key_id": key,
                **descriptor_fields(report[role]),
            }
            for field in raft_wrapper_cipher_fields(role):
                if field in report[role]:
                    wrapper[field] = report[role][field]
            try:
                raft_wrapper_suites(
                    wrapper, bool(getattr(args, "retiring_archive_ciphers", ()))
                )
            except ValueError:
                return {"status": "unverified", "reason": "archive_cipher_unverified"}
            wrappers.append(wrapper)
    except (OSError, ValueError, KeyError, TypeError, subprocess.SubprocessError):
        return {"status": "unverified", "reason": "verification_failed"}
    verified_sources[copy["ref"]] = observed
    return retirement_result(
        args,
        copy,
        {
            **identity,
            **detail,
            "wrappers": wrappers,
        },
    )


def physical_generations(source, *, ordinary=False):
    pending = [source]
    observed = []
    if ordinary:
        root = source.lstat()
        if not stat.S_ISDIR(root.st_mode):
            raise ValueError("expected an ordinary Raft node directory")
        observed.append((source, file_generation(root)))
        pending = [source / name for name in ORDINARY_STATE_TREES]
    while pending:
        path = pending.pop()
        info = path.lstat()
        if stat.S_ISDIR(info.st_mode):
            for child in path.iterdir():
                if len(observed) + len(pending) >= 65_536:
                    raise ValueError("too many physical generation members")
                pending.append(child)
        elif path == source or not stat.S_ISREG(info.st_mode):
            raise ValueError("unexpected physical generation file type")
        observed.append((path, file_generation(info)))
    return observed


def managed_field_keyring(copy, args):
    profile = copy.get("field_recovery_profile")
    return (
        args.keyring_profiles.get(profile, {}).get("keyring")
        if profile is not None
        else args.field_keyring
    )


def verify_physical_generation(
    copy, args, source, keyring, profile_generation, verified_sources
):
    fmt = copy["format"]
    ordinary = fmt == ORDINARY_STATE_FORMAT
    descriptor = copy["descriptor"]
    if ordinary:
        descriptor = {"cohort": None, "scope": None, **descriptor}
    command = [
        args.antfly,
        "storage",
        f"verify-{fmt.replace('_', '-')}",
        source,
        keyring,
    ]
    recovery_paths = {Path(keyring)}
    field_profile = None
    if not ordinary:
        field_profile = copy.get("field_recovery_profile")
        field = managed_field_keyring(copy, args)
        if field is None:
            return {"status": "unverified", "reason": "missing_recovery_configuration"}
        command.append(field)
        recovery_paths.add(Path(field))

    transfer_profile = None
    if not ordinary or descriptor["snapshots"]:
        transfer_profile = copy.get("transfer_recovery_profile")
        transfer = snapshot_transfer_keyring(args, transfer_profile)
        if transfer is None:
            return {"status": "unverified", "reason": "missing_recovery_configuration"}
        command.append(transfer)
        recovery_paths.add(Path(transfer))
    else:
        command.append("-")
    if args.max_input_bytes is not None:
        command.extend(("--max-input-bytes", str(args.max_input_bytes)))
    wants_cipher = bool(getattr(args, "retiring_archive_ciphers", ()))
    if wants_cipher:
        command.extend(RAFT_DIRECTORY_SCANS.values())
    try:
        observed = physical_generations(source, ordinary=ordinary)
        observed.extend(recovery_generation(path) for path in recovery_paths)
        if (
            profile_generation is not None
            or transfer_profile is not None
            or field_profile is not None
        ):
            observed.append(args.keyring_profiles_generation)
        report = native_report(
            command,
            args.timeout,
            request=json.dumps(descriptor, allow_nan=False).encode(),
        )
        if not current_generations(observed):
            return {"status": "unverified", "reason": "source_changed"}
        if report["format"] != fmt or report["descriptor"] != descriptor:
            return {"status": "unverified", "reason": "invalid_identity"}
        if report["sha256"] != copy["sha256"]:
            return {"status": "unverified", "reason": "digest_mismatch"}
        locations = physical_wrapper_locations(descriptor, ordinary=ordinary)
        scans = (
            {name: report[name] for name in RAFT_DIRECTORY_SCANS}
            if wants_cipher
            else {}
        )
        wrappers = evidence_rows(report["wrappers"])
        for item in wrappers:
            candidate = (item["role"], item["path"])
            key = item["wrapping_key_id"]
            if candidate not in locations or not isinstance(key, str) or not key:
                return {"status": "unverified", "reason": "incomplete_scan"}
            locations.remove(candidate)
        if locations or type(report["files"]) is not int or report["files"] <= 0:
            return {"status": "unverified", "reason": "incomplete_scan"}
    except (OSError, ValueError, KeyError, TypeError, subprocess.SubprocessError):
        return {"status": "unverified", "reason": "verification_failed"}
    verified_sources[copy["ref"]] = observed
    return retirement_result(
        args,
        copy,
        {
            "descriptor": descriptor,
            "files": report["files"],
            "wrappers": wrappers,
            **scans,
        },
    )


def native_primary_ciphers(primary):
    """Require every inspector counter for clearance, even when it is zero."""
    ciphers = set()
    complete = True

    def component(primary, name, fields):
        nonlocal complete
        row = primary.get(name)
        if not isinstance(row, dict):
            complete = False
            return {}
        if row.keys() != fields:
            complete = False
        # A partial scan can still prove a dependency on a known suite.
        return row

    def count(row, name):
        nonlocal complete
        value = row.get(name)
        if not valid_cipher_count(value):
            complete = False
            return 0
        return value

    envelope = primary.get("envelope_cipher")
    if envelope in ARCHIVE_CIPHERS:
        ciphers.add(envelope)
    else:
        complete = False
    checkpoint = component(
        primary, "checkpoint_ciphers", RUN_CIPHERS.keys() | {"manifest_cipher"}
    )
    manifest = checkpoint.get("manifest_cipher")
    if manifest in ARCHIVE_CIPHERS:
        ciphers.add(manifest)
    else:
        complete = False
    for field, suite in RUN_CIPHERS.items():
        if count(checkpoint, field):
            ciphers.add(suite)
    projection = component(
        primary,
        "projection_ciphers",
        PROJECTION_CIPHERS.keys()
        | {"wal_extents", "wal_ciphers", "cipher_free_controls"},
    )
    for field, suite in PROJECTION_CIPHERS.items():
        if count(projection, field):
            ciphers.add(suite)
    count(projection, "cipher_free_controls")
    extents = count(projection, "wal_extents")
    records = component(projection, "wal_ciphers", WAL_CIPHERS.keys())
    for field, suite in WAL_CIPHERS.items():
        if count(records, field):
            # Missing or inconsistent extents cannot clear other suites.
            # Preserve the positive WAL dependency independently.
            ciphers.add(suite)
            if not extents:
                complete = False
    return ciphers, complete


def native_primary_rings(copy, args):
    def select_ring(profile_field, default):
        name = copy.get(profile_field)
        return args.keyring_profiles.get(name, {}).get("keyring") if name else default

    archive_ring = select_ring("recovery_profile", args.archive_keyring)
    primary_ring = select_ring("primary_recovery_profile", args.directory_keyring)
    return archive_ring, primary_ring


def verify_native_primary_archive(copy, args, source, verified_sources):
    wants_cipher = bool(getattr(args, "retiring_archive_ciphers", ()))
    archive_ring, primary_ring = native_primary_rings(copy, args)
    if archive_ring is None or primary_ring is None or args.staging_dir is None:
        return {"status": "unverified", "reason": "missing_recovery_configuration"}

    try:
        initial = source.stat()
        if not stat.S_ISREG(initial.st_mode):
            return {"status": "unverified", "reason": "invalid_source_type"}
        size = initial.st_size
        if args.max_input_bytes is not None and size > args.max_input_bytes:
            return {"status": "unverified", "reason": "input_limit_exceeded"}
        observed = [
            (source, file_generation(initial)),
            recovery_generation(Path(archive_ring)),
            recovery_generation(Path(primary_ring)),
        ]
        if "recovery_profile" in copy or "primary_recovery_profile" in copy:
            observed.append(args.keyring_profiles_generation)
        expected_groups = native_primary_owner_groups(copy["native_primary_owners"])
        with tempfile.TemporaryDirectory(dir=args.staging_dir) as scratch:
            owner_path = Path(scratch) / "owners.json"
            owner_path.write_text(
                json.dumps({"version": 1, "shards": copy["native_primary_owners"]}),
                encoding="utf-8",
            )
            command = [
                args.antfly,
                "--no-agent",
                "backup",
                "inspect",
                "--input",
                source,
                "--keyring",
                archive_ring,
                "--native-primary-keyring",
                primary_ring,
                "--native-primary-owners",
                owner_path,
                "--staging-dir",
                scratch,
            ]
            append_limits(command, args)
            report = native_report(command, args.timeout, scratch=scratch)
        if not current_generations(observed):
            return {"status": "unverified", "reason": "source_changed"}
        if report["completeness"]["scan_complete"] is not True:
            return {"status": "unverified", "reason": "incomplete_scan"}
        # A key scan may finish without a complete logical row inventory.
        # Never carry a partial count into a cold recovery comparison.
        counts_complete = report["completeness"].get("counts_complete", False)
        if type(counts_complete) is not bool:
            raise ValueError("invalid native primary count completeness")
        rows = {}
        if counts_complete:
            count = report["inventory"]["documents"]
            if not valid_cipher_count(count):
                raise ValueError("invalid native primary archive row count")
            rows["row_count"] = count
        inspected = report["source"]
        if inspected["format"] != "native":
            return {"status": "unverified", "reason": "unexpected_format"}
        archive = inspected["archive_protection"]
        if (
            archive["ciphertext_sha256"] != copy["sha256"]
            or archive["ciphertext_size_bytes"] != size
        ):
            return {"status": "unverified", "reason": "digest_mismatch"}
        key, stream = archive["wrapping_key_id"], archive["stream_id"]
        suites = local_archive_ciphers(archive, wants_cipher, require_payload=True)
        if suites is None:
            return {"status": "unverified", "reason": "archive_cipher_unverified"}
        if (
            not isinstance(key, str)
            or not key
            or not re.fullmatch("[0-9a-f]{32}", stream)
        ):
            raise ValueError("invalid authenticated archive identity")
        primaries = inspected["native_primary_protection"]
        seen = set()
        for primary in primaries:
            group, primary_key = primary["group_id"], primary["wrapping_key_id"]
            if (
                type(group) is not int
                or group in seen
                or not isinstance(primary_key, str)
                or not primary_key
                or not re.fullmatch("[0-9a-f]{64}", primary["envelope_sha256"])
            ):
                raise ValueError("invalid authenticated primary identity")
            seen.add(group)
        if seen == expected_groups:
            native_archive_descriptors(
                {**archive, "native_primaries": primaries},
                owners={
                    r["group_id"]: r["owner"] for r in copy["native_primary_owners"]
                },
            )
        if seen != expected_groups:
            return {
                "status": "unverified",
                "reason": "incomplete_native_primary_inventory",
            }
    except (OSError, ValueError, KeyError, TypeError, subprocess.SubprocessError):
        return {"status": "unverified", "reason": "verification_failed"}
    cipher_coverage = {}
    if wants_cipher:
        unclassified = inspected.get("native_cipher_unclassified_artifacts")
        cipher_coverage = {
            "native_unclassified_artifacts": unclassified,
        }

    verified_sources[copy["ref"]] = observed
    return retirement_result(
        args,
        copy,
        {
            **rows,
            **cipher_coverage,
            "scope": (
                "archive_and_native_wrapping_keys_and_classified_ciphers"
                if wants_cipher
                else "archive_and_native_primary_wrapping_keys"
            ),
            "wrapping_key_id": key,
            "object_id": stream,
            **suites,
            "native_primaries": primaries,
        },
    )


def raft_transfer_keys(receipt):
    return tuple(dict.fromkeys(key for _, key in raft_transfer_roles(receipt)))


def match_raft_snapshot(item, receipt):
    """Pin the authenticated WAL owner and Raft cut, including retained hard links."""
    if (
        any(
            type(receipt.get(field)) is not type(item[field])
            or receipt[field] != item[field]
            for field in ("owner", "index", "term")
        )
        or receipt.get("cipher") not in ARCHIVE_CIPHERS
        or type(receipt.get("size_bytes")) is not int
        or receipt["size_bytes"] <= 0
        or any(
            not re.fullmatch("[0-9a-f]{64}", receipt[field])
            for field in ("digest", "ciphertext_digest")
        )
        or not isinstance(receipt.get("wrapping_key_id"), str)
        or not receipt["wrapping_key_id"].strip()
    ):
        raise ValueError("invalid Raft snapshot evidence")
    if item.get("transfer_scope") != receipt.get("transfer_scope"):
        raise ValueError("Raft snapshot transfer scope differs from inventory")
    return raft_transfer_keys(receipt)


def validate_root_evidence(row):
    if (
        any(
            not isinstance(row.get(field), str)
            or not re.fullmatch("[0-9a-f]{64}", row[field])
            or not int(row[field], 16)
            for field in ("namespace", "envelope_sha256")
        )
        or not isinstance(row.get("data_key_id"), str)
        or not re.fullmatch(r"artifact-data:v1:[0-9a-f]{64}", row["data_key_id"])
        or not int(row["data_key_id"][-64:], 16)
        or row.get("envelope_cipher") not in ARCHIVE_CIPHERS
    ):
        raise ValueError("invalid authenticated root envelope")
    counts = row.get("object_cipher_counts")
    if (
        not isinstance(counts, dict)
        or counts.keys() != set(RUN_CIPHERS.values())
        or any(not valid_cipher_count(n) for n in counts.values())
        or any(
            type(row.get(field)) is not int or not 0 <= row[field] < 2**64
            for field in (
                "file_count",
                "verified_object_count",
                "logical_bytes",
                "physical_bytes",
            )
        )
        or sum(counts.values()) != row["verified_object_count"]
        or row["file_count"]
        < row["verified_object_count"] + (3 if row["format"] == "pgwire_spool" else 2)
        or row["logical_bytes"] >= row["physical_bytes"]
        or (not row["verified_object_count"] and row["logical_bytes"])
    ):
        raise ValueError("incomplete authenticated root inventory")


class RootVerificationError(ValueError):
    pass


def authenticate_artifact_root(
    copy, args, root, keyring, profile_generation=None, *, independent=False
):
    """Return only authenticated fields and the inputs to recheck before publication."""
    observed = [recovery_generation(Path(keyring).absolute())]
    if profile_generation is not None:
        observed.append(profile_generation)
    limit = DEFAULT_ROOT_BYTES if args.max_input_bytes is None else args.max_input_bytes
    generation = root_generation(root.absolute(), limit, independent=independent)
    observed.append((root.absolute(), generation))
    command = [
        args.antfly,
        "storage",
        ARTIFACT_ROOTS[copy["format"]][0],
        root,
        copy["namespace"],
        keyring,
    ]
    if args.max_input_bytes is not None:
        command.extend(("--max-input-bytes", str(args.max_input_bytes)))
    report = native_report(command, args.timeout)
    if not current_generations(observed):
        raise RootVerificationError("source_changed")
    if (
        any(
            report[field] != copy[field]
            for field in ("format", "sha256", "namespace", "envelope_sha256")
        )
        or report["file_count"] != generation.files
        or report["physical_bytes"] != generation.size
    ):
        raise RootVerificationError("root_inventory_mismatch")
    proof = {field: report[field] for field in ("format", "sha256", *ROOT_EVIDENCE)}
    proof.update(descriptor_fields(report))
    retained_dependencies(proof, False)
    return proof, observed


def verify_cache_key(copy, args, root, keyring, profile_generation, verified_sources):
    root = root.absolute()
    marker = root / "encrypted-v1" / "lake-range.key"
    ring = Path(keyring).absolute()
    try:
        info = marker.lstat()
        if not stat.S_ISREG(info.st_mode):
            raise ValueError("invalid cache marker")
        if args.max_input_bytes is not None and info.st_size > args.max_input_bytes:
            return {"status": "unverified", "reason": "input_limit_exceeded"}
        observed = [(marker, file_generation(info)), recovery_generation(ring)]
        if profile_generation is not None:
            observed.append(profile_generation)
        # The native verifier hashes exactly the bytes it unlocks under OWNER.lock.
        report = native_report(
            [args.antfly, "storage", "verify-lake-cache-key", root, ring], args.timeout
        )
        if not current_generations(observed):
            return {"status": "unverified", "reason": "source_changed"}
        if report["sha256"] != copy["sha256"] or report["owner"] != copy["owner"]:
            return {"status": "unverified", "reason": "cache_inventory_mismatch"}
        # The authenticated v1 scope fixes the range and inventory cipher.
        evidence = {
            **descriptor_fields(report),
            "scope": report["scope"],
            "revision": report["revision"],
            "owner": report["owner"],
            "wrapping_key_id": report["wrapping_key_id"],
            "envelope_cipher": report["cipher"],
            "payload_cipher": "aes256-gcm",
            "recovery": report["recovery"],
        }
        result = retirement_result(args, copy, evidence)
    except (OSError, ValueError, KeyError, TypeError, subprocess.SubprocessError):
        return {"status": "unverified", "reason": "verification_failed"}
    if result["status"] != "unverified":
        verified_sources[copy["ref"]] = observed
    return result


def verify_artifact_root(
    copy, args, root, keyring, profile_generation, verified_sources
):
    try:
        proof, observed = authenticate_artifact_root(
            copy, args, root, keyring, profile_generation
        )
    except RootVerificationError as exc:
        return {"status": "unverified", "reason": str(exc)}
    except (OSError, ValueError, KeyError, TypeError, subprocess.SubprocessError):
        return {"status": "unverified", "reason": "verification_failed"}
    verified_sources[copy["ref"]] = observed
    return retirement_result(
        args,
        copy,
        {
            **descriptor_fields(proof),
            **{field: proof[field] for field in ROOT_EVIDENCE},
        },
    )


def recovery_keys(copy, args):
    fmt = copy["format"]
    managed = fmt == "managed_afe"
    profile = None
    profile_name = copy.get("recovery_profile")
    profile_generation = None
    if managed:
        if profile_name is None:
            profile = dict(
                archive_keyring=args.archive_keyring,
                options=args.managed_options,
                operator_secret=args.managed_operator_secret,
            )
        else:
            profile = args.managed_profiles.get(profile_name, {})
            if profile:
                profile_generation = args.managed_profiles_generation
        keyring = profile.get("archive_keyring") if all(profile.values()) else None
    elif profile_name is not None:
        keyring = args.keyring_profiles.get(profile_name, {}).get("keyring")
        if keyring is not None:
            profile_generation = args.keyring_profiles_generation
    elif fmt == LAKE_CACHE_FORMAT:
        keyring = getattr(args, "lake_cache_keyring", None)
    elif fmt in ARTIFACT_ROOTS:
        keyring = getattr(args, ARTIFACT_ROOTS[fmt][1], None)
    else:
        keyring = {
            "aflite": args.file_keyring,
            "directory_key": args.directory_keyring,
            "raft_snapshot": args.directory_keyring,
            "directory_primary_checkpoint": args.directory_keyring,
            "directory_index_checkpoint": args.directory_keyring,
            "directory_wal_segment": args.directory_keyring,
            "directory_index_wal": args.directory_keyring,
            "directory_index_control": args.directory_keyring,
            "directory_source_control": args.directory_keyring,
            "directory_source_artifact": args.directory_keyring,
            "directory_manifest_artifact": args.directory_keyring,
            "directory_index_artifact": args.directory_keyring,
            PHYSICAL_FORMAT: args.directory_keyring,
            ORDINARY_STATE_FORMAT: args.directory_keyring,
            MANAGED_PRIMARY_FORMAT: args.directory_keyring,
            "raft_cohort_snapshot": args.directory_keyring,
            "raft_cohort_selection": args.directory_keyring,
            "raft_rotation_capture": getattr(args, "snapshot_transfer_keyring", None),
            "afe": args.archive_keyring,
        }[fmt]
    return keyring, profile_generation, profile


def recovery_authorities(copy, args, managed_cache):
    """Select the same keys as the format verifier before the first scan."""
    fmt = copy["format"]
    if copy.get("disposition") == "destroyed":
        return
    if fmt == "native_repository":
        yield from native_profile(copy, args).values()
        yield args.inventory.parent / copy["signature_set"]
        return
    if fmt == NATIVE_PRIMARY_AFE_FORMAT:
        yield from native_primary_rings(copy, args)
        return
    keyring, _, profile = recovery_keys(copy, args)
    yield keyring
    if profile:
        yield from profile.values()
        if keyring:
            name = copy.get("recovery_profile")
            if name not in managed_cache:
                managed_cache[name] = managed_inputs(profile)[2]
                if not current_generations(managed_cache[name]):
                    raise ValueError("managed authority changed during preflight")
            for path, _ in managed_cache[name]:
                yield path
    if fmt in (PHYSICAL_FORMAT, MANAGED_PRIMARY_FORMAT):
        yield managed_field_keyring(copy, args)
    if (
        fmt in (PHYSICAL_FORMAT, "raft_cohort_snapshot")
        or (fmt == ORDINARY_STATE_FORMAT and copy["descriptor"]["snapshots"])
        or (fmt == "raft_snapshot" and "transfer_scope" in copy)
    ):
        yield snapshot_transfer_keyring(args, copy.get("transfer_recovery_profile"))
    if "snapshot_index" in copy.get("quepaxa_history", {}):
        yield os.environ.get("ANTFLY_QUEPAXA_DATA_SNAPSHOT_KEYRING")


def pin_recovery_authorities(copies, args):
    """Share initial generations across copies, keeping failures per reference."""
    pins, generations, managed_cache = {}, {}, {}
    for copy in copies:
        selected = []
        if "recovery_profile" in copy:
            registry = {
                "native_repository": "native_profiles_generation",
                "managed_afe": "managed_profiles_generation",
            }.get(copy["format"], "keyring_profiles_generation")
            if hasattr(args, registry):
                selected.append(getattr(args, registry))
        if any(
            field in copy
            for field in (
                "field_recovery_profile",
                "transfer_recovery_profile",
                "primary_recovery_profile",
            )
        ) and hasattr(args, "keyring_profiles_generation"):
            selected.append(args.keyring_profiles_generation)
        try:
            for value in recovery_authorities(copy, args, managed_cache):
                if value is None:
                    continue
                path = Path(value).absolute()
                if path not in generations:
                    try:
                        generations[path] = recovery_generation(path)
                    except FileNotFoundError:
                        generations[path] = (path, None)
                selected.append(generations[path])
        except (OSError, ValueError, KeyError, TypeError):
            pins[copy["ref"]] = None
        else:
            pins[copy["ref"]] = tuple(dict.fromkeys(selected))
    return pins


def verify_with_deadline(copy, args, verified_sources, blob_reports):
    # Subprocess timeouts alone exclude staging, receipt decoding, generation
    # checks and cleanup. Apply the per-copy limit to every format at dispatch.
    deadline = time.monotonic() + args.timeout
    pins = args.authority_pins[copy["ref"]]
    if pins is None:
        return {"status": "unverified", "reason": "invalid_recovery_configuration"}
    try:
        if not current_generations(pins):
            return {"status": "unverified", "reason": "source_changed"}
    except OSError:
        return {"status": "unverified", "reason": "source_changed"}
    result = verify(copy, args, verified_sources, blob_reports)
    if time.monotonic() < deadline:
        return result
    verified_sources.pop(copy["ref"], None)
    # A late native repository scan may have populated the shared blob cache.
    # Force subsequent repositories to authenticate those bytes again.
    if copy["format"] == "native_repository":
        blob_reports.clear()
    return {"status": "unverified", "reason": "verification_timeout"}


def verify(copy, args, verified_sources, blob_reports=None):
    fmt = copy["format"]
    source_path = args.inventory.parent / copy["path"]
    if copy.get("disposition") == "destroyed":
        return verify_destruction(copy, args, source_path, verified_sources)
    if fmt == NATIVE_PRIMARY_AFE_FORMAT:
        return verify_native_primary_archive(copy, args, source_path, verified_sources)
    if fmt == "native_repository":
        if blob_reports is None:
            blob_reports = {}
        return verify_native_repository(
            copy, args, source_path, verified_sources, blob_reports
        )
    managed = fmt == "managed_afe"
    wants_cipher = bool(getattr(args, "retiring_archive_ciphers", ()))
    keyring, profile_generation, profile = recovery_keys(copy, args)
    if keyring is None or (
        fmt in ("aflite", "managed_afe") and args.staging_dir is None
    ):
        return {"status": "unverified", "reason": "missing_recovery_configuration"}
    if fmt == LAKE_CACHE_FORMAT:
        return verify_cache_key(
            copy, args, source_path, keyring, profile_generation, verified_sources
        )
    if fmt in ARTIFACT_ROOTS:
        return verify_artifact_root(
            copy, args, source_path, keyring, profile_generation, verified_sources
        )
    if fmt in RAFT_DIRECTORY_FORMATS:
        return verify_physical_generation(
            copy, args, source_path, keyring, profile_generation, verified_sources
        )
    if fmt in (*RAFT_RETENTION_ARTIFACTS, MANAGED_PRIMARY_FORMAT):
        return verify_raft_retention_artifact(
            copy, args, source_path, keyring, profile_generation, verified_sources
        )
    if fmt in ("directory_primary_checkpoint", "directory_index_checkpoint"):
        return verify_directory_checkpoint(
            copy, args, source_path, keyring, profile_generation, verified_sources
        )
    if fmt in (
        "directory_wal_segment",
        "directory_index_wal",
        "directory_index_control",
        "directory_source_control",
        "directory_source_artifact",
        "directory_manifest_artifact",
        "directory_index_artifact",
    ):
        return verify_directory_artifact(
            copy, args, source_path, keyring, profile_generation, verified_sources
        )
    command = [args.antfly]
    transfer_keyring = None
    if fmt == "raft_snapshot":
        command.extend(
            (
                "storage",
                "verify-raft-snapshot",
                source_path,
                copy["owner"],
                keyring,
                str(copy["index"]),
                str(copy["term"]),
            )
        )
        if "transfer_scope" in copy:
            transfer_profile = copy.get("transfer_recovery_profile")
            transfer_keyring = snapshot_transfer_keyring(args, transfer_profile)
            if transfer_profile is not None and transfer_keyring is not None:
                profile_generation = args.keyring_profiles_generation
            if transfer_keyring is None:
                return {
                    "status": "unverified",
                    "reason": "missing_recovery_configuration",
                }
            command.extend(
                (
                    "--transfer-keyring",
                    transfer_keyring,
                    "--transfer-scope",
                    copy["transfer_scope"],
                )
            )
        if args.max_input_bytes is not None:
            command.extend(("--max-input-bytes", str(args.max_input_bytes)))
    elif fmt == "directory_key":
        command.extend(
            (
                "storage",
                "verify-directory-key",
                source_path,
                copy["owner"],
                keyring,
            )
        )
    else:
        physical = fmt == "aflite"
        command.extend(
            (
                "--no-agent",
                "backup",
                "inspect" if physical else "verify",
                "--input",
                source_path,
            )
        )
        if physical:
            command.extend(
                ("--file-keyring", keyring, "--staging-dir", args.staging_dir)
            )
        else:
            command.extend(("--keyring", keyring))
        append_limits(command, args)
    protection = {}
    try:
        initial = source_path.stat()
        if not stat.S_ISREG(initial.st_mode):
            return {"status": "unverified", "reason": "invalid_source_type"}
        if args.max_input_bytes is not None and initial.st_size > args.max_input_bytes:
            return {"status": "unverified", "reason": "input_limit_exceeded"}
        deadline = time.monotonic() + args.timeout
        observed = [
            (source_path, file_generation(initial)),
            recovery_generation(Path(keyring)),
        ]
        if profile_generation is not None:
            observed.append(profile_generation)
        if transfer_keyring is not None:
            observed.append(recovery_generation(Path(transfer_keyring)))
        history = copy.get("quepaxa_history")
        if history is not None:
            if "snapshot_index" in history:
                ring = Path(os.environ["ANTFLY_QUEPAXA_DATA_SNAPSHOT_KEYRING"])
                observed.append(recovery_generation(ring))
            root = source_path.parent.parent.absolute()
            envelopes, required, generations, _ = directory_envelope_members(
                root, track_payloads=True
            )
            package = root / "quepaxa-handoff-archive.v1"
            if (package in generations) != ("snapshot_index" in history):
                return {"status": "unverified", "reason": "history_package_mismatch"}
            if envelopes != {source_path.absolute()} or not required <= envelopes:
                return {
                    "status": "unverified",
                    "reason": "unexpected_history_envelopes",
                }
            observed.extend(generations.items())
            if (
                args.max_input_bytes is not None
                and sum(generation[2] for generation in generations.values())
                > args.max_input_bytes
            ):
                return {"status": "unverified", "reason": "input_limit_exceeded"}
        journal_digest = copy.get("inherited_journal_marker_sha256")
        if journal_digest is not None:
            marker = inherited_journal_marker(source_path.absolute())
            generation = file_generation(marker.lstat())
            independent = marker.with_name("directory.key")
            if (
                marker.resolve(strict=True) != marker
                or generation[2] != 64
                or not path_absent(independent)
                or pin_inventory_file(marker, generation, {})[1] != journal_digest
            ):
                raise ValueError("inherited journal differs from inventory")
            observed.extend(((marker, generation), (independent, None)))
        if fmt in ("aflite", "managed_afe"):
            report = native_report(
                command, deadline - time.monotonic(), scratch=args.staging_dir
            )
        else:
            report = native_report(command, deadline - time.monotonic())
        if (
            journal_digest is not None
            and report.get("expected_inherited_journal_marker_sha256") != journal_digest
        ):
            raise ValueError("journal marker differs from authenticated primary")
        if history is not None:
            replay = native_report(
                [
                    args.antfly,
                    "storage",
                    "verify-quepaxa-history",
                    root,
                    keyring,
                    history["manifest_sha256"],
                ],
                deadline - time.monotonic(),
                request=json.dumps(history["ready"]).encode(),
            )
            if (
                not isinstance(replay, dict)
                or type(replay.get("version")) is not int
                or replay["version"] != 1
                or replay.get("envelope") != report
            ):
                return {"status": "unverified", "reason": "history_envelope_mismatch"}
            actual = {
                field: replay[field]
                for field in ("manifest_sha256", "ready", "node", "voters", "compacted")
            }
            transfer = replay.get("transfer")
            if "snapshot_index" in history:
                if not isinstance(transfer, dict):
                    raise ValueError("missing history transfer")
                actual.update(
                    transfer_scope=transfer["transfer_scope"],
                    snapshot_index=transfer["index"],
                )
                quepaxa_transfer(
                    {"quepaxa_history": history, "quepaxa_transfer": transfer}
                )
            elif transfer is not None:
                raise ValueError("unexpected transfer")
            match_history_pin(copy, {"quepaxa_history": actual})
        if not current_generations(observed):
            return {"status": "unverified", "reason": "source_changed"}
        if fmt == "raft_snapshot":
            if report["sha256"] != copy["sha256"]:
                return {"status": "unverified", "reason": "digest_mismatch"}
            if (
                report["format"] != fmt
                or report["changed"] is not False
                or report["size_bytes"] != initial.st_size
            ):
                return {"status": "unverified", "reason": "invalid_snapshot_receipt"}
            transfer_keys = match_raft_snapshot(copy, report)
            verified_sources[copy["ref"]] = observed
            return retirement_result(
                args,
                copy,
                {
                    field: report[field]
                    for field in (
                        "owner",
                        "index",
                        "term",
                        "digest",
                        "ciphertext_digest",
                        "size_bytes",
                        "wrapping_key_id",
                        "cipher",
                        *(RAFT_TRANSFER_FIELDS if transfer_keys else ()),
                        *(
                            report.keys()
                            & {
                                "envelope_cipher",
                                "transfer_ciphers",
                                "key_dependency",
                                "transfer_dependencies",
                                "transfer_materialization",
                            }
                        ),
                    )
                },
            )
        if fmt == "directory_key":
            if report["format"] != fmt:
                return {"status": "unverified", "reason": "unexpected_format"}
            EnvelopeDependency.check_directory_policy(
                report, path=Path(os.path.abspath(source_path)).parent
            )
            source = report
            object_id, key = source["store_id"], source["wrapping_key_id"]
        elif fmt == "aflite":
            if (
                report["completeness"]["scan_complete"] is not True
                or report["source"]["format"] != "lite"
            ):
                return {"status": "unverified", "reason": "incomplete_scan"}
            source = report["source"]
            protection = source["file_protection"]
            object_id, key = protection["file_id"], protection["wrapping_key_id"]
        else:
            if report["format"] != "afe":
                return {"status": "unverified", "reason": "unexpected_format"}
            source = report
            object_id, key = source["stream_id"], source["wrapping_key_id"]
            protection = source
        if source["sha256"] != copy["sha256"]:
            return {"status": "unverified", "reason": "digest_mismatch"}
        if fmt == "afe":
            payload = report.get("payload_format")
            if payload == "managed_embedded":
                return {"status": "unverified", "reason": "managed_inventory_required"}
            if payload not in PLAIN_AFE_PAYLOADS:
                return {"status": "unverified", "reason": "archive_payload_unverified"}
        elif managed and report.get("payload_format") not in (None, "managed_embedded"):
            return {"status": "unverified", "reason": "unexpected_managed_payload"}
        if (
            not isinstance(key, str)
            or not key
            or not isinstance(object_id, str)
            or not re.fullmatch("[0-9a-f]{32}", object_id)
        ):
            return {"status": "unverified", "reason": "invalid_identity"}
    except (OSError, ValueError, KeyError, TypeError, subprocess.SubprocessError):
        return {"status": "unverified", "reason": "verification_failed"}
    if fmt == "directory_key":
        suites = directory_envelope_ciphers(source, wants_cipher)
    else:
        suites = local_archive_ciphers(protection, wants_cipher)
    if suites is None:
        return {"status": "unverified", "reason": "archive_cipher_unverified"}
    managed_report = {"quepaxa_history": history} if history is not None else {}
    if history is not None and "snapshot_index" in history:
        managed_report["quepaxa_transfer"] = transfer
    if managed:
        try:
            dependencies, recovery_sources = managed_dependencies(
                copy, args.staging_dir, source_path, deadline, profile
            )
            observed.extend(recovery_sources)
            if not current_generations(observed):
                return {"status": "unverified", "reason": "source_changed"}
        except (OSError, ValueError, KeyError, TypeError, subprocess.SubprocessError):
            return {"status": "unverified", "reason": "managed_recovery_failed"}
        if wants_cipher and any(
            field not in table for table in dependencies for field in MANAGED_CIPHERS
        ):
            return {"status": "unverified", "reason": "archive_cipher_unverified"}
        managed_report = {
            "scope": "archive_and_managed_table_wrapping_keys",
            "tables": dependencies,
        }
        if "ordinary_tables" in copy:
            managed_report["ordinary_tables"] = sorted(copy["ordinary_tables"])
    verified_sources[copy["ref"]] = observed
    result = {
        **managed_report,
        "wrapping_key_id": key,
        "object_id": object_id,
    }
    if fmt in ("afe", "aflite", "managed_afe"):
        result["size_bytes"] = initial.st_size
    if fmt == "aflite":
        inventory = report.get("inventory")
        if not isinstance(inventory, dict) or "documents" not in inventory:
            return {"status": "unverified", "reason": "incomplete_scan"}
        result["documents"] = inventory["documents"]
    if (fmt == "afe" or managed) and report.get("payload_format") is not None:
        result["payload_format"] = report["payload_format"]
    if journal_digest is not None:
        result["inherited_journal_marker_sha256"] = journal_digest
    result.update(suites)
    return retirement_result(args, copy, result)


def directory_bindings(item, row):
    """Bind authenticated local directory evidence within and across audits."""
    fmt = item["format"]
    if fmt == NATIVE_PRIMARY_AFE_FORMAT:
        # Native archives authenticate the inner envelope but do not report
        # its store ID. Compare the fields shared with standalone copies.
        owners = {p["group_id"]: p["owner"] for p in item["native_primary_owners"]}
        for primary in row["native_primaries"]:
            digest = primary["envelope_sha256"]
            if not re.fullmatch("[0-9a-f]{64}", digest):
                raise ValueError("invalid native primary envelope digest")
            owner = owners[primary["group_id"]]
            yield digest, ("directory_key", owner, primary["wrapping_key_id"])
        return
    if fmt == "directory_key":
        digest = item["sha256"]
    elif fmt.startswith("directory_") and "envelope_sha256" in row:
        digest = row["envelope_sha256"]
    else:
        return
    owner = item["owner"]
    store = row["object_id"]
    if not re.fullmatch("[0-9a-f]{32}", store):
        raise ValueError("invalid directory store identity")
    yield digest, ("directory_key", owner, row["wrapping_key_id"])
    yield ("store_id", digest), store
    # A rewrap preserves physical identity and owner. An owner may have
    # several retained generations with different store IDs.
    yield ("store_owner", store), owner


def history_bindings(item, row):
    """Match a QuePaxa ready cut across voters and a manifest across mirrors."""
    if "quepaxa_history" in item:
        owner = item["owner"]
        history = item["quepaxa_history"]
        _, catalog, application, group, epoch, _ = owner.split("/")
        # Voters seal a common cut. Their compaction and transfer evidence
        # can vary by manifest, but must agree across mirrors of that manifest.
        yield (
            ("quepaxa_predecessor", catalog, group, epoch),
            (application, history["voters"], history["ready"]),
        )
        yield (
            ("quepaxa_manifest", history["manifest_sha256"]),
            (owner, history, row.get("quepaxa_transfer")),
        )


EMPTY_SHA256 = hashlib.sha256(b"").hexdigest()


def raft_binding(copy):
    """Preserve wrapper assignments, independent of audit and snapshot order."""
    fmt = copy["format"]
    if fmt in RAFT_DIRECTORY_FORMATS:
        descriptor = copy["descriptor"]
        identity = {
            **descriptor,
            "snapshots": {s["path"]: s for s in descriptor["snapshots"]},
        }
        if "historical_checkpoints" in descriptor:
            identity["historical_checkpoints"] = {
                pin["path"]: pin["sequence"]
                for pin in descriptor["historical_checkpoints"]
            }
        wrappers = {
            (w["role"], w["path"]): w["wrapping_key_id"] for w in copy["wrappers"]
        }
    else:
        identity = {field: copy[field] for field in RAFT_ARTIFACT_FIELDS[fmt]}
        if fmt == "raft_cohort_selection":
            identity["phase"] = copy["phase"]
        wrappers = {w["role"]: w["wrapping_key_id"] for w in copy["wrappers"]}
    return fmt, identity, wrappers


def local_copy_bindings(copy):
    """Use identical evidence rules within one inventory and across the fleet."""
    fmt = copy.get("format", "afe")
    if copy["status"] in ("unverified", "destruction_confirmed"):
        return
    if fmt.startswith("directory_"):
        # Each envelope has its own cipher even when a rewrap preserves
        # the encrypted artifact. This also applies to an empty WAL,
        # which has no payload frames to associate with a file digest.
        if "envelope_cipher" in copy:
            envelope = (
                copy["expected_sha256"]
                if fmt == "directory_key"
                else copy["envelope_sha256"]
            )
            yield ("envelope_cipher", envelope), copy["envelope_cipher"]
        if fmt == "directory_key":
            return
    if fmt in (
        "directory_primary_checkpoint",
        "directory_index_checkpoint",
    ):
        # The checkpoint digest covers both the manifest and all run
        # files, even when an audit requested only key dependencies.
        for field in ("manifest_cipher", "run_cipher_counts", "run_ids"):
            if field in copy:
                yield (field, copy["expected_sha256"]), copy[field]
        return
    if fmt == LAKE_CACHE_FORMAT:
        # Different nodes may use the same cache root and owner. Only
        # identical marker bytes must authenticate the same envelope.
        proof = {k: copy[k] for k in LAKE_CACHE_EVIDENCE}
        yield copy["expected_sha256"], (fmt, proof)
        return
    if fmt in ARTIFACT_ROOTS:
        # Rewraps can change every envelope byte without changing the
        # root key. A spool key can also bind different inventory IDs.
        yield ("root_namespace", copy["namespace"]), (fmt, copy["data_key_id"])
        if fmt == "artifact_root":
            yield ("artifact_data", copy["data_key_id"]), copy["namespace"]
        # An envelope may span many generations. Only a complete tree
        # digest pins the payload counts and observed page ciphers.
        yield (
            copy["envelope_sha256"],
            (
                fmt,
                copy["namespace"],
                copy["data_key_id"],
                copy["wrapping_key_id"],
                copy["envelope_cipher"],
            ),
        )
        yield copy["expected_sha256"], (fmt, {k: copy[k] for k in ROOT_EVIDENCE})
        return
    if fmt == "raft_snapshot":
        # An offline voter can retain a different cut. A fleet cannot
        # clear a transfer key if any such inventory checked only WALs.
        yield ("raft_snapshot_transfer_coverage",), "transfer_scope" in copy
        transfer = tuple(copy.get(field) for field in RAFT_TRANSFER_FIELDS)
        if "transfer_scope" in copy:
            # The logical digest covers the cut, witness and transfer
            # bytes before voter-specific WAL encryption. The transfer
            # authenticates its group and scope, independent of the node.
            group = RAFT_SNAPSHOT_OWNER.fullmatch(copy["owner"])[2]
            yield (
                ("raft_snapshot_transfer", copy["digest"]),
                (group, copy["index"], copy["term"], transfer),
            )
            # WAL rewraps and independent voter encryption preserve the
            # authenticated transfer bytes. Compare exact roles and counts,
            # even if the same suites are present under different keys.
            if "transfer_dependencies" in copy:
                yield (
                    ("raft_transfer_dependencies", copy["digest"]),
                    (
                        copy["transfer_materialization"],
                        copy["transfer_dependencies"],
                    ),
                )
            if "transfer_ciphers" in copy:
                yield (
                    ("raft_transfer_ciphers", copy["digest"]),
                    copy["transfer_ciphers"],
                )
        identity = (
            fmt,
            copy["owner"],
            copy["index"],
            copy["term"],
            copy["digest"],
            copy["cipher"],
            *transfer,
        )
        yield (
            copy["expected_sha256"],
            (
                *identity,
                copy["ciphertext_digest"],
                copy["wrapping_key_id"],
                copy["size_bytes"],
            ),
        )
        if "envelope_cipher" in copy:
            yield (
                ("envelope_cipher", copy["expected_sha256"]),
                copy["envelope_cipher"],
            )
        # A header-only rewrap may change the wrapper suite, key and total
        # length but it preserves the encrypted frames and logical cut.
        if copy["ciphertext_digest"] != EMPTY_SHA256:
            yield ("raft_snapshot_payload", copy["ciphertext_digest"]), identity
        return
    if fmt.startswith("directory_"):
        # Rewrapping changes the envelope and wrapping key, not the
        # authenticated store, position or contents of a retained file.
        # An empty WAL has no authenticated frame and shares its digest
        # with every other empty WAL, even across unrelated stores.
        digest = copy["expected_sha256"]
        if fmt == "directory_wal_segment" and digest == EMPTY_SHA256:
            return
        _, _, fields = directory_artifact_identity(copy)
        yield digest, (fmt, copy["object_id"], {k: copy[k] for k in fields})
        for field in (
            "wal_cipher_counts",
            "manifest_cipher_counts",
            "index_cipher",
            "control_cipher",
            "source_cipher",
            "admission_checksum",
            "segment_checksum",
            "logical_bytes",
        ):
            if field in copy:
                yield (field, digest), copy[field]
        if fmt == "directory_index_control":
            # Local control references may differ. Compare authenticated
            # membership independent of the order of segment descriptors.
            yield (
                ("control_members", digest),
                (
                    copy["active_extent"],
                    copy["sealed_extents"],
                    {(s["generation"], s.get("shard")): s for s in copy["segments"]},
                ),
            )
        return
    if fmt in RAFT_ARTIFACT_FIELDS or fmt in RAFT_DIRECTORY_FORMATS:
        digest = copy["expected_sha256"]
        yield digest, raft_binding(copy)
        if fmt in RAFT_DIRECTORY_FORMATS:
            for name in (*RAFT_DIRECTORY_SCANS, "files"):
                if name in copy:
                    yield (name, digest), copy[name]
        for wrapper in copy["wrappers"]:
            role = wrapper["role"]
            member = wrapper["path"] if fmt in RAFT_DIRECTORY_FORMATS else None
            for field in raft_wrapper_cipher_fields(role):
                if field in wrapper:
                    yield (field, digest, role, member), wrapper[field]
        return
    if fmt in BACKUP_FORMATS:
        yield from retained_archive_bindings(copy, fmt, local=True)


def retention_conflict(copies, results):
    seen = {}
    for item, row in zip(copies, results, strict=True):
        if row["status"] in ("unverified", "destruction_confirmed"):
            continue
        for claims in (directory_bindings, history_bindings):
            for identity, binding in claims(item, row):
                if seen.setdefault(identity, binding) != binding:
                    return "conflicting_directory_evidence"
        for identity, binding in local_copy_bindings(row):
            if seen.setdefault(identity, binding) != binding:
                return "conflicting_retained_evidence"
    return None


def mark_unverified(result, reason):
    identity = {
        field: result[field]
        for field in (
            "ref",
            "format",
            "expected_sha256",
            "recovery_profile",
            "transfer_recovery_profile",
            "field_recovery_profile",
            "primary_recovery_profile",
        )
        if field in result
    }
    result.clear()
    result.update(identity, status="unverified", reason=reason)


def native_repository_members(root):
    """Snapshot the flat manifest and blob namespaces of a local repository."""
    manifests = root / "manifests"
    blobs = root / "blobs" / "sha256"
    observed = []
    for path in (root, manifests, blobs.parent, blobs):
        info = path.lstat()
        if not stat.S_ISDIR(info.st_mode):
            raise ValueError("expected physical repository directories")
        observed.append((path, file_generation(info)))

    def digests(path):
        entries = set()
        for member in path.iterdir():
            info = member.lstat()
            digest = repository_member_digest(member, info)
            if digest is None:
                observed.append((member, file_generation(info)))
            else:
                entries.add(digest)
        return entries

    return digests(manifests), digests(blobs), observed


def reconcile_native_repositories(
    repositories, snapshots, copies, results, inventory_dir
):
    by_ref = {result["ref"]: result for result in results}
    standalone_blobs = {}
    for copy, result in zip(copies, results, strict=True):
        if (
            copy["format"] == "afe"
            and "disposition" not in copy
            and result["status"] != "unverified"
        ):
            path = (inventory_dir / copy["path"]).absolute()
            if path.name == copy["sha256"]:
                standalone_blobs.setdefault(path.parent, set()).add(path.name)

    coverage = []
    for root, entries in repositories.items():
        report = {"path": str(root)}
        coverage.append(report)
        snapshot = snapshots[root]
        if snapshot is None:
            report.update(status="unverified", reason="invalid_repository_layout")
            continue
        manifests, blobs, observed = snapshot
        try:
            stable = current_generations(observed)
        except OSError:
            stable = False
        if not stable:
            report.update(status="unverified", reason="repository_contents_changed")
            continue
        declared = {copy["sha256"] for copy in entries if "disposition" not in copy}
        report.update(manifest_count=len(manifests), blob_count=len(blobs))
        if manifests != declared:
            report.update(
                status="unverified",
                reason="incomplete_repository_manifests",
                unlisted_manifest_count=len(manifests - declared),
                missing_manifest_count=len(declared - manifests),
            )
            continue
        checked = [by_ref[copy["ref"]] for copy in entries]
        if any(result["status"] == "unverified" for result in checked):
            report.update(status="unverified", reason="unverified_repository_manifest")
            continue
        covered = {
            wrapper["content_sha256"]
            for result in checked
            for wrapper in result.get("wrappers", ())
        }
        covered.update(standalone_blobs.get(root / "blobs" / "sha256", ()))
        if blobs != covered:
            report.update(
                status="unverified",
                reason="incomplete_repository_blobs",
                unlisted_blob_count=len(blobs - covered),
                missing_blob_count=len(covered - blobs),
            )
        else:
            report["status"] = "verified"
    return coverage


def directory_envelope_members(root, *, track_payloads=False):
    """Snapshot physical directories, envelopes and enrollment markers."""
    if root.resolve(strict=True) != root:
        raise ValueError("expected a physical directory envelope root")
    directories = [root]
    generations = {}
    snapshot_files = set()
    envelopes = set()
    required = set()
    while directories:
        directory = directories.pop()
        info = directory.lstat()
        if not stat.S_ISDIR(info.st_mode):
            raise ValueError("expected a physical directory")
        generations[directory] = file_generation(info)
        with os.scandir(directory) as members:
            for item in members:
                member = directory / item.name
                # Account for every name under a voter snapshot root. Only
                # retained/ can contain children. An unexpected subdirectory
                # cannot be satisfied by a regular-file verification receipt.
                snapshot_entry = directory.name == "snapshots" or (
                    directory.name == "retained"
                    and directory.parent.name == "snapshots"
                )
                if snapshot_entry and not (
                    directory.name == "snapshots"
                    and item.name == "retained"
                    and item.is_dir(follow_symlinks=False)
                ):
                    snapshot_files.add(member)
                dependencies = enrollment_envelopes(member)
                if dependencies or item.name == "directory.key":
                    info = item.stat(follow_symlinks=False)
                    if not stat.S_ISREG(info.st_mode):
                        raise ValueError(
                            "expected a physical envelope or enrollment marker"
                        )
                    generations[member] = file_generation(info)
                    if item.name == "directory.key":
                        envelopes.add(member)
                    required.update(dependencies)
                elif item.is_dir(follow_symlinks=False):
                    directories.append(member)
                elif not item.is_file(follow_symlinks=False):
                    raise ValueError("unexpected directory envelope root member")
                elif (
                    snapshot_entry
                    or track_payloads
                    or directory.name in INDEX_DIRECTORIES
                    or item.name.endswith(VECTOR_SUFFIXES)
                    or "indexes" in directory.parts
                ):
                    required.update(secondary_envelopes(member))
                    generations[member] = file_generation(
                        item.stat(follow_symlinks=False)
                    )
    return envelopes, required, generations, snapshot_files


def raft_snapshot_members(root, copies, inventory_dir):
    """Bind physical snapshot paths to the ordinary voter WAL owner."""
    root = Path(os.path.abspath(root))
    voters = {}
    declared = {}
    for item in copies:
        if (
            item["format"] not in ("raft_snapshot", "directory_key")
            or "disposition" in item
        ):
            continue
        path = Path(os.path.abspath(inventory_dir / item["path"]))
        if not path.is_relative_to(root):
            continue
        if item["format"] == "directory_key":
            if path.parts[-3:] == (
                "raft-log",
                "state-wal",
                "directory.key",
            ) and RAFT_SNAPSHOT_OWNER.fullmatch(item["owner"]):
                snapshots = path.parents[2] / "snapshots"
                if not snapshots.is_relative_to(root):
                    raise ValueError("Raft WAL audit root excludes sibling snapshots")
                voters[snapshots] = item["owner"]
        else:
            if path in declared or ".." in Path(item["path"]).parts:
                raise ValueError("duplicate or ambiguous Raft snapshot path")
            declared[path] = item
    for path, item in declared.items():
        retained = path.parent.name == "retained"
        directory = path.parent.parent if retained else path.parent
        if directory not in voters:
            continue
        valid_name = (
            re.fullmatch("[0-9a-fA-F]{64}[.]snap", path.name)
            if retained
            else path.name == f"state-{item['index']}-{item['term']}.snap"
        )
        if not valid_name or voters[directory] != item["owner"]:
            raise ValueError("Raft snapshot differs from voter directory")
    return voters, declared


def check_vector_coverage(root, generations, copies, results, inventory_dir):
    """Reconcile native files in the same physical walk as envelope coverage."""
    inventory = VectorInventory()
    aggregates = set()
    for item, row in zip(copies, results, strict=True):
        if "disposition" in item or row["status"] == "unverified":
            continue
        source = inventory_dir / item["path"]
        path = Path(os.path.abspath(source))
        if item["format"] in MOUNTED_TREES:
            if not (path.is_relative_to(root) or root.is_relative_to(path)):
                continue
            if source.resolve(strict=True) != path:
                raise ValueError("ambiguous generation root")
            # Ordinary Raft evidence covers only its declared subtrees.
            aggregate = MOUNTED_TREES[item["format"]](path, item, row)
            aggregates.update(aggregate.trees)
        elif path.is_relative_to(root) and (identity := native_member(path)):
            if (
                path not in generations
                or path in inventory.members
                or source.resolve(strict=True) != path
            ):
                raise ValueError("missing or duplicate vector inventory path")
            inventory.register(path, identity, item, row)
    inventory.validate()
    for path, generation in generations.items():
        # Whole-generation receipts already authenticate their own trees.
        if aggregates and any(parent in aggregates for parent in path.parents):
            continue
        if posting_authority(path) and inventory.authorities.get(path) is None:
            raise ValueError("unlisted posting authority")
        if identity := native_member(path):
            info = path.lstat()
            if not stat.S_ISREG(info.st_mode) or file_generation(info) != generation:
                raise ValueError("vector member changed during inventory")
            inventory.check_file(path, identity, info.st_size)


def check_secondary_coverage(root, generations, copies, results, inventory_dir):
    inventory = SecondaryInventory()
    for item, result in zip(copies, results, strict=True):
        if "disposition" in item:
            continue
        source = inventory_dir / item["path"]
        if Path(os.path.abspath(source)).is_relative_to(root):
            inventory.register(inventory_dir, item, result)
    inventory.verify(generations)


def reconcile_directory_envelopes(snapshots, copies, results, inventory_dir):
    declared = {}
    for copy, result in zip(copies, results, strict=True):
        if copy["format"] == "directory_key" and "disposition" not in copy:
            source = inventory_dir / copy["path"]
            path = Path(os.path.abspath(source))
            declared.setdefault(path, []).append((source, result))
    coverage = []
    by_ref = {item["ref"]: result for item, result in zip(copies, results, strict=True)}
    scopes = directory_scope_members(
        snapshots, inventory_dir, copies, tree_formats=MOUNTED_TREES
    )
    for root, snapshot in snapshots.items():
        report = {"path": str(root)}
        coverage.append(report)
        if snapshot is None:
            report.update(
                status="unverified", reason="invalid_directory_envelope_layout"
            )
            continue
        try:
            stable = directory_envelope_members(root) == snapshot
        except (OSError, ValueError, RuntimeError):
            stable = False
        if not stable:
            report.update(
                status="unverified", reason="directory_envelope_contents_changed"
            )
            continue
        envelopes, required, generations, snapshot_files = snapshot
        members = scopes[root]
        receipts = [by_ref[item["ref"]] for item in members]
        try:
            check_vector_coverage(root, generations, members, receipts, inventory_dir)
        except (ValueError, OSError, RuntimeError):
            report.update(status="unverified", reason="incomplete_vector_inventory")
            continue
        try:
            check_secondary_coverage(
                root, generations, members, receipts, inventory_dir
            )
            digest = secondary_commitment(root, inventory_dir, members, by_ref)
            if digest is not None:
                report["secondary_index_sha256"] = digest
        except (ValueError, OSError, RuntimeError):
            report.update(status="unverified", reason="incomplete_secondary_inventory")
            continue
        try:
            voters, payloads = raft_snapshot_members(root, members, inventory_dir)
            # Each retained name needs its own receipt even if it is still
            # hard-linked to the current file. Rewrap can split those links.
            required_files = {
                p
                for p in snapshot_files
                if p.parent in voters or p.parent.parent in voters
            }
            if not required_files <= payloads.keys() or any(
                p.resolve(strict=True) != p for p in payloads
            ):
                raise ValueError("missing Raft snapshot receipt")
        except (ValueError, OSError, RuntimeError):
            report.update(status="unverified", reason="incomplete_raft_snapshots")
            continue
        if voters or payloads:
            refs = {item["ref"] for item in payloads.values()}
            report["raft_snapshot_refs"] = sorted(refs)
            if any(
                row["status"] == "unverified" and row["ref"] in refs for row in receipts
            ):
                report.update(status="unverified", reason="unverified_raft_snapshot")
                continue
        report["envelope_count"] = len(envelopes)
        listed = {
            Path(os.path.abspath(inventory_dir / item["path"]))
            for item in members
            if item["format"] == "directory_key"
        }
        duplicates = {path for path in listed if len(declared[path]) != 1}
        inherited = set()
        for path in envelopes & listed:
            if not any(
                "inherited_journal_marker_sha256" in row for _, row in declared[path]
            ):
                continue
            marker = inherited_journal_marker(path)
            if marker in generations:
                inherited.add(marker.with_name("directory.key"))
        # A separate table enrollment always requires its own journal key.
        if inherited:
            for marker in generations:
                if marker.name.endswith(".enrolled"):
                    inherited.difference_update(enrollment_envelopes(marker))
        differences = {
            "unlisted_envelopes": envelopes - listed,
            "missing_envelopes": listed - envelopes,
            "duplicate_envelopes": duplicates,
            "missing_enrollment_envelopes": required - envelopes - inherited,
        }
        if any(differences.values()):
            report.update(status="unverified", reason="incomplete_directory_envelopes")
            report.update(
                (field, sorted(str(path.relative_to(root)) for path in paths))
                for field, paths in differences.items()
                if paths
            )
        elif not envelopes:
            report.update(status="unverified", reason="empty_directory_envelope_root")
        elif any(declared[path][0][1]["status"] == "unverified" for path in envelopes):
            report.update(status="unverified", reason="unverified_directory_envelope")
        else:
            try:
                exact_paths = all(
                    declared[path][0][0].resolve(strict=True) == path
                    for path in envelopes
                )
            except (OSError, ValueError, RuntimeError):
                exact_paths = False
            if exact_paths:
                report["status"] = "verified"
            else:
                report.update(
                    status="unverified", reason="unexpected_directory_envelope_path"
                )
    return coverage


def reconcile_index_control_members(copies, results, inventory_dir=None):
    # Fleet replay can run without the original volume. Compare the native
    # paths lexically within the declared inventory, without dereferencing
    # paths on the auditor's host.
    def physical_path(item):
        return Path(os.path.abspath((inventory_dir or Path()) / item["path"]))

    linked = {}
    physical_wals = {}
    for copy, result in zip(copies, results, strict=True):
        if "control_ref" in copy:
            linked.setdefault(copy["control_ref"], []).append((copy, result))
        if copy["format"] == "directory_index_wal" and "disposition" not in copy:
            physical_wals.setdefault(physical_path(copy), []).append((copy, result))

    identity_fields = (
        "index_name",
        "envelope_sha256",
        "envelope_cipher",
        "object_id",
        "wrapping_key_id",
    )
    for copy, control in zip(copies, results, strict=True):
        if copy["format"] != "directory_index_control" or "disposition" in copy:
            continue
        members = linked.get(copy["ref"], ())
        if control["status"] != "unverified" and physical_path(copy).name == "CURRENT":
            # Even a zero-byte commitment reserves the active filename.
            # A standalone receipt cannot override its CURRENT binding.
            for extent in [*control["sealed_extents"], control["active_extent"]]:
                path = wal_member_path(
                    physical_path(copy), copy["kind"], extent["generation"]
                )
                for entry, result in physical_wals.get(path, ()):
                    if (
                        not extent["committed_bytes"]
                        or entry.get("control_ref") != copy["ref"]
                    ):
                        mark_unverified(control, "index_control_wal_path_mismatch")
                        mark_unverified(result, "index_control_wal_path_mismatch")
        if control["status"] != "unverified":
            expected_wals = {
                e["generation"]: e["committed_bytes"]
                for e in [*control["sealed_extents"], control["active_extent"]]
                if e["committed_bytes"]
            }
            expected_segments = {
                (segment["generation"], segment.get("shard")): segment
                for segment in control["segments"]
            }
            wals = [
                (entry, member)
                for entry, member in members
                if entry["format"] == "directory_index_wal"
            ]
            segments = [
                (entry, member)
                for entry, member in members
                if entry["format"] == "directory_index_artifact"
            ]

            def matches(inventory_entry, member, kind):
                return (
                    member["status"] != "unverified"
                    and member["kind"] == kind
                    and inventory_entry["owner"] == copy["owner"]
                    and all(
                        member.get(field) == control.get(field)
                        for field in identity_fields
                    )
                )

            actual_wals = {
                wal["generation"]: wal["committed_bytes"]
                for entry, wal in wals
                if matches(entry, wal, control["kind"])
            }
            segment_kind = CONTROL_SEGMENT_KINDS[control["kind"]]
            actual_segments = {
                (segment["artifact_id"], segment.get("shard")): segment
                for entry, segment in segments
                if matches(entry, segment, segment_kind)
            }
            if expected_wals != actual_wals or len(actual_wals) != len(wals):
                mark_unverified(control, "index_control_extent_mismatch")
            elif (
                expected_segments.keys() != actual_segments.keys()
                or len(actual_segments) != len(segments)
                or any(
                    type(actual_segments[identity].get(field))
                    is not type(descriptor[field])
                    or actual_segments[identity][field] != descriptor[field]
                    for identity, descriptor in expected_segments.items()
                    for field in (
                        "logical_bytes",
                        "admission_checksum",
                        "segment_checksum",
                    )
                    if field in descriptor
                )
            ):
                mark_unverified(control, "index_control_segment_mismatch")
            else:
                for _, member in members:
                    member["control_ref"] = copy["ref"]
                continue
        for _, member in members:
            if member["status"] != "unverified":
                mark_unverified(member, "index_control_unverified")


def main(argv=None):
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument(
        "inventory", type=Path, help="JSON inventory of immutable retained copies"
    )
    parser.add_argument(
        "--destruction-records",
        type=Path,
        help="independently trusted JSON records for confirmed copy destruction",
    )
    parser.add_argument(
        "--retiring-key",
        dest="retiring_keys",
        action="append",
        default=[],
        help="exact wrapping key ID, KMS key ARN or artifact data_key_id (repeat per ID)",
    )
    parser.add_argument(
        "--retiring-archive-cipher",
        dest="retiring_archive_ciphers",
        action="append",
        choices=RETIREMENT_CIPHERS,
        default=[],
        help="authenticated backup payload cipher to retire (repeat for each cipher)",
    )
    parser.add_argument(
        "--require-key-descriptors",
        action="store_true",
        help="require native v1 descriptors for verified Lite file, archive, native primary, directory, artifact root, lake cache, Raft snapshot, cohort, managed primary and physical generation envelopes",
    )
    parser.add_argument("--archive-keyring", help="authorized AFE recovery keyring")
    parser.add_argument(
        "--keyring-profiles",
        dest="keyring_profiles_path",
        type=Path,
        help="trusted JSON map of keyrings for individual AFE, Lite and directory envelope copies",
    )
    parser.add_argument(
        "--native-catalog-keyring",
        help="authorized native backup catalog recovery keyring",
    )
    parser.add_argument(
        "--native-recovery-profiles",
        type=Path,
        help="trusted JSON map of named native repository recovery profiles",
    )
    parser.add_argument(
        "--manifest-openssl-library",
        help="trusted OpenSSL 3.5+ library for native backup attestations",
    )
    parser.add_argument(
        "--directory-keyring", help="authorized directory envelope recovery keyring"
    )
    parser.add_argument(
        "--snapshot-transfer-keyring",
        help="authorized Raft snapshot transfer keyring",
    )
    parser.add_argument(
        "--field-keyring", help="authorized managed Raft primary field keyring"
    )
    parser.add_argument(
        "--lake-cache-keyring", help="external lake range cache wrapping keyring"
    )
    parser.add_argument(
        "--artifact-keyring", help="filesystem artifact root recovery keyring"
    )
    parser.add_argument(
        "--spool-keyring", help="logical replication spool recovery keyring"
    )
    parser.add_argument("--file-keyring", help="authorized Lite recovery keyring")
    parser.add_argument(
        "--managed-options", help="trusted JSON protected table recovery options"
    )
    parser.add_argument(
        "--managed-operator-secret",
        help="path to the 32-byte protected table operator secret",
    )
    parser.add_argument(
        "--managed-recovery-profiles",
        type=Path,
        help="trusted JSON map of named managed recovery profiles",
    )
    parser.add_argument(
        "--staging-dir", help="protected scratch for physical database inspection"
    )
    parser.add_argument("--antfly", default="antfly", help="Antfly CLI executable")
    parser.add_argument(
        "--timeout", type=int, default=3600, help="per-copy timeout in seconds"
    )
    parser.add_argument(
        "--max-input-bytes", type=int, help="per-copy native input limit"
    )
    parser.add_argument(
        "--max-expanded-bytes", type=int, help="per-copy native expansion limit"
    )
    parser.add_argument(
        "--require-complete-native-repositories",
        action="store_true",
        help="require evidence for every manifest and blob in each listed local repository",
    )
    parser.add_argument(
        "--directory-envelope-root",
        type=Path,
        action="append",
        default=[],
        help="require evidence for each directory.key and ordinary encrypted Raft voter snapshot in a stopped or immutable root",
    )
    args = parser.parse_args(argv)
    if any(
        limit is not None and limit <= 0
        for limit in (args.max_input_bytes, args.max_expanded_bytes)
    ):
        parser.error("byte limits must be positive")
    if any(not key.strip() for key in args.retiring_keys) or args.timeout <= 0:
        parser.error("supply nonempty key IDs and a positive timeout")
    if not args.retiring_keys and not args.retiring_archive_ciphers:
        parser.error("supply a retiring key or archive cipher")
    retiring_keys = list(dict.fromkeys(args.retiring_keys))
    args.retiring_keys = frozenset(retiring_keys)
    args.retirement_targets = RetirementTargets(args.retiring_keys)
    started_at = audit_timestamp()
    try:
        inventory_generation = recovery_generation(args.inventory.absolute())
        raw = inventory_generation[0].read_bytes()
        copies = inventory(raw)
    except (OSError, ValueError) as exc:
        print(f"Invalid retention inventory ({exc})", file=sys.stderr)
        return 2
    repositories = {}
    repository_snapshots = {}
    if args.require_complete_native_repositories:
        for copy in copies:
            if copy["format"] == "native_repository":
                root = (args.inventory.parent / copy["path"]).absolute()
                repositories.setdefault(root, []).append(copy)
        if not repositories:
            parser.error("repository coverage requires a native_repository entry")
        for root in repositories:
            try:
                repository_snapshots[root] = native_repository_members(root)
            except (OSError, ValueError):
                repository_snapshots[root] = None
    directory_snapshots = {}
    for root in dict.fromkeys(
        Path(os.path.abspath(path)) for path in args.directory_envelope_root
    ):
        try:
            directory_snapshots[root] = directory_envelope_members(root)
        except (OSError, ValueError, RuntimeError):
            directory_snapshots[root] = None
    try:
        require_secondary_roots(copies, args.inventory.parent, directory_snapshots)
    except ValueError as exc:
        parser.error(str(exc))
    records_path = args.destruction_records
    args.destruction_records = {}
    if records_path is not None:
        try:
            (
                args.destruction_records,
                args.destruction_records_generation,
                records_digest,
            ) = load_destruction_records(records_path)
        except (OSError, ValueError) as exc:
            print(f"Invalid destruction records ({exc})", file=sys.stderr)
            return 2
    args.managed_profiles, args.native_profiles, args.keyring_profiles = {}, {}, {}
    try:
        if args.managed_recovery_profiles is not None:
            args.managed_profiles, args.managed_profiles_generation = (
                load_recovery_profiles(
                    args.managed_recovery_profiles,
                    {"archive_keyring", "options", "operator_secret"},
                )
            )
        if args.native_recovery_profiles is not None:
            args.native_profiles, args.native_profiles_generation = (
                load_recovery_profiles(
                    args.native_recovery_profiles,
                    {"catalog_keyring", "shard_keyring", "policy"},
                )
            )
        if args.keyring_profiles_path is not None:
            args.keyring_profiles, args.keyring_profiles_generation = (
                load_recovery_profiles(args.keyring_profiles_path, {"keyring"})
            )
    except (OSError, ValueError) as exc:
        print(f"Invalid recovery profiles ({exc})", file=sys.stderr)
        return 2
    args.authority_pins = pin_recovery_authorities(copies, args)
    verified_sources = {}
    blob_reports = {}
    results = [
        {
            "ref": c["ref"],
            "format": c["format"],
            "expected_sha256": c["sha256"],
            **{
                field: c[field]
                for field in (
                    "recovery_profile",
                    "transfer_recovery_profile",
                    "field_recovery_profile",
                    "primary_recovery_profile",
                )
                if field in c
            },
            **verify_with_deadline(c, args, verified_sources, blob_reports),
        }
        for c in copies
    ]
    report = {"inventory_sha256": hashlib.sha256(raw).hexdigest(), "copies": results}

    def reconcile_coverage():
        if args.require_complete_native_repositories:
            report["repository_coverage"] = reconcile_native_repositories(
                repositories,
                repository_snapshots,
                copies,
                results,
                args.inventory.parent,
            )
        if directory_snapshots:
            report["directory_envelope_coverage"] = reconcile_directory_envelopes(
                directory_snapshots, copies, results, args.inventory.parent
            )

    # Exhaustive root walks can outlive an input keyring, signature or
    # recovery policy. Check all sources after those walks, including
    # inputs outside the roots. Recompute affected verdicts on failure.
    reconcile_coverage()
    changed = False
    for result in results:
        source = verified_sources.get(result["ref"])
        if source is None:
            continue
        try:
            if current_generations(source) and current_generations(
                args.authority_pins[result["ref"]]
            ):
                continue
        except OSError:
            pass
        mark_unverified(result, "source_changed")
        changed = True
    if changed:
        reconcile_coverage()
    reconcile_index_control_members(copies, results, args.inventory.parent)

    statuses = {r["status"] for r in results}
    for field in ("repository_coverage", "directory_envelope_coverage"):
        statuses.update(root["status"] for root in report.get(field, ()))
    if records_path is not None:
        report["destruction_records_sha256"] = records_digest
    if len(retiring_keys) == 1:
        report["retiring_key"] = retiring_keys[0]
    elif retiring_keys:
        report["retiring_keys"] = retiring_keys
    if args.retiring_archive_ciphers:
        report["retiring_archive_ciphers"] = list(
            dict.fromkeys(args.retiring_archive_ciphers)
        )
    # Keep per-copy dependencies visible even if the aggregate evidence
    # disagrees. A verified replacement cannot clear a conflicting mirror.
    if reason := retention_conflict(copies, results):
        statuses.add("unverified")
        report["reason"] = reason
    try:
        stable_inventory = current_generations([inventory_generation])
    except OSError:
        stable_inventory = False
    if not stable_inventory:
        statuses.add("unverified")
        report["reason"] = "inventory_changed"
    has_dependencies = bool(
        statuses.intersection(("requires_key", "uses_retiring_archive_cipher"))
    )
    status = (
        "unverified"
        if "unverified" in statuses
        else "retirement_dependency"
        if has_dependencies
        else "verified_clear"
    )
    report.update(
        audit="retained-backup-keys",
        started_at=started_at,
        completed_at=audit_timestamp(),
        status=status,
    )
    print(json.dumps(report, sort_keys=True))
    return 2 if status == "unverified" else int(has_dependencies)


if __name__ == "__main__":
    if len(sys.argv) > 1 and sys.argv[1] == "--managed-restore-worker":
        print(json.dumps(managed_restore(*sys.argv[2:])))
        raise SystemExit(0)
    raise SystemExit(main())
