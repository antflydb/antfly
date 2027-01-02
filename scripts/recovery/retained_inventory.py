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

"""Validate retained copy identities and discover directory and consensus artifacts."""

import json
import os
import re
import stat
from pathlib import Path

from recovery import quepaxa_siblings
from recovery.authority import open_pinned, read_bytes
from recovery.native_return import (
    RETURN_FILES,
    validate_inventory_item as validate_return_inventory,
)
from recovery.standby_inventory import (
    PLAINTEXT_METADATA,
    TOPOLOGY,
    credential_member,
    validate_captures,
)
from recovery.standby_seed import SEEDS
from recovery.envelope_rotation import validate_checkpoint_journal
from recovery.manifest_trust import policy_binding, trust_pin
from recovery.replica_directories import (
    STANDALONE_METADATA_OWNER,
    WORKFLOW_ROLES,
    live_table_root,
    replica_wal_path,
    table_owners,
    raft_catalog_location,
    standalone_metadata_store,
    validate_workflow_inventory,
    ISSUER_JOBS,
    job_sibling,
    jobs_present,
)
from recovery.quepaxa_journals import REBUILD_PENDING, SELECTOR_NAME, transfer_member
from recovery.quepaxa import (
    CATALOG_APP,
    CATALOG_GROUP,
    catalog_snapshot_owner,
    initial_catalog_root,
    metadata_role,
    parse_consensus_owner,
    require_ready_cut,
    quepaxa_position,
)
from recovery.archives import managed_table_inventory
from recovery.evidence import (
    canonical_json_sha256,
    auth_root_id,
    validate_data_root,
    validate_voter_generation,
    enrollment_envelopes,
    pin_inventory_file,
    inherited_journal_marker,
    table_primary,
    mutable_table_primary,
    frozen_checkpoint,
    file_generation,
    unique_fields,
)
from recovery.index_controls import (
    repair_candidate,
    SECONDARY_INDEX_VERSION,
    WAL_CONTROLS,
    WAL_RECEIPTS,
    wal_store,
    CONTROL_SEGMENT_KINDS,
    INDEX_DIRECTORIES,
    vector_file_candidate,
    secondary_envelopes,
    validate_authority_pin,
    SOURCE_CONTROL_NAMES,
)
from recovery.managed_generations import (
    check_voter_binding,
    managed_snapshot_owners,
    track_managed_member,
)
from recovery.key_dependency import (
    require_no_checkpoint_pins,
    restore_spool_paths,
    valid_source_pin,
    valid_name,
    valid_nonempty_pin,
    quepaxa_generation,
    quepaxa_package_digest,
    quepaxa_transfer,
    raft_return_binding,
    RAFT_SNAPSHOT_OWNER,
    valid_transfer_scope,
    validate_wal_owner,
    NATIVE_PRIMARY_AFE_FORMAT,
    NATIVE_RETURN_BUNDLE_FORMAT,
    RAFT_TRANSFER_CUT,
    RAFT_TRANSFER_FORMAT,
    validate_raft_transfer_cut,
    physical_wrapper_locations,
    RAFT_RETENTION_ARTIFACTS,
    PHYSICAL_FORMAT,
    ORDINARY_STATE_FORMAT,
    RAFT_DIRECTORY_FORMATS,
    MANAGED_PRIMARY_FORMAT,
    RETAINED_FORMATS,
)


MANIFEST_KINDS = (
    "journal",
    "checkpoint",
    "descriptor",
    "next",
    "sealed",
    "wal_protection",
    "unlogged_protection",
    "wal_current",
    "wal_checkpoint",
    "wal_replay",
)
INDEX_ARTIFACT_KINDS = (
    "text_segment",
    "leann_graph",
    "active_index_root",
    "index_generation",
    "index_repair",
    "index_rebuild_cursor",
    "exact_vector_block",
    "source_vector_block",
    "hbc_posting_segment",
    "lsm_run",
    "directory_run",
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
LAKE_CACHE_FORMAT = "lake_cache_key"
ARTIFACT_ROOTS = {
    "artifact_root": ("verify-artifacts", "artifact_keyring"),
    "pgwire_spool": ("verify-pgwire-spool", "spool_keyring"),
    "workflow_artifacts": ("verify-workflow-artifacts", "workflow_keyring"),
}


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


def require_generation_pin(copy):
    """Match the selector and snapshot to the WAL owner, never a staging directory."""
    pin = quepaxa_generation(copy)
    if pin is None or not isinstance(copy.get("owner"), str):
        raise ValueError("missing QuePaxa generation pin or owner")
    quepaxa_package_digest(copy)
    incarnation, application, group, epoch, node, role = parse_consensus_owner(
        copy["owner"]
    )
    path = Path(copy["path"])
    if "catalog_owner" in pin:
        if (
            (application, group, epoch, role) != (CATALOG_APP, CATALOG_GROUP, 1, "wal")
            or node != pin["catalog_node"]
            or catalog_snapshot_owner(incarnation) != pin["catalog_owner"]
            or ".." in path.parts
            or path.parts[-3:] != ("quepaxa-wal-" + pin["id"], "wal", "directory.key")
        ):
            raise ValueError("catalog WAL owner or path differs from the selector")
        return
    voter = f"node-{node}" + (f"-quepaxa-epoch-{epoch}" if epoch != 1 else "")
    parent = (voter,) if pin["id"] is None else (voter, "quepaxa-wal-" + pin["id"])
    suffix = (*parent, "wal", "directory.key")
    if (
        role != "wal"
        or (pin["id"] is None and epoch <= 1)
        or not application
        or metadata_role(copy["owner"]) is not None
        or group != pin["group"]
        or ".." in path.parts
        or path.parts[-len(suffix) :] != suffix
        or (
            len(path.parts) > len(suffix)
            and path.parts[-len(suffix) - 1].startswith("group-")
            and path.parts[-len(suffix) - 1] != f"group-{group}"
        )
    ):
        raise ValueError("QuePaxa generation path or owner differs from pin")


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
    require_ready_cut(ready)
    if type(pin["node"]) is not int or not 0 < pin["node"] < 2**64:
        raise ValueError("invalid QuePaxa history identity")
    if "snapshot_index" in pin and (
        not valid_transfer_scope(pin["transfer_scope"])
        or type(pin["snapshot_index"]) is not int
        or not 0 < pin["snapshot_index"] <= ready["cut"]["index"]
    ):
        raise ValueError("invalid QuePaxa transfer pin")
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


def quepaxa_cut_bindings(item):
    """Bind validated journal and archive observations independently of paths or keys."""
    if "quepaxa_history" in item:
        _, catalog, application, group, epoch, _ = item["owner"].split("/")
        history = item["quepaxa_history"]
        yield (
            ("quepaxa_predecessor", catalog, group, epoch),
            (application, history["voters"], history["ready"]),
        )
    elif "quepaxa_generation" in item:
        _, catalog, application, group, epoch, _ = item["owner"].split("/")
        pin = item["quepaxa_generation"]
        for name in ("snapshot", "cut"):
            index = pin[name + "_index"]
            if index is not None:
                yield (
                    ("quepaxa_position", catalog, group, epoch, index),
                    (application, pin[name + "_hash"]),
                )


def predecessor_conflicts(bindings):
    """Compare committed prefixes and seal bounds across independent inventories."""
    groups = {}
    for key, value in bindings.items():
        position = quepaxa_position(key, value)
        if position is None:
            continue
        _, catalog, group, epoch = key[:4]
        groups.setdefault((catalog, group), []).append(
            (int(epoch), key[0] == "quepaxa_predecessor", position, value[0], key)
        )
    for cuts in groups.values():
        if len(cuts) < 2:
            continue
        # ReplicaLog.prefixHash retains original entry epochs on handoff.
        # An inherited snapshot can predate the receiving epoch, but its
        # prefix must agree with every observation of the same index.
        prefixes = {}
        minimum = None
        for epoch, sealed, (index, prefix), application, _ in sorted(cuts):
            # Process snapshots before the seal at the same epoch. Every
            # intervening epoch requires at least one additional seal slot.
            if (
                application != cuts[0][3]
                or prefixes.setdefault(index, prefix) != prefix
                or (sealed and minimum is not None and index - epoch < minimum)
            ):
                yield from (item[4] for item in cuts)
                break
            if minimum is None or index - epoch > minimum:
                minimum = index - epoch


def match_history_pin(copy, row):
    if "quepaxa_generation" in copy or "quepaxa_generation" in row:
        require_generation_pin(copy)
        for field in ("quepaxa_generation", "quepaxa_package_sha256"):
            if copy[field] != row.get(field):
                raise ValueError("QuePaxa generation replay differs from inventory")
        # Type-check the observed fields too. True must never stand in for 1.
        quepaxa_transfer(row)
        return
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


def pin_primary_root(root, pins, root_id):
    if root.resolve(strict=True) != root:
        raise ValueError("expected a physical standalone root")
    identity = root / "root_identity.checkpoint"
    for path in (root, identity):
        observed = file_generation(path.lstat())
        if pins.setdefault(path, observed) != observed:
            raise ValueError("standalone root changed during collection")
    validate_data_root(root, pins, {}, root_id)


def reject_pending_publication(store, family):
    for marker in (
        ".antfly-generation-publication-v2",
        ".antfly-generation-publication-v2.tmp",
    ):
        try:
            (store / marker).lstat()
        except FileNotFoundError:
            continue
        raise ValueError(f"pending {family} publication")


def pin_workflow_mounts(rosters, copies):
    """Cover siblings outside the narrow per-role WAL and envelope walks."""
    declared = {
        Path(copy["path"])
        for copy in copies
        if copy["format"] == "directory_key" and "disposition" not in copy
    }
    pins = {}
    for roster in rosters:
        root = Path(roster["root"])
        pin_primary_root(root, pins, roster["session_owner"].rsplit("/", 1)[1])
        with os.scandir(root) as children:
            for item in children:
                if any(
                    item.name.startswith(name + ".restore-stage-")
                    for name in WORKFLOW_ROLES
                ):
                    raise ValueError("pending standalone workflow generation")
                if item.name not in WORKFLOW_ROLES:
                    continue
                store = root / item.name
                if (
                    not item.is_dir(follow_symlinks=False)
                    or store / "directory.key" not in declared
                ):
                    raise ValueError("unlisted standalone workflow directory")
                pins[store] = file_generation(store.lstat())
                reject_pending_publication(store, "standalone workflow")
    return pins


def pin_inventory_mount(root, pins):
    """An unavailable volume blocks retirement even if the path later returns."""
    try:
        generation = file_generation(root.lstat())
    except FileNotFoundError:
        # Preserve structured results for all physical copies. No generation
        # can satisfy this audit pin, including a replacement mount.
        pins[root] = None
        return False
    if pins.setdefault(root, generation) != generation:
        pins[root] = None
        return False
    return True


def validate_standalone_mounts(copies, key_descriptors, mount_pins, *, audit=False):
    roots = set()
    for copy in copies:
        if copy["format"] != "directory_key" or "disposition" in copy:
            continue
        path = Path(copy["path"])
        root = path.parent
        owner = copy["owner"]
        metadata = owner == STANDALONE_METADATA_OWNER
        if metadata != standalone_metadata_store(root):
            if (
                not owner.startswith("antfly/metadata-raft/")
                or raft_catalog_location(root, owner) is None
            ):
                raise ValueError("standalone metadata owner differs from location")
        root_id = auth_root_id(owner)
        if root_id is None and not metadata:
            continue
        family = "standalone metadata" if metadata else "auth directory"
        if (
            key_descriptors is False
            or path.name != "directory.key"
            or path.anchor != "/"
            or ".." in path.parts
            or str(path) != copy["path"]
            or root in roots
        ):
            raise ValueError(f"invalid {family} inventory or missing key descriptors")
        roots.add(root)
        if mount_pins is not None:
            # Rotation and publication must still fail immediately on a lost
            # account volume. Only the inventory auditor reports lost copies.
            if audit and not pin_inventory_mount(root, mount_pins):
                continue
            if metadata:
                if root.resolve(strict=True) != root:
                    raise ValueError("expected a physical standalone metadata root")
                generation = file_generation(root.lstat())
                if mount_pins.setdefault(root, generation) != generation:
                    raise ValueError("standalone metadata changed during inventory")
            else:
                pin_primary_root(root, mount_pins, root_id)
            mount_pins.setdefault(root.parent, file_generation(root.parent.lstat()))
            with os.scandir(root.parent) as children:
                if any(
                    c.name.startswith(root.name + ".restore-stage-") for c in children
                ):
                    raise ValueError(f"pending {family} generation")
            reject_pending_publication(root, family)


def validate_job_inventory(copies, base, pins, key_descriptors, *, audit=False):
    """Link each issuer to its physical parent and the same recovery profile."""
    expected = {}
    found = {}
    for copy in copies:
        if copy["format"] != "directory_key" or "disposition" in copy:
            continue
        path = Path(os.path.abspath(base / copy["path"]))
        store = path.parent
        profile = copy.get("recovery_profile")
        if store.name in ISSUER_JOBS:
            if path in found or key_descriptors is False:
                raise ValueError(
                    "expected unique authenticated artifact reprocess envelope"
                )
            found[path] = copy["owner"], profile
        sibling = job_sibling(store, copy["owner"])
        if sibling is None:
            continue
        root, target = sibling
        key = root / target.path / "directory.key"
        if key in expected:
            raise ValueError("ambiguous artifact reprocess parent")
        expected[key] = target.owner, profile
    if any(expected.get(key) != identity for key, identity in found.items()):
        raise ValueError("artifact reprocess key differs from issuer mount")
    if pins is None:
        return
    for path in expected:
        store, root = path.parent, path.parent.parent
        # Pin absence as well. Creating an issuer changes the parent directory.
        if not pin_inventory_mount(root, pins):
            if not audit:
                raise ValueError("missing or changed artifact reprocess mount")
            continue
        if jobs_present(root, store.name):
            if path not in found:
                raise ValueError("unlisted artifact reprocess directory")
            pins.setdefault(store, file_generation(store.lstat()))
            reject_pending_publication(store, "artifact reprocess")
        elif path in found:
            raise ValueError("missing artifact reprocess directory")


def inventory(
    raw,
    *,
    key_descriptors=None,
    mount_pins=None,
    base=Path(),
    audit=False,
    retained_returns=None,
):
    manifest = json.loads(raw, object_pairs_hook=unique_fields)
    if (
        not isinstance(manifest, dict)
        or type(manifest.get("version")) is not int
        or manifest["version"] != 1
    ):
        raise ValueError("expected inventory version 1")
    copies = manifest.get("copies")
    require_no_checkpoint_pins(manifest, None)
    if not isinstance(copies, list) or not copies:
        raise ValueError("expected a nonempty copies array")
    seen = set()
    signers = {}
    for i, copy in enumerate(copies):
        if not isinstance(copy, dict) or any(
            not isinstance(copy.get(k), str) or not copy[k].strip()
            for k in ("ref", "format", "path", "sha256")
        ):
            raise ValueError(f"invalid copy at index {i}")
        if quepaxa_siblings.FIELD in manifest or quepaxa_siblings.FIELD in copy:
            raise ValueError("QuePaxa sibling evidence belongs to directory coverage")
        fmt = copy["format"]
        require_no_checkpoint_pins(copy, fmt)
        if "native_return" in copy:
            if fmt != "raft_snapshot":
                raise ValueError("unexpected native Raft return binding")
            raft_return_binding(copy)
        if fmt not in RETAINED_FORMATS or not re.fullmatch(
            "[0-9a-f]{64}", copy["sha256"]
        ):
            raise ValueError(f"invalid format or SHA-256 at index {i}")
        validate_authority_pin(copy)
        if (
            "managed_checkpoint_journal" in copy
            or "managed_checkpoint_verification" in copy
        ):
            validate_checkpoint_journal(copy, key_descriptors=key_descriptors)
        if "quepaxa_generation" in copy:
            if (
                fmt != "directory_key"
                or "disposition" in copy
                or "inherited_journal_marker_sha256" in copy
            ):
                raise ValueError("unexpected QuePaxa generation pin")
            require_generation_pin(copy)
        elif "quepaxa_package_sha256" in copy or (
            fmt == "directory_key"
            and Path(copy["path"]).parent.parent.name.startswith("quepaxa-wal-")
        ):
            raise ValueError("missing QuePaxa generation pin")
        if "quepaxa_voter_generation" in copy:
            if (
                "disposition" in copy
                or initial_catalog_root(Path(copy["path"]), copy) is None
            ):
                raise ValueError("unexpected QuePaxa voter generation")
            validate_voter_generation(copy["quepaxa_voter_generation"])
        if ("catalog_recovery_profile" in copy) != (
            "catalog_owner" in copy.get("quepaxa_generation", {})
        ):
            raise ValueError(
                "catalog keyring requires a selected catalog and vice versa"
            )
        if "quepaxa_catalog_snapshot" in copy:
            raise ValueError("a catalog receipt must come from native verification")
        if fmt == "native_repository" and "disposition" not in copy:
            generation, pair = policy_binding(trust_pin(copy))
            if signers.setdefault(generation, pair) != pair:
                raise ValueError("conflicting native repository verifier keys")
        elif "manifest_trust" in copy:
            raise ValueError("unexpected native manifest trust pin")
        if "secondary_index_version" in copy and (
            type(copy["secondary_index_version"]) is not int
            or copy["secondary_index_version"] != SECONDARY_INDEX_VERSION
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
            fmt
            not in ("raft_snapshot", NATIVE_RETURN_BUNDLE_FORMAT, RAFT_TRANSFER_FORMAT)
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
            "catalog_recovery_profile": ("directory_key",),
        }.items():
            if key in copy and (
                fmt not in formats
                or "disposition" in copy
                or not isinstance(copy[key], str)
                or not copy[key].strip()
            ):
                raise ValueError(f"invalid {key} at index {i}")
        if fmt in RAFT_DIRECTORY_FORMATS and "disposition" not in copy:
            physical_wrapper_locations(
                copy.get("descriptor"), ordinary=fmt == ORDINARY_STATE_FORMAT
            )
        if "managed_raft_binding" in copy:
            if key_descriptors is False:
                raise ValueError("managed Raft binding requires key descriptors")
            check_voter_binding(copy, Path(copy["path"]))
        if "disposition" in copy:
            if copy["disposition"] != "destroyed" or "recovery_profile" in copy:
                raise ValueError(f"invalid destruction disposition at index {i}")
            continue
        if fmt == NATIVE_RETURN_BUNDLE_FORMAT:
            validate_return_inventory(copy)
        if fmt == RAFT_TRANSFER_FORMAT:
            if copy.keys() - {
                "ref",
                "format",
                "path",
                "sha256",
                "recovery_profile",
                *RAFT_TRANSFER_CUT,
            } or not valid_nonempty_pin(copy["sha256"]):
                raise ValueError("unexpected standalone Raft transfer inventory")
            validate_raft_transfer_cut(copy)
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
                "manifest_sha256",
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
        if fmt in SEEDS and not valid_name(copy.get("generation")):
            raise ValueError("invalid standby seed generation")
        if fmt == LAKE_CACHE_FORMAT and not valid_cache_owner(copy.get("owner")):
            raise ValueError(f"invalid lake cache owner at index {i}")
        if fmt == "workflow_artifacts" and not valid_name(copy.get("owner")):
            raise ValueError(f"invalid workflow session owner at index {i}")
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
            or (copy["manifest_id"] == 0)
            != (copy["kind"] == "sealed" or copy["kind"] in WAL_RECEIPTS)
            or (copy["manifest_id"] == 0 and copy.get("sequence") != 0)
            or type(copy.get("sequence")) is not int
            or not 0 <= copy["sequence"] < 2**64
            or (copy["kind"] == "next" and copy["sequence"] <= copy["manifest_id"])
            or not re.fullmatch("[0-9a-f]{64}", copy["envelope_sha256"])
        ):
            raise ValueError(
                f"invalid manifest identity or envelope digest at index {i}"
            )
        if fmt == "directory_manifest_artifact" and copy["kind"] in WAL_RECEIPTS:
            wal_store(Path(copy["path"]), copy["kind"])
        if fmt == "directory_index_artifact":
            if (
                copy.get("kind") not in INDEX_ARTIFACT_KINDS
                or type(copy.get("artifact_id")) is not int
                or not 0 <= copy["artifact_id"] < 2**64
                or (
                    copy["kind"]
                    in ("active_index_root", "index_generation", "index_repair")
                    and copy["artifact_id"] != 0
                )
                or not re.fullmatch("[0-9a-f]{64}", copy["envelope_sha256"])
            ):
                raise ValueError(
                    f"invalid index artifact identity or envelope digest at index {i}"
                )
            if copy["kind"] in ("directory_run", "index_repair"):
                if "index_name" in copy or "shard" in copy:
                    raise ValueError(f"unexpected directory run selector at index {i}")
            elif copy["kind"] in ("exact_vector_block", "source_vector_block"):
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
        if fmt == "directory_index_checkpoint" and not valid_nonempty_pin(
            copy["envelope_sha256"]
        ):
            raise ValueError(f"invalid index checkpoint envelope digest at index {i}")
        if (
            fmt in ("directory_primary_checkpoint", "directory_index_checkpoint")
            and "manifest_sha256" in copy
            and not valid_nonempty_pin(copy["manifest_sha256"])
        ):
            raise ValueError(f"invalid checkpoint manifest digest at index {i}")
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
    # A physical transfer can have separately named retained links. The
    # same pathname cannot also stand for a different voter or retained copy.
    if any(row["format"] == RAFT_TRANSFER_FORMAT for row in copies):
        paths = {}
        for row in copies:
            path = os.path.abspath(base / row["path"])
            previous = paths.setdefault(path, row)
            if previous is not row and RAFT_TRANSFER_FORMAT in (
                previous["format"],
                row["format"],
            ):
                raise ValueError("duplicate Raft transfer path")
    # Do not let retained links silently fall back to outer-only evidence.
    transfer_modes = {
        "transfer_scope" in copy
        for copy in copies
        if copy["format"] in ("raft_snapshot", RAFT_TRANSFER_FORMAT)
        and "disposition" not in copy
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
    if manifest.get("standalone_workflows") and key_descriptors is False:
        raise ValueError(
            "standalone workflow audit requires key descriptors and WAL coverage"
        )
    validate_captures(copies, mount_pins, manifest.get("standby_roots", {}))
    validate_standalone_mounts(copies, key_descriptors, mount_pins, audit=audit)
    rosters = manifest.get("standalone_workflows", [])
    validate_workflow_inventory(rosters, copies)
    validate_job_inventory(copies, base, mount_pins, key_descriptors, audit=audit)
    if rosters and mount_pins is not None:
        mount_pins.update(pin_workflow_mounts(rosters, copies))
    if "retained_quepaxa_returns" in manifest:
        from . import retained_return

        if retained_returns is None or key_descriptors is not True:
            raise ValueError(
                "retained donors require key descriptors and fleet recovery"
            )
        plans = manifest[retained_return.FIELD]
        retained_return.require_donors(plans, copies)
        retained_returns.update(plans)
    return copies


def frozen_enrollment_markers(path):
    """Return the physical enrollment files shared by audit and restart."""
    if frozen_checkpoint(path):
        if path.parent.name.endswith(".generation-images"):
            return path / "manifest.bin", path / "generation-image.json"
        return (path / "manifest.bin",)
    if (
        path.name.startswith("table-db.frozen-import-")
        and mutable_table_primary(path)
        and ".restore-stage-" not in path.name
    ):
        return (path.with_name(path.name + ".enrolled"),)
    return ()


def _retained_table_roles(groups, generations):
    for path in generations:
        frozen = True
        if (
            path.parent in groups
            and path.name != "table-db"
            and mutable_table_primary(path)
        ):
            group = path.parent
        elif path.parent.parent in groups and frozen_checkpoint(path):
            group = path.parent.parent
        else:
            continue
        markers = frozen_enrollment_markers(path)
        if markers:
            required = enrollment_envelopes(markers[0])
            if not required or any(marker not in generations for marker in markers):
                raise ValueError(f"incomplete frozen table enrollment: {path}")
        else:
            # Generation exchange keeps the source owner, but each
            # physical pair needs its own keys and journal inventory.
            frozen = path.name.startswith("table-db.frozen-import-")
            required = path / "directory.key", path / "change_journal/directory.key"
        for index, envelope in enumerate(required):
            if envelope not in generations:
                raise ValueError("missing retained table envelope")
            yield group, frozen, index, envelope


def retained_table_envelopes(backend, root_id, groups, generations):
    """Derive history from a pinned walk, restricted to declared table groups."""
    result = {}
    owners = {}
    for group, frozen, index, envelope in _retained_table_roles(groups, generations):
        key = group, frozen
        if key not in owners:
            owners[key] = table_owners(
                backend, root_id, int(group.name.removeprefix("group-")), frozen=frozen
            )
        result[envelope] = owners[key][index]
    return dict(sorted(result.items()))


def restore_spool_commitment(base, members, receipts):
    """Bind scoped spool evidence to the same directory coverage at fleet replay."""
    entries = {}
    for item in members:
        receipt = receipts[item["ref"]]
        if "restore_spools" not in receipt:
            continue
        key = Path(os.path.abspath(base / item["path"]))
        if (
            item["format"] != "directory_key"
            or key.name != "directory.key"
            or not live_table_root(key.parent)
        ):
            raise ValueError("invalid restore spool primary")
        entries[item["ref"]] = receipt["restore_spools"]
    return canonical_json_sha256(entries) if entries else None


RESTORE_SOURCE = re.compile(
    r"table-db\.restore-source-([0-9a-f]{64})(\.materializing)?"
)


RESTORE_DECODER_STAGE = re.compile(
    r"table-db\.restore-source-([0-9a-f]{64})\.restore-stage-0-\1"
)
PRIMARY_SPOOL = ".restore-primary-spool"
VECTOR_SPOOL = ".restore-vector-spool"
# FileCipher seals an empty scope marker with a 24-byte salt and a GCM tag.
PRIMARY_MARKER_BYTES = 24 + 16


def primary_spool_member(path):
    """Track all encrypted parts, even outside a full payload walk."""
    if PRIMARY_SPOOL in path.parts[-3:] or VECTOR_SPOOL in path.parts[-3:]:
        return True
    if (
        path.parent.name == "legacy-manifest"
        and path.parents[1].name.startswith("table-db.restore-source-")
    ) or (
        "logical-inputs" in path.parts[-3:]
        and any(p.startswith("table-db.restore-source-") for p in path.parts[-4:])
    ):
        return True
    # A released decoder or materialization is a tombstone. Include even
    # unrecognized immediate children so a stale payload cannot be hidden by
    # omitting it from the envelope-only inventory or the mounted projection.
    if path.parent.name.startswith("table-db.restore-source-"):
        if path.name == "progress-primary.enc" or RESTORE_SOURCE.fullmatch(
            path.parent.name
        ):
            return True
    if path.name not in {
        "directory.key",
        "directory.key.next",
        "restore-source.scope",
        "restore-source.released",
        "restore-source.native-manifest",
    }:
        return False
    parent = path.parent
    source = parent.parent if parent.name == "files" else parent
    return source.name.startswith("table-db.restore-source-")


def restore_primary_envelopes(generations):
    """Bind physical decoder keys across the durable rename and publication.

    The transfer progress key belongs to the live table. The encrypted LSM
    parts have an independent directory key that moves with the files.
    Only the engine can authenticate scope.enc and the payload on resume.
    """
    for tree in generations:
        # primaryCipher uses writeAtomic. Its unpublished envelope may
        # require a different key, even before the spool marker is written.
        if tree.name == "directory.key.next" and primary_spool_member(tree):
            raise ValueError("pending restore decoder key")
        if tree.name != PRIMARY_SPOOL:
            if tree.name == "progress-primary.enc" and tree.parent.name.startswith(
                "table-db.restore-source-"
            ):
                # The tree may already have moved out of the work directory.
                files = tree.parent / "files"
                if files in generations and files / PRIMARY_SPOOL not in generations:
                    raise ValueError("missing materializing primary spool")
            continue
        decoder = tree.parent
        pending = decoder.name == "files"
        source = decoder.parent if pending else decoder
        match = RESTORE_SOURCE.fullmatch(source.name)
        if pending:
            if (
                not match
                or not match[2]
                or (
                    source in generations
                    and source / "source.spool.key" not in generations
                )
            ):
                raise ValueError("unbound materializing primary spool")
        else:
            if not match:
                match = RESTORE_DECODER_STAGE.fullmatch(source.name)
            elif match[2]:
                raise ValueError("misplaced primary spool")
        if not match or not live_table_root(source.parent / "table-db"):
            raise ValueError("invalid primary spool location")

        key = decoder / "directory.key"
        marker = tree / "scope.enc"
        active = decoder / "restore-source.scope"
        if (
            key not in generations
            or decoder / "restore-source.released" in generations
            or marker not in generations
            or generations[marker][2] != PRIMARY_MARKER_BYTES
            or not stat.S_ISREG(marker.lstat().st_mode)
        ):
            raise ValueError("incomplete primary spool enrollment")
        if not pending or active in generations:
            manifest = decoder / "restore-source.native-manifest"
            if (
                active not in generations
                or generations[active][2] != 32
                or pin_inventory_file(active, generations[active], {})[0]
                != bytes.fromhex(match[1])
                or manifest not in generations
                or not generations[manifest][2]
                or not stat.S_ISREG(manifest.lstat().st_mode)
            ):
                raise ValueError("invalid primary spool publication")
        yield source.parent, match[1], key


def _check_rewrite_frame(source, scope, generations):
    try:
        from blake3 import blake3
    except ImportError as exc:
        raise ValueError("rewrite frame verification requires blake3") from exc

    def check_header(path, magic, minimum):
        with open_pinned([(path, generations[path])]) as (stream, size):
            if size < minimum or stream.read(len(magic)) != magic:
                raise ValueError("invalid protected rewrite frame header")

    receipt = source / "rewrite-frame.receipt"
    payload = source / "rewrite-frame.ref3"
    directory = source / "rewrite-frame.directory"
    if (
        source / "restore-source.scope" not in generations
        or source / "restore-source.released" in generations
        or source / "directory.key" not in generations
        or payload not in generations
        or receipt not in generations
        or generations[receipt][2] != 112
    ):
        raise ValueError("incomplete rewrite frame enrollment")

    # Match rewrite_tail_spool.Receipt and its chunked directory flag.
    raw = read_bytes([(receipt, generations[receipt])], limit=112)
    encoded = int.from_bytes(raw[72:76], "little")
    chunked = bool(encoded >> 31)
    total = encoded & 0x7FFFFFFF
    progress = int.from_bytes(raw[76:80], "little")
    if (
        raw[:32] != scope
        or blake3(raw[:80]).digest() != raw[80:]
        or not int.from_bytes(raw[32:40], "little")
        or not 0 < total <= (256 if chunked else 16) * 1024**2
        or progress > total
        or (chunked and directory not in generations)
    ):
        raise ValueError("invalid rewrite frame receipt")
    # A reset can leave an empty frame at zero progress. An unacknowledged
    # suffix can survive a crash. Check only the committed lower bound.
    if progress or generations[payload][2]:
        blocks = (progress + 65535) // 65536
        check_header(payload, b"AFSRC01\x02", 56 + progress + 40 * blocks)
    if directory in generations:
        check_header(directory, b"AFDMCK04", 80)


def rewrite_frame_owners(generations):
    """Resolve retained rewrite files to the live target, never the decoder.

    The engine authenticates the disposable frame when resuming. Inventory
    pins its generation and checks the receipt's physical scope without
    reading the (potentially large) frame or treating it as a second key.
    """
    sources = {}
    for path in generations:
        if not path.name.startswith("rewrite-frame."):
            continue
        source = path.parent
        match = RESTORE_SOURCE.fullmatch(source.name)
        if (
            not match
            or match[2]
            or not live_table_root(source.parent / "table-db")
            or path.name
            not in (
                "rewrite-frame.ref3",
                "rewrite-frame.receipt",
                "rewrite-frame.directory",
            )
            or not stat.S_ISREG(path.lstat().st_mode)
        ):
            raise ValueError("unexpected rewrite frame member")
        sources[source] = match[1]
    for source, scope in sources.items():
        _check_rewrite_frame(source, bytes.fromhex(scope), generations)
        yield source.parent / "table-db" / "directory.key"


def _check_restore_scope(marker, scope, generations):
    generation = generations.get(marker)
    if (
        generation is None
        or generation[2] != 32
        or pin_inventory_file(marker, generation, {})[0] != bytes.fromhex(scope)
    ):
        raise ValueError("invalid restore source scope")


def _restore_directories(generations, *, materializing, group=None):
    """Match releaseSourceAt, which publishes a fresh tree with only a tombstone."""
    released = set()
    for path in generations:
        if group is not None and path.parent != group:
            continue
        match = RESTORE_SOURCE.fullmatch(path.name)
        if not match or bool(match[2]) != materializing:
            continue
        marker = path / "restore-source.released"
        if marker in generations:
            _check_restore_scope(marker, match[1], generations)
            released.add(path)
        else:
            yield path, match[1]
    if released and any(
        member.name != "restore-source.released" and member.parent in released
        for member in generations
    ):
        raise ValueError("released restore directory still contains retained members")


def _restore_file(path, generations, *, size=None):
    if (
        path not in generations
        or (size is not None and generations[path][2] != size)
        or not stat.S_ISREG(path.lstat().st_mode)
    ):
        raise ValueError("missing or malformed restore spool member")


def _vector_spool_slot(tree, generations):
    """Match restore_vector_spool.openTree, retainTree and decoder publication."""
    decoder = tree.parent
    working = decoder.name == "files"
    source = decoder.parent if working else decoder
    match = RESTORE_SOURCE.fullmatch(source.name)
    if match and bool(match[2]) == working:
        role = "vectors-working" if working else "vectors"
    elif not working and (match := RESTORE_DECODER_STAGE.fullmatch(source.name)):
        role = "vectors-staged"
    else:
        raise ValueError("invalid restore vector spool location")
    if (
        source / "restore-source.released" in generations
        or decoder / "restore-source.released" in generations
        or decoder / PRIMARY_SPOOL in generations
    ):
        raise ValueError("invalid restore vector spool location")
    _restore_file(tree / "scope.enc", generations, size=PRIMARY_MARKER_BYTES)
    if not working or decoder / "restore-source.scope" in generations:
        _check_restore_scope(decoder / "restore-source.scope", match[1], generations)
        _restore_file(decoder / "directory.key", generations)
        # Without a native manifest the immutable vector file list is
        # authenticated separately by the legacy logical decoder.
        manifest = decoder / "restore-source.native-manifest"
        inventory = tree / "inventory.enc"
        if manifest not in generations and inventory not in generations:
            # loadRetainedNativeManifest also reads a previously committed
            # manifest beside the work journal.
            work = source.with_name(f"table-db.restore-source-{match[1]}.materializing")
            manifest = work / "native-generation.json"
        if manifest in generations:
            _restore_file(manifest, generations)
            if not generations[manifest][2]:
                raise ValueError("empty restore vector manifest")
        else:
            _restore_file(inventory, generations)
            if generations[inventory][2] <= PRIMARY_MARKER_BYTES + 12:
                raise ValueError("incomplete restore vector inventory")
    return source.parent / "table-db", f"{match[1]}.{role}"


def restore_spool_inventory(generations):
    """Account for each independent progress, logical input and vector key."""
    pending = set()
    work_members = {}
    tables = {}

    def enroll(table, slot):
        _, key = restore_spool_paths(table, slot)
        if not live_table_root(table) or key not in generations:
            raise ValueError("missing restore spool key")
        _restore_file(key, generations)
        tables.setdefault(table, {})[slot] = key

    for path in generations:
        if path.name.startswith("source.spool.key"):
            pending.add(path)
        if path.parent.name.endswith(".materializing"):
            work_members.setdefault(path.parent, set()).add(path.name)
        if path.name == VECTOR_SPOOL:
            enroll(*_vector_spool_slot(path, generations))

    for work, scope in _restore_directories(generations, materializing=True):
        table = work.parent / "table-db"
        members = work_members.get(work, set())
        # pinLegacyNativeForOwner and stepPinnedPart each open an independent
        # envelope. Logical-only restores need no root progress key.
        if "legacy-manifest" in members:
            enroll(table, scope + ".legacy-manifest")
            _restore_file(work / "legacy-manifest/identity.enc", generations, size=80)
        if "logical-inputs" in members:
            _restore_file(work / "native-generation.json", generations)
            for role in ("store", "change-journal"):
                part = work / "logical-inputs" / (role + ".bin")
                if role == "store" or part in generations:
                    enroll(table, scope + "." + role)
                    _restore_file(part / "source.afb.enc", generations)
        if not members.intersection(
            {"legacy-manifest", "logical-inputs"}
        ) or members - {
            "legacy-manifest",
            "logical-inputs",
            "native-generation.json",
            "backup-seal-receipt.json",
        }:
            enroll(table, scope)

    if pending != {key for slots in tables.values() for key in slots.values()}:
        raise ValueError("unaccounted restore spool key")
    return tables


def restore_source_envelopes(group, generations):
    """Bind decoder caches to their physical scopes, never to the live owner."""
    for path, scope in _restore_directories(
        generations, materializing=False, group=group
    ):
        _check_restore_scope(path / "restore-source.scope", scope, generations)
        key = path / "directory.key"
        if key not in generations:
            raise ValueError("restore source key differs from release state")
        yield key


def table_sibling_snapshot(table):
    """Bind a narrow live primary audit to separate imports and staged cuts."""
    group = table.parent
    envelopes, required, generations, _ = directory_envelope_members(
        group, table_group=True, siblings_only=True
    )
    expected = {path for _, _, _, path in _retained_table_roles({group}, generations)}
    expected.update(restore_source_envelopes(group, generations))
    expected.update(
        key for root, _, key in restore_primary_envelopes(generations) if root == group
    )
    spools = restore_spool_inventory(generations)
    if spools.keys() - {table}:
        raise ValueError("unexpected nested restore spool")
    # An archived primary may have its own directory envelope beside the
    # vector tree before the decoder moves to its published name.
    for key in spools.get(table, {}).values():
        if key.parent.name == VECTOR_SPOOL:
            directory_key = key.parents[1] / "directory.key"
            if directory_key in generations:
                expected.add(directory_key)
    if envelopes != expected or not required <= envelopes:
        raise ValueError("incomplete table sibling coverage")
    cache = {}
    commitment = canonical_json_sha256(
        {
            str(path.relative_to(group)): pin_inventory_file(
                path, generations[path], cache
            )[1]
            for path in envelopes
        }
    )
    return commitment, generations


def verify_reopened_envelopes(root, authenticated, rotated):
    """Reconcile stopped live stores with the exact successor receipts.

    Both maps pin physical envelope paths to (store ID, SHA-256). The
    caller authenticates each live receipt with its expected owner and
    ring and supplies the approved subset from the rewrap completions.
    """
    if not rotated.items() <= authenticated.items():
        raise ValueError("reopened store differs from rotation completion")
    physical, required, generations, _ = directory_envelope_members(root)
    # Completed cold-reopen receipts authenticate directory envelopes only.
    # A pending transfer has a separate wrapping key and needs a spool audit.
    if restore_spool_inventory(generations):
        raise ValueError("reopened store contains an unaudited restore spool")
    if not required <= physical or physical != authenticated.keys():
        raise ValueError("incomplete reopened envelope inventory")
    cache = {}
    for path, (_, digest) in authenticated.items():
        if pin_inventory_file(path, generations[path], cache)[1] != digest:
            raise ValueError("reopened envelope differs from authenticated receipt")
    if directory_envelope_members(root)[2] != generations:
        raise ValueError("reopened envelope inventory changed during verification")
    return len(rotated)


RAFT_TRANSPORT_SUFFIXES = (".v2", ".v2.part")
_RAFT_PROTECTED_BIT = 1 << 31
_RAFT_MANIFEST_LIMIT = 256 << 10


def reserved_raft_transport(path):
    """Recognize the default store, donor pins, and live HTTP upload IDs."""
    name = path.name
    return name.endswith(RAFT_TRANSPORT_SUFFIXES) and (
        path.parent.name == "snapshots"
        or name.startswith(("managed-79-", "cohort-v1-"))
        or re.fullmatch(r"[0-9]+(?:-[0-9]+){4}\.v2(?:\.part)?", name) is not None
    )


def require_settled_raft_transport(path, generation):
    """A transport spool is independent of the voter's state snapshot receipts."""
    # FileSnapshotStore creates the part before writing its length word and
    # retains the committed image until release. Neither name proves that the
    # nested key dependencies were verified. Don't trust the flag, size, or
    # apparent completeness of a file in the transport namespace.
    name = path.name
    if not name.endswith(RAFT_TRANSPORT_SUFFIXES):
        return
    if reserved_raft_transport(path):
        raise ValueError("unresolved Raft snapshot transfer")
    if generation is None:  # An unrelated directory, e.g. a versioned archive.
        return

    # A custom snapshot root and locator can override both names. Inspect
    # only the framing under the same file generation, never the sparse
    # payload. A .v2 suffix alone also matches QuePaxa result journals.
    with open_pinned([(path, generation)]) as (stream, size):
        header = stream.read1(12)
        if len(header) != min(size, 12):
            raise ValueError("short Raft snapshot transfer header read")
    # The four-byte word precedes even the manifest magic. Creation can
    # stop after writing just this protected length (snapshot_transfer.zig).
    protected_len = int.from_bytes(header[:4], "little") - _RAFT_PROTECTED_BIT
    if (
        header[4:] == b"AFSNAP2\x00"
        or 0 <= protected_len <= _RAFT_MANIFEST_LIMIT
        or (name.endswith(".v2.part") and len(header) < 4)
    ):
        raise ValueError("unresolved Raft snapshot transfer")


def directory_envelope_members(
    root, *, track_payloads=False, table_group=False, siblings_only=False
):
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
        require_settled_raft_transport(directory, None)
        generations[directory] = file_generation(info)
        with os.scandir(directory) as members:
            for item in members:
                # A Raft group also contains independently inventoried voter
                # WALs and snapshots. Pin the group and walk only its tables.
                if (
                    table_group
                    and directory == root
                    and not (
                        item.name.startswith("table-db")
                        or item.name == "table-directory-key.enrolled"
                    )
                ):
                    continue
                if (
                    siblings_only
                    and directory == root
                    and not item.name.startswith("table-db.")
                ):
                    continue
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
                    or item.name.endswith(RAFT_TRANSPORT_SUFFIXES)
                    or track_payloads
                    or track_managed_member(member)
                    # Auth migrations can publish to an operator-selected name.
                    # Pin WAL markers even outside canonical replica paths.
                    or item.name == "wal.protection"
                    or credential_member(member)
                    or member.name.casefold() == PLAINTEXT_METADATA
                    or (
                        member.name == TOPOLOGY
                        and (
                            directory.name == "content"
                            or directory.parent.name == "generations"
                        )
                    )
                    or primary_spool_member(member)
                    or item.name.startswith(("source.spool.key", "rewrite-frame."))
                    or item.name in ("restore-source.scope", "restore-source.released")
                    or item.name
                    in (
                        SELECTOR_NAME,
                        SELECTOR_NAME + ".partial",
                        "quepaxa-generation.v1",
                        "quepaxa-generation.pending",
                    )
                    or item.name in REBUILD_PENDING
                    or transfer_member(item.name)
                    or item.name in RETURN_FILES
                    or (
                        directory.name == "wal"
                        and (
                            item.name in WAL_CONTROLS or table_primary(directory.parent)
                        )
                    )
                    or (item.name == "wal.log" and table_primary(directory))
                    or directory.name in INDEX_DIRECTORIES
                    or repair_candidate(item.name)
                    or vector_file_candidate(item.name)
                    or "indexes" in directory.parts
                    or "change_journal" in directory.parts
                ):
                    required.update(secondary_envelopes(member))
                    generations[member] = file_generation(
                        item.stat(follow_symlinks=False)
                    )
                    require_settled_raft_transport(member, generations[member])
    if not siblings_only:
        required.update(restore_source_envelopes(None, generations))
    required.update(key for _, _, key in restore_primary_envelopes(generations))
    owners = set(rewrite_frame_owners(generations))
    if siblings_only:
        # The separate live-table audit covers this key. Pin it here too
        # so restart observation cannot substitute the target underneath us.
        if owners - {root / "table-db" / "directory.key"}:
            raise ValueError("unexpected nested rewrite frame")
        for owner in owners:
            info = owner.lstat()
            if not stat.S_ISREG(info.st_mode):
                raise ValueError("invalid rewrite frame owner")
            generations[owner] = file_generation(info)
    else:
        required.update(owners)
    return envelopes, required, generations, snapshot_files


def valid_raft_snapshot_name(path, item):
    """Published cuts use their position. Retained links use nonzero references."""
    if path.parent.name == "retained":
        return bool(
            re.fullmatch("[0-9a-f]{64}[.]snap", path.name) and int(path.stem, 16)
        )
    return path.name == f"state-{item['index']}-{item['term']}.snap"


def reserved_raft_snapshot_root(path, *, directory=False):
    """Identify Raft files even if the voter WAL did not survive the copy."""
    parent = path.parent
    retained = parent.name == "retained"
    root = parent.parent if retained else parent
    if root.name != "snapshots":
        return None
    if directory and not retained and path.name == "retained":
        return None
    # A native voter owns the entire namespace. On a detached disk that
    # lost its group/node prefix, reserve only the native payload names.
    if (
        replica_wal_path(root.parent / "raft-log/state-wal")
        or re.fullmatch(r"state-[0-9]+-[0-9]+\.snap(?:\.tmp-[0-9]+)?", path.name)
        or (retained and re.fullmatch(r"[0-9a-fA-F]{64}\.snap", path.name))
    ):
        return root
    return None


def check_detached_raft_snapshot(path, item):
    """A detached image can prove its own cut, never another voter's WAL."""
    if ".." in path.parts:
        raise ValueError("ambiguous detached Raft snapshot path")
    root = reserved_raft_snapshot_root(path)
    if root is None:
        return
    owner = validate_wal_owner(item["owner"])
    if owner is None or not valid_raft_snapshot_name(path, item):
        raise ValueError("invalid detached Raft snapshot identity")
    voter = f"group-{owner[2]}", f"node-{owner[3]}"
    if (
        replica_wal_path(root.parent / "raft-log/state-wal")
        and root.parent.parts[-2:] != voter
    ):
        raise ValueError("Raft WAL owner differs from detached Raft snapshot directory")


def independent_raft_snapshots(base, items):
    """Authenticated images, generations and transfer trees cover exact cuts."""
    for item in items:
        if "disposition" in item:
            continue
        if item["format"] in RAFT_DIRECTORY_FORMATS:
            root = Path(os.path.abspath(base / item["path"]))
            for snapshot in item["descriptor"].get("snapshots", ()):
                yield root / snapshot["path"]
        elif item["format"] in ("raft_snapshot", RAFT_TRANSFER_FORMAT):
            path = Path(os.path.abspath(base / item["path"]))
            if valid_raft_snapshot_name(path, item):
                yield path


class RaftSnapshotIndex:
    """Join declared snapshot locations to WAL coverage across local audits."""

    def __init__(self):
        self.by_wal = {}
        self.locations = {}
        self.active_refs = set()

    def register(self, base, item):
        # Only a WAL-bound snapshot can occupy its tree. A detached archive
        # or envelope at the same physical location must not bypass the
        # one-audit-per-WAL rule by reporting a different format. Disposable
        # caches use host-local path namespaces, as in retained_path_bindings.
        if item["format"] == "lake_cache_key":
            return
        for field in ("path", "envelope"):
            name = item.get(field)
            if not isinstance(name, str):
                continue
            path = Path(os.path.abspath(base / name))
            if "snapshots" not in path.parts:
                continue
            for directory in (path, *path.parents):
                if directory.name == "snapshots":
                    self.locations.setdefault(directory, set()).add(item["ref"])
            if item["format"] == "raft_snapshot" and path.parent.name == "snapshots":
                self.active_refs.add(item["ref"])

    def validate(self, scope, paths, base, locations):
        for ref, path in paths.items():
            envelope = Path(os.path.abspath(base / path))
            if envelope.parts[-3:] != ("raft-log", "state-wal", "directory.key"):
                continue
            directory = envelope.parents[2] / "snapshots"
            expected = {(scope, row["ref"]) for row in self.by_wal.get(ref, ())}
            if locations.get(directory, set()) != expected:
                raise ValueError("Raft snapshot outside its voter WAL audit")


def raft_snapshot_members(
    root, copies, inventory_dir, *, by_wal=None, receipts=None, snapshot_files=None
):
    """Bind physical snapshot paths to the ordinary voter WAL owner."""
    root = Path(os.path.abspath(root))
    if not isinstance(copies, (list, tuple)):
        copies = tuple(copies)
    managed = managed_snapshot_owners(
        root, copies, inventory_dir, receipts, snapshot_files
    )
    voters = {}
    wal_refs = {}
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
            if path.parts[-3:] != ("raft-log", "state-wal", "directory.key"):
                continue
            # A retained disk may have no live roster check. Its canonical
            # voter path still mandates snapshot coverage, even when the
            # supplied owner is opaque or names another group or voter.
            owner = validate_wal_owner(item["owner"])
            voter = path.parents[2]
            catalog = raft_catalog_location(path.parent, item["owner"])
            if voter in managed:
                # The native aggregate authenticates every sibling snapshot,
                # including its cohort manifest and transferred primary.
                continue
            if (
                catalog is None
                and replica_wal_path(path.parent)
                and (
                    owner is None
                    or voter.parts[-2:] != (f"group-{owner[2]}", f"node-{owner[3]}")
                )
            ):
                raise ValueError("Raft WAL owner differs from voter directory")
            if owner is None and catalog is None:
                continue
            # The catalog snapshots inside the WAL inherit its envelope.
            # Still require coverage of any separate sibling snapshot files.
            snapshots = voter / "snapshots"
            if not snapshots.is_relative_to(root):
                raise ValueError("Raft WAL audit root excludes sibling snapshots")
            voters[snapshots] = item["owner"]
            wal_refs[snapshots] = item["ref"]
        else:
            if path in declared or ".." in Path(item["path"]).parts:
                raise ValueError("duplicate or ambiguous Raft snapshot path")
            declared[path] = item
    for path, item in declared.items():
        retained = path.parent.name == "retained"
        directory = path.parent.parent if retained else path.parent
        if directory.name == "snapshots" and directory.parent in managed:
            raise ValueError("ordinary snapshot overlaps managed aggregate")
        if directory not in voters:
            # Keep detached copies in the fleet inventory without charging
            # their wrappers to the live voter's restart key set.
            check_detached_raft_snapshot(path, item)
            continue
        if voters[directory].startswith("antfly/metadata-raft/"):
            raise ValueError("unexpected external Raft catalog snapshot")
        if (
            not valid_raft_snapshot_name(path, item)
            or voters[directory] != item["owner"]
        ):
            raise ValueError("Raft snapshot differs from voter directory")
        if by_wal is not None:
            # Each retained name can be rewrapped independently. Nested
            # coverage roots can also encounter the same name more than once.
            by_wal.setdefault(wal_refs[directory], set()).add(item["ref"])
    return voters, declared
