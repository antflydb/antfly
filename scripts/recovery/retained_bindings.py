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

"""Bind local and fleet observations to the same artifact identities."""

import hashlib
import json
import os
import re
from collections import Counter
from pathlib import Path

from .archives import retained_archive_bindings
from .authority import pin_file, read_bytes
from .checkpoint_archive import checkpoint_manifest_bindings
from .evidence import unique_fields
from .generations import current_generations, recovery_generation
from .index_controls import (
    CONTROL_SEGMENT_KINDS,
    INDEX_DIRECTORIES,
    VectorInventory,
    native_member,
    wal_member_path,
)
from .key_dependency import (
    ARCHIVE_CIPHERS,
    BACKUP_FORMATS,
    MANAGED_PRIMARY_FORMAT,
    NATIVE_PRIMARY_AFE_FORMAT,
    NATIVE_RETURN_BUNDLE_FORMAT,
    RAFT_DIRECTORY_FORMATS,
    RAFT_DIRECTORY_ROLES,
    RAFT_SNAPSHOT_OWNER,
    RAFT_TRANSFER_CUT,
    RAFT_TRANSFER_FIELDS,
    RAFT_TRANSFER_FORMAT,
    native_return_dependencies,
    quepaxa_package_digest,
    raft_return_binding,
    raft_transfer_dependencies,
    raft_transfer_roles,
    raft_wrapper_cipher_fields,
    restore_spool_slot,
    transfer_descriptors,
)
from .managed_generations import SELECTOR, selector_cut
from .native_return import (
    RETURN_FIELDS,
    receipt_binding,
    source_binding,
    validate_inventory_item,
    validate_members,
)
from .standby_seed import SEEDS
from .manifest_trust import policy_binding, trust_pin
from .retained_inventory import (
    ARTIFACT_ROOTS,
    LAKE_CACHE_FORMAT,
    RAFT_COHORT_IDS,
    match_history_pin,
    quepaxa_cut_bindings,
    predecessor_conflicts,
)

RETIREMENT_CIPHERS = ARCHIVE_CIPHERS


RAFT_DIRECTORY_SCANS = {
    "wal_ciphers": "--audit-wal-ciphers",
    "manifest_ciphers": "--audit-manifest-ciphers",
    "run_ciphers": "--audit-run-ciphers",
}


LAKE_CACHE_EVIDENCE = (
    "scope",
    "revision",
    "owner",
    "wrapping_key_id",
    "envelope_cipher",
    "payload_cipher",
    "recovery",
)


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


def root_evidence(row):
    fields = {field: row[field] for field in ROOT_EVIDENCE}
    if row["format"] == "workflow_artifacts":
        fields["owner"] = row["owner"]
    return fields


def load_destruction_records(path):
    path = path.absolute()
    observed = recovery_generation(path)
    raw = read_bytes(pin_file(path))
    records = json.loads(raw, object_pairs_hook=unique_fields)
    if not isinstance(records, dict) or not records:
        raise ValueError("expected an object of destruction records")
    if not current_generations([observed]):
        raise ValueError("destruction records changed while loading")
    return records, observed, hashlib.sha256(raw).hexdigest()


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
    elif is_index and copy["kind"] in ("directory_run", "index_repair"):
        command_name, position_fields = (
            "verify-directory-index-artifact",
            ("kind", "artifact_id"),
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


RAFT_ARTIFACT_FIELDS = {
    MANAGED_PRIMARY_FORMAT: ("kind", "primary_binding", "file_id"),
    "raft_cohort_snapshot": ("owner", *RAFT_COHORT_IDS, "cohort", "scope"),
    "raft_rotation_capture": (*RAFT_COHORT_IDS, "cohort", "scope", "sequence"),
    "raft_cohort_selection": ("group", "enrollment", "cohort", "file_id"),
}


def raft_transfer_keys(receipt):
    return tuple(dict.fromkeys(key for _, key in raft_transfer_roles(receipt)))


def match_native_return_bundle(item, receipt):
    """Compare against the independent inventory, not the candidate's own seal."""
    validate_inventory_item(item)
    native_return_dependencies(receipt)
    validate_members(receipt["files"], item["sha256"])
    if (
        any(item[field] != receipt[field] for field in RETURN_FIELDS)
        or item["files"] != receipt["files"]
        or receipt.get("format") != NATIVE_RETURN_BUNDLE_FORMAT
    ):
        raise ValueError("native return differs from approved inventory")


def match_raft_transfer(item, receipt):
    """Match both independent digests and the approved cut, without a WAL owner."""
    raft_transfer_dependencies(receipt)
    if receipt["expected_sha256"] != item["sha256"] or any(
        item[field] != receipt[field] for field in RAFT_TRANSFER_CUT
    ):
        raise ValueError("standalone Raft transfer differs from inventory")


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
    if "native_return" in item and raft_return_binding(item) != raft_return_binding(
        receipt
    ):
        raise ValueError("native Raft return differs from inventory")
    if receipt.get("native_return") is not None:
        # A witness key name alone cannot bind a return to this transfer.
        transfer_descriptors(receipt, required=True)
    return raft_transfer_keys(receipt)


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
    index_format = None
    if fmt == "directory_key":
        for slot, spool in row.get("restore_spools", {}).items():
            scope, role = restore_spool_slot(slot)
            # A published decoder can hard-link its working vector tree.
            # Other envelopes have independent identities, even in one scope.
            identity = scope + ".vectors" if role.startswith("vectors") else slot
            yield (
                spool["sha256"],
                (
                    "restore_spool_key",
                    item["owner"],
                    identity,
                    spool["wrapping_key_id"],
                ),
            )
        digest = item["sha256"]
        index_format = row.get("index_format")
    elif fmt.startswith("directory_") and "envelope_sha256" in row:
        digest = row["envelope_sha256"]
        # Match indexProtection and deriveEnrolled in the native verifier.
        # Parent runs, repair intents, online source archives and the fixed
        # change journal can use a primary without named index enrollment.
        if (
            row.get("lsm_scope") not in (None, "change_journal")
            or fmt
            in (
                "directory_index_wal",
                "directory_index_control",
                "directory_source_control",
            )
            or (
                fmt == "directory_index_artifact"
                and row["kind"] not in ("directory_run", "index_repair", "lsm_run")
            )
        ):
            index_format = "graph"
    else:
        return
    owner = item["owner"]
    store = row["object_id"]
    if not re.fullmatch("[0-9a-f]{32}", store):
        raise ValueError("invalid directory store identity")
    yield from directory_identity(
        digest, owner, row["wrapping_key_id"], store, index_format
    )


def directory_identity(digest, owner, key, store, index_format=None):
    """Use one namespace for standalone, checkpoint and Raft directory keys."""
    yield digest, ("directory_key", owner, key)
    yield ("store_id", digest), store
    # A rewrap preserves physical identity, owner and index enrollment.
    # Data-key replacement creates a new store with an independent policy.
    yield ("store_owner", store), owner
    if index_format is not None:
        yield ("store_index_format", store), index_format


def history_bindings(item, row):
    """Match QuePaxa journal cuts, selectors and transfer images across mirrors."""
    if item.get("format") == NATIVE_RETURN_BUNDLE_FORMAT:
        yield source_binding(item["plan"])
        return
    if not any(
        field in item or field in row
        for field in ("quepaxa_generation", "quepaxa_history")
    ):
        return
    match_history_pin(item, row)
    yield from quepaxa_cut_bindings(item)
    owner = item["owner"]
    package = quepaxa_package_digest(row)
    if "quepaxa_history" in item:
        pin = item["quepaxa_history"]
        yield (
            ("quepaxa_manifest", pin["manifest_sha256"]),
            (owner, pin, row.get("quepaxa_transfer"), package),
        )
    else:
        pin = item["quepaxa_generation"]
        # Rewrapping a WAL changes its envelope, never its selection or snapshot.
        if pin["id"] is None:
            yield ("quepaxa_successor", owner), (pin, package)
        else:
            yield ("quepaxa_generation", owner, pin["id"]), pin["selector_sha256"]
            # A catalog rewrap replaces only the file envelope. Keep each
            # package's own dependency below, and bind mirrors by the
            # authenticated image and frame commitments that survive rewrap.
            image = package
            if "catalog_owner" in pin:
                receipt = row["quepaxa_catalog_snapshot"]
                image = (
                    receipt["digest"],
                    receipt["ciphertext_digest"],
                    receipt["cipher"],
                )
            yield ("quepaxa_selector", pin["selector_sha256"]), (owner, pin, image)
        if "install_tag" in pin:
            yield ("quepaxa_install_tag", package), pin["install_tag"]
    if package is not None:
        # The same transfer can be installed, archived or inherited by another
        # voter. Its catalog, application, position and key set stay fixed.
        _, catalog, application, group, _, _ = owner.split("/")
        yield (
            package,
            (
                "quepaxa_package",
                catalog,
                application,
                group,
                pin["snapshot_index"],
                (
                    row["quepaxa_catalog_snapshot"]
                    if "catalog_owner" in pin
                    else row["quepaxa_transfer"]
                ),
            ),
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
        if fmt == SELECTOR:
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
            if "managed_checkpoint_verification" in copy:
                yield from checkpoint_manifest_bindings(
                    copy["managed_checkpoint_verification"]
                )
            return
    if fmt in (
        "directory_primary_checkpoint",
        "directory_index_checkpoint",
    ):
        # The cut authenticates its envelope and, for an index, the
        # derivation scope and name. Rewrapping changes the cut digest.
        # Use the same binding as the independent fleet inventory.
        yield (
            copy["expected_sha256"],
            (
                fmt,
                copy["envelope_sha256"],
                copy.get("lsm_scope"),
                copy.get("index_name"),
            ),
        )
        # Rewrapping changes the aggregate digest. Identical sealed manifests
        # still authenticate the same store, derivation and ordered run IDs.
        manifest = ("checkpoint_manifest", copy["manifest_sha256"])
        yield (
            manifest,
            (
                fmt,
                copy["object_id"],
                copy.get("lsm_scope"),
                copy.get("index_name"),
                copy["run_ids"],
            ),
        )
        if "manifest_cipher" in copy:
            yield (*manifest, "cipher"), copy["manifest_cipher"]
        # Compare manifest and run evidence even on key-only audits.
        for field in (
            "manifest_sha256",
            "manifest_cipher",
            "run_cipher_counts",
            "run_ids",
        ):
            if field in copy:
                yield (field, copy["expected_sha256"]), copy[field]
        return
    if fmt in SEEDS:
        proof = {
            k: copy[k]
            for k in (
                "generation",
                "object_id",
                "wrapping_key_id",
                "key_dependency",
                "size_bytes",
                "payload_bytes",
                SEEDS[fmt].validation,
                "archive_cipher",
                "envelope_cipher",
            )
        }
        if fmt == "metadata_seed":
            proof["manifest_bytes"] = copy["manifest_bytes"]
            proof["checkpoint_sha256"] = copy["checkpoint_sha256"]
        yield copy["expected_sha256"], (fmt, proof)
        yield (fmt, copy["object_id"]), copy["expected_sha256"]
        return
    if fmt == LAKE_CACHE_FORMAT:
        # Different nodes may use the same cache root and owner. Only
        # identical marker bytes must authenticate the same envelope.
        proof = {k: copy[k] for k in LAKE_CACHE_EVIDENCE}
        yield copy["expected_sha256"], (fmt, proof)
        return
    if fmt in ARTIFACT_ROOTS:
        # Rewraps can change every envelope byte without changing the
        # root key.
        yield ("root_namespace", copy["namespace"]), (fmt, copy["data_key_id"])
        if fmt == "workflow_artifacts":
            yield ("workflow_owner", copy["namespace"]), copy["owner"]
        # A spool namespace can change with the inventory incarnation.
        # Its data key still belongs exclusively to that envelope family.
        yield (
            ("artifact_data", copy["data_key_id"]),
            (
                fmt,
                None if fmt == "pgwire_spool" else copy["namespace"],
            ),
        )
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
        yield copy["expected_sha256"], (fmt, root_evidence(copy))
        return
    if fmt == NATIVE_RETURN_BUNDLE_FORMAT:
        fields = tuple(copy[field] for field in RETURN_FIELDS)
        files, transfer = copy["files"], copy["transfer"]
        yield copy["expected_sha256"], (fmt, fields, files, transfer)
        if "source_seals_sha256" in copy:
            controls = files["return.json"]["sha256"]
            yield (fmt, "controls", controls), copy["source_seals_sha256"]
        # The transfer precedes the terminal seal by one log entry.
        yield receipt_binding(
            copy["plan_sha256"],
            copy["group"],
            copy["index"] + 1,
            copy["receipts_sha256"],
        )
        # Donor mirrors may carry different subsets of seals for the same
        # approved image. The physical streams and their keys must agree.
        streams = (files["snapshot.bin"], files["snapshot-manifest.bin"])
        yield (fmt, "plan", copy["plan_sha256"]), (fields, streams, transfer)
        yield (fmt, "image", copy["image_sha256"]), (streams, transfer)
        yield (
            (fmt, "payload", files["snapshot.bin"]["sha256"]),
            (
                copy["image_sha256"],
                transfer,
            ),
        )
        return
    if fmt in ("raft_snapshot", RAFT_TRANSFER_FORMAT):
        # An offline voter can retain a different cut. A fleet cannot
        # clear a transfer key if any such inventory checked only WALs.
        yield ("raft_snapshot_transfer_coverage",), "transfer_scope" in copy
        transfer = tuple(copy.get(field) for field in RAFT_TRANSFER_FIELDS)
        binding = raft_return_binding(copy)
        if "transfer_scope" in copy:
            # The logical digest covers the cut, witness and transfer
            # bytes before voter-specific WAL encryption. The transfer
            # authenticates its group and scope, independent of the node.
            group = (
                str(copy["group"])
                if fmt == RAFT_TRANSFER_FORMAT
                else RAFT_SNAPSHOT_OWNER.fullmatch(copy["owner"])[2]
            )
            yield (
                ("raft_snapshot_transfer", copy["digest"]),
                (group, copy["index"], copy["term"], transfer, binding),
            )
            if binding is not None:
                # The WAL and active checkpoint may differ across successive
                # generations. The approved imported receipt set cannot.
                yield receipt_binding(
                    binding["plan_sha256"],
                    int(group),
                    binding["cut"],
                    binding["receipt_set_sha256"],
                )
                yield (
                    ("raft_native_return", binding["plan_sha256"]),
                    (
                        group,
                        binding["cut"],
                        binding["receipt_set_sha256"],
                        binding["receipt_count"],
                    ),
                )
            # WAL rewraps and independent voter encryption preserve the
            # authenticated transfer bytes. Compare exact roles and counts,
            # even if the same suites are present under different keys.
            if "transfer_dependencies" in copy:
                # A new checkpoint at the same cut may have fresh encrypted
                # bytes. Mirrors of a single materialization must agree.
                yield (
                    (
                        "raft_transfer_materialization",
                        copy["transfer_scope"],
                        group,
                        copy["index"],
                        copy["transfer_materialization"],
                    ),
                    (copy["term"], copy["digest"]),
                )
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
        if fmt == RAFT_TRANSFER_FORMAT:
            yield (
                copy["expected_sha256"],
                (
                    fmt,
                    group,
                    copy["index"],
                    copy["term"],
                    copy["digest"],
                    copy["size_bytes"],
                    transfer,
                ),
            )
            return
        identity = (
            fmt,
            copy["owner"],
            copy["index"],
            copy["term"],
            copy["digest"],
            copy["cipher"],
            *transfer,
            binding,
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
            "size_bytes",
            "manifest_cipher_counts",
            "index_cipher",
            "target_sha256",
            "native_v2",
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
        if fmt == SELECTOR:
            # The same authenticated marker cannot select different physical
            # generations on independent recovery mounts or archived mirrors.
            if cut := selector_cut(copy, required=False):
                yield ("raft_selector_cut", digest), cut
        if fmt in RAFT_DIRECTORY_FORMATS:
            for name in (*RAFT_DIRECTORY_SCANS, "files"):
                if name in copy:
                    yield (name, digest), copy[name]
        for wrapper in copy["wrappers"]:
            role = wrapper["role"]
            member = wrapper["path"] if fmt in RAFT_DIRECTORY_FORMATS else None
            if "envelope_sha256" in wrapper:
                # A retained generation pins the exact envelopes, which may
                # also appear in another generation, live store or archive.
                envelope = wrapper["envelope_sha256"]
                yield ("envelope_sha256", digest, role, member), envelope
                if role in RAFT_DIRECTORY_ROLES:
                    # Scan.auditDirectoryKey accepts only primary enrollment
                    # for the WAL, projection sentinel and apply group.
                    yield from directory_identity(
                        envelope,
                        wrapper["key_dependency"]["member"],
                        wrapper["wrapping_key_id"],
                        wrapper["store_id"],
                        "primary",
                    )
                    yield ("envelope_cipher", envelope), wrapper["cipher"]
                else:
                    yield envelope, ("managed_envelope", wrapper["key_dependency"])
            for field in raft_wrapper_cipher_fields(role):
                if field in wrapper:
                    yield (field, digest, role, member), wrapper[field]
        return
    if fmt == "native_repository":
        # A canonical manifest carries its backup ID. Independent signers
        # may re-attest the same manifest, but identical detached signatures
        # must describe one manifest, repository, generation and verifier pair.
        manifest = copy["expected_sha256"]
        if "backup_id" in copy:
            yield ("native_manifest_backup", manifest), copy["backup_id"]
        trust = trust_pin(copy)
        yield (
            ("native_signature_set", trust["signature_set_sha256"]),
            (manifest, policy_binding(trust)),
        )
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
    if any(predecessor_conflicts(seen)):
        return "conflicting_directory_evidence"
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
            "catalog_recovery_profile",
        )
        if field in result
    }
    result.clear()
    result.update(identity, status="unverified", reason=reason)


def reconcile_index_control_members(copies, results, inventory_dir=None):
    # Fleet replay can run without the original volume. Compare the native
    # paths lexically within the declared inventory, without dereferencing
    # paths on the auditor's host.
    def physical_path(item):
        return Path(os.path.abspath((inventory_dir or Path()) / item["path"]))

    linked = {}
    physical_wals = {}
    physical_counts = Counter(
        physical_path(item)
        for item in copies
        if item["format"]
        in (
            "directory_index_control",
            "directory_index_wal",
            "directory_index_artifact",
        )
        and "disposition" not in item
    )

    def validate_native(control_path, entries):
        native_control = (
            control_path is not None and control_path.parent.name in INDEX_DIRECTORIES
        )
        inventory = VectorInventory()
        for entry, audit in entries:
            path = physical_path(entry)
            if native_control and path.parent != control_path.parent:
                raise ValueError("displaced native index member")
            if path.parent.name not in INDEX_DIRECTORIES:
                continue  # Detached archives may rename files.
            identity = native_member(path)
            if identity is None or physical_counts[path] != 1:
                raise ValueError("ambiguous native index member")
            inventory.register(path, identity, entry, audit)
        inventory.validate()

    for copy, result in zip(copies, results, strict=True):
        if "control_ref" in copy:
            linked.setdefault(copy["control_ref"], []).append((copy, result))
        elif (
            copy["format"] in ("directory_index_wal", "directory_index_artifact")
            and "disposition" not in copy
            and result["status"] != "unverified"
            and physical_path(copy).parent.name in INDEX_DIRECTORIES
        ):
            # A retained generation may outlive its CURRENT. Its native
            # filename, store and posting owner remain authoritative.
            try:
                validate_native(None, [(copy, result)])
            except ValueError:
                mark_unverified(result, "index_member_path_mismatch")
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
                try:
                    validate_native(physical_path(copy), [(copy, control), *members])
                except ValueError:
                    mark_unverified(control, "index_control_path_mismatch")
                else:
                    for _, member in members:
                        member["control_ref"] = copy["ref"]
                    continue
        for _, member in members:
            if member["status"] != "unverified":
                mark_unverified(member, "index_control_unverified")
