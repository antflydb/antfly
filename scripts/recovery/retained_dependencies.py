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

"""Resolve key and cipher dependencies for retained copies across providers."""

import re

from .standby_seed import SEEDS

from .archives import (
    managed_table_inventory,
    validate_archive_metadata,
)
from .checkpoint_archive import checkpoint_archive_dependencies
from .index_controls import (
    validated_index_wal_counts,
    WAL_RECEIPTS,
)
from .key_dependency import (
    ARCHIVE_CIPHERS,
    BACKUP_FORMATS,
    MANAGED_PRIMARY_FORMAT,
    NATIVE_PRIMARY_AFE_FORMAT,
    NATIVE_RETURN_BUNDLE_FORMAT,
    PARTIAL_CIPHER_FORMATS,
    PHYSICAL_FORMAT,
    RAFT_COHORT_COMPONENTS,
    RAFT_DIRECTORY_FORMATS,
    RAFT_TRANSFER_FORMAT,
    RAFT_TRANSFER_REPORT_FIELDS,
    RUN_CIPHERS,
    EnvelopeDependency,
    KeyDependency,
    ManagedGeneration,
    RetainedDependencies,
    archive_ciphers,
    check_nested_dependencies,
    cohort_descriptors,
    descriptor_fields,
    evidence_rows,
    managed_descriptors,
    managed_suites,
    native_archive_descriptors,
    native_return_dependencies,
    physical_descriptors,
    quepaxa_transfer,
    raft_transfer_ciphers,
    raft_transfer_dependencies,
    raft_transfer_roles,
    raft_wrapper_suites,
    repository_descriptors,
    require_checkpoint_manifest,
    require_descriptors,
    restore_spool_descriptors,
    source_artifact_cipher,
    transfer_descriptors,
    valid_cipher_count,
    valid_nonempty_pin,
)
from .native import check_backup_id
from .native_return import RETURN_FIELDS, validate_members as validate_return_members
from .retained_inventory import (
    ARTIFACT_ROOTS,
    LAKE_CACHE_FORMAT,
    valid_cache_owner,
    valid_lsm_scope,
)
from .retirement_targets import RetirementTargets

PROJECTION_CIPHERS = {
    "aes256_gcm_artifacts": "aes256-gcm",
}


WAL_CIPHERS = {
    "aes256_gcm_records": "aes256-gcm",
}


MANIFEST_CIPHERS = {
    "aes256_gcm_frames": "aes256-gcm",
}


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
    if item["kind"] in ("descriptor", "next") or item["kind"] in WAL_RECEIPTS:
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


# These claims are meaningful only at the level that decodes them. In
# particular, a provider projection must not silently discard an additional
# application key or a second set of managed table descriptors.
SINGLE_KEY_FIELDS = frozenset({"wrapping_key_id", "key_dependency"})
TABLE_KEY_FIELDS = frozenset(
    {"file_wrapping_key_id", "field_wrapping_key_id", "key_dependencies"}
)
COMPONENT_FIELDS = (
    SINGLE_KEY_FIELDS
    | TABLE_KEY_FIELDS
    | {
        "data_key_id",
        "wrappers",
        "native_primaries",
        "tables",
        "managed_tables",
        "ordinary_tables",
    }
)


def _check_component_fields(row, allowed):
    if not (COMPONENT_FIELDS - allowed).isdisjoint(row):
        raise ValueError("unexpected key claim outside its retained component")


def _check_leaf(row, *, table=False):
    # A nested primary is an envelope only, never an independent journal
    # inventory. Its outer artifact must account for any recovery components.
    check_nested_dependencies(None, row)
    _check_component_fields(row, TABLE_KEY_FIELDS if table else SINGLE_KEY_FIELDS)


def retained_dependencies(copy, check_ciphers, *, owner=None):
    """Decode the authenticated components, never a reported retirement verdict."""
    fmt = copy["format"]
    validate_archive_metadata(fmt, copy)
    spools = restore_spool_descriptors(copy, owner=owner)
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

    def add(role, key, member=None, suites=(), *, descriptor=None, generation=None):
        components.append(
            KeyDependency(
                fmt,
                role,
                descriptor.key_reference if descriptor else key,
                member,
                ciphers=frozenset(suites),
                envelope=descriptor,
                managed_generation=generation,
            )
        )

    if fmt in (NATIVE_RETURN_BUNDLE_FORMAT, RAFT_TRANSFER_FORMAT):
        metadata = {
            "expected_sha256",
            "ref",
            "status",
            "recovery_profile",
            "matched_archive_ciphers",
        }
        if fmt == RAFT_TRANSFER_FORMAT:
            fields = RAFT_TRANSFER_REPORT_FIELDS - {"sha256"}
            if (
                copy.keys() - fields - metadata
                or not fields <= copy.keys()
                or not valid_nonempty_pin(copy.get("expected_sha256"))
            ):
                raise ValueError("unexpected standalone Raft transfer evidence")
            descriptors, transfer_suites = raft_transfer_dependencies(copy)
        else:
            if (
                copy.keys()
                - metadata
                - {
                    "format",
                    *RETURN_FIELDS,
                    "source_seals_sha256",
                    "transfer",
                    "files",
                }
            ):
                raise ValueError("unexpected native return evidence")
            validate_return_members(copy["files"], copy["expected_sha256"])
            descriptors, transfer_suites = native_return_dependencies(copy)
        for name, descriptor in descriptors.items():
            add(
                name,
                descriptor.key_reference,
                copy["transfer_scope"],
                transfer_suites[name],
                descriptor=descriptor,
            )
        return RetainedDependencies(tuple(components), complete)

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
    allowed = {"wrappers"} if wrapped else set(SINGLE_KEY_FIELDS)
    if fmt == "managed_afe":
        allowed.update(("tables", "ordinary_tables"))
    elif fmt == NATIVE_PRIMARY_AFE_FORMAT:
        allowed.add("native_primaries")
    elif fmt in ARTIFACT_ROOTS:
        allowed.add("data_key_id")
    _check_component_fields(copy, allowed)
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
        for row in wrappers:
            _check_leaf(row)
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
            # Historical key-only receipts can omit the backup ID. When
            # supplied it must be a valid native publication reference.
            if "backup_id" in copy:
                check_backup_id(copy["backup_id"])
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
                _check_leaf(table, table=True)
                pair = pairs.get(table["table"], {})
                generation = ManagedGeneration.from_table(table) if pair else None
                add(
                    "file",
                    table["file_wrapping_key_id"],
                    table["table"],
                    managed_suites(table, "primary_file", check_ciphers, flat=True),
                    descriptor=pair.get("file"),
                    generation=generation,
                )
                add(
                    "field",
                    table["field_wrapping_key_id"],
                    table["table"],
                    managed_suites(table, "primary_field", check_ciphers, flat=True),
                    descriptor=pair.get("field"),
                    generation=generation,
                )
        elif fmt == NATIVE_PRIMARY_AFE_FORMAT:
            for row in copy["native_primaries"]:
                _check_leaf(row)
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
    elif fmt in SEEDS:
        _check_leaf(copy)
        metadata = fmt == "metadata_seed"
        manifest = copy.get("manifest_bytes") if metadata else 0
        if (
            copy.get(SEEDS[fmt].validation) is not True
            or copy["archive_cipher"] != "aes256-gcm"
            or copy["envelope_cipher"] != "aes256-gcm"
            or not re.fullmatch("[0-9a-f]{32}", copy["object_id"])
            or type(copy["size_bytes"]) is not int
            or type(copy["payload_bytes"]) is not int
            or type(manifest) is not int
            or (metadata and manifest != 8)
            or not (0 if metadata else 1)
            <= copy["payload_bytes"]
            < copy["size_bytes"] - manifest
        ):
            raise ValueError("invalid standby seed evidence")
        add(
            "backup_stream",
            copy["wrapping_key_id"],
            copy["generation"],
            backup_suites(copy),
            descriptor=envelope,
        )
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
            require_checkpoint_manifest(copy)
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
            if "managed_checkpoint_verification" in copy:
                verification = copy["managed_checkpoint_verification"]
                if not isinstance(verification, dict) or not isinstance(
                    verification.get("journal"), dict
                ):
                    raise ValueError("missing checkpoint archive verification")
                journal = verification["journal"]
                if (
                    envelope is None
                    or EnvelopeDependency.read(journal, fmt, owner=owner, required=True)
                    != envelope
                    or journal.get("store_id") != copy.get("object_id")
                    or journal.get("wrapping_key_id") != copy["wrapping_key_id"]
                ):
                    raise ValueError(
                        "checkpoint archive differs from operator envelope"
                    )
                components.extend(
                    checkpoint_archive_dependencies(verification, journal=journal)
                )
            for slot, descriptor in spools.items():
                add(
                    "restore_spool",
                    descriptor.key_reference,
                    slot,
                    {descriptor.cipher},
                    descriptor=descriptor,
                )
            descriptors, transfer_suites = quepaxa_transfer(copy)
            for name, descriptor in descriptors.items():
                add(
                    name,
                    descriptor.key_reference,
                    copy["quepaxa_transfer"]["transfer_scope"],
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
    check_nested_dependencies(fmt, copy)
    allowed = set(SINGLE_KEY_FIELDS)
    if fmt == "managed_afe":
        allowed.update(("tables", "ordinary_tables", "managed_tables"))
    _check_component_fields(copy, allowed)
    if (
        copy.get("stream_id", copy.get("object_id")) != copy.get("object_id")
        or copy.get("archive_cipher", copy["cipher"]) != copy["cipher"]
    ):
        raise ValueError("conflicting S3 archive identity or cipher")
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
    }:
        raise ValueError("invalid S3 archive format evidence")
    if "recovery_profile" in copy and (
        not isinstance(copy["recovery_profile"], str)
        or not copy["recovery_profile"].strip()
    ):
        raise ValueError("invalid S3 recovery profile")
    dependencies = retained_dependencies(archive, check_ciphers)
    provider = KeyDependency(fmt, "s3_kms", copy["kms_key_arn"], copy["version_id"])
    return RetainedDependencies(
        (*dependencies.components, provider), dependencies.cipher_scope_complete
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


def retirement_result(args, copy, evidence):
    retiring_ciphers = getattr(args, "retiring_archive_ciphers", ())
    try:
        if "format" in evidence and evidence["format"] != copy["format"]:
            raise ValueError("retained evidence differs from inventory format")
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
