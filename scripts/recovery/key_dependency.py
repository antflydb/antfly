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

"""Shared key inventory model and the Zig KeyDependency.Descriptor v1 contract."""

import hashlib
import re
from dataclasses import asdict, dataclass, fields

from .quepaxa import (
    CATALOG_BINDING_FIELDS,
    CATALOG_GROUP,
    require_catalog_binding,
    require_generation_selector,
)
from .standby_seed import SEEDS
from .replica_directories import (
    ISSUER_JOBS,
    STANDALONE_METADATA_OWNER,
    WORKFLOW_ROLES,
    workflow_owner,
    group_projection,
    managed_wal_path,
    replica_table_path,
    replica_wal_path,
    root_projection,
)

RUN_CIPHERS = {
    "aes256_gcm_runs": "aes256-gcm",
}
RAFT_SNAPSHOT_OWNER = re.compile(
    r"antfly/data-raft/wal/v1/([0-9a-f]{32})/([1-9][0-9]*)/([1-9][0-9]*)"
)
ARCHIVE_CIPHERS = ("aes256-gcm",)
NATIVE_PRIMARY_AFE_FORMAT = "native_primary_afe"
NATIVE_RETURN_BUNDLE_FORMAT = "native_return_bundle"
RAFT_TRANSFER_FORMAT = "raft_snapshot_transfer"
TENANT_SNAPSHOT = "tenant_snapshot"
BACKUP_FORMATS = frozenset(
    {"afe", "aflite", "managed_afe", NATIVE_PRIMARY_AFE_FORMAT, "native_repository"}
)
BACKUP_RECOVERY_CHECKS = frozenset({"restored", "cold_reopen", "data_verified"})

# An offline scan of a repair shadow proves the envelope and frames only.
# It must never satisfy retained inventory or committed WAL membership.
DIRECTORY_PHYSICAL_ONLY = frozenset({"directory_index_wal_frames"})
DIRECTORY_POLICY_FIELDS = ("index_format", "required_wal_cipher")
PRIMARY_DIRECTORY_OWNER_PREFIXES = (
    "antfly/metadata-raft/",
    "antfly/auth-store/",
    "antfly/data-raft/wal/v1/",
    "antfly/data-raft/apply/v1/",
    "antfly/data-sessions/v1/",
    "quepaxa-wal/",
    "quepaxa-metadata/",
)
DIRECTORY_REPORTS = frozenset(
    {
        "directory_key",
        "directory_manifest_artifact",
        "directory_wal_segment",
        "directory_index_artifact",
        "directory_index_control",
        "directory_source_control",
        "directory_source_artifact",
        "directory_index_wal",
        "directory_index_checkpoint",
        "directory_primary_checkpoint",
    }
)
ROOT_MEMBERS = {
    "artifact_root": "antfly/filesystem-objects/root/v1",
    "pgwire_spool": "antfly/pgwire/replication-spool/v1",
    "workflow_artifacts": None,  # Derived from the pinned session owner.
}


RAFT_CAPTURE_FILES = (
    "rotation.json",
    "cohort.manifest",
    "projection.afe",
    "primary.afe",
)


RAFT_COHORT_COMPONENTS = {
    "raft_cohort_snapshot": ("snapshot", "manifest", "projection", "primary"),
    "raft_cohort_selection": ("selection",),
    "raft_rotation_capture": ("manifest", "projection", "primary"),
}


RAFT_COHORT_ROLES = RAFT_COHORT_COMPONENTS["raft_cohort_snapshot"]
RAFT_RETENTION_ARTIFACTS = tuple(RAFT_COHORT_COMPONENTS)
PHYSICAL_FORMAT = "raft_physical_generation"
ORDINARY_STATE_FORMAT = "raft_ordinary_state"
ORDINARY_STATE_TREES = ("raft-log", "managed-apply", "snapshots")
RAFT_DIRECTORY_FORMATS = (PHYSICAL_FORMAT, ORDINARY_STATE_FORMAT)
MANAGED_PRIMARY_FORMAT = "raft_managed_primary"
RAFT_STATE_LOCAL_ROLES = {
    "consensus_wal": "raft-log/state-wal/directory.key",
    "apply_sentinel": "managed-apply/data-apply-store/directory.key",
}
RAFT_DIRECTORY_ROLES = (*RAFT_STATE_LOCAL_ROLES, "apply_group")
PHYSICAL_LOCAL_ROLES = {
    **RAFT_STATE_LOCAL_ROLES,
    "cohort_manifest": "cohort.manifest",
    "primary_file": "primary.aflite",
    "primary_field": "primary.aflite",
}


# The Raft CLI groups evidence by wrapper. SDK receipts flatten the same
# components into a table record. Keep a single list of required layers.
PRIMARY_CIPHERS = {
    "primary_file": {
        "cipher": "file_cipher",
        "envelope_cipher": "file_envelope_cipher",
        "scope_cipher": "file_scope_cipher",
    },
    "primary_field": {
        "cipher": "field_envelope_cipher",
        "value_cipher": "field_value_cipher",
    },
}
MANAGED_CIPHERS = tuple(
    field for fields in PRIMARY_CIPHERS.values() for field in fields.values()
)


def require_no_checkpoint_pins(row, fmt):
    """A directory receipt describes the current envelope only.

    An in-flight checkpoint may still own its predecessor after rewrap.
    Wait for all pins to drain and collect fresh evidence. The native writer
    omits an empty set, and an explicit empty array is also unambiguous.
    """
    if "pinned_checkpoints" not in row:
        return
    pins = row["pinned_checkpoints"]
    if fmt != "directory_key" or not isinstance(pins, list):
        raise ValueError("invalid pinned checkpoint inventory")
    if pins:
        raise ValueError("directory still has pinned checkpoints")


def managed_suites(row, role, check_ciphers, *, flat=False):
    suites = set()
    for nested, field in PRIMARY_CIPHERS[role].items():
        name = field if flat else nested
        if not check_ciphers and name not in row:
            continue
        value = row.get(name)
        if value not in ARCHIVE_CIPHERS:
            raise ValueError("invalid managed cipher evidence")
        suites.add(value)
    return suites


def raft_wrapper_cipher_fields(role):
    if role in PRIMARY_CIPHERS:
        return tuple(PRIMARY_CIPHERS[role])
    # Each of these streams has a separately wrapped data key. Manifest
    # and selection records carry a single authenticated cipher.
    if role in ("snapshot", "projection", "primary"):
        return ("cipher", "envelope_cipher")
    if role in (
        "manifest",
        "selection",
        "cohort_manifest",
        *RAFT_DIRECTORY_ROLES,
    ):
        return ("cipher",)
    raise ValueError("unknown retained Raft wrapper role")


def validate_wrapper_layers(row, role):
    """Reject misplaced cipher layers before filtering a CLI or fleet report."""
    allowed = raft_wrapper_cipher_fields(role)
    if not isinstance(row, dict) or any(
        not isinstance(field, str)
        or (field.endswith("_cipher") and field not in allowed)
        for field in row
    ):
        raise ValueError("unexpected Raft wrapper cipher layer")


def raft_wrapper_suites(row, check_ciphers):
    role = row["role"]
    validate_wrapper_layers(row, role)
    directory = role in RAFT_DIRECTORY_ROLES
    if "store_id" in row or (directory and "key_dependency" in row):
        store = row.get("store_id")
        if (
            not directory
            or not isinstance(store, str)
            or not re.fullmatch("[0-9a-f]{32}", store)
        ):
            raise ValueError("invalid Raft directory store identity")
    scoped = directory or role in PRIMARY_CIPHERS
    if "envelope_sha256" in row or (
        scoped and ("key_dependency" in row or "store_id" in row)
    ):
        digest = row.get("envelope_sha256")
        if (
            not scoped
            or "key_dependency" not in row
            or not isinstance(digest, str)
            or not re.fullmatch("[0-9a-f]{64}", digest)
        ):
            raise ValueError("invalid Raft envelope binding")
    if role in PRIMARY_CIPHERS:
        return managed_suites(row, role, check_ciphers)
    suites = set()
    for field in raft_wrapper_cipher_fields(role):
        if not check_ciphers and field not in row:
            continue
        if row.get(field) not in ARCHIVE_CIPHERS:
            raise ValueError("invalid Raft wrapper cipher")
        suites.add(row[field])
    return suites


def valid_cipher_count(value):
    """Storage inspectors emit unsigned counters, never JSON booleans."""
    return type(value) is int and 0 <= value < 2**64


def checkpoint_run_ids(ids, counts):
    """Keep the authenticated manifest order, including the empty checkpoint."""
    if (
        not isinstance(ids, list)
        or not isinstance(counts, dict)
        or counts.keys() != set(RUN_CIPHERS.values())
        or any(not valid_cipher_count(v) for v in counts.values())
        or len(ids) != sum(counts.values())
        or any(type(v) is not int or not 0 < v < 2**64 for v in ids)
        or len(set(ids)) != len(ids)
    ):
        raise ValueError("invalid checkpoint run inventory")
    return ids


def valid_source_pin(pin):
    return (
        isinstance(pin, str)
        and bool(re.fullmatch("[0-9a-f]{64}", pin))
        and pin != "0" * 64
    )


_EMPTY_SHA256 = hashlib.sha256(b"").hexdigest()


def valid_nonempty_pin(pin):
    """Reject missing pins and the digest of an empty identity or file."""
    return valid_source_pin(pin) and pin != _EMPTY_SHA256


def require_checkpoint_manifest(row):
    """A wrapper alone cannot reconcile primary or index cuts after rewrap."""
    if not valid_nonempty_pin(row.get("manifest_sha256")):
        raise ValueError("invalid checkpoint manifest digest")
    checkpoint_run_ids(row.get("run_ids"), row.get("run_cipher_counts"))


def source_artifact_cipher(row):
    """Validate the complete page-framed file even in key-only fleet audits."""
    logical, size = row.get("logical_bytes"), row.get("size_bytes")
    cipher = row.get("source_cipher")
    if (
        not valid_source_pin(row.get("source_pin"))
        or cipher not in ARCHIVE_CIPHERS
        or row.get("envelope_cipher") not in ARCHIVE_CIPHERS
        or type(logical) is not int
        # Even an empty AFB2 needs its header, footer framing and trailer.
        or not 64 + 10 + 32 <= logical < 2**64
        or type(size) is not int
        or size >= 2**64
        or size != 56 + logical + 40 * ((logical + 65535) // 65536)
    ):
        raise ValueError("invalid directory source artifact evidence")
    return cipher


def evidence_rows(rows):
    if not isinstance(rows, list) or any(not isinstance(row, dict) for row in rows):
        raise ValueError("expected an evidence array")
    return rows


def validate_wal_owner(owner, *, group=None):
    """Data WAL owners encode the local replica, independent of snapshot donor."""
    if not valid_name(owner):
        raise ValueError("invalid WAL owner")
    # Legacy cohorts can have opaque owner labels. A structured data owner
    # must agree with the group even when every envelope is self-consistent.
    if not owner.startswith("antfly/data-raft/wal/v1/"):
        return
    match = RAFT_SNAPSHOT_OWNER.fullmatch(owner)
    if (
        not match
        or not int(match[1], 16)
        or max(int(match[2]), int(match[3])) >= 2**64
        or (group is not None and int(match[2]) != group)
    ):
        raise ValueError("invalid Raft WAL owner or group")
    return match


def apply_group_key_path(group):
    return f"managed-apply/data-apply-groups/group-{group}/directory.key"


def physical_wrapper_locations(descriptor, *, ordinary=False):
    if not isinstance(descriptor, dict):
        raise ValueError("expected physical generation descriptor")
    group = descriptor.get("group")
    snapshots = descriptor.get("snapshots")
    if (
        type(group) is not int
        or not 0 < group < 2**64
        or not isinstance(snapshots, list)
        or (not ordinary and not snapshots)
    ):
        raise ValueError("invalid physical Raft group or snapshots")
    if (
        ordinary
        and not snapshots
        and (
            descriptor.get("cohort") is not None or descriptor.get("scope") is not None
        )
    ):
        raise ValueError("snapshot identity requires an ordinary snapshot")
    if "wal_owner" in descriptor:
        validate_wal_owner(descriptor["wal_owner"], group=group)
    paths = set()
    for snapshot in snapshots:
        path = snapshot.get("path") if isinstance(snapshot, dict) else None
        if not isinstance(path, str) or not path or path in paths:
            raise ValueError("invalid physical snapshot path")
        paths.add(path)
    if "historical_checkpoints" in descriptor:
        pins = evidence_rows(descriptor["historical_checkpoints"])
        if not pins or len(pins) > 65_536:
            raise ValueError("invalid historical checkpoint inventory")
        checkpoint_paths = set()
        for pin in pins:
            path = pin.get("path")
            sequence = pin.get("sequence")
            if (
                set(pin) != {"path", "sequence"}
                or type(sequence) is not int
                or not 0 <= sequence < 2**64
                or not isinstance(path, str)
                or path in checkpoint_paths
                or not re.fullmatch(
                    rf"(raft-log/state-wal|managed-apply/data-apply-store|managed-apply/data-apply-groups/group-{group})/manifest-[0-9]+\.checkpoint",
                    path,
                )
            ):
                raise ValueError("invalid historical checkpoint identity")
            checkpoint_paths.add(path)
    local_roles = RAFT_STATE_LOCAL_ROLES if ordinary else PHYSICAL_LOCAL_ROLES
    return {
        *local_roles.items(),
        ("apply_group", apply_group_key_path(group)),
        *((role, path) for path in paths for role in RAFT_COHORT_ROLES),
    }


def cut_number(copy, name):
    value = copy[name]
    if type(value) is not int or not 0 < value < 2**64:
        raise ValueError("invalid Raft cut")
    return value


def snapshot_identity(copy):
    validate_wal_owner(
        copy["owner"], group=cut_number(copy, "group") if "group" in copy else None
    )
    return _snapshot_file_identity(
        copy["owner"], cut_number(copy, "index"), cut_number(copy, "term")
    )


def _snapshot_file_identity(owner, index, term):
    """Mirror the shared file-key binding after verifying the family's owner."""
    digest = hashlib.sha256(
        b"antfly/raft/snapshot/replica-cut/v1\x00"
        + index.to_bytes(8, "little")
        + term.to_bytes(8, "little")
        + owner.encode()
    )
    return "antfly/raft/snapshot/file-key/v1", digest.hexdigest()


def cohort_identity(copy, role):
    """Reconstruct the AFSE member from the independently pinned Raft cut."""
    if role not in RAFT_COHORT_COMPONENTS[copy["format"]]:
        raise ValueError("unexpected cohort role")

    def hexadecimal(name, size):
        value = copy[name]
        if (
            not isinstance(value, str)
            or len(value) != size * 2
            or not re.fullmatch("[0-9a-f]+", value)
            or not int(value, 16)
        ):
            raise ValueError("invalid cohort binding")
        return value

    group = cut_number(copy, "group")
    cohort = hexadecimal("cohort", 32)
    if role == "selection":
        return (
            "antfly/managed-cohort/local-selection/v1",
            f"group-{group}/{hexadecimal('enrollment', 32)}/{cohort}/{hexadecimal('file_id', 16)}",
        )
    index, donor = cut_number(copy, "index"), cut_number(copy, "donor")
    term = cut_number(copy, "term")
    scope = hexadecimal("scope", 16)
    if role == "snapshot":
        return snapshot_identity(copy)
    member = f"{scope}/group-{group}/index-{index}"
    if role == "projection":
        return "antfly/data-raft/apply-snapshot/v1", member
    member += f"/term-{term}/donor-{donor}"
    if role == "manifest":
        return "antfly/data-raft/cohort-checkpoint/v1", member
    return "antfly/data-raft/cohort-primary/v1", f"{member}/{cohort}"


def descriptor_fields(row):
    """Keep even a null descriptor so malformed evidence cannot become legacy."""
    return {"key_dependency": row["key_dependency"]} if "key_dependency" in row else {}


def valid_name(value):
    return (
        isinstance(value, str)
        and bool(value.strip())
        and "\x00" not in value
        and len(value.encode("utf-8")) <= 1024
    )


@dataclass(frozen=True)
class EnvelopeDependency:
    """Authenticated AFSE identity, distinct from the retained artifact identity."""

    version: int
    scope: str
    role: str
    member: str
    revision: int
    key_reference: str
    key_version: str | None
    cipher: str
    recovery: str

    @staticmethod
    def check_replica_policy(row, path, *, owner=None):
        """Match enrollment to an independently constructed replica directory."""
        require_no_checkpoint_pins(row, "directory_key")
        if (
            row.get("index_format") not in ("primary", "graph")
            or row.get("required_wal_cipher") != "aes256-gcm"
        ):
            raise ValueError("invalid directory protection policy")
        # TableDirectoryKeys.configure uses the same indexed mount for the
        # table and its explicit journal. WALs and apply stores are separate.
        directory, table = replica_table_path(path)
        if table and row["index_format"] != "graph":
            raise ValueError("indexed replica requires graph enrollment")
        # Generic archive names are arbitrary. Classify detached consensus
        # stores by their authenticated role even after a disk is renamed.
        if (
            (
                isinstance(owner, str)
                and (
                    owner == STANDALONE_METADATA_OWNER
                    or owner.startswith(PRIMARY_DIRECTORY_OWNER_PREFIXES)
                )
            )
            or directory.rsplit("/", 1)[-1] in WORKFLOW_ROLES
            or directory.rsplit("/", 1)[-1] in ISSUER_JOBS
            or directory == "wal"
            or replica_wal_path(directory)
            or managed_wal_path(directory)
            or re.search(
                r"(?:^|/)(?:data-apply-store|"
                r"data-apply-groups/group-[1-9][0-9]*|metadata-apply-store|"
                r"replicas/wal|quepaxa-history-archives/(?:[0-9a-f]{64}/)?[1-9][0-9]*-[1-9][0-9]*/wal)\Z",
                directory,
            )
        ) and row["index_format"] != "primary":
            raise ValueError("standalone replica requires primary enrollment")

    @classmethod
    def check_directory_policy(cls, row, *, path, owner=None):
        """Validate a full verify-directory-key receipt before summarizing it."""
        if row.get("format") != "directory_key":
            raise ValueError("invalid directory protection policy")
        cls.check_replica_policy(row, path, owner=owner)
        return {field: row[field] for field in DIRECTORY_POLICY_FIELDS}

    @classmethod
    def retained_directory_policy(cls, row, *, path="", owner=None, required=False):
        """An older key-only audit may omit both settings, never just one."""
        if not required and not any(field in row for field in DIRECTORY_POLICY_FIELDS):
            require_no_checkpoint_pins(row, "directory_key")
            return None
        return cls.check_directory_policy(row, path=path, owner=owner)

    @classmethod
    def directory_receipt(cls, row, *, owner, path):
        cls.check_directory_policy(row, path=path, owner=owner)
        store = row.get("store_id")
        if not isinstance(store, str) or not re.fullmatch("[0-9a-f]{32}", store):
            raise ValueError("invalid directory receipt store_id")
        if not valid_nonempty_pin(row.get("sha256")):
            raise ValueError("invalid directory receipt sha256")
        return cls.read(row, "directory_key", owner=owner, required=True)

    @classmethod
    def directory_rotation(cls, before, after, *, owner, path, predecessor, successor):
        """Bind both independently verified receipts to the planned key change."""
        old = cls.directory_receipt(before, owner=owner, path=path)
        new = cls.directory_receipt(after, owner=owner, path=path)
        if (
            predecessor == successor
            or old.key_reference != predecessor
            or new.key_reference != successor
            or before["sha256"] == after["sha256"]
            or any(
                before[k] != after[k]
                for k in ("store_id", "index_format", "required_wal_cipher")
            )
        ):
            raise ValueError(
                "directory rotation did not preserve enrollment or change keys"
            )
        return new

    @classmethod
    def index_probe(cls, row, *, owner, expected_format):
        """Verify a physical index probe without upgrading it to recovery evidence."""
        if row.get("format") != expected_format:
            raise ValueError("unexpected index probe format")
        if expected_format in DIRECTORY_PHYSICAL_ONLY:
            if "committed_bytes" in row:
                raise ValueError("physical WAL scan cannot claim committed bytes")
        elif expected_format not in DIRECTORY_REPORTS:
            raise ValueError("unknown directory index probe")
        return cls.read(row, expected_format, owner=owner, required=True)

    @classmethod
    def read(
        cls,
        row,
        fmt,
        *,
        owner=None,
        required=False,
        cohort=None,
        primary=None,
        binding=None,
    ):
        check_nested_dependencies(fmt, row)
        if "key_dependency" not in row:
            # Source files always had owner-bound descriptors. Never downgrade
            # them to legacy key-ID-only evidence, even in key-only audits.
            if required or fmt in (
                "directory_source_artifact",
                "workflow_artifacts",
                *SEEDS,
            ):
                raise ValueError("missing required native key dependency")
            return None
        raw = row["key_dependency"]
        if not isinstance(raw, dict) or raw.keys() != {
            field.name for field in fields(cls)
        }:
            raise ValueError("invalid native key dependency fields")
        value = cls(**raw)
        cipher_field = "envelope_cipher"
        revision = 1
        if primary is not None:
            if row["role"] == "primary_file":
                if row.get("cipher") not in ARCHIVE_CIPHERS:
                    raise ValueError("invalid managed page cipher")
                cipher_field = "scope_cipher"
                revision = 2
            else:
                cipher_field = "cipher"
        elif cohort is not None and row["role"] in ("manifest", "selection"):
            cipher_field = "cipher"
            if "envelope_cipher" in row:
                raise ValueError("ambiguous single-record cipher")
        # AFSE v1 and v2 store opaque provider IDs. An object revision cannot
        # establish a separate key version, even for a numeric identifier.
        if (
            type(value.version) is not int
            or value.version != 1
            or type(value.revision) is not int
            or value.revision != revision
            or value.key_version is not None
            or not valid_name(value.key_reference)
            or not valid_name(value.member)
            or value.key_reference != row["wrapping_key_id"]
            or value.cipher not in ARCHIVE_CIPHERS
            or value.cipher != row.get(cipher_field)
        ):
            raise ValueError("inconsistent native key dependency")
        recovery = "cold_reopen_and_read"
        if primary is not None:
            scope, role, member = primary_identity(primary, row["role"])
        elif cohort is not None:
            scope, member = cohort_identity(cohort, row["role"])
            role = "raft_" + row["role"]
        elif binding is not None:
            scope, role, member = binding
        elif fmt == "raft_snapshot":
            scope, member = snapshot_identity(row)
            role = "raft_snapshot"
        elif fmt in DIRECTORY_REPORTS or fmt in DIRECTORY_PHYSICAL_ONLY:
            scope, role = "antfly/directory-primary-key/v1", "directory"
            # The owner comes from the separate inventory at collection
            # and again at v3+ fleet reconciliation.
            member = owner if owner is not None else value.member
        elif fmt == "aflite":
            role = "file"
            member = row.get("file_id", row.get("object_id"))
            suite = row.get("archive_cipher", row.get("cipher"))
            if (
                not isinstance(member, str)
                or not re.fullmatch("[0-9a-f]{32}", member)
                or row.get("object_id", member) != member
                or row.get("cipher", suite) != suite
                or suite not in ARCHIVE_CIPHERS
            ):
                raise ValueError("invalid Lite file identity or page cipher")
            scope = "antfly/lite-file-key/aes256-gcm/v1"
        elif fmt in ("afe", "managed_afe", NATIVE_PRIMARY_AFE_FORMAT):
            scope, role = "antfly/backup-stream-key/v1", "backup_stream"
            recovery = "restore_and_read"
            member = row.get("stream_id", row.get("object_id"))
            if (
                not isinstance(member, str)
                or not re.fullmatch("[0-9a-f]{32}", member)
                or row.get("object_id", member) != member
            ):
                raise ValueError("invalid archive stream identity")
        elif fmt in ROOT_MEMBERS:
            scope, role = "antfly/artifact-store/root/v1", "root_envelope"
            member = ROOT_MEMBERS[fmt]
            if fmt == "workflow_artifacts":
                # Match workflow_directory.Role.document.owner in Zig. The
                # session owner must come from the inventory, never the CLI.
                session = row.get("owner")
                if not valid_name(session) or (owner is not None and owner != session):
                    raise ValueError("invalid workflow session owner")
                member = workflow_owner(session, "document")
        elif fmt in SEEDS:
            generation = row.get("generation")
            if not valid_name(generation):
                raise ValueError("invalid standby seed generation")
            scope, role = SEEDS[fmt].scope, "backup_stream"
            recovery = "restore_and_read"
            member = hashlib.sha256(generation.encode()).hexdigest()
        elif fmt == "lake_cache_key":
            scope, role = "antfly/lake-range-cache/v1", "cache_envelope"
            recovery = "disposable"
            member = row["owner"]
        else:
            raise ValueError("unexpected native key dependency")
        if (value.scope, value.role, value.member, value.recovery) != (
            scope,
            role,
            member,
            recovery,
        ):
            raise ValueError("native key dependency differs from artifact")
        return value


@dataclass(frozen=True)
class ManagedGeneration:
    """File and field envelopes observed together at one managed table cut."""

    kind: str
    primary_binding: str
    policy_id: str
    file_id: str
    file_envelope_sha256: str
    field_envelope_sha256: str

    @classmethod
    def from_table(cls, table, *, policy_id=None):
        # Retained predecessors can inherit the catalog policy from the
        # active generation, after the two primary bindings have matched.
        policy = table.get("policy_id", policy_id)
        if (
            not isinstance(policy, str)
            or not re.fullmatch("[0-9a-f]{32}", policy)
            or not int(policy, 16)
            or (policy_id is not None and policy != policy_id)
        ):
            raise ValueError("invalid managed generation policy")
        pair = table["key_dependencies"]
        return cls(
            kind=pair["kind"],
            primary_binding=pair["primary_binding"],
            policy_id=policy,
            file_id=table["file_id"],
            file_envelope_sha256=pair["file_envelope_sha256"],
            field_envelope_sha256=pair["field_envelope_sha256"],
        )

    def owner_binding(self, table):
        # The primary binds the complete immutable table policy. A rewrap
        # or rekey can change the file ID and both envelope digests.
        return ("managed_policy", self.primary_binding), (
            self.kind,
            table,
            self.policy_id,
        )


@dataclass(frozen=True)
class KeyDependency:
    """One evidence-backed key use. Keep roles separate until matching targets.

    A provider key version is independent of a storage generation, stream ID,
    policy revision or S3 object version. Local wrapping IDs are opaque.
    Only record cipher suites actually observed for this component.
    """

    scope: str
    role: str | None
    key_reference: str
    member: str | int | None = None
    key_version: str | None = None
    ciphers: frozenset[str] = frozenset()
    envelope: EnvelopeDependency | None = None
    managed_generation: ManagedGeneration | None = None

    def __post_init__(self):
        if self.role is not None and (
            not isinstance(self.role, str) or not self.role.strip()
        ):
            raise ValueError("invalid key role")
        if not isinstance(self.key_reference, str) or not self.key_reference.strip():
            raise ValueError("invalid wrapping key evidence")

    def manifest_record(self):
        """Preserve per-member uses even when several roles share one key."""
        record = {
            "scope": self.scope,
            "role": self.role,
            "member": self.member,
            "key_reference": self.key_reference,
            "key_version": self.key_version,
            "ciphers": sorted(self.ciphers),
            "envelope": asdict(self.envelope) if self.envelope else None,
            "recovery": self.recovery,
            "recovery_checks": sorted(self.recovery_checks),
        }
        if self.managed_generation is not None:
            record["managed_generation"] = asdict(self.managed_generation)
        return record

    @property
    def recovery(self):
        """Required operation, independent of a verified envelope or drill receipt."""
        if self.envelope is not None:
            return self.envelope.recovery
        # Legacy inventories and root data keys can lack a descriptor. Keep
        # the envelope null and derive only the work required by the format.
        if self.scope == TENANT_SNAPSHOT:
            return "restore_and_read"
        if self.scope == "managed_directory":
            return "cold_reopen_and_read"
        if self.scope not in RETAINED_FORMATS:
            # Provider-only inventory cannot identify an engine recovery path.
            return None
        if self.scope == "lake_cache_key":
            return "disposable"
        if self.scope in BACKUP_FORMATS:
            # The outer archive and provider key permit restore. Its nested
            # data keys must also work when reopening the restored storage.
            if (
                self.scope == "aflite"
                or (self.scope == "managed_afe" and self.role in ("file", "field"))
                or (self.scope == NATIVE_PRIMARY_AFE_FORMAT and self.role == "primary")
            ):
                return "cold_reopen_and_read"
            return "restore_and_read"
        return "cold_reopen_and_read"

    @property
    def recovery_checks(self):
        """Per-copy checks required for backup recovery in fleet plans v5+."""
        return (
            BACKUP_RECOVERY_CHECKS
            if self.scope == TENANT_SNAPSHOT or self.scope in BACKUP_FORMATS
            else frozenset()
        )


PARTIAL_CIPHER_FORMATS = (
    NATIVE_PRIMARY_AFE_FORMAT,
    *RAFT_DIRECTORY_FORMATS,
    "raft_snapshot",
    "directory_key",
)


@dataclass(frozen=True)
class RetainedDependencies:
    components: tuple[KeyDependency, ...]
    # None means the audit selected keys only. Partial evidence can establish
    # presence of a retiring cipher but cannot clear an unobserved one.
    cipher_scope_complete: bool | None
    # Aggregate directory counts span three owners and cannot be attributed
    # to any single wrapping key.
    directory_ciphers: frozenset[str] = frozenset()

    @property
    def keys(self):
        return {component.key_reference for component in self.components}

    @property
    def ciphers(self):
        return {
            cipher for component in self.components for cipher in component.ciphers
        } | self.directory_ciphers

    def local_verdict(self, fmt, targets, retiring_ciphers):
        """Recompute the scope verdict independently of wider fleet targets."""
        matches = sorted(self.ciphers.intersection(retiring_ciphers))
        required, unresolved = targets.match_all(self.components)
        if unresolved:
            status = "unverified"
        elif required:
            status = "requires_key"
        elif matches:
            status = "uses_retiring_archive_cipher"
        elif retiring_ciphers and self.cipher_scope_complete is not True:
            status = "unverified"
        else:
            status = "verified_other_key" if targets.keys else "verified"
        result = {"status": status}
        if retiring_ciphers:
            result["matched_archive_ciphers"] = matches
            if fmt in PARTIAL_CIPHER_FORMATS:
                result["cipher_scope_complete"] = self.cipher_scope_complete
        if status == "unverified":
            result["reason"] = (
                "unresolved_key_reference"
                if unresolved
                else "archive_cipher_unverified"
            )
        return result


def archive_ciphers(protection, *, require_envelope=True, require_payload=True):
    """Project only authenticated suites. Older key-only reports can omit them."""
    suites = {}
    for field, required in (
        ("cipher", require_payload),
        ("envelope_cipher", require_envelope),
    ):
        if field in protection or required:
            value = protection.get(field)
            if value not in ARCHIVE_CIPHERS:
                return None
            suites[field] = value
    return suites


def cohort_descriptors(copy, *, required=False):
    """Legacy reports may omit the entire set. Never accept a partial set."""
    roles = RAFT_COHORT_COMPONENTS[copy["format"]]
    rows = copy["wrappers"]
    if "snapshot" in roles and "owner" in copy:
        validate_wal_owner(copy["owner"], group=cut_number(copy, "group"))
    if (
        not isinstance(rows, list)
        or len(rows) != len(roles)
        or any(not isinstance(row, dict) for row in rows)
        or {row["role"] for row in rows} != set(roles)
    ):
        raise ValueError("incomplete cohort dependencies")
    for row in rows:
        raft_wrapper_suites(row, False)
    required = required or any("key_dependency" in row for row in rows)
    return {
        row["role"]: EnvelopeDependency.read(
            row, copy["format"], required=required, cohort=copy
        )
        for row in rows
    }


def primary_identity(primary, role):
    kind = {"relational": "column", "document": "document"}[primary["kind"]]
    binding, file_id = primary["primary_binding"], primary["file_id"]
    if (
        not re.fullmatch("[a-f0-9]{64}", binding)
        or not re.fullmatch("[a-f0-9]{32}", file_id)
        or not int(binding, 16)
        or not int(file_id, 16)
    ):
        raise ValueError("invalid primary identity")
    if role == "primary_file":
        return f"antfly/lite/protected-{kind}-file/v2", "file", f"{binding}/{file_id}"
    if role != "primary_field":
        raise ValueError("invalid primary component")
    scope = f"antfly/protected-{kind}/field-key/v1"
    member = hashlib.sha256(
        scope.encode() + b"\0" + bytes.fromhex(binding + file_id)
    ).hexdigest()
    return scope, "field", member


def physical_descriptors(copy, *, required=False):
    """Resolve each envelope against its pinned owner, base cut or snapshot path."""
    fmt = copy["format"]
    rows = evidence_rows(copy["wrappers"])
    standalone = fmt == MANAGED_PRIMARY_FORMAT
    desc = copy if standalone else copy["descriptor"]
    if standalone:
        expected = {"primary_file", "primary_field"}
        actual = {row["role"] for row in rows}
    else:
        expected = physical_wrapper_locations(
            desc, ordinary=fmt == ORDINARY_STATE_FORMAT
        )
        actual = {(row["role"], row["path"]) for row in rows}
    if expected != actual or len(rows) != len(expected):
        raise ValueError("incomplete Raft generation evidence")
    for row in rows:
        raft_wrapper_suites(row, False)
    if not required and not any("key_dependency" in row for row in rows):
        return {}
    cuts = {}
    if not standalone:
        if not valid_name(desc["wal_owner"]):
            raise ValueError("invalid WAL owner")
        for entry in desc["snapshots"]:
            cut = entry["cut"]
            path = entry["path"]
            expected_path = f"snapshots/state-{cut_number(cut, 'index')}-{cut_number(cut, 'term')}.snap"
            retained = re.fullmatch(r"snapshots/retained/([0-9a-f]{64})\.snap", path)
            if path != expected_path and not (retained and int(retained[1], 16)):
                raise ValueError("invalid snapshot path for Raft cut")
            cuts[path] = cut
    result = {}
    for row in rows:
        role = row["role"]
        key = role if standalone else (role, row["path"])
        if role in ("primary_file", "primary_field"):
            dep = EnvelopeDependency.read(row, fmt, primary=desc, required=True)
        elif role in RAFT_DIRECTORY_ROLES:
            if "envelope_cipher" in row:
                raise ValueError("ambiguous directory cipher")
            owner = desc["wal_owner"]
            if role != "consensus_wal":
                scope = desc["apply_scope"]
                projection = (
                    root_projection(scope)
                    if role == "apply_sentinel"
                    else group_projection(scope, cut_number(desc, "group"))
                )
                owner = projection.owner
            dep = EnvelopeDependency.read(
                dict(row, envelope_cipher=row["cipher"]),
                "directory_key",
                owner=owner,
                required=True,
            )
        else:
            base = role == "cohort_manifest"
            cut = desc["base_cut"] if base else cuts[row["path"]]
            identity = dict(
                format="raft_cohort_snapshot",
                owner=desc["wal_owner"],
                group=desc["group"],
                scope=desc["scope"],
                cohort=desc["cohort"],
                index=cut["index"],
                term=cut["term"],
                donor=cut["donor"],
            )
            dep = EnvelopeDependency.read(
                dict(row, role="manifest") if base else row,
                fmt,
                cohort=identity,
                required=True,
            )
        result[key] = dep
    return result


def valid_transfer_scope(scope):
    return (
        isinstance(scope, str)
        and re.fullmatch("[0-9a-f]{32}", scope)
        and int(scope, 16) != 0
    )


# Bound only the immutable import. The post-cut Raft journal can grow independently.
MAX_NATIVE_RETURN_RECEIPTS = 4096
RAFT_TRANSFER_FIELDS = (
    "transfer_scope",
    "payload_key_id",
    "witness_key_id",
    "primary_key_id",
    "frozen_key_id",
)


_RAFT_SNAPSHOT_FIELDS = frozenset(
    (
        *RAFT_TRANSFER_FIELDS,
        "native_return",
        "transfer_dependencies",
        "transfer_materialization",
        "transfer_ciphers",
    )
)
# The transfer inside a checksummed Raft container authenticates no WAL owner.
RAFT_TRANSFER_CUT = frozenset({"group", "index", "term", "digest", "transfer_scope"})
RAFT_TRANSFER_REPORT_FIELDS = (_RAFT_SNAPSHOT_FIELDS - {"native_return"}) | {
    *RAFT_TRANSFER_CUT,
    "format",
    "outer_protected",
    "size_bytes",
    "sha256",
}


_DIRECTORY_RECOVERY_FIELDS = frozenset(
    (
        "managed_checkpoint_verification",
        "restore_spools",
        "quepaxa_generation",
        "quepaxa_history",
        "quepaxa_package_sha256",
        "quepaxa_transfer",
        "quepaxa_catalog_snapshot",
    )
)


def check_nested_dependencies(fmt, row):
    """Reject nested key claims that the selected artifact decoder would skip."""
    require_no_checkpoint_pins(row, fmt)
    if fmt != "directory_key" and not _DIRECTORY_RECOVERY_FIELDS.isdisjoint(row):
        raise ValueError("unexpected directory recovery evidence")
    if fmt != NATIVE_RETURN_BUNDLE_FORMAT and "transfer" in row:
        raise ValueError("unexpected native return transfer evidence")
    if fmt != RAFT_TRANSFER_FORMAT and "outer_protected" in row:
        raise ValueError("unexpected Raft transfer container claim")
    snapshot_fields = _RAFT_SNAPSHOT_FIELDS
    if fmt == RAFT_TRANSFER_FORMAT:
        if (
            row.get("outer_protected") is not False
            or {
                "owner",
                "key_dependency",
                "wrapping_key_id",
                "envelope_cipher",
                "cipher",
                "ciphertext_digest",
            }
            & row.keys()
        ):
            raise ValueError("unexpected Raft transfer envelope")
        snapshot_fields = {"native_return"}
    if fmt == NATIVE_RETURN_BUNDLE_FORMAT:
        if {
            "key_dependency",
            "wrapping_key_id",
            "wrappers",
            "envelope_cipher",
        } & row.keys():
            raise ValueError("unexpected outer native return envelope")
        snapshot_fields = snapshot_fields - {"transfer_scope"}
    if fmt != "raft_snapshot" and not snapshot_fields.isdisjoint(row):
        raise ValueError("unexpected Raft snapshot transfer evidence")


# These claims are meaningful only at the level that decodes them. In
# particular, a report projection must not silently discard an additional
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


def check_component_fields(row, allowed):
    if not (COMPONENT_FIELDS - allowed).isdisjoint(row):
        raise ValueError("unexpected key claim outside its retained component")


def check_nested_key_claims(row, allowed=frozenset()):
    """Never ignore a dependency the enclosing receipt cannot account for."""
    check_nested_dependencies(None, row)
    check_component_fields(row, allowed)


def raft_return_binding(snapshot):
    """Protected Raft imports retain the approved request-ordered receipt digest."""
    binding = snapshot.get("native_return")
    if binding is None:
        return None
    if (
        not isinstance(binding, dict)
        or binding.keys()
        != {"plan_sha256", "cut", "receipt_set_sha256", "receipt_count"}
        or any(
            not isinstance(binding[field], str)
            or not re.fullmatch("[0-9a-f]{64}", binding[field])
            for field in ("plan_sha256", "receipt_set_sha256")
        )
        or type(snapshot.get("index")) is not int
        or type(binding["cut"]) is not int
        or not 2 <= binding["cut"] <= snapshot["index"] < 2**64
        or type(binding["receipt_count"]) is not int
        or not 0 <= binding["receipt_count"] < binding["cut"]
        or binding["receipt_count"] > MAX_NATIVE_RETURN_RECEIPTS
        or not valid_transfer_scope(snapshot.get("transfer_scope"))
    ):
        raise ValueError("invalid native Raft return binding")
    return binding


def raft_transfer_roles(receipt):
    """Check the role of every transfer key before deduplicating dependencies."""
    if raft_return_binding(receipt) is not None and (
        any(field not in receipt for field in RAFT_TRANSFER_FIELDS)
        or receipt["payload_key_id"] is None
        or receipt["primary_key_id"] is None
        or receipt["witness_key_id"] is None
    ):
        raise ValueError("incomplete returned Raft transfer evidence")
    if not any(field in receipt for field in RAFT_TRANSFER_FIELDS):
        return ()
    if not all(field in receipt for field in RAFT_TRANSFER_FIELDS):
        raise ValueError("incomplete Raft snapshot transfer evidence")
    if not valid_transfer_scope(receipt.get("transfer_scope")):
        raise ValueError("invalid Raft snapshot transfer scope")
    # Explicit nulls distinguish absent native stores from incomplete evidence.
    primary = receipt["primary_key_id"]
    frozen = receipt["frozen_key_id"]
    witness = receipt["witness_key_id"]
    if primary is None and (frozen is not None or witness is not None):
        raise ValueError("Raft snapshot native evidence lacks a primary")
    # Projection-only transfers have no native stores. A protected directory
    # always binds its primary to an authenticated materialization witness.
    if primary is not None and witness is None:
        raise ValueError("Raft directory transfer evidence lacks a witness")
    roles = [("payload", receipt["payload_key_id"])]
    roles.extend(
        (name, key)
        for name, key in (
            ("primary", primary),
            ("frozen", frozen),
            ("witness", witness),
        )
        if key is not None
    )
    if any(not isinstance(key, str) or not key.strip() for _, key in roles):
        raise ValueError("invalid Raft snapshot transfer key evidence")
    return roles


def raft_transfer_ciphers(receipt, roles, required):
    """Bind each authenticated inner suite to its transfer key role."""
    if "transfer_ciphers" not in receipt:
        if required and roles:
            raise ValueError("Raft transfer cannot establish cipher coverage")
        return {}
    evidence = receipt["transfer_ciphers"]
    expected = {"payload", "witness", "primary", "frozen"}
    if (
        not isinstance(evidence, dict)
        or set(evidence) != expected
        or {name for name in evidence if evidence[name] is not None}
        != {name for name, _ in roles}
        or not roles
    ):
        raise ValueError("inconsistent Raft transfer cipher roles")

    def suite(name):
        if name not in ARCHIVE_CIPHERS:
            raise ValueError("invalid Raft transfer cipher")
        return name

    payload = evidence["payload"]
    if not isinstance(payload, dict) or set(payload) != {"envelope_cipher", "cipher"}:
        raise ValueError("invalid Raft transfer payload ciphers")
    result = {"payload": {suite(value) for value in payload.values()}}
    if evidence["witness"] is not None:
        result["witness"] = {suite(evidence["witness"])}
    for role in ("primary", "frozen"):
        checkpoint = evidence[role]
        if checkpoint is None:
            continue
        if (
            not isinstance(checkpoint, dict)
            or set(checkpoint)
            != {"envelope_cipher", "manifest_cipher", "runs", *RUN_CIPHERS}
            or any(
                not valid_cipher_count(checkpoint[field])
                for field in ("runs", *RUN_CIPHERS)
            )
            # native_snapshot.max_files includes the manifest and envelope.
            or checkpoint["runs"] > 1_000_000 - 2
            or sum(checkpoint[field] for field in RUN_CIPHERS) != checkpoint["runs"]
        ):
            raise ValueError("invalid Raft transfer checkpoint cipher counts")
        result[role] = {
            suite(checkpoint["envelope_cipher"]),
            suite(checkpoint["manifest_cipher"]),
            *(name for field, name in RUN_CIPHERS.items() if checkpoint[field]),
        }
    return result


def transfer_descriptors(copy, *, required=False):
    """Bind the nested envelopes to the authenticated transfer, independent of WAL rewrap."""
    roles = raft_transfer_roles(copy)
    if not ({"transfer_dependencies", "transfer_materialization"} & copy.keys()):
        if roles and (
            required
            or "key_dependency" in copy
            or copy.get("native_return") is not None
        ):
            raise ValueError("missing required transfer descriptors")
        return {}
    owner = validate_wal_owner(
        copy["owner"], group=cut_number(copy, "group") if "group" in copy else None
    )
    if not owner:
        raise ValueError("inconsistent Raft transfer descriptors")
    EnvelopeDependency.read(copy, "raft_snapshot", required=True)
    return _transfer_descriptors(copy, roles, owner[2], "raft")


def quepaxa_generation(copy):
    """Validate the selected journal identity on both inventories and native rows."""
    if "quepaxa_generation" not in copy:
        return None
    pin = copy["quepaxa_generation"]
    if isinstance(pin, dict) and pin.get("id") is None:
        if (
            "quepaxa_history" in copy
            or pin.keys()
            != {
                "id",
                "selector_sha256",
                "cut_index",
                "cut_hash",
                "snapshot_hash",
                "snapshot_index",
                "group",
                "transfer_scope",
            }
            or any(
                pin[key] is not None
                for key in ("selector_sha256", "cut_index", "cut_hash")
            )
            or not isinstance(pin["snapshot_hash"], str)
            or not re.fullmatch("[0-9a-f]{64}", pin["snapshot_hash"])
            or not valid_transfer_scope(pin["transfer_scope"])
            or pin["group"] == CATALOG_GROUP
            or any(
                type(pin[k]) is not int or not 0 < pin[k] < 2**64
                for k in ("snapshot_index", "group")
            )
        ):
            raise ValueError("invalid QuePaxa successor pin")
        return pin
    digests = {"id": 32, "selector_sha256": 64, "snapshot_hash": 64, "cut_hash": 64}
    catalog = isinstance(pin, dict) and "catalog_owner" in pin
    binding = CATALOG_BINDING_FIELDS if catalog else {"transfer_scope"}
    if not catalog and isinstance(pin, dict) and "install_tag" in pin:
        digests["install_tag"] = 64
    if (
        "quepaxa_history" in copy
        or not isinstance(pin, dict)
        or pin.keys() != {*digests, "snapshot_index", "cut_index", *binding, "group"}
        or any(
            not isinstance(pin[field], str)
            or not re.fullmatch(f"[0-9a-f]{{{width}}}", pin[field])
            for field, width in digests.items()
        )
        or not valid_nonempty_pin(pin["selector_sha256"])
        or catalog != (pin["group"] == CATALOG_GROUP)
        or (not catalog and not valid_transfer_scope(pin["transfer_scope"]))
        or any(
            type(pin[field]) is not int or not 0 < pin[field] < 2**64
            for field in ("snapshot_index", "cut_index", "group")
        )
        or pin["snapshot_index"] > pin["cut_index"]
        or (
            pin["snapshot_index"] == pin["cut_index"]
            and pin["snapshot_hash"] != pin["cut_hash"]
        )
    ):
        raise ValueError("invalid QuePaxa generation pin")
    if catalog:
        require_catalog_binding(pin)
    require_generation_selector(pin)
    return pin


CATALOG_RESTART_FIELDS = CATALOG_BINDING_FIELDS | {
    "group",
    "selector_sha256",
    "snapshot_index",
    "snapshot_hash",
    "cut_index",
    "cut_hash",
}


def catalog_restart_pin(use):
    """Recover the audited selector from a catalog key use, including both cuts."""
    if (
        use.get("backend") != "quepaxa"
        or use.get("group") != CATALOG_GROUP
        or use.get("transfer_role") != "catalog_snapshot"
        or use.get("generation_id") is None
        or not CATALOG_RESTART_FIELDS <= use.keys()
        or "transfer_scope" in use
        or "install_tag" in use
    ):
        raise ValueError("invalid QuePaxa catalog restart binding")
    pin = {name: use[name] for name in CATALOG_RESTART_FIELDS}
    pin["id"] = use["generation_id"]
    try:
        return quepaxa_generation({"quepaxa_generation": pin})
    except ValueError as exc:
        raise ValueError("invalid QuePaxa catalog restart selector") from exc


def quepaxa_package_digest(copy):
    """Each retained snapshot has one pinned, nonempty transfer file."""
    pin = quepaxa_generation(copy) or copy.get("quepaxa_history", {})
    if "snapshot_index" not in pin:
        if "quepaxa_package_sha256" in copy:
            raise ValueError("unexpected QuePaxa package digest")
        return None
    digest = copy.get("quepaxa_package_sha256")
    if not valid_nonempty_pin(digest):
        raise ValueError("invalid or missing QuePaxa package digest")
    return digest


def catalog_snapshot_dependency(receipt, pin, digest):
    """Catalog snapshots use the shared protected file envelope, never data transfer roles."""
    if (
        not isinstance(receipt, dict)
        or receipt.keys()
        != {
            "format",
            "owner",
            "index",
            "term",
            "size_bytes",
            "sha256",
            "digest",
            "ciphertext_digest",
            "cipher",
            "changed",
            "key_dependency",
            "wrapping_key_id",
            "envelope_cipher",
        }
        or receipt["format"] != "quepaxa_catalog_snapshot"
        or receipt["owner"] != pin["catalog_owner"]
        or cut_number(receipt, "index") != pin["snapshot_index"]
        or cut_number(receipt, "term") != 1
        or cut_number(receipt, "size_bytes") <= 12
        or receipt["sha256"] != digest
        or not valid_nonempty_pin(receipt["digest"])
        or not valid_nonempty_pin(receipt["ciphertext_digest"])
        or receipt["cipher"] not in ARCHIVE_CIPHERS
        or receipt["changed"] is not False
    ):
        raise ValueError("invalid QuePaxa catalog snapshot receipt")
    scope, member = _snapshot_file_identity(
        pin["catalog_owner"], pin["snapshot_index"], 1
    )
    return EnvelopeDependency.read(
        receipt,
        "raft_snapshot",
        binding=(scope, "raft_snapshot", member),
        required=True,
    )


def quepaxa_transfer(copy):
    """Require native transfer evidence for every pinned snapshot package."""
    package = quepaxa_package_digest(copy)
    history = copy.get("quepaxa_history")
    generation = copy.get("quepaxa_generation", {})
    if "catalog_owner" in generation:
        if "quepaxa_transfer" in copy:
            raise ValueError("data transfer supplied for a catalog snapshot")
        receipt = copy.get("quepaxa_catalog_snapshot")
        dependency = catalog_snapshot_dependency(receipt, generation, package)
        return {"catalog_snapshot": dependency}, {
            "catalog_snapshot": {receipt["cipher"], dependency.cipher}
        }
    if "quepaxa_catalog_snapshot" in copy:
        raise ValueError("unexpected QuePaxa catalog snapshot")
    if package is None and not (history and history["compacted"]):
        if "quepaxa_transfer" in copy:
            raise ValueError("unexpected QuePaxa transfer evidence")
        return {}, {}
    pin = copy.get("quepaxa_generation") or history
    if history:
        group = cut_number(history["ready"], "group")
        cut = cut_number(history["ready"]["cut"], "index")
    else:
        group, cut = pin["group"], pin["cut_index"] or pin["snapshot_index"]
    index = cut_number(pin, "snapshot_index")
    if index > cut:
        raise ValueError("invalid QuePaxa checkpoint transfer")
    return _quepaxa_transfer_components(
        copy.get("quepaxa_transfer"), group, index, pin["transfer_scope"]
    )


def validate_raft_transfer_cut(row):
    if (
        not RAFT_TRANSFER_CUT <= row.keys()
        or not valid_transfer_scope(row["transfer_scope"])
        or not valid_nonempty_pin(row["digest"])
    ):
        raise ValueError("invalid Raft transfer cut")
    for field in ("group", "index", "term"):
        cut_number(row, field)


def raft_transfer_dependencies(row):
    """Verify every directory transfer role independently of WAL encryption."""
    validate_raft_transfer_cut(row)
    if (
        row.get("format") != RAFT_TRANSFER_FORMAT
        or row.get("outer_protected") is not False
        or row.get("witness_key_id") is None
        or row.get("primary_key_id") is None
        or "size_bytes" not in row
    ):
        raise ValueError("invalid standalone Raft transfer")
    cut_number(row, "size_bytes")
    roles = raft_transfer_roles(row)
    return _transfer_descriptors(
        row, roles, row["group"], "raft"
    ), raft_transfer_ciphers(row, roles, True)


def validate_return_pin(row):
    """A protected return carries the state immediately before its seal."""
    cut_number(row, "group")
    if (
        cut_number(row, "index") >= 2**64 - 2
        or cut_number(row, "source_epoch") == 2**64 - 1
        or not valid_transfer_scope(row.get("transfer_scope"))
        or not all(
            valid_nonempty_pin(row.get(key))
            for key in ("image_sha256", "plan_sha256", "receipts_sha256")
        )
    ):
        raise ValueError("invalid native return identity")


def native_return_dependencies(row):
    """A standalone return has transfer keys and no outer WAL envelope."""
    validate_return_pin(row)
    if "source_seals_sha256" in row and (
        row["source_epoch"] != 2 or not valid_nonempty_pin(row["source_seals_sha256"])
    ):
        raise ValueError("invalid native return source seal binding")
    return _quepaxa_transfer_components(
        row.get("transfer"), row["group"], row["index"], row["transfer_scope"]
    )


def _quepaxa_transfer_components(transfer, group, index, scope):
    if (
        not isinstance(transfer, dict)
        or transfer.keys()
        != {
            *RAFT_TRANSFER_FIELDS,
            "index",
            "transfer_ciphers",
            "transfer_dependencies",
            "transfer_materialization",
        }
        or transfer["transfer_scope"] != scope
        or cut_number(transfer, "index") != index
        or transfer["witness_key_id"] is None
        or transfer["primary_key_id"] is None
    ):
        raise ValueError("invalid QuePaxa checkpoint transfer")
    roles = raft_transfer_roles(transfer)
    return _transfer_descriptors(
        transfer, roles, group, "quepaxa"
    ), raft_transfer_ciphers(transfer, roles, True)


def _transfer_descriptors(copy, roles, group, backend):
    """Both consensus backends use the same authenticated apply snapshot format."""
    raw = copy.get("transfer_dependencies")
    materialization = copy.get("transfer_materialization")
    if (
        not roles
        or not isinstance(raw, dict)
        or set(raw) != {"payload", "primary", "frozen", "witness"}
        or {name for name, value in raw.items() if value is not None}
        != {name for name, _ in roles}
        or not isinstance(materialization, str)
        or not re.fullmatch("[0-9a-f]{32}", materialization)
    ):
        raise ValueError("inconsistent Raft transfer descriptors")
    raft_transfer_ciphers(copy, roles, True)
    cut = f"{copy['transfer_scope']}/group-{group}/index-{cut_number(copy, 'index')}"
    descriptors = {}
    for role, key in roles:
        cipher = copy["transfer_ciphers"][role]
        if role != "witness":
            cipher = cipher["envelope_cipher"]
        if role == "payload":
            scope, member = "antfly/data-raft/apply-snapshot/v1", cut
        elif role == "witness":
            scope, member = (
                "antfly/data-raft/apply-snapshot-witness/v1",
                f"{cut}/{materialization}",
            )
        else:
            scope, member = (
                "antfly/directory-primary-key/v1",
                f"{backend}/native/{cut}/{role}",
            )
        descriptors[role] = EnvelopeDependency.read(
            dict(key_dependency=raw[role], wrapping_key_id=key, envelope_cipher=cipher),
            "raft_snapshot",
            binding=(scope, "raft_transfer_" + role, member),
            required=True,
        )
    return descriptors


# Local inventory admission and strict reconciliation share this registry.
# Each format must select one authenticated envelope layout.
SINGLE_ENVELOPES = frozenset(
    {
        *DIRECTORY_REPORTS,
        *ROOT_MEMBERS,
        "afe",
        "aflite",
        "managed_afe",
        "lake_cache_key",
        *SEEDS,
        "raft_snapshot",
    }
)
RETAINED_FORMATS = SINGLE_ENVELOPES.union(
    RAFT_COHORT_COMPONENTS,
    RAFT_DIRECTORY_FORMATS,
    {
        MANAGED_PRIMARY_FORMAT,
        NATIVE_PRIMARY_AFE_FORMAT,
        NATIVE_RETURN_BUNDLE_FORMAT,
        RAFT_TRANSFER_FORMAT,
        "native_repository",
    },
)


def native_archive_descriptors(copy, *, owners=None, required=False):
    """A native stream and every mounted primary form one evidence set."""
    rows = evidence_rows(copy["native_primaries"])
    if not rows:
        raise ValueError("empty native primary inventory")
    required = (
        required
        or "key_dependency" in copy
        or any("key_dependency" in row for row in rows)
    )
    outer = EnvelopeDependency.read(copy, NATIVE_PRIMARY_AFE_FORMAT, required=required)
    members = {}
    for row in rows:
        group = row["group_id"]
        if type(group) is not int or not 0 < group < 2**64 or group in members:
            raise ValueError("invalid retained primary groups")
        members[group] = EnvelopeDependency.read(
            row,
            "directory_key",
            required=required,
            owner=owners[group] if owners is not None else None,
        )
    if owners is not None and members.keys() != owners.keys():
        raise ValueError("incomplete native primary descriptor coverage")
    return outer, members


def managed_envelope_bindings(details):
    """Reconcile each authenticated envelope independently of its container."""
    # A file-only rewrap can preserve the field envelope. Compare the
    # validated AFSE descriptor (including role and physical member) across
    # archives and live, retired or cancelled generations sharing its bytes.
    for role in ("file", "field"):
        yield details[role + "_envelope_sha256"], ("managed_envelope", details[role])


def managed_descriptors(tables, *, required=False):
    """Bind each restored file and field record to the same physical generation."""
    rows = evidence_rows(tables)
    # Older inventories may have physical identities without descriptors.
    for row in rows:
        check_nested_key_claims(row, TABLE_KEY_FIELDS)
        for field in ("file_id", "policy_id"):
            if field in row and (
                not isinstance(row[field], str)
                or not re.fullmatch("[0-9a-f]{32}", row[field])
            ):
                raise ValueError("invalid managed table identity")
    if not required and not any("key_dependencies" in row for row in rows):
        return {}
    if not rows:
        raise ValueError("missing managed table evidence")
    result = {}
    members = set()
    for table in rows:
        details = table.get("key_dependencies")
        if not isinstance(details, dict) or details.keys() != {
            "kind",
            "primary_binding",
            "file",
            "field",
            "file_envelope_sha256",
            "field_envelope_sha256",
        }:
            raise ValueError("incomplete managed key descriptors")
        for role in ("file", "field"):
            digest = details[role + "_envelope_sha256"]
            if not valid_nonempty_pin(digest):
                raise ValueError("invalid managed envelope digest")
        name = table["table"]
        if not valid_name(name) or name in result:
            raise ValueError("invalid managed table name")
        primary = {
            "kind": details["kind"],
            "primary_binding": details["primary_binding"],
            "file_id": table["file_id"],
        }
        pair = result[name] = {}
        for role in ("file", "field"):
            component = {
                "role": "primary_" + role,
                "wrapping_key_id": table[role + "_wrapping_key_id"],
                "cipher": table[
                    "file_cipher" if role == "file" else "field_envelope_cipher"
                ],
                "key_dependency": details[role],
            }
            if role == "file":
                component["scope_cipher"] = table["file_scope_cipher"]
            descriptor = EnvelopeDependency.read(
                component, "managed_afe", primary=primary, required=True
            )
            if descriptor.member in members:
                raise ValueError("duplicate managed key member")
            members.add(descriptor.member)
            pair[role] = descriptor
    return result


def repository_descriptors(copy, *, required=False):
    """Bind each stream to exactly one member of this signed repository cut."""
    rows = evidence_rows(copy["wrappers"])
    # Old inventories may lack descriptors entirely. Once any member
    # supplies one, reconcile the whole signed cut even in an unpinned audit.
    if not required and not any("key_dependency" in row for row in rows):
        return {}
    count = copy["verified_object_count"]
    if type(count) is not int or count != len(rows) or count < 2:
        raise ValueError("incomplete native repository descriptors")
    descriptors, streams, digests = {}, set(), set()
    for row in rows:
        path = row["path"]
        if path == "catalog.afe":
            role = "catalog"
        else:
            shard = re.fullmatch(r"shard-([1-9][0-9]{0,19})\.afe", path)
            if not shard or int(shard[1]) >= 2**64:
                raise ValueError("invalid native repository shard path")
            role = "encrypted_shard"
        descriptor = EnvelopeDependency.read(row, "afe", required=True)
        digest = row["content_sha256"]
        if (
            row["role"] != role
            or not valid_nonempty_pin(digest)
            or path in descriptors
            or descriptor.member in streams
            or digest in digests
        ):
            raise ValueError("inconsistent native repository member")
        descriptors[path] = descriptor
        streams.add(descriptor.member)
        digests.add(digest)
    if "catalog.afe" not in descriptors:
        raise ValueError("missing native repository catalog")
    return descriptors


def restore_decoder_owner(scope, primary_owner):
    """Match restore_spool.ownerForScope for transfer and physical decoder keys."""
    return hashlib.sha256(
        b"antfly/restore-portable-decoder/v1\x00"
        + bytes.fromhex(scope)
        + primary_owner.encode()
    ).hexdigest()


# The engine opens separate envelopes under one authenticated 32-byte scope.
# Keep the plain scope for the original transfer key. Every other slot names
# one fixed on-disk location, including both links of a retained vector tree.
_RESTORE_SPOOL_PATHS = {
    "": (".materializing", ()),
    "legacy-manifest": (".materializing", ("legacy-manifest",)),
    "store": (".materializing", ("logical-inputs", "store.bin")),
    "change-journal": (".materializing", ("logical-inputs", "change-journal.bin")),
    "vectors-working": (".materializing", ("files", ".restore-vector-spool")),
    "vectors-staged": (".restore-stage-0-{scope}", (".restore-vector-spool",)),
    "vectors": ("", (".restore-vector-spool",)),
}


def restore_spool_slot(slot):
    if isinstance(slot, str):
        scope, dot, role = slot.partition(".")
        if (
            re.fullmatch("[0-9a-f]{64}", scope)
            and (not dot or role)
            and role in _RESTORE_SPOOL_PATHS
        ):
            return scope, role
    raise ValueError("invalid restore spool slot")


def restore_spool_paths(table, slot):
    scope, role = restore_spool_slot(slot)
    suffix, parts = _RESTORE_SPOOL_PATHS[role]
    root = table.with_name(
        "table-db.restore-source-" + scope + suffix.format(scope=scope)
    )
    return root, root.joinpath(*parts, "source.spool.key")


def restore_spool_descriptors(copy, *, owner=None):
    """Reconstruct every restore progress owner from its enrolled primary."""
    if "restore_spools" not in copy:
        return {}
    spools = copy["restore_spools"]
    if (
        copy.get("format") != "directory_key"
        or not isinstance(spools, dict)
        or not spools
    ):
        raise ValueError("unexpected restore spool evidence")
    primary = EnvelopeDependency.read(copy, "directory_key", owner=owner, required=True)
    descriptors = {}
    for slot, proof in spools.items():
        scope, _ = restore_spool_slot(slot)
        if (
            not isinstance(proof, dict)
            or proof.keys()
            != {
                "format",
                "sha256",
                "wrapping_key_id",
                "envelope_cipher",
                "key_dependency",
            }
            or proof.get("format") != "restore_spool_key"
            or not valid_nonempty_pin(proof.get("sha256"))
        ):
            raise ValueError("invalid restore spool identity")
        member = restore_decoder_owner(scope, primary.member)
        descriptors[slot] = EnvelopeDependency.read(
            proof,
            "restore_spool_key",
            required=True,
            binding=("antfly/restore/spool/key/v1", "restore_spool", member),
        )
    return descriptors


def require_descriptors(copy):
    """Require v1 on each supported authenticated envelope."""
    fmt = copy.get("format", "afe")
    check_nested_dependencies(fmt, copy)
    restore_spool_descriptors(copy)
    if fmt in RAFT_COHORT_COMPONENTS:
        cohort_descriptors(copy, required=True)
    elif fmt in RAFT_DIRECTORY_FORMATS or fmt == MANAGED_PRIMARY_FORMAT:
        physical_descriptors(copy, required=True)
    elif fmt == "native_repository":
        repository_descriptors(copy, required=True)
    elif fmt == NATIVE_PRIMARY_AFE_FORMAT:
        native_archive_descriptors(copy, required=True)
    elif fmt == NATIVE_RETURN_BUNDLE_FORMAT:
        native_return_dependencies(copy)
    elif fmt == RAFT_TRANSFER_FORMAT:
        raft_transfer_dependencies(copy)
    elif fmt in SINGLE_ENVELOPES:
        EnvelopeDependency.read(copy, fmt, required=True)
        if fmt == "managed_afe":
            tables = copy["tables"]
            if "managed_tables" in copy:
                rows = evidence_rows(copy["managed_tables"])
                if sorted(row["table"] for row in rows) != sorted(tables):
                    raise ValueError("managed table descriptors differ from inventory")
                tables = rows
            managed_descriptors(tables, required=True)
        if fmt in ("directory_primary_checkpoint", "directory_index_checkpoint"):
            require_checkpoint_manifest(copy)
        elif fmt == "raft_snapshot":
            transfer_descriptors(copy, required=True)
        elif fmt == "directory_key":
            quepaxa_transfer(copy)
    else:
        raise ValueError("unregistered key dependency format")


def confirm_active_dependencies(table, secret, expected):
    """A file rewrap can replace both envelope descriptors without changing file_id."""
    current = table.key_dependencies(operator_secret=secret, include_descriptors=True)
    if current != expected:
        raise ValueError("active dependencies changed during inventory")
