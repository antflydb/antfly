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
from dataclasses import dataclass, fields

ARCHIVE_CIPHERS = ("aes256-gcm", "xchacha20-poly1305")
NATIVE_PRIMARY_AFE_FORMAT = "native_primary_afe"
BACKUP_FORMATS = frozenset(
    {"afe", "aflite", "managed_afe", NATIVE_PRIMARY_AFE_FORMAT, "native_repository"}
)
BACKUP_RECOVERY_CHECKS = frozenset({"restored", "cold_reopen", "data_verified"})

DIRECTORY_REPORTS = frozenset(
    {
        "directory_key",
        "directory_manifest_artifact",
        "directory_wal_segment",
        "directory_index_artifact",
        "directory_index_control",
        "directory_source_control",
        "directory_index_wal",
        "directory_index_checkpoint",
        "directory_primary_checkpoint",
    }
)
ROOT_MEMBERS = {
    "artifact_root": "antfly/filesystem-objects/root/v1",
    "pgwire_spool": "antfly/pgwire/replication-spool/v1",
}


RAFT_COHORT_COMPONENTS = {
    "raft_cohort_snapshot": ("snapshot", "manifest", "projection", "primary"),
    "raft_cohort_selection": ("selection",),
    "raft_rotation_capture": ("manifest", "projection", "primary"),
}


def cut_number(copy, name):
    value = copy[name]
    if type(value) is not int or not 0 < value < 2**64:
        raise ValueError("invalid Raft cut")
    return value


def snapshot_identity(copy):
    if not valid_name(copy["owner"]):
        raise ValueError("invalid snapshot owner")
    digest = hashlib.sha256(
        b"antfly/raft/snapshot/replica-cut/v1\x00"
        + cut_number(copy, "index").to_bytes(8, "little")
        + cut_number(copy, "term").to_bytes(8, "little")
        + copy["owner"].encode()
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

    @classmethod
    def read(cls, row, fmt, *, owner=None, required=False, cohort=None):
        if "key_dependency" not in row:
            if required:
                raise ValueError("missing required native key dependency")
            return None
        raw = row["key_dependency"]
        if not isinstance(raw, dict) or raw.keys() != {
            field.name for field in fields(cls)
        }:
            raise ValueError("invalid native key dependency fields")
        value = cls(**raw)
        cipher_field = "envelope_cipher"
        if cohort is not None and row["role"] in ("manifest", "selection"):
            cipher_field = "cipher"
            if "envelope_cipher" in row:
                raise ValueError("ambiguous single-record cipher")
        # AFSE v1 and v2 store opaque provider IDs. An object revision cannot
        # establish a separate key version, even for a numeric identifier.
        if (
            type(value.version) is not int
            or value.version != 1
            or type(value.revision) is not int
            or value.revision != 1
            or value.key_version is not None
            or not valid_name(value.key_reference)
            or not valid_name(value.member)
            or value.key_reference != row["wrapping_key_id"]
            or value.cipher not in ARCHIVE_CIPHERS
            or value.cipher != row.get(cipher_field)
        ):
            raise ValueError("inconsistent native key dependency")
        recovery = "cold_reopen_and_read"
        if cohort is not None:
            scope, member = cohort_identity(cohort, row["role"])
            role = "raft_" + row["role"]
        elif fmt == "raft_snapshot":
            scope, member = snapshot_identity(row)
            role = "raft_snapshot"
        elif fmt in DIRECTORY_REPORTS:
            scope, role = "antfly/directory-primary-key/v1", "directory"
            # The owner comes from the separate inventory at collection
            # and again at v3+ fleet reconciliation.
            member = owner if owner is not None else value.member
        elif fmt in ("afe", "managed_afe"):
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

    def __post_init__(self):
        if self.role is not None and (
            not isinstance(self.role, str) or not self.role.strip()
        ):
            raise ValueError("invalid key role")
        if not isinstance(self.key_reference, str) or not self.key_reference.strip():
            raise ValueError("invalid wrapping key evidence")

    @property
    def recovery_checks(self):
        """Per-copy checks required for backup recovery in fleet plans v5+."""
        return BACKUP_RECOVERY_CHECKS if self.scope in BACKUP_FORMATS else frozenset()


def cohort_descriptors(copy, *, required=False):
    """Legacy reports may omit the entire set. Never accept a partial set."""
    roles = RAFT_COHORT_COMPONENTS[copy["format"]]
    rows = copy["wrappers"]
    if (
        not isinstance(rows, list)
        or len(rows) != len(roles)
        or any(not isinstance(row, dict) for row in rows)
        or {row["role"] for row in rows} != set(roles)
    ):
        raise ValueError("incomplete cohort dependencies")
    required = required or any("key_dependency" in row for row in rows)
    return {
        row["role"]: EnvelopeDependency.read(
            row, copy["format"], required=required, cohort=copy
        )
        for row in rows
    }


def require_descriptors(copy):
    """Require v1 on each supported authenticated envelope."""
    fmt = copy.get("format", "afe")
    if fmt in RAFT_COHORT_COMPONENTS:
        cohort_descriptors(copy, required=True)
    elif fmt == "native_repository":
        for row in copy["wrappers"]:
            EnvelopeDependency.read(row, "afe", required=True)
    elif (
        fmt in DIRECTORY_REPORTS
        or fmt in ROOT_MEMBERS
        or fmt in ("afe", "managed_afe", "lake_cache_key", "raft_snapshot")
    ):
        EnvelopeDependency.read(copy, fmt, required=True)
