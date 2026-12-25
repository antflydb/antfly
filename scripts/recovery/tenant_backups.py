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

"""Reconcile operator-pinned Go SDK tenant inventories with retained bytes."""

import hashlib
import json
import os
import re
import stat
from copy import deepcopy
from pathlib import Path
from typing import NamedTuple

from recovery import tenant_restore
from recovery.evidence import audit_timestamp, file_generation, unique_fields
from recovery.generations import current_generations, path_absent
from recovery.key_dependency import KeyDependency, TENANT_SNAPSHOT, valid_source_pin
from recovery.retirement_targets import KMS_KEY, NUMBER

SHA = re.compile("[0-9a-f]{64}")


def identifier(value):
    return (
        isinstance(value, str)
        and bool(value)
        and value.strip() == value
        and "\0" not in value
        and bool(value.encode())
    )


def validate_pins(pins, base):
    if not isinstance(pins, list):
        raise ValueError("expected tenant backup pins")
    refs = set()
    for pin in pins:
        required = {"ref", "inventory", "sha256", "base"}
        if (
            not isinstance(pin, dict)
            or pin.keys() not in (required, required | {"segment"})
            or not identifier(pin["ref"])
            or pin["ref"] in refs
            or not isinstance(pin["sha256"], str)
            or not SHA.fullmatch(pin["sha256"])
        ):
            raise ValueError("invalid tenant backup pin")
        refs.add(pin["ref"])
        for field in ("inventory", "base", "segment"):
            if field in pin:
                if not identifier(pin[field]):
                    raise ValueError("invalid tenant backup path")
                pin[field] = (base / pin[field]).absolute()


def validate_roots(names, base, approved):
    """A fleet plan must specify disjoint directories independently of its pins."""
    if not isinstance(names, list) or not names:
        raise ValueError("expected tenant backup roots")
    roots = []
    for name in names:
        if not identifier(name) or ".." in Path(name).parts:
            raise ValueError("invalid tenant backup root")
        root = (base / name).absolute()
        resolved = root.resolve()
        if resolved.parent == resolved or any(
            other.is_relative_to(resolved) or resolved.is_relative_to(other)
            for other in approved
        ):
            raise ValueError("overlapping or unsafe tenant backup roots")
        approved.add(resolved)
        roots.append(root)
    return roots


def coverage(roots, pins, sources, scan):
    """Account for every file under the approved roots, regardless of suffix."""
    expected = {}
    chains = set()
    for pin in pins:
        chain = (pin["base"], pin.get("segment"))
        if chain in chains:
            raise ValueError("duplicate tenant restore chain")
        chains.add(chain)
        for role in ("base", "segment", "inventory"):
            if role not in pin:
                continue
            path = pin[role]
            if ".." in path.parts:
                raise ValueError("invalid tenant backup path")
            # Reports can also live in a separate evidence directory.
            if role == "inventory" and not any(
                path.is_relative_to(root) for root in roots
            ):
                continue
            if expected.setdefault(os.fsencode(path), role) != role:
                raise ValueError("conflicting tenant backup file roles")
    count = len(expected)

    def account(path, info):
        if path not in expected:
            raise ValueError("unlisted file in tenant backup root")
        if info.st_nlink != 1:
            raise ValueError("shared file in tenant backup root")
        del expected[path]

    for root in roots:
        # Hash directory metadata here and stream the actual bytes only in
        # verify(). RootGeneration.matches repeats the walk at publication.
        generation = scan(root, 2**63 - 1, visit_file=account)
        sources.append((root, generation))
    if expected:
        raise ValueError("tenant backup missing from approved roots")
    return count


def read_verified(path, expected, sources, *, inventory=False):
    info = path.lstat()
    if not stat.S_ISREG(info.st_mode) or not info.st_size:
        raise ValueError("expected a regular tenant backup file")
    generation = file_generation(info)
    fd = os.open(path, os.O_RDONLY | os.O_NOFOLLOW | os.O_NONBLOCK)
    with os.fdopen(fd, "rb") as stream:
        if file_generation(os.fstat(stream.fileno())) != generation:
            raise ValueError("tenant backup changed before inspection")
        raw = None
        if inventory:
            raw = stream.read(65537)
            if len(raw) > 65536:
                raise ValueError("oversized tenant backup inventory")
            digest = hashlib.sha256(raw)
        else:
            digest = hashlib.sha256()
            for block in iter(lambda: stream.read(1024 * 1024), b""):
                digest.update(block)
        if (
            digest.hexdigest() != expected
            or file_generation(os.fstat(stream.fileno())) != generation
        ):
            raise ValueError("changed tenant backup or inventory")
    sources.append((path, generation))
    return raw


def cursor(value):
    if (
        not isinstance(value, dict)
        or value.keys() != {"scope", "after"}
        or not isinstance(value["scope"], str)
        or not value["scope"]
        or type(value["after"]) is not int
        or not 0 <= value["after"] < 2**64
    ):
        raise ValueError("invalid tenant backup log position")
    return value["scope"], value["after"]


class ChainIdentity(NamedTuple):
    tenant_id: str
    source_table: str
    scope: str
    base_after: int
    base_rows: int
    end_after: int


def verify_chains(pins, sources):
    verified_files = {}
    for pin in pins:
        components, identity = _verify(pin, sources, verified_files)
        yield pin, components, identity


def _verify(pin, sources, verified_files):
    raw = read_verified(pin["inventory"], pin["sha256"], sources, inventory=True)
    report = json.loads(raw.decode(), object_pairs_hook=unique_fields)
    roles = ["base", "segment"] if "segment" in pin else ["base"]
    if (
        not isinstance(report, dict)
        or report.keys()
        != {
            "version",
            "tenant_id",
            "source_table",
            "base_rows",
            "base_cursor",
            "end",
            "cipher",
            *roles,
        }
        or type(report["version"]) is not int
        or report["version"] != 1
        or report["cipher"] != "aes256-gcm"
        or not isinstance(report["tenant_id"], str)
        or not 0 < len(report["tenant_id"].encode()) <= 256
        or "\0" in report["tenant_id"]
        or not isinstance(report["source_table"], str)
        or not re.fullmatch("[a-z_][a-z0-9_]{0,62}", report["source_table"])
        or type(report["base_rows"]) is not int
        or not 0 <= report["base_rows"] < 2**63
    ):
        raise ValueError("invalid tenant backup inventory")
    scope, start = cursor(report["base_cursor"])
    end_scope, end = cursor(report["end"])
    if scope != end_scope or end < start or ("segment" not in pin and start != end):
        raise ValueError("inconsistent tenant backup log positions")
    components = []
    for role in roles:
        item = report[role]
        if not isinstance(item, dict) or item.keys() != {
            "key_reference",
            "key_version",
            "sha256",
        }:
            raise ValueError("invalid tenant key dependency")
        ref, version, digest = (
            item["key_reference"],
            item["key_version"],
            item["sha256"],
        )
        if (
            not identifier(ref)
            or not identifier(version)
            or not isinstance(digest, str)
            or not SHA.fullmatch(digest)
        ):
            raise ValueError("invalid tenant backup key pin")
        kms = KMS_KEY.fullmatch(ref)
        if kms and (kms["version"] or not NUMBER.fullmatch(version)):
            raise ValueError("expected Cloud KMS family and separate numeric version")
        # Multiple restore chains can share a large base. Hash that path
        # once per reconciliation. Its generation stays in the final recheck.
        path = pin[role]
        if path not in verified_files:
            read_verified(path, digest, sources)
            verified_files[path] = digest
        elif verified_files[path] != digest:
            raise ValueError("inconsistent retained tenant backup digest")
        components.append(
            KeyDependency(
                TENANT_SNAPSHOT,
                role,
                ref,
                member=digest,
                key_version=version,
                ciphers=frozenset({report["cipher"]}),
            )
        )
    return components, ChainIdentity(
        report["tenant_id"],
        report["source_table"],
        scope,
        start,
        report["base_rows"],
        end,
    )


def restore_chain(components, identity):
    return dict(
        members={c.role: c.member for c in components},
        base_rows=identity.base_rows,
        base_after=identity.base_after,
        end_after=identity.end_after,
    )


def drill(
    *,
    scope_id,
    inventory_sha256,
    base,
    pin,
    expected,
    restore,
    processes,
    probe_source,
    read,
    restart,
    archive_offline=None,
):
    """Issue a tenant receipt from trusted controller callbacks and staged files."""
    if not identifier(scope_id) or not valid_source_pin(inventory_sha256):
        raise ValueError("invalid tenant drill scope")
    pin = deepcopy(pin)
    expected = deepcopy(expected)
    validate_pins([pin], base)
    sources = []
    components, identity = _verify(pin, sources, {})
    chain = restore_chain(components, identity)
    tenant_restore.check_chain(chain, expected)
    if not current_generations(sources):
        raise ValueError("tenant inputs changed before restore")

    # The adapter supplies the hashes and cursor it actually restored.
    # Do not infer a successful restore from staged inventory alone.
    admission = deepcopy(restore())
    tenant_restore.check_admission(admission, chain)

    def source_access():
        return probe_source(identity.tenant_id, identity.source_table)

    before = tenant_restore.observe_rows(processes, read, source_access)
    tenant_restore.check_read(before, expected)
    if not current_generations(sources):
        raise ValueError("tenant inputs changed before restart")
    if archive_offline is None:
        restart()
        after = tenant_restore.observe_rows(processes, read, source_access)
    else:
        # A remount may assign a new device number. Only accept a new
        # generation after observing all archive members offline and
        # rehashing the complete chain against the original trusted pin.
        def require_offline():
            if any(not path_absent(pin[k]) for k in ("base", "segment") if k in pin):
                raise ValueError("tenant archive still accessible during cold recovery")

        observed_offline = False
        with archive_offline():
            require_offline()
            restart()
            require_offline()
            after = tenant_restore.observe_rows(processes, read, source_access)
            require_offline()
            observed_offline = True
        if not observed_offline:
            raise ValueError("tenant archive isolation incomplete")
        sources = []
        if _verify(pin, sources, {}) != (components, identity):
            raise ValueError("tenant archive changed across remount")
    proof = dict(admission, before=before, after=after)
    tenant_restore.verify_restore(proof, chain, expected)
    if not current_generations(sources):
        raise ValueError("tenant inputs changed during recovery")
    return dict(
        scope_id=scope_id,
        inventory_sha256=inventory_sha256,
        source={"ref": pin["ref"]},
        sha256=pin["sha256"],
        recovered_at=audit_timestamp(),
        restored=True,
        cold_reopen=True,
        data_verified=True,
        tenant_restore=proof,
    )
