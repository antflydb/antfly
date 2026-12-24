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

"""Reconcile the approved stopped-voter roster with detached audit evidence."""

import hashlib
import json
import re
from dataclasses import dataclass, field
from pathlib import Path

from .evidence import (
    frozen_checkpoint,
    mutable_table_primary,
    string_set,
    unique_fields,
)
from .key_dependency import EnvelopeDependency, valid_name
from .replica_directories import (
    replica_table_path,
    transaction_sessions,
    table_directories,
    table_owners,
)
from .replica_roster import planned_node

DIGEST = re.compile("[0-9a-f]{64}")


def validate_pins(pins, base, seen):
    if not isinstance(pins, list) or not pins:
        raise ValueError("missing voter rotation pins")
    for pin in pins:
        if not isinstance(pin, dict) or pin.keys() != {
            "root",
            "plan",
            "plan_sha256",
            "completion",
            "completion_sha256",
        }:
            raise ValueError("invalid voter rotation pins")
        root = Path(pin["root"])
        if not root.is_absolute() or ".." in root.parts or root in seen:
            raise ValueError("invalid or repeated voter rotation root")
        seen.add(root)
        for document in ("plan", "completion"):
            if (
                not isinstance(pin[document], str)
                or not pin[document].strip()
                or not DIGEST.fullmatch(pin[document + "_sha256"])
            ):
                raise ValueError("invalid voter rotation document pin")
            pin[document] = (base / pin[document]).absolute()


def _document(pin, field, read):
    raw = read(pin[field])
    if hashlib.sha256(raw).hexdigest() != pin[field + "_sha256"]:
        raise ValueError("voter rotation document changed")
    value = json.loads(raw, object_pairs_hook=unique_fields)
    if not isinstance(value, dict):
        raise ValueError("invalid voter rotation document")
    return value


def _owners(plan):
    identity = plan["root_id"]
    groups = plan["groups"]
    if (
        type(plan["version"]) is not int
        or plan["version"] != 2
        or not re.fullmatch("[0-9a-f]{32}", identity)
        or not int(identity, 16)
        or not isinstance(groups, list)
        or not groups
        or any(type(g) is not int or not 0 < g < 2**64 for g in groups)
        or groups != sorted(set(groups))
    ):
        raise ValueError("invalid voter rotation roster")
    return store_owners(plan["backend"], identity, groups)


def _keyring_ids(ring, fingerprints, *, retained=False):
    if (
        not isinstance(ring, dict)
        or not valid_name(ring.get("id"))
        or not isinstance(ring.get("sha256"), str)
        or not DIGEST.fullmatch(ring["sha256"])
    ):
        raise ValueError("invalid rotation keyring pin")
    if retained and ring.keys() == {"id", "sha256", "ids"}:
        ids = ring["ids"]
        if (
            not isinstance(ids, list)
            or len(ids) < 2
            or any(not valid_name(key) for key in ids)
            or sorted(set(ids)) != ids
            or ring["id"] not in ids
        ):
            raise ValueError("invalid retained keyring identities")
    elif ring.keys() == {"id", "sha256"}:
        ids = [ring["id"]]
    else:
        raise ValueError("invalid rotation keyring fields")
    # A file reused by another voter must describe the same active key
    # and complete set of identities everywhere in this fleet scope.
    if fingerprints.setdefault(ring["sha256"], ring) != ring:
        raise ValueError("inconsistent rotation keyring pin")
    return frozenset(ids)


def _rotation_keys(plan, fingerprints):
    current = _keyring_ids(plan["current"], fingerprints)
    successor = _keyring_ids(plan["successor"], fingerprints)
    if current == successor:
        raise ValueError("repeated rotation keyring")
    if "retained_stores" not in plan and "retained_keyring" not in plan:
        return frozenset()
    if not isinstance(plan.get("retained_stores"), dict) or not plan["retained_stores"]:
        raise ValueError("missing retained voter stores")
    return _keyring_ids(plan.get("retained_keyring"), fingerprints, retained=True)


def store_owners(backend, identity, groups):
    """Derive the same complete roster at execution and fleet verification."""
    sessions = transaction_sessions(identity)
    owners = {sessions.path: sessions.owner}
    for group in groups:
        for target in table_directories(backend, identity, group):
            if target.path in owners:
                raise ValueError("duplicate active voter group")
            owners[target.path] = target.owner
    return owners


def _retained_owners(plan):
    """Only frozen copies can be exempted from the live rewrap roster."""
    retained = plan.get("retained_stores", {})
    groups = {f"group-{group}": group for group in plan["groups"]}
    frozen = {}
    for name, receipt in retained.items():
        normalized, role = replica_table_path(name)
        group = groups.get(name.partition("/")[0])
        if (
            not isinstance(receipt, dict)
            or group is None
            or normalized != name
            or not role
            or role.start() != 0
            or not role["frozen"]
        ):
            raise ValueError("unexpected retained voter path")
        journal = bool(role["journal"])
        primary = Path(name).parent if journal else Path(name)
        if mutable_table_primary(primary):
            if (
                str(primary) not in retained
                or str(primary / "change_journal") not in retained
            ):
                raise ValueError("incomplete frozen voter pair")
        elif journal or not frozen_checkpoint(primary):
            raise ValueError("unexpected retained voter role")
        if group not in frozen:
            frozen[group] = table_owners(
                plan["backend"], plan["root_id"], group, frozen=True
            )
        yield name, frozen[group][journal]


def _audit_envelope(key, row, owner, receipt, reference):
    if (
        key["format"] != "directory_key"
        or key["owner"] != owner
        or key["sha256"] != receipt["sha256"]
        or row["object_id"] != receipt["store_id"]
        or row["wrapping_key_id"] != reference
        or row["key_dependency"] != receipt["key_dependency"]
    ):
        raise ValueError("voter rotation differs from audited envelope")


def _controls(store, mode, key, members, receipts):
    kind = mode["kind"]
    if kind not in ("wal_protection", "unlogged_protection"):
        raise ValueError("invalid voter storage mode")
    expected = {store / "wal.protection": kind}
    if kind == "wal_protection":
        expected[store / "wal/index"] = "wal_current"
    elif store.name == "api-transaction-sessions" or store / "wal/index" in members:
        raise ValueError("unexpected unlogged voter store")
    for path, control in expected.items():
        item = members[path]
        row = receipts[item["ref"]]
        if (
            item["format"] != "directory_manifest_artifact"
            or item["kind"] != control
            or "lsm_scope" in item
            or item["envelope"] != key["path"]
            or item["envelope_sha256"] != key["sha256"]
            or item["owner"] != key["owner"]
            or row["object_id"] != receipts[key["ref"]]["object_id"]
            or row["wrapping_key_id"] != receipts[key["ref"]]["wrapping_key_id"]
            or (control == kind and item["sha256"] != mode["sha256"])
        ):
            raise ValueError("voter control differs from approved store")


@dataclass(frozen=True)
class RotatedVoter:
    predecessor: str
    successor: str
    plan_sha256: str
    refs: frozenset[str]
    history_keys: frozenset[str] = frozenset()


def require_live_roster(rotations, members, *, rolling=None):
    """One complete, live recovery observation must cover each rotated root."""
    remaining = dict(rotations)
    for member in members:
        node = planned_node(member)
        voter = remaining.pop(member.get("data_root_id"), None)
        if (
            node is None
            or not 0 < node < 2**64
            or voter is None
            or member["stores"].keys() != voter.refs
            or any(key != voter.successor for key in member["stores"].values())
        ):
            raise ValueError("recovery member differs from approved voter rotation")
        if rolling is not None and voter.history_keys:
            # On-disk frozen generations reopen under the replica provider.
            # Detached backups elsewhere do not impose a local mount requirement.
            available = rolling[member["cluster"]]["keyrings"][member["voter"]]
            if not voter.history_keys <= string_set(available):
                raise ValueError("restart keyring omits a frozen voter dependency")
    if remaining:
        raise ValueError("rotated voter missing from live recovery")


@dataclass
class RotationBindings:
    """Validated claims from one local rotation scope, excluding retained store IDs."""

    keyrings: dict = field(default_factory=dict)
    roots: set = field(default_factory=set)
    stores: set = field(default_factory=set)


def conflicting_scopes(scopes):
    """Reject duplicate live identities and inconsistent keyring pins across disks."""
    owners = {}
    fingerprints = {}
    conflicts = set()
    for scope, bindings in scopes.items():
        for kind, ids in (("root", bindings.roots), ("store", bindings.stores)):
            for identity in ids:
                previous = owners.setdefault((kind, identity), scope)
                if previous != scope:
                    conflicts.update((previous, scope))
        for digest, ring in bindings.keyrings.items():
            fingerprints.setdefault(digest, (ring, set()))[1].add(scope)
    # Include later voters that reused a disputed digest, even if they
    # agreed with its first claimant.
    for digest, (ring, sources) in fingerprints.items():
        if any(scopes[scope].keyrings[digest] != ring for scope in sources):
            conflicts.update(sources)
    return conflicts


def reconcile(entry, copies, report, read, *, bindings=None):
    """Require an exact set of active roots and independently audited stores."""
    members = {Path(item["path"]): item for item in copies}
    if (
        len(members) != len(copies)
        or any("disposition" in item for item in copies)
        or any(".." in path.parts for path in members)
    ):
        raise ValueError("expected unique live voter members")
    receipts = {row["ref"]: row for row in report["copies"]}
    roots, keys, stores = set(), set(), set()
    rotations = {}
    fingerprints = {}
    summaries = []
    for pin in entry["voter_rotations"]:
        plan = _document(pin, "plan", read)
        final = _document(pin, "completion", read)
        owners = _owners(plan)
        retained_keys = _rotation_keys(plan, fingerprints)
        if (
            plan["root_id"] in rotations
            or type(final["version"]) is not int
            or final["version"] != 1
            or final["plan_sha256"] != pin["plan_sha256"]
            or final["phase"] != "rewrapped"
            or final["pending"] != []
            or any(
                not isinstance(rows, dict) or rows.keys() != owners.keys()
                for rows in (plan["stores"], plan["storage_modes"], final["stores"])
            )
        ):
            raise ValueError("incomplete or repeated voter rotation")
        root = Path(pin["root"])
        refs = set()
        for name, owner in owners.items():
            store = root / name
            path = store / "directory.key"
            key = members[path]
            row = receipts[key["ref"]]
            mode = plan["storage_modes"][name]
            after = final["stores"][name]
            if not isinstance(after, dict) or not isinstance(
                plan["stores"][name], dict
            ):
                raise ValueError("invalid voter rotation receipt")
            dependency = EnvelopeDependency.directory_rotation(
                plan["stores"][name],
                after,
                owner=owner,
                path=store,
                predecessor=plan["current"]["id"],
                successor=plan["successor"]["id"],
            )
            _audit_envelope(key, row, owner, after, dependency.key_reference)
            if row["object_id"] in stores or path in keys:
                raise ValueError("duplicate voter store")
            refs.add(key["ref"])
            stores.add(row["object_id"])
            keys.add(path)
            if store.name != "change_journal":
                roots.add(str(store))
            elif mode["kind"] != plan["storage_modes"][str(Path(name).parent)]["kind"]:
                raise ValueError("inconsistent voter table and journal modes")
            _controls(store, mode, key, members, receipts)
        # Sealed copies can share a store ID with their source. Verify
        # their exact bytes and owner separately, never as live recovery.
        history_keys = set()
        for name, owner in _retained_owners(plan):
            store = root / name
            path = store / "directory.key"
            receipt = plan["retained_stores"][name]
            dependency = EnvelopeDependency.directory_receipt(
                receipt, owner=owner, path=store
            )
            if path in keys or dependency.key_reference not in retained_keys:
                raise ValueError("unexpected retained voter dependency")
            key = members[path]
            _audit_envelope(
                key, receipts[key["ref"]], owner, receipt, dependency.key_reference
            )
            history_keys.add(dependency.key_reference)
            keys.add(path)
            # Installed archives already fall under the live primary walk.
            if store.name != "change_journal" and store.parent.name != "table-db":
                roots.add(str(store))
        rotations[plan["root_id"]] = RotatedVoter(
            plan["current"]["id"],
            plan["successor"]["id"],
            pin["plan_sha256"],
            frozenset(refs),
            frozenset(history_keys),
        )
        summaries.append(
            dict(
                root_id=plan["root_id"],
                backend=plan["backend"],
                stores=len(owners),
                retained_stores=len(plan.get("retained_stores", {})),
                plan_sha256=pin["plan_sha256"],
                completion_sha256=pin["completion_sha256"],
            )
        )
    if (
        roots != set(entry["scope"]["directory_envelope_roots"])
        or keys
        != {p for p, item in members.items() if item["format"] == "directory_key"}
        or any(not any(str(p) in roots for p in path.parents) for path in members)
    ):
        raise ValueError("rotated voter coverage differs from approved roster")
    if bindings is not None:
        bindings.keyrings.update(fingerprints)
        bindings.roots.update(rotations)
        bindings.stores.update(stores)
    return summaries, rotations
