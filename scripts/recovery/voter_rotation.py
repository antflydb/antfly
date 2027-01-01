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

from . import consensus_rotation
from .consensus_rotation import RotatedConsensus
from .envelope_rotation import audit_envelope, check_store_controls, keyring_ids
from .index_controls import WAL_CONTROLS
from .evidence import (
    auth_root_id,
    canonical_json_sha256,
    check_catalog_generation,
    validate_data_root,
    validate_voter_generation,
    frozen_checkpoint,
    mutable_table_primary,
    string_set,
    unique_fields,
    voter_snapshot_keys,
)
from .key_dependency import EnvelopeDependency, quepaxa_generation, valid_nonempty_pin
from .metadata_auth import AuthMount, default_catalog_auth, default_data_auth
from .replica_directories import (
    CATALOG_JOBS,
    DATA_JOBS,
    add_catalog_jobs,
    job_directory,
    data_auth_path,
    raft_catalog_mount_digest,
    raft_catalog_stores,
    replica_table_path,
    transaction_sessions,
    table_directories,
    table_owners,
)
from .replica_roster import planned_node
from .retained_inventory import match_history_pin
from .quepaxa_journals import SELECTOR_NAME, resolve_catalog_generation
from .quepaxa import (
    DataLineage,
    catalog_targets,
    metadata_mount_digest,
    consensus_mount_digest,
)


def require_rotated_primaries(rotated, live, *, primary_profile):
    """Compare two validated exports of the same stopped primary files.

    The stopped-voter and consensus collectors name their rows independently.
    Keep every physical field and resolve checkpoint links within each export
    before comparing. No primary file may appear or disappear between scans.
    """

    def members(rows):
        paths = {}
        for row in rows:
            if row["ref"] in paths or "disposition" in row:
                raise ValueError("invalid stopped primary reference")
            paths[row["ref"]] = row["path"]
        if not paths or len(set(paths.values())) != len(paths):
            raise ValueError("empty or duplicated stopped primary inventory")
        for row in rows:
            item = dict(row)
            del item["ref"], item["recovery_profile"]
            if "control_ref" in item:
                target = paths.get(item.pop("control_ref"))
                if target is None:
                    raise ValueError("missing stopped primary checkpoint")
                item["control_ref"] = target
            yield row["path"], canonical_json_sha256(item)

    expected = dict(members(rotated))
    # A separate account ring must survive the second collector under
    # its own read profile. Only the primary profile may be renamed.
    profiles = {
        row["recovery_profile"]
        for row in rotated
        if auth_root_id(row.get("owner")) is None
    }
    independent = {
        row["path"]: row["recovery_profile"]
        for row in rotated
        if row["recovery_profile"] not in profiles
    }
    selected = []
    for row in live:
        if row["path"] in independent:
            profile = independent[row["path"]]
            if profile == primary_profile or profile != row.get("recovery_profile"):
                raise ValueError("changed independent account recovery profile")
        elif row.get("recovery_profile") != primary_profile:
            continue
        selected.append(row)
    for path, digest in members(selected):
        if expected.pop(path, None) != digest:
            raise ValueError("changed or unexpected rotated primary member")
    if expected:
        raise ValueError("missing rotated primary member")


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
                or not valid_nonempty_pin(pin[document + "_sha256"])
            ):
                raise ValueError("invalid voter rotation document pin")
            pin[document] = (base / pin[document]).absolute()


def rotation_document(pin, field, read):
    raw = read(pin[field])
    if hashlib.sha256(raw).hexdigest() != pin[field + "_sha256"]:
        raise ValueError("voter rotation document changed")
    value = json.loads(raw, object_pairs_hook=unique_fields)
    if not isinstance(value, dict):
        raise ValueError("invalid voter rotation document")
    return value


def _owners(plan, *, include_jobs):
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
    return store_owners(plan["backend"], identity, groups, include_jobs=include_jobs)


def _rotation_keys(plan, fingerprints):
    current = keyring_ids(plan["current"], fingerprints)
    successor = keyring_ids(plan["successor"], fingerprints)
    if current == successor:
        raise ValueError("repeated rotation keyring")
    if "retained_stores" not in plan and "retained_keyring" not in plan:
        return frozenset()
    if not isinstance(plan.get("retained_stores"), dict) or not plan["retained_stores"]:
        raise ValueError("missing retained voter stores")
    return keyring_ids(plan.get("retained_keyring"), fingerprints, retained=True)


def store_owners(backend, identity, groups, *, include_jobs=False):
    """Derive the same complete roster at execution and fleet verification."""
    sessions = transaction_sessions(identity)
    owners = {sessions.path: sessions.owner}
    if include_jobs:
        jobs = job_directory(DATA_JOBS, sessions.owner)
        owners[jobs.path] = jobs.owner
    for group in groups:
        for target in table_directories(backend, identity, group):
            if target.path in owners:
                raise ValueError("duplicate active voter group")
            owners[target.path] = target.owner
    return owners


def _collect_frozen_controls(store, name, key, members, receipts, controls):
    if not mutable_table_primary(store) and store.name != "change_journal":
        return
    mode = members.get(store / "wal.protection", {}).get("kind")
    pins = {}
    check_store_controls(store, mode, key, members, receipts, pins=pins)
    if store.name == "change_journal" and mode != members.get(
        store.parent / "wal.protection", {}
    ).get("kind"):
        raise ValueError("inconsistent frozen table and journal modes")
    controls[name] = pins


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
        elif primary.parent.name.endswith(".generation-images"):
            # Match the stopped-voter walk: an image belongs to one frozen
            # import, whose primary and change journal have separate keys.
            # Installed frozen-archive copies instead live under table-db.
            source = primary.parent.with_suffix("")
            if str(source) not in retained:
                raise ValueError("retained generation image lacks its frozen import")
        if group not in frozen:
            frozen[group] = table_owners(
                plan["backend"], plan["root_id"], group, frozen=True
            )
        yield name, frozen[group][journal]


@dataclass(frozen=True)
class RotatedVoter:
    predecessor: str
    successor: str
    plan_sha256: str
    refs: frozenset[str]
    history_keys: frozenset[str] = frozenset()
    root: Path | None = None
    auth: AuthMount | None = None
    unchanged: dict[str, str] = field(default_factory=dict)

    @property
    def predecessors(self):
        return (self.predecessor,)


@dataclass(frozen=True)
class RotatedMetadata:
    predecessors: frozenset[str]
    successors: dict[str, str]
    plan_sha256: str
    root: Path
    identity: tuple[int, int]
    mount_sha256: str
    voter_generation: str | None = None
    backend: str = "quepaxa"
    incarnation: str | None = None
    auth: AuthMount | None = None
    agent_group: int | None = None
    unchanged: dict[str, str] = field(default_factory=dict)
    catalog_generation: dict | None = None
    catalog_snapshot_key: str | None = None

    @property
    def refs(self):
        return self.successors.keys()


def check_rotation_mounts(rotations, observed):
    """Use the same scan that verified the envelopes and is rechecked at publication."""
    for identity, voter in rotations.items():
        if isinstance(voter, RotatedConsensus):
            validate_data_root(voter.root, observed, {}, identity)
            sibling = default_data_auth(voter.root, observed)
            if sibling and sibling / "directory.key" not in observed:
                raise ValueError("mounted consensus voter lacks account inventory")
            if (
                observed.get(voter.root, ())[:2] != voter.identity
                or consensus_mount_digest(voter.root, observed, voter.directories)
                != voter.mount_sha256
            ):
                raise ValueError(
                    "mounted consensus directories differ from approved rotation"
                )
            continue
        if isinstance(voter, RotatedVoter):
            if voter.auth is not None:
                voter.auth.validate(observed)
            if voter.root is not None:
                sibling = default_data_auth(voter.root, observed)
                if sibling and (not voter.auth or sibling != voter.auth.root):
                    raise ValueError("mounted data auth differs from approved rotation")
            continue
        if not isinstance(voter, RotatedMetadata):
            continue
        if voter.auth is not None:
            voter.auth.validate(observed)
        if voter.agent_group is None:
            sibling = default_catalog_auth(voter.root, observed)
            if sibling and (voter.auth is None or sibling != voter.auth.root):
                raise ValueError("mounted catalog auth differs from approved rotation")
        generation = voter.catalog_generation
        if (voter.root / SELECTOR_NAME in observed) != (generation is not None):
            raise ValueError("mounted catalog selector differs from approved rotation")
        if voter.backend == "raft":
            mount = raft_catalog_mount_digest(voter.root, observed, identity[1])
        else:
            check_catalog_generation(
                voter.root,
                observed,
                voter.voter_generation,
                agent_group=voter.agent_group,
            )
            if generation is not None:
                # SnapshotPaths checks the package digest on this same walk.
                selected = resolve_catalog_generation(voter.root, observed)
                wal = next(
                    t
                    for t in catalog_targets(
                        identity[1], voter.incarnation.encode().hex()
                    )
                    if t.role == "wal"
                )
                if (
                    selected.catalog_pin(
                        wal.owner, generation["catalog_voters"], voter.voter_generation
                    )
                    != generation
                ):
                    raise ValueError(
                        "mounted catalog generation differs from approved rotation"
                    )
            mount = metadata_mount_digest(voter.root, observed)
        if (
            observed.get(voter.root, ())[:2] != voter.identity
            or mount != voter.mount_sha256
        ):
            raise ValueError(
                "mounted metadata directories differ from approved rotation"
            )


def member_identity(member):
    if member.get("data_root_id") is not None:
        return member["data_root_id"]
    return ("metadata", planned_node(member))


def require_live_roster(rotations, members, *, rolling=None):
    """One complete, live recovery observation must cover each rotated root."""
    remaining = dict(rotations)
    for member in members:
        node = planned_node(member)
        voter = remaining.pop(member_identity(member), None)
        if isinstance(voter, RotatedConsensus):
            if node != voter.node or member["stores"] != (
                voter.successors | voter.unchanged
            ):
                raise ValueError("consensus recovery differs from approved rotation")
            continue
        if isinstance(voter, RotatedMetadata):
            if voter.backend == "raft" and member.get("cluster") != voter.incarnation:
                raise ValueError("Raft catalog rotation differs from approved cluster")
            if member["stores"] != (voter.successors | voter.unchanged):
                raise ValueError("metadata recovery differs from approved rotation")
            if voter.catalog_snapshot_key is not None:
                if member.get("cluster") != voter.incarnation:
                    raise ValueError("catalog snapshot differs from approved cluster")
                if rolling is not None:
                    available = rolling[member["cluster"]]["keyrings"][member["voter"]]
                    if voter.catalog_snapshot_key not in string_set(available):
                        raise ValueError(
                            "restart keyring omits the catalog snapshot dependency"
                        )
            continue
        if (
            node is None
            or not 0 < node < 2**64
            or voter is None
            or member["stores"]
            != (dict.fromkeys(voter.refs, voter.successor) | voter.unchanged)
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
    catalog_generations: dict = field(default_factory=dict)
    catalog_backends: dict = field(default_factory=dict)
    catalog_rosters: dict = field(default_factory=dict)
    data_voters: set = field(default_factory=set)
    raft_wals: set = field(default_factory=set)
    placements: dict = field(default_factory=dict)


def conflicting_scopes(scopes):
    """Reject duplicate live identities and inconsistent keyring pins across disks."""
    owners = {}
    fingerprints = {}
    versions_by_identity = {}
    conflicts = set()
    for scope, bindings in scopes.items():
        for kind, ids in (
            ("root", bindings.roots),
            ("store", bindings.stores),
            ("data_voter", bindings.data_voters),
            ("raft_wal", bindings.raft_wals),
        ):
            for identity in ids:
                previous = owners.setdefault((kind, identity), scope)
                if previous != scope:
                    conflicts.update((previous, scope))
        for kind, claims in (
            ("catalog", bindings.catalog_generations),
            ("catalog_backend", bindings.catalog_backends),
            ("catalog_roster", bindings.catalog_rosters),
            ("placement", bindings.placements),
        ):
            for identity, version in claims.items():
                versions_by_identity.setdefault((kind, identity), {}).setdefault(
                    version, set()
                ).add(scope)
        for digest, ring in bindings.keyrings.items():
            fingerprints.setdefault(digest, (ring, set()))[1].add(scope)
    for versions in versions_by_identity.values():
        if len(versions) > 1:
            conflicts.update(*versions.values())
    # Include later voters that reused a disputed digest, even if they
    # agreed with its first claimant.
    for digest, (ring, sources) in fingerprints.items():
        if any(scopes[scope].keyrings[digest] != ring for scope in sources):
            conflicts.update(sources)
    return conflicts


_CATALOG_FIELDS = frozenset(
    {
        "quepaxa_generation",
        "quepaxa_package_sha256",
        "quepaxa_catalog_snapshot",
    }
)


def _catalog_compaction(root, plan, targets):
    """Only the physical WAL location changes when a catalog is compacted."""
    packages = plan["compactions"]
    if (
        plan.get("agent_group") is not None
        or not isinstance(packages, dict)
        or len(packages) != 1
    ):
        raise ValueError("invalid catalog compaction roster")
    name, receipt = next(iter(packages.items()))
    if not isinstance(receipt, dict) or receipt.keys() != _CATALOG_FIELDS:
        raise ValueError("invalid catalog compaction receipt")
    generation = quepaxa_generation(receipt)
    if (
        generation.get("catalog_node") != plan["node"]
        or generation.get("voter_generation") != plan.get("voter_generation")
        or name != f"quepaxa-wal-{generation['id']}/wal"
    ):
        raise ValueError("catalog compaction differs from approved voter")
    target = targets["wal"]
    match_history_pin(
        dict(receipt, owner=target.owner, path=str(root / name / "directory.key")),
        receipt,
    )
    targets["wal"] = target._replace(path=name)
    return receipt


def _metadata_rotation(pin, plan, final, members, receipts, keys, stores, fingerprints):
    """Bind each role to its own approved key change and independent audit."""
    root = Path(pin["root"])
    raft = plan.get("backend") == "raft"
    roles = {"wal", "apply"} if raft else {"wal", "metadata"}
    ring_roles = {"metadata"} if raft else set(roles)
    if root / CATALOG_JOBS / "directory.key" in members:
        if plan.get("agent_group") is not None:
            raise ValueError("agent cannot rotate catalog issuer")
        roles.add(CATALOG_JOBS)
    auth = None
    independent = "independent_auth_sha256" in plan
    if independent and (
        "auth" not in plan or not valid_nonempty_pin(plan["independent_auth_sha256"])
    ):
        raise ValueError("invalid independent auth envelope pin")
    if "auth" in plan:
        if plan.get("agent_group") is not None:
            raise ValueError("agent cannot rotate metadata auth")
        auth = AuthMount.parse(plan["auth"], root)
        if independent:
            if auth.role != "auth":
                raise ValueError("expected independent auth keyring")
        else:
            roles.add("auth")
            ring_roles.add(auth.role)
    if "voter_generation" in plan:
        validate_voter_generation(plan["voter_generation"])
        if plan.get("agent_group") is not None:
            raise ValueError("unexpected catalog generation on agent rotation")
    if (
        plan.keys()
        - {"auth", "independent_auth_sha256"}
        - (set() if raft else {"voter_generation", "compactions"})
        != {
            "version",
            "root",
            "device",
            "inode",
            "incarnation",
            "node",
            "backend" if raft else "agent_group",
            "rings",
            "payload_generation_sha256",
            "mount_sha256",
            "wal_protection",
            "stores",
        }
        or type(plan["version"]) is not int
        or plan["version"] != 1
        or plan["root"] != str(root)
        or any(type(plan[k]) is not int or plan[k] < 0 for k in ("device", "inode"))
        or not re.fullmatch("[0-9a-f]{32}", plan["incarnation"])
        or not valid_nonempty_pin(plan["payload_generation_sha256"])
        or not valid_nonempty_pin(plan["mount_sha256"])
        or plan["inode"] == 0
        or final.get("pending") != []
        or final.get("plan_sha256") != pin["plan_sha256"]
        or not isinstance(plan["rings"], dict)
        or plan["rings"].keys() != ring_roles
        or any(
            not isinstance(rows, dict) or rows.keys() != roles
            for rows in (
                plan["stores"],
                final["stores"],
                plan["wal_protection"],
            )
        )
    ):
        raise ValueError("invalid metadata rotation plan or completion")
    expected = dict(
        plan, stores=final["stores"], pending=[], plan_sha256=pin["plan_sha256"]
    )
    if json.dumps(final, sort_keys=True) != json.dumps(expected, sort_keys=True):
        raise ValueError("metadata completion differs from plan")
    targets = (
        raft_catalog_stores(plan["node"])
        if raft
        else {
            t.role: t
            for t in catalog_targets(
                plan["node"],
                plan["incarnation"].encode().hex(),
                agent_group=plan["agent_group"],
            )
        }
    )
    if CATALOG_JOBS in roles:
        add_catalog_jobs(targets)
    if auth is not None and not independent:
        targets["auth"] = auth.target()
    selected = (
        _catalog_compaction(root, plan, targets) if "compactions" in plan else None
    )
    catalog_snapshot_key = None
    predecessors = set()
    successors = {}
    for label, target in targets.items():
        rings = plan["rings"][target.role]
        if not isinstance(rings, list) or len(rings) != 2:
            raise ValueError("invalid metadata keyring pair")
        for ring in rings:
            keyring_ids(ring, fingerprints)
        old, new = (ring["id"] for ring in rings)
        store = root / target.path
        path = store / "directory.key"
        key = members.get(path)
        if key is None or key["ref"] not in receipts:
            raise ValueError("missing metadata rotation audit")
        row = receipts[key["ref"]]
        after = final["stores"][label]
        before = plan["stores"][label]
        if not isinstance(before, dict) or not isinstance(after, dict):
            raise ValueError("invalid metadata receipt")
        EnvelopeDependency.directory_rotation(
            before,
            after,
            owner=target.owner,
            path=store,
            predecessor=old,
            successor=new,
        )
        audit_envelope(key, row, target.owner, after, new)
        if label == "wal" and selected is not None:
            match_history_pin(key, selected)
            if (
                "quepaxa_history" in row
                or "quepaxa_transfer" in row
                or json.dumps({k: row.get(k) for k in selected}, sort_keys=True)
                != json.dumps(selected, sort_keys=True)
            ):
                raise ValueError("catalog snapshot evidence changed after rotation")
            catalog_snapshot_key = voter_snapshot_keys(row)["catalog_snapshot"]
        elif any(
            not (_CATALOG_FIELDS | {"quepaxa_transfer", "quepaxa_history"}).isdisjoint(
                item
            )
            for item in (key, row)
        ):
            raise ValueError("unplanned catalog compaction")
        marker = plan["wal_protection"][label]
        if (
            check_store_controls(store, "wal_protection", key, members, receipts)
            != marker
        ):
            raise ValueError("voter control differs from approved store")
        if row["object_id"] in stores or path in keys:
            raise ValueError("duplicate metadata store")
        keys.add(path)
        stores.add(row["object_id"])
        predecessors.add(old)
        successors[key["ref"]] = new
    if len(predecessors.union(successors.values())) != 2 * len(ring_roles):
        raise ValueError("repeated metadata rotation key")
    unchanged = {}
    if independent:
        # Negative rotation probes are not recovery evidence. Require the
        # separately authenticated, unchanged envelope in this voter audit.
        path = auth.root / "directory.key"
        key = members.get(path)
        if (
            not key
            or key["format"] != "directory_key"
            or key["owner"] != auth.owner
            or key["sha256"] != plan["independent_auth_sha256"]
        ):
            raise ValueError("missing or mismatched independent auth envelope")
        unchanged = _unchanged_auth_receipt(
            path,
            auth.owner,
            key,
            members,
            receipts,
            keys,
            stores,
            predecessors,
            successors,
        )
    return RotatedMetadata(
        frozenset(predecessors),
        successors,
        pin["plan_sha256"],
        root,
        (plan["device"], plan["inode"]),
        plan["mount_sha256"],
        plan.get("voter_generation"),
        "raft" if raft else "quepaxa",
        plan["incarnation"],
        auth,
        plan.get("agent_group"),
        unchanged,
        selected["quepaxa_generation"] if selected else None,
        catalog_snapshot_key,
    )


def _unchanged_auth_receipt(
    path, owner, key, members, receipts, keys, stores, predecessors, successors
):
    row = receipts[key["ref"]]
    dependency = EnvelopeDependency.read(
        row, "directory_key", owner=owner, required=True
    )
    if (
        row.get("status")
        not in (
            "verified",
            "verified_other_key",
            "requires_key",
            "uses_retiring_archive_cipher",
        )
        or row.get("expected_sha256") != key["sha256"]
        or dependency.key_reference in predecessors.union(successors.values())
        or row["object_id"] in stores
        or path in keys
    ):
        raise ValueError("invalid independent auth receipt")
    check_store_controls(path.parent, "wal_protection", key, members, receipts)
    keys.add(path)
    stores.add(row["object_id"])
    return {key["ref"]: dependency.key_reference}


def _consensus_auth(rotation, members, receipts, keys, stores, roots, auth_owners):
    # The consensus-only rewrap cannot write outside the WAL and apply
    # directories. The complete stopped-disk audit still owns this sibling.
    root = data_auth_path(rotation.root)
    if root is None:
        return
    path = root / "directory.key"
    if (key := members.get(path)) is None:
        return
    owner = key["owner"]
    if (
        key["format"] != "directory_key"
        or auth_root_id(owner) is None
        or owner in auth_owners
    ):
        raise ValueError("invalid data auth owner for consensus rotation")
    rotation.unchanged.update(
        _unchanged_auth_receipt(
            path,
            owner,
            key,
            members,
            receipts,
            keys,
            stores,
            rotation.predecessors,
            rotation.successors,
        )
    )
    roots.add(str(root))
    auth_owners.add(owner)


def _independent_data_auth(auth, plan, members, receipts, keys, stores, fingerprints):
    account = plan["independent_auth"]
    if not isinstance(account, dict) or account.keys() != {
        "profile",
        "keyring",
        "receipt",
        "wal_protection",
    }:
        raise ValueError("invalid independent data auth declaration")
    path = auth.root / "directory.key"
    key = members.get(path)
    if (
        not key
        or not isinstance(account["profile"], str)
        or not account["profile"].strip()
        or key.get("recovery_profile") != account["profile"]
        or path in keys
    ):
        raise ValueError("missing or mismatched independent data auth profile")
    allowed = keyring_ids(account["keyring"], fingerprints)
    dependency = EnvelopeDependency.directory_receipt(
        account["receipt"], owner=auth.owner, path=auth.root
    )
    if dependency.key_reference not in allowed or dependency.key_reference in (
        plan["current"]["id"],
        plan["successor"]["id"],
    ):
        raise ValueError("unexpected independent data auth key")
    row = receipts[key["ref"]]
    if not {"status", "expected_sha256"} <= row.keys():
        raise ValueError("missing independent data auth receipt")
    audit_envelope(key, row, auth.owner, account["receipt"], dependency.key_reference)
    if (
        row["object_id"] in stores
        or check_store_controls(auth.root, "wal_protection", key, members, receipts)
        != account["wal_protection"]
    ):
        raise ValueError("independent data auth audit changed")
    keys.add(path)
    stores.add(row["object_id"])
    return {key["ref"]: dependency.key_reference}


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
    metadata_group = None
    catalog_roster = None
    auth_owners = set()
    consensus_nodes = set()
    consensus_catalog = None
    lineage = DataLineage()
    for pin in entry["voter_rotations"]:
        plan = rotation_document(pin, "plan", read)
        final = rotation_document(pin, "completion", read)
        if "shards" in plan:
            rotation = consensus_rotation.validate(
                pin, plan, final, members, receipts, keys, stores, fingerprints
            )
            identity = plan["root_id"]
            if (
                identity in rotations
                or rotation.node in consensus_nodes
                or (rotations and consensus_catalog != plan["incarnation"])
            ):
                raise ValueError("mixed or duplicate consensus rotation roster")
            consensus_catalog = plan["incarnation"]
            consensus_nodes.add(rotation.node)
            for shard in plan["shards"]:
                lineage.live(consensus_catalog, **shard)
            # Require a complete physical disk audit even though this plan
            # never authorizes changes to table, journal or session keys.
            primary = store_owners(
                "quepaxa",
                identity,
                [shard["group"] for shard in plan["shards"]],
                include_jobs=rotation.root / DATA_JOBS / "directory.key" in members,
            )
            for name, owner in primary.items():
                path = rotation.root / name / "directory.key"
                item = members.get(path)
                if (
                    not item
                    or item["owner"] != owner
                    or item["format"] != "directory_key"
                ):
                    raise ValueError(
                        "missing or mismatched primary store during consensus rotation"
                    )
                row = receipts[item["ref"]]
                if path in keys or row["object_id"] in stores:
                    raise ValueError(
                        "duplicate primary store during consensus rotation"
                    )
                keys.add(path)
                stores.add(row["object_id"])
                rotation.unchanged[item["ref"]] = row["wrapping_key_id"]
            _consensus_auth(
                rotation, members, receipts, keys, stores, roots, auth_owners
            )
            # Retained archives are audited but never counted as active
            # recovery stores. Their envelopes must survive rotation verbatim.
            retained_controls = {}
            if "retained_primary" in plan:
                retained = plan["retained_primary"]
                if not isinstance(retained, dict) or not retained:
                    raise ValueError("invalid retained consensus inventory")
                history = dict(
                    backend="quepaxa",
                    root_id=identity,
                    groups=[shard["group"] for shard in plan["shards"]],
                    retained_stores=retained,
                )
                for name, owner in _retained_owners(history):
                    path = rotation.root / name / "directory.key"
                    item = members.get(path)
                    approved = retained[name]
                    if (
                        not item
                        or item["format"] != "directory_key"
                        or item["owner"] != owner
                        or approved != {"owner": owner, "sha256": item["sha256"]}
                        or not valid_nonempty_pin(item["sha256"])
                    ):
                        raise ValueError(
                            "retained consensus envelope differs from plan"
                        )
                    row = receipts[item["ref"]]
                    if path in keys or row["expected_sha256"] != approved["sha256"]:
                        raise ValueError("invalid retained consensus receipt")
                    _collect_frozen_controls(
                        path.parent, name, item, members, receipts, retained_controls
                    )
                    # Immutable images may retain the source store ID.
                    keys.add(path)
            if retained_controls != plan.get("retained_wal_controls", {}):
                raise ValueError(
                    "frozen WAL controls differ from approved consensus plan"
                )
            rotations[identity] = rotation
            roots.add(str(rotation.root))
            summaries.append(
                dict(
                    backend="quepaxa",
                    node=rotation.node,
                    root_id=identity,
                    incarnation=consensus_catalog,
                    stores=len(rotation.successors),
                    plan_sha256=pin["plan_sha256"],
                    completion_sha256=pin["completion_sha256"],
                )
            )
            continue
        if consensus_nodes:
            raise ValueError("mixed consensus rotation roster")
        if "rings" in plan:
            rotation = _metadata_rotation(
                pin, plan, final, members, receipts, keys, stores, fingerprints
            )
            identity = ("metadata", plan["node"])
            group = (
                plan["incarnation"],
                plan.get("agent_group"),
                rotation.voter_generation,
                rotation.backend,
            )
            if identity in rotations or (rotations and metadata_group != group):
                raise ValueError("mixed or duplicate metadata rotation roster")
            if rotation.catalog_generation is not None:
                roster = tuple(rotation.catalog_generation["catalog_voters"])
                if catalog_roster is not None and roster != catalog_roster:
                    raise ValueError("inconsistent catalog rotation voter set")
                catalog_roster = roster
            if rotation.auth is not None:
                if rotation.auth.owner in auth_owners:
                    raise ValueError("duplicate metadata auth identity")
                auth_owners.add(rotation.auth.owner)
                roots.add(str(rotation.auth.root))
            metadata_group = group
            rotations[identity] = rotation
            roots.add(str(pin["root"]))
            summaries.append(
                dict(
                    backend=rotation.backend,
                    node=plan["node"],
                    incarnation=group[0],
                    agent_group=group[1],
                    **(
                        {"catalog_snapshot_key": rotation.catalog_snapshot_key}
                        if rotation.catalog_snapshot_key is not None
                        else {}
                    ),
                    stores=len(rotation.successors),
                    plan_sha256=pin["plan_sha256"],
                    completion_sha256=pin["completion_sha256"],
                )
            )
            continue
        if metadata_group is not None:
            raise ValueError("mixed voter rotation roster")
        root = Path(pin["root"])
        owners = _owners(
            plan, include_jobs=root / DATA_JOBS / "directory.key" in members
        )
        retained_keys = _rotation_keys(plan, fingerprints)
        auth = None
        unchanged = {}
        if "auth" in plan:
            auth = AuthMount.parse(plan["auth"], root, inherited_role="primary")
            if auth.owner in auth_owners or str(auth.root) in roots:
                raise ValueError("duplicate data auth identity")
            auth_owners.add(auth.owner)
            roots.add(str(auth.root))
            if auth.role == "primary":
                owners["auth"] = auth.owner
        if "independent_auth" in plan:
            if auth is None or auth.role != "auth":
                raise ValueError("unexpected independent data auth declaration")
            unchanged = _independent_data_auth(
                auth, plan, members, receipts, keys, stores, fingerprints
            )
        elif auth is not None and auth.role == "auth":
            raise ValueError("missing independent data auth evidence")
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
        refs = set()
        for name, owner in owners.items():
            store = auth.root if name == "auth" else root / name
            path = store / "directory.key"
            key = members[path]
            row = receipts[key["ref"]]
            mode = plan["storage_modes"][name]
            if name == DATA_JOBS and mode["kind"] != "wal_protection":
                raise ValueError("data issuer requires logged storage")
            if name == "auth" and mode["kind"] != "wal_protection":
                raise ValueError("data auth requires logged storage")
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
            audit_envelope(key, row, owner, after, dependency.key_reference)
            if row["object_id"] in stores or path in keys:
                raise ValueError("duplicate voter store")
            refs.add(key["ref"])
            stores.add(row["object_id"])
            keys.add(path)
            if store.name != "change_journal":
                roots.add(str(store))
            elif mode["kind"] != plan["storage_modes"][str(Path(name).parent)]["kind"]:
                raise ValueError("inconsistent voter table and journal modes")
            if (
                check_store_controls(store, mode["kind"], key, members, receipts)
                != mode["sha256"]
            ):
                raise ValueError("voter control differs from approved store")
        # Sealed copies can share a store ID with their source. Verify
        # their exact bytes and owner separately, never as live recovery.
        history_keys = set()
        retained_controls = {}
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
            audit_envelope(
                key, receipts[key["ref"]], owner, receipt, dependency.key_reference
            )
            _collect_frozen_controls(
                store, name, key, members, receipts, retained_controls
            )
            history_keys.add(dependency.key_reference)
            keys.add(path)
            # Installed archives already fall under the live primary walk.
            if store.name != "change_journal" and store.parent.name != "table-db":
                roots.add(str(store))
        if retained_controls != plan.get("retained_wal_controls", {}):
            raise ValueError("frozen WAL controls differ from approved voter plan")
        rotations[plan["root_id"]] = RotatedVoter(
            plan["current"]["id"],
            plan["successor"]["id"],
            pin["plan_sha256"],
            frozenset(refs),
            frozenset(history_keys),
            root,
            auth,
            unchanged,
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
    if metadata_group is not None:
        metadata_paths = {key.parent / "wal.protection" for key in keys}
        metadata_paths.update(
            key.parent / "wal" / name
            for key in keys
            for name, spec in WAL_CONTROLS.items()
            if spec
        )
    if (
        (
            metadata_group is not None
            and (
                not members.keys() <= (keys | metadata_paths)
                or (metadata_group[1] is not None and len(rotations) != 3)
                or (
                    catalog_roster is not None
                    and any(node not in catalog_roster for _, node in rotations)
                )
            )
        )
        or roots != set(entry["scope"]["directory_envelope_roots"])
        or keys
        != {p for p, item in members.items() if item["format"] == "directory_key"}
        or any(not any(str(p) in roots for p in path.parents) for path in members)
    ):
        raise ValueError("rotated voter coverage differs from approved roster")
    if bindings is not None:
        bindings.keyrings.update(fingerprints)
        if metadata_group is None:
            bindings.roots.update(rotations)
            bindings.roots.update(auth_owners)
            # A node has one live root per catalog. Split inventories
            # still need one application and serving epoch per group.
            bindings.data_voters.update(
                (consensus_catalog, node) for node in consensus_nodes
            )
            bindings.placements.update(
                {
                    key: (application, lineage.live_epochs[key])
                    for key, application in lineage.applications.items()
                }
            )
        else:
            bindings.roots.update((*metadata_group[:2], node) for _, node in rotations)
            bindings.roots.update(auth_owners)
            if metadata_group[1] is None:
                bindings.catalog_generations[metadata_group[0]] = metadata_group[2]
                bindings.catalog_backends[metadata_group[0]] = metadata_group[3]
                if catalog_roster is not None:
                    bindings.catalog_rosters[metadata_group[0]] = catalog_roster
        bindings.stores.update(stores)
    return summaries, rotations
