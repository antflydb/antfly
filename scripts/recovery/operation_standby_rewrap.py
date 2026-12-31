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

"""Rewrap one stopped hot-standby metadata store under its original authority.

The operator captures the enrolled pair with capture_roles(), stops one role
and serves read-only observations with serve_standby_observer(). Both sides
must already agree on the table, slot and applied cut. No promotion, reseed,
membership change or weaker acknowledgement policy is admitted. A published
operation pauses until the operator restarts that role with its successor
keyring and both servers report the original cut again.

This adapter never administers a server. The native writer has access only
to the stopped store. Promotion checks on disk open a private journal copy.
An independently retained seed can still need the original wrapping key.
"""

import fcntl
import hashlib
import json
import os
import stat
import subprocess
import time
from contextlib import contextmanager
from copy import deepcopy
from pathlib import Path

from . import envelope_rotation as rotation
from . import operation_control, operations
from .authority import digest_pinned, pin_file, read_bytes
from .evidence import canonical_json_sha256 as digest, remaining_seconds, unique_fields
from .generations import current_generations, root_generation, scratch_identity
from .key_dependency import EnvelopeDependency, valid_nonempty_pin
from .native import run_command, validate_directory_control
from .operation_observer import SAMPLE_NS, Observer, plan_digest
from .operation_standby import (
    _IDENTITY,
    _native,
    _positive,
    _read_fence,
    interrupted_scratch,
    private_workspace,
)
from .operations import Step, require
from .replica_directories import STANDALONE_METADATA_OWNER as OWNER
from .standby_inventory import _identifier, standalone_directory

_OBSERVER = Observer(
    b"antfly/maintenance/standby-rewrap-observation/v1/", max_response_bytes=64 << 10
)
_STORE = Path("metadata/local-state/metadata-apply-store")
_ROLES = {"primary": "standby", "standby": "primary"}
_LOGS = {"primary": ("primary.wal", "slots"), "standby": ("log.wal", "progress.wal")}
_RINGS = ("current", "successor", "counterpart")
_PATHS = {"antfly", "root", "observer_dir", "observer_secret", "scratch", *_RINGS}


def _unfenced(_spec, result):
    require(
        type(result) is dict
        and type(result.get("schema_version")) is int
        and result["schema_version"] == 1
        and result.get("held") is False
        and result.get("receipt") is None,
        "original hot-standby role is fenced",
    )


def _scope(path):
    info = path.lstat()
    require(
        path.resolve(strict=True) == path and stat.S_ISDIR(info.st_mode),
        "expected a physical hot-standby directory",
    )
    return [info.st_dev, info.st_ino]


def _policy(slot):
    return dict(
        mode="remote_apply",
        selection="first",
        required=1,
        standby_names=[slot],
        failure_policy="block",
    )


def _metadata(root, slot, identity):
    """Resolve the authorized runtime generation, never the retained seed."""
    target = root / "standby-generations"
    pointer = target / "ACTIVE.json"
    if not (root / "metadata").is_symlink():
        require(not pointer.exists(), "activated standby metadata not mounted")
        return root / _STORE, None, {}
    require(pointer.resolve(strict=True) == pointer, "ambiguous activation pointer")
    raw = read_bytes(pin_file(pointer), limit=64 * 1024)
    active = json.loads(raw, object_pairs_hook=unique_fields)
    generation = active["generation"]
    _identifier(generation)
    relative = Path("live-generations") / generation
    store = target / relative / _STORE
    require(
        active["format_version"] == 2
        and active["slot_name"] == slot
        and active["node_id"] == root.name
        and digest({k: active[k] for k in _IDENTITY}) == digest(identity)
        and active["generation_path"] == str(relative)
        and (root / _STORE).resolve(strict=True) == store
        and store.resolve(strict=True) == store,
        "standby metadata does not match activated generation",
    )
    startup = {
        name: active[name]
        for name in (
            "generation",
            "slot_name",
            "timeline_id",
            "epoch",
            "topology_id",
            "topology_generation",
            "target_pvc_name",
            "target_pvc_uid",
            "capture_receipt_sha256",
            "materialized_receipt_sha256",
            "materialized_aggregate_sha256",
            "target_local_node_id",
            "target_replica_id",
        )
    }
    startup["target_root"] = str(target)
    return store, hashlib.sha256(raw).hexdigest(), startup


def _mount(root, member):
    store, activation, _ = _metadata(root, member["slot"], member["identity"])
    require(activation == member["activation"], "changed standby activation")
    return store


def _launch(node, role, slot, primary_url, startup):
    """Inspect the launched argv. A hypothetical commit/check policy is not evidence."""
    args = list(map(str, node.proc.args))
    options = {}
    location = {}
    for index, arg in enumerate(args):
        require(not arg.startswith("--ha-"), "ambiguous legacy HA option")
        if arg in ("--data-dir", "--replica-root-dir", "--replica-catalog-path"):
            require(index + 1 < len(args), "missing standby location")
            # The harness supplies default replica paths followed by exact
            # activated paths. Resolve the same final option as the process.
            location[arg] = args[index + 1]
        if arg.startswith("--hot-standby-"):
            require(
                "=" not in arg and arg not in options and index + 1 < len(args),
                "ambiguous hot-standby launch",
            )
            options[arg] = args[index + 1]
    expected = {
        "--hot-standby-fence-wal": str(node.ha_root / "fence.wal"),
        "--hot-standby-cluster-id": str(node.cluster_id),
        "--hot-standby-shard-id": str(node.shard_id),
        "--hot-standby-table-id": str(node.table_id),
        "--hot-standby-timeline-id": str(node.timeline_id),
        "--hot-standby-epoch": str(node.epoch),
    }
    if role == "primary":
        expected.update(
            {
                "--hot-standby-primary-log": str(node.ha_root / "primary.wal"),
                "--hot-standby-primary-slots": str(node.ha_root / "slots"),
                "--hot-standby-primary-node-id": node.node_id,
                "--hot-standby-sync-mode": "remote_apply",
                "--hot-standby-sync-selection": "first",
                "--hot-standby-sync-required": "1",
                "--hot-standby-sync-standby": slot,
                "--hot-standby-sync-failure": "block",
            }
        )
    else:
        expected.update(
            {
                "--hot-standby-log": str(node.ha_root / "log.wal"),
                "--hot-standby-progress": str(node.ha_root / "progress.wal"),
                "--hot-standby-node-id": node.node_id,
                "--hot-standby-slot": slot,
                "--hot-standby-upstream-url": primary_url,
            }
        )
    if startup:
        require(role == "standby", "primary cannot use a standby seed")
        expected.update(
            {
                "--hot-standby-startup-" + key.replace("_", "-"): str(value)
                for key, value in startup.items()
            }
        )
    replicas = (
        Path(startup["target_root"])
        / "live-generations"
        / startup["generation"]
        / "data"
        if startup
        else node.node_root
    )
    expected["--hot-standby-seed-capture-root"] = str(node.ha_root / "captures")
    require(
        args[1] == "standalone"
        and options == expected
        and location
        == {
            "--data-dir": str(node.node_root),
            "--replica-root-dir": str(replicas / "replicas"),
            "--replica-catalog-path": str(replicas / "catalog.txt"),
        }
        and Path(args[0]).resolve(strict=True)
        == Path(node.binary).resolve(strict=True),
        "changed standby launch, peer or acknowledgement policy",
    )


def _empty_candidates(root, role, activation, lsn):
    # Only a new standby serving the exact seed cut can have no
    # post-seed entries. A primary must always have its committed history.
    names = {"fence.wal"}
    if role == "standby" and activation:
        file = root / "standby-generations/ACTIVE.json"
        raw = read_bytes(pin_file(file), limit=64 * 1024)
        require(
            hashlib.sha256(raw).hexdigest() == activation, "standby activation changed"
        )
        receipt = json.loads(raw, object_pairs_hook=unique_fields)
        if receipt.get("checkpoint_lsn") == lsn:
            names.update(_LOGS["standby"])
    return names


def _empty_journals(node, activation, lsn):
    """Pin genuinely empty journals during live, unfenced enrollment."""
    result = {}
    for name in _empty_candidates(node.node_root, node.role, activation, lsn):
        path = node.ha_root / name
        tree = root_generation(
            path, 2**63 - 1, independent=True, single_filesystem=True
        )
        if not tree.size:
            result[name] = _scope(path)
    return result


def capture_roles(cluster, *, offline=None, timeout=5):
    """Use only the enrolled operator's process handles and authorized GETs."""
    require(offline in (None, *_ROLES), "invalid offline role")
    slot = cluster.standby.slot_name
    _identifier(slot)
    samples = {}
    original = {role: getattr(cluster, role).proc for role in _ROLES}
    for role, proc in original.items():
        node = getattr(cluster, role)
        if role == offline:
            require(
                proc is None or proc.poll() is not None, "standby role still running"
            )
            continue
        require(
            node.role == role
            and proc is not None
            and proc.poll() is None
            and _positive(proc.pid),
            "missing live standby role",
        )
        store, activation, startup = _metadata(
            node.node_root, slot, cluster.seed_identity()
        )
        _launch(node, role, slot, cluster.primary.url, startup)

        def read(route):
            return node.admin_get(
                route, request_timeout_s=operation_control.request_timeout(timeout)
            )

        _unfenced(None, read("/fence/current"))
        route = "/primary/status" if role == "primary" else "/status"
        status = read(route)
        snapshot = status["snapshot"]
        require(
            status["schema_version"] == 1
            and snapshot["role"] == role
            and snapshot["node_id"] == node.node_id
            and digest(snapshot["identity"]) == digest(cluster.seed_identity()),
            "wrong standby role or timeline",
        )
        if role == "primary":
            slots = [
                r
                for r in snapshot["slots"]
                if r.get("slot_name", r.get("name")) == slot
            ]
            require(
                len(slots) == 1
                and slots[0]["active"] is True
                and slots[0]["reseed_required"] is False
                and slots[0]["timeline_id"] == node.timeline_id,
                "missing live acknowledgement slot",
            )
            replica = slots[0]
            lsn = snapshot["current_lsn"]
        else:
            replica = snapshot
            lsn = snapshot["applied_lsn"]
            if offline is None:
                require(
                    _positive(snapshot.get("last_success_ns"))
                    and snapshot.get("last_error") is None,
                    "standby has not reconnected",
                )
        require(
            _positive(lsn) and replica["received_lsn"] == replica["applied_lsn"] == lsn,
            "standby has not acknowledged the whole cut",
        )
        _unfenced(None, read("/fence/current"))
        samples[role] = dict(
            activation=activation,
            node_id=node.node_id,
            pid=proc.pid,
            identity=snapshot["identity"],
            node=_scope(node.node_root),
            ha=_scope(node.ha_root),
            fence=_scope(node.ha_root / "fence.wal"),
            empty_journals=_empty_journals(node, activation, lsn),
            store=_scope(store),
            lsn=lsn,
            slot=slot,
            policy=_policy(slot) if role == "primary" else None,
            executable=str(Path(node.binary).resolve(strict=True)),
            envelope=digest_pinned(pin_file(store / "directory.key")),
            protection=digest_pinned(pin_file(store / "wal.protection")),
        )
    require(
        all(
            getattr(cluster, role).proc is proc
            and (proc is None or proc.poll() is not None) == (role == offline)
            for role, proc in original.items()
        ),
        "standby changed during observation",
    )
    return samples


def serve_standby_observer(cluster, plan, *, observation_error=None):
    """Challenge the original operator on both sides of every turn."""
    role = plan["spec"]["role"]

    def capture(challenge):
        return capture_roles(
            cluster,
            offline=None if challenge["phase"] == "retire" else role,
            timeout=min(5, (challenge["deadline"] - time.monotonic_ns()) / 1e9),
        )

    return _OBSERVER.serve(plan, capture, observation_error=observation_error)


def _validate_before(spec):
    before = spec["before"]
    require(
        type(before) is dict and before.keys() == _ROLES.keys(),
        "expected both standalone roles",
    )
    primary, standby = before["primary"], before["standby"]
    _identifier(primary["slot"])
    require(
        primary["pid"] != standby["pid"]
        and primary["node_id"] != standby["node_id"]
        and primary["envelope"] != standby["envelope"]
        and primary["store"] != standby["store"]
        and primary["lsn"] == standby["lsn"]
        and primary["slot"] == standby["slot"]
        and digest(primary["identity"]) == digest(standby["identity"])
        and digest(primary["policy"]) == digest(_policy(primary["slot"]))
        and standby["policy"] is None,
        "roles do not agree on the original replay and acknowledgement authority",
    )
    for member in before.values():
        _identifier(member["node_id"])
        identity = member["identity"]
        require(
            type(identity) is dict
            and identity.keys() == _IDENTITY
            and all(map(_positive, identity.values()))
            and _positive(member["pid"])
            and _positive(member["lsn"])
            and valid_nonempty_pin(member["envelope"])
            and valid_nonempty_pin(member["protection"])
            and member["executable"] == spec["antfly"],
            "invalid standby identity, replay or binary",
        )


def _keys(spec):
    pins = {}
    rings = {}
    # Compare the material too. Two names for the same wrapping key do not
    # establish independent encryption on the primary and standby.
    material = set()
    for role in _RINGS:
        path = Path(spec[role])
        ring, keys = rotation.read_ring(path, pins)
        require(ring["sha256"] == spec[role + "_sha256"], "unapproved role keyring")
        rings[role] = ring
        material.update(keys.values())
    require(
        len({r["id"] for r in rings.values()}) == len(material) == len(_RINGS),
        "standby roles must use independent keys",
    )
    fingerprints = tuple(sorted(hashlib.sha256(key).hexdigest() for key in material))
    require(
        spec["observer_sha256"] not in fingerprints,
        "observer and wrapping keys must be independent",
    )
    return rings, tuple(pins.items()), fingerprints


def _native_action(ctx, guard, command, *, deny=False):
    # The caller may lose the native acknowledgement after an atomic rename.
    # Only the next authenticated cold inspection can recover that outcome.
    remaining_seconds(ctx.deadline)
    scratch_identity(guard.scratch, private=True)
    # Sample the serving peer after the mount probe. Never interrupt a
    # live replacement on a stop request or retain its diagnostic output.
    if deny:
        ctx.check()
    else:
        ctx.before_dispatch(rows=1)
    process = run_command(
        command,
        stdin=subprocess.DEVNULL,
        stdout=subprocess.PIPE if deny else subprocess.DEVNULL,
        stderr=subprocess.PIPE if deny else subprocess.DEVNULL,
        cwd=guard.scratch,
        env=dict.fromkeys(("TMPDIR", "TEMP", "TMP"), str(guard.scratch)),
        deadline=ctx.deadline,
        memory_bytes=ctx.memory_bytes if deny else None,
        report_limit=min(64 * 1024, ctx.memory_bytes // 64) if deny else None,
        read_check=ctx.check if deny else None,
        check=False,
    )
    if deny:
        require(process.returncode == 1, "wrong role key was not rejected")
        rotation.verify_denial_diagnostic(
            process.stdout, process.stderr, "storage", "Unavailable"
        )
    else:
        require(process.returncode == 0, "standby rewrap failed")


class _Admission:
    def __init__(self, adapter, ctx, data, scratch):
        self.adapter = adapter
        self.ctx = ctx
        self.scratch = scratch
        self.rejoined = None
        self.plan = plan_digest(adapter, ctx)
        self.stopped = ctx.phase != "retire"
        spec = adapter.spec
        self.observed = [
            scratch_identity(spec["scratch"], private=True),
            scratch_identity(scratch, private=True),
        ]
        self.residual = interrupted_scratch(ctx, scratch, self.observed)
        private = self.observed[0][1]
        executable = pin_file(spec["antfly"])
        require(
            digest_pinned(executable, deadline=ctx.deadline) == spec["antfly_sha256"],
            "standby binary changed",
        )
        rings, pins, _ = _keys(spec)
        require(rings == adapter.rings, "standby keys changed")
        self.observed.extend((*executable, *pins, *pin_file(spec["observer_secret"])))
        self.members = []
        self.target = None
        for role, member in spec["before"].items():
            root = Path(spec["root"]) / member["node_id"]
            store = _mount(root, member)
            require(
                all(
                    _scope(path) == member[part]
                    for path, part in (
                        (root, "node"),
                        (root / "standby", "ha"),
                        (root / "standby" / "fence.wal", "fence"),
                        (store, "store"),
                    )
                ),
                "standby role mount changed",
            )
            self.members.append((root, member))
            for name in ("directory.key", "wal.protection"):
                if self.stopped and role == adapter.role and name == "directory.key":
                    continue
                pin = pin_file(store / name)
                expected = member["protection"]
                if name == "directory.key":
                    expected = (
                        ctx.evidence["publish"]["envelope_sha256"]
                        if role == adapter.role
                        else member["envelope"]
                    )
                require(
                    digest_pinned(pin, deadline=ctx.deadline) == expected,
                    "standby control changed",
                )
                self.observed.extend(pin)
            if role == adapter.role:
                self.target = root
        scratch_id = [private.device, private.inode]
        require(
            private.device == adapter.member["ha"][0]
            and data.setdefault("scratch", scratch_id) == scratch_id,
            "standby scratch changed or outside journal volume",
        )
        self.controls = {}
        if not self.stopped:
            return
        # Keep the original primary acknowledgement WAL and slots, or the
        # receiving standby log and progress WAL, fixed across every reopen.
        left = ctx.max_bytes - self.residual.get("interrupted_scratch", {}).get(
            "bytes", 0
        )
        self.files_left = ctx.memory_bytes // 512
        journals = {}
        require(
            adapter.member["empty_journals"].keys()
            <= _empty_candidates(
                self.target,
                adapter.role,
                adapter.member["activation"],
                adapter.member["lsn"],
            ),
            "standby history predates the claimed empty mount",
        )
        for name in ("fence.wal", *_LOGS[adapter.role]):
            ctx.check()
            path = self.target / "standby" / name
            empty = adapter.member["empty_journals"].get(name) == _scope(path)
            if name == "fence.wal":
                tree = _read_fence(
                    ctx,
                    spec,
                    path,
                    scratch,
                    left,
                    validate=_unfenced,
                    enrolled_empty=empty,
                )
            else:
                tree = root_generation(
                    path,
                    left,
                    self.files_left,
                    independent=True,
                    single_filesystem=True,
                )
            require(
                (tree.size == 0) == empty and tree.files <= self.files_left,
                "missing or oversized hot-standby journal",
            )
            left -= tree.size
            self.files_left -= tree.files
            self.observed.append((path, tree))
            journals[name] = tree.digest.hex()
        self.left = left
        self.journals = digest(journals)
        require(
            data.setdefault("journals", self.journals) == self.journals,
            "stopped standby replay or fence journal changed",
        )
        self.inventory(data)

    def inventory(self, data):
        store = self.adapter.store
        # Bound the metadata inventory before walking it with the native
        # control verifier. Allow exactly the local wrapping ID size delta.
        tree = root_generation(
            store, self.left, self.files_left, independent=True, single_filesystem=True
        )
        pins = {}
        envelope, *controls = standalone_directory(store, pins, 0)
        require(
            tree.matches(store) and current_generations(pins.items()),
            "standby inventory changed",
        )
        self.controls = pins
        self.envelope = envelope["sha256"]
        self.manifests = controls
        require(
            any(
                r["kind"] == "wal_protection"
                and r["sha256"] == self.adapter.member["protection"]
                for r in controls
            ),
            "missing enrolled standby protection",
        )
        if self.envelope == self.adapter.member["envelope"]:
            growth = len(self.adapter.rings["successor"]["id"].encode()) - len(
                self.adapter.rings["current"]["id"].encode()
            )
            require(
                tree.size + max(0, growth) <= self.left, "insufficient successor budget"
            )
        payload = sorted(
            (str(path.relative_to(store.parent)), generation)
            for path, generation in pins.items()
            if path
            not in (
                store.parent,
                store,
                store / "directory.key",
                store / "writer.lock",
                store / "wal.lock",
            )
        )
        self.payload = digest(payload)
        require(
            data.setdefault("payload", self.payload) == self.payload,
            "stopped standby metadata changed outside the envelope",
        )

    def check(self):
        adapter = self.adapter
        spec = adapter.spec
        deadline = min(int(self.ctx.deadline * 1e9), time.monotonic_ns() + SAMPLE_NS)
        sample = _OBSERVER.sample(
            adapter,
            self.ctx,
            observe=adapter.observe,
            approved=self.plan,
            deadline=deadline,
        )
        before = spec["before"]
        peer = _ROLES[adapter.role]
        expected = {peer: before[peer]}
        require(
            type(sample) is dict
            and peer in sample
            and (self.stopped or adapter.role in sample),
            "standby observation unavailable",
        )
        if not self.stopped:
            role = sample[adapter.role]
            require(
                _positive(role["pid"])
                and role["pid"] not in {row["pid"] for row in before.values()},
                "rewrapped role has not cold restarted",
            )
            expected[adapter.role] = dict(
                adapter.member,
                pid=role["pid"],
                envelope=self.ctx.evidence["publish"]["envelope_sha256"],
            )
            observed = digest(sample)
            require(
                self.rejoined in (None, observed),
                "changed process during standby rejoin",
            )
            self.rejoined = observed
        require(
            digest(sample) == digest(expected),
            "changed standby role, authority, acknowledgement or replay",
        )
        require(
            all(
                _scope(root) == member["node"]
                and _scope(root / "standby") == member["ha"]
                and _scope(root / "standby" / "fence.wal") == member["fence"]
                and _scope(_mount(root, member)) == member["store"]
                for root, member in self.members
            )
            and current_generations(self.observed)
            and current_generations(self.controls.items()),
            "standby inputs changed",
        )
        self.ctx.check()
        # A slow mount or control check cannot extend the serving peer's
        # authority through a replacement or the final cold rejoin receipt.
        if time.monotonic_ns() >= deadline:
            raise TimeoutError("expired standby observation")


class StandbyRewrapAdapter:
    """One local envelope change, followed by a separately observed rejoin."""

    operation = "rewrap"
    backend = "hot_standby"

    def __init__(self, spec, *, observe=None):
        pins = {"antfly_sha256", "observer_sha256", *(k + "_sha256" for k in _RINGS)}
        require(
            type(spec) is dict
            and spec.keys()
            == _PATHS | pins | {"role", "before", "predecessor", "peer_receipt"}
            and spec["role"] in _ROLES
            and all(valid_nonempty_pin(spec[k]) for k in pins),
            "invalid standby rewrap scope",
        )
        self.spec = spec = deepcopy(spec)
        self.observe = observe
        self.role = spec["role"]
        _validate_before(spec)
        paths = {k: Path(spec[k]) for k in _PATHS}
        require(
            all(
                type(spec[k]) is str and p.is_absolute() and p.resolve(strict=True) == p
                for k, p in paths.items()
            )
            and len(set(paths.values())) == len(paths),
            "ambiguous standby rewrap paths",
        )
        for member in spec["before"].values():
            role_root = paths["root"] / member["node_id"]
            require(
                all(not p.is_relative_to(role_root) for p in paths.values()),
                "standby authority inside a live role",
            )
        require(
            not paths["observer_dir"].is_relative_to(paths["scratch"])
            and not paths["scratch"].is_relative_to(paths["observer_dir"]),
            "shared observer and scratch",
        )
        self.member = spec["before"][self.role]
        self.store = _mount(paths["root"] / self.member["node_id"], self.member)
        self.rings, _, fingerprints = _keys(spec)
        self.authority_fingerprints = (spec["observer_sha256"], *fingerprints)
        old = EnvelopeDependency.directory_receipt(
            spec["predecessor"], owner=OWNER, path=self.store
        )
        require(
            old.key_reference == self.rings["current"]["id"]
            and spec["predecessor"]["sha256"] == self.member["envelope"],
            "wrong standby predecessor",
        )
        # During the first rotation the peer may still use the shared
        # predecessor. On the second it must already reject the new local KEK.
        peer = spec["before"][_ROLES[self.role]]
        self.peer_store = _mount(paths["root"] / peer["node_id"], peer)
        dep = EnvelopeDependency.directory_receipt(
            spec["peer_receipt"], owner=OWNER, path=self.peer_store
        )
        self.peer_key = (
            "current" if dep.key_reference == old.key_reference else "counterpart"
        )
        require(
            spec["peer_receipt"]["sha256"] == peer["envelope"]
            and spec["peer_receipt"]["store_id"] != spec["predecessor"]["store_id"]
            and dep.key_reference == self.rings[self.peer_key]["id"],
            "wrong peer key dependency",
        )
        require(
            len(operations._json(self.describe())) + 8192 <= operations.MAX_CHECKPOINT,
            "standby rewrap exceeds checkpoint budget",
        )

    def describe(self):
        return dict(
            scope=f"hot_standby/{self.member['identity']['cluster_id']}/{self.role}/{self.member['node_id']}",
            dependencies=sorted(r["id"] for r in self.rings.values()),
            estimated=dict(files=1, journals=3, applied_lsn=self.member["lsn"]),
            prerequisites=[
                "one stopped metadata store and an unchanged serving peer",
                "matching table identity, remote_apply FIRST 1 and no promotion fence",
                "private encrypted scratch and independent role keys",
                "cold restart on the original timeline before completion",
            ],
        )

    @contextmanager
    def admit(self, ctx, data):
        with private_workspace(ctx, self.spec) as scratch:
            # Different operations may use different cursor directories.
            # Also serialize at the physical store. Only the native stopped
            # writer acquires a database writer lease.
            fd = os.open(self.store, os.O_DIRECTORY | os.O_RDONLY | os.O_NOFOLLOW)
            try:
                if ctx.phase != "retire":
                    fcntl.flock(fd, fcntl.LOCK_EX | fcntl.LOCK_NB)
                guard = _Admission(self, ctx, data, scratch)
                require(
                    os.path.samestat(self.store.lstat(), os.fstat(fd)),
                    "metadata store changed",
                )
                self._guard = guard
                try:
                    yield guard
                finally:
                    self._guard = None
            finally:
                os.close(fd)

    def _inspect(self, ctx, data):
        g = self._guard
        # Verify only the published envelope on the live peer. Never try
        # to take its store lease, open its WAL, or submit an admin mutation.
        peer = rotation.verification_command(
            self.spec["antfly"], self.peer_store, OWNER, self.spec[self.peer_key]
        )
        require(
            digest(_native(g.ctx, self.spec, g.scratch, *peer[1:]))
            == digest(self.spec["peer_receipt"]),
            "peer envelope no longer matches its enrolled wrapping key",
        )
        current = g.envelope == self.member["envelope"]
        expected = data.get("successor")
        require(
            (current and expected is None)
            or (
                not current
                and (
                    expected == g.envelope
                    or (
                        expected is None
                        and ctx.phase in ("execute", "cancel")
                        and ctx.dispatched()
                    )
                )
            ),
            "unexpected standby rewrap progress",
        )
        ring = "current" if current else "successor"
        command = rotation.verification_command(
            self.spec["antfly"], self.store, OWNER, self.spec[ring]
        )
        row = _native(g.ctx, self.spec, g.scratch, *command[1:])
        require(
            row["sha256"] == g.envelope, "standby envelope differs from native receipt"
        )
        if current:
            require(
                digest(row) == digest(self.spec["predecessor"]),
                "unrecognized standby predecessor",
            )
        else:
            EnvelopeDependency.directory_rotation(
                self.spec["predecessor"],
                row,
                owner=OWNER,
                path=self.store,
                predecessor=self.rings["current"]["id"],
                successor=self.rings["successor"]["id"],
            )
        for item in g.manifests:
            report = _native(
                g.ctx,
                self.spec,
                g.scratch,
                "storage",
                "verify-directory-manifest",
                item["path"],
                item["envelope"],
                OWNER,
                self.spec[ring],
                item["kind"],
                "0",
                "0",
            )
            validate_directory_control(report, item["kind"], item["sha256"], g.envelope)
        # The peer's KEK must fail even before changing the local envelope.
        for wrong in ("counterpart",) if current else ("current", "counterpart"):
            denial = rotation.verification_command(
                self.spec["antfly"], self.store, OWNER, self.spec[wrong]
            )
            _native_action(g.ctx, g, denial, deny=True)
        if not current:
            # Recover an interrupted native rename before acknowledging it.
            rotation.sync_directory(self.store)
            data.update(successor=g.envelope, files=1, batches=1)
        ctx.check()
        return current

    def validate(self, ctx, data):
        require(self._inspect(ctx, data), "standby predecessor required")
        return Step(data)

    prepare = validate

    def execute(self, ctx, data):
        if self._inspect(ctx, data):
            command = rotation.rewrap_command(
                self.spec["antfly"],
                self.store,
                OWNER,
                self.spec["current"],
                self.spec["successor"],
            )
            _native_action(ctx, self._guard, command)
            # Rebuild generation pins after the one expected atomic replace.
            self._guard.inventory(data)
            require(
                self._guard.envelope != self.member["envelope"],
                "standby rewrap made no progress",
            )
            data["successor"] = self._guard.envelope
            require(not self._inspect(ctx, data), "standby rewrap unfinished")
        return Step(data)

    def _verified(self, ctx, data):
        require(not self._inspect(ctx, data), "unfinished standby metadata rotation")
        return dict(
            files=1,
            role=self.role,
            node_id=self.member["node_id"],
            store_id=self.spec["predecessor"]["store_id"],
            original_authority_sha256=digest(self.spec["before"]),
            acknowledged_lsn=self.member["lsn"],
            policy_sha256=digest(self.spec["before"]["primary"]["policy"]),
            identity_sha256=digest(self.member["identity"]),
            replay_journals_sha256=data["journals"],
            envelope_sha256=data["successor"],
            requires_cold_rejoin=True,
            counterpart_rejected=True,
            peer_store_id=self.spec["peer_receipt"]["store_id"],
            independent_role_keys=True,
            peer_on_successor=self.peer_key == "counterpart",
            promotion_fence_held=False,
            timeline_id=self.member["identity"]["timeline_id"],
            epoch=self.member["identity"]["epoch"],
        )

    def verify(self, ctx, data):
        return Step(data, evidence=self._verified(ctx, data))

    def publish(self, ctx, data):
        proof = self._verified(ctx, data)
        require(
            proof == ctx.evidence["verify"], "standby publication differs from recovery"
        )
        return Step(data, evidence=proof)

    def retire(self, ctx, data):
        proof = ctx.evidence["publish"]
        require(
            proof == ctx.evidence["verify"]
            and proof["requires_cold_rejoin"] is True
            and proof["original_authority_sha256"] == digest(self.spec["before"])
            and proof["envelope_sha256"] == data["successor"]
            and proof["replay_journals_sha256"] == data["journals"]
            and self._guard.rejoined,
            "standby rejoin lacks verified rotation",
        )
        return Step(
            data,
            evidence=dict(
                proof,
                requires_cold_rejoin=False,
                rejoin_sha256=self._guard.rejoined,
                keys_destroyed=False,
                requires_fleet_reconciliation=True,
                **self._guard.residual,
            ),
        )

    def cancel(self, ctx, data):
        current = self._inspect(ctx, data)
        return Step(
            data,
            evidence=dict(
                files=int(not current),
                retain_all_keyrings=True,
                requires_cold_rejoin=True,
                keys_destroyed=False,
                **self._guard.residual,
            ),
        )
