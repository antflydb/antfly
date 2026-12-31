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

"""Restore one portable table *before* the first hot-standby seed.

Only the operator can enroll a dedicated, initially unreplicated standalone
process on its protected volume. A setup process has no HA fence endpoint.
It may submit exactly one immutable native job. A replacement may reconcile
that job, but cannot initiate a second restore. After publication the operator
cold-opens the same stores as the scoped primary and verifies the workload.
Only this unfenced, unseeded primary can complete the operation.

This adapter has no authority to launch processes, remove HA state, create
slots, release fences, change acknowledgements, or retire source keys.
"""

import os
import time
from contextlib import closing
from copy import deepcopy
from pathlib import Path
from urllib.parse import quote, urlsplit

from . import operation_control, operation_replica as staged
from .authority import digest_pinned, pin_executable, pin_file
from .envelope_rotation import read_ring, verification_command
from .evidence import canonical_json_sha256 as digest, remaining_seconds
from .generations import current_generations
from .key_dependency import EnvelopeDependency, valid_name, valid_nonempty_pin
from .native import native_report
from .operation_observer import Observer, SAMPLE_NS
from .operation_standby_rewrap import _launch, _policy, _scope, _unfenced
from .operation_voter import _id, _root
from .operations import Step, require
from .replica_directories import (
    STANDALONE_METADATA_OWNER,
    transaction_sessions,
    workflow_owner,
)
from .standby_inventory import _identifier

_OBSERVER = Observer(
    b"antfly/maintenance/standby-preseed-restore/v1/",
    max_response_bytes=256 << 10,
    memory_divisor=16,
)
_DB = "/db/v1"
_IDENTITY = ("cluster_id", "timeline_id", "epoch")


def _option(args, flag, *, optional=False):
    values = [i for i, arg in enumerate(args) if arg.split("=", 1)[0] == flag]
    if optional and not values:
        return None
    (i,) = values
    require(i + 1 < len(args) and args[i] == flag, "ambiguous standalone launch")
    return args[i + 1]


def _origin(origin):
    url = urlsplit(staged._url(origin))
    require(
        url.port and url.hostname in ("127.0.0.1", "::1", "localhost") and not url.path,
        "pre-seed restore requires the local standalone endpoint",
    )
    return url


def _process(cluster, primary):
    """No role change, standby or previous activation during initialization."""
    node, peer = cluster.primary, cluster.standby
    proc = node.proc
    require(
        node.role == "primary"
        and proc
        and proc.poll() is None
        and _id(proc.pid)
        and peer.role == "standby"
        and peer.proc is None
        and peer.node_id != node.node_id
        and node.node_root == cluster.root / node.node_id
        and peer.node_root == cluster.root / peer.node_id
        and not os.path.lexists(peer.node_root)
        and not os.path.lexists(cluster.root / "standby-staging")
        and peer.slot_name == node.sync_standby_name
        and peer.upstream_url == node.url
        and all(getattr(peer, k) == getattr(node, k) for k in _IDENTITY)
        and node.ha_root == node.node_root / "standby"
        and not any(
            os.path.lexists(node.node_root / name)
            for name in ("ha", "standby-generations", "standby-staging")
        ),
        "expected the original unseeded primary",
    )
    for name in (node.node_id, peer.node_id, peer.slot_name):
        _identifier(name)
    args = list(map(str, proc.args))
    endpoint = _origin(node.url)
    require(
        args[1] == "standalone"
        and Path(args[0]).resolve(strict=True) == Path(node.binary).resolve(strict=True)
        and _option(args, "--host") == endpoint.hostname
        and _option(args, "--port") == str(endpoint.port)
        and _option(args, "--data-dir") == str(node.node_root)
        and _option(args, "--replica-root-dir") == str(node.node_root / "replicas")
        and _option(args, "--replica-catalog-path")
        == str(node.node_root / "catalog.txt"),
        "wrong standalone owner",
    )
    if primary:
        _launch(node, "primary", peer.slot_name, node.url, {})
    else:
        require(
            node.shard_id is None
            and node.table_id is None
            and not os.path.lexists(node.ha_root)
            and not any(a.startswith(("--ha-", "--hot-standby-")) for a in args),
            "HA must remain inactive throughout standalone restore",
        )
    return proc


def _directory(binary, root, owner, ring, deadline, pins, material, memory_bytes):
    """Read only a private, single-key ring. Do not return key material."""
    _scope(root)
    path = Path(ring)
    require(path.resolve(strict=True) == path, "wrong keyring mount")
    policy, keys = read_ring(path, pins)
    key = keys[policy["id"]]
    require(
        key not in material and policy["id"] not in material.values(),
        "reused wrapping key",
    )
    material[key] = policy["id"]
    envelope = pin_file(root / "directory.key")
    require(
        len(envelope) == 1 and envelope[0][1][0] == _scope(root)[0],
        "expected a local standalone envelope",
    )
    pins.update(envelope)
    report = native_report(
        verification_command(binary, root, owner, path),
        remaining_seconds(deadline),
        deadline=deadline,
        memory_bytes=memory_bytes,
    )
    dependency = EnvelopeDependency.directory_receipt(report, owner=owner, path=root)
    require(
        dependency.key_reference == policy["id"]
        and report["required_wal_cipher"] == "aes256-gcm"
        and digest_pinned(envelope, deadline=deadline) == report["sha256"],
        "wrong pre-seed directory enrollment",
    )
    return dict(
        root=_scope(root),
        store=report["store_id"],
        sha256=report["sha256"],
        dependency=digest(report["key_dependency"]),
        policy=policy,
    )


def _enrollment(
    cluster,
    mount,
    rings,
    archive_keyring,
    *,
    primary,
    deadline,
    memory_bytes,
    prior=None,
):
    """Authenticate the stores and retain only identities and commitments."""
    node = cluster.primary
    proc = _process(cluster, primary)
    root = node.node_root
    replicas = root / "replicas"
    checkpoint = pin_file(replicas / "root_identity.checkpoint")
    require(len(checkpoint) == 1, "indirect standalone root identity")
    identity = _root(replicas)
    binary = pin_executable(node.binary)
    pins = dict((*binary, *checkpoint))
    metadata_ring, workflow_ring = rings
    require(
        mount.is_mount()
        and root.is_relative_to(mount)
        and root != mount
        and _scope(mount)[0]
        == _scope(cluster.root)[0]
        == _scope(root)[0]
        == _scope(replicas)[0]
        == identity["device"]
        and (node.metadata_keyring is None or node.metadata_keyring == metadata_ring),
        "unexpected primary volume or metadata keyring",
    )
    config = _option(list(map(str, proc.args)), "--config", optional=True)
    config_digest = None
    if config is not None:
        require(Path(config).is_absolute(), "ambiguous primary configuration")
        locations = pin_file(config)
        pins.update(locations)
        config_digest = digest_pinned(locations, deadline=deadline)
    material = {}
    metadata = _directory(
        binary[-1][0],
        root / "metadata/local-state/metadata-apply-store",
        STANDALONE_METADATA_OWNER,
        metadata_ring,
        deadline,
        pins,
        material,
        memory_bytes,
    )
    workflow = _directory(
        binary[-1][0],
        replicas / "api-restore-jobs",
        workflow_owner(transaction_sessions(identity["root_id"]).owner, "restore"),
        workflow_ring,
        deadline,
        pins,
        material,
        memory_bytes,
    )
    require(
        metadata["store"] != workflow["store"]
        and metadata["root"][0] == workflow["root"][0] == identity["device"],
        "changed standalone stores",
    )
    if archive_keyring is not None:
        # Authenticate the source ring only up to native admission. Neither
        # setup restart nor cold HA recovery depends on a mounted backup key.
        archive, keys = read_ring(Path(archive_keyring), pins, historical=True)
        require(
            material.keys().isdisjoint(keys.values())
            and set(material.values()).isdisjoint(keys),
            "archive key also protects a live store",
        )
        archive_sha256 = archive["sha256"]
    else:
        archive_sha256 = prior["archive_keyring_sha256"]
    require(
        current_generations(pins.items())
        and identity == _root(replicas)
        and proc is _process(cluster, primary),
        "unstable primary enrollment",
    )
    return dict(
        backend="hot_standby",
        owners=[node.url],
        **{k: getattr(node, k) for k in _IDENTITY},
        node=node.node_id,
        peer=cluster.standby.node_id,
        slot=cluster.standby.slot_name,
        setup_pid=proc.pid if prior is None else prior["setup_pid"],
        roots_sha256=digest([_scope(mount), _scope(root), identity]),
        launch_sha256=digest([str(binary[-1][0]), list(binary[-1][1]), config_digest]),
        envelopes_sha256=digest([metadata, workflow]),
        archive_keyring_sha256=archive_sha256,
    )


def _workload(observed, max_rows):
    """Commit actual row results and the keys independently read from the index."""
    operation_control.check()
    require(
        type(observed) is dict
        and observed.keys() == {"index", "rows", "matched"}
        and valid_name(observed["index"])
        and type(observed["rows"]) is dict
        and 0 < len(observed["rows"]) <= max_rows
        and all(valid_name(k) and type(v) is dict for k, v in observed["rows"].items())
        and observed["matched"] == sorted(observed["rows"]),
        "missing or inconsistent point and index recovery reads",
    )
    commitment = digest(observed)
    operation_control.check()
    return commitment


def standby_restore_destination(cluster, mount, rings, archive_keyring, expected):
    """Enroll after the native cancellation preflight and before staging."""
    # Setup can run before an observer exists. Cover both native reads and
    # the final workload commitment with one interruptible, read-only turn.
    parent = operation_control.current()
    deadline = time.monotonic() + SAMPLE_NS / 1e9
    limits = dict(
        max_rows=parent.max_rows if parent else 256,
        max_bytes=parent.max_bytes if parent else operation_control.MAX_BYTES,
        memory_bytes=4 << 20,
        concurrency=1,
    )
    if parent:
        deadline = parent.limit("deadline", deadline)
    with operation_control.admitted(
        deadline, limits, disposable_readers=True
    ) as budget:
        dest = _enrollment(
            cluster,
            mount,
            rings,
            archive_keyring,
            primary=False,
            deadline=budget.deadline,
            memory_bytes=budget.memory_bytes,
        )
        budget.check()
        return dict(
            dest,
            workload_sha256=_workload(expected, budget.max_rows),
            probe_count=len(expected["rows"]),
        )


def _journals(node):
    # A fresh role can have an empty or not-yet-created journal. Never
    # allow the fence, log, or slot catalog to come from another mount.
    device = _scope(node.node_root)[0]
    scopes = {}
    for directory in (".", "primary.wal", "fence.wal", "slots"):
        path = node.ha_root / directory
        if directory == "." or os.path.lexists(path):
            scopes[directory] = _scope(path)
            require(scopes[directory][0] == device, "foreign primary journal")
    return scopes


def _role(node, deadline):
    """Require a scoped, unfenced primary with no slot or prior replication."""

    def read(route):
        reply = node.admin_get(
            route, request_timeout_s=operation_control.request_timeout(3, deadline)
        )
        operation_control.check()
        return reply

    _unfenced(None, read("/fence/current"))
    status = read("/primary/status")
    snapshot = status["snapshot"]
    identity = {k: getattr(node, k) for k in (*_IDENTITY, "shard_id", "table_id")}
    require(
        type(status["schema_version"]) is int
        and status["schema_version"] == 1
        and snapshot["role"] == "primary"
        and snapshot["node_id"] == node.node_id
        and all(map(_id, identity.values()))
        and digest(snapshot["identity"]) == digest(identity)
        and snapshot["slots"] == [],
        "expected unseeded scoped primary",
    )
    _unfenced(None, read("/fence/current"))
    return identity


def _table_report(session, url, spec, limits, deadline, *, absent=False):
    path = url + "/tables/" + quote(spec["table"], safe="")
    with closing(
        session.get(
            path,
            timeout=operation_control.request_timeout(2, deadline),
            allow_redirects=False,
            stream=True,
        )
    ) as response:
        operation_control.check()
        if absent:
            require(response.status_code == 404, "target table not absent")
            return None
        require(response.status_code == 200, "restored table unavailable")
        return staged.read_report(response, limits, deadline)


def _placement(cluster, table, response, deadline):
    """Use the restored public ID. There is no unscoped inspection seed."""
    node = cluster.primary
    (key,) = response["shards"]
    table_id, group = int(response["table_id"]), int(key)
    require(
        _id(table_id)
        and _id(group)
        and str(table_id) == response["table_id"]
        and str(group) == key
        and response["name"] == table,
        "unexpected public table",
    )
    path = node.node_root / "replicas" / f"group-{group}" / "table-db"
    directory = _scope(path)
    require(directory[0] == _scope(node.node_root)[0], "table outside enrolled volume")
    operation_control.request_timeout(deadline=deadline)
    return dict(
        table_id=table_id,
        shard_id=group,
        placement_sha256=digest([table_id, group, directory, response["shards"]]),
    )


def _capture(cluster, session, mount, rings, probe, plan, challenge):
    spec = plan["spec"]
    node = cluster.primary
    dest = spec["destination"]
    phase = challenge["phase"]
    primary = phase == "retire"
    deadline = challenge["deadline"] / 1e9
    proc = _process(cluster, primary)
    binary = pin_executable(node.binary)
    require(
        plan["backend"] == "hot_standby"
        and Path(spec["antfly"]) == binary[-1][0]
        and dest["owners"] == [node.url],
        "changed primary endpoint or executable",
    )
    if not primary:
        repository = Path(spec["repository"])
        require(
            repository != mount
            and repository.is_relative_to(mount)
            and _scope(repository)[0] == _scope(mount)[0]
            and not repository.is_relative_to(cluster.root)
            and not cluster.root.is_relative_to(repository),
            "expected staging on isolated protected storage",
        )
    journals = _journals(node) if primary else None
    identity = _role(node, deadline) if primary else None
    observed = _enrollment(
        cluster,
        mount,
        rings,
        spec["archive_keyring"] if not primary and not challenge["job_id"] else None,
        primary=primary,
        deadline=deadline,
        memory_bytes=plan["limits"]["memory_bytes"],
        prior=dest,
    )
    require(
        digest(observed)
        == digest(
            {
                k: v
                for k, v in dest.items()
                if k not in ("workload_sha256", "probe_count")
            }
        ),
        "standalone owner, activation or storage changed",
    )
    owner = job = cursor = ready = None
    url = node.url + _DB
    if phase in ("publish", "retire"):
        owner, job, cursor = staged.live_table_job([url], session, plan, challenge)
    if job is None and cursor is None:
        # Require absence before staging and again at admission. A lost
        # reply is reconciled by job identity before looking for a table.
        _table_report(session, url, spec, plan["limits"], deadline, absent=True)
    if job and job["phase"] == "succeeded" and challenge["job_id"]:
        report = _table_report(session, url, spec, plan["limits"], deadline)
        placement = _placement(cluster, spec["table"], report, deadline)
        # The approved operator performs actual point reads and index probes
        # here. Only their expected digest travels in the control protocol.
        operation_control.request_timeout(deadline=deadline)
        workload = probe(node, deadline)
        require(
            _workload(workload, plan["limits"]["max_rows"]) == dest["workload_sha256"]
            and len(workload["rows"]) == dest["probe_count"],
            "recovery probe failed",
        )
        require(
            placement
            == _placement(
                cluster,
                spec["table"],
                _table_report(session, url, spec, plan["limits"], deadline),
                deadline,
            ),
            "table changed during verification",
        )
        require(
            observed
            == _enrollment(
                cluster,
                mount,
                rings,
                None,
                primary=primary,
                deadline=deadline,
                memory_bytes=plan["limits"]["memory_bytes"],
                prior=dest,
            ),
            "enrollment changed during recovery verification",
        )
        ready = dict(
            **placement,
            processes={"primary": proc.pid},
            reports_sha256=digest([placement, dest["workload_sha256"], identity]),
            envelopes_sha256=observed["envelopes_sha256"],
            workload_sha256=dest["workload_sha256"],
        )
    require(
        proc is _process(cluster, primary)
        and current_generations(binary)
        and (
            not primary
            or (identity == _role(node, deadline) and journals == _journals(node))
        ),
        "role or process changed during observation",
    )
    return dict(
        destination_sha256=digest(dest),
        catalog=dict(pid=proc.pid, primary=identity),
        owner=owner,
        job=job,
        cursor=cursor,
        ready=ready,
    )


def serve_standby_restore_observer(
    cluster, session, mount, rings, probe, plan, *, observation_error=None
):
    """Observe the original operator's process handles and fresh status reads."""
    approved = deepcopy(plan)
    rings = tuple(rings)

    def capture(challenge):
        return _capture(cluster, session, mount, rings, probe, approved, challenge)

    return _OBSERVER.serve(approved, capture, observation_error=observation_error)


class StandbyRestoreAdapter(staged.StagedTableRestoreAdapter):
    """No elections or fabricated quorum. The owner is one isolated process."""

    backends = ("hot_standby",)
    observer = _OBSERVER

    def __init__(self, plan, *, observe=None):
        super().__init__(plan, observe=observe)
        require(
            self.dest["probe_count"] <= plan["limits"]["max_rows"],
            "recovery reads exceed row budget",
        )

    def _validate_destination(self):
        dest = self.dest
        pins = (
            "roots_sha256",
            "launch_sha256",
            "envelopes_sha256",
            "archive_keyring_sha256",
            "workload_sha256",
        )
        require(
            type(dest) is dict
            and dest.keys()
            == {
                "backend",
                "owners",
                *_IDENTITY,
                "node",
                "peer",
                "slot",
                "setup_pid",
                "probe_count",
                *pins,
            }
            and dest["backend"] == "hot_standby"
            and self.spec["shards"] == 1
            and self.spec["table"] not in (".", "..")
            and "/" not in self.spec["table"]
            and all(_id(dest[k]) for k in (*_IDENTITY, "setup_pid", "probe_count"))
            and all(valid_nonempty_pin(dest[k]) for k in pins)
            and type(dest["owners"]) is list
            and len(dest["owners"]) == 1
            and dest["node"] != dest["peer"],
            "invalid pre-seed enrollment",
        )
        for name in ("node", "peer", "slot"):
            _identifier(dest[name])
        _origin(dest["owners"][0])

    def describe(self):
        return dict(
            scope="pre-seed-table:" + digest([self.dest, self.spec["table"]]),
            dependencies=[
                "archive:" + self.spec["archive_sha256"],
                "archive-keyring:" + self.dest["archive_keyring_sha256"],
                "standalone-stores:" + self.dest["envelopes_sha256"],
                "pre-seed-primary:" + digest(self.dest),
            ],
            estimated={
                "bytes": self.spec["archive_size"],
                "shards": 1,
                "rows": self.dest["probe_count"],
            },
            prerequisites=[
                "one standalone setup process on isolated protected storage",
                "independent metadata, restore workflow and archive keys",
                "cold primary restart before seeding with matching row and index probes",
            ],
        )

    def _check_authority(self, ctx, data, row):
        cut = row["catalog"]
        pid = cut["pid"]
        require(
            set(cut) == {"pid", "primary"} and _id(pid),
            "missing pre-seed process",
        )
        job, ready = row["job"], row["ready"]
        if ctx.phase in ("publish", "retire"):
            require(type(row["owner"]) is int and row["owner"] == 1, "wrong primary")
        else:
            require(
                job is None and ready is None and row["owner"] is None,
                "premature job or placement",
            )
        if ready is not None:
            require(
                job is not None
                and job["phase"] == "succeeded"
                and ready["processes"] == {"primary": pid},
                "wrong serving process",
            )
        if ctx.phase == "retire":
            proof = ctx.evidence["publish"]
            expected = dict(
                **{k: self.dest[k] for k in _IDENTITY},
                table_id=proof["table_id"],
                shard_id=proof["shard_id"],
            )
            require(
                digest(cut["primary"]) == digest(expected)
                and pid not in (data["processes"]["primary"], self.dest["setup_pid"]),
                "reopen the restored table as the original scoped primary",
            )
            return
        require(cut["primary"] is None, "cannot publish to an active HA primary")
        if (
            ctx.phase == "publish"
            and job
            and job["phase"] == "running"
            and "job_id" in data
            and pid != data["catalog"]["pid"]
        ):
            # A replacement may observe an already completed job. An active
            # worker, however, must have acquired a fresh native attempt.
            require(job["attempt_id"] > data["attempt_id"], "stale native attempt")
        if pid != self.dest["setup_pid"]:
            # Recovery of a lost POST needs the *same* observed native job.
            # A replacement may search older pages but may never submit.
            require(
                ctx.phase == "publish" and (job or row["cursor"] is not None),
                "cannot initiate restore on a replacement process",
            )

    def _can_submit(self, row):
        return row["owner"] == 1 and row["catalog"]["pid"] == self.dest["setup_pid"]

    def _ready(self, ready):
        require(
            type(ready) is dict
            and _id(ready["table_id"])
            and _id(ready["shard_id"])
            and valid_nonempty_pin(ready["placement_sha256"])
            and valid_nonempty_pin(ready["reports_sha256"])
            and ready["envelopes_sha256"] == self.dest["envelopes_sha256"]
            and ready["workload_sha256"] == self.dest["workload_sha256"],
            "wrong primary placement, envelope or recovery reads",
        )
        return digest(
            [self.dest, ready["table_id"], ready["shard_id"], ready["placement_sha256"]]
        )

    def _placement_details(self, ready):
        return dict(
            table_id=ready["table_id"],
            shard_id=ready["shard_id"],
            workload_sha256=ready["workload_sha256"],
        )

    def retire(self, ctx, data):
        job = self.seen["job"]
        self._job(job, data)
        ready = self.seen["ready"]
        proof = ctx.evidence["publish"]
        require(
            digest(job) == proof["job_sha256"]
            and self._ready(ready) == proof["placement_sha256"],
            "wrong reopened restore job or table",
        )
        return Step(
            dict(data, catalog=self.seen["catalog"]),
            evidence=dict(
                cold_recovery=True,
                source_retired=False,
                job_id=data["job_id"],
                placement_sha256=proof["placement_sha256"],
                reports_sha256=ready["reports_sha256"],
                envelopes_sha256=ready["envelopes_sha256"],
                primary_sha256=digest(self.seen["catalog"]["primary"]),
                acknowledgement_sha256=digest(_policy(self.dest["slot"])),
                **self._placement_details(ready),
            ),
        )
