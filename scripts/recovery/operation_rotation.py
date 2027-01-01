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

"""Rotate one enrolled managed primary and its field key on a live follower.

Build spec.target with rotation_target() on the enrolled operator, then add
observer_dir, observer_secret and observer_sha256. Run serve_rotation_observer
against those same process handles while the CLI advances the plan. Both
supported deployments use a dedicated Raft cohort for this storage family.
The operator's local admin endpoint and the CLI's ANTFLY_* credentials must
belong to the intended data store. Credentials never enter the mailbox.

Only publication can request native work. After selection, stop that voter,
supply its stopped inventory and successor-only config to the observer and
advance once before restarting it. The following turn checks that exact cold
mount under a fresh reporter observation. Retained generations and captures
still require independent retirement clearance.
"""

import base64
import hashlib
import http.client
import json
import os
import re
import secrets
import time
from contextlib import contextmanager
from pathlib import Path
from urllib.parse import urlsplit

from . import managed_generations, operation_control, operation_voter as voter
from .authority import digest_pinned, pin_executable, pin_file, read_bytes
from .envelope_rotation import read_ring
from .evidence import canonical_json_sha256 as digest, remaining_seconds, unique_fields
from .generations import current_generations
from .key_dependency import (
    PHYSICAL_FORMAT,
    RAFT_CAPTURE_FILES,
    require_descriptors,
    valid_name,
    valid_nonempty_pin,
)
from .native import native_report
from .operation_observer import SAMPLE_NS, Observer, plan_digest
from .operation_replica import _roots, _submitter, _url
from .operations import ObservationUnavailable, Step, require
from .replica_roster import voter_set_fingerprint
from .retained_bindings import RAFT_DIRECTORY_SCANS
from .retained_dependencies import retained_dependencies

_ORDER = ("installed", "rotation_authorized", "rotation_committed", "rotation_selected")
_REQUEST = ("store_id", "sequence", "file_key_id", "field_key_id")
_CUT = ("cut_term", "cut_index", "manifest_sha256")
_LIMIT = 16 * 1024
_OBSERVER = Observer(
    b"antfly/maintenance/managed-rotation/v1/", max_response_bytes=_LIMIT
)


def _hex(value, length, *, empty=False):
    if type(value) is str:
        raw = value.encode()
    else:
        require(
            type(value) is list
            and all(type(n) is int and 0 <= n <= 255 for n in value),
            "invalid rotation identity",
        )
        raw = bytes(value)
    require(len(raw) == length and (empty or any(raw)), "wrong rotation identity")
    return raw.hex()


def _origin(url):
    # The enrolled operator invokes this through a local listener. Remote
    # transport remains the responsibility of the approved PQ admin proxy.
    endpoint = urlsplit(_url(url))
    require(
        endpoint.scheme == "http"
        and endpoint.hostname in ("127.0.0.1", "::1")
        and endpoint.port
        and url == "http://" + endpoint.netloc,
        "expected an explicit loopback admin endpoint",
    )
    return endpoint


def _post(target, payload, deadline, *, auth=None, before_send=None):
    endpoint = _origin(target["origin"])
    if auth is None:
        _submitter()
        if token := os.environ.get("ANTFLY_TOKEN"):
            header = "Bearer " + token
        else:
            auth = (os.environ["ANTFLY_USERNAME"], os.environ["ANTFLY_PASSWORD"])
    if auth is not None:
        user, password = auth
        require(user and password and ":" not in user, "invalid rotation identity")
        header = "Basic " + base64.b64encode(f"{user}:{password}".encode()).decode()
    body = json.dumps(payload).encode()
    require(len(body) <= _LIMIT, "rotation request too large")

    def remaining():
        return operation_control.request_timeout(deadline=deadline)

    connection = http.client.HTTPConnection(
        endpoint.hostname, endpoint.port, timeout=remaining()
    )
    try:
        # Direct origin only. No redirects, proxy environment, or implicit retries.
        # A stop or expired observer during connect must prevent a POST
        # even if its dispatch intent was already journaled.
        connection.connect()
        transport = connection.sock
        if before_send is not None:
            before_send()
        transport.settimeout(remaining())
        connection.request(
            "POST",
            f"/admin/v1/raft/groups/{target['group']}/replica-rotation",
            body,
            {"Content-Type": "application/json", "Authorization": header},
        )
        transport.settimeout(remaining())
        with connection.getresponse() as response:
            require(response.status in (200, 202), "managed rotation unavailable")
            data = bytearray()
            # A Connection: close response detaches the socket from the
            # connection while its reader still holds the transport open.
            while not response.isclosed() and len(data) <= _LIMIT:
                transport.settimeout(remaining())
                chunk = response.read1(_LIMIT + 1 - len(data))
                if not chunk:
                    break
                data.extend(chunk)
            remaining()
            require(len(data) <= _LIMIT, "oversized rotation response")
            return json.loads(data, object_pairs_hook=unique_fields)
    finally:
        connection.close()


def _request(target, deadline, *, inspect=True, auth=None, before_send=None):
    nonce = secrets.token_bytes(32)
    payload = dict(
        **{name: target[name] for name in _REQUEST},
        inspect_only=inspect,
        nonce=list(nonce),
    )
    if "binding" in target:
        payload["expected_binding"] = list(bytes.fromhex(target["binding"]))
    require(
        inspect or ("expected_binding" in payload and callable(before_send)),
        "unbound publication",
    )
    status = _post(target, payload, deadline, auth=auth, before_send=before_send)
    file_id = _hex(status["file_id"], 16)
    phase = status["phase"]
    require(phase in _ORDER and file_id == target.get("file_id", file_id), "wrong file")
    if not inspect:
        require(phase != "installed", "native rotation was not admitted")
        return
    proof = status["rotation"]
    binding = _hex(proof["binding"], 32)
    term, index = proof["cut_term"], proof["cut_index"]
    manifest = _hex(proof["manifest_sha256"], 32, empty=True)
    require(
        _hex(proof["nonce"], 32) == nonce.hex()
        and binding == target.get("binding", binding)
        and _hex(proof["cohort"], 32) == target["cohort"]
        and voter._id(proof["reporter"])
        and type(term) is type(index) is int
        and (
            (term == index == 0 and manifest == "0" * 64)
            if phase == "installed"
            else (voter._id(term) and voter._id(index) and valid_nonempty_pin(manifest))
        ),
        "stale or inconsistent managed rotation status",
    )
    return dict(
        binding=binding,
        file_id=file_id,
        phase=phase,
        reporter=proof["reporter"],
        cut_term=term,
        cut_index=index,
        manifest_sha256=manifest,
    )


def _config(process):
    command = list(process.args)
    require(command.count("--config") == 1, "ambiguous managed voter configuration")
    return Path(command[command.index("--config") + 1])


def _keys(config, target, *, restricted):
    """Match the mounted successor material across staging and cold recovery."""
    pins = dict(pin_file(config))
    storage = json.loads(
        read_bytes(tuple(pins.items()), limit=1024 * 1024),
        object_pairs_hook=unique_fields,
    )["storage"]["local"]
    filename = target["policy"] + ".json"
    paths = (
        Path(storage["primary_keyring_dir"]) / filename,
        Path(storage["managed_field_keyring"]),
        Path(storage["snapshot_keyring_dir"]) / filename,
    )
    material = set()
    selected = []
    for path, name in zip(paths, ("file_key_id", "field_key_id", None), strict=True):
        ring, keys = read_ring(path, pins, historical=not restricted or name is None)
        wanted = target[name] if name else ring["id"]
        require(
            wanted in keys
            and not material.intersection(keys.values())
            and (restricted or name is None or wanted != ring["id"]),
            "missing or reused managed successor",
        )
        material.update(keys.values())
        selected.append(hashlib.sha256(keys[wanted]).hexdigest())
    require(current_generations(pins.items()), "managed keys changed")
    return (
        digest(selected),
        digest([str(config.resolve()), list(pins.values())]),
        paths,
        pins,
    )


def _replica(cluster, target):
    node = target["store_id"]
    return (
        cluster._data_volume(node)
        / f"data-{node}-replicas"
        / f"group-{target['group']}"
        / f"node-{node}"
    ).resolve(strict=True)


def _selector(replica, deadline):
    path = replica / managed_generations.CURRENT_SELECTOR
    if not os.path.lexists(path):
        return None
    return digest_pinned(pin_file(path), deadline=deadline)


def rotation_target(
    cluster,
    route,
    *,
    store_id,
    sequence,
    file_key_id,
    field_key_id,
    deadline,
    auth=None,
):
    """Freeze a fresh, unoccupied reservation on the enrolled target root."""
    roots = _roots(cluster)
    voters = sorted(map(int, roots))
    require(
        sorted((int(r["node_id"]), int(r["store_id"])) for r in route["replicas"])
        == [(n, n) for n in voters]
        and store_id in voters,
        "expected a dedicated managed cohort over the enrolled roots",
    )
    for replica in route["replicas"]:
        identity = roots[str(replica["store_id"])]["root_id"]
        require(
            int(replica["root_incarnation"])
            == int.from_bytes(bytes.fromhex(identity), "little"),
            "mismatched managed enrollment",
        )
    slot = list(cluster.data_node_ids).index(store_id)
    target = dict(
        store_id=store_id,
        sequence=sequence,
        file_key_id=file_key_id,
        field_key_id=field_key_id,
        origin=cluster.data_api_urls[slot].removesuffix("/db/v1"),
        group=int(route["range"]["group_id"]),
        cohort=_hex(route["cohort_digest"], 32),
        policy=_hex(route["primary_policy"], 16),
        incarnation=bytes.fromhex(
            _hex(route["range"]["metadata_incarnation"], 32)
        ).decode("ascii"),
        roots_sha256=digest(roots),
        voters=voters,
    )
    keys, _, _, _ = _keys(_config(cluster.data_procs[slot]), target, restricted=False)
    status = _request(target, deadline, auth=auth)
    require(status["phase"] == "installed", "sequence already reserved")
    return dict(
        target,
        binding=status["binding"],
        file_id=status["file_id"],
        keys_sha256=keys,
        previous=_selector(_replica(cluster, target), deadline),
    )


def _stopped(binary, replica, inventory, rings, target, limits, deadline):
    """Re-authenticate the actual selected tree using only the replacement."""
    group, node, sequence = (target[k] for k in ("group", "store_id", "sequence"))
    cohort, file_id = target["cohort"], target["file_id"]
    disk, field, transfer = rings
    records = {item["ref"]: item for item in inventory}
    require(len(records) == len(inventory), "duplicate stopped inventory")
    selection, capture, physical = (
        records[k] for k in ("selection", "capture", "physical")
    )
    selector = replica / managed_generations.CURRENT_SELECTOR
    archive = replica / "cohort-rotation-input" / f"capture-{sequence}"
    tree = Path(physical["path"])
    descriptor = physical["descriptor"]
    expected = managed_generations._selection_target(tree, descriptor)
    cut = expected.cut
    require(
        expected.voter == replica
        and tree.resolve(strict=True) == tree
        and expected.cohort == cohort
        and expected.file_id == file_id
        and cut.rotation_sequence == sequence
        and descriptor["base_cut"]["donor"] == node
        and selector == Path(selection["path"])
        and archive == Path(capture["path"])
        and archive.resolve(strict=True) == archive
        and descriptor["scope"] == capture["scope"]
        and selection["format"] == managed_generations.SELECTOR
        and capture["format"] == managed_generations.CAPTURE
        and physical["format"] == PHYSICAL_FORMAT,
        "foreign managed rotation inventory",
    )
    binary_pin = pin_executable(binary)
    observed = [
        *binary_pin,
        *pin_file(selector),
        *managed_generations.physical_generations(tree),
    ]
    for name in RAFT_CAPTURE_FILES:
        observed.extend(pin_file(archive / name))
    require(
        len(observed) * 1024 <= limits["memory_bytes"]
        and sum(g[2] for _, g in observed[len(binary_pin) :]) <= limits["max_bytes"],
        "managed recovery exceeds budget",
    )
    for path in (archive, tree):
        require(
            digest_pinned(pin_file(path / "cohort.manifest"), deadline=deadline)
            == cut.manifest_sha256,
            "rotation manifest changed",
        )

    def verify(item, *args, body=None):
        report = native_report(
            [
                binary_pin[-1][0],
                "storage",
                "verify-" + item["format"].replace("_", "-"),
                item["path"],
                *map(str, args),
                "--max-input-bytes",
                str(limits["max_bytes"]),
            ],
            remaining_seconds(deadline),
            deadline=deadline,
            request=None if body is None else json.dumps(body).encode(),
            memory_bytes=limits["memory_bytes"],
        )
        require(
            report["format"] == item["format"]
            and report["sha256"] == item["sha256"]
            and valid_nonempty_pin(report["sha256"]),
            "stopped artifact differs from inventory",
        )
        return report

    selected = verify(selection, disk, group, selection["enrollment"], cohort, file_id)
    require(
        selected["phase"] == "selected"
        and managed_generations.selector_cut(selected, required=True) == cut
        and selected["selection"]["wrapping_key_id"] == target["file_key_id"],
        "selector does not authenticate the selected cut",
    )
    verify(
        capture,
        transfer,
        group,
        cut.term,
        cut.index,
        node,
        cohort,
        capture["scope"],
        sequence,
    )
    restored = verify(
        physical,
        disk,
        field,
        transfer,
        *RAFT_DIRECTORY_SCANS.values(),
        body=descriptor,
    )
    require(restored["descriptor"] == descriptor, "wrong physical generation")
    row = {
        name: restored[name]
        for name in ("format", "descriptor", "files", "wrappers", *RAFT_DIRECTORY_SCANS)
    }
    require_descriptors(row)
    retained_dependencies(row, True)
    for item in restored["wrappers"]:
        role = item["role"]
        if role not in ("projection", "primary", "manifest", "cohort_manifest"):
            expected_id = target[
                "field_key_id" if role == "primary_field" else "file_key_id"
            ]
            require(item["wrapping_key_id"] == expected_id, "wrong successor wrapper")
    require(current_generations(observed), "stopped artifact changed")
    return dict(
        cut_term=cut.term,
        cut_index=cut.index,
        manifest_sha256=cut.manifest_sha256,
        selector=selected["sha256"],
        capture=capture["sha256"],
        generation=physical["sha256"],
    )


def _members(cluster, target, offline, roots, deadline):
    """Read the enrolled cohort's Raft status even on QuePaxa catalog hosts."""
    owner = cluster.metadata_work_owner_once(
        request_timeout_s=operation_control.request_timeout(1, deadline)
    )
    require(owner is not None, "no catalog owner")
    response = cluster.metadata_snapshot_response(
        owner, request_timeout_s=operation_control.request_timeout(3, deadline)
    )
    response.raise_for_status()
    snapshot = response.json()
    require(
        snapshot["status"]["metadata_incarnation"] == target["incarnation"],
        "wrong cluster",
    )
    voters, group = target["voters"], str(target["group"])
    stores = snapshot["stores"]
    live, leaders = voter._live(
        stores, {group: dict(voters=roots)}, roots, offline, "raft"
    )
    term, leader = leaders[group]
    fingerprint = voter_set_fingerprint(voters).hex()
    indexes = {}
    for store in stores:
        voter_id = str(store["store_id"])
        if voter_id not in live:
            continue
        for report in store["group_statuses"]:
            if str(report["group_id"]) != group:
                continue
            require(
                voter_id not in indexes
                and report["local_voter"] is True
                and report["joint_consensus"] is False
                and report["transition_pending"] is False
                and report["voter_set_known"] is True
                and report["voter_count"] == len(voters)
                and _hex(report["voter_set_fingerprint"], 32) == fingerprint
                and voter._id(report["raft_applied_index"]),
                "managed cohort membership changed",
            )
            indexes[voter_id] = report["raft_applied_index"]
    require(indexes.keys() == live.keys(), "missing managed applied prefix")
    return dict(term=term, leader=int(leader), live=live, indexes=indexes)


def serve_rotation_observer(
    cluster, plan, *, inventory=None, recovery_config=None, observation_error=None
):
    """Serve one-use read-only authority from enrolled operator process handles.

    Supply both inventory and recovery_config only during the stopped turn.
    Config and loaded key material are checked again on the live process.
    """
    target = plan["spec"]["target"]
    slot = list(cluster.data_node_ids).index(target["store_id"])
    offline = target["store_id"] if inventory is not None else None
    require(
        (offline is None) == (recovery_config is None), "incomplete stopped evidence"
    )

    def capture(challenge):
        deadline = challenge["deadline"] / 1e9
        roots = _roots(cluster)
        processes = voter._processes(cluster, offline)
        require(
            cluster.backend == cluster.data_backend == plan["backend"]
            and digest(roots) == target["roots_sha256"]
            and sorted(map(int, roots)) == target["voters"]
            and cluster.data_api_urls[slot] == target["origin"] + "/db/v1"
            and (offline is None or challenge["phase"] == "retire"),
            "managed deployment changed",
        )
        restricted = challenge["phase"] == "retire"
        config = recovery_config if offline else _config(cluster.data_procs[slot])
        material, startup, paths, pins = _keys(config, target, restricted=restricted)
        require(material == target["keys_sha256"], "successor material changed")
        replica = _replica(cluster, target)
        receipt = (
            _stopped(
                cluster.binary,
                replica,
                inventory,
                paths,
                target,
                plan["limits"],
                deadline,
            )
            if offline
            else None
        )
        members = _members(cluster, target, offline, roots, deadline)
        selector = _selector(replica, deadline)
        require(
            processes == voter._processes(cluster, offline)
            and roots == _roots(cluster)
            and current_generations(pins.items()),
            "observer generation changed",
        )
        return dict(
            target=digest(target),
            pid=processes["data"][str(target["store_id"])],
            startup=startup,
            selector=selector,
            receipt=receipt,
            **members,
        )

    return _OBSERVER.serve(plan, capture, observation_error=observation_error)


class ManagedReplicaRotationAdapter:
    operation = "rotate"
    incremental_publish = True

    def __init__(self, plan, *, observe=None):
        self.backend = plan["backend"]
        self.spec = spec = plan["spec"]
        self.target = target = spec["target"]
        self.observe = observe
        self.approved = digest(plan)
        voters = target["voters"]
        require(
            self.backend in ("raft", "quepaxa")
            and plan["operation"] == self.operation
            and set(spec)
            == {"target", "observer_dir", "observer_secret", "observer_sha256"}
            and valid_nonempty_pin(spec["observer_sha256"])
            and all(
                Path(spec[k]).is_absolute() for k in ("observer_dir", "observer_secret")
            )
            and set(target)
            == {
                *_REQUEST,
                "group",
                "origin",
                "cohort",
                "file_id",
                "incarnation",
                "policy",
                "roots_sha256",
                "keys_sha256",
                "voters",
                "binding",
                "previous",
            }
            and type(voters) is list
            and 3 <= len(voters) <= 64
            and all(map(voter._id, voters))
            and sorted(set(voters)) == voters
            and all(voter._id(target[k]) for k in ("store_id", "group", "sequence"))
            and target["store_id"] in voters
            and all(valid_name(target[k]) for k in ("file_key_id", "field_key_id"))
            and all(
                valid_nonempty_pin(target[k])
                for k in (
                    "binding",
                    "cohort",
                    "roots_sha256",
                    "keys_sha256",
                )
            )
            and (target["previous"] is None or valid_nonempty_pin(target["previous"]))
            and all(
                re.fullmatch("[0-9a-f]{32}", target[k]) and int(target[k], 16)
                for k in ("incarnation", "file_id", "policy")
            ),
            "invalid managed rotation plan",
        )
        _origin(target["origin"])
        self.authority_fingerprints = (spec["observer_sha256"],)

    def describe(self):
        return dict(
            scope="managed_replica:" + digest(self.target),
            dependencies=["enrolled_cohort", "file_and_field_keys", "snapshot_keys"],
            estimated=dict(members=1, voters=len(self.target["voters"])),
            prerequisites=[
                "stable_follower",
                "fresh_applied_quorum",
                "stopped_generation_audit",
                "successor_only_cold_reopen",
            ],
        )

    def check(self):
        require(
            digest(self.target) == self.identity and self.principal == _submitter(),
            "rotation authority changed",
        )
        if self.submitting and time.monotonic_ns() >= self.admission_deadline:
            raise ObservationUnavailable("stale rotation admission")

    def check_limits(self, *, max_bytes, max_rows, **_):
        require(
            max_bytes >= _LIMIT and max_rows >= len(self.target["voters"]),
            "managed cohort exceeds plan",
        )

    @contextmanager
    def admit(self, ctx, data):
        require(
            plan_digest(self, ctx) == self.approved, "managed rotation plan changed"
        )
        self.check_limits(max_bytes=ctx.max_bytes, max_rows=ctx.max_rows)
        self.identity = digest(self.target)
        if ctx.phase == "cancel":
            # There has never been a native POST. A change to the cluster
            # must not strand a local, unpublished cancellation.
            yield _Cancelled()
            return
        self.principal = _submitter()
        require(
            data.get("principal", self.principal) == self.principal, "principal changed"
        )
        self.submitting = False
        self.admission_deadline = min(
            int(ctx.deadline * 1e9), time.monotonic_ns() + SAMPLE_NS
        )
        self.sample = _OBSERVER.sample(
            self,
            ctx,
            observe=self.observe,
            approved=self.approved,
            deadline=self.admission_deadline,
        )
        self._admission(ctx, data)
        yield self

    def _admission(self, ctx, data):
        row = self.sample
        target = self.target
        offline = ctx.phase == "retire" and "stopped" not in data
        peers = set(map(str, target["voters"]))
        node = str(target["store_id"])
        peers.remove(node)
        expected = peers if offline else peers | {node}
        require(
            isinstance(row, dict)
            and row["target"] == self.identity
            and voter._id(row["pid"])
            and valid_nonempty_pin(row["startup"])
            and (row["selector"] is None or valid_nonempty_pin(row["selector"]))
            and offline == (row["receipt"] is not None)
            and voter._id(row["term"])
            and voter._id(row["leader"])
            and str(row["leader"]) in expected
            and row["live"].keys() == row["indexes"].keys() == expected
            and all(map(voter._id, row["indexes"].values())),
            "stale or foreign managed voter observation",
        )
        for member, (reporter, generation) in row["live"].items():
            require(
                type(reporter) is str
                and reporter.isdigit()
                and voter._id(int(reporter))
                and str(int(reporter)) == reporter
                and voter._id(generation),
                "invalid managed voter heartbeat",
            )
            prior = data.get("live", {}).get(member)
            if member == node and "stopped" in data:
                prior = data["prior_heartbeat"]
            if prior:
                old, counter = prior
                restarted = member == node and row["pid"] != data["pid"]
                require(
                    (restarted or old == reporter)
                    and (old != reporter or generation >= counter + int(restarted)),
                    "stale reporter observation",
                )
        if data:
            require(
                row["term"] >= data["term"]
                and (row["term"] != data["term"] or row["leader"] == data["leader"])
                and all(row["indexes"][k] >= data["floor"] for k in expected),
                "stale managed prefix",
            )
        self.status = None
        if not offline:
            self.status = _request(target, ctx.deadline)
            require(
                str(self.status["reporter"]) == row["live"][node][0],
                "rotation reporter no longer current",
            )
        if ctx.phase not in ("publish", "retire") or (
            ctx.phase == "publish" and self.status["phase"] == "installed"
        ):
            require(
                self.status["phase"] == "installed"
                and "cut" not in data
                and row["selector"] == target["previous"]
                and row["leader"] != target["store_id"]
                and row["indexes"][node] <= min(row["indexes"][k] for k in peers)
                and row["pid"] == data.get("pid", row["pid"])
                and row["startup"] == data.get("startup", row["startup"]),
                "managed follower is no longer eligible",
            )
        self.check()

    def _progress(self, data):
        row = self.sample
        return dict(
            data,
            principal=self.principal,
            term=row["term"],
            leader=row["leader"],
            floor=min(row["indexes"].values()),
            pid=row["pid"],
            live=row["live"],
            startup=row["startup"],
        )

    def validate(self, ctx, data):
        return Step(self._progress(data))

    prepare = validate
    execute = validate

    def _verified(self, data):
        return dict(
            target_sha256=self.identity,
            binding=self.target["binding"],
            applied_prefix=data["floor"],
            cohort=self.target["cohort"],
        )

    def verify(self, ctx, data):
        progress = self._progress(data)
        return Step(progress, evidence=self._verified(progress))

    def publish(self, ctx, data):
        # Preserve the verification cut independently while the native
        # worker advances. A failed admission alone cannot adopt a native cut.
        source = data.get("source", data["floor"])
        require(
            ctx.evidence["verify"] == self._verified(dict(data, floor=source)),
            "approved rotation changed",
        )
        status = self.status
        if "source" not in data:
            # A failed eligibility check also leaves a claimed turn. Make
            # the empty slot durable before admitting ambiguous POSTs.
            require(status["phase"] == "installed", "sequence already taken")
            return Step(dict(self._progress(data), source=source), done=False)
        if status["phase"] == "installed":
            # Keep the same observation through journal sync and connection
            # setup. Once dispatched, the writer keeps the turn deadline.
            self.submitting = True
            try:
                ctx.before_dispatch()
                _request(
                    self.target, ctx.deadline, inspect=False, before_send=ctx.check
                )
            finally:
                self.submitting = False
            # A POST reply, even a terminal one, is never recovery evidence.
            ctx.check()
            status = _request(self.target, ctx.deadline)
            require(
                status["reporter"] == self.status["reporter"],
                "target restarted during submission",
            )
        else:
            require(ctx.dispatched() or "cut" in data, "rotation predates publication")
        phase = status["phase"]
        cut = {key: status[key] for key in _CUT}
        require(
            phase != "installed"
            and cut["cut_index"] >= source
            and data.get("cut", cut) == cut
            and _ORDER.index(phase) >= _ORDER.index(data.get("phase", "installed")),
            "rotation cut or phase changed",
        )
        progress = dict(
            self._progress(data),
            phase=phase,
            source=source,
            cut=cut,
            batches=data.get("batches", 0) + 1,
        )
        selector = self.sample["selector"]
        if phase != "rotation_selected" or self.status["phase"] != "rotation_selected":
            return Step(progress, done=False)
        require(
            valid_nonempty_pin(selector)
            and selector != self.target["previous"]
            and progress["floor"] >= cut["cut_index"],
            "selected generation is not applied",
        )
        return Step(
            dict(progress, selector=selector),
            evidence=dict(
                **cut,
                selector_sha256=selector,
                binding=self.target["binding"],
                requires_cold_rejoin=True,
                requires_stopped_recovery=True,
            ),
        )

    def retire(self, ctx, data):
        sample = self.sample
        require(
            ctx.evidence["publish"]
            == dict(
                **data["cut"],
                selector_sha256=data["selector"],
                binding=self.target["binding"],
                requires_cold_rejoin=True,
                requires_stopped_recovery=True,
            )
            and sample["selector"] == data["selector"],
            "changed selection",
        )
        if "stopped" not in data:
            receipt = sample["receipt"]
            require(
                sample["pid"] == data["pid"]
                and sample["startup"] != data["startup"]
                and receipt
                == dict(
                    **data["cut"],
                    selector=data["selector"],
                    capture=receipt["capture"],
                    generation=receipt["generation"],
                )
                and all(
                    valid_nonempty_pin(receipt[k]) for k in ("capture", "generation")
                )
                and receipt["capture"] != receipt["generation"],
                "missing stopped recovery proof",
            )
            return Step(
                dict(
                    self._progress(data),
                    stopped=receipt,
                    stopped_verified=True,
                    prior_heartbeat=data["live"][str(self.target["store_id"])],
                ),
                done=False,
            )
        require(
            self.status["phase"] == "rotation_selected"
            and {k: self.status[k] for k in _CUT} == data["cut"]
            and sample["pid"] != data["pid"]
            and sample["startup"] == data["startup"]
            and min(sample["indexes"].values()) >= data["cut"]["cut_index"],
            "missing cold restart on selected generation",
        )
        return Step(
            self._progress(data),
            evidence=dict(
                cold_recovery=True,
                successor_only=True,
                key_retired=False,
                generation_sha256=data["stopped"]["generation"],
                capture_sha256=data["stopped"]["capture"],
                observation_sha256=digest(sample),
            ),
        )

    def cancel(self, ctx, data):
        return Step({}, evidence=dict(submitted=False, key_retired=False))


class _Cancelled:
    def check(self):
        pass
