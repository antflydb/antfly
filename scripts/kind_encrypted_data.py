#!/usr/bin/env python3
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

"""Exercise encrypted data recovery and rolling rewrap on a local kind cluster."""

import base64
import errno
import hashlib
import json
import re
import secrets
import sys
import time
from http.client import IncompleteRead
from itertools import cycle
from urllib.error import URLError
from urllib.parse import quote

from kind_encrypted_voters import CLI, NODES, Drill, keyring, request, run, voter_env
from recovery.batch_admission import precommit_retry_delay
from recovery.evidence import data_root_id, unique_fields
from recovery.kind import main, rotation_scripts
from recovery.kind_wal import sample_initial_wals
from recovery.kind_receipts import (
    DataProgress,
    checked_groups,
    data_targets,
    data_roster,
)
from recovery.replica_roster import (
    VoterReportsPending,
    placement_digest,
    stable_catalog_sample,
)
from recovery.quepaxa import (
    CheckpointPrefixes,
    Shard,
    applied_checkpoint,
    data_store_count,
)

DATA = (4, 5, 6)
ROLES = ("wal", "primary", "data")


def _proof_hex(value, size):
    return (
        isinstance(value, str)
        and len(value) == 2 * size
        and re.fullmatch("[0-9a-f]+", value) is not None
    )


def _matches_root(observed, expected):
    # JSON floats compare equal to integer IDs in Python.
    return (
        observed == expected
        and type(observed["node_id"]) is int
        and type(observed["store_id"]) is int
    )


def _owned_root_proof(proof, node, store, incarnation):
    """Check the CLI's public binding before POST. The server verifies both signatures."""
    if not isinstance(proof, dict) or proof.keys() != {
        "identity",
        "signature",
        "mldsa87",
    }:
        return False
    binding = proof["mldsa87"]
    if (
        not isinstance(binding, dict)
        or binding.keys() != {"public_key", "signature"}
        or not _proof_hex(binding["public_key"], 2592)
        or not _proof_hex(binding["signature"], 4627)
        or not _proof_hex(proof["signature"], 64)
    ):
        return False
    # Match root_signing_identity.pqKeyId over the decoded verifier bytes.
    pin = hashlib.sha256(
        b"antfly/root-key/v2/ml-dsa-87" + bytes.fromhex(binding["public_key"])
    ).hexdigest()
    root = store["replica_root_incarnation"]
    key = store["replica_root_public_key"]
    # Fixed byte arrays in the native catalog can be UTF-8 strings or octets.
    if isinstance(key, str):
        key = key.encode()
    elif isinstance(key, list) and all(type(n) is int and 0 <= n <= 255 for n in key):
        key = bytes(key)
    else:
        return False
    return (
        type(root) is int
        and 0 < root < 2**128
        and len(key) == 32
        and any(key)
        and _matches_root(
            proof["identity"],
            dict(
                metadata_incarnation=incarnation,
                node_id=node,
                store_id=node,
                root_incarnation=str(root),
                public_key=key.hex(),
                pq_key_id=pin,
            ),
        )
    )


class DataDrill(Drill):
    diagnostic_nodes = (*NODES, *DATA)
    shards = 1

    def __init__(self, kubeconfig, cluster, image):
        super().__init__(kubeconfig, cluster, image)
        self.data_roots = {}
        self.wal_pins = {}
        self.applied_indexes = {}
        self.rotation_progress = None
        self.checkpoint_prefixes = CheckpointPrefixes()

    @property
    def prefixes(self):
        return ("",) if self.shards == 1 else ("0:", "8:", "z:")

    def group_fields(self):
        if self.shards == 1:
            return {"group": self.groups[0]}
        return {"groups": list(self.groups)}

    def create(self, kind, name, **fields):
        # Use the same PVC, init container and port forwarding as catalog voters.
        if kind == "Secret" and "profile" in fields["stringData"]:
            keys = fields["stringData"]
            profile = json.loads(keys["profile"])
            profile.update(initial_placement=True, initial_placement_backend="quepaxa")
            keys["profile"] = json.dumps(profile)
        super().create(kind, name, **fields)

    def voter_pod(self, node, generation, *, rotation_step=None):
        fields = super().voter_pod(node, generation, rotation_step=rotation_step)
        name = f"voter-{node}"
        if name in self.endpoints:
            spec = fields["spec"]
            container = spec["containers"][0]
            node = name.split("-")[1]
            host = self.endpoints[name]
            command = [
                CLI,
                "data",
                "--node-id",
                node,
                "--store-id",
                node,
                "--store-role",
                "data",
                "--config",
                "/current/config",
                "--auth",
                "true",
                "--health",
                "false",
                "--api-host",
                "0.0.0.0",
                "--api-port",
                "9011",
                "--api-advertise-url",
                f"http://{host}:9011",
                "--raft-host",
                "0.0.0.0",
                "--raft-port",
                "9010",
                "--raft-advertise-url",
                f"http://{host}:9010",
                "--data-dir",
                "/disk/data",
                "--replica-root-dir",
                "/disk/replicas",
                "--replica-catalog-path",
                "/disk/catalog.txt",
                "--snapshot-root-dir",
                "/disk/snapshots",
                "--quepaxa-data",
            ]
            for peer in self.peers.values():
                command.extend(["--metadata-api", peer["orchestration_url"]])
            container["command"] = command
            container["env"] = voter_env((*ROLES, "data_snapshot"))
            container["env"].append(
                {"name": "ANTFLY_QUEPAXA_DATA_SNAPSHOT_SCOPE", "value": self.scope}
            )
        return fields

    def start(self):
        self.api.credentials.update(
            ANTFLY_SETTING_AUTHORITY_SECRET=secrets.token_hex(32),
            ANTFLY_SETTING_AUTHORITY_ISSUER="kind-data-settings",
        )
        self.endpoints = {}
        self.provision()
        for node in NODES:
            self.connect(node)
        self.check()
        self.scope = secrets.token_hex(16)
        transfer = keyring("transfer")
        config = json.dumps(
            {
                "metadata": {
                    "orchestration_urls": {
                        n: p["orchestration_url"] for n, p in self.peers.items()
                    },
                    "raft_urls": {n: p["raft_url"] for n, p in self.peers.items()},
                },
                "replication_factor": 3,
                "default_shards_per_table": 1,
            }
        )
        for node in DATA:
            name = f"voter-{node}"
            self.create(
                "Service",
                name,
                spec={
                    "selector": {"voter": name},
                    "publishNotReadyAddresses": True,
                    "ports": [
                        {"name": "peer", "port": 9010},
                        {"name": "admin", "port": 9011},
                    ],
                },
            )
            self.endpoints[name] = run(
                self.kube + ["get", "service", name, "-o", "jsonpath={.spec.clusterIP}"]
            )
            self.create(
                "PersistentVolumeClaim",
                name,
                spec={
                    "storageClassName": "standard",
                    "accessModes": ["ReadWriteOnce"],
                    "resources": {"requests": {"storage": "2Gi"}},
                },
            )
            auth = keyring(f"{node}-auth")
            for generation in (1, 2):
                keys = {role: keyring(f"{node}-{role}-{generation}") for role in ROLES}
                keys.update(config=config, data_snapshot=transfer, auth=auth)
                self.create("Secret", f"{name}-{generation}", stringData=keys)
            self.launch(node, 1)
        for node in DATA:
            self.connect(node)
        self.enroll_store_roots(self.wait_for_registration())

    def wait_for_registration(self):
        # Initial admission can precede local root recovery. Require another
        # report from every store after seeing the full live set. Table
        # creation stays single-shot even when it returns repair debt.
        baseline = None
        deadline = time.monotonic() + 90
        while time.monotonic() < deadline:
            try:
                status, body = request(
                    self.api,
                    NODES[0],
                    "POST",
                    "/internal/v1/catalog/linearizable-snapshot",
                    {},
                )
            except (TimeoutError, URLError, ConnectionError):
                status = 503
            if status == 200:
                snapshot = json.loads(body, object_pairs_hook=unique_fields)
                if snapshot["status"]["metadata_incarnation"] != self.incarnation:
                    raise RuntimeError("unexpected catalog incarnation")
                stores = {row["store_id"]: row for row in snapshot["stores"]}
                if len(stores) != len(snapshot["stores"]) or any(
                    node not in DATA or row["node_id"] != node
                    for node, row in stores.items()
                ):
                    raise RuntimeError("unexpected data store owner")
                live = {
                    node: int(row["status_generation"])
                    for node, row in stores.items()
                    if row["live"] is True
                    and row["status_generation"]
                    and row["reporter_incarnation"]
                    and row["replica_root_incarnation"]
                    and any(row["replica_root_public_key"])
                }
                if set(live) != set(DATA):
                    baseline = None
                elif baseline is None or any(live[n] < baseline[n] for n in DATA):
                    baseline = live
                elif all(live[n] > baseline[n] for n in DATA):
                    return stores
            elif status not in (409, 503):
                raise RuntimeError(f"data registration check failed with HTTP {status}")
            time.sleep(0.5)
        raise TimeoutError("waiting for live data store reports")

    def public(self, node, path, body, *, request_deadline):
        password = self.api.credentials["ANTFLY_BOOTSTRAP_ADMIN_PASSWORD"]
        auth = base64.b64encode(f"admin:{password}".encode()).decode()
        return request(
            self.api,
            node,
            "GET" if body is None else "POST",
            "/db/v1/" + path,
            body,
            signed=False,
            headers={"Authorization": "Basic " + auth},
            request_deadline=request_deadline,
        )

    def call(self, node, suffix, body=None, *, request_deadline=None):
        return self.public(
            node,
            "tables/" + self.table + suffix,
            body,
            request_deadline=request_deadline,
        )

    def store_root_proof(self, node, store):
        # Sign only in the owner pod in this drill's namespace. The catalog
        # can confirm the identity, never select the pod, path or incarnation.
        raw = run(
            self.kube
            + [
                "exec",
                f"voter-{node}",
                "--",
                CLI,
                "internal",
                "store-root",
                "proof",
                "--replica-root-dir",
                "/disk/replicas",
                "--metadata-incarnation",
                self.incarnation,
                "--node-id",
                str(node),
                "--store-id",
                str(node),
            ]
        )
        try:
            proof = json.loads(raw, object_pairs_hook=unique_fields)
            if not _owned_root_proof(proof, node, store, self.incarnation):
                raise ValueError
        except (KeyError, ValueError, RecursionError):
            raise RuntimeError(
                f"unexpected store-root proof for voter {node}"
            ) from None
        return proof

    def enroll_store_roots(self, stores):
        proofs = [self.store_root_proof(node, stores[node]) for node in DATA]
        # Pin the checkpoint byte order used by stores() during rotation.
        roots = {}
        for proof in proofs:
            identity = proof["identity"]
            root = int(identity["root_incarnation"])
            roots[identity["node_id"]] = root.to_bytes(16, "little").hex()
        for field in ("root_incarnation", "public_key", "pq_key_id"):
            if len({p["identity"][field] for p in proofs}) != len(DATA):
                raise RuntimeError(f"duplicate voter root {field}")
        routes = cycle(DATA)

        def post(action, payload, deadline):
            try:
                return self.public(
                    next(routes),
                    "store-roots/" + action,
                    payload,
                    request_deadline=min(deadline, time.monotonic() + 8),
                )
            except (TimeoutError, URLError, ConnectionError):
                return None, None

        for proof in proofs:
            identity = proof["identity"]
            deadline = time.monotonic() + 30
            # request() retries only proven non-application. A missing or
            # uncertain reply permits only observation from another gateway.
            status, raw = post("enroll", proof, deadline)
            if status == 200:
                if not _matches_root(
                    json.loads(raw, object_pairs_hook=unique_fields), identity
                ):
                    raise RuntimeError("store-root enrollment identity mismatch")
            elif status is not None:
                try:
                    error = json.loads(raw)
                except ValueError:
                    error = raw.strip()
                if isinstance(error, dict):
                    error = error.get("code") or error.get("error")
                if status != 503 or error not in (
                    b"MetadataMutationOutcomeUnknown",
                    "MetadataMutationOutcomeUnknown",
                ):
                    raise RuntimeError(
                        f"store-root enrollment failed with HTTP {status}"
                    )
            while time.monotonic() < deadline:
                status, raw = post("enrollment-status", identity, deadline)
                if status == 200:
                    if not _matches_root(
                        json.loads(raw, object_pairs_hook=unique_fields), identity
                    ):
                        raise RuntimeError("store-root status identity mismatch")
                    if time.monotonic() > deadline:
                        raise TimeoutError("store-root confirmation exceeded deadline")
                    break
                if status not in (None, 404, 503, 504):
                    raise RuntimeError(f"store-root status failed with HTTP {status}")
                time.sleep(min(0.25, max(0, deadline - time.monotonic())))
            else:
                raise TimeoutError(
                    f"store-root confirmation for voter {identity['node_id']}"
                )
        self.data_roots = roots

    def create_table(self):
        start = time.monotonic()
        deadline = start + 90
        transport_errors = (TimeoutError, URLError, ConnectionError, IncompleteRead)
        try:
            status, raw = self.call(
                DATA[0], "", {"num_shards": self.shards}, request_deadline=start + 8
            )
        except transport_errors:
            # The table may already be committed. Observe the unique name
            # allocated for this drill without issuing another CREATE.
            status, table = None, {}
        else:
            if status not in (200, 201, 202):
                raise RuntimeError(f"table create failed with HTTP {status}")
            table = json.loads(raw, object_pairs_hook=unique_fields)
            if status == 202 and table.get("status") not in (
                "committed_visibility_pending",
                "committed_repair_required",
            ):
                raise RuntimeError("unexpected table create outcome")
        # A missing reply or a committed 202 may leave us without an ID.
        # Pin the first visible identity through statement readiness.
        table_id = None
        while time.monotonic() < deadline:
            visible = status in (200, 201)
            if (visible or "name" in table) and table.get("name") != self.table:
                raise RuntimeError("unexpected table name")
            if visible or "table_id" in table:
                current = str(table.get("table_id"))
                current = int(current) if current.isdecimal() else 0
                if current <= 0 or table_id not in (None, current):
                    raise RuntimeError("unexpected table identity")
                table_id = current
            if visible and table.get("statement_ready") is True:
                return table_id
            time.sleep(min(0.25, max(0, deadline - time.monotonic())))
            if time.monotonic() >= deadline:
                break
            try:
                status, raw = self.call(DATA[0], "", request_deadline=deadline)
            except transport_errors:
                status = 503
            if status not in (200, 404, 503):
                raise RuntimeError(f"table observation failed with HTTP {status}")
            table = (
                json.loads(raw, object_pairs_hook=unique_fields)
                if status == 200
                else {}
            )
        raise TimeoutError("waiting for statement-ready recovery table")

    def placement(self):
        status, body = request(
            self.api, 1, "POST", "/internal/v1/catalog/linearizable-snapshot", {}
        )
        if status != 200:
            return None
        snap = json.loads(body)
        ranges = sorted(
            (r for r in snap["ranges"] if int(r["table_id"]) == self.table_id),
            key=lambda r: r["start_key"],
        )
        if len(ranges) != self.shards:
            return None
        groups = checked_groups([int(r["group_id"]) for r in ranges])
        bounds = tuple((r["start_key"], r["end_key"]) for r in ranges)
        if (
            bounds[0][0] != ""
            or bounds[-1][1] is not None
            or any(left[1] != right[0] for left, right in zip(bounds, bounds[1:]))
            or getattr(self, "bounds", bounds) != bounds
        ):
            raise RuntimeError("invalid or changed shard ranges")
        for prefix, (start, end) in zip(self.prefixes, bounds, strict=True):
            if start > prefix + "row0" or (end is not None and end <= prefix + "row8"):
                raise RuntimeError("probe keys outside their shard")
        self.bounds = bounds
        (physical,) = [
            row["name"]
            for row in snap["tables"]
            if int(row["table_id"]) == self.table_id
        ]
        if getattr(self, "physical", physical) != physical:
            raise RuntimeError("physical table changed during rotation")
        self.physical = physical
        for group in groups:
            voters = [
                int(p["record"]["local_node_id"])
                for p in snap.get("placement_intents", [])
                if int(p["record"]["group_id"]) == group
            ]
            if sorted(voters) != list(DATA):
                return None
        return groups

    def observe_placement(self, offline=None):
        roster = data_roster(self.groups)
        # The full local group report cache can live for 60 seconds. Allow
        # a refresh and catalog propagation without extending write budgets.
        deadline = time.monotonic() + 120
        delay = 0.4
        reason = "not started"
        while time.monotonic() < deadline:
            snapshots = []
            try:
                for node in NODES:
                    status, body = request(
                        self.api,
                        node,
                        "POST",
                        "/internal/v1/catalog/linearizable-snapshot",
                        {},
                        request_deadline=deadline,
                    )
                    if status in (409, 503):
                        raise VoterReportsPending("catalog not ready")
                    if status != 200:
                        raise RuntimeError(f"unexpected catalog status {status}")
                    snapshots.append(json.loads(body))
                placement, reports = stable_catalog_sample(
                    self.incarnation,
                    roster,
                    snapshots,
                    backend="quepaxa",
                    offline=offline,
                )
            except (
                TimeoutError,
                URLError,
                ConnectionError,
                VoterReportsPending,
            ) as exc:
                # Log only the missing group IDs, never full catalog responses.
                missing = {}
                for endpoint, snap in zip(NODES, snapshots):
                    statuses = {
                        store["store_id"]: {
                            r["group_id"] for r in store.get("group_statuses", [])
                        }
                        for store in snap["stores"]
                    }
                    for peer in DATA:
                        if peer != offline and (
                            absent := set(self.groups) - statuses.get(peer, set())
                        ):
                            missing[endpoint, peer] = sorted(absent)
                detail = (
                    f"{type(exc).__name__} at catalog {node}, missing groups {missing}"
                )
                if reason != detail:
                    print(detail, file=sys.stderr, flush=True)
                    reason = detail
                time.sleep(min(delay, max(0, deadline - time.monotonic())))
                delay = min(3, delay * 2)
                continue
            if placement != getattr(self, "data_placement", placement):
                raise RuntimeError("kind placement generation changed")
            self.data_placement = placement
            return reports
        raise TimeoutError(f"waiting for complete kind voter placements: {reason}")

    def check_rows(self, node, *, local=False):
        for key, expected in self.docs.items():
            deadline = time.monotonic() + 45
            while True:
                try:
                    if local:
                        (group,) = [
                            group
                            for prefix, group in zip(
                                self.prefixes, self.groups, strict=True
                            )
                            if key.startswith(prefix)
                        ]
                        path = (
                            f"/internal/v1/groups/{group}/tables/"
                            f"{quote(self.physical, safe='')}/documents/{key}?read_consistency=stale"
                        )
                        status, raw = request(
                            self.api, node, "GET", path, request_deadline=deadline
                        )
                    else:
                        status, raw = self.call(
                            node, "/documents/" + key, request_deadline=deadline
                        )
                except URLError as exc:
                    if (
                        getattr(exc.reason, "errno", None) != errno.EADDRNOTAVAIL
                        or time.monotonic() >= deadline
                    ):
                        raise
                    time.sleep(1)
                    continue
                if status == 200 and json.loads(raw).get("body") == expected:
                    break
                if status not in (404, 409, 503) or time.monotonic() > deadline:
                    raise RuntimeError(
                        (node, key, status, "document verification failed")
                    )
                time.sleep(0.35)

    def write(self, node):
        suffix = "row" + str(len(self.docs) // self.shards)
        inserts = {
            prefix + suffix: {"body": "private" + secrets.token_hex(18)}
            for prefix in self.prefixes
        }
        deadline = time.monotonic() + 45
        while True:
            status, raw = self.call(
                node,
                "/batch",
                {"inserts": inserts, "sync_level": "write"},
                # A multi-shard commit can outlast the default read timeout.
                # A lost response is ambiguous and must propagate to the caller.
                request_deadline=deadline,
            )
            if status in (200, 201):
                break
            if status == 202:
                # The public batch API distinguishes deferred visibility from
                # operator repair. Neither outcome permits a second POST.
                try:
                    receipt = json.loads(raw, object_pairs_hook=unique_fields)
                except (ValueError, UnicodeError):
                    raise RuntimeError("invalid kind batch receipt") from None
                counts = dict(inserted=len(inserts), deleted=0, transformed=0)
                if (
                    receipt != dict(status="committed_pending", **counts)
                    or any(type(receipt[k]) is not int for k in counts)
                    or node not in self.forwards
                ):
                    raise RuntimeError("unexpected kind batch receipt")
                print(
                    f"Checking pending batch on voter {node}",
                    file=sys.stderr,
                    flush=True,
                )
                break
            if (status, raw.strip()) in (
                (503, b"write unavailable"),
                (409, b"batch transaction conflicted"),
            ):
                delay = 0.4
            else:
                delay = precommit_retry_delay(status, raw)
                if delay is None:
                    # Distinguish the public stateless batch receipt from a
                    # precommit conflict. Never replay or log the response,
                    # which can contain an internal transaction identifier.
                    if status == 409 and len(raw) <= 4096:
                        try:
                            receipt = json.loads(raw, object_pairs_hook=unique_fields)
                        except (ValueError, RecursionError):
                            receipt = None
                        if (
                            isinstance(receipt, dict)
                            and receipt.get("code") == "transaction_outcome_unknown"
                        ):
                            raise RuntimeError(
                                (node, status, "transaction outcome unknown, no replay")
                            )
                    raise RuntimeError((node, status, "unrecognized write outcome"))
                print(
                    f"Precommit rejection on voter {node}", file=sys.stderr, flush=True
                )
            if time.monotonic() + delay >= deadline:
                raise TimeoutError((node, status, "write admission deadline"))
            time.sleep(delay)
            if time.monotonic() >= deadline:
                raise TimeoutError((node, status, "write admission deadline"))
        self.docs.update((key, row["body"]) for key, row in inserts.items())
        for current in DATA:
            if current in self.forwards:
                self.check_rows(current)
                if status == 202:
                    self.check_rows(current, local=True)

    def stores(self, node, *, capture=None):
        pins = sample_initial_wals(
            run, self.kube, node, self.groups, self.incarnation.encode().hex()
        )
        identity = data_root_id(pins.root).hex()
        if self.data_roots.get(node, identity) != identity or any(
            other != node and root_id == identity
            for other, root_id in self.data_roots.items()
        ):
            raise RuntimeError("changed or duplicate voter root")
        applications = {}
        indexes = {}
        for group, cursor in pins.cursors:
            app, index = applied_checkpoint(cursor, group, allow_restored=False)
            if index < self.applied_indexes.get((node, group), 0):
                raise RuntimeError("voter checkpoint regressed")
            self.checkpoint_prefixes.observe(Shard(group, app), index, cursor[28:60])
            applications[group] = app
            indexes[node, group] = index
        if applications != getattr(self, "applications", applications):
            raise RuntimeError("inconsistent WAL application")
        targets = data_targets(node, pins.incarnation, applications, identity)
        self.applications = applications
        self.data_roots[node] = identity
        self.wal_pins[node] = pins
        self.applied_indexes.update(indexes)
        if capture is not None:
            capture[str(node)] = pins.encoded()
        return targets

    def capture_data_checkpoints(self, *, offline=None):
        capture = {}
        for node in DATA:
            if node != offline:
                self.stores(node, capture=capture)
        return capture

    def wait_for_checkpoints(self, accept, *, offline=None):
        # Only a well-formed but lagging sample permits another observation.
        deadline = time.monotonic() + 90
        while time.monotonic() < deadline:
            reports = self.capture_data_checkpoints(offline=offline)
            if accept(reports) is not None:
                return reports
            time.sleep(0.5)
        raise RuntimeError("data checkpoints missed the rotation cut")

    def wait_for_write(self, before):
        progress = DataProgress(self.applications)
        progress.sample(before, DATA)
        return self.wait_for_checkpoints(progress.write_observer())

    def rotation(self, node):
        if node in NODES:
            return super().rotation(node)
        return rotation_scripts(CLI, self.targets, wal_pins=self.wal_pins[node])

    def verify_fleet(self):
        verified = super().verify_fleet()
        if self.placement() != self.groups:
            raise RuntimeError("unexpected shard placement")
        for voter in DATA:
            if voter not in self.forwards:
                raise RuntimeError(f"data voter {voter} unavailable")
            self.check_rows(voter, local=True)
            self.stores(voter)
        return dict(
            verified,
            **self.group_fields(),
            local_rows_per_voter=len(self.docs),
            placement_reports=self.observe_placement(),
        )

    def rotate(self, node):
        print(f"Rotating data voter {node}", file=sys.stderr, flush=True)
        name = f"voter-{node}"
        captures = {"before": {}}
        placements = {"before": self.observe_placement()}
        for voter in DATA:
            targets = self.stores(voter, capture=captures["before"])
            if voter == node:
                self.targets = targets
        if self.rotation_progress is None:
            self.rotation_progress = DataProgress(self.applications)
        capture = self.rotation_progress.prepare_restart(captures["before"], node)
        self.disconnect(node)
        run(self.kube + ["delete", "pod", name, "--wait=true"])
        self.write(next(n for n in DATA if n != node))
        for voter in DATA:
            if voter != node:
                self.check_rows(voter, local=True)
        captures["during"] = self.wait_for_checkpoints(capture.during, offline=node)
        placements["during"] = self.observe_placement(offline=node)
        resumed = self.restart_rotation(
            node, self.targets, wal_pins=self.wal_pins[node]
        )
        self.check_rows(node, local=True)
        placements["after"] = self.observe_placement()
        captures["after"] = self.wait_for_checkpoints(capture.after)
        self.write(node)
        self.complete_rotation(node, resumed)
        self.checkpoints[-1].update(
            data_checkpoints=captures, placement_reports=placements
        )

    def cold_reopen(self):
        # Drain each projection before removing quorum. No peer can supply
        # missing rows or a replacement snapshot during the cold checks.
        for node in DATA:
            self.check_rows(node, local=True)
            self.disconnect(node)
        names = [f"voter-{node}" for node in DATA]
        run(self.kube + ["delete", "pod", *names, "--wait=true"])
        run(
            self.kube
            + ["delete", "secret", *(name + "-1" for name in names), "--wait=true"]
        )
        verified = []
        for node in DATA:
            print(f"Cold reopening data voter {node}", file=sys.stderr, flush=True)
            name = f"voter-{node}"
            self.launch(node, 2)
            self.connect(node)
            if self.pvc_uid(node) != self.claims[node]:
                raise RuntimeError("data PVC replaced")
            capture = {}
            self.verify_envelopes(node, self.stores(node, capture=capture))
            self.check_rows(node, local=True)
            verified.append(
                dict(
                    voter=node,
                    pvc_uid=self.claims[node],
                    local_rows=len(self.docs),
                    auth_sha256=self.auth[node]["sha256"],
                    data_checkpoints=capture,
                )
            )
            self.disconnect(node)
            run(self.kube + ["delete", "pod", name, "--wait=true"])
        self.rotation_progress.after_isolation(verified)
        return verified

    def exercise(self):
        self.start()
        self.docs = {}
        self.table = "recovery_" + secrets.token_hex(5)
        self.table_id = self.create_table()
        deadline = time.monotonic() + 90
        while True:
            self.groups = self.placement()
            if self.groups:
                break
            if time.monotonic() > deadline:
                raise TimeoutError("data voter placement")
            time.sleep(0.5)
        self.claims = {node: self.pvc_uid(node) for node in self.diagnostic_nodes}
        self.receipts = self.snapshot(1)
        if int(self.receipts[self.physical]) != self.table_id:
            raise RuntimeError("unexpected table identity")
        self.check()
        # Placement intents can precede an admitted voter set. Do not issue
        # the first multi-shard write until every serving voter has reported.
        self.observe_placement()
        self.write(4)
        self.verify_fleet()
        for node in DATA:
            self.rotate(node)
        if len(self.evidence) != len(DATA) * data_store_count(len(self.groups)):
            raise RuntimeError("incomplete data rotation")
        self.rotate_catalog(write_during_rotation=False)
        isolated = self.cold_reopen()
        recovery = self.recover_catalog(self.claims)
        if self.placement() != self.groups:
            raise RuntimeError("placement changed before data startup")
        # Restore quorum with only generation two mounted. Require a fresh
        # commit and local convergence after independent recovery.
        for node in DATA:
            self.launch(node, 2)
        for node in DATA:
            self.connect(node)
            self.check_rows(node)
        before = self.capture_data_checkpoints()
        self.write(DATA[0])
        final = self.verify_fleet()
        return {
            "audit": "kind-data-rotation",
            "status": "verified",
            "binary_sha256": self.binary,
            **self.group_fields(),
            "writes": len(self.docs),
            "rolling_checks": self.checkpoints,
            "rotation_restarts": self.restarts,
            "offline_writes": len(DATA) * self.shards,
            "rotations": [e for e in self.evidence if e["voter"] in DATA],
            "catalog_rotations": [e for e in self.evidence if e["voter"] in NODES],
            "cold_catalog": recovery,
            "isolated_reopens": isolated,
            "post_recovery_writes": self.shards,
            "data_placement": self.data_placement,
            "placement_sha256": placement_digest(
                self.incarnation, data_roster(self.groups), self.data_placement
            ),
            "post_recovery_placement": final["placement_reports"],
            "post_recovery_checkpoints": self.wait_for_write(before),
        }


def drill(kubeconfig, cluster, image, *, shards=1, expected_binary=None):
    """Rotate encrypted QuePaxa shards on three Kubernetes nodes."""
    scenario = DataDrill(kubeconfig, cluster, image)
    scenario.binary = expected_binary
    scenario.shards = shards
    return scenario.execute()


if __name__ == "__main__":
    main(drill, data=True)
