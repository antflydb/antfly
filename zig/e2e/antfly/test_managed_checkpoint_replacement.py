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

"""Exercise the packaged managed checkpoint owner against a strict TLS cohort."""

from __future__ import annotations

import hashlib
import json
import os
import re
import secrets
import signal
import struct
import subprocess
from concurrent.futures import ThreadPoolExecutor
from contextlib import ExitStack
from dataclasses import dataclass, field, replace
from pathlib import Path
from threading import Barrier

import pytest
import requests
from conftest import (
    AUTH_BOOTSTRAP_PASSWORD,
    DEFAULT_ANTFLY_BIN,
    REPO_ROOT,
    resolve_binary_path,
)
from e2e_scheduler import e2e_resource
from helpers import wait_until, write_private_fixture
from recovery_files import (
    assert_no_cleartext,
    assert_voter_no_cleartext,
    embedded_markers,
)
from test_backup_restore import _quepaxa_backend
from test_managed_enrollment import (
    ManagedEnrollmentCluster,
    _binary_hex,
    _managed_document_get,
    _reserve_enrollment_through_pgwire,
    _strict_tls_enrollment_cluster,
    _write_keyring,
)

_ADMIN = ("admin", AUTH_BOOTSTRAP_PASSWORD)
_TABLE = "replacement_records"
_TARGET = {"database": "default", "namespace": "public", "table": _TABLE}
_PATH = f"/databases/default/namespaces/public/tables/{_TABLE}"
_ROLES = ("replacement_read", "replacement_write", "replacement_decrypt")
_TRANSFER_KEY_ID = "transfer"
_OWNER = b'"POST /db/v1/raft/checkpoint-policy/replacement/owner '
_OPERATOR = b'"POST /db/v1/raft/checkpoint-policy/replacement '


def _owner_failure(path, action, offset):
    # The server reports static tag names only. Never print a manifest,
    # command body, authorization header or full server log on a failed relay.
    with path.open("rb") as stream:
        stream.seek(0, os.SEEK_END)
        stream.seek(max(offset, stream.tell() - 65536))
        data = stream.read(65536)
        failures = re.findall(
            rb"managed checkpoint owner "
            + re.escape(action.encode())
            + rb" failed with ([A-Za-z0-9_]{1,96})\r?$",
            data,
            re.MULTILINE,
        )
    if not failures:
        return None
    stages = (
        re.findall(
            rb"managed checkpoint opening ([a-z_]{1,24})\r?$", data, re.MULTILINE
        )
        if action == "open"
        else []
    )
    return "/".join(tag.decode() for tag in [*reversed(stages[-4:]), failures[-1]])


def test_owner_failure_observes_only_current_action_tags(tmp_path):
    log = tmp_path / "voter.log"
    log.write_bytes(b"warning: managed checkpoint owner open failed with Previous\n")
    offset = log.stat().st_size
    with log.open("ab") as stream:
        stream.write(b"warning: managed checkpoint owner seal failed with Other\n")
        stream.write(b"warning: managed checkpoint owner open failed with Wrong body\n")
    assert _owner_failure(log, "open", offset) is None
    with log.open("ab") as stream:
        stream.write(b"warning: managed checkpoint owner open failed with Changed\n")
    assert _owner_failure(log, "open", offset) == "Changed"
    with log.open("ab") as stream:
        stream.write(b"debug: managed checkpoint opening primary\n")
        stream.write(b"debug: managed checkpoint opening rejected body\n")
        stream.write(b"debug: managed checkpoint opening mount\n")
    assert _owner_failure(log, "open", offset) == "mount/primary/Changed"


def _replacement(voters, roots, leader):
    """Keep the two surviving physical voters in their original Raft slots."""
    assert len(roots) == 4 and len(set(voters)) == len(voters) == 3
    assert tuple(sorted(voters)) == voters and leader in voters
    (incoming,) = set(roots) - set(voters)
    for outgoing in voters:
        after = tuple(incoming if node == outgoing else node for node in voters)
        if after == tuple(sorted(after)):
            # pinRotationCapture requires a caught-up follower. Never use
            # the outgoing root as a donor, even if it is the first follower.
            donor = next(n for n in voters if n not in (outgoing, leader))
            return donor, outgoing, incoming
    raise AssertionError("no ordered one-slot replacement")


def _ready(cluster, group, voters, *, after=0, ballot=None, suspended=False):
    """Wait for a stable metadata report from each required voter."""
    if suspended:
        assert ballot is not None
    if ballot is not None:
        assert ballot["data_group"] == group and ballot["leader"] in voters
        assert _binary_hex(ballot["metadata_incarnation"]) == _binary_hex(
            cluster.catalog_incarnation
        )
    fingerprint = hashlib.sha256(
        b"antfly-raft-voter-set-v1\0" + struct.pack(">4Q", 3, *voters)
    ).hexdigest()
    latest = {}

    def observe():
        try:
            worker = cluster.metadata_work_owner_once(request_timeout_s=1)
            if worker is None:
                return None
            response = cluster.metadata_snapshot_response(worker, request_timeout_s=1)
        except (requests.Timeout, requests.ConnectionError):
            return None
        if response.status_code in (503, 504):
            return None
        response.raise_for_status()
        stores = response.json()["stores"]
        reports = [
            (int(store["store_id"]), status)
            for store in stores
            # The outgoing owner may still report the predecessor. The ballot
            # checks only the enrolled successors. Ordinary reads remain strict.
            if ballot is None or int(store["store_id"]) in voters
            for status in store.get("group_statuses", ())
            if int(status["group_id"]) == group and status["local_voter"]
        ]
        latest.clear()
        for node, status in reports:
            latest[node] = {
                "leader": status["local_leader"],
                "term": int(status["raft_term"]),
                "applied": int(status["raft_applied_index"]),
                "joint": status["joint_consensus"],
                "transition": status["transition_pending"],
                "replaying": status.get("replay_required", False)
                and not status.get("replay_caught_up", False),
                "matched": _binary_hex(status["voter_set_fingerprint"]) == fingerprint,
            }
        if tuple(sorted(node for node, _ in reports)) != voters:
            return None
        if any(
            not status["voter_set_known"]
            or int(status["voter_count"]) != 3
            or status["joint_consensus"]
            or status["transition_pending"]
            or latest[node]["replaying"]
            or _binary_hex(status["voter_set_fingerprint"]) != fingerprint
            for node, status in reports
        ):
            return None
        if suspended:
            # The old leader is stopped. Require its retained report and a
            # coherent higher term on *both* other successors. This holds the
            # mixed-term preflight open until the test resumes that leader.
            original = latest[ballot["leader"]]
            if not original["leader"] or original["term"] != ballot["leader_term"]:
                return None
            reports = [(n, status) for n, status in reports if n != ballot["leader"]]
            assert len(reports) == 2
        cuts = {
            (int(status["raft_term"]), int(status["raft_applied_index"]))
            for _, status in reports
        }
        leaders = [node for node, status in reports if status["local_leader"]]
        if suspended:
            if len(cuts) == len(leaders) == 1:
                term, index = cuts.pop()
                if term > ballot["leader_term"] and index > after:
                    return leaders[0], index
            return None
        if ballot is not None and any(term > ballot["leader_term"] for term, _ in cuts):
            # The publication requires this exact term. Waiting for a new
            # leader or collecting a replacement ballot would change the cut.
            raise AssertionError(
                ("checkpoint ballot superseded", group, ballot["leader_term"], latest)
            )
        if len(cuts) != 1 or len(leaders) != 1:
            return None
        term, index = cuts.pop()
        if ballot is not None and (leaders[0], term) != (
            ballot["leader"],
            ballot["leader_term"],
        ):
            return None
        if term > 0 and index > after:
            return leaders[0], index
        return None

    result = wait_until(observe, timeout_s=60, interval_s=0.25)
    assert result is not None, (group, voters, after, latest)
    return result


def _require_enrolled_root(cluster, identity):
    root = cluster.enrolled[int(identity["node_id"])]
    assert int(identity["store_id"]) == int(root["store_id"])
    assert int(identity["root_incarnation"]) == int(root["root_incarnation"])
    assert _binary_hex(identity["public_key"]) == root["public_key"]
    if identity.get("pq_key_id") is not None:
        assert _binary_hex(identity["pq_key_id"]) == root["pq_key_id"]
    return root


def _require_activation_roster(cluster, cohort, voters):
    # The enrollment pin is optional on routed identities. Every signed
    # activation still binds the exact verifier on its original voter slot.
    for member, node in zip(cohort["replicas"], voters, strict=True):
        assert int(member["identity"]["node_id"]) == node
        root = _require_enrolled_root(cluster, member["identity"])
        assert _binary_hex(member["activation_key_id"]) == root["pq_key_id"]


def test_activation_roster_checks_the_enrolled_verifier_on_each_slot():
    from types import SimpleNamespace

    cluster = SimpleNamespace(enrolled={})
    cohort = {"replicas": []}
    voters = (4, 6, 7)
    for node in voters:
        root = dict(node_id=node, store_id=node, root_incarnation=10 + node)
        key, pin = [node] * 32, [node + 1] * 32
        cluster.enrolled[node] = dict(
            root, public_key=bytes(key).hex(), pq_key_id=bytes(pin).hex()
        )
        cohort["replicas"].append(
            dict(identity=dict(root, public_key=key), activation_key_id=pin)
        )
    _require_activation_roster(cluster, cohort, voters)
    first, _, last = cohort["replicas"]
    last["activation_key_id"] = first["activation_key_id"]
    with pytest.raises(AssertionError):
        _require_activation_roster(cluster, cohort, voters)


def _enroll(cluster, psycopg):
    policy, enrollment = secrets.token_hex(16), secrets.token_hex(16)
    grants = json.dumps(
        dict(
            field="notes",
            read_role=_ROLES[0],
            write_role=_ROLES[1],
            decrypt_role=_ROLES[2],
            file_cipher="aes256-gcm",
        )
    )
    statement = (
        f"CREATE TABLE {_TABLE} () WITH (antfly.storage_mode='protected_document', "
        f"antfly.managed_encryption='{grants}', antfly.primary_key_policy='{policy}', "
        f"antfly.enrollment_id='{enrollment}')"
    )
    with psycopg.connect(
        host=cluster.host,
        port=cluster.pgwire_ports[cluster.wait_for_metadata_work_owner()],
        dbname="default",
        user=_ADMIN[0],
        password=_ADMIN[1],
        autocommit=True,
        connect_timeout=10,
    ) as conn:
        receipt = _reserve_enrollment_through_pgwire(conn, statement, enrollment)
    # All four data processes, including the future learner, share one
    # policy-indexed transfer keyring. Publish it before releasing enrollment.
    _write_keyring(cluster.snapshot_keyrings / f"{policy}.json", _TRANSFER_KEY_ID)
    _write_keyring(cluster.primary_keyrings / f"{policy}.json", "disk")
    status = {
        "managed_table_enrollment_status": {
            "target": {"table": _TABLE},
            "policy_id": list(bytes.fromhex(enrollment)),
        }
    }
    published = wait_until(
        lambda: cluster.catalog_read(status),
        ready_when=lambda result: result is not None and result["state"] == "published",
        timeout_s=120,
    )
    assert published and str(published["table_id"]) == receipt["table_id"]
    lookup = {
        "managed_table_point_route": {
            "target": {"table": _TABLE},
            "key_hex": b"visit-a".hex(),
            "require_serving": True,
        }
    }
    route = wait_until(lambda: cluster.catalog_read(lookup), timeout_s=30)
    assert route and int(route["scope"]["table_id"]) == int(published["table_id"])
    assert int(route["publication"]["ranges"]) == 1
    assert int(route["publication"]["copies"]) == 3
    assert _binary_hex(route["primary_policy"]) == policy
    for replica in route["replicas"]:
        _require_enrolled_root(cluster, replica)
    return route


def _credentials(cluster):
    # The data listeners have separate credential stores. Provision the spare
    # as well, so the same row assertions can run after membership publication.
    user = "replacement_client"
    password = secrets.token_hex(20)
    for origin in cluster.data_urls:
        url = origin + f"/auth/v1/users/{user}"
        requests.post(
            url,
            auth=_ADMIN,
            json={
                "password": password,
                "initial_policies": [
                    {"resource_type": "table", "table_target": _TARGET, "type": access}
                    for access in ("read", "write")
                ],
            },
            timeout=10,
        ).raise_for_status()
        for role in _ROLES:
            requests.post(
                url + "/roles", auth=_ADMIN, json={"role": role}, timeout=5
            ).raise_for_status()
    return user, password


@dataclass(repr=False)
class Replacement:
    cluster: ManagedEnrollmentCluster
    route: dict
    voters: tuple[int, ...]
    donor: int
    outgoing: int
    incoming: int
    activation: dict
    policy: dict
    applied: int
    auth: tuple[str, str]
    rows: dict
    tokens: dict = field(default_factory=dict)

    @property
    def group(self):
        return int(self.route["range"]["group_id"])

    def owner(self, node, action):
        """One action per invocation. Never replay a lost owner response."""
        index = self.cluster.data_node_ids.index(node)
        return self._cli(
            "owner",
            action,
            listener=(
                node,
                self.cluster.data_urls[index],
                self.cluster.data_control_urls[index],
            ),
        )

    def _cli(self, action, body, *, listener=None, arguments=()):
        cluster = self.cluster
        env = os.environ.copy()
        for name in (
            "ANTFLY_TOKEN",
            "ANTFLY_PASSWORD",
            "ANTFLY_USERNAME",
            "ANTFLY_API_KEY",
        ):
            env.pop(name, None)
        flags = list(arguments)
        if listener is not None:
            node, local, origin = listener
            if node not in self.tokens:
                response = requests.post(
                    local + "/auth/v1/users/admin/api-keys",
                    auth=_ADMIN,
                    json={"name": f"checkpoint-owner-{node}"},
                    timeout=10,
                    allow_redirects=False,
                )
                response.raise_for_status()
                self.tokens[node] = response.json()["encoded"]
            env.update(
                ANTFLY_API_KEY=self.tokens[node],
                ANTFLY_TLS_KEY_EXCHANGE="require_mlkem1024_mldsa87",
                ANTFLY_TLS_CA_FILE=str(cluster.owner_tls_ca_file),
            )
            flags.extend(("--url", origin))
        if action == "owner":
            log = cluster.data_log_paths[cluster.data_node_ids.index(node)]
            offset = log.stat().st_size
        path = cluster.root / f"checkpoint-{secrets.token_hex(8)}.json"
        write_private_fixture(path, body)
        try:
            result = subprocess.run(
                [
                    cluster.cli_binary,
                    "storage",
                    "managed-checkpoint",
                    action,
                    "--input",
                    str(path),
                    *flags,
                ],
                env=env,
                capture_output=True,
                timeout=45,
            )
        finally:
            path.unlink(missing_ok=True)
        if result.returncode:
            report = (
                json.loads(result.stdout)
                if action != "owner" and result.stdout
                else None
            )
            failure = report["failure"] if report else None
            if failure == "MetadataMutationOutcomeUnknown" and action in (
                "start",
                "collect",
                "publish",
                "retry",
            ):
                # The operator may resume the exact command pinned in its
                # authenticated journal. Never resubmit the original body.
                return report
            operation = action
            if action == "owner":
                name = next(iter(body["step"]["action"] if "step" in body else body))
                operation = f"{name} on node {node}"
                failure = _owner_failure(log, name, offset)
            pytest.fail(
                f"{operation} failed ({failure}): {result.stderr.decode(errors='replace')}"
            )
        return json.loads(result.stdout)

    def check_rows(self, node, *, revoked=False):
        base = (
            self.cluster.data_api_urls[self.cluster.data_node_ids.index(node)] + _PATH
        )
        private_values = tuple(row["notes"] for row in self.rows.values())
        for key, row in self.rows.items():
            for decrypt in (False, True):
                response = _managed_document_get(
                    requests,
                    f"{base}/documents/{key}",
                    params={"decrypt": "true"} if decrypt else {},
                    auth=self.auth,
                    private_values=private_values,
                    timeout_s=10,
                )
                if revoked and decrypt:
                    assert response.status_code == 403, (node, response.status_code)
                    assert row["notes"] not in response.text
                    continue
                response.raise_for_status()
                assert response.json() == (
                    row if decrypt else {"visits": row["visits"]}
                )

    def seal(self):
        cluster = self.cluster
        offset = cluster.cohort_tls_log.stat().st_size
        result = self.owner(
            self.donor,
            {"seal": {"data_group": self.group, "store_id": self.donor}},
        )
        assert result.keys() == {"sealed"}
        envelope = result["sealed"]
        seal = envelope["seal"]
        cut = seal["cut"]
        assert int(cut["group"]) == self.group
        assert int(cut["donor"]) == self.donor
        assert int(cut["term"]) > 0 and int(cut["index"]) >= self.applied
        assert _binary_hex(cut["cohort"]) == _binary_hex(self.route["cohort_digest"])
        raw = bytes.fromhex(_binary_hex(envelope["manifest"]))
        assert 0 < len(raw) <= 64 * 1024
        assert hashlib.sha256(raw).hexdigest() == _binary_hex(seal["manifest_sha256"])
        # CLI and Raft terminate on separate listeners of the strict proxy.
        peer = len(cluster.data_raft_ports) + cluster.data_node_ids.index(self.donor)
        assert wait_until(
            lambda: _listeners(cluster, _OWNER, offset=offset),
            timeout_s=10,
            interval_s=0.1,
        ) == {f"peer{peer}~".encode()}
        assert cluster.wait_for_checkpoint_policy(self.activation) == self.policy
        return envelope


def _listeners(cluster, route, *, offset=0, status=b"200"):
    with cluster.cohort_tls_log.open("rb") as stream:
        stream.seek(offset)
        return {
            line.split()[2]
            for line in stream
            if line.endswith(b"\n") and route in line and line.split()[5] == status
        }


def _operator_responses(log, offset, worker):
    return _checkpoint_responses(log, offset, worker - 1, _OPERATOR)


def _checkpoint_responses(log, offset, listener, route):
    """Only completed HTTP statuses for this request, listener and route."""
    peer = f"peer{listener}~".encode()
    with log.open("rb") as stream:
        stream.seek(offset)
        return tuple(
            parts[5]
            for line in stream
            if line.endswith(b"\n") and route in line
            if len(parts := line.split()) > 5 and parts[2] == peer
            if re.fullmatch(rb"[1-5][0-9][0-9]", parts[5])
        )


def test_checkpoint_operator_responses_exclude_previous_and_unrelated_calls(tmp_path):
    log = tmp_path / "metadata.log"
    log.write_bytes(b"addr time peer1~ svc elapsed 409 " + _OPERATOR + b'HTTP/1.1"\n')
    offset = log.stat().st_size
    with log.open("ab") as stream:
        stream.write(b"addr time peer0~ svc elapsed 409 " + _OPERATOR + b'HTTP/1.1"\n')
        stream.write(b"addr time peer1~ svc elapsed 403 " + _OWNER + b'HTTP/1.1"\n')
        stream.write(b"addr time peer1~ svc elapsed hidden " + _OWNER + b'HTTP/1.1"\n')
        stream.write(b"addr time peer1~ svc elapsed 200 " + _OPERATOR + b'HTTP/1.1"\n')
        stream.write(b"addr time peer1~ svc elapsed 503 " + _OPERATOR + b'HTTP/1.1"\n')
        stream.write(b"addr time peer1~ svc elapsed 409 " + _OPERATOR)
    assert _operator_responses(log, offset, 2) == (b"200", b"503")
    assert _checkpoint_responses(log, offset, 1, _OWNER) == (b"403",)


def _prepare(cluster, psycopg):
    assert cluster.data_backend == "raft"
    assert set(cluster.enrolled) == set(cluster.data_node_ids)
    assert len(cluster.enrolled) == 4
    assert all(len(root["pq_key_id"]) == 64 for root in cluster.enrolled.values())
    assert len({root["pq_key_id"] for root in cluster.enrolled.values()}) == 4
    assert len({root["root_incarnation"] for root in cluster.enrolled.values()}) == 4
    route = _enroll(cluster, psycopg)
    group = int(route["range"]["group_id"])
    voters = tuple(int(root["node_id"]) for root in route["replicas"])
    assert len(set(voters)) == len(voters) == 3
    auth = _credentials(cluster)
    rows = {
        f"visit-{key}": {"visits": n, "notes": "protected-" + secrets.token_hex(24)}
        for n, key in enumerate("abc", start=1)
    }
    leader, initial = _ready(cluster, group, voters)
    base = cluster.data_api_urls[cluster.data_node_ids.index(leader)]
    response = requests.post(
        base + _PATH + "/batch", json={"inserts": rows}, auth=auth, timeout=15
    )
    assert response.status_code == 201, response.status_code
    assert response.json()["inserted"] == len(rows)
    # An idle follower can batch its WAL watermark. Request checkpoint
    # activation first so its attestation certifies the committed write.
    # Then require identical durable reports from all three voters.
    activation = {
        "metadata_incarnation": cluster.catalog_incarnation,
        "data_group": str(group),
        "nonce": secrets.token_hex(32),
    }
    policy = cluster.wait_for_checkpoint_policy(activation)
    assert policy["status"] == "active" and int(policy["data_group"]) == group
    assert int(policy["policy_revision"]) > 0
    expected = {f"peer{cluster.data_node_ids.index(n)}~".encode() for n in voters}
    assert wait_until(
        lambda: (
            _listeners(cluster, b'"POST /raft/v2/managed-cohort/open ') == expected
            and len(
                _listeners(
                    cluster, b'"POST /raft/v2/managed-cohort/checkpoint-activation '
                )
                & expected
            )
            >= 2
        ),
        timeout_s=15,
    ), cluster.debug_logs()
    leader, applied = _ready(cluster, group, voters, after=initial)
    donor, outgoing, incoming = _replacement(voters, cluster.enrolled, leader)
    return Replacement(
        cluster,
        route,
        voters,
        donor,
        outgoing,
        incoming,
        activation,
        policy,
        applied,
        auth,
        rows,
    )


@pytest.fixture(
    params=[pytest.param({"backend": "raft"}, id="raft"), _quepaxa_backend()]
)
@e2e_resource("antfly_process")
def managed_checkpoint_replacement(request, tmp_path, monkeypatch):
    psycopg = pytest.importorskip("psycopg")
    binary = Path(
        resolve_binary_path(os.environ.get("ANTFLY_BIN", str(DEFAULT_ANTFLY_BIN)))
    )
    if binary.name != "antfly" or not binary.is_file():
        pytest.skip(
            f"managed checkpoint replacement requires the antfly binary: {binary}"
        )
    monkeypatch.setenv("ANTFLY_BOOTSTRAP_ADMIN_PASSWORD", AUTH_BOOTSTRAP_PASSWORD)
    with ExitStack() as resources:
        if os.environ.get("ANTFLY_QUALIFY_ENCRYPTED_VOLUMES") == "1":
            from encrypted_volumes import encrypted_image, record_volume_evidence

            tmp_path = resources.enter_context(encrypted_image("managed-replacement"))
            monkeypatch.setenv("TMPDIR", str(tmp_path))

        class Cluster(_strict_tls_enrollment_cluster(tmp_path, resources)):
            data_node_count = 4

            def _store_root_proof(self, node_id, incarnation):
                proof = super()._store_root_proof(node_id, incarnation)
                identity = proof["identity"]
                assert int(identity["node_id"]) == int(identity["store_id"]) == node_id
                self.enrolled[node_id] = identity
                return proof

            def _start(self):
                self.enrolled = {}
                super()._start()

        cluster = Cluster(str(binary), root_parent=tmp_path, **request.param)
        try:
            assert cluster.backend == request.param["backend"]
            if os.environ.get("ANTFLY_QUALIFY_ENCRYPTED_VOLUMES") == "1":
                device = tmp_path.stat().st_dev
                assert all(
                    path.stat().st_dev == device
                    for path in (
                        *cluster.data_volumes,
                        cluster.snapshot_keyrings,
                        cluster.primary_keyrings,
                    )
                )
                record_volume_evidence(request)
            yield _prepare(cluster, psycopg)
        finally:
            report = getattr(request.node, "rep_call", None)
            cluster.stop(test_failed=bool(report and report.failed))


def test_managed_checkpoint_owner_seals_surviving_voter(managed_checkpoint_replacement):
    case = managed_checkpoint_replacement
    case.check_rows(case.donor)
    sealed = case.seal()
    # Reading the same quiescent cut after a lost response must return the
    # existing manifest, including its randomized wrapping and receipt.
    assert case.seal() == sealed
    cluster = case.cluster
    root = cluster._data_volume(case.donor) / f"data-{case.donor}-replicas"
    markers = [
        raw
        for row in case.rows.values()
        for raw in embedded_markers(row["notes"].encode())
    ]
    assert_no_cleartext(root / "managed-checkpoint-staging", markers)
    case.check_rows(case.donor)


def test_replacement_preserves_survivor_slots_for_every_spare_and_leader():
    roots = {4, 5, 6, 7}
    for spare in roots:
        voters = tuple(sorted(roots - {spare}))
        for leader in voters:
            donor, outgoing, incoming = _replacement(voters, roots, leader)
            assert donor in voters and donor not in (leader, outgoing)
            assert incoming == spare and outgoing in voters
            new = sorted(roots - {outgoing})
            assert sum(a != b for a, b in zip(voters, new, strict=True)) == 1


def test_ballot_waits_for_successor_reports_at_the_measured_term(monkeypatch):
    group = (1 << 63) + 37
    voters = (4, 6, 7)
    fingerprint = list(
        hashlib.sha256(
            b"antfly-raft-voter-set-v1\0" + struct.pack(">4Q", 3, *voters)
        ).digest()
    )

    def snapshot(term, leader, index, *, joint=False, missing=None, replay=None):
        return {
            "stores": [
                {
                    "store_id": str(node),
                    "group_statuses": [
                        {
                            "group_id": str(group),
                            "local_voter": True,
                            "local_leader": node == leader,
                            "raft_term": str(term),
                            "raft_applied_index": str(index),
                            "joint_consensus": joint,
                            "transition_pending": False,
                            "replay_required": node == 7 and replay is not None,
                            "replay_caught_up": node == 7 and replay is True,
                            "voter_set_known": True,
                            "voter_count": 3,
                            "voter_set_fingerprint": fingerprint,
                        }
                    ],
                }
                # A stale outgoing report must neither count nor block.
                for node in (4, 5, 6, 7)
                if node != missing
            ]
        }

    class Reports:
        catalog_incarnation = "a" * 32
        samples = iter(
            [
                requests.ReadTimeout(),
                503,
                snapshot(8, 6, 42, missing=7),
                snapshot(8, 6, 42, joint=True),
                snapshot(7, 6, 42),
                snapshot(8, None, 42),
                snapshot(8, 4, 42),
                snapshot(8, 6, 41),
                snapshot(8, 6, 42, replay=False),
                snapshot(8, 6, 42, replay=True),
            ]
        )

        def metadata_work_owner_once(self, **kwargs):
            return 0

        def metadata_snapshot_response(self, index, *, request_timeout_s):
            assert index == 0 and request_timeout_s == 1
            sample = next(self.samples)
            if isinstance(sample, Exception):
                raise sample
            response = requests.Response()
            response.status_code = sample if isinstance(sample, int) else 200
            response.json = lambda: sample
            return response

    def poll(observe, **kwargs):
        for _ in range(9):
            assert observe() is None
        return observe()

    monkeypatch.setitem(globals(), "wait_until", poll)
    ballot = {
        "data_group": group,
        "metadata_incarnation": list(Reports.catalog_incarnation.encode()),
        "leader": 6,
        "leader_term": 8,
    }
    assert _ready(Reports(), group, voters, after=41, ballot=ballot) == (6, 42)
    with pytest.raises(AssertionError):
        _ready(Reports(), group + 1, voters, after=41, ballot=ballot)
    Reports.samples = iter([snapshot(9, 6, 43)])
    with pytest.raises(AssertionError, match="checkpoint ballot superseded"):
        _ready(Reports(), group, voters, after=41, ballot=ballot)

    def election(term, leader, index, **kwargs):
        report = snapshot(term, leader, index, **kwargs)
        # Preserve the suspended leader's last observed status.
        for store in report["stores"]:
            if store["store_id"] == "6":
                store["group_statuses"][0].update(
                    local_leader=True, raft_term="8", raft_applied_index="42"
                )
        return report

    mixed = election(9, 4, 43)
    mixed["stores"][-1]["group_statuses"][0]["raft_term"] = "8"
    Reports.samples = iter(
        [
            snapshot(8, 6, 42),
            snapshot(9, 4, 43),
            election(9, 4, 43, missing=7),
            election(9, 4, 43, joint=True),
            election(9, 4, 43, replay=False),
            election(9, None, 43),
            election(8, 4, 43),
            election(9, 4, 42),
            mixed,
            election(9, 4, 43),
        ]
    )
    held = _ready(Reports(), group, voters, after=42, ballot=ballot, suspended=True)
    assert held == (4, 43)


def _observe_pending_checkpoint(invoke, action, previous, report):
    """Require a cold, authenticated preview of the exact pending command."""
    assert action in ("start", "collect", "publish", "retry")
    assert report["failure"] == "MetadataMutationOutcomeUnknown"
    assert report.get("confirmed") is None
    before = previous["next"]
    assert not before["paused"]
    if action == "retry":
        assert before["phase"] in ("start", "collect", "publish")
        assert before["pending_command"] == report["next"]["pending_command"]
    else:
        assert before["phase"] == action and before.get("pending_command") is None
    assert previous["generation"] == before["generation"]
    generation = previous["generation"] + 1
    pending = report["next"]["pending_command"]
    assert isinstance(pending, (list, str))
    digest = _binary_hex(pending)
    assert len(digest) == 64 and digest != "00" * 32
    expected = {
        **previous,
        "generation": generation,
        "next": {**before, "generation": generation, "pending_command": pending},
    }
    assert {k: report[k] for k in expected} == expected
    # Reopen the journal in a separate CLI process first. Bind retry to the
    # same command, cohort, key envelope and high-water mark.
    pin = {"binding": previous["binding"], "generation": generation}
    observed = invoke("preview", pin)
    assert observed.get("failure") is None and observed.get("confirmed") is None
    assert {k: observed[k] for k in expected} == expected
    return expected


def _diagnostic_offset(path):
    try:
        return path.stat().st_size
    except OSError:
        return None


def _checkpoint_diagnostics(offsets):
    # Keep the response evidence even if a voter stopped or rotated its log.
    tags = []
    for path, offset in offsets:
        if offset is None:
            continue
        try:
            with path.open("rb") as stream:
                stream.seek(0, os.SEEK_END)
                stream.seek(max(offset, stream.tell() - 65536))
                tags.extend(
                    re.findall(
                        rb"managed checkpoint ((?:catalog|operator) deferred err=[A-Za-z0-9_]{1,96}"
                        rb"(?: budget_ms=[0-9]{1,20} elapsed_ms=[0-9]{1,20})?)\r?$",
                        stream.read(65536),
                        re.MULTILINE,
                    )
                )
        except OSError:
            continue
    return tags


def _pending_checkpoint_evidence(cluster, group, offset, offsets):
    """Report only HTTP statuses and public Raft positions, never journal bytes."""
    evidence = {"diagnostics": _checkpoint_diagnostics(offsets)}
    if offset is not None:
        try:
            evidence["responses"] = {
                node: _operator_responses(cluster.metadata_tls_log, offset, node)
                for node in range(1, len(cluster.metadata_admin_urls) + 1)
            }
        except OSError as exc:
            evidence["log_error"] = type(exc).__name__
    try:
        worker = cluster.metadata_work_owner_once(request_timeout_s=1)
        evidence["worker"] = worker
        if worker is not None:
            response = cluster.metadata_snapshot_response(worker, request_timeout_s=1)
            evidence["snapshot"] = response.status_code
            if response.status_code == 200:
                evidence["voters"] = {
                    int(store["store_id"]): {
                        key: status.get(key)
                        for key in (
                            "raft_term",
                            "raft_applied_index",
                            "local_leader",
                            "joint_consensus",
                            "transition_pending",
                        )
                    }
                    for store in response.json()["stores"]
                    for status in store.get("group_statuses", ())
                    if int(status["group_id"]) == group and status["local_voter"]
                }
    except (
        requests.RequestException,
        ValueError,
        KeyError,
        TypeError,
        AttributeError,
    ) as exc:
        evidence["snapshot_error"] = type(exc).__name__
    return evidence


def test_pending_checkpoint_evidence_is_scoped_to_current_requests_and_voters(tmp_path):
    log = tmp_path / "metadata.log"
    log.write_bytes(b"addr time peer0~ svc elapsed 200 " + _OPERATOR + b'HTTP/1.1"\n')
    offset = log.stat().st_size
    with log.open("ab") as stream:
        stream.write(b"addr time peer1~ svc elapsed 503 " + _OPERATOR + b'HTTP/1.1"\n')
        stream.write(b"addr time peer0~ svc elapsed 200 " + _OWNER + b'HTTP/1.1"\n')

    class Cluster:
        metadata_admin_urls = ["one", "two"]
        metadata_tls_log = log

        def metadata_work_owner_once(self, **kwargs):
            return 0

        def metadata_snapshot_response(self, worker, **kwargs):
            assert worker == 0
            status = dict(group_id=42, local_voter=True, raft_term=8, private="hidden")
            response = requests.Response()
            response.status_code = 200
            response.json = lambda: {
                "stores": [
                    {"store_id": 4, "group_statuses": [status]},
                    {"store_id": 5, "group_statuses": [{**status, "group_id": 43}]},
                    {
                        "store_id": 6,
                        "group_statuses": [{**status, "local_voter": False}],
                    },
                ]
            }
            return response

    catalog = tmp_path / "catalog.log"
    catalog.write_bytes(b"managed checkpoint catalog deferred err=OldFailure\n")
    missing = tmp_path / "missing.log"
    offsets = [
        (catalog, _diagnostic_offset(catalog)),
        (tmp_path / "gone.log", 0),
        (missing, _diagnostic_offset(missing)),
    ]
    missing.write_bytes(catalog.read_bytes())
    with catalog.open("ab") as stream:
        stream.write(
            b"warning: managed checkpoint operator deferred err=MetadataMutationNotApplied\n"
            b"managed checkpoint catalog deferred err=ReadUnavailable budget_ms=10 elapsed_ms=3\n"
            b"managed checkpoint catalog deferred err=ReadUnavailable unexpected=hidden\n"
        )
    evidence = _pending_checkpoint_evidence(Cluster(), 42, offset, offsets)
    assert evidence["diagnostics"] == [
        b"operator deferred err=MetadataMutationNotApplied",
        b"catalog deferred err=ReadUnavailable budget_ms=10 elapsed_ms=3",
    ]
    assert evidence["responses"] == {1: (), 2: (b"503",)}
    assert set(evidence["voters"]) == {4}
    assert evidence["voters"][4]["raft_term"] == 8
    assert "hidden" not in str(evidence)
    Cluster.metadata_tls_log = tmp_path / "gone.log"
    assert (
        _pending_checkpoint_evidence(Cluster(), 42, offset, offsets)["log_error"]
        == "FileNotFoundError"
    )


def _resume_pending_checkpoint(invoke, action, previous, report, *, diagnose=None):
    """Retry a lost reply only after independently checking the full cursor."""
    assert action in ("start", "collect", "publish")
    for _ in range(3):
        observed = _observe_pending_checkpoint(invoke, action, previous, report)
        digest = _binary_hex(observed["next"]["pending_command"])
        pin = {key: observed[key] for key in ("binding", "generation")}
        report = invoke("retry", pin)
        if report.get("failure") is None:
            assert report["generation"] == observed["generation"] + 2
            assert _binary_hex(report["confirmed"]["command_sha256"]) == digest
            return report
        previous, action = observed, "retry"
    detail = f" {diagnose()}" if diagnose else ""
    pytest.fail(
        f"checkpoint {previous['next']['phase']} remains unconfirmed after three pinned retries{detail}"
    )


@pytest.mark.parametrize("phase", ["start", "collect", "publish"])
def test_checkpoint_operator_reopens_only_the_pinned_command(phase):
    before = {
        "binding": {"ref": {"data_group": 42}},
        "journal": {"sha256": "7b" * 32},
        "generation": 8,
        "next": {
            "generation": 8,
            "phase": phase,
            "paused": False,
            "pending_command": None,
            "receipts_sha256": [9] * 32,
        },
    }
    after = {
        **before,
        "generation": 9,
        "next": {**before["next"], "generation": 9, "pending_command": [5] * 32},
    }
    lost = {**after, "failure": "MetadataMutationOutcomeUnknown"}
    calls = []

    def invoke(action, body):
        assert body == {"binding": before["binding"], "generation": 9}
        calls.append(action)
        return (
            observed
            if action == "preview"
            else {"generation": 11, "confirmed": {"command_sha256": [5] * 32}}
        )

    for changed in (
        {"binding": {"ref": {"data_group": 43}}},
        {"generation": 10},
        {"journal": {"sha256": "72" * 32}},
        {"next": {**after["next"], "pending_command": [6] * 32}},
        {"next": {**after["next"], "receipts_sha256": [1] * 32}},
        {"next": {**after["next"], "paused": True}},
    ):
        calls.clear()
        observed = {**after, **changed}
        with pytest.raises(AssertionError):
            _resume_pending_checkpoint(invoke, phase, before, lost)
        assert calls == ["preview"]
    calls.clear()
    observed = after
    for pending in (None, [], [5] * 31, [0] * 32):
        invalid = {**lost, "next": {**after["next"], "pending_command": pending}}
        with pytest.raises(AssertionError):
            _resume_pending_checkpoint(invoke, phase, before, invalid)
    assert not calls
    assert _resume_pending_checkpoint(invoke, phase, before, lost)["generation"] == 11
    assert calls == ["preview", "retry"]
    if phase == "publish":
        retried = {**lost, "generation": 10, "next": {**lost["next"], "generation": 10}}

        def reopen(action, request):
            assert action == "preview"
            assert request == {"binding": after["binding"], "generation": 10}
            return {**retried, "failure": None}

        preview = _observe_pending_checkpoint(reopen, "retry", after, retried)
        assert preview["next"] == retried["next"]
        changed = {
            **retried,
            "next": {**retried["next"], "pending_command": [6] * 32},
        }
        with pytest.raises(AssertionError):
            _observe_pending_checkpoint(
                lambda *_: pytest.fail("a changed pin reached preview"),
                "retry",
                after,
                changed,
            )

    def again(action, body):
        generation = 9 + len(calls) // 2
        assert body == {"binding": before["binding"], "generation": generation}
        calls.append(action)
        if action == "retry" and generation == 10:
            return {"generation": 12, "confirmed": {"command_sha256": [5] * 32}}
        if action == "retry":
            generation += 1
        return {
            **after,
            "generation": generation,
            "next": {**after["next"], "generation": generation},
            "failure": None if action == "preview" else lost["failure"],
        }

    calls.clear()
    assert _resume_pending_checkpoint(again, phase, before, lost)["generation"] == 12
    assert calls == ["preview", "retry", "preview", "retry"]

    def changed_retry(action, body):
        result = again(action, body)
        if action == "retry":
            result["next"]["pending_command"] = [6] * 32
        return result

    calls.clear()
    with pytest.raises(AssertionError):
        _resume_pending_checkpoint(changed_retry, phase, before, lost)
    assert calls == ["preview", "retry"]

    def changed_confirmation(action, body):
        result = invoke(action, body)
        if action == "retry":
            result["confirmed"]["command_sha256"] = [6] * 32
        return result

    calls.clear()
    with pytest.raises(AssertionError):
        _resume_pending_checkpoint(changed_confirmation, phase, before, lost)
    assert calls == ["preview", "retry"]


@dataclass
class _Operator:
    """Pin the binding, high water mark and envelope outside the CLI's journal."""

    case: Replacement
    current: dict
    owner: str = "operator/managed-replacement"

    def __post_init__(self):
        root = self.case.cluster.root
        self.journal = root / "checkpoint-journal"
        self.keyring = root / "operator-keyring.json"
        self.pin = root / "operator-pin.json"
        self.archive_file = root / "published-archive.json"
        _write_keyring(self.keyring, "journal")
        self.ref = self.run("enroll", "start")["binding"]["ref"]

    def _invoke(self, command, request, *, responses=None):
        cluster = self.case.cluster
        listener = None
        if command not in ("enroll", "refresh", "preview"):
            worker = cluster.current_metadata_worker_id()
            listener = (
                worker,
                cluster.metadata_admin_urls[worker - 1],
                cluster.meta_control_urls[worker - 1],
            )
        if responses is not None:
            assert listener is not None
            log = cluster.metadata_tls_log
            offset = log.stat().st_size
        report = self.case._cli(
            command,
            request,
            listener=listener,
            arguments=(
                "--journal",
                str(self.journal),
                "--keyring",
                str(self.keyring),
                "--owner",
                self.owner,
            ),
        )
        if responses is not None:
            # A connection failure can produce the same CLI error. Require
            # this command's final responses, allowing for an earlier retry
            # during the read-only reservation inspection.
            assert wait_until(
                lambda: (
                    _operator_responses(log, offset, listener[0])[-len(responses) :]
                    == responses
                ),
                timeout_s=5,
                interval_s=0.1,
            ), (command, _operator_responses(log, offset, listener[0]))
        return report

    def require_pending_publication(self, action):
        assert action in ("publish", "retry")
        before = json.loads(self.pin.read_bytes())
        body = (
            {"current": self.current}
            if action == "publish"
            else {"binding": before["binding"]}
        )
        # Publish first inspects the live reservation and makes exactly two
        # identical attempts. An explicit stale retry bypasses inspection
        # and receives a single definitive refusal after the election.
        responses = (b"200", b"503", b"503") if action == "publish" else (b"409",)
        report = self._invoke(
            action, {**body, "generation": before["generation"]}, responses=responses
        )
        observed = _observe_pending_checkpoint(self._invoke, action, before, report)
        write_private_fixture(self.pin, observed)
        return observed["next"]["pending_command"]

    def run(self, action, phase, *, slot=None, **extra):
        initial = action == "enroll"
        previous = None if initial else json.loads(self.pin.read_bytes())
        observe = action in ("preview", "verify")
        body = (
            {"binding": previous["binding"]}
            if observe
            else {"current": self.current, **extra}
        )
        if previous:
            body["generation"] = previous["generation"]

        cluster = self.case.cluster
        offset = _diagnostic_offset(cluster.metadata_tls_log)
        logs = [(path, _diagnostic_offset(path)) for path in cluster.metadata_log_paths]
        result = self._invoke(action, body)
        if result.get("failure") == "MetadataMutationOutcomeUnknown":
            result = _resume_pending_checkpoint(
                self._invoke,
                action,
                previous,
                result,
                diagnose=lambda: _pending_checkpoint_evidence(
                    cluster, self.case.group, offset, logs
                ),
            )
        binding, cursor = result["binding"], result["next"]
        assert result.get("failure") is None
        assert (
            binding["voters"] == 3
            and int(binding["ref"]["data_group"]) == self.case.group
        )
        assert cursor["ref"] == binding["ref"] and not cursor["paused"]
        assert cursor.get("pending_command") is None and cursor.get("slot") == slot
        assert cursor["phase"] == phase, (action, cursor)
        assert result["generation"] == cursor["generation"] > 0
        if previous:
            assert previous["binding"] == binding
            assert previous["journal"] == result["journal"]
            if observe:
                assert previous["next"] == cursor
            elif action == "refresh":
                assert cursor["generation"] >= previous["generation"]
            else:
                assert cursor["generation"] > previous["generation"]
        else:
            envelope = result["journal"]
            assert envelope["key_dependency"]["member"] == self.owner
            assert envelope["wrapping_key_id"] == "journal"
            assert envelope["required_wal_cipher"] == "aes256-gcm"
            assert (
                envelope["sha256"]
                == hashlib.sha256(
                    (self.journal / "directory.key").read_bytes()
                ).hexdigest()
            )
        if action not in ("enroll", "refresh", "preview"):
            assert result["confirmed"]["ref"] == binding["ref"]
        if action == "verify":
            # Use the independently pinned preview, before accepting any
            # evidence from online verification into the operator's state.
            _require_archive_dependencies(result, journal=previous["journal"])
        else:
            assert result.get("archive_dependencies") is None
        write_private_fixture(
            self.pin,
            {key: result[key] for key in ("generation", "binding", "journal", "next")},
        )
        return result

    def confirm(self, messages, part, nodes, staged):
        phase, following = (
            ("install", "collect") if part == "file" else ("approve", "publish")
        )
        for slot, node in enumerate(nodes, start=1):
            last = slot == len(nodes)
            result = self.run(
                "confirm_slot",
                following if last else phase,
                slot=None if last else slot + 1,
            )
            progress = result["confirmed"]
            assert progress["observed"]
            receipt = progress["receipt"]
            assert receipt["slot"] == {"index": slot, "part": part}
            assert receipt["recipient"]["node"] == node
            if node in staged:
                assert receipt["recipient"] == staged[node]
            assert receipt["evidence_sha256"] == messages[node]["command_sha256"]

    def verify(self, floor):
        # The authenticated journal supplies the observed archive. Verification
        # reads the live policy and compares it with that archive. Starting an
        # activation here could instead create a new floor on a stale catalog.
        archived = json.loads(self.archive_file.read_bytes())
        self.run("preview", "verify")
        progress = self.run("verify", "verify")["confirmed"]
        _require_archive(progress, archived, floor)
        return progress["published"]["revision"]


def _require_archive_dependencies(report, *, journal):
    with pytest.MonkeyPatch.context() as patch:
        patch.syspath_prepend(str(REPO_ROOT.parent / "scripts"))
        from recovery.checkpoint_archive import checkpoint_archive_dependencies

    dependencies = checkpoint_archive_dependencies(report, journal=journal)
    progress = report["confirmed"]
    revision = progress["published"]["revision"]
    decision = progress["decision"]
    # This replacement archives exactly one pair. Keep both uses even though
    # their manifests share a transfer key, separate from disk and journal.
    assert [(dep.role, dep.key_reference, dep.member) for dep in dependencies] == [
        (
            role,
            _TRANSFER_KEY_ID,
            f"revision-{revision}/{role}/{_binary_hex(seal['manifest_sha256'])}",
        )
        for role, seal in (
            ("checkpoint_source", decision["sealed"]),
            ("checkpoint_converted", decision["target"]["converted"]),
        )
    ]
    for dep in dependencies:
        assert dep.scope == "directory_key"
        assert dep.ciphers == {"aes256-gcm"}
        assert dep.envelope is not None and dep.envelope.role == "raft_manifest"
        assert dep.envelope.key_reference == _TRANSFER_KEY_ID


def _require_archive(progress, archive, floor):
    assert progress["observed"] is True
    assert progress["decision"] == archive["decision"]
    assert progress["installed"] == progress["approvals"] == 3
    assert progress["published"] == floor
    assert type(progress["published"]["revision"]) is int
    assert progress["published"]["revision"] == archive["archive"]["revision"]
    assert progress["checksum"] == archive["archive"]["checksum"]


def test_checkpoint_operator_observes_only_the_pinned_live_policy(tmp_path):
    floor = {"scope": {"data_group": 42}, "cohort": [3] * 32, "revision": 88}
    decision = {"predecessor": {"revision": 45}}
    archive = {"decision": decision, "archive": {"revision": 88, "checksum": [7] * 32}}
    progress = {
        "observed": True,
        "published": floor,
        "decision": decision,
        "installed": 3,
        "approvals": 3,
        "checksum": archive["archive"]["checksum"],
    }

    class Observer:
        archive_file = tmp_path / "archive.json"

        def run(self, action, phase):
            calls.append((action, phase))
            return {"confirmed": observed} if action == "verify" else {}

    operator = Observer()
    write_private_fixture(operator.archive_file, archive)
    calls = []
    observed = progress
    assert _Operator.verify(operator, floor) == 88
    assert calls == [("preview", "verify"), ("verify", "verify")]
    for mismatch in (
        {"published": None},
        {"published": dict(floor, scope={"data_group": 43})},
        {"published": dict(floor, cohort=[4] * 32)},
        {"published": dict(floor, revision=45)},
        {"published": dict(floor, revision=89)},
        {"published": dict(floor, revision=88.0)},
        {"observed": False},
        {"approvals": 2},
        {"checksum": [8] * 32},
    ):
        calls.clear()
        observed = progress | mismatch
        with pytest.raises(AssertionError):
            _Operator.verify(operator, floor)
        assert calls == [("preview", "verify"), ("verify", "verify")]


@dataclass(frozen=True, repr=False)
class _PublishedCheckpoint:
    floor: dict
    sealed: int
    membership_exit: int
    converted: int
    previous_revision: int

    @classmethod
    def confirmed(cls, published):
        # This is the decision already matched against the approvals, archive
        # and every completed install, including a superseding election.
        decision = published["decision"]
        checkpoint = cls(
            published["published"],
            decision["sealed"]["cut"]["index"],
            decision["membership"]["exit_index"],
            decision["target"]["converted"]["cut"]["index"],
            decision["predecessor"]["revision"],
        )
        assert (
            0
            < checkpoint.sealed
            < checkpoint.membership_exit
            <= checkpoint.converted
            < 2**64
        )
        assert 0 < checkpoint.previous_revision < checkpoint.floor["revision"] < 2**64
        return checkpoint

    def after(self, previous):
        # _ready requires an index strictly above its argument. Opening at
        # the converted checkpoint itself is sufficient on the first restart.
        return max(previous, self.converted - 1)

    def positions(self):
        return {
            "sealed": self.sealed,
            "membership_exit": self.membership_exit,
            "converted": self.converted,
            "previous_revision": self.previous_revision,
        }


def test_managed_reopen_requires_the_archived_successor_cut():
    published = {
        "published": {"revision": 19},
        "decision": {
            "predecessor": {"revision": 17},
            "sealed": {"cut": {"index": 31}},
            "membership": {"exit_index": 45},
            "target": {"converted": {"cut": {"index": 48}}},
        },
    }
    checkpoint = _PublishedCheckpoint.confirmed(published)
    assert checkpoint.after(31) == 47
    assert checkpoint.after(48) == 48
    assert checkpoint.after(52) == 52
    assert checkpoint.positions() == {
        "sealed": 31,
        "membership_exit": 45,
        "converted": 48,
        "previous_revision": 17,
    }
    for invalid in (31, 49):
        published["decision"]["membership"]["exit_index"] = invalid
        with pytest.raises(AssertionError):
            _PublishedCheckpoint.confirmed(published)


class _Change:
    def __init__(self, case):
        self.case = case
        self.source = case.seal()
        plan = case.owner(
            case.donor,
            {
                "plan": {
                    "sealed": self.source["seal"],
                    "outgoing_node": case.outgoing,
                    "incoming_store": case.incoming,
                }
            },
        )["current"]
        assert plan["sealed"] == self.source["seal"]
        assert plan["predecessor"]["revision"] == int(case.policy["policy_revision"])
        # Placement generation zero belongs to a newly created table.
        # Membership consumes a separate, strictly later generation.
        initial = int(plan["previous"]["scope"]["transition_generation"])
        assert initial == 0
        assert int(plan["membership"]["generation"]) > initial
        self.successors = tuple(
            case.incoming if n == case.outgoing else n for n in case.voters
        )
        self.survivors = tuple(n for n in case.voters if n != case.outgoing)
        for role, expected in (
            ("previous", case.voters),
            ("successor", self.successors),
        ):
            _require_activation_roster(case.cluster, plan[role], expected)
        self.operator = _Operator(case, plan)
        self.ref = self.operator.ref

    def step(self, node, action, value=None):
        request = {"ref": self.ref, "action": {action: {} if value is None else value}}
        return self.case.owner(node, {"step": request})

    def rejected(self, node, action, value, status):
        # Only an explicit owner rejection counts. The CLI groups several
        # errors and lost responses under the same unknown outcome.
        cluster = self.case.cluster
        offset = cluster.cohort_tls_log.stat().st_size
        index = cluster.data_node_ids.index(node)
        peer = len(cluster.data_raft_ports) + index
        log = cluster.data_log_paths[index]
        start = log.stat().st_size
        with pytest.raises(
            pytest.fail.Exception, match=f"{action} on node {node} failed"
        ):
            self.step(node, action, value)
        rejected_by = wait_until(
            lambda: _listeners(cluster, _OWNER, offset=offset, status=status),
            timeout_s=10,
            interval_s=0.1,
        )
        assert rejected_by == {f"peer{peer}~".encode()}, (
            node,
            action,
            status,
            _checkpoint_responses(cluster.cohort_tls_log, offset, peer, _OWNER),
            _owner_failure(log, action, start),
        )

    def status(self, node, action="status", value=None):
        result = self.step(node, action, value)["status"]
        assert result["node"] == node
        role = (
            "incoming"
            if node == self.case.incoming
            else "outgoing"
            if node == self.case.outgoing
            else "survivor"
        )
        assert result["role"] == role
        return result

    def converge(self, nodes, index, *, phase=None):
        """Drive nothing while awaiting a single durable private Raft cut."""
        last = {}

        def check():
            nonlocal last
            last = {node: self.status(node) for node in nodes}
            assert all(s["mounted"] for s in last.values())
            positions = {(s["leader"], s["term"], s["applied"]) for s in last.values()}
            if len(positions) == 1:
                leader, term, applied = positions.pop()
                if (
                    leader in self.successors
                    and leader in last
                    and term > 0
                    and applied >= index
                    and (phase is None or last[leader]["replicated_phase"] == phase)
                ):
                    return leader, term, applied
            return None

        result = wait_until(check, timeout_s=60, interval_s=0.2)
        assert result, {
            n: (s["leader"], s["term"], s["applied"], s["replicated_phase"])
            for n, s in last.items()
        }
        return result

    def copy(self, node, converted=None):
        phase = "converted" if converted else "source"
        request = self.step(node, "start_" + phase, converted)["next"]
        offsets = {"projection": 0, "primary": 0}
        # A new four-root fixture has no earlier partial. Require both
        # encrypted components and bound the total bytes in this tiny table.
        for frame_index in range(64):
            assert request is not None
            part = request["component"]
            assert request["offset"] == offsets[part]
            frame = self.step(
                self.case.donor, "fetch", {"phase": phase, "request": request}
            )["chunk"]
            assert frame["request"] == request
            assert request["recipient"] == node
            if frame_index == 0:
                # The first bad frame must not move the durable offset.
                data = frame["data"]
                changed = ("B" if data[0] == "A" else "A") + data[1:]
                self.rejected(node, "receive", dict(frame, data=changed), b"403")
                assert self.step(node, "start_" + phase, converted)["next"] == request
            size = len(frame["data"]) * 6 // 8  # unpadded base64
            assert 0 < size <= 1024 * 1024
            offsets[part] += size
            request = self.step(node, "receive", frame)["next"]
            if not converted and frame_index == 0:
                # Drop the receiver's entire in-memory session after one
                # synced write. Recover the cursor from disk, without replaying
                # the frame or erasing the reserved successor generation.
                assert request is not None
                assert self.step(node, "close") == {"done": True}
                reopened = self.status(node)
                assert not reopened["listening"] and not reopened["mounted"]
                assert self.step(node, "start_source")["next"] == request
            if request is None:
                assert min(offsets.values()) > 0
                return
        pytest.fail("managed checkpoint relay exceeded 64 frames")

    def propose(self, phase, leader, term, applied):
        """Repeat only an explicitly unsubmitted turn on the same cut."""
        for _ in range(4):
            reply = self.step(leader, "advance")["advance"]
            if "proposed" in reply:
                assert reply.keys() == {"proposed"}
                position = reply["proposed"]
                assert position["term"] == term and position["index"] > applied
                return position
            assert reply == {
                "waiting": {
                    "phase": phase,
                    "leader": leader,
                    "term": term,
                    "applied": applied,
                }
            }
            assert self.converge((leader,), applied, phase=phase) == (
                leader,
                term,
                applied,
            )
        pytest.fail(f"replication did not hold for {phase} admission")

    def join(self):
        case = self.case
        self.operator.run(
            "start", "install", slot=1, source_manifest=self.source["manifest"]
        )
        for node in case.cluster.data_node_ids:
            initial = self.status(node)
            assert not initial["mounted"] and not initial["listening"]
        # A proposed change must have a surviving leader. A majority of
        # originals can elect one before the outgoing private host opens.
        for node in self.survivors:
            assert self.status(node, "open")["mounted"]
        floor = int(self.source["seal"]["cut"]["index"])
        self.converge(self.survivors, floor + 1)
        assert self.status(case.outgoing, "open")["mounted"]
        leader, term, applied = self.converge(case.voters, floor + 1, phase="learner")
        learner = self.propose("learner", leader, term, applied)
        self.converge(case.voters, learner["index"])
        initial_recipient = self.status(case.incoming)["recipient"]
        self.copy(case.incoming)
        recipient = self.status(case.incoming)["recipient"]
        # Reopening can issue a fresh signature over the same reserved plan.
        for field_name in ("ref", "reporter", "wrapping_sha256"):
            assert recipient[field_name] == initial_recipient[field_name]
        assert recipient["catalog_revision"] >= initial_recipient["catalog_revision"]
        assert recipient["offer"]["plan"] == initial_recipient["offer"]["plan"]
        # The file relay includes an interrupted receive and can outlast
        # a term. Sample the current leader before capturing its WAL suffix.
        leader, term, applied = self.converge(case.voters, learner["index"])
        cut = self.step(leader, "capture", recipient)["cut"]
        assert cut["ref"] == self.ref and cut["leader"]["node"] == leader
        assert cut["leader"]["term"] == term
        assert cut["plan"] == recipient["offer"]["plan"]
        assert cut["recipient_reporter"] == recipient["reporter"]
        assert cut["leader"]["applied_index"] >= applied
        assert self.status(case.incoming, "listen", cut)["listening"]
        assert self.step(leader, "send", {"recipient": recipient, "cut": cut}) == {
            "done": True
        }
        imported = self.status(case.incoming, "import_learner")
        assert imported["mounted"] and not imported["listening"]
        positions = {}
        for phase in ("joint", "exit"):
            leader, term, applied = self.converge(case.cluster.data_node_ids, applied)
            for voter in self.successors:
                receipt = self.step(leader, "advance")["advance"]["acknowledged"]
                assert receipt == {"phase": phase, "node": voter}
            # Durable follower apply can precede its append response. Wait for
            # leader-side replication without replaying an advance request.
            ready = self.converge((leader,), applied, phase=phase)
            assert ready == (leader, term, applied)
            position = self.propose(phase, leader, term, applied)
            positions[phase] = position
            applied = position["index"]
        leader, _, _ = self.converge(self.successors, applied)
        assert self.step(leader, "advance")["advance"] == {"exited": {}}
        return positions

    def install(self, node, seal):
        staged = None

        def submit():
            nonlocal staged
            result = self.step(node, "install", seal)
            if "staged" in result:
                # A successful local open is not a committed receipt. Only
                # this explicit not-submitted response permits another turn.
                assert result.keys() == {"staged"}
                candidate = result["staged"]
                assert candidate["node"] == node
                assert candidate["slot"] == self.successors.index(node) + 1
                if staged is not None:
                    assert staged == candidate
                staged = candidate
                return None
            progress = result["progress"]
            assert progress["ref"] == self.ref
            if staged is not None:
                self.staged[node] = staged
            return progress

        committed = wait_until(submit, timeout_s=60, interval_s=0.25)
        assert committed is not None, ("install awaiting committed file report", node)
        return committed

    def prepare_files(self):
        positions = self.join()
        donor = self.case.donor
        converted = self.step(donor, "convert")["sealed"]
        seal = converted["seal"]
        assert seal["cut"]["donor"] == donor
        assert seal["cut"]["index"] >= positions["exit"]["index"]
        assert (
            _binary_hex(seal["manifest_sha256"])
            == hashlib.sha256(
                bytes.fromhex(_binary_hex(converted["manifest"]))
            ).hexdigest()
        )
        for node in self.successors:
            if node != donor:
                self.copy(node, converted)
        self.staged = {}
        installed = {n: self.install(n, seal) for n in self.successors}
        return positions, converted, installed

    def pin_during_election(self, decision):
        """Hold exactly one fixture process until mixed-term preflight rejects."""
        cluster = self.case.cluster
        cut = decision["cut"]
        voter = cut["leader"]
        assert voter in self.successors
        process = cluster.data_procs[cluster.data_node_ids.index(voter)]
        assert process.poll() is None
        process.send_signal(signal.SIGSTOP)
        try:
            status = wait_until(
                lambda: os.waitpid(process.pid, os.WUNTRACED | os.WNOHANG)[1],
                timeout_s=5,
                interval_s=0.05,
            )
            assert status and os.WIFSTOPPED(status), (voter, status)
            elected, _ = _ready(
                cluster,
                self.case.group,
                self.successors,
                after=decision["target"]["converted"]["cut"]["index"] - 1,
                ballot=cut,
                suspended=True,
            )
            assert elected != voter
            return self.operator.require_pending_publication("publish")
        finally:
            process.send_signal(signal.SIGCONT)

    def approve(self, positions, converted, installed, *, superseding=None):
        seal = converted["seal"]
        leader, term, _ = self.converge(self.successors, seal["cut"]["index"])
        response = self.step(leader, "ballot")["ballot"]
        ballot = response["ballot"]
        decision = ballot["decision"]
        assert ballot["converted_manifest"] == converted["manifest"]
        assert decision["sealed"] == self.source["seal"]
        assert decision["target"]["converted"] == seal
        cut = decision["cut"]
        assert (cut["leader"], cut["leader_term"]) == (leader, term)
        assert cut["cohort"] == seal["cut"]["cohort"]
        assert cut["catalog_revision"] == response["current"]["catalog_revision"]
        for phase, position in positions.items():
            for field_name in ("term", "index"):
                assert (
                    decision["membership"][phase + "_" + field_name]
                    == position[field_name]
                )
        op = self.operator
        op.current = response["current"]
        _require_activation_roster(
            self.case.cluster, op.current["successor"], self.successors
        )

        # File receipts do not guarantee metadata has seen the post-exit
        # Raft reports required for this exact ballot. Observe before submit.
        def require_ballot():
            _ready(
                self.case.cluster,
                self.case.group,
                self.successors,
                after=seal["cut"]["index"] - 1,
                ballot=cut,
            )

        if superseding is None:
            op.run("refresh", "install", slot=1)
        else:
            prior, prior_approvals, pending = superseding
            old_cut = prior["cut"]
            assert decision == {**prior, "cut": cut}
            assert cut["leader_term"] > old_cut["leader_term"]
            assert cut["catalog_revision"] >= old_cut["catalog_revision"]
            assert cut["nonce"] != old_cut["nonce"]
            require_ballot()
            # A late refusal of the exact prior publication cannot clear
            # the authenticated outbox. The CLI must reopen it unchanged.
            assert op.require_pending_publication("retry") == pending
            observed = op.run("supersede", "install", slot=1, ballot=ballot)[
                "confirmed"
            ]
            assert observed["observed"] and observed["decision"] == decision
            assert observed["installed"] == 3 and observed["approvals"] == 0
            assert observed.get("published") is None
            assert observed.get("checksum") is None
            assert observed["collected_sha256"] != observed["command_sha256"]

        op.confirm(installed, "file", self.successors, self.staged)
        require_ballot()
        collected = op.run("collect", "approve", slot=1, ballot=ballot)["confirmed"]
        assert collected["decision"] == decision and collected["installed"] == 3
        if superseding is not None:
            digest = collected.get("collected_sha256") or collected["command_sha256"]
            assert observed["collected_sha256"] == digest
        approvals = {n: self.step(n, "approve")["progress"] for n in self.successors}
        for node, approval in approvals.items():
            assert approval["decision"] == decision
            if superseding is not None:
                assert (
                    approval["command_sha256"]
                    != prior_approvals[node]["command_sha256"]
                )
        op.confirm(approvals, "approval", self.successors, self.staged)
        # Approval and per-slot confirmation span multiple RPCs. Check the
        # leader again before first submission. Once submitted, the pinned
        # retry must be able to observe a committed archive after a handoff.
        require_ballot()
        return decision, approvals

    def publish_during_sql(self):
        """Admit unrelated session updates during the signed publication."""
        import psycopg

        cluster = self.case.cluster
        start = Barrier(2, timeout=15)

        def publish():
            start.wait()
            return self.operator.run("publish", "verify")

        # Use the same gateway as the operator. Native command admission
        # and completion advance the catalog even for a read-only statement.
        with (
            psycopg.connect(
                host=cluster.host,
                port=cluster.pgwire_ports[cluster.wait_for_metadata_work_owner()],
                dbname="default",
                user=_ADMIN[0],
                password=_ADMIN[1],
                autocommit=True,
                connect_timeout=10,
            ) as session,
            ThreadPoolExecutor(max_workers=1) as pool,
        ):
            result = pool.submit(publish)
            start.wait()
            for count in range(1, 33):
                assert session.execute("SELECT 1", prepare=False).fetchone() == (1,)
                if result.done():
                    break
            self.publication_queries = count
            return result.result()

    def publish(self, *, supersede=False):
        positions, converted, installed = self.prepare_files()
        decision, approvals = self.approve(positions, converted, installed)
        if supersede:
            pending = self.pin_during_election(decision)
            original = decision
            decision, _ = self.approve(
                positions,
                converted,
                installed,
                superseding=(original, approvals, pending),
            )
            self.election_terms = (
                original["cut"]["leader_term"],
                decision["cut"]["leader_term"],
            )
        seal = converted["seal"]
        op = self.operator
        report = op.run("publish", "verify") if supersede else self.publish_during_sql()
        published = report["confirmed"]
        floor = published["published"]
        assert floor["scope"] == decision["predecessor"]["scope"]
        assert floor["scope"]["data_group"] == self.case.group
        assert _binary_hex(floor["scope"]["metadata_incarnation"]) == _binary_hex(
            self.case.cluster.catalog_incarnation
        )
        assert floor["cohort"] == seal["cut"]["cohort"]
        assert type(floor["revision"]) is int
        assert 0 < decision["predecessor"]["revision"] < floor["revision"] < 2**64
        assert published["decision"] == decision and published["checksum"]
        archive = {
            "decision": decision,
            "archive": {
                "revision": floor["revision"],
                "checksum": published["checksum"],
            },
        }
        write_private_fixture(op.archive_file, archive)
        op.verify(floor)
        # Both rosters are authenticated but only the successor names the
        # incoming root. Supplying the predecessor must leave it untouched.
        self.rejected(
            self.case.incoming,
            "finish",
            dict(archive, roster=op.current["previous"]),
            b"409",
        )
        for node in (self.case.outgoing, *self.successors):
            role = "successor" if node == self.case.incoming else "previous"
            finish = dict(archive, roster=op.current[role])
            progress = self.step(node, "finish", finish)["progress"]
            assert progress["ref"] == self.ref
            _require_archive(progress, archive, floor)
            # A lost final reply can be recovered after private owner close.
            _require_archive(
                self.step(node, "finish", finish)["progress"], archive, floor
            )
        return _PublishedCheckpoint.confirmed(published)


def test_proposal_only_repeats_an_explicit_wait_on_the_same_raft_cut():
    class Driver:
        def __init__(self, first):
            self.first = first
            self.calls = 0
            self.checks = 0

        def step(self, node, action):
            assert (node, action) == (6, "advance")
            self.calls += 1
            if self.calls == 1:
                if self.first is None:
                    raise TimeoutError
                return {"advance": self.first}
            return {"advance": {"proposed": {"term": 7, "index": 43}}}

        def converge(self, nodes, applied, *, phase):
            assert (nodes, applied, phase) == ((6,), 42, "joint")
            self.checks += 1
            return 6, 7, 42

    cut = {"phase": "joint", "leader": 6, "term": 7, "applied": 42}
    fresh = Driver({"waiting": cut})
    assert _Change.propose(fresh, "joint", 6, 7, 42) == {"term": 7, "index": 43}
    assert (fresh.calls, fresh.checks) == (2, 1)
    for first in (None, {"waiting": dict(cut, term=8)}, {"acknowledged": {}}):
        driver = Driver(first)
        with pytest.raises(TimeoutError if first is None else AssertionError):
            _Change.propose(driver, "joint", 6, 7, 42)
        assert (driver.calls, driver.checks) == (1, 0)


def _audit_stopped_successors(case):
    markers = [
        raw
        for row in case.rows.values()
        for raw in embedded_markers(row["notes"].encode())
    ]
    for node in case.cluster.data_node_ids:
        volume = case.cluster._data_volume(node)
        staging = volume / f"data-{node}-replicas" / "managed-checkpoint-staging"
        if staging.exists():
            assert staging.is_dir() and not any(staging.iterdir())
        # Include the outgoing voter and any retained or staged siblings.
        assert_voter_no_cleartext(volume, node, markers)


def test_stopped_successors_cover_retained_payloads_and_staging(tmp_path):
    import base64
    from types import SimpleNamespace

    cluster = SimpleNamespace(
        data_node_ids=(4, 5, 6, 7),
        _data_volume=lambda node: tmp_path / str(node),
    )
    for node in cluster.data_node_ids:
        replica = cluster._data_volume(node) / f"data-{node}-replicas"
        replica.mkdir(parents=True)
        (replica / "store").write_bytes(b"opaque")
    notes = "protected-" + secrets.token_hex(24)
    case = SimpleNamespace(cluster=cluster, rows={"visit-d": {"notes": notes}})
    _audit_stopped_successors(case)
    retained = cluster._data_volume(5) / "data-5-retained"
    retained.write_bytes(base64.b64encode(b"XX" + notes.encode() + b"suffix"))
    with pytest.raises(AssertionError, match="cleartext found"):
        _audit_stopped_successors(case)
    retained.write_bytes(b"opaque")
    staging = replica / "managed-checkpoint-staging"
    staging.mkdir()
    (staging / "unfinished").touch()
    with pytest.raises(AssertionError):
        _audit_stopped_successors(case)


def _reopen_successors(case, change, checkpoint, *, after):
    floor = checkpoint.floor
    cluster = case.cluster
    cluster.cold_restart_data_voters(
        before_start=lambda: _audit_stopped_successors(case)
    )
    assert wait_until(cluster.all_data_nodes_registered, timeout_s=60)
    leader, applied = _ready(
        cluster, case.group, change.successors, after=checkpoint.after(after)
    )
    route = wait_until(
        lambda: cluster.catalog_read(
            {
                "managed_table_point_route": {
                    "target": {"table": _TABLE},
                    "key_hex": b"visit-a".hex(),
                    "require_serving": True,
                }
            }
        ),
        timeout_s=30,
    )
    assert route and route["cohort_digest"] == floor["cohort"]
    assert int(route["range"]["group_id"]) == case.group
    assert route["scope"]["table_id"] == case.route["scope"]["table_id"]
    assert route["primary_policy"] == case.route["primary_policy"]
    assert tuple(int(m["node_id"]) for m in route["replicas"]) == change.successors
    for replica in route["replicas"]:
        _require_enrolled_root(cluster, replica)
    assert route["publication"].get("grant_revision", 1) == case.route[
        "publication"
    ].get("grant_revision", 1)
    assert (
        route["publication"]["installation"]
        != case.route["publication"]["installation"]
    )
    # Registration can precede replay. Verify the archive against the
    # serving installation after every successor reports the new cut.
    revision = change.operator.verify(floor)
    for node in cluster.data_node_ids:
        root = cluster._data_volume(node) / f"data-{node}-replicas"
        assert not list((root / "managed-checkpoint-staging").iterdir())
    return leader, applied, route["publication"]["installation"], revision


@pytest.mark.skipif(os.name != "posix", reason="requires a pausable local Raft voter")
def test_managed_checkpoint_supersede_cold_reopen(
    managed_checkpoint_replacement, record_property
):
    """A real election must fence a pinned publish on either metadata backend."""
    case = managed_checkpoint_replacement
    change = _Change(case)
    checkpoint = change.publish(supersede=True)
    floor = checkpoint.floor
    case.cluster.cold_restart_metadata_voters()
    _, applied, _, revision = _reopen_successors(
        case, change, checkpoint, after=case.applied
    )
    assert revision == floor["revision"]
    for node in change.successors:
        case.check_rows(node)
    record_property(
        "managed_checkpoint_supersession",
        json.dumps(
            {
                "catalog": case.cluster.backend,
                "group": case.group,
                "successors": change.successors,
                "terms": change.election_terms,
                **checkpoint.positions(),
                "published_revision": floor["revision"],
                "cold_revision": revision,
                "cold_applied": applied,
            }
        ),
    )


def test_managed_checkpoint_replacement_cold_reopen(
    managed_checkpoint_replacement, record_property
):
    case = managed_checkpoint_replacement
    # The operator may have sampled both followers before choosing the
    # surviving donor. A second, unselected seal has its own local key
    # dependency even when it describes the same committed log position.
    leader, _ = _ready(case.cluster, case.group, case.voters)
    alternate = next(n for n in case.voters if n not in (case.donor, leader))
    unselected = replace(case, donor=alternate).seal()
    change = _Change(case)
    assert int(unselected["seal"]["cut"]["index"]) <= int(
        change.source["seal"]["cut"]["index"]
    )
    checkpoint = change.publish()
    floor = checkpoint.floor
    cluster = case.cluster
    cluster.cold_restart_metadata_voters()

    leader, applied, installation, first_revision = _reopen_successors(
        case, change, checkpoint, after=case.applied
    )
    # Verify both the transferred prefix and a normal write made through
    # the published successor. The incoming voter must enforce the same
    # field grant as the survivors, including after its local revocation.
    new = {"visits": 4, "notes": "protected-" + secrets.token_hex(24)}
    response = requests.post(
        cluster.data_api_urls[cluster.data_node_ids.index(leader)] + _PATH + "/batch",
        json={"inserts": {"visit-d": new}},
        auth=case.auth,
        timeout=15,
    )
    assert response.status_code == 201 and response.json()["inserted"] == 1
    case.rows["visit-d"] = new
    for node in change.successors:
        case.check_rows(node)
    change.operator.verify(floor)
    for node in change.successors:
        origin = cluster.data_urls[cluster.data_node_ids.index(node)]
        requests.delete(
            origin + f"/auth/v1/users/{case.auth[0]}/roles",
            auth=_ADMIN,
            params={"role": _ROLES[2]},
            timeout=10,
        ).raise_for_status()
    for node in change.successors:
        case.check_rows(node, revoked=True)
    change.operator.verify(floor)

    # A second cold open must retain the post-transfer write, the same
    # successor installation, and each listener's durable role revocation.
    _, confirmed, reopened, second_revision = _reopen_successors(
        case, change, checkpoint, after=applied
    )
    assert reopened == installation
    revoked = []
    for node in change.successors:
        case.check_rows(node, revoked=True)
        revoked.append(node)
    # Publish only observations from completed checks. Never include owner
    # manifests, the grant, any row value, or a credential in the report.
    record_property(
        "managed_checkpoint_replacement",
        json.dumps(
            {
                "catalog": cluster.backend,
                "group": case.group,
                "previous": case.voters,
                "successors": change.successors,
                "source": case.donor,
                "alternate": alternate,
                "publication_queries": change.publication_queries,
                **checkpoint.positions(),
                "cold_applied": [applied, confirmed],
                "successor_revision": floor["revision"],
                "cold_revisions": [first_revision, second_revision],
                "revoked": revoked,
                "rows": len(case.rows),
            }
        ),
    )
