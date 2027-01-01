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

"""Qualify retained UNLOGGED restore evidence after a physical root change."""

import json
import signal
import subprocess
import threading
import uuid
from contextlib import ExitStack
from urllib.parse import urlsplit

import pytest
import requests
from conftest import AUTH_BOOTSTRAP_PASSWORD, E2E_BACKUP_CONNECTION
from helpers import wait_until
from test_backup_restore import (
    ThreeByThreeBackupCluster,
    _backup_entry_public_name,
    _wait_for_terminal_restore_job,
)
from test_backup_restore import three_by_three_backup_cluster as _cluster_fixture
from test_managed_raft_upgrade import record_traffic
from test_sql_boot_enrollment import _boot_observation, _catalog_read, _sql

three_by_three_backup_cluster = _cluster_fixture


def _schema_scope(path, status, body):
    # The admission disappears on publication. Keep only its digest, so the
    # terminal query uses the engine's scope without reimplementing the codec.
    if (
        path != "/internal/v1/system-catalog"
        or status != 200
        or b'"empty_target"' not in body
        or b'"schema_only_snapshot"' not in body
    ):
        return None
    admission = json.loads(body).get("empty_target")
    if not admission or "schema_only_snapshot" not in admission["origin"]:
        return None
    return bytes(admission["scope_digest"])


class _PredecessorGate:
    """Lose cutover approval or the subsequent successful owner receipt."""

    path = "/internal/v1/catalog/restore-staging-authority"

    def __init__(self, operation="new"):
        self.operation = operation
        self.after_fence = operation == "cancel-fenced"
        self.owner = None
        self.table = None
        self.plan = None
        self.digest = None
        self.reopened = threading.Event()
        self.revision = 0
        self.request = threading.local()
        self.lock = threading.Lock()
        self.cutover = threading.Event()
        self.close_reply = threading.Event()
        self.canceling = threading.Event()

    def select(self, path, body):
        # The proxy calls select and reply on the same handler thread. Keep
        # only the plan ID for this one owner, never the request or response.
        self.request.plan = None
        if self.owner and path == self.path:
            authority = json.loads(body)
            if (
                (authority.get("node_id"), authority.get("owner_group")) == self.owner
                and authority.get("include_plan")
                and authority.get("receipt") is None
                and authority.get("rewrite_donor") is None
            ):
                self.request.plan = bytes(authority["plan_id"])
        return False

    def reply(self, path, status, payload):
        if path != self.path or status != 200 or self.request.plan is None:
            return
        response = json.loads(payload)
        progress = response.get("progress")
        plan = self.request.plan
        if (
            not progress
            or not response.get("job_json")
            or response["node_id"] != self.owner[0]
            or bytes(response["plan_id"]) != plan
        ):
            return
        with self.lock:
            if self.plan is None and progress["state"] == "cutover":
                self.plan, self.revision = plan, progress["revision"]
                if self.after_fence:
                    job = json.loads(response["job_json"])
                    self.digest = bytes(job["plan_digest"])
                else:
                    self.cutover.set()
            if plan != self.plan:
                return
            if (
                progress["state"] == "canceling"
                and progress["revision"] > self.revision
            ):
                self.canceling.set()
            if self.after_fence or progress["state"] != "cutover":
                return
        # Hold the approved read while the client cancels. Lose its reply
        # on every metadata route, including a retry of that stale phase.
        self.close_reply.wait(timeout=10)
        raise ConnectionResetError

    def select_owner(self, path, body):
        self.request.delivery = None
        if not self.owner:
            return False
        node, group = self.owner
        # The routed name is physical. Match the logical destination by
        # its immutable table ID in the fence below.
        prefix = f"/internal/v1/groups/{group}/tables/"
        suffix = "/restore-parent-activation"
        if not path.startswith(prefix) or not path.endswith(suffix):
            return False
        name = path[len(prefix) : -len(suffix)]
        if not name or "/" in name:
            return False
        request = json.loads(body)
        native = request.get("native_owner") or {}
        fence = request["fence"]
        if (
            request.get("preparation") in ("stage", "cancel")
            and not request.get("acknowledge")
            and native.get("kind") == "unlogged"
            and native.get("owner_node_id") == node
            and fence["role"] == "backup_snapshot"
            and fence["peer_group_id"] == fence["owner_group_id"] == group
            and fence["namespace"]["table_id"] == self.table
        ):
            self.request.delivery = bytes(request["plan_id"]), request["preparation"]
        return False

    def owner_reply(self, _path, status, payload):
        if status != 200 or not self.request.delivery:
            return
        plan, action = self.request.delivery
        receipt = bytes(json.loads(payload)["receipt"])
        with self.lock:
            if plan != self.plan or len(receipt) != 32 or receipt != self.digest:
                return
            if action == "cancel":
                if self.canceling.is_set():
                    self.reopened.set()
                return
            self.cutover.set()
        # The owner has installed the fence. Lose the acknowledgement so
        # metadata must cancel a write that may have reached the old root.
        self.close_reply.wait(timeout=10)
        raise ConnectionResetError

    def cancel(self, control, accepted):
        assert accepted.status_code == 202
        job = accepted.json()
        try:
            assert self.cutover.wait(timeout=60), "no matching predecessor cutover"
            # metadata.restore_staging.idForAttempt uses two little-endian u64s.
            assert len(self.plan) == 16 and any(self.plan[8:]) and self.revision > 0
            assert int.from_bytes(self.plan[:8], "little") == int(job["job_id"])
            reply = control.s.delete(
                f"{control.url}/restore/jobs/{job['job_id']}", timeout=10
            )
            assert reply.status_code == 200
            requested = reply.json()
            assert requested["cancel_requested"]
        finally:
            self.close_reply.set()
        done = _wait_for_terminal_restore_job(control, accepted, timeout_s=90)
        for name in (
            "job_id",
            "idempotency_key",
            "created_at_ms",
            "backup_id",
            "scope",
        ):
            assert requested[name] == done[name] == job[name]
        assert done["phase"] == "cancelled" and done["cancel_requested"]
        assert done["scope"] == "cluster" and done["total_table_count"] == 1
        assert done["published_table_count"] == done["completed_table_count"] == 0
        assert self.canceling.is_set(), "no cancellation authority for predecessor"
        if self.after_fence:
            assert self.reopened.is_set(), "no matching owner cancellation receipt"


@pytest.fixture
def _predecessor_gate(request):
    gate = _PredecessorGate(getattr(request, "param", "new"))
    yield gate
    gate.close_reply.set()


@pytest.fixture
def _restore_scopes(monkeypatch, _predecessor_gate):
    observed = set()

    def observe(path, status, payload):
        _predecessor_gate.reply(path, status, payload)
        digest = _schema_scope(path, status, payload)
        if digest is not None:
            observed.add(digest)

    # Only the spare owner needs these callbacks. Never record traffic.
    original = ThreeByThreeBackupCluster._data_command
    routes = {}
    advertised = None
    with ExitStack() as cleanup:

        def command(cluster, index):
            nonlocal advertised
            args = original(cluster, index)
            if index == 0 and _predecessor_gate.after_fence:
                if advertised is None:
                    advertised, _ = record_traffic(
                        cleanup,
                        cluster.data_ports[index],
                        None,
                        deny=_predecessor_gate.select_owner,
                        before_reply=_predecessor_gate.owner_reply,
                        keep_alive=True,
                        record=False,
                    )
                args.extend(["--api-advertise-url", advertised])
            if index == 0 and not observed:
                for pos, arg in enumerate(args):
                    if arg != "--metadata-api":
                        continue
                    endpoint = args[pos + 1]
                    if endpoint not in routes:
                        routes[endpoint], _ = record_traffic(
                            cleanup,
                            urlsplit(endpoint).port,
                            None,
                            deny=_predecessor_gate.select,
                            before_reply=observe,
                            keep_alive=True,
                            record=False,
                        )
                    args[pos + 1] = routes[endpoint]
                assert set(routes) == set(cluster.metadata_admin_urls)
            return args

        monkeypatch.setattr(ThreeByThreeBackupCluster, "_data_command", command)
        yield observed


def _require_terminal(proof, publication, first, last, reset):
    """Join the original publication, last adoption and replacement image."""
    query = publication["request"]
    old, before, after = (item["binding"] for item in (first, last, reset))
    assert first["version"] == last["version"] == reset["version"] == 2
    assert first["kind"] == reset["kind"] == "initialized"
    assert first["identity"] == last["identity"]
    old_key, new_key = first["identity"], reset["identity"]
    assert old_key["root_incarnation"] != new_key["root_incarnation"]
    for name in ("store_id", "node_id", "metadata_incarnation"):
        assert old_key[name] == new_key[name]
    assert first["creation_scope"] == last["creation_scope"] == query["creation_scope"]
    assert old["table_id"] == before["table_id"] == query["table_id"]
    assert old["physical_root_incarnation"] == before["physical_root_incarnation"]
    if last != first:
        assert last["kind"] == "adopted"
        assert last["boot_generation"] == first["boot_generation"] + 1
    assert proof["initialized"] == first
    for field in ("creation_scope", "scope_digest", "group_id"):
        assert proof[field] == query[field]
    assert proof["publication_revision"] == publication["revision"] > 0

    # Loss is irreversible before the reset is published. Join the retained
    # fence to the signed image independently read from the live replacement.
    loss = proof["retirement"]["unlogged_loss_fenced"]
    assert (
        loss["metadata_group_id"]
        == proof["metadata_group_id"]
        == first["metadata_group_id"]
    )
    assert (
        loss["metadata_incarnation"]
        == proof["metadata_incarnation"]
        == old_key["metadata_incarnation"]
    )
    source = loss["source"]
    assert source["source_group_id"] == query["group_id"]
    assert source["before"] == last
    assert source["lost_boot_generation"] == reset["boot_generation"]
    assert source["lost_native_instance"] == after["native_instance"]
    assert reset["creation_scope"] == {
        "plan_id": loss["plan_id"],
        "plan_digest": loss["plan_digest"],
    }
    assert reset["creation_scope"] != query["creation_scope"]
    assert after["table_id"] != query["table_id"]
    assert after["physical_root_incarnation"] != old["physical_root_incarnation"]
    assert (
        after["descriptor"]["data_generation"]
        == old["descriptor"]["data_generation"] + 1
    )


def _replace_spare(cluster, slot, previous):
    """Replace only a stopped, unplaced native SQL owner in this fixture."""
    node = cluster.data_node_ids[slot]
    assert previous["node_id"] == previous["store_id"] == node
    assert cluster.data_procs[slot].poll() is not None
    leader = cluster.metadata_stable_leader_id(timeout_s=30)
    assert leader
    snapshot = cluster.metadata_snapshot_response(leader - 1, request_timeout_s=5)
    snapshot.raise_for_status()
    assert not snapshot.json()["placement_intents"]
    root = cluster._data_volume(node) / f"data-{node}-replicas"
    root.rename(root.with_name(root.name + ".retained"))
    proof = json.loads(
        subprocess.check_output(
            [
                cluster.cli_binary,
                "internal",
                "store-root",
                "proof",
                "--replica-root-dir",
                str(root),
                "--metadata-incarnation",
                cluster.catalog_incarnation,
                "--node-id",
                str(node),
                "--store-id",
                str(node),
                "--replaces-root",
                previous["root_incarnation"],
            ],
            timeout=20,
        )
    )
    successor = proof["identity"]
    assert proof["replaces_root"] == previous["root_incarnation"]
    assert proof["mldsa87"]["signature"]
    for name in ("metadata_incarnation", "node_id", "store_id"):
        assert previous[name] == successor[name]
    for name in ("root_incarnation", "public_key", "pq_key_id"):
        assert previous[name] != successor[name]
    # An identity lookup alone does not establish a succession link. Require
    # the enrollment reply before the replacement can start advertising.
    reply = requests.post(
        cluster.metadata_leader_public_url() + "/store-roots/enroll",
        auth=("admin", AUTH_BOOTSTRAP_PASSWORD),
        json=proof,
        timeout=20,
    )
    assert reply.status_code == 200
    assert reply.json() == successor
    return successor


def _require_signer(boot, enrolled):
    record = boot["record"]
    identity = record["identity"]
    assert identity["metadata_incarnation"] == enrolled["metadata_incarnation"]
    assert identity["node_id"] == enrolled["node_id"]
    assert identity["store_id"] == enrolled["store_id"]
    assert identity["root_incarnation"] == int(enrolled["root_incarnation"])
    assert bytes(identity["public_key"]).hex() == enrolled["public_key"]
    pin = bytes(boot["sql_binding_pq_key_id"])
    assert len(pin) == 32 and pin.hex() == enrolled["pq_key_id"]


def _require_restore_owner(record, source_image, source_table, selected):
    # UNLOGGED creation selects the first eligible host independently of the
    # gateway. A node-specific boot read alone does not establish eligibility.
    assert selected["registration_current"] and selected["record"] == record
    assert record["phase"] == "ready"
    assert source_image["version"] == 2 and source_image["kind"] == "initialized"
    assert source_image["identity"] == record["identity"]
    assert source_image["boot_generation"] == record["generation"]
    binding = source_image["binding"]
    assert binding["table_id"] == source_table
    assert binding["native_instance"] == record["instance"]
    descriptor = binding["descriptor"]
    assert descriptor["kind"] == "unlogged"
    assert descriptor["owner_node_id"] == record["node_id"]
    assert descriptor["owner_store_id"] == record["identity"]["store_id"]


def _schema_restore_job(cluster, api, source_table):
    repository = cluster.root / "unlogged-backup"
    repository.mkdir()
    destination = "recovered_cache"
    backup = {"backup_id": "schema", "location": repository.resolve().as_uri()}
    api.backup_table("original_cache", backup_format="native", **backup)
    manifest = json.loads((repository / "schema-metadata.json").read_bytes())
    assert manifest["table_id"] == source_table
    assert (
        manifest["format"] == "native" and manifest["content_policy"] == "schema_only"
    )
    assert manifest["persistence_kind"] == "unlogged"
    (shard,) = manifest["shards"]
    assert not shard["snapshot_path"]
    assert not shard.get("artifact_size_bytes") and not shard.get("artifact_sha256")

    # Distributed restore jobs need the catalog worker and its durable job store.
    control = type(api)(api.s, cluster.restore_url(timeout_s=30), None)
    accepted = api.s.post(
        f"{control.url}/tables/{destination}/restore",
        json={**backup, "connection": E2E_BACKUP_CONNECTION},
        headers={"Idempotency-Key": "unlogged-terminal"},
        timeout=30,
    )
    done = _wait_for_terminal_restore_job(control, accepted, timeout_s=90)
    return done, manifest


def _schema_overwrite(cluster, api, previous_table, *, after_backup):
    """Replace the live destination only through explicit cluster admission."""
    repository = cluster.root / "unlogged-overwrite"
    repository.mkdir()
    selection = {
        "backup_id": "schema-replacement",
        "location": repository.resolve().as_uri(),
        "connection": E2E_BACKUP_CONNECTION,
        "table_names": ["recovered_cache"],
    }
    backup = api.s.post(
        cluster.backup_url(timeout_s=30) + "/backup",
        json={**selection, "format": "native"},
        timeout=120,
    )
    assert backup.status_code == 200 and backup.json()["status"] == "completed"
    aggregate = json.loads(
        (repository / "schema-replacement-cluster-metadata.json").read_bytes()
    )
    (entry,) = aggregate["tables"]
    assert _backup_entry_public_name(entry) == "recovered_cache"
    cohort = json.loads(aggregate["cohort_json"])
    (table,) = cohort["tables"]
    assert cohort["artifact_format"] == "native" and not cohort["state"]["owners"]
    assert table["schema_only"] and table["table_id"] == previous_table
    manifest = json.loads(
        (repository / f"{entry['table_backup_id']}-metadata.json").read_bytes()
    )
    assert manifest["table_id"] == previous_table
    assert manifest["content_policy"] == "schema_only"
    assert manifest["persistence_kind"] == "unlogged"
    (shard,) = manifest["shards"]
    assert not shard["snapshot_path"] and not shard.get("artifact_size_bytes")

    # The restore must take the ACL at cutover, even when it has changed
    # since the snapshot was taken.
    after_backup()
    control = type(api)(api.s, cluster.restore_url(timeout_s=30), None)
    accepted = api.s.post(
        f"{control.url}/restore",
        json={**selection, "restore_mode": "overwrite"},
        headers={"Idempotency-Key": "unlogged-terminal-overwrite"},
        timeout=30,
    )
    return control, accepted


_protected_raft = pytest.mark.parametrize(
    "three_by_three_backup_cluster",
    [
        pytest.param(
            {
                "backend": "raft",
                "auth_enabled": True,
                "owner_volume": True,
                "protect_primary": True,
                "protect_raft_wal": True,
                "protect_raft_transfer": True,
            },
            id="protected-raft",
        )
    ],
    indirect=True,
)


@_protected_raft
def test_unlogged_restore_rejects_existing_primary_key_index(
    _restore_scopes, three_by_three_backup_cluster, replicated_api
):
    cluster = three_by_three_backup_cluster
    api = replicated_api
    api.s.auth = ("admin", AUTH_BOOTSTRAP_PASSWORD)

    def ready():
        leader = cluster.metadata_leader_id_once(request_timeout_s=2)
        if not leader:
            return False
        boot = _boot_observation(
            cluster.metadata_admin_urls[leader - 1], node=cluster.data_node_ids[0]
        )
        return (
            boot
            and boot["registration_current"]
            and boot.get("record")
            and boot["record"]["phase"] == "ready"
        )

    def sql(statement):
        return _sql(cluster, statement, api_url=cluster.data_api_urls[0])

    assert wait_until(ready, timeout_s=90, interval_s=0.25)
    created = sql("CREATE UNLOGGED TABLE original_cache (id BIGINT PRIMARY KEY)")
    source = int(created["ddl_receipt"]["table_id"])
    assert sql("INSERT INTO original_cache VALUES (11)")["rows_affected"] == 1
    done, manifest = _schema_restore_job(cluster, api, source)
    (key,) = json.loads(manifest["schema_json"])["unique_constraints"]
    assert key["primary"] and key["name"] == "original_cache_pkey"
    assert done["phase"] == "failed" and done["error"] == "RestoreNameConflict"
    assert done["published_table_count"] == done["completed_table_count"] == 0
    assert not _restore_scopes
    absent = api.s.get(f"{api.url}/tables/recovered_cache", timeout=10)
    assert absent.status_code == 404
    assert int(api.get("/tables/original_cache")["table_id"]) == source
    assert sql("SELECT id FROM original_cache")["rows"] == [["11"]]
    cluster.assert_processes_alive()


@pytest.mark.parametrize(
    "_predecessor_gate",
    ["new", "overwrite", "cancel-cutover", "cancel-fenced"],
    indirect=True,
)
@_protected_raft
def test_unlogged_restore_terminal_survives_root_succession(
    _restore_scopes,
    _predecessor_gate,
    three_by_three_backup_cluster,
    replicated_api,
):
    overwrite = _predecessor_gate.operation != "new"
    cancelled = _predecessor_gate.operation.startswith("cancel-")
    cluster = three_by_three_backup_cluster
    api = replicated_api
    api.s.auth = ("admin", AUTH_BOOTSTRAP_PASSWORD)
    node = cluster.data_node_ids[0]
    previous = cluster._store_root_proof(node, cluster.catalog_incarnation)["identity"]

    def sql(statement):
        return _sql(cluster, statement, api_url=cluster.data_api_urls[0])

    def read(lookup):
        def current():
            leader = cluster.metadata_leader_id_once(request_timeout_s=2)
            return lookup(cluster.metadata_admin_urls[leader - 1]) if leader else None

        result = wait_until(current, timeout_s=90, interval_s=0.25)
        assert result
        return result

    def observe(*, table=None, after=0, phase="ready", owner=node):
        def probe(url):
            result = _boot_observation(url, table, node=owner)
            if not result or not result["registration_current"]:
                return None
            record = result.get("record")
            if not record or record["phase"] != phase or record["generation"] <= after:
                return None
            if table is not None and not result.get("initialized"):
                return None
            return result

        return read(probe)

    def close_owner(index):
        process = cluster.data_procs[index]
        process.send_signal(signal.SIGTERM)
        assert process.wait(timeout=30) == 0
        observe(phase="clean", owner=cluster.data_node_ids[index])

    # This isolated catalog contains only native SQL images. Its first ready
    # boot owns both images without any replicated Raft placements.
    boot = observe()
    _require_signer(boot, previous)
    # The source stays live in this namespace. Its primary-key index would
    # retain the original name in a schema-only copy and block reservation.
    created = sql("CREATE UNLOGGED TABLE original_cache (id BIGINT)")
    source = int(created["ddl_receipt"]["table_id"])
    assert sql("INSERT INTO original_cache VALUES (11)")["rows_affected"] == 1
    selected = read(
        lambda url: _catalog_read(url, {"sql_relation_boot_read": {}}, grant="admin")
    )
    source_image = observe(table=source)["initialized"]
    _require_restore_owner(boot["record"], source_image, source, selected)
    reader = ("cache_reader", uuid.uuid4().hex)
    created_reader = api.s.post(
        f"{cluster.data_urls[0]}/auth/v1/users/{reader[0]}",
        json={
            "password": reader[1],
            "initial_policies": [
                {"resource": "*", "resource_type": "namespace", "type": "read"}
            ],
        },
        timeout=10,
    )
    created_reader.raise_for_status()

    def check_reader(table, expected):
        response = requests.post(
            cluster.data_api_urls[0] + "/sql",
            json={"statement": f"SELECT id FROM {table}"},
            auth=reader,
            timeout=20,
        )
        if expected is None:
            assert response.status_code == 403
            assert response.json().get("code") == "42501"
        else:
            assert response.status_code == 200
            assert sorted(response.json()["rows"]) == expected

    def update_grant(statement):
        assert sql(statement)["catalog_receipt"]["kind"] == "authorization"

    check_reader("original_cache", None)
    update_grant("CREATE ROLE cache_read")
    update_grant("GRANT SELECT ON original_cache TO cache_read")
    update_grant(f"GRANT cache_read TO {reader[0]}")
    check_reader("original_cache", [["11"]])
    done, _ = _schema_restore_job(cluster, api, source)
    assert done["phase"] == "succeeded", done["phase"]
    target = int(api.get("/tables/recovered_cache")["table_id"])
    assert target != source
    assert sql("SELECT id FROM original_cache")["rows"] == [["11"]]
    assert sql("SELECT id FROM recovered_cache")["rows"] == []
    first = observe(table=target)["initialized"]
    assert first["identity"] == boot["record"]["identity"]
    assert first["binding"]["descriptor"]["kind"] == "unlogged"
    assert first["binding"]["descriptor"]["owner_node_id"] == node
    (scope,) = _restore_scopes
    assert len(scope) == 32 and any(scope)
    # The source grant cannot authorize a schema-only clone.
    check_reader("original_cache", [["11"]])
    check_reader("recovered_cache", None)

    def group_for(table):
        leader = cluster.metadata_stable_leader_id(timeout_s=30)
        assert leader
        snapshot = cluster.metadata_snapshot_response(leader - 1, request_timeout_s=5)
        snapshot.raise_for_status()
        (group,) = [
            r["group_id"] for r in snapshot.json()["ranges"] if r["table_id"] == table
        ]
        return group

    def grant_destination():
        update_grant("GRANT SELECT ON recovered_cache TO cache_read")
        check_reader("recovered_cache", [["17"]])
        if cancelled:
            _predecessor_gate.table = target
            _predecessor_gate.owner = (node, group_for(target))

    if overwrite:
        assert sql("INSERT INTO recovered_cache VALUES (17)")["rows_affected"] == 1
        prior_target, prior_image, prior_scope = target, first, scope
        coordinator, accepted = _schema_overwrite(
            cluster, api, prior_target, after_backup=grant_destination
        )
        if cancelled:
            _predecessor_gate.cancel(coordinator, accepted)
            assert int(api.get("/tables/recovered_cache")["table_id"]) == prior_target
            assert observe(table=target)["initialized"] == prior_image
            assert (node, group_for(target)) == _predecessor_gate.owner
            assert sql("SELECT id FROM recovered_cache")["rows"] == [["17"]]
            check_reader("recovered_cache", [["17"]])
            check_reader("original_cache", [["11"]])
        else:
            done = _wait_for_terminal_restore_job(coordinator, accepted, timeout_s=90)
            assert done["phase"] == "succeeded", done["phase"]
            assert done["scope"] == "cluster" and done["completed_table_count"] == 1
            target = int(api.get("/tables/recovered_cache")["table_id"])
    if overwrite and not cancelled:
        check_reader("recovered_cache", [])
        assert target not in (source, prior_target)
        assert sql("SELECT id FROM original_cache")["rows"] == [["11"]]
        assert sql("SELECT id FROM recovered_cache")["rows"] == []
        first = observe(table=target)["initialized"]
        assert first["identity"] == prior_image["identity"]
        assert first["boot_generation"] == prior_image["boot_generation"]
        assert first["creation_scope"] != prior_image["creation_scope"]
        before, after = prior_image["binding"], first["binding"]
        assert after["table_id"] == target
        assert after["physical_root_incarnation"] != before["physical_root_incarnation"]
        assert after["descriptor"] == {
            **before["descriptor"],
            "data_generation": before["descriptor"]["data_generation"] + 1,
        }
        (scope,) = _restore_scopes - {prior_scope}
        assert len(scope) == 32 and any(scope)
    query = {
        "table_id": target,
        "group_id": group_for(target),
        "creation_scope": first["creation_scope"],
        "scope_digest": list(scope),
    }

    def control(fields):
        return read(
            lambda url: _catalog_read(
                url, {"sql_relation_boot_read": fields}, grant="admin"
            )
        )

    published = control(
        {
            "node": node,
            "binding_table": target,
            "creation_scope": first["creation_scope"],
            "published_restore": query,
        }
    )
    assert published["initialized"] == first
    publication = published["published_restore"]
    assert publication["request"] == query and publication["revision"] > 0

    def terminal():
        answer = control({"restore_terminal": query})
        assert answer["record"] is None and not answer["registration_current"]
        return answer.get("restore_terminal")

    assert terminal() is None
    assert sql("INSERT INTO recovered_cache VALUES (22)")["rows_affected"] == 1
    rows = [["17"], ["22"]] if cancelled else [["22"]]
    check_reader("recovered_cache", rows if overwrite else None)
    close_owner(0)
    cluster.restart_crashed_node(metadata=False, index=0)
    warm = observe(after=boot["record"]["generation"])
    _require_signer(warm, previous)
    assert not warm["record"]["unclean_restart"]
    assert sorted(sql("SELECT id FROM recovered_cache")["rows"]) == rows
    adopted = observe(table=target)["initialized"]
    assert (
        adopted["kind"] == "adopted"
        and adopted["boot_generation"] == warm["record"]["generation"]
    )
    assert terminal() is None

    # Keep metadata live. Only this node should be eligible to publish the
    # replacement generation. Preserve the old disk outside its serving path.
    for index in (1, 2):
        observe(owner=cluster.data_node_ids[index])
        close_owner(index)
    stopped = cluster.data_procs[0]
    stopped.kill()
    assert stopped.wait(timeout=15) == -signal.SIGKILL
    successor = _replace_spare(cluster, 0, previous)
    cluster.restart_crashed_node(metadata=False, index=0)
    fresh = observe(after=warm["record"]["generation"])
    _require_signer(fresh, successor)
    assert fresh["record"]["unclean_restart"]
    assert sql("SELECT id FROM recovered_cache")["rows"] == []
    replacement = int(api.get("/tables/recovered_cache")["table_id"])
    assert replacement not in (source, target)
    reset = observe(table=replacement)["initialized"]
    assert reset["identity"] == fresh["record"]["identity"]
    assert reset["boot_generation"] == fresh["record"]["generation"]
    retained = terminal()
    assert retained
    _require_terminal(retained, publication, first, adopted, reset)
    assert sql("INSERT INTO recovered_cache VALUES (33)")["rows_affected"] == 1

    # Kill every metadata process. Neither the old signer nor any warm read
    # can certify the predecessor's retained binding on cold recovery.
    cluster.restart_cold_majority(metadata=True, voters=(0, 1, 2))
    reopened = terminal()
    assert reopened == retained
    _require_terminal(reopened, publication, first, adopted, reset)
    for identity in (previous, successor):
        status = api.s.post(
            cluster.metadata_leader_public_url() + "/store-roots/enrollment-status",
            json=identity,
            timeout=10,
        )
        assert status.status_code == 200 and status.json() == identity
    assert sql("SELECT id FROM recovered_cache")["rows"] == [["33"]]
    cluster.restart_crashed_nodes(metadata=False, indices=(1, 2))
    check_reader("recovered_cache", [["33"]] if overwrite else None)
    if overwrite:
        update_grant("REVOKE SELECT ON recovered_cache FROM cache_read")
        check_reader("recovered_cache", None)
    cluster.assert_processes_alive()


def test_restore_owner_requires_selected_boot_and_current_source():
    ready = {
        "phase": "ready",
        "node_id": 4,
        "generation": 2,
        "identity": {"node_id": 4, "store_id": 4},
        "instance": [7] * 16,
    }
    selected = {"registration_current": True, "record": ready}
    image = {
        "kind": "initialized",
        "version": 2,
        "identity": ready["identity"],
        "boot_generation": 2,
        "binding": {
            "table_id": 11,
            "native_instance": ready["instance"],
            "descriptor": {
                "kind": "unlogged",
                "owner_node_id": 4,
                "owner_store_id": 4,
            },
        },
    }
    _require_restore_owner(ready, image, 11, selected)
    other = {**selected, "record": {**ready, "node_id": 5}}
    with pytest.raises(AssertionError):
        _require_restore_owner(ready, image, 11, other)
    with pytest.raises(AssertionError):
        _require_restore_owner(ready, {**image, "boot_generation": 1}, 11, selected)


def test_predecessor_gate_requires_exact_owner_and_newer_cancellation():
    gate = _PredecessorGate()
    gate.owner = (4, 12)
    gate.close_reply.set()
    plan = [1] * 16
    request = dict(node_id=4, owner_group=12, plan_id=plan, include_plan=True)
    response = dict(
        node_id=4,
        plan_id=plan,
        job_json="{}",
        progress=dict(state="cutover", revision=4),
    )

    def deliver(query=request, reply=response, status=200):
        assert gate.select(gate.path, json.dumps(query).encode()) is False
        gate.reply(gate.path, status, json.dumps(reply).encode())

    for change in (
        dict(node_id=5),
        dict(owner_group=13),
        dict(include_plan=False),
        dict(receipt={}),
        dict(rewrite_donor={}),
        dict(plan_id=[2] * 16),
    ):
        deliver({**request, **change})
    deliver(status=503)
    deliver(reply={**response, "job_json": None})
    assert not gate.cutover.is_set()
    with pytest.raises(ConnectionResetError):
        deliver()
    assert gate.cutover.is_set() and gate.plan == bytes(plan)
    cancel = {**response, "progress": dict(state="canceling", revision=5)}
    deliver(reply={**cancel, "progress": dict(state="canceling", revision=4)})
    other = [2] * 16
    deliver({**request, "plan_id": other}, {**cancel, "plan_id": other})
    assert not gate.canceling.is_set()
    deliver(reply=cancel)
    assert gate.canceling.is_set()
    # A delayed cutover approval is still lost after the cancellation read.
    with pytest.raises(ConnectionResetError):
        deliver()


def test_predecessor_gate_requires_matching_fence_and_release_receipts():
    gate = _PredecessorGate("cancel-fenced")
    gate.owner = (4, 12)
    gate.table = 33
    gate.close_reply.set()
    plan = [1] * 16
    digest = [4] * 32

    def authorize(phase, revision):
        query = dict(node_id=4, owner_group=12, plan_id=plan, include_plan=True)
        reply = dict(
            node_id=4,
            plan_id=plan,
            job_json=json.dumps(dict(plan_digest=digest)),
            progress=dict(state=phase, revision=revision),
        )
        gate.select(gate.path, json.dumps(query).encode())
        gate.reply(gate.path, 200, json.dumps(reply).encode())

    path = "/internal/v1/groups/12/tables/recovered_cache/restore-parent-activation"
    fence = dict(
        role="backup_snapshot",
        owner_group_id=12,
        peer_group_id=12,
        namespace=dict(table_id=33),
    )
    request = dict(
        plan_id=plan,
        preparation="stage",
        native_owner=dict(kind="unlogged", owner_node_id=4),
        fence=fence,
    )

    def deliver(target=path, receipt=digest, status=200, **changes):
        assert not gate.select_owner(
            target, json.dumps({**request, **changes}).encode()
        )
        gate.owner_reply(target, status, json.dumps(dict(receipt=receipt)).encode())

    authorize("cutover", 4)
    deliver(status=503)
    deliver(target=path.replace("12", "13"))
    deliver(receipt=[5] * 32)
    deliver(acknowledge=True)
    deliver(plan_id=[2] * 16)
    deliver(native_owner=dict(kind="unlogged", owner_node_id=5))
    deliver(fence={**fence, "namespace": dict(table_id=34)})
    deliver(fence={**fence, "role": "truncate_parent"})
    assert not gate.cutover.is_set()
    with pytest.raises(ConnectionResetError):
        deliver()
    assert gate.cutover.is_set()
    deliver(preparation="cancel")
    authorize("canceling", 5)
    deliver(preparation="cancel", receipt=[5] * 32)
    assert not gate.reopened.is_set()
    deliver(preparation="cancel")
    assert gate.reopened.is_set()


def test_scope_callback_keeps_only_the_schema_admission_digest():
    path = "/internal/v1/system-catalog"
    digest = list(range(32))

    def admission(kind):
        return json.dumps(
            {"empty_target": {"origin": {kind: {}}, "scope_digest": digest}}
        ).encode()

    body = admission("schema_only_snapshot")
    assert _schema_scope(path, 200, body) == bytes(digest)
    assert _schema_scope(path, 503, body) is None
    assert _schema_scope("/other", 200, body) is None
    assert _schema_scope(path, 200, admission("lost_source")) is None
    assert _schema_scope(path, 200, b'{"empty_target":null}') is None


@pytest.mark.parametrize("adopt", [False, True])
def test_terminal_observation_matches_only_the_retired_image(adopt):
    # Fixture comparisons exercise the client. Only the production catalog
    # authenticates a binding and its detached ML-DSA-87 signature.
    def binding(generation, boot):
        return {
            "version": 2,
            "kind": "initialized",
            "metadata_group_id": 1,
            "boot_generation": boot,
            "creation_scope": {
                "plan_id": [generation] * 16,
                "plan_digest": [generation] * 32,
            },
            "identity": {
                "store_id": 4,
                "node_id": 4,
                "root_incarnation": generation,
                "metadata_incarnation": "a" * 32,
            },
            "binding": {
                "table_id": 10 + generation,
                "physical_root_incarnation": generation + 4,
                "descriptor": {"data_generation": generation},
                "native_instance": [boot] * 16,
            },
        }

    first = binding(1, 1)
    last = {**binding(1, 2), "kind": "adopted"} if adopt else first
    reset = binding(2, last["boot_generation"] + 1)
    query = {
        "table_id": 11,
        "creation_scope": first["creation_scope"],
        "group_id": 20,
        "scope_digest": [3] * 32,
    }
    source = {
        "source_group_id": query["group_id"],
        "before": last,
        "lost_boot_generation": reset["boot_generation"],
        "lost_native_instance": reset["binding"]["native_instance"],
    }
    fence = {
        "metadata_group_id": 1,
        "metadata_incarnation": "a" * 32,
        **reset["creation_scope"],
        "source": source,
    }
    proof = {
        "metadata_group_id": 1,
        "metadata_incarnation": "a" * 32,
        "group_id": 20,
        "creation_scope": query["creation_scope"],
        "scope_digest": query["scope_digest"],
        "initialized": first,
        "publication_revision": 7,
        "retirement": {"unlogged_loss_fenced": fence},
    }

    publication = {"request": query, "revision": 7}

    def require(value):
        _require_terminal(value, publication, first, last, reset)

    require(proof)
    for change in (
        {"scope_digest": [4] * 32},
        {"publication_revision": 8},
        {"initialized": {**first, "version": 1}},
        {"initialized": {**first, "identity": reset["identity"]}},
    ):
        with pytest.raises(AssertionError):
            require({**proof, **change})
    for change in (
        {"before": reset},
        {"lost_boot_generation": 0},
        {"source_group_id": 21},
    ):
        wrong = {**fence, "source": {**source, **change}}
        with pytest.raises(AssertionError):
            require({**proof, "retirement": {"unlogged_loss_fenced": wrong}})
