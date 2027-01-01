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

"""Live, independent SQL grants across replacement and same-disk rejoin."""

from contextlib import ExitStack
from dataclasses import replace
from pathlib import Path

import requests
import retained_statement_qualification as statements
import test_backup_restore as backup
from conftest import AUTH_BOOTSTRAP_PASSWORD
from encryption_qualification import VoterAdapter
from helpers import wait_until
from recovery.evidence import canonical_json_sha256
from test_auth import AuthApi
from test_context_sources_auth import _as, _create_user
from test_encrypted_volume_recovery import keyring


class _GrantCluster(backup.ThreeByThreeBackupCluster):
    """Keep transfer keys shared, with independent voter storage and auth keys."""

    def __init__(self, binary, backend, work, receiver):
        assert work.is_mount() and receiver.is_mount()
        assert work.stat().st_dev != receiver.stat().st_dev
        self.receiver = receiver
        super().__init__(
            binary,
            root_parent=work,
            auth_enabled=True,
            data_voters=3,
            repair_placements=True,
            **VoterAdapter(backend).protected_options(),
        )

    def _data_volume(self, node_id):
        if node_id == self.data_node_ids.stop:
            return self.receiver
        return super()._data_volume(node_id)

    def _start(self):
        auth = "ANTFLY_AUTH_DIRECTORY_KEYRING"
        primary = f"ANTFLY_{self.backend.upper()}_PRIMARY_KEYRING"

        def keys(node):
            def ring(role):
                name = f"voter-{node}-{role}"
                return str(keyring(self.root / f"{name}.json", name))

            return {
                auth: ring("auth"),
                primary: ring("primary"),
                f"ANTFLY_{self.backend.upper()}_WAL_KEYRING": ring("wal"),
                f"ANTFLY_{self.backend.upper()}_DATA_KEYRING": ring("data"),
            }

        self.process_env[auth] = str(keyring(self.root / "catalog.json", "catalog"))
        for node in self.data_node_ids:
            overrides = keys(node)
            self.voter_consensus_keyrings[node] = overrides
            self.voter_primary_keyrings[node] = Path(overrides[primary])
        super()._start()
        # additional_data_frontend starts both incarnations from process_env.
        self.process_env.update(keys(self.data_node_ids.stop))


def _ready(cluster, case, nodes, expected=None):
    offline = tuple(i for i, n in enumerate(cluster.data_node_ids) if n not in nodes)

    def sample():
        topology = cluster.fully_replicated_topology(
            case.table,
            shard_count=1,
            node_ids=nodes,
            offline_data=offline,
            physical_only=True,
        )
        if topology is None:
            return None
        assert expected is None or topology == expected, case.mode
        (group,) = topology[1]
        if cluster.backend == "raft" and not statements.raft_reader_authority(
            cluster.last_metadata_snapshots, group, nodes
        ):
            return None
        return topology

    observed = wait_until(sample, timeout_s=90, interval_s=0.25)
    assert observed, (cluster.backend, case.mode, sorted(nodes))
    return observed


def _status(codes):
    return ":".join(map(str, codes))


class _Readers:
    """A table withdrawal affects every key of its user, so use two users."""

    def __init__(self, api, node, case):
        self.api = api
        self.case = case
        self.statuses = []
        name = f"reader_{node}_{case.mode}"
        self.permissions = f"/auth/v1/users/{name}/permissions"

        def enroll(user):
            _create_user(api, user, [(case.table, "read")])
            return api.post(f"/auth/v1/users/{user}/api-keys", {"name": "reader"})

        self.subject = enroll(name)
        self.control = enroll(name + "_control")
        assert self.subject["key_id"] != self.control["key_id"]

    def read(self, credential, image):
        # A redirect, missing account or unavailable replica is never a denial.
        with statements.bearer_reader(self.api, credential) as reader:
            response = reader.session.post(
                reader.api_url + "/sql",
                json={"statement": f'SELECT "body" FROM "{self.case.table}"'},
                allow_redirects=False,
                timeout=(5, 35),
            )
        self.statuses.append(response.status_code)
        if image is None:
            statements.denied(self.case, response, 403)
            return None
        statements.allowed(image, response)
        return canonical_json_sha256(sorted(response.json()["rows"]))

    def check_withdrawn(self, image):
        self.read(self.subject, None)
        return self.read(self.control, image)

    def restore(self, image):
        self.api.post(self.permissions, statements.grant(self.case))
        return self.read(self.subject, image)


def _admin(stack, cluster, url):
    api = AuthApi(url, cluster)
    stack.callback(api.s.close)
    _as(api, "admin", AUTH_BOOTSTRAP_PASSWORD)
    return api


class _Table:
    def __init__(self, cluster, session, api, gateway, case):
        self.case = case
        self.key = min(case.rows)
        self.updated = replace(case, rows=case.rows | {self.key: case.later})
        created = backup._create_cluster_table_when_admitted(
            cluster, session, case.table, statements.definition(case)
        )
        # Bind the receipt to the actual table, independently of the case
        # label. The public schema omits the default document storage mode.
        self.backend = cluster.data_backend
        self.table = created["name"]
        self.storage_mode = created["schema"].get("storage_mode", "document")
        assert (self.table, self.storage_mode) == (case.table, case.mode)
        self.topology = _ready(cluster, case, set(cluster.data_node_ids))
        assert self.topology[0] == int(created["table_id"])
        (self.group,) = self.topology[1]
        backup._seed_cluster_docs_when_writable(
            cluster, session, case.table, case.rows, sync_level="full_index"
        )
        self.gateway = _Readers(api, gateway, case)

    def capture(self, stack, connections, transactions, logs):
        def hold(credential):
            return stack.enter_context(
                statements.held_statement(
                    self.gateway.api,
                    self.case,
                    credential,
                    connections,
                    transactions,
                    logs=logs,
                )
            )

        self.subject = hold(self.gateway.subject)
        self.control = hold(self.gateway.control)
        self.held = [self.subject("capture"), self.control("capture")]

    def local(self, cluster, urls, image):
        # A public SQL success at a gateway can be served by another voter.
        backup._assert_local_rows_at(
            cluster,
            cluster.last_metadata_snapshots[0],
            [url.removesuffix(backup.ANTFLY_PUBLIC_API_ROOT) for url in urls],
            self.topology,
            image.rows,
            consistency="read_index",
        )

    def warm(self, api, incoming):
        # Authentication is local to the gateway. Require the returning voter
        # to recover its own withdrawn grant and still-valid API keys.
        self.receiver = _Readers(api, incoming, self.case)
        self.before = self.receiver.read(self.receiver.subject, self.case)
        allowed = self.receiver.read(self.receiver.control, self.case)
        assert allowed == self.before
        statements.withdraw(api, self.receiver.permissions, self.case)
        control = self.receiver.check_withdrawn(self.case)
        assert control == self.before

    def advance(self, cluster, session, offline):
        backup._batch_cluster_docs_when_writable(
            cluster,
            session,
            self.case.table,
            inserts={self.key: self.case.later},
            offline_data=(offline,),
        )
        statements.withdraw(self.gateway.api, self.gateway.permissions, self.case)

    def check(self):
        self.held.extend((self.subject("withdrawn"), self.control("retained")))
        self.after = self.gateway.check_withdrawn(self.updated)
        assert self.after != self.before
        recovered = self.receiver.check_withdrawn(self.updated)
        assert recovered == self.after

    def finish(self):
        restored = self.gateway.restore(self.updated)
        recovered = self.receiver.restore(self.updated)
        assert restored == recovered == self.after
        return {
            "backend": self.backend,
            "table": self.table,
            "storage_mode": self.storage_mode,
            "group": self.group,
            "held": _status(self.held),
            "gateway": _status(self.gateway.statuses),
            "rejoin": _status(self.receiver.statuses),
            "before_sha256": self.before,
            "after_sha256": self.after,
        }


def exercise(binary, backend, work, receiver):
    cluster = _GrantCluster(binary, backend, work, receiver)
    with ExitStack() as stack:
        stack.callback(cluster.stop)
        assert cluster.backend == cluster.data_backend == backend
        assert tuple(cluster.data_node_ids) == (4, 5, 6)
        gateway, departing, incoming = 4, 6, cluster.data_node_ids.stop
        assert incoming == 7
        offline = cluster.data_node_ids.index(departing)
        original = set(cluster.data_node_ids)
        session = stack.enter_context(requests.Session())
        session.trust_env = False
        session.auth = ("admin", AUTH_BOOTSTRAP_PASSWORD)
        api = _admin(stack, cluster, cluster.data_api_urls[0])
        tables = [
            _Table(cluster, session, api, gateway, case) for case in statements.cases()
        ]
        groups = {table.group for table in tables}
        assert len(groups) == 2 and min(groups) > 0
        drain = backup._VoterDrain(cluster, groups)
        readers = stack.enter_context(ExitStack())
        connections, transactions = set(), set()
        # Finish all user provisioning before any transaction is admitted.
        for table in tables:
            _ready(cluster, table.case, original, table.topology)
            table.capture(readers, connections, transactions, cluster.data_log_paths)
        assert len(connections) == len(transactions) == 4

        url, _, proc = drain.replace_voter(stack, 0, departing)
        assert drain.survivors == {4, 5, 7}
        if backend == "quepaxa":
            roots = cluster._replacement_roots(original | {incoming})
            for group in groups:
                cluster._assert_activation(group, original, drain.survivors, roots)
        departing_proc = cluster.data_procs[offline]
        departing_proc.kill()
        departing_proc.wait(timeout=10)
        incoming_api = _admin(stack, cluster, url)
        for table in tables:
            _ready(cluster, table.case, drain.survivors, table.topology)
            table.local(cluster, [url], table.case)
            table.warm(incoming_api, incoming)
        proc.kill()
        proc.wait(timeout=10)

        # The same node must miss both overwrites. Confirm the new values on
        # the two survivors before reopening its disk, without bootstrap auth.
        live = cluster.data_api_urls[:offline]
        for table in tables:
            table.advance(cluster, session, offline)
            table.local(cluster, live, table.updated)
        cluster.process_env.pop("ANTFLY_BOOTSTRAP_ADMIN_PASSWORD")
        cold, _, rejoined = stack.enter_context(cluster.additional_data_frontend())
        assert cold == url and rejoined is not proc
        for table in tables:
            _ready(cluster, table.case, drain.survivors, table.topology)
            table.local(cluster, [cold], table.updated)
            table.check()
        modes = {table.case.mode: table.finish() for table in tables}
        readers.close()
        rejoined.kill()
        rejoined.wait(timeout=10)
        markers = backup._handoff_body_markers(
            row
            for table in tables
            for row in (*table.case.rows.values(), table.case.later)
        )
        backup.assert_voter_no_cleartext(receiver, incoming, markers)
        inventory = []
        backup._assert_table_protection(
            cluster,
            groups,
            markers,
            selected_nodes=(incoming,),
            inventory=inventory,
            raft_key_ids={
                Path(
                    cluster.process_env[f"ANTFLY_RAFT_{role.upper()}_KEYRING"]
                ): f"voter-{incoming}-{role}"
                for role in ("primary", "data", "wal")
            }
            if backend == "raft"
            else None,
            quepaxa_epoch=2,
        )
        # The receiver's primary directory must require its own wrapping key.
        for path, owner, _, _ in inventory:
            if path.name == "table-db":
                backup._verify_directory_key(
                    binary,
                    path,
                    owner,
                    cluster.voter_primary_keyrings[departing],
                    expected_id=None,
                    require_unavailable=True,
                )
        assert sum(path.name == "table-db" for path, *_ in inventory) == len(groups)
    return {
        "backend": backend,
        "gateway": gateway,
        "departing": departing,
        "incoming": incoming,
        "survivors": sorted(drain.survivors),
        "modes": modes,
    }
