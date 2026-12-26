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

"""Exercise the private metadata routes with the actual issuer and pgwire."""

import base64
import hashlib
import json
import os
import secrets
import shutil
import time
from concurrent.futures import ThreadPoolExecutor
from contextlib import closing
from pathlib import Path
from statistics import median
from threading import Barrier

import pytest
import requests
from conftest import AUTH_BOOTSTRAP_PASSWORD, DEFAULT_ANTFLY_BIN, resolve_binary_path
from port_reservations import find_free_port
from test_auth import AuthApi, StandaloneAuthServer, _basic_auth, _oauth_fixture
from test_backup_restore import ThreeByThreeBackupCluster

REALM = "saml:https://test.example/metadata"
ISSUER = "https://id.example"
SCOPE = "scope:" + "0" * 64
BINDING = "/credentials?key=" + SCOPE


def _config():
    directory = secrets.token_hex(16)
    token = secrets.token_urlsafe(32)
    config = {
        "directory": directory,
        "issuer": REALM,
        "services": [
            {
                "authority": secrets.token_hex(16),
                "source": "scim",
                "token_sha256": hashlib.sha256(token.encode()).hexdigest(),
                "actions": [
                    "identity." + action
                    for action in (
                        "read",
                        "provision",
                        "credentials",
                        "resolve",
                        "revoke",
                    )
                ],
            }
        ],
    }
    return config, token


def _binary():
    binary = resolve_binary_path(os.environ.get("ANTFLY_BIN", str(DEFAULT_ANTFLY_BIN)))
    if not Path(binary).is_file():
        pytest.skip("requires Antfly")
    return binary


@pytest.mark.e2e_resource("antfly_process")
def test_managed_identity_across_issuer_replicas(tmp_path):
    import psycopg

    if not shutil.which("go"):
        pytest.skip("requires portable Go issuer")
    config, service = _config()
    directory = config["directory"]
    port = find_free_port()
    role = "role:engineering"
    server = StandaloneAuthServer(
        _binary(),
        "127.0.0.1",
        find_free_port(),
        pgwire_port=port,
        identity=config,
        oauth={
            "issuer": ISSUER,
            "audience": "antfly",
            "jwks_file": str(tmp_path / "oauth.jwks"),
            "managed_directory": directory,
            "mappings": [{"group": "engineering", "role": role}],
            "table_grants": [
                {"role": role, "table": "managed_rows", "operation": op}
                for op in ("read", "write")
            ],
        },
    )
    try:
        api = f"{server.url}/identity/v1/directories/{directory}"
        headers = {"Authorization": "Bearer " + service}
        assert requests.get(api + "/credentials", timeout=5).status_code == 401
        token = _oauth_fixture(
            tmp_path,
            ISSUER,
            ANTFLY_TEST_NATIVE_ORIGIN=server.url,
            ANTFLY_TEST_SERVICE=service,
            ANTFLY_TEST_DIRECTORY=directory,
        )
        payload = json.loads(base64.urlsafe_b64decode(token.split(".")[1] + "=="))
        assert payload["groups"] == []
        assert payload["antfly_directory"] == directory
        server.restart()
        credentials = requests.get(api + BINDING, headers=headers, timeout=5)
        assert (
            credentials.ok
            and credentials.json()["version"]
            and "persistent-123" not in credentials.text
        )
        response = requests.get(
            api + "/resources/users",
            headers=headers,
            params={"field": "externalid", "value": "persistent-123"},
            timeout=5,
        )
        assert response.headers["Cache-Control"] == "no-store"
        user = response.json()["items"][0]

        def account_guard():
            state = requests.post(
                api + "/resolve", headers=headers, json=user["identity"], timeout=5
            ).json()
            return {
                "id": user["id"],
                "credential_generation": state["credential_generation"],
                "authorization_revision": state["authorization_revision"],
            }

        def guarded_observation(account):
            entry = {
                "key": SCOPE,
                "expected_version": credentials.json()["version"],
                "observe": True,
            }
            return requests.put(
                api + "/credentials",
                headers=headers,
                json={"entries": [entry], "account": account},
                timeout=5,
            ).status_code

        guard = account_guard()
        assert guarded_observation(guard) == 200
        auth = {"Authorization": "Bearer " + token}
        assert (
            requests.get(api + "/credentials", headers=auth, timeout=5).status_code
            == 401
        )
        assert requests.get(server.url + "/auth/v1/me", headers=auth, timeout=5).ok
        mcp_headers = dict(auth)

        def mcp(method, params):
            return requests.post(
                server.url + "/mcp/v1",
                headers=mcp_headers,
                timeout=10,
                json={"jsonrpc": "2.0", "id": 1, "method": method, "params": params},
            )

        init = mcp(
            "initialize",
            {
                "protocolVersion": "2025-06-18",
                "capabilities": {},
                "clientInfo": {"name": "managed", "version": "1"},
            },
        )
        init.raise_for_status()
        mcp_headers["Mcp-Session-Id"] = init.headers["Mcp-Session-Id"]
        mcp_headers["Mcp-Protocol-Version"] = "2025-06-18"
        assert mcp("tools/list", {}).ok
        admin = AuthApi(server.api_url, server)
        admin.s.headers["Authorization"] = _basic_auth("admin", AUTH_BOOTSTRAP_PASSWORD)
        admin.post(
            "/sql", {"statement": "CREATE TABLE managed_rows (id BIGINT PRIMARY KEY)"}
        )
        admin.create_table("private_rows")
        listing = AuthApi(server.api_url, server)
        listing.s.headers.update(auth)
        assert [table["name"] for table in listing.get("/tables")] == ["managed_rows"]
        change = {
            "expected_revision": response.json()["revision"],
            "operation_id": secrets.token_hex(16),
            "change": {
                "op": "replace_roles",
                "id": user["id"],
                "source": "manual",
                "roles": [],
                "subject_kind": "user",
            },
        }
        assert (
            requests.post(
                api + "/provision", json=change, headers=headers, timeout=5
            ).status_code
            == 403
        )

        def connect():
            return psycopg.connect(
                host="127.0.0.1",
                port=port,
                dbname="default",
                user="__antfly_oauth__",
                password=token,
                sslmode="disable",
                connect_timeout=10,
            )

        with closing(connect()) as writer, closing(connect()) as reader:
            writer.execute("INSERT INTO managed_rows (id) VALUES (1)")
            reader.execute("SELECT id FROM managed_rows", prepare=True).fetchall()
            # A connector may send the same profile on every sync. The
            # provisioning cursor advances without invalidating live authority.
            unchanged = _provision(
                api, headers, change["expected_revision"], {"op": "put_user", **user}
            )
            change["expected_revision"] = unchanged["revision"]
            assert requests.get(server.url + "/auth/v1/me", headers=auth, timeout=5).ok
            reader.execute("SELECT id FROM managed_rows", prepare=True).fetchall()
            assert mcp("tools/list", {}).ok
            # A changed revision can be refreshed. A revoked generation
            # must retain the generic authentication failure instead.
            membership = _provision(
                api,
                headers,
                unchanged["revision"],
                {
                    "op": "put_group",
                    "external_id": "another",
                    "display_name": "Another",
                    "members": [user["id"]],
                },
            )
            stale = requests.get(server.url + "/auth/v1/me", headers=auth, timeout=5)
            assert stale.status_code == 401
            assert stale.headers["X-Antfly-Auth-Error"] == "stale_authorization"
            assert (
                listing.request_raw("GET", "/tables").status_code == stale.status_code
            )
            with pytest.raises(psycopg.OperationalError, match="authorization changed"):
                connect()
            assert guarded_observation(guard) == 409
            guard = account_guard()
            assert guarded_observation(guard) == 200
            change["expected_revision"] = membership["revision"]
            change["change"] = {"op": "revoke_credentials", "id": user["id"]}
            revoked = requests.post(
                api + "/provision", json=change, headers=headers, timeout=5
            )
            assert revoked.status_code == 200
            # Isolate generation from the concurrently advanced revision.
            current = account_guard()
            current["credential_generation"] = guard["credential_generation"]
            assert guarded_observation(current) == 409
            assert (
                requests.post(
                    api + "/provision", json=change, headers=headers, timeout=5
                ).json()
                == revoked.json()
            )
            change["operation_id"] = secrets.token_hex(16)
            assert (
                requests.post(
                    api + "/provision", json=change, headers=headers, timeout=5
                ).status_code
                == 409
            )
            with pytest.raises(psycopg.errors.InsufficientPrivilege):
                writer.commit()
            with pytest.raises(psycopg.errors.InvalidAuthorizationSpecification):
                reader.execute("SELECT id FROM managed_rows", prepare=True).fetchall()
        denied = requests.get(server.url + "/auth/v1/me", headers=auth, timeout=5)
        assert denied.status_code == 401
        assert "X-Antfly-Auth-Error" not in denied.headers
        assert mcp("tools/list", {}).status_code == 401
        with pytest.raises(psycopg.OperationalError):
            connect()
        with psycopg.connect(
            host="127.0.0.1",
            port=port,
            dbname="default",
            user="admin",
            password=AUTH_BOOTSTRAP_PASSWORD,
            sslmode="disable",
            connect_timeout=10,
        ) as verify:
            assert verify.execute("SELECT id FROM managed_rows").fetchall() == []
    finally:
        server.stop()


def _maintenance_batch(client, api, headers):
    # A scanned transaction can lose its compare-and-set. Only a definite
    # conflict permits replay when checking the exact number of retired links.
    deadline = time.monotonic() + 15
    for attempt in range(6):
        budget = deadline - time.monotonic()
        assert budget > 0, "identity maintenance conflict deadline exceeded"
        response = client.post(
            api + "/maintenance", headers=headers, json={}, timeout=budget
        )
        if response.status_code == 200:
            result = response.json()
            assert set(result) == {"processed", "more"}, response.text
            return result
        if (
            response.status_code != 409
            or response.headers.get("X-Antfly-Raft-Mutation-Outcome") == "unknown-v1"
            or response.json() != {"code": "conflict"}
            or attempt == 5
        ):
            raise AssertionError((response.status_code, response.text))
        time.sleep(0.01 * 2**attempt)


def test_maintenance_retries_only_confirmed_conflicts(monkeypatch):
    from unittest.mock import Mock

    from test_catalog_mutations import response

    client = Mock()
    delays = []
    monkeypatch.setattr(time, "sleep", delays.append)
    conflict = response(409, {"code": "conflict"})
    done = {"processed": 64, "more": True}
    client.post.side_effect = [conflict, response(200, done)]
    assert _maintenance_batch(client, "http://cluster", {}) == done
    assert len(delays) == 1 and delays[0] > 0
    for terminal in (
        response(503, {"code": "unavailable"}),
        response(
            409,
            {"code": "conflict"},
            {"X-Antfly-Raft-Mutation-Outcome": "unknown-v1"},
        ),
    ):
        client.post.reset_mock()
        client.post.side_effect = [terminal, response(200, done)]
        with pytest.raises(AssertionError, match=str(terminal.status_code)):
            _maintenance_batch(client, "http://cluster", {})
        assert client.post.call_count == 1
    client.post.reset_mock()
    client.post.side_effect = [requests.Timeout, response(200, done)]
    with pytest.raises(requests.Timeout):
        _maintenance_batch(client, "http://cluster", {})
    assert client.post.call_count == 1
    client.post.reset_mock()
    client.post.return_value = conflict
    client.post.side_effect = None
    with pytest.raises(AssertionError, match="409"):
        _maintenance_batch(client, "http://cluster", {})
    assert client.post.call_count == 6


@pytest.mark.e2e_resource("antfly_process")
def test_replicated_identity_failover(tmp_path, monkeypatch):
    config, service = _config()
    oauth = {
        "issuer": ISSUER,
        "audience": "antfly",
        "jwks_file": str(tmp_path / "oauth.jwks"),
        "managed_directory": config["directory"],
        "mappings": [{"group": "engineering", "role": "role:engineer"}],
        "table_grants": [
            {"role": "role:engineer", "table": "docs", "operation": "read"}
        ],
    }
    secret_path = tmp_path / "identity.json"
    secret_path.write_text(
        json.dumps(
            {
                "secrets": [
                    {"key": "antfly.identity.config", "value": json.dumps(config)},
                    {"key": "antfly.oauth.config", "value": json.dumps(oauth)},
                ]
            }
        )
    )
    monkeypatch.setenv("ANTFLY_BOOTSTRAP_ADMIN_PASSWORD", AUTH_BOOTSTRAP_PASSWORD)

    class Cluster(ThreeByThreeBackupCluster):
        def _metadata_command(self, node_id, *, recover=False):
            return [
                *super()._metadata_command(node_id, recover=recover),
                "--secret-store-path",
                str(secret_path),
            ]

    cluster = Cluster(_binary())
    try:
        leader = cluster.metadata_leader_id(timeout_s=45)

        def endpoint(node):
            return (
                cluster.metadata_admin_urls[node - 1]
                + "/identity/v1/directories/"
                + config["directory"]
            )

        headers = {"Authorization": "Bearer " + service}
        who = {"issuer": REALM, "subject": "stable"}
        change = {
            "operation_id": secrets.token_hex(16),
            "expected_revision": "0",
            "change": {
                "op": "put_user",
                "identity": who,
                "user_name": "member",
                "active": True,
            },
        }
        receipt = requests.post(
            endpoint(leader) + "/provision", headers=headers, json=change, timeout=15
        )
        assert receipt.status_code == 200, receipt.text
        auth = None
        if shutil.which("go"):
            origin = cluster.metadata_admin_urls[leader - 1]
            token = _oauth_fixture(
                tmp_path,
                ISSUER,
                ANTFLY_TEST_NATIVE_ORIGIN=origin,
                ANTFLY_TEST_SERVICE=service,
                ANTFLY_TEST_DIRECTORY=config["directory"],
            )
            auth = {"Authorization": "Bearer " + token}
            assert requests.get(origin + "/auth/v1/me", headers=auth, timeout=15).ok
        else:
            assert requests.put(
                endpoint(leader) + "/credentials",
                headers=headers,
                json={
                    "entries": [
                        {
                            "key": SCOPE,
                            "expected_version": "",
                            "version": secrets.token_hex(16),
                            "sealed": secrets.token_urlsafe(96),
                        }
                    ]
                },
                timeout=15,
            ).ok
        ledger = requests.get(
            endpoint(leader) + BINDING, headers=headers, timeout=15
        ).json()
        assert ledger["version"]
        # A pending roster cleanup must survive the metadata leader, including
        # its visibility marker and the revision of the last logical change.
        api = endpoint(leader)
        revision = requests.get(
            api + "/resources/users?limit=0", headers=headers, timeout=15
        ).json()["revision"]

        def mutate(**command):
            nonlocal revision
            result = _provision(api, headers, revision, command)
            revision = result["revision"]
            return result

        # Updating each reverse link at once would exceed the replicated
        # metadata transaction limit. Exercise both roster retirement paths.
        members = []
        for offset in range(256, 25 * 256, 256):
            members.extend(
                mutate(
                    op="create_users",
                    users=[_profile(offset + i) for i in range(256)],
                )["ids"]
            )
        # Publish more reverse links than one Raft transaction can hold.
        # A 1025-user shrink must retain the other 5119 without rewriting
        # their revisions. A second replacement stages the larger difference.
        bulk = {"external_id": "bulk", "display_name": "Bulk"}
        bulk_id = mutate(op="put_group", members=members, **bulk)["id"]

        def bulk_revision(node, index, present):
            r = requests.post(
                node + "/resolve",
                headers=headers,
                json=_profile(256 + index)["identity"],
                timeout=15,
            )
            assert r.ok, r.text
            data = r.json()
            assert ("bulk" in data["group_external_ids"]) == present
            return data["authorization_revision"]

        retained = bulk_revision(api, len(members) - 1, True)
        mutate(op="put_group", id=bulk_id, members=members[1025:], **bulk)
        bulk_revision(api, 1024, False)
        assert bulk_revision(api, len(members) - 1, True) == retained
        mutate(op="put_group", id=bulk_id, members=members[3073:], **bulk)
        bulk_revision(api, 3072, False)
        assert bulk_revision(api, len(members) - 1, True) == retained
        for name in ("deleted", "cleared"):
            profile = {"external_id": name, "display_name": name}
            large = mutate(op="put_group", members=[], **profile)["id"]
            for start in range(0, len(members), 768):
                mutate(op="patch_members", id=large, add=members[start : start + 768])
            if name == "deleted":
                mutate(op="remove_group", id=large)
            else:
                mutate(op="put_group", id=large, members=[], **profile)
                mutate(op="patch_members", id=large, add=members[:1])

        def membership(node, index):
            r = requests.post(
                node + "/resolve",
                headers=headers,
                json=_profile(256 + index)["identity"],
                timeout=15,
            )
            assert r.ok, r.text
            data = r.json()
            assert data["group_external_ids"] == (["cleared"] if index == 0 else [])
            return data["authorization_revision"]

        retained = bulk_revision(api, len(members) - 1, True)
        enrolled, removed = membership(api, 0), membership(api, 1)
        retired = mutate(op="create_users", users=[_profile(i) for i in range(9)])[
            "ids"
        ]
        group = mutate(
            op="put_group",
            external_id="cleanup",
            display_name="Cleanup",
            members=retired,
        )["id"]
        observed = revision
        for uid in retired:
            mutate(op="deactivate_user", id=uid)
        # A deactivation changes the visible roster without writing the
        # group. Project from the committing snapshot, then change it again.
        projection = {
            "resource_revision": observed,
            "operation_id": secrets.token_hex(16),
            "change": {
                "op": "patch_members",
                "id": group,
                "add": members[:1],
                "return_group": True,
            },
        }
        projected = requests.post(
            api + "/provision", headers=headers, json=projection, timeout=15
        )
        assert projected.ok, projected.text
        assert projected.json()["group"]["members"] == members[:1]
        revision = projected.json()["revision"]
        mutate(op="patch_members", id=group, remove=members[:1])
        enrolled = membership(api, 0)
        cluster.metadata_procs[leader - 1].kill()
        cluster.metadata_procs[leader - 1].wait(timeout=15)
        current = cluster.metadata_leader_id(timeout_s=45)
        assert current and current != leader
        new = endpoint(current)
        replay = requests.post(
            new + "/provision", headers=headers, json=projection, timeout=15
        )
        assert replay.content == projected.content
        bulk_revision(new, 3072, False)
        assert bulk_revision(new, len(members) - 1, True) == retained
        assert membership(new, 0) == enrolled
        assert membership(new, 1) == removed

        with requests.Session() as client:
            for expected in [8, 1, 0]:
                page = client.get(
                    new + "/resources/groups",
                    params={"id": group},
                    headers=headers,
                    timeout=15,
                )
                assert page.status_code == 200, (page.status_code, page.text)
                page = page.json()
                assert page["revision"] == revision
                assert page["items"][0]["members"] == []
                assert _maintenance_batch(client, new, headers) == {
                    "processed": expected + 64,
                    "more": True,
                }
            remaining = 2 * len(members) - 3 * 64
            while remaining > 0:
                batch = _maintenance_batch(client, new, headers)
                assert 0 < batch["processed"] <= 64
                remaining -= batch["processed"]
                assert batch["more"] == (remaining > 0)
        assert remaining == 0
        assert membership(new, 0) == enrolled
        assert membership(new, 1) == removed
        roster = requests.get(
            new + "/resources/groups", params={"id": large}, headers=headers, timeout=15
        ).json()
        assert roster["items"][0]["members"] == members[:1]
        assert (
            requests.post(
                new + "/provision", headers=headers, json=change, timeout=15
            ).json()
            == receipt.json()
        )
        assert (
            requests.post(
                new + "/resolve", headers=headers, json=who, timeout=15
            ).json()["user"]["id"]
            == receipt.json()["id"]
        )
        assert requests.get(new + BINDING, headers=headers, timeout=15).json() == ledger
        assert (
            requests.put(
                new + "/credentials",
                headers=headers,
                json={"entries": [{"key": SCOPE, "expected_version": "", **ledger}]},
                timeout=15,
            ).status_code
            == 409
        )
        if auth:
            me = cluster.metadata_admin_urls[current - 1] + "/auth/v1/me"
            assert requests.get(me, headers=auth, timeout=15).ok
            active = requests.post(
                new + "/resolve",
                headers=headers,
                json={"issuer": REALM, "subject": "persistent-123"},
                timeout=15,
            ).json()
            deactivate = {
                "expected_revision": active["directory_revision"],
                "operation_id": secrets.token_hex(16),
                "change": {"op": "deactivate_user", "id": active["user"]["id"]},
            }
            assert requests.post(
                new + "/provision", headers=headers, json=deactivate, timeout=15
            ).ok
            assert requests.get(me, headers=auth, timeout=15).status_code == 401
    finally:
        cluster.stop()


@pytest.mark.e2e_resource("antfly_process")
def test_better_auth_native_identity(tmp_path):
    package = Path(__file__).resolve().parents[3] / "ts/packages/better-auth"
    if not (package / "node_modules/@better-auth/scim").is_dir() or not shutil.which(
        "pnpm"
    ):
        pytest.skip(
            "install the optional Better Auth workspace to run enterprise interop"
        )
    import subprocess

    directory = "a" * 32
    role = "b" * 32
    issuer = "https://login.example/api/auth"
    services = []
    env = {}
    for key, source, actions in (
        ("SESSION", "manual", ["read", "resolve", "revoke"]),
        ("PROVISION", "scim", ["provision", "assign"]),
        ("ASSIGN", "sso", ["assign"]),
    ):
        token = secrets.token_urlsafe(32)
        env["ANTFLY_TEST_" + key] = token
        services.append(
            {
                "authority": secrets.token_hex(16),
                "source": source,
                "allowed_roles": [role] if "assign" in actions else [],
                "actions": ["identity." + a for a in actions],
                "token_sha256": hashlib.sha256(token.encode()).hexdigest(),
            }
        )
    jwks = tmp_path / "better.jwks"
    server = StandaloneAuthServer(
        _binary(),
        "127.0.0.1",
        find_free_port(),
        identity={"directory": directory, "issuer": issuer, "services": services},
        oauth={
            "issuer": issuer,
            "audience": "https://database.example",
            "jwks_file": str(jwks),
            "managed_directory": directory,
            "managed_subject": "external",
            "mappings": [{"group": "role-id:" + role, "role": "role:engineering"}],
            "table_grants": [
                {"role": "role:engineering", "table": "docs", "operation": "read"}
            ],
        },
    )
    try:
        subprocess.run(
            ["pnpm", "exec", "vitest", "run", "test/enterprise.test.ts"],
            cwd=package,
            env={
                **os.environ,
                **env,
                "ANTFLY_TEST_BETTER_AUTH_NATIVE": server.url,
                "ANTFLY_TEST_JWKS": str(jwks),
            },
            check=True,
            timeout=100,
        )
    finally:
        server.stop()


@pytest.mark.e2e_resource("antfly_process")
def test_directory_contributions_and_generation(tmp_path):
    config, scim = _config()
    directory = config["directory"]
    role = secrets.token_hex(16)
    manual, sso = secrets.token_urlsafe(32), secrets.token_urlsafe(32)
    for source, token in (("manual", manual), ("sso", sso)):
        config["services"].append(
            {
                "authority": secrets.token_hex(16),
                "source": source,
                "actions": ["identity.assign", "identity.provision", "identity.read"],
                "token_sha256": hashlib.sha256(token.encode()).hexdigest(),
                "allowed_roles": [role],
            }
        )
    config["services"][0]["actions"].append("identity.assign")
    allowed = [secrets.token_hex(16) for _ in range(3999)] + [role]
    config["services"][0]["allowed_roles"] = allowed
    server = StandaloneAuthServer(
        _binary(),
        "127.0.0.1",
        find_free_port(),
        identity=config,
        oauth={
            "issuer": ISSUER,
            "audience": "antfly",
            "jwks_file": str(tmp_path / "keys"),
            "managed_directory": directory,
            "mappings": [{"group": "engineering", "role": "role:reader"}],
        },
    )
    try:
        api = f"{server.url}/identity/v1/directories/{directory}"
        rev = "0"
        who = {"issuer": REALM, "subject": "subject-42"}

        def headers(token):
            return {"Authorization": "Bearer " + token}

        def apply(token, op, status=200, **fields):
            nonlocal rev
            response = requests.post(
                api + "/provision",
                headers=headers(token),
                timeout=10,
                json={
                    "operation_id": secrets.token_hex(16),
                    "expected_revision": rev,
                    "change": {"op": op, **fields},
                },
            )
            assert response.status_code == status, response.text
            if status == 200:
                rev = response.json()["revision"]
                return response.json()["id"]

        def resolve():
            response = requests.post(
                api + "/resolve", headers=headers(scim), timeout=10, json=who
            )
            response.raise_for_status()
            assert response.json()["directory_revision"] == rev
            return response.json()

        user = apply(scim, "put_user", user_name="member", identity=who, active=True)
        apply(
            scim,
            "put_user",
            409,
            user_name="member",
            identity={**who, "subject": "other"},
            active=True,
        )
        apply(
            scim,
            "put_user",
            409,
            user_name="member",
            id=user,
            identity={**who, "subject": "other"},
            active=True,
        )
        group_data = {"external_id": "engineering", "display_name": "Engineering"}
        group = apply(scim, "put_group", members=[user], **group_data)
        apply(manual, "patch_members", id=group, add=[user])
        applied = resolve()
        apply(manual, "patch_members", id=group, add=[user])
        assert resolve()["authorization_revision"] == applied["authorization_revision"]
        apply(scim, "patch_members", 400, id=group, add=[user], remove=[user])
        apply(scim, "patch_members", id=group, remove=[user])
        assert resolve()["groups"] == [group]
        for token, roster in [(scim, []), (manual, [user])]:
            page = requests.get(
                api + "/resources/groups", headers=headers(token), timeout=10
            ).json()
            assert page["items"][0]["members"] == roster
        apply(scim, "remove_group", 409, id=group)
        apply(
            manual,
            "replace_roles",
            403,
            id=user,
            subject_kind="user",
            source="sso",
            roles=[role],
        )
        apply(
            sso,
            "replace_roles",
            403,
            id=user,
            subject_kind="user",
            source="sso",
            roles=[secrets.token_hex(16)],
        )
        # The allowlist belongs to the credential. Set equality ignores order,
        # while both malformed and unauthorized assignments leave it intact.
        target = {"id": user, "subject_kind": "user", "source": "scim"}
        apply(scim, "replace_roles", **target, roles=allowed)
        assigned = resolve()
        assert sorted(assigned["roles"]) == sorted(allowed)
        apply(scim, "replace_roles", **target, roles=allowed[::-1])
        apply(scim, "replace_roles", 400, **target, roles=[role, role])
        apply(scim, "replace_roles", 403, **target, roles=[secrets.token_hex(16)])
        assert resolve()["authorization_revision"] == assigned["authorization_revision"]
        apply(scim, "replace_roles", **target, roles=[])
        for token, source in ((manual, "manual"), (scim, "scim"), (sso, "sso")):
            apply(
                token,
                "replace_roles",
                id=user,
                subject_kind="user",
                source=source,
                roles=[role],
            )
        for token, source in ((sso, "sso"), (scim, "scim"), (manual, "manual")):
            assert resolve()["roles"] == [role]
            apply(
                token,
                "replace_roles",
                id=user,
                subject_kind="user",
                source=source,
                roles=[],
            )
        assert resolve()["roles"] == []
        apply(
            manual,
            "replace_roles",
            id=group,
            subject_kind="group",
            source="manual",
            roles=[role],
        )
        state = resolve()
        assert state["roles"] == [role]
        other = apply(
            scim,
            "put_user",
            user_name="other",
            identity={**who, "subject": "other"},
            active=True,
        )
        apply(manual, "put_group", id=group, members=[user, other], **group_data)
        assert resolve()["authorization_revision"] == state["authorization_revision"]
        apply(
            manual,
            "replace_roles",
            id=group,
            subject_kind="group",
            source="manual",
            roles=[],
        )
        assert resolve()["authorization_revision"] == rev
        assert resolve()["roles"] == []
        apply(scim, "deactivate_user", id=user)
        assert (
            requests.post(
                api + "/resolve", headers=headers(scim), timeout=10, json=who
            ).status_code
            == 404
        )
        apply(scim, "activate_user", id=user)
        after = resolve()
        assert after["user"]["id"] == user
        assert (
            int(after["credential_generation"])
            == int(state["credential_generation"]) + 1
        )
        assert after["roles"] == after["groups"] == []
        for expected in [1, 0]:
            page = requests.get(
                api + "/resources/groups", headers=headers(manual), timeout=10
            ).json()
            assert page["items"][0]["members"] == [other]
            assert requests.post(
                api + "/maintenance", headers=headers(scim), json={}, timeout=10
            ).json() == {"processed": expected, "more": False}
            assert resolve() == after
        apply(
            scim,
            "put_user",
            id=user,
            user_name="renamed",
            display_name="Shared",
            identity=who,
            active=True,
        )
        apply(
            scim,
            "put_user",
            id=other,
            user_name="other",
            display_name="Shared",
            identity={**who, "subject": "other"},
            active=True,
        )
        for field, value, total in [
            ("username", "member", 0),
            ("username", "renamed", 1),
            ("displayname", "Shared", 2),
            ("externalid", "other", 1),
        ]:
            result = requests.get(
                api + "/resources/users",
                headers=headers(scim),
                params={"field": field, "value": value, "limit": 1},
                timeout=5,
            ).json()
            assert result["total"] == total and len(result["items"]) == min(total, 1)
        assert (
            requests.get(
                api + "/credentials", headers=headers(manual), timeout=10
            ).status_code
            == 403
        )
    finally:
        server.stop()


def _verifier(directory, issuer, path):
    return {
        "issuer": issuer,
        "audience": "antfly",
        "jwks_file": str(path / "oauth.jwks"),
        "managed_directory": directory,
        "mappings": [{"group": "engineering", "role": "role:engineering"}],
        "table_grants": [
            {"role": "role:engineering", "table": "shared_rows", "operation": op}
            for op in ("read", "write")
        ],
    }


def _provision(
    api, headers, revision, change, status=200, operation_id=None, *, client=requests
):
    response = client.post(
        api + "/provision",
        headers=headers,
        timeout=45,
        json={
            "operation_id": operation_id or secrets.token_hex(16),
            "expected_revision": revision,
            "change": change,
        },
    )
    assert response.status_code == status, response.text
    return response.json()


def _profile(i):
    return {
        "identity": {"issuer": REALM, "subject": f"subject-{i}"},
        "user_name": f"user-{i}",
        "active": True,
    }


@pytest.mark.e2e_resource("antfly_process")
def test_independent_directories_and_live_sessions(tmp_path):
    import psycopg

    if not shutil.which("go"):
        pytest.skip("requires portable Go issuer")
    port = find_free_port()
    configs, services = zip(_config(), _config(), strict=True)
    role_id = secrets.token_hex(16)
    configs[1]["services"][0]["allowed_roles"] = [role_id]
    configs[1]["services"][0]["actions"].append("identity.assign")
    paths = [tmp_path / "one", tmp_path / "two"]
    issuers = [ISSUER, "https://other.example"]
    for path in paths:
        path.mkdir()
    server = StandaloneAuthServer(
        _binary(),
        "127.0.0.1",
        find_free_port(),
        pgwire_port=port,
        identity=list(configs),
        oauth=[
            _verifier(c["directory"], i, p)
            for c, i, p in zip(configs, issuers, paths, strict=True)
        ],
    )
    try:
        urls = [
            server.url + "/identity/v1/directories/" + c["directory"] for c in configs
        ]
        headers = [{"Authorization": "Bearer " + t} for t in services]
        for i in range(2):
            for endpoint in (BINDING, "/resources/users"):
                assert (
                    requests.get(
                        urls[i] + endpoint, headers=headers[1 - i], timeout=5
                    ).status_code
                    == 401
                )

        def issue(i):
            return _oauth_fixture(
                paths[i],
                issuers[i],
                ANTFLY_TEST_NATIVE_ORIGIN=server.url,
                ANTFLY_TEST_SERVICE=services[i],
                ANTFLY_TEST_DIRECTORY=configs[i]["directory"],
            )

        def resolve(i):
            resp = requests.post(
                urls[i] + "/resolve",
                headers=headers[i],
                json={"issuer": REALM, "subject": "persistent-123"},
                timeout=5,
            )
            resp.raise_for_status()
            return resp.json()

        def connect(i):
            return psycopg.connect(
                host="127.0.0.1",
                port=port,
                dbname="default",
                user="__antfly_oauth__",
                password=tokens[i],
                sslmode="disable",
                connect_timeout=10,
            )

        admin = AuthApi(server.api_url, server)
        admin.s.headers["Authorization"] = _basic_auth("admin", AUTH_BOOTSTRAP_PASSWORD)
        admin.post(
            "/sql", {"statement": "CREATE TABLE shared_rows (id BIGINT PRIMARY KEY)"}
        )
        with ThreadPoolExecutor(max_workers=2) as pool:
            tokens = list(pool.map(issue, range(2)))
            states = [resolve(i) for i in range(2)]
            common_id = secrets.token_hex(16)

            def add(i):
                return _provision(
                    urls[i],
                    headers[i],
                    states[i]["directory_revision"],
                    {"op": "put_user", **_profile(1)},
                    operation_id=common_id,
                )

            def revoke(i):
                # The first directory revokes the connected user. The other only
                # revokes an unrelated user's credentials.
                target = states[i]["user"]["id"] if i == 0 else created[i]["id"]
                return _provision(
                    urls[i],
                    headers[i],
                    created[i]["revision"],
                    {"op": "revoke_credentials", "id": target},
                )

            with closing(connect(0)) as first, closing(connect(1)) as second:
                first.execute("INSERT INTO shared_rows (id) VALUES (11)")
                second.execute("SELECT id FROM shared_rows", prepare=True).fetchall()
                created = list(pool.map(add, range(2)))
                for i in range(2):
                    assert (
                        states[i]["authorization_revision"]
                        == resolve(i)["authorization_revision"]
                    )
                list(pool.map(revoke, range(2)))
                assert (
                    resolve(1)["authorization_revision"]
                    == states[1]["authorization_revision"]
                )
                with pytest.raises(psycopg.errors.InsufficientPrivilege):
                    first.commit()
                assert (
                    second.execute(
                        "SELECT id FROM shared_rows", prepare=True
                    ).fetchall()
                    == []
                )
                second.execute("INSERT INTO shared_rows (id) VALUES (22)")
                second.commit()
                assert second.execute(
                    "SELECT id FROM shared_rows", prepare=True
                ).fetchall() == [(22,)]
            for i, status in enumerate((401, 200)):
                assert (
                    requests.get(
                        server.url + "/auth/v1/me",
                        headers={"Authorization": "Bearer " + tokens[i]},
                        timeout=5,
                    ).status_code
                    == status
                )

        # Exercise a change to an inherited grant on an already open transaction.
        with closing(connect(1)) as member:
            member.execute("INSERT INTO shared_rows (id) VALUES (33)")
            current = resolve(1)
            _provision(
                urls[1],
                headers[1],
                current["directory_revision"],
                {
                    "op": "replace_roles",
                    "id": current["groups"][0],
                    "source": "scim",
                    "roles": [role_id],
                    "subject_kind": "group",
                },
            )
            assert resolve(1)["roles"] == [role_id]
            with pytest.raises(psycopg.errors.InsufficientPrivilege):
                member.commit()
        with pytest.raises(psycopg.OperationalError):
            connect(1)
    finally:
        server.stop()


@pytest.mark.e2e_resource("antfly_process")
def test_expiry_and_atomic_credential_changes(tmp_path):
    config, token = _config()
    directory = config["directory"]
    server = StandaloneAuthServer(
        _binary(),
        "127.0.0.1",
        find_free_port(),
        identity=config,
        oauth=_verifier(directory, ISSUER, tmp_path),
    )
    try:
        api = server.url + "/identity/v1/directories/" + directory + "/credentials"
        headers = {"Authorization": "Bearer " + token}

        def read(key):
            response = requests.get(
                api, params={"key": key}, headers=headers, timeout=5
            )
            response.raise_for_status()
            return response.json()

        def entry(key, expires=0):
            return {
                "key": key,
                "version": secrets.token_hex(16),
                "expected_version": "",
                "expires_unix": expires,
                "sealed": secrets.token_urlsafe(96),
            }

        def update(*entries, status=200):
            r = requests.put(api, headers=headers, json={"entries": entries}, timeout=5)
            assert r.status_code == status, r.text

        update(entry(SCOPE))
        first = entry("assertion:" + secrets.token_hex(32), int(time.time()) + 2)
        second = entry("device:" + secrets.token_hex(32), first["expires_unix"])
        update(first, second)
        extra = entry("family:" + secrets.token_hex(32), first["expires_unix"] + 60)
        update(extra, first, status=409)
        assert not read(extra["key"])["version"]
        replacement = entry(second["key"], first["expires_unix"] + 60)
        replacement["expected_version"] = second["version"]
        update(replacement)
        time.sleep(max(0, first["expires_unix"] + 0.1 - time.time()))
        assert not read(first["key"])["version"]
        for expected in (1, 0):
            r = requests.put(api, headers=headers, json={"collect": True}, timeout=5)
            assert r.json() == {"removed": expected}
        assert read(second["key"])["version"] == replacement["version"]
        assert read(SCOPE)["version"]

        # Two replicas rotating the same credential must observe exactly
        # one winner. The losing transaction must leave no additional entry.
        barrier = Barrier(2, timeout=10)

        def rotate(pair):
            barrier.wait()
            return requests.put(
                api, headers=headers, json={"entries": pair}, timeout=10
            ).status_code

        with ThreadPoolExecutor(max_workers=2) as pool:
            current = replacement
            for _ in range(12):
                until = int(time.time()) + 300
                pairs = [
                    [
                        {
                            **entry(current["key"], until),
                            "expected_version": current["version"],
                        },
                        entry("family:" + secrets.token_hex(32), until),
                    ]
                    for _ in range(2)
                ]
                statuses = list(pool.map(rotate, pairs))
                assert sorted(statuses) == [200, 409]
                current, winner = pairs[statuses.index(200)]
                loser = pairs[statuses.index(409)][1]
                assert read(current["key"])["version"] == current["version"]
                assert read(winner["key"])["version"] == winner["version"]
                assert not read(loser["key"])["version"]
    finally:
        server.stop()


@pytest.mark.e2e_resource("antfly_process")
def test_large_native_directory(tmp_path):
    config, token = _config()
    directory = config["directory"]
    server = StandaloneAuthServer(
        _binary(),
        "127.0.0.1",
        find_free_port(),
        identity=config,
        oauth=_verifier(directory, ISSUER, tmp_path),
    )
    try:
        api = server.url + "/identity/v1/directories/" + directory
        headers = {"Authorization": "Bearer " + token}
        rev = "0"
        count = 100_000
        with requests.Session() as client:
            client.headers.update(headers)

            def page(**params):
                r = client.get(api + "/resources/users", params=params, timeout=30)
                r.raise_for_status()
                return r.json()

            # A duplicate inside the same transaction must roll back all indexes.
            _provision(
                api,
                headers,
                rev,
                {"op": "create_users", "users": [_profile(0), _profile(0)]},
                status=409,
                client=client,
            )
            assert page(limit=0)["total"] == 0
            roster = []
            for start in range(0, count, 256):
                profiles = [_profile(i) for i in range(start, min(count, start + 256))]
                receipt = _provision(
                    api,
                    headers,
                    rev,
                    {"op": "create_users", "users": profiles},
                    client=client,
                )
                assert len(receipt["ids"]) == len(profiles)
                rev = receipt["revision"]
                if len(roster) < 15_001:
                    roster.extend(receipt["ids"])
            assert page(limit=0) == {"total": count, "revision": rev, "items": []}
            for i in (0, count // 2, count - 1):
                item = page(field="username", value=f"user-{i}")["items"][0]
                assert item["identity"] == _profile(i)["identity"]
                state = client.post(
                    api + "/resolve", json=item["identity"], timeout=15
                ).json()
                assert state["user"] == item
                assert state["directory_revision"] == rev
            for offset in (0, count // 2, count - 20):
                durations = []
                for _ in range(7):
                    started = time.monotonic()
                    last = page(limit=10, offset=offset)["items"][-1]["id"]
                    durations.append(time.monotonic() - started)
                print(f"Offset {offset} median {median(durations) * 1000:.2f} ms")
                expected = page(limit=10, offset=offset + 10)
                assert page(limit=10, after=last, revision=rev) == expected
                assert (
                    page(field="displayname", value="", limit=10, offset=offset + 10)
                    == expected
                )
            assert len(page(limit=10, offset=count - 5)["items"]) == 5
            group = _provision(
                api,
                headers,
                rev,
                {
                    "op": "put_group",
                    "external_id": "all",
                    "display_name": "All",
                    "members": [],
                },
                client=client,
            )
            assert (
                client.get(
                    api + "/resources/users",
                    params={"after": last, "revision": rev},
                    timeout=10,
                ).status_code
                == 409
            )
            rev = group["revision"]
            for start in range(0, 15_001, 1000):
                delta = {
                    "op": "patch_members",
                    "id": group["id"],
                    "add": roster[start : min(15_001, start + 1000)],
                }
                rev = _provision(api, headers, rev, delta, client=client)["revision"]
            server.restart()
            full = client.get(
                api + "/resources/groups", params={"id": group["id"]}, timeout=30
            ).json()["items"][0]
            assert sorted(full["members"]) == sorted(roster[:15_001])
            assert page(limit=1)["total"] == count
            assert page(field="externalid", value=f"subject-{count - 1}")["items"] == [
                item
            ]
    finally:
        server.stop()


@pytest.mark.e2e_resource("antfly_process")
def test_sparse_group_policy_resolution(tmp_path):
    config, service = _config()
    directory = config["directory"]
    role = secrets.token_hex(16)
    config["services"][0]["actions"].append("identity.assign")
    config["services"][0]["allowed_roles"] = [role]
    server = StandaloneAuthServer(
        _binary(),
        "127.0.0.1",
        find_free_port(),
        identity=config,
        oauth=_verifier(directory, ISSUER, tmp_path),
    )
    try:
        api = f"{server.url}/identity/v1/directories/{directory}"
        headers = {"Authorization": "Bearer " + service}
        revision = "0"

        def apply(op, **fields):
            nonlocal revision
            result = _provision(api, headers, revision, {"op": op, **fields})
            revision = result["revision"]
            return result

        # Rotate more users than fit in the resolution cache.
        users = [_profile(i) for i in range(32)]
        ids = apply("create_users", users=users)["ids"]
        other = apply(
            "put_group", external_id="other", display_name="other", members=[]
        )["id"]
        with requests.Session() as client:
            client.headers.update(headers)

            def measure():
                stamps, durations = [], []
                for profile in users * 2:
                    start = time.monotonic()
                    reply = client.post(
                        api + "/resolve", json=profile["identity"], timeout=10
                    )
                    durations.append(time.monotonic() - start)
                    reply.raise_for_status()
                    resolved = reply.json()
                    assert resolved["roles"] == []
                    assert len(resolved["groups"]) == 128
                    stamps.append(resolved["authorization_revision"])
                return stamps, median(durations) * 1000

            groups = []
            for i in range(128):
                group = apply(
                    "put_group", external_id=str(i), display_name=str(i), members=ids
                )["id"]
                groups.append(group)
            before, baseline = measure()

            def assign(target, roles):
                apply(
                    "replace_roles",
                    subject_kind="group",
                    id=target,
                    source="scim",
                    roles=roles,
                )

            assign(other, [role])
            after, updated = measure()
            assert before == after
            print(
                f"Median resolve before and after unrelated policy edit {baseline:.2f} ms / {updated:.2f} ms"
            )
            assign(group, [role])
            current = client.post(
                api + "/resolve", json=users[0]["identity"], timeout=10
            ).json()
            assert current["roles"] == [role]
            assign(group, [])
            cleared, _ = measure()
            assert (
                int(cleared[0])
                > int(current["authorization_revision"])
                > int(before[0])
            )
            for target in groups[:-1]:
                assign(target, [role])
                assign(target, [])
            churned, latency = measure()
            assert int(churned[0]) > int(cleared[0])
            print(f"Median resolve after policy removal {latency:.2f} ms")
    finally:
        server.stop()


@pytest.mark.e2e_resource("antfly_process")
def test_projected_roster_receipts(tmp_path):
    config, service = _config()
    directory = config["directory"]
    # A rotating credential can share the writer but lack read permission.
    restricted = secrets.token_urlsafe(32)
    config["services"].append(
        {
            **config["services"][0],
            "actions": ["identity.provision"],
            "token_sha256": hashlib.sha256(restricted.encode()).hexdigest(),
        }
    )
    server = StandaloneAuthServer(
        _binary(),
        "127.0.0.1",
        find_free_port(),
        identity=config,
        oauth=_verifier(directory, ISSUER, tmp_path),
    )
    try:
        api = f"{server.url}/identity/v1/directories/{directory}"
        headers = {"Authorization": "Bearer " + service}
        rev = "0"

        def apply(op, **fields):
            nonlocal rev
            result = _provision(api, headers, rev, {"op": op, **fields})
            rev = result["revision"]
            return result

        members = []
        for start in range(0, 2048, 256):
            members.extend(
                apply(
                    "create_users",
                    users=[_profile(i) for i in range(start, start + 256)],
                )["ids"]
            )
        group = apply("put_group", external_id="eng", display_name="Eng", members=[])
        with requests.Session() as client:
            client.headers.update(headers)

            def submit(body, status=200, token=service):
                response = client.post(
                    api + "/provision",
                    headers={"Authorization": "Bearer " + token},
                    json=body,
                    timeout=30,
                )
                assert response.status_code == status, response.text
                return response

            def patch(**fields):
                return {
                    "operation_id": secrets.token_hex(16),
                    "resource_revision": rev,
                    "change": {
                        "op": "patch_members",
                        "id": group["id"],
                        "return_group": True,
                        **fields,
                    },
                }

            first = patch(add=members, display_name="Engineering")
            # Force the scoped precondition to span unrelated commits.
            for i in range(8):
                apply("put_user", id=members[i], **_profile(i), display_name="Changed")
            submit(first, 403, restricted)
            initial = submit(first)
            assert initial.json()["group"]["display_name"] == "Engineering"
            assert sorted(initial.json()["group"]["members"]) == sorted(members)
            rev = initial.json()["revision"]
            submit(first, 403, restricted)
            submit({**first, "operation_id": secrets.token_hex(16)}, 409)

            second = patch(remove=members[:1])
            updated = submit(second)
            assert sorted(updated.json()["group"]["members"]) == sorted(members[1:])
            rev = updated.json()["revision"]
            assert submit(first).content == initial.content

            # Advance just far enough to evict the first receipt. All
            # unchanged fragments must remain readable through the second.
            for _ in range(1023):
                change = {
                    "operation_id": secrets.token_hex(16),
                    "expected_revision": rev,
                    "change": {"op": "put_user", "id": members[0], **_profile(0)},
                }
                rev = submit(change).json()["revision"]
            submit(first, 409)
            assert submit(second).content == updated.content
            empty = submit(patch(remove=members[1:]))
            assert empty.json()["group"]["members"] == []
            submit(second, 409)
    finally:
        server.stop()
