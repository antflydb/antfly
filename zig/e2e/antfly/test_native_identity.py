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

import hashlib
import json
import os
import secrets
import shutil
from contextlib import closing
from pathlib import Path

import pytest
import requests
from conftest import AUTH_BOOTSTRAP_PASSWORD, DEFAULT_ANTFLY_BIN, resolve_binary_path
from port_reservations import find_free_port
from test_auth import AuthApi, StandaloneAuthServer, _basic_auth, _oauth_fixture
from test_backup_restore import ThreeByThreeBackupCluster

REALM = "saml:https://test.example/metadata"
ISSUER = "https://id.example"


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
        server.restart()
        credentials = requests.get(api + "/credentials", headers=headers, timeout=5)
        assert credentials.ok and "persistent-123" not in credentials.text
        response = requests.get(
            api + "/resources/users",
            headers=headers,
            params={"field": "externalid", "value": "persistent-123"},
            timeout=5,
        )
        assert response.headers["Cache-Control"] == "no-store"
        user = response.json()["items"][0]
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
            change["change"] = {"op": "revoke_credentials", "id": user["id"]}
            revoked = requests.post(
                api + "/provision", json=change, headers=headers, timeout=5
            )
            assert revoked.status_code == 200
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
        assert (
            requests.get(
                server.url + "/auth/v1/me", headers=auth, timeout=5
            ).status_code
            == 401
        )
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
                json={"expected_revision": "0", "sealed": secrets.token_urlsafe(96)},
                timeout=15,
            ).ok
        ledger = requests.get(
            endpoint(leader) + "/credentials", headers=headers, timeout=15
        ).json()
        assert int(ledger["revision"]) > 0
        cluster.metadata_procs[leader - 1].kill()
        cluster.metadata_procs[leader - 1].wait(timeout=15)
        current = cluster.metadata_leader_id(timeout_s=45)
        assert current and current != leader
        new = endpoint(current)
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
        assert (
            requests.get(new + "/credentials", headers=headers, timeout=15).json()
            == ledger
        )
        assert (
            requests.put(
                new + "/credentials",
                headers=headers,
                json={"expected_revision": "0", "sealed": ledger["sealed"]},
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
                "expected_revision": active["authorization_revision"],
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
    config["services"][0]["allowed_roles"] = [role]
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
            assert response.json()["authorization_revision"] == rev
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
        apply(manual, "put_group", id=group, members=[user], **group_data)
        apply(scim, "put_group", id=group, members=[], **group_data)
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
        assert (
            requests.get(
                api + "/credentials", headers=headers(manual), timeout=10
            ).status_code
            == 403
        )
    finally:
        server.stop()
