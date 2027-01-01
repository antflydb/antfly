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

"""Cold data-voter account checks through the packaged rotation operator."""

import hashlib
import json
import os
import secrets
import subprocess
import sys
from pathlib import Path

import pytest
import requests
import test_backup_restore as backups
from conftest import (
    AUTH_BOOTSTRAP_PASSWORD,
    DEFAULT_ANTFLY_BIN,
    REPO_ROOT,
    resolve_binary_path,
)
from e2e_scheduler import e2e_resource
from helpers import wait_until
from recovery_files import file_sha256
from test_encrypted_volume_recovery import keyring


AUTH_RING = "ANTFLY_AUTH_DIRECTORY_KEYRING"


class _AccountCluster(backups.ThreeByThreeBackupCluster):
    def _start(self):
        # Exercise all three actual runtime choices on a single data quorum.
        # Voter 5 has no override, so it must reopen via the metadata fallback.
        self.primary_setting = f"ANTFLY_{self.backend.upper()}_PRIMARY_KEYRING"
        self.voter_consensus_keyrings[4] = {
            AUTH_RING: self.process_env[self.primary_setting]
        }
        self.voter_consensus_keyrings[6] = {
            AUTH_RING: str(keyring(self.root / "accounts.json", "accounts"))
        }
        super()._start()


def _rotate_voter(cluster, node, group, successor):
    """Drop a progress reply, resume in a fresh process and audit the actual account store."""
    from recovery.metadata_auth import AuthMount

    home = cluster._data_volume(node)
    root = home / f"data-{node}-replicas"
    auth = home / f"data-{node}" / "metadata" / "auth"
    env = cluster.process_env | cluster.voter_consensus_keyrings.get(node, {})
    current = Path(env[cluster.primary_setting])
    account_key = Path(
        env.get(AUTH_RING, env[f"ANTFLY_{cluster.backend.upper()}_METADATA_KEYRING"])
    )
    independent = account_key != current
    command = [
        sys.executable,
        "-B",
        REPO_ROOT.parent / "scripts/rewrap_stopped_voter.py",
        "--antfly",
        cluster.cli_binary,
        "--backend",
        cluster.backend,
        "--root",
        root,
        "--root-id",
        backups.data_root_id((root / "root_identity.checkpoint").read_bytes()).hex(),
        "--group",
        str(group),
        "--current",
        current,
        "--successor",
        successor,
    ]
    if independent:
        command.extend(
            [
                "--independent-auth-root",
                auth,
                "--auth-keyring",
                account_key,
                "--auth-profile",
                "accounts",
            ]
        )
    else:
        command.extend(["--auth-root", auth])

    def invoke(*args):
        return subprocess.check_output(
            [*command, *args], env=env, timeout=120, stdin=subprocess.DEVNULL
        )

    plan = cluster.root / f"voter-{node}-rotation.json"
    raw = invoke()
    plan.write_bytes(raw)
    approved = json.loads(raw)
    mount = AuthMount.parse(approved["auth"], root, inherited_role="primary")
    assert mount.root == auth and mount.role == ("auth" if independent else "primary")
    before = (
        approved["independent_auth"]["receipt"]
        if independent
        else approved["stores"]["auth"]
    )
    counts = backups._catalog_account_counts(
        cluster.cli_binary, mount, account_key, before
    )
    assert counts[1] > 0
    command.extend(
        ["--plan", plan, "--expect-plan-sha256", hashlib.sha256(raw).hexdigest()]
    )
    invoke("--max-envelopes", "1")
    pending = json.loads(invoke())["pending"]
    assert len(pending) == len(approved["stores"]) - 1
    if not independent:
        assert "auth" in pending
    final = json.loads(invoke("--max-envelopes", str(len(pending))))
    assert final["phase"] == "rewrapped" and not final["pending"]
    assert ("auth" in final["stores"]) != independent
    assert len(final["stores"]) == (3 if independent else 4)
    assert json.loads(invoke()) == final
    after = before if independent else final["stores"]["auth"]
    assert after["store_id"] == before["store_id"]
    assert (after["sha256"] == before["sha256"]) == independent
    ring = account_key if independent else successor
    assert (
        backups._catalog_account_counts(cluster.cli_binary, mount, ring, after)
        == counts
    )
    backups._verify_directory_key(
        cluster.cli_binary, auth, mount.owner, current, None, require_unavailable=True
    )

    copies = json.loads(invoke("--inventory-profile", "primary"))["copies"]
    account = [row for row in copies if row["owner"] == mount.owner]
    assert {row["recovery_profile"] for row in account} == {
        "accounts" if independent else "primary"
    }
    assert {"wal_protection", "wal_current"} <= {row.get("kind") for row in account}
    envelopes = {
        Path(row["path"]): row["sha256"]
        for row in copies
        if row["format"] == "directory_key"
    }
    assert len(envelopes) == 4 and envelopes[auth / "directory.key"] == after["sha256"]
    if account_key == current:
        provider = "primary"
    elif AUTH_RING in env:
        provider = "accounts"
    else:
        provider = "metadata"
    return envelopes, provider


def _check_reader(endpoint, credentials, policy):
    # A local user and its table policy cannot be recovered by bootstrapping
    # an empty account database or consulting a different data gateway.
    backups._check_reopened_catalog_account(endpoint)
    with requests.Session() as reader:
        reader.trust_env = False
        response = reader.get(
            endpoint + "/auth/v1/me",
            auth=credentials,
            allow_redirects=False,
            timeout=10,
        )
        assert response.status_code == 200
        me = response.json()
        assert me["username"] == credentials[0]
        assert any(policy.items() <= p.items() for p in me["permissions"])


@pytest.fixture
def account_disk(tmp_path, monkeypatch):
    if os.environ.get("ANTFLY_QUALIFY_ENCRYPTED_VOLUMES") != "1":
        yield tmp_path.resolve(), None
        return
    from encrypted_volumes import encrypted_disk

    with encrypted_disk("account-rotation") as (mount, offline):
        monkeypatch.setenv("TMPDIR", str(mount))
        yield mount.resolve(), offline


@e2e_resource("antfly_process")
@pytest.mark.parametrize(
    "backend",
    [
        "raft",
        pytest.param(
            "quepaxa",
            marks=pytest.mark.skipif(
                os.environ.get("ANTFLY_E2E_QUEPAXA") != "1",
                reason="enable QuePaxa qualification",
            ),
        ),
    ],
)
def test_data_voter_account_rotation(
    account_disk, monkeypatch, backend, record_property, request
):
    monkeypatch.syspath_prepend(str(REPO_ROOT.parent / "scripts"))
    from recovery.metadata_auth import DATA_AUTH_KEYRINGS
    from voter_qualification import drain_index_writers

    for name in DATA_AUTH_KEYRINGS:
        monkeypatch.delenv(name, raising=False)
    work, offline = account_disk
    for role in ("PRIMARY", "METADATA"):
        path = keyring(work / f"{role}.json", role)
        monkeypatch.setenv(f"ANTFLY_{backend.upper()}_{role}_KEYRING", str(path))
    successor = keyring(work / "successor.json", "successor")
    binary = resolve_binary_path(os.environ.get("ANTFLY_BIN", str(DEFAULT_ANTFLY_BIN)))
    cluster = _AccountCluster(
        binary,
        root_parent=work,
        auth_enabled=True,
        shared_bootstrap_admin=True,
        **backups.VoterAdapter(backend).protected_options(),
    )
    table = "account_rotation"
    policy = {"resource": table, "resource_type": "table", "type": "read"}
    readers = {}
    envelopes = {}
    inventory = {}
    try:
        with requests.Session() as admin:
            admin.trust_env = False
            admin.auth = ("admin", AUTH_BOOTSTRAP_PASSWORD)
            backups._create_cluster_table_when_admitted(
                cluster, admin, table, {"num_shards": 1}
            )

            def topology():
                return wait_until(
                    lambda: cluster.fully_replicated_topology(table, shard_count=1),
                    timeout_s=90,
                )

            placement = topology()
            assert placement, cluster.debug_logs()
            (group,) = placement[1]
            for node, url in zip(cluster.data_node_ids, cluster.data_urls, strict=True):
                name = f"reader-{node}-{secrets.token_hex(8)}"
                password = secrets.token_hex(24)
                created = admin.post(
                    f"{url}/auth/v1/users/{name}",
                    json={"password": password, "initial_policies": [policy]},
                    allow_redirects=False,
                    timeout=15,
                )
                assert created.status_code == 201
                readers[url] = (name, password)
                _check_reader(url, readers[url], policy)
            documents = {"before": {"value": secrets.token_hex(20)}}
            backups._seed_cluster_docs_when_writable(cluster, admin, table, documents)
            backups._assert_group_local_rows(cluster, placement, documents)

            # Crash first and recover every original owner without bootstrap
            # credentials. A crash may interrupt an index publication. Only a
            # writer can reconcile it before the stopped-key inventory is safe.
            cluster.process_env.pop("ANTFLY_BOOTSTRAP_ADMIN_PASSWORD")
            cluster.restart_cold_majority(metadata=False, voters=(0, 1, 2))
            assert topology() == placement
            for endpoint, credentials in readers.items():
                _check_reader(endpoint, credentials, policy)
            backups._assert_group_local_rows(cluster, placement, documents)
            drain_index_writers(cluster.data_node_ids, cluster.data_procs)

            for node in cluster.data_node_ids:
                files, provider = _rotate_voter(cluster, node, group, successor)
                envelopes.update(files)
                inventory[node] = (provider, len(files))
            assert len(envelopes) == 12
            cluster.process_env[cluster.primary_setting] = str(successor)
            cluster.voter_consensus_keyrings[4][AUTH_RING] = str(successor)
            (work / "PRIMARY.json").rename(work / "withheld.json")
            if offline is not None:
                # A voter still holding a live handle could mask a lost
                # account or an unwritten envelope. Drop every process
                # and the filesystem before the first successor read.
                for proc in cluster.metadata_procs:
                    proc.kill()
                for proc in cluster.metadata_procs:
                    proc.wait(timeout=10)
                cluster.remount_stopped_volume(offline)
                cluster.restart_crashed_nodes(metadata=True, indices=range(3))

            cluster.restart_crashed_nodes(metadata=False, indices=range(3))
            assert topology() == placement
            for endpoint, credentials in readers.items():
                _check_reader(endpoint, credentials, policy)
            assert all(
                file_sha256(path).hex() == digest for path, digest in envelopes.items()
            )
            fresh = {"after": {"value": secrets.token_hex(20)}}
            backups._seed_cluster_docs_when_writable(cluster, admin, table, fresh)
            backups._assert_group_local_rows(cluster, placement, documents | fresh)
            assert inventory == {
                4: ("primary", 4),
                5: ("metadata", 4),
                6: ("accounts", 4),
            }
            for node, (provider, stores) in inventory.items():
                record_property(
                    "cold_data_account", f"{backend}:{node}:{provider}:{stores}"
                )
            if offline is not None:
                from encrypted_volumes import record_volume_evidence

                record_volume_evidence(request)
    finally:
        cluster.stop()
