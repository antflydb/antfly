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

"""Ownership and isolation checks for the loopback recovery scenarios."""

import hashlib
import json
import zlib

import pytest
from recovery import local_cluster, local_rotation
from recovery import local_voters as voters
from recovery.local_data import DataDrill
from test_local_lite import lite_report
from test_local_receipts import _rotation, fleet_report


@pytest.mark.parametrize("elapsed_us", [499999, 500000, 500001])
def test_lite_cold_restore_fits_the_observed_run(elapsed_us):
    binary = "ad" * 32
    report = {
        "started_at": "2027-01-02T00:00:00+00:00",
        "finished_at": f"2027-01-02T00:00:00.{elapsed_us:06d}+00:00",
        "local_storage_recovery": {"case": lite_report(binary)},
    }
    if elapsed_us < 500000:
        with pytest.raises(ValueError, match="timing outside run"):
            local_cluster.verify_run(report, {"case": "lite"}, binary)
    else:
        local_cluster.verify_run(report, {"case": "lite"}, binary)


@pytest.fixture
def cluster(tmp_path):
    root = tmp_path.resolve()
    binary = root / "fixture"
    binary.write_bytes(b"synthetic package")
    with voters.LocalRoots(root, DataDrill.voters) as roots:
        drill = DataDrill(binary, root, roots)
        drill.api.cluster = {
            str(n): dict(
                raft_url=f"http://127.0.0.1:90{n}",
                orchestration_url=f"http://127.0.0.1:80{n}",
            )
            for n in drill.voters
        }
        drill.peers = {str(n): drill.api.cluster[str(n)] for n in voters.NODES}
        drill.scope = "fixture"
        yield drill


@pytest.mark.parametrize("change", ["replace", "symlink", "swap"])
def test_directory_identity_requires_the_original_path(cluster, change):
    storage = cluster.storage
    path = storage.paths[1]
    path.rmdir()
    if change == "replace":
        path.mkdir()
    elif change == "symlink":
        path.symlink_to(storage.paths[2], target_is_directory=True)
    else:
        storage.paths[1] = storage.paths[2]
    with pytest.raises(ValueError, match="voter directory"):
        storage.check()


@pytest.mark.parametrize("fault", ["original", "substitution", "exception", "public"])
def test_private_scratch_cleanup_and_package_generation(tmp_path, monkeypatch, fault):
    from recovery import local_lite

    binary = tmp_path / "candidate"
    binary.write_bytes(b"candidate")
    sha = hashlib.sha256(binary.read_bytes()).hexdigest()
    workspace = tmp_path / "work"
    workspace.mkdir()
    workspace.chmod(0o755 if fault == "public" else 0o700)
    calls = []

    def lite(path, work):
        calls.append(path)
        assert work.parent == workspace.resolve()
        assert not work.stat().st_mode & 0o077
        (work / "secret").write_bytes(b"disposable")
        if fault == "exception":
            raise ValueError("recovery interrupted")
        if fault == "substitution":
            backup = path.with_suffix(".next")
            backup.write_bytes(path.read_bytes())
            backup.replace(path)
        return lite_report(sha)["lite"]

    monkeypatch.setattr(local_lite, "exercise", lite)
    if fault == "original":
        assert local_cluster.exercise("lite", binary, workspace) == lite_report(sha)
    else:
        with pytest.raises(
            ValueError, match="private recovery|fixture changed|recovery interrupted"
        ):
            local_cluster.exercise("lite", binary, workspace)
    assert calls == ([] if fault == "public" else [binary.resolve()])
    assert not list(workspace.iterdir())


def test_private_credentials_and_retired_key_removal_before_relaunch(
    cluster, monkeypatch
):
    monkeypatch.setenv("ANTFLY_UNRELATED_KEYRING", "outside")
    secrets = set()
    launched = []

    def rotate(cli, home, root, voter, targets, checkpoint, **kwargs):
        checkpoint.write_bytes(b"published")
        return [], {
            "checkpoint_sha256": hashlib.sha256(checkpoint.read_bytes()).hexdigest(),
            "predecessors": {},
        }

    def launch(voter, command, home, env):
        rings = cluster.rings(voter)
        assert not (rings / "1").exists()
        assert "ANTFLY_BOOTSTRAP_ADMIN_PASSWORD" not in env
        assert "ANTFLY_UNRELATED_KEYRING" not in env
        assert home == cluster.storage.paths[voter]
        assert env["ANTFLY_AUTH_DIRECTORY_KEYRING"] == str(rings / "auth")
        for role in voters.ROLES if voter in voters.DATA else voters.CATALOG_STORES:
            assert env[f"ANTFLY_QUEPAXA_{role.upper()}_KEYRING"] == str(
                rings / "2" / role
            )
        launched.append(voter)

    monkeypatch.setattr(local_rotation, "rotate", rotate)
    monkeypatch.setattr(cluster.api, "start_process", launch)
    monkeypatch.setattr(cluster, "connect", lambda n: None)
    report = fleet_report("data", binary=cluster.binary)
    cluster.auth.update({r["voter"]: r["auth"] for r in report["rotation_restarts"]})
    for node in cluster.voters:
        roles = voters.ROLES if node in voters.DATA else voters.CATALOG_STORES
        cluster.create_rings(node, roles)
        rings = cluster.rings(node)
        if node in voters.NODES:
            voters.write_file(rings / "1" / "profile", "{}")
        for path in rings.rglob("*"):
            assert not path.stat().st_mode & 0o077
            if path.is_file() and path.name != "profile":
                key = json.loads(path.read_text())["keys"][0]["key"]
                assert key not in secrets
                secrets.add(key)
        _, first = cluster.command(node, 1)
        assert "ANTFLY_UNRELATED_KEYRING" not in first
        assert first["ANTFLY_BOOTSTRAP_ADMIN_PASSWORD"]
        with pytest.raises(ValueError, match="predecessor"):
            cluster.launch(node, 2)
        cluster.restart_rotation(node, ())
        with pytest.raises(ValueError, match="offline, unrotated"):
            cluster.restart_rotation(node, ())
    assert launched == list(cluster.voters)


@pytest.mark.parametrize(
    "duplicate",
    [
        "store_id",
        "envelope_sha256",
        "auth_store",
        "reused_old",
        "old_as_new",
        "auth_as_old",
    ],
)
def test_rolling_admission_stops_at_first_reused_identity(
    cluster, monkeypatch, duplicate
):
    report = fleet_report("data", binary=cluster.binary)
    cluster.auth.update({r["voter"]: r["auth"] for r in report["rotation_restarts"]})
    cluster.evidence.extend(report["rotations"])
    prior = cluster.evidence[-1]
    earlier = report["rotation_restarts"][:3]
    cluster.restarts.extend(earlier)
    previous = next(iter(earlier[-1]["progress"]["predecessors"].values()))["key"][
        "sha256"
    ]
    progress = report["rotation_restarts"][3]["progress"]
    first = next(iter(progress["predecessors"].values()))["key"]
    candidate = [r for r in report["catalog_rotations"] if r["voter"] == 1]
    if duplicate == "auth_store":
        candidate[-1]["store_id"] = cluster.auth[3]["store_id"]
    elif duplicate == "reused_old":
        first["sha256"] = previous
    elif duplicate == "old_as_new":
        candidate[-1]["envelope_sha256"] = previous
    elif duplicate == "auth_as_old":
        first["sha256"] = cluster.auth[3]["sha256"]
    else:
        candidate[-1][duplicate] = prior[duplicate]

    def rotate(cli, home, root, voter, targets, checkpoint, *, reserved, **kwargs):
        assert voter == 1
        assert ("store", prior["store_id"]) in reserved
        assert ("envelope", prior["envelope_sha256"]) in reserved
        assert ("store", cluster.auth[3]["store_id"]) in reserved
        checkpoint.write_bytes(b"published")
        assert ("envelope", previous) in reserved
        return candidate, progress

    stopped = []
    cluster.create_rings(1, voters.CATALOG_STORES)
    old = cluster.rings(1) / "1"
    voters.write_file(old / "profile", "{}")
    monkeypatch.setattr(cluster.api, "stop", stopped.append)
    monkeypatch.setattr(cluster, "check", lambda **kwargs: None)
    monkeypatch.setattr(cluster, "catalog_stores", lambda node: ())
    monkeypatch.setattr(cluster, "launch", lambda *_: pytest.fail("unexpected launch"))
    monkeypatch.setattr(local_rotation, "rotate", rotate)
    with pytest.raises(ValueError, match="reused (store|envelope)"):
        cluster.rotate_catalog(write_during_rotation=False)
    assert stopped == [1]
    assert set(p.name for p in old.iterdir()) == {*voters.CATALOG_STORES, "profile"}
    assert cluster.evidence == report["rotations"]
    assert cluster.restarts == earlier and not cluster.saved_checkpoints


@pytest.mark.parametrize("change", ["binary", "live", "checkpoint"])
def test_restarts_recheck_ownership_before_dispatch(cluster, monkeypatch, change):
    monkeypatch.setattr(
        cluster.api, "start_process", lambda *_: pytest.fail("unexpected launch")
    )
    if change == "binary":
        cluster.cli.write_bytes(b"changed")
        with pytest.raises(ValueError, match="executable changed"):
            cluster.launch(1, 1)
    elif change == "live":
        cluster.api.processes[1] = object()
        with pytest.raises(ValueError, match="stopped voter"):
            cluster.launch_cold(1, [])
    else:
        monkeypatch.setattr(cluster, "verify_fleet", lambda: {})
        checkpoint = cluster.workspace / "checkpoint"
        checkpoint.write_bytes(b"before")
        cluster.saved_checkpoints[1] = voters.pin_file(checkpoint)
        cluster.restarts.append({"voter": 1})
        checkpoint.write_bytes(b"new cut")
        with pytest.raises(ValueError, match="checkpoint changed"):
            cluster.complete_rotation(1)


def test_durable_auth_identity_and_no_bootstrap_on_restore(cluster, monkeypatch):
    row = fleet_report("data", binary=cluster.binary)["rotation_restarts"][0]["auth"]
    owner = row["key_dependency"]["member"]
    checkpoint = (
        b"AFROOTI1" + (1).to_bytes(4, "little") + bytes.fromhex(owner.split("/")[-1])
    )
    root = cluster.storage.paths[4] / voters.AUTH_ROOT
    root.mkdir(parents=True)
    (root / "root_identity.checkpoint").write_bytes(
        checkpoint + zlib.crc32(checkpoint).to_bytes(4, "little")
    )
    probes = []

    def run(cmd):
        assert cmd[-4:] == [
            "verify-directory-key",
            root / "directory.key",
            owner,
            cluster.rings(4) / "auth",
        ]
        return json.dumps(dict(row, secret="discard"))

    monkeypatch.setattr(voters, "run", run)
    monkeypatch.setattr(
        voters, "verify_account", lambda address, _: probes.append(address)
    )
    cluster.verify_auth(4, "source")
    cluster.verify_auth(4, "restored")
    assert cluster.auth[4] == row
    row["sha256"] = "b" * 64
    with pytest.raises(RuntimeError, match="auth enrollment changed"):
        cluster.verify_auth(4, "changed")
    assert probes == ["source", "restored"]


@pytest.mark.parametrize("anonymous,authorized", [(200, 200), (403, 302), (401, 200)])
def test_account_probe_requires_denial_then_direct_read(
    monkeypatch, anonymous, authorized
):
    from types import SimpleNamespace

    requests = []

    class Connection:
        def __init__(self, address, timeout):
            assert address == "127.0.0.1:12345"
            assert timeout > 0

        def request(self, method, path, headers):
            assert (method, path) == ("GET", "/auth/v1/me")
            requests.append("Authorization" in headers)

        def getresponse(self):
            return SimpleNamespace(
                status=authorized if requests[-1] else anonymous,
                read=lambda: b'{"username":"admin"}',
            )

        def close(self):
            pass

    monkeypatch.setattr(voters, "HTTPConnection", Connection)
    with pytest.raises(RuntimeError, match="address"):
        voters.verify_account("remote:12345", "fixture")
    if anonymous == 200 or authorized != 200:
        with pytest.raises(RuntimeError):
            voters.verify_account("127.0.0.1:12345", "fixture")
    else:
        voters.verify_account("127.0.0.1:12345", "fixture")
    assert requests == ([False] if anonymous == 200 else [False, True])


@pytest.mark.parametrize(
    "fault", ["extra", "auth-extra", "auth", "replica", "linked", "valid"]
)
def test_live_reopen_checks_full_store_and_auth_inventory(cluster, fault):
    node = 1
    root = cluster.storage.paths[node]
    auth = root / voters.AUTH_ROOT
    auth.mkdir(parents=True)
    (auth / "directory.key").write_bytes(b"account")
    cluster.auth[node] = dict(sha256=hashlib.sha256(b"account").hexdigest())
    targets = cluster.catalog_stores(node)
    rows, _ = _rotation(node, targets, cluster.binary, 1)
    cluster.evidence.extend(rows)
    for row in rows:
        directory = root / "replicas" / row["store"]
        directory.mkdir(parents=True)
        content = row["store"].encode()
        (directory / "directory.key").write_bytes(content)
        row["envelope_sha256"] = hashlib.sha256(content).hexdigest()
    if fault == "valid":
        cluster.verify_envelopes(node, targets)
        return
    if fault in ("extra", "auth-extra"):
        extra = (auth if fault == "auth-extra" else root / "replicas") / "extra"
        extra.mkdir()
        (extra / "directory.key").write_bytes(b"unaccounted")
    elif fault == "linked":
        (auth / "linked").symlink_to(directory)
    else:
        ((auth if fault == "auth" else directory) / "directory.key").write_bytes(
            b"changed"
        )
    with pytest.raises(ValueError, match="inventory|envelope changed|linked"):
        cluster.verify_envelopes(node, targets)
