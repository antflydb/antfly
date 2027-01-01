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

"""Exercise encrypted catalog replacement on a real, stopped QuePaxa majority."""

import json
import os
import re
import secrets
import subprocess

import pytest
import requests

import test_backup_restore as backup
from conftest import (
    AUTH_BOOTSTRAP_PASSWORD,
    DEFAULT_ANTFLY_BIN,
    REPO_ROOT,
    resolve_binary_path,
)
from e2e_scheduler import e2e_resource
from helpers import wait_until, write_private_fixture
from process_lifecycle import stop_processes
from recovery_files import assert_no_cleartext, embedded_markers, file_sha256
from test_encrypted_volume_recovery import keyring


def _checkpoint(cluster, node, root, rings, *, rotated=False):
    """Bind the native receipt to the stopped selector and independently opened keys."""
    from recovery.evidence import canonical_json_sha256

    scope = cluster.catalog_incarnation.encode().hex()
    generations = backup.directory_envelope_members(root, track_payloads=True)[2]
    selected = backup.resolve_catalog_generation(root, generations)
    assert selected.snapshot is not None
    targets = {t.role: t for t in backup._catalog_targets(node, scope)}
    pin = selected.catalog_pin(
        targets["wal"].owner, [1, 2, 3], cluster.voter_generation
    )
    cmd = [
        cluster.cli_binary,
        "storage",
        "verify-quepaxa-compaction",
        root,
        scope,
        str(backup.CATALOG_APP),
        str(backup.CATALOG_GROUP),
        "1",
        "--catalog-node",
        str(node),
        "--catalog-voters",
        "1,2,3",
        "--catalog-keyring",
        rings["METADATA"],
    ]
    if cluster.voter_generation:
        cmd.extend(["--voter-generation", cluster.voter_generation])
    report = json.loads(
        subprocess.check_output(cmd, env=cluster.process_env, timeout=30)
    )
    image = report.pop("catalog_snapshot")
    assert report == dict(
        version=1,
        incarnation=scope,
        application=backup.CATALOG_APP,
        epoch=1,
        **{
            name: value
            for name, value in pin.items()
            if name not in ("selector_sha256", "catalog_owner", "catalog_install")
        },
    )
    suffix = "-next" if rotated else ""
    assert image["owner"] == pin["catalog_owner"]
    assert image["changed"] is False
    assert image["wrapping_key_id"] == "METADATA" + suffix
    assert image["sha256"] == file_sha256(selected.snapshot).hex()
    stores = {}
    for label, target in targets.items():
        path = selected.wal if label == "wal" else root / target.path
        role = target.role.upper()
        opened = backup._verify_directory_key(
            cluster.cli_binary, path, target.owner, rings[role], role + suffix
        )
        stores[label] = canonical_json_sha256(opened["store_id"])
    return dict(pin=pin, package=image["sha256"], stores=stores)


def _replace(cluster, roots, rings, prior):
    retired = cluster.root / "retired-catalog"
    roots[3].rename(retired)
    old = cluster._metadata_command(2, recover=True)
    cluster.voter_generation = secrets.token_hex(16)
    plan = cluster.root / "replacement.json"
    write_private_fixture(
        plan,
        {
            "sources": [{"node": n, "root": str(roots[n])} for n in (1, 2)],
        },
    )
    command = cluster._metadata_command(3, recover=True)
    repair = [*command, "--quepaxa-rebuild", str(plan)]

    def invoke(cmd, *, env=None, failure=None):
        result = subprocess.run(
            cmd,
            capture_output=True,
            text=True,
            timeout=90 if cmd == repair else 15,
            env=cluster.process_env if env is None else env,
        )
        if failure is None:
            assert result.returncode == 0, result.stderr[-900:]
        else:
            assert result.returncode == 1, result.stderr[-900:]
            assert re.search(rf"\b{re.escape(failure)}\b", result.stderr), (
                result.stderr[-900:]
            )

    for override, expected in (
        ({"ANTFLY_QUEPAXA_PEER_KEY": secrets.token_hex(32)}, "ReplicaManifestMismatch"),
        ({"ANTFLY_QUEPAXA_METADATA_KEYRING": str(rings["WAL"])}, "Unavailable"),
        ({"ANTFLY_QUEPAXA_WAL_KEYRING": str(rings["METADATA"])}, "Unavailable"),
    ):
        invoke(repair, env=cluster.process_env | override, failure=expected)
        assert not roots[3].exists()
        assert (
            not roots[3]
            .with_name(roots[3].name + ".staging-" + cluster.voter_generation)
            .exists()
        )
        assert all(
            not (root / "quepaxa-generation.v1").exists() for root in roots.values()
        )

    def inspect():
        result = {}
        for node, root in roots.items():
            assert (
                root / "quepaxa-generation.v1"
            ).read_text() == cluster.voter_generation
            result[node] = _checkpoint(cluster, node, root, rings)
        return result

    invoke(repair)
    rebuilt = inspect()
    anchor = rebuilt[3]["pin"]
    for node, record in rebuilt.items():
        pin = record["pin"]
        assert pin["id"] != prior[node]["pin"]["id"]
        assert pin["cut_index"] == pin["snapshot_index"] == anchor["cut_index"]
        assert pin["cut_hash"] == pin["snapshot_hash"] == anchor["cut_hash"]
    assert anchor["catalog_install"] is True
    assert len({v["package"] for v in rebuilt.values()}) == 3
    ids = {store for v in rebuilt.values() for store in v["stores"].values()}
    assert len(ids) == 6 and ids.isdisjoint(prior[3]["stores"].values())

    # Model power loss between the second survivor's durable selector and
    # transport marker. Keep the actual sealed image, WAL and selector intact.
    pin = rebuilt[2]["pin"]
    stage = roots[2] / ("quepaxa-wal-" + pin["id"]) / "quepaxa-rebuild.pending"
    intent = (
        f"AFQRB1/{cluster.catalog_incarnation}/{'0' * 32}/{cluster.voter_generation}"
        f"/3/2/{pin['id']}/{pin['cut_index']}/{pin['cut_hash']}"
    )
    write_private_fixture(stage, intent)
    (roots[2] / "quepaxa-generation.v1").unlink()
    invoke(old, failure="CatalogRebuildPending")
    # A mismatched recovery intent cannot finish the generation change.
    write_private_fixture(stage, intent.replace("/3/2/", "/3/1/"))
    invoke(repair, failure="WrongVoterGeneration")
    assert not (roots[2] / "quepaxa-generation.v1").exists()
    write_private_fixture(stage, intent)
    for _ in range(2):
        invoke(repair)
        assert not stage.exists()
        assert inspect() == rebuilt

    stale = command.copy()
    stale[stale.index("--replica-root-dir") + 1] = str(retired)
    invoke(stale, failure="WrongVoterGeneration")
    return rebuilt


def _rotate_replacement(cluster, root, auth_root, rings, initial):
    """The two surviving voters keep their keys. The new disk gets its own profile."""
    fresh = {
        role: keyring(cluster.root / f"{role}-next.json", role + "-next")
        for role in ("METADATA", "WAL")
    }
    command, _ = backup._metadata_rotation_plan(
        cluster.cli_binary,
        "quepaxa",
        3,
        root,
        cluster.root / "rotation.json",
        cluster.catalog_incarnation,
        rings,
        fresh,
        independent_auth_root=auth_root,
        voter_generation=cluster.voter_generation,
        env=cluster.process_env,
    )
    for pending in (["metadata"], []):
        result = subprocess.check_output(
            [*command, "--advance"], timeout=45, env=cluster.process_env
        )
        assert json.loads(result)["pending"] == pending
    rotated = _checkpoint(cluster, 3, root, fresh, rotated=True)
    assert rotated["pin"] == initial["pin"]
    assert rotated["stores"] == initial["stores"]
    assert rotated["package"] != initial["package"]
    cluster.voter_consensus_keyrings[3] = {
        f"ANTFLY_QUEPAXA_{role}_KEYRING": str(ring) for role, ring in fresh.items()
    }
    return fresh, rotated


def _stop(cluster):
    stop_processes(cluster.data_procs, grace_s=30)
    stop_processes(cluster.metadata_procs, grace_s=30)


def _recover(cluster, survivor, committed):
    # Require the replacement in the first quorum, before the other donor rejoins.
    cluster.restart_crashed_nodes(
        metadata=True, indices=(survivor - 1, 2), startup_timeout_s=45
    )
    missing = 3 - survivor
    observations = {}
    for offline in (missing, None):
        if offline is None:
            cluster.restart_crashed_node(
                metadata=True, index=missing - 1, startup_timeout_s=45
            )
        rows = backup._quepaxa_catalog_samples(
            cluster,
            cluster.catalog_incarnation,
            offline=offline,
            cut=committed["index"],
        )
        assert all(row["prefix"] == committed["prefix"] for row in rows)
        observations["rejoined" if offline is None else "quorum"] = rows
    cluster.restart_crashed_nodes(
        metadata=False, indices=(0, 1, 2), startup_timeout_s=45
    )
    assert wait_until(cluster.all_data_nodes_registered, timeout_s=50), (
        cluster.debug_logs()
    )
    return observations


@e2e_resource("antfly_process")
@pytest.mark.skipif(
    os.environ.get("ANTFLY_E2E_QUEPAXA") != "1",
    reason="set ANTFLY_E2E_QUEPAXA=1 to run QuePaxa qualification",
)
def test_encrypted_quepaxa_compacted_catalog_rebuild_retry_and_rejoin(
    monkeypatch, request
):
    from encrypted_volumes import encrypted_disk, record_volume_evidence

    monkeypatch.syspath_prepend(str(REPO_ROOT.parent / "scripts"))
    from recovery.quepaxa_qualification import CATALOG_REBUILD, validate_catalog_rebuild

    with encrypted_disk("quepaxa-rebuild") as (work, offline):
        receipt = _run(monkeypatch, work, offline)
        validate_catalog_rebuild({CATALOG_REBUILD: receipt})
    request.node.user_properties.append((CATALOG_REBUILD, json.dumps(receipt)))
    record_volume_evidence(request, checkpoint_remount=True)


def _run(monkeypatch, work, offline):
    binary = resolve_binary_path(os.environ.get("ANTFLY_BIN", str(DEFAULT_ANTFLY_BIN)))
    backup._isolate_session_auth(monkeypatch, work)
    rings = backup._quepaxa_session_keys(monkeypatch, work)
    cluster = backup.MetadataPgwireRecoveryCluster(
        binary, backend="quepaxa", root_parent=work, catalog_compact_after_entries=1
    )
    failed = True
    try:
        auth = backup._session_auth_roots(cluster)
        roots = {node: cluster.root / f"metadata-{node}-replicas" for node in (1, 2, 3)}
        marker = secrets.token_hex(32)
        table = "rebuilt_" + secrets.token_hex(12)
        # Establish document placement and decoder readiness on the original
        # roster. The second table, below, must be new to the lagging voter.
        with requests.Session() as admin:
            admin.auth = ("admin", AUTH_BOOTSTRAP_PASSWORD)
            backup._create_cluster_table_when_admitted(
                cluster, admin, "rebuild_baseline", {"num_shards": 1}, timeout_s=45
            )
        with cluster.connect() as db:
            backup._create_quepaxa_relation(
                cluster,
                db,
                "CREATE TABLE rebuild_seed (id BIGINT PRIMARY KEY, note TEXT)",
            )
            db.execute(f"INSERT INTO rebuild_seed VALUES (1, '{marker}')")
        # Live checkpointing is opportunistic. Force startup compaction on
        # all three voters after observing their applied prefix, including
        # the voter whose disk we will retain outside the active roster.
        seed = backup._quepaxa_catalog_samples(cluster, cluster.catalog_incarnation)[0]
        stop_processes(cluster.metadata_procs, grace_s=30)
        cluster.restart_crashed_nodes(
            metadata=True, indices=(0, 1, 2), startup_timeout_s=45
        )
        observed = backup._quepaxa_catalog_samples(
            cluster, cluster.catalog_incarnation, cut=seed["index"]
        )
        assert all(row["prefix"] == seed["prefix"] for row in observed)
        for node, root in roots.items():
            assert (root / backup.QUEPAXA_SELECTOR).is_file(), (
                f"catalog voter {node} did not select a checkpoint after recovery"
            )
            assert not (root / "wal").exists(), (
                f"catalog voter {node} retained its initial journal"
            )

        # Voter 2 misses the entire new table. Restart voter 1 on the surviving
        # majority to force startup compaction beyond the absent voter's log.
        stop_processes([cluster.metadata_procs[1]], grace_s=30)
        with requests.Session() as admin:
            admin.auth = ("admin", AUTH_BOOTSTRAP_PASSWORD)
            backup._create_cluster_table_when_admitted(
                cluster,
                admin,
                table,
                {"num_shards": 1},
                offline_metadata=1,
                timeout_s=45,
            )
            doc = {"value": secrets.token_hex(32)}
            backup._batch_cluster_docs_when_writable(
                cluster,
                admin,
                table,
                inserts={"probe": doc},
                offline_metadata=1,
                timeout_s=45,
            )
            committed = backup._quepaxa_catalog_samples(
                cluster, cluster.catalog_incarnation, offline=2
            )[0]
            stop_processes([cluster.metadata_procs[0]], grace_s=30)
            cluster.restart_crashed_node(metadata=True, index=0, startup_timeout_s=45)
            _stop(cluster)
            cluster.catalog_compact_after_entries = None
            prior = {
                node: _checkpoint(cluster, node, root, rings)
                for node, root in roots.items()
            }
            assert prior[2]["pin"]["snapshot_index"] < committed["index"]
            assert prior[1]["pin"]["snapshot_index"] >= committed["index"]
            rebuilt = _replace(cluster, roots, rings, prior)
            assert rebuilt[3]["pin"]["cut_index"] >= committed["index"]
            fresh, rotated = _rotate_replacement(
                cluster, roots[3], auth[3], rings, rebuilt[3]
            )
            cluster.remount_stopped_volume(offline)
            remounted = _checkpoint(cluster, 3, roots[3], fresh, rotated=True)
            assert remounted == rotated
            for root in [*roots.values(), cluster.root / "retired-catalog"]:
                assert_no_cleartext(
                    root,
                    [
                        *embedded_markers(table.encode()),
                        *embedded_markers(marker.encode()),
                    ],
                )

            extra = secrets.token_hex(32)
            quorums = []
            for survivor in (2, 1):
                quorums.append(_recover(cluster, survivor, committed))
                for endpoint in cluster.data_api_urls:
                    observed = wait_until(
                        lambda base=endpoint: backup._lookup_doc_from_url(
                            admin,
                            base,
                            table,
                            "probe",
                            consistency="read_index",
                            fields="value",
                        ),
                        timeout_s=45,
                    )
                    assert observed is not None and observed["value"] == doc["value"]
                with cluster.connect_after_recovery() as db:
                    if survivor == 2:
                        db.execute(f"INSERT INTO rebuild_seed VALUES (2, '{extra}')")
                    assert db.execute(
                        "SELECT note FROM rebuild_seed ORDER BY id"
                    ).fetchall() == [
                        (marker,),
                        (extra,),
                    ]
                if survivor == 2:
                    committed = backup._quepaxa_catalog_samples(
                        cluster, cluster.catalog_incarnation
                    )[0]
                    _stop(cluster)
        failed = False
        return dict(
            prior=[prior[n] for n in (1, 2, 3)],
            rebuilt=[rebuilt[n] for n in (1, 2, 3)],
            rewrapped=rotated["package"],
            remounted=remounted["package"],
            quorums=quorums,
        )
    finally:
        cluster.stop(test_failed=failed)
