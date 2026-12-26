# SPDX-License-Identifier: Apache-2.0
"""Qualify rolling encryption of existing QuePaxa metadata voters."""

import argparse
import base64
import json
import os
import secrets
import subprocess
from pathlib import Path

from hosted_agent_recovery import MetadataCluster
from hosted_catalog_recovery import await_ready, request


def command(cli, *args, check=True):
    return subprocess.run(
        [str(cli), "storage", *map(str, args)],
        capture_output=True,
        text=True,
        timeout=45,
        check=check,
    )


def write_keyring(path):
    path.touch(mode=0o600, exist_ok=False)
    path.write_text(
        json.dumps(
            {
                "active": path.stem,
                "keys": [{"id": path.stem, "key": secrets.token_hex(32)}],
            }
        )
    )


def exercise(cli, metadata, root, role, voter_count):
    root.mkdir()
    catalog = role == "catalog"
    group = (1 << 63) | 1 if catalog else 901
    incarnation = "2" * 32
    application = int.from_bytes(b"AFMCATL1" if catalog else b"AFMJOBS4", "big")
    nodes = tuple(range(1, voter_count + 1))
    cold_quorum = nodes[: voter_count // 2 + 1]
    roster = ",".join(map(str, nodes))
    secrets_by_node = {}
    voters = {}
    canary = "migration_" + secrets.token_hex(12)
    receipts = []

    with MetadataCluster(str(metadata), root, voters=voter_count) as host:
        # Startup interprets an absent wrapping configuration as legacy storage.
        for name in ("ANTFLY_QUEPAXA_WAL_KEYRING", "ANTFLY_QUEPAXA_METADATA_KEYRING"):
            os.environ.pop(name, None)

        def catalog_rows(node):
            status, body = request(
                host, node, "POST", "/internal/v1/catalog/linearizable-snapshot", {}
            )
            assert status == 200, (status, body)
            return {row["name"]: row for row in json.loads(body)["tables"]}

        def start(node, mode="recover"):
            for name, index in (("WAL", 0), ("METADATA", 1)):
                setting = f"ANTFLY_QUEPAXA_{name}_KEYRING"
                if node in secrets_by_node:
                    host.credentials[setting] = str(secrets_by_node[node][index])
                else:
                    host.credentials.pop(setting, None)
            host.start(
                node,
                mode,
                0 if mode == "provision" and not catalog and node == 2 else None,
                catalog=catalog,
            )

        def await_voters(nodes):
            if catalog:
                await_ready(host, nodes)
            else:
                for node in nodes:
                    host.wait_for(node, "agent placement verified")

        def create(value):
            if catalog:
                path = f"/internal/v1/tables/{value}"
                status, body = request(host, 2, "POST", path, {})
                assert status == 201, (status, body)
                receipts.append((value, catalog_rows(2)[value]["table_id"]))
            else:
                row, path = host.create_job(2, value)
                receipts.append((path, row))

        def check_receipts(node):
            if catalog:
                rows = catalog_rows(node)
                for name, table_id in receipts:
                    assert rows[name]["table_id"] == table_id, (node, name, table_id)
            else:
                for path, row in receipts:
                    host.check_read(node, path, 200, row)

        def migrate(node, rings, *, check=True):
            return command(
                cli,
                "migrate-quepaxa-metadata",
                voters[node],
                role,
                node,
                group,
                incarnation,
                roster,
                *rings,
                check=check,
            )

        def verify_envelope(node, purpose, path, ring):
            owner = (
                f"{purpose}/{incarnation.encode().hex()}/{application}/{group}/1/{node}"
            )
            result = command(
                cli, "verify-directory-key", path / "directory.key", owner, ring
            )
            assert (path / "wal.protection").is_file(), path
            return json.loads(result.stdout)["store_id"]

        for node in nodes:
            start(node, "provision")
        await_voters(nodes)
        if not catalog:
            host.wait_for(2, "agent worker assigned group=901 node=2 generation=2")
        create(canary)
        for node in nodes:
            check_receipts(node)
            (marker,) = (root / str(node)).rglob("quepaxa-serving.v1")
            voters[node] = marker.parent
            assert any(
                canary.encode() in file.read_bytes()
                for file in marker.parent.rglob("*")
                if file.is_file()
            ), marker.parent

        all_store_ids = set()
        wrong_ring = root / "wrong-key.json"
        write_keyring(wrong_ring)
        for node in nodes:
            rings = tuple(
                root / f"{role}-{purpose}-{node}.json"
                for purpose in ("journal", "projection")
            )
            for ring in rings:
                write_keyring(ring)
            alive = migrate(node, rings, check=False)
            assert alive.returncode != 0 and "ReplicaAlreadyOpen" in alive.stderr, (
                alive.stderr
            )
            host.stop(node)
            survivor = next(item for item in nodes if item != node)
            check_receipts(survivor)
            secrets_by_node[node] = rings
            metadata_path = voters[node] / "metadata" / "metadata-apply-store"
            pending = voters[node] / "quepaxa-metadata-encryption-pending.v1"
            if node == 1:
                # Block the legacy projection open after the WAL is published.
                fault = metadata_path / "wal.protection"
                assert not fault.exists()
                try:
                    fault.write_bytes(bytes(32))
                    interrupted = migrate(node, rings, check=False)
                    assert (
                        interrupted.returncode != 0
                        and "LsmWalKeyRequired" in interrupted.stderr
                    ), interrupted.stderr
                    assert pending.is_file()
                    assert (voters[node] / "wal" / "directory.key").is_file()
                    assert not (metadata_path / "directory.key").exists()
                finally:
                    fault.unlink(missing_ok=True)
                start(node)
                host.wait_for(node, "MetadataEncryptionMigrationPending")
                host.stop(node)
            result = json.loads(migrate(node, rings).stdout)
            assert (
                result["last_lsn"] > 1
                and result["journal_migrated"] == (node != 1)
                and result["projection_migrated"]
            ), result
            assert not pending.exists()
            denied = migrate(node, (rings[0], wrong_ring), check=False)
            assert (
                denied.returncode != 0
                and not denied.stdout
                and "Unavailable" in denied.stderr
            ), denied.stderr
            retry = json.loads(migrate(node, rings).stdout)
            assert (
                retry["last_lsn"] == result["last_lsn"]
                and not retry["journal_migrated"]
                and not retry["projection_migrated"]
            ), retry
            for purpose, path, ring in (
                ("quepaxa-wal", voters[node] / "wal", rings[0]),
                ("quepaxa-metadata", metadata_path, rings[1]),
            ):
                store_id = verify_envelope(node, purpose, path, ring)
                assert store_id not in all_store_ids
                all_store_ids.add(store_id)
            start(node)
            await_voters((node,))
            check_receipts(node)
            create(f"{canary}_{node}")

        for node in nodes:
            host.stop(node)
        assert len(all_store_ids) == 2 * voter_count
        for node in cold_quorum:
            start(node)
        await_voters(cold_quorum)
        create(f"{canary}_cold")
        for node in cold_quorum:
            check_receipts(node)
        assert tuple(host.processes) == cold_quorum
        for node in cold_quorum:
            host.stop(node)

    markers = (canary.encode(), base64.b64encode(canary.encode()))
    for voter in voters.values():
        for file in voter.rglob("*"):
            if file.is_file():
                payload = file.read_bytes()
                assert all(marker not in payload for marker in markers), file
    print(
        f"{role} ({voter_count} voters): verified {2 * voter_count} envelopes, rolling writes, migration retries and cold quorum recovery",
        flush=True,
    )


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("cli", type=Path)
    parser.add_argument("metadata", type=Path)
    parser.add_argument(
        "root", type=Path, help="parent directory on the qualification volume"
    )
    parser.add_argument("--role", choices=("catalog", "agent"))
    parser.add_argument("--catalog-voters", type=int, choices=(3, 5), default=3)
    args = parser.parse_args()
    for role in (args.role,) if args.role else ("catalog", "agent"):
        exercise(
            args.cli.resolve(strict=True),
            args.metadata.resolve(strict=True),
            args.root / role,
            role,
            args.catalog_voters if role == "catalog" else 3,
        )
