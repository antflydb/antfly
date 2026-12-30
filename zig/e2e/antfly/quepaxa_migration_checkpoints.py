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

"""Compact and authenticate a stopped QuePaxa donor before migration handoff."""

import json
import os
import shutil
import subprocess
import time
from pathlib import Path

import pytest

import test_backup_restore as backup
from encryption_qualification import range_rows
from recovery_files import assert_no_cleartext, file_sha256

with pytest.MonkeyPatch.context() as imports:
    imports.syspath_prepend(str(backup.REPO_ROOT.parent / "scripts"))
    from recovery.evidence import unique_fields
    from recovery.quepaxa_compaction import verify_compaction
    from recovery.quepaxa_journals import (
        SELECTOR_NAME,
        check_result_journals,
        resolve_generation,
    )
    from recovery.replica_directories import Directory


def _selected(root, group):
    _, _, generations, _ = backup.directory_envelope_members(root, track_payloads=True)
    selected = resolve_generation(root, generations)
    cursor = selected.checkpoint_dir / "quepaxa-applied.v1"
    return selected, generations, backup.applied_checkpoint(cursor.read_bytes(), group)


def _verify_cut(target, node, group, root, minimum):
    selected, generations, (application, applied) = _selected(root, group)
    assert selected.snapshot and selected.selector_sha256
    assert application == minimum[0]
    assert applied >= selected.snapshot_index >= minimum[1] > 0
    shard = backup.QuePaxaShard(group, application)
    owner = shard.wal_owner(node, target.catalog_incarnation.encode().hex())
    journal = Directory("wal", str(selected.wal.relative_to(root)), owner)
    check_result_journals(root, generations, [journal])
    env = target.process_env | target.voter_consensus_keyrings.get(node, {})
    ring = Path(env["ANTFLY_QUEPAXA_WAL_KEYRING"])
    backup._verify_directory_key(
        target.cli_binary,
        selected.wal,
        owner,
        ring,
        json.loads(ring.read_text())["active"],
    )
    scope = env["ANTFLY_QUEPAXA_DATA_SNAPSHOT_SCOPE"]
    # The verifier pins the transfer ring in this process. Pass the matching
    # profile and the donor's peer credential only to the offline CLI.
    setting = "ANTFLY_QUEPAXA_DATA_SNAPSHOT_KEYRING"
    assert os.environ[setting] == env[setting]
    envelope = selected.wal / "directory.key"
    copy = dict(
        owner=owner,
        path=str(envelope),
        **backup.generation_fields(journal, selected, scope, generations, {}),
    )

    def native(command, timeout):
        result = subprocess.run(
            command, env=env, capture_output=True, timeout=timeout, check=True
        )
        return json.loads(result.stdout, object_pairs_hook=unique_fields)

    observed = []
    receipt = verify_compaction(
        copy, target.cli_binary, envelope, observed, time.monotonic() + 30, native
    )
    assert backup.current_generations(observed)
    pin = receipt["quepaxa_generation"]
    return {
        "group": group,
        "node": node,
        "epoch": shard.epoch,
        "index": pin["snapshot_index"],
        "selector_sha256": pin["selector_sha256"],
        "sha256": receipt["quepaxa_package_sha256"],
    }, selected.snapshot.relative_to(root)


def prime_quepaxa_checkpoints(target, session, table, topology, rows, markers):
    """Cover every imported range with a real selected, cold-reopened WAL."""
    assert target.backend == target.data_backend == "quepaxa"
    batch = range_rows("checkpoint")
    assert batch.keys().isdisjoint(rows)
    backup._batch_cluster_docs_when_writable(target, session, table, inserts=batch)
    expected = rows | batch
    probes = list(markers)
    for value in batch.values():
        probes.extend(backup._retained_row_markers(value))
    # Require the new rows themselves to span the complete range set.
    read = backup._assert_group_local_rows
    read(target, topology, batch, consistency="read_index")

    node = target.data_node_ids[0]
    replica = target._data_volume(node) / f"data-{node}-replicas"
    roots = {
        group: (replica / backup.QuePaxaShard.wal_path(group, node, 1)).parent
        for group in sorted(topology[1])
    }

    def stop_donor():
        process = target.data_procs[0]
        process.kill()
        process.wait(timeout=10)
        read(target, topology, expected, voters=(1, 2), consistency="read_index")

    stop_donor()
    before = {g: _selected(root, g) for g, root in roots.items()}
    command = target._data_command

    def compact(index):
        assert index == 0
        return [*command(index), "--quepaxa-compact-after-slots", "1"]

    # Only this donor runs with the smaller threshold. In particular the
    # subsequent cold reopen and learner join use the original command.
    with pytest.MonkeyPatch.context() as patch:
        patch.setattr(target, "_data_command", compact)
        target.restart_crashed_node(metadata=False, index=0)

    def published():
        target.assert_processes_alive()
        return all(
            (root / SELECTOR_NAME).is_file() and not before[g][0].wal.exists()
            for g, root in roots.items()
        )

    assert backup.wait_until(published, timeout_s=90, interval_s=0.25), (
        "QuePaxa checkpoint selection did not finish"
    )
    read(target, topology, expected, voters=(0,))
    stop_donor()
    receipts, pins = [], {}
    retained = target.root.parent / "retained-quepaxa"
    for group, root in roots.items():
        saved = retained / root.relative_to(replica)
        shutil.copytree(root, saved, symlinks=True)
        receipt, package = _verify_cut(target, node, group, saved, before[group][2])
        receipts.append(receipt)
        pins[root / SELECTOR_NAME] = receipt["selector_sha256"]
        pins[root / package] = receipt["sha256"]
    assert_no_cleartext(retained, probes)
    target.restart_crashed_node(metadata=False, index=0)
    read(target, topology, expected, consistency="read_index")
    for path, digest in pins.items():
        assert file_sha256(path).hex() == digest
    return expected, probes, receipts
