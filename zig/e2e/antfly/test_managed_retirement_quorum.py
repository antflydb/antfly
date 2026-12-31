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

"""Retire a local encrypted predecessor under a live catalog quorum gate."""

import json
import os

import pytest
import test_backup_restore as backups
from helpers import wait_until
from process_lifecycle import metadata_quorum_leader_id

three_by_three_backup_cluster = backups.three_by_three_backup_cluster


@pytest.mark.skipif(
    not os.environ.get("ANTFLY_LIBRARY"), reason="requires configured embedded library"
)
@pytest.mark.parametrize(
    "three_by_three_backup_cluster",
    [
        pytest.param(
            dict(
                backend="raft",
                protect_primary=True,
                protect_raft_transfer=True,
                protect_raft_wal=True,
            ),
            id="raft",
        ),
        backups._quepaxa_backend(protect_quepaxa_replica=True),
    ],
    indirect=True,
)
def test_operator_reclaim_rechecks_catalog_quorum(
    three_by_three_backup_cluster, tmp_path, monkeypatch, record_property
):
    """Lose the actual catalog majority during the last native inventory read."""
    project = backups.REPO_ROOT.parent
    monkeypatch.syspath_prepend(str(project / "scripts"))
    monkeypatch.syspath_prepend(str(project / "py/packages/embedded/src"))
    from recovery import lifecycle, managed
    from recovery.replica_roster import raft_catalog_caught_up
    from test_encrypted_volume_recovery import keyring
    from test_managed_lifecycle import _native_directory_options, rewrap_plan

    cluster = three_by_three_backup_cluster
    incarnation = cluster.metadata_snapshot(0, request_timeout_s=5)["status"][
        "metadata_incarnation"
    ]
    # The operator fences a separate offline directory. No replica file is
    # opened through the embedded API or removed from the running cluster.
    root, options, secret, schema = _native_directory_options(
        tmp_path, monkeypatch, relational=False
    )
    mount = dict(
        directory_owner="offline",
        directory_keyring=str(keyring(tmp_path / "directory.json", "directory")),
    )
    with lifecycle.open_offline(root, mount, options, secret, lambda: None) as db:
        db.create_table("docs", schema)
        table = db.protected_table("docs")
        rewrap = rewrap_plan(table, secret, "file", "new")
        table_type = type(table)
    with lifecycle.open_offline(root, mount, options, secret, lambda: None) as db:
        assert (
            lifecycle.advance(db, rewrap, tmp_path / "rewrap", operator_secret=secret)[
                "phase"
            ]
            == "complete"
        )
    plan = dict(
        operation="retire",
        table=rewrap["table"],
        version=rewrap["version"],
        expected_file_id=rewrap["expected_file_id"],
        envelope_sha256=rewrap["file_envelope_sha256"],
    )
    checkpoint = tmp_path / "retirement"
    approved = tmp_path / "retirement-plan"
    approved.write_text(json.dumps(plan))

    def step(**kwargs):
        store = managed.StorePin(root, mount["directory_owner"])
        return lifecycle.advance_offline(
            store.directory,
            mount,
            options,
            plan,
            checkpoint,
            operator_secret=secret,
            store=store.identity,
            store_pin=store,
            check_current=store.check,
            **kwargs,
        )

    assert step()["phase"] == "verified"
    events = []
    cut = prefix = None
    raft = cluster.backend == "raft"

    def ready_at_cut():
        # Registration can survive an election. Wait separately for each
        # Raft voter to apply the commit selected before the outage.
        nonlocal cut
        samples = cluster.metadata_statuses(request_timeout_s=3)
        if cut is None:
            leader = metadata_quorum_leader_id(samples, cluster_size=3)
            if leader is None:
                return None
            cut = samples[leader - 1]["metadata_raft_commit_index"]
        return raft_catalog_caught_up(samples, [1, 2, 3], incarnation, cut)

    if raft:
        assert wait_until(ready_at_cut, timeout_s=45)

    def approve():
        # Rebuild the observation from independent endpoints on every call.
        nonlocal cut, prefix
        samples = (
            cluster.metadata_statuses(request_timeout_s=3)
            if raft
            else cluster.metadata_snapshots(request_timeout_s=3, annotate_names=False)
        )
        missing = [n for n, row in enumerate(samples, 1) if row is None]
        if len(missing) >= 2:
            events.append("lost")
            raise RuntimeError("catalog majority unavailable")
        offline = missing[0] if missing else None
        # A rejoined majority must still cover the original approved cut.
        if raft:
            statuses = [row for row in samples if row is not None]
            assert raft_catalog_caught_up(
                statuses, [1, 2, 3], incarnation, cut, offline=offline
            )
        else:
            rows = backups._quepaxa_catalog_samples(
                cluster, incarnation, offline=offline, cut=cut
            )
            if cut is None:
                cut, prefix = rows[0]["index"], rows[0]["prefix"]
            assert rows[0]["prefix"] == prefix
        events.append("approved")

    inventory = table_type.file_inventory
    reclaim = table_type.reclaim_retired_file
    stopped = (0, 1)

    def interrupt(table, **kwargs):
        rows = inventory(table, **kwargs)
        if events == ["approved"]:
            for index in stopped:
                proc = cluster.metadata_procs[index]
                proc.kill()
                proc.wait(timeout=10)
            events.append("inventory")
        return rows

    def remove(table, *args, **kwargs):
        result = reclaim(table, *args, **kwargs)
        events.append("removed" if result else "absent")
        if result:
            raise OSError("lost local unlink reply")
        return result

    monkeypatch.setattr(table_type, "file_inventory", interrupt)
    monkeypatch.setattr(table_type, "reclaim_retired_file", remove)
    with pytest.raises(RuntimeError, match="catalog majority unavailable"):
        step(reclaim=True, before_reclaim=approve)
    assert events == ["approved", "inventory", "lost"]
    intent = checkpoint.read_bytes()
    assert json.loads(intent)["phase"] == "reclaiming"
    with pytest.raises(RuntimeError, match="catalog majority unavailable"):
        step(reclaim=True, before_reclaim=approve)
    assert checkpoint.read_bytes() == intent
    assert events[-1] == "lost"
    protected = managed.inspect(root, options, secret, mount=mount)["tables"]["docs"]
    (prior,) = protected["retired"]
    assert prior["presence"] == "file" and prior["file_wrapping_key_id"] == "old"
    events.append("retained")

    cluster.restart_crashed_nodes(metadata=True, indices=stopped)
    assert wait_until(cluster.all_data_nodes_registered, timeout_s=45), (
        cluster.debug_logs()
    )
    if raft:
        assert wait_until(ready_at_cut, timeout_s=45)
    # Lose the reply after a genuine unlink. Resuming with a missing
    # predecessor must repeat both approvals before crediting the receipt.
    with pytest.raises(OSError, match="lost local unlink reply"):
        step(reclaim=True, before_reclaim=approve)
    assert checkpoint.read_bytes() == intent
    assert events[3:] == ["lost", "retained", "approved", "approved", "removed"]
    complete = step(reclaim=True, before_reclaim=approve)
    assert complete["phase"] == "complete"
    assert step(verify_phase="complete") == complete
    assert events[8:] == ["approved", "approved", "absent"]
    reconciled = managed.inspect(
        root, options, secret, mount=mount, reclaimed=[(approved, checkpoint)]
    )["tables"]["docs"]
    assert reconciled["active"] == protected["active"]
    (prior,) = reconciled["retired"]
    assert prior["presence"] == "missing"
    assert prior["reclaim_plan_sha256"] == complete["plan_sha256"]
    record_property(
        "reclaim_quorum",
        json.dumps(dict(backend=cluster.backend, cut=cut, events=events)),
    )
