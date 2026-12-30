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

"""Interrupt and recover a retained-copy rewrap in fresh controller processes."""

import json
import os
import secrets
import subprocess
import sys
from pathlib import Path

import pytest

import test_backup_restore as backup
from recovery_files import file_sha256
from replica_operation import SCRIPTS, _WORKER

with pytest.MonkeyPatch.context() as patch:
    patch.syspath_prepend(str(SCRIPTS))
    from recovery.operation_detached import capture_copy
    from recovery.operation_voter_recovery import recovery_spec


def operate_detached(
    target, root, donor, predecessor, successor, inventory, stopped, count, inspect
):
    home = target.root / "controller-retained"
    home.mkdir(mode=0o700)
    state = home / "state"
    state.mkdir(mode=0o700)
    secret = home / "controller.key"
    with os.fdopen(
        os.open(secret, os.O_CREAT | os.O_EXCL | os.O_WRONLY, 0o600), "wb"
    ) as out:
        out.write(secrets.token_bytes(32))
    # One durable prefix, then a worker exits after the final native write
    # but before accepting its receipt. Reconcile without touching the donor.
    batch = (count + 1) // 2
    limits = dict(
        max_rows=batch, max_bytes=4 << 30, memory_bytes=128 << 20, concurrency=1
    )
    operation = dict(
        version=1,
        backend=target.backend,
        operation="rewrap",
        operation_id=secrets.token_hex(16),
        limits=limits,
        spec=dict(
            scope="detached_voter",
            root=str(root),
            donor=str(donor),
            frozen=capture_copy(root, donor, json.loads(stopped.read_bytes()), limits),
            current=str(predecessor),
            successor=str(successor),
            antfly=str(Path(target.cli_binary).absolute()),
            plan=str(stopped),
            plan_sha256=file_sha256(stopped).hex(),
            inventory=str(inventory),
            inventory_sha256=file_sha256(inventory).hex(),
        ),
    )
    path = home / "operation.json"
    path.write_text(json.dumps(operation))
    prior = None

    def turn(action="advance", *, lost=False):
        nonlocal prior
        args = ["--if-match", prior["checkpoint_sha256"]] if prior else []
        if lost:
            args.append("--fixture-lose-stage")
        result = subprocess.run(
            [
                sys.executable,
                "-B",
                "-c",
                _WORKER,
                SCRIPTS,
                action,
                "--plan",
                path,
                "--state-dir",
                state,
                "--controller-secret-file",
                secret,
                "--timeout-seconds",
                "120",
                *args,
            ],
            capture_output=True,
            timeout=135,
        )
        if lost and result.returncode == 75:
            assert not result.stdout
            prior = None
            return turn("status")
        assert result.stdout, (action, result.returncode)
        prior = json.loads(result.stdout)
        assert result.returncode == 0 and not lost, (
            action,
            prior.get("error"),
            prior.get("failure"),
        )
        assert prior["plan"]["plan_sha256"] == backup.canonical_json_sha256(operation)
        return prior

    assert "/detached/" in turn("plan")["plan"]["scope"]
    assert turn()["phase"] == "prepare"
    assert turn()["phase"] == "execute"
    assert turn()["progress"]["files"] == batch
    assert len(json.loads(inspect())["pending"]) == count - batch
    assert turn("pause")["paused"] and not turn("resume")["paused"]
    interrupted = turn(lost=True)
    assert interrupted["phase"] == "execute" and interrupted["claimed"]
    assert interrupted["progress"]["files"] == batch
    assert not json.loads(inspect())["pending"]
    assert turn()["phase"] == "verify"
    assert turn()["phase"] == "publish"
    assert turn()["phase"] == "retire"
    report = turn()
    assert report["finished"] and report["phase"] == "complete"
    assert turn("status") == report
    evidence = report["evidence"]
    assert evidence["verify"] == evidence["publish"]
    assert evidence["retire"] == dict(
        evidence["publish"], keys_destroyed=False, requires_fleet_reconciliation=True
    )
    receipt = evidence["publish"]
    assert receipt["source_inventory_sha256"] == file_sha256(inventory).hex()
    assert receipt["verified_copies"] == len(
        json.loads(inventory.read_bytes())["copies"]
    )
    assert receipt["files"] == count and not receipt["pending"]

    # Export the final cohort from the native stopped-store inspector.
    # Give a fresh recovery operation only its active key and frozen inputs.
    completion = home / "rewrapped.json"
    completion.write_bytes(inspect())
    rotated = home / "rotated.json"
    rotated.write_bytes(inspect("--inventory-profile", "rotated"))
    operation = dict(
        version=1,
        backend=target.backend,
        operation="recover",
        operation_id=secrets.token_hex(16),
        limits=limits,
        spec=recovery_spec(
            root=root,
            donor=donor,
            antfly=target.cli_binary,
            keyring=successor,
            stopped_plan=stopped,
            completion=completion,
            inventory=rotated,
            limits=limits,
        ),
    )
    path = home / "recovery.json"
    path.write_text(json.dumps(operation))
    prior = None
    active = json.loads(successor.read_bytes())["active"]
    assert turn("plan")["plan"]["dependencies"] == [active]
    assert turn()["phase"] == "prepare"
    assert turn()["phase"] == "execute"
    assert turn()["progress"]["files"] == batch
    interrupted = turn(lost=True)
    assert interrupted["phase"] == "execute" and interrupted["claimed"]
    assert interrupted["progress"]["files"] == batch
    assert turn()["phase"] == "verify"
    assert turn()["phase"] == "publish"
    assert turn()["phase"] == "retire"
    recovered = turn()
    assert recovered["finished"] and recovered["phase"] == "complete"
    assert recovered["wait_for"] is None
    assert turn("status") == recovered
    confirmed = recovered["evidence"]["publish"]
    assert confirmed == recovered["evidence"]["verify"]
    assert confirmed["scope"] == "authenticated_primary_inventory"
    assert confirmed["key_reference"] == active
    for key in (
        "stores_sha256",
        "copy_sha256",
        "plan_sha256",
        "verified_copies",
        "files",
    ):
        assert confirmed[key] == receipt[key]
    assert confirmed["completion_sha256"] == file_sha256(completion).hex()
    assert confirmed["inventory_sha256"] == file_sha256(rotated).hex()
    assert not confirmed["consensus_replay_verified"]
    assert not confirmed["serving_reads_verified"]
    assert not confirmed["retirement_authorized"]
    assert not recovered["evidence"]["retire"]["keys_destroyed"]
    return receipt
