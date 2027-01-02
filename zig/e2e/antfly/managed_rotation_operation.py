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

"""Exercise the installed CLI controller against a managed Raft cohort."""

import json
import os
import secrets
import subprocess
import sys
import time
import traceback
from pathlib import Path

import pytest

from recovery_files import file_sha256
from replica_operation import SCRIPTS, _WORKER

with pytest.MonkeyPatch.context() as patch:
    patch.syspath_prepend(str(SCRIPTS))
    from recovery import operation_rotation as rotation


class RotationOperations:
    """One independent controller slot per enrolled follower in the drill."""

    def __init__(self, cluster, route, name, policy, admin, lookup):
        self.cluster = cluster
        self.route = route
        self.admin = admin
        self.plans = {}
        self.previous = {}
        self.root = cluster.root.resolve() / "managed-rotation-operations"
        self.root.mkdir(mode=0o700)
        assert rotation._hex(route["primary_policy"], 16) == policy
        assert lookup["target"]["table"] == name

    def _create(self, voter):
        target = rotation.rotation_target(
            self.cluster,
            self.route,
            store_id=voter,
            sequence=1,
            file_key_id="disk-next",
            field_key_id="fields-next",
            deadline=time.monotonic() + 10,
            auth=self.admin,
        )
        home = self.root / str(voter)
        for path in (home, home / "state", home / "observer"):
            path.mkdir(mode=0o700)
        for key in (home / "controller.key", home / "observer.key"):
            with os.fdopen(
                os.open(key, os.O_WRONLY | os.O_EXCL | os.O_CREAT, 0o600), "wb"
            ) as handle:
                handle.write(secrets.token_bytes(32))
        plan = dict(
            version=1,
            operation="rotate",
            backend=self.cluster.backend,
            operation_id=secrets.token_hex(16),
            limits=dict(
                max_rows=32, memory_bytes=128 << 20, max_bytes=1 << 30, concurrency=1
            ),
            spec=dict(
                target=target,
                observer_dir=str(home / "observer"),
                observer_secret=str(home / "observer.key"),
                observer_sha256=file_sha256(home / "observer.key").hex(),
            ),
        )
        (home / "plan.json").write_text(json.dumps(plan))
        self.plans[voter] = plan

    def _advance(self, voter, *, inventory=None):
        home = self.root / str(voter)
        plan = self.plans[voter]
        args = [
            sys.executable,
            "-B",
            "-c",
            _WORKER,
            SCRIPTS,
            "--state-dir",
            home / "state",
            "--plan",
            home / "plan.json",
            "--controller-secret-file",
            home / "controller.key",
            "--timeout-seconds",
            "25",
            "advance",
        ]
        if voter in self.previous:
            args.extend(["--if-match", self.previous[voter]["checkpoint_sha256"]])
        env = dict(
            os.environ, ANTFLY_USERNAME=self.admin[0], ANTFLY_PASSWORD=self.admin[1]
        )
        env.pop("ANTFLY_TOKEN", None)
        observed = []

        def record_error(exc):
            observed.append(
                (
                    type(exc).__name__,
                    [
                        (Path(frame.filename).name, frame.lineno)
                        for frame in traceback.extract_tb(exc.__traceback__)
                    ],
                )
            )

        config = (
            self.cluster.rotation_recovery_configs[voter - 4] if inventory else None
        )
        with pytest.MonkeyPatch.context() as scoped:
            scoped.syspath_prepend(str(SCRIPTS))
            with rotation.serve_rotation_observer(
                self.cluster,
                plan,
                inventory=inventory,
                recovery_config=config,
                observation_error=record_error,
            ):
                result = subprocess.run(args, env=env, capture_output=True, timeout=35)
        assert result.stdout, ("managed rotation controller failed", result.returncode)
        report = json.loads(result.stdout)
        assert report["plan"]["plan_sha256"] == rotation.digest(plan)
        self.previous[voter] = report
        if result.returncode:
            assert report["claimed"] and not report["finished"]
            print(
                "managed rotation retry",
                voter,
                report["phase"],
                report.get("failure"),
                observed,
            )
            return None
        return report

    def phase(self, voter):
        if voter not in self.plans:
            try:
                self._create(voter)
            except (OSError, ValueError) as exc:
                print(
                    "rotation preflight retry",
                    voter,
                    type(exc).__name__,
                    [
                        (Path(frame.filename).name, frame.lineno)
                        for frame in traceback.extract_tb(exc.__traceback__)
                    ],
                )
                return None
        prior = self.previous.get(voter, {})
        awaiting_stop = prior.get("phase") == "retire" and not prior["progress"].get(
            "stopped_verified"
        )
        if not prior.get("finished") and not awaiting_stop:
            report = self._advance(voter)
            if not report or not report["publication_started"]:
                return None
            if report["phase"] == "retire" and "publish" in prior.get("evidence", {}):
                raise AssertionError("cold rejoin did not complete")
            if report["finished"]:
                receipt = report["evidence"]["retire"]
                assert receipt["cold_recovery"] and receipt["successor_only"]
                assert receipt["key_retired"] is False
        try:
            status = rotation._request(
                self.plans[voter]["spec"]["target"],
                time.monotonic() + 5,
                auth=self.admin,
            )
        except (ValueError, OSError):
            return None
        # An early native completion still needs a durable publication turn.
        if status["phase"] == "installed" or (
            status["phase"] == "rotation_selected"
            and self.previous[voter]["phase"] == "publish"
        ):
            return None
        return status["phase"]

    def stopped(self, voter, inventory):
        before = self.previous[voter]
        assert (
            before["phase"] == "retire"
            and before["evidence"]["publish"]["requires_cold_rejoin"]
            and before["wait_for"] == "stopped_recovery"
        )
        report = self._advance(voter, inventory=inventory)
        assert report and report["phase"] == "retire" and not report["finished"]
        assert report["progress"]["stopped_verified"] is True
        assert report["wait_for"] == "cold_rejoin"
        assert report["progress_sha256"] != before["progress_sha256"]
