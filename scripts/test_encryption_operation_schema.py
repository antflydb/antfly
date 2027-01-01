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

"""Validate actual encryption CLI responses with the scripts project's JSON Schema tooling."""

import hashlib
import json
import secrets
import subprocess
import sys
import unittest
from contextlib import nullcontext
from datetime import UTC, datetime, timedelta
from pathlib import Path
from tempfile import TemporaryDirectory
from unittest.mock import patch

from jsonschema import Draft202012Validator

SCRIPTS = Path(__file__).resolve().parent
SCHEMA = SCRIPTS.parent / "docs/operations/encryption-operation-report-v1.schema.json"
PLAN_SCHEMA = SCHEMA.with_name("encryption-operation-plan-v1.schema.json")
with patch.object(sys, "path", [str(SCRIPTS), *sys.path]):
    from recovery import operations
    from recovery.operation_fleet import MAX_MEMBERS


def _write(path, document):
    raw = json.dumps(document).encode()
    path.write_bytes(raw)
    return hashlib.sha256(raw).hexdigest()


def _offline_inventory(root):
    """Reconcile a pinned observation of a retained generation without cloud access."""
    now = datetime.now(UTC).replace(microsecond=0)

    def timestamp(minutes):
        return (now + timedelta(minutes=minutes)).strftime("%Y-%m-%dT%H:%M:%SZ")

    scope = dict(project_number="123", bucket="test", prefix="cold/")
    generation = dict(
        name="cold/one", generation="12", state="soft_deleted", restore_token="token"
    )
    keys = ["projects/123/locations/us/keyRings/r/cryptoKeys/k"]
    inventory = root / "inventory.json"
    report = root / "report.json"
    policy = root / "policy.json"
    shared = dict(
        audit="gcs-retirement",
        retiring_keys=keys,
        inventory_sha256=_write(
            inventory, dict(version=1, **scope, copies=[generation])
        ),
    )
    receipt = dict(
        **shared,
        **scope,
        status="verified_clear",
        started_at=timestamp(-2),
        completed_at=timestamp(-1),
        incomplete_reasons=[],
        bucket_default_kms_key_name=None,
        bucket_default_required_retiring_keys=[],
        bucket_default_unresolved_retiring_keys=[],
        copies=[
            dict(
                **generation,
                kms_key_name=None,
                required_retiring_keys=[],
                unresolved_retiring_keys=[],
            )
        ],
    )
    entry = dict(
        **shared,
        id="retained",
        scope=scope,
        inventory=inventory.name,
        report=report.name,
        report_sha256=_write(report, receipt),
        retiring_archive_ciphers=[],
    )
    audit = dict(
        version=3,
        not_before=timestamp(-5),
        valid_until=timestamp(5),
        require_audit_pins=True,
        fleet_retiring_keys=keys,
        scopes=[entry],
    )
    return dict(
        plan=str(policy),
        plan_sha256=_write(policy, audit),
        scopes=[entry["id"]],
        keys=keys,
        archive_ciphers=[],
    )


class EncryptionOperationSchemaTest(unittest.TestCase):
    @classmethod
    def setUpClass(cls):
        schema = json.loads(SCHEMA.read_bytes())
        Draft202012Validator.check_schema(schema)
        cls.validator = Draft202012Validator(schema)

    def setUp(self):
        work = TemporaryDirectory()
        self.addCleanup(work.cleanup)
        self.root = Path(work.name).resolve()
        self.state = self.root / "state"
        self.state.mkdir(mode=0o700)
        self.key = self.root / "controller.key"
        self.key.write_bytes(secrets.token_bytes(32))
        self.key.chmod(0o600)
        self.path = self.root / "operation.json"
        self.plan = dict(
            version=1,
            operation_id=secrets.token_hex(16),
            backend="local",
            operation="reconcile",
            limits=dict(
                max_rows=1, max_bytes=1 << 20, memory_bytes=8 << 20, concurrency=1
            ),
            spec=_offline_inventory(self.root),
        )
        _write(self.path, self.plan)

    def cli(self, action, *options, code=0, data=None):
        command = [sys.executable, "-B", SCRIPTS / "encryption_operation.py", action]
        if action != "capabilities":
            command.extend(
                [
                    "--plan",
                    self.path if data is None else "-",
                    "--state-dir",
                    self.state,
                    "--controller-secret-file",
                    self.key,
                    *options,
                ]
            )
        result = subprocess.run(command, input=data, capture_output=True, timeout=15)
        self.assertEqual(result.returncode, code, (result.stdout, result.stderr))
        report = json.loads(result.stdout)
        self.validator.validate(report)
        self.assertNotIn(str(self.root).encode(), result.stdout)
        return report

    def reject(self, document):
        self.assertFalse(self.validator.is_valid(document), document)

    def test_capabilities_and_unsupported_invocation(self):
        discovery = self.cli("capabilities")
        self.assertEqual(discovery["actions"], list(operations.ACTIONS))
        self.assertEqual(discovery["gates"], list(operations.GATES))
        route = discovery["capabilities"][0]
        self.reject(dict(discovery, capabilities=[route, route]))
        self.reject(dict(discovery, capabilities=[dict(route, spec_scope="")]))
        self.reject(dict(discovery, capabilities=[dict(route, backend="unsupported")]))
        error = self.cli("advance", "--max-turns", "0", code=1)
        self.assertEqual(error, {"version": 1, "error": "rejected", "finished": False})
        self.reject(dict(error, message="private cause"))
        self.reject(dict(error, finished=True))
        self.reject(dict(error, error="unknown"))

    def test_pipe_and_file_share_one_approved_plan(self):
        preview = self.cli("plan")
        raw = json.dumps(self.plan, sort_keys=True).encode()
        self.assertEqual(self.cli("plan", data=raw), preview)
        accepted = self.cli(
            "advance", "--if-match", preview["checkpoint_sha256"], data=raw
        )
        self.assertEqual(self.cli("status"), accepted)
        changed = dict(self.plan, limits=dict(self.plan["limits"], max_rows=2))
        rejected = self.cli("advance", data=json.dumps(changed).encode(), code=1)
        self.assertEqual(rejected["error"], "rejected")
        self.assertEqual(self.cli("status", data=raw), accepted)

    def test_pipe_accepts_one_bounded_complete_document(self):
        raw = self.path.read_bytes()
        self.path.unlink()
        exact = raw.ljust(1024 * 1024)
        self.assertEqual(self.cli("plan", data=exact)["revision"], 0)
        for bad in (b"", raw[:-1], raw + raw, exact + b" ", b'{"version":0,' + raw[1:]):
            with self.subTest(length=len(bad)):
                report = self.cli("advance", data=bad, code=1)
                self.assertEqual(report["error"], "rejected")
        self.assertEqual(self.cli("status", data=raw)["revision"], 0)

    def test_reconcile_progress_and_receipts(self):
        preview = self.cli("plan")
        self.assertEqual(self.cli("status"), preview)
        self.assertFalse(list(self.state.iterdir()))
        report = preview
        for phase in (
            "prepare",
            "execute",
            "execute",
            "verify",
            "publish",
            "retire",
            "complete",
        ):
            report = self.cli("advance", "--if-match", report["checkpoint_sha256"])
            self.assertEqual(report["phase"], phase)
        self.assertEqual(self.cli("status"), report)
        self.assertTrue(report["finished"])
        self.assertEqual(report["progress"]["files"], 2)
        self.assertTrue(report["evidence"]["publish"]["inventory_only"])
        self.reject(dict(report, finished=False))
        self.reject(dict(report, publication_started=False))
        self.reject(dict(report, claimed=True))
        self.reject(dict(report, data={}))
        self.reject(dict(report, slot="private"))
        self.reject(
            dict(report, progress=dict(report["progress"], source_path="hidden"))
        )
        self.reject(dict(report, progress={"job_id": "1"}))
        self.reject(dict(report, evidence=dict(report["evidence"], publish={})))
        for key in ("verify", "publish", "retire"):
            evidence = dict(report["evidence"])
            del evidence[key]
            self.reject(dict(report, evidence=evidence))
        self.reject(dict(preview, evidence=report["evidence"]))
        self.reject(dict(preview, required_approval="a" * 64))
        self.reject(dict(preview, checkpoint_sha256="A" * 64))
        self.reject(dict(preview, progress_sha256="0" * 65))
        self.reject(dict(preview, phase="unknown"))
        self.reject(dict(preview, wait_for="resume"))

    def test_durable_error_pause_resume_and_cancel(self):
        # A real missing inventory is discovered after the controller claims
        # validation. Cancellation remains possible after evidence withdrawal.
        (self.root / "inventory.json").unlink()
        failed = self.cli("advance", code=1)
        self.assertTrue(failed["claimed"])
        self.assertEqual(failed["phase"], "validate")
        self.assertIsNotNone(failed["error"])
        self.assertEqual(self.cli("status"), failed)
        self.reject(dict(failed, claimed=False))
        self.reject(dict(failed, error="unfiltered cause"))
        paused = self.cli("pause")
        self.assertEqual(paused["wait_for"], "resume")
        self.reject(dict(paused, wait_for=None))
        resumed = self.cli("resume")
        self.assertIsNone(resumed["wait_for"])
        cancelled = self.cli("cancel")
        self.assertTrue(cancelled["finished"])
        self.assertEqual(cancelled["phase"], "cancelled")
        self.reject(dict(cancelled, evidence={}))
        self.reject(dict(cancelled, publication_started=True))
        self.reject(dict(cancelled, error="busy"))

    def test_summary_contract_is_bounded_and_adapter_extensible(self):
        preview = self.cli("plan")
        plan = preview["plan"]
        self.validator.validate(
            dict(preview, plan=dict(plan, estimated={"new_metric": 0}))
        )
        for field, value in [
            ("operation_id", "0" * 32),
            ("operation_id", "f" * 33),
            ("scope", ""),
            ("scope", "x" * 1025),
            ("scope", "x\ny"),
            ("estimated", {}),
            ("estimated", {"objects": -1}),
            ("dependencies", []),
            ("prerequisites", [""]),
            ("spec", {}),
        ]:
            with self.subTest(field=field):
                self.reject(dict(preview, plan=dict(plan, **{field: value})))
        for field, value in [
            ("max_bytes", 0),
            ("max_bytes", 2**63),
            ("max_rows", 257),
            ("memory_bytes", (4 << 20) - 1),
            ("memory_bytes", 2**50 + 1),
            ("concurrency", 2),
        ]:
            with self.subTest(limit=field, value=value):
                limits = dict(plan["limits"], **{field: value})
                self.reject(dict(preview, plan=dict(plan, limits=limits)))

    def restore_cohort(self, count, width, memory_slots):
        # Preview binds the existing private destination parent. Archive,
        # executable and secret references remain unopened until validation.
        paths = {
            name: str(self.root / name)
            for name in (
                "antfly",
                "archive_keyring",
                "directory_keyring",
                "options",
                "operator_secret",
                "checks",
            )
        }
        members = [
            dict(
                self.plan,
                operation="restore",
                operation_id=f"{i:032x}",
                spec=dict(
                    **paths,
                    directory_owner="reports",
                    archive=str(self.root / f"{i}.afe"),
                    destination=str(self.root / f"restore-{i}"),
                    archive_size=1024,
                    archive_sha256="a" * 64,
                    checks_sha256="b" * 64,
                ),
            )
            for i in range(1, count + 1)
        ]
        return dict(
            self.plan,
            operation="restore",
            limits=dict(
                max_rows=count,
                max_bytes=count << 20,
                memory_bytes=memory_slots * self.plan["limits"]["memory_bytes"],
                concurrency=width,
            ),
            spec={"members": members},
        )

    def test_real_cohort_previews_bound_cold_reads_by_memory_and_members(self):
        validator = Draft202012Validator(json.loads(PLAN_SCHEMA.read_bytes()))
        for count, width, slots, groups, workers in (
            (2, 1, 2, None, None),
            (3, 2, 2, 2, 2),
            (3, 3, 1, 3, 1),
            (8, 8, 8, 1, 8),
        ):
            with self.subTest(count=count, width=width, slots=slots):
                candidate = self.restore_cohort(count, width, slots)
                validator.validate(candidate)
                raw = json.dumps(candidate).encode()
                report = self.cli("plan", data=raw)
                self.assertEqual(report, self.cli("status", data=raw))
                plan = report["plan"]
                self.assertEqual(plan["limits"], candidate["limits"])
                self.assertRegex(plan["scope"], r"^managed-fleet:[0-9a-f]{64}$")
                estimates = plan["estimated"]
                self.assertEqual(estimates["members"], count)
                self.assertEqual(estimates.get("verification_groups"), groups)
                self.assertEqual(estimates.get("parallel_verifiers"), workers)

        child = self.restore_cohort(2, 2, 2)
        member = child["spec"]["members"][0]
        member["limits"] = dict(member["limits"], concurrency=2)
        for invalid in (
            child,
            self.restore_cohort(2, 3, 3),
            self.restore_cohort(9, 9, 9),
        ):
            result = self.cli("plan", data=json.dumps(invalid).encode(), code=1)
            self.assertEqual(result["error"], "rejected")
        self.assertFalse(list(self.state.iterdir()))

    def test_parallel_reports_require_local_membership_and_worker_estimates(self):
        raw = json.dumps(self.restore_cohort(2, 2, 2)).encode()
        preview = self.cli("plan", data=raw)
        plan = preview["plan"]
        cohorts = {
            (route["backend"], route["operation"])
            for route in self.cli("capabilities")["capabilities"]
            if route["cohort"]
        }
        for backend in operations.BACKENDS:
            for operation in operations.KINDS:
                candidate = dict(plan, backend=backend, operation=operation)
                self.assertEqual(
                    self.validator.is_valid(dict(preview, plan=candidate)),
                    (backend, operation) in cohorts,
                    (backend, operation),
                )
        for scope in (
            "group-1",
            "managed-fleet:invalid",
            "managed-directory:" + "a" * 64,
        ):
            self.reject(dict(preview, plan=dict(plan, scope=scope)))
        for value in (0, 1, 9, 2.5, "2", False):
            limits = dict(plan["limits"], concurrency=value)
            self.reject(dict(preview, plan=dict(plan, limits=limits)))
        for field, minimum, maximum in (
            ("members", 2, MAX_MEMBERS),
            ("verification_groups", 1, MAX_MEMBERS),
            ("parallel_verifiers", 1, operations.MAX_VERIFIERS),
        ):
            estimates = dict(plan["estimated"])
            del estimates[field]
            self.reject(dict(preview, plan=dict(plan, estimated=estimates)))
            for value in (minimum - 1, maximum + 1):
                estimates[field] = value
                self.reject(dict(preview, plan=dict(plan, estimated=estimates)))

    def gated_publication(self, operation):
        # Exercise the real cursor's gating logic without a running cluster.
        # Only the backend's storage and observer callbacks are fixtures.
        class Adapter:
            def describe(self):
                return dict(
                    scope="group-1",
                    dependencies=["disk-2"],
                    estimated={"stores": 2},
                    prerequisites=["offline enrollment"],
                )

            def admit(self, ctx, data):
                return nullcontext(ctx)

            def step(self, ctx, data):
                if ctx.phase == "execute" and operation == "restore":
                    data["job_id"] = "42"
                if (
                    ctx.phase == "retire"
                    and operation == "rotate"
                    and not data.get("stopped_verified")
                ):
                    return operations.Step(
                        dict(data, stopped_verified=True), done=False
                    )
                receipt = None
                if ctx.phase in ("verify", "publish", "retire"):
                    receipt = {"extension": {"stores": [1, 2]}}
                    if ctx.phase == "publish" and operation != "retire":
                        receipt.update(
                            requires_cold_rejoin=True,
                            requires_stopped_recovery=operation == "rotate",
                        )
                return operations.Step(data, evidence=receipt)

            validate = prepare = execute = verify = publish = retire = step

        plan = dict(self.plan, backend="raft", operation=operation, spec={})
        checkpoint = self.state / (plan["operation_id"] + ".json")

        def turn(action="advance", **options):
            report = operations.run(
                plan,
                checkpoint,
                operator_secret=self.key.read_bytes(),
                adapter=Adapter(),
                action=action,
                **options,
            )
            self.validator.validate(report)
            return report

        for _ in range(5):
            turn()
        self.assertEqual(turn("status")["phase"], "retire")
        self.assertEqual(turn("pause")["wait_for"], "resume")
        return turn, turn("resume")

    def test_approval_only_after_verified_publication(self):
        turn, report = self.gated_publication("retire")
        self.assertEqual(report["wait_for"], "retirement_approval")
        self.reject(dict(report, wait_for=None))
        without = dict(report)
        del without["required_approval"]
        self.reject(without)
        self.assertTrue(turn(approval=report["required_approval"])["finished"])

    def test_stopped_recovery_precedes_cold_rejoin(self):
        turn, report = self.gated_publication("rotate")
        self.assertEqual(report["wait_for"], "stopped_recovery")
        self.reject(dict(report, wait_for="cold_rejoin"))
        self.reject(dict(report, progress={"stopped_verified": True}))
        stopped = turn()
        self.assertEqual(stopped["wait_for"], "cold_rejoin")
        self.assertTrue(stopped["progress"]["stopped_verified"])
        self.reject(dict(stopped, progress={}))
        self.reject(dict(stopped, wait_for=None))
        self.assertTrue(turn()["finished"])

    def test_portable_restore_job_and_cold_rejoin(self):
        turn, report = self.gated_publication("restore")
        self.assertEqual(report["wait_for"], "cold_rejoin")
        self.assertEqual(report["progress"]["job_id"], "42")
        for bad in (42, "0", "01", "1\n", "1" * 20):
            self.reject(dict(report, progress={"job_id": bad}))
        self.reject(dict(report, progress={"stopped_verified": True}))
        self.reject(dict(report, wait_for="stopped_recovery"))
        self.assertTrue(turn()["finished"])


if __name__ == "__main__":
    unittest.main()
