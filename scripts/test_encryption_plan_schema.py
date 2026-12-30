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

"""Check the lifecycle input schema against discovery, controller limits and real previews."""

import json
import re
import secrets
import subprocess
import sys
import unittest
from itertools import product
from pathlib import Path
from tempfile import TemporaryDirectory
from unittest.mock import patch

from jsonschema import Draft202012Validator

SCRIPTS = Path(__file__).resolve().parent
DOCS = SCRIPTS.parent / "docs/operations"
SCHEMA = DOCS / "encryption-operation-plan-v1.schema.json"
with patch.object(sys, "path", [str(SCRIPTS), *sys.path]):
    import encryption_operation as cli
    from recovery import operations
    from recovery.evidence import canonical_json_sha256, unique_fields
    from recovery.operation_fleet import MAX_MEMBERS
    from recovery.operation_retirement import InventoryAdapter


class EncryptionPlanSchemaTest(unittest.TestCase):
    @classmethod
    def setUpClass(cls):
        cls.schema = json.loads(SCHEMA.read_bytes(), object_pairs_hook=unique_fields)
        Draft202012Validator.check_schema(cls.schema)
        cls.validator = Draft202012Validator(cls.schema)
        cls.sample = next(
            item for item in cls.schema["examples"] if item["operation"] == "reconcile"
        )
        cls.routes = {
            (row["backend"], row["operation"], row["spec_scope"]): row
            for row in cli.run(["capabilities"])["capabilities"]
        }

    def test_routes_match_every_advertised_capability(self):
        envelope = self.schema["$defs"]["envelope"]["properties"]
        self.assertCountEqual(envelope["backend"]["enum"], operations.BACKENDS)
        self.assertCountEqual(envelope["operation"]["enum"], operations.KINDS)
        self.assertEqual(
            set(self.routes),
            {
                (backend, operation, scope or None)
                for backend, operation, scope in cli.ROUTES
            },
        )
        # The display scope and the accepted spec selector can differ. Probe
        # both, plus selectors still present in the schema after a CLI removal.
        selectors = {None, "", "unknown"}
        for route in self.routes.values():
            selectors.update((route["scope"], route["spec_scope"]))
        for branch in self.schema["oneOf"]:
            spec = branch.get("properties", {}).get("spec", {})
            if "scope" in spec.get("required", ()):
                selectors.add(spec["properties"]["scope"]["const"])

        for backend, operation, selector in product(
            operations.BACKENDS, operations.KINDS, selectors
        ):
            route = self.routes.get((backend, operation, selector))
            spec = {} if selector is None else {"scope": selector}
            plan = dict(self.sample, backend=backend, operation=operation)
            member = dict(
                plan, operation_id="3" * 32, spec={"adapter_field": "example"}
            )
            with self.subTest(backend=backend, operation=operation, selector=selector):
                individual = dict(plan, spec=dict(spec, adapter_field={"nested": True}))
                self.assertEqual(self.validator.is_valid(individual), route is not None)
                cohort = dict(plan, spec=dict(spec, members=[member]))
                self.assertEqual(
                    self.validator.is_valid(cohort), bool(route and route["cohort"])
                )

    def test_unsupported_backend_and_scope_are_rejected_before_adapter_dispatch(self):
        cases = [
            ("raft", "recover", {}),
            ("quepaxa", "recover", {"scope": "stopped_voter"}),
            ("hot_standby", "recover", {"scope": "detached_voter"}),
            ("hot_standby", "rotate", {}),
            ("raft", "rotate", {"scope": "portable_archive"}),
            ("local", "reconcile", {"members": []}),
            ("raft", "migrate_to_quepaxa", {}),
            ("raft_to_quepaxa", "migrate", {}),
            ("quepaxa_to_raft", "restore", {}),
            ("unknown", "restore", {}),
            *(
                ("local", "rewrap", {"scope": item})
                for item in (None, "", False, 0, [], {})
            ),
        ]
        for backend, operation, spec in cases:
            candidate = dict(
                self.sample, backend=backend, operation=operation, spec=spec
            )
            with self.subTest(route=(backend, operation), spec=spec):
                self.assertFalse(self.validator.is_valid(candidate))
                with self.assertRaisesRegex(ValueError, "unsupported"):
                    cli.implementation(candidate, None)

    def test_cohorts_are_flat_bounded_local_and_homogeneous(self):
        def child(operation="recover", number=1):
            return dict(
                self.sample, operation=operation, operation_id=f"{number:032x}", spec={}
            )

        def cohort(members, operation="recover", **extra):
            return dict(
                self.sample, operation=operation, spec=dict(members=members, **extra)
            )

        for parent, member in product(operations.KINDS, repeat=2):
            with self.subTest(parent=parent, member=member):
                route = self.routes["local", parent, None]
                plan = cohort([child(parent), child(member, 2)], parent)
                self.assertEqual(
                    self.validator.is_valid(plan), route["cohort"] and parent == member
                )

        members = [child(number=i + 1) for i in range(MAX_MEMBERS)]
        self.validator.validate(cohort(members))
        for invalid in [
            cohort([]),
            cohort([*members, child(number=MAX_MEMBERS + 1)]),
            cohort([child(), child()]),
            cohort([child()], extra_field=True),
            cohort([{"spec": {}}]),
            cohort([dict(child(), operation_id="0" * 32)]),
            cohort([dict(child(), limits={})]),
            cohort([dict(child(), backend="hot_standby")]),
            cohort([dict(child(), spec={"scope": "portable_archive"})]),
            cohort([cohort([child()])]),
        ]:
            self.assertFalse(self.validator.is_valid(invalid), invalid)

    def test_only_advertised_local_cohorts_can_opt_into_parallel_checks(self):
        limits = dict(self.sample["limits"], concurrency=2)
        for (backend, operation, selector), route in self.routes.items():
            with self.subTest(backend=backend, operation=operation, scope=selector):
                spec = {} if selector is None else {"scope": selector}
                plan = dict(
                    self.sample,
                    backend=backend,
                    operation=operation,
                    spec=spec,
                    limits=limits,
                )
                self.assertFalse(self.validator.is_valid(plan))
                members = [
                    dict(
                        self.sample,
                        operation=operation,
                        operation_id=f"{index:032x}",
                        spec={},
                    )
                    for index in (1, 2)
                ]
                cohort = dict(plan, spec=dict(spec, members=members))
                self.assertEqual(self.validator.is_valid(cohort), route["cohort"])
                # A parent worker budget never grants a child its own pool.
                members[0]["limits"] = limits
                self.assertFalse(self.validator.is_valid(cohort))

    def test_parallel_limits_are_bounded_independently_of_cohort_size(self):
        rule = self.schema["$defs"]["limits"]["properties"]["concurrency"]
        self.assertEqual(rule["maximum"], operations.MAX_VERIFIERS)
        members = [
            dict(self.sample, operation="restore", operation_id=f"{i:032x}", spec={})
            for i in range(1, 10)
        ]

        def cohort(width, children=members):
            return dict(
                self.sample,
                operation="restore",
                spec={"members": children},
                limits=dict(self.sample["limits"], concurrency=width),
            )

        for width in range(1, 9):
            self.validator.validate(cohort(width))
        for width in (0, 9, 2.5, True, "2", None):
            with self.subTest(width=width):
                self.assertFalse(self.validator.is_valid(cohort(width)))
        self.validator.validate(cohort(1, members[:1]))
        self.assertFalse(self.validator.is_valid(cohort(2, members[:1])))

    def test_envelope_and_limits_match_the_controller(self):
        adapter = InventoryAdapter(self.sample)

        def compare(candidate):
            try:
                operations.describe(candidate, adapter)
            except ValueError:
                expected = False
            else:
                expected = True
            self.assertEqual(self.validator.is_valid(candidate), expected, candidate)

        compare(self.sample)
        for name in self.sample:
            compare({k: v for k, v in self.sample.items() if k != name})
        for field, value in [
            ("unknown", 1),
            ("version", True),
            ("version", 2),
            ("spec", []),
            ("operation_id", "0" * 32),
            ("operation_id", "F" * 32),
            ("operation_id", "1" * 31),
            ("operation_id", "1" * 32 + "\n"),
        ]:
            compare(dict(self.sample, **{field: value}))

        limits = self.sample["limits"]
        constraints = self.schema["$defs"]["limits"]["properties"]
        self.assertEqual(limits.keys(), constraints.keys())
        compare(dict(self.sample, limits=dict(limits, unknown=1)))
        for field, rule in constraints.items():
            compare(
                dict(
                    self.sample, limits={k: v for k, v in limits.items() if k != field}
                )
            )
            low = rule.get("const", rule.get("minimum"))
            high = rule.get("const", rule.get("maximum"))
            for value in (low - 1, low, high, high + 1, True, 1.5, "1", None):
                with self.subTest(field=field, value=value):
                    compare(dict(self.sample, limits=dict(limits, **{field: value})))

    def test_adapter_is_authoritative_for_its_own_fields(self):
        # Routing is valid, but a retained inventory still needs its pinned
        # policy document, targets and scopes before the adapter will open.
        partial = dict(self.sample, spec={"keys": ["file-v1"]})
        self.validator.validate(partial)
        with self.assertRaises(ValueError):
            InventoryAdapter(partial)

    def test_offline_examples_preview_in_the_installed_controller(self):
        examples = list(self.schema["examples"])
        for name in ("encryption-lifecycle.md", "encryption-archive.md"):
            text = (DOCS / name).read_text()
            snippets = [
                json.loads(raw, object_pairs_hook=unique_fields)
                for raw in re.findall(r"(?ms)^```json\n(.*?)^```", text)
            ]
            plans = [obj for obj in snippets if isinstance(obj, dict) and "spec" in obj]
            self.assertTrue(plans, name)
            examples.extend(plans)

        with TemporaryDirectory() as work:
            root = Path(work).resolve()
            state = root / "state"
            state.mkdir(mode=0o700)
            secret = root / "controller"
            secret.write_bytes(secrets.token_bytes(32))
            secret.chmod(0o600)
            path = root / "approved.json"
            for i, plan in enumerate(examples):
                with self.subTest(backend=plan["backend"], operation=plan["operation"]):
                    self.validator.validate(plan)
                    raw = json.dumps(plan).encode()
                    path.write_bytes(raw)
                    result = subprocess.run(
                        [
                            sys.executable,
                            "-B",
                            SCRIPTS / "encryption_operation.py",
                            "plan",
                            "--plan",
                            path if i % 2 else "-",
                            "--state-dir",
                            state,
                            "--controller-secret-file",
                            secret,
                        ],
                        input=None if i % 2 else raw,
                        capture_output=True,
                        timeout=15,
                    )
                    self.assertEqual(
                        result.returncode, 0, (result.stdout, result.stderr)
                    )
                    preview = json.loads(result.stdout)
                    self.assertEqual(preview["phase"], "plan")
                    self.assertEqual(
                        preview["plan"]["plan_sha256"], canonical_json_sha256(plan)
                    )
                    self.assertFalse(list(state.iterdir()))


if __name__ == "__main__":
    unittest.main()
