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

"""Reconcile one frozen retirement inventory without authorizing key deletion.

The operation spec names an absolute plan and its independent plan_sha256,
plus exact sorted lists of scopes, keys, and archive_ciphers. Raft and QuePaxa
also pin clusters. Each must have a complete backend-specific rolling recovery
report. Hot standby pins standby_bindings and an absolute antfly path for
offline checkpoint/archive verification. It accepts retained seed inventories,
never a live voter roster or a promotion request.

The read-only local reconcile operation names only frozen evidence. It may
report retained dependencies, including mixed live and archived generations.
It cannot substitute for recovery, authorize retirement or issue clearance.

Use a new operation ID and fresh evidence plan after expiry or replacement.
The final operator approval confirms only the listed inventory. A cloud or
key-management controller must separately reconcile its own current holdings.
"""

import hashlib
import json
import time
from contextlib import contextmanager
from copy import deepcopy
from datetime import UTC, datetime, timedelta
from pathlib import Path

from . import retirement as audit
from .authority import digest_pinned, pin_file, read_bytes
from .evidence import (
    canonical_json_sha256 as digest,
    remaining_seconds,
    timestamp,
    unique_fields,
)
from .generations import current_generations
from .key_dependency import valid_nonempty_pin
from .operation_observer import plan_digest
from .operations import Step, require
from .replica_roster import PLACEMENT_FORMAT, RAFT_CATALOG_GROUP
from .standby import _copies as standby_copies
from .standby_seed import SEEDS


def _clock():
    return datetime.now(UTC)


def _name(item):
    return type(item) is str and bool(item.strip()) and item.isprintable()


def _names(values):
    return (
        type(values) is list
        and all(map(_name, values))
        and values == sorted(set(values))
    )


def _path(path):
    return (
        type(path) is str
        and Path(path).is_absolute()
        and ".." not in Path(path).parts
        and "\0" not in path
    )


def _approved_seeds(bindings, scopes):
    """Join the operator's capture records to each independent verifier pair."""
    expected = {}
    peers = {}
    roles = {}
    for pair in bindings.values():
        require(
            isinstance(pair, dict)
            and pair.keys()
            == {
                "generation",
                "topology_sha256",
                "checkpoint_sha256",
                "archive_sha256",
                "seeds",
            }
            and _name(pair["generation"])
            and all(
                valid_nonempty_pin(pair[k])
                for k in (
                    "topology_sha256",
                    "checkpoint_sha256",
                    "archive_sha256",
                )
            )
            and isinstance(pair["seeds"], list)
            and pair["seeds"],
            "invalid standby generation binding",
        )
        generation = (pair["generation"], pair["topology_sha256"])
        peer = (pair["checkpoint_sha256"], pair["archive_sha256"])
        require(
            peers.setdefault(generation, peer) == peer,
            "conflicting verifier pair for a standby generation",
        )
        seen = set()
        for seed in pair["seeds"]:
            require(
                isinstance(seed, dict)
                and seed.keys() == {"scope_id", "ref", "format", "sha256"}
                and isinstance(seed["scope_id"], str)
                and seed["scope_id"] in scopes
                and _name(seed["ref"])
                and isinstance(seed["format"], str)
                and seed["format"] in SEEDS
                and valid_nonempty_pin(seed["sha256"]),
                "invalid approved standby seed",
            )
            # Capture, activation and mirrored archives can cover the same
            # generation. Its topology fixes the ciphertext for each role.
            identity = (seed["scope_id"], seed["ref"])
            # Only a metadata seed yields the logical checkpoint. Credential
            # seeds are bound by their generation and topology without exposing
            # a plaintext digest of credentials.
            content = (
                *generation,
                seed["format"],
                seed["sha256"],
                pair["checkpoint_sha256"]
                if seed["format"] == "metadata_seed"
                else None,
            )
            require(
                identity not in seen
                and expected.setdefault(identity, content) == content
                and roles.setdefault((*generation, seed["format"]), seed["sha256"])
                == seed["sha256"],
                "duplicate or conflicting standby seed",
            )
            seen.add(identity)
    return expected


def _require_seed_coverage(adapter, manifest, recovery, check):
    bindings = adapter.spec["standby_bindings"]
    verified = set()
    for pair in recovery["copies"]:
        check()
        ref = pair["ref"]
        require(
            ref not in verified
            and ref in bindings
            and all(
                pair[k] == bindings[ref][k]
                for k in ("checkpoint_sha256", "archive_sha256")
            ),
            "unapproved standby verifier pair",
        )
        verified.add(ref)
    require(
        verified == bindings.keys() and len(verified) == recovery["copy_count"],
        "incomplete standby verifier roster",
    )
    remaining = adapter.seeds.copy()
    for scope in manifest["scopes"]:
        for row in scope["resources"]:
            check()
            item = row["resource"]
            seed = row.get("standby_seed")
            require(
                seed is not None
                and remaining.pop((scope["id"], item["ref"]), None)
                == (
                    seed["generation"],
                    seed["topology_sha256"],
                    item["format"],
                    row["sha256"],
                    seed.get("checkpoint_sha256"),
                ),
                "uncovered retained standby seed",
            )
    require(not remaining, "approved standby seed missing from inventory")


def _require_voters(backend, clusters, recovery, roster):
    rolling = recovery.get("rolling")
    require(
        type(rolling) is dict and sorted(rolling) == clusters, "different rolling fleet"
    )
    catalogs = set()
    for cluster, pin in rolling.items():
        stages = [pin, *pin.get("membership_transitions", ())]
        if pin.get("membership_format") == PLACEMENT_FORMAT:
            require(
                all(stage["placement"]["backend"] == backend for stage in stages),
                "mixed voter backends",
            )
        else:
            # A metadata-only group does not carry data placements. Its
            # backend-specific quorum proof is in each approved restart.
            require(
                pin.get("membership_format") == "catalog-groups-v1"
                and all(
                    stage["groups"].keys() == {str(RAFT_CATALOG_GROUP)}
                    for stage in stages
                ),
                "missing backend-specific membership",
            )
            catalogs.add(cluster)
    if catalogs:
        raw = read_bytes(roster.observations(recovery["path"]))
        require(
            hashlib.sha256(raw).hexdigest() == recovery["sha256"],
            "unapproved catalog recovery",
        )
        voters = json.loads(raw, object_pairs_hook=unique_fields)["voters"]
        pending = {
            (cluster, node)
            for cluster in catalogs
            for node in rolling[cluster]["order"]
        }
        for voter in voters:
            if voter["cluster"] in catalogs:
                member = voter["cluster"], voter["voter"]
                require(
                    member in pending and backend + "_catalog" in voter["restart"],
                    "wrong catalog backend",
                )
                pending.remove(member)
        require(not pending, "missing catalog restart")


class _Cut:
    """Bind every control file, supplement, verifier and retained pair as one cut."""

    def __init__(self, adapter, deadline, current, previous, valid_until=None):
        self.adapter = adapter
        self.current = current
        self.publication_checks = []
        self.deadline = deadline
        self.clock = adapter.clock
        self.previous = datetime.fromisoformat(previous) if previous else None
        spec = adapter.spec
        limits = adapter.limits
        self.path = Path(spec["plan"])
        self.binary = Path(spec["antfly"]) if "antfly" in spec else None
        self.check_budget()
        self.plan_pin = pin_file(self.path)
        allowance = audit.EvidenceAllowance(
            memory_bytes=limits["memory_bytes"], max_bytes=limits["max_bytes"]
        )
        raw = allowance.read_plan(self.plan_pin)
        require(
            hashlib.sha256(raw).hexdigest() == spec["plan_sha256"],
            "unapproved retirement plan",
        )
        entries, self.start, self.end, keys, ciphers, recoveries = audit.read_plan(
            raw, self.path.parent
        )
        require(
            sorted(keys) == spec["keys"]
            and sorted(ciphers) == spec["archive_ciphers"]
            and all(
                set(item["retiring_archive_ciphers"]) <= ciphers for item in entries
            )
            and sorted(item["id"] for item in entries) == spec["scopes"]
            and all(
                valid_nonempty_pin(item.get("report_sha256"))
                and valid_nonempty_pin(item.get("inventory_sha256"))
                for item in entries
            ),
            "retirement targets or pinned inventories changed",
        )
        self.recoveries = recoveries
        if valid_until is not None:
            self.end = min(self.end, timestamp(valid_until))
        self.deadline = min(
            deadline, time.monotonic() + (self.end - self.now()).total_seconds()
        )
        self.expected = {}
        for entry in entries:
            if (
                entry["audit"] in (audit.LOCAL, audit.S3)
                or "archive_recoveries" in entry
            ):
                require(
                    entry.get("key_dependency_version") == 1,
                    "missing native key descriptors",
                )
            for field in ("report", "inventory"):
                self.expect(entry[field], entry[field + "_sha256"])
        for recovery in recoveries.values():
            self.expect(recovery["path"], recovery["sha256"])
        if adapter.operation == "reconcile":
            require(
                not recoveries and not self.binary,
                "inventory cannot issue recovery receipts",
            )
        elif self.binary:
            require(
                all(item["audit"] == audit.LOCAL for item in entries)
                and "voter_recovery" not in recoveries
                and "standby_recovery" in recoveries
                and sorted(recoveries["standby_recovery"]["refs"]) == adapter.members,
                "wrong standby recovery cohort",
            )
            standby = recoveries["standby_recovery"]
            require(self.binary not in self.expected, "overlapping standby verifier")
            inventory = read_bytes(pin_file(standby["path"]), limit=allowance.controls)
            self.expect(self.binary, standby["antfly_sha256"])
            for ref, row in standby_copies(standby, inventory).items():
                self.check_budget()
                pair = spec["standby_bindings"][ref]
                for field in ("checkpoint", "archive"):
                    require(
                        pair[field + "_sha256"] == row[field + "_sha256"],
                        "standby verifier differs from approved generation",
                    )
                    path = standby["path"].parent / row[field]
                    require(path not in self.expected, "overlapping standby evidence")
                    self.expect(path, row[field + "_sha256"])
        else:
            require(
                "voter_recovery" in recoveries and "standby_recovery" not in recoveries,
                "expected same-backend voter evidence",
            )
        self.roster = audit.EvidenceRoster(
            entries,
            recoveries,
            None,
            antfly=self.binary,
            allowance=allowance,
            check_budget=self.check_budget,
        )
        require(
            not self.roster.receipt_errors and self.roster.standby_error is None,
            "incomplete evidence roster",
        )
        # Stream the independently pinned files in bounded batches. The
        # native reconciler verifies nested controls and receipt chains. Pin
        # those supplemental files now too, before any scope can advance.
        self.files = sorted(self.expected)
        self.pins = list(self.plan_pin)
        self.total = 0
        for path in sorted(self.roster.files):
            pins = self.roster.observations(path)
            if path in self.expected:
                self.total += pins[0][1][2]
            self.pins.extend(pins)
        require(
            self.expected.keys() <= self.roster.files.keys(),
            "incomplete evidence roster",
        )
        self.max_archive_bytes = allowance.remaining
        self.binding = digest(
            [[str(path), list(generation)] for path, generation in self.pins]
        )
        if adapter.operation == "retire" and not self.binary:
            _require_voters(
                adapter.backend,
                spec["clusters"],
                recoveries["voter_recovery"],
                self.roster,
            )
        self.check()

    def expect(self, path, fingerprint):
        require(
            valid_nonempty_pin(fingerprint)
            and self.expected.setdefault(path, fingerprint) == fingerprint,
            "conflicting retirement evidence pins",
        )

    def check_budget(self):
        remaining_seconds(self.deadline)
        self.current()
        remaining_seconds(self.deadline)

    def now(self):
        remaining_seconds(self.deadline)
        observed = self.clock()
        require(
            self.start <= observed < self.end
            and (self.previous is None or self.previous <= observed),
            "expired retirement evidence or clock rollback",
        )
        self.previous = observed
        return observed

    def check(self):
        # Rechecking the cut can involve a remote stat for every retained
        # copy. Revalidate admission between batches, just as on the digest pass.
        rows = self.adapter.limits["max_rows"]
        for start in range(0, len(self.pins), rows):
            self.check_budget()
            require(
                current_generations(self.pins[start : start + rows]),
                "retirement evidence changed",
            )
        self.check_budget()
        for check in self.publication_checks:
            check()
        self.now()

    def check_output(self):
        if self.publication_checks:
            self.check()

    def verify(self):
        self.check()
        spec = self.adapter.spec
        result = audit.reconcile(
            self.path,
            self.now,
            antfly=self.binary,
            dependency_manifest=True,
            expect_plan_sha256=spec["plan_sha256"],
            check_current=self.check,
            deadline=self.deadline,
            max_archive_bytes=self.max_archive_bytes,
            retain_check=self.publication_checks.append,
        )
        self.check()
        require(
            (
                result["status"] == audit.CLEAR
                or (
                    self.adapter.operation == "reconcile"
                    and result["status"] == audit.DEPENDENCY
                )
            )
            and result["plan_sha256"] == spec["plan_sha256"],
            "retirement blocked by retained dependencies or incomplete recovery",
        )
        # A transport lease can expire before the inventory's outer window.
        # Never present the later timestamp to a downstream controller.
        for scope in result["scopes"]:
            if "recovery_transport" in scope:
                lease = scope["recovery_transport"]
                expiry = timestamp(lease["oldest_observation"]) + timedelta(
                    seconds=lease["max_age_seconds"]
                )
                self.end = min(self.end, expiry)
        self.now()
        manifest, fleet = result["dependency_manifest"], result["fleet"]
        require(
            manifest["version"] == 1
            and manifest["plan_sha256"] == spec["plan_sha256"]
            and sorted(row["id"] for row in manifest["scopes"]) == spec["scopes"]
            and not fleet["unverified_scopes"]
            and sorted(row["key"] for row in fleet["keys"]) == spec["keys"]
            and sorted(row["cipher"] for row in fleet.get("archive_ciphers", ()))
            == spec["archive_ciphers"]
            and all(
                not row["unresolved"]
                and (
                    (row["status"] == audit.CLEAR and not row["dependencies"])
                    or (
                        self.adapter.operation == "reconcile"
                        and row["status"] == audit.DEPENDENCY
                        and row["dependencies"]
                    )
                )
                for row in (*fleet["keys"], *fleet.get("archive_ciphers", ()))
            )
            and all(
                fleet[name]["status"] == "verified"
                and fleet[name]["sha256"] == recovery["sha256"]
                for name, recovery in self.recoveries.items()
            ),
            "incomplete retirement reconciliation",
        )
        observation = {}
        if self.adapter.operation == "reconcile":
            # Pin the full report by digest. Keep paths and cloud identifiers
            # out of the durable receipt and the progress feed.
            members = 0
            affected = set()
            uses = 0
            for target in (*fleet["keys"], *fleet.get("archive_ciphers", ())):
                for dependency in target["dependencies"]:
                    uses += 1
                    affected.add(dependency["scope_id"])
            require(
                bool(uses) == (result["status"] == audit.DEPENDENCY)
                and affected.issubset(spec["scopes"]),
                "unattributed inventory dependencies",
            )
            observation = dict(
                dependencies=uses,
                blocked_scopes=len(affected),
                blocked_scope_indices=[
                    i
                    for i, identity in enumerate(spec["scopes"])
                    if identity in affected
                ][:64],
            )
        elif self.binary:
            # A verifier archive alone cannot clear unrelated retired keys
            # from a live database. This is a retained seed cut only.
            recovery = fleet["standby_recovery"]
            _require_seed_coverage(self.adapter, manifest, recovery, self.check_budget)
            observation = dict(standby_bindings_sha256=self.adapter.bindings_digest)
            members = recovery["copy_count"]
        else:
            recovery = fleet["voter_recovery"]
            require(
                manifest["voter_key_index"]
                and recovery["rolling"]["cluster_count"] == len(spec["clusters"])
                and recovery["voter_count"]
                == len(self.recoveries["voter_recovery"]["roster"]),
                "incomplete cold voter recovery",
            )
            members = recovery["voter_count"]
        return dict(
            plan_sha256=spec["plan_sha256"],
            inventory_generation_sha256=self.binding,
            dependency_manifest_sha256=digest(manifest),
            reconciliation_sha256=digest(result),
            key_index_sha256=digest(manifest["key_index"]),
            recovery_members=members,
            **observation,
            scopes=len(manifest["scopes"]),
            resources=sum(len(scope["resources"]) for scope in manifest["scopes"]),
            valid_until=self.end.strftime("%Y-%m-%dT%H:%M:%SZ"),
        )


class _EvidenceAdapter:
    @contextmanager
    def admit(self, ctx, data):
        require(plan_digest(self, ctx) == self.approved, "retirement plan changed")
        if ctx.phase == "cancel":
            # Read-only preparation can be abandoned even after expiry or
            # operator withdrawal of an evidence file.
            yield ctx
            return
        self.cut = _Cut(
            self,
            ctx.deadline,
            ctx.check,
            data.get("observed_at"),
            ctx.evidence.get("verify", {}).get("valid_until"),
        )
        try:
            require(
                not data or data["generation"] == self.cut.binding,
                "retirement evidence replaced between turns",
            )
            yield self.cut
            # The operation journal may already have been renamed. Treat a
            # changed mount during the directory sync as a lost reply and
            # require a fresh reconciliation before reporting completion.
            self.cut.check_output()
        finally:
            self.cut = None

    def _record(self, data):
        self.cut.check()
        return dict(data, observed_at=self.cut.previous.isoformat())

    def validate(self, ctx, data):
        require(not data, "unexpected retirement progress")
        return Step(self._record(dict(generation=self.cut.binding)))

    def prepare(self, ctx, data):
        return Step(self._record(dict(data, files=0, bytes=0, batches=0)))

    def execute(self, ctx, data):
        cut = self.cut
        start = data["files"]
        batch = cut.files[start : start + ctx.max_rows]
        require(batch, "invalid retirement scan position")
        for path in batch:
            cut.check_budget()
            pins = cut.roster.observations(path)
            sha = digest_pinned(pins, deadline=cut.deadline)
            require(sha == cut.expected[path], "invalid retirement file digest")
            data["files"] += 1
            data["bytes"] += pins[0][1][2]
        data["batches"] += 1
        return Step(self._record(data), done=data["files"] == len(cut.files))

    def verify(self, ctx, data):
        require(
            data["files"] == len(self.cut.files) and data["bytes"] == self.cut.total,
            "incomplete retirement inventory scan",
        )
        proof = self.cut.verify()
        return Step(self._record(data), evidence=proof)

    def check_completed(self, report, deadline, check_current):
        """Replays, including status, cannot extend an expired approval."""
        require(
            report["plan"]["plan_sha256"] == self.approved, "retirement plan changed"
        )
        evidence = report["evidence"]
        receipt = evidence["retire"]
        cut = _Cut(
            self, deadline, check_current, receipt["checked_at"], receipt["valid_until"]
        )
        require(
            cut.binding == evidence["verify"]["inventory_generation_sha256"],
            "retirement evidence replaced after approval",
        )
        proof = cut.verify()
        require(
            proof == evidence["verify"]
            and digest(proof)
            == evidence["publish"]["verification_sha256"]
            == receipt["verification_sha256"]
            and receipt["valid_until"] == proof["valid_until"],
            "stale retirement evidence",
        )
        cut.check()
        return cut.check_output

    def cancel(self, ctx, data):
        ctx.check()
        return Step(
            data,
            evidence=dict(
                cancelled=True, keys_destroyed=False, deletion_authorized=False
            ),
        )


class RetirementAdapter(_EvidenceAdapter):
    operation = "retire"

    def __init__(self, plan, *, clock=_clock):
        self.backend = plan["backend"]
        self.clock = clock
        self.limits = deepcopy(plan["limits"])
        self.approved = digest(plan)
        spec = self.spec = deepcopy(plan["spec"])
        standby = self.backend == "hot_standby"
        members = "standby_bindings" if standby else "clusters"
        require(
            self.backend in ("raft", "quepaxa", "hot_standby")
            and plan["operation"] == self.operation
            and type(spec) is dict
            and spec.keys()
            == {"plan", "plan_sha256", "scopes", "keys", "archive_ciphers", members}
            | ({"antfly"} if standby else set())
            and _path(spec["plan"])
            and valid_nonempty_pin(spec["plan_sha256"])
            and (
                (
                    _path(spec["antfly"])
                    and isinstance(spec[members], dict)
                    and all(map(_name, spec[members]))
                )
                if standby
                else _names(spec[members])
            )
            and all(_names(spec[k]) for k in ("scopes", "keys", "archive_ciphers"))
            and spec["scopes"]
            and spec[members]
            and (spec["keys"] or spec["archive_ciphers"]),
            "invalid replicated retirement operation",
        )
        self.members = sorted(spec[members])
        if standby:
            self.seeds = _approved_seeds(spec[members], set(spec["scopes"]))
            self.bindings_digest = digest(spec[members])

    def describe(self):
        dependencies = [
            "plan:" + self.spec["plan_sha256"],
            "targets:" + digest([self.spec["keys"], self.spec["archive_ciphers"]]),
        ]
        if self.backend == "hot_standby":
            dependencies.append("standby:" + self.bindings_digest)
        return dict(
            scope="retirement:"
            + digest([self.backend, self.members, self.spec["scopes"]]),
            dependencies=dependencies,
            estimated=dict(
                scopes=len(self.spec["scopes"]),
                keys=len(self.spec["keys"]),
                archive_ciphers=len(self.spec["archive_ciphers"]),
                cohorts=len(self.members),
            ),
            prerequisites=[
                "time-bounded independently pinned inventories and recovery reports",
                "matching cold recovery on every enrolled member",
                "explicit approval of the reconciled evidence cut",
            ],
        )

    def publish(self, ctx, data):
        proof = self.cut.verify()
        require(proof == ctx.evidence["verify"], "retirement recovery changed")
        proposal = dict(
            verification_sha256=digest(proof),
            valid_until=proof["valid_until"],
            keys_destroyed=False,
            requires_approval=True,
        )
        return Step(self._record(data), evidence=proposal)

    def retire(self, ctx, data):
        # operations.run has checked the approval against this exact proposal.
        proof = self.cut.verify()
        require(
            proof == ctx.evidence["verify"]
            and ctx.evidence["publish"]["verification_sha256"] == digest(proof),
            "retirement approval no longer matches recovery",
        )
        data = self._record(data)
        return Step(
            data,
            evidence=dict(
                status=audit.CLEAR,
                checked_at=data["observed_at"],
                valid_until=proof["valid_until"],
                verification_sha256=digest(proof),
                keys_destroyed=False,
                deletion_authorized=False,
            ),
        )


class InventoryAdapter(_EvidenceAdapter):
    """Account for a pinned set of observations without retirement authority."""

    operation = "reconcile"
    backend = "local"

    def __init__(self, plan, *, clock=_clock):
        self.clock = clock
        self.limits = deepcopy(plan["limits"])
        self.approved = digest(plan)
        spec = self.spec = deepcopy(plan["spec"])
        require(
            plan["backend"] == self.backend
            and plan["operation"] == self.operation
            and type(spec) is dict
            and spec.keys()
            == {"plan", "plan_sha256", "scopes", "keys", "archive_ciphers"}
            and _path(spec["plan"])
            and valid_nonempty_pin(spec["plan_sha256"])
            and all(_names(spec[k]) for k in ("scopes", "keys", "archive_ciphers"))
            and spec["scopes"]
            and (spec["keys"] or spec["archive_ciphers"]),
            "invalid retained inventory operation",
        )

    def describe(self):
        spec = self.spec
        return dict(
            scope="retained-inventory:" + digest(spec["scopes"]),
            dependencies=[
                "plan:" + spec["plan_sha256"],
                "targets:" + digest([spec["keys"], spec["archive_ciphers"]]),
            ],
            estimated=dict(
                scopes=len(spec["scopes"]),
                keys=len(spec["keys"]),
                archive_ciphers=len(spec["archive_ciphers"]),
            ),
            prerequisites=[
                "time-bounded independently pinned inventories and reports",
                "separate verified recovery and retirement approval before key removal",
            ],
        )

    def publish(self, ctx, data):
        proof = self.cut.verify()
        require(proof == ctx.evidence["verify"], "inventory changed before publication")
        return Step(
            self._record(data),
            evidence=dict(
                verification_sha256=digest(proof),
                valid_until=proof["valid_until"],
                inventory_only=True,
                deletion_authorized=False,
            ),
        )

    def retire(self, ctx, data):
        proof = self.cut.verify()
        require(
            proof == ctx.evidence["verify"]
            and ctx.evidence["publish"]["verification_sha256"] == digest(proof),
            "inventory changed after publication",
        )
        data = self._record(data)
        return Step(
            data,
            evidence=dict(
                status="inventory_only",
                dependencies=proof["dependencies"],
                checked_at=data["observed_at"],
                valid_until=proof["valid_until"],
                verification_sha256=digest(proof),
                keys_destroyed=False,
                deletion_authorized=False,
            ),
        )
