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

"""Coordinate a fixed set of offline managed directories in a single journal.

Use encryption_operation.py with backend local and spec.members, an ordered
list of full local operation plans. Members operate on the same named table
or restore independent archives to unused offline destinations. Use distinct
operation IDs. One signed slot covers the entire cohort, including
the per-store retry cursors. A turn may write at most one member. Cold barriers
check every member sequentially, keeping physical and authority pins until the
last check. Publication advances one store at a time and can be resumed.
Retirement only removes explicitly selected local predecessors. Restore
cleanup only releases empty private staging, preserving source archives.
"""

import hashlib
import json
import os
from contextlib import ExitStack, contextmanager
from copy import deepcopy
from dataclasses import replace
from pathlib import Path
from unicodedata import normalize

from managed_lifecycle import read_secret

from . import lifecycle, managed, operation_restore as restore, operations
from .authority import digest_pinned, managed_inputs, pin_file
from .evidence import canonical_json_sha256 as digest
from .generations import current_generations
from .operation_managed import ADAPTERS
from .operations import Step, require

# Leave room for both historical receipts and the private replay state.
MAX_MEMBERS = operations.MAX_CHECKPOINT // 8192


class _RestoreMember(restore.RestoreAdapter):
    """Retain the exact authority used by sibling cold readers for one turn."""

    def _check(self, ctx, data, inputs=None):
        super()._check(ctx, data, inputs)
        # Recheck siblings at the native adapter's pre-rename and cleanup
        # boundaries, including after blocking cold verification.
        if peers := getattr(self, "peers", ()):
            require(current_generations(peers), "restore sibling changed")
            ctx.check()

    def _authority(self, ctx):
        inputs = super()._authority(ctx)
        require(
            digest_pinned(pin_file(inputs.operator), deadline=ctx.deadline)
            != ctx.controller_sha256,
            "controller and restore authorities must use independent secrets",
        )
        archive = (
            pin_file(self.spec["archive"])
            if ctx.phase in ("validate", "execute")
            else ()
        )
        self.retain_pins(None, (*inputs.observed, *archive))
        return inputs

    def has_unclaimed_stage(self, ctx, state, identity):
        # A crash between mkdtemp and the prepare receipt leaves no authority
        # to adopt or remove that name. Flag it for a separate inventory.
        prefix = f".antfly-restore-{ctx.operation_id}-"
        with restore._directory(self.parent, identity) as fd, os.scandir(fd) as entries:
            for index, entry in enumerate(entries):
                if index % 64 == 0:
                    ctx.check()
                if entry.name.startswith(prefix) and entry.name != state.get("stage"):
                    return True
        return False


class _Destination:
    """Bind the parent and unused name before the restored root exists."""

    def __init__(self, member, occupied):
        self.parent = member.parent
        self.directory = self.parent.resolve(strict=True) / member.target.name
        self.identity = restore._identity(self.parent, private=True)
        self.name = normalize("NFD", member.target.name).casefold()
        require(
            not any(
                part.casefold().startswith(".antfly-restore-")
                for part in self.directory.parts
            )
            and ".antfly-generation" not in self.name,
            "restore destination overlaps a reserved path",
        )
        self.check(occupied)

    def check(self, occupied):
        key = (*self.identity, self.name)
        require(
            key not in occupied
            and restore._identity(self.parent, private=True) == self.identity,
            "duplicate or changed restore destination",
        )
        occupied.add(key)


class FleetAdapter:
    backend = "local"
    incremental_prepare = True
    incremental_publish = True

    def __init__(self, plan, checkpoint):
        self.operation = plan["operation"]
        self.restoring = self.operation == "restore"
        self.spec = deepcopy(plan["spec"])
        members = self.spec.get("members")
        require(
            plan["backend"] == "local"
            and (self.restoring or self.operation in ADAPTERS)
            and self.spec.keys() == {"members"}
            and type(members) is list
            and 1 <= len(members) <= MAX_MEMBERS,
            "expected a bounded local managed fleet",
        )
        self.adapters = {}
        self.plans = {}
        self.mounts = {}
        self.authorities = []
        self.authority_fingerprints = set()
        state = Path(checkpoint).parent.resolve(strict=True)
        roots = set()
        occupied = set()
        subjects = set()
        for child in members:
            require(
                child["backend"] == "local"
                and child["operation"] == self.operation
                and "members" not in child["spec"],
                "mixed backend, operation or nested fleet",
            )
            adapter = (
                _RestoreMember(child["spec"])
                if self.restoring
                else ADAPTERS[self.operation](child["spec"], checkpoint)
            )
            description = operations.describe(child, adapter)
            key = description["operation_id"]
            require(
                key != plan["operation_id"] and key not in self.adapters,
                "duplicate fleet operation ID",
            )
            limits = description["limits"]
            require(
                all(limits[k] <= plan["limits"][k] for k in limits),
                "member exceeds fleet limit",
            )
            if self.operation == "rotate":
                require(
                    key == adapter.plan["operation_id"]
                    and adapter.plan["max_rows"] <= limits["max_rows"],
                    "rotation operation or row limit changed",
                )
            spec = adapter.spec
            if self.restoring:
                require(
                    spec["archive_size"] <= limits["max_bytes"],
                    "archive exceeds byte limit",
                )
                pin = _Destination(adapter, occupied)
            else:
                subjects.add((adapter.table, adapter.plan.get("scope")))
                pin = managed.StorePin(
                    spec["directory"],
                    spec["directory_owner"],
                    occupied=occupied,
                    migration=self.operation == "migrate",
                )
                require(
                    pin_file(spec["options"])[-1][1][2] <= limits["memory_bytes"] // 16,
                    "oversized managed options",
                )
                _, secret, authority = managed_inputs(spec)
                self.authorities.extend(authority)
                self.authorities.extend(pin_file(spec["directory_keyring"]))
                self.authority_fingerprints.add(
                    hashlib.sha256(read_secret(secret)).hexdigest()
                )
            root = pin.directory
            require(
                all(
                    not (p.is_relative_to(root) or root.is_relative_to(p))
                    for p in (*roots, state)
                ),
                "nested managed directories or state",
            )
            roots.add(root)
            self.mounts[key] = pin
            self.adapters[key] = adapter
            self.plans[key] = description
        require(
            self.restoring or len(subjects) == 1, "mixed managed table or rewrap scope"
        )
        if self.restoring:
            self.targets = roots | {m.target for m in self.adapters.values()}
            for child in members:
                for field in restore._PATHS - {"destination"}:
                    path = Path(child["spec"][field])
                    self.check_restore_input(path)
        self.authorities = tuple(dict.fromkeys(self.authorities))
        require(current_generations(self.authorities), "fleet authority changed")
        self.order = tuple(self.plans)
        self.membership = digest(
            [
                [
                    [k, self.plans[k]["plan_sha256"], self.mounts[k].identity]
                    for k in self.order
                ],
                [[str(path), generation] for path, generation in self.authorities],
            ]
        )

    def check_restore_input(self, path):
        require(
            not any(
                path.is_relative_to(target) or target.is_relative_to(path)
                for target in self.targets
            ),
            "restore input overlaps a destination",
        )

    def describe(self):
        return dict(
            scope="managed-fleet:" + self.membership,
            dependencies=[
                key + ":" + dependency
                for key in self.order
                for dependency in self.plans[key]["dependencies"]
            ],
            estimated=dict(
                members=len(self.order),
                archive_bytes=sum(
                    p["estimated"]["archive_bytes"] for p in self.plans.values()
                ),
            )
            if self.restoring
            else dict(members=len(self.order), tables=len(self.order)),
            prerequisites=[
                *self.plans[self.order[0]]["prerequisites"],
                "whole-fleet recovery before publication",
            ]
            if self.restoring
            else [
                "exclusive offline directories",
                "whole-fleet recovery before publication",
                "separate approval and recheck before local reclamation",
            ],
        )

    @staticmethod
    def can_cancel(data):
        return not data.get("published") and not data.get("retirement_gate")

    def _receipt(self, phase, receipts):
        require(receipts.keys() == self.adapters.keys(), "incomplete fleet receipts")
        return dict(
            membership_sha256=self.membership,
            receipts=receipts,
            receipts_sha256=digest([self.membership, phase, receipts]),
        )

    def validate(self, ctx, data):
        require(not data, "unexpected fleet progress")
        data.update(states={k: {} for k in self.order}, members=0, rows=0, batches=0)
        turn = _Turn(self, ctx, data)
        for key in self.order:
            turn.call(key, "validate", advance=True)
        return Step(data)

    def prepare(self, ctx, data):
        turn = _Turn(self, ctx, data)
        if self.restoring:
            prepared = data.get("prepared", 0)
            turn.call(self.order[prepared], "prepare", advance=True)
            data["prepared"] = prepared + 1
            return Step(data, done=data["prepared"] == len(self.order))
        for key in self.order:
            turn.call(key, "prepare")
        return Step(data)

    def execute(self, ctx, data):
        turn = _Turn(self, ctx, data)
        key = self.order[data["members"]]
        result = turn.call(key, "execute", advance=True)
        data["members"] += int(result.done)
        for field in ("bytes", "files") if self.restoring else ("rows",):
            data[field] = sum(state.get(field, 0) for state in data["states"].values())
        data["batches"] += 1
        return Step(data, done=data["members"] == len(self.order))

    def verify(self, ctx, data):
        turn = _Turn(self, ctx, data)
        require(data["members"] == len(self.order), "incomplete execution")
        if self.restoring:
            return turn.restore_barrier()
        proofs = {key: turn.call(key, "verify").evidence for key in self.order}
        return Step(data, evidence=self._receipt("verify", proofs))

    def publish(self, ctx, data):
        turn = _Turn(self, ctx, data)
        published = data.setdefault("published", {})
        key = turn.next(published)
        if self.restoring:
            return turn.restore_barrier("published", key)
        # A retry can find precisely this member on either side of a
        # successful native cutover. The adapter reconciles that ambiguity.
        for peer in self.order:
            if peer in published:
                turn.confirm_published(peer, published[peer])
            elif peer != key or not ctx.retry:
                turn.confirm(peer, "verify")
        result = turn.call(key, "publish", advance=True)
        published[key] = result.evidence
        turn.confirm_published(key, published[key])
        return turn.finish("published")

    def retire(self, ctx, data):
        turn = _Turn(self, ctx, data)
        if self.restoring:
            return turn.restore_barrier(
                "retired", turn.next(data.setdefault("retired", {}))
            )
        if self.operation != "retire":
            retained = {
                k: turn.confirm_published(k, turn.receipt(k, "publish"))
                for k in self.order
            }
            return Step(data, evidence=self._receipt("retire", retained))

        retired = data.setdefault("retired", {})
        key = turn.next(retired)
        gate = digest([self.membership, ctx.evidence])
        # Never credit an absent file on a retry of the read-only barrier.
        # The approved gate must itself be durable before the first unlink.
        armed = "retirement_gate" in data
        require(not armed or data["retirement_gate"] == gate, "retirement gate changed")
        for peer in self.order:
            if peer in retired:
                turn.confirm_removed(peer, retired[peer])
            elif not (armed and ctx.retry and peer == key):
                turn.confirm_published(peer, turn.receipt(peer, "publish"))
        if not armed:
            data["retirement_gate"] = gate
            return Step(data, done=False)
        result = turn.call(key, "retire", advance=True)
        retired[key] = result.evidence
        turn.confirm_removed(key, retired[key])
        return turn.finish("retired")

    def cancel(self, ctx, data):
        if not data:
            data["states"] = {k: {} for k in self.order}
        turn = _Turn(self, ctx, data)
        cancelled = data.setdefault("cancelled", {})
        key = turn.next(cancelled)
        for peer, proof in cancelled.items():
            if "retained_stage" in proof:
                turn.confirm_retained_stage(peer, proof["retained_stage"])
        result = turn.call(key, "cancel", advance=True)
        if result.done:
            cancelled[key] = result.evidence
        return turn.finish("cancelled")


class _Turn:
    """Own the physical evidence used by one signed controller turn."""

    def __init__(self, fleet, ctx, data):
        self.fleet, self.ctx, self.data = fleet, ctx, data
        self.held = {}
        self.observed = set()
        require(
            data["states"].keys() == fleet.adapters.keys(), "fleet progress changed"
        )
        for stage, proof in ctx.evidence.items():
            require(
                proof == fleet._receipt(stage, proof["receipts"]),
                "fleet receipt changed",
            )
        self.check()

    def next(self, receipts):
        count = len(receipts)
        require(
            count < len(self.fleet.order)
            and receipts.keys() == set(self.fleet.order[:count]),
            "invalid acknowledged prefix",
        )
        return self.fleet.order[count]

    def check(self):
        self.ctx.check()
        occupied = set()
        for key, mount in self.fleet.mounts.items():
            self.held.get(key, mount).check(occupied)
        require(
            current_generations(self.fleet.authorities)
            and current_generations(self.observed),
            "fleet authority changed",
        )
        self.ctx.check()

    def receipt(self, key, phase):
        return self.ctx.evidence[phase]["receipts"][key]

    def context(self, key, phase, *, advance=False):
        return replace(
            self.ctx,
            operation_id=key,
            phase=phase,
            check_current=self.check,
            retry=advance and self.ctx.retry,
            evidence={stage: self.receipt(key, stage) for stage in self.ctx.evidence},
            **{
                k: v
                for k, v in self.fleet.plans[key]["limits"].items()
                if k != "concurrency"
            },
        )

    def call(self, key, phase, *, advance=False):
        self.check()
        member = self.fleet.adapters[key]
        if advance:
            # Keep every sibling pinned while this one changes generation.
            self.held.pop(key, None)

        def retain(pin, authority):
            self.check()
            if pin is not None:
                require(
                    pin.identity == self.fleet.mounts[key].identity,
                    "member reopened on a different store",
                )
                self.held[key] = pin
            else:
                for path, _ in authority:
                    self.fleet.check_restore_input(path)
            self.observed.update(authority)

        member.retain_pins = retain
        state = self.data["states"][key]
        try:
            result = getattr(member, phase)(
                self.context(key, phase, advance=advance), deepcopy(state)
            )
        finally:
            del member.retain_pins
        self.check()
        require(
            result.done or phase in ("execute", "cancel"), "incomplete fleet barrier"
        )
        if advance:
            self.data["states"][key] = result.data
        else:
            require(result.data == state, "recovery changed member progress")
        if result.done and phase in ("verify", "publish", "retire", "cancel"):
            require(
                type(result.evidence) is dict and result.evidence,
                "missing member evidence",
            )
        return result

    def confirm(self, key, phase):
        proof = self.call(key, phase).evidence
        require(proof == self.receipt(key, phase), "changed member proof")

    def restore_barrier(self, field=None, current=None):
        """Keep every sibling fenced until this turn's receipt is complete."""
        published = self.ctx.evidence.get("publish", {}).get(
            "receipts", self.data.get("published", {})
        )
        verified = {}
        self.trees = []
        with ExitStack() as held:
            for key in self.fleet.order:
                if key == current:
                    continue
                if key in published:
                    proof = published[key]
                else:
                    # Recheck fresh grants before each independent rename.
                    proof = self.call(key, "verify", advance=field is None).evidence
                    verified[key] = proof
                held.enter_context(self.hold_restore(key, proof))
            if field is None:
                return Step(self.data, evidence=self.fleet._receipt("verify", verified))
            member = self.fleet.adapters[current]
            member.peers = self.trees
            try:
                step = self.call(current, self.ctx.phase, advance=True)
            finally:
                del member.peers
            self.data[field][current] = step.evidence
            held.enter_context(self.hold_restore(current, published[current]))
        return self.finish(field)

    @contextmanager
    def hold_restore(self, key, receipt):
        member = self.fleet.adapters[key]
        state = self.data["states"][key]
        ctx = self.context(key, self.ctx.phase)
        tree = state["tree"]
        expected = dict(state["proof"], tree_sha256=tree["tree_sha256"])
        # A native cold read updates mmap reader slots. Across reads bind the
        # authenticated proof, tree, lock identity and seal. Within a turn
        # pin the exact lock bytes under the SDK's generation leases.
        if "verify" in self.ctx.evidence:
            prior = self.receipt(key, "verify")
            require(
                prior == dict(expected, leases_sha256=prior["leases_sha256"]),
                "cold proof changed",
            )
        installed = state.get("published") is True
        if installed:
            base, identity, name = member.parent, state["parent"], member.target.name
            leases = state["leases_sha256"]
            expected["published"] = True
        else:
            base, identity, name = (
                member._attempt(ctx, state),
                state["attempt_id"],
                "database",
            )
            leases = receipt["leases_sha256"]
        require(
            receipt == dict(expected, leases_sha256=leases), "changed restore receipt"
        )
        with (
            restore._directory(base, identity) as fd,
            restore._generation_locks(fd, name, staging=not installed) as locks,
        ):
            self.observed.update(
                (base / label, tuple(generation)) for label, generation in locks.items()
            )

            def check():
                member._check(ctx, state)
                if installed:
                    member._unused_ownership()
                else:
                    member._absent()
                    member._attempt(ctx, state)
                    require(
                        restore._staging_members(fd, locks, has_database=True)
                        == state["markers"],
                        "restore staging changed",
                    )
                if key in self.data.get("retired", {}):
                    retained = not restore.path_absent(member.parent / state["stage"])
                    if retained:
                        member._stage(ctx, state)
                    require(
                        self.data["retired"][key]
                        == dict(
                            published=True,
                            tree_sha256=tree["tree_sha256"],
                            private_staging_retained=retained,
                            source_retired=False,
                        ),
                        "restore cleanup receipt changed",
                    )

            check()
            # Authenticate the whole tree once under its leases. Metadata
            # pins detect drift through the cut without reading every byte
            # again on each sibling check.
            generation = restore.root_generation(
                base / name,
                tree["bytes"],
                tree["files"],
                independent=True,
                single_filesystem=True,
                check_member=lambda *_: lifecycle.check_deadline(ctx.deadline),
            )
            require(
                restore._snapshot(ctx, base / name) == (tree, leases),
                "restore sibling changed",
            )
            self.trees.append((base / name, generation))
            yield
            check()
            require(generation.matches(base / name), "restore sibling changed")

    def confirm_retained_stage(self, key, stage):
        # Later adoption may depend on this being the sole surviving copy.
        member = self.fleet.adapters[key]
        ctx = self.context(key, "cancel")
        with member.opened(ctx, self.data["states"][key]) as (
            db,
            secret,
            pin,
            check,
            _,
        ):
            require(member.table not in db.list_tables(), "cancelled stage published")
            actual = lifecycle._verified_stage(
                db, member.plan, stage, secret, pin.pin_stage
            )
            require(
                stage == dict(actual, file_id=stage["file_id"], rows=stage["rows"]),
                "retained stage changed",
            )
            check()
        self.held[key] = pin
        self.check()

    def confirm_published(self, key, published):
        kind = self.fleet.operation
        if kind in ("recover", "retire"):
            # Historical publication is a second read-only check. In
            # particular, never call Retirement.retire as a verification.
            self.confirm(key, "verify")
            require(
                self.call(key, "publish").evidence == published,
                "changed predecessor receipt",
            )
            if kind == "retire":
                return
        retained = self.call(key, "retire").evidence
        require(retained.get("retained") is True, "missing retention proof")
        if kind != "recover":
            # A valid digest must never bless a mismatched file identifier.
            expected = dict(
                active_dependencies_sha256=retained["active_dependencies_sha256"]
            )
            if kind != "rewrap":
                expected["file_id"] = self.data["states"][key]["published_file_id"]
            require(published == expected, "published generation changed")
        return retained

    def confirm_removed(self, key, proof):
        member = self.fleet.adapters[key]
        state = self.data["states"][key]
        require(state["phase"] == "complete", "missing local removal")
        ctx = self.context(key, "retire")
        with member.opened(ctx, state) as (db, secret, pin, check, _):
            table = db.protected_table(member.table)
            member.confirm_source(table, secret, state)
            observed = lifecycle._historical(
                table,
                member.plan,
                state,
                secret,
                False,
                None,
                pin_predecessor=pin.pin_predecessor,
                pin_active=pin.pin_cold_active,
                deadline=ctx.deadline,
            )
            expected = dict(
                lifecycle._initial(
                    member.plan, "retire", pin.identity, checkpoint=member.checkpoint
                ),
                phase="complete",
                active_dependencies_sha256=observed["active_dependencies_sha256"],
            )
            require(
                proof
                == dict(
                    predecessor_plan_sha256=digest(member.plan),
                    receipt=json.loads(lifecycle._checkpoint_bytes(expected, secret)),
                    scope="local_file",
                ),
                "changed local removal receipt",
            )
            check()
        self.held[key] = pin
        self.check()

    def finish(self, field):
        complete = len(self.data[field]) == len(self.fleet.order)
        if not complete:
            return Step(self.data, done=False)
        receipts = self.data.pop(field)
        if self.fleet.restoring and field in ("retired", "cancelled"):
            for key, member in self.fleet.adapters.items():
                receipts[key]["unclaimed_staging_present"] = member.has_unclaimed_stage(
                    self.context(key, self.ctx.phase),
                    self.data["states"][key],
                    self.fleet.mounts[key].identity,
                )
        proof = self.fleet._receipt(self.ctx.phase, receipts)
        self.check()
        return Step(self.data, evidence=proof)
