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
the per-store retry cursors. Execution and cancellation rotate through unfinished
members one writer per turn. Lost replies retry the same member. The initial
cold verification can overlap independent members under the parent's memory
and concurrency limits. All members retain their physical and authority pins
until the final check. One deadline covers every member. Reserve the aggregate
cold footprint and restore probes before changing a directory.
Publication advances one store at a time and can be resumed.
Retirement only removes explicitly selected local predecessors. Restore
cleanup only releases empty private staging, preserving source archives.
"""

import hashlib
import json
from concurrent.futures import ThreadPoolExecutor
from contextlib import ExitStack, contextmanager
from contextvars import copy_context
from copy import deepcopy
from dataclasses import replace
from pathlib import Path
from threading import RLock
from unicodedata import normalize

from managed_lifecycle import read_secret

from . import (
    lifecycle,
    managed,
    operation_control,
    operation_restore as restore,
    operations,
)
from .authority import managed_inputs, pin_file, read_bytes
from .evidence import canonical_json_sha256 as digest, unique_fields
from .generations import current_generations
from .operation_managed import ADAPTERS
from .lifecycle import managed_cold_bytes
from .operations import Step, require

# Leave room for both historical receipts and the private replay state.
MAX_MEMBERS = operations.MAX_CHECKPOINT // 8192


class _RestoreMember(restore.RestoreAdapter):
    """Retain the exact authority used by sibling cold readers for one turn."""

    # Sample all members together in _Turn.finish, after the last cleanup.
    defer_stage_inventory = True

    def _check(self, ctx, data, inputs=None):
        super()._check(ctx, data, inputs)
        # Recheck siblings at the native adapter's pre-rename and cleanup
        # boundaries, including after blocking cold verification.
        if peers := getattr(self, "peers", ()):
            require(current_generations(peers), "restore sibling changed")
            ctx.check()

    def _authority(self, ctx):
        inputs = super()._authority(ctx)
        archive = (
            pin_file(self.spec["archive"])
            if ctx.phase in ("validate", "execute")
            else ()
        )
        self.retain_pins(None, (*inputs.observed, *archive))
        return inputs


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
    parallel_verification = True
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
                    key == adapter.plan["operation_id"], "rotation operation changed"
                )
            spec = adapter.spec
            if self.restoring:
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
        # Use stable plan order even when two members finish out of order.
        # The normalized plan binds these limits to the signed checkpoint.
        self.limits = dict(plan["limits"])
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

    def verification_groups(self, concurrency, memory_bytes):
        group = []
        reserved = 0
        for key in self.order:
            size = self.plans[key]["limits"]["memory_bytes"]
            require(size <= memory_bytes, "member exceeds fleet memory limit")
            if group and (len(group) >= concurrency or reserved + size > memory_bytes):
                yield tuple(group)
                group, reserved = [], 0
            group.append(key)
            reserved += size
        if group:
            yield tuple(group)

    def check_limits(self, *, max_rows, max_bytes, **_):
        # Every managed member needs a nonempty generation. Each restored
        # member also requires at least one probe and its full archive.
        if self.restoring:
            require(
                len(self.order) <= max_rows, "restore probes exceed fleet row budget"
            )
        require(
            self.minimum_bytes() <= max_bytes, "cold barrier exceeds fleet byte budget"
        )

    def minimum_bytes(self):
        if not self.restoring:
            return len(self.order)
        return sum(p["estimated"]["archive_bytes"] for p in self.plans.values())

    def describe(self):
        work = dict(members=len(self.order))
        if self.restoring:
            work.update(archive_bytes=self.minimum_bytes())
        else:
            work.update(tables=len(self.order))
        if self.limits["concurrency"] > 1:
            groups = list(
                self.verification_groups(
                    self.limits["concurrency"], self.limits["memory_bytes"]
                )
            )
            work.update(
                verification_groups=len(groups),
                parallel_verifiers=max(map(len, groups)),
            )
        return dict(
            scope="managed-fleet:" + self.membership,
            dependencies=[
                key + ":" + dependency
                for key in self.order
                for dependency in self.plans[key]["dependencies"]
            ],
            estimated=work,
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
        return turn.step()

    def prepare(self, ctx, data):
        turn = _Turn(self, ctx, data)
        if self.restoring:
            prepared = data.get("prepared", 0)
            turn.call(self.order[prepared], "prepare", advance=True)
            data["prepared"] = prepared + 1
            return turn.step(done=data["prepared"] == len(self.order))
        for key in self.order:
            turn.call(key, "prepare")
        return turn.step()

    def execute(self, ctx, data):
        turn = _Turn(self, ctx, data)
        _, result = turn.batch()
        data["members"] += int(result.done)
        for field in ("bytes", "files") if self.restoring else ("rows",):
            data[field] = sum(state.get(field, 0) for state in data["states"].values())
        data["batches"] += 1
        return turn.step(done=data["members"] == len(self.order))

    def verify(self, ctx, data):
        turn = _Turn(self, ctx, data)
        require(
            data["members"] == len(self.order) and "execute_pending" not in data,
            "incomplete execution",
        )
        if self.restoring:
            return turn.restore_barrier()
        proofs = turn.verify_all()
        return turn.step(evidence=self._receipt("verify", proofs))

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
            elif peer != key or not ctx.dispatched(key):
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
            return turn.step(evidence=self._receipt("retire", retained))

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
            elif not (armed and ctx.dispatched(key) and peer == key):
                turn.confirm_published(peer, turn.receipt(peer, "publish"))
        if not armed:
            data["retirement_gate"] = gate
            return turn.step(done=False)
        result = turn.call(key, "retire", advance=True)
        retired[key] = result.evidence
        turn.confirm_removed(key, retired[key])
        return turn.finish("retired")

    def cancel(self, ctx, data):
        if not data:
            data["states"] = {k: {} for k in self.order}
        turn = _Turn(self, ctx, data)
        cancelled = data.setdefault("cancelled", {})
        # Even an unacknowledged first page may own a private reservation.
        # Visit the whole cohort independently of the execution cursor.
        data.pop("execute_pending", None)
        for peer, proof in cancelled.items():
            if self.restoring:
                self.adapters[peer].check_cleanup(
                    turn.context(peer, "cancel"), data["states"][peer], proof
                )
            elif "retained_stage" in proof:
                turn.confirm_retained_stage(peer, proof["retained_stage"])
            elif (
                self.operation in ("rotate", "rewrap")
                and "cancelled_version" in proof
                or self.operation == "migrate"
                and "removed" in proof
            ):
                require(
                    data["states"][peer]["phase"] == "cancelled"
                    and turn.call(peer, "cancel").evidence == proof,
                    "member cancellation receipt changed",
                )
        key, result = turn.batch()
        if result.done:
            cancelled[key] = result.evidence
        return turn.finish("cancelled")


class _BarrierBudget:
    """Bound the data needed by a single all-member recovery check.

    Charge each restored member's largest representation and its exact
    probe count. Charge managed generations by their physical size.
    Reopening a member while the same generation is pinned does not reserve
    its bytes twice. Native worker RSS and transient output are separate.
    """

    def __init__(self, fleet, ctx, data):
        self.fleet, self.ctx, self.data = fleet, ctx, data
        self.sizes, self.probes = {}, {}
        for key, member in fleet.adapters.items():
            limits = fleet.plans[key]["limits"]
            require(
                limits["max_rows"] <= ctx.max_rows
                and limits["max_bytes"] <= ctx.max_bytes
                and limits["memory_bytes"] <= ctx.memory_bytes,
                "member exceeds active fleet limit",
            )
            if ctx.phase == "cancel":
                # Cancellation must still be able to inventory or release
                # oversize candidates and does not run a cold barrier.
                continue
            lifecycle.check_deadline(ctx.deadline)
            if fleet.restoring:
                state = data["states"][key]
                self.sizes[key] = max(
                    member.spec["archive_size"],
                    state.get("expanded_bytes", 0),
                    state.get("bytes", 0),
                )
                self.probes[key] = self._probe_count(member, state, limits)
            else:
                # Every managed member needs a nonempty generation. The
                # exact protected size is learned from the native pins.
                self.sizes[key] = data.get("cold_bytes", {}).get(key, 1)
        self.check()

    @staticmethod
    def _probe_count(member, state, limits):
        if "proof" in state:
            count = state["proof"]["verified_probes"]
        elif "planned_probes" in state:
            count = state["planned_probes"]
        else:
            # Preflight the pinned document before starting any archive
            # scan. This also handles a resumed slot without a stored count.
            spec = member.spec
            raw = read_bytes(
                pin_file(spec["checks"]), limit=limits["memory_bytes"] // 16
            )
            require(
                hashlib.sha256(raw).hexdigest() == spec["checks_sha256"],
                "changed restore checks",
            )
            document = json.loads(raw, object_pairs_hook=unique_fields)
            require(
                type(document) is dict and type(document.get("probes")) is list,
                "missing restore probes",
            )
            count = len(document["probes"])
        require(
            type(count) is int and 0 < count <= limits["max_rows"],
            "invalid member probe budget",
        )
        return count

    def check(self):
        require(
            sum(self.probes.values()) <= self.ctx.max_rows,
            "restore probes exceed fleet row budget",
        )
        require(
            sum(self.sizes.values()) <= self.ctx.max_bytes,
            "cold barrier exceeds fleet byte budget",
        )
        lifecycle.check_deadline(self.ctx.deadline)

    def limits(self, key):
        limits = dict(self.fleet.plans[key]["limits"])
        # A read-only history check reserves the primary and predecessor
        # together under the fleet lock before opening the predecessor.
        history_scan = self.ctx.phase == "execute" and self.fleet.operation in (
            "recover",
            "retire",
        )
        if self.sizes and not history_scan:
            # Keep sibling reservations through every copy window, not just
            # cold verification. A resumed migration or rotation may still
            # grow its candidate while the other members remain pinned.
            remaining = self.ctx.max_bytes - sum(self.sizes.values()) + self.sizes[key]
            limits["max_bytes"] = min(limits["max_bytes"], remaining)
        return limits

    def restore(self, key, phase, state):
        if phase == "validate":
            state["planned_probes"] = self.probes[key]
            self.sizes[key] = max(self.sizes[key], state["expanded_bytes"])
        elif phase == "execute":
            require(
                state["proof"]["verified_probes"] == self.probes[key]
                and state["tree"]["bytes"] == state["bytes"],
                "restore proof changed",
            )
            self.sizes[key] = max(self.sizes[key], state["bytes"])
        self.check()

    def managed(self, key, pin):
        if self.ctx.phase == "cancel":
            return
        size = managed_cold_bytes(pin, self.fleet.adapters[key].plan)
        if size is not None:
            require(
                size <= self.fleet.plans[key]["limits"]["max_bytes"],
                "managed member exceeds byte limit",
            )
            self.sizes[key] = size
            self.check()
            # Publish only committed reservations. Exclude the one-byte
            # placeholders used for members which have not yet been seen.
            # A reclaimed predecessor can reduce the next cold footprint.
            measured = self.data.setdefault("cold_bytes", {})
            measured[key] = self.sizes[key]
            self.data["bytes"] = sum(measured.values())


class _Turn:
    """Own the physical evidence used by one signed controller turn."""

    def __init__(self, fleet, ctx, data):
        self.fleet, self.ctx, self.data = fleet, ctx, data
        self.guard = RLock()
        self.failure = None
        self.held = {}
        self.trees = []
        self.restore_checks = []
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
        self.budget = _BarrierBudget(fleet, ctx, data)
        self.check()

    def step(self, *, done=True, evidence=None, restore_check=None):
        # The receipt file sync can outlast the cold checks and generation
        # leases. Recheck the same files and confirmed absences just before
        # replacing the claim. Restore cleanup also owns a staging inventory.
        def check_receipt():
            for check in self.restore_checks:
                check()
            if restore_check is not None:
                restore_check()
            require(
                current_generations(self.trees, check=self.ctx.check),
                "restore sibling changed",
            )
            self.check()

        return Step(
            self.data, done=done, evidence=evidence, check_receipt=check_receipt
        )

    def next(self, receipts):
        count = len(receipts)
        require(
            count < len(self.fleet.order)
            and receipts.keys() == set(self.fleet.order[:count]),
            "invalid acknowledged prefix",
        )
        return self.fleet.order[count]

    def batch(self):
        # Use plan ordinals so the queue stays small. A slot without a queue
        # has the original completed prefix, including any outstanding claim.
        phase = self.ctx.phase
        order = self.fleet.order
        cancelled = self.data.get("cancelled", {})
        count = len(cancelled) if phase == "cancel" else self.data["members"]
        field = phase + "_pending"
        queue = self.data.get(field, list(range(count, len(order))))
        require(
            phase in ("execute", "cancel")
            and type(count) is int
            and 0 <= count < len(order)
            and type(queue) is list
            and len(queue) == len(order) - count
            and all(type(i) is int and 0 <= i < len(order) for i in queue)
            and len(set(queue)) == len(queue)
            and cancelled.keys() <= self.fleet.adapters.keys()
            and cancelled.keys().isdisjoint(order[i] for i in queue),
            "invalid pending fleet members",
        )
        index = queue[0]
        key = order[index]
        result = self.call(key, phase, advance=True)
        # The controller commits cursor and member state together. A failed
        # or lost turn cannot redirect retry authority to the next member.
        remaining = queue[1:]
        if not result.done:
            remaining.append(index)
        if remaining:
            self.data[field] = remaining
        else:
            self.data.pop(field, None)
        return key, result

    def check(self):
        with self.guard:
            require(self.failure is None, "sibling verification failed")
            self.ctx.check()
            occupied = set()
            for key, mount in self.fleet.mounts.items():
                lifecycle.check_deadline(self.ctx.deadline)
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
        require(
            not advance or self.ctx.dispatch_member in (None, key),
            "fleet dispatch belongs to a different member",
        )
        return replace(
            self.ctx,
            operation_id=key,
            phase=phase,
            check_current=self.check,
            retry=advance and self.ctx.retry,
            dispatch_member=self.ctx.dispatch_member if advance else None,
            save_dispatch=self.ctx.save_dispatch if advance else None,
            evidence={stage: self.receipt(key, stage) for stage in self.ctx.evidence},
            **self.budget.limits(key),
        )

    def call(self, key, phase, *, advance=False):
        with self.guard:
            self.check()
            member = self.fleet.adapters[key]
            if advance:
                # Keep every sibling pinned while this one changes generation.
                self.held.pop(key, None)

        def retain(pin, authority, *, reserve_only=False):
            with self.guard:
                self.check()
                if pin is not None:
                    require(
                        pin.identity == self.fleet.mounts[key].identity,
                        "member reopened on a different store",
                    )
                    # Admit the full footprint under the shared lock before
                    # a cold read starts. The adapter owns the live pin until
                    # close, including the unlink in an approved retirement.
                    self.budget.managed(key, pin)
                    if not reserve_only:
                        self.held[key] = pin
                else:
                    for path, _ in authority:
                        self.fleet.check_restore_input(path)
                self.observed.update(authority)

        with self.guard:
            state = self.data["states"][key]
            ctx = self.context(key, phase, advance=advance)
        member.retain_pins = retain
        try:
            with operation_control.admitted(
                ctx.deadline,
                dict(
                    max_rows=ctx.max_rows,
                    memory_bytes=ctx.memory_bytes,
                    max_bytes=ctx.max_bytes,
                    concurrency=1,
                ),
                # Nested cold reads may check only the inherited budget.
                # Stop those at their next safe boundary if a peer failed.
                cancelled=(lambda: self.failure is not None)
                if phase == "verify"
                else None,
            ):
                result = getattr(member, phase)(ctx, deepcopy(state))
        finally:
            del member.retain_pins
        with self.guard:
            return self._accept(key, phase, advance, state, ctx, result)

    def _accept(self, key, phase, advance, state, ctx, result):
        self.check()
        require(
            isinstance(result, Step)
            and type(result.done) is bool
            and type(result.data) is dict,
            "invalid fleet member step",
        )
        if not result.done:
            require(
                phase in ("execute", "cancel") and result.data != state,
                "stalled fleet member",
            )
        if self.fleet.restoring:
            self.budget.restore(key, phase, result.data)
            # Before verification there is no fleet proof or published tree
            # to hold. Preserve each worker's private staging and authority
            # check through the same receipt boundary as a direct restore.
            if phase in ("validate", "prepare", "execute"):
                require(callable(result.check_receipt), "missing restore guard")
                self.restore_checks.append(result.check_receipt)
        if phase == "execute" and self.fleet.operation in ("migrate", "rotate"):
            before, after = state.get("rows", 0), result.data.get("rows")
            if "adopted" in state:
                # An already sealed stage accounts for existing rows without
                # copying them in this turn. Bind that exception to its receipt.
                saved = self.fleet.adapters[key].spec["retained_stage"]
                require(
                    result.done
                    and type(after) is int
                    and state["adopted"] == saved["file_id"]
                    and all(result.data.get(k) == v for k, v in saved.items()),
                    "changed adopted fleet stage",
                )
            else:
                require(
                    type(after) is int
                    and 0 <= after - before <= ctx.max_rows
                    and (result.done or after > before),
                    "member exceeded fleet row budget",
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
        else:
            require(result.evidence is None, "premature member evidence")
        return result

    def verify_all(self, held=None):
        """Run only cold checks concurrently. Reduce in plan order.

        All journal writes occur after the pool has drained. A failed
        verifier makes sibling check points stop admitting more work. Keep
        native reads outside the lock and serialize admission, evidence
        updates and the shared physical generation checks.
        """
        require(self.ctx.phase == "verify", "parallel check outside verification")
        groups = self.fleet.verification_groups(
            self.ctx.concurrency, self.ctx.memory_bytes
        )
        verified = {}

        def verify(key):
            try:
                return self.call(key, "verify", advance=self.fleet.restoring).evidence
            except Exception as exc:
                with self.guard:
                    if self.failure is None:
                        self.failure = exc
                raise

        with ExitStack() as pool:
            workers = None
            for group in groups:
                self.check()
                if len(group) == 1:
                    batch = [verify(group[0])]
                else:
                    if workers is None:
                        workers = pool.enter_context(
                            ThreadPoolExecutor(
                                max_workers=self.ctx.concurrency,
                                thread_name_prefix="antfly-verify",
                            )
                        )
                    try:
                        # Each thread receives an independent copy of the
                        # same stop request and parent budget.
                        futures = [
                            workers.submit(copy_context().run, verify, key)
                            for key in group
                        ]
                        batch = [future.result() for future in futures]
                    except Exception:
                        # Preserve the first cause even when an earlier
                        # plan member stopped because its peer failed.
                        if self.failure is not None:
                            raise self.failure
                        raise
                for key, proof in zip(group, batch, strict=True):
                    if held is not None:
                        held.enter_context(self.hold_restore(key, proof))
                    verified[key] = proof
                self.check()
        return verified

    def confirm(self, key, phase):
        proof = self.call(key, phase).evidence
        require(proof == self.receipt(key, phase), "changed member proof")

    def restore_barrier(self, field=None, current=None):
        """Keep every sibling fenced until this turn's receipt is complete."""
        published = self.ctx.evidence.get("publish", {}).get(
            "receipts", self.data.get("published", {})
        )
        with ExitStack() as held:
            if field is None:
                require(not published, "publication before verification")
                verified = self.verify_all(held)
                return self.step(evidence=self.fleet._receipt("verify", verified))
            for key in self.fleet.order:
                if key == current:
                    continue
                if key in published:
                    proof = published[key]
                else:
                    # Recheck fresh grants before each independent rename.
                    proof = self.call(key, "verify").evidence
                held.enter_context(self.hold_restore(key, proof))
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
                    member.check_cleanup(ctx, state, self.data["retired"][key])

            check()
            # Authenticate the whole tree once under its leases. Metadata
            # pins detect drift through the cut without reading every byte
            # again on each sibling check.
            observed, generation = restore._pinned_snapshot(
                ctx, base / name, expected=tree
            )
            require(observed == (tree, leases), "restore sibling changed")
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
                db,
                member.plan,
                stage,
                secret,
                pin.pin_stage,
                operation_id=self.data["states"][key].get("adopted_owner", key),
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
                pin_predecessor=member.predecessor_pin(ctx, pin, check),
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
        self.budget.managed(key, pin)
        self.check()

    def _restore_staging(self, receipts, complete):
        unclaimed = {}
        if complete:
            unclaimed = {
                key: member.has_unclaimed_stage(
                    self.context(key, self.ctx.phase),
                    self.data["states"][key],
                    self.fleet.mounts[key].identity,
                )
                for key, member in self.fleet.adapters.items()
            }
        # A sibling inventory may block. Recheck every claimed stage
        # after the last scan, including those released in prior turns.
        for key, receipt in receipts.items():
            self.fleet.adapters[key].check_cleanup(
                self.context(key, self.ctx.phase), self.data["states"][key], receipt
            )
        self.check()
        return unclaimed

    def finish(self, field):
        receipts = self.data[field]
        complete = len(receipts) == len(self.fleet.order)
        check_receipt = None
        if self.fleet.restoring and field in ("retired", "cancelled"):
            claimed = receipts
            unclaimed = self._restore_staging(claimed, complete) if complete else {}

            def check_receipt():
                require(
                    self._restore_staging(claimed, complete) == unclaimed,
                    "unclaimed fleet restore staging changed",
                )

            if complete:
                receipts = {
                    key: dict(receipt, unclaimed_staging_present=unclaimed[key])
                    for key, receipt in claimed.items()
                }
        if not complete:
            return self.step(done=False, restore_check=check_receipt)
        self.data.pop(field)
        proof = self.fleet._receipt(self.ctx.phase, receipts)
        self.check()
        return self.step(evidence=proof, restore_check=check_receipt)
