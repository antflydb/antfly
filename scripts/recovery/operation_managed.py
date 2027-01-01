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

"""Managed directory adapters for the maintenance controller.

An operation spec selects one stopped directory, options, operator_secret,
directory_owner, directory_keyring and a managed lifecycle plan. Reuse the
SDK's existing reservation, enrollment and retirement proofs on every turn.
Separate checkpoint authentication from database proof credentials.
"""

import hashlib
import json
from contextlib import contextmanager
from copy import deepcopy
from pathlib import Path

from managed_lifecycle import read_secret
from . import lifecycle as native, managed
from .authority import managed_inputs, open_pinned, pin_file
from .evidence import canonical_json_sha256 as digest, hash_generation
from .generations import current_generations
from .operations import Step, require
from .lifecycle import managed_cold_bytes


def _before_dispatch(ctx, check, *, installed=False):
    require(not installed or ctx.dispatched(), "publication predates writer intent")
    check()
    ctx.before_dispatch()
    # The journal sync may block. Recheck all physical pins and any
    # sibling proofs before handing control to the native writer.
    check()


def _migration_input(ctx, plan):
    pins = pin_file(plan["source"])
    native.check_source_size(pins, ctx)
    return pins, digest([[str(name), list(generation)] for name, generation in pins])


class _ReceiptPins:
    """Keep the closed single-store observation live until receipt replacement."""

    def __init__(self):
        self.store = None
        self.inputs = ()

    def retain(self, store, inputs, *, reserve_only=False):
        # _reserve already checked this store against the request budget.
        # Only a fleet needs to divide that allowance among siblings.
        if reserve_only:
            return
        require(self.store is None, "managed turn observed more than one store")
        self.store = store
        self.inputs = inputs

    def check(self):
        # An open writer may still be advancing its own generation. Only
        # retain the final pins after the native close has been checked.
        if self.store is not None:
            require(
                current_generations(self.inputs), "managed operation inputs changed"
            )
            self.store.check()


class ManagedAdapter:
    """Shared admission, cold opening, input identity and ownership checks."""

    def __init__(self, spec, checkpoint):
        require(
            type(spec) is dict
            and (set(spec) - {"retained_stage"})
            == {
                "directory",
                "options",
                "operator_secret",
                "directory_keyring",
                "directory_owner",
                "plan",
            },
            "invalid managed operation specification",
        )
        for key in ("directory", "options", "operator_secret", "directory_keyring"):
            path = spec[key]
            require(
                type(path) is str
                and "\x00" not in path
                and Path(path).is_absolute()
                and ".." not in Path(path).parts,
                "expected absolute managed path",
            )
        require(
            isinstance(spec["directory_owner"], str)
            and spec["directory_owner"].strip(),
            "invalid directory owner",
        )
        self.spec = deepcopy(spec)
        self.plan = self.spec["plan"]
        self.kind = native._validate(self.plan)
        if "retained_stage" in spec:
            require(
                self.kind == "migrate" and type(spec["retained_stage"]) is dict,
                "unexpected retained migration stage",
            )
        self.table = self.plan["table"]
        self.checkpoint = Path(checkpoint)
        self.backend = "local"
        self.operation = self.kind
        require(type(self) is ADAPTERS[self.kind], "wrong managed operation adapter")
        require(
            not self.checkpoint.resolve().is_relative_to(
                Path(spec["directory"]).resolve()
            ),
            "keep operation checkpoint outside managed directory",
        )
        if self.kind == "migrate":
            require(
                Path(self.plan["source"]).is_absolute(),
                "expected absolute migration source",
            )

    def describe(self):
        subject = [self.spec["directory"], self.spec["directory_owner"], self.table]
        pins = [
            name + ":" + value
            for name, value in self.plan.items()
            if name.endswith("_sha256")
            or name in ("expected_file_id", "version")
            and value
        ]
        return dict(
            scope="managed-table:" + digest(subject),
            dependencies=pins,
            estimated={
                "tables": 1,
                **(
                    {"rows_per_turn": self.plan["max_rows"]}
                    if self.kind == "rotate"
                    else {}
                ),
            },
            prerequisites=[
                "exclusive offline directory",
                "current directory and field key providers",
                "authenticated recovery before publication",
                *(
                    ["external retained-copy reconciliation before key destruction"]
                    if self.kind == "retire"
                    else []
                ),
            ],
        )

    @contextmanager
    def admit(self, ctx, data):
        # Fleet turns already collect the same pins across their members.
        # For a single store the controller holds this guard through the
        # final synced receipt, including partial progress and cancellation.
        require(not hasattr(self, "retain_pins"), "overlapping managed turns")
        guard = _ReceiptPins()
        self.retain_pins = guard.retain
        try:
            yield guard
        finally:
            del self.retain_pins

    @contextmanager
    def opened(self, ctx, data):
        ctx.check()
        s = self.spec
        pin = managed.StorePin(
            s["directory"], s["directory_owner"], migration=self.kind == "migrate"
        )
        mount = dict(
            directory_owner=s["directory_owner"],
            directory_keyring=s["directory_keyring"],
        )

        def location():
            require(
                not self.checkpoint.resolve().is_relative_to(pin.directory),
                "keep operation checkpoint outside managed directory",
            )

        location()
        for name in ("options", "operator_secret", "directory_keyring"):
            require(
                pin_file(s[name])[-1][1][2] <= ctx.memory_bytes // 16,
                "oversized maintenance configuration",
            )
        options, operator, observed = managed_inputs(s)
        secret = read_secret(operator)
        secret_id = hashlib.sha256(secret).hexdigest()
        require(
            ctx.controller_sha256 != secret_id,
            "controller and database authorities must use independent secrets",
        )
        authority = []
        for key, path in (
            ("options", s["options"]),
            ("file", options["file_keyring"]),
            ("field", options["field_keyring"]),
            ("directory", s["directory_keyring"]),
        ):
            ctx.check()
            pins = pin_file(path)
            observed.extend(pins)
            with open_pinned(pins) as (file, size):
                require(0 < size <= ctx.memory_bytes // 16, "oversized authority input")
                authority.append(
                    [
                        key,
                        hash_generation(file, size, deadline=ctx.deadline).hexdigest(),
                    ]
                )
        binding = digest([pin.identity, authority, secret_id])
        require(
            data.get("binding", binding) == binding,
            "managed authority or directory changed",
        )

        def check():
            ctx.check()
            require(current_generations(observed), "managed operation inputs changed")
            location()
            pin.check()
            if self.kind in ("migrate", "rotate") and ctx.phase != "cancel":
                # A small source can expand into a larger Lite generation.
                # Recheck each pin before dispatch and after a writable close.
                size = managed_cold_bytes(pin, self.plan)
                label = "migration" if self.kind == "migrate" else "rotation"
                require(
                    size is None or size <= ctx.max_bytes,
                    f"staged {label} exceeds byte limit",
                )
            ctx.check()

        check()
        with native.open_offline(
            pin.directory, mount, options, secret, check, store_pin=pin
        ) as db:
            yield db, secret, pin, check, binding
        check()
        if retain := getattr(self, "retain_pins", None):
            retain(pin, tuple(observed))

    def _reserve(self, ctx, pin, label):
        require(
            pin.active is not None and pin.active[1] is not None,
            "missing active generation",
        )
        size = managed_cold_bytes(pin, self.plan)
        require(
            size is not None and size <= ctx.max_bytes, f"{label} exceeds byte limit"
        )
        if retain := getattr(self, "retain_pins", None):
            retain(pin, (), reserve_only=True)

    def _migration_jobs(self, db, secret, pin):
        jobs = [
            job
            for job in native.migration_reservations(db, secret)
            if job["table"] == self.table
        ]
        # An adoption grants authority over just the sealed receipt. Recheck
        # it on execution and cancellation, not just during preparation.
        if "retained_stage" in self.spec:
            require(len(jobs) == 1, "missing retained stage")
            saved = self.spec["retained_stage"]
            stage = native._verified_stage(
                db,
                self.plan,
                saved,
                secret,
                pin.pin_stage,
                operation_id=jobs[0].get("operation_id"),
            )
            require(
                type(saved["rows"]) is int
                and saved
                == dict(stage, file_id=jobs[0]["file_id"], rows=jobs[0]["rows"]),
                "retained stage changed",
            )
        return jobs

    def validate(self, ctx, progress):
        require(not progress, "unexpected initial managed progress")
        if self.kind == "rotate":
            require(
                self.plan["operation_id"] == ctx.operation_id
                and self.plan["max_rows"] <= ctx.max_rows,
                "rotation operation or row limit changed",
            )
        with self.opened(ctx, progress) as (db, secret, pin, check, binding):
            if self.kind == "migrate":
                require(self.table not in db.list_tables(), "migration target exists")
                jobs = self._migration_jobs(db, secret, pin)
                if "retained_stage" not in self.spec:
                    require(
                        not jobs, "another operation owns the migration reservation"
                    )
                    _, generation = _migration_input(ctx, self.plan)
                    source = {"input_generation": generation}
                else:
                    source = {
                        "adopted": jobs[0]["file_id"],
                        "adopted_owner": jobs[0].get("operation_id"),
                    }
            else:
                table = db.protected_table(self.table)
                with native._active_inventory(
                    table,
                    self.plan["expected_file_id"],
                    secret,
                    pin_active=pin.pin_cold_active,
                ) as inventory:
                    active = inventory[0]
                    if self.kind == "rewrap":
                        _, published, pending, _ = native._rewrap_state(
                            inventory,
                            self.plan,
                            None,
                            None,
                            True,
                            operation_id=ctx.operation_id,
                        )
                        require(not published and not pending, "rewrap source changed")
                    require(
                        managed_cold_bytes(pin, self.plan) <= ctx.max_bytes,
                        "managed file exceeds byte limit",
                    )
                    source = {"source": digest(active)}
            check()
        return Step(
            dict(
                binding=binding,
                **source,
            )
        )

    def prepare(self, ctx, progress):
        # Reopen across the admission boundary. A different operation cannot
        # use this intent for an already changed or rewrapped source.
        prepared = self.validate(ctx, {})
        require(prepared.data == progress, "managed source changed after validation")
        return prepared

    def confirm_source(self, table, secret, progress):
        active = table.key_dependencies(
            operator_secret=secret, include_descriptors=True
        )
        require(
            active["file_id"] == self.plan["expected_file_id"]
            and digest(active) == progress["source"],
            "managed source changed",
        )
        return active

    def retire(self, ctx, progress):
        # Publication alone never authorizes destruction of an older file.
        with self.opened(ctx, progress) as (db, secret, pin, check, _):
            table = db.protected_table(self.table)
            with native._active_inventory(
                table,
                progress["published_file_id"],
                secret,
                pin_active=pin.pin_cold_active,
            ) as (active, _, _, _):
                native._bind_active(progress, active)
            check()
        return Step(
            progress,
            evidence={"active_dependencies_sha256": digest(active), "retained": True},
        )

    def cancel(self, ctx, progress):
        ctx.check()
        return Step(progress, evidence=dict(unpublished=True))


class Migration(ManagedAdapter):
    def execute(self, ctx, progress):
        with self.opened(ctx, progress) as (db, secret, pin, check, _):
            jobs = self._migration_jobs(db, secret, pin)
            expected = progress.get("file_id", progress.get("adopted"))
            if jobs:
                require(
                    jobs[0].get("operation_id")
                    == progress.get("adopted_owner", ctx.operation_id),
                    "migration belongs to another operation",
                )
            require(
                len(jobs) == 1
                and jobs[0]["source_sha256"] == self.plan["source_sha256"]
                and (expected == jobs[0]["file_id"] or expected is None and ctx.retry)
                and all(
                    key not in progress or jobs[0][key] == progress[key]
                    for key in ("stage_id", "table_id")
                )
                or not jobs
                and expected is None,
                "unexpected migration reservation",
            )
            after = progress.get("rows", 0)
            if jobs and jobs[0]["state"] == "verified":
                # The final page or an adopted stage has already been
                # verified. The source may no longer be mounted.
                require(
                    "adopted" in progress
                    or ctx.retry
                    and after <= jobs[0]["rows"] <= after + ctx.max_rows,
                    "unexpected completed stage",
                )
                if "adopted" not in progress:
                    pin.pin_stage(jobs[0]["table_id"], jobs[0]["stage_id"])
                check()
                result = native._migrate(
                    db,
                    self.plan,
                    dict(
                        progress,
                        phase="planned",
                        file_id=jobs[0]["file_id"],
                        rows=jobs[0]["rows"],
                    ),
                    secret,
                    check,
                    pin.pin_cold_active,
                    pin.pin_stage,
                    verified_deadline=ctx.deadline,
                    operation_id=progress.get("adopted_owner", ctx.operation_id),
                )
                require(result["phase"] == "staged", "premature migration cutover")
                if "adopted" not in progress:
                    result["batches"] = progress.get("batches", 0) + 1
                return Step(result)
            require(
                not jobs or jobs[0]["state"] == "copying",
                "unexpected migration cancellation",
            )
            pins, generation = _migration_input(ctx, self.plan)
            require(
                progress["input_generation"] == generation, "migration source changed"
            )
            if jobs:
                pin.check_stage_size(jobs[0], ctx.max_bytes, after=after)
            receipt = native.migration_window(
                db,
                self.plan,
                secret,
                check,
                ctx,
                pins,
                operation_id=ctx.operation_id,
                after=after,
                expected=jobs[0]["file_id"] if jobs else None,
            )
            file_id = receipt["file_id"]
            count = receipt["rows"]
            verified = receipt["verified"]
            if verified:
                stage = native._verified_stage(
                    db,
                    self.plan,
                    receipt,
                    secret,
                    pin.pin_stage,
                    operation_id=ctx.operation_id,
                )
            else:
                reserved = native._copy_reservation(
                    db,
                    self.plan,
                    secret,
                    file_id,
                    check,
                    progress.get("table_id"),
                    progress.get("stage_id"),
                    operation_id=ctx.operation_id,
                )
                require(reserved is not None, "missing private migration stage")
                table_id, stage_id = reserved
                pin.pin_stage(table_id, stage_id)
                stage = {"table_id": table_id, "stage_id": stage_id}
            check()
            return Step(
                dict(
                    progress,
                    phase="staged" if verified else "copying",
                    rows=count,
                    file_id=file_id,
                    batches=progress.get("batches", 0) + 1,
                    **stage,
                ),
                done=verified,
            )

    def verify(self, ctx, progress):
        with self.opened(ctx, progress) as (db, secret, pin, check, _):
            # Pin the sealed copy before reopening it for verification.
            # A later publication rechecks its identity under the catalog lock.
            stage = native._verified_stage(
                db,
                self.plan,
                progress,
                secret,
                pin.pin_stage,
                operation_id=progress.get("adopted_owner", ctx.operation_id),
            )
            require(
                all(progress.get(key) == value for key, value in stage.items())
                and self.table not in db.list_tables(),
                "staged migration changed",
            )
            check()
            observed = native._migrate(
                db,
                self.plan,
                dict(progress, phase="planned"),
                secret,
                check,
                pin.pin_cold_active,
                pin.pin_stage,
                verified_deadline=ctx.deadline,
                operation_id=progress.get("adopted_owner", ctx.operation_id),
            )
            require(
                observed == progress and self.table not in db.list_tables(),
                "staged migration changed",
            )
            check()
        return Step(
            progress,
            evidence={
                "file_sha256": progress["staged_file_sha256"],
                "rows": progress["rows"],
                "file_id": progress["file_id"],
            },
        )

    def publish(self, ctx, progress):
        require(
            ctx.evidence["verify"]["file_sha256"] == progress["staged_file_sha256"],
            "missing verified migration",
        )
        with self.opened(ctx, progress) as (db, secret, pin, check, _):
            result = native._migrate(
                db,
                self.plan,
                progress,
                secret,
                check,
                pin.pin_cold_active,
                pin.pin_stage,
                verified_deadline=ctx.deadline,
                operation_id=progress.get("adopted_owner", ctx.operation_id),
                before_publish=lambda installed: _before_dispatch(
                    ctx, check, installed=installed
                ),
                store_pin=pin,
            )
            require(result["phase"] == "complete", "migration did not publish")
            check()
        return Step(
            dict(result, published_file_id=result["file_id"]),
            evidence={
                "file_id": result["file_id"],
                "active_dependencies_sha256": result["active_dependencies_sha256"],
            },
        )

    def cancel(self, ctx, progress):
        if not progress:
            return super().cancel(ctx, progress)
        with self.opened(ctx, progress) as (db, secret, pin, check, _):
            require(
                self.table not in db.list_tables(),
                "cannot cancel a published migration",
            )
            if progress.get("phase") in ("cancelling", "cancelled"):
                state = native._cancel_copy(
                    db,
                    self.plan,
                    progress,
                    secret,
                    progress["file_id"],
                    lambda s: s,
                    check,
                    lambda *_: check(),
                    pin.pin_predecessor,
                    pin.pin_stage,
                    operation_id=ctx.operation_id,
                )
                return Step(
                    state, evidence={"unpublished": True, "removed": state["file_id"]}
                )
            jobs = self._migration_jobs(db, secret, pin)
            if not jobs:
                require(
                    "file_id" not in progress and "adopted" not in progress,
                    "lost migration reservation",
                )
                return super().cancel(ctx, progress)
            (job,) = jobs
            if (
                job.get("operation_id") != ctx.operation_id
                and progress.get("adopted") != job["file_id"]
            ):
                # Both controllers may have validated the empty table. The
                # loser can release its own intent. It must never adopt,
                # remove or attest the winner's reserved generation.
                require(
                    "file_id" not in progress and "adopted" not in progress,
                    "migration reservation changed owner",
                )
                return super().cancel(ctx, progress)
            require(
                all(
                    key not in progress or progress[key] == job[key]
                    for key in ("file_id", "stage_id", "table_id")
                )
                and job["source_sha256"] == self.plan["source_sha256"]
                and (
                    "staged_file_sha256" not in progress
                    or job["state"] == "verified"
                    and job["file_sha256"] == progress["staged_file_sha256"]
                    and job["rows"] == progress["rows"]
                ),
                "migration changed during cancellation",
            )
            if job["state"] == "verified":
                # An authenticated copy may already be the sole surviving
                # source. Explicit adoption binds the exact reserved identity.
                saved = native._verified_stage(
                    db,
                    self.plan,
                    job,
                    secret,
                    pin.pin_stage,
                    operation_id=progress.get("adopted_owner", ctx.operation_id),
                )
                receipt = dict(saved, file_id=job["file_id"], rows=job["rows"])
                return Step(
                    dict(progress, **receipt),
                    evidence={"unpublished": True, "retained_stage": receipt},
                )
            table_id, stage_id = native._copy_reservation(
                db,
                self.plan,
                secret,
                job["file_id"],
                check,
                progress.get("table_id"),
                progress.get("stage_id"),
                operation_id=ctx.operation_id,
            )
            # Claim the exact reservation in a separate durable turn first.
            return Step(
                dict(
                    progress,
                    phase="cancelling",
                    table_id=table_id,
                    stage_id=stage_id,
                    file_id=job["file_id"],
                ),
                done=False,
            )


class Rotate(ManagedAdapter):
    def check_limits(self, *, max_rows, **_):
        require(self.plan["max_rows"] <= max_rows, "rotation exceeds row limit")

    def _step(self, ctx, progress, *, seal=False, publish=False):
        plan = self.plan
        with self.opened(ctx, progress) as (db, secret, pin, check, _):
            table = db.protected_table(self.table)
            pending = native._require_rotation_file(
                table,
                plan,
                progress,
                secret,
                cancel=False,
                deadline=ctx.deadline,
                pin_candidate=pin.pin_active,
                pin_reservation=pin.pin_rotation_reservation,
                resuming=ctx.dispatched() if publish else ctx.retry,
            )
            installed = pending is not None and pending[1] is not None
            if installed:
                require(
                    publish
                    and ctx.dispatched()
                    and pending == (progress["file_id"], progress["rows"]),
                    "unexpected cutover",
                )
            else:
                self.confirm_source(table, secret, progress)
            check()
            claim = (
                dict(file_id=progress["file_id"], rows_copied=progress["rows"])
                if seal
                else None
            )
            if publish:
                require(
                    ctx.evidence["verify"]["successor"] == claim,
                    "missing rotation proof",
                )
                if installed:
                    # The signed cutover already names this exact verified
                    # successor. Reopen it without repeating the mutation.
                    return self._published(table, progress, secret, pin)
                _before_dispatch(ctx, check)
            response = native.rotation_window(
                table,
                plan,
                progress,
                secret,
                ctx.check,
                deadline=ctx.deadline,
                memory_bytes=ctx.memory_bytes,
                claim=claim,
                publish=publish,
            )
            count = response["rows_copied"]
            if publish:
                return self._published(table, progress, secret, pin)
            policy = native._rotation_policy(table, ctx.deadline)
            file_id = native._rotation_file(policy, plan)
            require(
                response["file_id"] == plan["expected_file_id"]
                and progress.get("file_id", file_id) == file_id
                and (pending is None or pending[0] == file_id),
                "rotation identity changed",
            )
            pin.pin_cold_active(policy["policy"]["table_id"], file_id)
            check()
            finished = "staged_file_id" in response
            if finished:
                require(
                    response["staged_file_id"] == file_id,
                    "unexpected verified successor",
                )
            data = dict(
                progress,
                file_id=file_id,
                rows=count,
                phase="staged" if finished else "copying",
            )
            if seal:
                require(finished and data == progress, "verification altered the copy")
                return Step(data, evidence={"successor": claim, "cold_reopen": True})
            require(finished or count > progress.get("rows", 0), "stalled rotation")
            return Step(data, done=finished)

    def _published(self, table, progress, secret, pin):
        receipt = native._complete_rotation(
            table,
            self.plan,
            progress,
            secret,
            pin.pin_cold_active,
            pin.pin_predecessor,
            progress["file_id"],
            progress["rows"],
        )
        return Step(
            dict(receipt, published_file_id=receipt["file_id"]),
            evidence={
                "file_id": receipt["file_id"],
                "active_dependencies_sha256": receipt["active_dependencies_sha256"],
            },
        )

    def execute(self, ctx, progress):
        return self._step(ctx, progress)

    def verify(self, ctx, progress):
        return self._step(ctx, progress, seal=True)

    def publish(self, ctx, progress):
        return self._step(ctx, progress, seal=True, publish=True)

    def retire(self, ctx, progress):
        # Reconfirm the signed rotation and its predecessor, including at
        # subsequent fleet barriers after other members have published.
        require(
            progress["file_id"] == progress["published_file_id"]
            and ctx.evidence["verify"]["successor"]
            == dict(file_id=progress["file_id"], rows_copied=progress["rows"]),
            "rotation receipt changed",
        )
        with self.opened(ctx, progress) as (db, secret, pin, check, _):
            active = native._verify_successor(
                db.protected_table(self.table),
                self.plan,
                progress["file_id"],
                progress["rows"],
                secret,
                pin.pin_cold_active,
                pin.pin_predecessor,
                require_source=True,
            )
            native._bind_active(progress, active)
            check()
        return Step(
            progress,
            evidence={"active_dependencies_sha256": digest(active), "retained": True},
        )

    def cancel(self, ctx, progress):
        if not progress:
            return super().cancel(ctx, progress)
        with self.opened(ctx, progress) as (db, secret, pin, check, _):
            table = db.protected_table(self.table)
            self.confirm_source(table, secret, progress)
            if progress.get("phase") == "cancelled":
                # Reconfirm an earlier sibling without sending a second
                # cancellation or touching a later reservation.
                version, active = native._cancelled_generation(
                    table, self.plan, secret, pin.pin_cold_active, pin.pin_predecessor
                )
                require(
                    version == progress["cancelled_version"],
                    "cancelled rotation changed",
                )
                native._bind_active(progress, active)
                check()
                return Step(
                    progress,
                    evidence={"unpublished": True, "cancelled_version": version},
                )
            if "file_id" not in progress:
                candidate = native._unacknowledged_successor(
                    table, self.plan, deadline=ctx.deadline
                )
                if candidate is None:
                    return super().cancel(ctx, progress)
                return Step(
                    dict(progress, file_id=candidate, phase="cancelling"), done=False
                )
            state = dict(progress, phase="cancelling")
            native._require_rotation_file(
                table, self.plan, state, secret, cancel=True, deadline=ctx.deadline
            )
            check()
            result = native._cancel_rotation(
                table,
                self.plan,
                state,
                secret,
                pin.pin_cold_active,
                pin.pin_predecessor,
                deadline=ctx.deadline,
            )
            return Step(
                result,
                evidence={
                    "unpublished": True,
                    "cancelled_version": result["cancelled_version"],
                },
            )


class Rewrap(ManagedAdapter):
    def _observe_file(self, ctx, progress, table, secret, pin, *, final=False):
        require("source" in progress, "missing rewrap source")
        return native.observe_file_rewrap(
            table,
            self.plan,
            secret,
            progress,
            ctx.operation_id,
            ctx.phase,
            pin,
            final=final,
        )

    @staticmethod
    def _file_proof(progress):
        return dict(
            source=progress["source"],
            scope="file",
            successor=progress["successor"],
            cold_reopen=True,
        )

    def _file_step(self, ctx, progress):
        publishing = ctx.phase == "publish"
        if publishing:
            require(
                ctx.evidence["verify"] == self._file_proof(progress),
                "missing file rewrap proof",
            )
        with self.opened(ctx, progress) as (db, secret, pin, check, _):
            table = db.protected_table(self.table)
            before = self._observe_file(ctx, progress, table, secret, pin)
            if ctx.phase == "execute":
                require(
                    not before.published and (not before.pending or ctx.retry),
                    "unexpected file rewrap reservation",
                )
            else:
                require(
                    before.successor is not None
                    and before.successor == progress["successor"]
                    and (not before.published or (publishing and ctx.dispatched())),
                    "missing or unexpected verified rewrap",
                )
            self._reserve(ctx, pin, "file rewrap")
            source = pin.predecessor if publishing else pin.active
            allowance = ctx.max_bytes - source[1][2]
            require(allowance > 0, "file rewrap exceeds byte limit")
            check()
            if publishing:
                _before_dispatch(ctx, check, installed=before.published)
            native.dispatch_file_rewrap(
                table,
                self.plan,
                secret,
                ctx.operation_id,
                before,
                publishing=publishing,
                allowance=allowance,
                deadline=ctx.deadline,
            )
            ctx.check()
            after = self._observe_file(ctx, progress, table, secret, pin, final=True)
            native.confirm_file_rewrap(before, after, publishing=publishing)
            self._reserve(ctx, pin, "file rewrap")
            check()
        if publishing:
            result = native._bind_active(progress, after.active)
            return Step(
                dict(
                    result,
                    phase="complete",
                    published_file_id=self.plan["expected_file_id"],
                ),
                evidence={
                    "active_dependencies_sha256": result["active_dependencies_sha256"]
                },
            )
        if ctx.phase == "verify":
            return Step(progress, evidence=self._file_proof(progress))
        return Step(dict(progress, phase="staged", successor=after.successor))

    def cancel(self, ctx, progress):
        if self.plan["scope"] != "file" or not progress:
            return super().cancel(ctx, progress)
        with self.opened(ctx, progress) as (db, secret, pin, check, _):
            table = db.protected_table(self.table)
            state = self._observe_file(ctx, progress, table, secret, pin)
            require(not state.published, "cannot cancel a published file rewrap")
            if "rewrap_version" not in progress:
                if not state.pending:
                    return super().cancel(ctx, progress)
                # Persist the exact reserved name and observed presence
                # before releasing its fence. Even an interrupted execute
                # can have installed a copy without returning its seal.
                intent = dict(progress, phase="cancelling", **state.reservation)
                if state.successor is not None:
                    intent["successor"] = state.successor
                return Step(intent, done=False)
            if state.pending:
                require(
                    progress["phase"] == "cancelling"
                    and state.successor == progress.get("successor"),
                    "file rewrap cancellation changed",
                )
                check()
                native.cancel_file_rewrap(
                    table, self.plan, secret, ctx.operation_id, ctx.deadline
                )
                ctx.check()
            else:
                require(
                    ctx.retry or progress["phase"] == "cancelled",
                    "file rewrap reservation disappeared",
                )
            after = self._observe_file(ctx, progress, table, secret, pin, final=True)
            retained = progress["rewrap_presence"] == "file"
            require(
                not after.published
                and not after.pending
                and (pin.predecessor[1] is not None) == retained,
                "file rewrap cancellation not confirmed",
            )
            check()
        return Step(
            dict(progress, phase="cancelled"),
            evidence=dict(
                unpublished=True,
                cancelled_version=progress["rewrap_version"],
                retained=retained,
                cleanup_required=retained,
            ),
        )

    def _inspect(self, ctx, progress):
        with self.opened(ctx, progress) as (db, secret, pin, check, _):
            table = db.protected_table(self.table)
            active, published, pending, _ = native._rewrap_observation(
                table, self.plan, secret, pin.pin_cold_active, pin.pin_predecessor
            )
            require(
                not published and not pending and digest(active) == progress["source"],
                "rewrap source changed",
            )
            check()
        return active

    def execute(self, ctx, progress):
        if self.plan["scope"] == "file":
            return self._file_step(ctx, progress)
        self._inspect(ctx, progress)
        return Step(progress)

    def verify(self, ctx, progress):
        if self.plan["scope"] == "file":
            return self._file_step(ctx, progress)
        recovered = self._inspect(ctx, progress)
        return Step(
            progress,
            evidence={"source": digest(recovered), "scope": self.plan["scope"]},
        )

    def publish(self, ctx, progress):
        if self.plan["scope"] == "file":
            return self._file_step(ctx, progress)
        # Field rewrap unwraps the proposed envelope and compares the
        # recovered DEK before its atomic write.
        with self.opened(ctx, progress) as (db, secret, pin, check, _):
            table = db.protected_table(self.table)
            active, published, pending, _ = native._rewrap_observation(
                table, self.plan, secret
            )
            require(
                ctx.dispatched() or not (published or pending),
                "unexpected in-flight rewrap",
            )
            require(
                published or digest(active) == ctx.evidence["verify"]["source"],
                "rewrap source changed before publication",
            )
            check()
            result = native._rewrap(
                table,
                self.plan,
                progress,
                secret,
                False,
                check,
                pin.pin_cold_active,
                pin.pin_predecessor,
                deadline=ctx.deadline,
                before_publish=lambda installed: _before_dispatch(
                    ctx, check, installed=installed
                ),
            )
        return Step(
            dict(result, published_file_id=self.plan["expected_file_id"]),
            evidence={
                "active_dependencies_sha256": result["active_dependencies_sha256"]
            },
        )

    def retire(self, ctx, progress):
        with self.opened(ctx, progress) as (db, secret, pin, check, _):
            table = db.protected_table(self.table)
            if self.plan["scope"] == "file":
                seen = self._observe_file(ctx, progress, table, secret, pin, final=True)
                require(
                    ctx.evidence["verify"] == self._file_proof(progress),
                    "file rewrap proof changed",
                )
                active, published, pending = seen.active, seen.published, seen.pending
                self._reserve(ctx, pin, "file rewrap")
            else:
                active, published, pending, _ = native._rewrap_observation(
                    table, self.plan, secret, pin.pin_cold_active, pin.pin_predecessor
                )
            require(published and not pending, "rewrap did not finish")
            native._bind_active(progress, active)
            check()
        return Step(
            progress,
            evidence={"active_dependencies_sha256": digest(active), "retained": True},
        )


class Historical(ManagedAdapter):
    """Recover a predecessor without unlinking or issuing global key authority."""

    def predecessor_pin(self, ctx, pin, check):
        """Reserve both cold generations before verification or reclamation."""

        def observe(table_id, version, presence, *, removed=False):
            first = pin.predecessor is None
            pin.pin_predecessor(table_id, version, presence, removed=removed)
            if first:
                # The active pin and the predecessor (or its absence) are
                # immutable until a confirmed native unlink. Reserve their
                # combined footprint once, including on a resumed claim.
                self._reserve(ctx, pin, "managed history")
            check()

        return observe

    def _reopen(self, ctx, progress):
        with self.opened(ctx, progress) as (db, secret, pin, check, _):
            table = db.protected_table(self.table)
            self.confirm_source(table, secret, progress)
            check()
            result = native._historical(
                table,
                self.plan,
                dict(progress, phase="planned"),
                secret,
                False,
                None,
                pin_predecessor=self.predecessor_pin(ctx, pin, check),
                pin_active=pin.pin_cold_active,
                deadline=ctx.deadline,
            )
            check()
        return result

    def execute(self, ctx, progress):
        return Step(self._reopen(ctx, progress))

    def verify(self, ctx, progress):
        require(self._reopen(ctx, progress) == progress, "predecessor recovery changed")
        return Step(
            progress,
            evidence={
                "active_dependencies_sha256": progress["active_dependencies_sha256"],
                "verified_envelope_sha256": self.plan["envelope_sha256"],
            },
        )

    def publish(self, ctx, progress):
        require(
            self._reopen(ctx, progress) == progress,
            "recovery changed before publication",
        )
        return Step(
            progress,
            evidence={
                "retained_envelope_sha256": self.plan["envelope_sha256"],
                "predecessor_plan_sha256": digest(self.plan),
            },
        )

    def retire(self, ctx, progress):
        require(
            self._reopen(ctx, progress) == progress,
            "predecessor changed after recovery",
        )
        return Step(progress, evidence={"retained": True})


class Retirement(Historical):
    def retire(self, ctx, progress):
        require(
            ctx.evidence["publish"]["predecessor_plan_sha256"] == digest(self.plan)
            and ctx.evidence["verify"]["active_dependencies_sha256"]
            == progress["active_dependencies_sha256"],
            "unexpected retirement scope",
        )
        with self.opened(ctx, progress) as (db, secret, pin, check, _):
            table = db.protected_table(self.table)
            self.confirm_source(table, secret, progress)
            check()
            # _historical asks to save the unlink intent only after the
            # exact present file has been opened, verified and reobserved.
            # A failed admission or sibling check grants no replay authority.
            result = native._historical(
                table,
                self.plan,
                dict(progress, phase="reclaiming" if ctx.dispatched() else "verified"),
                secret,
                True,
                lambda _: _before_dispatch(ctx, check),
                lambda _: check(),
                self.predecessor_pin(ctx, pin, check),
                pin.pin_cold_active,
                deadline=ctx.deadline,
            )
            check()
            portable = dict(
                native._initial(
                    self.plan, "retire", pin.identity, checkpoint=self.checkpoint
                ),
                phase="complete",
                active_dependencies_sha256=result["active_dependencies_sha256"],
            )
            receipt = native._checkpoint_bytes(portable, secret)
        return Step(
            result,
            evidence={
                "predecessor_plan_sha256": digest(self.plan),
                "receipt": json.loads(receipt),
                "scope": "local_file",
            },
        )


ADAPTERS = {
    "migrate": Migration,
    "rotate": Rotate,
    "rewrap": Rewrap,
    "recover": Historical,
    "retire": Retirement,
}
