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


def _copy_limits(ctx):
    # Recompute immediately before dispatch. Opening and authenticating the
    # store have already consumed part of this invocation's shared deadline.
    return dict(
        timeout_ms=native.remaining_timeout_ms(ctx.deadline),
        max_batch_bytes=min(2 << 20, ctx.memory_bytes // 4),
    )


def _migration_input(ctx, plan):
    pins = pin_file(plan["source"])
    require(0 < pins[-1][1][2] <= ctx.max_bytes, "migration source exceeds byte limit")
    return pins, digest([[str(name), list(generation)] for name, generation in pins])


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
            if (
                self.kind == "migrate"
                and pin.stage is not None
                and ctx.phase != "cancel"
            ):
                # A small plaintext source may expand into a larger Lite file.
                # StorePin binds exactly one location, including resumed renames.
                _, staged, installed = pin.stage[2]
                require(
                    (staged or installed)[2] <= ctx.max_bytes,
                    "staged migration exceeds byte limit",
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
            stage = native._verified_stage(db, self.plan, saved, secret, pin.pin_stage)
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
                    source = {"adopted": jobs[0]["file_id"]}
            else:
                table = db.protected_table(self.table)
                with native._active_inventory(
                    table,
                    self.plan["expected_file_id"],
                    secret,
                    pin_active=pin.pin_cold_active,
                ) as (active, _, _, _):
                    require(
                        pin.active[1][2] <= ctx.max_bytes,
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
            if jobs and "adopted" not in progress:
                require(
                    jobs[0].get("operation_id") == ctx.operation_id,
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
            with open_pinned(pins):
                check()
                receipt = db.migrate_plaintext_table(
                    self.table,
                    self.plan["schema"],
                    source=self.plan["source"],
                    source_sha256=self.plan["source_sha256"],
                    operator_secret=secret,
                    stage_only=True,
                    max_rows=ctx.max_rows,
                    after_rows=after,
                    operation_id=ctx.operation_id,
                    **_copy_limits(ctx),
                )
                check()
                require(
                    current_generations(pins), "migration source changed during copy"
                )
            file_id = native._hex(receipt["file_id"], 32)
            count = receipt["rows"]
            verified = receipt["verified"]
            require(
                type(verified) is bool
                and type(count) is int
                and after <= count <= after + ctx.max_rows
                and (verified or count > after)
                and receipt["source_sha256"] == self.plan["source_sha256"]
                and (not jobs or jobs[0]["file_id"] == file_id),
                "invalid migration window receipt",
            )
            if verified:
                stage = native._verified_stage(
                    db, self.plan, receipt, secret, pin.pin_stage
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
                db, self.plan, progress, secret, pin.pin_stage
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
            if progress.get("phase") == "cancelling":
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
                    db, self.plan, job, secret, pin.pin_stage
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
                pin_candidate=pin.pin_active,
                pin_reservation=pin.pin_rotation_reservation,
                resuming=ctx.retry,
            )
            if pending is not None and pending[1] is not None:
                require(
                    publish
                    and ctx.retry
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
            response = table.rekey_field(
                **{k: plan[k] for k in native._FIELDS["rotate"]},
                operator_secret=secret,
                stage_only=not publish,
                after_rows=None if seal else progress.get("rows", 0),
                verified_successor=claim,
                **_copy_limits(ctx),
            )
            ctx.check()
            count = response["rows_copied"]
            require(
                response["cancelled"] is False
                and response["complete"] is publish
                and type(count) is int
                and 0 <= count - progress.get("rows", 0) <= plan["max_rows"]
                and count < 2**64,
                "unexpected rotation outcome",
            )
            if publish:
                require(
                    response["file_id"] == progress["file_id"]
                    and count == progress["rows"],
                    "rotation receipt mismatch",
                )
                receipt = native._complete_rotation(
                    table,
                    plan,
                    progress,
                    secret,
                    pin.pin_cold_active,
                    pin.pin_predecessor,
                    response["file_id"],
                    count,
                )
                return Step(
                    dict(receipt, published_file_id=receipt["file_id"]),
                    evidence={
                        "file_id": receipt["file_id"],
                        "active_dependencies_sha256": receipt[
                            "active_dependencies_sha256"
                        ],
                    },
                )
            policy = table.policy()
            file_id = native._rotation_file(policy, plan)
            require(
                response["file_id"] == plan["expected_file_id"]
                and progress.get("file_id", file_id) == file_id
                and (pending is None or pending[0] == file_id),
                "rotation identity changed",
            )
            pin.pin_cold_active(policy["policy"]["table_id"], file_id)
            check()
            require(
                pin.active[1][2] <= ctx.max_bytes, "staged rotation exceeds byte limit"
            )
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

    def execute(self, ctx, progress):
        return self._step(ctx, progress)

    def verify(self, ctx, progress):
        return self._step(ctx, progress, seal=True)

    def publish(self, ctx, progress):
        return self._step(ctx, progress, seal=True, publish=True)

    def cancel(self, ctx, progress):
        if not progress:
            return super().cancel(ctx, progress)
        with self.opened(ctx, progress) as (db, secret, pin, check, _):
            table = db.protected_table(self.table)
            self.confirm_source(table, secret, progress)
            if "file_id" not in progress:
                candidate = native._unacknowledged_successor(table, self.plan)
                if candidate is None:
                    return super().cancel(ctx, progress)
                return Step(
                    dict(progress, file_id=candidate, phase="cancelling"), done=False
                )
            state = dict(progress, phase="cancelling")
            native._require_rotation_file(table, self.plan, state, secret, cancel=True)
            check()
            result = native._rotate(
                table,
                self.plan,
                state,
                secret,
                True,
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
        self._inspect(ctx, progress)
        return Step(progress)

    def verify(self, ctx, progress):
        recovered = self._inspect(ctx, progress)
        return Step(
            progress,
            evidence={"source": digest(recovered), "scope": self.plan["scope"]},
        )

    def publish(self, ctx, progress):
        # Both native paths verify the successor before committing. File
        # rewrap reopens the staged copy. Field rewrap unwraps the proposed
        # envelope and compares the recovered DEK before its atomic write.
        with self.opened(ctx, progress) as (db, secret, pin, check, _):
            table = db.protected_table(self.table)
            active, published, pending, _ = native._rewrap_observation(
                table, self.plan, secret
            )
            require(
                ctx.retry or not (published or pending), "unexpected in-flight rewrap"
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
            )
        return Step(
            dict(result, published_file_id=self.plan["expected_file_id"]),
            evidence={
                "active_dependencies_sha256": result["active_dependencies_sha256"]
            },
        )

    def retire(self, ctx, progress):
        with self.opened(ctx, progress) as (db, secret, pin, check, _):
            active, published, pending, _ = native._rewrap_observation(
                db.protected_table(self.table),
                self.plan,
                secret,
                pin.pin_cold_active,
                pin.pin_predecessor,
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
                pin_predecessor=pin.pin_predecessor,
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
            # The controller durably claims this exact predecessor before
            # calling retire. Only a retry may reconcile a missing file.
            result = native._historical(
                table,
                self.plan,
                dict(progress, phase="reclaiming" if ctx.retry else "verified"),
                secret,
                True,
                lambda _: check(),
                lambda _: check(),
                pin.pin_predecessor,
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
