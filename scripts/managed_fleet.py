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

"""Run one bounded managed-table step across a fenced roster of offline stores."""

import argparse
import fcntl
import os
import stat
from dataclasses import dataclass
from pathlib import Path

from managed_lifecycle import read_secret
from recovery.authority import digest_pinned, managed_inputs, pin_file, read_document
from recovery import lifecycle, managed, operation_control
from recovery.evidence import canonical_json_sha256
from recovery.generations import current_generations, recovery_generation


@dataclass
class Member:
    store: managed.StorePin
    plan: dict
    options: dict
    operator: Path
    mount: dict
    checkpoint: Path
    deadline: float | None = None

    def progress(self):
        lifecycle.check_deadline(self.deadline)
        initial = lifecycle._initial(
            self.plan,
            self.plan["operation"],
            self.store.identity,
            checkpoint=self.checkpoint,
        )
        return lifecycle._load(self.checkpoint, read_secret(self.operator), initial)

    def verify(self, expected, check_current, *, completed_fleet=False):
        lifecycle.check_deadline(self.deadline)
        try:
            receipt = recovery_generation(self.checkpoint)
        except FileNotFoundError as exc:
            raise ValueError("unexpected fleet member checkpoint") from exc
        observed = self.step(
            check_current=check_current,
            verify_phase=expected,
            completed_fleet=completed_fleet,
        )
        if observed["phase"] != expected or not current_generations([receipt]):
            raise ValueError("managed fleet verification failed")

    def step(
        self,
        *,
        reclaim=False,
        cancel=False,
        copy_file_id=None,
        check_current=None,
        before_reclaim=None,
        verify_phase=None,
        checkpoint_pin=None,
        completed_fleet=False,
    ):
        lifecycle.check_deadline(self.deadline)
        self.store.check()
        return lifecycle.advance_offline(
            self.store.directory,
            self.mount,
            self.options,
            self.plan,
            self.checkpoint,
            operator_secret=read_secret(self.operator),
            store=self.store.identity,
            store_pin=self.store,
            check_current=check_current or self.store.check,
            checkpoint_pin=checkpoint_pin,
            reclaim=reclaim,
            cancel=cancel,
            copy_file_id=copy_file_id,
            before_reclaim=before_reclaim,
            verify_phase=verify_phase,
            # A durable member can be ahead of an interrupted coordinator.
            # Keep its source through fleet verification for both field
            # rotation and file rewrap, even after local completion.
            require_cutover_source=not completed_fleet,
            deadline=self.deadline,
        )


def roster(path, state, observed, targets, *, deadline=None):
    # The coordinator retains every decoded plan, mount option and member
    # receipt at the same time. A shared file can therefore occupy memory
    # more than once, even though we hash its generation only once.
    remaining = operation_control.metadata_limit()

    def reserve_metadata(size):
        nonlocal remaining
        if remaining is not None:
            if size > remaining:
                raise ValueError("managed fleet metadata exceeds memory budget")
            remaining -= size

    def plan_document(source):
        pins = pin_file(source)
        reserve_metadata(pins[-1][1][2])
        observed.append(pins[0])
        targets.extend(pins[1:])
        return read_document(pins)

    spec = plan_document(path)
    if (
        not isinstance(spec, dict)
        or set(spec) != {"version", "members"}
        or type(spec["version"]) is not int
        or spec["version"] != 1
        or not isinstance(spec["members"], list)
        or not spec["members"]
    ):
        raise ValueError("invalid managed fleet plan")
    reserve_metadata(len(spec["members"]) * lifecycle.MAX_CHECKPOINT_BYTES)
    members = []
    identities = set()
    roots = set()
    ancestors = set()
    for index, row in enumerate(spec["members"]):
        lifecycle.check_deadline(deadline)
        fields = {"directory", "options", "operator_secret", "plan"}
        if (
            not isinstance(row, dict)
            or set(row)
            not in (fields, fields | {"directory_owner", "directory_keyring"})
            or any(not isinstance(v, str) or not v.strip() for v in row.values())
        ):
            raise ValueError("invalid managed fleet member")
        base = path.parent
        owner = row.get("directory_owner")
        plan_path = base / row["plan"]
        plan = plan_document(plan_path)
        kind = lifecycle._validate(plan)
        lifecycle.check_plan_limits(plan, operation_control.current())
        store = managed.StorePin(
            base / row["directory"],
            owner,
            migration=kind == "migrate",
            occupied=identities,
        )
        directory = store.directory
        if directory in ancestors or roots.intersection(directory.parents):
            raise ValueError("duplicate or nested managed store")
        roots.add(directory)
        ancestors.update(directory.parents)
        if state.is_relative_to(directory) or directory.is_relative_to(state):
            raise ValueError("keep fleet state separate from stores")
        if kind == "migrate" and not Path(plan["source"]).is_absolute():
            raise ValueError("fleet migration requires absolute source paths")
        if members and (plan["table"], kind) != (
            members[0].plan["table"],
            members[0].plan["operation"],
        ):
            raise ValueError("mixed managed fleet operations")
        if kind == "rewrap" and members and plan["scope"] != members[0].plan["scope"]:
            raise ValueError("mixed fleet rewrap scopes")
        options, operator, inputs = managed_inputs(
            dict(
                options=base / row["options"],
                operator_secret=base / row["operator_secret"],
            ),
            resolved_targets=targets,
            reserve_metadata=reserve_metadata,
        )
        read_secret(operator)
        observed.extend(inputs)
        mount = {}
        if owner:
            keyring = base / row["directory_keyring"]
            pins = pin_file(keyring)
            observed.append(pins[0])
            targets.extend(pins[1:])
            mount = dict(directory_owner=owner, directory_keyring=keyring)
        members.append(
            Member(
                store,
                plan,
                options,
                operator,
                mount,
                state / "members" / f"{index}.json",
                deadline=deadline,
            )
        )
    return members


def _check_pending(progress, member, receipt=None):
    # A lost response can leave the member ahead of the last published
    # cursor. It cannot undo acknowledged rows or change the successor.
    if receipt is None:
        receipt = member.progress()
    if member.plan["operation"] == "migrate":
        if progress.get("pending_copying") is True:
            # A lost member receipt can lead the coordinator by one page,
            # including the exact stage or its cancellation.
            valid = (
                receipt["phase"] in ("copying", "staged", "cancelling", "cancelled")
                and receipt.get("rows", 0) >= progress["pending_rows"]
            )
        else:
            valid = (
                receipt["phase"] in ("staged", "complete")
                and receipt["staged_file_sha256"] == progress["pending_file_sha256"]
                and receipt["rows"] == progress["pending_rows"]
            )
        valid = valid and all(
            receipt[field] == progress["pending_" + field]
            for field in ("table_id", "stage_id", "file_id")
        )
    else:
        valid = (
            receipt.get("rows", 0) >= progress["pending_rows"]
            and receipt.get("file_id", receipt.get("cancelled_version"))
            == progress["pending_file_id"]
        )
    if not valid:
        raise ValueError("in-progress member checkpoint regressed")
    return receipt


def _member_progress(receipt):
    # An active member can be ahead of the coordinator. Include every
    # validated progress field in the approval, including the reserved
    # rewrap version and presence. The enclosing preview binds identity.
    if receipt is None:
        return None
    identity = {
        "version",
        "operation",
        "store",
        "plan_sha256",
        "fleet_sha256",
        "checkpoint_location_sha256",
    }
    return {key: value for key, value in receipt.items() if key not in identity}


def _confirmed_digest(receipts, count):
    # The signed coordinator stays constant size. Retirement advances only
    # the phase of a verified receipt, preserving the approved dependencies.
    return canonical_json_sha256(
        [
            dict(receipt, phase="verified")
            if receipt["operation"] == "retire"
            else receipt
            for receipt in receipts[:count]
        ]
    )


def _admit_members(members, progress, *, cancel):
    """Authenticate the whole checkpoint cut before opening any store."""
    phase = progress["phase"]
    cursor = progress["cursor"]
    retiring = members[0].plan["operation"] == "retire"
    # Pin all receipts before reading the first one. Opening the earlier
    # stores for cold verification can take minutes.
    fleet = progress["plan_sha256"]
    pins = [
        lifecycle.CheckpointPin(member.checkpoint, fleet_sha256=fleet)
        for member in members
    ]
    receipts = [None] * len(members)
    for index, (member, pin) in enumerate(zip(members, pins, strict=True)):
        present = pin.generation is not None
        if phase in {"planned", "running"}:
            if index > cursor:
                if present:
                    if cancel:
                        raise ValueError("unexpected cancelled fleet member")
                    raise ValueError("unexpected future fleet member checkpoint")
                continue
            if index == cursor:
                if progress.get("pending"):
                    if not present:
                        raise ValueError("missing in-progress member checkpoint")
                    receipts[index] = _check_pending(progress, member)
                elif present:
                    # The active member alone can be ahead after a lost reply.
                    # Reclaim cannot have begun before fleet verification.
                    receipt = receipts[index] = member.progress()
                    if retiring and receipt["phase"] not in {"planned", "verified"}:
                        raise ValueError("unexpected fleet member checkpoint")
                continue
            if not present and not cancel:
                raise ValueError("missing published fleet member checkpoint")
            expected = "verified" if retiring else "complete"
        elif retiring and phase in {"cancelling", "cancelled"}:
            expected = "cancelled" if index < cursor else "verified"
        elif phase == "cancelled":
            if index >= cursor + int(progress["cancelled_member"]):
                if present:
                    raise ValueError("unexpected cancelled fleet member")
                continue
            expected = "complete" if index < cursor else "cancelled"
        elif retiring and (phase == "verifying" or index >= cursor):
            expected = "verified"
        else:
            expected = "complete"
        if not present:
            raise ValueError("unexpected fleet member checkpoint")
        receipts[index] = member.progress()
        actual = receipts[index]["phase"]
        if phase == "cancelling" and index == cursor and actual == "cancelled":
            # The active member may be one receipt ahead after a lost reply.
            continue
        if (
            phase == "reclaiming"
            and index == cursor
            and actual in {"reclaiming", "complete"}
        ):
            continue
        if actual != expected:
            raise ValueError("published fleet member checkpoint regressed")
    confirmed = lifecycle.confirmed_members(progress, len(members))
    if confirmed and progress["receipts_sha256"] != _confirmed_digest(
        receipts, confirmed
    ):
        raise ValueError("published fleet member receipts changed")
    # A lost reply can leave the current member ahead of the confirmed
    # digest. Check its coordinator before opening even the preceding voter.
    if any(
        receipt is not None and receipt.get("fleet_sha256") != fleet
        for receipt in receipts
    ):
        raise ValueError("lifecycle receipts require their original fleet")
    return pins, receipts


def run(argv=None, *, before_reclaim=None, encoded=False):
    """Advance a fenced offline fleet or verify its saved progress.

    Operators can require a live quorum or lease check by supplying
    before_reclaim from the first invocation. It must return True on each
    approval, or raise to stop. A gated fleet cannot resume without the hook.
    """
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--plan", type=Path, required=True)
    parser.add_argument("--state-dir", type=Path, required=True)
    parser.add_argument("--operator-secret-file", type=Path, required=True)
    precondition = parser.add_mutually_exclusive_group()
    precondition.add_argument("--dry-run", action="store_true")
    precondition.add_argument(
        "--expect-progress",
        type=Path,
        metavar="FILE",
        help="require progress saved from --dry-run with the same action flags",
    )
    parser.add_argument(
        "--expect-plan-sha256", help="approved plan_sha256 from --dry-run"
    )
    actions = parser.add_mutually_exclusive_group()
    actions.add_argument("--reclaim", action="store_true")
    actions.add_argument(
        "--cancel",
        action="store_true",
        help=(
            "stop after verifying the published prefix. For a resumed migration, "
            "omit --copy-file-id only between members when the next has no receipt. "
            "For verified retirement, review --dry-run --cancel, then repeat "
            "--cancel until cancelled. Any reclaim intent blocks this action. "
            "All retained generations stay required"
        ),
    )
    parser.add_argument(
        "--copy-file-id",
        help="use the current member's file_id from pending-migrations with --cancel for an interrupted copy",
    )
    actions.add_argument(
        "--verify-phase",
        choices=("complete", "verified", "cancelled"),
        help="cold-check existing receipts at this fleet phase without advancing any member",
    )
    lifecycle.add_timeout_argument(parser)
    operation_control.add_limits(parser)
    args = parser.parse_args(argv)
    if args.verify_phase and args.dry_run:
        parser.error(
            "--verify-phase opens stores and cannot be combined with --dry-run"
        )
    with operation_control.offline(
        args, deadline=lifecycle.operation_deadline(args)
    ) as budget:
        report = _run(args, budget, before_reclaim)
        return operation_control.encode_report(report) if encoded else report


def _run(args, budget, before_reclaim):
    deadline = budget.deadline
    state = args.state_dir.resolve(strict=True)
    control = state / "fleet.json"
    operator_pins = pin_file(args.operator_secret_file)
    observed = [operator_pins[0]]
    secret = read_secret(args.operator_secret_file)
    # Resolve members relative to the plan and monitor the path the
    # operator supplied if it points through a mount.
    plan_pins = pin_file(args.plan)
    targets = [*operator_pins[1:], *plan_pins]
    members = roster(plan_pins[-1][0], state, observed, targets, deadline=deadline)
    kind = members[0].plan["operation"]
    if before_reclaim is not None and (
        kind != "retire" or not callable(before_reclaim)
    ):
        raise ValueError("expected a retirement approval callback")
    # Only a pinned, absent member in an existing fleet can be skipped. An
    # interrupted native import still needs the exact reservation to cancel.
    stop_between_migrations = (
        kind == "migrate" and args.cancel and args.copy_file_id is None
    )
    if not stop_between_migrations:
        lifecycle.require_copy_action(members[0].plan, args.cancel, args.copy_file_id)
    if (args.reclaim and kind != "retire") or (
        args.cancel and not lifecycle.can_cancel(members[0].plan)
    ):
        raise ValueError("invalid fleet action")
    if args.verify_phase:
        lifecycle._require_verifiable_phase(kind, args.verify_phase)
    # Pin both the independent store identities and every authority file.
    # The authenticated control record stays constant size as the roster grows.
    inputs = {}
    for path, generation in observed:
        name = str(path.absolute())
        if name not in inputs:
            pins = pin_file(path)
            if pins[0][1] != generation:
                raise ValueError("fleet authority changed during rollout")
            inputs[name] = digest_pinned(pins, deadline=deadline)
    observed = list(dict.fromkeys([*observed, *targets]))

    # Approval is per invocation. A new page needs a new preview, while
    # the plan digest in the durable coordinator record remains unchanged.
    if args.expect_progress is not None:
        pins = pin_file(args.expect_progress)
        observed.extend(pins)
        approved_progress = read_document(pins)

    def check():
        lifecycle.check_deadline(deadline)
        if not current_generations(observed):
            raise ValueError("fleet authority changed during rollout")
        occupied = set()
        cold_bytes = 0
        for member in members:
            lifecycle.check_deadline(deadline)
            member.store.check(occupied)
            cold_bytes += lifecycle.managed_cold_bytes(member.store, member.plan) or 0
        if cold_bytes > budget.max_bytes and not args.cancel:
            raise ValueError("managed fleet exceeds byte limit")
        if not state_mounts.isdisjoint(occupied):
            raise ValueError("keep fleet state separate from stores")
        lifecycle.check_fleet_directory(state, state_info)
        if not os.path.samestat(args.state_dir.stat(), state_info):
            raise ValueError("fleet state directory changed during rollout")
        lifecycle.check_deadline(deadline)

    fd = os.open(state, os.O_DIRECTORY | os.O_RDONLY | os.O_NOFOLLOW)
    try:
        state_info = os.fstat(fd)
        state_mounts = {(state_info.st_dev, state_info.st_ino)}
        if state_info.st_uid != os.geteuid() or state_info.st_mode & 0o077:
            raise ValueError("expected private fleet state directory")
        fcntl.flock(fd, fcntl.LOCK_EX | fcntl.LOCK_NB)
        check()
        # Copies of the same plan and valid receipts in another directory
        # have an independent lock. They must not resume this coordinator.
        binding_inputs = {
            "coordinator": [state_info.st_dev, state_info.st_ino],
            "stores": [member.store.identity for member in members],
            "inputs": inputs,
        }
        if before_reclaim is not None:
            # Pin the requirement, never the last answer or the time budget.
            # An ordinary offline CLI retry cannot drop a live approval gate.
            binding_inputs["require_reclaim_approval"] = True
        binding = canonical_json_sha256(binding_inputs)
        if args.expect_plan_sha256 is not None and binding != args.expect_plan_sha256:
            raise ValueError("fleet inputs differ from approved plan")
        initial = dict(
            version=1, operation="fleet", plan_sha256=binding, phase="planned", cursor=0
        )
        checkpoint = lifecycle.LockedCheckpoint(
            control,
            fd,
            secret,
            initial,
            dry_run=args.dry_run,
            fleet=(kind, len(members)),
        )
        progress = checkpoint.state
        if (
            kind == "retire"
            and args.cancel
            and progress["phase"] not in {"verified", "cancelling", "cancelled"}
        ):
            raise ValueError(
                "fleet retirement cancellation requires verification before any reclaim intent"
            )
        if progress["phase"] == "cancelling" and not args.cancel:
            raise ValueError("explicit fleet cancellation required to resume")
        if args.reclaim and progress["phase"] == "cancelled":
            raise ValueError("cannot reclaim a cancelled fleet retirement")
        resuming = checkpoint.generation is not None
        if not resuming:
            if stop_between_migrations:
                raise ValueError("migration cancellation requires an existing fleet")
            lifecycle.require_copy_intent(None, args.copy_file_id)
        if args.verify_phase and (
            not resuming or progress["phase"] != args.verify_phase
        ):
            raise ValueError("unexpected fleet checkpoint phase")

        deferred_source = None

        def preview(receipts):
            return dict(
                lifecycle.action_preview(
                    progress,
                    cancel=args.cancel,
                    reclaim=args.reclaim,
                    copy_file_id=args.copy_file_id,
                ),
                kind=kind,
                count=len(members),
                table=members[0].plan["table"],
                targets=[
                    dict(
                        store=canonical_json_sha256(m.store.identity),
                        plan_sha256=canonical_json_sha256(m.plan),
                        checkpoint=str(m.checkpoint.relative_to(state)),
                        **(
                            {"requires_native_stage_check": True}
                            if m is deferred_source
                            else {}
                        ),
                        progress=_member_progress(receipt),
                    )
                    for m, receipt in zip(members, receipts, strict=True)
                ],
            )

        def check_initial():
            check()
            checkpoint.check_initial_staging()
            lifecycle.check_deadline(deadline)

        if not resuming:
            check_initial()

        def check_sources(remaining, *, retry=None):
            nonlocal deferred_source
            total = 0
            for member in remaining:
                try:
                    pins = pin_file(Path(member.plan["source"]))
                except FileNotFoundError:
                    if member is not retry:
                        raise
                    # Native staging may have committed before the member's
                    # staged receipt was saved. A planned retry can only run
                    # stage_only. Without the source it must authenticate a
                    # verified native reservation before it can advance.
                    deferred_source = member
                    continue
                observed.extend(pins)
                lifecycle.check_source_size(pins, budget)
                total += pins[-1][1][2]
                if total > budget.max_bytes:
                    raise ValueError("fleet migration sources exceed byte limit")
                digest = digest_pinned(pins, deadline=deadline)
                if digest != member.plan["source_sha256"]:
                    raise ValueError("fleet migration source changed")
            check()

        if kind == "migrate" and not resuming:
            check_sources(members)
        if args.reclaim and progress["phase"] not in {
            "verified",
            "reclaiming",
            "confirming",
            "complete",
        }:
            raise ValueError("verify all fleet members before reclaim")
        child = state / "members"
        if (
            args.expect_progress is not None
            and progress["phase"] == "planned"
            and not child.exists()
        ):
            # Reject a stale approval before creating any coordinator state.
            lifecycle.require_expected_progress(
                preview([None] * len(members)), approved_progress
            )
        if not args.dry_run and not resuming:
            checkpoint.save(progress, before_publish=check_initial)
        if not child.exists() and progress["phase"] == "planned" and not args.dry_run:
            lifecycle.check_deadline(deadline)
            child.mkdir(mode=0o700)
            os.fsync(fd)
        info = None
        try:
            info = child.lstat()
        except FileNotFoundError:
            if not args.dry_run or progress["phase"] != "planned":
                raise ValueError("missing fleet checkpoint directory") from None
        if info is not None and (
            not stat.S_ISDIR(info.st_mode)
            or info.st_uid != os.geteuid()
            or info.st_mode & 0o077
        ):
            raise ValueError("invalid fleet checkpoint directory")
        if info is not None:
            # The members directory can be a separate bind mount. Exclude
            # it from every store, including newly created migration roots.
            member_mount = (info.st_dev, info.st_ino)
            if member_mount in state_mounts:
                raise ValueError("aliased fleet checkpoint directories")
            state_mounts.add(member_mount)
            check()

        cursor = progress["cursor"]
        phase = progress["phase"]
        with lifecycle.admit_checkpoint_set(child, info, dry_run=args.dry_run):
            peers, receipts = _admit_members(members, progress, cancel=args.cancel)
        current = receipts[cursor] if cursor < len(members) else None
        if stop_between_migrations and current is not None:
            raise ValueError("cannot skip a migration member with a checkpoint")
        lifecycle.require_copy_intent(current, args.copy_file_id)
        if (
            kind == "migrate"
            and resuming
            and phase in {"planned", "running"}
            and not args.cancel
            and (current is None or current["phase"] not in ("cancelling", "cancelled"))
        ):
            # A preview validates the unprocessed suffix. Once running, pin
            # just the export needed for this step before reopening the prefix.
            # Writing a planned receipt for an unavailable export would block
            # cancellation between members without a native copy to discard.
            # Staged copies and cancellation never need the plaintext again.
            staged = current is not None and current["phase"] in {"staged", "complete"}
            retry = current is not None and current["phase"] in ("planned", "copying")
            stop = None if phase == "planned" or args.dry_run else cursor + 1
            check_sources(
                members[cursor + int(staged) : stop],
                retry=members[cursor] if retry else None,
            )
        # Only a successful locked publication may advance the active pin.
        active = peers[cursor] if cursor < len(members) else None

        def check_inputs():
            if deferred_source is not None:
                try:
                    Path(deferred_source.plan["source"]).stat()
                except FileNotFoundError:
                    pass
                else:
                    raise ValueError("fleet migration source reappeared")
            if info is None:
                if child.exists() or child.is_symlink():
                    raise ValueError("fleet member directory changed")
            else:
                lifecycle.check_fleet_directory(child, info, member=True)
            check()
            for peer in peers:
                peer.check()
            lifecycle.check_deadline(deadline)

        def check_roster():
            checkpoint.check()
            check_inputs()
            checkpoint.check()
            lifecycle.check_deadline(deadline)

        check_roster()

        if phase == "reclaiming" and not args.reclaim:
            raise ValueError("explicit fleet reclaim required to resume")
        if args.cancel and cursor == len(members) and phase != "cancelled":
            raise ValueError("cannot cancel published fleet")
        if phase in {"planned", "running"} and receipts[cursor] is not None:
            lifecycle._require_resume_action(
                receipts[cursor], args.cancel, args.reclaim, active
            )

        if args.dry_run:
            return preview(receipts)
        if args.expect_progress is not None:
            # A lost reply may advance a member ahead of fleet.json.
            lifecycle.require_expected_progress(preview(receipts), approved_progress)
            check_roster()

        # Explicit verification and lost-reply retries use the same cold
        # reopen path. Loading the coordinator above also syncs its parent
        # in case an interrupted rename was visible but not yet durable.
        if phase in {"complete", "cancelled"} or (
            phase == "verified" and not (args.reclaim or args.cancel)
        ):
            # Admission checked the member phases and pinned absent
            # receipts for any untouched suffix of a cancelled roster.
            # Verification never enters the coordinator's mutation paths.
            verified = 0
            for member, receipt in zip(members, receipts, strict=True):
                if receipt is not None:
                    member.verify(receipt["phase"], check_roster, completed_fleet=True)
                    verified += 1
            check_roster()
            if args.verify_phase:
                return dict(preview(receipts), verified_members=verified)
            result = dict(progress, count=len(members), kind=kind)
            if phase != "cancelled":
                result["step"] = None
            return result

        if active is not None:
            # Freeze the approved member and action before opening any peer.
            # Publishing a page may move the live generation for close checks,
            # but never grants approval for a second page or another action.
            member = members[cursor]
            active.admit(
                lifecycle._initial(
                    member.plan,
                    kind,
                    member.store.identity,
                    checkpoint=member.checkpoint,
                ),
                read_secret(member.operator),
                None,
                args.cancel,
                args.reclaim,
                args.copy_file_id,
            )
            check_roster()

        def publish(phase, cursor, step=None):
            check_roster()
            if step is not None:
                # Every acknowledged page must be recoverable from the member
                # file, including a staged migration or a partial rotation.
                # Read the member that ran, even when the new cursor moved on.
                index = progress["cursor"]
                receipt = members[index].progress()
                check_roster()
                if canonical_json_sha256(receipt) != canonical_json_sha256(step):
                    raise ValueError("fleet member publication differs from receipt")
                if receipt.get("fleet_sha256") != progress["plan_sha256"]:
                    raise ValueError("lifecycle receipts require their original fleet")
                if progress.get("pending"):
                    _check_pending(progress, members[index], receipt)
                if progress["phase"] in {"verified", "reclaiming", "cancelling"}:
                    # Retirement advances a previously confirmed receipt. The same
                    # prefix digest must still be usable after a lost reply.
                    target = "cancelled" if args.cancel else "complete"
                    if receipt != dict(receipts[index], phase=target):
                        action = "cancellation" if args.cancel else "reclaim"
                        raise ValueError(
                            f"fleet {action} changed verified dependencies"
                        )
                receipts[index] = receipt
                step = receipt
            pending = bool(step and step["phase"] in {"copying", "staged"})
            updated = dict(initial, phase=phase, cursor=cursor, pending=pending)
            if pending:
                updated["pending_rows"] = step["rows"]
                updated["pending_file_id"] = step["file_id"]
                if kind == "migrate":
                    if step["phase"] == "copying":
                        updated["pending_copying"] = True
                    else:
                        updated["pending_file_sha256"] = step["staged_file_sha256"]
                    updated["pending_table_id"] = step["table_id"]
                    updated["pending_stage_id"] = step["stage_id"]
            if phase == "cancelled" and kind != "retire":
                updated["cancelled_member"] = step is not None
            confirmed = lifecycle.confirmed_members(updated, len(members))
            if confirmed > lifecycle.confirmed_members(progress, len(members)):
                # Only one terminal receipt can extend the confirmed prefix.
                if step is None or confirmed != progress["cursor"] + 1:
                    raise ValueError("missing fleet member publication")
                updated["receipts_sha256"] = _confirmed_digest(receipts, confirmed)
            elif confirmed:
                updated["receipts_sha256"] = progress["receipts_sha256"]
            saved = checkpoint.save(updated, before_publish=check_inputs)
            check_roster()
            return dict(saved, count=len(members), kind=kind, step=step)

        def verify_published_prefix():
            # Admission already pinned the absence of future receipts.
            for member in members[:cursor]:
                member.verify("complete", check_roster)
            check_roster()

        if args.cancel and kind != "retire":
            verify_published_prefix()
            target = members[cursor]
            if active.generation is None:
                # Reacquire the member lock after the blocking cold opens.
                # Recheck the entire pinned cut under it and keep publishers
                # excluded until the terminal coordinator receipt is durable.
                with lifecycle.admit_checkpoint_set(child, info, dry_run=False):
                    return publish("cancelled", cursor)
            receipt = target.step(
                cancel=True,
                copy_file_id=args.copy_file_id,
                check_current=check_roster,
                checkpoint_pin=active,
            )
            if receipt["phase"] != "cancelled":
                raise ValueError("cannot cancel published member")
            return publish("cancelled", cursor, receipt)
        if phase in {"planned", "running"}:
            terminal = "verified" if kind == "retire" else "complete"
            # Reopen the previous member before admitting its successor,
            # without rechecking it for every page of a long copy.
            if cursor and not progress.get("pending"):
                members[cursor - 1].verify(terminal, check_roster)
                check_roster()
            if (
                kind == "migrate"
                and current is not None
                and current["phase"] in ("copying", "staged")
                and (
                    not progress.get("pending")
                    or progress.get("pending_copying") is True
                    and (
                        current["rows"] > progress["pending_rows"]
                        or current["phase"] == "staged"
                    )
                )
            ):
                # A member can commit the next page or seal its final
                # stage before the coordinator receives the reply. Credit
                # only that authenticated change before another writer.
                with lifecycle.admit_checkpoint_set(child, info, dry_run=False):
                    return publish("running", cursor, current)
            retained = sum(
                lifecycle.managed_cold_bytes(peer.store, peer.plan) or 0
                for peer in members[:cursor]
            )
            with budget.after_reserving(retained):
                receipt = members[cursor].step(
                    check_current=check_roster, checkpoint_pin=active
                )
            if receipt["phase"] == "cancelled":
                verify_published_prefix()
                return publish("cancelled", cursor, receipt)
            if receipt["phase"] == terminal:
                cursor += 1
            return publish(
                "verifying" if cursor == len(members) else "running", cursor, receipt
            )

        # Cold reopen every store before clearance and before each removal.
        # A lost reply can leave just the current member in reclaiming or complete.
        for index, member in enumerate(members):
            if phase == "cancelling":
                if index != cursor:
                    member.verify(receipts[index]["phase"], check_roster)
                continue
            expected = "complete"
            if kind == "retire" and (phase == "verifying" or index >= cursor):
                expected = "verified"
            if (
                phase == "reclaiming"
                and index == cursor
                and receipts[index]["phase"] in {"reclaiming", "complete"}
            ):
                continue
            member.verify(expected, check_roster)
        if kind != "retire" or phase == "confirming":
            return publish("complete", len(members))
        if args.cancel:
            # Seal the cancellation decision before touching any member.
            # Preserve the full verified roster digest while retiring each
            # member's approval to reclaim, one signed receipt at a time.
            if phase == "verified":
                with lifecycle.admit_checkpoint_set(child, info, dry_run=False):
                    checkpoint.save(
                        dict(progress, phase="cancelling"), before_publish=check_inputs
                    )
            check_roster()
            receipt = members[cursor].step(
                cancel=True, check_current=check_roster, checkpoint_pin=active
            )
            cursor += 1
            with lifecycle.admit_checkpoint_set(child, info, dry_run=False):
                return publish(
                    "cancelled" if cursor == len(members) else "cancelling",
                    cursor,
                    receipt,
                )
        if not args.reclaim:
            return publish("verified", 0)
        check_roster()
        reclaiming = dict(progress, phase="reclaiming")
        if phase == "verified":
            checkpoint.save(reclaiming, before_publish=check_inputs)
        # The fleet and member intent renames both precede removal. Recheck
        # all other receipts after those syncs, immediately before reclaim.
        intent = recovery_generation(control)

        def confirm_intent():
            check_roster()
            if (
                not current_generations([intent])
                or lifecycle._load(control, secret, initial) != reclaiming
            ):
                raise ValueError("fleet reclaim intent changed")
            lifecycle.check_deadline(deadline)

        def admit_removal():
            confirm_intent()
            if before_reclaim is not None:
                approved = before_reclaim()
                # A live quorum sample may block. Do not carry its result
                # across a changed roster or expired invocation.
                confirm_intent()
                if approved is not True:
                    raise ValueError("fleet reclaim approval denied")

        confirm_intent()
        receipt = members[cursor].step(
            reclaim=True,
            check_current=check_roster,
            before_reclaim=admit_removal,
            checkpoint_pin=active,
        )
        confirm_intent()
        if receipt["phase"] != "complete":
            raise ValueError("fleet reclaim did not complete")
        cursor += 1
        return publish(
            "confirming" if cursor == len(members) else "reclaiming", cursor, receipt
        )
    finally:
        os.close(fd)


if __name__ == "__main__":
    print(run(encoded=True))
