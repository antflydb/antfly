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
import hashlib
import json
import os
import stat
from dataclasses import dataclass
from pathlib import Path

from managed_lifecycle import read_secret
from recovery.authority import managed_inputs, open_pinned, pin_file, read_document
from recovery import lifecycle, managed
from recovery.evidence import canonical_json_sha256
from recovery.generations import current_generations, recovery_generation


@dataclass
class Member:
    directory: Path
    identity: dict
    plan: dict
    options: dict
    operator: Path
    mount: dict
    checkpoint: Path

    def check(self, occupied=None):
        if (
            managed.store_identity(
                self.directory,
                self.mount.get("directory_owner"),
                migration=self.plan["operation"] == "migrate",
                occupied=occupied,
            )
            != self.identity
        ):
            raise ValueError("managed store changed during rollout")

    def progress(self):
        initial = lifecycle._initial(self.plan, self.plan["operation"], self.identity)
        return lifecycle._load(self.checkpoint, read_secret(self.operator), initial)

    def verify(self, expected, check_current):
        try:
            receipt = recovery_generation(self.checkpoint)
        except FileNotFoundError as exc:
            raise ValueError("unexpected fleet member checkpoint") from exc
        if self.step(check_current=check_current, verify_phase=expected)[
            "phase"
        ] != expected or not current_generations([receipt]):
            raise ValueError("managed fleet verification failed")

    def step(
        self,
        *,
        reclaim=False,
        cancel=False,
        check_current=None,
        before_reclaim=None,
        verify_phase=None,
        checkpoint_pin=None,
    ):
        self.check()
        return lifecycle.advance_offline(
            self.directory,
            self.mount,
            self.options,
            self.plan,
            self.checkpoint,
            operator_secret=read_secret(self.operator),
            store=self.identity,
            check_current=check_current or self.check,
            checkpoint_pin=checkpoint_pin,
            reclaim=reclaim,
            cancel=cancel,
            before_reclaim=before_reclaim,
            verify_phase=verify_phase,
        )


def roster(path, state, observed, targets):
    def plan_document(source):
        pins = pin_file(source)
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
    members = []
    identities = set()
    roots = set()
    ancestors = set()
    for index, row in enumerate(spec["members"]):
        fields = {"directory", "options", "operator_secret", "plan"}
        if (
            not isinstance(row, dict)
            or set(row)
            not in (fields, fields | {"directory_owner", "directory_keyring"})
            or any(not isinstance(v, str) or not v.strip() for v in row.values())
        ):
            raise ValueError("invalid managed fleet member")
        base = path.parent
        directory = (base / row["directory"]).resolve(strict=True)
        owner = row.get("directory_owner")
        plan_path = base / row["plan"]
        plan = plan_document(plan_path)
        kind = lifecycle._validate(plan)
        identity = managed.store_identity(
            directory, owner, migration=kind == "migrate", occupied=identities
        )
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
        options, operator, inputs = managed_inputs(
            dict(
                options=base / row["options"],
                operator_secret=base / row["operator_secret"],
            ),
            resolved_targets=targets,
        )
        read_secret(operator)
        observed.extend(inputs)
        mount = {}
        if owner:
            keyring = base / row["directory_keyring"]
            observed.append(recovery_generation(keyring))
            mount = dict(directory_owner=owner, directory_keyring=keyring)
        members.append(
            Member(
                directory,
                identity,
                plan,
                options,
                operator,
                mount,
                state / "members" / f"{index}.json",
            )
        )
    return members


def _validate_progress(progress, initial, kind, count):
    """Validate the authenticated cursor before any indexing or native work."""
    if progress == initial and type(progress.get("cursor")) is int:
        return
    phase = progress.get("phase")
    cursor = progress.get("cursor")
    pending = progress.get("pending")
    if type(cursor) is not int or not 0 <= cursor <= count or type(pending) is not bool:
        raise ValueError("invalid fleet checkpoint cursor")
    fields = set(initial) | {"pending"}
    if pending:
        fields.add("pending_rows")
        rows = progress.get("pending_rows")
        if (
            phase != "running"
            or kind not in ("migrate", "rotate")
            or type(rows) is not int
            or not int(kind == "rotate") <= rows < 2**64
        ):
            raise ValueError("invalid pending fleet checkpoint")
        if kind == "migrate":
            fields.add("pending_file_id")
            lifecycle._hex(progress.get("pending_file_id"), 32)
    if phase == "cancelled":
        fields.add("cancelled_member")
        valid = (
            kind == "rotate"
            and cursor < count
            and type(progress.get("cancelled_member")) is bool
        )
    elif phase == "running":
        valid = cursor < count and (cursor > 0 or pending)
    elif phase in ("verifying", "complete"):
        valid = cursor == count
    elif phase == "verified":
        valid = kind == "retire" and cursor == 0
    elif phase == "reclaiming":
        valid = kind == "retire" and cursor < count
    elif phase == "confirming":
        valid = kind == "retire" and cursor == count
    else:
        valid = False
    if not valid or set(progress) != fields:
        raise ValueError("invalid fleet checkpoint phase")


def _check_pending(progress, member):
    # A lost response can leave the member ahead of the last published
    # cursor. It cannot undo acknowledged rows or change a staged file.
    receipt = member.progress()
    if member.plan["operation"] == "migrate":
        valid = (
            receipt["phase"] in ("staged", "complete")
            and receipt["file_id"] == progress["pending_file_id"]
            and receipt["rows"] == progress["pending_rows"]
        )
    else:
        valid = receipt.get("rows", 0) >= progress["pending_rows"]
    if not valid:
        raise ValueError("in-progress member checkpoint regressed")
    return receipt


def _admit_members(members, progress, *, cancel):
    """Authenticate the whole checkpoint cut before opening any store."""
    phase = progress["phase"]
    cursor = progress["cursor"]
    retiring = members[0].plan["operation"] == "retire"
    # Pin all receipts before reading the first one. Opening the earlier
    # stores for cold verification can take minutes.
    pins = [lifecycle.CheckpointPin(member.checkpoint) for member in members]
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
        if (
            phase == "reclaiming"
            and index == cursor
            and actual in {"reclaiming", "complete"}
        ):
            continue
        if actual != expected:
            raise ValueError("published fleet member checkpoint regressed")
    return pins, receipts


def run(argv=None):
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--plan", type=Path, required=True)
    parser.add_argument("--state-dir", type=Path, required=True)
    parser.add_argument("--operator-secret-file", type=Path, required=True)
    parser.add_argument("--dry-run", action="store_true")
    parser.add_argument(
        "--expect-plan-sha256", help="approved plan_sha256 from --dry-run"
    )
    actions = parser.add_mutually_exclusive_group()
    actions.add_argument("--reclaim", action="store_true")
    actions.add_argument("--cancel", action="store_true")
    args = parser.parse_args(argv)
    state = args.state_dir.resolve(strict=True)
    control = state / "fleet.json"
    observed = [recovery_generation(args.operator_secret_file)]
    secret = read_secret(args.operator_secret_file)
    targets = []
    members = roster(args.plan.resolve(strict=True), state, observed, targets)
    kind = members[0].plan["operation"]
    if (args.reclaim and kind != "retire") or (args.cancel and kind != "rotate"):
        raise ValueError("invalid fleet action")
    # Pin both the independent store identities and every authority file.
    # The authenticated control record stays constant size as the roster grows.
    inputs = {}
    for path, generation in observed:
        name = str(path.absolute())
        if name not in inputs:
            pins = pin_file(path)
            if pins[0][1] != generation:
                raise ValueError("fleet authority changed during rollout")
            with open_pinned(pins) as (source, _):
                inputs[name] = hashlib.file_digest(source, "sha256").hexdigest()
    observed = list(dict.fromkeys([*observed, *targets]))
    binding = canonical_json_sha256(
        {"stores": [member.identity for member in members], "inputs": inputs}
    )

    if args.expect_plan_sha256 is not None and binding != args.expect_plan_sha256:
        raise ValueError("fleet inputs differ from approved plan")

    def check():
        if not current_generations(observed):
            raise ValueError("fleet authority changed during rollout")
        occupied = set()
        for member in members:
            member.check(occupied)
        if state_identity in occupied:
            raise ValueError("keep fleet state separate from stores")

    fd = os.open(state, os.O_DIRECTORY | os.O_RDONLY | os.O_NOFOLLOW)
    try:
        info = os.fstat(fd)
        state_identity = (info.st_dev, info.st_ino)
        if info.st_uid != os.geteuid() or info.st_mode & 0o077:
            raise ValueError("expected private fleet state directory")
        fcntl.flock(fd, fcntl.LOCK_EX | fcntl.LOCK_NB)
        check()
        initial = dict(
            version=1, operation="fleet", plan_sha256=binding, phase="planned", cursor=0
        )
        checkpoint = lifecycle.LockedCheckpoint(
            control, fd, secret, initial, dry_run=args.dry_run
        )
        progress = checkpoint.state
        _validate_progress(progress, initial, kind, len(members))

        def check_initial():
            check()
            checkpoint.check_initial_staging()

        if progress is initial:
            check_initial()

        def check_sources(remaining):
            # Validate the whole roster before the first intent. A lost
            # coordinator reply can leave member zero durably staged while
            # the fleet still says planned. Only its authenticated receipt
            # permits skipping that source on resume.
            for member in remaining:
                pins = pin_file(Path(member.plan["source"]))
                observed.extend(pins)
                with open_pinned(pins) as (stream, _):
                    digest = hashlib.file_digest(stream, "sha256").hexdigest()
                if digest != member.plan["source_sha256"]:
                    raise ValueError("fleet migration source changed")
            check()

        if kind == "migrate" and progress is initial:
            check_sources(members)
        if args.reclaim and progress["phase"] not in {
            "verified",
            "reclaiming",
            "confirming",
            "complete",
        }:
            raise ValueError("verify all fleet members before reclaim")
        child = state / "members"
        if not args.dry_run and progress is initial:
            checkpoint.save(progress, before_publish=check_initial)
        if not child.exists() and progress["phase"] == "planned" and not args.dry_run:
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

        cursor = progress["cursor"]
        phase = progress["phase"]
        peers, receipts = _admit_members(members, progress, cancel=args.cancel)
        if (
            kind == "migrate"
            and progress is not initial
            and (phase == "planned" or (phase == "running" and args.dry_run))
        ):
            # A preview must still validate the unprocessed suffix. Execution
            # checks each source natively as it stages, avoiding a quadratic
            # scan of large exports over the course of the rollout.
            current = receipts[cursor]
            staged = current is not None and current["phase"] in {"staged", "complete"}
            check_sources(members[cursor + int(staged) :])
        # Only a successful locked publication may advance the active pin.
        active = peers[cursor] if cursor < len(members) else None

        def check_inputs():
            if info is None:
                if child.exists() or child.is_symlink():
                    raise ValueError("fleet member directory changed")
            elif not os.path.samestat(info, child.lstat()):
                raise ValueError("fleet member directory changed")
            check()
            for peer in peers:
                peer.check()

        def check_roster():
            checkpoint.check()
            check_inputs()
            checkpoint.check()

        check_roster()

        if phase == "reclaiming" and not args.reclaim:
            raise ValueError("explicit fleet reclaim required to resume")
        if args.cancel and cursor == len(members):
            raise ValueError("cannot cancel published fleet")
        if phase in {"planned", "running"} and receipts[cursor] is not None:
            actual = receipts[cursor]["phase"]
            lifecycle._require_resume_action(actual, args.cancel, args.reclaim)
            if args.cancel and actual == "complete":
                raise ValueError("cannot cancel published member")

        if args.dry_run:
            return dict(
                progress,
                kind=kind,
                count=len(members),
                table=members[0].plan["table"],
                targets=[
                    dict(
                        store=canonical_json_sha256(m.identity),
                        plan_sha256=canonical_json_sha256(m.plan),
                        checkpoint=str(m.checkpoint.relative_to(state)),
                        progress=None
                        if receipt is None
                        else {
                            key: receipt[key]
                            for key in ("phase", "rows", "file_id")
                            if key in receipt
                        },
                    )
                    for m, receipt in zip(members, receipts, strict=True)
                ],
            )

        def publish(phase, cursor, step=None):
            check_roster()
            pending = bool(step and step["phase"] in {"copying", "staged"})
            updated = dict(initial, phase=phase, cursor=cursor, pending=pending)
            if pending:
                updated["pending_rows"] = step["rows"]
                if kind == "migrate":
                    updated["pending_file_id"] = step["file_id"]
            if phase == "cancelled":
                updated["cancelled_member"] = step is not None
            _validate_progress(updated, initial, kind, len(members))
            saved = checkpoint.save(updated, before_publish=check_inputs)
            check_roster()
            return dict(saved, count=len(members), kind=kind, step=step)

        def verify_published_prefix():
            # Admission already pinned the absence of future receipts.
            for member in members[:cursor]:
                member.verify("complete", check_roster)
            check_roster()

        if phase == "cancelled":
            verify_published_prefix()
            if progress["cancelled_member"]:
                members[cursor].verify("cancelled", check_roster)
            check_roster()
            return dict(progress, count=len(members), kind=kind)
        if args.cancel:
            verify_published_prefix()
            target = members[cursor]
            if active.generation is None:
                return publish("cancelled", cursor)
            receipt = target.step(
                cancel=True, check_current=check_roster, checkpoint_pin=active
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
        if kind != "retire" or phase == "complete" or phase == "confirming":
            return publish("complete", len(members))
        if not args.reclaim:
            return publish("verified", 0)
        check_roster()
        reclaiming = dict(progress, phase="reclaiming")
        if phase == "verified":
            checkpoint.save(reclaiming, before_publish=check_inputs)
        # The fleet and member intent renames both precede removal. Recheck
        # all other receipts after those syncs, immediately before reclaim.
        intent = recovery_generation(control)

        def before_reclaim():
            check_roster()
            if (
                not current_generations([intent])
                or lifecycle._load(control, secret, initial) != reclaiming
            ):
                raise ValueError("fleet reclaim intent changed")

        before_reclaim()
        receipt = members[cursor].step(
            reclaim=True,
            check_current=check_roster,
            before_reclaim=before_reclaim,
            checkpoint_pin=active,
        )
        before_reclaim()
        if receipt["phase"] != "complete" or members[cursor].progress() != receipt:
            raise ValueError("fleet reclaim did not complete")
        cursor += 1
        return publish(
            "confirming" if cursor == len(members) else "reclaiming", cursor, receipt
        )
    finally:
        os.close(fd)


if __name__ == "__main__":
    print(json.dumps(run(), sort_keys=True))
