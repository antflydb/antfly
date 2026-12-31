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

"""Inspect, verify or advance one offline managed store under a maintenance fence."""

import argparse
import os
from pathlib import Path
import stat

from recovery.authority import managed_inputs, pin_file, read_document
from recovery import lifecycle, managed, operation_control
from recovery.generations import current_generations


def read_secret(path):
    fd = os.open(path, os.O_RDONLY | os.O_NOFOLLOW | os.O_NONBLOCK)
    with os.fdopen(fd, "rb") as stream:
        info = os.fstat(fd)
        if (
            not stat.S_ISREG(info.st_mode)
            or info.st_mode & 0o077
            or info.st_uid != os.geteuid()
            or info.st_nlink != 1
            or info.st_size != 32
        ):
            raise ValueError("expected private operator secret file with 32 raw bytes")
        secret = stream.read(33)
        if len(secret) != 32:
            raise ValueError("operator secret length changed")
        return secret


def run(argv=None, *, encoded=False):
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--directory", required=True, type=Path)
    parser.add_argument("--options", required=True, type=Path)
    parser.add_argument("--operator-secret-file", required=True, type=Path)
    parser.add_argument("--directory-owner")
    parser.add_argument("--directory-keyring", type=Path)
    commands = parser.add_subparsers(dest="command", required=True)
    pending = commands.add_parser(
        "pending-migrations",
        help="list authenticated import reservations with file_id and stage_id without opening the sources",
    )
    inspect = commands.add_parser("inspect")
    inspect.add_argument(
        "--ordinary-table",
        action="append",
        default=[],
        help="ordinary named table on an encrypted directory mount (repeatable)",
    )
    inspect.add_argument(
        "--reclaimed",
        action="append",
        nargs=2,
        type=Path,
        metavar=("PLAN", "CHECKPOINT"),
        default=[],
        help="completed local retire operation for a missing predecessor (repeatable)",
    )
    step = commands.add_parser("advance")
    verify = commands.add_parser(
        "verify",
        help="recheck an authenticated receipt against live storage without advancing",
    )
    verify.add_argument(
        "--phase", required=True, choices=("complete", "verified", "cancelled")
    )
    for command in (step, verify):
        command.add_argument("--plan", required=True, type=Path)
        command.add_argument("--checkpoint", required=True, type=Path)
    precondition = step.add_mutually_exclusive_group()
    precondition.add_argument(
        "--expect-progress",
        type=Path,
        metavar="FILE",
        help="require progress saved from --dry-run with the same action flags",
    )
    precondition.add_argument(
        "--dry-run",
        action="store_true",
        help="preview the plan or authenticate its saved progress without opening the store",
    )
    action = step.add_mutually_exclusive_group()
    action.add_argument(
        "--cancel",
        action="store_true",
        help=(
            "cancel an unpublished copy or a verified retirement before any "
            "reclaim intent. Review --dry-run --cancel and supply that preview "
            "via --expect-progress. Cancelled retirements keep the retained file and "
            "require a fresh checkpoint for future retirement"
        ),
    )
    action.add_argument("--reclaim", action="store_true")
    step.add_argument(
        "--copy-file-id",
        help="use file_id from pending-migrations with --cancel for an interrupted unverified migration",
    )
    for command in (parser, pending, inspect, step, verify):
        lifecycle.add_timeout_argument(command)
        operation_control.add_limits(command)
    args = parser.parse_args(argv)
    with operation_control.offline(
        args, deadline=lifecycle.operation_deadline(args)
    ) as budget:
        report = _run(args, budget)
        return operation_control.encode_report(report) if encoded else report


def _run(args, budget):
    deadline = budget.deadline
    mount = {}
    if args.directory_owner is not None or args.directory_keyring is not None:
        if (
            not args.directory_owner
            or not args.directory_owner.strip()
            or not args.directory_keyring
        ):
            raise ValueError("expected both directory owner and keyring")
        mount = dict(
            directory_owner=args.directory_owner,
            directory_keyring=args.directory_keyring,
        )
    migration = args.command == "pending-migrations"
    if args.command in ("advance", "verify"):
        plan_sources = pin_file(args.plan)
        plan = read_document(plan_sources)
        migration = lifecycle._validate(plan) == "migrate"
        lifecycle.check_plan_limits(plan, budget)
    store_pin = managed.StorePin(
        args.directory,
        args.directory_owner,
        migration=migration,
        preview=args.command == "advance" and args.dry_run,
    )
    directory = store_pin.directory

    def check_checkpoint_location():
        if args.checkpoint.resolve().is_relative_to(directory):
            raise ValueError("keep lifecycle checkpoints outside the store")

    if args.command in ("advance", "verify"):
        flags = dict(store=store_pin.identity)
        if args.command == "verify":
            flags["verify_phase"] = args.phase
        else:
            flags.update(
                cancel=args.cancel, copy_file_id=args.copy_file_id, reclaim=args.reclaim
            )
            if args.dry_run:
                pin = lifecycle.CheckpointPin(args.checkpoint)
                if pin.generation is None:
                    preview = lifecycle.advance(
                        None,
                        plan,
                        args.checkpoint,
                        operator_secret=None,
                        deadline=deadline,
                        dry_run=True,
                        **flags,
                    )
                    if not current_generations(plan_sources):
                        raise ValueError("managed plan changed during preview")
                    store_pin.check(preview=True)
                    check_checkpoint_location()
                    pin.check()
                    lifecycle.check_deadline(deadline)
                    return preview
    options, operator, observed = managed_inputs(
        dict(options=args.options, operator_secret=args.operator_secret_file)
    )
    if mount:
        observed.extend(pin_file(args.directory_keyring))
    if args.command in ("advance", "verify"):
        observed.extend(plan_sources)
    secret = read_secret(operator)

    def check():
        lifecycle.check_deadline(deadline)
        if not current_generations(observed):
            raise ValueError("managed authority changed during operation")
        store_pin.check()
        if args.command in ("advance", "verify"):
            # A previous location check may predate a blocking approval read
            # or the pinning of the checkpoint's actual lock directory.
            check_checkpoint_location()
        lifecycle.check_deadline(deadline)

    def checked(result):
        check()
        return result

    check()
    if args.command == "pending-migrations":
        with lifecycle.open_offline(directory, mount, options, secret, check) as db:
            jobs = lifecycle.migration_reservations(db, secret)
        return checked(dict(pending_migrations=jobs))
    if args.command == "inspect":
        return checked(
            managed.inspect(
                directory,
                options,
                secret,
                mount=mount,
                reclaimed=args.reclaimed,
                ordinary_tables=args.ordinary_table,
                check_current=check,
                deadline=deadline,
            )
        )
    if args.command == "advance" and args.dry_run:
        return lifecycle.advance(
            None,
            plan,
            args.checkpoint,
            operator_secret=secret,
            dry_run=True,
            deadline=deadline,
            checkpoint_pin=pin,
            check_current=check,
            **flags,
        )
    if args.command == "advance" and args.expect_progress is not None:
        pins = pin_file(args.expect_progress)
        observed.extend(pins)
        expected = read_document(pins)
        if not isinstance(expected, dict):
            raise ValueError("expected a lifecycle preview object")
        check()
        flags["checkpoint_pin"] = lifecycle.pin_for_open(
            plan,
            args.checkpoint,
            operator_secret=secret,
            expected_progress=expected,
            **flags,
        )
    return lifecycle.advance_offline(
        directory,
        mount,
        options,
        plan,
        args.checkpoint,
        operator_secret=secret,
        check_current=check,
        store_pin=store_pin,
        deadline=deadline,
        **flags,
    )


if __name__ == "__main__":
    print(run(encoded=True))
