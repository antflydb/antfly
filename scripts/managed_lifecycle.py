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

"""Inspect or advance one offline managed store under a maintenance fence."""

import argparse
import json
import os
from pathlib import Path
import stat

from recovery import lifecycle, managed
from recovery.evidence import unique_fields
from recovery.generations import current_generations, recovery_generation


def read_json(path):
    return json.loads(path.read_bytes(), object_pairs_hook=unique_fields)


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


def run(argv=None):
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--directory", required=True, type=Path)
    parser.add_argument("--options", required=True, type=Path)
    parser.add_argument("--operator-secret-file", required=True, type=Path)
    parser.add_argument("--directory-owner")
    parser.add_argument("--directory-keyring", type=Path)
    commands = parser.add_subparsers(dest="command", required=True)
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
    step.add_argument("--plan", required=True, type=Path)
    step.add_argument("--checkpoint", required=True, type=Path)
    step.add_argument("--dry-run", action="store_true")
    action = step.add_mutually_exclusive_group()
    action.add_argument("--cancel", action="store_true")
    action.add_argument("--reclaim", action="store_true")
    args = parser.parse_args(argv)
    directory = args.directory.resolve(strict=True)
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
    if args.command == "advance":
        plan_source = recovery_generation(args.plan)
        plan = read_json(args.plan)
        flags = dict(
            cancel=args.cancel,
            reclaim=args.reclaim,
            store=managed.store_identity(directory, args.directory_owner),
        )
        preview = lifecycle.advance(
            None, plan, args.checkpoint, operator_secret=None, dry_run=True, **flags
        )
        if args.dry_run:
            if not current_generations([plan_source]):
                raise ValueError("managed plan changed during preview")
            return preview
    if not (directory / "embedded").is_dir():
        raise ValueError("expected existing embedded directory")
    from verify_retained_backup_keys import managed_inputs

    options, operator, observed = managed_inputs(
        dict(options=args.options, operator_secret=args.operator_secret_file)
    )
    if mount:
        observed.append(recovery_generation(args.directory_keyring))
    if args.command == "advance":
        observed.append(plan_source)
    secret = read_secret(operator)

    def check():
        if not current_generations(observed):
            raise ValueError("managed authority changed during operation")
        if (
            args.command == "advance"
            and managed.store_identity(directory, args.directory_owner)
            != flags["store"]
        ):
            raise ValueError("managed store changed during operation")

    def checked(result):
        check()
        return result

    check()
    if args.command == "inspect":
        return checked(
            managed.inspect(
                directory,
                options,
                secret,
                mount=mount,
                reclaimed=args.reclaimed,
                ordinary_tables=args.ordinary_table,
            )
        )
    import antfly_embedded as af

    if args.checkpoint.resolve().is_relative_to(directory):
        raise ValueError("keep lifecycle checkpoints outside the store")
    with af.open(directory, storage=af.Storage.DIRECTORY, **mount) as db:
        db.configure_protected_tables(options, signing_secret=secret)
        check()
        result = lifecycle.advance(
            db,
            plan,
            args.checkpoint,
            operator_secret=secret,
            before_reclaim=check,
            **flags,
        )
    return checked(result)


if __name__ == "__main__":
    print(json.dumps(run(), sort_keys=True))
