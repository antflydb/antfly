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

"""Rotate QuePaxa data WAL and apply-store envelopes on one stopped voter."""

from dataclasses import asdict
from recovery.envelope_rotation import require, rewrap
from recovery.stopped_rotation import (
    main,
    reconcile_logged,
    rotation_parser,
    run_locked,
)
from recovery.evidence import validate_data_root
from recovery.quepaxa import Shard, consensus_mount_digest, data_directories


def reconcile(args, root, fd):
    shards = [Shard(*row) for row in sorted(args.shard)]
    directories = data_directories(
        args.node, args.incarnation.encode().hex(), args.root_id, shards
    )
    targets = {t.path: t for t in directories if t.role in {"wal", "data"}}
    expected = {root / t.path / "directory.key" for t in directories}
    spec = dict(root_id=args.root_id, shards=[asdict(shard) for shard in shards])

    def inspect_mount(root, generations, envelopes):
        validate_data_root(root, generations, {}, args.root_id)
        require(envelopes == expected, "unexpected consensus voter roster")
        return consensus_mount_digest(root, generations, targets)

    return reconcile_logged(
        args,
        root,
        fd,
        targets=targets,
        spec=spec,
        inspect_mount=inspect_mount,
        rewrap=rewrap,
        family="consensus",
    )


def run(argv=None):
    parser = rotation_parser(__doc__, "data")
    parser.add_argument("--root-id", required=True)
    parser.add_argument(
        "--shard",
        nargs=3,
        type=int,
        metavar=("GROUP", "APPLICATION", "EPOCH"),
        action="append",
        required=True,
    )
    return run_locked(parser.parse_args(argv), reconcile)


if __name__ == "__main__":
    main(run, "consensus")
