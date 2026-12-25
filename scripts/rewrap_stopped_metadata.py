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

"""Plan or resume offline rewrap of a stopped Raft or QuePaxa catalog or QuePaxa agent voter."""

from contextlib import ExitStack
import fcntl
import os
import stat

from recovery.envelope_rotation import InvalidRotation, require, rewrap
from recovery.stopped_rotation import (
    main,
    reconcile_logged,
    rotation_parser,
    run_locked,
)
from recovery.replica_directories import raft_catalog_stores, raft_catalog_mount_digest
from recovery.evidence import check_catalog_generation
from recovery.quepaxa import catalog_targets, metadata_mount_digest


def reconcile(args, root, fd):
    # Match lockMetadataRoot and lockReplica. Flocking the directory alone
    # serializes two rotators but does not exclude an active metadata host.
    require(root.resolve(strict=True) == root, "expected physical metadata root")
    locks = []
    if args.agent_group is None:
        locks.append(root.with_name(root.name + ".metadata-runtime.lock"))
    if args.backend == "quepaxa":
        locks.append(root / "quepaxa-replica.lock")
    with ExitStack() as stack:
        pins = {}
        for path in locks:
            handle = os.open(
                path, os.O_RDWR | os.O_CREAT | os.O_NOFOLLOW | os.O_NONBLOCK, 0o600
            )
            stack.callback(os.close, handle)
            info = os.fstat(handle)
            require(
                stat.S_ISREG(info.st_mode) and info.st_nlink == 1,
                "invalid metadata runtime lock",
            )
            try:
                fcntl.flock(handle, fcntl.LOCK_EX | fcntl.LOCK_NB)
            except BlockingIOError:
                raise InvalidRotation("metadata voter is still open") from None
            pins[path] = handle

        def check_locks():
            for path, handle in pins.items():
                info = os.fstat(handle)
                require(
                    info.st_nlink == 1 and os.path.samestat(info, path.lstat()),
                    "metadata runtime lock changed",
                )

        check_locks()
        return rotate_locked(args, root, fd, check_locks)


def rotate_locked(args, root, fd, check_locks):
    raft = args.backend == "raft"
    if raft:
        require(
            args.wal is None
            and args.agent_group is None
            and args.voter_generation is None,
            "Raft catalog requires only the metadata keyring pair",
        )
        targets = raft_catalog_stores(args.node)
        spec = dict(backend="raft")
    else:
        require(args.wal is not None, "QuePaxa requires WAL and metadata keyring pairs")
        targets = {
            t.role: t
            for t in catalog_targets(
                args.node, args.incarnation.encode().hex(), agent_group=args.agent_group
            )
        }
        spec = dict(agent_group=args.agent_group)
    if args.voter_generation is not None:
        spec["voter_generation"] = args.voter_generation

    def inspect_mount(root, generations, envelopes):
        check_locks()
        require(
            envelopes == {root / t.path / "directory.key" for t in targets.values()},
            "unexpected metadata roster",
        )
        if raft:
            return raft_catalog_mount_digest(root, generations, args.node)
        check_catalog_generation(
            root, generations, args.voter_generation, agent_group=args.agent_group
        )
        return metadata_mount_digest(root, generations)

    def guarded_rewrap(*params):
        check_locks()
        return rewrap(*params)

    return reconcile_logged(
        args,
        root,
        fd,
        targets=targets,
        spec=spec,
        inspect_mount=inspect_mount,
        rewrap=guarded_rewrap,
        family="metadata",
    )


def run(argv=None):
    parser = rotation_parser(__doc__, "metadata", optional_wal=True)
    parser.add_argument("--backend", choices=("raft", "quepaxa"), default="quepaxa")
    parser.add_argument("--agent-group", type=int)
    parser.add_argument(
        "--voter-generation", help="Expected generation of this rebuilt catalog disk"
    )
    return run_locked(parser.parse_args(argv), reconcile)


if __name__ == "__main__":
    main(run, "metadata")
