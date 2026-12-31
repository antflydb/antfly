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

from argparse import Namespace
import os
from pathlib import Path

from recovery.metadata_auth import AuthMount, default_catalog_auth
from recovery.generations import current_generations
from recovery.envelope_rotation import require, rewrap
from recovery.stopped_rotation import (
    main,
    reconcile_logged,
    rotation_parser,
    run_locked,
    runtime_locks,
    with_voter_root,
)
from recovery.replica_directories import (
    CATALOG_JOBS,
    add_catalog_jobs,
    jobs_present,
    raft_catalog_stores,
    raft_catalog_mount_digest,
)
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
    with runtime_locks(locks, "metadata") as check_locks:
        require(
            args.auth is None or args.auth_root is not None,
            "auth keyrings require --auth-root",
        )
        selected = args.auth_root or args.independent_auth_root
        if args.agent_group is not None:
            require(selected is None, "an agent cannot own metadata auth")
            return rotate_locked(args, root, fd, check_locks)
        pins = {}
        sibling = default_catalog_auth(root, pins)
        auth = selected.absolute() if selected else sibling
        if auth is None:

            def check_absent():
                check_locks()
                require(current_generations(pins.items()), "catalog auth mount changed")

            return rotate_locked(args, root, fd, check_absent)
        require(
            sibling is None or sibling == auth,
            "catalog auth root differs from mounted store",
        )
        independent = args.auth_root is None
        require(
            auth.resolve(strict=True) == auth
            and not auth.is_relative_to(root)
            and not root.is_relative_to(auth),
            "expected a separate physical auth root",
        )

        def with_auth(_, path, handle):
            mount = AuthMount.capture(
                path,
                os.fstat(handle),
                "auth" if independent or args.auth else "metadata",
            )

            def check_both():
                check_locks()
                mount.check_publication()

            return rotate_locked(
                args, root, fd, check_both, mount, independent=independent
            )

        return with_voter_root(Namespace(root=auth), with_auth)


def rotate_locked(args, root, fd, check_locks, auth=None, *, independent=False):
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
    if args.agent_group is None and jobs_present(root, CATALOG_JOBS):
        add_catalog_jobs(targets)
    if args.voter_generation is not None:
        spec["voter_generation"] = args.voter_generation

    if auth is not None:
        if not independent:
            targets["auth"] = auth.target()
        spec["auth"] = auth.document()

    def inspect_mount(root, generations, envelopes):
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

    return reconcile_logged(
        args,
        root,
        fd,
        targets=targets,
        spec=spec,
        inspect_mount=inspect_mount,
        rewrap=rewrap,
        check_locks=check_locks,
        family="metadata",
        companion=None if independent else auth,
        independent_auth=auth if independent else None,
    )


def run(argv=None, *, encoded=False):
    parser = rotation_parser(__doc__, "metadata", optional_wal=True)
    parser.add_argument("--backend", choices=("raft", "quepaxa"), default="quepaxa")
    parser.add_argument("--agent-group", type=int)
    auth = parser.add_mutually_exclusive_group()
    auth.add_argument(
        "--independent-auth-root",
        type=Path,
        help="Keep this auth store unchanged after excluding both metadata keyrings. Retirement still requires its own audit.",
    )
    auth.add_argument(
        "--auth-root",
        type=Path,
        help="Separate metadata/auth directory on this voter. Uses --metadata keys unless --auth is specified.",
    )
    parser.add_argument(
        "--auth",
        nargs=2,
        type=Path,
        metavar=("CURRENT", "SUCCESSOR"),
        help="Dedicated auth keyrings for --auth-root",
    )
    parser.add_argument(
        "--voter-generation", help="Expected generation of this rebuilt catalog disk"
    )
    return run_locked(parser.parse_args(argv), reconcile, encoded=encoded)


if __name__ == "__main__":
    main(run, "metadata")
