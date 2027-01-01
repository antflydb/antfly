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

from recovery.authority import pin_file
from recovery.metadata_auth import AuthMount, default_catalog_auth
from recovery.generations import current_generations
from recovery.envelope_rotation import require, rewrap
from recovery.native import native_report
from recovery.operation_control import MAX_BYTES
from recovery.quepaxa_compaction import verify_compaction
from recovery.quepaxa_inventory import catalog_fields
from recovery.quepaxa_journals import SELECTOR_NAME, resolve_catalog_generation
from recovery.retained_inventory import directory_envelope_members
from recovery.stopped_rotation import (
    main,
    reconcile_logged,
    rotation_budget,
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
from recovery.quepaxa import (
    catalog_targets,
    metadata_mount_digest,
    require_catalog_voters,
)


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
    selected = None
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
    if args.catalog_voters is not None:
        require(not raft and args.agent_group is None, "expected a QuePaxa catalog")
        require_catalog_voters(args.node, args.catalog_voters)
    if os.path.lexists(root / SELECTOR_NAME):
        require(
            not raft and args.agent_group is None and args.catalog_voters is not None,
            "a selected QuePaxa catalog requires --catalog-voters",
        )
        selected = resolve_catalog_generation(
            root, directory_envelope_members(root, track_payloads=True)[2]
        )
        require(selected.snapshot is not None, "missing selected catalog snapshot")
        # Preserve the logical WAL role when its physical generation moves.
        targets["wal"] = targets["wal"]._replace(
            path=str(selected.wal.relative_to(root))
        )
    else:
        require(
            args.catalog_keyring is None,
            "catalog keyring requires a selected QuePaxa catalog",
        )
    if args.agent_group is None and jobs_present(root, CATALOG_JOBS):
        add_catalog_jobs(targets)
    if args.voter_generation is not None:
        spec["voter_generation"] = args.voter_generation

    if auth is not None:
        if not independent:
            targets["auth"] = auth.target()
        spec["auth"] = auth.document()

    def audit_transfers(binary, generations, pins, spec):
        # Only authenticate the catalog snapshot here. The snapshot rewrap
        # command takes the runtime locks itself and rotates independently.
        budget = rotation_budget()
        target = targets["wal"]
        keyring = (args.catalog_keyring or args.metadata[0]).absolute()
        for path, generation in pin_file(keyring):
            require(
                not path.is_relative_to(root)
                and (auth is None or not path.is_relative_to(auth.root)),
                "keep catalog keyring outside voter root",
            )
            require(
                pins.setdefault(path, generation) == generation,
                "changed catalog keyring",
            )
        envelope = selected.wal / "directory.key"
        copy = dict(
            owner=target.owner,
            path=str(envelope),
            **catalog_fields(
                target,
                selected,
                args.catalog_voters,
                args.voter_generation,
                generations,
                {},
            ),
        )
        budget.check()
        observed = []
        receipt = verify_compaction(
            copy,
            binary,
            envelope,
            observed,
            budget.deadline,
            native_report,
            max_input_bytes=budget.max_bytes if budget.max_bytes < MAX_BYTES else None,
            catalog_keyring=keyring,
        )
        charged = set()
        for path, generation in observed:
            if path.is_relative_to(root):
                require(generations.get(path) == generation, "changed catalog file")
                charged.add(path)
            else:
                require(pins.get(path) == generation, "changed catalog keyring")
        spec["compactions"] = {target.path: receipt}
        return charged

    def inspect_mount(root, generations, envelopes):
        require(
            envelopes == {root / t.path / "directory.key" for t in targets.values()},
            "unexpected metadata roster",
        )
        if raft:
            require(
                root / SELECTOR_NAME not in generations, "unexpected catalog selector"
            )
            return raft_catalog_mount_digest(root, generations, args.node)
        live = resolve_catalog_generation(root, generations)
        require(
            live == selected if selected else live.snapshot is None,
            "changed catalog generation",
        )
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
        packages=[selected.snapshot] if selected else (),
        audit_transfers=audit_transfers if selected else None,
        companion=None if independent else auth,
        independent_auth=auth if independent else None,
    )


def run(argv=None, *, encoded=False):
    parser = rotation_parser(__doc__, "metadata", optional_wal=True)
    parser.add_argument("--backend", choices=("raft", "quepaxa"), default="quepaxa")
    parser.add_argument("--agent-group", type=int)
    parser.add_argument(
        "--catalog-voters",
        type=int,
        nargs="+",
        help="Sorted three or five voter IDs for a selected QuePaxa catalog snapshot.",
    )
    parser.add_argument(
        "--catalog-keyring",
        type=Path,
        help="Recovery keyring for the selected snapshot. Defaults to the current metadata keyring.",
    )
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
