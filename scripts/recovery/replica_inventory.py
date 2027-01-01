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

"""Collect stopped replica envelopes and controls against an approved roster."""

from pathlib import Path
import re

from recovery.envelope_rotation import standalone_control_inventory
from recovery.replica_directories import job_sibling
from recovery.replica_roster import ReplicaRoster
from recovery.evidence import file_generation
from recovery.metadata_auth import (
    catalog_auth_roots,
    collect_mount,
    default_data_auth,
    require_catalog_auth,
    require_data_auth,
)
from recovery.replica_envelopes import EnvelopeRegister
from recovery.retained_inventory import directory_envelope_members


def collect_stopped(
    backend,
    members,
    voters,
    retained,
    prepare,
    validate_collection,
    pin_inventory_file,
    *,
    retired_members=(),
    replica_envelopes_pin=None,
    indexes=None,
    data_roots=False,
    auth_roots=(),
    retained_returns=None,
):
    """Backend preparation resolves physical targets before any receipt is published."""
    register = EnvelopeRegister.load(replica_envelopes_pin)
    retained_only = retained_returns is not None
    if retained_only and (
        backend != "QuePaxa" or not data_roots or voters or register is None
    ):
        raise ValueError("retained donors require registered QuePaxa data disks only")
    roster = ReplicaRoster(members, retired_members, retained_only=retained_only)
    auth_pins = {}
    auth = catalog_auth_roots(auth_roots)
    auth_nodes = {}
    mounts = []
    roots = {}
    copies = []
    cache = {}
    for kind, entries in (("voter", voters), ("retained", retained)):
        for position, (node, path, *options) in enumerate(entries):
            if not re.fullmatch(r"[1-9][0-9]{0,19}", node):
                raise ValueError(f"unexpected {backend} voter")
            roster.record(
                int(node),
                retained=kind == "retained",
                root_id=options[0] if data_roots else None,
            )
            root = Path(path).absolute()
            if any(root.is_relative_to(r) or r.is_relative_to(root) for r in roots):
                raise ValueError(f"overlapping {backend} roots")
            snapshot = directory_envelope_members(root, track_payloads=True)
            envelopes, required, generations, snapshots = snapshot
            targets, history, fields = prepare(
                int(node), root, options, generations, cache, kind == "retained"
            )
            for _, parent, profile in targets:
                binding = job_sibling(root / parent.path, parent.owner)
                if binding is None:
                    continue
                disk, target = binding
                if disk != root:
                    raise ValueError("issuer differs from physical replica root")
                if root / target.path in generations:
                    targets = [*targets, (target.path, target, profile)]
                break
            expected = {root / t.path / "directory.key" for _, t, _ in targets}
            if envelopes != expected or not required <= envelopes or snapshots:
                difference = (expected ^ envelopes) | (required - envelopes) | snapshots
                first = min(difference).relative_to(root)
                raise ValueError(
                    f"expected exactly the declared {backend} directory envelopes, "
                    f"{len(difference)} mismatches starting at {first}"
                )
            primaries = {}
            start = len(copies)
            roots[root] = snapshot
            if data_roots:
                sibling = default_data_auth(root, auth_pins)
                if sibling and (root not in auth or auth[root][0] != sibling):
                    raise ValueError(
                        "data inventory requires --auth-root for the account store"
                    )
            if root in auth:
                directory, profile = auth.pop(root)
                if any(
                    directory.is_relative_to(r) or r.is_relative_to(directory)
                    for r in roots
                ):
                    raise ValueError("overlapping catalog auth roots")
                mount, extra = collect_mount(directory)
                observed = extra[2]
                if auth_nodes.setdefault(mount.owner, node) != node:
                    raise ValueError("auth identity claimed by multiple voters")
                mounts.append(mount)
                roots[directory] = extra
                generations = generations | observed
                targets = [*targets, ("auth", mount.target(), profile)]
            for label, target, profile in targets:
                envelope = root / target.path / "directory.key"
                _, digest = pin_inventory_file(envelope, generations[envelope], cache)
                copies.append(
                    dict(
                        ref=f"{kind}-{position}/node-{node}/{label}",
                        path=str(envelope),
                        format="directory_key",
                        owner=target.owner,
                        sha256=digest,
                        recovery_profile=profile,
                    )
                )
                if envelope.parent.name == "table-db" or (
                    envelope in history and envelope.parent.name != "change_journal"
                ):
                    primaries[envelope.parent] = copies[-1]
                if extra := fields.get(target.path):
                    copies[-1].update(extra)
                copies.extend(standalone_control_inventory(copies[-1]))
            if indexes is not None:
                indexes.extend(copies, generations, primaries, envelopes=copies[start:])
            if register is not None:
                register.disk(copies[start:], retained=kind == "retained")
    if auth:
        raise ValueError("auth root without a declared catalog replica")
    roster.finish()
    manifest = {"version": 1, "copies": copies}
    validate_collection(manifest)
    if retained_only:
        from . import retained_return

        retained_return.require_donors(retained_returns, copies)
        manifest[retained_return.FIELD] = retained_returns
    if data_roots:
        require_data_auth(copies, Path(), auth_pins)
    else:
        require_catalog_auth(copies, Path(), {})
    for root, snapshot in roots.items():
        if directory_envelope_members(root, track_payloads=True) != snapshot:
            raise ValueError(f"{backend} replica changed during collection")
    for mount in mounts:
        mount.check_publication()
    if indexes is not None:
        indexes.finish()
    if register is not None:
        register.finish()
    if any(
        file_generation(path.lstat()) != generation
        for path, generation in auth_pins.items()
    ):
        raise ValueError("data auth changed during collection")
    return manifest
