#!/usr/bin/env python3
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

"""Collect a candidate vector inventory for one stopped, enrolled table primary."""

import argparse
import json
from pathlib import Path
import re
import subprocess
import sys

from recovery.encrypted_indexes import (
    _stable_index_scan,
    _verify_index_file,
    file_sha256,
    native_vector_files,
)
from recovery.index_controls import checkpoint_members, native_member, secondary_members
from recovery.evidence import inherited_journal_marker, pin_inventory_file
from recovery.generations import path_absent, current_generations, recovery_generation
from verify_retained_backup_keys import inventory, load_recovery_profiles


class RetainedWals:
    """Resolve a detached extent only from an independently pinned older control."""

    @staticmethod
    def add_arguments(parser):
        parser.add_argument(
            "--retained-vector-wal",
            action="append",
            nargs=4,
            default=[],
            metavar=("WAL", "WAL_SHA256", "CONTROL", "CONTROL_SHA256"),
            help="authenticate an unlinked WAL against its approved historical checkpoint",
        )

    def __init__(self, entries):
        self.pending = {}
        self.sources = {}
        for name, digest, control, pin in entries:
            path = Path(name).absolute()
            checkpoint = Path(control).absolute()
            if (
                path in self.pending
                or checkpoint.resolve(strict=True) != checkpoint
                or not all(
                    re.fullmatch("[0-9a-f]{64}", value) for value in (digest, pin)
                )
            ):
                raise ValueError("invalid or duplicate retained vector WAL pin")
            if checkpoint not in self.sources:
                self.sources.update([recovery_generation(checkpoint)])
            self.pending[path] = (digest, checkpoint, pin)

    def boundary(self, binary, primary, owner, ring, item):
        path = Path(item["path"])
        if path not in self.pending:
            raise ValueError(f"retained WAL needs independent commit evidence: {path}")
        digest, checkpoint, pin = self.pending.pop(path)
        if checkpoint.is_relative_to(primary):
            raise ValueError("expected archived control outside the current primary")
        if file_sha256(path).hex() != digest:
            raise ValueError("retained WAL differs from approved digest")
        report = _probe(
            binary,
            primary,
            owner,
            ring,
            dict(item, path=str(checkpoint)),
            "index-control",
        )
        if report["sha256"] != pin:
            raise ValueError("historical vector control differs from approved digest")
        # Resolve historical membership in the original store, independently
        # of where the operator retained the old CURRENT file.
        for member, descriptor in checkpoint_members(
            path.with_name("CURRENT"), item, report
        ):
            if member == path:
                return descriptor["committed_bytes"]
        raise ValueError("historical control does not commit this WAL")

    def finish(self):
        if self.pending or not current_generations(self.sources.items()):
            raise ValueError("unused or changed retained vector WAL evidence")


class ReplicaIndexes:
    """Bind secondary files and vector checkpoints to each physical primary."""

    @staticmethod
    def add_arguments(parser):
        parser.add_argument(
            "--antfly", type=Path, help="CLI for offline vector verification"
        )
        parser.add_argument(
            "--keyring-profiles",
            type=Path,
            help="Named keyrings used by verify_retained_backup_keys.py",
        )

        RetainedWals.add_arguments(parser)

    def __init__(self, binary, profiles, retained_wals=()):
        self.retained = RetainedWals(retained_wals)
        if (binary is None) != (profiles is None):
            raise ValueError("supply --antfly and --keyring-profiles together")
        self.binary = binary
        self.inputs = {}
        self.secondary_files = {}
        self.profiles = {}
        if binary is not None:
            self.profiles, config = load_recovery_profiles(profiles, {"keyring"})
            self.inputs.update([recovery_generation(binary), config])

    @classmethod
    def for_keyring(cls, binary, profile, ring, retained_wals=()):
        """Use a single already approved keyring for a stopped primary cohort."""
        if not isinstance(profile, str) or not profile.strip():
            raise ValueError("expected a recovery profile name")
        result = cls(None, None, retained_wals)
        result.binary = binary
        result.profiles = {profile: {"keyring": ring}}
        result.inputs.update([recovery_generation(binary), recovery_generation(ring)])
        return result

    def extend(self, copies, generations, primaries):
        selected = set()
        for path, generation in generations.items():
            member = native_member(path)
            if member is None:
                continue
            primary = next(
                (parent for parent in path.parents if parent in primaries), None
            )
            if primary is None:
                raise ValueError(f"vector outside declared table primary: {path}")
            if member["format"] != "directory_index_wal" or generation[2]:
                selected.add(primary)
        for primary in sorted(selected):
            row = primaries[primary]
            profile = row["recovery_profile"]
            if profile not in self.profiles:
                raise ValueError(
                    f"vector inventory requires --antfly and --keyring-profiles with profile {profile}"
                )
            ring = self.profiles[profile]["keyring"]
            if ring not in self.inputs:
                self.inputs.update([recovery_generation(ring)])
            parent, *members = collect(
                self.binary,
                primary,
                row["owner"],
                ring,
                retained=self.retained,
                profile=profile,
                ref_prefix=row["ref"] + "/",
            )["copies"]
            if dict(parent, ref=row["ref"]) != row:
                raise ValueError("vector primary differs from replica enrollment")
            copies.extend(members)

        # Bind every secondary member to the same approved primary as its
        # vector siblings. The independent retention audit authenticates the
        # payloads and checks the complete mounted set against this export.
        for primary, row in primaries.items():
            if primary in generations:
                row["secondary_index_version"] = 1
        for primary, path, identity in sorted(
            secondary_members(generations, primaries)
        ):
            _, digest = pin_inventory_file(
                path, generations[path], self.secondary_files
            )
            parent = primaries[primary]
            copies.append(
                dict(
                    **identity,
                    ref=parent["ref"] + "/" + str(path.relative_to(primary)),
                    path=str(path),
                    sha256=digest,
                    envelope=parent["path"],
                    envelope_sha256=parent["sha256"],
                    owner=parent["owner"],
                    recovery_profile=parent["recovery_profile"],
                )
            )

    def finish(self):
        self.retained.finish()
        if not current_generations(self.inputs.items()):
            raise ValueError("vector recovery inputs changed during replica collection")


@_stable_index_scan
def collect(
    binary, primary, owner, ring, *, profile=None, ref_prefix="", retained=None
):
    if not primary.is_absolute() or primary.resolve(strict=True) != primary:
        raise ValueError("expected a physical absolute primary path")
    envelope = primary / "directory.key"
    digest = file_sha256(envelope).hex()
    common = dict(owner=owner)
    if profile is not None:
        common["recovery_profile"] = profile
    copies = [
        dict(
            common,
            ref=ref_prefix + "directory.key",
            format="directory_key",
            path=str(envelope),
            sha256=digest,
        )
    ]
    marker = inherited_journal_marker(envelope)
    if not path_absent(marker) and path_absent(marker.with_name("directory.key")):
        if marker.stat().st_size != 64:
            raise ValueError("invalid inherited journal marker")
        copies[0]["inherited_journal_marker_sha256"] = file_sha256(marker).hex()
    files = native_vector_files(primary)
    linked = {}
    empty_active = set()
    rows = {}
    for path, identity in sorted(files.items()):
        item = dict(
            common,
            **identity,
            ref=ref_prefix + str(path.relative_to(primary)),
            path=str(path),
            envelope=str(envelope),
            envelope_sha256=digest,
        )
        if identity.get("kind", "").startswith("hbc_posting"):
            if path.parents[2].name != "indexes":
                raise ValueError(f"unknown posting index owner: {path}")
            item["index_name"] = path.parents[1].name
        rows[path] = item
        if identity["format"] != "directory_index_control":
            continue
        report = _probe(binary, primary, owner, ring, item, "index-control")
        item["sha256"] = report["sha256"]
        for member, descriptor in checkpoint_members(
            path, identity, report, include_empty_active=True
        ):
            if descriptor.get("committed_bytes") == 0:
                empty_active.add(member)
                continue
            if member not in files:
                raise ValueError(f"missing vector checkpoint member: {member}")
            linked[member] = (item["ref"], descriptor)
    if not any(row["format"] == "directory_index_control" for row in rows.values()):
        raise ValueError("missing vector checkpoint")
    for path, item in rows.items():
        if path in linked:
            item["control_ref"] = linked[path][0]
        if item["format"] == "directory_index_wal":
            if path not in linked:
                if not path.stat().st_size:
                    continue
                if path in empty_active:
                    raise ValueError(f"active vector WAL needs writer recovery: {path}")
                if retained is None:
                    raise ValueError(
                        f"retained WAL needs independent commit evidence: {path}"
                    )
                length = retained.boundary(binary, primary, owner, ring, item)
            else:
                length = linked[path][1]["committed_bytes"]
            # A later append cannot acquire a commitment from a prefix scan.
            item["committed_bytes"] = length
            report = _probe(
                binary,
                primary,
                owner,
                ring,
                item,
                "index-wal",
                str(item["generation"]),
                str(length),
            )
            if (
                type(report.get("committed_bytes")) is not int
                or report["committed_bytes"] != length
                or type(report.get("generation")) is not int
                or report.get("generation") != item["generation"]
                or "checkpoint_prefix" in report
            ):
                raise ValueError("expected exact WAL extent")
            item["sha256"] = report["sha256"]
        elif "sha256" not in item:
            item["sha256"] = file_sha256(path).hex()
        copies.append(item)
    manifest = {"version": 1, "copies": copies}
    inventory(json.dumps(manifest))
    return manifest


def _probe(binary, primary, owner, ring, item, command, *args):
    name = item.get("index_name")
    report = _verify_index_file(
        binary,
        primary,
        owner,
        ring,
        name,
        command,
        Path(item["path"]),
        item["kind"],
        *args,
        *(("--index-name", name) if name else ()),
    )
    if (
        report["kind"] != item["kind"]
        or report["envelope_sha256"] != item["envelope_sha256"]
    ):
        raise ValueError("vector receipt differs from physical owner")
    return report


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--antfly", type=Path, required=True)
    parser.add_argument("--primary", type=Path, required=True)
    parser.add_argument("--owner", required=True)
    parser.add_argument("--keyring", type=Path, required=True)
    parser.add_argument("--recovery-profile")
    parser.add_argument("--ref-prefix", default="")
    RetainedWals.add_arguments(parser)
    args = parser.parse_args()
    try:
        retained = RetainedWals(args.retained_vector_wal)
        result = collect(
            args.antfly,
            args.primary,
            args.owner,
            args.keyring,
            profile=args.recovery_profile,
            ref_prefix=args.ref_prefix,
            retained=retained,
        )
        retained.finish()
    except (OSError, ValueError, RuntimeError, subprocess.SubprocessError) as error:
        parser.error(str(error))
    json.dump(result, sys.stdout, indent=2)
    print()


if __name__ == "__main__":
    main()
