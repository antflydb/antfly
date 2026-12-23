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
import subprocess
import sys

from recovery.encrypted_indexes import (
    _stable_index_scan,
    _verify_index_file,
    file_sha256,
    native_vector_files,
)
from recovery.index_controls import checkpoint_members, native_member
from recovery.evidence import inherited_journal_marker
from recovery.generations import path_absent, current_generations, recovery_generation
from verify_retained_backup_keys import inventory, load_recovery_profiles


class ReplicaVectors:
    """Attach checkpoint-bound members to the physical primary of each replica."""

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

    def __init__(self, binary, profiles):
        if (binary is None) != (profiles is None):
            raise ValueError("supply --antfly and --keyring-profiles together")
        self.binary = binary
        self.inputs = {}
        self.profiles = {}
        if binary is not None:
            self.profiles, config = load_recovery_profiles(profiles, {"keyring"})
            self.inputs.update([recovery_generation(binary), config])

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
                profile=profile,
                ref_prefix=row["ref"] + "/",
            )["copies"]
            if dict(parent, ref=row["ref"]) != row:
                raise ValueError("vector primary differs from replica enrollment")
            copies.extend(members)

    def finish(self):
        if not current_generations(self.inputs.items()):
            raise ValueError("vector recovery inputs changed during replica collection")


@_stable_index_scan
def collect(binary, primary, owner, ring, *, profile=None, ref_prefix=""):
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
        for member, descriptor in checkpoint_members(path, identity, report):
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
                raise ValueError(
                    f"retained WAL needs independent commit evidence: {path}"
                )
            # A later append cannot acquire a commitment from a prefix scan.
            length = item["committed_bytes"] = linked[path][1]["committed_bytes"]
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
    args = parser.parse_args()
    try:
        result = collect(
            args.antfly,
            args.primary,
            args.owner,
            args.keyring,
            profile=args.recovery_profile,
            ref_prefix=args.ref_prefix,
        )
    except (OSError, ValueError, RuntimeError, subprocess.SubprocessError) as error:
        parser.error(str(error))
    json.dump(result, sys.stdout, indent=2)
    print()


if __name__ == "__main__":
    main()
