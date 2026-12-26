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

"""Inventory vectors, secondary indexes and inherited journals of a stopped primary."""

import argparse
import json
from pathlib import Path
import re
import subprocess
import sys

from recovery.native import native_report, verify_directory_control
from recovery.authority import load_recovery_profiles
from recovery.encrypted_indexes import (
    _stable_index_scan,
    _verify_index_file,
    file_sha256,
    native_vector_files,
    partition_vector_files,
)
from recovery.index_controls import (
    REPAIR,
    SECONDARY_INDEX_VERSION,
    check_detached_indexes,
    checkpoint_members,
    has_checkpoint_probe,
    journal_envelopes,
    secondary_members,
)
from recovery.envelope_rotation import table_control_inventory
from recovery.evidence import inherited_journal_marker, pin_inventory_file
from recovery.generations import path_absent, current_generations, recovery_generation
from recovery.retained_inventory import (
    inventory,
    directory_envelope_members,
)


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

        ReplicaIndexes.add_retained_arguments(parser)

    @staticmethod
    def add_retained_arguments(parser):
        RetainedWals.add_arguments(parser)
        parser.add_argument(
            "--retained-index-checkpoint",
            action="append",
            nargs=3,
            default=[],
            metavar=("FILE", "SHA256", "SEQUENCE"),
            help="pin a retained index checkpoint outside the active manifest",
        )

    def __init__(self, binary, profiles, retained_wals=(), retained_checkpoints=()):
        self.checkpoints = {}
        for name, digest, sequence in retained_checkpoints:
            path = Path(name).absolute()
            if (
                path in self.checkpoints
                or not re.fullmatch("[0-9a-f]{64}", digest)
                or not re.fullmatch("0|[1-9][0-9]{0,19}", sequence)
                or int(sequence) >= 2**64
            ):
                raise ValueError("invalid or duplicate historical index checkpoint")
            self.checkpoints[path] = (digest, int(sequence))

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
    def for_keyring(
        cls, binary, profile, ring, retained_wals=(), retained_checkpoints=()
    ):
        """Use a single already approved keyring for a stopped primary cohort."""
        result = cls(None, None, retained_wals, retained_checkpoints)
        result.binary = binary
        result.inputs.update([recovery_generation(binary)])
        result.add_keyring(profile, ring)
        return result

    def add_keyring(self, profile, ring):
        """Bind an additional approved recovery profile before inventory starts."""
        if not isinstance(profile, str) or not profile.strip():
            raise ValueError("expected a recovery profile name")
        if profile in self.profiles:
            raise ValueError("duplicate recovery profile")
        if ring not in self.inputs:
            self.inputs.update([recovery_generation(ring)])
        self.profiles[profile] = {"keyring": ring}

    def extend(
        self,
        copies,
        generations,
        primaries,
        *,
        envelopes=None,
        authenticated_controls=None,
    ):
        # A frozen archive below a live table owns an independent key.
        # Rewalking the parent per key would also probe its nested children
        # under the live owner and duplicate the same physical members.
        grouped = partition_vector_files(generations, primaries)
        for primary, files in sorted(grouped.items()):
            if all(
                item["format"] == "directory_index_wal" and not generations[path][2]
                for path, item in files.items()
            ):
                continue
            row = primaries[primary]
            profile = row["recovery_profile"]
            if profile not in self.profiles:
                raise ValueError(
                    f"vector inventory requires --antfly and --keyring-profiles with profile {profile}"
                )
            ring = self.profiles[profile]["keyring"]
            if ring not in self.inputs:
                self.inputs.update([recovery_generation(ring)])
            envelope_root = Path(row["path"]).parent
            if envelope_root != primary and envelope_root != primary / "primary-lsm":
                raise ValueError("vector primary differs from replica enrollment")
            parent, *members = _collect_vectors(
                self.binary,
                primary,
                row["owner"],
                ring,
                sealed=envelope_root != primary,
                files=files,
                retained=self.retained,
                profile=profile,
                ref_prefix=row["ref"] + "/",
            )["copies"]
            if dict(parent, ref=row["ref"]) != row:
                raise ValueError("vector primary differs from replica enrollment")
            copies.extend(members)

        self.extend_secondary(copies, generations, primaries, envelopes=envelopes)

        # Every mutable table joins the same physical inventory as its indexes.
        # A stopped rotation already pinned and authenticated these controls.
        for primary, envelope in primaries.items():
            if primary in generations:
                copies.extend(table_control_inventory(envelope, authenticated_controls))

    def extend_secondary(self, copies, generations, primaries, *, envelopes=None):
        # Bind every secondary member to the same approved primary as its
        # vector siblings. The independent retention audit authenticates the
        # payloads and checks the complete mounted set against this export.
        for primary, row in primaries.items():
            if primary in generations:
                row["secondary_index_version"] = SECONDARY_INDEX_VERSION
        # Fleet collectors already know the envelopes for this scan. Avoid
        # revisiting every file from every previously collected voter.
        independent = journal_envelopes(
            Path(), copies if envelopes is None else envelopes, primaries
        )
        for primary in primaries:
            store = primary / "change_journal"
            if store / "directory.key" in generations and store not in independent:
                raise ValueError("missing independent journal envelope and owner")
        for primary, path, identity in sorted(
            secondary_members(generations, primaries, independent)
        ):
            parent = (
                independent[primary] if primary in independent else primaries[primary]
            )
            if identity["format"] == "directory_index_checkpoint":
                digest = self.sealed_digest(path, parent, identity)
                manifest = path / "manifest.bin"
                identity["manifest_sha256"] = pin_inventory_file(
                    manifest, generations[manifest], self.secondary_files
                )[1]
            else:
                _, digest = pin_inventory_file(
                    path, generations[path], self.secondary_files
                )
            if identity.get("kind") == "unlogged_protection":
                verify_directory_control(
                    self.binary,
                    path,
                    parent["path"],
                    parent["owner"],
                    self.sealed_ring(parent),
                    identity["kind"],
                    digest,
                    parent["sha256"],
                )
            if (
                identity.get("kind") == "leann_graph"
                and Path(parent["path"]).parent.name == "primary-lsm"
            ):
                identity["artifact_id"] = self.sealed_graph_id(
                    path, parent, identity["index_name"], digest
                )
            if identity.get("kind") == "checkpoint" and "sequence" not in identity:
                pin = self.checkpoints.pop(path, None)
                if pin is None or pin[0] != digest:
                    raise ValueError(
                        f"missing or changed retained index checkpoint: {path}"
                    )
                identity["sequence"] = pin[1]
            copies.append(
                dict(
                    **identity,
                    ref=parent["ref"] + "/" + str(path.relative_to(primary)),
                    path=str(path),
                    sha256=digest,
                    envelope=parent["path"],
                    envelope_sha256=parent["sha256"],
                    owner=parent["owner"],
                    **(
                        {"recovery_profile": parent["recovery_profile"]}
                        if "recovery_profile" in parent
                        else {}
                    ),
                )
            )

    def sealed_graph_id(self, path, parent, name, digest):
        # Native snapshots use leann.store for both writer roles. Match the
        # archive inspector's two authenticated identities, then pin exactly
        # one for subsequent verification. Live paths retain fixed IDs.
        ring = self.sealed_ring(parent)
        for role in (0, 1):
            try:
                report = native_report(
                    [
                        self.binary,
                        "storage",
                        "verify-directory-index-artifact",
                        path,
                        parent["path"],
                        parent["owner"],
                        ring,
                        "leann_graph",
                        str(role),
                        name,
                    ],
                    120,
                )
            except subprocess.CalledProcessError as exc:
                if exc.returncode == 1 and role == 0:
                    continue
                raise
            if (
                report.get("format") != "directory_index_artifact"
                or report.get("kind") != "leann_graph"
                or type(report.get("artifact_id")) is not int
                or report["artifact_id"] != role
                or report.get("index_name") != name
                or report.get("index_cipher") != "aes256-gcm"
                or report.get("sha256") != digest
                or report.get("envelope_sha256") != parent["sha256"]
            ):
                raise ValueError("sealed graph differs from physical owner")
            return role

    def sealed_ring(self, parent):
        profile = parent.get("recovery_profile")
        if self.binary is None or profile not in self.profiles:
            raise ValueError("sealed index checkpoint needs CLI and recovery profile")
        ring = self.profiles[profile]["keyring"]
        if ring not in self.inputs:
            self.inputs.update([recovery_generation(ring)])
        return ring

    def sealed_digest(self, path, parent, identity):
        ring = self.sealed_ring(parent)
        report = native_report(
            [
                self.binary,
                "storage",
                "verify-directory-index-checkpoint",
                path,
                parent["path"],
                parent["owner"],
                ring,
                "--lsm-scope",
                identity["lsm_scope"],
                "--index-name",
                identity["index_name"],
            ],
            120,
        )
        if (
            any(report.get(k) != v for k, v in identity.items())
            or report.get("envelope_sha256") != parent["sha256"]
            or report.get("manifest_cipher") != "aes256-gcm"
        ):
            raise ValueError("sealed checkpoint differs from physical owner")
        return report["sha256"]

    def finish(self):
        if self.checkpoints:
            raise ValueError("unused historical index checkpoint")
        self.retained.finish()
        if not current_generations(self.inputs.items()):
            raise ValueError("vector recovery inputs changed during replica collection")


def collect(
    binary,
    primary,
    owner,
    ring,
    *,
    profile=None,
    ref_prefix="",
    retained=None,
    retained_checkpoints=(),
    journal_owner=None,
    journal_profile=None,
):
    """A standalone vector audit carries the same secondary cut as a voter."""
    indexes = ReplicaIndexes(None, None, retained_checkpoints=retained_checkpoints)
    indexes.binary = binary
    indexes.profiles = {profile: {"keyring": ring}}
    if journal_profile is not None:
        # Standalone collection accepts one local ring. Recovery profile
        # names select the independently configured rings during audit.
        indexes.profiles[journal_profile] = {"keyring": ring}
    return _collect_vectors(
        binary,
        primary,
        owner,
        ring,
        profile=profile,
        ref_prefix=ref_prefix,
        retained=retained,
        standalone=indexes,
        journal_owner=journal_owner,
        journal_profile=journal_profile,
    )


@_stable_index_scan
def _collect_vectors(
    binary,
    primary,
    owner,
    ring,
    *,
    profile=None,
    ref_prefix="",
    retained=None,
    sealed=False,
    files=None,
    standalone=None,
    journal_owner=None,
    journal_profile=None,
):
    if not primary.is_absolute() or primary.resolve(strict=True) != primary:
        raise ValueError("expected a physical absolute primary path")
    key_root = primary / "primary-lsm" if sealed else primary
    envelope = key_root / "directory.key"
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
    if files is None:
        files = native_vector_files(primary)
    linked = {}
    empty_active = set()
    active = set()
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
        rows[path] = item
        if identity["format"] != "directory_index_control":
            continue
        report = _probe(binary, key_root, owner, ring, item, "index-control")
        item["sha256"] = report["sha256"]
        if item["kind"] == "hbc_posting":
            marker = path.with_name("AUTHORITY")
            if not path_absent(marker):
                if (
                    marker.lstat().st_size != 32
                    or report.get("authority_sha256") != file_sha256(marker).hex()
                ):
                    raise ValueError(
                        "posting authority differs from authenticated control"
                    )
                item["authority_sha256"] = report["authority_sha256"]
            elif "authority_sha256" in report:
                raise ValueError("posting authority disappeared during verification")
        for member, descriptor in checkpoint_members(
            path, identity, report, include_empty_active=True
        ):
            if (
                "committed_bytes" in descriptor
                and descriptor["generation"] == report["active_extent"]["generation"]
            ):
                active.add(member)
            if descriptor.get("committed_bytes") == 0:
                empty_active.add(member)
                continue
            if member not in files:
                raise ValueError(f"missing vector checkpoint member: {member}")
            linked[member] = (item["ref"], descriptor)
    if rows and not any(
        row["format"] == "directory_index_control" for row in rows.values()
    ):
        raise ValueError("missing vector checkpoint")
    for path, item in rows.items():
        if path in linked:
            item["control_ref"] = linked[path][0]
        elif (
            sealed
            and item["format"] in ("directory_index_artifact", "directory_index_wal")
            and path not in empty_active
        ):
            raise ValueError(f"unreferenced sealed vector member: {path}")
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
            probe = (
                binary,
                key_root,
                owner,
                ring,
                item,
                "index-wal",
                str(item["generation"]),
            )
            try:
                report = _probe(*probe, str(length))
            except subprocess.CalledProcessError:
                # Diagnose only. A prefix probe can never produce an inventory
                # receipt, even if another process just published a new cut.
                if path in active:
                    physical = _probe(*probe, "--checkpoint-prefix", str(length))
                    if (
                        physical.get("checkpoint_prefix") == length
                        and physical.get("checkpoint_at_eof") is False
                        and "committed_bytes" not in physical
                    ):
                        raise ValueError(
                            f"active vector WAL needs writer recovery: {path}"
                        ) from None
                raise
            if (
                type(report.get("committed_bytes")) is not int
                or report["committed_bytes"] != length
                or type(report.get("generation")) is not int
                or report.get("generation") != item["generation"]
                or has_checkpoint_probe(report)
            ):
                raise ValueError("expected exact WAL extent")
            item["sha256"] = report["sha256"]
        elif "sha256" not in item:
            item["sha256"] = file_sha256(path).hex()
        copies.append(item)
    if standalone is not None:
        generations = directory_envelope_members(primary)[2]
        if journal_owner is not None:
            key = marker.with_name("directory.key")
            if not journal_owner.strip() or key not in generations:
                raise ValueError("expected independent journal envelope and owner")
            journal = dict(
                common,
                ref=ref_prefix + "change_journal/directory.key",
                format="directory_key",
                owner=journal_owner,
                path=str(key),
                sha256=file_sha256(key).hex(),
            )
            if journal_profile is not None:
                journal["recovery_profile"] = journal_profile
            copies.append(journal)
        elif journal_profile is not None:
            raise ValueError("journal profile requires an independent journal owner")
        standalone.extend_secondary(copies, generations, {primary: copies[0]})
        standalone.finish()
    if len(copies) == 1:
        raise ValueError("missing secondary index or inherited journal")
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


def collect_sealed_indexes(binary, primary, owner, ring, profile, ref_prefix):
    """Attach a native snapshot's sibling indexes to its archived primary key."""
    if primary.name != "primary-lsm" or not primary.is_absolute() or not owner.strip():
        raise ValueError("expected a physical native primary-lsm checkpoint and owner")
    root = primary.parent
    snapshot = directory_envelope_members(root, track_payloads=True)
    envelopes, required, generations, _ = snapshot
    envelope = primary / "directory.key"
    if (
        envelopes != {envelope}
        or not required <= envelopes
        or (root / "indexes" not in generations and root / REPAIR not in generations)
    ):
        raise ValueError("expected one sealed index owner")
    check_detached_indexes(root, generations)
    indexes = ReplicaIndexes.for_keyring(binary, profile, ring)
    _, digest = pin_inventory_file(envelope, generations[envelope], {})
    row = dict(
        ref=ref_prefix + "primary-lsm/directory.key",
        format="directory_key",
        path=str(envelope),
        owner=owner,
        recovery_profile=profile,
        sha256=digest,
    )
    copies = [row]
    indexes.extend(copies, generations, {root: row})
    indexes.finish()
    if len(copies) == 1 or any(
        item["format"]
        not in (
            "directory_index_checkpoint",
            "directory_index_control",
            "directory_source_control",
            "directory_index_wal",
        )
        and item.get("kind")
        not in (
            "index_repair",
            "text_segment",
            "leann_graph",
            "hbc_posting_segment",
            "exact_vector_block",
            "source_vector_block",
        )
        for item in copies[1:]
    ):
        raise ValueError("expected sealed secondary index files")
    if directory_envelope_members(root, track_payloads=True) != snapshot:
        raise ValueError("sealed index generation changed")
    manifest = dict(version=1, copies=copies)
    inventory(json.dumps(manifest))
    return manifest


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--antfly", type=Path, required=True)
    parser.add_argument("--primary", type=Path, required=True)
    parser.add_argument("--owner", required=True)
    parser.add_argument("--keyring", type=Path, required=True)
    parser.add_argument("--recovery-profile")
    parser.add_argument(
        "--journal-owner", help="owner of an independently wrapped live change journal"
    )
    parser.add_argument(
        "--journal-recovery-profile", help="defaults to the primary recovery profile"
    )
    parser.add_argument("--ref-prefix", default="")
    parser.add_argument(
        "--sealed-indexes",
        action="store_true",
        help="collect native snapshot indexes beside primary-lsm",
    )
    ReplicaIndexes.add_retained_arguments(parser)
    args = parser.parse_args()
    try:
        if args.sealed_indexes:
            if (
                args.retained_vector_wal
                or args.retained_index_checkpoint
                or args.journal_owner is not None
                or args.journal_recovery_profile is not None
                or not args.recovery_profile
            ):
                parser.error(
                    "sealed indexes require a named profile and no live WAL, checkpoint or journal options"
                )
            result = collect_sealed_indexes(
                args.antfly,
                args.primary,
                args.owner,
                args.keyring,
                args.recovery_profile,
                args.ref_prefix,
            )
            print(json.dumps(result, indent=2))
            return
        retained = RetainedWals(args.retained_vector_wal)
        result = collect(
            args.antfly,
            args.primary,
            args.owner,
            args.keyring,
            profile=args.recovery_profile,
            ref_prefix=args.ref_prefix,
            retained=retained,
            retained_checkpoints=args.retained_index_checkpoint,
            journal_owner=args.journal_owner,
            journal_profile=args.journal_recovery_profile,
        )
        retained.finish()
    except (OSError, ValueError, RuntimeError, subprocess.SubprocessError) as error:
        parser.error(str(error))
    json.dump(result, sys.stdout, indent=2)
    print()


if __name__ == "__main__":
    main()
