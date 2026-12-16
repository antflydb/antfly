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

"""Stage one authenticated native repository generation for an isolated restore."""

import argparse
import hashlib
import json
import re
import shutil
import sys
from pathlib import Path

from verify_retained_backup_keys import (
    MAX_REPOSITORY_MANIFEST_BYTES,
    current_generations,
    inventory,
    load_recovery_profiles,
    native_objects,
    recovery_generation,
    unique_fields,
    verify_native_repository,
)


def read_pinned(path, observed, limit):
    observed.append(recovery_generation(path))
    with path.open("rb") as stream:
        raw = stream.read(limit + 1)
    if len(raw) > limit:
        raise ValueError("recovery metadata too large")
    return raw


def canonical(value):
    return json.dumps(value, separators=(",", ":"), allow_nan=False).encode()


def publication(root, digest, manifest, reference, observed):
    backup_id = manifest["backup_id"]
    if not re.fullmatch(r"[a-zA-Z0-9_.-]{1,128}", backup_id) or backup_id in (
        ".",
        "..",
    ):
        raise ValueError("invalid backup ID")
    seal = read_pinned(root / "seals" / digest, observed, 65536)
    if seal != canonical(
        dict(
            schema_version=1,
            manifest_sha256=digest,
            blob_count=len(manifest["blobs"]),
            representation="portable",
        )
    ):
        raise ValueError("incomplete generation")
    raw = read_pinned(reference or root / "refs" / backup_id, observed, 65536)
    ref = json.loads(raw, object_pairs_hook=unique_fields)
    generation, updated = ref["generation"], ref["updated_at_unix_ns"]
    if (
        type(generation) is not int
        or not 0 < generation < 2**64
        or type(updated) is not int
        or not -(2**127) <= updated < 2**127
        or raw
        != canonical(
            dict(
                schema_version=1,
                backup_id=backup_id,
                manifest_sha256=digest,
                generation=generation,
                updated_at_unix_ns=updated,
            )
        )
    ):
        raise ValueError("ref does not publish this manifest")
    return raw, seal


def stage(args):
    observed = []
    raw = read_pinned(args.inventory, observed, MAX_REPOSITORY_MANIFEST_BYTES)
    if hashlib.sha256(raw).hexdigest() != args.inventory_sha256:
        raise ValueError("inventory changed")
    (copy,) = (
        item
        for item in inventory(raw)
        if item["ref"] == args.ref
        and item["format"] == "native_repository"
        and "disposition" not in item
    )
    args.native_profiles = {}
    if args.native_recovery_profiles is not None:
        args.native_profiles, args.native_profiles_generation = load_recovery_profiles(
            args.native_recovery_profiles,
            {"catalog_keyring", "shard_keyring", "policy"},
        )
    if "recovery_profile" in copy:
        if copy["recovery_profile"] not in args.native_profiles:
            raise ValueError("missing recovery profile")
    elif not (args.native_catalog_keyring and args.archive_keyring):
        raise ValueError("missing recovery keyring")
    root = args.inventory.parent / copy["path"]
    digest = copy["sha256"]
    encoded = read_pinned(
        root / "manifests" / digest, observed, MAX_REPOSITORY_MANIFEST_BYTES
    )
    if hashlib.sha256(encoded).hexdigest() != digest:
        raise ValueError("manifest changed")
    manifest = json.loads(encoded, object_pairs_hook=unique_fields)
    objects = native_objects(manifest)
    ref, seal = publication(root, digest, manifest, args.reference_file, observed)
    signature = read_pinned(
        args.inventory.parent / copy["signature_set"], observed, 65536
    )
    destination = args.destination.absolute()
    # Never merge into an existing or live repository. The private destination
    # has no published ref until the complete staged copy authenticates.
    destination.mkdir(mode=0o700)
    try:
        for name in ("manifests", "seals", "blobs/sha256"):
            (destination / name).mkdir(parents=True)
        (destination / "manifests" / digest).write_bytes(encoded)
        staged_seal = destination / "seals" / digest
        staged_seal.write_bytes(seal)
        observed.append(recovery_generation(staged_seal))
        pending = destination / "signature.pending"
        pending.write_bytes(signature)
        for obj in objects:
            relative = Path("blobs/sha256") / obj["content_sha256"]
            source = root / relative
            observed.append(recovery_generation(source))
            size = obj["logical_size_bytes"]
            if type(size) is not int or size <= 0 or source.stat().st_size != size:
                raise ValueError("invalid object length")
            if args.max_input_bytes is not None and size > args.max_input_bytes:
                raise ValueError("archive exceeds configured limit")
            with (
                source.open("rb") as reader,
                (destination / relative).open("xb") as writer,
            ):
                remaining = size
                while remaining:
                    chunk = reader.read(min(remaining, 1024 * 1024))
                    if not chunk:
                        raise ValueError("short object")
                    writer.write(chunk)
                    remaining -= len(chunk)
        # Reuse the retirement verifier on the destination, including the
        # trusted policy, both signatures and every authenticated AFE stream.
        verified = {}
        report = verify_native_repository(
            {**copy, "signature_set": str(pending)}, args, destination, verified, {}
        )
        if report["status"] != "verified" or not current_generations(
            observed + verified[args.ref]
        ):
            raise ValueError("unverified recovery inputs")
        generation = report["manifest_policy_generation"]
        attestation = destination / "attestations/v1" / str(generation)
        attestation.mkdir(parents=True)
        pending.rename(attestation / digest)
        refs = destination / "refs"
        refs.mkdir()
        unpublished = destination / "ref.pending"
        unpublished.write_bytes(ref)
        unpublished.rename(refs / manifest["backup_id"])
        return {
            "version": 1,
            "status": "staged",
            "ref": args.ref,
            "inventory_sha256": args.inventory_sha256,
            "manifest_sha256": digest,
            "backup_id": manifest["backup_id"],
            "manifest_policy_generation": generation,
            "verified_object_count": report["verified_object_count"],
        }
    except BaseException:
        shutil.rmtree(destination)
        raise


def main(argv=None):
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("inventory", type=Path)
    parser.add_argument("--inventory-sha256", required=True)
    parser.add_argument("--ref", required=True)
    for field in ("destination", "antfly", "manifest-openssl-library"):
        parser.add_argument("--" + field, type=Path, required=True)
    for field in (
        "reference-file",
        "archive-keyring",
        "native-catalog-keyring",
        "native-recovery-profiles",
    ):
        parser.add_argument("--" + field, type=Path)
    parser.add_argument(
        "--timeout", type=int, default=900, help="Authentication timeout in seconds"
    )
    parser.add_argument("--max-input-bytes", type=int)
    parser.add_argument("--max-expanded-bytes", type=int)
    parser.set_defaults(retiring_keys=())
    try:
        report = stage(parser.parse_args(argv))
    except (OSError, ValueError, KeyError, TypeError, OverflowError, RecursionError):
        print("Native recovery staging unverified", file=sys.stderr)
        return 2
    print(json.dumps(report, sort_keys=True))
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
