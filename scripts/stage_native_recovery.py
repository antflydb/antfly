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

"""Stage authenticated native repository generations for an isolated restore."""

import argparse
import hashlib
import json
import re
import shutil
import sys
from pathlib import Path

from recovery.authority import (
    load_recovery_profiles,
    open_pinned,
    pin_file,
    read_pinned,
)
from recovery.native import generation_digest
from recovery.manifest_trust import attestation_path
from recovery.generations import current_generations, recovery_generation
from recovery.evidence import unique_fields
from recovery.retained_inventory import (
    inventory,
)
from recovery.repository import (
    MAX_REPOSITORY_MANIFEST_BYTES,
    native_objects,
    verify_native_repository,
)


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
    copies = {
        item["ref"]: item
        for item in inventory(raw)
        if item["format"] == "native_repository" and "disposition" not in item
    }
    refs = args.ref
    if len(set(refs)) != len(refs) or (len(refs) > 1 and args.reference_file):
        raise ValueError("duplicate or ambiguous generation selection")
    # The engine's active and retained verifier policies share one repository
    # identity. A common filesystem root alone cannot establish that identity.
    if (
        len(
            {
                (copies[ref]["path"], copies[ref]["manifest_trust"]["repository_id"])
                for ref in refs
            }
        )
        != 1
    ):
        raise ValueError("stage each repository independently")
    args.native_profiles = {}
    if args.native_recovery_profiles is not None:
        args.native_profiles, args.native_profiles_generation = load_recovery_profiles(
            args.native_recovery_profiles,
            {"catalog_keyring", "shard_keyring", "policy"},
        )
    destination = args.destination.absolute()
    destination.mkdir(mode=0o700)
    try:
        for name in (
            "manifests",
            "seals",
            "blobs/sha256",
            "signatures.pending",
            "refs.pending",
        ):
            (destination / name).mkdir(parents=True)
        copied, blob_reports = set(), {}
        results = [
            stage_generation(
                args, copies[ref], destination, observed, copied, blob_reports
            )
            for ref in refs
        ]
        if not current_generations(observed):
            raise ValueError("recovery inputs changed")
        for result in results:
            digest = result["manifest_sha256"]
            attestation = destination / attestation_path(
                result["manifest_policy_generation"], digest
            )
            attestation.parent.mkdir(parents=True, exist_ok=True)
            (destination / "signatures.pending" / digest).rename(attestation)
        (destination / "signatures.pending").rmdir()
        # Publish the whole set in one directory rename. No restore can
        # resolve an earlier ref while a later signature is still pending.
        (destination / "refs.pending").rename(destination / "refs")
        if len(results) == 1:
            return results[0]
        return {
            "version": 1,
            "status": "staged",
            "inventory_sha256": args.inventory_sha256,
            "blob_count": len(copied),
            "generations": results,
        }
    except BaseException:
        shutil.rmtree(destination)
        raise


def stage_generation(args, copy, destination, observed, copied, blob_reports):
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
    # Exclusive creation also catches backup IDs that collide on the
    # destination filesystem, including case-insensitive volumes.
    unpublished = destination / "refs.pending" / manifest["backup_id"]
    with unpublished.open("xb") as writer:
        writer.write(ref)
    observed.append(recovery_generation(unpublished))
    (destination / "manifests" / digest).write_bytes(encoded)
    staged_seal = destination / "seals" / digest
    staged_seal.write_bytes(seal)
    observed.append(recovery_generation(staged_seal))
    pending = destination / "signatures.pending" / digest
    pending.write_bytes(signature)
    for obj in objects:
        relative = Path("blobs/sha256") / obj["content_sha256"]
        source = root / relative
        pins = pin_file(source)
        observed.extend(pins)
        size = obj["logical_size_bytes"]
        if type(size) is not int or size <= 0 or pins[0][1][2] != size:
            raise ValueError("invalid object length")
        if args.max_input_bytes is not None and size > args.max_input_bytes:
            raise ValueError("archive exceeds configured limit")
        if relative in copied:
            continue
        copied.add(relative)
        with (
            open_pinned(pins) as (reader, _),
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
        {**copy, "signature_set": str(pending)},
        args,
        destination,
        verified,
        blob_reports,
    )
    if report["status"] != "verified":
        raise ValueError("unverified recovery inputs")
    observed.extend(verified[copy["ref"]])
    # Use the verified blob digests. Shared shards need no additional reads.
    policy = report["manifest_policy_generation"]
    publication_files = {
        "refs/" + manifest["backup_id"]: ref,
        "seals/" + digest: seal,
        attestation_path(policy, digest): signature,
    }
    members = {
        name: {"size_bytes": len(raw), "sha256": hashlib.sha256(raw).hexdigest()}
        for name, raw in publication_files.items()
    }
    members["manifests/" + digest] = {"size_bytes": len(encoded), "sha256": digest}
    for obj in objects:
        content = obj["content_sha256"]
        members["blobs/sha256/" + content] = {
            "size_bytes": obj["logical_size_bytes"],
            "sha256": content,
        }
    return {
        "version": 1,
        "status": "staged",
        "ref": copy["ref"],
        "inventory_sha256": args.inventory_sha256,
        "manifest_sha256": digest,
        "generation_sha256": generation_digest(members),
        "backup_id": manifest["backup_id"],
        "manifest_policy_generation": report["manifest_policy_generation"],
        "manifest_trust": report["manifest_trust"],
        "verified_object_count": report["verified_object_count"],
    }


def main(argv=None):
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("inventory", type=Path)
    parser.add_argument("--inventory-sha256", required=True)
    parser.add_argument(
        "--ref",
        required=True,
        action="append",
        help="inventory reference (repeat for distinct backup IDs from one repository)",
    )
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
