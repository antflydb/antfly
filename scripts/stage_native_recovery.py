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
import sys
from pathlib import Path

from recovery.authority import (
    load_recovery_profiles,
    pin_file,
    pin_executable,
    read_pinned,
)
from recovery.staging import NativeStage
from recovery.native import generation_digest, publication_reference, publication_seal
from recovery.manifest_trust import attestation_path
from recovery.generations import current_generations, recovery_generation
from recovery.evidence import unique_fields
from recovery.retained_inventory import (
    inventory,
)
from recovery.repository import (
    MAX_REPOSITORY_MANIFEST_BYTES,
    native_authorities,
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
    if seal != publication_seal(digest, len(manifest["blobs"])):
        raise ValueError("incomplete generation")
    raw = read_pinned(reference or root / "refs" / backup_id, observed, 65536)
    ref = json.loads(raw, object_pairs_hook=unique_fields)
    revision = {key: ref[key] for key in ("generation", "updated_at_unix_ns")}
    if raw != publication_reference(backup_id, digest, revision):
        raise ValueError("ref does not publish this manifest")
    return raw, seal, revision


def stage(args):
    observed = []
    raw = read_pinned(args.inventory, observed, MAX_REPOSITORY_MANIFEST_BYTES)
    if hashlib.sha256(raw).hexdigest() != args.inventory_sha256:
        raise ValueError("inventory changed")
    selected = set(args.ref)
    copies = {
        item["ref"]: item
        for item in inventory(raw)
        if item["ref"] in selected
        and item["format"] == "native_repository"
        and "disposition" not in item
    }
    del raw
    refs = args.ref
    if len(selected) != len(refs) or (len(refs) > 1 and args.reference_file):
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
        observed.append(args.native_profiles_generation)
    cli = pin_executable(args.antfly)
    observed.extend(cli)
    args.antfly = cli[-1][0]
    authorities = {
        path for ref in refs for path in native_authorities(copies[ref], args)
    }
    if None in authorities:
        raise ValueError("missing native recovery configuration")
    for path in authorities:
        observed.extend(pin_file(path))
    destination = args.destination.absolute()
    plan = hashlib.sha256(
        canonical(
            [
                args.inventory_sha256,
                refs,
                str(args.reference_file.absolute()) if args.reference_file else None,
            ]
        )
    ).hexdigest()
    workspace = NativeStage(
        destination,
        plan,
        args.resume,
        args.max_copy_bytes,
        verify_published=args.verify_published,
    )
    with workspace.locked():
        copied = {}
        prepared = []
        for ref in refs:
            result = copy_generation(args, copies[ref], workspace, observed, copied)
            if result is None:
                workspace.sync()
                if not current_generations(observed):
                    raise ValueError("recovery inputs changed")
                return {
                    "version": 1,
                    "status": "pending",
                    "inventory_sha256": args.inventory_sha256,
                    "ref": ref,
                    "copied_blob_bytes": workspace.copied,
                }
            prepared.append(result)
        # No trust survives a restart. Authenticate only when the full set
        # is present, so pending batches never rescan earlier archives.
        if not current_generations(observed):
            raise ValueError("recovery inputs changed during transfer")
        verified_pins = set()
        blob_reports = {}
        results = [
            verify_generation(
                args, copies[ref], destination, verified_pins, blob_reports, item
            )
            for ref, item in zip(refs, prepared, strict=True)
        ]
        workspace.publish(
            lambda: current_generations(observed) and current_generations(verified_pins)
        )
        if len(results) == 1:
            return results[0]
        return {
            "version": 1,
            "status": "staged",
            "inventory_sha256": args.inventory_sha256,
            "blob_count": len(copied),
            "generations": results,
        }


def copy_generation(args, copy, workspace, observed, copied):
    root = args.inventory.parent / copy["path"]
    digest = copy["sha256"]
    encoded = read_pinned(
        root / "manifests" / digest, observed, MAX_REPOSITORY_MANIFEST_BYTES
    )
    if hashlib.sha256(encoded).hexdigest() != digest:
        raise ValueError("manifest changed")
    manifest = json.loads(encoded, object_pairs_hook=unique_fields)
    objects = native_objects(manifest)
    ref, seal, revision = publication(
        root, digest, manifest, args.reference_file, observed
    )
    signature = read_pinned(
        args.inventory.parent / copy["signature_set"], observed, 65536
    )
    backup_id = manifest["backup_id"]
    manifest_size = len(encoded)
    del manifest
    unpublished = workspace.metadata(workspace.refs / backup_id, ref)
    observed.append(recovery_generation(unpublished))
    workspace.metadata(Path("manifests") / digest, encoded)
    del encoded
    staged_seal = workspace.metadata(Path("seals") / digest, seal)
    observed.append(recovery_generation(staged_seal))
    signature_path = workspace.metadata(
        attestation_path(copy["manifest_trust"]["generation"], digest), signature
    )
    observed.append(recovery_generation(signature_path))
    for obj in objects:
        relative = Path("blobs/sha256") / obj["content_sha256"]
        size = obj["logical_size_bytes"]
        if relative in copied:
            if copied[relative] != size:
                raise ValueError("conflicting shared blob sizes")
            continue
        if args.max_input_bytes is not None and size > args.max_input_bytes:
            raise ValueError("archive exceeds configured limit")
        copied[relative] = size
        if workspace.verify_published:
            # Check the exact published roster without reopening the donor
            # blobs. verify_generation authenticates the destination bytes.
            with workspace.output(relative, size):
                pass
            continue
        pins = pin_file(root / relative)
        observed.extend(pins)
        if pins[0][1][2] != size:
            raise ValueError("invalid object length")
        if not workspace.blob(relative, pins, size):
            return None
    # Keep only the commitment and identity between passes. Release the
    # decoded manifest and member map before processing another generation.
    publication_files = {
        "refs/" + backup_id: ref,
        "seals/" + digest: seal,
        str(signature_path.relative_to(workspace.root)): signature,
    }
    members = {
        name: {"size_bytes": len(raw), "sha256": hashlib.sha256(raw).hexdigest()}
        for name, raw in publication_files.items()
    }
    members["manifests/" + digest] = {"size_bytes": manifest_size, "sha256": digest}
    commitment = generation_digest(members, blobs=objects)
    return backup_id, signature_path, commitment, revision


def verify_generation(args, copy, destination, verified_pins, blob_reports, prepared):
    backup_id, signature_path, commitment, revision = prepared
    # Reuse the retirement verifier on the destination, including the
    # trusted policy, both signatures and every authenticated AFE stream.
    verified = {}
    report = verify_native_repository(
        {**copy, "signature_set": str(signature_path)},
        args,
        destination,
        verified,
        blob_reports,
    )
    if report["status"] != "verified":
        raise ValueError("unverified recovery inputs")
    verified_pins.update(verified[copy["ref"]])
    return {
        "version": 1,
        "status": "staged",
        "ref": copy["ref"],
        "inventory_sha256": args.inventory_sha256,
        "manifest_sha256": copy["sha256"],
        "generation_sha256": commitment,
        "reference_revision": revision,
        "backup_id": backup_id,
        "manifest_policy_generation": report["manifest_policy_generation"],
        "manifest_trust": report["manifest_trust"],
        "verified_object_count": report["verified_object_count"],
    }


def main(argv=None):
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("inventory", type=Path)
    mode = parser.add_mutually_exclusive_group()
    mode.add_argument(
        "--verify-published",
        action="store_true",
        help="Reissue a receipt for an intact published repository without writing it",
    )
    mode.add_argument(
        "--resume",
        action="store_true",
        help="Revalidate and continue an interrupted private staging directory",
    )
    parser.add_argument("--inventory-sha256", required=True)
    parser.add_argument(
        "--ref",
        required=True,
        action="append",
        help="inventory reference (repeat for distinct backup IDs from one repository)",
    )
    parser.add_argument("--antfly", required=True)
    for field in ("destination", "manifest-openssl-library"):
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
    parser.add_argument(
        "--max-copy-bytes",
        type=int,
        help="Stop after copying this many new blob bytes and return pending (exit 3)",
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
    return 3 if report["status"] == "pending" else 0


if __name__ == "__main__":
    raise SystemExit(main())
