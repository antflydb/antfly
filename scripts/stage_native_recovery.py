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
import errno
import hashlib
import json
import re
import sys
import time
from pathlib import Path

from recovery import lifecycle, operation_control
from recovery.authority import (
    load_recovery_profiles,
    pin_file,
    pin_executable,
    read_pinned,
)
from recovery.staging import NativeStage
from recovery.native import (
    check_backup_id,
    generation_digest,
    publication_reference,
    publication_seal,
    require_distinct_attestations,
)
from recovery.manifest_trust import attestation_path
from recovery.generations import current_generations, path_absent, recovery_generation
from recovery.evidence import RecoveryDeadlineExceeded, unique_fields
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


def receipt_bytes(report):
    if operation_control.current() is not None:
        return (operation_control.encode_report(report) + "\n").encode("ascii")
    return (json.dumps(report, sort_keys=True) + "\n").encode("ascii")


def publication(digest, manifest, read_member):
    backup_id = manifest["backup_id"]
    check_backup_id(backup_id)
    seal = read_member(Path("seals") / digest)
    if seal != publication_seal(digest, len(manifest["blobs"])):
        raise ValueError("incomplete generation")
    raw = read_member(Path("refs") / backup_id)
    ref = json.loads(raw, object_pairs_hook=unique_fields)
    revision = {key: ref[key] for key in ("generation", "updated_at_unix_ns")}
    if raw != publication_reference(backup_id, digest, revision):
        raise ValueError("ref does not publish this manifest")
    return raw, seal, revision


class _BlobRoster:
    """Account once for each shared blob across the whole selected cohort."""

    def __init__(self):
        self.sizes = {}
        self.bytes = 0

    def admit(self, relative, size):
        operation_control.check()
        if relative in self.sizes:
            if self.sizes[relative] != size:
                raise ValueError("conflicting shared blob sizes")
            return False
        if budget := operation_control.current():
            if self.bytes + size > budget.max_bytes:
                raise ValueError("repository exceeds byte limit")
            if len(self.sizes) >= budget.memory_bytes // 4096:
                raise ValueError("repository inventory exceeds memory limit")
        self.sizes[relative] = size
        self.bytes += size
        return True


def preview(args, copies, observed, selection, *, retry=None):
    """Inventory a selection without writing or authenticating any payload."""
    blobs = _BlobRoster()
    generations = []
    backup_ids = set()
    for ref in args.ref:
        row = copies[ref]
        backup, _, commitment, revision = copy_generation(
            args, row, None, observed, blobs, retry
        )
        if backup in backup_ids:
            raise ValueError("duplicate repository backup ID")
        backup_ids.add(backup)
        generations.append(
            {
                "ref": ref,
                "backup_id": backup,
                "manifest_sha256": row["sha256"],
                "generation_sha256": commitment,
                "reference_revision": revision,
            }
        )
    if not current_generations(observed):
        raise ValueError("recovery inputs changed during planning")
    return {
        "version": 1,
        "status": "planned",
        "selection_sha256": selection,
        "inventory_sha256": args.inventory_sha256,
        "destination_sha256": hashlib.sha256(
            bytes(args.destination.absolute())
        ).hexdigest(),
        "max_input_bytes": args.max_input_bytes,
        "max_expanded_bytes": args.max_expanded_bytes,
        "blob_count": len(blobs.sizes),
        "blob_bytes": blobs.bytes,
        "generations": generations,
    }


def stage(args):
    observed = []
    raw = read_pinned(args.inventory, observed, MAX_REPOSITORY_MANIFEST_BYTES)
    if hashlib.sha256(raw).hexdigest() != args.inventory_sha256:
        raise ValueError("inventory changed")
    budget = operation_control.current()
    if budget is not None and len(args.ref) > budget.memory_bytes // 4096:
        raise ValueError("generation selection exceeds memory limit")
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
    selection = plan
    if args.expect_plan_sha256 is not None:
        if (
            not re.fullmatch("[0-9a-f]{64}", args.expect_plan_sha256)
            or args.verify_published
            or args.dry_run
        ):
            raise ValueError("invalid staging plan digest or mode")
        # Bind the private marker to this approval. A later invocation cannot
        # drop the approved plan on resume, including after refs publication.
        plan = hashlib.sha256(
            canonical([selection, args.expect_plan_sha256])
        ).hexdigest()
    if args.cancel:
        if args.max_copy_bytes is not None or args.published_receipt_sha256 is not None:
            raise ValueError("cancellation cannot copy or verify a published receipt")
        # Cancellation only closes the matching private workspace. Recovery
        # credentials and the donor may already be offline at this boundary.
        workspace = NativeStage(destination, plan, True, None)
        workspace.cancel(lambda: current_generations(observed))
        return {
            "version": 1,
            "status": "cancelled",
            "inventory_sha256": args.inventory_sha256,
            "plan_sha256": plan,
            "refs": refs,
            "retained_workspace": True,
        }
    if args.timeout <= 0:
        raise ValueError("expected positive authentication timeout")
    require_distinct_attestations(copies.values())
    if args.antfly is None or args.manifest_openssl_library is None:
        raise ValueError("missing native recovery verifier")
    if args.published_receipt_sha256 is not None:
        if (
            not args.verify_published
            or args.reference_file is not None
            or not re.fullmatch("[0-9a-f]{64}", args.published_receipt_sha256)
        ):
            raise ValueError("expected published verification and a receipt digest")
        # Keep the approved inventory, historical policy and keyrings external.
        # Only the detached signatures move into the published repository.
        for copy in copies.values():
            copy["signature_set"] = str(
                destination
                / attestation_path(copy["manifest_trust"]["generation"], copy["sha256"])
            )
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
    if args.dry_run:
        if not path_absent(destination) or args.max_copy_bytes is not None:
            raise ValueError("plan a new, unbudgeted destination")
        return preview(args, copies, observed, selection)

    def check_plan(retry=None):
        operation_control.check()
        if args.expect_plan_sha256 is None:
            # A finite whole-repository limit must reject an oversized
            # selection before the first write, even without a saved plan.
            if (
                budget is not None
                and budget.max_bytes < operation_control.MAX_BYTES
                and not args.verify_published
            ):
                preview(args, copies, observed, selection, retry=retry)
            return
        proposed = preview(args, copies, observed, selection, retry=retry)
        if (
            hashlib.sha256(receipt_bytes(proposed)).hexdigest()
            != args.expect_plan_sha256
        ):
            raise ValueError("native recovery plan changed")

    if not args.resume:
        check_plan()
    workspace = NativeStage(
        destination,
        plan,
        args.resume,
        args.max_copy_bytes,
        verify_published=args.verify_published,
    )
    with workspace.locked():
        if args.resume:
            # Compare the same approved plan under the workspace lock.
            # Complete blobs can survive donor loss before or after the
            # refs rename. Donor metadata remains mandatory on resume.
            check_plan(workspace)
        copied = _BlobRoster()
        prepared = []
        for ref in refs:
            result = copy_generation(args, copies[ref], workspace, observed, copied)
            if result is None:
                transferred = workspace.pending_bytes(
                    lambda: current_generations(observed)
                )
                return {
                    "version": 1,
                    "status": "pending",
                    "inventory_sha256": args.inventory_sha256,
                    "ref": ref,
                    "copied_blob_bytes": transferred,
                }
            prepared.append(result)
        # No trust survives a restart. Authenticate only when the full set
        # is present, so pending batches never rescan earlier archives.
        workspace.check_references()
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
        report = (
            results[0]
            if len(results) == 1
            else {
                "version": 1,
                "status": "staged",
                "inventory_sha256": args.inventory_sha256,
                "blob_count": len(copied.sizes),
                "generations": results,
            }
        )
        if (
            args.published_receipt_sha256 is not None
            and hashlib.sha256(receipt_bytes(report)).hexdigest()
            != args.published_receipt_sha256
        ):
            raise ValueError("published generation differs from approved receipt")
        workspace.publish(
            lambda: current_generations(observed) and current_generations(verified_pins)
        )
        return report


def copy_generation(args, copy, workspace, observed, copied, retry=None):
    root = args.inventory.parent / copy["path"]
    digest = copy["sha256"]
    detached = args.published_receipt_sha256 is not None
    signature_member = Path(
        attestation_path(copy["manifest_trust"]["generation"], digest)
    )

    def read_member(relative, limit=65536):
        if detached:
            return workspace.published_metadata(relative, observed, limit)
        source = root / relative
        if relative == signature_member:
            source = args.inventory.parent / copy["signature_set"]
        elif relative.parent == Path("refs") and args.reference_file:
            source = args.reference_file
        return read_pinned(source, observed, limit)

    manifest_member = Path("manifests") / digest
    encoded = read_member(manifest_member, MAX_REPOSITORY_MANIFEST_BYTES)
    if hashlib.sha256(encoded).hexdigest() != digest:
        raise ValueError("manifest changed")
    manifest = json.loads(encoded, object_pairs_hook=unique_fields)
    objects = native_objects(manifest)
    ref, seal, revision = publication(digest, manifest, read_member)
    signature = read_member(signature_member)
    # Check the inventory commitment even during planning and bounded copies.
    # The independent verifier still authenticates both signatures before publish.
    signature_digest = hashlib.sha256(signature).hexdigest()
    if signature_digest != copy["manifest_trust"]["signature_set_sha256"]:
        raise ValueError("detached signatures differ from inventory")
    backup_id = manifest["backup_id"]
    manifest_size = len(encoded)
    del manifest
    signature_path = args.destination.absolute() / signature_member
    if workspace is not None and not detached:
        workspace.metadata(workspace.refs / backup_id, ref)
        workspace.metadata(manifest_member, encoded)
        staged_seal = workspace.metadata(Path("seals") / digest, seal)
        observed.append(recovery_generation(staged_seal))
        workspace.metadata(signature_member, signature)
        observed.append(recovery_generation(signature_path))
    del encoded
    for obj in objects:
        relative = Path("blobs/sha256") / obj["content_sha256"]
        size = obj["logical_size_bytes"]
        if not copied.admit(relative, size):
            continue
        if args.max_input_bytes is not None and size > args.max_input_bytes:
            raise ValueError("archive exceeds configured limit")
        if workspace is not None and workspace.published:
            # Both a post-rename retry and a final receipt recheck must
            # authenticate the installed blobs in place, without recopying.
            with workspace.output(relative, size):
                pass
            continue
        local = workspace or retry
        installed = local.complete_blob(relative, size) if local is not None else None
        if installed is not None:
            # Keep this exact generation pinned through publication, even
            # across the approved-plan pass. A crash before fsync can leave
            # a complete file, so sync it again before verification.
            observed.append(installed)
            if workspace is not None:
                with workspace.output(relative, size):
                    pass
            continue
        pins = pin_file(root / relative)
        observed.extend(pins)
        if pins[0][1][2] != size:
            raise ValueError("invalid object length")
        if workspace is not None and not workspace.blob(relative, pins, size):
            return None
    # Keep only the commitment and identity between passes. Release the
    # decoded manifest and member map before processing another generation.
    publication_files = {
        "refs/" + backup_id: ref,
        "seals/" + digest: seal,
    }
    members = {
        name: {"size_bytes": len(raw), "sha256": hashlib.sha256(raw).hexdigest()}
        for name, raw in publication_files.items()
    }
    members["manifests/" + digest] = {"size_bytes": manifest_size, "sha256": digest}
    members[str(signature_member)] = {
        "size_bytes": len(signature),
        "sha256": signature_digest,
    }
    commitment = generation_digest(members, blobs=objects)
    return backup_id, signature_path, commitment, revision


def verify_generation(args, copy, destination, verified_pins, blob_reports, prepared):
    backup_id, signature_path, commitment, revision = prepared
    # Reuse the retirement verifier on the destination, including the
    # trusted policy, both signatures and every authenticated AFE stream.
    operation_control.check()
    verified = {}
    report = verify_native_repository(
        {**copy, "signature_set": str(signature_path)},
        args,
        destination,
        verified,
        blob_reports,
    )
    operation_control.check()
    if report["status"] != "verified":
        if report.get("reason") == "verification_timeout":
            # Keep the private bytes under the original marker. Resume must
            # authenticate the complete selection before publishing any refs.
            raise TimeoutError(
                errno.ETIMEDOUT, "native recovery verification timed out"
            )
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
        "--dry-run",
        action="store_true",
        help="Plan unique bytes and pinned generations without writing or authenticating payloads",
    )
    parser.add_argument(
        "--expect-plan-sha256",
        help="Require the SHA-256 of the approved dry-run output for staging and every retry",
    )
    mode.add_argument(
        "--cancel",
        action="store_true",
        help="Permanently stop a private unpublished staging plan and retain its files",
    )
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
    parser.add_argument(
        "--published-receipt-sha256",
        help="With --verify-published, check the entire selection against an externally approved staging receipt without the donor repository",
    )
    parser.add_argument("--inventory-sha256", required=True)
    parser.add_argument(
        "--ref",
        required=True,
        action="append",
        help="inventory reference (repeat for distinct backup IDs from one repository)",
    )
    parser.add_argument("--antfly")
    parser.add_argument("--destination", type=Path, required=True)
    parser.add_argument("--manifest-openssl-library", type=Path)
    for field in (
        "reference-file",
        "archive-keyring",
        "native-catalog-keyring",
        "native-recovery-profiles",
    ):
        parser.add_argument("--" + field, type=Path)
    parser.add_argument(
        "--timeout",
        type=int,
        default=900,
        help="Authentication timeout per generation in seconds. After timeout, use --resume or --cancel on the private copy",
    )
    parser.add_argument(
        "--max-copy-bytes",
        type=int,
        help="Stop after copying this many new blob bytes and return pending (exit 3)",
    )
    parser.add_argument("--max-input-bytes", type=int)
    parser.add_argument("--max-expanded-bytes", type=int)
    lifecycle.add_timeout_argument(parser)
    operation_control.add_limits(parser, rows=False)
    parser.add_argument(
        "--max-rows",
        type=int,
        default=argparse.SUPPRESS,
        help="Maximum new blobs per copy turn (1 to 256). Use --resume after exit 3",
    )
    parser.set_defaults(retiring_keys=())
    try:
        args = parser.parse_args(argv)
        deadline = lifecycle.operation_deadline(args)
        parent = operation_control.current()
        if deadline is None:
            deadline = time.monotonic() + (args.timeout if not args.cancel else 900)
            if parent is not None:
                deadline = min(deadline, parent.deadline)
        # Preserve the repository manifest cap for existing staging commands.
        with operation_control.offline(
            args,
            deadline=deadline,
            memory_bytes=parent.memory_bytes
            if parent is not None
            else 16 * MAX_REPOSITORY_MANIFEST_BYTES,
        ):
            report = stage(args)
            receipt = receipt_bytes(report).decode("ascii")
    except (
        OSError,
        ValueError,
        KeyError,
        TypeError,
        OverflowError,
        RecursionError,
        RecoveryDeadlineExceeded,
        operation_control.ReportTooLarge,
    ):
        print("Native recovery staging unverified", file=sys.stderr)
        return 2
    sys.stdout.write(receipt)
    return 3 if report["status"] == "pending" else 0


if __name__ == "__main__":
    raise SystemExit(main())
