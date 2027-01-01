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

"""Pin an offline protected QuePaxa return candidate for a retained-key audit.

Collect from a stopped, immutable directory. Supply the operator's separate
approved plan file and digest. This step neither verifies seals nor authorizes
a Raft import. Authenticate the transfer with verify_retained_backup_keys.py.
"""

import argparse
import json
import os
from pathlib import Path

from recovery.evidence import publish_checkpoint_bytes
from recovery.generations import current_generations
from recovery.key_dependency import NATIVE_RETURN_BUNDLE_FORMAT, valid_transfer_scope
from recovery.native import generation_digest
from recovery.native_return import approved_identity, approved_return, pin_bundle
from recovery.retained_inventory import inventory


def collect(
    bundle,
    approvals,
    approved_digest,
    group,
    transfer_scope,
    ref,
    *,
    recovery_profile=None,
    max_input_bytes=None,
):
    """Use approved logical identities and independently hash the physical bytes."""
    if not valid_transfer_scope(transfer_scope):
        raise ValueError("invalid native return transfer scope")
    plan = approved_return(approvals, group, approved_digest)
    files, pin = pin_bundle(bundle, max_input_bytes)
    item = {
        "ref": ref,
        "format": NATIVE_RETURN_BUNDLE_FORMAT,
        "path": str(pin[0]),
        "sha256": generation_digest(files),
        "files": files,
        "plan": plan,
        "transfer_scope": transfer_scope,
        **approved_identity(plan),
    }
    if recovery_profile is not None:
        item["recovery_profile"] = recovery_profile
    document = {"version": 1, "copies": [item]}
    inventory(json.dumps(document), key_descriptors=True)
    if not current_generations([pin]):
        raise ValueError("native return bundle changed during collection")
    return document


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--bundle", type=Path, required=True)
    parser.add_argument(
        "--approvals",
        type=Path,
        required=True,
        help="Operator-approved native return plans",
    )
    parser.add_argument(
        "--approved-digest",
        required=True,
        help="Independently approved protected ReturnPlan digest",
    )
    parser.add_argument("--group", type=int, required=True)
    parser.add_argument(
        "--transfer-scope",
        required=True,
        help="Approved nonzero 32-digit lowercase hexadecimal transfer scope",
    )
    parser.add_argument("--ref", required=True)
    parser.add_argument(
        "--recovery-profile",
        help="Named transfer keyring profile in the local recovery registry",
    )
    parser.add_argument(
        "--max-input-bytes",
        type=int,
        help="Maximum combined size of all three bundle files",
    )
    parser.add_argument(
        "--output",
        type=Path,
        required=True,
        help="Write a new private inventory file outside the bundle",
    )
    args = parser.parse_args()
    try:
        output = args.output
        if output.parent.resolve(strict=True) == args.bundle.resolve(strict=True):
            raise ValueError("place the inventory outside the retained bundle")
        document = collect(
            args.bundle,
            args.approvals,
            args.approved_digest,
            args.group,
            args.transfer_scope,
            args.ref,
            recovery_profile=args.recovery_profile,
            max_input_bytes=args.max_input_bytes,
        )
        encoded = json.dumps(document, sort_keys=True) + "\n"
        directory = os.open(output.parent, os.O_RDONLY | os.O_DIRECTORY)
        try:
            publish_checkpoint_bytes(directory, output, encoded.encode())
        finally:
            os.close(directory)
    except (OSError, ValueError, RuntimeError, TypeError, KeyError) as error:
        parser.error(str(error))


if __name__ == "__main__":
    main()
