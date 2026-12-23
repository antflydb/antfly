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

"""Authenticate isolated restores and emit an artifact_recovery report for fleet retirement."""

import argparse
import hashlib
import json
import math
import subprocess
from copy import copy as copy_options
from pathlib import Path

from recovery.authority import pin_executable
from recovery.generations import current_generations, recovery_generation
from recovery.evidence import audit_timestamp, unique_fields
from recovery.retained_inventory import (
    ARTIFACT_ROOTS,
    inventory,
)
from recovery.artifact_roots import authenticate_artifact_root
from recovery.evidence import file_generation


def require_text(value):
    if not isinstance(value, str) or not value.strip():
        raise ValueError("missing identity or path")
    return value


def required_roots(plan, observed):
    base = plan.parent
    observed.append(recovery_generation(plan))
    document = json.loads(plan.read_bytes(), object_pairs_hook=unique_fields)
    if (
        not isinstance(document, dict)
        or document.keys() != {"version", "scopes"}
        or type(document["version"]) is not int
        or document["version"] != 1
        or not isinstance(document["scopes"], dict)
    ):
        raise ValueError("invalid recovery inputs")
    mounts = []
    originals = set()
    for scope_id, scope in document["scopes"].items():
        require_text(scope_id)
        if (
            not isinstance(scope, dict)
            or scope.keys() != {"inventory", "inventory_sha256", "roots"}
            or not isinstance(scope["roots"], dict)
        ):
            raise ValueError("invalid recovery scope")
        path = base / require_text(scope["inventory"])
        observed.append(recovery_generation(path))
        raw = path.read_bytes()
        digest = hashlib.sha256(raw).hexdigest()
        if digest != scope["inventory_sha256"]:
            raise ValueError("inventory changed")
        copies = {
            item["ref"]: item
            for item in inventory(raw)
            if item["format"] in ARTIFACT_ROOTS and "disposition" not in item
        }
        if not copies or copies.keys() != scope["roots"].keys():
            raise ValueError("incomplete recovery inputs")
        for ref, copy in copies.items():
            item = scope["roots"][ref]
            if not isinstance(item, dict) or item.keys() != {"path", "keyring"}:
                raise ValueError("invalid restored root")
            root = base / require_text(item["path"])
            ring = base / require_text(item["keyring"])
            originals.add((path.parent / copy["path"]).resolve())
            mounts.append((scope_id, digest, copy, root, ring))
    if not mounts:
        raise ValueError("no roots to verify")
    # A mirror requires its own restored directory, even with identical bytes.
    seen = set()
    # A bind mount can have a distinct canonical path but the same inode.
    # An isolated recovery host need not have access to the originals.
    for source in originals:
        try:
            info = source.stat()
        except (FileNotFoundError, PermissionError):
            continue
        seen.add((info.st_dev, info.st_ino))
    for _, _, _, root, ring in mounts:
        info = root.stat()
        # Pin every mount and keyring before the first native scan. Later
        # mounts must still be the distinct directories checked here.
        observed.extend(((root, file_generation(info)), recovery_generation(ring)))
        identity = info.st_dev, info.st_ino
        if root.resolve() in originals or identity in seen:
            raise ValueError("reused recovery mount")
        seen.add(identity)
    return mounts


def verify(args):
    identity = require_text(args.recovery_identity)
    args = copy_options(args)
    cli_pins = pin_executable(args.antfly)
    observed = list(cli_pins)
    args.antfly = str(cli_pins[-1][0])
    rows = []
    for scope_id, digest, copy, root, ring in required_roots(
        args.plan.absolute(), observed
    ):
        if not current_generations(cli_pins):
            raise ValueError("recovery executable changed")
        proof, inputs = authenticate_artifact_root(
            copy, args, root, ring, independent=True
        )
        observed.extend(inputs)
        rows.append(
            {
                "scope_id": scope_id,
                "inventory_sha256": digest,
                "ref": copy["ref"],
                "recovered_at": audit_timestamp(),
                "verification": proof,
            }
        )
    if not current_generations(observed):
        raise ValueError("inputs changed during recovery")
    return {"version": 1, "recovery_identity": identity, "copies": rows}


def main(argv=None):
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("plan", type=Path)
    parser.add_argument(
        "--recovery-identity",
        required=True,
        help="operator-attested recovery principal",
    )
    parser.add_argument("--antfly", default="antfly")
    parser.add_argument(
        "--timeout", type=float, default=300, help="seconds per CLI verification"
    )
    parser.add_argument(
        "--max-input-bytes", type=int, help="maximum bytes per restored root"
    )
    args = parser.parse_args(argv)
    if (
        not math.isfinite(args.timeout)
        or args.timeout <= 0
        or (args.max_input_bytes is not None and not 0 < args.max_input_bytes < 2**64)
    ):
        parser.error("invalid verification limits")
    try:
        report = verify(args)
    except (
        OSError,
        ValueError,
        TypeError,
        KeyError,
        RuntimeError,
        subprocess.SubprocessError,
    ):
        # Subprocess errors and paths can disclose private recovery configuration.
        print(
            json.dumps({"status": "unverified", "reason": "artifact_recovery_failed"})
        )
        return 2
    print(json.dumps(report, sort_keys=True))
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
