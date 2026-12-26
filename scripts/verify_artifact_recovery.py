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
from dataclasses import dataclass
from pathlib import Path

from recovery.authority import pin_executable, pin_file, read_bytes, read_pinned
from recovery.generations import current_generations
from recovery.evidence import audit_timestamp, unique_fields
from recovery.retained_inventory import (
    ARTIFACT_ROOTS,
    inventory,
)
from recovery.artifact_roots import (
    DEFAULT_ROOT_BYTES,
    artifact_generation,
    authenticate_artifact_root,
)
from recovery.evidence import file_generation


@dataclass(frozen=True)
class RestoredRoot:
    scope_id: str
    inventory_sha256: str
    copy: dict
    root: Path
    keyring: Path
    authorities: tuple


def require_text(value):
    if not isinstance(value, str) or not value.strip():
        raise ValueError("missing identity or path")
    return value


def required_roots(plan, observed):
    base = plan.parent
    document = json.loads(read_pinned(plan, observed), object_pairs_hook=unique_fields)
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
    common = tuple(observed)
    inventories = []
    for scope_id, scope in document["scopes"].items():
        require_text(scope_id)
        if (
            not isinstance(scope, dict)
            or scope.keys() != {"inventory", "inventory_sha256", "roots"}
            or not isinstance(scope["roots"], dict)
        ):
            raise ValueError("invalid recovery scope")
        path = base / require_text(scope["inventory"])
        pins = pin_file(path)
        observed.extend(pins)
        inventories.append((scope_id, scope, path, pins))
    for scope_id, scope, path, pins in inventories:
        raw = read_bytes(pins)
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
            originals.add(path.parent / copy["path"])
            mounts.append((scope_id, digest, copy, root, ring, pins))
    if not mounts:
        raise ValueError("no roots to verify")
    prepared = []
    for scope_id, digest, copy, root, ring, pins in mounts:
        info = root.stat()
        # Pin every mount and keyring before the first native scan. Later
        # mounts must still be the distinct directories checked here.
        local = ((root, file_generation(info)), *pin_file(ring))
        observed.extend(local)
        prepared.append(
            RestoredRoot(scope_id, digest, copy, root, ring, (*common, *pins, *local))
        )
    check_isolation(prepared, originals)
    return prepared, originals


def check_isolation(mounts, originals):
    # Resolve source names each time. A previously absent source on a
    # recovery host can become visible while the native readers run.
    sources = set()
    seen = set()
    for source in originals:
        sources.add(source.resolve())
        try:
            info = source.stat()
        except (FileNotFoundError, PermissionError):
            continue
        seen.add((info.st_dev, info.st_ino))

    restores = set()
    for mount in mounts:
        root = mount.root.resolve(strict=True)
        info = root.stat()
        identity = info.st_dev, info.st_ino
        if root in sources or identity in seen:
            raise ValueError("reused recovery mount")
        restores.add(root)
        seen.add(identity)

    # Check both directions without comparing every pair of mirrors.
    for root in restores:
        if any(parent in restores or parent in sources for parent in root.parents):
            raise ValueError("nested recovery mount")
    for source in sources:
        if any(parent in restores for parent in source.parents):
            raise ValueError("source inside recovery mount")


def verify(args):
    identity = require_text(args.recovery_identity)
    args = copy_options(args)
    cli_pins = pin_executable(args.antfly)
    observed = list(cli_pins)
    args.antfly = str(cli_pins[-1][0])
    rows = []
    mounts, originals = required_roots(args.plan.absolute(), observed)
    limit = args.max_input_bytes or DEFAULT_ROOT_BYTES
    # A write to a nested member need not change the root directory. Pin
    # every tree before the first scan and revisit only its own tree at
    # dispatch. Check the complete set again before releasing any receipt.
    trees = [
        artifact_generation(mount.root, limit, independent=True) for mount in mounts
    ]
    if not current_generations(observed):
        raise ValueError("inputs changed during preflight")
    for mount, tree in zip(mounts, trees, strict=True):
        proof, inputs = authenticate_artifact_root(
            mount.copy,
            args,
            mount.root,
            mount.keyring,
            independent=True,
            expected_tree=tree,
            authorities=mount.authorities,
        )
        observed.extend(inputs)
        rows.append(
            {
                "scope_id": mount.scope_id,
                "inventory_sha256": mount.inventory_sha256,
                "ref": mount.copy["ref"],
                "recovered_at": audit_timestamp(),
                "verification": proof,
            }
        )
    if not current_generations(observed):
        raise ValueError("inputs changed during recovery")
    check_isolation(mounts, originals)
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
