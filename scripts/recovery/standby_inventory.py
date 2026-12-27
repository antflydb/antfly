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

"""Collect and reconcile the credential streams in a stopped HA capture root."""

import argparse
import hashlib
import json
import os
import re
import stat
from pathlib import Path

from .authority import read_bytes
from .evidence import file_generation, unique_fields
from .generations import path_absent

# Match seed_capture.zig, seed_topology.zig and validation.isIdentifier.
AUTH = "auth/auth-seed.afe"
TOPOLOGY = "TOPOLOGY.json"
MAX_TOPOLOGY = 64 * 1024 * 1024
SEED_NAMES = ("auth-seed.afe", "auth-seed.json")


def credential_member(path):
    return path.parent.name == "auth" and path.name in SEED_NAMES


def _pin(path, pins, directory=False):
    info = path.lstat()
    kind = stat.S_ISDIR if directory else stat.S_ISREG
    if not kind(info.st_mode) or (not directory and info.st_nlink != 1):
        raise ValueError("expected physical standby capture member")
    generation = file_generation(info)
    if pins.setdefault(path, generation) != generation:
        raise ValueError("standby capture changed during inventory")
    return generation


def _identifier(name):
    # local_generation_gc.zig reserves .gc- for interrupted deletion.
    if (
        name in (".", "..")
        or name.startswith(".gc-")
        or not re.fullmatch(r"[A-Za-z0-9_.:-]{1,128}", name)
    ):
        raise ValueError("invalid standby capture generation")


def _generation(path, pins):
    _identifier(path.name)
    content = path / "content"
    _pin(path, pins, True)
    _pin(content, pins, True)
    topology = content / TOPOLOGY
    raw = read_bytes([(topology, _pin(topology, pins))], limit=MAX_TOPOLOGY)
    try:
        doc = json.loads(raw, object_pairs_hook=unique_fields)
    except RecursionError as error:
        raise ValueError("excessive standby topology nesting") from error
    if (
        not isinstance(doc, dict)
        or type(doc.get("format_version")) is not int
        or doc["format_version"] != 4
        or doc.get("generation") != path.name
        or type(doc.get("auth_enabled")) is not bool
    ):
        raise ValueError("invalid standby capture topology")
    artifact = doc.get("auth_artifact")
    if not doc["auth_enabled"]:
        if artifact is not None or not path_absent(content / "auth"):
            raise ValueError("unexpected standby credentials")
        return None
    if (
        not isinstance(artifact, dict)
        or artifact.get("path") != AUTH
        or not isinstance(artifact.get("sha256"), str)
        or not re.fullmatch("[0-9a-f]{64}", artifact["sha256"])
        or type(artifact.get("size_bytes")) is not int
        or artifact["size_bytes"] <= 0
    ):
        raise ValueError("expected an encrypted standby auth artifact")
    seed = content / AUTH
    _pin(seed.parent, pins, True)
    with os.scandir(seed.parent) as files:
        if any(entry.name != seed.name for entry in files):
            raise ValueError("unlisted standby credential artifact")
    if _pin(seed, pins)[2] != artifact["size_bytes"]:
        raise ValueError("standby auth size differs from topology")
    # The native verifier authenticates and hashes this file once during audit.
    return {
        "format": "auth_seed",
        "path": str(seed),
        "generation": path.name,
        "sha256": artifact["sha256"],
        "size_bytes": artifact["size_bytes"],
        "topology_sha256": hashlib.sha256(raw).hexdigest(),
    }


def _check_physical_roster(root, copies, pins):
    """Account for retained seed names outside the published topology paths."""
    expected = {Path(row["path"]) for row in copies}
    pending = [root]
    visited = set()
    while pending:
        directory = pending.pop()
        identity = _pin(directory, pins, True)[:2]
        if identity in visited:
            raise ValueError("duplicate physical standby directory")
        visited.add(identity)
        # Pin the enclosing directories through publication. Unrelated table
        # payloads need no reads or per-file pins for a credential audit.
        with os.scandir(directory) as members:
            for member in members:
                if member.is_dir(follow_symlinks=False):
                    pending.append(directory / member.name)
                elif not member.is_file(follow_symlinks=False):
                    raise ValueError("expected physical standby capture member")
                elif member.name.casefold() in SEED_NAMES:
                    path = directory / member.name
                    if path not in expected:
                        raise ValueError("unlisted standby credential artifact")
                    _pin(path, pins)
                    expected.remove(path)
    if expected:
        raise ValueError("missing physical standby credential artifact")


def discover(root, pins):
    if not root.is_absolute() or root.resolve(strict=True) != root:
        raise ValueError("expected a physical standby capture root")
    _pin(root, pins, True)
    with os.scandir(root) as entries:
        if any(entry.name.startswith(".capturing-") for entry in entries):
            raise ValueError("pending standby capture")
    generations = root / "generations"
    _pin(generations, pins, True)
    copies = []
    with os.scandir(generations) as children:
        for child in children:
            row = _generation(generations / child.name, pins)
            if row:
                copies.append(row)
    _check_physical_roster(root, copies, pins)
    return sorted(copies, key=lambda row: row["generation"])


def validate_captures(copies, pins):
    """Replay path bindings offline and rediscover sibling copies on the collector."""
    groups = {}
    for item in copies:
        if "disposition" in item:
            continue
        path = Path(item["path"])
        if credential_member(path) and (
            path.name == "auth-seed.json" or item["format"] != "auth_seed"
        ):
            raise ValueError("invalid standby credential classification")
        if item["format"] != "auth_seed":
            continue
        parts = path.parts
        if (
            len(parts) < 5
            or parts[-5] != "generations"
            or parts[-3:] != ("content", "auth", "auth-seed.afe")
        ):
            if "topology_sha256" in item or (
                credential_member(path) and path.parent.parent.name == "content"
            ):
                raise ValueError("unexpected topology on detached standby credentials")
            continue
        _identifier(parts[-4])
        if (
            not path.is_absolute()
            or str(path) != item["path"]
            or ".." in parts
            or parts[-4] != item["generation"]
            or type(item.get("size_bytes")) is not int
            or item["size_bytes"] <= 0
            or not isinstance(item.get("topology_sha256"), str)
            or not re.fullmatch("[0-9a-f]{64}", item["topology_sha256"])
        ):
            raise ValueError("invalid standby capture identity")
        group = groups.setdefault(path.parents[4], {})
        if path in group:
            raise ValueError("duplicate standby capture generation")
        group[path] = item
    if pins is not None:
        for root, expected in groups.items():
            found = discover(root, pins)
            if len(found) != len(expected) or any(
                not row.items() <= expected.get(Path(row["path"]), {}).items()
                for row in found
            ):
                raise ValueError("incomplete or changed standby capture inventory")


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("capture_root", type=Path)
    args = parser.parse_args()
    pins = {}
    try:
        copies = discover(args.capture_root.absolute(), pins)
        if not copies:
            raise ValueError("no encrypted standby credentials discovered")
        for row in copies:
            row["ref"] = "standby/" + row["generation"]
        if any(file_generation(p.lstat()) != pin for p, pin in pins.items()):
            raise ValueError("standby capture changed during inventory")
    except (OSError, ValueError, RuntimeError) as exc:
        parser.error(str(exc))
    print(json.dumps({"version": 1, "copies": copies}, sort_keys=True))


if __name__ == "__main__":
    main()
