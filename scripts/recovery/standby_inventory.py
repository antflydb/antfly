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

"""Collect encrypted HA seeds and stopped standalone metadata directories."""

import argparse
import hashlib
import json
import os
import re
import stat
from pathlib import Path

from .authority import read_bytes
from .evidence import file_generation, pin_inventory_file, unique_fields
from .generations import path_absent
from .standby_seed import SEEDS

# Match seed_capture.zig, seed_topology.zig and validation.isIdentifier.
TOPOLOGY = "TOPOLOGY.json"
MAX_TOPOLOGY = 64 * 1024 * 1024
MAX_ARTIFACT_BYTES = 64 * 1024**3
PLAINTEXT_METADATA = "standalone-metadata.bin"
SEED_NAMES = {seed.path.name: fmt for fmt, seed in SEEDS.items()}
SEED_NAMES["auth-seed.json"] = None


def credential_member(path):
    return path.name.casefold() in SEED_NAMES


def conflicting_metadata(path, seeds):
    return path.name.casefold() == PLAINTEXT_METADATA and (
        path.with_name(SEEDS["metadata_seed"].path.name) in seeds
    )


def verify_historical_metadata(paths, observed):
    """A remounted .bin is exempt only if its captured topology still agrees."""
    for path in paths:
        if (
            path.parent.name != "content"
            or path.parent.parent.parent.name != "generations"
        ):
            continue
        pins, legacy = {}, set()
        # Replay the entire declaration, including its sibling auth artifact,
        # only after all physical members have been observed on this mount.
        list(_generation(path.parent.parent, pins, legacy))
        if path not in legacy or not pins.items() <= observed.items():
            raise ValueError("unverified mounted plaintext standby metadata")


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
        not isinstance(name, str)
        or name in (".", "..")
        or name.startswith(".gc-")
        or not re.fullmatch(r"[A-Za-z0-9_.:-]{1,128}", name)
    ):
        raise ValueError("invalid standby capture generation")


def _check_catalog_checkpoint(doc, metadata):
    # Match the same physical cut required by seed_topology.zig at install.
    # Older plaintext captures may predate the native catalog pointer.
    catalog = doc.get("catalog", {})
    if not isinstance(catalog, dict):
        raise ValueError("invalid standby catalog")
    pointer = catalog.get("native_checkpoint")
    if pointer is None and (
        metadata is None
        or isinstance(metadata, dict)
        and metadata.get("path") == PLAINTEXT_METADATA
    ):
        return
    error = "standby catalog checkpoint differs from metadata artifact"
    if (
        not isinstance(metadata, dict)
        or not isinstance(pointer, dict)
        or not isinstance(catalog.get("system_catalog"), dict)
        or type(pointer.get("size_bytes")) is not int
        or pointer["size_bytes"] != metadata.get("size_bytes")
    ):
        raise ValueError(error)
    # Zig may render [32]u8 as a string when the digest is valid UTF-8.
    digest = pointer.get("sha256")
    if isinstance(digest, str):
        encoded = digest.encode("utf-8")
    elif (
        isinstance(digest, list)
        and len(digest) == 32
        and all(type(b) is int and 0 <= b <= 255 for b in digest)
    ):
        encoded = bytes(digest)
    else:
        raise ValueError(error)
    if len(encoded) != 32 or encoded.hex() != metadata.get("sha256"):
        raise ValueError(error)


def _generation(path, pins, plaintext):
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
        or doc["format_version"] not in (3, 4)
        or doc.get("generation") != path.name
        or type(doc.get("auth_enabled")) is not bool
    ):
        raise ValueError("invalid standby capture topology")
    # Released public v3 seeds can share a capture root with new generations.
    # Protected artifacts require explicit v4 declarations and a native audit.
    if doc["format_version"] == 3 and (
        doc["auth_enabled"] or doc.get("standalone_metadata") is not None
    ):
        raise ValueError("unexpected protected standby generation under v3")
    artifact = doc.get("auth_artifact")
    fingerprint = hashlib.sha256(raw).hexdigest()
    if not doc["auth_enabled"]:
        if artifact is not None or not path_absent(content / "auth"):
            raise ValueError("unexpected standby credentials")
    else:
        yield _artifact(content, "auth_seed", artifact, fingerprint, pins)
    metadata = doc.get("standalone_metadata")
    _check_catalog_checkpoint(doc, metadata)
    if isinstance(metadata, dict) and metadata.get("path") == PLAINTEXT_METADATA:
        # A released plaintext checkpoint has no wrapping-key dependency.
        # It cannot account for ciphertext hidden under the old filename.
        legacy = content / PLAINTEXT_METADATA
        generation = _pin(legacy, pins)
        if (
            type(metadata.get("size_bytes")) is not int
            or not 8 <= metadata["size_bytes"] == generation[2] <= MAX_ARTIFACT_BYTES
            or not path_absent(content / SEEDS["metadata_seed"].path)
        ):
            raise ValueError("invalid plaintext standby metadata")
        header, digest = pin_inventory_file(legacy, generation, {})
        if (
            not re.fullmatch(rb"AFMCHK[0-9]{2}", header[:8])
            or not 1 <= int(header[6:8]) <= 64
            or digest != metadata.get("sha256")
        ):
            raise ValueError("plaintext standby metadata differs from topology")
        plaintext.add(legacy)
    elif metadata is not None:
        yield _artifact(content, "metadata_seed", metadata, fingerprint, pins)


def _artifact(content, fmt, artifact, fingerprint, pins):
    role = SEEDS[fmt]
    if (
        not isinstance(artifact, dict)
        or artifact.get("path") != role.path.as_posix()
        or not isinstance(artifact.get("sha256"), str)
        or not re.fullmatch("[0-9a-f]{64}", artifact["sha256"])
        or type(artifact.get("size_bytes")) is not int
        or not 0 < artifact["size_bytes"] <= MAX_ARTIFACT_BYTES
    ):
        raise ValueError("expected an encrypted standby seed artifact")
    seed = content / role.path
    if fmt == "auth_seed":
        _pin(seed.parent, pins, True)
        with os.scandir(seed.parent) as files:
            if any(entry.name != seed.name for entry in files):
                raise ValueError("unlisted standby credential artifact")
    elif not path_absent(content / PLAINTEXT_METADATA):
        raise ValueError("conflicting standalone metadata captures")
    if _pin(seed, pins)[2] != artifact["size_bytes"]:
        raise ValueError("standby seed size differs from topology")
    # The native verifier authenticates and hashes this file once during audit.
    return {
        "format": fmt,
        "path": str(seed),
        "generation": content.parent.name,
        "sha256": artifact["sha256"],
        "size_bytes": artifact["size_bytes"],
        "topology_sha256": fingerprint,
    }


def _check_physical_roster(root, copies, pins, plaintext):
    """Account for retained seed names outside the published topology paths."""
    expected = {Path(row["path"]) for row in copies} | plaintext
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
                elif (
                    member.name.casefold() in SEED_NAMES
                    or member.name.casefold() == PLAINTEXT_METADATA
                ):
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
    plaintext = set()
    with os.scandir(generations) as children:
        for child in children:
            copies.extend(_generation(generations / child.name, pins, plaintext))
    _check_physical_roster(root, copies, pins, plaintext)
    return sorted(copies, key=lambda row: row["generation"])


def validate_captures(copies, pins):
    """Replay path bindings offline and rediscover sibling copies on the collector."""
    groups = {}
    topologies = {}
    for item in copies:
        if "disposition" in item:
            continue
        path = Path(item["path"])
        fmt = item["format"]
        if credential_member(path) and SEED_NAMES.get(path.name) != fmt:
            raise ValueError("invalid standby credential classification")
        if fmt not in SEEDS:
            continue
        _identifier(item.get("generation"))
        seed = SEEDS[fmt]
        suffix = ("content", *seed.path.parts)
        depth = len(suffix)
        parts = path.parts
        if (
            len(parts) < depth + 2
            or parts[-depth - 2] != "generations"
            or parts[-depth:] != suffix
        ):
            if (
                "topology_sha256" in item
                or parts[-depth:] == suffix
                or (
                    "generations" in parts
                    and "content" in parts
                    and credential_member(path)
                )
            ):
                raise ValueError("unexpected topology on detached standby credentials")
            continue
        _identifier(parts[-depth - 1])
        if (
            not path.is_absolute()
            or str(path) != item["path"]
            or ".." in parts
            or parts[-depth - 1] != item["generation"]
            or type(item.get("size_bytes")) is not int
            or not 0 < item["size_bytes"] <= MAX_ARTIFACT_BYTES
            or not isinstance(item.get("topology_sha256"), str)
            or not re.fullmatch("[0-9a-f]{64}", item["topology_sha256"])
        ):
            raise ValueError("invalid standby capture identity")
        if (
            topologies.setdefault(seed.content(path), item["topology_sha256"])
            != item["topology_sha256"]
        ):
            raise ValueError("conflicting standby topology pins")
        group = groups.setdefault(path.parents[depth + 1], {})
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


def standalone_directory(store, pins, position):
    """Inventory a stopped standalone projection, never a consensus voter."""
    from .envelope_rotation import standalone_control_inventory, storage_controls
    from .managed_generations import JOURNAL_LOCKS, require_idle
    from .replica_directories import (
        STANDALONE_METADATA_OWNER,
        standalone_metadata_store,
    )
    from .retained_inventory import (
        directory_envelope_members,
        validate_standalone_mounts,
    )

    store = store.absolute()
    if not standalone_metadata_store(store):
        raise ValueError("expected metadata/local-state/metadata-apply-store")
    envelopes, required, generations, snapshots = directory_envelope_members(
        store, track_payloads=True
    )
    key = store / "directory.key"
    if (
        envelopes != {key}
        or not required <= envelopes
        or snapshots
        or any(credential_member(path) for path in generations)
    ):
        raise ValueError("unexpected standalone metadata directory dependencies")
    for path, generation in generations.items():
        if pins.setdefault(path, generation) != generation:
            raise ValueError("standalone metadata directory changed during discovery")
    for name in JOURNAL_LOCKS:
        if store / name in generations:
            require_idle(store / name, generations[store / name])
    item = {
        "ref": f"standalone-metadata/{position}",
        "format": "directory_key",
        "path": str(key),
        "owner": STANDALONE_METADATA_OWNER,
        "sha256": pin_inventory_file(key, _pin(key, pins), {})[1],
    }
    validate_standalone_mounts([item], True, pins)
    controls = storage_controls(store, {}, require_logged=True)
    return [item, *standalone_control_inventory(item, {store: controls})]


def main(argv=None):
    from . import replica_envelopes

    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("capture_root", type=Path, nargs="?")
    parser.add_argument(
        "--standalone-metadata-store",
        type=Path,
        action="append",
        default=[],
        help="stopped enrolled metadata/local-state/metadata-apply-store (repeatable)",
    )
    replica_envelopes.add_arguments(parser)
    args = parser.parse_args(argv)
    pins = {}
    try:
        copies = (
            discover(args.capture_root.absolute(), pins) if args.capture_root else []
        )
        for row in copies:
            row["ref"] = "standby/" + row["generation"]
            if row["format"] == "metadata_seed":
                row["ref"] += "/metadata"
        stores = set()
        for store in args.standalone_metadata_store:
            if store.absolute() in stores:
                raise ValueError("duplicate standalone metadata directory")
            stores.add(store.absolute())
            copies.extend(standalone_directory(store, pins, len(stores)))
        if not copies:
            raise ValueError("no encrypted standby seeds or metadata stores discovered")
        register = replica_envelopes.EnvelopeRegister.load(args.replica_envelopes)
        if register is not None:
            register.disk(copies, retained=True)
            register.finish()
        if any(file_generation(p.lstat()) != pin for p, pin in pins.items()):
            raise ValueError("standby capture changed during inventory")
    except (OSError, ValueError, RuntimeError) as exc:
        parser.error(str(exc))
    print(json.dumps({"version": 1, "copies": copies}, sort_keys=True))


if __name__ == "__main__":
    main()
