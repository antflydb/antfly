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
from .evidence import auth_root_id, file_generation, pin_inventory_file, unique_fields
from .generations import path_absent
from .replica_directories import (
    STANDALONE_METADATA_OWNER,
    standalone_metadata_store,
    standby_activation_root,
)
from .standby_seed import SEEDS

# Match seed_capture.zig, seed_topology.zig and validation.isIdentifier.
TOPOLOGY = "TOPOLOGY.json"
STATEMENT_PAGE_READER = 65
MAX_TOPOLOGY = 64 * 1024 * 1024
MAX_ARTIFACT_BYTES = 64 * 1024**3
PLAINTEXT_METADATA = "standalone-metadata.bin"
SEED_NAMES = {seed.path.name: fmt for fmt, seed in SEEDS.items()}
SEED_NAMES["auth-seed.json"] = None
ACTIVATED_STORES = {
    "metadata_seed": "metadata/local-state/metadata-apply-store",
    "auth_seed": "metadata/auth",
}
# The capture, activation and generation GC writers reserve these prefixes
# in specific directories. Detached copies can reuse the names elsewhere.
CAPTURING = ".capturing-"
INSTALLING = ".installing-"
GC_TOMBSTONE = ".gc-"


def interrupted_member(root, path, *, activation):
    """Would this live path contradict a settled standby walk at root?"""
    parts = path.relative_to(root).parts
    if parts and parts[0].startswith(CAPTURING):
        return True
    if len(parts) < 2 or not (
        parts[0] == "generations" or (activation and parts[0] == "live-generations")
    ):
        return False
    return parts[1].startswith(GC_TOMBSTONE) or (
        activation and parts[1].startswith(INSTALLING)
    )


def credential_member(path):
    return path.name.casefold() in SEED_NAMES


def conflicting_metadata(path, seeds):
    return path.name.casefold() == PLAINTEXT_METADATA and (
        path.with_name(SEEDS["metadata_seed"].path.name) in seeds
    )


def _generation_directory(content):
    # A capture wraps the portable files in content/. Activation keeps an
    # immutable copy directly under generations/<id>, separate from the
    # mutable database in live-generations/<id>.
    if content.name == "content" and content.parent.parent.name == "generations":
        return content.parent
    if content.parent.name == "generations":
        return content
    return None


def standby_generation_scope(content, generation):
    """Identify the whole physical namespace of an immutable, topology-bound seed."""
    directory = _generation_directory(content)
    if directory is None or directory.name != generation:
        raise ValueError("invalid standby capture identity")
    return directory.parent.parent, directory == content


def verify_historical_metadata(paths, observed):
    """A remounted .bin is exempt only if its captured topology still agrees."""
    for path in paths:
        generation = _generation_directory(path.parent)
        if generation is None:
            raise ValueError("unverified mounted plaintext standby metadata")
        pins, legacy = {}, set()
        # Replay the entire declaration, including its sibling auth artifact,
        # only after all physical members have been observed on this mount.
        list(
            _generation(generation, pins, legacy, activation=generation == path.parent)
        )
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
        or name.startswith(GC_TOMBSTONE)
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


def _generation(path, pins, plaintext, *, activation=False):
    _identifier(path.name)
    content = path if activation else path / "content"
    _pin(path, pins, True)
    if activation:
        if path.name.startswith(INSTALLING) or not path_absent(path / "content"):
            raise ValueError("pending or ambiguous standby activation")
    else:
        if not path_absent(path / TOPOLOGY):
            raise ValueError("ambiguous standby capture")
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
        or doc["format_version"] not in (3, 4, 5)
        or doc.get("generation") != path.name
        or type(doc.get("auth_enabled")) is not bool
    ):
        raise ValueError("invalid standby capture topology")
    # V5 applies to all new seeds, even if no further statements appear in
    # the log. Preserve the original declarations on historical captures.
    reader = doc.get("minimum_artifact_journal_reader")
    if doc["format_version"] == 5:
        if type(reader) is not int or reader != STATEMENT_PAGE_READER:
            raise ValueError("invalid standby artifact journal reader")
    elif reader is not None:
        raise ValueError("unexpected standby artifact journal reader")
    # Released public v3 seeds can share a capture root with new generations.
    # Protected artifacts require explicit declarations and a native audit.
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
        yield _artifact(path.name, content, "auth_seed", artifact, fingerprint, pins)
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
        yield _artifact(
            path.name, content, "metadata_seed", metadata, fingerprint, pins
        )


def _artifact(generation, content, fmt, artifact, fingerprint, pins):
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
        "generation": generation,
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


def _activation_stores(root, pins, copies, *, observed=None):
    """Include protected catalogs and credentials after the active pointer advances."""
    live = root / "live-generations"
    if path_absent(live):
        return set()
    _pin(live, pins, True)
    roster = pins if observed is None else observed
    protected = {(row["generation"], row["format"]) for row in copies}
    stores = set()
    with os.scandir(live) as children:
        for child in children:
            _identifier(child.name)
            if (
                child.name.startswith(INSTALLING)
                or (root / "generations" / child.name) not in roster
            ):
                raise ValueError("pending or orphaned standby activation")
            generation = live / child.name
            _pin(generation, pins, True)
            for fmt, suffix in ACTIVATED_STORES.items():
                # Symlinks have been excluded by the physical roster. Historical
                # plaintext stores may gain protection after materialization.
                store = generation / suffix
                if (child.name, fmt) in protected or (
                    store in roster
                    and (
                        not path_absent(store / "directory.key")
                        or not path_absent(store / "wal.protection")
                    )
                ):
                    _pin(store, pins, True)
                    _pin(store / "directory.key", pins)
                    stores.add(store)
    return stores


def _declared_generations(root, pins, plaintext, *, activation, observed=None):
    if not root.is_absolute() or root.resolve(strict=True) != root:
        raise ValueError("expected a physical standby capture root")
    _pin(root, pins, True)
    with os.scandir(root) as entries:
        if any(entry.name.startswith(CAPTURING) for entry in entries):
            raise ValueError("pending standby capture")
    generations = root / "generations"
    _pin(generations, pins, True)
    copies = []
    with os.scandir(generations) as children:
        for child in children:
            if observed is not None and generations / child.name not in observed:
                raise ValueError("unobserved standby generation")
            copies.extend(
                _generation(
                    generations / child.name, pins, plaintext, activation=activation
                )
            )
    return copies


def discover(root, pins, *, activation=False, stores=None):
    plaintext = set()
    copies = _declared_generations(root, pins, plaintext, activation=activation)
    _check_physical_roster(root, copies, pins, plaintext)
    if activation:
        installed = _activation_stores(root, pins, copies)
        if stores is not None:
            stores.update(installed)
    return sorted(copies, key=lambda row: row["generation"])


def verify_mounted_standby(inventory, observed, envelopes, historical):
    """Replay the generation roster after the bounded physical mount walk."""
    remaining = set(historical)
    for root, activation in inventory.standby_roots.items():
        if root not in observed:
            raise ValueError("unobserved standby root")
        pins, legacy = {}, set()
        copies = _declared_generations(
            root, pins, legacy, activation=activation, observed=observed
        )
        installed = (
            _activation_stores(root, pins, copies, observed=observed)
            if activation
            else ()
        )
        if not pins.items() <= observed.items() or any(
            store / "directory.key" not in envelopes for store in installed
        ):
            raise ValueError("incomplete mounted standby inventory")
        for row in copies:
            path = Path(row["path"])
            topology = SEEDS[row["format"]].content(path) / TOPOLOGY
            if (
                inventory.standby_seeds.get(path) != (row["format"], row["generation"])
                or inventory.payloads.get(path) != row["sha256"]
                or inventory.payloads.get(topology) != row["topology_sha256"]
            ):
                raise ValueError("mounted standby generation differs from audit")
        remaining.difference_update(legacy)
    verify_historical_metadata(remaining, observed)


def _root_scope(activation, seeds):
    return {"kind": "activation" if activation else "capture", "seed_count": len(seeds)}


def validate_captures(copies, pins, standby_roots):
    """Replay path bindings offline and rediscover sibling copies on the collector."""
    groups = {}
    topologies = {}
    declared = set()
    live_generations = set()
    for item in copies:
        if "disposition" in item:
            continue
        path = Path(item["path"])
        fmt = item["format"]
        if fmt == "directory_key" and path.name == "directory.key":
            declared.add(path.parent)
            root = standby_activation_root(path.parent)
            if root is not None:
                generation = path.relative_to(root).parts[1]
                _identifier(generation)
                if generation.startswith(INSTALLING):
                    raise ValueError("pending standby activation")
                if path.parent.name == "auth":
                    if auth_root_id(item["owner"]) is None:
                        raise ValueError("incorrect activated credential owner")
                elif item["owner"] != STANDALONE_METADATA_OWNER:
                    raise ValueError("incorrect activated metadata owner")
                live_generations.add(root / "live-generations" / generation)
                # Omission of every seed must not suppress discovery when
                # an activated directory still identifies the physical root.
                groups.setdefault((root, True), {})
        if credential_member(path) and SEED_NAMES.get(path.name) != fmt:
            raise ValueError("invalid standby credential classification")
        if fmt not in SEEDS:
            continue
        _identifier(item.get("generation"))
        seed = SEEDS[fmt]
        suffix = seed.path.parts
        parts = path.parts
        content = seed.content(path) if parts[-len(suffix) :] == suffix else None
        generation = _generation_directory(content) if content is not None else None
        if generation is None:
            if (
                "topology_sha256" in item
                or (content is not None and content.name == "content")
                or ("generations" in parts and credential_member(path))
            ):
                raise ValueError("unexpected topology on detached standby credentials")
            continue
        _identifier(generation.name)
        scope = standby_generation_scope(content, item["generation"])
        _, activation = scope
        if (
            not path.is_absolute()
            or str(path) != item["path"]
            or ".." in parts
            or (activation and generation.name.startswith(INSTALLING))
            or type(item.get("size_bytes")) is not int
            or not 0 < item["size_bytes"] <= MAX_ARTIFACT_BYTES
            or not isinstance(item.get("topology_sha256"), str)
            or not re.fullmatch("[0-9a-f]{64}", item["topology_sha256"])
        ):
            raise ValueError("invalid standby capture identity")
        if (
            topologies.setdefault(content, item["topology_sha256"])
            != item["topology_sha256"]
        ):
            raise ValueError("conflicting standby topology pins")
        group = groups.setdefault(scope, {})
        if path in group:
            raise ValueError("duplicate standby capture generation")
        group[path] = item
    # A walk driven only by the remaining rows cannot rediscover a capture
    # after its last row is lost. Compare with the collector's root roster
    # before any physical reads, including during offline fleet reconciliation.
    if (
        not isinstance(standby_roots, dict)
        or len(standby_roots) != len(groups)
        or any(
            not isinstance(item, dict) or type(item.get("seed_count")) is not int
            for item in standby_roots.values()
        )
        or any(
            standby_roots.get(str(root)) != _root_scope(activation, expected)
            for (root, activation), expected in groups.items()
        )
    ):
        raise ValueError("incomplete or changed standby capture inventory")
    # A listed live directory establishes activation for this generation
    # even offline. Every protected sibling then needs its own envelope and
    # WAL controls. Other generations may have only their immutable seeds.
    for (root, activation), expected in groups.items():
        if not activation:
            continue
        for seed in expected.values():
            live = root / "live-generations" / seed["generation"]
            if (
                live in live_generations
                and live / ACTIVATED_STORES[seed["format"]] not in declared
            ):
                raise ValueError("incomplete activated directory inventory")
    if pins is not None:
        for (root, activation), expected in groups.items():
            installed = set()
            found = discover(root, pins, activation=activation, stores=installed)
            if not installed <= declared:
                raise ValueError("incomplete activated directory inventory")
            if len(found) != len(expected) or any(
                not row.items() <= expected.get(Path(row["path"]), {}).items()
                for row in found
            ):
                raise ValueError("incomplete or changed standby capture inventory")


def standalone_directory(store, pins, position, *, auth=False):
    """Inventory a stopped standalone projection, never a consensus voter."""
    from .envelope_rotation import standalone_control_inventory, storage_controls
    from .managed_generations import JOURNAL_LOCKS, require_idle
    from .metadata_auth import AuthMount
    from .retained_inventory import (
        directory_envelope_members,
        validate_standalone_mounts,
    )

    store = store.absolute()
    if auth:
        if store.name != "auth" or standby_activation_root(store) is None:
            raise ValueError("expected activated metadata/auth")
    elif not standalone_metadata_store(store):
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
    owner = STANDALONE_METADATA_OWNER
    if auth:
        _pin(store / "root_identity.checkpoint", pins)
        owner = AuthMount.capture(store, store.lstat(), "auth").owner
    item = {
        "ref": f"standalone-auth/{position}"
        if auth
        else f"standalone-metadata/{position}",
        "format": "directory_key",
        "path": str(key),
        "owner": owner,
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
        "--activation-root",
        type=Path,
        action="append",
        default=[],
        help="stopped activation target with raw and live generations (repeatable)",
    )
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
        copies = []
        roster = {}
        roots = set()
        installed = set()
        # An operator may already have listed a physical installed store. Its
        # immutable seed and sibling generations require the same coverage.
        targets = [p.absolute() for p in args.activation_root]
        for store in args.standalone_metadata_store:
            target = standby_activation_root(store.absolute())
            if target is not None and target not in targets:
                targets.append(target)
        for index, source in enumerate([args.capture_root, *targets]):
            if source is None:
                continue
            root = source.absolute()
            if root in roots:
                raise ValueError("duplicate standby root")
            roots.add(root)
            installed_before = len(installed)
            rows = discover(root, pins, activation=index > 0, stores=installed)
            if rows or len(installed) > installed_before:
                roster[str(root)] = _root_scope(index > 0, rows)
            prefix = f"standby-activation/{index}" if index else "standby"
            for row in rows:
                row["ref"] = prefix + "/" + row["generation"]
                if row["format"] == "metadata_seed":
                    row["ref"] += "/metadata"
            copies.extend(rows)
        stores = set()
        for store in args.standalone_metadata_store:
            if store.absolute() in stores:
                raise ValueError("duplicate standalone metadata directory")
            stores.add(store.absolute())
            copies.extend(standalone_directory(store, pins, len(stores)))
        for store in sorted(installed - stores):
            stores.add(store)
            copies.extend(
                standalone_directory(
                    store, pins, len(stores), auth=store.name == "auth"
                )
            )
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
    inventory = {"version": 1, "copies": copies}
    if roster:
        inventory["standby_roots"] = roster
    print(json.dumps(inventory, sort_keys=True))


if __name__ == "__main__":
    main()
