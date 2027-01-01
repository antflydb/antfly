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

"""Shared graph recovery probes and physical checks for encrypted indexes."""

import hashlib
import json
import re
import stat
import subprocess
from dataclasses import dataclass
from functools import partial, wraps
from pathlib import Path

from .authority import digest_pinned, pin_file
from .evidence import frozen_checkpoint
from .generations import (
    current_generations,
    path_absent,
    recovery_generation,
    root_generation,
)
from .index_controls import (
    CONTROL_SEGMENT_KINDS,
    GENERATION,
    INDEX_DIRECTORIES,
    LEANN_FILES,
    ROOT_POINTER,
    IndexPayloads,
    SecondaryWal,
    checkpoint_members,
    generation_target,
    native_member,
    posting_authority,
    posting_index_name,
    secondary_members,
    validate_authority_pin,
    verify_index_parent,
)
from .key_dependency import EnvelopeDependency, valid_cipher_count


@dataclass(frozen=True)
class GraphEdge:
    """Probe a redirected or cleared edge while former destinations remain readable."""

    source: str
    target: str | None
    previous: tuple[str, ...] = ()

    def documents(self):
        if self.target is None:
            raise ValueError("a cleared edge cannot supply a destination document")
        return {
            self.source: {"_edges": {"links": {"cites": [{"target": self.target}]}}},
            self.target: {"title": "destination"},
        }

    def probes(self):
        if self.target is None:
            yield "forward", "out", self.source, []
        else:
            yield "forward", "out", self.source, [self.target]
            yield "reverse", "in", self.target, [self.source]
        for i, old in enumerate(self.previous):
            yield f"previous{i}", "in", old, []

    def query(self, *, edge_type="cites"):
        return {
            "graph_queries": {
                name: {
                    "index": "links",
                    "traverse": {
                        "start": {"keys": [key]},
                        "direction": direction,
                        "edge_types": [edge_type],
                        "max_depth": 1,
                    },
                }
                for name, direction, key, _ in self.probes()
            },
            "limit": 10,
        }

    def matches(self, body):
        (response,) = body["responses"]
        if response.get("error"):
            raise ValueError("graph recovery query failed")
        results = response["graph_results"]
        return all(
            [node["key"] for node in results[name]["nodes"]] == expected
            for name, _, _, expected in self.probes()
        )


def file_sha256(path):
    return bytes.fromhex(digest_pinned(pin_file(path)))


def _verify_index_file(binary, primary, owner, ring, name, command, path, *args):
    envelope = primary / "directory.key"
    payload_pins = pin_file(path)
    envelope_pins = pin_file(envelope)
    report = json.loads(
        subprocess.check_output(
            [
                binary,
                "storage",
                "verify-directory-" + command,
                path,
                envelope,
                owner,
                ring,
                *args,
            ],
            timeout=10,
        )
    )
    expected = "directory_" + command.replace("-", "_")
    if command == "manifest":
        expected = "directory_manifest_artifact"
    if command == "index-wal" and args[2] in ("--frames-only", "--checkpoint-prefix"):
        expected += "_frames"
    EnvelopeDependency.index_probe(report, owner=owner, expected_format=expected)
    if (
        type(report.get("size_bytes")) is not int
        or report["size_bytes"] != payload_pins[-1][1][2]
        or report.get("sha256") != digest_pinned(payload_pins)
        or report.get("envelope_sha256") != digest_pinned(envelope_pins)
    ):
        raise ValueError(
            f"index receipt differs from physical file or envelope: {path}"
        )
    if report.get("index_name") != name:
        raise ValueError("index name differs from physical owner")
    return report


def _stable_index_scan(scan):
    """Bind the whole stopped replica, CLI and keyring to one offline audit."""

    @wraps(scan)
    def checked(binary, primary, owner, ring, *args, **kwargs):
        sources = [
            *pin_file(binary),
            *pin_file(ring),
            (primary, root_generation(primary, (1 << 63) - 1)),
        ]
        result = scan(binary, primary, owner, ring, *args, **kwargs)
        if not current_generations(sources):
            raise ValueError("index recovery inputs changed during verification")
        return result

    return checked


@_stable_index_scan
def verify_index_repair(binary, primary, owner, ring):
    path = primary / "index_repair.checkpoint"
    report = _verify_index_file(
        binary, primary, owner, ring, None, "index-artifact", path, "index_repair", "0"
    )
    _require_fields(
        report, path, kind="index_repair", artifact_id=0, index_cipher="aes256-gcm"
    )


@_stable_index_scan
def verify_index_lsm(binary, primary, owner, ring, name, scope, subdir=""):
    _verify_index_lsm(binary, primary, owner, ring, name, scope, subdir)


def _index_owner(path, primaries):
    # A repair shadow inherits its table's envelope. A frozen checkpoint
    # nested below that table has an independent owner even if the caller
    # supplied only the live primary for this physical probe.
    return next(
        (
            parent
            for parent in path.parents
            if parent in primaries or frozen_checkpoint(parent)
        ),
        None,
    )


def _payload_files(lane):
    # A suffix glob would omit incomplete publications and other unverified
    # files in retained generations. Only immutable numbered files belong here.
    if not stat.S_ISDIR(lane.lstat().st_mode):
        raise ValueError(f"unexpected index payload directory: {lane}")
    identities = IndexPayloads()
    for path in lane.iterdir():
        if not stat.S_ISREG(path.lstat().st_mode):
            raise ValueError(f"unexpected index payload: {path}")
        identities.claim(path)
        yield path


def _empty_locator(store, pointer):
    # Opening a published index may leave empty WAL/run directories at the
    # original location. Any other member still requires full store checks.
    return stat.S_ISDIR(store.lstat().st_mode) and all(
        path == pointer
        or (
            path.name in ("wal", "runs")
            and stat.S_ISDIR(path.lstat().st_mode)
            and not any(path.iterdir())
        )
        for path in store.iterdir()
    )


def _serving_index_root(verify, primary, name, scope, roots, *, native_v2=False):
    """Select from verified payloads, never from retained generation age."""
    canonical = primary / "indexes" / name
    pointer = canonical / ROOT_POINTER
    if path_absent(pointer):
        if canonical not in roots:
            raise ValueError(f"missing {scope} data at canonical index: {canonical}")
        return canonical

    def receipt(path, kind):
        if not path.is_file() or not stat.S_ISREG(path.lstat().st_mode):
            raise ValueError(f"missing active index control: {path}")
        report = verify("index-artifact", path, kind, "0", name)
        _require_fields(
            report,
            path,
            format="directory_index_artifact",
            kind=kind,
            artifact_id=0,
            index_cipher="aes256-gcm",
            native_v2=native_v2,
        )
        return report.get("target_sha256")

    target = receipt(pointer, "active_index_root")
    for root in roots:
        if target and generation_target(primary, root, name) == target:
            if receipt(root / GENERATION, "index_generation") == target:
                return root
            raise ValueError(f"mismatched active index generation: {root}")
    raise ValueError(f"missing authenticated active index data: {pointer}")


def index_lsm_stores(primary, name, subdir=""):
    """Enumerate the live primary and its repair shadows, excluding frozen roots."""
    return [
        path / subdir
        for path in primary.rglob("indexes/*")
        if path.name == name
        and _index_owner(path, {primary}) == primary
        and ((path / subdir / "wal").is_dir() or (path / subdir / "runs").is_dir())
    ]


def _verify_index_lsm(binary, primary, owner, ring, name, scope, subdir):
    verify = partial(_verify_index_file, binary, primary, owner, ring, name)
    canonical = primary / "indexes" / name
    pointer = canonical / ROOT_POINTER
    published = not path_absent(pointer)
    stores = index_lsm_stores(primary, name, subdir)
    if not stores:
        raise ValueError(f"missing {scope} index store: {primary}")
    verified = set()
    # A cold follower may have flushed all WAL segments into immutable runs.
    for store in stores:
        if published and store == canonical / subdir and _empty_locator(store, pointer):
            continue
        if not (store / "wal.protection").is_file():
            raise ValueError(f"missing WAL protection: {store}")
        # A physical probe can cover only one index. Classify its WAL with
        # the same rules and committed extent checks used by fleet retirement.
        files = [store / "wal.protection"]
        files.extend(path for path in (store / "wal").rglob("*") if not path.is_dir())
        generations = dict(recovery_generation(path) for path in files)
        wal = SecondaryWal()
        for _, path, identity in secondary_members(generations, {primary}):
            if identity.get("lsm_scope") != scope or identity.get("index_name") != name:
                raise ValueError(f"unexpected index WAL scope: {path}")
            if identity["format"] == "directory_manifest_artifact":
                kind = identity["kind"]
                report = verify(
                    "manifest",
                    path,
                    kind,
                    "0",
                    "0",
                    "--lsm-scope",
                    scope,
                    "--index-name",
                    name,
                )
                _require_fields(report, path, **identity, aes256_gcm_frames=0)
                if kind != "wal_protection":
                    wal.control(kind, path, generations)
                continue
            if identity["format"] != "directory_wal_segment":
                raise ValueError(f"unexpected index WAL member: {path}")
            report = verify(
                "wal-segment",
                path,
                identity["lane"],
                str(identity["segment"]),
                "--lsm-scope",
                scope,
                "--index-name",
                name,
            )
            _require_fields(report, path, **identity)
            records = report.get("aes256_gcm_records")
            size = generations[path][2]
            if not valid_cipher_count(records) or bool(size) != bool(records):
                raise ValueError(f"invalid WAL record count: {path}")
            wal.segment(identity, size, records)
            if records:
                verified.add(store)
        wal.verify()
        runs = store / "runs"
        if not runs.exists():
            continue
        for path in _payload_files(runs):
            report = verify(
                "index-artifact",
                path,
                "lsm_run",
                str(int(path.stem)),
                name,
                "--lsm-scope",
                scope,
            )
            _require_fields(
                report,
                path,
                format="directory_index_artifact",
                kind="lsm_run",
                artifact_id=int(path.stem),
                lsm_scope=scope,
                index_cipher="aes256-gcm",
            )
            verified.add(store)
    if not verified:
        raise ValueError(f"no authenticated {scope} index data: {primary}")
    roots = {store.parent if subdir else store for store in verified}
    return _serving_index_root(verify, primary, name, scope, roots)


def _require_fields(report, path, **expected):
    for field, value in expected.items():
        if type(report.get(field)) is not type(value) or report[field] != value:
            raise ValueError(f"index member differs from native {field}: {path}")


def _index_inventory(owners, copies, family):
    """Bind selected stopped members and their envelopes to the same scan."""
    required = {owner / "directory.key" for owner in owners}
    if not required:
        raise ValueError(f"missing {family} primary")
    parents = {}
    observed = []
    members = []
    for row in copies:
        if "disposition" in row:
            continue
        if row.get("format") != "directory_key":
            members.append(row)
            continue
        key = Path(row["path"])
        if key not in required:
            continue
        if key in parents:
            raise ValueError(f"duplicate {family} envelope: {key}")
        if (
            not isinstance(row.get("owner"), str)
            or not row["owner"].strip()
            or (
                "recovery_profile" in row
                and (
                    not isinstance(row["recovery_profile"], str)
                    or not row["recovery_profile"].strip()
                )
            )
            or key.is_symlink()
            or not key.is_file()
        ):
            raise ValueError(f"invalid {family} envelope: {key}")
        pins = pin_file(key)
        if row.get("sha256") != digest_pinned(pins):
            raise ValueError(f"stale {family} envelope: {key}")
        observed.extend(pins)
        parents[key] = row
    if required - parents.keys():
        raise ValueError(f"missing retained {family} envelope")

    def require_digest(path, digest):
        if not stat.S_ISREG(path.lstat().st_mode):
            raise ValueError(f"unexpected {family} member type: {path}")
        pins = pin_file(path)
        if digest != digest_pinned(pins):
            raise ValueError(f"stale {family} member digest: {path}")
        observed.extend(pins)

    def verify(envelope, row, **identity):
        verify_index_parent(Path(), parents[envelope], row)
        path = Path(row["path"])
        _require_fields(row, path, **identity)
        if row["format"] == "directory_index_checkpoint":
            # The native verifier authenticates the entire sealed tree. Its
            # outer digest is not a file hash, so pin the manifest here.
            require_digest(path / "manifest.bin", row.get("manifest_sha256"))
        else:
            require_digest(path, row.get("sha256"))
        validate_authority_pin(row)
        if (
            row["format"] == "directory_index_control"
            and row.get("kind") == "hbc_posting"
        ):
            authority = path.with_name("AUTHORITY")
            if path_absent(authority):
                if "authority_sha256" in row:
                    raise ValueError(f"missing posting authority: {path}")
                observed.append((authority, None))
            else:
                require_digest(authority, row.get("authority_sha256"))

    for member in members:
        yield verify, member
    if not current_generations(observed):
        raise ValueError(f"{family} envelope or member changed during verification")


def partition_vector_files(paths, primaries):
    """Assign each physical member to its nearest declared primary exactly once."""
    grouped = {}
    for path in paths:
        if posting_authority(path) and not path.with_name("CURRENT").is_file():
            raise ValueError("posting authority without current checkpoint")
        identity = native_member(path)
        if identity is None:
            continue
        if not path.is_file():
            raise ValueError("expected a regular index member")
        primary = _index_owner(path, primaries)
        if primary is None:
            raise ValueError(f"vector outside declared table primary: {path}")
        if primary not in primaries:
            raise ValueError("missing frozen vector primary")
        if identity.get("kind", "").startswith("hbc_posting"):
            identity["index_name"] = posting_index_name(path.relative_to(primary))
        grouped.setdefault(primary, {})[path] = identity
    return grouped


def native_vector_files(primary):
    # Publication can move a generation outside indexes/<name>. Inventory
    # the whole stopped primary, including repair shadows with no CURRENT.
    return partition_vector_files(primary.rglob("*"), {primary}).get(primary, {})


def verify_vector_inventory(primaries, copies):
    """Reconcile active and retained files independently of checkpoint membership."""
    expected = {}
    primaries = set(primaries)
    if not primaries:
        raise ValueError("missing vector primary")
    paths = (
        path
        for root in primaries
        if not any(parent in primaries for parent in root.parents)
        for path in root.rglob("*")
    )
    grouped = partition_vector_files(paths, primaries)
    for primary in primaries:
        files = grouped.get(primary, {})
        if not any(
            row["format"] == "directory_index_control" for row in files.values()
        ):
            raise ValueError(f"missing vector checkpoint: {primary}")
        for path, identity in files.items():
            if identity["format"] == "directory_index_wal" and not path.stat().st_size:
                # An empty file has no encrypted frames or committed extent.
                continue
            expected[path] = (primary / "directory.key", identity)

    for verify, row in _index_inventory(primaries, copies, "vector"):
        if (
            row.get("format")
            not in (
                "directory_index_control",
                "directory_index_wal",
                "directory_source_control",
            )
            and row.get("kind") not in CONTROL_SEGMENT_KINDS.values()
        ):
            continue
        path = Path(row["path"])
        entry = expected.pop(path, None)
        if entry is None or Path(row["envelope"]) != entry[0]:
            raise ValueError(f"unexpected vector member or envelope: {path}")
        verify(entry[0], row, **entry[1])
    if expected:
        raise ValueError(f"missing vector member: {next(iter(expected))}")


@_stable_index_scan
def verify_dense_postings(
    binary, primary, owner, ring, name, *additional, recovery_notes=None
):
    """Authenticate all stores and require a checkpoint for each requested index."""
    return _verify_dense_postings(
        binary,
        primary,
        owner,
        ring,
        native_vector_files(primary),
        name,
        *additional,
        recovery_notes=recovery_notes,
    )


@_stable_index_scan
def scan_interrupted_dense_postings(
    binary, primary, owner, ring, name, *, recovery_notes
):
    """Find work for a crashed writer. Never certify a stopped inventory here."""
    # A kill can leave a partial atomic sibling of CURRENT. Only the
    # writer may remove it. Still authenticate the published checkpoint,
    # every retained file and all WAL frames before permitting a restart.
    pending = set()

    def published():
        for path in primary.rglob("*"):
            if path.parent.name in INDEX_DIRECTORIES and path.name.startswith(
                "CURRENT.tmp-"
            ):
                match = re.fullmatch(r"CURRENT\.tmp-(0|[1-9][0-9]{0,19})", path.name)
                info = path.lstat()
                if (
                    match is None
                    or int(match[1]) >= 1 << 64
                    or not stat.S_ISREG(info.st_mode)
                    or info.st_nlink != 1
                ):
                    raise ValueError(f"invalid vector checkpoint staging file: {path}")
                pending.add(path)
            else:
                yield path

    files = partition_vector_files(published(), {primary}).get(primary, {})
    for path in pending:
        if path.with_name("CURRENT") not in files:
            raise ValueError(f"missing published vector checkpoint: {path}")
    unbound = _verify_dense_postings(
        binary, primary, owner, ring, files, name, recovery_notes=recovery_notes
    )
    for path in pending:
        recovery_notes[path] = "interrupted vector checkpoint publication"
    return pending | unbound


def _verify_dense_postings(
    binary, primary, owner, ring, files, name, *additional, recovery_notes
):
    def probe(path, command, *args):
        identity = files[path]
        index = identity.get("index_name")
        report = _verify_index_file(
            binary, primary, owner, ring, index, command, path, identity["kind"], *args
        )
        _require_fields(
            report,
            path,
            **{k: v for k, v in identity.items() if k not in ("format", "index_name")},
        )
        return report

    unbound = set()
    committed = {}
    active = set()
    controls = {}
    descriptors = {}
    postings = {}
    for path, identity in files.items():
        if identity["format"] != "directory_index_control":
            continue
        index = identity.get("index_name")
        control = probe(
            path, "index-control", *(("--index-name", index) if index else ())
        )
        if control["control_cipher"] != "aes256-gcm":
            raise ValueError("invalid index control cipher")
        if recovery_notes is not None:
            controls[path.parent] = (
                control["active_extent"],
                control["sealed_extents"],
            )
        for member, descriptor in checkpoint_members(path, identity, control):
            if "committed_bytes" in descriptor:
                committed[member] = descriptor["committed_bytes"]
                if descriptor["generation"] == control["active_extent"]["generation"]:
                    active.add(member)
            else:
                descriptors[member] = descriptor
        if index:
            authority = path.with_name("AUTHORITY")
            if path_absent(authority):
                if "authority_sha256" in control:
                    raise ValueError(f"missing posting authority: {path}")
            elif control.get("authority_sha256") != digest_pinned(pin_file(authority)):
                raise ValueError(f"posting authority differs from control: {path}")
            postings.setdefault(index, set()).add(path.parent.parent)
    if (
        not {name, *additional} <= postings.keys()
        or not descriptors.keys() <= files.keys()
        or not committed.keys() <= files.keys()
    ):
        raise ValueError(
            "incomplete vector checkpoint membership "
            f"(indexes={len({name, *additional} - postings.keys())}, "
            f"segments={len(descriptors.keys() - files.keys())}, "
            f"logs={len(committed.keys() - files.keys())})"
        )

    serving = {}
    for index in sorted({name, *additional}):
        verify = partial(_verify_index_file, binary, primary, owner, ring, index)
        selected = _serving_index_root(
            verify, primary, index, "dense", postings[index], native_v2=True
        )
        serving[index] = selected
        if selected != primary / "indexes" / index and path_absent(
            selected / "posting-segments" / "AUTHORITY"
        ):
            raise ValueError(f"missing published posting authority: {selected}")

    for path, identity in files.items():
        if identity["format"] == "directory_source_control":
            report = _verify_index_file(
                binary, primary, owner, ring, None, "source-control", path, path.name
            )
            _require_fields(
                report, path, control_name=path.name, control_cipher="aes256-gcm"
            )
            continue
        index = identity.get("index_name")
        if identity["format"] == "directory_index_artifact":
            selector = index or str(identity["shard"])
            report = probe(
                path, "index-artifact", str(identity["artifact_id"]), selector
            )
            if report["index_cipher"] != "aes256-gcm":
                raise ValueError("invalid vector segment cipher")
            descriptor = descriptors.get(path, {})
            for field in ("logical_bytes", "admission_checksum", "segment_checksum"):
                if field in descriptor and (
                    type(report.get(field)) is not int
                    or report[field] != descriptor[field]
                ):
                    raise ValueError(f"index segment differs from CURRENT: {path}")
        elif identity["format"] == "directory_index_wal":
            length = committed.get(path)
            if length is None and path.stat().st_size == 0:
                continue
            # An active file may have later complete appends. Authenticate
            # them through EOF without treating them as committed.
            prefix = length if path in active else None
            if prefix is not None:
                boundary = ("--checkpoint-prefix", str(prefix))
                length = None
            elif length is not None:
                boundary = (str(length),)
            else:
                unbound.add(path)
                boundary = ("--frames-only",)
            report = probe(
                path,
                "index-wal",
                str(identity["generation"]),
                *boundary,
                *(("--index-name", index) if index else ()),
            )
            if (
                (
                    prefix is not None
                    and type(report.get("checkpoint_at_eof")) is not bool
                )
                or (prefix is None and "checkpoint_at_eof" in report)
                or type(report.get("checkpoint_prefix")) is not type(prefix)
                or report.get("checkpoint_prefix") != prefix
                or type(report.get("committed_bytes")) is not type(length)
                or report.get("committed_bytes") != length
                or type(report["aes256_gcm_records"]) is not int
                or report["aes256_gcm_records"] <= 0
            ):
                raise ValueError(f"invalid authenticated WAL coverage: {path}")
            if prefix is not None and not report["checkpoint_at_eof"]:
                unbound.add(path)
            if path in unbound and recovery_notes is not None:
                # Diagnostics only. Physical frames never prove a committed
                # boundary without an authenticated checkpoint.
                stat = path.stat()
                current, sealed = controls.get(path.parent, (None, []))
                recovery_notes[path] = {
                    "size": stat.st_size,
                    "inode": stat.st_ino,
                    "generation": identity["generation"],
                    # The published placement, not the pathname, selects the
                    # serving generation. Unrequested roots remain unclassified.
                    "serving_postings": (
                        path.parent.parent == serving[index]
                        if index in serving
                        else None
                    ),
                    "active_extent": current,
                    "sealed_extents": sealed,
                    "checkpoint_at_eof": report.get("checkpoint_at_eof"),
                }
    # Physical verification covers all frames. The writer must still
    # publish the committed cut for an active suffix before retirement.
    return unbound


@_stable_index_scan
def verify_graph_files(binary, primary, owner, ring, name="links"):
    forward, reverse = (
        _verify_index_lsm(
            binary, primary, owner, ring, name, f"graph_{direction}", direction
        )
        for direction in ("forward", "reverse")
    )
    if forward != reverse:
        raise ValueError("graph directions belong to different generations")


def verify_graph_inventory(primaries, copies, name="links"):
    """Reconcile stopped graph generations, including incomplete repair shadows."""
    _verify_lsm_inventory(primaries, copies, name, "graph")


def verify_sparse_inventory(primaries, copies, name="terms"):
    """Reconcile live and retained sparse LSMs, including root pointers."""
    _verify_lsm_inventory(primaries, copies, name, "sparse")


def _verify_lsm_inventory(primaries, copies, name, family):
    primaries = set(primaries)
    owners = set(primaries)
    files = {}
    for primary in primaries:
        if any(parent in primaries for parent in primary.parents):
            continue
        for root in primary.rglob("indexes/*"):
            if root.name != name:
                continue
            if not stat.S_ISDIR(root.lstat().st_mode):
                raise ValueError(f"unexpected {family} root: {root}")
            owners.add(_index_owner(root, primaries))
            for path in root.rglob("*"):
                if path.is_symlink():
                    raise ValueError(f"unexpected {family} link: {path}")
                if not path.is_dir():
                    files[path] = recovery_generation(path)[1]

    expected = {}
    directions = {}
    for owner, path, identity in secondary_members(files, owners):
        expected[path] = (owner, identity)
        if identity["format"] in (
            "directory_manifest_artifact",
            "directory_index_checkpoint",
        ):
            root = (
                path
                if identity["format"] == "directory_index_checkpoint"
                else path.parent
            )
            if family == "sparse" and identity.get("lsm_scope") == "sparse":
                directions.setdefault((owner, root), set()).add("sparse")
            elif family == "graph" and root.name in ("forward", "reverse"):
                directions.setdefault((owner, root.parent), set()).add(
                    identity["lsm_scope"]
                )

    required = {"sparse"} if family == "sparse" else {"graph_forward", "graph_reverse"}
    complete = {owner for (owner, _), lanes in directions.items() if lanes == required}
    if primaries - complete:
        if family == "sparse":
            raise ValueError("missing sparse index on a primary")
        raise ValueError("missing paired graph directions on a primary")
    for verify, row in _index_inventory(owners, copies, family):
        if row.get("index_name") != name:
            continue
        path = Path(row["path"])
        entry = expected.pop(path, None)
        if entry is None or Path(row["envelope"]) != entry[0] / "directory.key":
            raise ValueError(f"unexpected {family} member or envelope: {path}")
        verify(entry[0] / "directory.key", row, **entry[1])
    if expected:
        raise ValueError(f"missing retained {family} envelope or member")


def _text_generations(primaries, name):
    for primary in primaries:
        if any(p in primaries for p in primary.parents):
            continue  # The outer walk covers nested roots exactly once.
        for lane in primary.rglob("indexes/*/segments"):
            if lane.parent.name == name:
                for path in _payload_files(lane):
                    yield _index_owner(path, primaries), path


def text_segments(primary, name="full_text_index_v0"):
    # A single-key probe authenticates only the primary and its repair shadows.
    return sorted(
        path for owner, path in _text_generations({primary}, name) if owner == primary
    )


def verify_text_inventory(primaries, copies, name="full_text_index_v0"):
    """Match every physical text generation to exactly one inventory entry."""
    expected = {}
    primaries = set(primaries)
    found = set()
    for owner, path in _text_generations(primaries, name):
        found.add(owner)
        expected[path] = owner / "directory.key"
    if missing := primaries - found:
        raise ValueError(f"missing text segments: {next(iter(missing))}")
    for verify, row in _index_inventory(found, copies, "text"):
        if row.get("kind") != "text_segment" or row.get("index_name") != name:
            continue
        path = Path(row["path"])
        envelope = expected.pop(path, None)
        if envelope is None or Path(row["envelope"]) != envelope:
            raise ValueError(f"unexpected text segment or envelope: {path}")
        verify(
            envelope,
            row,
            format="directory_index_artifact",
            artifact_id=int(path.stem),
        )
    if expected:
        raise ValueError(f"missing text segment in inventory: {next(iter(expected))}")


def _leann_generations(primaries, name):
    owners = set(primaries)
    files = {}
    for primary in primaries:
        if any(p in primaries for p in primary.parents):
            continue
        for index in primary.rglob("indexes/*"):
            if index.name != name:
                continue
            if not stat.S_ISDIR(index.lstat().st_mode):
                raise ValueError(f"unexpected LEANN index directory: {index}")
            for path in index.iterdir():
                if not path.name.startswith(("leann.", ROOT_POINTER, GENERATION)):
                    continue
                if not stat.S_ISREG(path.lstat().st_mode) or (
                    path.name.startswith("leann.") and path.name not in LEANN_FILES
                ):
                    raise ValueError(f"unexpected LEANN graph file: {path}")
                owners.add(_index_owner(path, primaries))
                files[path] = recovery_generation(path)[1]
    # The collector owns the placement rules for pointers and generation
    # manifests, including unfinished publications in retained shadows.
    yield from secondary_members(files, owners)


def _leann_probe(binary, primary, owner, ring, name, path, kind, role=0):
    report = _verify_index_file(
        binary,
        primary,
        owner,
        ring,
        name,
        "index-artifact",
        path,
        kind,
        str(role),
        name,
    )
    _require_fields(
        report, path, kind=kind, artifact_id=role, index_cipher="aes256-gcm"
    )
    if kind == "index_generation":
        target = path.parent.relative_to(primary).as_posix().encode()
        _require_fields(report, path, target_sha256=hashlib.sha256(target).hexdigest())
    return report


def _leann_selected(primary, name, filename, control):
    """Only the authenticated canonical pointer can select a repair generation."""
    if not name or Path(name).name != name or name in (".", ".."):
        raise ValueError("invalid LEANN index name")
    canonical = primary / "indexes" / name
    pointer = canonical / ROOT_POINTER
    for path in (primary, canonical.parent, canonical):
        if path.is_symlink():
            raise ValueError(f"linked LEANN index directory: {path}")
    if path_absent(pointer):
        return canonical / filename
    selection = control(pointer, "active_index_root")
    _require_fields(selection, pointer, native_v2=False)
    digest = selection.get("target_sha256")
    # The CLI does not expose decrypted paths. Compare a digest of the
    # complete primary-relative path, never a basename or a generation age.
    matches = [
        shadow / "indexes" / name
        for shadow in primary.glob(".repair-shadow-*")
        if hashlib.sha256(f"{shadow.name}/indexes/{name}".encode()).hexdigest()
        == digest
    ]
    if len(matches) != 1:
        raise ValueError(f"missing authenticated LEANN generation: {pointer}")
    (selected,) = matches
    for directory in (selected.parent.parent, selected.parent, selected):
        if not stat.S_ISDIR(directory.lstat().st_mode):
            raise ValueError(f"invalid LEANN generation directory: {directory}")
    manifest = selected / GENERATION
    generation = control(manifest, "index_generation")
    _require_fields(generation, manifest, target_sha256=digest, native_v2=False)
    return selected / filename


def verify_active_leann(binary, primary, owner, ring, name, *, replicated, poll=False):
    """Authenticate one serving graph. A live poll can discard a superseded probe."""
    filename = "leann.replica" if replicated else "leann.store"
    pins = [*pin_file(binary), *pin_file(ring)]

    def pin(path):
        if not stat.S_ISREG(path.lstat().st_mode):
            raise ValueError(f"invalid LEANN member: {path}")
        pins.extend(pin_file(path))

    pin(primary / "directory.key")

    def control(path, kind):
        pin(path)
        return _leann_probe(binary, primary, owner, ring, name, path, kind)

    path = _leann_selected(primary, name, filename, control)
    if path_absent(path):
        return None
    if path.parent == primary / "indexes" / name:
        pins.append((path.with_name(ROOT_POINTER), None))
    # A live index sync atomically replaces its graph. The native receipt and
    # the independent digest must refer to the same inode. Never retry a
    # change to the verifier, key material, or authenticated selection.
    controls = tuple(pins)
    pin(path)
    observed = pins[-1][1]

    def republished():
        if not poll:
            return False
        current = path.lstat()
        return (
            stat.S_ISREG(current.st_mode)
            and current.st_dev == observed[0]
            and current.st_ino != observed[1]
            and current_generations(controls)
        )

    try:
        _leann_probe(
            binary,
            primary,
            owner,
            ring,
            name,
            path,
            "leann_graph",
            LEANN_FILES[filename],
        )
    except (FileNotFoundError, ValueError, subprocess.CalledProcessError):
        if republished():
            return None
        raise
    if not current_generations(pins):
        if republished():
            return None
        raise ValueError("active LEANN generation changed during verification")
    return path


def verify_leann_inventory(
    primaries, copies, name, *, replicated, binary=None, keyring_profiles=None
):
    """Reconcile live and repair graphs against their owning envelopes."""
    filename = "leann.replica" if replicated else "leann.store"
    primaries = set(primaries)
    if not primaries:
        raise ValueError("no LEANN primary supplied")
    expected = {}
    owners = set(primaries)
    expected_controls = {}
    for owner, path, identity in _leann_generations(primaries, name):
        owners.add(owner)
        if identity["kind"] != "leann_graph":
            expected_controls[path] = (owner / "directory.key", identity["kind"])
        elif path.name != filename:
            raise ValueError(f"unexpected LEANN writer role: {path}")
        else:
            expected[path] = owner / "directory.key"
    controls = {}
    graphs = set(expected)
    for verify, row in _index_inventory(owners, copies, "LEANN"):
        if row.get("index_name") != name:
            continue
        kind = row.get("kind")
        if kind not in ("active_index_root", "index_generation", "leann_graph"):
            continue
        path = Path(row["path"])
        envelope = Path(row["envelope"])
        if kind == "leann_graph":
            if expected.pop(path, None) != envelope:
                raise ValueError(f"unexpected LEANN graph or envelope: {path}")
        else:
            if expected_controls.pop(path, None) != (envelope, kind):
                raise ValueError(f"unexpected LEANN control or envelope: {path}")
            controls[path] = row
        verify(
            envelope,
            row,
            format="directory_index_artifact",
            artifact_id=LEANN_FILES[filename] if kind == "leann_graph" else 0,
        )

    if expected_controls:
        raise ValueError(
            f"missing authenticated LEANN control: {next(iter(expected_controls))}"
        )

    def control(path, kind):
        row = controls.pop(path, None)
        if row is None or row["kind"] != kind or binary is None or not keyring_profiles:
            raise ValueError(f"missing authenticated LEANN control: {path}")
        root = Path(row["envelope"]).parent
        ring = keyring_profiles[row["recovery_profile"]]["keyring"]
        report = _leann_probe(binary, root, row["owner"], ring, name, path, kind)
        _require_fields(
            report, path, sha256=row["sha256"], envelope_sha256=row["envelope_sha256"]
        )
        return report

    for primary in primaries:
        selected = _leann_selected(primary, name, filename, control)
        if selected not in graphs:
            raise ValueError(f"missing live LEANN graph: {primary}")
    if expected:
        raise ValueError(f"missing LEANN graph in inventory: {next(iter(expected))}")
    if binary is not None or keyring_profiles is not None:
        # The live selection consumed only the serving generation's controls.
        for path, row in list(controls.items()):
            control(path, row["kind"])


@_stable_index_scan
def verify_leann_files(binary, primary, owner, ring, name, *, replicated):
    """Authenticate each graph against the selected placement's writer role."""
    filename = "leann.replica" if replicated else "leann.store"
    active = verify_active_leann(
        binary, primary, owner, ring, name, replicated=replicated
    )
    if active is None:
        raise ValueError(f"missing live LEANN graph: {primary}")
    for root, path, identity in _leann_generations({primary}, name):
        if root != primary or path == active:
            continue
        if identity["kind"] != "leann_graph":
            # The live probe already authenticated the selected controls.
            if path.name == GENERATION and path.parent != active.parent:
                _leann_probe(
                    binary, primary, owner, ring, name, path, "index_generation"
                )
            continue
        if path.name != filename:
            raise ValueError(f"unexpected LEANN writer role: {path}")
        _leann_probe(
            binary,
            primary,
            owner,
            ring,
            name,
            path,
            "leann_graph",
            LEANN_FILES[filename],
        )


@_stable_index_scan
def verify_text_segments(binary, primary, owner, ring, name="full_text_index_v0"):
    segments = text_segments(primary, name)
    if not segments:
        raise ValueError(f"missing text segments: {primary}")
    verify = partial(_verify_index_file, binary, primary, owner, ring, name)
    for path in segments:
        segment_id = int(path.stem)
        report = verify("index-artifact", path, "text_segment", str(segment_id), name)
        _require_fields(
            report,
            path,
            kind="text_segment",
            artifact_id=segment_id,
            index_cipher="aes256-gcm",
        )
    _serving_index_root(
        verify, primary, name, "text", {path.parent.parent for path in segments}
    )
