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

"""Native index member and checkpoint identities shared by recovery and retirement."""

import hashlib
import os
import re
import stat
import struct
from collections import defaultdict
from pathlib import Path

from .evidence import (
    canonical_json_sha256,
    file_generation,
    split_shadow_primary,
    table_primary,
)

from .key_dependency import ARCHIVE_CIPHERS, valid_cipher_count

SOURCE_CONTROL_NAMES = ("SOURCE_CHECKPOINT", "SOURCE_DIRECTORY", "GC_DEADLINE")

CONTROL_SEGMENT_KINDS = {
    "exact_vector": "exact_vector_block",
    "source_vector": "source_vector_block",
    "hbc_posting": "hbc_posting_segment",
}

VECTOR_SUFFIXES = (".afvw", ".afpw", ".afvb", ".afps")
VECTOR_METADATA = ".afvmeta"
VECTOR_INPUT_SUFFIXES = (*VECTOR_SUFFIXES, VECTOR_METADATA)
INDEX_DIRECTORIES = {
    "vector-blocks": "exact_vector",
    "source-vectors": "source_vector",
    "posting-segments": "hbc_posting",
}


# The two plaintext seek lists are never emitted by protected writers.
WAL_CONTROLS = {
    "index": ("wal_current", 68),
    "checkpoint.index": ("wal_checkpoint", 68),
    "replay.index": ("wal_replay", 84),
    "replay-main.segments": None,
    "replay.segments": None,
}
WAL_RECEIPTS = {spec[0]: (name, spec[1]) for name, spec in WAL_CONTROLS.items() if spec}
PROTECTION_MARKERS = {"wal_protection", "unlogged_protection"}
for marker in PROTECTION_MARKERS:
    WAL_RECEIPTS[marker] = ("wal.protection", 64)


SECONDARY_INDEX_VERSION = 6
REPAIR = "index_repair.checkpoint"
ROOT_POINTER = ".antfly-active-index-root"
REBUILD = "rebuild.state"
GENERATION = ".antfly-index-generation"
LEANN_FILES = {"leann.store": 0, "leann.replica": 1}
SECONDARY_SUFFIXES = (".seg", ".log", ".tbl")
LSM_SUBDIRECTORIES = {
    "index": "text_catalog",
    "wal": "text_wal",
    "forward": "graph_forward",
    "reverse": "graph_reverse",
}


def repair_candidate(name):
    # The direct writer uses .tmp-index-repair and NativeStorage uses
    # .tmp-<nonce>. Unknown staging names also block clearance.
    return name == REPAIR or name.startswith(REPAIR + ".tmp-")


def _staged_name(name):
    return ".tmp-" in name or name.endswith(".tmp")


def secondary_candidate(name):
    return (
        name in LEANN_FILES
        or name in WAL_CONTROLS
        or name in (ROOT_POINTER, GENERATION)
        or repair_candidate(name)
        or name.startswith(REBUILD)
        or name in ("manifest.bin", "wal.protection")
        or name.startswith("manifest-")
        or name.endswith(SECONDARY_SUFFIXES)
        or _staged_name(name)
    )


def require_settled_index_publication(path, primaries):
    """Reject writer-owned staging without opening any encrypted payloads."""
    if not _staged_name(path.name):
        return
    primary = next((p for p in path.parents if p in primaries), None)
    if primary is None:
        return
    if path.parent == primary and repair_candidate(path.name):
        raise ValueError("unfinished or invalid index repair checkpoint")
    if path.parent.name in INDEX_DIRECTORIES:
        # Source vectors can live outside indexes/, including in repair shadows.
        native_member(path)
    relative = path.relative_to(primary).parts
    if "indexes" in relative:
        parts = relative[relative.index("indexes") + 1 :]
        if len(parts) == 1 and path.is_dir():
            return  # A user index name can itself end in .tmp or contain .tmp-.
    elif relative[0] != "change_journal":
        return
    raise ValueError(f"unfinished secondary index publication: {path}")


def secondary_envelopes(path):
    """A retained payload still needs its physical table even without a WAL."""
    if repair_candidate(path.name) and table_primary(path.parent):
        return (path.parent / "directory.key",)
    # Source stores and shared vector blocks can be siblings of indexes/,
    # including inside a repair shadow on a retained generation.
    if path.parent.name in ("source-vectors", "vector-blocks"):
        table = path.parent.parent
        if table.name.startswith(".repair-shadow-"):
            table = table.parent
        else:
            table = split_shadow_primary(table)
        if table_primary(table):
            return (table / "directory.key",)
    if "indexes" not in path.parts:
        return ()
    for parent in path.parents:
        if parent.name != "indexes":
            continue
        table = parent.parent
        if table.name.startswith(".repair-shadow-"):
            table = table.parent
        else:
            table = split_shadow_primary(table)
        if table_primary(table):
            return (table / "directory.key",)
    return ()


def _control_prefix(path, generations, length=32):
    # Interpret these bytes only as candidate identities. The native verifier
    # checks the MAC and exact file digest before any dependency can clear.
    fd = os.open(path, os.O_RDONLY | os.O_NOFOLLOW | os.O_NONBLOCK)
    with os.fdopen(fd, "rb") as stream:
        info = os.fstat(fd)
        if not stat.S_ISREG(info.st_mode) or file_generation(info) != generations[path]:
            raise ValueError("changed secondary index control")
        return stream.read(length)


def _require_store_scope(parts, scope, name):
    if (
        not parts
        or parts[0] != name
        or not (
            (len(parts) == 1 and scope in ("sparse", "hbc_compatibility"))
            or (
                len(parts) == 2
                and parts[1] in LSM_SUBDIRECTORIES
                and LSM_SUBDIRECTORIES[parts[1]] == scope
            )
        )
    ):
        raise ValueError("wrong active index store scope")


def _lsm_identity(store, parts, generations):
    if len(parts) == 2:
        scope = LSM_SUBDIRECTORIES.get(parts[1])
    elif len(parts) == 1:
        scope = (
            "hbc_compatibility"
            if store / "posting-segments" in generations
            or any(store / name in generations for name in LEANN_FILES)
            else "sparse"
        )
    else:
        scope = None
    if not scope:
        raise ValueError("unknown secondary index store")
    return dict(lsm_scope=scope, index_name=parts[0])


def _manifest_members(store, members, generations, *, direct=False):
    descriptor = store / "manifest.bin"
    if descriptor not in members:
        # A native dense generation drops its compatibility LSM descriptor
        # and data lanes on publication. A retained checkpoint and its first
        # journal still require separate authenticated receipts. Both bind
        # the same ID and the journal commits to the successor sequence.
        if (
            store / "posting-segments" not in generations
            or store / "runs" in generations
            or store / "wal" in generations
            or len(members) != 2
        ):
            raise ValueError("missing secondary index manifest")
        checkpoint, journal = sorted(members)
        match = re.fullmatch(r"manifest-([1-9][0-9]*)[.]checkpoint", checkpoint.name)
        if not match or journal != checkpoint.with_suffix(".journal"):
            raise ValueError("unpaired dense compatibility checkpoint")
        number = int(match[1])
        raw = _control_prefix(journal, generations)
        first = int.from_bytes(raw[16:24], "little")
        if (
            len(raw) < 24
            or raw[:8] != b"AFDMSEG1"
            or int.from_bytes(raw[8:16], "little") != number
            or not first
        ):
            raise ValueError("invalid dense compatibility journal")
        identity = dict(format="directory_manifest_artifact", manifest_id=number)
        yield checkpoint, dict(identity, kind="checkpoint", sequence=first - 1)
        yield journal, dict(identity, kind="journal", sequence=first)
        return
    header = _control_prefix(descriptor, generations)
    # The current writer uses different authenticated checkpoints for an
    # independently wrapped directory and a parent-derived child store.
    if header[:8] == (b"AFDMCK03" if direct else b"AFDMCK04"):
        if len(members) != 1:
            raise ValueError("mixed sealed and segmented secondary index")
        if store / "wal.protection" in generations:
            # A live writer can start from a materialized checkpoint. Verify
            # this control and its mutable WAL and runs separately.
            yield (
                descriptor,
                dict(
                    format="directory_manifest_artifact",
                    kind="sealed",
                    manifest_id=0,
                    sequence=0,
                ),
            )
        else:
            yield store, dict(format="directory_index_checkpoint")
        return
    if header[:8] != b"AFDMSET1" or generations[descriptor][2] != 64:
        raise ValueError("invalid secondary index descriptor")
    checkpoint, first, sequence = (
        int.from_bytes(header[i : i + 8], "little") for i in (8, 16, 24)
    )
    if (
        not checkpoint
        or not first
        or store / f"manifest-{checkpoint}.checkpoint" not in members
    ):
        raise ValueError("missing current secondary index checkpoint")
    fmt = "directory_manifest_artifact"
    yield (
        descriptor,
        dict(format=fmt, kind="descriptor", manifest_id=checkpoint, sequence=sequence),
    )
    links, journals = {}, {}
    for path in members - {descriptor}:
        match = re.fullmatch(
            r"manifest-([1-9][0-9]*)[.](journal|checkpoint|next)", path.name
        )
        if not match or int(match[1]) >= 2**64:
            raise ValueError("invalid secondary index manifest member")
        number, kind = int(match[1]), match[2]
        identity = dict(format=fmt, kind=kind, manifest_id=number)
        if kind == "checkpoint":
            # Historical checkpoints need an independently supplied sequence.
            if number == checkpoint:
                identity["sequence"] = sequence
        else:
            raw = _control_prefix(path, generations)
            magic = b"AFDMSEG1" if kind == "journal" else b"AFDMNXT1"
            if raw[:8] != magic or int.from_bytes(raw[8:16], "little") != number:
                raise ValueError("secondary manifest header differs from filename")
            value = identity["sequence"] = int.from_bytes(raw[16:24], "little")
            if kind == "journal":
                journals[number] = value
            elif value <= number:
                raise ValueError("invalid secondary index manifest link")
            else:
                links[number] = value
        yield path, identity
    if journals.get(first) != sequence + 1:
        raise ValueError("secondary index journal differs from checkpoint")
    if any(src not in journals or dst not in journals for src, dst in links.items()):
        raise ValueError("missing linked secondary index journal")


def _secondary_control(path, parts, generations):
    """Recognize metadata owned by the LSM or separate vector verifier."""
    if native_member(path) is not None or posting_authority(path):
        return True
    if len(parts) < 2 or path.name not in {"writer.lock", "wal.lock"}:
        return False
    _lsm_identity(path.parent, parts[:-1], generations)
    return generations[path][2] == 0


def wal_store(path, kind):
    name, _ = WAL_RECEIPTS[kind]
    if path.name != name:
        raise ValueError("misplaced secondary index WAL control")
    if kind in PROTECTION_MARKERS:
        return path.parent
    if path.parent.name != "wal":
        raise ValueError("misplaced secondary index WAL control")
    return path.parent.parent


JOURNAL_SCOPE = ("change_journal", "change_journal")


def journal_envelopes(base, copies, primaries):
    """Resolve each independent journal under its exact table generation."""
    journals = {}
    for item in copies:
        if item["format"] != "directory_key" or "disposition" in item:
            continue
        path = Path(os.path.abspath(base / item["path"]))
        if path.name != "directory.key" or path.parent.name != "change_journal":
            continue
        primary = path.parent.parent
        if primary not in primaries:
            continue
        if (
            "secondary_index_version" in item
            or "inherited_journal_marker_sha256" in item
        ):
            raise ValueError("independent journal cannot be a secondary root")
        if primaries[primary].get("secondary_index_version") != SECONDARY_INDEX_VERSION:
            raise ValueError("missing independent journal coverage declaration")
        if "inherited_journal_marker_sha256" in primaries[primary]:
            raise ValueError("conflicting journal enrollment")
        if path.parent in journals:
            raise ValueError("duplicate independent journal envelope")
        journals[path.parent] = item
    return journals


class IndexPayloads:
    """Bind each numbered run or text segment once per physical generation."""

    def __init__(self):
        self._claimed = defaultdict(set)

    def claim(self, path):
        lane = path.parent
        suffix = {"runs": ".tbl", "segments": ".seg"}.get(lane.name)
        if path.suffix != suffix or not re.fullmatch("[0-9]+", path.stem):
            raise ValueError(f"unexpected secondary index payload: {path}")
        number = int(path.stem)
        if number >= 2**64:
            raise ValueError("invalid secondary index identity")
        # Preserve padded filenames but never allow two spellings of one
        # artifact ID under the same generation and key.
        ids = self._claimed[lane]
        if number in ids:
            raise ValueError(f"duplicate index payload identity: {path}")
        ids.add(number)
        return number


def rebuild_identity(relative):
    """Only direct children of an index bind the native owner generation."""
    parts = relative
    if len(parts) == 4 and parts[0].startswith(".repair-shadow-"):
        parts = parts[1:]
    if len(parts) != 3 or parts[0] != "indexes":
        raise ValueError("invalid index rebuild cursor location")
    filename = parts[2]
    generation = 0
    if filename != REBUILD:
        match = re.fullmatch(r"rebuild\.state\.g-([0-9a-f]{16})", filename)
        if match is None or not (generation := int(match[1], 16)):
            raise ValueError("invalid index rebuild cursor generation")
    return dict(
        format="directory_index_artifact",
        kind="index_rebuild_cursor",
        index_name=parts[1],
        artifact_id=generation,
    )


def secondary_members(generations, primaries, independent=()):
    """Identify mounted secondary files, including retained repair generations."""
    manifests = {}
    payloads = []
    identities = IndexPayloads()
    inherited = set()
    unowned = set()
    if isinstance(primaries, dict):
        for root, parent in primaries.items():
            store = root / "change_journal"
            if "inherited_journal_marker_sha256" in parent:
                inherited.add(store)
            elif store / "directory.key" in generations:
                if store not in independent:
                    raise ValueError("missing independent journal envelope")
            elif store in generations:
                # An empty directory has no retained payload. Enrollment
                # markers independently require a replica's own envelope.
                unowned.add(store)
    # SQL UNLOGGED disables the row WAL and its independently keyed
    # change journal together. Missing files only select candidates. Both
    # domain-separated markers must authenticate under their own keys.
    unlogged = {s for s in independent if s / "wal/index" not in generations}
    unlogged_roots = unlogged | {s.parent for s in unlogged}
    for store in unlogged_roots:
        marker = store / "wal.protection"
        if marker not in generations or generations[marker][2] != 64:
            raise ValueError("missing unlogged protection marker")
        yield (
            store,
            marker,
            dict(
                format="directory_manifest_artifact",
                kind="unlogged_protection",
                manifest_id=0,
                sequence=0,
            ),
        )
    for store in inherited.union(independent):
        if (
            (store / "directory.key" in generations) != (store in independent)
            or store / "wal.protection" not in generations
            or store / "manifest.bin" not in generations
            or (store not in unlogged and store / "wal/index" not in generations)
        ):
            kind = "independent" if store in independent else "inherited"
            raise ValueError(f"incomplete {kind} journal enrollment")

    def identity_for(store, parts):
        if store in independent:
            return {}
        if store in inherited:
            return dict(lsm_scope="change_journal", index_name="change_journal")
        return _lsm_identity(store, parts, generations)

    for path in generations:
        require_settled_index_publication(path, primaries)
        if unlogged_roots:
            if path.parent in unlogged_roots and path.name == "wal.protection":
                continue
            if (path.parent.name == "wal" and path.parent.parent in unlogged_roots) or (
                path.parent in unlogged_roots and path.name == "wal.log"
            ):
                raise ValueError("unexpected WAL in unlogged store")
        if path.parent in primaries and repair_candidate(path.name):
            if path.name != REPAIR or path.is_dir():
                raise ValueError("unfinished or invalid index repair checkpoint")
            yield (
                path.parent,
                path,
                dict(
                    format="directory_index_artifact",
                    kind="index_repair",
                    artifact_id=0,
                ),
            )
            continue
        if "indexes" not in path.parts and not (
            (inherited or independent or unowned) and "change_journal" in path.parts
        ):
            continue
        primary = next((p for p in path.parents if p in primaries), None)
        if primary is None:
            continue
        relative = path.relative_to(primary).parts
        if relative[:1] == ("change_journal",):
            store = primary / "change_journal"
            if store in unowned and path != store:
                raise ValueError("missing inherited journal enrollment")
            if (store not in inherited and store not in independent) or path == store:
                continue
            # The primary receipt already authenticates the journal marker.
            # Never classify a similarly named index as an inherited journal.
            if store in independent:
                primary = store
            if path == store / (
                "directory.key" if store in independent else "wal.protection"
            ):
                continue
            if path.is_dir():
                if relative[1:] not in (("runs",), ("wal",), ("wal", "replay")):
                    raise ValueError("unexpected change journal directory")
                continue
            if (
                len(relative) == 2
                and path.name in ("writer.lock", "wal.lock")
                and generations[path][2] == 0
            ):
                continue
            if not (
                (store in independent and path == store / "wal.protection")
                or (
                    len(relative) == 2
                    and (
                        path.name == "manifest.bin" or path.name.startswith("manifest-")
                    )
                )
                or (relative[1:-1] == ("runs",) and path.suffix == ".tbl")
                or (
                    relative[1:-1] == ("wal",)
                    and (path.name in WAL_CONTROLS or path.suffix == ".log")
                )
                or (relative[1:-1] == ("wal", "replay") and path.suffix == ".log")
            ):
                raise ValueError(f"unexpected change journal member: {path}")
            parts = relative
        elif "indexes" in relative:
            parts = relative[relative.index("indexes") + 1 :]
        else:
            continue
        if (
            path.name == ".antfly-generation-directory"
            and len(relative) in (3, 4)
            and relative[0].startswith(".repair-shadow-")
            and relative[1] == "indexes"
            and generations[path][2] == 0
        ):
            continue
        if not secondary_candidate(path.name):
            if path.is_dir() or _secondary_control(path, parts, generations):
                continue
            raise ValueError(f"unrecognized secondary index file: {path}")
        if (len(parts) == 1 or path.name in WAL_CONTROLS) and path.is_dir():
            continue  # A text catalog directory is also called index.
        if path.name.startswith(REBUILD) and len(parts) > 1:
            if path.is_dir():
                raise ValueError("invalid index rebuild cursor file")
            yield primary, path, rebuild_identity(relative)
            continue
        if path.name == GENERATION:
            if (
                len(relative) != 4
                or not relative[0].startswith(".repair-shadow-")
                or len(parts) != 2
            ):
                raise ValueError("unexpected index generation location")
            yield (
                primary,
                path,
                dict(
                    format="directory_index_artifact",
                    kind="index_generation",
                    index_name=parts[0],
                    artifact_id=0,
                ),
            )
            continue
        if path.name == ROOT_POINTER:
            if len(parts) != 2 or len(relative) != 3:
                raise ValueError("unexpected active index root location")
            yield (
                primary,
                path,
                dict(
                    format="directory_index_artifact",
                    kind="active_index_root",
                    index_name=parts[0],
                    artifact_id=0,
                ),
            )
            continue
        if path.name in LEANN_FILES:
            if len(parts) != 2:
                raise ValueError("unexpected LEANN graph location")
            yield (
                primary,
                path,
                dict(
                    format="directory_index_artifact",
                    kind="leann_graph",
                    index_name=parts[0],
                    artifact_id=LEANN_FILES[path.name],
                ),
            )
            continue
        if path.name == "wal.protection" or path.name in WAL_CONTROLS:
            if path.name == "wal.protection":
                kind, size = "wal_protection", 64
                prefix = parts[:-1]
            else:
                spec = WAL_CONTROLS[path.name]
                if spec is None or path.parent.name != "wal":
                    raise ValueError(f"unrecognized secondary index file: {path}")
                kind, size = spec
                prefix = parts[:-2]
            store = wal_store(path, kind)
            if (
                generations[path][2] != size
                or store / "wal.protection" not in generations
            ):
                raise ValueError("invalid secondary index WAL control")
            yield (
                primary,
                path,
                dict(
                    format="directory_manifest_artifact",
                    kind=kind,
                    manifest_id=0,
                    sequence=0,
                    **identity_for(store, prefix),
                ),
            )
            continue
        if path.name == "manifest.bin" or path.name.startswith("manifest-"):
            group = manifests.setdefault((primary, path.parent), (parts[:-1], set()))
            group[1].add(path)
            continue
        changefeed = parts[-3:-1] == ("wal", "replay")
        if changefeed:
            parts = parts[:-2] + parts[-1:]
        if len(parts) not in (3, 4):
            raise ValueError("unknown secondary index member")
        name, lane = parts[0], parts[-2]
        if lane in ("runs", "segments"):
            number = identities.claim(path)
        else:
            if not re.fullmatch("[0-9]+", path.stem):
                raise ValueError("unknown secondary index member")
            number = int(path.stem)
            if number >= 2**64:
                raise ValueError("invalid secondary index identity")
        if len(parts) == 3 and lane == "segments" and path.suffix == ".seg":
            yield (
                primary,
                path,
                dict(
                    format="directory_index_artifact",
                    kind="text_segment",
                    index_name=name,
                    artifact_id=number,
                ),
            )
            continue
        store = path.parent.parent.parent if changefeed else path.parent.parent
        if changefeed:
            lane = "changefeed"
        elif lane == "changefeed":
            raise ValueError("misplaced secondary index WAL segment")
        payloads.append((primary, store, path, parts, number, lane))
    sealed = set()
    for (primary, store), (parts, members) in manifests.items():
        scope = identity_for(store, parts)
        for path, identity in _manifest_members(
            store, members, generations, direct=store in independent
        ):
            if path == store:
                sealed.add(store)
            elif store / "wal.protection" not in generations:
                raise ValueError("unenrolled secondary index manifest")
            yield primary, path, dict(identity, **scope)
    for primary, store, path, parts, number, lane in payloads:
        if store in sealed:
            if lane != "runs" or path.suffix != ".tbl":
                raise ValueError("unexpected sealed secondary index payload")
            continue  # Native checkpoint verification authenticates every run.
        if store / "wal.protection" not in generations:
            raise ValueError("unenrolled secondary index store")
        scope = identity_for(store, parts[:-2])
        if lane in ("wal", "changefeed") and path.suffix == ".log" and number:
            if path.name != f"{number:020d}.log":
                raise ValueError("noncanonical secondary index WAL segment")
            control = "index" if lane == "wal" else "replay.index"
            if store / "wal" / control not in generations:
                raise ValueError("missing secondary index WAL control")
            identity = dict(
                format="directory_wal_segment",
                lane="main" if lane == "wal" else lane,
                segment=number,
            )
        elif lane == "runs" and path.suffix == ".tbl":
            if store in independent and path.name != f"{number}.tbl":
                raise ValueError("noncanonical journal run")
            if (primary, store) not in manifests:
                raise ValueError("missing secondary index run manifest")
            identity = dict(
                format="directory_index_artifact",
                kind="directory_run" if store in independent else "lsm_run",
                artifact_id=number,
            )
        else:
            raise ValueError("unexpected secondary index lane")
        yield primary, path, dict(identity, **scope)


def _linked_journal(link, declared):
    ((_, control, _),) = declared.get(link, ())
    if control.get("kind") != "next":
        raise ValueError("invalid secondary journal link")
    target = link.with_name(f"manifest-{control['sequence']}.journal")
    ((_, successor, _),) = declared.get(target, ())
    return successor


def secondary_root(envelope):
    primary = envelope.parent
    # A native snapshot stores the sealed indexes beside primary-lsm.
    return primary.parent if primary.name == "primary-lsm" else primary


def index_primary(item, path):
    if item["format"] != "directory_key" or "disposition" in item:
        return None
    if (
        "secondary_index_version" in item
        or "inherited_journal_marker_sha256" in item
        or table_primary(path.parent)
        or path.parent.name == "primary-lsm"
    ):
        return secondary_root(path)
    return None


def require_secondary_roots(copies, base, roots):
    """Cover the entire physical primary, including sibling snapshot indexes."""
    roots = set(roots)
    for item in copies:
        if item["format"] != "directory_key":
            continue
        primary = index_primary(item, Path(os.path.abspath(base / item["path"])))
        if (
            primary is not None
            and primary not in roots
            and roots.isdisjoint(primary.parents)
        ):
            raise ValueError(
                "secondary index inventory requires a covering directory root"
            )


def directory_scope_members(roots, base, copies, *, tree_formats=()):
    """Group inventory rows once. A nested audit must retain every parent claim."""
    scopes = {root: [] for root in roots}
    enclosing = {}
    for item in copies:
        if "disposition" in item:
            continue
        path = Path(os.path.abspath(base / item["path"]))
        if path in scopes:
            scopes[path].append(item)
        for parent in path.parents:
            if parent in scopes:
                scopes[parent].append(item)
        if item["format"] in tree_formats:
            enclosing.setdefault(path, []).append(item)
    # A native aggregate can cover a child root even when its own path
    # is above the walk. Its tree verifier still owns those vector files.
    if enclosing:
        for root, rows in scopes.items():
            for parent in root.parents:
                rows.extend(enclosing.get(parent, ()))
    return scopes


def generation_target(primary, index, name):
    """Match the relative path bound by the active index and generation receipts."""
    parts = index.relative_to(primary).parts
    if (
        len(parts) == 3
        and parts[0].startswith(".repair-shadow-")
        and parts[1:] == ("indexes", name)
    ):
        return hashlib.sha256("/".join(parts).encode()).hexdigest()
    return None


class PublishedRoots:
    """Match each encrypted locator to audited data under its own primary."""

    def __init__(self):
        self.targets = {}
        self.manifests = {}
        self.native = set()
        self.pointers = []

    def record(self, primary, path, item, result):
        parts = path.relative_to(primary).parts
        name = item.get("index_name")
        kind = item.get("kind")
        verified = result.get("status") in (
            "verified",
            "verified_other_key",
            "requires_key",
            "uses_retiring_archive_cipher",
        )
        if kind == "index_rebuild_cursor" or path.name.startswith(REBUILD):
            if (
                any(
                    item.get(k) != value for k, value in rebuild_identity(parts).items()
                )
                or type(item.get("artifact_id")) is not int
                or {"shard", "lsm_scope"}.intersection(item)
                or result.get("index_cipher") != "aes256-gcm"
                or not verified
            ):
                raise ValueError("invalid index rebuild cursor receipt")
            return
        if kind == "index_repair" or (len(parts) == 1 and repair_candidate(path.name)):
            if (
                parts != (REPAIR,)
                or kind != "index_repair"
                or item.get("format") != "directory_index_artifact"
                or type(item.get("artifact_id")) is not int
                or item["artifact_id"] != 0
                or {"index_name", "shard", "lsm_scope"}.intersection(item)
                or result.get("index_cipher") != "aes256-gcm"
                or not verified
            ):
                raise ValueError("invalid index repair receipt")
            return
        if kind in ("active_index_root", "index_generation") or path.name in (
            ROOT_POINTER,
            GENERATION,
        ):
            digest = result.get("target_sha256")
            native = result.get("native_v2")
            if (
                item.get("format") != "directory_index_artifact"
                or kind not in ("active_index_root", "index_generation")
                or type(item.get("artifact_id")) is not int
                or item["artifact_id"] != 0
                or not isinstance(digest, str)
                or not re.fullmatch("[0-9a-f]{64}", digest)
                or type(native) is not bool
                or not verified
            ):
                raise ValueError("invalid active index receipt")
            if kind == "active_index_root":
                if parts != ("indexes", name, ROOT_POINTER):
                    raise ValueError("invalid active index pointer location")
                self.pointers.append((primary, name, digest, native))
                return
            if (
                path.name != GENERATION
                or generation_target(primary, path.parent, name) != digest
            ):
                raise ValueError("invalid active index generation receipt")
            self.manifests[primary, name, digest] = (parts[0], native)
            return
        if (
            len(parts) < 3
            or not parts[0].startswith(".repair-shadow-")
            or parts[1] != "indexes"
            or name != parts[2]
            or not verified
        ):
            return
        key = (primary, name, parts[0])
        lanes = self.targets.setdefault(key, set())
        relative = parts[3:]
        if (
            item.get("format") == "directory_index_control"
            and kind == "hbc_posting"
            and relative == ("posting-segments", "CURRENT")
        ):
            if (
                isinstance(item.get("authority_sha256"), str)
                and re.fullmatch("[0-9a-f]{64}", item["authority_sha256"])
                and item["authority_sha256"] == result.get("authority_sha256")
            ):
                self.native.add(key)
            lanes.add("posting")
        elif (
            item.get("format") == "directory_index_artifact"
            and kind == "leann_graph"
            and len(relative) == 1
            and relative[0] in LEANN_FILES
            and item.get("artifact_id") == LEANN_FILES[relative[0]]
        ):
            lanes.add("leann")
        elif item.get("format") == "directory_index_checkpoint" or (
            item.get("format") == "directory_manifest_artifact"
            and kind in ("descriptor", "sealed")
            and path.name == "manifest.bin"
        ):
            # WAL segments, runs and historical journals have key dependencies
            # of their own. None establishes the current root of a store.
            store = (
                relative
                if item["format"] == "directory_index_checkpoint"
                else relative[:-1]
            )
            scope = item.get("lsm_scope")
            _require_store_scope((name, *store), scope, name)
            lanes.add(scope)

    def verify(self):
        for root, name, digest, native in self.pointers:
            manifest = self.manifests.get((root, name, digest))
            if manifest is None:
                raise ValueError("missing authenticated active index manifest")
            shadow, is_native = manifest
            key = (root, name, shadow)
            lanes = self.targets.get(key, set())
            if native or is_native:
                # A fresh build certifies the posting store before it replaces
                # its v1 construction pointer. A stopped build in that window
                # has no committed v2 locator, even with a valid AUTHORITY.
                if (
                    native != is_native
                    or key not in self.native
                    or lanes - {"posting", "hbc_compatibility"}
                ):
                    raise ValueError("missing authenticated active index target")
            elif lanes not in (
                {"graph_forward", "graph_reverse"},
                {"text_catalog", "text_wal"},
                {"sparse"},
                {"leann"},
                {"hbc_compatibility", "leann"},
                {"hbc_compatibility"},
                {"hbc_compatibility", "posting"},
            ):
                raise ValueError("incomplete authenticated active index stores")


def verify_index_parent(base, parent, item):
    if (
        "envelope" not in item
        or Path(os.path.abspath(base / item["envelope"]))
        != Path(os.path.abspath(base / parent["path"]))
        or item.get("owner") != parent["owner"]
        or item.get("envelope_sha256") != parent["sha256"]
        or item.get("recovery_profile") != parent.get("recovery_profile")
    ):
        raise ValueError("index member differs from audited primary")


def index_restart_controls(base, copies):
    """Group small publication controls by physical key once per pinned inventory."""
    groups = defaultdict(dict)
    for item in copies:
        fmt = item["format"]
        if "disposition" in item:
            continue
        if fmt == "directory_index_artifact":
            if item["kind"] not in (
                "active_index_root",
                "index_generation",
                "index_repair",
                "index_rebuild_cursor",
            ):
                continue
        elif fmt == "directory_manifest_artifact":
            if "lsm_scope" not in item or (
                item["kind"] not in WAL_RECEIPTS
                and item["kind"] not in ("descriptor", "sealed")
            ):
                continue
        elif fmt not in (
            "directory_index_control",
            "directory_source_control",
            "directory_index_checkpoint",
        ):
            continue
        path = base / item["path"]
        for envelope in secondary_envelopes(path):
            members = groups[envelope]
            if path in members:
                raise ValueError("duplicate restart index control")
            members[path] = item
    return groups


def frozen_index_controls(base, key, controls, observed):
    """Reconcile control locations without listing payload or segment lanes."""
    root = (base / key["path"]).parent
    expected = {}
    for path, item in controls.items():
        verify_index_parent(base, key, item)
        if item["format"] == "directory_index_checkpoint":
            # The aggregate digest includes all runs. The full audit pins
            # the manifest separately so restart needs only this control.
            expected[path / "manifest.bin"] = item["manifest_sha256"]
        else:
            expected[path] = item["sha256"]
        if "authority_sha256" in item:
            expected[path.with_name("AUTHORITY")] = item["authority_sha256"]

    def directory(path):
        try:
            info = path.lstat()
        except FileNotFoundError:
            # The pinned parent listing covers new children.
            return False
        if not stat.S_ISDIR(info.st_mode):
            raise ValueError("invalid frozen index directory")
        observed.add((path, file_generation(info)))
        return True

    def check(path):
        try:
            info = path.lstat()
        except FileNotFoundError:
            return
        if not stat.S_ISREG(info.st_mode) or path not in expected:
            raise ValueError("unlisted frozen index control")
        found.add(path)

    def vector(path):
        if directory(path):
            check(path / "CURRENT")
            if path.name == "posting-segments":
                check(path / "AUTHORITY")
            elif path.name == "source-vectors":
                for name in SOURCE_CONTROL_NAMES:
                    check(path / name)

    def store(path):
        check(path / "manifest.bin")
        check(path / "wal.protection")
        if directory(path / "wal"):
            for name in WAL_CONTROLS:
                check(path / "wal" / name)

    found = set()
    if not directory(root):
        raise ValueError("missing frozen index primary")
    roots = [root]
    for path in root.iterdir():
        if repair_candidate(path.name):
            check(path)
        elif (
            path.name.startswith(".repair-shadow-")
            or split_shadow_primary(path) == root
        ) and directory(path):
            roots.append(path)
    for parent in roots:
        for name in ("vector-blocks", "source-vectors"):
            vector(parent / name)
        indexes = parent / "indexes"
        if not directory(indexes):
            continue
        for index in indexes.iterdir():
            if index.name == ".antfly-generation-directory":
                marker = index.lstat()
                if parent == root or not stat.S_ISREG(marker.st_mode) or marker.st_size:
                    raise ValueError("invalid frozen index generation marker")
                observed.add((index, file_generation(marker)))
                continue
            if not directory(index):
                raise ValueError("changed frozen index directory")
            # Sealed native images keep shared exact vectors directly under
            # indexes/vector-blocks. Installation moves them to the table root.
            if index.name == "vector-blocks":
                check(index / "CURRENT")
            check(index / ROOT_POINTER)
            check(index / GENERATION)
            for cursor in index.iterdir():
                if not cursor.name.startswith(REBUILD):
                    continue
                rebuild_identity(cursor.relative_to(root).parts)
                check(cursor)
            for name in INDEX_DIRECTORIES:
                vector(index / name)
            store(index)
            for name in LSM_SUBDIRECTORIES:
                child = index / name
                if directory(child):
                    store(child)
    if found != expected.keys():
        raise ValueError("missing frozen index control")
    return expected


def _check_leann_identity(item, relative):
    # Both native snapshots and live generations preserve the writer basename.
    writer = item.get("artifact_id")
    filename = relative[-1]
    if (
        item["format"] != "directory_index_artifact"
        or item.get("kind") != "leann_graph"
        or "indexes" not in relative
        or relative[relative.index("indexes") + 1 :]
        != (item.get("index_name"), filename)
        or type(writer) is not int
        or "lsm_scope" in item
        or "shard" in item
        or writer != LEANN_FILES.get(filename)
    ):
        raise ValueError("misplaced secondary index payload for LEANN graph")


class _ManifestHistory:
    """Replay authenticated sequence and link evidence without a mounted volume."""

    def __init__(self):
        self.members = {}
        self.has_runs = False

    def add(self, path, item, counts):
        kind = item["kind"]
        number, sequence = item.get("manifest_id"), item.get("sequence")
        if (
            not valid_cipher_count(number)
            or not valid_cipher_count(sequence)
            or kind not in ("descriptor", "sealed", "checkpoint", "journal", "next")
            or (kind == "sealed") != (number == 0)
            or (kind == "sealed" and sequence != 0)
            or (kind == "next" and sequence <= number)
            or path.name
            != (
                "manifest.bin"
                if kind in ("descriptor", "sealed")
                else f"manifest-{number}.{kind}"
            )
        ):
            raise ValueError("misplaced secondary index manifest")
        self.members[kind, number] = (sequence, counts)

    def verify(self, scope, *, has_wal):
        if ("sealed", 0) in self.members:
            if len(self.members) != 1:
                raise ValueError("mixed sealed and segmented secondary index")
            return
        descriptor = False
        for (kind, number), (sequence, _) in self.members.items():
            if kind == "descriptor":
                descriptor = True
                checkpoint = self.members.get(("checkpoint", number))
                if (
                    not checkpoint
                    or checkpoint[0] != sequence
                    or not any(
                        name == "journal" and first == sequence + 1
                        for (name, _), (first, _) in self.members.items()
                    )
                ):
                    raise ValueError("incomplete secondary index descriptor")
            elif kind == "next":
                source = self.members.get(("journal", number))
                target = self.members.get(("journal", sequence))
                if not source or not target:
                    raise ValueError("missing linked secondary index journal")
                first, counts = source
                if (
                    not isinstance(counts, dict)
                    or not valid_cipher_count(counts.get("aes256-gcm"))
                    or target[0] != first + counts["aes256-gcm"]
                ):
                    raise ValueError("discontinuous secondary index journal")
        if descriptor:
            return
        if self.has_runs:
            raise ValueError("missing secondary index run manifest")
        if has_wal:
            raise ValueError("missing secondary index manifest descriptor")
        # The only descriptor-free pair allowed by _manifest_members is
        # the retained dense checkpoint and its first compatibility journal.
        if scope and scope[0] == "hbc_compatibility" and len(self.members) == 2:
            for (kind, number), (sequence, _) in self.members.items():
                journal = self.members.get(("journal", number))
                if kind == "checkpoint" and journal and journal[0] == sequence + 1:
                    return
        raise ValueError("missing secondary index manifest descriptor")


def secondary_commitment(root, base, copies, results):
    """Replay the physical audit's membership without reopening a voter volume."""
    primaries = {}
    for item in copies:
        path = Path(os.path.abspath(base / item["path"]))
        primary = index_primary(item, path)
        if primary is not None and primary.is_relative_to(root):
            if (
                "inherited_journal_marker_sha256" in item
                and "secondary_index_version" not in item
            ):
                raise ValueError("missing inherited journal coverage declaration")
            if primary in primaries:
                raise ValueError("duplicate index owner")
            primaries[primary] = item
    if not primaries:
        return None

    # Include empty primaries. Inventory order and the location of the
    # auditor's working directory must not affect the commitment.
    entries = {str(path.relative_to(root)): item for path, item in primaries.items()}
    members = {}
    histories = defaultdict(_ManifestHistory)
    stores = {}
    wals = defaultdict(SecondaryWal)
    required_controls = set()
    controls = {
        (primary / "change_journal", JOURNAL_SCOPE, "wal_protection")
        for primary, parent in primaries.items()
        if "inherited_journal_marker_sha256" in parent
    }
    independent = journal_envelopes(base, copies, primaries)
    unlogged_markers = set()
    logged_tables = set()
    journal_manifests = set()
    for store, scope, _ in controls:
        required_controls.add((store, scope, "wal_current"))
        journal_manifests.add(store / "manifest.bin")
    for store, envelope in independent.items():
        entries[str(store.relative_to(root))] = envelope
        required_controls.add((store, None, "wal_current"))
        required_controls.add((store, None, "wal_protection"))
        journal_manifests.add(store / "manifest.bin")
    published = PublishedRoots()
    identities = IndexPayloads()
    for item in copies:
        if "disposition" in item:
            continue
        path = Path(os.path.abspath(base / item["path"]))
        primary = next((p for p in path.parents if p in primaries), None)
        if primary is None:
            continue
        relative = path.relative_to(primary).parts
        child = primary / "change_journal"
        direct = relative[:1] == ("change_journal",) and child in independent
        if direct and path == child / "directory.key":
            continue
        journal = direct or (
            relative[:1] == ("change_journal",)
            and "inherited_journal_marker_sha256" in primaries[primary]
        )
        if not journal and relative[:1] == ("change_journal",):
            raise ValueError("missing independent journal envelope")
        if child in independent and (
            relative[:1] in (("wal",), ("wal.log",))
            or relative[:2]
            in (("change_journal", "wal"), ("change_journal", "wal.log"))
        ):
            logged_tables.add(primary)
        unlogged_marker = item.get("kind") == "unlogged_protection"
        if unlogged_marker:
            if (
                child not in independent
                or item["format"] != "directory_manifest_artifact"
                or path not in (primary / "wal.protection", child / "wal.protection")
                or "lsm_scope" in item
                or "index_name" in item
            ):
                raise ValueError("misplaced unlogged protection marker")
            unlogged_markers.add(path.parent)
        if (
            not journal
            and "indexes" not in relative
            and (
                item.get("kind") in ("text_segment", "leann_graph", "lsm_run")
                or item["format"] == "directory_index_checkpoint"
                or "lsm_scope" in item
            )
        ):
            raise ValueError("misplaced secondary index payload or store")
        vector = (
            item["format"]
            in (
                "directory_index_control",
                "directory_index_wal",
                "directory_source_control",
            )
            or item.get("kind") in CONTROL_SEGMENT_KINDS.values()
        )
        if vector and path.parent.name not in INDEX_DIRECTORIES:
            raise ValueError("misplaced native vector identity")
        if (
            not journal
            and not unlogged_marker
            and "indexes" not in relative
            # A repair shadow can retain vectors outside its indexes/
            # directory. Commit the same files the physical scan verified.
            and path.parent.name not in INDEX_DIRECTORIES
            and item.get("kind") != "index_repair"
            and not (len(relative) == 1 and repair_candidate(path.name))
            and relative[:1]
            not in (
                ("source-vectors",),
                ("vector-blocks",),
            )
        ):
            continue
        parent = independent[child] if direct else primaries[primary]
        verify_index_parent(base, parent, item)
        if item.get("kind", "").startswith("hbc_posting"):
            require_posting_owner(Path(*relative), item)
        sealed = Path(parent["path"]).parent.name == "primary-lsm"
        if item.get("kind") == "index_rebuild_cursor" or path.name.startswith(REBUILD):
            if any(
                item.get(k) != value for k, value in rebuild_identity(relative).items()
            ):
                raise ValueError("misplaced index rebuild cursor")
        if item.get("kind") == "leann_graph" or (
            path.name in LEANN_FILES
            and "indexes" in relative
            and len(relative) - relative.index("indexes") >= 3
        ):
            _check_leann_identity(item, relative)
        # A retained live generation can outlast its CURRENT. Check the
        # native file identity even when there is no checkpoint to link it.
        identity = native_member(path)
        if vector and identity is None:
            raise ValueError("unrecognized native vector identity")
        if identity is not None:
            _require_vector_identity(identity, item)
            if sealed:
                if (
                    identity["format"]
                    in ("directory_index_wal", "directory_index_artifact")
                    and "control_ref" not in item
                ):
                    raise ValueError("unreferenced sealed vector member")
                if (
                    identity
                    == {"format": "directory_index_control", "kind": "hbc_posting"}
                    and "authority_sha256" not in item
                ):
                    raise ValueError("missing sealed posting authority")
        payload = item.get("kind") in ("text_segment", "lsm_run")
        if "indexes" in relative and path.parent.name in ("segments", "runs"):
            # An index may itself be called "runs" or "segments".
            if len(relative) - relative.index("indexes") >= 4 and not payload:
                raise ValueError("unexpected secondary index payload kind")
        if payload:
            text = item["kind"] == "text_segment"
            if (
                item["format"] != "directory_index_artifact"
                or path.parent.name != ("segments" if text else "runs")
                or type(item.get("artifact_id")) is not int
                or item["artifact_id"] != identities.claim(path)
                or (
                    text
                    and (
                        "indexes" not in relative
                        or "lsm_scope" in item
                        or relative[relative.index("indexes") + 1 :]
                        != (item.get("index_name"), "segments", path.name)
                    )
                )
                or (not text and "lsm_scope" not in item)
            ):
                raise ValueError("misplaced secondary index payload")
        result = results[item["ref"]]
        receipt = result.get("manifest_cipher_counts")
        if direct and ("lsm_scope" in item or "index_name" in item):
            raise ValueError("independent journal cannot use an index key")
        if (
            journal
            and not direct
            and (item.get("lsm_scope"), item.get("index_name")) != JOURNAL_SCOPE
        ):
            raise ValueError("wrong inherited journal scope")
        if (
            "indexes" in relative
            and item["format"]
            in (
                "directory_wal_segment",
                "directory_manifest_artifact",
                "directory_index_checkpoint",
            )
            and "lsm_scope" not in item
        ):
            raise ValueError("missing secondary index store scope")
        if journal or ("indexes" in relative and "lsm_scope" in item):
            scope = None if direct else (item["lsm_scope"], item["index_name"])
            if item["format"] == "directory_manifest_artifact":
                kind = item["kind"]
                if kind in WAL_RECEIPTS:
                    store = wal_store(path, kind)
                    controls.add((store, scope, kind))
                    if kind not in PROTECTION_MARKERS:
                        encoded = result.get("wal_control_hex")
                        wals[store, scope].restore_control(
                            kind, encoded, item.get("sha256")
                        )
                        receipt = (receipt, encoded)
                else:
                    store = path.parent
                    histories[store, scope].add(path, item, receipt)
                    if journal and kind in ("descriptor", "sealed"):
                        journal_manifests.discard(path)
            elif item["format"] == "directory_wal_segment":
                changefeed = item["lane"] == "changefeed"
                store = path.parents[2 if changefeed else 1]
                expected = store / "wal"
                if changefeed:
                    expected /= "replay"
                number = item["segment"]
                if (
                    not valid_cipher_count(number)
                    or not number
                    or path.parent != expected
                    or path.name != f"{number:020d}.log"
                ):
                    raise ValueError("misplaced secondary index WAL segment")
                size = result.get("size_bytes")
                counts = result.get("wal_cipher_counts")
                if not isinstance(counts, dict) or counts.keys() != set(
                    ARCHIVE_CIPHERS
                ):
                    raise ValueError("invalid secondary index WAL counts")
                wals[store, scope].segment(item, size, counts["aes256-gcm"])
                receipt = (counts, size)
                required_controls.add(
                    (store, scope, "wal_replay" if changefeed else "wal_current")
                )
            elif item.get("kind") == ("directory_run" if direct else "lsm_run"):
                store = path.parent.parent
                # A sibling generation or a protection marker alone cannot
                # account for this lane once the volume is detached.
                histories[store, scope].has_runs = True
                if direct and (
                    item["format"] != "directory_index_artifact"
                    or path.parent.name != "runs"
                    or not valid_cipher_count(item.get("artifact_id"))
                    or path.name != f"{item['artifact_id']}.tbl"
                ):
                    raise ValueError("misplaced independent journal run")
            else:
                store = None
            physical = path if item["format"] == "directory_index_checkpoint" else store
            if journal:
                if physical != primary / "change_journal":
                    raise ValueError("wrong change journal location")
            elif physical is not None:
                parts = physical.relative_to(primary).parts
                _require_store_scope(parts[relative.index("indexes") + 1 :], *scope)
            if physical is not None:
                binding = (scope, item["format"] == "directory_index_checkpoint")
                if stores.setdefault(physical, binding) != binding:
                    raise ValueError("conflicting secondary index store scope")
            if store is not None:
                required_controls.add((store, scope, "wal_protection"))
        name = str(path.relative_to(root))
        if name in members:
            raise ValueError("duplicate physical index member")
        published.record(primary, path, item, result)
        if item.get("kind") in ("active_index_root", "index_generation"):
            receipt = (result.get("target_sha256"), result.get("native_v2"))
        members[name] = (item, receipt)
    published.verify()
    if journal_manifests:
        raise ValueError("missing change journal manifest")
    for store in independent:
        if store not in unlogged_markers and store.parent not in unlogged_markers:
            continue
        if (
            not {store, store.parent} <= unlogged_markers
            or store.parent in logged_tables
            or (store, None) in wals
        ):
            raise ValueError("inconsistent unlogged journal coverage")
        required_controls.discard((store, None, "wal_current"))
        required_controls.discard((store, None, "wal_protection"))
    if required_controls - controls:
        raise ValueError("missing secondary index protection marker or WAL control")
    for wal in wals.values():
        wal.verify()
    for (store, scope), history in histories.items():
        history.verify(scope, has_wal=(store, scope) in wals)
    return canonical_json_sha256(
        [
            f"antfly/secondary-index-coverage/v{SECONDARY_INDEX_VERSION}",
            entries,
            members,
        ]
    )


def check_detached_indexes(root, generations):
    """A detached sealed projection has no live metadata or repair lanes."""
    indexes = root / "indexes"
    families = {}
    source = root / "source-vectors"
    for path in generations:
        if path.is_relative_to(source):
            if path != source and (
                path.parent != source or not native_member(path) or path.is_dir()
            ):
                raise ValueError("unexpected sealed source vector member")
            if source / "CURRENT" not in generations:
                raise ValueError("missing sealed source vector checkpoint")
            continue
        if not path.is_relative_to(indexes) or path == indexes:
            continue
        parts = path.relative_to(indexes).parts
        name = parts[0]
        lanes = families.setdefault(name, set())
        if path.is_dir():
            continue
        if (name == "vector-blocks" and len(parts) == 2) or (
            len(parts) == 3 and parts[1] == "posting-segments"
        ):
            if (
                not (native_member(path) or posting_authority(path))
                or path.with_name("CURRENT") not in generations
            ):
                raise ValueError(f"unexpected sealed vector member: {path}")
            if (
                parts[1] == "posting-segments"
                and path.with_name("AUTHORITY") not in generations
            ):
                raise ValueError("missing sealed posting authority")
            lanes.add("blocks" if name == "vector-blocks" else "posting")
        elif len(parts) == 2 and parts[1] in LEANN_FILES:
            lanes.add("leann")
        elif parts[1:] == ("manifest.bin",):
            lanes.add("lsm")
        elif (
            len(parts) == 3
            and parts[2] == "manifest.bin"
            and parts[1] in LSM_SUBDIRECTORIES
        ):
            lanes.add(parts[1])
        elif len(parts) == 3 and parts[1] == "segments" and path.suffix == ".seg":
            lanes.add("index")
            if path.parent.parent / "index/manifest.bin" not in generations:
                raise ValueError("missing sealed text catalog")
        elif len(parts) in (3, 4) and parts[-2] == "runs" and path.suffix == ".tbl":
            continue  # secondary_members checks the manifest and numeric run ID.
        else:
            raise ValueError(f"unexpected sealed index member: {path}")
    # A native primary can have a repair identity before any secondary
    # index exists. Keep rejecting empty or incomplete index directories.
    repair_only = root / REPAIR in generations and indexes not in generations
    if (not families and not repair_only) or any(
        lanes
        not in (
            {"lsm"},
            {"index", "wal"},
            {"forward", "reverse"},
            {"blocks"},
            {"posting"},
            {"lsm", "posting"},
            {"leann"},
            {"lsm", "leann"},
        )
        for lanes in families.values()
    ):
        raise ValueError("incomplete sealed index family")


class SecondaryWal:
    """Reconcile authenticated controls and segment receipts on a stopped store."""

    def __init__(self):
        self.current = None
        self.oldest = 1
        self.replay = None
        self.main = set()
        self.changefeed = {}

    def control(self, kind, path, generations):
        # The mounted audit has already authenticated the control. Retain its
        # fixed-size public framing and tag so the offline verifier can bind
        # the cut to the inventory digest without access to the volume or key.
        length = WAL_RECEIPTS[kind][1]
        raw = _control_prefix(path, generations, length)
        if len(raw) != length:
            raise ValueError("truncated secondary index WAL control")
        self._decode(kind, raw)
        return raw.hex()

    def restore_control(self, kind, encoded, digest):
        length = WAL_RECEIPTS[kind][1]
        if (
            not isinstance(encoded, str)
            or len(encoded) != length * 2
            or not re.fullmatch("[0-9a-f]+", encoded)
        ):
            raise ValueError("missing secondary index WAL control evidence")
        raw = bytes.fromhex(encoded)
        if hashlib.sha256(raw).hexdigest() != digest:
            raise ValueError("secondary index WAL control digest mismatch")
        self._decode(kind, raw)

    def _decode(self, kind, raw):
        first, second = struct.unpack_from("<QQ", raw, 16)
        if not first:
            raise ValueError("invalid secondary index WAL control")
        if kind == "wal_current":
            self.current = first
        elif kind == "wal_checkpoint":
            if second < first - 1:
                raise ValueError("invalid secondary index WAL checkpoint")
            self.oldest = first
        elif kind == "wal_replay":
            truncated, committed = struct.unpack_from("<QQ", raw, 32)
            if (
                truncated >= second
                or first > second
                or (committed == 0) != (second == 1)
            ):
                raise ValueError("invalid secondary index WAL replay position")
            self.replay = first, second, truncated, committed

    def segment(self, identity, size, count):
        number = identity["segment"]
        if (
            not valid_cipher_count(size)
            or not valid_cipher_count(count)
            or bool(size) != bool(count)
            or count > size
        ):
            raise ValueError("invalid secondary index WAL segment evidence")
        if identity["lane"] == "changefeed":
            self.changefeed[number] = (size, count)
        else:
            self.main.add(number)

    def verify(self):
        # Main WAL size is advisory. Only closed, unretired segments must
        # exist. A newly selected active slot may not have been written yet.
        if self.current is not None and (
            not 1 <= self.oldest <= self.current
            or sum(self.oldest <= n < self.current for n in self.main)
            != self.current - self.oldest
        ):
            raise ValueError("incomplete secondary index main WAL")
        if self.replay is None:
            return
        current, next_sequence, _, committed = self.replay
        if not committed:
            return  # Reset can leave old physical files outside the published cut.
        # Logical truncation never removes dedicated replay files. Count only
        # the committed prefix, while still auditing every retained file.
        active_size, _ = self.changefeed.get(current, (None, None))
        if (
            active_size != committed
            or sum(n <= current for n in self.changefeed) != current
            or sum(count for n, (_, count) in self.changefeed.items() if n <= current)
            != next_sequence - 1
        ):
            raise ValueError("incomplete secondary index changefeed")


class SecondaryInventory:
    """Replay the same ownership and completeness rules on each mounted cut."""

    def __init__(self):
        self.primaries = {}
        self.declared = {}
        self.vectors = {}
        self.journal_keys = []

    def register(self, base, item, result):
        source = base / item["path"]
        path = Path(os.path.abspath(source))
        marked = "secondary_index_version" in item
        # A legacy or truncated inventory can lose the coverage flag. The
        # physical table layout still requires all its index dependencies.
        owner_root = index_primary(item, path)
        if owner_root is not None:
            if owner_root in self.primaries:
                if (
                    not marked
                    and "secondary_index_version" not in self.primaries[owner_root]
                ):
                    return  # Duplicate envelopes are checked by the directory audit.
                raise ValueError("duplicate index owner")
            self.primaries[owner_root] = dict(item, path=path)
        elif item["format"] == "directory_key" and path.parent.name == "change_journal":
            self.journal_keys.append(dict(item, path=path))
        elif path.parent.name in INDEX_DIRECTORIES and native_member(path):
            if path in self.vectors:
                raise ValueError("duplicate physical vector member")
            self.vectors[path] = base, item, result
        elif (
            secondary_candidate(path.name)
            or item["format"] == "directory_index_checkpoint"
        ):
            if "envelope" in item:
                item = dict(item, envelope=base / item["envelope"])
            self.declared.setdefault(path, []).append((source, item, result))

    def verify(self, generations, *, collect_wal=False):
        def observe(receipt, field, value):
            # A fresh local audit produces evidence. A remount must match
            # the pinned report and must never repair its observations.
            if collect_wal:
                receipt[field] = value
            elif type(receipt.get(field)) is not type(value) or receipt[field] != value:
                raise ValueError("mounted secondary index WAL differs from audit")

        if not self.primaries:
            return
        primaries, declared = self.primaries, self.declared
        wals = defaultdict(SecondaryWal)
        for root, parent in primaries.items():
            if parent["path"].parent.name == "primary-lsm" and (
                "secondary_index_version" in parent or root / "indexes" in generations
            ):
                check_detached_indexes(root, generations)
        # Only registered physical artifacts can satisfy a pointer. An empty
        # shadow or the same generation name on another table cannot do so.
        published = PublishedRoots()
        # VectorInventory authenticates the combined mounted view. A second
        # overlapping scope must not supply a member missing from this cut.
        for path in generations:
            if path.parent.name not in INDEX_DIRECTORIES:
                continue
            primary = next((p for p in path.parents if p in primaries), None)
            if primary is None or (identity := native_member(path)) is None:
                continue
            if identity["format"] == "directory_index_wal" and not generations[path][2]:
                continue
            if path not in self.vectors:
                raise ValueError("missing vector member in physical primary scope")
            base, item, result = self.vectors[path]
            verify_index_parent(base, primaries[primary], item)
            if path.name == "CURRENT" and identity["kind"] == "hbc_posting":
                published.record(primary, path, item, result)
        independent = journal_envelopes(Path(), self.journal_keys, primaries)
        for primary, path, identity in secondary_members(
            generations, primaries, independent
        ):
            parent = (
                independent[primary] if primary in independent else primaries[primary]
            )
            table = primary.parent if primary in independent else primary
            if "secondary_index_version" not in primaries[table]:
                raise ValueError("missing physical index coverage declaration")
            expected = dict(
                identity,
                owner=parent["owner"],
                envelope_sha256=parent["sha256"],
                recovery_profile=parent.get("recovery_profile"),
            )
            if len(declared.get(path, ())) != 1:
                raise ValueError("missing or duplicated index member")
            ((source, item, result),) = declared[path]
            if identity.get("kind") == "leann_graph":
                _check_leann_identity(item, path.relative_to(table).parts)
            if identity.get("kind") == "journal":
                # An authenticated link binds the next ID. The number of verified
                # frames determines that journal's first valid sequence.
                link = path.with_suffix(".next")
                if link in generations:
                    successor = _linked_journal(link, declared)
                    count = result.get("manifest_cipher_counts", {}).get("aes256-gcm")
                    if (
                        type(count) is not int
                        or successor.get("sequence") != identity["sequence"] + count
                    ):
                        raise ValueError("discontinuous secondary index journal")
            if (
                result["status"] == "unverified"
                or (
                    primary in independent
                    and ("lsm_scope" in item or "index_name" in item)
                )
                or any(item.get(k) != v for k, v in expected.items())
                or source.resolve(strict=True) != path
                or item["envelope"].resolve(strict=True)
                != Path(os.path.abspath(parent["path"]))
            ):
                raise ValueError("secondary index member differs from primary")
            published.record(primary, path, item, result)
            kind = identity.get("kind")
            if kind in WAL_RECEIPTS and kind not in PROTECTION_MARKERS:
                store = wal_store(path, kind)
                observe(
                    result,
                    "wal_control_hex",
                    wals[store].control(kind, path, generations),
                )
            elif identity["format"] == "directory_wal_segment":
                store = path.parents[2 if identity["lane"] == "changefeed" else 1]
                observe(result, "size_bytes", generations[path][2])
                wals[store].segment(
                    identity,
                    generations[path][2],
                    result.get("wal_cipher_counts", {}).get("aes256-gcm"),
                )
        published.verify()
        for wal in wals.values():
            wal.verify()


def posting_authority(path):
    return path.name == "AUTHORITY" and path.parent.name == "posting-segments"


def validate_authority_pin(item):
    if "authority_sha256" not in item:
        return
    digest = item["authority_sha256"]
    if (
        item["format"] != "directory_index_control"
        or item.get("kind") != "hbc_posting"
        or not posting_authority(Path(item["path"]).with_name("AUTHORITY"))
        or Path(item["path"]).name != "CURRENT"
        or not isinstance(digest, str)
        or not re.fullmatch("[0-9a-f]{64}", digest)
    ):
        raise ValueError("invalid posting authority pin")


def posting_index_name(path):
    """Resolve the owner of a live or retained posting file from its directory."""
    parts = path.parts
    if len(parts) < 4 or parts[-4] != "indexes" or parts[-2] != "posting-segments":
        raise ValueError(f"unknown vector posting index owner: {path}")
    return parts[-3]


def require_posting_owner(path, item):
    if item.get("index_name") != posting_index_name(path):
        raise ValueError(f"vector posting index owner differs from inventory: {path}")


def vector_file_candidate(name):
    """Retain unpublished siblings for inspection even outside the expected lane."""
    return name.endswith(VECTOR_INPUT_SUFFIXES) or (
        ".tmp-" in name and name.partition(".tmp-")[0].endswith(VECTOR_INPUT_SUFFIXES)
    )


def native_member(path):
    """Return the native file identity within a vector store, independent of CURRENT."""
    kind = INDEX_DIRECTORIES.get(path.parent.name)
    if kind is None:
        if vector_file_candidate(path.name):
            raise ValueError(f"unknown vector file location: {path}")
        return None
    # Stopped stores cannot attest a build spool or unfinished publication.
    # Only the storage owner may clean those up before a new audit.
    base, separator, _ = path.name.partition(".tmp-")
    # The optional mapped metadata cache has no protected encoding. Even a
    # cache for a live generation cannot inherit a directory key receipt.
    if base.endswith(VECTOR_METADATA):
        raise ValueError(f"plaintext vector metadata cache: {path}")
    if (
        separator
        and (
            base in ("CURRENT", "AUTHORITY")
            or base in SOURCE_CONTROL_NAMES
            or base.endswith(VECTOR_SUFFIXES)
        )
    ) or (base.startswith(("spool-", "compact-")) and base.endswith(".tmp")):
        raise ValueError(f"unfinished vector publication: {path}")
    if kind == "source_vector" and path.name in SOURCE_CONTROL_NAMES:
        return dict(format="directory_source_control", control_name=path.name)
    if path.name == "CURRENT":
        return dict(format="directory_index_control", kind=kind)
    if not path.name.endswith(VECTOR_SUFFIXES):
        return None
    posting = kind == "hbc_posting"
    wal = r"wal-([1-9][0-9]*)\.afpw" if posting else r"wal-([1-9][0-9]*)\.afvw"
    if match := re.fullmatch(wal, path.name):
        return dict(format="directory_index_wal", kind=kind, generation=int(match[1]))
    segment = (
        r"segment-(0|[1-9][0-9]*)\.afps"
        if posting
        else r"block-([1-9][0-9]*)-(0|[1-9][0-9]*)\.afvb"
    )
    if match := re.fullmatch(segment, path.name):
        return dict(
            format="directory_index_artifact",
            kind=CONTROL_SEGMENT_KINDS[kind],
            artifact_id=int(match[1]),
            **({} if posting else {"shard": int(match[2])}),
        )
    raise ValueError("invalid native vector file identity")


def valid_wal_extent(extent, minimum_bytes):
    return (
        isinstance(extent, dict)
        and type(extent.get("generation")) is int
        and 0 < extent["generation"] < 2**64
        and type(extent.get("committed_bytes")) is int
        and minimum_bytes <= extent["committed_bytes"] < 2**64
    )


def valid_control_segment(segment, sharded):
    if (
        not isinstance(segment, dict)
        or "committed_bytes" in segment
        or type(segment.get("generation")) is not int
    ):
        return False
    if sharded:
        return (
            0 < segment["generation"] < 2**64
            and type(segment.get("shard")) is int
            and 0 <= segment["shard"] < 2**32
            and type(segment.get("logical_bytes")) is int
            and 0 < segment["logical_bytes"] < 2**64
            and valid_checksum(segment.get("admission_checksum"))
            and "segment_checksum" not in segment
        )
    return (
        0 <= segment["generation"] < 2**64
        and "shard" not in segment
        and "logical_bytes" not in segment
        and ("admission_checksum" in segment) != ("segment_checksum" in segment)
        and valid_checksum(
            segment.get("admission_checksum", segment.get("segment_checksum"))
        )
    )


def valid_checksum(value):
    return type(value) is int and 0 <= value < 2**32


def index_control_members(copy, report):
    active = report["active_extent"]
    sealed = report["sealed_extents"]
    if (
        not valid_wal_extent(active, 0)
        or not isinstance(sealed, list)
        or not all(valid_wal_extent(extent, 1) for extent in sealed)
    ):
        raise ValueError("invalid index control identity")
    generations = [extent["generation"] for extent in sealed]
    if list(sorted(set(generations))) != generations or (
        generations and generations[-1] >= active["generation"]
    ):
        raise ValueError("invalid index control identity")
    segments = report["segments"]
    sharded = copy["kind"] != "hbc_posting"
    if (
        not isinstance(segments, list)
        or (not sharded and not segments)
        or not all(valid_control_segment(segment, sharded) for segment in segments)
    ):
        raise ValueError("invalid index control identity")
    segment_ids = [
        (segment["generation"], segment.get("shard")) for segment in segments
    ]
    if len(set(segment_ids)) != len(segment_ids):
        raise ValueError("invalid index control identity")
    return dict(active_extent=active, sealed_extents=sealed, segments=segments)


def wal_member_path(control, kind, generation):
    suffix = "afpw" if kind == "hbc_posting" else "afvw"
    return control.parent / f"wal-{generation}.{suffix}"


def checkpoint_members(path, identity, report, *, include_empty_active=False):
    """Resolve authenticated CURRENT members in this physical directory."""
    members = index_control_members(identity, report)
    posting = identity["kind"] == "hbc_posting"
    for item in members["segments"]:
        generation = item["generation"]
        filename = (
            f"segment-{generation}.afps"
            if posting
            else f"block-{generation}-{item['shard']}.afvb"
        )
        yield path.parent / filename, item
    for extent in [*members["sealed_extents"], members["active_extent"]]:
        if include_empty_active or extent["committed_bytes"]:
            yield wal_member_path(path, identity["kind"], extent["generation"]), extent


def has_checkpoint_probe(report):
    """Prefix observations are physical evidence only, even at EOF."""
    return "checkpoint_prefix" in report or "checkpoint_at_eof" in report


def validated_index_wal_counts(report):
    """A committed index extent always contains authenticated records."""
    if has_checkpoint_probe(report):
        raise ValueError("physical index WAL prefix cannot prove retirement")
    counts = report.get("wal_cipher_counts")
    if (
        not isinstance(counts, dict)
        or counts.keys() != set(ARCHIVE_CIPHERS)
        or not all(valid_cipher_count(n) for n in counts.values())
        or not any(counts.values())
    ):
        raise ValueError("missing authenticated index WAL records")
    return {cipher for cipher, count in counts.items() if count}


def _require_vector_identity(identity, item):
    if any(
        type(item.get(key)) is not type(value) or item[key] != value
        for key, value in identity.items()
    ):
        raise ValueError("native vector identity differs from filename")


class VectorInventory:
    """Bind one recovery scope's vector receipts to native checkpoint paths."""

    def __init__(self):
        self.members = set()
        self.links = {}
        self.required = {}
        self.empty_active = set()
        self.authorities = {}

    def validate(self):
        # Check within each scope before combining overlapping live mounts.
        # A different scope cannot supply a control's missing member.
        if self.members & self.empty_active:
            raise ValueError("active vector WAL needs writer recovery")
        for path, control in self.required.items():
            if self.links.get(path) != control:
                raise ValueError("missing mounted vector checkpoint member")

    def register(self, path, identity, item, audit):
        _require_vector_identity(identity, item)
        if identity.get("kind", "").startswith("hbc_posting"):
            require_posting_owner(path, item)
        control = item.get("control_ref")
        self.members.add(path)
        if self.links.setdefault(path, control) != control:
            raise ValueError("conflicting mounted vector membership")
        if identity["format"] == "directory_index_control":
            if identity["kind"] == "hbc_posting" and path.name == "CURRENT":
                digest = item.get("authority_sha256")
                if audit.get("authority_sha256") != digest:
                    raise ValueError("posting authority differs from inventory")
                marker = path.with_name("AUTHORITY")
                if self.authorities.setdefault(marker, digest) != digest:
                    raise ValueError("conflicting posting authority pins")
            for member, descriptor in checkpoint_members(
                path, identity, audit, include_empty_active=True
            ):
                if descriptor.get("committed_bytes") == 0:
                    # The append target is reserved by CURRENT even when no
                    # bytes are committed. It cannot be a historical extent.
                    self.empty_active.add(member)
                    continue
                if self.required.setdefault(member, item["ref"]) != item["ref"]:
                    raise ValueError("conflicting mounted vector controls")

    def check_file(self, path, identity, size, directory=False):
        # Empty append targets contain no key dependency. A committed
        # extent must nevertheless have a verified, nonempty receipt.
        empty_wal = identity["format"] == "directory_index_wal" and size == 0
        if (
            directory
            or (empty_wal and path in self.members)
            or (not empty_wal and (not size or path not in self.members))
        ):
            raise ValueError("unlisted mounted vector member")
