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

import re

from .key_dependency import ARCHIVE_CIPHERS, valid_cipher_count

SOURCE_CONTROL_NAMES = ("SOURCE_CHECKPOINT", "SOURCE_DIRECTORY", "GC_DEADLINE")

CONTROL_SEGMENT_KINDS = {
    "exact_vector": "exact_vector_block",
    "source_vector": "source_vector_block",
    "hbc_posting": "hbc_posting_segment",
}

VECTOR_SUFFIXES = (".afvw", ".afpw", ".afvb", ".afps")
INDEX_DIRECTORIES = {
    "vector-blocks": "exact_vector",
    "source-vectors": "source_vector",
    "posting-segments": "hbc_posting",
}


SECONDARY_SUFFIXES = (".seg", ".log", ".tbl")
LSM_SUBDIRECTORIES = {
    "index": "text_catalog",
    "wal": "text_wal",
    "forward": "graph_forward",
    "reverse": "graph_reverse",
}


def secondary_candidate(name):
    return name.endswith(SECONDARY_SUFFIXES) or ".tmp-" in name or name.endswith(".tmp")


def secondary_members(generations, primaries):
    """Identify mounted secondary files, including retained repair generations."""
    for path in generations:
        if not secondary_candidate(path.name):
            continue
        primary = next((p for p in path.parents if p in primaries), None)
        if primary is None:
            continue
        relative = path.relative_to(primary).parts
        if "indexes" not in relative:
            continue
        parts = relative[relative.index("indexes") + 1 :]
        if len(parts) == 1 and path.is_dir():
            continue  # A user-supplied index name can contain a file suffix.
        if ".tmp-" in path.name or path.name.endswith(".tmp"):
            raise ValueError("unfinished secondary index publication")
        if len(parts) not in (3, 4) or not re.fullmatch("[0-9]+", path.stem):
            raise ValueError("unknown secondary index member")
        name, lane = parts[0], parts[-2]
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
        store = path.parent.parent
        if len(parts) == 4:
            scope = LSM_SUBDIRECTORIES.get(parts[1])
        else:
            # The native verifier checks the derived scope against the
            # ciphertext. Never retry with a different role on failure.
            scope = (
                "hbc_compatibility"
                if store / "posting-segments" in generations
                else "sparse"
            )
        if not scope or store / "wal.protection" not in generations:
            raise ValueError("unknown or unenrolled secondary index store")
        if lane == "wal" and path.suffix == ".log" and number:
            identity = dict(format="directory_wal_segment", lane="main", segment=number)
        elif lane == "runs" and path.suffix == ".tbl":
            identity = dict(
                format="directory_index_artifact", kind="lsm_run", artifact_id=number
            )
        else:
            raise ValueError("unexpected secondary index lane")
        yield primary, path, dict(identity, index_name=name, lsm_scope=scope)


def native_member(path):
    """Return the native file identity within a vector store, independent of CURRENT."""
    kind = INDEX_DIRECTORIES.get(path.parent.name)
    if kind is None:
        if path.name.endswith(VECTOR_SUFFIXES):
            raise ValueError(f"unknown vector file location: {path}")
        return None
    # Stopped stores cannot attest a build spool or unfinished publication.
    # Only the storage owner may clean those up before a new audit.
    base, separator, _ = path.name.partition(".tmp-")
    if (
        separator
        and (
            base == "CURRENT"
            or base in SOURCE_CONTROL_NAMES
            or base.endswith(VECTOR_SUFFIXES)
        )
    ) or (path.name.startswith(("spool-", "compact-")) and path.suffix == ".tmp"):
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


def validated_index_wal_counts(report):
    """A committed index extent always contains authenticated records."""
    if "checkpoint_prefix" in report:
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


class VectorInventory:
    """Bind one recovery scope's vector receipts to native checkpoint paths."""

    def __init__(self):
        self.members = set()
        self.links = {}
        self.required = {}
        self.empty_active = set()

    def validate(self):
        # Check within each scope before combining overlapping live mounts.
        # A different scope cannot supply a control's missing member.
        if self.members & self.empty_active:
            raise ValueError("active vector WAL needs writer recovery")
        for path, control in self.required.items():
            if self.links.get(path) != control:
                raise ValueError("missing mounted vector checkpoint member")

    def register(self, path, identity, item, audit):
        if any(
            type(item.get(k)) is not type(v) or item[k] != v
            for k, v in identity.items()
        ):
            raise ValueError("mounted vector identity differs from filename")
        control = item.get("control_ref")
        self.members.add(path)
        if self.links.setdefault(path, control) != control:
            raise ValueError("conflicting mounted vector membership")
        if identity["format"] == "directory_index_control":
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
