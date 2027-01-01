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

"""Decode retained key uses from a successful managed-checkpoint verify.

The native verifier authenticates manifests, signatures and archive ancestry.
This checks the resulting inventory against the separately approved journal,
the operator's publication and every link back to the original activation.
"""

import re
import struct
from typing import NamedTuple

from .key_dependency import (
    EnvelopeDependency,
    KeyDependency,
    cut_number,
    valid_nonempty_pin,
)


class _Activation(NamedTuple):
    incarnation: bytes
    group: int
    revision: int
    cohort: bytes


class _Seal(NamedTuple):
    index: int
    term: int
    donor: int
    digest: bytes


def _require(condition, detail):
    if not condition:
        raise ValueError(f"invalid managed checkpoint archive {detail}")


def _record(value, keys):
    _require(type(value) is dict and value.keys() == set(keys.split()), "fields")
    return value


def _digest(value):
    # Zig emits a JSON string for a valid UTF-8 byte array, integers otherwise.
    if type(value) is str and len(value) <= 32:
        raw = value.encode()
    else:
        _require(
            type(value) is list
            and len(value) == 32
            and all(type(b) is int and 0 <= b <= 255 for b in value),
            "digest bytes",
        )
        raw = bytes(value)
    _require(len(raw) == 32 and any(raw), "digest")
    return raw


def _journal(value):
    _record(
        value,
        "format index_format required_wal_cipher store_id sha256 size_bytes "
        "expected_inherited_journal_marker_sha256 envelope_cipher wrapping_key_id key_dependency",
    )
    cut_number(value, "size_bytes")
    _require(
        value["index_format"] == "primary"
        and valid_nonempty_pin(value["expected_inherited_journal_marker_sha256"]),
        "operator journal",
    )
    EnvelopeDependency.directory_receipt(value, owner=None, path="")


def _reference(value):
    _record(value, "data_group operation")
    group = cut_number(value, "data_group")
    _require(group < 2**63, "data group")
    return group, _digest(value["operation"])


def _activation(value, group):
    _record(value, "scope revision cohort")
    scope = _record(value["scope"], "metadata_incarnation data_group")
    incarnation = _digest(scope["metadata_incarnation"])
    _require(
        cut_number(scope, "data_group") == group
        and re.fullmatch(b"[0-9a-f]{32}", incarnation)
        and incarnation != b"0" * 32,
        "activation scope",
    )
    return _Activation(
        incarnation, group, cut_number(value, "revision"), _digest(value["cohort"])
    )


def _seal(value, floor):
    _record(value, "cut manifest_sha256")
    cut = _record(value["cut"], "group index term donor cohort")
    _require(
        cut_number(cut, "group") == floor.group
        and _digest(cut["cohort"]) == floor.cohort,
        "seal scope",
    )
    return _Seal(
        cut_number(cut, "index"),
        cut_number(cut, "term"),
        cut_number(cut, "donor"),
        _digest(value["manifest_sha256"]),
    )


def _operation(prior, authorized, sealed, generation, cohort):
    """Match managed_checkpoint_successor.operationFor and policy.Activation.encode."""
    try:
        from blake3 import blake3
    except ImportError as exc:
        raise ValueError(
            "managed checkpoint verification requires the blake3 package"
        ) from exc
    h = blake3(b"antfly/managed-checkpoint-membership/v1")
    h.update(b"AFCPQF1\x00" + prior.incarnation)
    h.update(struct.pack(">QQ", prior.group, prior.revision))
    h.update(prior.cohort + cohort + sealed.digest)
    h.update(
        struct.pack(
            ">5Q", authorized, generation, sealed.term, sealed.index, sealed.donor
        )
    )
    return h.digest()


def _decision(value, published, operation):
    _record(
        value, "version predecessor authorized_revision sealed membership target cut"
    )
    prior = _activation(value["predecessor"], published.group)
    authorized = cut_number(value, "authorized_revision")
    source = _seal(value["sealed"], prior)
    target = _record(value["target"], "converted recipients_sha256")
    converted = _seal(target["converted"], published)
    _digest(target["recipients_sha256"])
    cut = _record(
        value["cut"],
        "metadata_incarnation data_group catalog_revision leader_term leader cohort nonce",
    )
    _digest(cut["nonce"])
    cut_number(cut, "leader")
    _require(
        cut_number(value, "version") == 1
        and prior.incarnation
        == published.incarnation
        == _digest(cut["metadata_incarnation"])
        and cut_number(cut, "data_group") == published.group
        and prior.cohort != published.cohort == _digest(cut["cohort"])
        and prior.revision
        <= authorized
        <= cut_number(cut, "catalog_revision")
        < published.revision,
        "published decision",
    )
    membership = _record(
        value["membership"], "generation joint_term joint_index exit_term exit_index"
    )
    generation = cut_number(membership, "generation")
    exit_term = cut_number(membership, "exit_term")
    exit_index = cut_number(membership, "exit_index")
    _require(
        source.index
        < cut_number(membership, "joint_index")
        < exit_index
        <= converted.index
        and source.term
        <= cut_number(membership, "joint_term")
        <= exit_term
        <= converted.term
        and converted.term <= cut_number(cut, "leader_term")
        and (converted.index != exit_index or converted.term == exit_term),
        "membership transition",
    )
    _require(
        operation
        == _operation(prior, authorized, source, generation, published.cohort),
        "publication operation",
    )
    return prior, source, converted


def _confirmed(report):
    binding = _record(report["binding"], "ref voters")
    ref = _reference(binding["ref"])
    voters = cut_number(binding, "voters")
    _require(2 <= voters <= 255, "roster")
    cursor = _record(
        report["next"],
        "ref generation phase slot paused pending_command receipts_sha256",
    )
    _digest(cursor["receipts_sha256"])
    _require(
        _reference(cursor["ref"]) == ref
        and cut_number(report, "generation")
        == cut_number(cursor, "generation")
        >= 2 * voters + 3
        and cursor["phase"] == "verify"
        and cursor["paused"] is False
        and cursor["slot"] is None
        and cursor["pending_command"] is None,
        "verification cursor",
    )
    progress = _record(
        report["confirmed"],
        "ref observed live receipt collected_sha256 installed approvals decision "
        "published checksum archive_page command_sha256",
    )
    _require(
        _reference(progress["ref"]) == ref
        and progress["observed"] is True
        and progress["live"] is None
        and progress["receipt"] is None
        and progress["collected_sha256"] is None
        and progress["archive_page"] is None
        and cut_number(progress, "installed")
        == cut_number(progress, "approvals")
        == voters,
        "publication progress",
    )
    _digest(progress["command_sha256"])
    group, operation = ref
    published = _activation(progress["published"], group)
    latest = _decision(progress["decision"], published, operation)
    return published, _digest(progress["checksum"]), latest


_MEMBER = re.compile(
    r"([0-9a-f]{32})/group-([1-9][0-9]{0,19})/index-([1-9][0-9]{0,19})"
    r"/term-([1-9][0-9]{0,19})/donor-([1-9][0-9]{0,19})"
)


def _manifest(value, floor, revision, role):
    _record(value, "key_dependency manifest_sha256")
    raw = value["key_dependency"]
    _require(
        type(raw) is dict and type(raw.get("member")) is str, "manifest descriptor"
    )
    match = _MEMBER.fullmatch(raw["member"])
    _require(match, "manifest member")
    binding, group, index, term, donor = match.groups()
    _require(int(group) == floor.group, "manifest data group")
    # Reconstruct the same AFSE identity as the standalone Raft cohort reader.
    envelope = EnvelopeDependency.read(
        {
            "role": "manifest",
            "cipher": "aes256-gcm",
            "wrapping_key_id": raw.get("key_reference"),
            "key_dependency": raw,
        },
        "raft_cohort_snapshot",
        required=True,
        cohort=dict(
            format="raft_cohort_snapshot",
            scope=binding,
            cohort=floor.cohort.hex(),
            group=floor.group,
            index=int(index),
            term=int(term),
            donor=int(donor),
        ),
    )
    seal = _Seal(int(index), int(term), int(donor), _digest(value["manifest_sha256"]))
    _require(valid_nonempty_pin(seal.digest.hex()), "empty manifest")
    dependency = KeyDependency(
        scope="directory_key",
        role=role,
        key_reference=envelope.key_reference,
        member=f"revision-{revision}/{role}/{seal.digest.hex()}",
        ciphers=frozenset({envelope.cipher}),
        envelope=envelope,
    )
    return binding, seal, dependency


def checkpoint_archive_dependencies(report, *, journal) -> tuple[KeyDependency, ...]:
    """Return both manifest key uses per verified transition, newest first."""
    _record(
        report, "binding journal generation next confirmed archive_dependencies failure"
    )
    _require(report["failure"] is None, "verification failure")
    # Validate both before equality, since bool and float compare equal to int.
    _journal(journal)
    _journal(report["journal"])
    _require(journal == report["journal"], "journal mismatch")
    published, checksum, latest = _confirmed(report)
    pages = report["archive_dependencies"]
    _require(type(pages) is list and pages, "inventory")
    origin = binding = None
    next_source = None
    checksums = set()
    envelopes = {}
    uses = []
    for page in pages:
        _record(
            page,
            "published checksum predecessor previous_checksum origin source converted",
        )
        prior = _activation(page["predecessor"], published.group)
        genesis = _activation(page["origin"], published.group)
        _require(
            _activation(page["published"], published.group) == published
            and _digest(page["checksum"]) == checksum
            and checksum not in checksums
            and published.incarnation == prior.incarnation == genesis.incarnation
            and prior.cohort != published.cohort
            and genesis.revision <= prior.revision < published.revision
            and (origin is None or origin == genesis),
            "publication chain",
        )
        checksums.add(checksum)
        origin = genesis
        source_binding, source, source_key = _manifest(
            page["source"], prior, published.revision, "checkpoint_source"
        )
        converted_binding, converted, converted_key = _manifest(
            page["converted"], published, published.revision, "checkpoint_converted"
        )
        _require(
            source_binding == converted_binding
            and (binding is None or binding == source_binding)
            # Joint membership and stable exit occupy separate log entries.
            and source.index + 2 <= converted.index
            and source.term <= converted.term,
            "manifest transition",
        )
        if next_source is None:
            _require((prior, source, converted) == latest, "latest manifests")
        else:
            # Match managed_successor_archive.Index.requireAfter while walking
            # backwards. Reusing a cut requires the identical converted seal.
            _require(
                converted == next_source
                or (
                    converted.index < next_source.index
                    and converted.term <= next_source.term
                ),
                "manifest transition",
            )
        next_source = source
        binding = source_binding
        for seal, use in ((source, source_key), (converted, converted_key)):
            # A converted manifest may become the next source. Its encrypted
            # bytes still authenticate exactly one identity and wrapping key.
            _require(
                envelopes.setdefault(seal.digest, use.envelope) == use.envelope,
                "conflicting manifest identity",
            )
            uses.append(use)
        previous = page["previous_checksum"]
        if previous is None:
            _require(prior == genesis, "genesis")
            checksum = None
        else:
            _require(genesis.revision < prior.revision, "predecessor revision")
            checksum = _digest(previous)
        published = prior
    _require(checksum is None, "truncated history")
    return tuple(uses)


def checkpoint_manifest_bindings(report):
    """Compare already verified archive entries across independent journals."""
    # A converted manifest can become another publication's source. The role
    # and revision describe the use, while the encrypted file pins one envelope.
    for page in report["archive_dependencies"]:
        for role in ("source", "converted"):
            manifest = page[role]
            digest = _digest(manifest["manifest_sha256"]).hex()
            yield ("managed_checkpoint_manifest", digest), manifest["key_dependency"]
