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

"""Verify cold native primary restores against an independent fleet inventory."""

import hashlib
import json
import re

from .evidence import string_set
from .key_dependency import valid_name, valid_source_pin


def _count(value):
    return type(value) is int and 0 <= value < 2**64


PRIMARY_PROBE_FIELDS = {
    "destination_key",
    "rows_sha256",
    "row_count",
    "voter_rosters",
    "successor_rows_sha256",
}


def _rosters(probe):
    if (
        not isinstance(probe, dict)
        or probe.keys() != PRIMARY_PROBE_FIELDS
        or not valid_source_pin(probe["successor_rows_sha256"])
        or probe["successor_rows_sha256"] == probe["rows_sha256"]
        or not _count(probe["row_count"])
        or not valid_name(probe["destination_key"])
        or not valid_source_pin(probe["rows_sha256"])
    ):
        raise ValueError("invalid native primary restore probe")
    if not isinstance(probe["voter_rosters"], list) or not probe["voter_rosters"]:
        raise ValueError("missing native primary voter rosters")
    rosters = [string_set(group) for group in probe["voter_rosters"]]
    if any(not roster or not all(map(valid_name, roster)) for roster in rosters):
        raise ValueError("invalid native primary voter roster")
    return rosters


def native_primary_probes(recovery):
    """Index independently approved destination keys, voters and row digests."""
    if not isinstance(recovery, dict):
        raise ValueError("invalid native primary recovery plan")
    if "native_primary_probes" not in recovery:
        return {}
    scopes = recovery["native_primary_probes"]
    if not isinstance(scopes, dict) or not scopes:
        raise ValueError("invalid native primary recovery scopes")
    pins = {}
    for scope, entries in scopes.items():
        if not valid_name(scope) or not isinstance(entries, dict) or not entries:
            raise ValueError("invalid native primary recovery scope")
        for ref, probe in entries.items():
            if not valid_name(ref):
                raise ValueError("invalid native primary recovery reference")
            _rosters(probe)
            pins[scope, ref] = probe
    return pins


def _group_id(value):
    return type(value) is int and 0 < value < 2**64


def _source_groups(groups):
    if isinstance(groups, (bytes, bytearray, str)):
        raise ValueError("invalid native primary groups")
    try:
        iterator = iter(groups)
    except TypeError as exc:
        raise ValueError("invalid native primary groups") from exc
    result = set()
    for group in iterator:
        if not _group_id(group) or group in result:
            raise ValueError("invalid or duplicate native primary group")
        result.add(group)
    if not result:
        raise ValueError("missing native primary groups")
    return result


def group_inventory(rows):
    """Hash an ordered stream of (row key, application fields) with bounded memory."""
    digest = hashlib.sha256(b"antfly/native-primary-group/v1\x00")
    count = 0
    previous = None
    for key, fields in rows:
        if not isinstance(key, str) or not key or not isinstance(fields, dict):
            raise ValueError("invalid native primary scan row")
        encoded = key.encode("utf-8")
        if previous is not None and encoded <= previous:
            raise ValueError("duplicate or unordered native primary row")
        previous = encoded
        payload = json.dumps(
            fields,
            sort_keys=True,
            ensure_ascii=False,
            separators=(",", ":"),
            allow_nan=False,
        ).encode("utf-8")
        for part in (encoded, payload):
            digest.update(len(part).to_bytes(8, "big"))
            digest.update(part)
        count += 1
    return {"row_count": count, "rows_sha256": digest.hexdigest()}


def rows_digest(groups):
    """Commit to ordered group counts and row digests independently of target IDs."""
    if not isinstance(groups, list) or not groups:
        raise ValueError("missing native primary row groups")
    digest = hashlib.sha256(b"antfly/native-primary-rows/v1\x00")
    total = 0
    empty_digest = group_inventory(())["rows_sha256"]
    for group in groups:
        if (
            not isinstance(group, dict)
            or not _count(group.get("row_count"))
            or not valid_source_pin(group.get("rows_sha256"))
        ):
            raise ValueError("invalid native primary row group")
        if (group["row_count"] == 0) != (group["rows_sha256"] == empty_digest):
            raise ValueError("inconsistent native primary empty group")
        total += group["row_count"]
        if not _count(total):
            raise ValueError("native primary row count overflow")
        digest.update(group["row_count"].to_bytes(8, "big"))
        digest.update(bytes.fromhex(group["rows_sha256"]))
    return digest.hexdigest()


def _verify_group(group, roster, key, envelopes):
    if (
        group.keys()
        != {"group_id", "row_count", "rows_sha256", "voters", "successor_sha256"}
        or not _group_id(group["group_id"])
        or group["successor_sha256"] == group["rows_sha256"]
        or not isinstance(group["voters"], list)
        or len(group["voters"]) != len(roster)
    ):
        raise ValueError("invalid native primary destination group")
    pairs = {}
    for member in group["voters"]:
        if (
            not isinstance(member, dict)
            or member.keys()
            != {
                "voter",
                "before_process",
                "after_process",
                "successor_process",
                "successor_envelope_sha256",
                "written_count",
                "written_sha256",
                "successor_count",
                "successor_sha256",
                "envelope_sha256",
                "reopened_envelope_sha256",
                "wrapping_key_id",
                "before_sha256",
                "after_sha256",
                "before_count",
                "after_count",
            }
            or not valid_name(member["voter"])
            or member["voter"] not in roster
            or member["voter"] in pairs
            or not valid_source_pin(member["envelope_sha256"])
            or member["reopened_envelope_sha256"] != member["envelope_sha256"]
            or member["wrapping_key_id"] != key
            or not valid_name(member["before_process"])
            or not valid_name(member["after_process"])
            or not valid_name(member["successor_process"])
            or member["successor_envelope_sha256"] != member["envelope_sha256"]
            or any(
                not _count(member[phase + "_count"])
                or member[phase + "_count"] != group["row_count"] + 1
                or member[phase + "_sha256"] != group["successor_sha256"]
                for phase in ("written", "successor")
            )
            or not _count(member["before_count"])
            or not _count(member["after_count"])
            or member["before_count"] != group["row_count"]
            or member["after_count"] != group["row_count"]
            or member["before_sha256"] != group["rows_sha256"]
            or member["after_sha256"] != group["rows_sha256"]
        ):
            raise ValueError("invalid native primary voter recovery")
        if (
            envelopes.setdefault(member["envelope_sha256"], group["group_id"])
            != group["group_id"]
        ):
            raise ValueError("native primary envelope reused across groups")
        pairs[member["voter"]] = (
            member["before_process"],
            member["after_process"],
            member["successor_process"],
        )
    return pairs


def verify_primary_restore(proof, probe, groups, reserved_envelopes=None):
    """Bind all voter scans to the pinned inventory across two cold restarts and one insertion per range."""
    rosters = _rosters(probe)
    source_groups = _source_groups(groups)
    if (
        not isinstance(proof, dict)
        or proof.keys()
        != {
            "job_id",
            "source_groups",
            "destination_groups",
            "destination_key",
            "rows_sha256",
            "row_count",
        }
        or not isinstance(proof["job_id"], str)
        or not re.fullmatch("[1-9][0-9]{0,18}", proof["job_id"])
        or int(proof["job_id"]) >= 2**63
        or not isinstance(proof["source_groups"], list)
        or _source_groups(proof["source_groups"]) != source_groups
        or proof["destination_key"] != probe["destination_key"]
        or proof["rows_sha256"] != probe["rows_sha256"]
        or not _count(proof["row_count"])
        or proof["row_count"] != probe["row_count"]
        or rows_digest(proof["destination_groups"]) != probe["rows_sha256"]
        or len(proof["destination_groups"]) != len(rosters)
        or sum(g["row_count"] for g in proof["destination_groups"])
        != probe["row_count"]
    ):
        raise ValueError("native primary restore differs from inventory or probe")

    processes = {}
    successors = []
    destinations = []
    envelopes = {}
    for group, roster in zip(proof["destination_groups"], rosters, strict=True):
        pairs = _verify_group(group, roster, probe["destination_key"], envelopes)
        for voter, pair in pairs.items():
            if processes.setdefault(voter, pair) != pair:
                raise ValueError("native primary voter processes changed across groups")
        destinations.append(group["group_id"])
        successors.append(
            dict(
                row_count=group["row_count"] + 1, rows_sha256=group["successor_sha256"]
            )
        )
    if rows_digest(successors) != probe["successor_rows_sha256"]:
        raise ValueError("native primary successor scans differ from approved rows")
    if len({pid for pair in processes.values() for pid in pair}) != 3 * len(processes):
        raise ValueError("reused native primary voter process")
    if len(set(destinations)) != len(destinations):
        raise ValueError("duplicate native primary destination group")

    # A physical envelope may be shared among voters in one restored
    # group. It must be fresh across all other groups and restore jobs.
    # Reserve only after the complete receipt has passed validation.
    if reserved_envelopes is not None:
        if not reserved_envelopes.isdisjoint(envelopes):
            raise ValueError("reused native primary restore envelope")
        reserved_envelopes.update(envelopes)

    return {
        "job_id": proof["job_id"],
        "source_groups": sorted(source_groups),
        "destination_groups": destinations,
        "verified_voter_count": len(processes),
        "verified_write_count": len(successors),
        "row_count": proof["row_count"],
    }
