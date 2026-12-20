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

import re

from .evidence import string_set
from .key_dependency import valid_name, valid_source_pin


def _roster(probe):
    if (
        not isinstance(probe, dict)
        or probe.keys() != {"destination_key", "document_sha256", "voters"}
        or not valid_name(probe["destination_key"])
        or not valid_source_pin(probe["document_sha256"])
    ):
        raise ValueError("invalid native primary restore probe")
    voters = string_set(probe["voters"])
    if not voters or not all(map(valid_name, voters)):
        raise ValueError("invalid native primary voter roster")
    return voters


def native_primary_probes(recovery):
    """Index independently approved destination keys, voters and document digests."""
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
            _roster(probe)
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


def verify_primary_restore(proof, probe, groups):
    """Bind every cold read to the pinned destination and audited source groups."""
    roster = _roster(probe)
    source_groups = _source_groups(groups)
    if (
        not isinstance(proof, dict)
        or proof.keys()
        != {
            "job_id",
            "source_groups",
            "destination_group",
            "destination_key",
            "document_sha256",
            "voters",
        }
        or not isinstance(proof["job_id"], str)
        or not re.fullmatch("[1-9][0-9]{0,18}", proof["job_id"])
        or int(proof["job_id"]) >= 2**63
        or not isinstance(proof["source_groups"], list)
        or _source_groups(proof["source_groups"]) != source_groups
        or not _group_id(proof["destination_group"])
        or proof["destination_key"] != probe["destination_key"]
        or proof["document_sha256"] != probe["document_sha256"]
        or not isinstance(proof["voters"], list)
        or len(proof["voters"]) != len(roster)
    ):
        raise ValueError("native primary restore differs from inventory or probe")

    # Process identities must be unique across the entire restart boundary.
    processes = set()
    for member in proof["voters"]:
        if (
            not isinstance(member, dict)
            or member.keys()
            != {
                "voter",
                "before_process",
                "after_process",
                "envelope_sha256",
                "wrapping_key_id",
                "document_sha256",
            }
            or not valid_name(member["voter"])
            or member["voter"] not in roster
            or not valid_source_pin(member["envelope_sha256"])
            or member["wrapping_key_id"] != probe["destination_key"]
            or member["document_sha256"] != probe["document_sha256"]
        ):
            raise ValueError("invalid native primary voter recovery")
        roster.remove(member["voter"])
        for process in (member["before_process"], member["after_process"]):
            if not valid_name(process) or process in processes:
                raise ValueError("invalid or reused native primary voter process")
            processes.add(process)
    return {
        "job_id": proof["job_id"],
        "source_groups": sorted(source_groups),
        "destination_group": proof["destination_group"],
        "verified_voter_count": len(proof["voters"]),
    }
