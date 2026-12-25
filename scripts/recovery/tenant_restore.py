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

"""Cold recovery evidence for an SDK tenant stream."""

import hashlib

from .evidence import canonical_json_sha256, process_ids, string_set
from .key_dependency import valid_source_pin


def row_summary(rows):
    """Commit to ordered query results with one fixed-size digest per row."""
    digest = hashlib.sha256()
    count = 0
    for row in rows:
        digest.update(bytes.fromhex(canonical_json_sha256(row)))
        count += 1
    return dict(row_count=count, rows_sha256=digest.hexdigest())


def observe_rows(processes, read):
    """Sample process incarnations on both sides of the entire streamed read."""
    start = processes()
    process_ids(start)
    start = start.copy()
    summary = row_summary(read())
    if processes() != start:
        raise ValueError("tenant processes changed during read")
    return dict(processes=start, **summary)


def validate_probe(pin):
    if not isinstance(pin, dict) or pin.keys() != {
        "voters",
        "row_count",
        "rows_sha256",
    }:
        raise ValueError("invalid tenant recovery probe")
    count = pin["row_count"]
    if (
        not string_set(pin["voters"])
        or type(count) is not int
        or not 0 <= count < 2**63
        or not valid_source_pin(pin["rows_sha256"])
        or (count == 0) != (pin["rows_sha256"] == hashlib.sha256().hexdigest())
    ):
        raise ValueError("invalid tenant recovery expectation")


def verify_restore(proof, chain, pin):
    validate_probe(pin)
    if (
        not isinstance(proof, dict)
        or proof.keys() != {"members", "end_after", "before", "after"}
        or proof["members"] != chain["members"]
        or type(proof["end_after"]) is not int
        or proof["end_after"] != chain["end_after"]
        or (
            "segment" not in chain["members"] and pin["row_count"] != chain["base_rows"]
        )
    ):
        raise ValueError("tenant recovery chain mismatch")
    voters = set(pin["voters"])
    seen = set()
    for phase in ("before", "after"):
        read = proof[phase]
        if (
            not isinstance(read, dict)
            or read.keys() != {"processes", "row_count", "rows_sha256"}
            or type(read["row_count"]) is not int
            or read["row_count"] != pin["row_count"]
            or read["rows_sha256"] != pin["rows_sha256"]
        ):
            raise ValueError("tenant recovery read mismatch")
        ids = process_ids(read["processes"], voters)
        if seen.intersection(ids):
            raise ValueError("incomplete tenant restart")
        seen.update(ids)
    return dict(
        row_count=pin["row_count"],
        member_count=len(chain["members"]),
        restarted_processes=len(voters),
    )
