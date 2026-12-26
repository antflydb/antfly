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


def observe_rows(processes, read, probe_source):
    """Sample process incarnations on both sides of the entire streamed read."""
    start = processes()
    process_ids(start)
    start = start.copy()
    # Check the same recovery worker against the source and destination.
    # A missing table, invalid login or transient failure cannot prove denial.
    status, body = probe_source()
    if (
        type(status) is not int
        or status != 403
        or not isinstance(body, dict)
        or "rows" in body
    ):
        raise ValueError("tenant recovery source access was not denied")
    summary = row_summary(read())
    if processes() != start:
        raise ValueError("tenant processes changed during read")
    return dict(processes=start, source_status=status, **summary)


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


def check_chain(chain, pin):
    validate_probe(pin)
    # Go SDK validateTenantLog requires consecutive sequence numbers and
    # at most 128 inserts plus deletes per entry. A segment at the base
    # cursor carries no changes, even when its file is nonempty.
    entries = chain["end_after"] - chain["base_after"]
    if entries < 0 or (entries and "segment" not in chain["members"]):
        raise ValueError("tenant recovery cursor mismatch")
    if abs(pin["row_count"] - chain["base_rows"]) > 128 * entries:
        raise ValueError("tenant recovery row count outside log bounds")


def check_admission(admission, chain):
    if (
        not isinstance(admission, dict)
        or admission.keys() != {"members", "end_after"}
        or admission["members"] != chain["members"]
        or type(admission["end_after"]) is not int
        or admission["end_after"] != chain["end_after"]
    ):
        raise ValueError("tenant recovery chain mismatch")


def check_read(read, pin):
    if (
        not isinstance(read, dict)
        or read.keys() != {"processes", "row_count", "rows_sha256", "source_status"}
        or type(read["source_status"]) is not int
        or read["source_status"] != 403
        or type(read["row_count"]) is not int
        or read["row_count"] != pin["row_count"]
        or read["rows_sha256"] != pin["rows_sha256"]
    ):
        raise ValueError("tenant recovery read mismatch")
    return process_ids(read["processes"], set(pin["voters"]))


def verify_restore(proof, chain, pin):
    check_chain(chain, pin)
    if not isinstance(proof, dict) or proof.keys() != {
        "members",
        "end_after",
        "before",
        "after",
    }:
        raise ValueError("invalid tenant recovery proof")
    check_admission({k: proof[k] for k in ("members", "end_after")}, chain)
    before = check_read(proof["before"], pin)
    after = check_read(proof["after"], pin)
    if before.intersection(after):
        raise ValueError("incomplete tenant restart")
    return dict(
        row_count=pin["row_count"],
        member_count=len(chain["members"]),
        restarted_processes=len(after),
        source_status=proof["after"]["source_status"],
    )
