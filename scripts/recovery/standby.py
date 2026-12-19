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

"""Verify retained standby checkpoints against independent public archives."""

import hashlib
import json
import re
import subprocess
from pathlib import Path

from .evidence import string_set, unique_fields


def _digest(value):
    return isinstance(value, str) and re.fullmatch("[0-9a-f]{64}", value)


def validate_pin(pin):
    if not _digest(pin["antfly_sha256"]) or not string_set(pin["refs"]):
        raise ValueError("expected a pinned Antfly build and nonempty standby roster")


def _check_digest(path, expected):
    with path.open("rb") as source:
        if hashlib.file_digest(source, "sha256").hexdigest() != expected:
            raise ValueError("standby recovery file differs from pin")


def _copies(pin, raw):
    if hashlib.sha256(raw).hexdigest() != pin["sha256"]:
        raise ValueError("standby recovery inventory differs from plan")
    doc = json.loads(raw, object_pairs_hook=unique_fields)
    if (
        not isinstance(doc, dict)
        or doc.keys() != {"version", "copies"}
        or type(doc["version"]) is not int
        or doc["version"] != 1
        or not isinstance(doc["copies"], list)
    ):
        raise ValueError("invalid standby recovery inventory")
    fields = {
        "ref",
        "checkpoint",
        "checkpoint_sha256",
        "archive",
        "archive_sha256",
        "enrollments",
        "pq_verifiers",
    }
    copies = {}
    for row in doc["copies"]:
        if (
            not isinstance(row, dict)
            or row.keys() != fields
            or any(
                not isinstance(row[k], str) or not row[k].strip()
                for k in ("checkpoint", "archive", "ref")
            )
            or row["ref"] in copies
            or not _digest(row["checkpoint_sha256"])
            or not _digest(row["archive_sha256"])
            or type(row["enrollments"]) is not int
            or type(row["pq_verifiers"]) is not int
            or row["enrollments"] < 1
            or not 0 <= row["pq_verifiers"] <= row["enrollments"]
        ):
            raise ValueError("invalid or duplicate standby checkpoint")
        copies[row["ref"]] = row
    if copies.keys() != set(pin["refs"]):
        raise ValueError("standby checkpoint roster differs from plan")
    return copies


def verify_standby(pin, raw, antfly, observe):
    """Run the operator-selected CLI on every retained pair, without repairing it."""
    copies = _copies(pin, raw)
    if antfly is None:
        raise ValueError("standby recovery requires --antfly")
    binary = Path(antfly).absolute()
    seen = set()

    def register(path):
        generation = observe(path)
        identity = generation[:2]
        if identity in seen:
            raise ValueError("reused physical standby recovery file")
        seen.add(identity)
        return generation[2]

    register(binary)
    _check_digest(binary, pin["antfly_sha256"])
    base = pin["path"].parent
    verified = []
    for ref in pin["refs"]:
        row = copies[ref]
        checkpoint = base / row["checkpoint"]
        archive = base / row["archive"]
        size = register(checkpoint)
        register(archive)
        _check_digest(archive, row["archive_sha256"])
        try:
            result = subprocess.run(
                [
                    str(binary),
                    "storage",
                    "verify-checkpoint-verifiers",
                    str(checkpoint),
                    str(archive),
                    row["checkpoint_sha256"],
                ],
                capture_output=True,
                timeout=300,
            )
        except subprocess.TimeoutExpired as exc:
            raise ValueError(f"standby verification timed out for {ref}") from exc
        if result.returncode:
            raise ValueError(f"standby verification failed for {ref}")
        report = json.loads(result.stdout, object_pairs_hook=unique_fields)
        expected = {
            "version": 1,
            "checkpoint_sha256": row["checkpoint_sha256"],
            "output_sha256": row["checkpoint_sha256"],
            "size_bytes": size,
            "enrollments": row["enrollments"],
            "pq_verifiers": row["pq_verifiers"],
            # A recoverable but incomplete checkpoint cannot be activated yet.
            "restored_rows": 0,
        }
        if report != expected or any(
            type(report[k]) is not type(v) for k, v in expected.items()
        ):
            raise ValueError(
                f"standby checkpoint requires repair or differs from inventory for {ref}"
            )
        verified.append(
            {k: v for k, v in row.items() if k not in ("checkpoint", "archive")}
            | {"size_bytes": size}
        )
    return {
        "status": "verified",
        "antfly_sha256": pin["antfly_sha256"],
        "copy_count": len(verified),
        "copies": verified,
    }
