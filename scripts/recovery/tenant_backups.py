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

"""Reconcile operator-pinned Go SDK tenant inventories with retained bytes."""

import hashlib
import json
import os
import re
import stat

from recovery.evidence import file_generation, unique_fields
from recovery.key_dependency import KeyDependency, TENANT_SNAPSHOT
from recovery.retirement_targets import KMS_KEY, NUMBER

SHA = re.compile("[0-9a-f]{64}")


def identifier(value):
    return (
        isinstance(value, str)
        and bool(value)
        and value.strip() == value
        and "\0" not in value
        and bool(value.encode())
    )


def validate_pins(pins, base):
    if not isinstance(pins, list) or not pins:
        raise ValueError("expected tenant backup pins")
    refs = set()
    for pin in pins:
        required = {"ref", "inventory", "sha256", "base"}
        if (
            not isinstance(pin, dict)
            or pin.keys() not in (required, required | {"segment"})
            or not identifier(pin["ref"])
            or pin["ref"] in refs
            or not isinstance(pin["sha256"], str)
            or not SHA.fullmatch(pin["sha256"])
        ):
            raise ValueError("invalid tenant backup pin")
        refs.add(pin["ref"])
        for field in ("inventory", "base", "segment"):
            if field in pin:
                if not identifier(pin[field]):
                    raise ValueError("invalid tenant backup path")
                pin[field] = (base / pin[field]).absolute()


def read_verified(path, expected, sources, *, inventory=False):
    info = path.stat()
    if not stat.S_ISREG(info.st_mode) or not info.st_size:
        raise ValueError("expected a regular tenant backup file")
    generation = file_generation(info)
    with path.open("rb") as stream:
        if file_generation(os.fstat(stream.fileno())) != generation:
            raise ValueError("tenant backup changed before inspection")
        raw = None
        if inventory:
            raw = stream.read(65537)
            if len(raw) > 65536:
                raise ValueError("oversized tenant backup inventory")
            digest = hashlib.sha256(raw)
        else:
            digest = hashlib.sha256()
            for block in iter(lambda: stream.read(1024 * 1024), b""):
                digest.update(block)
        if (
            digest.hexdigest() != expected
            or file_generation(os.fstat(stream.fileno())) != generation
        ):
            raise ValueError("changed tenant backup or inventory")
    sources.append((path, generation))
    return raw


def cursor(value):
    if (
        not isinstance(value, dict)
        or value.keys() != {"scope", "after"}
        or not isinstance(value["scope"], str)
        or not value["scope"]
        or type(value["after"]) is not int
        or not 0 <= value["after"] < 2**64
    ):
        raise ValueError("invalid tenant backup log position")
    return value["scope"], value["after"]


def verify(pin, sources):
    raw = read_verified(pin["inventory"], pin["sha256"], sources, inventory=True)
    report = json.loads(raw.decode(), object_pairs_hook=unique_fields)
    roles = ["base", "segment"] if "segment" in pin else ["base"]
    if (
        not isinstance(report, dict)
        or report.keys()
        != {
            "version",
            "tenant_id",
            "source_table",
            "base_rows",
            "base_cursor",
            "end",
            "cipher",
            *roles,
        }
        or type(report["version"]) is not int
        or report["version"] != 1
        or report["cipher"] != "aes256-gcm"
        or not isinstance(report["tenant_id"], str)
        or not 0 < len(report["tenant_id"].encode()) <= 256
        or "\0" in report["tenant_id"]
        or not isinstance(report["source_table"], str)
        or not re.fullmatch("[a-z_][a-z0-9_]{0,62}", report["source_table"])
        or type(report["base_rows"]) is not int
        or not 0 <= report["base_rows"] < 2**63
    ):
        raise ValueError("invalid tenant backup inventory")
    scope, start = cursor(report["base_cursor"])
    end_scope, end = cursor(report["end"])
    if scope != end_scope or end < start or ("segment" not in pin and start != end):
        raise ValueError("inconsistent tenant backup log positions")
    components = []
    for role in roles:
        item = report[role]
        if not isinstance(item, dict) or item.keys() != {
            "key_reference",
            "key_version",
            "sha256",
        }:
            raise ValueError("invalid tenant key dependency")
        ref, version, digest = (
            item["key_reference"],
            item["key_version"],
            item["sha256"],
        )
        if (
            not identifier(ref)
            or not identifier(version)
            or not isinstance(digest, str)
            or not SHA.fullmatch(digest)
        ):
            raise ValueError("invalid tenant backup key pin")
        kms = KMS_KEY.fullmatch(ref)
        if kms and (kms["version"] or not NUMBER.fullmatch(version)):
            raise ValueError("expected Cloud KMS family and separate numeric version")
        read_verified(pin[role], digest, sources)
        components.append(
            KeyDependency(
                TENANT_SNAPSHOT,
                role,
                ref,
                member=digest,
                key_version=version,
                ciphers=frozenset({report["cipher"]}),
            )
        )
    return components, (
        report["tenant_id"],
        report["source_table"],
        scope,
        start,
        report["base_rows"],
        end,
    )
