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

"""Bind trusted Azure Blob listings to independently audited local mirrors."""

import hashlib
import json
import re

from .evidence import audit_interval, string_set, unique_fields
from .key_dependency import KeyDependency, RetainedDependencies

SCOPE = "azure_blob"
DIGEST = re.compile("[0-9a-f]{64}")
VAULT = re.compile(
    r"(https://[a-z][a-z0-9-]{1,22}[a-z0-9]\.vault\.azure\.net/keys/[a-z0-9-]{1,127})"
    r"(?:/([0-9a-f]{32}))?"
)
IDENTITY = {"account", "container", "audit_principal", "download_principal"}
PIN = IDENTITY | {"inventory", "inventory_sha256", "report", "report_sha256"}
COVERAGE = {"current", "versions", "snapshots", "deleted"}
COPY = {"name", "kind", "revision", "current", "deleted", "sha256", "size_bytes"}


def vault_id(key):
    return VAULT.fullmatch(key.lower().rstrip("/"))


def _text(value):
    return (
        isinstance(value, str)
        and value.isprintable()
        and value.strip() == value
        and bool(value)
    )


def validate_pins(pins, base, containers):
    if not isinstance(pins, list) or not pins:
        raise ValueError("missing Azure container pins")
    for pin in pins:
        if (
            not isinstance(pin, dict)
            or pin.keys() != PIN
            or not all(_text(v) for v in pin.values())
            or not re.fullmatch("[a-z0-9]{3,24}", pin["account"])
            or not re.fullmatch("[a-z0-9][a-z0-9-]{1,61}[a-z0-9]", pin["container"])
            or "--" in pin["container"]
        ):
            raise ValueError("invalid Azure container pin")
        identity = pin["account"], pin["container"]
        if identity in containers:
            raise ValueError("duplicate Azure container")
        containers.add(identity)
        for field in ("inventory", "report"):
            if not DIGEST.fullmatch(pin[field + "_sha256"]):
                raise ValueError("invalid Azure evidence digest")
            pin[field] = (base / pin[field]).absolute()


def _document(pin, field, read, fields):
    raw = read(pin[field])
    if hashlib.sha256(raw).hexdigest() != pin[field + "_sha256"]:
        raise ValueError("Azure evidence digest differs from plan")
    doc = json.loads(raw, object_pairs_hook=unique_fields)
    if (
        not isinstance(doc, dict)
        or doc.keys() != fields | IDENTITY | {"version", "copies"}
        or type(doc["version"]) is not int
        or doc["version"] != 1
        or any(doc[key] != pin[key] for key in IDENTITY)
        or not isinstance(doc["copies"], list)
    ):
        raise ValueError("invalid Azure inventory or report scope")
    return doc


def _copies(doc, extra):
    rows = {}
    heads = set()
    for row in doc["copies"]:
        if (
            not isinstance(row, dict)
            or row.keys() != COPY | {extra}
            or not all(_text(row[k]) for k in ("name", "revision", "sha256", extra))
            or row["kind"] not in ("version", "snapshot")
            or type(row["current"]) is not bool
            or type(row["deleted"]) is not bool
            or type(row["size_bytes"]) is not int
            or row["size_bytes"] <= 0
            or not DIGEST.fullmatch(row["sha256"])
        ):
            raise ValueError("invalid Azure retained copy")
        identity = row["name"], row["kind"], row["revision"]
        if identity in rows:
            raise ValueError("duplicate Azure revision")
        if row["current"]:
            if row["kind"] != "version" or row["deleted"] or row["name"] in heads:
                raise ValueError("invalid Azure current version")
            heads.add(row["name"])
        rows[identity] = row
    return rows


def _components(role, key):
    if key == "platform":
        return ()
    parsed = VAULT.fullmatch(key) if isinstance(key, str) else None
    if not parsed or not parsed[2]:
        raise ValueError(
            "expected a versioned Azure vault key or explicit platform encryption"
        )
    return (KeyDependency(SCOPE, role, parsed[1], key_version=parsed[2]),)


def reconcile(pins, fleet, read, start, end):
    summaries = []
    for pin in pins:
        inventory = _document(pin, "inventory", read, set())
        report = _document(
            pin,
            "report",
            read,
            {
                "inventory_sha256",
                "coverage",
                "complete",
                "downloads_verified",
                "account_key",
                "started_at",
                "completed_at",
            },
        )
        error = "incomplete or stale Azure listing"
        _, completed = audit_interval(
            report, not_before=start, not_after=end, error=error
        )
        if (
            report["inventory_sha256"] != pin["inventory_sha256"]
            or report["complete"] is not True
            or report["downloads_verified"] is not True
            or string_set(report["coverage"]) != COVERAGE
        ):
            raise ValueError(error)
        expected = _copies(inventory, "ref")
        observed = _copies(report, "storage_key")
        if observed.keys() != expected.keys():
            raise ValueError("Azure revision coverage differs from inventory")
        scope = {k: pin[k] for k in IDENTITY}
        default = _components("default", report["account_key"])
        fleet.envelope_bindings.append(((SCOPE, pin["account"]), default))
        fleet.provider(
            default, **scope, default="account", storage_key=report["account_key"]
        )
        for identity, row in observed.items():
            item = expected[identity]
            if item["ref"] not in fleet.azure_mirrors:
                raise ValueError("missing audited Azure archive mirror")
            mirror, dependencies = fleet.azure_mirrors[item["ref"]]
            if (
                any(item[k] != row[k] for k in COPY)
                or mirror["expected_sha256"] != row["sha256"]
                or type(mirror.get("size_bytes")) is not int
                or mirror["size_bytes"] != row["size_bytes"]
            ):
                raise ValueError("Azure copy differs from its audited mirror")
            # A byte match carries every application key and cipher over to
            # this revision. Its storage key is independent of the mirror.
            fleet.azure_downloads.setdefault(item["ref"], []).append(
                (pin["download_principal"], completed)
            )
            storage = _components("object", row["storage_key"])
            fleet.components(
                RetainedDependencies(
                    (*dependencies.components, *storage),
                    dependencies.cipher_scope_complete,
                    dependencies.directory_ciphers,
                ),
                digest=row["sha256"],
                **scope,
                **{k: v for k, v in row.items() if k != "sha256"},
                mirror_ref=item["ref"],
            )
        summaries.append(
            {
                **scope,
                "inventory_sha256": pin["inventory_sha256"],
                "report_sha256": pin["report_sha256"],
                "copy_count": len(observed),
            }
        )
    fleet.azure_mirrors = None
    return summaries
