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

"""Provider-independent retained archive and recovery evidence."""

import json
import re
import stat
import sys
import tempfile
from pathlib import Path

from . import operation_control
from .authority import managed_inputs
from .evidence import canonical_json_sha256, remaining_seconds
from .native import native_report
from .tenant_restore import validate_probe as validate_tenant_probe

from .key_dependency import (
    ARCHIVE_CIPHERS,
    MANAGED_CIPHERS,
    PRIMARY_CIPHERS,
    NATIVE_PRIMARY_AFE_FORMAT,
    TABLE_KEY_FIELDS,
    EnvelopeDependency,
    ManagedGeneration,
    check_nested_key_claims,
    descriptor_fields,
    evidence_rows,
    managed_descriptors,
    managed_envelope_bindings,
    managed_suites,
    require_descriptors,
    valid_cipher_count,
    valid_name,
    valid_nonempty_pin,
)

PLAIN_AFE_PAYLOADS = frozenset({"embedded", "other"})


_RESTORE_PROTECTION = frozenset(
    {"sha256", "cipher", "envelope_cipher", "wrapping_key_id"}
)
_RESTORE_STREAM = _RESTORE_PROTECTION | {"stream_id", "size_bytes", "payload_format"}
_RESTORE_FILE = _RESTORE_PROTECTION | {"file_id", "documents"}


def require_restore_envelope(row, fmt, *, required=False):
    """Validate the published drill receipt, never a raw native inventory row."""
    # Older restores can omit the descriptor. Never silently project away
    # additional wrappers or cipher claims from a replayed receipt.
    fields = _RESTORE_FILE if fmt == "aflite" else _RESTORE_STREAM
    if not isinstance(row, dict) or row.keys() - {"key_dependency"} != fields:
        raise ValueError("unexpected recovery envelope fields")
    # Authenticated streams and Lite files both carry nonempty headers.
    if not valid_nonempty_pin(row["sha256"]):
        raise ValueError("invalid recovery envelope digest")
    EnvelopeDependency.read(row, fmt, required=required)


def valid_lite_recovery(proof):
    """The closed recovery destination was authenticated and fully scanned."""
    if isinstance(proof, dict):
        try:
            require_restore_envelope(proof, "aflite")
        except (KeyError, ValueError, TypeError):
            return False
    return (
        isinstance(proof, dict)
        and valid_cipher_count(proof.get("documents"))
        and proof["documents"] > 0
        and isinstance(proof.get("file_id"), str)
        and re.fullmatch("[0-9a-f]{32}", proof["file_id"]) is not None
        and proof.get("cipher") in ARCHIVE_CIPHERS
        and proof.get("envelope_cipher") in ARCHIVE_CIPHERS
        and isinstance(proof.get("wrapping_key_id"), str)
        and bool(proof["wrapping_key_id"].strip())
    )


def valid_lite_restore(restore, expected_probe):
    """Require the same read, key denial and full scan across recovery providers."""
    return (
        isinstance(restore, dict)
        and restore.keys()
        == {"file_protection", "file_key_required", "lite_probe_sha256"}
        and restore["file_key_required"] is True
        and valid_nonempty_pin(expected_probe)
        and restore["lite_probe_sha256"] == expected_probe
        and valid_lite_recovery(restore["file_protection"])
    )


def managed_table_inventory(copy):
    tables = copy.get("tables")
    ordinary_tables = copy.get("ordinary_tables", [])
    if (
        not isinstance(tables, list)
        or not tables
        or not isinstance(ordinary_tables, list)
    ):
        raise ValueError("managed_afe requires a managed table inventory")
    names = [*tables, *ordinary_tables]
    if any(not isinstance(name, str) or not name.strip() for name in names) or len(
        set(names)
    ) != len(names):
        raise ValueError("managed_afe requires unique table names")
    return sorted(tables), sorted(ordinary_tables)


def valid_archive_size(size):
    """Archive sizes must be nonzero and fit the native reader's u64 limit."""
    return valid_cipher_count(size) and size > 0


def validate_archive_metadata(fmt, row):
    """Earlier audit reports did not retain the inspector's payload type."""
    if fmt in ("afe", "managed_afe", "aflite", NATIVE_PRIMARY_AFE_FORMAT):
        if "size_bytes" in row and not valid_archive_size(row["size_bytes"]):
            raise ValueError("invalid archive size")
        # Local, provider and repository inventories name the same kind
        # of nonempty payload differently. Older scans can omit the pin.
        for field in ("expected_sha256", "sha256", "content_sha256"):
            if field in row and not valid_nonempty_pin(row[field]):
                raise ValueError("invalid retained archive digest")
    # Older retained Lite audits omitted the authenticated full-scan count.
    # A valid file may have no documents but always includes a header.
    if (
        fmt == "aflite"
        and "documents" in row
        and not valid_cipher_count(row["documents"])
    ):
        raise ValueError("invalid retained Lite document count")
    if "payload_format" not in row:
        return
    payload = row["payload_format"]
    if (fmt == "afe" and payload in PLAIN_AFE_PAYLOADS) or (
        fmt == "managed_afe" and payload == "managed_embedded"
    ):
        return
    raise ValueError("archive payload does not match the retained format")


def content_bindings(digest, row):
    """Names and provider encryption may differ between byte-identical copies."""
    if "payload_format" in row:
        yield ("payload_format", digest), row["payload_format"]
    if "size_bytes" in row:
        yield ("archive_size", digest), row["size_bytes"]


def retained_archive_bindings(copy, fmt, *, local):
    """Compare all retained observations, including individual repository blobs."""
    if fmt == "native_repository":
        members = {}
        for wrapper in copy["wrappers"]:
            digest = wrapper["content_sha256"]
            members[wrapper["path"]] = (digest, wrapper["stream_id"])
            yield from retained_archive_bindings(
                dict(wrapper, expected_sha256=digest, object_id=wrapper["stream_id"]),
                "afe",
                local=True,
            )
        yield copy["expected_sha256"], (fmt, members)
        return
    yield from content_bindings(copy["expected_sha256" if local else "sha256"], copy)
    yield from archive_bindings(copy, fmt, local=local)


def archive_bindings(copy, fmt, *, local):
    """Reconcile identical retained ciphertext across local, S3 and GCS copies."""
    # S3's storage key, recovery profiles and table enumeration order
    # may differ across copies. Inner keys and their roles cannot.
    inner = ()
    if fmt == "aflite":
        inner = (copy["object_id"],)
    elif fmt == "managed_afe":
        tables = copy["tables" if local else "managed_tables"]
        inner = (
            sorted(copy.get("ordinary_tables", [])),
            sorted(
                (t["table"], t["file_wrapping_key_id"], t["field_wrapping_key_id"])
                for t in tables
            ),
        )
    elif fmt == NATIVE_PRIMARY_AFE_FORMAT:
        inner = sorted(
            (p["group_id"], p["envelope_sha256"], p["wrapping_key_id"])
            for p in copy["native_primaries"]
        )
    digest = copy["expected_sha256" if local else "sha256"]
    yield digest, (fmt, copy["wrapping_key_id"], inner)
    # Rewrapping may retain the stream ID while changing the digest.
    # Only compare observations of identical ciphertext.
    if fmt != "aflite":
        yield ("stream", digest), copy["object_id"]
    elif "documents" in copy:
        # Use the same binding as a cold-reopened recovery destination.
        yield ("lite_documents", digest), copy["documents"]
    cipher_field = "archive_cipher" if local else "cipher"
    if cipher_field in copy:
        yield ("cipher", digest), copy[cipher_field]
    if "envelope_cipher" in copy:
        yield ("envelope_cipher", digest), copy["envelope_cipher"]
    if fmt == NATIVE_PRIMARY_AFE_FORMAT:
        # Match projections and WAL counts by physical shard, independent
        # of report order. Only the envelope cipher is fixed across
        # distinct archives that reuse the same directory envelope.
        if "row_count" in copy:
            yield ("native_primary_rows", digest), copy["row_count"]
        if "native_unclassified_artifacts" in copy:
            yield ("unclassified", digest), copy["native_unclassified_artifacts"]
        for primary in copy["native_primaries"]:
            if "envelope_cipher" in primary:
                yield (
                    ("envelope_cipher", primary["envelope_sha256"]),
                    primary["envelope_cipher"],
                )
            for field in ("checkpoint_ciphers", "projection_ciphers"):
                if field in primary:
                    yield (field, digest, primary["group_id"]), primary[field]
    if fmt == "managed_afe":
        for table in tables:
            if "key_dependencies" in table:
                # Both members were validated against these values. The
                # same retained bytes must reopen the same generation.
                generation = ManagedGeneration.from_table(table)
                yield generation.owner_binding(table["table"])
                yield from managed_envelope_bindings(table["key_dependencies"])
                yield ("managed_generation", digest, table["table"]), generation
            for field in ("file_id", "policy_id", *MANAGED_CIPHERS):
                if field in table:
                    yield (field, digest, table["table"]), table[field]


def match_archive_payload(pin, report, copy):
    archive = report["archive"]
    managed = "managed_checks_sha256" in pin
    require_restore_envelope(
        archive, "managed_afe" if managed else "afe", required=managed
    )
    if (
        not valid_archive_size(archive["size_bytes"])
        or not valid_archive_size(copy["size_bytes"])
        or not valid_archive_size(pin["archive_size"])
        or not archive["size_bytes"] == copy["size_bytes"] == pin["archive_size"]
        or archive["sha256"] != pin["archive_sha256"]
        or copy.get("payload_format", archive["payload_format"])
        != archive["payload_format"]
        or archive["cipher"] not in ARCHIVE_CIPHERS
        or archive["envelope_cipher"] not in ARCHIVE_CIPHERS
        or not re.fullmatch("[0-9a-f]{32}", archive["stream_id"])
        or not isinstance(archive["wrapping_key_id"], str)
        or not archive["wrapping_key_id"].strip()
    ):
        raise ValueError(
            "archive recovery differs from inventory, audit or pinned data"
        )
    retained = {
        "format": "managed_afe" if managed else "afe",
        "expected_sha256": archive["sha256"],
        "object_id": archive["stream_id"],
        "wrapping_key_id": archive["wrapping_key_id"],
        "archive_cipher": archive["cipher"],
        "envelope_cipher": archive["envelope_cipher"],
        **descriptor_fields(archive),
    }
    if managed:
        recovery = report["managed_restore"]
        validate_managed_restore(recovery, pin)
        match_managed_probe(recovery, pin)
        if "lite_restore" in report or archive["payload_format"] != "managed_embedded":
            raise ValueError("managed restore differs from pinned checks or tables")
        retained.update(
            tables=recovery["tables"], ordinary_tables=recovery["ordinary_tables"]
        )
        require_descriptors(retained)
        return archive, retained, None
    lite = report["lite_restore"]
    if (
        "managed_restore" in report
        or archive["payload_format"] not in PLAIN_AFE_PAYLOADS
        or not valid_lite_restore(lite, pin.get("lite_probe_sha256"))
        or lite["file_protection"]["sha256"] == archive["sha256"]
    ):
        raise ValueError(
            "archive recovery differs from inventory, audit or pinned data"
        )
    return archive, retained, lite["file_protection"]


def require_directory_checks(report):
    """Require both native controls in the worker result and any replayed receipt."""
    if (
        not isinstance(report, dict)
        or report.get("directory_key_required") is not True
        or report.get("wrong_directory_owner_rejected") is not True
    ):
        raise ValueError("incomplete managed directory recovery checks")


def validate_managed_restore(managed, inventory):
    """Check the cold-read proof before publication and again on fleet replay."""
    require_directory_checks(managed)
    if managed.keys() != {
        "directory_key_required",
        "wrong_directory_owner_rejected",
        "checks_sha256",
        "verified_probe_count",
        "tables",
        "ordinary_tables",
    }:
        raise ValueError("invalid managed restore")
    rows = evidence_rows(managed["tables"])
    observed = managed_table_inventory(
        {
            "tables": [row["table"] for row in rows],
            "ordinary_tables": managed["ordinary_tables"],
        }
    )
    if (
        observed != managed_table_inventory(inventory)
        or not valid_nonempty_pin(managed["checks_sha256"])
        or not valid_cipher_count(managed["verified_probe_count"])
        or managed["verified_probe_count"] < len(rows)
    ):
        raise ValueError("managed checks differ from retained inventory")
    for row in rows:
        if row.keys() != {
            "table",
            "file_id",
            "policy_id",
            "file_wrapping_key_id",
            "field_wrapping_key_id",
            "key_dependencies",
            *MANAGED_CIPHERS,
        }:
            raise ValueError("incomplete managed table scan")
        for role in PRIMARY_CIPHERS:
            managed_suites(row, role, True, flat=True)
    managed_descriptors(rows, required=True)


def managed_checks_binding(managed):
    # One checks file fixes the probe list even across distinct archives.
    return (
        ("managed_checks", managed["checks_sha256"]),
        (
            managed["verified_probe_count"],
            sorted(table["table"] for table in managed["tables"]),
            sorted(managed["ordinary_tables"]),
        ),
    )


def validate_managed_probe(pin, *, minimum=1):
    """Apply the same trusted checks contract to local and provider restores."""
    if not isinstance(pin, dict) or not valid_nonempty_pin(
        pin.get("managed_checks_sha256")
    ):
        raise ValueError("invalid managed recovery checks digest")
    if not valid_cipher_count(pin.get("probe_count")) or pin["probe_count"] < minimum:
        raise ValueError("invalid managed recovery probe count")


def lite_probe_digest(document_key, document_sha256):
    """Commit to the canary key and expected value without publishing either."""
    if not isinstance(document_key, str) or not document_key.strip():
        raise ValueError("invalid Lite document key")
    if not valid_nonempty_pin(document_sha256):
        raise ValueError("invalid Lite document digest")
    return canonical_json_sha256(
        {"document_key": document_key, "document_sha256": document_sha256}
    )


def local_probes(recovery, field):
    """Index trusted local probe requirements independently of restore receipts."""
    if field not in recovery:
        return {}
    scopes = recovery[field]
    kind = {
        "managed_probes": "managed",
        "lite_probes": "Lite",
        "tenant_probes": "tenant",
    }[field]
    if not isinstance(scopes, dict) or not scopes:
        raise ValueError(f"invalid {kind} recovery scopes")
    pins = {}
    for scope, entries in scopes.items():
        if not valid_name(scope) or not isinstance(entries, dict) or not entries:
            raise ValueError(f"invalid {kind} recovery scope")
        for ref, pin in entries.items():
            if not valid_name(ref):
                raise ValueError(f"invalid {kind} recovery reference")
            if field == "managed_probes":
                if not isinstance(pin, dict) or pin.keys() != {
                    "managed_checks_sha256",
                    "probe_count",
                }:
                    raise ValueError("invalid managed recovery probe")
                validate_managed_probe(pin)
            elif field == "tenant_probes":
                validate_tenant_probe(pin)
            elif not valid_nonempty_pin(pin):
                raise ValueError("invalid Lite recovery probe")
            pins[scope, ref] = pin
    return pins


def match_managed_probe(managed, pin):
    validate_managed_probe(pin)
    if (
        managed["checks_sha256"] != pin["managed_checks_sha256"]
        or managed["verified_probe_count"] != pin["probe_count"]
    ):
        raise ValueError("managed restore differs from pinned checks or probe count")


def local_managed_bindings(managed, retained, pin):
    validate_managed_restore(
        managed,
        {
            "tables": [row["table"] for row in retained["tables"]],
            "ordinary_tables": retained.get("ordinary_tables", []),
        },
    )
    match_managed_probe(managed, pin)
    yield managed_checks_binding(managed)
    # Compare the restored child identities against the audited archive
    # and every mirror. The outer envelope comes from the retained audit.
    yield from archive_bindings(
        dict(
            retained,
            tables=managed["tables"],
            ordinary_tables=managed["ordinary_tables"],
        ),
        "managed_afe",
        local=True,
    )


def recovery_bindings(receipt):
    """Bind receipt observations to authenticated bytes across providers."""
    archive = receipt["archive"]
    digest = archive["sha256"]
    yield from content_bindings(digest, archive)
    if "managed_restore" in receipt:
        yield managed_checks_binding(receipt["managed_restore"])
        return
    yield from lite_scan_bindings(receipt["lite_restore"]["file_protection"], digest)


def lite_scan_bindings(lite, archive_digest=None):
    """Bind the scanned file independently of any source archive."""
    if not valid_lite_recovery(lite):
        raise ValueError("invalid Lite recovery scan")
    if archive_digest is not None:
        # Repeated restores may use fresh destination keys and check
        # different canaries. The full scan must count the same rows.
        yield ("restored_documents", archive_digest), lite["documents"]
        # One closed destination cannot attest restores of different
        # archives. Identical mirrors may share the same observation.
        yield ("lite_restore_source", lite["sha256"]), archive_digest
    yield from (
        # Reconcile identical Lite bytes with other drills and local
        # inventories. The drill deletes its temporary destination,
        # so its wrapping key is not itself a retained dependency.
        (
            lite["sha256"],
            ("aflite", lite["wrapping_key_id"], (lite["file_id"],)),
        ),
        (("cipher", lite["sha256"]), lite["cipher"]),
        (("envelope_cipher", lite["sha256"]), lite["envelope_cipher"]),
        (("lite_documents", lite["sha256"]), lite["documents"]),
    )


def reconcile_archive_restores(copies, pins, *, provider, identity, verify, admit=None):
    """Verify a one-to-one match and preserve evidence from independent copies.

    A duplicate inventory identity is ambiguous even when both rows agree.
    Exclude it from the verified count and continue with other versions so
    their known dependencies survive an incomplete recovery drill.
    """
    remaining = {}
    errors = []
    for copy in copies:
        key = identity(copy)
        if key in remaining:
            errors.append(f"duplicate {provider} inventory identity")
            remaining[key] = None
        else:
            remaining[key] = copy
    verified = 0
    for pin in pins:
        copy = remaining.pop(identity(pin), None)
        if copy is None:
            errors.append(f"unexpected or duplicate {provider} restore")
            continue
        if admit is not None:
            admit()
        try:
            verify(pin, copy)
        except InterruptedError:
            raise
        except (OSError, ValueError, TypeError, KeyError) as error:
            errors.append(str(error))
        else:
            verified += 1
    if remaining:
        errors.append(f"missing {provider} restore")
    return verified, errors


def repository_member_digest(path, info):
    """Accept content-addressed members and empty publication locks only."""
    if not stat.S_ISREG(info.st_mode):
        raise ValueError("unexpected repository member")
    if info.st_size == 0 and re.fullmatch(r"[0-9a-f]{64}\.publish\.lock", path.name):
        return None
    if not re.fullmatch("[0-9a-f]{64}", path.name):
        raise ValueError("unexpected repository member")
    return path.name


def managed_dependencies(copy, staging_dir, source, deadline, profile, *, checks=None):
    """Return inventory rows, or the worker's verified recovery proof when probing."""
    remaining_seconds(deadline)
    options, operator, observed = managed_inputs(profile)
    tables, ordinary_tables = managed_table_inventory(copy)
    request = [options, tables, ordinary_tables]
    if checks is not None:
        request.append(checks)
    # Charge even large probe inventories before sampling the worker's budget.
    payload = json.dumps(request).encode()
    remaining_seconds(deadline)
    with tempfile.TemporaryDirectory(
        prefix="retained-managed-", dir=staging_dir
    ) as scratch:
        dependencies = native_report(
            [
                sys.executable,
                "-B",
                str(Path(__file__).resolve().parents[1] / "managed_restore_worker.py"),
                source,
                profile["archive_keyring"],
                scratch,
                operator,
                copy["sha256"],
                *operation_control.worker_arguments(deadline=deadline),
            ],
            remaining_seconds(deadline),
            request=payload,
            scratch=scratch,
        )
        del payload
    remaining_seconds(deadline)
    if checks is not None:
        require_directory_checks(dependencies)
        check_nested_key_claims(dependencies, {"tables"})
        if not valid_cipher_count(dependencies["verified_probe_count"]) or dependencies[
            "verified_probe_count"
        ] != len(checks["probes"]):
            raise ValueError("incomplete managed recovery check")
        proof = dependencies
        dependencies = proof["tables"]
    if not isinstance(dependencies, list) or len(dependencies) != len(tables):
        raise ValueError("incomplete managed dependency report")
    results = []
    for name, table in zip(tables, dependencies):
        # Validate the worker's claims before selecting the public fields.
        check_nested_key_claims(table, TABLE_KEY_FIELDS)
        file_id = table["file_id"]
        policy_id = table["policy_id"]
        file_key = table["file_wrapping_key_id"]
        field_key = table["field_wrapping_key_id"]
        if any(
            not isinstance(identity, str) or not re.fullmatch("[0-9a-f]{32}", identity)
            for identity in (file_id, policy_id)
        ):
            raise ValueError("invalid managed file or policy identity")
        if any(not isinstance(key, str) or not key for key in (file_key, field_key)):
            raise ValueError("invalid managed wrapping key identity")
        entry = dict(
            table=name,
            file_id=file_id,
            policy_id=policy_id,
            file_wrapping_key_id=file_key,
            field_wrapping_key_id=field_key,
        )
        for role in PRIMARY_CIPHERS:
            managed_suites(table, role, False, flat=True)
        entry.update(
            {field: table[field] for field in MANAGED_CIPHERS if field in table}
        )
        if "key_dependencies" in table:
            entry["key_dependencies"] = table["key_dependencies"]
        results.append(entry)
    managed_descriptors(results, required=checks is not None)
    remaining_seconds(deadline)
    if checks is not None:
        return {
            "directory_key_required": proof["directory_key_required"],
            "wrong_directory_owner_rejected": proof["wrong_directory_owner_rejected"],
            "verified_probe_count": proof["verified_probe_count"],
            "tables": results,
        }, observed
    return results, observed
