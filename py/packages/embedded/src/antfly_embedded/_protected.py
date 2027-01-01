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

"""Named protected tables in an embedded directory database."""

from __future__ import annotations

import ctypes
import re
from collections.abc import Mapping, Sequence
from typing import TYPE_CHECKING, Any

from . import _ffi, errors
from ._json import JSONInput, decode_json_response, encode_json_input, encode_text

if TYPE_CHECKING:
    from ._database import Database, WriteLike


def _copy_limits(timeout_ms: int | None, max_batch_bytes: int | None) -> dict[str, int]:
    """Encode only explicit, per-call limits for a protected copy."""
    limits = {}
    for name, value, maximum in (
        ("timeout_ms", timeout_ms, (1 << 32) - 1),
        ("max_batch_bytes", max_batch_bytes, 2 << 20),
    ):
        if value is not None:
            if type(value) is not int or not 1 <= value <= maximum:
                raise ValueError(f"{name} must be an integer from 1 to {maximum}")
            limits[name] = value
    return limits


def _valid_lifecycle_id(value: object) -> bool:
    return isinstance(value, str) and value != "0" * 32 and re.fullmatch("[0-9a-f]{32}", value) is not None


def protected_call(
    root: Database,
    operation: str,
    *inputs: bytes | int | bool | ctypes.Array | ctypes.c_uint64 | None,
    outputs: int = 0,
) -> list[bytes | None]:
    function = getattr(root._lib, "antfly_db_" + operation, None)
    wipe = getattr(root._lib, "antfly_buffer_free_zero", None)
    if function is None and operation == "protected_select_decrypted_json":
        raise errors.UnsupportedError(message="This native library does not support decrypted SQL on protected tables")
    if function is None and operation == "protected_retired_key_dependencies":
        raise errors.UnsupportedError(message="This native library does not report retired key dependencies")
    if function is None or wipe is None:
        raise errors.UnsupportedError(message="This native library does not expose named protected tables")
    handle = root._acquire()
    buffers = []
    owners = []
    try:
        args = []
        for value in inputs:
            if isinstance(value, bytes):
                view, owner = _ffi.make_slice(value)
                if owner is not None:
                    owners.append(owner)
                args.append(view)
            elif isinstance(value, ctypes.c_uint64):
                args.append(ctypes.byref(value))
            else:
                args.append(value)
        buffers = [_ffi.AntflyBuffer() for _ in range(outputs)]
        errors.raise_for_code(function(ctypes.c_void_p(handle), *args, *(ctypes.byref(buf) for buf in buffers)))
        return [ctypes.string_at(buf.ptr, buf.len) if buf.ptr else None for buf in buffers]
    finally:
        for buf in buffers:
            wipe(ctypes.byref(buf))
        for owner in owners:
            ctypes.memset(owner, 0, ctypes.sizeof(owner))
        root._release()


def decode_protected_response(value: bytes | None, raw: bool = False) -> Any:
    # Only the separate private column buffer can be absent on a successful
    # read. Missing keys are native errors and an empty receipt is not JSON.
    if not value:
        raise RuntimeError("native library returned an empty protected JSON response")
    return decode_json_response(value, raw)


def _key_dependency_report(result: bytes | None, include_descriptors: bool) -> dict:
    report = decode_json_response(result, False) if result else None
    if not isinstance(report, dict):
        raise RuntimeError("native library did not report managed key dependencies")
    if include_descriptors:
        descriptors = report.get("key_dependencies")
        if not isinstance(descriptors, dict) or not all(
            isinstance(descriptors.get(k), dict) for k in ("file", "field")
        ):
            raise RuntimeError("native library did not report managed key descriptors")
        for role in ("file", "field"):
            digest = descriptors.get(role + "_envelope_sha256")
            if not isinstance(digest, str) or not re.fullmatch("[0-9a-f]{64}", digest):
                raise RuntimeError("native library did not report managed envelope digests")
    else:
        report.pop("key_dependencies", None)
    return report


class ProtectedTable:
    """A named view borrowing its database. Keep the root open while using it."""

    def __init__(self, root: Database, name: str):
        self._root = root
        self._name = encode_text(name)

    def policy(self) -> dict:
        """Return the durable enrollment for a trusted proof issuer."""
        (value,) = protected_call(self._root, "protected_table_policy", self._name, outputs=1)
        return decode_protected_response(value)

    def put(self, proof: str | bytes, key: str | bytes, value: JSONInput, *, private_bytes: bytes = b"") -> None:
        """Write document JSON, or public relational JSON with its separate binary value."""
        if not isinstance(private_bytes, bytes):
            raise TypeError("private_bytes must be bytes")
        protected_call(
            self._root,
            "protected_put",
            self._name,
            encode_text(proof),
            encode_text(key),
            encode_json_input(value),
            private_bytes,
        )

    def _relational_policy(self) -> dict:
        enrollment = self.policy()
        if enrollment.get("relational_schema") is None:
            raise ValueError("protected column operations require a relational table")
        return enrollment["policy"]

    def put_columns(
        self, proof: str | bytes, key: str | bytes, value: JSONInput, *, private_columns: Mapping[str, bytes]
    ) -> None:
        """Write a public row and every enrolled private column as one mutation."""
        policy = self._relational_policy()
        names = policy.get("fields") or [policy["field"]]
        if private_columns.keys() != set(names):
            raise ValueError("private_columns must match the enrolled columns exactly")
        if any(not isinstance(cell, bytes) for cell in private_columns.values()):
            raise TypeError("protected column values must be bytes")
        if "fields" not in policy:
            self.put(proof, key, value, private_bytes=private_columns[names[0]])
            return
        parts = [b"AFPC1"]
        size = len(parts[0])
        for name in names:
            label = name.encode("ascii")
            cell = private_columns[name]
            size += 3 + len(label) + len(cell)
            if size > 64 * 1024:
                raise ValueError("private column payload exceeds the size limit")
            parts.extend((bytes((len(label),)), len(cell).to_bytes(2, "big"), label, cell))
        self.put(proof, key, value, private_bytes=b"".join(parts))

    def get_columns(
        self, proof: str | bytes, key: str | bytes, *, decrypt: bool = False, raw: bool = False
    ) -> tuple[Any, dict[str, bytes] | None]:
        """Return public data and the private columns allowed by the signed proof.

        A trusted issuer may restrict a read to specific policy ordinals with
        sql_projection, including when multiple columns share a decrypt role.
        """
        policy = self._relational_policy()
        row, private = self.get(proof, key, decrypt=decrypt, raw=raw)
        if private is None:
            return row, None
        if "fields" not in policy:
            return row, {policy["field"]: private}
        if not private.startswith(b"AFPC1") or len(private) > 64 * 1024:
            raise ValueError("invalid private column payload")
        values = {}
        offset = 5
        for name in policy["fields"]:
            if offset == len(private):
                break
            label = name.encode("ascii")
            if offset + 3 > len(private):
                raise ValueError("invalid private column payload")
            label_end = offset + 3 + private[offset]
            if label_end > len(private):
                raise ValueError("invalid private column payload")
            if private[offset + 3 : label_end] != label:
                continue
            size = int.from_bytes(private[offset + 1 : offset + 3], "big")
            end = label_end + size
            if end > len(private):
                raise ValueError("invalid private column payload")
            values[name] = private[label_end:end]
            offset = end
        # The native owner authenticates the projection. A strict subset
        # can be valid even for a shared role. Every returned label must
        # still occur exactly once and in policy order.
        if offset != len(private) or not values:
            raise ValueError("invalid private column payload")
        return row, values

    def batch(self, proof: str | bytes, writes: Sequence[WriteLike]) -> None:
        """Atomically insert, replace or delete distinct protected document keys."""
        from ._database import _build_write_intents, _normalize_write

        if len(writes) > 1024:
            raise ValueError("protected document batches accept at most 1024 keys")
        normalized = []
        size = 0
        for write in writes:
            try:
                item = _normalize_write(write)
            except TypeError:
                raise TypeError("expected a WriteIntent or a write tuple") from None
            value_size = 0 if item.delete else len(item.value)
            size += len(encode_text(item.key)) + value_size
            if value_size > 256 * 1024 or size > 16 * 1024 * 1024:
                raise ValueError("protected document batch exceeds the size limit")
            normalized.append(item)
        intents, owners = _build_write_intents(normalized)
        try:
            protected_call(
                self._root, "protected_document_batch", self._name, encode_text(proof), intents, len(normalized)
            )
        finally:
            for owner in owners or ():
                if owner is not None:
                    ctypes.memset(owner, 0, ctypes.sizeof(owner))

    def patch(
        self, proof: str | bytes, key: str | bytes, operations: JSONInput, *, expected_version: int | None = None
    ) -> None:
        """Apply a sequence of scalar transforms to an existing managed document."""
        expected = None
        if expected_version is not None:
            if type(expected_version) is not int or not 0 <= expected_version < 2**64:
                raise ValueError("expected_version must fit in an unsigned 64-bit integer")
            expected = ctypes.c_uint64(expected_version)
        protected_call(
            self._root,
            "protected_document_patch",
            self._name,
            encode_text(proof),
            encode_text(key),
            encode_json_input(operations),
            expected,
        )

    def get_versioned(
        self, proof: str | bytes, key: str | bytes, *, decrypt: bool = False, raw: bool = False
    ) -> tuple[Any, int]:
        """Return a managed document and its native version from one snapshot."""
        version = ctypes.c_uint64()
        (value,) = protected_call(
            self._root,
            "protected_document_get_versioned",
            self._name,
            encode_text(proof),
            encode_text(key),
            decrypt,
            version,
            outputs=1,
        )
        return decode_protected_response(value, raw), version.value

    def get(
        self, proof: str | bytes, key: str | bytes, *, decrypt: bool = False, raw: bool = False
    ) -> tuple[Any, bytes | None]:
        """Return (document or public row, private bytes). Missing keys raise NotFoundError."""
        value, private_bytes = protected_call(
            self._root, "protected_get", self._name, encode_text(proof), encode_text(key), decrypt, outputs=2
        )
        return decode_protected_response(value, raw), private_bytes

    def key_dependencies(self, *, operator_secret: bytes, include_descriptors: bool = False) -> dict:
        """Report the active generation's ciphers and wrapping keys.

        Set include_descriptors to require both authenticated envelope identities
        and the SHA-256 digests of their encoded bytes.
        """
        if not isinstance(operator_secret, bytes):
            raise TypeError("operator_secret must be bytes")
        (result,) = protected_call(self._root, "protected_key_dependencies", self._name, operator_secret, outputs=1)
        return _key_dependency_report(result, include_descriptors)

    def _lifecycle_options(self, timeout_ms: int | None) -> dict[str, int]:
        limit = _copy_limits(timeout_ms, None)
        # An older parser could silently ignore stage_only and publish the file.
        if getattr(self._root._lib, "antfly_db_protected_retired_file", None) is None:
            raise errors.UnsupportedError(
                message="This native library does not support protected lifecycle timeouts or staged file rewraps"
            )
        return limit

    def _bounded_retired_file(
        self, action: str, version: str | None, operator_secret: bytes, timeout_ms: int, digest: bytes | None = None
    ) -> bytes | None:
        if version is not None and not _valid_lifecycle_id(version):
            raise ValueError("version must be None or a nonzero 32-digit lowercase hexadecimal string")
        request = {"action": action, "version": version, **self._lifecycle_options(timeout_ms)}
        if digest is not None:
            request["envelope_sha256"] = digest.hex()
        (result,) = protected_call(
            self._root, "protected_retired_file", self._name, operator_secret, encode_json_input(request), outputs=1
        )
        return result

    def retired_key_dependencies(
        self, version: str | None, *, operator_secret: bytes, timeout_ms: int | None = None
    ) -> dict:
        """Authenticate a retained generation and return its file and field key descriptors.

        Pass a version from file_inventory(), using None for the original unsuffixed file.
        Both historical wrapping keys must be available. Optional timeout_ms
        bounds this call in milliseconds.
        """
        if not isinstance(operator_secret, bytes):
            raise TypeError("operator_secret must be bytes")
        if timeout_ms is None:
            suffix = b"" if version is None else encode_text(version)
            (result,) = protected_call(
                self._root, "protected_retired_key_dependencies", self._name, operator_secret, suffix, outputs=1
            )
        else:
            result = self._bounded_retired_file("dependencies", version, operator_secret, timeout_ms)
        return _key_dependency_report(result, include_descriptors=True)

    def file_inventory(self, *, operator_secret: bytes) -> dict:
        """Reconcile this table's catalog generations with local directory entries."""
        if not isinstance(operator_secret, bytes):
            raise TypeError("operator_secret must be bytes")
        (result,) = protected_call(self._root, "protected_inventory_files", self._name, operator_secret, outputs=1)
        return decode_protected_response(result)

    def verify_retired_file(
        self, version: str | None, *, operator_secret: bytes, timeout_ms: int | None = None
    ) -> None:
        """Authenticate a predecessor and its wrappers, optionally bounded in milliseconds."""
        if not isinstance(operator_secret, bytes):
            raise TypeError("operator_secret must be bytes")
        if timeout_ms is not None:
            result = self._bounded_retired_file("verify", version, operator_secret, timeout_ms)
            if decode_protected_response(result) is not True:
                raise RuntimeError("native library did not verify the retired file")
            return
        suffix = b"" if version is None else encode_text(version)
        protected_call(self._root, "protected_verify_retired_file", self._name, operator_secret, suffix)

    def reclaim_retired_file(
        self,
        version: str | None,
        *,
        envelope_sha256: bytes | None = None,
        operator_secret: bytes,
        timeout_ms: int | None = None,
    ) -> bool:
        """Remove an idle predecessor by digest or a cancelled file rewrap by suffix.

        Optional timeout_ms bounds one attempt. Retry with the same version and digest.
        """
        if not isinstance(operator_secret, bytes):
            raise TypeError("operator_secret must be bytes")
        if envelope_sha256 is not None and (not isinstance(envelope_sha256, bytes) or len(envelope_sha256) != 32):
            raise ValueError("envelope_sha256 must be 32 bytes")
        if timeout_ms is not None:
            result = self._bounded_retired_file("reclaim", version, operator_secret, timeout_ms, envelope_sha256)
            removed = decode_protected_response(result)
            if not isinstance(removed, bool):
                raise RuntimeError("native library did not report retired file removal")
            return removed
        suffix = b"" if version is None else encode_text(version)
        (result,) = protected_call(
            self._root,
            "protected_reclaim_retired_file",
            self._name,
            operator_secret,
            suffix,
            b"" if envelope_sha256 is None else envelope_sha256,
            outputs=1,
        )
        return decode_protected_response(result)

    def rekey_field(
        self,
        operation_id: str,
        expected_file_id: str,
        *,
        file_key_id: str,
        field_key_id: str,
        operator_secret: bytes,
        max_rows: int = 128,
        cancel: bool = False,
        stage_only: bool = False,
        after_rows: int | None = None,
        verified_successor: dict | None = None,
        timeout_ms: int | None = None,
        max_batch_bytes: int | None = None,
    ) -> dict:
        """Copy a bounded page, verify a staged generation, or publish it.

        With stage_only, the active file stays unchanged. Set after_rows to
        the previous rows_copied (zero initially) and keep max_rows stable
        to make a lost copy reply safe to repeat. After a cold
        reopen the response includes staged_file_id. Use that ID and the
        returned rows_copied as the verified_successor for another verification
        or publication. A missing or rolled-back copy then fails closed.
        Optional timeout_ms (1 to 4294967295) and max_batch_bytes (1 to
        2097152 pending key and ciphertext bytes) apply to this call only.
        Cancellation accepts only timeout_ms. If cleanup is deferred, retry
        with the same operation and keys to finish verifying and removing the file.
        """
        if not isinstance(operator_secret, bytes):
            raise TypeError("operator_secret must be bytes")
        request: dict[str, object] = dict(
            operation_id=operation_id,
            expected_file_id=expected_file_id,
            file_key_id=file_key_id,
            field_key_id=field_key_id,
            max_rows=max_rows,
            cancel=cancel,
        )
        if type(max_rows) is not int or not 1 <= max_rows <= 256:
            raise ValueError("max_rows must be an integer from 1 to 256")
        limits = _copy_limits(timeout_ms, max_batch_bytes)
        if (
            type(stage_only) is not bool
            or type(cancel) is not bool
            or (cancel and (stage_only or verified_successor is not None or max_batch_bytes is not None))
        ):
            raise ValueError("invalid staged rekey action")
        if limits:
            request["copy_limits"] = limits
        if stage_only:
            request["stage_only"] = True
        if after_rows is not None:
            if (
                not stage_only
                or verified_successor is not None
                or type(after_rows) is not int
                or not 0 <= after_rows < 2**64
            ):
                raise ValueError("after_rows requires a stage-only copy turn")
            request["after_rows"] = after_rows
        if verified_successor is not None:
            if (
                type(verified_successor) is not dict
                or set(verified_successor) != {"file_id", "rows_copied"}
                or type(verified_successor["file_id"]) is not str
                or type(verified_successor["rows_copied"]) is not int
                or not 0 <= verified_successor["rows_copied"] < 2**64
            ):
                raise ValueError("expected a staged file_id and rows_copied")
            request["verified_successor"] = dict(verified_successor)
        (result,) = protected_call(
            self._root,
            "protected_rekey_field",
            self._name,
            operator_secret,
            encode_json_input(request),
            outputs=1,
        )
        return decode_protected_response(result)

    def rewrap_key(
        self,
        scope: str,
        key_id: str,
        *,
        operator_secret: bytes,
        cancel: bool = False,
        timeout_ms: int | None = None,
        operation_id: str | None = None,
        stage_only: bool = False,
        verified_successor: dict[str, str] | None = None,
        max_file_bytes: int | None = None,
    ) -> bool:
        """Rotate a wrapping key or cancel a file rewrap before cutover.

        For a staged file rewrap, persist a fresh operation_id and use
        stage_only=True to prepare the successor. Supply its version and
        file_envelope_sha256 in verified_successor to recheck that exact
        file with stage_only=True or publish it with stage_only=False.
        Use cancel=True with just the operation and key IDs to abandon it.

        Keep the same IDs on retry. Staging and verification return True.
        A completed publication or cancellation retry returns False.
        Optional timeout_ms bounds one attempt in milliseconds.
        Optional max_file_bytes bounds the file copied or verified in a
        staged operation, including publication.
        """
        if scope not in {"file", "field"} or not isinstance(operator_secret, bytes):
            raise ValueError("specify a file or field scope and an operator secret in bytes")
        if (
            type(stage_only) is not bool
            or type(cancel) is not bool
            or (cancel and (scope != "file" or stage_only or verified_successor is not None))
        ):
            raise ValueError("invalid staged rewrap action")
        request: dict[str, Any] = {"scope": scope, "key_id": key_id}
        if operation_id is not None or stage_only or verified_successor is not None:
            if scope != "file" or not _valid_lifecycle_id(operation_id):
                raise ValueError("a staged file rewrap requires a nonzero 32-digit lowercase hexadecimal operation_id")
            request["operation_id"] = operation_id
            if stage_only:
                request["stage_only"] = True
            if verified_successor is not None:
                if (
                    type(verified_successor) is not dict
                    or set(verified_successor) != {"version", "file_envelope_sha256"}
                    or not _valid_lifecycle_id(verified_successor["version"])
                    or type(verified_successor["file_envelope_sha256"]) is not str
                    or not re.fullmatch("[0-9a-f]{64}", verified_successor["file_envelope_sha256"])
                ):
                    raise ValueError("expected a verified_successor with a file version and file_envelope_sha256")
                request["verified_successor"] = dict(verified_successor)
            elif not stage_only and not cancel:
                raise ValueError("publishing a staged file rewrap requires verified_successor")
        if max_file_bytes is not None:
            if operation_id is None or cancel or type(max_file_bytes) is not int or not 0 < max_file_bytes < 2**64:
                raise ValueError("max_file_bytes requires a staged file rewrap and a positive uint64 limit")
            request["max_file_bytes"] = max_file_bytes
        if cancel:
            request["cancel"] = True
        if timeout_ms is not None or operation_id is not None:
            request.update(self._lifecycle_options(timeout_ms))
        (result,) = protected_call(
            self._root,
            "protected_rewrap_key",
            self._name,
            operator_secret,
            encode_json_input(request),
            outputs=1,
        )
        changed = decode_protected_response(result)
        if (timeout_ms is not None or operation_id is not None) and not isinstance(changed, bool):
            raise RuntimeError("native library did not report key rewrap status")
        return changed

    def delete(self, proof: str | bytes, key: str | bytes) -> None:
        protected_call(self._root, "protected_delete", self._name, encode_text(proof), encode_text(key))

    def select(
        self,
        proof: str | bytes,
        sql: str,
        parameters: Sequence[Any] = (),
        *,
        decrypt: bool = False,
        raw: bool = False,
    ) -> Any:
        """Query public columns, or opt in to authorized private columns with decrypt=True.

        The signed read proof must grant decryption. Its column projection
        also restricts filters and expressions. Direct bytea results use
        PostgreSQL hexadecimal text. EXPLAIN ANALYZE returns a single plan
        row with the measured work for a permitted SELECT. Treat returned
        data as plaintext.
        """
        if not isinstance(decrypt, bool):
            raise TypeError("decrypt must be a bool")
        (value,) = protected_call(
            self._root,
            "protected_select_decrypted_json" if decrypt else "protected_select_json",
            self._name,
            encode_text(proof),
            encode_text(sql),
            encode_json_input(list(parameters)),
            outputs=1,
        )
        return decode_protected_response(value, raw)
