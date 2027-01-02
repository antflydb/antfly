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

"""The embedded Antfly database handle.

Threading model (see zig/CAPI.md "Thread Safety" and go/pkg/embedded's DB): a
Database is safe for concurrent use by multiple threads. libantfly runs in
serialized threading mode: Lite calls queue on their connection
behind each other instead of failing with Busy, and schema/index changes
wait for in-flight calls. close() waits for in-flight calls on other threads
to finish; calls made after close() raise InvalidArgumentError, mirroring
the C ABI's own antfly_db_close contract.

The handle is guarded with a counting condition variable rather than a plain
lock so that multiple threads may enter the native API: ctypes releases the
GIL for the duration of a foreign call, and libantfly itself does the real
serialization/queueing internally.
"""

from __future__ import annotations

import ctypes
import enum
import os
import re
import struct
import threading
from collections.abc import Iterator, Sequence
from contextlib import contextmanager
from dataclasses import dataclass
from typing import Any

from . import _ffi, errors
from ._json import JSONInput, decode_json_response, encode_json_input, encode_text
from ._protected import ProtectedTable, _copy_limits, decode_protected_response, protected_call

__all__ = [
    "TxnStatus",
    "TxnID",
    "WriteIntent",
    "GraphDirection",
    "Database",
]


class TxnStatus(enum.IntEnum):
    """A transaction intent lifecycle state (antfly_txn_status)."""

    PENDING = 0
    COMMITTED = 1
    ABORTED = 2


class OutcomeReceiptStatus(enum.IntEnum):
    """The resolved outcome of an ANTFLY_OUTCOME_UNKNOWN write receipt."""

    APPLIED = 1
    NOT_APPLIED = 2


class GraphDirection(enum.IntEnum):
    """Graph edge traversal direction, as used by edges()/neighbors()."""

    OUT = 0
    IN = 1
    BOTH = 2


TxnID = bytes
"""A 16-byte transaction identifier used by the C ABI."""


@dataclass
class WriteIntent:
    """A single key/value write or delete in a Lite batch."""

    key: str
    value: Any = b""
    """Document bytes, a str (UTF-8), or any JSON-serializable value."""
    delete: bool = False


WriteLike = WriteIntent | tuple


def _normalize_write(write: WriteLike) -> WriteIntent:
    if isinstance(write, WriteIntent):
        if write.delete or isinstance(write.value, bytes):
            return write
        return WriteIntent(key=write.key, value=_coerce_value(write.value), delete=False)
    if isinstance(write, tuple):
        if len(write) == 2:
            key, value = write
            return WriteIntent(key=key, value=_coerce_value(value))
        if len(write) == 3:
            key, value, delete = write
            return WriteIntent(key=key, value=_coerce_value(value), delete=bool(delete))
    raise TypeError(f"unsupported write intent: {write!r}")


def _coerce_value(value: Any) -> bytes:
    if isinstance(value, bytes | bytearray):
        return bytes(value)
    if isinstance(value, str):
        return value.encode("utf-8")
    return encode_json_input(value)


_BATCH_WIRE_MAGIC = 0x41464257  # "AFBW"
_BATCH_WIRE_VERSION = 1
_BATCH_WIRE_SYNC_LEVEL_TAGS = {
    "propose": 0,
    "write": 1,
    "full_text": 2,
    "enrichments": 3,
    "full_index": 4,
}


def encode_batch_wire(writes: Sequence[WriteLike], sync_level: str = "write") -> bytes:
    """Build the binary payload `Database.batch_wire`/`antfly_db_batch_wire`
    decodes: writes and deletes (split on each normalized write's `delete`
    flag) plus a sync level, length-prefixed and little-endian, matching
    `capi/batch_wire.zig` exactly. No JSON is produced or parsed, and the
    server-side decode is zero-copy."""
    try:
        tag = _BATCH_WIRE_SYNC_LEVEL_TAGS[sync_level]
    except KeyError:
        raise ValueError(f"unknown sync level: {sync_level!r}") from None
    normalized = [_normalize_write(w) for w in writes]
    inserts = [w for w in normalized if not w.delete]
    deletes = [w for w in normalized if w.delete]
    parts = [struct.pack("<IHBBII", _BATCH_WIRE_MAGIC, _BATCH_WIRE_VERSION, tag, 0, len(inserts), len(deletes))]
    for w in inserts:
        key = w.key.encode("utf-8")
        value = w.value if isinstance(w.value, bytes) else _coerce_value(w.value)
        parts.append(struct.pack("<I", len(key)))
        parts.append(key)
        parts.append(struct.pack("<I", len(value)))
        parts.append(value)
    for w in deletes:
        key = w.key.encode("utf-8")
        parts.append(struct.pack("<I", len(key)))
        parts.append(key)
    return b"".join(parts)


def _validate_txn_id(txn_id: TxnID) -> bytes:
    if not isinstance(txn_id, bytes | bytearray) or len(txn_id) != 16:
        raise TypeError("txn_id must be 16 bytes")
    return bytes(txn_id)


class Database:
    """An embedded Antfly database handle.

    Do not construct directly; use the module-level create()/open()/
    open_readonly()/open_status_only()/open_hosted()/create_hosted().
    """

    def __init__(self, handle: int) -> None:
        self._lib = _ffi.get_lib()
        self._handle: int | None = handle
        self._owner: Database | None = None
        self._lock = threading.Lock()
        self._cond = threading.Condition(self._lock)
        self._active = 0
        self._closing = False
        self._closed = False

    # -- handle lifecycle -------------------------------------------------

    def __enter__(self) -> Database:
        return self

    def __exit__(self, *exc_info: object) -> None:
        self.close()

    def __del__(self) -> None:
        try:
            self.close()
        except Exception:
            pass

    def _acquire(self) -> int:
        with self._cond:
            # `_closing` (not just `_closed`) must be checked here: once a
            # close() has started, no new call may begin, or a steady stream
            # of new callers could keep `_active` above zero forever and
            # starve the closer's wait loop below (a classic
            # readers-writer-lock starvation bug). Rejecting immediately
            # once closing has started guarantees `_active` only decreases
            # from this point on, mirroring Go's sync.RWMutex, which blocks
            # new RLock()s once a Lock() is pending.
            if self._closing or self._handle is None:
                raise errors.InvalidArgumentError()
            self._active += 1
            return self._handle

    def _release(self) -> None:
        with self._cond:
            self._active -= 1
            if self._active == 0:
                self._cond.notify_all()

    def close(self) -> None:
        """Release the embedded database handle, waiting for in-flight
        calls on other threads to finish first. Safe to call more than once
        and concurrently."""
        with self._cond:
            if self._closing or self._closed:
                while not self._closed:
                    self._cond.wait()
                return
            self._closing = True
            while self._active > 0:
                self._cond.wait()
            handle = self._handle
            self._handle = None
            self._closed = True
            self._cond.notify_all()
        if handle is not None:
            self._lib.antfly_db_close(ctypes.c_void_p(handle))

    def open_table(self, name: str) -> Database:
        """Open a table-scoped document/schema/index/enrichment handle.

        Close the table before dropping it. Database close invalidates all
        table handles; a table handle cannot execute database-level SQL.
        """
        handle = self._acquire()
        try:
            out = ctypes.c_void_p()
            encoded = encode_text(name)
            name_slice, owner = _ffi.make_slice(encoded)
            errors.raise_for_code(
                self._lib.antfly_db_open_table(ctypes.c_void_p(handle), name_slice, ctypes.byref(out))
            )
            if out.value is None:
                raise errors.InternalError(message="antfly_db_open_table returned ANTFLY_OK with a null handle")
            table = Database(out.value)
            table._owner = self
            return table
        finally:
            self._release()

    # -- low-level call helpers --------------------------------------------

    def _read_buffer(self, fn, *, owns_error_buffer: bool = False) -> bytes:
        handle = self._acquire()
        try:
            out = _ffi.AntflyBuffer()
            code = fn(ctypes.c_void_p(handle), ctypes.byref(out))
            try:
                errors.raise_for_code(code)
            finally:
                # Capture thread-local detail before freeing any owned diagnostic.
                if owns_error_buffer and code != errors.OK and out.ptr:
                    self._lib.antfly_buffer_free(ctypes.byref(out))
            return _ffi.take_buffer(out)
        finally:
            self._release()

    def _with_input(self, fn, data: bytes) -> None:
        handle = self._acquire()
        try:
            sl = _ffi.borrow_slice(data)
            errors.raise_for_code(fn(ctypes.c_void_p(handle), sl))
        finally:
            self._release()

    def _with_input_output(self, fn, data: bytes) -> bytes:
        handle = self._acquire()
        try:
            sl = _ffi.borrow_slice(data)
            out = _ffi.AntflyBuffer()
            errors.raise_for_code(fn(ctypes.c_void_p(handle), sl, ctypes.byref(out)))
            return _ffi.take_buffer(out)
        finally:
            self._release()

    def _json_read(self, fn, *, raw: bool) -> Any:
        return decode_json_response(self._read_buffer(fn), raw)

    def _json_call(self, fn, request: JSONInput, *, raw: bool) -> Any:
        data = self._with_input_output(fn, encode_json_input(request))
        return decode_json_response(data, raw)

    def sql(self, statement: str, parameters: Sequence[Any] = ()) -> Any:
        from ._sql import call

        data, keep = _ffi.make_slice(encode_json_input({"statement": statement, "parameters": list(parameters)}))
        return call(self, self._lib.antfly_db_sql_json, data)

    def sql_session(self):
        from ._sql import SQLSession

        return SQLSession(self)

    def graph_catalog_json(self, request: JSONInput, *, raw: bool = False) -> Any:
        """Get/list/put/drop a graph; replacements require expected_revision."""
        return self._graph_call(None, request, raw=raw)

    def cypher_json(self, graph: str, request: JSONInput, *, raw: bool = False) -> Any:
        """Execute Cypher with lossless tagged values and typed parameters."""
        return self._graph_call(graph, request, raw=raw)

    def graph_write_status(self, transaction_id: str, *, raw: bool = False) -> Any:
        """Reconcile a durable receipt without replaying the graph statement."""
        handle = self._acquire()
        try:
            data, _keep = _ffi.make_slice(encode_text(transaction_id))
            out = _ffi.AntflyBuffer()
            native_call = getattr(self._lib, "antfly_db_graph_write_status_json", None)
            if native_call is None:
                raise errors.UnsupportedError(message="This native library does not expose graph write receipts")
            code = native_call(ctypes.c_void_p(handle), data, ctypes.byref(out))
            body = _ffi.take_buffer(out)
            if code:
                diagnostic = decode_json_response(body, False) if body else None
                if isinstance(diagnostic, dict) and "code" in diagnostic:
                    raise errors.GraphError(code, diagnostic)
                errors.raise_for_code(code)
            return decode_json_response(body, raw)
        finally:
            self._release()

    def _graph_call(self, graph: str | None, request: JSONInput, *, raw: bool) -> Any:
        handle = self._acquire()
        try:
            request_slice, _request_keep = _ffi.make_slice(encode_json_input(request))
            out = _ffi.AntflyBuffer()
            native_call = getattr(
                self._lib, "antfly_db_graph_catalog_json" if graph is None else "antfly_db_cypher_json", None
            )
            if native_call is None:
                raise errors.UnsupportedError(message="This native library does not expose Cypher graphs")
            if graph is None:
                code = native_call(ctypes.c_void_p(handle), request_slice, ctypes.byref(out))
            else:
                graph_slice, _graph_keep = _ffi.make_slice(encode_text(graph))
                code = native_call(ctypes.c_void_p(handle), graph_slice, request_slice, ctypes.byref(out))
            data = _ffi.take_buffer(out)
            if code:
                diagnostic = decode_json_response(data, False) if data else None
                if isinstance(diagnostic, dict) and "code" in diagnostic:
                    raise errors.GraphError(code, diagnostic)
                errors.raise_for_code(code)
            return decode_json_response(data, raw)
        finally:
            self._release()

    def sql_cursor(self, statement: str, parameters: Sequence[Any] = ()):
        from ._sql import SQLCursor

        return SQLCursor(self, statement, parameters)

    def create_table(self, name: str, schema: JSONInput) -> None:
        handle = self._acquire()
        try:
            table, keep_table = _ffi.make_slice(encode_text(name))
            data, keep_data = _ffi.make_slice(encode_json_input(schema))
            errors.raise_for_code(self._lib.antfly_db_create_table_json(ctypes.c_void_p(handle), table, data))
        finally:
            self._release()

    def configure_protected_tables(self, options: JSONInput, *, signing_secret: bytes) -> None:
        """Mount trusted keyrings and proof authority for named managed tables on this directory root."""
        if not isinstance(signing_secret, bytes):
            raise TypeError("signing_secret must be bytes")
        protected_call(self, "set_protected_table_authority", encode_json_input(options), signing_secret)

    def set_protected_table_revisions(self, auth_revision: int, catalog_epoch: int) -> None:
        """Advance the authenticated principal revision and SQL grant epoch supplied by the host."""
        for revision in (auth_revision, catalog_epoch):
            if not isinstance(revision, int) or not 1 <= revision < 2**64:
                raise ValueError("authorization revisions must be positive uint64 values")
        protected_call(self, "set_protected_table_revisions", auth_revision, catalog_epoch)

    def pending_plaintext_migrations(self, *, operator_secret: bytes) -> list[dict[str, Any]]:
        """Discover authenticated reservations without opening pending files."""
        if not isinstance(operator_secret, bytes):
            raise TypeError("operator_secret must be bytes")
        (result,) = protected_call(self, "protected_pending_migrations", operator_secret, outputs=1)
        return decode_protected_response(result)

    def cancel_plaintext_copy(self, name: str, *, file_id: str, operator_secret: bytes) -> None:
        """Discard an interrupted, unverified import and release the reserved name.

        Supply the exact file_id from pending_plaintext_migrations. Retry with
        that same ID if cleanup was interrupted. Verified jobs cannot be cancelled.
        The plaintext source is never opened or removed by this method.
        """
        if not isinstance(operator_secret, bytes):
            raise TypeError("operator_secret must be bytes")
        protected_call(
            self,
            "protected_cancel_plaintext_copy",
            encode_text(name),
            operator_secret,
            encode_text(file_id),
        )

    def finish_plaintext_migration(
        self,
        name: str,
        schema: JSONInput,
        *,
        reservation: dict[str, Any],
        operator_secret: bytes,
        publish: bool,
        timeout_ms: int | None = None,
    ) -> dict[str, Any]:
        """Recheck the exact verified reservation, optionally publishing it.

        Keep the approved pending_plaintext_migrations entry across retries.
        This call cannot initiate another import. After an uncertain publish,
        first inspect the active file identity and the pending reservations.
        """
        if not isinstance(operator_secret, bytes):
            raise TypeError("operator_secret must be bytes")
        if type(publish) is not bool:
            raise TypeError("publish must be a boolean")
        if (
            not isinstance(reservation, dict)
            or reservation.get("table") != name
            or reservation.get("state") != "verified"
        ):
            raise ValueError("expected a verified reservation for this table")
        request: dict[str, Any] = {"publish": publish, **_copy_limits(timeout_ms, None)}
        for field, minimum in (("table_id", 1), ("rows", 0)):
            number = reservation.get(field)
            if type(number) is not int or not minimum <= number < 2**64:
                raise ValueError(f"invalid migration {field}")
            request[field] = number
        for field in ("file_id", "stage_id", "operation_id", "file_sha256", "source_sha256"):
            value = reservation.get(field)
            length = 64 if field.endswith("_sha256") else 32
            if field == "operation_id" and value is None and field in reservation:
                request[field] = None
                continue
            if not isinstance(value, str) or len(value) != length or not re.fullmatch("[0-9a-f]+", value):
                raise ValueError(f"invalid migration {field}")
            request[field] = value
        (receipt,) = protected_call(
            self,
            "protected_finish_plaintext",
            encode_text(name),
            operator_secret,
            encode_json_input(schema),
            encode_json_input(request),
            outputs=1,
        )
        return decode_protected_response(receipt)

    def migrate_plaintext_table(
        self,
        name: str,
        schema: JSONInput,
        *,
        source: str,
        source_sha256: str,
        operator_secret: bytes,
        stage_only: bool = False,
        max_rows: int | None = None,
        after_rows: int = 0,
        operation_id: str | None = None,
        timeout_ms: int | None = None,
        max_batch_bytes: int | None = None,
    ) -> dict[str, Any]:
        """Import a single-table Lite file or .afb export into a new protected table.

        Supply the trusted SHA-256 hex digest of the closed source file.
        The source is retained. The returned receipt identifies the installed
        file, verified row count and source digest. With stage_only=True
        the catalog reserves the name without serving it. Repeat with the
        same schema and digest after an interruption. A copying job requires
        the unchanged source. A verified job can publish with it unmounted.
        The receipt includes resumed_rows from the last saved copy cursor.
        For a bounded stage, use a fresh random 32-character lowercase hex
        operation_id, max_rows and the last acknowledged after_rows.
        Optional timeout_ms (1 to 4294967295) and max_batch_bytes (1 to
        2097152 pending key and ciphertext bytes) apply to one bounded window.
        Retry the same window after a lost reply. Only verified=True confirms
        the closed candidate passed the complete source comparison.
        """
        if not isinstance(operator_secret, bytes):
            raise TypeError("operator_secret must be bytes")
        operation = "protected_stage_plaintext" if stage_only else "protected_migrate_plaintext"
        window = ()
        limits = _copy_limits(timeout_ms, max_batch_bytes)
        if type(after_rows) is not int or not 0 <= after_rows < 2**64:
            raise ValueError("invalid after_rows")
        if max_rows is not None:
            if stage_only is not True or type(max_rows) is not int or not 1 <= max_rows <= 256:
                raise ValueError("max_rows requires a bounded stage of 1 to 256 rows")
            operation = "protected_stage_plaintext_page"
            if (
                not isinstance(operation_id, str)
                or not re.fullmatch(r"[0-9a-f]{32}", operation_id)
                or int(operation_id, 16) == 0
            ):
                raise ValueError("invalid bounded migration operation_id")
            request: dict[str, object] = {"operation_id": operation_id, "max_rows": max_rows, "after_rows": after_rows}
            if limits:
                request["copy_limits"] = limits
            window = (encode_json_input(request),)
        elif after_rows or operation_id is not None:
            raise ValueError("after_rows and operation_id require max_rows")
        elif limits:
            raise ValueError("copy limits require max_rows")
        (receipt,) = protected_call(
            self,
            operation,
            encode_text(name),
            operator_secret,
            encode_json_input(schema),
            encode_text(source),
            encode_text(source_sha256),
            *window,
            outputs=1,
        )
        return decode_protected_response(receipt)

    def protected_table(self, name: str) -> ProtectedTable:
        """Access an enrolled table by name. Each data operation accepts its own signed proof."""
        return ProtectedTable(self, name)

    def drop_table(self, name: str) -> None:
        self._with_input(self._lib.antfly_db_drop_table, encode_text(name))

    def list_tables(self) -> list[str]:
        return self._json_read(self._lib.antfly_db_list_tables_json, raw=False)

    # -- status / capabilities / maintenance -------------------------------

    def status(self, *, raw: bool = False) -> Any:
        return self._json_read(self._lib.antfly_db_status_json, raw=raw)

    def capabilities(self, *, raw: bool = False) -> Any:
        return self._json_read(self._lib.antfly_db_capabilities_json, raw=raw)

    def replay_generated_enrichments(self, *, raw: bool = False) -> Any:
        return self._json_read(self._lib.antfly_db_replay_generated_enrichments_json, raw=raw)

    def pending_work_stats(self, *, raw: bool = False) -> Any:
        return self._json_read(self._lib.antfly_db_pending_work_stats_json, raw=raw)

    def artifact_origin_counts(self, from_key: str = "", limit: int = 1000, *, raw: bool = False) -> Any:
        """Per-enrichment output counts by origin (seeded, generated, external,
        pending) over at most ``limit`` documents from ``from_key``. Page with
        the response's ``next`` key until it is None and sum the counts."""
        fn = getattr(self._lib, "antfly_db_artifact_origin_counts_json", None)
        if fn is None:
            raise errors.UnsupportedError(message="This native library does not expose artifact origin counts")
        if not 1 <= limit <= 100_000:
            raise errors.InvalidArgumentError(message="limit must be between 1 and 100000")
        data = self._with_input_output(
            lambda handle, sl, out: fn(handle, sl, ctypes.c_uint32(limit), out), encode_text(from_key)
        )
        return decode_json_response(data, raw)

    def run_until_idle(self) -> None:
        """Drain pending enrichment and index work.

        Retired index cleanup runs separately. See :meth:`add_index` for
        same-name recreation after a delete.
        """
        handle = self._acquire()
        try:
            errors.raise_for_code(self._lib.antfly_db_run_until_idle(ctypes.c_void_p(handle)))
        finally:
            self._release()

    def run_until_idle_status(self, *, raw: bool = False) -> Any:
        """Drain pending enrichment and index work, returning the post-drain
        pending-work readiness document."""
        # A failed drain can also transfer an owned pending-work diagnostic.
        data = self._read_buffer(self._lib.antfly_db_run_until_idle_json, owns_error_buffer=True)
        return decode_json_response(data, raw)

    def check(self, *, raw: bool = False) -> Any:
        return self._json_read(self._lib.antfly_lite_check_json, raw=raw)

    def vacuum(self, *, raw: bool = False) -> Any:
        return self._json_read(self._lib.antfly_lite_vacuum_json, raw=raw)

    def compact(self, *, raw: bool = False) -> Any:
        return self._json_read(self._lib.antfly_lite_compact_json, raw=raw)

    def copy_stable_snapshot(self, dest_path: str, replace: bool = False, *, raw: bool = False) -> Any:
        if not str(dest_path).endswith(".aflite"):
            raise errors.InvalidArgumentError()
        handle = self._acquire()
        try:
            out = _ffi.AntflyBuffer()
            code = self._lib.antfly_lite_copy_stable_snapshot_json(
                ctypes.c_void_p(handle), _ffi.path_to_bytes(dest_path), ctypes.c_bool(replace), ctypes.byref(out)
            )
            errors.raise_for_code(code)
            return decode_json_response(_ffi.take_buffer(out), raw)
        finally:
            self._release()

    # -- backup / import ----------------------------------------------------

    @contextmanager
    def _backup_view(self, tables: list[str] | None) -> Iterator[memoryview]:
        handle = self._acquire()
        try:
            out = _ffi.AntflyBuffer()
            if tables is None:
                code = self._lib.antfly_db_backup(ctypes.c_void_p(handle), ctypes.byref(out))
            else:
                scope = _ffi.borrow_slice(encode_json_input({"tables": tables}))
                code = self._lib.antfly_db_backup_json(ctypes.c_void_p(handle), scope, ctypes.byref(out))
            errors.raise_for_code(code)
            with _ffi.sensitive_buffer(out) as view:
                yield view
        finally:
            self._release()

    def backup(self, *, tables: list[str] | None = None) -> bytes:
        """Return a portable archive for either storage kind.

        ``tables`` explicitly scopes named tables; default is always included.
        Full backups fail if any table is unavailable, without omitting data.
        """
        with self._backup_view(tables) as view:
            return bytes(view)

    def import_backup(self, backup: bytes) -> None:
        """Import a portable Antfly backup archive into this empty
        database. OutcomeUnknownError means the live handle adopted the
        imported generation, but crash durability could not be confirmed;
        inspect the handle and do not retry automatically."""
        self._with_input(self._lib.antfly_db_import_backup, bytes(backup))

    def backup_to_file(
        self,
        path: str | os.PathLike[str],
        *,
        keyring: str | os.PathLike[str] | None = None,
        tables: list[str] | None = None,
    ) -> None:
        """Write a portable backup, including named tables unless scoped.

        With a keyring, stream to a new .afe file under an independent archive key.
        Plaintext .afb exports may replace an earlier backup. Older libraries
        without antfly_db_backup_file require a new destination.
        """
        destination = _archive_path(path)
        options = _ffi.borrow_slice(encode_json_input({"tables": tables} if tables is not None else {}))
        if keyring is None:
            if not destination.endswith(b".afb"):
                raise errors.InvalidArgumentError()
            export = getattr(self._lib, "antfly_db_backup_file", None)
            if export is None:
                # Older libraries can only return an owned archive buffer.
                with self._backup_view(tables) as view:
                    _write_new_archive(os.fsdecode(destination), view)
                return
            args = (destination, options)
        else:
            if not destination.endswith(b".afe"):
                raise errors.InvalidArgumentError()
            export = getattr(self._lib, "antfly_db_backup_encrypted_file", None)
            if export is None:
                raise errors.UnsupportedError(message="This native library lacks encrypted database archives")
            args = (destination, _archive_path(keyring), options)
        handle = self._acquire()
        try:
            errors.raise_for_code(export(ctypes.c_void_p(handle), *args))
        finally:
            self._release()

    def import_backup_file(
        self,
        path: str | os.PathLike[str],
        *,
        source_sha256: str | None = None,
    ) -> None:
        """Stream a plaintext .afb into this empty, writable database.

        The mounted destination retains its storage encryption. A trusted
        source_sha256 pins all archive bytes, including the trailing checksum.
        A failed integrity check leaves the generation unpublished. Inspect
        an unknown durability outcome before attempting another restore.
        """
        archive = _archive_path(path)
        if not archive.endswith(b".afb"):
            raise errors.InvalidArgumentError()
        pin = _archive_pin(source_sha256)
        restore = getattr(self._lib, "antfly_db_import_backup_file", None)
        if restore is None:
            raise errors.UnsupportedError(message="This native library lacks antfly_db_import_backup_file")
        handle = self._acquire()
        try:
            errors.raise_for_outcome_code(restore(ctypes.c_void_p(handle), archive, pin))
        finally:
            self._release()

    def import_encrypted_file(
        self,
        path: str | os.PathLike[str],
        *,
        keyring: str | os.PathLike[str],
        staging_dir: str | os.PathLike[str] | None = None,
        source_sha256: str | None = None,
    ) -> None:
        """Authenticate a .afe archive and import it into this empty database.

        The native reader streams into an unpublished generation of this database.
        source_sha256 pins the entire AFE file, including the wrapping envelope,
        to a trusted SHA-256 hex digest. Older libraries cannot verify a pin.
        """
        archive = _archive_path(path)
        if not archive.endswith(b".afe"):
            raise errors.InvalidArgumentError()
        keys = _archive_path(keyring)
        staging = _archive_path(staging_dir) if staging_dir is not None else None
        symbol = "antfly_db_import_encrypted_file"
        extra: tuple[_ffi.AntflySlice, ...] = ()
        if source_sha256 is not None:
            symbol += "_pinned"
            extra = (_archive_pin(source_sha256),)
        restore = getattr(self._lib, symbol, None)
        if restore is None:
            raise errors.UnsupportedError(message=f"This native library lacks {symbol}")
        handle = self._acquire()
        try:
            errors.raise_for_outcome_code(
                restore(
                    ctypes.c_void_p(handle),
                    archive,
                    keys,
                    staging,
                    *extra,
                )
            )
        finally:
            self._release()

    # -- data ---------------------------------------------------------------

    def batch(self, writes: Sequence[WriteLike], timestamp: int) -> None:
        """Apply write intents at `timestamp` (nanoseconds since epoch)."""
        normalized = [_normalize_write(w) for w in writes]
        handle = self._acquire()
        try:
            c_writes, _keep = _build_write_intents(normalized)
            code = self._lib.antfly_db_batch(
                ctypes.c_void_p(handle),
                c_writes,
                ctypes.c_size_t(len(normalized)),
                None,
                ctypes.c_size_t(0),
                ctypes.c_uint64(timestamp),
                ctypes.c_uint8(0),
            )
            errors.raise_for_outcome_code(code)
        finally:
            self._release()

    def batch_json(self, request: JSONInput, *, raw: bool = False) -> Any:
        """Apply a public Antfly batch request (e.g. {"inserts": {...},
        "deletes": [...]}).

        An OutcomeUnknownError carries the write's `outcome_receipt`."""
        handle = self._acquire()
        try:
            sl, _keep = _ffi.make_slice(encode_json_input(request))
            out = _ffi.AntflyBuffer()
            errors.raise_for_outcome_code(
                self._lib.antfly_db_batch_json(ctypes.c_void_p(handle), sl, ctypes.byref(out))
            )
            data = _ffi.take_buffer(out)
        finally:
            self._release()
        return decode_json_response(data, raw)

    def batch_wire(self, payload: bytes, *, raw: bool = False) -> Any:
        """Apply a batch encoded in the binary wire format `encode_batch_wire`
        builds (writes, deletes, and a sync level; see `capi/batch_wire.zig`
        and the public C header), with no per-field JSON parsing. Returns the
        same JSON batch result as `batch_json`.

        An OutcomeUnknownError carries the write's `outcome_receipt`."""
        native_call = getattr(self._lib, "antfly_db_batch_wire", None)
        if native_call is None:
            raise errors.UnsupportedError(message="This native library does not expose the binary batch format")
        handle = self._acquire()
        try:
            sl, _keep = _ffi.make_slice(bytes(payload))
            out = _ffi.AntflyBuffer()
            errors.raise_for_outcome_code(native_call(ctypes.c_void_p(handle), sl, ctypes.byref(out)))
            data = _ffi.take_buffer(out)
        finally:
            self._release()
        return decode_json_response(data, raw)

    def outcome_receipt_status(self, receipt: str) -> OutcomeReceiptStatus:
        """Resolve an outcome receipt from an OutcomeUnknownError (or a
        SQLStateError's `outcome_receipt`) on any handle for the same database.

        Raises StalledError while the uncertain commit is not reconciled yet:
        retry on a Lite database; for a directory database, close the issuing
        handle and reopen first.
        """
        handle = self._acquire()
        try:
            sl, _keep = _ffi.make_slice(encode_text(receipt))
            status = ctypes.c_uint8(0)
            errors.raise_for_code(
                self._lib.antfly_db_outcome_receipt_status(ctypes.c_void_p(handle), sl, ctypes.byref(status))
            )
            return OutcomeReceiptStatus(status.value)
        finally:
            self._release()

    def forget_outcome_receipt(self, receipt: str) -> None:
        """Remove a resolved receipt's durable marker; afterwards the receipt
        can no longer be resolved."""
        self._with_input(self._lib.antfly_db_outcome_receipt_forget, encode_text(receipt))

    def lookup(self, key: str, *, raw: bool = False) -> Any:
        data = self._with_input_output(self._lib.antfly_db_lookup_json, encode_text(key))
        return decode_json_response(data, raw)

    def get_raw(self, key: str) -> bytes:
        """Return the raw stored bytes for `key` (not JSON-decoded)."""
        return self._with_input_output(self._lib.antfly_db_get_raw, encode_text(key))

    def get_schema(self, *, raw: bool = False) -> Any:
        return self._json_read(self._lib.antfly_db_get_schema_json, raw=raw)

    def set_schema(self, schema: JSONInput) -> None:
        self._with_input(self._lib.antfly_db_set_schema_json, encode_json_input(schema))

    def scan(self, request: JSONInput, *, raw: bool = False) -> Any:
        return self._json_call(self._lib.antfly_db_scan_json, request, raw=raw)

    def stats(self, *, raw: bool = False) -> Any:
        return self._json_read(self._lib.antfly_db_stats_json, raw=raw)

    def search(self, request: JSONInput, *, raw: bool = False) -> Any:
        return self._json_call(self._lib.antfly_db_search_json, request, raw=raw)

    def dense_search_wire(self, request: bytes) -> bytes:
        """Execute a packed dense-vector wire search request. Wire format,
        not JSON: always returns raw bytes."""
        return self._with_input_output(self._lib.antfly_db_search_dense_wire, bytes(request))

    def text_match_wire(self, request: bytes) -> bytes:
        return self._with_input_output(self._lib.antfly_db_search_text_match_wire, bytes(request))

    def text_term_wire(self, request: bytes) -> bytes:
        return self._with_input_output(self._lib.antfly_db_search_text_term_wire, bytes(request))

    def text_match_phrase_wire(self, request: bytes) -> bytes:
        return self._with_input_output(self._lib.antfly_db_search_text_match_phrase_wire, bytes(request))

    def aggregate_hits(self, request: JSONInput, *, raw: bool = False) -> Any:
        return self._json_call(self._lib.antfly_db_aggregate_hits_json, request, raw=raw)

    def lookup_artifact(self, artifact_id_b64: str, *, raw: bool = False) -> Any:
        data = self._with_input_output(self._lib.antfly_db_lookup_artifact_json, encode_text(artifact_id_b64))
        return decode_json_response(data, raw)

    def extract_enrichments(self, request: JSONInput, *, raw: bool = False) -> Any:
        return self._json_call(self._lib.antfly_db_extract_enrichments_json, request, raw=raw)

    def compute_enrichments(self, request: JSONInput, *, raw: bool = False) -> Any:
        return self._json_call(self._lib.antfly_db_compute_enrichments_json, request, raw=raw)

    # -- indexes / enrichments -----------------------------------------------

    def list_indexes(self, *, raw: bool = False) -> Any:
        return self._json_read(self._lib.antfly_db_list_indexes_json, raw=raw)

    def render_resolver_key(self, resolver: str, mention: JSONInput, *, raw: bool = False) -> Any:
        """Render a durable resolver template and follow its explicit key aliases.

        Returns minted_key, key, table and config_generation. No writes or ANN search.
        """
        handle = self._acquire()
        try:
            name, keep_name = _ffi.make_slice(encode_text(resolver))
            data, keep_data = _ffi.make_slice(encode_json_input(mention))
            out = _ffi.AntflyBuffer()
            errors.raise_for_code(
                self._lib.antfly_db_render_resolver_key_json(ctypes.c_void_p(handle), name, data, ctypes.byref(out))
            )
            return decode_json_response(_ffi.take_buffer(out), raw)
        finally:
            self._release()

    def memory(self, space: str, request: JSONInput, *, raw: bool = False) -> Any:
        """Execute native memory policy with an action/body/idempotency envelope."""
        handle = self._acquire()
        try:
            name, keep_name = _ffi.make_slice(encode_text(space))
            data, keep_data = _ffi.make_slice(encode_json_input(request))
            out = _ffi.AntflyBuffer()
            errors.raise_for_code(
                self._lib.antfly_db_memory_json(ctypes.c_void_p(handle), name, data, ctypes.byref(out))
            )
            return decode_json_response(_ffi.take_buffer(out), raw)
        finally:
            self._release()

    def resolve_query(self, resolver: str, request: JSONInput, *, raw: bool = False) -> Any:
        """Extract {"text": "..."}, or resolve {"extraction": {"entities": [...]}}.

        Uses the durable extractor and resolver, including alias/ANN matching.
        Returns extraction and resolution (canonical doc_refs and decisions),
        without publishing documents, resolution artifacts or graph edges.
        """
        handle = self._acquire()
        try:
            name, keep_name = _ffi.make_slice(encode_text(resolver))
            data, keep_data = _ffi.make_slice(encode_json_input(request))
            out = _ffi.AntflyBuffer()
            errors.raise_for_code(
                self._lib.antfly_db_resolve_query_json(ctypes.c_void_p(handle), name, data, ctypes.byref(out))
            )
            return decode_json_response(_ffi.take_buffer(out), raw)
        finally:
            self._release()

    def merge_resolver_keys(
        self, resolver: str, key: str, target: str, *, replace: bool = False, pin_distinct: bool = False
    ) -> None:
        """Persist a key redirect; run_until_idle re-keys existing resolution edges."""
        handle = self._acquire()
        try:
            name, keep_name = _ffi.make_slice(encode_text(resolver))
            data, keep_data = _ffi.make_slice(
                encode_json_input({"key": key, "target": target, "replace": replace, "pin_distinct": pin_distinct})
            )
            errors.raise_for_code(self._lib.antfly_db_merge_resolver_keys_json(ctypes.c_void_p(handle), name, data))
        finally:
            self._release()

    def unmerge_resolver_key(self, resolver: str, request: JSONInput, *, raw: bool = False) -> Any:
        """Execute durable resolver curation; the response reports accepted replay."""
        handle = self._acquire()
        try:
            arg0, keep0 = _ffi.make_slice(encode_text(resolver))
            arg1, keep1 = _ffi.make_slice(encode_json_input(request))
            out = _ffi.AntflyBuffer()
            errors.raise_for_code(
                self._lib.antfly_db_unmerge_resolver_key_json(ctypes.c_void_p(handle), arg0, arg1, ctypes.byref(out))
            )
            return decode_json_response(_ffi.take_buffer(out), raw)
        finally:
            self._release()

    def suppress_resolver_keys(self, resolver: str, request: JSONInput, *, raw: bool = False) -> Any:
        """Execute durable resolver curation; the response reports accepted replay."""
        handle = self._acquire()
        try:
            arg0, keep0 = _ffi.make_slice(encode_text(resolver))
            arg1, keep1 = _ffi.make_slice(encode_json_input(request))
            out = _ffi.AntflyBuffer()
            errors.raise_for_code(
                self._lib.antfly_db_suppress_resolver_keys_json(ctypes.c_void_p(handle), arg0, arg1, ctypes.byref(out))
            )
            return decode_json_response(_ffi.take_buffer(out), raw)
        finally:
            self._release()

    def unsuppress_resolver_key(self, resolver: str, request: JSONInput, *, raw: bool = False) -> Any:
        """Execute durable resolver curation; the response reports accepted replay."""
        handle = self._acquire()
        try:
            arg0, keep0 = _ffi.make_slice(encode_text(resolver))
            arg1, keep1 = _ffi.make_slice(encode_json_input(request))
            out = _ffi.AntflyBuffer()
            errors.raise_for_code(
                self._lib.antfly_db_unsuppress_resolver_key_json(ctypes.c_void_p(handle), arg0, arg1, ctypes.byref(out))
            )
            return decode_json_response(_ffi.take_buffer(out), raw)
        finally:
            self._release()

    def resolver_curation(self, resolver: str = "", *, raw: bool = False) -> Any:
        """Execute durable resolver curation; the response reports accepted replay."""
        handle = self._acquire()
        try:
            arg0, keep0 = _ffi.make_slice(encode_text(resolver))
            out = _ffi.AntflyBuffer()
            errors.raise_for_code(
                self._lib.antfly_db_resolver_curation_json(ctypes.c_void_p(handle), arg0, ctypes.byref(out))
            )
            return decode_json_response(_ffi.take_buffer(out), raw)
        finally:
            self._release()

    def resolver_reviews(self, request: JSONInput, *, raw: bool = False) -> Any:
        """Execute durable resolver curation; the response reports accepted replay."""
        handle = self._acquire()
        try:
            arg0, keep0 = _ffi.make_slice(encode_json_input(request))
            out = _ffi.AntflyBuffer()
            errors.raise_for_code(
                self._lib.antfly_db_resolver_reviews_json(ctypes.c_void_p(handle), arg0, ctypes.byref(out))
            )
            return decode_json_response(_ffi.take_buffer(out), raw)
        finally:
            self._release()

    def curate_entity(self, table: str, key: str, request: JSONInput, *, raw: bool = False) -> Any:
        """Execute durable resolver curation; the response reports accepted replay."""
        handle = self._acquire()
        try:
            arg0, keep0 = _ffi.make_slice(encode_text(table))
            arg1, keep1 = _ffi.make_slice(encode_text(key))
            arg2, keep2 = _ffi.make_slice(encode_json_input(request))
            out = _ffi.AntflyBuffer()
            errors.raise_for_code(
                self._lib.antfly_db_curate_entity_json(ctypes.c_void_p(handle), arg0, arg1, arg2, ctypes.byref(out))
            )
            return decode_json_response(_ffi.take_buffer(out), raw)
        finally:
            self._release()

    def list_resolver_identities(self, *, raw: bool = False) -> Any:
        """List active/retired table-local identities and their durable merges."""
        return self._json_read(self._lib.antfly_db_list_resolver_identities_json, raw=raw)

    def drop_resolver_identity(self, resolver: str) -> bool:
        """Discard a retired identity/merges; preserve artifacts and canonical rows.

        Delete source documents to remove their artifacts, and explicitly delete
        canonical rows after checking other users. BusyError is retryable.
        """
        handle = self._acquire()
        try:
            name, keep_name = _ffi.make_slice(encode_text(resolver))
            deleted = ctypes.c_bool(False)
            errors.raise_for_code(
                self._lib.antfly_db_drop_resolver_identity(ctypes.c_void_p(handle), name, ctypes.byref(deleted))
            )
            return bool(deleted.value)
        finally:
            self._release()

    def set_resolver_namespace(self, resolver: str, request: JSONInput) -> None:
        """Reset/migrate identity rules; drain afterward. BusyError is retryable."""
        handle = self._acquire()
        try:
            name, keep_name = _ffi.make_slice(encode_text(resolver))
            data, keep_data = _ffi.make_slice(encode_json_input(request))
            errors.raise_for_code(self._lib.antfly_db_set_resolver_namespace_json(ctypes.c_void_p(handle), name, data))
        finally:
            self._release()

    def add_index(self, config: JSONInput) -> None:
        """Add or replace an index.

        A deleted index can still reserve its name after :meth:`run_until_idle`.
        If :class:`BusyError` reports ``IndexArtifactCleanupPending``, retry the
        identical request with bounded backoff while the old generation retires.

        A graph's ``replaces`` registers a resumable background shadow. The old
        index serves until activation. It also works when the old index is absent.
        Optional ``wait: {timeout_ms: N}`` waits for activation. A wait timeout
        leaves the accepted shadow running. Inspect ``pending_work_stats()``.
        Waits release native admission between quanta. Cancellation raises
        CancelledError. ReplacementFailedError, ReplacementPendingError and
        ReplacementConfigurationMismatchError classify replacement preconditions.
        """
        self._with_input(self._lib.antfly_db_add_index_json, encode_json_input(config))

    def delete_index(self, name: str) -> bool:
        """Delete an index, returning whether it existed; BusyError is retryable."""
        handle = self._acquire()
        try:
            sl, _keep = _ffi.make_slice(encode_text(name))
            deleted = ctypes.c_bool(False)
            code = self._lib.antfly_db_delete_index(ctypes.c_void_p(handle), sl, ctypes.byref(deleted))
            errors.raise_for_code(code)
            return bool(deleted.value)
        finally:
            self._release()

    def cancel_replacement(self, name: str) -> bool:
        """Cancel a running or failed replacement by its new name; idempotent."""
        handle = self._acquire()
        try:
            sl, _keep = _ffi.make_slice(encode_text(name))
            deleted = ctypes.c_bool(False)
            code = self._lib.antfly_db_cancel_replacement(ctypes.c_void_p(handle), sl, ctypes.byref(deleted))
            errors.raise_for_code(code)
            return bool(deleted.value)
        finally:
            self._release()

    def list_enrichments(self, *, raw: bool = False) -> Any:
        return self._json_read(self._lib.antfly_db_list_enrichments_json, raw=raw)

    def add_enrichment(self, config: JSONInput) -> None:
        self._with_input(self._lib.antfly_db_add_enrichment_json, encode_json_input(config))

    def delete_enrichment(self, kind: str, name: str) -> bool:
        """Delete an enrichment by kind and name, returning whether it
        existed."""
        handle = self._acquire()
        try:
            c_kind, _keep1 = _ffi.make_slice(encode_text(kind))
            c_name, _keep2 = _ffi.make_slice(encode_text(name))
            deleted = ctypes.c_bool(False)
            code = self._lib.antfly_db_delete_enrichment(ctypes.c_void_p(handle), c_kind, c_name, ctypes.byref(deleted))
            errors.raise_for_code(code)
            return bool(deleted.value)
        finally:
            self._release()

    # -- graph ----------------------------------------------------------------

    def edges(self, index_name: str, key: str, edge_type: str, direction: int, *, raw: bool = False) -> Any:
        return self._graph_lookup(self._lib.antfly_db_get_edges_json, index_name, key, edge_type, direction, raw=raw)

    def neighbors(self, index_name: str, key: str, edge_type: str, direction: int, *, raw: bool = False) -> Any:
        return self._graph_lookup(
            self._lib.antfly_db_get_neighbors_json, index_name, key, edge_type, direction, raw=raw
        )

    def _graph_lookup(self, fn, index_name: str, key: str, edge_type: str, direction: int, *, raw: bool) -> Any:
        handle = self._acquire()
        try:
            c_index, _k1 = _ffi.make_slice(encode_text(index_name))
            c_key, _k2 = _ffi.make_slice(encode_text(key))
            c_edge_type, _k3 = _ffi.make_slice(encode_text(edge_type))
            out = _ffi.AntflyBuffer()
            code = fn(
                ctypes.c_void_p(handle), c_index, c_key, c_edge_type, ctypes.c_uint8(int(direction)), ctypes.byref(out)
            )
            errors.raise_for_code(code)
            return decode_json_response(_ffi.take_buffer(out), raw)
        finally:
            self._release()

    def traverse_edges(self, request: JSONInput, *, raw: bool = False) -> Any:
        return self._json_call(self._lib.antfly_db_traverse_edges_json, request, raw=raw)

    def execute_graph_queries(self, request: JSONInput, *, raw: bool = False) -> Any:
        return self._json_call(self._lib.antfly_db_execute_graph_queries_json, request, raw=raw)

    def find_shortest_path(self, request: JSONInput, *, raw: bool = False) -> Any:
        return self._json_call(self._lib.antfly_db_find_shortest_path_json, request, raw=raw)

    def find_k_shortest_paths(self, request: JSONInput, *, raw: bool = False) -> Any:
        return self._json_call(self._lib.antfly_db_find_k_shortest_paths_json, request, raw=raw)

    def match_pattern(self, request: JSONInput, *, raw: bool = False) -> Any:
        return self._json_call(self._lib.antfly_db_match_pattern_json, request, raw=raw)

    # -- transactions -----------------------------------------------------

    def begin_transaction(self, txn_id: TxnID, timestamp: int, participants: Sequence[str] | None = None) -> None:
        txn = _validate_txn_id(txn_id)
        handle = self._acquire()
        try:
            c_txn = _ffi.TxnIDArray.from_buffer_copy(txn)
            c_participants, _keep = _build_participants(participants or ())
            code = self._lib.antfly_db_begin_transaction_with_id(
                ctypes.c_void_p(handle),
                ctypes.byref(c_txn),
                ctypes.c_uint64(timestamp),
                c_participants,
                ctypes.c_size_t(len(participants) if participants else 0),
            )
            errors.raise_for_code(code)
        finally:
            self._release()

    def write_transaction(self, txn_id: TxnID, writes: Sequence[WriteLike]) -> None:
        txn = _validate_txn_id(txn_id)
        normalized = [_normalize_write(w) for w in writes]
        handle = self._acquire()
        try:
            c_txn = _ffi.TxnIDArray.from_buffer_copy(txn)
            c_writes, _keep = _build_write_intents(normalized)
            code = self._lib.antfly_db_write_transaction(
                ctypes.c_void_p(handle),
                ctypes.byref(c_txn),
                c_writes,
                ctypes.c_size_t(len(normalized)),
                None,
                ctypes.c_size_t(0),
            )
            errors.raise_for_code(code)
        finally:
            self._release()

    def resolve_transaction(self, txn_id: TxnID, status: TxnStatus, commit_version: int) -> None:
        txn = _validate_txn_id(txn_id)
        handle = self._acquire()
        try:
            c_txn = _ffi.TxnIDArray.from_buffer_copy(txn)
            code = self._lib.antfly_db_resolve_intents(
                ctypes.c_void_p(handle),
                ctypes.byref(c_txn),
                ctypes.c_uint8(int(status)),
                ctypes.c_uint64(commit_version),
            )
            errors.raise_for_code(code)
        finally:
            self._release()

    def transaction_status(self, txn_id: TxnID) -> TxnStatus:
        txn = _validate_txn_id(txn_id)
        handle = self._acquire()
        try:
            c_txn = _ffi.TxnIDArray.from_buffer_copy(txn)
            status = ctypes.c_uint8(0)
            code = self._lib.antfly_db_get_transaction_status(
                ctypes.c_void_p(handle), ctypes.byref(c_txn), ctypes.byref(status)
            )
            errors.raise_for_code(code)
            return TxnStatus(status.value)
        finally:
            self._release()

    def commit_version(self, txn_id: TxnID) -> int:
        txn = _validate_txn_id(txn_id)
        handle = self._acquire()
        try:
            c_txn = _ffi.TxnIDArray.from_buffer_copy(txn)
            version = ctypes.c_uint64(0)
            code = self._lib.antfly_db_get_commit_version(
                ctypes.c_void_p(handle), ctypes.byref(c_txn), ctypes.byref(version)
            )
            errors.raise_for_code(code)
            return int(version.value)
        finally:
            self._release()


def _build_write_intents(writes: Sequence[WriteIntent]):
    if not writes:
        return None, None
    arr = (_ffi.AntflyWriteIntent * len(writes))()
    keep: list[ctypes.Array[ctypes.c_uint8] | None] = []
    for i, write in enumerate(writes):
        key_slice, key_keep = _ffi.make_slice(encode_text(write.key))
        value_slice, value_keep = (_ffi.AntflySlice(), None) if write.delete else _ffi.make_slice(write.value)
        keep.append(key_keep)
        keep.append(value_keep)
        arr[i] = _ffi.AntflyWriteIntent(key=key_slice, value=value_slice, is_delete=write.delete)
    return arr, keep


def _build_participants(participants: Sequence[str]):
    if not participants:
        return None, None
    arr = (_ffi.AntflySlice * len(participants))()
    keep: list[object] = []
    for i, participant in enumerate(participants):
        sl, k = _ffi.make_slice(encode_text(participant))
        keep.append(k)
        arr[i] = sl
    return arr, keep


def _archive_pin(source_sha256: str | None) -> _ffi.AntflySlice:
    if source_sha256 is None:
        return _ffi.AntflySlice()
    if (
        not isinstance(source_sha256, str)
        or len(source_sha256) != 64
        or any(c not in "0123456789abcdefABCDEF" for c in source_sha256)
    ):
        raise errors.InvalidArgumentError()
    return _ffi.borrow_slice(source_sha256.encode("ascii"))


def _archive_path(path: str | os.PathLike[str]) -> bytes:
    encoded = _ffi.path_to_bytes(path)
    if not encoded or b"\0" in encoded:
        raise errors.InvalidArgumentError()
    return encoded


def _write_new_archive(path: str, data: memoryview) -> None:
    import tempfile

    directory = os.path.dirname(path) or "."
    base = os.path.basename(path)
    fd, tmp_path = tempfile.mkstemp(prefix=f".{base}.", suffix=".tmp", dir=directory)
    try:
        with os.fdopen(fd, "wb") as f:
            f.write(data)
            f.flush()
            os.fsync(f.fileno())
        # The legacy ABI cannot identify mounted files and peer keyrings.
        # Publish the complete private inode only if the target is still free.
        try:
            os.link(tmp_path, path)
        except FileExistsError as exc:
            raise errors.UnsupportedError(message="Replacing an existing .afb requires antfly_db_backup_file") from exc
    finally:
        os.unlink(tmp_path)
