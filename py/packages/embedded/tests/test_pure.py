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

"""Tests that never touch the native library: error class mapping and
library discovery logic. This file always runs, even in a CI job with no
libantfly available, so lint/type-check jobs have real test coverage.
"""

from __future__ import annotations

import ctypes
import json
from pathlib import Path

import pytest

from antfly_embedded import _ffi, errors
from antfly_embedded._database import Database
from antfly_embedded._library import find_library, library_file_names


def test_open_table_rejects_success_without_a_handle(monkeypatch: pytest.MonkeyPatch) -> None:
    closed = []

    class NullTableLibrary:
        def antfly_db_open_table(self, handle, name, out):
            return errors.OK

        def antfly_db_close(self, handle):
            closed.append(handle.value)

    library = NullTableLibrary()
    monkeypatch.setattr(_ffi, "get_lib", lambda: library)
    with Database(7) as database:
        with pytest.raises(errors.InternalError, match="antfly_db_open_table.*null handle"):
            database.open_table("items")
        assert database._active == 0
    assert closed == [7]


def test_legacy_afb_export_only_publishes_new_paths(monkeypatch: pytest.MonkeyPatch, tmp_path: Path) -> None:
    archive = tmp_path / "new.afb"
    keyring = tmp_path / "keyring.afb"
    keyring.write_bytes(b"mounted-keys")

    class Target:
        calls = 0

        def __fspath__(self) -> str:
            self.calls += 1
            return str(archive if self.calls == 1 else keyring)

    class Library:
        def antfly_db_close(self, handle):
            pass

        def antfly_db_backup(self, handle, out):
            self.buffer = (ctypes.c_uint8 * 7).from_buffer_copy(b"archive")
            target = ctypes.cast(out, ctypes.POINTER(_ffi.AntflyBuffer)).contents
            target.ptr = self.buffer
            target.len = len(self.buffer)
            return errors.OK

        def antfly_buffer_free(self, out):
            assert bytes(self.buffer) == bytes(7)

    library = Library()
    monkeypatch.setattr(_ffi, "get_lib", lambda: library)
    with Database(7) as database:
        target = Target()
        database.backup_to_file(target)
        assert target.calls == 1
        assert archive.read_bytes() == b"archive"
        archive.write_bytes(b"earlier backup")
        for path in (archive, keyring):
            with pytest.raises(errors.UnsupportedError, match="antfly_db_backup_file"):
                database.backup_to_file(path)
            assert database._active == 0
    assert archive.read_bytes() == b"earlier backup"
    assert keyring.read_bytes() == b"mounted-keys"
    assert set(tmp_path.iterdir()) == {archive, keyring}


def test_encrypted_import_validates_and_uses_the_filesystem_path(monkeypatch: pytest.MonkeyPatch) -> None:
    calls = []

    class Source:
        def __fspath__(self) -> str:
            return "actual.afe"

    class Library:
        def antfly_db_close(self, handle):
            pass

        def antfly_db_import_encrypted_file(self, handle, archive, keys, staging):
            calls.append((archive, keys, staging))
            return errors.OK

    monkeypatch.setattr(_ffi, "get_lib", lambda: Library())
    with Database(7) as database:
        database.import_encrypted_file(Source(), keyring="keys.json")
        for archive, keys in (("bad.afb", "keys"), ("bad\0.afe", "keys"), ("valid.afe", "")):
            with pytest.raises(errors.InvalidArgumentError):
                database.import_encrypted_file(archive, keyring=keys)
        assert database._active == 0
    assert calls == [(b"actual.afe", b"keys.json", None)]


def test_mounted_afb_import_requires_streaming_support(monkeypatch: pytest.MonkeyPatch) -> None:
    class Library:
        def antfly_db_close(self, handle):
            pass

    library = Library()
    monkeypatch.setattr(_ffi, "get_lib", lambda: library)
    with Database(7) as database:
        with pytest.raises(errors.UnsupportedError, match="antfly_db_import_backup_file"):
            database.import_backup_file("old.afb")
        assert database._active == 0


def test_mounted_afb_import_keeps_the_pin_and_releases_the_handle(monkeypatch: pytest.MonkeyPatch) -> None:
    calls = []

    class Library:
        def antfly_db_close(self, handle):
            pass

        def antfly_db_import_backup_file(self, handle, path, pin):
            calls.append((handle.value, path, ctypes.string_at(pin.ptr, pin.len) if pin.len else None))
            return errors.OUTCOME_UNKNOWN if pin.len else errors.OK

        def antfly_last_error_outcome_receipt(self, out):
            return errors.NOT_FOUND

        def antfly_last_error_code(self):
            return errors.OUTCOME_UNKNOWN

        def antfly_last_error_detail(self):
            return b"verify publication"

    library = Library()
    monkeypatch.setattr(_ffi, "_lib", library)
    monkeypatch.setattr(_ffi, "get_lib", lambda: library)
    with Database(7) as database:
        for pin in ("", "a" * 63, "ñ" * 64, "0" * 65):
            with pytest.raises(errors.InvalidArgumentError):
                database.import_backup_file("bad.afb", source_sha256=pin)
        for path in ("", "a\0b.afb", "input.afe"):
            with pytest.raises(errors.InvalidArgumentError):
                database.import_backup_file(path)
        database.import_backup_file(Path("plain.afb"))
        with pytest.raises(errors.OutcomeUnknownError, match="verify publication"):
            database.import_backup_file("pinned.afb", source_sha256="1F" * 32)
        assert database._active == 0
    assert calls == [(7, b"plain.afb", None), (7, b"pinned.afb", b"1F" * 32)]


def test_error_code_name_and_description_are_stable() -> None:
    assert errors.error_code_name(errors.BUSY) == "ANTFLY_BUSY"
    assert "retry" in errors.error_code_description(errors.BUSY)
    assert errors.error_code_name(12345) == "ANTFLY_UNKNOWN_ERROR"
    assert errors.error_code_description(12345) == "unknown Antfly error code"


@pytest.mark.parametrize(
    "code,expected_cls",
    [
        (errors.INVALID_ARGUMENT, errors.InvalidArgumentError),
        (errors.NOT_FOUND, errors.NotFoundError),
        (errors.VERSION_CONFLICT, errors.VersionConflictError),
        (errors.INTENT_CONFLICT, errors.IntentConflictError),
        (errors.TXN_NOT_FOUND, errors.TxnNotFoundError),
        (errors.BUSY, errors.BusyError),
        (errors.OUTCOME_UNKNOWN, errors.OutcomeUnknownError),
        (errors.UNSUPPORTED, errors.UnsupportedError),
        (errors.STALLED, errors.StalledError),
        (errors.INTERNAL, errors.InternalError),
    ],
)
def test_error_class_for_code(code: int, expected_cls: type[errors.AntflyError]) -> None:
    assert errors.error_class_for_code(code) is expected_cls
    with pytest.raises(expected_cls) as exc_info:
        errors.raise_for_code(code)
    err = exc_info.value
    assert err.code == code
    assert err.name == errors.error_code_name(code)


def test_error_class_for_unknown_code_is_base() -> None:
    assert errors.error_class_for_code(127) is errors.AntflyError
    with pytest.raises(errors.AntflyError) as exc_info:
        errors.raise_for_code(127)
    assert type(exc_info.value) is errors.AntflyError


def test_raise_for_code_ok_is_noop() -> None:
    errors.raise_for_code(errors.OK)


def test_find_library_prefers_explicit_env_var(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> None:
    lib_path = tmp_path / library_file_names()[0]
    lib_path.write_bytes(b"")
    monkeypatch.setenv("ANTFLY_LIBRARY", str(lib_path))
    monkeypatch.delenv("ANTFLY_LIB_DIR", raising=False)
    assert find_library() == lib_path


def test_find_library_missing_explicit_env_var_does_not_fall_through(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    monkeypatch.setenv("ANTFLY_LIBRARY", str(tmp_path / "does-not-exist"))
    monkeypatch.delenv("ANTFLY_LIB_DIR", raising=False)
    assert find_library() is None


def test_find_library_uses_lib_dir_env_var(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> None:
    lib_path = tmp_path / library_file_names()[0]
    lib_path.write_bytes(b"")
    monkeypatch.delenv("ANTFLY_LIBRARY", raising=False)
    monkeypatch.setenv("ANTFLY_LIB_DIR", str(tmp_path))
    assert find_library() == lib_path


def test_native_error_detail_is_reported(monkeypatch: pytest.MonkeyPatch) -> None:
    class Library:
        def antfly_last_error_code(self):
            return errors.INVALID_ARGUMENT

        def antfly_last_error_detail(self):
            return b"MissingIndexType"

    monkeypatch.setattr(_ffi, "_lib", Library())
    with pytest.raises(errors.InvalidArgumentError, match="MissingIndexType"):
        errors.raise_for_code(errors.INVALID_ARGUMENT)


class _MaintenanceLibrary:
    def __init__(self, code: int, detail: bytes, body: bytes | None) -> None:
        self.code = code
        self.detail = detail
        self.body = ctypes.create_string_buffer(body) if body is not None else None
        self.frees = 0

    def antfly_db_run_until_idle_json(self, handle, out):
        if self.body is not None:
            target = ctypes.cast(out, ctypes.POINTER(_ffi.AntflyBuffer)).contents
            target.ptr = ctypes.cast(self.body, ctypes.POINTER(ctypes.c_uint8))
            target.len = len(self.body.value)
        return self.code

    antfly_db_pending_work_stats_json = antfly_db_run_until_idle_json

    def antfly_last_error_code(self):
        return self.code

    def antfly_last_error_detail(self):
        return self.detail

    def antfly_buffer_free(self, out):
        target = ctypes.cast(out, ctypes.POINTER(_ffi.AntflyBuffer)).contents
        assert self.body is not None and ctypes.addressof(target.ptr.contents) == ctypes.addressof(self.body)
        self.frees += 1
        self.detail = b"overwritten by free"

    def antfly_db_close(self, handle):
        pass


@pytest.mark.parametrize(
    ("code", "detail", "body"),
    [
        (errors.STALLED, b"CapacityUnavailable", b'{"pending":1}'),
        (errors.STALLED, b"CapacityObservationStale", None),
        (errors.STALLED, b"RunUntilIdleNoProgress", b'{"index_name":"text"}'),
        (errors.INTERNAL, b"CapacityUnavailable", b"malformed"),
    ],
)
def test_run_until_idle_status_releases_failure_diagnostics(
    monkeypatch: pytest.MonkeyPatch, code: int, detail: bytes, body: bytes | None
) -> None:
    library = _MaintenanceLibrary(code, detail, body)
    monkeypatch.setattr(_ffi, "_lib", library)
    with Database(7) as database:
        with pytest.raises(errors.error_class_for_code(code)) as result:
            database.run_until_idle_status()
        assert result.value.code == code
        assert result.value.message == detail.decode()
        assert library.frees == (1 if body is not None else 0)
        assert database._active == 0


@pytest.mark.parametrize("raw", [True, False])
def test_run_until_idle_status_consumes_success_once(monkeypatch: pytest.MonkeyPatch, raw: bool) -> None:
    body = b'{"pending":0}'
    library = _MaintenanceLibrary(errors.OK, b"", body)
    monkeypatch.setattr(_ffi, "_lib", library)
    with Database(7) as database:
        assert database.run_until_idle_status(raw=raw) == (body if raw else {"pending": 0})
        assert library.frees == 1
        assert database._active == 0


def test_pending_work_stats_does_not_own_failure_buffer(monkeypatch: pytest.MonkeyPatch) -> None:
    library = _MaintenanceLibrary(errors.INTERNAL, b"Unavailable", b"borrowed")
    monkeypatch.setattr(_ffi, "_lib", library)
    with Database(7) as database:
        with pytest.raises(errors.InternalError, match="Unavailable"):
            database.pending_work_stats()
        assert library.frees == 0
        assert database._active == 0


def test_unrelated_native_detail_is_not_attached(monkeypatch: pytest.MonkeyPatch) -> None:
    class Library:
        def antfly_last_error_code(self):
            return errors.INVALID_ARGUMENT

        def antfly_last_error_detail(self):
            return b"MissingIndexType"

    monkeypatch.setattr(_ffi, "_lib", Library())
    with pytest.raises(errors.NotFoundError) as result:
        errors.raise_for_code(errors.NOT_FOUND)
    assert "MissingIndexType" not in str(result.value)


def test_models_directory_survives_options_marshalling(monkeypatch: pytest.MonkeyPatch) -> None:
    import ctypes
    import gc

    import antfly_embedded

    class Library:
        def antfly_open_options_init(self, options):
            return errors.OK

    monkeypatch.setattr(_ffi, "get_lib", lambda: Library())
    options, keep_alive = antfly_embedded._build_c_options(
        antfly_embedded.OpenOptions(models_dir=Path("/tmp/model-café"))
    )
    gc.collect()
    assert ctypes.string_at(options.models_dir.ptr, options.models_dir.len) == "/tmp/model-café".encode()
    assert keep_alive is not None


class _ReceiptLibrary:
    """Fake libantfly whose last call failed with an outcome receipt."""

    def __init__(self, receipt: bytes | None) -> None:
        self.receipt = receipt
        self.calls: list[str] = []
        self._held: list[object] = []

    def antfly_last_error_outcome_receipt(self, out):
        self.calls.append("receipt")
        if self.receipt is None:
            return errors.NOT_FOUND
        data = (ctypes.c_uint8 * len(self.receipt)).from_buffer_copy(self.receipt)
        self._held.append(data)
        buffer = out._obj
        buffer.ptr = ctypes.cast(data, ctypes.POINTER(ctypes.c_uint8))
        buffer.len = len(self.receipt)
        return errors.OK

    def antfly_buffer_free(self, buffer):
        self.calls.append("free")

    def antfly_last_error_code(self):
        self.calls.append("code")
        return errors.OUTCOME_UNKNOWN

    def antfly_last_error_detail(self):
        return b"commit durability unconfirmed"


RECEIPT = "or1:000102030405060708090a0b0c0d0e0f:3"


def test_outcome_unknown_carries_receipt(monkeypatch: pytest.MonkeyPatch) -> None:
    library = _ReceiptLibrary(RECEIPT.encode())
    monkeypatch.setattr(_ffi, "_lib", library)
    monkeypatch.setattr(_ffi, "get_lib", lambda: library)
    with pytest.raises(errors.OutcomeUnknownError, match="durability") as result:
        errors.raise_for_outcome_code(errors.OUTCOME_UNKNOWN)
    assert result.value.outcome_receipt == RECEIPT
    assert library.calls[0] == "receipt"


def test_outcome_unknown_without_receipt(monkeypatch: pytest.MonkeyPatch) -> None:
    library = _ReceiptLibrary(None)
    monkeypatch.setattr(_ffi, "_lib", library)
    with pytest.raises(errors.OutcomeUnknownError) as result:
        errors.raise_for_outcome_code(errors.OUTCOME_UNKNOWN)
    assert result.value.outcome_receipt is None
    assert errors.OutcomeUnknownError().outcome_receipt is None


def test_other_codes_do_not_read_receipt(monkeypatch: pytest.MonkeyPatch) -> None:
    library = _ReceiptLibrary(RECEIPT.encode())
    monkeypatch.setattr(_ffi, "_lib", library)
    with pytest.raises(errors.BusyError):
        errors.raise_for_outcome_code(errors.BUSY)
    assert "receipt" not in library.calls


def test_sql_error_body_carries_receipt(monkeypatch: pytest.MonkeyPatch) -> None:
    from antfly_embedded._sql import SQLStateError, output

    library = _ReceiptLibrary(None)
    monkeypatch.setattr(_ffi, "_lib", library)
    monkeypatch.setattr(_ffi, "get_lib", lambda: library)
    body = json.dumps(
        {"error": {"code": "40003", "message": "commit outcome unknown"}, "outcome_receipt": RECEIPT}
    ).encode()
    data = (ctypes.c_uint8 * len(body)).from_buffer_copy(body)
    buffer = _ffi.AntflyBuffer(ptr=ctypes.cast(data, ctypes.POINTER(ctypes.c_uint8)), len=len(body))
    with pytest.raises(SQLStateError) as result:
        output(errors.OUTCOME_UNKNOWN, buffer)
    assert result.value.outcome_receipt == RECEIPT
