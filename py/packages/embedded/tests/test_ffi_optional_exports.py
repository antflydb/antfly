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

"""Binding configuration against libraries that predate additive exports."""

from __future__ import annotations

import ctypes
import json

import pytest

from antfly_embedded import _ffi, errors
from antfly_embedded._database import Database


class _Function:
    argtypes = None
    restype = None


class _LibraryWithout:
    """A stand-in library exposing every bound export except `missing`."""

    def __init__(self, *missing: str) -> None:
        self._missing = set(missing)
        self._functions: dict[str, _Function] = {}

    def __getattr__(self, name: str) -> _Function:
        if name.startswith("_") or name in self._missing:
            raise AttributeError(name)
        return self._functions.setdefault(name, _Function())


def test_configure_accepts_a_library_without_additive_batch_and_count_exports() -> None:
    lib = _LibraryWithout("antfly_db_batch_wire", "antfly_db_artifact_origin_counts_json")
    _ffi._configure(lib)  # type: ignore[arg-type]
    assert lib.antfly_db_batch_json.argtypes is not None


def test_configure_still_requires_core_exports() -> None:
    lib = _LibraryWithout("antfly_db_batch_json")
    try:
        _ffi._configure(lib)  # type: ignore[arg-type]
    except AttributeError:
        return
    raise AssertionError("a missing core export must fail configuration")


def test_pinned_import_never_falls_back_to_an_unpinned_library(monkeypatch: pytest.MonkeyPatch) -> None:
    lib = _LibraryWithout("antfly_db_import_encrypted_file_pinned")
    _ffi._configure(lib)  # type: ignore[arg-type]
    monkeypatch.setattr(lib, "antfly_db_close", lambda handle: None)
    monkeypatch.setattr(_ffi, "get_lib", lambda: lib)
    with Database(1) as db, pytest.raises(errors.UnsupportedError):
        db.import_encrypted_file("retained.afe", keyring="ring", source_sha256="a" * 64)


def test_decrypted_select_never_falls_back_to_public_sql(monkeypatch: pytest.MonkeyPatch) -> None:
    lib = _LibraryWithout("antfly_db_protected_select_decrypted_json")
    _ffi._configure(lib)  # type: ignore[arg-type]
    assert lib.antfly_db_protected_select_json.argtypes is not None
    monkeypatch.setattr(lib, "antfly_db_close", lambda handle: None)
    monkeypatch.setattr(_ffi, "get_lib", lambda: lib)
    with Database(1) as db:
        table = db.protected_table("reports")
        with pytest.raises(errors.UnsupportedError):
            table.select("proof", "SELECT * FROM reports", decrypt=True)
        with pytest.raises(TypeError, match="decrypt must be a bool"):
            table.select("proof", "SELECT * FROM reports", decrypt="false")  # type: ignore[arg-type]


def test_retired_dependencies_never_fall_back_to_active_keys(monkeypatch: pytest.MonkeyPatch) -> None:
    lib = _LibraryWithout("antfly_db_protected_retired_key_dependencies")
    _ffi._configure(lib)  # type: ignore[arg-type]
    assert lib.antfly_db_protected_key_dependencies.argtypes is not None
    monkeypatch.setattr(lib, "antfly_db_close", lambda handle: None)
    monkeypatch.setattr(_ffi, "get_lib", lambda: lib)
    with Database(1) as db, pytest.raises(errors.UnsupportedError, match="retired key dependencies"):
        db.protected_table("reports").retired_key_dependencies(None, operator_secret=bytes(32))


def test_bounded_lifecycle_never_falls_back_to_an_older_library(monkeypatch: pytest.MonkeyPatch) -> None:
    lib = _LibraryWithout("antfly_db_protected_retired_file")
    _ffi._configure(lib)  # type: ignore[arg-type]
    assert lib.antfly_db_protected_rewrap_key.argtypes is not None
    monkeypatch.setattr(lib, "antfly_db_close", lambda handle: None)
    monkeypatch.setattr(lib, "antfly_db_protected_verify_retired_file", lambda handle, name, operator, version: 0)
    monkeypatch.setattr(_ffi, "get_lib", lambda: lib)
    with Database(1) as db:
        table = db.protected_table("reports")
        secret = bytes(32)
        table.verify_retired_file(None, operator_secret=secret)
        for call in (
            lambda: table.rewrap_key("file", "next", operator_secret=secret, timeout_ms=1),
            lambda: table.rewrap_key("file", "next", operator_secret=secret, operation_id="a" * 32, stage_only=True),
            lambda: table.rewrap_key("file", "next", operator_secret=secret, operation_id="a" * 32, cancel=True),
            lambda: table.rewrap_key(
                "file",
                "next",
                operator_secret=secret,
                operation_id="a" * 32,
                verified_successor={"version": "b" * 32, "file_envelope_sha256": "c" * 64},
            ),
            lambda: table.retired_key_dependencies(None, operator_secret=secret, timeout_ms=1),
            lambda: table.verify_retired_file(None, operator_secret=secret, timeout_ms=1),
            lambda: table.reclaim_retired_file(None, operator_secret=secret, envelope_sha256=secret, timeout_ms=1),
        ):
            with pytest.raises(errors.UnsupportedError, match="lifecycle timeouts"):
                call()


def test_bounded_lifecycle_checks_inputs_before_native_call(monkeypatch: pytest.MonkeyPatch) -> None:
    lib = _LibraryWithout()
    monkeypatch.setattr(lib, "antfly_db_close", lambda handle: None)
    monkeypatch.setattr(_ffi, "get_lib", lambda: lib)
    with Database(1) as db:
        table = db.protected_table("reports")
        secret = bytes(32)
        for bad in (0, -1, True, False, 1.5, "1", 2**32):
            with pytest.raises(ValueError, match="timeout_ms"):
                table.rewrap_key("field", "next", operator_secret=secret, timeout_ms=bad)  # type: ignore[arg-type]
            for method in (table.verify_retired_file, table.retired_key_dependencies, table.reclaim_retired_file):
                with pytest.raises(ValueError, match="timeout_ms"):
                    method(None, operator_secret=secret, timeout_ms=bad)  # type: ignore[arg-type]
        for version in ("", "a" * 31, "a" * 33, "A" * 32, "g" * 32, "0" * 32):
            with pytest.raises(ValueError, match="version"):
                table.verify_retired_file(version, operator_secret=secret, timeout_ms=1)
        with pytest.raises(ValueError, match="envelope_sha256"):
            table.reclaim_retired_file(None, envelope_sha256=b"short", operator_secret=secret, timeout_ms=1)


def test_staged_file_rewrap_requires_exact_action_and_successor(monkeypatch: pytest.MonkeyPatch) -> None:
    lib = _LibraryWithout()
    monkeypatch.setattr(lib, "antfly_db_close", lambda handle: None)
    monkeypatch.setattr(_ffi, "get_lib", lambda: lib)
    with Database(1) as db:
        table = db.protected_table("reports")

        def rewrap(**options):
            return table.rewrap_key("file", "next", operator_secret=bytes(32), **options)

        operation = "a" * 32
        claim = {"version": "b" * 32, "file_envelope_sha256": "c" * 64}
        with pytest.raises(ValueError, match="file"):
            table.rewrap_key("field", "next", operator_secret=bytes(32), operation_id=operation, stage_only=True)
        with pytest.raises(ValueError, match="max_file_bytes"):
            table.rewrap_key("field", "next", operator_secret=bytes(32), max_file_bytes=1)
        with pytest.raises(ValueError, match="action"):
            table.rewrap_key("field", "next", operator_secret=bytes(32), cancel=True)
        for options in (
            {"stage_only": True},
            {"verified_successor": claim},
            {"operation_id": operation},
            {"operation_id": operation, "stage_only": 1},
            {"operation_id": operation, "cancel": 1},
            {"operation_id": operation, "cancel": True, "stage_only": True},
            {"operation_id": operation, "cancel": True, "verified_successor": claim},
            {"operation_id": operation, "cancel": True, "max_file_bytes": 1},
            {"max_file_bytes": 1},
        ):
            with pytest.raises(ValueError):
                rewrap(**options)
        for limit in (True, 0, -1, 1.5, "1", 2**64):
            with pytest.raises(ValueError, match="max_file_bytes"):
                rewrap(operation_id=operation, stage_only=True, max_file_bytes=limit)
        for value in ("", "a" * 31, "a" * 33, "A" * 32, "g" * 32, "0" * 32, 42):
            with pytest.raises(ValueError, match="operation_id"):
                rewrap(operation_id=value, stage_only=True)
            with pytest.raises(ValueError, match="verified_successor"):
                rewrap(operation_id=operation, verified_successor={**claim, "version": value})
        for incorrect in (
            {},
            {"version": claim["version"]},
            {**claim, "extra": "extra"},
            *({**claim, "file_envelope_sha256": d} for d in ("d" * 63, "d" * 65, "D" * 64, "g" * 64, 42)),
        ):
            with pytest.raises(ValueError, match="verified_successor"):
                rewrap(operation_id=operation, verified_successor=incorrect)


def test_bounded_lifecycle_wire_and_receipts(monkeypatch: pytest.MonkeyPatch) -> None:
    lib = _LibraryWithout()
    _ffi._configure(lib)  # type: ignore[arg-type]
    assert lib.antfly_db_protected_retired_file.argtypes == lib.antfly_db_protected_rewrap_key.argtypes
    secret = bytes(range(32))
    version = "01" * 16
    observed = []
    reply = b"true"
    buffers = []

    def invoke(handle, name, operator, body, output):
        assert handle.value == 1 and ctypes.string_at(name.ptr, name.len) == b"reports"
        assert ctypes.string_at(operator.ptr, operator.len) == secret
        observed.append(json.loads(ctypes.string_at(body.ptr, body.len)))
        data = (ctypes.c_uint8 * len(reply)).from_buffer_copy(reply)
        buffers.append(data)
        out = ctypes.cast(output, ctypes.POINTER(_ffi.AntflyBuffer)).contents
        out.ptr, out.len = data, len(reply)
        return 0

    monkeypatch.setattr(lib, "antfly_db_protected_rewrap_key", invoke)
    monkeypatch.setattr(lib, "antfly_db_protected_retired_file", invoke)
    monkeypatch.setattr(lib, "antfly_buffer_free_zero", lambda output: buffers.pop())
    monkeypatch.setattr(lib, "antfly_db_close", lambda handle: None)
    monkeypatch.setattr(_ffi, "get_lib", lambda: lib)
    with Database(1) as db:
        table = db.protected_table("reports")
        with monkeypatch.context() as legacy:
            legacy.setattr(lib, "antfly_db_protected_retired_file", None)
            assert table.rewrap_key("file", "next", operator_secret=secret)
        assert table.rewrap_key("file", "next", operator_secret=secret, cancel=True, timeout_ms=1)
        operation = "a" * 32
        claim = {"version": version, "file_envelope_sha256": "c" * 64}
        assert table.rewrap_key(
            "file", "next", operator_secret=secret, operation_id=operation, stage_only=True, max_file_bytes=2**64 - 1
        )
        assert table.rewrap_key(
            "file", "next", operator_secret=secret, operation_id=operation, stage_only=True, verified_successor=claim
        )
        assert table.rewrap_key(
            "file",
            "next",
            operator_secret=secret,
            operation_id=operation,
            verified_successor=claim,
            timeout_ms=5,
            max_file_bytes=1,
        )
        table.verify_retired_file(None, operator_secret=secret, timeout_ms=2**32 - 1)
        reply = b"false"
        assert not table.rewrap_key("file", "next", operator_secret=secret, operation_id=operation, cancel=True)
        assert not table.reclaim_retired_file(version, operator_secret=secret, timeout_ms=2)
        assert not table.reclaim_retired_file(None, operator_secret=secret, envelope_sha256=secret, timeout_ms=3)
        report = {
            "key_dependencies": {
                "file": {},
                "field": {},
                "file_envelope_sha256": "a" * 64,
                "field_envelope_sha256": "b" * 64,
            }
        }
        reply = json.dumps(report).encode()
        assert table.retired_key_dependencies(version, operator_secret=secret, timeout_ms=4) == report
        staged = {"scope": "file", "key_id": "next", "operation_id": operation}
        assert observed == [
            {"scope": "file", "key_id": "next"},
            {"scope": "file", "key_id": "next", "cancel": True, "timeout_ms": 1},
            {**staged, "stage_only": True, "max_file_bytes": 2**64 - 1},
            {**staged, "stage_only": True, "verified_successor": claim},
            {**staged, "verified_successor": claim, "timeout_ms": 5, "max_file_bytes": 1},
            {"action": "verify", "version": None, "timeout_ms": 2**32 - 1},
            {**staged, "cancel": True},
            {"action": "reclaim", "version": version, "timeout_ms": 2},
            {"action": "reclaim", "version": None, "timeout_ms": 3, "envelope_sha256": secret.hex()},
            {"action": "dependencies", "version": version, "timeout_ms": 4},
        ]
        for reply in (b"false", b"1", b"null"):
            with pytest.raises(RuntimeError, match="verify"):
                table.verify_retired_file(None, operator_secret=secret, timeout_ms=1)
        reply = b"1"
        with pytest.raises(RuntimeError, match="removal"):
            table.reclaim_retired_file(version, operator_secret=secret, timeout_ms=1)
        with pytest.raises(RuntimeError, match="rewrap"):
            table.rewrap_key("file", "next", operator_secret=secret, timeout_ms=1)
        with pytest.raises(RuntimeError, match="rewrap"):
            table.rewrap_key("file", "next", operator_secret=secret, operation_id=operation, stage_only=True)
        assert not buffers
