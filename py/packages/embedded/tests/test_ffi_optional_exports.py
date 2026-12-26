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
