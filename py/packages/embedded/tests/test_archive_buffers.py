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

"""Archive input ownership and sensitive output disposal at the Python ABI."""

import ctypes
import gc
import hashlib
from types import SimpleNamespace

import pytest

import antfly_embedded as af
from antfly_embedded import _ffi


def test_borrowed_slice_pins_binary_input():
    value = bytes(range(256)) * 8192
    view = _ffi.borrow_slice(value)
    assert ctypes.addressof(view.ptr.contents) == ctypes.cast(value, ctypes.c_void_p).value
    del value
    gc.collect()
    assert ctypes.string_at(view.ptr, view.len) == bytes(range(256)) * 8192
    assert not _ffi.borrow_slice(b"").ptr
    mutable = bytearray(b"before")
    view = _ffi.borrow_slice(mutable)
    mutable[:] = b"after!"
    assert ctypes.string_at(view.ptr, view.len) == b"before"


@pytest.mark.parametrize("fail_copy", [False, True])
def test_plain_backup_disposal_on_legacy_library(monkeypatch, fail_copy):
    raw = (ctypes.c_uint8 * 7).from_buffer_copy(b"abc\0def")
    out = _ffi.AntflyBuffer(ptr=raw, len=len(raw))
    freed = []
    lib = SimpleNamespace(antfly_buffer_free=lambda buf: freed.append(bytes(raw)))
    monkeypatch.setattr(_ffi, "get_lib", lambda: lib)
    if fail_copy:
        with pytest.raises(MemoryError), _ffi.sensitive_buffer(out):
            raise MemoryError
    else:
        with _ffi.sensitive_buffer(out) as view:
            assert view.readonly
            assert bytes(view) == b"abc\0def"
        with pytest.raises(ValueError):
            bytes(view)
    assert freed == [bytes(len(raw))]


@pytest.mark.parametrize("tables", [None, ["default"]], ids=["full", "scoped"])
def test_plain_backup_native_buffers(require_native, tmp_path, monkeypatch, tables):
    lib = _ffi.get_lib()
    wipe = lib.antfly_buffer_free_zero
    restore = lib.antfly_restore_backup_json
    load = lib.antfly_db_import_backup
    released = []
    addresses = []

    def wipe_output(output):
        buf = ctypes.cast(output, ctypes.POINTER(_ffi.AntflyBuffer)).contents
        released.append(buf.len)
        wipe(output)
        assert not buf.ptr and not buf.len

    def restore_file(path, options, view, replace, out):
        addresses.append(ctypes.addressof(view.ptr.contents))
        return restore(path, options, view, replace, out)

    def import_bytes(handle, view):
        addresses.append(ctypes.addressof(view.ptr.contents))
        return load(handle, view)

    monkeypatch.setattr(lib, "antfly_buffer_free_zero", wipe_output)
    monkeypatch.setattr(lib, "antfly_restore_backup_json", restore_file)
    monkeypatch.setattr(lib, "antfly_db_import_backup", import_bytes)
    row = {"payload": "x" * (2 * 1024 * 1024)}
    with af.create(tmp_path / "source.aflite") as source:
        assert source.delete_index("full_text_index_v0")
        source.batch_json({"inserts": {"key": row}})
        archive = source.backup(tables=tables)
        file = tmp_path / "backup.afb"
        source.backup_to_file(file, tables=tables)
        blocked = tmp_path / "blocked.afb"
        blocked.mkdir()
        with pytest.raises(OSError):
            source.backup_to_file(blocked, tables=tables)
        assert not list(tmp_path.glob(".blocked.afb.*.tmp"))
    assert released == [len(archive), file.stat().st_size, file.stat().st_size]
    af.restore_file(tmp_path / "file.aflite", file)
    with af.open_readonly(tmp_path / "file.aflite") as restored:
        assert restored.lookup("key") == row
    assert len(archive) > len(row["payload"])
    original = hashlib.sha256(archive).digest()
    target = tmp_path / "target.aflite"
    af.restore(target, archive)
    with af.create(tmp_path / "import.aflite") as destination:
        destination.import_backup(archive)
        assert destination.lookup("key") == row
    assert addresses == [ctypes.cast(archive, ctypes.c_void_p).value] * 2
    assert hashlib.sha256(archive).digest() == original
    with af.open_readonly(target) as restored:
        assert restored.lookup("key") == row
