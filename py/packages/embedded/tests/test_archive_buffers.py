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


def _bytes_address(data: bytes) -> int:
    # Read the pointer itself so embedded NULs never truncate the input.
    address = ctypes.cast(ctypes.c_char_p(data), ctypes.c_void_p).value
    assert address is not None
    return address


def test_borrowed_slice_pins_binary_input():
    value = bytes(range(256)) * 8192
    view = _ffi.borrow_slice(value)
    assert ctypes.addressof(view.ptr.contents) == _bytes_address(value)
    del value
    gc.collect()
    assert ctypes.string_at(view.ptr, view.len) == bytes(range(256)) * 8192
    assert not _ffi.borrow_slice(b"").ptr
    mutable = bytearray(b"before")
    view = _ffi.borrow_slice(mutable)
    readonly = _ffi.borrow_slice(memoryview(mutable).toreadonly())
    mutable[:] = b"after!"
    assert ctypes.string_at(view.ptr, view.len) == b"before"
    assert ctypes.string_at(readonly.ptr, readonly.len) == b"before"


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
        file.write_bytes(b"prior generation")
        file.chmod(0o644)
        source.backup_to_file(file, tables=tables)
        assert file.stat().st_mode & 0o077 == 0
        assert file.read_bytes() == archive
        before = set(tmp_path.iterdir())
        with pytest.raises(af.errors.AntflyError):
            source.backup_to_file(file, tables=["missing"])
        assert set(tmp_path.iterdir()) == before
        assert file.read_bytes() == archive
        blocked = tmp_path / "blocked.afb"
        blocked.mkdir()
        before = set(tmp_path.iterdir())
        with pytest.raises(af.errors.InvalidArgumentError, match="invalid .afb destination"):
            source.backup_to_file(blocked, tables=tables)
        assert set(tmp_path.iterdir()) == before
    assert released == [len(archive)]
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
    assert addresses == [_bytes_address(archive)] * 2
    assert hashlib.sha256(archive).digest() == original
    with af.open_readonly(target) as restored:
        assert restored.lookup("key") == row


def test_legacy_plain_file_fallback(require_native, tmp_path, monkeypatch):
    monkeypatch.setattr(_ffi.get_lib(), "antfly_db_backup_file", None, raising=False)
    with af.create(tmp_path / "legacy.aflite") as source:
        source.batch_json({"inserts": {"key": {"title": "legacy"}}})
        path = tmp_path / "fallback.afb"
        source.backup_to_file(path)
        assert path.read_bytes() == source.backup()


def test_restore_validates_native_paths_before_opening(monkeypatch):
    monkeypatch.setattr(_ffi, "get_lib", lambda: pytest.fail("unexpected native call"))
    with pytest.raises(af.InvalidArgumentError):
        af.restore_file("target.aflite", "input.afb\0other.afb")
    for storage in (af.Storage.LITE, af.Storage.DIRECTORY):
        with pytest.raises(af.InvalidArgumentError):
            af.restore_file("target.aflite\0other.aflite", "input.afb", storage=storage)
        with pytest.raises(af.InvalidArgumentError):
            af.restore("target.aflite\0other.aflite", b"data", storage=storage)
