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

"""Single-use encrypted random access for pinned recovery downloads."""

import io
import operator
import tempfile
from contextlib import contextmanager

BLOCK = 1024 * 1024
TAG = 16


def _nonce(index):
    # Each spool has a fresh key. Each block is sealed exactly once in order.
    return index.to_bytes(12, "big")


class _Reader(io.RawIOBase):
    def __init__(self, file, cipher, size, aad):
        self._file = file
        self._cipher = cipher
        self._size = size
        self._aad = aad
        self._position = 0
        self._index = None
        self._block = None

    def readable(self):
        return True

    def seekable(self):
        return True

    def tell(self):
        self._checkClosed()
        return self._position

    def seek(self, offset, whence=io.SEEK_SET):
        self._checkClosed()
        offset = operator.index(offset)
        if whence == io.SEEK_CUR:
            offset += self._position
        elif whence == io.SEEK_END:
            offset += self._size
        elif whence != io.SEEK_SET:
            raise ValueError("invalid spool seek")
        if offset < 0:
            raise OSError("negative spool position")
        self._position = offset
        return offset

    def _load(self, index):
        from cryptography.exceptions import InvalidTag

        if self._index == index:
            return self._block
        self._index = self._block = None
        length = min(BLOCK, self._size - index * BLOCK) + TAG
        try:
            self._file.seek(index * (BLOCK + TAG))
            sealed = self._file.read(length)
            if len(sealed) != length:
                raise ValueError("truncated recovery spool")
            try:
                self._block = self._cipher.decrypt(_nonce(index), sealed, self._aad)
            except InvalidTag:
                raise ValueError("invalid recovery spool block") from None
        except BaseException:
            # No cached block or seek may revive this generation after failure.
            self.close()
            raise
        self._index = index
        return self._block

    def read(self, size=-1):
        self._checkClosed()
        remaining = max(0, self._size - self._position)
        size = -1 if size is None else operator.index(size)
        count = remaining if size < 0 else min(size, remaining)
        if not count:
            return b""
        index, offset = divmod(self._position, BLOCK)
        if count <= BLOCK - offset:
            # Aligned streaming consumers can reuse the authenticated bytes.
            data = self._load(index)[offset : offset + count]
            self._position += count
            return data
        return super().read(count)

    def readinto(self, buffer):
        self._checkClosed()
        out = memoryview(buffer).cast("B")
        if out.readonly:
            raise TypeError("expected a writable buffer")
        count = min(len(out), max(0, self._size - self._position))
        copied = 0
        try:
            while copied < count:
                index, offset = divmod(self._position + copied, BLOCK)
                block = self._load(index)
                n = min(count - copied, len(block) - offset)
                out[copied : copied + n] = memoryview(block)[offset : offset + n]
                copied += n
        except BaseException:
            # Clear just this request's written prefix with bounded scratch.
            zeros = bytes(min(copied, 65536))
            while copied:
                n = min(copied, len(zeros))
                out[copied - n : copied] = zeros[:n]
                copied -= n
            raise
        self._position += copied
        return copied

    def close(self):
        self._block = self._cipher = None
        super().close()


def _seal(file, cipher, size, aad, chunks):
    pending = bytearray()
    received = 0
    index = 0

    def write_block(data):
        nonlocal index
        sealed = cipher.encrypt(_nonce(index), data, aad)
        if file.write(sealed) != len(sealed):
            raise OSError("short recovery spool write")
        index += 1

    for chunk in chunks:
        if len(chunk) > size - received:
            raise ValueError("oversized recovery download")
        # The provider normally supplies one complete block. Seal immutable
        # bytes directly without duplicating them through the assembly buffer.
        if (
            not pending
            and isinstance(chunk, bytes)
            and chunk
            and len(chunk) == min(BLOCK, size - received)
        ):
            write_block(chunk)
            received += len(chunk)
            continue
        view = memoryview(chunk)
        while view:
            count = min(len(view), BLOCK - len(pending))
            pending.extend(view[:count])
            view = view[count:]
            received += count
            if len(pending) == BLOCK or received == size:
                write_block(bytes(pending))
                pending.clear()
    if received != size:
        raise ValueError("incomplete recovery download")
    file.flush()


@contextmanager
def encrypted_spool(directory, size, chunks):
    """Consume the complete stream before exposing a seekable read-only view."""
    from cryptography.hazmat.primitives.ciphers.aead import AESGCM

    if type(size) is not int or not 0 <= size < 1 << 63:
        raise ValueError("invalid recovery spool size")
    cipher = AESGCM(AESGCM.generate_key(bit_length=256))
    aad = b"antfly/recovery/spool/v1" + size.to_bytes(8, "big")
    with tempfile.TemporaryFile(dir=directory) as file:
        _seal(file, cipher, size, aad, chunks)
        # The reader owns a single authenticated block cache. A second buffer
        # could serve old bytes after an underlying verification failure.
        with _Reader(file, cipher, size, aad) as reader:
            yield reader
