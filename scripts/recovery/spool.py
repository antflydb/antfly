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
        return self._position

    def seek(self, offset, whence=io.SEEK_SET):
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

    def readinto(self, buffer):
        from cryptography.exceptions import InvalidTag

        if not buffer or self._position >= self._size:
            return 0
        index, offset = divmod(self._position, BLOCK)
        if self._index != index:
            length = min(BLOCK, self._size - index * BLOCK) + TAG
            self._file.seek(index * (BLOCK + TAG))
            sealed = self._file.read(length)
            if len(sealed) != length:
                raise ValueError("truncated recovery spool")
            try:
                self._block = self._cipher.decrypt(_nonce(index), sealed, self._aad)
            except InvalidTag:
                raise ValueError("invalid recovery spool block") from None
            self._index = index
        count = min(len(buffer), len(self._block) - offset)
        buffer[:count] = memoryview(self._block)[offset : offset + count]
        self._position += count
        return count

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
        with io.BufferedReader(_Reader(file, cipher, size, aad)) as reader:
            yield reader
