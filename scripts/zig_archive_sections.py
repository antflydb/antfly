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

"""Read native code ranges from 64-bit little-endian relocatable objects.

Hashes cover emitted bytes before relocation. Equal bytes can reference
different targets and are not proof that two implementations can be folded.
"""

import hashlib
import mmap
import re
import struct
from collections import defaultdict


def members(image):
    if image[:8] != b"!<arch>\n":
        yield image
        return
    offset = 8
    while offset < len(image):
        name, size, end = struct.unpack_from("16s32x10s2s", image, offset)
        offset += 60
        stop = offset + int(size)
        if stop < offset or end != b"`\n" or stop > len(image):
            raise ValueError("malformed ar member")
        if name.startswith(b"#1/"):
            length = int(name[3:])
            name = bytes(image[offset : offset + length]).rstrip(b"\0")
            offset += length
        if name.strip() not in (b"/", b"//", b"/SYM64/") and not name.startswith(
            b"__.SYMDEF"
        ):
            yield image[offset:stop]
        offset = stop + stop % 2


def string(table, start):
    end = table.find(b"\0", start)
    if end < start:
        raise ValueError("invalid symbol string offset")
    return table[start:end].decode(errors="replace")


def macho(obj):
    if struct.unpack_from("<I", obj, 12)[0] != 1:
        raise ValueError("expected Mach-O object")
    sections = {}
    pos = 32
    count = 0
    symbols = None
    for _ in range(struct.unpack_from("<I", obj, 16)[0]):
        cmd, length = struct.unpack_from("<II", obj, pos)
        if cmd == 0x19:
            for i in range(struct.unpack_from("<I", obj, pos + 64)[0]):
                count += 1
                name, _, address, size, offset = struct.unpack_from(
                    "<16s16sQQI", obj, pos + 72 + i * 80
                )
                if name.rstrip(b"\0") == b"__text":
                    sections[count] = address, size, offset
        elif cmd == 2:
            symbols = struct.unpack_from("<IIII", obj, pos + 8)
        pos += length
    if not symbols:
        for _, size, offset in sections.values():
            yield None, offset, size
        return
    start, n, strings, length = symbols
    names = bytes(obj[strings : strings + length])
    labels = defaultdict(dict)
    for index in range(n):
        key, typ, section, _, address = struct.unpack_from(
            "<IBBHQ", obj, start + index * 16
        )
        if section not in sections or typ & 0xEE != 0x0E:
            continue
        name = string(names, key)
        if re.fullmatch(r"l?tmp\d+", name):
            continue
        old = labels[section].get(address)
        if not old or len(name) > len(old):
            labels[section][address] = name
    for section, (base, size, offset) in sections.items():
        end = base + size
        for address, name in sorted(labels[section].items(), reverse=True):
            if not base <= address <= end:
                raise ValueError("symbol outside Mach-O text")
            yield name, offset + address - base, end - address
            end = address
        if end > base:
            yield None, offset, end - base


def elf(obj):
    if struct.unpack_from("<H", obj, 16)[0] != 1:
        raise ValueError("expected ELF object")
    start = struct.unpack_from("<Q", obj, 40)[0]
    stride, count = struct.unpack_from("<HH", obj, 58)

    def section(i):
        return struct.unpack_from("<IIQQQQIIQQ", obj, start + i * stride)

    if not count:
        count = section(0)[5]
    if stride < 64 or count > (len(obj) - start) // stride:
        raise ValueError("invalid ELF section table")
    sections = [section(i) for i in range(count)]
    # Each SHT_SYMTAB_SHNDX links to one symbol table and has one
    # 32-bit section index per symbol, including non-functions.
    extended = {s[6]: s[4:6] for s in sections if s[1] == 18}
    labels = defaultdict(list)
    for table, (_, kind, _, _, offset, size, link, _, _, step) in enumerate(sections):
        if kind != 2:  # SHT_SYMTAB
            continue
        if step < 24 or size % step or offset + size > len(obj):
            raise ValueError("invalid ELF symbol table")
        data, length = sections[link][4:6]
        names = bytes(obj[data : data + length])
        for pos in range(offset, offset + size, step):
            key, info, _, idx, addr, n = struct.unpack_from("<IBBHQQ", obj, pos)
            if info & 15 != 2 or not n:
                continue
            if idx == 0xFFFF:  # SHN_XINDEX
                base_index, length = extended.get(table, (0, 0))
                entry = 4 * ((pos - offset) // step)
                if entry + 4 > length or base_index + length > len(obj):
                    raise ValueError("missing or truncated extended ELF indexes")
                idx = struct.unpack_from("<I", obj, base_index + entry)[0]
                if not 0 < idx < len(sections):
                    raise ValueError("invalid extended ELF index")
            elif idx == 0 or idx >= 0xFF00:
                # Undefined and reserved indexes are not section numbers.
                continue
            elif idx >= len(sections):
                raise ValueError("invalid ELF section index")
            _, _, flags, base, data, extent, *_ = sections[idx]
            if not flags & 4:
                continue
            if not base <= addr <= base + extent - n:
                raise ValueError("symbol outside ELF text")
            labels[idx].append((addr - base, -n, string(names, key)))

    # Stripped objects often retain only a handful of exported symbols.
    # Account for every file-backed executable byte, including alignment
    # gaps. Prefer the longest alias and never hash a partial function.
    for idx, (_, kind, flags, _, offset, size, *_) in enumerate(sections):
        if not flags & 4 or kind == 8 or not size:  # SHT_NOBITS has no payload
            continue
        cursor = 0
        for start, negative_size, name in sorted(labels.get(idx, ())):
            if start > cursor:
                yield None, offset + cursor, start - cursor
            end = start - negative_size
            if start >= cursor:
                yield name or None, offset + start, -negative_size
            elif end > cursor:
                yield None, offset + cursor, end - cursor
            cursor = max(cursor, end)
        if cursor < size:
            yield None, offset + cursor, size - cursor


def code_ranges(path):
    with (
        path.open("rb") as src,
        mmap.mmap(src.fileno(), 0, access=mmap.ACCESS_READ) as image,
        memoryview(image) as view,
    ):
        found = False
        for obj in members(view):
            found = True
            with obj:
                if obj[:4] == b"\xcf\xfa\xed\xfe":
                    reader = macho
                elif obj[:6] == b"\x7fELF\x02\x01":
                    reader = elf
                else:
                    raise ValueError(
                        f"{path}: expected native 64-bit objects, not bitcode or thin archives"
                    )
                for name, offset, length in reader(obj):
                    if offset + length > len(obj):
                        raise ValueError("truncated code section")
                    if length and name is None:
                        yield None, length, None
                    elif length:
                        yield (
                            name,
                            length,
                            hashlib.sha256(obj[offset : offset + length]).digest(),
                        )
        if not found:
            raise ValueError("empty archive")
