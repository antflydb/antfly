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

"""Generate equivalent PDFs and sparse xref assembly workloads without a PDF writer."""

import argparse
import struct
from pathlib import Path


def stream(payload, fields=b""):
    return b"<< %s /Length %d >>\nstream\n%s\nendstream" % (
        fields,
        len(payload),
        payload,
    )


def fixture(layout, extra_objects=0):
    pdf = bytearray(b"%PDF-1.7\n%\xff\xff\xff\xff\n")
    entries = {0: (0, 0, 65535)}

    def obj(number, body):
        entries[number] = (1, len(pdf), 0)
        pdf.extend(b"%d 0 obj\n%s\nendobj\n" % (number, body))

    def groups(numbers):
        result = []
        for number in sorted(numbers):
            if result and result[-1][-1] + 1 == number:
                result[-1].append(number)
            else:
                result.append([number])
        return result

    def xref_stream(rows):
        offset = len(pdf)
        rows = dict(rows)
        rows[8] = (1, offset, 0)
        index = b" ".join(b"%d %d" % (g[0], len(g)) for g in groups(rows))
        payload = b"".join(struct.pack(">BIH", *rows[n]) for n in sorted(rows))
        obj(
            8,
            stream(
                payload,
                b"/Type /XRef /Root 1 0 R /W [1 4 2] /Index [%s] /Size %d"
                % (index, max(entries.keys() | rows.keys()) + 1),
            ),
        )
        return offset

    def table(rows, trailer=b""):
        offset = len(pdf)
        pdf.extend(b"xref\n")
        for group in groups(rows):
            pdf.extend(b"%d %d\n" % (group[0], len(group)))
            for n in group:
                kind, field, generation = rows[n]
                pdf.extend(
                    b"%010d %05d %s \n" % (field, generation, b"n" if kind else b"f")
                )
        pdf.extend(
            b"trailer\n<< /Root 1 0 R /Size %d %s >>\n" % (max(entries) + 1, trailer)
        )
        return offset

    def finish(offset):
        pdf.extend(b"startxref\n%d\n%%%%EOF\n" % offset)

    obj(1, b"<< /Type /Catalog /Pages 2 0 R >>")
    obj(2, b"<< /Type /Pages /Kids [3 0 R] /Count 1 >>")
    obj(
        3,
        b"<< /Type /Page /Parent 2 0 R /MediaBox [0 0 220 90] /Resources 6 0 R /Contents 4 0 R >>",
    )
    obj(4, stream(b"/Print Do"))
    obj(5, b"<< /Type /Font /Subtype /Type1 /BaseFont /Helvetica >>")
    for number, word in ((9, b"CURRENT"), (10, b"OBSOLETE")):
        obj(
            number,
            stream(
                b"BT /F1 16 Tf 12 42 Td (%s) Tj ET" % word,
                b"/Type /XObject /Subtype /Form /BBox [0 0 220 90] /Resources << /Font << /F1 5 0 R >> >>",
            ),
        )
    resources = b"<< /XObject << /Print 9 0 R >> >>"
    for i in range(extra_objects):
        # Keep object IDs sparse without materializing /Size entries.
        obj(100 + 512 * i, b"null")
    previous = b""
    if layout == "incremental":
        obj(6, b"<< /XObject << /Print 10 0 R >> >>")
        previous_offset = table(entries)
        finish(previous_offset)
        previous = b"/Prev %d" % previous_offset
        entries[10] = (0, 0, 1)
    if layout == "table":
        obj(6, resources)
        finish(table(entries))
    else:
        obj(7, stream(b"6 0 " + resources, b"/Type /ObjStm /N 1 /First 4"))
        compressed = (2, 7, 0)
        if layout == "stream":
            finish(xref_stream({**entries, 6: compressed}))
        else:
            supplemental = xref_stream({6: compressed})
            entries[6] = (0, 0, 0)
            rows = {n: entries[n] for n in (6, 7, 8, 10)} if previous else entries
            finish(table(rows, b"/XRefStm %d %s" % (supplemental, previous)))
    return bytes(pdf)


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("directory", type=Path)
    parser.add_argument("--extra-objects", type=int, default=0)
    args = parser.parse_args()
    if not 0 <= args.extra_objects < (2**32 - 100) // 512:
        parser.error("--extra-objects must fit sparse PDF object IDs")
    args.directory.mkdir(parents=True, exist_ok=True)
    for layout in ("table", "stream", "hybrid", "incremental"):
        (args.directory / f"xref-{layout}.pdf").write_bytes(
            fixture(layout, args.extra_objects)
        )
