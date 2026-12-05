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

"""Small, redistributable fixtures for PDF extraction and retrieval qualification."""

import argparse
import zlib
from pathlib import Path

from xref_fixtures import stream

FONT = b"<< /Type /Font /Subtype /Type1 /BaseFont /Helvetica >>"


def pdf(objects, ids=None):
    ids = list(range(1, len(objects) + 1)) if ids is None else ids
    data = bytearray(b"%PDF-1.7\n")
    offsets = {0: b"0000000000 65535 f "}
    for n, obj in zip(ids, objects, strict=True):
        offsets[n] = b"%010d 00000 n " % len(data)
        data.extend(b"%d 0 obj\n%s\nendobj\n" % (n, obj))
    xref = len(data)
    data.extend(b"xref\n")
    start = 0
    rows = []
    for n, row in offsets.items():
        if n != start + len(rows):
            data.extend(b"%d %d\n" % (start, len(rows)) + b"\n".join(rows) + b"\n")
            start, rows = n, []
        rows.append(row)
    data.extend(b"%d %d\n" % (start, len(rows)) + b"\n".join(rows) + b"\n")
    data.extend(
        b"trailer\n<< /Size %d /Root 1 0 R >>\nstartxref\n%d\n%%%%EOF\n"
        % (ids[-1] + 1, xref)
    )
    return bytes(data)


def line(text, x=30, y=650):
    return b"BT /F1 12 Tf %d %d Td (%s) Tj ET\n" % (x, y, text.encode("ascii"))


def many_pages(pages, padding=0, sparse=False, empty_last=False):
    """Each page references a distinct resource/font and content stream after padding."""
    objects = [b"<< /Type /Catalog /Pages 2 0 R >>", b""] + [b"null"] * padding
    ids = list(range(1, len(objects) + 1))
    kids = []
    for n in range(pages):
        p = ids[-1] + (7 if sparse else 1)
        ids.extend(range(p, p + 4))
        kids.append(b"%d 0 R" % p)
        objects.extend(
            [
                b"<< /Type /Page /Parent 2 0 R /MediaBox [0 0 500 700] /Resources %d 0 R /Contents %d 0 R >>"
                % (p + 1, p + 3),
                b"<< /Font << /F1 %d 0 R >> >>" % (p + 2),
                FONT,
                stream(
                    b""
                    if empty_last and n + 1 == pages
                    else line(f"Searchable text from distinct page {n + 1}.")
                ),
            ]
        )
    objects[1] = b"<< /Type /Pages /Count %d /Kids [%s] >>" % (pages, b" ".join(kids))
    return pdf(objects, ids)


HEADER = "Ledger 1042.75 records the approved September payment and the final invoice."
BODY = "Orchard delivery 391.62"
COLUMNS = (
    "West account",
    "West balance 1042.75",
    "East account",
    "East balance 391.62",
)


MIXED = (
    "digital",
    "title",
    "mixed",
    "hidden",
    "decoration",
    "glyph-loss",
    "masked-loss",
    "replacement",
)


def mixed_page(kind):
    from PIL import Image, ImageDraw, ImageFont

    objects = [
        b"<< /Type /Catalog /Pages 2 0 R >>",
        b"<< /Type /Pages /Count 1 /Kids [3 0 R] >>",
        b"",
        FONT,
        b"",
    ]
    content = line("Agenda" if kind == "title" else HEADER)
    resources = b"/Font << /F1 4 0 R"
    if kind in ("mixed", "hidden", "decoration"):
        image = Image.new("L", (900, 700), 255)
        if kind != "decoration":
            ImageDraw.Draw(image).text(
                (35, 110), BODY, fill=0, font=ImageFont.load_default(size=44)
            )
        else:
            ImageDraw.Draw(image).rectangle((20, 20, 880, 680), outline=64, width=12)
        objects.append(
            stream(
                zlib.compress(image.tobytes()),
                b"/Type /XObject /Subtype /Image /ColorSpace /DeviceGray /Width 900 /Height 700 /BitsPerComponent 8 /Filter /FlateDecode",
            )
        )
        resources += b" >> /XObject << /Im 6 0 R"
        content += b"q 450 0 0 350 25 240 cm /Im Do Q\n"
        if kind == "hidden":
            content += (
                b"q BT /F1 16 Tf 3 Tr 40 525 Td (" + BODY.encode() + b") Tj ET Q\n"
            )
    if kind in ("glyph-loss", "masked-loss", "replacement"):
        resources += b" /Broken 6 0 R"
        objects.extend(
            [
                b"<< /Type /Font /Subtype /Type0 /BaseFont /MissingMap /Encoding /Identity-H /DescendantFonts [7 0 R] >>",
                b"<< /Type /Font /Subtype /CIDFontType2 /BaseFont /MissingMap /CIDSystemInfo << /Registry (Adobe) /Ordering (Identity) /Supplement 0 >> >>",
            ]
        )
        if kind == "masked-loss":
            objects[5] = objects[5][:-2] + b" /ToUnicode 8 0 R >>"
            objects.append(
                stream(
                    b"1 begincodespacerange <0000> <ffff> endcodespacerange 1 beginbfchar <0001> <0041> endbfchar"
                )
            )
        damaged = b"BT /Broken 14 Tf 40 500 Td <" + b"8001" * 18 + b"> Tj ET"
        content += (
            b"/Span << /ActualText () >> BDC " + damaged + b" EMC"
            if kind == "replacement"
            else damaged
        )
    objects[2] = (
        b"<< /Type /Page /Parent 2 0 R /MediaBox [0 0 500 700] /Resources << "
        + resources
        + b" >> >> /Contents 5 0 R >>"
    )
    objects[4] = stream(content)
    return pdf(objects)


def tagged_page(kind):
    # Paint across each row. The logical structure reads down each column.
    order = [0, 2, 1, 3]
    ops = []
    for i in order:
        text = "ABCD"[i] if kind == "remapped" else COLUMNS[i]
        op = line(text, 30 if i < 2 else 285, 640 if i % 2 == 0 else 600)
        ops.append(b"/P << /MCID %d >> BDC " % i + op + b" EMC\n")
    if kind == "artifact":
        ops.append(b"/Artifact BMC " + line("Citation 37", 30, 40) + b" EMC")
    if kind == "replacement":
        ops.append(
            b"/Span << /ActualText () >> BDC "
            + line("Hidden replacement", 30, 40)
            + b" EMC"
        )
    if kind == "loose":
        ops.append(line("Loose footnote 17", 30, 40))
    if kind == "form":
        ops.extend([b"q /Fm Do Q", b"q 1 0 0 1 0 20 cm /Fm Do Q"])
    tree = [8, 9, 10, 11]
    if kind == "duplicate":
        tree.append(9)
    if kind == "sparse":
        tree.pop()
    if kind == "dangling":
        tree[-1] = 12
    parents = b"8 0 R 9 0 R 10 0 R 11 0 R"
    if kind == "wrong-owner":
        parents = b"8 0 R 10 0 R 9 0 R 11 0 R"
    role_refs = b" ".join(b"%d 0 R" % n for n in tree)
    objects = [
        b"<< /Type /Catalog /MarkInfo << /Marked true >> /Pages 2 0 R /StructTreeRoot 6 0 R >>",
        b"<< /Type /Pages /Count 1 /Kids [3 0 R] >>",
        b"<< /Type /Page /Parent 2 0 R /MediaBox [0 0 500 700] /StructParents 0 /Resources << /Font << /F1 4 0 R >> /XObject << /Fm 13 0 R >> >> /Contents 5 0 R >>",
        FONT,
        stream(b" ".join(ops)),
        b"<< /Type /StructTreeRoot /K [" + role_refs + b"] /ParentTree 7 0 R >>",
        b"<< /Nums [0 [" + parents + b"]] >>",
    ]
    for i in range(5):
        objects.append(
            b"<< /Type /StructElem /S /%s /P 6 0 R /Pg 3 0 R /K %d >>"
            % (b"H2" if i % 2 == 0 else b"P", i)
        )
    objects.append(
        stream(
            line("Repeated form", 30, 50),
            b"/Type /XObject /Subtype /Form /BBox [0 0 500 100] /Resources << /Font << /F1 4 0 R >> >>",
        )
    )
    if kind == "remapped":
        # A and C exchange Unicode values. The set of strings still matches.
        objects[3] = FONT[:-2] + b" /ToUnicode 14 0 R >>"
        objects.append(
            stream(
                b"1 begincodespacerange <00> <ff> endcodespacerange "
                b"4 beginbfchar <41> <0043> <42> <0042> <43> <0041> <44> <0044> endbfchar"
            )
        )
    if kind == "leaf-replacement":
        objects[7] = objects[7][:-2] + b" /ActualText (Different heading) >>"
    if kind == "invalid-tree":
        objects[5] = b"42"
    if kind == "tagged-artifact":
        objects[4] = stream(b" ".join(ops).replace(b"/P <<", b"/Artifact <<", 1))
    if kind == "rotation":
        objects[2] = objects[2][:-2] + b" /Rotate 90 >>"
    if kind == "spanning":
        objects[1] = b"<< /Type /Pages /Count 2 /Kids [3 0 R 14 0 R] >>"
        objects[8] = (
            b"<< /Type /StructElem /S /P /P 6 0 R /Pg 3 0 R /K [1 << /Type /MCR /Pg 14 0 R /MCID 0 >>] >>"
        )
        objects[6] = b"<< /Nums [0 [" + parents + b"] 1 [9 0 R]] >>"
        objects.extend(
            [
                b"<< /Type /Page /Parent 2 0 R /MediaBox [0 0 500 700] /StructParents 1 /Resources << /Font << /F1 4 0 R >> >> /Contents 15 0 R >>",
                stream(
                    b"/P << /MCID 0 >> BDC " + line("Continued balance 29") + b" EMC"
                ),
            ]
        )
    return pdf(objects)


def cid_page(flattened):
    """Use identical embedded outlines and Unicode text with two CMap layouts."""
    font_path = (
        Path(__file__).resolve().parents[3]
        / "zig/lib/pdf/fonts/roboto/Roboto-Regular.ttf"
    )
    ttf = font_path.read_bytes()
    base = b"1 begincodespacerange <8100> <81ff> endcodespacerange 2 begincidchar <8101> 1 <8102> 2 endcidchar"
    child = b"1 begincidchar <8101> 3 endcidchar"
    flat = b"1 begincodespacerange <8100> <81ff> endcodespacerange 2 begincidchar <8101> 3 <8102> 2 endcidchar"
    unicode_map = b"1 begincodespacerange <8100> <81ff> endcodespacerange 2 beginbfchar <8101> <00660069> <8102> <6f22> endbfchar"
    return pdf(
        [
            b"<< /Type /Catalog /Pages 2 0 R >>",
            b"<< /Type /Pages /Kids [3 0 R] /Count 1 >>",
            b"<< /Type /Page /Parent 2 0 R /MediaBox [0 0 200 200] /Resources << /Font << /F1 4 0 R >> >> /Contents 5 0 R >>",
            b"<< /Type /Font /Subtype /Type0 /BaseFont /Roboto-Regular /Encoding 6 0 R /DescendantFonts [8 0 R] /ToUnicode 10 0 R >>",
            stream(b"BT /F1 30 Tf 60 150 Td <81018102> Tj ET"),
            stream(
                flat if flattened else b"/Fixture-V usecmap " + child,
                b"/Type /CMap /CMapName /Derived "
                + (b"/WMode 1" if flattened else b"/UseCMap 7 0 R"),
            ),
            stream(base, b"/Type /CMap /CMapName /Fixture-V /WMode 1"),
            b"<< /Type /Font /Subtype /CIDFontType2 /BaseFont /Roboto-Regular /CIDSystemInfo << /Registry (Adobe) /Ordering (Identity) /Supplement 0 >> /DW 1000 /DW2 [880 -1000] /FontDescriptor 9 0 R /CIDToGIDMap 12 0 R >>",
            b"<< /Type /FontDescriptor /FontName /Roboto-Regular /Flags 32 /FontBBox [-800 -300 1300 1100] /ItalicAngle 0 /Ascent 928 /Descent -244 /CapHeight 711 /StemV 80 /FontFile2 11 0 R >>",
            stream(unicode_map),
            stream(zlib.compress(ttf), b"/Length1 %d /Filter /FlateDecode" % len(ttf)),
            stream(bytes([0, 0, 0, 36, 0, 37, 0, 38])),
        ]
    )


# Deliberately decomposed accent and a non-BMP character. A PDF producer can
# supply a logical character sequence using a ToUnicode mapping.
LOGICAL_LINE = "עברית (A12) العربية 𐐷 cafe\u0301"


def multilingual_page(*, untagged=False):
    # Each source character gets a distinct code. An explicit space (0x20)
    # retains word boundaries. The supplementary scalar uses a surrogate pair.
    alphabet = sorted(set(LOGICAL_LINE) - {" "})
    codes = {char: i for i, char in enumerate(alphabet, 0x41)}
    codes[" "] = 0x20
    encoded = bytes(codes[ch] for ch in LOGICAL_LINE).hex().encode()
    mappings = b" ".join(
        b"<%02x> <%s>" % (code, char.encode("utf-16-be").hex().encode())
        for char, code in codes.items()
    )
    cmap = (
        b"/CIDInit /ProcSet findresource begin 12 dict begin begincmap "
        b"/CMapName /Logical def /CMapType 2 def "
        b"1 begincodespacerange <00> <ff> endcodespacerange "
        b"%d beginbfchar " % len(codes) + mappings + b" endbfchar endcmap "
        b"CMapName currentdict /CMap defineresource pop end end"
    )
    return pdf(
        [
            b"<< /Type /Catalog /Pages 2 0 R >>",
            b"<< /Type /Pages /Kids [3 0 R] /Count 1 >>",
            b"<< /Type /Page /Parent 2 0 R /MediaBox [0 0 500 700] /Resources << /Font << /F1 4 0 R /Logical 6 0 R >> >> /Contents 5 0 R >>",
            FONT,
            stream(
                b"BT /Logical 12 Tf 30 650 Td <"
                + encoded
                + b"> Tj ET\n"
                +
                # Fill and stroke simulates bold while preserving a single text operand.
                b"BT /F1 12 Tf 2 Tr 30 600 Td (Invoice) Tj ET\n"
                + line("391.62", 240, 600)
                +
                # A semantic span owns both the base glyph and the overlaid accent.
                b"/Span << /ActualText <FEFF00630061006600E9> >> BDC "
                + line("cafe", 30, 540)
                + line("'", 46, 544)
                + b" EMC\n"
                # Older writers simulate bold by drawing the same glyphs twice.
                b"/Span << /ActualText (TOTAL) >> BDC "
                + line("TOTAL", 30, 480)
                + line("TOTAL", 31, 480)
                + b" EMC\n"
                + (
                    b"BT 0 Tr ET\n"
                    + line("cafe", 30, 420)
                    + b"BT /Logical 12 Tf 47 420 Td <%02x> Tj ET\n" % codes["\u0301"]
                    + line("TOTAL", 30, 360)
                    + line("TOTAL", 31, 360)
                    + line("TOTAL", 240, 360)
                    if untagged
                    else b""
                )
            ),
            FONT[:-2] + b" /ToUnicode 7 0 R >>",
            stream(cmap),
        ]
    )


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("output", type=Path)
    parser.add_argument(
        "--quality-suite",
        action="store_true",
        help="generate the reviewed routing fixtures in OUTPUT",
    )
    parser.add_argument("--pages", type=int, default=128)
    parser.add_argument("--sparse", action="store_true")
    parser.add_argument("--padding", type=int, default=0)
    args = parser.parse_args()
    if args.pages < 1 or args.padding < 0:
        parser.error("pages must be positive and padding nonnegative")
    if args.quality_suite:
        args.output.mkdir(parents=True, exist_ok=True)
        (args.output / "multilingual.pdf").write_bytes(multilingual_page())
        data = many_pages(3)
        # A page referencing a dictionary instead of a content stream. Keep
        # xref offsets unchanged to isolate the per-page failure.
        assert data.count(b"/Contents 10 0 R") == 1
        (args.output / "failed-middle.pdf").write_bytes(
            data.replace(b"/Contents 10 0 R", b"/Contents 09 0 R")
        )
        for name in MIXED:
            (args.output / (name + ".pdf")).write_bytes(mixed_page(name))
    else:
        args.output.write_bytes(many_pages(args.pages, args.padding, args.sparse))
