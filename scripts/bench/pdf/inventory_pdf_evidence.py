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

"""Report external CMap names alongside native page loss, and secondary-content presence.

For explicitly selected local qualification PDFs. Resource declarations identify
candidates for investigation; they do not establish that a particular font was used.
"""

import argparse
import json
import re
import subprocess
import tempfile
from collections import Counter
from pathlib import Path

from pypdf import PdfReader
from pypdf.generic import NameObject, StreamObject

# CMap programs use PostScript tokens. Skip quoted data without interpreting it.
_CMAP_TOKEN = re.compile(
    rb"%[^\r\n]*|\(|<~|<<|<|/?[^\x00\t\n\f\r ()<>\[\]{}/%]+|[^\x00\t\n\f\r ]"
)
_STRING_DELIMITER = re.compile(rb"\\[\s\S]|[()]")


def program_bases(data):
    pos = 0
    previous = b""
    while match := _CMAP_TOKEN.search(data, pos):
        token, pos = match[0], match.end()
        if token.startswith(b"%"):
            continue
        if token == b"(":
            depth = 1
            while depth:
                delimiter = _STRING_DELIMITER.search(data, pos)
                if delimiter is None:
                    return
                pos = delimiter.end()
                depth += (delimiter[0] == b"(") - (delimiter[0] == b")")
        elif token in (b"<", b"<~"):
            close = b">" if token == b"<" else b"~>"
            end = data.find(close, pos)
            if end == -1:
                return
            pos = end + len(close)
        elif token == b"usecmap" and previous.startswith(b"/") and len(previous) > 1:
            yield previous.decode("ascii", errors="backslashreplace")
        previous = token


def named_maps(resources):
    names = set()
    visited = set()

    pending = [(resources, "resources")] if resources else []
    while pending:
        ref, kind = pending.pop()
        obj = ref.get_object()
        key = (kind, id(obj))
        if key in visited:
            continue
        visited.add(key)
        if kind == "resources":
            for font in obj["/Font"].values() if "/Font" in obj else ():
                pending.append((font, "font"))
            for x in obj["/XObject"].values() if "/XObject" in obj else ():
                form = x.get_object()
                if form.get("/Subtype") == "/Form" and "/Resources" in form:
                    pending.append((form["/Resources"], "resources"))
        elif kind == "font":
            for field in ("/Encoding", "/ToUnicode"):
                if field in obj and (
                    field == "/ToUnicode" or obj.get("/Subtype") == "/Type0"
                ):
                    pending.append((obj[field], "map"))
        elif isinstance(obj, NameObject):
            names.add(str(obj))
        elif isinstance(obj, StreamObject):
            if "/UseCMap" in obj:
                pending.append((obj["/UseCMap"], "map"))
            names.update(program_bases(obj.get_data()))

    return sorted(names - {"/Identity-H", "/Identity-V"})


def inventory(binary, path, out):
    r = PdfReader(path)
    root = r.trailer["/Root"]
    result = subprocess.run(
        [binary, "dump-analysis", path, out, "page"],
        capture_output=True,
        check=False,
        timeout=120,
    )
    if result.returncode:
        return {
            "file": path.name,
            "native_error": result.stderr.decode(errors="replace")[-400:],
        }
    pages = []
    for i, (p, n) in enumerate(
        zip(r.pages, json.loads(out.read_text())["pages"], strict=True), 1
    ):
        fonts = named_maps(p.get("/Resources"))
        diag = n["diagnostics"]
        annots = (
            Counter(str(a.get_object().get("/Subtype")) for a in p["/Annots"])
            if "/Annots" in p
            else {}
        )
        pages.append(
            {
                "page": i,
                "external_cmaps": fonts,
                "glyph_mappings": diag["glyph_mappings"],
                "corrected_startxref": diag["startxref_corrected"],
                "annotations": dict(annots),
            }
        )
    return {
        "file": path.name,
        "acroform": "/AcroForm" in root,
        "xfa": "/XFA" in root["/AcroForm"] if "/AcroForm" in root else False,
        "embedded_files": (
            "/EmbeddedFiles" in root["/Names"] if "/Names" in root else False
        ),
        "pages": pages,
    }


if __name__ == "__main__":
    p = argparse.ArgumentParser(description=__doc__)
    p.add_argument("binary", type=Path)
    p.add_argument("files", type=Path, nargs="+")
    args = p.parse_args()
    with tempfile.TemporaryDirectory() as folder:
        print(
            json.dumps(
                [
                    inventory(args.binary.resolve(), path, Path(folder) / "native.json")
                    for path in args.files
                ],
                indent=2,
            )
        )
