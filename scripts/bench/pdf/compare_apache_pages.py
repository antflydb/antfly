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

"""Compare pinned PDFBox/Tika page extraction on generated fixtures only."""

import argparse
import hashlib
import json
import subprocess
import time
from pathlib import Path
from xml.etree import ElementTree

from page_fixtures import BODY, COLUMNS, HEADER, many_pages, mixed_page, tagged_page
from xref_fixtures import fixture

PINS = {
    "pdfbox": "ea05172dc4cd24ab914c006ef3bebc4c0e690c46e17de3bc2f9bb6ff616763fea903ff7b704f9d47c53c11c22f2241a2671b781d79fc4b8097827c56da790a0b",
    "tika": "5908760c8506d6d1f2c37b59b21b513c2451960b471dde0b353d0ac825a3ea6a809714e0651de9883f8257444b2a8c56c6982a55fed74b5e5840261aa893b650",
}
CONFIG = """<properties><parsers>
<parser class="org.apache.tika.parser.DefaultParser"><parser-exclude class="org.apache.tika.parser.pdf.PDFParser"/></parser>
<parser class="org.apache.tika.parser.pdf.PDFParser"><params><param name="ocrStrategy" type="string">NO_OCR</param></params></parser>
</parsers></properties>"""


def compare(java, binary, jars, out, tessdata=None):
    for name, jar in jars.items():
        with jar.open("rb") as stream:
            if hashlib.file_digest(stream, "sha512").hexdigest() != PINS[name]:
                raise ValueError(f"unexpected {name} JAR")
    out.mkdir(parents=True, exist_ok=True)
    config = out / "tika.xml"
    config.write_text(CONFIG)

    def invoke(case, name, *args):
        result = subprocess.run(
            [java, "-Xmx256m", "-Djava.awt.headless=true", "-jar", jars[name], *args],
            check=False,
            capture_output=True,
            timeout=60,
        )
        with (out / f"{case}-{name}.log").open("ab") as log:
            log.write(result.stderr)
        result.check_returncode()
        return result.stdout.decode()

    report = {}
    cases = {
        layout: (fixture(layout), [["CURRENT"]], ["OBSOLETE"])
        for layout in ("table", "stream", "hybrid", "incremental")
    }
    cases.update(
        {
            "three-pages": (many_pages(3), [[f"page {n}."] for n in range(1, 4)], []),
            "mixed": (mixed_page("mixed"), [[HEADER]], [BODY]),
            "tagged-fallback": (
                tagged_page("loose"),
                [[*COLUMNS, "Loose footnote 17"]],
                [],
            ),
        }
    )
    for case, (data, expected, forbidden) in cases.items():
        path = out / (case + ".pdf")
        path.write_bytes(data)
        (out / f"{case}-tika.log").write_bytes(b"")
        (out / f"{case}-pdfbox.log").write_bytes(b"")
        started = time.monotonic()
        pages = []
        for n in range(1, len(expected) + 1):
            text_path = out / f"{case}-page-{n}.txt"
            invoke(
                case,
                "pdfbox",
                "export:text",
                f"-o={text_path}",
                f"-startPage={n}",
                f"-endPage={n}",
                f"-i={path}",
            )
            pages.append(text_path.read_text())
        pdfbox_seconds = time.monotonic() - started
        started = time.monotonic()
        xhtml = invoke(case, "tika", f"--config={config}", "-x", path)
        xml = ElementTree.fromstring(xhtml)
        tika = [
            " ".join(div.itertext())
            for div in xml.findall(".//{*}div")
            if div.get("class") == "page"
        ]
        tika_seconds = time.monotonic() - started
        analysis = out / (case + ".json")
        started = time.monotonic()
        subprocess.run(
            [binary, "dump-analysis", path, analysis, "page"], check=True, timeout=30
        )
        native = [p["text"] for p in json.loads(analysis.read_text())["pages"]]
        elapsed = {
            "antfly": time.monotonic() - started,
            "tika": tika_seconds,
            "pdfbox": pdfbox_seconds,
        }
        report[case] = {"sha256": hashlib.sha256(data).hexdigest(), "engines": {}}
        for name, extracted in (("antfly", native), ("pdfbox", pages), ("tika", tika)):
            verdict = len(extracted) == len(expected)
            for page, strings in zip(extracted, expected):
                normalized = " ".join(page.split())
                verdict &= all(s in normalized for s in strings) and not any(
                    s in normalized for s in forbidden
                )
            report[case]["engines"][name] = {
                "pages": extracted,
                "elapsed_seconds": elapsed[name],
                "matches_oracle": verdict,
            }
    with binary.open("rb") as stream:
        native_hash = hashlib.file_digest(stream, "sha256").hexdigest()
    result = {
        "tools": {
            "antfly_sha256": native_hash,
            "pdfbox": "3.0.5",
            "tika": "3.2.3",
            "jar_sha512": PINS,
        },
        "cases": report,
    }

    if tessdata is not None:
        from qualify_pages import recognize

        images = {}
        for case in ("mixed", "hidden", "decoration"):
            path = out / (case + ".pdf")
            path.write_bytes(mixed_page(case))
            prefix = out / ("pdfbox-" + case)
            invoke(
                case,
                "pdfbox",
                "render",
                "-page=1",
                "-dpi=150",
                "-format=png",
                "-color=RGB",
                f"-prefix={prefix}",
                f"-i={path}",
            )
            images[case] = out / (prefix.name + "-1.png")
        result["recognized"] = recognize(binary, out, tessdata, images)
    return result


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("binary", type=Path)
    parser.add_argument("output", type=Path)
    parser.add_argument(
        "--tessdata",
        type=Path,
        help="compare recognition on Antfly and PDFBox 150-DPI rasters",
    )
    parser.add_argument("--java", default="java")
    for name in PINS:
        parser.add_argument("--" + name, type=Path, required=True)
    args = parser.parse_args()
    result = compare(
        args.java,
        args.binary.resolve(),
        {n: getattr(args, n) for n in PINS},
        args.output.resolve(),
        args.tessdata,
    )
    print(json.dumps(result, indent=2))
    raise SystemExit(
        int(
            any(
                not row["matches_oracle"]
                for case in result["cases"].values()
                for row in case["engines"].values()
            )
        )
    )
