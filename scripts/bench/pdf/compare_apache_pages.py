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
import base64
import hashlib
import json
import os
import signal
import subprocess
import sys
import time
from pathlib import Path
from xml.etree import ElementTree

from page_fixtures import (
    FONT,
    HEADER,
    LOGICAL_LINE,
    line,
    many_pages,
    mixed_page,
    multilingual_page,
    pdf,
    tagged_page,
)
from xref_fixtures import fixture, stream

PINS = {
    "pdfbox": "ea05172dc4cd24ab914c006ef3bebc4c0e690c46e17de3bc2f9bb6ff616763fea903ff7b704f9d47c53c11c22f2241a2671b781d79fc4b8097827c56da790a0b",
    "tika": "5908760c8506d6d1f2c37b59b21b513c2451960b471dde0b353d0ac825a3ea6a809714e0651de9883f8257444b2a8c56c6982a55fed74b5e5840261aa893b650",
}
CONFIG = """<properties><parsers>
<parser class="org.apache.tika.parser.DefaultParser"><parser-exclude class="org.apache.tika.parser.pdf.PDFParser"/></parser>
<parser class="org.apache.tika.parser.pdf.PDFParser"><params><param name="ocrStrategy" type="string">NO_OCR</param></params></parser>
</parsers></properties>"""


def run_timed_group(args, *, check, timeout, capture_output=False):
    pipe = subprocess.PIPE if capture_output else None
    with subprocess.Popen(
        args, stdout=pipe, stderr=pipe, start_new_session=True
    ) as child:
        try:
            stdout, stderr = child.communicate(timeout=timeout)
        except BaseException:
            # GNU time is the direct child. Its JVM also owns the output pipes.
            try:
                os.killpg(child.pid, signal.SIGKILL)
            except ProcessLookupError:
                pass
            raise
    result = subprocess.CompletedProcess(args, child.returncode, stdout, stderr)
    if check:
        result.check_returncode()
    return result


def compare(java, binary, jars, out, tessdata=None):
    for name, jar in jars.items():
        with jar.open("rb") as source:
            if hashlib.file_digest(source, "sha512").hexdigest() != PINS[name]:
                raise ValueError(f"unexpected {name} JAR")
    out.mkdir(parents=True, exist_ok=True)
    config = out / "tika.xml"
    config.write_text(CONFIG)

    peak_rss = {}

    def measured(case, engine, args, *, check, **kwargs):
        if sys.platform != "linux" or not Path("/usr/bin/time").is_file():
            return subprocess.run(args, check=check, **kwargs)
        # GNU time measures this child alone, including its JVM. RUSAGE_CHILDREN
        # would leak a previous case's high-water mark into subsequent results.
        usage = out / f"{case}-{engine}.rss"
        result = run_timed_group(
            ["/usr/bin/time", "-o", usage, "-f", "%M", *args], check=check, **kwargs
        )
        if result.returncode == 0:
            peak_rss[case, engine] = int(usage.read_text().strip()) * 1024
        return result

    def invoke(case, name, *args):
        result = measured(
            case,
            name,
            [java, "-Xmx256m", "-Djava.awt.headless=true", "-jar", jars[name], *args],
            check=False,
            capture_output=True,
            timeout=60,
        )
        with (out / f"{case}-{name}.log").open("ab") as log:
            log.write(result.stderr)
        result.check_returncode()
        return result.stdout.decode()

    # Compile once and use the same pinned PDFBox classes for every case.
    compiler = Path(java).with_name("javac") if os.path.dirname(str(java)) else "javac"
    subprocess.run(
        [
            compiler,
            "-cp",
            jars["pdfbox"],
            "-d",
            out,
            Path(__file__).with_name("PdfBoxPages.java"),
        ],
        check=True,
        timeout=60,
    )
    report = {}
    cases = {
        layout: (fixture(layout), ["CURRENT"])
        for layout in ("table", "stream", "hybrid", "incremental")
    }
    cases.update(
        {
            "opposite-order": (
                pdf(
                    [
                        b"<< /Type /Catalog /Pages 2 0 R >>",
                        b"<< /Type /Pages /Kids [3 0 R] /Count 1 >>",
                        b"<< /Type /Page /Parent 2 0 R /MediaBox [0 0 500 700] /Resources << /Font << /F1 4 0 R >> >> /Contents 5 0 R >>",
                        FONT,
                        stream(line("Bottom", 40, 100) + line("Top", 40, 600)),
                    ]
                ),
                ["Top Bottom"],
            ),
            "trailing-blank": (
                many_pages(2, empty_last=True),
                ["Searchable text from distinct page 1.", ""],
            ),
            # The page tree contains two leaves, the second without content.
            # A reader trusting the stale /Count would invent a third page.
            "stale-page-count": (
                many_pages(2)
                .replace(b"/Count 2", b"/Count 3")
                .replace(b"/Contents 10 0 R", b"/Unused__ 10 0 R"),
                ["Searchable text from distinct page 1.", ""],
            ),
            "three-pages": (
                many_pages(3),
                [f"Searchable text from distinct page {n}." for n in range(1, 4)],
            ),
            "unicode": (
                multilingual_page(),
                [LOGICAL_LINE + " Invoice 391.62 café TOTAL"],
            ),
            "untagged-overlay": (
                multilingual_page(untagged=True),
                [LOGICAL_LINE + " Invoice 391.62 café TOTAL cafe\u0301 TOTAL TOTAL"],
            ),
            "mixed": (mixed_page("mixed"), [HEADER]),
            "tagged-fallback": (
                tagged_page("loose"),
                [
                    "West account East account West balance 1042.75 East balance 391.62 Loose footnote 17"
                ],
            ),
        }
    )
    for case, (data, expected) in cases.items():
        path = out / (case + ".pdf")
        path.write_bytes(data)
        (out / f"{case}-tika.log").write_bytes(b"")
        (out / f"{case}-pdfbox.log").write_bytes(b"")
        started = time.monotonic()
        result = measured(
            case,
            "pdfbox",
            [
                java,
                "-Xmx256m",
                "-Djava.awt.headless=true",
                "-cp",
                os.pathsep.join(map(str, [out, jars["pdfbox"]])),
                "PdfBoxPages",
                path,
            ],
            capture_output=True,
            check=False,
            timeout=60,
        )
        (out / f"{case}-pdfbox.log").write_bytes(result.stderr)
        result.check_returncode()
        count_line, *lines = result.stdout.splitlines()
        count = int(count_line)
        if len(lines) != 2 * count:
            raise ValueError(
                f"{case}: incomplete PDFBox output for {count} physical pages"
            )
        decoded = [base64.b64decode(line, validate=True).decode() for line in lines]
        pages, positional = decoded[:count], decoded[count:]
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
        measured(
            case,
            "antfly",
            [binary, "dump-analysis", path, analysis, "page"],
            check=True,
            timeout=30,
        )
        analyzed = json.loads(analysis.read_text())["pages"]
        native = [page["text"] for page in analyzed]
        if case == "unicode":
            (page,) = analyzed
            encoded = page["text"].encode()

            def slice_span(span, encoded=encoded):
                return encoded[span["start"] : span["end"]].decode()

            for run in page["runs"][:3]:
                assert slice_span(run["span"]) == run["text"] and run["bbox"]
            assert page["runs"][1]["bbox"][2] < page["runs"][2]["bbox"][0]
            assert [slice_span(s["output_span"]) for s in page["semantic_spans"]] == [
                "café",
                "TOTAL",
            ]
            for span in page["semantic_spans"]:
                assert (
                    span["output_bounds"] and span["run_end"] - span["run_start"] == 2
                )
        if case == "untagged-overlay":
            [page] = analyzed
            base, accent, left, overprint, right = page["runs"][-5:]
            assert base["span"]["end"] == accent["span"]["start"]
            assert (
                page["text"]
                .encode()[base["span"]["start"] : accent["span"]["end"]]
                .decode()
                == "cafe\u0301"
            )
            assert overprint["span"] is None and left["bbox"][2] < right["bbox"][0]
            assert page["text"].endswith("TOTAL TOTAL\n")
        elapsed = {
            "antfly": time.monotonic() - started,
            "tika": tika_seconds,
        }
        report[case] = {"sha256": hashlib.sha256(data).hexdigest(), "engines": {}}
        report[case]["oracle_pages"] = expected
        report[case]["peak_rss_bytes"] = {
            engine: peak_rss.get((case, engine))
            for engine in ("antfly", "pdfbox", "tika")
        }
        report[case]["pdfbox_page_count"] = count
        report[case]["pdfbox_elapsed_seconds"] = pdfbox_seconds
        for name, extracted in (
            ("antfly", native),
            ("pdfbox-stream", pages),
            ("pdfbox-position", positional),
            ("tika", tika),
        ):
            verdict = [" ".join(page.split()) for page in extracted] == expected
            # Preserve a separately reported known reference divergence. A changed
            # reference result should force review even if it improves fidelity.
            expected_behavior = verdict
            if case == "unicode":
                if name == "antfly":
                    expected_behavior = verdict = extracted == [
                        LOGICAL_LINE + "\nInvoice 391.62\ncafé\nTOTAL\n"
                    ]
                else:
                    apache_line = "𐐷 cafe\u0301 ةيبرعلا (A12) תירבע"
                    expected_behavior = [" ".join(p.split()) for p in extracted] == [
                        apache_line + " Invoice 391.62 café TOTAL"
                    ]
            if case == "untagged-overlay" and name != "antfly":
                ending = "TOTALTOTAL TOTAL" if name == "tika" else "TOTAL TOTAL"
                expected_behavior = [" ".join(p.split()) for p in extracted] == [
                    "𐐷 cafe\u0301 ةيبرعلا (A12) תירבע Invoice 391.62 café TOTAL cafe\u0301 "
                    + ending
                ]
            if case == "opposite-order":
                ordered = "Bottom Top" if name != "pdfbox-position" else "Top Bottom"
                expected_behavior = [" ".join(p.split()) for p in extracted] == [
                    ordered
                ]
            report[case]["engines"][name] = {
                "pages": extracted,
                **({"elapsed_seconds": elapsed[name]} if name in elapsed else {}),
                "matches_oracle": verdict,
                "expected_behavior": expected_behavior,
            }
    with binary.open("rb") as source:
        native_hash = hashlib.file_digest(source, "sha256").hexdigest()
    result = {
        "tools": {
            "antfly_sha256": native_hash,
            "pdfbox": "3.0.5",
            "tika": "3.2.3",
            "jar_sha512": PINS,
        },
        "cases": report,
    }

    from qualify_render_geometry import compare as compare_geometry

    result["render_geometry"] = compare_geometry(binary, java, jars["pdfbox"], out)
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
            not all(v["passed"] for v in result["render_geometry"].values())
            or any(
                not row["expected_behavior"]
                for case in result["cases"].values()
                for row in case["engines"].values()
            )
        )
    )
