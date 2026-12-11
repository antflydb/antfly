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

"""Compare native LightOnOCR-3 0.8B Q4_K_M and BF16 on identical page images."""

import argparse
import hashlib
import json
import os
import platform
import re
import statistics
import subprocess
from pathlib import Path

from benchmark_corpus import cer, normalize, plain_text
from benchmark_llama_memory import parsed_tables, quality_passes, score_case

HERE = Path(__file__).resolve().parent
# These are the actual weight identities, independent of directory names and manifests.
WEIGHTS = {
    "bf16": {
        "model.safetensors": "ae46aa6fd7136d57297ac006ed9ec345b7a2083feb2e99501bedcb014ca3efdf"
    },
    "q4_k_m": {
        "model.gguf": "f4d1f3148101fb75337b811379f54c45f40e227f176fb47c0e2712e337bfa4fe",
        "mmproj.gguf": "8d9c237ec8ac54b73f17f760f452b5d058c3ab472391ccaa0131705744017cdb",
    },
}


def digest(path):
    with path.open("rb") as stream:
        return hashlib.file_digest(stream, "sha256").hexdigest()


def omnidocbench_cases(root, output_dir):
    from PIL import Image

    pages = {
        page["page_info"]["image_path"]: page
        for page in json.loads((root / "OmniDocBench.json").read_text())
    }
    cases = []
    for name, filename, required in [
        (
            "exam",
            "page-d4fe8fcc-37e2-4ac1-9ae2-7d00ac937937.png",
            ["house", "basket", "building", "case", "library", "bag", "kitchen"],
        ),
        (
            "talk",
            "PPT_BaharMartonosi_page_008.png",
            ["OTHER THINGS TO CONSIDER", "Repeat key insights", "Handling Q&A"],
        ),
    ]:
        regions = sorted(
            (r for r in pages[filename]["layout_dets"] if not r["ignore"]),
            key=lambda region: region.get("order") or 0,
        )
        cases.append(
            {
                "name": name,
                "image": str((root / "images" / filename).resolve()),
                "expected": " ".join(r["text"] for r in regions),
                "required": required,
                "max_new_tokens": 512,
            }
        )
    filename = "yanbaopptmerge_PattPatelCh12.pdf_27.jpg"
    (table,) = (
        r for r in pages[filename]["layout_dets"] if r["category_type"] == "table"
    )
    (cells,) = parsed_tables(table["html"])
    image = output_dir / "symbol-table.png"
    with Image.open(root / "images" / filename) as page:
        # Keep a margin around the annotated table and exclude the slide title.
        page.crop((175, 270, 1708, 901)).save(image)
    cases.append(
        {
            "name": "symbol-table",
            "image": str(image.resolve()),
            "expected": " ".join(cell for row in cells for cell in row),
            "expected_table_rows": cells,
            "required": ["inGlobal", "inLocal", "outLocalA", "outLocalB"],
            "max_new_tokens": 512,
        }
    )
    for name, filename, annotation, field, required in [
        (
            "chinese",
            "page-74c7629d-b064-4b8f-8667-bf943f5ba367.png",
            "box_id_1",
            "text",
            ["全网有功功率", "无功功率损耗"],
        ),
        (
            "handwritten-equation",
            "page-14cd673f-d86d-45a7-a13e-2b4e1d91c08f.png",
            "box-qulu2o37",
            "latex",
            ["b", "-8", "-4"],
        ),
    ]:
        (region,) = (
            r for r in pages[filename]["layout_dets"] if r["anno_id"] == annotation
        )
        xs, ys = region["poly"][::2], region["poly"][1::2]
        image = output_dir / f"{name}.png"
        with Image.open(root / "images" / filename) as page:
            page.crop(
                (
                    max(0, int(min(xs)) - 8),
                    max(0, int(min(ys)) - 8),
                    min(page.width, round(max(xs)) + 8),
                    min(page.height, round(max(ys)) + 8),
                )
            ).save(image)
        cases.append(
            {
                "name": name,
                "image": str(image.resolve()),
                "expected": region[field],
                "required": required,
                "max_new_tokens": 192,
            }
        )
    return cases


def run_page(
    executable, model, image, case, warmups, iters, timeout, log, *, first_token=False
):
    command = [
        str(executable),
        "read",
        str(model),
        str(image),
        "--backend",
        "native",
        "--max-tokens",
        str(1 if first_token else case["max_new_tokens"]),
        "--warmup-iters",
        str(warmups),
        "--measure-iters",
        str(iters),
    ]
    if first_token:
        command.append("--allow-incomplete")
    with log.open("w") as stderr:
        result = subprocess.run(
            command,
            stdout=subprocess.PIPE,
            stderr=stderr,
            text=True,
            env={
                **os.environ,
                "TERMITE_NATIVE_DISABLE_DIRECT_QUANT": "0",
                "TERMITE_SERVER_GENERATE_TIMING": "1",
            },
            timeout=timeout,
            check=True,
        )
    reading = json.loads(result.stdout)
    if (reading["backend"], reading["executor"], reading["iterations_consistent"]) != (
        "native",
        "generation",
        True,
    ):
        raise ValueError(f"Unexpected executor or output drift; see {log}")
    row = {
        "text": reading["last_text"],
        "load_ms": reading["load_ms"],
        "p50_ms": reading["p50_ms"],
        "min_ms": reading["min_ms"],
        "max_ms": reading["max_ms"],
        "completion_tokens": reading["generated_tokens"],
        "finish": reading["completion"],
    }
    phases = [
        {key: int(value) for key, value in re.findall(r"(\w+)=(\d+)", line)}
        for line in log.read_text().splitlines()
        if line.startswith("generate_timing_ms:")
    ]
    if len(phases) != iters + warmups:
        raise ValueError(f"Expected one timing record per read; see {log}")
    row["warmup_phase_ms"] = phases[:warmups]
    row["phase_ms"] = phases[warmups:]
    if first_token:
        if row["completion_tokens"] != 1:
            raise ValueError(f"Expected a single generated token; see {log}")
        return row
    row["raw_cer"] = cer(case["expected"], row["text"])
    score_case(row, case)
    row["passed"] = quality_passes(
        {**row, "finish": "stop" if row["finish"] == "complete" else row["finish"]}
    )
    return row


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument(
        "--reader", required=True, type=Path, help="antfly-inference-dev executable"
    )
    parser.add_argument("--bf16", required=True, type=Path)
    parser.add_argument("--q4-k-m", required=True, type=Path)
    corpus = parser.add_mutually_exclusive_group()
    corpus.add_argument("--cases", type=Path, default=HERE / "corpus/cases.json")
    corpus.add_argument(
        "--omnidocbench",
        type=Path,
        help="directory containing OmniDocBench.json and images/",
    )
    parser.add_argument("--warmups", type=int, default=1)
    parser.add_argument("--output-dir", type=Path, required=True)
    parser.add_argument("--iterations", type=int, default=3)
    parser.add_argument(
        "--timeout", type=int, default=1200, help="seconds per variant per page"
    )
    args = parser.parse_args()
    if min(args.iterations, args.timeout) < 1:
        parser.error("iterations and timeout must be positive")
    if args.warmups < 0:
        parser.error("warmups must be nonnegative")
    executable = args.reader.resolve(strict=True)
    models = {"bf16": args.bf16.resolve(), "q4_k_m": args.q4_k_m.resolve()}
    for variant, model in models.items():
        for name, expected in WEIGHTS[variant].items():
            if digest(model / name) != expected:
                parser.error(f"{variant} weight digest mismatch for {name}")
        if variant == "q4_k_m" and list(model.glob("*.safetensors")):
            parser.error("the Q4_K_M directory also contains a dense checkpoint")
    sidecars = {}
    for name in (
        "config.json",
        "generation_config.json",
        "tokenizer.json",
        "vocab.json",
        "merges.txt",
        "tokenizer_config.json",
        "chat_template.jinja",
        "preprocessor_config.json",
        "processor_config.json",
        "model_manifest.json",
    ):
        sidecars[name] = digest(models["bf16"] / name)
        if sidecars[name] != digest(models["q4_k_m"] / name):
            parser.error(f"paired model sidecars differ for {name}")
    args.output_dir.mkdir(parents=True, exist_ok=True)
    cases = (
        omnidocbench_cases(args.omnidocbench, args.output_dir)
        if args.omnidocbench
        else json.loads(args.cases.read_text())["cases"]
    )
    if not cases or len({case["name"] for case in cases}) != len(cases):
        parser.error("expected a nonempty case manifest with unique names")
    report = {
        "binary_sha256": digest(executable),
        "weight_sha256": WEIGHTS,
        "shared_sidecar_sha256": sidecars,
        "cpu_affinity": sorted(os.sched_getaffinity(0))
        if hasattr(os, "sched_getaffinity")
        else None,
        "warmup_iterations": args.warmups,
        "measure_iterations": args.iterations,
        "machine": platform.machine(),
        "cpu_threads": os.environ.get("ANTFLY_INFERENCE_CPU_THREADS"),
        "reference_sha256": digest(
            args.omnidocbench / "OmniDocBench.json" if args.omnidocbench else args.cases
        ),
        "cases": [],
    }
    path = args.output_dir / "report.json"
    for index, case in enumerate(cases):
        image = (args.cases.parent / case["image"]).resolve(strict=True)
        entry = {
            "name": case["name"],
            "image_sha256": digest(image),
            "max_tokens": case["max_new_tokens"],
        }
        for variant in list(models) if index % 2 == 0 else list(reversed(models)):
            print(f"{case['name']} {variant}", flush=True)
            log = args.output_dir / f"{index}-{variant}.log"
            try:
                entry[variant] = run_page(
                    executable,
                    models[variant],
                    image,
                    case,
                    args.warmups,
                    args.iterations,
                    args.timeout,
                    log,
                )
            except (subprocess.SubprocessError, ValueError, KeyError) as exc:
                with log.open("a") as stderr:
                    print(f"Qualification error: {exc}", file=stderr)
                entry[variant] = {
                    "passed": False,
                    "error": type(exc).__name__,
                    "log": log.name,
                }
                print(f"{variant} failed on {case['name']}. See {log}", flush=True)
        base, quant = entry["bf16"], entry["q4_k_m"]
        if "text" in base and "text" in quant:
            entry["speedup"] = base["p50_ms"] / quant["p50_ms"]
            entry["paired_plain_cer"] = cer(
                plain_text(base["text"]), plain_text(quant["text"])
            )
            entry["same_transcript"] = normalize(base["text"]) == normalize(
                quant["text"]
            )
        report["cases"].append(entry)
        path.write_text(json.dumps(report, indent=2) + "\n")
    report["all_quality_passed"] = all(
        c[v]["passed"] for c in report["cases"] for v in models
    )
    speedups = [c["speedup"] for c in report["cases"] if "speedup" in c]
    report["median_page_speedup"] = statistics.median(speedups) if speedups else None
    path.write_text(json.dumps(report, indent=2) + "\n")
    return 0 if report["all_quality_passed"] else 1


if __name__ == "__main__":
    raise SystemExit(main())
