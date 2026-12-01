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

"""Compare two running LightOnOCR servers using one image per HTTP request.

Pass full native /ml/v1/read and vLLM /v1/chat/completions
URLs. For dense tables use make_corpus.py --dense --output-dir DIR, then
--manifest DIR/cases.json --cases dense-table. Use --cases invoice for short
latency and omit --cases for the mixed corpus. --match-work requires the
checkpoint's tokenizer.json and the Python tokenizers package. Set the
servers' model revision, preprocessing, template and cache policies explicitly.
Per-fixture throughput in a mixed run is that fixture's share of the measured
wall interval. Select a single fixture to measure its isolated throughput.
On a shared GPU, run --collect native, unload that server, then run
--collect vllm with the same workload. --compare native.json vllm.json
--output pair.json joins those receipts without contacting either server.
Pass a second native receipt to compare against a frozen native baseline.
--require-native-win additionally checks strict matched work, faster p50 and
p95 overall and on each fixture, and higher wall pages/s at every concurrency.
"""

import argparse
import base64
import hashlib
import json
import math
import statistics
import time
import uuid
from concurrent.futures import ThreadPoolExecutor
from datetime import datetime, timezone
from functools import lru_cache, partial
from pathlib import Path
from urllib.error import HTTPError

from benchmark_llama_memory import quality_passes, read_json, score_case


def run_request(endpoint, url, model, case, timeout):
    body = {"model": model, "max_tokens": case["max_new_tokens"]}
    headers = {}
    if endpoint == "native":
        body["images"] = [{"url": case["uri"]}]
        headers["X-Antfly-Inference-Timeout-Ms"] = str(timeout * 1000)
    else:
        image = {
            "type": "image_url",
            "image_url": {"url": case["uri"]},
            "uuid": uuid.uuid4().hex,
        }
        body.update(
            messages=[{"role": "user", "content": [image]}],
            temperature=0,
            chat_template_kwargs={"enable_thinking": False},
        )
    started = time.perf_counter()
    row = {"case": case["name"]}
    try:
        reply = read_json(url, body, timeout=timeout, headers=headers)
        row["seconds"] = time.perf_counter() - started
        if endpoint == "native":
            (item,) = reply["data"]
            finish = (
                "stop" if item["status"] == "complete" else f"reader:{item['status']}"
            )
            text = item["text"]
        else:
            (choice,) = reply["choices"]
            finish = choice["finish_reason"]
            text = choice["message"]["content"]
            if choice["message"].get("refusal") or choice["message"].get("tool_calls"):
                raise ValueError("chat response contains a refusal or tool call")
            if choice["message"].get("reasoning_content") or choice["message"].get(
                "reasoning"
            ):
                raise ValueError(
                    "image-only OCR generated a separate reasoning response"
                )
        if not isinstance(finish, str) or not isinstance(text, str) or not text.strip():
            raise ValueError("missing finish reason or OCR text")
        usage = reply.get("usage")
        count = usage.get("completion_tokens") if isinstance(usage, dict) else None
        row.update(
            finish=finish,
            text=text,
            usage=usage,
            output_budget_reached=count >= case["max_new_tokens"]
            if type(count) is int and count > 0
            else None,
        )
    except HTTPError as exc:
        with exc:
            row["error"] = f"HTTP {exc.code}: {exc.read(1500).decode(errors='replace')}"
    except (OSError, KeyError, ValueError, TypeError) as exc:
        row["error"] = str(exc)
    return row


def timed_requests(pool, request, schedule):
    start = time.perf_counter()
    rows = list(pool.map(request, schedule))
    return rows, time.perf_counter() - start


def token_work(row):
    usage = row.get("usage") or {}
    if (
        not isinstance(usage, dict)
        or type(usage.get("completion_tokens")) is not int
        or usage["completion_tokens"] <= 0
    ):
        return None
    prompt = usage.get("prompt_tokens")
    count = row.get("visible_tokens")
    if type(prompt) is not int or prompt <= 0 or type(count) is not int or count <= 0:
        return None
    tokens = row.get("visible_ids_sha256")
    transcript = row.get("transcript_sha256")
    if not tokens or not transcript:
        return None
    return prompt, count, tokens, transcript


def same_token_work(native, reference, reference_label):
    work = token_work(native)
    if work is None or work != token_work(reference):
        return False
    # vLLM can include the terminal EOS in its HTTP usage. Retokenizing
    # identical text alone would also accept unrelated extra decoder work.
    difference = (
        reference["usage"]["completion_tokens"] - native["usage"]["completion_tokens"]
    )
    return difference == 0 or (
        reference_label == "vllm"
        and difference == 1
        and native["usage"]["completion_tokens"] == work[1]
        and native.get("finish") == reference.get("finish") == "stop"
    )


def summarize(rows, wall):
    ok = [row["seconds"] for row in rows if row["quality_passed"]]
    valid = [row for row in rows if row["quality_passed"]]
    visible = [row.get("visible_tokens") for row in valid]
    return {
        "requests": len(rows),
        "quality_passed": len(ok),
        "p50_ms": statistics.median(ok) * 1000 if ok else None,
        "p95_ms": sorted(ok)[math.ceil(len(ok) * 0.95) - 1] * 1000 if ok else None,
        "qualified_pages_per_wall_second": len(ok) / wall,
        "qualified_visible_tokens_per_wall_second": sum(visible) / wall
        if visible and all(type(n) is int for n in visible)
        else None,
    }


def paired_summary(
    native, reference, strict, require_native_win=False, reference_label="vllm"
):
    same_schedule = True
    mismatches = {}
    for phase in ("warmup", "measured"):
        rows_a, rows_b = native[phase], reference[phase]
        same_schedule &= bool(rows_a) and [r["case"] for r in rows_a] == [
            r["case"] for r in rows_b
        ]
        mismatches[phase] = [
            i
            for i, (a, b) in enumerate(zip(rows_a, rows_b))
            if not same_token_work(a, b, reference_label)
        ]
    matched = same_schedule and not any(mismatches.values())
    qualified = (
        same_schedule
        and (matched or not (strict or require_native_win))
        and all(
            row["quality_passed"]
            for run in (native, reference)
            for row in run["warmup"] + run["measured"]
        )
    )
    result = {
        "qualified": qualified,
        "native_win": None,
        "token_work_matches": matched,
        "work_mismatches": mismatches if strict else None,
    }
    if qualified:
        result[f"native_pages_per_second_over_{reference_label}"] = (
            reference["wall_seconds"] / native["wall_seconds"]
        )
        result["native_latency_speedup"] = {
            key: reference["overall"][key] / native["overall"][key]
            for key in ("p50_ms", "p95_ms")
        }
    if require_native_win:
        missed = []
        if qualified:
            groups = [("overall", native["overall"], reference["overall"])]
            groups.extend(
                (f"by_case.{name}", left, reference["by_case"][name])
                for name, left in native["by_case"].items()
            )
            for scope, left, right in groups:
                for metric in ("p50_ms", "p95_ms"):
                    if not left[metric] < right[metric]:
                        missed.append(
                            {
                                "metric": f"{scope}.{metric}",
                                "native": left[metric],
                                reference_label: right[metric],
                            }
                        )
            rate = "qualified_pages_per_wall_second"
            if not native["overall"][rate] > reference["overall"][rate]:
                missed.append(
                    {
                        "metric": f"overall.{rate}",
                        "native": native["overall"][rate],
                        reference_label: reference["overall"][rate],
                    }
                )
        result["native_win"] = {"met": qualified and not missed, "missed": missed}
    result["passed"] = qualified and (
        not require_native_win or result["native_win"]["met"]
    )
    return result


def wave_for(cases, concurrency):
    return cases * math.ceil(concurrency / len(cases))


def measured_waves(work, concurrency):
    minimum = work.get("min_samples_per_case", 0)
    if type(minimum) is not int or minimum < 0:
        raise ValueError("min_samples_per_case must be a nonnegative integer")
    copies_per_wave = math.ceil(concurrency / len(work["fixture_order"]))
    return max(work["waves"], math.ceil(minimum / copies_per_wave))


def summarize_cohort(rows, wall, names):
    return {
        "wall_seconds": wall,
        "overall": summarize(rows, wall),
        "by_case": {
            name: summarize([r for r in rows if r["case"] == name], wall)
            for name in names
        },
    }


def require_comparable_identity(work):
    for key in ("hardware", "model_revision"):
        if not isinstance(work.get(key), str) or not work[key].strip():
            raise ValueError(f"speed qualification requires {key}")


def validate_recorded_samples(report, samples, concurrency, work, verified):
    wall = samples["wall_seconds"]
    if type(wall) not in (float, int) or not math.isfinite(wall) or wall <= 0:
        raise ValueError("invalid measured wall interval")
    durations = []
    for phase in ("warmup", "measured"):
        for row in samples[phase]:
            if not row["quality_passed"]:
                continue
            seconds = row.get("seconds")
            if (
                type(seconds) not in (float, int)
                or not math.isfinite(seconds)
                or seconds <= 0
            ):
                raise ValueError("invalid HTTP latency on a successful request")
            if phase == "measured":
                durations.append(seconds)
            if not work["match_work"]:
                continue
            digest = row.get("transcript_sha256")
            if digest not in verified:
                text = report.get("transcripts", {}).get(digest)
                if (
                    not isinstance(text, str)
                    or hashlib.sha256(text.encode()).hexdigest() != digest
                ):
                    raise ValueError(
                        "recorded transcript is missing or disagrees with its digest"
                    )
                verified.add(digest)
            completion = (row.get("usage") or {}).get("completion_tokens")
            if (
                row.get("output_budget_reached") is not False
                or type(completion) is not int
                or completion >= work["max_output_tokens"][row["case"]]
                or not quality_passes(row)
            ):
                raise ValueError(
                    "recorded quality contradicts completion, output budget or accuracy evidence"
                )
    # The same monotonic client clock brackets all measured HTTP calls. No
    # single call can outlast the whole interval, and at most C can overlap.
    if max(durations, default=0) > wall * (1 + 1e-9) or math.fsum(
        durations
    ) > concurrency * wall * (1 + 1e-9):
        raise ValueError("HTTP latencies exceed the measured concurrency/wall interval")


def compare_receipts(native, reference, require_match=False, require_native_win=False):
    work = native["workload"]
    if work != reference["workload"]:
        different = sorted(
            k
            for k in work.keys() | reference["workload"].keys()
            if work.get(k) != reference["workload"].get(k)
        )
        raise ValueError(f"workload mismatch: {', '.join(different)}")
    if (require_match or require_native_win) and not work["match_work"]:
        raise ValueError("--match-work requires strict collection for both receipts")
    if (
        not work["fixture_order"]
        or not work["concurrency"]
        or min(*work["concurrency"], work["warmup_waves"], work["waves"]) < 1
    ):
        raise ValueError("empty workload or nonpositive concurrency/wave count")
    if require_native_win:
        require_comparable_identity(work)
    provider = reference.get("collection")
    if provider not in ("native", "vllm"):
        raise ValueError("expected a single-endpoint native or vllm reference receipt")
    label = "baseline" if provider == "native" else "vllm"
    for endpoint, report in (("native", native), (provider, reference)):
        if report.get("collection") != endpoint:
            raise ValueError(f"expected a single-endpoint {endpoint} receipt")
        if [r["concurrency"] for r in report["runs"]] != work["concurrency"]:
            raise ValueError(f"incomplete {endpoint} concurrency schedule")
        verified = set()
        for group in report["runs"]:
            wave = wave_for(work["fixture_order"], group["concurrency"])
            samples = group[endpoint]
            for phase, count in (
                ("warmup", work["warmup_waves"]),
                ("measured", measured_waves(work, group["concurrency"])),
            ):
                if [r["case"] for r in samples[phase]] != wave * count:
                    raise ValueError(
                        f"incomplete or reordered {endpoint} {phase} schedule"
                    )
            wall = samples["wall_seconds"]
            validate_recorded_samples(
                report, samples, group["concurrency"], work, verified
            )
            samples.update(
                summarize_cohort(samples["measured"], wall, work["fixture_order"])
            )
    groups = []
    for n, v in zip(native["runs"], reference["runs"]):
        group = {
            "concurrency": n["concurrency"],
            "comparison": paired_summary(
                n["native"], v[provider], work["match_work"], require_native_win, label
            ),
        }
        for endpoint, samples in (("native", n["native"]), (label, v[provider])):
            group[endpoint] = {
                k: samples[k] for k in ("wall_seconds", "overall", "by_case")
            }
        groups.append(group)
    return {"workload": work, "reference": label, "runs": groups}


def main():
    parser = argparse.ArgumentParser(
        description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter
    )
    mode = parser.add_mutually_exclusive_group()
    mode.add_argument("--collect", choices=["native", "vllm"])
    mode.add_argument(
        "--compare", nargs=2, type=Path, metavar=("NATIVE_RECEIPT", "REFERENCE_RECEIPT")
    )
    parser.add_argument("--native-url")
    parser.add_argument("--vllm-url")
    parser.add_argument("--native-model")
    parser.add_argument("--vllm-model")
    parser.add_argument(
        "--hardware", help="physical device identifier shared by both phases"
    )
    parser.add_argument(
        "--model-revision",
        help="pinned checkpoint revision shared by the two serving aliases",
    )
    parser.add_argument(
        "--manifest",
        type=Path,
        default=Path(__file__).resolve().parent / "corpus/cases.json",
    )
    parser.add_argument("--cases", nargs="+", help="fixture names, in schedule order")
    parser.add_argument("--concurrency", nargs="+", type=int, default=[1])
    parser.add_argument(
        "--min-samples-per-case",
        type=int,
        default=0,
        help="extend measured waves at each concurrency to collect this many requests per fixture",
    )
    parser.add_argument("--warmup-waves", type=int, default=1)
    parser.add_argument(
        "--waves",
        type=int,
        default=3,
        help="full measured waves; each covers every fixture and fills concurrency",
    )
    parser.add_argument("--timeout", type=int, default=600, help="seconds per request")
    parser.add_argument("--first", choices=["native", "vllm"], default="native")
    parser.add_argument(
        "--require-native-win",
        action="store_true",
        help="fail the comparison on any missed latency or throughput target; implies --match-work",
    )
    parser.add_argument(
        "--match-work",
        action="store_true",
        help="require matching transcripts, prompt lengths, measured completion work and visible IDs on every pair",
    )
    parser.add_argument("--tokenizer-json", type=Path)
    parser.add_argument("--output", type=Path, required=True)
    args = parser.parse_args()
    if args.require_native_win:
        if args.collect:
            parser.error(
                "use --match-work for collection and --require-native-win for comparison"
            )
        args.match_work = True
    args.output.parent.mkdir(parents=True, exist_ok=True)
    if args.compare:
        if any(path.resolve() == args.output.resolve() for path in args.compare):
            parser.error("comparison output must differ from both source receipts")
        try:
            sources = [path.read_bytes() for path in args.compare]
            combined = compare_receipts(
                *(json.loads(b) for b in sources),
                require_match=args.match_work,
                require_native_win=args.require_native_win,
            )
        except (ValueError, KeyError, TypeError, OSError) as exc:
            parser.error(str(exc))
        combined["sources"] = {
            k: {"path": str(path), "sha256": hashlib.sha256(data).hexdigest()}
            for k, path, data in zip(
                ("native", combined["reference"]), args.compare, sources
            )
        }
        args.output.write_text(json.dumps(combined, indent=2) + "\n")
        for group in combined["runs"]:
            print(
                json.dumps(
                    {"concurrency": group["concurrency"], **group["comparison"]}
                ),
                flush=True,
            )
        return 0 if all(g["comparison"]["passed"] for g in combined["runs"]) else 1
    endpoints = (
        [args.collect]
        if args.collect
        else [args.first, "vllm" if args.first == "native" else "native"]
    )
    for endpoint in endpoints:
        if not getattr(args, endpoint + "_url") or not getattr(
            args, endpoint + "_model"
        ):
            parser.error(
                f"{endpoint} collection requires --{endpoint}-url and --{endpoint}-model"
            )
    if min(*args.concurrency, args.waves, args.warmup_waves, args.timeout) < 1:
        parser.error("concurrency, wave counts and timeout must be positive")
    if args.min_samples_per_case < 0:
        parser.error("--min-samples-per-case must be nonnegative")
    if args.timeout > 3600:
        parser.error("native request timeout supports at most 3600 seconds")
    if len(set(args.concurrency)) != len(args.concurrency):
        parser.error("concurrency settings must be unique")
    if args.require_native_win:
        try:
            require_comparable_identity(vars(args))
        except ValueError as exc:
            parser.error(str(exc))
    if args.match_work and not args.tokenizer_json:
        parser.error("--match-work requires --tokenizer-json")
    tokenizer = None
    if args.tokenizer_json:
        from tokenizers import Tokenizer

        tokenizer = Tokenizer.from_file(str(args.tokenizer_json))
        tokenizer.no_truncation()
        tokenizer.no_padding()
    manifest_bytes = args.manifest.read_bytes()
    manifest = json.loads(manifest_bytes)["cases"]
    by_name = {case["name"]: case for case in manifest}
    names = args.cases or list(by_name)
    if (
        len(by_name) != len(manifest)
        or not names
        or len(set(names)) != len(names)
        or set(names) - by_name.keys()
    ):
        parser.error("fixture names must be known, unique and nonempty")
    cases = [by_name[name] for name in names]
    images = {}
    for case in cases:
        if case["name"] == "dense-table" and not case.get("expected_table_rows"):
            parser.error(
                "dense-table requires expected_table_rows from make_corpus.py --dense"
            )
        data = (args.manifest.parent / case["image"]).read_bytes()
        images[case["name"]] = hashlib.sha256(data).hexdigest()
        case["uri"] = "data:image/png;base64," + base64.b64encode(data).decode()

    # Score and tokenize unique outputs after the HTTP interval. Dense CER
    # is quadratic and must never consume client worker time during a load.
    @lru_cache(maxsize=256)
    def grade(name, finish, text):
        row = {"finish": finish, "text": text}
        score_case(row, by_name[name])
        fields = {k: row[k] for k in ("cer", "missing", "table_matches")}
        fields["quality_passed"] = quality_passes(row)
        if tokenizer:
            ids = tokenizer.encode(text, add_special_tokens=False).ids
            fields.update(
                visible_tokens=len(ids),
                visible_ids_sha256=hashlib.sha256(json.dumps(ids).encode()).hexdigest(),
            )
        return fields

    report = {
        "collection": args.collect or "paired",
        "utc": datetime.now(timezone.utc).isoformat(),  # noqa: UP017 (stock macOS Python 3.9)
        "settings": {
            k: str(v) if isinstance(v, Path) else v for k, v in vars(args).items()
        },
        "workload": {
            "manifest_sha256": hashlib.sha256(manifest_bytes).hexdigest(),
            "images_sha256": images,
            "fixture_order": names,
            "max_output_tokens": {c["name"]: c["max_new_tokens"] for c in cases},
            "tokenizer_sha256": hashlib.sha256(
                args.tokenizer_json.read_bytes()
            ).hexdigest()
            if tokenizer
            else None,
            "harness_sha256": {
                name: hashlib.sha256(
                    Path(__file__).with_name(name).read_bytes()
                ).hexdigest()
                for name in (
                    "benchmark_http_corpus.py",
                    "benchmark_llama_memory.py",
                    "benchmark_corpus.py",
                )
            },
            **{
                k: getattr(args, k)
                for k in (
                    "concurrency",
                    "warmup_waves",
                    "min_samples_per_case",
                    "waves",
                    "timeout",
                    "match_work",
                    "hardware",
                    "model_revision",
                )
            },
        },
        "transcripts": {},
        "runs": [],
    }
    passed = True
    for concurrency in args.concurrency:
        wave = wave_for(cases, concurrency)
        cohort = {"concurrency": concurrency}
        for endpoint in endpoints:
            request = partial(
                run_request,
                endpoint,
                getattr(args, endpoint + "_url"),
                getattr(args, endpoint + "_model"),
                timeout=args.timeout,
            )
            with ThreadPoolExecutor(max_workers=concurrency) as pool:
                warm, _ = timed_requests(pool, request, wave * args.warmup_waves)
                count = measured_waves(report["workload"], concurrency)
                rows, wall = timed_requests(pool, request, wave * count)
            for row in warm + rows:
                if "text" in row:
                    text = row.pop("text")
                    row.update(grade(row["case"], row["finish"], text))
                    # A client cannot distinguish a natural stop on the last
                    # allowed token from a provider masking length exhaustion.
                    row["quality_passed"] &= row["output_budget_reached"] is False
                    digest = hashlib.sha256(text.encode()).hexdigest()
                    row["transcript_sha256"] = digest
                    report["transcripts"][digest] = text
                else:
                    row["quality_passed"] = False
            cohort[endpoint] = {
                **summarize_cohort(rows, wall, names),
                "warmup": warm,
                "measured": rows,
            }
        if args.collect:
            cohort["collection_qualified"] = all(
                row["quality_passed"]
                and (not args.match_work or token_work(row) is not None)
                for row in warm + rows
            )
            status = {"collection_qualified": cohort["collection_qualified"]}
            passed &= cohort["collection_qualified"]
        else:
            status = cohort["comparison"] = paired_summary(
                cohort["native"],
                cohort["vllm"],
                args.match_work,
                args.require_native_win,
            )
            passed &= status["passed"]
        report["runs"].append(cohort)
        args.output.write_text(json.dumps(report, indent=2) + "\n")
        print(json.dumps({"concurrency": concurrency, **status}), flush=True)
    return 0 if passed else 1


if __name__ == "__main__":
    raise SystemExit(main())
