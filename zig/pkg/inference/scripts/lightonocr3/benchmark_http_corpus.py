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
For each fixture the report retains its share of the mixed cohort's wall rate
and its completion rate during intervals with that fixture in flight. Select a
single fixture to measure isolated throughput. In-flight intervals start when a
pool worker calls the request handler and end when it returns. They include
payload construction, HTTP and response parsing/checks. They exclude executor
queueing, transcript grading, table parsing and tokenizer work. The measured
cohort wall also includes client scheduling between the first and last request.
On a shared GPU, run --collect native, unload that server, then run
--collect vllm with the same workload. --compare native.json vllm.json
--output pair.json joins those receipts without contacting either server.
Pass a second native receipt to compare against a frozen native baseline, or
add --main-receipt main.json to a native/vLLM pair to score both references
against the same candidate samples. Pre-interval receipts from the supported
legacy collector retain wall throughput and latency comparisons; mixed-arm
scores list per-document active rates only when both collectors measured them.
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

from benchmark_corpus import normalize
from benchmark_llama_memory import (
    GROUNDING_BOX,
    parsed_tables,
    quality_passes,
    read_json,
    score_case,
)


TIMING_SCHEMA = "indexed-client-interval-v1"
HTTP_HARNESS = "benchmark_http_corpus.py"
# Last collector before indexed intervals. Its request/response arithmetic and
# page grading match the indexed collector; their HTTP source hashes differ.
LEGACY_HTTP_SHA256 = "bcf166cd973fae195a0f299d410aab74dfe721c35fa8c16e17e1b97c832bddce"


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


def timed_requests(pool, request, schedule, sample_group=None):
    start = time.perf_counter()

    def measured(item):
        index, case = item
        begin = time.perf_counter() - start
        row = request(case)
        row.update(
            sample_index=index,
            start_seconds=begin,
            end_seconds=time.perf_counter() - start,
        )
        if sample_group is not None:
            row["sample_group"] = sample_group
        return row

    rows = list(pool.map(measured, enumerate(schedule)))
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
        for i, (a, b) in enumerate(zip(rows_a, rows_b)):
            for row in (a, b):
                if "sample_index" in row:
                    same_schedule &= (
                        type(row["sample_index"]) is int and row["sample_index"] == i
                    )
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
                # Legacy receipts have no request intervals. Their per-document
                # mixed wall share is algebraically the overall rate at fixed counts.
                per_document = "qualified_pages_per_active_second"
                if (
                    scope != "overall"
                    and per_document in left
                    and per_document in right
                ):
                    if left[per_document] <= right[per_document]:
                        missed.append(
                            {
                                "metric": f"{scope}.{per_document}",
                                "native": left[per_document],
                                reference_label: right[per_document],
                            }
                        )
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
        result["native_win"] = {
            "met": qualified and not missed,
            "missed": missed,
            "conditional_rate_cases": [
                name
                for name, group in native["by_case"].items()
                if qualified
                and "qualified_pages_per_active_second" in group
                and "qualified_pages_per_active_second" in reference["by_case"][name]
            ],
        }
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


def active_seconds(rows):
    """Time with one or more requests for this fixture outstanding."""
    if not rows or any(
        "start_seconds" not in r or "end_seconds" not in r for r in rows
    ):
        return None
    end = 0.0
    total = 0.0
    for start, finish in sorted((r["start_seconds"], r["end_seconds"]) for r in rows):
        total += max(0.0, finish - max(start, end))
        end = max(end, finish)
    return total


def table_digest(rows):
    return hashlib.sha256(json.dumps(rows, separators=(",", ":")).encode()).hexdigest()


def summarize_cohort(rows, wall, names):
    by_case = {}
    for name in names:
        subset = [row for row in rows if row["case"] == name]
        summary = by_case[name] = summarize(subset, wall)
        active = active_seconds(subset)
        if active:
            summary["active_request_seconds"] = active
            summary["qualified_pages_per_active_second"] = (
                summary["quality_passed"] / active
            )
    return {"wall_seconds": wall, "overall": summarize(rows, wall), "by_case": by_case}


def require_comparable_identity(work):
    for key in ("hardware", "model_revision"):
        if not isinstance(work.get(key), str) or not work[key].strip():
            raise ValueError(f"speed qualification requires {key}")


def validate_intervals(rows, concurrency, wall, sample_group=None):
    if type(wall) not in (float, int) or not math.isfinite(wall) or wall <= 0:
        raise ValueError("invalid client interval bound")
    events = []
    for index, row in enumerate(rows):
        start, end = row.get("start_seconds"), row.get("end_seconds")
        if sample_group is not None and row.get("sample_group") != sample_group:
            raise ValueError(
                "sample belongs to a different collection, cohort or phase"
            )
        if type(row.get("sample_index")) is not int or row["sample_index"] != index:
            raise ValueError("missing, duplicated or reordered sample index")
        if (
            any(
                type(v) not in (float, int) or not math.isfinite(v)
                for v in (start, end)
            )
            or not 0 <= start < end <= wall
        ):
            raise ValueError("invalid recorded request interval")
        if row["quality_passed"]:
            duration = row.get("seconds")
            if type(duration) not in (float, int) or duration > end - start + 1e-7:
                raise ValueError("HTTP latency exceeds its client interval")
        events.extend(((start, 1), (end, -1)))
    active = 0
    for _, delta in sorted(events):
        active += delta
        if active > concurrency:
            raise ValueError("recorded requests exceed allowed concurrency")


def validate_recorded_samples(
    report, samples, concurrency, work, verified, *, tables=None
):
    wall = samples["wall_seconds"]
    if type(wall) not in (float, int) or not math.isfinite(wall) or wall <= 0:
        raise ValueError("invalid measured wall interval")
    durations = []
    timed = work.get("sample_timing") == TIMING_SCHEMA
    tables = work.get("table_sha256", {}) if tables is None else tables
    if ("warmup_wall_seconds" in samples) != timed:
        raise ValueError("warmup interval contradicts the receipt schema")
    for phase in ("warmup", "measured"):
        rows = samples[phase]
        if not timed and any(
            key in row
            for row in rows
            for key in ("sample_index", "sample_group", "start_seconds", "end_seconds")
        ):
            raise ValueError("indexed samples found in an unversioned receipt")
        if timed:
            validate_intervals(
                rows,
                concurrency,
                wall if phase == "measured" else samples["warmup_wall_seconds"],
                f"{report['collection_id']}/{report['collection']}/{concurrency}/{phase}"
                if timed
                else None,
            )
        for row in rows:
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
            name = row["case"]
            expected_table = tables.get(name)
            if not (work["match_work"] or expected_table):
                continue
            digest = row.get("transcript_sha256")
            if name == "dense-table" and (
                row.get("table_matches") is not True or (timed and not expected_table)
            ):
                raise ValueError("missing dense table completeness evidence")
            key = (digest, expected_table)
            if key not in verified:
                text = report.get("transcripts", {}).get(digest)
                if (
                    not isinstance(text, str)
                    or hashlib.sha256(text.encode()).hexdigest() != digest
                ):
                    raise ValueError(
                        "recorded transcript is missing or disagrees with its digest"
                    )
                if expected_table and not any(
                    table_digest(table) == expected_table
                    for table in parsed_tables(GROUNDING_BOX.sub("", text))
                ):
                    raise ValueError(
                        "dense transcript does not contain the complete expected table"
                    )
                verified.add(key)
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


def expected_table_hashes(cases):
    return {
        case["name"]: table_digest(
            [[normalize(cell) for cell in row] for row in case["expected_table_rows"]]
        )
        for case in cases
        if case.get("expected_table_rows")
    }


def receipt_schema(report):
    work = report["workload"]
    markers = (
        "sample_timing" in work,
        "table_sha256" in work,
        "collection_id" in report,
        "fixture_manifest" in report,
    )
    if not any(markers):
        if (
            work.get("harness_sha256", {}).get(HTTP_HARNESS)
            == hashlib.sha256(Path(__file__).read_bytes()).hexdigest()
        ):
            raise ValueError("indexed collector is missing its receipt schema")
        return None
    if not all(markers) or work["sample_timing"] != TIMING_SCHEMA:
        raise ValueError("incomplete or unknown sample schema")
    harness = work.get("harness_sha256", {})
    collector = harness.get(HTTP_HARNESS)
    if (
        not isinstance(collector, str)
        or len(collector) != 64
        or any(c not in "0123456789abcdef" for c in collector)
        or collector == LEGACY_HTTP_SHA256
    ):
        raise ValueError(
            "indexed sample schema requires an indexed collector fingerprint"
        )
    value = report["collection_id"]
    if not isinstance(value, str) or uuid.UUID(value).hex != value:
        raise ValueError("missing or invalid collection identity")
    raw = report["fixture_manifest"]
    if (
        not isinstance(raw, str)
        or hashlib.sha256(raw.encode()).hexdigest() != work["manifest_sha256"]
    ):
        raise ValueError("fixture manifest disagrees with the workload digest")
    cases = json.loads(raw)["cases"]
    by_name = {case["name"]: case for case in cases}
    if len(by_name) != len(cases):
        raise ValueError("duplicate case in recorded fixture manifest")
    selected = [by_name[name] for name in work["fixture_order"]]
    if work["table_sha256"] != expected_table_hashes(selected) or (
        "dense-table" in work["fixture_order"]
        and "dense-table" not in work["table_sha256"]
    ):
        raise ValueError("table hashes disagree with the recorded fixture manifest")
    return TIMING_SCHEMA


def shared_workload(work, schema, mixed):
    if not mixed:
        return work
    # The indexed manifest and timing proof are validated against their own arm.
    # Only this audited HTTP collector update is compatible across schemas. The
    # grader/tokenizer/corpus, manifest, inputs, budgets and scheduling stay exact.
    shared = dict(work)
    harness = dict(work.get("harness_sha256") or {})
    expected = (
        hashlib.sha256(Path(__file__).read_bytes()).hexdigest()
        if schema
        else LEGACY_HTTP_SHA256
    )
    if harness.get(HTTP_HARNESS) != expected or not all(
        harness.get(k)
        == hashlib.sha256(Path(__file__).with_name(k).read_bytes()).hexdigest()
        for k in ("benchmark_llama_memory.py", "benchmark_corpus.py")
    ):
        raise ValueError("unverified cross-generation harness_sha256")
    if schema:
        del shared["sample_timing"], shared["table_sha256"]
    harness[HTTP_HARNESS] = LEGACY_HTTP_SHA256
    shared["harness_sha256"] = harness
    return shared


def compare_receipts(
    native, reference, require_match=False, require_native_win=False, *, main=None
):
    arms = [native, reference] if main is None else [native, reference, main]
    ids = [arm["collection_id"] for arm in arms if arm.get("collection_id")]
    if len(set(map(id, arms))) != len(arms) or len(set(ids)) != len(ids):
        raise ValueError("candidate and references must be independent collections")
    if main is not None and (
        reference.get("collection") != "vllm" or main.get("collection") != "native"
    ):
        raise ValueError(
            "--main-receipt requires native, vLLM and native main collections"
        )
    schemas = [receipt_schema(arm) for arm in arms]
    mixed = len(set(schemas)) > 1
    work = native["workload"]
    shared = shared_workload(work, schemas[0], mixed)
    for control, schema in zip(arms[1:], schemas[1:]):
        reference_work = shared_workload(control["workload"], schema, mixed)
        if shared != reference_work:
            different = sorted(
                k
                for k in shared.keys() | reference_work.keys()
                if k not in shared
                or k not in reference_work
                or shared[k] != reference_work[k]
            )
            raise ValueError(f"workload mismatch: {', '.join(different)}")
    tables = next(
        (
            arm["workload"]["table_sha256"]
            for arm, schema in zip(arms, schemas)
            if schema
        ),
        {},
    )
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
    collections = [("native", "native", native), (label, provider, reference)]
    if main is not None:
        collections.append(("main", "native", main))
    for _, endpoint, report in collections:
        arm_work = report["workload"]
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
                report, samples, group["concurrency"], arm_work, verified, tables=tables
            )
            samples.update(
                summarize_cohort(samples["measured"], wall, work["fixture_order"])
            )
    groups = []
    for i, width in enumerate(work["concurrency"]):
        group = {"concurrency": width}
        candidate = native["runs"][i]["native"]
        for role, endpoint, report in collections:
            samples = report["runs"][i][endpoint]
            group[role] = {
                k: samples[k] for k in ("wall_seconds", "overall", "by_case")
            }
            if role != "native":
                key = "main_comparison" if role == "main" else "comparison"
                group[key] = paired_summary(
                    candidate, samples, work["match_work"], require_native_win, role
                )
        if main is not None:
            group["passed"] = (
                group["comparison"]["passed"] and group["main_comparison"]["passed"]
            )
        groups.append(group)
    result = {"workload": work, "reference": label, "runs": groups}
    if mixed:
        result["collector_evidence"] = {
            role: {
                "sample_timing": schema,
                "harness_sha256": arm["workload"]["harness_sha256"],
            }
            for (role, _, arm), schema in zip(collections, schemas)
        }
    if main is not None:
        result["passed"] = all(group["passed"] for group in groups)
    return result


def main():
    parser = argparse.ArgumentParser(
        description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter
    )
    mode = parser.add_mutually_exclusive_group()
    mode.add_argument("--collect", choices=["native", "vllm"])
    mode.add_argument(
        "--compare", nargs=2, type=Path, metavar=("NATIVE_RECEIPT", "REFERENCE_RECEIPT")
    )
    parser.add_argument(
        "--main-receipt",
        type=Path,
        help="add an independent native main receipt to an offline native/vLLM comparison",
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
    if args.main_receipt and not args.compare:
        parser.error("--main-receipt requires --compare NATIVE VLLM")
    if args.compare:
        paths = list(args.compare) + ([args.main_receipt] if args.main_receipt else [])
        if any(path.resolve() == args.output.resolve() for path in paths):
            parser.error("comparison output must differ from all source receipts")
        try:
            sources = [path.read_bytes() for path in paths]
            if len(set(sources)) != len(sources):
                raise ValueError(
                    "candidate and references must use independent receipts"
                )
            combined = compare_receipts(
                *(json.loads(b) for b in sources[:2]),
                require_match=args.match_work,
                require_native_win=args.require_native_win,
                main=json.loads(sources[2]) if args.main_receipt else None,
            )
        except (ValueError, KeyError, TypeError, OSError) as exc:
            parser.error(str(exc))
        combined["sources"] = {
            k: {"path": str(path), "sha256": hashlib.sha256(data).hexdigest()}
            for k, path, data in zip(
                ("native", combined["reference"], "main"), paths, sources
            )
        }
        args.output.write_text(json.dumps(combined, indent=2) + "\n")
        for group in combined["runs"]:
            print(
                json.dumps(
                    {
                        "concurrency": group["concurrency"],
                        **group["comparison"],
                        **(
                            {
                                "main_comparison": group["main_comparison"],
                                "passed": group["passed"],
                            }
                            if args.main_receipt
                            else {}
                        ),
                    }
                ),
                flush=True,
            )
        return (
            0
            if all(g.get("passed", g["comparison"]["passed"]) for g in combined["runs"])
            else 1
        )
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
        "collection_id": uuid.uuid4().hex,
        "fixture_manifest": manifest_bytes.decode("utf-8"),
        "utc": datetime.now(timezone.utc).isoformat(),  # noqa: UP017 (stock macOS Python 3.9)
        "settings": {
            k: str(v) if isinstance(v, Path) else v for k, v in vars(args).items()
        },
        "workload": {
            "manifest_sha256": hashlib.sha256(manifest_bytes).hexdigest(),
            "images_sha256": images,
            "fixture_order": names,
            "sample_timing": TIMING_SCHEMA,
            "table_sha256": expected_table_hashes(cases),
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
            run_id = f"{report['collection_id']}/{endpoint}/{concurrency}"
            with ThreadPoolExecutor(max_workers=concurrency) as pool:
                warm, warm_wall = timed_requests(
                    pool, request, wave * args.warmup_waves, f"{run_id}/warmup"
                )
                count = measured_waves(report["workload"], concurrency)
                rows, wall = timed_requests(
                    pool, request, wave * count, f"{run_id}/measured"
                )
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
                "warmup_wall_seconds": warm_wall,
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
