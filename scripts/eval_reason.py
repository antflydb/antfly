#!/usr/bin/env python3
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

"""Compare the retrieval agent with and without the experimental `reason` tool.

This is the evaluation gate described in zig/REASONING.md. It runs the same
questions through several arms against a running Antfly server whose corpus is
already loaded and extracted into a named graph, and reports answer F1 split
into how often a query bound an answer and how good those answers were.

Questions are JSONL, one per line: {"id": "q1", "question": "...",
"answers": ["gold", "accepted alias"]}. Convert a benchmark to this shape
first; no dataset is downloaded or assumed here.

The generator file is the JSON object sent as the agent request's `generator`.
Keep credentials out of it: reference a configured connection or the keystore.

Arms:
  retrieval       the agent over --table scopes, without the tool
  reason_catalog  the tool only, written from the graph definition
  reason_search   the tool plus table search for grounding; a query that binds
                  nothing falls back to ordinary retrieval within the same run
  reason_rules    reason_catalog with the Datalog rules in --rules, so the
                  model can use the predicates they derive
"""

from __future__ import annotations

import argparse
from collections import Counter
import json
from pathlib import Path
import re
import string
import sys
import time
import urllib.error
import urllib.request

ARMS = ("retrieval", "reason_catalog", "reason_search", "reason_rules")
GRAPH_ONLY = ("reason_catalog", "reason_rules")
SEARCH_TOOLS = [
    "add_filter",
    "semantic_search",
    "full_text_search",
    "tree_search",
    "graph_search",
    "aggregate",
]
ANSWER_STYLE = (
    "Answer with the shortest exact answer only: a name, number, date or short "
    "phrase, with no explanation. If the evidence does not support an answer, "
    "reply with exactly: unknown"
)
_ARTICLES = re.compile(r"\b(a|an|the)\b")
_PUNCTUATION = str.maketrans("", "", string.punctuation)


def normalize(text: str) -> str:
    """SQuAD-style answer normalization."""
    text = _ARTICLES.sub(" ", text.lower().translate(_PUNCTUATION))
    return " ".join(text.split())


def abstained(answer: str | None) -> bool:
    return answer is None or normalize(answer) in ("", "unknown")


def f1(prediction: str, gold: str) -> float:
    predicted, expected = normalize(prediction).split(), normalize(gold).split()
    if not predicted or not expected:
        return float(predicted == expected)
    overlap = sum((Counter(predicted) & Counter(expected)).values())
    if overlap == 0:
        return 0.0
    precision, recall = overlap / len(predicted), overlap / len(expected)
    return 2 * precision * recall / (precision + recall)


def best_f1(prediction: str | None, answers: list[str]) -> float:
    if abstained(prediction):
        return 0.0
    return max(f1(prediction, gold) for gold in answers)


def load_questions(path: Path) -> list[dict]:
    rows = [json.loads(line) for line in path.read_text().splitlines() if line.strip()]
    seen = set()
    for row in rows:
        if not isinstance(row.get("id"), str) or not row["id"] or row["id"] in seen:
            raise ValueError("question IDs must be unique non-empty strings")
        if not isinstance(row.get("question"), str) or not row["question"].strip():
            raise ValueError(f"{row['id']}: question must be a non-empty string")
        answers = row.get("answers")
        if (
            not isinstance(answers, list)
            or not answers
            or not all(isinstance(a, str) and normalize(a) for a in answers)
        ):
            raise ValueError(f"{row['id']}: answers must be non-empty strings")
        seen.add(row["id"])
    if not rows:
        raise ValueError("no questions")
    return rows


def build_request(
    arm: str,
    question: str,
    *,
    tables: list[str],
    graph: str,
    generator: dict,
    max_iterations: int,
    rules: str | None = None,
) -> dict:
    if arm not in ARMS:
        raise ValueError(f"unknown arm: {arm}")
    request = {
        "query": question,
        "queries": [] if arm in GRAPH_ONLY else [{"table": t} for t in tables],
        "stream": False,
        "max_internal_iterations": max_iterations,
        "generator": generator,
        "steps": {"generation": {}},
        "agent_knowledge": ANSWER_STYLE,
    }
    if arm == "reason_catalog":
        request["tools"] = {
            "enabled_tools": ["reason"],
            "reason_config": {"graph": graph, "grounding": "catalog"},
        }
    elif arm == "reason_rules":
        if not rules:
            raise ValueError("arm reason_rules needs --rules")
        request["tools"] = {
            "enabled_tools": ["reason"],
            "reason_config": {"graph": graph, "grounding": "catalog", "rules": rules},
        }
    elif arm == "reason_search":
        request["tools"] = {
            "enabled_tools": ["reason", *SEARCH_TOOLS],
            "reason_config": {"graph": graph, "grounding": "search"},
        }
    if arm not in GRAPH_ONLY and not tables:
        raise ValueError(f"arm {arm} needs at least one --table")
    return request


def score(row: dict, result: dict | None, seconds: float, error: str | None) -> dict:
    """One question's record. `result` is the agent's JSON result, or None."""
    result = result or {}
    answer = result.get("generation")
    proof = result.get("proof") or {}
    value = best_f1(answer, row["answers"])
    return {
        "id": row["id"],
        "answer": answer,
        "f1": value,
        "answered": not abstained(answer),
        "wrong": not abstained(answer) and value == 0.0,
        "proof_status": proof.get("status"),
        "proof_query": proof.get("query"),
        "answer_in_bindings": proof.get("answer_in_bindings"),
        "agent_status": result.get("status"),
        "llm_calls": (result.get("usage") or {}).get("llm_calls"),
        "tool_calls": result.get("tool_calls_made"),
        "seconds": seconds,
        "error": error,
    }


def _mean(values: list[float]) -> float | None:
    return sum(values) / len(values) if values else None


def summarize(records: list[dict]) -> dict:
    """Aggregate one arm. Unanswered and failed questions count as F1 0."""
    total = len(records)
    bound = [r for r in records if r["proof_status"] == "proven"]
    answered = [r for r in records if r["answered"]]
    return {
        "questions": total,
        "errors": sum(r["error"] is not None for r in records),
        "f1": _mean([r["f1"] for r in records]),
        "answered_share": len(answered) / total if total else None,
        # Of the questions the arm answered, how many were entirely wrong.
        "wrong_answer_rate": _mean([float(r["wrong"]) for r in answered]),
        # Expressiveness and tractability, in the motivating paper's terms.
        "bound_share": len(bound) / total if total else None,
        "f1_when_bound": _mean([r["f1"] for r in bound]),
        "f1_when_not_bound": _mean(
            [r["f1"] for r in records if r["proof_status"] != "proven"]
        ),
        # Proven runs whose answer restates no returned value: the model
        # derived the answer after the query instead of in it.
        "proven_answer_not_in_rows": sum(
            r.get("answer_in_bindings") is False for r in bound
        ),
        "f1_when_answer_in_rows": _mean(
            [r["f1"] for r in bound if r.get("answer_in_bindings") is True]
        ),
        "f1_when_answer_not_in_rows": _mean(
            [r["f1"] for r in bound if r.get("answer_in_bindings") is False]
        ),
        "incomplete_proofs": sum(r["proof_status"] == "incomplete" for r in records),
        "mean_seconds": _mean([r["seconds"] for r in records]),
        "mean_llm_calls": _mean(
            [r["llm_calls"] for r in records if r["llm_calls"] is not None]
        ),
        "mean_tool_calls": _mean(
            [r["tool_calls"] for r in records if r["tool_calls"] is not None]
        ),
    }


def call_agent(base_url: str, request: dict, timeout: float) -> dict:
    http = urllib.request.Request(
        base_url.rstrip("/") + "/agents/retrieval",
        data=json.dumps(request).encode(),
        headers={"Content-Type": "application/json"},
        method="POST",
    )
    with urllib.request.urlopen(http, timeout=timeout) as response:
        return json.loads(response.read())


def run_arm(arm: str, questions: list[dict], args, generator: dict, out) -> list[dict]:
    records = []
    for row in questions:
        request = build_request(
            arm,
            row["question"],
            tables=args.table,
            graph=args.graph,
            generator=generator,
            max_iterations=args.max_iterations,
            rules=args.rules.read_text() if args.rules else None,
        )
        started, result, error = time.monotonic(), None, None
        try:
            result = call_agent(args.base_url, request, args.timeout)
        except urllib.error.HTTPError as failure:
            error = f"HTTP {failure.code}: {failure.read()[:200].decode(errors='replace')}"
        except (urllib.error.URLError, TimeoutError, json.JSONDecodeError) as failure:
            error = f"{type(failure).__name__}: {failure}"
        record = score(row, result, time.monotonic() - started, error)
        records.append(record)
        if out is not None:
            out.write(json.dumps({"arm": arm, **record}) + "\n")
            out.flush()
    return records


def main(argv: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser(description=__doc__.split("\n\n")[0])
    parser.add_argument("--base-url", required=True, help="e.g. http://127.0.0.1:8080/db/v1")
    parser.add_argument("--questions", required=True, type=Path)
    parser.add_argument("--graph", required=True, help="named graph for the reason tool")
    parser.add_argument("--table", action="append", default=[], help="table scope; repeatable")
    parser.add_argument("--generator", required=True, type=Path, help="JSON generator config")
    parser.add_argument("--rules", type=Path, help="Datalog rule file for the reason_rules arm")
    parser.add_argument("--arms", default=",".join(ARMS[:3]))
    parser.add_argument("--limit", type=int)
    parser.add_argument("--max-iterations", type=int, default=16)
    parser.add_argument("--timeout", type=float, default=180.0)
    parser.add_argument("--out", type=Path, help="write per-question records as JSONL")
    args = parser.parse_args(argv)

    arms = [arm for arm in args.arms.split(",") if arm]
    for arm in arms:
        if arm not in ARMS:
            parser.error(f"unknown arm {arm!r}; choose from {', '.join(ARMS)}")
    questions = load_questions(args.questions)[: args.limit]
    generator = json.loads(args.generator.read_text())
    out = args.out.open("w") if args.out else None
    try:
        summary = {
            arm: summarize(run_arm(arm, questions, args, generator, out)) for arm in arms
        }
    finally:
        if out is not None:
            out.close()
    json.dump(summary, sys.stdout, indent=2)
    print()
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
