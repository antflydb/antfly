"""Grade benchmark answers against each task's checklist and summarize.

Usage: grade.py <out-dir>

A small model marks each checklist item as present or absent in the answer.
The checklist items were verified by hand with grep, independently of the
graph.
"""

from __future__ import annotations

import glob
import json
import os
import statistics
import subprocess
import sys
from concurrent.futures import ThreadPoolExecutor

HERE = os.path.dirname(os.path.abspath(__file__))
with open(os.path.join(HERE, "tasks.json")) as _f:
    TASKS = {t["id"]: t for t in json.load(_f)}


def grade(path):
    with open(path) as f:
        rec = json.load(f)
    if "hits" in rec:
        return rec
    items = TASKS[rec["task"]]["expected"]
    prompt = (
        "You are grading an answer about a codebase against a checklist. For each checklist item, decide whether the "
        "answer states it (line numbers within 5 lines count as matching; a function named with a different but "
        "equivalent qualification counts). Reply with only a JSON array of booleans, one per item, in order.\n\n"
        "CHECKLIST:\n"
        + "\n".join(f"{i + 1}. {x}" for i, x in enumerate(items))
        + "\n\nANSWER:\n"
        + rec["answer"]
    )
    out = subprocess.run(
        [
            "claude",
            "-p",
            prompt,
            "--model",
            "haiku",
            "--tools",
            "",
            "--strict-mcp-config",
            "--setting-sources",
            "",
        ],
        capture_output=True,
        text=True,
        timeout=300,
        check=True,
    ).stdout
    marks = json.loads(out[out.index("[") : out.rindex("]") + 1])
    rec["hits"], rec["items"] = sum(bool(m) for m in marks[: len(items)]), len(items)
    rec["marks"] = marks
    with open(path, "w") as f:
        json.dump(rec, f, indent=1)
    return rec


def main():
    out = sys.argv[1]
    with ThreadPoolExecutor(4) as pool:
        recs = list(pool.map(grade, sorted(glob.glob(os.path.join(out, "T*.json")))))
    rows = []
    for tid, task in TASKS.items():
        row = {"task": tid, "repo": task["repo"], "kind": task["kind"]}
        for arm in ("baseline", "graph"):
            rs = [r for r in recs if r["task"] == tid and r["arm"] == arm]
            if not rs:
                continue
            row[arm] = {
                "runs": len(rs),
                "tokens": round(statistics.mean(r["total_tokens"] for r in rs)),
                "output_tokens": round(statistics.mean(r["output_tokens"] for r in rs)),
                "tool_calls": round(statistics.mean(r["tool_calls"] for r in rs), 1),
                "cost_usd": round(statistics.mean(r["cost_usd"] for r in rs), 3),
                "seconds": round(statistics.mean(r["seconds"] for r in rs)),
                "score": round(statistics.mean(r["hits"] / r["items"] for r in rs), 2),
            }
        rows.append(row)
    with open(os.path.join(out, "summary.json"), "w") as f:
        json.dump(rows, f, indent=1)
    print(
        "| Task | Kind | Tokens (base → graph) | Tool calls | Cost | Time (s) | Score |"
    )
    print("|---|---|---|---|---|---|---|")
    tot = {
        a: {"tokens": 0, "tool_calls": 0, "cost_usd": 0, "seconds": 0, "score": 0}
        for a in ("baseline", "graph")
    }
    n = 0
    for r in rows:
        if "baseline" not in r or "graph" not in r:
            continue
        b, g = r["baseline"], r["graph"]
        n += 1
        for arm, totals in tot.items():
            for k in list(totals):
                totals[k] += r[arm][k]
        print(
            f"| {r['task']} {r['repo']} | {r['kind']} | {b['tokens']:,} → {g['tokens']:,} ({(g['tokens'] / b['tokens'] - 1) * 100:+.0f}%) | {b['tool_calls']} → {g['tool_calls']} | ${b['cost_usd']:.2f} → ${g['cost_usd']:.2f} | {b['seconds']} → {g['seconds']} | {b['score']:.2f} → {g['score']:.2f} |"
        )
    if n:
        b, g = tot["baseline"], tot["graph"]
        print(
            f"| **Total** | | {b['tokens']:,} → {g['tokens']:,} ({(g['tokens'] / b['tokens'] - 1) * 100:+.0f}%) | {b['tool_calls']:.1f} → {g['tool_calls']:.1f} ({(g['tool_calls'] / b['tool_calls'] - 1) * 100:+.0f}%) | ${b['cost_usd']:.2f} → ${g['cost_usd']:.2f} ({(g['cost_usd'] / b['cost_usd'] - 1) * 100:+.0f}%) | {b['seconds']} → {g['seconds']} | {b['score'] / n:.2f} → {g['score'] / n:.2f} |"
        )


if __name__ == "__main__":
    main()
