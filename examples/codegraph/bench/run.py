"""Compare a coding agent with and without the code graph.

Usage: run.py <checkout-dir> <out-dir> [--model sonnet] [--reps 1] [--jobs 4]

Each task in tasks.json runs twice per repetition in a headless Claude Code
session: once with the stock tools (baseline) and once with the stock tools
plus the codegraph MCP server (graph). Token use, tool calls and the final
answer are recorded; grade.py scores the answers against each task's
checklist.
"""

from __future__ import annotations

import argparse
import json
import os
import subprocess
import sys
import time
from concurrent.futures import ThreadPoolExecutor

HERE = os.path.dirname(os.path.abspath(__file__))
TOOLS = ["Read", "Grep", "Glob", "Bash"]
PROMPT = (
    "Answer a question about the source code under the current directory, which holds two "
    "repositories: antfly/ and colony/. Do not modify anything. Answer concisely, naming each "
    "relevant function with its file path and line number."
)
GRAPH_PROMPT = (
    " A code graph of both repositories is available through the codegraph MCP tools "
    "(codegraph_search, codegraph_explore, codegraph_impact). Prefer them to grep and file reads for "
    "finding definitions, callers and call paths; fall back to grep or reading files when the graph "
    "does not answer the question or when you need to confirm a result."
)


def run_one(task, arm, rep, args):
    out_path = os.path.join(args.out, f"{task['id']}.{arm}.{rep}.json")
    if os.path.exists(out_path):
        with open(out_path) as f:
            return json.load(f)
    mcp = {"mcpServers": {}}
    tools = list(TOOLS)
    if arm == "graph":
        mcp["mcpServers"]["codegraph"] = {
            "command": sys.executable,
            "args": [os.path.join(HERE, "..", "mcp_server.py")],
            "env": {
                "ANTFLY_URL": args.antfly_url,
                "CODEGRAPH_ROOTS": f"antfly={args.checkout}/antfly,colony={args.checkout}/colony",
            },
        }
        tools += [
            "mcp__codegraph__codegraph_search",
            "mcp__codegraph__codegraph_explore",
            "mcp__codegraph__codegraph_impact",
        ]
    cmd = [
        "claude",
        "-p",
        task["prompt"],
        "--model",
        args.model,
        "--output-format",
        "stream-json",
        "--verbose",
        "--strict-mcp-config",
        "--mcp-config",
        json.dumps(mcp),
        "--tools",
        ",".join(TOOLS),
        "--allowedTools",
        ",".join(tools),
        "--setting-sources",
        "",
        "--append-system-prompt",
        PROMPT + (GRAPH_PROMPT if arm == "graph" else ""),
    ]
    t0 = time.time()
    proc = subprocess.run(
        cmd,
        cwd=args.checkout,
        capture_output=True,
        text=True,
        timeout=1800,
        check=False,
    )
    calls, result = {}, None
    for line in proc.stdout.splitlines():
        try:
            ev = json.loads(line)
        except ValueError:
            continue
        if ev.get("type") == "assistant":
            for block in ev["message"].get("content", []):
                if block.get("type") == "tool_use":
                    name = block["name"].replace("mcp__codegraph__", "")
                    calls[name] = calls.get(name, 0) + 1
        elif ev.get("type") == "result":
            result = ev
    if result is None:
        raise RuntimeError(f"{task['id']} {arm}: no result ({proc.stderr[:300]})")
    u = result.get("usage", {})
    rec = {
        "task": task["id"],
        "arm": arm,
        "rep": rep,
        "model": args.model,
        "input_tokens": u.get("input_tokens", 0),
        "cache_creation_tokens": u.get("cache_creation_input_tokens", 0),
        "cache_read_tokens": u.get("cache_read_input_tokens", 0),
        "output_tokens": u.get("output_tokens", 0),
        "cost_usd": result.get("total_cost_usd"),
        "turns": result.get("num_turns"),
        "tool_calls": sum(calls.values()),
        "tools": calls,
        "seconds": round(time.time() - t0, 1),
        "answer": result.get("result", ""),
    }
    rec["total_tokens"] = (
        rec["input_tokens"]
        + rec["cache_creation_tokens"]
        + rec["cache_read_tokens"]
        + rec["output_tokens"]
    )
    with open(out_path, "w") as f:
        json.dump(rec, f, indent=1)
    print(
        f"{task['id']:>4} {arm:<8} rep{rep} tokens={rec['total_tokens']:>8} calls={rec['tool_calls']:>3} ${rec['cost_usd']:.2f} {rec['seconds']}s",
        flush=True,
    )
    return rec


def main():
    ap = argparse.ArgumentParser()
    ap.add_argument("checkout")
    ap.add_argument("out")
    ap.add_argument("--model", default="sonnet")
    ap.add_argument("--reps", type=int, default=1)
    ap.add_argument("--jobs", type=int, default=4)
    ap.add_argument("--antfly-url", default="http://127.0.0.1:8080")
    ap.add_argument("--tasks", default="")
    args = ap.parse_args()
    args.checkout = os.path.abspath(args.checkout)
    os.makedirs(args.out, exist_ok=True)
    with open(os.path.join(HERE, "tasks.json")) as f:
        tasks = json.load(f)
    if args.tasks:
        tasks = [t for t in tasks if t["id"] in args.tasks.split(",")]
    jobs = [
        (t, arm, rep)
        for rep in range(args.reps)
        for t in tasks
        for arm in ("baseline", "graph")
    ]
    with ThreadPoolExecutor(args.jobs) as pool:
        list(pool.map(lambda j: run_one(*j, args), jobs))


if __name__ == "__main__":
    main()
