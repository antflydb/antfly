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

"""Trace conformance: validate VOPR simulator histories against a TLA+ Trace module.

For each history index i (seed = --seed-base + i) this records one history with
`vopr run`, exports it with `vopr tla --domain <domain>`, and runs TLC on the
Trace module's `witness` section. Identical exports are checked once.

  pass      some behavior of the model explains the whole log; the shortest one
            (TLC's counterexample to TraceNotFinished) is kept as the witness,
            with each step labeled by the model action that produced it
  rejected  no behavior explains it; TLC's postcondition prints the first event
            (1-based index into the exported log) that no behavior could match
  error     record, export, or TLC failed for another reason

Outputs, under --out:
  results.jsonl   one JSON object per history (kind "trace", close to the
                  tla-check.sh --json schema)
  coverage.json   per model action: steps that matched a logged event and
                  silent steps the witnesses needed; actions never used
  histories/, ndjson/, tlc/<hash>/ (TLC log and witness per distinct export)

`--validate FILE...` skips the simulator and checks existing NDJSON files.
Run from zig/ (the Make target `tla-conformance` does). TLC jars come from
TLA2TOOLS / COMMUNITY_MODULES (scripts/tla-tools.sh) or ~/.tla-tools.
"""

import argparse
import concurrent.futures as cf
import hashlib
import json
import os
import re
import shutil
import subprocess
import sys
import time
from pathlib import Path

SCRIPT_DIR = Path(__file__).resolve().parent
ZIG_DIR = SCRIPT_DIR.parent / "zig"
UNMATCHED_RE = re.compile(r'^<<"TraceUnmatched", (\d+), "([^"]*)", "([^"]*)">>', re.M)
COUNTS_RE = re.compile(r"^(\d+) states generated, (\d+) distinct states found", re.M)
DEPTH_RE = re.compile(r"^The depth of the complete state graph search is (\d+)", re.M)


def run(cmd, **kw):
    return subprocess.run(cmd, capture_output=True, text=True, **kw)


def module_actions(spec: Path):
    """Action labels the Trace module assigns (act' = "X"), in source order."""
    return list(dict.fromkeys(re.findall(r"act' = \"([A-Za-z]+)\"", spec.read_text())))


def read_events(path: Path):
    events = []
    for line in path.read_text().splitlines():
        start = line.find("{")
        if start < 0:
            continue
        obj = json.loads(line[start:])
        if obj.get("tag") == "antfly-trace":
            events.append(obj["event"])
    return events


def tlc(spec: Path, cfg: Path, trace: Path, workdir: Path, java, jars):
    workdir.mkdir(parents=True, exist_ok=True)
    witness = workdir / "witness.json"
    witness.unlink(missing_ok=True)
    cmd = [java, "-XX:+UseParallelGC", "-cp", jars, "tlc2.TLC", "-config", str(cfg), str(spec),
           "-workers", "1", "-metadir", str(workdir / "states"), "-noGenerateSpecTE",
           "-nowarning", "-dumpTrace", "json", str(witness)]
    start = time.monotonic()
    proc = run(cmd, env={**os.environ, "JSON": str(trace)}, cwd=workdir)
    wall = round(time.monotonic() - start, 3)
    log = proc.stdout + proc.stderr
    (workdir / "tlc.log").write_text(log)
    shutil.rmtree(workdir / "states", ignore_errors=True)
    res = {"tlc_exit": proc.returncode, "wall_seconds": wall, "log": str(workdir / "tlc.log"),
           "first_unmatched": None, "witness": None, "steps": []}
    m = COUNTS_RE.search(log)
    res["states_generated"], res["distinct_states"] = (int(m[1]), int(m[2])) if m else (None, None)
    d = DEPTH_RE.search(log)
    res["depth"] = int(d[1]) if d else None
    if "Invariant TraceNotFinished is violated" in log and witness.exists():
        res["outcome"] = "pass"
        res["witness"] = str(witness)
        steps = json.loads(witness.read_text())["counterexample"]["action"]
        for before, _, after in steps:
            b, a = before[1], after[1]
            observed = a["l"] == b["l"] + 1
            res["steps"].append({"act": a["act"], "observed": observed,
                                 "event_index": b["l"] if observed else None})
    elif (u := UNMATCHED_RE.search(log)) and "Postcondition TraceAccepted" in log:
        res["outcome"] = "rejected"
        res["first_unmatched"] = {"index": int(u[1]), "name": u[2], "shardId": u[3]}
    else:
        res["outcome"] = "error"
        err = re.search(r"^Error: .*$", log, re.M)
        res["message"] = err[0] if err else f"TLC exit {proc.returncode} without a verdict"
    return res


def main():
    ap = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    ap.add_argument("--trace-model", default="TraceAntflyDistributedTransactionRecovery")
    ap.add_argument("--scenario", default="distributed-transaction",
                    help="vopr run --scenario name (distributed-transaction-lifecycle is accepted)")
    ap.add_argument("--domain", default="transaction")
    ap.add_argument("--vopr", default="zig-out/bin/vopr")
    ap.add_argument("--histories", type=int, default=200)
    ap.add_argument("--seed-base", type=int, default=1)
    ap.add_argument("--jobs", type=int, default=max(1, min(8, (os.cpu_count() or 2) // 2)))
    ap.add_argument("--out", default=".tla-conformance/latest")
    ap.add_argument("--validate", nargs="+", metavar="NDJSON", help="check existing exports only")
    ap.add_argument("--timeout", type=float, default=None, metavar="SECONDS",
                    help="kill a record or export step after this long and report the history as an error")
    args = ap.parse_args()
    args.scenario = {"distributed-transaction-lifecycle": "distributed-transaction"}.get(args.scenario, args.scenario)

    java = os.environ.get("TLA_JAVA", "java")
    tools = Path(os.environ.get("TLA_TOOLS_DIR", Path.home() / ".tla-tools"))
    jars = (f"{os.environ.get('TLA2TOOLS', tools / 'tla2tools.jar')}:"
            f"{os.environ.get('COMMUNITY_MODULES', tools / 'CommunityModules-deps.jar')}")
    out = Path(args.out).resolve()
    for sub in ("histories", "ndjson", "tlc"):
        (out / sub).mkdir(parents=True, exist_ok=True)
    tla_check = ["bash", str(SCRIPT_DIR / "tla-check.sh")]
    cfg = Path(run(tla_check + ["config", f"{args.trace_model}-witness"], cwd=ZIG_DIR, check=True).stdout.strip())
    spec = next((ZIG_DIR / "specs" / "tla").rglob(f"{args.trace_model}.tla"))
    actions = module_actions(spec)

    # 1. Record and export (or take the given files).
    if args.validate:
        items = [{"history": i, "seed": None, "trace_file": str(Path(p).resolve()), "export_seconds": None}
                 for i, p in enumerate(args.validate)]
    else:
        vopr = str(Path(args.vopr).resolve())

        def produce(i):
            seed = args.seed_base + i
            raw = out / "histories" / f"h{i:05d}.voprtrace"
            nd = out / "ndjson" / f"h{i:05d}.ndjson"
            item = {"history": i, "seed": seed, "trace_file": str(nd), "voprtrace": str(raw)}
            start = time.monotonic()
            for stage, cmd in (("record", [vopr, "run", "--scenario", args.scenario, "--seed", str(seed), "--trace-out", str(raw)]),
                               ("export", [vopr, "tla", "--trace", str(raw), "--domain", args.domain, "--out", str(nd)])):
                try:
                    p = run(cmd, timeout=args.timeout)
                except subprocess.TimeoutExpired:
                    item["error"] = f"{stage}: timeout after {args.timeout:g}s"
                    break
                if p.returncode != 0:
                    item["error"] = f"{stage}: exit {p.returncode}: {(p.stderr or p.stdout).strip()[-400:]}"
                    break
            item["export_seconds"] = round(time.monotonic() - start, 3)
            return item

        with cf.ThreadPoolExecutor(args.jobs) as pool:
            items = list(pool.map(produce, range(args.histories)))

    # 2. Validate each distinct export once.
    by_hash = {}
    event_names = {}
    for it in items:
        if "error" in it:
            continue
        trace = Path(it["trace_file"])
        it["trace_hash"] = hashlib.sha256(trace.read_bytes()).hexdigest()[:16]
        events = read_events(trace)
        it["events"] = len(events)
        for e in events:
            event_names[e["name"]] = event_names.get(e["name"], 0) + 1
        by_hash.setdefault(it["trace_hash"], it["trace_file"])
    with cf.ThreadPoolExecutor(args.jobs) as pool:
        futs = {h: pool.submit(tlc, spec, cfg, Path(f), out / "tlc" / h, java, jars) for h, f in by_hash.items()}
        verdicts = {h: f.result() for h, f in futs.items()}

    # 3. Per-history results and coverage.
    cover = {a: {"observed": 0, "silent": 0, "histories": 0} for a in actions}
    counts = {"pass": 0, "rejected": 0, "error": 0}
    first_of_hash = set()
    with open(out / "results.jsonl", "w") as fh:
        for it in items:
            rec = {"id": f"{args.trace_model}:h{it['history']:05d}", "model": args.trace_model,
                   "section": "witness", "tier": "trace", "kind": "trace", "scenario": args.scenario,
                   "history": it["history"], "seed": it["seed"], "trace_file": it["trace_file"],
                   "expected": "pass"}
            if "error" in it:
                rec.update(outcome="error", ok=False, message=it["error"], events=None)
            else:
                v = verdicts[it["trace_hash"]]
                rec.update({k: v[k] for k in ("outcome", "first_unmatched", "states_generated",
                                              "distinct_states", "depth", "wall_seconds", "tlc_exit",
                                              "log", "witness")})
                rec.update(ok=v["outcome"] == "pass", events=it["events"], trace_hash=it["trace_hash"],
                           tlc_cached=it["trace_hash"] in first_of_hash, message=v.get("message"))
                first_of_hash.add(it["trace_hash"])
                used = set()
                for s in v["steps"]:
                    c = cover.setdefault(s["act"], {"observed": 0, "silent": 0, "histories": 0})
                    c["observed" if s["observed"] else "silent"] += 1
                    used.add(s["act"])
                for a in used:
                    cover[a]["histories"] += 1
            rec["export_seconds"] = it.get("export_seconds")
            counts[rec["outcome"]] += 1
            fh.write(json.dumps(rec) + "\n")

    summary = {
        "trace_model": args.trace_model, "scenario": args.scenario, "histories": len(items),
        "distinct_exports": len(by_hash), "outcomes": counts,
        "actions": cover,
        "never_matched": [a for a in actions if cover[a]["observed"] == 0],
        "never_used": [a for a in actions if cover[a]["observed"] + cover[a]["silent"] == 0],
        "event_names": event_names,
        "note": "Counts come from one shortest witness per distinct export (BFS); another "
                "explanation could use different silent actions.",
    }
    (out / "coverage.json").write_text(json.dumps(summary, indent=2) + "\n")
    print(f"tla-conformance: {len(items)} histories, {len(by_hash)} distinct exports: "
          f"{counts['pass']} pass, {counts['rejected']} rejected, {counts['error']} error")
    for it in items:
        if "error" in it:
            print(f"  ERROR h{it['history']:05d} seed={it['seed']}: {it['error']}")
    for h, v in verdicts.items():
        if v["outcome"] != "pass":
            u = v["first_unmatched"]
            where = f"first unmatched event #{u['index']} {u['name']}({u['shardId']})" if u else v.get("message")
            print(f"  {v['outcome'].upper()} {by_hash[h]}: {where}")
    print(f"  never matched an event: {', '.join(summary['never_matched']) or '-'}")
    print(f"  results: {out / 'results.jsonl'}\n  coverage: {out / 'coverage.json'}")
    return 0 if counts["pass"] == len(items) else 1


if __name__ == "__main__":
    sys.exit(main())
