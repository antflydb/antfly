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
Trace module's `positive` section (every invariant and property on every
reachable state, then TraceAccepted), and, if that passes, on its `witness`
section for the labeled steps. Identical exports are checked once.

  pass      the positive section passed, and the witness section stopped on
            TraceNotFinished alone: TLC's counterexample to it is the shortest
            behavior that explains the whole log, kept as the witness, with
            each step labeled by the model action that produced it
  rejected  no behavior explains it; TLC's postcondition prints the first event
            (1-based index into the exported log) that no behavior could match
  violation the positive section reached a state that violates an invariant
            or property (`violated` names it)
  error     record, export, or TLC failed for another reason, the input had no
            trace events, or the two sections disagreed

Outputs, under --out:
  results.jsonl   one JSON object per history (kind "trace", close to the
                  tla-check.sh --json schema)
  coverage.json   per model action: steps that matched a logged event and
                  silent steps the witnesses needed; actions never used
  histories/, ndjson/, tlc/<hash>/ (TLC log and witness per distinct export)

`--validate FILE...` skips the simulator and checks existing NDJSON files.

Raft (`--domain raft`): events carry tag "trace". The metadata campaign
export traces one Raft group (3 nodes, restarts included), so it is checked
whole. `--segment raft` instead splits a file holding several cluster
lifecycles with scripts/tla-segment-raft-trace.py (it would wrongly cut at a
node restart); a history then passes only if every segment passes, and
segments the splitter skips are counted, not checked.
`--run-arg` passes extra arguments to `vopr run` (e.g. `--transitions 64`).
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
VIOLATED_RE = re.compile(
    r"^Error: (?:Invariant|Action property|Temporal property) ([A-Za-z0-9_!]+) (?:is |was )?violated", re.M)
TEMPORAL_RE = re.compile(r"^Error: Temporal properties were violated", re.M)
WITNESS_MAX_BYTES = 4 << 20


def run(cmd, **kw):
    return subprocess.run(cmd, capture_output=True, text=True, **kw)


def module_actions(spec: Path):
    """Action labels the Trace module assigns (act' = "X"), in source order."""
    return list(dict.fromkeys(re.findall(r"act' = \"([A-Za-z]+)\"", spec.read_text())))


def file_hash(path: Path):
    return hashlib.sha256(path.read_bytes()).hexdigest()[:16]


def read_events(path: Path, tag="antfly-trace"):
    events = []
    for line in path.read_text().splitlines():
        start = line.find("{")
        if start < 0:
            continue
        obj = json.loads(line[start:])
        if obj.get("tag") == tag:
            events.append(obj["event"])
    return events


def segment_raft(nd: Path, outdir: Path):
    """Split a raft export per group lifecycle; returns (segments, skipped lines)."""
    shutil.rmtree(outdir, ignore_errors=True)
    p = run([sys.executable, str(SCRIPT_DIR / "tla-segment-raft-trace.py"), str(nd), str(outdir)])
    if p.returncode != 0:
        raise RuntimeError(f"segment: exit {p.returncode}: {(p.stderr or p.stdout).strip()[-400:]}")
    segs = sorted(outdir.glob("*.ndjson"), key=lambda f: int(re.sub(r"\D", "", f.stem) or 0))
    skipped = [line.strip() for line in p.stdout.splitlines() if line.strip().startswith("SKIP")]
    return [str(f) for f in segs], skipped


def positive_counterpart(section):
    """The section that checks a witness section's trace to completion."""
    if section == "witness":
        return "positive"
    if section.endswith("-witness"):
        return section[: -len("-witness")]
    return None


def check_id(model, section):
    return model if section == "positive" else f"{model}-{section}"


def tlc(spec: Path, cfg: Path, trace: Path, workdir: Path, java, jars, witness_mode=True):
    """Run TLC on one trace.

    witness_mode=False runs the positive section: every reachable state must
    satisfy its invariants and properties, and TraceAccepted must hold at the
    end. Only that run checks the whole trace, so a witness counts as a pass
    only after it (see validate).

    witness_mode=True runs the witness section, which stops at the first state
    that violates any listed invariant. It passes only when TraceNotFinished
    is the single violation TLC reports; any other violation, whatever the
    order of INVARIANTS in the section, is not a pass.
    """
    workdir.mkdir(parents=True, exist_ok=True)
    witness = workdir / "witness.json"
    witness.unlink(missing_ok=True)
    cmd = [java, "-XX:+UseParallelGC", "-cp", jars, "tlc2.TLC", "-config", str(cfg), str(spec),
           "-workers", "1", "-metadir", str(workdir / "states"), "-noGenerateSpecTE", "-nowarning"]
    if witness_mode:
        cmd += ["-dumpTrace", "json", str(witness)]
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
    violated = list(dict.fromkeys(VIOLATED_RE.findall(log)))
    if TEMPORAL_RE.search(log):
        violated.append("(temporal)")
    other_violations = [v for v in violated if v != "TraceNotFinished"]
    unmatched = UNMATCHED_RE.search(log)
    label = "witness section" if witness_mode else "positive section"
    if not witness_mode and proc.returncode == 0 and "No error has been found" in log and not violated:
        res["outcome"] = "pass"
    elif not witness_mode and violated:
        # An invariant that fails mid-trace also leaves the trace unfinished,
        # so TLC prints TraceUnmatched too. The violation is the verdict.
        res["outcome"] = "violation"
        res["violated"] = violated[0]
        res["message"] = f"{label}: {violated[0]} violated"
    elif witness_mode and violated == ["TraceNotFinished"] and witness.exists():
        res["outcome"] = "pass"
        res["witness"] = str(witness)
        steps = json.loads(witness.read_text())["counterexample"]["action"]
        for before, _, after in steps:
            b, a = before[1], after[1]
            observed = a["l"] == b["l"] + 1
            res["steps"].append({"act": a["act"], "observed": observed,
                                 "event_index": b["l"] if observed else None})
        if witness.stat().st_size > WITNESS_MAX_BYTES:
            # Large (raft) witnesses: keep only the labeled steps, and drop
            # the counterexample state dump TLC also printed into the log.
            compact = workdir / "witness-steps.json"
            compact.write_text(json.dumps(res["steps"]) + "\n")
            witness.unlink()
            res["witness"] = str(compact)
            lines = log.splitlines()
            (workdir / "tlc.log").write_text("\n".join(
                lines[:40] + ["... (counterexample state dump omitted) ..."] + lines[-12:]) + "\n")
    elif unmatched and "Postcondition TraceAccepted" in log:
        res["outcome"] = "rejected"
        res["first_unmatched"] = {"index": int(unmatched[1]), "name": unmatched[2], "shardId": unmatched[3]}
    elif other_violations:
        res["outcome"] = "violation"
        res["violated"] = other_violations[0]
        res["message"] = f"{label}: {other_violations[0]} violated"
    else:
        res["outcome"] = "error"
        err = re.search(r"^Error: .*$", log, re.M)
        res["message"] = f"{label}: " + (err[0] if err else f"TLC exit {proc.returncode} without a verdict")
    return res


def validate(spec, pos_cfg, wit_cfg, trace: Path, workdir: Path, java, jars):
    """Positive section first (the complete check), then the witness for labels."""
    pos = tlc(spec, pos_cfg, trace, workdir / "positive", java, jars, witness_mode=False)
    if pos["outcome"] != "pass":
        pos["positive_log"] = pos["log"]
        return pos
    res = tlc(spec, wit_cfg, trace, workdir, java, jars)
    res["positive_log"] = pos["log"]
    if res["outcome"] == "pass":
        # Report the complete run's state counts, not the witness's prefix.
        res.update({k: pos[k] for k in ("states_generated", "distinct_states", "depth")})
        res["wall_seconds"] = round(pos["wall_seconds"] + res["wall_seconds"], 3)
    elif res["outcome"] != "error":
        # The positive run accepted the trace, so the witness run disagreeing
        # means the two sections differ, not that the trace is wrong.
        res["message"] = (res.get("message") or "witness section: rejected") + \
            " although the positive section passed (do the sections check the same things?)"
        res["outcome"] = "error"
    return res


def main():
    ap = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    ap.add_argument("--trace-model", default="TraceAntflyDistributedTransactionRecovery")
    ap.add_argument("--scenario", default="distributed-transaction",
                    help="vopr run --scenario name (distributed-transaction-lifecycle is accepted)")
    ap.add_argument("--domain", default="transaction")
    ap.add_argument("--section", default="witness",
                    help="Trace module .cfgs section to run (must add INVARIANT TraceNotFinished)")
    ap.add_argument("--vopr", default="zig-out/bin/vopr")
    ap.add_argument("--histories", type=int, default=200)
    ap.add_argument("--seed-base", type=int, default=1)
    ap.add_argument("--jobs", type=int, default=max(1, min(8, (os.cpu_count() or 2) // 2)))
    ap.add_argument("--out", default=".tla-conformance/latest")
    ap.add_argument("--validate", nargs="+", metavar="NDJSON", help="check existing exports only")
    ap.add_argument("--event-tag", help="NDJSON tag of trace events (default: trace for raft, else antfly-trace)")
    ap.add_argument("--segment", choices=("none", "raft"), default="none",
                    help="split each export into cluster lifecycles before TLC")
    ap.add_argument("--run-arg", action="append", default=[], metavar="ARG",
                    help="extra argument for `vopr run` (repeatable)")
    ap.add_argument("--timeout", type=float, default=None, metavar="SECONDS",
                    help="kill a record or export step after this long and report the history as an error")
    ap.add_argument("--positive-section",
                    help="section that checks the whole trace before a witness counts "
                         "(default: positive for witness, X for X-witness)")
    args = ap.parse_args()
    if not args.validate and args.histories < 1:
        ap.error(f"--histories must be at least 1 (got {args.histories}); a run that checks nothing does not pass")
    pos_section = args.positive_section or positive_counterpart(args.section)
    if pos_section is None:
        ap.error(f"cannot derive the positive section for --section {args.section}; pass --positive-section")
    args.scenario = {"distributed-transaction-lifecycle": "distributed-transaction",
                     "transaction-occ-recovery": "transaction-occ",
                     "metadata-vopr": "metadata"}.get(args.scenario, args.scenario)
    tag = args.event_tag or ("trace" if args.domain == "raft" else "antfly-trace")
    segmented = args.segment == "raft"

    java = os.environ.get("TLA_JAVA", "java")
    tools = Path(os.environ.get("TLA_TOOLS_DIR", Path.home() / ".tla-tools"))
    jars = (f"{os.environ.get('TLA2TOOLS', tools / 'tla2tools.jar')}:"
            f"{os.environ.get('COMMUNITY_MODULES', tools / 'CommunityModules-deps.jar')}")
    out = Path(args.out).resolve()
    for sub in ("histories", "ndjson", "tlc"):
        (out / sub).mkdir(parents=True, exist_ok=True)
    tla_check = ["bash", str(SCRIPT_DIR / "tla-check.sh")]
    def section_cfg(section):
        return Path(run(tla_check + ["config", check_id(args.trace_model, section)],
                        cwd=ZIG_DIR, check=True).stdout.strip())

    wit_cfg = section_cfg(args.section)
    pos_cfg = section_cfg(pos_section)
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
            for stage, cmd in (("record", [vopr, "run", "--scenario", args.scenario, "--seed", str(seed), *args.run_arg, "--trace-out", str(raw)]),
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

    # 2. Validate each distinct export (or segment) once.
    by_hash = {}
    event_names = {}
    skipped_segments = 0
    for it in items:
        if "error" in it:
            continue
        trace = Path(it["trace_file"])
        try:
            events = read_events(trace, tag)
            it["trace_hash"] = file_hash(trace)
        except (OSError, ValueError, KeyError, TypeError) as err:
            it["error"] = f"read {trace}: {type(err).__name__}: {err}"
            continue
        it["events"] = len(events)
        if not events:
            # An empty trace is accepted by every Trace module; it checks nothing.
            it["error"] = f"no events tagged {tag!r} in {trace}"
            continue
        for e in events:
            event_names[e["name"]] = event_names.get(e["name"], 0) + 1
        if segmented:
            try:
                # One directory per history: inputs from different directories
                # can share a file name, and TLC runs only after all are split.
                segs, skipped = segment_raft(trace, out / "segments" / f"h{it['history']:05d}-{trace.stem}")
            except RuntimeError as err:
                it["error"] = str(err)
                continue
            it["skipped_segments"] = skipped
            skipped_segments += len(skipped)
        else:
            segs = [it["trace_file"]]
        it["segment_hashes"] = []
        for f in segs:
            h = it["trace_hash"] if f == it["trace_file"] else file_hash(Path(f))
            it["segment_hashes"].append(h)
            by_hash.setdefault(h, f)
    with cf.ThreadPoolExecutor(args.jobs) as pool:
        futs = {h: pool.submit(validate, spec, pos_cfg, wit_cfg, Path(f), out / "tlc" / h, java, jars)
                for h, f in by_hash.items()}
        verdicts = {h: f.result() for h, f in futs.items()}

    # 3. Per-history results and coverage.
    cover = {a: {"observed": 0, "silent": 0, "histories": 0} for a in actions}
    counts = {"pass": 0, "rejected": 0, "violation": 0, "error": 0}
    first_of_hash = set()
    with open(out / "results.jsonl", "w") as fh:
        for it in items:
            rec = {"id": f"{args.trace_model}:h{it['history']:05d}", "model": args.trace_model,
                   "section": args.section, "tier": "trace", "kind": "trace", "scenario": args.scenario,
                   "history": it["history"], "seed": it["seed"], "trace_file": it["trace_file"],
                   "expected": "pass"}
            if "error" in it:
                rec.update(outcome="error", ok=False, message=it["error"], events=None)
            else:
                hashes = it["segment_hashes"]
                vs = [verdicts[h] for h in hashes]
                # The history's verdict is its first non-passing segment, else its first segment.
                v = next((x for x in vs if x["outcome"] != "pass"), vs[0] if vs else None)
                if v is None:
                    v = {"outcome": "error", "message": "no segment to validate", "steps": [],
                         **{k: None for k in ("first_unmatched", "states_generated", "distinct_states",
                                              "depth", "wall_seconds", "tlc_exit", "log", "witness")}}
                rec.update({k: v[k] for k in ("outcome", "first_unmatched", "states_generated",
                                              "distinct_states", "depth", "wall_seconds", "tlc_exit",
                                              "log", "witness")})
                rec.update(ok=v["outcome"] == "pass", events=it["events"], trace_hash=it["trace_hash"],
                           tlc_cached=it["trace_hash"] in first_of_hash, message=v.get("message"),
                           violated=v.get("violated"), positive_log=v.get("positive_log"))
                if segmented:
                    failing = next((by_hash[h] for h, x in zip(hashes, vs) if x["outcome"] != "pass"), None)
                    rec.update(segments=len(hashes), skipped_segments=it.get("skipped_segments", []),
                               failing_segment=failing)
                first_of_hash.add(it["trace_hash"])
                used = set()
                for x in vs:
                    for s in x["steps"]:
                        c = cover.setdefault(s["act"], {"observed": 0, "silent": 0, "histories": 0})
                        c["observed" if s["observed"] else "silent"] += 1
                        used.add(s["act"])
                for a in used:
                    cover[a]["histories"] += 1
            rec["export_seconds"] = it.get("export_seconds")
            counts[rec["outcome"]] += 1
            fh.write(json.dumps(rec) + "\n")

    distinct = len({it["trace_hash"] for it in items if "trace_hash" in it})
    summary = {
        "trace_model": args.trace_model, "scenario": args.scenario, "histories": len(items),
        "distinct_exports": distinct, "outcomes": counts,
        "actions": cover,
        "never_matched": [a for a in actions if cover[a]["observed"] == 0],
        "never_used": [a for a in actions if cover[a]["observed"] + cover[a]["silent"] == 0],
        "event_names": event_names,
        "segments_checked": len(by_hash) if segmented else None,
        "segments_skipped": skipped_segments if segmented else None,
        "note": "Counts come from one shortest witness per distinct export (BFS); another "
                "explanation could use different silent actions.",
    }
    (out / "coverage.json").write_text(json.dumps(summary, indent=2) + "\n")
    print(f"tla-conformance: {len(items)} histories, {distinct} distinct exports"
          + (f" ({len(by_hash)} distinct segments checked, {skipped_segments} skipped)" if segmented else "")
          + ": "
          f"{counts['pass']} pass, {counts['rejected']} rejected, {counts['violation']} violation, "
          f"{counts['error']} error")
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
    if not items:
        print("  FAIL: no histories were checked")
        return 1
    return 0 if counts["pass"] == len(items) else 1


if __name__ == "__main__":
    sys.exit(main())
