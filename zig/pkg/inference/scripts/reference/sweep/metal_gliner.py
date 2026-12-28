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

"""GLiNER2.5 rows, ours (each arm an environment) and PyTorch MPS on a Mac.

With --backend cuda the arms run on CUDA (each after a quiet GPU; run the
whole script under `flock ~/gpu-timing.lock`) and memory is the peak device
MiB; PyTorch is sweep.py's.

    metal_gliner.py --ours BIN --inputs DIR --work DIR
                    [--arms 'plan:{"ANTFLY_INFERENCE_GLINER_PLAN":"1"}' ...]
                    [--torch float32,bfloat16] [--quick]

The cases are sweep.py's gliner25 group (rows.py). Each arm starts our warm
server with its environment, runs every case (warm-ups, then timed requests,
medians), records the worker's physical footprint (vmmap) after the cases,
and stops it. PyTorch runs in process through ref_torch.py with "device":
"mps" from ~/ref/torch/.venv. Agreement is entity F1 against the first
PyTorch dtype, and between our arms the exact response. Writes
<work>/metal_gliner.json and prints a table.
"""

import argparse, json, os, re, statistics, subprocess, sys, time

HERE = os.path.dirname(os.path.abspath(__file__))
sys.path.insert(0, HERE)
import rows as ROWS  # noqa: E402
import sweep as SWEEP  # noqa: E402

HOME = os.path.expanduser("~")


def footprint_mib(pid):
    """Physical footprint of `pid` and its children (vmmap --summary)."""
    total = 0.0
    pids = [pid]
    try:
        out = subprocess.run(
            ["pgrep", "-P", str(pid)], capture_output=True, text=True
        ).stdout
        pids += [int(p) for p in out.split()]
    except Exception:
        pass
    for p in pids:
        out = subprocess.run(
            ["vmmap", "--summary", str(p)], capture_output=True, text=True
        ).stdout
        m = re.search(r"Physical footprint:\s+([0-9.]+)([KMG])", out)
        if m:
            v = float(m.group(1))
            total += {"K": v / 1024, "M": v, "G": v * 1024}[m.group(2)]
    return round(total, 1)


def main():
    ap = argparse.ArgumentParser()
    ap.add_argument("--ours", required=True)
    ap.add_argument("--inputs", required=True, help="directory holding gliner.json")
    ap.add_argument("--work", required=True)
    ap.add_argument(
        "--arms",
        nargs="*",
        default=[
            'plan:{"ANTFLY_INFERENCE_GLINER_PLAN":"1"}',
            'direct:{"ANTFLY_INFERENCE_GLINER_PLAN":"0"}',
        ],
    )
    ap.add_argument("--torch", default="float32")
    ap.add_argument("--rounds", type=int, default=2)
    ap.add_argument("--quick", action="store_true")
    ap.add_argument("--port", type=int, default=18931)
    ap.add_argument("--backend", default="metal", choices=["metal", "cuda"])
    a = ap.parse_args()
    os.makedirs(a.work, exist_ok=True)
    gl = json.load(open(os.path.join(a.inputs, "gliner.json")))
    g = {
        "name": "gliner25",
        "family": "gliner",
        "model": "fastino/"
        + os.path.basename(ROWS.store_dir("fastino/gliner2.5-base-v1")),
        "torch": {
            "kind": "gliner",
            "model": ROWS.store_dir("fastino/gliner2.5-base-v1"),
        },
        # rows.py's gliner25 cases
        "cases": [
            {
                "name": "80 words, 4 labels",
                "texts": [gl["texts"]["w80"][0]],
                "labels": gl["labels"]["4"],
                "warm": 3,
                "n": 10,
            },
            {
                "name": "384 words, 32 labels",
                "texts": [gl["texts"]["w384"][0]],
                "labels": gl["labels"]["32"],
                "warm": 3,
                "n": 10,
            },
            {
                "name": "4,096 words, 4 labels",
                "texts": [gl["texts"]["w4096"][0]],
                "labels": gl["labels"]["4"],
                "warm": 2,
                "n": 5,
            },
            {
                "name": "8 x 384 words",
                "texts": gl["texts"]["w384"][:8],
                "labels": gl["labels"]["4"],
                "warm": 2,
                "n": 5,
            },
        ],
    }
    cases = g["cases"]
    if a.quick:
        for c in cases:
            c["warm"], c["n"] = 1, 2
    result = {"arms": {}, "torch": {}}
    for rnd in range(a.rounds):
        for spec in a.arms:
            label, env = spec.split(":", 1)
            env = {
                "ANTFLY_INFERENCE_REQUIRED_BACKEND": a.backend,
                "ANTFLY_INFERENCE_PREFERRED_BACKEND": a.backend,
                **json.loads(env),
            }
            arm = SWEEP.OursArm(g, a.work, a.ours, "ours", a.port)
            arm.g = dict(g, ours_env=env, name=f"gliner25-{label}-{rnd}")
            os.environ.pop("SWEEP_OURS_ENV", None)
            if a.backend == "cuda":
                print(f"  {label}: GPU quiet {SWEEP.wait_quiet_gpu()}", flush=True)
            arm.start()
            rows = {}
            try:
                for c in cases:
                    ts, first, raw = [], None, None
                    for i in range(c["warm"] + c["n"]):
                        body = ROWS.ours_body(g, c, i)
                        t = time.perf_counter()
                        ms, r = SWEEP.post(arm.url + ROWS.ours_path("gliner"), body)
                        if i >= c["warm"]:
                            ts.append(ms)
                            if first is None:
                                first, raw = ROWS.ours_canon("gliner", r), r
                    rows[c["name"]] = {
                        "median_ms": statistics.median(ts),
                        "runs_ms": [round(x, 2) for x in ts],
                        "output": first,
                        "raw": raw,
                    }
                mem = (
                    footprint_mib(arm.proc.p.pid)
                    if a.backend == "metal"
                    else arm.proc.s.dev
                )
            finally:
                arm.stop()
            for name, row in rows.items():
                row["footprint_mib"] = mem
            result["arms"].setdefault(label, []).append(rows)
            print(
                f"round {rnd} {label}: "
                + ", ".join(f"{n} {r['median_ms']:.1f}" for n, r in rows.items()),
                flush=True,
            )
    for dtype in a.torch.split(","):
        if not dtype:
            continue
        spec = {
            "kind": "gliner",
            "model": g["torch"]["model"],
            "dtype": dtype,
            "device": "mps",
        }
        spec["cases"] = [ROWS.torch_case(g, c, a.quick) for c in cases]
        sp = os.path.join(a.work, f"torch-{dtype}.spec.json")
        op = os.path.join(a.work, f"torch-{dtype}.out.json")
        json.dump(spec, open(sp, "w"))
        env = dict(
            os.environ,
            GLINER2_PATH=os.path.join(HOME, "ref", "gliner2-pkg"),
            HF_HUB_OFFLINE="1",
            TRANSFORMERS_OFFLINE="1",
        )
        subprocess.run(
            [
                os.path.join(HOME, "ref/torch/.venv/bin/python"),
                "-I",
                os.path.join(HERE, "ref_torch.py"),
                sp,
                op,
            ],
            env=env,
            check=False,
        )
        try:
            res = json.load(open(op))["cases"]
        except Exception as e:
            res = {"error": repr(e)}
        out = {}
        for c in cases:
            r = res.get(c["name"], {})
            if "median_ms" in r:
                out[c["name"]] = {
                    "median_ms": r["median_ms"],
                    "runs_ms": r["runs_ms"],
                    "output": ROWS.torch_canon("gliner", r["output"]),
                    "torch_reserved_mib": r.get("torch_reserved_mib"),
                }
            else:
                out[c["name"]] = {"error": r.get("error", "missing")}
        result["torch"][dtype] = out
    json.dump(result, open(os.path.join(a.work, "metal_gliner.json"), "w"), indent=1)
    first_torch = next(iter(result["torch"].values()), {})
    labels = list(result["arms"])
    print(
        "| Case | "
        + " | ".join(f"{l} ms" for l in labels)
        + " | "
        + " | ".join(f"PyTorch MPS {d} ms" for d in result["torch"])
        + " | Agreement |"
    )
    for c in cases:
        n = c["name"]
        cells = []
        for l in labels:
            cells.append(
                " / ".join(f"{r[n]['median_ms']:.1f}" for r in result["arms"][l])
            )
        tcells = [
            f"{v[n]['median_ms']:.1f}" if "median_ms" in v.get(n, {}) else "err"
            for v in result["torch"].values()
        ]
        agree = []
        base = result["arms"][labels[0]][0][n]
        for l in labels[1:]:
            agree.append(
                f"{l} {'same response' if result['arms'][l][0][n]['raw'] == base['raw'] else 'differs'}"
            )
        if "output" in first_torch.get(n, {}):
            for l in labels:
                agree.append(
                    f"{l} "
                    + (
                        ROWS.agreement(
                            "gliner",
                            result["arms"][l][0][n]["output"],
                            first_torch[n]["output"],
                        )
                        or "?"
                    )
                )
        print(
            f"| {n} | "
            + " | ".join(cells)
            + " | "
            + " | ".join(tcells)
            + " | "
            + "; ".join(agree)
            + " |"
        )
    print(
        "footprint MiB: "
        + ", ".join(
            f"{l} {result['arms'][l][-1][cases[0]['name']]['footprint_mib']}"
            for l in labels
        )
    )


if __name__ == "__main__":
    main()
