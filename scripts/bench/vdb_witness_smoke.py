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

"""Exercise the sustained driver against an actual server with synthetic vectors.

The fixture holds an independent witness through the final drain sample
and audits every synthetic document and vector after restart.
"""

import argparse
import base64
import json
import threading
import time
from pathlib import Path
from unittest.mock import patch

import httpx
import numpy as np
import vdb_scale as scale
from vdb_compare import (
    check_write_windows,
    driver_timing,
    post_drain_evidence,
    recovery_evidence,
)


def smoke(binary, output, *, control=False, delayed=False):
    def training(root, count, *, offset=0):
        rng = np.random.default_rng(2026)
        for i in range(count):
            vector = rng.standard_normal(scale.D).astype("<f4")
            yield i, base64.b64encode(vector.tobytes()).decode()

    queries = [
        (np.frombuffer(base64.b64decode(v), dtype="<f4").tolist(), [])
        for _, v in training(None, 32)
    ]
    waiting = threading.Event()
    committed = threading.Event()
    delay_over = threading.Event()
    overlapping_commits = []
    busy = threading.Event()
    drain = threading.Event()
    original_finish = scale.WitnessLane.finish

    def finish(lane, path):
        drain.set()
        return original_finish(lane, path)

    writer = threading.current_thread()
    active_client = []
    original = httpx.Client.post

    def post(client, path, **kw):
        response = original(client, path, **kw)
        if path == "replacement/batch" and not active_client:
            active_client.append(client)
        if (
            path == "replacement/query"
            and "embeddings" in kw["json"]
            and not waiting.is_set()
        ):
            current = json.loads((output / "summary.json").read_text())
            window = current["last_write_window"]
            if (
                current["acknowledged"]
                != (window["first_batch"] + window["batches"]) * current["batch"]
            ):
                raise AssertionError("acknowledgements missing during witness")
            if delayed:
                if (threading.current_thread() is writer) != control:
                    raise AssertionError("wrong probe thread")
                waiting.set()
                time.sleep(2)
                delay_over.set()
                return response
            if threading.current_thread() is writer:
                raise RuntimeError("witness on writer thread")
            waiting.set()
            if not committed.wait(15) or not busy.wait(15):
                raise AssertionError("background witness blocked insertion")
            if not drain.wait(120):
                raise AssertionError("drain waited on the witness")
        if (
            path == "replacement/batch"
            and waiting.is_set()
            and response.json().get("status") == "committed"
        ):
            if delayed and not delay_over.is_set():
                overlapping_commits.append(1)
            committed.set()
        return response

    def sample(last, final, now, record, table, rows, *args):
        # Probe on batch boundaries rather than waiting thirty seconds.
        if final or (table == "replacement" and rows % 512 == 0):
            if table == "replacement" and rows == 512:
                # Ensure a replacement witness is available even on a slow server.
                def indexed():
                    return (
                        active_client[0]
                        .get("replacement/indexes/vec")
                        .json()["status"]["total_indexed"]
                        >= 128
                    )

                scale.wait(indexed, 30)
            record(table, rows, *args)
            if table == "replacement" and committed.is_set():
                busy.set()
            return now()
        return last

    args = scale.parse_args(
        [
            "--binary",
            str(binary),
            "--dataset",
            str(output),
            "--output",
            str(output),
            "--arm",
            "shipping",
            "--async-witness",
            "--recovery-audit",
            "vectors",
            "--preload",
            "512",
            "--rows",
            "4096",
            "--skip-effort-sweep",
        ]
    )
    if control:
        args.async_witness = False
    with (
        patch.object(scale, "queries", return_value=queries),
        patch.object(scale, "training", training),
        patch.object(scale.WitnessLane, "finish", finish),
        patch.object(scale, "sample_load", sample),
        patch.object(httpx.Client, "post", post),
    ):
        try:
            scale.run(args)
        except RuntimeError as exc:
            if control and not delayed and str(exc) == "witness on writer thread":
                print("CONTROL: detected synchronous probe on writer thread")
                return
            raise
    if control and not delayed:
        raise AssertionError("failed to reproduce synchronous probe")
    meta = json.loads((output / "summary.json").read_text())
    check_write_windows(
        output, meta, json.loads((output / "write_intervals_s.json").read_text())
    )
    records = [
        json.loads(line)
        for line in (output / "progress.jsonl").read_text().splitlines()
    ]
    loading = [
        r for r in records if r["table"] == "replacement" and r.get("phase") != "drain"
    ]
    timing = driver_timing(
        loading,
        meta["ingestion_s"],
        json.loads((output / "writes_ms.json").read_text()),
    )
    if not delayed and (
        not meta.get("witness_busy_samples")
        or not committed.is_set()
        or not timing["independent_operations_s"].get("vector_probe")
    ):
        raise AssertionError("no concurrent witness")
    if (
        not meta["complete"]
        or meta["acknowledged"] != 4096
        or any(s["code"] != "0" for s in meta["shutdown"])
    ):
        raise AssertionError("incomplete lifecycle")
    if not delayed and (
        not records[-1].get("witness_busy") or records[-1]["phase"] != "drain"
    ):
        raise AssertionError("missing busy final sample")
    last_end = max(
        end
        for r in records
        for _, end in r.get("witness_s", r["observation_s"]).values()
        if r["table"] == "replacement"
    )
    post_drain_evidence(meta, last_end)
    if (
        meta["post_drain_witness"]["rank"] != 1
        or recovery_evidence(meta)["vectors"] != 4096
    ):
        raise AssertionError("missing final rank or vector recovery")
    if not any(r.get("probe", {}).get("rank") == 1 for r in loading):
        raise AssertionError("missing searchable witness")
    if delayed:
        if (
            not delay_over.is_set()
            or not committed.is_set()
            or bool(overlapping_commits) == control
        ):
            raise AssertionError("first response delay did not isolate writer blocking")
        if meta["errors"] or meta["skips"]:
            raise AssertionError("serving failed during delayed probe")
        return {
            "diagnostic_only": True,
            "delay_s": 2,
            "committed_during_delay": len(overlapping_commits),
            "ingestion_s": meta["ingestion_s"],
            "converged_s": meta["ingestion_s"] + meta["catchup_s"],
            "timing": timing,
            "ordered_sha256": meta["ordered_sha256"],
            "ids_sha256": meta["recovery_audit"]["ids_sha256"],
        }
    print("PASS: later batch committed during witness, serving and recovery verified")


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--binary", required=True, type=Path)
    parser.add_argument("--output", required=True, type=Path)
    parser.add_argument(
        "--delay-pair",
        action="store_true",
        help="Delay the same first vector response by two seconds in both arms",
    )
    options = parser.parse_args()
    comparison = {}
    options.output.mkdir(parents=True, exist_ok=False)
    for name in ("control", "independent"):
        child = options.output / name
        comparison[name] = smoke(
            options.binary, child, control=name == "control", delayed=options.delay_pair
        )
        receipt = json.loads((child / "summary.json").read_text())
        # Only retire this invocation’s own stopped disposable instance.
        container = receipt["container"]
        if scale.run_cmd("inspect", "-f", "{{.State.Status}}", container) != "exited":
            raise RuntimeError("expected a stopped fixture")
        scale.run_cmd("rm", "-v", container)

    if options.delay_pair:
        for field in ("ordered_sha256", "ids_sha256"):
            if comparison["control"][field] != comparison["independent"][field]:
                raise AssertionError("changed fixture results")
        (options.output / "delay-pair.json").write_text(
            json.dumps(comparison, allow_nan=False, indent=2)
        )
