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

"""Measure SSH relay placement for a fixed ordering of Metal workers.

Supply the workers' SSH names in layer order. Every trial runs the production
coordinator relay against lightweight peers with the same frame sizes as A4B
decode, then checks every token, frame position and activation byte. The profile
can be passed to antfly inference generate with --coordinator-profile FILE.
"""

import argparse
import asyncio
import math
import inspect
import hashlib
import json
from pathlib import Path
import socket
import statistics
import struct
import subprocess
import sys
import time

from benchmark_a4b_pipeline import activation_blocks, on_host
from a4b_pipeline import relay_stage, send


def echo_worker():
    index, count, steps = map(int, sys.argv[1:4])
    r, w = sys.stdin.buffer, sys.stdout.buffer
    # Different bytes at every position avoid artificial SSH compression wins.
    w.write(b"R")
    w.flush()
    if r.read(1) != b"G":
        raise ValueError("missing run marker")
    for pos in range(1, steps + 2):
        header = struct.pack("<II", pos, 1)
        row = hashlib.shake_256(header).digest(2816 * 4)
        if index:
            if r.read(8) != header or r.read(len(row)) != row:
                raise ValueError("corrupt activation frame")
        elif pos > 1 and r.read(4) != struct.pack("<I", pos - 1):
            raise ValueError("corrupt token feedback")
        w.write(header)
        w.write(struct.pack("<I", pos) if index + 1 == count else row)
        w.flush()


async def measure(hosts, local_index, known_hosts, steps, worker_code, coalesce_decode):
    workers = []
    try:
        for idx, host in enumerate(hosts):
            endpoint = "local" if idx == local_index else host
            cmd = ["python3", "-c", worker_code, str(idx), str(len(hosts)), str(steps)]
            proc = await asyncio.create_subprocess_exec(
                *on_host(endpoint, cmd, known_hosts),
                stdin=asyncio.subprocess.PIPE,
                stdout=asyncio.subprocess.PIPE,
            )
            workers.append(proc)
        markers = await asyncio.gather(*(w.stdout.readexactly(1) for w in workers))
        if markers != [b"R"] * len(hosts):
            raise ValueError("invalid readiness handshake")
        ready = time.monotonic()
        await asyncio.gather(*(send(w, b"G") for w in workers))
        phase = [0.0] * len(workers)
        boundaries = [0.0] * len(workers)
        links = [
            asyncio.create_task(
                relay_stage(
                    workers,
                    i,
                    2816,
                    1,
                    1,
                    steps + 1,
                    phase,
                    boundaries,
                    ready,
                    coalesce_decode=coalesce_decode,
                )
            )
            for i in range(len(workers))
        ]
        try:
            results = await asyncio.gather(*links)
        finally:
            for link in links:
                link.cancel()
            await asyncio.gather(*links, return_exceptions=True)
        ids, first, _, _ = results[-1]
        if ids != list(range(1, steps + 2)):
            raise ValueError("incorrect final tokens")
        for proc in workers:
            proc.stdin.close()
        if any(await asyncio.gather(*(p.wait() for p in workers))):
            raise RuntimeError("peer exited unsuccessfully")
        return {
            "decode_seconds": boundaries[-1] - first,
            "stage_and_transport_seconds": phase,
            "ready_to_last_token_seconds": boundaries[-1] - ready,
        }
    finally:
        for proc in workers:
            if proc.returncode is None:
                proc.stdin.close()
                try:
                    proc.kill()
                except ProcessLookupError:
                    pass
        await asyncio.gather(*(proc.wait() for proc in workers))


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("hosts", nargs="+", metavar="SSH_HOST")
    parser.add_argument(
        "--caller-worker",
        type=int,
        metavar="INDEX",
        help="The caller also hosts this worker; use its local pipe when measuring the caller relay",
    )
    parser.add_argument(
        "--coalesce-decode",
        action="store_true",
        help="Calibrate placements using whole activation rows during decode",
    )
    parser.add_argument("--steps", type=int, default=32)
    parser.add_argument("--rounds", type=int, default=5)
    parser.add_argument("--timeout", type=float, default=120)
    parser.add_argument(
        "--caller-known-hosts", help="Known-hosts file on the calling machine"
    )
    parser.add_argument("--worker-known-hosts", help="Known-hosts file on each relay")
    parser.add_argument("--output", type=Path, required=True)
    opts = parser.parse_args()
    if (
        len(set(opts.hosts)) != len(opts.hosts)
        or len(opts.hosts) < 2
        or "local" in opts.hosts
        or not math.isfinite(opts.timeout)
        or min(opts.rounds, opts.steps, opts.timeout) <= 0
    ):
        parser.error(
            "provide distinct SSH names for at least two workers and positive trial limits"
        )
    if opts.caller_worker is not None and not 0 <= opts.caller_worker < len(opts.hosts):
        parser.error("--caller-worker must identify a worker in stage order")
    worker_code = (
        "import hashlib,struct,sys\n"
        + inspect.getsource(echo_worker)
        + "\necho_worker()"
    )
    code = (
        "import asyncio,json,shlex,struct,sys,time\n"
        + "\n".join(
            inspect.getsource(f)
            for f in (on_host, send, activation_blocks, relay_stage, measure)
        )
        + "\nargs=json.loads(sys.argv[1]);print(json.dumps(asyncio.run(asyncio.wait_for(measure(*args[:-1]),args[-1]))))\n"
    )
    candidates = [None, *(i for i in range(len(opts.hosts)) if i != opts.caller_worker)]
    runs = []
    for rep in range(opts.rounds):
        offset = rep % len(candidates)
        for idx in candidates[offset:] + candidates[:offset]:
            trial = {"rep": rep, "coordinator_worker": idx}
            start = time.monotonic()
            try:
                host = "local" if idx is None else opts.hosts[idx]
                payload = [
                    opts.hosts,
                    opts.caller_worker if idx is None else idx,
                    opts.worker_known_hosts
                    if idx is not None
                    else opts.caller_known_hosts,
                    opts.steps,
                    worker_code,
                    opts.coalesce_decode,
                    opts.timeout,
                ]
                proc = subprocess.run(
                    on_host(
                        host,
                        ["python3", "-", json.dumps(payload)],
                        opts.caller_known_hosts,
                    ),
                    input=code,
                    capture_output=True,
                    text=True,
                    timeout=opts.timeout + 10,
                )
                if proc.returncode or not proc.stdout.strip():
                    # Some SSH wrappers discard the remote exit status. Keep the
                    # first diagnostic, which identifies the unreachable worker.
                    raise RuntimeError(
                        proc.stderr.strip()[:2000]
                        or f"relay returned no result (exit {proc.returncode})"
                    )
                trial.update(json.loads(proc.stdout))
            except (
                OSError,
                subprocess.TimeoutExpired,
                RuntimeError,
                ValueError,
            ) as exc:
                trial["failure"] = str(exc)
            trial["launch_to_exit_seconds"] = time.monotonic() - start
            runs.append(trial)
    medians = {}
    for idx in candidates:
        times = [
            r["decode_seconds"]
            for r in runs
            if r["coordinator_worker"] == idx and "decode_seconds" in r
        ]
        if len(times) == opts.rounds:
            medians[idx] = statistics.median(times)
    profile = dict(
        version=1,
        caller=socket.gethostname(),
        caller_worker=opts.caller_worker,
        hosts=opts.hosts,
        steps=opts.steps,
        rounds=opts.rounds,
        coalesce_decode=opts.coalesce_decode,
        runs=runs,
    )
    profile["median_decode_seconds"] = [
        {"coordinator_worker": idx, "seconds": value} for idx, value in medians.items()
    ]
    if medians:
        selected = min(medians, key=medians.get)
        profile["coordinator_worker"] = selected
        profile["worker_known_hosts"] = (
            opts.caller_known_hosts if selected is None else opts.worker_known_hosts
        )
    with opts.output.open("x") as f:
        json.dump(profile, f, indent=2)
        f.write("\n")
    if not medians:
        sys.exit(
            "No relay completed every trial. See the per-trial errors in the profile."
        )


if __name__ == "__main__":
    main()
