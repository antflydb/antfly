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

"""Compare two Antfly binaries on published, source-scoped text reads.

Run reference, candidate, candidate, reference on fresh loopback servers.
Use --interleave to alternate requests within each pair of servers.
Use --during-writes local --samples 200 for 1,600 replacements per run.
The two-field workload starts the query as the seventh of each eight
writes starts. It checks the observed revision and eventual convergence.
Each sample includes HTTP, JSON decoding and exact winner/snippet checks.
The server CPU delta excludes setup. Run without other machine workloads.
"""

import argparse
import contextlib
import hashlib
import http.client
import json
import os
import socket
import statistics
import subprocess
import tempfile
import time
from concurrent.futures import ThreadPoolExecutor
from pathlib import Path


def request(port, path="", payload=None):
    conn = http.client.HTTPConnection("127.0.0.1", port, timeout=30)
    try:
        conn.request(
            "GET" if payload is None else "POST",
            "/db/v1/tables" + path,
            None if payload is None else json.dumps(payload).encode(),
            {"Content-Type": "application/json", "Connection": "close"},
        )
        response = conn.getresponse()
        raw = response.read()
        if response.status not in (200, 201):
            raise RuntimeError((path, response.status, raw[:250]))
        return json.loads(raw)
    finally:
        conn.close()


@contextlib.contextmanager
def server(binary, engine):
    with tempfile.TemporaryDirectory(prefix="antfly-scope-") as tmp:
        root = Path(tmp)
        (root / "config.json").write_text("{}")
        with socket.socket() as sock:
            sock.bind(("127.0.0.1", 0))
            port = sock.getsockname()[1]
        cmd = [
            binary,
            "standalone",
            "--config",
            root / "config.json",
            "--host",
            "127.0.0.1",
            "--port",
            str(port),
            "--data-dir",
            root / "runtime",
            "--control-tick-ms",
            "5",
            "--health",
            "false",
            "--replica-root-dir",
            root / "replicas",
            "--replica-catalog-path",
            root / "catalog.txt",
            "--snapshot-root-dir",
            root / "snapshots",
        ]
        if engine == "lite":
            cmd.extend(
                ["--storage-engine", "lite", "--storage-path", root / "docs.aflite"]
            )
        log = root / "server.log"
        with log.open("wb") as out:
            process = subprocess.Popen(
                cmd,
                cwd=tmp,
                stdout=out,
                stderr=out,
                env=dict(PATH=os.defpath, HOME=tmp, TMPDIR=tmp, LC_ALL="C"),
            )
            try:
                deadline = time.monotonic() + 30
                while process.poll() is None and time.monotonic() < deadline:
                    try:
                        request(port)
                        break
                    except (OSError, http.client.HTTPException, RuntimeError):
                        time.sleep(0.1)
                else:
                    raise RuntimeError(log.read_text(errors="replace")[-500:])
                yield process.pid, port
            finally:
                process.terminate()
                try:
                    process.wait(timeout=20)
                except subprocess.TimeoutExpired:
                    process.kill()
                    process.wait()
                    raise


def cpu_ms(pid):
    stat = Path(f"/proc/{pid}/stat")
    if stat.is_file():
        fields = stat.read_text().rsplit(")", 1)[1].split()
        return (int(fields[11]) + int(fields[12])) * 1000 / os.sysconf("SC_CLK_TCK")
    elapsed = subprocess.check_output(["ps", "-p", str(pid), "-o", "time="], text=True)
    days, _, clock = elapsed.strip().rpartition("-")
    seconds = sum(float(v) * 60**i for i, v in enumerate(reversed(clock.split(":"))))
    return ((int(days) if days else 0) * 86400 + seconds) * 1000


def seed(port, rows, hits, shape):
    request(
        port,
        "/docs",
        {
            "num_shards": 1,
            "indexes": {"rank": {"type": "full_text", "field": "content.text"}},
        },
    )
    for start in range(0, rows, 256):
        batch = {}
        for i in range(start, min(start + 256, rows)):
            winner = i < 2 * hits and i % 2 == 0
            allowed = winner or (shape == "wide" and 2 * hits <= i < rows - 10)
            term = (
                "scopeprobe"
                if winner
                else (
                    "scopeprobe scopeprobe scopeprobe"
                    if shape == "common"
                    else "another term"
                )
            )
            batch[f"r{i}"] = dict(
                source_id="target" if allowed else "elsewhere",
                doc_type="source_item",
                batch=0,
                content={"text": f"{term} revision 0 key {i}"},
            )
        write_batch(port, batch, "full_index")


def write_batch(port, batch, sync):
    result = request(port, "/docs/batch", dict(inserts=batch, sync_level=sync))
    if (
        result.get("status") != "committed"
        or result.get("errors")
        or result["inserted"] != len(batch)
    ):
        raise RuntimeError(("incomplete write", result))


def sample(port, hits, *, title=False, last=None):
    scorer, field = ("rank2", "title") if title else ("rank", "text")
    path = "content." + field
    result = request(
        port,
        "/docs/query",
        dict(
            full_text_index=scorer,
            full_text_search={"query": "scopeprobe"},
            filter_query={
                "bool": {
                    "filter": [
                        {"term": {"path": "/source_id", "value": "target"}},
                        {"term": {"path": "/doc_type", "value": "source_item"}},
                    ]
                }
            },
            consistency={"mode": "published"},
            fields=["source_id", "batch"],
            limit=hits + 1,
            hierarchy={
                "group_by": {
                    "level": "source",
                    "matches": {"limit": 1, "fields": [path]},
                }
            },
        ),
    )
    [page] = result["responses"]
    proof, state = page["consistency"], page["freshness"]
    read, target = proof["read_revision"], state["target_revision"]
    if (
        page["status"] != 200
        or proof["index"] != scorer
        or proof["config"]["field"] != path
        or proof["mode"] != "published"
        or not 0 < read <= target
        or state["caught_up"] != (read == target)
        or (last is None and read != target)
        # The last submitted replacement can still be in flight. Every
        # earlier one has acknowledged its primary write, starting at 1.
        or (last is not None and not last <= target <= last + 1)
    ):
        raise RuntimeError(("invalid publication", proof, state))
    # One atomic replacement per revision in the mixed fixture. The
    # read-only fixture may seed in several batches, each labelled zero.
    version = 0 if last is None else read - 1
    expect = {f"r{i}" for i in range(version % 2, 2 * hits, 2)}
    rows = page["hits"]["hits"]
    if len(rows) != len(expect) or {r["_id"] for r in rows} != expect:
        raise RuntimeError("wrong winners")
    for row in rows:
        key = row["_id"]
        [match] = row["hierarchy"]["matches"]
        if (
            row["_source"] != {"source_id": "target", "batch": version}
            or match["_id"] != key
            or match["_source"]
            != {
                "content": {
                    field: ("headline " if title else "")
                    + f"scopeprobe revision {version} key {key[1:]}"
                }
            }
        ):
            raise RuntimeError(("wrong projection", key))
    return read, target


def run(binaries, engine, rows, hits, shape, n):
    with contextlib.ExitStack() as stack:
        servers = [stack.enter_context(server(path, engine)) for path in binaries]
        for _, port in servers:
            seed(port, rows, hits, shape)
        for _ in range(8):
            for _, port in servers:
                sample(port, hits)
        order = list(range(len(servers)))
        times = [[] for _ in servers]
        load = os.getloadavg()[0]
        before = [cpu_ms(pid) for pid, _ in servers]
        for _ in range(n):
            for i in order:
                start = time.perf_counter()
                sample(servers[i][1], hits)
                times[i].append((time.perf_counter() - start) * 1000)
            order.reverse()
        return [
            dict(
                load_1m=load,
                server_cpu_ms=(cpu_ms(pid) - before[i]) / n,
                **latencies(times[i]),
            )
            for i, (pid, _) in enumerate(servers)
        ]


def latencies(times):
    percentiles = statistics.quantiles(times, n=100, method="inclusive")
    return dict(
        p50=percentiles[49],
        p95=percentiles[94],
        p99=percentiles[98],
        peak=max(times),
    )


def mixed(binary, engine, n):
    """Hold writes per read constant so slower reads cannot inflate their share."""
    with server(binary, engine) as (pid, port):
        request(
            port,
            "/docs",
            {
                "num_shards": 1,
                "indexes": {
                    "rank": {"type": "full_text", "field": "content.text"},
                    "rank2": {"type": "full_text", "field": "content.title"},
                },
            },
        )

        def replace(version):
            batch = {}
            for i in range(16):
                eligible = (version + i) % 2 == 0
                term = "scopeprobe" if eligible else "scopeprobe scopeprobe scopeprobe"
                text = f"{term} revision {version} key {i}"
                batch[f"r{i}"] = dict(
                    source_id="target" if eligible else "elsewhere",
                    doc_type="source_item",
                    batch=version,
                    content=dict(text=text, title="headline " + text),
                )
            begin = time.perf_counter()
            write_batch(port, batch, "write" if version else "full_index")
            return begin, time.perf_counter()

        replace(0)
        for title in (False, True):
            sample(port, 8, title=title, last=0)
        reads, writes, lags = [], [], []
        overlaps = 0
        load = os.getloadavg()[0]
        before = cpu_ms(pid)
        with ThreadPoolExecutor(max_workers=1) as writer:
            for i in range(n):
                # Issue the query concurrently with the seventh write.
                start = i * 8
                writes.extend(replace(start + k) for k in range(1, 7))
                job = writer.submit(replace, start + 7)
                begin = time.perf_counter()
                read, target = sample(port, 8, title=bool(i % 2), last=start + 7)
                end = time.perf_counter()
                interval = job.result()
                overlaps += int(interval[0] < end and begin < interval[1])
                reads.append((end - begin) * 1000)
                lags.append(target - read)
                writes.extend((interval, replace(start + 8)))
        cpu = (cpu_ms(pid) - before) / n
        deadline = time.monotonic() + 30
        for title in (False, True):
            while True:
                read, target = sample(port, 8, title=title, last=n * 8)
                if read == target == n * 8 + 1:
                    break
                if time.monotonic() > deadline:
                    raise RuntimeError(("replay did not converge", read, target))
                time.sleep(0.01)
        return dict(
            load_1m=load,
            server_cpu_ms_per_cycle=cpu,
            reads=len(reads),
            writes=len(writes),
            read_ms=latencies(reads),
            write_ms=latencies([(b - a) * 1000 for a, b in writes]),
            overlapping_requests=overlaps,
            behind=sum(lag > 0 for lag in lags),
            max_lag=max(lags),
        )


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("reference", type=Path)
    parser.add_argument("candidate", type=Path)
    parser.add_argument("--samples", type=int, default=500)
    mode = parser.add_mutually_exclusive_group()
    mode.add_argument("--interleave", action="store_true")
    mode.add_argument("--during-writes", choices=("local", "lite"))
    args = parser.parse_args()
    if args.samples < 2:
        parser.error("--samples must be at least two")
    binaries = [args.reference.resolve(), args.candidate.resolve()]
    hashes = []
    for binary in binaries:
        with binary.open("rb") as src:
            digest = hashlib.sha256()
            for block in iter(lambda: src.read(1024 * 1024), b""):
                digest.update(block)
            hashes.append(digest.hexdigest())
    blocks = [[0, 1], [1, 0]] if args.interleave else [[0], [1], [1], [0]]
    if args.during_writes:
        for order, (index,) in enumerate(blocks):
            record = mixed(binaries[index], args.during_writes, args.samples)
            print(
                json.dumps(
                    dict(
                        engine=args.during_writes,
                        role=("reference", "candidate")[index],
                        sha256=hashes[index],
                        run=order,
                        **record,
                    )
                ),
                flush=True,
            )
        return
    for engine, rows, hits, shape in [
        ("local", 128, 10, "sparse"),
        ("local", 6616, 10, "sparse"),
        ("local", 6616, 65, "common"),
        ("lite", 6616, 10, "sparse"),
        ("local", 6616, 10, "wide"),
    ]:
        results = []
        for block in blocks:
            paths = [binaries[i] for i in block]
            metrics = run(paths, engine, rows, hits, shape, args.samples)
            results.extend((index, metrics[i]) for i, index in enumerate(block))
        for order, (index, metrics) in enumerate(results):
            print(
                json.dumps(
                    dict(
                        engine=engine,
                        rows=rows,
                        hits=hits,
                        eligible=(rows - hits - 10 if shape == "wide" else hits),
                        shape=shape,
                        role=("reference", "candidate")[index],
                        sha256=hashes[index],
                        run=order,
                        interleaved=args.interleave,
                        n=args.samples,
                        **metrics,
                    )
                ),
                flush=True,
            )


if __name__ == "__main__":
    main()
