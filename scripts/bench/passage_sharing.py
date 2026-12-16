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

"""Exercise synthetic checkpoints in the HTTP server. Use a disposable output directory."""

import argparse
import hashlib
import json
import math
import os
from pathlib import Path
import statistics
import subprocess
import sys
from types import SimpleNamespace

from passage_write_stall import Server, check_serving_response, encoded

ARMS = ("0", "1", "1", "0")
SHAPES = ("unique", "mixed", "duplicate")


def digest(binary):
    with binary.open("rb") as f:
        return hashlib.file_digest(f, "sha256").hexdigest()


def inspect_reopen(root, binary, port, timeout):
    """Check ordered filtered results and stored vectors after each binary switch."""
    server = Server(
        SimpleNamespace(binary=binary, output=root, port=port, timeout=timeout)
    )
    order = hashlib.sha256()
    documents = 0
    try:
        server.start()
        for name in ("serve_vec", "build_vec"):
            paths = sorted((root / name).glob("*.json"))
            if not paths:
                raise ValueError("missing generated inputs")
            summary = json.loads((root / "summary.json").read_text())
            server.ready(
                name,
                summary["preload_per_table"]
                + (summary["rows"] if name == "build_vec" else 0),
            )
            for path in (paths[0], paths[len(paths) // 2], paths[-1]):
                rows = list(json.loads(path.read_bytes())["inserts"].values())
                for row in (rows[0], rows[-1]):
                    actual = server.request(
                        f"/{name}/documents/{row['label']}?fields=label,_embeddings"
                    )
                    if (
                        actual["label"] != row["label"]
                        or actual["_embeddings"][name] != row["_embeddings"][name]
                    ):
                        raise ValueError("reopened payload changed")
                    documents += 1
            if name == "serve_vec":
                for row in list(json.loads(paths[0].read_bytes())["inserts"].values())[
                    :32
                ]:
                    body = encoded(
                        dict(
                            embeddings=row["_embeddings"],
                            indexes=[name],
                            limit=10,
                            filter_query=dict(field="cohort", term=row["cohort"]),
                        )
                    )
                    reply = server.request("/serve_vec/query", body)
                    check_serving_response(reply, body)
                    ids = [
                        hit["_id"]
                        for hit in reply.get("responses", [reply])[0]["hits"]["hits"]
                    ]
                    if len(set(ids)) != 10:
                        raise ValueError("incomplete or duplicate ranking")
                    order.update(encoded(ids))
    finally:
        server.stop()
    return dict(binary=digest(binary), documents=documents, order=order.hexdigest())


def memory_events():
    """Sample the caller's Linux cgroup v2. The HTTP child inherits this group."""
    try:
        group = next(
            line[3:]
            for line in Path("/proc/self/cgroup").read_text().splitlines()
            if line.startswith("0::")
        )
        if ".." in Path(group).parts:
            return None
        root = Path("/sys/fs/cgroup") / group.lstrip("/")
        return dict(
            group=group,
            high=(root / "memory.high").read_text().strip(),
            maximum=(root / "memory.max").read_text().strip(),
            swap=(root / "memory.swap.max").read_text().strip(),
            events={
                k: int(v)
                for k, v in (
                    line.split()
                    for line in (root / "memory.events").read_text().splitlines()
                )
            },
        )
    except (OSError, StopIteration):
        return None


def pressure_delta(before, after):
    if before is None or after is None:
        return None
    limits = ("group", "high", "maximum", "swap")
    if any(before[k] != after[k] for k in limits):
        raise ValueError("memory constraints changed during trial")
    events = {k: after["events"][k] - v for k, v in before["events"].items()}
    if (
        any(v < 0 for v in events.values())
        or events.get("oom")
        or events.get("oom_kill")
    ):
        raise ValueError("cgroup reset or out of memory")
    return dict(
        high=before["high"],
        maximum=before["maximum"],
        swap=before["swap"],
        events=events,
    )


def metrics(row, arm):
    if row["payload_distribution"] not in SHAPES:
        raise ValueError("unknown payload distribution")
    if not (
        row["complete"]
        and row["source_sharing"] == arm
        and row["vector_metadata"] == "1"
        and row["filtered"]
        and row["dense_embeddings"] == "vector_store"
        and row["verified_rows"] == row["rows"] + 2 * row["preload_per_table"]
        and row["acknowledged_batches"] * row["batch"] == row["rows"]
        and row["continued_read_replacement"]["last_ack_rank"] == 1
        and row["continued_read_replacement"]["reads"] > 0
    ):
        raise ValueError("incomplete verification or wrong storage mode")
    for window in ("serving_only", "during_build"):
        w = row[window]
        if not w["arrivals"] or w["errors"] or w["skipped"]:
            raise ValueError("read coverage failure")
    if arm == "1":
        checks = row["sharing_checkpoints"]
        if not checks or not sum(c["rows"] for c in checks):
            raise ValueError("no measured streaming checkpoint")
        shared = sum(c["directory_bytes"] for c in checks)
        if bool(shared) != (row["payload_distribution"] != "unique"):
            raise ValueError("unexpected sharing coverage")
    result = dict(
        throughput=row["ingest_rows_per_s"],
        write_p95=row["write_ms"]["p95"],
        warm_p95=row["serving_only"]["success_ms"]["p95"],
        concurrent_p95=row["during_build"]["success_ms"]["p95"],
        document_ready=row["restart_probes"]["document"]["first_success_ms"],
        dense_ready=row["restart_probes"]["dense"]["first_success_ms"],
    )
    if not all(math.isfinite(v) and v > 0 for v in result.values()):
        raise ValueError("missing or invalid measurement")
    return result


def compare(rows):
    if len(rows) != len(ARMS):
        raise ValueError("expected control, enabled, enabled, control")
    for field in (
        "binary_sha256",
        "payload_distribution",
        "seed",
        "dims",
        "rows",
        "batch",
        "preload_per_table",
        "read_rate_hz",
        "read_start_after_batches",
    ):
        if len({r[field] for r in rows}) != 1:
            raise ValueError(f"unmatched {field}")
    runs = [metrics(r, a) for r, a in zip(rows, ARMS)]
    result = {}
    for name in runs[0]:
        control = [runs[i][name] for i in (0, 3)]
        shared = [runs[i][name] for i in (1, 2)]
        ratio = statistics.median(shared) / statistics.median(control)
        result[name] = dict(
            control=control,
            shared=shared,
            ratio=ratio,
            passed=ratio > 0.95 if name == "throughput" else ratio < 1.05,
        )
    return dict(
        metrics=result, performance_passed=all(v["passed"] for v in result.values())
    )


def evict_blocks(root):
    """Verify Linux cache eviction for this stopped trial's immutable vector files."""
    import ctypes
    import mmap

    libc = ctypes.CDLL(None, use_errno=True)
    pages = 0
    for path in sorted((root / "db").rglob("block-*.afvb")):
        with path.open("rb") as stream:
            os.posix_fadvise(stream.fileno(), 0, 0, os.POSIX_FADV_DONTNEED)
            with mmap.mmap(stream.fileno(), 0, access=mmap.ACCESS_COPY) as mapping:
                n = math.ceil(len(mapping) / mmap.PAGESIZE)
                flags = (ctypes.c_ubyte * n)()
                address = ctypes.addressof(ctypes.c_char.from_buffer(mapping))
                if libc.mincore(
                    ctypes.c_void_p(address), ctypes.c_size_t(len(mapping)), flags
                ):
                    raise OSError(ctypes.get_errno(), "mincore")
                if any(v & 1 for v in flags):
                    raise ValueError("immutable vector pages still resident")
                pages += n
    if not pages:
        raise ValueError("missing immutable vector files")
    return pages


def cold_trial(root, args, arm):
    """Run both read modes on the same stopped streaming-built database."""
    from concurrent.futures import ThreadPoolExecutor
    import time

    dev = (root / "db").stat().st_dev
    stats = Path(f"/sys/dev/block/{os.major(dev)}:{os.minor(dev)}/stat")

    def sample():
        values = stats.read_text().split()
        return int(values[0]), int(values[2]) * 512

    server = Server(
        SimpleNamespace(
            binary=args.binary.resolve(),
            output=root,
            port=args.port,
            timeout=args.timeout,
        )
    )
    first = min((root / "serve_vec").glob("*.json"))
    queries = [
        encoded(
            dict(
                embeddings=r["_embeddings"],
                indexes=["serve_vec"],
                limit=10,
                filter_query=dict(field="cohort", term=r["cohort"]),
            )
        )
        for r in list(json.loads(first.read_bytes())["inserts"].values())[:8]
    ]
    if len(queries) != 8:
        raise ValueError("expected eight queries")

    def query(body):
        start = time.monotonic_ns()
        reply = server.request("/serve_vec/query", body)
        elapsed = time.monotonic_ns() - start
        check_serving_response(reply, body)
        ids = [h["_id"] for h in reply.get("responses", [reply])[0]["hits"]["hits"]]
        if len(set(ids)) != 10:
            raise ValueError("incomplete or duplicate ranking")
        return elapsed, ids

    os.environ.update(
        ANTFLY_EXPERIMENT_VECTOR_METADATA="1",
        ANTFLY_EXPERIMENT_SOURCE_SHARING=arm,
        ANTFLY_BENCH_METRICS="1",
    )
    result = dict(arm=arm, pages=evict_blocks(root))
    base = sample()
    try:
        server.start()
        server.ready("serve_vec", args.preload)
        result["ready_s"] = time.monotonic() - server.started_at
        with ThreadPoolExecutor(8) as pool:
            for label in ("cold", "warm"):
                before = sample()
                start = time.monotonic_ns()
                results = list(pool.map(query, queries))
                duration = time.monotonic_ns() - start
                after = sample()
                result[label] = dict(
                    reads=after[0] - before[0],
                    bytes=after[1] - before[1],
                    wave_ns=duration,
                    max_ns=max(r[0] for r in results),
                    order=hashlib.sha256(encoded([r[1] for r in results])).hexdigest(),
                )
                if label == "cold":
                    result["open_and_cold_reads"] = after[0] - base[0]
                    result["open_and_cold_bytes"] = after[1] - base[1]
    finally:
        server.stop()
    return result


def cold_gate(runs):
    if tuple(r["arm"] for r in runs) != ARMS or len({r["pages"] for r in runs}) != 1:
        raise ValueError("cold trial arms or page counts changed")
    if len({r[phase]["order"] for r in runs for phase in ("cold", "warm")}) != 1:
        raise ValueError("ordered results changed on the same generation")

    def faster(values):
        return max(values[1:3]) < min(values[0], values[3])

    return all(
        faster([r["cold"][key] for r in runs]) for key in ("reads", "wave_ns", "max_ns")
    ) and faster([r["open_and_cold_reads"] for r in runs])


def main():
    p = argparse.ArgumentParser(description=__doc__)
    p.add_argument("--binary", type=Path, required=True)
    p.add_argument(
        "--cold",
        action="store_true",
        help="Verify Linux vector-file cache eviction and compare cold HTTP waves",
    )
    p.add_argument(
        "--require-pressure",
        action="store_true",
        help="Require cgroup v2 memory.high reclaim during every HTTP workload",
    )
    p.add_argument("--legacy", type=Path)
    p.add_argument("--output", type=Path, required=True)
    p.add_argument("--distribution", choices=SHAPES, required=True)
    p.add_argument("--port", type=int, default=19836)
    p.add_argument("--preload", type=int, default=24576)
    p.add_argument("--rows", type=int, default=24576)
    p.add_argument("--timeout", type=int, default=180)
    args = p.parse_args()
    args.output.mkdir(parents=True, exist_ok=False)
    if args.legacy and digest(args.binary) == digest(args.legacy):
        raise ValueError("legacy binary must be distinct")
    pressure = []
    rows = []
    for i, arm in enumerate(ARMS):
        root = args.output / str(i)
        print("START", i, arm, flush=True)
        env = dict(
            os.environ,
            ANTFLY_BENCH_METRICS="1",
            ANTFLY_EXPERIMENT_VECTOR_METADATA="1",
            ANTFLY_EXPERIMENT_SOURCE_SHARING=arm,
        )
        cmd = [
            sys.executable,
            str(Path(__file__).with_name("passage_write_stall.py")),
            "--output",
            str(root),
            "--binary",
            str(args.binary),
            "--port",
            str(args.port),
            "--filtered",
            "--verify-replacement",
            "--dense-embeddings",
            "vector_store",
            "--preload",
            str(args.preload),
            "--rows",
            str(args.rows),
            "--timeout",
            str(args.timeout),
            "--payload-distribution",
            args.distribution,
        ]
        before = memory_events()
        subprocess.run(cmd, env=env, check=True)
        pressure.append(pressure_delta(before, memory_events()))
        (root / "pressure.json").write_text(json.dumps(pressure[-1], indent=2))
        row = json.loads((root / "summary.json").read_text())
        print("MEASURED", i, metrics(row, arm), flush=True)
        headers = {}
        for image in (root / "db").rglob("metadata-*.afvmeta"):
            with image.open("rb") as stream:
                version = stream.read(8).decode("ascii")
            headers[version] = headers.get(version, 0) + 1
        (root / "images.json").write_text(json.dumps(headers))
        if bool(headers.get("AFVMETA2")) != (
            arm == "1" and args.distribution != "unique"
        ):
            raise ValueError("missing or unexpected streaming directory on disk")
        rows.append(row)
        if i == 1 and args.cold:
            cold = []
            for mode in ARMS:
                cold.append(cold_trial(root, args, mode))
                (root / "cold.json").write_text(json.dumps(cold, indent=2))
            cold_passed = cold_gate(cold)
        if i == 1 and args.legacy:
            checks = []
            for binary in (args.binary, args.legacy, args.binary):
                # The earlier executable must be able to ignore the new cache.
                os.environ.update(
                    ANTFLY_EXPERIMENT_VECTOR_METADATA="1",
                    ANTFLY_EXPERIMENT_SOURCE_SHARING="1",
                )
                checks.append(
                    inspect_reopen(root, binary.resolve(), args.port, args.timeout)
                )
                (root / "versions.json").write_text(json.dumps(checks, indent=2))
            if len({r["order"] for r in checks}) != 1:
                raise ValueError("ordered rankings changed across versions")
    result = compare(rows)
    result["pressure"] = pressure
    result["pressure_verified"] = (
        all(r and r["events"].get("high", 0) > 0 for r in pressure)
        and len({(r["high"], r["maximum"], r["swap"]) for r in pressure}) == 1
    )
    result["cold_passed"] = cold_passed if args.cold else None
    result["version_round_trip"] = bool(args.legacy)
    (args.output / "comparison.json").write_text(json.dumps(result, indent=2))
    if args.require_pressure and not result["pressure_verified"]:
        raise SystemExit("matched memory pressure not verified")
    if not result["performance_passed"] or (
        args.distribution == "duplicate" and args.cold and not cold_passed
    ):
        raise SystemExit("one or more performance gates failed")


if __name__ == "__main__":
    main()
