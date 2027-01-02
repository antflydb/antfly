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

"""Crash before dense catch-up, then measure two readers on identical input.

Run inside an isolated writable directory. This fixture never accepts an
existing database as input. Every trial opens a fresh verified writable copy.
The cold mode advises only those copies, never the host's global page cache.
"""

import argparse
import hashlib
import json
import os
import shutil
import subprocess
import tempfile
from pathlib import Path

from passage_memory_cycles import transition_summary


def arm_settings(name):
    """All retention comparisons use the same batched marker path."""
    if name not in ("point", "batch", "reserve", "leveled", "combined"):
        raise ValueError("unknown replay arm")
    return {
        "ANTFLY_EXPERIMENT_COVERAGE_BATCH_READS": str(int(name != "point")),
        "ANTFLY_EXPERIMENT_RESERVE_VECTOR_DIRECTORY": str(
            int(name in ("reserve", "combined"))
        ),
        "ANTFLY_EXPERIMENT_RETAIN_LEVELED_PAGES": str(
            int(name in ("leveled", "combined"))
        ),
    }


def digest(path, *, cold=False):
    if not path.is_dir() or path.is_symlink():
        raise ValueError("expected private database directory")
    result = hashlib.sha256()
    count = 0
    for entry in sorted(path.rglob("*")):
        if entry.is_symlink() or not (entry.is_file() or entry.is_dir()):
            raise ValueError("non-regular fixture entry")
        name = os.fsencode(entry.relative_to(path))
        result.update(len(name).to_bytes(8, "big") + name)
        if entry.is_dir():
            result.update(b"D")
            continue
        with entry.open("rb") as file:
            result.update(b"F" + hashlib.file_digest(file, "sha256").digest())
            count += 1
            if cold:
                os.fsync(file.fileno())
                os.posix_fadvise(file.fileno(), 0, 0, os.POSIX_FADV_DONTNEED)
    if not count:
        raise ValueError("empty replay image")
    return result.hexdigest()


def records(lines, kind):
    prefix = kind + " "
    return [
        json.loads(line.split(prefix, 1)[1]) for line in lines if prefix + "{" in line
    ]


def verify(lines, rows, queries, reference):
    progress = records(lines, "memory_progress")
    if (
        len(progress) != 1
        or progress[0].get("rows") != rows
        or not 0 < progress[0]["open_us"] <= progress[0]["replay_us"]
        or not any(
            line.endswith(" passed; 0 skipped; 0 failed; 0 leaked.")
            and line.split()[0].isdigit()
            and int(line.split()[0]) > 0
            for line in lines
        )
    ):
        raise ValueError("incomplete recovery")
    coverage = records(lines, "memory_coverage")
    phases = ("recovered", "reopened", "updated", "deleted", "reinserted")
    if [p["phase"] for p in coverage] != list(phases):
        raise ValueError("missing mutation checks")
    for event in coverage:
        expected = rows - (4 if event["phase"] == "deleted" else 0)
        if (
            event["documents"],
            event["produced"],
            event["failed"],
            event["skipped"],
        ) != (expected, expected, 0, 0):
            raise ValueError("coverage mismatch")
    transition = transition_summary(
        lines, queries, False, interleaved_rows=rows, catchup_io=True
    )
    if "recovery" not in transition["intervals"]:
        raise ValueError("missing replay interval")
    order = transition["passes"][0]["ordered"]
    if reference is not None and order != reference:
        raise ValueError("ordered hits differ between copies")
    return {"progress": progress[0], "coverage": coverage, "transition": transition}


def invoke(binary, root, env, log, expected):
    with log.open("xb") as stream:
        result = subprocess.run(
            [binary, "--require-no-skips"],
            cwd=root,
            check=False,
            env=env,
            stdout=stream,
            stderr=subprocess.STDOUT,
        )
    if result.returncode != expected:
        raise RuntimeError(
            f"fixture exited {result.returncode}, expected {expected}. See {log.name}"
        )
    return log.read_text().splitlines()


def run(binary, output, rows, queries, idle_ms, arms, cold):
    binary = binary.resolve(strict=True)
    if "batch" not in arms or len(set(arms)) < 2:
        raise ValueError("expected a batch control and a comparison")
    policies = {arm: arm_settings(arm) for arm in arms}
    env = {
        k: v for k, v in os.environ.items() if not k.startswith("ANTFLY_BENCH_MEMORY_")
    }
    env.update(
        {
            "ANTFLY_BENCH_MEMORY_" + k: str(v)
            for k, v in {
                "ROWS": rows,
                "TRANSITION_QUERIES": queries,
                "IDLE_MS": idle_ms,
                "FILTERED": 1,
                "TRUTH": 1,
                "SYNC": 1,
                "COLLECT": 1,
                "INTERLEAVED": 1,
                "CHECK_ORDER": 1,
                "CYCLES": 1,
            }.items()
        }
    )
    env["ANTFLY_BENCH_CATCHUP_IO"] = "1"
    env.update(arm_settings("point"))
    if set(arms).intersection(("reserve", "combined")) and any(
        env.get("ANTFLY_EXPERIMENT_" + key) != "1"
        for key in ("RETAIN_VECTOR_DIRECTORY", "RETAIN_POSTING_PAGES")
    ):
        raise ValueError(
            "reserve comparison requires both posting and vector directory retention"
        )
    output.mkdir()
    reference = None
    with tempfile.TemporaryDirectory(dir=output) as work:
        root = Path(work)
        seed = root / "replay-db"
        log = output / "freeze.log"
        lines = invoke(binary, root, dict(env, ANTFLY_BENCH_MEMORY_FREEZE="1"), log, 86)
        if records(lines, "memory_frozen") != [{"rows": rows, "initial": 64}]:
            raise ValueError("fixture did not acknowledge the full seed")
        frozen = digest(seed)
        with binary.open("rb") as file:
            binary_hash = hashlib.file_digest(file, "sha256").hexdigest()
        config = {
            "binary": binary_hash,
            "seed": frozen,
            "rows": rows,
            "queries": queries,
            "idle_ms": idle_ms,
            "advise_cold": cold,
            "arms": arms,
            "policies": policies,
            "experiments": {
                k: v
                for k, v in env.items()
                if k.startswith("ANTFLY_EXPERIMENT_")
                and k not in policies["batch"]
                and v in ("0", "1")
            },
        }
        (output / "config.json").write_text(json.dumps(config, sort_keys=True))
        print("frozen", rows, flush=True)
        for number, arm in enumerate(arms):
            case = f"{number:02}-{arm}"
            with tempfile.TemporaryDirectory(dir=root) as temp:
                trial = Path(temp)
                image = shutil.copytree(seed, trial / "replay-db", symlinks=True)
                if digest(image, cold=cold) != frozen:
                    raise ValueError("copy differs from frozen input")
                settings = dict(env, ANTFLY_BENCH_MEMORY_REPLAY="1")
                settings.update(policies[arm])
                print("starting", case, flush=True)
                lines = invoke(binary, trial, settings, output / (case + ".log"), 0)
                result = verify(lines, rows, queries, reference)
                t = result["transition"]
                reference = t["passes"][0]["ordered"]
                (output / (case + ".json")).write_text(json.dumps(result))
                print(
                    case,
                    result["progress"],
                    "p95_us",
                    [p["p95_us"] for p in t["passes"]],
                    flush=True,
                )
            if digest(seed) != frozen:
                raise ValueError("seed changed during replay")
    (output / "complete.json").write_text(
        json.dumps({"arms": arms, "ordered": reference})
    )


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("binary", type=Path)
    parser.add_argument("output", type=Path)
    parser.add_argument("--rows", type=int, default=204800)
    parser.add_argument("--queries", type=int, default=96)
    parser.add_argument("--idle-ms", type=int, default=2000)
    parser.add_argument("--cold", action="store_true")
    parser.add_argument(
        "--arms",
        nargs="+",
        choices=("point", "batch", "reserve", "leveled", "combined"),
        default=["point", "batch", "batch", "point"],
    )
    options = parser.parse_args()
    if options.cold and not hasattr(os, "posix_fadvise"):
        parser.error("cold mode requires posix_fadvise")
    run(**vars(options))
