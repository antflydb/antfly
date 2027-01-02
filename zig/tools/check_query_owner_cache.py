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

"""Check production query/storage archive isolation in a private source overlay.

The temporary overlay and compiler caches stay inside the task worktree. This
checks real owner code generation, not cold-build performance or final linking.
Private DB edits must preserve the independent dispatcher and opaque consumer.
With --operations, also build the embedded library and check that protocol
and deployment edits stay outside unrelated compiler inputs.
"""

import argparse
import json
import os
import re
import signal
import subprocess
import tempfile
import time
from pathlib import Path

from cache_overlay import (
    compile_state,
    freeze_zig_sources,
    link_children,
    own,
    shared_sql_compiler,
)

ZIG_ROOT = Path(__file__).resolve().parents[1]


QUERY_UNITS = {
    "query": ("lib", "antfly-runtime-local_query"),
    "storage": ("lib", "antfly-storage-kernel"),
    "consumer": ("test_obj", "opaque-query-owner-tests"),
}
QUERY_EDITS = {
    "dispatch": ("pkg/antfly/src/storage/local_query_dispatch.zig", {"query"}),
    "execution": ("pkg/antfly/src/storage/local_query_provider.zig", {"storage"}),
    "storage": ("pkg/antfly/src/capi/server_owner.zig", {"storage"}),
    "private_layout": ("pkg/antfly-embedded/src/storage/db/db.zig", {"storage"}),
    "contract": (
        "pkg/antfly-embedded/src/storage/local_query_abi.zig",
        set(QUERY_UNITS),
    ),
}
OPERATION_UNITS = {
    "query": QUERY_UNITS["query"],
    "storage": QUERY_UNITS["storage"],
    "api": ("lib", "antfly-runtime-api_kernel"),
    "distributed": ("lib", "antfly-runtime-distributed"),
    "restore": ("lib", "antfly-restore-coordinator"),
    "backup": ("lib", "antfly-backup-coordinator"),
    "sql": ("lib", "antfly-sql-compiler"),
    "query_page": ("lib", "antfly-query-coordinator"),
    "serverless": ("lib", "antfly-runtime-serverless"),
    "embedded": ("lib", "antfly-storage-engine"),
    "raft": ("test", "raft-library-tests"),
    "paging": ("test", "query-paging-tests"),
    "aggregation": ("test_obj", "aggregation-plan-tests"),
    "mutation": ("test", "mutation_plan-tests"),
    "transform": ("test", "transform_read_plan-tests"),
}
OPERATION_EDITS = {
    "http": ("pkg/antfly/src/api/http_server.zig", {"api"}),
    "raft": ("lib/raft/src/core/raft.zig", {"raft", "distributed"}),
    "backup_coordinator": (
        "pkg/antfly-embedded/src/backup/coordinator.zig",
        {"backup"},
    ),
    "query_coordinator": (
        "pkg/antfly-embedded/src/query/coordinator.zig",
        {"query_page"},
    ),
    "restore_coordinator": (
        "pkg/antfly-embedded/src/restore/coordinator.zig",
        {"restore"},
    ),
    "restore_plan": ("pkg/antfly/src/api/restore_staging_driver.zig", {"api"}),
    "sql_compiler": ("pkg/antfly-embedded/src/sql_compile_root.zig", {"sql"}),
    "grammar": ("pkg/antfly-embedded/src/sql/grammar.zig", {"sql", "embedded"}),
    "staging": (
        "pkg/antfly-embedded/src/storage/lite/restore_staging.zig",
        {"storage", "embedded"},
    ),
}


def operation_matrix(linux_baseline):
    if shared_sql_compiler("debug", linux_baseline):
        return OPERATION_UNITS, OPERATION_EDITS
    # In a direct build a grammar edit must invalidate the parsing callers.
    # A private edit to the native provider has no production consumers.
    units = OPERATION_UNITS.copy()
    del units["sql"]
    edits = OPERATION_EDITS.copy()
    edits["sql_compiler"] = (edits["sql_compiler"][0], set())
    edits["grammar"] = (
        edits["grammar"][0],
        {"api", "distributed", "storage", "embedded"},
    )
    return units, edits


def embedded_link_state(output):
    # Mach-O uses a separate native link command. On ELF the source-free
    # shared library step links the storage and provider archives.
    match = re.search(r"run \S+ \(libantfly\.dylib\) (success|cached)\b", output)
    return match[1] if match else compile_state(output, "lib", "antfly")


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--report", type=Path, required=True)
    parser.add_argument(
        "--operations",
        action="store_true",
        help="Check HTTP, Raft, backup, query and restore edits against stripped production units",
    )
    parser.add_argument(
        "--linux-baseline",
        action="store_true",
        help="Target x86_64 GNU Linux baseline for the operations workflow",
    )
    args = parser.parse_args()
    if args.linux_baseline and not args.operations:
        parser.error("--linux-baseline requires --operations")
    units, edits = (
        operation_matrix(args.linux_baseline)
        if args.operations
        else (QUERY_UNITS, QUERY_EDITS)
    )
    steps = ["opaque-query-consumer-compile"]
    if args.operations:
        steps = [
            "operation-archives",
            "capi",
            "lib-raft-test",
            "query-paging-test",
            "aggregation-plan-test",
            "mutation-plan-test",
            "-Dlocal-inference=false",
            "-Dstrip=true",
            "-Dsystem-blas=false",
            "-j1",
        ]
    if args.linux_baseline:
        steps.extend(
            [
                "-Dtarget=x86_64-linux-gnu",
                "-Dcpu=baseline",
                "-Dshared-pdf-templates=true",
                "-Dshared-pdf-sessions=false",
                "-Dshared-image-operations=false",
                "-Dshared-lake-execution=false",
            ]
        )
    report_path = args.report.resolve()
    report_path.parent.mkdir(parents=True, exist_ok=True)
    cache = ZIG_ROOT / ".zig-cache" / "query-owner-overlays"
    cache.mkdir(parents=True, exist_ok=True)
    report = {
        "scope": "production operation boundaries"
        if args.operations
        else "production query and storage owner codegen",
        "steps": steps,
        "passed": False,
        "phases": [],
    }
    with tempfile.TemporaryDirectory(dir=cache) as directory:
        root = Path(directory) / "zig"
        if args.operations:
            # API schema inputs and the embedded installation's license files.
            for name in (
                "LICENSES",
                "THIRD_PARTY_NOTICES.md",
                "scripts",
                "specs",
                "openapi.yaml",
            ):
                (root.parent / name).symlink_to(ZIG_ROOT.parent / name)
        link_children(ZIG_ROOT, root)
        # Freeze authored code and construction inputs for the complete matrix.
        # Implementation work can continue in the source tree without changing
        # the compiler's inputs halfway through an initial or mutation phase.
        # Assets remain shared; every mutated source is a private overlay copy.
        sources = freeze_zig_sources(ZIG_ROOT, root)
        report["source_snapshot"] = {
            "files": len(sources),
            "bytes": sum(source.stat().st_size for source in sources),
        }
        phases = {"initial": (None, set(units)), "warm": (None, set()), **edits}
        for phase, (path, rebuilt) in phases.items():
            if path:
                changed = own(root, path)
                source = changed.read_text()
                if phase == "private_layout":
                    marker = (
                        "    query_schema_identity: std.atomic.Value(u64) = .init(0),"
                    )
                    if source.count(marker) != 1:
                        raise RuntimeError(
                            "DB declaration changed; update private-layout probe"
                        )
                    changed.write_text(
                        source.replace(
                            marker, "    query_layout_cache_probe: u64 = 0,\n" + marker
                        )
                    )
                else:
                    changed.write_text(
                        source + "\n// Isolated production owner cache mutation.\n"
                    )
            print("query owner:", phase, flush=True)
            started = time.monotonic()
            before = os.times()
            process = subprocess.Popen(
                [
                    "python3",
                    "tools/run_bounded_zig_build.py",
                    "--",
                    "build",
                    "runtime-unit-local_query",
                    "runtime-unit-storage-adapter",
                    *steps,
                    "-Doptimize=debug",
                    "-Dmetal=false",
                    "-Dcuda=false",
                    "--summary",
                    "all",
                ],
                cwd=root,
                env=dict(
                    os.environ,
                    ZIG_LOCAL_CACHE_DIR=str(root / ".zig-cache"),
                    ZIG_GLOBAL_CACHE_DIR=str(ZIG_ROOT / ".zig-cache" / "global"),
                ),
                stdout=subprocess.PIPE,
                stderr=subprocess.STDOUT,
                text=True,
                start_new_session=True,
            )
            try:
                output, _ = process.communicate(
                    timeout=3600 if args.operations else 1800
                )
            except BaseException:
                os.killpg(process.pid, signal.SIGTERM)
                try:
                    process.communicate(timeout=10)
                except subprocess.TimeoutExpired:
                    os.killpg(process.pid, signal.SIGKILL)
                    process.communicate()
                raise
            log = report_path.with_name(report_path.stem + "-" + phase + ".log")
            log.write_text(output)
            after = os.times()
            row = {
                "phase": phase,
                "elapsed_s": time.monotonic() - started,
                "child_cpu_s": (after.children_user - before.children_user)
                + (after.children_system - before.children_system),
                "returncode": process.returncode,
                "log": str(log),
            }
            report["phases"].append(row)
            report_path.write_text(json.dumps(report, indent=2) + "\n")
            if process.returncode:
                raise RuntimeError("owner compilation failed: " + str(log))
            actual = {
                key: compile_state(output, kind, name)
                for key, (kind, name) in units.items()
            }
            expected = {key: "success" if key in rebuilt else "cached" for key in units}
            if args.operations:
                row["embedded_link"] = embedded_link_state(output)
            row["compilers"] = actual
            row["expected"] = expected
            report_path.write_text(json.dumps(report, indent=2) + "\n")
            if args.operations:
                expected_link = "success" if "embedded" in rebuilt else "cached"
                if row["embedded_link"] != expected_link:
                    raise RuntimeError(
                        f"{phase}: embedded link expected {expected_link}; see {log}"
                    )
            if actual != expected:
                raise RuntimeError(
                    f"{phase}: expected {expected}, observed {actual}; see {log}"
                )
    report["passed"] = True
    report_path.write_text(json.dumps(report, indent=2) + "\n")


if __name__ == "__main__":
    main()
