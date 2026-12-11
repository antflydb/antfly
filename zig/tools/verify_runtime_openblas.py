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

"""Exercise optional OpenBLAS loading, fallback, ABI checks and bounded threading.

Uses tiny shared-library fixtures, not a system OpenBLAS installation. Pass
--openblas-library to additionally exercise a real pthread LP64 OpenBLAS.
"""

import argparse
import os
import platform
from pathlib import Path
import subprocess
import tempfile

FIXTURE = r"""
#ifndef BAD_ABI
#define BAD_ABI 0
#endif
#ifndef PARALLEL
#define PARALLEL 1
#endif
static int threads;
const char *openblas_get_config(void) { return BAD_ABI ? "OpenBLAS USE64BITINT" : "OpenBLAS test LP64"; }
int openblas_get_parallel(void) { return PARALLEL; }
void openblas_set_num_threads(int n) { threads = n; }
int openblas_get_num_threads(void) { return threads; }
#ifndef MISSING_SGEMM
void cblas_sgemm(int layout, int ta, int tb, int m, int n, int k,
                float alpha, const float *a, int lda, const float *b, int ldb,
                float beta, float *c, int ldc) {
    if (layout != 101) __builtin_trap();
    for (int i=0; i<m; ++i) for (int j=0; j<n; ++j) {
        float sum=0;
        for (int p=0; p<k; ++p)
            sum += a[ta == 111 ? i*lda+p : p*lda+i] * b[tb == 111 ? p*ldb+j : j*ldb+p];
        c[i*ldc+j] = alpha*sum + (beta == 0 ? 0 : beta*c[i*ldc+j]);
    }
}
#endif
"""


def run(argv, env=None, success=True):
    p = subprocess.run(
        [str(x) for x in argv],
        env=env,
        text=True,
        stdout=subprocess.PIPE,
        stderr=subprocess.STDOUT,
        timeout=600,
    )
    if success and p.returncode:
        raise RuntimeError(f"{argv}:\n{p.stdout}")
    return p


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--zig", default="zig")
    parser.add_argument("--cc", default="cc")
    parser.add_argument("--openblas-library")
    args = parser.parse_args()
    root = Path(__file__).resolve().parents[1]
    arch = {
        "x86_64": "x86_64",
        "amd64": "x86_64",
        "aarch64": "aarch64",
        "arm64": "aarch64",
    }.get(platform.machine().lower())
    if platform.system() != "Linux" or arch is None:
        parser.error("run on Linux x86-64 or Arm64 (the probes execute natively)")
    # Zig never evicts caches: keep fixture builds in this checkout, clean
    # them on exit, and never put a throwaway build cache under /tmp.
    fixture_root = root / ".zig-cache" / "openblas-fixtures"
    fixture_root.mkdir(parents=True, exist_ok=True)
    with tempfile.TemporaryDirectory(prefix="run-", dir=fixture_root) as tmp:
        out = Path(tmp)
        (out / "fixture.c").write_text(FIXTURE)
        libs = {}
        for name, flags in [
            ("good", []),
            ("ilp64", ["-DBAD_ABI=1"]),
            ("openmp", ["-DPARALLEL=2"]),
            ("sequential", ["-DPARALLEL=0"]),
            ("missing-symbol", ["-DMISSING_SGEMM=1"]),
        ]:
            libs[name] = out / f"{name}.so"
            run(
                [
                    args.cc,
                    "-shared",
                    "-fPIC",
                    *flags,
                    out / "fixture.c",
                    "-o",
                    libs[name],
                ]
            )
        cache = ["--cache-dir", out / "cache", "--global-cache-dir", out / "global"]
        run([args.zig, "test", root / "pkg/inference/build/blas.zig", *cache])
        objects = []
        if arch == "x86_64":
            # linalg dispatch references both x86 kernel objects.
            for name, features in (
                ("avx2", "+avx+avx2+fma+f16c"),
                ("avx512", "+avx+avx2+fma+f16c+avx512f+avx512bw+avx512dq+avx512vl"),
            ):
                obj = out / f"{name}.o"
                run(
                    [
                        args.zig,
                        "build-obj",
                        root / f"lib/linalg/src/x86_{name}.zig",
                        "-target",
                        f"{arch}-linux-gnu",
                        f"-mcpu=baseline{features}",
                        "-O",
                        "fast",
                        "-fPIC",
                        f"-femit-bin={obj}",
                        *cache,
                    ]
                )
                objects.append(obj)
        for abi, enabled in (("gnu", True), ("gnu", False), ("musl", True)):
            active = enabled and abi == "gnu"
            (out / "options.zig").write_text(
                "pub const enable_metal = false;\n"
                "pub const enable_system_blas = false;\n"
                "pub const enable_runtime_openblas = " + str(enabled).lower() + ";\n"
            )
            binary = out / f"probe-{abi}-{enabled}"
            run(
                [
                    args.zig,
                    "test",
                    "-lc",
                    *objects,
                    "-target",
                    f"{arch}-linux-{abi}",
                    "-mcpu=baseline",
                    "-O",
                    "safe",
                    "--dep",
                    "build_options",
                    "--dep",
                    "inference_linalg",
                    "--dep",
                    "antfly_platform",
                    f"-Mroot={root / 'pkg/inference/src/openblas_probe_test.zig'}",
                    f"-Mbuild_options={out / 'options.zig'}",
                    "--dep",
                    "antfly_tile",
                    f"-Minference_linalg={root / 'lib/linalg/src/mod.zig'}",
                    f"-Mantfly_tile={root / 'lib/tile/src/mod.zig'}",
                    f"-Mantfly_platform={root / 'lib/platform/src/root.zig'}",
                    "--test-filter",
                    "OpenBLAS probe:",
                    "--test-no-exec",
                    f"-femit-bin={binary}",
                    *cache,
                ]
            )
            scenarios = [
                # Unset policy keeps native kernels even with a good library.
                ("good", None, None, False, 0),
                ("good", "auto", None, active, 2),
                ("good", "off", None, False, 0),
                ("good", "auto", "1", active, 1),
                ("good", "auto", "32", active, 2),
                ("good", "auto", "0", False, 0),
                ("absent", "auto", None, False, 0),
                ("ilp64", "auto", None, False, 0),
                ("openmp", "auto", None, False, 0),
                ("sequential", "auto", None, False, 0),
                ("missing-symbol", "auto", None, False, 0),
            ]
            if args.openblas_library:
                libs["real"] = Path(args.openblas_library).resolve()
                scenarios.append(("real", "auto", "2", active, 2))
            for name, policy, threads, expected, count in scenarios:
                env = dict(
                    os.environ,
                    ANTFLY_OPENBLAS_LIBRARY=str(libs.get(name, out / "absent.so")),
                    ANTFLY_INFERENCE_CPU_THREADS="2",
                    EXPECT_BLAS=str(expected).lower(),
                    EXPECT_THREADS=str(count),
                )
                env.pop("OPENBLAS_NUM_THREADS", None)
                env.pop("ANTFLY_INFERENCE_BLAS", None)
                if policy is not None:
                    env["ANTFLY_INFERENCE_BLAS"] = policy
                if threads is not None:
                    env["OPENBLAS_NUM_THREADS"] = threads
                result = run([binary], env)
                print(
                    f"{abi}/enabled={enabled}/{name}/{policy}/threads={threads}: {result.stdout.strip().splitlines()[-1]}",
                    flush=True,
                )
            if active:
                for name, policy, diagnostic in [
                    ("absent", "openblas", "OpenBlasNotFound"),
                    ("ilp64", "openblas", "OpenBlasIntegerAbiMismatch"),
                    ("good", "typo", "invalid ANTFLY_INFERENCE_BLAS"),
                ]:
                    env = dict(
                        os.environ,
                        ANTFLY_OPENBLAS_LIBRARY=str(libs.get(name, out / "absent.so")),
                        ANTFLY_INFERENCE_BLAS=policy,
                        EXPECT_BLAS="true",
                    )
                    result = run([binary], env, success=False)
                    if result.returncode == 0 or diagnostic not in result.stdout:
                        raise RuntimeError(
                            f"expected rejection {diagnostic}: {result.stdout}"
                        )
                print("required-library and invalid-policy rejection: PASS", flush=True)

        # Existing link-time BLAS must not initialize a second runtime library.
        (out / "options.zig").write_text(
            "pub const enable_metal = false;\n"
            "pub const enable_system_blas = true;\n"
            "pub const enable_runtime_openblas = true;\n"
        )
        linked = out / "linked.o"
        run([args.cc, "-c", "-fPIC", out / "fixture.c", "-o", linked])
        binary = out / "probe-linked"
        run(
            [
                args.zig,
                "test",
                "-lc",
                *objects,
                linked,
                "-target",
                f"{arch}-linux-gnu",
                "-mcpu=baseline",
                "-O",
                "safe",
                "--dep",
                "build_options",
                "--dep",
                "inference_linalg",
                "--dep",
                "antfly_platform",
                f"-Mroot={root / 'pkg/inference/src/openblas_probe_test.zig'}",
                f"-Mbuild_options={out / 'options.zig'}",
                "--dep",
                "antfly_tile",
                f"-Minference_linalg={root / 'lib/linalg/src/mod.zig'}",
                f"-Mantfly_tile={root / 'lib/tile/src/mod.zig'}",
                f"-Mantfly_platform={root / 'lib/platform/src/root.zig'}",
                "--test-filter",
                "OpenBLAS probe:",
                "--test-no-exec",
                f"-femit-bin={binary}",
                *cache,
            ]
        )
        result = run(
            [binary],
            dict(
                os.environ,
                ANTFLY_INFERENCE_BLAS="openblas",
                ANTFLY_OPENBLAS_LIBRARY=str(out / "absent.so"),
                EXPECT_BLAS="true",
                EXPECT_THREADS="0",
            ),
        )
        print(
            "linked BLAS unchanged: " + result.stdout.strip().splitlines()[-1],
            flush=True,
        )


if __name__ == "__main__":
    main()
