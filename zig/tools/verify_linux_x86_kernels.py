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

"""Build and test baseline Linux kernels and isolated AVX2 and AVX-512 objects.

No model downloads or full inference build required. Optional QEMU coverage
executes the baseline binary with AVX disabled and checks forced-AVX rejection.
"""

import argparse
import os
from pathlib import Path
import re
import shutil
import subprocess
import tempfile


def cpu_flags():
    try:
        with open("/proc/cpuinfo", encoding="utf-8") as cpuinfo:
            for line in cpuinfo:
                if line.startswith("flags"):
                    return " " + line.split(":", 1)[1].strip() + " "
    except OSError:
        pass
    return ""


host_flags = cpu_flags()


def run(argv, *, env=None, success=True):
    result = subprocess.run(
        [str(x) for x in argv],
        env=env,
        text=True,
        stdout=subprocess.PIPE,
        stderr=subprocess.STDOUT,
        timeout=600,
    )
    if success and result.returncode:
        raise RuntimeError(f"{argv}:\n{result.stdout}")
    return result


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--zig", default="zig")
    parser.add_argument("--require-qemu", action="store_true")
    args = parser.parse_args()
    root = Path(__file__).resolve().parents[1]
    source = root / "lib/linalg/src"
    qemu = shutil.which("qemu-x86_64")
    if args.require_qemu and not qemu:
        parser.error("--require-qemu needs qemu-x86_64")
    fixture_root = root / ".zig-cache" / "x86-kernel-fixtures"
    fixture_root.mkdir(parents=True, exist_ok=True)
    with tempfile.TemporaryDirectory(prefix="run-", dir=fixture_root) as tmp:
        out = Path(tmp)
        cache = ["--cache-dir", out / "cache", "--global-cache-dir", out / "global"]
        linalg_modules = [
            "--dep",
            "antfly_tile",
            f"-Mroot={source / 'mod.zig'}",
            f"-Mantfly_tile={root / 'lib/tile/src/mod.zig'}",
        ]
        for abi in ("gnu", "musl"):
            target = f"x86_64-linux-{abi}"
            obj = out / f"avx2-{abi}.o"
            assembly = out / f"avx2-{abi}.s"
            run(
                [
                    args.zig,
                    "build-obj",
                    source / "x86_avx2.zig",
                    "-target",
                    target,
                    "-mcpu=baseline+avx+avx2+fma+f16c",
                    "-O",
                    "fast",
                    "-fPIC",
                    f"-femit-bin={obj}",
                    f"-femit-asm={assembly}",
                    *cache,
                ]
            )
            if not re.search(r"\bvfmadd\w*ps\b", assembly.read_text()):
                raise RuntimeError("accelerated object lacks packed FMA")
            wide = out / f"avx512-{abi}.o"
            wide_assembly = out / f"avx512-{abi}.s"
            run(
                [
                    args.zig,
                    "build-obj",
                    source / "x86_avx512.zig",
                    "-target",
                    target,
                    "-mcpu=baseline+avx+avx2+fma+f16c+avx512f+avx512bw+avx512dq+avx512vl",
                    "-O",
                    "fast",
                    "-fPIC",
                    f"-femit-bin={wide}",
                    f"-femit-asm={wide_assembly}",
                    *cache,
                ]
            )
            if not re.search(r"\bvfmadd\w*ps\b[^\n]*%zmm", wide_assembly.read_text()):
                raise RuntimeError("AVX-512 object lacks 512-bit packed FMA")
            portable_asm = out / f"portable-{abi}.s"
            run(
                [
                    args.zig,
                    "build-obj",
                    source / "x86_avx2.zig",
                    "-target",
                    target,
                    "-mcpu=baseline",
                    "-O",
                    "fast",
                    "-fPIC",
                    f"-femit-bin={out / ('portable-' + abi + '.o')}",
                    f"-femit-asm={portable_asm}",
                    *cache,
                ]
            )
            if re.search(r"\bcall\w*\s+[^\n]*\bfmaf?\b", portable_asm.read_text()):
                raise RuntimeError("portable GEMM contains a software FMA call")
            # The AVX2 symbols belong to the supplied object, not libc. Keep
            # this link-and-run check libc-free to catch accidental library tags.
            no_libc = out / f"test-{abi}-no-libc"
            run(
                [
                    args.zig,
                    "test",
                    obj,
                    wide,
                    "-target",
                    target,
                    "-mcpu=baseline",
                    "-O",
                    "safe",
                    "--test-no-exec",
                    f"-femit-bin={no_libc}",
                    *cache,
                    *linalg_modules,
                ]
            )
            result = run([no_libc])
            print(f"{abi}/no-libc: {result.stdout.strip().splitlines()[-1]}")
            if qemu:
                result = run([qemu, "-cpu", "qemu64", no_libc])
                print(f"{abi}/no-libc/no-AVX: {result.stdout.strip().splitlines()[-1]}")
            binary = out / f"test-{abi}"
            run(
                [
                    args.zig,
                    "test",
                    obj,
                    wide,
                    "-lc",
                    "-target",
                    target,
                    "-mcpu=baseline",
                    "-O",
                    "safe",
                    "--test-no-exec",
                    f"-femit-bin={binary}",
                    *cache,
                    *linalg_modules,
                ]
            )
            # On AVX-512 hosts auto selects the AVX-512 object; also force AVX2.
            forced = ("avx2",) if " avx512f" in host_flags else ()
            for kernel in ("auto", *forced, "portable"):
                env = dict(
                    os.environ,
                    ANTFLY_INFERENCE_X86_KERNEL=kernel,
                    ANTFLY_INFERENCE_CPU_THREADS="2",
                )
                result = run([binary], env=env)
                print(f"{abi}/{kernel}: {result.stdout.strip().splitlines()[-1]}")
            if qemu and abi == "musl":
                env = dict(os.environ, ANTFLY_INFERENCE_X86_KERNEL="auto")
                result = run([qemu, "-cpu", "qemu64", binary], env=env)
                print(f"musl/no-AVX: {result.stdout.strip().splitlines()[-1]}")
                env["ANTFLY_INFERENCE_X86_KERNEL"] = "avx2"
                result = run([qemu, "-cpu", "qemu64", binary], env=env, success=False)
                if (
                    result.returncode == 0
                    or "UnsupportedX86Kernel" not in result.stdout
                ):
                    raise RuntimeError(
                        "forcing AVX2 on an unsupported CPU did not reject safely"
                    )
        if not qemu:
            print("QEMU unavailable: no-AVX execution coverage skipped")


if __name__ == "__main__":
    main()
