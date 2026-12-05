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

"""Build or run the release-specific GB10 Qwen4 qualification decoder."""

import argparse
import json
import os
import platform
import shutil
import struct
import sys
import subprocess
import tempfile
from pathlib import Path

SOURCE = Path(__file__).resolve().parent
ROOT = SOURCE.parents[4]
BUILD = ROOT / ".benchmark-results" / "qwen4-native"
MAX_CONTEXT = 2048


def build():
    BUILD.mkdir(parents=True, exist_ok=True)
    if platform.machine() != "aarch64":
        raise SystemExit("This benchmark is qualified on the AArch64 GB10 host.")
    tool = json.loads((ROOT / "scripts/ci/toolchain-policy.json").read_text())["zig"]
    pkg = f"github:NixOS/nixpkgs/{tool['nixpkgsRevision']}#{tool['nixAttribute']}"
    env = os.environ.copy()
    if shutil.which("nix"):
        nix = ["nix"]
    elif (BUILD / "nix-portable").is_file():
        nix = [BUILD / "nix-portable", "nix"]
        env.update(
            NP_LOCATION=str(BUILD / "nix-local"),
            XDG_CACHE_HOME=str(BUILD / "nix-cache"),
        )
    else:
        raise SystemExit(
            "Install Nix, or place the AArch64 nix-portable binary in " + str(BUILD)
        )
    # Publish the executable with the exact device images it was built against.
    with tempfile.TemporaryDirectory(dir=BUILD) as temp:
        stage = Path(temp)
        src = stage / "inference-src"
        src.symlink_to(ROOT / "zig/pkg/inference/src", target_is_directory=True)
        # The parser includes model metadata helpers outside src/gguf.
        (stage / "gguf.zig").write_text(
            'pub const graph = @import("inference-src/architectures/qwen4_graph.zig");\n'
            'pub const cuda_programs = @import("inference-src/tile/cuda_standalone.zig");\n'
            'pub const cubin = @embedFile("primitives.cubin");\n'
            'pub const stream_ptx = @embedFile("inference-src/ops/cuda/" ++ cuda_programs.stream_gates.file);\n'
            'pub const attention_ptx = @embedFile("inference-src/ops/cuda/" ++ cuda_programs.paged_causal_prefill.file);\n'
        )
        cuda = Path(os.environ.get("CUDA_HOME", "/usr/local/cuda"))
        subprocess.run(
            [
                cuda / "bin/nvcc",
                "-O3",
                "--cubin",
                "-arch=sm_121a",
                "-std=c++17",
                src / "ops/cuda/kernels/hybrid_decode.cu",
                "-o",
                stage / "primitives.cubin",
            ],
            check=True,
        )
        cache = ROOT / "zig/.zig-cache"
        subprocess.run(
            [
                *nix,
                "shell",
                pkg,
                "-c",
                "zig",
                "build-exe",
                "-O",
                "ReleaseFast",
                "-lc",
                "-lcuda",
                "-lcublas",
                "-L" + str(cuda / "lib64"),
                "-rpath",
                cuda / "lib64",
                "-L/usr/lib/aarch64-linux-gnu",
                "--dynamic-linker",
                "/lib/ld-linux-aarch64.so.1",
                "--cache-dir",
                cache,
                "--global-cache-dir",
                cache,
                "--dep",
                "gguf",
                "-Mroot=" + str(SOURCE / "decoder.zig"),
                "-Mgguf=gguf.zig",
                "-femit-bin=native-decoder",
            ],
            cwd=stage,
            env=env,
            check=True,
        )
        (stage / "primitives.cubin").replace(BUILD / "primitives.cubin")
        (stage / "native-decoder").replace(BUILD / "native-decoder")


def generate(args):
    from tokenizers import Tokenizer

    tokenizer = Tokenizer.from_file(str(args.tokenizer))
    if args.rendered_prompt:
        text = args.rendered_prompt.read_text()
    else:
        if not args.template:
            raise SystemExit("--template is required with --question")
        from transformers.utils.chat_template_utils import _compile_jinja_template

        template = _compile_jinja_template(args.template.read_text())
        text = template.render(
            messages=[{"role": "user", "content": args.question}],
            reasoning_effort=args.reasoning_effort or "off",
            add_generation_prompt=True,
        )
    ids = tokenizer.encode(text, add_special_tokens=False).ids
    if not ids or len(ids) + args.max_new_tokens - 1 > MAX_CONTEXT:
        raise SystemExit(
            f"Prompt tokens ({len(ids)}) plus decode steps ({args.max_new_tokens - 1}) must fit {MAX_CONTEXT} positions."
        )
    with tempfile.TemporaryDirectory(dir=BUILD) as scratch:
        input_file, output_file = (
            Path(scratch) / name for name in ("input.ids", "output.ids")
        )
        input_file.write_bytes(struct.pack(f"<{len(ids)}I", *ids))
        subprocess.run(
            [
                BUILD / "native-decoder",
                args.model.resolve(),
                input_file,
                "generate",
                str(args.max_new_tokens - 1),
                "-",
                output_file,
            ],
            cwd=BUILD,
            check=True,
        )
        data = output_file.read_bytes()
        generated = list(struct.unpack(f"<{len(data) // 4}I", data))
        if args.question is not None and args.reasoning_effort not in (None, "off"):
            end = tokenizer.token_to_id("</think>")
            if end not in generated:
                print(
                    "Generation ended during reasoning; no final answer.",
                    file=sys.stderr,
                )
                return
            generated = generated[generated.index(end) + 1 :]
        print(tokenizer.decode(generated, skip_special_tokens=True))


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    commands = parser.add_subparsers(dest="command", required=True)
    commands.add_parser(
        "build", help="build the native decoder with the repository's pinned Nix Zig"
    )
    run = commands.add_parser(
        "generate", help="generate from Qwen4-35B-A3B-Q4_K_M.gguf"
    )
    run.add_argument("--model", type=Path, required=True)
    run.add_argument(
        "--tokenizer",
        type=Path,
        required=True,
        help="official tokenizer-compat/tokenizer.json",
    )
    run.add_argument(
        "--template", type=Path, help="release chat template for a text-only question"
    )
    run.add_argument(
        "--reasoning-effort",
        choices=("off", "low", "high", "xhigh"),
        help="reasoning effort for --question (default: off)",
    )
    prompt = run.add_mutually_exclusive_group(required=True)
    prompt.add_argument("--question")
    prompt.add_argument("--rendered-prompt", type=Path)
    run.add_argument("--max-new-tokens", type=int, default=64)
    args = parser.parse_args()
    if args.command == "build":
        build()
    elif args.rendered_prompt and args.reasoning_effort is not None:
        parser.error(
            "--reasoning-effort requires --question; a rendered prompt already sets its effort"
        )
    elif 1 <= args.max_new_tokens <= MAX_CONTEXT:
        generate(args)
    else:
        parser.error(f"--max-new-tokens must be between 1 and {MAX_CONTEXT}")


if __name__ == "__main__":
    main()
