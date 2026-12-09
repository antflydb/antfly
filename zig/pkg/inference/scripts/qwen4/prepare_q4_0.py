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

"""Quantize the pinned Qwen4 BF16 GGUF and verify its expert tensors."""

import argparse
from collections import Counter
import hashlib
import json
from pathlib import Path
import subprocess
import tempfile

from gguf import GGUFReader

SOURCE_SHA256 = "6d6bad5e4c8287cef7d90342aa75720cd4eb25ea7c6c3e8a5d906d3cec9ddcbc"
# See the ggml-org quantization card for the sensitive tensor families.
OVERRIDES = (
    r"(hc_|ssm_beta|ssm_alpha|ple_conv1d)=bf16",
    r"^per_layer_token_embd\.weight$=q5_0",
    r"ffn_(gate|up|gate_up|down)_exps\.weight$=q4_0",
)


def sha256(path):
    digest = hashlib.sha256()
    with path.open("rb") as f:
        for chunk in iter(lambda: f.read(8 << 20), b""):
            digest.update(chunk)
    return digest.hexdigest()


def check_shape(source, output):
    original, result = tuple(source.shape), tuple(output.shape)
    if original == result:
        return False
    # ggml reports the single-output shared-expert gate as a vector. It
    # remains an unquantized FP32 dot product; verify all 2,048 coefficients.
    if (
        source.name.endswith(".ffn_gate_inp_shexp.weight")
        and original == (2048, 1)
        and result == (2048,)
        and source.tensor_type.name == output.tensor_type.name == "F32"
        and source.data.tobytes() == output.data.tobytes()
    ):
        return True
    raise ValueError(
        f"unexpected dimensions or gate contents for {source.name}: {original} -> {result}"
    )


def verify(source, path):
    reader = GGUFReader(path)
    architecture = reader.fields["general.architecture"].contents()
    if architecture != "qwen4exp":
        raise ValueError(f"unexpected GGUF architecture {architecture}")
    source_tensors = {t.name: t for t in GGUFReader(source).tensors}
    tensors = {t.name: t.tensor_type.name for t in reader.tensors}
    if source_tensors.keys() != tensors.keys():
        raise ValueError("quantization changed the source tensor names")
    vector_gates = sum(check_shape(source_tensors[t.name], t) for t in reader.tensors)
    if tensors.get("per_layer_token_embd.weight") != "Q5_0":
        raise ValueError("unexpected n-gram embedding type")
    expert_names = [name for name in tensors if name.endswith("_exps.weight")]
    if not expert_names or any(tensors[name] != "Q4_0" for name in expert_names):
        raise ValueError("missing or non-Q4_0 routed expert matrices")
    for t in reader.tensors:
        if len(t.shape) >= 2 and any(
            key in t.name for key in ("hc_", "ssm_beta", "ssm_alpha", "ple_conv1d")
        ):
            if t.tensor_type.name not in {"BF16", "F32"}:
                raise ValueError(f"unexpected sensitive tensor type for {t.name}")
    return dict(
        expert_matrices=len(expert_names),
        vector_gates=vector_gates,
        tensor_types=dict(Counter(tensors.values())),
    )


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("quantizer", type=Path)
    parser.add_argument("source", type=Path)
    parser.add_argument("output", type=Path)
    parser.add_argument("--threads", type=int, default=8)
    args = parser.parse_args()
    if args.threads < 1 or args.output.exists():
        parser.error("use a positive thread count and a new output path")
    if sha256(args.source) != SOURCE_SHA256:
        raise ValueError("BF16 source digest differs from pinned ggml-org artifact")
    with tempfile.TemporaryDirectory(dir=args.output.parent) as tmp:
        candidate = Path(tmp) / "candidate.gguf"
        options = [arg for override in OVERRIDES for arg in ("--tensor-type", override)]
        subprocess.run(
            [
                str(args.quantizer.resolve()),
                *options,
                str(args.source),
                str(candidate),
                "Q4_0",
                str(args.threads),
            ],
            check=True,
        )
        receipt = verify(args.source, candidate)
        receipt.update(
            source_sha256=SOURCE_SHA256,
            sha256=sha256(candidate),
            bytes=candidate.stat().st_size,
            overrides=OVERRIDES,
        )
        # Publish a verified file without replacing another concurrent result.
        args.output.hardlink_to(candidate)
        print(json.dumps(receipt, sort_keys=True), flush=True)


if __name__ == "__main__":
    main()
