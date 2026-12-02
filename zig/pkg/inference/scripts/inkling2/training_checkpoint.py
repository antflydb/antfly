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

"""Optimizer-boundary recovery for the local Inkling adapter trainer."""

import hashlib
import json
import os
from pathlib import Path
import tempfile


VERSION = 1


def file_sha256(path):
    with path.open("rb") as source:
        return hashlib.file_digest(source, "sha256").hexdigest()


def examples_sha256(examples):
    digest = hashlib.sha256()
    for example in examples:
        digest.update(json.dumps(example, separators=(",", ":")).encode("ascii"))
        digest.update(b"\n")
    return digest.hexdigest()


def identity(args, examples, evaluation, packages, torch):
    configuration = (
        "mode",
        "sequence_length",
        "rank",
        "learning_rate",
        "gradient_accumulation_steps",
        "gradient_checkpointing",
        "attention",
        "expert_chunk",
        "seed",
        "deterministic",
    )
    return {
        "version": VERSION,
        "options": {name: getattr(args, name) for name in configuration},
        "device": [torch.cuda.get_device_name(), *torch.cuda.get_device_capability()],
        "packages": dict(packages),
        "training_sha256": examples_sha256(examples),
        "evaluation_sha256": examples_sha256(evaluation),
        "base_sha256": {
            filename: file_sha256(args.checkpoint / filename)
            for filename in ("config.json", "model-00001-of-00001.safetensors")
        },
    }


def sync_directory(directory):
    fd = os.open(directory, os.O_RDONLY | os.O_DIRECTORY)
    try:
        os.fsync(fd)
    finally:
        os.close(fd)


def write_atomic(path, write):
    temporary = None
    try:
        with tempfile.NamedTemporaryFile(
            dir=path.parent, prefix=f".{path.name}-", delete=False
        ) as output:
            temporary = Path(output.name)
            write(output)
            output.flush()
            os.fsync(output.fileno())
        os.replace(temporary, path)
        sync_directory(path.parent)
    finally:
        if temporary is not None:
            temporary.unlink(missing_ok=True)


def save(torch, directory, identity, steps, trainable, optimizer):
    if not directory.exists():
        directory.mkdir()
        sync_directory(directory.parent)
    path = directory / f"step-{steps[-1]['step']:08d}.pt"
    payload = {
        "identity": identity,
        "steps": steps,
        "trainable": {name: param.detach().cpu() for name, param in trainable.items()},
        "optimizer": optimizer.state_dict(),
        "rng_cpu": torch.get_rng_state(),
        "rng_cuda": torch.cuda.get_rng_state(),
    }
    write_atomic(path, lambda output: torch.save(payload, output))
    return path


def read(torch, path, expected, final_step):
    state = torch.load(path, map_location="cpu", weights_only=True)
    if not isinstance(state, dict) or state.get("identity") != expected:
        raise ValueError(
            "Resume checkpoint does not match the base, dataset, settings, or environment"
        )
    steps = state["steps"]
    if not 0 < len(steps) < final_step or any(
        row["step"] != number for number, row in enumerate(steps, 1)
    ):
        raise ValueError(
            "Resume checkpoint must contain a complete step history before --steps"
        )
    return state


def restore(torch, state, trainable, optimizer):
    tensors = state["trainable"]
    if list(tensors) != list(trainable):
        raise ValueError("Checkpoint adapter parameter order or names differ")
    for name, param in trainable.items():
        value = tensors[name]
        if param.shape != value.shape or param.dtype != value.dtype:
            raise ValueError(f"Checkpoint adapter shape or dtype differs for {name}")
    with torch.no_grad():
        for name, param in trainable.items():
            param.copy_(tensors[name])
    optimizer.load_state_dict(state["optimizer"])
    torch.set_rng_state(state["rng_cpu"])
    torch.cuda.set_rng_state(state["rng_cuda"])
    return state["steps"]
