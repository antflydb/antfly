#!/usr/bin/env bash
# Copyright 2026 Antfly, Inc.
# SPDX-License-Identifier: Apache-2.0
# Exercise a tied expert on live routes and compare complete split outputs.
set -euo pipefail
if [[ $# != 2 ]]; then
  echo "usage: $0 MODEL_DIR NEW_RESULT_DIR | --check RESULT_DIR" >&2
  exit 2
fi
d=$(realpath -m "$2")
if [[ $1 != --check ]]; then
  model=$(realpath "$1")
  fixture=$(cd "$(dirname "$0")/../testdata/finetune/inkling2" && pwd)
  trainer=${TRAIN_INKLING:-zig-out/bin/antfly-inference-inkling2-train-cuda}
  [[ -x "$trainer" && -f "$model/model-00001-of-00001.safetensors" ]] || exit 2
  mkdir "$d"
  cat "$fixture"/train-{21,128}.jsonl > "$d/train.jsonl"
  common=(--targets all --arithmetic fast --rank 4 --max-tokens 256
          --learning-rate 0.0003 --save-state)
  jobs=()
  for name in gate part resumed down; do
    steps=3
    flags=(--qat-q4-k-start 0 --qat-expert 8:92:gate_up)
    case $name in
      part) steps=2 ;;
      resumed) flags+=(--resume-state "$d/part/training_state.safetensors") ;;
      down) flags=(--qat-q8-0-start 0 --qat-expert 8:92:down) ;;
    esac
    if [[ $name != gate ]]; then jobs+=(--next); fi
    jobs+=("$d/train.jsonl" "$d/$name" --require-expert-activity --steps "$steps" "${common[@]}" "${flags[@]}")
  done
  "$trainer" "$model" "${jobs[@]}" > "$d/ink.log" 2>&1
fi
for file in adapter_model.safetensors training_state.safetensors qat/projections.gguf; do
  cmp "$d/gate/$file" "$d/resumed/$file"
done
jq -e -n --slurpfile g "$d/gate/result.json" --slurpfile p "$d/part/result.json" \
  --slurpfile r "$d/resumed/result.json" --slurpfile d "$d/down/result.json" '
  all([$g[], $p[], $r[], $d[]][];
    .targets == 98 and .adapter_reload_exact and .world_size == 1 and
    .steps == .qat_updates and .qat.mode == "qat" and
    .qat_expert.layer == 8 and .qat_expert.id == 92 and
    .expert_activity.tracked_from_step == 1 and
    .expert_activity.routed_tokens >= .steps and
    .expert_activity.routed_updates == .steps and
    .expert_activity.active_updates == .steps and
    .expert_activity.max_gradient_norm > 0 and
    all(.step_losses[]; isfinite)) and
  $g[0].qat.format == "q4_k" and $g[0].qat_expert.projection == "gate_up" and
  $d[0].qat.format == "q8_0" and $d[0].qat_expert.projection == "down" and
  $r[0].resumed_steps == 2 and $r[0].expert_activity == $g[0].expert_activity and
  $g[0].step_losses == ($p[0].step_losses + $r[0].step_losses)' >/dev/null

# Inspect only the exported artifacts. A zero B would pass the resume check
# even if this fixture never reached the requested expert.
python3 -B - "$d" <<'PY'
import json
import math
import re
import struct
import sys
from pathlib import Path

log = (Path(sys.argv[1]) / "ink.log").read_text()
events = re.findall(r"^expert step=(\d+) routes=(\d+) grad_norm=(\S+)", log, re.M)
if [int(step) for step, _, _ in events] != [1, 2, 3, 1, 2, 3, 1, 2, 3]:
    raise SystemExit("incomplete expert update trace")
if not all(int(routes) > 0 and 0 < float(norm) < math.inf for _, routes, norm in events):
    raise SystemExit("fixture did not exercise the expert on every update")
if events[:3] != events[3:6]:
    raise SystemExit("resumed expert routes or gradient norms differ")

for job, trace in (("gate", events[:3]), ("part", events[3:5]), ("resumed", events[3:6]), ("down", events[6:])):
    stats = json.loads((Path(sys.argv[1]) / job / "result.json").read_text())["expert_activity"]
    if stats["routed_tokens"] != sum(int(e[1]) for e in trace) or stats["max_gradient_norm"] != max(float(e[2]) for e in trace):
        raise SystemExit(f"{job} cumulative activity disagrees with trace")

for job, projection, kind in (("gate", "gate_up", 12), ("down", "down", 8)):
    root = Path(sys.argv[1]) / job
    module = f"model.llm.layers.8.mlp.experts.92.{projection}"
    with (root / "adapter_model.safetensors").open("rb") as src:
        size, = struct.unpack("<Q", src.read(8))
        tensors = json.loads(src.read(size))
        meta = tensors[f"base_model.model.{module}.lora_B.weight"]
        lo, hi = meta["data_offsets"]
        src.seek(8 + size + lo)
        values = struct.unpack(f"<{(hi - lo) // 4}f", src.read(hi - lo))
        if meta["dtype"] != "F32" or not all(map(math.isfinite, values)) or not any(values):
            raise SystemExit(f"{job} expert B is invalid or unchanged")
    with (root / "qat/projections.gguf").open("rb") as src:
        if struct.unpack("<4sIQQ", src.read(24)) != (b"GGUF", 3, 98, 0):
            raise SystemExit("unexpected projection directory")
        found = 0
        for _ in range(98):
            length, = struct.unpack("<Q", src.read(8))
            name = src.read(length).decode()
            dims, cols, rows, dtype, offset = struct.unpack("<IQQIQ", src.read(32))
            if name == module + ".weight":
                found += int(dims == 2 and dtype == kind and rows == meta["shape"][0])
        if found != 1:
            raise SystemExit(f"{job} expert projection missing or malformed")
    print(f"{projection} max |B| = {max(map(abs, values)):.8g}")
PY
echo 'Inkling live expert QAT and exact continuation passed'
