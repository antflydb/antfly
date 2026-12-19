#!/usr/bin/env bash
# Copyright 2026 Antfly, Inc.
# SPDX-License-Identifier: Apache-2.0
# Exercise one real FP32 encoder query projection and pause mid-accumulation.
set -euo pipefail
if [[ $# != 2 ]]; then
  echo "usage: $0 GLINER25_BASE NEW_WORK_DIR" >&2
  exit 2
fi
trainer=${TRAIN_GLINER25:-zig-out/bin/train-gliner25}
model=$(realpath "$1")
w=$(realpath -m "$2")
data=$(realpath "$(dirname "$0")/../testdata/gliner25/training_job_small_v1/train.jsonl")
[[ -x "$trainer" ]] || { echo "Set TRAIN_GLINER25 to the native trainer executable" >&2; exit 2; }
mkdir "$w"
jq -n --arg model "$model" --arg data "$data" '
  {version:1,source_dir:$model,train_file:$data,execution:"resident_cuda",
   run:{mode:"lora",epochs:2,batch_size:1,accumulation:2,scheduler:"constant",warmup_steps:0,shuffle:false},
   gold_start:1,gold_end:1,memory:{host_bytes:5368709120},source_limits:{max_auxiliary_bytes:134217728},
   peft:{kind:"lora",rank:4,alpha:8,targets:["encoder.encoder.layer.0.attention.self.query_proj"]},
   training_limits:{encoder:{max_forward_tensor_bytes:4294967296},head_graph:{max_tensor_elements:268435456},
     differentiation:{max_tape_bytes:2147483648,max_cotangent_bytes:1073741824},
     resident:{program:{max_working_bytes:2147483648,max_capture_bytes:2147483648,
       instruction:{primitive:{max_scatter_work:536870912}}}}}}' > "$w/base.json"

for format in q8_0 q4_k; do
  jq --arg dest "$w/$format" --arg f "$format" '.output_dir=$dest | .qat={format:$f,start_step:0}' "$w/base.json" > "$w/$format.json"
  "$trainer" "$w/$format.json" > "$w/$format.log" 2>&1
  jq -se 'length==4 and all(.[]; .qat_bindings==1 and (.optimizer.loss|isfinite) and (.optimizer.grad_norm|isfinite)) and
    .[-1].optimizer.identity.optimizer_step==2' "$w/$format/progress.jsonl" >/dev/null
  dir="$w/$format/model"
  hash=$(sha256sum "$dir/qat/projections.gguf" | cut -d ' ' -f1)
  jq -e --arg hash "$hash" --arg f "$format" '.qat.format==$f and .projections.sha256==$hash' "$dir/antfly_gliner25_training.json" >/dev/null
done
if cmp -s "$w/q4_k/model/adapter_model.safetensors" "$w/q8_0/model/adapter_model.safetensors"; then
  echo "Expected distinct adapter updates" >&2
  exit 1
fi
jq --arg out "$w/partial" '.output_dir=$out' "$w/q4_k.json" > "$w/partial.json"
"$trainer" "$w/partial.json" --stop-after-microbatches 1 > "$w/partial.log" 2>&1
jq -e '.status=="paused" and .accumulated_microbatches==1' "$w/partial/result.json" >/dev/null
jq --arg out "$w/resumed" --arg state "$w/partial/latest.safetensors" '.output_dir=$out | .resume_from=$state' "$w/q4_k.json" > "$w/resumed.json"
"$trainer" "$w/resumed.json" > "$w/resumed.log" 2>&1
for f in model/adapter_model.safetensors model/qat/projections.gguf latest.safetensors; do
  cmp "$w/q4_k/$f" "$w/resumed/$f"
done
echo "PASS GLiNER2.5 CUDA QAT and exact Q4_K continuation"
