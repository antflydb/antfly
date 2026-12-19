#!/usr/bin/env bash
# Copyright 2026 Antfly, Inc.
# SPDX-License-Identifier: Apache-2.0
# Delayed activation, best selection and a same-directory rollback and resume.
set -euo pipefail
if [[ $# != 2 ]]; then
  echo "usage: $0 MODEL_DIR NEW_WORK_DIR" >&2
  exit 2
fi
w=$(realpath -m "$2")
mkdir "$w"
trainer=${TRAIN_GLINER2:-zig-out/bin/train-gliner2-autodiff}
echo '{"text":"Alice lives in Rome.","entities":[{"text":"Alice","label":"person","start":0,"end":5}]}' > "$w/train.jsonl"
echo '{"text":"Bob works here.","entities":[{"text":"Bob","label":"person","start":0,"end":3}]}' > "$w/eval.jsonl"
case "${QAT_FORMAT:-q8_0}" in
  q8_0) flag=--qat-q8-0-start ;;
  q4_k) flag=--qat-q4-k-start ;;
  *) exit 2 ;;
esac
args=(--model-dir "$(realpath "$1")" --out-dir "$w/run"
      --train-data "$w/train.jsonl" --eval-data "$w/eval.jsonl"
      --backend native --objective token --entity-types person --num-classes 2
      --lora-only-trainables --lora-targets encoder --lora-dropout 0 --lora-rank 4
      "$flag" 1 --seq-len 16 --batch-size 1 --epochs 3
      --eval-batch-size 1 --checkpoint-every-epochs 1)
"$trainer" "${args[@]}" >"$w/train.log" 2>&1
prev=$(realpath "$w/run/qat-export")
"$trainer" "${args[@]}" --resume-checkpoint "$w/run/checkpoints/epoch-1.safetensors" >"$w/resume.log" 2>&1
test "$(realpath "$w/run/qat-export")" != "$prev"
cmp "$prev/adapter_model.safetensors" "$w/run/qat-export/adapter_model.safetensors"
cmp "$prev/qat/projections.gguf" "$w/run/qat-export/qat/projections.gguf"
for bundle in "$prev" "$w/run/qat-export"; do
  test "$(jq -er '.qat.projection_sha256' "$bundle/training_manifest.json")" = "sha256:$(sha256sum "$bundle/qat/projections.gguf" | cut -d' ' -f1)"
  jq -e '.qat.start_step==1 and .qat.selected_step==.best_epoch and
    .qat.active_updates==(.best_epoch-1) and .best_epoch>=2' "$bundle/training_manifest.json" >/dev/null
  jq -se '[.[] | select(.event=="eval") | .is_best] | length==3 and .[0]==false and .[1]==true' \
    "$bundle/training_metrics.jsonl" >/dev/null
done
echo "PASS GLiNER2 QAT delayed selection and same-directory resume"
