#!/usr/bin/env bash
# Copyright 2026 Antfly, Inc.
# SPDX-License-Identifier: Apache-2.0
# Single GPU, original packed checkpoint, fast arithmetic. Allow ~25 GB disk.
set -euo pipefail
if [[ $# != 2 ]]; then
  echo "usage: $0 MODEL_DIR NEW_RESULT_DIR | --check RESULT_DIR" >&2
  exit 2
fi
work=$(realpath -m "$2")
if [[ $1 != --check ]]; then
  ink=${TRAIN_INKLING:-zig-out/bin/antfly-inference-inkling2-train-cuda}
  model=$(realpath "$1")
  fixture=$(cd "$(dirname "$0")/../testdata/finetune/inkling2" && pwd)
  [[ -x "$ink" && -f "$model/model-00001-of-00001.safetensors" ]] || exit 2
  mkdir "$work"
  cat "$fixture"/train-{21,128}.jsonl > "$work/ink.jsonl"
  cp "$fixture/eval.jsonl" "$work/ink-eval.jsonl"
  sha256sum "$ink" "$work"/ink*.jsonl > "$work/inputs.sha256"
  common=(--targets all --arithmetic fast --rank 4 --max-tokens 256
          --learning-rate 0.0003 --eval-dataset "$work/ink-eval.jsonl")
  jobs=()
  for mode in qat partial resumed ptq; do
    steps=3
    extra=(--qat-q8-0-start 1)
    case "$mode" in
      partial) steps=2 ;;
      resumed) extra+=(--resume-state "$work/ink-partial/training_state.safetensors") ;;
      ptq) extra=(--ptq-q8-0) ;;
    esac
    if [[ $mode != qat ]]; then jobs+=(--next); fi
    jobs+=("$work/ink.jsonl" "$work/ink-$mode" --steps "$steps" --save-state
           "${common[@]}" "${extra[@]}")
  done
  "$ink" "$model" "${jobs[@]}" > "$work/ink.log" 2>&1
  "$ink" merge-adapter "$model" "$work/ink-qat" "$work/ink-merged" > "$work/ink-merge.log" 2>&1
  # A fresh session with zero-initialized B measures the merged checkpoint.
  "$ink" "$work/ink-merged" "$work/ink.jsonl" "$work/ink-reload" --steps 1 \
    "${common[@]}" > "$work/ink-reload.log" 2>&1
fi
for file in adapter_model.safetensors training_state.safetensors qat/projections.gguf; do
  cmp "$work/ink-qat/$file" "$work/ink-resumed/$file"
done
jq -e -n --slurpfile q "$work/ink-qat/result.json" --slurpfile p "$work/ink-ptq/result.json" \
  --slurpfile part "$work/ink-partial/result.json" --slurpfile r "$work/ink-resumed/result.json" \
  --slurpfile merged "$work/ink-merged/merge-report.json" --slurpfile reload "$work/ink-reload/result.json" '
  all([$q[], $p[], $part[], $r[]][];
    .world_size == 1 and .targets == 97 and .adapter_reload_exact and
    all(.step_losses[]; isfinite)) and
  $q[0].steps == 3 and $q[0].qat_updates == 2 and $p[0].qat_updates == 0 and
  $r[0].resumed_steps == 2 and
  $q[0].step_losses == ($part[0].step_losses + $r[0].step_losses) and
  $q[0].step_losses[0] == $p[0].step_losses[0] and
  $q[0].step_losses[1] != $p[0].step_losses[1] and
  $merged[0].projections == 97 and $merged[0].frozen_bytes_equal and
  $q[0].train_nll_after == $reload[0].train_nll_before and
  $q[0].eval_nll_after == $reload[0].eval_nll_before' >/dev/null
python3 -B "$(dirname "$0")/verify_bf16_qat.py" "$work/ink-qat/qat/projections.gguf" \
  "$work/ink-merged/model-00001-of-00001.safetensors" --count 97
echo "Inkling 2 Mini Q8_0 control, continuation and reload passed"
