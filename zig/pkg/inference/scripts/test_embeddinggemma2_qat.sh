#!/usr/bin/env bash
# Copyright 2026 Antfly, Inc.
# SPDX-License-Identifier: Apache-2.0
# Exercise rank partitioning, a checkpoint at the warm-up boundary and exact resume.
set -euo pipefail
if [[ $# != 3 ]]; then
    echo "usage: $0 --loopback|--two-gpu SIX_PAIR_JOB.json NEW_DIR" >&2
    exit 2
fi
case $1 in
    --loopback) pair=(bash scripts/test_cuda_ranks.sh) ;;
    --two-gpu) pair=(zig-out/bin/cuda-train-launch --gpus 2 --timeout 600 --) ;;
    *) exit 2 ;;
esac
trainer=${TRAIN_EMBEDDING:-zig-out/bin/train-embeddinggemma2}
work=$(realpath -m "$3")
mkdir "$work"
for run in single dual resumed; do
    jq --arg dir "$work/$run" '.output_dir=$dir | .epochs=2 | .logical_batch_size=3 |
        .microbatch_size=1 | .checkpoint_every_steps=1 | .qat={format:"q8_0",start_step:1}' "$2" > "$work/$run.json"
    launch=()
    extra=()
    if [[ $run != single ]]; then launch=("${pair[@]}"); fi
    if [[ $run == resumed ]]; then extra=(--resume-from "$work/dual/checkpoint-00000001"); fi
    "${launch[@]}" "$trainer" "$work/$run.json" "${extra[@]}" > "$work/$run.log" 2>&1
    jq -e '.optimizer_steps==4 and .qat_updates==3 and .paused==false' "$work/$run/result.json" >/dev/null
done
for file in checkpoint-00000004/training.safetensors qat/projections.gguf; do
    cmp "$work/dual/$file" "$work/resumed/$file"
done
# Rank summation can round gradients differently. Check the actual loss trajectory.
for run in single dual; do
    workers=1
    if [[ $run == dual ]]; then workers=2; fi
    grep '^{"event":"step"' "$work/$run.log" | jq -s --argjson n "$workers" '
      group_by(.step) | map(if length!=$n then error("missing rank") else
      map(.loss) | unique | if length==1 then .[0] else error("rank divergence") end end)' > "$work/$run.losses"
done
jq -es 'all(.[]; length==4 and all(.[]; type=="number" and isfinite)) and
  ([transpose[] | (.[0]-.[1]) | fabs] | max <= 0.001)' "$work"/{single,dual}.losses >/dev/null
echo "PASS EmbeddingGemma2 QAT resume and one-versus-two-worker losses ($1)"
