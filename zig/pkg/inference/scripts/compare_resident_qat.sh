#!/usr/bin/env bash
# Copyright 2026 Antfly, Inc.
# SPDX-License-Identifier: Apache-2.0
# Compare native synchronized update windows. Keep checkpoint IO and scoring
# outside these windows. The first two updates warm up both input lengths.
set -euo pipefail
if [[ $# != 3 ]]; then
  echo "usage: $0 inkling MODEL NEW_DIR | embedding SIX_PAIR_JOB.json NEW_DIR" >&2
  exit 2
fi
work=$(realpath -m "$3")
mkdir "$work"
runs=(ordinary-1 ptq-1 qat-1 qat-2 ptq-2 ordinary-2)
case "$1" in
  inkling)
    trainer=${TRAIN_INKLING:-zig-out/bin/antfly-inference-inkling2-train-cuda}
    cat testdata/finetune/inkling2/train-{21,128}.jsonl > "$work/train.jsonl"
    jobs=()
    for run in "${runs[@]}"; do
      if (( ${#jobs[@]} )); then jobs+=(--next); fi
      jobs+=("$work/train.jsonl" "$work/$run" --steps 12 --targets all --arithmetic fast
             --rank 4 --max-tokens 256 --learning-rate 0.0003)
      case $run in
        qat-*) jobs+=(--qat-q8-0-start 0) ;;
        ptq-*) jobs+=(--ptq-q8-0) ;;
      esac
    done
    "$trainer" "$2" "${jobs[@]}" > "$work/train.log" 2>&1
    for run in "${runs[@]}"; do
      jq -e '.adapter_reload_exact' "$work/$run/result.json" >/dev/null
      jq '.step_losses' "$work/$run/result.json" > "$work/$run.losses"
      jq '[.step_seconds[] * 1000]' "$work/$run/result.json" > "$work/$run.ms"
    done
    ;;
  embedding)
    trainer=${TRAIN_EMBEDDING:-zig-out/bin/train-embeddinggemma2}
    for run in "${runs[@]}"; do
      jq --arg dir "$work/$run" --arg mode "${run%-*}" '
        .output_dir=$dir | .epochs=6 | .checkpoint_every_steps=12 |
        if $mode=="ordinary" then del(.qat) else .qat={format:"q8_0", mode:$mode, start_step:0} end
      ' "$2" > "$work/$run.json"
      "$trainer" "$work/$run.json" > "$work/$run.log" 2>&1
      grep '^{"event":"step"' "$work/$run.log" | jq -s 'map(.loss)' > "$work/$run.losses"
      grep '^{"event":"step"' "$work/$run.log" | jq -s 'map(.step_ms)' > "$work/$run.ms"
    done
    ;;
  *) exit 2 ;;
esac
sha256sum "$trainer" > "$work/trainer.sha256"
for run in "${runs[@]}"; do
  jq -e --arg run "$run" '(.qat_updates // 0) == (if ($run|startswith("qat-")) then 12 else 0 end)' \
    "$work/$run/result.json" >/dev/null
  jq -e 'length==12 and all(.[]; type=="number" and isfinite)' "$work/$run.losses" >/dev/null
  jq -e 'length==12 and all(.[]; type=="number" and isfinite and .>0)' "$work/$run.ms" >/dev/null
done
for repeat in 1 2; do
  cmp "$work/ordinary-$repeat.losses" "$work/ptq-$repeat.losses"
  if cmp -s "$work/ordinary-$repeat.losses" "$work/qat-$repeat.losses"; then
    echo "QAT did not change the training trajectory" >&2
    exit 1
  fi
done
jq -s '
  def mean: add / length;
  def pooled($a;$b): (.[ $a ][2:] + .[ $b ][2:]) | mean;
  {ordinary:pooled(0;5), ptq:pooled(1;4), qat:pooled(2;3), launch_means:map(.[2:]|mean)} |
  . + {qat_over_ordinary:(.qat/.ordinary), qat_over_ptq:(.qat/.ptq), unit:"ms per update"}
' "$work"/{ordinary-1,ptq-1,qat-1,qat-2,ptq-2,ordinary-2}.ms | tee "$work/timing.json"
