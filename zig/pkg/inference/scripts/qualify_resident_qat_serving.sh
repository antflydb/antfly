#!/usr/bin/env bash
# Copyright 2026 Antfly, Inc.
# SPDX-License-Identifier: Apache-2.0
# Run in zig/pkg/inference after native training and merge. The interpreter
# only reconstructs the independent weight oracle. CUDA executes both models.
set -euo pipefail
if [[ $# != 5 ]]; then
  echo "usage: $0 inkling|embedding BASE TRAIN_OUTPUT MERGED NEW_WORK_DIR" >&2
  exit 2
fi
case "$1" in
  inkling) test -x zig-out/bin/antfly-inference-inkling2-cuda; shard=model-00001-of-00001.safetensors; count=97 ;;
  embedding) test -x zig-out/bin/antfly-embeddinggemma2-bench; shard=model.safetensors; count=169 ;;
  *) exit 2 ;;
esac
work=$(realpath -m "$5")
mkdir "$work"
"${PYTHON:-python3}" scripts/verify_bf16_qat.py "$3/qat/projections.gguf" "$4/$shard" \
  --count "$count" --base "$2" --reference "$work/reference"
case "$1" in
  inkling)
    prompt='<|end_message|><|message_user|><|content_text|>What color is snow?<|end_message|><|message_system|><|content_text|>Thinking effort level: 0<|end_message|><|message_model|><|content_text|>'
    for variant in merged reference; do
      model=$4
      if [[ $variant == reference ]]; then model=$work/reference; fi
      zig-out/bin/antfly-inference-inkling2-cuda "$model" "$prompt" 16 --trace-tokens --ignore-eos \
        > "$work/$variant.txt" 2> "$work/$variant.log"
      grep '^token_ids=' "$work/$variant.log" > "$work/$variant.ids"
      grep -q 'generated_tokens=16 ' "$work/$variant.log"
    done
    cmp "$work/merged.txt" "$work/reference.txt"
    cmp "$work/merged.ids" "$work/reference.ids"
    ;;
  embedding)
    # Use the same token IDs as the six training pairs, without the trainer.
    jq -s '{cases:[to_entries[] | {name:("query-" + (.key|tostring)),token_ids:.value.query_ids},
       {name:("doc-" + (.key|tostring)),token_ids:.value.positive.input_ids}]}' \
       "${PREPARED:?set PREPARED to the six-pair fixture directory}"/data-*.jsonl > "$work/suite.json"
    for variant in merged reference; do
      model=$4
      if [[ $variant == reference ]]; then model=$work/reference; fi
      zig-out/bin/antfly-embeddinggemma2-bench --model "$model" --backend cuda --suite "$work/suite.json" \
        --warmups 1 --iterations 1 --output "$work/$variant.json" > "$work/$variant.log" 2>&1
      jq -e '.backend=="cuda" and .call_includes_public_session and (.cases|length)==12 and
        all(.cases[]; (.vector|length)==768 and all(.vector[]; type=="number" and isfinite)
        and any(.vector[]; .!=0))' "$work/$variant.json" >/dev/null
      jq -c '.cases[]|[.name,.vector]' "$work/$variant.json" > "$work/$variant.vectors"
    done
    cmp "$work/merged.vectors" "$work/reference.vectors"
    ;;
esac
echo "$1 native serving outputs matched the independent GGUF reconstruction"
