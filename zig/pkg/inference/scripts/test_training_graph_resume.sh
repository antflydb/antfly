#!/usr/bin/env bash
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

# Cross-version qualification on one device. Exercise a real old checkpoint,
# then compare the new trainer's continuation to an uninterrupted old run.
set -euo pipefail
if [[ $# != 5 ]]; then
    echo "usage: $0 embeddinggemma2|inkling2|inkling2-reference baseline candidate job.json|train.jsonl NEW_RESULTS_DIR" >&2
    exit 2
fi
model=$1
old=$(realpath "$2")
new=$(realpath "$3")
data=$(realpath "$4")
mkdir "$5"
root=$(realpath "$5")
sha256sum "$old" "$new" "$data" > "$root/inputs.sha256"
case "$model" in
    embeddinggemma2) ;;
    inkling2|inkling2-reference) : "${ANTFLY_INKLING2_MODEL_DIR:?set the Inkling 2 Mini model directory}" ;;
    *) exit 2 ;;
esac

run() {
    local bin=$1 out="$root/$2" steps=$3 restored=$4
    local -a resume=()
    mkdir "$out"
    if [[ $model == embeddinggemma2 ]]; then
        jq --arg out "$out/export" '.output_dir = $out | .checkpoint_every_steps = 4' "$data" > "$out/job.json"
        if (( restored )); then resume=(--resume-from "$root/partial/export/checkpoint-00000002"); fi
        "$bin" "$out/job.json" --stop-after-steps "$((steps - restored))" "${resume[@]}" > "$out/log" 2>&1
        jq -e --argjson n "$steps" '.optimizer_steps == $n' "$out/export/result.json" >/dev/null
        grep '^{"event":"step"' "$out/log" | jq -s 'map(.loss)' > "$out/losses.json"
    else
        local arithmetic=fast
        if [[ $model == inkling2-reference ]]; then arithmetic=reference; fi
        if (( restored )); then resume=(--resume-state "$root/partial/export/training_state.safetensors"); fi
        "$bin" "$ANTFLY_INKLING2_MODEL_DIR" "$data" "$out/export" --targets all --arithmetic "$arithmetic" \
            --rank 8 --seed 7 --steps "$steps" --save-state --accumulation-steps 2 --max-grad-norm 0.2 \
            "${resume[@]}" > "$out/log" 2>&1
        jq -e --argjson restored "$restored" --argjson steps "$steps" \
            '.adapter_reload_exact == true and .resumed_steps == $restored and .steps == $steps' "$out/export/result.json" >/dev/null
        jq .step_losses "$out/export/result.json" > "$out/losses.json"
    fi
    jq -e --argjson count "$((steps - restored))" \
        'length == $count and all(.[]; type == "number" and isfinite)' "$out/losses.json" >/dev/null
}

run "$old" full 4 0
run "$old" partial 2 0
run "$new" resumed 4 2
jq -s 'add' "$root/partial/losses.json" "$root/resumed/losses.json" > "$root/combined.json"
cmp "$root/full/losses.json" "$root/combined.json"
if [[ $model == embeddinggemma2 ]]; then
    files=(checkpoint-00000004/training.safetensors checkpoint-00000004/state.json)
    # Restore stages extra device tensors. Compare identical restore phases.
    run "$old" old-resume 4 2
    cmp "$root/old-resume/losses.json" "$root/resumed/losses.json"
    jq -s '{old: .[0].tracked_peak_device_bytes, new: .[1].tracked_peak_device_bytes}' \
        "$root/old-resume/export/result.json" "$root/resumed/export/result.json" > "$root/restore-peak.json"
    jq -e '.new > 0 and .new <= .old' "$root/restore-peak.json" >/dev/null
else
    files=(adapter_model.safetensors training_state.safetensors)
fi
for file in "${files[@]}"; do
    cmp "$root/full/export/$file" "$root/resumed/export/$file"
    sha256sum "$root/full/export/$file" "$root/resumed/export/$file" >> "$root/checksums"
done
echo "PASS $model cross-version resume and exact optimizer state"
