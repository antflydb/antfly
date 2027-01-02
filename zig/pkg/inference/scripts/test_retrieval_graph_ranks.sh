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

set -euo pipefail
if [[ $# != 4 ]]; then
    echo "usage: $0 baseline-bin candidate-bin retrieval-job.json NEW_RESULTS_DIR" >&2
    exit 2
fi
control=$(realpath "$1")
candidate=$(realpath "$2")
data=$(realpath "$3")
mkdir "$4"
root=$(realpath "$4")
here=$(cd "$(dirname "$0")" && pwd)
sha256sum "$control" "$candidate" "$data" > "$root/inputs.sha256"

# Two rows fit one encoder call. Rank one joins both reductions while idle.
# Three rows give one full and one short span at the same microbatch size.
for batch in 2 3; do
    for variant in control candidate; do
        bin=$control
        if [[ $variant == candidate ]]; then bin=$candidate; fi
        out=$root/$batch-$variant
        mkdir "$out"
        jq --arg dir "$out/export" --argjson batch "$batch" '
            .output_dir=$dir | .logical_batch_size=$batch | .microbatch_size=2 |
            .epochs=2 | .checkpoint_every_steps=2 | .max_negatives=0
        ' "$data" > "$out/job.json"
        # The launcher selects its job fingerprint schema by executable name.
        ln -s "$bin" "$out/train-embeddinggemma2"
        if ! bash "$here/test_cuda_ranks.sh" "$out/train-embeddinggemma2" "$out/job.json" --stop-after-steps 2 \
            > "$out/stdout" 2> "$out/stderr"; then
            tail -20 "$out/stderr" >&2
            exit 1
        fi
        jq -e '.optimizer_steps == 2' "$out/export/result.json" >/dev/null
        # Both ranks report each global step. The order can vary.
        grep '^{"event":"step"' "$out/stdout" | jq -es --argjson batch "$batch" '
            sort_by(.step) |
            if map(.step) != [0,0,1,1] or .[0].queries != $batch or .[0].candidates != $batch or
                any(.[]; .loss | type != "number" or (isfinite|not)) or
                .[0].loss != .[1].loss or .[2].loss != .[3].loss
            then error("expected two matching global losses per step and the requested initial batch")
            else map(.loss) end
        ' > "$out/losses.json"
    done
    cmp "$root/$batch-control/losses.json" "$root/$batch-candidate/losses.json"
    for file in state.json training.safetensors; do
        cmp "$root/$batch-control/export/checkpoint-00000002/$file" \
            "$root/$batch-candidate/export/checkpoint-00000002/$file"
    done
    echo "PASS retrieval global batch $batch, exact losses and state, simulated transport"
done
