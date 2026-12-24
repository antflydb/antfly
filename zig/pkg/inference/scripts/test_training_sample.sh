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

# Host-only checks for the qualification gates. No trainer or GPU needed.
set -euo pipefail
cd "$(dirname "$0")/.."
source scripts/training_sample.sh
mkdir -p .zig-cache
scratch=$(mktemp -d .zig-cache/training-sample.XXXXXXXX)
trap 'rm -rf -- "$scratch"' EXIT
export ANTFLY_PLAN_REQUIRE_IDLE=0

good='training_window updates=8 elapsed_ns=8000000 peak_bytes=42'
echo "$good" > "$scratch/log"
read_training_window "$scratch" check 8 |
    jq -e '.mean_seconds==0.001 and .peak_bytes==42 and .steps==8' >/dev/null
for bad in "" "training_window xxx" "$good"$'\n'"$good" "${good/8000000/0}" "${good/42/0}" "${good/updates=8/updates=9}"; do
    echo "$bad" > "$scratch/log"
    if read_training_window "$scratch" check 8 >/dev/null 2>&1; then
        echo "Accepted invalid sample '$bad'" >&2
        exit 1
    fi
done

baseline=$good
candidate=$good
run_job() {
    printf '%s\n' "$1" >> "$root/order"
    mkdir "$root/$1"
    echo "$2" > "$root/$1/log"
    read_training_window "$root/$1" "$1" 8
}

root=$scratch/same
mkdir "$root"
ANTFLY_TRAIN_BOTH_ORDERS=1 compare_training_orders window_mean >/dev/null
jq -e '.pass and .launches==8 and .metric=="window_mean"' "$root/comparison.json" >/dev/null
printf '%s\n' baseline1 candidate1 candidate2 baseline2 candidate3 baseline3 baseline4 candidate4 | cmp - "$root/order"

for candidate in "${good/8000000/8000001}" "${good/42/43}"; do
    root=$scratch/"$candidate"
    mkdir "$root"
    if ANTFLY_TRAIN_BOTH_ORDERS=0 compare_training_orders window_mean >/dev/null; then
        echo "Accepted a training regression" >&2
        exit 1
    fi
    jq -e '.pass==false and .launches==4' "$root/comparison.json" >/dev/null
done
# Reject invalid budgets before creating a run or invoking a trainer.
echo '{"examples":[{}]}' > "$scratch/job.json"
for steps in 0 30 33 040 10002 invalid; do
    status=0
    ANTFLY_HEAD_STEPS=$steps bash scripts/compare_frozen_heads.sh gemma4 \
        /bin/false /bin/false "$scratch/job.json" "$scratch/invalid" 2>/dev/null || status=$?
    [[ $status == 2 && ! -e $scratch/invalid ]]
done
echo "Training window parser and comparison checks passed"
