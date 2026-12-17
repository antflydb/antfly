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

# Keep quality separate from timed receipts. Run both from the same commit.
set -euo pipefail
cd "$(git rev-parse --show-toplevel)"
out=${1:?expected fresh results directory}
rows=${2:-4096}
rev=$(git rev-parse --verify "${3:-HEAD}^{commit}")
refine=${ANTFLY_EXPERIMENT_SPLIT_REFINE_PERCENT:-0}
[[ "$refine" =~ ^(0|[1-9][0-9]?|100)$ ]] || exit 2
mkdir "$out"
printf 'control_refine_percent=0\ncandidate_refine_percent=%s\n' "$refine" >"$out/settings"
for arm in 0 1; do
  log="$out/$arm.log"
  ANTFLY_HBC_SPLIT_REUSE=1 ANTFLY_EXPERIMENT_IMMEDIATE_SPLIT_REUSE=$arm \
    ANTFLY_EXPERIMENT_SPLIT_REFINE_PERCENT=$((arm * refine)) \
    ANTFLY_BENCH_HBC_LIFECYCLE=1 scripts/bench/run_hbc_quick.sh \
    "$rev" "$rows" mixed bypass mapped >"$log" 2>&1 || {
      tail -20 "$log" >&2
      exit 1
    }
  echo "life_complete immediate=$arm" >>"$log"
done
(cd "$out" && shasum -a 256 settings 0.log 1.log >SHA256SUMS)
python3 scripts/bench/check_hbc_split.py --lifecycle "$rows" "$out/0.log" "$out/1.log"
