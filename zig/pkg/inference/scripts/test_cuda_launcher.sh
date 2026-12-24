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

# Exercise the actual Linux supervisor and NCCL bootstrap with lightweight
# worker stand-ins. No GPU is touched by these workers.
set -euo pipefail
package=$(cd "$(dirname "$0")/.." && pwd)
launcher=$package/zig-out/bin/cuda-train-launch
mkdir -p "$package/.zig-cache"
work=$(mktemp -d "$package/.zig-cache/test-launch.XXXXXXXX")
trap 'rm -rf -- "$work"' EXIT
worker=$work/cuda-collective-smoke
cat > "$worker" <<'WORKER'
#!/bin/bash
set -eu
[[ ${#ANTFLY_NCCL_ID} = 256 ]]
printf '%s %s %s %s\n' "$WORLD_SIZE" "$LOCAL_WORLD_SIZE" "$LOCAL_RANK" "$CUDA_VISIBLE_DEVICES" > "$1/rank-$RANK"
echo "$$" > "$1/pid-$RANK"
case "$2" in
    fail) if (( RANK == 1 )); then /bin/sleep 0.4; exit 37; fi; exec /bin/sleep 120 ;;
    wait) exec /bin/sleep 120 ;;
    uneven) if (( RANK == 0 )); then /bin/sleep 2; fi ;;
esac
WORKER
chmod 700 "$worker"

check_reaped() {
    for file in "$1"/pid-*; do
        if kill -0 "$(<"$file")" 2>/dev/null; then echo "orphaned worker in $file" >&2; exit 1; fi
    done
}

# Two local workers and two nodes, using different local masks on each host.
port=${ANTFLY_TEST_PORT:-$((24000 + RANDOM))}
run_nodes() {
    local mode=$1 peer=$1
    local output=$work/$mode
    mkdir "$output"
    local args=(--nodes 2 --master-addr 127.0.0.1 --master-port "$port" --job-id "${work##*/}" --gpus 2 --startup-timeout 8 --timeout 10)
    if [[ $mode == mismatch ]]; then peer=changed; fi
    CUDA_VISIBLE_DEVICES=GPU-a,GPU-b "$launcher" "${args[@]}" --node-rank 1 -- "$worker" "$output" "$peer" > "$output/peer.log" 2>&1 &
    local remote=$!
    local a=0 b=0
    CUDA_VISIBLE_DEVICES=5,3 "$launcher" "${args[@]}" --node-rank 0 -- "$worker" "$output" "$mode" > "$output/leader.log" 2>&1 || a=$?
    wait "$remote" || b=$?
    if [[ $mode == uneven ]]; then
        if (( a || b )); then cat "$output/"*.log; exit 1; fi
        [[ $(<"$output/rank-0") == "4 2 0 5" && $(<"$output/rank-1") == "4 2 1 3" ]]
        [[ $(<"$output/rank-2") == "4 2 0 GPU-a" && $(<"$output/rank-3") == "4 2 1 GPU-b" ]]
        check_reaped "$output"
    else
        (( a && b ))
        if [[ $mode == mismatch ]]; then
            grep -q TrainingJobMismatch "$output/leader.log"
            ! compgen -G "$output/rank-*" > /dev/null || exit 1
        else
            grep -q 'exit 37' "$output/leader.log"
            grep -q TrainingPeerLost "$output/peer.log"
            check_reaped "$output"
        fi
    fi
    echo "PASS multi-node $mode"
}
run_nodes uneven
run_nodes mismatch
run_nodes fail
mkdir "$work/timeout"
if "$launcher" --timeout 1 -- "$worker" "$work/timeout" wait > "$work/timeout.log" 2>&1; then exit 1; fi
grep -q TrainingTimeout "$work/timeout.log"
check_reaped "$work/timeout"
echo 'PASS timeout and worker cleanup'

if "$launcher" --nodes 2 --node-rank 0 --master-addr 127.0.0.1 --master-port "$port" \
    --job-id missing-node --startup-timeout 1 -- "$worker" "$work" wait > "$work/startup.log" 2>&1; then exit 1; fi
grep -q TrainingTimeout "$work/startup.log"
[[ ! -e "$work/rank-0" ]]
echo 'PASS missing peer timeout before launch'

mkdir "$work/interrupted"
"$launcher" --timeout 10 -- "$worker" "$work/interrupted" wait > "$work/interrupted.log" 2>&1 &
supervisor=$!
for ((i=0;i<100;i++)); do
    if [[ -s $work/interrupted/pid-0 ]]; then break; fi
    sleep 0.05
done
kill -TERM "$supervisor"
if wait "$supervisor"; then exit 1; fi
grep -q TrainingInterrupted "$work/interrupted.log"
check_reaped "$work/interrupted"
echo 'PASS signal forwarding and worker cleanup'

"$launcher" --nodes 2 --node-rank 0 --master-addr 127.0.0.1 --master-port "$port" \
    --job-id interrupted-startup --startup-timeout 10 -- "$worker" "$work" wait > "$work/interrupted-startup.log" 2>&1 &
supervisor=$!
sleep 0.5
kill -TERM "$supervisor"
if wait "$supervisor"; then exit 1; fi
grep -q TrainingInterrupted "$work/interrupted-startup.log"
[[ ! -e "$work/rank-0" ]]
echo 'PASS cancellation while waiting for peers'
