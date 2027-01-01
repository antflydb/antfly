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

# Two native launchers using loopback, with one GPU shared for testing.
set -euo pipefail
package=$(cd "$(dirname "$0")/.." && pwd)
cuda=${CUDA_HOME:-/usr/local/cuda}
launcher=$package/zig-out/bin/cuda-train-launch
mkdir -p "$package/.zig-cache"
work=$(mktemp -d "$package/.zig-cache/test-ranks.XXXXXXXX")
pids=()
cleanup() {
    for pid in "${pids[@]}"; do kill -TERM "$pid" 2>/dev/null || true; done
    wait || true
    rm -rf -- "$work"
}
trap cleanup EXIT
trap 'exit 1' INT TERM HUP
cc -O2 -fPIC -shared "$package/scripts/test_collectives.c" \
    -I"$cuda/include" -L"$cuda/lib64" -Wl,-rpath,"$cuda/lib64" -lcudart \
    -o "$work/libnccl.so.2"
export LD_LIBRARY_PATH="$work${LD_LIBRARY_PATH:+:$LD_LIBRARY_PATH}"
export ANTFLY_TEST_SOCKET="$(realpath --relative-to="$PWD" "$work")/collectives"
if (( $# == 0 )); then set -- "$package/zig-out/bin/cuda-collective-smoke"; fi
if [[ ${1##*/} == antfly-inference-qwen4-train-cuda ]]; then
    # A single GB10 may not fit two 35B decoders. Wait until rank zero
    # releases its decoder and enters ncclCommInitRank before loading rank one.
    export ANTFLY_TEST_TRAINER=$1
    gate=$work/${1##*/}
    cat > "$gate" <<'GATE'
#!/bin/bash
set -eu
if [[ $RANK == 1 ]]; then
    while [[ ! -S $ANTFLY_TEST_SOCKET ]]; do /bin/sleep 0.1; done
fi
exec "$ANTFLY_TEST_TRAINER" "$@"
GATE
    chmod 700 "$gate"
    shift
    set -- "$gate" "$@"
fi
# A private test library is the only simulated part of the two-host launch.
# Neither native process needs a Python interpreter or shell on PATH.
port=${ANTFLY_TEST_PORT:-$((24000 + RANDOM))}
for node in 0 1; do
    PATH=/no-interpreters "$launcher" --gpus 1 --nodes 2 --node-rank "$node" \
        --master-addr 127.0.0.1 --master-port "$port" --job-id "${work##*/}" \
        --timeout "${ANTFLY_TEST_TIMEOUT:-1200}" -- "$@" &
    pids+=("$!")
done
status=0
for pid in "${pids[@]}"; do wait "$pid" || status=1; done
pids=()
if (( status )); then exit 1; fi
echo "PASS two native launchers, one GPU, simulated transport"
