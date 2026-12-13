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

# Run from any directory with Docker and the repository's pinned Zig on PATH.
# Usage: scripts/ci/lite-catalog-replay-loop.sh IMAGE@sha256:DIGEST [TRIALS]
# Set ANTFLY_LITE_TEST_SMALL_CUT_BUDGET=1 to exercise retained-cut refusal.
set -euo pipefail

if [[ $# -lt 1 || $# -gt 2 || ! $1 =~ @sha256:[a-f0-9]{64}$ ]]; then
    echo "usage: $0 IMAGE@sha256:DIGEST [TRIALS]" >&2
    exit 2
fi
trials=${2:-10}
if [[ ! $trials =~ ^[1-9][0-9]*$ ]]; then
    echo "TRIALS must be a positive integer" >&2
    exit 2
fi

cd "$(dirname "$0")/../../zig"
probe_dir=$(mktemp -d)
trap 'rm -f "$probe_dir/probe"; rmdir "$probe_dir"' EXIT
zig test pkg/antfly-embedded/tests/lite_catalog_replay_test.zig -lc -O ReleaseFast \
    -fstrip -target x86_64-linux-musl --test-no-exec -femit-bin="$probe_dir/probe"

for ((trial=1; trial<=trials; trial++)); do
    echo "Lite replay trial $trial/$trials"
    docker run --rm --platform linux/amd64 --network none --cpus=1 \
        --memory=2g --memory-swap=2g --workdir /tmp \
        -e ANTFLY_PROCESS_MEMORY_BUDGET_MB=1843 -e ANTFLY_LITE_TEST_BINARY=/antfly \
        -e ANTFLY_LITE_TEST_SMALL_CUT_BUDGET -v "$probe_dir/probe:/probe:ro" \
        --entrypoint /usr/bin/timeout "$1" -k 2 90 /probe
done
