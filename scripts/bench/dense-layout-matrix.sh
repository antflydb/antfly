#!/bin/sh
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

# Run from a disposable Linux cgroup. The runner receives its binary as $1.
set -eu
bench=${1:?pass the source-vector-checkpoint-bench binary}
export ANTFLY_BENCH_DENSE_COLD_READS=1 ANTFLY_BENCH_DENSE_COLD_CONCURRENT=1
cat /sys/fs/cgroup/io.max
work=$(mktemp -d)
scan=
cleanup() {
    if [ -n "$scan" ]; then kill "$scan" 2>/dev/null || true; wait "$scan" 2>/dev/null || true; fi
    rm -f "$work/replacement"
    rmdir "$work"
}
trap cleanup EXIT
dd if=/dev/zero of="$work/replacement" bs=1M count=32 conv=fsync 2>/dev/null
dd if="$work/replacement" iflag=direct of=/dev/null bs=128K count=1
for competing in off on; do
    if [ "$competing" = on ]; then
        (while dd if="$work/replacement" iflag=direct of=/dev/null bs=128K 2>/dev/null; do :; done) &
        scan=$!
    fi
    for width in broad sparse; do
        if [ "$width" = sparse ]; then
            export ANTFLY_BENCH_DENSE_REFERENCE_SPARSE=1
        else
            unset ANTFLY_BENCH_DENSE_REFERENCE_SPARSE
        fi
        for arm in member:separate member:compact posting:compact; do
            export ANTFLY_BENCH_DENSE_LOCALITY=${arm%:*} ANTFLY_BENCH_DENSE_REFERENCE_LAYOUT=${arm#*:}
            echo "TRIAL $competing $width $arm"
            "$bench" --suite-filter 'cold mapped exact candidate latency benchmark'
            if [ -n "$scan" ]; then kill -0 "$scan"; fi
        done
    done
done
