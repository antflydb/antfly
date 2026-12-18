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

# Run the synthetic Linux checkpoint fixture in four fresh anonymous volumes.
set -euo pipefail
if [[ $# != 4 || $1 != /* || ! -x $1 || $2 != /dev/* || ! $3 =~ ^[0-9]+:[0-9]+$ ]]; then
    echo "usage: $0 /absolute/path/to/checkpoint-layout-bench /dev/DEVICE MAJOR:MINOR NEW_OUTPUT_DIR" >&2
    exit 2
fi
fixture=$1
device=$2
number=$3
out=$4
# A remote daemon may have no access to the host filesystem. In that
# case stream the executable before entering the measured fixture.
input=(-v "$fixture:/fixture:ro")
source_file=/dev/null
case "${ANTFLY_BENCH_STREAM_BINARY:-0}" in
    0) ;;
    1) input=(-i -e STREAM_FIXTURE=1); source_file=$fixture ;;
    *) echo "ANTFLY_BENCH_STREAM_BINARY must be 0 or 1" >&2; exit 2 ;;
esac
packed=${ANTFLY_BENCH_PACKED_DIAGNOSTIC:-0}
[[ "$packed" == 0 || "$packed" == 1 ]] || exit 2
fine=${ANTFLY_BENCH_FINE_IDLE_POLL:-0}
case "$fine" in
    0|1) ;;
    *) echo "ANTFLY_BENCH_FINE_IDLE_POLL must be 0 or 1" >&2; exit 2 ;;
esac
mkdir -- "$out"
shasum -a 256 "$fixture" >"$out/sha256"
digest=$(cut -d ' ' -f 1 "$out/sha256")
# Separate device diagnostic. Exclude these synthetic staging measurements
# from the four search gates and never mix them into lifecycle reports.
discovery=${ANTFLY_BENCH_MEMBER_DISCOVERY:-0}
overflow=${ANTFLY_BENCH_OVERFLOW_STREAM:-0}
[[ "$overflow" == 0 || "$overflow" == 1 ]] || exit 2
[[ "$overflow" == 0 || "$discovery" == 0 ]] || exit 2
if [[ ${ANTFLY_BENCH_DIRECTORY_STREAM:-0} == 1 || $discovery == 1 || $overflow == 1 ]]; then
    [[ $packed == 0 ]] || exit 2
    for mixed in 0 1; do
        for turn in 0 1 2 3; do
            pair=0
            if [[ $turn == 1 || $turn == 2 ]]; then pair=1; fi
            log="$out/stream-$mixed-$turn.log"
            policy=(-e ANTFLY_EXPERIMENT_SCAN_EDGES=1 -e ANTFLY_EXPERIMENT_RESERVE_SCAN_EDGES=1
                    -e "ANTFLY_EXPERIMENT_PAIR_SCAN_EDGES=$pair")
            if [[ $overflow == 1 ]]; then
                log="$out/overflow-$mixed-$turn.log"
                policy=(-e ANTFLY_EXPERIMENT_SCAN_EDGES=1 -e ANTFLY_EXPERIMENT_RESERVE_SCAN_EDGES=1
                        -e ANTFLY_EXPERIMENT_PAIR_SCAN_EDGES=1 -e ANTFLY_BENCH_OVERFLOW_STREAM=1
                        -e "ANTFLY_EXPERIMENT_ELASTIC_SCAN_EDGES=$pair")
            fi
            if [[ $discovery == 1 ]]; then
                log="$out/discovery-$mixed-$turn.log"
                policy=(-e ANTFLY_BENCH_MEMBER_DISCOVERY=1 -e ANTFLY_BENCH_SMALL_STREAM=1
                        -e "ANTFLY_EXPERIMENT_DELTA_MEMBER_HINT=$pair")
                if [[ ${ANTFLY_BENCH_DISCOVERY_PAIRED:-0} == 1 ]]; then
                    policy+=(-e ANTFLY_EXPERIMENT_SCAN_EDGES=1 -e ANTFLY_EXPERIMENT_RESERVE_SCAN_EDGES=1
                             -e ANTFLY_EXPERIMENT_PAIR_SCAN_EDGES=1)
                fi
            fi
            # shellcheck disable=SC2016
            docker run --rm --network=none --cpus=4 --memory=8g --memory-swap=8g \
                --device-read-iops "$device:300" -v /work -w /work "${input[@]}" \
                -e "FIXTURE_SHA256=$digest" -e "ANTFLY_BENCH_DENSE_IO_DEVICE=$number" \
                -e ANTFLY_BENCH_DIRECTORY_STREAM=1 -e "ANTFLY_BENCH_MIXED_STREAM=$mixed" \
                "${policy[@]}" \
                "${ANTFLY_BENCH_ALPINE_IMAGE:-alpine:3.22}" sh -ec '
                    if [ "${STREAM_FIXTURE:-0}" = 1 ]; then
                        cat >/fixture
                        chmod 500 /fixture
                    fi
                    echo "$FIXTURE_SHA256  /fixture" | sha256sum -c - >/dev/null
                    grep -Eq "^${ANTFLY_BENCH_DENSE_IO_DEVICE} .*riops=300( |$)" /sys/fs/cgroup/io.max
                    dd if=/dev/zero of=init bs=4096 count=1 conv=fsync
                    exec /fixture --suite-filter "checkpoint patch window stages a mapped singleton stream"
                ' <"$source_file" >"$log" 2>&1 || { tail -10 "$log" >&2; exit 1; }
            grep -q '^1 passed;' "$log"
            grep '^checkpoint_device .*phase=stage ' "$log"
            grep '^checkpoint_stream ' "$log"
            if [[ $overflow == 1 ]]; then
                expected=false
                if [[ $pair == 1 ]]; then expected=true; fi
                grep "^checkpoint_stream_credit elastic=$expected " "$log"
            fi
            if [[ $discovery == 1 ]]; then
                expected=false
                if [[ $pair == 1 ]]; then expected=true; fi
                grep "^checkpoint_discovery capture=$expected " "$log"
            fi
        done
    done
    if [[ $overflow == 1 ]]; then
        python3 "$(dirname "$0")/hbc_stream.py" "$out" >"$out/summary.json"
    fi
    exit 0
fi
cat >"$out/profile.env" <<'EOF'
ANTFLY_BENCH_FOREGROUND_QUERY=1
ANTFLY_BENCH_SEARCH_LIFECYCLE=1
ANTFLY_BENCH_ROW_BASE=1
ANTFLY_BENCH_DB_POLICY=1
ANTFLY_BENCH_BATCH_RERANK=1
ANTFLY_BENCH_REQUIRE_POOLED_P95=1
ANTFLY_BENCH_DISTANCE_RERANK=1
ANTFLY_EXPERIMENT_TRIM_ROW_WAL=1
ANTFLY_EXPERIMENT_PACK_ROW_WAL=1
ANTFLY_EXPERIMENT_INGEST_ROW_REPACK=1
ANTFLY_EXPERIMENT_BATCH_ROW_REPACK=1
ANTFLY_EXPERIMENT_DEFER_AGE_REPACK=1
ANTFLY_EXPERIMENT_DELTA_METADATA_RANGES=1
ANTFLY_EXPERIMENT_ADAPTIVE_ROW_IDLE=1
ANTFLY_CHECKPOINT_PREFIX=4096
EOF
if [[ $packed == 1 ]]; then
    # Keep the small cold-payload diagnostic out of release qualification.
    # Payload probes can consume the idle grace period on a capped disk.
    fine=1
    case "${ANTFLY_BENCH_PAYLOAD_ADVICE:-0}" in
        0) ;;
        1) echo ANTFLY_BENCH_PAYLOAD_ADVICE=1 >>"$out/profile.env" ;;
        *) echo "ANTFLY_BENCH_PAYLOAD_ADVICE must be 0 or 1" >&2; exit 2 ;;
    esac
    cat >>"$out/profile.env" <<'EOF'
ANTFLY_BENCH_SMP_ALLOCATOR=1
ANTFLY_BENCH_COLD_PAYLOAD=1
ANTFLY_BENCH_SYNTHETIC_ROWS=6144
ANTFLY_BENCH_SYNTHETIC_DIMS=128
EOF
else
    cat >>"$out/profile.env" <<'EOF'
ANTFLY_EXPERIMENT_SCAN_EDGES=1
ANTFLY_EXPERIMENT_REPACK_CACHE=1
ANTFLY_EXPERIMENT_DIRECTORY_CACHE=1
ANTFLY_EXPERIMENT_COUNT_RERANK_BOUNDS=1
ANTFLY_EXPERIMENT_SKIP_STABLE_OVERFLOW=1
ANTFLY_EXPERIMENT_COMPACT_RERANK_SORT=1
ANTFLY_EXPERIMENT_INHERIT_DELTA_SCANS=1
ANTFLY_EXPERIMENT_CACHE_WAL_NODES=1
ANTFLY_BENCH_SYNTHETIC_ROWS=22528
ANTFLY_BENCH_WINDOWS=9
ANTFLY_BENCH_RESTART_PATH=fixture
EOF
fi
for option in ANTFLY_EXPERIMENT_REFINE_MASK ANTFLY_BENCH_MASK_PAIRS; do
    case "${!option:-0}" in
        0) ;;
        1) [[ $packed == 0 ]] || exit 2; echo "$option=1" >>"$out/profile.env" ;;
        *) echo "$option must be 0 or 1" >&2; exit 2 ;;
    esac
done
if [[ $fine == 1 ]]; then
    echo "Diagnostic 50 ms polling only. No qualification verdict." >&2
    echo ANTFLY_BENCH_FINE_IDLE_POLL=1 >>"$out/profile.env"
fi
failed=0
arms=(10 11 00 01)
if [[ $packed == 1 ]]; then arms=(00 01); fi
for arm in "${arms[@]}"; do
    log=$out/$arm.log
    echo "Running sustained=${arm:0:1} rows_first=${arm:1:1}" >&2
    # A failed latency gate still produces a valid receipt. Collect all
    # orders, but never treat a failed container as a successful trial.
    # The container expands its own device variable.
    # shellcheck disable=SC2016
    docker run --rm --network=none --cpus=4 --memory=8g --memory-swap=8g \
        --device-read-iops "$device:300" -v /work -w /work "${input[@]}" \
        -e "FIXTURE_SHA256=$digest" --env-file "$out/profile.env" -e "ANTFLY_BENCH_DENSE_IO_DEVICE=$number" \
        -e "ANTFLY_BENCH_ROWS_FIRST=${arm:1:1}" -e "ANTFLY_BENCH_SUSTAINED_DRAIN=${arm:0:1}" \
        "${ANTFLY_BENCH_ALPINE_IMAGE:-alpine:3.22}" sh -ec '
            if [ "${STREAM_FIXTURE:-0}" = 1 ]; then
                cat >/fixture
                chmod 500 /fixture
            fi
            echo "$FIXTURE_SHA256  /fixture" | sha256sum -c - >/dev/null
            grep -Eq "^${ANTFLY_BENCH_DENSE_IO_DEVICE} .*riops=300( |$)" /sys/fs/cgroup/io.max
            exec /fixture --suite-filter "segmented HBC compares checkpoint layouts"
        ' <"$source_file" >"$log" 2>&1 || {
            grep -q '^checkpoint_gate .*ordered=true' "$log" || { tail -10 "$log" >&2; exit 1; }
            failed=1
        }
    if [[ $fine == 1 ]]; then
        grep -qx 'checkpoint_idle_poll ms=50' "$log" || { echo "Missing diagnostic marker" >&2; exit 1; }
        python3 "$(dirname "$0")/hbc_lifecycle.py" "$log" >"$out/$arm.diagnostic.json" || {
            [[ -s "$out/$arm.diagnostic.json" ]] || exit 1
            failed=1
        }
        if [[ $packed == 1 ]]; then
            python3 - "$out/$arm.diagnostic.json" <<'PYREPORT' || failed=1
import json
import sys
with open(sys.argv[1]) as stream:
    report = json.load(stream)
for name in ("defaults", "rows"):
    arm = report[name]
    if not arm["thread_charges"]:
        raise SystemExit("Missing thread accounting")
    print(name, "apply rows/s", round(arm["apply_rows_s"]),
          "through drain", round(arm["apply_and_drain_rows_s"]),
          "reopened p95 ms", round(arm["search_p95_ms"]["interleaved"], 3))
if not report["drain_throughput_ok"]:
    raise SystemExit("Throughput regression including consolidation")
PYREPORT
        fi
    fi
done
if [[ $fine == 1 ]]; then exit "$failed"; fi
python3 "$(dirname "$0")/hbc_lifecycle.py" --require-foreground "$out/10.log" \
    --opposite-order "$out/11.log" --other-load "$out/00.log" "$out/01.log" >"$out/report.json"
exit "${failed:-0}"
