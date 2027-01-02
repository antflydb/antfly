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

# Compare topology deferral with two mutually exclusive scan readers.
# Each invocation builds the same four-bit chain in an anonymous volume.
binary=${1:?checkpoint-layout-bench Linux binary}
device=${2:?Docker volume device}
number=${3:?cgroup major:minor}
out=${4:?new output directory}
[[ -f "$binary" && "$number" =~ ^[0-9]+:[0-9]+$ ]] || exit 2
mkdir "$out"
digest=$(shasum -a 256 "$binary" | awk '{print $1}')
printf '%s\n' "$digest" >"$out/binary.sha256"
dims=${ANTFLY_BENCH_SYNTHETIC_DIMS:-384}
[[ "$dims" == 128 || "$dims" == 384 || "$dims" == 1536 ]] || exit 2
echo "$dims" >"$out/dims.txt"
extra=${ANTFLY_BENCH_FLATTEN_STAGES:-0}
[[ "$extra" == 0 || "$extra" == 1 ]] || exit 2
arms=(1-window 1-defer 1-plan 1-shipping 2-shipping 2-plan 2-defer 2-window)
if [[ "$extra" == 1 ]]; then
    arms=(1-combined 1-defer 1-plan 1-shipping 2-shipping 2-plan 2-defer 2-combined)
    echo stages >"$out/profile"
fi
refault=${ANTFLY_BENCH_REFAULT_SCANS:-0}
[[ "$refault" == 0 || "$refault" == 1 ]] || exit 2
centroids=${ANTFLY_BENCH_REFAULT_CENTROIDS:-0}
[[ "$centroids" == 0 || "$centroids" == 1 ]] || exit 2
nodes=${ANTFLY_BENCH_NODE_PREFIX:-0}
members=${ANTFLY_BENCH_FLATTEN_MEMBERS:-0}
[[ "$members" == 0 || "$members" == 1 ]] || exit 2
if [[ "$members" == 1 ]]; then
    [[ "$nodes" == 0 ]] || exit 2
    nodes=1
fi
[[ "$nodes" == 0 || "$nodes" == 1 ]] || exit 2
if [[ "$nodes" == 1 ]]; then
    [[ "$centroids" == 0 ]] || exit 2
    centroids=1
fi
topology=${ANTFLY_BENCH_REFAULT_TOPOLOGY:-0}
[[ "$topology" == 0 || "$topology" == 1 ]] || exit 2
if [[ "$topology" == 1 ]]; then
    [[ "$centroids" == 0 && "$refault" == 0 ]] || exit 2
    refault=1
fi
if [[ "$centroids" == 1 ]]; then
    [[ "$refault" == 0 ]] || exit 2
    refault=1
fi
if [[ "$refault" == 1 ]]; then
    [[ "$extra" == 0 ]] || exit 2
    if [[ "$members" == 1 ]]; then
        echo members >"$out/profile"
    elif [[ "$nodes" == 1 ]]; then
        echo nodes >"$out/profile"
    elif [[ "$centroids" == 1 ]]; then
        echo centroids >"$out/profile"
    elif [[ "$topology" == 1 ]]; then
        echo topology >"$out/profile"
    else
        echo refault >"$out/profile"
    fi
    arms=(1-retained 1-retainedinputs 1-evicted 1-evictedinputs 2-evictedinputs 2-evicted 2-retainedinputs 2-retained)
fi
prefix=3840
private=${ANTFLY_BENCH_PRIVATE_PREFIX:-}
if [[ -n "$private" ]]; then
    [[ "$refault" == 0 && "$extra" == 0 ]] || exit 2
    [[ "$private" == 3840 || "$private" == 3968 || "$private" == 4092 ]] || exit 2
    prefix=$private
    echo private >"$out/profile"
    echo "$prefix" >"$out/prefix"
    arms=(1-scalar 1-batched 2-batched 2-scalar)
fi
mixed=${ANTFLY_BENCH_MIXED_PREFIX:-}
if [[ -n "$mixed" ]]; then
    [[ -z "$private" && "$refault" == 0 && "$extra" == 0 ]] || exit 2
    [[ "$mixed" == 3840 || "$mixed" == 3968 || "$mixed" == 4064 || "$mixed" == 4092 ]] || exit 2
    prefix=$mixed
    echo mixed >"$out/profile"
    echo "$prefix" >"$out/prefix"
    arms=(1-separate 1-mixed 2-mixed 2-separate)
fi
overlay_test=${ANTFLY_BENCH_FLATTEN_OVERLAY:-0}
[[ "$overlay_test" == 0 || "$overlay_test" == 1 ]] || exit 2
if [[ "$overlay_test" == 1 ]]; then
    [[ ! -f "$out/profile" ]] || exit 2
    echo overlay >"$out/profile"
    arms=(1-shipping 1-overlay 1-combined 1-all 2-all 2-combined 2-overlay 2-shipping)
fi
for spec in "${arms[@]}"; do
    log="$out/$spec.log"
    arm=${spec#*-}
    deferred=1
    plan=0
    window=0
    mix=0
    combined=0
    evict=0
    inputs=0
    batch=0
    hash=$refault
    overlay=0
    if [[ "$overlay_test" == 1 ]]; then hash=1; fi
    case "$arm" in
        overlay) deferred=0; overlay=1 ;;
        all) plan=1; combined=1; overlay=1 ;;
        separate|mixed)
            window=1
            combined=1
            hash=1
            if [[ "$arm" == mixed ]]; then mix=1; fi
            ;;
        scalar|batched)
            combined=1
            plan=1
            inputs=1
            hash=1
            if [[ "$arm" == batched ]]; then batch=1; fi
            ;;
        retained|retainedinputs|evicted|evictedinputs)
            plan=1
            combined=1
            if [[ "$arm" == evicted* ]]; then evict=1; fi
            if [[ "$arm" == *inputs ]]; then inputs=1; fi
            ;;
        shipping) deferred=0 ;;
        plan) plan=1 ;;
        window) window=1 ;;
        combined) plan=1; combined=1 ;;
    esac
    topology_inputs=0
    topology_evict=0
    if [[ "$topology" == 1 ]]; then
        topology_inputs=$inputs
        topology_evict=$evict
        inputs=1
        evict=0
    fi
    node_prefix=0
    compact=0
    centroid_plan=0
    centroid_evict=0
    if [[ "$centroids" == 1 ]]; then
        centroid_plan=$inputs
        if [[ "$nodes" == 1 ]]; then
            node_prefix=$inputs
            if [[ "$members" == 1 ]]; then
                compact=$inputs
                node_prefix=1
            fi
            centroid_plan=1
        fi
        centroid_evict=$evict
        inputs=1
        if [[ "$members" == 1 ]]; then
            centroid_evict=0
        else
            evict=0
        fi
    fi
    docker run --rm -i --network=none --cpus=4 --memory=8g --memory-swap=8g \
        -e ANTFLY_EXPERIMENT_DENSE_LINUX_DEFAULTS=0 \
        --device-read-iops "$device:300" -v /work -w /work \
        -e "FIXTURE_SHA256=$digest" -e "ANTFLY_BENCH_DENSE_IO_DEVICE=$number" \
        -e ANTFLY_BENCH_RESTART_PATH=fixture -e ANTFLY_BENCH_FLATTEN_CHAIN=1 \
        -e ANTFLY_BENCH_COLD_FLATTEN=1 -e ANTFLY_BENCH_SYNTHETIC_ROWS=4096 \
        -e "ANTFLY_CHECKPOINT_PREFIX=$prefix" -e "ANTFLY_BENCH_SYNTHETIC_DIMS=$dims" \
        -e "ANTFLY_EXPERIMENT_DEFER_CHECKPOINT_PATCHES=$deferred" \
        -e "ANTFLY_EXPERIMENT_FLATTEN_OVERLAY_PLAN=$overlay" \
        -e "ANTFLY_EXPERIMENT_FLATTEN_PAGE_PLAN=$combined" \
        -e "ANTFLY_EXPERIMENT_FLATTEN_DIRECTORY_PLAN=$combined" \
        -e "ANTFLY_EXPERIMENT_FLATTEN_SCAN_PLAN=$plan" \
        -e "ANTFLY_BENCH_TOPOLOGY_INPUTS=$topology_inputs" \
        -e "ANTFLY_BENCH_REFAULT_TOPOLOGY=$topology_evict" \
        -e "ANTFLY_EXPERIMENT_FLATTEN_NODE_PREFIX=$node_prefix" \
        -e "ANTFLY_BENCH_SMALL_NODE_PREFIX=$members" \
        -e "ANTFLY_EXPERIMENT_FLATTEN_MEMBERS=$compact" \
        -e "ANTFLY_BENCH_REFAULT_CENTROIDS=$centroid_evict" \
        -e "ANTFLY_EXPERIMENT_FLATTEN_CENTROID_PLAN=$centroid_plan" \
        -e "ANTFLY_BENCH_REFAULT_SCANS=$evict" \
        -e "ANTFLY_BENCH_FLATTEN_HASH=$hash" -e "ANTFLY_BENCH_FLATTEN_COLD_ROWS=$batch" \
        -e "ANTFLY_EXPERIMENT_FLATTEN_SCAN_INPUTS=$inputs" \
        -e "ANTFLY_BENCH_MIXED_SCAN_WINDOW=$mix" \
        -e "ANTFLY_EXPERIMENT_FLATTEN_SCAN_WINDOW=$window" \
        "${ANTFLY_BENCH_ALPINE_IMAGE:-alpine:3.22}" sh -ec '
            cat >/fixture
            chmod 500 /fixture
            echo "$FIXTURE_SHA256  /fixture" | sha256sum -c -
            grep -E "^$ANTFLY_BENCH_DENSE_IO_DEVICE .*riops=300( |$)" /sys/fs/cgroup/io.max
            exec /fixture --suite-filter "segmented HBC compares checkpoint layouts"
        ' <"$binary" >"$log" 2>&1 || { tail -12 "$log" >&2; exit 1; }
    echo "$spec"
    grep -E '^checkpoint_(cold|flatten) ' "$log"
    grep -q '^1 passed; 0 skipped; 0 failed; 0 leaked.' "$log"
    grep -q '^checkpoint_suffix arm=delta .*recall_total=800$' "$log"
    proof=$(grep -E '^checkpoint_order queries=8 boundaries=5 sha256=[0-9a-f]{64}$' "$log")
    if [[ "$spec" == "${arms[0]}" ]]; then
        printf '%s\n' "$proof" >"$out/ordered.txt"
    fi
    [[ "$proof" == "$(cat "$out/ordered.txt")" ]] || { echo "Order mismatch: $spec" >&2; exit 1; }
done
python3 "$(dirname "$0")/hbc_flatten.py" "$out" >"$out/summary.json"
