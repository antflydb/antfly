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

control=${1:?pre-change binary}
candidate=${2:?candidate binary}
device=${3:?Docker data device}
number=${4:?cgroup major:minor}
out=${5:?new output directory}
[[ -f "$control" && -f "$candidate" && "$number" =~ ^[0-9]+:[0-9]+$ ]] || exit 2
reuse=${6:-}
modes="mapped retained competing oversized"
if [[ ${ANTFLY_BENCH_POSTING_SUCCESSOR:-0} == 1 ]]; then
    modes="mapped successor"
fi
read -ra cases <<<"$modes"
expected=${#cases[@]}
mkdir "$out"
before=$(shasum -a 256 "$control" | awk '{print $1}')
after=$(shasum -a 256 "$candidate" | awk '{print $1}')
[[ "$before" != "$after" ]] || { echo 'identical binaries' >&2; exit 2; }
printf 'control %s\ncandidate %s\n' "$before" "$after" >"$out/binaries"
if [[ -n "$reuse" ]]; then
    grep -Fxq "control $before" "$reuse/binaries"
    printf '%s\n' "$reuse" >"$out/control-source"
fi
for advice in random normal; do
    env_args=()
    if [[ "$advice" == normal ]]; then env_args=(-e ANTFLY_BENCH_NORMAL_READAHEAD=1); fi
    for trial in 1-control 1-candidate 2-candidate 2-control; do
        bin=$control
        sha=$before
        if [[ "$trial" == *candidate ]]; then bin=$candidate; sha=$after; fi
        log="$out/$advice-$trial.log"
        echo "$advice $trial"
        if [[ -n "$reuse" && "$trial" == *control ]]; then
            cp "$reuse/$advice-$trial.log" "$log"
            grep -Eq "^$number .*riops=300( |$)" "$log"
        else
            docker run --rm -i --network=none --cpus=4 --memory=8g --memory-swap=8g \
                --device-read-iops "$device:300" -v /work -w /work \
                -e "MODES=$modes" -e "ARM=${trial#*-}" -e "FIXTURE_SHA256=$sha" -e "ANTFLY_BENCH_DENSE_IO_DEVICE=$number" \
                ${env_args[@]+"${env_args[@]}"} "${ANTFLY_BENCH_ALPINE_IMAGE:-alpine:3.22}" sh -ec '
                cat >/fixture
                chmod 500 /fixture
                echo "$FIXTURE_SHA256  /fixture" | sha256sum -c -
                grep -E "^$ANTFLY_BENCH_DENSE_IO_DEVICE .*riops=300( |$)" /sys/fs/cgroup/io.max
                if [ "$ARM" = candidate ] && [ -z "${ANTFLY_BENCH_NORMAL_READAHEAD:-}" ]; then
                    ANTFLY_BENCH_SPARSE_ADMISSION=1 /fixture
                fi
                for mode in $MODES; do
                    ANTFLY_BENCH_PRESSURE_MODE=$mode /fixture
                done
                ' <"$bin" >"$log" 2>&1 || { tail -12 "$log" >&2; exit 1; }
        fi
        pattern='^fixture admission=1 budget=1048576 bytes=[1-9][0-9]* hits=912 sha256=[0-9a-f]{64}$'
        [[ $(grep -Ec "$pattern" "$log") == "$expected" ]] || exit 1
        proof=$(grep -E "$pattern" "$log" | sort -u)
        [[ "$proof" != *$'\n'* ]] || { echo "mixed results: $log" >&2; exit 1; }
        if [[ ! -e "$out/ordered" ]]; then printf '%s\n' "$proof" >"$out/ordered"; fi
        [[ "$proof" == "$(cat "$out/ordered")" ]] || { echo "ranking mismatch: $log" >&2; exit 1; }
        for mode in "${cases[@]}"; do
            for round in 0 1 2; do
                pattern="^wave mode=$mode kept=[0-9]+ round=$round pages=[1-9][0-9]* reads=[0-9]+ bytes=[0-9]+ ns=[1-9][0-9]* resident=[0-9]+$"
                [[ $(grep -Ec "$pattern" "$log") == 1 ]] || exit 1
            done
        done
        if [[ "$modes" == "mapped successor" ]]; then
            [[ $(grep -Ec '^wave mode=successor kept=12 .* resident=12$' "$log") == 3 ]]
            if [[ "$trial" == *candidate ]]; then
                [[ $(grep -Ec '^wave mode=successor .* reads=0 bytes=0 ' "$log") == 3 ]]
            else
                [[ $(grep -Ec '^wave mode=successor .* reads=[1-9][0-9]* bytes=[1-9][0-9]* ' "$log") == 3 ]]
            fi
        fi
        # An inactive cgroup counter cannot establish a zero-read hit.
        [[ $(grep -Ec '^wave mode=mapped kept=0 .* reads=[1-9][0-9]* bytes=[1-9][0-9]* .* resident=0$' "$log") == 3 ]] || exit 1
        if [[ "$advice" == random && "$trial" == *candidate ]]; then
            # The sparse control and treatment share a binary. Each fresh
            # directory starts cold and resolves exactly one posting.
            [[ $(grep -Ec '^sparse cache=false pages=[1-9][0-9]* charge=[1-9][0-9]* reads=[1-9][0-9]* bytes=[1-9][0-9]*$' "$log") == 2 ]]
            [[ $(grep -Ec '^sparse cache=true ' "$log") == 2 ]]
            [[ $(grep '^sparse ' "$log" | cut -d' ' -f3- | sort -u | wc -l) -eq 1 ]] || {
                echo "sparse admission cost differs: $log" >&2
                exit 1
            }
        fi
        grep -E '^wave .*round=0 ' "$log"
    done
done
