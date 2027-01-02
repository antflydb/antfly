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

# Measure memory use for a Zig build and optionally capture a macOS stack sample
# when the compiler crosses a resident-memory threshold.

set -euo pipefail

usage() {
    cat <<'EOF'
Usage:
  scripts/diagnose-zig-build-memory.sh [options] [-- extra zig build args...]

Options:
  --zig-dir DIR          Directory containing build.zig. Default: zig
  --out-dir DIR          Directory for logs. Default: .benchmark-results/compile-costs
  --prefix DIR           Zig install prefix. Default: zig/zig-out
  --target TARGET        Zig target. Default: aarch64-linux-musl
  --optimize MODE        Zig optimize mode. Default: fast
  --strip true|false     Omit debug information. Default: false
  --install-step STEP    Build step. Default: antfly
  --jobs N               Zig build jobs. Default: 1
  --interval SEC         Sampling interval. Default: 1
  --sample-threshold MB  Capture one macOS sample at this RSS. Default: 8500
  --sample-seconds SEC   Duration for macOS sample. Default: 10
  --no-stack-sample      Disable macOS sample capture
  --label LABEL          Label used in output file names
  --command              Run the exact command after -- instead of constructing a Zig build
  -h, --help             Show this help

Environment:
  ZIG_BIN                Zig executable. Default: zig

Examples:
  scripts/diagnose-zig-build-memory.sh
  scripts/diagnose-zig-build-memory.sh --optimize small
  scripts/diagnose-zig-build-memory.sh --target native -- --verbose
EOF
}

repo_root="$(cd "$(dirname "${BASH_SOURCE[0]}")/.." && pwd)"
zig_dir="${repo_root}/zig"
out_dir="${repo_root}/.benchmark-results/compile-costs"
prefix="${zig_dir}/zig-out"
target="aarch64-linux-musl"
optimize="fast"
strip="false"
install_step="antfly"
jobs="1"
interval="1"
sample_threshold_mb="8500"
sample_seconds="10"
stack_sample="1"
label=""
zig_bin="${ZIG_BIN:-zig}"
extra_args=()
command_mode=0

while [ "$#" -gt 0 ]; do
    case "$1" in
        --command)
            command_mode=1
            shift
            ;;
        --zig-dir)
            zig_dir="$2"
            shift 2
            ;;
        --out-dir)
            out_dir="$2"
            shift 2
            ;;
        --prefix)
            prefix="$2"
            shift 2
            ;;
        --target)
            target="$2"
            shift 2
            ;;
        --optimize)
            optimize="$2"
            shift 2
            ;;
        --strip)
            strip="$2"
            shift 2
            ;;
        --install-step)
            install_step="$2"
            shift 2
            ;;
        --jobs)
            jobs="$2"
            shift 2
            ;;
        --interval)
            interval="$2"
            shift 2
            ;;
        --sample-threshold)
            sample_threshold_mb="$2"
            shift 2
            ;;
        --sample-seconds)
            sample_seconds="$2"
            shift 2
            ;;
        --no-stack-sample)
            stack_sample="0"
            shift
            ;;
        --label)
            label="$2"
            shift 2
            ;;
        -h|--help)
            usage
            exit 0
            ;;
        --)
            shift
            extra_args=("$@")
            break
            ;;
        *)
            echo "unknown argument: $1" >&2
            usage >&2
            exit 2
            ;;
    esac
done

if [ "$command_mode" = 1 ] && [ "${#extra_args[@]}" = 0 ]; then
    echo "--command requires a command after --" >&2
    exit 2
fi

if [ ! -f "${zig_dir}/build.zig" ]; then
    echo "no build.zig found in ${zig_dir}" >&2
    exit 2
fi

case "${strip}" in
    true|false) ;;
    *)
        echo "--strip must be true or false, got: ${strip}" >&2
        exit 2
        ;;
esac

# A blocked sampler must not produce a successful report with a zero peak.
if ! ps -p "$$" -o rss= >/dev/null 2>&1; then
    echo "compiler memory profiling requires permission to inspect processes with ps" >&2
    exit 2
fi

mkdir -p "${out_dir}" "${prefix}"

if [ -z "${label}" ]; then
    safe_target="${target//[^A-Za-z0-9_.-]/_}"
    safe_optimize="${optimize//[^A-Za-z0-9_.-]/_}"
    safe_step="${install_step//[^A-Za-z0-9_.-]/_}"
    label="${safe_step}-${safe_target}-${safe_optimize}-$(date +%Y%m%d-%H%M%S)"
fi

timeline="${out_dir}/${label}.rss.tsv"
cpu_timeline="${out_dir}/${label}.cpu.tsv"
summary="${out_dir}/${label}.summary.txt"
build_log="${out_dir}/${label}.build.log"
sample_file="${out_dir}/${label}.sample.txt"
max_command_file="${out_dir}/${label}.max-command.txt"
memory_report="${out_dir}/${label}.memory.json"
response_dir="${out_dir}/${label}.response-files"
rm -f "${memory_report}"

# Cgroup peaks can include earlier/shared workloads. Retain both snapshots and
# scope metadata; never present their difference as an isolated compiler peak.
record_linux_memory() {
    [ -r /proc/self/cgroup ] || return 0
    {
        echo 'scope=observed-cgroup-not-necessarily-exclusive'
        echo 'peak_may_include_prior_workloads=true'
        cat /proc/self/cgroup
        cat /proc/meminfo
        local relative_path
        relative_path="$(awk -F: '$1 == "0" {print $3}' /proc/self/cgroup)"
        local group_dir="/sys/fs/cgroup${relative_path}"
        # A namespaced cgroup mount may already expose the process group as /.
        if [ ! -r "${group_dir}/memory.current" ]; then group_dir=/sys/fs/cgroup; fi
        echo "observed_group_dir=${group_dir}"
        local metric
        for metric in memory.current memory.peak memory.max memory.swap.current memory.swap.peak memory.swap.max memory.events cpu.max cpuset.cpus.effective; do
            if [ -r "${group_dir}/${metric}" ]; then
                echo "${metric}:"
                cat "${group_dir}/${metric}"
            fi
        done
    } > "${out_dir}/${label}.linux-memory-$1.txt"
}

rss_kb_for_pid() {
    ps -o rss= -p "$1" 2>/dev/null | awk '{print $1}'
}

find_zig_compile_pids() {
    local root_pid="$1"
    ps -Ao pid=,ppid=,comm=,args= | awk -v root_pid="${root_pid}" '
        {
            parents[$1]=$2
            # LLVM bitcode staging runs the backend in a separate zig clang process.
            if ($0 ~ /zig (build-(exe|lib|obj)|test(-obj)?|clang)( |$)/) candidates[$1]=1
        }
        END {
            for (pid in candidates) {
                current=pid
                delete seen
                while (current in parents && !seen[current]) {
                    if (current == root_pid) {
                        print pid
                        break
                    }
                    seen[current]=1
                    current=parents[current]
                }
            }
        }
    '
}

rss_mb_from_kb() {
    awk -v kb="$1" 'BEGIN { printf "%.2f", kb / 1024 }'
}

printf 'timestamp\telapsed_s\tpid\trss_kb\trss_mb\tcommand\tsample_id\n' > "${timeline}"
printf 'elapsed_s\tpid\tcpu_time\tcpu_percent\tsample_id\n' > "${cpu_timeline}"

record_linux_memory before

start_epoch="$(date +%s)"
sample_taken="0"
sample_id="0"
sample_pid=""
max_rss_kb="0"
max_pid=""
max_cmd=""

(
    cd "${zig_dir}"
    if [ "$command_mode" = 1 ]; then
        "${extra_args[@]}"
    else
        "${zig_bin}" build "-j${jobs}" "-Dtarget=${target}" "-Doptimize=${optimize}" "-Dstrip=${strip}" "${install_step}" --prefix "${prefix}" ${extra_args[@]+"${extra_args[@]}"}
    fi
) >"${build_log}" 2>&1 &
build_pid="$!"

echo "started build pid=${build_pid}" >&2
echo "logs: ${build_log}" >&2
echo "rss:  ${timeline}" >&2

while kill -0 "${build_pid}" 2>/dev/null; do
    sample_id="$((sample_id + 1))"
    now="$(date +%s)"
    elapsed="$((now - start_epoch))"

    while IFS= read -r pid; do
        [ -n "${pid}" ] || continue
        rss_kb="$(rss_kb_for_pid "${pid}" || true)"
        [ -n "${rss_kb}" ] || continue
        cmd="$(ps -o command= -p "${pid}" 2>/dev/null | tr '\t' ' ' || true)"
        rss_mb="$(rss_mb_from_kb "${rss_kb}")"
        cpu_time="$(ps -o time= -p "${pid}" 2>/dev/null | awk '{$1=$1; print}' || true)"
        cpu_percent="$(ps -o %cpu= -p "${pid}" 2>/dev/null | awk '{$1=$1; print}' || true)"
        # A compiler may exit between the RSS and CPU observations. Retain the
        # valid RSS sample, but omit an incomplete CPU-clock observation.
        if [ -n "$cpu_time" ] && [ -n "$cpu_percent" ]; then
            printf '%s\t%s\t%s\t%s\t%s\n' "${elapsed}" "${pid}" "${cpu_time}" "${cpu_percent}" "${sample_id}" >> "${cpu_timeline}"
        fi

        printf '%s\t%s\t%s\t%s\t%s\t%s\t%s\n' \
            "$(date -u +%Y-%m-%dT%H:%M:%SZ)" "${elapsed}" "${pid}" "${rss_kb}" "${rss_mb}" "${cmd}" "${sample_id}" \
            >> "${timeline}"

        if [ "${rss_kb}" -gt "${max_rss_kb}" ]; then
            max_rss_kb="${rss_kb}"
            max_pid="${pid}"
            max_cmd="${cmd}"
        fi

        threshold_kb="$((sample_threshold_mb * 1024))"
        if [ "${stack_sample}" = "1" ] && [ "${sample_taken}" = "0" ] && [ "${rss_kb}" -ge "${threshold_kb}" ]; then
            if command -v sample >/dev/null 2>&1; then
                sample_taken="1"
                sample_pid="${pid}"
                echo "capturing sample pid=${pid} rss=${rss_mb}MB -> ${sample_file}" >&2
                sample "${pid}" "${sample_seconds}" -file "${sample_file}" >/dev/null 2>&1 || true
            fi
        fi
    done < <(find_zig_compile_pids "${build_pid}")

    sleep "${interval}"
done

set +e
wait "${build_pid}"
build_status="$?"
set -e

record_linux_memory after

end_epoch="$(date +%s)"
elapsed_total="$((end_epoch - start_epoch))"
max_rss_mb="$(rss_mb_from_kb "${max_rss_kb}")"

# Large compilations use @response files. Retain them before another packaging
# invocation replaces its cache, and resolve unit attribution while readable.
memory_report_status=0
(
    cd "${zig_dir}"
    python3 "${repo_root}/scripts/summarize_zig_compile_memory.py" "${timeline}" \
        --output "${memory_report}" --capture-response-dir "${response_dir}"
) || memory_report_status=$?

{
    echo "label=${label}"
    echo "status=${build_status}"
    echo "elapsed_s=${elapsed_total}"
    echo "zig_dir=${zig_dir}"
    echo "target=${target}"
    echo "optimize=${optimize}"
    echo "strip=${strip}"
    echo "install_step=${install_step}"
    if [ "$command_mode" = 1 ]; then
        echo "jobs=command-defined"
        printf 'command='
        printf '%q ' "${extra_args[@]}"
        printf '\n'
    else
        echo "jobs=${jobs}"
    fi
    echo "command_mode=${command_mode}"
    echo "max_rss_kb=${max_rss_kb}"
    echo "max_rss_mb=${max_rss_mb}"
    echo "max_pid=${max_pid}"
    echo "sample_taken=${sample_taken}"
    echo "sample_pid=${sample_pid}"
    echo "timeline=${timeline}"
    echo "cpu_timeline=${cpu_timeline}"
    echo "memory_report_status=${memory_report_status}"
    echo "memory_report=${memory_report}"
    echo "response_dir=${response_dir}"
    echo "build_log=${build_log}"
    if [ "${sample_taken}" = "1" ]; then
        echo "sample_file=${sample_file}"
    fi
    echo "max_command_file=${max_command_file}"
    printf 'max_command_head='
    printf '%s' "${max_cmd}" | awk '{ if (length($0) > 240) print substr($0, 1, 240) "..."; else print }'
} > "${summary}"

printf '%s\n' "${max_cmd}" > "${max_command_file}"

cat "${summary}"
if [ "${build_status}" -ne 0 ]; then
    exit "${build_status}"
fi
exit "${memory_report_status}"
