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

# Validate ndjson trace files against a TLA+ specification using TLC.
#
# Usage:
#   scripts/tla-validate-trace.sh -s <spec.tla> -c <config.cfg> [-p <parallel>] [-S] <trace files...>
#
# Each trace file is validated independently. TLC reads the trace via the JSON
# environment variable and checks that it constitutes a valid behavior of the
# spec.
#
# Flags:
#   -S  Skip sorting (for specs that require chronological trace order).
#       Default: sort by field 8 (node ID), suitable for multi-raft traces.
#
# Adapted from etcd/raft's validate.sh with macOS compatibility and cleanup.

set -euo pipefail

SCRIPT_DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"

# Source tla-tools.sh to get TLA_JAVA, TLA2TOOLS, COMMUNITY_MODULES
source "${SCRIPT_DIR}/tla-tools.sh"

PARALLEL="${PARALLEL:-$(getconf _NPROCESSORS_ONLN 2>/dev/null || echo 4)}"
SPEC=""
CONFIG=""
SKIP_SORT=false

show_usage() {
    echo "usage: tla-validate-trace.sh [-p <parallel>] [-S] -s <spec.tla> -c <config.cfg> <trace files...>" >&2
}

while getopts ":hSs:c:p:" flag; do
    case "${flag}" in
        s) SPEC="${OPTARG}" ;;
        c) CONFIG="${OPTARG}" ;;
        p) PARALLEL="${OPTARG}" ;;
        S) SKIP_SORT=true ;;
        h|*) show_usage; exit 1 ;;
    esac
done
shift $((OPTIND - 1))

trace_files=("$@")

if [ -z "${SPEC}" ] || [ -z "${CONFIG}" ] || [ ${#trace_files[@]} -eq 0 ]; then
    show_usage
    exit 1
fi

echo "spec:     ${SPEC}"
echo "config:   ${CONFIG}"
echo "traces:   ${#trace_files[@]} file(s)"
echo "parallel: ${PARALLEL}"
echo ""

STATEDIR="$(mktemp -d)"
trap 'rm -rf "${STATEDIR}"' EXIT

preprocess_trace() {
    local trace="${1}"
    local out="${2}"
    # Strip any non-JSON prefix (e.g., log level/timestamp from structured loggers)
    if [ "${SKIP_SORT}" = "true" ]; then
        sed -E 's/^[^{]+//' "${trace}" > "${out}"
    else
        # Sort by node ID field for multi-raft trace interleaving
        sed -E 's/^[^{]+//' "${trace}" | sort -t'"' -k8 > "${out}"
    fi
}

passed=0
failed=0
total=${#trace_files[@]}

fail_input() { # $1 = trace, $2 = reason
    echo "FAIL ${1}"
    echo "----- ${1}: ${2} -----"
}

validate_one() {
    local trace="${1}"
    local name
    name="$(basename "${trace}" .ndjson)"

    # An unreadable or empty input would reach TLC as an empty trace, which
    # every Trace module accepts.
    if [ ! -f "${trace}" ] || [ ! -r "${trace}" ]; then
        fail_input "${trace}" "not a readable file"; return 1
    fi
    if [ ! -s "${trace}" ]; then
        fail_input "${trace}" "empty file"; return 1
    fi

    local preprocessed
    if ! preprocessed="$(mktemp)"; then
        fail_input "${trace}" "cannot create a temporary file"; return 1
    fi
    if ! preprocess_trace "${trace}" "${preprocessed}"; then
        rm -f "${preprocessed}"
        fail_input "${trace}" "preprocessing failed"; return 1
    fi
    if ! grep -q '{' "${preprocessed}"; then
        rm -f "${preprocessed}"
        fail_input "${trace}" "no JSON events after preprocessing"; return 1
    fi

    local state_dir
    if ! state_dir="$(mktemp -d "${STATEDIR}/${name}.XXXXXX")"; then
        rm -f "${preprocessed}"
        fail_input "${trace}" "cannot create a TLC state directory"; return 1
    fi

    if env JSON="${preprocessed}" "${TLA_JAVA}" -XX:+UseParallelGC \
        -cp "${TLA2TOOLS}:${COMMUNITY_MODULES}" \
        tlc2.TLC -config "${CONFIG}" "${SPEC}" \
        -lncheck final -metadir "${state_dir}" -fpmem 0.9 -noGenerateSpecTE \
        > "${state_dir}/tlc.log" 2>&1; then
        echo "PASS ${trace}"
        rm -f "${preprocessed}"
        return 0
    else
        echo "FAIL ${trace}"
        echo "----- TLC summary: ${trace} -----"
        grep -E '^(Error:|[0-9]+ states generated|The depth|Trace exploration spec path:|Finished in )' "${state_dir}/tlc.log" || true
        echo "----- TLC final context: ${trace} -----"
        tail -n 160 "${state_dir}/tlc.log"
        echo "----- end TLC output: ${trace} -----"
        rm -f "${preprocessed}"
        return 1
    fi
}

if [ "${PARALLEL}" -le 1 ] || [ ${total} -eq 1 ]; then
    for trace in "${trace_files[@]}"; do
        if validate_one "${trace}"; then
            passed=$((passed + 1))
        else
            failed=$((failed + 1))
        fi
    done
else
    export -f validate_one preprocess_trace fail_input
    export TLA_JAVA TLA2TOOLS COMMUNITY_MODULES SPEC CONFIG STATEDIR SKIP_SORT

    results="${STATEDIR}/results"
    printf '%s\n' "${trace_files[@]}" | \
        xargs -P "${PARALLEL}" -I{} bash -c '
            set -o pipefail
            trace="$1"
            trace_output="$(mktemp "${STATEDIR}/validation-output.XXXXXX")"
            if validate_one "${trace}" > "${trace_output}" 2>&1; then
                printf "pass\t%s\t%s\n" "${trace}" "${trace_output}"
            else
                printf "fail\t%s\t%s\n" "${trace}" "${trace_output}"
            fi
        ' -- {} > "${results}"

    passed=$(grep -c $'^pass\t' "${results}" || true)
    failed=$(grep -c $'^fail\t' "${results}" || true)
    while IFS=$'\t' read -r status trace trace_output; do
        cat "${trace_output}"
        rm -f "${trace_output}"
    done < "${results}"
    rm -f "${results}"
fi

echo ""
echo "${passed} of ${total} trace(s) passed"

# Every trace must have passed; a worker that reported nothing counts as a failure.
if [ "${failed}" -gt 0 ] || [ "${passed}" -ne "${total}" ]; then
    exit 1
fi
