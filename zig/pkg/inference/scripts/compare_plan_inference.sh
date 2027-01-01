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

# Each launch verifies all outputs against eager execution. Run the same
# executable source at two revisions on an otherwise idle CUDA device.
# Default to identical output digests. For a deliberate change to the
# reduction order, allow a stable replacement only when every candidate
# sample matches eager exactly and the control had a measurable error.
set -euo pipefail
if [[ $# != 3 ]]; then
    echo "usage: $0 old-benchmark new-benchmark NEW_RESULTS_DIR" >&2
    exit 2
fi
old=$(realpath "$1")
new=$(realpath "$2")
mkdir "$3"
root=$(realpath "$3")
sha256sum "$old" "$new" > "$root/inputs.sha256"
# Keep the baseline digest compatible with older executables. Opting in
# adds a separate, balanced eager vs planned run of the candidate only.
tail_bench=${ANTFLY_PLAN_TAIL_BENCH:-0}
unset ANTFLY_PLAN_LISTING ANTFLY_PLAN_DECODE_BENCH ANTFLY_PLAN_TAIL_BENCH
# Optional dedicated-host check. Query outside each timed executable.
# nvidia-smi sees other GPUs too, regardless of CUDA_VISIBLE_DEVICES.
check_idle_host() {
    if [[ ${ANTFLY_PLAN_REQUIRE_IDLE:-0} != 1 ]]; then return; fi
    local snapshot="$root/clients-$1.csv"
    nvidia-smi --query-compute-apps=gpu_uuid,pid,used_memory --format=csv,noheader > "$snapshot"
    if [[ -s $snapshot ]]; then
        echo "Competing GPU compute client detected. See $snapshot" >&2
        exit 1
    fi
}

read_rows() {
    local variant=$1 index=$2 log=$3
    jq -Rn --arg variant "$variant" --argjson launch "$index" '
        [inputs | select(test("^(bert|qwen2) len=")) | split(" ") |
         {variant:$variant,launch:$launch,model:.[0]} +
         (.[1:] | map(split("=") | {key:.[0], value:(
             if .[0]=="hash" or .[0]=="output" then .[1] else (.[1]|tonumber) end
         )}) | from_entries)] |
        if (map([.model,.len])|sort) != [["bert",16],["bert",128],["qwen2",16],["qwen2",128]]
        then error("missing or duplicate benchmark rows")
        elif any(.[]; ([.hash,.output] | any(.[]; type != "string" or (test("^[0-9a-f]+$")|not))) or
                ([.first_ns,.eager_ns,.plan_ns,.p95_ns,.peak] | any(.[]; type != "number" or . <= 0)) or
                (.error|type) != "number" or .error < 0 or .error > 0.0001)
        then error("missing or invalid timings, hashes or accuracy")
        else .[] end' "$log"
}

index=0
for variant in old new new old new old old new; do
    bin=$old
    if [[ $variant == new ]]; then bin=$new; fi
    check_idle_host "$index-before"
    log="$root/$index-$variant.log"
    "$bin" > "$log" 2>&1 || { tail -20 "$log" >&2; exit 1; }
    check_idle_host "$index-after"
    read_rows "$variant" "$index" "$log" >> "$root/runs.json"
    index=$((index+1))
done
jq -s --arg allow_eager "${ANTFLY_PLAN_ALLOW_EXACT_EAGER:-0}" '
    def median: sort | (.[1]+.[2])/2;
    def stats: {first_us:(map(.first_ns)|median/1000),
                eager_us:(map(.eager_ns)|median/1000),
                plan_us:(map(.plan_ns)|median/1000),
                p95_us:(map(.p95_ns)|median/1000),
                peak:(map(.peak)|max)};
    group_by([.model,.len]) | map(
        (map(select(.variant=="old"))|stats) as $old |
        (map(select(.variant=="new"))|stats) as $new |
        {model:.[0].model,len:.[0].len,old:$old,new:$new,
         speedup:($old.plan_us/$new.plan_us),
         performance_pass:($new.plan_us <= $old.plan_us and $new.peak <= $old.peak),
         exact_across_revisions:((map(.hash)|unique|length)==1 and (map(.output)|unique|length)==1),
         exact_eager_replacement:($allow_eager=="1" and (map(.hash)|unique|length)==1 and
            (group_by(.variant)|all(.[]; (map(.output)|unique|length)==1)) and
            all(.[]; if .variant=="new" then .error==0 else .error>0 end)),
         max_error:(map(.error)|max),
         verified:all(.[];.peak>0 and .plan_ns>0 and .error<=0.0001 and
           (.variant=="old" or (.reused>0 and .tensor>0 and .compiled+.reused==.segments)))}
    )' "$root/runs.json" | tee "$root/comparison.json"
jq -e 'length==4 and all(.[]; .verified and (.exact_across_revisions or .exact_eager_replacement))' "$root/comparison.json" >/dev/null

# Inspect one additional warmed forward outside the timed comparison.
# Missing or truncated listings must fail even if the outputs still match.
check_idle_host listing-before
ANTFLY_PLAN_LISTING=1 "$new" > "$root/listing.log" 2>&1 || { tail -20 "$root/listing.log" >&2; exit 1; }
check_idle_host listing-after
awk '
    function finish() {
        if (!model) return
        print model, size, "nodes=" recorded, "opaque=" opaque, "attention=" attention
        if (recorded == 0 || recorded != expected || opaque || attention != 4 ||
            !embedding || !residual || (model == "qwen2" && !rotary)) failed=1
    }
    /^(bert|qwen2) len=/ {
        finish()
        model=$1
        size=$2
        seen[model,size]++
        expected=recorded=opaque=attention=embedding=residual=rotary=0
    }
    /^segment [0-9]+: [0-9]+ nodes/ { expected+=$3 }
    /^  %[0-9]+ = / {
        recorded++
        if ($NF == "fused_backend_call") opaque++
        if ($NF == "fused_embedding_lookup") embedding++
        if ($NF == "fused_elem_add") residual++
        if ($NF == "fused_rope") rotary++
        if ($NF == (model == "bert" ? "fused_sdpa" : "fused_gqa_causal_attention")) attention++
    }
    END {
        finish()
        if (failed || seen["bert","len=16"] != 1 || seen["bert","len=128"] != 1 ||
            seen["qwen2","len=16"] != 1 || seen["qwen2","len=128"] != 1) exit 1
    }
' "$root/listing.log" | tee "$root/coverage.txt"

# These counts cover the entire case, including the first dispatches.
# The final warmed listing above must have no remaining opaque calls.
awk '
    function finish() {
        if (model && (expected != total || expected == "")) failed=1
    }
    /^(bert|qwen2) len=/ {
        finish()
        model=$1
        split($2, fields, "=")
        size=fields[2]
        total=0
        expected=""
        for (i=3; i<=NF; i++) if ($i ~ /^opaque=[0-9]+$/) expected=substr($i,8)
    }
    /^opaque dispatch / {
        if (!model || NF!=4 || $3 !~ /^op=[A-Za-z0-9_]+$/ || $4 !~ /^calls=[1-9][0-9]*$/ ||
            seen[model,size,$3]++) exit 1
        total+=substr($4,7)
        print model, size, substr($3,4), substr($4,7)
    }
    END { finish(); if (failed) exit 1 }
' OFS='\t' "$root/listing.log" > "$root/opaque-dispatch.tsv"

if [[ $tail_bench == 1 ]]; then
    for index in 0 1 2 3; do
        log="$root/tail-$index.log"
        check_idle_host "tail-$index-before"
        if [[ ${ANTFLY_PLAN_REQUIRE_IDLE:-0} != 1 ]] && command -v nvidia-smi >/dev/null; then
            nvidia-smi --query-compute-apps=gpu_uuid,pid,used_memory --format=csv > "$root/devices-$index.csv"
        fi
        ANTFLY_PLAN_TAIL_BENCH=1 "$new" > "$log" 2>&1 || { tail -20 "$log" >&2; exit 1; }
        check_idle_host "tail-$index-after"
        read_rows new "$index" "$log" >> "$root/tail-runs.json"
    done
    jq -es '
        def median_us: sort | (.[1]+.[2])/2000;
        group_by([.model,.len]) | map(
            if length != 4 or (map(.hash)|unique|length)!=1 or (map(.output)|unique|length)!=1 or
                any(.[]; .samples!=400 or .error>0.0001 or .reused<=0 or .tensor<=0 or
                    .compiled+.reused!=.segments or .eager_ns<=0 or .plan_ns<=0 or
                    .eager_p95_ns<.eager_ns or .eager_p99_ns<.eager_p95_ns or
                    .p95_ns<.plan_ns or .plan_p99_ns<.p95_ns or
                    (.paired_p50_ns|type)!="number" or (.paired_p95_ns|type)!="number" or
                    .paired_p95_ns<.paired_p50_ns)
            then error("invalid extended benchmark")
            else {model:.[0].model,len:.[0].len,
                eager_us:(map(.eager_ns)|median_us),plan_us:(map(.plan_ns)|median_us),
                eager_p95_us:(map(.eager_p95_ns)|median_us),plan_p95_us:(map(.p95_ns)|median_us),
                eager_p99_us:(map(.eager_p99_ns)|median_us),plan_p99_us:(map(.plan_p99_ns)|median_us),
                paired_p50_us:(map(.paired_p50_ns)|median_us),paired_p95_us:(map(.paired_p95_ns)|median_us),
                max_error:(map(.error)|max)}
            end)' "$root/tail-runs.json" | tee "$root/tail.json"
fi

# Keep the evidence, including optional tails, even when timing regresses.
if [[ ${ANTFLY_PLAN_REQUIRE_PERFORMANCE:-0} == 1 ]]; then
    jq -e 'all(.[]; .performance_pass)' "$root/comparison.json" >/dev/null
fi
