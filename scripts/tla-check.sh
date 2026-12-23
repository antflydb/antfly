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

# TLA+ check dispatcher. The Makefile provides the names (make tla-check,
# tla-clean, tla-trace); this script discovers checks, runs TLC, classifies
# results, and audits the spec tree. See zig/specs/tla/README.md.

set -uo pipefail

usage() {
    cat <<'EOF'
usage: tla-check.sh [options] <command> [args]

commands:
  gate                  the full run: audit + SANY smoke + core + fast + heavy
                        + every Bad* mutant (tens of minutes); only the
                        manual tier is left out
  quick                 audit + SANY smoke + core + fast + every Bad* mutant
                        not tagged tier=heavy (about a minute)
  tier <name>           every check in a tier (core|fast|heavy|manual); heavy
                        includes Bad* mutants tagged tier=heavy
  run <check-id>...     run the named checks (positive or mutant)
  negative              every Bad* mutant not tagged tier=heavy; each must
                        fail on a named invariant or temporal property
  smoke                 SANY-parse every spec, no model checking
  audit                 static hygiene audit of specs/tla
  list [--tsv]          list checks (tier and id; --tsv adds model, section,
                        kind, spec module and .cfgs path)
  config <check-id>     extract a check's TLC config and print its path
  trace <TraceModel> <file.ndjson>...
                        validate NDJSON traces against a Trace* module
  clean                 remove generated configs, TLC state, and TTrace files

options:
  --json <path>         write one JSON object per check to <path> (JSON Lines)
  --artifacts <dir>     keep each check's TLC log and counterexample in <dir>
  -j, --jobs <n>        parallel TLC runs for fast/mutant checks (default:
                        $TLA_JOBS, else half the CPUs, at most 8)
  -v, --verbose         stream TLC output

Check ids: <Model> (positive section), <Model><BadX> (mutant section), and
<Model>-<section> (other sections such as heavy-liveness). Each model
<Model>.tla has a sibling <Model>.cfgs whose sections start with
`==== <section> [tier=<core|fast|heavy|manual>] [spec=<Module>] [expect=<Name>]`
and contain verbatim TLC config. Bad* sections take no tier, or tier=heavy to
run only with `tier heavy` instead of in the gate.
EOF
}

SCRIPT_DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
ZIG_DIR="$(cd "${SCRIPT_DIR}/../zig" && pwd)"
SPEC_ROOT="specs/tla"
GEN_DIR="${SPEC_ROOT}/.generated"
TIERS="core fast heavy manual"

abspath() { # resolve a user-supplied path against the caller's cwd
    case "$1" in /*) echo "$1" ;; *) echo "${PWD}/$1" ;; esac
}

JSON_OUT="${TLA_JSON:-}"
ARTIFACTS="${TLA_ARTIFACTS:-}"
JOBS="${TLA_JOBS:-}"
VERBOSE="${TLA_VERBOSE:-0}"
while [ $# -gt 0 ]; do
    case "$1" in
    --json) JSON_OUT="${2:?--json needs a path}"; shift 2 ;;
    --artifacts) ARTIFACTS="${2:?--artifacts needs a directory}"; shift 2 ;;
    -j|--jobs) JOBS="${2:?--jobs needs a number}"; shift 2 ;;
    -v|--verbose) VERBOSE=1; shift ;;
    -h|--help) usage; exit 0 ;;
    *) break ;;
    esac
done
[ -n "$JSON_OUT" ] && JSON_OUT="$(abspath "$JSON_OUT")"
[ -n "$ARTIFACTS" ] && { ARTIFACTS="$(abspath "$ARTIFACTS")"; mkdir -p "$ARTIFACTS"; }
if [ -z "$JOBS" ]; then
    ncpu="$(getconf _NPROCESSORS_ONLN 2>/dev/null || echo 2)"
    JOBS=$(( ncpu / 2 )); [ "$JOBS" -lt 1 ] && JOBS=1; [ "$JOBS" -gt 8 ] && JOBS=8
fi

# Trace files given to `trace` are resolved before changing directory.
CMD="${1:-}"
[ $# -gt 0 ] && shift
ARGS=()
for a in "$@"; do
    if [ "$CMD" = trace ] && [ -e "$a" ]; then ARGS+=("$(abspath "$a")"); else ARGS+=("$a"); fi
done

cd "$ZIG_DIR" || exit 1

if [ "$CMD" != list ] && [ "$CMD" != audit ] && [ "$CMD" != clean ] && [ -n "$CMD" ]; then
    source "${SCRIPT_DIR}/tla-tools.sh" || exit 1
    set +e # tla-tools.sh enables errexit; checks report failures themselves
fi

# --- discovery ------------------------------------------------------------------

all_cfgs() { find "$SPEC_ROOT" -name '*.cfgs' -not -path '*/.generated/*' | sort; }
all_modules() { find "$SPEC_ROOT" -name '*.tla' -not -path '*/.generated/*' -not -name '*_TTrace_*' | sort; }
count_lines() { printf '%s\n' "$1" | grep -c .; } # non-empty lines in $1

# Prints: id, model, section, tier, kind, spec-module, expect, cfgs-path (TSV).
# Mutants (Bad*) get tier "negative" unless tagged tier=heavy; Trace* models
# get tier "trace".
enumerate() {
    local cfgs model
    while IFS= read -r cfgs; do
        model="$(basename "$cfgs" .cfgs)"
        awk -v model="$model" -v cfgs="$cfgs" '
            /^==== / {
                sec = $2; tier = "-"; spec = model; expect = "-"
                for (i = 3; i <= NF; i++) {
                    if ($i ~ /^tier=/) tier = substr($i, 6)
                    if ($i ~ /^spec=/) spec = substr($i, 6)
                    if ($i ~ /^expect=/) expect = substr($i, 8)
                }
                id = model; kind = "positive"
                if (model ~ /^Trace/) { kind = "trace"; tier = "trace"; if (sec != "positive") id = model "-" sec }
                else if (sec ~ /^Bad/) { id = model sec; kind = "mutant"; if (tier == "-") tier = "negative" }
                else if (sec != "positive") id = model "-" sec
                printf "%s\t%s\t%s\t%s\t%s\t%s\t%s\t%s\n", id, model, sec, tier, kind, spec, expect, cfgs
            }' "$cfgs"
    done < <(all_cfgs)
}

resolve_check() { # $1 = id -> C_MODEL C_SECTION C_TIER C_KIND C_SPEC C_EXPECT C_CFGS
    local row
    row="$(enumerate | awk -F'\t' -v id="$1" '$1 == id')"
    [ -n "$row" ] || { echo "tla-check: unknown check id '$1' (see: tla-check.sh list)" >&2; return 1; }
    IFS=$'\t' read -r _ C_MODEL C_SECTION C_TIER C_KIND C_SPEC C_EXPECT C_CFGS <<<"$row"
}

find_module() { # $1 = module name -> path of <module>.tla
    find "$SPEC_ROOT" -name "$1.tla" -not -path '*/.generated/*' | head -1
}

extract_section() { # $1 = cfgs, $2 = section, $3 = output file
    awk -v want="$2" '/^==== /{insec=($2==want); next} insec{print}' "$1" > "$3"
    [ -s "$3" ] || { echo "tla-check: section '$2' not found in $1" >&2; return 1; }
}

# Names listed under INVARIANT(S)/PROPERTY(IES) in a config.
listed_names() { # $1 = cfg, $2 = INVARIANT|PROPERTY
    awk -v kw="$2" '
        { sub(/\\\*.*$/, "") }
        /^[A-Z_]+([[:space:]]|$)/ { inblk = ($1 == kw || $1 == kw "S" || (kw == "PROPERTY" && $1 == "PROPERTIES")); for (i = 2; i <= NF && inblk; i++) print $i; next }
        inblk && NF { for (i = 1; i <= NF; i++) print $i }
    ' "$1"
}

# --- results -----------------------------------------------------------------------

SESSION=""
# Every check result lives in the session directory; without one no check can
# be recorded, so a session that cannot be created ends the run.
new_session() {
    [ -n "$SESSION" ] && return 0
    local dir=""
    if mkdir -p "$GEN_DIR" && dir="$(mktemp -d "${GEN_DIR}/session.XXXXXX")" && mkdir -p "${dir}/results" \
        && [ -w "${dir}/results" ]; then
        SESSION="$(cd "$dir" && pwd)"
        export TLA_SESSION="$SESSION"
        return 0
    fi
    echo "tla-check: cannot create a writable session directory under ${ZIG_DIR}/${GEN_DIR}; no checks were run" >&2
    exit 1
}

# Checks the run selected; summary requires a passing result for each.
plan() { # $@ = check ids
    new_session
    printf '%s\n' "$@" >> "${SESSION}/planned" || {
        echo "tla-check: cannot write ${SESSION}/planned" >&2; exit 1; }
}

finish_session() {
    [ -n "$SESSION" ] && [ -d "$SESSION" ] || return 0
    if [ -n "$JSON_OUT" ]; then
        mkdir -p "$(dirname "$JSON_OUT")"
        : > "$JSON_OUT"
        local f
        for f in $(ls -tr "$SESSION/results/" 2>/dev/null); do
            cat "$SESSION/results/$f" >> "$JSON_OUT"
        done
    fi
    rm -rf "$SESSION"
}
trap finish_session EXIT

json_str() { # minimal JSON string escaping
    local s="${1//\\/\\\\}"; s="${s//\"/\\\"}"; printf '"%s"' "$s"
}
json_val() { # number, null, or string
    case "$1" in ''|-) printf 'null' ;; *[!0-9.]*) json_str "$1" ;; *) printf '%s' "$1" ;; esac
}

now() { if [ -n "${EPOCHREALTIME:-}" ]; then echo "$EPOCHREALTIME"; else date +%s; fi; }

# --- one TLC check ---------------------------------------------------------------

# run_check <id> [workers]
# Runs TLC in a private directory under the session (generated config, -metadir,
# no TE spec), classifies the result, prints one summary line, and writes a JSON
# record. Returns 0 when the outcome matches the expectation.
run_check() {
    local id="$1" workers="${2:-auto}"
    resolve_check "$id" || { record_error "$id" "unknown check id"; return 1; }
    if [ "$C_KIND" = trace ]; then
        record_error "$id" "trace module; use: tla-check.sh trace ${C_MODEL} <file.ndjson>..."
        return 1
    fi
    local spec dir cfg log cex expected start end wall status=0
    spec="$(find_module "$C_SPEC")"
    [ -n "$spec" ] || { record_error "$id" "spec module ${C_SPEC}.tla not found"; return 1; }
    dir="$(mktemp -d "${SESSION}/${id}.XXXXXX")" || { record_error "$id" "cannot create a check directory"; return 1; }
    cfg="${dir}/${id}.cfg"; log="${dir}/tlc.log"; cex="${dir}/counterexample.json"
    extract_section "$C_CFGS" "$C_SECTION" "$cfg" || { record_error "$id" "section ${C_SECTION} missing"; return 1; }
    expected=pass; [ "$C_KIND" = mutant ] && expected=violation

    start="$(now)"
    local tlc=("$TLA_JAVA" -XX:+UseParallelGC -cp "${TLA2TOOLS}:${COMMUNITY_MODULES}" tlc2.TLC
        -config "$cfg" -metadir "${dir}/states" -noGenerateSpecTE -dumpTrace json "$cex"
        -workers "$workers" -deadlock "$spec")
    if [ "$VERBOSE" = 1 ]; then
        "${tlc[@]}" 2>&1 | tee "$log"; status="${PIPESTATUS[0]}"
    else
        "${tlc[@]}" > "$log" 2>&1 || status=$?
    fi
    end="$(now)"
    wall="$(awk -v s="$start" -v e="$end" 'BEGIN{printf "%.1f", e - s}')"

    # Classify.
    local outcome violated="" generated="" distinct="" depth=""
    violated="$(sed -nE 's/^Error: Invariant ([A-Za-z0-9_!]+) is violated.*/\1/p; s/^Error: Action property ([A-Za-z0-9_!]+) is violated.*/\1/p; s/^Error: Temporal property ([A-Za-z0-9_!]+) (is |was )?violated.*/\1/p' "$log" | head -1)"
    if [ "$status" -eq 0 ] && grep -q 'No error has been found' "$log"; then
        outcome=pass
    elif [ -n "$violated" ]; then
        outcome=violation
    elif grep -qE '^Error: Temporal properties were violated' "$log"; then
        outcome=violation
        # TLC does not name the property; it is unambiguous when one is listed.
        local props; props="$(listed_names "$cfg" PROPERTY)"
        if [ "$(count_lines "$props")" -eq 1 ]; then violated="$props"; else violated="(temporal)"; fi
    elif grep -qE '^Error: Deadlock reached' "$log"; then
        outcome=deadlock
    else
        outcome=error
    fi
    read -r generated distinct <<<"$(sed -nE 's/^([0-9,]+) states generated, ([0-9,]+) distinct states found.*/\1 \2/p' "$log" | tail -1 | tr -d ',')"
    depth="$(sed -nE 's/^The depth of the complete state graph search is ([0-9]+).*/\1/p' "$log" | tail -1)"

    local ok=false
    if [ "$expected" = pass ] && [ "$outcome" = pass ]; then ok=true; fi
    if [ "$expected" = violation ] && [ "$outcome" = violation ]; then
        if [ "$C_EXPECT" = "-" ] || [ "$C_EXPECT" = "$violated" ]; then ok=true; fi
    fi

    local keep_log="" keep_cex=""
    if [ -n "$ARTIFACTS" ]; then
        keep_log="${ARTIFACTS}/${id}.log"; cp "$log" "$keep_log"
        if [ -s "$cex" ]; then keep_cex="${ARTIFACTS}/${id}.counterexample.json"; cp "$cex" "$keep_cex"; fi
    fi

    {
        printf '{"id":%s,"model":%s,"section":%s,"tier":%s,"kind":%s,' \
            "$(json_str "$id")" "$(json_str "$C_MODEL")" "$(json_str "$C_SECTION")" \
            "$(json_str "$C_TIER")" "$(json_str "$C_KIND")"
        printf '"spec":%s,"cfgs":%s,"expected":%s,"expected_property":%s,"outcome":%s,"ok":%s,' \
            "$(json_str "$spec")" "$(json_str "$C_CFGS")" "$(json_str "$expected")" \
            "$(json_val "$C_EXPECT")" "$(json_str "$outcome")" "$ok"
        printf '"violated":%s,"states_generated":%s,"distinct_states":%s,"depth":%s,' \
            "$(json_val "$violated")" "$(json_val "$generated")" "$(json_val "$distinct")" "$(json_val "$depth")"
        printf '"wall_seconds":%s,"tlc_exit":%s,"workers":%s,"log":%s,"counterexample":%s}\n' \
            "$wall" "$status" "$(json_str "$workers")" "$(json_val "$keep_log")" "$(json_val "$keep_cex")"
    } > "${SESSION}/results/${id}.json" || {
        printf 'FAIL  %-9s %-58s could not write its result record\n' "$C_TIER" "$id"
        return 1
    }

    local detail="${distinct:-?} distinct states, depth ${depth:-?}, ${wall}s"
    if [ "$ok" = true ]; then
        if [ "$expected" = pass ]; then
            printf 'PASS  %-9s %-58s %s\n' "$C_TIER" "$id" "$detail"
        else
            printf 'OK    %-9s %-58s violated %s (%s)\n' "$C_TIER" "$id" "$violated" "$detail"
        fi
        rm -rf "$dir"
        return 0
    fi
    local why
    case "$expected/$outcome" in
    pass/violation) why="violated ${violated}" ;;
    violation/pass) why="expected a violation, but TLC passed" ;;
    violation/violation) why="violated ${violated}, expected ${C_EXPECT}" ;;
    *) why="TLC ${outcome} (exit ${status}; spec or config error?)" ;;
    esac
    printf 'FAIL  %-9s %-58s %s (%s)\n' "$C_TIER" "$id" "$why" "$detail"
    rm -rf "${dir}/states"
    echo "$id" >> "${SESSION}/failed"
    return 1
}

record_error() { # $1 = id, $2 = message
    new_session
    printf '{"id":%s,"outcome":"error","ok":false,"message":%s}\n' "$(json_str "$1")" "$(json_str "$2")" \
        > "${SESSION}/results/$1.json"
    echo "$1" >> "${SESSION}/failed"
    echo "FAIL  $1: $2"
}

# Print the TLC output tail of every failed check from this session.
report_failures() {
    [ -f "${SESSION}/failed" ] || return 0
    local id log
    while IFS= read -r id; do
        log="$(ls -d "${SESSION}/${id}".*/tlc.log 2>/dev/null | head -1)"
        [ -n "$log" ] || continue
        echo "----- ${id}: TLC output (last 80 lines) -----"
        tail -n 80 "$log"
        echo "----- end ${id} -----"
    done < "${SESSION}/failed"
}

# run_batch <workers> <ids...>: sequential when JOBS=1 or workers=auto,
# otherwise JOBS concurrent TLC processes with the given worker count each.
run_batch() {
    local workers="$1"; shift
    [ $# -gt 0 ] || return 0
    plan "$@"
    local before=0; [ -f "${SESSION}/failed" ] && before="$(wc -l < "${SESSION}/failed")"
    local id status=0
    if [ "$workers" = auto ] || [ "$JOBS" -le 1 ] || [ $# -eq 1 ]; then
        for id in "$@"; do run_check "$id" "$workers" || status=1; done
    else
        printf '%s\n' "$@" | TLA_SESSION="$SESSION" TLA_JOBS="$JOBS" TLA_VERBOSE=0 TLA_ARTIFACTS="$ARTIFACTS" \
            xargs -P "$JOBS" -I{} bash "${SCRIPT_DIR}/$(basename "${BASH_SOURCE[0]}")" __one {} "$workers"
    fi
    # A check that wrote no result record (a worker that could not start, or
    # a record that could not be written) did not pass.
    for id in "$@"; do
        [ -s "${SESSION}/results/${id}.json" ] || {
            echo "${id}: no result (check did not run or its result was not written)" >> "${SESSION}/failed"
            status=1
        }
    done
    local after=0; [ -f "${SESSION}/failed" ] && after="$(wc -l < "${SESSION}/failed")"
    [ "$status" -eq 0 ] && [ "$after" -eq "$before" ]
}

ids_where() { # awk condition over (id model section tier kind ...) columns
    enumerate | awk -F'\t' "$1"' {print $1}'
}

run_tier() {
    case " $TIERS " in *" $1 "*) ;; *) echo "tla-check: unknown tier '$1' ($TIERS)" >&2; return 1 ;; esac
    local ids; ids="$(ids_where "\$4 == \"$1\"")"
    [ -n "$ids" ] || { echo "tla-check: no checks in tier '$1'" >&2; return 1; }
    echo "== tier ${1}"
    # shellcheck disable=SC2086
    if [ "$1" = fast ]; then run_batch 1 $ids; else run_batch auto $ids; fi
}

run_negative() {
    local ids; ids="$(ids_where '$5 == "mutant" && $4 == "negative"')"
    [ -n "$ids" ] || { echo "tla-check: no mutants found" >&2; return 1; }
    echo "== mutants (each must fail on a named invariant or property)"
    # shellcheck disable=SC2086
    run_batch 1 $ids
}

# --- SANY smoke -------------------------------------------------------------------

run_smoke() {
    echo "== SANY parse"
    local dir files out fail=0
    for dir in $(all_modules | sed 's|/[^/]*$||' | sort -u); do
        files="$(cd "$dir" && ls *.tla | grep -v '_TTrace_')"
        # SANY exits 0 on semantic errors when given several files; read its report.
        # shellcheck disable=SC2086
        out="$(cd "$dir" && "$TLA_JAVA" -cp "${TLA2TOOLS}:${COMMUNITY_MODULES}" tla2sany.SANY $files 2>&1)"
        if [ $? -ne 0 ] || echo "$out" | grep -qE '^\*\*\* Errors:|Parse Error|Fatal errors|Cannot find source file'; then
            echo "FAIL  SANY ${dir}"; echo "$out" | grep -vE '^(Parsing|Semantic processing|Linting) ' | tail -n 40
            fail=1
        else
            echo "PASS  SANY ${dir} ($(echo $files | wc -w | tr -d ' ') modules)"
        fi
    done
    return "$fail"
}

# --- trace validation ----------------------------------------------------------------

# trace <TraceModel> <files...>: replay NDJSON files through a Trace* module's
# positive section. Live raft and transaction traces have their own Make
# targets (tla-trace-raft, tla-trace-txn) that filter and segment first.
run_trace() {
    local model="${1:?usage: tla-check.sh trace <TraceModel> <file.ndjson>...}"; shift
    [ $# -gt 0 ] || { echo "tla-check: trace needs at least one NDJSON file" >&2; return 1; }
    local cfg spec out status=0 f outcome
    cfg="$(config_path "$model")" || return 1
    spec="$(find_module "$model")"
    new_session
    out="$(bash "${SCRIPT_DIR}/tla-validate-trace.sh" -S -p 1 -s "$spec" -c "$cfg" "$@" 2>&1)" || status=$?
    echo "$out"
    for f in "$@"; do
        outcome=error
        echo "$out" | grep -qxF "PASS ${f}" && outcome=pass
        echo "$out" | grep -qxF "FAIL ${f}" && outcome=fail
        printf '{"id":%s,"model":%s,"section":"positive","tier":"trace","kind":"trace","trace_file":%s,"expected":"pass","outcome":%s,"ok":%s}\n' \
            "$(json_str "${model}:$(basename "$f")")" "$(json_str "$model")" "$(json_str "$f")" \
            "$(json_str "$outcome")" "$([ "$outcome" = pass ] && echo true || echo false)" \
            > "${SESSION}/results/${model}.$(basename "$f").json"
    done
    return "$status"
}

# config <check-id>: extract the section to specs/tla/.generated/config/<id>.cfg
# (written atomically) and print the path. Used by the live trace Make targets.
config_path() {
    resolve_check "$1" || return 1
    mkdir -p "${GEN_DIR}/config"
    local out="${GEN_DIR}/config/$1.cfg" tmp
    tmp="$(mktemp "${GEN_DIR}/config/.$1.XXXXXX")"
    extract_section "$C_CFGS" "$C_SECTION" "$tmp" || { rm -f "$tmp"; return 1; }
    mv -f "$tmp" "$out"
    echo "${ZIG_DIR}/${out}"
}

# --- audit -------------------------------------------------------------------------

run_audit() {
    local fail=0 cfgs model sec body names tier spec
    echo "== tla-audit: ${SPEC_ROOT}"

    # 1. Module names must be unique; the dispatcher resolves modules by name.
    local dups
    dups="$(all_modules | sed 's|.*/||' | sort | uniq -d)"
    if [ -n "$dups" ]; then
        echo "FAIL: duplicate module names:"; echo "$dups" | sed 's/^/   /'; fail=1
    else
        echo "-- module names are unique"
    fi

    # 2. Every .cfgs has a sibling module; every spec= module exists.
    while IFS= read -r cfgs; do
        [ -f "${cfgs%.cfgs}.tla" ] || { echo "FAIL: ${cfgs} has no sibling $(basename "${cfgs%.cfgs}").tla"; fail=1; }
    done < <(all_cfgs)
    while IFS=$'\t' read -r _ model sec tier _ spec _ cfgs; do
        [ -n "$(find_module "$spec")" ] || { echo "FAIL: ${model}:${sec} names spec=${spec}, which does not exist"; fail=1; }
    done < <(enumerate)

    # 3. Non-mutant sections need a known tier, or they never run; mutants
    #    may only opt into heavy.
    local untiered=0
    while IFS=$'\t' read -r _ model sec tier kind _; do
        case "$kind" in
        positive)
            case " $TIERS " in
            *" $tier "*) ;;
            *) echo "FAIL: ${model}:${sec} has tier '${tier}' (expected one of: ${TIERS})"; untiered=$((untiered + 1)); fail=1 ;;
            esac ;;
        mutant)
            case "$tier" in
            negative|heavy) ;;
            *) echo "FAIL: ${model}:${sec} is a mutant with tier '${tier}' (only tier=heavy is allowed)"; untiered=$((untiered + 1)); fail=1 ;;
            esac ;;
        esac
    done < <(enumerate)
    [ "$untiered" -eq 0 ] && echo "-- every section has a valid tier"

    # 4. Mutants should pin one named invariant or property (warning only).
    local broad=()
    while IFS=$'\t' read -r id model sec _ kind _ expect cfgs; do
        [ "$kind" = mutant ] || continue
        [ "$expect" != "-" ] && continue
        body="$(mktemp)"; extract_section "$cfgs" "$sec" "$body" 2>/dev/null
        names="$( { listed_names "$body" INVARIANT; listed_names "$body" PROPERTY; } | grep -vx 'TypeOK' | sort -u)"
        rm -f "$body"
        if [ "$(count_lines "$names")" -ne 1 ] || [ "$names" = Safety ]; then
            broad+=("${id} ($(echo $names | tr ' ' ','))")
        fi
    done < <(enumerate)
    if [ "${#broad[@]}" -gt 0 ]; then
        echo "-- WARN: ${#broad[@]} mutant(s) do not pin a single named invariant/property:"
        printf '   %s\n' "${broad[@]}"
    else
        echo "-- every mutant pins one named invariant/property"
    fi

    # 5. Leftover TLC artifacts next to specs.
    local ttrace
    ttrace="$(find "$SPEC_ROOT" \( -name '*_TTrace_*.tla' -o -name '*_TTrace_*.bin' -o -type d -name states \) -not -path '*/.generated/*' | sort)"
    if [ -n "$ttrace" ]; then
        echo "FAIL: leftover TLC artifacts (run 'make tla-clean'):"; echo "$ttrace" | sed 's/^/   /'; fail=1
    else
        echo "-- no TLC artifacts next to specs"
    fi

    # 6. Every Buggy* constant is enabled by some section.
    local unexercised=0 spec_file dir consts const
    while IFS= read -r spec_file; do
        case "$(basename "$spec_file")" in Trace*) continue ;; esac
        dir="$(dirname "$spec_file")"
        consts="$(awk '/^CONSTANTS?([[:space:]]|$)/{inblock=1} inblock{line=$0; sub(/\\\*.*$/, "", line); print line; if (line !~ /,[[:space:]]*$/ && line !~ /^CONSTANTS?[[:space:]]*$/) inblock=0}' "$spec_file" \
            | grep -oE 'Buggy[A-Za-z0-9]+' | sort -u)"
        for const in $consts; do
            if ! grep -qE "${const}[[:space:]]*=[[:space:]]*TRUE" "$dir"/*.cfgs 2>/dev/null; then
                echo "FAIL: $(basename "$spec_file"): ${const} is not enabled by any section"
                unexercised=$((unexercised + 1)); fail=1
            fi
        done
    done < <(all_modules)
    [ "$unexercised" -eq 0 ] && echo "-- every Buggy* constant has an enabling section"

    if [ "$fail" -ne 0 ]; then echo "== tla-audit: FAILED"; return 1; fi
    echo "== tla-audit: OK"
}

run_clean() {
    rm -rf "$GEN_DIR" "${SPEC_ROOT}/states" states
    find "$SPEC_ROOT" \( -name '*_TTrace_*.tla' -o -name '*_TTrace_*.bin' \) -delete
    find "$SPEC_ROOT" -type d -name states -prune -exec rm -rf {} +
}

# --- commands ------------------------------------------------------------------------

# summary <label> [status]: one-line verdict for the session. OK needs at least
# one planned check, a result record with "ok":true for every planned check,
# and a zero status from the steps that selected them.
summary() {
    local total=0 id line bad=()
    report_failures
    if [ -n "$SESSION" ] && [ -f "${SESSION}/planned" ]; then
        while IFS= read -r id; do
            total=$((total + 1))
            grep -q '"ok":true' "${SESSION}/results/${id}.json" 2>/dev/null || bad+=("$id")
        done < <(sort -u "${SESSION}/planned")
    fi
    if [ "$total" -eq 0 ]; then echo "== $1: FAILED (no checks were run)"; return 1; fi
    if [ "${#bad[@]}" -eq 0 ]; then
        if [ "${2:-0}" -eq 0 ]; then echo "== $1: OK (${total} checks)"; return 0; fi
        echo "== $1: FAILED (${total} checks passed, but a selection step failed; see above)"; return 1
    fi
    echo "== $1: FAILED (${#bad[@]} of ${total} checks):"
    for id in "${bad[@]}"; do
        line="$(grep -E "^${id}(:|\$)" "${SESSION}/failed" 2>/dev/null | head -1)"
        echo "   ${line:-${id}: no passing result record}"
    done
    return 1
}

case "$CMD" in
gate)
    run_audit || exit 1
    run_smoke || exit 1
    new_session
    rc=0
    run_tier core || rc=1; run_tier fast || rc=1; run_negative || rc=1; run_tier heavy || rc=1
    summary "tla-check gate" "$rc"
    ;;
quick)
    run_audit || exit 1
    run_smoke || exit 1
    new_session
    rc=0
    run_tier core || rc=1; run_tier fast || rc=1; run_negative || rc=1
    summary "tla-check quick" "$rc"
    ;;
tier)
    rc=0
    run_tier "${ARGS[0]:?usage: tla-check.sh tier <core|fast|heavy|manual>}" || rc=1
    summary "tier ${ARGS[0]}" "$rc"
    ;;
run)
    [ "${#ARGS[@]}" -gt 0 ] || { echo "usage: tla-check.sh run <check-id>..." >&2; exit 2; }
    rc=0
    run_batch auto "${ARGS[@]}" || rc=1
    summary "run" "$rc"
    ;;
negative) rc=0; run_negative || rc=1; summary "mutants" "$rc" ;;
smoke)    run_smoke ;;
audit)    run_audit ;;
list)
    if [ "${ARGS[0]:-}" = --tsv ]; then
        printf 'id\tmodel\tsection\ttier\tkind\tspec\texpect\tcfgs\n'; enumerate
    else
        enumerate | awk -F'\t' '{printf "%-9s %s\n", $4, $1}' | sort
    fi
    ;;
config)   config_path "${ARGS[0]:?usage: tla-check.sh config <check-id>}" ;;
trace)    run_trace "${ARGS[@]}" ;;
clean)    run_clean ;;
__one)    # internal: one check inside a parallel batch
    SESSION="${TLA_SESSION:?}"; trap - EXIT
    run_check "${ARGS[0]}" "${ARGS[1]:-1}"; exit 0
    ;;
''|-h|--help|help) usage; [ -n "$CMD" ] ;;
*) echo "tla-check: unknown command '$CMD'" >&2; usage >&2; exit 2 ;;
esac
