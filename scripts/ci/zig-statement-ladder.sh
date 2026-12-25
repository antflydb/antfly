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

# Exercise one disposable local build through progressively more expensive gates.
set -euo pipefail
stage=${1:-medium}
if [[ $# -gt 1 ]] || ! [[ "$stage" =~ ^(component|small|medium|isolation|recovery|topology|release)$ ]]; then
    echo "usage: $0 [component|small|medium|isolation|recovery|topology|release]" >&2
    exit 2
fi
cd "$(dirname "$0")/../../zig"
targets=(antfly-placement-planner-test antfly-statement-frontier-test antfly-data-runtime-test antfly-statement-admission-test antfly-api-ranked-cohort-test antfly-api-retained-snapshot-test antfly-statement-apply-test quepaxa-mounted-table-test quepaxa-hidden-fk-placement-test)
if [[ "$stage" != component ]]; then
    targets+=(antfly)
fi
# Keep the broad storage suite out of the short feedback stages.
release_checks=()
if [[ "$stage" == release ]]; then
    targets+=(antfly-cold-split-test history-resolution-routed-test opaque-read-session-test
        "-Dstorage-owner-source-test-filter=owner descriptor admission")
    release_checks+=(
        "storage io reservations cancel queued search and return racing permits"
        "opaque read session ranked reader survives publication across the compiled boundary"
        "opaque read session document reader crosses native owner and retires bounded windows"
        "opaque read session relational snapshot pages retain exact values after close"
        "owner descriptor admission reuses a split source and reopens its persisted namespace"
        "owner descriptor admission refreshes stale point captures once before execution"
        "dense replacement publishes a vector acknowledged after its build snapshot"
        "DB query snapshot activates for public single-dense request envelopes"
        "dense bulk-ingest populates primary ordinal pages for identical pinned sources only"
        "dense scoped snapshot keeps two tenant rankings across physical publication"
    )
fi
mkdir -p .zig-cache
reports=$(mktemp -d "$PWD/.zig-cache/statement-ladder.XXXXXXXX")
echo "Statement qualification reports in $reports"
# Include the root "server" test so Zig discovers the listener regressions.
# Use a separate invocation to keep the other suites' filters unchanged.
if [[ "$stage" == release ]]; then
    # Exercise unfiltered recovery and scheduler suites before fault injection.
    zig build lib-raft-test antfly-raft-snapshot-publication-test \
        -Dstatement-timeline=fresh -Dstatement-terminal-trace=true \
        -Dstrip=true -j1 --summary all 2>&1 | tee "$reports/recovery.log"
    zig build lib-httpx-test -Dtest-filter=server -Dstrip=true -j1 --summary all 2>&1 | tee "$reports/listeners.log"
fi
zig build "${targets[@]}" \
    -Dtest-filter="remote routing point reads" \
    -Dtest-filter="protocol preflight" \
    -Dtest-filter="system catalog read peer routing retains healthy relocation views" \
    -Dtest-filter="data runtime background worker capacity" \
    -Dtest-filter="published Raft prefix survives driver contention" \
    -Dtest-filter="data raft read safety barrier" \
    -Dtest-filter="data raft immutable image prefix" \
    -Dtest-filter="apply rw lock VOPR ordered worker" \
    -Dtest-filter="lsm backend ordered late publication" \
    -Dstatement-timeline=fresh -Dstatement-terminal-trace=true -Dstrip=true -j1 2>&1 | tee "$reports/component.log"
# Some test owners permit empty filters. A renamed or moved regression
# must not silently remove a release gate.
for required in \
    ${release_checks[@]+"${release_checks[@]}"} \
    "placement planner counts established voters outside an incremental planning pass" \
    "metadata raft apply store statement frontier rejects stale proposals and survives cold open" \
    "native Raft return cutover atomically replaces placement and survives a snapshot" \
    "remote routing point reads retain restore identity and share a virtual deadline clock" \
    "system catalog read peer routing retains healthy relocation views across publication and invalidation" \
    "data runtime background worker capacity is reserved and closes with its owner" \
    "rejects an advanced physical interval before apply" \
    "distributed txn propagates one absolute deadline through ambiguous decision recovery" \
    "pre-decision group admission releases its waiter on cancellation and borrowed clock expiry" \
    "distributed txn acknowledgement windows join owner checks before BEGIN" \
    "distributed txn acknowledgement windows require exact metadata admission for cached placement" \
    "distributed txn acknowledgement windows batch only proven followers and preserve recovery debt" \
    "distributed txn acknowledgement windows bind writes and rediscover an unavailable abort follower" \
    "retained read client search cohort bounds recovery fanout independently of hint hash" \
    "retained read client search cohort binds participant readback to transaction, table, destination and live deadline" \
    "retained read client search cohort cold sort only defers ordinary published warmup" \
    "retained read client search cohort preserves participant catalog revision and guarded observations" \
    "retained read client search cohort confirms a newer pinned activation against the same authority" \
    "retained read client search cohort rediscovers missing leaders only before capture" \
    "retained read client search cohort participant binds the post-quorum prefix" \
    "retained read client search cohort bounds cold admission without retrying ambiguous writes" \
    "retained read client admission retries require an exact unpublished owner rejection" \
    "retained read client preserves canonical admission, normalization and graph failures without replay" \
    "frozen proof never waits for apply owner" \
    "statement protocol preflight shares one authoritative route per roster" \
    "recovery rejects busy driver before catalog discovery" \
    "ordered worker drains overlapping readers without blocking driver" \
    "ordered late publication contention preserves the staged batch before WAL" \
    "docstore statement timeline skips retired votes and rejects a missing head" \
    "docstore statement timeline bounds resolution scans to one transaction" \
    "docstore statement timeline reserves and resolves with real transaction intents" \
    "published Raft prefix survives driver contention but not leader or mount loss" \
    "data raft read safety barrier releases canceled decision readback" \
    "data raft read safety barrier excludes persisted but uninstalled snapshots" \
    "recovers a completed cursor without another callback" \
    "recovers through a delayed completed prefix" \
    "restarts every completion phase from durable state" \
    "isolates transient owner admission from healthy windows" \
    "aligns sparse logical windows in bounded waves" \
    "aggregation completeness over pinned ranked rows only scans uncovered histogram ranges" \
    "aggregation completeness over pinned ranked rows reclaims temporal wire scratch before delivery" \
    "aggregation completeness preserves global ranked scores and metrics after writes to two fenced owners" \
    "joins physical windows before interval validation" \
    "cold coordinator rejects a partial batch and recovers one instant" \
    "QuePaxa routed rows survive a linked owner restart" \
    "QuePaxa mounted baseline checks exact prefix and recovers a lost protocol response" \
    "QuePaxa two mounted groups expire an orphaned prepare after coordinator replacement" \
    "QuePaxa two mounted groups recover a decision after coordinator replacement" \
    "QuePaxa shard work transfers between voters after a durable statement drain" \
    "statement decision protocol preflight reuses votes only across same-owner progress"; do
    # The test runner prints warnings between the header and the result.
    if ! awk -v required="$required" '
        /^[0-9]+\/[0-9]+ / { selected = index($0, required "...") > 0 }
        selected && ($0 == "OK" || /\.\.\.OK$/) { passed = 1 }
        selected && /^(FAIL|SKIP)/ { selected = 0 }
        END { exit !passed }
    ' "$reports/component.log"; then
        echo "Missing passing component regression: $required" >&2
        exit 1
    fi
done
[[ "$stage" != component ]] || exit 0

unset ANTFLY_HOURLY_MEMORY_TRACE ANTFLY_HOURLY_RECOVER_BIN ANTFLY_STATEFUL_URL ANTFLY_SERVERLESS_URL ANTFLY_STATEMENT_PHASES \
    ANTFLY_TEST_PARK_ORDERED_COMMIT ANTFLY_TEST_PARK_ORDERED_PROJECTION \
    ANTFLY_BENCH_WRITE_STALL_TRACE ANTFLY_HOURLY_STRESS_REPEAT \
    ANTFLY_HOURLY_STRESS_READERS ANTFLY_HOURLY_CRASH_DECISION \
    ANTFLY_HOURLY_BATCHES ANTFLY_HOURLY_PENDING ANTFLY_HOURLY_RESOURCES
export ANTFLY_BIN="$PWD/zig-out/bin/antfly" \
    ANTFLY_E2E_STATEFUL_RAFT=1 ANTFLY_E2E_DISABLE_PROCESS_REUSE=1 \
    ANTFLY_HOURLY_ACTIVATION_SCAN=fresh ANTFLY_HOURLY_TIMELINE_TABLE=hourly_activation \
    ANTFLY_HOURLY_FORCE_SCAN=1 ANTFLY_HOURLY_RETIREMENT=1
[[ -x "$ANTFLY_BIN" ]]
runner=(uv run --project e2e/antfly python)
if [[ -n "${ANTFLY_TEST_PYTHON:-}" ]]; then
    runner=("$ANTFLY_TEST_PYTHON")
fi
run_case() {
    local report="$reports/$2.xml"
    "${runner[@]}" -m pytest -qs --junitxml="$report" \
        "e2e/antfly/${3:-test_hourly_statement}.py::$1"
    "${runner[@]}" - "$report" <<'PY'
import sys
import xml.etree.ElementTree as ET

cases = ET.parse(sys.argv[1]).findall(".//testcase")
if len(cases) != 1 or cases[0].find("skipped") is not None:
    sys.exit("Expected exactly one executed workload")
PY
}
run_profile() {
    run_case "test_hourly_statement_versions[$1]" "${2:-$1}"
}
for retry in False True; do
    run_case "test_split_ack_fault_tracks_the_observed_write[$retry]" "seal-retry-$retry" test_hourly_split
done
run_case test_hourly_admission_timeout_accounting timeout-accounting
run_case test_fence_profile_distinguishes_contention_and_rejects_partial_traces fence-profile
run_case test_storage_charges_exclude_other_metrics_and_labels storage-charges
run_profile stress-small
[[ "$stage" != small ]] || exit 0
run_profile stress-medium
# Require real post-seal handoff and drain every multi-shard decision.
# The one-row freshness probe falls outside retirement trace accounting.
(
    export ANTFLY_STATEMENT_PHASES=1 ANTFLY_COMPARISON_ARM=fresh \
        ANTFLY_COMPARISON_SIZE=small ANTFLY_COMPARISON_WORKLOAD=isolated \
        ANTFLY_READER_PERIOD_MS=0 ANTFLY_COMPARISON_REPORT="$reports/handoff.json"
    run_case test_hourly_comparison handoff test_hourly_comparison
)
[[ "$stage" != medium ]] || exit 0
# Each pause is confined to one disposable fixture. The sibling must
# finish its writes, read barriers and aggregations before release.
ANTFLY_LOG_FLIGHT_RECORDER=1 ANTFLY_TEST_PARK_ORDERED_COMMIT=1 run_case test_ordered_storage_managed_isolation isolation-commit
ANTFLY_LOG_FLIGHT_RECORDER=1 ANTFLY_TEST_PARK_ORDERED_PROJECTION=1 run_case test_ordered_storage_managed_isolation isolation-projection
# Probe empty-table activation independently of crash delivery. Preserve
# failures on both the continuous and ordinary setup polling paths.
run_profile activation-0-4-0
run_profile activation_paced-0-4-0
run_profile restart_indexed-960-4-8
# Run identical cross-coordinator token and cold-read checks on both engines.
# Keep Raft-only fixture settings out of the QuePaxa subprocesses.
(
    unset ANTFLY_E2E_METADATA_BIN ANTFLY_E2E_DATA_BIN ANTFLY_CLI_BIN \
        ANTFLY_E2E_STATEFUL_RAFT ANTFLY_HOURLY_TIMELINE_TABLE
    unset ANTFLY_E2E_QUEPAXA
    run_case test_raft_hourly_activation raft-voters test_mounted_statement
    ANTFLY_E2E_QUEPAXA=1 run_case test_mounted_hourly_activation mounted test_mounted_statement
)
[[ "$stage" != isolation ]] || exit 0
# Require read-your-writes from a durable proposal through live rotations
# and after losing the process before delivery. Never replay the mutation.
for phase in live restart; do
    ANTFLY_COMPARISON_ARM=fresh run_case "test_hourly_decision_floor[$phase]" "proposal-$phase" test_hourly_comparison
done
# Constrain crash injection to a disposable tagged fixture. Require proof
# of the exact cut and recovery even if pytest selects a passing control.
for cut in prepare commit seal; do
    export ANTFLY_HOURLY_CRASH_DECISION="$cut"
    run_profile tagged-960-4-10 "recovery-$cut" | tee "$reports/recovery-$cut.log"
    grep -Fq "hourly crash after $cut recovered without resubmission" "$reports/recovery-$cut.log"
done
unset ANTFLY_HOURLY_CRASH_DECISION
[[ "$stage" != recovery ]] || exit 0
# Every role must run the qualified artifact. Require the individual
# fault variants by name so a narrowed parameter list fails the gate.
(
    unset ANTFLY_E2E_METADATA_BIN ANTFLY_E2E_DATA_BIN ANTFLY_CLI_BIN \
        ANTFLY_E2E_STATEFUL_RAFT ANTFLY_E2E_QUEPAXA
    ANTFLY_E2E_QUEPAXA=1 run_case test_disjoint_hourly_activation disjoint test_mounted_statement
    for cut in commit prepare proposal lost_ack; do
        ANTFLY_E2E_QUEPAXA=1 run_case "test_disjoint_completion[$cut-three_by_three_backup_cluster0-transaction_resolve]" "disjoint-$cut" test_hourly_participant_loss
    done
    for action in owner_replacement restore_forks_timeline catalog_activation; do
        run_case "test_hourly_$action" "$action" test_hourly_failover
    done
    run_case 'test_hourly_remote_proposal[transaction_resolve]' remote-proposal test_hourly_participant_loss
    run_case 'test_hourly_lost_receipt_proposal[transaction_resolve]' lost-receipt-proposal test_hourly_participant_loss
    run_case 'test_hourly_committed_participant_loss[transaction_resolve]' participant-loss test_hourly_participant_loss
    for split in \
        'activated_raft_split[distributed]' 'activated_raft_split[individual]' \
        'signed_split_rollback[split_freeze]' \
        'split_copy_overtaken[same-split_advance]' 'split_copy_overtaken[election-split_advance]' \
        'split_successor_reply_loss[split_lost_successor]' \
        'split_completion_rediscovery[split_ack]' \
        'split_metadata_decision_recovery[split_decision]' \
        'split_metadata_freeze_recovery[split_freeze_election]' \
        'split_outstanding_commit[transaction_resolve]'; do
        # A direct listener refusal needs the node logs after cluster teardown.
        ANTFLY_E2E_PRESERVE_ROOT_ON_FAILURE=1 run_case "test_hourly_$split" "$split" test_hourly_split
    done
)
[[ "$stage" == release ]] || exit 0
export ANTFLY_HOURLY_BATCHES=1200 ANTFLY_HOURLY_RESOURCES=1
run_profile distributed-120000-16-20
