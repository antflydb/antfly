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
requested=${1:-medium}
if [[ $# -gt 1 ]] || ! [[ "$requested" =~ ^(component|small|medium|isolation|recovery|topology|release|release-components)$ ]]; then
    echo "usage: $0 [component|small|medium|isolation|recovery|topology|release|release-components]" >&2
    exit 2
fi
# A resumable run needs the identical release inventory and instrumented CLI.
# Only the explicit release-components argument can stop at this boundary.
stage="$requested"
if [[ "$requested" == release-components ]]; then
    stage=release
fi
cd "$(dirname "$0")/../../zig"
build=(python3 tools/run_bounded_zig_build.py -- build -Dlocal-inference=false)
# Keep developer benchmark controls and fault markers out of the
# component executables as well as the later server processes. Only
# individual cases below opt into delays or alternate diagnostics.
for key in "${!ANTFLY_EXPERIMENT_@}" "${!ANTFLY_BENCH_@}" "${!ANTFLY_STATEMENT_@}" \
    "${!ANTFLY_HOURLY_@}" "${!ANTFLY_COMPARISON_@}"; do
    unset "$key"
done
unset ANTFLY_E2E_DATA_CONTROL_TICK_MS
unset ANTFLY_TEST_UNAVAILABLE_OCR_DECODER
unset ANTFLY_TEST_HOLD_MERGE_PAGE ANTFLY_TEST_INELIGIBLE_MERGE_PAGE ANTFLY_TEST_HOLD_MERGE_RECEIPT ANTFLY_TEST_STALE_MERGE_VECTOR
unset ANTFLY_TEST_DISABLE_DECISION_HANDOFF ANTFLY_TEST_LOSE_RETIREMENT_HINT \
    ANTFLY_TEST_HOLD_PARTICIPANT_RECOVERY ANTFLY_TEST_HOLD_COORDINATOR_SEAL \
    ANTFLY_TEST_PARK_ORDERED_COMMIT ANTFLY_TEST_PARK_ORDERED_CONTROL ANTFLY_TEST_PARK_ORDERED_ROWS ANTFLY_TEST_PARK_ORDERED_PROJECTION \
    ANTFLY_LOG_FLIGHT_RECORDER ANTFLY_SLOW_OPERATION_MS ANTFLY_READER_PERIOD_MS
targets=(antfly-api-internal-batch-outcome-test aggregation-plan-test completion-owner-admission-test antfly-metadata-storage-query-binding-test statement-admission-test antfly-placement-planner-test antfly-statement-frontier-test antfly-statement-frontier-worker-test antfly-statement-admission-test antfly-api-ranked-cohort-test antfly-api-retained-snapshot-test lib-api-distributed-query-availability-test antfly-statement-apply-test quepaxa-mounted-table-test quepaxa-hidden-fk-placement-test)
if [[ "$stage" != component ]]; then
    targets+=(antfly)
fi
# Keep the broad storage suite out of the short feedback stages.
release_checks=()
if [[ "$stage" == release ]]; then
    targets+=(antfly-statement-proof-scale-test antfly-native-raft-snapshot-test antfly-retained-graph-test antfly-retained-graph-db-test capi-cypher-test)
    targets+=(grepaf sparse-incarnation-test lite-query-reader-test lake-integration-test antfly-statement-timeline-test raft-mounted-batch-writer-test cypher-owner-readiness-test antfly-api-native-query-repository-test storage-vopr-runtime-test quepaxa-shard-http-test quepaxa-metadata-http-test quepaxa-successor-reconciliation-test source-vector-contract-test lite-reclamation-test antfly-cold-split-test history-resolution-routed-test history-resolution-owner-test opaque-read-session-test antfly-pooled-read-test
        antfly-system-catalog-projection-test antfly-standalone-privacy-binding-test cypher-cohort-domain-test
        antfly-api-graph-snapshot-test lib-api-graph-wire-test antfly-api-graph-scope-test
        docstore-row-heap-test antfly-common-secrets-test vector-migration-test antfly-graph-metric-contract-test
        graph-runtime-test antfly-common-test antfly-system-catalog-standalone-test
        antfly-storage-owner-source-test
        antfly-api-transactions-test source-admission-test antfly-metadata-sql-prepared-test antfly-metadata-graph-logical-test
        antfly-api-restore-jobs-test antfly-metadata-restore-staging-test antfly-rewrite-admission-contract-test
        antfly-standalone-staged-restore-test
        antfly-api-restore-owner-test antfly-api-mcp-auth-test antfly-native-fk-generation-test
        antfly-storage-db-restore-managed-test lite-protected-rows-test
        antfly-storage-portable-backup-test antfly-coverage-publication-test antfly-group-sources-test
        antfly-index-alias-test antfly-index-alias-catalog-test antfly-graph-resolver-activation-test
        antfly-storage-protection-test antfly-metadata-relational-topology-test
        vopr-engine-test production-cluster-baseline-vopr-test production-cluster-public-document-vopr-test
        production-cluster-join-split-vopr-test
        antfly-inference-gateway-test antfly-metadata-admission-proof-test
        runtime-error-identities-test api-kernel-abi-test antfly-api-artifact-http-test query-contract-test
        common-http-retained-io-test antfly-api-execution-budget-test
        history-control-entry-test changefeed-http-test antfly-usermgr-test
        antfly-storage-owner-test antfly-storage-owner-source-test antfly-storage-hot-standby-test
        antfly-api-index-maintenance-test antfly-index-alias-http-test antfly-sql-read-fence-test
        "-Dstorage-owner-test-filter=selected owner readiness compiled"
        "-Dstorage-owner-test-filter=opaque protected"
        "-Dstorage-owner-source-test-filter=owner descriptor admission"
        "-Dstorage-owner-source-test-filter=compiled timeline owner"
        "-Dstorage-owner-source-test-filter=source owner graph replay"
        "-Dstorage-owner-source-test-filter=committed owner apply"
        "-Dstorage-owner-source-test-filter=native index owner adapter executes fresh permission stages"
        "-Dstorage-owner-source-test-filter=provisioned batch lookup scan and query share one opaque live storage owner")
    targets+=(antfly-api-table-read-test antfly-sql-command-producer-test
        antfly-backup-stream-test backup-preflight-test lite-cmd-test)
    targets+=(functions-test antfly-api-sql-preparation-authority-test antfly-api-sql-native-cells-test antfly-sql-managed-relation-test)
    targets+=(antfly-metadata-scope-retirement-test antfly-row-filter-test antfly-managed-raft-proof-test antfly-storage-db-enrichment-test)
    targets+=(antfly-index-proof-recovery-test antfly-metadata-proof-policy-test antfly-schema-validation-publication-test antfly-catalog-contract-test)
    targets+=(quepaxa-wal-test)
    targets+=(antfly-native-reporter-recovery-test antfly-standalone-native-activation-test antfly-sql-transaction-lifecycle-test)
    targets+=(backup-coordinator-test restore-coordinator-test query-coordinator-test)
    release_checks+=(
        "backup bounds freeze retries and resets backoff only after progress"
        "cancellation and lease loss stop before any export"
        "incomplete and uncertain exports cannot publish"
        "uncertain publication remains fenced even without a cohort"
        "restore owner batches precede publication and parent acknowledgement precedes resolution"
        "unknown publication is reconciled from durable state even after cancellation"
        "restore defers cleanup until a durable cancellation and distinguishes rejected input"
        "a retired worker cannot perform another operation or save a cursor"
        "bounded resume keeps the verified prefix and resets a stale phase"
        "a failed publication window checkpoints only earlier receipts"
        "an unknown delivery after publication retries only the unconfirmed window"
        "restore scheduler parks unchanged proposals and pending rewrite passes"
        "a canceled lease cannot abandon activation or erase the published decision"
        "a failed attempt cancels target owners and records the terminal rejection"
        "denied checkpoints do not manufacture progress"
        "unknown worker and phase values fail before issuing an owner command"
        "graph table queries have one fresh-topology retry"
        "hosted and local exhaustion translate only their own retryable failures"
        "partial failure cannot switch a pinned snapshot or retry through revocation"
        "empty pages require a grant and retained pages require current policy"
        "a delivered page never consumes a second grant"
        "shard paging spends one budget and publishes only a complete plan"
        "empty domains and numeric counts keep their distinct merge contracts"
        "retained read client search cohort certifies catalog timeout only before a mounted BEGIN"
        "retained read client search cohort preserves a cold fence refusal only on internal admission expiry"
        "distributed txn preparation retries a recovering owner only inside the original read budget"
        "distributed txn topology admits online copy but fences freeze cancellation and stale epochs"
        "bound source admission only certifies stale catalog rejection before BEGIN"
        "QuePaxa HTTP read admission repairs a local vote that arrived before frozen capture"
        "wal replica state proves supersession only for a committed replacement at the exact index"
        "managed coordinator retries only writes proven to have no effect"
        "schema validation publication QuePaxa bootstrap binds the assignment and rejects older work after adoption"
        "schema validation publication retained query recipes bind exact primary text selection"
        "managed consensus snapshot preserves logical receipts and authenticates retained ciphertext copies"
        "encrypted full text scratch spills authenticated pages and rejects a damaged block"
        "encrypted full text scratch rejects replay after truncation and regrowth"
        "scratch storage seals atomic patches, protects appends and retires keys with leases"
        "scratch storage rejects same-byte replacements across metadata and data operations"
        "vector block scratch-only builds preserve disposable protection through reader reuse and repair"
        "enrolled source vector payloads retain scratch-only protection without a durable vector key"
        "protected directory text builder authenticates spill pages and pins replacement generations"
        "encrypted sparse scratch scores spill to authenticated file blocks"
        "encrypted full text scratch uses protected runs for root and named Lite builds after a cold reopen"
        "encrypted sparse scratch compacts and cold reopens directory and named Lite indexes"
        "backup preflight encrypted positional inventory uses the embedded companion and no archive scratch"
        "backup preflight plain and encrypted portable shards validate and publish without scratch"
        "lite restore staging authenticates promotion scratch before publishing the pinned export"
        "protected spill ordered single table retains typed binary projections"
        "protected spill joins wide hidden binary keys within a smaller transport budget"
        "protected spill retains matched flags for full outer join output"
        "protected spill streaming joins encrypt pages under a shared quota"
        "protected spill ordinary SQL spools encrypt before delivery under host and statement quotas"
        "protected spill rejects replay, swapped pages, truncation and partial edits to unauthenticated data"
        "protected spill scopes preserve quotas and isolate recycled shared run blocks"
        "protected spill default managers and scoped runs seal complete batches before dispatch"
        "SQL managed residual joins preserve same-key ties NULLs and empty sides under protected spill"
        "complete embedded database image restores validated range count without dense targets"
        "complete embedded database image restores an explicit zero range count"
        "producer readiness local receipt migration finishes graph admission before explicit idle returns"
        "producer readiness local receipt migration ignores a retired scheduler selection only"
        "producer readiness local receipt migration rescans a job moved behind the cursor"
        "producer readiness local receipt migration leaves unselected chunk and embedding coverage pending"
        "producer readiness local receipt migration grouped graph survives reopen and retires stale primary debt"
        "producer readiness local receipt migration mixed graph still repairs its document source"
        "grouped sources production reads the table identity without a writer"
        "producer readiness local receipt migration rejects retargeting a live grouped graph"
        "producer readiness local receipt migration fences implicit text inputs across grouped producer swaps"
        "multi-source consumers participate in generation routing and preserve source isolation"
        "index alias admission fences transitive group identity on retained graph inputs"
        "index alias admission binds grouped inputs across storage layouts and default text"
        "index alias standalone rejects live graph group replacement before publication"
        "index alias standalone snapshot install preserves swaps receipts and stale CAS fences"
        "target index reconciliation retries reparenting only after an authorized consumer retirement"
        "target index reconciliation leaves withdrawn siblings to full producer catch-up"
        "target index reconciliation propagates a second producer refusal from a retained sibling"
        "capi native close refreshes a stale runtime before stopping the open worker"
        "capi native close rejects new work on a stopped open worker"
        "capi resolver replacement public wait requires serving admission after catalog commit"
        "bounded Lite retirement admission is retryable while uncertain publication is not"
        "capi maintenance capacity stalls preserve primary and unknown decisions"
        "capi embedded graph capacity admission respects the write receipt"
        "document mutation revision directory admission resumes atomic pages and fences released writers"
        "managed directory key enrollment reopens after crash and rotates only the envelope"
        "protected owner-local statement pins survive SQL forks and release on failed admission"
        "SQL command producer native population read cancellation retains the parent command through cold and lost replies"
        "SQL command producer native cleanup preserves one bounded live budget and an expired fallback"
        "artifact graph expansion rechecks historical target producers and rejects filtered sources"
        "api http point lookup retries bounded local readiness races"
        "raft snapshot rewrap preserves another stage on cancellation and pins retained readers across retry"
        "artifact graph expansion pins membership and stored hits to the ranked shard generations"
        "artifact graph expansion stops canceled ranked and selected reads and preserves owner denials"
        "data runtime managed source worker issues its configured grant and retires after replica removal"
        "data runtime native reset generation two births a real owner under the current recovering Boot"
        "distributed txn external session purpose and delivery receipts survive cold recovery without ordinary commit"
        "graph projection routes reject a generation from a displaced page owner"
        "initial child root receipt requires enrollment across released Raft provision and release replay"
        "initial child root receipt requires enrollment current reporter and exact live placement"
        "provisioned routed searches keep the original role and both cancellation sources through group delivery"
        "relational integrity restore staging preserves digest-only retries without accepting missing native proofs"
        "remote metadata native report cache neutrality requires a verified report subtype"
        "retained graph statement cut binds protected membership to graph aliases and the live grant"
        "retained read client search cohort binds qualified list scores and rejects ambiguous weight names"
        "retained read client search cohort bounds authorized member vector counts and parent facets"
        "retained read client search cohort counts the same bounded sparse and dense member union as ranking"
        "retained read client search cohort keeps the authorized grouped reranker projection private"
        "retained read client search cohort keeps the row and artifact grants on remote MATCH anchors"
        "retained read client search cohort binds graph identity and reachability to the primary owner without incidental text"
        "retained read client search cohort skips a reachable rebuilding worker only before fresh admission"
        "storage.db snapshot admission proves a pristine grouped passage owner and rechecks its grants"
        "storage.db snapshot admission masks deleted parents before grouped passage statistics and expansion"
        "statement repair pins exact graph MATCH anchors and their row grant on the primary cut"
        "retained read client search cohort preserves filtered sparse graph seed grants on the owner wire"
        "retained read client search cohort only certifies exhausted single vector windows"
        "retained read client search cohort reserves one unambiguous text source beside a sparse list"
        "storage.db snapshot admission binds dense members and aggregation inputs to source grants"
        "storage.db snapshot admission binds named passage highlights and ancestors to one granted cut"
        "storage.db snapshot admission highlights only a pinned scalar member behind a partial projection"
        "storage.db snapshot admission binds primary graph membership before ordered paging"
        "storage.db snapshot admission binds sparse document embeddings to one producer and projection"
        "storage.db snapshot admission filters a named context ranking on the same primary cut"
        "storage.db snapshot admission cancels ranked and parent analyzer waits before releasing the writer"
        "published text query pins no readers after admission timeout or cancellation"
        "published text query pins highlight source on Lite"
        "published text query pins highlight source on LSM"
        "logical query primary lexical planning takes one analysis lease"
        "text search pins ranking and filter analysis before replay closes admission"
        "text search pins no secondary analyzer for empty or stored parent predicates"
        "text stats use postings when segment source is omitted"
        "match_all native doc values sort streams candidates without exact candidate cap"
        "storage.db snapshot admission pins context hydration on a live timeline without widening public reads"
        "storage.db snapshot admission pins sparse members and parent grants across replacement"
        "storage.db snapshot admission rechecks sparse source grants in mixed statement windows"
        "retained read client search cohort rechecks cancellation and standby tenure before native row and graph callbacks"
        "retained read client search cohort spends a distributed release once at synchronous delivery"
        "retained read client search cohort stops wire delivery after a blocked start or first write"
        "SQL native image attempts durably supersede an uninitialized reservation and reject prior UUID reuse"
        "SQL native initial foreign-key boot admission binds the unpublished reservation"
        "SQL native restore terminal delivery rejoins published job and exact irreversible image loss across cold reopen"
        "SQL relation boot proof binds actual process action reporter root and clean proof"
        "SQL relation lifetime native restore acceptance binds actual image position attempt and current initialized Boot"
        "typed internal query workers preserve identity generation validation and discard canceled unfenced replies"
        "artifact graph expansion retains earlier traversal grants through chained ranked inputs"
        "artifact graph expansion preserves a fusion denial across source cutover"
        "graph retrievers use the coordinator across groups and for a single published text owner"
        "QuePaxa voter WAL publication pins protected enrollment and the verified snapshot until selection"
        "file checkpoint preserves metadata snapshot encoding and authenticates the mapped payload"
        "file checkpoint preserves metadata snapshot cut and witness checks in streaming inspection"
        "file checkpoint preserves metadata snapshot authority across compacted and rebuilt catalog rewrap"
        "file checkpoint preserves metadata snapshot through interrupted compacted catalog voter rebuild"
        "SQL pgwire native metadata system catalog mutation distinguishes pre-dispatch rejection from an ambiguous response"
        "SQL pgwire native metadata RPC preserves explicit submission evidence"
        "backup preparation preserves interruption errors"
        "backup cohort admission waits for producer drain without advancing or replaying unknown outcomes"
        "backup cohort discovery pins the repository and plan across concurrent progress"
        "backup cohort recovery binds published owner seals and retained artifacts before reclamation"
        "backup cohort recovery binds published owner seals to the exact attempt marker for a public alias"
        "backup cohort ambiguous publication requires exact durable state without resubmission"
        "SQL command fence ordinary catalog DDL journals exact topology outcomes across cold replicas and eviction"
        "SQL scope retirement native admission retains exact outcomes and cancellation across cold standalone Raft and snapshot owners"
        "SQL scope retirement raced committed definition and topology commands preserve custody without blocking later entries"
        "SQL scope retirement native drainage fences new commands preserves completion and retains exact cold proof"
        "SQL scope retirement physical children borrow exact root custody without independent catalog publication"
        "SQL native generation retirement canonical fence survives repeated successor boots and rejects canceled or foreign history"
        "SQL native generation retirement cold loss evidence outlives public job expiry without deciding named custody"
        "SQL native generation retirement counted publication rejoins exact loss proof across cold verification"
        "QuePaxa data voter resumes selected snapshot after interrupted native install"
        "QuePaxa data voter resumes selected snapshot after interrupted protected staging"
        "managed relational range stream budgets predicate bytes and the complete encoded open"
        "owner descriptor admission blocks same-root publication until encrypted cursors close"
        "detached proof families preserve wire domains and reject substitution"
        "initial FK retirement ACK signature verifies frozen v0.3.12 receipt only for retained work"
        "initial child physical attestation verifies frozen v0.3.12 receipt only under historical policy"
        "initial child ML-DSA policy survives Raft snapshots and refuses rollback"
        "store root PQ migration pins authority across a released cancellation and its committed ACK"
        "store root PQ migration pins authority across released FK archive repair and fresh hybrid admission"
        "store root PQ migration pins authority for a released FK receipt across committed replay and cold reopen"
        "store root PQ migration pins authority across snapshot restore and refuses downgrade"
        "managed checkpoint proof floor survives standby replay and seed recovery"
        "managed cohort membership barriers bind the exact owner cut and both enrolled peers on a fresh private route"
        "managed checkpoint activation requires fresh approvals from every voter"
        "managed checkpoint proof rejects malformed and downgraded suites"
        "relational index publication authenticated owner ACKs persist both positions and reject stale authority without namespace churn"
        "relational index publication claim delivery splits actual target bytes and proves exact coverage"
        "relational index publication snapshot key registry requires the QuePaxa delivery decoder"
        "storage.hot_standby adopted primary preserves its WAL suffix across receiver restarts"
        "storage.hot_standby adopted primary rejects a substituted slot store and restarts after rewrap"
        "storage.hot_standby adopted primary rejects an unbound or nonterminal transfer"
        "storage.hot_standby lost switch receipt fences adoption until progress recovers"
        "raft model encrypted statement replacement requires the original applied cut through compacted replay and promotion"
        "raft model encrypted statement replacement probes every reader and limits loss to the confirmed drain"
        "raft model encrypted statement replacement validates missed writes against the original mounted route"
        "raft model encrypted statement replacement interrupts long suffix walks and rechecks at the cut"
        "MCP restore forwards destination policy alternatives and rejects unbound manifest pins"
        "native backup origin releases the encoded protected manifest before restore"
        "native backup origin releases a repair name if growing the repair list fails"
        "restore materialization streams a pinned manifest and preserves the last verified copy on interruption"
        "db native snapshot LEANN restore rejects source movement before sealing the receiver cut"
        "AFB2 native digest inventory accepts repeated entries and rejects conflicting generations"
        "restore owner verified decoder stages vectors from a pinned logical archive as ciphertext"
        "restore owner verified decoder resumes an in-flight legacy logical archive with external vectors"
        "storage.hot_standby unmarked writer suffix survives ambiguous recovery without progress repair"
        "relational index publication signs and retains a QuePaxa prefix without changing the logical receipt"
        "relational index publication hybrid proof policy follows the accepted delivery through completion"
        "schema validation publication durable ledger atomic ACKs decisions evidence and cold recovery"
        "schema validation publication fences new admission but preserves exact replay after SQL command expiry"
        "native index owner adapter executes fresh permission stages and recovers reserved LSM receipts after restart"
        "catalog maintenance bounds reconciliation to committed initial placements under one assignment and deadline"
        "db dense index can reference existing whole-doc embedding enrichment"
        "provisioned routed searches check cancellation and lookup timeout even without a standby gate"
        "provisioned routed searches and document reads preserve standby authority through handoff"
        "provisioned routed searches stop streaming document scans at standby revocation"
        "distributed txn private COMMIT interrupted rejection retains the sealed purpose for cold recovery"
        "metadata raft apply store statement frontier caches only an exact pinned preparation"
        "native reporter enrollment requires an independent physical binding and survives a crash before registration"
        "relational index publication native reporter CAS is durable atomic and cannot enroll its key"
        "relational index publication native reporter registration binds identity and CAS preimage"
        "relational index publication native reporter retirement bounds every commit and resumes partial inventories through snapshot and cold reopen"
        "relational index publication native restart observation is read only and isolates report namespaces"
        "standalone native startup activates actual root and fresh reporter after interrupted predecessor without adopting it"
        "storage.db snapshot admission rechecks privacy before delivering a cold dense result"
        "storage.db snapshot admission rechecks privacy before delivering ranked text and highlights"
        "storage.db snapshot admission rechecks privacy before delivering profiled fallback pages"
        "storage.db snapshot admission replays an ordered cursor from a retained timeline"
        "file snapshot admission preserves unowned staging files and their quota on failed opens"
        "file snapshot store rejects replaced protected artifacts through chunk commit and retry"
        "active chunked fetch lease fences committed artifact expiry"
        "QuePaxa slot admission rejects replaced successor snapshots through replay and cleanup"
        "QuePaxa voter snapshot keeps only confirmed bytes when the last reply is canceled"
        "lite rotations reopen the selected recipient before publication and preserve uncertain commits"
        "managed checkpoint activation operator budgets input and rejects cancellation before journal mutation"
        "managed checkpoint activation owner refuses expired requests without sending or retrying"
        "db shared embedding enrichment serves both protected indexes after a cold open"
        "db async replay truncation retains durable enrichment debt"
        "SQL prepared native retirement resumes a lost rollback only for the sealed command"
        "SQL prepared transaction named lock participant survives bounded cold handoff and resolution without its source"
        "api http mandatory row filters admit vector query text producers before dispatch"
        "auth row filter search scopes bind the combined grouped reranker projection"
        "auth row filter search scopes isolate only a pinned named document embedding"
        "backup export deadline is restricted to local archive output"
        "restore input staging checkpoint preserves cancellation and deadline status across the private bridge"
        "encrypted backup stream transforms stop between frames and retry from immutable input"
        "AFB2 native and portable exports stop between blob chunks and retry the same source"
        "lite portable import cancellation and encrypted restore deadlines discard staging and allow retry"
        "lite promote helper stages backup then submits normal restore request"
        "lite restore staging stops before manifest publication and keeps committed receipts"
        "SQL prepared native retirement bounds release work to one confirmed unadmitted command"
        "SQL managed hash join costs live grouped ordering slots through shared CTE replay"
        "SQL managed ordered aggregates retain protected lateral fractions across pages"
        "retained read client search cohort drains a statement owner after standby graph ranked and cursor handoffs"
        "decision provider cancellation during post-quota revalidation prevents dispatch and retry"
        "decision functions candidate filtering sorting and aggregates reuse a named binding"
        "db ordered timeline SQL range activation is a durable control without row time"
        "db ordered timeline SQL locks retain atomic outcomes and unchanged row clocks after encrypted restart"
        "statement lock denials preserve the exact outcome through receipt replay"
        "SQL pgwire native producer capacity is reserved before execution and recovers after retirement"
        "SQL pgwire native linked HTTP capacity refusal precedes handler despite spoofed management header"
        "SQL pgwire native HTTP commit retry preserves an unknown earlier execution on routing rejection"
        "SQL pgwire native full rollback has bounded capacity independent of query preparation and execution"
        "statement recovery never rebinds a rejected installation batch to another voter"
        "statement recovery checks complete voter coverage before probing a multi-range CREATE"
        "statement recovery retries only the explicitly busy range in the original admission"
        "remote metadata source statement discovery confirms the full pending table and reloads the local root"
        "retained read client SQL owner rediscovery requires an acknowledged unpublished admission rejection"
        "retained read client SQL admission visits each voter once without replaying transport errors"
        "retained read client SQL snapshot admission limits acquisition without shortening the retained lease"
        "SQL managed hash join pagination forwards bound outputs without widening user wildcards"
        "SQL managed hash join preserves explicit private JSON record fields through materialization"
        "SQL owner minter selection binds activation and capture to each relation in an authenticated transaction"
        "db context sources evaluate antfly filter trees with storage row filters"
        "metadata raft apply store atomically fences table replacement during a range transition"
        "graph read ownership fences detached encrypted roots through final storage close"
        "graph read ownership drains before the manager and its resource budget disappear"
        "core close retires cached text readers before draining a recovery-fenced store"
        "docstore close drains the final statement fork and row heap probe before releasing storage"
        "secret record keyring erases parsed chunks after successful and interrupted decoding"
        "source vector migration checks a resumed private stage against the acknowledged length"
        "distributed graph metric post processing applies max results after filter and order decoder ownership failures"
        "distributed txn acknowledgement windows enforce direct proof authority through reply decoding"
        "distributed txn acknowledgement windows reject compact or revoked owner replies before serialization"
        "distributed reachable pins owner pages across cycles, exclusions and incoming edges"
        "metadata route authority client bounds and strictly decodes statement grants and split deliveries"
        "statement hybrid scale authenticates 4096 placements across a cold checkpoint"
        "statement hybrid scale authenticates 4096 placements across a cold QuePaxa checkpoint"
        "db portable restore binds direct edges before field contributor snapshots"
        "restore owner verified decoder protects portable staging across reopen"
        "row-policy coupled schema replay authenticates the ordered prefix before checking current grants"
        "storage.hot_standby seed verification retains the parent identity after a durable timeline switch"
        "hot-standby mutation classifier leaves reads and RemoteApply data writes available"
        "hot-standby public non-GET route matrix has an explicit durability disposition"
        "hot-standby mutation inventory JSON exactly covers runtime surfaces and dispositions"
        "retained read client search cohort requires a bound ordered statement envelope"
        "retained read client search cohort keeps graph model inputs on the pinned text page"
        "data raft batch forwarding bounds routing campaigns deadlines and deterministic fallback"
        "standalone shared public HA table backup and restore stage a pinned portable copy before publication"
        "standalone shared public HA table backup and restore reject a pinned independent snapshot after activation"
        "semantic query planning reuses equivalent embeddings across tables and isolates principals"
        "retrieval agent revocation while a sink blocks stops further events"
        "retrieval agent revocation stops remote query, tree and web tools before handoff"
        "retrieval agent revocation takes precedence over failed model and owner calls"
        "pipeline memory module projects only the selected field and verifies the original span"
        "research agent memory module registers only supported hits and marks gaps"
        "retrieval agent revocation between memory answer and citations preserves SSE parity"
        "retrieval agent revocation and cancellation supersede passage provider errors"
        "httpx agent generation routes planning and background jobs through the configured inference endpoint"
        "httpx agent generation explicit endpoints do not inherit node credentials"
        "httpx agent generation enforces remote deadlines and cancellation for foreground and background calls"
        "httpx agent generation binds passage delivery to foreground job and A2A read grants"
        "httpx agent generation queue releases revoked sources before dispatch"
        "httpx document and artifact release fences buffered ranked, agent and graph replies after regrant"
        "api query contract global distance bounds survive worker transport"
        "httpx agent generation queue returns permits on timeout cancellation and shutdown"
        "httpx agent generation never offers replay after a previous model submission"
        "httpx agent generation requires readmission after a producer changes"
        "research agent request cancellation supersedes queued provider refusal"
        "retrieval agent sse distinguishes unsent overload from generator transport failures"
        "research agent revocation stops report generation on first pass and model fallback"
        "research job store survives reopen and recovers interrupted attempts"
        "retained read client search cohort keeps graph model inputs across a physical replacement"
        "retained read client search cohort keeps graph model inputs on one primary and one named vector"
        "QuePaxa policy installs reject ordinary ingress and mismatched or mixed controls"
        "httpx SQL read release fences encoded pages and materialized results after regrant"
        "SQL relation access authorizes each alias before projecting live managed fields"
        "SQL relation access intersects managed aggregate filters with a fully public scoped WHERE"
        "SQL relation access managed aggregate intersection preserves nullable inputs and SQL residuals"
        "SQL derived demand keeps DISTINCT keys bound across grouped and ranked stages"
        "SQL derived demand keeps set output separate from correlated lexical inputs"
        "SQL derived demand preserves existence after set comparisons grouping and paging"
        "protected owner-local statement pins reject retained read owner disconnect during page encoding"
        "retained read owner checks lease through graph and cursor reply encoding"
        "SQL relation access keeps only live ordered projections and every private sort input"
        "SQL relation access resolves protected grouping keys before authorizing aggregate consumers"
        "SQL relation access retains managed input provenance across expression and operator boundaries"
        "managed read resource requirements follow nested producers and reset at every bind"
        "SQL relation access narrows a nullable managed leaf from a preserved mixed join"
        "SQL managed hash join skips decryption on public misses without exporting build keys"
        "SQL managed hash join preserves selected row order across private scalar projections"
        "SQL managed hash join weighs physical bounds, private frames and authenticated spill"
        "SQL managed hash join explains structural cost without private field names or policy material"
        "SQL managed direct candidates require a common public filter on every global aggregate"
        "managed relational range stream retries only fresh unstarted probes under caller control"
        "SQL pgwire native stop observations preserve active, expired and signaled requests"
        "SQL derived demand prunes unused expressions and preserves shared positional domains"
        "SQL derived demand reaches physical scan planning before opening readers"
        "SQL relation access filters managed joins before decryption and preserves per-alias grants"
        "SQL relation access narrows managed joins from explicit public prefix functions"
        "SQL relation access cancels public prefix planning before publishing either bound"
        "relational index system native Raft snapshot rebuilds protected LEANN bindings in the receiving voter mode"
        "retained graph statement cut gates encrypted owner probes on visibility, generation and replay"
        "graph maintenance artifact reset fences interrupted clears and certifies empty replay"
        "graph maintenance reverse rebuild preserves the paired epoch and fences old cursors"
        "graph maintenance interrupted encrypted counter repair preserves producer policy and expiry"
        "graph maintenance zero generations cannot certify a retained graph read"
        "db portable restore graph repair publishes a paired statement read"
        "retained graph statement cut raw admission drains existing calls and rejects new calls throughout policy activation"
        "capi embedded graph and SQL retain protected physical snapshots across aliases and expiry"
        "retained graph statement cut owns its physical root until the last fork and rejects a restored alias"
        "raw graph opaque lease retains the actual gate and releases failed ownership allocation"
        "restore owner canceled empty voter fences encrypted posting WAL before release and retries the same receipt"
        "db encrypted posting vector WAL close seals both native and imported sidecars without changing mutation authority"
        "IndexManager encrypted vector WAL idle publication ignores busy and superseded writers"
        "IndexManager encrypted vector WAL rollover preserves retained readers across canceled checkpoint and retry"
        "enrolled HBC posting WAL authenticates sealed extents, active snapshot cuts and checkpoint controls"
        "vector block reuse binds retained readers staged blocks and WAL to the storage owner"
        "vector block same-owner refresh preserves encrypted read-only authority and scratch"
        "IndexManager encrypted dense capture releases rejected fresh and refreshed generations"
        "retained read client search cohort retains protected storage only with a captured ranked snapshot"
        "selected owner readiness compiled catalog reads hand off before polling cancellation"
        "health server metrics waits are interruptible and restart with a fresh deadline"
        "resolver curation namespace propagation owns Lite query descriptors across cursor movement"
        "system catalog relation namespace transaction bulk resolution requires a live root and follows schema ownership"
        "retained graph adjacency owns immutable stores across index close and mutation"
        "retained graph metric columns survive publication and owner retirement"
        "retained graph policy producers use actual paired member rows across mutation index close and allocation failure"
        "db storage kernel graph edges retain typed filters and physical scan budgets"
        "graph edge reads distinguish direct and contributor indexes when the producer changes between named queries"
        "provisioned batch lookup scan and query share one opaque live storage owner"
        "db dense and sparse vector searches apply stored symbolic filters before final paging"
        "db dense stored symbolic filter candidate window covers offset pagination"
        "db dense algebraic doc facts feed native dense and sparse symbolic filters"
        "db sparse vector index routes knn search"
        "db sparse vector index routes knn search with durable lsm primary backend"
        "sparse incarnation pinned search retains postings and ordinal bounds across update and delete"
        "sparse incarnation pinned search reports failed posting and identity reads"
        "LEANN statement reader advances one owned record key across pages and rejects misplaced records"
        "LEANN statement reader keeps its primary across delete and releases the last file pin"
        "storage.db snapshot admission retries a selected extraction field during a projection upgrade"
        "statement repair LEANN record commits its position without publishing a document revision"
        "storage.db snapshot admission sparse ranking keeps postings and rows together across replacement"
        "QuePaxa installed maintenance isolates commands under the selected mounted owner"
        "Raft LEANN work requires the planned route, current marker and exclusive local dispatch"
        "retained read client search cohort replaces both range leaders after lost completion replies"
        "retained read client search cohort authenticates cross-table participant lineages"
        "metadata route authority client preserves split barrier admission without misclassifying an unknown outcome"
        "metadata snapshot first page allocation failure releases both transfer lanes"
        "shared network capacity wakes unrelated stream writers and rechecks disconnected peers"
        "metadata.query filtered member counts bind only the published mixed default list"
        "metadata.query routing preserves explicit text and retained reads on an active timeline"
        "storage.db snapshot admission rechecks mixed member source grants at delivery"
        "retained read client search cohort keeps scoped member count authority on direct and routed pins"
        "retained read client search cohort direct sorted first page uses primary rows only on a live timeline"
        "db ordered timeline merge pages enforce byte and row bounds with exclusive binary cursors"
        "db ordered timeline merge keeps vector receipts across a quarantined cold owner and rollback"
        "db ordered timeline merge retains authenticated external siblings across source edits and cold reopen"
        "db ordered timeline merge preserves authenticated caller overrides on generated slots cold"
        "ordered artifact inventory authored acceptance requires exact physical writer and postimages including time series"
        "ordered artifact inventory authored final payload must belong to explicit ingress"
        "ordered artifact inventory authored preparation is deduplicated and allocation safe"
        "committed owner apply queues one catalog refresh for a blocked statement publication"
        "committed owner apply resumes the historical open after serving refresh"
        "committed owner apply restricts a retired graph replay to the covered receipt"
        "source owner graph replay prepares its pinned index catalog"
        "source owner graph replay lets a prepared decision drain before graph admission"
        "QuePaxa successor publishes a retained cross-shard commit after coordinator loss"
        "db ordered timeline merge verifies the complete frozen donor and publishes either retained slot atomically"
        "db ordered timeline merge charges both replay pages and recovers every donor row"
        "db ordered timeline merge rejects physical row keys before cleanup or copy can change retained documents"
        "db ordered timeline merge cancellation releases only the matching unsealed copy"
        "db ordered timeline merge resumes only beyond the durable cursor and restarts cleanup on a new attempt"
        "db ordered timeline merge preserves the floor of a fully deleted donor at successor publication"
        "db ordered timeline merge admission retains unresolved vote debt"
        "db ordered timeline merge successor credits only verified generated outputs"
        "db ordered timeline merge reissues generated proofs at the local commit and rejects incomplete evidence"
        "db ordered timeline merge authenticates sparse generated outputs and the replacement receipt"
        "db ordered timeline merge blocks direct ingress until the generated catalog has ordered authority"
        "db ordered timeline merge seed replay waits for a voter plan behind ordered authority"
        "ordered artifact inventory generated sparse projection requires both the posting and the accepted producer"
        "db ordered timeline grouped controls publish once inside the ordered prefix without assigning row time"
        "db ordered timeline grouped retirement resumes a dropped source with no active group plan"
        "QuePaxa installed maintenance binds grouped work to its receiving range and current topology"
        "db ordered timeline rejects legacy publication capture and collection before receipt replay"
        "db ordered timeline DAG external ACK and DAG release keep terminal proof across retries"
        "db ordered timeline DAG external source seal preserves the source vote and verifies covered receipts"
        "docstore statement timeline external prepared commit keeps metadata version and logical time across restart"
        "docstore statement timeline external zero row DAG votes attach once and preserve the abort fence"
        "SQL prepared transaction timeline graph votes require exact coverage and survive decision replay"
        "distributed txn external statement reservation cannot substitute for a participant read or handoff"
        "raft DAG source and journal recovery bind the assigned instant to the committed member"
        "db ordered timeline merge rejects a different producer after a mixed page and recovers the retry proof cold"
        "db ordered timeline merge keeps a quarantined producer in vector ingress admission across cold recovery"
        "ordered merge pages bind bounds, ordering, versions and binary values"
        "ordered merge refusal must still belong to the observed parent prefix"
        "metadata VOPR statement activation requires the exact stable voter roster"
        "metadata VOPR public read convergence distinguishes lookup and query errors"
        "metadata VOPR canceled statement read stops before entering Raft"
        "metadata-only cluster preserves external data placements without shadow replicas"
        "full cluster production data plane baseline exact replay"
        "metadata VOPR http cluster serves public lifecycle from a non-host node after public create"
        "metadata VOPR http cluster forwards public split flow from a non-host node after public create"
        "metadata VOPR http cluster uses live median key for automatic split planning"
        "metadata VOPR http cluster uses remote live median key when metadata leader is not a shard replica"
        "metadata VOPR http cluster serves public traffic across automatic split under delayed raft transport"
        "metadata VOPR http cluster serves public traffic across automatic split after leader restart under delayed raft transport"
        "metadata VOPR http cluster serves public traffic across automatic split after source leader restart under delayed raft transport"
        "metadata VOPR http cluster serves public traffic across automatic split after leader partition under delayed raft transport"
        "metadata VOPR http cluster serves public traffic across automatic split after metadata leader partition"
        "metadata VOPR http cluster forwards public merge flow from a non-host node after public create"
        "metadata VOPR http cluster forwards public table io after merge finalization from a non-host node"
        "metadata VOPR http cluster forwards public table io after independent range merge under a follower link partition"
        "metadata VOPR http cluster serves public traffic across automatic merge under delayed raft transport"
        "metadata VOPR http cluster serves public traffic across automatic merge after leader restart under delayed raft transport"
        "metadata VOPR http cluster serves public traffic across automatic merge after donor leader restart under delayed raft transport"
        "metadata VOPR http cluster serves public traffic across automatic merge after leader partition under delayed raft transport"
        "metadata VOPR http cluster serves public traffic across automatic merge after metadata leader partition"
        "metadata VOPR http cluster serves public traffic across automatic merge without an injected fault"
        "metadata VOPR http cluster serves public traffic across automatic merge after metadata leader restart"
        "metadata VOPR http cluster serves public traffic across automatic merge after donor group leader restart"
        "metadata VOPR http cluster serves public traffic across automatic merge after receiver group leader restart"
        "metadata VOPR http cluster recovers automatic merge after a lost receipt and two leader transfers"
        "metadata VOPR http cluster forwards public table io from a non-host node"
        "metadata VOPR http cluster forwards public table io across split ranges from a non-host node"
        "distributed txn rewrite admission closes current and historical dependencies before any pin"
        "SQL TRUNCATE derives fresh document timelines and preserves predecessor identities in a mixed cohort"
        "httpx inference gateway native delivery never drops a projection after rejection"
        "system catalog direct read carries identity and deadline without a discovery RPC"
        "metadata http client preserves unrecognized server outcomes for forwarded table mutations"
        "graph expand remote rejects downgrade in one RPC"
        "graph hydrate and edges remote reject downgrade in one RPC"
        "graph expansion wire requires a pinned clock and physical scan budget"
        "api http graph operator limits propagate and enforce through public queries"
        "QuePaxa learner resumes interrupted copy only for the same plan and cut"
        "relational integrity restore staging enrolls only a complete released cohort under the current catalog"
        "relational integrity restore staging replays the sealed reservation on a lagging released Raft voter"
        "restore staging driver shares stable identities and existing destination modes"
        "restore staging driver retains migration pair without source coverage"
        "graph edges wire requires a pinned clock and physical scan budget"
        "graph hydrate wire requires metric fields in both directions"
        "usermgr.password snapshot rejects a rotation or replacement during verification"
        "httpx changefeed enrollment checks the original password admission against live authority"
        "history root control driver recovers physical metadata without duplicate submission"
        "std http executor prefers an idle pool member without reserving it or bypassing shutdown"
        "std http executor retains socket write failures and uncertain delivery"
        "storage.hot_standby http client and replication reconnect only before mutation delivery"
        "public execution routing budgets shrink before privacy binding retries"
        "statement visibility and delivery failures survive independently compiled callback domains"
        "statement owner inspection preserves the missing store root enrollment prerequisite"
        "artifact graph expansion accepts only completed handoffs and preserves producer limits"
        "privacy compact bindings exclude retained job bytes and refresh at semantic publication"
        "catalog projection waiter recovers a canceled policy builder"
        "catalog projection routing generation cancellation preserves shared flights and recovers builders"
        "privacy standalone compact bindings refresh on policy publication and survive progress"
        "certified graph point cohorts translate privacy deadlines before retained capture"
        "QuePaxa HTTP timeline enrollment needs every voter and a retry needs a live decoder quorum"
        "time series pinned replay preserves contributions and progress on unreadable prior facts"
        "algebraic index rebuilds materialized expression cache from aggregate materialization"
        "algebraic index executes proven docfact bucket fold tensor program"
        "algebraic detached readers count concurrent rejected tensor proofs once"
        "db explicit doc-id filter resolution honors identity generation"
        "db resolved doc filter normalizes doc keys before composing native ids"
        "algebraic diagnostics skip contended apply and own mutable strings"
        "time series pinned scalar coverage follows structural path facts across reopen and replay"
        "time series pinned numeric coverage survives replay and declines lossy generations"
        "time series pinned numeric minimum drops signed zero support on replay"
        "time series pinned numeric timestamps share signed nanosecond projection across replay"
        "metadata table topology protocol requires timeline decoding before fresh CREATE"
        "metadata table topology protocol requires timeline decoding for system catalog reservations"
        "native public retained cover merges old ranges once on a new owner"
        "statement recovery uses the owner clock for metadata and installation attempts"
        "statement recovery drains only completed fresh activations and yields on a bounded budget"
        "statement recovery requires timeline preparation and preserves activation across service rounds"
        "dense query bundle preserves serving owners on denied replacement until slow readers release"
        "selected owner readiness compiled statement base owns the whole route"
        "selected owner readiness compiled timeline preparation survives store replacement"
        "opaque protected Raft snapshot authenticates the cut and rekeys the cold recipient"
        "opaque protected QuePaxa enrollment verifies the cut and publishes independent directory keys"
        "opaque protected QuePaxa encrypted readers survive interrupted learner enrollment"
        "retained read client search cohort verifies the hot standby primary at delivery"
        "storage.hot_standby materialized activation gc deletes raw and live generations as one lifecycle pair"
        "storage.hot_standby local generation gc crash between paired and raw deletion resumes without live orphan"
        "distributed join rejects a delayed partition and finalizer before recording success"
        "metadata table topology protocol requires one exact statement decoder vote"
        "time series pinned pending replacements rank scalar terms by text and preserve typed composite keys"
        "external lake native protected first page uses chunked retention without link markers"
        "external lake native repository opens retained vector storage after local cache loss"
        "external lake native Parquet cursor observes expiry during row-only projection without I/O"
        "external lake native block transport observes statement cancellation and permits a fresh retry"
        "time series pinned pending changes correct hourly partials without observing subsequent replay"
        "time series pinned pending grouped hourly counts match exact rows across region changes and replay"
        "external vector compatibility declaration pins complete scoped membership before ranking"
        "published text query pins standalone multiple vector lists on Lite"
        "published text query pins standalone multiple vector lists on LSM"
        "statement repair native graph publication cannot acknowledge a paused worker's older edge"
        "WS4-for-graph: a synchronous graph edge write lands in one native commit and is queryable immediately"
        "WS4-for-dense: a synchronous dense vector write lands in one native commit and is queryable immediately"
        "WS4-for-dense: workerless inline publication preserves a delete gap and cold reopen"
        "insertWithMetadataStaged/deleteStaged publishes durable local and peer state"
        "lite reclamation unwinds generation pins after failed reader registration"
        "lite reclamation advances the shared reader floor without a reader-free instant"
        "lite reclamation advances a rolling floor only as its slot aliases permit"
        "lite reclamation keeps a retired descriptor alive through simultaneous reader cleanup"
        "lsm physical usage charges a rebuilt SST until the oldest reader exits"
        "lsm physical usage retires one file per owner independently of checkpoint pins"
        "lsm physical usage releases unpublished paths when preparing a directory fails"
        "lsm physical usage retries a released file behind a bounded sweep without a timer"
        "lsm physical usage capture unwinds allocation failures"
        "lsm physical usage reclaims a cancelled checkpoint after closing and reopening its owner"
        "statement repair scavenges only staging reservations of terminated owners"
        "statement repair publishes its sealed text window before an observer can fail"
        "statement repair publishes workerless Lite inline text before a later overwrite"
        "statement repair limits one maintenance turn to the retained cold text boundary"
        "statement repair publishes a cold overwrite at the retained boundary while draining to a fixed later cut"
        "statement repair full index resolution drains once at the confirmed transaction without chasing later writes"
        "statement repair rolls back a full algebraic page when the resume key cannot be allocated"
        "statement repair publishes a replica local temporal generation after reopening"
        "statement repair pins a grouped hourly count before clipping and through pending changes"
        "statement repair corrects paused temporal deletes and replacements on the pinned generation"
        "statement repair declines untrusted temporal progress even at the current row count"
        "statement repair pins readers through text preparation but never through publication"
        "storage.db snapshot admission recovers ordered history controls without assigning document time"
        "storage.db snapshot admission orders document retirement and preserves the original source receipt after restart"
        "storage.db snapshot admission orders document truncate cancellation and durable handoff seals"
        "db ordered timeline DAG activation records stale plans and resumes without changing row visibility"
        "db graph transaction effects atomically recover source rows edges and endpoint guards across cold commit abort and lost reply"
        "db graph schema NONE protected prepare pins actual absence through cold atomic resolution"
        "distributed txn external coordinator freezes authority and resumes every lost phase reply"
        "db DAG catalog activation accepts only the promoted receiver and physical graph generation"
        "db DAG catalog activation promotes an adopted graph generation without losing its physical identity"
        "db DAG catalog activation retains the lagging canonical graph during successor cleanup"
        "repair shadow cleanup revalidates a pointer published after inventory"
        "repair shadow cleanup rechecks the rollback inventory before collecting an orphan"
        "repair shadow cleanup isolates malformed pointer ownership"
        "db replay truncation waits for repair pins through borrowed VoprIo"
        "db repair replay pin applies hard-pressure write backpressure"
        "WS5 DocStore serviceRetirement keeps the first unapplied entry for every consumer"
        "WS5 serviceRetirement clamps to durably-applied consumer progress, never the raw requested ceiling"
        "WS5 serviceRetirement also clamps to a registered extra-consumer (enrichment/resolution) watermark"
        "db DAG catalog activation admits a fresh graph while a read-only vote holds its schema"
        "db DAG catalog activation on a fresh root enforces field edges after reopen"
        "db ordered timeline DAG catalog races persist only the source fence and withdrawal decisions"
        "statement repair reads uncheckpointed algebraic windows on the same primary and cell cut"
        "statement repair applies identity and authority checks to a filtered replayed temporal index"
        "time series projected batches preserve date-only UTC midnight before the epoch"
        "time series projected batches share nested fields without array fanout"
        "time series projected batches preserve scoped exact predicates and hourly bins across scratch resets"
        "time series projected batches decline unsupported paths and scalar roots before counting"
        "time series projected numeric metrics preserve exact row order on partial projection fallback"
        "time series projected numeric array declines before materializing a large DOM"
        "statement repair rejects incomplete temporal live coverage and older identity generations"
        "statement repair reuses the pinned live directory across page resets and concurrent replacement"
        "statement repair scans a named temporal replacement without reopening its pinned primary"
        "statement repair only admits named primary text fallback for unrestricted compatible reads"
        "statement repair certifies an empty managed temporal generation and recovers interrupted admission"
        "statement repair drops obsolete temporal recipes before reloading a newer schema"
        "db query capture yields both guards for fenced seal open cleanup and cancellation"
        "db query capture yields the file guard while backup publication is busy"
        "db query capture per-index distances gate votes and grouped evidence before fusion"
        "cold algebraic schema reconciliation shares unchanged catalog and fences changes"
        "statement repair rejects mixed or unbound replica temporal recipes"
        "external vector compatibility declaration refuses index roles in stored row fallback"
        "maintenance registration signal is independent of coordinator and survives a running pass"
        "db late transaction recovery registration rolls back failed startup and retries"
        "transaction recovery coalesces decision signals and bounds unresolved delivery delay"
        "transaction recovery gives each coalesced decision its own initial window"
        "transaction recovery drains mature decisions under continuous arrivals"
        "transaction recovery worker retries a notified coordinator behind the scan cursor on borrowed VoprIo"
        "transaction recovery never sends a timeline abort through a version-only resolver"
        "context host does not retain declarations without cross-table readers"
        "portable activation retry and primary maintenance keep independent probes"
        "lsm backend physical retirement drops late cache entries without moving live borrows"
        "lsm backend sealed idle window keeps large WAL replay off the detached lane until open returns"
        "lsm backend sealed idle window rearms sleeping worker on final bulk exit"
        "lsm backend sealed idle window leaves new mutable and older deadline independent"
        "lsm backend sealed idle window drains after detached submission refusal without another write"
        "lsm backend recovery replay flushes incrementally and retires covered wal on reopen"
        "storage io reservations cancel queued search and return racing permits"
        "opaque read session ranked reader survives publication across the compiled boundary"
        "opaque read session document reader crosses native owner and retires bounded windows"
        "opaque read session relational snapshot pages retain exact values after close"
        "compiled timeline owner metadata adapter distinguishes absent decisions from stale deliveries"
        "compiled timeline owner survives remount and rejects obsolete apply"
        "owner descriptor admission skips busy clock samples and defers retirement on control"
        "owner descriptor admission absorbs a short registry collision but yields prolonged contention"
        "owner descriptor admission budgets scheduled repairs after the last catalog read"
        "owner descriptor admission reuses a split source and reopens its persisted namespace"
        "owner descriptor admission shares physical definitions while sampling roots at admission"
        "owner descriptor admission reads journal proof only for a projection barrier"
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
require_tests_passed() {
    local log=$1
    shift
    # Keep the full inventory off the process argument list and scan
    # each build log just once, even for the complete release ladder.
    printf '%s\n' "$@" | python3 -B ../scripts/recovery/zig_evidence.py "$log"
}
# Include the root "server" test so Zig discovers the listener regressions.
# Use a separate invocation to keep the other suites' filters unchanged.
if [[ "$stage" == release ]]; then
    # The CLI inventory audits every requested filter. Runtime/storage
    # filters belong only to their own suites.
    "${build[@]}" antfly-cmd-test -Dstrip=true -j1 --summary all 2>&1 | tee "$reports/cli.log"
    require_tests_passed "$reports/cli.log" \
        "table create observes committed readiness without replay on both catalog paths" \
        "table create bounds a delayed status read and never accepts a replacement"
    # Curated server and maintenance suites also check their own inventories.
    "${build[@]}" antfly-server-db-test antfly-producer-maintenance-test \
        -Dstatement-terminal-trace=true \
        -Dstrip=true -j1 --summary all 2>&1 | tee "$reports/maintenance.log"
    # Exercise unfiltered recovery and scheduler suites before fault injection.
    "${build[@]}" lib-raft-test antfly-raft-snapshot-publication-test antfly-raft-storage-test \
        -Dstatement-terminal-trace=true \
        -Dstrip=true -j1 --summary all 2>&1 | tee "$reports/recovery.log"
    require_tests_passed "$reports/recovery.log" \
        "admitted learner keeps its acknowledged suffix through checkpoint refresh and promotion" \
        "multi raft replacement retains the voter suffix through a newer checkpoint and restart" \
        "multi raft learner retries do not rematerialize an immutable checkpoint above the retained tail" \
        "multi raft pending snapshot keeps its payload through a leader change" \
        "leader defers a busy snapshot read without consuming a transfer attempt" \
        "wal replica state async incoming snapshot owns payload and gates installation proof" \
        "multi raft retryable async apply acknowledges only completed groups" \
        "multi raft completed append keeps heartbeats live while apply admission is blocked" \
        "multi raft blocked storage head isolates healthy reads writes and ticks for ten seconds"
    "${build[@]}" lib-httpx-test -Dtest-filter=server -Dstrip=true -j1 --summary all 2>&1 | tee "$reports/listeners.log"
fi
# Only stages that deliberately stop a worker or withhold delivery need
# fault hooks. The shorter stages exercise the ordinary traced build.
test_faults=false
case "$stage" in
    isolation|recovery|topology|release) test_faults=true ;;
esac
# Keep the instrumented server and its linked storage runtime together.
# A local qualification must never replace the normal installation or
# silently use a server left over from an earlier build.
prefix="$reports/install"
# Each runtime audits its requested filters against its own linked binaries.
# Keep the curated component inventories independent of both selections.
flags=(--prefix "$prefix" -Dstatement-terminal-trace=true
    -Dstatement-test-faults="$test_faults" -Dstrip=true -j1 --summary all)
"${build[@]}" antfly-raft-runtime-test "${flags[@]}" \
    -Dtest-filter="returned statements require a local matching identity" \
    -Dtest-filter="managed raft progress driver publishes source failure" \
    -Dtest-filter="managed raft progress driver coalesces request wakes" \
    2>&1 | tee "$reports/component.log"
"${build[@]}" lsm-backend-test "${flags[@]}" \
    -Dtest-filter="lsm ordered count threshold" \
    -Dtest-filter="lsm backend reclaims a retired immutable when its exact reader exits" \
    -Dtest-filter="lsm immutable pin indexes survive out of order reader release and flush" \
    -Dtest-filter="lsm ordered admission sends a full mutable" \
    -Dtest-filter="lsm ordered pressure cycles" \
    2>&1 | tee -a "$reports/component.log"
"${build[@]}" antfly-data-storage-test "${flags[@]}" \
    -Dtest-filter="membership reducer" \
    -Dtest-filter="data raft apply store accepts an unframed directory body" \
    -Dtest-filter="data raft apply store verifies transfer keys" \
    -Dtest-filter="data raft apply store managed snapshot seals spool" \
    -Dtest-filter="shard state snapshot recovers the installed statement route after owner replacement" \
    -Dtest-filter="shard state native replay preserves split bounds and statement lineage across control refills" \
    -Dtest-filter="projection wire rejects truncation and trailing bytes" \
    2>&1 | tee -a "$reports/component.log"
"${build[@]}" antfly-data-runtime-test "${flags[@]}" \
    -Dtest-filter="data raft batch forwarding bounds" \
    -Dtest-filter="data runtime native reset generation two births" \
    -Dtest-filter="data runtime managed source worker issues its configured grant" \
    -Dtest-filter="remote metadata native report cache neutrality requires a verified report subtype" \
    -Dtest-filter="data server registered data raft uses wal state backend by default" \
    -Dtest-filter="system catalog remote reads survive elections without skipping peers or extending budgets" \
    -Dtest-filter="remote routing point reads" \
    -Dtest-filter="privacy remote read bindings pin metadata identity and never fall back to full catalogs" \
    -Dtest-filter="remote graph cold snapshot affinity wait honors cancellation and deadline" \
    -Dtest-filter="remote metadata source pins read affinity for a whole pass" \
    -Dtest-filter="remote table routing bounds slow authority probes" \
    -Dtest-filter="data server tracks fresh QuePaxa visibility writes until submission and apply" \
    -Dtest-filter="data server keeps upstream replication availability failures nonfatal" \
    -Dtest-filter="remote metadata source backs off between complete catalog passes" \
    -Dtest-filter="remote metadata source statement preparation" \
    -Dtest-filter="remote metadata source statement discovery" \
    -Dtest-filter="local raft admission leaves global metadata refresh to control" \
    -Dtest-filter="protocol preflight" \
    -Dtest-filter="raft model encrypted statement replacement" \
    -Dtest-filter="statement proof decoder cannot be inferred" \
    -Dtest-filter="QuePaxa policy installs reject" \
    -Dtest-filter="QuePaxa inherited statement replay" \
    -Dtest-filter="QuePaxa slot admission rejects replaced successor" \
    -Dtest-filter="QuePaxa successor work reasserts" \
    -Dtest-filter="raft DAG" \
    -Dtest-filter="Raft logical publication rejects" \
    -Dtest-filter="system catalog read peer routing retains healthy relocation views" \
    -Dtest-filter="data raft apply completion notifications fence reuse deadlines and bounded ownership" \
    -Dtest-filter="data runtime commit requirements prepare seeds only where a packet is safe" \
    -Dtest-filter="data runtime hosted FK retirement shares one metadata deadline and cancellation" \
    -Dtest-filter="data runtime indexed acknowledgement " \
    -Dtest-filter="data runtime repair " \
    -Dtest-filter="data runtime preserves causal repair handoff" \
    -Dtest-filter="graph endpoint cleanup routing" \
    -Dtest-filter="Raft LEANN work requires the planned route" \
    -Dtest-filter="leann replication skips" \
    -Dtest-filter="data runtime ordered artifact upload handoff retains cursor and admission under pressure" \
    -Dtest-filter="data runtime background worker capacity" \
    -Dtest-filter="published Raft prefix survives driver contention" \
    -Dtest-filter="data raft read safety barrier" \
    -Dtest-filter="data raft immutable image prefix" \
    -Dtest-filter="data raft ordered history local submission" \
    2>&1 | tee -a "$reports/component.log"
"${build[@]}" antfly-api-storage-authority-test "${flags[@]}" \
    -Dtest-filter="system catalog NDJSON reuses one query definition without administrative snapshots" \
    -Dtest-filter="api http server exposes operation-specific query result assembly" \
    -Dtest-filter="public table query rejects revocation at owned, joined, typed and wire result assembly" \
    2>&1 | tee -a "$reports/component.log"
"${build[@]}" "${targets[@]}" "${flags[@]}" 2>&1 | tee -a "$reports/component.log"
if [[ "$stage" == release ]]; then
    # The embedding owner has fixed filters. Keep the provider and sink
    # cases in their own invocation to avoid filtering other test owners.
    # Keep embedded lifecycle filters separate from the full owner suites.
    "${build[@]}" capi-contract-test "${flags[@]}" \
        -Dtest-filter="capi native close" \
        -Dtest-filter="capi resolver replacement public wait" \
        -Dtest-filter="bounded Lite retirement admission" \
        -Dtest-filter="capi maintenance capacity" \
        2>&1 | tee -a "$reports/component.log"
    "${build[@]}" admission-api-test "${flags[@]}" 2>&1 | tee -a "$reports/component.log"
    "${build[@]}" source-value-identity-test "${flags[@]}" 2>&1 | tee -a "$reports/component.log"
    "${build[@]}" antfly-agent-generation-test "${flags[@]}" 2>&1 | tee -a "$reports/component.log"
    "${build[@]}" antfly-retrieval-test "${flags[@]}" \
        -Dtest-filter="retrieval agent sse distinguishes unsent overload from generator transport failures" \
        -Dtest-filter="retrieval agent revocation" \
        -Dtest-filter="pipeline memory module" \
        -Dtest-filter="research agent memory module" \
        -Dtest-filter="research agent request cancellation supersedes queued provider refusal" \
        -Dtest-filter="research agent revocation" \
        -Dtest-filter="research job store survives reopen" \
        2>&1 | tee -a "$reports/component.log"
    # Run the same separately filtered planner and pgwire suites as CI.
    # The engine receipt below requires individual outcomes from this run.
    "${build[@]}" sql-protected-plan-test "${flags[@]}" 2>&1 | tee -a "$reports/component.log"
    cat "$reports/cli.log" "$reports/maintenance.log" "$reports/recovery.log" >> "$reports/component.log"
    # Bind this native run to the freshly installed executable before any drills.
    python3 -B - "$prefix/bin/antfly" >> "$reports/component.log" <<'PY'
import hashlib
import sys

digest = hashlib.sha256()
with open(sys.argv[1], "rb") as binary:
    for block in iter(lambda: binary.read(1 << 20), b""):
        digest.update(block)
print(f"antfly-encryption-release candidate_sha256={digest.hexdigest()}")
PY
fi
# Some test owners permit empty filters. A renamed or moved regression
# must not silently remove a release gate.
require_tests_passed "$reports/component.log" \
    ${release_checks[@]+"${release_checks[@]}"} \
    "completion live owner capture uses authoritative catalog and rejects replacement descriptors" \
    "metadata raft apply store query definition validates the physical record and releases failed projections" \
    "metadata raft apply store catalog projection uses storage snapshot independently from apply mutex" \
    "system catalog native memory ownership survives raft replay and reopen" \
    "system catalog SQL ownership preserves physical schema visibility" \
    "remote routing point reads reuse a generation published while waiting for refresh" \
    "privacy remote read bindings pin metadata identity and never fall back to full catalogs" \
    "remote graph cold snapshot affinity wait honors cancellation and deadline" \
    "remote metadata source pins read affinity for a whole pass" \
    "QuePaxa statement queue confirms a lost proposal reply only after the exact row result" \
    "QuePaxa statement queue checks exact receipts outside the statement timeline" \
    "QuePaxa slot admission distinguishes writer contention from cancellation and deadline expiry" \
    "remote table routing bounds slow authority probes and preserves the original deadline" \
    "data server tracks fresh QuePaxa visibility writes until submission and apply" \
    "data server keeps upstream replication availability failures nonfatal" \
    "remote metadata source backs off between complete catalog passes while polling cancellation" \
    "remote metadata source statement preparation downloads one full plan and rechecks every read" \
    "remote routing point reads rotate clock hints without changing delivery" \
    "placement planner counts established voters outside an incremental planning pass" \
    "membership reducer rejects acquire plus configuration in either batch order" \
    "membership reducer fences new transactions through pending and applied statement drain" \
    "local raft admission leaves global metadata refresh to control" \
    "raft cleanup protocol preflight rejects mixed decoders and rechecks upgraded peers" \
    "data raft row protocol preflight never strips producer identity to satisfy an older decoder" \
    "data server registered data raft uses wal state backend by default" \
    "table topology mutation rejects obsolete unfenced create and explicit-list drop" \
    "metadata raft apply store statement frontier classifies document and relational destinations before publication" \
    "metadata raft apply store snapshot key registry covers every durable projection class" \
    "metadata raft apply store fences stale placement plans across drain cancellation and finalization" \
    "metadata raft apply store statement frontier rejects unmarked document schema replacement and upsert" \
    "metadata.table storage extension preserves statement timeline through cold Raft install and rollback" \
    "metadata.table storage extension preserves statement timeline on snapshot install" \
    "metadata raft apply store rejects unmarked document CREATE before topology or catalog publication" \
    "metadata raft apply store statement frontier rejects new split before initial timeline preparation" \
    "metadata raft apply store statement frontier fresh queue survives PREPARE snapshot until activation" \
    "metadata raft apply store statement frontier reserves a marked restore before owner work" \
    "metadata raft apply store statement frontier ignores old restore identities and progress" \
    "metadata raft apply store statement frontier identifies reserving creates across wire formats" \
    "metadata raft apply store statement frontier fences retained and applied creates before PREPARE" \
    "metadata raft apply store statement frontier holds placement CAS from freeze to publication" \
    "metadata raft apply store statement frontier refuses to enroll unmarked tables after cold open" \
    "metadata raft apply store statement frontier collects both enrolled QuePaxa quorums at the exact installed cuts" \
    "metadata raft apply store statement frontier budgets cutover probes within one deadline" \
    "metadata raft apply store statement frontier cutover requests preserve legacy JSON and require a named decision cut" \
    "metadata raft apply store statement frontier binds both QuePaxa split cutovers to installed successor prefixes" \
    "metadata raft apply store statement frontier recovers only admitted QuePaxa split voters after a placement policy change" \
    "metadata raft apply store statement frontier requires both enrolled keys and the exact witness" \
    "metadata raft apply store statement frontier verifies canonical evidence pages before publication" \
    "metadata raft apply store statement frontier resumes a paged hybrid activation after a cold checkpoint" \
    "metadata raft apply store statement frontier resumes a QuePaxa prefix cover after a cold checkpoint" \
    "metadata raft apply store statement frontier carries owner evidence through the native projection encoder" \
    "statement recovery fences every staged hybrid page on term, request and decoder" \
    "statement recovery confirmations bind only an exact pending plan" \
    "metadata raft apply store statement frontier bounds mounted split receipts at 4096 ranges" \
    "metadata raft apply store statement frontier keeps split receipt encodings disjoint" \
    "metadata raft apply store statement frontier distinguishes a voter prefix from a Raft term" \
    "metadata raft apply store statement frontier binds mounted split copies and retirement to one prefix" \
    "metadata raft apply store statement frontier rebinds every owner against one challenge" \
    "metadata raft apply store statement frontier mounted split requires statement decoder proof for the exact roster" \
    "metadata raft apply store statement frontier rejects partial decoders without promoting a numeric upgrade" \
    "metadata raft apply store statement frontier requires the split publication on first public daughter snapshot" \
    "native Raft return cutover atomically replaces placement and survives a snapshot" \
    "remote routing point reads retain restore identity and share a virtual deadline clock" \
    "system catalog read peer routing retains healthy relocation views across publication and invalidation" \
    "lsm ordered count threshold delegates rotation without a deferred window" \
    "lsm backend reclaims a retired immutable when its exact reader exits" \
    "lsm immutable pin indexes survive out of order reader release and flush" \
    "raft DAG registry vote reports every durable rejection without stopping the apply prefix" \
    "Raft logical publication rejects a marked or displaced owner before proposal" \
    "lsm monotone adjacent seeks preserve tombstones, skipped suffixes and namespace bounds" \
    "lsm merge cursor reuses leased block ordinals on adjacent seeks and next" \
    "lsm merge cursor falls back after a spill and keeps pinned precedence" \
    "io threaded forced persist errors unwind snapshot ownership safely" \
    "db apply fences wait through their borrowed runtime without pinning a busy progress writer" \
    "db split prepare and finalize produce destination shard and trim parent range" \
    "db split prepare and finalize work with durable lsm primary backend" \
    "statement repair drains the text producer before stopping merge capacity" \
    "statement repair split rejects missing and stale registrations at an unchanged source tip" \
    "statement repair split cleanup cuts open document ranges before the replay log" \
    "statement repair split leaves an empty encoded parent at the committed tip after an abandoned reservation" \
    "catchUpIndex rechecks cancellation after scan progress and window admission before applying" \
    "catchUpIndex refuses to open an apply window after its deadline" \
    "statement repair no worker replay completion cannot rewind a newer inline publication" \
    "statement repair no worker replay maps expired maintenance and synchronous deadlines separately" \
    "statement repair no worker visibility deadline bounds replay snapshot admission" \
    "statement repair restarts a replica temporal replacement after collection before its first checkpoint" \
    "statement repair no worker context deletes preserve earlier text insertions" \
    "statement repair no worker child range publication preserves earlier text insertions" \
    "statement repair no worker direct graph TTL cannot skip another edge" \
    "statement repair no worker graph source TTL passes a certified irrelevant suffix" \
    "statement repair no worker overlapping context and DB drains cannot replay an old graph delete last" \
    "statement repair no worker postcommit visibility cannot replay an old graph delete last" \
    "statement repair no worker full index projects each inline hour once and drains a write gap" \
    "statement repair no worker producer publication preserves earlier text insertions" \
    "statement repair no worker graph suffix cannot certify an untrusted checkpoint" \
    "statement repair rejects a future progress cursor before asynchronous graph appends" \
    "remote group query never retries without principal verification" \
    "remote group query rejects incompatible filters with one request per operation" \
    "public graph metric borrowed wire document authority rejects missing capability without downgrading" \
    "retained read client search cohort bounds fallback identity snapshots through pinned routing" \
    "retained read client search cohort keeps request and admission cancellation independent" \
    "statement repair no worker graph source TTL rejects untrusted checkpoints at the journal tip" \
    "statement repair stamped artifact publication advances the row floor only for accepted data" \
    "statement repair does not terminalize an ordered graph retirement owned by another term" \
    "statement repair no worker ordered vector publication cannot skip a pending delete" \
    "statement repair no worker full index cannot jump over a pending text insertion" \
    "statement repair split preserves the complete replay suffix at parent manifest publication" \
    "statement repair split cannot seal a failed standalone copy even after reopening" \
    "statement repair split rejects pending votes and restores writes after canceling an incomplete copy" \
    "statement repair split ready copy fences parent mutations and preserves independent child writes" \
    "statement repair split streaming prepare still accepts and journals moved writes" \
    "statement repair split checks the durable replay lane without background workers" \
    "statement repair manual visibility requires coverage of the requested suffix" \
    "io threaded visibility waits roll back a pause after cleanup retries are exhausted" \
    "lsm writer mutations avoid backend acquisition without a cursor snapshot" \
    "lsm remaining wins writer cursors pin base and promoted overlay roots" \
    "statement repair negative algebraic exclusions preserve source scope on key-list and pinned vector paths" \
    "docstore read and statement forks each retain one private session with the pinned payload policy" \
    "statement repair accounts encrypted dense generations across reader replacement" \
    "statement repair replaces an idle dense generation under a one-head file budget" \
    "statement repair rechecks privacy before delivering exact and materialized histograms" \
    "statement repair rebuilds algebraic facts and ordinals at the pinned cut before replay" \
    "algebraic storage accounting reuses transaction reads for updates" \
    "execution separates queue and retains correlatable slow events on profile overflow" \
    "system catalog NDJSON reuses one query definition without administrative snapshots" \
    "api http server exposes operation-specific query result assembly" \
    "public table query rejects revocation at owned, joined, typed and wire result assembly" \
    "execution separates queue and coordinator policy from worker and fold time" \
    "execution separates queue and disjoint page costs across repair yields" \
    "statement repair admits ranked captures during drain and teardown and yields before publication" \
    "statement repair retries missing worker after interrupted pointer activation" \
    "statement repair scoped receipt replay requires the same pinned resource version" \
    "statement repair split drains foreground enrichment before consumers" \
    "statement repair split drains workers before apply and resumes after an overtaking write" \
    "statement repair manual barriers require a durable checkpoint after a sealed generation swap" \
    "io threaded visibility waits flush only dirty workers and keep the common retirement floor" \
    "io threaded visibility waits preserve dirty progress across repair and rebind sealed workers" \
    "io threaded visibility waits release progress leases on shutdown during a blocked flush" \
    "io threaded visibility waits never credit a replacement with an earlier flush" \
    "issue1015 visibility truncation timeouts release claims and retain cleanup credit" \
    "io threaded dense completion yields a durable prefix without breaking source capture" \
    "source vector payloads published readers and WAL suffix progress obey extent limits" \
    "io threaded replay keeps the target sampled before source capture" \
    "io threaded replay advances without delay under foreground demand" \
    "db dense checkpoint persistence serializes with index apply" \
    "data raft apply completion notifications fence reuse deadlines and bounded ownership" \
    "data runtime hosted FK retirement shares one metadata deadline and cancellation" \
    "metadata raft apply store statement frontier replays a frozen merge and fences rollback" \
    "metadata raft apply store statement frontier derives only the adjacent native merge cover" \
    "metadata raft apply store statement frontier binds one native merge decision to both frozen images" \
    "metadata raft apply store statement frontier installs and recovers a two-parent native merge" \
    "metadata raft apply store statement frontier retains bounded reversible native merge lineage" \
    "retained read client search cohort never replaces a snapshot token with live text readers" \
    "metadata state leaves terminal rows for cleanup after DROP on authority handoff" \
    "metadata service can apply reconciliation plan proposals" \
    "api query contract ordered aggregates retain hidden inputs without a reranker" \
    "ranked relation aggregates keep full ordered input separate from a scored page" \
    "distributed txn acknowledgement windows bind cross-table identities and reject foreign rosters" \
    "distributed txn acknowledgement windows reject misdirected and expired installations before dispatch" \
    "hosted retained local and remote carriers finalize short cursor windows once" \
    "retained relation aggregates use private rows without a current group reader" \
    "retained read client search cohort requires exact ranked mode and reply shape" \
    "retained read client search cohort disambiguates published pins from exported fences" \
    "retained read client search cohort binds exported ranked windows to the catalog lineage" \
    "data runtime indexed acknowledgement binds delivered projections to committed participants" \
    "data runtime indexed acknowledgement schedules a full report without structural refresh" \
    "data runtime repair backoff allows discovery alongside parked debt" \
    "data runtime repair queue rotates a retained head and resumes only interrupted debt" \
    "graph endpoint cleanup routing retains one capture for ten thousand groups and refreshes topology" \
    "leann replication skips both pending shards and resumes after timeline activation" \
    "metadata runtime repair status downgrade clears state and serviceability proof together" \
    "statement successor protocol preflight requires a dedicated local permit and clean applied prefix" \
    "data runtime ordered artifact upload handoff retains cursor and admission under pressure" \
    "data runtime background worker capacity attributes completed and interrupted owner visits" \
    "data runtime background worker capacity never defers duplicate retirement without durable recovery" \
    "data runtime background worker capacity is reserved and closes with its owner" \
    "data raft immutable image prefix rejects an advanced physical interval before apply" \
    "catalog backed router routes metadata-owned writes to placement leader api url" \
    "time series pinned pending delta reuses document descriptors over a full window of replacements" \
    "time series pinned pending delta accepts legacy rows and rejects corrupt skipped artifacts" \
    "storage.db snapshot admission versioned replay preserves image and optimistic exclusion until final release" \
    "storage.db snapshot admission VOPR ranked captures yield to queued primary and replay writers" \
    "time series pinned pending ordered row recovers its assignment after a lost apply acknowledgment" \
    "time series pinned pending ordered rows preserve replay until the full index barrier" \
    "time series pinned pending ordered rows recover the checkpoint before redelivery" \
    "retained read owner owns controls across capture release and cursor expiry" \
    "retained read owner binds unit payloads to scored leases and rechecks policy after expansion" \
    "retained read client search cohort binds unit passages to the ordered winner batch" \
    "retained read client search cohort ranked captures share exclusion until the last release" \
    "retained read client search cohort ranked captures bound each group and validate debt on join" \
    "retained read client search cohort attributes only unambiguous worker conflicts" \
    "retained read client search cohort reuses local admission only before pinning" \
    "retained read client search cohort refreshes a stalled local prefix once without losing other pins" \
    "QuePaxa statement queue scheduled closes defer warming sealed or superseded mounts" \
    "QuePaxa statement queue allows retry only before a fresh row can have effects" \
    "QuePaxa statement queue resolves an interrupted apply only from its checkpointed row result" \
    "QuePaxa statement queue splits only on a witnessed no-effect intent rejection" \
    "QuePaxa statement queue separates histories and never replays ambiguous followers" \
    "retained read client search cohort attributes each lane visit to its current owner" \
    "retained read client search cohort measures route lookups and descriptors inside retries" \
    "retained read client search cohort distinguishes duplicate retirement from capacity at admission" \
    "retained read client search cohort charges retirement followers without consuming resolution" \
    "retained read client search cohort resumes a single participant after either lost ACK" \
    "retained read client search cohort recovers a partial roster without satisfying a full index wait" \
    "participant resolution separates admission from ambiguous delivery across the owner deadline" \
    "participant resolution separates admission from ambiguous delivery" \
    "api http client transports txn resolve cancellation and visibility reason" \
    "internal transaction HTTP responses prove not-proposed only before decision" \
    "distributed txn metadata recovery uses the same decision and deadline on surviving voters" \
    "retained read client search cohort preserves uncertainty at the mounted delivery boundary" \
    "distributed txn propagates one absolute deadline through ambiguous decision recovery" \
    "pre-decision group admission releases its waiter on cancellation and borrowed clock expiry" \
    "decision dispatch uses an epoch-bound candidate only before authoritative admission" \
    "distributed txn acknowledgement windows restrict local projection waits to matching deliveries" \
    "distributed txn acknowledgement windows drain followers before projection and sealing" \
    "distributed txn acknowledgement windows project delivered owners beyond a stalled lane" \
    "distributed txn acknowledgement windows keep terminal lease checks on the submitting task" \
    "distributed txn acknowledgement windows join owner checks before BEGIN" \
    "distributed txn acknowledgement windows require exact metadata admission for cached placement" \
    "distributed txn acknowledgement windows release parallel delivery slots after a lost reply" \
    "distributed txn acknowledgement windows batch only proven followers and preserve recovery debt" \
    "distributed txn acknowledgement windows bind writes and rediscover an unavailable abort follower" \
    "retained read client search cohort intersects native primary pins after coordinator loss" \
    "retained read client search cohort binds the first projection wait to the terminal owner" \
    "retained read client search cohort binds primary attachments before graph traversal" \
    "flight recorder preserves ordered apply after the timed-out write tail fills" \
    "retained read client search cohort resumes the committed replay cut after a publication yield" \
    "graph admission reserves SQL cursor cleanup storage before opening an owner" \
    "relational statement retries unavailable capture and releases fences before pages or deadline" \
    "relational statement retries unavailable capture with fresh remote ownership before evaluation" \
    "retained read client search cohort retires local snapshot forks before a shared remote cleanup" \
    "retained read client search cohort unwinds an unadmitted join exactly once" \
    "retained read client search cohort cancels only the unacknowledged snapshot fork" \
    "retained read client search cohort isolates lost graph and cursor acknowledgements" \
    "retained read owner cancellation and expiry during capture or fork release unfinished resources" \
    "statement recovery starts only on a marked eligible CREATE" \
    "statement recovery follows the durable queue without catalog discovery" \
    "metadata service linearizable metadata read tracker signals only newly completed cohorts" \
    "metadata service linearizable metadata read tracker completes only matching request across restart" \
    "metadata service cancels read barriers across stop and restart without accepting late replies" \
    "metadata read batches close before submission and retain the first applied proof for every survivor" \
    "metadata http service linearizable reads leave elections to the cadence driver" \
    "statement recovery rehydrates repeated split attempts without an empty projection round" \
    "statement recovery skips a departing serving replica before successor delivery" \
    "statement recovery verifies mounted voters in the entire durable cover" \
    "metadata split admission keeps an active retry and rotates the destination after a merge" \
    "metadata reconciler plans an automatic split from fresh group status" \
    "metadata reconciler keeps primary placement while a requested split awaits statement activation" \
    "QuePaxa split planning reuses only a matching mounted activation and enrollment" \
    "QuePaxa split planning and a fresh transaction require the same statement decoder" \
    "QuePaxa split planning rejects fresh unmarked documents without blocking recovery or relational owners" \
    "metadata split admission rejects a duplicate after rollback is latched" \
    "metadata split admission recaptures a lost CAS once and never replays an ambiguous outcome" \
    "transition service invalidates completed observations only on resubmit" \
    "statement recovery cursor carries only the physical queue key across the projection wire" \
    "aggregation completeness over pinned ranked rows pushes late temporal declines only to uncovered owners" \
    "aggregation completeness over pinned ranked rows keeps matching non-scalar dates out of exact bins" \
    "retained read client search cohort keeps typed count exclusions on the indexed owner" \
    "aggregation completeness over pinned ranked rows counts authorized text beyond the page across both owners" \
    "retained read client search cohort distinguishes initial prefix loss from an ambiguous pin" \
    "data raft read safety barrier queues registered timeline status only after coverage" \
    "data raft read safety barrier tracker failure cannot unlock the next publication owner" \
    "data raft ordered history local submission confirms through real Raft and ReadIndex" \
    "shard state snapshot recovers the installed statement route after owner replacement" \
    "shard state native replay preserves split bounds and statement lineage across control refills" \
    "projection wire rejects truncation and trailing bytes" \
    "data raft read safety barrier preserves unknown outcomes for replay below a successor" \
    "data raft read safety barrier observes publication after a write without earlier subscribers" \
    "data raft read safety barrier reopens the last busy close once after its own apply" \
    "data raft read safety barrier wakes each busy owner only after its own prefix is ready" \
    "data raft read safety barrier parks a published reader only until its own applied epoch changes" \
    "retained read client search cohort preserves hot ranges across slower idle closes" \
    "retained read client search cohort closes rejected remote replacements once and orders mixed refresh failures" \
    "catalog timings admit only complete nested durations and combine multiple reads" \
    "system catalog remote reads survive elections without skipping peers or extending budgets" \
    "retained read client search cohort wakes a watchable owner tied with a remote minimum" \
    "retained read client search cohort treats a limiting applied wake as a hint only" \
    "retained read client search cohort releases all owners when selective alignment stalls" \
    "retained read client search cohort bounds recovery fanout independently of hint hash" \
    "retained read client search cohort transports statement failures through the owner's checked callback" \
    "retained read client search cohort samples committed row clocks only on the bound maintenance route" \
    "retained read client search cohort binds participant readback to transaction, table, destination and live deadline" \
    "api query contract published consistency identifies the physical vector index locally and per shard" \
    "retained page contributions survive owner transport without enabling public profiling" \
    "external lake native split cover binds distinct physical generations for a shared document namespace" \
    "api query contract empty fields suppress private scoring sources and their receipts" \
    "external lake streamed column delivery validates limits before headers and closes failed writes" \
    "retained read client search cohort forwards published pins only from a capable storage owner" \
    "retained read client search cohort cold sort only defers ordinary published warmup" \
    "retained read client search cohort preserves participant catalog revision and guarded observations" \
    "retained read client search cohort confirms a newer pinned activation against the same authority" \
    "retained read client search cohort rediscovers missing leaders only through rejected fence capture" \
    "retained read client search cohort native ACK and resolve intersect both admission budgets before dispatch" \
    "retained read client search cohort participant binds the post-quorum prefix" \
    "retained read client search cohort bounds cold admission without retrying ambiguous writes" \
    "retained read client admission retries require an exact unpublished owner rejection" \
    "retained read client search cohort uses delivery evidence only for unpublished admission" \
    "retained read client search cohort walks past a refused projection worker and a lagging voter" \
    "retained read client preserves canonical admission, normalization and graph failures without replay" \
    "data raft read safety barrier frozen proof never waits for apply owner" \
    "statement protocol preflight parks and times out on the request clock" \
    "statement protocol preflight distinguishes busy frozen captures from bounded maintenance" \
    "statement protocol preflight reuses only the exact ordered floor on the same owner" \
    "statement protocol preflight binds recovery to the participant's exact owner" \
    "statement protocol preflight rejects a borrowed participant route split during vote collection" \
    "statement protocol preflight shares one authoritative route per roster" \
    "statement protocol preflight releases staged work when proposal admission stalls" \
    "data raft read safety barrier recovery rejects busy driver before catalog discovery" \
    "apply rw lock VOPR ordered worker drains overlapping readers without blocking driver" \
    "lsm writers finish bulk mode once when deferred work fails after publication" \
    "lsm publication keeps candidate charged through pinned snapshot retirement" \
    "retained read client search cohort revalidates caller authority before cross-runtime row and graph delivery" \
    "retained read client search cohort keeps derived release at the coordinator through graph rebinding" \
    "lsm backend ordered late publication contention preserves the staged batch before WAL" \
    "docstore statement timeline current primary verifies receipt once and rejects a stale cut" \
    "docstore statement timeline skips retired votes and rejects a missing head" \
    "docstore statement timeline recovery distinguishes context inbox records from orphaned intents" \
    "docstore statement timeline bounds resolution scans to one transaction" \
    "docstore statement timeline captures enriched resolution before the first visibility write" \
    "docstore statement timeline reserves and resolves with real transaction intents" \
    "published Raft prefix survives driver contention but not leader or mount loss" \
    "data raft read safety barrier releases canceled decision readback" \
    "data raft read safety barrier excludes persisted but uninstalled snapshots" \
    "data raft read safety barrier recovers a completed cursor without another callback" \
    "retained read client search cohort recovers through a delayed completed prefix" \
    "retained read client search cohort restarts every completion phase from durable state" \
    "retained read client search cohort isolates transient owner admission from healthy windows" \
    "managed raft progress driver publishes source failure" \
    "managed raft progress driver coalesces request wakes without accelerating ticks" \
    "retained read client search cohort aligns sparse logical windows in bounded waves" \
    "retained read client search cohort counts work against retry cadence" \
    "retained read client search cohort isolates installing bounds and rediscovers displaced owners" \
    "retained read client search cohort bounds graph and ranked cleanup to one owner allowance" \
    "retained read client search cohort shares one immutable cleanup allowance across retries and owners" \
    "retained read client search cohort expires immutable replacements and cancels between closes without skipping fences" \
    "retained read client search cohort bounds preparation and retained pin transport by the same allowance" \
    "retained read client search cohort releases a failed graph pin after its fence and before readmission" \
    "retained read client search cohort bounds joined snapshot renewal and release without retaining SQL cancellation" \
    "distributed join rejects delivery when the request ends during retained snapshot release" \
    "retained read client search cohort interrupts only failed published pin cooldowns on local apply" \
    "retained read client search cohort drains a statement owner after the last shared pin" \
    "retained read client search cohort keeps one pin when its completed prefix advances" \
    "retained read client search cohort bounds completed prefix refresh to one Raft mount" \
    "scan profiling separates elapsed and same thread CPU" \
    "history preflight pairs the latest completion with its own attempts" \
    "worker IO counters measure span deltas across wrap" \
    "projected root fields evaluate hourly scan predicates without scratch allocations" \
    "projected root fields compile signed date bounds once for scalar and array predicates" \
    "projected root fields preserve member semantics and nested fallback" \
    "paired row filters share one projection for exact ranges and exclusions" \
    "aggregation completeness over pinned ranked rows only scans uncovered histogram ranges" \
    "aggregation completeness over pinned ranked rows schedules the fifth reader while the first is held" \
    "retained read client search cohort shares one cooldown across inline reserved owners" \
    "retained read client search cohort spends owner cooldown on unvisited ranges" \
    "retained read client search cohort attributes only the work of each retried shard" \
    "retained read client search cohort advances past a blocked owner and unwinds holes" \
    "retained read client search cohort recognizes partial advances of a tied frontier" \
    "retained read client search cohort keeps a fixed cut as unequal upper bounds cross it" \
    "retained read client search cohort preserves idle close wakes across control rounds" \
    "retained read client search cohort preserves idle close slices across lookup timeouts" \
    "retained read client search cohort checks idle close leadership and active ownership" \
    "hosted participant bulk acknowledgements preserve delivery errors without renegotiation" \
    "time series projected batches share the hourly range instant only with its histogram field" \
    "statement repair rejects invalid live cursors and closes on ordered lookup failure" \
    "statement repair recognizes only complete canonical primary rows for projected scans" \
    "statement repair advances one pinned live cursor across page resets and reseeks across gaps" \
    "statement repair cancels and retries paired primary and live cursors across persisted LSM pages" \
    "statement repair resumes replica local temporal replacement at replay 2 of 2 without a new write" \
    "statement repair reports observed primary and replay capture conflicts separately" \
    "statement repair requires the exact histogram source path for temporal substitution" \
    "statement repair retires deferred progress before an index name can be reused" \
    "statement repair reuses decoded histogram plans without bypassing filters or authority" \
    "statement repair checks typed source paths even when a JSON conjunct supplies the temporal range" \
    "statement repair keeps range counts and exterior mappings authoritative on empty temporal owners" \
    "statement repair folds untouched temporal owners on their original empty cut" \
    "statement repair folds untouched temporal owners on their original empty cut on Lite" \
    "time series RFC3339 fields preserve signed instants and reject nondecimal bytes" \
    "datetime shared contract rejects malformed signed fields and normalizes UTC" \
    "time series projected scalar rows agree with stored predicates on unique payloads" \
    "time series projected scalar rows borrow strings and decline invalid documents atomically" \
    "time series projected batches check cancellation and owner order on repeated timestamps" \
    "time series projected timestamps preserve hourly bins on repeated and unique pages" \
    "time series projected timestamps fold signed boundaries and high cardinality in row order" \
    "time series projected timestamp reuse owns page keys and bypasses high cardinality" \
    "time series projected timestamps never reuse a key-dependent inclusion or exclusion" \
    "time series projected timestamps agree with ordinary rows on hourly filters and JSON boundaries" \
    "time series projected timestamps bind a compound date match to its distinct column" \
    "time series projected scalar and ordinary rows agree on hourly filters and JSON boundaries" \
    "time series projected scalar numeric columns agree across a late array decline" \
    "published text query pins multiple text indexes with membership operator names as filter references" \
    "published text query pins multiple text indexes with vectors on Lite" \
    "published text query pins multiple text indexes with vectors on LSM" \
    "aggregation completeness over pinned ranked rows revalidates live policy through routing sessions" \
    "aggregation completeness over pinned ranked rows binds one authoritative policy per descriptor batch" \
    "aggregation completeness over pinned ranked rows reclaims temporal wire scratch before delivery" \
    "aggregation completeness preserves global ranked scores and metrics after writes to two fenced owners" \
    "retained read client search cohort joins physical windows before interval validation" \
    "docstore statement timeline cold coordinator rejects a partial batch and recovers one instant" \
    "returned statements require a local matching identity, unused key and exact owner permit" \
    "storage.hot_standby client marker binds both outbox identities and rejects damaged links" \
    "protected owner-local statement pins across storage.hot_standby replay and promotion" \
    "storage.hot_standby a later pending apply cannot revoke an acknowledged client receipt on reopen" \
    "mutation admission binds replay to the recorded digest and applied result" \
    "identified forwarding escapes a literal table and requires one acknowledged claim independent of intent" \
    "QuePaxa scheduled followers share bounded executor capacity across shards" \
    "QuePaxa scheduled voters cannot occupy every worker behind a stalled shard" \
    "QuePaxa journaled CREATE enrolls timeline support before submission and reuses it after restart" \
    "QuePaxa routed rows survive a linked owner restart" \
    "QuePaxa mounted votes and artifact controls reject stale projections before dispatch" \
    "QuePaxa mounted baseline checks exact prefix and recovers a lost protocol response" \
    "QuePaxa mounted finalized split validation keeps the quorum deadline and cancellation" \
    "QuePaxa mounted split only lets an alternate voter release an existing grant" \
    "QuePaxa mounted split cutover separates legacy finalization from the exact statement decision" \
    "QuePaxa mounted delivered projection reuses only the unchanged unsplit quorum cut" \
    "QuePaxa two mounted groups isolate a withheld storage completion" \
    "QuePaxa two mounted groups expire an orphaned prepare after coordinator replacement" \
    "QuePaxa two mounted groups recover a decision after coordinator replacement" \
    "QuePaxa shard work transfers between voters after a durable statement drain" \
    "QuePaxa inherited statement replay requires the verified successor log and ends before mount" \
    "QuePaxa inherited statement replay binds a replaced voter ordinal to its certified installation" \
    "QuePaxa successor work reasserts only the unsealed close at its exact parent cut" \
    "QuePaxa mounted protected compaction preserves backend markers after live transfer admission" \
    "statement proof decoder cannot be inferred from an activated storage marker" \
    "docstore statement timeline native mount verifies the donor and moves sealed receipts across pages" \
    "storage.db snapshot admission rechecks scan authority at progress rows and completion" \
    "data raft apply store verifies transfer keys against durable directory markers and exact handoff floors" \
    "data raft apply store accepts an unframed directory body only at its verified native return floor" \
    "data raft apply store verifies transfer keys against the returned checkpoint receipt set" \
    "data raft apply store verifies transfer keys only after the complete scoped payload" \
    "data raft apply store verifies transfer keys and pins Raft and QuePaxa journals through publication" \
    "data raft apply store managed snapshot seals spool and logical export for an independent recipient" \
    "storage.db snapshot admission pins named embedding values and rechecks their source grants" \
    "retained read client search cohort obtains a published generation for an authorized graph-only traversal" \
    "aggregation completeness over pinned ranked rows requires proof for every clipped group count" \
    "source owner visibility wait bounds descriptor acquisition" \
    "retained read client search cohort cancels routing on the first lookup, refresh and retry" \
    "retained read client search cohort ordinary status keeps one deadline through admission and owner readback" \
    "statement participant protocol preflight skips busy voters inside one fenced observation" \
    "statement decision protocol preflight reuses votes only across same-owner progress"
[[ "$stage" != component ]] || exit 0
if [[ "$requested" == release-components ]]; then
    [[ -x "$prefix/bin/antfly" ]]
    echo "Release components verified in $reports. Packaged drills still required."
    exit 0
fi

# Every role must use the binary built above and a disposable local endpoint.
unset ANTFLY_E2E_METADATA_BIN ANTFLY_E2E_DATA_BIN ANTFLY_CLI_BIN ANTFLY_E2E_QUEPAXA \
    ANTFLY_STATEFUL_URL ANTFLY_SERVERLESS_URL ANTFLY_STATEFUL_API_ROOT
export ANTFLY_BIN="$prefix/bin/antfly" \
    ANTFLY_E2E_STATEFUL_RAFT=1 ANTFLY_E2E_DISABLE_PROCESS_REUSE=1 \
    ANTFLY_HOURLY_TIMELINE_TABLE=hourly_activation \
    ANTFLY_HOURLY_FORCE_SCAN=1 ANTFLY_HOURLY_RETIREMENT=1
[[ -x "$ANTFLY_BIN" ]]
runner=(uv run --project e2e/antfly python)
if [[ -n "${ANTFLY_TEST_PYTHON:-}" ]]; then
    runner=("$ANTFLY_TEST_PYTHON")
fi
if [[ "$stage" == release ]]; then
    # Exercise public proof serialization and the same server used for the
    # distributed tests. Do not let the Sources check build another binary.
    ANTFLY_SOURCES_KNOWLEDGE_SCALE="${ANTFLY_SOURCES_KNOWLEDGE_SCALE:-6}" \
    GOMAXPROCS=1 "${runner[@]}" ../scripts/ci/check_source_native.py \
        --no-build --binary "$ANTFLY_BIN" 2>&1 | tee "$reports/sources.log"
    # Go's test runner exits successfully when a filter matches no
    # tests or an opt-in case skips. Require the actual public reads.
    for observed in \
        TestLocalAntflyCheckpointRead \
        TestNativeSourceKnowledgeCardinality TestNativeSourceKnowledgeContributionACL \
        TestNativeSourceKnowledgeAfterRestart TestNativeSourceKnowledgeSharedAfterRestart \
        TestNativeSourceSearchStreams/published_text_preserves_scope_and_reports_freshness \
        TestNativeSourceSearchStreams/published_vector_uses_the_same_source_scope \
        TestNativeSourceSearchStreams/published_vector_rejects_a_removed_recipe_receipt \
        TestNativeSourceSearchStreams/published_vector_selects_top_k_after_resolving_the_full_scope; do
        grep -Eq "^[[:space:]]*--- PASS: $observed \([0-9]+[.][0-9]+s\)$" "$reports/sources.log" || {
            echo "Missing native Sources evidence for $observed" >&2
            exit 1
        }
    done
    # Exercise the installed client and the public Sources protocol from
    # the same revision. These tests otherwise skip without a client.
    export GREPAF_TEST_BINARY="$prefix/bin/grepaf"
    [[ -x "$GREPAF_TEST_BINARY" ]]
    "${runner[@]}" pkg/grepaf/tests/test_federation.py "$GREPAF_TEST_BINARY" \
        2>&1 | tee "$reports/grepaf.log"
    source_checks=(
        TestGrepafDistributedPublishedRead
        TestNativeCatalogPaginationIsCompleteAndSnapshotBound
        TestViewerRevocationAtFederatedDelivery
        TestRankedGrantRevokedDuringViewerRecheck
        TestFederationDisabledInferenceUsesRetrievalRecheck
        TestSourceInference
    )
    source_pattern=$(IFS='|'; echo "${source_checks[*]}")
    GOWORK=off GOMAXPROCS=1 go -C ../go/pkg/sources test -p 1 -count=1 -v \
        -run "^($source_pattern)$" . 2>&1 | tee "$reports/clients.log"
    for observed in "${source_checks[@]}"; do
        grep -Fq -- "--- PASS: $observed (" "$reports/clients.log" || {
            echo "Missing Sources client evidence for $observed" >&2
            exit 1
        }
    done
fi

run_case() {
    local report="$reports/$2.xml"
    "${runner[@]}" -m pytest -qs --junitxml="$report" \
        "e2e/antfly/${3:-test_hourly_statement}.py::$1"
    "${runner[@]}" - "$report" "${4:-1}" <<'PY'
import sys
import xml.etree.ElementTree as ET

cases = ET.parse(sys.argv[1]).findall(".//testcase")
if len(cases) != int(sys.argv[2]) or any(case.find("skipped") is not None for case in cases):
    sys.exit(f"Expected exactly {sys.argv[2]} executed workload(s)")
PY
}
run_profile() {
    run_case "test_hourly_statement_versions[$1]" "${2:-$1}"
}
run_case test_coordinator_stage_clocks_are_disjoint_in_compact_and_explicit_logs disjoint-clocks
run_case test_delivery_trace_keeps_observed_coordinator_stages_only coordinator-stages
run_case test_delivery_residual_pairs_disjoint_clocks_and_excludes_validation coordinator-clocks test_hourly_comparison
run_case test_capture_wait_partition_excludes_parallel_work_and_legacy_gaps capture-waits test_hourly_comparison
run_case test_seed_progress_requires_every_populated_range all-ranges test_hourly_comparison
run_case test_revision_window_uses_dispatch_and_confirmed_receipts revision-dispatch test_hourly_comparison
run_case test_revision_progress_rejects_stalled_reads_despite_quiet_catchup revision-stalled test_hourly_comparison
run_case test_revision_progress_distinguishes_unobserved_windows_and_legacy_controls revision-coverage test_hourly_comparison
run_case test_fixed_rate_reader_cannot_hide_missed_slot_with_duplicate_dispatch duplicate-dispatch test_hourly_comparison
for arm in upstream fresh; do
    run_case "test_release_does_not_qualify_a_routing_tail_with_only_a_maximum[$arm]" "materialized-window-$arm" test_hourly_comparison
done
run_case test_delivery_replay_pairs_unrounded_clocks_without_native_profiles delivery-samples test_hourly_comparison
run_case test_delivery_coverage_requires_verified_matching_routes_on_every_repeat delivery-coverage test_hourly_comparison
run_case test_logged_execution_separates_delivery_and_reports_missing_clocks logged-execution test_hourly_comparison
run_case test_scan_projection_counts_cover_logged_interval_not_just_slowest scan-projections test_hourly_comparison
run_case test_pending_create_waits_for_statement_readiness pending-create
run_case test_activation_requires_a_complete_statement activation-proof
run_case test_split_faults_recognize_tagged_statement_install_actions install-gates test_hourly_split
run_case test_owner_link_resolution_evidence_correlates_producer_prepare prepare-trace test_online_merge_recovery
run_case test_owner_link_resolution_evidence_distinguishes_status_and_participant probe-trace test_online_merge_recovery
run_case test_dag_activation_probe_does_not_probe_its_own_forwarded_requests activation-forward test_online_merge_recovery
run_case test_dag_activation_probe_defers_only_the_first_armed_binding_read activation-busy test_online_merge_recovery
run_case test_owner_link_fault_drops_only_one_sealed_vote_observation sealed-vote-probe test_online_merge_recovery
run_case test_rolling_statement_decoder_fault_is_scoped_to_the_merge_roster merge-decoder-probe test_online_merge_recovery
run_case test_dag_assignment_rechecks_shards_displaced_by_a_later_handoff assignment-handoff test_graph
for retry in False True; do
    run_case "test_split_ack_fault_tracks_the_observed_write[$retry]" "seal-retry-$retry" test_hourly_split
done
run_case test_published_operations_exclude_preexisting_evidence published-operations test_hourly_participant_loss
run_case test_replacement_requires_all_voters_and_their_own_statement_floor replica-coverage test_hourly_participant_loss
run_case test_pending_indexed_seed_preserves_delivery_evidence seed-evidence test_hourly_participant_loss
run_case test_disjoint_commit_requires_current_decision_on_each_coordinator_voter coordinator-proof test_hourly_participant_loss
run_case test_hourly_admission_timeout_accounting timeout-accounting
run_case test_fresh_comparison_rejects_internal_admission_failures internal-admission test_hourly_comparison
run_case test_tagged_progress_requires_both_native_paths tagged-progress
run_case test_fence_profile_distinguishes_contention_and_rejects_partial_traces fence-profile
run_case test_storage_charges_exclude_other_metrics_and_labels storage-charges
run_profile stress-small
[[ "$stage" != small ]] || exit 0
run_profile stress-medium
# Require real post-seal handoff and drain every multi-shard decision.
# The one-row freshness probe falls outside retirement trace accounting.
run_convergence() {
    ANTFLY_STATEMENT_PHASES=1 ANTFLY_COMPARISON_ARM=fresh \
        ANTFLY_COMPARISON_SIZE="$2" ANTFLY_COMPARISON_WORKLOAD="$3" \
        ANTFLY_COMPARISON_CONVERGENCE_ONLY=1 ANTFLY_COMPARISON_DRAIN=1 ANTFLY_READER_PERIOD_MS="$4" \
        ANTFLY_COMPARISON_REPORT="$reports/$1.json" \
        run_case test_hourly_comparison "$1" test_hourly_comparison
}
run_convergence handoff small isolated 0
[[ "$stage" != medium ]] || exit 0
# Each pause is confined to one disposable fixture. The sibling must
# finish its writes, read barriers and aggregations before release.
ANTFLY_LOG_FLIGHT_RECORDER=1 ANTFLY_TEST_PARK_ORDERED_COMMIT=1 run_case test_ordered_storage_managed_isolation isolation-commit
ANTFLY_LOG_FLIGHT_RECORDER=1 ANTFLY_TEST_PARK_ORDERED_ROWS=1 run_case test_ordered_storage_managed_isolation isolation-rows
ANTFLY_TEST_PARK_ORDERED_CONTROL=1 run_case test_changefeed_control_apply_allows_other_groups isolation-control test_cdc
ANTFLY_LOG_FLIGHT_RECORDER=1 ANTFLY_TEST_PARK_ORDERED_PROJECTION=1 run_case test_ordered_storage_managed_isolation isolation-projection
# Probe empty tables immediately after CREATE and after a short idle period.
# Both paths must serve a consistent first read without retries.
run_profile activation-0-1-0
run_profile activation-0-4-0
run_profile activation_paced-0-4-0
# Verify actual structured records, including delivery checks which run
# after the profile is serialized. Keep all-event logging out of timing runs.
ANTFLY_HOURLY_DIAGNOSTICS=1 ANTFLY_SLOW_OPERATION_MS=0 run_profile indexed-8192-4-40 coordinator-diagnostics
run_profile restart_indexed-960-4-8
run_case 'test_distributed_minimum_revisions[1]' minimum-single test_aggregations
run_case 'test_distributed_minimum_revisions[3]' minimum-multi test_aggregations
run_case 'test_grouped_hourly_statement[1]' grouped-hourly-1 test_aggregations
run_case 'test_grouped_hourly_statement[3]' grouped-hourly-3 test_aggregations
# Run both native consensus engines, including single-range CREATE.
(
    unset ANTFLY_E2E_STATEFUL_RAFT
    ANTFLY_E2E_QUEPAXA=1 run_case test_distributed_sorted_snapshot_rechecks_reader_grant sorted-reader-grant test_distributed_query_finalization 2
    ANTFLY_E2E_QUEPAXA=1 run_case test_distributed_sorted_first_page_uses_typed_statement_window sorted-first-page test_distributed_query_finalization 2
    if [[ "$stage" == release ]]; then
        ANTFLY_E2E_STATEFUL_RAFT=1 run_case test_stateful_dag_activation_preserves_existing_edges_and_atomic_reparenting graph-authority test_graph
        ANTFLY_E2E_STATEFUL_RAFT=1 run_case test_stateful_dag_activation_reports_preexisting_cycle graph-cycle test_graph
        ANTFLY_E2E_STATEFUL_RAFT=1 run_case test_dag_activation_drains_a_prepared_follower graph-follower test_graph 2
        run_case test_selected_artifact_field_logical_queries_find_published_pdf_pages projected-pages test_artifacts 3
        ANTFLY_E2E_QUEPAXA=1 run_case test_quepaxa_first_backup_requires_decoder_activation backup-decoder test_backup_restore 6
        ANTFLY_E2E_QUEPAXA=1 run_case test_three_by_three_automatically_admits_online_document_merge merge-admission test_backup_restore 2
        ANTFLY_E2E_QUEPAXA=1 run_case test_five_voter_merge_waits_for_rolling_data_upgrade merge-decoder-upgrade test_online_merge_recovery
        ANTFLY_E2E_QUEPAXA=1 run_case test_published_restore_merges_online merge-restored test_backup_restore 2
        ANTFLY_E2E_QUEPAXA=1 run_case test_distributed_document_truncate truncate-rejoined test_system_catalog 2
        ANTFLY_E2E_QUEPAXA=1 run_case test_distributed_sql_scope_retirement scope-retirement test_system_catalog 2
        ANTFLY_E2E_QUEPAXA=1 run_case test_hosted_cross_shard_dag_survives_authority_loss graph-reparent test_graph 2
        ANTFLY_E2E_QUEPAXA=1 run_case test_hosted_dag_transactions_across_replica_sets graph-delivery test_graph 6
        ANTFLY_E2E_QUEPAXA=1 run_case test_hosted_dag_source_rejects_stale_activation_fences graph-fences test_graph 2
        ANTFLY_ARTIFACT_UPLOAD_JOURNAL=1 ANTFLY_E2E_QUEPAXA=1 run_case test_hosted_generated_dag_publication graph-publish test_graph 4
        # One public contract. Do not allow backend selection or a skip to
        # turn a partial matrix into passing release evidence.
        unset ANTFLY_STATEFUL_URL
        if [[ -n "${ANTFLY_QUALIFY_ENCRYPTED_VOLUMES:-}" ]]; then
            # Keep both independent pins in the build log. The archived driver
            # is evidence for offline audit only. Live drills use this checkout.
            (
                export PYTHONPATH="$PWD/../scripts${PYTHONPATH:+:$PYTHONPATH}"
                cp bench/consensus/hosted_catalog_recovery.py "$reports/hosted_catalog_recovery.py"
                fixtures_sha256=$("${runner[@]}" -B -c \
                    'from recovery.encryption_release import fixture_digest; print(fixture_digest())')
                echo "encryption release fixtures_sha256=$fixtures_sha256"
                "${runner[@]}" -B -m recovery.encryption_release --binary "$ANTFLY_BIN" \
                    --component-log "$reports/component.log" --fixtures-sha256 "$fixtures_sha256" \
                    > "$reports/encryption-release.json"
                "${runner[@]}" -B - "$reports" "$fixtures_sha256" <<'PY'
import sys
from pathlib import Path

from recovery.encryption_release import retained_report_digest

root = Path(sys.argv[1])
digest = retained_report_digest(
    root / "encryption-release.json", root / "hosted_catalog_recovery.py", sys.argv[2]
)
print(f"encryption release report_sha256={digest}")
PY
            )
        fi
        ANTFLY_E2E_QUEPAXA=1 run_case test_identified_increment_survives_lost_reply_and_restart receipt-recovery test_replication_conformance 4
        ANTFLY_E2E_QUEPAXA=1 run_case test_concurrent_identified_increment_survives_recovery concurrent-receipts test_replication_conformance 4
        ANTFLY_E2E_QUEPAXA=1 run_case test_identified_increment_across_graph_admission receipt-constraints test_replication_conformance 4
        ANTFLY_E2E_QUEPAXA=1 run_case test_concurrent_statement_consistency concurrent-statements test_replication_conformance 4
        run_case test_standalone_identified_increment_recovers_after_restart local-reopen test_standalone_identified_batch
        ANTFLY_E2E_QUEPAXA=1 run_case test_identified_insert_replays_after_schema_change receipt-schema test_replication_conformance 4
        ANTFLY_E2E_QUEPAXA=1 run_case test_hosted_dag_backfill_publishes_existing_edges predicate-guard test_graph 2
        run_case test_standby_promotion_recovers_lost_identified_increment_reply standby-fenced test_standby_identified_batch
        run_case test_standby_identified_receipts_track_independent_acknowledgements standby-acknowledgements test_standby_identified_batch
        ANTFLY_E2E_QUEPAXA=1 run_case test_windowed_batch_replays_through_nonvoter_after_cold_quorums receipt-window test_replication_recovery
        ANTFLY_E2E_QUEPAXA=1 run_case test_identified_dag_reservation_rejects_after_index_removal graph-reservation-recovery test_graph 2
        ANTFLY_E2E_QUEPAXA=1 run_case test_identified_batch_replays_across_dag_index_activation graph-idempotent test_graph 2
        ANTFLY_E2E_QUEPAXA=1 run_case test_identified_dag_receipt_survives_source_shard_split graph-receipt-split test_graph 4
        ANTFLY_E2E_QUEPAXA=1 run_case test_identified_dag_receipt_survives_online_merge graph-receipt-merge test_graph 4
        ANTFLY_E2E_QUEPAXA=1 run_case test_document_mutations_survive_cold_catalog_and_data_quorums receipt-cold test_replication_recovery 2
        ANTFLY_E2E_QUEPAXA=1 run_case test_encrypted_five_voter_merge_recovers_full_text merge-five-voter test_backup_restore
        (
            export ANTFLY_E2E_QUEPAXA=1
            # A storage-only run validates the engine contract. Encrypted
            # volume qualification must use the isolated volume fixture.
            if [[ -z "${ANTFLY_QUALIFY_ENCRYPTED_VOLUMES:-}" ]]; then
                export ANTFLY_E2E_INDEX_STORAGE_ONLY=1
            fi
            run_case test_default_text_rechecks_generated_chunk_source_grants mixed-member-access test_context_sources_auth 2
            run_case test_distributed_member_sort_cursor_keeps_both_identities sorted-members test_distributed_query_finalization 2
            run_case test_distributed_direct_enrichment_gate prepared-direct-commit test_commit_requirements 2
            run_case test_encrypted_direct_merge_cold_restart direct-vector-merge test_encrypted_direct_merge 2
            run_case test_encrypted_mixed_merge_rejoin generated-vector-merge test_encrypted_mixed_merge 5
            run_case test_encrypted_generated_sparse_merge_restarts generated-sparse-merge test_encrypted_mixed_merge 2
            run_case test_encrypted_guarded_merge_adoption_restarts generated-vector-seal test_encrypted_mixed_merge
            ANTFLY_TEST_INELIGIBLE_MERGE_PAGE=1 run_case test_encrypted_mixed_merge_retries_after_generated_page_refusal generated-vector-rollback test_encrypted_mixed_merge 2
        )
    fi
    ANTFLY_E2E_QUEPAXA=1 run_case test_statement_merge_survives_cold_quorums merge-cold test_statement_merge 8
    ANTFLY_E2E_QUEPAXA=1 ANTFLY_TEST_UNAVAILABLE_OCR_DECODER=1 run_case test_region_recovery_with_unavailable_decoder ocr-region-refusal test_distributed_artifact_replay 2
    ANTFLY_E2E_QUEPAXA=1 ANTFLY_TEST_UNAVAILABLE_OCR_DECODER=1 run_case test_review_with_unavailable_decoder ocr-review-refusal test_distributed_artifact_replay 2
    ANTFLY_E2E_QUEPAXA=1 ANTFLY_TEST_HOLD_MERGE_PAGE=1 run_case test_statement_merge_resumes_after_metadata_owner_loss merge-interrupted test_statement_merge 4
    ANTFLY_E2E_QUEPAXA=1 ANTFLY_TEST_INELIGIBLE_MERGE_PAGE=1 run_case test_statement_merge_rolls_back_ineligible_page merge-rollback test_statement_merge 2
    ANTFLY_E2E_QUEPAXA=1 run_case test_distributed_grouped_generation_survives_cold_data_quorum grouped-cold test_grouped_sources 2
    ANTFLY_E2E_QUEPAXA=1 ANTFLY_TEST_HOLD_MERGE_RECEIPT=1 run_case test_statement_merge_recovers_split_receiver_before_publication merge-receipt test_statement_merge 2
    run_case 'test_single_range_hourly_activation[raft]' single-raft test_mounted_statement
    ANTFLY_E2E_QUEPAXA=1 run_case 'test_single_range_hourly_activation[quepaxa]' single-quepaxa test_mounted_statement
    run_case test_raft_hourly_activation raft-voters test_mounted_statement
    ANTFLY_E2E_QUEPAXA=1 run_case test_mounted_hourly_activation mounted test_mounted_statement
    run_case 'test_statement_delivery[raft]' delivery-raft test_statement_delivery
    ANTFLY_E2E_QUEPAXA=1 run_case 'test_statement_delivery[quepaxa]' delivery-quepaxa test_statement_delivery
)
[[ "$stage" != isolation ]] || exit 0
# Require read-your-writes from a durable proposal through live rotations
# and after losing the process before delivery. Never replay the mutation.
for phase in live live-inline restart restart-visible restart-indexed restart-coalesced; do
    ANTFLY_COMPARISON_ARM=fresh run_case "test_hourly_decision_floor[$phase]" "proposal-$phase" test_hourly_comparison
done
# A separate write-level run must serve a nonempty delta under replay.
# Keep the seed and final rotation fully indexed, as in the timed controls.
ANTFLY_HOURLY_PENDING=1 run_profile distributed_fallback-960-16-20 pending-delta
# Exercise idle ranges and confirm ordinary seed and rotation decisions
# retire on both indexed and scan routes. Include replacement through DDL.
# Reproduce the single-shard backfill before comparing distributed reads.
run_profile backfill-8192-1-0
for profile in tagged-960-16-10 empty_ranges-960-4-0 backfill-8192-4-0 \
    indexed-8192-4-40 bounded_scan-8192-4-40 plain-8192-4-40; do
    run_profile "$profile"
done
run_case test_statement_late_enrollment late-enrollment
for phase in initial late; do
    run_case "test_hourly_index_activation_write[$phase]" "index-$phase"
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
run_case test_public_changefeed_bootstraps_multiple_partitions_and_replays owner-controls test_cdc
run_case test_public_changefeed_multiple_tables_use_independent_row_filters owner-control-filters test_cdc
# Every role must run the qualified artifact. Require the individual
# fault variants by name so a narrowed parameter list fails the gate.
(
    unset ANTFLY_E2E_STATEFUL_RAFT
    ANTFLY_E2E_QUEPAXA=1 run_case \
        "test_manual_split_requires_enrolled_quorum_before_reservation[quepaxa]" "pending-split" test_backup_restore
    for backend in raft quepaxa; do
        ANTFLY_E2E_QUEPAXA=1 run_case \
            "test_store_root_enrollment_survives_cold_catalog[$backend]" "cold-enrollment-$backend" test_backup_restore
        ANTFLY_E2E_QUEPAXA=1 run_case \
            "test_distributed_changefeed_replays_snapshot_after_cold_voters[$backend]" "owner-controls-$backend" test_changefeed_cluster
        ANTFLY_E2E_QUEPAXA=1 run_case \
            "test_changefeed_starts_on_published_restore[$backend]" "owner-restore-$backend" test_changefeed_cluster
        ANTFLY_E2E_QUEPAXA=1 run_case \
            "test_published_restore_splits_middle_range_and_recovers_cold_quorums[$backend]" "owner-restore-split-$backend" test_backup_restore
        ANTFLY_E2E_QUEPAXA=1 run_case \
            "test_changefeed_continues_after_manual_shard_split[$backend]" "owner-split-$backend" test_changefeed_cluster
    done
    ANTFLY_E2E_QUEPAXA=1 run_case test_disjoint_hourly_activation disjoint test_mounted_statement
    ANTFLY_E2E_QUEPAXA=1 run_case 'test_quepaxa_cross_table_batch_survives_coordinator_loss[three_by_three_backup_cluster0-transaction_resolve]' cross-table-loss-que test_hourly_participant_loss
    for cut in commit prepare proposal lost_ack unchanged index_ddl; do
        ANTFLY_E2E_QUEPAXA=1 run_case "test_disjoint_completion[$cut-three_by_three_backup_cluster0-transaction_resolve]" "disjoint-$cut" test_hourly_participant_loss
    done
    # Every scoped predicate, join and projected field must stay on the
    # same cut through replacement, interrupted admission and revocation.
    run_case test_hourly_ranked_reachable_replacements scoped-replacement test_hourly_reachable
    for backend in raft quepaxa; do
        for shards in 1 2; do
            ANTFLY_E2E_QUEPAXA=1 run_case "test_retained_query_finalizes_capture_replay_and_cursor_windows[$shards-$backend]" \
                "finalize-cursor-$shards-$backend" test_distributed_query_finalization
            for stage_name in reranker pruner; do
                ANTFLY_E2E_QUEPAXA=1 run_case "test_distributed_query_applies_${stage_name}[$shards-$backend]" \
                    "finalize-$stage_name-$shards-$backend" test_distributed_query_finalization
            done
        done
    done
    for relation in self distinct; do
        run_case "test_hourly_pinned_ranked_join[$relation]" "join-$relation" test_pinned_joins
    done
    run_case 'test_revoke_during_remote_join[join_delivery]' join-revocation test_pinned_joins
    run_case 'test_displaced_join_admission[join_delivery]' join-displacement test_pinned_joins
    for action in owner_replacement restore_forks_timeline catalog_activation; do
        run_case "test_hourly_$action" "$action" test_hourly_failover
    done
    if [[ "$stage" == release ]]; then
        run_case test_hourly_recover_owner_replacement cold-voters test_hourly_failover
    fi
    run_case 'test_hourly_remote_proposal[transaction_resolve]' remote-proposal test_hourly_participant_loss
    run_case 'test_hourly_lost_receipt_proposal[transaction_resolve]' lost-receipt-proposal test_hourly_participant_loss
    for transition in unchanged index_ddl; do
        run_case "test_hourly_index_ddl_during_resolution[$transition-transaction_resolve]" "resolution-$transition" test_hourly_participant_loss
    done
    run_case 'test_hourly_committed_participant_loss[transaction_resolve]' participant-loss test_hourly_participant_loss
    run_case 'test_cross_table_batch_survives_coordinator_loss[transaction_resolve]' cross-table-loss test_hourly_participant_loss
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
# Keep resource convergence separate from the release timings. A scrape
# may reuse observations, so require independent per-owner samples.
run_convergence drain medium concurrent 100
# A short run can miss accumulated debt. Require a fresh observation after
# all 1,200 decisions at full size, separate from the clean timing runs.
run_convergence release-drain release concurrent 100
# Reproduce the single-range controls from #2164 before the 16-shard soak.
# A seed write with an ambiguous outcome fails both profiles immediately.
for profile in plain-32000-1-80 indexed-32000-1-80; do
    run_profile "$profile"
done
# With no temporal index, the bounded histogram must stream beyond the
# flat candidate budget and exclude rows outside the requested window.
run_profile bounded_scan-120000-16-0
export ANTFLY_HOURLY_BATCHES=1200 ANTFLY_HOURLY_RESOURCES=1
run_profile distributed-120000-16-20
