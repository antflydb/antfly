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

"""Evidence contract for migrations within one replication backend.

These are current-writer cases. A released writer has a separate, pinned
capability inventory and must never be inferred from this matrix.
"""

import hashlib
import re
from dataclasses import dataclass, field
from functools import partial

from .evidence import canonical_json_sha256
from .key_dependency import valid_nonempty_pin
from .quepaxa_journals import confirmed_learner_progress

FOCUS = "encrypted-migration"
TEST = "test_replication_encryption_lifecycle"
MODES = ("document", "relational")
VOTER_TEXT_INDEX = "full_text_index_v0"
# Cover both archive operations on each backend. Neither operation
# describes the later, independent rewrap of live directory envelopes.
ARCHIVE_OPERATION = {"document": "rewrap", "relational": "rotate"}
COMMON = frozenset(
    {
        "plaintext",
        "backup",
        "archive_handoff",
        "interruption",
        "cancellation",
        "resume",
        "restore",
        "enrollment",
        "rewrap",
        "reader_rewrap",
        "retirement",
        "post_recovery",
        "indexes",
        "artifacts",
        "journals",
        "checkpoints",
        "retained",
        "restart",
    }
)
VOTERS = frozenset({"replacement", "rejoin", "reader_rejoin"})
PRIVATE_VOTERS = VOTERS | {"cancelled_owners", "learner_resume"}
STANDBY = frozenset(
    {
        "independent_keys",
        "seed",
        "replay",
        "reader_replay",
        "reader_fencing",
        "acknowledgement",
        "promotion",
        "fencing",
        "archives",
    }
)
# Pins belong to engine read handles, not to API response bodies. Each
# of these regressions exercises both modes, revocation and reclamation.
READER_TESTS = {
    "raft": "opaque protected Raft snapshot authenticates the cut and rekeys the cold recipient",
    "quepaxa": "opaque protected QuePaxa encrypted readers survive interrupted learner enrollment",
    "hot_standby": "protected owner-local statement pins across storage.hot_standby replay and promotion",
}
PROOF_TESTS = {
    "raft": "statement hybrid scale authenticates 4096 placements across a cold checkpoint",
    "quepaxa": "statement hybrid scale authenticates 4096 placements across a cold QuePaxa checkpoint",
}
# A successful restore cannot establish whether a refused or unconfirmed
# metadata write was replayed. Require transport and state-machine evidence.
BACKUP_ADMISSION_TESTS = (
    "SQL pgwire native metadata system catalog mutation distinguishes pre-dispatch rejection from an ambiguous response",
    "SQL pgwire native metadata RPC preserves explicit submission evidence",
    "backup preparation preserves interruption errors",
    "backup cohort admission waits for producer drain without advancing or replaying unknown outcomes",
    "backup cohort discovery pins the repository and plan across concurrent progress",
    "backup cohort recovery binds published owner seals and retained artifacts before reclamation",
    "backup cohort recovery binds published owner seals to the exact attempt marker for a public alias",
    "backup cohort ambiguous publication requires exact durable state without resubmission",
)
CATALOG_RECOVERY_TESTS = (
    *BACKUP_ADMISSION_TESTS,
    "file checkpoint preserves metadata snapshot encoding and authenticates the mapped payload",
    "file checkpoint preserves metadata snapshot cut and witness checks in streaming inspection",
    "file checkpoint preserves metadata snapshot authority across compacted and rebuilt catalog rewrap",
    "file checkpoint preserves metadata snapshot through interrupted compacted catalog voter rebuild",
    "SQL command fence ordinary catalog DDL journals exact topology outcomes across cold replicas and eviction",
    "SQL scope retirement native admission retains exact outcomes and cancellation across cold standalone Raft and snapshot owners",
    "SQL scope retirement raced committed definition and topology commands preserve custody without blocking later entries",
    "SQL scope retirement native drainage fences new commands preserves completion and retains exact cold proof",
    "SQL scope retirement physical children borrow exact root custody without independent catalog publication",
    "SQL native generation retirement canonical fence survives repeated successor boots and rejects canceled or foreign history",
    "SQL native generation retirement cold loss evidence outlives public job expiry without deciding named custody",
    "SQL native generation retirement counted publication rejoins exact loss proof across cold verification",
)

# A coordinator can retry a read under its original pins or a write with
# proof of no effect. Recovery of an uncertain write observes durable state.
REPLICA_RETRY_TESTS = (
    "retained read client search cohort certifies catalog timeout only before a mounted BEGIN",
    "retained read client search cohort preserves a cold fence refusal only on internal admission expiry",
    "distributed txn preparation retries a recovering owner only inside the original read budget",
    "distributed txn topology admits online copy but fences freeze cancellation and stale epochs",
    "bound source admission only certifies stale catalog rejection before BEGIN",
    "std http executor retains socket write failures and uncertain delivery",
    "storage.hot_standby http client and replication reconnect only before mutation delivery",
    "retained read client search cohort uses delivery evidence only for unpublished admission",
    "retained read client search cohort refreshes a stalled local prefix once without losing other pins",
    "QuePaxa statement queue confirms a lost proposal reply only after the exact row result",
    "QuePaxa statement queue checks exact receipts outside the statement timeline",
    "QuePaxa slot admission distinguishes writer contention from cancellation and deadline expiry",
    "remote table routing bounds slow authority probes and preserves the original deadline",
    "data server tracks fresh QuePaxa visibility writes until submission and apply",
    "data server keeps upstream replication availability failures nonfatal",
    "QuePaxa statement queue scheduled closes defer warming sealed or superseded mounts",
    "QuePaxa statement queue allows retry only before a fresh row can have effects",
    "QuePaxa statement queue resolves an interrupted apply only from its checkpointed row result",
    "QuePaxa statement queue splits only on a witnessed no-effect intent rejection",
    "QuePaxa statement queue separates histories and never replays ambiguous followers",
    "QuePaxa HTTP read admission repairs a local vote that arrived before frozen capture",
    "wal replica state proves supersession only for a committed replacement at the exact index",
    "managed coordinator retries only writes proven to have no effect",
    "remote metadata source backs off between complete catalog passes while polling cancellation",
)

# Directory markers, decoder advertisements and published receipt sets
# carry different authority. Require the storage and consensus decisions
# from the same package as the live migration drills.
CHECKPOINT_HANDOFF_TESTS = (
    "QuePaxa mounted protected compaction preserves backend markers after live transfer admission",
    "statement proof decoder cannot be inferred from an activated storage marker",
    "data raft apply store verifies transfer keys against durable directory markers and exact handoff floors",
    "data raft apply store accepts an unframed directory body only at its verified native return floor",
    "data raft apply store verifies transfer keys against the returned checkpoint receipt set",
    "data raft apply store verifies transfer keys only after the complete scoped payload",
    "data raft apply store verifies transfer keys and pins Raft and QuePaxa journals through publication",
    "data raft apply store managed snapshot seals spool and logical export for an independent recipient",
)

# Both empty and populated images need a validated range counter before
# the local producer can prove graph coverage on a restored generation.
# Group producers use their own baseline and debt, including on indexes
# that also consume ordinary document inputs.
EMBEDDED_RECOVERY_TESTS = (
    "complete embedded database image restores validated range count without dense targets",
    "complete embedded database image restores an explicit zero range count",
    "producer readiness local receipt migration finishes graph admission before explicit idle returns",
    "producer readiness local receipt migration ignores a retired scheduler selection only",
    "producer readiness local receipt migration rescans a job moved behind the cursor",
    "producer readiness local receipt migration leaves unselected chunk and embedding coverage pending",
    "producer readiness local receipt migration grouped graph survives reopen and retires stale primary debt",
    "producer readiness local receipt migration mixed graph still repairs its document source",
    "grouped sources production reads the table identity without a writer",
    "producer readiness local receipt migration rejects retargeting a live grouped graph",
    "producer readiness local receipt migration fences implicit text inputs across grouped producer swaps",
    "multi-source consumers participate in generation routing and preserve source isolation",
    "index alias admission fences transitive group identity on retained graph inputs",
    "index alias admission binds grouped inputs across storage layouts and default text",
    "index alias standalone rejects live graph group replacement before publication",
    "index alias standalone snapshot install preserves swaps receipts and stale CAS fences",
    "target index reconciliation retries reparenting only after an authorized consumer retirement",
    "target index reconciliation leaves withdrawn siblings to full producer catch-up",
    "target index reconciliation propagates a second producer refusal from a retained sibling",
    "capi native close refreshes a stale runtime before stopping the open worker",
    "capi native close rejects new work on a stopped open worker",
    "capi resolver replacement public wait requires serving admission after catalog commit",
    "bounded Lite retirement admission is retryable while uncertain publication is not",
    "capi maintenance capacity stalls preserve primary and unknown decisions",
    "capi embedded graph capacity admission respects the write receipt",
)

# Require both file-level checks and full operator executions. An encrypted
# spool alone cannot establish that a builder or a join actually used it.
PROTECTED_SCRATCH_TESTS = (
    "encrypted full text scratch spills authenticated pages and rejects a damaged block",
    "encrypted full text scratch rejects replay after truncation and regrowth",
    "scratch storage seals atomic patches, protects appends and retires keys with leases",
    "scratch storage rejects same-byte replacements across metadata and data operations",
    "vector block scratch-only builds preserve disposable protection through reader reuse and repair",
    "enrolled source vector payloads retain scratch-only protection without a durable vector key",
    "protected directory text builder authenticates spill pages and pins replacement generations",
    "encrypted sparse scratch scores spill to authenticated file blocks",
    "encrypted full text scratch uses protected runs for root and named Lite builds after a cold reopen",
    "encrypted sparse scratch compacts and cold reopens directory and named Lite indexes",
    "backup preflight encrypted positional inventory uses the embedded companion and no archive scratch",
    "backup preflight plain and encrypted portable shards validate and publish without scratch",
    "lite restore staging authenticates promotion scratch before publishing the pinned export",
    "protected spill ordered single table retains typed binary projections",
    "protected spill joins wide hidden binary keys within a smaller transport budget",
    "protected spill retains matched flags for full outer join output",
    "protected spill streaming joins encrypt pages under a shared quota",
    "protected spill ordinary SQL spools encrypt before delivery under host and statement quotas",
    "protected spill rejects replay, swapped pages, truncation and partial edits to unauthenticated data",
    "protected spill scopes preserve quotas and isolate recycled shared run blocks",
    "protected spill default managers and scoped runs seal complete batches before dispatch",
    "SQL managed residual joins preserve same-key ties NULLs and empty sides under protected spill",
)

# Exercise the transition logic separately from its storage and HTTP adapters.
BACKUP_COORDINATOR_TESTS = (
    "backup bounds freeze retries and resets backoff only after progress",
    "cancellation and lease loss stop before any export",
    "incomplete and uncertain exports cannot publish",
    "uncertain publication remains fenced even without a cohort",
)
RESTORE_COORDINATOR_TESTS = (
    "restore owner batches precede publication and parent acknowledgement precedes resolution",
    "unknown publication is reconciled from durable state even after cancellation",
    "restore defers cleanup until a durable cancellation and distinguishes rejected input",
    "a retired worker cannot perform another operation or save a cursor",
    "bounded resume keeps the verified prefix and resets a stale phase",
    "a failed publication window checkpoints only earlier receipts",
    "an unknown delivery after publication retries only the unconfirmed window",
    "restore scheduler parks unchanged proposals and pending rewrite passes",
    "a canceled lease cannot abandon activation or erase the published decision",
    "a failed attempt cancels target owners and records the terminal rejection",
    "denied checkpoints do not manufacture progress",
    "unknown worker and phase values fail before issuing an owner command",
)
QUERY_COORDINATOR_TESTS = (
    "graph table queries have one fresh-topology retry",
    "hosted and local exhaustion translate only their own retryable failures",
    "partial failure cannot switch a pinned snapshot or retry through revocation",
    "empty pages require a grant and retained pages require current policy",
    "a delivered page never consumes a second grant",
    "shard paging spends one budget and publishes only a complete plan",
    "empty domains and numeric counts keep their distinct merge contracts",
)

# Independent storage checks exercise the same read paths without
# exporting storage identities in a grant or a distributed frontier.
STORAGE_TESTS = (
    *BACKUP_COORDINATOR_TESTS,
    *RESTORE_COORDINATOR_TESTS,
    *CHECKPOINT_HANDOFF_TESTS,
    *EMBEDDED_RECOVERY_TESTS,
    *PROTECTED_SCRATCH_TESTS,
    "retained read client search cohort preserves idle close slices across lookup timeouts",
    "retained read client search cohort reuses local admission only before pinning",
    *REPLICA_RETRY_TESTS,
    "data raft batch forwarding bounds routing campaigns deadlines and deterministic fallback",
    "standalone shared public HA table backup and restore stage a pinned portable copy before publication",
    "standalone shared public HA table backup and restore reject a pinned independent snapshot after activation",
    "schema validation publication QuePaxa bootstrap binds the assignment and rejects older work after adoption",
    "schema validation publication retained query recipes bind exact primary text selection",
    "managed consensus snapshot preserves logical receipts and authenticates retained ciphertext copies",
    "document mutation revision directory admission resumes atomic pages and fences released writers",
    "managed directory key enrollment reopens after crash and rotates only the envelope",
    "protected owner-local statement pins survive SQL forks and release on failed admission",
    "SQL command producer native population read cancellation retains the parent command through cold and lost replies",
    "SQL command producer native cleanup preserves one bounded live budget and an expired fallback",
    "raft snapshot rewrap preserves another stage on cancellation and pins retained readers across retry",
    "data runtime managed source worker issues its configured grant and retires after replica removal",
    "data runtime native reset generation two births a real owner under the current recovering Boot",
    "distributed txn external session purpose and delivery receipts survive cold recovery without ordinary commit",
    "initial child root receipt requires enrollment across released Raft provision and release replay",
    "initial child root receipt requires enrollment current reporter and exact live placement",
    "relational integrity restore staging preserves digest-only retries without accepting missing native proofs",
    "remote metadata native report cache neutrality requires a verified report subtype",
    "SQL native image attempts durably supersede an uninitialized reservation and reject prior UUID reuse",
    "SQL native initial foreign-key boot admission binds the unpublished reservation",
    "SQL native restore terminal delivery rejoins published job and exact irreversible image loss across cold reopen",
    "SQL relation boot proof binds actual process action reporter root and clean proof",
    "SQL relation lifetime native restore acceptance binds actual image position attempt and current initialized Boot",
    "QuePaxa voter WAL publication pins protected enrollment and the verified snapshot until selection",
    "opaque protected QuePaxa enrollment verifies the cut and publishes independent directory keys",
    *CATALOG_RECOVERY_TESTS,
    "QuePaxa data voter resumes selected snapshot after interrupted native install",
    "QuePaxa data voter resumes selected snapshot after interrupted protected staging",
    "detached proof families preserve wire domains and reject substitution",
    "initial FK retirement ACK signature verifies frozen v0.3.12 receipt only for retained work",
    "initial child physical attestation verifies frozen v0.3.12 receipt only under historical policy",
    "initial child ML-DSA policy survives Raft snapshots and refuses rollback",
    "store root PQ migration pins authority across a released cancellation and its committed ACK",
    "store root PQ migration pins authority across released FK archive repair and fresh hybrid admission",
    "store root PQ migration pins authority for a released FK receipt across committed replay and cold reopen",
    "store root PQ migration pins authority across snapshot restore and refuses downgrade",
    "managed checkpoint proof floor survives standby replay and seed recovery",
    "managed cohort membership barriers bind the exact owner cut and both enrolled peers on a fresh private route",
    "managed checkpoint activation requires fresh approvals from every voter",
    "managed checkpoint proof rejects malformed and downgraded suites",
    "relational index publication authenticated owner ACKs persist both positions and reject stale authority without namespace churn",
    "relational index publication claim delivery splits actual target bytes and proves exact coverage",
    "relational index publication snapshot key registry requires the QuePaxa delivery decoder",
    "storage.hot_standby adopted primary preserves its WAL suffix across receiver restarts",
    "storage.hot_standby adopted primary rejects a substituted slot store and restarts after rewrap",
    "storage.hot_standby adopted primary rejects an unbound or nonterminal transfer",
    "storage.hot_standby lost switch receipt fences adoption until progress recovers",
    "storage.hot_standby seed verification retains the parent identity after a durable timeline switch",
    "storage.hot_standby materialized activation gc deletes raw and live generations as one lifecycle pair",
    "storage.hot_standby local generation gc crash between paired and raw deletion resumes without live orphan",
    "storage.hot_standby client marker binds both outbox identities and rejects damaged links",
    "storage.hot_standby a later pending apply cannot revoke an acknowledged client receipt on reopen",
    "raft model encrypted statement replacement requires the original applied cut through compacted replay and promotion",
    "raft model encrypted statement replacement probes every reader and limits loss to the confirmed drain",
    "raft model encrypted statement replacement validates missed writes against the original mounted route",
    "raft model encrypted statement replacement interrupts long suffix walks and rechecks at the cut",
    "MCP restore forwards destination policy alternatives and rejects unbound manifest pins",
    "LEANN statement reader advances one owned record key across pages and rejects misplaced records",
    "native backup origin releases the encoded protected manifest before restore",
    "native backup origin releases a repair name if growing the repair list fails",
    "restore materialization streams a pinned manifest and preserves the last verified copy on interruption",
    "db native snapshot LEANN restore rejects source movement before sealing the receiver cut",
    "relational index system native Raft snapshot rebuilds protected LEANN bindings in the receiving voter mode",
    "QuePaxa inherited statement replay requires the verified successor log and ends before mount",
    "QuePaxa inherited statement replay binds a replaced voter ordinal to its certified installation",
    "AFB2 native digest inventory accepts repeated entries and rejects conflicting generations",
    "restore owner verified decoder stages vectors from a pinned logical archive as ciphertext",
    "restore owner verified decoder resumes an in-flight legacy logical archive with external vectors",
    "storage.hot_standby unmarked writer suffix survives ambiguous recovery without progress repair",
    "relational index publication signs and retains a QuePaxa prefix without changing the logical receipt",
    "relational index publication hybrid proof policy follows the accepted delivery through completion",
    "schema validation publication durable ledger atomic ACKs decisions evidence and cold recovery",
    "schema validation publication fences new admission but preserves exact replay after SQL command expiry",
    "native index owner adapter executes fresh permission stages and recovers reserved LSM receipts after restart",
    "catalog maintenance bounds reconciliation to committed initial placements under one assignment and deadline",
    "db dense index can reference existing whole-doc embedding enrichment",
    "metadata raft apply store statement frontier bounds mounted split receipts at 4096 ranges",
    "metadata raft apply store statement frontier resumes a paged hybrid activation after a cold checkpoint",
    "metadata raft apply store statement frontier resumes a QuePaxa prefix cover after a cold checkpoint",
    "statement recovery fences every staged hybrid page on term, request and decoder",
    "file snapshot admission preserves unowned staging files and their quota on failed opens",
    "file snapshot store rejects replaced protected artifacts through chunk commit and retry",
    "active chunked fetch lease fences committed artifact expiry",
    "QuePaxa slot admission rejects replaced successor snapshots through replay and cleanup",
    "QuePaxa voter snapshot keeps only confirmed bytes when the last reply is canceled",
    "lite rotations reopen the selected recipient before publication and preserve uncertain commits",
    "managed checkpoint activation operator budgets input and rejects cancellation before journal mutation",
    "managed checkpoint activation owner refuses expired requests without sending or retrying",
    "db shared embedding enrichment serves both protected indexes after a cold open",
    "db async replay truncation retains durable enrichment debt",
    "backup export deadline is restricted to local archive output",
    "restore input staging checkpoint preserves cancellation and deadline status across the private bridge",
    "encrypted backup stream transforms stop between frames and retry from immutable input",
    "AFB2 native and portable exports stop between blob chunks and retry the same source",
    "lite portable import cancellation and encrypted restore deadlines discard staging and allow retry",
    "lite promote helper stages backup then submits normal restore request",
    "lite restore staging stops before manifest publication and keeps committed receipts",
    "admitted learner keeps its acknowledged suffix through checkpoint refresh and promotion",
    "multi raft replacement retains the voter suffix through a newer checkpoint and restart",
    "multi raft learner retries do not rematerialize an immutable checkpoint above the retained tail",
    "multi raft pending snapshot keeps its payload through a leader change",
    "QuePaxa learner resumes interrupted copy only for the same plan and cut",
    "relational integrity restore staging enrolls only a complete released cohort under the current catalog",
    "relational integrity restore staging replays the sealed reservation on a lagging released Raft voter",
    "db ordered timeline SQL range activation is a durable control without row time",
    "db ordered timeline SQL locks retain atomic outcomes and unchanged row clocks after encrypted restart",
    "statement lock denials preserve the exact outcome through receipt replay",
    "SQL pgwire native full rollback has bounded capacity independent of query preparation and execution",
    "db context sources evaluate antfly filter trees with storage row filters",
    "metadata raft apply store atomically fences table replacement during a range transition",
    "graph read ownership fences detached encrypted roots through final storage close",
    "graph read ownership drains before the manager and its resource budget disappear",
    "core close retires cached text readers before draining a recovery-fenced store",
    "docstore close drains the final statement fork and row heap probe before releasing storage",
    "secret record keyring erases parsed chunks after successful and interrupted decoding",
    "source vector migration checks a resumed private stage against the acknowledged length",
    "retained graph statement cut owns its physical root until the last fork and rejects a restored alias",
    "retained read client search cohort retains protected storage only with a captured ranked snapshot",
    "capi embedded graph and SQL retain protected physical snapshots across aliases and expiry",
    "raw graph opaque lease retains the actual gate and releases failed ownership allocation",
    "restore owner canceled empty voter fences encrypted posting WAL before release and retries the same receipt",
    "db encrypted posting vector WAL close seals both native and imported sidecars without changing mutation authority",
    "IndexManager encrypted vector WAL idle publication ignores busy and superseded writers",
    "IndexManager encrypted vector WAL rollover preserves retained readers across canceled checkpoint and retry",
    "enrolled HBC posting WAL authenticates sealed extents, active snapshot cuts and checkpoint controls",
    "vector block reuse binds retained readers staged blocks and WAL to the storage owner",
    "vector block same-owner refresh preserves encrypted read-only authority and scratch",
    "IndexManager encrypted dense capture releases rejected fresh and refreshed generations",
)
# A live reader alone cannot establish which issuer or access path was
# used. Require the corresponding direct admission and rejection tests too.
AUTHORIZATION_TESTS = (
    "semantic query planning reuses equivalent embeddings across tables and isolates principals",
    *QUERY_COORDINATOR_TESTS,
    "retrieval agent revocation while a sink blocks stops further events",
    "retrieval agent revocation stops remote query, tree and web tools before handoff",
    "retrieval agent revocation takes precedence over failed model and owner calls",
    "pipeline memory module projects only the selected field and verifies the original span",
    "research agent memory module registers only supported hits and marks gaps",
    "retrieval agent revocation between memory answer and citations preserves SSE parity",
    "retrieval agent revocation and cancellation supersede passage provider errors",
    "httpx agent generation routes planning and background jobs through the configured inference endpoint",
    "httpx agent generation explicit endpoints do not inherit node credentials",
    "httpx agent generation enforces remote deadlines and cancellation for foreground and background calls",
    "httpx agent generation binds passage delivery to foreground job and A2A read grants",
    "httpx agent generation queue releases revoked sources before dispatch",
    "httpx document and artifact release fences buffered ranked, agent and graph replies after regrant",
    "api query contract global distance bounds survive worker transport",
    "httpx agent generation queue returns permits on timeout cancellation and shutdown",
    "httpx agent generation never offers replay after a previous model submission",
    "httpx agent generation requires readmission after a producer changes",
    "research agent request cancellation supersedes queued provider refusal",
    "retrieval agent sse distinguishes unsent overload from generator transport failures",
    "research agent revocation stops report generation on first pass and model fallback",
    "research job store survives reopen and recovers interrupted attempts",
    "artifact graph expansion rechecks historical target producers and rejects filtered sources",
    "api http point lookup retries bounded local readiness races",
    "artifact graph expansion pins membership and stored hits to the ranked shard generations",
    "artifact graph expansion stops canceled ranked and selected reads and preserves owner denials",
    "graph projection routes reject a generation from a displaced page owner",
    "provisioned routed searches keep the original role and both cancellation sources through group delivery",
    "retained graph statement cut binds protected membership to graph aliases and the live grant",
    "retained read client search cohort binds qualified list scores and rejects ambiguous weight names",
    "retained read client search cohort bounds authorized member vector counts and parent facets",
    "retained read client search cohort counts the same bounded sparse and dense member union as ranking",
    "retained read client search cohort keeps the authorized grouped reranker projection private",
    "retained read client search cohort keeps the row and artifact grants on remote MATCH anchors",
    "retained read client search cohort binds graph identity and reachability to the primary owner without incidental text",
    "retained read client search cohort skips a reachable rebuilding worker only before fresh admission",
    "storage.db snapshot admission proves a pristine grouped passage owner and rechecks its grants",
    "storage.db snapshot admission masks deleted parents before grouped passage statistics and expansion",
    "statement repair pins exact graph MATCH anchors and their row grant on the primary cut",
    "retained read client search cohort preserves filtered sparse graph seed grants on the owner wire",
    "retained read client search cohort requires a bound ordered statement envelope",
    "retained read client search cohort keeps graph model inputs on the pinned text page",
    "retained read client search cohort keeps graph model inputs across a physical replacement",
    "retained read client search cohort keeps graph model inputs on one primary and one named vector",
    "retained read client search cohort only certifies exhausted single vector windows",
    "retained read client search cohort reserves one unambiguous text source beside a sparse list",
    "storage.db snapshot admission binds dense members and aggregation inputs to source grants",
    "storage.db snapshot admission binds named passage highlights and ancestors to one granted cut",
    "storage.db snapshot admission highlights only a pinned scalar member behind a partial projection",
    "storage.db snapshot admission binds primary graph membership before ordered paging",
    "storage.db snapshot admission binds sparse document embeddings to one producer and projection",
    "storage.db snapshot admission filters a named context ranking on the same primary cut",
    "storage.db snapshot admission cancels ranked and parent analyzer waits before releasing the writer",
    "published text query pins no readers after admission timeout or cancellation",
    "published text query pins highlight source on Lite",
    "published text query pins highlight source on LSM",
    "logical query primary lexical planning takes one analysis lease",
    "text search pins ranking and filter analysis before replay closes admission",
    "text search pins no secondary analyzer for empty or stored parent predicates",
    "text stats use postings when segment source is omitted",
    "match_all native doc values sort streams candidates without exact candidate cap",
    "storage.db snapshot admission pins context hydration on a live timeline without widening public reads",
    "storage.db snapshot admission pins named embedding values and rechecks their source grants",
    "storage.db snapshot admission pins sparse members and parent grants across replacement",
    "storage.db snapshot admission rechecks mixed member source grants at delivery",
    "storage.db snapshot admission rechecks sparse source grants in mixed statement windows",
    "retained read client search cohort keeps one pin when its completed prefix advances",
    "retained read client search cohort rechecks cancellation and standby tenure before native row and graph callbacks",
    "retained read client search cohort verifies the hot standby primary at delivery",
    "retained read client search cohort spends a distributed release once at synchronous delivery",
    "retained read client search cohort stops wire delivery after a blocked start or first write",
    "typed internal query workers preserve identity generation validation and discard canceled unfenced replies",
    "artifact graph expansion retains earlier traversal grants through chained ranked inputs",
    "artifact graph expansion preserves a fusion denial across source cutover",
    "graph retrievers use the coordinator across groups and for a single published text owner",
    "provisioned routed searches check cancellation and lookup timeout even without a standby gate",
    "provisioned routed searches and document reads preserve standby authority through handoff",
    "provisioned routed searches stop streaming document scans at standby revocation",
    "managed relational range stream budgets predicate bytes and the complete encoded open",
    "owner descriptor admission blocks same-root publication until encrypted cursors close",
    "SQL prepared native retirement resumes a lost rollback only for the sealed command",
    "distributed txn private COMMIT interrupted rejection retains the sealed purpose for cold recovery",
    "metadata raft apply store statement frontier caches only an exact pinned preparation",
    "native reporter enrollment requires an independent physical binding and survives a crash before registration",
    "relational index publication native reporter CAS is durable atomic and cannot enroll its key",
    "relational index publication native reporter registration binds identity and CAS preimage",
    "relational index publication native reporter retirement bounds every commit and resumes partial inventories through snapshot and cold reopen",
    "relational index publication native restart observation is read only and isolates report namespaces",
    "standalone native startup activates actual root and fresh reporter after interrupted predecessor without adopting it",
    "storage.db snapshot admission rechecks privacy before delivering a cold dense result",
    "storage.db snapshot admission rechecks privacy before delivering ranked text and highlights",
    "storage.db snapshot admission rechecks privacy before delivering profiled fallback pages",
    "storage.db snapshot admission replays an ordered cursor from a retained timeline",
    "SQL prepared transaction named lock participant survives bounded cold handoff and resolution without its source",
    "api http mandatory row filters admit vector query text producers before dispatch",
    "auth row filter search scopes bind the combined grouped reranker projection",
    "auth row filter search scopes isolate only a pinned named document embedding",
    "SQL prepared native retirement bounds release work to one confirmed unadmitted command",
    "SQL managed hash join costs live grouped ordering slots through shared CTE replay",
    "SQL managed ordered aggregates retain protected lateral fractions across pages",
    "retained read client search cohort drains a statement owner after standby graph ranked and cursor handoffs",
    "decision provider cancellation during post-quota revalidation prevents dispatch and retry",
    "decision functions candidate filtering sorting and aggregates reuse a named binding",
    "relational statement retries unavailable capture with fresh remote ownership before evaluation",
    "SQL managed direct candidates require a common public filter on every global aggregate",
    "managed relational range stream retries only fresh unstarted probes under caller control",
    "SQL pgwire native stop observations preserve active, expired and signaled requests",
    "QuePaxa routed rows survive a linked owner restart",
    "QuePaxa mounted baseline checks exact prefix and recovers a lost protocol response",
    "statement participant protocol preflight skips busy voters inside one fenced observation",
    "distributed graph metric post processing applies max results after filter and order decoder ownership failures",
    "distributed txn acknowledgement windows enforce direct proof authority through reply decoding",
    "distributed txn acknowledgement windows reject compact or revoked owner replies before serialization",
    "distributed reachable pins owner pages across cycles, exclusions and incoming edges",
    "metadata route authority client bounds and strictly decodes statement grants and split deliveries",
    "statement recovery never rebinds a rejected installation batch to another voter",
    "statement recovery checks complete voter coverage before probing a multi-range CREATE",
    "statement recovery retries only the explicitly busy range in the original admission",
    "remote metadata source statement discovery confirms the full pending table and reloads the local root",
    "retained read client SQL owner rediscovery requires an acknowledged unpublished admission rejection",
    "retained read client SQL admission visits each voter once without replaying transport errors",
    "retained read client SQL snapshot admission limits acquisition without shortening the retained lease",
    "SQL managed hash join pagination forwards bound outputs without widening user wildcards",
    "SQL managed hash join preserves explicit private JSON record fields through materialization",
    "metadata raft apply store statement frontier requires both enrolled keys and the exact witness",
    "metadata raft apply store statement frontier distinguishes a voter prefix from a Raft term",
    "SQL owner minter selection binds activation and capture to each relation in an authenticated transaction",
    # The grants check covers every referenced input. Projection and join
    # costing can change physical reads only after that admission succeeds.
    "SQL relation access authorizes each alias before projecting live managed fields",
    "SQL relation access intersects managed aggregate filters with a fully public scoped WHERE",
    "SQL relation access managed aggregate intersection preserves nullable inputs and SQL residuals",
    "SQL derived demand keeps DISTINCT keys bound across grouped and ranked stages",
    "SQL derived demand keeps set output separate from correlated lexical inputs",
    "SQL derived demand preserves existence after set comparisons grouping and paging",
    "protected owner-local statement pins reject retained read owner disconnect during page encoding",
    "retained read owner checks lease through graph and cursor reply encoding",
    "SQL relation access keeps only live ordered projections and every private sort input",
    "SQL relation access resolves protected grouping keys before authorizing aggregate consumers",
    "SQL relation access retains managed input provenance across expression and operator boundaries",
    "managed read resource requirements follow nested producers and reset at every bind",
    "SQL relation access narrows a nullable managed leaf from a preserved mixed join",
    "SQL managed hash join skips decryption on public misses without exporting build keys",
    "SQL managed hash join preserves selected row order across private scalar projections",
    "SQL managed hash join weighs physical bounds, private frames and authenticated spill",
    "SQL managed hash join explains structural cost without private field names or policy material",
    "SQL derived demand prunes unused expressions and preserves shared positional domains",
    "SQL derived demand reaches physical scan planning before opening readers",
)
CAPABILITIES = {"raft": VOTERS, "quepaxa": PRIVATE_VOTERS, "hot_standby": STANDBY}
CASES = {
    f"{backend}-{mode}": (backend, mode) for backend in CAPABILITIES for mode in MODES
}
NODES = {
    f"test_encryption_qualification.py::{TEST}[{name}]": pair
    for name, pair in CASES.items()
}
TAKEOVER_FOCUS = "encrypted-controller-takeover"
TAKEOVER_TEST = "test_controller_migration_survives_metadata_takeover"
TAKEOVER_CASES = {
    name: pair for name, pair in CASES.items() if VOTERS <= CAPABILITIES[pair[0]]
}
TAKEOVER_NODES = {
    f"test_replica_takeover.py::{TAKEOVER_TEST}[{name}]": pair
    for name, pair in TAKEOVER_CASES.items()
}


@dataclass
class Evidence:
    backend: str
    mode: str
    observations: dict = field(default_factory=dict, init=False)

    def __post_init__(self):
        if (self.backend, self.mode) not in CASES.values():
            raise ValueError("unsupported encryption qualification case")

    @property
    def required(self):
        return COMMON | CAPABILITIES[self.backend]

    def record(self, step, /, **observed):
        if step not in self.required or step in self.observations:
            raise ValueError(f"unexpected or duplicate encryption observation {step}")
        if not observed:
            raise ValueError(f"empty encryption observation {step}")
        self.observations[step] = observed

    def record_reader(self, step, **observed):
        # These are public API observations. Only the independent READER_TESTS
        # can attest to physical generation ownership and reclamation.
        self.record(
            step,
            scope=f"{self.backend}-{self.mode}/{step}",
            backup_sha256=self.observations["backup"]["sha256"],
            **observed,
        )

    def report(self):
        if missing := sorted(self.required - self.observations.keys()):
            raise ValueError(f"missing encryption observations {missing}")
        _validate(self.backend, self.mode, self.observations)
        return {
            "version": 6,
            "backend": self.backend,
            "mode": self.mode,
            "observations": self.observations,
        }


def validate(node, report):
    case = Evidence(*NODES[node])
    if not isinstance(report, dict) or not isinstance(report.get("observations"), dict):
        raise ValueError("missing encryption qualification report")
    for step, item in report["observations"].items():
        if not isinstance(item, dict):
            raise ValueError(f"invalid encryption observation {step}")
        case.record(step, **item)
    if type(report.get("version")) is not int or case.report() != report:
        raise ValueError("misattributed encryption qualification report")
    return report


def _standby_reader_tokens(row):
    yield row["reader_replay"]["page_sha256"]
    for step in ("reader_replay", "reader_rewrap", "reader_fencing"):
        yield row[step]["fresh_page_sha256"]
    yield row["reader_fencing"]["cold_fresh_page_sha256"]


def _migration_pins(row):
    """Emit each independently produced identity once, after checking continuity."""
    # The workload draws fresh keys and bodies, directory enrollment creates
    # random store IDs, and native page captures include a fresh nonce. Scope
    # names, restore job IDs and fence receipts can repeat in private clusters.
    handoff = row["archive_handoff"]
    yield "migration archive", handoff["source_sha256"]
    yield "migration archive", handoff["destination_sha256"]
    yield "checkpoint", row["checkpoints"]["sha256"]
    if "independent_keys" in row:
        # The two archive copies intentionally pin the same seed. Both page
        # resumes also have to match the original token and its expected rows.
        yield "standby envelope", row["independent_keys"]["primary_scope_id"]
        yield "standby envelope", row["independent_keys"]["standby_scope_id"]
        for token in _standby_reader_tokens(row):
            yield "reader token", token
        yield "reader image", row["reader_replay"]["expected_sha256"]
        yield "reader image", row["reader_replay"]["fresh_tail_sha256"]
        yield "standby recovery inventory", row["post_recovery"]["inventory_sha256"]
        return

    yield "enrollment", row["enrollment"]["store_ids_sha256"]
    yield "retained inventory", row["retained"]["sha256"]
    yield "replacement inventory", row["replacement"]["sha256"]
    for step in ("reader_rewrap", "reader_rejoin"):
        yield "reader image", row[step]["before_sha256"]
        yield "reader image", row[step]["fresh_sha256"]
    for name, audit in row["post_recovery"]["inventories"].items():
        yield "post-recovery inventory", audit["inventory_sha256"]
        yield "post-recovery envelopes", audit["envelopes_sha256"]
        if name != "retained-4":  # The detached copy shares the donor's IDs.
            yield "post-recovery stores", audit["store_ids_sha256"]
    if departure := row["post_recovery"].get("raft_departure"):
        yield "cancelled owner plan", departure["cancelled_apply"]["plan_blake3"]
        for field in (
            "root_sha256",
            "data_sha256",
            "wal_sha256",
            "session_sha256",
            "session_inventory_sha256",
        ):
            yield "Raft departure", departure[field]
    if cancelled := row.get("cancelled_owners"):
        # The staging plan commits to this restore's source artifacts, even
        # though cancellation prevented the target from being published.
        yield "cancelled owner plan", cancelled["plan_blake3"]
    if learner := row.get("learner_resume"):
        # A retry can install the interrupted spool. Its authenticator, plan
        # and progress marker still identify this specific transfer.
        for name in (
            "plan_blake3",
            "image_id",
            "progress_sha256",
            "interrupted_sha256",
        ):
            yield "learner confirmation", learner[name]
        if learner["interrupted_sha256"] != learner["installed_sha256"]:
            yield "learner confirmation", learner["installed_sha256"]


def validate_migrations(records, *, selection=None):
    """Reconcile independent artifacts and reader images across the selected cases."""
    expected = NODES.keys() if selection is None else set(selection)
    if (
        not expected
        or not expected <= NODES.keys()
        or not isinstance(records, dict)
        or records.keys() != expected
    ):
        raise ValueError("incomplete encryption migration evidence")
    seen = set()
    for node, report in records.items():
        observations = validate(node, report)["observations"]
        for role, pin in _migration_pins(observations):
            if pin in seen:
                raise ValueError(f"reused {role} for {node}")
            seen.add(pin)
    return records


def _positive(value):
    return type(value) is int and 0 < value < 2**64


def _job(value):
    # restore_jobs.zig masks native job IDs to a nonzero signed 64-bit
    # integer. Keep the same canonical decimal identity as the controller.
    return (
        type(value) is str
        and re.fullmatch(r"[1-9][0-9]{0,18}", value) is not None
        and int(value) < 2**63
    )


def _scope(value):
    return (
        isinstance(value, str)
        and bool(re.fullmatch("[0-9a-f]{32}", value))
        and int(value, 16) != 0
    )


def _expect(row, step, **fields):
    values = row[step]
    if values.keys() != fields.keys():
        raise ValueError(f"invalid encryption observation fields for {step}")
    for name, constraint in fields.items():
        actual = values[name]
        valid = (
            constraint(actual)
            if callable(constraint)
            else type(actual) is type(constraint) and actual == constraint
        )
        if not valid:
            raise ValueError(f"invalid encryption observation {step}.{name}")


def _attempt(value):
    # [catalog voter, Raft term or QuePaxa assignment generation, attempt]
    return (
        type(value) is list
        and len(value) == 3
        and all(map(_positive, value))
        and value[0] <= 3
    )


def validate_takeovers(records, *, selection=None):
    """Each private target must account for one distinct recovered job."""
    expected = TAKEOVER_NODES.keys() if selection is None else set(selection)
    if (
        not expected
        or not expected <= TAKEOVER_NODES.keys()
        or not isinstance(records, dict)
        or records.keys() != expected
    ):
        raise ValueError("incomplete controller takeover evidence")
    seen = set()
    for node, receipt in records.items():
        if not isinstance(receipt, dict):
            raise ValueError("invalid controller takeover receipt")
        backend, mode = TAKEOVER_NODES[node]
        _expect(
            records,
            node,
            backend=backend,
            mode=mode,
            plan_sha256=valid_nonempty_pin,
            job_id=_job,
            initial=_attempt,
            successor=_attempt,
            published_tables=1,
            table_manifest_sha256=valid_nonempty_pin,
            placement_sha256=valid_nonempty_pin,
            cold_recovery=True,
        )
        owner, epoch, attempt = receipt["initial"]
        replacement, generation, resumed = receipt["successor"]
        if replacement == owner or generation <= epoch or resumed <= attempt:
            raise ValueError(
                "controller takeover did not advance the worker and attempt"
            )
        # Every case creates a new plan, isolated destination and distinct
        # randomized table. Their proofs cannot alias another observation.
        for name in (
            "job_id",
            "plan_sha256",
            "table_manifest_sha256",
            "placement_sha256",
        ):
            if receipt[name] in seen:
                raise ValueError(f"reused controller takeover identity: {name}")
            seen.add(receipt[name])
    return records


def _validate(backend, mode, row):
    standby = CAPABILITIES[backend] == STANDBY
    expect = partial(_expect, row)
    expect(
        "plaintext",
        rows=3,
        raw_marker=True,
        **({"metadata_unenrolled": True} if standby else {"stores": 9}),
    )
    expect(
        "backup",
        sha256=valid_nonempty_pin,
        cipher="aes256-gcm",
        wrapping_key_id="archive" if standby else "recovery",
    )
    operation = ARCHIVE_OPERATION[mode]
    expect(
        "archive_handoff",
        operation=operation,
        data_key_rotated=operation == "rotate",
        source_sha256=valid_nonempty_pin,
        destination_sha256=row["backup"]["sha256"],
        successor_only=True,
        source_retained=True,
        key_retirement_authorized=False,
    )
    if row["archive_handoff"]["source_sha256"] == row["backup"]["sha256"]:
        raise ValueError("archive handoff did not change the protected archive")
    expect("cancellation", job_id=_job, published_tables=0)
    expect("interruption", job_id=_job, attempt_id=_positive)
    interrupted = row["interruption"]
    expect("resume", job_id=interrupted["job_id"], attempt_id=_positive)
    if interrupted["job_id"] == row["cancellation"]["job_id"] or row["resume"][
        "attempt_id"
    ] < interrupted["attempt_id"] + int(standby):
        raise ValueError("restore attempt does not resume the interrupted job")
    expect(
        "restore",
        rows=3,
        wrong_key_rejected=True,
        encrypted_volume=True,
        **({"metadata_verified": True} if standby else {"stores": _positive}),
    )
    document_index = "recovery_text" if standby else VOTER_TEXT_INDEX
    expect(
        "indexes",
        index_name="by_body" if mode == "relational" else document_index,
        rows=3 if standby else 4,
    )
    if standby:
        _validate_standby(expect, row, mode)
    else:
        _validate_voters(expect, row, mode, backend)
    _validate_readers(expect, row, backend, mode)
    if not standby:
        _validate_recovered_voters(expect, row, backend)


def _validate_readers(expect, row, backend, mode):
    def reader(step, **fields):
        expect(
            step,
            scope=f"{backend}-{mode}/{step}",
            backup_sha256=row["backup"]["sha256"],
            **fields,
        )

    if CAPABILITIES[backend] == STANDBY:
        first = row["reader_replay"]
        control = dict(
            fresh_page_sha256=valid_nonempty_pin,
            fresh_tail_rows=row["replay"]["rows"] - 1,
            fresh_tail_sha256=valid_nonempty_pin,
        )
        for step in ("reader_replay", "reader_rewrap"):
            reader(
                step,
                lsn=row["replay"]["lsn"],
                resumed_rows=row["seed"]["rows"] - 1,
                page_sha256=valid_nonempty_pin,
                expected_sha256=valid_nonempty_pin,
                resumed_sha256=valid_nonempty_pin,
                **control,
            )
            if (
                row[step]["page_sha256"] != first["page_sha256"]
                or row[step]["page_sha256"] == row[step]["expected_sha256"]
                or row[step]["expected_sha256"] != first["expected_sha256"]
                or row[step]["resumed_sha256"] != first["expected_sha256"]
            ):
                raise ValueError("standby reader resumed a different page")
            # The post-replay rows never change. Each fresh query must still
            # issue its own continuation, including on the cold promoted host.
            control["fresh_tail_sha256"] = first["fresh_tail_sha256"]
        reader(
            "reader_fencing",
            page_sha256=first["page_sha256"],
            former_status=503,
            promoted_status=409,
            cold_promoted_status=409,
            switch_lsn=row["promotion"]["switch_lsn"],
            fence_sha256=row["fencing"]["fence_sha256"],
            **control,
            **{f"cold_{name}": value for name, value in control.items()},
        )
        tokens = set(_standby_reader_tokens(row))
        images = {first["expected_sha256"], first["fresh_tail_sha256"]}
        if len(tokens) != 5 or len(images) != 2 or not images.isdisjoint(tokens):
            raise ValueError("standby reader reused a control page or image")
        return

    original = row["restart"]["rows"]
    survivor = min({4, 5, 6} - {row["replacement"]["departing"]})
    previous_images = set()
    for step, gateway, receiver, before, fresh in (
        ("reader_rewrap", 5, 4, original, original),
        (
            "reader_rejoin",
            survivor,
            row["rejoin"]["node"],
            row["replacement"]["indexed_rows"],
            row["rejoin"]["indexed_rows"],
        ),
    ):
        # The second capture adds a checkpoint sentinel to the four rows
        # returned on the released connection after the first transition.
        continuity = {}
        if step == "reader_rejoin":
            continuity["baseline_sha256"] = row["reader_rewrap"]["released_sha256"]
        reader(
            step,
            gateway=gateway,
            receiver=receiver,
            before_rows=before,
            fresh_rows=fresh,
            rewritten_rows=1,
            before_sha256=valid_nonempty_pin,
            retained_sha256=valid_nonempty_pin,
            fresh_sha256=valid_nonempty_pin,
            released_sha256=valid_nonempty_pin,
            **continuity,
        )
        cut = row[step]
        # Only the four-row baseline is shared across transitions. The
        # rejoin reader includes a sentinel, then three more rows, so its
        # full images cannot be replayed from either side of the rewrap.
        images = {cut["before_sha256"], cut["fresh_sha256"]}
        if (
            cut["before_sha256"] != cut["retained_sha256"]
            or cut["fresh_sha256"] != cut["released_sha256"]
            or len(images) != 2
            or not images.isdisjoint(previous_images)
        ):
            raise ValueError(f"invalid SQL reader cut for {step}")
        previous_images.update(images)


def _validate_voters(expect, row, mode, backend):
    expect("journals", groups=3, voters=3)
    expect(
        "artifacts",
        groups=3,
        kind="graph_dense_sparse" if mode == "document" else "relational_secondary",
    )
    expect("restart", rows=4, voters=3)
    # Each cold voter opens a session and apply root, then a table,
    # change journal, apply projection and consensus WAL per group.
    # Additional catalog or cancelled owners can increase the scan.
    voter_stores = 2 + 4 * row["journals"]["groups"]
    if row["restore"]["stores"] < row["restart"]["voters"] * voter_stores:
        raise ValueError("incomplete cold voter envelope inventory")
    # One session store plus a primary and change journal per shard.
    stores = 1 + 2 * row["journals"]["groups"]
    expect(
        "enrollment",
        method="fresh_restore",
        scope="session_table_journal",
        stores=3 * stores,
        voters=3,
        groups=lambda g: (
            type(g) is list
            and len(g) == 3
            and all(_positive(n) and n < 1 << 63 for n in g)
            and g == sorted(set(g))
        ),
        store_ids_sha256=valid_nonempty_pin,
    )
    retained_stores = 0
    if "cancelled_owners" in CAPABILITIES[backend]:
        expect(
            "cancelled_owners",
            plan_blake3=valid_nonempty_pin,
            revision=_positive,
            groups=3,
            assignments=9,
        )
        retained_stores = 2 * row["cancelled_owners"]["groups"]
    expect(
        "rewrap",
        scope=row["enrollment"]["scope"],
        stores=row["enrollment"]["stores"],
        store_ids_sha256=row["enrollment"]["store_ids_sha256"],
        voter_envelopes_sha256=valid_nonempty_pin,
        cancelled_stores=3 * retained_stores,
        predecessor="migration",
        successor="successor",
        **({"raft_departure_sha256": valid_nonempty_pin} if backend == "raft" else {}),
    )
    expect(
        "retained",
        dependencies=stores + retained_stores,
        key_reference="migration",
        sha256=valid_nonempty_pin,
    )
    expect("checkpoints", groups=3, priming_rows=_positive, sha256=valid_nonempty_pin)
    primed = row["checkpoints"]["priming_rows"]
    if primed % 3 or (backend == "raft" and primed < 6):
        raise ValueError("missing checkpoint priming range")
    expect(
        "retirement",
        blocked_before_rewrap=_positive,
        verified_copies=_positive,
        rewrapped_sha256=valid_nonempty_pin,
    )
    # Even an unlogged directory has both its envelope and mode marker.
    if (
        row["retirement"]["verified_copies"]
        != row["retirement"]["blocked_before_rewrap"]
        or row["retirement"]["verified_copies"] < 2 * row["retained"]["dependencies"]
    ):
        raise ValueError("incomplete checkpoint reconciliation")
    expect(
        "replacement",
        departing=lambda n: type(n) is int and n in (4, 5, 6),
        incoming=7,
        groups=3,
        stores=voter_stores,
        index_name=row["indexes"]["index_name"],
        indexed_rows=row["restart"]["rows"] + 1,
        local_index_groups=row["journals"]["groups"],
        sha256=valid_nonempty_pin,
        primary_sha256=valid_nonempty_pin,
    )
    expect(
        "rejoin",
        node=row["replacement"]["incoming"],
        rows=_positive,
        missed=3,
        index_name=row["replacement"]["index_name"],
        indexed_rows=row["replacement"]["indexed_rows"] + 3,
        local_index_groups=row["replacement"]["local_index_groups"],
        missed_indexed=3,
        retired_body_absent=True,
        sha256=row["replacement"]["sha256"],
        primary_sha256=row["replacement"]["primary_sha256"],
    )
    if "learner_resume" in CAPABILITIES[backend]:
        expect(
            "learner_resume",
            receiver=row["replacement"]["incoming"],
            # The high bit is reserved for system groups in common/group_ids.zig.
            group=lambda n: _positive(n) and n in row["enrollment"]["groups"],
            backup_sha256=row["backup"]["sha256"],
            plan_blake3=valid_nonempty_pin,
            interrupted_index=_positive,
            installed_index=_positive,
            republished_after_busy_index=lambda n: n is None or _positive(n),
            activation_index=_positive,
            image_id=valid_nonempty_pin,
            confirmed_bytes=_positive,
            progress_sha256=valid_nonempty_pin,
            interrupted_sha256=valid_nonempty_pin,
            resumed_sha256=valid_nonempty_pin,
            installed_sha256=valid_nonempty_pin,
            same_file=True,
            progress_removed=True,
        )
        cut = row["learner_resume"]
        original = cut["interrupted_index"]
        marker = confirmed_learner_progress(
            bytes.fromhex(cut["plan_blake3"]),
            original,
            bytes.fromhex(cut["image_id"]),
            cut["confirmed_bytes"],
        )
        installed = cut["installed_index"]
        same_image = cut["resumed_sha256"] == cut["installed_sha256"]
        busy = cut["republished_after_busy_index"]
        # The first acknowledgement always binds the interrupted file. If
        # another donor was busy after that acknowledgement, a new transfer
        # at the original index may supply different authenticated bytes.
        publication_matches = (
            same_image == (original == installed)
            if busy is None
            else busy != original and original == installed
        )
        pins = {
            cut["progress_sha256"],
            cut["interrupted_sha256"],
            cut["installed_sha256"],
            cut["plan_blake3"],
        }
        if (
            hashlib.sha256(marker).hexdigest() != cut["progress_sha256"]
            or cut["resumed_sha256"] != cut["interrupted_sha256"]
            or not publication_matches
            or cut["activation_index"] < max(original, installed)
            or len(pins) != (3 if same_image else 4)
            or cut["plan_blake3"] == row["cancelled_owners"]["plan_blake3"]
        ):
            raise ValueError("inconsistent interrupted learner confirmation")
    # The restored four rows, one new mutation per range while the new
    # voter is stopped and the exact checkpoint priming batches.
    extras = row["rejoin"]["rows"] - row["restart"]["rows"] - row["rejoin"]["missed"]
    if extras != primed:
        raise ValueError("rejoin did not verify the complete restored workload")


def _validate_recovered_voters(expect, row, backend):
    # A departed voter remains a separate retirement obligation. The
    # detached copy of voter 4 has its own envelopes but the same store IDs.
    incoming = row["rejoin"]["node"]
    original = {4, 5, 6}
    serving = original - {row["replacement"]["departing"]} | {incoming}
    placement = sorted(
        [group, node] for group in row["enrollment"]["groups"] for node in serving
    )
    names = {str(node) for node in original | {incoming}} | {"retained-4"}
    expect(
        "post_recovery",
        scope=row["rewrap"]["scope"],
        key_reference=row["rewrap"]["predecessor"],
        successor=row["rewrap"]["successor"],
        status="verified_clear",
        key_retirement_authorized=False,
        retained_sha256=row["retained"]["sha256"],
        cold_reopen_sha256=row["rejoin"]["sha256"],
        released_sha256=row["reader_rejoin"]["released_sha256"],
        placement=lambda p: (
            p == placement and all(_positive(n) for pair in p for n in pair)
        ),
        inventories=lambda audits: isinstance(audits, dict) and audits.keys() == names,
        **(
            {"raft_departure": lambda value: isinstance(value, dict)}
            if backend == "raft"
            else {}
        ),
    )
    audits = row["post_recovery"]["inventories"]
    for name, audit in audits.items():
        stores = (
            row["enrollment"]["stores"] // len(original)
            if name == str(incoming)
            else row["retained"]["dependencies"]
        )
        if not isinstance(audit, dict):
            raise ValueError("invalid post-recovery inventory")
        step = f"post_recovery.{name}"
        _expect(
            {step: audit},
            step,
            stores=stores,
            verified_copies=lambda n: _positive(n) and n >= 2 * stores,
            store_ids_sha256=valid_nonempty_pin,
            envelopes_sha256=valid_nonempty_pin,
            inventory_sha256=valid_nonempty_pin,
        )
    detached = audits["retained-4"]
    old = {str(n): audits[str(n)]["envelopes_sha256"] for n in original}
    if (
        canonical_json_sha256(old) != row["rewrap"]["voter_envelopes_sha256"]
        or detached["store_ids_sha256"] != audits["4"]["store_ids_sha256"]
        or detached["envelopes_sha256"] != row["retirement"]["rewrapped_sha256"]
        or detached["verified_copies"] != row["retirement"]["verified_copies"]
        or audits[str(incoming)]["envelopes_sha256"] != row["rejoin"]["primary_sha256"]
        or len({a["store_ids_sha256"] for a in audits.values()}) != 4
        or len({a["envelopes_sha256"] for a in audits.values()}) != 5
        or len({a["inventory_sha256"] for a in audits.values()}) != 5
    ):
        raise ValueError("mismatched post-recovery primary inventories")
    if backend == "raft":
        # The full outgoing image is a stopped archive. Its live source must
        # have retired the same groups and retained its session and apply keys.
        node = row["replacement"]["departing"]
        departure = row["post_recovery"]["raft_departure"]
        binding = dict(
            node=node,
            primary_sha256=audits[str(node)]["envelopes_sha256"],
            root_sha256=valid_nonempty_pin,
            data_sha256=valid_nonempty_pin,
            wal_sha256=valid_nonempty_pin,
            session_sha256=valid_nonempty_pin,
            cancelled_apply=lambda item: isinstance(item, dict),
        )
        groups = row["enrollment"]["groups"]
        _expect(
            row["post_recovery"],
            "raft_departure",
            **binding,
            removed_groups=lambda g: g == groups and all(_positive(n) for n in g),
            session_copies=lambda n: _positive(n) and n >= 2,
            session_inventory_sha256=valid_nonempty_pin,
        )

        def group_ids(values):
            return (
                type(values) is list
                and all(_positive(group) and group < 1 << 63 for group in values)
                and values == sorted(set(values))
            )

        _expect(
            departure,
            "cancelled_apply",
            node=node,
            plan_blake3=valid_nonempty_pin,
            job_id=row["cancellation"]["job_id"],
            revision=_positive,
            groups=group_ids,
            retained=group_ids,
        )
        private = departure["cancelled_apply"]
        bound = canonical_json_sha256({key: departure[key] for key in binding})
        if (
            len(private["groups"]) != len(groups)
            or set(private["groups"]).intersection(groups)
            or not set(private["retained"]) <= set(private["groups"])
            or bound != row["rewrap"]["raft_departure_sha256"]
            or departure["session_inventory_sha256"]
            in {a["inventory_sha256"] for a in audits.values()}
        ):
            raise ValueError("mismatched post-recovery Raft departure")


def _validate_standby(expect, row, mode):
    generation = f"restored-{mode}"
    expect("seed", generation=generation, checkpoint_lsn=_positive, rows=3)
    expect("journals", files=_positive, encrypted_volume=True)
    # The primary, replay and progress WALs and both fence WALs each
    # contribute at least one nonempty file in the cold standby fixture.
    if row["journals"]["files"] < 5:
        raise ValueError("missing standby journal files")
    expect(
        "artifacts",
        metadata_key_id="metadata",
        workflow_key_id="workflow",
        authenticated=True,
    )
    expect(
        "checkpoints",
        generation=generation,
        sha256=valid_nonempty_pin,
        topology_sha256=valid_nonempty_pin,
        checkpoint_sha256=valid_nonempty_pin,
        size_bytes=_positive,
    )
    capture = row["checkpoints"]
    if (
        len({capture[k] for k in ("sha256", "topology_sha256", "checkpoint_sha256")})
        != 3
    ):
        raise ValueError(
            "standby seed must identify distinct archive, topology and checkpoint"
        )
    expect(
        "enrollment",
        method="restore_and_seed",
        scope="standby_metadata",
        stores=2,
        cluster_id=_positive,
        shard_id=_positive,
        table_id=_positive,
        timeline_id=_positive,
        epoch=_positive,
    )
    expect(
        "independent_keys",
        primary_scope_id=_scope,
        standby_scope_id=_scope,
        wrong_keys_rejected=True,
    )
    keys = row["independent_keys"]
    if keys["primary_scope_id"] == keys["standby_scope_id"]:
        raise ValueError("standby reused its primary's envelope")
    expect(
        "rewrap",
        scope=row["enrollment"]["scope"],
        stores=row["enrollment"]["stores"],
        predecessor="metadata",
        primary_successor="metadata-primary",
        standby_successor="metadata-standby",
    )
    expect("replay", rows=4, lsn=_positive, rewritten_rows=1)
    lsn = row["replay"]["lsn"]
    expect(
        "acknowledgement",
        lsn=lsn,
        inserted=2,
        sync_mode="remote_apply",
        changed_policy_rejected=True,
    )
    expect("promotion", switch_lsn=lsn + 1, timeline_id=_positive, epoch=_positive)
    if (
        lsn <= row["seed"]["checkpoint_lsn"]
        or not _positive(row["promotion"]["switch_lsn"])
        or any(
            row["promotion"][key] != row["enrollment"][key] + 1
            for key in ("timeline_id", "epoch")
        )
    ):
        raise ValueError("standby promotion did not advance the activated seed")
    expect("fencing", primary_id="primary-a", fence_sha256=valid_nonempty_pin)
    expect(
        "restart",
        durable_lsn=lsn + 1,
        rows=row["replay"]["rows"],
        index_name=row["indexes"]["index_name"],
        indexed_rows=row["replay"]["rows"],
        retired_body_absent=True,
    )
    expect(
        "archives", generation=generation, sha256=row["checkpoints"]["sha256"], copies=2
    )
    expect("retained", dependencies=_positive, key_reference="metadata")
    # retained_root.audit_standby_metadata_retirement checks two immutable
    # seed copies and two live roots. Each root has its envelope, WAL policy
    # and current index, plus optional checkpoint and replay indexes.
    live_stores = row["enrollment"]["stores"]
    controls = row["retained"]["dependencies"] - row["archives"]["copies"]
    if not 3 * live_stores <= controls <= 5 * live_stores:
        raise ValueError("incomplete or extraneous standby recovery dependencies")
    expect(
        "retirement",
        status="retirement_dependency",
        live_key_reference="metadata-primary-live",
        live_key_status="verified_clear",
        live_stores_rewrapped=live_stores,
        retained_seeds=row["archives"]["copies"],
        omitted_seeds_rejected=True,
    )
    expect(
        "post_recovery",
        scope=row["rewrap"]["scope"],
        key_reference=row["retirement"]["live_key_reference"],
        status=row["retirement"]["live_key_status"],
        key_retirement_authorized=False,
        primary_scope_id=keys["primary_scope_id"],
        standby_scope_id=keys["standby_scope_id"],
        verified_copies=row["retained"]["dependencies"],
        inventory_sha256=valid_nonempty_pin,
        archive_sha256=row["archives"]["sha256"],
        topology_sha256=capture["topology_sha256"],
        checkpoint_sha256=capture["checkpoint_sha256"],
        fence_sha256=row["fencing"]["fence_sha256"],
        durable_lsn=row["restart"]["durable_lsn"],
    )
