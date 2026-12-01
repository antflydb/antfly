# DAG constraint implementation boundary

Issue: https://github.com/antflydb/antfly/issues/1637

## Status

The OpenAPI graph topology and generated clients expose `dag`. Hosted Raft
tables certify each declared DAG edge type before opening its graph index.
The same storage authority validates field, explicit, and generated changes.

| Runtime or lifecycle operation | Admission |
| --- | --- |
| Hosted Raft table | Activates after every source range is covered. Writes and generated publications use the table-wide authority. |
| Identity-preserving Raft replica snapshot | Restores the source bindings, accepted graph, pending decisions, and apply position together. |
| Standalone native embedded root without an activation certificate | Rejects DAG index creation and replacement before reserving a generation. |
| Raft-free standalone HTTP catalog | Rejects DAG table and index definitions before installation. |
| Serverless | Rejects DAG index admission. |
| Historical restore, portable shard archive, or independent split/merge of a constrained root | Rejects the operation. These paths lack a coordinated transfer of the table-wide authority. |

Implemented sources:

- `pkg/antfly-embedded/src/graph/dag_validation.zig`: final visible-state overlay,
  iterative cycle detection, shared traversal state across batch additions,
  physical-request/work/memory/deadline budgets, bounded witness storage and
  all-or-nothing witness authorization.
- `pkg/antfly-embedded/src/graph/dag_authority.zig`: immutable domain identity,
  exclusive attempt reservation, accepted revision and owner epoch checks,
  retained transaction identity through owner changes, terminal outcome
  transitions, and a checksummed, canonical state codec.
- `pkg/antfly-embedded/src/graph/dag_test.zig`: composition tests demonstrating
  why independently successful traversals cannot authorize opposing commits.

The authority module also provides transactional staging for the accepted
adjacency, owner counts, validation proof and terminal receipts. The proof
binds the staged adjacency and count updates to the reserved attempt and
accepted revision across owner changes. The count reconciler takes effective
changes after source precedence, so an edge remains present when another
effective owner survives. The contribution adapter diffs complete effective
owner manifests against accepted storage, binds those replacements and producer
versions to the attempt, and writes the resulting manifests with the terminal
receipt. The prepared packet carries the validated adjacency and membership delta.
Committed replay verifies that delta against the durable proof before applying
it. Earlier prepared packets resolve by recomputing the delta at the reserved
revision without a new admission deadline. The local transaction manager can prepare
an ordered set of authority domains atomically with its participant vote.
It persists a versioned candidate packet and resolves the recorded domains in
the same batch as the participant decision, including authority-only participants
and resolution after authority owner changes. Ordinary transactions keep their
original record format. Source prepares check the local binding marker before
recording a vote. The hosted coordinator can carry an explicitly routed
authority participant supplied by the caller. Its
private HTTP and ordered Raft prepare envelopes have distinct version tags and
carry binary contribution identifiers. Prepared graph artifact replay can derive
canonical per-record replacements for a selected index and edge type after the
publisher has resolved contenders. The prepared command can construct a
transaction participant vote bound to the complete publication digest,
constrained domain and transaction identity. A co-located writer can stage
validation, the terminal authority receipt, and publication effects in one
physical transaction. The ordered graph publication writer invokes this path
after its source and contender guards when a co-located binding exists for the
producer incarnation. Binding installation and publication both require a
visible active authority and its activation certificate. Binding provisioning
checks that the activation proofs cover exactly the declared DAG types and
stages every activation certificate with the binding. The private ordered
artifact catalog command can carry these proofs and install them with the
catalog watermark. Catalog changes without new proofs can reuse a binding
only when it covers the declared types and their certified authorities.
The authority persists the scanner's snapshot before its first page, so a
new owner can resume even when no page has committed yet. Physical writers
reject source and artifact changes while a root's activation fence is
installed. Scan progress and completion require that fence. Each root installs
its fence only after draining prepared writers, in the same serialized writer
that excludes new votes. Topology admission and activation fences exclude each
other, and topology drain includes authority-only prepared participants.
The private ordered source-fence command commits acquisition, release, scan
initialization, takeover, or a bounded scan page with its apply receipt. It
rejects delayed acquisitions for released attempts and checks the full fence
identity before staging scan work. An owner takeover preserves the pinned scan
cursor and fences subsequent proposals from the old owner. Pages advance in
physical source order, can contain no relationships, and cannot replace a
contribution imported by an earlier page. A private native lookup returns the
current owner epoch and cursor from one storage snapshot.
A private source-page lookup reads generation-bound graph artifact rows from a
fenced physical root using its owned key range, with bounded row and byte
counts. It checks the requested generation against the ordered catalog in
the same snapshot as the source rows. The caller establishes the owner read
barrier before either lookup. The scan driver commits one
page at a time and persists a root-completion cursor even for an empty root,
so resumption uses the authority checkpoint. The fence snapshot digest binds
the ordered roots and source catalog generations for every activated domain.
The ordered writer pins each domain's root count and requires the last
root's terminal cursor before certification. Hosted data servers can advance
a fenced scan through pinned group routes, using read-index lookups and ordered
authority proposals for initialization, owner takeover, and page commits.
Hosted readers use the pinned group route for local or authenticated remote
lookups. Remote activation controls use the authenticated document-read POST
route with a bound sized for a physical cursor. The data leader discovers
metadata declarations and unfinished activation jobs through its maintenance
sweep. The hosted acquisition step validates the pinned
routing footprint before proposing the authority fence and each distinct source
fence. A retry of the same attempt can reuse fences already acquired.
After recording a terminal decision, the hosted cleanup step releases source
fences first and the authority fence last. Cleanup records a terminal marker
on roots an abandoned attempt never reached, fencing delayed acquisitions.
The hosted publication step derives terminal proofs for exactly the manifest
domains from the destination catalog generation. Ordered apply verifies each
proof and installs the activation certificate with the catalog binding.
The hosted job driver advances through acquisition, per-domain scanning,
publication, and cleanup. The authority stores job progress through an
ordered compare-and-set operation. Cycle rejection is recorded before the
cleanup step can release fences. The initial job update also stores the immutable plan, so a worker can
recover a known attempt from its authority route and identifier. Admission
checks that every domain covers each authoritative source root once and
that its source selectors and destination DAG declarations agree. The authority indexes unfinished attempts in the same ordered writer as
job progress. Hosted workers can discover them by advancing a bounded
attempt-ID cursor. The hosted maintenance sweep resumes one discovered
attempt per authority visit and advances past retrying jobs. Recovery
refreshes catalog revisions while requiring the pinned topology.
An active source fence allows an ordered catalog change only when activation
proofs match its pinned snapshot. Raft protocol version 78 gates these commands,
DAG-bearing transaction prepare, and catalog activation proofs. The source-fence
command currently requires a root without asynchronous standby mirroring.
Catalog projection open checks the durable type and field bindings. The bare
graph index requires an unconstrained or tree topology. A certified generation
keeps its DAG types and field mappings across catalog refreshes. The hosted
maintenance worker derives an activation plan from authoritative metadata and
pins every source range. Source pages read stored documents as well as accepted
graph artifacts, including rows written before a field mapping was declared.

After a distributed commit decision, the authenticated resolver reads the
sealed source and the accepted vote archives. One route-fenced read per
authority covers all changed edge types on that authority. The resolver
matches each source replacement against the accepted candidate before issuing
a fixed-size coverage record for that source and domain. Source Raft replay
checks the coverage record against its durable source digest, expected
authority namespace, transaction, candidate and accepted revision. A retry
can reconstruct the record from the same durable inputs after leader loss.
The archive budget covers the admitted binary cohort plus per-domain framing.
The final source Raft entry grows only with the number of changed domains.
Peers retain their terminal source records and vote archives until metadata
has recorded resolution of every participant and released their acknowledgements.

The co-located physical writer collects graph artifact preimages and afterimages
and stages their final replacements atomically with the artifact mutations. It
reuses decoded catalog bindings within a write and charges preparation and
validation to one work budget. Source participants with local DAG bindings
reject transaction prepares until they can prove their final contribution before
voting. The distributed coordinator binds the source replacements to
the authority vote and resolves both participants under the same durable
decision. A remote source installs its producer bindings and ordered catalog
in the same transaction that releases the activation fence. Row writers use a
compact field plan derived at that catalog cut. Source votes derive field ownership from the primary row even when a
replica has yet to install its graph projection. On replacement, independently
surviving physical relationships retain their ownership. Generated publication seals
its staged upload and uses the same authority votes under its source and
contender guards.

## Constraint domain and authority

The proposed immutable domain is `(table identity, graph index incarnation,
edge type)`. `dag_authority.domain` length-delimits names and excludes shard IDs.
An index replacement gets a new domain. Different edge types have independent
constraints; their union need not be acyclic. Source shard splitting, movement,
or merge must not create new constraint domains.

Use a durable table control owner for the domain, with an explicit metadata
binding to the active consensus owner and epoch. A process mutex on a data shard
cannot substitute for this owner. The existing
`IndexManager.beginGraphPrimaryMutation` fence protects shard-local graph
preparation and publication, but cannot serialize a table-wide constraint.

Where a graph binding and its authority are co-located, the physical writer
stages final relationship afterimages and retirements in the same ledger
transaction. This includes explicit and field-derived artifacts.

The domain needs its own authoritative accepted adjacency, maintained alongside
accepted contribution manifests. This avoids scanning a lagging private graph
index and avoids a cross-shard query round trip for every visited edge. The
adjacency is a transaction participant's durable integrity data, not an
asynchronously rebuilt query index. If unavailable or unproven, fail with
`GraphConstraintNotReady`.

The initial concurrency policy serializes all mutations in each domain. Multiple
domain reservations must be acquired in canonical domain-ID order. Later rank
certificates, conditional read sets, or partitioning require their own integrity
proof; neither local reachability nor an arbitrary partition key is sufficient.

## Transaction coupling

All relationship producers must pass the same coordinator:

1. Pin index/configuration incarnations and producing source versions. Construct
   complete contribution replacements for the atomic mutation, including all
   records in the batch and field-derived relationships.
2. Reserve the affected domains, binding a stable attempt ID, transaction ID,
   accepted revision and complete candidate digest. Persist reservations before
   relying on them. Retained per-attempt receipts must be checked before starting
   a duplicate attempt; the authority state itself is not an idempotency history.
3. Reconcile contribution ownership and source precedence at the authority.
   Compute the final **visible** adjacency delta over accepted state. Deleting
   one owner cannot remove an edge still supplied by another owner. Reject
   ambiguous/conflicting deltas rather than depending on application order.
4. Validate that final delta. `dag_validation.validate` needs an already certified
   DAG snapshot. Its reader must pin the reserved accepted revision and supply
   complete adjacency. Storage adapters page and cache adjacency, charge actual
   physical requests, cap response bytes before allocating, and honor the
   deadline during blocking I/O. A snapshot/revision change invalidates the proof.
5. Persist the validated reservation before the domain participant votes yes.
   Prepare source changes, accepted contribution changes and artifact reference
   changes in the same distributed transaction. Never let a preflight traversal
   authorize an unrelated ordinary write.
6. Apply the durable terminal decision. Acceptance advances the domain revision
   and logically publishes the matching graph/artifact generation. Rejection or
   abort leaves the previous accepted revision intact. Retain an attempt receipt
   atomically with the resulting state and logical publication references.
7. Install private query projections through managed replay. A lagging projection
   delays readiness; it does not alter which graph generation was accepted.

A synchronous explicit or field-derived violation rejects the entire source
mutation. Generated candidates are asynchronous: their source already committed,
so rejection fails publication without undoing that source.

Reservations have no expiry. After an owner change, recover the original
transaction's authoritative decision. An unknown decision is not an abort. The
value protocol preserves pending reservations and invalidates old owner tokens;
actual ingress must enforce active ownership and actual storage must atomically
persist transitions. Replay must apply the original decision without rerunning a
fresh admission that could strand a committed participant.

## Generated candidates and inspection

Graph publication records the latest terminal cycle rejection for each output
owner and retains a separate request response slot. Replaying a retained
candidate is rejected in the guarded write. Producer replay recognizes the same
terminal candidate digest before uploading it again, so later documents on the
source shard can proceed. Retryable outcomes remain eligible for dispatch.
The ordered rejection marks output
coverage as terminally failed and preserves prior accepted bytes. A current
artifact proof and its commit-time certificate reject outputs superseded by a
newer cycle rejection. A later valid publication clears the coverage failure and
provides a newer proof. Transient responses preserve the cycle record.
Co-located capacity and authority readiness failures advance the apply watermark
and retain immutable uploads for retry. A cross-shard cycle rejection resolves through the ordered decision and
source upload custody. Document artifact inspection retains the latest
semantic rejection per source document and graph index incarnation. Both the
named and list endpoints return its candidate digest, configuration digest,
source version and output status. A prior accepted output is stale until a
later publication by the same producer repairs it, including across catalog
epochs. The inspection record contains no witness node identifiers.

Generated output must first enter private candidate storage, outside the current
accepted artifact namespace. A candidate binds source revisions, producer recipe,
index incarnations, complete contribution replacement, and stable attempt ID.
If one generated artifact feeds several constrained graph domains, all required
acceptances must participate in the same logical publication decision.

The `artifact_graph_publication.zig` boundary authenticates graph effects
on the source shard and supplies managed replay. The source seals its prepared
image before the cross-owner coordinator enlists the affected domains.
The asset publication and graph publication boundaries must be coordinated so a
new current artifact cannot become a successful downstream input before its
validated graph generation is logically accepted.

For semantic rejection, retain the candidate and bounded diagnostics under an
operator-defined byte/count/age policy. Inspection must expose attempt identity,
source/config versions, terminal semantic failure, and repairability. Previous
valid output remains available only as explicitly stale. Required current
coverage must fail while this publication is missing. Capacity, ownership and
concurrency failures are retryable and must remain distinct from `GraphCycle`.
Reprocessing creates/fences a new attempt; replay must not resurrect an older
rejected contribution. Garbage collection must retain anything referenced by an
unresolved transaction or an inspectable candidate.

The validator stores at most 64 node IDs and 4096 identifier bytes for a cycle
witness; it omits an oversized path completely. The response layer must check
every node against current authorization and disclose no path if any node is
inaccessible. Do not copy raw witness data to public logs, metrics or errors.

## Activation, lifecycle and runtime admission

An in-place promotion that changes only an unconstrained edge type to DAG
preserves the existing index incarnation. The authority scans its existing
physical contributions and source rows before the projection can adopt the
certified declaration. The physical projection must match the certified
configuration as well as its generation. A changed or removed declaration
abandons unpublished work. Publication advances the job to remote binding
installation in the same transaction as its authority certificate.
A new scan after a rejected attempt removes uncertified contribution rows
in bounded pages under its own fence. It leaves active authorities intact.

Existing-state activation needs a bounded, resumable scan of authoritative
contributions, a stable snapshot and persisted traversal/cursor state. Fence
writes or retain/revalidate all admitted deltas during that scan. Do not expose
an enforcing state until the complete existing domain and concurrent mutations
are covered. Invalid existing state needs actionable authorized diagnostics,
without silently deleting edges. Exhaustion leaves activation incomplete.

Index creation/replacement, source deletion, contribution retirement, source
precedence updates and graph TTL cleanup must use the same authority. A logical
removal must consider surviving owners and any promoted source. Index retirement
must wait for pending decisions and fence generation reuse. Query-time visibility
filters cannot define integrity membership.

Backup/restore must include the accepted domain ledger, owner/incarnation
bindings, unresolved reservations, terminal transaction decisions, accepted
artifact references and retained rejection records. Raw import must remain
non-enforcing until bounded activation proves the complete imported graph.
Shard movement must carry source participants while keeping the table-wide
constraint domain intact. Cross-version protocol activation must ensure old
writers cannot bypass admission.

HTTP, native embedded and Lite must share these semantics, including transactions
and transforms. Serverless/lake, replication/import and other runtimes must
explicitly reject DAG admission until they support the complete authority and
publication protocol.

## Verification

From `zig/`, using Zig 0.17:

```sh
zig build --build-file build.focused.zig dag-constraint-test
zig build --build-file build.focused.zig dag-constraint-bench -Doptimize=ReleaseFast
```

The tests are also dependencies of the root `unit-test` aggregate. The focused
build avoids constructing the full server/inference build graph.

The tests compare cycle results with an independent Kahn oracle for every
four-node graph and every three-node replacement from an acyclic initial graph.
They also cover self-loops, multi-parent graphs, final-state reparenting,
10,000-node depth, shared descendants, budget dimensions, allocator failures,
reader unavailability, non-progressing cursors, post-read deadline expiry,
witness authorization, codec corruption, and value-level restart/owner changes.

The benchmark emits JSON for deep/wide graphs and small/large replacement
inputs, with median time and tracked work/memory. It uses in-memory accepted
adjacency. The authority reservation benchmark reports busy rejections and
median time per operation at 0, 1, 7, and 63 challengers per reservation.
End-to-end network and durable publication costs require a running cluster.

The HTTP tests in `e2e/antfly/test_graph.py` start with documents on a
two-shard Raft table. They exercise multi-parent activation, self-loops,
cross-shard cycles, explicit relationships opposing field-derived ones, atomic
reparenting, opposing simultaneous requests, and index retirement. A separate
test checks that an existing cross-shard cycle produces a redacted terminal
failure on both the individual and list index endpoints.

The storage tests round-trip a native replica snapshot under the same source
identity and reject a cycle after a term change. Two-root staged publication
tests exercise owner votes, rejected candidate inspection, and recovery across
reopen. The ordered-artifact suite checks downstream freshness after an invalid
replacement crosses a catalog epoch. Historical restores and range-copy
protocols that cannot enroll a successor source reject constrained roots.

Live two-shard tests exercise opposing generated candidates, generated versus
explicit publication, and stale-output repair. The three-replica test elects a
new authority leader, rejects an inverse edge, and admits an atomic reparent.
Coordinated split, merge, and historical restore with changed ownership need a
successor enrollment protocol.
Standalone native and Lite catalog creation need a local activation driver
before they can initiate an enforcing generation.

## Local kernel benchmark sample

Measured on 2026-11-17 on the development macOS arm64 host using Zig 0.17
`ReleaseFast`: one warmup followed by seven runs, reporting the median. Fixture
allocation is outside the measured interval; validation and its cleanup are
inside. Physical requests are zero because adjacency is already in memory.
Tracked peak memory covers validator allocations, not the caller's input
buffers, fixture or process RSS. These are observations, not latency targets.

| Input | Size parameter | Visited nodes | Examined edges including delta | Median ms | Peak MiB |
| --- | ---: | ---: | ---: | ---: | ---: |
| deep | 100,000 | 100,000 | 99,999 | 16.37 | 13.09 |
| wide | 100,000 | 100,000 | 99,999 | 15.53 | 7.05 |
| replacement | 100,000 | 100,000 | 100,001 | 16.12 | 13.09 |
| shared_replacement | 100,000 | 200,002 | 300,002 | 42.17 | 22.97 |

The shared replacement adds 100,000 branches that converge onto one 100,001-node
chain, while removing the old root-to-tail contribution. Shared traversal state
visits that chain once. This fixture measures final visible-delta validation; it
does not include manifest/precedence reconciliation or generated artifact work.


### Generated contribution replacement

The `generated_manifest_replacement` benchmark times candidate hashing, domain
reservation, the diff against the stored producer manifest, owner-count changes,
cycle validation, accepted ledger writes, and the terminal receipt. It replaces
half the targets of one producer. Another accepted producer retains ownership
of half the removed targets. Fixture construction and ordered key snapshot
creation are outside the timer. Storage is in memory.

| Targets per manifest | Removed / added | Removed with another owner | Ledger requests | Median ms | Peak validator MiB |
| ---: | ---: | ---: | ---: | ---: | ---: |
| 100 | 50 / 50 | 25 | 327 | 0.147 | 0.063 |
| 1,000 | 500 / 500 | 250 | 3,252 | 1.655 | 0.538 |
| 10,000 | 5,000 / 5,000 | 2,500 | 32,502 | 19.367 | 5.404 |

These macOS arm64 Zig 0.17 `ReleaseFast` results use seven measured runs
after one warmup on 2026-11-30. The companion reservation benchmark rejected
all 6,300,000 competing attempts at 63 challengers per reservation, with a
median of 9 ns per begin, busy return, or abort in that configuration.
