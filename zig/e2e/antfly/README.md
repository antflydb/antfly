# E2E Coverage

This directory holds portable end-to-end tests for Antfly Zig.

See [FLAKES.md](../FLAKES.md) for the table of known E2E flakes, where they were
seen, and whether they are open or closed. Investigation details live in git
history and the linked PRs.

Use product-area names for test files. Do not use migration labels like `*_parity.py`.

## Current Coverage

- `test_secrets.py`
  - standalone, distributed metadata/data, and serverless native secrets through real background embedding requests
  - live rotation, restart, file/environment fallback, unavailable keys, and metadata-only administration
  - metadata follower writes, leader failover/catch-up, grant revocation, and native outage rejection
  - serverless admin authentication and concurrent writers across two processes
  - opt-in real S3/GCS conditional publication; see [secret-store qualification](../../SECRETS.md#secret-store-qualification) for commands and CI setup

- `test_context_sources.py`
  - cross-table context sources between multi-shard tables through the artifact enrichment endpoint
  - consumed-field changes, membership joins and deletions rebuild the dependent artifact across tables and Raft groups
  - unrelated source rows do not rebuild unaffected dependents
  - admission rejects unknown source tables and cross-table generated-input cycles

- `test_aggregations.py`
  - exact terms and stats over 11,000 synthetic documents
  - read-only control followed by three trials with ten readers and two concurrent writers inserting documents without the aggregated field
  - every query, aggregate value, and write response is checked; HTTP and server-log failures are retained in test output
  - success at the configured aggregation budget and rejection above it
- `test_quickstart.py`
  - serverless quickstart flow
  - text search
  - published query
  - internal artifact inspection
- `test_graph.py`
  - serverless graph neighbors, traverse, and shortest-path queries
  - stateful public graph neighbors, traverse, shortest-path, field-edge extraction, and graph pattern queries
- `test_sparse.py`
  - stateful public sparse-vector import
  - dense+sparse hybrid query coverage
  - merge/pruner coverage
  - reranker coverage
- `test_retrieval.py`
  - stateful public retrieval-agent pipeline queries
  - semantic and hybrid bounded retrieval coverage
  - tree-search coverage from prior retrieval hits and `$roots`
  - JSON generation step coverage
  - bounded classification/confidence/follow-up coverage
  - fixed-body SSE streaming coverage
  - rejection of invalid tree-search requests without start nodes or seed hits
- `test_transactions.py`
  - stateful public multi-shard single-table batch commit
  - multi-key balance update and conservation check
  - repeated multi-shard commit and post-commit recovery/health verification
  - client-timeout multi-shard batch partial-visibility check
  - stateful public atomic multi-table batch commit
  - mixed insert/delete across tables
  - abort on invalid table without partial writes
  - multi-table transform commit
  - stateful public OCC read/modify/write commit
  - stale-version conflict handling
  - cross-table OCC commit
  - OCC transform commit
  - two-writer OCC lost-update protection
  - concurrent OCC read/modify/write with only one winner
  - session transaction begin/stage/commit with transforms
  - savepoint rollback around staged transforms
  - explicit session read stage with snapshot verification
  - explicit session write stage and commit
  - explicit session delete stage with abort preservation
  - explicit session delete stage and commit
  - mixed explicit session read/write/delete commit
  - session stale-version read conflict response
- `test_schema_migration.py`
  - stateful public schema update
  - migration metadata
  - full-text rebuild from `full_text_index_v0` to `full_text_index_v1`
- `test_schema_indexing.py`
  - `x-antfly-index: false` and non-text declarations stay unindexed under `additionalProperties: true` and `infer_types`
  - `additionalProperties: false` rejects rows with undeclared fields
- `test_index_lifecycle.py`
  - shared backend-agnostic table index lifecycle coverage
  - back-to-back external vector index admission installs every write path before background catch-up
  - deleting a full-text index retires its inline artifact enrichments before the next write
  - stateful and serverless both run here when the behavior is part of the shared `/tables/...` contract
  - rejection of non-Go public full-text chunk-source config
  - chunker-driven full-text routing from template chunks, normalized to index-visible semantics
  - serverless-only publication and materialization assertions live here too when they are still part of the index lifecycle area
  - chunk-aware full-text publication-state specific assertions
  - named vector/sparse publication-action visibility during metadata-only republish
- `test_sync_levels.py`
  - shared backend-agnostic `sync_level=full_text` visibility on `/tables/{table}/batch`
  - serverless-specific `sync_level=enrichments` rejection when background materialization is required
- `test_transforms.py`
  - stateful public `$max` update semantics
  - upsert with transforms
  - concurrent `$max` updates converge to the highest value
  - atomic `$inc` counter semantics
  - mixed `$max`/`$inc`/`$addToSet`/`$set` updates
  - serverless transform visibility across `latest` then `published`
- `test_foreign_sources.py`
  - shared backend-agnostic live PostgreSQL foreign-table query coverage
  - filtered foreign-table query coverage
  - unsupported foreign aggregation rejection
  - Antfly-to-Postgres join coverage
- `test_cdc.py`
  - stateful public PostgreSQL CDC snapshot import coverage
  - stateful public PostgreSQL CDC insert/update/delete streaming coverage
  - explicit slot/publication config coverage on the replicated table contract
- `test_backup_restore.py`
  - stateful public table backup to `file://`
  - drop and restore round-trip through `/tables/{table}/backup` and `/tables/{table}/restore`
  - document lookup and full-text query still work after restore
  - cluster `/backup`, `/backups`, and `/restore` round-trip for local `file://` backups
  - backend-gated remote cluster round-trip coverage for `s3://` and `gs://`
- `test_extensions.py`
  - full-suite record-tools extension package projection from `zig/e2e/fixtures/extensions/records`
  - standalone and distributed extension lifecycle dry-run coverage
  - standalone install plus scoped `/mcp/v1/extensions/records` tool listing coverage
## Harnesses

- `serverless_api`
  - serverless-oriented fixture
  - can auto-start `./zig-out/bin/antfly standalone`
- `stateful_api`
  - stateful API fixture
  - intended to run against either Go or Zig implementations
  - when auto-starting Zig locally, it launches `antfly standalone`
  - configured with `ANTFLY_STATEFUL_URL`
  - optional `ANTFLY_STATEFUL_API_ROOT`
  - use `/db/v1` for Go Antfly; local Zig `antfly standalone` serves stateful routes at the root

## Shared vs Serverless-Specific

- Prefer backend-agnostic tests for product-contract behavior.
  - If both stateful and serverless should support the same `/tables/...` behavior, keep it in a shared file like `test_index_lifecycle.py`.
- Keep one product-area file even when some tests are backend-specific.
  - If an assertion is still part of index lifecycle, keep it in `test_index_lifecycle.py` and use `serverless_api` directly for serverless-only publication checks.
- Normalize visibility semantics explicitly in shared tests when needed.
  - Example: chunker-driven full-text routing is shared behavior, but the visibility wait differs by backend today, so the shared test uses index-visible semantics:
    - stateful: `sync_level=full_text`
    - serverless: write then explicit publish
- Keep publication/status checks in the same product-area file when they are part of that lifecycle.
  - Example: chunker-driven full-text searchability and serverless `full_text_source_mode` / publication-action assertions now both live in `test_index_lifecycle.py`.

## Recovery Coverage and CI Runtime

Required base CI runs the same marker selection in three Antfly lanes: ordinary
tests and two distributed-recovery shards. Any test depending transitively on
`three_by_three_backup_cluster` enters one recovery shard automatically. The
partition is exhaustive and disjoint; the aggregate E2E gate requires every lane
to pass. Local/default and full-suite runs remain unsharded.

The distributed backup and restore round trip also has a QuePaxa qualification
case. From the Zig directory, run it with a current Antfly binary.

```bash
ANTFLY_E2E_QUEPAXA=1 uv run --project e2e/antfly pytest \
  'e2e/antfly/test_backup_restore.py::test_three_by_three_cluster_backup_restore_through_metadata_public_api[quepaxa]'
```

The same three-by-three fixture can launch dedicated server executables and
use the focused CLI to enroll store roots. From the Zig directory:

```bash
zig build runtime-artifact -Dstrip=true -Dlocal-inference=false -Druntime-artifact-role=metadata
zig build runtime-artifact -Dstrip=true -Dlocal-inference=false -Druntime-artifact-role=data
zig build runtime-artifact -Dstrip=true -Dlocal-inference=false -Druntime-artifact-role=cli

ANTFLY_E2E_QUEPAXA=1 \
  ANTFLY_E2E_METADATA_BIN=zig-out/bin/antfly-metadata \
  ANTFLY_E2E_DATA_BIN=zig-out/bin/antfly-data \
  ANTFLY_CLI_BIN=zig-out/bin/antfly-cli \
  uv run --project e2e/antfly pytest \
    e2e/antfly/test_backup_restore.py \
    e2e/antfly/test_online_merge_recovery.py \
    e2e/antfly/test_relational_integrity_recovery.py \
    -k 'mixed_relational_restore_survives or cold_donor_after_cutover or row_policy_publishes_to_every_shard'
```

The mixed restore tests cover portable and native snapshots after coordinator
and data-owner crashes. They check partial-index results and row versions, then
use SQL through each data gateway to verify the full restored row set. The
online merge test restarts every data process after cutover and drops the first
successful donor-release reply. The same checks run against both backends.
The row-policy test uses authenticated document reads and writes across three
shards. It checks enforcement before and after a cold data restart, then
disables the policy and verifies that the original rows become visible again.

Roles without overrides use the executable selected by `ANTFLY_BIN`.

`test_replication_recovery.py` runs the same public document workload as
`test_standby_streams_public_writes_restarts_and_rejects_writes`. The workload
inserts two rows, confirms both are readable, then updates one row, deletes
the other, and inserts a third. Raft and QuePaxa verify the changes and the
original catalog identity on both surviving voters after cold metadata and
data quorum restarts. The distributed cases also verify the recovered rows
through SQL and require SQL to reject reads while the data quorum is down.
Hot standby waits for remote apply and verifies the document state after a
fenced promotion. A separate force-promotion case verifies that the applied
prefix survives while a locally committed write awaiting remote
acknowledgement stays absent.

The catalog agent job cases also restart a majority without the admitting
worker. Set `shared_bootstrap_admin=True` when a scenario requires the same
admin account across nodes. The fixture provisions one fresh account
identifier for that cluster. With separate bootstrap accounts, even the
same username and password cannot read, cancel or advance the original job.

Approved PR CI dispatches its workflow from the default branch, then checks out
the PR revision. Changes to the lane matrix or runner-local temporary directory
must land on the default branch before they affect PR runs; changes to the test
code and scripts are exercised from the PR revision.
PR branches must merge main to obtain the required shard helper before running
the new workflow. Missing helpers fail CI rather than skipping recovery coverage.

To reproduce a recovery lane from the repository root without rebuilding:

```bash
SKIP_BUILD=1 ANTFLY_E2E_SUITE=antfly-recovery-0 scripts/ci/zig-e2e-base-linux.sh
```

Use `antfly-recovery-1` for the other shard, or `ANTFLY_E2E_SUITE=antfly
ANTFLY_E2E_SHARD=ordinary` for ordinary tests. Each lane retains the existing
bounded process/cluster concurrency. Disposable databases use runner-local
disk, not tmpfs; crashes must still exercise durable WAL and reopen behavior.

Keep deterministic protocol/state-machine combinations in unit tests or VOPR.
Keep E2E coverage where the assertion depends on actual HTTP query semantics,
cross-owner UNIQUE/FK routing, process death, durable restart, or publication
reply loss. Do not remove a real-process case until its replacement exercises
the same invariant and fault boundary. Poll observations, not deterministic
requests after an explicit visibility barrier; replay mutations only after a
known pre-commit rejection, never after an unknown transaction outcome.

### Signed storage proofs

Both replicated backends enroll every initial storage root before a test
runs. Registration tells metadata which voters are running. Enrollment
binds each physical root and its signing key to the catalog incarnation.
For tests of missing proofs, pass the initial node IDs in
`snapshot_enrollment_nodes`. An empty tuple withholds all proofs. Enroll
replacement roots explicitly before requesting signed evidence from them.

### Authenticated SQL population and lock recovery

The population test runs the same SQL workload on a small cluster and on
three data and three metadata voters. The larger fixture provisions a fresh
admin instance ID across all six stores so the metadata worker can verify
the submitting principal. It checks copied rows and refreshed materialized
views, restarts cold majorities, and verifies prepared row and table locks
and session advisory locks before resolving them. Run both engines from
the Zig directory with a current binary.

```bash
ANTFLY_E2E_QUEPAXA=1 uv run --project e2e/antfly pytest -n0 \
  e2e/antfly/test_sql_population.py
```

The repeatable-read case adds a fourth data node and opens a connection
on the node outside the table's three voters. The fixture supplies a fresh
SQL preparation issuer and secret to the cluster. A concurrent writer
changes a row while the connection is idle for longer than a remote
snapshot lease. The connection must see the old row until rollback and
the new row afterward. The same test checks that a read-committed query
prevents a subsequent isolation change in that transaction.

## Rolling restart and upgrade recovery

The rolling test starts three metadata and three data voters. It kills one
at a time, commits indexed rows and a catalog change with that voter down,
then reopens the same disk. It finishes with a cold data and metadata
majority and rechecks the rows and catalog receipts.

By default every restart uses the initial binary. To test two builds, keep
two distinct stripped executables named `antfly` and set the target explicitly.
Run from `zig/e2e/antfly` with role-specific binary overrides unset.

```bash
ANTFLY_BIN="$PWD/../../.zig-cache/initial-release/antfly" \
ANTFLY_E2E_ROLLING_TARGET_BIN="$PWD/../../.zig-cache/release-candidate/antfly" \
ANTFLY_E2E_QUEPAXA=1 uv run pytest -n0 test_replication_recovery.py -k rolling_restarts
```

QuePaxa starts with a build from its first release series. Each cluster
keeps its original replication mode. The route inventory excludes tests
that switch binaries during the workload.

Set `ANTFLY_QUALIFY_ENCRYPTED_VOLUMES=1` to also run
`test_rolling_restarts_protect_index_backlog` on a disposable encrypted
owner volume. This case inventories each stopped data voter before its
first restart. After the rolling writes it stops all data voters together,
checks the same directory owners and store IDs, scans for cleartext
markers and verifies every replica's named text index before cold recovery.

### Live ownership transfer during relational TTL

Run from `zig/` on POSIX with a stripped Debug server. The build option
enables a local test gate after a TTL worker captures authority and before
it starts planning a deletion. The fixture controls the gate through a
temporary directory inherited by its own subprocesses.

```bash
zig build antfly -Dstrip=true -Doptimize=Debug -Dtest-ttl-handoff=true
ANTFLY_BIN="$PWD/zig-out/bin/antfly" ANTFLY_E2E_QUEPAXA=1 \
  ANTFLY_E2E_TTL_HANDOFF=1 uv run --project e2e/antfly --locked --with PyYAML \
  python -m pytest -n0 e2e/antfly/test_relational_integrity_recovery.py::test_coordinated_ttl_rejects_resumed_owner
```

Both engines run two schedules. One transfers the parent shard to another
voter. The other returns ownership to the original voter under a later
term or assignment generation before resuming its old worker. Each holds
fresh work until the old prepare fails and both parent and child remain
visible. The current owner must then expire the parent and cascade to the
child. The ordinary cold-quorum case runs without the build option.

### Lost conditional S3 replies

Use a loopback HTTP S3 endpoint with a pre-created test bucket. Set
`OBJECTSTORE_S3_INTEGRATION=1`, `OBJECTSTORE_S3_TEST_BUCKET`,
`AWS_ENDPOINT_URL`, the test credentials and `ANTFLY_BIN`. From
`zig/e2e/antfly` run `uv run --locked --with PyYAML python -m pytest -n0 -m objectstore_integration test_backup_publication.py`.
A local proxy drops a successful reply after the conditional reservation
update or the create-only aggregate write. The public backup must complete,
a second backup must succeed, and restoring the first must recover its
original contents.

### Tenant recovery across replication backends

Run the tenant recovery cases from the repository root with `ANTFLY_BIN`
set to the absolute path of the combined server. Set
`ANTFLY_TENANT_PREVIOUS_BIN` to a distinct earlier build for rolling
restarts. Both builds must support the same tenant profile. Use two builds
from the first QuePaxa release series for that backend.

```bash
mkdir -p zig/zig-out/bin
(cd go/pkg/sdk && GOWORK=off GOEXPERIMENT=simd go test -c -o ../../../zig/zig-out/bin/tenant-sdk-probe .)
cd zig/e2e/antfly
ANTFLY_TENANT_SDK_PROBE="$PWD/../../zig-out/bin/tenant-sdk-probe" \
  ANTFLY_E2E_QUEPAXA=1 uv run --locked --with PyYAML python -m pytest -n0 \
  test_tenant_failover.py -k 'streamed_snapshot or plaintext_snapshot_migration or snapshot_and_log or operator_cluster_restore or rolling_upgrade'
```

The stream check transfers a snapshot and log to a fresh deployment.
It merges and rekeys the chain, restores the rotated snapshot, restarts
all six processes and checks the ordered row digest and source denial
again. The protected Raft and QuePaxa cases use independent source and
destination keyrings. They scan stopped data voters and archive files for
known plaintext markers. These cases exercise engine encryption. To test
filesystem remounts separately, run `test_encrypted_tenant_streamed_snapshot`
with `ANTFLY_QUALIFY_ENCRYPTED_VOLUMES=1` on an encrypted-volume test host.

To produce a JSON report for both protected restore routes, run the
following from the repository root after building the probe above.

```bash
ANTFLY_TENANT_SDK_PROBE="$PWD/zig/zig-out/bin/tenant-sdk-probe" \
PYTHONPATH="$PWD/scripts" zig/e2e/antfly/.venv/bin/python -m recovery.local_transport \
  --focus protected-tenant-recovery --binary zig/zig-out/bin/antfly
```

The runner fingerprints the server and probe. Each route preserves
the consensus backend, with one Raft case and one QuePaxa case. The
source exports nine rows and a 129-row increment. The separate
`test_tenant_plaintext_snapshot_migration` case converts a pinned
nine-row plaintext backup in memory and restores the encrypted stream
and increment on the original backend.
Each deployment has three metadata and three data voters. Each data
voter has two shared directory keys and four keys per table for the
grants, source and destination tables. On each side the test authenticates
42 data stores, six catalog stores and six process-local account stores.
It opens each account database with the deployment's independent auth
keyring and checks the owner, directory receipt and account records.
It takes the source keyrings offline before restoring and checks that
no store ID survives the transfer. The report
records the cold read count, process restarts, source access denial and
verified store counts for each route.
It records zero filesystem remounts.

Run the same command with `--focus tenant-chain-recovery` to verify
the retained base and increment together. A fresh Go process reopens
the saved merge with all three ciphertext pins. The controller verifies
the two source digests and terminal cursor from the SDK admission,
then independently checks ordered rows before and after restart.
The standalone cases require one admitted member. Both reports count
the four retained members across the three backup generations.

If a restore write returns the tenant endpoint’s explicit unknown-outcome
response, the SDK checks the durable checkpoint without resending the
page. It continues only with the expected archive, scope, row count,
last key and log head. The large fixture stops if an uncertain write
remains unresolved after its observation window. A 409 or a permission
error stops the attempt immediately.

The SDK keeps the latest changes in memory up to 4,096 keys or 4 MiB
of charged data, then spills sorted runs to encrypted scratch. It streams
the final merge and reuses a single output page across input frames.
To measure SDK merge and restart verification separately from network
and cluster costs, run this from the repository root.

```sh
cd go/pkg/sdk
GOMEMLIMIT=32MiB go test -ldflags="-s -w" -run '^$' -benchmem -benchtime=1x \
  -bench '^Benchmark(ApplyTenantSnapshotSegment|ReopenTenantSnapshotRestore)$' .
```

The Go memory limit is soft. The benchmark reports cumulative allocations
per operation. Measure peak resident memory separately with a compiled
test binary and include fixture creation in the process measurement.

To reconcile all three generations, use the same command with
`--focus tenant-fleet-recovery`. The runner fingerprints both binaries
and records the results under `raft_tenant_fleet_recovery` and
`quepaxa_tenant_fleet_recovery`. CI retains this JSON with the candidate
test results.

Raft and QuePaxa run independently. For each backend, the test starts
a new protected deployment per generation, restarts all six processes
on each destination and submits three receipts to the fleet recovery
verifier. Every generation records the source and destination backends.
Omitting any one receipt must prevent verification. The four original
key versions remain required while those files are retained.

Each recovery worker must be able to read the destination and must be
denied access to the source table on the recovery cluster. Pass a
`probe_source(tenant_id, source_table)` callback to
`recovery.tenant_backups.drill`. Use the same login as the destination
read and return the HTTP status and decoded response object. The
controller supplies the tenant and table from the pinned SDK inventory.
It requires HTTP 403 with no rows before and after restart, within the
same process observations as the ordered destination reads. The receipt
records only `source_status` for this check. Regenerate receipts missing
either observation before using them for retirement.

The fleet runner also discards a successful source commit reply on each
protected backend. It requires one begin, one stage and one commit,
followed by a durable status read for that transaction and a matching
document read through all three data endpoints.

The large encrypted-volume drill stages each 32-row source batch in its
own transaction session. If the commit reply is lost, it checks the
original transaction ID. Only an active session permits resubmitting the
same commit. Pending decisions stay under observation. An abort,
mismatched ID or unavailable durable receipt stops setup.

The large encrypted-volume drill records the same denial after the
interruption, each of three voter restarts, resume and final readback.
The local qualification runner requires all six measurements. A failed
login or unavailable endpoint does not establish source isolation.

For real filesystem recovery, use the same probe with the mounted
runner on macOS with `hdiutil` or on a Linux host with permission to
create disposable LUKS2 mappings and mount ext4.

```bash
ANTFLY_TENANT_SDK_PROBE="$PWD/zig/zig-out/bin/tenant-sdk-probe" \
PYTHONPATH="$PWD/scripts" zig/e2e/antfly/.venv/bin/python -m recovery.local_transport \
  --focus mounted-tenant-recovery --binary zig/zig-out/bin/antfly
```

Each route uses three separate encrypted filesystems. The source
stays detached from export completion through destination verification.
The archive remounts before the merge and again after the destination
has restarted and served the ordered read with the archive detached.
The destination remounts after all six processes stop. The test resumes
an interrupted primary-key rewrap on each stopped data voter, checks
that the previous key cannot open any of the 21 affected envelopes,
and restarts with only the successor primary key. After shutdown, the
audit matches each successor's path, store ID and envelope digest to
its completion receipt. It also checks every physical envelope against
the authenticated inventory and rejects missing enrollment dependencies,
unexpected files named `directory.key` and symlinked directories.
WAL, projection and
catalog key rotation have separate drills. The mounted runner counts
two archive remounts and one destination remount per route. It excludes
the source reattachment during cleanup.

The operator cases reopen an older image with the same node identities and
require current grants before serving tenant rows. Both use the original
replication backend. The rolling case verifies a cursor issued before the
first process restart against a write made after the final restart.

Run the live peer partition scenario from the same directory with
`ANTFLY_E2E_QUEPAXA=1 uv run --locked python -m pytest -n0 test_tenant_failover.py::test_tenant_peer_partition`.
The fixture keeps all six public listeners up. It isolates the catalog work
owner, waits for a successor, then revokes one tenant while another continues
reading. Only the isolated metadata listener may report unavailability in
place of denial. A separate case cuts the data quorum and requires a read
to return no rows while the gateway cannot validate its grant. Both cases
check access again after the links heal.

### Source knowledge on distributed owners

Set `ANTFLY_BIN` to the absolute path of the combined server. From the
repository root, compile the Go source publisher tests once and run them
against disposable three-voter metadata and data groups with shared document
artifact storage.

```bash
mkdir -p zig/zig-out/bin
(cd go/pkg/sources && go test -c -o ../../../zig/zig-out/bin/source-knowledge.test .)
cd zig/e2e/antfly
ANTFLY_SOURCES_TEST_BIN="$PWD/../../zig-out/bin/source-knowledge.test" \
  ANTFLY_E2E_QUEPAXA=1 uv run --locked --with PyYAML python -m pytest -n0 \
  test_source_knowledge_recovery.py
```

The permissions case checks narrowed and withdrawn access to shared evidence
through all three data gateways.
The domain and recipe cases restart cold majorities of both groups before
querying the original data through the public gateway. Each engine runs
the same Go assertions. The suite skips when the probe is unset.

## Matched public route observations

To check all public database routes on a single candidate, build the combined
server and run the [paired matrix](replication_matrix.txt) from the repository
root. The runner launches fresh Raft/Raft and QuePaxa/QuePaxa clusters for
each scenario. Keep the selected executable unchanged throughout the run.

```bash
(cd zig && python3 tools/run_bounded_zig_build.py -- build antfly \
  -Dstrip=true -Dlocal-inference=false)
cd zig/e2e/antfly
uv run --with PyYAML python replication_matrix.py \
  --binary ../../zig-out/bin/antfly --report ../../.zig-cache/replication-matrix.json
```

The runner overrides per-role binary settings and checks the candidate's
SHA-256 digest against all three roles. It fails on skipped scenarios, missing
pairs, or any route without a paired success, except for the eight explicit
data gateway rejections in [the checker](replication_matrix.py). These require
a paired assertion of the expected error and must have no successful response.
Every scenario must contribute a common operation on the same role.
The catalog lifecycle scenario requires seven metadata operations and four
data gateway operations on both engines. Exercising a route only through
one listener cannot satisfy the other listener's check.

The [protected artifact scenario](test_context_sources_auth.py) runs the same
row policies on three metadata and three data voters per engine. The report
must show successful batch writes, enrichment registration, dependency
lookups and impact queries on both data gateways. The scenario also checks
that callers cannot learn filtered keys or versions from dependency errors.
The separate storage checks retain their original deployment layouts.

The [graph and resolution scenarios](test_resolution.py) run ranked graph
queries through every data gateway on one and three shards. Only one
document has a vector. The text list in the hybrid query matches only
its neighbors. Starting the traversal from the wrong list changes the
final order. The tests check that a filter can remove the only seed,
that a list filter cannot restore an excluded row and that MATCH bindings
and stored projections agree. The recovery case repeats the graph lookup
after restarting the data processes.

The [artifact model replacement tests](test_distributed_artifact_replay.py)
require both engines to accept a model change through the data gateway
and advance its reprocessing job. The base case restarts the accepting
gateway mid-job and checks the saved progress of all three shards.
The recovery suite also checks a dependent artifact and a PDF reader
whose in-flight result is superseded by a newer document.

The runner atomically replaces the report at startup and after each teardown.
Only passing cases contribute observations. During the run, `matrix.passed`
stays false and `matrix.pytest_exit_code` is null. An interruption leaves
the last completed observations available for diagnosis. Only the final
report can pass the checks above.
Add new scenarios using pytest node IDs with `{engine}` in place of the
fixture's `raft` or `quepaxa` parameter. A passing inventory still needs the
separate fault, SQL semantics and durability suites.

The paired [catalog scenarios](test_catalog_resilience.py) run on three
metadata and three data voters with production election timing. They submit
10,000 groups through the resumable reporting protocol, then check that
control reads stay below 1 MiB while diagnostic reads retain all 10,000
runtime reports. They also exercise schema progress replay, concurrent
tenant migrations and foreground traffic during a skewed migration.

For release qualification, set `ANTFLY_WASMTIME_LIB` to the Wasmtime shared
library and add `--include-recovery` to the same command. This also runs
[additional paired workflows](replication_recovery_matrix.txt) covering PDF region
recovery after a cold restart, replay after a terminal PDF failure, three-shard
chunk search, vector replacement, embedding indexes created before and after
chunking, grouped sources, foreign keys, cancellation before and after
child provisioning with a voter offline, row policies,
credential-filtered document projections after revocation and restart,
schema publication with a lost reply or coordinator crash, SQL extension
loading, SQL population and lock recovery, collation rename, security
labels, role grants and revocation, publication capture, schema evolution,
guarded document views, materialized views, catalog lifecycle, temporary
table isolation after an owner crash, catalog failover during TEMP close,
rolling restarts and tenant isolation. The table creation scenarios drop a
successful catalog reply. The gateway must confirm the original physical
binding or report an unknown outcome if the observation is unavailable.
Neither case allows resubmission. Both recover the original table ID on a
cold quorum without the responding metadata process.

The recovery matrix also runs the distributed cases from the
[shared conformance suite](test_replication_conformance.py). These check
concurrent reads during a batch, duplicate increments across cold restart
and replay of the original receipt after schema or graph changes. The
[graph tests](test_graph.py) also remove a DAG index while a request is
reserved. Retrying that request must leave the counter unchanged. Run the
conformance file directly to include standalone restart, hot standby
promotion and the QuePaxa windowed receipt case.

The [sorted query tests](test_distributed_query_finalization.py) check
page boundaries and recheck access after a reader loses its grant.
The [statement merge tests](test_statement_merge.py) recover a cold
quorum with the donor on either side. After a lost acknowledgment the
test observes the merge without resubmitting it. The report requires
successful batch and query requests on a data gateway for each engine.

The [partition tests](test_relational_integrity_recovery.py) create an
UNLOGGED child under either an UNLOGGED or a replicated parent. The fault
case blocks the new child's provisioning receipt after DDL admission and
reopens two metadata voters on their original disks. Recovery must finish
the reservation with the original table ID. A second gateway then checks
constraint readiness, rejects a missing foreign key, inserts a valid row
and reads both rows through the parent. The data owner stays up throughout
these catalog restarts. A separate owner-crash case verifies that UNLOGGED
data resets when its owner loses the active generation.

The online merge scenarios interrupt
snapshot transfer with an active graph index or a DAG whose cycle authority
is on the receiver or a third shard. The foreign-key cases check retained
references after owner crashes and a lost release reply. Donor-owned DAG
authority and five-voter recovery run separately in the QuePaxa suite.
The generated DAG cases check cycle rejection, repaired output and visibility
after a cold majority restart on one and two shards. Native and portable
backups exercise lost shard, pin and release replies and owner crashes during
freeze, export and release. The changefeed cases check published restores,
replay after a cold restart and expiry after losing the catalog worker.
They also distinguish a delayed quota report from confirmed storage pressure.
The native PostgreSQL CDC cases check cold metadata recovery in both
cutover modes, provider reseeding, and checkpoint owner merges interrupted
at upload start, chunk transfer, sealing, and acceptance. Like the Iceberg
case in the base matrix, they need a disposable PostgreSQL database with
`wal_level=logical`. Set `ANTFLY_TEST_PG_DSN` and `ANTFLY_TEST_PSQL_BIN`
for a user that can create publications and replication slots.
The direct enrichment gate sends a failing batch through every data gateway
and verifies that neither the insert nor the delete took effect.
The store-report tests in [catalog resilience](test_catalog_resilience.py)
run separately because they use internal endpoints.

Add `--include-loopback-s3` to the matrix command to require 24 more
[backup publication cases](test_backup_publication.py). Install `minio` and
`aws` on `PATH`. Each case starts an empty bucket on a new loopback server
with a temporary identity. The proxy loses a successful conditional decision
or aggregate write reply, or returns 503 while the write is unavailable.
The cleanup cases replace an orphaned lease between the gateway's read and
conditional release. MinIO must reject the stale PUT with 412. A second
gateway can then reclaim the replacement using its own ETag.
The storage capacity cases reject the conditional attempt marker PUT with
HTTP 507. The server must log `InsufficientStorage`. After the catalog
restarts, only the successor's backup may appear in the repository.
Both Raft and QuePaxa must reconcile native and portable backups after a
cold catalog restart. The report records whether this group was required.
For a targeted pytest run, set `ANTFLY_E2E_LOOPBACK_S3=1` and
`ANTFLY_E2E_QUEPAXA=1` and select
`test_backup_publication.py::test_distributed_s3_publication_after_cold_catalog`.
The enrichment tests hold a provider response across a worker handoff,
including a return to the original node under a new term or assignment.
The tenant scenarios use authenticated data gateways on
both engines. The gateway SDK case requires Go with `GOEXPERIMENT=simd`
support. It checks the SQL capability probe and uses the Go client to create,
revoke and reissue a grant, checking stale revisions and scoped SQL reads.
The route report observes the Python probe, while the Go test verifies the
SDK requests directly. The tenant tools case uses Node.js to exercise the
worker adapter. The tenant Wasm job case compiles its fixtures with
`wasmtime_wat2wasm` from the configured full Wasmtime C library. It checks
that a permitted patch succeeds and that a rejected patch, a disallowed
import, a looping module and an invalid result leave the row unchanged.
The snapshot and log case checks cursor scope across catalog
failover. During a grants shard outage every surviving gateway must serve
all 24 default tenants. Other cases cover native and gateway SQL, PostgreSQL wire sessions
and transactions, document transforms and restores, and transaction admission
across nine tables by default. The fault cases replay receipts after losing
the grant shard owner, withdraw access during a simultaneous catalog and
shard outage, and recover delegated jobs after restarting the submitting
process. Recovery pairs check online backup admission, whole-cluster recovery
with offline and live grant issuers, and tenant policy transfer on document
and relational tables using portable and native backups. The recorder observes
the source and destination while each cluster is running. A change in engine
or executable between them invalidates the pair.
PostgreSQL wire assertions run through psycopg. The route report
counts only the HTTP requests in those scenarios. The separate Raft metadata
ingress cases retain their original coverage.
The same binary and paired-operation checks
apply to every added case. Check
`matrix.include_recovery` in the report to distinguish the two runs.

The optional `replication_coverage` pytest plugin lists the database operations
in the root `openapi.yaml`. It records successful HTTP requests through
the active data gateways and metadata endpoints in passing tests. The
recovery matrix covers manual and size-triggered splits, requested merges,
scale-out with live or cold-restarted metadata, and node drain through final
removal on three-replica clusters. It tracks the data listeners as membership
changes. Single-replica runs are excluded.
The managed relational pair moves metadata ownership with two DELETE tickets
on one pgwire connection. One has been acknowledged and the other has only
been prepared. The original connection must recover the first receipt and
commit the second ticket at a later log position. The engine
label covers metadata and the ordinary data host. Managed file cohorts
retain their own Raft protocol in both runs. The report counts public HTTP
requests in the scenario, while the test checks pgwire behavior directly.

For managed enrollment and checkpoint recovery, the transport runner uses
unsuffixed Raft case IDs. The report pairs each one with the corresponding
`-quepaxa-host` case, keeping the cipher, transport and recovery settings
identical. The `-quepaxa` cases run a QuePaxa catalog with a Raft data host
and appear separately.
Only public contract paths qualify on either endpoint. From
`zig/e2e/antfly`, use the dedicated executable variables above with absolute
paths, or set `ANTFLY_BIN` to a combined server executable.

```bash
ANTFLY_E2E_QUEPAXA=1 uv run --with PyYAML python -m pytest -n0 \
  -p replication_coverage --replication-report=replication-report.json \
  test_context_sources.py test_transactions.py \
  -k 'hosted_enrichment_rejects or replicated_occ_cross_table_commit'
```

Each row lists the test IDs observed per metadata/data backend pair. A match
requires the same server role, scenario, other parameter IDs and executable
hashes on Raft/Raft and QuePaxa/QuePaxa. Each row separates the qualifying
cases by serving role in `matched_by_role`. Mixed deployments appear separately. The
`builds` section maps SHA-256 digests of the metadata, data and CLI binaries
to passing cases. When an executable differs between the start and end of a
test call, the report lists that case under `excluded_binary_changes` and
omits its observations. Keep the executables unchanged from fixture setup
through teardown for comparisons. The report retains contract templates
and test IDs, omitting binary paths, actual URLs, headers and payloads.
Only the selected run contributes observations. An empty row can indicate
an unselected workload, another client or an untested route.

For a deliberately unavailable operation, use
`assert_distributed_rejection(response, status, expected)` to check both
the 4xx status and the complete text or JSON object. The report pairs
these checks by status under `matched_rejections` with the same scenario,
role and build requirements as successful requests. `rejected_only` counts
routes with a paired rejection and no paired success in this run. An
incidental 4xx during a retry contributes to neither count. For example,
the distributed inference and vector migration scenarios check disabled
personal connections and single-owner storage operations this way.

The checker also compares explicitly asserted catalog outcomes in
`matched_outcomes`. The store-root scenario requires a pending status read
before enrollment and a confirmed receipt after a lost reply. Recovery cases
require a schema conflict with unknown submission status and distinguish an
acknowledged DAG cycle rejection from an unconfirmed abort. An unknown write
can still commit. Neither a setup request nor an incidental 409 or 503 can
satisfy these checks. Every operation still needs the ordinary paired
success or its declared rejection.

Use this inventory to find missing workloads. A 2xx response establishes
route reachability. The scenario assertions establish the promised result,
durability and failure behavior. SQL statements share a route and need
individual scenario checks. The plugin observes Python `requests` calls
during test execution and excludes setup, teardown, CLI, pgwire, direct
internal requests and clients outside the fixture. Additional data frontends
started by the fixture count toward their cluster’s observations.

Eight public operations have explicit negative checks in the distributed
fixture. The [named inference scenario](test_shared_inference_credentials.py)
disables personal ChatGPT connections and checks all five routes for HTTP 403
and `ChatGPTDisabled`. The [vector storage scenario](test_vector_migration.py)
checks that starting, observing and advancing a local storage migration on a
replicated table return HTTP 400 and `VectorStoreRequiresLocalSingleShardTable`.
Quorum reads verify writes on both sides of the rejected commands. The
coverage report excludes these responses from its successful route count.

## Objectstore Integration

`test_backup_restore.py` includes real remote-backend coverage behind the
`objectstore_integration` marker.

Run only those tests with:

```bash
uv run --project e2e/antfly pytest e2e/antfly/test_backup_restore.py -m objectstore_integration -q
```

S3-compatible envs:

```bash
export OBJECTSTORE_S3_INTEGRATION=1
export OBJECTSTORE_S3_TEST_BUCKET=my-test-bucket
export AWS_ENDPOINT_URL=http://127.0.0.1:9000
export AWS_ACCESS_KEY_ID=minioadmin
export AWS_SECRET_ACCESS_KEY=minioadmin
export AWS_REGION=us-east-1
```

GCS envs:

```bash
export OBJECTSTORE_GCS_INTEGRATION=1
export OBJECTSTORE_GCS_TEST_BUCKET=my-test-bucket
export GOOGLE_APPLICATION_CREDENTIALS=/path/to/service-account.json
export GOOGLE_CLOUD_PROJECT=my-project
```

When these envs are absent, the remote backup tests skip cleanly.

### Strict post-quantum S3 recovery

With MinIO and the AWS CLI on PATH, run the self-contained test from
`zig/`. It uses disposable credentials, a loopback bucket and a fresh
test CA. Each rejected proxy must report the expected handshake error
for every ClientHello and receive no HTTP requests. The controls cover
P-384, X25519MLKEM768 and an ECDSA P-384 leaf under the same CA. The
successful proxy uses SecP384r1MLKEM1024 and an ML-DSA-87 leaf. Its
upstream to MinIO is local HTTP.

```sh
go build -o zig-out/s3-tls-proxy e2e/fixtures/s3_tls_proxy/main.go
export ANTFLY_S3_TEST_TLS_PROXY="$PWD/zig-out/s3-tls-proxy"
export ANTFLY_BIN="$PWD/zig-out/bin/antfly"
uv run --project e2e/antfly pytest -q -rs e2e/antfly/test_local_s3_transport.py
```

To run just this drill and emit a JSON receipt, build the same proxy
and run the following command from `zig/`. The `loopback_s3_tls` section
records TLS 1.3, negotiated groups and cipher suites for the local
Antfly-to-proxy requests. It identifies the generated fixture leaf and
each rejected offer. Hosted S3 requires separate deployment evidence.

```sh
PYTHONPATH="$PWD/../scripts" e2e/antfly/.venv/bin/python -m recovery.local_transport \
  --focus s3-loopback-tls --binary zig-out/bin/antfly --proxy zig-out/s3-tls-proxy
```

For a manual key exchange check, run the loopback MinIO fixture through
two instances of the [TLS proxy](../fixtures/s3_tls_proxy/main.go). Build
it with Go 1.27 or later. Give both instances the same ML-DSA-87 server
certificate and private key. The certificate must cover `localhost` and
chain to the test CA. Use a seed-only PKCS#8 ML-DSA private key with Go.
Run these commands from the repository root.

```sh
go build -o zig/zig-out/s3-tls-proxy zig/e2e/fixtures/s3_tls_proxy/main.go
zig/zig-out/s3-tls-proxy --upstream "$MINIO_HTTP_URL" --cert "$CERT" --key "$KEY"
zig/zig-out/s3-tls-proxy --upstream "$MINIO_HTTP_URL" --cert "$CERT" --key "$KEY" --classical
```

Start the proxies in separate terminals. Set `AWS_ENDPOINT_URL` and
`ANTFLY_S3_CLASSICAL_TLS_TEST_ENDPOINT` to the URLs they print. Set
`ANTFLY_S3_TEST_CONTROL_ENDPOINT` to the direct MinIO URL for AWS CLI
verification. Start the restore test with
`ANTFLY_S3_TLS_KEY_EXCHANGE=require_mlkem1024_mldsa87` and
`ANTFLY_S3_TLS_CA_FILE` pointing to the CA PEM file. Select
`test_bundle_restore_to_s3[afe]`. The test requires
the plaintext and classical endpoints to leave the destination
unpublished before the strict endpoint recovers the table. The proxies
log the TLS group for each request that reaches HTTP.

### Packaged transport and recovery qualification

For a targeted rerun against an existing CLI, select one scope from the
repository root. Each command reuses the executable and runs cases serially.

```sh
uv run --project zig/e2e/antfly python -m scripts.recovery.local_transport --focus managed-grants
uv run --project zig/e2e/antfly python -m scripts.recovery.local_transport --focus managed-checkpoints
uv run --project zig/e2e/antfly python -m scripts.recovery.local_transport --focus encrypted-native-archives
uv run --project zig/e2e/antfly python -m scripts.recovery.local_transport --focus consensus-peer-tls
```

Twelve managed checkpoint cases exercise document and relational tables with
default and explicit AES-256-GCM settings. They run with Raft on both services,
a QuePaxa catalog with Raft data hosts, and QuePaxa on both services.
The protected files use dedicated Raft voters in all three configurations.
The relational cases keep each pgwire ticket through catch-up and verify
the stored outcome after a cold restart. Only a confirmed unknown receipt
permits resubmission of the same ticket. A failed receipt lookup permits
another observation. Six more cases cover a protected Raft data cohort.
For each metadata backend, the tests seal a surviving voter, reopen a
replacement cold, and supersede a pinned publication after an election.
The last case checks the journal across retries, requires new approvals,
and compares the published and recovered revisions.

Use `--focus encrypted-managed-rotation` for the two live rotation cases.
For each metadata backend, the runner verifies the capture, both Raft
generations, the selector and the key envelopes while each voter is stopped.
It repeats the checks for all three voters after cold recovery. Inspect
`local_managed_rotation` in the JSON report for the voter IDs and recovered
prefix. This local inventory excludes copies held by external providers.

To check prepared statements across managed SQL failover on encrypted
APFS or LUKS2 storage, run the three Raft cases together.

```sh
uv run --project zig/e2e/antfly python -m scripts.recovery.local_transport \
  --focus encrypted-managed-sql --binary zig/zig-out/bin/antfly \
  > zig/zig-out/managed-sql.json
```

The two column cases import supplied OpenPGP values as a write-only user,
check that a wrong password leaves the row intact and replay an earlier
ticket over a newer value. They restart the data voters, revoke shared or
separate decrypt roles on the existing session and scan every replica
for plaintext import values and passwords.
The range case adds 256 rows per input to a sparse join, stops the leader
and checks protected and public results after revocation. The drill checks
that the spill directory is empty and scans the cluster files for value
markers. The JSON report records the server digest and each case's
ordered checks and elapsed time under `managed_sql_grants`. Elapsed time
includes setup and recovery and should only be used to diagnose the drill.

Use `--focus statement-selector-grants` for the three cold checks of SQL
and graph inputs to full-text search and native row-policy changes. Use
`--focus encrypted-standby-recovery` for six promotion and recovery cases,
including SQL and Cypher statement output. To rerun one case, add its
pytest ID from `--list-cases` with `--case`. The runner labels selected
results separately and checks the same remount and authorization evidence.

To check grant changes during query embedding and reranking, use a
packaged server and the local Go identity fixture.

```sh
uv run --project zig/e2e/antfly python -m scripts.recovery.local_transport \
  --focus ranked-grant-revocation --binary zig/zig-out/bin/antfly \
  > zig/zig-out/ranked-grant.json
```

The directory case uses a mapped OAuth role. The encrypted Lite case uses
a native API key. Each test temporarily removes row access during the
model call and confirms a fresh lookup cannot see the row. Restoring
access must leave the original response blocked, including highlighted
text, aggregates, profiles and the graph walk. Revocation during query
embedding must also prevent a downstream reranker call. The tests separately
check token expiry or key revocation while reranking, retry with the
retired credential and verify that an authorized reader still succeeds.
Both model services run on loopback.

To qualify the OAuth issuer connection separately, build the relay with
Go 1.27 or newer. The fixture also uses OpenSSL and the Go identity test issuer.

```sh
go build -o zig/zig-out/s3-tls-proxy zig/e2e/fixtures/s3_tls_proxy/main.go
uv run --project zig/e2e/antfly python -m scripts.recovery.local_transport \
  --focus oauth-issuer-tls --binary zig/zig-out/bin/antfly \
  --proxy zig/zig-out/s3-tls-proxy > zig/zig-out/issuer-tls.json
```

The 18 cases cover OpenID discovery and a fixed JWKS URL. For each mode,
the report records the negotiated TLS version, group and cipher for both
the initial download and key rotation. The tests check concurrent logins,
rejection of the retired key and expiry of cached keys during an outage.
The negative controls require a handshake rejection before any HTTP request
for classical key exchange, a smaller group under the ML-KEM-1024 minimum,
and an ECDSA leaf under the ML-DSA-87 requirement. The default allows RSA
server certificates with hybrid key exchange. The fixture issues RS256
access tokens. The relay forwards to a disposable local HTTP directory.

The five grant cases cover projected HTTP and CLI lookups, revocation during
remote reads, and SQL column selection across failover. The two checkpoint
cases require HAProxy and OpenSSL with hybrid TLS support. They write enough
document and relational rows to trigger compaction, recover a lagging voter
and cold restart the cluster. Each focused report identifies its scope as
`local-loopback/<focus>`. Only the combined check produces a `local-loopback`
report.

To exercise the released plaintext transfer paths, pass
`--focus released-encrypted-transfer --released "$RELEASED_CLI" --released-sha256 "$RELEASED_CLI_SHA256"`.
Supply the SHA-256 of the extracted executable. The 16 cases keep Raft
throughout. Eight direct transfers exercise primary and full replica
protection with native and encrypted portable backups. Eight rolling
upgrades exercise four service orders for document and relational tables.
Use `--focus released-indexed-upgrade` with the same release arguments
to check both table types after restore, voter loss and rejoin.

For current writers, `test_same_backend_table_recovery` restores plaintext
document and relational tables into protected stores using portable,
native and encrypted portable backups. Set `ANTFLY_QUALIFY_ENCRYPTED_VOLUMES=1`
on an encrypted volume test host for Raft. Set `ANTFLY_E2E_QUEPAXA=1`
to include QuePaxa.

The four native archive cases mount separate encrypted source and destination
filesystems. Run on macOS with `hdiutil` or a Linux host with LUKS2 and mount
permissions. Each case must detach and remount its destination before cold
recovery and fleet verification. The runner verifies the filesystem profile
on every remount. Check `volume_recovery.profile` and
`volume_recovery.verified_remounts` in the resulting JSON alongside
`sha256.antfly` and the exact case list. On Linux run the volume fixture
checks first on a disposable host with loop and device mapper access.

```sh
ANTFLY_QUALIFY_ENCRYPTED_VOLUMES=1 uv run --project zig/e2e/antfly \
  python -m pytest -q -rs zig/e2e/antfly/test_encrypted_volumes.py
```

A skipped live mount test indicates missing host prerequisites. See
[native archive recovery](../../ENCRYPTION.md) for the disk and tool requirements.

The seven peer cases require HAProxy with `ssl_fc_curve` logging and OpenSSL
with ML-DSA-87, SecP384r1MLKEM1024 and X25519MLKEM768. Set
`ANTFLY_HAPROXY` and `ANTFLY_PQ_OPENSSL` to select specific executables.
The tests check negotiated TLS 1.3, SecP384r1MLKEM1024 and
TLS_AES_256_GCM_SHA384 on successful requests through local listeners.
They cover Raft metadata checkpoint upload, hosted agents, data failover,
QuePaxa cold issuer replacement and rolling issuer changes on both
engines. Both data profiles open a
SQL connection on one gateway and send a statement through another.
The issuing gateway must receive the forwarded request over its advertised
HTTPS endpoint. During rolling replacement each catalog listener must
serve authenticated capability and discovery requests. Each data gateway
starts with a different catalog voter first in its endpoint list and retains
the other two for failover. This makes a fresh gateway exercise the listener
whose certificate just changed even when other connections remain healthy.
Raft gateways can direct catalog version reads to the leader. QuePaxa
gateways check the catalog version on each voter.
HAProxy terminates TLS and
forwards HTTP to loopback peers. Deployment checks must cover each actual
proxy leg and client identity separately.

Run the combined check from the repository root with the Python environment
for `zig/e2e/antfly`. Build the Go proxy as described above and install the
tools listed below. Use the extracted released plaintext CLI for this platform
and its independently verified executable SHA-256, not the package digest.
The candidate defaults to `zig/zig-out/bin/antfly`. Use `--binary` or
`--proxy` to select other builds.

```sh
PYTHONPATH="$PWD/py/packages/embedded/src" uv run --project zig/e2e/antfly python -m scripts.recovery.local_transport \
  --openssl-library "$ANTFLY_PQ_OPENSSL_LIBRARY" \
  --released "$RELEASED_CLI" --released-sha256 "$RELEASED_CLI_SHA256" \
  > zig/zig-out/local-recovery.json
```

Both the full run and the signed native primary run require
`ANTFLY_PQ_OPENSSL` and the absolute path of its matching OpenSSL 3.5+
libcrypto. The combined run covers issuer and verifier history, managed
checkpoints, signed backups, peer and proxy connections, standby, S3,
GCS and lake storage. Both configurations include the CLI archive restore.

| Configuration | Server cases | Embedded cases | Total |
| --- | ---: | ---: | ---: |
| CLI only | 92 | 1 | 93 |
| CLI and SDK | 92 | 19 | 111 |

To check just the six native primary cases, run the following from the
repository root with the candidate and both OpenSSL paths set.

```sh
uv run --project zig/e2e/antfly python -m scripts.recovery.local_transport \
  --focus signed-native-primary --binary "$ANTFLY_BIN" \
  --openssl-library "$ANTFLY_PQ_OPENSSL_LIBRARY" \
  > zig/zig-out/signed-native-primary.json
```

The OpenSSL executable signs in its own process. Antfly loads the verifier
library into its process, so that library must be compatible with Antfly's
runtime. On Linux, check the shared library's dependencies when the CLI
returns `BackupAttestationProviderUnavailable` even though `openssl version`
works. The [Linux CI job](../../../.github/workflows/zig-tests.yml) checks a
private copy against the runner's glibc and records the digest of the copy
actually used. It leaves the signer's search path unchanged.

Raft and QuePaxa each exercise normal recovery and recovery with a cold
worker. The other two cases publish through the metadata and data
coordinators. Every case must attest to ML-DSA-87 and SLH-DSA-SHA2-256s
signatures and an independently configured verifier. Simulated GCS and ZIP
copies exercise reconciliation without contacting a cloud provider.

The runner uses fresh local identities and rejects skipped, repeated,
missing and unexpected cases. Accept the report only when the command
exits successfully. The full report lists the passed cases, UTC timestamps,
issuer and relay measurements and tool digests. Under `signed_recovery`, the
metadata coordinator reports four elapsed times from a monotonic clock.
The runner rejects missing, repeated, nonpositive or inconsistent timings.

| Field | Interval |
|---|---|
| `key_rotation_to_publication_seconds` | Starting key rotation through publishing the signed AES backup |
| `key_rotation_to_verified_restore_seconds` | Same start through a durable restore and verified read, including the intervening policy and signer checks |
| `aes_restore_to_verified_read_seconds` | Starting the AES restore request through that verified read, including retries |
| `detached_restart_to_verified_reads_seconds` | Restarting metadata and data voters with the repository detached through verifying both backup generations and the historical restore on every data endpoint |

The last interval is a separate drill. The first and third intervals are
part of the second. Use the third to compare restore times across runs.
The full cutover includes intentional failure and recovery exercises.

Add `--embedded-library "$ANTFLY_LIBRARY"` with the path to the stripped
native library to run the SDK cases and record its digest. The embedded
cases exercise loopback KMS policies.
The fixture compares every KMS request with the proxy's negotiated group
after shutdown. Each downgrade control must reach ClientHello and send
zero KMS requests to that endpoint.

- Archive recovery retries the same destination after rejecting classical
  key exchange, ML-KEM-768 and a classical leaf. It deletes the archive
  and checks the large document on a cold reopen with the recovery key.
- Directory tests cover truncated archive retry, root and named table
  keys, rejected replacement endpoints and rewrap through the CLI.
- Document field and relational column rotation verify that a failed
  rewrap preserves the enrolled key and a successful rewrap preserves
  valid grants. After revocation and
  cold reopen, stale grants and public reads must make no field KMS
  requests. The relational case also checks stale and renewed public SQL
  projections. A renewed decrypt grant uses only the new wrapping key.
- The retained archive test rotates the document and relational field keys
  separately. It checks that fleet reconciliation finds both pre-rotation
  tables and the unrotated table in the intermediate backup. Recovery with
  only the new field key must verify the final backup and fail closed on
  both earlier generations.
- Plaintext migration tests resume a staged or renamed file after removing
  the source. Failed TLS checks and independently denied file and field keys
  must preserve the pending job and file digest. A separate recovery identity
  finishes publication and verifies nested field grants after cold reopen.
  Two additional cases use pinned v0.3.12 document and relational exports
  and check the extra file key used to encrypt the private import.
- Managed file tests interrupt rewrap before copying, after staging,
  during verification of the staged file and after publication. They
  also exercise staged cancellation. A separate writer
  checks the fence. After rotation the recovery identity can read the
  live table using only the successor file key. It must fail to verify
  or reclaim the retained predecessor without its original key. Its
  presence in the inventory still prevents key retirement.

This is unsigned local test evidence. It cannot satisfy a deployment inventory
or authenticate the release digest supplied by the caller.

### Combined local transport qualification

From `zig/`, use the stripped CLI and the Go proxy built above. Install
HAProxy with ML-KEM support, OpenSSL 3.5+, PostgreSQL 17+ psql, MinIO
and the AWS CLI on PATH. Set `ANTFLY_HAPROXY`, `ANTFLY_PQ_OPENSSL` or
`ANTFLY_PSQL` to select specific binaries. Leave the KMS certificate
overrides unset so the fixture generates its own CA and both leaf types.
Check free space before starting. On large filesystems standalone
fixtures require at least 16 GiB plus 256 MiB of free space.

```sh
export ANTFLY_BIN="$PWD/zig-out/bin/antfly"
export ANTFLY_E2E_QUEPAXA=1
export ANTFLY_S3_TEST_TLS_PROXY="$PWD/zig-out/s3-tls-proxy"
export ANTFLY_KMS_TEST_TLS_PROXY="$ANTFLY_S3_TEST_TLS_PROXY"
uv run --project e2e/antfly pytest -q -rs \
  e2e/antfly/test_post_quantum_ingress.py \
  e2e/antfly/test_standby.py::test_standby_requires_hybrid_tls_with_private_ca \
  e2e/antfly/test_local_s3_transport.py \
  e2e/antfly/test_lake_sql.py::test_lake_kms_mount_reuses_authenticated_unwrap
```

Require 15 passes and zero skips. The suite exercises ingress and relay,
Raft, cold and rolling QuePaxa starts, standby replication, local object
storage and lake key unwrap. Run the KMS rotation and archive checks
below for recovery coverage. Keep the embedded Python tests in their
own pytest invocation so they load the correct fixtures. These loopback
tests do not establish which groups or certificates hosted hops use.

### Strict post-quantum KMS recovery

Use the same Go 1.27 proxy with the signed loopback KMS fixture. From
`zig/`, with a stripped CLI installed in `zig-out/bin`, run

```sh
go build -o zig-out/s3-tls-proxy e2e/fixtures/s3_tls_proxy/main.go
export ANTFLY_KMS_TEST_TLS_PROXY="$PWD/zig-out/s3-tls-proxy"
export ANTFLY_BIN="$PWD/zig-out/bin/antfly"
export ANTFLY_BINARY="$ANTFLY_BIN"
export ANTFLY_E2E_QUEPAXA=1
uv run --project e2e/antfly pytest -q -rs \
  e2e/antfly/test_lake_sql.py::test_lake_cache_kms_rotation \
  e2e/antfly/test_lake_sql.py::test_lake_kms_mount_reuses_authenticated_unwrap
uv run --project e2e/antfly pytest -q -rs \
  ../py/packages/embedded/tests/test_kms_encryption.py::test_packaged_kms_strict_pq_archive_cold_recovery
```

Expect eight lake cases and one archive case with no skips. Each strict
test uses a fresh ML-DSA-87 CA and a one-hour localhost certificate.
The key exchange controls share the server identity. The archive case
also checks a classical leaf issued by the generated CA. Supplying an
external identity omits that leaf control. The fixture removes the
generated files when the proxies stop.
To supply an existing test identity, set `ANTFLY_KMS_TEST_TLS_CERT`,
`ANTFLY_KMS_TEST_TLS_KEY` and `ANTFLY_KMS_TEST_TLS_CA` together.

The strict checks cover the connection between Antfly and the TLS proxy.
The proxy forwards signed requests over loopback HTTP to a synthetic KMS.
Qualify the production endpoint, permissions and network path separately.

## Extension Runtime Qualification

The default extension tests check package lifecycle and routes. Set
`ANTFLY_WASMTIME_LIB` to enable real component invocation and host-call checks.
Use the full Wasmtime C API library (`libwasmtime.dylib` on macOS or
`libwasmtime.so` on Linux) at the version pinned by the
[CI setup](../../../.github/workflows/zig-tests.yml). The minimal C API build
omits required component symbols.

Build the [record-tools package](../fixtures/extensions/records/README.md) before
setting this variable. From the repository root:

```bash
rustup target add wasm32-wasip2
cargo build --locked --manifest-path zig/e2e/fixtures/extensions/records/Cargo.toml --release --target wasm32-wasip2
cd zig
ANTFLY_WASMTIME_LIB=/absolute/path/to/libwasmtime.dylib \
  ANTFLY_BIN=/absolute/path/to/antfly \
  uv run --project e2e/antfly pytest e2e/antfly/test_extensions.py -q
```

The artifact must exist at
`zig/e2e/fixtures/extensions/records/target/wasm32-wasip2/release/records_extension.wasm`.
A configured library with a missing artifact causes runtime invocation failures;
installing Wasmtime alone does not prepare the package.

## Artifact Full-Text Scale Qualification

`test_artifacts.py` includes an opt-in qualification that generates more than
one million artifact-backed full-text chunks. It verifies that child ranges
remain co-resident with their parents and that parents spanning a three-shard
table produce indexed chunks on every shard. Its deliberately skewed parent
distribution also drives one shard past the former 746k ceiling. The dedicated
`Zig Scale Tests` workflow runs this gate daily, through manual dispatch, or on
a pull request when the `ci:scale-tests` label is applied and a maintainer
approves its exact head commit with `/ci run <sha>`. It
runs separately from the required and full E2E shards.

Run it locally from `zig/` with:

```bash
ANTFLY_ARTIFACT_FULL_TEXT_SCALE=1 \
  uv run --project e2e/antfly pytest \
  e2e/antfly/test_artifacts.py::test_artifact_full_text_scale_exceeds_one_million_chunks_on_three_shards \
  -q
```

## Main Gaps

Compared with `../antfly/e2e`, the biggest missing areas are:

- linear merge
  - Go source: `linear_merge_test.go`
- auth and secrets
  - Go sources: `auth_test.go`, `secrets_test.go`
- broader graph-query depth beyond the current public matrix
  - Go source: `graph_test.go`
- retrieval generation / remote content / providers
  - Go sources: `retrieval_generation_test.go`, `remote_content_test.go`, `builtin_providers_test.go`
- replication and CDC
  - Go sources: `cdc_replication_test.go`, remaining CDC parts of `foreign_table_test.go`
  - Zig now has `test_cdc.py` covering snapshot import, logical-stream
    insert/update/delete, and restart/resume on the unified `standalone` path; the
    remaining gap is stricter exported-snapshot cutover semantics and broader
    CDC parity depth
- cluster-management behavior
  - Go sources: `online_shard_split_test.go`, `autoscaling_test.go`
- additional search/query coverage
  - Go sources: `sparse_test.go`, `retrieval_generation_test.go`

## Near-Term Priorities

1. Expand graph coverage with more Go graph matrix cases.
2. Expand broader stateful retrieval-generation depth beyond pipeline-only retrieval.
3. Broaden backup/restore coverage beyond the current local + remote matrix.
4. Decide whether provider/auth/secrets tests belong in this portable suite or a separate integration suite with external dependencies.

For standalone CLI qualification, `ANTFLY_CLI_BIN` can select a focused
`antfly-cli` artifact while `ANTFLY_BIN` selects the server. This allows a Debug
CLI to exercise an optimized inference server without rebuilding the model runtime.
