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
zig build runtime-artifact -Dstrip=true -Druntime-artifact-role=metadata
zig build runtime-artifact -Dstrip=true -Druntime-artifact-role=data
zig build runtime-artifact -Dstrip=true -Druntime-artifact-role=cli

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

Use `@_replication_backends(enroll_store_roots=True)` for a shared scenario
that requires signed storage proofs, such as schema validation. Registration
alone tells metadata which voters are running. Enrollment binds each
physical root and its signing key to the catalog incarnation. The fixture
enrolls the initial cohort before the test runs. When adding a new voter,
enroll its root before requesting a proof from it.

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
  test_tenant_failover.py -k 'streamed_snapshot or snapshot_and_log or operator_cluster_restore or rolling_upgrade'
```

The stream check transfers a snapshot and log to a fresh deployment. The
operator cases reopen an older image with the same node identities and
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
(cd zig && zig build antfly -Doptimize=ReleaseFast -Dstrip=true)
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
The runner atomically replaces the report at startup and after each teardown.
Only passing cases contribute observations. During the run, `matrix.passed`
stays false and `matrix.pytest_exit_code` is null. An interruption leaves
the last completed observations available for diagnosis. Only the final
report can pass the checks above.
Add new scenarios using pytest node IDs with `{engine}` in place of the
fixture's `raft` or `quepaxa` parameter. A passing inventory still needs the
separate fault, SQL semantics and durability suites.

For release qualification, set `ANTFLY_WASMTIME_LIB` to the Wasmtime shared
library and add `--include-recovery` to the same command. This also runs
[additional paired workflows](replication_recovery_matrix.txt) covering PDF region
recovery after a cold restart, replay after a terminal PDF failure, three-shard
chunk search, vector replacement, embedding indexes created before and after
chunking, grouped sources, foreign keys, row policies,
credential-filtered document projections after revocation and restart,
schema publication with a lost reply or coordinator crash, SQL extension
loading, SQL population and lock recovery, collation rename, security
labels, role grants and revocation, publication capture, schema evolution,
guarded document views, materialized views, catalog lifecycle, temporary
table isolation after an owner crash, catalog failover during TEMP close,
rolling restarts and tenant isolation. The changefeed cases check expiry
after losing the catalog worker and distinguish a delayed quota report
from confirmed storage pressure.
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
in the root `openapi.yaml`. It records successful HTTP requests through the
three-by-three fixture's data gateways and metadata endpoints during passing
tests. Only public contract paths qualify on either endpoint. From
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
