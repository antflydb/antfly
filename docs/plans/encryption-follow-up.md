# Encryption qualification after [PR #2300](https://github.com/antflydb/antfly/pull/2300)

[PR #2363](https://github.com/antflydb/antfly/pull/2363) follows the merge
of [#2341](https://github.com/antflydb/antfly/pull/2341) at `596ea96be6`.
That merge includes [#2361](https://github.com/antflydb/antfly/pull/2361),
which changed reader admission and foreign key preparation after the last
pre-merge package was built. The earlier admin merge of #2300 at
`28c6cb863b` included #2333 and still had checks pending.

## Current review guide

The [local release audit](../../zig/ENCRYPTION.md#recheck-an-existing-local-release-report)
requires one CLI, its component log, the enrollment driver and all fourteen
packaged drills. The final two drills run local database recovery and
physical volume replacement. Each starts fresh processes. The checks
below can diagnose a failure independently.
Passing subsets on different binaries cannot qualify a release.

| Review area | What to check |
| --- | --- |
| [Storage and proof paging](../../zig/ENCRYPTION.md#verify-statement-proof-paging) | Each backend keeps its own read frontier. A live 65-range request exercises a page boundary. The 4,096-range proof measurement uses metadata state machines. |
| [Migration](../../zig/ENCRYPTION.md#verify-a-cold-migration) | Keep the original backend through restart. Use v0.3.12 for released-writer runs. Verify the old Lite executable and the selected export separately. |
| [Replication](../../zig/ENCRYPTION.md#local-encrypted-replica-recovery) | Require original acknowledgements and fencing for standby. Distinguish a cold voter restart from a detached and remounted volume. |
| [Access and retention](../../zig/ENCRYPTION.md#local-recovery-and-authorization-checks) | Check that the original grant still covers empty, successful and rejected responses. Keep a key available until all readers and retained artifacts have released it. |
| [Local storage recovery](../../zig/ENCRYPTION.md#local-storage-recovery-drills) | Check Lite and rolling catalog and data recovery on loopback. Require six fresh encrypted mounts and independent evidence for physical replacement. |
| Deployment | Reserve kind for Colony operator reconciliation, PVCs, scheduling and failure handling. Hosted GCP recovery and deployed TLS need separate evidence. AWS stays offline. |

The [pre-merge package](#direct-visibility-and-retained-postings-after-2356)
passed [all 367 required engine checks](#final-component-results-before-2361)
and 16,309 architecture and recovery checks.
The [v0.3.12 upgrades](#receipt-checks-and-voter-recovery-after-2358)
and [signed backup rerun](#direct-visibility-and-retained-postings-after-2356)
used earlier binaries. Only a complete release report can establish that
one candidate passed the entire release contract.

## Current follow-up checks

Each result below identifies its scope and the build or inputs used.

### Stripped Debug package with the snapshot handoff fix

Both Macs verified CLI `7327bd352b23`, library `21c98396da1d` and
the four-stage log `eadf381070ba`. The manifest `9e4433e32d35`
covers 7,581 native files, including the
[checked mapping change](https://github.com/antflydb/antfly/commit/ed1cef5cf4).
The build ran on spiderbeetle with one Zig job, stripping enabled
and local inference disabled. The library matched the earlier build.

All 403 required outcomes passed. The log records 10,356 passes
including repeats, 12 skips, zero failures and zero leaks across
171 groups. This includes the retained-reader checks for all three
replication modes. Both 4,096-range state-machine runs reproduced the
page counts, wire sizes and checkpoint positions below. These results
cover the engine checks. The fourteen packaged drills run separately.

### First stripped Debug package after the capacity changes

Both Macs verified CLI `f30633e83de7`, library `21c98396da1d` and the
four-stage log `71d23b6d49b0`. The library is byte-identical to the one
used for the embedded binding checks below. The source manifest
`871af623c25d` covers 7,581 native inputs from [`fa03f1a699`](https://github.com/antflydb/antfly/commit/fa03f1a699).
The earlier [runner revision](https://github.com/antflydb/antfly/commit/1f2834afa1)
supplies 669 fixture files (`3771cc5e019f`) and eight v0.3.12 proof
inputs. Builds used one Zig job with stripping enabled and local
inference disabled.

The [component verifier](../../scripts/recovery/encryption_release.py)
accepted all 403 required results, including retained reads on Raft,
QuePaxa and hot standby. The log recorded 10,356 passes including
repeats, no failures and no leaks across 171 groups. Seven optional
OCR cases and five opt-in Lite throughput benchmarks skipped.

Each consensus backend activated 4,096 ranges using 64 pages and three
issuers. Each checkpointed at index 66 and reopened at 75. These are
metadata state-machine measurements. The live paging drill uses 65
ranges. There is no conversion between replication modes.

| Backend | PREPARE bytes | Largest framed page | ACTIVATE bytes | Partial checkpoint bytes |
| --- | ---: | ---: | ---: | ---: |
| Raft | 1,041,867 | 462,083 | 1,278,074 | 32,014,531 |
| QuePaxa | 1,792,801 | 462,083 | 1,278,074 | 37,908,579 |

### Earlier package checks before the snapshot handoff

The macOS runs used the CLI and library above. The Linux arm64 runs
used CLI `72aae98f2902` and library `d1117a9cf499` on native arm64
hardware in Docker Desktop. The [live writer tests](../../py/packages/embedded/tests/test_directory_writer_upgrade.py)
cover the encrypted graph upgrade and parent reader fencing when a
named document or relational table changes first.

| Workload | Result | Receipt or log SHA-256 prefix |
| --- | --- | --- |
| v0.3.12 live directory writer | All three cases passed on macOS arm64 and GNU Linux arm64. | `d956e403e259`, `49c24ec23e1c` |
| Frozen v0.3.12 stores | All 28 macOS cases passed, including export during interrupted key rotation. | `cc77a723294c` |
| Encrypted APFS archives | 14 export checks and six volume recovery checks passed. | `f6978ed7849c` |
| Derived access | All 30 passed on encrypted APFS, including 12 revocation receipts covering tool calls, search, graphs and generated results. | `93892ecd9599` |
| Better Auth | Native Linux arm64 passed four remote cases and all 109 upstream cases with their original deadlines. | `a5f420f69621` |
| Kubernetes helpers | All 609 passed with the CLI and library supplied, including the two packaged control checks. | `8d5298b35769` |

### Installed ReleaseFast packages on macOS arm64

The stripped ReleaseFast build used native manifest `871af623c25d`
before the read-only snapshot handoff, one Zig job and disabled local
inference. All 119 build steps completed. The CLI, library and LEANN
benchmark digests begin with `ddb375be3164`, `9f6ec3684e1d` and
`04e73de1c2c3`. The library declares macOS 15.0 as its minimum.
The installation host ran macOS 27.0.1. A run on macOS 15 is still
needed to establish behavior on the minimum OS.

Local packages used [source revision `1f2834afa1`](https://github.com/antflydb/antfly/commit/1f2834afa1ca340b624e6704dd66b1efbbfdaac7)
and the same library digest. The `0.4.0` label identifies these
unpublished test packages. The released database writer remains
v0.3.12. The tests overlap across bindings.

| Consumer | Observation | Log SHA-256 prefix |
| --- | --- | --- |
| Python | The [installed wheel](../../scripts/packaging/check_embedded_wheel.sh) (`a5bd6526d164`) passed all 115 cases. | `a782e8166ed2` |
| Node | The [offline install](../../scripts/packaging/check_embedded_npm.mjs) used binding `c8807b9544a2` and native package `6f3dd26f42e8`. Write, restore, rotation and read passed across processes. | `a8704f71e7d3` |
| Go | The native suite and [isolated module consumer](../../scripts/recovery/embedded_go.py) passed. The latter reported 17 results including subtests. | `afc4e189dd03` |
| Rust | The two native crates passed 41 tests. The manual SQL throughput benchmark stayed disabled. | `c01df3e68917` |
| Installed Rust crates | [Six consumer tests](../../scripts/packaging/check_embedded_cargo.py) passed, including rewrap, resumable rekey, revocation and v0.3.12 migration. | `1a9ae441e188` |

### Local recovery without Kubernetes

The [local cluster adapter](../../scripts/recovery/local_cluster.py)
runs the same database workloads on ordinary local storage or the
[encrypted disk fixture](../../zig/e2e/antfly/encrypted_volumes.py).
The release audit checks a separate fleet on fresh disks. Only the
physical replacement scenario needs mounts. Operator reconciliation,
pod scheduling and PVC rebinding belong in Colony.

Run the database drills directly on macOS and leave Linux compatibility
to native CI. The [CI plan check](../../scripts/test_local_transport.py)
collected the Lite, catalog and data tests with an empty executable
search path. It also checked that the fourth case skips before looking
for a CLI without explicit disk opt-in. All 22 plan, selection and
evidence checks passed (`3491319b110f`). This verifies scheduling
and prerequisites. It does not count as a Linux recovery result.

[The updated runner](https://github.com/antflydb/antfly/commit/2670b2419858f8216438576c2fb91bbe0a4cf5bb)
pins 672 inputs (`5aa170017a03`), including eight public proof fixtures
from v0.3.12. Both Macs reproduced this inventory. The packaged release
requires 151 cases in 14 ordered drills. A 12-drill report cannot
satisfy the current contract. For a resumable run, use the
[release component stage](../../zig/ENCRYPTION.md#resume-a-local-release-run)
and keep its exact CLI and component log together.

The stripped ReleaseFast CLI `ddb375be3164` passed both scopes on macOS
arm64 before the predecessor checks changed. The first ran with an empty executable
search path. The second used only the system tool directories for
encrypted APFS. Both runs used local credentials and loopback listeners.
Replay with the latest verifier checked 396 distinct identities,
including 102 predecessor envelopes.

| Scope | Result | Report SHA-256 prefix |
| --- | --- | --- |
| Ordinary storage | All three cases passed in 78.98 s. The catalog accepted its eighth write after restart. The data fleet reached 24 rows, including nine written during voter outages. | `2b6a520c0168` |
| Encrypted APFS | The replacement case passed in 128.41 s. All six voters reopened their restored disks. Three more writes brought the total to 27 rows. | `a3ecab3fff5d` |

On spiderbeetle the same CLI passed all four cases with the updated
runner. Ordinary recovery took 48.91 s (`780a58fd8a7c`).
Encrypted APFS replacement took 69.54 s (`5ee3d8b4664b`).
The second Mac reproduced the joint audit digest `c0a0f2c4833d`.
The two independent runs shared no identities across 792 checks,
including 438 envelope digests and 234 store IDs.

The runner checks for repeated store identities and envelopes before
each voter starts rewrapping and again before restart. The check runs
on resume too. A conflict on the last store leaves even the first file
unchanged. The packaged rotation, journal and release tests passed
981 cases (`056bf4304f99`). These include a synthetic build invocation
for each of the two release stages. ShellCheck passed and Bash
parsed all five release and local storage examples.

The [storage verifier](../../scripts/recovery/storage_qualification.py)
accepted both saved reports with an empty executable search path
(`ad2bff7bce92`). It runs the same case and cross-fleet checks as
the release audit. Both the storage and tenant verifiers pin the files,
check freshness and recheck all generations before returning a summary.
The earlier [offline suite](https://github.com/antflydb/antfly/commit/ace81790c0) passed
2,795 release, transport and upgrade tests (`5211b81c8485`).
The updated verifier checks predecessor and successor envelopes against
every voter and account store, including across both fleets. The order
of the two file arguments is immaterial. Volume replacement must start
after ordinary recovery finishes. All 64 focused checks passed
(`6b986958f201`), including overlapping and reversed drills.
The combined rotation, receipt, transport, release and upgrade run
passed 2,988 cases (`5cf5e7a1f384`). The real-control interruption
case requires the packaged CLI and library and skipped in that run.

The first volume run stopped when a live QuePaxa voter atomically
published its next application checkpoint during a read. The
[observer](../../scripts/recovery/quepaxa_journals.py) now allows
up to three reads of this one file. A retry requires a different
inode on the same device in the original directory. Stopped voters
keep their original pins. In-place changes, malformed checkpoints,
cancellation and repeated churn fail the check. The recovery suites
passed 689 tests (`b57da61983fe`). Three cases skipped without packaged
binaries and one packaged control was excluded. All four then passed
with packaged inputs in 7.76 s (`95947567db84`). The separate APFS
capacity check passed again with the updated disk helper
(`a4518020ae37`).

The two new scopes passed on macOS CLI `f30633e83de7` with the earlier
runner at [`9238872a6a`](https://github.com/antflydb/antfly/commit/9238872a6af2895584174b1fa1a58b69c4f9d92a) (`eebe4f9ba252`).
The updated validators replayed the saved JSON and reconciled 294
distinct identities, including voter roots, enrollments and rotation
checkpoints. The replay checks that the Lite rekey and restore fit
within the recorded run.

| Scope | Result | Report SHA-256 prefix |
| --- | --- | --- |
| `local-storage-recovery` | Three cases in 185.30 s on an ordinary filesystem. The catalog accepted an eighth write and the cold data fleet reached 24 rows across three shards. | `36648ea3e07f` |
| `local-volume-replacement` | One case in 344.47 s on encrypted APFS. Replaced all six voter volumes, authenticated six catalog and 42 data envelopes, checked six local accounts and reached 27 rows after three new writes. | `d3f1fa8e4d92` |

After the first run, the volume fixture began rechecking the six
restored inventories together before handing them to the voters.
All 71 disk fixture tests passed on macOS, including a real encrypted
remount (`5bca9b3716c9`). The new local collection and replay checks
passed 104 tests (`0d34150c73ac`), and the rolling read barrier and
replay diagnostics passed 24 (`3e07ac53dd42`). The complete offline
[recovery fixture job](../../.github/workflows/zig-tests.yml) passed
540 cases (`6222b9a1bb66`). It selects the APFS failure simulations
explicitly so the real remount stays in the volume run.

The executable predates the [read-only snapshot handoff](https://github.com/antflydb/antfly/commit/ed1cef5cf467b87e4b192afdf94f41194cd1a5eb).
A separate rolling enrollment failed on a fresh QuePaxa successor
during snapshot installation. On APFS, unmapping a shared read-only
region through a writable descriptor changed ctime and invalidated
the verified generation. The new handoff reopens and compares both
descriptors before mapping, then keeps the reader pinned through
replay. The Raft publication path uses the same check.

The v0.3.12 rolling Raft run with the earlier driver passed 28 of 32
cases. Four post-roll batches returned unknown outcomes. One managed
checkpoint test also observed a missing row with an unknown write
outcome. In a released native relational transfer one voter returned
HTTP 503 after cold restart. The revised fixtures check readiness
before the last restart's write and the subsequent batches. They keep
the configured gateway, track visibility through recovery, record
only the current voter's replay events and never resubmit an uncertain
batch. All four affected rolling cases passed a targeted rerun
in 330.99 s (`edd5142b725d`). The relational transfer also passed
after an APFS remount in 56.79 s (`207de9b6cc0a`). These subsets
used CLI `f30633e83de7` and the v0.3.12 writer. The full runs and
managed checkpoint checks still need the new build.

The [tenant restore fixture](../../zig/e2e/antfly/test_tenant_failover.py)
stopped at an unknown commit followed by a missing session while
seeding the large database. A session can be retired after a confirmed
precommit abort. A new transaction now requires an explicit retryable
abort for the original ID. Lost replies stay on that ID and a missing
session still fails the run. A subsequent run stopped on HTTP 409.
Neither run recorded the reason. The fixture now checks the structured
conflict kind, retry scope and delay before refreshing the group leader.
All 40 focused tests passed (`4e57397a7e50`). The next run reached
7,168 rows and then returned HTTP 503 followed by HTTP 404. The
[updated diagnostics](https://github.com/antflydb/antfly/commit/d2a80a065a)
record only the batch offset and a bounded set of error categories.
All 45 targeted tests passed (`b627073ddfa8`). A live rerun confirmed
two retryable participant aborts. At row 6,656 the coordinator could
not confirm its decision and the status endpoint returned 404. That
response supplied no evidence to repeat the write. This happened
during source creation, before export or restore.

The last direct-pod run on Linux arm64 restored the six voter volumes
and checked all 48 envelopes (`b1c3ce300cf7`). The disposable cluster
was removed. The historical kind results below refer to the
[archived fixtures](https://github.com/antflydb/antfly/tree/87e94cbc29c3d37da7959b454b13d1b5f02df142/scripts).
They did not exercise the Colony operator or production infrastructure.

### Capacity admission in encrypted embedded stores

[The release contract](../../scripts/recovery/encryption_qualification.py)
requires 403 named results. Two additions check the maintenance status
and the graph write decision when disk space runs low. All 403 names
occur once in the Zig tests. The [separate volume check](../../zig/ENCRYPTION.md#embedded-maintenance-under-disk-pressure)
holds back maintenance after writing 13,000 rows to each of a Lite file
and a directory. Both stores use their own encryption keys.

With library `87905d669b37`, both drain APIs reported
`ANTFLY_INTERNAL` at the reserve. Freeing space let the same handles
finish graph and full-text replay without skipped documents. Both cold
reads returned 13,000 rows with scores from 0 through 12,999 (log
`ec3c94b03c55`). The new runner rejected the incorrect status and
emitted no receipt (`5ffadd3489f4`).

The SDKs now release any diagnostics on failure and preserve the native
error. The focused tests passed in Go, Python, Rust and TypeScript
(nine cases, combined log digest `8917fac4ee75`).
The runner checks the pytest configuration through completion
for capacity, live and frozen upgrades and KMS. It also checks the E2E
port helper used during collection. All 323 selected runner checks
passed (`017596f50e35`). The three live v0.3.12 cases passed with the
earlier library and updated runner (`6e59cd0ee117`).

The [new native changes](https://github.com/antflydb/antfly/commit/fa03f1a699)
passed 629 focused tests, including the write-receipt checks, and
exported 180 public functions (log `6d5aa8e14261`). On macOS arm64,
stripped Debug library `21c98396da1d` passed the Python capacity drill on
both stores (receipt `a0479016fa22`). It returned `ANTFLY_STALLED` and
preserved the `CapacityUnavailable` reason.

Separate local Go, Rust and TypeScript drivers loaded the same library.
Each reported a stall through both drain APIs on Lite and directory
storage, then completed replay after free space rose from 887–895 MiB
to 1,995 MiB. TypeScript also checked the diagnostic for the affected
table. In all six runs the Python cold reader saw all 13,000 rows and
the correct score range (`986dc06cecf7`). These checks used the in-tree
bindings with local test drivers. They do not qualify published packages.

A shared [graph fixture](../../py/packages/embedded/tests/embedded_graph_fixture.py)
keeps the SDK and server suites from importing different files named
`test_cypher_performance.py` under the same module name. Both collection
orders selected the same 14 cases and loaded the SDK fixture
(`2deeb3cb706c`).

The same library passed all 27 cases that failed or stopped in setup
on the earlier run (593 seconds, log `2c0cc4ba75d9`). The rerun used an
encrypted APFS image and left the host disk reserve in place. The live
macOS arm64 v0.3.12 writer `f08d60b9c5b6` also passed all three directory
upgrade cases (receipt `d956e403e259`). That receipt covers the SDK
source `9f91b1b72213` and driver `af2eef93bb67`, including pytest
configuration.

The 21-module Python run on an 8 GiB encrypted APFS image passed
1,656 cases in 2,133 seconds with no failures (JUnit `a5ad4fab9f44`,
log `88d120054108`). Two graph tests require a pre-PR reader built from
`e8666a5b75` and skipped. The only released writer used here is v0.3.12.
The 27 focused cases above are a subset of this run.

### Embedded binding checks on encrypted APFS

The source bindings below used stripped Debug library `21c98396da1d`
with local inference disabled. Go, Rust and TypeScript each checked the
[v0.3.12 field export](../../go/pkg/embedded/testdata/field-v0.3.12.afb)
with SHA-256 prefix `60b03b18c4df`. Its bytes matched the Python fixture.

| Binding | Result | Log or report SHA-256 prefix |
| --- | --- | --- |
| Go | 56 tests plus 22 subtests passed, including released field migration. | `7026b9aa6de8` |
| Rust | 41 passed, including protected replay. Cargo ignored the manual SQL connection throughput benchmark. | `3b5566f942bf` |
| TypeScript | All 276 passed in 13 files, including 32 npm discovery checks and 135 SQL cases. | `28cf7ccbe67e` |

The initial TypeScript invocation could not execute the package manager
from its installation directory. The rerun used Volta to select Node
24.16.0 and pnpm 11.10.0 in the package directory. No tests were removed.

### Grouped Cypher memory

The [grouped scan regression](../../py/packages/embedded/tests/test_cypher_performance.py)
uses 13,000 rows and the default 64 MiB statement budget. The full
comparison retains about 11,000 groups. Most contain one distinct value.
[The common membership set](../../zig/lib/cypher/value_work.zig) now
keeps that first value inline and builds a hash index on the second
distinct value. A saved window copies the inline slot before the
aggregate can move.

Three runs on encrypted APFS exercised Lite and directory storage in
both sort directions. Both libraries used stripped Debug. The table
shows query-reported memory for completed scans. These numbers exclude
process overhead and do not measure production throughput.

| Library | Full scans passed | Median full scan | Largest completed full scan | Ordered scan |
| --- | ---: | ---: | ---: | ---: |
| `87905d669b37` | 11/12 | 50.87 MiB | 56.01 MiB | 12/12 at 1.56 MiB |
| `21c98396da1d` | 12/12 | 40.50 MiB | 43.66 MiB | 12/12 at 1.56 MiB |

One earlier Lite scan hit `CypherMemoryBudgetExceeded` (`b8dfaad75775`).
The newer scans read the same 13,000 anchors for the full comparison
and 1,030 for the ordered plan (`ccedc898de80`, `b810b875e3ea`,
`cc9850945b56`). The ordered plan's median increased by 5,148 bytes.
The build passed all 590 Cypher tests, including collision handling,
numeric equality, independent consumer ordinals and the saved snapshot.

### Coordinator checks after #2343

[The merge](https://github.com/antflydb/antfly/commit/a2afa73135) preserves
the runtime owner split from [#2343](https://github.com/antflydb/antfly/pull/2343).
The distributed bootstrap and full HTTP implementation share the catalog
worker stack setting. The authorization checks follow the server contract
and the query adapter through to grant validation, retry and delivery.

At `6f5b33ea0f`, the gate required 401 named outcomes. It retained the
378 earlier checks and added four backup, twelve restore and seven query
transitions in their own build targets. The gate compares the lists with
the Zig declarations and requires each named result in the candidate log.
A build from before the merge started against the old contract. It was
stopped when the new sources became available.

Both hosts selected 363 packaged cases (`332d90663050`) and verified
the 668-file fixture set (`37bf19ecb305`) for that build. The transport and release
runners passed 2,701 Python tests (`5c4e234846a1`). The updated backup
check follows the cancellation owner through the adapter to immutable
publication and lease cleanup. The storage, receipt and scratch check
suites passed 428 tests and 1,225 subtests (`3e000e4eec42`).

The stripped Debug CLI `d4680c37a2ae` and library `8d003f99a820` matched
the 7,581-file input manifest `722f2f66a5c4`. The four stages passed
10,354 tests including repeats with no failures or leaks (log
`6aa8e3ef0760`). Seven optional OCR replays and five opt-in Lite throughput
benchmarks skipped. All 401 checks passed, including retained reads on
Raft, QuePaxa and hot standby. The current 403-check gate rejected this
log for exactly the two missing capacity checks.

The [activation checks](../../zig/ENCRYPTION.md#verify-statement-proof-paging)
used 4,096 ranges on each consensus backend. Each used 64 pages. The
largest page on the wire was 462,083 bytes and final activation used
1,278,074 bytes. Raft and QuePaxa reopened at index 75 after checkpoint
66. This is component evidence. The packaged drills require their own
matching CLI and component log.

### Live released-library checks

[The writer check](https://github.com/antflydb/antfly/commit/8189092a1e)
runs separately from the frozen archive check. On macOS arm64 the
[three live upgrades](../../zig/ENCRYPTION.md#released-embedded-plaintext-upgrades)
passed with v0.3.12 `f08d60b9c5b6` and candidate `87905d669b37`
(receipt `95e599d46051`). The same candidate passed all 216 cases in the
SQL, SQL catalog search and Cypher modules (log `63e734e4d028`). These
overlap the focused tests below.

The [native Linux upgrade job](../../.github/workflows/qualify-release-archives.yml)
uses the same candidate archives as release qualification. It selects
the runner from the archive architecture and checks Python's loader
before running all three writer cases. The workflow revision selects
the Python version. Each native job installs its interpreter before
checking out the candidate and disables shared caching. Both workflows
passed `actionlint` locally. Release, dependency and shard checks passed
93 tests and 55 subtests (`48354f62e1ba`), including all 20
[pairing and evidence tests](../../scripts/test_local_embedded_upgrade.py).
The opt-in real compiler cache test skipped. All four local copies of
the released Linux archives and their libraries matched the pinned
digests. Execution against the four current libraries awaits native CI.

The earlier four Linux v0.3.12 libraries matched their published archives.
The GNU libraries ran with Debian 12 and the musl libraries with Alpine.
Each writer opened a temporary directory, advanced it to idle and
closed it using the released C ABI. ARM64 ran natively on Docker Desktop.
x86-64 ran under emulation. The released writer logged unavailable
background schedulers in the manually driven profile. These writer-only
checks establish loader compatibility. Each platform needs its own
candidate receipt to qualify conversion.

The transport runner passed 2,240 tests (`547aa385b0d9`), including
rejection of replaced inputs and partial inventories. The scratch,
retained receipt and storage I/O checks passed 428 tests and 1,214
subtests (`122353fbc62b`). Both hosts selected the same 363 packaged
cases (`332d90663050`) with the new 668-file fixture digest
`829aece01cca` and eight released inputs. The live writer cases have
their own receipt and do not count towards the twelve packaged drills.

### Hosted SQL and graph statements

The [directory converter](https://github.com/antflydb/antfly/commit/bc6eaa32fb)
checks schema frames and SQL constraint bindings before changing the
reader floor. Library `fa36a344bdf2` passed seven of the first eight
upgrade checks. The first constrained insert in an empty hosted directory
returned SQLSTATE `0A000`. A fresh directory reproduced the failure.
A directory without a constraint and the equivalent Lite databases
accepted the writes. Driving maintenance did not change the result
(logs `31a8938d0c7f` and `eda988b4bef0`).

The hosted profile leaves maintenance to the caller. The SQL coordinator
asked the background runtime for a clock and a transaction ID before
preparing the primary key update. A graph statement used the same
unavailable runtime to set its deadline. Both paths now use
[the statement I/O helper](../../zig/pkg/antfly-embedded/src/capi/handles.zig).
A manual directory supplies synchronous I/O to the calling statement
without enabling worker scheduling or parallel query execution.

[The next library](https://github.com/antflydb/antfly/commit/1889f5aa1b)
passed 40 insert attempts across five table definitions and the two
storage types, before and after a cold reopen (`05301d6343ba`).
The remaining graph failure came from generating a new edge identity.
[The graph writer](https://github.com/antflydb/antfly/commit/83742a9db5)
now uses the same helper for secure identities and transaction IDs.

Library `87905d669b37` matched the 7,562-file native manifest
`8a46bc7b408e`. The focused build passed 80 steps and 31 tests
(`d9bc644237db`), including interrupted counter conversion and rejection
of a missing, invalid, truncated or mismatched schema before publication.
The embedded SDK passed 13 focused cases (`053608b0b558`).

| Cases | What they verified |
| --- | --- |
| 3 live v0.3.12 writers | A multi-page graph and two named-only directories advanced the root reader floor. The released writer could not reopen them. The graph survived encrypted restore and subsequent mutation. |
| 5 frozen v0.3.12 checks | Document and SQL writes advanced prior counters. The encrypted recovery succeeded and four inconsistent archive images were rejected. |
| 3 directory transaction cases | Native commit and hosted plaintext and encrypted owners preserved cross-table changes. Hosted owners enforced primary and foreign keys across restart. |
| 2 graph receipt cases | Hosted Lite and an encrypted directory verified explicit and generated transaction IDs, duplicate submission and cold receipt lookup. |

These are local embedded profiles. They exercise no cloud resources.

### Paged statements and passage authorization

[The stripped Debug build at `0958dd8226`](https://github.com/antflydb/antfly/commit/0958dd8226)
matched all 7,562 native inputs in manifest `6a8000deac6a`. The CLI hash
begins with `e5c407214efa` and the library hash with `780acd1600d6`.
All four stages passed. Log `5e8522c9da36` recorded 10,301 passes
including repeats, zero failures and zero leaks. The 12 optional skips
were five Lite throughput cases and seven OCR replays. The log matched
all 377 required results for that revision. The 378-result gate rejected
it because it predates directory admission.

The reader checks passed for Raft, QuePaxa and hot standby. Each consensus
backend recovered a partial checkpoint and activated 4,096 ranges across
64 pages with three issuers. The 4 MiB command limit applies to the first
three sizes below. Each recovery snapshot includes many pages.

| Backend | Prepare bytes | Largest page bytes on the wire | Activation bytes | Partial snapshot bytes |
| --- | ---: | ---: | ---: | ---: |
| Raft | 1,041,867 | 462,083 | 1,278,074 | 32,014,531 |
| QuePaxa | 1,792,801 | 462,083 | 1,278,074 | 37,908,579 |

The same CLI passed [three local passage cases](../../zig/e2e/antfly/test_context_sources_auth.py).
Revocation hid a published task and stopped an in-flight answer before
its citations could be delivered. The caller could submit fresh requests
after regrant, including the ordinary MCP task that previously timed out.
Raft (`426315a953ef`) and QuePaxa (`a71bdffc3cf9`) authenticated and
scanned the derived storage. The third case (`882e08d37911`) used an
encrypted APFS volume. Each report covers one selected case.

### Saved archive workload checks

[The archive reviewer](https://github.com/antflydb/antfly/commit/121fea3958)
can require the expected workload independently of the measured archive
and both report digests. On the recorded 96-row probe, the reviewer
accepted the original fixture digest and rejected all four alternatives
for large, indexed, mixed and search workloads. The prepare and restore
report digests begin with `50c4ccbf0ba4` and `fecad24e3711`. This tests
the review procedure. It does not measure a new restore.

The two archive test modules passed 348 cases on Python 3.12 and 3.14.
They also check the boundary between the last native publication sample
and the peak immediately after import, before closing the database.
A one-byte excess fails even if the process stays under its limit
through close.

### Released directory writer admission

The v0.3.12 macOS arm64 library `f08d60b9c5b6` wrote a graph while a
second owner attempted to open the same directory. The second open
correctly returned `GenerationTransitionActive`. After the writer closed,
library `780acd1600d6` could back up the directory until it replaced the
graph index. Backup then rejected mixed revision records (log
`6d624d77c337`). The same library returned SQLSTATE `40001` on inserts
and updates against the frozen released directory in both the native
and hosted profiles (log `9eace9df394c`).

[Writer admission](https://github.com/antflydb/antfly/commit/340cc42445)
now precedes both replay and index maintenance. It checks the released
constraint catalog, moves document counters in pages and persists the
minimum reader version in the same transaction as the first page.
The [frozen upgrade test](../../py/packages/embedded/tests/test_released_plaintext_upgrade.py)
exercises updates and recovery. The optional
[live directory tests](../../zig/ENCRYPTION.md#released-embedded-plaintext-upgrades)
use the published v0.3.12 binary to check writer exclusion for a multi-page
graph upgrade, a named document table and an empty relational table.
[Recovery after the last page](https://github.com/antflydb/antfly/commit/5bd36e55cc)
holds the checkpoint through schema publication and raises the root's
minimum reader version before a child commits. The separate pre-replacement reader fixture exercises an
older catalog decoder.

The pre-#2343 contract required 378 named results. Its new
`source-value-identity-test` case checks interrupted conversion,
reopening and rejection of mixed histories. Both hosts selected the
same 363 packaged cases (`332d90663050`) with 668 pinned fixtures
(`6adfa0b46aa1`) and eight released inputs. The merge of
[#2367](https://github.com/antflydb/antfly/pull/2367) at
`26922ef546` preserved that fixture digest. The focused [hosted statement checks](#hosted-sql-and-graph-statements)
cover live conversion. The full release requires a single candidate log
and its packaged drills.

### Embedded package controls

The stripped Debug library `780acd1600d6` passed 115 installed Python
wheel cases (`a83062d8810e`), the installed Node binding check
(`44783ea1441e`), 17 Go results including subtests (`f74950d26b59`)
and 40 Rust tests (`54c631b8610d`). Rust's manual scaling example stayed
disabled. The packaged crates passed six protected recovery tests,
including migration from v0.3.12 (`f0486908b3f0`). These runs used local
packages on macOS arm64. The Debug library targets the build host.
It cannot establish compatibility with the macOS 15 wheel target.

### Passage authorization after #2105

[The merge of #2105](https://github.com/antflydb/antfly/commit/6a039643c8)
brought a new generation path for retrieved passages. The merged engine
error table matched the generator, including the two standby recovery
errors. [The authorization change](https://github.com/antflydb/antfly/commit/86bd5557de)
connects foreground requests, background jobs and A2A calls to the same
queue, source grant and delivery record.

The stripped Debug generation and retrieval run, log `dd63faada0b7`,
recorded 18 and 33 passes with no skips, failures or leaks. The counts
overlap. It matched all five new release checks, including a linked test
target for three runner configurations, provider cancellation, selected
field and span verification, research evidence, and revocation between
the answer and its citations. The linked target does not exercise a
deployed inference service. The build checked 7,562 source files against
manifest `81bd6eded6cf`, with local inference disabled.

The release contract then required 374 named engine results. At
[`35f934a4ca`](https://github.com/antflydb/antfly/commit/35f934a4ca)
both hosts matched 668 fixture files, eight v0.3.12 inputs and 360 case
IDs. Fixture digest `fd2baad1672e` replaces `b0f1c0391d71`. The SDK
package drill separately requires all six clients on each of Raft and
QuePaxa. Its 28 offline tests passed.

The next three [live revocation scenarios](../../zig/e2e/antfly/test_context_sources_auth.py)
check what a loopback passage provider receives and what the original
caller can still see after a regrant. At [`8b7fee123f`](https://github.com/antflydb/antfly/commit/8b7fee123f)
both hosts selected 363 identical cases, digest `332d90663050`, from
668 source files and eight released inputs. That set used fixture digest
`920a9babd677`. The 151 focused inventory and evidence
tests passed. Collection alone does not establish live coverage.

### Ordinary and passage jobs

A loopback provider received requests with an explicit URL. With only the
server URL configured, an ordinary MCP task failed before the provider
received a request. [Shared delivery](https://github.com/antflydb/antfly/commit/c2a9167e99)
now passes the node endpoint and credential together. Background calls use
the same deadline and shutdown signal for both generation paths. Personal
and linked connections retain their existing selection rules.

The previous release contract required 377 named results. Those included
delivery through the node endpoint, isolation of explicitly configured
endpoints and cancellation during a delayed response. The three backend
cases now exercise completed and in-flight task revocation, a fresh
passage request and an ordinary request after regrant. With
[`8d95dcc52f`](https://github.com/antflydb/antfly/commit/8d95dcc52f) the two
hosts agreed on 668 fixtures (`d024b42f4664`), eight v0.3.12 inputs and the
same 363 IDs. The 135 focused architecture and release tests passed.

### Background generation control and release gate

The stripped Debug control build at [`86bd5557de`](https://github.com/antflydb/antfly/commit/86bd5557de)
matched 7,562 inputs (`81bd6eded6cf`). The CLI and library digests start
with `8a4a3f46d303` and `780acd1600d6`. Log `b769daaadc4a` recorded
10,301 passes including repeats, 12 optional skips, zero failures and
zero leaks. All three reader checks passed. Raft and QuePaxa each
activated 4,096 ranges using 64 pages. The largest wire page on each
backend was 462,083 bytes.

That log passed its original 374 checks. The 377-result gate rejected it
because the two new background results were absent. On encrypted Raft
the control CLI passed the passage task assertions and timed out on the
ordinary generation task. Log `0c83ef102e8d` records the failure.

The [updated tests](https://github.com/antflydb/antfly/commit/0958dd8226)
passed all 18 stripped Debug agent generation cases (`52cbfcd84140`).
They include node routing for jobs and A2A, explicit endpoint credential
isolation and cancellation before a delayed response. The fixture digest for that run
was `6f2ecd437f8e`. Both hosts selected the same 363 IDs
(`332d90663050`). The focused 135 architecture and release cases and
211 separate tooling and fixture checks passed.

### Local transport retries on pre-#2105 builds

The combined run on CLI `ba506484c0a4` stopped after 86 of 92 server
cases passed. It produced no combined receipt. These retries used that
same CLI and library `1742b31defb7`.

| Scope | Result |
| --- | --- |
| QuePaxa pgwire disconnect | The retry observed a fresh checkpoint approval on the TLS listener through a leader change. Encrypted APFS receipt `be79e0288f77` passed. |
| Lake cache | A diagnostic retry recorded 97 entries dropped for capacity. After freeing space, Raft HTTPS KMS passed (`6966487341fc`), as did three local keyring cases (`8ac1a5aa8671`) and both upgrades (`e007bcc842b9`). The preflight now checks space before provisioning. The cache threshold is unchanged. |
| Embedded KMS | All 19 cases passed separately (`c11e679117e1`). The full verifier rejected a four-case subset. The updated transport harness passed 2,223 tests (`213f5023e642`). |

On the later pre-#2105 CLI `a78022f51d89`, both v0.3.12 standby upgrades
passed on encrypted APFS with independent remounts (`2057f6756b64`).
The offline architecture run passed 16,526 tests (`5b390e468094`).
These results predate the new task and transport checks.

### Paired backup recovery measurements

Two 24-document APFS drills with stripped Debug CLI `a78022f51d89`
checked AFE and AFB on each backend. Each restore completed 72 replica
reads and verified 42 protected stores after restart, including nine
journals. QuePaxa exercised one owner refusal per archive. The replay
checker matched the staged manifest within each pair. All four cold
intervals contained at least four observations with six live servers.

| Backend | Report SHA-256 prefix | Offline replay SHA-256 prefix |
| --- | --- | --- |
| Raft | `057ad5daf925` | `1f098bb88b27` |
| QuePaxa | `6b88656f59b5` | `e57d9ab6c9ee` |

The [benchmark and reviewer](../../zig/BACKUPS.md) passed 178 checks on
each of Python 3.12.11 and 3.14.11. The live runs preceded the additional
producer check for the same manifest across trials. The final reviewer
accepted both reports. Use stripped ReleaseFast runs for performance
comparisons. A 250 ms RSS sampler can miss shorter peaks.

### SQL regressions before #2105

The stripped Debug CLI `a78022f51d89` and library `10ef6a3863be` matched
the 7,344 native inputs at [`ce5b727dec`](https://github.com/antflydb/antfly/commit/ce5b727dec).
Component log `e8ca856d8b91` recorded 986 passes across the focused
suites. All seven selected proof and activation checks passed. The
embedded SQL file passed 56 tests. Ten focused checks and 66 further
SQL and graph cases passed, including integer averages, materialized
projections and compressed graph reductions. The counts overlap.
Logs `8f55495d1ebb`, `927d59d2b091` and `87417d7c3696` used the same
library. These results address the original regressions independently
of the post-merge build.

### Post-merge checks on macOS arm64

The stripped Debug CLI `ba506484c0a4` and embedded library
`1742b31defb7` used the native sources at [`dc7c60d63c`](https://github.com/antflydb/antfly/commit/dc7c60d63c).
They predate the integer average, CTE replay and public handler stack changes.

The four serial build stages passed 1,880, 45, 43 and 66 steps. The
166 test summaries in component log `5ceb4707f2f4` recorded 10,280
passes, 12 skips, zero failures and zero leaks. These counts include
repeated cases. Five Lite benchmarks and seven OCR fixtures skipped.
The verifier matched all 369 required outcomes to this CLI. Those
include all three reader ownership cases and both #2361 checks.

Raft and QuePaxa each activated 4,096 ranges with 64 proof pages
from three issuers and reopened past checkpoint 66 at index 75.
The largest wire page was 462,083 bytes on each backend. Final
activation took 1,278,074 bytes on the wire. The partial snapshots
occupied 32,014,531 bytes for Raft and 37,908,579 bytes for QuePaxa.
This measures bounded messages in the metadata state machines.
It does not measure a 4,096-range network deployment.

| Run | Evidence |
| --- | --- |
| Shared architecture and recovery suite | 16,457 passed across 140 modules in 1,288.79 s, log `249e411144d4`. This run preceded the expanded helper inventory. |
| Encrypted secondary indexes | 32 passed on APFS in 1,480.49 s. Report `be0b897e8942` covers Raft and QuePaxa splits, merges, three- and five-voter cold recovery and six vector profiles per backend, including LEANN. |
| Managed SQL | Three cases passed in 1,186.40 s, report `4c82d153b01f`. They cover the wide grouped query, prepared set operations, separate source revocations and failover. The release verifier accepted these and the two voter receipts for the same CLI. |
| PostgreSQL compatibility | All 16 pgcrypto comparisons passed on encrypted APFS in 246.11 s with PostgreSQL 18.7, log `0f657eb13d17`. These tests cover the documented functions. |
| Symmetric pgcrypto options | A separate rerun passed in 53.44 s, report `03648b665ab5`. It exchanged empty binary values and wrapped sessions using the AES alias in both directions and checked salt generation at 1,000,000 rounds. |
| Loopback ingress | Four Go client cases and one clustered relay case passed separately, reports `0a4735b825d5` and `8615e996e7d4`. |

The [Python 3.14 worker failures](https://github.com/antflydb/antfly/actions/runs/53182109830/job/164726030951)
had two causes. The mock producer now flushes its buffered output before
the parent checks the descriptor size. The oversized-receipt test uses
a system writer inside the isolated environment and checks for the exact
budget rejection before decoding. No extra library search paths reach
the worker. All 217 detached, voter recovery and standby tests passed
on isolated Ubuntu with Python 3.14.11 (`4b4378731536`), on macOS with
Python 3.14.11 (`936ca7e92f4c`) and on macOS with Python 3.12.11
(`d9c6c6a6db7c`).

The release inventory includes the nested QuePaxa catalog fixture.
The release ladder records the fixture digest before dispatch, saves
the enrollment driver with the report and checks its digest against
both receipt entries before recording the report digest. The release
tests, catalog inventory and CI policy checks passed 610 cases,
log `346397e9acec`.

Direct upgrade fixtures now recheck the resolved paths, generations
and hashes of both binaries after a case. All 11 focused tests passed,
including a changed candidate symlink and a byte-identical replacement
writer. The only released writer for current runs is v0.3.12. Released
Raft transfers stay on Raft throughout.

### Signed native backup verification on Ubuntu

[The merged Linux job](https://github.com/antflydb/antfly/actions/runs/53182109830/job/164726030939)
stopped before a restore. On x86_64 Ubuntu 24.04 the CLI tried to load
Nix's OpenSSL 3.5.8. Its library search path also selected Nix's `libdl`
and `libpthread`. Those libraries required `GLIBC_ABI_DT_X86_64_PLT`,
which the runner's glibc 2.39 did not provide. A working signer
executable alone could not demonstrate that the verifier would load.

An isolated local replay used the [merged CLI](https://github.com/antflydb/antfly/actions/runs/53182109830)
`9df7ebea5f14` and the matching library `3697a64d69ab`. With the Nix
runtime mounted, the CLI returned `BackupAttestationProviderUnavailable`.
The [updated workflow](../../.github/workflows/zig-tests.yml) removes
the library search path on a private copy only. This leaves the original
Nix signer and Antfly executable unchanged. The CLI loaded the copy
`01cea3c06228` and verified the same sealed manifest under the original
public policy as the Mac CLI. Both produced receipt `431429b8b0bd`.
The replay log was `a62af31ffb8b`. All 28 workflow checks and Actionlint
passed. This comparison covers the offline manifest verifier.

The isolated Ubuntu rerun found another gap. Both cold restores reached
the simulated provider check, where the bundle lacked the imported
`test_verify_gcs_native_copies.py`. The [fixture inventory](../../scripts/recovery/encryption_release.py)
now requires all five script test helpers reachable from the drills.
The offline tests check their imports and reject omissions and changed
bytes. The run used the 667 files at [`bda8127fac`](https://github.com/antflydb/antfly/commit/bda8127fac),
digest `d17e78ea7245`. All six signed native cases passed on the
merged x86_64 Linux CLI in the network-isolated Ubuntu 24.04 container
in 944.68 s. Report `340a669509bf` matched the expected cases and
tool fingerprints. The container used loopback clusters and a simulated
GCS audit. No hosted backup or cloud identity participated.

### Installed clients and remote auth

After merging #2105, the TypeScript SDK, embedded binding and Better Auth
adapter built with Node 24.16.0 and pnpm 11.10.0. Adapter type checking
passed. The Mac checks used the pre-merge CLI `a78022f51d89` and embedded
library `10ef6a3863be`. The current TypeScript source used the locked
Better Auth 1.7.14 dependency. These checks exercise SDK behavior with the
specified binaries. They do not constitute a new database upgrade run.

| Selection | Result | Log digest prefix |
| --- | --- | --- |
| SDK SQL | 126 passed | `666e1639504f` |
| Adapter, enterprise and workers | 264 passed | `184e87e9c727` |
| Embedded integration including upstream | 119 passed | `f402275a8ccc` |
| Remote adapter including upstream | 113 passed | `fcc1cb1afb6d` |
| Native OAuth, SCIM and revocation | 1 passed | `791e1eff008d` |
| Installed SDK, adapter, embedded binding and darwin-arm64 package | Consumer smoke test passed | `eda8f70246c1` |

Both integration suites include the upstream adapter cases. The installed
consumer loaded the packaged library without an environment override.
It used the public npm registry with dependency installation scripts
disabled. No published Antfly package was modified.

### Linux SQL session registration

The [Better Auth remote job](https://github.com/antflydb/antfly/actions/runs/53182109830/job/164726031305)
lost its server during concurrent SQL registration. One connection
open reproduced the abort. Both Linux x86_64 Debug builds below used
the same target and stripped configuration with local inference disabled.
Of the 7,344 checked inputs, only the public server configuration and
its two listener integrations changed.

| CLI | Observation |
| --- | --- |
| `322df0c240bf` at [790170245f](https://github.com/antflydb/antfly/commit/790170245f) | The first connection open aborted on a 16 MiB worker in QEMU. Log `1e5bc7392919`. |
| `cf11476742b5` at [b1c11520f9](https://github.com/antflydb/antfly/commit/b1c11520f9) | The first open, read and close passed. Three rounds of 24 concurrent registrations retained all connection IDs until readback and close. Both QEMU and a separate Ubuntu container reported a clean server exit. Logs `3417cdda3e20` and `1bdabd93afe7`. |

The public listener now uses the catalog worker stack budget for
registration. The standalone restart and configuration check passed
in component log `d09c83d00100`. The four
[remote Vitest cases](../../ts/packages/better-auth/test/remote.test.ts)
passed on the second CLI in an offline Linux container with Node 24.16.0
in 52.04 s, log `7d9cc5bbf3a6`.

A separate emulated x86_64 Linux run of the upstream adapter suite
passed 94 of 109 cases, log `fb615a939d3f`. Six exceeded the upstream
30-second limit. Nine reported that authentication storage was
unavailable. The native Mac run passed these cases with their original
deadlines. The [native arm64 Linux package](#earlier-package-checks-before-the-snapshot-handoff)
also passed the entire suite. The emulated x86-64 failures remain
unexplained.

The same Linux build produced eight runtime and storage archives,
manifest `65bb3ec8409f`. Both GNU readelf (`39f3885d4584`) and LLVM
readelf (`a43fe0c6a967`) passed the ownership checks using llvm-nm for
defined symbols. The tools render some long private names differently.
The archive hashes, defined endpoints and all ownership decisions agreed.

### Voter replacement and grant withdrawal

On macOS arm64 the stripped Debug CLI `ba506484c0a4` passed both
[rejoin grant cases](../../zig/e2e/antfly/voter_read_grants.py)
in 92.76 s on separate encrypted APFS volumes (report `c4863c84c9d4`).
Both backends returned separate document and relational groups.
The release verifier checked the backend, table, storage mode and
content digests in each receipt. Neither case claimed a physical remount.

The [release and transport tests](../../scripts/test_encryption_release.py)
passed all 2,631 cases (log `7d3a1f391687`). Replaying a receipt from
another storage mode, omitting one grant check or claiming an
unobserved remount prevents acceptance. The [standby inventory tests](../../zig/e2e/antfly/test_migration_index_probes.py)
now substitute the generation, topology, encrypted digest, logical
digest and artifact type independently in each recovered copy.
All 566 migration probe tests passed (log `15338d6b74c6`).

The [earlier 79 of 86 result](#quepaxa-recovery-and-the-latest-main-merge)
was followed by a full rerun on CLI `b5d192b94ec1`. All 86 replica
recovery cases passed together in 7,698.19 s with eight APFS remounts
(report `e9f1340caf4d`). This covers the seven previous failures.
That CLI predates #2361.

### Logical checkpoint verification and retained copies

The [standby verifier](https://github.com/antflydb/antfly/commit/dc7c60d63c)
hashes the logical policy header and ordered rows while it authenticates
the encrypted seed. The [retirement plan](../operations/encryption-lifecycle.md)
binds that digest to an independently verified checkpoint and archive.
The encrypted file has its own digest. The controller checks capture and
activation copies independently even when both use the same verifier.
The credential seed contributes its encrypted digest, generation and
topology without publishing a plaintext credential digest.

One test in the first inventory run caught a collector that accepted the
file digest in the logical field. It attached the inventory pin after
classification. Checking the pin during classification fixed that case.
All 33 focused standby checks passed (log `ff13667106c6`) and all 192
recovery and retirement controller tests passed (log `1eed7890357b`).
The latter include mismatched logical rows after materialization, a
missing installation, and a changed generation at approval and status.
The combined run then passed all 4,677 inventory, retirement, standby
and kind tests in 173.34 s (log `d8445914a37c`). These were offline
checks. The original controller and verifier tests are part of that set.

Two-source managed SQL now checks prepared `UNION ALL`, `INTERSECT`,
`EXCEPT` and `EXCEPT ALL` during separate grant withdrawals. The [focused
contract run](../../scripts/test_local_transport.py) passed 137 tests
(log `763b6ca298d8`). The kind suite requires a common node roster as
well as the system namespace UID. The managed SQL results above cover
the live grant checks. They do not establish kind recovery.

At `951fdc0ead` the build host matched 662 fixture files and eight
public v0.3.12 inputs to the reviewed bundle `d5354be5da0d`. The portable
fixture digest was `9f2225fb5ebd`. Test collection matched all 360 case
IDs in the selected scopes. This is a collection check.

### Final component results before #2361

CLI `b5d192b94ec1` on macOS arm64 completed all four stripped Debug
invocations (1,880, 45, 43 and 66 steps). Across the 166 executable
summaries there were 10,272 passes, 12 skips and no failures or leaks.
These totals include repeated tests. The skips were five opt-in Lite
benchmarks and seven OCR replay cases. The verifier found all 367
required outcomes from that revision in the CLI-bound log
`c545fd6d0a35`. This build predates the two additional admission tests.

Both Raft and QuePaxa exercised 4,096 ranges, three issuers and 64 pages.
The largest wire page was 462,083 bytes and the final activation was
1,278,074 bytes on both backends. Partial snapshots used 32,014,531 bytes
for Raft and 37,908,579 bytes for QuePaxa. Both recovered from index 66
and reached 75 after reopening. The measurements cover metadata state
machines. Live statement checks use 65 ranges.

### Reader admission after #2341

[The updated contract](https://github.com/antflydb/antfly/commit/b1decef79e)
requires 369 distinct engine results. The breakdown is three retained
reader tests, two proof measurements, 226 storage and recovery tests,
and 138 authorization tests. The 24 replica retry cases are part of the
storage count. The verifier rejects a missing or skipped result even
if the component build succeeds.

- A remote reader that spends its remaining internal lease waiting for a
  cold owner can return the observed readiness refusal. An explicit
  caller deadline and cancellation keep their own results.
- Foreign key preparation shares one retry budget across rows. Only a
  temporary read refusal can trigger another lookup. The routing view
  and deadline remain fixed. Permission errors and uncertain commits
  must stop the operation.

The new regression test failed against the old list and passed after both
names were included. On the merged base the generated runtime error list,
storage catalog, C header, TLS compatibility, MCP schemas and ten schema
tests passed (log `95d55f1b246c`). The second arm64 host verified all
661 live fixture files and eight public v0.3.12 inputs in archive
`5f8650e8a6a1`. Test collection matched all 358 selected IDs.

The first combined check passed 3,077 cases. One transport assertion
still expected 367 results (log `6c7023801a1e`).
[The correction](https://github.com/antflydb/antfly/commit/d7e6cfbba3)
requires 369 unique test records irrespective of the build step total.
All 3,078 release, transport, architecture and inventory checks then
passed in 450.69 s (log `b1e4e922f09d`). These checks exercise the verifier
and fixture contracts. They cannot certify the new native test results.

### Recovery evidence and build boundaries on #2363

A release run and its independent audit can both take
`--fixtures-sha256`. Pin the digest from the reviewed source checkout.
The runner checks the sources before dispatch. Offline audits check the
digest inside the pinned report.
The mounted-workspace check also rejects a byte-identical replacement
of the declared root. The PostgreSQL reference server puts its data and
logs on the encrypted test volume. Only the short socket directory and its
lock use the system temporary directory.

The voter grant drill uses two authenticated users per table for
both storage models. It checks direct and routed reads around replacement and rejoin
on each voting backend. The managed SQL workload checks a prepared
`INTERSECT` across two tables before and after a grant change. The standby
case keeps the original encrypted generation through promotion and then
checks recovery with only the replacement key after archive reclamation.

The following counts describe tests of the harness and its policy checks.
Each live scenario still needs its own receipt.

| Check | Passed | Log SHA-256 prefix |
| --- | ---: | --- |
| Fixture identity and evidence replay | 429 | `e1886589da3c` |
| Managed SQL and voter grant fixtures | 213 | `b2a201695ea2` |
| PostgreSQL reference harness | 130 | `f96b3d4d2f0c` |
| Storage and proof policy | 168 | `96cc3d2fece2` |
| Import and archive ownership guards | 41 | `57d5e95dfb53` |

The production import check follows the membership request through the
checkpoint successor. Test-only imports stay visible in the lexical graph.
The archive check looks for private code in executable ELF sections when
stripping removes local symbols. It still requires defined ABI endpoints.
The two standby seed refusals have distinct native error identities.

### Direct visibility and retained postings after #2356

The first focused build after the merges aborted in the visibility test
with 243 of 245 steps complete (log `347bfe2aec54`). The fixture omitted
the producer label on its direct row. [The corrected fixture](https://github.com/antflydb/antfly/commit/c7f5c0179f)
covers unlabelled rejection separately for full text, enrichment and
full index visibility. An admitted ordinary row must distinguish refusal
before submission from an unknown result after submission.

Another 90 offline checks passed in 3.21 s (log `fd4a5ba80821`).
They covered the replication evidence matrix, interrupted checkpoint
and journal publication, split deadlines, voter-specific keyrings,
binding a merge witness and reconciling an uncertain response without
resubmitting the change.

The six signed native cases passed on the earlier CLI `35ecea8a23f9`
in 563.93 s (local receipt `c376cb4109df`). They covered direct and
cold-worker Raft and QuePaxa backups and a pair of signatures at each
of the data and metadata entry points. The earlier QuePaxa timeout did
not recur. These signers and KMS endpoints ran on loopback.

On `c7f5c0179f` the corrected stripped Debug build passed all 245 steps
and 749 tests in nine suites with no skips, failures or leaks (log
`f6f9ee511228`). The evidence parser confirmed all 30 selected results.
The two arm64 hosts matched all 7,344 native inputs (manifest
`1641bb715a0e`), CLI `b5d192b94ec1` and library `4f1754445f68`.
Local package signatures verified. This run covers the focused tests,
including all 353 data-runtime and 98 mounted QuePaxa cases.

The broader local selection passed 16,309 tests in 1,050.65 s (log
`b3970079f54e`). The 140 selections included storage and signing policy,
the migration contract across three backends, lifecycle operations,
retained receipts, provider inventory and recovery fixtures. These checks
use isolated cloud settings. Live replica drills, kind runs and release qualification have
separate reports.

### Embedded recovery and admission checks

The [embedded recovery checks](../../scripts/recovery/encryption_qualification.py)
added at `85ef15b94f` require seven more named engine results. They cover
validated counts on empty and populated restores, a closed graph gate
during replacement, source replay after a catalog change, retryable read
contention, and Lite shutdown with a pending allocator certificate.
The release parser passed 414 offline checks (log `889d658bdc43`), including
rejection of missing or skipped results. Six separate suites covering
storage policy, the callback ABI, key dependencies, local recovery and
transport passed 3,171 tests (log `c06394bf5f81`).

[Two more required cases](https://github.com/antflydb/antfly/commit/3b27f3a055)
check retirement of a selected job and movement of an unvisited job
behind a foreground scan. The scan rechecks both the durable and
in-memory directory revisions under the scheduler lock. A restore
without an enrichment driver leaves new source audits to a capable
owner. It keeps existing serving gates in place. All 414 verifier
tests passed again (log `d2f3bcad897b`). The second host found all
280 selected cases in the refreshed bundle (`8118cafd302c`).

The [focused build](https://github.com/antflydb/antfly/commit/f820a0dfbd)
passed 160 build steps and 333 tests (log `5fa188cf8838`). The first
compile needed a wider type when converting the capped delay to
nanoseconds. The producer selection test then observed a new chunk
after requesting a full catalog drain. It now checks both boundaries.
The selected page reaches its target without creating a sibling chunk
or recording a sibling receipt. The full drain creates one chunk.

Eight additional suites for schemas, recovery authority, restore and
benchmark fixtures passed 379 checks (log `057d40ccc564`). This run
omitted three volume tests that require disposable mounts.

An earlier library (`f40c1f8f46d0`) exposed several issues in supplemental
SDK tests. Directory reads could return `IndexRebuilding` after an idle
drain. Two captured checkpoints reported incomplete per-source coverage
at a complete replay position. Background graph reads could also leak
`ReadUnavailable` as an internal error. Closing a reopened Lite database
after foreign-key changes could hang. The two previous-reader tests
require an older format reader outside the v0.3.12 upgrade scope.

On the rebuilt library `e01fa3d04c70`, nine C API checks passed (log
`c36c35fe2694`). Fifty independent cold Lite reopen tests completed
on encrypted APFS (report `e442f894d61f`). The graph run passed
eight cases and failed all sixteen grouped-source cases, including
twelve after a reopen (log `264f8ace25ff`). In a separate run, pytest
reported 320 passes and 26 deselections (log `78b15ec06341`). That
run selected no grouped-source cases, so it cannot qualify the combined
suite.

[Grouped source recovery](https://github.com/antflydb/antfly/commit/46ae8f67a3)
now reads the group's baseline and outstanding work in the same storage
snapshot. Multiple documents can contribute to one private unit. Only
ordinary document sources use the document count for reconciliation,
including on an index that consumes both kinds of input. Four more
required cases cover group identity, cold reopen, mixed-source repair
and scoped producer selection. The second host found all 280 expected
tests in the new fixture bundle (`bb37c94c982f`). The local transport,
release and callback ABI suites passed 2,535 tests (log `e64b020ffd6e`)
after updating the parity assertion from 309 to 322.

The stripped Debug package at `46ae8f67a3` matched all 7,344 source
hashes (manifest `ec0fd82d4f62`). All 191 build steps and 355 focused
tests passed without skips or leaks (log `b466ffc39b83`). The embedded
library `ce2fd15a04cd` passed all 24 graph tests on encrypted APFS in
40.06 seconds, including the sixteen grouped-source cases that failed
on the preceding build (report `0d3be837f828`). The combined run passed
all 344 selected cases in 361.11 seconds, including the 24 graph cases.
The two previous-reader cases were deselected (report `aff30c021dda`).
A separate run passed 110 cases across encrypted files, archives,
patches and directory indexes, including all 18 local KMS fixtures
(report `88b1ab62ebaa`). All 70 protected-table tests passed (report
`716d5b7563c2`). Six volume checks also passed in 462.08 seconds,
including three encrypted remount cases for archive recovery, rotated
directory indexes and a retained predecessor (log `2a2a321361ee`).

The follow-up at `a028eda071` passed all 356 focused tests without
skips or leaks (log `e7b4bdf8d93b`, 191 steps, source manifest
`71181f5cd4d6`). The new mixed-source case removed the receipt count
for the graph's document input, repaired both document receipts and
read both kinds of edges without replacing the generation.

The [first grouped producer checks](https://github.com/antflydb/antfly/commit/d4d6a599a8)
passed 174 tests and failed one standalone alias snapshot case (log
`0b1488cd7734`). The receiver lacked standalone authority and the
test used group 21. The [revised fixture](https://github.com/antflydb/antfly/commit/70c5608a04)
expects a fresh receiver to refuse the image, initializes its own
catalog and retries in the main metadata group. The linked API test
runner also omitted two declarations placed in an imported package.
They now live in its [consumer module](https://github.com/antflydb/antfly/commit/16c6046417).

The release contract now requires nine more results for grouped inputs,
reconciliation and standalone restore. The combined offline transport,
release and callback suites passed 2,535 checks before the last fixture
addition (log `ad89546d20bf`). All 545 selected release tests passed
with the 331-case contract (log `9e06162b107b`). The packaged fixture
bundle `f81af2fa6614` reproduced the 280-case selection on the second
host.

All 122 tests in the [focused rerun](https://github.com/antflydb/antfly/commit/82f5801200)
passed without skips or leaks. The log verifier found all seven new
non-standalone cases, including both API tests and a retained sibling
refusing the change after a cold reopen (log `d4a7bf74817e`). The SDK
and statement CI checks passed 63 tests (log `60109d368f47`).

The stripped Debug CLI `e96cfb2468e1` and library `6da9d23d0315`
at [`70c5608a04`](https://github.com/antflydb/antfly/commit/70c5608a04)
matched across the two arm64 hosts. All 7,344 source digests matched
(manifest `2dc75b55f58a`). The build passed all 262 steps with 445
tests, no skips, failures or leaks (log `2ae86e529955`). The verifier
found all 18 selected recovery cases, including the nine new cases
and the corrected standalone install. After the initial refusal the
receiver had no `docs` table. Once initialized, it recovered the latest
alias target and earlier retry receipt and rejected a stale update.

The following checks also used `70c5608a04`. The package tests used
the same CLI and library where applicable. The offline checks ran with
isolated cloud settings and local fixtures.

| Check | Result | Log or report SHA-256 prefix |
| --- | --- | --- |
| C API shutdown and serving admission | All nine tests passed, including the four remaining required embedded cases. | `4414d056af46` |
| Packaged signed restore | One cold-worker case passed in 310.56 seconds. The local Go module, npm CommonJS and ESM packages, Python wheel, Rust crate and CLI replayed the signed restore and checked admission. | `5683b8515436` |
| Architecture, lifecycle and offline recovery | All 15,898 tests passed in 1,019.93 seconds. The selection included 92 test files and five additional named cases. | `ceccec21ee4d` |
| Encrypted derived grants | All 29 selected APFS cases passed. They cover grant changes between tool calls, retry and fallback, ranked snapshots and graph traversal. | `b744ac5e944e` |
| Indexed Raft upgrade | Both v0.3.12 cases passed with separate encrypted remounts. The released CLI digest starts with `d9c0ce1e605d`. | `8a19cb09dcc5` |
| Raft verifier upgrade | Four APFS cases passed using the same v0.3.12 writer, covering document and relational stores. | `223ca7d1f315` |

The [combined KMS runner](https://github.com/antflydb/antfly/commit/132ff1a672)
now requires a failed unwrap during verification of the staged file.
Pytest collected that case, but the previous inventory omitted it.
All 19 embedded cases passed on the package above in 37.21 seconds
(report `00ea21407da7`), including both v0.3.12 export migrations and
all five managed rewrap fault points. This was a loopback KMS run.
The [combined inventory](../../zig/e2e/antfly/README.md#packaged-transport-and-recovery-qualification)
matched collection for all 92 server cases and 19 embedded cases. These
are 111 cases to run together. The transport and release checks passed
2,536 tests (log `9bfdc19fb658`). The second host collected exactly
280 selected cases from the updated bundle (`9d48752453d2`).

[Paired Lite restore](https://github.com/antflydb/antfly/commit/c894eaab52)
now requires distinct CLI digests. All 633 tests across eight benchmark
suites passed (log `c1aa5b686fb0`). Passing the same packaged binary
twice returned exit code 2 without writing a result or creating a
database (log `28f39c272019`).

The branch now includes [#2358](https://github.com/antflydb/antfly/pull/2358)
from main at `611d20a987`. The reader uses one analyzer lease for lexical
planning and capture. A canceled wait must return the original authority
error and release earlier pins, including the ranking snapshot when the
parent filter is waiting. The [release contract](../../scripts/recovery/encryption_qualification.py)
adds nine required results for analyzer admission, replay, highlight
sources, statistics and sorting. The focused offline guards passed
415 tests (log `6115e1ab7dff`).

The stripped Debug package from `1620962432` (CLI `736e869967a9`)
completed all three focused builds with 354, 45 and 43 steps. The
[log verifier](../../scripts/recovery/zig_evidence.py) found all 29 selected
results, including the new analyzer checks and the shared batch replay
regression (log `0260fbfb6428`). The enrichment suite had 695 passes,
seven skips and no failures or leaks.

The transport, [architecture](../../scripts/ci/test_zig_scratch_policy.py)
and release guards passed 2,907 tests and 1,174 subtests (log
`ed3b8b88e45a`). The [checkpoint fixture](../../zig/e2e/antfly/test_managed_enrollment.py)
waits for the donor and spare in one current report. Each needs a fresh
process identity on the original disk, the same new term and the complete
managed Raft roster. Both must have applied the checkpoint before the
writer connects. The lagging voter can then install the snapshot. This
checks the managed file group even on a QuePaxa host.

The encrypted run on CLI `83bf18629f8b` encountered cold read and enrollment
timeouts, a pgwire disconnect, an inconclusive connection enrollment
after restart and a denial on the wrong ticket request. The fixture now
requires SQLSTATE `42501` on the changed EXECUTE itself. It checks only
the original ticket before and after the denial. Enrollment status reads
can use 13 seconds within the original 30-second budget. Startup retries
require an isolated timeout or a single explicit admission refusal.
Do not resubmit a write or retry an unknown enrollment outcome.
The [startup checks](https://github.com/antflydb/antfly/commit/420e72ba3a)
match SQLSTATE when the client supplies one. The [DDL check](https://github.com/antflydb/antfly/commit/45171ae1f1)
requires an idle autocommit session, a complete refusal and one unambiguous
retry flag. All 426 offline fixture cases passed with network and process
creation disabled (log `5dd7a7873318`).

The plaintext control on CLI `83bf18629f8b` passed all 18 managed
checkpoint cases in 5,942.11 s (report `3eb0ff42ecc1`). This includes
12 enrollment cases and six voter, supersession and cold restart cases.
The first comparison expected an older OpenSSL digest. A fresh check
matched all three package digests, including OpenSSL 3.5.10
(`837503869305`) and HAProxy 3.5.0 (`ebf4333414fa`).

The encrypted run on CLI `83bf18629f8b` finished with 12 passes,
five failures and one setup error in 9,955.15 s (log `e1575f91778c`).
In the Raft replacement case, a survivor reported `NotLeader` during a
status read. The [checkpoint client](../../zig/pkg/antfly/src/metadata/managed_checkpoint_client.zig)
can repeat an unpinned internal roster inspection once within its original
deadline. Operator requests and replacement writes do not get this retry.
Three architecture checks
and 56 subtests passed (log `415f8d514031`). The first proof build
failed because the operator test client exposes a narrower error set
than the live catalog (log `ea5bb7d2d443`). The [correction](https://github.com/antflydb/antfly/commit/ed50866479)
preserves that client's interface.

The new stripped Debug CLI `39347131ab42` and library `f40c1f8f46d0`
matched across both Macs. All 7,344 native input hashes matched
`ed50866479` (manifest `0855329d1a03`). The build completed 128 steps
and passed 135 tests without skips or leaks (log `0af1b2ebd681`).
The verifier confirmed the four selected results covering an internal
inspection after a leadership change, terminal operator outcomes,
checkpoint successor slots and catalog dispatch. The inspection tests
cover a second refusal, lost authority, a changed operation and
cancellation.

The [updated archive benchmark](https://github.com/antflydb/antfly/commit/401d4102f5)
preserves the staged manifest digest across a QuePaxa owner handoff,
checks the restore job identity and verifies each injected crash.
All 122 offline benchmark tests passed on both Macs (logs `b0326a34f1f9`
and `5b97a011413d`). The second host matched 660 recovery inputs and
eight v0.3.12 public proof files in bundle `cea8932a82fe`. Discovery
matched the 268 expected case names (digest `2b63837e48c0`).

CLI `39347131ab42` passed the revised APFS benchmark on Raft and
QuePaxa. Both used the same 24-row input (fixture digest `c3d892f80f5f`).
Each backend restored its own snapshot from AFB and AFE. Both jobs in
each pair matched the staged table manifest digest and portable bundle
digest. The QuePaxa drill deliberately contacted a non-owner. Both jobs
had exactly one refusal before admission and retained the original
manifest pin. Each of the four restores verified 72 replica rows and 42
encrypted stores after cold restart, including nine consensus journals.
Offline review matched the report digests and reconciled the six
process memory samples with the combined server peak.

| Backend | Report SHA-256 prefix | Encrypted archive | Plaintext bundle |
| --- | --- | ---: | ---: |
| Raft | `b62b4506c672` | 64,906 bytes | 64,570 bytes |
| QuePaxa with owner reselection | `ef847bb0c865` | 64,902 bytes | 64,566 bytes |

These single-trial Debug runs verify recovery. Use the stripped
ReleaseFast package for the larger workloads and repeated measurements.

### Split writes and local recovery after the grouped-source fix

The APFS runs below used stripped Debug CLI `e96cfb2468e1` from
`70c5608a04`. The rolling fixtures used v0.3.12 as the released writer.

| Scope | Observations | Report or log SHA-256 prefix |
| --- | --- | --- |
| Rolling Raft upgrade | All 32 cases passed in 1,814.45 seconds. | `48ade7ae32b9` |
| Encrypted native archives | All four cases passed. Each included a remount. | `5cf4c921246d` |
| Restore-job upgrade | Both v0.3.12 cases passed in 131.62 seconds. | `71b55f333fea` |
| SQL owner recovery | All 33 cases passed in 1,181.94 seconds. | `4e814379e11a` |
| Secondary-index recovery | 31 of 32 passed. QuePaxa split graph backfill failed during setup. | `dc30e46e07ad` |

The failed transaction logged `CatalogRoutingSnapshotTimeout` at
`BEGIN`. No acknowledgement reached the client. A document lookup
cannot settle an edge-only command, since it creates no row. The
[graph fixture](https://github.com/antflydb/antfly/commit/256fb9683c)
now waits for both groups to publish at each serving endpoint before
the first explicit split write. It retains the live redirects, requires
an HTTP 201 full-index acknowledgement with the exact inserted count
and never replays an ambiguous write. All 38 focused fixture checks
passed (log `0d43117e12a7`). The targeted APFS rerun of both split
backfill cases passed in 107.16 seconds (`fa3bb72392b8`). This used
the updated fixture with the earlier CLI. Repeat all 32 cases on the
next engine build.

The offline CI selection now includes five graph and batch selectors.
All 450 cases from its 133 selectors passed with socket access and
subprocesses blocked (log `9c82a1d4f410`). The embedded v0.3.12 SDK
run passed all 28 cases (report `7e92ff9517b7`). It used the pinned
plaintext archive and verified both the source tree and test driver.
That run used a local workspace without the APFS remount requirement.

The [managed SQL rotation check](https://github.com/antflydb/antfly/commit/89ded4862b)
reuses a parameterized query before and after field rekeying, on a
restored predecessor and on a restored successor with only the new keys.
A matching public filter decrypted one private cell, even with two
references to the column. A miss decrypted none. Both SELECT and
EXPLAIN ANALYZE returned `Forbidden` on a hit and a miss after grant
revocation. Renewing the grant restored the original results and work
counts. All eight selected APFS copy, cancellation and rekey cases
passed on the Debug package (report `b3046c137a74`).

The [admission change](https://github.com/antflydb/antfly/commit/50220425f5)
classifies a catalog timeout only at a check known to precede dispatch
of a fresh `BEGIN`. A candidate that has submitted a proposal cannot
supply this evidence. An uncertain delivery, cancellation or later
transaction phase keeps its own outcome. The release ladder now
requires the mounted, Raft and source admission cases by name.

The [release journal](https://github.com/antflydb/antfly/commit/c28f61e4d7)
reports a durable prefix before acting on cancellation during directory
sync. Both cooperative withdrawal and SIGTERM tests resumed with that
digest. The journal rejected the old digest. Failed syncs, expired
deadlines and changed inputs produced no acknowledgement. All 867 release and
operation tests passed (log `998c49d71471`).

The [voter checks](https://github.com/antflydb/antfly/commit/a291e8aa6d)
require all three groups at replacement and rejoin for relational
and document storage. A routed relational result alone used to satisfy
the check. The new fixture also requires local `by_body` results on
the incoming voter with the right schema version and a row cursor.

The packaged fixtures from `a291e8aa6d` matched 660 pinned sources and
eight public v0.3.12 files on the second Mac (bundle `2278307eb716`).
Discovery matched all 349 selected case IDs (digest `e14dce68f0cf`).

The [inventory check](https://github.com/antflydb/antfly/commit/6e67dec642)
compares each transport selector against collected pytest IDs. All
3,543 migration probe, transport, release and lifecycle tests passed
(log `887eb7a848c6`). This checks the controller and fixture code. Live
runs of the new probes and a rebuilt candidate are tracked separately.

### Receipt checks and voter recovery after #2358

All 93 upgrade cases used v0.3.12 as the released writer and
`e96cfb2468e1` as the current CLI. Each case kept its replication mode.
The test reports cover separate scopes.

| Upgrade scope | Passed | Report SHA-256 prefix |
| --- | ---: | --- |
| Indexed Raft | 2 | `8a19cb09dcc5` |
| Raft verifiers | 4 | `223ca7d1f315` |
| Rolling Raft | 32 | `48ade7ae32b9` |
| Restore jobs | 2 | `71b55f333fea` |
| Encrypted transfers | 16 | `02e85cd47214` |
| Authentication | 1 | `0e82d5679cff` |
| Directory | 4 | `210f708e937d` |
| Hot standby | 2 | `cea38324a546` |
| Lite export | 2 | `42cdf69e8a86` |
| Embedded | 28 | `7e92ff9517b7` |

The same CLI passed all 16 PostgreSQL wire comparisons (log
`37792a780a0b`), three downstream statement permission tests
(`d71ca8c84c3f`), two encrypted session expiry cases (`e04e9edc11ae`)
and two session continuity cases (`4e06620cb472`).

During a relational Raft capture the HTTP service returned
`RuntimeBoundaryFailure` (log `8d18cc0a27c6`). The Raft-only rerun
passed (`2548f4c75146`). The two-backend rerun (`82f5fa0f7005`)
verified all three local index groups on both replacement and rejoin,
including cold remounts. These runs did not identify the original error.
The [diagnostics](https://github.com/antflydb/antfly/commit/b7fb05c07b)
retain bounded error names from the request interval. The
[HTTP change](https://github.com/antflydb/antfly/commit/5de87839b0)
maps peer disconnects before a foreign callback serializes them. Standby
clients require evidence of non-delivery to repeat a mutation.

The [single-store](https://github.com/antflydb/antfly/commit/3ff21f6588),
[restore](https://github.com/antflydb/antfly/commit/d48267e92e) and
[fleet](https://github.com/antflydb/antfly/commit/1e5dac7120) controllers
recheck the files, absences and authority used by a turn after syncing
the new receipt and before replacing the old one. Restore retains a
metadata digest from the authenticated scan. Checking the receipt
does not reread payload bodies or relaunch a worker. All 1,929 selected
operation, migration and proof tests passed (log `43fec767b905`).

The live replica run observed a committed Raft index record without a
signature. The [proof fixture](https://github.com/antflydb/antfly/commit/9d7d05aa96)
allows at most three requests in the same six-second window. A new
request requires the same completed head, grant, source, binding and
position plus an explicit unsigned response. Transport failures and
partial signatures stop the check. Both Raft and QuePaxa passed the
separate APFS rerun (`a1b4ccfef21f`).

Two QuePaxa mixed split cases failed before cold restart. All three
left-parent posting reads timed out on one voter. A separate run with
rejoin enabled stalled before publication of the second range. Both
cases passed together on an unchanged binary (`0a43d4ff9950`).
The QuePaxa sparse merge had an unresolved setup write. All 188
readback passes returned 404. The test stopped without replaying the
mutation. A fresh one-case run passed (`8612fe8444ff`). These isolated
reruns leave the original failures open. The [new close check](https://github.com/antflydb/antfly/commit/a6a300c679)
can defer a scheduled cold open when the installed target changed or
the old owner is sealed. The raw projection cannot authorize a close.
The actual close still requires a fresh quorum observation.

The updated release gate requires 338 named results. The 826 release
and storage policy tests passed (log `1c083a2aab77`). All 450 offline
fixture checks passed with process launch and network access disabled
(log `e622ee4fad9e`). The fixture bundle from `a6a300c679` matched all 660 source pins, eight public
release files and 349 collected cases on the second host
(`a45e1aad759f`). Running the rebuilt package is a separate check.

### Replica checks on CLI `e96cfb2468e1`

| APFS workload | Cases passed | Seconds | Report SHA-256 prefix |
| --- | ---: | ---: | --- |
| [Remote document revocation](../../zig/e2e/antfly/test_remote_document_revocation.py) on Raft and QuePaxa | 2 | 103.46 | `098f21176ba6` |
| [Live rotation with a missing quorum](../../zig/e2e/antfly/test_managed_enrollment.py) on Raft and QuePaxa | 2 | 339.60 | `722567f4f1f6` |
| [Superseded statement receipts](../../zig/e2e/antfly/test_replication_conformance.py) on all three backends and an outstanding hot-standby acknowledgement | 4 | 105.75 | `41b15bda741a` |

[Local posting checks](https://github.com/antflydb/antfly/commit/d37b2e3c20)
send the remaining probe budget to each voter. Split diagnostics count
observed progress in the current interval. In a three-case QuePaxa run
the merge and row-grant cases passed. The mixed split stopped before
splitting. The setup write returned HTTP 409 with an unknown outcome.
Two voters reported the same interrupted slot. All 462 readback passes
returned 404 and the fixture did not resubmit the mutation (log
`0b169b980ece`). This CLI predates the scheduled close change.

All 451 isolated fixture tests passed (log `9ba13b65ad48`). The transport
suite first rejected its obsolete count of 331. After [updating that
check](https://github.com/antflydb/antfly/commit/78f960ff51), the transport,
release and index probe suites passed 3,097 tests (log `c6fb1cfdfa36`).
The second host checked the 660 fixture inputs and eight v0.3.12 files
in bundle `ab4a8eda90c5`. Discovery matched 349 of 349 selected cases.

On the same package, [verifier archive and enrollment checks](../../zig/e2e/antfly/test_checkpoint_verifier_archive.py)
passed 19 cases (report `435fe8bf86ac`). Both ranked revocation cases
passed on local storage and Lite. The report matched the local Go
binary `b483ccca42c5` (report `194eb633504d`). The [QuePaxa restore
tests](../../zig/e2e/antfly/test_backup_restore.py) passed four cases
(report `3e92014ae4fb`). They reopened all five voters, checked each
shard roster, rejected a superseded worker and resumed after quorum loss.

The component run at `70c5608a04` stopped after 10,167 passes, 12 skips
and one failed assertion across 158 test executions (log `c58c47a79475`).
The release verifier rejected the log. [Implicit source retention](https://github.com/antflydb/antfly/commit/82f5801200)
blocked removal before a simulated writer failure. The
[revised test](https://github.com/antflydb/antfly/commit/aa4bb17e47)
checks refusal while the default text consumer exists, rollback after
removing that consumer, then routing after a successful catalog change.
The [release contract](https://github.com/antflydb/antfly/commit/504894a079)
requires 339 named results. All 2,951 release, transport and storage
policy checks passed (log `2ce20c705e19`).

The [QuePaxa wait diagnostic](https://github.com/antflydb/antfly/commit/86a30031b8)
identifies scheduled closes separately from foreground submissions
and reports the peer error and time to join after cancellation. These
observations cannot authorize a retry.

Both catalog quorum checks at retirement passed (`dc490be36cb4`).
In the data-voter rotation run, the local kernel could not assign a
source address for a QuePaxa account read (log `96226e4a4f3c`).
The [account check](https://github.com/antflydb/antfly/commit/9fdd50a2bb)
retries only that local bind error with the same voter and credentials
inside the first read deadline. All 461 isolated fixture tests passed
(log `1e2814ee7599`). Both rotations passed on encrypted APFS with
two verified remounts (`fe3581201d43`).

[Portable backup rotation and rewrap](https://github.com/antflydb/antfly/commit/80489787fb)
reacquire the output directory and recheck its exact inventory after
syncing each receipt. A retained writer, a changed input or a new private
copy blocks completion. The controller leaves the original archive
and key-retirement decision with the operator.
[Comparison runners](https://github.com/antflydb/antfly/commit/0b74709c7d)
pin their binaries and reject changed file generations across trials.
The controller, benchmark and CI scope run passed 885 tests
(log `e1548d464b5a`).
The packaged fixture bundle `5f30a741a72b` matched all 660 source pins
and eight release inputs on the second Mac. Discovery collected all 349
selected cases without extras.

### QuePaxa write status and retained index checks

On CLI `e96cfb2468e1`, all five managed grant checks passed (report
`17fa3e69c56e`). The QuePaxa document-loss test found a pending vector
WAL after stopping the survivors. Three fresh APFS runs of that case
passed (`ebf10b3681ef`, `9220afc138e9` and `1e3dec560ba4`). The original
failure recorded only the count. The [drain check](../../zig/e2e/antfly/voter_qualification.py)
still rejects any pending WAL. It now reports the voter, group, active
generation and committed extent. The [posting verifier](../../scripts/recovery/encrypted_indexes.py)
uses the authenticated placement to distinguish serving from retained
files. The diagnostic counts close errors from this drain alone.
All 665 index and handoff checks passed (log `6f78ec309b42`).

The mixed QuePaxa chained replacement stopped during setup, before any
voter replacement. The 32-row write returned HTTP 409 with an unknown
outcome. The first key yielded 165 misses and one transport error.
This leaves the other 31 keys unobserved. The test did not resubmit.
[Dispatch tracking](https://github.com/antflydb/antfly/commit/51ab2838cc)
now covers fresh anonymous document writes waiting for text, enrichments
or all indexes. They retain their own visibility barriers. An admission
failure before submission can permit a retry. A lost reply after dispatch
still requires reconciliation. The old log cannot prove where the
failure occurred.

Five of six signed backup tests passed on that CLI (log `7ea4aba48bee`).
The first QuePaxa data backup timed out waiting for the signer POST.
The [fixture](../../zig/e2e/antfly/native_backup_signers.py) now checks
the publishing request while reading each POST. It surfaces caller
failures and rejects premature success. The offline checks passed 466
cases with network and process creation blocked (`fd60cd462c64`).
All 58 signing and inventory checks passed (`cc42ac5837b6`).

A stripped component run at `aa4bb17e47` passed the revised producer
removal test. The verifier rejected the run after 2,423 passes, seven
skips and one standby assertion failure (log `1ebae8bff54f`).
The [standby check](https://github.com/antflydb/antfly/commit/bf094b8040)
now verifies that the HTTP boundary reports a broken pipe and six
related disconnects as `ConnectionResetByPeer`. The release gate
requires this check and the direct write test, bringing it to 341 named
results. The transport and release tests passed 2,542 cases
(`ec0f7de0fa71`). The second Mac checked all 660 input pins and eight
public v0.3.12 files in bundle `5203813e0383`. Discovery matched all
349 selected cases.

### Scratch and prepared statement coverage

The [release contract](../../scripts/recovery/encryption_qualification.py)
at `2f48a4b6a3` adds 22 named checks for encrypted scratch. It requires
the storage, Lite and SQL results even when the larger target succeeds.
Missing and skipped results both fail verification. The gate now requires
363 named results. The release and SQL selection passed 782 checks
(log `936a82f2b7f0`). The architecture, validation scope, retained
receipt and storage adapter tests passed all 452 (log `a1f4bcb1fa8a`).

The [managed SQL fixture](../../zig/e2e/antfly/test_managed_enrollment.py)
at `6c83822205` requires a separate receipt for a prepared query with a
protected grouping key and a public count. Earlier managed SQL results
do not cover this case.

The second Mac matched 660 source pins and eight public v0.3.12 inputs
in bundle `eb732e4a17d5`. Discovery matched 358 of 358 selections
(`b31bf8095c33`). The combined transport suite collected the expected
92 server and 19 embedded cases. Collection does not establish a live pass.

### QuePaxa recovery and the latest main merge

The [pre-merge replica run](../../zig/e2e/antfly/test_backup_restore.py)
on CLI `e96cfb2468e1` passed 79 of 86 cases in 7,102.68 s (log
`adebe7541fed`). The Raft source proof case and six QuePaxa cases
failed. They covered mixed split, split before rejoin, sparse merge,
split before grant checks, volume loss and setup for chained replacement.
The isolated passes above do not replace a complete run.

A stripped Debug build at `51ab2838cc` passed all 367 build steps and
2,424 tests with seven skips (log `511693e8dea5`, CLI `35ecea8a23f9`).
The standby diagnostic test passed. The [evidence verifier](../../scripts/recovery/zig_evidence.py)
found only 11 of 12 targeted results. The default data-runtime filter
omitted the new direct visibility test. [The correction](https://github.com/antflydb/antfly/commit/6488bb8161)
selects the test in both the default suite and the release ladder.

The draft integrated [#2356](https://github.com/antflydb/antfly/pull/2356)
at `99c918ac3a` and [#2350](https://github.com/antflydb/antfly/pull/2350)
at `57136cf256`. Recovery of an interrupted QuePaxa row now checks
the applied result at the exact proposed slot. The release list requires
both statement and ordinary receipt cases, writer cancellation and
bounded route discovery. These four additions bring the gate to 367
named results. This count is independent of Zig's build step count.

The fixture bundle at `6488bb8161` matched all 661 source pins and
eight public v0.3.12 inputs on the second Mac (bundle `3caa9f21ea0c`).
Discovery matched 358 selected cases. The isolated fixture suite passed
472 tests (log `f745a3a84008`). The stripped Go SDK probe `f936358b5ad7`
built from the updated generated client passed 409 top-level tests.
It skipped 12 tenant cases and one ingress case that require running
fixtures (log `3f58d2e177ec`).

[The new interruption case](https://github.com/antflydb/antfly/commit/c8b4adc6b4)
stages an incomplete checkpoint pointer alongside serving and retired
WALs. Removing the temporary pointer alone must leave recovery pending.
[The updated architecture checks](https://github.com/antflydb/antfly/commit/6cb0bd3e3b)
cover slot-bound barriers, the local and both remote capability checks,
terminal missing credentials and the budget on routed artifact reads.
The first run after the merges passed 3,073 cases and failed five checks
which still referenced the previous entry points (log `043598fc8ff8`).
The rerun passed all 3,078 checks in 290.41 s (log `00f61109c616`).

The [generated error list](https://github.com/antflydb/antfly/commit/6aa820fed1)
needed ten more names after the merges. With the pinned compiler, the
name check, C header, TLS patch, control catalog, MCP schema and all ten
schema tests passed (log `407700ecd24d`). The new fixture archive
`5b67a472bcbf` matched 661 source files, eight public v0.3.12 inputs
and all 358 expected cases on the second Mac.

The three [clustered SQL cases](../../zig/e2e/antfly/test_managed_enrollment.py)
passed on the earlier CLI `35ecea8a23f9` in 910.48 s (APFS receipt
`29073d38336c`). Both role configurations passed replacement. The
prepared query grouped by a protected column and returned only counts.
After revocation, both a matching and an empty selection required SQLSTATE
`42501`. Public reads stayed available. The separate `hidden-group-grants`
receipt covers the repeated decision after election.

### Component checks for CLI `39347131ab42`

The stripped Debug [build](https://github.com/antflydb/antfly/commit/ed50866479)
reported 9,880 passes, 12 skips, zero failures and zero leaks across
151 test executions (log `cd56fede3c53`). The skipped cases were five Lite
throughput benchmarks and seven OCR replay tests. The release verifier
at [the corresponding revision](https://github.com/antflydb/antfly/commit/76e1c70835)
accepted all 309 required results, including all three encrypted reader
lifetimes and both 4,096-range activations. The largest wire page was
462,083 bytes for both Raft and QuePaxa. Neither the twenty-two newer
requirements nor the ten packaged drills are included in that result.

### Local evidence for CLI `39347131ab42`

The [standby TLS drill](../../zig/e2e/antfly/test_standby.py) passed
both profiles twice with HAProxy 3.5.0 and OpenSSL 3.5.10 (reports
`360b921756bb` and `d9668d92a33c`). The strict run acknowledged WAL
positions 6, 8, 10 and 12 across CA rollover. The original primary
rejected the fenced write with HTTP 409. Promotion and a cold reopen
both reported position 13. Five separate process tests covered a
withheld acknowledgment, an unacknowledged tail, catalog outage and
crash recovery, and index alias promotion (log `ff7917109187`).

The package passed 37 checks against v0.3.12 stores and fixtures.

| Scope | Cases | Report SHA-256 prefix |
| --- | ---: | --- |
| Embedded Python SDK and plaintext fixture | 28 | `d4183243f67d` |
| Auth | 1 | `5d3374028f4a` |
| Directory | 4 | `434dc978d24e` |
| Hot standby | 2 | `a4e4820f049b` |
| Lite, including two APFS remounts | 2 | `75027d1f4cdd` |

The embedded report also matched the fixture, SDK source and test driver
digests. All 16 [pgcrypto tests](../../zig/e2e/antfly/test_pgcrypto.py)
passed with PostgreSQL 18.7 (log `dbb3c98a8584`). These exercise
symmetric values and public recipients over pgwire. The Antfly fixture
used encrypted APFS. The PostgreSQL reference still used `/tmp`.

The combined offline run started at `289b412dcf` and passed 14,713 tests
across 86 selections (log `e0f83130ae33`). The separate transport suite
with standby TLS and initial child proof checks passed 2,120 tests
(log `c668de9995f6`). The suites overlap.

The following results use the same CLI and embedded library
`f40c1f8f46d0`. The two initial child proof cases lost signing checkpoints
and recovered separate Raft and QuePaxa incarnations (`7cd5c9dba03f`
and `80aa1ffbfcc5`). Neither cluster changed consensus backend.

| Local check | Cases | Report SHA-256 prefix |
| --- | ---: | --- |
| Initial child ML-DSA-87 proofs | 2 | `c3aacb643d6c` |
| Superseded statement receipts and original standby acknowledgment | 4 | `db72519a2fcb` |
| Retirement with a missing voter and a recovered quorum | 2 | `daf775ef48a9` |
| Data account rotation and remount | 2 | `69f628be6f63` |
| QuePaxa five-voter restore, supersession, quorum loss and shard rosters | 4 | `095541eaeb99` |
| Encrypted voter replacement, selected two-host and cold recovery checks | 6 of 18 | `87e23c639b0d` |
| Managed document and relational grants | 5 | `eccbf2694cee` |
| Managed key rotation | 2 | `9e9b388d71e2` |
| Managed SQL, 256-row sparse joins, leader failover and both column-role configurations | 3 | `95057571c961` |
| Signed backup, restore replay and admission through Go, Python, Rust, the CLI and both Node entry points | 1 matrix | `7574ec780c3e` |
| Ranked revocation and downstream selector grants | 2 and 3 | `387ca0707e0a`, `4a630d6b0f56` |
| Embedded KMS, encrypted archives, directory indexes and protected patches | 110 | `271d568c8ebd` |
| Protected tables with the v0.3.12 baseline available | 70 | `9026aa2b07c8` |
| Indexed archive and generation remounts | 6 | log `20bd1f89eddd` |
| GCS and S3 loopback TLS | 1 each | `3f6a9b6787d5`, `7eae08a8ffbf` |
| OAuth issuer TLS and lake KMS | 18 and 8 | `74841c1d8213`, `189b4761bd03` |
| Go SDK ingress and cluster relay | 4 and 1 | `7fa3936ed3c0`, `8c5755a08d61` |
| Consensus peer TLS | 7 | `7941df1b5191` |
| Signed Raft and QuePaxa native backups and local dual-signature data and metadata signers | 6 | `937a35f2f888` |
| Raft and QuePaxa peer recovery, with a separate encrypted APFS remount in each case | 5 | `49377dd616b7` |
| Session continuity and expiry | 2 each | `3dbc838f65a8`, `d59b4821cad1` |

The first QuePaxa reconnect run saw a suspended worker assignment just
after the cold majority denied a second session. The revised probe waits
only for a committed worker identity and never repeats an ambiguous
`BEGIN`. Both backends then denied admission before and after restart.
The continuity runs admitted the first fresh session on a different
voter after 122.4 s for Raft and 123.1 s for QuePaxa. These are elapsed
times in a quota test with a 60 s TTL and retention after rollback.

The two small Lite archive comparisons verified both AFB and AFE outputs
and distinct per-stream identities (`68ae9d0e97a2`, `3928e6790b53`).
Performance and peak memory require the separate ReleaseFast runs.

### Results before #2358

The stripped Debug package includes CLI `a2a7bdd03438` and
library `36a9519d03b5`.
All 7,344 native input hashes matched the worktree at `0280b18f2d`
(manifest `56033f3f3e87`). The three focused builds completed
277, 45 and 43 steps. All 830 tests passed. The verifier found
all 19 selected results, including the six handoff tests and the buffered
response test (log `1542deb70b01`). Both v0.3.12 Lite upgrades passed
on this CLI with two verified APFS remounts in 20.60 s (report
`548ced10cca9`). All six volume tests passed in 486.63 s, including
three encrypted APFS recovery cases (log `ae08a2530999`).

The architecture, lifecycle and recovery suite passed 9,563 tests
on this package in 786.30 s (log `a68e96535b45`). It used the
300-check inventory and ran the managed SQL accounting tests, storage
policy, voter handoff, release and authorization guards. Separate schema
runs passed eight plan tests and eleven checkpoint tests (log
`6a1e7bad4767`). At that revision the release gate required a native log with all
mandatory checks and ten live drills on one candidate.

The full native run on this candidate failed. The 148 component
summaries recorded 9,848 passes, 12 skips, one failure and no leaks.
The release verifier rejected the log (`a053402bbad3`). Background
cleanup had advanced replay past the failure that the shared chunk
batch test expected to observe. [The fixture change](https://github.com/antflydb/antfly/commit/1620962432)
drives replay in the foreground and checks the error at the original
batch sequence. It does not change the production replay cursor.

The additional provider and operations checks passed 5,152 tests and
380 subtests in 272.17 s (log `cf3f774babf1`). The three volume tests
skipped without mount permission passed in the separate APFS run above.
The provider tests used local fixtures and no cloud credentials.

[The portable archive benchmark](../../zig/BACKUPS.md#clustered-portable-archive-benchmark)
at `2674735934` ran the same 24 rows across three shards with three
replicas per shard. Both clusters used encrypted APFS and protected
replica directories. Each restored a plaintext bundle and its AES-256-GCM
envelope separately. The two exports of each snapshot had the same bundle
digest. After removal of the input archive, recovery key and restore
repository, each cold restart verified 72 replica rows and the identities
of 42 encrypted stores, including nine journals. The two independent
reports passed digest, row, store and process memory checks.

| Backend | Report SHA-256 prefix | Encrypted archive | Plaintext bundle |
| --- | --- | ---: | ---: |
| Raft | `f49ad07186f7` | 64,902 bytes | 64,566 bytes |
| QuePaxa | `ae38b938653e` | 64,896 bytes | 64,560 bytes |

These Debug runs establish correctness on small fixtures. A performance
comparison requires repeated stripped ReleaseFast runs.

The verifier at this revision required 300 named checks. Eight
[checkpoint handoff checks](../../scripts/recovery/encryption_qualification.py)
cover the distinction between a decoder and a durable marker, QuePaxa
compaction, transfer keys, return receipts, payload completion, journal
pinning and protected export. The release tests passed 408 cases in
43.64 s (log `29745cded8d4`). The named results still require a matching
component log from the candidate.

Two further checks cover buffered delivery after a grant change and
global distance bounds on worker requests. The retained embedding test
keeps both a positive result and an empty distance band across a write
and revocation. The CLI below predates those changes.

| Build or input | Result | Evidence SHA-256 prefix |
| --- | --- | --- |
| CLI `83bf18629f8b`, library `36a9519d03b5` | 11 Lite cases covering recovery, wide keys, dependencies and retained generations in 18.84 s. | Log `9da772368ac1` |
| Same CLI, Go probe `433b171f4a11` | All four local Go ingress cases and the cluster relay passed. | Reports `e03e1367e5f6` and `84171ea1142c` |
| Same CLI, v0.3.12 writer `d9c0ce1e605d` | Both Lite upgrades passed in 7.28 s on encrypted APFS. The source export `8064f0368b13` and the updated file `b8d80a849ce8` survived two separate remounts. | Report `f08e936102bb` |
| Additional offline coverage | 4,991 checks and 345 subtests in 109.86 s across recovery providers, retirement evidence, benchmarks, SDKs and local Kubernetes fixtures. | Log `3f8b82eba25b` |
| Release and query guards | 403 verifier tests in 13.33 s and 379 offline CI cases in 26.59 s. The denial cases reject stale `Location` and `Retry-After` headers on 401 and 403 responses. | Logs `48490cad3ec4` and `30f34668288b` |
| Architecture, lifecycle and recovery | All 9,542 cases passed in 842.99 s. This run used CLI `83bf18629f8b` and the earlier 292-check release inventory. | Log `04f6e4dfc3c4` |
| SQL owners on CLI `83bf18629f8b` | All 33 passed together on encrypted APFS in 1,479.31 s. This includes 28 boot and foreign-key cases and five restore-successor cases. | Report `6c66c72cba10` |
| Owner observation changes in `c518b737db` | 375 offline checks passed in 16.24 s. Seven cases exercised short deadlines, stale responses, denials, a changed key and a recovering owner. | Log `c360d1698a4c` |

The local Kubernetes runner checks the UID of the active `kube-system`
namespace before and after each drill. All four reports must have the
same cluster name and UID. A cluster rebuilt under the same name needs
a fresh set of reports. The kind recovery, receipt, volume and WAL tests
passed all 719 cases with CLI `83bf18629f8b` and library `36a9519d03b5`
in 93.73 s (log `d70fb6ae3438`). The live four-drill run on Linux is
a separate requirement.

On library `36a9519d03b5` all 18 managed SQL queries passed on a
temporary encrypted APFS volume (Debug, no timing samples, report
`7509e1b5beda`). With 257 rows of 512 private bytes each, the public
join opened five cells on the filtered input and none on the sparse
input. The private join opened 257 on each input. Granting index access
reduced examined records from 257 to two with the same two decrypted
cells. The shared private producer opened 257 cells across two references,
compared with 514 for two independent scans. The 32 benchmark tests
include redistribution of work between scans with an unchanged total.

The native run on CLI `83bf18629f8b` completed 1,705 build steps and
43 retrieval steps (log `9b0e1d28a3ab`). The 150 component summaries
recorded 9,863 passes, 13 skips and no failures or leaks. Components
overlap. The log includes 293 of the 300 required names. Six storage
handoff checks and the buffered delivery case need a fresh run on the
updated sources. This log cannot qualify the newer build. The independent
[reader checks](../../zig/ENCRYPTION.md#what-a-retained-reader-check-proves)
passed for all three modes on this earlier package. Both 4,096-range
proof cases used 64 pages and the largest wire page was 462,083 bytes.

The encrypted QuePaxa document transfer on that CLI timed out during
decrypted verification after the public read pass. The six unanswered
GETs establish neither a grant nor a denial. Each recovery pass now
shares 120 seconds across all rows and reports the row position,
process exits and error classes on failure. The first access decision
is final. Successful decryption still requires the exact version and
contents of each recovered row. The fixture never replays an uncertain
write. The former five-second socket timeout could abandon either of
two catalog calls with 12-second budgets. A cold GET now allows up to
30 seconds to read, with a five-second connection cap and the remaining
pass budget applied to both. It never follows a redirect. The focused
suite passed 45 cases (log `6bb30099e6cb`). The offline CI list passed
406 cases in 50.25 s with network calls and child processes disabled
(log `90aaea7aed8e`). A live rerun is required.

On CLI `712570ccae2d`, 32 of 33 SQL owner cases passed. The remaining
case encountered local address exhaustion while reading boot status
after a QuePaxa owner restart (log `f126aaf48ffa`). Positive readiness
polls now bound each read by the remaining deadline. The check for a
fenced owner requires a live response identifying the replacement in
the recovering phase. A failed read cannot establish that fence.

The three new QuePaxa cases ran on CLI `83bf18629f8b`. The full-text
index and document row policy passed. Setup for the relational policy
case could not confirm a store-root enrollment on any of six gateways
within 30 seconds (log `28b4ca9388bc`). The original request was never
resubmitted. A fresh cluster passed the relational case in 132.05 s
(report `17748828394b`). This leaves the combined 86-case run open.

The public enrollment fixture now rejects redirects and incomplete
receipts. Its diagnostics group repeated statuses by route and known
error name, keeping proof bytes, credentials and response bodies out of
the log. All 403 offline CI cases passed in 22.39 s (log `849bb8bae082`),
including lost replies, stale identities and status deadlines.

### Fixture integrity and restore replay

Both live release paths now stop when a helper appears, disappears,
changes or is replaced with an identical file during a drill. The tests
exercise all four changes with and without a progress journal. The
focused release suite passed 548 tests. The local transport suite passed
2,082 tests in 315.01 s (log `734cf0c60731`), including checks that
imported helpers retain their assertions. These suites overlap.

On encrypted APFS, Debug library `36a9519d03b5` passed four fresh export,
restore and cold reopen checks with the updated replay checks. Each saved
report also passed [independent review](../../zig/ENCRYPTION.md#check-saved-export-and-cold-restore-measurements).

| Workload | Rows | Review SHA-256 prefix |
| --- | ---: | --- |
| Primary only, two tables | 96 | `b26d589ff1c9` |
| Full text on the smallest two-table fixture | 2 | `3ee8ff4d61ef` |
| Full-text search | 96 | `960a25ae2624` |
| Text, dense, sparse and graph | 96 | `02ce9066660e` |

A [directory check](../../zig/ENCRYPTION.md#mixed-directory-recovery)
on the same library and CLI `83bf18629f8b` exercised the original and
successor keys on 65 rows. Both returned all eight dense self hits and
passed the text, sparse and bidirectional graph probes. Report
`066925d89860` covers one trial. These small runs check correctness.
The large restore and timing gates require stripped ReleaseFast builds.

The [v0.3.12 proof checks](../../zig/ENCRYPTION.md#offline-enrollment-recovery)
now pin eight public files in addition to the Python drivers. The four
cases that consume those files passed on CLI `83bf18629f8b` in 2.36 s
(report `ec9588864a02`, public fixture digest `750c742a1468`).
These four cases are a subset of the 19-case archive drill. The local
transport and release suites passed 2,499 tests in 236.64 s (log
`2ab650400c9a`). Two focused checks also confirmed that missing vectors
stop a live run before dispatch and that auditing a pinned report can
proceed without access to the original vectors.

### Released signatures and recovery policy

The 19-case verifier run on CLI `e96cfb2468e1` used the eight public
v0.3.12 inputs with combined SHA-256 prefix `750c742a1468`
(report `435fe8bf86ac`). Five cases used those released proofs directly.

- The [store-root command](../../zig/e2e/antfly/test_cli.py) accepted
  status verification and rejected enrollment with the historical signature.
- [Child and foreign-key receipts](../../zig/e2e/antfly/test_released_root_proofs.py)
  verified under their own enrollments. Substituting the other enrollment failed.
- [Archive recovery](../../zig/e2e/antfly/test_released_enrollment_archive.py)
  exercised both historical enrollments and their hybrid successors.

The [proof inventory](#december-28-utc-proof-inventory-and-activation)
tracks domain and policy checks separately. Verifying a historical
receipt grants no authority to sign a new operation.

### Released inputs for #2341

Use [v0.3.12](https://github.com/antflydb/antfly/releases/tag/v0.3.12) for
released upgrades. The [fixture generator](../../py/packages/embedded/tests/data/write_plaintext_v0312.py)
requires the published Darwin arm64 CLI `d9c0ce1e605d` and library
`f08d60b9c5b6`. The embedded directory and Lite archive share the ZIP
`b3cb70d8cafa`. The SDKs use the same document export `60b03b18c4df`.
The 1,025-row relational case pins the decompressed export `48cf0070ae3b`.
Historical reports below identify the actual versions used at the time.

With the stripped Debug CLI `330ff341ff1e` and library `247cbe1867f7`
from `f51c3d852c`, all 106 Python migration, protected table and archive
cases passed in 91.97 seconds. The separate released embedded runner
verified its 28-case manifest in 17.70 seconds. Those cases overlap the
Python suite. The CLI also verified a frozen v0.3.12 root signature for
status only and rejected enrollment, altered signatures and changed
identities before contacting the loopback metadata service.

### Local recovery checks after #2300

The same `330ff341ff1e` CLI passed both Raft migrations in 499.52
seconds and all four controller takeover cases in 186.86 seconds. Each
case verified its own remount on encrypted APFS (arm64, Darwin 27.0.0).
The migration check accounts for data left by a canceled restore by
matching the original assignment, storage owner and cold inventory.
For takeover, the data voters pause at the first verified dispatch
after the controller claims the request.

Raft and QuePaxa each passed the live 65-group statement paging
case in a combined 152.02 seconds. This exercises a page boundary.
The separate 4,096-range tests below measure proof size and recovery.
The earlier CLI predates the changes to staged WAL publication and
graph authorization on this branch.

The installed Darwin arm64 wheel built against that library passed
115 cases in 69.67 seconds, including the v0.3.12 fixtures. The SHA-256
of the local development wheel starts with `1fed2706ef03`. A separate
signed restore test took 173.69 seconds. It checked portable encrypted
backup, restore admission and replay with Go, npm (CJS and ESM), Python,
Rust and the Zig CLI. Neither result qualifies a published package.

All six plaintext migrations passed in 1,085.82 seconds, each with an
encrypted APFS remount. The four v0.3.12 Raft verifier cases passed in
260.12 seconds. These results use the same `330ff341ff1e` CLI.

### Rebuilding the checkpoint

An unavailable historical Raft activation returned an optional value
after its caller changed to require a boolean. This prevented a fresh
CLI build at the #2300 checkpoint. Commit `7c518fb739` returns a negative
decision and the CI statement job now builds the CLI. Use a corrected
build for recovery exercises.

The stripped Debug CLI `fcf2b598145e` built from `fb617bd79f` passed
the compacted QuePaxa catalog test in 57.28 seconds. The drill rotated
three independent voter envelopes at positions 290, 406 and 504, retried
each rewrap and matched each receipt after a cold reopen on the mounted
encrypted APFS volume. The later change to catch up a lagging
survivor has separate coverage in the interrupted rebuild test.

### Catalog, retirement and authorization checks

All four v0.3.12 Raft verifier cases passed again with `fcf2b598145e`
in 276.11 seconds. The CLI from `c7b9760dcc` (`8881eb6c477a`) exercised
the strict local GCS and S3 routes against fake-gcs-server and MinIO.
The two cases took 51.43 and 57.07 seconds respectively. Each observed
53 requests to proxy `444fa098d770` over TLS 1.3 with
`SecP384r1MLKEM1024` and an ML-DSA-87 fixture leaf. Provider connections
and hosted identities remain unverified.

A targeted stripped Debug run at `e9d0f32644` passed 134 tests across
four invocations with zero skips and zero leaks. All twelve mandatory
catalog and SQL recovery declarations were present. The cold SQL loss
fixtures now supply the enrolled verifier and detached proof. Both
missing and altered proofs are rejected. The release parser recognizes
the adjacent module and declaration markers in `test.zig` test names.

The CLI and embedded library at `590fc3c017` (`6dcabff527c1` and
`c031eb84204b`) passed all 128 focused build steps including 47 native
checks. On Darwin 27.0.0 arm64, the two catalog checks took 76.08 seconds
together. The three rolling stops recovered through positions 268, 389
and 487. In the separate [rebuild case](../../zig/e2e/antfly/test_catalog_rebuild_recovery.py),
voter 2 had missed updates beyond position 202. All three rebuilt
selectors covered position 253. The first cold quorum of voters 2 and
3 read position 244. After another write, voters 1 and 3 read position
333. The replacement image matched its rewrap digest after a physical
APFS remount. The fixture reconstructs the interrupted state between
selector publication and peer-generation enrollment on a stopped voter.
A further 49.51-second run checked the specific denials for incorrect
credentials and a foreign enrollment intent.

Both live standby promotion tests for retained statement grants passed
in 71.23 seconds. Both same-backend standby migrations passed in
159.83 seconds with two encrypted APFS remounts. They checked a fresh
read alongside the old token after replay, rewrap and promotion.
The broad offline run passed 9,057 tests in 401.14
seconds with deprecation warnings treated as errors. The later split
between mount and remount evidence passed 685 focused checks. Separate
encrypted QuePaxa runs uncovered HTTP 422 on allowed artifact vector
and generated graph requests. Those paths need another live check.

The same CLI passed all 32 secondary index recovery cases on encrypted
APFS in 1,301.88 seconds. Raft covered 14 protected transfers, two
directory cases and two volume cases. QuePaxa covered 14 protected
replica cases. Each backend ran four cases with five data voters.
Both [index proof restarts](../../zig/e2e/antfly/test_index_source_proof.py)
passed in 85.29 seconds using the shared voter configuration. The
[statement paging tests](../../zig/e2e/antfly/test_encrypted_statement_pages.py)
each recorded 65 distinct groups in a combined 146.23 seconds.

The mounted key retirement check at `c1e794eecb` retains the identities
of destroyed backups, including individual native manifests. A path
that reappears, becomes an alias or conflicts with a restored volume
blocks retirement. All 3,525 retirement and retained backup tests passed
in 123.31 seconds with the `590fc3c017` CLI and library. Offline receipt
validation alone cannot establish that a mounted copy stayed absent.

### Cold promotion, statement grants and replacement

The first broad replica run at `590fc3c017` finished with 52 passes,
29 failures and two setup errors. Results from subsequent repairs are
listed separately so they cannot be counted as a passing run of that
build. The [replica cases](../../zig/e2e/antfly/test_backup_restore.py)
exercise each consensus engine in place.

- The stripped Debug CLI `019786416dbd` passed chained replacement on
  both Raft and QuePaxa in 205.44 seconds. The isolated Raft directory
  checkpoint case passed in 31.18 seconds. Five of six grouped merge
  and split cases passed. The split grant test exceeded the read
  deadline in two runs. It then passed twice in 96.11 and 143.69
  seconds. These two passes do not settle the intermittent timeout.
- The same CLI served the authorized artifact vector request on QuePaxa.
  Two authorized graph reads returned HTTP 422. Recheck the graph
  identities and the publication audience on the updated query path.
- All 610 targeted native standby tests passed at `0d879e9a7b`.
  A promoted primary must preserve its own suffix beyond the original
  switch and retain the receive and slot directory identities on rewrap.
  See [recovering a promoted writer](../../zig/ENCRYPTION.md#recovering-a-promoted-writer)
  before upgrading recovery tools.
- The stripped Debug CLI `811f56952294` and library `fc2e245db0f6`
  from that revision passed 9,229 architecture and recovery tests
  in 707.29 seconds. Both live standby cases passed in 130.57 seconds.
  The promoted primary reopened at its exact last writer position.
  The cold server rejected a revoked reader, served the saved document
  and relational pages to an authorized sibling and rejected the revoked
  reader again. The later interruption test for a lost switch receipt
  passed at `98b8d08d59`. That combined run had 1,745 passes with no
  skips or leaks and one failure. Its graph fixture expected just one
  text match after inserting three identical terms. The next revision
  applies the intended row grant before checking the winner.

The subsequent Raft change applies only to a replacement on an already
mounted statement floor. The outgoing voter's committed catalog report
must cover the installed route. Verify the original roster, term, stable
suffix and the exact learner append under the Raft owner lock. An
outgoing voter that refuses a connection cannot authorize a new floor.
A timeout, decoder denial, missing report, or failure to reach a survivor
or the incoming learner always blocks the operation.
The QuePaxa learner and standby promotion paths retain their separate
admission rules. Recheck the lost-volume and outage scenarios with a
binary containing this change and the runtime changes from #2337.

### Replacement and query follow-up

The `811f56952294` CLI passed the three clustered managed SQL cases in
1,033.78 seconds. All four QuePaxa drain and outage cases with generated
and chunked indexes passed in 113.69 seconds. A separate twelve-case run
recorded four passes and eight failures. The Raft mixed chain passed,
as did the QuePaxa generated, chunked and LEANN volume losses. The other
cases exposed gaps in visibility of the final voter report, setup after
an uncertain batch, recovered LEANN publication and historical QuePaxa
installation replay.

Both stripped Debug packages at `6427cb43a9` and `e280884038` built in
108 steps each. With the former CLI `bb4901754517`, Raft LEANN and
generated-index volume loss passed. The single- and two-shard Raft
tests that write after an outage stalled at membership admission.
Five of thirteen previously failing QuePaxa grant cases passed. Profiled
requests identified separate failures in grouped text reads on pristine
owners, graph traversal from filtered embeddings and enumeration of
MATCH anchors with a row grant.

The Raft handoff must distinguish the installed route from the current
write position. To replace a disconnected voter, the original report must
cover the same installed statement route. Confirm the current applied
head, catalog identity, protocol and original membership independently.
Check all retained entries after the report through the committed head
against the same statement stamp. A new installation, changed route,
missing log interval, seal or unrecognized operation blocks this path.
A new learner checkpoint may include newer writes. Keep the log after
the report until promotion or removal so a new leader can repeat the
check. A restart still requires renewed admission.

On QuePaxa, a successor can replay a historical installation at a reused
voter ordinal only while replaying the certified predecessor log. Check
the installer, group, epoch, replacement identities and exact command at
its original position. The live signer and ordinary mount continue to
require their own placement. An encrypted LEANN transfer must verify
the same source cut, full vector bindings and publication authority
before sealing the receiver's private rebuilt index.

For a setup batch with an uncertain response, verify the new document
IDs and exact packed embeddings through read-index. Also wait for
fresh index counts, boundary rankings and any generated skip coverage.
Never resubmit the batch. The later majority-write step still requires
its original acknowledgement.

### Replacement, key retirement and declared coverage

The stripped Debug package at `e280884038` (CLI `070d562bcd4d`,
library `b84d518260d9`) passed the following checks on local encrypted
volumes. Each row records a separate run.

| Check | Result | Elapsed |
| --- | --- | --- |
| QuePaxa chained replacement and three mixed vector volume losses | 4 passed | 663.18 s |
| Raft mixed, buffered and chunked volume loss plus two outage cases | 3 passed, 2 failed | 852.13 s |
| Statement recovery | 4 passed | 76.63 s |
| Retirement quorum | 2 passed | 23.17 s |
| Managed Raft rotation on the Raft and QuePaxa hosts | 2 passed | 328.69 s |

The two Raft failures were the generated and chunked indexes after a
majority write during the outage. The replacement checks now verify the
retained statement stamps and preserve the log after the reporter's cut.
The same verifier checks its deadline during long walks and before
accepting even an empty suffix. The native run at that revision recorded
1,822 passes and one failure. A cancellation assertion expected a
different error spelling. The correction is in `b8e5ae6520`.

The CLI and library at `8d356f079d` built in 108 steps. The generated
source checks now cover the manifest digest in MCP restore, the query
consistency field, the shared TLS ClientHello prefix, the combined source
catalog and the current error names. Ten MCP schema tests and five
targeted storage and authorization checks passed. The release runner
must execute each named case. The focused QuePaxa runtime filter now
selects both inherited replay tests. The recovery selection includes
the Raft file snapshot tests.

### Upgrades, voter loss and ranked reads

The v0.3.12 CLI `d9c0ce1e605d` wrote the released stores below. Each
stripped Debug reader used its own fixed replication backend. The
volume checks used encrypted APFS on Darwin arm64. Each digest prefix
identifies the local report for its own run.

| Reader | Check | Passed | Seconds | Report SHA-256 prefix |
| --- | --- | ---: | ---: | --- |
| `070d562bcd4d` | Rolling Raft upgrades from v0.3.12 | 32 | 1,888.22 | `12e1bcb25335` |
| `cb83377ba091` | Standby upgrades from v0.3.12 with two cold remounts | 2 | 35.77 | `e4ed1dd34fe2` |
| `cb83377ba091` | Indexed Raft upgrades from v0.3.12, document and relational with two remounts | 2 | 239.27 | `7086a2f3f4ed` |
| `722529ef08c2` | v0.3.12 auth and workflow directory enrollment offline and after restart | 4 | 35.42 | `476eeaeaa5d4` |
| `070d562bcd4d` | Raft and QuePaxa statement paging across 65 groups | 2 | 137.94 | `7845244d3a2b` |
| `cb83377ba091` | Raft writes during voter loss for one and two shards, generated and chunked indexes | 4 | 231.23 | `5068166c66fc` |
| `cb83377ba091` | Row grants on encrypted split recovery | 1 | 147.28 | `0bca22bc14cd` |

The rebuilt CLI `722529ef08c2` and library `9afff8fcd115` came from
`c4a6b6ed17`. The directory case verifies the released job before
enrollment. Afterward, both starts must hide an unbound repair job,
preserve its counter and return the same new, owner-bound job. The
fixture checks that the table name and new cursor are absent from the
encrypted directory. See [standalone workflows](#standalone-workflow-directories).

The four Raft outage cases include both previously failing writers.
In a separate QuePaxa run, both graph row-grant cases passed. Six
ranked and generated projection cases failed. The trace reached the
sparse seed after the dense seed succeeded. The sparse filter needs
the primary text postings from its own statement. A grouped passage
reader must also apply the retained identity mask when the last parent
is deleted on a shard.

At `c06e4d947b`, all 481 focused native cases passed without skips
or leaks. They include the sparse predicate, deleted-parent visibility
and named embedding grant tests. Two additional test inventories had
duplicate owners at `867fb08e01`. Each moved into its existing consumer
suite at `c4a6b6ed17`. At `f0ce27ae14` the combined API, data runtime and
statement run passed all 1,152 cases in 175 steps. The 21 targeted
cases were present and passed. The combined log starts with SHA-256
`540df738f6d3`.

### January 1 UTC checkpoint reads and projected highlights

At `d559213404`, the branch includes [#2344](https://github.com/antflydb/antfly/pull/2344).
The Go sources module passed. The three-page checkpoint read passed
against the stripped Debug CLI `722529ef08c2` in local and Lite modes.
The test reads 130 records. The local client reuses the first snapshot
token and Lite reports a live read on each page.

| Check on CLI `722529ef08c2` | Passed | Seconds | Report SHA-256 prefix |
| --- | ---: | ---: | --- |
| v0.3.12 Raft restore jobs, portable and native | 2 | 157.44 | `121b7e40414c` |
| v0.3.12 authentication store upgrade | 1 | 10.72 | `37e65d07b079` |
| QuePaxa drain and outage replacements, generated and chunked | 4 | 137.33 | `96eba67897a1` |

The same CLI and library passed all 256 packaged embedded tests in
321.58 seconds. In a separate QuePaxa run, all three embedding cases
passed. Four generated graph cases still failed. The multi-shard
analyzed filter fix landed after that CLI was built.

At `fbbbf4dd88`, all 381 statement tests passed in 42 steps. The new
case changes a named scalar after capture. The authorized snippet
must still use the original field. Neither the snippet text nor a
sibling field may appear in the body-only source. A changed grant must
stop delivery. This test and the named passage case both passed in log
`0914e5586109`. The graph cases require live verification on a new CLI.

The first v0.3.12 transfer run on `cb83377ba091` passed 16 workloads
but produced no accepted report. A rolling document source has a
separate control table on the same three voters. Each table has three
shards, so the verifier must observe 18 plaintext primaries. A rolling
relational source has nine. Direct recovery still expects one table.
All 35 focused roll and transfer checks passed after correcting the
report contract. The full report requires a new run.

### January 1 UTC controller receipts

Migration copy and sealed replay use the earlier of the member and
controller deadlines. A late copy can resume from its verified staging
receipt even if the source export has been removed. The original
controller allowance does not change.

After syncing an archive cancellation or a restore cleanup receipt,
the controller rechecks the relevant staging inventory before replacing
its durable claim. An inventory change or loss of authority keeps the
claim available for retry. Replaying a completed receipt requires no
new access to a detached directory. The four controller, archive, fleet
and restore test modules passed all 864 cases with CLI `722529ef08c2`
and library `9afff8fcd115` in 248.87 seconds.

The broader offline run passed 8,503 tests and 327 subtests in 671.83
seconds. It began before the final staging changes. The two separate
schema suites passed 19 tests. These runs overlap. The 238-case engine
contract and ladder passed 416 focused Python tests. The latter check
validates the contract independently of the native build.

### January 1 UTC promotion and graph checks

Both v0.3.12 hot standby models passed on CLI `c932d6e8ad55` in
25.11 seconds (report `009d7b4da9ec`). Each test installs the seed,
waits for the identified write's RemoteApply acknowledgement, promotes
the standby and crashes both processes. The cold writer opens without
an upstream and preserves the public row and version. The former
primary rejects writes and cannot restart as a writer.

The first run mistook the promotion switch for the tip of the log.
In both models the fence required position 15 and the switch was at
16. The writer was already at 17 before the crash and reopened at
17. The first public lookup could establish position 18. The test
therefore measures restart before that lookup. It then pins the
ready position across the acknowledged replay and the rejected fresh
ID. The original unadvanced writer scenarios still require the exact
switch position. The harness and takeover tests passed 41 cases.

The same CLI passed the initial named highlight, body-only source
projection and dense and sparse graph seed assertions on all four
QuePaxa variants. All four then failed during a model request. The
single-group trace reached an HTTP 422 on the primary text walk before
calling the model. At `454a27682b` all 615 focused native tests passed,
including the retained text scoring window, revalidation before
standby delivery, hosted graph reranking and independent QuePaxa
directory enrollment (log `8510baa92261`).

At `521b759b22` the 207 tests in the focused scoring run passed in
63 steps (log `b24472e09983`). The evidence reader confirmed the
selected text page, physical replacement, named vector and filtered
sparse grant tests. The CLI built before that change also passed all
four encrypted statement recovery cases in 77.36 seconds
(report `df56c514fc0d`). This includes the original standby scenario
where the writer must still be at the switch position.

### January 1 UTC package and evidence checks

The [standby suite](../../zig/e2e/antfly/test_standby.py) passed all
six recovery cases in 320.07 seconds on CLI `c932d6e8ad55`
(report `5a5043482a72`). The offline model now checks the exact order
of fence reads, bounded status reads and restart. It exercises a transient
unavailable response between two successful status reads.

The following checks used stripped Debug CLI `3d4f57dccaca` and, where
needed, library `244a99e515cc` from `521b759b22`. The digest column
identifies the local report or test log.

| Check | Passed | Seconds | SHA-256 prefix |
| --- | ---: | ---: | --- |
| Architecture, promotion and offline recovery | 9,263 | 378.68 | `ceac20422d1f` |
| v0.3.12 embedded upgrade | 28 | 15.82 | `f6dc028b49dd` |
| Raft and QuePaxa retirement quorum | 2 | 21.55 | `39daa5b1fd1b` |
| PostgreSQL 18 pgcrypto comparisons with Antfly on encrypted APFS | 16 | 100.71 | `f16a4cc93119` |
| Required Go source checks across restart | 9 | 12.57 | `d3f4652199ca` |

The Go time covers both package runs. The retained checkpoint test
read 130 IDs across three requests. The ladder rejects a missing,
skipped or similarly named test. The CLI also accepted the frozen
v0.3.12 root proof for status and refused it for enrollment.

The [WebAssembly run](../../zig/build_support/embedded/wasm.zig) on
`a55d95af93` passed all 66 build steps, including the host entropy
and wide counter checks and the shared embedded smoke test under
Node 24 (log `4c1235218f78`). The stripped ReleaseSafe compiler
reported 10 GiB peak memory. The package keeps browser search and
Cypher enabled. Cardinality estimates stay 64-bit on wasm32.

The text-only graph walk reached scoring. A filtered named dense
embedding returned HTTP 422 before scoring on the next walk.
`38aa51c0e6` binds its predicate to the retained text primary.
All 382 statement tests passed in 42 steps (log `e4d38bce12ed`),
including both vector types with exclusion, deletion after capture
and revocation before delivery. The wide cardinality regression also
passed. The live runs below use the repaired statement path.

The second 16-case transfer run on `722529ef08c2` passed the workloads
but failed report validation. A two-case rerun identified the document
row count. Each restored shard keeps ten control rows and one untouched
v0.3.12 document. With one new write, the three-shard destination must
serve 34 rows on **each** voter. The relational destination has 31.
All 40 focused verifier checks passed. The next complete run below
includes both the original rows and the control table.

### January 1 UTC retention across promotion and rewrap

On CLI `3d4f57dccaca`, all four v0.3.12 Raft verifier upgrades passed
in 276.78 seconds (report `a621fad56f79`). The [authenticated standby
case](../../zig/e2e/antfly/test_standby.py) passed in 55.32 seconds
(report `57cedffcc787`) with both document and relational pages held
by a still-authorized sibling of the withdrawn credential.

| Request with an authorized credential | Before promotion | After promotion | After auth rewrap and cold restart |
| --- | --- | --- | --- |
| Resume the original page | 200 with the original image | 503 on the former primary, 409 on the promoted writer | 409 on the promoted writer |
| Capture and resume the current image | 200 on both requests | 200 on both requests | 200 on both requests |

The promoted writer also resumed its own warm page across the restart.
The revoked credential received 401 before and after the successful
resume. Only the stopped promoted writer changed its auth wrapping key.
The former primary still depends on its original key. The report verifier
requires distinct responses for both readers in both storage modes.
The 326 report tests and 571 offline migration and promotion tests passed.

The [voter drill](../../zig/e2e/antfly/voter_qualification.py) now opens
the survivor's transaction before rewrapping a stopped peer and checks
the same transaction after rejoin. The survivor owns its own physical
snapshot. The native donor tests separately check key retention.
A Raft run reached replacement while the placement request was still
pending. The [reconciler](../../zig/pkg/antfly/src/metadata/reconciler.zig)
can clear that request after the old node reports safe shutdown.
The drill now requires a single poll in which every metadata peer sees
the exact successor placements, no request and a safe shutdown receipt.
It retains the original 120-second deadline. All 130 focused checks passed.

The first run with that deadline on `016167cd0a44` stopped at both
Raft drains. All three metadata peers still held the same request
after moving all three ranges and reporting the old voter safe.
The [forced scan](../../zig/pkg/antfly/src/metadata/reconciler.zig)
defers the request while an adjacent pair is below the five-minute
merge age. The second case ran for less than five minutes including
its source and backup. The voter fixtures now use the expected number
of restored or post-split ranges as the minimum. The restore keeps
the configured split checks and merge age. The deadline and all-peer
check remain unchanged. Standalone merge cases keep their own limits.
The 125 focused reader, polling and observation checks passed.

### January 1 UTC release transfers and retained graph reads

The complete v0.3.12 Raft [transfer report](../../scripts/recovery/local_transport.py)
passed validation with CLI `3d4f57dccaca` in 1,761.82 seconds
(report `7a4628b59aa5`). All eight direct and eight rolling cases passed.
Each of the four rolling orders verified 18 plaintext primaries and 34
recovered rows per voter for documents, and nine primaries and 31 rows
per voter for relational data.

The following runs used the stripped Debug CLI `016167cd0a44` or
library `eb0d6c2d2e24` from `38aa51c0e6`. The [graph cases](../../zig/e2e/antfly/test_context_sources_auth.py)
observed HTTP 403 after revocation for text walks, named dense and
sparse seeds and snippets. These were selected cases within each
backend's broader suite. The wheel digest identifies a locally built
Darwin arm64 wheel.

| Check | Passed | Seconds | Report or wheel SHA-256 prefix |
| --- | ---: | ---: | --- |
| QuePaxa graph and ranked grants | 4 | 506.23 | `7961caaa0fa5` |
| Raft graph, artifact vector and ranked grants | 5 | 431.28 | `71b116dc1d9b` |
| Installed embedded wheel | 115 | 120.98 | `b86e917de628` |

The merge of [#2346](https://github.com/antflydb/antfly/pull/2346)
postdates these binaries. The additional tests at `26651a2b89` check
how a provider disconnect is reported when a grant is withdrawn or
the caller cancels during dispatch.

### January 1 UTC package and recovery checks after #2346

With CLI `016167cd0a44`, six locally built clients completed portable
encrypted backup, signed restore admission and replay. The Go module,
npm CommonJS and ESM builds, Python wheel, Rust crate and Zig CLI
shared one cold-worker scenario (255.50 seconds excluding packaging,
report `b2a555eb1374`). Separate Go tests passed 408 SDK and 54 OpenAPI
cases with 13 opt-in skips (log `99ba71af3b7e`).

The local ingress run used the same CLI. Two handshakes failed on
the initial Go 1.27.4 run. With Go 1.27.5 and `GODEBUG=tlsauth=pq`
on the probe process, all four tests passed in 78.10 seconds. Report
`65b579c2e9de` includes the 15 two-hop relay scenarios. All 19 checkpoint
verifier archive cases passed in 62.74 seconds (`a1349d7b8c59`).
Both 65-range statement cases passed in 376.80 seconds (`c4c6be7ab729`).
The cold unique-index setup now reads all three ranges before seeding.
Its Raft and QuePaxa cases passed in 135.80 seconds (`4db49d635bd1`).
The separate offline run at `7998c589af` passed 9,301 checks in
794.12 seconds (log `5fce96ed341a`) before the migration report changed.

These binaries predate the pinned standalone staging change. An interrupted
document restore left a reserved name on the direct path. Fresh pinned
server exports now stage privately under the job's original incarnation.
A direct job that already recorded an ordinal completes its existing
protocol. The migration test still requires cancellation before publication,
a crash, a higher execution attempt on the same job and a cold reopen.

### January 1 UTC strict loopback checks and release gates

The GCS proxy initially exited before startup. The cached helper lacked
its GCS flag. With the fixture rebuilt on Go 1.27.5 (`7ba1f7ee9214`),
CLI `016167cd0a44` passed the following checks. These runs used local
emulators and disposable certificates.

| Local transport | Cases passed | Seconds | Report SHA-256 prefix |
| --- | ---: | ---: | --- |
| OAuth issuer | 18 | 402.03 | `56f8afa61ffc` |
| S3 | 1 | 77.23 | `cfd1501d4764` |
| GCS | 1 | 82.43 | `6f312d1bd667` |

The offline run started at `66a9dd905a` passed 9,353 checks in
1,038.36 seconds (log `6d062c1837ca`). The release controller and
transport checks also passed 2,344 tests (`b165f2b0b7a7`). The subsequent
254-check contract passed 324 offline tests. The sets overlap. The
packaged release requires a fresh, complete native build log. A partial
native run on `38aa51c0e6` found a physical database fixture in the
interface-only target and an uninitialized Snowball submodule.

### January 1 UTC voter replacement and local transport

On CLI `016167cd0a44`, the initial replica run returned HTTP 503
during the third QuePaxa voter removal after restore takeover. The
fixture now observes all three metadata peers after an uncertain
response. A new PUT requires explicit evidence of non-admission.
Each peer must confirm the same completed removal, no pending groups
or placement request, and the exact serving roster in one poll.
The rerun completed in 61.88 seconds on encrypted APFS. Report
`8521b5eef13f` includes restore attempt 2, 42 verified directories,
three replacements, a cold reopen on voters 7 through 9 and HTTP 409
for the conflicting replay. The live rerun does not establish that
the original 503 committed. The offline probes simulate both outcomes.

All 536 migration fixture tests passed (log `7728cb284054`). The expanded
offline workflow includes those tests and the grant, takeover, promotion
and diagnostic checks. All 674 added cases passed (log `a80a2dc9458a`).
The 808-case local run used the CLI for checkpoint verifiers and the
separate storage contract fixture for forced auth-seed creation. The older
fixture alone rejected a managed checkpoint. Repeat the workflow on
the rebuilt contract binary.

Eight lake KMS cases passed in 185.15 seconds on the same CLI, proxy
`7ba1f7ee9214` and OpenSSL `a0ca619bc4a3` (report `21d5126dd7e0`).
The transport and release controller run passed 2,347 offline tests
(log `cb811dbccb25`). Both S3 and GCS are now required in the combined
local server suite. The separate emulator results above do not establish
that the whole suite passed in one run.

### January 1 UTC frozen checkpoint and release evidence

With CLI `016167cd0a44`, the first cold Raft attempts saw an
uncertain implicit commit. One transaction was durably aborted.
Another remained undecided for the entire observation window. The
fixture now closes a failed session without sending a terminal statement.
It checks the original transaction ID and reads the full row, including
the import marker. An unresolved decision still stops the run. A new
attempt requires both a durable abort and the unchanged previous row.

A replacement subsequently installed the encrypted checkpoint but
the new SQL connection returned an unknown enrollment result during
cold restart. The [fixture](../../zig/e2e/antfly/test_backup_restore.py)
now requires all three catalogs to confirm the same placement, a
new term, fresh reports from each restarted voter and an applied
index at least as high as the pre-shutdown cut. The first cold SQL
read uses the replacement for quorum. Connection retries require a
definite startup rejection. Both the offline and replacement voter
cases passed together on encrypted arm64 APFS in 398.14 seconds
(report `b1c102aafe39`). The run confirms recovery without showing
which decision paths ran during the successful attempt.

The expanded offline workflow passed 861 cases using the CLI and
the existing auth-seed helper (log `024fcdaa6077`). The 262-case
release contract and transport tests passed 2,368 offline checks
(log `4e653511d191`). Separate native log `62484a51b26e` at
`38aa51c0e6` recorded 9,037 passes and 13 skips, including successful
Raft and QuePaxa recovery at 4,096 ranges. The three failed build
steps described above disqualify it as a release log.

The focused rebuild on `4abc9d7242` passed 1,212 tests along with
the generated OpenAPI and Snowball checks (log `4f839f3afe55`).
The offline storage executable still failed to link four operation
trace symbols. The standalone CLI fixture and LEANN benchmark now
supply their own operation state through the storage module. Their
stripped Debug build on `3724e37bd1` completed 41 of 41 steps
(log `0c38ee4b2f04`) without the database or inference archives.
The new contract executable `0e3acca15a57` passed all 861 offline
cases in 12.17 seconds (log `71bbe8bc25cd`), including managed
checkpoint rollout. With 128 rows, 16 dimensions and eight queries,
all four local and replicated, plaintext and encrypted LEANN runs
returned the same ranking digest (report `cbe1abc05225`).
These numbers describe correctness runs. The throughput gate uses
stripped ReleaseFast builds.

The 265-case gate passed all 2,370 offline transport and release
tests (log `4eefe267fbf7`). The gate checks test selection and
evidence separately from native execution.

The protected Lite suite on `393239f9a6` passed all 58 tests,
including both orders for closing a reader and two checkpoint handles
during rewrap. After the last checkpoint, only the successor envelope
remained in inventory. The reader still returned the run and journal
rows, and its snapshot continued to block generation reclamation.
The same run passed the rejection of an independent snapshot on an
active standby primary. Its bootstrap test failed (log `de4e6f089e1b`).
The combined result cannot qualify a release.

On CLI `016167cd0a44`, the local and Lite ranked-read revocation cases
passed together in 41.83 seconds (report `28b37a58e25a`). The first
account rotation run stopped at an unfinished Raft secondary index
publication. The fixture now crashes all three owners, recovers their
accounts and rows without bootstrap credentials and drains the writers
before rotation. A stopped audit still refuses an unfinished file
and must leave it untouched. All 910 rotation and migration probe
checks passed (log `8a52ba0de1ec`).

The new run passed on Raft and QuePaxa in 76.31 seconds, with two
encrypted APFS remounts (report `55d75efa53a2`). Each backend verified
four directories on each of three voters, using primary, metadata and
independent account keys respectively. Each voter recovered the same
account with the old primary key withheld. This checks those disks,
without granting permission to retire a key across the fleet.

### Writer recovery and stalled statement reads after #2352

The [Go sources](../../go/pkg/sources) suite passed 1,432 tests including
subtests and skipped 30 in 118.18 seconds (log `46bb55b30304`). The
operation and plan schemas passed 19 checks (log `abc9103315b7`).

CLI `016167cd0a44` passed all five managed grant cases in 302.04 seconds
(report `773b150e2410`). The earlier 83-case replica run passed 73 and
failed ten in 8,665.50 seconds (log `5f3508e8c57b`). That run started
before the changes to frozen checkpoints, ordered statements, split
deadlines and rotation. Focused reruns establish only the cases listed
here. The full replica suite still needs one passing run.

On the stripped Debug build at `7628c8972f`, all 131 build steps and
12 standalone restore tests passed (log `ca1067c96452`). The bootstrap
test now resumes the same pinned import when staging yields, before
exposing the destination. Both rejection of independent imports after
activation and cancellation of a held import remain mandatory.
CLI `89e7e108f48d` and library `eb0d6c2d2e24` matched across the build
host and local test host.

| Workload on CLI `89e7e108f48d` | Result | Report SHA-256 prefix |
| --- | --- | --- |
| Hot standby document and relational migrations | Both passed in 205.74 s | `6b991032dc61` |
| QuePaxa mixed-index volume loss and cold replacement | Passed in 386.62 s | `bcf1b9aa56b6` |
| Raft and QuePaxa generated-index replacement, plus one- and two-shard Raft outage | All four passed in 206.96 s | `002bdc6843ba` |

After replacing a voter, read the original data with quorum on both
cold owners before the next write. The Raft fixture now uses distinct
IDs and observes every row after an uncertain append. It may retry an
explicit rejection before commit. The 58 offline checks for setup,
readback, publication and shared deadlines passed (log `83d28ed19f7c`).

The sparse QuePaxa case on this CLI still returned HTTP 504 during
the ordered read after inserting generated rows, before merging ranges.
The final admission attempt reported 48 fence misses, including 35
unavailable prefixes. These counts cannot distinguish a busy replica
from an unapplied prefix. Keep the original read floor and deadline
when testing a fresh admission. The release runner now requires that
regression. The 2,370 offline transport and release tests passed
(log `0b1ee2c3ebfd`). The engine change needs a separate native run.

The earlier controller run passed 3,123 tests (log `55150090cbce`).
After adding publication checks to the stopped-voter plan and each
resumed batch, 629 voter and recovery tests passed (log `47a4f857d2dc`).
The controller reuses its pinned inventory. Only the native writer may
finish a pending index publication. The relational fixture checks the
crash image, reopens and drains that voter, then proves the surviving
quorum can still read the rows before planning rewrap.

### January 1 UTC ownership and local recovery

On CLI `89e7e108f48d` and library `eb0d6c2d2e24` the following runs
used disposable encrypted APFS images or loopback networking. The
elapsed times describe correctness checks on a shared host.

| Workload | Result | SHA-256 prefix |
| --- | --- | --- |
| Raft document and relational migrations | Both passed in 803.49 s | `97cb85286094` |
| QuePaxa document and relational migrations | Relational passed. Document failed on connection reuse after rollback | Log `a656cef39b17` |
| Indexed archive, secondary rotation and independent retained and live volumes | Three contract checks and all three remount tests passed in 734.65 s | Log `967dc5468e61` |
| Raft and QuePaxa data account rotation | Both passed in 67.26 s | `06ede1dd008a` |
| Raft mixed split, cold restart and rejoin | Passed in 131.25 s | `7250c18c4b52` |
| Cluster relay | Passed in 87.27 s | `170601290f86` |
| QuePaxa restore with worker replacement, quorum loss and separate three- and five-voter rosters | All four passed in 126.16 s | `e02060019a54` |

The QuePaxa document reader saw the original rows during handoff and
the replacement saw the new rows. The next SELECT on the original
connection returned SQLSTATE `40003` after ROLLBACK. Preserve that
failure and never replay an unconfirmed command. The change in
`387fec00b8` keeps the execution lock from read retirement until the
connection detaches. The coordinator checks the registry and transaction
before reusing the lock. `edf5ec36fb` bounds the wait for the mutation
lock and durable write after a disconnect. Both changes need native and
packaged verification.

The first split run stopped at the new publication preflight. Its
fixture still expected the later journal decoder to reject the file.
The fixture now checks the exact staged path, the original index and
both unfinished writes before reopening the native writer. All 78
mixed-index fixture and replication coverage checks passed (log
`727580a52b66`). The offline provider and lifecycle run passed 3,691
tests and 345 subtests (log `aedc806c75e0`). Its three skipped volume
cases ran separately on real disposable mounts above.

After registering the portable-copy helper and the disposable rewrap
writes, all 9,425 checks in the architecture and recovery run passed in
615.72 s (log `68e1e3dda825`). This run began before the two SQL cleanup
requirements were added to the release contract. With those
requirements in place, all 2,370 offline release and
transport tests passed (log `6d6f9665ee38`). The additional CI selection
passed all 294 fixture cases with process creation and network activity
blocked. The CI step selects these tests independently of the live
drills.

### January 1 UTC backup admission and restart boundaries

CLI `89e7e108f48d` passed all six local signed backup admission and
signer tests in 680.55 s (report `a70bd5169c07`). The separate native
archive run passed three of four cases (log `36283c1ab813`). The two
cold rotations and the empty-middle archive passed. The populated
QuePaxa case returned HTTP 500 during cohort admission. The client
could not confirm the outcome. That run did not capture the wire reply.

The metadata client had allowed 79 bytes for an 80-byte refusal.
`48bd972ac8` reserves space for the full reply and keeps the original
success limit. `6c848a3fe8` reports an unresolved backup write as
non-retryable. The diagnostic fixture now records only the error
categories written during the current request. These changes need
a rebuilt CLI run to assess the original failure.

The release, lifecycle and transport checks passed 2,854 cases (log
`67951c8a8b84`), including resume at each of nine drill boundaries.
The [resume guide](../../zig/ENCRYPTION.md#resume-a-local-release-run)
covers the digest and age requirements. A checkpoint cannot qualify a
release. The subsequent managed checkpoint update requires replay of
the approved conversion index and audits retained document transfers
while voters are down. The 165 focused checks (log `faccc3ba29eb`)
and all 303 offline CI cases (log `787219a6e964`) passed. Packaged
cold recovery remains a separate check.

The separate encrypted-volume authorization run on the same CLI passed
28 of 29 cases in 1,548.49 s (log `9221d8095165`). The SQL context
source on an existing document did not produce a visible result within
60 s. The HTTP 503 in the log does not establish the worker outcome.
`7d72abe238` keeps the read deadline, stops on the first denial and
records only status and counts for a stalled publication. All 14
focused fixture checks passed (log `b872f29d84fd`).

With all eight backup admission results required, 742 release and
checkpoint checks passed (log `97c6d604d8e0`). The 100 CI selectors
ran 313 tests with network and subprocess launches blocked (log
`d781037abda8`). Retained receipts, checkpoint archives, standby
rewrap and voter recovery passed 555 checks and 31 subtests (log
`a56b7b49defe`). The operation and plan schemas passed 19 checks
in the locked scripts environment (log `b462a26fdf47`).

### January 1 UTC delivery, ownership and restore checks

The two native invocations for CLI `89e7e108f48d` completed all 1,686
and 43 build steps. Across 148 test-runner summaries, 9,781 tests
passed, 13 skipped and none failed or leaked (log `5e1829f982b9`).
The new release contract rejected this older log. It contained 273 of
276 required names and lacked the two catalog delivery tests and one
backup cancellation test.

The separate SQL-derived document backfill passed on that CLI in
72.08 s (report `a450c09d9849`). The first SQL owner run passed 25
of 33 cases (log `50a9aecfeb6b`). One Raft owner had already published
before the simulated crash. QuePaxa reported an ambiguous compare
and a temporarily unavailable catalog. Five Raft cases stopped before
the restore because the fixture dropped snapshot response headers.

The fixture holds publication through the signed owner boot change,
preserves paged snapshot receipts and retries the same QuePaxa voter
only on an explicit authority refusal. The client reserves time for
the catalog reply inside the original deadline. An ambiguous write
still stops the caller. All 45 focused fixture checks passed (log
`9d87d57a528c`), as did 323 offline CI cases with process launches and
networking disabled (log `a8d95679abff`).

The release runner now checks its enrollment executable before starting
the first drill. All 769 selected progress and release tests passed
(log `32a8bb9b3b62`). The archive auditor can impose independent minimum
workload and maximum memory limits. All 365 tests passed (log
`132746f9d3c4`). A 96-row report passed a 256 KiB minimum and failed
the 2 GiB minimum. That run verified only the audit.

After the proxy change all four restore succession cases passed in
215.13 s (report `ac395de8461a`). The separate primary key check passed
in 23.90 s (report `8e1293d45d2e`). Both used CLI `89e7e108f48d`.

The next focused build at `b8b68925e6` passed all 256 steps and 827
tests, including all eight named backup admission checks (log
`b7e141f135ba`). The stripped Debug CLI has digest `c34519d4a1b9`
and the library remains `eb0d6c2d2e24`. This package predates the
catalog response budget change in `3cc4e6ed55`.

Checkpointed release runs now bind the top-level recovery, consensus,
E2E and driver modules plus the E2E project settings. A replaced
module starts a new qualification even if it has the same contents.
Adding or removing a fixture during a drill leaves the last verified
checkpoint intact. All 809 selected release, checkpoint and transport
cases passed (log `0c7a6abfdb53`).

### January 1 UTC QuePaxa handoff and recovery measurements

CLI `c34519d4a1b9` passed the QuePaxa document migration in 532.77 s
(report `0fde5b1351b2`) and the sparse merge and rejoin in 114.02 s
(report `bf64dd7fd01a`). These targeted runs checked the read after
rollback and the ordered statement before merge. Both used encrypted
APFS and stayed on QuePaxa throughout.

After the catalog deadline change in `3cc4e6ed55`, the focused stripped
Debug build passed all 155 steps and 172 tests (log `9794c2d052d7`).
All eight admission tests passed again. The CLI digest changed to
`0ce9c100631c` and the library digest remained `eb0d6c2d2e24`.

The tenant recovery fixture now keeps the enrolled data listener
across metadata elections. It rechecks leadership, the installed table
and the original gateway identity after each voter restart. All 339
offline CI cases passed with network and process creation disabled
(log `ac74a6e8441a`). All 390 benchmark tests passed (log
`da56a760e462`), including per-reader checks of rate, latency and
populated text segments.

On `0ce9c100631c`, the populated QuePaxa native archive and both
rotation tests passed. The empty-middle case stopped at store-root
enrollment with HTTP 503 (log `4d76870b2608`). The fixture now recognizes
a refusal before submission, limits diagnostics to the outcome class
and response size, and checks the full enrolled identity after a lost
reply. Unknown outcomes permit status checks only. New tests also cover
the publication read deadline after foreign key creation.

### January 1 UTC replica and tenant evidence after #2340

Merge `400405de22` included [#2340](https://github.com/antflydb/antfly/pull/2340).
Commit `60549be576` enabled all four QuePaxa queue tests in the mounted
suite. The release runner now requires nine more named tests across
both consensus engines. The [tenant verifier](../../scripts/recovery/tenant_qualification.py)
checks five pinned reports from one CLI and Go probe, including the
independent source denials, per-generation observations and remounts.
All 1,084 selected tenant, checkpoint, ladder and release tests passed
(log `d3e50e2b9a07`). All 365 offline CI cases passed without launching
a process or opening a network connection (log `982ebb309d79`).
These checks exercise the verifier. A live tenant suite still requires
the five full runs on the same builds.

### January 1 UTC generation admission and SDK checks

After [#2355](https://github.com/antflydb/antfly/pull/2355), the generation
queue checks the read grant on entry, while waiting and on handoff. A
revocation returns its own error and frees the slot. A canceled research
request stops before returning a partial checkpoint. The individual
researcher deadline tests still require resumable work.

| Package or input | What passed | Evidence |
| --- | --- | --- |
| CLI `0ce9c100631c` | The four owner cases that failed in a 29/33 run passed on new clusters in 142.96 s. The failed empty-middle archive case passed in 30.85 s. | Owner log `7ee6d181a6ab`, targeted reports `61573b299b74` and `95fcf4e99c79` |
| `60549be576`, CLI `712570ccae2d`, library `d7d543532fc1` | 320 build steps, 1,334 named test executions and all 47 shard HTTP tests in aggregate. All four native archive cases passed together in 174.31 s. | Build `4108f97d0ddc`, archive `db9dbb476a8e` |
| `73e30cd8ba` with CLI `712570ccae2d` and library `d7d543532fc1` | 9,520 architecture, lifecycle and recovery tests in 389.53 s. The separate CI run passed 368 cases without network or subprocess access. | Logs `6f9391b08150` and `b2a420802053` |
| `73e30cd8ba`, CLI `83bf18629f8b`, library `36a9519d03b5` | All 82 focused tests and the OpenAPI check. The verifier found all eleven selected vote-repair, generation, research and checkpoint results by name. | Build `7973ae1ac9f8` |
| SDKs at `c423d894c5` | 23 Go tests, 193 Python tests, 182 TypeScript tests, TypeScript type checking and the Rust error-code round trip. A retryable model refusal requires an explicit pre-submission error. The clients did not resubmit requests. | Logs `cb8cd7e3d816`, `79c4517f6796`, `2e52a7e8c399` and `081fd5e5a4fb` |

Two owner failures involved local socket exhaustion. The other two
were a publication timeout and a delete returning cancellation instead
of SQLSTATE `23503`. The acceptance check still requires `23503`.
The earlier HTTP aggregate lacked a named vote-repair result, so it
cannot satisfy the current gate. Both QuePaxa HTTP targets now emit
individual outcomes. Keep the combined release report bound to a single
binary and component log.

### Earlier checkpoint

PR #2289 merged checkpoint `98a505915b` into main at `a41203f0dc` by
admin override while checks were outstanding. The merge and checkpoint
have identical file trees. The earlier evidence below remains scoped to
the builds it names.

**Supported recovery scope.** Keep the consensus backend fixed. Raft
and QuePaxa each have their own replacement, rejoin, backup, restore
and rotation cases. There is no supported transition between them.
Historical archive interoperability experiments and native return
benchmarks below are excluded from release qualification. Retained
files from those experiments still count toward key retirement.

## Acceptance criteria

The [storage and authorization checks](#december-30-utc-storage-and-authorization-checks),
[lifecycle and query results](#december-30-utc-lifecycle-and-query-planning)
and [statement and recovery results](#december-30-utc-statement-proofs-and-retained-recovery)
identify the builds tested. Earlier results stay attached to those builds.

### Current qualification requirements

The [release runner](../../scripts/recovery/encryption_release.py) requires
every named result in the [qualification contract](../../scripts/recovery/encryption_qualification.py)
and all fourteen packaged drills. The last two verify local storage recovery
and six mounted volume replacements. Earlier twelve-drill runs omit both.
The ten-drill runs also omit voter and managed SQL checks. The query builder must
recheck the original grant before returning a buffered reply, including
an overload response. Distance bounds must survive worker transport.
Five other agent checks cover revocation, queue cancellation, prior
submission, producer changes and research cancellation after a provider
refusal. Nine checks added after #2340 cover HTTP vote repair, retained
prefixes, queued writes, committed WAL replacements, coordinator retries
and canceled catalog polling.
Eight backup admission checks cover explicit metadata refusals,
unresolved write outcomes, owner seals and exact recovery after a lost
reply. The SQL checks
include native read retirement under the original execution lease and
the bounded connection edit after a disconnect. The statement tests
cover both a single transient miss and a stalled prefix that requires a
new admission. A denial on that admission must release all earlier pins.
The ladder records the installed CLI's SHA-256 on the last line of
the native log.
Both qualification and audit require this digest to match the CLI.
It identifies the candidate used in the local run. It does not certify
build provenance. The standalone bootstrap must import a pinned copy
before the first table-scoped WAL is active. Once hot standby is
active, it must refuse that same independent snapshot and require a
dependency-complete cohort. The gate requires distinct results for both
phases. A failed SQL admission must release its borrowed resources,
and retiring an envelope must preserve active snapshots. The gate
also checks cancellation and timeouts for Raft split payloads
and a bounded mounted statement close through routing and apply.
The authorization checks cover principal isolation during embedding
reuse, revocation during model calls, research and tool use, stalled
output, generator disconnects
and restart of interrupted research jobs. Fourteen newly required
proof checks cover the v0.3.12 verification boundary, key enrollment,
snapshot and seed recovery, checkpoint approval and proof domains.
The engine checks include separate 4,096-range proof recovery
tests for Raft and QuePaxa, atomic SQL lock replay after encrypted restart,
bounded rollback admission, storage ownership, revocation, expiry and
managed SQL checks. The checks cover released plan
publication, owner rediscovery, voter fallback, cancellation evidence,
scoped public filters before managed aggregation, journal proof floors
for split delivery and QuePaxa, interrupted QuePaxa learner
transfers, graph filters with row grants, primary graph membership without
an unrelated text producer and active table replacement
fences. Grouped passage scoring and expansion must exclude deleted
parents. A named embedding read must pin the selected producer and
recheck its dependencies and incarnation. Graph model inputs must come
from the pinned text page even after document replacement. A mixed
ranking must preserve the primary text and the selected dense or
sparse vector list on the same authorized snapshot. A field
needed only for scoring must be removed before traversal. The gates
also cover voter journal and checkpoint publication,
rewrap cleanup, graph denials at cutover, canceled point reads and
native restore evidence across cold reopen. Five promotion checks
require the promoted primary to preserve its log through two restarts and
a key rewrap, refuse a substituted slot store, reject malformed ownership
records and preserve any suffix whose ownership is uncertain. A switch
without a progress receipt must prevent adoption until a cold reopen
reconciles the two logs. The other standby checks cover the seed parent,
paired generation collection after interruption, outbox identity,
retention of acknowledged client receipts and a final primary check
before releasing results. QuePaxa enrollment must verify the cut and
publish independent directory keys. Four Raft tests cover a draining voter whose
last reported applied position can still be checked against the mounted
statement, compacted boundary and exact learner entry. The MCP
restore check requires a supplied manifest digest to reach restore
admission and rejects conflicting policies. Every surviving peer and the learner must still answer a fresh decoder probe. A ranked
read that receives a temporary index readiness error may select another
voter only before publication, under its original read and permission
fences. Three native restore tests cover release of the encoded buffer,
allocation failure during repair and an interrupted digest-checked copy.

The [compacted catalog drill](../../zig/e2e/antfly/test_catalog_rebuild_recovery.py)
requires both rolling catalog rotation and encrypted voter replacement.
Check the three cold receipts, the replacement disk remount, and quorum
reads with each survivor separately. A mounted-only result cannot stand
in for the replacement disk remount.

The last two release drills check all 45 encrypted Raft and 50 encrypted
QuePaxa derived access cases. The checks include the storage receipt
for every case, the expected sequence of allowed and denied requests
and the two QuePaxa statement-grant receipts. The protected index,
statement paging and key retirement fixtures use the same primary,
journal and snapshot settings from the [voter adapter](../../zig/e2e/antfly/encryption_qualification.py).
The [controller tests](../../scripts/test_operation_replica.py) also
exercise lost restore submission replies, pause and resume during a
paginated reconciliation, and rejection of a job seen before dispatch.

The scale fixture bounds preparation validation to 256 KiB of
scratch at 4,096 ranges. This limit applies to checking for duplicate
groups and storage domains. The encoded commands, proof pages and retained
signatures have separate budgets.

The release checks also require recovery of an open read lock after a
lost cancellation reply, snapshot identity checks through publication,
shared encrypted embedding reads after a cold open, managed checkpoint
cancellation and a cold reopen with the selected Lite recipient. Mandatory
row predicates and private reranker inputs must be included when admitting
the final search plan.

The release runner and CI both use `sql-protected-plan-test`. The SQL
checks cover per-alias admission, mixed joins, ordering and grouping,
public filters before decryption, and memory costs for encrypted spill.
A late scalar projection must keep the selected row order when it joins
on private values, including after LIMIT and OFFSET.
The managed execution check requires an allowance for private comparison
keys even when a set operation or subquery hides the compared columns.
A successful compile or a skipped case cannot supply a passing receipt.
Each scale test reports its backend and complete command sizes in its
own test log. A missing measurement or one taken from another test fails
the release check. The [declaration check](../../scripts/ci/test_zig_scratch_policy.py)
checks the full statement ladder for stale, partial and duplicate names
before a release build. The focused Zig CI job runs the two activation
profiles independently of the release drills and checks their measured
sizes with the same parser. The release also requires encrypted vector
WAL rollover, authenticated posting recovery, and reader reuse confined
to the original storage owner.

The [six migration cases](../../scripts/recovery/encryption_qualification.py)
cross each backend with document and relational storage. The
[reader fixture](../../zig/e2e/antfly/retained_statement_qualification.py)
compares a retained read with a fresh one after the underlying rows change.
On a voter, keep one repeatable-read transaction across the handoff.
Allow up to three initial attempts only for an explicit temporary
admission refusal (HTTP 503, SQLSTATE 53300), with confirmed rollback
and close before each retry. Once the first read succeeds, a new
connection or transaction invalidates the test. A second query on the
released connection must match the new rows. On standby, resume the exact
page token across replay and rewrap, then require both sides to reject the
old token after promotion. Version 6 of the migration report requires
another rejection after a cold restart. Each fresh page must resume
through the expected rows. Persist the row digest and distinct cursor
digests from replay, rewrap and both promoted-writer reads. A document
index probe must return HTTP 200 with a complete page for the named index.

The runner validates each migration separately and checks the selected
set together. Each case must supply its own source and successor archive.
The two standby seed copies and the live directory keys and WAL controls
must all appear in the cold inventory. Both voter profiles must account
for restored stores on all voters. These checks cover local fixture
inventories. Hosted inventory and recovery permissions require separate
evidence.

### December 31 UTC managed SQL and retirement verification

The merged branch includes `origin/main` through `93b513adb6` in
`20bb69a995`. This merge changed only the Go sources module. Its
`go test -p=1 -count=1 ./...` run passed with offline dependencies.

The stripped Debug package from `f51c3d852c` used CLI `330ff341ff1e`
and library `247cbe1867f7`, with local inference disabled. The six-process
[managed range test](../../zig/e2e/antfly/test_managed_enrollment.py)
passed in 916.68 seconds on encrypted APFS. It admitted a 384 KiB plain
filter, rejected an escaped filter exceeding the wire budget, and
refused the plain request after revocation. It also checked 256 sparse
keys, mixed and composite mappings, protected projections and joins,
leader replacement, public reads after revocation and spill cleanup.

All 2,457 [retirement evidence tests](../../scripts/test_verify_key_retirement_evidence.py)
passed with that package after `ea7a7f84cc`. The controller now rechecks
exact directory listings through publication and charges retained paths
against the memory budget. Coarse timestamps cannot conceal a new
transfer or a pending archive from this check. The provider fixtures
use offline inputs.

These results precede the stricter [SQL boot and restore policy](../../zig/ENCRYPTION.md#sql-boot-and-restore-receipts)
and the grouped standby delivery checks. They do not qualify a hosted
deployment.

### December 31 UTC encrypted statement and controller checks

The release checks now cover enrolled schema and index receipts, read
ownership during publication, the managed range request limit and
cancellation during storage operations. Keep the [statement CI ladder](../../scripts/ci/zig-statement-ladder.sh)
and release checks aligned when adding a new engine requirement.

- The live QuePaxa page boundary case passed in 66.16 seconds with
  stripped Debug CLI `acbd24010bdf` from `cdcdc26907`. It exercised
  65 ranges on three voters, including all 195 enrollments. Placement
  admission now drains up to eight committed placements per request.
- With a separate encrypted controller volume, the QuePaxa document
  migration passed in 287.12 seconds using CLI `b9cf009667b6`. The test
  kept its controller identity through the data volume remount.
- Stripped Debug CLI `91950e1d59aa` and library `247cbe1867f7` passed
  16 PostgreSQL 18.7 checks, 140 Python embedded tests, 18 TypeScript
  lifecycle tests and 56 packaged recovery and inventory tests. The
  cloud cases used offline fixtures.
- The same CLI failed the 384 KiB public SQL predicate case at the
  compiled storage owner. The [updated limit](../../zig/ENCRYPTION.md#how-managed-queries-select-and-decrypt-values)
  accounts for all conditions together and bounds the complete request.
  The earlier package results do not qualify that change.

### December 31 UTC reporter recovery and retained authority

- A restart cursor, snapshot, and final retry now require the same
  enrollment as a new native reporter. The tagged v0.3.12 physical owner
  binding remains readable. It predates signed restart cursors. See
  [the upgrade boundary](../../zig/ENCRYPTION.md#standalone-reporter-recovery) for unfinished
  development builds.
- A snapshot cannot roll back the preparation of a surviving table.
  The new regression requires a refusal, then installs a snapshot with
  the exact preparation and requires a cache miss on the first new read.
- The earlier stripped macOS CLI `ebdee542127b` passed both v0.3.12
  indexed Raft upgrades with two verified APFS remounts. It and library
  `9882cbb4d701` passed 56 local packaged recovery and inventory tests
  after adding the Raft transport checks. Those runs use offline cloud
  fixtures. They do not qualify a hosted deployment or the new Zig code.
- The 3,441 offline architecture tests passed before these changes.
  The expanded release contract includes tests for admission across
  interruption, loss of a native close reply, protected result delivery
  and changing the redaction policy during scoring.

### December 31 UTC admission, paging and query coverage

The branch contains main through `ab85cadee4`. The stripped Debug package
from `6a1bdec04d` used CLI `ebdee542127b` and embedded library
`9882cbb4d701`, with local inference disabled. The native log contained
4,541 passing tests and three failures. Two transaction assertions and
one protected projection failed. This package cannot issue a release
receipt.

Both metadata profiles authenticated 4,096 ranges from three issuers,
resumed at checkpoint 66 and reopened at 75. Each used 64 proof pages.
These are wire sizes in bytes.

| Backend | Preparation | Largest page | Final activation |
| --- | ---: | ---: | ---: |
| Raft | 1,041,867 | 462,083 | 1,278,074 |
| QuePaxa | 1,792,801 | 462,083 | 1,278,074 |

In the live 65-range fixture, Raft served the read in 188 seconds.
QuePaxa reached durable preparation but exceeded the observation deadline
during installation. Verify the indexed placement check and bounded
busy retries in `a39dbc37e5`, and the revalidated catalog projection in
`a4e484a8c6`. A confirmed busy voter may retry within the original
deadline. A term change discards the batch of in-memory receipts.

A separate QuePaxa document migration reached replacement and rollback.
The first fresh read on the same connection reported an unknown outcome
during session cleanup. Recheck the full path with `8987c76eb6`. Require
the completed command and fresh result before treating a replacement as
qualified. Opening a new connection cannot satisfy that assertion.

The library matched the 288 projection comparisons and 574 mixed-storage
comparisons. It denied all 288 revoked grants and all 288 missing decrypt
roles. Separate OFFSET and percentile probes reproduced missing projected
values and incorrect correlated results. Recheck those with `1c9adac5da`
and `55249b0102`. The 3,431 offline architecture and recovery checks passed
before the additional release gates. They do not certify the native package.

On the prior package `796d07a7f1ba`, both hot standby migrations, both
Raft migrations and QuePaxa relational migration passed individually.
The four encrypted statement recovery cases, 22 key retirement cases,
116 embedded tests and 16 PostgreSQL 18 compatibility tests also passed.
The released v0.3.10 and v0.3.12 Raft fixtures each passed four rolling
cases. Re-run the complete same-build matrix before promoting any package.

### December 31 UTC statement ownership and upgrades

The stripped Debug build of `8bf7f506de` used CLI `796d07a7f1ba` and
embedded library `6277e1b368d0`. Both 4,096-range metadata tests
passed with 64 pages per backend. Each largest page used 462,083 wire
bytes. The final activation used 1,278,074 bytes. The Raft and QuePaxa
fixtures both resumed from checkpoint index 66 and reopened at 75.
Three other component tests failed on that build, so it cannot issue a
release receipt.

The [live first-read check](../../zig/ENCRYPTION.md#verify-statement-proof-paging)
covers 65 ranges. On CLI `cad6fa613c04` Raft passed in 145 seconds.
QuePaxa returned a committed creation and then timed out before readiness
on both of these CLIs. The metadata worker reported
`InvalidTimelineOwner` during capture. Recheck the full fixture against
the bounded discovery and publication retries in `eb95357b27`.
Neither the 4,096-range storage test nor the successful Raft read
establishes live QuePaxa readiness.

The [released Raft fixture](../../zig/e2e/antfly/test_backup_restore.py)
now waits for all six target ranges on all three voters before stopping
the released metadata process. Placements can grow while the worker
provisions the targets. Once observed, no assignment may disappear and
the plan must remain identical. With the revised fixture and CLI
`796d07a7f1ba`, both portable and native recovery passed from v0.3.10
and v0.3.12. The separate Raft document migration passed its 20 checks
including replacement, rejoin, cold remount, retained reads and key
retirement in 394 seconds.

The same library matched 574 mixed-storage SQL comparisons with explicit
null ordering. The earlier managed projection behavior remains a release
blocker for this library. Of 288 authorized queries, 260 matched, 18
rejected a correlated subquery and 10 returned a different order.
The 288 stale grants and 288 requests without a decrypt role were
denied. Recheck all three modes with the
[projection and revocation matrix](../../py/packages/embedded/tests/test_protected_tables.py).

### December 31 UTC release checks after #2336

The branch includes main through `ab85cadee4`. The candidate must
pass these additional checks before its package can issue a release
receipt.

- A learner request must preserve the unacknowledged suffix and
  avoid a second encrypted image at the same applied position, including
  during publication or a change in leader.
- A lagging released Raft voter must recover the same committed,
  sealed restore reservation as the other voters.
- A read-only vector refresh keeps its original storage owner. A rejected
  delta or base must release the new generation.
- The storage owner must keep its borrow through final reply encoding.
  Evaluated pages and provider calls must respect cancellation during
  revalidation. Nested DISTINCT keys, set membership and EXISTS after
  grouping or pagination need their original relation's grants.

The earlier package from `533380703c` passed both remote revocation cases
together in 167.86 s, five encrypted peer recovery cases in 431.86 s,
seven loopback peer TLS cases in 401.60 s and six volume cases in 883.65 s.
The two document migration cases and both v0.3.12 Raft restore jobs
failed in other runs. A QuePaxa retry completed checkpoint verification,
replacement and rejoin comparisons, then returned SQLSTATE 57014 after
rollback. Its original connection must still complete the fresh read.
Separate checks on those builds cannot clear the combined release gate.

### December 31 UTC managed reads and interrupted restores

The stripped Debug CLI from `a716bcf6b8` has SHA-256
`cad6fa613c04b758c91cc57885a8e6688437e8197009f3dcd6c5cbf90ad67c08`.
Its embedded library has SHA-256
`2fc332d02f2cfee6e03e6a4a2e43432918972a99c2c22157c1e8912432619dd2`.
The [clustered managed range test](../../zig/e2e/antfly/test_managed_enrollment.py)
passed in 1,156.92 s. It recorded all nine checks, including the
256-key sparse plan, leader failover, joint grants, revocation with a
surviving public read and spill cleanup.

Six packaged restore tests passed in 10.05 s. They exercised recovery
after lost publication and grant renewal, archive restore and cold
reads of projected documents and columns. Four two-directory rotation
and rewrap cases passed in 265.57 s. Two packaged kind control tests
passed separately. These checks do not start Kubernetes.

A separate embedded query ordered by public ID returned `b` before `a`
on this build. Its correlated count used a protected comparison key.
The runtime chose the selected input for the hash build. The
[ordering regression](../../py/packages/embedded/tests/test_protected_tables.py)
checks the fix on a new build, including page boundaries and revocation.

### December 31 UTC ordered proof recovery and standby upgrades

Merge `56c00ca33e` includes #2334. Its stripped Debug build, with local
inference disabled, passed 51 frontier cases and both 4,096-range tests.
The [activation verifier](../../scripts/recovery/encryption_release.py)
checked each backend's command sizes and applied positions independently.
The combined log has SHA-256 `09a4780aa5ede5233255b934998ef389475a9da4cade96640e81dec18cb1889a`.

| Ordered catalog | PREPARE bytes | Largest page command | ACTIVATE bytes | Partial snapshot bytes |
| --- | ---: | ---: | ---: | ---: |
| Raft | 1,041,867 | 462,083 | 1,278,074 | 32,014,531 |
| QuePaxa | 1,792,801 | 462,083 | 1,278,074 | 37,908,579 |

Both profiles used three issuers and 64 evidence pages. They installed
a checkpoint at position 66 into a separate encrypted directory, resumed
the last page, and reopened at 75. Each command must fit the 4 MiB frame.
The checkpoint holds the staged evidence across many commands and uses
the backend's own snapshot transport. This check exercises the ordered
apply and install interfaces. Networked voter replacement requires a
separate cluster run.

The following results use the earlier stripped package from `533380703c`,
CLI SHA-256 `5e1be6c5c9ba0e236ff84abbb8fa685bce8fb055c9be57c8f7b2b16b00c24978`.

| Local check | Result |
| --- | --- |
| Released v0.3.10 and v0.3.12 hot-standby upgrades | Both document and relational cases passed on each release in 36.88 s and 34.51 s respectively. |
| Current hot-standby migration | Both storage modes passed in 167.52 s. |
| Hot-standby statement grants | Retained page, revocation and promotion passed in 41.53 s. |
| Remote document and SQL revocation | Raft passed. QuePaxa passed a separate run in 99.62 s after the combined run timed out during enrollment. |
| Offline recovery with CLI and embedded library | 4,433 cases and 327 subtests passed. |

The [promotion check](../../zig/e2e/antfly/test_replication_conformance.py)
verifies the acknowledged prefix before restart and the final position
frozen by the primary fence. It requires the standby to apply that entire
prefix and both nodes to report the same fence before promotion.
The exact next position belongs to the new timeline. A write committed
during restart can advance the final position beyond the earlier sample.

The earlier component batch passed 3,519 tests and failed one deterministic
merge test. That batch cannot issue a release receipt. Current component
and package results must be recorded independently.

### December 31 UTC integration of QuePaxa and statement qualification

Merge `2b1b2f75e4` includes main through `939f4a9085` and the draft
through `906aee8ba9`. The architecture and recovery rerun passed
3,089 checks. An additional backup reader admission check passed
separately. Lint and formatting passed on 238 Python files. These
results do not establish compiled or end-to-end qualification.

The earlier component build at `ac3d2b1de9` exercised 4,096-range cold
checkpoint recovery on Raft and QuePaxa. Both used 64 proof pages,
at most 462,073 bytes per page and a 1,278,064-byte compact command.
That build failed elsewhere. The follow-up removes a second acquisition
of the graph apply lock, updates restore and registry fixtures and
exercises both catalog and local authority during post-merge cleanup.

The prior encrypted document drill left a Raft learner behind the
promotion position. Compaction now keeps the unacknowledged suffix.
The leader rechecks learner progress at promotion. The prior Raft
lost-volume drill returned an ambiguous backup outcome. Recovery now
checks the original installation and current voter evidence before
admitting a backup with an offline voter. Repeat both drills on the
same candidate before counting either fix as qualified. Keep the
QuePaxa and hot standby evidence separate.

### December 31 UTC before the QuePaxa follow-up merge

The 3,123 architecture and recovery checks passed before the change to
parse each Zig file once in the I/O audit. The revised audit matched
the existing inventory. The first version 4 QuePaxa run passed relational
migration. In the document case the fresh and held readers matched their
expected rows, but connection reuse after rollback returned SQLSTATE
`40003`. Cleanup then returned `25001`. Neither operation was replayed.
No migration report was issued.

The subsequent stripped Debug component run passed 875 of 875 steps.
Its 58 test summaries reported 3,431 passes with no failures, skips or
leaks. This run predates the released restore publication change, the
revised voter admission window and the merged SQL completion changes.
It includes 49 of the 50 required engine checks. The component log
SHA-256 is `38ed7a4b3b9742179697f8a0058dc8b0df40da9e7aec6acfdc1ed19558d976b8`.
All 16 managed SQL plans passed against library
`349b813bfe62aef948e4b26ad5a17a1052e6b30bc1d9429139ee952bf0e8f3a5`.
On 257 rows the two matching aggregate plans each opened two protected
cells and the miss opened none. The original shared filter and miss
opened 257 cells each. These counts measure decryption work in Debug.

### December 31 UTC follow-up on the merged tree

The stripped Debug build corresponding to `55ed6917f2` passed 818 of
818 build steps. Its 53 summaries reported 3,106 test passes and no
failures, skips or leaks. All 44 engine checks selected at that revision
passed. The log covered 543 of the 746 statement ladder entries. It is
a focused component result.

| Input or artifact | SHA-256 |
| --- | --- |
| Source manifest, 7,317 entries | `80a3de40eee35b0bb0a91daef5ae2b8248b4de86da7e66209db3898a9e21d449` |
| Component log | `f18b2264d31eedcece8b06821fb343f05b539580c65aa2e8e33fe4291fe9c2e0` |
| CLI | `b6e6fd4d8635d1e7ca296dc7867ab4343ed0d8ef3b042eb75d74f79e8831d317` |
| Embedded library | `063788371b2cfb4931e6d9da01744869187dd54ae0595ad6d25d170b60fb4e55` |

The first migration run passed the two relational voter cases and both
hot standby cases. The Raft document audit found an unfinished vector
publication after the forced stop. The QuePaxa document drill observed
a different learner cut on retry. The runner stopped before the packaged
authorization checks. That attempt supplies no release receipt.

The two document reruns passed in 860.46 seconds using the same CLI.
They verified recovery after a hard stop and checked each closed directory
after the storage owner had recovered and drained its writes. The Raft
case reconciled 60 restored stores and 589 retirement copies. The QuePaxa
case reconciled 87 stores and 754 copies. Both checked all three local
index groups, 14 incoming stores, voter replacement, rejoin and volume
remounts. The document reruns predate the required learner receipt in
version 4 of the migration evidence. Results from separate attempts
cannot be combined into a release report.

Both retirement quorum cases passed in 28.11 seconds. The managed rotation
checks passed for Raft and QuePaxa on encrypted APFS in 570.38 seconds.
All three voters in each cluster applied through at least position 72
after recovering the prefix at 10. The rotation report SHA-256 is
`ec0acd80d04550ee0ecd30857872cca6fa592b2d63394dc336b6f588fe7aab80`.

In separate checks the earlier diagnostic CLI `6dd53920e542` passed the
released v0.3.12 standby upgrade and four statement recovery cases.
Two of the three managed SQL cases passed. The range join stopped after
a leader change, and both v0.3.12 Raft restore jobs waited at publication.
Keep those failures separate from the results for later builds.

### December 31 UTC checks after the JSON wire merge

On macOS arm64 the stripped Debug build passed 783 build steps. Its 50
test summaries reported 2,531 passes with no failures, leaks or skips.
The package and component log have the following SHA-256 digests.

| Input or artifact | SHA-256 |
| --- | --- |
| Source manifest, 7,317 entries | `10799284f413a6a727e20e46f54534c8727a5645f35c3722d2115135eba55832` |
| Component log | `3d8877d3116d4ee3646b4d6f7570e8adc9c3c8bbfb49240251f1b20a4dbeac68` |
| CLI | `3b5e1aa548657497961873c8f8296cdd577743746211d46457dc1c415c23fc1b` |
| Embedded library | `29cafb968db44b77a1cd2dcbe516ec9d5c503796c2b90a2be8bd53de3b4cd705` |

This build used `-Dstrip=true -Dlocal-inference=false -Dmetal=false
-Dcuda=false -j1`. It passed the 42 engine assertions then selected.
The SQL lock tests reopened an encrypted store, checked the exact
outcome of an admitted denial and verified that lock controls left row
clocks unchanged. The Raft activation case measured a 1,041,867-byte
PREPARE, a 462,083-byte framed page and a 1,278,074-byte ACTIVATE.
The partial snapshot occupied 32,014,455 bytes after 63 of 64 pages.
On this CLI both [remote document checks](../../zig/e2e/antfly/test_remote_document_revocation.py)
passed. The packaged recovery and retirement suites passed 4,433 tests
and 327 subtests, and 116 embedded archive, KMS, file and concurrency
checks passed. The PostgreSQL 18 comparison passed all 16 cases after the
test host regained its required disk headroom. The separate document
migration run passed on QuePaxa. The Raft sender stopped during voter
replacement with `ReplicaPersistenceBusy`, so that run cannot establish
the complete matrix.

A subsequent diagnostic build (`6dd53920e542`, library `063788371b2c`)
passed the [two 4,096-range recovery tests](../design/statement-visibility.md#bounded-statement-proofs)
and both cold session continuity cases. On 257 rows with 1,024-byte
values, all 12 managed SQL checks passed. Shared and lateral public reads
opened zero private cells. Reading the shared private expression opened
257 cells once across both references. These are correctness counts.
The overall build failed on test keyring cleanup, stale completion
fixtures and the managed join fixture. Its log cannot supply a release
receipt.

The same diagnostic CLI passed the [local peer TLS suite](../../zig/e2e/antfly/test_post_quantum_ingress.py)
in 370 seconds. Seven cases covered Raft metadata checkpoints and agents,
the Raft data group with a separate issuer, and cold and rolling changes
for both voter protocols. Five of these scenarios also ran under
`encrypted-peer-recovery` with separate peer and remount evidence in 542
seconds. Both session expiry cases passed in 344 seconds. These results
cover loopback peers only.

The [archive measurement checks](../../zig/ENCRYPTION.md#check-saved-export-and-cold-restore-measurements)
passed 368 tests with the same embedded library. Separately, two encrypted
APFS fixtures passed cold restore and offline report verification after
detachment. One held 48 rows in each of two tables. The other held 193
rows with text, dense, sparse and graph data. Both reported zero restore
and cold-reader retries. These Debug runs checked measurements and
inventory. Use a stripped ReleaseFast package for timings.

The [saved report audit](../../zig/ENCRYPTION.md#recheck-an-existing-local-release-report)
checks the independent report digest against the candidate, component
log and enrollment driver. Replay preserves the original evidence window.
It rejects a partial drill, overlapping observations, changed inputs or
an out-of-date report.

The [replicated operation capabilities](../../scripts/encryption_operation.py)
declare the required recovery step for each route. Checkpoint creation
and replay enforce that requirement even if a publication omits it.
Rotation verifies the stopped store in a separate turn before admitting
a restarted voter. The focused controller and adapter tests passed 470
cases. The 11 schema tests also passed. These are offline checks.

### Earlier regression checks

The combined architecture, fixture and release checks passed 2,905
cases at `f0ec910f57`. After adding the SQL requirements, all 73 focused
release checks passed. The reader fixture also passed on the earlier stripped
Debug CLI `70d0909bfa58` for Raft relational storage. The retained
reader returned the original four rows through rewrap. Across replacement
and rejoin it kept five rows while the new reader saw eight. Rollback
and reuse of the connection returned the same eight as the fresh read.
This fixture check predates the merged package.

On that same CLI, both hot-standby workloads passed after detaching and
remounting the APFS volume with both processes stopped. The run verified
two remounts on arm64, Darwin 27.0.0, in 142.56 seconds. Each promoted
writer reopened without its upstream, returned the original acknowledgement
for a retry and preserved the fence. The release runner now requires a
verified remount for each of the six migration cases. It checks the volume
profile, kernel and architecture across migration, takeover and promotion.

The offline controller tests passed 6,959 cases. Provider and inventory
tests passed 3,631 cases and 293 subtests. These runs skipped 63 and 11
cases respectively that require installed binaries. The operation plan
and checkpoint schemas passed eight and eleven tests respectively.
These counts exclude live provider checks.

### Engine correctness

| Area | Implemented and checked locally | Remaining verification |
| --- | --- | --- |
| Inherited storage protection | [Secondary indexes, scratch, derived artifacts and retained generations](#december-28-utc-index-protection-and-retained-generations) | Exercise the full reader lifetime below. |
| Key lifecycle | Live voter and retained-copy reconciliation, including detached disks and backup versions | Verify retirement after recovery on the candidate package. |
| Authorization | Remote revocation, graph traversal, named embeddings and scan delivery | Run the integrated revocation checks on the candidate package. |
| Hybrid proofs | Three issuers across 4,096 ranges, cold recovery, split workers and escaped reply size limits | Keep the bounded proof and framing tests in the release checks. |
| Protocol validation | Backend-specific markers and statement decoder checks | Recheck linked and standalone restore with the complete roster. |

For each supported mode, hold a reader on encrypted generation A while
publishing B under a replacement key. Verify an authorized reader keeps
its original view and a revoked reader cannot deliver results. Block
reclamation while any reader holds A. Exercise close and cancellation,
then reclaim A and reopen B after restart. Before retiring the old key,
check that no retained copy still depends on it.

- [ ] Raft — verify the reader lifetime across snapshot installation and voter replacement.
- [ ] QuePaxa — verify it across interrupted checkpoint transfer and learner rejoin.
- [ ] Hot standby — verify it across replay and promotion, including fencing of stale readers.

### Release qualification

- [ ] Verify released plaintext migration, interruption and recovery with the same backend. Check rows and indexes after cold reopen.
- [ ] Run the packaged regression, native local recovery and encrypted volume replacement checks. Record exact binaries, SDK versions and compatibility limits.
- [ ] Measure encrypted indexes, queries, backup throughput and restore memory with stripped ReleaseFast builds.

The v0.3.12 mixed-version plaintext batch regression passed on
[the stripped macOS candidate](#december-30-utc-same-backend-recovery-matrix).
Keep the other roll orders, topology sizes and ingress paths separate
until each has passed.

### Hosted qualification and future work

- [ ] Before hosted rollout, verify GCP recovery with deployed identities, retained backups, KMS and volume attachment evidence. Verify hybrid TLS on every deployed hop. Keep AWS exercises offline.

Hosted evidence is independent of engine implementation status. Track
additional pgcrypto functions and broader protected query optimization
as enhancements beyond the currently documented behavior.

## Checks for the #2289 checkpoint

Use `-Dlocal-inference=false -Dstrip=true -j1` for encryption builds.
Run focused correctness checks in Debug and measure performance in ReleaseFast.

- [x] Record the [packaged CLI, shared library and recovery driver results](#results-on-the-2289-merge).
  Check live spool mount loss, offline rekey and voter replacement.
- [x] Verify the restore deadline and admitted-job receipt against the
  packaged CLI. Check encrypted snapshot transfer and interrupted publication
  on both consensus backends.
- [ ] Reconcile outstanding CI results with the Linux owner and large
  full-text qualification runs. Record the architecture and build identity
  for each result.
- [ ] Keep hosted GCP recovery and deployed hybrid TLS evidence separate
  from local drills. Keep AWS qualification offline.

### Results on the #2289 merge

On December 29 UTC, the Zig 0.17.0 macOS arm64 build of the merged
sources passed 159 steps, including 39 frozen-plan and 64 artifact
HTTP tests. The package used the stripped Debug settings above. The
export check found 177 public functions and no internal exports.
The table gives the SHA-256 prefix of each installed file. Copies used
for the local tests matched the installed files after the build.

| File | SHA-256 prefix |
| --- | --- |
| `antfly` | `1d5404a680d7` |
| `libantfly.dylib` | `614ea6117a7b` |
| `managed-raft-recovery-tests` | `30c0bdb1bb9b` |

- The driver passed all 11 replacement-control and two controlled-replica
  tests. The [mixed-index rejoin tests](../../zig/e2e/antfly/test_encrypted_mixed_rejoin.py)
  passed on encrypted APFS with Raft and QuePaxa in 77 seconds total.
  For each backend the fixture left a torn journal index and a complete
  index awaiting rename. It checked repair on writer reopen, rotated all
  three voters one at a time and verified the cold copies.
- On the same encrypted APFS volume, both [frozen checkpoint transfers](../../zig/e2e/antfly/test_backup_restore.py)
  installed on replacement voters. Raft took 239 seconds and QuePaxa took
  52 seconds. The earlier archive interoperability timings are outside
  the supported recovery matrix.
- PostgreSQL 18.7 passed the [live QuePaxa spool detach](../../zig/e2e/antfly/test_pgwire_replication.py)
  in 86 seconds. The listener reported that the spool was unavailable,
  emitted no replication data and preserved the slot across remount.
  Protected provisioning and rewrap, offline copy and rekey, and temporary
  index ownership passed in a separate 81-second run. Three further
  `pg_recvlogical` cases resumed after cold mount loss, voter replacement
  and a range merge in 78, 109 and 220 seconds respectively.
- Nine [CLI restore cases](../../zig/e2e/antfly/test_cli.py) checked
  destination policy and signed manifest identity. Three more passed
  with an exhausted deadline, a bounded pause and a late terminal
  response. Each retained the initial job receipt without resubmission.
  These twelve cases cover the checkpoint code before the detached
  follower and Lite promotion changes in PR #2300.

### Checks on draft PR #2300

On December 29 UTC, [CI on the merge](https://github.com/antflydb/antfly/commit/a41203f0dc7e8907f01ac934987f090c3551523e/checks)
initially reported failures in the SDK check below and the
[native read-session test](#read-sessions-across-the-native-boundary).
By 14:56 UTC the same revision had eight failing checks, including the
aggregate Zig check. The additional jobs were Zig x86_64, signed native
primary, Pgwire conformance, remote authentication and speech inference.
The branch refreshes the generated error list, installs xz before Nix
and checks retained directory entries on filesystems with coarse clocks.
A stripped Debug CLI (`28b4c54f604b`) passed all four remote Better Auth
cases locally on macOS arm64. The Linux CI process exited with SIGABRT.
The [worker stack comparison](#linux-sql-session-workers) below reproduced
an abort under emulation. The [native Linux arm64 run](#earlier-package-checks-before-the-snapshot-handoff)
passed all four remote tests. Native x86-64 still needs a rerun.
Local encryption tests exclude speech inference. Check CI for current results.
The Linux media cache and Apple Silicon lake matrix jobs were skipped.
The [million-chunk test](../../zig/e2e/antfly/test_artifacts.py) passed
on the earlier macOS arm64 package `b36da18c7666` in 1,406 seconds.
That result covers correctness on the named build. It cannot establish
the performance or CI status of later packages.

The [SDK job on the merge](https://github.com/antflydb/antfly/actions/runs/52479839996/job/162351507702)
stopped at the Python Lite type check. The same sources produced 843
errors and 12 warnings locally. At `36e33d8a4e` the locked Python environment
on macOS arm64 passed Ruff and Pyright with no diagnostics. The CI command
with `ANTFLY_LIBRARY=/nonexistent` passed 53 tests and skipped 1,679.
Both the source archive and the Python wheel built.

In a separate run with the checked CLI and library above, 203 Python tests
passed in 289 seconds. They covered encrypted files, protected tables and
archives, directory indexes, vector WAL, the local KMS fixture and released
plaintext upgrades. This exercised the native library from the #2289 merge.
It did not exercise a hosted KMS or a published wheel.

Both locked Rust Lite commands from [SDK CI](../../scripts/ci/check.sh)
passed with Rust 1.95.0. The installed 1.93.1 compiler passed the default
tests but was below the minimum for the locked SQLx dependency. The same
macOS library also passed 25 native tests with Rust 1.95.0, including all
five [protected storage tests](../../rs/crates/embedded/tests/protected.rs),
six SQLx tests and 14 concurrency and error handling tests.

### December 30 UTC storage and authorization checks

The following checkpoint includes `origin/main` at `977aae4178`. The
macOS arm64 Debug build used one Zig job with `-Dstrip=true`,
`-Dlocal-inference=false`, `-Dmetal=false` and `-Dcuda=false`. All
386 steps succeeded. The 23 component summaries reported 1,347 passes
with no skips, failures or leaks.

| Input or output | SHA-256 |
| --- | --- |
| Source manifest, 7,297 entries | `565dfa85139e0d062fea8443f21e0752f03bc868f8004a78001f771c1b929eb3` |
| Component log | `ad4341b756f89a76e8afa0989f4f4282a19a9767d83ecc09a731486a41f1940c` |
| CLI | `70d0909bfa584e81b4c5f76e247744e16556038343efd5c5f4816fc0e1d15dca` |
| Embedded library | `47d52788d3152b3c06233fcdea02f69417bf4f87ce6f47a9fb1e7c8de027cc8c` |

The [checkpoint rollout](../../zig/pkg/antfly/src/metadata/managed_checkpoint_rollout.zig)
tests include restarting after a partial set of votes. Publication checks
each voter's stored approval against its enrollment and the current
membership. The 4,096-placement test used three issuers and 64 pages.
The largest page occupied 462,073 bytes and the activation command
1,278,064 bytes. The partial checkpoint before the last page occupied
32,014,455 bytes. This tests paging, replay and cold recovery on this
topology. Signature size still counts against retained storage.

| Local test with these binaries | Passed | Seconds |
| --- | ---: | ---: |
| Retirement evidence with packaged inspectors | 2,371 | 164.02 |
| Restore, managed operation and fleet adapters | 217 | 345.54 |
| Recovery authority, including cold projected grants | 138 | 1.37 |
| Embedded file, archive, concurrency and loopback KMS | 116 | 224.10 |

The first five-case QuePaxa authorization run passed four cases. The
Boolean ranked case returned HTTP 503 on the setup write, before its
authorization assertions. It passed alone in 74.56 seconds with the same
binary and timeouts. A second five-case run passed on QuePaxa in
305.56 seconds. All five passed on Raft in 168.56 seconds. These
reruns did not establish the cause of the original setup failure.

This checkpoint predates the final archive output, storage lease,
nested SQL accounting and historical verifier changes. The focused
log does not cover every case in the
[release gate](../../scripts/recovery/encryption_release.py). Keep its
results separate from the full matrix and from hosted qualification.

### December 30 UTC lifecycle and query planning

The macOS arm64 Debug build from the `1812645e8c` source set used
`-Dstrip=true -Dlocal-inference=false -Dmetal=false -Dcuda=false -j1`.
It passed 193 build steps and 108 focused tests. Build inputs and
the two installed files have the following SHA-256 digests.

| Input or artifact | SHA-256 |
| --- | --- |
| Source manifest | `133f987adc3bb1b64a89fd495d565225efba4155ce87b025f90b708cf7de9d0e` |
| antfly | `28c9cf258a5a426c3997d2382db34eca98108884030d42690fc348a371d9575a` |
| libantfly.dylib | `5b0786d7f80849809b1a827ed83b7f704f91c48f6a7ee49e86656d091156a3c0` |

The following local tests used these binaries. Durations include fixture
setup and teardown. They measure correctness runs.

| Exercise | Passed | Seconds |
| --- | ---: | ---: |
| [Clustered managed SQL](../../zig/e2e/antfly/test_managed_enrollment.py) | 1 | 720.49 |
| Managed document roles and multiple fields | 2 | 104.81 |
| Replicated rotation and quorum checks | 2 | 347.83 |
| [Original six-case migration matrix](../../zig/e2e/antfly/test_encryption_qualification.py) | 6 | 853.34 |
| [Remote grant revocation and held reads](../../zig/e2e/antfly/test_remote_document_revocation.py) | 2 | 112.56 |
| Raft v0.3.12 multi-voter leader-first document upgrade | 1 | 71.61 |
| [PostgreSQL 18 pgcrypto comparisons](../../zig/e2e/antfly/test_pgcrypto.py) | 16 | 102.06 |
| Native lifecycle controller and recovery adapters | 2,342 | 292.86 |

The clustered SQL case exercised protected aliases, mixed native inputs,
256 sparse alternatives, grouped and filtered aggregates, grant revocation,
encrypted spill cleanup and leader failover. The SQL checks distinguished a
public top-one order from a residual private condition that can remove the
otherwise winning row. Each remote case held a statement across an
acknowledged update to the same key, compared it to a fresh read and checked
denials after grant changes for both storage modes. The first attempt to
intercept that update missed the outbound read. The reported run reached
the retained owner's next-page request in all four combinations.

The [controller runbook](../operations/encryption-lifecycle.md) links the
plan and report schemas. Fifteen offline conformance tests exercised the
28 advertised routes, sample plans, file and pipe input, stage transitions
and both kinds of error report. These checks validate the contract. The
adapter must still obtain fresh authority before advancing an operation.

The measured package predates the source-free migration finish API,
native batch byte and time limits, CLI document filter flag and public
projection narrowing. It does not qualify the final release package,
a hosted recovery identity or a deployed network path.

#### Managed copy limits and metadata takeover

A later stripped Debug source manifest
`d5f676347c494df7822af960c4c8b3a2948ba5dfc6b3adc1bc01f59964ff72bf`
passed 222 build steps and 130 focused tests. The CLI and shared library
used the same settings as the preceding Debug build.

| Artifact | SHA-256 |
| --- | --- |
| antfly | `2c60ac221af99b7b278eb881a52b27cf0ff07ce28d4dc4c1cb7c0bb4740f2b8e` |
| libantfly.dylib | `3b9c5e058babae6142a7ca7c7dc6df6158e5cffa7336a151abb866c9a775ffd7` |

With this library, 2,380 local controller tests passed in 260.42 seconds.
Two Python migration tests, five Go tests and three CLI cases exercised
copy limits, sealed reservations, offline completion, field rotation,
restore and a document filter. The final copy receipt permitted cold
verification and publication with the plaintext input unavailable.

All four [metadata takeover cases](../../zig/e2e/antfly/test_replica_takeover.py)
passed in 180.62 seconds on encrypted APFS. Both Raft and QuePaxa restored
document and relational inputs within their own backend. Each receipt
required a new worker, a newer epoch and attempt, the original job and
manifest, one published table and cold recovery. The controller takeover
release check accepted the four distinct receipts and the executable hash.

A separate rerun of the six migration cases passed in 804.91 seconds on
the same macOS executable. The updated [qualification contract](../../scripts/recovery/encryption_qualification.py)
accepted the six reports, including the local posting probes on replacement
document voters and the hot standby seeded-row rewrite. The report for a
routed assertion remains distinct from a local owner probe.

These checks predate the independent file rewrap stages and the measured
query work counters. The takeover fixture uses a current writer. Released
writers retain their own backend-specific upgrade tests.

#### Staged rewrap and managed read measurements

Two stripped Debug builds on macOS arm64 passed 339 build steps and 501
focused tests each, including all 11 checks in the
[engine contract](../../scripts/recovery/encryption_release.py). The tests
covered the 4,096-placement proof and held reads through Raft snapshot
installation, interrupted QuePaxa enrollment and hot standby promotion.
They exercised cancellation, revocation and expiry before the last borrow
released its physical generation. These are owner tests. Cluster membership
and archive reconciliation require the separate recovery runs.

| Input or artifact | First build SHA-256 | Second build SHA-256 |
| --- | --- | --- |
| Source manifest | `50febb257a3715d5c52c4bb75bcfeb004c8018d9bb305ef17cd175f7ffa5371a` | `953e1a05e3832b920aa501fa445edf445cf88708ab855687a22ac9ba7a0482fc` |
| antfly | `21ac162a94624d74eadeaaf650865764e933abc80076b62c638182b0e5b46ea6` | `4bad2f4757670b397ebd2662178a47102da51eaf612a691900bc5c176500565f` |
| libantfly.dylib | `8592a71f2d334ca2ea5bdd6c4042058ef20769e865728ae07ba08618fcaf2ab6` | `b438c023431f61a233515f30c7ef6cc09780bf0c446dbe32c700b56fb7c436a5` |

The first executable passed both clustered document-grant cases in
100.16 seconds. A four-table managed SQL join timed out after election in
one run. The isolated rerun passed in 739.19 seconds with the original
deadline. The test treated cancellation as terminal in both runs. It also
checked the range protocol, public scoring, measured owner work, decrypt
counts, prepared reads and grant changes. These measurements predate
direct point counters and public comparisons inferred across join keys.

The first library changed a sealed predecessor during an offline verification
because closing its idle writer could checkpoint the file. The second library
opens that predecessor read-only. Seven focused Python cases passed in
5.01 seconds, including document and column source identity checks and a
139-row query spanning several hydration batches. Another 32 controller
and cohort tests passed in 157.95 seconds. These checks include failure
after staging, verification against the signed envelope and safe retries
after interrupted publication. Keep the first executable's cluster results
separate from evidence for the corrected library.

The corrected library also passed 2,478 controller and adapter tests in
383.34 seconds, 77 Python embedded tests in 43.44 seconds, the Go protected
SDK cases and six Rust protected SDK tests. These runs overlap the focused
tests above. They used the repository SDK sources with the pinned native
library.

The second executable passed the Raft and QuePaxa catalog quorum loss
and lost retirement reply tests in 21.44 seconds. All four packaged
[statement recovery cases](../../zig/e2e/antfly/test_replication_conformance.py)
passed in 90.15 seconds. These include hot standby promotion and preservation
of the acknowledgement requirement for a pending increment.

Five of the six same-backend migration cases passed together. QuePaxa
document recovery stopped at a pending posting journal. A recovered LSM
writer can publish this journal at shutdown. The fixture now reopens the
voter, verifies document and index reads, waits for the writer to drain and
repeats the full stopped-file audit before rewrap. The isolated case passed
in 209.14 seconds. Eight deterministic tests exercised the pending-journal
paths. This isolated rerun does not establish a complete release report.

Both isolated [GCS](../../zig/e2e/antfly/test_local_gcs_transport.py)
and [S3](../../zig/e2e/antfly/test_local_s3_transport.py) backup and restore
cases passed with the second executable, in 51.54 and 54.42 seconds
respectively. Each recorded 53 requests from Antfly to the loopback proxy.
The sessions used TLS 1.3, `SecP384r1MLKEM1024` and
`TLS_AES_128_GCM_SHA256` with an ML-DSA-87 fixture leaf. The proxy SHA-256
was `444fa098d770c6d1b51a5bad61bb84825b27a931d46a252bdee9e02c26be3e6f`.
These results cover the local proxy leg only. The backends were fake-gcs-server
and MinIO. Neither run used a cloud account.

#### Managed access, ranking and private work

The [embedded planner and benchmark](../../scripts/bench/managed_sql_encryption.py)
in `1c2ec28d52` passed all 145 stripped Debug build steps and 62 test
executions, including repeated component tests. The macOS arm64 library
SHA-256 was `d52e5f299727fc52adf38300e2abd14c50b0a4fc7728aea022cefce07b754801`.
The 7,296-file input manifest SHA-256 was
`417f56be6353e5f047f58a55c89f5ff910db902e0379345664497c786500f45c`.
All 78 Python protected table and optional export checks passed.

The following counts came from the same 4,096-row directory and a
1,024-byte protected value on each row. Every ordinary SELECT matched
the independent reference. The separate EXPLAIN ANALYZE measured work.
The 32 MiB SQL budget applied to all cases. The private equality join
wrote 8,730,446 bytes of encrypted spill and left no scratch files.
These are correctness results. They do not measure production latency.

| Query | Record visits | Private cells opened | Result rows |
| --- | ---: | ---: | ---: |
| Public equality, no index grant | 4,096 | 32 | 32 |
| Same predicate and projection, index grant | 32 | 32 | 32 |
| Public miss | 4,096 | 0 | 0 |
| Public top 12 | 4,108 | 12 | 12 |
| Public join with repeated keys | 4,124 | 64 | 96 |
| Private equality join with count | 8,235 | 8,192 | 1 |
| Group by private value length | 4,119 | 4,096 | 1 |

A page can examine a row twice when the projection exceeds the remaining
byte target. The owner charges both visits. Repeated build keys can
produce several matches from one open cell. The same seven checks also
passed at 256 rows with 32 KiB protected values.

#### Controller retries and completion evidence

With the same library, 423 local managed, restore, fleet and archive tests
passed. Separate offline runs passed 1,682 adapter tests, 11 process output
tests and 451 controller and voter checks. These runs overlap. They cover
preflight before journal creation, combined stdout and stderr limits on
verification, and authenticated cancellation receipts after detachment.

The [controller](../../scripts/recovery/operations.py) at `539633123a`
passed 922 offline tests. The retry cases cover migration and restore
in each of Raft, QuePaxa and hot standby. A lost submission reply after
paging through older jobs now restarts discovery at the newest page.
A failed observation without a dispatch retries the same page. Tests
also check the deadline and complete encoded size of callback and
mailbox observations before the controller admits a new turn.

At `acb0d63dc9`, the signal and retry tests exercised a stop while waiting
for plan input, interruption just after claiming a turn and interruption
after a member write. A subsequent attempt reconciled the dispatched
member. An interrupted attempt before checkpoint replacement left the
previous claim unchanged. The [operator runbook](../operations/encryption-lifecycle.md#advance-and-inspect)
describes when to retry and how to request a durable pause. The
controller suite passed 330 tests and the JSON plan schema passed 11.

The focused managed Raft recovery build at `34d63f384e` passed 76 of
76 steps and 220 tests, including a check that a pre-commit ReadIndex
cannot serve a later applied write. The source manifest SHA-256 was
`e4aafb834a464c8388b973cb1d1fce72859a77823ed0fada279883cc9117506e`.

The shared native reader and writer changes in `efbade6280` passed 302
archive, recovery and report tests. A stale read stops while waiting
for input, output or process exit. An admitted archive writer retains its
lease to the turn boundary. The reply must fit both the controller's
memory allowance and the archive's 1 MiB maximum.

The [release gate](../../scripts/recovery/encryption_release.py) requires
a successful Zig build summary for each group of component test results.
It accepted all 11 required cases from the second build above and rejected
a log containing 504 passing tests and one failed build step. Do not
combine partial logs from failed builds to qualify an executable.

#### Hot standby retirement evidence

The [hot standby adapter](../../zig/e2e/antfly/standby_qualification.py)
ran the document and relational cases on encrypted APFS in 128.96 seconds
using the stripped Debug executable
`3aef7249a2c0928e16745f9708594df432f7a1984407e65e79d39ae3b73cb1c5`.
Before rewrap, the independent register and authenticated inventory both
identified the primary key needed for replay. The controller confirmed
the dependency. It then rewrapped the same store, verified the successor
and checked that the previous key alone could no longer open it.

After promotion and cold recovery, both fixtures reported
`live_key_status=verified_clear` for `metadata-primary-live`. The seed key
remained blocked by two distinct immutable copies. Deliberately omitting
either copy or both invalidated the audit. The collector declares the
capture and activation roots separately from the copies. The verifier
compares roles and counts even when no copy of a root remains in the
list. These are scoped retirement preflights. No key was removed.

#### Local ReleaseFast restore

The [archive benchmark](../../scripts/bench/embedded_archive_restore.py)
ran on encrypted APFS with a stripped arm64 ReleaseFast library built
without local inference, CUDA or Metal. The run used 34,816 random
31,744-byte values before hex encoding, AES-256-GCM and no text index.
The runner checked the archive digest before restoring and verified
integrity through a separate cold reopen.

| Input or artifact | SHA-256 |
| --- | --- |
| Source manifest | `24a781e966d0af43e5c429efd0337368531bc533ce16b8ec2393b34d1d4c7ede` |
| libantfly.dylib | `2ae2dd68ec6b3a7e84f7a355867ceab7bd7974b0f6b1d8466289e33da64e3ad4` |
| 2,223,192,738-byte archive | `309a483ccf054a4dce21fa245abcae82ec60791ce136b684103055895e31c51a` |

| Phase | Seconds | Peak RSS |
| --- | ---: | ---: |
| Archive export | 57.19 | 118.1 MiB for preparation and export |
| Restore including close | 204.45 | 292.1 MiB |
| Through integrity verification | | 292.1 MiB |
| Separate cold reopen | | 286.7 MiB |

Export processed 37.07 MiB per second and restore 10.37 MiB per second
using archive bytes. Import took 160.55 seconds and close took 43.88.
Each restore worker stayed below its 1 GiB limit. These measurements
cover a single local workload on the earlier ReleaseFast source set.

### December 30 UTC statement proofs and retained recovery

On source manifest `cbe7ee1729aa` the 4,096-range case repeated the
measurements below. All 50 frontier cases, 42 worker cases and 11 data
cases passed. The cold-install case checked that a retry recognizes only
the identical page in its original slot. The data tests fetched one
full preparation per cached vector and required fresh confirmations on
subsequent reads. A separate ABI test still expected version 101. After
moving the check to the new status codes and pinning 102, all 39
failure-identity tests passed on manifest `12cb57d21fbe`.

[The owner tests](../../zig/pkg/antfly/src/storage/kernel_owner_test.zig)
on the latter manifest passed both encrypted interrupted-transfer cases
and the plaintext QuePaxa enrollment case. Each encrypted donor had
distinct active, canceled and revoked reads. The pinned physical store
matched the donor envelope. Exclusive reclamation waited for the last
reader. A cold recipient used its replacement key and rejected a token
from the original registry. These are owner tests. The cluster tests
below exercise election and restart separately.

The stripped arm64 Debug build with source manifest `9913160122d1`
passed all 50 frontier cases and the separate full-size
[activation test](../../zig/pkg/antfly/src/metadata/storage/apply_store.zig).
Three enrolled signers issued 4,096 independent hybrid acknowledgments.
The test restored a checkpoint with 63 pages in a fresh metadata store.
It checked both keys across the last page boundary and rejected a
classical verifier paired with a different signer’s ML-DSA fingerprint.
Missing, stale and damaged evidence left the table pending. Supplying
the last valid page activated it. Replaying the activation and a stale
page preserved the receipt and left no staged pages.

| Measurement | Bytes |
| --- | ---: |
| Largest of 64 witness pages | 462,073 |
| Compact activation command | 1,278,064 |
| Checkpoint with the first 63 pages and the catalog | 32,014,455 |

The checkpoint uses snapshot transfer. Only the commands must fit the
4 MiB statement limit. This test covers local apply and cold install.
The 4,096 ranges share three store roots. The test does not measure
network throughput or simulate 4,096 independent voters.
The [wire tests](../../zig/pkg/antfly/src/metadata/storage/statement_activation.zig)
also bound the mounted merge, publication and retirement encodings at
4,096 ranges. See the [protocol](../design/statement-visibility.md#bounded-statement-proofs)
for page ownership and historical verification.

[Managed lifecycle](../../scripts/recovery/lifecycle.py) and
[rolling recovery](../../scripts/test_rolling_recovery.py) passed 1,131
offline cases. All 16 native cases passed separately with library
`ce79f2b52934`. Both managed CLIs accept `--timeout-seconds`. A native
call can finish after the deadline. A retry reads the authenticated
intent and uses a fresh time budget. An operator that supplies the fleet
retirement callback must supply it again on retry. A fresh quorum check
is required on both sides of the final inventory read.

The stripped Debug CLI `125210341f67` passed all four
[encrypted statement recovery cases](../../zig/e2e/antfly/test_replication_conformance.py)
in 110 seconds. The test commits rows, replaces them, recovers and
retries the original transaction. The receipt must match the first
decision and the current rows must still show the replacement.

| Backend | Recovery exercised |
| --- | --- |
| Raft | A returning voter installed a checkpoint, became leader and handled a retry before the donor rejoined. The test rewrapped directory keys and restarted a cold majority. |
| QuePaxa | Two donors compacted. A returning voter installed a transferred checkpoint and accepted new statements. Retries across a cold restart preserved the decisions. |
| Hot standby | Seed, metadata rewrap, further replication and promotion. A pending increment required the original acknowledgement policy. After a hard restart the promoted node served the original receipt with the old primary offline. |

The two stronger standby restart cases passed in 21 seconds on the
same CLI. Before the crash the old primary rejected new and replayed
writes. Startup then returned `HAFencedPrimary`. The offline CLI read
the original fence receipt and log position. This checks logical
recovery even when opening the log changes its checkpoint files.

The [remote grant tests](../../zig/e2e/antfly/test_remote_document_revocation.py)
passed on both backends in 139 seconds. The owner had already sent a
result when the grant changed. The gateway withheld graph traversals and
named embedding projections. The 34 retained graph tests and four
focused admission tests covered direct reads, shortest paths, statement
generations and cancellation before scan delivery.

On source manifest `e44631bcf187`, 40 statement worker tests, 50
frontier tests and seven storage tests passed. The receiver reconstructs
one validated plan for each split response. A later authority check
still reads a fresh decision. The sender counts escaped donor URIs and
the base64 payload before transmission. One full-size frame fit exactly
and one extra escaped byte prevented encoding.

The [retirement verifier](../../scripts/verify_key_retirement_evidence.py)
passed 2,342 cases, including the opt-in cases with CLI `ce6f01ba6d78`
and library `ce79f2b52934`. The tests cover audited GCP disks and EBS
volumes using local evidence. Production provider identity and attachment
records still need verification in a hosted drill.

CLI `bb29605f87a5` passed a signed local restore with six client builds.
The public Python 0.3.1 wheel read every restored document and its
version. Its completed-job decoder rejected `durable` on CLI
`125210341f67`. Treat the older wheel as a document reader only.

The ordered statement route uses the mounted backend’s current root.
Each voter checks its own local generation before apply. Ordered
controls still carry the original issuer’s generation. This separates
a physical cache refresh on a receiver from a logical route change.

On source manifest `b79a96a422b7`, nine native snapshot tests, 17
timeline tests and seven embedded graph tests passed. A staged native
install compares the verified donor and ordered projection before
rewriting the local physical owner. It validates compact receipts in
pages of at most 128 rows. The tests cover two reopens of a protected
LEANN index, a second page of receipts, a different donor and cancellation.
These checks leave the current generation untouched on failure.

CLI `3112ae0b59b4` passed the
[clustered managed SQL range test](../../zig/e2e/antfly/test_managed_enrollment.py)
in 913 seconds. A mixed-storage left join uses both `left` and
`split_part` on public keys while checking access to a protected
column in the join condition. The test repeats reads after an election
and revocation. The
[PostgreSQL comparison](../../zig/e2e/antfly/test_pgcrypto.py)
also passed on that CLI in 37 seconds, including direct conversions
between the supported Cyrillic code pages.

### December 29 UTC after merging main through `8ba98bcc24`

The [main SDK job](https://github.com/antflydb/antfly/actions/runs/52620035001/job/162832169556)
failed in Python discovery. On macOS arm64 the follow-up branch ran
`python3 -m unittest discover -s scripts/ci -p 'test_*.py'` with the
locked end-to-end environment. Of 531 tests, 530 passed. The opt-in
Zig dependency cache read passed separately with Zig 0.17.0 using a
local archive and offline seed. The [architecture checks](../../scripts/ci/test_zig_scratch_policy.py)
and [local evidence tests](../../scripts/test_local_transport.py) also
passed together under pytest, with 1,716 tests and 1,082 subtests.
The local result does not change the status of the hosted workflow.

The following builds used Zig 0.17.0 on macOS arm64 with
`-Doptimize=Debug -Dlocal-inference=false -Dstrip=true -j1`. The source
manifests and executable IDs below are SHA-256 prefixes.

- CLI `0d0445d50519` from source manifest `0ef4c94713f0` passed
  the [remote document tests](../../zig/e2e/antfly/test_remote_document_revocation.py).
  Each backend exercised 13 read paths. For a projected left join, the
  owner completed a read with HTTP 200. Replacing the row filter before
  delivery produced HTTP 403. Revoking the key during an empty reply
  produced 403 as well. Retrying with the old key returned 401 without
  another owner request. Authorized controls retained both left rows
  and excluded the private join columns.
- The same CLI passed the encrypted three-shard graph and generated
  text tests on Raft and QuePaxa. The [template test](../../zig/e2e/antfly/test_context_sources_auth.py)
  changed a grant during the first fetch. The request ended before the
  second download or embedding call. Both an ordinary directory and an
  encrypted volume passed the refusal and subsequent authorized retry.
- The loopback storage proxy `444fa098d770` and this CLI passed the
  strict GCS and S3 fixtures under `require_mlkem1024_mldsa87`.
  Both rejected classical key exchange, ML-KEM-768 and classical
  authentication. These observations cover the local endpoints only.
- Source manifest `b620b42e24a4` passed 26 selected runtime checks,
  including a refused snapshot policy, deadline expiry during a response
  and cancellation while waiting for publication. All nine SQL relation
  access tests passed, including narrowing the nullable side of a mixed
  join while retaining authorization for a hidden predicate.
- Object-store runner `24905e6f89a9` from that manifest passed 273 tests.
  We ran the five environment-dependent cases separately with local GCS
  emulators, MinIO, Azurite and the proxy. Both explicit and inherited
  TLS settings passed. The empty policy control failed as expected.
  [The provider notes](../../zig/ENCRYPTION.md) distinguish the two GCS
  emulators and the operations each one implements.

The [backup recovery changes](https://github.com/antflydb/antfly/commit/e8969d20ed)
passed 141 build steps on the same platform. The source manifest was
`628c0071481f` and the CLI was `474e5ccc546e`. The cluster, standalone
and cohort targets passed 163 tests. We ran the remaining S3 case
separately with MinIO and the same storage runner (`8f7c2ce46017`).
These cases include the following recovery decisions.

- A released existence-only reservation stays in place when a conflicting
  aggregate sends the journal to quarantine. Both sets of table data
  remain readable. Unrecognized lease bytes defer the operation.
- A changed artifact ID blocks local and remote journal retirement.
  A replacement between a remote read and delete also survives.
  The normal remote path charges the journal read, cursor removal and
  conditional delete to the cleanup budget.
- Cancellation after a marker, lease or head read stops the next
  mutation. On cohort recovery, a worker accepts progress by another
  worker only if the revision and cursor agree on the number of
  completed cancellation steps.

With CLI `474e5ccc546e`, both Raft and QuePaxa passed these cluster tests.

- Four [leader discovery cases](../../zig/e2e/antfly/test_metadata_mutation_discovery.py)
  passed in 101 seconds. Backup and restore found the leader past a
  stalled topology read. After a lost admission reply and a failed
  read, one receipt and one backup survived a cold metadata restart.
- Six [distributed privacy cases](../../zig/e2e/antfly/test_distributed_privacy.py)
  passed in 152 seconds. Monitoring and search redaction survived cold
  majorities. Losing a successful submission reply did not cause a
  second submission.

All three [managed SQL cases](../../zig/e2e/antfly/test_managed_enrollment.py)
passed with the same CLI in 941 seconds. A mixed join used a preserved
public key to narrow a nullable managed relation. The prepared statement
returned an unmatched left row with a null right value, rejected reads
after revocation and worked again after regrant. An absent left key could
not be used to bypass the grant check.

The checkpoint suite from manifest `292cc668a45c` passed 128 tests.
The [reporter restart case](../../zig/pkg/antfly/src/metadata/managed_checkpoint_pending.zig)
reloads the durable rows after each approval and retries the same vote.
A retry writes no new rows. The successor requires every refreshed voter
to approve the original cut before publication clears the pending rows.

### Interrupted transfers, grants and shared TLS evidence

These macOS arm64 runs used Zig 0.17.0 and one stripped build at a time
with local inference disabled. Identifiers are SHA-256 prefixes.

- The [retained-copy checks](../../scripts/recovery/retained_bindings.py)
  at `169688fbff` reconcile interrupted transfer slots and checkpoint
  dependencies across fleet copies. Two offline selections passed 2,416
  and 1,497 tests. All 23 package-dependent skips passed separately with
  ReleaseFast CLI `ce6f01ba6d78` and library `ce79f2b52934`.
- The [transport verifier](../../scripts/recovery/transport.py) now checks
  the observation window of a connection shared by independent recovery
  plans. Its 307 tests passed. The cases include shared KMS requests and
  distinguish reuse of a session from separate connections. The tests use
  synthetic receipts. They establish no cloud or deployment result.
- Debug manifest `286321ce376e` passed 129 build steps and 433 tests.
  Six opt-in provider cases passed separately with local fixtures. CLI
  `7494abcaac25` restored encrypted data through the local TLS proxy
  using the GCS and S3 emulators in 49 and 51 seconds, respectively.
- Both [nonowner document runs](../../zig/e2e/antfly/test_remote_document_revocation.py)
  used that CLI. Raft and QuePaxa each covered 14 read paths. The new
  graph case waits for an HTTP 200 batch containing both target titles.
  Changing the target filter or withdrawing the key before delivery
  returned HTTP 403. A fresh read with the filter saw one document.
  Removing the filter restored both. Retrying a withdrawn key returned
  HTTP 401 without dispatching another graph read.
- Debug manifest `efc35b17d009` passed ten focused Raft cases, nine
  QuePaxa cases and ten SQL relation access cases. The latter include
  forwarding a bound through a public mapping key to the nullable side
  of a managed join. The SQL executor still evaluates both private
  predicates.

### December 30 UTC same-backend recovery matrix

The [runner](../../scripts/recovery/local_transport.py) selects 80
encrypted replica cases and 32 secondary-index cases. Each handoff,
volume-loss restore, tenant recovery and released upgrade keeps its
original consensus backend. Both fleet variants check the observed
source and destination on the retained chain, merged archive and
rotated copy. The local transport suite passed 1,515 checks, including
162 invalid fleet evidence cases and the pytest collection audit.

On CLI `125210341f67` both encrypted relational handoffs passed. The
QuePaxa document case stopped replay after a committed import reported
pending vector visibility. The Raft document case could not serve a
graph edge on a restored voter.

Stripped Debug CLI `dee65f4ff0e4` passed all four encrypted statement
recovery cases in 92 seconds. Both relational handoffs and the QuePaxa
document handoff passed. Ordered restore now preserves the enclosing
replay wait policy until later pages can supply the vectors. Publication
still requires complete local coverage. The Raft document handoff
reproduced the graph failure. Counter repair discarded the reverse
generation even after both replay heads reached sequence 2.

After preserving the forward and reverse generations during counter
repair, all four encrypted replica handoffs passed in 286 seconds on
stripped Debug CLI `cfc0a5d99c48` from the merge at `1b94f8364d`.
Both the document and relational runs restored into new stores on the
same consensus backend, once per backend. The document tests checked
the graph, dense and sparse indexes. Manifest `12cb57d21fbe` also
passed 16 staged restore cases, 11 data runtime cases, eight owner
handoff cases, three protected transfer cases and 39 ABI tests.
The mixed native cohort recorded its transaction acknowledgments at
the coordinator before publication.

CLI `dee65f4ff0e4` passed multi-shard relational rolling upgrades from
v0.3.10 and v0.3.12 through a restarted data voter with data upgraded
first. The eight
separate released transfer cases used four combinations per source
version, v0.3.10 and v0.3.12. Primary protection covered encrypted
portable documents and native relational tables. Transfer protection
covered native documents and encrypted portable relational tables.
All eight kept Raft on both sides.

### December 30 UTC restore admission and transfer ownership

These macOS arm64 tests used Zig 0.17.0, stripped Debug builds and
`-Dlocal-inference=false -j1`. Identifiers are SHA-256 prefixes.

- Manifest `32e49ffbe79f` passed 57 restore job tests. Worker probes
  read the attempt ID, phase and cancellation flag from the same entry
  as the durable job bytes, without decoding the full job on each poll.
- Manifest `ed7a5bf0e18f` passed 51 Raft restore tests, the linked
  QuePaxa owner restart test and 128 checkpoint tests. The checkpoint
  cases distinguish the previous durable decision from authorization
  to publish the successor after a voter change.
- The same build passed 89 HTTP tests. The opt-in wrong-route case
  passed separately against a loopback listener that received 10,000
  requests. The storage and standalone backup runs passed 165 tests
  and skipped one opt-in S3 test. File restore kept the old destination
  readable through a digest failure or cancellation immediately before
  publication, including a transfer larger than one range.
- Manifest `f089a268a514` passed 27 execution-budget tests. The
  [metadata client](../../zig/pkg/antfly/src/metadata/http_client.zig)
  forwards the time left to the owner and never repeats a write on
  its own. The tests distinguish cancellation before dispatch, loss
  of the reply and receipt of acceptance after the caller disconnects.

### December 29 UTC verifier pins, restore memory and provider identity

The branch includes main through `b0f31d975d`. On macOS arm64 the
stripped Debug build without local inference passed the [managed cohort
checks](../../zig/pkg/antfly/src/metadata/managed_replica_cohort.zig) and
[experimental transfer receipt checks](../../zig/pkg/antfly/src/metadata/storage/apply_store.zig).
The latter used a repaired QuePaxa roster. A valid readiness signature from
a different ML-DSA-87 verifier did not advance the enrolled replacement,
even when the receipt was already staged. The [execution budget tests](../../zig/pkg/antfly/src/api/table_reads.zig)
passed 20 cases, including a canceled remote privacy census and a stream
that reported no support after delivering rows.

A separate [large restore](../../scripts/bench/embedded_archive_restore.py)
used stripped ReleaseFast library `ce79f2b52934` with local inference, Metal
and CUDA disabled. On encrypted APFS, 34,816 values of 31,744 bytes before
hex encoding produced a 2,223,192,738-byte AES-256-GCM archive (`eee61c3f61dc`).
The runner pinned the input digest before restore and checked integrity on
both opens. The destination rejected both a missing key and the archive key.

| Phase | Peak RSS | Limit |
|---|---:|---:|
| Restore through close | 362.8 MiB | 1 GiB |
| Through integrity verification | 405.7 MiB | 1 GiB |
| Cold reopen in a separate worker | 288.3 MiB | 1 GiB |

This run used no text index. Other builds ran concurrently, so these figures
only establish the memory bound for this workload. See [paired measurements](#december-29-utc-large-local-archives-and-indexes)
for throughput and index results.

[Retirement reconciliation](../../scripts/verify_key_retirement_evidence.py)
requires a one-to-one association between the S3 recovery role and its role
ID across scopes. Renewing a session is valid. Replacing the role under the
same ARN requires fresh, consistent receipts. A GCS media request ID can
support overlapping inventories of the same receipt, including a scope
without a transport plan. A different receipt needs its own download.
Transport credit remains scoped to the verified route.

The offline transport, GCS, AWS and retirement suites passed 2,673 cases
and 293 subtests. Their 24 packaged cases and 34 subtests passed separately
with ReleaseFast CLI `ce6f01ba6d78` and library `ce79f2b52934`. No cloud
account or resource was used. Object-store test executable `9ad5f9c01b91`
passed 271 tests. Its separate integration runs covered MinIO, Azurite
3.35.0, and the GCS and Azure Blob TLS proxy under explicit and inherited
policies. The proxy rejected the empty policy. A local Azure round trip
does not inventory historical blob versions.

### December 29 UTC backup identity and voter checks

Before merging [#2298](https://github.com/antflydb/antfly/pull/2298),
the macOS arm64 CLI `1cf4d9c5b143` passed 120 stripped Debug build steps.
The 12 selected tests included prepared-owner recovery deadlines.
The two [native backup drills](../../zig/e2e/antfly/test_hosted_backup_signers.py)
completed in 293 seconds with separate data and metadata signer fixtures.
Both exercised capture, publication, and recovery. The
[cohort driver](../../zig/pkg/antfly/src/api/backup_cohort_driver.zig)
also checks each owner seal, captured table, artifact and revision before
releasing retention pins. Five [partition recovery cases](../../zig/e2e/antfly/test_relational_integrity_recovery.py)
passed in 209 seconds, including lost child replies on Raft and QuePaxa
with native and replicated tables.

The next stripped Debug CLI, `989defcac39a`, passed 225 build steps,
including 479 test executions across overlapping suites. These included
the cohort checks, routed read refusals, retained cursors, and authorization
of protected inputs in guarded joins. The [managed range case](../../zig/e2e/antfly/test_managed_enrollment.py)
passed on this package in 358 seconds on another macOS arm64 host,
including revocation with a prepared mixed join. The test retained its
ten-second connection timeout and omitted the optional PostgreSQL server.
On the earlier `efdef9185a8a` package a fresh admin connection timed
out before submitting a grant change. The rerun does not establish the
cause of that timeout. Neither build includes #2298. Merge `92592cff53`
brought in that change at `b2e5149b34`. Merge `27920d6002` then brought in
[#2305](https://github.com/antflydb/antfly/pull/2305) at `b0f31d975d`.

On the same `989defcac39a` CLI the six [backup discovery](../../zig/e2e/antfly/test_metadata_mutation_discovery.py)
and [partial backup](../../zig/e2e/antfly/test_backup_restore.py) cases passed
in 112 seconds. They checked observation after losing the cohort reply and
a read, and reuse of an admitted ID after a cold catalog restart. Six mixed
relational restores passed in 388 seconds with coordinator and owner crashes.
Raft and QuePaxa each recovered portable, native and native tree backups.

All 13 selected [boot enrollment cases](../../zig/e2e/antfly/test_sql_boot_enrollment.py)
passed across focused runs after the fixture changes. Native child scopes
now use the signed creation plan identity. The cases cover a self-reference
added with `ALTER TABLE`, an inline reference to a separate parent and
retirement with `DROP TABLE ... CASCADE`. The native owner rejects adding
the cross-image reference with `ALTER TABLE` and dropping it with a plain
`DROP TABLE`. These tests do not establish support for those operations.

After #2298 the [portable backup suite](../../zig/pkg/antfly-embedded/src/storage/portable_backup.zig)
passed 76 tests. The 192-object check measures peak reader allocations
during inspection and import. The 65,536-row check exercises a cursor over
small rows. Neither measures process RSS. The 86 [metadata retirement tests](../../zig/pkg/antfly/src/metadata/storage/apply_store.zig)
passed, including rejection of a missing or substituted ML-DSA-87
countersignature on archived boot evidence during replay and verification.

The [kind rotation drill](https://github.com/antflydb/antfly/blob/87e94cbc29c3d37da7959b454b13d1b5f02df142/scripts/recovery/kind_rotation.py)
confirms the resumed pod, immutable checkpoint, original PVC and receipt
digest for every restarted voter after catch-up. The drill writes the
next fleet checkpoint only after these checks pass. The offline kind
suites passed 535 checks and the packaged interruption test passed with
stripped ReleaseFast CLI `ce6f01ba6d78` and library `ce79f2b52934`.
These results cover local fixtures. They do not establish the state of
a Kubernetes deployment or any cloud provider.

### Placement changes, protected staging and source grants

The following runs used stripped Debug packages on macOS arm64 with
local inference disabled. Times are elapsed fixture times.

| CLI SHA-256 prefix | Coverage | Result |
|---|---|---|
| `989defcac39a` before #2298 | Native document and relational transfers from plaintext v0.3.12. The two Raft destinations count toward upgrade coverage. The two QuePaxa destinations were historical experiments. | 4 passed in 219 s |
| `989defcac39a` | Interrupted portable and native restore jobs from the same released writer | 2 passed in 229 s |
| `989defcac39a` | [Mixed index rejoin](../../zig/e2e/antfly/test_encrypted_mixed_rejoin.py) on Raft and QuePaxa with LEANN envelope checks | 2 passed in 144 s |
| `b2e909d8af62` after #2305 | [Source grants](../../zig/e2e/antfly/test_context_sources_auth.py) for independent hierarchy inputs and ranked descendants using live data, generated hits, generated documents and graph rows | 9 passed in 497 s |
| `b2e909d8af62` | [Standby promotion](../../zig/e2e/antfly/test_standby.py) with rebound artifact sources, context vectors, ranked graph results, statements and Cypher | 5 passed in 406 s across two runs |
| `b2e909d8af62` | Interrupted second voter replacement with retained mixed indexes on both consensus backends | 2 passed in 1,038 s |
| `a4b5fce9035f` | [Embedding retry and graph grants](../../zig/e2e/antfly/test_context_sources_auth.py) across revoked and renewed access, including populated QuePaxa tables | 4 passed in 405 s |
| `a4b5fce9035f` | [Remote document revocation](../../zig/e2e/antfly/test_remote_document_revocation.py) through point reads, pagination, joins and ranked replies on Raft and QuePaxa | 2 passed in 113 s |
| `a4b5fce9035f` | [Mixed merge and rejoin](../../zig/e2e/antfly/test_encrypted_mixed_merge.py) on Raft, QuePaxa rollback and QuePaxa atomic merge | 3 passed in 171 s |
| `a4b5fce9035f` | [Encrypted splits](../../zig/e2e/antfly/test_encrypted_mixed_split.py) and [mixed index rejoin](../../zig/e2e/antfly/test_encrypted_mixed_rejoin.py) after a cold restart on both consensus backends | 6 passed across three runs |
| `a4b5fce9035f` | [QuePaxa restores](../../zig/e2e/antfly/test_backup_restore.py) with takeover, temporary quorum loss, distinct shard rosters and five voters | 4 passed in 106 s |
| `a4b5fce9035f` | [Live key rotation](../../zig/e2e/antfly/test_managed_enrollment.py) waiting for quorum on Raft and QuePaxa | 2 passed in 289 s |
| `a4b5fce9035f` | Column replacement under shared and separate roles and the managed relational range workload | 3 passed across two runs |

The split and rejoin retries included the missing inventory and stopped
voter scripts in the test bundle. The first clustered range run reported
an unknown outcome during enrollment. The isolated 256-row rerun passed
in 824 seconds with the original deadlines. Neither run treated a lost
reply as proof that an operation was safe to repeat.

The released writer was `d9c0ce1e605d`. The transfer cases interrupted
the work by taking voters offline. The [decoder test](../../zig/pkg/antfly/src/storage/restore_owner.zig)
exercises the narrower boundary after the first protected byte is
acknowledged, before the part finishes. It checks that reopening rejects
a changed range receipt. This distinguishes resumed progress from a
restart that downloads the entire part again.

After #2305, the [standby journal tests](../../zig/pkg/antfly/src/storage/hot_standby/graph_endpoint_cleanup_test.zig)
ran as part of the 11-case chaos suite. They checked reader admission,
a cold seal, promotion and rejoin at the same fork. The 99 managed Raft
proof tests included snapshot replay and dependency collection after
removing the retiring root, its ML-DSA-87 verifier or the binding between
them. Live key enumeration alone did not authorize those snapshots.

The [recovery authority](../../scripts/recovery/archives.py) charges request
serialization, staging, native verification, input checks and cleanup to
one deadline. A retry gets a fresh deadline. A local run passed 7,426
tests and 1,082 subtests. The 42 cases needing binaries passed separately
with stripped ReleaseFast CLI `ce6f01ba6d78` and library `ce79f2b52934`.
After the deadline and voter-walk changes, 325 selected tests passed,
including refusal to accept just a QuePaxa WAL as evidence for the whole
voter. The last authority changes passed 185 focused tests and three
packaged checks. These selections overlap.

### Local object storage recovery after #2305

The [loopback checks](../../scripts/recovery/loopback_storage.py) ran
with CLI `a4b5fce9035f` and Go proxy `444fa098d770`. The GCS fixture
passed in 48 seconds. Its strict proxy observed four uploads, 24 media
reads and 25 metadata reads. The S3 fixture passed on MinIO in 59 seconds.
Both rejected a classical exchange, a smaller hybrid group and a classical
leaf certificate before any application request. A separate transport test
covered GCS and Azure Blob with both explicit and inherited TLS policies.

The GCS emulator `1611a8fbd297` returned bytes despite a stale read
condition. The client now checks a matching media tag or the JSON metadata
for that exact generation. The round-trip test then failed on the emulator's
stale conditional delete. A direct request reproduced deletion of a newer
object. The conditional-delete requirement is unchanged. These are local
archive and TLS results only.

### Interrupted restore jobs across released upgrades

The [Raft upgrade fixture](../../zig/e2e/antfly/test_backup_restore.py)
passed all four `released-restore-jobs` cases on macOS arm64 and encrypted
APFS. These were plaintext stores created by released binaries. The stripped
Debug candidate `dde6c91f179d` predates the merge of #2290. The times below
include setup and teardown for both backup formats.

| Released CLI | Native restore | Portable restore | Total elapsed |
| --- | --- | --- | --- |
| v0.3.10 `158465942293` | Passed | Passed | 251.32 s |
| v0.3.12 `d9c0ce1e605d` | Passed | Passed | 236.49 s |

The first failing run exposed two changes to bytes covered by an admitted
restore plan. Re-encoding the topology included new default fields and
the live schema writer produced a different digest. The compatibility path
preserves the released topology commitments and verifies an exact version
25 schema encoding only when it round-trips to the current schema. New
plans keep the current encoder.

Each run recovered the original job without a second submission. It
checked the document and relational targets, the row versions and a conditional
write after a cold quorum restart. The fixture then enrolled distinct
ML-DSA-87 verifiers for the unchanged store identities, checked each
publication gate and built a unique index. These cases cover the two schema
fixtures in this drill. They do not qualify arbitrary historical extensions
or a hosted restore.

### Recovery-shard regressions from the main merge

The [Linux recovery shard](https://github.com/antflydb/antfly/actions/runs/52479839966/job/162487898386)
reported eight failures. Local reruns below use the stripped macOS arm64
Debug CLI `246e66a5cdbb`. The Linux rerun remains open.

- All three changefeed pressure runs passed, including the standalone
  lease reset and Raft and QuePaxa cold restarts. Fresh Raft requests
  select the observed leader. Each workload still writes 29 large rows.
  An ambiguous reply permits strong observation only. All ten associated
  routing, refusal and read checks passed.
- The portable Raft backup freeze crash passed along with two request
  tests. A typed rejection before commit respects its retry delay.
  The selected gateway must report the freeze, then commit and serve
  the same marker after cleanup.

### Restore receipts and voter recovery on the follow-up

The Zig inputs at `7bdb0a85a1` matched the checked source diff
`c529feced920` over `9db1f584e8`. The stripped, inference-free Debug
package on macOS arm64 passed 159 steps with Zig 0.17.0. This included
39 frozen-plan and 64 artifact HTTP tests. The library exposed the
expected 177 public functions. The SHA-256 prefixes were
`423aca6e03f8` for the CLI, `b0f735f103bb` for the library and
`ef1f9a7d644a` for the managed recovery driver.

- All 45 [restore CLI checks](../../zig/e2e/antfly/test_cli.py) passed in
  36 seconds. The tests cover detached polling, Lite promotion, identity
  changes, transient responses, ambiguous submission and a shared deadline.
  All 526 [key lifecycle tests](../../scripts/test_managed_lifecycle.py)
  passed against the pinned library in 128 seconds. Preview receipts
  cannot authorize writes. The 122 native repository staging cases at
  `434ee7afde` exercised interrupted transfers, late cancellation and
  file replacement before acknowledging progress.
- The mounted QuePaxa and history checks passed 182 tests. The packaged
  driver also passed the interrupted successor cutover case with the
  original predecessor selector. A separate run at source diff
  `be805442b770` passed 714 client, command, SQL protocol and data storage
  tests. The architecture suite passed 295 checks before the protected
  native return changes.
- Six packaged PostgreSQL 18.7 tests passed in 139 seconds. They cover
  cancellation, statement timeout, session isolation, temporary index
  ownership and queue capacity. A separate protected QuePaxa replication
  run passed mount loss. After replacement, the client received an
  unknown outcome from `START_REPLICATION`. The log did not establish
  whether the metadata command committed. The earlier replacement pass
  above used the #2289 package.
- At `8f585bf8e7`, three focused tests covered a lost reply after
  acquiring the lease or binding its first publication. The listener
  reads back the original lease and binding before it accepts an
  uncertain outcome. The protected QuePaxa replacement and cold
  `pg_recvlogical` resume test passed in 119 seconds with PostgreSQL 18.7
  and stripped Debug CLI `3ee30bc7d486` on macOS arm64.

### Read sessions across the native boundary

The [Linux x86_64 archive job](https://github.com/antflydb/antfly/actions/runs/52479839948/job/162390656280)
stopped in the document reader at `UnsupportedResolverCatalogVersion`.
The same test failed on macOS arm64 at `8f585bf8e7`. The test process
passed a live database to a separately compiled client. Checking the
outer database layout missed changes in objects reached through pointers.

At `3897763e10` the test process closes its fixture and passes the path
to the client. The client reopens it and exercises the native provider
with its own database objects. On macOS arm64, Zig 0.17.0 passed all six
tests in `opaque-read-session-abi-integration-test` with the stripped
Debug settings above. This includes full-index document writes, vector
lookups, retained reads, failed callbacks and invalid handle checks.
On Linux arm64 the same six tests passed with 65 of 65 build steps.
The isolated container checked the package source manifest
`b6f239bb73e1` and build script `72c437a513be`. That manifest adds the
two read-session probe files from the fix to the [Linux arm64
package snapshot](#linux-arm64-ownership-and-object-storage).
Using those same inputs, a stripped Debug build for
`x86_64-linux-musl` passed 71 of 71 steps. QEMU 7.2.22 ran all six
checks in the isolated container. Native Linux x86_64 CI still needs
a rerun.

### Linux SQL session workers

The [Linux remote auth job](https://github.com/antflydb/antfly/actions/runs/52479839948/job/162487417310)
exercises concurrent SQL registration. In an isolated Linux arm64
container, QEMU 10.0.13 reproduced a process abort opening a session
with the x86_64 CI binary (`66d8a06c0e71`). The guest trace placed the
fault in the guard below a 16 MiB thread stack.

The controlled comparison used stripped Debug builds for
`x86_64-linux-gnu.2.36`, baseline CPU and local inference disabled.
The guest main stack was 16 MiB, matching the executable's ELF request.
The HTTP probe followed the [first remote test](../../ts/packages/better-auth/test/remote.test.ts).
Each round opened 24 connections concurrently, checked unique IDs,
ran `SELECT 1` four connections at a time and closed all 24 concurrently.

- The original CLI (`8705d12707ff`) aborted on the first round. Changing
  only the standalone HTTP handler stack (`605bcf9254ae`) also failed.
- Changing only the [SQL command upkeep pool](../../zig/pkg/antfly/src/api/sql/session/command_upkeep.zig)
  to use the catalog stack budget (`c3a652664eb0`) passed three rounds.
  A separate run passed a single connection followed by six rounds.
  Both runs shut down cleanly. All 82 SQL command producer cases passed
  on macOS arm64. The pool uses 32 MiB stacks in Debug and retains the
  standard thread stack size in release builds.

The smaller QEMU default main stack failed before readiness in a
separate test. With the ELF stack size, the unchanged Vitest suite
under x86_64 emulation passed one remote case and hit the 30-second
test limit in the other three. No abort was observed in that run.
Native Linux x86_64 CI remains a separate check.

The stripped Debug packages below passed the unchanged [remote](../../ts/packages/better-auth/test/remote.test.ts)
and [upstream](../../ts/packages/better-auth/test/upstream.test.ts)
tests with one Vitest worker and local inference disabled.

| CLI host | CLI SHA-256 prefix | Result |
| --- | --- | --- |
| macOS arm64 | `0e2d939fba0f` | 113 tests in 585 seconds |
| Linux arm64, glibc 2.36 target | `cf8c64cbe4b4` | 4 remote tests in 26 seconds and 109 upstream tests in 823 seconds |

For Linux, Vitest ran on macOS and connected over a loopback bridge
to the arm64 CLI in a network-isolated container. The upstream suite
saved and reopened each schema baseline through the test directory.
The timings include container startup.

### SQL, grant revocation and receipt policy on the follow-up

On December 29 UTC the stripped Debug CLI `5e456f6b1946` on macOS arm64
passed the [PostgreSQL 18.7 value comparison](../../zig/e2e/antfly/test_pgcrypto.py)
and [clustered managed reads](../../zig/e2e/antfly/test_managed_enrollment.py)
in 332 seconds total. This build included ongoing handoff work.
The results here cover SQL only.

- `67a98d7c34` adds LATIN5 conversion. The comparison includes all 255
  nonzero bytes and encrypted byte values in both directions.
- `a5b3c109b8` lets an inner join through the same public native column
  narrow two managed scans. The run used the default workload and checked
  reads across a leadership change. The focused SQL run passed 153 tests,
  including the different-column and outer join controls.
- The 151 proof and authorization tests covered `56b6d65f4e` and
  `5e846baa90`. Buffered graph results require the current projection
  grants at release. Live capture and foreign-key receipts require the
  enrolled ML-DSA-87 verifier. The standalone native reporter can use
  historical verification only under the earlier activation policy.

### Public join bounds and encrypted byte conversion

The stripped Debug CLI `6d42b0160db7` and library `aec99584e2ad`
passed 102 build steps on macOS arm64. The build used one compiler
job and disabled local inference. Its library exported 177 public functions
and no internal ones.

- The [PostgreSQL 18.7 comparison](../../zig/e2e/antfly/test_pgcrypto.py)
  passed in 49 seconds. It checked all 255 nonzero LATIN2 bytes and
  all 250 defined nonzero WIN1250 bytes in both directions. The five
  undefined WIN1250 bytes are rejected.
- The [six-process managed SQL test](../../zig/e2e/antfly/test_managed_enrollment.py)
  passed in 317 seconds on encrypted APFS. Two managed primary keys
  share a public value through a native table and an encrypted mapping
  table. The mapping table's own keys have the opposite order. Prepared
  reads checked matches, misses, intervals, a nullable join and separate
  read and decrypt grants before and after a leadership change. Two
  column-replacement cases with shared and separate grant roles passed
  in another 127 seconds.
- The wide variant passed in 1,126 seconds with 256 additional 60 KiB
  values per side. Its receipt covered election, mapping grants, decrypt
  revocation, continued public reads and cleanup after spill. After the
  writers stopped, the fixture found none of the selected plaintext or
  base64 markers in the cluster tree. These are Debug correctness runs.
- Three [volume remount tests](../../scripts/bench/test_embedded_volume_recovery.py)
  passed with the same library. A 4,096-row mixed-index archive moved
  between separate encrypted APFS images. Verification included 128
  searches. Two 1,025-row directory cases checked secondary indexes
  after rotation and independent recovery of the retained copy and live
  successor. The combined run with the native Raft return fixtures passed
  50 tests and 35 subtests in 334 seconds.

### Two equality predicates on the same join

The [planner](../../zig/pkg/antfly-embedded/src/sql/relation_access.zig)
can narrow a mapping table through two public equality predicates
even when the query has only two inputs. For example, if both
`m.public_ref` and `m._id` equal `r._id`, a parameter on `m.public_ref`
can bound both primary key lookups. The executor still checks the
protected predicate. The 154 focused SQL tests included a NULL
parameter, unrelated columns, expressions, disjunctions and outer
joins that cannot establish this equality.

On encrypted APFS the [wide managed SQL case](../../zig/e2e/antfly/test_managed_enrollment.py)
passed in 1,008 seconds with stripped macOS arm64 Debug CLI
`246e66a5cdbb`. Each side had 256 additional 60 KiB values. The
prepared query returned the exact matching row, rejected a wrong
protected value and respected grant revocation on both hits and
misses. The receipt includes both mapping tests, leader failover,
revocation of decryption, continued public access and spill cleanup.

A stripped macOS arm64 ReleaseFast package with local inference disabled
(CLI `ce6f01ba6d78`, library `ce79f2b52934`) passed the same six-process
case on encrypted APFS in 563.09 seconds, including setup and teardown.
The grant receipt recorded 547.817 seconds for the case, including
537.46 seconds in its test body. This is one end-to-end measurement. The first attempt stopped at a retryable
read during a post-election aggregate. The rerun used the same package
and applied the existing 30-second read retry budget to all five wide
read-only queries. A cancellation or permission denial still fails the
read immediately. This case uses the CLI only.

### Recovery of each retained tenant generation

The same CLI `5e456f6b1946` and Go tenant probe `510a4a14031c` passed
the three [local tenant fleet tests](../../zig/e2e/antfly/test_tenant_failover.py)
in 206 seconds on encrypted APFS. Both Raft and QuePaxa recovered a lost
commit reply. For the four retained inventory members the test recovered
each generation independently on a fresh cluster with its own keys.

| Recovery input | Destination | Processes restarted | Rows read back | Source access |
| --- | --- | ---: | ---: | --- |
| Base and incremental segment | QuePaxa | 6 | 138 | HTTP 403 |
| Merged copy | Raft | 6 | 138 | HTTP 403 |
| Rotated copy | QuePaxa | 6 | 138 | HTTP 403 |

The fleet check required a recovery receipt for each generation. This
run used process restarts on the same filesystem. It covered neither a
volume remount nor cloud recovery permissions.

### Experimental native return benchmark with protected Raft checkpoints

On December 29 UTC the [live return drill](../../zig/bench/consensus/native_raft_return_live.py)
passed on macOS arm64 with a stripped Debug CLI, SHA-256 prefix
`416ab607adac`. The three QuePaxa sources and the three Raft targets
used separate local keys. The source image at index 6 included six
replay receipts. The return plan closed the source at index 7.
The metadata quorum rejected invalid and mismatched readiness signatures
before publishing the target roster.

The first lagging voter installed the leader's checkpoint at index
55. The second installed index 91. On each recipient all three group
stores changed generation. The checkpoint retained the source receipt
commitment and the application witness under the recipient's local WAL
key. Replaying the original request and a post-return increment left
the count unchanged. Direct local reads on all three targets after cold
recovery returned the original row, the advanced-cut row and the final
write made during the second absence.

The [fleet check](../../zig/bench/consensus/native_raft_return_fleet.py)
reconciled 18 live stores and 18 retained directories. All nine donor
key references still blocked retirement. The two plaintext control
runs used the same CLI. Their catalog observer accepted a complete
prior view while catching up and rejected mixed or partial placement
in the fixture tests. The final protected run gated each installation on
the owner’s local completion counter. It needed no checkpoint write
retries. An earlier run had failed on a write during voter churn. The
fixture now reuses the same idempotency key when the response is lost
or the service reports HTTP 503 or 504. All other HTTP errors fail the
write.

These runs used one host and fixed target membership. The result does
not qualify changing the returned roster or losing a volume.

### Experimental return benchmark after source replacement

The [protected replacement drill](../../zig/bench/consensus/native_raft_return_repair.py)
passed on December 29 UTC on macOS arm64. The stripped Debug CLI had
SHA-256 prefix `28b4c54f604b` and local inference disabled. QuePaxa
voter 17 replaced voter 13. The return used the second source epoch,
closed at index 10 and imported eight receipts. The two lagging Raft
targets, 16 and 14, installed snapshots at 58 and 94 respectively.
Each installation replaced three group stores. The driver recorded
zero checkpoint write retries.

After cold restart the three targets served direct reads. Recovery
reconciled 18 live stores and 26 retained directories. The donor
audit checked 98 copies, repeated after restart and rejected an
inventory missing a donor. All 12 donor keys blocked retirement.
A key outside that inventory still required voter recovery evidence.
This run covers one source replacement with fixed Raft membership
and local keys. It does not certify an arbitrary repair chain or a
provider key deletion.

### Checkpoint rotation and cold voter admission

The CLI with SHA-256 prefix `28b4c54f604b` passed the three- and
five-voter directory checkpoint cases on encrypted APFS. The first
rollover attempt dropped the old transfer key too early. A returning
voter rejected its local checkpoint at startup on both rosters.
The [corrected drill](../../zig/e2e/antfly/test_backup_restore.py)
retains both transfer keys through catch-up, verifies the new cut with
the replacement and rejects the former key alone. A retained hard link
still blocked retirement. After the test expired that link, the returning
voters reopened with only the replacement keys and served local reads
without installing another checkpoint.

The frozen-generation and replacement-voter tests passed on the same
package. After an unknown write outcome interrupted offline catch-up,
the driver began checking the original transaction receipt and exact
row before advancing the workload. It can resubmit only a write that
the server explicitly declined before commit. The offline voter then
passed catch-up. All 42 focused decision and retry cases passed.

With a clear WAL and a separately encrypted directory checkpoint, the
same CLI verified both a detached transfer and a cold snapshot tree.
An additional retained name after collection invalidated the tree for
the local audit and for mounted recovery. Keeping only the listed
retained link still blocked retirement. This check covers the listed
cold trees. It cannot discover unlisted volumes.

On the follow-up, the [transfer verifier](../../scripts/recovery/raft_transfer.py)
registers the full snapshot root with the fleet even for a standalone
transfer inventory. The final check compares both directory listings
again, including paths that were absent at the start. All 2,351 transfer
and retirement tests passed with CLI `6d42b0160db7` and library
`aec99584e2ad`. The tests include publication during verification with
unchanged directory timestamps.

The three-voter clear-WAL case passed on encrypted APFS in 32 seconds
with stripped Debug CLI `13bf960ac4cf`. The fleet derived its own
mount paths from the inventory. After a successful replay, an unlisted
independent copy invalidated both the existing observations and a new
replay. Removing the active name still left the listed retained transfer
dependent on its key.

### Restoring a schema-only UNLOGGED table

The [three Raft cases](../../zig/e2e/antfly/test_sql_restore_successor.py)
passed in 93 seconds with CLI `0e2d939fba0f` on encrypted APFS. The
stripped macOS arm64 Debug build passed 120 steps, including eight
focused restore tests. The private provisioning test also passed with
CLI `b190432a4548`.

A new destination needs one signed empty-image receipt. Overwriting
an existing destination first requires its exact predecessor fence.
The [shared phase calculation](../../zig/pkg/antfly/src/metadata/restore_staging.zig)
is used by the driver, data owner and publication writer. Previously,
the driver waited on activation even after the correct receipt arrived.

Both successful restores started with a readable source and verified
that the same reader could not select from the new table. In the
overwrite case the operator granted access after backup. The role
still worked after publication, clean adoption, replacement of the
physical root and a cold metadata restart. The test compared the
terminal proof with the original image and verified revocation on
the replacement. A conflicting primary key index caused the third
job to stop before any owner was admitted.

### Cancelling an overwrite at the old owner

Two additional [UNLOGGED restore cases](../../zig/e2e/antfly/test_sql_restore_successor.py)
passed on encrypted APFS with stripped Debug CLI `246e66a5cdbb`. The
first interrupted the old owner's metadata read before it could block
writes. The second lost the owner's successful reply after it blocked
writes. A proxy matched the original plan, table, owner and receipt.
It discarded the reply and retained no request bodies.

Both cases cancelled the accepted job once. They required a later
cancellation revision, zero published tables, the original physical
image, the same grants, a fresh write and cold recovery. The second
also checked the owner's successful release receipt for that plan.
The subsequent root replacement and restart recovered the terminal
proof of the original restore.

The focused Zig run passed eight tests in 76 build steps. A cold
[terminal proof](../../zig/pkg/antfly/src/metadata/sql/relation_lifecycle/restore_terminal.zig)
let the [delivery worker](../../zig/pkg/antfly/src/api/http_server.zig)
advance past a retired owner without publishing again. A missing proof
left a timed-out delivery pending. Changing the scope or supplying a
separately signed image with a different physical root failed.

### Signed cancellation after range admission

The two signed cold-worker cases in
[managed enrollment](../../zig/e2e/antfly/test_managed_enrollment.py)
passed in 205 seconds on the stripped Debug macOS arm64 CLI
`246e66a5cdbb` and OpenSSL 3.5.9. They used separate Raft and QuePaxa
catalogs and a protected Raft file cohort. Each restored under the
same name with a fresh reservation and the next transition generation.
After all metadata voters restarted, the original job still reported
zero published tables and the original manifest policy. Each of the
three enrolled voters retained its exact cancellation, cleanup intent,
physical range and ordered fence. The replacement document was readable.

### Plaintext downloads and protected staging

The stripped macOS arm64 Debug build of `antfly-api-restore-owner-test`
passed 42 steps and 58 tests across its two test roots. The source patch
digest over `9db1f584e8` began with `bd9e050e6189`.

The [owner fixture](../../zig/pkg/antfly/src/storage/restore_owner.zig)
uses the current plaintext writer to reproduce the v0.3.12 progress
layout. After changing the first downloaded byte, the protected owner
discarded the prefix, downloaded from the pinned source, restarted and
verified the rows and vectors. A marked plaintext physical decoder was
refused in each of the three staging locations. A logical decoder
without a physical manifest was also refused in the final cache.
The checks cover owner recovery from these files. They do not cover
an upgrade of an in-flight released cluster job.

Four [native transfers](../../zig/e2e/antfly/test_backup_restore.py) from
the pinned v0.3.12 CLI (`d9c0ce1e605d`) passed on encrypted APFS in 142
seconds with stripped Debug CLI `0e2d939fba0f` on macOS arm64. Each
restore started on the new cluster. Both Raft and QuePaxa restored
document and relational tables. The fixture stopped two data voters
after observing encrypted spool bytes, checked that the old job was
still pending and the target absent, stopped the last voter to audit
the retained files, then completed the same job after restart.

### Populated QuePaxa projections

The [encrypted grant tests](../../zig/e2e/antfly/test_context_sources_auth.py)
now check completion of dense and sparse backfill before adding another
index or submitting the next write. A queryable empty index can still
have work in flight. Each mounted index must report a current publication,
three source rows, three skips, no searchable vectors and no failures.
The three probe rows contain only a title. The test checks both milestones
and keeps the original 60-second poll for each index. If a poll expires,
the report includes only known blockers, counters and worker error categories.

With stripped Debug CLI `b190432a4548` on macOS arm64, the populated
three-shard vector and ranked graph cases passed together in 669 seconds.
They exercised grant withdrawal for embeddings, sparse retrieval, graph
walks and snippets across protected QuePaxa storage. This was one run of
two cases in `encrypted-quepaxa-derived-grants`. It does not establish a
production backfill latency bound.

### Overlapping managed inventories

Two audits of a stopped replica can report identical directory envelopes
while disagreeing on a retained checkpoint capture. A rewrap can change the
capture without touching those envelopes. The [fleet verifier](../../scripts/verify_key_retirement_evidence.py)
now compares each managed file's physical path, replica root, format and
authenticated digest across complete inventories. If a second inventory
omits the capture, or describes different bytes at the same location,
both rotation progress and final retirement stay blocked. Independent
copies retain their own key dependencies.

All 2,255 retirement checks passed on macOS arm64. The offline run covered
2,233 cases. The other 22 used stripped ReleaseFast CLI `ce6f01ba6d78`
and embedded library `ce79f2b52934`. Seven of the offline cases cover
overlapping inventories, including a retry, a nested root, a detached copy
and a live dependency on the retiring key. This evidence is local.

### Recovery roles and predecessor retirement

With macOS arm64 CLI `6d42b0160db7` and library `aec99584e2ad`,
2,547 inventory and retirement tests and 327 subtests passed locally.
The [fleet tests](../../scripts/test_verify_key_retirement_evidence.py)
reject conflicting S3 account or role names for one pinned recovery role
ID across prefixes. A new STS session is valid. When observations
conflict, the operator can still see the previous wrapping key on both
copies, but cannot publish a verified dependency manifest.

A separate run with the same package passed all 1,115 [lifecycle](../../scripts/test_managed_lifecycle.py)
and [rolling recovery](../../scripts/test_rolling_recovery.py) cases.
If provided, the operator's `before_reclaim` callback must support repeated
checks. The [lifecycle driver](../../scripts/recovery/lifecycle.py) rechecks approval after the last blocking read of
the predecessor and validates local receipt and mount pins again. In the
joint-roster test the outgoing majority disappears during that read.
The retry stops both before a first deletion and after a lost reply.
Restoring quorum permits completion with one physical deletion.

The role and joint-roster changes above are simulated. In a separate
[live quorum test](../../zig/e2e/antfly/test_managed_retirement_quorum.py)
with the same CLI and library, both Raft and QuePaxa passed on local
three-metadata, three-data clusters in 16 seconds. Two metadata voters
stopped during the final inventory read. The original file and retirement
intent survived both the lost approval and an outage retry. After voters
caught up to the approved catalog cut, a lost reply after unlink required
fresh approvals before the operator could record completion. Each backend
removed the predecessor exactly once.

The file belonged to a separate, exclusively mounted offline directory.
This tests the catalog gate. The operator must still serialize its lease
and membership changes with deletion. These runs used no cloud resources.

### Released metadata voters and index publication

On encrypted APFS, stripped Debug CLI `28b4c54f604b` passed all four
Raft verifier upgrades from v0.3.12 in 240 seconds. Both the metadata-first and
data-first orders exercised document and relational tables, verifier
enrollment, publication signatures and cold restart. Before the fix,
both data-first cases could send an undecodable catalog command to
an older metadata voter. The new proposal gate checks the decoder
floor across the cohort. Committed historical commands still replay.

The same four [verifier upgrades](../../zig/e2e/antfly/test_backup_restore.py)
from v0.3.10 (`158465942293`) passed in 237 seconds with stripped Debug
CLI `13bf960ac4cf` on macOS arm64. Two three-shard plaintext rolling
upgrades from v0.3.12 (`d9c0ce1e605d`) passed on that CLI in 97 seconds.
The document case upgraded data voters first and used the leader.
The relational case upgraded the leader first and sent requests through
the restarted voter. These two cases exercise the decoder gate on
encrypted APFS. The rolling fixture checks the plaintext roster before
any conversion of the table files.

The earlier CLI (`416ab607adac`) passed four indexed upgrades from
v0.3.12 in 367 seconds. These covered document and relational stores
on both Raft and QuePaxa. The [index publication checks](../../zig/e2e/antfly/test_index_source_proof.py)
also passed six offline cases and two three-voter restart cases in
115 seconds. A pending page may resume only after fresh authorization
for the exact frozen target and seal. Ambiguous delivery stops the
driver. Both restart cases passed again with the newer CLI
(`28b4c54f604b`). The Raft case spent 42 seconds in the test body and
the QuePaxa case spent 51 seconds.

The native return suite passed 44 cases and 35 subtests. Independently
created checkpoints at an identical index may have different ciphertext.
Reusing a single capture identity for different payload digests must
block retirement. The test fixture now models both cases explicitly.

On Linux arm64, 900 offline inventory and recovery cases passed with
one packaged case skipped. The focused 54 cases passed five times
with an unchanged directory clock simulated during entry changes.
The collector compares directory entries as well as file generations
when it rechecks a stopped replica.

### Linux arm64 ownership and object storage

The local Linux container checked the frozen package source manifest
`b08c0d1ebb4c` and `build.zig` at `72c437a513be`. These inputs include the
Linux arm64 Debug reservation for the mutation frame tests from
`7bdb0a85a1`. The base revision was `e9ab31d6f5`. The results apply
to that package snapshot, before the native return changes.

With Zig 0.17.0, one job, stripping enabled, local inference disabled
and no compiler memory overrides, the compiled image, PDF, shared
lake, mutation frame and runtime I/O checks passed 145 steps. All
112 image fixtures and four VP8 fixtures agreed between the native and
source implementations. The source lake check passed another 41 steps.
Both lake runs passed 34 cases and skipped the one that requires MinIO.

The [local MinIO test](../../scripts/test-lake-s3-integration.sh)
then passed 35 cases and all 62 build steps with
`--no-local-inference`. The test ran with networking confined to the
container. MinIO ran on loopback. A reader reopened snapshot 7 after
the managed catalog advanced to 8. An absent head, a different
incarnation and a retired generation all blocked access. Go 1.27.1
built MinIO from `v0.0.0-20250422221226-0d7408fc9969`. Its binary
SHA-256 starts with `a850c61f03ff`. This check does not qualify an
AWS account, IAM policy, object retention rule or hosted KMS.

## Earlier qualification

[PR #2011](https://github.com/antflydb/antfly/pull/2011) established the
original baseline at `2fd5922bae`. PR #2274 merged `dac7355183` at
`ff15a3270c` while checks were outstanding. Use
[the encryption design and qualification record](../../zig/ENCRYPTION.md)
for supported configurations. Track open verification work here. Check an
item only when its evidence identifies the revision, build, environment,
test or drill, and result. Reuse existing evidence where it covers the same
behavior.

## Checks for the merged baseline

- [ ] Review [main CI for the merge](https://github.com/antflydb/antfly/commit/ff15a3270c712f2b24c2ea781eaf32771c3ba202/checks).
  Record any jobs that did not run and rerun the affected checks on the follow-up branch.
- [x] Verify the final job ownership changes with a stripped Debug build.
  Exercise repair and reprocessing after a table is replaced under the same
  name. Check both the HTTP status response and deferred work on the physical
  writer. See the [writer checks](#maintenance-ownership-on-the-merged-code)
  and the [cluster restart checks](#gateway-restart-and-table-replacement).
- [x] Verify that changing a scanned generation or the managed catalog
  blocks key retirement. Repeat with a fresh inventory and confirm that
  every retained copy is accounted for before approving retirement. See
  [retained-file and catalog checks](#retained-file-and-catalog-checks).

### Checks on the merge and follow-up

- [SDK CI on the merge](https://github.com/antflydb/antfly/actions/runs/52370065052/job/161983756018)
  passed all 28 TypeScript test tasks and then failed the Antfarm directory
  comparison. The committed entry point referenced `index-CM8WpDPa.js`.
  Both Linux CI and a local rebuild produced `index-DtRehxcF.js`. The
  refresh at `fe515cf219` only changes that generated file and its HTML
  reference.
- On December 28 UTC, macOS arm64, Node 24.16.0 and pnpm 11.10.0,
  `bash scripts/ci/check.sh typescript` passed the SDK regeneration check,
  all 40 lint, type and build tasks, all 28 test tasks and the recursive
  directory comparison. The JavaScript SHA-256 starts with `d2e717ed6560`.
  The dependent Antfarm Playwright job had been skipped on the merge.
  Its Chromium project passed all 223 tests locally in 5.8 minutes with
  system Chrome, one worker and a loopback Vite preview of the same bundle.
  The browser tests use mocked API responses.
- The merge passed the license, CodeQL, AI SDK, LangChain.js and docs
  workflows. The [interrupted runner job](../../.github/workflows/recover-e2e-runner.yml)
  only handles a failed main E2E run. The two optional [owner cache
  matrices](../../.github/workflows/zig-owner-qualification.yml) require
  a schedule or additional inputs. Those three jobs did not run.
- The [Linux equivalence job](https://github.com/antflydb/antfly/actions/runs/52370065206/job/161998986137)
  linked and ran the stripped lake target, then failed linking the same
  target with debug information for MinIO. The [production ownership
  job](https://github.com/antflydb/antfly/actions/runs/52370065206/job/161998986046)
  reported the same ELF unwind relocation error for a read-session test
  and a separate inferred error-set cycle in restore inspection.
  The follow-up uses `-Dstrip=true` for both jobs. The script still
  requires the live MinIO completion marker and checks the installed
  archives for expected and misplaced definitions. At `de304f6a04`,
  descriptor inspection cannot initialize a restore owner. Both native
  Linux jobs still need a successful run on the follow-up.
- On December 28 UTC the [S3 integration script](../../scripts/test-lake-s3-integration.sh)
  at `73117f2225` passed 35 tests without skips on macOS 27.0.1 arm64,
  using stripped Debug and a loopback-only MinIO server built with Go
  1.27.1 from `0d7408fc9969` (binary SHA-256 prefix `bc930770198b`).
  The live completion marker confirmed that the worker reopened snapshot
  7 after head 8 was committed. It rejected a missing catalog head, a
  different table incarnation and a retired pin. This exercises the
  local S3-compatible service. Hosted AWS checks remain deferred.
- On December 29 UTC, the same [fixture](../../scripts/test-lake-s3-integration.sh)
  with the changes in `7acd5c9378` passed 35 tests on Linux arm64.
  All 50 build steps succeeded with Zig 0.17.0 in Debug and
  `-Dlocal-inference=false -Dstrip=true -j1`. The test executable
  had SHA-256 prefix `2ce7bcff21b8`. The source snapshot used
  `759bf47f62` and the pending Zig package edits, with file checksum
  manifest prefix `0b1b77323eb4`. The isolated Debian container
  used a numeric user, curl 7.88.1 and a local MinIO server built for
  Linux amd64 from the pinned module (`67d6b4e0159c`). The completion
  marker confirmed snapshots 7 and 8 and all three rejection cases.
  Rosetta could not launch the x86 Zig build runner. The Arm result
  leaves the native x86 CI checks open.
  To run this storage fixture without the model runtime, use
  `scripts/test-lake-s3-integration.sh --no-local-inference`.
  The default uses the same flags as the owner workflow so CI can
  reuse its build. Both paths use `-Dstrip=true -j1`.
- On macOS arm64, `76d14f854b` passed all 67 build steps for
  `runtime-archives` with shared image and lake ownership,
  `-Doptimize=Debug -Dlocal-inference=false -Dstrip=true -j1`.
  [The symbol verifier](../../zig/tools/check_owner_archive_symbols.py)
  accepted all eight archives with `--no-local-inference`. It checks
  for stale inference archives and misplaced definitions. Full
  inference-enabled builds still require both inference archives.
- The [artifact full-text scale job](https://github.com/antflydb/antfly/actions/runs/52376973779/job/162007518992)
  was cancelled during its build. On December 29 the
  [same test](../../zig/e2e/antfly/test_artifacts.py) passed on macOS
  arm64 in 1,406 seconds with `ANTFLY_ARTIFACT_FULL_TEXT_SCALE=1` and
  the stripped Debug CLI `b36da18c7666` described below. The test
  required three shards, at least 1,000,001 indexed chunks and at least
  750,000 on the busiest shard. The original CI job remains cancelled.

### December 29 UTC default text, replication and snapshot installation

After [PR #2286](https://github.com/antflydb/antfly/pull/2286), the
macOS arm64 package at source diff `e7ee1696cade` over `9db1f584e8`
passed 175 build steps and 205 tests. Zig 0.17.0 used
`-Doptimize=Debug -Dlocal-inference=false -Dstrip=true -j1`.
SHA-256 prefixes identify the CLI `b36da18c7666`, library `390d58264def`
and recovery driver `dc84270f1497`. The library export check found
177 public functions. The driver passed 11 managed replacement cases
and both controlled replica cases.

- On this CLI the two [implicit text access cases](../../zig/e2e/antfly/test_context_sources_auth.py)
  passed on Raft in 21 seconds and QuePaxa in 55 seconds. Ranked and
  count-only queries followed the permissions on the chunk source.
  The control query on an independent index still worked. The generated
  answer cases checked JSON and streaming delivery during withdrawal.
  The suites now require 45 Raft and 50 QuePaxa cases. These were four
  selected runs. The offline transport suite passed 1,323 tests.
- On encrypted APFS, all three `encrypted-managed-sql` cases passed
  in 1,069 seconds. Both shared and separate roles exercised OpenPGP
  import, cold reopen and decryption revocation. The sparse join used
  256 additional rows with 60 KiB payloads. Its receipt verified
  leader failover, withdrawal of decrypt access, continued access to
  public data and spill cleanup. This was a Debug correctness run.
- PostgreSQL 18.7 verified protected spool provisioning, rewrap, offline
  copy and rekey. QuePaxa resumed logical replication after a cold mount
  loss, a voter replacement and a range merge. A live detach refused
  startup but returned a generic SQL error. The owner and listener now
  exchange an explicit mount status across the compiled library boundary.
- The [temporary index ownership case](../../zig/e2e/antfly/test_pgwire_transactions.py)
  passed in 86 seconds. An earlier insert after index replacement received
  a confirmed serialization abort. The fixture only retries that error
  in autocommit mode after reading the expected rows on the same connection.
  It never retries DDL or a write with an unknown outcome.
- The native snapshot case streamed 16,384 receipts ahead of a managed
  primary. Its transfer reader used a fixed 1 MiB allocator. The encrypted
  input, recipient writer, manifests and databases have separate budgets.
  The test checked the recipient key, rejected the donor key and verified
  the projected receipts. A separate retained reader used a 512 KiB
  allocator without recipient page conversion.

### December 29 UTC local build and restore checks

The macOS arm64 builds in this section used Zig 0.17.0 with
`-Doptimize=Debug -Dstrip=true -Dlocal-inference=false -j1`. SHA-256
prefixes identify the source diffs applied to `9db1f584e8` on the build
host and the binaries copied back for local checks. The server package
below predates the build scheduling changes from [PR #2296](https://github.com/antflydb/antfly/pull/2296).

- On source diff `a0b64caa1243`, the managed recovery and HTTP artifact
  suites passed 68 and 63 focused tests. They include a higher-term ballot
  for a pinned checkpoint command, replay of a TEMP UNIQUE command after
  disconnect, and the scoped identities of empty Cypher reads. Six more
  test executables passed 34 cases covering catalog recovery, concurrent
  index admission and TEMP and UNLOGGED ownership across cold reopen.
- On source diff `ee19a32d110b`, CLI `650fd5619324`, library
  `36aace6647a7` and recovery driver `83141b5d9dd4` built together.
  The library exposed 177 public functions. The driver passed all 11
  managed replacement checks, including learner replay and interrupted
  successor installation.
- Against that library, the local Go module ZIP `e6349ab5bb97` passed
  11 selected recovery and authorization tests. The TypeScript storage
  suite passed 10 tests and the Rust encrypted Lite connection test
  passed. Python passed 33 file-encryption and native
  [archive comparison](../../scripts/bench/test_embedded_archive_export.py)
  cases. The remaining packaged directory restore passed separately
  after setting `ANTFLY_BINARY` to the matching CLI.
  These bindings check a whole-file AFB digest before publishing a
  generation under the destination's keys. A separate Go probe linked
  against the earlier ABI v3 library `1da008473877` and returned
  `Unsupported` for the missing file import operation.
- The [mounted inventory](../../scripts/test_frozen_inventory.py) and
  [retirement](../../scripts/test_verify_key_retirement_evidence.py)
  suites passed 2,724 cases with two skips, using CLI `2bcfe8351c9d`
  and the sibling discovery change in `bff621819a`. A narrow
  `group-N/table-db` inventory must account for adjacent staged exchanges,
  frozen images and sealed generations. These are local files and
  synthetic fleet inventories.

### December 29 UTC storage, recovery and reader checks

The following checks used the same macOS arm64 stripped Debug settings
and source-diff convention as the [local build checks](#december-29-utc-local-build-and-restore-checks).

| Build | What passed |
| --- | --- |
| CLI `650fd5619324` | Both [live rotation](../../zig/e2e/antfly/managed_rotation_retention.py) cases passed in 464 seconds. With Raft and QuePaxa metadata, each stopped voter supplied its capture, selector, generations and envelopes. After cold recovery the verifier checked all three together, including the dependencies of the old copies. |
| CLI `650fd5619324` | The [statement producer cases](../../zig/e2e/antfly/test_context_sources_auth.py) passed for one and three shards on each of encrypted volumes, Raft and QuePaxa. They check owner and API key filters. |
| Diff `a0a6644aad01`, CLI `a14f45cc8d09` | The three `statement-selector-grants` checks passed in 70 seconds. The SQL and Cypher statement cases in `encrypted-standby-recovery` passed in 71 seconds with two verified APFS remounts. |
| Diff `38e098c7e766` | The 13 C backup checks passed. They cover file import, staging, alias rejection and protecting the mounted keyring of a second handle. |
| Diff `2f35a861962e` | The Lite command suites passed 40 checks, including stage replacement and keyring aliases. The HTTP artifact and managed recovery suites passed 64 and 41 checks, including ranked worker admission and a membership barrier on a fresh authenticated route. |
| Diff `6f8169a7f31d` | All 26 metadata admission tests and 652 protected-storage and hot-standby tests passed without skips. A truncated read shares the original deadline and cancellation state. Ambiguous mutations are never replayed by that retry path. |
| Diff `a0a6644aad01`, CLI `a14f45cc8d09` | The shared-role and separate-role replacement cases passed. A separate 1,142-second run of `test_clustered_managed_relational_range_reads` passed the wide, sparse 256-row case, leader failover, decrypt revocation, retained public access and spill cleanup. |
| Diff `adf95c05ed95`, CLI `cbe06e763267`, recovery driver `fe98db242b5a` | 127 packaging and 74 SQL command producer tests passed. A lost BEGIN or FINISH response requires an exact durable work record. A missing execution permit remains unresolved. The four cold replacement and supersession tests passed in 469 seconds with Raft data and both metadata backends. The native journal check included converted stores, both key dependencies and a strict inventory after reopen. |
| Library `bcc0788b533a` | File backup and restore checks passed in the local Go module ZIP (`412fe94c7b44`, 11 tests), Python (34, including the native archive round trip), TypeScript (12) and Rust (one encrypted connection case). The Python and TypeScript fallbacks for older ABIs only write to a new path. |
| Diff `dda78847d7cc`, CLI `f432cf98f226`, recovery driver `5c34b2cc12b5` | Five data runtime tests and 89 native routing and retirement tests passed. The latter include TEMP and UNLOGGED index cancellation on the exact draining image. A superseding boot cannot reuse an unrelated job. |
| CLI `f432cf98f226`, v0.3.10 writer `158465942293` | The [released transfer matrix](../../zig/e2e/antfly/test_backup_restore.py) passed all 28 cases in 2,464 seconds. The runner verified 28 encrypted APFS remounts. The 16 Raft and 12 QuePaxa destinations covered document and relational data, 22 encrypted portable backups and six native backups. |
| Diff `46f65d7bdc14` | All 326 catalog and 60 relation namespace tests passed. Replay checks include duplicate prefixes of ordered Raft batches and the catalog roots stored in snapshots. |
| Diff `f919619c2618`, CLI `1de62544e2f8`, library `d9902b3e3216` | All 143 build steps and 36 managed SQL tests passed. The library passed its export check and all 39 [Python protected table tests](../../py/packages/embedded/tests/test_protected_tables.py), including 19 cases selected for migration and interruption. The [transport](../../scripts/test_local_transport.py) and [standby inventory](../../scripts/test_standby_inventory.py) suites passed 1,404 local tests. |

With library `d9902b3e3216`, the interrupted field-copy case also passed
at 32,768 rows in 121 seconds. It rejected the wrong digest, missing file
and replacement source, recovered the original file and resumed at a
durable 256-row boundary. A verified copy published after the source
was taken offline. The test checked masked and decrypted reads.

Using PostgreSQL 18.7 `pg_recvlogical` and CLI `1de62544e2f8`, the
[protected replication cases](../../zig/e2e/antfly/test_pgwire_replication.py)
passed for a missing spool on cold open, voter replacement and an online
merge of two out of three QuePaxa ranges. These three tests took 381
seconds together. The binary predates the live mount checks.

The managed SQL range test observed a `40003` reply to a grant in an
earlier run. If a grant has no receipt, the test compares the exact user
and role instances with the authoritative catalog and requires a single
generation advance. It never repeats the grant. The reply alone cannot
identify which acknowledgment was lost. The passing range run predates
the producer changes in `adf95c05ed95`.

With CLI `1de62544e2f8`, the two selected column-replacement cases passed
in 178 seconds with shared and separate roles. Each replayed a caller-supplied
OpenPGP packet, reopened the encrypted store, lost decrypt access, retained
public reads and verified that import markers were absent. A separate
range run on this binary returned `40003` during pgwire startup after a
voter loss, before sending the grant. That result cannot identify the
unacknowledged startup write. It does not establish a successful range run.

On the same CLI, all six [standby cases](../../zig/e2e/antfly/test_standby.py)
passed in 489 seconds with six verified encrypted APFS remounts.
The cases cover SQL and Cypher statement grants, ranked graph access,
context vectors, artifact source access and metadata signing-key activation
and retirement. The recovery driver `5c34b2cc12b5` also passed the 11
selected managed replacement checks without skips or leaks.

On a second macOS arm64 host, the same CLI passed the
[TEMP index ownership test](../../zig/e2e/antfly/test_pgwire_transactions.py)
in 87 seconds. The initial host had insufficient storage for the standalone
fixture. The runner kept the production free-space threshold in effect.

The local checks included 295 storage architecture checks and 6,754 offline
recovery tests with 327 subtests passed. The recovery tests include local,
kind, GCP and AWS inventories, retained dependencies and rotation.
Hosted credentials, network paths and restore permissions still require
an approved deployment drill.

The first indexed transfer run from v0.3.10 (`158465942293`) to
`a14f45cc8d09` passed both document cases and the QuePaxa relational case.
The Raft relational case stopped on the first cross-range write with
one voter offline. It received a confirmed precommit abort. A successful
restore and read alone do not demonstrate write availability after voter loss.

With `f432cf98f226`, both Raft indexed upgrades from the same release
passed in 211 seconds, including two verified APFS remounts. A restored
protected group now waits for the local durable decoder floor before
reporting completion. The relational case performed its first cross-range
write with one voter offline, then checked the rejoined voter. No extra
write or extended deadline was needed.

### December 29 UTC checkpoint elections and session ownership

The [checkpoint election drill](../../zig/e2e/antfly/test_managed_checkpoint_replacement.py)
passed with both metadata backends on CLI `650fd5619324` in 220 seconds.
Each fixture used a protected Raft data group. It paused the old leader
after approvals, observed a mixed-term refusal and retained the original
publication command across operator restarts. A stale retry returned HTTP
409 after convergence. The operator superseded the ballot under the same
reservation, collected fresh approvals and published. All three replacement
voters reopened with the expected rows. The local transport runner verified
the following evidence (report SHA-256 prefix `363dc4972af1`).

| Metadata | Successors | Data term | Published revision | Cold revision | Cold applied index |
|---|---|---|---|---|---|
| Raft | 4, 6, 7 | 2 → 3 | 933 | 933 | 8 |
| QuePaxa | 4, 6, 7 | 2 → 3 | 823 | 823 | 8 |

On the same CLI, the [PGWire ownership test](../../zig/e2e/antfly/test_pgwire_transactions.py)
passed in 77 seconds. A repeat left the peer idle beyond its 60-second
timeout. The fixture now checks the permanent rows over that same peer
between TEMP index generations. It passed in 94 seconds with the default
timeout. The owner dropped and recreated an index with different columns,
retained primary-key enforcement, and disconnected. The peer observed
namespace retirement, duplicates in the permanent table and uniqueness
on the UNLOGGED table until it dropped that index itself.

### Catalog routing after the QuePaxa merge

At `73117f2225`, a distributed unique-index build uses the metadata group
that authorized the table and its ranges. Preparation on a metadata voter
routes both catalog and owner-identity reads to those data groups. A peer
that omits the group in its transient prepare response cannot start this
build. Upgrade the participating metadata and API servers before issuing
this DDL. The change does not rewrite stored tables.

On December 28 UTC the stripped macOS arm64 Debug CLI `e6e5f5364e81`
passed both cold-owner index cases in 91 seconds on encrypted APFS.
Each case rebuilt a quorum, published a unique index through a metadata
voter, rejected a duplicate under a new primary key and checked all three
metadata roots for stray data directories. The distributed read suite
passed nine tests. The 46 publication retry tests included rejecting a
second generation conflict, another table, a different token and a
superseded schema. The index observer never replays DDL.

On the same build the [managed SQL range case](../../zig/e2e/antfly/test_managed_enrollment.py)
passed in 1,005 seconds on encrypted APFS. It checked a 256-row sparse
join across leader failover, revoked decrypt access, retained public
access and checked spill cleanup. Nine stripped Debug tests at
`0789382a3c` exercised the mounted SQL index and catalog recovery paths.
They accept a refreshed status only for the acknowledged owner and
schema. This measurement includes fixture setup and correctness checks.

Commit `a923f5afe1` includes [PR #2284](https://github.com/antflydb/antfly/pull/2284)
at `5edcd14af2`. The table owner can be remote even when the caller
owns the metadata catalog. A local read on that metadata voter had two
observable outcomes. QuePaxa could not find a storage owner. Raft could
create a local table directory without an envelope, blocking the next
stopped-voter rotation.

On December 28 UTC, stripped Debug CLI `d64ae44d4dff` passed both
[rolling catalog rotations](../../zig/e2e/antfly/test_backup_restore.py)
on macOS arm64 with encrypted APFS volumes in 205 seconds. All three
metadata issuers retained their own repair and reprocessing records, hid
other issuers' records and had no data table directories. The test
checked the mounted account and catalog envelopes before proceeding.
Both [cold SQL index cases](../../zig/e2e/antfly/test_relational_integrity_recovery.py)
passed in 153 seconds on the same build. They created a unique index
from metadata after a full voter restart, read the receipt at a data
gateway and rejected a cross-range duplicate. Both gateway replacement
cases passed in 51 seconds.
The twelve packaged artifact and backup signature checks passed on the
same CLI, including the generator key change.

With library `4a9e94943501`, 441 index and rotation tests and 178
stopped-voter tests passed. The focused artifact HTTP and reprocessing
suites passed 128 tests, and the distributed availability and relational
index publication suites passed 176 tests. All used stripped Debug.

Separately, before the merge, stripped Debug CLI `35f101e9d318` passed
43 Raft and 48 QuePaxa [derived grant cases](../../zig/e2e/antfly/test_context_sources_auth.py).
Both mixed LEANN lost-volume cases also passed on encrypted APFS in
619 seconds total. Partially recovering a detached primary or journal
leaves the rest of that disk unresolved. A live graph replacement
invalidates that readiness sample. The stopped inventory still requires
a stable generation.

### Checkpoint recovery and retained copies

The December 28 UTC stripped Debug run on macOS arm64 passed 305 tests
across the managed Raft proof, index publication and resolver suites.
It includes the historical-reporter substitution case at `f39ea6732d`
and the prepare response at `73117f2225`. All 282 architecture checks
passed. With CLI `e6e5f5364e81` and library `0c86f58887bf`, the local
transport, kind recovery and kind receipt tests passed 1,673 checks.
These include packaged controls and simulated Kubernetes responses.

On the same stripped Debug build, all 19 cases in
[`checkpoint-verifier-archive`](../../scripts/recovery/local_transport.py)
passed in 46 seconds. They cover the released child and foreign key
enrollments, missing signers, verifier promotion, root replacement and
a change of post-quantum key on the same root.

At `e64b5590de`, seven offline suites for AWS, GCP, retained backups and
[fleet retirement](../../scripts/verify_key_retirement_evidence.py)
passed 3,555 tests and 327 subtests in 153 seconds using these binaries.
Conflicting AWS default-key flags block retirement even for empty scopes.
An incomplete S3 or GCS restore cannot clear a dependency. A readable
GCS generation cannot use a soft-delete restore token. The fixtures
exercise receipt validation without contacting a cloud provider.

On the same CLI, all five [peer recovery cases](../../zig/e2e/antfly/test_post_quantum_ingress.py)
passed in 457 seconds. The runner verified five encrypted APFS remounts.
Raft covered both listener layouts and a rolling TLS change. QuePaxa
covered cold recovery and a rolling change.

One [Raft voter replacement](../../zig/e2e/antfly/test_managed_checkpoint_replacement.py)
returned `MetadataMutationOutcomeUnknown` both at publication and on the
retry pinned to the operator journal. The fresh Raft run passed in 118
seconds. There was no evidence establishing the first publication's
outcome. The fixture now checks the approved leader, term and installed
index again after collecting approvals and before the first publication.
It never changes the ballot during retry. Both backends passed on fresh
clusters in 213 seconds and on encrypted APFS in 222 seconds. These
new runs do not certify recovery of the first journal.

After replacing a data voter, QuePaxa rejected an installation proposal
with a definite `MetadataMutationNotApplied`. The owner now retries the
exact command once within its original deadline. The two cold replacement
cases passed in 258 seconds with stripped Debug CLI `7360b48cc08e` on
macOS arm64. This run predates the additional outbox verification below.

At `b3fd2ffff5`, 122 stripped Debug proof tests passed on macOS arm64.
The [checkpoint controller](../../zig/pkg/antfly/src/metadata/managed_checkpoint_plan.zig)
lost both replies to ballot collection and observed a different reporter
on retry. It retained the pin when a file was missing or the evidence
digest changed. The original ballot could be confirmed separately from
the new voter's authority to approve it.

At `c820daf5de`, 23 data storage and runtime tests and five linked owner
tests passed in stripped Debug. A cold FK inspection after rename requires
the exact prepared retirement ticket. Both physical and linked standby
probes reject symlinks and missing keys on enrolled paths.

On macOS arm64 with Python 3.12.11, CLI `7360b48cc08e` and library
`4a9e94943501`, 3,227 managed, retirement and retained backup cases
passed at `0e9e93e1d0`. A fresh directory hash alone cannot account for
a retained Lite file outside the managed catalog. Stopped and mounted
replicas need verified evidence for each nested or renamed primary.
The kind recovery, volume and receipt suites passed 517 cases at
`342c9817a8`, including the packaged key rotation check. The new checks
pin the source and restored files across pod replacement. These tests
used local fixtures. A fresh cluster run must supply the new measurements.

### Maintenance ownership on the merged code

On December 28 UTC, the Zig sources at `ff15a3270c` passed 405 test
executions on macOS arm64 with Zig 0.17.0, including both sides of the
compiled storage boundary. No tests skipped, failed or leaked. The run
used Debug with `-Dstrip=true -Dmetal=false -Dcuda=false -j1` and these
targets.

- `antfly-api-artifact-http-test` rejected a repair or reprocessing
  job when the original table ID no longer matched. Catalog-backed jobs
  with no recorded owner also failed without an HTTP principal.
- `antfly-artifact-execution-policy-local-api-test` and `antfly-privacy-test`
  checked cursor identity and the owner attached to a privacy scan.
- `antfly-storage-owner-test` with
  `-Dstorage-owner-test-filter="opaque storage owner rejects detached artifact jobs"`
  exercised the [compiled writer](../../zig/pkg/antfly/src/storage/kernel_owner_test.zig).
  It rejected stale repair and scan requests, deferred submissions and
  both extraction and invocation observations.

At `2d9b607941` all 276 [architecture checks](../../scripts/ci/test_zig_scratch_policy.py)
passed. They include the coordinator handoff for ordinary repair, durable
cancellation and reprocessing. A changed physical owner stops a deferred
page before the caller can record an individual document failure.

Stripped Debug CLI `01bfa7f44958`, built from the merged Zig sources
with the current OpenAPI files, passed six HTTP and backup checks.
[Same-name replacement](../../zig/e2e/antfly/test_artifacts.py) returned
404 on status, advance and cancellation for a model rotation, an ordinary
reprocessing job and a repair job. No old cursor or job ID appeared.
The [backup check](../../zig/e2e/antfly/test_backup_inspection.py)
verified offline repository signatures. On this build the two focused
native writer runs passed six tests covering hosted repair, shard requests
and remote repair routing. The SQL relation binding check for native
restore acceptance also passed. CLI `01bfa7f44958` and SDK `2a7ed385f830`
passed 49 selected native inspection and retirement tests.

### Gateway restart and table replacement

The [cluster test](../../zig/e2e/antfly/test_distributed_artifact_replay.py)
first demonstrated a different problem on the same merged CLI. On **both**
Raft and QuePaxa, two data gateways returned repair job ID 1 for unrelated
requests on the same table. A request sent to the other gateway could
address its job. The distributed repair store also lacked the persistent
journal used by reprocessing.

On December 28 UTC the [recovery runner](../../scripts/recovery/local_transport.py)
at `6eee4cab41` passed both cases with stripped Debug CLI `35f101e9d318`
on macOS arm64, Darwin 27.0.0, Python 3.12.11, on disposable encrypted APFS
volumes. Run the two cases together with the E2E Python environment.

```sh
case_name=test_distributed_artifact_replay.py::test_distributed_maintenance_jobs_reject_recreated_table_after_issuer_restart
zig/e2e/antfly/.venv/bin/python -m scripts.recovery.local_transport \
  --focus encrypted-replica-recovery --binary zig/zig-out/bin/antfly \
  --case "${case_name}[raft]" --case "${case_name}[quepaxa]"
```

Each case issued repair and reprocessing concurrently on each of two
gateways. The peer refused all operations on the other gateway's IDs.
After an abrupt issuer stop the rotation plan named exactly four primary
key owners, covering the session, table, change journal and job journal.
The test resumed an interrupted rewrap, verified each envelope with the
successor alone, rejected the old key and scanned the stopped replica for
both cursors before and after rotation. After restart the jobs matched
their complete original responses. Once all three gateways observed a
new physical table ID under the same name, all three rejected status,
advance and cancel on every old job. New jobs remained cancellable.
Twelve additional HTTP, model rotation, manifest and signature cases
passed on the same CLI.

This CLI includes the shared journal and counter changes in `acee1382c5`
and predates its additional startup checks for orphaned markers, malformed
IDs and parser allocation failures. The native job targets with those
checks passed 87 executions with no skips or leaks. The 277 architecture
tests and 1,149 local transport tests passed.

The initial QuePaxa row-move check also exposed a transient 503 from an
in-flight dependency wait. The [HTTP release check](../../zig/pkg/antfly/src/api/httpx_handler.zig)
at `af2e3db824` checks the original admission and current row before
responding to an unavailable poll. Four focused tests passed and
`35f101e9d318` passed the previously failing case on the same machine.
A row that is confirmed hidden gets 404. An unavailable read alone
cannot establish that a row moved.

### Retained-file and catalog checks

At `8236b9601f`, the [native lifecycle tests](../../scripts/test_managed_lifecycle.py)
ran on macOS arm64 with Python 3.12.11 and the stripped Debug SDK
`56a54f87d386`. All four combinations of table type and inventory change
passed. The two existing cold rewrap tests passed alongside them. The
combined run of `test_managed_lifecycle.py`, `test_recovery_authority.py`
and `test_verify_key_retirement_evidence.py` passed 2,870 tests in
349 seconds with the same SDK and stripped Debug CLI `50a1b7ccd337`.

| Change during inspection | Result on the next complete scan |
|---|---|
| Replace the closed predecessor with identical encrypted bytes on a new inode | The original inspection failed. Reopening authenticated both versions. They shared a file ID and required different wrapping keys. |
| Create a second managed table after the initial catalog read | The original inspection failed. The fresh scan covered both active tables and the retained predecessor. |

The [fleet tests](../../scripts/test_verify_key_retirement_evidence.py)
also changed an active or retained file after the local scan and before
the final decision. Each interrupted decision and each stale retry returned
`unverified` without a dependency manifest. Updating only the tree digest
still failed when a third file lacked a descriptor. Including that file
accounted for all six file and field dependencies and identified the sole
remaining use of the retirement key. After removal, the verifier required
a matching reclaim receipt before reporting `verified_clear`. The other
retained predecessor stayed in the manifest. These cases use synthetic
fleet inventories and do not authorize retirement in a hosted environment.

With CLI `35f101e9d318` and SDK `2a7ed385f830` on the same host, 1,403
tests and 327 subtests passed across the [AWS](../../scripts/test_verify_aws_storage_encryption.py),
[Google Cloud](../../scripts/test_verify_gcs_retirement.py), [kind](https://github.com/antflydb/antfly/blob/87e94cbc29c3d37da7959b454b13d1b5f02df142/scripts/test_kind_recovery.py),
[dependency](../../scripts/test_key_dependency.py) and [transport](../../scripts/test_transport.py)
suites. The tests used simulated providers and local files. Nine focused
issuer inventory and stopped-voter tests passed, including a missing
volume, a fresh issuer and a cold catalog receipt. These runs used no
hosted recovery identity or deployed endpoint.

## December 28 UTC local qualification summary

Server IDs below are SHA-256 prefixes of stripped Debug binaries tested
on disposable macOS arm64 clusters. A pass applies to the named scenario.
The [recovery runner](../../scripts/recovery/local_transport.py) currently
selects 75 encrypted replica cases. This record combines focused reruns.

| Scenario | Verified behavior | Evidence |
|---|---|---|
| Mixed LEANN replacement | Generated and external indexes retained ownership across chained voter replacement. Rotating the wrapping key kept the predecessor dependency visible. | [Replacement and buffer loss](../../zig/e2e/antfly/test_backup_restore.py) on `98a17de3b49a` |
| Interrupted rejoin | Raft and QuePaxa both served from two cold majorities and rotated all three voters without regenerating embeddings. | [Rejoin](../../zig/e2e/antfly/test_encrypted_mixed_rejoin.py) on `ce010794a173` |
| Splits, merges and restored voters | Five split cases, seven merge cases and three QuePaxa restore cases passed after the main merge. | [Encrypted membership](#encrypted-membership-after-the-catalog-merge) |
| Retained index generations | The archived primary and the replacement kept different text, graph and vector results and required independent keys. | [Closed writer inventory](#closed-writer-inventory-and-checkpoint-identity) |
| Peer TLS | Six peer cases and four additional encrypted volume remounts passed. | [Local TLS coverage](#local-peer-and-relay-coverage) on `330220fc95e2` |
| Packaged signed restore | All six client variants preserved the original document version across cold recovery and reuse of the old table name. | [Signed SDK recovery](#december-28-utc-cold-rejoin-signed-sdk-recovery-and-standby) on `242a44a92a32` |
| QuePaxa recovery | Quorum loss, per-shard rosters, five-voter recovery and a full data voter replacement after restore takeover passed. | [Three restore cases](../../zig/e2e/antfly/test_backup_restore.py) on `fbd96d0bebe2` and [takeover](#december-28-utc-workflow-admission-and-restore-takeover) on `b3169a1dd208` |
| Managed checkpoint replacement | Both Raft and QuePaxa replaced a voter, reopened twice and retained four rows and the revoked field grant. | [Four physical roots on an encrypted volume](../../zig/e2e/antfly/test_managed_checkpoint_replacement.py) on `16f4e28430b5` |
| Remote grants | Both backends withheld a completed ranked page, highlights and buckets after revocation. They also denied withdrawn document, graph and shuffled join permissions. | [Remote reads](../../zig/e2e/antfly/test_remote_document_revocation.py) on `f1fe2bfcedd1` and [graph and joins](../../zig/e2e/antfly/test_context_sources_auth.py) on `afa57497c2ff` |
| Derived data | Readers lost protected vector access during summarization. Ranked input, highlights and dependency checks held after promotion. | [Summary](#december-27-vector-grants-rewrap-and-merge-checks) on `2cef84ac806a` and [direct ranking checks](#generated-ranking-input-and-standby-promotion) on `5191a4d1b382` |
| Managed columns | Both role layouts, a 256-row sparse join, failover and prepared reads after revocation passed. Mixed joins checked grants on each protected table. | [Managed SQL](#december-27-managed-sql-on-the-checkpoint-build) on `16f4e28430b5` and [three-table joins](#prepared-joins-with-two-protected-inputs) on `50a1b7ccd337` |
| File lifecycle | Stopping a migration verifies the published prefix. Cancelling a verified retirement preserves the files and excludes reclaim under the cancelled receipts. | [Migration](../../scripts/managed_fleet.py) at `003695ad2a` and [retirement](../operations/managed-retirement.md) at `d889e35706` |
| Standby authorization | The encrypted metadata seed, context vectors, artifact sources and ranked graph grants passed together. A later APFS remount preserved a row withdrawal for an existing bearer. | [Standby and receipt evidence](#december-27-standby-and-receipt-evidence) on `d2abce32926e` and [row withdrawal](#december-28-utc-cold-rejoin-signed-sdk-recovery-and-standby) on `242a44a92a32` |
| Cluster admission and recovery | Voters must finish replay before contributing to readiness. An interrupted recovery discards scratch references while retaining observations of external files and permissions. | [Catalog merge and recovery retries](#december-27-catalog-merge-and-recovery-retries) |
| Raft key retirement | Both one- and two-shard voters drained or recovered from outage. The two-shard outage kept the retired disk in the rotation audit. | [Standalone WAL controls and replacement](#december-28-utc-wal-controls-and-membership) on `df96ddab9f53` |

## Local correctness and architecture

For a change to one recovery scenario, list its exact pytest IDs, then
run just the affected case. From the repository root on a host equipped
for the encrypted standby fixture, use the E2E Python environment.

```sh
zig/e2e/antfly/.venv/bin/python -m scripts.recovery.local_transport \
  --focus encrypted-standby-recovery --list-cases
zig/e2e/antfly/.venv/bin/python -m scripts.recovery.local_transport \
  --focus encrypted-standby-recovery --binary zig/zig-out/bin/antfly \
  --case test_standby.py::test_standby_metadata_seed_activation_and_retirement
```

Repeat `--case` for more IDs. Quote IDs containing brackets. Selected
runs check the original case evidence and emit a separate
`local-loopback/selected-cases/` scope. Omit `--case` to qualify the
entire focus. Keep the full focus for changes to shared fixtures or
suite membership.

- [x] Verify mixed generated and external LEANN indexes through voter loss,
  source replacement, rejoin and rolling key changes on Raft and QuePaxa.
  Check rankings, stopped files, retained copies and provider request counts.
- [x] Verify QuePaxa restore authority, merge outcomes and session deadlines
  across membership changes. Include stale authority and interrupted recovery.
  See [takeover and retry](#december-28-utc-workflow-admission-and-restore-takeover),
  [adoption and rollback](#december-28-utc-handoff-authority-changes-and-retirement)
  and [session limits](#december-28-utc-session-limits-split-visibility-and-retained-files).
- [x] Audit inherited protection for secondary indexes, scratch, derived
  artifacts and checkpoints. Require each retained generation to appear in
  the key inventory and block retirement when evidence is incomplete.
  See the [local coverage and limits](#december-28-utc-index-protection-and-retained-generations).
- [x] Check row and field revocation across remote reads, joins, graph and
  ranked search, embeddings, snippets, generated answers and standby promotion.
  See [remote and derived cases](#december-28-utc-local-qualification-summary)
  and [prepared joins](#prepared-joins-with-two-protected-inputs). The
  evidence covers these fixtures and their documented grant combinations.
- [x] Reconcile durable proof families with mandatory ML-DSA-87 and historical
  verification policy. Keep fixtures for released signed artifacts and
  released plaintext upgrades. Remove compatibility with PR-only formats.
  See [proof inventory and activation](#december-28-utc-proof-inventory-and-activation)
  for the distinction between policy checks and historical vectors.
- [x] Exercise resumable migration, rewrap, rotation and restore through crash
  and retry boundaries. Verify progress, cold reads and quorum before retirement.
  See [restart and successor checks](#december-28-utc-restart-approval-and-retained-storage),
  [quorum loss](#december-28-utc-enrollment-joins-and-recovery-gates)
  and [restore receipts](#december-28-utc-checkpoint-membership-and-retained-restore-receipts).
- [x] Update the coverage record with tested boundaries and unresolved cases.
  See [December 27 replacement and authorization reruns](#december-27-replacement-and-authorization-reruns).

## Deployment qualification

- [x] Run local and kind recovery scenarios against an isolated fixture.
  See the APFS rotation and live kind evidence below.
- [ ] Qualify GCP volumes, retained backups, KMS and recovery identities in an
  approved environment. Reconcile Antfly dependencies with Colony inventory
  and operator observations before retiring any key.
- [ ] Verify required hybrid TLS on each deployed client, proxy, peer,
  object storage and KMS connection. Record negotiation and rejection results.
- [x] Keep AWS recovery checks available for offline testing. Defer hosted
  AWS runs and Colony rollout until separately authorized.

## Feature and performance coverage

- [x] Extend protected SQL plans, mixed-storage joins and PostgreSQL
  pgcrypto interoperability tests. Document the supported functions.
  See [protected joins and wire values](#protected-joins-and-wire-values)
  and the [SQL function list](../reference/sql-cryptography.md).
- [x] Consolidate shared Raft and QuePaxa persistence and inventory handling
  where their durability and ordering guarantees agree.
  See [common journal and staged inventory](#december-28-utc-restart-approval-and-retained-storage).
- [x] Measure large restores, backup throughput, peak memory, encrypted index
  builds and queries with `-Doptimize=ReleaseFast -Dstrip=true`. Record dataset
  size and comparison baseline. Use focused correctness tests between milestones.
  See the [paired local measurements](#december-29-utc-large-local-archives-and-indexes).

## Follow-up evidence

### December 29 UTC large local archives and indexes

These tests ran on a FileVault volume on an Apple M4 Mac with 16 GiB of RAM,
macOS 27.0.1 arm64 and Zig 0.17.0. The [benchmark build](../../zig/BACKUPS.md#quepaxa-paired-recovery-on-december-29-utc)
used `-Doptimize=ReleaseFast -Dstrip=true -Dlocal-inference=false -j1` with
Metal and CUDA disabled. The CLI, shared library and LEANN executable had
SHA-256 prefixes `adc9a347dd90`, `8bde68d81290` and `a68185c3a552`.
This package predates the #2289 merge. Times and rates are medians and
memory is the maximum process RSS over the trials. Local filesystem
pages may be warm. These small samples do not predict cloud throughput.

The [SDK export comparison](../../scripts/bench/embedded_archive_export.py)
used encrypted Lite files with independent source and destination keys.
Each mode ran twice in opposite order. Every restored file passed
verification of all 34,816 values, each 31,744 bytes before hex encoding,
and rejected both a missing key and the archive key.

| Archive path | Archive bytes | Export s | Export MiB/s | Export peak MiB | Restore s | Restore MiB/s | Restore peak MiB |
| --- | ---: | ---: | ---: | ---: | ---: | ---: | ---: |
| Buffered AFB | 2,223,016,426 | 4.905 | 432.9 | 2,235.7 | 16.690 | 127.0 | 411.8 |
| Streaming AFB | 2,223,016,426 | 3.682 | 577.2 | 114.9 | 16.734 | 126.7 | 411.8 |
| Streaming AFE, AES-256-GCM | 2,223,191,681 | 4.695 | 451.6 | 114.6 | 17.413 | 121.8 | 411.8 |

Both AFB paths produced the same digest (`6ad8a199462c`). Each AFE
export had distinct ciphertext. The main memory saving came from
streaming the export. All three restores used the file import path.

An independent [profiled restore](../../scripts/bench/embedded_archive_restore.py)
used the same row and value sizes, with no text index. It verified the
2,223,192,738-byte archive against its pinned SHA-256 (`1b3bd280d880`)
and finished in 17.777 seconds at 119.3 MiB/s. Peak RSS was 301.9 MiB
through import, 384.7 MiB through close and 430.4 MiB through verification.
A second process reopened and verified the database at 282.1 MiB.
All three 1 GiB limits passed with no native errors or worker retries.

The [CLI comparison](../../scripts/bench/lite_backup_encryption.py)
alternated AFB and AFE twice, checked matching payload digests and read
every value. The two destination files were encrypted in each pair.

| Input before base64 encoding | Archive | Export MiB/s | Restore MiB/s | Inspect s | Restore peak MiB |
| --- | --- | ---: | ---: | ---: | ---: |
| 18,432 × 64 KiB, no text | AFB | 152.60 | 79.16 | 7.804 | 287.3 |
| 18,432 × 64 KiB, no text | AFE | 247.50 | 69.87 | 12.200 | 289.2 |
| 8,192 × 4 KiB, text | AFB | 72.64 | 9.34 | 0.229 | 554.8 |
| 8,192 × 4 KiB, text | AFE | 88.96 | 8.48 | 0.356 | 555.8 |

All four indexed restores verified seven text segments and ran two
128-search batches. A separate test held the AFE input fixed for the
larger fixture. Writing a plaintext Lite file took 18.107 s at 307.3 MiB
peak. Writing an encrypted file took 22.919 s at 290.8 MiB peak.
For 3,072 values of 64 KiB, two trials each produced 295,399,424-byte
snapshots in 1.030 s, rewrapped copies in 1.047 s and rekeyed copies
in 1.051 s. Only the rekey replaced the file identity.

The deferred text build loaded 16,384 rows with 1 KiB values before
creating the index. Creation took 85 ms and draining the build took
2.182 s. The original and all four restored files verified three
segments and two batches of 256 queries. Median first-pass p95 was
0.088 ms for plaintext and 0.115 ms for encrypted Lite files.

The [directory comparison](../../scripts/bench/directory_primary_encryption.py)
used 4,096 rows of 4 KiB each, 128-dimensional vectors, 128 probes per
operation and two isolated trials per mode. Write time includes fixture
generation and close. Read latencies are medians of first-pass p95 values.

| Directory | Write ms | Build peak MiB | Open ms | Text ms | Dense ms | Sparse ms | Outgoing ms | Incoming ms |
| --- | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: |
| Plaintext | 1,859 | 242.1 | 8.54 | 0.260 | 6.408 | 4.259 | 0.161 | 0.163 |
| Managed | 1,976 | 263.2 | 12.68 | 0.673 | 14.739 | 4.297 | 0.039 | 0.042 |

All default-effort dense probes returned the original vector, including
the managed successor after rewrap. The [LEANN test](../../scripts/bench/leann_storage_encryption.py)
repeated four pairs per role with 100,000 vectors of 128 dimensions and
512 top-10 searches after reopen. All 16 runs agreed on rankings and
vector read counts within each role. Plaintext and encrypted builds
took 21.22 and 21.19 s for the local role and 48.23 and 48.24 s for the
replicated format. The corresponding query batches took 137.13 and
136.90 ms, and 160.94 and 158.26 ms. Both roles ran in a local process.

### December 28–29 UTC stripped restore and index measurements

These paired local trials ran on one Apple M4 Mac with 16 GiB of RAM,
macOS 27.0.1 arm64 and Zig 0.17.0. The build used
`-Doptimize=ReleaseFast -Dstrip=true -Dmetal=false -Dcuda=false -j1`.
The CLI and library at `0789382a3c` had SHA-256 prefixes `ea139db6d68c`
and `886ac2786698`. The executable hashes matched before and after the
trials. Times are medians. Memory is the highest process RSS in MiB seen
across trials, including the benchmark runtime. A fresh process can still
read warm filesystem pages. These local results do not measure a hosted
recovery objective.

The [restore comparison](../../scripts/bench/embedded_archive_restore.py)
alternated two pairs per archive using the same library, encrypted source
and archive digest. Each mode passed the 1 GiB import, verification and
fresh-process reopen limits. The primary fixture contained 34,816 random
31,744-byte values encoded as hex, with a 2,223,192,738-byte archive.
The 26,072,567-byte mixed fixture contained 4,096 rows, 4 KiB payloads,
term search, graph edges and 64-dimensional dense and sparse vectors.

| Archive | Allocator | Restore (s) | Archive MiB/s | Through import | Through close | Through verification | Reopen |
|---|---|---:|---:|---:|---:|---:|---:|
| Primary | Default | 17.895 | 118.5 | 301.9 | 385.9 | 431.2 | 283.3 |
| Primary | Low memory | 17.947 | 118.1 | 300.0 | 383.6 | 427.4 | 283.2 |
| Mixed | Default | 0.898 | 27.7 | 260.3 | 260.3 | 267.9 | 135.9 |
| Mixed | Low memory | 0.901 | 27.6 | 234.2 | 234.2 | 239.2 | 135.8 |

Both mixed runs found the original dense vector in 128 of 128 searches
after reopen. Low-memory mode saved 28.7 MiB through verification on that
fixture. The larger primary fixture saved 3.8 MiB. Neither comparison
establishes a consistent speed advantage.

The [LEANN comparison](../../scripts/bench/leann_storage_encryption.py)
used the same storage code with the managed directory enrollment fix
from `8b1e8c93b0` (benchmark SHA-256 prefix `a68185c3a552`). Four
alternating pairs per role generated 100,000 vectors of 128 dimensions.
Each timed query batch ran 512 top-10 searches after closing and reopening
the graph. All 16 trials reproduced their pre-close rankings. Encrypted
and plaintext results matched on rankings and vector reads within each
role. Opening encrypted storage under a different index name failed
authentication. The replicated role exercises the persisted graph format
in a local process.

| Role | Storage | Build (s) | Sync (ms) | Reopen (ms) | Query batch (ms) | Graph bytes | Peak RSS (MiB) |
|---|---|---:|---:|---:|---:|---:|---:|
| Local | Plaintext | 21.122 | 11.73 | 13.59 | 136.55 | 16,935,386 | 273.3 |
| Local | Encrypted | 21.123 | 16.15 | 19.87 | 135.83 | 17,001,610 | 265.0 |
| Replicated | Plaintext | 48.238 | 46.65 | 51.99 | 159.68 | 25,334,918 | 306.9 |
| Replicated | Encrypted | 48.209 | 54.98 | 61.33 | 157.90 | 25,433,958 | 307.1 |

### Merge and benchmark checks on macOS arm64

Merge `81167b2d4d` includes `dc690a91c2` from main. The cache
permission test used to make the entire cache inaccessible on Python
3.12, before the collector reached the intended file. At `fe76179250`
the test denies access to that one consumer and checks that the
collector attempted the read. All 39 cache and launcher unit tests
passed on Python 3.12.11 and 3.15.2. These tests use simulated builds.

At `bf68238a6e`, [directory comparisons](../../scripts/bench/directory_primary_encryption.py)
pin the CLI and SDK across separate processes. Both timed dense passes
request full effort and require exact self hits. Default-effort recall
is measured separately. On the 65-row, 128-dimensional Debug fixture,
the plain directory, managed directory and successor after rewrap
each returned all eight default self hits. Text, sparse and both graph
directions also passed. These are correctness checks.

The [benchmark suite](../../scripts/bench/) passed 932 tests and
285 subtests in 270 seconds with CLI `50a1b7ccd337` and SDK
`56a54f87d386`. This included the native lifecycle check and all
three [encrypted-volume tests](../../scripts/bench/test_embedded_volume_recovery.py).
The separate process and volume checks used local APFS.

### QuePaxa grant matrix before manifest changes

CLI `112e68edabfa` passed the 47 distinct cases then selected by
`encrypted-quepaxa-derived-grants` in 2,111 seconds. This run used
macOS arm64 and stripped Debug. It predates the additional tenant
move and manifest-list assertions. The architecture and CI suite
also passed all 484 Python tests on Python 3.12.11 before the
manifest-list controls and the cache merge.

### Authorization when a row moves during a read

At `055ad321d1`, [artifact reads](../../zig/pkg/antfly/src/api/http_server.zig)
use one deadline and check table identity, the current subject row and
the caller's grants again before returning a dependency report.
All 41 stripped Debug artifact HTTP tests passed on macOS arm64.
The [Raft tenant-change case](../../zig/e2e/antfly/test_context_sources_auth.py)
passed in 10.74 seconds with CLI `112e68edabfa`. Moving the row while
keeping the same credential and row filter turned both a completed
report and a wait timeout into HTTP 404. Neither returned source IDs.
An administrator could read the updated report after processing resumed.
This run covered dependency reports. Manifest checks have separate tests.

### Retirement across overlapping inventory scopes

At `01c91e4dff`, the [fleet verifier](../../scripts/verify_key_retirement_evidence.py)
withholds the recovery transport receipt for a scope that fails final
reconciliation. The tests exercise conflicting current S3 versions and
a GCS inventory missing a generation listed under a nested prefix.
Known key dependencies remain visible. The retirement, transport and
frozen-inventory suites passed all 2,993 tests in 507 seconds with
macOS arm64 CLI `50a1b7ccd337` and SDK `56a54f87d386`. This includes
the four mounted handoffs below. Provider responses were simulated.

### Restore measurement checks

At `f242ac9a8b`, [the SDK comparison](../../scripts/bench/embedded_archive_restore.py)
checks both search passes and every requested graph direction, including
in the separate cold reader. All 232 offline benchmark tests passed.
Two macOS arm64 Debug runs with SDK `56a54f87d386` read all 33 and
65 rows respectively after encrypted restore and again after reopening.
Both readers verified one incoming and one outgoing edge per row. The
65-row fixture also ran eight probes per search pass and matched all
eight dense self-queries at source, restore and reopen. These small
runs validate the checks only.

### QuePaxa restore admission and index mutation results

Repeated runs on macOS arm64 exposed a truncated reply to a decoder
capability probe during a signed restore. At `c5587ac24d`, the
[peer client](../../zig/pkg/antfly/src/quepaxa/peer.zig) may repeat
one of five read-only probes once using the original signed request,
voter and remaining time. Votes and writes receive no such retry.
Both stripped Debug HTTP suites passed (94 tests). All 47 metadata
tests then passed on ten consecutive runs.

The [index alias client](../../zig/e2e/antfly/index_alias_qualification.py)
at `9945112a62` retries a superseded operation only when the server
returns HTTP 503 with `not-applied-v1`. An uncertain result still
requires reconciliation. All 20 catalog mutation client tests and
56 native alias tests passed. Separately, all 270 storage, proof and
authorization architecture tests passed before the artifact read
changes below.

### Version 9 retirement across a membership change

All four [mounted handoff cases](../../scripts/test_verify_key_retirement_evidence.py)
passed with macOS arm64 CLI `50a1b7ccd337` after `1ab719c895`.
The matrix covers Raft and QuePaxa, each with an artifact root or a
pgwire spool. Each plan includes a departing voter, a frozen copy,
a selected snapshot, a retained backup and the standby pair.
The verifier rejected each individually shortened and re-pinned audit,
a changed snapshot pin and transfer keys withheld from the last voter
before restart. With complete evidence it compared the final voter key
index with the saved rolling checkpoint.

These cases ran alongside the previously failing dependency, kind,
transport, retained-package and GCS recovery test groups from
`febf5f8972`. All 71 checks passed in 69 seconds. The synthetic
provider inventories exercise reconciliation. They cannot establish
whether a hosted account contains other copies.

### Generated ranking input and standby promotion

The [ranked graph test](../../zig/e2e/antfly/test_context_sources_auth.py)
reads the generated ranking input itself, both downstream briefs and
their dependency reports. Withholding the graph source or its middle
hop hid the generated note and its highlighted search result. Readers
could still obtain the public body. Withholding a separate source used
only by the briefs left the note visible.

CLI `5191a4d1b382` passed the expanded case on Raft in 92 seconds,
QuePaxa in 161 seconds and after an encrypted APFS remount and
[standby promotion](../../zig/e2e/antfly/test_standby.py) in 72 seconds.
All three used macOS arm64. On the other host the earlier three-case
QuePaxa rerun passed the vector and graph target checks but returned
HTTP 504 reading the authorized brief after removal of a row filter.
The targeted rerun kept the same deadline. A pass verifies the grant
transition without establishing a latency bound.

### Historical verifier recovery after a signer change

At `4fb95a4919`, all 72 stripped Debug metadata proof-policy tests passed
on macOS arm64. The [released v0.3.12 catalog](../../zig/pkg/antfly/src/metadata/testdata/v0.3.12/README.md)
was recovered again after enrollment, signer replacement and a Raft
snapshot. The test refused a substituted key and a stale archive.
Restoring four verifier rows from the matching archive reproduced the
entire checkpoint digest. Cold reopen accepted the original signed
receipt and required the hybrid successor for the next boot generation.
The released catalog is genuine. The post-rotation archive was created
by the test.

### Debug worker stack and storage test dependencies

The [standalone foreign-key test](../../zig/e2e/antfly/test_relational_lifecycle.py)
creates two child tables referencing the same parent. Before
`20a7ea36ee`, the server aborted in the second schema change on Linux
arm64 even with a 32 MiB main stack. The SQL job runs on a separate
worker. The internally owned server runtime now gives the durable
worker the same stack budget as the Debug catalog handler. Release
builds retain the default.

CLI `5912bb33563c` passed the isolated Linux arm64 reproduction with
8 and 32 MiB main stacks. Both child constraints reached enforcement
and both index lists were available. With macOS arm64 CLI
`6c5706a6b678`, all 113 Better Auth tests passed in 679 seconds.
The 74 background runtime tests included the default and catalog
worker stack checks.

The [ownership checks](../../zig/tools/test_check_storage_compilation.py)
at `9d54d84945` trace the storage provider through the kernel while
keeping the two independent test roots free of that dependency.
All nine source checks passed. The compiler cache measurement on the
Linux runner remains separate.

### Frozen Raft checkpoint installation and lost replies

After the merge through `febf5f8972`, stripped Debug CLI `5191a4d1b382`
passed all three [Raft recovery cases](../../zig/e2e/antfly/test_backup_restore.py)
on encrypted APFS on macOS arm64 in 427 seconds.

| Case | What was checked |
|---|---|
| `test_raft_encrypted_frozen_checkpoint_installs_on_replacement` | A fourth store joined in place of a voter. Its installed snapshot, frozen archive and current row survived cold recovery. |
| `test_raft_encrypted_frozen_checkpoint_catches_up_offline_voter` | A returning voter caught up from a checkpoint. The receiver could read both generations with its own key. |
| `test_encrypted_commit_disconnect_cold_receipt[raft]` | The client lost the completion reply. After a cold restart, issuer 3 resolved the original transaction from issuer 2. Six metadata directories were verified. |

The forced disconnect is a separate case. The replacement test sends
COMMIT once and looks up the original transaction ID if the server
reports an uncertain outcome. A pass does not establish what caused
the earlier uncertain response.

### Prepared joins with two protected inputs

At `7cf55eefe4`, the [planner](../../zig/pkg/antfly-embedded/src/sql/relation_access.zig)
passes direct public text key restrictions through a chain of inner
joins. It retains the SQL predicate and each input's access checks.
The two stripped Debug runs passed 153 SQL tests, including seven
access planning cases, and 35 managed relation tests.

The [clustered range case](../../zig/e2e/antfly/test_managed_enrollment.py)
passed on macOS arm64 with CLI `50a1b7ccd337` in 1,121 seconds.
It reused a binary prepared statement across grants, revocation and
regrant on an ordinary table joined to two protected tables. With all
grants it returned the expected values on each side of the split and
no rows for an absent key. With a missing grant the absent key still
required authorization.

### Native SQL index ownership and cold recovery

The local macOS arm64 checks after merging #2295 use Zig 0.17.0 and
`-Doptimize=Debug -Dlocal-inference=false -Dstrip=true -Dmetal=false -Dcuda=false -j1`.
The tests use the worktree build cache and one build at a time.

Metadata protocol 393 binds a scoped index publication to the SQL
backend and command. TEMP admission checks the durable namespace owner,
live source binding and command, including when two connections share
an API process. Retrying the original command can recover a recorded
outcome after disconnect. The new index reservation still requires
a live owner. A scoped retirement admits the initial reservation through
the catalog journal. Later progress belongs to the maintenance worker.

Protocol 394 lets a successor boot settle a lost native image against
the signed binding, previous boot, table and exact pending operation.
The archive survives cold verification. An UNLOGGED table reset starts
again with the replacement owner’s fence and still requires topology
deletion before completion. A delayed command cannot reclaim the old
reservation during recovery. A raw private-child hint without the
matching verified plan is rejected during adoption.

The metadata scope-retirement target passed 87 checks, including stale
admission, journaled refusal, cold publication verification and replay.
The targeted native session run passed seven checks covering TEMP and
UNLOGGED retirement, whole-table deletion, delayed close and reopen.
These runs exercised the engine and owner contracts. The separate
[PGWire test](../../zig/e2e/antfly/test_pgwire_transactions.py) uses
two connections, a same-name permanent table and a surviving UNLOGGED
index to exercise the server path.

### Three-shard volume recovery and migration receipts

The [volume drill](https://github.com/antflydb/antfly/blob/87e94cbc29c3d37da7959b454b13d1b5f02df142/scripts/kind_encrypted_volumes.py) ran on a
disposable three-node kind cluster with Linux arm64 Debug CLI
`496dc7ee0c6c` and the controller changes in `f789b4161b`. An earlier run
stopped on HTTP 409 during the second data voter outage. It did not repeat
the uncertain write. A new fixture rotated all six voters, reopened the
three data voters, replaced all six PVCs from offline archives and checked
54 envelopes. Three new rows were visible locally after restore, one per
shard. The run took 814 seconds. The separately pinned report
`a4ee1aea3123` replayed consistently.

The [Lite drill](https://github.com/antflydb/antfly/blob/87e94cbc29c3d37da7959b454b13d1b5f02df142/scripts/kind_encrypted_recovery.py) completed in
52 seconds on the same cluster. All seven rejection controls passed,
including stale restore and rekey pins, mixed keys and a torn successor.
Report `9cb949121e6d` replayed consistently. The cluster was deleted.
These local tests use synthetic keys and Kubernetes storage. They cannot
attest to IAM permissions or cloud provider recovery.

The kind worker reloads its inventory after each interruption and checks
the observed ConfigMap, PVC binding and pod identity before proceeding.
It must observe the final pod created by the prior worker. Recreating a
missing pod at this stage would hide a lost create. All 491 local kind
runner, volume and receipt tests passed. The broader rotation, local
transport and architecture suites passed 2,146 tests and 1,031 subtests.

At `1ab719c895`, an import has to retain both the table ID and the
staging reservation ID throughout publication. See
[offline fleet recovery](../operations/managed-retirement.md) for the
retry rules. With macOS arm64 CLI `50a1b7ccd337` and library
`56a54f87d386`, all 3,396 lifecycle, generation, rolling and retirement
cases passed in 422 seconds. This includes native publication after a
lost reply and checks against replacing a stage with identical bytes.

### Strict SQL calls and armor headers

At `51252069c8`, 74 native pgcrypto cases passed, including constant
NULL folding, evaluation of a later argument when a parameter is NULL
and undefined overloads of `pgp_armor_headers`. All 16
[PostgreSQL comparisons](../../zig/e2e/antfly/test_pgcrypto.py) passed
in 122 seconds with CLI `6c5706a6b678` and PostgreSQL 18 on macOS arm64.
The OpenPGP cases cover value interoperability. They do not select
the encryption or signing algorithms for database files or backups.

### Statement membership across encrypted replicas

At `fa9619b10d` the stripped Debug storage protection, artifact HTTP and
kernel ABI suites passed all 108 tests on macOS arm64. The owner checks
the logical row and generated inputs in one transaction. The issuer binds
the selected key, row digest and allowed projection to the current source
identity. The worker confirms the digest and ownership even when a read
misses. These tests covered a replaced table, a changed or deleted row,
malformed reply frames, an empty selection and allocation failures.

At `e41d9e9eca`, the listener receiving an artifact read consults the
credential issuer for SQL and Cypher membership. The issuer applies
the current owner and API key filters. The
[statement producer test](../../zig/e2e/antfly/test_context_sources_auth.py)
uses all three QuePaxa listeners, including one separate from the
credential issuer. On stripped Debug CLI `c54bfb271b75` the three-case
run passed in 101 seconds. The one- and three-shard QuePaxa cases passed
again in 45 seconds. On `899862886300`, four graph cases passed in 165
seconds and four encrypted standby cases passed in 243 seconds.

The restart fixture exposed a different problem. Two producers could
reach the same catalog in a different order. At `2746cc7c2a`, completion
replay checks the entire producer definitions before accepting a
permutation. A changed definition still blocks replay. All 26 local
large-table recovery cases passed, including a staged activation with a
newer serving catalog.

### Linux cold storage

The stripped Debug Linux arm64 runner `08513f32f926` passed all 75 cases
with skips disabled in an isolated Debian container. The four focused
WAL cases also passed separately, including recovery of multiple extents
without making the preallocated suffix visible.

### Encrypted membership after the catalog merge

The following stripped Debug checks ran on macOS arm64 after merging
`febf5f8972` in `0c76603006`. Each server ID identifies the first 12
hex digits of the executable SHA-256.

| Build | Check | Result |
|---|---|---|
| `7d84b030d53f` | [Mixed split](../../zig/e2e/antfly/test_encrypted_mixed_split.py) on Raft and QuePaxa with and without rejoin, plus [row grants](../../zig/e2e/antfly/test_encrypted_split_access.py) | Five passed in 633 seconds. |
| `330220fc95e2` | [Direct merge](../../zig/e2e/antfly/test_encrypted_direct_merge.py), [guarded rows](../../zig/e2e/antfly/test_encrypted_merge_access.py), [adoption and rejoin](../../zig/e2e/antfly/test_encrypted_mixed_merge.py), including the atomic QuePaxa case | Seven passed in 437 seconds. |
| `330220fc95e2` | [Frozen QuePaxa replacement](../../zig/e2e/antfly/test_backup_restore.py) from a checkpoint and from full history, plus voter drain after restore takeover | Three passed in 117 seconds. |

At `3f998c9adb`, the linked QuePaxa suite passed 56 cases. A decoder
that cannot process the first restore record now fails locally before
the operator waits for remote routes. The negative case checks that
neither commit nor apply advances. Activation still checks all voters.

### Closed writer inventory and checkpoint identity

The [retained index test](../../scripts/test_collect_vector_inventory.py)
reproduced an uncommitted extent in the inventory after a clean close.
The active WAL held 2,459 bytes while the authenticated control recorded
zero. The imported posting sidecar had an LSM owner. A close path
restricted to authoritative posting stores missed this case.

With CLI `c54bfb271b75` and library `31479dedae28`, all 269 inventory
tests passed. The fixture withholds the original key during import,
updates all three indexes, removes the export and its key, and opens
both directories read-only. The first writer close must leave a verifiable
extent. It cannot depend on a second writer to repair the controls.
The fixture checks both graph directions, the changed text and vector
ranking, stopped-file digests and rejection of premature retirement.

At `1bad0399ea`, verified primary and index checkpoint rows include the
store ID, envelope and manifest digests, and ordered run IDs. Index rows
also carry the index name and scope. A rewrap preserves the manifest
identity. An inconsistent run order blocks the dependency manifest.
All 2,210 [retirement tests](../../scripts/test_verify_key_retirement_evidence.py)
passed with CLI `330220fc95e2`.

### Local peer and relay coverage

CLI `330220fc95e2` passed the six `consensus-peer-tls` cases in 371
seconds and the four `encrypted-peer-recovery` cases in 501 seconds.
The latter verified four APFS remounts. These cases cover data and
metadata Raft and cold and rolling QuePaxa peers.

CLI `899862886300` passed four Go SDK ingress checks and the
[six-process Raft relay](../../zig/e2e/antfly/test_post_quantum_ingress.py)
on loopback. The relay recorded frontend and upstream handshakes for
HTTP and pgwire across 15 scenarios and 12 weaker frontend rejections.
The last sidecar-to-engine connection uses local cleartext loopback.
Deployed client, proxy, object storage and KMS sessions still need
independent evidence from the target environment.

The local provider suite at `5ceb0189a2` passed 2,711 cases and 327
subtests, including AWS fixtures with a real encrypted Lite file and a
simulated S3 client. Conflicting rejection results on a shared connection,
empty-file digests for required records and destination changes after
inspection all block recovery evidence.

### Protected joins and wire values

The [clustered managed range test](../../zig/e2e/antfly/test_managed_enrollment.py)
on `2e205298474b` passed the 256-row sparse workload, leader failover,
revocation of decryption, continued public reads and spill cleanup in
1,108 seconds. On `7d84b030d53f` the symmetric and RSA-3072 recipient
[wire comparisons](../../zig/e2e/antfly/test_pgcrypto.py) passed against
a temporary PostgreSQL 18.7 instance in 46 seconds. The accompanying
stripped Debug build passed 71 pgcrypto tests. These interoperability
results apply to the [listed SQL functions](../reference/sql-cryptography.md).

### Merged-head CI on macOS arm64

- At `ea8c0866cc`, the locked `scripts/ci/check.sh format python` check
  passed for 5,192 files. The five reformatted inference scripts have the
  same parsed Python syntax trees as the merged versions.
- At `8306ebd44a`, Zig 0.17.0 Debug with `-fstrip` passed all 107 tests
  in `lib/runtime/src/runtime_boundary_test_root.zig` with the embedded
  test runner. The four test expectations now pin ABI v3 values following
  the three Azure details already allocated on main. The runtime IDs are
  unchanged.
- The [main branch Colony pin job](https://github.com/antflydb/antfly/actions/runs/52242390949)
  passed on `febf5f8972`. The draft PR has its own checks. No Colony
  publication was attempted locally.

### Mixed vector replacement on macOS arm64

- At `f7010b7ca9`, the Zig 0.17.0 stripped Debug build passed all 91
  steps of `antfly-data-runtime-test` with the heartbeat and system catalog
  placement filters. All three tests passed, including voter fingerprint
  changes and rejection of stale heartbeat baselines. Four focused mounted
  table tests passed with the same engine changes, including owner admission
  and encrypted catalog session restart.
- At `024ad7f646`, the local recovery matrix includes 52 cases. The 562
  local transport checks and 13 focused membership and identity tests passed.
  Matrix collection does not establish live recovery.
- The 300-row `test_encrypted_vector_lost_volume` runs used the engine at
  `f7010b7ca9` and tests at `024ad7f646`, disposable encrypted APFS volumes,
  and Zig 0.17.0 with `-Doptimize=Debug -Dstrip=true -Dmetal=false -Dcuda=false -j1`.
  The first run during a cold build failed during fixture setup on both
  engines. In a separate run without that build, `raft-mixed` passed in
  408 seconds. Both QuePaxa variants stopped at the 90-second admission
  gate. All metadata endpoints agreed on the roster but a successor had
  unknown or absent voter evidence. The logs included interrupted staging
  and exhausted replay budgets.
- A second arm64 host built the CLI successfully (84/84 steps). The
  Raft drill passed there in 364 seconds. Both
  `quepaxa-mixed` and `quepaxa-mixed-cold` passed initial admission but
  failed local row verification after rejoin. The staged run recorded 503s
  and read timeouts on the returning replica while apply retried writer
  admission. Neither path established final ranking, retained inventory
  and key rotation after rejoin. Keep the gate open until both pass.

### QuePaxa replay and rolling restart verification

- At `6f5784a0ee`, the second arm64 Mac passed five mounted-table tests
  covering slot admission, linked owner restart and work transfer. Six
  committed owner apply tests passed. The stripped Debug CLI built in
  84/84 steps with Zig 0.17.0 and the flags above.
- With that engine and write stall tracing on the local encrypted APFS
  fixture, the 300-row staged replacement passed. Simultaneous restart
  timed out checking local rows. On the second Mac, one untraced staged
  run reached rotation but the returning voter had missed the outage cut.
  Other runs timed out during fixture loading, before any volume loss.
- At `bcfc0dd951`, the six writer tests passed again, including the
  nonrenewable replay interval. The stripped Debug CLI built in 84/84
  steps. Both hosts used the binary with SHA-256
  `fa5c13ed1370881fba6386c3a0d6532fc7b7cd76d2c2c2829272121b81748846`.
  The retirement evidence, retained voter rotation, rolling recovery
  and compacted dependency suites passed 2,559 tests with the updated
  checkpoint polling code and the preceding CLI.
- At the same revision the second Mac passed the staged QuePaxa drill in
  449 seconds without tracing. The simultaneous case timed out on the
  profiles ranking probe during fixture setup. The local run ended without
  a result. These runs do not establish simultaneous restart recovery.
- With the same CLI and the verifier retaining the pre-stop audit through
  outage and rejoin, the four Python suites passed all 2,559 tests on
  macOS arm64. Coverage includes a conflict with a previously observed
  prefix after the pre-stop sample advanced, and continuation across
  approved placement handoffs.
- At `07c786d2cd`, with the same binary and encrypted APFS volumes, the
  local Raft mixed drill passed in 412 seconds. On the second host the
  simultaneous QuePaxa restart passed initial loading and reached the
  post-rejoin row checks. The stale read timed out after 120 seconds
  with 12 HTTP 503 responses and 12 read timeouts. Apply advanced but
  reported repeated writer admission failures. Simultaneous restart
  remains unqualified.

### Shared recovery checks for kind

- At `fe1123e9b4`, all 2,942 tests passed on macOS arm64 with the same
  CLI and the local embedded library. This adds the kind recovery,
  receipt and volume suites to the four recovery suites above. It
  includes interruption and resume with native controls, survivor
  progress on every shard, returning voter catch-up and rejection of
  regressing checkpoints during post-restore write verification.
- The live three-shard volume drill and independent `recovery.kind`
  replay passed at `fe1123e9b4` on Kubernetes v1.37.0 in a disposable
  three-node kind cluster with the standard local-path StorageClass.
  Zig 0.17.0 built all 79 Linux arm64 steps with the stripped Debug
  settings above and baseline CPU. The drill ran from 07:11:56 to
  07:49:42 UTC on 2026-12-26. It rotated 42 data and six catalog
  envelopes, cold-reopened the voters, replaced all six PVCs, verified
  48 restored envelopes and accepted one new write per shard after
  restore (27 writes overall). This covers synthetic local recovery.
  Hosted storage and provider identity qualification remain open.
  - Binary SHA-256 `131079afbee7357e0b47e782363f52a1a85b73bbb0fa3560e85ed243ff35d5bd`
  - Report SHA-256 `3db4342f5a3bcc6d7fe3b09e2ff13a966859462026203da3ee338ff4aac69d23`

### Provider transport after merging main at `83f24bc1b5`

- With the hybrid default restored on top of `7be2ead643`, the stripped
  Debug macOS arm64 object store and AWS credentials suites passed 267
  and 27 tests respectively. The local Go 1.27.4 fixture exercised strict
  hybrid TLS for Azure Blob, GCS and AWS web identity. The three live
  provider round trips were skipped. The local transport and transport
  evidence suites passed 677 tests.
- The saved kind report replayed consistently after the merge. Its binary
  predates the provider changes. The drill did not contact cloud services.

### Simultaneous restart and distributed reads

- At `c8d3350967`, macOS arm64 with Zig 0.17.0 stripped Debug passed
  seven owner admission tests, 44 QuePaxa HTTP tests and five mounted
  table cases. The CLI built in 84/84 steps. The admission test retains
  one read quorum across two writer deferrals and proves the original
  one-entry budget still stops the read before snapshot capture.
- With binary SHA-256
  `1610d4362fb802e0867ad3e9636607c2ea3aec065a4f727ece19ee90814ab76f`,
  the 300-row simultaneous QuePaxa mixed-index drill on encrypted APFS
  passed in 376 seconds on spiderbeetle. The other Mac stalled during
  fixture loading under memory pressure, before voter loss. This is one
  complete simultaneous pass. Repeatability remains open.
- The same build passed the encrypted restore after metadata quorum loss
  and relational index recovery through three- and five-voter merges.
  The six-node restore verified local rows but failed the public scan
  twice with HTTP 503. The streaming coordinator attempted local read
  barriers for shards hosted only on other nodes.
- At `7d81254ce8`, the same stripped Debug configuration on spiderbeetle
  built all 84 steps. Binary SHA-256
  `39e03475d8e5f9238410a371a2ef666651b47adc74b6f7cdc5f722bcf0467217`
  passed six focused cases in 261 seconds. The six-node restore now checks
  IDs, title projections, global limits and exclusive continuation through
  distributed reads. Each gateway in the encrypted six-voter QuePaxa
  fixtures returned the exact authorized document or relational projection
  before restart, after cold restart and after policy disablement. Unsupported
  document projections under a relational policy returned HTTP 409 without
  rows. The three-voter Raft and QuePaxa policy cases and encrypted tenant
  grant withdrawal also passed.
- Signed document scan pages now have a 16 MiB response budget at both
  the internal owner and public gateway. Both defer HTTP success until
  authorization and page collection finish. Ordinary document scans stream
  directly. The limit covers encoded output. Process memory also includes
  per-owner and transport buffers.
- The same build passed four of five encrypted QuePaxa graph cases on
  the first run. Both graph source qualifier cases and the single-shard
  and prepopulated three-shard ranked graph cases passed. The other
  three-shard case stopped during setup before grant assertions. Two
  generator calls succeeded, but the origin artifact was unavailable
  and one worker reported 59 `StorageKernelFailure` events. The isolated
  rerun passed in 81 seconds. Publication repeatability remains open.

### Key retirement, restart admission and signing inventory

- At `344136d894`, the retirement verifier and managed lifecycle suites
  passed 2,151 tests on macOS arm64 with Python 3.12.11, local CLI SHA-256
  `6d7a4a1181e957002e09c477197524eb69141d74c9c44aaf0ed0d98a628148e8`
  and embedded library SHA-256
  `09083e75f6447d1efc4284c07460846e828f723c2536d37c3f58bd9abde7c313`.
  The binaries predate the worker changes below. The verifier now compares
  managed file and field envelopes separately across active, retired and
  cancelled generations and independently encrypted archives. A conflicting
  owner, role or key reference blocks clearance and manifest issuance.
  A file-only rewrap may preserve the unchanged field envelope.
- At `c2a4ffa00e`, the architecture, GCP disk and GCS retirement suites
  passed 327 tests and 829 subtests. The signer inventory covers one-,
  two- and three-argument signing calls, known signer aliases and bound
  callbacks across the Zig packages and libraries. This guard detects new
  call sites. Historical proof verification still needs artifact evidence.
  The key dependency, retained voter, rolling recovery, AWS, GCS recovery
  and retained backup suites passed 1,679 tests and 116 subtests with the
  local binaries. Provider tests used fixtures without hosted credentials.
- At `d45f29ff88`, seven previously accepted inconsistent live restart
  decisions now fail before the controller can stop a voter. The gate
  reconstructs the approved stage for fixed and changing membership and
  rechecks the decision, plan and audited dependency index after sampling.
  The verifier, voter rotation and rolling recovery suites passed 2,492
  tests. With two additional joint and stable handoff cases the standalone
  rolling suite passed all 489 tests.

### Encrypted graph publication and replay

- Three additional isolated three-shard runs on the previous binary
  (`39e03475…`) passed. The intermittent setup failure above did not
  reproduce in those runs.
- At `2694afaf77`, two stripped Debug storage owner tests passed on
  spiderbeetle with Zig 0.17.0. They exercised bounded retry classification
  and actual callbacks that decline to issue a stale work token or plan.
  CLI SHA-256
  `b12f931a79e7008df41059a4d095eebfe806e231ab84be14573a641d23707d7e`
  passed four of five encrypted QuePaxa graph cases. In the populated
  three-shard case a follower stopped with
  `PersistentDescriptorAdmissionExhausted`, followed by
  `ApplicationRecoveryRequired` and an HTTP 503 during a graph projection.
  A quorum response alone cannot establish that every voter is healthy.
- At `81f7419db2`, stripped Debug tests on spiderbeetle passed for
  committed batch replay and durable projection admission. The committed
  index stayed at 16 through all four descriptor refusals and advanced
  on retry. The separate storage test also checked that invalid application
  checkpoints cannot retry. The local log classification test passed.
  CLI SHA-256
  `4d209bbf680a626457b10c04b0bab0237ba82744652b39bef3ca1c71ca6201aa`
  passed all five encrypted QuePaxa graph cases in 294 seconds, including
  the populated three-shard case. The fixture now checks every stopped
  voter's log for follower failure and recovery-required errors before
  accepting the storage audit. This was one successful run after the fix.

### Retained primary reconciliation

- At `3c680825cc`, the stopped replica audit hashes both authenticated
  envelopes with the same routine used by managed backup inspection.
  Descriptor-bearing primary reports must include both fingerprints.
  Reconciliation rejects conflicting descriptors for the same envelope
  across containers and conflicting envelopes for the same pinned primary.
  Key-ID-only inventories cannot satisfy a descriptor-required audit.
- On spiderbeetle, the stripped Debug managed Raft report test and Lite
  relational grant and replica audit test passed. Locally the dependency,
  fleet retirement, managed lifecycle, rolling recovery, retained voter
  and backup, AWS and GCS fixture suites passed 3,842 tests and 116
  subtests using the existing local CLI and embedded library.
- The local encrypted-volume test
  `test_live_replica_rotation_waits_for_quorum` passed on spiderbeetle
  in 191 seconds with the rebuilt stripped Debug CLI SHA-256
  `91ea67a108a252bcaa2e4e8af4db17ebdbf9750abe660114376e61ed59d2c854`.
  It checked four distinct authenticated fingerprints across the original
  and rotated primary, then verified the retained reports with descriptors
  required. This exercise covered a local Raft cluster, not hosted recovery.

### Fleet receipts and historical copies

- At `f95916588b`, signed fleet checkpoints commit the exact prior member
  receipts through cancellation and interrupted retirement. An advanced
  checkpoint without the receipt digest must be regenerated. Restoring an
  older copy of the entire checkpoint directory still requires external
  rollback detection. The managed lifecycle and rolling recovery suites
  passed 736 tests locally using Python 3.12.11 and the existing CLI and
  embedded library.
- At `1d57462f45`, S3 evidence includes noncurrent delete marker IDs and
  bucket scope. GCS evidence preserves generation state and timestamp
  precision through restore. Refresh GCS receipts missing state and S3
  histories missing marker IDs. The five offline AWS, GCS and retirement
  evidence suites passed 2,179 tests and 116 subtests. No cloud drill ran.
- At `69ca7776b7`, the ordinary Raft WAL, apply sentinel and per-group
  directory reports bind the authenticated store ID and key fingerprint
  across standalone, checkpoint and mounted copies. Descriptor-required
  retirement rejects missing fingerprints. The local reconciliation suites
  passed 2,151 tests. The stripped Debug managed Raft recovery build on
  spiderbeetle passed the retained ordinary state audit for all three owners.

### QuePaxa replay and physical root replacement

- At `5149de781b`, a follower with an unconsumed learned range can retry
  a transient writer handoff twice within one poll. The cancellable sleeps
  total three milliseconds. The HTTP range tests check network request
  counts, persistent refusal and uncertain application. No read deadline
  or ranking requirement changed. Local replay diagnostics and credential
  refresh tests passed.
- The 300-profile encrypted APFS `quepaxa-mixed-cold` drill on spiderbeetle
  timed out during row reads after restart with the previous CLI
  (`91ea67a1…`, 411 seconds). The stripped Debug CLI built in 84/84 steps
  with the range change, SHA-256
  `d57011ac42e8d60262f42ba607a45d84232120287714f784f70e48d6ebd93285`.
  That attempt failed during initial loading after 260 seconds. The public
  query returned `EnrichmentRetryInProgress` while artifact publication
  deferred. It never reached voter loss, so it cannot establish whether
  the range change resolves the restart timeout. The diagnostic now records
  counts and replay progress without copying node logs into query failures.
- The catalog now checks the enrolled hybrid decoder floor for retirement
  acknowledgments. The HTTP test confirms the verifier pin on the work
  page, rejects an unissued ticket and a missing countersignature, and
  checks boot claim idempotency after losing a catalog voter. Mixed-version
  restore uses an independent quorum so enrollment cannot raise its floor.
- The replacement drill rejected bare registration, enrolled a replacement
  against the previous physical boot, then restored historical receipts
  after two successive voter changes and proposer loss. Snapshot validation
  now distinguishes authority records from identity records. It rejects
  incomplete chains, skipped generations and mismatched verifier pins.
  The Debug metadata test executable uses a 32 MiB stack. Production
  handler stacks are unchanged. On spiderbeetle, the serial stripped Debug
  `quepaxa-http-test` passed all 83 tests, including 39 metadata cases.
- On the same encrypted APFS host, the `d57011ac…` CLI passed
  `test_live_replica_rotation_waits_for_quorum` in 189 seconds. The
  ordinary and physical Raft reports were reconciled with key descriptors
  required. This CLI predates the catalog snapshot changes above.
- The local architecture suite passed 174 tests and 829 subtests with
  replacement signature calls and callbacks included in the inventory.
  GitHub reported that PR CI keeps test runners idle for draft PRs.
- At `4daec18c3d`, the stripped Debug `antfly-index-alias-receipt-test`
  build passed 67/67 steps and both test runs (28 and 18 cases, no skips
  or leaks). The new three-root test checks incomplete history, rollback
  of an established successor, a valid chain and a substituted verifier
  in the standby checkpoint and snapshot validators. It uses a local
  metadata transaction, without deploying a standby.
- A second `d57011ac…` cold attempt with the redacted diagnostics reached
  simultaneous restart but timed out on the first local row check after
  restart (410 seconds total). The voter returned 10 HTTP 503 responses
  and 14 read timeouts. The observed deferred indexes advanced from 2,264
  to 2,619 with 30 apply deferrals and 111 publication deferrals. No
  follower-stop or recovery-required event was observed in that interval.
  The range optimization does not establish bounded recovery. The final
  rankings, remaining rotation and retained-copy assertions were unreached.

### Mounted restore evidence and lifecycle approvals

- At `8d22ef7618`, a mounted inventory rooted at a live table also checks
  sibling restore decoders and materialization spools. The scan pins the
  group listing, reconciles the release marker with decoder key presence
  and checks every spool scope against its owner's audit and key digest.
  The 33 new cases include independently mounted tables, conflicting
  scopes and changes during the scan.
- At `439bc6276e`, a managed lifecycle preview authorizes one checkpoint
  generation, including an absent first checkpoint. The pin binds the
  plan, store, operator secret, verification phase and requested action.
  Advancing to the next rotation page requires a fresh approval. A
  verification preview cannot authorize reclaim.
- At `5e3144da8b`, offline S3 and KMS checks use the shared hybrid group
  policy. Mounted CloudTrail logs remain pinned across the transfer check.
  The verifier rejects ambiguous nested fields, malformed event identities
  and incomplete KMS results. The S3 probe rechecks the recovery identity.
- On macOS arm64 at `5e3144da8b`, 19 offline recovery suites passed
  4,928 tests and 147 subtests with no skips. They used the prebuilt CLI
  (SHA-256 `6d7a4a1181e957002e09c477524eb69141d74c9c44aaf0ed0d98a628148e8`)
  and embedded library
  (`09083e75f6447d1efc4284c07460846e828f723c2536d37c3f58bd9abde7c313`)
  with the worktree SDK. This includes kind fixture tests and offline
  cloud evidence checks. Live kind, GCP and AWS operations were excluded.

### QuePaxa replay, authorization and checkpoint sampling

- On encrypted APFS on spiderbeetle, the `28495232b3` CLI built in
  82/82 steps with Zig 0.17.0, ReleaseFast, strip enabled, Metal and
  CUDA disabled. Its SHA-256 was
  `394261f3a7f4c377adb17716aec8ccc04e88fa8aaeeef239ec9cf19fa9572e8e`.
  The 300-profile `quepaxa-mixed-cold` run reached rolling verification
  but failed after 358 seconds. The verifier could not establish complete,
  unchanged application checkpoints. The original error did not distinguish
  a missing voter from concurrent publication. No restart was authorized
  by the failing check.
- At `b771e58539`, followers and quorum read repair can reuse the one frame
  just persisted with a decision. They recheck slot identity, decision,
  request and payload digest before use. A different cursor or configuration
  selects the normal WAL reader. Stripped Debug on the same host passed
  58 QuePaxa protocol and 44 shard HTTP cases. The range tests check WAL
  read counts, including retry after a writer handoff.
- At `8c879c595f`, remote graph and ranked contexts include physical index
  producers even after declaration removal. The stored text selector
  `_all` round-trips without widening projection field syntax. The two
  row-filter runs passed 32 and 58 cases. The metadata proof suite passed
  56 cases, including activation retention starting at protocol 335 and
  fingerprint validation from version 316. These were stripped Debug runs.
  The Python architecture suite passed 177 tests and 857 subtests,
  including top-level database file operations, audience propagation and
  activation checks on both consensus backends.
- At `c3fd76e802`, rolling recovery resolves every audited scope and WAL
  selector before sampling live cursors. Incomplete rosters, stale
  inventory and changing checkpoints produce separate failures. The
  verifier keeps the same generation checks through publication. Offline
  macOS tests with the prebuilt binaries identified above passed 5,007
  tests and 147 subtests across 20 suites, including the three selector
  formats with a checkpoint replaced mid-read.
- The updated stripped Debug CLI built in 84/84 steps, SHA-256
  `970f1778be62ef5c69f9aa3927d5a2c79f82c4621e3026697429385f6a6e051b`.
  Two encrypted APFS cold attempts stopped during initial load. The traced
  run failed in 252 seconds and the untraced run in 318 seconds. Both
  timed out waiting for a profile ranking while the public API reported
  pending enrichment. The untraced run last reported 256 indexed profiles
  out of 288 expected on all three voters. Neither attempt reached voter
  replacement or tested the new rolling checkpoint capture.

### Relational rewrite protection and rolling checks

- At `606a90658c`, rewrite tail staging inherits the target's directory
  protection or its WAL-only scratch requirement. The row payload uses the
  shared authenticated source artifact pages. A separate domain protects
  the chunk directory. Both are bound to the rewrite scope, sequence and
  frame commitment. The receipt remains disposable progress metadata.
  Only replicated application advances the rewrite.
- Stripped Debug on spiderbeetle passed 28 relational rewrite cases and
  two restore-owner cases in 51/51 build steps. Tests cover partial RPC
  pages, interrupted transfers, pressure reclamation, warm reuse, cold
  reopen, another owner key, corruption and the chunked working-set cap.
  The Python architecture suite passed 178 tests and 857 subtests.
- The stripped ReleaseFast CLI from the replay and authorization changes
  built in 82/82 steps on the same host, SHA-256
  `965d64b2729f23645d50c161850683eb1e8ec99f517cec9e2ac04dae5d329acc`.
  This binary predates the relational rewrite changes. The first mixed
  cold run failed after 330 seconds on evidence drift during reconciliation.
  With the retained-file audit moved ahead of live sampling, the next run
  isolated changed checkpoint evidence after 329 seconds.
- At `e237383bc5`, the verifier tracks live application cursors separately
  from inventory, WAL selectors and other evidence. All pins remain
  required through publication. The drill may repeat full verification
  after an isolated cursor race within its original 30-second deadline,
  up to four attempts total. It stops on a published decision, changed
  inventory or exhausted retries. Five local retry cases passed, along
  with the redaction test and the 20 offline suites (5,007 tests and
  147 subtests).
- With the same ReleaseFast binary, the 300-profile encrypted APFS
  `quepaxa-mixed-cold` drill passed in 397 seconds. The drill includes
  volume loss, voter replacement, simultaneous restart, ranking checks,
  rolling recovery, provider counts and retained dependencies.
- A repeat failed during initial profiling after 240 seconds. The
  generated index must record a skip for each profile without content.
  At `5113a9f85c`, the fixture waits for that exact coverage before the
  ranking query, sharing the original 120-second page deadline. It still
  checks the expected first hit and verifies the final mixed coverage on
  every serving voter. The same ReleaseFast CLI passed two consecutive
  full runs in 320 and 337 seconds. Seven local fixture tests passed.
  These runs establish the result with explicit coverage polling. The
  earlier timeouts during concurrent loading and ranking remain relevant
  to clients that query before publication. Debug repeatability, live
  cloud recovery and deployed transport qualification remain open.

### Stopped graph inventory and frozen Raft replacement

- The branch already included main through `83f24bc1b5`. On spiderbeetle,
  a stripped Debug CLI at `022138ad43` passed
  `test_raft_encrypted_frozen_checkpoint_installs_on_replacement` on
  encrypted APFS in 164 seconds. The replacement installed the frozen
  checkpoint and participated in the first cold quorum read. The test
  also checked independent rewrap of a retained snapshot. Its COMMIT
  handler observes the original transaction ID on unknown completion.
  This pass alone does not establish that the unknown outcome occurred.
- At `619621844c`, restart and mounted inventory account for partial
  rewrite frames under the target table key, including retained siblings.
  Inventory checks scope, receipt and framing. The engine authenticates
  the payload on resume.
- At `5513f7d291`, the replacement drill reconciles graph manifests,
  controls and payloads against each physical generation. Both directions
  must be present in one generation per primary. The fixture includes a
  partial repair shadow and a frozen owner. The 21 local suites passed
  5,233 tests and 147 subtests using the existing local CLI and library.
  A separate, overlapping inventory and transport run passed 876 tests.
  These checks do not attest to any deployed endpoint or cloud backup.
- The stripped Debug `antfly-row-filter-test` and `sql-test` targets
  passed all 64 build steps at `1de4816082` on spiderbeetle. The two
  authorization runs passed 32 and 59 tests, including wildcard siblings
  of named generated fields. The main SQL run passed 2,009 cases, with
  four opt-in benchmarks skipped. Prepared primary-key bounds now resolve
  typed arguments per invocation. The first full run exposed outdated
  mutation admission expectations. The regression now checks source
  facts separately from scope discovery. Local architecture checks passed
  178 tests and 857 subtests.
- The encrypted APFS `quepaxa-chunked` lost-volume drill passed in
  163 seconds on spiderbeetle with the new graph inventory assertions
  from `5513f7d291`. Both cluster drills used the CLI built at
  `022138ad43`, before the separately tested SQL and authorization edits.
  The chunked scenario covers graph, text and generated index recovery.
  It does not establish repeatability of the larger mixed profile.

### Released native staging, source grants and transport

- The v0.3.12 Raft writer came from the published
  `antfly_0.3.12_Darwin_arm64.tar.gz` asset. Its SHA-256 matched
  `c6c1d7ffa4ad4a48c89aff5a008cc142c0ba6e416c235ec5f46cb97557efcbea`.
  The extracted CLI digest was
  `d9c0ce1e605d2bfba322c27814d4d42c56e60ce7894f3a070f77a74caa22dfb6`.
- An interrupted import exposed an enrolled restore scope without a decoder
  key. Physical plaintext checkpoints had taken the direct copy path even
  for protected destinations. At `5496ae0870` the manifest selects a
  bounded authenticated spool for that case. The decoder uses a separate
  directory envelope and the existing immutable range reader. The first
  owner test run exposed a missing filesystem generation lease. With the
  lease preserved, 15 local and 40 restore owner suite tests passed in a
  stripped Debug build on spiderbeetle. These include one-byte progress,
  corruption, directory rename, publication interruption and cold reopen.
- At `13d67f6555` stopped and mounted inventories cover the primary spool
  in its working directory, named staging cut and published decoder.
  The engine authenticates the ciphertext during resume. Interrupted
  recovery still needs to finish before rolling restart clearance.
- At `c5e90faa01` the released document and relational native restores
  passed on encrypted APFS with three destination voters on each backend.
  Only the Raft recipients are in scope for released upgrades. The
  QuePaxa recipients were part of the earlier interoperability experiment.
  The tests interrupted the data quorum after observing a physical spool
  file, checked the unpublished table, stopped all data voters, checked
  envelope ownership, scanned for plaintext markers and resumed the
  original restore. The QuePaxa pair took 53 seconds and the fully
  protected Raft pair took 97 seconds. Both used stripped Debug CLI
  `94f12ef863d72690a6991b3b83ac4a095cc822660b76b4cba4454b62a9781c22`.
- With the same binary on loopback, HAProxy 3.5.0, OpenSSL 3.5.9 and
  PostgreSQL 18 psql passed the strict relay test in 47 seconds. HTTP and
  pgwire each recorded nine accepted and six rejected upstream scenarios.
  Removing either leg's protocol and group from each recorded session
  produced 60 rejected reports. The local transport and route suites
  passed 679 tests at `5c18e8190c`. This checks local termination and
  re-encryption. Hosted client, peer, proxy and provider sessions still
  require deployed evidence.
- At `8cb97f20d9` the generated ranking and two-hop graph cases passed
  on encrypted Raft and QuePaxa. Standby verification initially supplied
  a bare generation to the verifier. After pinning both the selected file
  and resolved target, the promotion case passed with encrypted volumes.
  These three tests used stripped Debug CLI `0f695648599b`.
- At `9213392627` all 15 signing tests passed, including released receipt
  replay, rejection of a conflicting historical enrollment and admission
  of a serialized successor proof after cold reopen. Registration without
  a committed root replacement leaves the original authority intact.
  Successor admission uses a staged placement transaction. It does not
  establish completed publication from a released production archive.
- At `41d27c2f8e` the v9 handoff fixture checks independently re-pinned
  incomplete audits and compares the final dependency manifest against the
  saved checkpoint. The broader offline run with the existing local CLI
  passed 5,283 tests and 147 subtests across 21 suites. The architecture
  suite passed 179 tests and 857 subtests.
- At `f1a5776bac` the stopped index checks compare individual graph,
  text, sparse and vector files to the reported owner and identity.
  The local inventory suites passed 249 tests with the embedded library
  and stripped Debug CLI `94f12ef863d7`. Synthetic repair shadows cover
  retained files and a nested frozen vector fixture has a separate key.
  The encrypted APFS graph backfill and cold restart drills passed on
  Raft and QuePaxa with the per-file assertions before the shared sparse
  verifier was extracted.
- Before the replica repair fix, both backends
  missed the 45-second publication deadline. With
  `ANTFLY_VECTOR_FIXTURE_SEED=683` both still reported zero searchable
  vectors and 67 pending after 180 seconds. In a separate Raft run,
  the second stopped inspection rejected a sparse directory without
  `wal.protection`. The contents of that directory were not captured.
  No timeout or enrollment check was relaxed.
- At `18ef6a5b95` an encrypted replica can rebuild directly supplied dense
  vectors after catalog admission. The replica still needs matching
  configuration, no source replay and a current ownership fence. Generated
  vectors still require ordered publication. A diagnostic build traced
  repeated deferrals to the dense follower guard introduced in `d27f72234f`.
  With the diagnostics removed, stripped macOS Debug CLI `3e04fca62a1f`
  passed seed 683 backfill on both Raft and QuePaxa and the QuePaxa
  resident case on encrypted APFS. The backfill cases include two dense
  indexes with opposite winners, sparse postings, key rotation, stopped
  inventory, deletion, overwrite and cold restarts. Raft resident passed
  separately on `94f12ef863d7`.
- At `eebb0ac329` the storage manifest registers the SQL topology contract
  and PDF transcript tests and imports each OCR module once. The storage
  shard audit and filtered `antfly-storage-db-test` passed on macOS arm64
  with stripped Debug and one build job. The 65 build steps included
  both the ownership-fenced authored vector test and the ordered inventory
  test that rejects substituting local counters for producer evidence.
- The same fixed CLI passed four further encrypted APFS backfill drills,
  one per backend for seeds 684 and 685. The sparse marker failure did
  not recur across the six successful backfill runs. The original
  directory was ephemeral, so these runs do not establish its cause.

### Retained vector identity and voter replacement

- At `45a48a36a8` detached primary replay checks native vector file
  identities even for retained generations without a CURRENT. Eight
  changed receipts passed the old identity check and now fail. The macOS
  retirement and inventory run passed 3,321 tests. A subsequent overlapping
  run of the two index suites passed 259 tests including frozen LEANN
  graph ownership. Both runs used the existing local CLI and library.
- On spiderbeetle, stripped Debug CLI `3e04fca62a1f` passed both
  `test_encrypted_vector_lost_volume` mixed cases on encrypted APFS in
  701 seconds total. Each combined 300 externally supplied LEANN profiles
  with generated embeddings, replaced a lost voter and checked rankings,
  provider request counts and key rotation. The tests used the per-file
  assertions on both the outgoing and replacement inventories. This run
  preceded the full Raft consensus comparison below.
- At `b9eaad9975` the stopped primary export and full consensus export
  must agree on every primary member, including its digest and physical
  checkpoint link. The 32-profile `mixed-buffer` lost-volume cases passed
  on Raft and QuePaxa in 344 seconds total with the same CLI. Each case
  checked 18 live directory stores, rejected an omitted active WAL and
  compared the final voter key index with the saved recovery checkpoint.
  Snapshot-specific assertions run only when a transfer is present in
  the inventory. These results do not establish snapshot creation.
  The local rotation and rolling fixture selection passed 111 tests.
- The same pre-merge Debug CLI also passed the 300-profile
  `quepaxa-mixed-cold` case with both inventory checks in 369 seconds.
  The returning voter and cold majority restarted together. This was one
  Debug pass with coverage polling. Repeatability remains open.

### Dense ordinal merge and encrypted storage checks

- Merged main `889e1c57e7` (PR #2242) at `9b0693d060`. The storage
  audit found three missing test modules. At `8219f6228a` the lifetime
  memory, linked allocation probe and owner slab tests each have one
  shard owner. The shard audit and vector-block store suite passed all
  18 build steps on spiderbeetle. The two runners passed 104 and one
  test respectively. Four benchmarks and Linux-only reserved WAL extent
  coverage were skipped on macOS. The active checks included encrypted
  source-vector maintenance controls, physical inventory, sealed WAL
  recovery, mixed reference maps, sharded checkpoints and spill integrity.
  The local architecture suite passed 179 tests and 857 subtests.
- The stripped Debug macOS arm64 CLI built all 84 steps with Zig 0.17.0
  and one compiler job. Its SHA-256 was
  `9d6b3ba8a6655654b98b5f6b064ab14438fcc26f0bb5a512dae1c68768765059`.
  The seed 683 encrypted vector backfill and restart cases passed on
  Raft and QuePaxa in 80 seconds total.
- On the merged CLI, the first 300-profile `quepaxa-mixed-cold` attempt
  returned HTTP 500 from a ranking query during initial profile loading.
  It stopped before the volume loss. The server error class was unavailable.
  Two further attempts passed in 367 and 396 seconds with the same CLI.
  At `ceb40b185d` the probe includes redacted replay counters on fatal
  server errors and still fails immediately on HTTP 500. Three focused
  diagnostic tests passed locally. The original 500 remains unexplained.
- All five post-merge authorization checks passed in 332 seconds with the
  same CLI. Raft and QuePaxa each ran the three-shard encrypted artifact
  vector search case and the ranked graph revocation case. The fifth
  check repeated ranked graph grants and revocation after standby promotion.

### Frozen imports during QuePaxa consensus rotation

The stopped consensus plan now records the WAL marker and any index
control digests for each frozen import and its change journal. The two
stores must agree on logged or unlogged mode. The consensus command
pins the bytes without loading table keys. Fleet reconciliation uses
the independent table audit and checks the same controls as a primary
rotation. Generation images and installed archives remain envelope-only
for this check. Regenerate outstanding plans covering mutable frozen
imports before advancing them.

Local tests exercise a stopped rotation through detached reconciliation,
including a changed journal index, a missing primary marker and omitted
approval. Separate tests check that changed, extra or missing controls in
the plan prevent the first rewrap. These are local fixture checks with
a simulated native rewrap command.

### Restart verification for frozen tables

At `aa11c0e771`, the rolling restart reader rechecks frozen import and
journal WAL control digests with the same envelope binding used during
rotation. A new control after the audit invalidates the observation.
Logged live WAL indexes can still advance. The stopped inventory and
restart reader share the marker requirements for imports, generation
images and installed archives. Native readers can leave empty lease
files next to frozen cuts. The restart walk checks those files and pins
their generations through the observation.

On macOS arm64 with Python 3.12.11, 4,391 tests passed in 99.94 seconds
across local retirement, inventory, rolling recovery and stopped rotation
suites. The synthetic UNLOGGED cases substitute native marker verification.
The local APFS drills use the existing CLI with SHA-256
`6d7a4a1181e957002e09c477197524eb69141d74c9c44aaf0ed0d98a628148e8`.
They replay the table portion of the restart inventory against the stopped
voter before rotation. The initial QuePaxa assertion included two stores
from a retired group. Those stores remain in the retirement audit and are
excluded from this voter's restart dependencies.

Both encrypted APFS drills in `zig/e2e/antfly/test_backup_restore.py`
passed on the corrected fixture in 104.09 seconds total.
`test_raft_encrypted_frozen_generation` exercised the on-disk import,
its journal and sealed images. The checkpoint variant of
`test_quepaxa_encrypted_frozen_replacement` exercised an installed
archive and cold majority recovery with the incoming voter.
These checks cover local table dependencies, with no cloud or operator rollout.

### Frozen index controls and restored QuePaxa voters

The restart verifier now checks frozen secondary index publication,
repair shadows, LSM manifest and WAL controls, vector checkpoints,
source controls and posting authorities against their physical table
envelopes. The full audit verifies bulk payloads. Repeated restart
checks use the control files and directory generations, without walking
run or segment files. Sealed index checkpoint inventories and receipts
now require `manifest_sha256`. Collect them again from the original
immutable checkpoint before using previous retirement plans.

On macOS arm64 with the same CLI as the preceding APFS drills,
`test_quepaxa_encrypted_replica_survives_cold_restart` initially
stopped before the first rolling restart. The fixture omitted QuePaxa
WAL evidence from its live roster. It now audits six stores per voter
across three voters, including the selected WAL, root projection and
group projection. The verifier still rejects a missing WAL.
The encrypted APFS document rotation case passed in 44.03 seconds
and the relational rotation case passed in 50.27 seconds. Both drills
exercise isolated native recovery and rolling restart while retained
copies still block retirement of the original key. The document case
also compares the text catalog and text WAL manifest digests with the
sealed files and the independent audit receipts.

The 14 local Python suites covering inventory, retirement, rotation
and recovery passed 4,697 tests in 127.20 seconds. After simplifying
the component digest check, 68 checkpoint tests passed separately.
Both backend fixtures also passed the focused checks for missing and
malformed manifest pins. These results use Python 3.12.11 and the
existing local CLI and embedded library. They do not qualify cloud mounts.

### Generated answers after standby promotion

On base `ed725bd2c5`, the extended
`test_standby_promotion_preserves_ranked_graph_grants` and
`test_standby_promotion_preserves_context_vectors` passed together in
93.28 seconds on macOS with Python 3.12.11, two encrypted APFS images
per case and local CLI SHA-256
`6d7a4a1181e957002e09c477197524eb69141d74c9c44aaf0ed0d98a628148e8`.
Both tests exercise JSON and streaming retrieval before and after
promotion. A separate loopback generator observes the authorized
artifact or chunk identities for ranked graph, dense alias and sparse
queries. Readers denied by source permissions or row filters receive
no protected hits or generated answers and cause no model requests.
These cases exercise permissions in effect when retrieval starts.
They do not simulate a grant change during promotion.

### Rotation restart and proof negotiation checks

The kind rotation supervisor now stops its worker after deleting the
interrupted pod and before creating the replacement. The simulation
checks that a changed checkpoint and matching replacement claim
annotation stop the drill at that point. The architecture suite also
checks six proof negotiation sites across metadata, system catalog and
standby code, including the two historical verification decisions.
On macOS with Python 3.12.11, the kind recovery and Zig policy suites
passed 498 tests and 863 subtests. The one skipped native control test
passed separately with the CLI above and the local embedded library.
The new worker stop has only been exercised in simulation.

### Native retained members and provider calls

At `af264cc071`, retirement replay checks the native store, generation,
shard, posting owner and path uniqueness for vector members even if
CURRENT was archived separately or no longer exists. Detached files
outside native directories may still be renamed. At `d3f6ae27b0`,
archive recovery rechecks its current input and scratch identities
around individual AWS and Google storage calls. Google downloads also
check scratch after receiving media headers and before writing data.
The two retirement suites, AWS storage, GCS backup and recovery
authority suites passed 2,931 tests and 149 subtests in 97.59 seconds
on macOS with Python 3.12.11, the local CLI identified in the standby
section and the embedded library. Provider responses were simulated.

### Live rotation worker stops

At `68b1805b02`, each kind voter reports the six observed worker stops
in order. The supervisor checks that the pod is absent after both
deletions. Older reports without worker stops cannot establish this
coverage and must be regenerated. The local kind suite passed all 322
tests. The following live drills used an isolated three-node kind
cluster on Kubernetes v1.37.0 and the existing stripped Debug Linux
arm64 CLI with SHA-256
`2c349093904afe18f0d32f2900a9783c55b6b8cb0d2dbf1aa4dd9289d4ee78b4`.

- The catalog drill ran on 2026-12-26 from 17:40:25 to 17:41:34 UTC.
  All three QuePaxa voters rotated six envelopes in total. Three of
  eight catalog writes occurred with a voter offline. Independent
  replay accepted report SHA-256
  `5fca512190608a7db4d13dc56eafb9b9675e720fce0670c89422b9a2b9b1b936`
  and rejected 18 modified copies, each missing one worker stop.
- The three-shard volume drill ran from 17:41:55 to 17:47:48 UTC
  on the same date and cluster. Independent replay accepted report
  SHA-256
  `d47a3d69f72cff7051cfa7e98db078b00b4960ce6ced2a1998221eb4e7aff5a2`.
  It records 36 worker stops across six voters, six replaced volumes,
  48 restored envelopes and 27 writes, including nine during voter
  outages and one per shard after restore.

At `72a140a1ca`, the kind volume drill also checks the backing PV
UID, local path and reverse claim binding and rechecks the restored
bindings after replication catches up. The 47 volume tests passed.
These changes were made during the drill. Separate calls checked live
source and replacement bindings, and replay of captured Kubernetes
metadata matched all 12 physical identities to the report. The new
checks did not gate the running drill. Both drills used synthetic data
and local-path storage. Neither establishes hosted recovery or key
retirement eligibility. The disposable cluster and image were removed.

### Lost acknowledgements during native lifecycle operations

On base `a2db051b3a` with Python 3.12.11 on macOS and local embedded
library SHA-256
`09083e75f6447d1efc4284c07460846e828f723c2536d37c3f58bd9abde7c313`,
all 261 managed lifecycle tests passed in 31.79 seconds. The two
`test_native_lifecycle_resumes_after_lost_publication` cases run each
step in a fresh process against a protected directory. They force an
abrupt exit after each of six native results and before the coordinator
publishes its checkpoint. These cover staging, migration publication,
a partial rotation batch, successor publication, predecessor verification
and predecessor removal. Retry resumes from the previous durable phase.

The document case used five rows and two-row batches. The relational
case imported 1,025 rows from the pinned v0.3.10 column export and
rotated in batches of 128. Both removed the old file and field keys
from the local fixture after reclamation, verified the terminal
rotation receipt again and checked public and decrypted reads for every
row after cold reopen. The directory keyring stayed independent. These
cases do not authorize destruction of keys needed by other copies.

The two native cases also passed in 14.51 seconds after adding a seventh
exit during cancellation. The worker exits after removing a partially
copied generation while the coordinator still records `cancelling`.
A new worker confirms the signed cancellation, checks the migration
receipt against the original active file, then starts a distinct rotation.

### Physical recovery evidence and rotation retries

At `9a7609a790`, the three-shard volume drill passed with the backing
volume checks active throughout. The isolated kind cluster used Kubernetes
v1.37.0, the standard local-path class and the same Linux arm64 CLI
`2c349093904a` as the earlier worker stop drill. From 18:13:14 to
18:20:36 UTC on 2026-12-26 it recorded 36 worker stops, nine writes during
voter outages, 48 restored envelopes, and one post-restore write per
shard out of 27 writes. The six source and six replacement volumes
had distinct Kubernetes PV UIDs and distinct normalized path digests.

Independent replay accepted report SHA-256
`b608fb7b370171da7598b53be1e2bf94f950351e0d7cce91e9e3a6683c3ddf90`
and rejected all 72 substitutions of a source UID or path digest for a
replacement. Regenerate volume reports without those fields. The 408
kind recovery, volume and receipt tests passed in 14.35 seconds. These
checks apply to the disposable local-path provisioner. The cluster
and local image were removed.

At `c946493a12`, stopped voter rotation reauthenticates an already
installed successor and syncs its directory before continuing after a
lost reply. At `a5c34abc2b`, standby retirement checks both sides of
each checkpoint and archive pair before dispatch. The six rotation
suites and retirement evidence suite passed 2,583 tests in 132.15
seconds with Python 3.12.11 on macOS and the existing packaged CLI
and library. Sync failure and lost reply cases use fault injection.

### Managed SQL recipient exports

At `e3989237bf`, managed reads admit `pgp_pub_encrypt` and
`pgp_pub_encrypt_bytea` as final projections. Each protected payload,
recipient selector and option still requires its own decrypt grant.
As with symmetric packet creation, nested, grouped, DISTINCT and
output-ordered uses remain excluded. This is the existing classical
OpenPGP compatibility profile for application values. It provides
no post-quantum protection and does not wrap database keys.

On spiderbeetle, Zig 0.17.0 passed all 19 tests with no skips or leaks
using `zig build antfly-sql-managed-relation-test -j1 -Dstrip=true
-Doptimize=Debug -Dmetal=false -Dcuda=false` from `zig/`. This includes
compiling a prepared LEFT JOIN and checking each table's private
input mask. The focused build reported 7 GiB peak compiler RSS.
The architecture suite passed 182 tests and 863 subtests on macOS.
PostgreSQL 18.7 independently accepted the disposable recipient fixture
for text and binary round trips. The previous local server returned
UndefinedColumn on the newly added managed export. Running the updated
server through the clustered Pgwire test with `ANTFLY_PG_BIN` set
remains necessary to verify live grants and failover.

### Historical proof authority and remote grant withdrawal

At `5cb7772e41`, the released FK acknowledgement fixture selects the
original enrollment decoder floor. After cold reopen its historical
signature verifies, but its enrollment cannot supply a PQ verifier.
After rotation and snapshot restore, a claim naming the prior verifier
still resolves to that key. Substituting the successor ID fails for
both historical and PQ reads. On spiderbeetle, Zig 0.17.0 passed all
56 tests in `antfly-metadata-proof-policy-test` with Debug, `-j1`,
`-Dstrip=true -Dmetal=false -Dcuda=false` and 8 GiB peak compiler RSS.

At `daeb815ee6`, all six `document_grant_withdrawal` cases passed in
188.84 seconds on macOS with the packaged CLI (SHA-256
`6d7a4a1181e957002e09c477197524eb69141d74c9c44aaf0ed0d98a628148e8`).
The tests withdraw a tenant grant while both original owners are down
and check direct document, SQL, vector, cursor and change reads again
after rejoin. The second tenant retains access. The protected Raft and
QuePaxa variants each check 30 stopped replica envelopes and scan for
the private document label.

At `01f88c6b66`, the same CLI passed 12 retrieval cases in 110.43 seconds
and three retry and fallback cases in 46.45 seconds with local providers,
Raft, QuePaxa and encrypted APFS fixtures. Removing the bearer key or
replacing its inherited grant during generation stops JSON and streaming
answer delivery. An authorized streaming hit can precede the denial.
After key withdrawal during a rate-limited call, the primary receives no
retry and the fallback receives no prompt. The owner can still start a
fresh request. These cases use loopback providers.

### Rolling checkpoint publication after worker exit

At `06e1572082`, rolling rotation publishes a new checkpoint with one
exclusive rename. On macOS, the rolling recovery, retirement evidence
and managed lifecycle suites passed 2,698 tests in 109.97 seconds with
Python 3.12.11 and the existing packaged CLI and embedded library.
The final 14 focused checkpoint cases also covered unavailable rename
support and invalid filenames. In a network-disabled Linux container
(`antfly-local-native-recovery:8841d5a`, Python 3.13.5) a worker exited
immediately after rename. Retry confirmed the same single-link inode
and a conflicting publication failed without changing it. These tests
cover process exit on local filesystems. They do not simulate power loss
or establish durability on a hosted volume.

### Revocation while waiting for derived data

At `7ba1692c5e`, all six lineage wait cases passed in 60.27 seconds on
macOS with Python 3.12.11 and packaged CLI SHA-256
`6d7a4a1181e957002e09c477197524eb69141d74c9c44aaf0ed0d98a628148e8`.
The fixtures covered encrypted Raft, encrypted APFS and encrypted
QuePaxa with another voter handling ingress. Both the three-second
timeout and the longer wait through refresh completion returned 403
without private source identifiers after admission changed. A new
request with a withdrawn key returned 401. The owner could still read
the refreshed lineage.

The ranked graph standby test passed in 35.48 seconds on two encrypted
APFS images with the same binary. Withdrawing the key during reranking
denied the pending response. A fresh request failed before reranking,
and the key remained invalid after seeding and promotion. This covers
withdrawal before seed capture. It leaves withdrawal during promotion
as a separate qualification case.

### Independent recovery mounts and lake index restart

At `ca96e1db20`, the recovery verifier checks directory identity and
resolved ancestry before scanning and again before releasing receipts.
This catches a source that appears or changes to point at a restore
during a scan. It does not establish physical volume independence or
provide a continuous mount lock. The local artifact recovery and key
retirement suites passed 1,986 tests in 73.30 seconds.

With the same packaged CLI as the lineage tests, seven lake recovery
cases passed in 117.63 seconds on macOS. These covered local protection,
encrypted cache, plaintext upgrade and Raft and QuePaxa with and without
cache. The eighth case passed separately in 5.27 seconds using released
v0.3.10 writer SHA-256
`158465942293243ffb8e78b093313173a743cef13df03c75cc919c3be7ae3276`.
The checks include independent recovery of retained copies, unchanged
sealed objects after rewrap, data-key replacement and cold search with
the predecessor offline. These runs used local filesystems.

### Standby mutation refusal and restored artifact filesystems

The ranked graph promotion test at `9ebc044178` passed in 35.75 seconds
on two encrypted APFS images with the lineage CLI above. Both the active
primary after seed capture and the promoted server refused API key
deletion with HTTP 503 and `ha_mutation_not_replicated`. The key remained
usable with its original graph filter. A caller must treat this response
as a failed revocation. Active HA still lacks replicated key deletion.

Artifact recovery checks every restored tree against its root device
during preflight, authentication and final receipt validation. Retained
inventories can still span devices. Three regressions cover a grafted
envelope, object directory and nested payload. The selected recovery,
retirement, retained backup and managed lifecycle tests passed 615 cases
in 78.01 seconds. A disposable encrypted APFS image also passed a local
check of nested device rejection, multi-device retention and invalidation
on detach. A device check cannot establish separate failure domains or
detect every bind mount within a filesystem.

### S3 transfer evidence and Zig proof inventory

At `cdc114e5d2`, the offline S3 TLS verifier rejects conflicting event
IDs even when an unrelated record precedes a scoped retry, range read
or multipart upload part. Local tests include JSON and gzip inputs in
both orders. All 19 AWS storage tests and 149 subtests passed in 2.17
seconds with the packaged CLI used for the lineage tests. These fixtures
include a protected Lite restore and make no hosted AWS claims.

At `3c58221d73`, the shared proof inventory covers 420 additional Zig
files outside package and library source directories in this checkout.
The consensus benchmark's catalog boot request has an explicit check
for the ML-DSA countersignature step. The local hybrid proof policy
suite passed 73 tests and 164 subtests in 38.68 seconds. These source
checks supplement runtime and historical verification tests.

### Simultaneous QuePaxa mixed-index restart under local load

With the lineage CLI above, the 300-profile `quepaxa-mixed-cold` APFS
drill failed after 454.46 seconds on macOS during concurrent unrelated
compilation. After volume replacement and source updates, one voter
missed the 120-second local read deadline during simultaneous restart.
It returned 13 HTTP 503 responses and 13 read timeouts. Deferred apply
indexes advanced from 2,554 to 2,771 with 41 apply deferrals, 52
publication admission deferrals and two publication rejections. The
run stopped before rolling primary key replacement and final retirement
verification. The counters alone do not establish the cause.

At `c579426351`, the replay observer separately counts known admission,
apply and rejection reasons without emitting producer names or row
values. All four focused observer and vector probe tests passed. The
drill keeps its original deadlines.

A separate APFS run at `c579426351` on spiderbeetle used the earlier
stripped Debug CLI `9d6b3ba8a665` and a freshly synced locked Python
environment. It failed in 142.89 seconds during the initial profile
probe, before volume loss. The four logs reported 41 `baseline_pending`
publication rejections, 290 `NotLeader` admission deferrals and 30
`RaftApplyWriterUnavailable` apply deferrals in total. The final eight
rank probes recorded four HTTP 503 responses and four read timeouts.
This result does not identify the cause of the later restart timeout
on the other host. Both cases remain open.

A traced rerun with the observer at `18fce948f8` and the same earlier
spiderbeetle CLI passed in 382.52 seconds. Two owner closes on one
voter took 14.66 and 14.89 seconds while ordered replay reported
`RaftApplyWriterUnavailable`. This is evidence of contention. It does
not establish why the earlier drills timed out.

At `dc6dabde07`, a freshly authenticated learned frame can use the
existing two local apply retries even at the end of a range or in a
single-frame response. The tests check the retained prefix, WAL reads
and HTTP request counts. All 44 QuePaxa shard HTTP tests passed in
stripped Debug on spiderbeetle.

The owner cancellation change passes the close signal through artifact
and entity work acquisition, scoped context planning and submission.
Discovery rechecks cancellation before handing out a token or scope.
A fresh mixed-index voter-loss and cold-restart run with a rebuilt CLI
is still required to measure the effect. The traced pass above predates
both changes.

The focused artifact port test passed on spiderbeetle with zero leaks.
It simulates cancellation inside discovery and repeats the call after
close. The architecture checks passed 183 tests and 863 subtests.
The linked owner suite requires a larger build host than spiderbeetle.

The stripped Debug privacy build completed all 38 steps on spiderbeetle.
Its three runners reported 2, 213 and 97 passes with no skips or leaks.
The focused context host test exercised cancellation during planning and
submission and passed. The linked owner tests passed type checking only.

### Large recovery evidence fields

The shared JSON receipt hasher escapes strings in 16,384-code-point
chunks, including object keys. It retains the previous sorted ASCII
encoding, compact separators and rejection of non-finite values.
The digest tests compare against `json.dumps`, including nested repeated
values, split surrogate pairs and escaped control characters.

On local Python 3.12.11, one comparison against the previous streaming
encoder at `4b77762405` measured the following peak traced allocations.
The input was already decoded. Each pair produced identical SHA-256
receipts. CPU time was measured separately with tracing off.

| Input | Previous peak bytes | New peak bytes | Previous CPU ms | New CPU ms |
| --- | ---: | ---: | ---: | ---: |
| One 16 MiB ASCII field | 16,911,973 | 49,959 | 31.57 | 27.22 |
| One field with 4,194,304 four-byte Unicode characters | 50,466,445 | 459,578 | 33.16 | 30.83 |
| 16,384 rows with an integer ID and 1 KiB ASCII field | 6,342 | 3,114 | 46.55 | 46.67 |

Sorting still uses memory proportional to object width. These measurements
cover only evidence hashing. They exclude archive decoding, database
restore, CLI output buffering and JSON parsing.

The digest, rolling, GCS and local restore, retirement and managed
lifecycle suites passed 2,901 tests with the local embedded Python SDK,
CLI `6d7a4a1181e9` and library `09083e75f644`. Provider calls were
simulated. The binaries predate the storage owner cancellation changes.

### Owner handoff during discovery

At `75fc5196b3`, QuePaxa admission checks cancellation and the routing
deadline before starting a peer task and after joining a successful
task. This covers a task that finishes before the waiter enters its
loop. Completed row writes still return the decided index. The focused
`quepaxa-admission-test` passed on spiderbeetle in stripped Debug,
including cancellation during discovery, uncertain votes and completed
decisions. Both data runtime roots passed `antfly-data-runtime-check`
with the voter transfer and ordered artifact upload filters.

`antfly-storage-owner-callback-test` ran the three enrichment callback
tests without opening a native storage kernel. The owner close fixture
uses both the artifact and entity work hooks. Both refused a paused
owner, canceled interrupted acquisition, discarded a late successful
token and accepted a subsequent active acquisition. The storage ABI
and QuePaxa inventory, journal and history checks passed 316 tests and
18 subtests. Linked engine cleanup and the rebuilt cluster restart
remain separate checks.

### Offline S3 transport evidence

A local Python 3.12.11 comparison with `bf6fd742fb` used a synthetic
gzip log with 2,048 successful UploadPart events, a completion and a
version-pinned GetObject. Each event included an 8 KiB ASCII resource
description. The decoded JSON totaled 17,627,770 bytes. Both verifiers
produced identical reports for all parts under `require_mlkem1024`.
Peak allocations measured by tracemalloc fell from 55,684,586 to
4,073,173 bytes. One additional run with tracing disabled measured CPU
time of 22.1 ms before and 83.0 ms after. The streaming verifier hashes
the entire selected event before discarding unneeded fields. Event IDs
and report entries still scale with the transfer count.

The offline AWS suite passed 22 tests and 205 subtests with local CLI
`6d7a4a1181e9`. Coverage includes split values and encodings, truncated
gzip trailers, duplicate fields, changed inputs, per-record limits,
and conflicting event metadata. No AWS or Colony deployment was used.

### Managed Raft proof enforcement

Managed row activation, checkpoint activation and snapshot negotiation now
use the shared storage root verifier for the classical signature. Their
ML-DSA-87 checks remain mandatory. A snapshot offer requires the proof
field during JSON decoding. The sender constructs the offer only after
signing its request or probe. This keeps complete offers wire compatible.

On spiderbeetle, Zig 0.17.0 stripped Debug `antfly-managed-raft-proof-test`
passed all 36 build steps. Of 49 passing tests across the two runners,
ten exercised managed activation, checkpoint proof, negotiation, policy
recovery and grant semantics. The remaining tests were discovery and
module checks. The negotiation fixture rejected a missing PQ field,
a changed verifier and a damaged publication signature. This fixture
uses a local executor and does not qualify a deployed network path.
The architecture suite passed 183 tests and 863 subtests. The primitive
verifier inventory allows no direct Ed25519 verification in server
production functions under `zig/pkg/antfly/src`. The shared embedded
identity implementation still verifies the classical half of hybrid proofs.

### Live voter key reconciliation

On the branch based at `481d66ed6d`, the pre-stop gate now reconstructs
the selected voter's required keys from the pinned index before opening
mounted files. It checks all peers against their approved rings, including
completed voters. Snapshot and spool dependencies must match their parent
directory's voter, store, envelope digest and retention status. A mounted
spool alone cannot satisfy live voter coverage. The operator still supplies
the trusted checkpoint and the live cluster observation.

The local retirement suite passed 1,946 tests with the packaged CLI
(`6d7a4a1181e9`) and embedded library (`09083e75f644`) before moving the
available-key comparison ahead of mounted reads.
The final focused run passed 1,151 tests across rolling recovery,
compacted dependencies, frozen inventory and the retirement suite's
gate, rolling, restart and handoff cases. These checks exercise local
fixtures and do not qualify a hosted fleet.

### QuePaxa prefix continuity across resumes

On the branch based at `de58e9bc05`, the local rolling, retirement,
compacted dependency and frozen inventory suites passed 2,904 tests
using CLI `6d7a4a1181e9` and embedded library `09083e75f644`. The mounted
handoff fixture advanced one peer from 40 through 41 to 42 across separate
checkpoints. A different peer reporting a conflicting prefix at 41 blocked
publication. A matching observation allowed the verifier to discard the
extra entry. The live restart gate also checks these prefixes before a
voter stops. Mounted QuePaxa progress from an earlier PR build lacks
`mounted_data_prefixes` and needs fresh verification. Keep the operator
checkpoint trusted. The verifier cannot independently reproduce historical
disk samples from the current mounts.

### Kind recovery write evidence

Based at `5d0ed40cd7`, the kind drill and receipt verifier require each
replica to pass the highest prior applied index on its shard after a
recovery write. The drill carries progress between voter restarts. The
three isolated cold reads form one configuration, so the order in which
the operator reopens the PVCs does not impose a new membership boundary.

All 413 kind recovery, volume and receipt tests passed locally with CLI
`6d7a4a1181e9` and library `09083e75f644`. Offline replay of the three-shard
volume report `b608fb7b3701` accepted the original Linux arm64 run and
rejected all 45 stale substitutions across three voters, three shards
and five boundaries. Those boundaries were the two subsequent pre-stop
samples, isolated reopen, post-recovery write and post-restore write.
The revised collector still needs a fresh live run.

### Native dependencies on recovered files

Based at `10ebfaba74`, the shared archive verifier requires a native
stream descriptor before restoration. The Lite inspector also validates
the native file descriptor and any redundant identity or cipher fields
before projecting the receipt. Local dependency, authority, GCS, local
backup and AWS storage tests passed 463 cases and 205 subtests with CLI
`6d7a4a1181e9` and library `09083e75f644`. The providers were simulated.
This changes new collection. It leaves the policy for replaying older
key-only inventory reports unchanged.

### Nested recovery descriptors and packaged clients

Based at `7a2d624592`, the shared dependency reader rejects directory
and Raft snapshot fields on artifacts without the corresponding decoder.
Descriptor verification covers the selected QuePaxa transfer as well as its
WAL. The packaged CLI tests always compare Lite inspection, archive
inspection, verification and the retained manifest. Local runs now exercise
the same descriptor assertions as CI without an environment switch.

The expanded local retirement, provider, compacted snapshot and kind
suites passed 3,725 tests and 205 subtests. After removing the optional
test mode and adding the direct manifest comparison, 976 targeted tests
and 205 subtests passed with CLI `6d7a4a1181e9` and library `09083e75f644`.
These checks used simulated cloud services.

### Interrupted API key revocation

On the branch based at `b2a04282de`, the user manager removes the
credential from active lookup before durable deletion and retains only
the owner and key ID for retry. A pending deletion blocks portable auth
seed capture. Deleting a user first withdraws all that user's API keys
from lookup and keeps the owner available for retry until the store
confirms the deletions. A successful retry also handles an absent key
after a lost acknowledgement.

On spiderbeetle with Zig 0.17.0, stripped Debug
`antfly-usermgr-storage-test` passed 66 embedded and seven server tests
with no skips or leaks. The LSM storage fixture injects failure before
deletion and after commit, checks denial, ownership and seed capture,
then retries and reopens the manager. The separate ABI provider was not
linked in this run. The full target exceeds the host's memory budget.

The retry state is process-local. A failed response does not establish
durable revocation. If the process exits before the store accepts the
delete, reopening can load the old credential. Retry against the durable
store and verify denial. Active HA still refuses unreplicated key changes.

The follow-up fixture based at `a5b30769ed` also checks an in-flight
document grant, a new document grant, a producer read and a retained SQL
credential. Each loses access immediately after either storage error.
The exact CI invocation with `-Dcpu=baseline -Dstrip=true` passed all
73 tests on spiderbeetle, including the expanded fixture.

### Fresh three-shard kind volume drill

The first local attempt stopped after data voter 6 rejoined. The batch
write returned HTTP 202. Its body was not retained, so the exact outcome
is unknown. The collector now recognizes only a `committed_pending`
receipt with exact counts on this response path. It never resends that
write. It requires routed and local readback on all connected data voters
before continuing. Seven focused tests cover successful resolution, local
read failure, repair debt, incorrect or non-integer counts, duplicate
fields and an unknown outcome.

The retry on a new two-worker kind cluster passed from 20:34:00 to
20:44:24 UTC on 2026-12-26. It used the Linux arm64 CLI
`2c349093904afe18f0d32f2900a9783c55b6b8cb0d2dbf1aa4dd9289d4ee78b4`
and the collector changes in this commit. The run rotated three data and
three catalog voters, cold-opened each data voter separately and replaced
six volumes from 9,557,071 bytes of sealed archives. The report records
48 verified restored envelopes, nine writes during outages and three
writes after replacement out of 27 total. The retry did not receive a
pending response, so that branch has fixture coverage only.

Independent replay accepted report SHA-256
`c0c0e55eb7a422a60f66b2007e2547805c376a8bf8e518797a661ccb665959e4`
and rejected all 45 stale checkpoint substitutions. Both clusters and
their temporary images were removed. This qualifies the collector on
local kind with the pinned CLI. It does not qualify the latest Zig code
or any cloud provider.

### Atomic API key withdrawal during user deletion

The user manager now submits every active and pending key for one owner
in one store operation. The LSM adapter checks each persisted owner and
key ID in the write transaction. A mismatched record aborts the batch.
Retries tolerate missing rows, including a single key whose earlier
deletion committed without an acknowledgement. Loading credentials
also requires the stored key ID to match the namespace key.

The storage test reloads a manager from the same LSM backend before
retrying a lost acknowledgement. Two live siblings and the previously
withdrawn key stay absent. A different owner's key survives. A mixed
owner batch rolls back even after staging a valid deletion.

This covers manager reinitialization after commit. A failed write
before commit still requires a retry while the original manager denies
access and blocks seed capture. The account row and policy removal are
separate operations. Process termination before commit, power loss and
cross-voter revocation require separate qualification.

### Restartable account withdrawal across split auth stores

Account deletion now replaces the password with a reserved deletion
marker in the same write transaction as API key withdrawal. The manager
denies local authentication, reuse and seed capture while work is
pending. After commit, startup repeats policy cleanup before removing
the account row. A policy failure prevents admission. The transaction
checks the original user instance before writing the marker. Standby
capture, validation and installation exclude the marker.

The stripped Debug storage target passed 74 tests on spiderbeetle.
The split-store test closes and reopens separate on-disk LSM handles
over four boots, including a failed restart, a successful retry and a
second restart after username reuse. These are orderly closes with
injected errors. A failure before the first durable write still requires
a retry and the test does not exercise distributed revocation.

### API key owner identity on reopen

New key records persist the 16-byte user instance. Startup validates
all owners before writing any missing bindings. A missing account or a
different instance stops admission with `InvalidApiKeyOwner`. For old
records without an instance, the only available binding is the account
present at upgrade. Historical username reuse before that point cannot
be inferred. Upgrade writes are resumable per record. Older readers
that reject unknown JSON fields require upgrade before reading the new
records.

The stripped Debug target passed 75 tests, including a synthetic
pre-binding row, persistence of its upgraded identity, an orphan and
a replacement owner. This does not qualify an actual released binary
or mixed-version cluster. The architecture suite passed 183 tests and
863 subtests before the owner identity change.

### Standby and direct credential restore

Capture, standby admission and direct import now check the same identity
relationships. Each key must name its row ID and an account with a
password. Bound keys require the exact persistent instance. Duplicate
instances, malformed key material and pending account deletion markers
prevent publication. The cluster bootstrap guard survives capture even
though its original owner may subsequently be removed.

Standby installation hashes the buffer it parses against the topology
descriptor on each read. The shared installer consumes that parsed seed
and rejects nonempty account or policy namespaces. The intended target
is an exclusively held, fresh generation. The identity check keeps a
summary per username while the caller holds the seed bytes.

On spiderbeetle the stripped Debug user manager storage target passed
76 tests with no skips or leaks. Coverage includes the shared installer,
changed bytes, size mismatch, inconsistent account identity, an existing
destination and a synthetic earlier credential restored to disk. The
authorization architecture checks passed 59 tests and 31 subtests.
These checks cover the caller wiring statically. Running the complete
standby promotion with the rebuilt server, testing a released binary
and proving distributed revocation after capture remain separate gates.

### Post-capture key withdrawal on whole-instance HA

The standalone primary can publish a versioned API key withdrawal as
a whole-instance metadata WAL record. This requires blocking RemoteApply
with a positive required count equal to the configured standby list.
The record binds the original account instance, public key ID and key
creation time. It carries no credential secret, verifier or username.
Primary restart and standby apply dispatch the same record. Duplicate
replay is harmless and a conflicting identity stops replay.

The writer orders WAL sync and local withdrawal against seed capture,
then releases the shared mutation barrier before waiting for RemoteApply.
An uncertain outcome returns HTTP 503 and does not restore a locally
withdrawn key. Successful public deletion requires the live generation
check and the replication acknowledgement. Operators must verify the
applied frontier before promotion after a timeout. Lossy promotion or
restoring an earlier seed without its WAL can still lose a withdrawal.

The user manager rejects local-only credential and policy writes while
continuous HA is active. Creation, password changes, user deletion, role,
permission and row-filter changes remain unavailable under that policy.
A promoted node without matching synchronous configuration cannot publish
new withdrawals.

The stripped Debug storage suite on spiderbeetle passed 77 tests without
skips or leaks. The focused protocol test used memory credential stores,
the production withdrawal coordinator and a test publisher adapter over
real primary and standby WALs. It checked a partial standby requirement,
a withheld acknowledgement, release of the seed barrier, primary log
reopen, replication, apply and promotion. Separate LSM tests checked
replay against restored credentials, retained grants and identity conflicts.
The authorization suite passed 60 tests and 31 subtests.

The standalone runtime fixture and the HTTP ranked graph test now cover
the production writer and post-capture revocation respectively. The latter
was collected only. Both still need execution with full server dependencies.
The standalone build graph exceeds the 16 GiB secondary host's capacity.
No hosted deployment or mixed-version qualification was performed.

### Retrying synchronous withdrawals after restart

An absent API key on a primary now requires acknowledgement of the sampled
catalog frontier before a retry can report absence. A pending deletion or
a lagging standby keeps the outcome uncertain. Retries add no new WAL entry.
All-slot policies count distinct names even when the configured minimum
is smaller. Duplicate names fail validation before publication and on retry.

The stripped Debug user-manager storage suite passed all 77 tests on
spiderbeetle with no leaks or skips. It exercised primary reopen after a
withheld acknowledgement, two-slot selection, received versus applied
progress, unchanged WAL on retry, and promotion.

### Released credential upgrade and admission inventory

The local qualification runner now accepts `--focus released-auth-upgrade`
with `--released` and `--released-sha256`. The test creates disposable
credentials using the pinned writer. It checks the original read grant
and denied writes on that writer and two candidate starts without bootstrap
credentials. The candidate deletes the key and rejects it both immediately
and after restart. The administrator can still read the original document.

On Darwin arm64 this passed with v0.3.10 writer `158465942293` and
candidate `6d7a4a1181e9` in 7.59 seconds through the runner. This is a
standalone upgrade baseline. The candidate predates the withdrawal changes
at `c10b7ddb7a`. The released server returned InvalidArgument during a
separate authenticated seed capture attempt. That restore and encrypted
volume recovery are outside this result.

The exact derived-data inventory now requires both regrant and API key
withdrawal during lineage waits on each backend. All 567 local runner
tests passed, including collection against the 26 volume, 40 Raft and
30 QuePaxa cases. Collection does not establish runtime enforcement.

### Restart dependency ownership

The shared voter key index now checks each scoped reference once across
live and retained stores. It rejects a different audited wrapping key,
unassigned snapshot, decoder or QuePaxa owner evidence, a rotation without
Raft snapshot dependencies, and conflicting consensus roles for one WAL.
References may repeat in distinct inventory scopes.

Starting from `0202a1458a`, 2,729 local retirement, rolling recovery,
compaction, Raft snapshot and voter rotation tests passed with the existing
CLI `6d7a4a1181e9` and embedded library. After adding the final snapshot
and mixed-consensus checks, 36 focused restart tests passed. The architecture
suite passed 185 tests and 865 subtests. The additional absent-key retry
guard and existing withdrawal guard then passed together. The ranked graph
standby test now checks HTTP 404 on retry after synchronous withdrawal.
It collected successfully and still requires a rebuilt CLI for execution.

### Credential preflight and durable recovery receipts

At `9481db976c` local startup validates the full set of account identities
and API key ownership before writing released-store upgrades. It rejects
duplicate identities. The manager rejects request-scoped exclusions when
creating durable grants, and portable seed inspection checks permission
and resource types against the manager's vocabulary. The stripped Debug
user-manager suite on spiderbeetle passed 79 tests without skips or leaks.
The new cold-open case uses an LSM fixture. The v0.3.10 HTTP baseline
above still needs repetition with this revision.

The fleet coordinator reads each authenticated member checkpoint back
before acknowledging a page or a terminal step. Reclaim must preserve
verified dependencies. Released decoder and materialization directories
must contain only their 32-byte scope marker. A tenant reopen receipt
covering directory envelopes cannot clear an unfinished spool. Offline
provider checks now share object name validation and check historical
S3 version identifiers even when the current head is a delete marker.

The combined local run passed 832 tests and 244 subtests across fleet
lifecycle, frozen inventory, simulated GCS and AWS verification and query
authorization. Another 40 overlapping-scope and retained restore checks
passed. These runs used CLI `6d7a4a1181e9` and library `09083e75f644`.
The broader retained inventory and rotation run passed 1,971 tests.
No hosted restores, physical erasure checks or cloud key retirements ran.

### Atomic row-filter replacement

Starting from `1bd76bda97`, singleton Casbin row filters replace the
previous exact subject and table rule in one storage transaction. The
enforcer prepares the next rule before publishing it. After a lost reply,
a fresh adapter read must confirm the exact singleton before reporting
success. If neither commit nor readback succeeds, the caller receives
an error and must retry or reopen to resolve the outcome.

The released policy key encoding is unchanged. The shared decoder keeps
the JSON tail intact when a filter value contains `::`. It rejects malformed
filter JSON during local open and standby seed validation. Writes reject
ambiguous subject or table names that cannot round-trip in that encoding.

The stripped Debug suites on spiderbeetle passed 81 user-manager and
storage tests plus seven Casbin tests with no skips or leaks. Faults
covered allocation failure, refusal before replacement, lost replies
during insert and replacement, stale writers and malformed policy data.
A disk-backed store was reopened and restored through a portable seed.
The architecture suite for query authorization passed 62 tests and 31
subtests. The expanded v0.3.10 HTTP upgrade drill passed in 7.67 seconds
with candidate `6d7a4a1181e9`, including row visibility before and after
a grant change, cold restart and API-key withdrawal. This HTTP result
predates the atomic writer. The fault tests exercised the changed writer.

### Unconfirmed restrictions, restart receipts and relay negotiation

A row-filter write whose outcome cannot be read back fences affected
authorization, policy removal and portable seed export. An exact retry
reconciles durable state before attempting another write. The stripped
Debug user-manager and storage suites passed 82 tests and Casbin passed
seven. The query authorization checks passed 63 tests and 31 subtests.
The HTTP 503 mapping still needs a rebuilt CLI for integration coverage.

Rolling recovery checks reconcile ordered restart history with handoff
receipts. Transport plans can pin server SPKI and application protocol
on each TLS leg independently. The local relay drill checks both ALPN
selections on a successful session and only claims frontend negotiation
when upstream authentication fails. The combined local transport,
transport and rolling recovery Python suites passed 1,229 tests.

Candidate `6d7a4a1181e9` failed the stricter relay check because its HTTP
client omitted ALPN. The updated HTTPX client offers HTTP/1.1 on ordinary
HTTPS requests and preserves explicit HTTP/2 prior knowledge. The HTTPX
suite passed 681 tests with 10 skips. Focused ClientHello framing and
response selection tests passed. A loopback OpenSSL session with a
CA-signed ML-DSA-87 leaf, SecP384r1MLKEM1024 and AES-256-GCM confirmed
selection and omission with the updated client. Full CLI relay and
hosted qualification remain open.

### Exact policy removal and fleet recovery preflight

Initial row-filter inserts and exact removals check the durable subject
and table prefix inside the write transaction. Duplicate predicates
block local reopen and portable seed admission. A lost deletion reply
is reconciled before a same-value set can be accepted. When readback
also fails, an exact deletion retry must resolve the outstanding change.
Authorization management reads copy their results under the manager's
snapshot lease and release the copies with the owning allocator.

The stripped Debug storage and user-manager suites passed 83 tests with
no skips or leaks. Cases included a lost deletion acknowledgement with
and without readback, a refused deletion, same-value restoration, stale
insert and delete, duplicate policy records and empty wildcard inputs.
The HTTP architecture checks passed 64 tests and 52 subtests. Runtime
coverage of the changed endpoints still requires a rebuilt CLI.

Fleet rotation preflight now rejects invalid native operation and file
IDs and key references before changing any member. Cancellation must
account for pending members and agree with the native copy outcome.
Retirement checks reject conflicting retained formats, misplaced key
claims and conflicting S3 archive identities. Both retirement suites
passed all 2,781 tests with the existing local CLI and embedded library.
These offline results do not establish hosted recovery readiness.

### Retained index ownership, consensus receipts and inherited restrictions

On Darwin arm64, CLI `6d7a4a1181e9` and library `09083e75f644` passed
2,941 rotation and retained-copy cases with the checks at `ba3a069188`.
A detached QuePaxa audit now selects one WAL per voter placement in one
transfer scope. Failed audits leave earlier voter evidence intact.
Shared rotation checks reject conflicting receipt references, digests
and unsupported statuses. At `24301106c2`, the 268 stopped-index cases
passed with the same binaries. Each live and retained owner must supply
a current envelope. Its digest, owner and recovery profile must match
the secondary files. This includes native vector, frozen, journal-only
and LEANN fixtures.

At `61c60f8559`, the 12-case verifier archive focus passed with the same
CLI. Two cases pair original v0.3.12 child and foreign-key enrollments
with new hybrid successors. Recovery requires the original activation
marker and restores the missing identities and verifier bytes. A loopback
recorder checks which submissions leave the CLI. The checkpoint framing
is synthetic. Historical replay of a complete released production catalog
remains open.

The v0.3.10 credential upgrade drill passed with writer `158465942293`
and reader `6d7a4a1181e9`. It transfers a direct row filter to a role,
replaces it, restores a deleted direct restriction and rechecks the same
bearer after cold opens. The artifact source promotion drill passed in
71.55 seconds. An API key issued before role membership and the account
itself observed the same source restrictions before and after promotion.

The ranked graph drill on this older reader cancelled a pending rerank
after an inherited restriction changed. It stopped before promotion at
the subsequent post-seed key withdrawal, which returned HTTP 503 on that
build. The worker now forwards callback errors to the test thread. This
case and the strict two-leg ALPN relay require the rebuilt CLI.

## December 26 local recovery and managed SQL checks

At `171f36960f`, managed point writes admit bounded, deterministic SQL
expressions over supplied values. The stripped Debug managed-relation
suite on spiderbeetle passed 20 tests. The PostgreSQL 18 comparison
passed on reader `6d7a4a1181e9` for prepared digest, HMAC and AES-CBC
writes and binary readback. That comparison exercises ordinary SQL.
The clustered managed writer and ticket replay case needs a build with
the new admission code.

At `f480413a0f`, 1,466 focused Python tests and 52 subtests passed
across transport, retained backups, kind recovery, volume replacement
and query authorization. The interrupted staging test resumes a
file of 16 MiB plus 19 bytes at an unaligned boundary using one 1 MiB
buffer per attempt. It checks the resumed source offset and final
digest. Throughput and peak process RSS remain unmeasured in this test.
A transport plan can now pin a per-request `probe_id` on every TLS leg.
Matching proxy builds alone cannot identify which route served a probe.

The local kind Lite drill and independent replay passed with stripped
Debug Linux arm64 CLI `2c349093904a` and report digest
`a88eddfe7d52fe4b7e60b6f95302ad326083f5f3d66f8db885f21254f8413abe`.
Regenerate earlier voter reports for this verifier. Each restarted voter
must now have a commitment covering its successor envelopes, checkpoint,
worker pods, PVC and binary. Keep an independent digest of the complete
report for replay with `--report-sha256`.

The full scratch, storage, authorization and proof policy suite together
with managed lifecycle tests passed 467 tests and 886 subtests at
`f480413a0f`. This overlaps the focused authorization run above. The
local CLI and embedded library used by the integration cases were
`6d7a4a1181e9` and `09083e75f644`, respectively.

The first six-volume attempt returned HTTP 202 with
`committed_repair_required` at table creation. The drill stopped without
retrying the mutation. The updated collector waits for each live data
store to advance its report generation before issuing the single create.
A fresh three-shard QuePaxa kind run with the same Linux CLI rotated
three data and three catalog voters, cold-opened the data voters in
isolation, replaced all six volumes and verified 48 envelopes and 27
writes, including three after restore. Independent replay passed with
report SHA-256
`fc4a8bb63031c60090ecd32ed4df4d0d08ef17c37fb831d63ab298dc76b49e42`.
Changing each envelope digest and store ID separately caused all 96
replays to fail. This covers the local fixture only. Hosted recovery and
the engine's behavior during early table creation still need qualification.

## December 26 retirement, authorization and backup memory checks

- At `41c9c51629`, 54 volume cases passed. A capture is synced and
  checked by streaming decryption into a local digest. Only the restore
  step needs an encrypted rewindable spool. Both paths validate the tag,
  archive identity and ciphertext receipt. Injected sync failure on the
  last capture preserved all six original volumes. A local 128 MiB
  capture reduced peak Python allocations from 3,161,474 to 2,103,707
  bytes under tracemalloc. The previous live kind drill predates this
  optimization.
- At `4d8abf25cb`, 597 stopped-index tests passed. Detached runs need
  the manifest for their lane and generation even if a sibling copy
  has one. The six new missing-manifest cases failed before the fix.
- At `34e18113c6`, 325 offline Google recovery and 106 fleet checks
  passed. A partial listing or truncated metadata cannot establish that
  all retained versions have been accounted for. Hosted IAM and KMS
  behavior remain unverified.
- At `a3245f6a8d`, the ranked retrieval regrant cases passed for encrypted
  Raft and QuePaxa with CLI `6d7a4a1181e9`. A role assigned after token
  issuance restricted a foreign source while an answer was in flight.
  JSON and SSE withheld the answer even after immediate regrant. Further
  denied requests made no model calls. The public row stayed readable.

### Backup stream measurements on macOS arm64

At `f193db4b5f`, the [focused targets](../../zig/BACKUPS.md#backup-stream-benchmark)
ran on spiderbeetle with Zig 0.17.0, `-Dstrip=true -Dmetal=false -Dcuda=false -j1`.
Debug passed 13 tests with no skips or leaks. The 1,074,004,039-byte
ReleaseFast workload previously failed to open the sparse reader within
768 KiB. Reusing the cleared 256 KiB scan frame reduced the final fixed
allocator offset to 528,472 bytes for 4,098 groups. Both encrypted trials
checked every byte sequentially and then in reverse group order across
the first AES key change. A separate 320 KiB regression checks that the
cache starts cleared and is erased again on authentication failure.

| File mode | Physical bytes | Write with sync | Sequential read and compare |
| --- | ---: | ---: | ---: |
| Plaintext | 1,074,004,039 | 369–479 ms | 76–90 ms |
| AES-256-GCM | 1,074,086,312 | 493–534 ms | 448–452 ms |

The encrypted index scan took 1.115 seconds in both trials. Reverse
reads and comparisons took 761–765 ms. A separate invocation of test
binary `4c23338ab511a4c5cae7d375ea4219f910dbf73bbd101c2482244173f66e7580`
passed with maximum resident set size 3,588,096 bytes from macOS
`/usr/bin/time -l`. This is a warm file codec comparison with a synthetic
repeated payload. Clustered restore, index rebuild and SDK process
memory require separate measurements.

At `afccea5e1f`, the two ranked revocation and regrant cases also
passed on disposable encrypted APFS in 29.42 seconds with CLI
`6d7a4a1181e9`. The stripped Debug baseline build on spiderbeetle
passed all 52 build steps for `antfly-managed-raft-proof-test` and
`antfly-metadata-proof-policy-test`. The Raft target ran 30 local-source
and 19 owner tests. The metadata target ran 56 tests. No tests skipped
or leaked. A full released catalog replay remains outstanding.

At `997d099cdb`, the offline AWS suite passed 26 tests and 230 subtests
with the same local CLI. Fourteen partial-listing cases failed before
the change. KMS alias pagination, multipart starting markers, incomplete
EC2 and Backup listings and invalid CloudTrail response metadata now
prevent acceptance. No AWS resources or Colony configuration changed.

### One-frame rotation and restart admission

At `b2ef41a87b` on spiderbeetle, Zig 0.17.0 passed 15 focused stream
tests in Debug and ReleaseFast with `-Dstrip=true -Dmetal=false -Dcuda=false -j1`.
Two new cases previously ran out of memory. Rekey now handles a mixture
of short and full frames with 320 KiB of codec allocation, and a 1 MiB
private manifest with that budget plus its own size. The tests reject a
damaged final tag, trailing bytes, short limits and failed writes.

The stripped ReleaseFast [file benchmark](../../zig/BACKUPS.md#backup-stream-benchmark)
rotated 1,074,004,039 logical bytes, preserving all content through the
first key epoch. The rewrap took 515 ms and the rekey took 894 ms with
file sync. Recovery checks took 1.116 and 1.120 seconds respectively.
Both trials rejected the old keyring and a wrong key under the successor
ID. They verified the entire plaintext digest with the successor.
A repeat with test binary
`4dc8c8b3c5508d989a9af02bd624fe3ab1e7c109eaa217eb2156e389e2e4dff5`
passed with peak RSS of 3,653,632 bytes. This measures local codec
rotation and excludes replicated rollout, remote providers and SDK
restore.

At `dc85be8967`, 283 managed lifecycle tests and three retained-fleet
cases passed. Replay checks physical generation presence again after
active dependency verification. A changed inventory leaves cancellation
pending. At `f8e66a3f7e`, 1,778 rolling, retained-copy and QuePaxa
inventory tests passed with CLI `6d7a4a1181e9` and library `09083e75f644`.
The pre-stop gate checks the required roles for each selected snapshot
before touching mounted files. It rejects duplicated roles, mismatched
packages or generations, zero digest placeholders and empty package
digests. Optional role removal is detectable against the original
approved plan. A replacement plan alone cannot prove prior presence.

### Native restore interruptions, semantic admission and SQL binary codecs

After merging main through `18c8f10f4b`, native restore tests at
`edbb745b6e` and `2b3f0cf970` covered a process exit between directory
syncs, a partial first write followed by ENOSPC, and a short return
from the writer. Metadata and blob retries reuse the persisted prefix.
The retained-backup suite passed 820 tests with prebuilt artifacts.

At `9390a3d77e`, authenticated public semantic queries check the selected
index's source grants before invoking the query embedder. The full query
still checks grants after embedding. Before this change, a denied retry
could send caller-supplied query text to the embedder. The Raft probe
observed a 403 and no downstream reranking. All 31 artifact HTTP tests
and 65 authorization architecture checks passed. The new bearer and
password retry scenario still needs a rebuilt CLI on Raft and QuePaxa.

At `9f58e3c7fb`, 59 pgcrypto and 20 managed relation tests passed.
The SQL and HTTP tests used Zig Debug on spiderbeetle with
`-Dstrip=true -Dcpu=baseline -Dmetal=false -Dcuda=false -j1`.
PostgreSQL 18.7 supplied reference cases for hex, base64 and escape,
including wrapping, padding, malformed input and strict NULL behavior.
Running those reference comparisons against Antfly over pgwire and
checking the protected join on a rebuilt cluster remain pending.

### Detached publication checks and checkpoint reconciliation

At `9119659ec1`, [native recovery](../reference/backup-preflight.md)
can verify a locked publication from an independently recorded staging
receipt digest after the donor repository and signature sets go offline.
The tests remove the donor, change a reference during the second signature
check and exercise separate historical keyrings for shared ciphertext.
Both data and metadata coordinator cases in `test_hosted_backup_signers.py`
passed on local macOS loopback clusters with CLI `6d7a4a1181e9` and
OpenSSL 3.5.9. These cases replayed the receipt through the CLI with
the donor available. The disconnected cases used filesystem fixtures.
At `58d037c6e6`, restore admission also validates backup names and
publication revisions for every sibling in the selected batch.

At `90ad33ead0`, primary and index checkpoint audits require an
independent encrypted manifest digest and ordered run IDs. The combined
retained backup, retirement evidence, local recovery and key dependency
suites passed 3,124 tests with the same prebuilt CLI. The two skipped
managed fleet cases passed separately with library `09083e75f644`.
At `45e4591de5`, both native checkpoint verifiers report the digest
they compute during authentication. The filtered LSM and managed DB
restore targets passed all 54 build steps on spiderbeetle in stripped
Debug with one job and baseline CPU. The prebuilt CLI predates this
report field. Its Python auditor hashes the pinned manifest separately.

At `c9694fd747`, all 277 offline GCS retirement, backup recovery and
native copy tests passed. The evidence checks reject unsupported
customer-supplied encryption metadata and explicitly null KMS fields.
These fixtures do not establish hosted IAM access or successful cloud
recovery.

### Disconnected donor and query-builder release checks

At `67501e5dd7`, both local signed-backup coordinator drills passed
again with the retained donor directory renamed out of reach during
receipt replay. This removed access to the original attestations, seals,
manifests, refs and blobs. The data case took 85 seconds and the metadata
case took 226 seconds, using the same prebuilt CLI and OpenSSL as above.
The restore and provider comparisons consumed the reverified receipt.

At `6a918cfe12` and `98251927da`, 32 artifact HTTP tests passed in
stripped Debug on spiderbeetle with one job and baseline CPU. All 66
query authorization architecture checks passed. Query-builder validation
and preflight check producer access before embedding and before releasing
estimates or diagnostics. The distributed join request test covers a
denied projection and an authorized historical audience followed by
revocation. These focused checks do not qualify running distributed
workers or a cluster upgrade. The rebuilt CLI is still needed for the
end-to-end revocation and transport scenarios.

At `8a260096e3`, 34 stripped Debug artifact HTTP tests passed on
spiderbeetle with one job and baseline CPU. All 67 query authorization
architecture checks passed. The coordinator checks the right projection
before shuffle job lookup. Scoped finalizer, partition, row and unmatched
requests carry the approved audience and index incarnations. A scoped
clause omits the old required table field so an older parser rejects it.
The tests cover job identity, worker round trips, actual group-local
query scope and denial before dispatch. Mixed-version clusters and
post-seed withdrawal still require end-to-end testing.

Managed lifecycle and fleet checks passed 296 cases with the prebuilt
binaries. Inspection pins file identities through SDK close and checks
retained file generations. Active files still require an exclusive
maintenance fence because the SDK can checkpoint them in place. The
reclaim path checks the predecessor again after reading the intent.

Offline AWS and retirement checks passed 2,113 tests and 255 subtests,
with 207 tests and 255 subtests rerun after simplifying the final
bindings. Regenerate earlier PR-only S3 reports. Audits and restore
receipts now require the KMS mode and Bucket Key flag independently for
the bucket default and each object version. No live AWS or GCP resources
were used for these checks.

### Filesystem workflow storage and recovery

At `f4bec992e4`, a configured API session directory key also protects
filesystem workflow stores, including explicitly selected paths and a
restore store attached after startup. Each role has its own authenticated
owner and independent data key. The seven stable role names are `join`,
`artifact_reprocess`, `document`, `research`, `retrieval`, `repair` and
`restore`. The document payload directory uses the document owner with a
separate artifact envelope scope. A missing envelope on an existing
artifact root stops startup. Runtime-injected stores and configured
external artifact services retain their own storage policy. Nodes that
select session-only persistence do not acquire additional job stores.

For an API owner using these filesystem paths, stop the writer and keep
it stopped through migration, verification and cutover. Use the original
session envelope owner, independent of the physical path. With absolute
paths and an authorized keyring, enroll each existing job directory and
verify its authenticated dependency. These commands use the example
role `join`.

```sh
antfly storage encrypt-workflow-store "$JOBS" "$SESSION_OWNER" join "$RING"
antfly storage verify-directory-key "$JOBS/directory.key" "$SESSION_OWNER" "$RING" --workflow join
antfly storage rewrap-directory-primary "$JOBS" "$SESSION_OWNER" "$RING" "$NEXT_RING" --workflow join
antfly storage verify-directory-key "$JOBS/directory.key" "$SESSION_OWNER" "$NEXT_RING" --workflow join
```

Document payload migration writes a new directory. Record the returned
namespace, tree digest, envelope digest and key dependency. Check those
values after reopening the new directory before selecting it for service.
Rewrap preserves the namespace. Data-key replacement writes a separate
generation with a new namespace.

```sh
antfly storage encrypt-workflow-artifacts "$PLAIN" "$SESSION_OWNER" "$DEST" "$RING"
antfly storage verify-workflow-artifacts "$DEST" "$SESSION_OWNER" "$RING"
antfly storage rewrap-workflow-artifacts "$DEST" "$SESSION_OWNER" "$NAMESPACE" "$RING" "$NEXT_RING"
antfly storage rekey-workflow-artifacts "$DEST" "$SESSION_OWNER" "$NAMESPACE" "$NEXT_RING" "$FRESH" "$NEXT_RING"
```

Inventory retained roots as `workflow_artifacts` with `owner` set to the
session owner, plus `ref`, `path`, `namespace`, `sha256` and
`envelope_sha256`. Supply `--workflow-keyring` to
`scripts/verify_retained_backup_keys.py` or select a recovery profile per
generation. Keep historical keys until all retained generations and
independent restore receipts reconcile.

Stripped Debug checks on spiderbeetle passed 37 artifact HTTP tests and
40 completion tests. The workflow tests exercised role separation,
keyless reopen rejection, missing artifact envelope rejection, an on-disk
plaintext scan, repeated enrollment of an existing plaintext DocStore,
and recovery after rewrap and data-key replacement. The plaintext
DocStore was generated by the test build. A pinned release upgrade
remains a separate qualification.

The `antfly-storage-contract-bin` step built a stripped offline command
fixture with a 2 GiB compiler peak. Four process tests passed against it,
including workflow recovery from independent copies, filesystem object
migration, pgwire spool provisioning and spool rekey. The fixture invokes
the production local storage command handler. It does not exercise the
packaged runtime bridge. The broader offline Python recovery run passed
3,055 tests. Storage, scratch and query authorization policy checks
passed 117 tests.

### Standalone workflow directories

Standalone native storage can mount its workflow directories with
`ANTFLY_STANDALONE_WORKFLOW_KEYRING`. Encrypted Lite uses its file
keyring for filesystem workflows unless this setting selects a separate
one. This covers transaction sessions, restore, research, repair and
incoming graph routes where the respective store lives outside Lite.
The built-in document artifact directory inherits the same provider.
External connections have their own configuration. This setting alone
does not encrypt the standalone table and metadata files.

For a stopped, released standalone writer, preserve a recoverable copy
of the replica root including its identity. Enroll the native directories
as a group with the following command.

```sh
antfly storage encrypt-standalone-workflows "$REPLICA_ROOT" "$RING"
```

The default requires all five directories. Use `--lite` for compiled
Lite nodes whose sessions and repair store live inside Lite. The command
checks the directory roster before enrollment and reports the session
owner and each directory's verified envelope. Each directory publishes
independently. If the process is interrupted, keep the service stopped
and rerun with the same keyring. Use the reported session owner to
migrate the separate document artifact directory as described above.
The default standalone path is `document-artifacts` under the data
directory. Retain the original until the migrated generation has been
independently verified and selected. Local pgwire slots can share this
root. Their logical spool identity survives copying while the new
artifact namespace identifies the new payload key.

The [maintenance job ownership checks](../../zig/ENCRYPTION.md#who-can-read-maintenance-jobs)
also apply after an encrypted enrollment. A v0.3.12 repair job has no
owner table ID. The current server preserves the directory and its ID
counter but returns HTTP 404 for an unbound job. Confirm the original
table and outstanding work before issuing a new job against that table.

For per-directory rewrap use the session owner directly for
`api-transaction-sessions`. For the four other directories pass that
owner and one of `--workflow restore`, `--workflow research`,
`--workflow repair` or `--workflow incoming_graph`. Reconcile the whole
inventory and verify the external artifacts before switching the live
keyring. A partial rewrap needs access to both sets of keys.

A digest-pinned v0.3.10 standalone writer created a repair job and
served it after a cold restart on macOS. The stripped storage fixture
rejected a missing directory before enrollment, enrolled all five
directories, repeated the operation, rejected a mismatched owner role
and verified unchanged store IDs after rewrap to a replacement key.
Six process tests passed including migration of the released document
directory and retained-copy reconciliation with and without a shared
local spool. The latter also rejected a spool identity from the prior
data key. The 37 focused Zig tests and 118 policy checks passed.
The `serve` case in `test_released_workflow_directory_enrollment`
requires a newly packaged server. The offline fixture cannot qualify
live standalone startup, Lite startup or HA promotion.

### Standalone workflow rotation

Stop the replica and run
`antfly storage rewrap-standalone-workflows <replica-root> <current-keyring> <replacement-keyring> --dry-run`.
Use `--lite` on both invocations when sessions and repairs live in the
Lite database. The plan reports the existing per-store evidence and
the target wrapping key ID. Run again without `--dry-run` to publish.
The replica lease covers the roster check, authenticated read-only
preflight, individual envelope publications and recovery checks. Each
directory publishes independently. After an interruption keep both
keyrings and repeat the same command before starting the server.
A successful response includes each reopened store's identity and new
envelope digest. This operation leaves data keys unchanged. Rotate
document artifacts, Lite files and retained copies separately before
considering retirement of any old key.

The stripped offline storage fixture passed six process cases including
the released v0.3.10 upgrade. The workflow case checked missing identity,
missing and misplaced envelopes, a partial rotation, unchanged replay,
and replacement key material under an unchanged key ID. These checks
cover stopped stores. Live restart still requires the packaged server.

### Retiring a standalone workflow wrapping key

A successful enrollment or rewrap now returns `retention_inventory`.
Save that JSON object as the inventory for the stopped native workflow
directories. Compare its absolute root, mode, session owner and roster
with the independently approved replica before pinning its SHA-256.
The inventory lists the per-role envelopes, authenticated WAL protection
markers, current indexes and any checkpoint or replay indexes. A dry run
does not publish a retirement inventory.

Run `scripts/verify_retained_backup_keys.py` on this inventory with
`--require-key-descriptors`, `--directory-keyring`, the candidate
`--retiring-key` and one `--directory-envelope-root` per native role
directory. For fleet replay pin the same roots and inventory digest in
a local scope with `key_dependency_version` set to 1. A missing role,
wrong session-derived owner, missing WAL control or stale digest fails
verification. Recapture evidence after a restart that changes the WAL.
Include document volumes, Lite files, table stores and retained media
in their own scopes. A clear workflow audit alone cannot authorize
fleet retirement.

The stopped v0.3.10 upgrade fixture checked the five mounted roles
through both audit commands. The predecessor was clear within that
scope. The successor was required by every envelope and WAL control.
The test rejected a missing current WAL control and failed preflight
on a corrupt replay index before changing the first envelope.

Before rotation and again before reporting completion, the CLI checks
for pending workflow generation exchanges. A staged sibling or publication
marker requires reconciliation with the existing storage lifecycle before
retrying. Rotation leaves those files untouched. The local audit also
checks the replica identity checkpoint against the pinned owner, binds
each native workflow directory to the mounted roster and rechecks those
filesystem generations after verification. This includes optional native
session and repair directories on Lite mounts when present. The stopped
upgrade case rejected staged siblings, pending publication and a corrupt
identity checkpoint. Live restart qualification remains outstanding.

### Local accounts and policies

Use `ANTFLY_AUTH_DIRECTORY_KEYRING` to select an independent provider for
the user database. Without this setting, the opener uses the standalone
workflow keyring, then the Lite file keyring when provided by the server,
then the Raft or QuePaxa metadata and primary keyrings in that order.
Choose an explicit auth keyring when multiple providers are mounted.
A protected auth database stores its own incarnation and envelope.
The direct servers, compiled storage owner and portable seed installer
use the same policy. A fresh protected directory must be empty.

For a released plaintext installation stop the server and run
`antfly storage encrypt-auth-store <source> <new-directory> <keyring>`.
The new destination must be outside the source. The command verifies
the user and policy namespaces against the pinned original before
publishing. Use `antfly storage verify-auth-store <directory> <keyring>`
to cold-read both namespaces and obtain the owner, record counts and
envelope receipt. Rewrap the stopped directory with
`rewrap-directory-primary` using this owner and verify again.
Preserve the old directory for rollback on a protected volume. Switch
the new directory into the configured auth location while stopped.
Personal connector files such as `auth/chatgpt` stay with the source.
Preserve these separately during cutover. The original plaintext copy
still needs disposition under the deployment's retention policy.

The v0.3.10 offline upgrade exercised a real account, policy, row filter
and API key, including rewrap and wrong-key rejection. The stripped
`antfly-auth-directory-test` installed a portable seed, rejected a
second installation over populated state and read both namespaces
after cold reopen. The packaged server restart case is pending.

### Standby credential capture and retirement

A protected auth directory now passes its environment keyring policy
to the standby seed writer. Set `ANTFLY_AUTH_SEED_KEYRING` to use a
separate recovery keyring. Supply `ANTFLY_AUTH_DIRECTORY_KEYRING`
or a shared directory fallback to both HA roles and the installer.
A Lite-only CLI keyring cannot be inferred by a separate installer.
Protected seeds require a protected destination. Without either policy,
released plaintext captures still use `auth/auth-seed.json`.

The capture writes `auth/auth-seed.afe` directly through the authenticated
backup stream with scope `antfly/standby/auth-seed/v1` and member equal
to the lowercase SHA-256 of the UTF-8 generation. The topology pins the
encrypted length and digest. Both validation and installation check the
exact bytes and the embedded generation. Directory rewrap leaves existing
seed copies dependent on their original wrapping keys.

For each immutable seed add an `auth_seed` copy with `ref`, `path`,
`generation` and `sha256` from the trusted topology to the retained
inventory. Run `scripts/verify_retained_backup_keys.py` with
`--auth-seed-keyring` or a per-copy recovery profile. The underlying
`antfly storage verify-auth-seed <file> <generation> <keyring>`
authenticates the stream through EOF and emits its key dependency.
This evidence covers an individual credential artifact. Full restore
still requires installation, reopen and permission checks.

The offline storage fixture exercised the production writer, CLI and
Python retirement verifier with distinct directory and seed providers.
Focused tests covered rejection of changed ciphertext, missing descriptors,
wrong generations and cross-voter dependencies. Live ranked and vector
promotion checks with encrypted captures await a rebuilt server.

### Account store retirement

Both `encrypt-auth-store` and `verify-auth-store` emit a version 1
`retention_inventory`. They share the workflow directory collector for
the envelope, WAL protection marker, current WAL index and any checkpoint
and replay controls. Pass the inventory to the retained-key verifier
with `--require-key-descriptors`, `--directory-envelope-root <auth-root>`
and `--directory-keyring <ring>`. Include the pinned inventory in the
fleet plan. Recollect after moving the store or changing its envelope.

The local verifier pins the incarnation, directory, parent and provider
through the audit. Unfinished generation exchanges block retirement.
Mounted snapshot verification reconstructs the expected identity checkpoint
from the owner and checks its digest. The stopped v0.3.10 upgrade test
verified the replacement, rejected the old key, reconciled both key targets
locally and in a fleet plan, and rejected a modified identity, staged
sibling and omitted current WAL control. The workflow upgrade passed the
same checks using the shared collector. Retained standby seeds are
separate inventory entries.

### Standby capture inventory

Run the following from the repository root against a quiescent native
capture tree. Keep the inventory and report outside the scanned root.
The keyring path is for an authorized recovery provider.

```sh
(cd scripts && python3 -m recovery.standby_inventory "$CAPTURE_ROOT") > seeds.json
python3 scripts/verify_retained_backup_keys.py seeds.json \
  --antfly "$ANTFLY_BIN" --auth-seed-keyring "$SEED_KEYRING" \
  --require-key-descriptors --retiring-key "$PREVIOUS_KEY_ID" > seed-audit.json
```

Use an absolute capture root containing `generations/<generation>/content`.
Discovery reads each bounded topology and records the encrypted stream's
path, length, digest and generation alongside the topology digest.
Review and pin the inventory separately. Discovery alone does not
authenticate any stream. The verifier repeats discovery, pins the directories
and files through the audit, and verifies each stream through EOF. A retained
sibling missing from the inventory, an in-progress capture or an unexpected
plaintext credential file prevents clearance. Generations explicitly
without auth contribute no key when their auth directory is absent.

Include the inventory digest in the fleet plan. Mounted recovery checks
cover both the topology and encrypted credential file. A detached encrypted
copy outside the capture layout can be audited individually by generation
and digest. Such a copy cannot establish completeness for a capture root.
Operators still need to identify every retained volume and external copy.

### Account recovery validation before publication

Offline auth migration now passes each compared record to the same
identity validator used for portable standby installation. It validates
the complete account set before publishing. Cold verification repeats
the check before issuing a directory inventory. Legacy passwords without
instance IDs remain readable. An API key bound to a particular account
instance must match that instance. Reusing the username cannot satisfy
the binding. Empty, uninitialized stores may still be bootstrapped.

The verifier pins the directory envelope and keyring across the read.
Migration checks the projected keyring generation again before publishing.
A rejected source remains in its original location. Resolve any pending
account deletion using the original runtime before retrying migration.

Focused stripped tests rejected duplicate instances before publication
and on cold reopen, and rejected an API key attached to a recreated
account. The v0.3.10 offline upgrade, workflow enrollment and generated
standby credential inventory passed with the rebuilt storage fixture.

### Separate-client relay qualification

For a client rollout, run `python -m recovery.local_transport` with
`PYTHONPATH=scripts`, `--focus go-sdk-ingress`, `--binary <server>` and
`--client-binary <remote-cli>`. Supply the normal HAProxy, Go SDK probe,
OpenSSL and psql paths. The runner isolates the client selection, checks
both executable generations at completion and emits distinct SHA-256
digests under `local-loopback/go-sdk-ingress/separate-client`. The
package qualification still runs its own client and server together.

The stripped Debug remote CLI fixture built from `5d0b3e8a07` on macOS
arm64 (digest prefix `aae262df465d`) passed the three ingress profiles
and strict relay against the existing server `6d7a4a1181e9`. The earlier
missing HTTP ALPN observation did not recur. The relay collected HTTP and
Pgwire sessions under all 15 profiles. Both legs of successful sessions
selected TLS 1.3, SecP384r1MLKEM1024, TLS_AES_256_GCM_SHA384 and their
respective http/1.1 or postgresql protocol. Rejected upstream sessions
returned zero response bytes. The drill included the Go SDK, psql,
mutual authentication and issuer overlap, drain and retirement. These
are loopback observations with a previously built server. They leave
same-package and deployed transport qualification outstanding.

### Standby credential capture and restore memory

Capture borrows the two static namespace names and keeps each sorted
row's encoded key and value in one allocation. A fixed-size JSON writer
avoids copying credentials into discarded growth buffers. Allocation
failure tests compare empty, single and multiple rows with the canonical
serializer, including escaped generation strings and padded base64.

The encrypted reader checks the file digest before opening the stream.
It copies authenticated frames into the consumed prefix of the same
file buffer and wipes that prefix on failure or release. Installation
still requires an encrypted destination. A multi-frame test with 600,000
bytes of JSON padding verifies buffer reuse, successful installation,
terminal authentication failure and cleanup. This removes a second
full-size cleartext allocation. Restore still retains one complete file
and parsed records, and capture still sorts all rows in memory.

Stripped Debug on macOS arm64 passed 87 user manager, storage and
auth directory tests with no reported leaks. All 198 architecture
checks passed. Peak RSS remains unmeasured.

### Standby credential validation for key retirement

Regenerate standby receipts with `antfly storage verify-auth-seed`
before reconciling a retirement plan. The command checks the authenticated
length, embedded generation and credential rows as it reads the stream.
It uses the installer's ordering and identity checks for accounts, API key
owners and row filters. It retains the current row, previous key and
cross-record identity maps. It requires the authenticated terminator,
EOF and unchanged source and keyring before emitting evidence.

The local and fleet verifiers require `credentials_validated: true`.
Earlier receipts that only authenticated the stream must be reissued.
This changes the evidence requirement without changing encrypted bytes.
A verified receipt still leaves destination installation, cold reopen,
effective permissions and quorum checks to the recovery drill.

On macOS arm64 the stripped Debug user manager and auth directory tests
passed 88 cases. The offline storage CLI passed both v0.3.10 upgrade
cases and the standby inventory drill. Validly sealed credentials with
an incorrect inner generation or a deletion marker returned the expected
errors and no receipt. Native tests covered length discrepancies, terminal
damage and a reassigned API key. Seven Python recovery suites passed
3,368 tests with 22 skips.

Standby inventory now rescans registered capture roots for reserved seed
filenames and pins enclosing directories, including retained subtrees.
It rejects unlisted copies, symbolic links, multiply linked seed and
topology files, and pending deletion generations. Copies outside that
root or stored under arbitrary names still need explicit inventory.

The backup-stream and standby verifiers use one constructor for key
evidence. The stripped Debug stream suite passed 15 tests and all 199
architecture checks passed. Offline storage dispatch now includes
checkpoint archive, verification and restore for local qualification.

### Same-root historical enrollment recovery

The `checkpoint-verifier-archive` qualification now requires 13 cases.
The added case uses two distinct ML-DSA-87 verifier enrollments for the
same classical store root. Each archive must reconstruct its pinned
checkpoint byte for byte. Substituting the other archive or surviving
rows from the other enrollment must fail without publishing a file.

The existing macOS arm64 server (SHA-256 prefix `6d7a4a1181e9`) passed
all 13 cases, including released enrollment, missing signer and restart
and crash checks. The stripped Debug storage fixture built with the
offline dispatch in `7d0cc96e31` (prefix `4d0d621c5831`) passed all seven
archive cases and the three offline credential and workflow checks.
The archive test exercises public verifier binding. It does not prove
signature validity for other durable proof families. The transport
report suites passed 732 cases including missing-evidence rejection.

### Admission of checkpoint proof policy rows

Before this change the offline verifier accepted an activation marker in
an AFMCHK01 checkpoint, while standby installation rejected it. Archive,
preview and restore now require the header flags to match the observed
native activation, group proof floors and managed checkpoint records.
A native activation must match the enrolled verifier fingerprint of
the same root. The group floors use the installer's marker checks.
Public archives cannot supply missing activation rows. Historical
checkpoints without activation retain their original recovery path.

On macOS arm64 the stripped Debug offline CLI (SHA-256 prefix
`fb18d2c97abb`) passed all eight archive cases, including 29 invalid
policy combinations on creation, read-only preview and restore. It
also passed 55 standby retirement cases. The transport report suites
passed 733 tests. The historical focus now requires 14 cases. Its
full rerun awaits a rebuilt server. Full installation still checks
topology activation, managed rollout contents and application state.

The seven recovery suites with the existing CLI `6d7a4a1181e9` and
embedded library `09083e75f644` passed 3,398 cases with no skips.
This run used local files and simulated cloud inventory.

### Standby verifier consistency and managed ranking

At `b131a03202` the retirement verifier requires matching archive digests,
roles and enrollment counts across mirrors. The 81 standby and rotation
resume cases passed with the offline fixture built from `ee14c73573`
(SHA-256 prefix `8aa5021299b2`). That revision binds managed floors and
pending rollout rows to the checkpoint group and cluster. On macOS arm64,
stripped baseline Debug passed 51 focused Zig tests and 12 offline cases,
including all nine verifier archive cases. The locked CI subset passed
all ten cases locally. The transport report suites passed 734 tests.
The historical server focus now requires 15 cases.

At `070cbcb04b` the stripped baseline Debug managed SQL suite passed 23
tests on macOS arm64. The compilation case checks projection and hidden
sort dependencies independently across joined tables. All 199 architecture
tests passed. The clustered range case now exercises score access after
grant withdrawal. It was collected but still needs a rebuilt server, as
do the historical server cases. Hosted CI and live quorum activation
remain separate checks.

### Managed checkpoint approvals after voter replacement

At `b72c5f47fb` replacing an intent and publishing its floor clear
receipts under the exact metadata and data group prefix. Previously
a three-to-two voter transition left the departed voter's receipt in
storage, which could make the next checkpoint unrestorable. The regression
failed before the fix. On macOS arm64, stripped baseline Debug passed
all 52 tests in `antfly-managed-raft-proof-test`. A DocStore test synced
and reopened before and after cleanup, then counted zero receipts for
the target and three each for two neighboring groups. This covers the
transaction and persistence boundaries. Live quorum changes still need
cluster qualification.

### Rewrap, retained LEANN graphs and checkpoint protocol versions

- At `5e89e6a53f`, both managed lifecycle CLIs accept an operation of
  `rewrap`. Supply the table, scope (`file` or `field`), replacement
  `key_id`, `expected_file_id`, active `version` (null for the original
  unsuffixed file), `file_envelope_sha256` and `field_envelope_sha256`
  from the inspected source. Every member must use the same scope.
  File rewrap can be cancelled before publication. Its predecessor remains
  a separate dependency until recovery and retirement checks succeed.
  Using embedded library `09083e75f644`, 304 lifecycle tests and four
  additional publication cases passed, plus three retained inventory cases.
  Local two-store tests covered a lost reply and process death.
- At `7159ebc118` native LEANN capture checks the opened or published
  graph's file identity, length and modification time. Backup hard links
  are allowed. The macOS arm64 stripped baseline Debug LEANN suite passed
  all 42 tests. Clustered graph replacement remains open.
- At `d9666b850e` the offline verifier checks the private topology record
  against the highest required managed checkpoint or group proof version.
  The prior fixture accepted a managed floor with no activation. The new
  stripped baseline Debug fixture on macOS arm64 passed all 12 offline
  cases, including the two released directory upgrades. The managed Raft
  proof target passed 52 tests. These tests cover offline admission and
  preserve enrollment-only recovery. They do not measure live failover.

### Retrieval and durable research authorization

At `e582c6c71f`, foreground and background agents share the generation
authorization check across query execution, planning, key scans, incoming
edge probes, web configuration and remote web tools. A CI guard enumerates
the dispatch table. Authenticated research checkpoints and stored answers
bind the original credential and permission scope. A missing authenticated
scope denies reuse. Anonymous records remain available when auth is disabled.
Changing grants or using a different credential can therefore require a
new job, including for jobs created by older servers.

On macOS arm64 the stripped baseline Debug tests passed both retrieval
and job recovery cases and all nine MCP authorization cases. All 200
architecture checks passed. The REST regression reproduced the prior
server's same-owner credential issue on `6d7a4a1181e9` and awaits a
rebuilt server. This does not establish standby or deployed coverage.

### QuePaxa snapshot protection at restarts and handoff

At `712e27caa4` the native snapshot reader requires a policy. The writer
checks the source prefix against its witness before emitting bytes. The
stripped baseline Debug snapshot test passed on macOS arm64, including a
split prefix, a mislabeled source, rejection before staging and a cold
plaintext spool under protected policy. All 44 shard HTTP cases passed
again at `6fa8a0f5d5` with the final source checks on links and copies.
The linked
`quepaxa-mounted-table-test` still needs to run for the new voter restart
and retired cleanup assertions. Its 18 GiB build reservation exceeds the
16 GiB secondary host.

## December 26 consolidated checks

### Storage, SQL and durable proofs

* Native backup now checks that the hardlink captures the same LEANN file
  selected under the graph lock. The same-size replacement test passed.
  Stopped index reconciliation checks selected payload and authority digests
  through the end of the scan. All 275 inventory cases passed with the
  existing macOS arm64 CLI `6d7a4a1181e9` and library `09083e75f644`.
* The stripped Debug baseline managed SQL suite passed 27 cases through
  `43505e8b45`. They cover hidden aggregate dependencies, ordered-set
  fractions, filters and mixed protected and ordinary inputs. The 60
  pgcrypto scalar cases include byte-oriented substring boundaries.
* The 52 managed proof cases include a leader election during activation.
  A new leader term requires a fresh set of approvals even with the same
  client nonce. The prior offline reader accepted a PQ enrollment without
  activation. The rebuilt storage fixture `0006b9fe3025` passed 13 archive
  and retirement cases, including admission of historical classical
  enrollments. The local full-server archive selection now requires 17
  cases, including both orders of membership rows. All 202 architecture
  checks passed, including the expanded inventory of signing calls.

### Recovery and transport evidence

The 308 lifecycle cases with library `09083e75f644` exercise lost staging
receipts and native reservation checks. For a missing retired managed file,
reconciliation now reproduces the approved reclaim plan against a successor
that was active in that table's history. Regenerate development receipts
that omit `reclaim_successor_file_id`. The four offline handoff scenarios
used simulated provider evidence. All eight protected-archive integration
cases passed, including the v0.3.10 plaintext export, projected reads and
simulated GCS and S3 restore with cold SDK reads. Native staging passed
81 focused cases including cancellation after process interruption,
unchanged partial data and approval across bounded copy attempts. See the
[staging instructions](../reference/backup-preflight.md#stage-a-signed-native-restore).

The [transport verifier](../../scripts/recovery/transport.py) can bind a
service request across a terminating proxy. List every required operation's
`probe_id` in `required_service_probes`. Pin `client_request` on the first
TLS hop and `server_request` on the last, or both on a direct connection.
Match terminal authority, operation, principal and resource digests, and
require the same successful provider request ID on both observations.
Only those paired operations appear in `verified_requests`. Keep plan pins
and observed receipts in independently trusted storage. The 775 transport
and runner tests used local fixtures. No hosted provider was contacted.
GCP still needs an approved retained copy, isolated restore target and
real client, proxy, service and identity observations. AWS remains offline.

### Reopening protected LEANN graphs

The page reader at `0a0ff083ad` reuses the last authenticated page
when adjacent frames share that page. All 43 stripped Debug tests passed,
including a split-frame read of 16,623 bytes that previously read 49,519.
Reproduce the comparison from the repository root with Zig 0.17.0.
Set `WORK` to a private directory on an encrypted volume. Set `REPORTS`
to a fresh private directory outside that volume. The plain control
also writes the synthetic graph to disk.

```sh
set -eu
umask 077
(cd zig && zig build leann-storage-bench -Dcpu=baseline -Doptimize=ReleaseFast \
  -Dstrip=true -Dlocal-inference=false -Dmetal=false -Dcuda=false -j1)
TMPDIR="$WORK" python3 scripts/bench/leann_storage_encryption.py \
  --work-dir "$WORK" --rows 100000 --dims 128 --queries 512 --pairs 4 \
  > "$REPORTS/leann.json"
shasum -a 256 zig/zig-out/bin/leann-storage-bench "$REPORTS/leann.json"
```

Both storage roles run locally. Report the maximum process RSS in
`max_peak_rss_bytes` separately from the per-trial medians. The harness
compares rankings and vector reads within each role.

Each row is the median of four processes on an Apple M4 running macOS
27.0.1. Each built a graph of 100,000 synthetic 128-dimensional vectors,
synced and reopened the file, and ran 512 top-ten queries. The order of
plain and encrypted trials alternated. Query times cover the whole batch.

| Path | File | Build (s) | Sync (ms) | Reopen (ms) | Queries (ms) | Peak RSS (MiB) | Graph (bytes) |
| --- | --- | ---: | ---: | ---: | ---: | ---: | ---: |
| Local | Plain | 21.020 | 11.54 | 13.36 | 136.18 | 272.81 | 16,935,385 |
| Local | Encrypted | 21.000 | 16.20 | 19.67 | 135.80 | 264.91 | 17,001,609 |
| Replicated | Plain | 47.941 | 45.42 | 51.64 | 156.85 | 309.98 | 25,334,917 |
| Replicated | Encrypted | 47.966 | 53.32 | 61.23 | 158.55 | 310.44 | 25,433,957 |

Compared with `77db842dcb` (binary SHA-256 prefix `afeef388d148`),
the optimized binary `d21b7a6a6602` reduced median encrypted reopen
time from 26.45 to 19.67 ms locally and 78.20 to 61.23 ms for replicated
graphs. Plain times changed from 13.23 to 13.36 ms and 52.30 to 51.64 ms.
Within each path all 16 trials across both revisions agreed on the ranking
digest and vector reads (120,156 local and 120,131 replicated). Both used
a resident vector loader and warm filesystem caches. The replicated path
planned and applied committed records in one process. These measurements
exclude network traffic and consensus latency.

## December 26 packaged migration and rotation checks

The v0.3.10 writer used Raft. The QuePaxa destinations below were
archive interoperability experiments. They are excluded from upgrade
qualification. Qualify QuePaxa plaintext migration with a QuePaxa
source and verify its own applied prefix on recovery.

Stripped Debug on macOS arm64 with the pinned v0.3.10 plaintext writer
(SHA-256 prefix `158465942293`) exercised three-range document and
relational restores into encrypted Raft and QuePaxa directories. In the
document case the old release served a vector probe and had both dense
and sparse files together on at least one replica per range. The new
recipients had to publish both on every voter. The relational test
updated and deleted rows with a voter offline, read its local index
after rejoin, committed with a different majority and checked all
three copies after a cold restart. The two document cases and QuePaxa
relational case passed with `240a1928218c`. A Raft run received repeated
precommit aborts during the outage. After requiring a leader and
read-index results on both survivors, that case passed on `443c7f4d3a3c`.

The latter server also passed the Raft and QuePaxa vector backfill
cases. Each rotation included the three account stores omitted from
the previous expected inventory. The exact set of directory envelopes
matched, the successor keys opened the stores and the predecessor
keys failed. The [stopped catalog procedure](../reference/backup-preflight.md)
now covers account roots. The Python collectors and rotation tests
exercise simulated mounts and interrupted retries. The separate
mounted QuePaxa build passed 50 cases including fresh provisioning,
rejoin, and retained journal enrollment.

### SQL, authorization and proof policy

The storage owner regression with transactional namespace cursors passed,
as did 39 focused SQL cases covering aggregate routing, replay and spill.
The `443c7f4d3a3c` server passed the three standalone account, service
credential and research tests and the released auth-store upgrade.
The protected range test compared ordered aggregates and result types
with PostgreSQL 18 and repeated reads after failover. The earlier
`240a1928218c` server passed all 17 checkpoint verifier archive cases
and the four released directory upgrade cases. The 52 focused managed
proof tests at `9fe75c19e2` include a restarted follower with the same
leader term and nonce. Only a fresh pair of signatures can replace its
receipt. These checks do not establish live rollout completion.

### Offline provider evidence

The AWS checks include CloudTrail export replay for KMS and a packaged
Lite recovery with simulated S3. The 28 tests and 262 subtests ran
without an AWS deployment. The native GCS inventory reconciler now
compares ZIP size and member paths, lengths and digests across mirrors
with identical bytes. Conflicting mirrors block the retirement manifest.
These local checks do not establish hosted identity, retention or TLS
behavior.

## December 27 recovery and access checks

All packaged cases in this section ran on macOS arm64 with disposable
APFS storage. Both CLI builds used Zig 0.17.0 Debug, `-Dstrip=true`,
`-Dmetal=false`, `-Dcuda=false` and one build job. The hexadecimal
prefixes identify the SHA-256 of the executable. The test changes and
their commits are listed separately.

### Voter and key changes

- The `443c7f4d3a3c` CLI passed the four relational index merge cases
  covering Raft and QuePaxa with three and five voters. Both rolling
  catalog rotations at `c9edf7038f` also passed. Each checked three
  voters, six protected directory roots, and nine envelopes, including
  separate account keys, predecessor rejection and cold majority reads.
- The `851b5cb105d7` CLI passed the chained mixed-index Raft replacement.
  The QuePaxa lost-volume case reached the audit, then a serving voter
  advanced its application checkpoint during publication. At `7f84546667`
  the drill preserves the rejected output, resamples the full fleet from
  the last acknowledged checkpoint and writes to a fresh path. It never
  uses the rejected file to resume. The full mixed cold recovery passed
  in 420 seconds. QuePaxa chained replacement on this binary timed out
  reading the generated vector after handoff. A lost-volume pass alone
  does not establish chained replacement.

### Query and proof boundaries

- The three-group graph traversal and MATCH cases at `c717b80946` passed
  on both consensus engines. The `851b5cb105d7` CLI passed all five
  managed-grant tests, including shared and separate relational roles,
  and all three standby promotion cases for ranked graph results, context
  vectors and artifact sources. The tests at `0c40f4255d` exercised role
  changes during buffered and streaming generation on Raft, QuePaxa and
  encrypted volume storage. All three cases rejected in-flight answers
  after a membership change, even when access returned before delivery.
  An unaffected reader continued to see the same ranked hit.
- Fresh enrollment at `3d4502b82b` and `410d6de6e4` requires an ML-DSA-87
  verifier fingerprint. Status lookups still accept released identities.
  The OpenAPI contract tests, generated Zig checks and focused Go SDK
  tests passed. These checks use the repository clients.

### Retirement and external inventories

With the `851b5cb105d7` CLI and local embedded library, the verifier,
managed lifecycle and rolling recovery suites passed 2,899 tests at
`7f84546667`. They include policy changes between inventory reads,
interrupted rewrap and recovery after a lost publication reply.
At `0a4ed1924c` the provider and retirement suites passed 3,213 tests
and 278 subtests. The two runs overlap. They cover GCS bucket recreation,
object generation and deletion chronology, native mirrors, S3 versions
and conflicting KMS targets using local fixtures. They provide no
evidence about hosted credentials, deployed TLS sessions or production
retention policies.

### Protected graph generations and replay

In the macOS arm64 stripped Debug tests at `7407b18adc`, all 103 server
database and 53 LEANN storage cases passed. The graph accepts committed
source bindings during shadow installation. The installed graph cannot
issue a projection certificate until the replicated record covers those
bindings. The tests exercise restart, rejection after an unjournaled
source change, and a second vector committed after activation. A proof of
historical graph coverage alone grants no provenance to a source vector
that predates activation.

At `c47fdb6adc` three focused tests verified a single graph publication
per completed replay window, pinning of native files, and writer identity
on both sides of a mode change. The native and Python scanners require
`leann.store` to authenticate as writer 0 and `leann.replica` as writer 1.
A rename cannot change this identity. The inventory and retained-key suites
passed 1,084 tests with the `584bcbec7840` CLI and local embedded library.
That CLI predates the native scanner change. The Zig tests used the new
scanner directly.

### Rolling recovery and transport

At `cbaa81359f`, 4,149 packaged and offline tests passed across retirement,
managed lifecycle, rolling recovery, frozen inventory and retained backups.
They used the `584bcbec7840` CLI. A restart now requires two fresh roster
observations around the mounted-file and approval checks. Controller and
disk positions advance independently but must agree at each common
QuePaxa prefix. A split's temporary index tree remains a dependency of
its table directory key even if the split was interrupted.

The local and offline transport suites and simulated AWS checks passed
842 tests and 278 subtests at `b1f22846c4`, using the `851b5cb105d7` CLI.
The transport verifier rejects different ML-DSA parameter sets claimed
for one pinned public key, including across client, server and active
issuer roles. The 16 direct replica protection cases at `51a2241741`
exercise the shared admission rules for Raft and QuePaxa metadata.
The 108 runtime boundary tests at `528986b8c4` include the local shuffle
worker routing signal. The latter two runs used Zig 0.17.0 Debug with
`-fstrip`. They did not exercise a deployed transport or a live cluster.

### Protected repair, retained generations and activation

These runs used Zig 0.17.0 Debug, stripped, one job per Mac, with Metal
and CUDA disabled. The second arm64 host also used `-Dcpu=baseline`.
Counts for different filters overlap.

- At `22f7fb13aa` an empty, clean text or LEANN checkpoint waits for
  the first replay. A document predating the journal still requires a
  verified rebuild. At `74c32dcbbc`, a receiver can finish ordered
  completions independently for each document and producer pass. A
  receipt grants no authority for a different digest. The tests also
  read an older shared receipt and check atomic removal after discharge.
- At `57254de187` the index owner must supply an enrolled, named scope
  before opening text, sparse, HBC or LEANN storage. The primary change
  journal has a fixed name. The filtered linked storage run passed 243
  local and six server cases, including cancellation, restart, historical
  replay and both graph writer roles.
- At `474ff86789` a native restore retry checks the exact generation,
  source sequence, index config and posting authority. The v1 pointer
  written during construction cannot certify a v2 generation. The
  focused run passed 21 cases including interrupted publication in both
  directions, encrypted reopen and a released LEANN wrapper.
- At `311aa61fe7` an idle encrypted shadow streams its candidate graph
  to a private atomic writer before blocking the live index. Publication
  rechecks the source, replay sequence, prior graph and intended seal.
  A later replay discards the candidate and publishes the updated graph.
  The LEANN run passed 96 local and seven linked cases. The server
  integration run passed 104 cases, including historical encrypted
  full-text and both LEANN roles. These assertions establish which
  publication path ran. They do not measure its latency.

### Live reads and replacement drills

The `584bcbec7840` CLI and the active-generation checks at `6ff5840a9e`
passed the Raft mixed chained replacement and the QuePaxa mixed cold
lost-volume case. The graph check authenticates the pointer, the selected
generation and its writer role. The QuePaxa chained case failed during
coverage polling. With `0c75117eea23` it reached the generated index read
after replacement and timed out. Both builds predate the independent
completion receipts.

The tests at `5f63aee01e` passed two encrypted distributed shuffle cases
on `0c75117eea23`. They changed the right-side grants twice and checked
exact matches and an unaffected reader over 80 orders. Three grouped
search cases on `584bcbec7840` exercised revocation during reranking on
Raft and both QuePaxa fixtures. A new request after regrant had to
return the expected passage.

### Proof policy and lifecycle checks

At `e26899c89c` all 62 managed proof tests passed. The replacement
fixture uses signed three-voter cohorts with one new member and three
cold reopens. It requires fresh votes from surviving members, rejects
the departed verifier, and checks the durable floor and receipt cleanup.
This is a store-level simulation. Managed cohorts have no public live
roster-change command. Replacing a failed disk for the same voter does
not establish a change of signing membership.

At `dd2f50c97f` the native activation and metadata scope tests passed
five and 82 cases respectively, including the exact hybrid predecessor
after a lost reply, a pending restart cursor, and the distinction between
historical restore replay and fresh submission. Native provision files
first appeared in `d27f72234f` and are absent from the v0.3.10, v0.3.11
and v0.3.12 release trees.

The `584bcbec7840` CLI and local embedded library passed 319 lifecycle
tests at `d9d243732f` and 2,632 provider and retirement tests at
`4f11b23b42`. A migration confirms catalog visibility after checking
the active generation, and completed operations reject cancellation.
GCS, S3 and kind apply shared checks to archive and Lite key claims.
At `38e246dc11` stopped restore siblings retain their WAL and index
dependencies even while live peers advance. The corresponding inventory,
recovery and architecture run on `0c75117eea23` with the local library
passed 2,308 tests and 924 subtests. Cloud provider results in this
section use offline fixtures.

### December 27 replacement and authorization reruns

The stripped Debug arm64 CLI with SHA-256 prefix `98a17de3b49a` passed
both `remote-document-grants` cases at `a61cdcfeb1`. The local runner
checked six observations on each backend. Revocable scan pages stay
buffered until the serving task confirms the admission, including empty
pages and credential-only requests. Protected pages are bounded at
16 MiB. Three additional cases at `f88555e612` passed across encrypted
Raft, encrypted QuePaxa and standby promotion. They withdrew a credential
during embedding, withheld the pending query from the reranker and
checked a fresh authorized request.

At `49e22bae9f`, snapshot repair opens LEANN in the receiving replica's
mode and verifies local vector bindings independently of committed graph
records. Seven native snapshot tests and 36 origin tests passed. The
interruption fixture starts recovery with 300 graph entries and no local
bindings. The same packaged CLI passed mixed chained replacement on
Raft and QuePaxa and cold lost-volume recovery on QuePaxa. All three ran
on spiderbeetle with vector seed 683 in 978 seconds total. The
earlier `c675c3631453` run passed cold loss but could not serve the
generated index after chained replacement.

The proof fixtures at `ba24eec707` distinguish a stripped countersignature
from a newly signed classical receipt after activation. Both are rejected.
The focused Debug run with diagnostic tracing passed 30 prerequisite and
14 policy and recovery tests. Snapshot admission checks the separate
source and completion records, including the QuePaxa decoder floor and
the historical classical row. Completion may advance to the stronger
policy across an activation.

### Recovery, rotation and connection evidence

The offline runs at `cdc85c8f82` and `8e9d9244b8` passed 5,906 tests
with 284 subtests and 1,721 tests with 284 subtests respectively. These
suites overlap. They check directory index enrollment, required WAL
cipher, and Lite count and dependency completeness before accepting
recovery evidence. The 914 lifecycle and rolling tests at `f7a1799775`
passed using the local embedded library. A rotation cursor binds the
reserved successor as well as the row count. An absent pending file
blocks copying while cancellation can release the original verified
fence. Row-only intermediate PR rotation cursors are unsupported.

On `c675c3631453`, the Raft rollback retention case and both session
expiry cases passed. The fresh QuePaxa reconnect case failed during
startup with quorum loss. At `1f4491b98b`, two protocol tests and 40
budget, contention and terminal receipt cases passed. The reconnect
harness only retries definite pre-SQL refusals. When a terminal reply
is lost it checks the original decision without resubmitting the command.
Live deployment and provider identity checks are separate from these runs.

The same `98a17de3b49a` binary passed all six consensus peer TLS cases
and all four encrypted peer recovery cases on loopback. At `eb0b908b68`
the latter took 573 seconds. The data-only and full-cluster Raft cases
each verified 51 rotated directory roots. The cold and rolling QuePaxa
cases each verified 27. The previous fixture restarted Raft metadata
twice and undercounted the catalog roots. Each metadata voter contributes
its WAL, projection and account store. Each data voter contributes two
shared directories and four per shard. The tests require a cold read after
the key change.

At `f51a0f2669` the four offline suites for managed lifecycle, consensus
rotation, rolling recovery and stopped rewrap passed 1,036 tests. A
16-test overlapping rerun covered interrupted cleanup and lost replies.
For an offline plaintext import, use `managed_lifecycle.py` with the
original directory, options and operator secret file. Run
`pending-migrations` to identify the unverified copy. Use the same plan
and external checkpoint for `advance --cancel --copy-file-id ID`, first
with `--dry-run`, then with `--expect-progress FILE` pointing to that
preview. The fleet command takes the same cancellation flags. Check
`verify --phase cancelled` before discarding the checkpoint. The copy
can be absent on retry after cleanup. A verified file, published table,
changed reservation or missing original checkpoint blocks cancellation.
The source can stay unmounted.

Between members, a resumed `managed_fleet.py` migration can stop with
`--cancel` and no copy ID. Preview with `--dry-run`, retain the result,
then use `--expect-progress FILE` for the stop. The coordinator cold
verifies the published prefix and checks the receipts under the member
directory lock before recording cancellation. The next member and all
later members must have no receipt. Use `--verify-phase cancelled`
to confirm that the unfinished suffix stayed untouched. A member with
an interrupted copy still requires its exact `--copy-file-id`.

For file retirement, follow the
[stop and verification procedure](../operations/managed-retirement.md).
The cancellation decision preserves retained dependencies and becomes
unavailable once reclaim has begun.

At `de3701c46b`, the offline provider suites passed 3,239 tests and 284
subtests. An overlapping 714-test run restored 258 documents through the
packaged CLI against a simulated GCS endpoint. When required, transport
observations must identify the actual media reads, object generations,
deployment and run. Kind receipts remain local. No live provider or
deployed route was exercised. At `e55fdf2de3` nine fixture tests passed,
including OAuth, native directory membership and both Raft and QuePaxa
distributed secret recovery. OAuth settings stay in the child environment.
File-based projections publish complete owner-only files.

### Protected snapshots and transfer identity

The stripped Debug builds at `239f5ce0aa` and `8b2e3fb038` passed
23 storage protection tests on spiderbeetle, plus 36 Raft storage tests
and transport suites of 104 and five tests on both Macs. The shared
private-file helper checks reopened spools before writing and preserves
private staging on retained copies. A protected native upload records
the required format in its local manifest. The format check precedes
staging. Authentication of the complete image is still required for
installation. At `7ce83a3509`, replacement donors recheck ownership and
membership after peer probes and the activation floor binds the cohort
selected by metadata. The single-host tests do not qualify a live fleet.

At `8510edc72d`, the two Raft transport suites and the storage suite
passed all 145 tests on spiderbeetle. The receiver now distinguishes an
ordinary snapshot, a protected native image and a signed cohort transfer
before creating its spool. Length and prefix checks also apply on reopen.
The focused QuePaxa package and cut check at `67e6ba01a6` passed.
The donor must match the compacted WAL anchor even when the receiving
projection has advanced beyond that anchor.

At `6f9a9493f8`, the managed recovery selection passed 21 tests. The
requester and peer pins, reporter, bootstrap file reservation, policy
revision and cohort now come from one metadata read per transfer.
The selection included the hidden three-voter fixture and the
typed SQL and document grant cases at `fcda183c38`. The scoped
architecture suite passed 214 tests at `8931b81560`.

### Cluster recovery and retirement evidence

With the `98a17de3b49a` CLI, three encrypted cluster restore cases passed
on spiderbeetle in 64 seconds. They covered quorum loss at the same
generation, checking each shard's roster and restarting every member of
a five-voter cluster. Eight document and relational handoff and lost
volume cases passed there in 533 seconds. These exercised both Raft and
QuePaxa. Those binaries predate the transfer checks above.

At `85bba50553`, 3,349 offline tests and 37 subtests passed. Fleet
reconciliation compares generations and detached envelopes across
inventory scopes. Four additional version 9 retirement tests at
`11a64e9e78` exercised a mounted handoff through the packaged CLI with
simulated provider inventories. A changed departing envelope, an
incomplete incoming transfer keyring or a mismatched snapshot ID
prevented clearance. Cloud permissions and retained provider bytes still
require an isolated hosted drill.

The same binary passed three mixed LEANN lost-volume cases with fixture
seed 683 in 643 seconds. Both Raft and QuePaxa recovered with a buffered
generation. The third case recovered Raft with a committed mixed index.
The two clustered column replacement cases (shared and separate roles)
and the child proof policy check across a metadata quorum restart passed
in 178 seconds. All six ran on spiderbeetle.

### Checkpoint roster and historical proof qualification

The stripped baseline Debug target `antfly-managed-raft-proof-test`
passed 30 prerequisite and 35 focused tests on spiderbeetle at
`5c0bc7fcb1` and `0ec2f6a355`. Standby replay and cold Raft snapshot
installation bind the policy to the signed enrollment for its exact
range. A missing or mismatched roster cannot activate the policy.
The separate successor decision checks a sealed predecessor, one changed
slot, ordered identities and fresh approvals from every successor voter.
The decision test covers cold decoding and stale or missing approvals.
It does not exercise live joint consensus, new file installation or
publication of a replacement managed signing roster.

At `70790ae38b` the offline archive reader computes private roster
commitments in its bounded copy loop. Only public verifier material enters
the archive. The stripped storage command passed 11 archive cases and two
frozen v0.3.12 receipt cases. The metadata proof target at `a0d6b53ffe`
passed 62 tests. Python independently checked the hybrid enrollment
successor and historical signatures at `e7f196b2b2` in four packaged
cases using `98a17de3b49a`. Its transport selection suite passed 642
tests. These counts overlap.

### Retained S3 versions and recovery transport

At `5550024f90` the six offline suites for retirement, AWS storage, GCS
restore, GCS and GCP volume retirement and transport passed 2,664 tests
and 310 subtests with `98a17de3b49a` and the local embedded library.
The restore fixtures use simulated providers. No AWS or GCP account was
accessed for these checks.

For version 3 through 9 fleet inventories, an S3 scope with
`archive_recoveries` can require `recovery_transport`. Pin `deployment`,
`run_id`, `plan`, `plan_sha256`, `evidence`, `evidence_sha256` and a
nonempty `cloudtrail` array of objects with `path` and `sha256`.
Paths resolve relative to the approved inventory. Collect the restore
reports with `--deployment` and `--run-id` on `s3-restore` or
`s3-managed-restore`. Use a dedicated recovery role session.

Require one `s3:GetObject` service probe per version. Bind the hash of
the session ARN and the hash of `s3://BUCKET/KEY?versionId=VERSION`.
Percent-encode the UTF-8 key and version, preserving slashes in the key.
The endpoint observations and bucket-owner log must agree on request ID,
TLS selection and the full recovery read. Require `bytesTransferredOut`.
The fleet receipt records `matched_generations` and
`cloudtrail_log_sha256`. A missing transport requirement makes no claim
about the deployed route.

For a fresh write followed by recovery, `s3-tls` additionally accepts
`--recovery-version-id`, `--recovery-transport` and
`--recovery-transport-sha256`. The version 1 manifest pins `report`,
`plan` and `evidence` with a corresponding `_sha256` field for each.
The writer response must identify the version recovered. Keep AWS
qualification offline until an environment is explicitly approved.

### December 27 retained generations and cold quorum checks

The two mixed-buffer lost-volume cases at `eb2cce0ea2` saved the stopped
table and its journal on a separate encrypted APFS volume. After the live
stores rotated keys, the retained files still required the predecessor.
The unavailable disk prevented retirement even with a verified retained
copy. Both Raft and QuePaxa passed in 293 seconds total on spiderbeetle
with stripped Debug CLI `98a17de3b49a` and fixture seed 683.

At `2702d245ec`, a voter missed a LEANN replacement and a generated
ranking change while offline. Only this voter moved to successor keys.
The test interrupted journal publication and required that voter in two
consecutive cold majorities. It checked the recovered rankings, envelope
identities and stopped file inventory without another embedding request.
Both backends passed in 60 seconds with the same binary. The
`encrypted-replica-recovery` selection at `6513bd854c` requires both
cases, bringing that selection to 56 cases. These focused runs do not
establish a full 56-case pass.

The clustered managed range workload also passed with 256 rows, dense
matches and wide joins in 864 seconds. This was a Debug correctness run.

### Released catalogs and retirement decisions

At `19483c1f8c`, the pinned v0.3.12 metadata tests generated the pending
catalog, committed ACK and completed catalog for an actual canceled FK
reservation. Python checked the release signature and both index changes.
The stripped baseline metadata proof target passed 63 tests at
`0e5a65d3df`. The current engine rejects a classical-only proposal against
the pending reservation, restores the completed state and verifies its
receipt after a cold reopen. Raft snapshot and standby recovery check both
indexes and reject a reversal. This fixture does not cover a customer log.

At `e40080347d`, cancellation records the reserved successor even before
the first page receipt. The offline lifecycle and historical receipt suites
passed 379 tests with the local embedded library. Coverage includes a
lost cleanup response, changed reservation and released plaintext column
publication. The simulated GCS and S3 checks at `e9d622c7c0` passed 294
focused cases. A recovery request cannot stand for different objects or
principals across scopes. S3 also binds each CloudTrail event ID to one
event digest. These checks use synthetic provider evidence.

The stripped Debug CLI with SHA-256 prefix `afa57497c2ff` passed all 19
`checkpoint-verifier-archive` cases. The ranked graph promotion case at
`f97ff3d8ce` passed on this binary in 90 seconds. After an inherited row
filter changed, both buffered and streamed research rejected the prior
state before another model call, including after promotion. The same API
key could create and resume a fresh plan. This exercises interactive
research state, separate from durable research jobs.

### Cold rejoin, membership and recovery checks

The same stripped Debug server passed remote document grant revocation
and shuffled join revocation on both backends. It passed regrant during
ranked QuePaxa retrieval and context vector promotion. A three-shard
graph run reached the SSH process's open-file limit during setup.
With the soft limit set to 8,192 for the test process, the graph tests
passed on both backends. The AES relational compacted catch-up case
passed with strict hybrid TLS in 684 seconds on spiderbeetle.
These were loopback tests with disposable clusters.

A forced stop in the mixed LEANN rejoin drill left a QuePaxa vector WAL
that needed writer replay. Since `eab17449cd`, a physical scan may request
up to three more cold recoveries. The stopped inventory must still pass
after recovery, and each reopen checks the expected results without
another embedding call. Raft and QuePaxa passed together in 57 seconds
with server `afa57497c2ff`. An invalid scan, a persistent replay request
and an inventory error each fail the offline tests.

At `de481ce72a`, the proof suite passed 30 prerequisites and 39 focused
cases, including the ordered learner, joint and exit intents and both
committed configuration entries. The separate FK suite passed one
placement check and 33 admission cases after increasing the stack for
two Debug test binaries at `d793f7c7b2`. The production stack is unchanged.
This verifies local proof construction and mounted WAL observations.
Live managed replacement still requires a coordinated file installation
and a metadata publication that retains the previous enrollment.

At `aa0a429326`, a cancelled rewrap pins the reserved version and file
presence across retries. The embedded test uses filesystem errors before
and after the copy rename and loses the reply to cancellation. It reopens
without issuing another cancellation, checks and reclaims an installed
copy and finishes a new rewrap. The local lifecycle, simulated cloud,
transport, kind fixture and recovery suites passed 3,746 tests and 310
subtests. These checks used local binaries and simulated provider evidence.

### Stripped Debug cluster evidence for encrypted replacement

Using the packaged server `68e7471ed32e` built at `43c22da045`, four
frozen table cases passed on loopback in 384 seconds. They covered a
Raft replacement, a Raft voter catching up from a checkpoint, and
QuePaxa replacement with either a checkpoint or full retained history.
These cases exercise the existing table replica protocols. The separate
managed checkpoint successor protocol still needs live publication.

On the same binary, Raft rollback retention and QuePaxa session reconnect
passed together in 429 seconds. A normal rollback must return an idle
wire state. If the reply is uncertain the probe follows only the original
transaction ID to a durable abort and closes without sending another SQL
command. Eight offline cases at `ea9e5da80d` cover clean and stale replies,
reconciled aborts and unresolved receipts.

With server `afa57497c2ff`, the 512-row clustered managed range workload
passed in 1,272 seconds. Direct dense and full-text merge tests passed
on both backends in 91 seconds with a cold reopen of all six remaining
replicas. The mixed generated and external LEANN tests passed together
in 97 seconds after a stale voter rejoined. Raft finalized the guarded
merge and released the donor. QuePaxa preserved all three groups by
rolling back the ineligible request. That case verifies rollback only.
Separate QuePaxa online relational and full-text merge tests passed with
three or five voters in 99 seconds.

At `657b52d790` the retained backup suite passed 860 tests. It now injects
an error at the final directory sync after a restore publishes its refs.
Verification cannot issue a receipt until the locked root sync succeeds,
including when the original blob store has gone offline.

### Local rotation, revocation and operator recovery

The stripped Debug server `12d05d779991` passed a three-voter rotation
on a disposable encrypted volume in 185 seconds. The test interrupted
quorum, inventoried the stopped predecessor copies and their wrapped
directory keys, reopened the selected roster with successor-only
keyrings and checked that writes resumed. This covers those local
generations. Hosted backup retention and cloud recovery identities
require separate evidence.

The same binary passed four query-builder revocation cases in 56 seconds.
They exercise Raft, QuePaxa and encrypted-volume reads between tool turns.
The coordinated case withdraws the table grant on all three QuePaxa
listeners using the reviewed plan and checks each listener's result.

The [checkpoint replacement procedure](../operations/managed-checkpoint-replacement.md)
uses an encrypted operator journal. On the same server, 31 prerequisites
and 79 proof cases passed, including a cold CLI preview of the journal
after rewrap. A separate run used the smaller CI storage contract binary.
The operator must retain an independent generation receipt and account
for older copies before retiring the old wrapping key.

### December 27 vector grants, rewrap and merge checks

On macOS arm64 the stripped Debug server `2cef84ac806a` passed the
three packaged cases at `2c95f788c3` in 736 seconds. Both Raft and
QuePaxa withdrew a vector source grant during summarization. The
QuePaxa case read through a second voter. The standby case verified
protected context vectors after promotion.

At `836001b4a2`, a resumed fleet rewrap must still match its reserved
version, predecessor and recovery decision, including when the caller
loses the cancellation reply. The local lifecycle and generation rerun
passed 472 cases. The larger offline run passed 3,085 tests and 310
subtests across managed generations, local lifecycle, key retirement,
GCP disk and GCS evidence, AWS inventory, transport and kind receipts.
Those runs use fixtures. They give no approval to retire a hosted key.

The stripped Debug server `d7a6e29f9835` includes the initial split
repair and QuePaxa proposal change from `477e812a6c`. It predates the
additional repair wakeup at the range cut. With seed 683, split row
grants and rejoining a stopped QuePaxa voter passed on local encrypted
volumes. The uninterrupted split timed out querying the left parent on
one voter on two machines. Atomic merge reached cutover once but reads
then stalled with two generated rows against a target of one. Two
other runs stalled before the receiver accepted all pages. These are
open qualification failures on that binary.

At `75652712a2`, 21 offline benchmark tests passed. Backup and restore
reports separate archive throughput from raw value throughput, and
the CLI high water mark from the sampled peak for server processes.
Production measurements require a stripped ReleaseFast binary.

### December 27 managed SQL and encrypted split reruns

On spiderbeetle, stripped Debug server `d7a6e29f9835` passed the 256-row
dense managed join in 870 seconds. The test includes a left join ordered
by a nullable protected column omitted from the projection, failover and
withdrawal of each decrypt grant. The result covers the local SQL plan.

With seed 683, stripped Debug server `fbd96d0bebe2` passed the uninterrupted
QuePaxa mixed split and cold restart on an encrypted volume in 81 seconds
of test time. The two guarded merge tests still stalled on this server.
One reached the final receiver page before a cold majority restart.
The other repeatedly reported a busy donor while reading status. A
separate local run of the same server passed the donor seal retry and two
fixture checks in 51 seconds.

### December 27 fleet cancellation and provider rerun

At `003695ad2a` and `652fd64cfd`, the local lifecycle, generation and
architecture suites passed 708 tests and 977 subtests. With the retirement
stop, 485 lifecycle and inventory cases passed. Eight focused cases at
`d889e35706` included document and relational imports, verified cancellation,
retained-file recovery and subsequent reclaim under a new plan. The native
tests used the worktree's macOS embedded library.

The 18-suite offline provider, transport, recovery and retirement run on
the same revision passed 4,199 tests and 310 subtests. It used local
fixtures and the stripped Debug server `fbd96d0bebe2` for packaged
recovery against a simulated GCS service. These results cover neither
production IAM nor a deployed network path. AWS checks used fixtures only.

### December 27 sparse protected joins

On spiderbeetle, stripped Debug server `fbd96d0bebe2` passed
[`test_clustered_managed_relational_range_reads`](../../zig/e2e/antfly/test_managed_enrollment.py)
in 863 seconds with 256 rows and the sparse wide join. The run included
ordering by an unprojected protected column, leader failover and grant
withdrawal. The dense and sparse passes are correctness checks. Use
stripped ReleaseFast builds for throughput comparisons.

### December 27 managed voter publication

Stripped Debug server `f742eaf5cb5d` completed the four-root replacement
in 152 seconds over strict hybrid TLS on an encrypted APFS image. The
operator closed the learner's receiver after one durable frame and resumed
from disk. After publication it cold-restarted all metadata and data
voters, verified the archived decision and route, wrote a fourth row,
and checked field-grant withdrawal on every successor. The run used one
donor. It predates the added per-frame proof and alternate donor case.

The portable WAL tests at `d80a17ba01` passed 35 storage cases and one
additional driver test. Supplying directory or WAL protection to the
flat stream fails before it opens the backing storage.

The six local retirement suites passed 2,523 tests against the packaged
CLI at `fbd96d0bebe2` with the final owner-lock checks in `b33f94fe6c`.
The follow-up at `b0d7de9b37` passed 271 focused checks for Lite locks,
private staging and mounted replay with the macOS embedded library.
Keep the [maintenance fence](../operations/managed-retirement.md)
active throughout recovery and retirement.

### December 27 catalog merge and recovery retries

The [follow-up PR](https://github.com/antflydb/antfly/pull/2274) incorporated
`origin/main` at `2070d57fa3` in `dfaafd0d8e`. The relational-index adapter
at `dcc61e8d85` waits only when the coordinator admitted a proposal. A
repeat reads the original journal entry and still checks pending standby
effects. QuePaxa snapshot pins now take their protection policy from the
same observer that owns the projection. A protected recipient refuses a
plaintext transfer before creating a pending restore.

The focused stripped Debug runs on macOS arm64 covered the following
changes during integration.

| Checks | Scope and result |
|---|---|
| Metadata and shard HTTP | All 93 cases passed on spiderbeetle. A rolling voter held the registration floor at 214. A fully upgraded roster activated 391 and kept it after proposer loss. The paired-signature read still required enrollment. |
| Checkpoint roster | All 70 metadata proof-policy checks passed, including learner promotion, joint consensus and a three-to-five-to-three voter transition. Four storage transfer cases passed for protected snapshots and key dependencies. |
| Architecture and transport | At `35d51001e9`, the architecture and local transport runner tests passed 995 cases and 1,005 subtests. The runner now has an `encrypted-managed-sql` focus for the two role layouts and a 256-row sparse join. |
| Recovery retries | At `df8169a758`, five recovery and retained-backup suites passed 1,255 tests and 311 subtests with the local embedded library and server `c91582773ece`. Interrupted native staging reuses complete private blobs and authenticates the entire selection before publishing references. |

The HTTP and proof checks ran against focused source changes during
the merge. They do not qualify a packaged cluster. The provider tests
used offline fixtures, including GCS and AWS responses. Hosted IAM,
deployed TLS and production retention remain separate checks.

Before the merge, server `c91582773ece` passed both remote document
revocation cases in 83 seconds. Six further cases took 1,128 seconds
on encrypted Raft and QuePaxa clusters. They exercised generated graph
and ranked results, shuffled joins and artifact vector search. These
runs predate the reverse graph probe changes in `79a21a1daf`.

### December 27 managed SQL after the catalog merge

On spiderbeetle, the stripped Debug server built from `79a21a1daf`
passed all three [managed SQL cases](../../zig/e2e/antfly/test_managed_enrollment.py)
on disposable encrypted APFS volumes. The `encrypted-managed-sql` runner
validated the recorded checks and server digest
`d2ce1f90da196944e6afc38d516691345681712718354f49e0499027071ee4dc`.

| Case | Observations | Seconds |
|---|---|---:|
| Shared role | Cold reopen, revoked decryption and retained public reads | 66.7 |
| Separate roles | Cold reopen, revoked decryption and retained public reads | 71.5 |
| Sparse range and join | 256 rows, leader failover, prepared reads after revocation, public reads and spill cleanup | 649.5 |

The suite took 788.92 seconds including setup and teardown. This run
used the local Antfly cluster without the optional PostgreSQL oracle.
The timings describe correctness tests. Production measurements use
stripped ReleaseFast builds.

### December 27 protected startup, receipts and buffer ownership

At `7052ed9e12`, branch history included `origin/main` through
`2070d57fa3`. On macOS arm64, the architecture checks passed 253 tests
and 1,011 subtests. The local transport runner and simulated index owners
passed 854 tests. The three kind test files passed 446 tests with the
packaged CLI and embedded library, including interrupted rewrap. These
were local tests without a Kubernetes deployment.

The following changes were checked in focused Zig 0.17.0 suites during
integration, using Debug, `-Dstrip=true` and one build job per host.

| Area | Checks |
|---|---|
| Storage startup | All 34 protected storage tests passed. Writers reclaim abandoned vector output while retaining published controls and generations. |
| Retrieval | All 197 retrieval tests and 39 artifact HTTP tests passed, including revocation during a blocked event and in real reranking callbacks. |
| Checkpoint ownership | The two proof suites passed 31 and 90 cases. After registration renews a receipt, verification authenticates the original and renewed installation against the historical verifier. The archive remains immutable. |
| Backups and SQL values | The portable backup and pgcrypto suites passed 162 cases. A multi-chunk AFB2 object fits in one object allocation with bounded metadata. A pgcrypto import can reuse a private authenticated buffer and preserve the caller's input. |

The combined server `e0930f0a51d5` passed the donor seal tests with both
catalogs. Both full replacement runs passed the first cold restart, a new
write, role withdrawal and archive checks. On the second restart the
reported applied position remained at 6, the same as the first. The
replacement drill requires a strictly later durable position. The same
server passed artifact-source promotion but the local metadata fixture
selected a table format incompatible with high availability. Two other
standby cases returned a generic stream error after a read denial. These
results apply to that server and the test definitions at the time.

### December 27 retained copies and fleet retries

The Python tests used the macOS arm64 embedded library `2abe8d0851a4`
and stripped Debug executable `e0930f0a51d5`. The IDs are SHA-256 prefixes.
The retained inventory fixtures use local copies and offline provider data.

| Change | Checks | Result |
|---|---|---|
| `01c96bcc36` | Frozen inventory, key dependencies, retained backups, retirement evidence and rolling recovery. Logical restore inputs and staged and published vector output can depend on different keys. | 4,276 passed |
| `206e7171e1` | Stopped voter rewrap, including both releases of a completed restore, leftover payloads and changed scope markers | 341 passed |
| `acce234068` | Single-store and fleet lifecycle, including cancellation before a resumed member whose source disappeared, changed or was replaced | 425 passed |

The coordinator checks the current export before recording an intent on a
new member. It can finish publishing an already staged copy after removal
of its plaintext input. A local verification receipt cannot establish that
every retained copy in another environment has been rotated.

The packaged PostgreSQL wire test for symmetric pgcrypto values passed
in 90.89 seconds on `e0930f0a51d5` with PostgreSQL 18.7. This check covers
the [functions and encodings in the fixture](../../zig/e2e/antfly/test_pgcrypto.py).

At `9b92c02c79`, 43 selected snapshot and vault tests passed with local
fixtures. The retirement verifier compares membership, parentage, keys,
status and restore provenance for both supported ARN spellings of the
same EC2 snapshot. A vault cannot list both spellings as separate copies.
The owning account remains part of the identity.

At `0ae2a4d656` all 81 selected Compute Engine and retirement tests
passed. Both inventory passes require the corresponding regional
snapshot scan for a zonal disk or instant snapshot group, even when
the group is empty. Fleet replay checks the regions named by the
retained resources. These checks used fixtures, with no GCP credentials.

### December 27 standby and receipt evidence

The stripped Debug server `d2abce32926e` ran the
[standby tests](../../zig/e2e/antfly/test_standby.py) from `d6a98dfe9e`
on disposable encrypted APFS volumes. All four tests passed in 175.67
seconds on the second macOS arm64 host. The local transport verifier
checked the XML with the encrypted standby matrix and volume evidence
required. It checked denials during generation and research, the final
event on an open stream, revoked credentials on retry and promoted reads.

On the first host the seed, artifact and ranked graph cases passed.
The context-vector test stopped at HTTP 503 with
`key_withdrawal_outcome_unknown` during a synchronous withdrawal. This
reply does not confirm replication. The second host started with fresh
stores. Its pass does not resolve the state of the previous operation.

The same server passed the 15 [public-recipient pgcrypto cases](../../zig/e2e/antfly/test_pgcrypto.py)
in 247.85 seconds against PostgreSQL 18.7. Antfly received public
recipient certificates. Only the local PostgreSQL oracle received
the corresponding private keys. This SQL compatibility check does
not change the database's storage key policy.

At `25423edf35`, a separate ranked-graph run stopped the receiver
before deleting a working credential. The primary returned 503 and
denied a ranked read with 401 before invoking the reranker. A second
deletion still returned 503. After both sides observed the committed
LSN, confirmation returned 404. Neither confirmation appended another
record. The promoted receiver denied the credential with 401. This
focused run passed in 241.05 seconds on `d2abce32926e`. All 841 local
transport tests passed, including refusal of a generic volume marker
for a focused standby rerun.

### December 27 recovery transport checks

At `c7138a99c1` ten suites passed 3,269 tests and 323 subtests with
the same package and embedded library `2abe8d0851a4`. This run combined
the transport and fleet verifiers with AWS storage, Compute Engine,
GCS recovery, native copies, GCS retirement and the three kind suites.
It used offline inventories and local binaries. Recovery GET retries
and HEAD attempts must match the approved S3 endpoint and role.
Overlapping fleet inventories must agree about the negotiated parameters
of a shared connection. The [transport verifier](../../scripts/recovery/transport.py)
checks submitted evidence. No hosted recovery or deployed TLS session
was observed in this run.

### December 27 consensus and storage checks

On the macOS arm64 build host, stripped Debug `vector-block-store-test`
passed both protected scratch tests, including reader reuse and repair.
The storage run passed 109 cases and skipped three benchmarks plus a
Linux-only WAL extent test. The binding suite passed one test and skipped
a microbenchmark. The linked schema publication and metadata proof suites
verified the consensus proof decoder on QuePaxa replay assignments and
retained epochs. The combined build completed 105 of 105 steps.

A second stripped Debug build completed 68 of 68 steps. The Raft snapshot
storage, managed relation and two checkpoint proof suites passed 37, 31,
31 and 92 tests respectively. This included a runtime-only report between
preflight and ordered apply, a protected join using database and schema
qualifiers, per-alias selection of private values and rejection of
noncanonical retained snapshot names.

The first host passed all 21 selected managed Raft recovery cases
(71 of 71 build steps). These covered interrupted successor selection,
authenticated table file acknowledgements, retained physical generations
and rolling three-voter key changes. This run used the tree at
`7052ed9e12`. It preceded the report scheduling changes in
`dce555d617`.

The second host built the server `16f4e28430b5` and ran its checkpoint
proof and standalone tests (136 of 136 build steps). The two checkpoint
suites passed 31 and 92 tests. The standalone tests passed 15, including
startup with a protected metadata seed. The build skipped six unrelated
CUDA or model-dependent provider tests. Both hosts used
`-Doptimize=Debug -Dstrip=true -Dcuda=false -Dmetal=false -j1`.

The exact-case runner passed 852 Python tests. On `d2abce32926e`,
selecting only the standby metadata seed case passed in 12.89 seconds
and reported one APFS remount for one of four cases.

### December 27 checkpoint approval and cold reopen

On the second host, all four managed replacement cases passed in
334.10 seconds on `16f4e28430b5` with disposable encrypted APFS storage.
The server included `dce555d617` and `ae5576497b`. A voter that is busy
installing its private mount defers reporting until it can supply its
Raft state. A runtime-only report cannot count as a Raft vote. This
change followed an earlier run on `d2abce32926e` where the Raft
successor did not obtain approval.

The local verifier checked each replacement receipt and required the
volume marker on all four cases. Both catalogs replaced voter 5 with
voter 4. Voter 7 supplied the selected checkpoint at log position 2.
Voter 5 held the alternate seal. The successor group reported applied
positions 7 and 9 across two cold starts. All three successors retained
the four rows and enforced the field revocation after restart. The two
surviving-voter seal cases also passed. These were selected cases from
the managed encrypted checkpoint focus.

### December 27 lifecycle and standby retries

At `c316215309`, all 1,015 managed lifecycle and rolling recovery
tests passed in 142.27 seconds. The macOS arm64 run used the stripped
Debug executable `d2abce32926e` and native library `2abe8d0851a4`.
Fleet preflight rejected a reserved generation suffix on a later
voter before the first voter acquired a durable intent. Supplying
`null` for the unsuffixed predecessor allowed the corrected recovery
and retirement plans to finish. The migration tests rejected reserved
and oversized table names and paths containing a NUL byte.

At `9db1f584e8`, the same server passed the two selected standby promotion
cases for context vectors and ranked graphs in 411.42 seconds. Both
verified APFS remounts. Generated results were withheld on withdrawal,
and retries on the promoted receiver returned 401. A pending withdrawal
can be confirmed only after the original read is denied, the key is
absent locally and both replica and slot acknowledge the committed log
position. Confirmation must return 404 without another log append.
The [startup tests](../../zig/e2e/antfly/test_standby_replication_startup.py),
empty bootstrap and index alias promotion passed 19 cases in 41.73 seconds,
including refusal of an uncertain confirmation and a second mutation.
The remaining metadata seed and artifact source cases passed as a
separate selection in 222.36 seconds on the same executable. The
verifier checked a separate remount for each case. The two selections
covered all four IDs in `encrypted-standby-recovery`.

The 155 offline benchmark tests passed at `65e3055f3a`. They cover
input replacement between samples, checking the main archive's size
separately from companions and enforcing the worst measured restore
peak. These tests exercise measurement logic only.

### December 27 managed SQL on the checkpoint build

The complete `encrypted-managed-sql` focus passed in 793.29 seconds
on `16f4e28430b5` with macOS arm64, encrypted APFS and stripped Debug.
The shared-role and separate-role cases reopened cold, revoked private
access and kept the public columns readable. The 256-row sparse join
case also verified leader failover and spill cleanup. The server included
the per-alias projections in `2ac6355345`. These are correctness timings.
They exclude subsequent changes to name resolution and join planning.

### December 28 UTC replication, retirement and checkpoint retries

The [replication receipt checks](../../zig/pkg/antfly/src/metadata/detached_proof.zig)
at `de56ebb111` require canonical ML-DSA-87 encoding before handing off a
live receipt. Signature verification still uses the enrolled verifier at
the receiving authority. On macOS arm64 the stripped Debug source custody
and SQL replication catalog targets completed 85 of 85 build steps. Their
four test owners passed 3, 35, 14 and 24 tests without skips or leaks.

The [retirement verifier](../../scripts/verify_key_retirement_evidence.py)
at `55c8819153` binds a closed Lite destination digest to one source
archive digest. Identical mirrors may share an observation. Different
archives require separate restored-file evidence. The 13 recovery suites
passed 4,717 tests and 323 subtests in 827.14 seconds with local server
`d2abce32926e`, library `2abe8d0851a4` and fixture provider inventories.
This run predates the stricter generation checks during SDK close.

The relational checkpoint catch-up run on `16f4e28430b5` stopped at
SQLSTATE `54000` during observation. Naming each ticket's execution and
observation statements consumed the connection's 64 prepared-statement
slots. At `107b4ef034`, the [managed writer](../../zig/e2e/antfly/test_managed_enrollment.py)
prepares the reusable ticket request and binds parameters to the
ticket-specific commands without caching them. Six helper tests passed
in 10.84 seconds, including 65 writes on one simulated connection and
lost replies. A live catch-up run is required to confirm the correction.

### December 28 UTC checkpoint directories and rotation

On macOS arm64 at `3e38533cd1`, the stripped Debug Raft storage target
passed 16 selected tests in 40 of 40 build steps. Selecting the file
backend on a protected WAL root failed before cleanup. Reopening the
WAL recovered both the live and retained payloads. The inverse case
preserved the file-backed snapshot and created no WAL. Cancellation and
an exhausted allocator during rollback left the earlier encrypted
snapshot readable and removed the interrupted transfer's temporary files.
The [Raft storage owner](../../zig/pkg/antfly/src/raft/storage/wal_replica_state.zig)
now binds publication, verification, replay and retention to the same
snapshot directory. Protected native return staging remains gated.

The [replica protection tests](../../zig/pkg/antfly/src/storage/replica_protection.zig)
at `761eba1b44` passed all 16 cases. The catalog projection inherits the
journal's selected wrapping key, including on reopen with a different
active key. Eight lifecycle, transport and provider fixture suites passed
4,024 tests and 323 subtests in 705.24 seconds using local server
`d2abce32926e` and library `2abe8d0851a4`. These covered `ef04bac89b`
and `971c590e03`. They checked generation stability across SDK close and
matched the approved recovery request against the complete offline AWS
event export. They used no hosted cloud resources.

At `29c4553165`, 693 tests passed across stopped snapshot rewrap,
inventory and rolling recovery. A resumed rewrap verifies the live and
retained directory sync barriers under the replica lock before reporting
the recovered key version. At `2da1cdb638`, nine checkpoint fixture tests
passed. An uncertain command can be retried only after a fresh CLI process
observes the same pending command, journal, generation, cohort and receipts.

The [local runner](../../scripts/recovery/local_transport.py) at `fb56d95803`
passed 869 tests. The `encrypted-secondary-index-recovery` focus checks
32 cases against the actual backend, voters and protection used. The two
resident vector cases passed on `16f4e28430b5` with three voters and
encrypted APFS in 164.71 seconds. A separate four-case run stopped during
data setup for the five-voter Raft relational merge. The writer reported
an uncertain transaction and the runner withheld a passing report.

### December 28 UTC grant withdrawal and storage credentials

The [stored credential reader](../../zig/pkg/antfly-embedded/src/common/secret_record.zig)
at `17cbbb32c5` read an independently generated Go AFSE v1 fixture.
New records use AES-256-GCM. The XChaCha20-Poly1305 reader is confined
to the released credential format. On macOS arm64 the stripped Debug
secrets, managed SQL and metadata proof policy targets finished 112 of
112 build steps. Their six suites passed 149 tests without skips or leaks.

At `f482c4f051` each retained artifact dependency must supply its own
source row for a row-filtered read. At `b11e7a00bd` inference rechecks
the table grant for each attempt, buffered delivery and stream callback.
Three selected inference gateway tests passed in 40 of 40 build steps.
The fixtures include an in-process image batch, a withdrawn grant, a new
grant and checks during stream start, write and close.

The [retirement checks](../../scripts/verify_key_retirement_evidence.py)
at `8f77b494d0` preserve an independently pinned cloud dependency if a
recovery observation is withdrawn. The four GCS retirement, key evidence,
AWS storage and GCS recovery suites passed 2,458 tests and 323 subtests
in 428.07 seconds using fixture providers, CLI `d2abce32926e` and native
library `2abe8d0851a4`. The withdrawal case rechecked the affected copy
and held retirement.

### December 28 UTC S3 transport on loopback

The [local S3 drill](../../zig/e2e/antfly/test_local_s3_transport.py)
at `7ee432f62c` passed in 86.34 seconds. CLI `16f4e28430b5` sent 24 GET,
25 HEAD and 4 PUT requests to the local Go proxy `de0bc026efea` over
TLS 1.3 with `SecP384r1MLKEM1024` and `TLS_AES_128_GCM_SHA256`.
With the ML-DSA-87 leaf, both CurveP384 and X25519MLKEM768 were refused
at group selection. With the required group, the ECDSA-P384 leaf was
refused at signature selection. The runner and transport suites passed
1,132 tests in 27.01 seconds.

The measured connection ends at the proxy. Its local MinIO backend uses
HTTP. No AWS deployment, hosted storage or Colony endpoint participated.

### December 28 UTC offline workload identities and managed recovery

At `6343d20554`, a storage request needs both a nonempty principal
and a nonempty resource in its workload evidence. A zero pin or a
digest of empty input is invalid even if the plan and both observers
agree. The [transport verifier](../../scripts/recovery/transport.py) and
the retained snapshot and rolling checks share the digest rule.

The transport, GCS recovery, retirement, rolling recovery and AWS storage
suites passed 3,135 tests and 323 subtests in 534.01 seconds. The
[packaged managed restore](../../py/packages/embedded/tests/test_protected_archives.py)
passed separately in 25.05 seconds on macOS arm64 with `d2abce32926e`
and native library `2abe8d0851a4`. The fixture restored local managed
tables, matched the read to the selected GCS generation and workload,
and kept the retained field key in the inventory. The generation audit
and TLS observations were synthetic. The run cannot authorize a
production key retirement.

### December 28 UTC authentication and PostgreSQL wire checks

On macOS arm64, the stripped Debug build `ce1e61f45a96` included the
response ownership fix in `aadc4c8fa4`. The package and authentication
targets finished 138 of 138 build steps. Their four suites passed
25, 30, 71 and 32 tests without skips or leaks. On the earlier build
one test leaked 80 bytes while returning the account policy stamp.

The [pgcrypto wire fixture](../../zig/e2e/antfly/test_pgcrypto.py)
at `6b77c60b0b` passed against PostgreSQL 18.7 in 93.39 seconds on
the same executable. It checked text and binary results for the four
fixed-width SHA-2 functions, the provider's `fips_mode()` type and
arity, and digest, HMAC, symmetric and password compatibility. A separate
diagnostic run completed 219 digest and HMAC combinations. Two earlier
attempts returned internal errors at different operations on a busy host.
The final run recorded catalog routing timeouts in the server log.
The cause of the earlier errors is unresolved.

### December 28 UTC retained index files and handoff storage

The [backup inspector](../../zig/pkg/antfly-embedded/src/storage/db/native_backup.zig)
at `3607715c6a` resolves the protected posting authority, base, deltas
and vector blocks named by each retained index in its own manifest. The
fixture omits individual entries while leaving their files present. It
also checks owner identity and encrypted block lengths. Both backup
preflight and Raft handoff storage passed in 47 of 47 stripped Debug build
steps on macOS arm64. The preflight runner reported 156 passing cases,
including the protected WAL commitment test. The three Raft storage
cases covered the source seal, staged return and replay across leader
loss. The native transfer still uses an approved clear application image.
This experiment does not qualify a consensus transition.

### December 28 UTC released plaintext upgrades and managed joins

[The local recovery runner](../../scripts/recovery/local_transport.py) used
the pinned v0.3.10 writer `158465942293` and stripped Debug CLI
`ce1e61f45a96` on macOS arm64. The five reports identify both executables
by SHA-256. All 14 cases passed without skips.

| Focus | Cases | Result |
|---|---|---|
| `released-raft-verifiers` | 4 | Document and relational tables survived metadata-first and data-first upgrades on encrypted APFS in 424.05 s. |
| `released-indexed-upgrade` | 4 historical | The current scope keeps the two indexed Raft cases. The two archive interoperability experiments are excluded. |
| `released-standby-upgrade` | 1 | The released verifier stayed valid across standby promotion and an encrypted APFS remount. |
| `released-directory-upgrade` | 4 | The auth and workflow stores upgraded offline and during startup. |
| `released-auth-upgrade` | 1 | The released auth store reopened after upgrade. |

The same CLI passed another PostgreSQL 18.7 pgcrypto comparison in
92.04 seconds. The comparison does not explain the earlier intermittent
internal errors.

At `4bd18a7ab1`, the [planner tests](../../zig/pkg/antfly-embedded/src/sql/relation_access.zig)
exercise typed parameters, a repeated binding, both sides of a self-join,
a protected scalar with a public SQL type and out-of-range keys. The
filtered stripped Debug `sql-test` passed 58 of 58 build steps. The
managed Raft test ran four cases including the authorization and
decryption counters for computed join inputs. The larger clustered SQL
run on the earlier CLI is separate evidence.

At `d8deef55a5` and `d3d1d4ebb0` the metadata policy and index proof
recovery targets passed 54 of 54 steps and 119 tests. The focused schema
publication target passed 84 of 84 steps. These are local fixture checks.
A retained production history needs its original activation and signer
records.

### December 28 UTC migration stages and retained key dependencies

The [SDK migration contract](../../zig/CAPI.md) at `a69a2d7606` exposes
the authenticated staging directory ID separately from the file ID.
The worker holds the observed candidate, installed file or confirmed
absence through close. A cancellation retry checks the same reservation.
With stripped Debug library `69764706bd0a`, Go passed seven protected
storage tests, Rust and TypeScript each passed five, and the Python
migration, fleet and packaged restore selection passed 495 tests.

The [rotation coordinator](../../scripts/recovery/lifecycle.py) at
`35eade4dea` checks the signed predecessor and physical generation at
cutover and before releasing the fleet. A completed operation can still
be reported after independent reclamation. The focused rotation,
rewrap and retry selection passed 109 tests with the same library.

The [managed dependency manifest](../../scripts/recovery/key_dependency.py)
at `85fb3622e0` ties a primary binding to the table kind, name and policy
and records each generation's file ID and two envelope digests. At
`63bf7c9e8d` the TLS verifier also rejects missing identities represented
by all-zero and empty-input hashes. Ten local suites covering dependency
inventory, transport, retention, rolling recovery, GCP and AWS passed
4,551 tests and 323 subtests in 774.49 seconds with that library and CLI
`ce1e61f45a96`. Cloud roles, deployed proxy routes and retained production
copies still require independent qualification.

### December 28 UTC fixed storage envelopes and released proof checks

At `b783bf3a4c`, [the storage envelope](../../zig/pkg/antfly-embedded/src/common/secret_record.zig)
uses one compile-time payload length for each owner. Invalid lengths clear
the output and make no unwrap calls. Directory, lake, snapshot, backup,
artifact and restore-spool reads share the same encoded size calculation.
Reading a released credential follows its existing credential policy.
The stripped Debug common secrets, backup preflight, restore owner and
Raft storage targets passed 127 of 127 steps on macOS arm64. All 295
tests passed with zero skips or leaks.

The [released root](../../zig/e2e/antfly/test_released_root_proofs.py)
and [archive](../../zig/e2e/antfly/test_released_enrollment_archive.py)
fixtures plus read-only status checks passed five selected cases on
CLI `ce1e61f45a96` in 3.98 seconds. They covered both orders of the
initial-child and foreign-key receipts and both hybrid successors. This
selection uses frozen v0.3.12 fixtures.

### December 28 UTC checkpoint membership and retained restore receipts

The [managed checkpoint selection](../../scripts/recovery/local_transport.py)
finished all eight cases in 4,018.60 seconds on macOS arm64 with encrypted
APFS storage. The stripped Debug CLI had SHA-256
`ce1e61f45a9685bbd7ea25fe7004883dbb79b92a1638fc1b01c88c0f567f403a`.
The report identified both the executable and the local proxy before
and after the run. Four cases forced a client disconnect and checked
document-field grants or compacted relational catch-up on each backend.

| Catalog | Previous voters | Successors | Sealed checkpoints | Applied after each cold reopen | Rows recovered | Voters denying the revoked grant |
| --- | --- | --- | --- | --- | --- | --- |
| Raft | 5, 6, 7 | 4, 6, 7 | 2 | 7 then 9 | 4 | 4, 6, 7 |
| QuePaxa | 5, 6, 7 | 4, 6, 7 | 2 | 7 then 9 | 4 | 4, 6, 7 |

The [retirement reconciler](../../scripts/verify_key_retirement_evidence.py)
at `6a3e3efdd1` preserves the independently verified native signature
set, verifier fingerprints, repository, generation and any available
backup ID for each retained copy. The key index still reports the
wrapping dependencies separately. The two offline suites passed
3,070 cases. After `685e8c827e`, 329 staging and inventory cases
passed. Planning checks the detached signature digest before copying
an archive. Recovery still verifies the signatures over the selected
manifest.

At `80e7eaa6aa`, a completed file rewrap can be checked after a
separately authorized predecessor reclaim. Reopening each table must
reproduce its signed history and the same physical state through the
end of verification. Publication and unfinished fleet work still require
the predecessor file. All 464 managed lifecycle cases passed with
embedded library `69764706bd0a`, including both document and column
rewraps. These checks do not retire provider keys.

### December 28 UTC signed restore, generated answers and encrypted joins

The [native backup scenarios](../../zig/e2e/antfly/test_hosted_backup_signers.py)
and [encrypted primary lifecycle](../../zig/e2e/antfly/test_managed_enrollment.py)
at `3d1de338b8` passed six cases on macOS arm64 loopback with OpenSSL 3.5.9
and stripped Debug CLI SHA-256
`baccb7dd1ec8d2b21fc6fb153b45765f840b8c47880b33a2cc8173891ab55edf`.
The metadata and data workers each exercised independent ML-DSA-87
and SLH-DSA-SHA2-256s signers. Both Raft and QuePaxa completed the
signed native primary cases with a running worker and again after a cold
worker restart. These runs used local signing fixtures. They establish no
hosted identity or provider inventory.

The same CLI passed all three clustered managed SQL cases in 832 seconds,
including range reads and column replacement with shared and separate
roles. The artifact HTTP, agent generation, retrieval, managed relation
and pgcrypto targets passed 349 tests over 90 stripped Debug build steps.
The packaged SDK scenario has a separate exact-version assertion after
a cold voter restart and table name reuse.

### December 28 UTC cold rejoin, signed SDK recovery and standby

The two macOS arm64 builds below used stripped Debug. Local recovery used
disposable encrypted APFS volumes.

| CLI SHA-256 | Verification |
| --- | --- |
| `242a44a92a3224f2920b8ab76801cb9cd840c1145de0b746e9bc75d10e438bf1` | The [packaged restore](../../scripts/recovery/sdk_packages.py) passed in 418 seconds. Go, Python, Rust, Node ESM, Node CommonJS and the Zig CLI exercised encrypted backup, signed admission and replay. The cold document, replacement and fresh SDK restores kept the original value and exact version. |
| `a70c675268522a7c6a8a787ec1b8943f7212682dced3a777ee97772df2b034fc` | The [mixed rejoin](../../zig/e2e/antfly/test_encrypted_mixed_rejoin.py) passed on Raft and QuePaxa in 79 seconds. Five additional independent QuePaxa runs passed in 26 to 32 seconds each. The read-only embedded search also passed with library `2bc037f408e1`. |

- At `4213b76897` a new ordinary Raft write with no supplied timestamp
  takes its version before the proposal digest. Replay and restore keep
  recorded timestamps. This does not rewrite existing documents or old log
  entries. Three proposal, replay and startup tests and ten restore CLI
  checks passed.
- A returning voter previously waited for a second deletion when the
  committed LEANN graph removal preceded vector replay. At `3297d32a82`
  replicated state format 4 records this order with one byte per pending
  key. The new writer invalidates the evidence on an intervening write or
  a proposal to restore the vector. An absent graph key alone cannot settle
  a deletion. The released plaintext reader remains available. Both
  [cold majorities](../../zig/e2e/antfly/test_encrypted_mixed_rejoin.py)
  read voter 6 after its key change. All three voters reopened with two
  generated postings and three external postings without re-embedding.
- On `242a44a92a32`, the [Raft checkpoint](../../zig/e2e/antfly/test_backup_restore.py)
  tests passed in 172 seconds for the replacement voter and 148 seconds
  for the offline voter. QuePaxa passed checkpoint and full-history replacement
  together in 72 seconds after `b36f265edf`. The initial empty transaction
  can retry a read admission refusal only after rollback. Thirteen checks
  covered setup, unknown outcomes and abort failures. COPY and COMMIT are
  never replayed by this retry.
- After a remount, the [standby case](../../zig/e2e/antfly/test_standby.py)
  at `e587978c92` passed in 331 seconds on `242a44a92a32`.
  A bearer kept its table grants while losing access to one source row.
  Both owners returned 404 for that row and its dependency report and 403
  for the hybrid query. The visible sibling row and public highlighted
  result remained readable. All 948 local runner tests passed.

### December 28 UTC retained storage and fleet decisions

- At `9779a2e9c4` the storage suite checks rotated WALs and posting
  authority before opening a protected index without CURRENT. The LEANN
  and protected storage targets passed 90 tests. The focused database
  build passed all 71 steps, including both directions of read-only text
  and vector visibility, native staging and interrupted generation cleanup.
- At `2139c972ef` and `0460f59b0f`, 786 inventory and lifecycle tests
  passed with CLI `242a44a92a32` and embedded library `69764706bd0a`.
  Omitting retained LEANN manifests or replacing a pinned predecessor
  during the final inventory read blocks completion.
- At `edf10a58d2`, 2,590 offline transport, retirement, GCS and AWS
  tests and 323 subtests passed. Reports for the same deployment, run and
  TLS connection must agree on the identity of the leaf, issuer and
  process build even when the observations arrive in separate plans.
  These results establish no live cloud identity, hosted TLS negotiation
  or permission to retire provider keys.

### December 28 UTC handoff, authority changes and retirement

- On macOS arm64 with stripped Debug builds, the combined
  [Raft handoff](../../zig/bench/consensus/raft_handoff.py), shard HTTP
  and privacy targets passed 81 build steps and 52 Zig tests. Their
  additional test runners reported 214, 98 and 2 passes. The shared
  journal change is `3c76f57068`. The admission case at `c0d350469c`
  keeps both producer and owner work schedulable during document sweeps
  and preserves distinct receipts for validation requests.
- CLI `a70c67526852` passed the mixed chained voter replacements on
  encrypted APFS in 323 seconds for Raft and 359 seconds for QuePaxa.
  These tests interrupt the second replacement and reopen both index
  generations. A first QuePaxa run on the busy development host timed out
  while building the baseline. The successful rerun used the same binary
  and predates the admission change.
- CLI `ce010794a173` passed all four cases of
  `--focus encrypted-quepaxa-restore` in 116 seconds on loopback with
  [the fixture at d36d0f2992](../../zig/e2e/antfly/test_backup_restore.py).
  A successor resumed the same job at attempt 2 while worker 1 was paused.
  The old worker suspended its assignment on resume. Separate cases covered
  loss of quorum without reassignment, distinct per-shard rosters, and
  five voters. The stopped audits checked 42, 42, 48 and 70 encrypted
  directories respectively. All three ranges reopened on every assigned
  voter, including 15 placements in the five-voter run.
- The same CLI passed five selected encrypted APFS cases in 479 seconds.
  Raft installed a frozen checkpoint on a replacement voter. A guarded
  merge enforced source row grants. Mixed-index rejoin covered Raft,
  QuePaxa atomic adoption and QuePaxa rollback. The separate interrupted
  adoption test passed in 75 seconds after `574edefcbf`. The test proxy
  refuses new batches for a stopped voter before forwarding. It still
  drops a real adoption reply after acceptance and requires the same
  certified finish after a cold restart.
- At `115d078829` the full offline
  [retirement suite](../../scripts/test_verify_key_retirement_evidence.py)
  passed 2,197 cases with CLI `ce010794a173` and library `2bc037f408e1`.
  Old key-only inventories must still cover retained catalog WAL and
  apply directories, recognized voter WALs and rotation directories.
  At `6e9d362b1b` the cross-provider checks also withhold clearance when
  collectors disagree about classical signature rejection on the same
  TLS connection. These checks use local evidence and fixtures.

### December 28 UTC caches and SQL values

- On macOS arm64 the stripped Debug serverless runtime suite passed 16
  tests. At `ef353f3059`, configuring a plaintext range cache on a
  protected node leaves its directory absent. A plaintext deployment
  with an explicit cache directory still exercises the disk cache.
- CLI `ce010794a173` passed the symmetric
  [pgcrypto wire comparison](../../zig/e2e/antfly/test_pgcrypto.py)
  against PostgreSQL 18.7 in 59 seconds. At `a98449fc80` the client keeps
  at most 32 cached statements during this matrix. Failed executions can
  leave named statements resident at the server after the driver drops
  the corresponding entries. The server retains its 64-statement limit.
  All 257 pgwire tests passed with the capacity diagnostic at `7dffcb1cfc`.
- The same CLI passed the [clustered managed range
  case](../../zig/e2e/antfly/test_managed_enrollment.py) on encrypted APFS
  in 696 seconds on the second development host. At `3f324ccffd` a
  statement-supplied public point can constrain a protected primary scan.
  The 256-row sparse join, leader failover, revoked decrypt grant, public
  access and spill cleanup passed. An earlier run on the first host lost
  its pgwire connection during the large self-join. The cause is unconfirmed.
- At `b521068fe8` the SQL command suite passed 67 tests. A finishing
  command can reload a matching concurrent lease renewal. The forced
  races cover delivered, acknowledged, absent and mismatched renewals.
  This checks the state transition independently of the wire rerun.
- At `da9c8942fb` the [standby vector
  case](../../zig/e2e/antfly/test_standby.py) passed in 469 seconds using
  CLI `ce010794a173` with one verified encrypted APFS remount. Both
  readers returned 200 for the allowed brief and its dependency report
  without disclosing chunks or vectors. The same bearer received 404,
  404 and 403 for the withdrawn row, report and hybrid query.
- At `343bd13c48` the portable backup targets passed 100 tests and the
  focused managed recovery run passed three. The native repository
  requires its signature policy during publication, pinned replay and
  materialization. The offline installer can compare a sealed digest
  before installing signatures without obtaining a restore handle.
  The architecture checks at `19c662c815` passed 265 tests and 1,029
  subtests. They inventory reviewed operations and do not establish
  complete information flow through arbitrary helper functions.
- At `480690a216`, the [rolling mixed-index
  test](../../zig/e2e/antfly/test_encrypted_mixed_rejoin.py) passed on both
  Raft and QuePaxa in 249 seconds with CLI `ce010794a173` on encrypted
  APFS. The test left torn and unrenamed journal writes on stopped voter 6,
  replaced both sources while it was down and required it in two cold majorities.
  Voters 4 and 5 rotated one at a time after rejoin. Each step verified
  the surviving and reopened ranks and all six envelopes per voter.
  The embedding request counters stayed fixed through the final remount.
  This complements the chained replacement and retained-copy checks above.

### December 28 UTC account recovery and catalog delegation

These are local macOS arm64 checks. The three stripped Debug servers
below are identified by SHA-256 prefix. Tests use disposable credentials.

| CLI | Evidence |
|---|---|
| `ce010794a173` | The [cold session and lost commit cases](../../zig/e2e/antfly/test_backup_restore.py) at `b8da726f7c` passed in 68 seconds. Both metadata quorums reopened the same account envelopes without bootstrap credentials. |
| `846c4b4a8bc1` | The [chained replacements](../../zig/e2e/antfly/test_backup_restore.py) passed on both backends in 692 seconds with the rolling checks at `480690a216`. Offline repository signing and the PostgreSQL 18.7 symmetric pgcrypto comparison passed in 100 seconds. |
| `f1fe2bfcedd1` | [Protected QuePaxa tenant replacement](../../zig/e2e/antfly/test_tenant_failover.py) at `38e4876443` passed in 58 seconds. Each data voter had applied the new probe before the stopped inventory. The catalog owner read used the scoped policy grant. Both contract suites passed all 148 tests, including denial for a caller with administrative access alone. |

An initial restart lost access to the account database because it inherited
the old metadata wrapping key. With `3a500ec39e` the offline rotator
looks for the account store next to the default replica root. A custom
layout needs its [actual account path](../operations/metadata-storage.md#include-the-account-store).
The seven inventory, rewrap and retirement suites passed 1,874 tests.
Rejection by both catalog keys cannot establish that the dedicated
account profile can recover the store.

The [managed lifecycle tests](../../scripts/test_managed_lifecycle.py)
passed all 473 cases with native library `7b6b93ed4534`, including
document and released plaintext column imports. At `46fca56c2c`,
resuming a lost first page checks the signed file reservation before
dispatch and binds the returned successor to it.

At `46ca57643a`, all 55 mounted QuePaxa tests passed. The successor
rejected a context command before observing the committed decoder
version. Observation preserved the existing assignment and log index.
The test build gave the compiler object a distinct name to set its
14 GiB memory reservation independently from the final executable.

CLI `f1fe2bfcedd1` passed three [released enrollment
checks](../../zig/e2e/antfly/test_released_enrollment_archive.py).
Dropping or changing the verifier in the response prevented the CLI from
confirming enrollment. The subsequent change at `6979d6d505` also keeps
the human reconciliation hint out of machine output.

One [signed restore](../../zig/e2e/antfly/test_managed_enrollment.py)
initially counted a lease and its in-progress renewal as separate owners.
With `833ac6eb1c` the Raft case passed in 154 seconds on `f1fe2bfcedd1`.
The observer waits up to two seconds for the exact temporary file to
disappear. An independent lease or an abandoned renewal still fails the
single-owner check.

The [metadata restart checks](../../zig/e2e/antfly/test_backup_restore.py)
and [tenant replacement](../../zig/e2e/antfly/test_tenant_failover.py)
then passed together on `f1fe2bfcedd1` in 136 seconds. They used the
Raft lost-commit, QuePaxa session and protected tenant fixtures. The
tenant report includes 51 live stores. Removing one of its three
independently keyed metadata account observations withheld clearance.
This fixture keeps the retired catalog copy separate from live account stores.

### December 28 UTC session limits, split visibility and retained files

The cluster results below used stripped Debug CLI `f1fe2bfcedd1` on
macOS arm64. The session, rotation and split fixtures used encrypted
APFS volumes. Each timing covers its named run.

| Check | Result |
|---|---|
| [Grant withdrawal](../../zig/e2e/antfly/test_remote_document_revocation.py) at `ed4100a5ea` | Raft and QuePaxa passed in 60 seconds. Each owner produced a 200 response for filtered and unfiltered ranked searches. Replacing the row policy or withdrawing the key before gateway release returned 403. Retrying with the withdrawn key returned 401. No hits, snippets, scores or bucket counts escaped. |
| [Cold session limits](../../zig/e2e/antfly/test_backup_restore.py) at `686ceeb854` | The QuePaxa expiry test passed in 194 seconds. The persistent client obtained a slot at 121.93 seconds and a fresh client at 186.19 seconds. Both continuity cases passed together in 408 seconds. The first successful Raft and QuePaxa admissions occurred on different voters from the original issuers. |
| Rolling catalog rotation | Both backends passed in 213 seconds. The three Raft cut positions were 314, 461 and 610. QuePaxa recorded 322, 516 and 710. Each returning voter had to catch up through its recorded position. |
| [Mixed index splits](../../zig/e2e/antfly/test_encrypted_mixed_split.py) | Both cold splits and both rejoin cases passed in 369 seconds. The [QuePaxa row grant case](../../zig/e2e/antfly/test_encrypted_split_access.py) passed separately in 159 seconds. An earlier run reported matching counts with an unhealthy voter. The health assertion remains required. |

The session test retries only explicit startup contention before SQL.
Earlier runs on the busier Mac included a failed admission, a startup
timeout, a startup rejection and a cancelled terminal rollback. The
successful rerun on the second Mac does not establish a latency bound
under contention. Neither probe replays an uncertain terminal command.

At `acf6016b24`, the stripped Debug storage DB test run completed all
71 build steps. Its seven test executables reported 6,042 passes,
19 skips and no leaks. At `801aa56ca0` five [snapshot and transport
tests](../../zig/pkg/antfly/src/replication/file_snapshot_artifact.zig)
passed, including a replacement during streaming. Each artifact holds
one open file until release. Cleanup checks the original generation and
still relies on exclusive ownership of the scratch directory between the
final check and unlink.

The [kind account changes](https://github.com/antflydb/antfly/blob/87e94cbc29c3d37da7959b454b13d1b5f02df142/scripts/kind_encrypted_voters.py) at
`be1935737d` passed 458 offline checks. The three-shard drill now
requires 54 envelopes including a separate account store on each of
six voters. Earlier live receipts cover the earlier layout. At
`259e4d4845`, 118 focused [staging tests](../../scripts/test_verify_retained_backup_keys.py)
passed, including interrupted publication with the original donor
payloads unavailable. These tests use a simulated native verifier.

### December 28 UTC proof inventory and activation

The [proof inventory](../../scripts/ci/proof_domains.json) contains 70
ML-DSA-87 contexts and 18 paired root signing and acceptance domains.
The [architecture checks](../../scripts/ci/test_zig_scratch_policy.py)
passed 266 tests and 1,029 subtests on macOS arm64. They cover proof
domains, activation floors, encrypted storage and scratch boundaries.
The release vectors cover the child and foreign-key families. Other
domains have implementation and policy checks. See the [released
plaintext upgrades](#december-28-utc-released-plaintext-upgrades-and-managed-joins)
and [signed fixtures](#december-28-utc-fixed-storage-envelopes-and-released-proof-checks).

All 11 [verifier archive tests](../../zig/e2e/antfly/test_checkpoint_verifier_archive.py)
passed in 11.94 seconds with stripped Debug CLI `9d1873df6caa`. The
new test at `309b90a37e` constructs two valid checkpoints with identical
public verifier rows before and after activation. Each recovered with
its own archive. Substituting the other archive failed in both directions.
Headers with either adjacent unpublished version also failed.

### December 28 UTC enrollment, joins and recovery gates

The following packaged runs used stripped Debug CLI `9d1873df6caa` on
macOS arm64. Each encrypted volume run used a disposable APFS filesystem.

- At `289573feb6`, the [managed range case](../../zig/e2e/antfly/test_managed_enrollment.py)
  passed in 713 seconds. It exercised public text ranges in managed and
  mixed joins, a 256-row sparse join, failover, loss of decrypt access,
  public reads and spill cleanup. The filtered SQL target passed all 58
  steps with 151 tests.
- The [Raft relational merge](../../zig/e2e/antfly/test_backup_restore.py)
  with five data voters and protected transfer passed in 49 seconds on
  a fresh cluster. The previous run stopped after a transaction of
  unknown outcome. The rerun did not replay that transaction.
- The Raft frozen generation and QuePaxa lost commit response cases
  passed together in 207 seconds. The QuePaxa receipt identified voter
  2 as issuer, voter 1 as successor and six verified directories.
- The SQL verifier restart and crash case passed in isolation in 38
  seconds. A previous grouped run lost an unlogged row after a second
  graceful stop. That intermittent result still needs investigation.

At `4b93537094`, 11 local suites passed 4,485 tests in 962 seconds
with CLI `846c4b4a8bc1` and library `7b6b93ed4534`. The [voter rotation
checks](../../scripts/test_rewrap_stopped_voter.py) cover shared and
independent account keys. Omitting a required account store prevents
clearance. All 586 [rolling recovery tests](../../scripts/test_rolling_recovery.py)
passed at `64a3e13701`. Two tests interrupted retirement immediately
before unlink or after the unlink reply was lost. With an operator-supplied
quorum gate, loss of the outgoing majority blocked both retries. Restoring
the majority let the operation finish with one removal per file.

### December 28 UTC remounted accounts and buffered joins

At `a3f3ecd8eb`, the [local runner](../../scripts/recovery/local_transport.py)
verified the following cases with stripped Debug CLI `9d1873df6caa` on
macOS arm64. The volume cases used APFS. All 997 runner tests passed.

| Selection | Observation |
|---|---|
| [Data account rotation](../../zig/e2e/antfly/test_data_auth_rotation.py) | Raft and QuePaxa passed in 85 seconds. On each backend, voter 4 used the primary key, voter 5 used the metadata fallback and voter 6 used a separate account key. After the rotation, all six processes stopped and the volume was detached. All 12 data envelopes matched after remount and fresh writes succeeded without the old primary key path or the bootstrap password. |
| [Peer recovery](../../zig/e2e/antfly/test_post_quantum_ingress.py) | Both Raft cases passed together in 125 seconds. QuePaxa cold and rolling recovery passed separately in 73 and 105 seconds. Each report covered one remount and 54 Raft or 30 QuePaxa directories, including all six account stores. The rolling case read a new row through each returning gateway and checked the negotiated group on its replaced control listener. |
| [Signed native manifests](../../zig/e2e/antfly/test_hosted_backup_signers.py) | Data and metadata recovery passed in 545 seconds. The metadata process exited after renaming the reference directory. With donor payloads offline, recovery rejected unrelated keys, then authenticated both installed generations before removing the marker. The fixture used the packaged verifier and a local repository. |

At `f8534bf326`, the [buffered join](../../zig/e2e/antfly/test_context_sources_auth.py)
tests passed on both encrypted consensus backends with the same CLI.
Narrowing the left input by a column absent from the projection withheld
the pending page with HTTP 403. The same credential saw 80 rows before
the change, 72 on a fresh request and 80 after regrant. The independent
control reader retained all rows. Withdrawing the key during another
request withheld the response and the next attempt returned HTTP 401.

### December 28 UTC restart approval and retained storage

The following checks used disposable macOS arm64 stores. CLI and library
identifiers are prefixes of the SHA-256 digests of stripped Debug builds.

- At `dffa4958f9` a restart decision can survive a moving QuePaxa apply
  cursor. The operator gets a fresh roster, keyrings, placement and mounted
  checkpoint on each confirmation. The original file and selector pins,
  approved inputs, progress and prefix checks still apply. Two more
  confirmations are allowed. Continued movement, withdrawn approval or
  changed membership stops the restart. The rolling, checkpoint and
  retirement selection passed 1,231 tests in 188 seconds. The encrypted
  [mixed cold volume loss case](../../zig/e2e/antfly/test_backup_restore.py)
  on `9d1873df6caa` passed in 409 seconds after an earlier run stopped
  because a mounted cursor changed.
- The [common voter journal](../../zig/pkg/antfly/src/storage/replica_protection.zig)
  checks enrollment and writer access for both consensus backends. The
  backend still owns log ordering and snapshot installation. At
  `874ec78fe9` the [inventory reader](../../scripts/recovery/replica_envelopes.py)
  uses the physical mount to classify staged journals and primaries,
  including retained copies. The frozen, Raft snapshot and QuePaxa
  inventory suites passed 654 tests.
- At `b14fd95e0c` sealed vector generations include the shared
  `vector-blocks/CURRENT` pointer. At `73ea326a28` the [mounted vector
  fixture](../../scripts/test_collect_vector_inventory.py) retained generation
  2 during a live drop, document replacement and rebuild to generation 4.
  A stale inventory failed validation. The new cold query returned the
  replacement, and the frozen copy still required its key. All 268 vector
  inventory tests passed in 34 seconds with library `8b38c014cf08`. This
  scenario replaces the source document before recreating the index.
- At `0a75f7691d` both [lost publication cases](../../scripts/test_managed_lifecycle.py)
  passed in 43 seconds with CLI `9d1873df6caa` and library `8b38c014cf08`.
  Both resumed bounded migration and rotation, verified and reclaimed the
  file predecessor after rewrap, then reopened with only the successor
  field and file keys. The directory uses a separate keyring. These
  checks cover local key removal. A provider retirement decision also
  requires reconciliation of every retained external copy.

### December 28 UTC remote requests and SQL shutdown

On `9d1873df6caa` both [remote reader tests](../../zig/e2e/antfly/test_remote_document_revocation.py)
passed in 128 seconds at `8996ae9b5f`. The same bearer forced a filtered
owner request when a row grant narrowed and returned to the ordinary path
after regrant. At `785d0e935c` the [report verifier](../../scripts/recovery/local_transport.py)
rejects duplicate, nested or misplaced peer and grant receipts even when
the expected cases also have complete evidence. Its 1,008 tests passed
in 19 seconds.

With the changes through `1b2a2005b1`, 20 runtime cases passed in 96
build steps and 11 native SQL lifetime tests passed in 73 steps. The
[checkpoint verifier archive](../../zig/e2e/antfly/test_checkpoint_verifier_archive.py)
focus passed all 19 cases on `2768f24dc149` in 66 seconds. That includes
the SQL enrollment case with two graceful stops and a crash. A clean
rerun alone cannot establish the cause of the earlier missing row. A
subsequent isolated run observed a refused connection on the first
post-crash read. Both pre-crash image checks passed in that run.

### December 28 UTC merged catalog, encrypted membership and cold reads

The [main merge](https://github.com/antflydb/antfly/commit/0c76603006)
includes `febf5f8972`. Guarded vector writes, model rotation and ordered
repair use separate capability bits. An admission that needs several
features asks every voter for the combined set. The storage test manifest
includes ordered asset submissions at `a96c6ce643`.

| Stripped Debug on macOS arm64 | Evidence |
|---|---|
| CLI `2768f24dc149` before the merge | The [managed range case](../../zig/e2e/antfly/test_managed_enrollment.py) passed in 713 seconds. All four [tenant transfers](../../zig/e2e/antfly/test_tenant_failover.py) checked destination grant epochs on each ingress and passed in 367 seconds. |
| Same CLI, selected [replica recovery cases](../../zig/e2e/antfly/test_backup_restore.py) | Eight generated or chunked replacements, four generated or chunked volume losses, two LEANN volume losses, two session expiry cases and two chained document replacements passed across Raft and QuePaxa. The two [direct merge cases](../../zig/e2e/antfly/test_encrypted_direct_merge.py) also passed. |
| CLI `df96ddab9f53` after the merge | The [SQL enrollment case](../../zig/e2e/antfly/test_sql_boot_enrollment.py) passed four isolated runs and again during the 19-case checkpoint verifier run. It checks the native shutdown result as well as the rows after a second clean stop and a crash. The [symmetric pgcrypto comparison](../../zig/e2e/antfly/test_pgcrypto.py) passed against PostgreSQL 18.7 in 44 seconds, including encoding aliases and invalid names. |
| Library `85bcb9494b0d` and CLI `df96ddab9f53` | The six [encrypted vector tests](../../py/packages/embedded/tests/test_directory_vector_wal_encryption.py) and all 268 [vector inventory tests](../../scripts/test_collect_vector_inventory.py) passed at `69c165ae02`. During identical-name recreation, an existing reader saw its original row and the independently keyed archive kept its own row and unchanged envelope. The writer and a fresh reader saw both current rows. |

The CLI and library built together in 105 steps. The linker warned that
the Debug library exceeded the compact unwind table's frame size limit.
All 176 public exports passed the boundary check. The new build includes
the [SQL owner recovery change](https://github.com/antflydb/antfly/commit/3265bd2d1f).
The repeated reads above cover the previously failing sequence. They do
not establish a failure rate for other shutdown timings.

An encrypted issuer can create a job directory on a voter after initial
enrollment. At `9496d02912` the [retained inventory](../../scripts/recovery/retained_inventory.py)
ties that directory to its data session or catalog projection, including
its recovery profile. Removing an entire volume returns a structured
`unverified` audit. Remounting a different directory during the audit
cannot turn that result into permission to retire a key. Rotation still
requires a mounted store. The inventory and stopped rotation selection
passed 1,768 tests, followed by 11 targeted missing and replaced mount
cases including table-only and journal-only configurations.

### December 28 UTC split recovery, protected jobs and peer TLS

- Before `ad4c3c9ac6`, an old admission or target timer could clear a
  split repair even while the parent retained two physical vectors for
  one committed source. A second check could also preserve a queryable
  prefix instead of finishing a proved replacement. The [storage
  checks](../../zig/pkg/antfly-embedded/src/storage/db/db.zig) now cover
  interrupted activation, delayed discovery, a second cut with no
  surviving vectors and a change of work owner. The DB and enrichment
  selection passed 68 test executions across five runners in 82 build
  steps. Some cases run on more than one runner.
- On `df96ddab9f53`, the two [mixed split reruns](../../zig/e2e/antfly/test_encrypted_mixed_split.py)
  that previously showed excess physical vectors passed in 176 seconds.
  These used the initial repair change. The checks for an all-skipped
  second cut and a pending activation were added later.
- At `44be0a8bff` all four Raft and QuePaxa document and relational
  [volume loss cases](../../zig/e2e/antfly/test_backup_restore.py)
  passed in 413 seconds on encrypted APFS. A recovered voter can serve
  rows before its sparse WAL control is published. The drill waits for
  the outgoing voter's controls before killing it. The stopped audit
  still authenticates every file and committed length.
- At `be7e9de228` the [issuer](../../zig/pkg/antfly/src/api/artifact_reprocess_jobs.zig)
  and model rotation runners passed 42 test executions. A new voter
  defers allocation until first use. A voter with a job directory must
  reopen the existing store and check its owner, records and next job
  ID before serving. Another 14 tests covered hosted catalog keys,
  remote mutation delivery, delegation, retirement and SQL boot proofs.
  The architecture suite passed 268 tests in 137 seconds.
- On `df96ddab9f53`, [hierarchy and vector authorization](../../zig/e2e/antfly/test_context_sources_auth.py)
  passed all three prior failures, including one and three shards.
  The six [peer TLS cases](../../zig/e2e/antfly/test_post_quantum_ingress.py)
  passed in 418 seconds on loopback. This covers local Raft and QuePaxa
  processes. Hosted client, proxy, provider and KMS evidence is separate.

### December 28 UTC WAL controls and membership

- At `cdaa4122e9` the [vector and posting WAL tests](../../zig/pkg/antfly-embedded/src/storage/db/catalog/index_manager.zig)
  and vector block store runner passed 114 test executions on macOS
  arm64. Four opt-in benchmarks and one Linux-only extent test skipped.
  After two unchanged observations the writer authenticates the active
  WAL outside the apply locks. It rechecks the generation, owner, receipt
  and file length before advancing the published length in `CURRENT`.
  A superseding write, a busy split or a checkpoint can defer publication.
  This does not commit an index revision or change a retained snapshot.
- The architecture check caught direct access to the index key owner.
  At `cc1f1eb962` maintenance asks the mounted policy whether index WALs
  are protected. All 44 storage policy tests and the full 269-test
  [architecture suite](../../scripts/ci/test_zig_scratch_policy.py) passed.
- At `e0836e6a40` the stripped Debug runtime run passed 11 tests,
  including a switch between standby publishers and reader requirements
  for guarded vector writes. The QuePaxa admission and HTTP runners
  passed all 49 build steps. [Raft and QuePaxa](../../zig/pkg/antfly/src/data/runtime.zig)
  consult the active publisher before proposing a new journal format.
  Replaying an existing entry is independent of current slot membership.
- The two-shard Raft outage initially failed on all four disks. The
  [drill](../../zig/bench/consensus/rotation_evidence.py) had listed
  the directory keys without the session, consensus and apply WAL
  controls. At `e013ed7af0` the collector pins those controls on both
  live and retained disks. All 37 offline tests passed. All four
  [replacement cases](../../zig/e2e/antfly/test_backup_restore.py)
  passed together in 164 seconds. The same stripped Debug CLI
  `df96ddab9f53` passed offline voter catch-up with three and five
  voters and the tenant document withdrawal in 201 seconds.

### December 28 UTC local Kubernetes recovery

The [volume drill](https://github.com/antflydb/antfly/blob/87e94cbc29c3d37da7959b454b13d1b5f02df142/scripts/kind_encrypted_volumes.py) ran on a
disposable three-node kind cluster with three catalog voters, three
data voters and three shards. The Linux arm64 CLI
`4d1e80c9bd94` predates the merge of `febf5f8972`. The first
attempt ended at an HTTP 503 on the first write. After the admission
handling change at `ce96e48932` the next run passed in 1,274 seconds.
It did not observe another rejection, so it does not identify the
cause of that 503.

The drill recorded 42 data and six catalog directory rotations, opened
each data voter in isolation, replaced all six volumes and verified 54
restored envelopes. Three writes succeeded after restore. The
[report verifier](https://github.com/antflydb/antfly/blob/87e94cbc29c3d37da7959b454b13d1b5f02df142/scripts/recovery/kind.py) accepted the
volume report `8d9a5b1f706a` and the 55-second Lite report
`fb676e4eca18` with independently pinned digests. A second replay
with the shared evidence window produced identical results. These
reports qualify local recovery only. Hosted GCP volumes, recovery
identities and network connections require their own evidence.

### December 28 UTC index protection and retained generations

The local audit covers the storage constructors and physical formats
registered on this branch. [The architecture suite](../../scripts/ci/test_zig_scratch_policy.py)
checks mounted index children, private scratch runs and additions to
checkpoint or retention paths. The following runs supplement that
source review.

| Fixture | Result and scope |
|---|---|
| [Cold storage](../../zig/pkg/antfly/build/tests.zig) at `54447103f0` | All 75 tests passed on Linux arm64 under Docker with networking disabled. A separate four-test run required zero skips. It covered reserved extents beyond physical EOF, torn active suffixes and authenticated idle WAL publication for vector and posting stores. The stripped Debug runner SHA-256 starts with `a3e68b7a2942`. |
| [Embedded directories](../../py/packages/embedded/tests) on macOS arm64 | All 33 vector WAL, LEANN, sparse and graph encryption tests passed with stripped Debug library `615bd4790519`. The matching CLI `f0f46c6d7e81` and library passed 268 [physical inventory tests](../../scripts/test_collect_vector_inventory.py). |
| [Retained secondary generations](../../scripts/test_verify_key_retirement_evidence.py) at `929186f7df` | Three tests covered an active table, a restore stage and a frozen archive. A repair shadow with the same segment number required its own dependency. Dropping its entry from both exports blocked mounted and detached verification, even with updated document digests. These tests simulate the native receipts. |
| [Evidence windows](../../scripts/recovery/evidence.py) at `e48b24389a` | The offline kind, Google Cloud, AWS, transport and retirement suites passed 4,396 tests and 323 subtests. The full operation must fit the evidence window. Freshness starts at the earliest observation, including for transport receipts. |

An inventory proves coverage only within its declared roots. Cloud
copies and operator-retained volumes require separate reconciliation
before retiring keys.

### December 28 UTC protected SQL and byte values

The [planner](../../zig/pkg/antfly-embedded/src/sql/index_access.zig)
at `8785c678ce` can restrict a join scan for up to 256 equality
alternatives on the same public text column. It still evaluates the
original expression. A different alias, an unsuitable type or a larger
disjunction leaves the full scan in place. The focused SQL tests
covered cancellation, bounded planning memory and outer joins.

With `b3420fcf0d`, all 70 pgcrypto and 35 managed projection tests
passed. The [wire test](../../zig/e2e/antfly/test_pgcrypto.py)
on `f0f46c6d7e81` passed against a temporary PostgreSQL 18.7 server
in 45 seconds. The [supported byte functions](../reference/sql-cryptography.md)
include `get_bit`, `set_bit` and `bit_count` on `bytea`.
PostgreSQL bit-string overloads are outside this subset.

### December 28 UTC workflow admission and restore takeover

The packaged server `f0f46c6d7e81` failed twice at encrypted QuePaxa
catalog startup. A missing workflow directory surfaced as
`MessageOversize` because the API and host archives assign different
numbers to Zig errors. [API ABI 61](../../zig/pkg/antfly/src/api/kernel_abi.zig)
imports the session mount's own I/O executor and translates its errors
for the lifetime of the server. A new issuer can still start lazily.
An existing directory must pass admission with creation disabled.
All 12 `api-kernel-abi-test` cases passed in stripped Debug, including
the receiver lifetime check with a session mount and no backend runtime.

Both stripped Debug CLIs `df96ddab9f53` and `b3169a1dd208` passed the
[restore takeover and drain case](../../zig/e2e/antfly/test_backup_restore.py)
on encrypted APFS in 51 and 54 seconds respectively. The latter includes
the I/O fix. The second worker completed attempt 2. The audit verified
42 protected directories and all nine placements across three ranges.
After voters 7, 8 and 9 replaced 4, 5 and 6, only 8 and 9 reopened.
Both reported the same four rows and replay receipt across the restart.
A conflicting request returned 409 and a fresh write produced a fifth row
on both successors.

The local recovery runner checks the placement sequence, receipt and
cold row digests together. At `02b7ae342e`, all 18 focused startup,
deadline and reassignment checks passed. They include a suspended or
superseded successor during the final status read. A change of session
owner consumes the original connection deadline.

### December 28 UTC remote grants and joined answers

The full [remote document suite](../../zig/e2e/antfly/test_remote_document_revocation.py)
passed on Raft and QuePaxa in 70 seconds with `b3169a1dd208`. A nonvoting
gateway withheld a completed two-hit owner reply after the row filter
changed. The same bearer fetched the one permitted row, its highlights
and its single bucket. Restoring the filter restored both hits.

With `df96ddab9f53` on macOS arm64, all 42 Raft cases and 32 of the
original 33 QuePaxa cases passed in the [derived access suite](../../zig/e2e/antfly/test_context_sources_auth.py).
Both exercised a change to the right side of a join while the generator
was running. Neither JSON nor streaming retrieval released the obsolete
answer. A permitted point read of a public embedding on QuePaxa returned
504. That case passed in 122 seconds on `b3169a1dd208` with the same
deadline. This rerun does not establish a latency bound.
