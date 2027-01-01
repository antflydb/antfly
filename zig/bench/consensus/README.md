# Single-shard consensus experiment

From `zig/`, run `zig build shard-consensus-bench -Doptimize=ReleaseSafe`.
The target prints a CSV table and runs the ownership, agreement and replay checks.

## Recording results

Keep raw JSON and JSONL runs in the ignored `zig/bench/consensus/results/`
directory or attach them to the CI run. For a release baseline, record the
command, source revision, executable digest, host, durability settings and
summary here. Link to a retained artifact for the trial data. Historical
links below point to the files as merged in [PR #2102](https://github.com/antflydb/antfly/pull/2102).

## QuePaxa qualification evidence

Raft and QuePaxa are separate deployment choices. Neither supports
switching an existing cluster or restore to the other backend.
The isolated `experimental-native-return-http-test` step preserves
development fixtures outside the `quepaxa-http-test` release checks.

These macOS arm64 runs provide a baseline for follow-up work. Raft remains
the default. See the [production qualification notes](../../lib/quepaxa/README.md#production-qualification)
for workload details and remaining release checks.

| Evidence | What the run established | Scope |
| --- | --- | --- |
| [Public API and recovery](https://github.com/antflydb/antfly/blob/d27f72234f7c4fce1e6a865ce02961a3e2b32918/zig/bench/consensus/results/hosted-public-matrix-2026-12-24-137-debug-macos-arm64.json) | Both engines passed the same 137 workflows on December 24. | Stripped Debug builds |
| [Rolling restarts](#rolling-restarts-of-the-distributed-servers) | Each build passed 34 cases, including four rolling upgrades. | Development builds within the first release series |
| [Disk exhaustion](#a-full-disk-on-a-data-voter) | Both engines recovered acknowledged data after the table store filled. QuePaxa also recovered from data WAL and catalog exhaustion. | Capacity-limited APFS images |
| [Matched release comparison](#matched-release-trials-on-january-1) | All 28 trials on both engines passed cold verification, including the shared counter and concurrent catalog changes during failover. | Two rounds per workload on a shared host |
| [Mixed writes and cold recovery](#mixed-writes-and-cold-recovery-on-a-shared-macos-arm64-host-december-24) | All 24 paired benchmark trials passed cold verification. | Shared host performance measurements need an isolated rerun. |

In a [matched comparison](hosted_failover_comparison.py), both engines run
with `sync_level=write` and `consistency=read_index`. Each timed phase
records the request settings in `write_sync_level` and `read_consistency`.
The verifier rejects a trial if either field is missing or differs from
the required setting. Cold quorum reads independently check the outcomes.

The harness reports two
client-visible measures of interruption. Resume time starts at the fault
and ends with the first successful request dispatched after it. The longest
acknowledgement gap measures the largest interval between consecutive
successful replies over the entire trial, including requests already in
flight. Data and catalog operations have separate timelines. Only confirmed
catalog receipts contribute. A stream with fewer than two confirmations has
no measurable gap. Neither metric measures the internal quorum commit time.

For public voter loss, the verifier accounts for every write attempt in
flight at the fault. Each attempt must have a confirmed reply, an explicit
rejection before admission, or an unknown outcome. Only explicit rejections
permit a retry. The report counts unknown outcomes on fresh survivor
requests separately in `post_crash_dispatched_unacknowledged`. Cold reads
distinguish keys first found after restart (`unacknowledged_first_seen_cold`)
from keys still absent (`unacknowledged_absent_cold`). Absence alone does
not establish that retrying a write is safe.

Each matched report also includes `catalog_totals` for profiles that issue
catalog DDL. Use `trials_with_retries` to find the corresponding trial logs.
The totals separate dispatch failures, pre-admission retries by reason,
commits recovered by receipt and unconfirmed operations. One operation
may need more than one retry. Inspect these counts alongside the median
of trial p99s, which can hide an isolated interruption.

### Rolling restart with coordinated split admission

On December 26, both Raft and QuePaxa passed the two
[rolling restart scenarios](../../e2e/antfly/test_replication_recovery.py)
on macOS arm64 in 131.59 seconds overall. The stripped ReleaseFast
executables had these SHA-256 digests.

| Build | SHA-256 |
| --- | --- |
| Earlier development build | `bba98aef957592a2236f1fe238c5775d64336f88e46c16a387f07b4a17eab7ad` |
| Candidate with production changes through `39951a0cd8` | `b21e62c8e59b81c82d61aa0e867c46e285225b95837ed04aff5539ae0252c799` |

Each scenario replaced three metadata and three data voters in sequence,
then reopened cold majorities and verified the catalog receipts, rows,
deletion and full-text postings. Each cell below gives the **maximum**
time in milliseconds from stopping one voter to the next acknowledged
batch across three stops for that role. These are observations on one
shared host during development of the first QuePaxa release.

| Workload | Raft metadata | Raft data | QuePaxa metadata | QuePaxa data |
| --- | ---: | ---: | ---: | ---: |
| Live writes | 3866.5 | 5576.2 | 68.3 | 63.2 |
| Index backlog | 4250.5 | 3229.4 | 64.7 | 47.5 |

Run from `zig/` with distinct combined executables named `antfly`.

```sh
ANTFLY_BIN="$PWD/zig-out/bin/release-1459/antfly" \
ANTFLY_E2E_ROLLING_TARGET_BIN="$PWD/zig-out/bin/release-1506/antfly" \
ANTFLY_E2E_QUEPAXA=1 e2e/antfly/.venv/bin/python -m pytest \
  -o junit_family=xunit1 --junitxml=.zig-cache/rolling1516.xml \
  e2e/antfly/test_replication_recovery.py -k rolling_restarts
```

### Matched release trials on January 1

All [28 trials](results/hosted-matched-2027-01-01-release-macos-arm64.jsonl) passed
cold recovery on the shared macOS arm64 host. With 16 clients updating one
counter, QuePaxa completed 1,070 and 862 mixed operations/s. Raft completed
173 and 187. QuePaxa used more peak memory in all seven workloads and had
higher read p99s on separate counters, concurrent DDL and metadata loss
with one DDL client. Host utilization ranged from 59.3% to 96.6%. With
two samples per configuration and unrelated load, the rates describe
this run only.

Both roles ran the same stripped ReleaseFast binary from
[`28185093af`](https://github.com/antflydb/antfly/tree/28185093af8e5de43b72e1e20fe0eda17f5c3f7f)
with local inference disabled and append sync tracing off. The binary's
SHA-256 was `471e5516c8b9086a318522b7eff6aa7802737a984d55307c8e235bf35af7897f`.
Each trial started three metadata and three data voters on one engine.
The [driver](hosted_failover_comparison.py) used the default full-text
index, `write` acknowledgements, `read_index` reads and a write admission
limit of 32. Raft ran first in round one and QuePaxa in round two. Every
trial had a 65-second cooldown before setup.

Each client ran 75 update/read pairs. Row lifecycle added an insert, read,
delete and absence check per pair. One catalog client created 16 sequences
or four concurrent clients created 64. In the data voter crash case,
clients instead inserted distinct documents during failover and read
them back. That row reports acknowledged inserts/s and insert p99.
Other rows report all data operations/s and update p99. The read p99
covers strong reads. Creates/s measures only catalog work.

R1 and R2 are individual rates. Remaining performance columns show the
median of two trial statistics, including the per-trial p99s. CPU is
sampled voter CPU time in seconds. Peak is the simultaneous voter RSS.
Disk counts allocated blocks retained after shutdown in MiB. Busy
includes the rest of the host.

| Workload | Engine | Data/s R1 | Data/s R2 | Write p99 ms | Read p99 ms | Creates/s | Create p99 ms | CPU s | Peak MiB | Disk MiB | Busy % |
| --- | --- | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: |
| Separate counters | Raft | 219.6 | 186.4 | 816.2 | 49.0 | 73.5 | 37.3 | 46.9 | 1416.0 | 40.3 | 93.8 |
| Separate counters | QuePaxa | 659.5 | 1015.1 | 67.8 | 141.6 | 160.4 | 15.0 | 11.2 | 1862.1 | 18.2 | 81.1 |
| Row lifecycle | Raft | 183.1 | 160.3 | 3232.1 | 80.8 | 63.9 | 40.9 | 126.9 | 1626.9 | 62.4 | 73.6 |
| Row lifecycle | QuePaxa | 975.9 | 649.0 | 64.5 | 45.7 | 100.3 | 23.0 | 33.0 | 1988.5 | 40.5 | 89.4 |
| Shared counter | Raft | 172.6 | 186.7 | 1410.2 | 46.4 | 89.9 | 21.4 | 49.4 | 1442.7 | 45.2 | 71.5 |
| Shared counter | QuePaxa | 1070.4 | 861.8 | 57.7 | 33.8 | 150.1 | 17.0 | 11.0 | 1956.1 | 17.7 | 80.1 |
| Concurrent DDL | Raft | 270.2 | 266.6 | 666.0 | 41.4 | 204.1 | 58.5 | 43.5 | 1433.4 | 40.6 | 84.3 |
| Concurrent DDL | QuePaxa | 914.7 | 739.9 | 199.8 | 47.8 | 204.3 | 72.4 | 11.8 | 1888.1 | 18.8 | 86.1 |
| Metadata voter stopped | Raft | 186.1 | 180.9 | 4162.7 | 32.0 | 3.7 | 4198.7 | 39.8 | 1277.7 | 40.7 | 74.1 |
| Metadata voter stopped | QuePaxa | 753.6 | 810.0 | 79.8 | 52.1 | 109.8 | 17.5 | 11.5 | 1605.0 | 18.1 | 83.0 |
| DDL, metadata voter stopped | Raft | 186.7 | 173.9 | 2948.2 | 48.5 | 14.8 | 4070.7 | 40.5 | 1274.3 | 40.0 | 78.2 |
| DDL, metadata voter stopped | QuePaxa | 739.9 | 626.7 | 222.7 | 43.7 | 163.0 | 86.9 | 12.3 | 1734.3 | 18.8 | 83.7 |
| Data voter stopped | Raft | 134.2 | 109.2 | 221.2 | 4174.2 | — | — | 26.3 | 1313.4 | 28.3 | 67.8 |
| Data voter stopped | QuePaxa | 292.4 | 395.1 | 140.2 | 41.8 | — | — | 11.2 | 1666.9 | 14.3 | 80.5 |

| Workload | Engine | Insert p99 ms | Read after insert p99 ms | Delete p99 ms | Read after delete p99 ms | Longest write gap ms |
| --- | --- | ---: | ---: | ---: | ---: | ---: |
| Row lifecycle | Raft | 238.1 | 83.1 | 231.3 | 75.4 | 1493.6 |
| Row lifecycle | QuePaxa | 63.7 | 41.9 | 56.8 | 41.8 | 90.8 |

Gaps measure the longest interval between acknowledgements. New write
and new DDL measure elapsed time from voter loss to the first success
dispatched after the fault. A completion already in flight can shorten
the gap without proving fresh work was admitted. Unconfirmed DDL counts
both rounds.

| Workload | Engine | Write gap ms | New write ms | DDL gap ms | New DDL ms | Unconfirmed DDL |
| --- | --- | ---: | ---: | ---: | ---: | ---: |
| Metadata voter stopped | Raft | 4053.4 | 4106.8 | 4210.4 | 4207.0 | 0 |
| Metadata voter stopped | QuePaxa | 99.7 | 58.9 | 21.4 | 19.9 | 0 |
| DDL, metadata voter stopped | Raft | 4023.4 | 4125.9 | 4028.1 | 4043.5 | 0 |
| DDL, metadata voter stopped | QuePaxa | 76.4 | 283.9 | 38.8 | 57.3 | 0 |
| Data voter stopped | Raft | 4285.3 | 4285.2 | — | — | — |
| Data voter stopped | QuePaxa | 142.3 | 22.8 | — | — | — |

Cold majorities verified 28,800 increments and 768 catalog receipts
across both engines. In the four data voter crashes, cold verification
found all 4,776 acknowledged documents. Of 24 inserts with unknown
outcomes at the fault, one was present after restart. A missing reply
cannot authorize an unguarded replay. During the second Raft crash,
12 strong read attempts retried after storage became unavailable.

| Fault | Engine | In flight | Rejected in flight | Unknown in flight | Unconfirmed after dispatch on survivor | Confirmed and recovered | Unconfirmed found cold | Unconfirmed absent cold |
| --- | --- | ---: | ---: | ---: | ---: | ---: | ---: | ---: |
| Data voter stopped | Raft | 18 | 0 | 18 | 0 | 2382 | 1 | 17 |
| Data voter stopped | QuePaxa | 10 | 0 | 6 | 0 | 2394 | 0 | 6 |

The [archive verifier](archive_hosted_comparison.py) replays the live
checks and regenerates the aggregate statistics. It checks both trial
orders, executable identity, workload arguments, voter counts, storage
measurements and cold results. To inspect the recorded evidence from
the `zig` directory, run this command with Python 3.11 or newer.

```sh
python3 bench/consensus/archive_hosted_comparison.py \
  bench/consensus/results/hosted-matched-2027-01-01-release-macos-arm64.jsonl
```

For a fresh comparison, use an unused output directory and a single
combined server executable for both roles. The export compares each raw
trial log with the report and verifies the executable digest before
writing the portable archive.

```sh
uv run --offline --no-project --with psutil --with pytest python -u \
  bench/consensus/hosted_failover_comparison.py zig-out/bin/antfly \
  bench/consensus/results/matched-run --cooldown-seconds 65 --rounds 2 --pairs-per-client 75
python3 bench/consensus/archive_hosted_comparison.py \
  bench/consensus/results/matched-run.jsonl \
  --from-comparison bench/consensus/results/matched-run \
  --binary zig-out/bin/antfly --commit "$(git rev-parse HEAD)"
```

### Matched release trials on December 26

The [rolling restart candidate](#rolling-restart-with-coordinated-split-admission)
passed all 24 trials on the shared macOS arm64 host using the harness at
`fea045e340`. Each trial used the same engine for metadata and data, three
voters per role, default durability, default full-text indexing and strong
ReadIndex reads. The [driver](hosted_failover_comparison.py) used 16 clients,
75 pairs per client and write admission limited to 32. The contended case
verified one counter shared by all writers. Round one ran Raft first and
round two ran QuePaxa first.

QuePaxa led the contended workload by 34% and 32% and resumed writes sooner
in each fault profile. Its median peak RSS was higher in every profile.
Steady throughput and concurrent catalog creation changed leaders across
rounds. Host utilization ranged from 65.3% to 99.7%. These samples do
not establish an isolated throughput advantage. A separate Raft trial
overlapped cache cleanup and logged WAL append delays over one second.
That run stopped before the first pair completed. Both rounds below
started after cleanup finished.

```sh
cd zig
uv run --offline --no-project --with psutil --with pytest python -u \
  bench/consensus/hosted_failover_comparison.py zig-out/bin/release-1506/antfly \
  bench/consensus/results/paired-1519 --cooldown-seconds 65 --rounds 2 --pairs-per-client 75
```

Rates show round one / round two in mixed operations per second, except
`public_voter_crash`, which counts acknowledged inserts per second. Other
cells give the median of two trial statistics, including the per-trial
p99s. Gap measures the longest interval between write acknowledgements.
Resume measures the first acknowledgement of a new write after the fault.
CPU time, peak RSS and sampled disk writes cover the six voters. Host
utilization includes unrelated activity.

| Profile | Engine | Rate 1 / 2 | Write p99 ms | GET p99 ms | Gap ms | Resume ms | CPU s | RSS MiB | Disk MiB | Host busy % |
| --- | --- | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: |
| steady | Raft | 314.2 / 695.7 | 73.3 | 158.5 | 42.1 | — | 29.1 | 1178.9 | 299.3 | 89.7 |
| steady | QuePaxa | 200.9 / 854.5 | 117.4 | 123.2 | 91.9 | — | 28.2 | 1708.6 | 145.6 | 86.6 |
| contended | Raft | 521.3 / 717.0 | 57.4 | 141.2 | 47.8 | — | 22.1 | 1552.8 | 315.9 | 90.3 |
| contended | QuePaxa | 696.8 / 947.7 | 47.8 | 60.0 | 50.4 | — | 15.4 | 1656.3 | 117.3 | 91.2 |
| catalog_concurrent | Raft | 527.8 / 500.9 | 127.9 | 167.0 | 63.6 | — | 22.0 | 1217.2 | 301.2 | 95.8 |
| catalog_concurrent | QuePaxa | 631.1 / 539.3 | 184.4 | 70.2 | 82.1 | — | 18.8 | 2173.9 | 138.1 | 94.6 |
| metadata_crash | Raft | 300.1 / 329.6 | 95.4 | 1340.4 | 3071.6 | 3455.0 | 21.1 | 1438.6 | 296.1 | 71.9 |
| metadata_crash | QuePaxa | 1130.7 / 714.5 | 47.9 | 45.8 | 39.1 | 58.9 | 13.3 | 2018.8 | 108.8 | 85.4 |
| catalog_concurrent_crash | Raft | 307.2 / 298.7 | 1857.1 | 151.5 | 3842.8 | 3875.6 | 21.5 | 1361.5 | 294.2 | 71.2 |
| catalog_concurrent_crash | QuePaxa | 796.5 / 617.5 | 164.2 | 60.2 | 62.0 | 97.9 | 15.7 | 2212.3 | 124.1 | 90.6 |
| public_voter_crash | Raft | 162.9 / 138.7 | 132.2 | 3445.5 | 3547.0 | 3546.8 | 20.5 | 1171.4 | 254.4 | 76.6 |
| public_voter_crash | QuePaxa | 358.1 / 351.8 | 46.6 | 69.4 | 151.2 | 21.0 | 13.6 | 1695.5 | 111.8 | 81.8 |

After public voter loss, cold survivors recovered all 2,382 acknowledged
Raft inserts and all 2,396 acknowledged QuePaxa inserts. Four unconfirmed
Raft inserts were present. Fourteen unconfirmed Raft inserts and four
unconfirmed QuePaxa inserts were absent. An absent key alone does not
authorize resubmission.

Each engine confirmed 352 SQL sequence creates alongside the data
workload. Raft retried admission twice and QuePaxa needed no retries.
The concurrent profiles used four catalog workers for 64 creates and
the others used one worker for 16. Gap measures time between confirmed
receipts and resume measures the first new catalog commit after the fault.

| Profile | Engine | Creates/s 1 / 2 | Create p99 ms | Gap ms | Resume ms |
| --- | --- | ---: | ---: | ---: | ---: |
| steady | Raft | 36.5 / 63.8 | 51.5 | 45.4 | — |
| steady | QuePaxa | 23.8 / 98.3 | 54.8 | 54.8 | — |
| contended | Raft | 74.2 / 92.4 | 21.3 | 20.5 | — |
| contended | QuePaxa | 42.2 / 113.5 | 30.9 | 30.9 | — |
| catalog_concurrent | Raft | 228.1 / 73.3 | 282.4 | 127.6 | — |
| catalog_concurrent | QuePaxa | 68.6 / 90.5 | 98.8 | 40.0 | — |
| metadata_crash | Raft | 4.2 / 4.5 | 3392.5 | 3403.4 | 3398.9 |
| metadata_crash | QuePaxa | 82.5 / 55.5 | 28.0 | 37.3 | 37.1 |
| catalog_concurrent_crash | Raft | 14.6 / 14.7 | 3852.9 | 3829.2 | 3830.5 |
| catalog_concurrent_crash | QuePaxa | 123.2 / 97.4 | 81.2 | 23.1 | 41.5 |

### Repeated 256 KiB voter loss after checkpoint changes

The December 25 stripped ReleaseFast server used production changes through
`b17c42bd77` and the harness at `7b67c94790` on macOS arm64. Its SHA-256
was `ef8483ce7e4d0519f0e88afbfc068f9ac9da2bafc7d22b19a5a70242059f3b51`.
The [earlier failures](#256-kib-documents-during-voter-loss) prompted six
alternating pairs with the same eight-second read deadline. All 12 trials
passed live and cold verification.

```sh
cd zig
zig build antfly -Dstrip=true -Doptimize=ReleaseFast -Dantfly-bin-name=antfly-release-quorum-fix -j2
mkdir -p zig-out/bin/release-quorum-fix
ln zig-out/bin/antfly-release-quorum-fix zig-out/bin/release-quorum-fix/antfly
uv run --offline --no-project --with psutil python bench/consensus/hosted_failover_comparison.py \
  zig-out/bin/release-quorum-fix/antfly bench/consensus/results/paired-1285 \
  --profile public_voter_crash --pairs-per-client 12 --crash-payload-bytes 262144 --rounds 6
```

The 16 clients wrote 192 indexed documents per trial and issued ReadIndex
GETs. Each trial killed the writer during traffic. Values below are medians
of six trial statistics per engine, including medians of trial p99s. CPU
and peak RSS cover voters. Retained space counts allocated bytes across
the data and metadata directories after cold verification.

| Engine | Ack/s | Write p99 ms | GET p99 ms | Longest gap ms | Resume ms | CPU s | RSS MiB | Retained MiB |
| --- | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: |
| Raft | 23.4 | 517.5 | 4974.5 | 4183.9 | 4186.5 | 12.5 | 2485.7 | 972.4 |
| QuePaxa | 46.0 | 609.3 | 219.0 | 235.1 | 90.3 | 11.1 | 2529.6 | 787.1 |

Both engines recovered all 1,107 acknowledged keys each. Of 45 unconfirmed
writes per engine, six were present on Raft and none on QuePaxa. The clients
did not resubmit these writes. Three Raft trials needed temporary storage
retries for strong reads. The highest Raft trial GET p99 was 6,131 ms.
QuePaxa had higher write p99 and a shorter interruption. This shared host
run cannot establish deployment latency bounds or explain every historical
timeout.

### Mixed workloads after checkpoint changes

All 24 trials on the [same December 25 release build](#repeated-256-kib-voter-loss-after-checkpoint-changes)
passed cold verification. The second round reversed engine order. Each
trial used 16 clients, 75 write/read pairs per client, default full-text
indexing, a write admission limit of 32 and ReadIndex GETs. The mixed
profiles distributed reads across two voters with concurrency eight. The
contended profile checked the counter history with 16 writers on one key.
Each cell gives the median of two trial statistics on a shared macOS arm64
host. A dash means the profile did not measure that operation.

```sh
cd zig
uv run --offline --no-project --with psutil python bench/consensus/hosted_failover_comparison.py \
  zig-out/bin/release-quorum-fix/antfly bench/consensus/results/paired-1286 \
  --cooldown-seconds 65 --rounds 2 --pairs-per-client 75
```

Rate counts mixed operations per second except for public voter loss,
where it counts acknowledged inserts per second. Gap is the longest
interval between write acknowledgements. CPU, peak RSS and sampled disk
writes cover voters. Host busy includes other processes.

| Profile | Engine | Rate | Write p99 ms | GET p99 ms | Gap ms | Resume ms | CPU s | RSS MiB | Disk MiB | Host busy % |
| --- | --- | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: |
| steady | Raft | 679.5 | 45.8 | 123.7 | 47.2 | — | 24.3 | 1539.5 | 295.4 | 90.7 |
| steady | QuePaxa | 944.5 | 47.4 | 35.6 | 34.7 | — | 15.2 | 2155.2 | 111.6 | 84.1 |
| contended | Raft | 617.6 | 61.6 | 123.3 | 47.4 | — | 25.1 | 1149.0 | 306.8 | 85.2 |
| contended | QuePaxa | 975.2 | 47.0 | 43.1 | 46.7 | — | 14.3 | 1578.5 | 109.9 | 82.5 |
| catalog_concurrent | Raft | 577.6 | 75.6 | 129.8 | 48.6 | — | 25.3 | 1299.8 | 300.2 | 86.3 |
| catalog_concurrent | QuePaxa | 870.0 | 93.0 | 44.3 | 45.9 | — | 14.4 | 1953.4 | 120.8 | 80.5 |
| metadata_crash | Raft | 303.0 | 43.7 | 4498.3 | 4495.6 | 4499.9 | 22.1 | 1217.8 | 298.8 | 50.7 |
| metadata_crash | QuePaxa | 926.9 | 461.3 | 47.4 | 51.5 | 64.1 | 11.9 | 1856.6 | 105.7 | 71.6 |
| catalog_concurrent_crash | Raft | 288.8 | 101.0 | 2559.9 | 4818.0 | 4826.5 | 22.1 | 1451.7 | 295.5 | 47.7 |
| catalog_concurrent_crash | QuePaxa | 953.2 | 110.2 | 44.8 | 33.4 | 58.7 | 13.3 | 1980.3 | 119.2 | 75.2 |
| public_voter_crash | Raft | 141.3 | 156.3 | 4701.5 | 4770.8 | 4770.6 | 23.0 | 850.1 | 247.3 | 54.5 |
| public_voter_crash | QuePaxa | 455.5 | 72.5 | 36.3 | 31.7 | 15.5 | 11.8 | 1501.5 | 95.1 | 74.2 |

Both cold survivors verified every acknowledged insert after public voter
loss, 2,390 on Raft and 2,391 on QuePaxa. One unconfirmed Raft write
survived. Each engine had nine unconfirmed writes absent after recovery.

The catalog workers created SQL sequences alongside the data workload.
Gap measures the interval between confirmed receipts. Resume measures the
first new catalog commit after a metadata fault.

| Profile | Engine | Creates/s | Create p99 ms | Gap ms | Resume ms |
| --- | --- | ---: | ---: | ---: | ---: |
| steady | Raft | 67.1 | 26.5 | 26.5 | — |
| steady | QuePaxa | 76.8 | 38.0 | 35.0 | — |
| contended | Raft | 62.4 | 30.2 | 30.2 | — |
| contended | QuePaxa | 87.7 | 32.1 | 32.1 | — |
| catalog_concurrent | Raft | 141.8 | 287.1 | 153.2 | — |
| catalog_concurrent | QuePaxa | 93.2 | 548.2 | 313.8 | — |
| metadata_crash | Raft | 3.5 | 4497.3 | 4507.9 | 4503.9 |
| metadata_crash | QuePaxa | 39.1 | 235.4 | 230.2 | 32.1 |
| catalog_concurrent_crash | Raft | 12.5 | 4841.4 | 4801.8 | 4828.2 |
| catalog_concurrent_crash | QuePaxa | 115.8 | 71.4 | 25.7 | 44.1 |

QuePaxa reached 1.39× Raft’s steady rate and 1.58× its contended rate.
Peak voter RSS was higher on QuePaxa in every profile. With concurrent
catalog creation and no fault, QuePaxa recorded 53.56 and 132.92 creates/s.
The first trial recorded a statement read retry and a 1,034 ms create p99.
During metadata loss, QuePaxa update p99 varied from 65 to 858 ms.
These samples do not establish the cause of that variation. Repeat on
isolated hosts before setting deployment limits.

### 256 KiB documents during voter loss

On December 25, 2026 the harness at `91a74a7ee1` ran on a shared macOS arm64
host with stripped ReleaseFast servers. The candidate SHA-256 was
`86ffd99ddaace0271ecc8727264e414610c3d1a9fbeaed49839073445abf8e03`.
The earlier server was the build at `43e2621c17` described below.

```sh
cd zig
uv run --offline --no-project --with psutil python bench/consensus/hosted_failover_comparison.py \
  zig-out/bin/release-peer-frames/antfly bench/consensus/results/paired-1229 \
  --profile public_voter_crash --pairs-per-client 12 --crash-payload-bytes 262144 --rounds 2
```

Each trial used 16 clients and 192 distinct keys with default full-text
indexing, write acknowledgements and ReadIndex GETs. The harness killed the
writer during traffic and checked each recovered payload on both cold survivors.
The first complete blocks (`results/paired-1229` and `results/paired-1230`)
give two trials per row in reversed order. Rates, latencies and voter resource
samples are medians of trial statistics. Resume measures the first acknowledged
write dispatched after the kill. Recovered counts sum acknowledged keys.

| Server | Engine | Ack/s | Write p99 ms | GET p99 ms | Resume ms | CPU s | Peak RSS MiB | Recovered |
| --- | --- | ---: | ---: | ---: | ---: | ---: | ---: | ---: |
| 91a74a7ee1 | Raft | 20.1 | 1039.7 | 5150.9 | 3592.1 | 16.5 | 2382.1 | 383/383 |
| 91a74a7ee1 | QuePaxa | 43.4 | 734.5 | 287.4 | 139.8 | 11.7 | 2546.7 | 366/366 |
| 43e2621c17 | Raft | 19.4 | 535.9 | 5779.3 | 3717.8 | 16.3 | 2033.2 | 375/375 |
| 43e2621c17 | QuePaxa | 40.5 | 1071.2 | 278.6 | 150.6 | 12.2 | 2510.9 | 381/381 |

One additional unacknowledged Raft key was visible and survived cold recovery
on the candidate. The remaining 30 unacknowledged keys were absent. The small
samples and shared host limit performance conclusions.

**Repeat failures** prevent qualification. Raft GETs exhausted the eight-second
budget on both builds (`paired-1231`, `paired-1232`, `paired-1233`). Two further
diagnostic runs with stall tracing also failed. In `paired-1235` an acknowledged
key received eight temporary refusals over 8009 ms starting 3844 ms before
the crash. Those blocks stopped early and are excluded from the medians.
The failures occurred during live verification, before cold recovery.

#### Checkpoint and disconnect regressions

Repeating the workload with stripped Debug servers exposed two separate
failures. Cutting a peer upload short could free uninitialized groups in
the Raft decoder. The decoder now releases only completed groups and the
HTTP listener discards short bodies. A second failure exhausted the read
deadline while both survivors reclaimed the WAL prefix. In a sampled run
(`paired-1268`), a 3,075 ms truncate overlapped the outage. Samples traced
the work through the LSM flush into Snappy encoding of the folded image.

At `b17c42bd77`, Raft data groups run checkpoint I/O through the bounded
storage worker. Reads can advance only through the durable prefix. Raft
WAL runs default to raw blocks, which can cost additional disk space.
The application store keeps its own compression policy. The snapshot
publication suite checks both directions of the WAL codec change.

Two more blocks (`paired-1272` and `paired-1273`) passed all eight trials
with the original eight-second read limit. Both used stripped Debug binary
`8fc0882f6eaa6a59e2e7f417a3fa6a0a45f12389d4a43c863a582dc20bf95e48`.
The two cold voters checked each document. Each key counts once.

| Engine | Acknowledged and recovered | Unconfirmed and present | Unconfirmed and absent |
| --- | ---: | ---: | ---: |
| Raft | 738/738 | 11 | 19 |
| QuePaxa | 733/733 | 4 | 31 |

These runs check correctness on a shared host. The sample identifies one
cause of stalls in Debug. The earlier release failures need independent
verification on an optimized build.

### Matched release trials at `43e2621c17`

On December 25, 2026 all 24 trials passed cold verification using the
[comparison harness](hosted_failover_comparison.py) at `5e5ce98c99` on a
shared macOS arm64 host. All roles ran one stripped ReleaseFast binary,
SHA-256 `dea72b7751934034453ca1ede43af3bb622c182c9e8f0694bae0fd24b8c9184e`.
The local report is `results/hosted-paired-43e2621c17.json`.

```sh
cd zig
zig build antfly -Dstrip=true -Doptimize=ReleaseFast -j1 -Dantfly-bin-name=antfly-release-ddl-recovery
mkdir -p zig-out/bin/release-ddl-recovery
ln zig-out/bin/antfly-release-ddl-recovery zig-out/bin/release-ddl-recovery/antfly
uv run --offline --no-project --with psutil python bench/consensus/hosted_failover_comparison.py \
  zig-out/bin/release-ddl-recovery/antfly .zig-cache/paired-1191 \
  --cooldown-seconds 65 --rounds 2 --pairs-per-client 75
```

Each trial used 16 clients, a write admission limit of 32, the default
full-text index, write acknowledgements and read-index lookups. Each row
gives medians from two trials with reversed engine order, including medians
of trial p99s. Rate counts mixed operations/s except for public voter loss,
which counts acknowledged inserts/s. Resume measures time to the first
acknowledgement of a new write or catalog commit dispatched after the fault.
CPU seconds and peak RSS cover voters. Host busy includes other processes.

| Profile | Engine | Rate | Write p99 ms | Read p99 ms | Creates/s | Create p99 ms | Write resume ms | Catalog resume ms | CPU s | RSS MiB | Host busy % |
| --- | --- | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: |
| steady | Raft | 483.5 | 52.0 | 1027.4 | 72.8 | 43.4 | — | — | 26.1 | 1344.9 | 74.2 |
| steady | QuePaxa | 880.1 | 83.0 | 64.9 | 76.4 | 29.4 | — | — | 15.0 | 2082.8 | 76.9 |
| contended | Raft | 528.0 | 54.7 | 1033.6 | 67.9 | 31.2 | — | — | 26.4 | 1535.0 | 80.8 |
| contended | QuePaxa | 749.0 | 55.9 | 49.8 | 82.9 | 20.3 | — | — | 15.1 | 2448.8 | 77.7 |
| catalog_concurrent | Raft | 392.2 | 481.1 | 1038.0 | 37.5 | 791.5 | — | — | 27.5 | 1614.6 | 72.7 |
| catalog_concurrent | QuePaxa | 820.2 | 104.6 | 67.6 | 141.1 | 54.6 | — | — | 15.4 | 2754.8 | 75.2 |
| metadata_crash | Raft | 199.4 | 358.7 | 3791.0 | 3.6 | 4371.8 | 4364.5 | 4380.8 | 25.5 | 1444.8 | 44.2 |
| metadata_crash | QuePaxa | 844.2 | 49.3 | 57.9 | 61.1 | 36.7 | 32.2 | 21.4 | 13.3 | 2155.5 | 81.5 |
| catalog_concurrent_crash | Raft | 277.8 | 118.9 | 2222.0 | 15.5 | 3816.6 | 3776.4 | 3784.7 | 24.3 | 1436.7 | 57.8 |
| catalog_concurrent_crash | QuePaxa | 813.3 | 120.3 | 59.2 | 111.0 | 88.3 | 86.4 | 58.6 | 13.6 | 1970.0 | 77.7 |
| public_voter_crash | Raft | 109.2 | 223.7 | 4083.8 | — | — | 4068.0 | — | 23.9 | 1447.2 | 52.7 |
| public_voter_crash | QuePaxa | 412.2 | 43.1 | 30.6 | — | — | 20.6 | — | 11.6 | 1604.1 | 72.2 |

QuePaxa achieved 1.82× Raft's steady mixed rate and 1.42× its contended
rate. Steady write p99 was 83 ms versus 52 ms and peak RSS was 1.55×
Raft's. The two Raft steady runs included 16 and 20 temporary storage read
refusals per 1,200 reads. QuePaxa had none. The updated client honors the
server's one-second `Retry-After` within the original read deadline. This
wait contributes to p99 and limits comparison with earlier client versions.

Across four data voter crashes, both survivors verified all 4,771
acknowledged inserts and three more inserts observed after reply loss.
The other 26 uncertain writes were absent on both live and cold reads.
Every trial used 16 connections for 2,400 cold reads with zero port
retries. Earlier attempts stopped on a client return type error, local
port exhaustion, a plain-text election refusal and a cold read timeout
with address errors in the server logs. The table excludes all interrupted
runs. Host activity and short trial counts limit generalization.

All four [rolling upgrade scenarios](../../e2e/antfly/test_replication_recovery.py)
from `38c41e3c7d` to `43e2621c17` passed with stripped ReleaseFast
executables. Raft and QuePaxa each preserved live writes and catalog
receipts and replayed the index backlog. Both revisions are development
builds within the first QuePaxa release series.

### SQL receipt and route recovery at `a312933ad3`

The [catalog fixture](../../pkg/antfly/src/api/sql/testing/ordinary_catalog_test.zig)
lost a namespace mutation reply after apply and failed the first journal
read. The original code reported an unknown outcome. The fixed path found
the committed receipt on its second read with a single proposal. Persistent
read failures left the outcome unknown after three observations. The same
suite injected an unavailable route read during schema preparation. The
complete route lookup recovered within its original deadline. When the
optional work hint failed, the normal owner check ran and its authorization
refusal stopped preparation.

Three runs on both engines passed all 18 cases covering cold schema
validation, temporary-table owner crashes and catalog owner loss during
connection close. All four rolling tests from `f255ec3ca7` to `a312933ad3`
passed with live writes, catalog receipts and index backlog replay. Both
builds were stripped Debug on macOS arm64. The target SHA-256 was
`4ec24754008c5c156f7a425dccb15f7af65d3cbb08cd87cee3f610ea70b00a1c`.
The earlier intermittent failures below lacked enough detail to attribute
them to these specific faults.

### Forwarded visibility and session recovery at `219209e6d9`

On December 25 the stripped Debug server passed all 278 cases in
`replication_matrix.py --include-recovery` on macOS arm64 in 7,403.74 seconds.
The 139 paired workflows recorded successful calls on 241 routes. Five
connection routes returned the expected 403 and three storage migration
routes returned the expected 400 on both engines. The local report is
`results/hosted-matrix-219209e6d9.json`. All roles used SHA-256
`7616a5ca60b423fc83cfefdc83d67f4f92c653e2e4a1c24f42b35edf3d95353f`.

The [forwarding test](../../e2e/antfly/test_context_sources.py) blocks
enrichment and requires HTTP 202 with `committed_pending` under both a
2.5-second caller deadline and the default peer deadline. After release,
a read-index lookup must observe the generated artifact without another
write. Three additional paired runs of grouped enrichment and SQL scope
retirement passed all 12 cases.

An injected stale session read reproduced a missed heartbeat. The
[session fixture](../../pkg/antfly/src/metadata/remote_transaction_sessions.zig)
also checks a rejected compare, a lost reply after apply, and renewal of
another session in the same pass. Earlier matrix runs recorded intermittent
SQL ownership loss, an unknown temporary-table creation outcome and a
schema-validation admission timeout. The passing matrix does not establish
that these historical failures all arose from the heartbeat race.

### Catalog submission and SQL lock recovery at `38c41e3c7d`

On macOS 27.0.1 arm64 the stripped Debug server passed all 274 cases in
`replication_matrix.py --include-recovery`. The paired report recorded
241 routes with matching successes and eight with matching rejections only.
The local report is `results/hosted-matrix-38c41e3c7d.json`.
The executable SHA-256 was
`8aeda6e48a9697fcf039efb5846884c585f1220ac1e9e76c3c02825120ac6da8`.

An earlier run passed 272 cases. QuePaxa returned an unknown outcome during
managed CDC table creation and timed out on SQL PREPARE. A later lock probe
logged a routing timeout followed by a cleanup deadline while draining lock
control. The original failures lack a confirmed cause. The updated server
tracks catalog submission at peer dispatch, passes the caller deadline to
PREPARE participants and checks a control receipt in the same snapshot as its
assignment when available. Both affected scenarios passed on both engines
in a focused rerun and the full matrix with unchanged timeouts.

Four rolling tests from `8fa6f2ee51` to `38c41e3c7d` passed using stripped
ReleaseFast builds. Both engines preserved live writes and catalog receipts
and replayed the index backlog. These runs exercise development builds
within the first QuePaxa release series.

### Matched release trials at `38c41e3c7d`

Run from `zig/` with the stripped ReleaseFast binary. All 24 trials passed
cold verification on the same shared macOS 27.0.1 arm64 host after the API
matrix finished. The binary SHA-256 was
`4a7e8793b30217ea4e65eb3dd93026ce97762ab876ca7d7047bf1ac34b41f1e1`.
The local trial data is in `results/hosted-paired-38c41e3c7d.json`.

```sh
uv run --offline --no-project --with psutil python bench/consensus/hosted_failover_comparison.py \
  zig-out/bin/release-control-receipt/antfly .zig-cache/paired-1125 \
  --cooldown-seconds 65 --rounds 2 --pairs-per-client 75
```

Each engine ran both metadata and data voters with the same full-text
index, write admission limit of 32, write acknowledgements and strong reads.
The second round reversed engine order. Values are medians of two trials,
including medians of the per-trial p99s. Rate counts mixed operations per
second except for public voter crashes, where it counts acknowledged writes
per second. Resume measures milliseconds to the first new acknowledged
write after the fault. CPU seconds and peak RSS cover the sampled voters.

| Profile | Engine | Rate | Write p99 ms | Read p99 ms | Creates/s | Create p99 ms | Resume ms | CPU s | Peak RSS MiB | Peak threads |
| --- | --- | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: |
| steady | Raft | 557.5 | 79.8 | 84.0 | 57.4 | 34.1 | — | 25.4 | 1085.1 | 431.5 |
| steady | QuePaxa | 898.5 | 40.8 | 76.6 | 64.5 | 37.3 | — | 14.8 | 2077.8 | 619.5 |
| contended | Raft | 546.0 | 81.2 | 95.3 | 55.9 | 36.6 | — | 26.1 | 1132.7 | 436.0 |
| contended | QuePaxa | 751.9 | 58.7 | 43.8 | 69.4 | 32.6 | — | 15.9 | 2395.1 | 643.0 |
| catalog_concurrent | Raft | 584.9 | 99.2 | 80.8 | 184.0 | 47.2 | — | 25.7 | 952.8 | 449.0 |
| catalog_concurrent | QuePaxa | 652.3 | 153.2 | 68.8 | 81.1 | 316.8 | — | 18.2 | 2535.3 | 693.0 |
| metadata_crash | Raft | 291.6 | 60.3 | 2865.5 | 3.3 | 4741.2 | 4768.2 | 22.0 | 1426.7 | 403.5 |
| metadata_crash | QuePaxa | 884.7 | 51.6 | 43.8 | 71.2 | 34.4 | 34.8 | 13.1 | 2157.0 | 577.0 |
| catalog_concurrent_crash | Raft | 272.3 | 2122.2 | 210.7 | 13.0 | 4606.6 | 4619.5 | 21.4 | 1445.4 | 411.5 |
| catalog_concurrent_crash | QuePaxa | 669.5 | 155.1 | 105.9 | 106.2 | 97.5 | 81.3 | 14.8 | 2174.2 | 579.0 |
| public_voter_crash | Raft | 151.1 | 181.3 | 3660.3 | — | — | 4033.2 | 27.2 | 1453.7 | 408.0 |
| public_voter_crash | QuePaxa | 344.9 | 94.8 | 47.2 | — | — | 30.4 | 13.9 | 2047.2 | 554.5 |

QuePaxa handled 1.61× the steady mixed rate and 1.38× the contended rate.
Its steady peak RSS was 1.91× Raft’s. With four concurrent catalog writers
QuePaxa created fewer tables in both rounds (101 and 61 creates/s versus
170 and 198). Its create p99 varied from 66 to 568 ms. The first new catalog
commit after metadata loss took 32 ms for QuePaxa and 4,750 ms for Raft
with one writer, or 44 ms and 4,605 ms with four writers. The short samples
and shared host limit how far these results generalize.

## Workload and faults

Three voting replicas replicate 96 writes of three bytes each, arriving every
120 simulated milliseconds. A single client admits one outstanding operation
at a time and queues subsequent arrivals during a stall. Latency includes that
queue time and ends when the first live replica applies the decision. All
surviving replicas must eventually apply the same submitted commands in order.

Both groups start warm with node 1 preferred. One-way network delay is 2–4 ms,
keyed by seed, link and send time. At 2,400 ms the slow case adds 32 ms each way
to every link touching node 1. The crash case stops node 1 permanently at that
instant. The other two replicas remain connected. Each row pools 16 seeds.
The gap column is the largest interval between consecutive first applications
across those runs and includes the 120 ms arrival cadence.

The Raft baseline uses Antfly's RawNode through its test cluster with synchronous
MemoryStorage, pre-vote and quorum checking. Default timing is a 100 ms tick,
30 election ticks and one heartbeat tick, as in the data runtime. The shorter
configuration uses a 20 ms tick, ten election ticks and one heartbeat tick.
The client routes directly to the current live leader once elected.

The benchmark imports the [QuePaxa library](../../lib/quepaxa/README.md). QuePaxa uses one interval summary register per replica per slot and the paper's
four-phase proposer with per-recorder random priorities and a preferred-proposer
first-round fast path. Replicas use a fixed 0/12/24 ms hedging schedule. A
decider sends its decision to its two peers. The experiment uses algorithms 3
and 4 from the [SOSP paper](https://bford.info/pub/os/quepaxa/quepaxa.pdf).

Both protocols model an immediate stable write before acknowledgment. Timings
exclude disk service time, HTTP, client routing, payload dissemination and
worker execution. The simulator supplies the same request to eligible
proposers, with one request per slot and fixed membership. Cross-replica
protocol messages include Raft elections and heartbeats, QuePaxa learning
and hedging, and sends to a failed peer. Traffic is counted from the first
arrival until 120 ms after the final commit. This is a message count. Bandwidth
depends on payload dissemination, encoding, batching and retransmission.

## Ownership and safety checks

The simulated shard applies ownership transfer and publication as ordered
commands. A paused worker captures node A's epoch. Its publication must be
rejected after transfer to B and again after ownership returns to A under
a new epoch. A fresh publication with A's new epoch must succeed. Every live
replica checks the identity of the single published request. External side
effects would also need fencing or deduplication at their destination.

Additional trials give each proposer a distinct value and suppress decision
broadcasts, requiring them to derive agreement independently. The suite runs
256 timed schedules and 16 VOPR arbitrary packet-order schedules with exact
trace replay. A crash test preserves one surviving recorder's copy of a
fast-path proposal and checks that the survivors recover the client's
acknowledged value even when the original proposer never announces it.

Run `zig build quepaxa-vopr-test -Dstrip=true -Dlocal-inference=false` to
exercise the agreement and ordered recovery cases independently of the timed
benchmark report. The [shared VOPR suite](../../VOPR.md#paired-raft-and-quepaxa-campaigns)
also compares transaction, topology, recovery and worker histories across
both engines. Use `-Dconsensus-vopr-seed` to reproduce one failing seed.

### Production shard worker handoff

Run from `zig/` with a combined server binary. Each run uses the selected
backend for both metadata and data. The provider runs on loopback.

```sh
for engine in raft quepaxa; do
  python3 bench/consensus/hosted_worker_failover.py \
    zig-out/bin/antfly zig-out/bin/antfly --backend "$engine"
done
```

The test holds an embedding response and suspends the requesting voter.
A survivor must publish the replacement vector before the old voter
resumes. Each remaining gateway must acknowledge eight writes during
the suspension. A proven rejection permits resubmission. An uncertain
response leaves that key pending and the next insert uses a fresh key.
After resume, the test queries the original voter first, then the two
survivors. It checks the replacement vector and queries for the stale
vector both before and after the row checks. A single stale hit fails the
trial even if the index subsequently repairs itself. A missing hit list or
a rejected query cannot establish absence. The test reads back each
acknowledged row and checks each uncertain key with strong reads.
An absent row can still commit later. The probe deletes the vector index
through the public API, retrying
only proven rejections, and verifies removal in a linearizable catalog
snapshot. Use `--root` with an empty directory to retain logs and replica
files.

Two stripped Debug runs per engine on December 29 UTC passed all four
handoffs. All 64 acknowledged writes survived. The two Raft runs also
recorded four and two uncertain writes respectively. None was visible
during the post-resume checks. Both QuePaxa runs completed without an
uncertain write. The workload ran on a shared host to verify correctness.

On January 1 UTC, both stripped Debug runs passed the stricter
first-hit checks. All 32 acknowledged writes survived. QuePaxa moved
the worker from 101 to 102 in 9.09 seconds and Raft moved it from 100
to 102 in 5.69 seconds. Neither of Raft's two uncertain writes was
visible during the checks. QuePaxa had no uncertain writes. These
single runs exercise the assertions and cannot establish relative speed.

### Production SQL reads

From `zig/`, run the catalog recovery harness with `antfly-metadata` and
`antfly-data` built in `zig-out/bin`. Pass `--root` with an empty directory
to retain both services' logs and replica files after the run.

```sh
python3 bench/consensus/hosted_catalog_recovery.py zig-out/bin/antfly-metadata \
  --data-binary zig-out/bin/antfly-data --quepaxa-data
```

The SQL row check reads an acknowledged value from a cold majority and
requires a retryable failure when only one QuePaxa voter remains. Omit
`--quepaxa-data` to check the same SQL projection through Raft data voters.
Use `--sql-ddl` with matching metadata and data engines to exercise public
`CREATE TABLE` with a primary key and verify its catalog identity after a cold
metadata restart. The surviving data quorum also recovers an acknowledged
insert and commits an update and delete.

Use the same `--sql-session` scenario with Raft or QuePaxa metadata and data
servers. The harness retains a repeatable-read snapshot across a concurrent
write and a cold metadata majority restart. It rolls back, commits an insert,
update, and delete in one transaction, and checks all three effects on another
voter. It then closes the connection and verifies that its ID cannot execute
another command.

```sh
python3 bench/consensus/hosted_catalog_recovery.py zig-out/bin/antfly-metadata \
  --data-binary zig-out/bin/antfly-data --sql-session \
  --metadata-backend raft --data-backend raft
python3 bench/consensus/hosted_catalog_recovery.py zig-out/bin/antfly-metadata \
  --data-binary zig-out/bin/antfly-data --sql-session \
  --metadata-backend quepaxa --data-backend quepaxa
```

On December 11, 2026, both stacks passed `--sql-ddl` and `--sql-session`
with stripped Debug builds. The SQL session case previously failed on both
stacks after the metadata restart. The HTTP server now translates API routing
deadlines into the provider's clock and uses the runtime callback ABI for the
hosted routing snapshots.

Use `--sql-temp zig-out/bin/antfly-cli` in place of `--sql-session` to
exercise native temporary table recovery with either backend. The fixture
enrolls the signed data roots, creates a temporary table and verifies its row.
It reads the table after a savepoint, rolls back to that savepoint, and
checks that named preparation still fails with SQLSTATE `0A000`. It then
kills the data owner, restarts the metadata majority, and checks that the
new native boot becomes ready after retiring the old table lifetime.

The same scenario adds a foreign key from an unlogged child to a
replicated parent. After restarting the native owner, it opens a SQL
connection on a different data voter. On Raft this voter must also be a
follower of the parent. The gateway commits a valid child insert, rejects
a missing parent and a referenced parent deletion with SQLSTATE `23503`,
then checks both tables from the owner. This exercises owner discovery,
transaction controls, and rollback across the two storage paths.
Add `--native-fk-image-loss` to discard the hidden child image or
`--native-fk-store-loss` to replace the registered root. The latter uses
the replacement owner as the gateway so it must reach a surviving parent
voter without a local copy of the parent.

Raft also passed `--sql-database-prepared-lost-reply`. QuePaxa passed
`--sql-database-prepared-commit` and
`--sql-database-prepared-rollback-lost-reply`. QuePaxa passed three of four
lost-commit-reply trials with the final stripped binaries. In the failed
trial, background recovery resolved the committed participants and the
restarted cluster returned the committed rows. A subsequent SELECT on a
fresh connection returned SQLSTATE `40003`, before the final database
retirement checks. The data server logged `RaftBatchWriteOutcomeUnknown`.

Eight further trials with phase logging all passed. The injected outage
still produced `QuorumUnavailable` during conditional proposals. The shard
HTTP suite now drops both remote vote replies after the voters have recorded
them and verifies that QuePaxa retransmits the original proposal at the same
slot, preserving each voter's priority. With bounded retransmission in the
data executable, four more lost-commit-reply trials passed, as did the
lost-rollback-reply control and the session test on each engine. The
earlier fresh-connection failure did not recur in either campaign.

Use `--sql-drop` with matching metadata and data engines to retire a populated
SQL table with no foreign-key parents. Every catalog reader must report the
relation absent before and after a cold restart. The fixture queries both
surviving QuePaxa metadata voters or the active Raft metadata leader.
Use `--sql-drop-cascade` to exercise the queued retirement worker for the same
table and recover its committed operation receipt after the restart.
Use `--sql-drop-cascade-views` to add two levels of ordinary views. The test
queries the nested view, verifies that RESTRICT refuses the drop, and checks
that each catalog read sees the table and both views disappear together.
Run either backend combination shown for `--sql-session` with this flag.
Use `--sql-scope-retirement` with `--data-binary` to drop a schema containing a
populated table or `--sql-database-retirement` to drop a populated database
through the public SQL API. Select `--quepaxa-data` for QuePaxa metadata and data
or `--metadata-backend raft` for Raft metadata and data. Both scenarios check
catalog publication and recover the committed scope receipt after restarting
the surviving metadata majority.
Use `--sql-database-force` to add an idle SQL connection and check that an
ordinary drop refuses it. The test pauses two data voters, admits the forced
drop, and restarts the metadata majority while retirement is pending. It
resumes the data voters and recreates the database with the same name after
retirement completes. The original connection must stay invalid and a new
connection must work.
Use `--sql-database-prepared` to prepare writes on two independent shard
groups before retiring the database. The test checks that the original
prepared record and both participants survive cold metadata and data majority
restarts. The test kills the data process that prepared the transaction
without closing its SQL connection and keeps that process offline.
`FORCE` must refuse to drop the database until `ROLLBACK PREPARED` resolves the
transaction. Both rows must retain their original values before retirement
proceeds.
Use `--sql-database-prepared-commit` to resolve the same scenario with
`COMMIT PREPARED`. A single query must see both new values after the commit
and after another cold restart of the metadata and data majorities.
Use `--sql-database-prepared-lost-reply` to withhold the data quorum while
`COMMIT PREPARED` records its decision. The test kills the SQL process before
it replies, then cold-starts a majority without that process. A surviving
worker must finish the recorded commit without retrying `COMMIT PREPARED`.
A query checks both values before and after another cold restart.
Use `--sql-database-prepared-rollback-lost-reply` to lose the reply after a
durable abort. Both original values must survive, and updates to both rows
must succeed after background recovery releases their locks.

Use `--sql-fk zig-out/bin/antfly-cli` with matching metadata and data
engines to exercise foreign-key publication, enforcement after cold restarts,
and a child insert racing a parent delete. The workload adds a foreign key
to a populated table, recovers its admission after a cold metadata restart,
and verifies enforcement on historical rows after restarting the data quorum.
It then drops the constraint and verifies the former parent can be deleted
while the child row remains. The same workload and SQL assertions run with
`--quepaxa-data` or `--metadata-backend raft`.

Use `--sql-fk-partition zig-out/bin/antfly-cli` to exercise a partitioned
table with a foreign key. The workload recovers an admitted partition after
a cold catalog restart, adds a second partition while the catalog runs on a
majority, and routes writes to both leaves. It checks the inherited foreign key
after a cold data majority restart. Select `--data-backend raft` with either
metadata engine, or `--quepaxa-data` with QuePaxa metadata. Add
`--sql-fk-partition-owner-loss` to kill the Raft leader or assigned QuePaxa
voter for the parent after its ready receipt. The survivors must adopt a new
physical root, preserve the accepted progress, and publish both partitions.
QuePaxa writes both leaves with the voter offline. For a new Raft group
created during the outage, the fixture verifies a retryable refusal and
an empty second leaf before bringing the voter back for decoder activation.
Both engines then recover the rows on a cold majority that excludes it.

On December 25, the owner-loss scenario passed three consecutive runs
on macOS arm64 with the stripped Debug server at `a13a429495` (SHA-256
`c344b3cadefaf3879df65f112da3d2c0d1478a06b70b20434a6c854aa1cc925b`).
Before `7673934093`, nested catalog projection exhausted a metadata
worker’s 16 MiB stack during recovery. The surviving voter then timed
out without quorum. Debug catalog workers now use 32 MiB. The fixture
checks for unexpected voter exits during publication and before restart.

Use `--sql-schema-validation zig-out/bin/antfly-cli` with `--data-binary` and
the backend selectors shown for `--sql-session` to check distributed
`ALTER COLUMN … SET NOT NULL`. The harness enrolls the signed store roots,
submits the schema change on a populated table, stops the Raft leader or
QuePaxa catalog worker, and cold-restarts the other two metadata voters.
It waits for publication and restarts the majority again to
verify the publication receipt. It then reads the original row and verifies
that the published schema rejects a new NULL value.

### Restore coordinator recovery

Run the same metadata-only scenario on either backend.

```sh
python3 bench/consensus/hosted_catalog_recovery.py zig-out/bin/antfly-metadata \
  --restore-coordinator --metadata-backend raft
python3 bench/consensus/hosted_catalog_recovery.py zig-out/bin/antfly-metadata \
  --restore-coordinator --metadata-backend quepaxa
```

The scenario checks that a restore cancellation requires a catalog grant.
It records a cancellation for one identity and admits a plan for another.
After a cold majority restart it verifies that the cancellation and the plan
survived and can be replayed safely. The test registers a store after restore
activation and checks that a stale backup checkpoint cannot create a cohort
and that an unassigned data owner cannot read restore authority for the
canceled identity or discover a target through the provisioning endpoint.
The QuePaxa metadata HTTP suite also assigns a hidden target, checks its
node-scoped projection, and removes the assignment to verify revocation.

For a mixed-version QuePaxa run of the coordinator scenario, pass
`--restore-previous-metadata-binary /path/to/older/antfly-metadata` with a
QuePaxa executable built before restore activation support. One voter starts
with that executable. The test requires the reservation to be refused,
upgrades that voter, and then admits the same reservation.

Run the hidden restore voter scenario with the production metadata and data
binaries to check that the target stays out of public routing and that two
restarted data voters recover the receipt after the proposer is stopped.
Pass `--restore-voter-count 5` to commit with three of five data voters and
recover the same receipt on a cold majority that shares one voter with the
original majority.

```sh
python3 bench/consensus/hosted_catalog_recovery.py zig-out/bin/antfly-metadata \
  --data-binary zig-out/bin/antfly-data --metadata-backend quepaxa \
  --data-backend quepaxa --restore-voter-mount
```

### Cold rejoin of a lagging data voter

Run the same recovery scenario on either matching metadata and data backend.

```sh
python3 bench/consensus/hosted_catalog_recovery.py zig-out/bin/antfly-metadata \
  --data-binary zig-out/bin/antfly-data --voter-rejoin --quepaxa-data
python3 bench/consensus/hosted_catalog_recovery.py zig-out/bin/antfly-metadata \
  --data-binary zig-out/bin/antfly-data --voter-rejoin --metadata-backend raft
```

The fixture stops a voter after a common applied prefix, then acknowledges 32
inserts, an update and a delete on the remaining quorum. It cold-starts the
lagging voter and one up-to-date voter, leaving the original writer offline.
It checks the lagging voter's local applied position and reads every inserted
row, the updated value and the deletion through its API.

Use `--voter-log-loss --quepaxa-data` in place of
`--voter-rejoin --quepaxa-data` to replace the lagging voter's replica and
journal directories with regular files in separate restarts. A malformed
replica directory used to stop the data server with `NotDir`. The fixture removes
the journal alone and with the serving marker. It also tests a missing or
malformed enrollment claim, a valid cursor from a different shard, a broken
checksum, an oversized cursor and a directory or symlink at the cursor path.
On platforms with named pipes it also tests a FIFO with no writer. The
durable admission marker remains in place. During each fault the voter must preserve the
affected files in their observed state and serve a strong read on a separate
shard. Finally, the fixture takes the entire shard directory offline and
checks that the missing log cannot supply a vote.
With just one healthy voter left for that shard, a strong read must fail.
A separate shard on the same servers must still serve strong reads and
acknowledge a write. The fixture returns the original shard directory and
verifies catch-up.

The December 26 macOS arm64 stripped Debug server (SHA-256
`7485cb95435ff452be5ae57328ad6ea6bffb734e024f81b956b2b2b02df9d69a`)
passed two runs of 13 two-shard restart faults and two runs of 20 mounted
compaction faults. Cold majorities recovered 82 and 104 acknowledged
increments. Before the fix, a directory at the cursor or journal path
stopped the data process with `IsDir`. A valid cursor copied from the
companion shard stopped it with `WrongApplicationCheckpoint`. In both
cases the affected voter now stays unmounted while its companion serves
strong reads.

On December 26 the macOS arm64 stripped Debug server (SHA-256
`540a5bdec3299f702ee2d7413fb6ad61932a3d81c5b238037f1a540ba293adad`)
passed two runs with six restart faults each. The affected shard could not
supply a vote, the companion shard acknowledged a write and the restored
voter caught up. Two mounted compaction runs recovered 119 and 110
acknowledged increments after 14 restart faults each. The earlier server
exited with `NotDir` when a regular file replaced the replica directory
or the selected WAL directory.

A truncated application cursor previously caused the entire data process to
exit during startup. With the December 25 macOS arm64 stripped Debug build
(SHA-256 `d67d1cdb82d6a40e21701816e4d4cbc3d0fe62e68977f0d3072cd328755a9d15`),
the damaged voter stayed unmounted. Both engines passed rejoin and QuePaxa
passed three log-loss runs. Two compaction runs recovered 174 and 122
acknowledged writes after ten restart faults each.

One earlier run stopped before fault injection when the placement poll
received HTTP 503. The recovery fixture now makes at most three attempts
to read the linearizable snapshot within the poll deadline, honoring the
server's authority and retry headers. The seven repeated runs needed no
such retries. The original authority refusal remains unexplained.

On December 25, the macOS arm64 stripped Debug server (SHA-256
`16acba2ab07319f1411887143cb7c28d49fa67115fad7c02684694fd31d267ea`)
passed the shared rejoin scenario on both engines and all three QuePaxa
log-loss runs. The earlier server recreated the missing journal directory
before refusing to open the voter. The same updated build passed
`--mounted-compaction` with 83 acknowledged writes and all three
checkpoint outage checks. These tests simulate missing files on restart.
They do not exercise device power loss.

The same server passed all four [rolling restart cases](../../e2e/antfly/test_replication_recovery.py)
from the earlier stripped Debug build (SHA-256
`7e73143473f9e8416586c04a487e8bc3a2abe804f140c03172f70a13c175c332`).
Raft and QuePaxa preserved writes and catalog receipts during the upgrade
and replayed the index backlog. All three [tenant upgrade cases and six
operator restores](../../e2e/antfly/test_tenant_failover.py) passed, including
restores with offline and live grant authorities. Both executables were
development builds within the first QuePaxa release series.

### Mixed reads and writes through the public API

Run the hosted recovery harness with `--mixed-rows 8 24`. To compare the two
complete stacks, use `--metadata-backend raft --data-backend raft` for the
control and `--metadata-backend quepaxa --data-backend quepaxa` for the
candidate. QuePaxa metadata with Raft data remains available for isolating
data-engine performance. Each run uses three metadata and three data voters.
Each client increments its own counter through the public batch
API with `sync_level: write`, then verifies the returned state through a
strong point read on a different voter. The timed workload emits operations
per second and separate update and read latency percentiles as JSON. Initial
seeding, final verification, cleanup, and the rest of the recovery suite are
outside the timed interval. The client retries explicitly unavailable strong
reads and read deadline responses within eight seconds. It honors `Retry-After`
for writes rejected by the public admission gate within a 35-second write budget.
It also retries HTTP/1 `REQUEST_DISPATCH_UNAVAILABLE` within the same budget. This
response identifies transport rejection before the application handler ran.
The harness can also retry explicit precommit read or constraint activation
rejections and confirmed transaction aborts. A generic HTTP 503, transaction
ID, or conflicting commit status leaves the outcome uncertain. The client
never resubmits a counter increment in that case.
For concurrent catalog creates, the harness verifies one warm-up receipt before
timing and checks it again after the cold restart. It retries SQL execution
capacity rejections when the server explicitly reports that the one-shot statement
was never admitted. It honors `Retry-After` within the original request
budget. If SQL instead returns an unknown mutation outcome with a receipt,
the harness looks up that receipt.
With a write-admission limit of two, stripped Raft and QuePaxa stacks
both recovered 12 catalog creates after a cold restart. The QuePaxa run
counted two definite SQL execution capacity rejections and their retries.
The JSON report counts each retry class and includes its time in latency and
throughput. An ambiguous write outcome, expired deadline, unexpected response,
or mismatched value fails the run.

Add `--mixed-default-schema` to both runs to use the built-in document schema
without indexes, which is eligible for local QuePaxa batching. The QuePaxa report
also counts applied log slots during the timed interval. In either engine, the
fixture stops all three data voters and reopens the two that did not originate
the writes. The cold majority must recover every counter at its final
acknowledged value before the harness deletes the keys.

QuePaxa batches now read the active decoder floor and split and merge
admission state with a single apply-store probe. On the arm64 macOS
workstation, two stripped Debug runs per binary used
`--mixed-rows 16 48 --mixed-named-full-text --mixed-read-voters 2
--mixed-row-lifecycle --mixed-catalog-creates 4`. The previous binary
measured 350 and 377 operations/sec. The new binary measured 373 and 403
operations/sec. The p99 of the reads paired with updates was 124–132 ms
before and 136–192 ms after. All four completed runs verified cold data
and catalog recovery. An additional baseline trial stopped when a catalog
create returned a SQL execution capacity error.

#### Indexed document lifecycles

Add `--mixed-row-lifecycle` to the full-stack mixed workload. Each client
increments its counter, inserts a separate document, and deletes that
document. A different voter checks the result of each mutation through a
strong point read. Before cleanup, both cold survivors must recover the
counter, report the deleted document absent, and return no full-text
postings for the deleted documents.

On December 11, 2026, two interleaved pairs at each concurrency used the
same stripped arm64 macOS Debug executables on a shared workstation.
Both stacks ran with `--mixed-rows CLIENTS 12 --mixed-default-full-text
--mixed-row-lifecycle --mixed-write-admission-limit 32 --mixed-read-voters 2
--mixed-read-concurrency HALF_CLIENTS`. Each cycle measures three mutations
and three strong reads. All eight runs passed cold recovery.
[Per-trial results and executable digests](https://github.com/antflydb/antfly/blob/d27f72234f7c4fce1e6a865ce02961a3e2b32918/zig/bench/consensus/results/hosted-stack-row-lifecycle-2026-12-11-macos-arm64.jsonl)

| Clients | Stack | Ops/s | Insert p99 | Update p99 | Delete p99 | First cold read |
| ---: | --- | ---: | ---: | ---: | ---: | ---: |
| 16 | Raft | 246 | 226 ms | 200 ms | 158 ms | 3.66 s |
| 16 | QuePaxa | 282 | 136 ms | 182 ms | 111 ms | 1.67 s |
| 32 | Raft | 272 | 396 ms | 330 ms | 252 ms | 3.05 s |
| 32 | QuePaxa | 393 | 202 ms | 168 ms | 187 ms | 2.12 s |

The table shows medians of individual trial summaries. The median paired
QuePaxa throughput gain was 15% at 16 clients and 44% at 32. The same
results file includes three update/read pairs per concurrency with 25
cycles per client and the lifecycle flag omitted. All 12 update/read
trials passed. QuePaxa's paired throughput gains were 12% and 29%.
At 32 clients its median update p99 was 414 ms versus 360 ms for Raft.

One matched pair on stripped ReleaseFast macOS arm64 servers built at
`e038941a8e` used 16 clients and 24 full-text document lifecycle cycles
while other compilation jobs ran on the same machine.

| Stack | Mixed ops/s | Update p99 | First verified cold read |
| --- | ---: | ---: | ---: |
| Raft | 392.06 | 168.80 ms | 3.66 s |
| QuePaxa | 425.41 | 91.85 ms | 1.33 s |

Both cold majorities verified all 16 counters and 16 deleted documents on
both reopened voters. The single pair shows this workload's observed
throughput and recovery behavior. More samples are needed to estimate variation.

For a user-created full-text index, run the same workload with
`--mixed-named-full-text`. The catalog installs both the system index and
`mixed_text`. The harness checks current postings and absence of stale or
deleted postings on both indexes before and after cold restart.

On December 13, 2026, one run per variant used stripped arm64 macOS
executables and 32 clients completing 18 cycles each. All variants used
`sync_level=write`, two strong-read voters, a write admission limit of 32,
and a per-voter read concurrency limit of 16.

| Stack | Mixed ops/s | Update p99 | Insert p99 | Delete p99 | QuePaxa applied slots |
| --- | ---: | ---: | ---: | ---: | ---: |
| QuePaxa before named-index batching | 181 | 782 ms | 622 ms | 389 ms | 1,728 |
| QuePaxa with named-index batching | 562 | 114 ms | 134 ms | 105 ms | 333 |
| Raft | 330 | 224 ms | 272 ms | 207 ms | |

All three runs recovered 32 counters and 32 verified document deletions on
both cold survivors. The QuePaxa slot count covers the 1,728 acknowledged
mutations in each run.
[Trial results and executable digests](https://github.com/antflydb/antfly/blob/d27f72234f7c4fce1e6a865ce02961a3e2b32918/zig/bench/consensus/results/hosted-named-full-text-2026-12-13-macos-arm64.jsonl)

#### Catalog writes during indexed updates

Add `--mixed-catalog-creates 32` to schedule 32 public SQL
`CREATE SEQUENCE` operations from one client alongside the indexed data
workload. All clients start at the same barrier. The data throughput clock
stops when the data clients finish. The catalog report includes DDL latency,
admission and dispatch retries, and how many statements started and committed
during that data interval. The admission retry count includes a separate
count of replies that explicitly confirmed the statement was unapplied. If the catalog returns an uncertain receipt, the
client observes its original recovery token through a second data voter.
The lookup has its own 25-second budget and contributes to DDL latency.
After both workloads finish, the harness checks that a committed receipt
resolves and that a fresh nonce for the same statement remains unknown.
After the cold data check, it stops all metadata voters, reopens two and
checks each sequence's catalog identity on the cold majority.

Use `--mixed-catalog-concurrency 4` to split those distinct sequence creates
across four clients targeting the same writer gateway. All four join the data
workload's start barrier. The report includes catalog throughput measured from
the first submission to the last confirmed outcome. Each catalog client verifies
an exact receipt before the shared cold recovery check verifies all sequences.
The metadata-crash workload uses one catalog client so the crash falls between
its middle two creates.

Add `--mixed-catalog-kind enum` to issue `CREATE TYPE ... AS ENUM` instead.
The harness verifies the retained operation receipts and checks the object
identities in the named-type catalog on both sides of the metadata restart.

Three matched pairs on stripped macOS arm64 server builds ran 16 data clients
with 24 named-full-text row lifecycle cycles each and four catalog clients. Run
the same command for `engine=raft` and `engine=quepaxa` from `zig/`.

```sh
mkdir -p .zig-cache/tmp
TMPDIR="$PWD/.zig-cache/tmp" python3 -u bench/consensus/hosted_catalog_recovery.py \
  zig-out/bin/antfly-metadata --data-binary zig-out/bin/antfly-data \
  --metadata-backend "$engine" --data-backend "$engine" \
  --mixed-rows 16 24 --mixed-named-full-text --mixed-row-lifecycle \
  --mixed-catalog-creates 32 --mixed-catalog-concurrency 4 \
  --mixed-read-voters 2 --mixed-read-concurrency 8 --mixed-write-admission-limit 32
```

| Stack | Median data ops/s | Median creates/s | Median create p99 | Median time to first cold read |
| --- | ---: | ---: | ---: | ---: |
| Raft | 175.18 | 55.78 | 112 ms | 5.21 s |
| QuePaxa | 234.98 | 19.84 | 1,129 ms | 2.44 s |

All 32 creates completed during the timed data interval in each trial. Cold
quorums verified all 192 catalog receipts across the six trials, along with
16 counters and 16 deletions per trial. QuePaxa had five and two retryable DDL
admission responses in its first two trials. In the third pair both stacks
completed without admission retries. QuePaxa reached 35.23 creates/s and Raft
reached 55.78 creates/s in that pair.
[Per-trial results and executable digests](https://github.com/antflydb/antfly/blob/d27f72234f7c4fce1e6a865ce02961a3e2b32918/zig/bench/consensus/results/hosted-concurrent-catalog-2026-12-13-macos-arm64.jsonl)

The QuePaxa sequence mutation now uses the applied catalog position obtained
during decoder admission for its preflight. The proposal is still conditional
on that exact position. If the prefix advances, the existing retry lane
recaptures it and repeats validation with the same command identity.

Three alternating pairs repeated the four-client catalog workload with the
same data executable and two stripped QuePaxa metadata builds from the same
base revision. The metadata builds differ only in reusing the read position.

| Metadata build | Median creates/s | Median create p99 | Median data ops/s |
| --- | ---: | ---: | ---: |
| Separate preflight read | 41.99 | 163 ms | 315.84 |
| Reused decoder read | 64.18 | 116 ms | 314.00 |

The paired catalog throughput gains were 27%, 44%, and 96%. All six trials
completed without client admission retries and recovered all 192 catalog
receipts after cold data and metadata quorum restarts. The lost-reply sequence
test also recovered the exact original receipt on both Raft and QuePaxa.
[Per-trial results and executable digests](https://github.com/antflydb/antfly/blob/d27f72234f7c4fce1e6a865ce02961a3e2b32918/zig/bench/consensus/results/hosted-sequence-read-reuse-2026-12-13-macos-arm64.jsonl)

The same preflight now reuses the decoder read for coordinated catalog
mutations, including enums, roles, native indexes, and sequence counters.
Three alternating pairs used the four-client workload with
`--mixed-catalog-kind enum` and the sequence-only build as the control.

| Pair | Control creates/s | Reused read creates/s | Control create p99 | Reused read create p99 |
| --- | ---: | ---: | ---: | ---: |
| 1 | 94.07 | 72.37 | 68 ms | 162 ms |
| 2 | — | 69.74 | — | 107 ms |
| 3 | 49.95 | 77.36 | 200 ms | 92 ms |

The two complete pairs moved in opposite directions. In the second pair,
the control exhausted its 25-second receipt lookup budget with the outcome
still unknown. All five completed trials confirmed all 32 enum identities
and exact receipts after cold quorum recovery. Both cold data voters
verified all 16 counters and 16 deletions in each completed trial.
[Per-trial results and executable digests](https://github.com/antflydb/antfly/blob/d27f72234f7c4fce1e6a865ce02961a3e2b32918/zig/bench/consensus/results/hosted-enum-catalog-read-reuse-2026-12-13-macos-arm64.jsonl)

The named-type DDL path now records submission at the metadata proposal
boundary. The gateway returns a retryable rejection when it has proof and
a receipt when admission is uncertain.

Two alternating pairs repeated the mixed enum workload above with
`--mixed-catalog-creates 16` and `-Dstrip=true` on macOS arm64. All four
trials confirmed all 16 enum receipts through two endpoints after a cold
metadata quorum restart and checked 16 counters and 16 deletions on both
cold data voters. One QuePaxa trial retried a confirmed rejection. In two
earlier pairs, one trial per engine exhausted the receipt lookup budget
with an unknown outcome. None of the four new trials reproduced that failure.

| Stack | Data ops/s across two trials | Creates/s | Create p99 | Cold enum receipt verification |
| --- | ---: | ---: | ---: | ---: |
| Raft | 217.26–222.28 | 42.62–49.90 | 111–182 ms | 3.66–3.76 s |
| QuePaxa | 194.89–226.16 | 16.81–25.32 | 223–570 ms | 1.34–1.42 s |

[Per-trial results and executable digests](https://github.com/antflydb/antfly/blob/d27f72234f7c4fce1e6a865ce02961a3e2b32918/zig/bench/consensus/results/hosted-enum-admission-2026-12-15-macos-arm64.jsonl)

The public sequence recovery scenario exercises CREATE, NEXTVAL, a
byte-for-byte retry of a counter mutation after cold quorum restart,
concurrent allocations, ALTER RESTART, and DROP. The data gateways use
all three metadata endpoints while the scenario leaves the first metadata
voter stopped. Run from `zig/` with `engine=raft` or `engine=quepaxa`.

```sh
mkdir -p .zig-cache/tmp
TMPDIR="$PWD/.zig-cache/tmp" python3 -u bench/consensus/hosted_catalog_recovery.py \
  zig-out/bin/antfly-metadata --data-binary zig-out/bin/antfly-data \
  --metadata-backend "$engine" --data-backend "$engine" --sql-sequence
```

Both stacks passed this scenario with stripped macOS arm64 metadata builds
that use slot-bound proposals on QuePaxa. A separate matched mixed enum
pair also recovered all 16 enum receipts through two endpoints per engine.
The cold data voters verified 16 counters and 16 deletions per stack.
[Recovery results and executable digests](https://github.com/antflydb/antfly/blob/d27f72234f7c4fce1e6a865ce02961a3e2b32918/zig/bench/consensus/results/hosted-journaled-catalog-2026-12-15-macos-arm64.jsonl)

Use `--sql-journaled-ddl` with the same backend selectors to verify table,
role, extension, and native index receipts through two gateways after a
cold metadata restart. The fixture registers an immutable WASM package and
calls its SQL function before and after recovery. On QuePaxa, the fixture
[activates quorum routine reads](../../../docs/design/tenant-placement-controller.md#replicated-ranked-sql-activation)
with all voters online. Both cold survivors must report the original
activation epoch before serving the function. Set `ANTFLY_WASMTIME_LIB` to the
Wasmtime C API library when it is installed outside the system library paths.
Both stacks recovered all four receipts with the stripped macOS arm64
builds. Each gateway also confirmed that a fresh nonce for the same object
still had an unknown outcome.
[Cold recovery results and executable digests](https://github.com/antflydb/antfly/blob/d27f72234f7c4fce1e6a865ce02961a3e2b32918/zig/bench/consensus/results/hosted-journaled-ddl-2026-12-15-macos-arm64.jsonl)

At 16 data clients, two interleaved pairs per condition ran 25 indexed
update and strong-read cycles per client, with the writer admission limit set
to 32 and up to eight concurrent reads per reader across two voters. The
loaded runs added eight catalog creates, all of which committed during the
timed data interval. All eight trials passed cold recovery. The table shows
medians of per-trial measurements from stripped macOS arm64 Debug builds.

| Stack | Catalog creates | Data ops/s | Update p99 | Strong read p99 | DDL p99 |
| --- | ---: | ---: | ---: | ---: | ---: |
| Raft | 0 | 364 | 93 ms | 93 ms | — |
| Raft | 8 | 326 | 118 ms | 98 ms | 62 ms |
| QuePaxa | 0 | 439 | 90 ms | 92 ms | — |
| QuePaxa | 8 | 438 | 119 ms | 81 ms | 57 ms |

At 32 clients with 32 catalog creates, the initial runs exposed request
concurrency failures. Raft completed one of two control runs and neither
loaded run. QuePaxa completed both controls and one of two loaded runs.
The failed Raft batches reported `ConcurrencyUnavailable` during catalog
refresh before proposal. The failed QuePaxa DDL returned an internal SQL
error.

The next runs mapped request concurrency failures before batch proposal and
before sequence mutation to retryable admission errors. Three of four trials
then timed out observing an uncertain DDL receipt on the writer. After moving
receipt observation to a second voter, both QuePaxa runs passed at 338 and
354 data ops/s. Each run confirmed all 32 creates during the data workload and
verified them after cold recovery. Both Raft runs exhausted the lookup budget
for an uncertain receipt.

A diagnostic Raft run reproduced the failure and traced it to local
concurrency saturation during metadata authority discovery, before the
sequence mutation was sent. The client now receives a retryable SQL
`55P03` for that definite non-admission. Errors after possible delivery
still preserve the original recovery token.

In two interleaved rerun pairs, QuePaxa completed both trials at 451.68 and
452.20 data ops/s. One QuePaxa trial retried a `55P03` response and finished
every catalog write. Raft completed the first trial at 326.10 data ops/s.
All three passing trials confirmed 32 catalog creates during the timed data
workload and verified them after a cold metadata restart. The second Raft
trial still encountered an uncertain receipt, and all nine lookup attempts
were unavailable. Only the first pair yielded a matched throughput comparison.

The next build preserves the distinction between a successful lookup with
no retained outcome and an unavailable lookup. In the 16-client probe,
the previous Raft binaries resolved the committed receipt but timed out
on the unsubmitted nonce. The rebuilt metadata server returned an unknown
outcome for that nonce with both the previous and rebuilt data servers.
Catalog forwarding also preserves the HTTP server's explicit dispatch
rejection while keeping ambiguous transport failures eligible for observation.

All four subsequent 32-client runs passed, including the exact receipt
checks and cold recovery of all 32 creates per trial. Across the two
interleaved pairs, median data throughput was 168 ops/s for Raft and
263 ops/s for QuePaxa. The median per-trial p99s for update, strong read,
and DDL were 1,395 ms, 309 ms, and 1,090 ms on Raft and 808 ms, 177 ms,
and 657 ms on QuePaxa.
[Per-trial results and executable digests](https://github.com/antflydb/antfly/blob/d27f72234f7c4fce1e6a865ce02961a3e2b32918/zig/bench/consensus/results/hosted-stack-catalog-load-2026-12-11-macos-arm64.jsonl)

#### Indexed lifecycle scaling with concurrent DDL

At revision `27604e952e`, two alternating pairs at each concurrency
compared the complete Raft and QuePaxa stacks on one macOS arm64 workstation
with 14 logical CPUs. Both server roles were built with `-Dstrip=true`.
The workload above used `--mixed-rows 32 24` or `--mixed-rows 64 12`,
`--mixed-read-concurrency 16`, and the same write admission limit of 32.
Each trial completed 768 cycles of three writes and three strong reads,
alongside 32 sequence creates from four catalog clients.

| Data clients | Stack | Data ops/s | Creates/s | Update p99 | Read-after-update p99 | DDL p99 | First cold read |
| ---: | --- | ---: | ---: | ---: | ---: | ---: | ---: |
| 32 | Raft | 258 | 9.24 | 1,404 ms | 302 ms | 2,326 ms | 3.73 s |
| 32 | QuePaxa | 392 | 35.15 | 762 ms | 164 ms | 456 ms | 1.84 s |
| 64 | Raft | 288 | 11.80 | 1,558 ms | 1,804 ms | 1,177 ms | 3.69 s |
| 64 | QuePaxa | 499 | 10.65 | 537 ms | 206 ms | 1,429 ms | 2.68 s |

Table values are medians of individual trial summaries. QuePaxa delivered
1.52× the Raft data throughput at 32 clients and 1.74× at 64. At 64
clients it also recorded 8,586 and 9,982 HTTP write dispatch retries across
its two trials. Four concurrent catalog clients completed all 32 creates
during each timed data run. Both cold data voters verified every counter
and deletion, and all 256 catalog receipts survived cold metadata restart.
[Per-trial results and executable digests](https://github.com/antflydb/antfly/blob/d27f72234f7c4fce1e6a865ce02961a3e2b32918/zig/bench/consensus/results/hosted-stack-indexed-catalog-scaling-2026-12-13-macos-arm64.jsonl)

Two interleaved pairs at `1b1ec9dfa6` used both complete stacks with
`-Dstrip=true`. The run used `--mixed-rows 16 24 --mixed-default-full-text
--mixed-row-lifecycle --mixed-catalog-creates 8 --mixed-catalog-concurrency 2
--mixed-write-admission-limit 32 --mixed-read-concurrency 8 --mixed-read-voters 2`.
Median data throughput was 378 ops/s on Raft and 424 ops/s on QuePaxa.
Each engine led one pair. Median catalog throughput was 65 creates/s
on Raft and 28 creates/s on QuePaxa. All four trials recovered the counters,
deletions, and exact catalog receipts on cold quorums.
[Per-trial results and executable digests](https://github.com/antflydb/antfly/blob/d27f72234f7c4fce1e6a865ce02961a3e2b32918/zig/bench/consensus/results/hosted-stack-direct-receipts-2026-12-15-macos-arm64.jsonl)

A QuePaxa-only comparison used that same workload and data executable
with metadata builds before and after `8e0cfb6f4d`. The new build answers
sequence preparation from decoder activation for the exact membership.
All four trials passed the cold checks. Median catalog throughput was
22.47 creates/s before the change and 22.70 after it. Each build had one
trial with two relation-publication admission retries and a catalog p99
above one second. Median data throughput was 468 ops/s before the
change and 416 after it.
[Per-trial results and executable digests](https://github.com/antflydb/antfly/blob/d27f72234f7c4fce1e6a865ce02961a3e2b32918/zig/bench/consensus/results/hosted-sequence-prepare-2026-12-15-macos-arm64.jsonl)

At `1b156a8e66`, QuePaxa metadata ran up to eight consecutive completed
relation-reconciliation rounds before yielding. Each round still reads a fresh
cut and waits for durable application. Scans and retryable failures end the
burst. Four alternating pairs of fresh three-voter catalogs measured the time
from the first observation that all voters were ready to the first successful
sequence snapshot. The median fell from 1,599 ms to 315 ms. Measured from the
first process launch, the same snapshot took a median of 1,716 ms before and
2,081 ms after. Every trial recovered the same sequence snapshot on a cold
metadata quorum.

Two alternating pairs repeated the indexed lifecycle workload with the same
data executable. Median catalog throughput went from 22.96 to 46.42 creates/s
and data throughput went from 471 to 468 ops/s. Per-trial catalog p99s went from
78.5 and 1,077.6 ms to 60.9 and 57.6 ms. The slower baseline trial retried
relation-publication admission twice. Neither candidate trial had that retry.
All four trials recovered the indexed row state and exact catalog receipts on
cold quorums. Both metadata builds used `-Dstrip=true`.
[Per-trial results and executable digests](https://github.com/antflydb/antfly/blob/d27f72234f7c4fce1e6a865ce02961a3e2b32918/zig/bench/consensus/results/hosted-relation-rounds-2026-12-15-macos-arm64.jsonl)

Two alternating Raft and QuePaxa pairs at `3aa978f955` ran the 32-client
indexed lifecycle workload above, with 32 sequence creates from four
catalog clients. Both runs used the same server executables, built with
`-Dstrip=true`.

| Stack | Data ops/s | Creates/s | Update p99 | Read-after-update p99 | DDL p99 | First cold read |
| --- | ---: | ---: | ---: | ---: | ---: | ---: |
| Raft | 339 | 16.78 | 911 ms | 229 ms | 1,699 ms | 3.69 s |
| QuePaxa | 549 | 34.51 | 199 ms | 107 ms | 607 ms | 1.78 s |

Table values are medians of individual trial summaries. All four trials
verified 32 final counters and 32 deletions on a cold data quorum and
all 32 catalog create receipts on a cold metadata quorum.
[Per-trial results and executable digests](https://github.com/antflydb/antfly/blob/d27f72234f7c4fce1e6a865ce02961a3e2b32918/zig/bench/consensus/results/hosted-settled-proposals-2026-12-15-macos-arm64.jsonl)

The same 64-client profile also exercised a temporary 25 ms wait for a
buffered HTTP/1 request to obtain a handler permit. The experiment set
`h1_request_admission_wait_ms` in the public data listener and kept its 32
handler permits. Metadata used the same stripped binary throughout.

| Stack | Pair | Data ops/s, control to wait | Write dispatch retries, control to wait | Creates/s, control to wait |
| --- | ---: | ---: | ---: | ---: |
| QuePaxa | 1 | 456 to 483 | 11,530 to 3,234 | 12.41 to 9.13 |
| QuePaxa | 2 | 471 to 509 | 12,056 to 2,138 | 8.11 to 7.32 |
| Raft | 1 | 285 to 250 | 1,189 to 722 | 11.65 to 9.46 |

All six trials passed the cold data and metadata checks. The wait reduced
write dispatch retries in each pair. Both QuePaxa pairs lost catalog
throughput, and the Raft pair lost data and catalog throughput. The
experiment was reverted after these runs.
[Per-trial results and executable digests](https://github.com/antflydb/antfly/blob/d27f72234f7c4fce1e6a865ce02961a3e2b32918/zig/bench/consensus/results/hosted-stack-http-admission-wait-2026-12-13-macos-arm64.jsonl)

#### Paired failover trials

Run from `zig/` on an otherwise idle host. Supply a new output directory.
The runner selects the same combined executable for both roles and checks
its SHA-256 before and after every trial. Two rounds reverse engine order
to reduce bias from running one engine first. Each engine starts with a
fresh cluster for independent writes, row lifecycle, contended writes, concurrent
catalog changes, metadata voter loss with one or four catalog clients, and data
voter loss.

```sh
zig build antfly -Doptimize=ReleaseFast -Dstrip=true -Dlocal-inference=false
uv run --no-project --with psutil python bench/consensus/hosted_failover_comparison.py \
  zig-out/bin/antfly .zig-cache/paired-failover
```

After every cold check passes, `comparison.json` contains raw trials and
`trial_medians` grouped by profile and engine. Each latency summary is the
median of the individual trial p99s. Mixed throughput counts updates and
strong reads. The data voter crash profile counts acknowledged writes per
second and records time to the first acknowledgement for a write dispatched
after the fault. For metadata loss, update acknowledgement and catalog
commit times are reported separately. Allocated storage appears only when
both voter roles report block counts in every trial for that engine and profile.

The default uses 16 clients and 25 iterations each. The `row_lifecycle`
profile runs an update, insert and delete in each iteration. A strong read
follows every mutation. Each client owns a counter and reuses a second key
after deleting it. The runner reports separate p99s for all six operations,
total data operations per second and the longest gap across all write
acknowledgments. It verifies the counters, deleted keys and full-text index
again after cold recovery. Use `--profile row_lifecycle --pairs-per-client 25`
for 1,200 writes and 1,200 reads per trial.

Other mixed profiles issue one write and one read per iteration. Use `--profile contended --pairs-per-client 150 --rounds 4` to run
only the shared-key workload with 2,400 increments and 2,400 strong reads
per trial. The driver alternates engine order and verifies the requested
counts after restart. The sampler reports host CPU utilization over the
same interval as voter sampling. This includes the clients and unrelated
processes. Failed workloads emit resource diagnostics to the trial log.
The independent and contended workloads and the metadata fault trial also
create 16 sequences serially and verify all 17 catalog receipts including
setup. The `catalog_concurrent` profile runs four SQL clients creating
16 distinct sequences each alongside the independent data clients. At least
one create must commit during data traffic. Cold recovery checks all 65 sequence
identities in pages of up to 64. Both endpoints must return every timed
receipt exactly and report the setup token as unknown after it leaves the
[64-outcome window](../../pkg/antfly/src/system_catalog/sequence_outcomes.zig).

The `catalog_concurrent_crash` profile uses the same four sequence
clients. After eight acknowledgements each, the three peers wait while the
injector locates the metadata leader or work owner. The injector releases
the peers and stops the voter when the first peer sends its next SQL request
body. Clients read replies immediately. The measured request intervals must
still show at least one catalog operation spanning the fault. The midpoint
wait is outside per-request latency but inside total workload time.

This synchronization was added after a December 24 trial had 56 catalog
commits before the fault and eight after it, with no operation in flight.
The comparison driver rejected that trial. Earlier measurements below used
unsynchronized clients and the same overlap check.
The harness looks up an ambiguous CREATE by its original token for up to
25 seconds without reissuing the statement. An unresolved operation must
span the fault, remain unknown on both gateways after restart, and have
no corresponding object at the cold catalog read. Pending work, lookup
timeouts alone, or mismatched observations fail the trial. Absence at
this cut does not prove rejection. Only confirmed creates contribute to
the latency distribution and throughput numerator. Time spent waiting for
unresolved outcomes remains in the throughput denominator.

On December 23 the stripped `c30cc73879` binary completed two rounds with
`--profile catalog_concurrent_crash --pairs-per-client 75` on a shared
macOS host. Three catalog operations spanned each fault. In round one
each engine confirmed 62 creates, with two still unknown at the cold read.
Both recovered all 63 receipts including setup. In round two both engines
confirmed all 64 timed creates and expired only the setup receipt. All
four trials recovered every one of the 1,200 acknowledged row updates.

The contended profile adds `--mixed-contended` to the steady command. All
16 clients increment the same document. Each transform increments the total
and a writer-specific counter together, then sets the writer ID and search
label. Each strong read must include the client's latest increment, preserve
every contribution that client has seen, and match the sum and last writer's
label. After timing ends, the checker orders all snapshots by total count
and verifies that all increments and reads admit a single order
consistent with their invocation and response times. It checks the indexed
last writer at each prefix. This covers the counter history only. Catalog
operations and index queries are checked separately.
Both cold data voters must recover every increment from each writer
and the final index entries. The extra fields add work, so compare backends
within this profile. The independent workload still uses one document per
client.

When an independent or shared-key increment is unconfirmed, the harness stops starting new
increments, drains the writers and reads the affected counters from each
configured reader with `read_index`. The log records keys, attempted and observed
counts even if a different client failed first. All diagnostic reads share
a 60-second budget. Only the diagnostic GET can
wait up to 30 seconds for local ports to recycle after `EADDRNOTAVAIL`.
An older counter cannot rule out a later commit. The trial fails regardless
of the observations and never resubmits an ambiguous increment.

The data fault trial accounts separately for acknowledged writes and
ambiguous outcomes.
Compare engines within each profile. Data voter loss measures acknowledged
writes per second while the other profiles measure mixed operations per
second. The runner retains individual logs and writes `comparison.json`
only after every trial passes cold verification. The report includes the
commands, throughput, latency percentiles, voter resources and interruption
timings. These trials start with three live voters per group. After each
cold verification and process shutdown, `retained_storage` records logical
file sizes under each voter's data or metadata directory, including the
offline voter. The totals exclude process logs and symlinks. They measure
retained files at that cut. Where the filesystem provides block counts,
`allocated_voter_bytes` and `allocated_total_bytes` report regular-file
allocation in bytes from `st_blocks`. A hard link counts once per inode
within each voter and once across the role total. Separate inodes may
share copy-on-write extents, so these figures cannot predict free space
after deletion. Use the sampled disk counters below for live traffic.

The voter resource sampler records `initial` and `final` RSS, thread counts
and live voter counts for each role and the whole cluster. These samples
bracket the measured workload before cold verification. They include
setup state at the start and can include outstanding background work at
the end. Check voter counts before interpreting any drop during failover.

#### Native append sync time

Run a separate comparison with `--trace-append-sync` to measure how long
the storage engine spends inside each native LSM append's `File.sync`.
Use the same binary, profile, clients and workload size as the baseline.

```sh
uv run --no-project --with psutil python bench/consensus/hosted_failover_comparison.py \
  zig-out/bin/antfly .zig-cache/paired-sync --trace-append-sync \
  --rounds 2 --pairs-per-client 75 --cooldown-seconds 65
```

The sampler counts complete records written to the original voter logs
during the resource sample, including the last records of a killed voter.
`append_sync_calls` and `append_sync_ns` cover the cluster. The `data_`
and `metadata_` fields give the role totals. Divide nanoseconds by calls
within a trial for mean sync time. Concurrent waits can overlap, so the
sum can exceed elapsed wall time. Background appends count too. These
figures exclude directory syncs, checkpoint file syncs and other paths
outside native LSM appends.

The driver rejects a failed sync or missing measurements for an active
role. The public data voter crash workload can leave metadata idle.
Diagnostic logging adds disk traffic and runs after each timed call.
Use the uninstrumented run for throughput, latency and resource comparisons.

#### Buffered HTTP worker comparison on macOS arm64, December 24

The buffered client in `8fa6f2ee51` runs the deadline wait on its caller.
The task that owns the socket remains independently cancellable during
DNS, connect and response reads. Streaming and shorter connect deadlines
still have their own watchdogs. The previous binary is the stripped
ReleaseFast midpoint build below. The new stripped ReleaseFast build
also contains the read timeout refactor in `40d2ad26aa`. Its SHA-256 is
`7921d8f4b17c68ecb08753dbc146b85acb23a65e68f55e2870369f2839337d2c`.

All [16 contended trials](https://github.com/antflydb/antfly/blob/d27f72234f7c4fce1e6a865ce02961a3e2b32918/zig/bench/consensus/results/hosted-buffered-http-2026-12-24-macos-arm64.jsonl)
passed cold verification. Run `hosted_failover_comparison.py` with
`--profile contended --pairs-per-client 75 --rounds 2 --cooldown-seconds 12`
in four blocks using the previous, new, new and previous builds. Each
block reverses engine order on its second round. All 16 clients increment
one indexed counter and perform strong reads. Each cell gives the median
of four trials. Both peak columns use simultaneous samples of six voters.
The thread peak can occur at a different time from the RSS peak.

| Build | Engine | Mixed ops/s | Write p99 ms | Read p99 ms | Voter CPU s | Peak threads | Peak RSS MiB |
|---|---|---:|---:|---:|---:|---:|---:|
| Previous | Raft | 541.5 | 73.5 | 87.3 | 25.9 | 444 | 1536.2 |
| New | Raft | 540.3 | 71.4 | 89.9 | 25.6 | 440 | 1458.9 |
| Previous | QuePaxa | 571.8 | 82.1 | 174.1 | 19.7 | 800 | 2152.0 |
| New | QuePaxa | 813.2 | 57.3 | 49.6 | 15.0 | 724.5 | 2498.4 |

QuePaxa used fewer peak threads and had higher median peak RSS. The
shared host showed substantial variation. The first QuePaxa baseline
ran at 239 mixed ops/s with 1826 ms write p99. An isolated run is needed
to attribute a throughput or memory change to the HTTP implementation.

An [earlier run without cooldown](https://github.com/antflydb/antfly/blob/d27f72234f7c4fce1e6a865ce02961a3e2b32918/zig/bench/consensus/results/hosted-buffered-http-interrupted-2026-12-24-macos-arm64.jsonl)
stopped during trial nine. On the new binary the Raft leader reported
commit and applied indexes of 655 when proposals 656–658 timed out. Eight
outbound messages were pending. Both readers subsequently observed all
three increments. The client neither resubmitted them nor counted them
as acknowledged. The logs do not establish the cause of the commit delay.
The table excludes this entire interrupted run.

The [isolated voter-loss trials](https://github.com/antflydb/antfly/blob/d27f72234f7c4fce1e6a865ce02961a3e2b32918/zig/bench/consensus/results/hosted-buffered-http-voter-loss-2026-12-24-macos-arm64.jsonl)
used the same new binary with `--profile public_voter_crash --rounds 2
--pairs-per-client 75 --cooldown-seconds 65`. Both majorities recovered
all acknowledged writes. Two unacknowledged QuePaxa writes were present,
so both are excluded from the acknowledged rates. The first new write
column measures from voter loss to acknowledgement of a write dispatched
after the loss. The shared machine was also running builds during part of
this comparison. Rates and latencies are medians across two trials.

| Engine | Acknowledged writes recovered | Unacknowledged present / absent | Ack/s | Write p99 ms | Strong read p99 ms | First new write ms |
|---|---:|---:|---:|---:|---:|---:|
| Raft | 2,389 | 0 / 11 | 110.8 | 428.9 | 3546.8 | 4079.8 |
| QuePaxa | 2,392 | 2 / 6 | 329.3 | 68.2 | 45.6 | 24.1 |

Two previous full comparisons stopped during untimed Raft cold verification.
The first exhausted local client ports. The second timed out reading while
voters reported address unavailability. The verifier retries a local
`EADDRNOTAVAIL` on the strong GET within the same 12-second deadline
per key and voter. It reports the retry count and still fails on a socket
timeout. All four isolated trials reported zero port retries.

#### Coordinated catalog fault on macOS arm64, December 24

The [24 trials](https://github.com/antflydb/antfly/blob/d27f72234f7c4fce1e6a865ce02961a3e2b32918/zig/bench/consensus/results/hosted-paired-midpoint-2026-12-24-macos-arm64.jsonl)
used a stripped ReleaseFast build at `2dceb856c1` with SHA-256
`39d0fca50dadfd7da8fe53c4778cf71cd0081e0135a5b4b7ce94aa1430d595a8`.
Both correctness suites had finished. The development machine was still
shared with other processes. The driver used `--pairs-per-client 75`
and `--rounds 2` and reversed engine order in round two. The concurrent
catalog crash workload used the midpoint synchronization described above.

Each cell is the median of two trial measurements. Rate counts mixed
updates and strong reads per second, except for data voter loss where it
counts acknowledged writes per second. Latencies are in milliseconds.
CPU measures sampled voter CPU seconds. RSS and retained allocation are
in MiB.

| Profile | Engine | Rate | Write p99 | Read p99 | Creates/s | Create p99 | CPU | Peak RSS | Allocated |
|---|---|---:|---:|---:|---:|---:|---:|---:|---:|
| steady | Raft | 673.9 | 58.8 | 68.0 | 66.2 | 38.9 | 24.2 | 1576.9 | 17.2 |
| steady | QuePaxa | 853.6 | 48.6 | 46.3 | 85.4 | 25.2 | 16.5 | 2538.8 | 8.8 |
| contended | Raft | 603.4 | 79.3 | 81.3 | 57.6 | 46.2 | 26.1 | 1587.2 | 17.4 |
| contended | QuePaxa | 824.6 | 93.5 | 67.3 | 81.2 | 23.1 | 16.4 | 2680.5 | 9.5 |
| catalog_concurrent | Raft | 579.6 | 109.7 | 108.7 | 191.5 | 63.2 | 25.4 | 1449.9 | 16.4 |
| catalog_concurrent | QuePaxa | 852.3 | 143.4 | 44.8 | 124.1 | 82.1 | 16.7 | 1931.4 | 10.3 |
| metadata_crash | Raft | 275.2 | 100.3 | 1277.1 | 3.0 | 5036.1 | 22.3 | 967.6 | 16.6 |
| metadata_crash | QuePaxa | 810.4 | 54.7 | 82.1 | 48.5 | 42.3 | 15.7 | 1666.9 | 8.1 |
| catalog_concurrent_crash | Raft | 283.7 | 106.4 | 2336.9 | 12.5 | 4819.7 | 22.8 | 1477.6 | 16.2 |
| catalog_concurrent_crash | QuePaxa | 793.2 | 115.6 | 51.9 | 121.1 | 86.6 | 16.2 | 2501.2 | 7.9 |
| public_voter_crash | Raft | 133.5 | 170.8 | 4264.4 | — | — | 29.0 | 1183.6 | 19.8 |
| public_voter_crash | QuePaxa | 376.4 | 72.4 | 38.0 | — | — | 13.9 | 1700.0 | 10.9 |

| Time from voter loss (ms) | Raft | QuePaxa |
|---|---:|---:|
| First new update acknowledgement after metadata loss | 5,021.5 | 22.8 |
| First new catalog commit after metadata loss | 5,040.5 | 28.8 |
| First new catalog commit with four clients after metadata loss | 4,789.3 | 37.6 |
| First new write acknowledgement after data loss | 4,571.2 | 23.3 |

Each concurrent catalog fault crossed three requests. All 64 timed
creates were confirmed in each trial. Cold data majorities recovered
all 2,383 acknowledged Raft writes and 2,391 acknowledged QuePaxa writes
in the data voter fault trials. One unacknowledged Raft write was present
after recovery. Both live-write and index-backlog rolling restart tests
passed on both engines from the earlier stripped `c30cc73879` build.

QuePaxa handled 27% more steady operations and 37% more shared-key
operations per second in this run. Its shared-key update p99 was higher,
its sampled peak RSS was higher in all six profiles, and four concurrent
catalog clients created fewer sequences per second without a fault.
The earlier overlapping runs below show substantial host sensitivity.
These measurements do not establish a deployment-wide speedup.

#### Mixed writes and cold recovery on a shared macOS arm64 host, December 24

All [24 trials](https://github.com/antflydb/antfly/blob/d27f72234f7c4fce1e6a865ce02961a3e2b32918/zig/bench/consensus/results/hosted-paired-failover-2026-12-24-macos-arm64.jsonl) passed cold verification using
one stripped ReleaseFast executable with SHA-256
`c64c22e2d21dfcbbc5e2b8227dfe159863e269e912bb3a73460ca411bd5bce16`.
The driver ran with `--pairs-per-client 75 --rounds 2` and reversed
engine order for the second round. Distributed tests shared the host.
Treat these measurements as diagnostics. A release comparison needs
an isolated rerun.

Each value is the median of two trials. Rate counts mixed updates and
strong reads per second except for data loss, which counts acknowledged
writes per second. Latencies are milliseconds. CPU is sampled voter CPU
time in seconds. RSS and retained allocation are in MiB.

| Profile | Engine | Rate | Write p99 | Read p99 | Creates/s | Create p99 | CPU | Peak RSS | Allocated |
|---|---|---:|---:|---:|---:|---:|---:|---:|---:|
| steady | Raft | 358.6 | 213.1 | 234.2 | 25.2 | 560.2 | 27.4 | 1456.3 | 17.5 |
| steady | QuePaxa | 475.9 | 134.6 | 136.6 | 33.3 | 67.0 | 18.9 | 2402.2 | 10.2 |
| contended | Raft | 354.2 | 132.5 | 156.1 | 40.7 | 53.3 | 30.2 | 1413.6 | 16.8 |
| contended | QuePaxa | 360.6 | 204.8 | 501.0 | 16.6 | 323.0 | 20.4 | 2191.9 | 9.5 |
| catalog_concurrent | Raft | 334.6 | 192.5 | 227.3 | 88.3 | 573.4 | 29.7 | 1306.6 | 16.5 |
| catalog_concurrent | QuePaxa | 462.3 | 144.1 | 94.6 | 101.2 | 94.0 | 19.4 | 2443.6 | 10.4 |
| metadata_crash | Raft | 193.3 | 1637.8 | 2842.1 | 3.3 | 4502.7 | 25.2 | 1224.0 | 16.9 |
| metadata_crash | QuePaxa | 418.8 | 231.2 | 139.7 | 28.2 | 106.0 | 18.2 | 1636.7 | 8.1 |
| catalog_concurrent_crash | Raft | 231.5 | 289.1 | 256.3 | 8.5 | 4053.9 | 27.2 | 1123.1 | 16.2 |
| catalog_concurrent_crash | QuePaxa | 417.6 | 138.4 | 119.3 | 2.5 | 160.7 | 25.6 | 2422.0 | 8.4 |
| public_voter_crash | Raft | 92.9 | 315.7 | 5011.5 | — | — | 32.1 | 1471.1 | 20.1 |
| public_voter_crash | QuePaxa | 220.3 | 214.3 | 68.4 | — | — | 16.7 | 2258.4 | 11.4 |

Shared-key throughput was close in both rounds. QuePaxa strong read p99
varied from 886 to 116 ms. After data voter loss the first newly dispatched
write was acknowledged after 5,176 ms on Raft and 24 ms on QuePaxa.
Cold recovery found all 2,383 Raft and 2,397 QuePaxa acknowledged writes
across the four data fault trials. One unacknowledged Raft write was also
present.

With one catalog client, the first new catalog commit after metadata loss
took 4,510 ms on Raft and 115 ms on QuePaxa. With four clients, one Raft
and two QuePaxa creates remained unknown at the cold read. Their objects
were absent at that point. The time spent reconciling them reduced measured
catalog throughput. The driver never reissued these operations.

Both engines also passed rolling restarts from the earlier stripped
`c30cc73879` build to this executable with live writes, catalog receipts
and index backlog replay. Both builds precede the first QuePaxa release.

#### Shared replication contracts under host load, December 23

The stripped ReleaseFast server from `c30cc73879` had SHA-256
`74bed7b7bdbd5666e6a0956d2fc08e1728ce9260f7087fb67176d55f68c665c3`.
The five original profiles ran in both engine orders with 16 clients and
25 pairs per client. All 20 trials passed cold verification. Other builds were active
on this macOS host. Sampled host CPU utilization ranged from 83.3% to
100%. Repeat on an isolated host before making a release decision.

Each cell gives Raft / QuePaxa medians across two trials. The last row
counts acknowledged writes per second. The other rows count mixed data
operations per second. CPU and peak RSS cover the voter processes.

| Workload | Rate/s | Write p99 ms | Read p99 ms | CPU s | Peak RSS MiB | Allocated MiB after shutdown |
| --- | ---: | ---: | ---: | ---: | ---: | ---: |
| Independent | 427 / 404 | 120 / 238 | 110 / 216 | 8.91 / 8.02 | 1061 / 1542 | 8.7 / 4.2 |
| Shared key | 422 / 402 | 109 / 151 | 114 / 119 | 9.66 / 8.60 | 730 / 1932 | 8.7 / 3.8 |
| Concurrent catalog | 369 / 305 | 233 / 225 | 111 / 120 | 9.89 / 10.32 | 737 / 1278 | 8.5 / 4.8 |
| Metadata voter loss | 116 / 366 | 2127 / 164 | 4506 / 96 | 9.75 / 7.09 | 657 / 1201 | 8.4 / 3.9 |
| Data voter loss | 62 / 205 | 506 / 253 | 4596 / 62 | 14.03 / 6.43 | 792 / 1058 | 6.7 / 3.8 |

Concurrent sequence creation reached 84 / 39 creates per second with
557 / 639 ms p99. After metadata voter loss, the first newly dispatched
update was acknowledged after 4514 / 132 ms and the first new catalog
commit took 4499 / 68 ms. After data voter loss, the first newly dispatched
write was acknowledged after 4075 / 40 ms. The cold majorities recovered
all 792 / 783 acknowledged writes across the two data fault trials.
Of the 8 / 17 writes without acknowledgement, 1 / 0 were present at
verification. The harness never counted those writes as successful.

#### Dedicated metadata peer listener, December 23

The QuePaxa catalog peer listener in `b4bf08002a` executes an admitted
HTTP/1 request on the connection task. It retains the request permit,
socket deadlines and shutdown notification. The public API, Raft and
HTTP/2 retain their existing dispatch behavior. The [server regression](../../lib/httpx/src/server/server.zig)
uses an unavailable request executor, saturates the permit and signals
shutdown during a handler that must complete its own I/O before joining.

All [16 interleaved trials](https://github.com/antflydb/antfly/blob/d27f72234f7c4fce1e6a865ce02961a3e2b32918/zig/bench/consensus/results/hosted-catalog-peer-2026-12-23-macos-arm64.jsonl)
passed the four-client workload and cold verification described below.
Blocks 1 and 4 used the journaled preflight build. Blocks 2 and 3 used
the stripped ReleaseFast peer build (SHA-256
`3591ec770a0f249299b57ddeb1d7718451a9bac9581580a358080822471c6b45`).
Only the test's handling of partial response reads changed after compilation.
The table gives medians across four trials per row on a shared macOS arm64
host. Thread counts and RSS are sampled peaks summed within each role.

| Build | Engine | Metadata threads | Metadata RSS MiB | Data RSS MiB | Creates/s | Create p99 ms | Data ops/s |
| --- | --- | ---: | ---: | ---: | ---: | ---: | ---: |
| Preflight | Raft | 162 | 479 | 983 | 131 | 291 | 433 |
| Preflight | QuePaxa | 410.5 | 1170 | 1336 | 102 | 78 | 571 |
| Peer | Raft | 165.5 | 584 | 997 | 171 | 55 | 445 |
| Peer | QuePaxa | 324 | 1045 | 1396 | 115 | 70 | 580 |

The new listener avoids a separate handler task per active peer connection.
The measurements show lower metadata thread counts alongside higher data
RSS and higher QuePaxa write p99 (142 to 169 ms). Both QuePaxa builds had
one trial with a statement-read retry and create p99 above one second.
Raft throughput also varied. These observations leave the net performance
effect uncertain.

A [three-round metadata loss run](https://github.com/antflydb/antfly/blob/d27f72234f7c4fce1e6a865ce02961a3e2b32918/zig/bench/consensus/results/hosted-peer-metadata-loss-2026-12-23-macos-arm64.jsonl)
on the same executable passed all six trials with a 20-second cooldown.
Every trial verified 400 increments and 17 catalog receipts after cold
restart. The first newly dispatched write acknowledgment arrived after
29–41 ms on QuePaxa and 3,507–4,303 ms on Raft. The first new catalog
commit took 24–40 ms on QuePaxa and 3,492–4,295 ms on Raft.

A preceding run failed in trial five when an independent Raft increment
returned HTTP 409 with an unknown outcome. That run lacked the per-key
observations needed to determine visibility. It remains a failure. The
harness now captures independent counters using the same strong-read
diagnostics as shared keys and still fails on the first ambiguous write.

The [five-round repeat](https://github.com/antflydb/antfly/blob/d27f72234f7c4fce1e6a865ce02961a3e2b32918/zig/bench/consensus/results/hosted-peer-metadata-loss-repeat-2026-12-23-macos-arm64.jsonl)
passed all ten trials on the same binary. Every cold verification again
covered 400 increments and 17 catalog receipts. First new acknowledgments
took 23–77 ms on QuePaxa and 3,131–4,405 ms on Raft. The failure did not
recur. Failed mixed workloads now also retain the last 16 uncertain
outcome messages separately from eight pre-admission refusals per voter.
This preserves group, index and phase diagnostics when deferred apply
messages fill the normal log tail. These voter logs alone do not identify
the outcome of an individual client request.

#### Concurrent catalog preflight, December 23

All [16 four-client trials](https://github.com/antflydb/antfly/blob/d27f72234f7c4fce1e6a865ce02961a3e2b32918/zig/bench/consensus/results/hosted-catalog-journal-2026-12-23-macos-arm64.jsonl)
passed on macOS arm64. Each block used `--profile catalog_concurrent
--rounds 2 --cooldown-seconds 20` with 64 sequence creates, 16 data
clients, indexed writes, strong reads and cold recovery. Within each block
the engine order was Raft, QuePaxa, QuePaxa, Raft. Blocks 1 and 4 used
the stripped ReleaseFast executable at `9af92eaa68` below. Blocks 2 and
3 used the same build settings at `17018bfe7e` (SHA-256
`885114f03dd2891779b599353a53e8d82ccf6688fb6e64ec65dd4d6e274b7de1`).
Each row reports medians over four trials. The three RSS and thread
figures cover the metadata voters at start, sampled peak and finish.

| Build | Engine | Creates/s | Create p99 ms | Data ops/s | Metadata CPU s | RSS MiB | Threads | Host busy |
| --- | --- | ---: | ---: | ---: | ---: | --- | --- | ---: |
| Baseline | Raft | 154 | 56 | 477 | 3.98 | 526 / 578 / 569 | 151 / 166 / 166 | 95% |
| Baseline | QuePaxa | 83 | 125 | 461 | 3.84 | 717 / 1144 / 896 | 228 / 400 / 400 | 94% |
| Candidate | Raft | 177 | 47 | 499 | 3.90 | 329 / 368 / 323 | 150 / 163 / 163 | 92% |
| Candidate | QuePaxa | 132 | 79 | 576 | 2.85 | 474 / 675 / 608 | 218 / 346 / 346 | 83% |

QuePaxa now checks whether another local commit overtook a journaled
catalog command during preflight. When it can check the voter immediately,
a known stale attempt returns to preflight before dispatch. The nonce for
this attempt has yet to be generated. Identified proposals still consult
their original receipt, and the voter still checks the prefix at submission.
The shared host ran at lower utilization during the candidate blocks and
Raft throughput also increased. These measurements cannot isolate a causal
speedup. Concurrent catalog throughput and metadata thread counts still
favor Raft.

#### Measuring catalog proposal contention

On QuePaxa metadata voters, a signed service GET to
`/internal/v1/catalog/journal-counters` returns cumulative local observations
for journaled system catalog, sequence counter and other proposals. Worker
publications use their own authority path. The counters reset with the
process. They cannot establish an individual command's outcome or authorize
a retry.

Steady catalog runs sample each voter's `system_catalog` counters after
warmup and after the timed workload. The per-voter differences appear in
`catalog_creates.system_catalog_proposals`. `superseded` counts preflight
attempts overtaken by a local commit. `prefix_changed` counts proposals
rejected at the conditional prefix check. `admission_error` and
`proposal_error` count other failures at each stage. `committed` counts
returned consensus receipts. The public workload independently verifies
application and recovery. Failure runs omit the counters because a dead
process cannot supply a final sample. Older builds returning 404 on all
voters omit them too.

Before the early rejection under the voter lock, a stripped Debug run
of 64 sequence creates with four concurrent clients
recorded 12 superseded preflights and 12 prefix changes across three
voters. The same workload with one catalog client recorded one superseded
preflight and nine prefix changes. Both recovered all 64 timed creates.
These counts include internal attempts invisible to client retry metrics.
A four-client repeat with early rejection recorded 16 superseded
preflights and 21 prefix changes, with all 64 commits served by one
voter. The counts do not measure the cost of a conflict. Fresh proposals
can now reject an old index under the voter lock before reconstructing
its prefix or encoding the command. The final prefix check remains in
place. Identified retries can still look up historical receipts.

#### Journal contention, December 24

All [32 stripped ReleaseFast trials](https://github.com/antflydb/antfly/blob/d27f72234f7c4fce1e6a865ce02961a3e2b32918/zig/bench/consensus/results/hosted-catalog-conflicts-2026-12-24-macos-arm64.jsonl)
passed cold verification on macOS arm64. The baseline at `c30cc73879`
used SHA-256 `74bed7b7bdbd5666e6a0956d2fc08e1728ce9260f7087fb67176d55f68c665c3`.
The candidate with the catalog changes at `742439a9a4` used
`a63dcd7669211577ef09f679ae51fe472e997457045bed2a4a28dfd096f20175`.
The first four blocks used baseline, candidate, candidate, baseline and
the next four reversed that order. Each block ran `--profile catalog_concurrent
--rounds 2 --pairs-per-client 25 --cooldown-seconds 5` in Raft, QuePaxa,
QuePaxa, Raft order. Each row reports medians over eight trials.

| Build | Engine | Creates/s | Create p99 ms | Data ops/s | Metadata CPU s | Peak RSS MiB | Peak threads | Host busy |
| --- | --- | ---: | ---: | ---: | ---: | ---: | ---: | ---: |
| Baseline | Raft | 136.05 | 78.19 | 441.11 | 4.20 | 577 | 164 | 91% |
| Baseline | QuePaxa | 78.71 | 100.54 | 459.59 | 3.88 | 982 | 298.5 | 92% |
| Candidate | Raft | 155.28 | 66.95 | 419.06 | 4.26 | 574 | 163 | 90% |
| Candidate | QuePaxa | 87.34 | 113.05 | 435.70 | 3.99 | 966 | 316.5 | 92% |

The candidate recorded 512 QuePaxa commits, 82 superseded preflights
and 99 prefix changes with zero other admission or proposal errors. Two
distributed qualification suites shared the host. Both engines showed
higher median catalog throughput in the candidate blocks and QuePaxa
showed higher p99. This comparison cannot isolate a speedup. The earlier
rejection saves encoding work on an already obsolete proposal. It leaves
the competing writes that cause conflicts in place.

#### Reusing an applied successor during catalog retries, December 24

A local experiment let a losing journaled mutation repeat its preflight
on a verified, locally applied extension of its original quorum read.
The final proposal still required an exact prefix match. The change was
removed because it did not show a clear advantage.

All 16 stripped ReleaseFast trials passed cold verification. Four blocks
alternated baseline, candidate, candidate, baseline on the shared macOS
arm64 host. Each used `--profile catalog_concurrent --rounds 2
--pairs-per-client 25 --cooldown-seconds 20`. The baseline at `38c41e3c7d`
used SHA-256 `4a7e8793b30217ea4e65eb3dd93026ce97762ab876ca7d7047bf1ac34b41f1e1`.
The experimental binary used
`fa3832ac1756f22d09dd74ea45315a5ae7c1b3ae063504933a298675c6d6769f`.
Local observations are in `results/hosted-journal-extension-local.json`.

Across four QuePaxa trials per build, median catalog creates/s moved
from 151.3 to 154.6 and median create p99 from 50.1 to 52.3 ms.
The unchanged Raft control varied from 200.6 to 129.3 creates/s.
One trial per engine in the second block recorded a pre-admission
statement read failure and a create p99 above one second. These times
include the client retry delay. Neither a rejected statement nor a slow
response by itself establishes where the server spent that time.

#### Sequence admission experiment, December 23–24

The [32 trials](https://github.com/antflydb/antfly/blob/d27f72234f7c4fce1e6a865ce02961a3e2b32918/zig/bench/consensus/results/hosted-sequence-preflight-2026-12-23-macos-arm64.jsonl)
used the same concurrent catalog workload with 25 pairs per data client
and five seconds of cooldown. The candidate let an administrative sequence
mutation wait once for another local mutation to finish, for at most
10 ms or the remaining request budget. After that it could proceed with
normal conditional admission. The first four blocks used baseline, candidate,
candidate, baseline. The next four reversed that order. Within each block
the order was Raft, QuePaxa, QuePaxa, Raft. Each row reports medians of
eight trials, including the median of the individual p99 values.

| Build | Engine | Creates/s | Create p99 ms | Data ops/s | Metadata CPU s | Peak RSS MiB | Peak threads | Host busy |
| --- | --- | ---: | ---: | ---: | ---: | ---: | ---: | ---: |
| Baseline | Raft | 120.44 | 90.49 | 397.35 | 4.21 | 528 | 167 | 97% |
| Baseline | QuePaxa | 86.69 | 101.97 | 453.69 | 3.62 | 914 | 318.5 | 97% |
| Candidate | Raft | 127.12 | 120.78 | 405.53 | 4.18 | 583 | 168.5 | 95% |
| Candidate | QuePaxa | 82.20 | 101.26 | 449.77 | 3.77 | 996 | 333 | 94% |

All trials passed cold verification. The first four blocks favored waiting,
but the effect reversed in the second set. The busy shared host and wide
trial spread limit the comparison. We removed the wait because it showed
no repeatable improvement. Stripped ReleaseFast SHA-256 values were
`74bed7b7bdbd5666e6a0956d2fc08e1728ce9260f7087fb67176d55f68c665c3`
for the baseline at `c30cc73879` and
`4662165704c2d496c9ca5f91dd3302de830752e777c733fee92331f75dd8852b`
for the experimental binary.

#### Statement capture follow-up on macOS arm64, December 23

The [20 short trials after the capture change](https://github.com/antflydb/antfly/blob/d27f72234f7c4fce1e6a865ce02961a3e2b32918/zig/bench/consensus/results/hosted-paired-capture-2026-12-23-macos-arm64.jsonl)
used one stripped ReleaseFast binary at `9af92eaa68` (SHA-256
`9af013287481265c17f0bbaec9a4cefae54e156fc5a023f5ce81530e8589d566`).
Both roles used the same engine with three voters each. The driver ran
`--rounds 2 --cooldown-seconds 20` and reversed engine order for round
two. All 20 trials passed cold verification. The host was heavily loaded,
with median host utilization above 96% in every engine/profile pair.
These are shared-host observations. Use a dedicated host for sizing.

Each cell reports the median of the two trials in **Raft / QuePaxa**
order. Data rates count mixed operations except during data voter loss,
where they count acknowledged writes. CPU seconds and peak RSS cover
the sampled voter processes. Allocated MiB sum the two role totals after
cold verification and shutdown.

| Profile | Data ops/s | Write p99 ms | Read p99 ms | Creates/s | Create p99 ms | CPU s | Peak RSS MiB | Allocated MiB |
| --- | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: |
| Independent keys | 227 / 339 | 221 / 287 | 217 / 116 | 44 / 35 | 73 / 72 | 9.0 / 7.5 | 1204 / 1784 | 9.0 / 4.2 |
| Shared key | 372 / 462 | 120 / 120 | 102 / 121 | 40 / 36 | 52 / 77 | 9.5 / 7.0 | 1165 / 1988 | 8.8 / 3.5 |
| Four catalog clients | 271 / 236 | 455 / 868 | 118 / 145 | 75 / 58 | 327 / 605 | 9.7 / 9.5 | 871 / 1485 | 8.7 / 4.4 |
| Metadata voter loss | 138 / 198 | 2311 / 1238 | 3895 / 538 | 4 / 24 | 3799 / 88 | 8.7 / 7.8 | 729 / 973 | 8.4 / 3.5 |
| Data voter loss | 51 / 237 | 536 / 113 | 5208 / 58 | — | — | 14.0 / 5.3 | 863 / 1568 | 7.6 / 3.7 |

After metadata loss the first new update acknowledgment took 3,841 / 128 ms
and the first new catalog commit took 3,807 / 70 ms. After data voter loss
the first new write acknowledgment took 5,139 / 34 ms. QuePaxa used more
peak resident memory in every profile and trailed on concurrent catalog
creation and its associated data writes.

An earlier run stopped in trial 11 after cold verification. A minority
SQL read returned HTTP 400 with SQLSTATE 57014 instead of retryable 503.
The shared statement reader could expose its internal five-second capture
timeout as caller cancellation. An injected capture timeout reproduced
that classification. The fix checks the original deadline and cancellation
token before returning temporary unavailability. The failed process did
not trace which timeout reached SQL. The same minority assertion remains
in the successful trials.

#### Matched release trials on macOS arm64, December 23

The [20 short trials](https://github.com/antflydb/antfly/blob/d27f72234f7c4fce1e6a865ce02961a3e2b32918/zig/bench/consensus/results/hosted-paired-failover-2026-12-23-macos-arm64.jsonl)
used the driver at `8174f55880` and a single stripped ReleaseFast executable
built at `2ea7c2abc7` (SHA-256 `685c965fff39fc3761cde1c00c4dbf95ddd01b93982b39132472bc8c29a3786a`).
Both roles used the same engine, three voters each, the default full-text
index and a write admission limit of 32. All trials passed cold recovery.
Values below are medians of per-trial measurements in **Raft / QuePaxa**
order. Each short profile has two rounds. Data rates count indexed writes
plus strong reads except during data voter loss, where they count only
acknowledged writes. Latencies are milliseconds.

| Profile | Data ops/s | Write p99 | Read p99 | Creates/s | Create p99 |
| --- | ---: | ---: | ---: | ---: | ---: |
| Independent keys | 663 / 943 | 67 / 45 | 57 / 34 | 73 / 87 | 27 / 20 |
| Shared key | 662 / 872 | 66 / 53 | 53 / 45 | 65 / 84 | 26 / 39 |
| Four catalog clients | 618 / 771 | 131 / 101 | 54 / 39 | 221 / 179 | 47 / 40 |
| Metadata voter loss | 144 / 889 | 1820 / 49 | 4453 / 43 | 3.5 / 65 | 4383 / 26 |
| Data voter loss | 77 / 443 | 358 / 45 | 3545 / 29 | — | — |

With four catalog clients, all 64 creates committed during the data
workload in every trial. QuePaxa completed about 19% fewer creates per
second. Both engines preserved the 65 object identities through restart,
returned the 64 timed receipts and reported the expired setup token as
unknown. The first Debug checks exposed two verifier assumptions about
the 64-target lookup limit and the 64-outcome retention window. The
corrected driver checks those limits separately.

After metadata voter loss the first newly dispatched update took
4433 / 27 ms to acknowledge and the first new sequence took 4388 / 22 ms
to commit. After data voter loss the first new write took 3552 / 16 ms.
Cold survivors agreed on every key and recovered all 784 / 793 acknowledged
writes across the two fault rounds. Of the remaining 16 / 7 writes,
0 / 4 were present. The driver never replays ambiguous attempts.

| Profile | Voter CPU seconds | Peak RSS MiB | Written MiB | Retained MiB |
| --- | ---: | ---: | ---: | ---: |
| Independent keys | 7.95 / 5.00 | 1533 / 1935 | 83 / 38 | 5.19 / 2.69 |
| Shared key | 8.27 / 5.52 | 1520 / 2591 | 90 / 39 | 5.25 / 2.74 |
| Four catalog clients | 8.46 / 6.04 | 1566 / 2519 | 87 / 49 | 4.87 / 3.24 |
| Metadata voter loss | 7.67 / 5.28 | 1449 / 2034 | 81 / 40 | 4.64 / 2.79 |
| Data voter loss | 11.19 / 4.25 | 1447 / 1659 | 67 / 27 | 5.00 / 2.56 |

CPU, RSS and disk writes are sampled across voter processes. Retained
bytes include all six voter directories after shutdown. The short trials
saw 36.7–85.1% host CPU utilization including clients and unrelated work.
Small sample sizes, especially 16 serial creates, make p99 sensitive
to single requests. Use these figures for local comparisons only.

The [eight extended shared-key trials](https://github.com/antflydb/antfly/blob/d27f72234f7c4fce1e6a865ce02961a3e2b32918/zig/bench/consensus/results/hosted-paired-contended-2026-12-23-macos-arm64.jsonl)
used four rounds with 2,400 indexed increments and 2,400 strong reads
per trial. All histories and cold counts passed. QuePaxa led in throughput
in each pair, with medians of 602 / 751 mixed operations per second.
Median write p99 was 78 / 79 ms and read p99 was 76 / 80 ms. Voter CPU
was 51.88 / 30.05 seconds, sampled peak RSS was 1741 / 3087 MiB, sampled
writes were 656 / 240 MiB and retained files totaled 27.18 / 10.64 MiB.
Host utilization ranged from 69.0% to 89.6%.

#### Local read probe experiment on macOS arm64, December 23

The [16 release trials](https://github.com/antflydb/antfly/blob/d27f72234f7c4fce1e6a865ce02961a3e2b32918/zig/bench/consensus/results/hosted-paired-local-probe-2026-12-23-macos-arm64.jsonl)
compare the preceding baseline with `a07892f5ff`, which read the local
voter bound directly under its mutex. Both builds retained authenticated
remote probes. Run the comparison driver with `--profile contended
--pairs-per-client 150 --rounds 2 --cooldown-seconds 20` on the baseline,
candidate, candidate and baseline in order. The cooldown precedes each
cluster startup. An earlier attempt stopped when the client could not
allocate a local address during connect. All four blocks were rerun with
the cooldown. Every history and cold recovery check passed.

| Build | Engine | Mixed ops/s | Write p99 ms | Read p99 ms | Voter CPU s | Peak RSS MiB | Threads at peak RSS |
| --- | --- | ---: | ---: | ---: | ---: | ---: | ---: |
| Baseline | Raft | 541 | 84 | 74 | 50.9 | 1750 | 451.5 |
| Baseline | QuePaxa | 739 | 54 | 54 | 32.1 | 2991 | 836.5 |
| Direct probe | Raft | 502 | 88 | 82 | 52.8 | 1642 | 444 |
| Direct probe | QuePaxa | 559 | 84 | 84 | 33.4 | 3155 | 859.5 |

Each value is the median of four trials. The sampler records the total
thread count at the first highest RSS sample separately from the highest
thread count. Cluster peaks use the same sampling interval for all voters.
Both executables had about 2.52 MiB of zero-initialized thread-local
storage per thread. A separate macOS heap sample found 176 allocations of
2592 KiB on a QuePaxa metadata voter. Thread count is a useful lead for
the memory difference. Actual residency varies with paging and usage.

Host load varied, and Raft also slowed during the candidate blocks.
The direct probe showed no reliable benefit and was reverted. A separate
9,600-increment diagnostic on the baseline stopped on a Raft unknown
write outcome during metadata timeouts. QuePaxa completed its standalone
diagnostic. Neither diagnostic contributes to the paired measurements.

#### Peer request deadline experiment on macOS arm64, December 23

The [16 trials](https://github.com/antflydb/antfly/blob/d27f72234f7c4fce1e6a865ce02961a3e2b32918/zig/bench/consensus/results/hosted-paired-peer-deadline-2026-12-23-macos-arm64.jsonl)
used the same shared-key workload, block order and cooldown as the local
probe experiment. The baseline executable was unchanged. The experimental
build at `81a8f23195` with local changes let HTTPX supervise timed,
nonpersistent peer calls directly. It retained an absolute completion
deadline and used the original controller for requests with cancellation
tokens. A stalled peer test verified timeout, cancellation and immediate
reuse of two executor workers. The normal path needs three workers for
this case.

| Build | Engine | Mixed ops/s | Write p99 ms | Read p99 ms | Voter CPU s | Peak RSS MiB | Peak threads |
| --- | --- | ---: | ---: | ---: | ---: | ---: | ---: |
| Baseline | Raft | 600 | 71 | 75 | 50.4 | 1732 | 448.5 |
| Baseline | QuePaxa | 925 | 55 | 67 | 27.3 | 3072 | 847 |
| Direct deadline | Raft | 593 | 79 | 76 | 50.6 | 1744 | 453.5 |
| Direct deadline | QuePaxa | 837 | 69 | 76 | 30.2 | 3110 | 846.5 |

All histories and cold checks passed. The median peak data voter thread
count fell from 460 to 436.5, while metadata rose from 401.5 to 410.
Role peaks can occur at different times. There was no meaningful reduction
in simultaneous cluster threads or memory. Host utilization varied and
the throughput ranges overlapped. The production executor retains its
existing deadline controller. The [peer regression](http_replication_test.zig)
exercises its three-worker budget against a stalled endpoint.

#### Ordered counter batching on macOS arm64, December 21

The [four QuePaxa trials](https://github.com/antflydb/antfly/blob/d27f72234f7c4fce1e6a865ce02961a3e2b32918/zig/bench/consensus/results/hosted-counter-batching-2026-12-21-macos-arm64.jsonl)
used the contended profile above with one indexed document and 16 clients.
Every run checked 400 increments, 400 strong reads, the contribution of
each writer, the read history, the recovered index and 17 catalog receipts.
Both executables were stripped ReleaseFast builds on a shared development host.
The earlier build began before the transaction-session retry change. The
digests identify the exact binaries compared.

| Order | QuePaxa build | Mixed ops/s | Write p99 (ms) | Read p99 (ms) | CPU (s) | Peak RSS (MiB) | Disk writes (MiB) |
|---:|---|---:|---:|---:|---:|---:|---:|
| 1 | Earlier | 172.81 | 241.2 | 60.0 | 17.6 | 1765.4 | 171.1 |
| 2 | Batched | 546.80 | 74.7 | 55.1 | 6.4 | 2345.8 | 41.1 |
| 3 | Batched | 340.41 | 428.8 | 168.0 | 8.0 | 991.7 | 43.3 |
| 4 | Earlier | 157.82 | 392.5 | 80.7 | 16.9 | 1301.3 | 167.4 |

The batched build sustained 3.16× and 2.16× the throughput in the two
pairings. Sampled disk writes fell 76% and 74%. Tail latency varied.
In the second pairing the batched build had higher write and read p99.

* Earlier SHA-256 `99f6744cfccd40049fa4f0df8ee19b419e60bc6ad9b3212dc54f88ceaca06607`
* Batched SHA-256 `269c7c14fa04ef8be1bb1aba3778cb64c504a93657d7503d3989c71df1bffe0f`

#### Extended hot-key trials, December 22

All [eight trials](https://github.com/antflydb/antfly/blob/d27f72234f7c4fce1e6a865ce02961a3e2b32918/zig/bench/consensus/results/hosted-hot-key-2026-12-22-macos-arm64.jsonl) passed
with the same stripped macOS arm64 ReleaseFast executable as the dispatch
trials below. Each trial ran 150 pairs per client. The driver checked the
history of 2,400 increments and 2,400 strong reads, then verified the counter,
index and 17 catalog receipts on cold majorities. Raft ran first in rounds
one and three. Columns list rounds one through four in order.

| Metric | Raft | QuePaxa |
|---|---:|---:|
| Mixed operations/s | 240 / 422 / 429 / 489 | 456 / 291 / 455 / 503 |
| Write p99 (ms) | 359 / 138 / 115 / 120 | 132 / 453 / 109 / 92 |
| Strong read p99 (ms) | 412 / 101 / 96 / 95 | 110 / 381 / 116 / 90 |
| Strong read retries | 304 / 257 / 259 / 292 | 0 / 0 / 0 / 0 |
| Sampled voter CPU (s) | 58.5 / 52.3 / 52.0 / 52.5 | 38.9 / 49.7 / 36.9 / 38.7 |
| Sampled peak RSS (MiB) | 721 / 713 / 1757 / 1740 | 1229 / 1032 / 1314 / 2852 |
| Sampled disk writes (MiB) | 655 / 638 / 659 / 647 | 290 / 317 / 279 / 289 |
| Host CPU busy (%) | 82.7 / 97.2 / 96.4 / 94.9 | 94.7 / 96.4 / 93.0 / 96.3 |

Median throughput was 455 mixed operations/s for QuePaxa and 426 for Raft.
QuePaxa used less voter CPU time and wrote fewer bytes in every round.
Its peak RSS was higher in three rounds. The 14-core host ran other jobs
throughout. The throughput and latency rankings varied by round.

Two earlier attempts stopped before completing four rounds. A QuePaxa
strong read timed out during round one. In the next attempt Raft returned
HTTP 409 with an unknown write outcome during round two. A metadata voter
also logged a 4.2-second persistence delay. The driver did not retry the
uncertain increment. The completed run kept the same deadlines and started
from fresh clusters. The table excludes both incomplete runs.

#### Dispatch and recovery, December 22

All [16 trials](https://github.com/antflydb/antfly/blob/d27f72234f7c4fce1e6a865ce02961a3e2b32918/zig/bench/consensus/results/hosted-paired-failover-2026-12-22-dispatch-macos-arm64.jsonl)
passed on macOS arm64 with stripped ReleaseFast executable SHA-256
`c8ea3403af057654d113c4b8028ca7d76d1d97e97dde195aaec6aa81f92783e5`.
The driver waits for both the halfway acknowledgement count and an active
write before killing the data voter. The trigger measures a client attempt.
The production split replay separately injects faults at the server's
routing and proposal acceptance boundaries.

| Measurement, first / second round | Raft | QuePaxa |
|---|---:|---:|
| Independent mixed ops/s | 419 / 377 | 358 / 415 |
| Shared-key mixed ops/s | 436 / 273 | 236 / 557 |
| Shared-key write p99 (ms) | 107 / 1383 | 1370 / 68 |
| Shared-key sampled peak RSS (MiB) | 757 / 1557 | 1146 / 2681 |
| Metadata loss to first new catalog commit (ms) | 3169 / 3430 | 44 / 23 |
| Data loss to first new write acknowledgement (ms) | 4993 / 3552 | 30 / 29 |
| Acknowledged data writes recovered | 397 / 390 | 395 / 395 |
| Unacknowledged writes present | 3 / 1 | 0 / 0 |
| Unacknowledged writes absent | 0 / 9 | 5 / 5 |

The cold quorums contained all 1,577 acknowledged writes. Four of the 23
unacknowledged writes also committed. The driver checks those keys without
resubmitting them. Both engines recovered all 17 catalog receipts in each
metadata fault trial. The shared host showed large swings in throughput and
tail latency across rounds. These measurements support faster QuePaxa
failover here and leave the steady throughput comparison inconclusive.

#### Matched Raft comparison with counter batching, December 21

All [16 trials](https://github.com/antflydb/antfly/blob/d27f72234f7c4fce1e6a865ce02961a3e2b32918/zig/bench/consensus/results/hosted-paired-failover-2026-12-21-counters-macos-arm64.jsonl)
passed cold verification with the batched executable above on macOS arm64.
Both engines used that same binary for metadata and data. Round 1 ran Raft
first and round 2 ran QuePaxa first. The table gives round 1 / round 2.
Throughput counts mixed operations except in the data failure trials, which
count acknowledged writes. Resource samples cover all voter processes.

| Workload | Engine | Ops/s | Write p99 (ms) | Strong read p99 (ms) | CPU (s) | Peak RSS (MiB) | Disk writes (MiB) |
|---|---|---:|---:|---:|---:|---:|---:|
| Independent | Raft | 562.2 / 460.1 | 67.0 / 85.0 | 55.2 / 83.4 | 8.9 / 9.2 | 1575.5 / 1560.1 | 85.2 / 82.6 |
| Independent | QuePaxa | 688.5 / 622.4 | 47.3 / 51.8 | 70.1 / 39.1 | 5.6 / 6.5 | 2521.8 / 2464.7 | 40.0 / 39.3 |
| Shared key | Raft | 572.4 / 437.5 | 70.0 / 88.9 | 63.7 / 282.5 | 8.8 / 9.2 | 1531.7 / 1551.8 | 88.1 / 86.1 |
| Shared key | QuePaxa | 714.2 / 648.5 | 84.5 / 46.0 | 55.3 / 53.6 | 6.5 / 5.9 | 2501.8 / 2319.1 | 44.2 / 39.9 |
| Metadata failure | Raft | 166.6 / 140.3 | 3516.4 / 60.0 | 3426.7 / 4405.8 | 8.1 / 8.0 | 1471.6 / 1445.5 | 81.3 / 80.3 |
| Metadata failure | QuePaxa | 817.3 / 374.0 | 38.0 / 408.1 | 56.7 / 378.5 | 4.8 / 6.4 | 2179.3 / 2267.5 | 38.2 / 42.2 |
| Data failure | Raft | 75.2 / 61.6 | 373.1 / 764.1 | 3568.2 / 4594.8 | 13.0 / 14.0 | 1430.0 / 1470.1 | 64.4 / 67.1 |
| Data failure | QuePaxa | 337.6 / 383.6 | 112.9 / 62.5 | 46.2 / 26.9 | 5.0 / 4.6 | 2016.1 / 1871.7 | 30.1 / 27.6 |

| Interruption (ms) | Raft | QuePaxa |
|---|---:|---:|
| Metadata loss to first new catalog commit | 3422.9 / 4308.5 | 29.4 / 20.7 |
| Data loss to first new write acknowledgment | 3539.5 / 4547.9 | 27.4 / 26.3 |
| Longest gap between write acknowledgments during data loss | 3539.4 / 4548.0 | 26.9 / 26.0 |

QuePaxa led by 25% and 48% on the shared key, with about half the sampled
disk writes. Its sampled peak resident memory was 63% and 49% higher.
Its shared-key write p99 was higher in round 1 and lower in round 2.
Independent throughput was 22% and 35% higher. These shared-host measurements
do not establish multi-host capacity.

Two earlier attempts stopped. During Raft metadata loss, a write returned
HTTP 503 with no proof of non-admission. The driver stopped without retrying
the increment. Another Raft setup observed only the first of three placement
intents. The fixture now waits within the original setup deadline for all
three, rejecting inconsistent groups, voter sets and duplicate placements
immediately. The timed workload and failure checks are unchanged.

Both engines passed [rolling restarts](../../e2e/antfly/test_replication_recovery.py)
from the indexed restore executable below to the batched executable. Each
metadata and data voter reopened its own disk, with live writes and catalog
receipt checks throughout. These are two development builds.

#### Indexed restore follow-up on macOS arm64, December 21

All [16 matched trials](https://github.com/antflydb/antfly/blob/d27f72234f7c4fce1e6a865ce02961a3e2b32918/zig/bench/consensus/results/hosted-paired-failover-2026-12-21-restore-macos-arm64.jsonl)
passed cold verification with the stripped ReleaseFast executable built at
`490d1c0143`, SHA-256
`9b4d9afd5587426fb2b658dfb23d5bc156a86ba53ac4c16dce0cf755cdddbe47`.
Both engines also passed rolling restarts from `21bcb8676e`. These are
development builds. The host was shared and the recovery suite ran
separately. Each trial used the same arguments as its peer admission
counterpart below. Values are round 1 / round 2, with Raft first in
round 1 and QuePaxa first in round 2. Data failure throughput counts
acknowledged writes. Other rates count mixed operations. Resource samples
cover the voter processes.

| Workload | Engine | Ops/s | Write p99 (ms) | Strong read p99 (ms) | CPU (s) | Peak RSS (MiB) | Disk writes (MiB) |
|---|---|---:|---:|---:|---:|---:|---:|
| Independent | Raft | 513.7 / 442.5 | 72.6 / 98.7 | 63.0 / 104.1 | 8.6 / 8.4 | 802.1 / 868.2 | 84.2 / 83.5 |
| Independent | QuePaxa | 596.6 / 662.6 | 102.0 / 68.1 | 64.7 / 63.2 | 6.0 / 5.9 | 1424.7 / 1067.7 | 41.6 / 38.2 |
| Shared key | Raft | 476.9 / 522.8 | 101.8 / 79.2 | 68.8 / 68.6 | 9.2 / 9.2 | 1359.2 / 930.8 | 90.4 / 89.1 |
| Shared key | QuePaxa | 157.8 / 294.3 | 1342.4 / 168.1 | 79.7 / 81.3 | 16.6 / 13.8 | 1323.8 / 1317.2 | 166.9 / 142.6 |
| Metadata failure | Raft | 142.7 / 156.9 | 3925.6 / 60.3 | 4145.2 / 3933.1 | 8.1 / 7.8 | 599.1 / 1458.0 | 80.6 / 81.5 |
| Metadata failure | QuePaxa | 572.8 / 669.5 | 67.4 / 73.4 | 68.7 / 41.6 | 6.2 / 5.9 | 964.2 / 2239.4 | 41.4 / 39.7 |
| Data failure | Raft | 62.2 / 59.9 | 187.2 / 245.7 | 4568.2 / 5039.5 | 14.7 / 14.3 | 714.5 / 1454.0 | 68.0 / 64.9 |
| Data failure | QuePaxa | 171.4 / 359.1 | 1278.4 / 95.2 | 49.2 / 168.6 | 5.6 / 4.8 | 994.4 / 2106.2 | 32.6 / 29.1 |

| Interruption (ms) | Raft | QuePaxa |
|---|---:|---:|
| Metadata loss to first new catalog commit | 4109.6 / 3866.8 | 19.8 / 31.5 |
| Data loss to first new write acknowledgment | 4536.4 / 5006.1 | 33.6 / 14.1 |
| Longest gap between write acknowledgments during data loss | 4536.5 / 5006.4 | 928.0 / 31.6 |

QuePaxa led independent throughput by 16% and 50%. With 16 writers sharing
one key, it trailed by 67% and 44% and used more CPU and disk writes.
Both shared-key runs verified all 400 increments and 400 strong reads.
The first QuePaxa data failure run also had a 928 ms acknowledgment gap
despite the first new acknowledgment arriving after 34 ms. A faster first
response alone does not establish stable tail latency.

#### Peer admission follow-up on macOS arm64, December 21

All [16 trials](https://github.com/antflydb/antfly/blob/d27f72234f7c4fce1e6a865ce02961a3e2b32918/zig/bench/consensus/results/hosted-paired-failover-2026-12-21-admission-macos-arm64.jsonl)
completed on stripped ReleaseFast build `21bcb8676e`, SHA-256
`07d8356056ac28e046fbf17426bfefe43b2bb6a3e1b08ab7c74a63df4b060c54`.
This build includes the peer admission fix and predates the SQL upkeep
changes. Both engines passed rolling restarts from the routing build below.

Each cell gives round 1 / round 2. Raft ran first in round 1 and QuePaxa
first in round 2. Data failure rates count acknowledged writes. Other rates
count mixed operations. The driver verified cold-majority recovery, including
all 400 increments on the shared key in each contention trial. CPU, peak RSS
and disk writes are sampled across voters. Concurrent Zig and Antfly jobs
averaged 5.1 cores on this shared 14-core host.

| Workload | Engine | Ops/s | Write p99 (ms) | Strong read p99 (ms) | CPU (s) | Peak RSS (MiB) | Disk writes (MiB) |
|---|---|---:|---:|---:|---:|---:|---:|
| Independent | Raft | 454 / 438 | 97 / 101 | 70 / 81 | 8.9 / 8.8 | 871 / 1515 | 85 / 83 |
| Independent | QuePaxa | 522 / 404 | 91 / 99 | 83 / 105 | 6.7 / 8.5 | 2579 / 1319 | 46 / 50 |
| Shared key | Raft | 467 / 389 | 107 / 119 | 83 / 98 | 8.6 / 10.1 | 788 / 817 | 86 / 89 |
| Shared key | QuePaxa | 232 / 250 | 226 / 171 | 89 / 85 | 12.8 / 13.5 | 1208 / 1470 | 136 / 137 |
| Metadata failure | Raft | 131 / 144 | 4403 / 179 | 4451 / 3414 | 8.4 / 9.8 | 846 / 617 | 82 / 82 |
| Metadata failure | QuePaxa | 674 / 605 | 75 / 58 | 58 / 66 | 5.1 / 6.1 | 1966 / 2022 | 40 / 42 |
| Data failure | Raft | 62 / 56 | 1084 / 708 | 4530 / 4584 | 14.6 / 16.0 | 1459 / 654 | 66 / 66 |
| Data failure | QuePaxa | 234 / 204 | 83 / 154 | 66 / 69 | 5.5 / 6.0 | 1203 / 921 | 29 / 34 |

| Interruption (ms) | Raft | QuePaxa |
|---|---:|---:|
| Metadata loss to first new catalog commit | 4383 / 3476 | 30 / 52 |
| Data loss to first new write acknowledgment | 4552 / 4543 | 25 / 18 |
| Longest gap between write acknowledgments during data loss | 4552 / 4543 | 73 / 37 |

Independent throughput changed rank between rounds. With 16 writers on
one key, QuePaxa delivered 36–50% fewer operations per second and used
more CPU and disk writes in both rounds. Both failure workloads resumed
sooner on QuePaxa. The shared host limits attribution of these differences.

#### Routing snapshot follow-up on macOS arm64, December 21

The stripped ReleaseFast executable includes the write admission change
in `4ef98c87a6`. Its SHA-256 is
`8356d299d48eeac9f2cf5ec1eaad4f73a209e5b14e7afc1b9e7682457df0e082`.
Both engines passed the rolling restart test from the earlier December 21
binary below, preserving live writes and catalog receipts on the original
voter disks. Both builds predate the first QuePaxa release.

Two runs stopped on HTTP 409 with an unknown write outcome. The first
completed ten trials before the second QuePaxa shared-key trial timed out
waiting for consensus at slot 262. The second completed thirteen trials
before the second Raft metadata-loss trial returned the same HTTP error.
The driver stopped without retrying either ambiguous increment. Neither
run established a complete history. These failures remain relevant to
release qualification.

The [third run](https://github.com/antflydb/antfly/blob/d27f72234f7c4fce1e6a865ce02961a3e2b32918/zig/bench/consensus/results/hosted-paired-failover-2026-12-21-routing-macos-arm64.jsonl)
completed all 16 trials on fresh clusters with unchanged settings.
The table reports that run alone. Each cell shows round 1 / round 2 with
Raft first in round 1. The data failure rate counts acknowledged writes.
Other rates count mixed operations. CPU time, peak RSS and disk writes
cover the voter processes. Other Zig and Antfly processes averaged
2.6 cores on this shared 14-core host.

| Workload | Engine | Ops/s | Write p99 (ms) | Strong read p99 (ms) | CPU (s) | Peak RSS (MiB) | Disk writes (MiB) |
|---|---|---:|---:|---:|---:|---:|---:|
| Independent | Raft | 559 / 527 | 80 / 80 | 56 / 60 | 8.3 / 8.6 | 1411 / 1129 | 85 / 83 |
| Independent | QuePaxa | 830 / 625 | 46 / 64 | 32 / 120 | 5.5 / 6.1 | 2357 / 2164 | 41 / 44 |
| Shared key | Raft | 249 / 519 | 555 / 103 | 297 / 73 | 9.8 / 9.0 | 1559 / 913 | 85 / 88 |
| Shared key | QuePaxa | 262 / 275 | 144 / 410 | 77 / 117 | 14.6 / 13.0 | 2336 / 1986 | 159 / 139 |
| Metadata failure | Raft | 161 / 138 | 117 / 100 | 3404 / 4183 | 8.0 / 8.0 | 1444 / 829 | 80 / 80 |
| Metadata failure | QuePaxa | 287 / 561 | 141 / 129 | 199 / 47 | 6.6 / 6.1 | 1341 / 1792 | 41 / 40 |
| Data failure | Raft | 73 / 61 | 402 / 747 | 3556 / 4539 | 12.5 / 14.4 | 1307 / 1429 | 67 / 64 |
| Data failure | QuePaxa | 155 / 272 | 225 / 98 | 292 / 39 | 5.5 / 5.3 | 1760 / 2036 | 31 / 33 |

| Interruption (ms) | Raft | QuePaxa |
|---|---:|---:|
| Metadata loss to first new catalog commit | 3411 / 4148 | 32 / 31 |
| Data loss to first new write acknowledgment | 3537 / 4544 | 38 / 30 |
| Longest gap between write acknowledgments during data loss | 3537 / 4545 | 221 / 39 |

QuePaxa led on independent throughput in both rounds. Under contention
it led by 5% in the first round and trailed by 47% in the second, using
more CPU, memory and disk writes in both. The host load and incomplete
runs prevent attributing the difference to the routing change alone.

#### Paired ReleaseFast results on macOS arm64, December 21

All [16 trials](https://github.com/antflydb/antfly/blob/d27f72234f7c4fce1e6a865ce02961a3e2b32918/zig/bench/consensus/results/hosted-paired-failover-2026-12-21-macos-arm64.jsonl)
passed the verification above. Both roles and both engines ran one stripped
executable with SHA-256
`a52afddc52b391fa4fac62d6883094ae280bafbcaf32391debb3caf42c3af325`.
Compilation began before the last integrity, backup and relocation changes.
The digest identifies the measured binary. A release decision still needs
a clean build from the final revision and a dedicated host. Other Zig and
Antfly processes consumed about three cores on average during sampling on
this shared 14-core machine.

Each cell shows round 1 / round 2. Raft ran first in round 1 and QuePaxa
in round 2. CPU seconds, peak RSS and disk writes are sampled cluster
totals. Rates count mixed operations except for the data failure rows,
which count acknowledged writes. The read column covers strong reads.

| Workload | Engine | Ops/s | Write p99 (ms) | Read p99 (ms) | CPU (s) | Peak RSS (MiB) | Disk writes (MiB) |
|---|---|---:|---:|---:|---:|---:|---:|
| Independent | Raft | 465 / 301 | 88 / 575 | 73 / 347 | 8.9 / 8.5 | 1564 / 740 | 88 / 80 |
| Independent | QuePaxa | 550 / 449 | 115 / 166 | 112 / 145 | 6.4 / 8.1 | 1303 / 1163 | 42 / 45 |
| Shared key | Raft | 493 / 499 | 72 / 82 | 70 / 70 | 8.7 / 8.6 | 1376 / 751 | 90 / 88 |
| Shared key | QuePaxa | 299 / 139 | 165 / 1303 | 89 / 524 | 11.8 / 15.3 | 1282 / 886 | 135 / 147 |
| Metadata failure | Raft | 110 / 140 | 369 / 4139 | 5191 / 4196 | 9.1 / 8.0 | 1289 / 1322 | 81 / 87 |
| Metadata failure | QuePaxa | 358 / 613 | 353 / 66 | 275 / 57 | 7.2 / 5.5 | 2043 / 1997 | 45 / 40 |
| Data failure | Raft | 64 / 64 | 246 / 813 | 4573 / 4545 | 14.0 / 13.7 | 1281 / 1439 | 67 / 66 |
| Data failure | QuePaxa | 281 / 338 | 101 / 57 | 47 / 32 | 5.0 / 4.9 | 1868 / 2113 | 31 / 29 |

| Interruption (ms) | Raft | QuePaxa |
|---|---:|---:|
| Metadata loss to first new catalog commit | 5260 / 4148 | 37 / 26 |
| Data loss to first new write acknowledgment | 4548 / 4547 | 28 / 17 |
| Longest gap between write acknowledgments during data loss | 4548 / 4547 | 28 / 23 |

QuePaxa sustained 18% and 49% more independent operations per second.
Its shared-key throughput fell 39% and 72% below Raft in the same rounds.
Each shared-key trial verified all 400 increments and 400 reads. QuePaxa
reported zero client write retries in both trials and used more CPU time
and disk writes on that workload. Profiling time spent inside the write
path under contention is the next performance check.

The [rolling restart scenario](../../e2e/antfly/test_replication_recovery.py)
also passed for both engines from stripped ReleaseFast binary
`ae95931cf7b0679558628485def2a4cdd18b8486fd43e9ef1fe78398a5670a6a`
to the benchmark binary. Both data and metadata voters reopened their
original disks while the fixture checked live writes and catalog receipts.
These are pre-release builds. The first QuePaxa release will establish
the compatibility baseline.

#### Paired ReleaseFast results on macOS arm64, December 19

All [16 trials](https://github.com/antflydb/antfly/blob/d27f72234f7c4fce1e6a865ce02961a3e2b32918/zig/bench/consensus/results/hosted-paired-failover-2026-12-19-macos-arm64.jsonl) passed cold verification with one stripped executable
(`59b7a2a0edbf0316b39c68214e76873a38ac303415ddcc7ba001b2b8db9d9b35`).
Each cell gives the two rounds in chronological order. The second round
ran QuePaxa first. Both engines used the same shared development host.

| Profile and metric | Raft | QuePaxa |
| --- | ---: | ---: |
| Independent documents, mixed operations/s | 661, 675 | 816, 864 |
| Independent documents, update p99 (ms) | 58, 59 | 62, 50 |
| Independent documents, strong read p99 (ms) | 50, 65 | 40, 30 |
| Independent documents, sampled peak cluster RSS (MiB) | 1,536, 1,545 | 2,763, 2,646 |
| Independent documents, sampled cluster disk writes (MiB) | 79, 83 | 38, 37 |
| Shared document, mixed operations/s | 610, 149 | 365, 351 |
| Shared document, update p99 (ms) | 66, 454 | 106, 148 |
| Shared document, strong read p99 (ms) | 61, 422 | 32, 41 |
| Shared document, sampled peak cluster RSS (MiB) | 1,533, 1,537 | 2,459, 2,539 |
| Shared document, sampled cluster disk writes (MiB) | 89, 89 | 134, 137 |
| Metadata voter loss, first new catalog commit (ms) | 3,803, 3,560 | 20, 36 |
| Data voter loss, acknowledged writes/s | 59, 83 | 428, 444 |
| Data voter loss, first new write acknowledgment (ms) | 5,341, 3,533 | 20, 24 |
| Data voter loss, longest acknowledgment gap (ms) | 5,341, 3,533 | 32, 26 |
| Data voter loss, acknowledged write p99 (ms) | 187, 132 | 78, 73 |

QuePaxa sustained 23% and 28% higher throughput on independent documents
and used 80% and 71% more peak resident memory in those rounds. With a
shared document, QuePaxa sustained 351–365 operations/s. Raft varied from
149 to 610 operations/s. The ordering changed between rounds, and QuePaxa
wrote more bytes in both shared-document trials. These observations leave
contention performance open. Neither the local interruption times nor the
sampled resource costs establish multi-host capacity.

#### December 19 repeat after the HTTP listener change

A [second 16-trial run](https://github.com/antflydb/antfly/blob/d27f72234f7c4fce1e6a865ce02961a3e2b32918/zig/bench/consensus/results/hosted-paired-failover-2026-12-19-repeat-macos-arm64.jsonl)
used the same profiles and reversed order on the same macOS arm64 host.
All trials passed cold verification with stripped ReleaseFast executable
`2c70441511cd2c55cb0c5213ab92f16bdf61f1d5ae97011a2c828b9193a926c1`.

| Profile and metric | Raft | QuePaxa |
| --- | ---: | ---: |
| Independent documents, mixed operations/s | 715, 679 | 819, 813 |
| Independent documents, update p99 (ms) | 49, 55 | 65, 60 |
| Independent documents, strong read p99 (ms) | 47, 55 | 37, 35 |
| Independent documents, sampled peak cluster RSS (MiB) | 1,531, 1,547 | 2,862, 2,672 |
| Shared document, mixed operations/s | 697, 661 | 303, 389 |
| Shared document, update p99 (ms) | 49, 55 | 138, 109 |
| Shared document, strong read p99 (ms) | 54, 53 | 27, 40 |
| Metadata voter loss, first new catalog commit (ms) | 3,380, 4,453 | 38, 24 |
| Data voter loss, acknowledged writes/s | 84, 69 | 398, 194 |
| Data voter loss, first new write acknowledgment (ms) | 3,103, 4,539 | 24, 18 |
| Data voter loss, longest acknowledgment gap (ms) | 3,103, 4,539 | 25, 1,069 |
| Data voter loss, acknowledged write p99 (ms) | 130, 118 | 73, 1,289 |

The second QuePaxa data fault trial had a 1,069 ms gap despite acknowledging
a new write 18 ms after the fault. Keep both interruption measures. The
shared-document workload also exercises a different queue path. The
[QuePaxa row batch](../../pkg/antfly/src/data/quepaxa_table.zig) stops at a
repeated document key. Any optimization that groups those commands must
preserve their order, individual outcomes and counter visibility. The
measurements alone do not isolate the cost of that check.

#### Paired ReleaseFast results on macOS arm64, December 18

The [12 individual trials](https://github.com/antflydb/antfly/blob/d27f72234f7c4fce1e6a865ce02961a3e2b32918/zig/bench/consensus/results/hosted-paired-failover-2026-12-18-macos-arm64.jsonl) used
one stripped combined executable on a shared development host. The
[comparison driver](hosted_failover_comparison.py) reversed engine order
for round two. Each cell lists round one followed by round two.

| Profile and metric | Raft | QuePaxa |
| --- | ---: | ---: |
| Steady mixed operations/s | 459, 544 | 511, 670 |
| Steady update p99 (ms) | 84, 77 | 78, 55 |
| Steady strong read p99 (ms) | 81, 66 | 77, 45 |
| Steady sampled cluster peak RSS (MiB) | 1,314, 1,542 | 2,077, 2,701 |
| Steady sampled cluster disk writes (MiB) | 80, 84 | 40, 40 |
| Metadata voter loss, first new catalog commit (ms) | 4,562, 3,545 | 27, 47 |
| Data voter loss, acknowledged writes/s | 67, 58 | 341, 182 |
| Data voter loss, first new write acknowledgment (ms) | 4,538, 5,359 | 19, 27 |
| Data voter loss, longest acknowledgment gap (ms) | 4,539, 5,358 | 39, 776 |
| Data voter loss, acknowledged write p99 (ms) | 168, 129 | 76, 1,183 |

All 12 trials passed cold verification. The steady and metadata fault runs
recovered all 16 counters and 17 catalog receipts per trial. The data fault
runs recovered all acknowledged writes and classified each ambiguous write
as present or absent. QuePaxa's steady throughput rose 11% and 23% over
Raft in these pairs, with 58% and 75% higher sampled peak RSS. Its second
data fault run resumed writes quickly and had a 776 ms gap elsewhere in the run.
Two rounds on one host leave tail latency and deployment-scale capacity
open for qualification.

#### Voter CPU and memory during live traffic

Use the same stripped combined `antfly` executable for both roles, or supply
dedicated binaries as below. For the combined executable the fixture selects
the `metadata` and `data` subcommands. Run from `zig/` with a fresh root
for each trial.

```sh
for engine in raft quepaxa; do
  uv run --no-project --with psutil python -u bench/consensus/hosted_catalog_recovery.py \
    zig-out/bin/antfly --data-binary zig-out/bin/antfly \
    --metadata-backend "$engine" --data-backend "$engine" \
    --mixed-rows 16 25 --mixed-default-full-text --mixed-catalog-creates 16 \
    --mixed-metadata-crash --mixed-resources --mixed-write-admission-limit 32 \
    --mixed-read-voters 2 --mixed-read-concurrency 8 \
    --root ".zig-cache/hosted-sampled-$engine"
done
```

`--mixed-resources` samples the server processes at the start and end of
the client pool and at roughly 50 ms intervals. This includes worker startup
and the slower of the data and catalog workloads. It excludes cluster setup,
cold verification and client CPU. `voter_resources` reports the sample count,
elapsed nanoseconds and separate data, metadata and cluster totals. CPU is
the sum of user and system time deltas through each voter's last observation.
A killed voter's final interval may be missing. Peak RSS is the largest
simultaneous sum observed, so shared pages can count more than once and
short spikes can be missed. Use the same sampling settings for both engines.

On macOS and Linux, `sampled_disk_read_bytes` and `sampled_disk_write_bytes`
sum each voter's process counters from its first to its last live sample.
The sampler uses macOS `proc_pid_rusage` version 2 or Linux process I/O
counters via psutil. Compare trials on the same OS and filesystem. Caching
and delayed writeback affect how much traffic the OS charges to a process.
If a counter is unavailable or decreases, the report omits disk totals for
that role and the cluster. A killed voter's final interval can be lost.

#### Indexed updates and catalog creates during a metadata crash

Build both server roles with `-Dstrip=true`. From `zig/`, set `engine` to
`raft` or `quepaxa` and run the same workload for each stack.

```sh
python3 -u bench/consensus/hosted_catalog_recovery.py zig-out/bin/antfly-metadata \
  --data-binary zig-out/bin/antfly-data \
  --metadata-backend "$engine" --data-backend "$engine" \
  --mixed-rows 16 25 --mixed-default-full-text --mixed-catalog-creates 16 \
  --mixed-metadata-crash --mixed-write-admission-limit 32 \
  --mixed-read-voters 2 --mixed-read-concurrency 8 \
  --root ".zig-cache/hosted-metadata-crash-$engine"
```

Every data server has all three metadata endpoints configured. Once eight
sequence creates commit, the fixture kills the Raft metadata leader or the
QuePaxa catalog worker while the 16 data clients are still running. It times
the first catalog commit and first acknowledged update whose requests started
after the crash. Both stacks must recover all indexed counters on a cold data
majority and the exact sequence identities on a cold metadata majority. The
killed metadata voter stays offline throughout verification. After the cold
metadata restart, the fixture queries the public SQL status endpoint on each
surviving data voter and checks the complete response for every original
receipt. Each endpoint must also report an unknown outcome for an
unsubmitted nonce for an existing sequence.

For a temporary loss of **all** catalog authority, add
`--mixed-metadata-pause-ms 1000` to the crash command. The fixture suspends
both surviving metadata processes, kills the writer, holds the survivors
for the requested interval and resumes them even if injection fails.
The `metadata_survivor_pause` event reports the writer, survivors and
measured hold time. Strong reads keep the same eight-second deadline
across local admission, HTTP attempts and server-directed backoff.
A timed-out GET reports its start time, remaining attempt budget and
earlier refusals. Keep these diagnostic runs separate from the matched
single-voter failure measurements.

A 5,350 ms pause on the stripped Debug server at `132c2b3815` exposed a
read availability limit. The trial used 16 clients, 75 write/read pairs
per client and 64 creates across four catalog clients. In a Raft diagnostic
repeat, both followers still reported the stopped leader after the GET
deadline. They resumed 5.37 s after the fault. A status probe observed the
new leader at 8.79 s and an authoritative catalog read succeeded at 8.80 s.
The [metadata configuration](../../pkg/antfly/src/metadata/runtime.zig)
uses 30 election ticks before jitter at a default 100 ms cadence.
[Paused processes miss ticks](../../pkg/antfly/src/raft/runtime_loop.zig).
The timed-out reads failed the trial. QuePaxa completed the same pause
and cold majorities verified all 1,200 increments and 64 catalog receipts.

With a one-second pause, Raft recovered all 1,200 increments and 64
receipts. QuePaxa reported unknown outcomes for eight increments in one
batch. Its wait for local application of slot 298 expired much later in
the workload. Both readers then observed all eight attempted counts.
The fixture kept those responses unconfirmed and failed the trial.
Neither a later document value nor a timeout establishes which command
produced the value.

After the [peer](../../pkg/antfly/src/quepaxa/peer.zig) and
[row application](../../pkg/antfly/src/data/quepaxa_table.zig) fixes, the
stripped Debug server at `f956dea493` passed four QuePaxa runs with
1,000, 3,000, 5,350 and 1,000 ms pauses. The cold majorities verified all
4,800 increments and 256 catalog receipts. No write required an admission
retry. A passing run cannot establish the cause of a previous timeout.

On January 1 UTC, the stripped macOS arm64 ReleaseFast server at
`28185093af` passed [three temporary outage tests](results/hosted-metadata-survivor-pause-2027-01-01-release-macos-arm64.jsonl).
Both engines completed a one-second pause. QuePaxa also completed a
5,350 ms pause. In each test, cold majorities recovered 1,200 increments
and 64 catalog receipts, with no unconfirmed catalog creates or admission
retries. These diagnostics ran alongside other tests on the same host.
The longer pause has no matching Raft trial on this binary.

The [trial verifier](hosted_failover_comparison.py) excludes survivor pauses
from the matched comparison. For a diagnostic run, pass the requested
`metadata_pause_ms` to `verify`. The event must identify the stopped writer
and both other voters, and the measured pause must cover the requested
duration. On a failed trial, `raft_apply` in the voter report retains the
queue state, time budget and applied index when available. None of these
observations establish the result of an individual write.

Three interleaved pairs on December 12, 2026 used identical stripped arm64
macOS Debug binaries on a shared workstation. All six trials verified 400
updates, 400 strong reads, and 16 catalog creates before checking both cold
majorities. The table shows medians of per-trial results. Data throughput
counts updates and reads together and excludes catalog operations.
[Per-trial results and executable digests](https://github.com/antflydb/antfly/blob/d27f72234f7c4fce1e6a865ce02961a3e2b32918/zig/bench/consensus/results/hosted-stack-metadata-crash-2026-12-12-macos-arm64.jsonl)

| Stack | Data ops/s | First new update acknowledgment | First new catalog commit | Update p99 | Catalog create p99 |
| --- | ---: | ---: | ---: | ---: | ---: |
| Raft | 125.92 | 3.346 s | 3.363 s | 3,211 ms | 3,355 ms |
| QuePaxa | 180.03 | 189 ms | 102 ms | 328 ms | 221 ms |

The median paired throughput gain was 43%, with gains of 33% to 98%.
Early runs also exposed an index deletion error after a metadata voter
was lost. The surviving authority returned index-not-found, which generic
endpoint failover replaced with a later connection error. Index mutations
now use the metadata mutation router and preserve definitive responses.

A subsequent stripped pair used the same client counts with
`--mixed-named-full-text --mixed-row-lifecycle`. Both stacks recovered
all 16 receipts and counters and verified that all 16 deleted documents
remained absent. The first new catalog commit after the crash took 65 ms
on QuePaxa and 5,383 ms on Raft in this pair.

#### December 18 metadata crash rerun

Two pairs repeated the default full-text workload above on one macOS arm64
host. Both roles used the same stripped Debug `antfly` executable, launched
with the `metadata` and `data` subcommands. The second pair reversed the run
order. Each trial recovered 16 counters on two cold data voters and verified
17 catalog receipts on both surviving endpoints, including the warmup receipt.

| Pair | Stack | Data ops/s | Update p99 (ms) | Strong read p99 (ms) | First new update ack (ms) | First new catalog commit (ms) | First cold strong read (ms) |
| --- | --- | ---: | ---: | ---: | ---: | ---: | ---: |
| 1 | Raft | 154.31 | 3221 | 3128 | 3200 | 3146 | 355 |
| 1 | QuePaxa | 460.86 | 95 | 59 | 72 | 99 | 1777 |
| 2 | QuePaxa | 439.29 | 111 | 61 | 103 | 65 | 1756 |
| 2 | Raft | 103.40 | 2584 | 2061 | 4560 | 4529 | 5166 |

The throughput window includes the metadata outage. Its duration has a large
effect on a run of only 400 update/read pairs. The faster stack for the
first cold read changed between trials. A steady-state comparison requires a
separate run without the crash.
[Per-trial timings and digests](https://github.com/antflydb/antfly/blob/d27f72234f7c4fce1e6a865ce02961a3e2b32918/zig/bench/consensus/results/hosted-stack-metadata-crash-2026-12-18-macos-arm64.jsonl)

#### December 18 steady-state comparison

Two more pairs omitted `--mixed-metadata-crash` and kept the same executable,
admission limits, client counts and indexing. All 16 timed catalog changes
committed during the data workload in each trial. Both cold majorities
verified every counter and receipt after each run.

| Pair | Stack | Data ops/s | Update p99 (ms) | Strong read p99 (ms) | Catalog create p99 (ms) |
| --- | --- | ---: | ---: | ---: | ---: |
| 1 | Raft | 396.04 | 112.5 | 71.6 | 43.1 |
| 1 | QuePaxa | 487.95 | 86.3 | 48.8 | 70.3 |
| 2 | QuePaxa | 420.44 | 110.4 | 63.5 | 54.5 |
| 2 | Raft | 393.48 | 130.2 | 69.9 | 35.9 |

QuePaxa handled 23% and 7% more data operations per second. Raft had lower
catalog latency at p99 in both pairs. With only 16 catalog samples per trial,
that percentile is the slowest create. These short single-host runs leave
sustained throughput and resource use on separate machines open.
[Steady-state results and digests](https://github.com/antflydb/antfly/blob/d27f72234f7c4fce1e6a865ce02961a3e2b32918/zig/bench/consensus/results/hosted-stack-indexed-steady-2026-12-18-macos-arm64.jsonl)

#### Public register history across a consensus partition

Use stripped server binaries and set `engine` to `raft` or `quepaxa`.
Run from `zig/` with a fresh root for each stack.

```sh
python3 -u bench/consensus/hosted_catalog_recovery.py zig-out/bin/antfly-metadata \
  --data-binary zig-out/bin/antfly-data \
  --metadata-backend "$engine" --data-backend "$engine" --public-read-history \
  --root ".zig-cache/public-read-history-$engine"
```

One writer assigns unique values while two readers fetch the same document
through the public `read_index` API. Add `--public-read-history-writers 2`
to submit overlapping writes through two separate data voters. The fixture
blocks every advertised consensus endpoint while leaving the public APIs
reachable. Every voter must now reject a strong read. The fixture kills
the initial writing process before restoring the links, continues the
workload on the surviving majority, and checks that the restarted voter
catches up. It then cold-restarts the majority and records another round
of writes and strong reads.

Every write has a distinct value. The checker groups the write with the
reads that observed it, requires those reads to follow their write, and
orders the groups using real-time edges between completed requests. A
cycle means no legal order exists. The two-writer fixture requires
overlapping writes through different voters in each traffic phase and
checks that a cold majority recovers the last observed value.

On macOS 27.0.1, the single-writer run on each stack passed with 25
acknowledged versions and 53 successful strong reads, including 48 that
overlapped writes.
During the partition, Raft returned HTTP 504 and QuePaxa returned
HTTP 503 for all three strong reads. Both recovered version 17 on a
cold majority and reached version 25 afterward.
[Single-writer histories and executable digests](https://github.com/antflydb/antfly/blob/d27f72234f7c4fce1e6a865ce02961a3e2b32918/zig/bench/consensus/results/hosted-public-register-history-2026-12-15-macos-arm64.jsonl)

Using the same stripped binaries, each two-writer run passed with 25
acknowledged versions, 59 strong reads, and 18 overlapping pairs of
writes through different voters. Both cold majorities recovered value 17.
Both histories ended at value 24 after overlapping writes of values
24 and 25.
[Two-writer histories and executable digests](https://github.com/antflydb/antfly/blob/d27f72234f7c4fce1e6a865ce02961a3e2b32918/zig/bench/consensus/results/hosted-public-concurrent-register-2026-12-15-macos-arm64.jsonl)

Add `--public-read-history-lost-replies` to drop two public write replies.
The proxy swallows the first reply after the server commits the write.
It submits the second write while consensus traffic is blocked and
drops that reply too. The fixture kills the original writer and cold
restarts the surviving majority. The survivors must agree on the
register value and recover a separate marker row from the first batch.
The second write can still take effect during recovery if a voter
retained it before losing quorum.

A dropped reply leaves the write pending unless the proxy captured
an explicit rejection that rules out an effect. A timeout or status
code alone cannot establish rejection. The checker excludes rejected
writes from the order and fails if a read observes one. It must include
a pending write observed by a read. It may omit an unobserved pending
write. A closed connection places no upper bound on when a pending
write could have taken effect.

The [January 1 release histories](results/hosted-public-register-lost-replies-2027-01-01-release-macos-arm64.jsonl)
used the same stripped arm64 server at `f956dea493` for both engines.
One and two writers per phase produced four legal histories of 90
operations each. Each run checked 25 acknowledged writes, 63 strong
reads and two dropped replies. All 12 partitioned read probes failed
closed. Both cold majorities recovered the first dropped write and its
marker in both runs. The isolated write remained pending on Raft and
was explicitly rejected before commitment on QuePaxa. No read observed
it in any run.

The matched macOS 27.0.1 runs each checked 25 acknowledged writes, 63
strong reads, and two writes with lost replies. Both cold majorities
recovered the committed batch's marker and register value. In a repeat
QuePaxa run, the cold majority also recovered the value sent during
the partition. The committed batch's separate marker survived.
[Lost-reply histories and executable digests](https://github.com/antflydb/antfly/blob/d27f72234f7c4fce1e6a865ce02961a3e2b32918/zig/bench/consensus/results/hosted-public-register-lost-replies-2026-12-15-macos-arm64.jsonl)

The December 18 rerun used the same combined server binary as the
metadata crash trials. Both 90-operation histories passed. Each voter
rejected the partitioned strong read. Both cold majorities recovered
marker 26. Raft recovered register value 26 and QuePaxa recovered value
27 from the second pending write. Each outcome satisfied the observed
read and write ordering.
[December 18 histories](https://github.com/antflydb/antfly/blob/d27f72234f7c4fce1e6a865ce02961a3e2b32918/zig/bench/consensus/results/hosted-public-register-lost-replies-2026-12-18-macos-arm64.jsonl)

On December 29 UTC, both backends passed with one and two writers on
arm64 macOS. Each of the four histories included 63 reads, 25 acknowledged
writes and two lost replies. All 12 strong reads attempted during the
partitions failed with HTTP 504. The surviving voters agreed on the
register and preserved marker 26 after each cold restart.

In the two-writer QuePaxa run, the second dropped response was HTTP 409
with an unknown outcome. Both survivors recovered value 27. Raft returned
the same response class in both runs and recovered value 26. A client
cannot safely replay the write or conclude it committed from that status.
These runs used the same stripped Debug binary with local inference off
(`e53d990205ae5305ad2736d70a1a972c0f80d11e78755872ed812cc45b64dd72`).

A second stripped Debug build
(`df5e2b55bbf229e21d90c4b6f30077b9f664a49c70d5f37d7b43a06c714be22d`)
passed all four histories again. The checker ordered 100 acknowledged
writes and 252 strong reads, including 183 that overlapped writes.
The QuePaxa single-writer run recovered value 27 after a dropped HTTP 409.
The two Raft runs recovered 26 after the same status. The QuePaxa
two-writer run recovered 26 after a dropped HTTP 503. Marker 26 survived
all four restarts. Retry decisions must use the admission and outcome
information in the response when it is available. Clients that lose the
reply must reconcile any operation that may have been submitted.

#### Indexed inserts during a data writer crash

Run the same public API workload against either full stack by setting
`engine` to `raft` or `quepaxa`. Build both server roles with
`-Doptimize=ReleaseFast -Dstrip=true -Dlocal-inference=false` and run
from `zig/`.

```sh
python3 -u bench/consensus/hosted_catalog_recovery.py zig-out/bin/antfly-metadata \
  --data-binary zig-out/bin/antfly-data \
  --metadata-backend "$engine" --data-backend "$engine" \
  --mixed-rows 16 16 --mixed-default-full-text --mixed-voter-crash \
  --root ".zig-cache/hosted-writer-crash-$engine"
```

Each client inserts a fresh indexed document through the public batch route
with `sync_level=write` and follows it with a `read_index` point lookup from a
surviving voter. After half the writes are acknowledged, the fixture kills the
initial Raft leader or QuePaxa writer and redirects new requests across both
surviving gateways. It measures the time from the kill to the first acknowledgement
for a write dispatched after the kill. The acknowledgement gap starts at the last
acknowledgement before the kill. The client never replays an ambiguous
write. For each such write the current harness reads the affected key and
counts it as `unacknowledged_visible` or `unacknowledged_missing`. An
initially missing key can commit later. After a cold restart, strong reads
through both surviving gateways must agree on presence and payload. Every
acknowledged insert and every insert visible to the earlier strong read
must still be present. Earlier trials used a setup row for the live read
after an ambiguous write and checked that write only after cold restart.

Four interleaved pairs on December 12, 2026 used the same stripped arm64 macOS
Debug executables on a shared workstation. Each trial issued 256 inserts and
256 strong reads. The table reports medians of trial measurements, including
the p99 measured within each trial. Throughput counts acknowledged writes over
the entire timed run, including the fault and strong reads.
[Per-trial results and executable digests](https://github.com/antflydb/antfly/blob/d27f72234f7c4fce1e6a865ce02961a3e2b32918/zig/bench/consensus/results/hosted-stack-writer-crash-2026-12-12-macos-arm64.jsonl)

| Stack | Acknowledged writes/s | First new acknowledgement | Acknowledgement gap | Acknowledged write p99 | Strong read p99 |
| --- | ---: | ---: | ---: | ---: | ---: |
| Raft | 40.50 | 3.807 s | 3.807 s | 753 ms | 3.879 s |
| QuePaxa | 163.07 | 40.2 ms | 40.4 ms | 143 ms | 85.5 ms |

The cold majorities recovered all 1,993 acknowledged writes. They also found
nine of the 55 writes with unresolved outcomes. Both cold gateways agreed
on every row. The first new acknowledgement ranged from 3.068 to 4.359 s for
Raft and 29.0 to 51.6 ms for QuePaxa.

#### A full disk on a data voter

On January 1 UTC, a stripped macOS arm64 ReleaseFast build of `28185093af`
with local inference disabled passed [12 capacity checks](results/hosted-disk-full-2027-01-01-release-macos-arm64.jsonl)
on isolated 256 MiB APFS volumes. Both engines continued writing through
a healthy majority with a full projection on one voter. In three QuePaxa
runs per fault, the first successful write after freeing space took
431–991 ms for a full WAL and 533–2,577 ms for a full voter. All eight
data cases recovered a count of three after cold restart. Retrying the
identified writes preserved that count and a fresh increment raised it
to four. All four QuePaxa catalog cases recovered three acknowledged
receipts and accepted a new mutation.

On January 1 UTC, a stripped Linux ARM64 Debug build of `ccf131cf70` with
local inference disabled passed [12 capacity checks](results/hosted-disk-full-2027-01-01-debug-linux-arm64.jsonl)
on isolated 256 MiB tmpfs volumes. QuePaxa ran the WAL and whole-voter
faults three times each. The time from restoring space to a successful
write ranged from 1.55 to 2.51 seconds for WAL faults and 1.98 to 2.60
seconds for whole-voter faults. Both engines committed through a healthy majority
when only one data projection was full. After a cold restart, all eight
data cases returned three, stayed at three after identified retries and
reached four with a new increment. The four QuePaxa catalog layouts each
recovered three acknowledged receipts and accepted a new command.

The [December 31 APFS run](results/hosted-disk-full-2026-12-31-debug-macos-arm64.jsonl)
passed 21 checks on one stripped Debug binary on macOS arm64 with local
inference disabled. QuePaxa ran five repetitions each with a full WAL,
a full voter and a full projection. Raft ran the projection case twice.
The four remaining checks covered the QuePaxa catalog with its original
log, compacted log, isolated projection and isolated WAL.

All 17 data cases reached the expected outcome on the first pressure
write. Every WAL fault was confirmed in the target voter's log. Each
projection-only write committed and a healthy replica served the result.
After restart both survivors returned the original result on the first
replay of each identified increment. The count stayed at three until a
fresh increment advanced it to four. All four catalog majorities recovered
three receipts and accepted a fresh mutation.

The WAL fixture requires a new failed append for the selected group and
voter. An unknown write outcome alone cannot establish that the append
was attempted. If the fault has yet to fire, the fixture can present the
same request and idempotency key again within the original 35 seconds.
The evidence records each status in `fault_write_statuses`. Projection
writes and cold receipt checks still use one attempt.

At `9976d5058a`, stripped Debug servers with local inference disabled passed
[13 checks on macOS arm64 with APFS](results/hosted-disk-full-2026-12-30-debug-macos-arm64.jsonl)
and [12 on Linux arm64 with tmpfs](results/hosted-disk-full-2026-12-30-debug-linux-arm64.jsonl).
Each platform ran the QuePaxa data WAL and full-voter cases three times
each. Both engines served a committed read through a healthy replica while
the table store was full. Each data majority recovered a count of three,
replayed the identified increments without changing the count, then advanced
it to four. All four QuePaxa catalog layouts on each platform recovered
three acknowledged receipts and accepted a new mutation. These runs
exercise filesystem exhaustion and restart. A physical power cut remains
a separate test.

The [December 28 stripped Debug runs](results/hosted-disk-full-2026-12-28-debug-macos-arm64.jsonl)
filled the table store twice per engine on macOS arm64. Each voter served
a direct strong read before the fault. Under pressure, the local read
returned HTTP 504 on Raft and 503 on QuePaxa. All four public reads through
the affected gateway returned HTTP 200 with the committed payload. After
the writer stopped, each surviving pair accepted another increment, recovered
a count of three on cold restart and advanced it to four. The two QuePaxa
data WAL cases recovered the same counts. All four QuePaxa catalog cases
recovered three acknowledged receipts and accepted a new mutation.

The [December 26 stripped Debug runs](results/hosted-quepaxa-disk-full-2026-12-26-debug-macos-arm64.jsonl)
repeated all seven cases on macOS arm64 after the voter recovery changes.
Each data majority recovered a count of three and advanced it to four.
Each catalog majority recovered three acknowledged receipts. During WAL
pressure the catalog reported the initial mutation as unknown and rejected
the subsequent attempt on the fenced voter before proposal. During
projection-only pressure it reported a commit. All seven cases recovered
in the running process before the cold restart checks.

The [December 23 stripped Debug runs](https://github.com/antflydb/antfly/blob/d27f72234f7c4fce1e6a865ce02961a3e2b32918/zig/bench/consensus/results/hosted-quepaxa-disk-full-2026-12-23-debug-macos-arm64.jsonl)
on macOS arm64 passed all three data and four metadata cases using a
separate 256 MiB APFS image for each case. Each data pair recovered a
count of three after cold restart and accepted another increment. Each
metadata pair recovered all three acknowledged receipts and accepted a
fresh mutation. The catalog reported an unknown outcome during pressure
on the original WAL, compacted WAL and isolated WAL. The projection-only
case reported a commit. These runs exercised filesystem capacity.
The separate [quota test](wal_recovery_test.zig) injects a sync failure
while keeping the reported free space constant.

Run this scenario with both production server roles built with
`-Dstrip=true`. The fixture mounts a private 256 MiB filesystem for the
selected storage path on data voter 100 and unmounts it on exit. It uses an APFS
disk image on macOS and a tmpfs mount on Linux. For Linux, run inside a
disposable container with mount permission in its own mount namespace.
Use a fresh runtime root for each run. On Linux, use container-local storage
for this root. On macOS, choose a root outside any directory shared with a
container, since a VM can keep files on the APFS image busy. The tmpfs
experiment exercises Linux filesystem capacity errors.
Process logs stay outside the pressure filesystem. Use
`--data-disk-full projection` on either engine to fill only the table store.
On QuePaxa, `wal` isolates the consensus WAL and `voter` puts both stores on
the pressure filesystem.

```sh
python3 -u bench/consensus/hosted_catalog_recovery.py zig-out/bin/antfly-metadata \
  --data-binary zig-out/bin/antfly-data \
  --metadata-backend quepaxa --data-backend quepaxa --data-disk-full wal \
  --root .zig-cache/hosted-wal-disk-full

for engine in raft quepaxa; do
  python3 -u bench/consensus/hosted_catalog_recovery.py zig-out/bin/antfly-metadata \
    --data-binary zig-out/bin/antfly-data \
    --metadata-backend "$engine" --data-backend "$engine" \
    --data-disk-full projection --root ".zig-cache/projection-full-$engine"
done
```

In the QuePaxa WAL and whole-voter cases, the fixture stops one healthy
voter and fills the image until a consensus
WAL append reports `NoSpaceLeft`. It leaves some reported free space on
the image because an append can still fail when the filesystem requires
more blocks than the logical record size. With only one writable voter,
public writes and strong reads through both gateways must report
unavailability or an uncertain write outcome. The fixture restarts the
other healthy voter, retries the same identified mutation, and checks the
payload and single increment on the healthy pair. It checks that the full
voter makes no WAL reopen attempt under the same pressure, then stops
the writer and frees space. The formerly full voter must
form a majority with the other survivor and commit a new identified
update in the same process. It then cold-restarts that majority, verifies
that both identified writes replay exactly once, and checks a fresh update
through point reads, scans, and queries.

The fixture identifies a failed consensus append from the affected
voter's WAL capacity observer. This includes failures before the file
writer runs. It checks that recovery starts only after space returns.
The voter must also sync a temporary file in the WAL directory before
giving up its current owner. An increase in reported free blocks alone
can occur while sync still fails.

In the table-store case, the healthy writer acknowledges the increment
while the other voter's table WAL fails to append it. The affected voter
must refuse a direct strong read. QuePaxa shares a 250 ms delay between
attempts to replay a full projection, so a large blocked entry leaves
time for quorum probes. Raft keeps heartbeat responses for the persisted
term flowing while its apply queue is full. The public gateway must return the new
count and the exact payload through a healthy replica. After the writer
stops and space returns, the original process must apply the committed
entry and accept a new increment. The surviving pair must recover the
count after a cold restart and serve the next increment through point
reads, scans and queries.

Both engines replay the original increment using its `Idempotency-Key`
through a healthy pair, through the repaired voter and through both voters
after a cold restart. Each replay must leave the document count unchanged.
Both data and catalog scenarios inspect the affected voter's log for
errors that background workers could not carry across the runtime boundary.

The shard HTTP tests separately inject `NoSpaceLeft` after a partial
receipt write and after checkpoint replacement before directory sync.
For both receipt encodings, the voter fences reads and retries publication
at the same committed prefix. The tests verify the original rejection
and its absence-of-effect evidence before and after a cold reopen.

On macOS 27.0.1, the three-layout run with stripped binaries measured
265 ms from freeing space to a new acknowledged write for the table store,
548 ms for the full voter volume, and 471 ms for the dedicated WAL.
Each cold majority recovered both identified writes and committed a
fresh update.

With the dedicated WAL on macOS 27.0.1, the previous binary attempted a
reopen under pressure and encountered `NoSpaceLeft` again. The updated
binary resumed writes in 488–561 ms across two runs after space returned.
Before each run removed the filler file, the filesystem still reported
about 5.6 MiB available despite the earlier failed append.

Two earlier live recovery runs on macOS 27.0.1 acknowledged a fresh write 976 ms
and 690 ms after space was freed. While the disk was full, both gateways
returned HTTP 503 for strong reads. Both cold majorities recovered the
live write and replayed the identified requests without incrementing
the row again.

Two earlier cold-recovery runs on macOS 27.0.1 logged `NoSpaceLeft` while appending to the
consensus WAL. During loss of a writable majority, both gateways returned
HTTP 503 for strong reads. The healthy gateway reported HTTP 409 for the
submitted write with an uncertain outcome. The full voter returned HTTP
503 for its own write request, which failed before admission. Both cold
majorities recovered the exact identified receipt and row contents. A
fresh update succeeded with the formerly full voter in the majority.

#### Metadata catalog replies after writer loss

Run from `zig/` with a metadata executable built using `-Dstrip=true`.
Set `engine` to `raft` or `quepaxa` and use a fresh root.

```sh
python3 -u bench/consensus/hosted_catalog_recovery.py zig-out/bin/antfly-metadata \
  --metadata-backend "$engine" --metadata-catalog-lost-reply \
  --root ".zig-cache/catalog-lost-reply-$engine"
```

The fixture withholds a committed table creation reply, kills the writer
and leaves one voter reachable. That voter must refuse the strong catalog
snapshot and the exact receipt read. The driver records the outcome of a
second prepared creation. On the first cold majority it looks up the lost
reply and replays the original command. Both results must match the exact
receipt obtained before the crash.

The second table reserves a new statement timeline. Raft requires a live
decoder vote from every protected member for a new reservation. With the
writer offline the fixture requires HTTP 426,
`TableTopologyProtocolUpgradeRequired`, `not-proposed-v1` and an empty
receipt on both survivors before restoring the writer. It submits the
same prepared command with all decoders online, then stops the original
writer again. QuePaxa can use the committed decoder enrollment on its
cold majority. If the isolated operation had already committed, its receipt
must match the result of the identified replay.

On each backend the two survivors create, rename and drop a query source.
After a second cold restart, both survivors must return all five receipts
and agree on both table IDs and descriptions. The Raft follower serves
the receipt read using ReadIndex and the same catalog identity checks as
the leader.
[Catalog results and executable digests](https://github.com/antflydb/antfly/blob/d27f72234f7c4fce1e6a865ce02961a3e2b32918/zig/bench/consensus/results/hosted-metadata-catalog-lost-replies-2026-12-15-macos-arm64.jsonl)

#### Rolling restarts of the distributed servers

The [December 23 recovery report](https://github.com/antflydb/antfly/blob/d27f72234f7c4fce1e6a865ce02961a3e2b32918/zig/bench/consensus/results/hosted-recovery-2026-12-23-macos-arm64.json)
records 34 passing cases each for stripped Debug and ReleaseFast builds
at `09e9e2c6f9` on macOS arm64. Each run used the combined server for both
roles. The four upgrade cases started on the stripped ReleaseFast binary
from `2ea7c2abc7` and replaced voters one at a time with the target build.
The test recorded distinct source and target digests and six interruption
measurements per case. These are development builds in the first QuePaxa
release series. Each cluster kept its original replication mode.

The remaining 30 cases per build started directly on the target binary.
All 13 [replication recovery cases](../../e2e/antfly/test_replication_recovery.py)
passed, including the rolling scenarios on a single binary. The 17 selected
[backup and restore cases](../../e2e/antfly/test_backup_restore.py)
covered cold catalog restart, partial native and portable backup retries,
restore cancellation, coordinator loss, damaged backups, five-voter
QuePaxa overwrite, and mixed relational and document restore after
coordinator and owner crashes. The report lists the exact test names.

Build both server roles from the release source and run the shared recovery
suite from `zig/`. Use the Antfly CLI from the e2e setup.

```sh
zig build runtime-artifact -Dstrip=true -Dlocal-inference=false -Doptimize=ReleaseFast -Druntime-artifact-role=data
zig build runtime-artifact -Dstrip=true -Dlocal-inference=false -Doptimize=ReleaseFast -Druntime-artifact-role=metadata
ANTFLY_E2E_QUEPAXA=1 \
  ANTFLY_E2E_METADATA_BIN="$PWD/zig-out/bin/antfly-metadata" \
  ANTFLY_E2E_DATA_BIN="$PWD/zig-out/bin/antfly-data" \
  ANTFLY_CLI_BIN="$PWD/zig-out/bin/antfly-cli" \
  e2e/antfly/.venv/bin/python -m pytest -o junit_family=xunit1 \
    --junitxml=.zig-cache/rolling-recovery.xml e2e/antfly/test_replication_recovery.py
```

For each engine, the rolling test restarts three metadata and three data
voters one at a time from their original disks, starting with the metadata
leader or work owner. While each voter is offline, the survivors acknowledge
a document batch, commit SQL DDL, and serve strong reads. The final cold
majorities verify the documents, deletion, full-text postings, SQL rows, and
all six original catalog receipts and enum types. QuePaxa also returns the
original receipt for an identified request whose response was withheld. The
JUnit report records the elapsed time from issuing each process kill to
receiving the first committed batch response.
[Shared recovery suite](../../e2e/antfly/test_replication_recovery.py)

All five shared recovery cases passed in 90.89 seconds on macOS arm64
with stripped ReleaseFast data, metadata and CLI binaries from
`739c32ab75`. The windowed-key case issued the key through a non-voter,
withheld the original committed reply, and recovered that receipt through
the same gateway and both surviving voters after cold catalog and data
restarts. The retry preserved the later update and deletion.

#### A full disk on a QuePaxa metadata voter

Use the production metadata binary built with `-Dstrip=true`. The
fixture tests metadata voter 2 with its replica directory on the same
bounded filesystem used by the data fixture, first with an original catalog
WAL and then with a compacted WAL.
Two additional cases isolate just the catalog application store or just
the consensus WAL on the mounted filesystem. The fixture keeps process logs
outside it.

```sh
python3 -u bench/consensus/hosted_catalog_recovery.py zig-out/bin/antfly-metadata \
  --metadata-backend quepaxa --quepaxa-catalog-disk-full \
  --root .zig-cache/hosted-catalog-disk-full
```

The fixture prepares a catalog table creation with a large description,
stops the third voter, and leaves enough space on voter 2 for small
background operations. It requires real `NoSpaceLeft` from the consensus
WAL while voter 1 submits the prepared mutation. The submitting voter must
report the outcome as unknown. After the failed append fences voter 2,
both voters reject linearizable snapshots, and the fenced voter reports
that its own later submission was rejected before proposal.

The healthy pair commits the exact prepared command. The fixture then
stops the writer and frees disk space. The formerly full voter must
resume strong reads and commit a new table creation in the same process,
with the other survivor as its only available peer. After cold-restarting
that majority, the fixture checks three original receipts and the exact
catalog contents. It retries the two identified commands from during and
after the fault and verifies that a fresh table creation still succeeds.

Earlier runs on macOS 27.0.1 measured 871–929 ms from freeing space to
the first acknowledged write with the original WAL and 782–822 ms with
the compacted WAL. In the four-case run, those two cases took 3.18 s and
3.03 s respectively.

With pressure isolated to the application store, the healthy writer
commits the identified mutation and returns its receipt. The affected
voter's projection append fails with `NoSpaceLeft`, and its strong read
returns HTTP 503. After space returns, the same process applies the
committed command and returns the exact receipt to a strong read. The
restored voter commits a fresh mutation, and the cold majority verifies
all three acknowledged receipts.

The WAL-only case leaves room on the parent filesystem to expose any
dependence on its free-space counter. Recovery must sample the selected
WAL's filesystem when the append fails and when checking whether space
has returned. The previous binary still returned HTTP 503 when the
60-second recovery deadline expired. The fixed binary resumed writes in
661 ms in the four-case run. The application-store case took 434 ms.

#### Earlier indexed and unindexed trials

One full-stack comparison using local Debug executables ran 400 updates and
400 strong reads per stack with 16 clients and the built-in full-text index.
Raft measured 177 operations/sec, with p99 update and read latencies of
228 ms and 365 ms. QuePaxa measured 241 operations/sec, with p99 latencies of
309 ms and 323 ms. Both cold data quorums recovered all 16 counters and
verified current full-text postings.

A later one-pair full-stack run with the same 16 clients and
`--mixed-rows 16 25 --mixed-default-full-text` measured 323.49 operations/sec
for QuePaxa and 253.73 for Raft. QuePaxa's update and read p99 latencies were
218 ms and 260 ms. Raft's were 108 ms and 186 ms. Raft retried 195 strong
reads after storage-unavailable responses. QuePaxa recorded no retries
and applied the 400 updates in 139 slots. Both cold data quorums recovered
all 16 counters.

With 16 clients and 25 update/read pairs per client, two local Debug runs
using the built-in document schema without indexes measured 483 and 537
operations/sec after enabling HTTP write batching. The prior QuePaxa binary
measured 183 and 277 operations/sec. QuePaxa applied 400 updates in 82 and 95
slots after the change, compared with 400 slots in each prior run. One matched
Raft data run measured 365 operations/sec. Both prior QuePaxa trials verified
the cold counters and later hit HTTP 503 during cleanup. Both candidate
trials completed the recovery suite.

Use `--mixed-default-full-text` to retain Antfly's built-in full-text index.
Each timed update alternates a text value and increments the document
counter. The harness searches for the final text and checks that obsolete
text returns no hits, both before and after cold recovery.
Pass `--follower-data-binary` with a prior data executable to test the same
workload with a new writer and a cold quorum running the prior version.

At 16 clients and 25 pairs per client, two complete indexed Debug runs
measured 548 and 622 operations/sec, applying 400 updates in 111 and 116
slots. The prior QuePaxa binary measured 169 and 234 operations/sec with
400 slots in each timed run. Both prior runs stopped during cold document
reads. The matched Raft run completed at 354 operations/sec. In a separate
eight-client run, two voters on the prior binary cold-recovered all eight
counters and their final index hits after the new writer used 75 slots for
200 updates.

The first 32-client indexed attempt encountered executor saturation while reading
table routing before write admission. With that read retried within the request
deadline, and pending publication proof mapped to a retryable read response, two
Debug runs with both servers rebuilt completed at 440 and 373 operations/sec.
They applied 800 updates in 194 and 222 slots and recovered all counters and
current text postings on a cold data quorum. The runs recorded 32 and 37 write
admission retries and no strong-read retries. The 32-client p99 update latencies
were 2.08 and 1.11 seconds. A repeat at 16 clients completed at 546 operations/sec
with 44.5 ms p99 update latency and no admission or strong-read retries.
The matched Raft data run at 32 clients completed at 315 operations/sec
with 1.09 seconds p99 update latency. It used the same QuePaxa metadata backend.

Add `--mixed-write-admission-limit 32` to both invocations to set a matched
write admission limit. The defaults allow 16 concurrent writes and 32
concurrent HTTP requests per data node. At 32 clients with the override, two
QuePaxa Debug runs completed at 594 and 648 operations/sec versus 312 for one
Raft data run. The QuePaxa runs recovered their counters and text postings on
a cold quorum. Their p99 update latencies were 145 and 57 ms, versus 150 ms for
Raft. All three runs reported zero write admission retries.

At 64 clients with the same 32-write limit and distinct HTTP/1 dispatch
rejections, QuePaxa completed the timed workload at 617 and 571 operations/sec
versus 281 for Raft data. The first QuePaxa run completed recovery and
verified all 64 counters and their text postings on the cold data quorum.
The second timed run completed its 1,600 updates and 1,600 strong reads,
then timed out during cold point-read verification on the second restarted
voter. The two QuePaxa runs counted 134 and 126 write-dispatch retries and
no write-admission retries. Their p99 strong reads were 451 and 494 ms.

Four diagnostic reruns reproduced the cold timeout. The second voter started
each read at applied slot 1 and reached slots 154–195 before the eight-second
deadline, with the other voter already at slots 331–364. The background
follower previously stopped after a transient storage-owner admission failure.
It now uses the application state machine's retry policy and resumes from its
durable checkpoint. The harness checks the second voter's local checkpoint
against the acknowledging voter's cut in addition to reading all documents.
After the fix, all three 64-client runs recovered the counters and full-text
postings. The second voter had already applied the full cut before its first
read in each run. Timed throughput was 452–555 operations/sec, with p99
strong reads of 541–1,037 ms. The Raft control with the rebuilt data server
and the same admission limit measured 291 operations/sec and a 1,508 ms p99
strong read.

`--mixed-read-concurrency` caps in-flight point reads per reader. Waiting for a
client-side permit stays within the eight-second read deadline and counts in the
latency. `--mixed-read-voters 2` assigns clients evenly to the two other
voters. The report counts transport dispatch and storage readiness retries
separately. Each read still requires `read_index` and checks the exact value.

| Data engine | Reader voters | In-flight reads per voter | Operations/sec | p99 strong read (ms) | Read dispatch retries | Storage read retries |
| --- | ---: | ---: | ---: | ---: | ---: | ---: |
| QuePaxa | 1 | Uncapped | 625 | 417 | 5,844 | 286 |
| Raft | 1 | Uncapped | 321 | 1,506 | 10,531 | 4,701 |
| QuePaxa | 1 | 32 | 649 | 361 | 0 | 256 |
| QuePaxa | 1 | 16 | 589 | 316 | 0 | 13 |
| Raft | 1 | 16 | 306 | 1,523 | 0 | 4,317 |
| QuePaxa | 1 | 8 | 548 | 329 | 0 | 0 |
| QuePaxa | 2 | 16 | 801 | 131 | 0 | 15 |

These 64-client Debug runs shared the 32-write admission override and the same
QuePaxa metadata backend. The two-reader QuePaxa run passed cold recovery.
With two uncapped readers, QuePaxa encountered a write executor saturation
error. The two-reader Raft attempts encountered a network error during a
write under both limits, before completing the timed sample.

After extending the deadline-bounded executor retry to full catalog routing
snapshots, the two uncapped-reader QuePaxa runs completed at 694 and 784
operations/sec, with p99 strong reads of 125 and 133 ms. The two capped-reader
runs measured 674 and 768 operations/sec, with p99 strong reads of 124 and
98 ms. The cold quorum verified every counter and text posting in all four
trials. One capped trial subsequently encountered an availability response in
the separate Raft metadata schema check. The rebuilt Raft data control also
encountered executor saturation during a write with two readers. QuePaxa
recorded 3,272–3,972 write dispatch retries and zero read dispatch retries
across the four runs.

A longer run with two capped readers completed 6,400 updates and 6,400 strong
reads at 692 operations/sec. The p99 strong read was 157 ms. The cold quorum
recovered every counter and text posting, and the second voter had already
applied slot 693 before its first verification read. The run counted 15,104
write dispatch retries and zero read dispatch retries.

An experimental data build let buffered HTTP/1 requests wait up to 100 ms
for a handler permit. One 64-client QuePaxa run completed 6,400 updates and
6,400 strong reads at 417 operations/sec, with 596 write-dispatch retries
and a 1,129 ms p99 strong read. Its cold quorum recovered all counters and
current text postings. Another trial stopped on an unknown write outcome.
The 64-client controls stopped on write availability and store-report
availability errors. The smaller 16-client trial completed 400 updates and
400 strong reads at 424 operations/sec, with no dispatch retries and full
cold recovery. The Raft trial stopped on executor saturation. These runs
do not establish a throughput gain. Antfly leaves the HTTP wait disabled.

In a separate 16-client rolling-version trial, the rebuilt writer served
400 updates, and the two previous-version data voters recovered every counter
and text posting after a cold restart. The trial then verified current writes
and strong-read refusal after quorum loss.

## Measured results

| Protocol | Fault | p99 latency (ms) | Longest gap (ms) | Peer messages/write |
| --- | --- | ---: | ---: | ---: |
| Raft, default | Healthy | 7 | 124 | 13.67 |
| Raft, shorter timers | Healthy | 7 | 124 | 36.04 |
| QuePaxa | Healthy | 7 | 124 | 6.01 |
| Raft, default | Slow | 72 | 186 | 15.54 |
| Raft, shorter timers | Slow | 72 | 186 | 45.50 |
| QuePaxa | Slow | 34 | 149 | 21.92 |
| Raft, default | Crash | 4,012 | 4,638 | 8.00 |
| Raft, shorter timers | Crash | 249 | 702 | 26.14 |
| QuePaxa | Crash | 34 | 149 | 14.72 |

The slow-leader result is a reason to test a real network and WAL. The original
Raft leader remains healthy enough to send heartbeats, while the two unaffected
QuePaxa replicas can decide. The crash result is particularly sensitive to
Raft election timing. A deployment comparison would need to include real
request routing, payload fan-out, durable storage and recovery, and measure
owner-dependent writes that cannot finish until their worker produces a result.

## Cold-read repair on loopback

On a three-process macOS cluster with separate WALs, voter C was offline when
A and B recorded a single write. A was suspended with SIGSTOP before announcing
the decision. C restarted and received a fresh read, with B as its only
responsive peer. With a 2,000 ms peer timeout, median wall time across eight
fresh clusters was 2,021 ms on `087c354050` and 17 ms with concurrent repair.
This comparison measures the change to QuePaxa's repair path on one host.
The process recovery suite exercises the same fault with a 120-second RPC
timeout, a 30-second controller deadline, and subsequent writes and rejoin.

The [HTTP cold-read test](http_replication_test.zig) also forces a follower
to learn the missing slot while a candidate request is in flight. When that
request fails, the reader checks the committed prefix under the replica lock.
It continues applying within the original read budget only if the slot has
committed. The test checks all five applied entries against the donor prefix.
Without concurrent progress the same unavailable slot still fails the read.
A later read without a quorum must fail even after the follower catches up.

## Three-process durable write comparison

From `zig/`, run `zig build shard-consensus-durable-bench -Doptimize=ReleaseSafe`.
The target emits one JSON row per cluster. It runs four paired trials per
fault, alternating protocol and fault order. Use `-- --fault pause --trials 2`
to select the suspended-process case. The default value is a zero-padded
64-byte hexadecimal counter. Pass `-- --value-bytes 4096` to use distinct
4 KiB hexadecimal values derived from each key. Both engines receive the same
bytes and the controller checks every recovered value on every voter. Each
cluster starts three independent processes on loopback
with its own directories, consensus WALs and fully synchronized Antfly shard
projections. Both use the production consensus listener with up to 32 concurrent
connections per voter. Both use the same ordered `put` command bytes and
`RaftApplyStore` projection. The client sends one operation at a time over a
pipe to its selected proposer. Each acknowledgement requires a consensus
decision and durable local application. Raft also checks continued leadership
in the accepting term. This workload uses unique keys and does not retry an
ambiguous write.

Each trial warms up with eight writes and waits for the rows to appear on
all three local projections. It measures 128 writes to distinct keys. Latency includes the client round trip. Throughput includes command
generation and receipt checking. Immediately after the last measured receipt, the controller sends SIGKILL
or suspends the initial writer with SIGSTOP. A suspended writer keeps its TCP
connections open throughout failover. The elapsed gap ends at the first
acknowledged write on the surviving pair. The controller knows which process
it stopped. It sends directly to a QuePaxa survivor or polls the surviving
Raft nodes for the newly elected leader every 10 ms.

Antfly's managed Raft HTTP host uses the data-shard consensus settings, the
WAL replica provider, production backend runtime, asynchronous peer senders
and the progress driver with its 100 ms tick and
event-driven Ready processing. QuePaxa uses the ordered-membership log and
background followers with a ten-millisecond idle interval and a budget of 32
entries per turn. Both use their ordinary peer protocols for replication.
The controller campaigns the initial Raft proposer during setup. Subsequent
Raft elections occur on the configured timers.

After another 16 writes, every remaining process receives SIGKILL. Only the two voters
excluding the last acknowledging writer restart. The cold-majority measurement
starts before process startup and ends when both restored projections contain
all 153 rows. Raft elects a leader, and QuePaxa runs a quorum read that can
recover an unannounced decision. The remaining voter rejoins and must reach
the same state through replication. Data equality checks use local inspection.
The controller then stops all three voters and sums the logical file sizes in
each replica directory, including its consensus and application state.

These measurements cover one host, one raw shard projection and a serial
client. Production HTTP admission, metadata workloads, native document and
index costs, concurrent clients and inter-host latency need separate trials.

### Before the native WAL change

Apple M4 Max, macOS 27.0.1, Zig 0.17.0 ReleaseSafe.

| Protocol | Healthy p50 | Healthy p99 | Healthy writes/s | Gap after SIGKILL | Gap after SIGSTOP | Cold majority |
| --- | ---: | ---: | ---: | ---: | ---: | ---: |
| Raft | 0.78 ms | 7.02 ms | 772 | 4,183 ms | 4,188 ms | 4,109 ms |
| QuePaxa | 11.98 ms | 16.16 ms | 82 | 24 ms | 18 ms | 117 ms |

Healthy and cold-majority columns report medians of eight per-cluster
measurements per protocol. Each fault column reports the median of its four
trials. All 16 clusters recovered all 153 expected rows on every voter.
The Raft baseline asserted that its asynchronous sender pool was active.
This was a shared workstation. See the [per-trial results](https://github.com/antflydb/antfly/blob/d27f72234f7c4fce1e6a865ce02961a3e2b32918/zig/bench/consensus/results/durable-loopback-macos-arm64.jsonl).

### With the native WAL durability boundary

The original QuePaxa adapter called `sync(true)` after every WAL append.
For a synchronous LSM commit, the record and its replay position are already
durable. The extra call also flushes deferred LSM work. The native adapter
now completes these writes at the synchronous commit. When the backend
cannot guarantee a synchronous commit, it still calls `sync(true)`.

| Protocol | Healthy p50 | Healthy p99 | Healthy writes/s | Gap after SIGKILL | Gap after SIGSTOP | Cold majority | Files across three voters after rejoin |
| --- | ---: | ---: | ---: | ---: | ---: | ---: | ---: |
| Raft | 0.82 ms | 7.76 ms | 724 | 4,883 ms | 4,856 ms | 4,100 ms | 365 KiB |
| QuePaxa | 2.80 ms | 5.54 ms | 354 | 9.7 ms | 4.8 ms | 59 ms | 743 KiB |

On the same workstation and workload, QuePaxa healthy throughput rose from
82 to 354 writes/s. It reached 49% of the paired Raft throughput and used
about twice the total file bytes at the end of this short run. File sizes
include catalog and projection state and any retained WAL. Measuring write
amplification or long-run disk usage requires additional instrumentation
and a longer run. All 16 clusters recovered all 153 rows on all three voters.
The columns use the same per-cluster medians as the earlier comparison.
[Per-trial results with the native WAL change](https://github.com/antflydb/antfly/blob/d27f72234f7c4fce1e6a865ce02961a3e2b32918/zig/bench/consensus/results/durable-synced-wal-macos-arm64.jsonl).

### Windowed proposal and follower append costs

On macOS arm64, five interleaved stripped ReleaseFast trials per revision
used a preferred voter with a memory WAL. Each trial proposed and learned
1,200 windowed commands with distinct keys and 64 KiB payloads, and checked
each proposed value and the final committed prefix. The control at
`6f6bacb78f` also recomputed the requested digest as the hosted peer did.
The median elapsed time fell from 214.0 ms to 52.9 ms at `2ee2deab74`
(4.05× local throughput). The workload measures local proposal and learn
work without peer transport or disk latency.

The same five-pair workload used slot-bound identities for ordinary
writes and compared `2ee2deab74` with `dfa8e313c3`. The control computed
the digest and submitted through the generic payload path, as the hosted
peer did. The median elapsed time fell from 136.3 ms to 54.1 ms
(2.52× local throughput).

Five interleaved stripped ReleaseFast replay trials per build reopened
a memory WAL with 1,200 committed 64 KiB windowed commands and verified
every original receipt. Verifying the payload in the digest domain named
by its WAL frame reduced median reopen time from 122.5 ms at
`3feeb55981` to 52.3 ms at `9a5b254e6c` (2.34× replay throughput).
The timing covers local verification and recovery without disk I/O.

The stripped ReleaseFast `quepaxa-wal-test` suite passed all 13 tests.
On Antfly's LSM WAL over the modeled device, persisting a predecessor
decision and the next vote used one physical commit versus two when
issued separately. The test exercises both opaque and windowed requests
with synchronous and asynchronous WAL handles. The same suite injects
full-device and torn-write faults and verifies the acknowledged prefix
after reopening.

### Paired payload-size trials

These trials used the same ReleaseSafe replica binaries at both payload sizes on
a shared Apple M4 Max workstation. Each size had four SIGKILL trials and four
SIGSTOP trials per protocol. Every voter recovered all 153 expected keys and
their exact values in all 32 clusters. Each result records the replica binary's
SHA-256. The table gives medians of the per-cluster measurements.

| Value | Engine | Healthy p50 | Healthy p99 | Healthy writes/s | Gap after SIGKILL | Gap after SIGSTOP | Cold majority | Files across three voters |
| --- | --- | ---: | ---: | ---: | ---: | ---: | ---: | ---: |
| 64 B | Raft | 0.82 ms | 8.40 ms | 709 | 5,258 ms | 3,523 ms | 4,074 ms | 0.36 MiB |
| 64 B | QuePaxa | 2.80 ms | 6.01 ms | 349 | 10.5 ms | 5.0 ms | 65 ms | 0.70 MiB |
| 4 KiB | Raft | 1.01 ms | 14.42 ms | 491 | 3,866 ms | 4,524 ms | 4,135 ms | 7.96 MiB |
| 4 KiB | QuePaxa | 3.59 ms | 12.65 ms | 248 | 12.3 ms | 9.0 ms | 72 ms | 10.95 MiB |

QuePaxa sustained about half of Raft's healthy serial throughput at both sizes.
The first write after suspending the original proposer took 5–9 ms with QuePaxa
and 3.5–4.5 s with Raft under this routing policy and election configuration.
The controller knows which voter it stopped. The timings exclude client failure
detection and cover a single loopback raw shard. [Per-trial measurements](https://github.com/antflydb/antfly/blob/d27f72234f7c4fce1e6a865ce02961a3e2b32918/zig/bench/consensus/results/durable-payload-sizes-macos-arm64.jsonl).

### Shared vote payloads at 4 KiB

The candidate QuePaxa proposer reads its first-round payload from the WAL once
and shares the bytes across the voter requests. The first comparison used four
SIGKILL and four SIGSTOP clusters per engine. Median healthy throughput was
390 writes/s for Raft and 179 for QuePaxa. Across all 16 clusters, each voter
recovered all 153 acknowledged keys and their exact values.
[Four-trial results](https://github.com/antflydb/antfly/blob/d27f72234f7c4fce1e6a865ce02961a3e2b32918/zig/bench/consensus/results/durable-shared-payload-macos-arm64.jsonl).

A second run interleaved the same Raft and QuePaxa candidates with the earlier
QuePaxa binary from the payload-size trials. Each fault had six trials. Each
binary occupied every position in the sequence twice per fault. All 36 clusters
passed the same recovery check. The table gives medians of per-cluster results
on the shared M4 Max workstation. The controller knew which voter it had stopped.

| Engine and build | Healthy p50 | Healthy p99 | Healthy writes/s | Gap after SIGKILL | Gap after SIGSTOP | Cold majority |
| --- | ---: | ---: | ---: | ---: | ---: | ---: |
| Raft | 2.71 ms | 32.15 ms | 200 | 3,316 ms | 3,818 ms | 4,220 ms |
| QuePaxa baseline | 6.98 ms | 29.67 ms | 114 | 20.7 ms | 14.6 ms | 150 ms |
| QuePaxa candidate | 6.97 ms | 26.93 ms | 107 | 18.6 ms | 16.0 ms | 146 ms |

Within the 12 matched trial/fault pairs, the candidate beat the earlier
QuePaxa binary on healthy throughput six times. The median candidate-to-baseline
ratio was 0.997, with a range of 0.58–1.83. The reduced WAL read count is
verified by the first-round replication test. This workload showed no consistent
throughput improvement. Raft led the candidate on healthy throughput in all
12 pairs. [WAL read-count test](http_replication_test.zig) · [Interleaved per-cluster measurements](https://github.com/antflydb/antfly/blob/d27f72234f7c4fce1e6a865ce02961a3e2b32918/zig/bench/consensus/results/durable-quepaxa-builds-macos-arm64.jsonl).

To repeat the three-build comparison, supply a saved baseline replica.

```sh
zig build shard-consensus-durable-bench -Doptimize=ReleaseSafe -- --trials 6 --value-bytes 4096 --baseline-quepaxa /path/to/baseline/quepaxa-test-replica
```

### Matched indexed workload with catalog changes

Two interleaved loopback pairs ran both stacks with
`--mixed-rows 8 24 --mixed-default-full-text --mixed-read-voters 2
--mixed-row-lifecycle --mixed-catalog-creates 4`. Both engine selections used
the same stripped debug server executables. Each trial issued 192 indexed
updates, 192 inserts, 192 deletes, strong reads after each write, and four
concurrent SQL catalog creates.

| Pair | Raft ops/s | QuePaxa ops/s | Raft update p99 | QuePaxa update p99 | Raft strong-read p99 | QuePaxa strong-read p99 |
| --- | ---: | ---: | ---: | ---: | ---: | ---: |
| 1 | 217.58 | 283.85 | 94.6 ms | 49.4 ms | 82.1 ms | 98.9 ms |
| 2 | 206.05 | 304.90 | 97.2 ms | 50.2 ms | 90.8 ms | 92.4 ms |

Both stacks verified all eight final counters and all eight deleted keys on
two data voters after a cold restart. The cold metadata quorums also verified
all four catalog creates in each trial. Time to the first verified strong
read on the cold data quorum ranged from 1.64 to 3.70 seconds for Raft and
from 1.56 to 2.64 seconds for QuePaxa.

#### Strong-read quorum experiments

A prototype serialized quorum probes per voter and shared the next fresh
proof among readers already waiting before dispatch. The HTTP test checked
that a read arriving after dispatch used a later quorum, including when its
elected reader was canceled. Three interleaved data-server pairs used the
same metadata executable and a 16-client indexed workload with 24
iterations, two read voters, row lifecycle operations, and four concurrent
catalog creates.
Use the options `--metadata-backend quepaxa --data-backend quepaxa
--mixed-rows 16 24 --mixed-default-full-text --mixed-read-voters 2
--mixed-row-lifecycle --mixed-catalog-creates 4` and vary only `--data-binary`.

| Pair | Independent strong-read p99 | Batched strong-read p99 |
| --- | ---: | ---: |
| 1 | 61.9 ms | 130.0 ms |
| 2 | 97.2 ms | 105.6 ms |
| 3 | 102.3 ms | 93.2 ms |

A second prototype kept independent quorums and bypassed local wire encoding
and decoding for probes and read repair. Its two interleaved pairs ran the
same workload.

| Pair | Baseline ops/s | Direct local ops/s | Baseline strong-read p99 | Direct local strong-read p99 |
| --- | ---: | ---: | ---: | ---: |
| 1 | 383.62 | 382.62 | 90.4 ms | 114.7 ms |
| 2 | 388.21 | 310.45 | 75.2 ms | 146.1 ms |

Every trial recovered all 16 counters and verified all 16 deleted keys and
four catalog creates. The serving implementation retains the independent
quorum path with local wire dispatch.

### QuePaxa voter replacement

Run the hosted replacement scenario from `zig/` with both server binaries
and the `antfly` CLI. The drill uses the CLI alongside the data binary
or the path supplied by `--store-root-cli`. Before successor readiness,
it enrolls each physical store root, binds its ML-DSA-87 verifier and checks
both enrollment stages on the metadata voters.

```sh
zig build antfly -Dstrip=true -Dlocal-inference=false
zig build runtime-artifact -Dstrip=true -Dlocal-inference=false -Druntime-artifact-role=metadata
zig build runtime-artifact -Dstrip=true -Dlocal-inference=false -Druntime-artifact-role=data
TMPDIR="$PWD/.zig-cache/tmp" PYTHONDONTWRITEBYTECODE=1 \
  python3 bench/consensus/hosted_catalog_recovery.py zig-out/bin/antfly-metadata \
  --data-binary zig-out/bin/antfly-data --quepaxa-data --voter-replacement
```

The scenario stops an old voter, seals the predecessor with the surviving
majority, and stages one retained voter and one fresh voter. After activation,
it cold-starts a metadata majority and those two data voters, retries an
original identified write, and checks a fresh write through the new
configuration. It then stops the original donor and starts the unstaged voter.
The two remaining voters must catch up and form a quorum for a new write.
The scenario parks the newly admitted voter's WAL and checks that the same
bootstrap path cannot recreate it or restore quorum. A strong read fails and
the remaining voter does not acknowledge an identified increment. Restoring
the original WAL lets a quorum finish the same increment exactly once. Either
survivor can replay its receipt after both restart.

### Live voter snapshot repair

Use `--live-voter-snapshot-repair` with the same stripped binaries to
qualify snapshot recovery in a five-voter data shard. The fixture stops
a voter before an identified increment and a later checkpoint boundary.
After compacting a donor, it lets the lagging voter recover with only
that donor reachable. It checks the published checkpoint and verifies
that the same data process recovers the original receipt and commits a
fresh write once a quorum is available.

Add `--snapshot-repair-mib N` to write N MiB of distinct document fields
while the receiver is offline. Each batch has its own idempotency key.
If the server reports a retryable unknown outcome, the client reuses the
original key and serialized bytes within the same 35-second budget. The
retry counts distinguish uncertain writes from transaction conflicts.
Unkeyed histories never replay an uncertain write.
The fixture checks the snapshot anchors and compares every byte of the
donor and receiver images in bounded reads. It checks a lost-reply
retry and a fresh write, then restarts the repaired voter. It
checks every document directly on that voter's group endpoint using the
physical table name. A gateway could otherwise read from the donor.
The fixture also queries the local full-text index for each group of up
to 64 documents and checks the exact matching IDs after cold restart.

Add `--snapshot-repair-interrupt` with `--snapshot-repair-mib 129` or a
larger workload to kill the receiver after it syncs part of the image.
The fixture checks that the receiver has yet to publish a selector.
The durable marker must name the donor image and every synced byte must
match the donor. The receiver restarts on the same disk at the marked
offset. The fixture verifies the installed checkpoint and checks that
the staging files are gone. Combine this flag with
`--snapshot-repair-relay` to have the restarted voter repair a second one.

On December 28 the 129 MiB run with both flags stopped voter 104 after
83,885,295 of 170,487,358 bytes had reached disk at index 135. It reopened
at exactly that offset, recovered the increment receipt, and repaired
voter 103 while the original donor was offline. Both cold restarts verified
all 516 documents and their local full-text matches. The macOS arm64
stripped Debug binary had SHA-256
`078e3164a14ca3656774b31223095779953945cd3a51bbc14ecfd09fdfb773cc`.

On December 31 the same interrupted relay with 257 MiB of fields at
`0192e81abe` used a 16 GiB APFS volume. Voter 104 resumed the checkpoint
at slot 505 from byte 83,885,295 of 308,393,158. Voter 101
returned the expected count after 363.52 seconds of quorum recovery.
The original increment still left the count at two. A fresh increment
advanced it to three. Voter 104 reopened cold and later compacted past
four. With voter 100 offline, voter 103 recovered from 104 alone.
Voter 101 returned four after 300.82 seconds. Each cold receiver
served all 1,028 documents and the expected full-text matches locally.
Both old identities left the count at four. A new increment reached five
on 101, 103 and 104. This recovery check used the macOS arm64 stripped
Debug binary with SHA-256
`5752c9e22b60b27a3c99f4021202ef4aeb062c36786c10f364952bb269f11f41`.

On January 1 the 257 MiB interrupted relay passed on a 14 GiB APFS
volume at `a74d2fe6ef`. One seed write returned HTTP 503 and succeeded
under its original identity. Voter 104 resumed at byte 83,885,295 of
308,357,047 for slot 281. Voter 101 served counts two and four after
45.72 and 42.75 seconds respectively. After 100 went offline, 104
supplied the checkpoint to 103. Both receivers served 1,028 documents
and the expected full-text matches after cold restart. Replaying the
original increments left four and a fresh increment reached five on
all three remaining voters. The stripped macOS arm64 ReleaseFast
executable had SHA-256
`957aac800c930d96ba1a91ae3d439c2d4d43abdd7dd5d8865f403d7b8d18e05f`.

Use `--snapshot-receiver-binary PATH` to change only the receiving
voter's executable while it is offline. The voter starts on the original
build and reopens its existing root on the candidate for both live repair
and cold verification. A 17 MiB macOS arm64 run with a stripped ReleaseFast
donor and a stripped Debug receiver verified all 68 documents and local
search results on both repaired voters using the relay schedule below.
This exercises a build change within the first release cycle.

Add `--snapshot-repair-relay` with `--snapshot-repair-mib N` to test a
second repair. The first receiver restarts and serves every document
locally. Three other voters stay online while it compacts past a new
increment. Those three stop before the second stale voter starts.
The second voter must install the newer snapshot from the first receiver
alone. A witness then restores quorum. After another cold restart, the
second receiver must serve the updated counter and every document from
its own projection. It replays increments from both sides of the first
checkpoint, then commits a new increment with the original donor offline.

On December 23 the macOS arm64 stripped ReleaseFast server at `09e9e2c6f9`
passed with 16 MiB of fields. Voter 104 installed the 16,840,045-byte
checkpoint at slot 21 from voter 100. Voter 103 installed the 16,843,185-byte
checkpoint at slot 24 from voter 104. Both recovered 64 documents locally.
The two retries left the counter at four and all three surviving voters
returned five after the fresh increment.

The size test measures recovery separately from request latency. For N MiB
it allows 60 + N seconds for a reopen and 60 + 3N seconds for quorum
recovery during the full-text rebuild. Individual post-install checks
allow 60 seconds. Without the size flag the original 60-second restart and
eight-second request deadlines still apply. A timed-out seed write uses
the same key and payload on every attempt. The post-install increments
each get one request.

On macOS arm64, a stripped Debug build at `72a5ac3925` installed a
292,483,797-byte snapshot for 272 MiB of distinct fields. The donor
reopened in 9.58 seconds. The first successful quorum read via the
witness took 328.90 seconds after starting it. Replaying the original
increment left the count at two. The next increment took 4.48 seconds
and both voters returned three. After a cold restart the receiver served
all 1,088 matching documents locally. Seeding required 17 conflict and
two unavailable retries. Earlier runs exceeded the 60- and 332-second
recovery deadlines and two subsequent runs timed out on eight-second
strong reads. Two voters logged thousands of deferred apply attempts
during the successful run. This test establishes recovery for that
image size and leaves latency under pressure open.

The [stripped ReleaseFast build](#indexed-restore-follow-up-on-macos-arm64-december-21)
installed a 286,172,566-byte snapshot in the same 272 MiB workload on a
14 GiB APFS scratch volume. The donor served the expected count after
5.42 seconds and the quorum via the witness after 34.89 seconds. The
fresh increment took 30 ms. The receiver served the final count after
a 0.34-second cold restart and returned all 1,088 documents locally.
Seeding retried two transport failures and one 503. The Debug and
ReleaseFast runs used different volumes and checkpoint sizes.

A December 23 macOS arm64 stripped ReleaseFast run with the backfill fix
at `2770c5337d` used 1,056 MiB of fields and the default full-text index.
The donor served the expected count after 44.77 seconds. The receiver
installed 1,131,341,423 bytes. Quorum recovery via the witness took 317.80
seconds. Replaying the increment left the count at two. A fresh increment
took 50 ms and advanced the count to three. The subsequent donor read
took 14.30 seconds. After a cold restart the receiver served the expected
count after 8.73 seconds. All 4,224 payloads and the exact IDs from 66
local full-text queries matched. Seeding retried 15 conflicts and three
transport failures. A separate 17 MiB relay run also passed.

Before this change, a 1,056 MiB seed without the search labels reached
`ResourceBudgetExceeded` during private full-text recovery. Replanning
the two smallest segments alone only postponed the refusal. The private
file-backed build can now use a merge task that accounts for actual
allocations and publication costs within the existing hard limit.
A stripped Debug run with this change was still rebuilding at the
3,228-second deadline. In a separate ReleaseFast attempt voter 102
exited before compaction for an undetermined reason. The fixture now
checks every required process during seeding and checkpoint selection
so that such a loss reports the exit status immediately. The successful
run demonstrates recovery at this size, with substantial read delays.

On macOS or Linux, use an empty root and `--snapshot-repair-pressure` with
1–32 MiB of fields to test an index build denied by the disk reserve.
The fixture mounts an isolated 2 GiB filesystem for the receiver group.
Linux requires permission to mount tmpfs. The example uses a stripped
combined executable.

```sh
python3 -u bench/consensus/hosted_catalog_recovery.py zig-out/bin/antfly \
  --data-binary zig-out/bin/antfly --metadata-backend quepaxa --data-backend quepaxa \
  --live-voter-snapshot-repair --snapshot-repair-mib 8 --snapshot-repair-pressure \
  --root .zig-cache/receiver-capacity
```

The macOS arm64 stripped Debug run installed an 8,424,263-byte snapshot.
The default full-text index could not load below its disk reserve. The
receiver deferred the mount, recovered in the same process when space
returned and verified all 32 documents after a cold restart. The original
build had exited during the same capacity denial.

Use `--mounted-compaction` with the same binaries to exercise
`--quepaxa-compact-group` on a serving data voter. The scenario inserts 128
distinct documents with 8 KiB of generated payload each, stops a peer, and
checks that the local voter defers cutover. Eight clients issue identified
increments and strong reads against that voter while the peer comes back
and compaction publishes. The harness then restarts the voter with one
fault at a time. It replaces the selected generation and WAL directories
with regular files in separate runs. It removes the selector, selected WAL,
snapshot, application cursor, result journal and receipt archive individually.
It also tests a bad selector checksum, truncation of the selector, cursor,
archive and snapshot, and extra frames appended to the result journal.
The cursor, journal and archive must reject symlinks even when they point
to the original files. Directory and FIFO faults check that the server
continues to run without blocking on file open. Each restart must leave
the shard unavailable, preserve the evidence and avoid a fallback WAL.
After restoring the files and cold-starting a data majority, the harness
retries every client increment and checks both voters' counters and the
original seeded documents.

Use `--scheduled-mounted-compaction` to exercise automatic scheduling with
an eight-slot threshold. The data voter defers while one peer is offline.
It compacts under identified writes and strong reads after the peer returns,
then builds a second generation after more applied writes. The scenario seeds
264 separate commands before compaction. A cold majority measures the
selected snapshot's packed receipts against the equivalent full-frame
prefix and verifies final counters, exact retry outcomes, and seeded
documents.

Use `--windowed-receipt-compaction` on the sparse archive build. This
runs the same compactions and confirms that both cold voters return the
original windowed result, reject a changed command, and preserve a later
increment. The selected archive must use QRA4 and occupy fewer bytes
than the equivalent QRA3 archive for this workload.
Stripped ReleaseFast data and metadata servers from `f22a34c6e4` passed this
gate. Both cold voters returned the original result and rejected the changed
command. The selected local archive was 17,154 bytes.
On January 1 the [matched trial server](#matched-release-trials-on-january-1)
at `28185093af` also passed the windowed receipt check. Both cold voters
replayed the original result and rejected a changed payload. The selected
QRA4 archive held 13,822 bytes. During a separate 8 MiB transfer a full
receiver deferred index admission. After space returned, the receiver
replayed the original increment, applied a fresh one, and recovered all
32 documents and full-text matches after restart.

As a control, both cold voters built at `739c32ab75` returned the original
outcome and passed the archive-cut check. The gate rejected their QRA3
archive as expected. The servers used stripped ReleaseFast binaries.

The stripped archive fixture also measured a snapshot scan over two
fixed-block windows containing three rejection-bearing blocks. The reader
now uses four positioned reads for the two proof and code ranges, down
from five for the same archive, and reconstructs the identical outcome
stream.

The packed identified-record build published fingerprint-bearing records
in the automatically compacted WAL and preserved exact outcomes through two
compactions. The same build drained a compacted voter and recovered its
original receipt on a cold successor quorum. The cold bootstrap workload
verified all 264 retries and conflicting payload rejections with both the
current and mixed data-voter builds.
[Hosted results and executable digests](https://github.com/antflydb/antfly/blob/d27f72234f7c4fce1e6a865ce02961a3e2b32918/zig/bench/consensus/results/hosted-packed-identified-receipts-2026-12-15-macos-arm64.jsonl)

Two earlier stripped loopback trials with eight clients recovered 1,798
acknowledged traffic increments and 32 subsequent increments. They recorded
longest acknowledgment gaps of 213 and 121 ms during the first cutover
observation window and completed the follow-up compaction automatically.

At `3aa978f955`, a four-client run built with `-Dstrip=true` recovered all
3,051 acknowledged traffic writes and exact retry outcomes after two
automatic compactions and a cold data quorum restart. The first compaction
took 46.30 s to observe under load, with repeated local writer-admission
deferrals and a longest acknowledgment gap of 1.29 s. The server reported
cutover durations of 686 ms and 210 ms for the two generations.
[Trial results and executable digests](https://github.com/antflydb/antfly/blob/d27f72234f7c4fce1e6a865ce02961a3e2b32918/zig/bench/consensus/results/hosted-settled-proposals-2026-12-15-macos-arm64.jsonl)

At `80bbb9cda7`, staging used the durable local applied cut and kept the
committed tail for the WAL rewrite. Two four-client pairs alternated data
builds, followed by one pair with the scheduled harness's client count set
to eight. The metadata executable stayed fixed and both data binaries used
`-Dstrip=true`.

| Clients | Data build | Time to observe first cutover | Longest write acknowledgment gap |
| ---: | --- | ---: | ---: |
| 4 | Before | 10.39 s | 727 ms |
| 4 | Local applied cut | 10.17 s | 121 ms |
| 8 | Before | 10.43 s | 151 ms |
| 8 | Local applied cut | 10.21 s | 111 ms |

The four-client rows are medians across two trials. The earlier writer-admission
deferrals did not recur in these six trials. Every run deferred once for the
offline peer, finished two automatic compactions, and recovered exact retries
on a cold quorum. Across the three trials per build, the first server-reported
cutover took 125–193 ms before and 213–330 ms with the local applied cut.
[Per-trial results and executable digests](https://github.com/antflydb/antfly/blob/d27f72234f7c4fce1e6a865ce02961a3e2b32918/zig/bench/consensus/results/hosted-local-compaction-2026-12-15-macos-arm64.jsonl)

At `1b2c8854e0`, automatic compaction began retrying an unavailable
maintenance quorum after one second plus jitter, with exponential backoff
to the existing ten-second base delay. Two alternating four-client pairs
used the same stripped metadata executable and compared stripped data
builds. From restarting the offline peer to observing the first voter
reopen, the baseline took 11.17 and 22.22 s and the new scheduler took
0.74 and 2.44 s. The slower baseline also deferred once on a snapshot-index
mismatch. All four trials preserved exact retries across two automatic
compactions and a cold quorum restart. A separate eight-client run verified
302 acknowledged writes after two competing compactions formed a cold quorum.
[Per-trial results and executable digests](https://github.com/antflydb/antfly/blob/d27f72234f7c4fce1e6a865ce02961a3e2b32918/zig/bench/consensus/results/hosted-compaction-retry-2026-12-15-macos-arm64.jsonl)

A larger trial used 128 documents with 256 KiB of generated payload each.
With two clients, both the buffered and streaming builds compacted roughly
43 MiB snapshots twice and recovered exact receipts. Peak sampled resident
memory on the compacting voter was 967 MiB with buffering and 981 MiB
with streaming. Their starting samples were 500 and 643 MiB, respectively.
This pair did not establish a process-memory reduction. An eight-client
streaming trial timed out waiting for cutover after a quorum deferral.

Use `--concurrent-mounted-compaction` to request compaction on both the
original target and the returning peer. Clients use the third voter during
both cutovers. The two compacted voters then form a cold majority and must
recover every acknowledged increment and its original receipt. Three
loopback runs recovered 732 acknowledged increments in total. The longest
write acknowledgment gaps during the observation windows were 116, 366,
and 354 ms. The clients retried two strong reads and zero writes across
those runs.

Three interleaved loopback pairs used the same metadata executable and
stripped debug data builds. The baseline at `f6ec942ad2` synced each tail
frame separately. The candidate used durable triplet appends.

| Measurement in ms | Single-frame median | Grouped median |
| --- | ---: | ---: |
| Server drain through reopen | 690 | 448 |
| Longest client write acknowledgement gap while rejoining the peer and observing reopen | 667 | 330 |
| Client write p99 over the same observation window | 838 | 602 |

Drain through reopen took 690, 609, and 775 ms for the baseline and 419,
622, and 448 ms for grouped appends. The test drives clients for one second
before bringing the peer back, so the amount of tail work varies with load.
Earlier small-shard trials measured 10 ms from drain through reopen.

At `81330ca035`, a compaction deferred at an unapplied cut could retry as
soon as the durable application checkpoint advanced. Two alternating
eight-client pairs used the same stripped metadata executable. Median time
to observe both voters reopen went from 3.57 s to 2.71 s. The median of the
longest write acknowledgment gap per trial went from 704 ms to 119 ms.
Both builds encountered snapshot-index deferrals. The first voter's own
reported cutover was longer in both candidate trials. All four runs preserved
every acknowledged increment on a cold quorum of the compacted voters.
[Per-trial results and executable digests](https://github.com/antflydb/antfly/blob/d27f72234f7c4fce1e6a865ce02961a3e2b32918/zig/bench/consensus/results/hosted-compaction-apply-progress-2026-12-15-macos-arm64.jsonl)

At `857057b5c4`, a data voter selects the compacted generation and resumes
from its verified WAL state and apply cursor. Cold startup still validates
the selected files. One scheduled four-client pair measured server cutovers
of 102 and 47 ms before the change and 72 and less than 1 ms after it.
In two alternating eight-client pairs with competing voter cutovers, median
client time to observe both voters reopen fell from 2.55 s to 2.02 s, and the
median longest write acknowledgment gap per run fell from 246 ms to 118 ms.
Median server drain through reopen rose from 200 ms to 361 ms across the
four cutovers per build. All six trials recovered acknowledged writes on a
cold quorum, and the scheduled trials also replayed exact receipts.
Live voter snapshot repair passed with the same candidate binary.
[Per-trial results and executable digests](https://github.com/antflydb/antfly/blob/d27f72234f7c4fce1e6a865ce02961a3e2b32918/zig/bench/consensus/results/hosted-compaction-remount-2026-12-15-macos-arm64.jsonl)

Use `--root-loss-voter-replacement` with `--quepaxa-data` to lose a retained
voter after the predecessor seals. Pass `--store-root-cli` if the Antfly CLI
is separate from the data binary. The fixture checks the original reporter’s
signed boot, stops the voter, then enrolls a fresh root with
`internal store-root proof --replaces-root`. The replacement cannot use the
old root’s seat. The surviving voters activate the sealed roster and repair
it in the next epoch. A cold quorum must return the original receipt and
commit another write.

On arm64 macOS, the old registration interval left the witness advertising
capability 3 for 56 seconds after sealing, even though metadata advertised
registration version 376. With the earlier probe for an activated proof
version, three stripped Debug runs observed the signed boot after 1.675,
1.478, and 2.749 seconds. All three recovered the original receipt and
committed a new write on a cold successor quorum. These intervals start at
the fixture’s first boot check after sealing and exclude earlier setup.

Use `--five-voter-replacement` to qualify a live five-voter drain with the same
stripped binaries. The catalog worker reserves and activates the successor.
The fixture checks the retired voter's work authority and the sealed archive,
then reopens a metadata majority and a data majority that includes the spare.
The data majority must recover the exact original receipt, reject a changed
payload under the same key, and serve a fresh write.
This scenario passed with the stripped executables used for the compaction
retry trials at `81330ca035`.
Use `--five-voter-outage-replacement` to trigger the same handoff by killing
the old data process and waiting for automatic failure detection.

Pass `--replacement-previous-metadata-binary` and
`--replacement-previous-data-binary` with `--five-voter-replacement` to test a
rolling upgrade from a build that hosts five voters. The test leaves one
catalog voter on the previous binary and checks that reservation is refused.
It then upgrades that voter and checks that the data seal waits for an
upgraded majority of retained voters. Writes acknowledged during both checks
must survive activation and cold recovery. Use stripped binaries for both
versions.

Use `--compacted-voter-replacement` to stage a fresh voter from an
authenticated application snapshot with compacted history. The fixture stops
a retained voter and pauses the spare. The old quorum must refuse to seal
until the spare returns and confirms the successor quorum. The fixture checks
the snapshot checkpoint and WAL format before activation. A retained voter
that was offline through sealing then installs the checkpoint from the only
online successor. The new quorum recovers the original receipt and a
post-cutover write after both voters restart.

Use `--learner-precopy-voter-replacement` to move an identified write into
the compacted prefix of a pre-copied learner. The fixture checks the learner's
snapshot, its archived fingerprint, and the write made after the copy. It
then stops the original donor and reopens a retained voter whose verified
local checkpoint is newer than the learner's snapshot. After the learner
and retained voter form a quorum, a second cold restart verifies the original
receipt through both voters and checks the post-cutover write.
Use `--late-learner-precopy-voter-replacement` to keep the learner offline
through successor activation and verify recovery when it returns.

Use `--bootstrap-from-compacted-voter` to start a fresh voter with only a
compacted successor online. The fresh voter must recover the original
identified write, apply later decisions, and form a cold quorum with that
successor after both restart. The predecessor commits 264 identified increments
so the fresh voter imports a receipt prefix larger than 64 KiB. After cold
recovery, the new voter replays every identified increment receipt in the
prefix and rejects changed payloads for all those keys. Both voters read the
exact counter.

The inherited receipt format passed this workload with current and mixed
data-voter builds. The cold witness's WAL segment files totaled 33,309
bytes on the current build and 41,604 bytes on the prior build. Both
trials recovered 269 archived application receipts. Their application
journal tails held three and four additional receipts respectively.
The repeated replacement run also recovered all acknowledged writes across
four successive replacements.
[Hosted results and executable digests](https://github.com/antflydb/antfly/blob/d27f72234f7c4fce1e6a865ce02961a3e2b32918/zig/bench/consensus/results/hosted-packed-inherited-receipts-2026-12-15-macos-arm64.jsonl)

Run `zig build quepaxa-receipt-memory-bench -Doptimize=ReleaseFast -Dstrip=true -Dlocal-inference=false`
from `zig/` to measure the heap retained by a cold voter with 65,535 archived
fingerprints. The benchmark counts consensus allocations separately from
the in-memory WAL and checks every archived request and fingerprint with
zero WAL reads. The dense representation reduced retained heap from
26,749,968 bytes to 20,623,472 bytes on macOS arm64. The exact-only control
retained 18,099,184 bytes on both builds.
Cold bootstrap, repeated replacement, live compaction, and mixed data
builds also passed the exact retry checks.
[Heap measurements and hosted recovery results](https://github.com/antflydb/antfly/blob/d27f72234f7c4fce1e6a865ce02961a3e2b32918/zig/bench/consensus/results/hosted-dense-receipt-fingerprints-2026-12-15-macos-arm64.jsonl)

Storing only the first slot in the ordered retry index reduced the same
fingerprinted workload from 20,623,472 to 18,526,312 bytes on stripped
ReleaseFast macOS arm64. The exact-only control fell from 18,099,184 to
16,002,024 bytes. The updated benchmark also checks each original key
against a conflicting digest and a missing key with the same low 64 bits.
All checks complete with zero WAL reads.

Storing the request ID and terminal control state in one tagged payload
identity removed another 2 MiB of retained heap per voter in the same
65,535-receipt benchmark. On stripped ReleaseFast macOS arm64 builds, the
fingerprinted case fell from 18,526,312 to 16,429,160 bytes and the
exact-only case fell from 16,002,024 to 13,904,872 bytes. Both cases checked all
archived requests with zero WAL reads during lookup.

The same slot index reduces heap for 65,536 live windowed receipts from
16,002,032 to 13,904,872 bytes on stripped ReleaseFast macOS arm64. Both
builds recover every original receipt with zero WAL reads during lookup.

Add `-Dquepaxa-receipt-churn=true` to the receipt memory benchmark to issue
each command just before its decision for two full retry windows. The
stripped ReleaseFast run on macOS arm64 checked the live index after every
decision and all 2,097,152 lookups after compaction and cold recovery.
The recovered voter rejected 1,048,577 expired requests and retained 1,048,575
IDs with their original positions and command digests. The request issued at
the start of the last window expired exactly at the cut. Lookup made zero
WAL reads. The voter retained 426,134,184 heap bytes excluding the in-memory
WAL. The retry window bounds indexed IDs. Committed prefix evidence and
opaque receipts still grow with history.

On December 29 the [paged payload index](../../lib/quepaxa/src/payload_index.zig)
reduced retained voter heap by 49.1% in the two-window run on macOS arm64.
The table shows bytes after cold recovery. Both layouts used stripped
ReleaseFast builds with local inference disabled and excluded the in-memory WAL.

| Workload | Previous index | Paged payloads and 32-bit positions |
| --- | ---: | ---: |
| 65,535 compacted receipts with fingerprints | 16,429,160 | 9,886,624 |
| 65,535 exact-only compacted receipts | 13,904,872 | 7,362,336 |
| 65,536 live windowed IDs | 13,904,872 | 7,362,336 |
| 2,097,152 decisions across two windows | 426,134,184 | 216,709,984 |

Every retry lookup completed without reading the WAL. The two-window run
again rejected 1,048,577 expired IDs and recovered all 1,048,575 live
positions and digests. The measurement covers the consensus allocations
tracked by the benchmark. It does not bound the size of a voter’s history.

On January 1, the same stripped ReleaseFast benchmark on macOS arm64
measured the [in-memory payload layout](../../lib/quepaxa/src/replica_log.zig)
against `cb5f174bb1`. The identity tag now shares space with the WAL offset
and local fingerprint reference. Each distinct payload takes 16 fewer bytes.
All five runs recovered the same request counts with zero WAL reads during
lookup. The table gives retained voter heap in bytes, excluding the WAL.

| Workload | Previous layout | Compact layout | Reduction |
| --- | ---: | ---: | ---: |
| 65,535 archived receipts with fingerprints | 9,886,624 | 8,838,048 | 10.6% |
| 65,535 archived exact-only receipts | 7,362,336 | 6,313,760 | 14.2% |
| 65,535 archived slot-bound commands | 6,182,664 | 5,134,088 | 17.0% |
| 65,536 live windowed IDs | 7,362,336 | 6,313,760 | 14.2% |
| 2,097,152 decisions across two windows | 216,709,984 | 183,155,552 | 15.5% |

The compacted runs each keep one additional decision at the snapshot boundary.
The slot-bound workload indexed no caller IDs. After restart the benchmark
checked every archived command at its original slot and rejected changed
nonces and bytes. The exact-only workload indexed all 65,536 IDs. Across the
layout change the two workloads retained 2,883,896 and 3,408,176 WAL frame
bytes respectively. Use a caller key whenever a retry must find the original
result without knowing the slot. The two-window run saved 32 MiB per voter
and expired the same 1,048,577 IDs. Retained history still grows with
committed decisions.

Two exploratory loopback pairs used the previous data build (`6daa176939`)
and the slot-index build (`5295d720ae`) with the same metadata executable.
Both builds used stripped Debug artifacts. The public mixed workload used
eight clients, 24 iterations, the default full-text index, two read voters,
and row lifecycle operations. Each logical write used a fresh
`<group>:<nonce>` idempotency key held constant across retries.

| Pair | Previous ops/s | Slot index ops/s | Previous update p99 | Slot index update p99 |
| --- | ---: | ---: | ---: | ---: |
| 1 | 176.21 | 224.91 | 107.9 ms | 77.9 ms |
| 2 | 152.71 | 166.61 | 106.0 ms | 111.7 ms |

All four trials verified all eight counters and deletes through a cold
quorum. The trial-to-trial variation limits conclusions about throughput
and tail latency.

Use `--repeated-compacted-voter-replacement` to replace a compacted voter.
Two catalog voters concurrently submit competing plans for the second
cutover while the original response to an identified increment remains
unread. Exactly one plan is reserved. The retiring voter publishes the
sealed archive and application snapshot before reclaiming its WAL. After
cold restart, both successor voters return the same receipt for the
interrupted write, preserve its single effect, and reject a changed payload
under that key. The losing plan still conflicts after activation.

The fixture defaults to eight replacements. Set `--replacement-count 16`
to exercise fourteen live cutovers after the initial two. At least three
replacements are required so the returning voter misses a live cutover.

By default the fixture performs six further replacements with four public clients
issuing identified increments and strong reads during each cutover. After
each cutover, the cold metadata quorum replays every earlier activation and
still reports the newest roster. Only the two newest data voters restart.
Both replay the original and cutover write receipts and return the expected
counters before and after retry. The third metadata voter stays offline
throughout these seven replacements and their cold recoveries.

A returning data voter that missed the six live replacements then forms a
cold quorum with the newest voter. Both must serve every acknowledged
counter. The returning voter commits a new identified increment before
losing its repair donor. It restarts with the other current voter, which
was offline for that increment. Both must recover the same response and
return the counter at exactly two before and after retry. At each cold
quorum, including after the repair donor goes offline, both gateways replay
every live counter’s initial insert and subsequent increments. Each replay
must return the original JSON response and leave the counter unchanged.

The January 1 ReleaseFast run at `28185093af` passed 66 replacements on
a shared macOS arm64 host. The four clients acknowledged 256 inserts and
1,132 increments across the last 64 cutovers. Each cold majority checked
all earlier activations and replayed every identified write. Voter 100
missed all 64, caught up through voter 169, and recovered its next write
with voter 168 after losing 169. The longest gap between acknowledgments
was 6.013 seconds. This single-shard test checks recovery under load.
The [matched trials](#matched-release-trials-on-january-1) used the same
stripped server with local inference disabled.

On December 29, a four-client run with `--replacement-count 66` passed
on a shared macOS arm64 host. Across the 64 live cutovers, the clients
acknowledged 256 inserts and 952 increments. Both members of each cold
majority replayed the identified writes with the original responses and
verified every counter. Voter 100 missed all 64 live cutovers, recovered
with voter 169, then recovered its next write with voter 168 after 169 went
offline. The longest gap between acknowledgments during a live cutover
was 3.884 seconds. This was a recovery test with request tracing enabled.

The stripped Debug executable included the routing fixes in `8e042a6fca`
and used `-Dlocal-inference=false -Dtest-ttl-handoff=true`. Its SHA-256 was
`7b5bd1ed38836ff88a376ec615d83a9300265ee0c81af52ec1f56862932fe4f7`.

On December 24, the [extended runs](https://github.com/antflydb/antfly/blob/d27f72234f7c4fce1e6a865ce02961a3e2b32918/zig/bench/consensus/results/hosted-placement-churn-2026-12-24-macos-arm64.jsonl)
passed with 16 and 32 replacements on a shared macOS arm64 machine using
a stripped Debug server. Four clients issued 56 inserts and 187 increments
in the first run and 120 inserts and 413 increments in the second. Voter
100 missed 30 live replacements in the longer run, recovered with voter
135 and then recovered its next write with voter 134 after losing 135.
These runs check one shard through repeated replacement. They do not
measure throughput or simultaneous churn across many shards.

In two runs with stripped Debug executables on arm64 macOS, the four
cutovers with concurrent traffic acknowledged 51 increments in total. The
longest acknowledgment gap per cutover was 578–622 ms. Both runs verified
all acknowledged increments after the final cold restart.
[Per-trial results and executable digests](https://github.com/antflydb/antfly/blob/d27f72234f7c4fce1e6a865ce02961a3e2b32918/zig/bench/consensus/results/hosted-placement-churn-2026-12-15-macos-arm64.jsonl)

Use `--repeated-voter-replacement` with the same binaries to replace a
second voter in that shard. The fixture drains each retiring node through
the shared node shutdown route, asks the catalog for its replacement plan,
and reserves that plan. The second cutover seals the current epoch with
the original donor offline. After cold metadata recovery, both activations
return their original receipts and the older seal request is rejected.
A cold majority of the newest data voters must recover the write between
cutovers, enforce the first write's idempotency key, and accept a new write.

Use `--disjoint-compacted-voter-replacement` to reserve three fresh physical
roots and activate a compacted successor with no predecessor voters. Before
the seal, the fixture rejects destination checks without an admin grant,
with a different plan digest or sent to the wrong voter. It suspends two
fresh voters, requires the seal to fail, and commits a write to the
predecessor. The seal then succeeds with one predecessor and one successor
offline. Both members of the cold
successor majority must recover that write. The cold successor also
verifies current shard work authority and rejects a token
from the sealed configuration, including when paired with a current
placement record. The retired listener serves an exact retry and forwards a
new identified write through the new placement. With the entire predecessor
offline, an unstaged successor catches up from one compacted voter and joins
a quorum that commits a new write and recovers it after another cold restart.

Use `--resume-voter-replacement` to stop the metadata processes after
sealing a reserved cut. The fixture starts the surviving metadata voters
with `"reconcile_successors": true` in their catalog profiles and waits
for a new committed work owner. A metadata quorum that supports the
successor commands can reserve, stage, and activate a replacement. The
new owner stages and activates the cut through the normal server
endpoints with the former owner still offline. The test then verifies
the original receipt and a fresh write on a cold data quorum.

Use `--automatic-voter-replacement` to start metadata with
`"repair_placements": true`. The fixture requests a drain through the
shared node shutdown endpoint while the voter is serving. Four public
clients send identified increments and read the resulting counters
strongly from another voter during the drain. Each client must complete an
update and strong read after activation. The fixture checks that the old
placement cannot claim work, finalizes removal only after the drain is
complete, and verifies the exact counter totals on both cold survivors.

Use `--automatic-compacted-voter-replacement` to exercise the retiring
listener after the successor takes over. The fixture retries an identified
write through the retiring listener, checks that a changed payload conflicts,
and commits an ordinary document insert through the same listener. It then
stops all successors. The retired listener must report the original keyed
write as unknown and direct the client to reuse the same key. A cold
successor quorum must recover both the original receipt and the forwarded
insert.

Forwarding keeps the original route fence, request identity and deadline.
If every candidate is absent or refuses the write before dispatch, the
gateway refreshes the serving roster. A keyed request can refresh once more
after the peer cache's miss cooldown when its deadline permits. A lost
reply ends forwarding immediately.

Three runs with `-Dstrip=true` on the arm64 macOS workstation measured a
0.85–1.95 s interval from requesting the drain to observing activation. The
longest gap between acknowledged increments that overlapped relocation was
1.41–1.65 s. The first acknowledgment for an increment started after observed
activation arrived in 1.08–1.32 s. Both cold survivors recovered the exact
counter totals from all 177 acknowledged increments across the three runs.

With a durably staged local successor, the data process pins the sealed
predecessor checkpoint, publishes the successor routes, and then archives the
old history. In three alternating pairs on arm64 macOS with `-Dstrip=true`,
the longest acknowledgment gaps were 1.37, 1.31, and 6.33 s with the
previous data binary and 1.28, 1.39, and 0.43 s with archival after publication. Both
binaries used the same metadata binary and all six cold quorums recovered
every acknowledged increment. The updated binary logged 10–15 ms from
detaching the staged predecessors to reopening their successor routes. These
trials are a comparison between two QuePaxa builds.

The shared scaling test places all five shards on three data voters before
admitting one spare. Both backends drain the same original node and must
replace its voter in all five shards with the spare. Timing begins before
the shutdown request. After finalization, the test kills the remaining
data and metadata processes, restarts two voters in each tier, verifies
every original row through a strong read, and commits and reads a new row
in every shard. [Shared scaling test](../../e2e/antfly/test_scaling.py)

Three alternating Raft and QuePaxa pairs on arm64 macOS used the same data
and metadata executables built with `-Dstrip=true`. All six passed.

| Phase | Raft median (range) | QuePaxa median (range) |
| --- | ---: | ---: |
| Drain request to safe termination | 5.23 s (4.22–6.26 s) | 6.46 s (3.87–18.89 s) |
| Cold restart to verified strong reads | 3.04 s (2.92–3.26 s) | 2.88 s (2.31–3.35 s) |
| Cold restart to verified new writes | 3.85 s (3.69–4.58 s) | 3.71 s (3.04–4.14 s) |

Run the shared test with `ANTFLY_E2E_QUEPAXA=1` and point
`ANTFLY_E2E_METADATA_BIN` and `ANTFLY_E2E_DATA_BIN` to the stripped executables.
`ANTFLY_E2E_PHASE_TIMINGS=1` reports drain observation, route removal, safe
termination, and cold recovery times.

QuePaxa retries a conflicting catalog prefix from a fresh ownership-checked
cut before returning to the worker's regular wait. In three alternating
QuePaxa pairs with the same stripped data binary, drain-to-safe-termination
times were 4.43, 4.45, and 17.28 s with the previous metadata binary and
3.87, 3.93, and 3.97 s with the retry. The updated worker logged a successful
replan after a prefix conflict. All six cold-quorum checks passed. In the
17.28 s run, the retiring voter was already out of the catalog routes at
3.94 s, and its local store reporter logged repeated status-generation
conflicts. The trial did not establish the cause of that entire delay.

When the local store-status generation changes during collection, the data
server discards the capture and schedules a fresh report for the next
control round. The focused runtime test forces this race and verifies that
metadata receives only the replacement report. In three more alternating
five-shard pairs, median route-removal-to-safe-termination time was 1.03 s
with the previous reporter and 1.04 s with the updated reporter. All six
cold-quorum checks passed. The earlier 13 s post-route stall still needs
diagnosis.

Use `--cross-shard-voter-replacement` to exercise the same drain on two
shards. Each public transaction reads versions from both tables and writes a
unique pair of documents. The fixture requires committed requests during
the drain and a committed request after both shards activate their new
rosters. It reconciles ambiguous responses through strong reads on both
cold survivors and checks that every pair is either fully present or
fully absent. The cold successor also accepts a new transaction using
versions read before replacement. After that transaction changes a row on
one shard, reusing its old version aborts a second transaction and leaves
both of its writes absent.

The fixture restarts metadata reconciliation on the cold catalog and drains
a second store from both shards while a fresh transaction stream runs. The
new cold metadata quorum replays both activation receipts for each shard
and returns the newest rosters. The new cold data quorum verifies both
rounds of transaction history, recovers the original write receipt, and
commits another cross-shard write using versions read before the second
drain. Each stateless attempt uses a fresh row pair so strong reads can
reconcile ambiguous responses independently.

Two runs with stripped Debug executables on arm64 macOS completed both
drains and verified 18 acknowledged commits and three explicit aborts
from the traffic streams. Both cold voters agreed on every row pair for
the 74 requests whose outcomes were unconfirmed in the client response.
Activation of both shard rosters took 0.84–4.92 s across four cutovers.

The stateless preflight probe removes the other data voter after the first
cold restart. The isolated voter must return
`X-Antfly-Txn-Pre-Decision-Outcome: not-proposed-v1` when the request cannot
validate its read set. After quorum recovery both proposed rows must be
absent. In two runs with the outcome header, the cutover streams observed
47 definite preflight rejections, 13 acknowledged commits, six explicit
aborts, and two inconclusive responses. The cold voters agreed on the
atomic row pairs for all of them.
[Per-trial results and executable digests](https://github.com/antflydb/antfly/blob/d27f72234f7c4fce1e6a865ce02961a3e2b32918/zig/bench/consensus/results/hosted-cross-shard-replacement-2026-12-15-macos-arm64.jsonl)

After fixing phase-two delivery on explicit pre-dispatch refusal
(`e1bfac1b13`), 16 stripped Debug runs on arm64 macOS completed 32 drains
on December 29 UTC. Across 592 requests, the gateway reported 405
preflight rejections, 159 commits, 15 aborts, eight commits pending
recovery, two commits pending visibility, and three unknown outcomes.
The cold voters agreed on atomic row pairs for every attempt. The
original unknown responses still count as unknown. A pending commit
must become visible on both survivors before the test passes.

Three earlier runs of the single-drain scenario with stripped production
binaries on December 11, 2026 verified 183 acknowledged commits and three
explicit aborts across both shards. The cold survivors agreed on both rows
for each of 84 requests with unconfirmed client responses.

Use `--outage-voter-replacement` to exercise
`"repair_failed_stores": true`. The fixture kills a voter without
recording a drain. The metadata work owner requires repeated transport
failures on both registered endpoints. It checks that the reporter,
status generation, and physical root still match before reserving a
repair at the current catalog cut. Cold metadata and data majorities
must recover the placement and the original write receipt.

Use `--split-after-voter-replacement` to continue from that recovered
placement. The fixture captures a real work token before replacement. The
cold successor serves an authenticated merge status request with its current
token and rejects the predecessor token even when paired with the current
placement. The fixture then grows the successor shard past the split threshold,
checks that both ranges use the successor voters, and reads all seeded
documents after cold restarts of the metadata and data majorities.

To exercise the encrypted document and relational variants with one
packaged binary, run from `zig/` with Python 3.11 or later. Obtain the
expected SHA-256 from the build or release manifest.

```sh
python3 bench/consensus/packaged_voter_recovery.py zig-out/bin/antfly \
  --binary-sha256 "$binary_sha256"
```

The runner starts disposable loopback voters with separate temporary
keys for metadata, WAL, data, primary and snapshot protection. The
metadata and data launchers both execute the pinned binary. The runner
checks its digest before starting and after each scenario. Progress
goes to stderr and a successful run emits one JSON report on stdout.
Use `--mode document` or `--mode relational` to isolate a failure.

After the split, each scenario updates a row on either side of the
boundary in one batch and cold-starts the data quorum again. It checks
local projections, new and superseded index entries, and directory
enrollment for both groups. The two groups share the voter root and
transaction session stores. The third voter then catches up. The drill
stops each voter separately, rewraps its ten active envelopes, tests
retries after a lost response, and checks both surviving voters. After
all three restart, each must read both updated projections using only
the new local keys.

All three scenarios reconcile live and retained directories. In the
split case the original offline voter still has six directories, and
two survivors hold archived journals. Those eight retained copies must
block retirement until the drill rewraps them, replays the archives
and cold-starts the successor roster again. The verifier checks the
exported dependency manifest against each directory owner and recovery
receipt. Only live voters receive cold-read receipts. The verifier also
checks the authenticated storage role against each replica path. The
table and its explicit journal need full index enrollment (`graph`).
Sessions, consensus logs and apply stores use `primary`. A rotation that
preserves an incorrect role fails verification.

Use `--scenario five-drain` or `--scenario five-outage` for a five-voter
replacement without a split. Both cases retain ten copies across six
data roots, including five or four sealed journals respectively.
In the encrypted document drill with a single package version, the
predecessor writes a graph edge. The replacement redirects it on a cold
majority and again after key rotation. Forward and reverse traversals must
agree after each restart. The verifier authenticates both adjacency
stores and the full-text segments with each voter's replacement keyring
while that voter is stopped. It includes published repair generations.
Run from a checkout with `scripts/recovery` and the retirement verifiers
available. The container needs no cloud credentials or external network.

The JSON field `rotations` contains one summary per mode. Counts refer
to physical directories. `dependencies_before` counts copies still using
retiring keys after the live rollout. `dependencies_after` covers those
same copies after retained rotation and another cold recovery. The
runner rejects changed owners, missing copies and changes to live
envelopes during the retained phase. The summary covers the disposable
fixture and cannot authorize removal of any deployment key.

### Cold handoff between engines

This section describes an experimental consensus benchmark. Switching
between Raft and QuePaxa is unsupported. Keep operational recovery
and migration on the original backend. An existing benchmark bundle
can still retain a key. Include it in the [retirement inventory](../../ENCRYPTION.md#inventory-of-retained-experimental-transfer-artifacts).
The experiments below are excluded from deployment qualification.

From `zig/`, run each profile with the same packaged CLI for metadata,
data and offline verification. The protected profile uses the locked
Python environment in `e2e/antfly` for the inventory tools.

```sh
python3 tools/run_bounded_zig_build.py -- build quepaxa-protected-native-return-live-test \
  -Doptimize=Debug -Dlocal-inference=false -Dstrip=true -j1
python3 tools/run_bounded_zig_build.py -- build quepaxa-repaired-native-return-live-test \
  -Doptimize=Debug -Dlocal-inference=false -Dstrip=true -j1
python3 tools/run_bounded_zig_build.py -- build quepaxa-native-return-live-test \
  -Doptimize=Debug -Dlocal-inference=false -Dstrip=true -j1
```

The test provisions a source placement through the metadata API, exports
and seals the native image through source data processes, and restarts the
image producer before collecting its attestation. It stages the image with
the data CLI and submits the authenticated cutover to metadata. The test
checks the imported request receipts and commits a fresh write after cold
restarts of the metadata and destination majorities.

The protected profile brings all destinations online to admit directory
snapshot transfer for the current leader, term and voter set. It then
holds back one follower at a time and writes past the retained log.
The follower has to install the encrypted image with its original sealed
witness. Each local WAL wraps both parts with its own key. The stopped
voters authenticate each checkpoint and compare the imported receipt
digest with the approval. The final recovery checks the rows directly on
every voter, including after a second cold boot. Donor keys must still
block retirement while the original copies exist.

The repaired profile first replaces one QuePaxa voter. It requires the
signed activation and cutover records for that replacement, then uses the
ordered successor roster for the return. Keep the original voter disks,
including the removed voter. The return does not authorize reuse of a
retired disk as a destination.

Operators submit source commands to
`POST /internal/v1/groups/{group_id}/tables/{table_name}/native-return-source`
with an internal service credential and a body-bound administrative grant.

- For protected sources, send `prepare_protected_compaction` with
  `group`, `table`, `incarnation`, `epoch` and the ordered source `voters`.
  Use the catalog incarnation and current membership. Every source voter
  must support the protected checkpoint decoder. The command returns the
  applied index. Retry it with the same configuration after a lost reply.
  A missing decoder returns HTTP 426. Drafts cannot activate the decoder.
- `draft` takes the destination identity and voter roster, an entry limit, and
  a snapshot byte limit. It returns the plan, its hex digest, original replay
  receipts, and base64 snapshot and manifest. This endpoint bounds each
  draft to 4,096 entries and 32 MiB of snapshot and manifest bytes. Save
  the draft image, manifest, and replay receipts durably before sealing.
- Before sealing a protected image, submit the signed
  `native_raft_return_cutover` catalog command with `"action":"reserve"`,
  the draft's `plan`, its `scope` and `"ready":[]`. Include the metadata
  group and incarnation, table ID, target group and the 32 digest bytes
  in the scope. The catalog checks the current source and requires an
  eligible, separately enrolled physical root for every destination.
  Wait for the reservation to apply. It prevents a competing successor
  from being chosen while source writes can still advance the cut.
  A draft alone leaves voter repair available.
- `seal` takes the plan and its approved digest as 32 bytes. Submit it to the
  image voter. For a protected return the producer verifies its original
  authenticated capture pin against the stored prefix and current applied
  state. It must use the same ciphertext across retries and restarts.
  A clear source reproduces the approved image. The voter records its
  verification and checks the prefix before proposing the terminal decision.
  On `PrefixChanged`, capture and approve the new draft and repeat the
  reservation with the same migration identity and ordered voters. Keep
  the new image, manifest, receipts and digest together. Repeating a
  successful seal returns the original cut.
  The terminal entry fences the old group and its background replay preserves
  the application at the pre-seal index for reproducible attestation.
- `attest` takes the approval and the draft's replay receipts. Collect a
  source quorum including the image voter. Each attestation checks the
  signer's durable sealed prefix. The image voter also checks its durable
  record of the approved image.


From `zig/`, build and run the three-source, three-destination raw shard test with the command below. To exercise the previous Raft reader, also supply its saved `raft-bench-replica` binary.

```sh
zig build quepaxa-raft-handoff-test -Doptimize=ReleaseSafe -Dstrip=true -Dlocal-inference=false -j1
zig build quepaxa-raft-handoff-test -Doptimize=ReleaseSafe -Dstrip=true -Dlocal-inference=false -j1 -- --previous-raft /path/to/raft-bench-replica
```

The controller verifies a pre-seal abort by restarting Raft and committing another row. On the forward path it kills a source after its seal is durable and before its receipt is returned. It interrupts two destination installs, checks that each original voter refuses to restart, writes through QuePaxa, and cold-starts a majority that excludes the acknowledging writer. It compares all rows on every destination and checks retry receipts across the restart.

Pass `--raft-return-authorizations <path>` to the distributed data server
for native Raft returns. The authorization file is a JSON array with one item
per local returned shard. Each item contains the signed export's `plan` object
and an `authorized` string containing the independently approved 32-byte
plan digest in hexadecimal.

Schedule staging and cutover while the table definition and range topology
are fixed. After the QuePaxa source has sealed, stop the destination process.
Offline staging can read the original QuePaxa placement from live metadata. It
requires the original roster in epoch 1, a disjoint target roster for the same
shard, and a local disk that matches its enrolled store identity. Staging
leaves the published placement alone. When metadata already contains a
`native_raft_return` placement, that placement must carry the same approved
plan digest. The integration fixture serves both phases.

Run the data executable with its usual metadata, replica-root, node and store
options, the authorization file, and `--stage-raft-return <directory>`. Use a
destination root without a QuePaxa enrollment for that shard. The bundle directory contains these files.

- `return.json` with `target_group`, `seals` and `receipts` from the sealed export.
- `snapshot.bin` with the exported snapshot bytes.
- `snapshot-manifest.bin` with the exported application manifest. A protected
  return requires this authenticated witness.

Keep the approval file separate from the bundle. The protected drill
verifies each source envelope, checks the local retirement block on
retained donors and reconciles the transfer bundle against its fleet
plan. After cutover it forces a new Raft checkpoint, checks the approved
plan and imported receipt commitment and reopens a cold majority. These
locally generated inventory pins have no authority in a deployment.

The staging command uses the configured `antfly.quepaxa.peer_key` to check the
source attestations. It also checks the local target voter, the approved digest
and linearizable metadata placement. It installs the native checkpoint and
exits before starting listeners. While metadata still lists the QuePaxa
placement, successful staging reopens the durable Raft checkpoint and writes
one JSON readiness receipt to standard output. Keep the receipt from every
destination voter. Before staging, use the store-root enrollment procedure
to register each physical identity and its ML-DSA-87 verifier. Each receipt
binds the approved plan and catalog identity to the enrolled store and disk
with both Ed25519 and ML-DSA-87 signatures. Staging requires the existing
private keys and stops if either one is missing. A retry at the same cut
emits the same receipt. A destination that has advanced its Raft history
cannot issue one.
Submit the approved plan, catalog scope, and complete receipt set through
the signed `native_raft_return_cutover` system-catalog operation with an
administrative grant. A successful response reports `"applied": true`. Metadata
checks every receipt against the enrolled store at apply time and replaces
the source placement with the Raft roster in one transaction. Older metadata
voters must upgrade before the command can be proposed. Once metadata
publishes the placement, start each staged destination normally with the same
authorization file. The staging command can also verify an already admitted
destination.

The server checks that the elected local Raft replica still owns the catalog
route before honoring an `Idempotency-Key`. A changed payload conflicts
with the durable receipt. A plan with `identified_rows` enabled also admits
fresh keys for single-shard document batches with `sync_level=write` and
returns after application. Other return plans support imported keys only.
A normal write without an idempotency key can enter the local Raft leader's
ordinary apply path. Returned followers can forward identified HTTP batches
to the leader when inter-node service credentials are configured. The
receiver revalidates the route and handles the request identity locally.
The return guard rejects forwarded Raft protocol proposals and keeps the
authorized voter set fixed. The linked-owner test
(`zig build quepaxa-mounted-table-test -Dstrip=true -Dlocal-inference=false -j1`) stages three native Raft voters in
separate roots. It tests a cold majority election, replay on the new leader,
and recovery of the former leader over the peer transport. Deployment
orchestration for staging and switching all voters remains open.

The linked migration scenario can stage all three destination roots with the
installed data executable. It supplies a fixed metadata fixture cut, checks
placement rejection and live-owner exclusion, verifies receipt replay after
cold quorum recovery, and reruns offline staging after the returned shard
has accepted writes.

```sh
zig build runtime-artifact -Druntime-artifact-role=data -Dstrip=true -Dlocal-inference=false -j1
ANTFLY_TEST_NATIVE_RETURN_DATA_BINARY="$PWD/zig-out/bin/antfly-data" zig build quepaxa-mounted-table-test -Dstrip=true -Dlocal-inference=false -j1
```

## Public research-job lifecycle

From `zig/`, run the same production metadata executable with each agent-job backend.

```sh
zig build runtime-artifact -Druntime-artifact-role=metadata -Doptimize=ReleaseSafe -Dstrip=true
python3 bench/consensus/hosted_agent_comparison.py zig-out/bin/antfly-metadata
```

Each trial starts three metadata servers on loopback with fresh storage. In the Raft configuration the client sends requests to the elected leader. In the QuePaxa configuration the servers also run a three-voter agent group, and the client sends requests to its explicitly assigned worker. Both configurations use the production metadata and storage paths. The workload measures job control through the public API. It requests zero inference advances.

Each client creates a distinct research job, follows its HTTP 202 Location, and requests cancellation. Four warm-up jobs precede 128 measured lifecycles. One and four concurrent clients run in separate trials. Four pairs alternate engine order and rotate the concurrency order. Throughput counts complete lifecycles per second. Each JSON line includes per-route HTTP latency, the longest gap between create acknowledgements, total child CPU time through the initial shutdown, and logical file bytes per replica before restart. Startup probes record explicit job-admission refusals separately. Timed operations run once.

After the last cancellation, the controller kills all three servers, starting with the serving worker. It restarts only the two other servers from their own disks and times their first successful read of the last completed job and their first new HTTP 202. Raft elects its successor. The QuePaxa run supplies the successor and the expected previous assignment generation at startup. The controller rereads all 133 jobs on the surviving majority, checks their identity and cancellation flags, and compares each acknowledged terminal row in full. These recovery times include process startup, routing and job admission. The experiment covers process crashes on one filesystem. [Harness](hosted_agent_comparison.py)

On a shared Apple M4 Max running macOS 27.0.1, all 16 ReleaseSafe clusters completed their timed lifecycles. All 2,048 measured cancellations returned a terminal row. The cold majorities recovered all 2,128 verified rows including the warm-ups and new post-restart jobs. Each table entry is the median of four per-cluster measurements. The latency columns report the median of the four within-trial p99s. [Per-cluster results and executable digest](https://github.com/antflydb/antfly/blob/d27f72234f7c4fce1e6a865ce02961a3e2b32918/zig/bench/consensus/results/hosted-agents-macos-arm64.jsonl)

| Clients | Agent backend | Jobs/s | Create p99 | Read p99 | Cancel p99 | First cold read | First cold create |
| ---: | --- | ---: | ---: | ---: | ---: | ---: | ---: |
| 1 | Raft | 88.6 | 11.8 ms | 3.6 ms | 14.6 ms | 4,062 ms | 4,164 ms |
| 1 | QuePaxa | 26.4 | 28.1 ms | 1.0 ms | 27.8 ms | 173 ms | 1,132 ms |
| 4 | Raft | 104.8 | 37.1 ms | 40.2 ms | 45.8 ms | 4,051 ms | 4,157 ms |
| 4 | QuePaxa | 27.0 | 163.8 ms | 155.2 ms | 165.9 ms | 168 ms | 1,118 ms |

Raft had higher steady-state throughput in every matched pair. Increasing concurrency from one to four clients gave QuePaxa little additional throughput and increased tail latency on all three routes. Its preassigned successor recovered reads and job admission sooner in every matched pair. Seven Raft trials reported a startup admission refusal, and six reported one during cold recovery. Those probes are included in the cold timings when they occur after restart.

To compare two QuePaxa implementations on the same workload and check rolling compatibility, keep the previous metadata executable and run both commands from `zig/`.

```sh
python3 bench/consensus/hosted_agent_comparison.py zig-out/bin/antfly-metadata --previous-quepaxa /path/to/previous/antfly-metadata
python3 bench/consensus/hosted_agent_recovery.py zig-out/bin/antfly-metadata --previous-binary /path/to/previous/antfly-metadata
```

The rolling test starts three previous-build processes and upgrades them one at a time on their original disks. It temporarily stops the third voter so that the previous writer must commit with the candidate follower, then the candidate writer must commit with the previous follower. After the last upgrade, the candidate cancels a job and the controller kills all three processes. The previous executable reopens the two non-writers, transfers ownership and accepts another job. The test checks every acknowledged job and the exact terminal cancellation on the cold majority. The returning candidate reads those rows and refuses both mutations under its stale nomination.

Configure a separate backup keyring through `ANTFLY_AGENT_BACKUP_KEYRING` for export, recovery, staging and admission. Preserve the original peer key too. See [paired backup storage](../../../docs/operations/metadata-storage.md#encrypt-paired-backups) for recovery memory and key requirements.

Start a metadata voter with its usual `--quepaxa-agents` profile and `--write-agent-backup /path/to/agent-backup.bin` to export one encrypted catalog and job backup after both quorums are available. Record the catalog cut and source grant from the export log. The destination directory must exist, and each export uses a new filename. To recover missing projections, set `recover_paired_projections_from_backup` to the backup path in the agent profile and use `"mode": "recover"`. Recovery verifies both retained WALs and reapplies commits after the backup.

New backup files also carry the job voter roster and the committed QuePaxa commands through the job snapshot cut. Readers verify that those commands reproduce the authenticated prefix hash. When the Raft catalog has the same stable roster at the capture cut, the backup certifies that roster for both groups. Earlier backup formats remain readable for recovery with retained WALs.

The hosted fixture exercises the executable flag and starts a cold majority with both projections missing on each voter.

```sh
python3 bench/consensus/hosted_agent_recovery.py zig-out/bin/antfly-metadata --paired-backup
```

### Recover a paired backup onto fresh metadata disks

Use a backup that certifies the same stable voter roster for both groups. Prepare a recovery plan for each replacement voter using the original voter ID and the catalog and agent identities of the deployment being restored. The staging root must be a new directory.

```json
{
  "backup": "/backups/agent-backup.bin",
  "root": "/srv/antfly/recovery-voter-2",
  "node": 2,
  "grant": {
    "metadata_group": 9223372036854775809,
    "metadata_incarnation": "11111111111111111111111111111111",
    "agent_group": 901,
    "agent_incarnation": "22222222222222222222222222222222"
  }
}
```

Supply the backup authentication key through `ANTFLY_QUEPAXA_PEER_KEY` or the `antfly.quepaxa.peer_key` secret. Configure the trusted fencing authority’s 2,592-byte ML-DSA-87 public key as hex through `ANTFLY_AGENT_RECOVERY_AUTHORITY_KEY` or the `antfly.agent_recovery.authority_key` secret before staging. Set the [destination journal and projection keyrings](../../../docs/operations/metadata-storage.md) for both groups. Stage each voter offline.

```sh
antfly-metadata --stage-agent-recovery recovery-voter-2.json
```

The stage command prints a hex challenge and stores the 112 raw bytes at `<root>/catalog/antfly-agent-backup-stage.v1`. The challenge binds the authority fingerprint, backup digest, voter ID and a fresh nonce. After permanently fencing the prior deployment, have the authority sign these raw bytes with ML-DSA-87 using the context `antfly/agent-backup-admission/mldsa87/v1`. Save the resulting 4,627-byte signature as 9,254 hex characters. Admit each voter with its own signed receipt.

```sh
antfly-metadata --admit-agent-recovery recovery-voter-2.json --agent-recovery-signature recovery-voter-2.sig
```

Start the admitted voter with its usual cluster endpoints and agent profile in `recover` mode. Set `--replica-root-dir` to `<root>/catalog`, `--replica-catalog-path` to `<root>/catalog.txt`, and `--snapshot-root-dir` to `<root>/snapshots`. Both groups resume at the backup cut. Writes after the cut require the retained-WAL recovery procedure above.

The hosted fixture verifies startup fencing, rejection of a receipt issued for another voter, and recovery of both groups by two admitted voters on fresh disks.

```sh
python3 bench/consensus/hosted_agent_recovery.py zig-out/bin/antfly-metadata --fresh-backup-openssl /path/to/openssl3
```

### Native synced append

Four ReleaseSafe pairs at each concurrency interleaved the previous executable from the Raft comparison with the native synced-append candidate. The workload and host were the same. Each row reports medians across four trials. [Per-cluster results and binary digests](https://github.com/antflydb/antfly/blob/d27f72234f7c4fce1e6a865ce02961a3e2b32918/zig/bench/consensus/results/hosted-agents-synced-append-macos-arm64.jsonl)

| Clients | QuePaxa build | Jobs/s | Create p99 | Read p99 | Cancel p99 | First cold create |
| ---: | --- | ---: | ---: | ---: | ---: | ---: |
| 1 | Previous | 24.8 | 32.3 ms | 1.0 ms | 31.3 ms | 1,134 ms |
| 1 | Synced append | 81.3 | 14.8 ms | 0.9 ms | 12.6 ms | 1,110 ms |
| 4 | Previous | 25.6 | 194.0 ms | 129.9 ms | 181.2 ms | 1,140 ms |
| 4 | Synced append | 87.1 | 52.2 ms | 40.9 ms | 55.9 ms | 1,110 ms |

The candidate improved throughput by 3.20–3.82× across the eight matched pairs. All 16 clusters recovered all acknowledged rows and cancellations, for 2,128 rows verified. The mixed-version rolling exercise passed with the same two executables. The older cold majority recovered all seven acknowledged jobs, including the exact cancellation written by the newer build.

A fresh Raft comparison used the synced-append executable for both engines. The same 16-cluster workload verified another 2,128 rows on cold majorities. Raft sustained higher median throughput at both concurrency levels. The QuePaxa trials used a preassigned successor, and their first cold job admission took about 1.1 s. [Matched Raft and candidate measurements](https://github.com/antflydb/antfly/blob/d27f72234f7c4fce1e6a865ce02961a3e2b32918/zig/bench/consensus/results/hosted-agents-synced-append-vs-raft-macos-arm64.jsonl)

| Clients | Agent backend | Jobs/s | Create p99 | Read p99 | Cancel p99 | First cold create |
| ---: | --- | ---: | ---: | ---: | ---: | ---: |
| 1 | Raft | 84.1 | 16.2 ms | 2.0 ms | 15.0 ms | 4,137 ms |
| 1 | QuePaxa | 77.5 | 15.4 ms | 1.1 ms | 13.9 ms | 1,107 ms |
| 4 | Raft | 94.0 | 53.2 ms | 59.2 ms | 43.1 ms | 4,126 ms |
| 4 | QuePaxa | 83.2 | 57.6 ms | 51.7 ms | 55.7 ms | 1,114 ms |

### Native document inserts and updates

Run `zig build shard-consensus-native-row-bench -Doptimize=ReleaseSafe` from `zig/`. The benchmark creates fresh three-voter shards, inserts a deterministic document set, then applies an increment transform to each row. It measures one-row and eight-row batches separately at the durable `write` level. Each trial kills all three voters after the last acknowledgement, starts only the two non-writers and verifies the exact incremented documents. Pass `-- --previous /path/to/quepaxa-test-replica` to include the previous QuePaxa executable.

Both fixtures apply the production native document commands through Antfly's table state machine. QuePaxa runs the routed table admission path. Raft uses a fixed shard and sends its encoded native batch to the elected local leader. The measurements include process control and local durable application.

Pass `-- --raft-routed` to include a second Raft trial that uses the shared table router and catalog route-fence admission. Both Raft trials use the same executable and fixed placement against the test catalog. The routed trial holds structural admission through proposal acceptance on the local leader and waits for durable application. The `write_path` field identifies the fixed and routed trials.

Pass `-- --rows-per-batch 1 --clients 1 2 4 8 16` to vary the number of concurrent clients targeting one shard. Both fixtures send independent requests to the same replica. Each client sends its next request after the previous one returns. The fixture loads the request bodies before timing and measures through durable local application. Results include per-request p50 and p99 latency, and the trial fails if any request is rejected or any acknowledged document is absent or differs after cold recovery. Use executables with batch-stream support when comparing previous builds in this mode.

Four matched pairs at each batch size compared Raft with the optimistic QuePaxa write path on one shared Apple M4 Max. Each trial measured 96 insert batches followed by 96 update batches. The cold majority recovered all 6,912 documents across the 16 trials. Each table entry is the median of four trial summaries. [Per-cluster results](https://github.com/antflydb/antfly/blob/d27f72234f7c4fce1e6a865ce02961a3e2b32918/zig/bench/consensus/results/native-rows-applied-predecessor-vs-raft-macos-arm64.jsonl)

| Rows per batch | Engine | Inserts/s | Updates/s | Insert batch p50 | Update batch p50 |
| ---: | --- | ---: | ---: | ---: | ---: |
| 1 | Raft | 430.8 | 420.5 | 1.54 ms | 1.52 ms |
| 1 | QuePaxa | 222.6 | 200.8 | 4.12 ms | 4.32 ms |
| 8 | Raft | 2,835.1 | 2,746.2 | 2.15 ms | 1.94 ms |
| 8 | QuePaxa | 1,668.9 | 1,548.9 | 4.22 ms | 4.36 ms |

The measured build allowed all QuePaxa voters to try a local predecessor. The process tests found that a backup could begin voting during a partition and return an ambiguous outcome where its prior read quorum would have timed out before dispatch. Limit the optimization to the preferred voter, which was the writer in every measured trial. Backup nodes keep the read-quorum preflight.

A separate interleaved before/after run on QuePaxa recovered another 6,912 documents. The median matched throughput gain was 8.8% for one-row inserts, 2.7% for one-row updates, 5.5% for eight-row inserts and 6.5% for eight-row updates. Two of the 16 operation and batch-size comparisons regressed. [Before/after measurements](https://github.com/antflydb/antfly/blob/d27f72234f7c4fce1e6a865ce02961a3e2b32918/zig/bench/consensus/results/native-rows-applied-predecessor-before-after-macos-arm64.jsonl)

#### Paired WAL commits

The preferred proposer persists a new payload with its initial binding. A recorder receiving new content persists that payload and its vote together. Each transaction preserves two logical WAL records with consecutive LSNs. The benchmark verifies one paired append on the preferred writer for each timed write.

Four interleaved trials at each batch size compared the paired WAL with its immediate QuePaxa baseline and the Raft fixture on the shared workstation. The cold majorities verified all 10,368 documents across 24 trials. A separate mixed-version run recovered paired records with the previous executable, applied another update, and reopened the data with the paired-WAL executable. The table reports median rows per second. [Per-trial results and executable digests](https://github.com/antflydb/antfly/blob/d27f72234f7c4fce1e6a865ce02961a3e2b32918/zig/bench/consensus/results/native-rows-paired-wal-macos-arm64.jsonl)

| Rows per batch | Engine | Inserts/s | Updates/s |
| ---: | --- | ---: | ---: |
| 1 | Raft | 347.7 | 383.0 |
| 1 | QuePaxa before pairing | 149.7 | 152.2 |
| 1 | QuePaxa with paired WAL | 166.7 | 162.7 |
| 8 | Raft | 2,025.4 | 2,068.2 |
| 8 | QuePaxa before pairing | 1,154.8 | 1,217.4 |
| 8 | QuePaxa with paired WAL | 1,429.9 | 1,483.5 |

The median matched throughput gain was 13.0% for single-row inserts, 18.8% for single-row updates, 24.6% for eight-row inserts, and 20.1% for eight-row updates.

A separate loopback trace of 32 sequential inserts with the paired WAL recorded a missing-predecessor response from each follower on every slot. The proposer sends the previous decision and retries the vote when a follower reports that gap.

A repeat through the build target verified another 10,368 documents. Median matched throughput gains were 9.6% and 9.1% for single-row inserts and updates, and 15.6% and 16.8% for eight-row inserts and updates. With the paired WAL, QuePaxa handled 227 single-row inserts/s and 214 single-row updates/s. Raft handled 441 and 401 respectively. For eight-row batches, QuePaxa handled 1,602 inserts/s and 1,581 updates/s. Raft handled 2,678 and 2,820 respectively. [Repeat results and executable digests](https://github.com/antflydb/antfly/blob/d27f72234f7c4fce1e6a865ce02961a3e2b32918/zig/bench/consensus/results/native-rows-paired-wal-repeat-macos-arm64.jsonl)

#### Predecessor digest with the vote

A proposer in an ordered epoch attaches the digest of its durable predecessor to the next vote request. A follower one slot behind can learn the predecessor and record its vote in that request when it already holds the predecessor bytes. Followers missing content or earlier slots use the same bounded repair stream. When the frame limit prevents sending the hint, the proposer retries the vote without it.

The loopback trace observed 64 missing-predecessor responses on 32 native writes before this change. With the digest attached, all 64 follower votes completed on the first request. A development-only mixed-build trial also recovered the acknowledged updates on a cold majority with one earlier executable.

Six interleaved trials per workload compared the predecessor digest with the paired-WAL build and the same fixed-shard Raft fixture. The cold majorities verified all 15,552 documents across 36 trials. The table reports median rows per second. [Per-trial results and executable digests](https://github.com/antflydb/antfly/blob/d27f72234f7c4fce1e6a865ce02961a3e2b32918/zig/bench/consensus/results/native-rows-predecessor-digest-macos-arm64.jsonl)

| Rows per batch | Engine | Inserts/s | Updates/s |
| ---: | --- | ---: | ---: |
| 1 | Raft | 494.6 | 467.2 |
| 1 | QuePaxa with paired WAL | 276.5 | 256.5 |
| 1 | QuePaxa with predecessor digest | 317.3 | 287.9 |
| 8 | Raft | 3,332.1 | 3,070.1 |
| 8 | QuePaxa with paired WAL | 1,972.3 | 1,799.4 |
| 8 | QuePaxa with predecessor digest | 2,175.7 | 2,107.3 |

Median matched throughput gains over the paired-WAL baseline were 14.1% for one-row inserts, 13.4% for one-row updates, 9.9% for eight-row inserts, and 15.7% for eight-row updates.

A four-pair repeat verified another 10,368 documents. The repeat's median matched gains were 8.4% for one-row inserts, 6.4% for one-row updates, 9.8% for eight-row inserts, and 11.1% for eight-row updates. Every matched operation and batch size improved in the repeat. [Repeat results and executable digests](https://github.com/antflydb/antfly/blob/d27f72234f7c4fce1e6a865ce02961a3e2b32918/zig/bench/consensus/results/native-rows-predecessor-digest-repeat-macos-arm64.jsonl)

#### Grouped follower WAL commits

A follower that already holds the predecessor payload can commit its decision together with the new payload and vote in one durable WAL transaction. The transaction preserves the three logical records in that order. The follower updates its committed prefix and acknowledges the vote after the transaction is durable. The modeled crash test checks that all the records in an acknowledged group survive, and that recovery resolves a failed durability barrier before the follower votes again.

The native row benchmark counts grouped appends on the followers alongside paired appends on the writer. The mixed-version process test also lets the previous executable reopen the follower that persisted grouped records.

Six interleaved trials per workload compared grouped follower commits with the predecessor-digest build and the same Raft fixture. Both followers used a grouped commit for every timed candidate write. The cold majorities verified 15,552 documents across 36 trials. The table reports median rows per second. [Per-trial results and executable digests](https://github.com/antflydb/antfly/blob/d27f72234f7c4fce1e6a865ce02961a3e2b32918/zig/bench/consensus/results/native-rows-grouped-follower-wal-macos-arm64.jsonl)

| Rows per batch | Engine | Inserts/s | Updates/s |
| ---: | --- | ---: | ---: |
| 1 | Raft | 422.1 | 433.0 |
| 1 | QuePaxa with predecessor digest | 262.0 | 243.6 |
| 1 | QuePaxa with grouped follower WAL | 279.7 | 276.2 |
| 8 | Raft | 2,577.7 | 2,648.7 |
| 8 | QuePaxa with predecessor digest | 1,750.9 | 1,765.3 |
| 8 | QuePaxa with grouped follower WAL | 1,934.9 | 1,974.3 |

Median matched throughput gains were 6.6% for one-row inserts, 10.1% for one-row updates, 7.0% for eight-row inserts, and 14.4% for eight-row updates.

A four-pair repeat verified another 10,368 documents. Both followers again used grouped commits for every timed candidate write. The repeat's median matched gains were 12.5% for one-row inserts, 16.1% for one-row updates, 1.8% for eight-row inserts, and 6.0% for eight-row updates. [Repeat results and executable digests](https://github.com/antflydb/antfly/blob/d27f72234f7c4fce1e6a865ce02961a3e2b32918/zig/bench/consensus/results/native-rows-grouped-follower-wal-repeat-macos-arm64.jsonl)

#### Eager proposer vote experiment

The experimental build at `3da2a37e9a` wrote the preferred proposer's payload, binding, and local vote together. All protocol, shard HTTP, WAL, and process recovery tests passed. The benchmark confirmed one grouped proposer append per timed write and verified 15,552 documents on cold majorities across 36 trials.

The six-pair serial run had a median matched change of +2.6% for one-row inserts, −3.7% for one-row updates, −1.7% for eight-row inserts, and −4.4% for eight-row updates. In a separate four-pair run, three independent shards each used one serial client and 96 batches per operation. Aggregate throughput changed by −1.4% for inserts and +2.7% for updates. The experiment was reverted after these measurements. [Serial results and executable digests](https://github.com/antflydb/antfly/blob/d27f72234f7c4fce1e6a865ce02961a3e2b32918/zig/bench/consensus/results/native-rows-eager-proposer-experiment-macos-arm64.jsonl) [Parallel-shard results](https://github.com/antflydb/antfly/blob/d27f72234f7c4fce1e6a865ce02961a3e2b32918/zig/bench/consensus/results/native-rows-eager-proposer-parallel-macos-arm64.jsonl)

#### First-round payload reuse experiment

The experimental build at `554d5612db` reused admitted payload bytes for a matching first-round binding. A recovered binding with a different digest still loaded its payload from the WAL. The shard HTTP tests exercised both cases. Process recovery passed with homogeneous and mixed executable versions.

Two interleaved, three-replica runs compared the candidate, the grouped follower WAL baseline, and Raft using 96 serial batches per operation. The six-pair run verified 15,552 documents and the four-pair repeat verified 47,232 documents after cold-majority restart. The candidate used grouped proposer appends for all timed writes. The follower counters recorded 384 grouped appends per trial except for one repeat trial that recorded 381. [Six-pair results and executable digests](https://github.com/antflydb/antfly/blob/d27f72234f7c4fce1e6a865ce02961a3e2b32918/zig/bench/consensus/results/native-rows-borrowed-vote-payload-macos-arm64.jsonl) [Four-pair repeat results](https://github.com/antflydb/antfly/blob/d27f72234f7c4fce1e6a865ce02961a3e2b32918/zig/bench/consensus/results/native-rows-borrowed-vote-payload-repeat-macos-arm64.jsonl)

| Rows per batch | Six-pair insert change | Six-pair update change | Repeat insert change | Repeat update change |
| ---: | ---: | ---: | ---: | ---: |
| 1 | +1.3% | −3.4% | +1.8% | −0.5% |
| 8 | −0.9% | −2.7% | −2.3% | −1.9% |
| 32 | | | +1.0% | −0.7% |

Changes are medians of matched throughput ratios against the grouped follower WAL baseline. In the repeat, baseline and Raft median throughput was 282 and 412 rows per second for single-row inserts, and 282 and 406 rows per second for single-row updates. The experiment was reverted after these measurements.

#### Independent clients on one shard

Two ReleaseSafe pairs at each concurrency ran 96 independent single-row inserts followed by 96 single-row increment transforms per cluster. All 20 trials verified the exact values of 1,920 documents on cold majorities. The workload ran on one shared Apple M4 Max while other builds were active. The table reports the median of the two trial summaries. [Per-trial results and executable digests](https://github.com/antflydb/antfly/blob/d27f72234f7c4fce1e6a865ce02961a3e2b32918/zig/bench/consensus/results/native-rows-concurrent-clients-macos-arm64.jsonl)

| Clients | QuePaxa inserts/s | QuePaxa updates/s | QuePaxa insert p99 | QuePaxa update p99 | Raft inserts/s | Raft updates/s | Raft insert p99 | Raft update p99 |
| ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: |
| 1 | 116.1 | 126.2 | 56.8 ms | 25.8 ms | 197.3 | 169.2 | 26.6 ms | 36.7 ms |
| 2 | 101.5 | 93.0 | 177.5 ms | 148.4 ms | 247.9 | 281.1 | 30.4 ms | 19.1 ms |
| 4 | 99.8 | 103.3 | 246.6 ms | 274.8 ms | 312.4 | 375.1 | 34.7 ms | 23.4 ms |
| 8 | 112.7 | 105.4 | 319.6 ms | 436.1 ms | 428.5 | 424.9 | 38.4 ms | 41.8 ms |
| 16 | 87.8 | 90.8 | 894.2 ms | 676.2 ms | 485.4 | 470.3 | 59.3 ms | 69.8 ms |

QuePaxa throughput peaked at one client, and both write tails grew as clients increased. Each QuePaxa trial recorded 192 grouped proposer appends and 384 grouped follower appends. The counters measure the grouped appends that reached the WAL. Measuring competition before a slot is chosen requires instrumentation at proposal admission. The fixtures still differ in routed admission, so the measured gap covers the two fixture paths as a whole.

A four-pair repeat at one, eight, and sixteen clients verified another 2,304 documents with the same executables. QuePaxa peaked at one client again. At sixteen clients, it handled 113 inserts/s and 137 updates/s, with p99 at 488 ms and 479 ms. The corresponding one-client results were 155 inserts/s and 165 updates/s, with p99 at 59 ms and 20 ms. Raft reached 725 inserts/s and 737 updates/s at sixteen clients. All QuePaxa trials again recorded 192 grouped proposer appends. The follower count was 384 in eleven trials and 381 in one. [Repeat results and executable digests](https://github.com/antflydb/antfly/blob/d27f72234f7c4fce1e6a865ce02961a3e2b32918/zig/bench/consensus/results/native-rows-concurrent-clients-repeat-macos-arm64.jsonl)

#### Local write queue experiment

The queue gives local callers a turn on the mounted shard before obtaining the predecessor used to admit a write. The caller releases its turn after the requested consensus and local application guarantee. Remote proposals still contend through the consensus protocol.

Four interleaved ReleaseSafe trials per load compared the queue prototype with the earlier QuePaxa binary and the fixed-shard Raft fixture. The 48 trials recovered all 4,608 documents on cold majorities. Each QuePaxa comparison in the table is the median of four matched percentages. [Per-trial results and executable digests](https://github.com/antflydb/antfly/blob/d27f72234f7c4fce1e6a865ce02961a3e2b32918/zig/bench/consensus/results/native-rows-local-write-queue-experiment-macos-arm64.jsonl)

| Clients | Insert throughput change | Update throughput change | Insert p99 change | Update p99 change |
| ---: | ---: | ---: | ---: | ---: |
| 1 | −8.7% | −1.8% | +19.5% | +35.7% |
| 4 | +14.1% | +16.8% | −59.7% | −75.8% |
| 8 | +17.8% | +25.7% | −69.9% | −78.9% |
| 16 | +39.4% | +44.6% | −76.9% | −79.4% |

At sixteen clients the queue prototype sustained median rates of 227 inserts/s and 240 updates/s. The paired Raft fixture handled 1,111 inserts/s and 1,114 updates/s. The prototype checked cancellation with the queue mutex held during the final handoff. The code revision moves that callback outside the mutex. The throughput results above are for the prototype.

The revised queue passed process crash recovery and mixed-version native voting and cold recovery against the earlier QuePaxa executable. A four-pair repeat on the revised code recovered all 3,456 documents across 36 trials. At eight clients the median matched throughput gains were 26.0% for inserts and 24.6% for updates, with p99 down 76.8% and 69.8%. At sixteen clients throughput rose 10.6% and 35.4%, with p99 down 61.6% and 75.4%. The single-client throughput changes were +8.5% and +56.8% in the repeat, compared with −8.7% and −1.8% in the prototype run. [Revised queue results and executable digests](https://github.com/antflydb/antfly/blob/d27f72234f7c4fce1e6a865ce02961a3e2b32918/zig/bench/consensus/results/native-rows-local-write-queue-revised-macos-arm64.jsonl)

#### Serial write diagnostic

Four interleaved pairs on the same QuePaxa executable compared 96 serial raw puts with 96 serial native inserts. The raw fixture uses `create` and `recover` with the `write` and `read` control commands. Each raw row carries a 128-character hexadecimal value. The native path also runs Antfly's table routing, row application, and typed completion journal. Raw puts sustained a median 466 rows/s and native inserts sustained 332 rows/s. All timed rows and the raw warmup rows were verified on cold majorities. The measurements describe whole application paths with different command encoding and storage work. [Probe measurements](https://github.com/antflydb/antfly/blob/d27f72234f7c4fce1e6a865ce02961a3e2b32918/zig/bench/consensus/results/native-rows-raw-path-probe-macos-arm64.jsonl)

A separate filesystem probe overlapped a typed journal append with staging the temporary checkpoint. It published the checkpoint after the result sync and exercised failures on both sides of the publication. Across six matched 96-record runs it reduced this isolated stage by 13.4%, or 22.5 microseconds per slot. This was a checkpoint-stage experiment using the production result frames and sync primitives.

#### Routed Raft comparison

Four interleaved ReleaseSafe pairs per workload compared the queued QuePaxa build with fixed and routed admission on the same Raft executable. Both Raft modes use the same encoder, proposal lock scope, and durable-apply wait. The routed mode additionally selects the route and validates its structural admission fence against the test catalog. The 48 three-voter trials recovered the exact values of 20,736 documents after cold restart. [Per-trial results and executable digests](https://github.com/antflydb/antfly/blob/d27f72234f7c4fce1e6a865ce02961a3e2b32918/zig/bench/consensus/results/native-rows-routed-raft-macos-arm64.jsonl)

| Rows per batch | Clients | Fixed Raft inserts/s | Fixed Raft updates/s | Routed Raft inserts/s | Routed Raft updates/s | QuePaxa inserts/s | QuePaxa updates/s |
| ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: |
| 1 | 1 | 480.0 | 455.6 | 473.5 | 452.8 | 284.8 | 287.5 |
| 1 | 16 | 1,367.6 | 1,403.7 | 1,332.3 | 1,513.8 | 307.9 | 294.2 |
| 8 | 1 | 2,894.1 | 2,744.2 | 2,713.5 | 2,548.7 | 2,287.5 | 2,315.0 |
| 8 | 16 | 7,294.8 | 8,259.3 | 7,552.8 | 7,640.8 | 2,135.1 | 2,198.6 |

Each cell is the median of four trials. The absolute median matched throughput difference between the Raft modes was at most 6.7% for every workload. At one client and eight rows, QuePaxa trailed routed Raft by 15.0% for inserts and 11.1% for updates. At sixteen clients and one row, the corresponding matched gaps were 76.3% and 80.5%. The routed measurements include a fixed, in-process catalog.

#### Batch size at sixteen clients

Four interleaved trials per batch size used the same queued QuePaxa executable with sixteen clients and one shard. A client submitted each preformed batch as one request and waited for durable application. All 16 trials recovered the exact values of 5,760 documents on cold majorities. The p99 values describe the whole batch. [Per-trial results and executable digest](https://github.com/antflydb/antfly/blob/d27f72234f7c4fce1e6a865ce02961a3e2b32918/zig/bench/consensus/results/native-rows-batch-size-sweep-macos-arm64.jsonl)

| Rows per batch | Inserts/s | Updates/s | Insert p99 | Update p99 |
| ---: | ---: | ---: | ---: | ---: |
| 1 | 315.9 | 307.3 | 59.1 ms | 59.3 ms |
| 2 | 600.3 | 575.4 | 58.7 ms | 63.1 ms |
| 4 | 1,159.5 | 1,128.1 | 61.4 ms | 66.0 ms |
| 8 | 2,255.8 | 2,171.6 | 66.1 ms | 68.4 ms |

Relative to one-row requests, the median matched throughput multipliers were 1.90× for inserts and 1.87× for updates at two rows, 3.69× and 3.79× at four rows, and 7.14× and 7.18× at eight rows. These measurements use client-side batching. A server-side batching benchmark must submit independent requests and verify each acknowledgement and durable outcome.

#### Server-side local batching

The opt-in mount limit lets a queued proposer share one native command among waiting single-row writes with the same route and distinct keys. The experiment admits simple local tables and uses the earliest caller deadline. Each caller gets a success response after shared durable application. An ordinary transform-only batch can retry its calls individually after a durable `IntentConflict` if the physical owner established that its ordered mutation receipt was absent. The shard projection applies no row changes for those transforms. The certificate occupies checksummed padding in the existing result record. Older readers recover the rejection tag, and older records carry no certificate. A shared put or delete can already have reached the durable shard projection, so the cohort can still report an unknown outcome.

Four interleaved trials per load sent 96 independent inserts and 96 independent increment updates through the candidate with `ANTFLY_TEST_QUEPAXA_LOCAL_BATCH=4`, its prior QuePaxa build, and both Raft fixture modes. The thirty-two trials recovered all 3,072 documents on cold majorities. At sixteen clients the candidate used 49 or 50 proposer slots for 192 requests. The median matched gains were 3.69× on inserts and 3.85× on updates, with p99 down 69.2% and 68.0%. The one-client trials used one slot per request and changed throughput by +1.0% and −1.4%. [Per-trial results and executable digests](https://github.com/antflydb/antfly/blob/d27f72234f7c4fce1e6a865ce02961a3e2b32918/zig/bench/consensus/results/native-rows-local-batching-experiment-macos-arm64.jsonl)

| Sixteen-client path | Inserts/s | Updates/s | Insert p99 | Update p99 |
| --- | ---: | ---: | ---: | ---: |
| Prior QuePaxa | 336.9 | 322.1 | 52.0 ms | 56.4 ms |
| QuePaxa with local batching | 1,255.7 | 1,239.1 | 15.9 ms | 18.0 ms |
| Routed Raft | 1,379.2 | 1,458.0 | 22.0 ms | 26.7 ms |

The current process test checks ordered counter batching before and after
a cold majority restart. With sixteen clients it requires the 64 increments
to use fewer than 64 slots and enough slots to respect the configured
batch width. It checks the counter is exactly 64 on the live proposer and
again without that proposer. Run both application orders from `zig/` with
`ANTFLY_TEST_QUEPAXA_LOCAL_BATCH=16 zig build quepaxa-process-test -Dstrip=true`.
The slot counts below predate ordered counter batching.

The opt-in process test recovered 64 same-key updates and 64 independent inserts from a cold majority running the previous executable. The updates each used their own slot, and the inserts used 17 slots. The `quepaxa-local-batch-recovery-test` target also withholds both follower vote replies for a cohort, kills its proposer, and verifies every row of that cohort from the cold majority. Pass `-- --previous-binary /path/to/quepaxa-test-replica` to exercise cold recovery with an older executable.

The mixed-version rejection test holds four transaction intents during a wave of 64 independent increments. It verifies that the chosen batch reached the durable journal with a certificate, the four conflicting callers received `IntentConflict`, and the other 60 counters advanced exactly once. A separate insert wave verifies that the rejected shared put publishes no retry certificate and returns the shared unknown outcome. A surviving voter applies the commands with the current executable, then reopens its result journal with the older executable during cold recovery. The HTTP checkpoint suite also verifies that a certified rejection survives a crash between result publication and checkpoint publication.

Two interleaved ReleaseSafe comparisons measured the effect of recording the certificate on uncontended keys at a server-side limit of sixteen. The first comparison ran four matched trials per load with 96 calls per operation. The repeat ran eight matched trials with 192 calls per operation. Across 72 trials, cold majorities verified 11,520 documents. At thirty-two clients, the median matched insert throughput was 2.0% lower in the first run and 5.7% lower in the repeat. The corresponding update results were 7.3% lower and 0.3% higher. At sixteen clients, matched insert throughput was 10.4% and 9.8% higher, and updates were 7.0% and 0.9% higher. [Per-trial results and executable digests](https://github.com/antflydb/antfly/blob/d27f72234f7c4fce1e6a865ce02961a3e2b32918/zig/bench/consensus/results/native-rows-certified-transform-replay-macos-arm64.jsonl)

#### Server-side batch limit sweep

The experimental mount accepts up to sixteen rows per batch and defaults to one. The queue takes only writes that are already waiting, including at the largest limit. The mixed-version process suite with limit sixteen recovered 64 overlapping updates written to separate slots and 64 independent inserts written in eight slots. The crash test withheld both durable follower replies for a full sixteen-row batch and killed the proposer. An older cold majority recovered every row. The crash case can be reproduced with `quepaxa-local-batch-recovery-test -- --local-batch-limit 16 --minimum-cohort-size 16 --previous-binary /path/to/quepaxa-test-replica`.

Four interleaved ReleaseSafe trials per configuration exercised server-side limits of 1, 2, 4, 8, and 16 on the same QuePaxa binary alongside fixed and routed Raft. Each cluster ran on a shared macOS workstation with three voters on loopback. It processed 96 independent one-row inserts followed by 96 one-row increments and verified the final documents after cold restart without the proposer. Across the 112 trials, the cold majorities verified all 10,752 documents. Run `native_row_comparison.py` with `--local-batch-limits 1 2 4 8 16 --clients 1 4 16 32 --rows-per-batch 1 --raft-routed` and the QuePaxa and Raft fixture binaries. [Per-trial results and executable digests](https://github.com/antflydb/antfly/blob/d27f72234f7c4fce1e6a865ce02961a3e2b32918/zig/bench/consensus/results/native-rows-local-batch-limit-sweep-macos-arm64.jsonl)

| Clients | Write path | Inserts/s | Updates/s | Insert p99 | Update p99 | QuePaxa slots per 192 writes |
| ---: | --- | ---: | ---: | ---: | ---: | ---: |
| 16 | QuePaxa limit 4 | 1,175.8 | 1,116.8 | 16.59 ms | 21.25 ms | 49–50 |
| 16 | QuePaxa limit 8 | 2,192.3 | 2,228.3 | 10.71 ms | 10.40 ms | 26 |
| 16 | QuePaxa limit 16 | 2,268.7 | 2,001.5 | 10.13 ms | 12.38 ms | 21–23 |
| 16 | Routed Raft | 1,404.7 | 1,294.1 | 23.03 ms | 29.95 ms | |
| 32 | QuePaxa limit 4 | 1,056.5 | 1,155.4 | 33.85 ms | 32.58 ms | 49–50 |
| 32 | QuePaxa limit 8 | 1,898.8 | 1,999.4 | 20.25 ms | 20.72 ms | 26 |
| 32 | QuePaxa limit 16 | 3,756.2 | 3,764.2 | 11.56 ms | 9.84 ms | 14 |
| 32 | Routed Raft | 1,409.1 | 1,782.1 | 49.03 ms | 33.56 ms | |

The table shows medians of trial summaries. Compared with limit four, limit sixteen had median matched throughput gains of 2.06× for inserts and 2.05× for updates at sixteen clients, and 3.29× and 3.28× at thirty-two clients. At thirty-two clients it achieved 2.36× routed Raft insert throughput and 2.03× update throughput. At four clients the throughput gains were already realized at a limit of two to four. At one client every QuePaxa limit used 192 slots, and limit sixteen still delivered about two-thirds of routed Raft throughput.

#### Native-first row application

The opt-in fixture uses a distinct application identity for simple tables backed by physical storage. A native intent conflict carries a durable certificate for the exact command. The projection advances with that outcome while preserving the rows touched by the rejected command. Each member of a rejected batch can then obtain its own result. The original projection-first profile retains its existing handling of shared put and delete failures.

The default process suite kills the proposer after native application, after projection and after the shared checkpoint. At each cut, exact replay preserves both an accepted command with a non-idempotent increment and a rejected insert-and-delete command. It also tests grouped inserts and deletes around active intents, checks both stores on a cold majority, and verifies that a legacy binding refuses the native-first files. A run with `--previous-binary` checks the older executable’s refusal and its continued compatibility with projection-first groups. The `--native-first-only` option runs these cases on their own.

Four interleaved ReleaseSafe trials per configuration compared native-first QuePaxa with limit sixteen, the previous projection-first QuePaxa binary, and fixed and routed Raft. Three voters ran on loopback on a shared macOS workstation. The 48 trials recovered 6,144 documents on cold majorities. At thirty-two clients, native-first QuePaxa delivered 2.24× routed Raft insert throughput and 2.25× update throughput. Its median p99 was 17.66 ms for inserts and 13.77 ms for updates, compared with 57.24 ms and 52.93 ms for routed Raft. At one client, it delivered about two-thirds of routed Raft throughput.

Eight matched trials per load then compared both application orders on the same QuePaxa executable using `--compare-native-first`. The 32 trials recovered another 6,144 documents. At sixteen clients, native-first insert throughput was 2.2% lower and update throughput was 5.1% higher. At thirty-two clients, inserts were 1.4% higher and updates were 3.0% lower. [Per-trial results and executable digests](https://github.com/antflydb/antfly/blob/d27f72234f7c4fce1e6a865ce02961a3e2b32918/zig/bench/consensus/results/native-rows-native-first-macos-arm64.jsonl)

#### Native-first batch limit above sixteen

Four interleaved ReleaseSafe trials per configuration compared limits of 16, 24, and 32 on the same native-first QuePaxa executable with fixed and routed Raft. Three voters ran on a shared macOS workstation. At each client count, a trial submitted 512 independent single-row inserts and 512 single-row increments, then checked exact values on the cold majority without the acknowledging proposer. Across the 40 trials, cold majorities verified 20,480 documents. [Per-trial results and executable digests](https://github.com/antflydb/antfly/blob/d27f72234f7c4fce1e6a865ce02961a3e2b32918/zig/bench/consensus/results/native-rows-native-first-batch32-macos-arm64.jsonl)

| Clients | Write path | Inserts/s | Updates/s | Insert p99 | Update p99 |
| ---: | --- | ---: | ---: | ---: | ---: |
| 32 | QuePaxa limit 16 | 3,950 | 3,981 | 11.52 ms | 14.02 ms |
| 32 | QuePaxa limit 24 | 5,085 | 4,839 | 11.98 ms | 16.00 ms |
| 32 | QuePaxa limit 32 | 5,645 | 5,390 | 10.98 ms | 15.32 ms |
| 32 | Routed Raft | 1,475 | 1,509 | 50.79 ms | 58.32 ms |
| 64 | QuePaxa limit 16 | 4,320 | 4,022 | 17.54 ms | 26.18 ms |
| 64 | QuePaxa limit 24 | 5,944 | 5,668 | 14.80 ms | 18.91 ms |
| 64 | QuePaxa limit 32 | 7,320 | 7,321 | 13.07 ms | 12.12 ms |
| 64 | Routed Raft | 1,495 | 1,638 | 115.49 ms | 95.81 ms |

At 64 clients, the median matched throughput ratios for limit 32 versus limit 16 were 1.84× for inserts and 1.85× for updates. The proposer used 17 WAL slots per 512 writes in each phase, down from 33 slots. At 32 clients, the corresponding matched gains were 1.40× and 1.33×. Reproduce the sweep with `shard-consensus-native-row-bench -- --native-first --raft-routed --local-batch-limits 16 24 32 --clients 32 64 --rows-per-batch 1 --batches 512 --pairs 4`.

The ReleaseSafe crash test withheld the replies from both voters after they recorded the same full 32-row cohort, then killed the proposer. A cold majority running the prior 16-row-cap executable recovered all 32 values in both stores. Reproduce this with `quepaxa-local-batch-recovery-test -- --native-first --local-batch-limit 32 --minimum-cohort-size 32 --previous-binary /path/to/previous/quepaxa-test-replica`.
