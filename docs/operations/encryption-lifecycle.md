# Run an encryption lifecycle operation

Use [encryption_operation.py](../../scripts/encryption_operation.py) from the
repository root with the matching Antfly executable and embedded SDK. Check
the installed controller before choosing a plan.

```sh
python3 scripts/encryption_operation.py capabilities
```

Check the plan against the [approved plan schema](encryption-operation-plan-v1.schema.json).
It covers the operation envelope, supported routes, limits and local cohort
structure. Preview the exact plan with the installed controller to validate
the chosen adapter's fields. Live checks run again during execution.

Select an advertised `backend`, `operation` and scope. If `spec_scope` is
`null`, omit `spec.scope`. Otherwise set it to exactly the advertised value.
The scope chooses which artifact the operation owns. Keep the backend
unchanged throughout recovery. `cohort` allows a group of local plans. `cold_rejoin` requires
operator-controlled restart. The operator owns the maintenance fence,
mounts and retention. A submitted job can continue after the CLI exits.

## Prepare the controller

- Use absolute paths. Keep the plan and worker-owned `0700` state directory
  on durable protected storage outside all stores and staging areas.
- Supply exactly 32 random bytes in an owner-only, single-link regular file
  for `--controller-secret-file`. Separate database, observer and controller
  secrets. Keep credentials and key material out of plans.
- Give each plan a fresh nonzero 32-character lowercase hex `operation_id`.
  Preserve `$STATE/<operation_id>.json`, its name, parent directory and
  controller secret. The authenticated checkpoint binds the directory device
  and inode. Record the latest digest and revision independently. If a
  previously started plan returns to revision zero, stop and investigate.

Plans are limited to 1 MiB and checkpoints to 256 KiB. Set `max_rows` to
1–256, `max_bytes` to 1 through 2⁶³−1 and `memory_bytes` to 4 MiB through
1 PiB. Supply integer byte counts. Keep `concurrency` at 1 except for the
optional multi-store verification described below. Adapters use these budgets
for batches, probes, files and working buffers. Budget native process memory
and temporary disk separately.

Run `plan` before starting a new operation. The controller rejects limits
that cannot cover declared inputs before it creates a checkpoint. For example,
replicated restores must fit the archive and shard count, and managed replica
rotation must fit all voters and a 16 KiB observation. A restore cohort must
accommodate every member's archive and at least one probe per member.
Increase an insufficient limit before submitting a new plan. Each turn still
checks actual sizes, expansion, probe counts and live admission.

For a worker invoked through the controller's
[bounded native report reader](../../scripts/recovery/native.py), reserve
one thirty-second of `memory_bytes` for the encoded result, up to 16 MiB.
The reader stops an oversized report before decoding JSON. The remaining
space covers decoded objects and other controller work. This limit applies
to a single report. During stopped-voter rewrap, a rejection check shares
one allowance between standard output and standard error. It must return
the expected diagnostic and no standard output. The controller discards
the writer's output and authenticates the replacement by reopening it.
These bounds do not set an operating system limit on the worker.
A worker may have reached its durable write before its report failed.
Inspect the checkpoint and retry with the same operation ID.

## Rotate an offline managed table

Stop other access to the directory. Replace the sample identities, paths
and key references with values from the approved inventory. Obtain
`expected_file_id` from the active table's `key_dependencies`. Provision
the successor keys before starting and keep the old keys available.

```json
{
  "version": 1,
  "operation_id": "26c4c2f01dab42999c6e26cf22924e8b",
  "backend": "local",
  "operation": "rotate",
  "limits": {"max_rows": 64, "max_bytes": 1073741824, "memory_bytes": 67108864, "concurrency": 1},
  "spec": {
    "directory": "/srv/antfly/reports",
    "directory_owner": "reports",
    "directory_keyring": "/run/keys/directory.json",
    "options": "/etc/antfly/managed.json",
    "operator_secret": "/run/keys/database-operator",
    "plan": {
      "operation": "rotate",
      "table": "invoices",
      "operation_id": "26c4c2f01dab42999c6e26cf22924e8b",
      "expected_file_id": "4ab83c9c254c4b979ea9774fe0d323fb",
      "file_key_id": "file-v2",
      "field_key_id": "fields-v2",
      "max_rows": 64
    }
  }
}
```

The two rotation IDs must match. The inner `max_rows` is at most 128 and
cannot exceed the outer limit. Other [managed table plans](../../scripts/recovery/lifecycle.py)
also include `operation` and `table` in `spec.plan`.

| Operation | Additional fields in `spec.plan` |
|---|---|
| `migrate` | `schema`, `source` and `source_sha256` for a closed plaintext source and unused target |
| `rewrap` | `expected_file_id`, `version`, `scope` (`file` or `field`), `key_id`, `file_envelope_sha256` and `field_envelope_sha256` |
| `recover` or `retire` | Active `expected_file_id` plus predecessor `version` and `envelope_sha256`. Use `null` for the original unsuffixed version. |

During managed migration and field rotation, each bounded native copy gets
the remaining command time and up to one quarter of the member's memory
limit, capped at 2 MiB, for pending keys and ciphertext. A single record
must fit in this batch. The storage owner checks expiry while hashing,
scanning, copying and verifying. The active file stays in place until
publication. An in-flight sync or a publication that has already started
may finish after the deadline. Use `status` before retrying.

After the final migration page the controller uses the sealed reservation
to verify and publish. The operator can unmount the original plaintext
source after this page has been verified. A vanished stage, changed
generation or failed digest comparison stops the operation. Publication
never starts another import.

For file rewrap, reserve enough `max_bytes` for the source and a second
image. During `execute` the owner fences writes, stages an encrypted copy
and records the successor version and envelope digest. Reads still use the
source. The `verify` turn cold-opens the recorded successor. Inspect
`evidence.verify.successor` before publication. The controller supplies
that exact receipt again at cutover. If verification fails, keep the source
fenced and the staged file intact. Resume the same operation or cancel it
before publication. Reconcile any retained cancelled copy before retiring
its keys. A field rewrap checks the proposed envelope and commits one
record during publication.

When verifying or removing a predecessor, include the active file and
predecessor in the byte budget. Verification checks the committed image
with the historical keys. Removal repeats verification before unlinking.
An inventory of working key envelopes alone cannot authorize removal.

[Local restore](../../scripts/recovery/operation_restore.py) uses a separate
`spec` with `archive`, `archive_size`, `archive_sha256`, `archive_keyring`,
`destination`, `antfly`, `options`, `operator_secret`, `directory_keyring`,
`directory_owner`, `checks` and `checks_sha256`. Use an authenticated managed
`.afe`, an unused offline destination in a private parent and version 2 checks
with public and decryption grants.

For a [local cohort](../../scripts/recovery/operation_fleet.py), `spec` contains
only `members`, an ordered list of 1–32 complete local plans. Use distinct
IDs, disjoint directories, limits within the parent's budget and a common
operation, table and rewrap scope where applicable. Fence the cohort and
resume only the parent.

- Execution and cancellation rotate through unfinished members. A turn
  writes at most one member. A lost reply retries that same member.
  Publication and reclamation follow the approved order, one member at a time.
- To verify independent stores in parallel, set the parent `concurrency` no
  higher than 8 or the number of members, whichever is smaller. Set every
  child's value to 1. Only the initial cold verification runs concurrently.
  The plan preview reports `parallel_verifiers` and `verification_groups`
  when parallelism is requested. Groups follow plan order. Two 64 MiB
  members can verify together with a 128 MiB parent. A smaller budget
  puts the two in separate groups. A failed group stops admission,
  drains in-flight checks and leaves the entire verification due on retry.
- All work in a call shares one deadline. A writer reuses the row and
  memory budgets. Cold verification checks the whole cohort. For restores,
  set the parent `max_rows` to cover the sum of all probes. Two members
  with two probes each require at least four.
- Set the parent `max_bytes` to cover all cold inputs together. Count each
  restore member's largest archive, declared expansion or restored tree.
  For managed files include every generation the operation must open,
  including historical predecessors. The controller checks measured growth
  before acknowledging a native batch. Reserve separate disk headroom for
  the batch itself. For managed cohorts, `progress.bytes` sums the latest
  committed reservation for each member seen so far. It includes retained
  predecessors and any allowance for a staged file rewrap. It excludes
  members awaiting their first measurement and can fall after reclamation.

## Rewrap or rotate a portable archive

Use the [portable archive procedure](encryption-archive.md) with
`backend=local` and `spec.scope=portable_archive`. Rewrap keeps the stream
and data key. Rotation writes a new encrypted stream. Restore the successor
in a separate drill and include both generations in the dependency inventory.

## Advance and inspect

```sh
umask 077
PLAN=/etc/antfly/approved-operation.json
STATE=/var/lib/antfly-maintenance/state
CONTROL=/run/keys/lifecycle-controller
antfly_operation() {
  python3 scripts/encryption_operation.py "$@" --plan "$PLAN" \
    --state-dir "$STATE" --controller-secret-file "$CONTROL"
}
antfly_operation plan
antfly_operation status
```

To avoid writing another copy of an approved plan, supply `--plan -` and
stream one JSON document from a private pipe. Close the pipe to finish input.
The 1 MiB limit and command deadline include this read. Supply the same plan
on every invocation. The controller binds the canonical JSON digest to the
checkpoint, so switching between file and pipe preserves operation identity.
Keep secrets in their separate files. Plans contain paths and fingerprints.

Validate controller output against the
[lifecycle report schema](encryption-operation-report-v1.schema.json).
The schema accepts exactly one of three response types. A durable operation
report carries `plan.version`. Both the capability list and a compact
invocation error carry a top-level `version`. If the CLI returns only an
invocation error, fetch `status` again before deciding whether to retry.
The controller authenticates the checkpoint and admits each turn. Schema
validation alone cannot prove that recovery succeeded.

Review `plan.plan_sha256` and the scope, dependencies, estimates and
prerequisites under `plan`. A preview creates no checkpoint. Copy the reviewed
`checkpoint_sha256` into `CHECKPOINT` before each change. Refresh it from
the new report after each accepted turn. Keep the approved plan unchanged.

```sh
antfly_operation advance --if-match "$CHECKPOINT" --timeout-seconds 120 --max-turns 1
```

`plan → validate → prepare → execute → verify → publish → retire → complete`

`phase` describes the next step. The default is one turn with a 60-second
deadline. Only `advance` accepts multiple turns, up to 1024 under one deadline.
Batches stop for cold rejoin or approval. Check the exit status and JSON
`error` before proceeding.

The CLI handles SIGINT and SIGTERM at the next safe boundary. A process
waiting for a streamed plan checks at least every 250 ms while polling.
The controller can stop a read-only child during archive preflight,
replica restore verification or stopped-voter inspection. It rechecks
the same deadline between managed inventory calls, after syncing the
temporary checkpoint and between batches of retained-copy checks.

The archive rewrap, rekey and local restore staging commands also receive
the time remaining after scratch setup and admission. Their native
`--deadline-ms` allows a stop between batches. The controller reserves
up to 250 ms for startup and cleanup and keeps the original hard deadline
even if the native process stalls. A job submitted to the cluster can
outlive a controller turn.

An adapter already writing a batch keeps its lease until the command
finishes or reaches its hard deadline. Stopping a verification read does
not undo an earlier write. If you receive `interrupted`, reach the
deadline or lose the response, read `status` with the same plan. Retry
a claimed turn under its original operation ID and use the returned
checkpoint for `--if-match`. The adapter reacquires admission and reconciles
any saved dispatch before advancing. A signal alone sets no persistent
pause or cancellation flag. Use `pause` to hold a job across invocations
or `cancel` for cleanup before publication begins.

Invalid arguments and setup failures return a versioned JSON error
without the supplied values. Such an error has no new completion receipt.

If a volume, provider or keyring becomes unavailable, the CLI can read
`status`, `pause` or `resume` an existing unfinished checkpoint using the
approved plan and controller secret. A pause takes effect between durable
turns. Resume clears that flag. Neither control starts a worker. Every
subsequent change to the underlying data requires fresh adapter admission.
Once cancellation finishes, `status`, `cancel` and `advance` can return the
same authenticated `cancelled` receipt after storage is detached. Keep the
approved plan, controller secret and checkpoint. A retry of unfinished cleanup
still needs its original storage. Completed recovery and retirement operations
still require their applicable evidence checks.
The 256 KiB checkpoint budget reserves space for retry, pause and dispatch
metadata so these controls remain available as evidence accumulates.

A claim records the start of an attempt. For local publication, predecessor
removal, replicated rotation and native restore job submission, the controller
saves the intended write after checking the live inputs and before invoking
the writer. It binds this intent to the plan, phase, evidence and member. An admission failure can
therefore leave a claim without authorizing the controller to accept an
existing destination or a missing predecessor. A lost reply after dispatch
requires the same verified inputs and reconciliation of the recorded write.
The private intent stays in the authenticated checkpoint until the turn
commits. If a restore reply is lost, the first recovery poll starts at the
newest job. A paginated search records the pending dispatch with its cursor
so a retry or pause cannot discard the authority to reconcile that job.
A matching observer result before dispatch cannot authorize adoption.

For operations with a live admission guard, the controller holds
it until the receipt is committed. It checks the guard again after syncing
the staged receipt and before replacing the claim. If leadership changes
during that interval, fetch the latest checkpoint and have the new owner
reconcile the same attempt. Use the new checkpoint digest even if the
public phase is unchanged.

Read `wait_for` to coordinate with the operator. The controller derives
this field from the last durable receipt, including after a lost reply.
The advertised `gates` list contains all possible non-null values.

| `wait_for` | Requirement before another advance |
|---|---|
| `null` | No external step is pending. Check `finished`, `claimed`, `phase` and `error` before proceeding. |
| `resume` | Explicitly resume the paused plan. This can reveal an earlier pending requirement. |
| `retirement_approval` | Review the recovery and publication receipts. Supply the matching approval. |
| `stopped_recovery` | After verifying quorum, stop the selected live follower for the successor-only offline recovery check. |
| `cold_rejoin` | Restart the approved member or cohort under the enrolled configuration and prove recovery to the observer. |

The observer checks membership, leadership and recovery again on each live
turn. A report alone grants no permission to stop a node. Detached recovery
has no rejoin step.

| Observation | Operator action |
|---|---|
| Need to pause | Use `pause --if-match "$CHECKPOINT"` between turns. When `paused=true`, use `resume` with the latest digest, then advance. Native jobs may still finish. |
| Need to cancel | While `publication_started=false`, repeat `cancel --if-match "$CHECKPOINT"` with the latest digest until `cancelled`. Inspect `evidence.cancel` for retained staging or changed envelopes. Keep both keyrings and verify any required rejoin. |
| `publication_started=true` | Cancellation is closed from the first publication intent. Reconcile the original job or file under the same operation. |
| Timeout, busy controller, lost reply or stale digest | Read `status` without `--if-match`. Compare the plan, revision and checkpoint to the last receipt. A `claimed` turn may already have written data. Retry the same operation with the fresh digest. Never resubmit manually. |
| `observation_unavailable` | Hold the current checkpoint. Restore the live observer, read status and retry the same turn. No earlier observation can authorize a retry. |
| `rejected`, changed inputs or missing checkpoint | Hold the fence. Investigate identity, permissions, quorum and evidence freshness. Reconcile existing writes before approving replacement work. |
| `finished=true` | Check `phase`. Only `complete` indicates success. Archive the report and retain the authenticated checkpoint. |

A cancelled local migration can retain a verified copy. To adopt it, supply
the exact `evidence.cancel.retained_stage` as `spec.retained_stage` in a
new migration plan. Keep the original receipt and source digest.

## Operate replicated stores

Run the matching Python observer during live turns. In `spec`, set
`observer_dir` to a separate private directory, `observer_secret` to a private
32-byte file and `observer_sha256` to its SHA-256 digest. A challenge expires
at the earlier of the turn deadline and ten seconds from issue. A shorter
caller deadline still applies. The mailbox and in-process observers use the
same byte budget for the complete encoded reply, including the authentication
tag. The cap is 16 KiB for managed rotation, 64 KiB for standby rewrap,
256 KiB for portable restore or migration and the smaller of 16 MiB or
one thirty-second of `memory_bytes` for stopped-voter rewrap.

If a fresh authenticated sample is unavailable, check the observer, response
size, challenge age, quorum and the selected member before retrying. An observation failure leaves publication
blocked. A conflicting identity requires reconciliation before proceeding. For
restore and rotation keep the same submitter, using `ANTFLY_TOKEN` or
`ANTFLY_USERNAME` and `ANTFLY_PASSWORD`.

Both portable adapters also require `archive`, `archive_size`, `archive_sha256`,
`archive_keyring`, `antfly`, `repository`, `table`, `backup_id`, `connection`,
`shards` and the enrolled `destination`. Hot standby requires one shard.

After a lost submission reply, resume the same operation. The controller
looks for the original idempotency key starting at the newest job page,
including after a change of catalog owner. A failed page read retries the
same page. Each turn reads at most one page. Once the controller identifies
the job, it fetches that exact job and verifies recovery before publication.

- **Portable migration or restore.** Follow the [shared example](../../zig/e2e/antfly/replica_operation.py).
  Use `replica_destination` and `serve_replica_observer` for Raft or QuePaxa.
  Supply `quepaxa_samples` for QuePaxa. Stage an encrypted portable `.afe`
  into an empty private repository on protected storage. Keep the original
  files and publication lock. Look up `progress.job_id` on the server. Require
  its manifest digest to match `evidence.verify.table_manifest_sha256`.
  After six days from verification the controller blocks another submission.
  Reconcile the original job history even if the idempotency record expires.
  Cold-restart the enrolled replicas and advance to confirm recovery.
- **Hot-standby migration or restore.** Use [standby_restore_destination and
  serve_standby_restore_observer](../../scripts/recovery/operation_standby_restore.py)
  on a sole setup process before the first seed. Cold-open the exact published
  table and shard as the unfenced primary. Confirm point and index reads before
  seeding. `recover` separately verifies a [retained seed](../../scripts/recovery/operation_standby.py)
  against promotion evidence.
- **Rewrap.** Use `capture_voters` before stopping one [voter](../../scripts/recovery/operation_voter.py)
  or `capture_roles` before stopping one [standby role](../../scripts/recovery/operation_standby_rewrap.py).
  Run `serve_voter_observer` or `serve_standby_observer` against the survivors.
  At `evidence.publish.requires_cold_rejoin`, restart only that member with its
  successor keyring. Wait for quorum or fresh replay acknowledgements, then
  advance to prove rejoin before stopping another member.
- **[Managed replica rotation](../../scripts/recovery/operation_rotation.py).**
  On Raft or QuePaxa, use `rotation_target` for one live follower of a
  dedicated managed Raft cohort. Set `spec.target` and the three observer
  fields. Use `serve_rotation_observer` and the enrolled loopback admin
  endpoint. Set `max_rows` at least as high as the voter count (3–64).
  After selection, `retire` requires two steps. Read `status` if a reply is lost.
  1. If `progress.stopped_verified` is absent, stop the selected follower
     or keep it stopped. Supply `inventory` and successor-only `recovery_config`
     to the observer and advance once.
  2. Once `progress.stopped_verified=true`, restart that follower with the
     verified configuration. Resume live observation without the stopped inputs.
     Advance and check `cold_recovery` and `successor_only` in `evidence.retire`.

## Rewrap a detached voter copy

Keep the copy fenced and offline. Mount its original donor separately for
the entire operation. Use the original `raft` or `quepaxa` backend, operation
`rewrap` and `spec.scope=detached_voter`. Supply absolute paths for the copy
`root`, `donor`, `antfly`, `current` and `successor` keyrings, stopped-voter
`plan` and independent `inventory`. Pin those last two files with
`plan_sha256` and `inventory_sha256`. Capture `spec.frozen` before mutation
with [capture_copy](../../scripts/recovery/operation_detached.py) using both
root paths, the decoded stopped plan and the approved limits. The
[example](../../zig/e2e/antfly/detached_operation.py) shows how to resume
after a lost receipt.

A detached copy remains offline after verification. This receipt provides
no evidence of live quorum, voter rejoin or permission to retire the donor.

### Verify a cold copy independently

Use a fresh ID with the same backend, operation `recover` and
`spec.scope=detached_voter`. Generate and review the spec with
[recovery_spec](../../scripts/recovery/operation_voter_recovery.py).
Pass `root`, `donor`, `antfly`, the single active `keyring`, `stopped_plan`,
the retained `inventory` and `limits`. For a rewrapped copy, also pass the
path to its final stopped-rotation receipt as `completion`. Use the
successor keyring alone in that case. Keep the stopped plan and its
enrolled inventory available in both cases.

The controller checks the primary stores in bounded batches and reruns
the native inventory check before publishing the receipt. Compare
`evidence.verify.stores_sha256`, `key_reference`, `verified_copies` and
`verified_inventory_sha256` with the audited cohort. The scope is
`authenticated_primary_inventory`. A cold consensus replay, a serving read
and fleet retirement each require separate evidence.

## Reconcile retained resources

Use `backend=local` and `operation=reconcile` to check a pinned version 3
inventory without modifying stores. Supply the absolute `spec.plan`, its
`plan_sha256`, and sorted, unique `scopes`, `keys` and `archive_ciphers`
arrays. Pin independent control reports and include at least one scope and
one key or cipher. Keep live recovery claims in the separate retirement plan.

Read `evidence.verify.dependency_manifest_sha256`, `dependencies` and
`blocked_scopes`. The first 64 affected zero-based positions in the approved
scope list appear in `blocked_scope_indices`. Reconcile every remaining
dependency using the full report. Unresolved evidence fails the operation.
Even a completed inventory with zero dependencies has
`evidence.retire.status=inventory_only` and `deletion_authorized=false`.
Use a new audit after `valid_until` or if the evidence changes.

## Verify before retirement

**Local `retire` can unlink a predecessor.** Use `recover` first to verify
it while retaining the file. Confirm the active successor and reconcile
retained readers, snapshots, detached volumes, backup versions and
[standby archives](standby-key-retirement.md) before authorizing removal.

Replicated `retire` audits a frozen inventory. This Raft example references
an independently approved [evidence plan](../../scripts/verify_key_retirement_evidence.py).
Replace the sample digest with the SHA-256 of that exact file. List each
scope, cluster and retiring key or cipher once in sorted order.

```json
{
  "version": 1,
  "operation_id": "86bad731077749d384d0c45f96136868",
  "backend": "raft",
  "operation": "retire",
  "limits": {"max_rows": 32, "max_bytes": 1073741824, "memory_bytes": 134217728, "concurrency": 1},
  "spec": {
    "plan": "/srv/audit/approved-retirement.json",
    "plan_sha256": "aa361352f6b9bca523c2bd382418a04ccd88a20b3f6320fb6f302b8ad343809c",
    "scopes": ["reports"],
    "clusters": ["east"],
    "keys": ["file-v1"],
    "archive_ciphers": []
  }
}
```

Require complete rolling recovery evidence for each Raft or QuePaxa cluster.
Hot standby uses an absolute `antfly` path and `standby_bindings` in place
of `clusters`. Build this map from the independently approved recovery
records for each retained generation. Each map key identifies one verifier
entry in the pinned `standby_recovery` inventory. For example, a capture
and an installation of the same metadata seed can share a verifier pair.
The example uses illustrative digests.

```json
{
  "antfly": "/srv/recovery/antfly",
  "standby_bindings": {
    "east-verifiers": {
      "generation": "east-42",
      "topology_sha256": "13ac48768baf26fa32e31e7131ac48768baf26fa32e31e7131ac48768baf26fa",
      "checkpoint_sha256": "a05cbe00986ef9caa05cbe00986ef9caa05cbe00986ef9caa05cbe00986ef9ca",
      "archive_sha256": "9dce07b3f633e66c9dce07b3f633e66c9dce07b3f633e66c9dce07b3f633e66c",
      "seeds": [
        {
          "scope_id": "standbys",
          "ref": "capture-42",
          "format": "metadata_seed",
          "sha256": "62bf49a5d86e541d62bf49a5d86e541d62bf49a5d86e541d62bf49a5d86e541d"
        },
        {
          "scope_id": "standbys",
          "ref": "installed-42",
          "format": "metadata_seed",
          "sha256": "62bf49a5d86e541d62bf49a5d86e541d62bf49a5d86e541d62bf49a5d86e541d"
        }
      ]
    }
  }
}
```

For each copy, match `scope_id` and `ref` against the local inventory.
Use the SHA-256 of the encrypted file for `seeds[].sha256` and the original
`TOPOLOGY.json` digest for `topology_sha256`. Both capture and activation
roots must appear when both copies exist. Include credential copies as
`auth_seed` entries. The credential verifier checks the generation and
encrypted file without publishing a digest of the plaintext credentials.

For `metadata_seed`, the native verifier also computes `checkpoint_sha256`
over the policy header and ordered logical rows. This must match the
checkpoint bound by the public verifier archive. Keep the archive digest
in `archive_sha256`. A verifier pair for a different logical checkpoint
cannot clear this generation, even if both files pass independent checks.
The controller rejects missing or extra copies, checks the same mapping
again at approval and on completed status, and records
`standby_bindings_sha256` in the verification evidence. Regenerate plans
that only listed `standby_refs` before running a new audit.

For every `retire` operation, compare `evidence.verify` and `evidence.publish`
to the approved scope and recovery results at `phase=retire`. After operator
approval, use `required_approval` as `APPROVAL` and `checkpoint_sha256` as
`CHECKPOINT`. A lost reply requires a fresh status check before another turn.

```sh
antfly_operation advance --if-match "$CHECKPOINT" --retirement-approval "$APPROVAL"
```

For a replicated audit, confirm `evidence.retire.status` is `verified_clear`
and the current time precedes `evidence.retire.valid_until`. Expired or
changed evidence can invalidate a completed status check. Use fresh evidence
and a new audit ID. The audit leaves `keys_destroyed=false` and
`deletion_authorized=false`.
Reconcile current provider inventory and recovery access separately before
any key-management decision.
