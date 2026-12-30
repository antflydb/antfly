# Replacing a managed Raft checkpoint voter

This procedure coordinates one replacement of a sealed, encrypted Raft
checkpoint. The metadata owner records the reservation and the individual
voters install and approve their own files. The CLI keeps a durable record of
the operator's progress. Use the data owner's endpoint for local file and
membership actions and the metadata endpoint for the operator journal.
This is a manually driven protocol for a single group. A deployment
controller must coordinate the calls for an unattended rollout.

## Before starting

1. [Enroll each physical root](store-root-enrollment.md). Retain the old
   roster, its verifier keys and its published activation. The successor
   requires the new root, the serving incarnations and the ML-DSA-87
   verifier for each voter.
2. Quiesce writes and concurrent rotations for the group. Wait for all
   current replicas to apply the same committed position. Choose a
   surviving follower as donor and obtain the replacement plan below. Use its
   [current roster and cut](../../zig/pkg/antfly/src/metadata/managed_checkpoint_successor.zig)
   as the `current` field of the enrollment input. Keep the encrypted source
   manifest separately for the start step. A store-root enrollment alone
   cannot authorize a membership change.
3. Choose an operator journal directory on protected persistent storage, a
   stable owner ID and an independent journal keyring. Keep the keyring out
   of the journal and its backups. Give only one controller the write lease.
   Reserve a second durable location for the binding and generation.

## Pin an encrypted source and a replacement plan

Use a cluster administrator credential in `ANTFLY_API_KEY`. Address the
chosen data server directly through a verified hybrid HTTPS origin. Each
call sends one JSON object to
`/db/v1/raft/checkpoint-policy/replacement/owner`. The client disables
redirects and retries. Requests and replies are each limited to 4 MiB.
Preserve 64-bit integers exactly when moving JSON between steps.

```sh
antfly storage managed-checkpoint owner --input "$ACTION" --url "$DATA_ORIGIN"
```

For example, a follower on store 4 can seal data group 37 with
`{"seal":{"data_group":37,"store_id":4}}`. The reply's `sealed` object
contains `seal` and the encrypted `manifest`. Save both. The same pinned
cut reopens its original receipt if a response is lost. A new applied cut
requires a new observation. Keep every earlier copy in the key inventory.

On the same donor, send a `plan` object with `sealed` set to the returned
`seal`, plus `outgoing_node` and `incoming_store`. The owner looks up the
enrolled roots and requests attestations from the catalog's endpoints.
The incoming voter must fit the vacated slot while preserving survivor
order. The donor must survive. Use the returned `current` object for
enrollment. Its joint and exit positions are still unknown. Only the
committed membership WAL can supply those positions.

A newly created table may have `previous.scope.transition_generation`
equal to zero. Verify that each original placement matches this signed
generation. The plan's `membership.generation` must be greater than the
placement generation and every previously published membership for this
group. Preserve both values when resuming the operation.

## Drive one step

The following commands use shell variables for paths and the stable owner.
The input files contain one JSON object each. The first input has only a
`current` field.

```sh
antfly storage managed-checkpoint enroll \
  --journal "$JOURNAL" --keyring "$JOURNAL_KEYRING" --owner "$OWNER" \
  --input "$ENROLLMENT"
```

Record the returned `binding`, `generation` and `journal` receipt. Persist the
highest observed generation for this binding outside the journal after
every step, including recovery from an uncertain reply. Compare the
binding on every invocation. Never lower the saved generation to match
a restored copy.

Supply the current approved roster and the last observed generation in
subsequent input. Remote steps also require an admin credential in
`ANTFLY_API_KEY` and an HTTPS origin in `--url`. The client requires hybrid
TLS. Use `ANTFLY_TLS_CA_FILE` for a private CA bundle. The origin contains a
host and optional port. The CLI supplies the path
`/db/v1/raft/checkpoint-policy/replacement`.

```sh
antfly storage managed-checkpoint start \
  --journal "$JOURNAL" --keyring "$JOURNAL_KEYRING" --owner "$OWNER" \
  --input "$START_INPUT" --url "$ORIGIN"
```

Use the returned `next.phase` and `next.slot` to select the next action.

| Phase | Action | Required observation |
|---|---|---|
| `start` | `start` | Include the sealed encrypted bytes as `source_manifest`. Wait for the metadata reservation. |
| `install` | `confirm_slot` | The data owners must admit and catch up the learner, apply joint and final membership, then install their own successor files. Confirm one committed installation per slot. |
| `collect` | `collect` | Refresh the input from the actual membership cut and installed recipients. Include `ballot` with the leader's `decision` and `converted_manifest`. |
| `approve` | `confirm_slot` | Confirm each voter's independently submitted approval for this decision. Include the new voter. |
| `publish` | `publish` | Require the confirmed decision to match the current operation, roster and leadership. Save the archive receipt. |
| `verify` | `verify` | Read the committed archive again and match it to the saved receipt. |

Only the individual data owners can issue their installations and
signatures. Keep the original roster and selector available until each
successor has opened the published generation and passed a recovery read.

## Drive the data owners

After `start` commits, supply the journal's `binding.ref` and a single
action in each `step`. The following Python expression builds a status
request without converting node or group identifiers to floating point.

```python
request = {"step": {"ref": binding["ref"], "action": {"status": {}}}}
```

1. Inspect `status` on the union of the two rosters. Use `open` on the
   original voters, starting with survivors. The private hosts must agree
   on a surviving leader and the durable applied position. They do not
   serve reads or writes during replacement.
2. Wait for the leader's `status.replicated_phase` to report `learner`.
   It checks the leader's replication progress under the owner lock.
   A local applied index can advance before the leader receives the
   corresponding acknowledgment. Call `advance` on that leader and wait
   for the proposal to apply. Copy the source to the incoming voter.
   Check the current leader and term again after the transfer.
   Give the incoming voter's public `status.recipient` to the leader's
   `capture`. Give the resulting `cut` to `listen` on the learner. Then
   pass both `recipient` and `cut` to the leader's `send` action. The
   authenticated Raft link carries the prefix directly. Use
   `import_learner` to verify and open the private generation.
3. Wait for `status.replicated_phase` to report `joint` and later `exit`
   on the current leader. A missing phase grants no permission to propose.
   At each phase, call `advance` once per successor acknowledgment, then
   once to propose the configuration change. If replication falls behind
   before proposal admission, the owner can return `advance.waiting`.
   This confirms that the call submitted no proposal. Recheck the phase,
   leader, term and applied position against that reply before repeating
   the proposal step. A missing reply provides no such confirmation.
   Wait for the committed position after each proposal. Confirm `exited` and
   agreement among the new voters before converting files.
4. Use `convert` on the donor. Relay the resulting `sealed` pair to the
   other successors. Give every successor's `install` the same converted
   `seal`. A `staged` reply means the voter has verified its file locally
   and has yet to submit it. Wait for the store report and repeat the same
   install. A `progress` reply identifies the catalog result.
5. Call `ballot` on the current leader. Use the returned `current` for
   journal `refresh`, then confirm the installed slots. Wait for metadata
   to show the stable successor roster, the ballot's leader and term, and
   every successor applied through the converted index. Use the returned
   `ballot` for `collect`. Each successor now calls `approve` without a
   supplied signature or decision. Confirm approvals in the journal,
   publish and verify the archive.
6. Call `finish` on every participant, including the outgoing voter. Pass
   the verified `decision`, an `archive` object containing its published
   `revision` and `checksum`, and a `roster` object. Use `current.previous`
   for every original voter and `current.successor` for the incoming voter.
   Keep the saved archive receipt unchanged. The owner checks the roster
   commitment and the local root's classical and ML-DSA-87 enrollment,
   drains the private host
   and removes the transfer files. Each predecessor voter also removes its
   authenticated source seals through the published source cut. The ordinary
   mount verifies the selected generation independently. Check the new
   roster, grants and recovery reads before resuming writes.

### Relay a checkpoint

Call `start_source` on the destination with an empty object, or
`start_converted` with the complete converted `sealed` object. For each
non-null `next` in the response, send the donor a `fetch` object containing
that `request` and the `phase` (`source` or `converted`). Pass its `chunk`
unchanged to the receiver's `receive` action. Each chunk carries at most
1 MiB of ciphertext encoded in unpadded base64. Preserve the recipient
and proof fields. The receiver checks both signatures before writing
the frame. They bind the encrypted bytes to the two enrolled roots,
reporters, operation, seal, phase, component and offset. Only a verified pair of
files returns a null `next`. Repeat the start action to recover the durable
offset after interruption. Use `discard` with the corresponding phase and
seal only to abandon a partial transfer. Never substitute a filesystem
path, keyring or peer URI for a transfer request.

The [four-owner fixture](../../zig/e2e/antfly/test_managed_checkpoint_replacement.py)
shows the request order and response checks.

## Resume after interruption

Use `preview` locally with the independently saved `binding` and
`generation`. A higher local generation can result from a lost reply.
Inspect the authenticated cursor and save its generation before continuing.

- If `next.pending_command` is present, use remote `retry` with the binding
  and exact generation from the latest preview. It replays the recorded
  command. If the retry also has an unknown outcome, preview again and
  verify the same command digest before using the new generation. Avoid starting
  another reservation or changing candidate files.
- If a pending `collect` or `publish` cannot complete after an election,
  wait for the full successor roster to report a stable higher term. Obtain
  `current` and `ballot` from the new leader's `ballot` action. Save both
  with the exact journal `generation` and pass that input to remote
  `supersede`. The membership and converted checkpoint must be unchanged.
  The operator keeps the original pending command until it reads back the
  replacement ballot from the same metadata reservation. If publication
  already won, use `retry` to recover its archive. After an uncertain reply,
  run `preview` again and use the latest generation. A successful
  `supersede` returns to `install`. Confirm every installed slot again,
  collect the new ballot and obtain fresh voter approvals.
- Use local `pause` and `resume` at a confirmed boundary. Pausing keeps the
  reservation and the committed prefix intact.
- If a voter restarts or the leader changes during collection, obtain the
  current roster and use local `refresh` after resolving any pending command.
  Confirm the installations again and collect approvals for the new ballot.
- An ambiguous owner response requires observation before continuing.
  The owner action `close` releases local handles and retains the reservation
  and encrypted staging. Reopen an existing generation with `open`. Use
  `status` to determine whether learner transfer is still needed.
- After publication, `verify` also accepts the saved binding and generation.
  A missing key, a stale copy, a mismatched binding or an unavailable proof
  stops recovery. Preserve the original journal for reconciliation.

## Include the journal in retirement checks

Any entry in `managed-checkpoint-staging` blocks retirement, including a
partial transfer or interrupted cleanup. After publication, retry `finish`
with the same archive receipt and participant roster. A newer cut, a
different cohort or a slot that cannot be authenticated stays in staging
and blocks retirement. Preserve those files for reconciliation. Keep the
old keys available until recovery and inventory have independently
confirmed all retained copies.

After a cold `preview`, confirm the saved binding and generation. Run
`verify` against the metadata service with that same binding and
generation. Save its successful JSON output outside the journal directory.
Stop the writer and add one entry per physical copy to the collection
command. Use the owner ID approved at enrollment.

```sh
python3 scripts/collect_raft_snapshot_inventory.py \
  --checkpoint-journal "$JOURNAL" "$OWNER" "$VERIFY_FILE"
```

The local preview identifies the journal and cannot establish which
archived manifests encrypted recovery will read. The collector requires
the verified publication and the complete chain of `archive_dependencies`
back to the initial activation. Each revision contributes the wrapping
keys for both the source and converted manifest. Retain both keys even
after rewrapping the live snapshot. Run the Python tools in the E2E
environment with `blake3` installed so they can check the operation binding.
An incomplete verification or missing history blocks retirement.

Combine the candidate directory and WAL control rows with the complete
voter and backup inventory. Supply the directory as a
`--directory-envelope-root` and its recovery keyring as
`--directory-keyring` to the retained verifier. Enable
`--require-key-descriptors`. The verifier must read the actual envelope
and controls. A saved receipt alone cannot establish that a recoverable
copy exists.

After rewrap, capture a fresh receipt for that copy. Older retained copies
can still require their original wrapping keys. A published checkpoint
does not release those keys. Require fleet reconciliation and recovery
evidence for the live stores, every retained generation, backup and
external copy before retirement.
