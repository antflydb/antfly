# Replacing a managed Raft checkpoint voter

This procedure coordinates one replacement of a sealed, encrypted Raft
checkpoint. The metadata owner records the reservation and the individual
voters install and approve their own files. The CLI keeps a durable record of
the operator's progress. It does not copy a data volume or run a cluster
rollout. The data-owner handoff still needs integration with a deployment
controller before unattended use.

## Before starting

1. [Enroll each physical root](store-root-enrollment.md). Retain the old
   roster, its verifier keys and its published activation. The successor
   requires the new root, the serving incarnations and the ML-DSA-87
   verifier for each voter.
2. Get the authorized replacement from trusted metadata. Use its
   [current roster and cut](../../zig/pkg/antfly/src/metadata/managed_checkpoint_successor.zig)
   as the `current` field of the enrollment input. Keep the encrypted source
   manifest separately for the start step. A store-root enrollment alone
   cannot authorize a membership change.
3. Choose an operator journal directory on protected persistent storage, a
   stable owner ID and an independent journal keyring. Keep the keyring out
   of the journal and its backups. Give only one controller the write lease.
   Reserve a second durable location for the binding and generation.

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

## Resume after interruption

Use `preview` locally with the independently saved `binding` and
`generation`. A higher local generation can result from a lost reply.
Inspect the authenticated cursor and save its generation before continuing.

- If `next.pending_command` is present, use remote `retry` with the same
  binding and generation. It replays the recorded command. Avoid starting
  another reservation or changing candidate files.
- Use local `pause` and `resume` at a confirmed boundary. Pausing keeps the
  reservation and the committed prefix intact.
- If a voter restarts or the leader changes during collection, obtain the
  current roster and use local `refresh` after resolving any pending command.
  Confirm the installations again and collect approvals for the new ballot.
- After publication, `verify` also accepts the saved binding and generation.
  A missing key, a stale copy, a mismatched binding or an unavailable proof
  stops recovery. Preserve the original journal for reconciliation.

## Include the journal in retirement checks

After a successful cold `preview`, save its JSON output outside the
journal directory. Stop the writer and add one entry per physical copy
to the collection command. Use the owner ID approved at enrollment.

```sh
python3 scripts/collect_raft_snapshot_inventory.py \
  --checkpoint-journal "$JOURNAL" "$OWNER" "$PREVIEW_FILE"
```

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
