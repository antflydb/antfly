# Stopping a managed file retirement

Use this procedure to **keep the old files** after verifying a managed
table rotation. The operation covers local generations on stopped stores.
Key retirement still requires a separate inventory of all live and retained
copies, including backup objects, checkpoints and snapshots.

## Keep the offline fleet together

Migration, rotation, rewrap, recovery and retirement use the same
`scripts/managed_fleet.py` coordinator. The first durable member intent
records `fleet_sha256`. It identifies the control directory by device and
inode and covers the ordered store identities and plan inputs. Keep the
original directory and mounts available across restarts. Copying receipts
to a fresh state directory creates a different lock and cannot resume
the operation.

Keep each checkpoint under its original filename in the same directory,
including standalone checkpoints. The preview and each durable step bind
the filename and the parent directory's device and inode. Replacing the
checkpoint file during a normal atomic update preserves that binding. A
renamed copy or a new mount identity requires a new plan and verification.
After retirement, the inventory reader can verify a copy of the completed
receipt on another host. That copy cannot authorize further steps.

After losing a reply, run the original fleet command with `--dry-run`
and the same action flags. Review the cursor and each member's progress.
Use `--expect-progress FILE` with that preview to advance one step. An
unfinished member may be ahead of the coordinator. The fleet checks the
other receipts before resuming it. Do not use the single-store command
to finish or cancel that member. Terminal receipts remain independently
verifiable.

For a plaintext import, keep the source available until the member has a
`staged` receipt. That receipt and the fleet cursor identify the native
table, staging reservation, encrypted file, row count and file digest.
When a publication reply is lost, the coordinator checks the active
table identity against both the inventory and the protection policy.
If staging still exists, it must match the original reservation even if
the bytes are identical. An earlier development receipt missing either
`table_id` or `stage_id` cannot authorize publication. This does not change
the input format of a released plaintext database.

The coordinator checks every member plan before starting the first
member. A reserved file ID or a digest representing an empty envelope
blocks rewrap, recovery and retirement. A missing retired file needs a
valid retirement plan matching its original approval and a known
successor. Keep the predecessor receipt after reclaim so the inventory
reader can check this history.

These operations require an external maintenance fence. Reopen the
roster with `--verify-phase complete` after migration, rotation, rewrap
or recovery. For retirement, use `--verify-phase verified` before the
first reclaim decision. Include [standby metadata and credentials](standby-key-retirement.md)
in the inventory for any wrapping key they use. Reconcile [retained archive
downloads](s3-storage.md#verify-a-retained-archive-download) before retiring
keys used by GCS or S3 backups.

## Choose a safe point

| Current phase | Available action |
|---|---|
| `planned`, `running`, `verifying` | Pause, or finish verification before cancelling. |
| `verified` | Confirm the predecessor is still required and cancel before the first reclaim intent. |
| `cancelling` | Resume cancellation against the same fleet and checkpoints. |
| `cancelled` | Cold-check retained files. The decision is terminal. |
| `reclaiming`, `confirming`, `complete` | Cancellation is unavailable. Check the current receipts and reconcile any removal already in progress. |

Maintain the external maintenance fence through the final decision.
Verification checks owner locks at inventory time and again when it
rechecks each mounted or stopped generation. A passing check does not
stop a new reader or writer from opening the store later. An unfinished
private Lite copy or managed checkpoint transfer blocks retirement.
Resolve the interrupted operation and rescan every affected copy.

## Stop a fleet

With the Antfly embedded SDK and its native library available, use a
private directory for previews. Pick a fresh preview path for each step.

```sh
umask 077
fleet() {
  python3 scripts/managed_fleet.py --plan "$PLAN" --state-dir "$STATE" \
    --operator-secret-file "$CONTROL" "$@"
}
fleet --dry-run --cancel > "$PREVIEW"
```

Check the plan digest, requested action, phase, cursor and member
dependencies. After approval, run this step once.

```sh
fleet --cancel --expect-progress "$PREVIEW"
```

The coordinator commits the stop before changing the first member. Each
invocation finishes at most one member. After a lost reply or a
`cancelling` response, preview again and repeat with the new approval.
After `cancelled`, run `fleet --verify-phase cancelled` and require
`verified_members` to equal `count`. A missing file or a changed envelope
fails verification. Keep every required key available.

For a standalone store, use `scripts/managed_lifecycle.py` with the same
store arguments, plan and checkpoint. Use `advance --cancel --dry-run`,
then `advance --cancel --expect-progress FILE` and `verify --phase cancelled`.

To retire those files later, keep the cancelled receipts and create a new
approved retirement plan with fresh state. Verify the entire roster again.
