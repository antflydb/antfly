# Stopping a managed file retirement

Use this procedure to **keep the old files** after verifying a managed
table rotation. The operation covers local generations on stopped stores.
Key retirement still requires a separate inventory of all live and retained
copies, including backup objects, checkpoints and snapshots.

## Choose a safe point

| Current phase | Available action |
|---|---|
| `planned`, `running`, `verifying` | Pause, or finish verification before cancelling. |
| `verified` | Confirm the predecessor is still required and cancel before the first reclaim intent. |
| `cancelling` | Resume cancellation against the same fleet and checkpoints. |
| `cancelled` | Cold-check retained files. The decision is terminal. |
| `reclaiming`, `confirming`, `complete` | Cancellation is unavailable. Check the current receipts and reconcile any removal already in progress. |

Keep one controller in charge of the offline roster. Use the original
plan, external state directory and private operator secret file. Keep
individual member checkpoints with the coordinator. The first member
intent records the fleet plan digest. After losing a reply, resume the
same fleet. A standalone receipt or a receipt from another roster cannot
advance a member, even if the table and file IDs match.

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
