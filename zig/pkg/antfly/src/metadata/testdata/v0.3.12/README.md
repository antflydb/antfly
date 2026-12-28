# Historical store-root verification fixtures

These are deterministic test vectors from Antfly v0.3.12, commit
`d1030ad86dcd8e123a0b47d0f272fe0e9487c4db`. They exercise the released
signers and JSON encoders independently of the current implementation.
They contain public test data. They establish no trust in a live store.

The capture used the following test blocks in `zig/pkg/antfly/src/metadata`
from that commit, before each test mutates its receipt.

* `child.json` uses “initial child physical attestation binds logical receipt
  and replica generation” in `initial_child_root_attestation.zig`. The JSON
  object contains `enrollment`, `attestation` (the signed proof) and
  `digest` (the test's 32-byte logical digest).
* `fk.json` uses “initial FK retirement ACK signature binds ticket, reporter,
  and physical root” in `fk_initial_retirement_auth.zig`. The object contains
  `enrollment` and `ack` (the signed receipt).

For both, the capture called the released `store_root_enrollment.Request.sign`
on the test identity using the same deterministic test seed. For the FK
case the identity takes its metadata incarnation from the ticket, its node,
store and root IDs from the ticket replica, and its public key from the
test root. The capture serialized each wrapper with
`std.json.Stringify.valueAlloc` and appended one newline. Only the wrapper
and capture calls were added to the test bodies. The standalone harness
included the original root State and verify functions, metadata incarnation
module, enrollment and retirement contracts and publication Id and Digest
aliases. It omitted unrelated filesystem and catalog code.

## Committed entry fixtures

The first three `.batch` files exercise the v0.3.12 metadata transition and
Raft committed entry encodings. They contain deterministic test data.
To reproduce them from that commit, use the enrollment and ACK arms
of `encodeTransitionCommand` in `metadata/storage/raft_apply_store.zig`
and `encodeCommittedEntries` in `raft/state_machine/mod.zig`. The capture
harness isolated those arms, their tags and the length and integer
helpers. Each batch contains one normal entry at term 1.

* `child-enrollment.batch` and `fk-enrollment.batch` each start a separate
  test history at index 1. The payload of `apply_store_root_enrollment`
  is the exact JSON object under `enrollment` in the corresponding vector.
* `fk-ack.batch` contains `ack_initial_fk_retirement` at index 2. Its payload
  is the original `ack` object wrapped in the single field `signed`.

Run `zig build antfly-metadata-proof-policy-test -Dstrip=true -j1` from
`zig/`. The child test replays the enrollment before upgrading it, exporting
a standby checkpoint and replacing the root. After snapshot restore and cold
reopen, it checks the released receipt and both enrolled hybrid verifiers.
The FK test reopens between entries, verifies the historical signature
against the retained enrollment and checks that the ACK cannot create
retirement work without a matching cancellation. These two tests start
with catalogs created by current code.

## Completed cancellation from a released catalog

The other three files come from the full v0.3.12 metadata test
“system catalog relation namespace transaction FK generation publication
initial create reserves hidden identity before any public route” in
`metadata/storage/raft_apply_store.zig`. This is a different ticket from
`fk.json`. The capture used the release's test runner and
`metadata_unit_baseline_mods[8]` in Debug with `-Dcpu=baseline -Dstrip=true`.

To reproduce, insert the capture immediately after the old reporter
check and before the first successful ACK in that test.

1. Save `recovered.snapshotBuilder().buildSnapshot(alloc, group_id)` as
   `fk-pending.snapshot`.
2. JSON-encode `fk_initial_retirement_wire.AckRequest{ .signed = signed }`.
   Encode `ack_initial_fk_retirement` as a single normal entry at term 1,
   index 2 using the same two release encoders. Save `fk-committed.batch`.
3. Open a separate `RaftApplyStore` on an empty directory. Install the
   pending snapshot at index 1 and apply the batch at index 2 using its
   snapshot builder. Check that another call to `ackInitialFkRetirementTxn`
   returns `already_acked`. Abort that readback transaction and save
   `buildSnapshot` as `fk-completed.snapshot`.

CI pins all eight files. The Python test in
`zig/e2e/antfly/test_released_root_proofs.py` verifies the signature
using the enrolled key from the pending catalog and compares every row.
Only the group and store retirement indexes change.

The metadata proof-policy test for “released FK archive repair” restores
both released snapshots and repairs a missing enrollment from a verifier
archive created by the current engine. For the completed cancellation it
also upgrades the original enrollment, replaces the live signer and takes
another checkpoint after a Raft snapshot restore. Recovery must reject a
substituted enrollment and the earlier archive, then restore both public
verifier pairs to the exact checkpoint digest. After cold reopen, the
original receipt still verifies. Only the enrolled successor can advance
the SQL boot generation with a hybrid proof.

The released inputs are test catalog snapshots and committed entries.
The verifier archives and successor proofs use the current format.
A production replay drill still requires archived logs and their
corresponding deployment history.
