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

The three `.batch` files exercise the v0.3.12 metadata transition and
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
retirement work without a matching cancellation. CI pins all five files.

The tests create their initial catalogs with current code. A production
replay drill still needs an archived log and the corresponding historical
catalog, including its activation policy and retirement work indexes.
