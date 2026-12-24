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

Run `zig build antfly-metadata-proof-policy-test -Dstrip=true -j1` from
`zig/` to check decoding, verification, byte-for-byte reserialization,
changed inputs and rejection by the current hybrid verifier. The metadata
migration test also uses the child enrollment in a current snapshot and
standby checkpoint. After replacing the physical root and cold reopening
the catalog, it checks the released receipt and the two enrolled hybrid
verifiers. Keep these bytes frozen. A production replay drill additionally needs an original
signed log entry and the matching historical enrollment and policy.
