# Physical store-root enrollment

Distributed statement activation, hosted initial foreign-key publication,
journal-backed logical replication and replica retirement bind owner receipts
to an administrator-approved physical store root. Registration advertises a
key. An administrator must enroll each participating data store.

For fresh Raft and QuePaxa tables, enroll the stores **before CREATE**.
An unenrolled owner prevents the metadata leader from preparing the table.
The activation log reports `StatementStoreRootEnrollmentRequired`. A committed
CREATE can return HTTP 202 with `committed_visibility_pending`. Read the
existing table by name and record its table ID. Complete enrollment below
and wait for `statement_ready` to become true on that same ID. The leader
resumes activation from durable state, even after restart. Do not repeat
the CREATE. A pending table can also indicate other placement or recovery
work. Check the activation log before changing any enrollment.
Standalone Lite needs no distributed enrollment for ordinary table creation.

## Enroll a store

1. Start the data store so that its durable root identity exists and its current
   registration is visible. Obtain the target metadata cluster's canonical
   32-character hexadecimal incarnation from its administrative status.
2. On that data node, generate a proof using the existing replica-root directory:

   ```sh
   antfly internal store-root proof \
     --replica-root-dir /absolute/path/to/replicas \
     --metadata-incarnation METADATA_CLUSTER_INCARNATION \
     --node-id NODE_ID --store-id STORE_ID > store-root-proof.json
   ```

   The command reads the Ed25519 checkpoint and prepares the ML-DSA-87
   checkpoint on the same root if it is missing. It needs write access for
   that first preparation. Protect both private checkpoints with the volume
   and preserve them through restarts. The JSON proof contains the public
   identity, verifier fingerprint (`pq_key_id`), public keys and signatures.
   Both private seeds stay on the node. Check the node, store, cluster, root
   identity and fingerprint against the intended data owner before approval.
   The command `prepare-pq-enrollment` produces the same proof format.
3. With the CLI configured for the target API and a cluster-administrator
   credential, submit the proof once:

   ```sh
   antfly internal store-root enroll --file store-root-proof.json
   ```

   The equivalent public operation is `POST /db/v1/store-roots/enroll`.
   Metadata must support protocol 335 or later. Enrollment commits both
   verifiers in one transaction. A historical Ed25519 enrollment can acquire
   its first ML-DSA-87 pin through this same command. A classical proof alone
   cannot enroll a root. A retry must preserve the pinned verifier.

   For a disk or signing key replacement, add `--replaces-root OLD_INCARNATION`
   to the proof command on the new root. Use the approved former root's decimal
   incarnation. Both signatures bind this value to the new identity. Check
   the former and new identities before submitting the replacement.

   A `503` with `X-Antfly-Raft-Mutation-Outcome: not-applied-v1` confirms
   that the attempt did not apply. Retry the same proof after the delay in
   `Retry-After`.
4. If the response is lost or reports an uncertain outcome, check the same
   identity without submitting another mutation:

   ```sh
   antfly internal store-root status --file store-root-proof.json
   ```

   This uses the read-only `POST /db/v1/store-roots/enrollment-status` operation.
   A successful response confirms the exact enrollment. If the proposal or
   its verifier pin is still absent, the outcome can remain unknown. Retry
   the status read after the metadata quorum recovers. A `409` indicates a
   conflicting identity or changed registration. Investigate the current
   registration before approving a replacement.

## Replacing a checkpoint voter

An enrolled store can prove its identity. A managed Raft checkpoint also
requires a reservation, an installed successor on every voter and a
verified publication. Follow the [checkpoint replacement procedure](managed-checkpoint-replacement.md)
before retiring a member of a sealed cohort. Keep the predecessor's
verifier and recovery keys until the retained inventory reconciles.

## Retirement and recovery

Retirement is authorized by metadata work for an exact plan, replica and root
generation, not by a directory name or a shared service secret. The data owner
checks the cold bootstrap and local replica catalog, durably records its intent,
quiesces the replica, and moves the exact root to retirement trash before
acknowledging completion. Restart resumes the intent. A permanent generation
fence prevents stale placement from reopening that retired replica.

Trash reclamation is separate from logical retirement. It advances in bounded
slices, does not follow symbolic links, and preserves the permanent fence after
the files are gone. An offline store can finish its own outstanding work after
returning; other stores cannot acknowledge deletion on its behalf. Do not
manually remove retirement intents or generation fences to force progress.

These signatures attest to possession of a durable root identity, not to a
unique physical device or hardware-backed erasure. A byte-for-byte copy that
includes both private checkpoints shares that identity. Keep both checkpoints
out of portable backups. A restore into a different physical root uses its own
identity and enrollment.
