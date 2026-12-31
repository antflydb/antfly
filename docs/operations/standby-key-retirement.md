# Standby metadata recovery and key retirement

Set `ANTFLY_STANDALONE_METADATA_KEYRING` on the primary, the process
publishing and installing the seed, and the standby before starting them.
Use a private keyring outside the data and capture roots. For a primary
backed by Lite, also configure the file keyring. The recovery process
needs access to the wrapping versions retained in the capture and
the live directory. A borrowed plaintext Lite store cannot provide an
encrypted authority.

| Object | Protection and recovery |
|---|---|
| `content/standalone-metadata.afe` | The native metadata checkpoint is an authenticated backup stream. Its binding includes the generation, and the catalog pins its exact size and SHA-256. |
| `generations/<generation>/` on the standby | Activation retains the immutable metadata and credential streams here. Rewrapping a live directory leaves these copies under their original keys. |
| `metadata/local-state/metadata-apply-store` | The activated directory uses its own scope. The materialization receipt records that scope and the imported metadata incarnation. Restart checks both, even when replay has advanced the catalog. |
| `content/auth/auth-seed.afe` | Credential recovery has an independent stream and keyring. Configure `ANTFLY_AUTH_SEED_KEYRING` and `ANTFLY_AUTH_DIRECTORY_KEYRING` for the account store. |
| Topology, logical catalog, replica state and work files | Keep volume encryption, access restrictions and each storage owner's protection settings in place. A metadata keyring covers the native authority only. |

## Check one captured checkpoint

Run this read-only check against the generation in `TOPOLOGY.json`.
Choose a byte limit that covers the complete encrypted file.

```sh
"$ANTFLY" storage verify-metadata-seed \
  "$CONTENT/standalone-metadata.afe" "$GENERATION" "$METADATA_RING" \
  --max-input-bytes "$LIMIT"
```

Require a successful exit, `metadata_validated` set to true, and the
expected generation, size and digest. The eight-byte manifest is counted
separately from the payload, which can be empty. A wrong key, an
incomplete stream or a different generation fails verification. A
successful check verifies the captured stream. Rehearse activation and
reopening on a separate target to confirm recovery.

## Account for every retained copy

Stop writers or mount an isolated copy. Keep recovery inputs, keyrings and
reports outside the scanned trees. `CAPTURE_ROOT` contains
`generations/<generation>/content/TOPOLOGY.json`. Point `STORE` at the
primary's physical `metadata/local-state/metadata-apply-store` directory.
`TARGET` is the physical activation root on a stopped standby. It contains
`generations/<generation>/TOPOLOGY.json` and any installed
`live-generations/<generation>/metadata` directories.

This example covers one activated generation with accounts enabled.
Set `LIVE` to `$TARGET/live-generations/$GENERATION/metadata`. Run the
following from `scripts/`.

```sh
umask 077
python3 -m recovery.standby_inventory "$CAPTURE_ROOT" \
  --activation-root "$TARGET" \
  --standalone-metadata-store "$STORE" \
  --replica-envelopes "$REGISTER" "$REGISTER_SHA256" > "$INVENTORY"
python3 verify_retained_backup_keys.py "$INVENTORY" \
  --antfly "$ANTFLY" --require-key-descriptors \
  --directory-envelope-root "$STORE" \
  --directory-envelope-root "$LIVE/local-state/metadata-apply-store" \
  --directory-envelope-root "$LIVE/auth" \
  --directory-keyring "$AUTH_DIRECTORY_RING" \
  --auth-seed-keyring "$AUTH_RING" \
  --standalone-metadata-keyring "$METADATA_RING" \
  --retiring-key "$KEY_ID" > "$REPORT"
```

Repeat `--activation-root` for every standby target. Discovery scans
all retained generations, including an immutable seed awaiting activation.
Listing an installed metadata store directly also discovers its activation
root. Repeat `--directory-envelope-root` for every discovered protected
directory in every generation. Include `--standalone-metadata-store` for
each additional detached catalog. For seed-only inventories, omit the
directory and register arguments. Omit the account directory and its
keyring if accounts are disabled, and the authentication seed ring if
there are no credential seeds. Use `--keyring-profiles` and a named
`recovery_profile` to select different rings for different copies.
Assign the same profile to a directory and its WAL controls.

Keep the collector's `standby_roots` map alongside `copies` when combining
inventories. Each absolute root records its role (`capture` or `activation`)
and encrypted seed count. Compare the roots with the independently approved
standby locations before signing off on the inventory digest. Both offline
reconciliation and the mounted audit check roles and counts even if a root
loses its last listed seed. The mounted audit also walks each root and checks
the topology and content. Recollect any earlier topology-bound inventory that
lacks this map. Inventory data alone cannot prove a location omitted from
both the approved scope and the collection.

Before collection, use the deployment and archive register to approve a
`retained_roots` map on each local audit entry of the retirement plan, next
to `scope`. Version 9 requires an explicit map on every local entry. Use
`{}` only after confirming there are no separately retained copies or
activation roots for that entry. Use canonical absolute paths. Bind every
seed reference under the capture or activation that owns it, including
interrupted installs. Keep a seedless activation in the plan with an
empty list. A reference
belongs to just one root in the audit. For example, a captured metadata
stream, a standby with that generation installed, and a detached archive
have separate identities even when two of them contain identical bytes.

```json
{
  "retained_roots": {
    "/mnt/captures": {"kind": "capture", "refs": ["capture-metadata-42"]},
    "/mnt/standby-a": {"kind": "activation", "refs": ["installed-metadata-42"]},
    "/mnt/detached/daily.afe": {"kind": "afe", "refs": ["daily"]}
  }
}
```

Leave directory envelopes and native repositories under the existing
`scope` roots. A dedicated archive directory can use `archives` with an
exhaustive list of references. After the last copy is deleted, keep the
archive directory in the plan with an empty `refs` list. Reconciliation
still checks that the directory exists, contains no unlisted files and
remains unchanged until the decision. Declare a Raft transfer tree at its
`snapshots` directory with kind `raft_transfers`. Give any other loose
copy its exact path, format and one reference. If a root or member
changes, reconcile it against the external register and collect fresh
evidence before proceeding. Never generate approval from the scan that
it is meant to check.

The version 1 register maps each absolute `directory.key` path under
`envelopes` to its `owner`, the envelope digest in `sha256`, and `use`
set to `retained`. The catalog owner is `antfly/standalone/metadata/v1`.
Each account store uses `antfly/auth-store/v1/<root-id>` from its own
`root_identity.checkpoint`. Approve the register digest independently.
Activated directories contribute no consensus vote.
Check the directory envelope, `wal.protection`, `wal/index` and any
checkpoint and replay indexes together. Resolve pending publications,
busy locks or changed copies before repeating verification. Resume
interrupted installation or generation cleanup before collecting again.
For mounted fleet verification include the independent inventories for
table, index and artifact keys under the same activation root.

Historical public v3 captures without metadata and v4 plaintext metadata
files have no metadata wrapping key. Discovery checks the declared
`.bin` file's length, checkpoint header and digest. A conflicting
`.afe` stops collection. A standby configured for encrypted metadata
requires a new protected capture before activation.

Exit status 1 from the retained-copy verifier identifies a key dependency.
Status 2 means some evidence could not be verified. Both block retirement.
For a clear result, bind the inventory and report digests in a version 3
or later retirement plan with `key_dependency_version` set to 1. Include
`replica_envelopes` and `replica_envelopes_sha256` or explicitly account
for each directory under `retained_directories` in verified voter recovery.
From `scripts/`, reconcile the entire plan before a retirement decision.

```sh
python3 verify_key_retirement_evidence.py "$PLAN" --dependency-manifest
```
