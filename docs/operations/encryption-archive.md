# Move a portable backup to a new key

Use this procedure for a detached portable table backup in an encrypted
`.afe` file from Raft, QuePaxa or hot standby. The controller runs locally.
It leaves the database, replica configuration and membership unchanged.

| Operation | Native command | Required result |
|---|---|---|
| `rewrap` | `backup rewrap` | The original stream ID and encrypted frames survive under a new wrapping key. |
| `rotate` | `backup rekey` | The native writer creates a new AES-256-GCM data key and stream ID. |

## Prepare the plan

Follow [controller preparation](encryption-lifecycle.md#prepare-the-controller).
Use two owner-only local keyring files, each containing one active key.
The two keys need distinct IDs and distinct material. Keep the controller
secret independent. Use canonical absolute paths. The archive and both
keyrings must be regular files with one hard link each. Reserve an empty,
private `0700` destination directory on protected storage outside the inputs
and controller state. Keep this directory offline through completion.
Publication uses exclusive rename on Linux or macOS.

Replace every example path, digest, operation ID and size from your approved
inventory. Each digest covers the exact bytes of its named file. The
`antfly_sha256` digest pins the native executable.

```json
{
  "version": 1,
  "backend": "local",
  "operation": "rotate",
  "operation_id": "03e971ac8bfc45f49401b2917a93999c",
  "limits": {
    "max_rows": 1,
    "max_bytes": 4294967296,
    "memory_bytes": 134217728,
    "concurrency": 1
  },
  "spec": {
    "scope": "portable_archive",
    "antfly": "/opt/antfly/bin/antfly",
    "antfly_sha256": "1111111111111111111111111111111111111111111111111111111111111111",
    "archive": "/srv/retained/orders.afe",
    "archive_size": 266337321,
    "archive_sha256": "2222222222222222222222222222222222222222222222222222222222222222",
    "archive_keyring": "/run/keys/writer.json",
    "archive_keyring_sha256": "3333333333333333333333333333333333333333333333333333333333333333",
    "successor_keyring": "/run/keys/recovery.json",
    "successor_keyring_sha256": "4444444444444444444444444444444444444444444444444444444444444444",
    "destination": "/srv/handoff/orders-2027/orders.afe"
  }
}
```

One operation handles one archive. The native transform accepts at most
64 GiB of input. Set `max_bytes` high enough for each of the encrypted input,
expanded stream with its manifest, and replacement file plus retained partial
writes. Allow space for a longer replacement key ID. The memory budget
applies to controller buffers and report parsing. Limit native RSS separately.

## Verify the handoff

Use the [advance and inspect commands](encryption-lifecycle.md#advance-and-inspect).
Allow enough time for each native pass to stream the file. Save the authenticated
checkpoint and the latest revision outside the destination directory.

1. Compare `evidence.verify.source` and `evidence.verify.destination` with
   the approved inventory. Require matching `logical.payload_sha256` and
   `logical.inventory_sha256` across the two streams. Check the stream IDs,
   key references and `data_key_rotated`.
2. After a timeout or lost response, read `status` and retry the same operation
   using the current checkpoint digest. The controller rechecks the private
   candidate or reconciles an already published file. An interrupted transform
   can require another full pass. Never replace an existing destination.
3. To cancel before publication, use `cancel`. Inventory any retained private
   ciphertext and measure free space before a new attempt. Both keyrings
   remain required until reconciliation.
4. Require `phase=complete` and `evidence.retire.successor_only=true`. Match
   the published digest to `evidence.retire.sha256`. Use the published file
   and successor keyring in a separate restore drill and verify data reads.

**Completion preserves the original file and both keys.** Include source,
destination, interrupted writes and external copies in the
[retirement inventory](encryption-lifecycle.md#verify-before-retirement).
A successful archive handoff grants no authority to remove a key.
