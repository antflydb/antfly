# Upgrading from v0.3.x to v0.4

The v0.4 server accepts directories and backups from released v0.3.x servers. A v0.2 deployment first needs to complete the upgrade with a v0.3.x binary. See the [v0.3 upgrade instructions](https://github.com/antflydb/antfly/blob/v0.3.8/docs/reference/v02-server-upgrade.md).

Before upgrading, take a backup and retain a stopped copy of the data, replica catalogs, standby state and snapshot roots. Migrate public request writers and query result consumers while the servers still run v0.3.x. The upgrade reuses storage format 2. To roll back, restore the pre-upgrade copy with its original server. See the [v0.4 migration guide](../design/v04-public-contract.md).

## Release qualification

Use a released server binary to create data, reopen it with the same binary as a control, and then run the candidate on those files. The baseline release gate uses the v0.3.0 writer and checks clean and unclean reopen, document updates and deletes, query results, and portable and native backup restores. It retains the server logs, fixture directories and checksums.

```sh
python3 scripts/ci/qualify-v03-server-upgrade.py \
  --old-bin v0.3.0=/path/to/v0.3.0/antfly \
  --old-bin v0.3.8=/path/to/v0.3.8/antfly \
  --new-bin zig/zig-out/bin/antfly \
  --work-dir /path/to/upgrade-evidence
```

Use a separate evidence directory for each additional suite. Use `--standby-only` for standby WAL, seed publication, restore, activation and restart. Use `--schema-only` for TTL and schema history, `--managed-only --chunked` for chunk-backed embedding indexes, and `--swarm-only` for stopped Raft groups. The `--seed-only` and `--verify-only` options split fixture creation from candidate verification.

Use `--cohere-only` to verify that an index written with a fixed Cohere input role reopens, uses the same role for semantic queries and serves its existing document vectors. After reopening, the fixture writes a new document, checks the materialized decision, and compares its specification hash with the one recorded by the release binary.

Use `--lite-only` to qualify a v0.3.x Lite portable backup. The harness restores into a new candidate database, verifies a released document, updates it and checks it again after reopening. See the [Lite upgrade procedure](../guides/lite.mdx#upgrading-lite).

Use `--rpc-only` to check both rolling upgrade orders against a released worker and coordinator. The harness restarts a two-shard table and checks retained SQL pages and algebraic partials on the wire. Scoped enrichment retries retain the binary ESR2 snapshot and cursor and ticket formats shipped in v0.3.x.
