# Encryption follow-up after [PR #2011](https://github.com/antflydb/antfly/pull/2011)

The implementation baseline is `fed86b3eee`, merged at `2fd5922bae`. Use
[the encryption design and qualification record](../../zig/ENCRYPTION.md)
for supported configurations. Track open verification work here. Check an
item only when its evidence identifies the revision, build, environment,
test or drill, and result. Reuse existing evidence where it covers the same
behavior.

## Local correctness and architecture

- [ ] Review the outstanding CI results for the merged head and resolve failures
  on the follow-up branch.
- [ ] Verify mixed generated and external LEANN indexes through voter loss,
  source replacement, rejoin and rolling key changes on Raft and QuePaxa.
  Check rankings, stopped files, retained copies and provider request counts.
- [ ] Verify QuePaxa restore authority, merge outcomes and session deadlines
  across membership changes. Include stale authority and interrupted recovery.
- [ ] Audit inherited protection for secondary indexes, scratch, derived
  artifacts and checkpoints. Require each retained generation to appear in
  the key inventory and block retirement when evidence is incomplete.
- [ ] Check row and field revocation across remote reads, joins, graph and
  ranked search, embeddings, snippets, generated answers and standby promotion.
- [ ] Reconcile durable proof families with mandatory ML-DSA-87 and historical
  verification policy. Keep fixtures for released signed artifacts and
  released plaintext upgrades. Remove compatibility with PR-only formats.
- [ ] Exercise resumable migration, rewrap, rotation and restore through crash
  and retry boundaries. Verify progress, cold reads and quorum before retirement.
- [ ] Update the coverage record with tested boundaries and unresolved cases.

## Deployment qualification

- [ ] Run local and kind recovery scenarios against an isolated fixture.
- [ ] Qualify GCP volumes, retained backups, KMS and recovery identities in an
  approved environment. Reconcile Antfly dependencies with Colony inventory
  and operator observations before retiring any key.
- [ ] Verify required hybrid TLS on each deployed client, proxy, peer,
  object storage and KMS connection. Record negotiation and rejection results.
- [ ] Keep AWS recovery checks available for offline testing. Defer hosted
  AWS runs and Colony rollout until separately authorized.

## Feature and performance coverage

- [ ] Extend protected SQL plans, mixed-storage joins and PostgreSQL
  pgcrypto interoperability tests. Document the supported functions.
- [ ] Consolidate shared Raft and QuePaxa persistence and inventory handling
  where their durability and ordering guarantees agree.
- [ ] Measure large restores, backup throughput, peak memory, encrypted index
  builds and queries with `-Doptimize=ReleaseFast -Dstrip=true`. Record dataset
  size and comparison baseline. Use focused correctness tests between milestones.
