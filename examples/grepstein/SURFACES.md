# Grepstein services

Build one image with the example Dockerfile from the Antfly root. Each service
selects one routing surface at startup. The default `explore` command retains
local development and token-based review. Never expose that mode publicly.

| Command | Host | Responsibility |
| --- | --- | --- |
| `explore --surface web` | grepstein.io | Static search, citations, original viewer and published corrections |
| `explore --surface platform --url …` | platform.grepstein.io | Public API and GrepAF adapter |
| `explore --surface admin --url …` | admin.grepstein.io | IAP-authenticated reviews and operations |
| `explore --surface data` | data.grepstein.io | Read-only approved release files and coverage |
| `publication-job` | Cloud Run Jobs only | Fixed attach, validate, promote and restore operations |

## Public contract

The public UI calls the same versioned endpoints as API clients. Start with
`/docs` or `/openapi.json`. A sample native client session after activation is

```sh
grepaf source add grepstein 'https://platform.grepstein.io/v1/grep.json?collection=all'
grepaf --source grepstein --json -F 'search phrase'
```

* `GET /v1/collections` lists public IDs. Use `GET /v1/search?q=…&collection=all&mode=text&page=1`.
  Full text requires all words in one indexed passage. Use `"Eric Trump"` for an
  ordered phrase, `Eric OR Trump` for either word, or
  `("Palm Beach" OR Manhattan) AND flight*` for a grouped prefix search.
  Operators are uppercase. Group mixed operators explicitly. Prefixes need
  two characters. Searches allow 64 words, four prefixes and eight group levels.
  Field overrides and arbitrary wildcards are disabled. Invalid syntax returns
  HTTP 400 with a correction hint. Semantic input is sent unchanged.
  Text and semantic searches accept up to 2048 bytes and pages 1 through 50.
  Each numbered page shares up to 20 slots across collections. Empty
  collections yield their slots to other collections. Follow `has_more`
  to request subsequent pages. Live rankings can change between requests.
  Use GrepAF for traversal.
* `GET /v1/document?collection=…&id=…` returns public metadata. Include
  `version` and original `page` to see any published partial correction.
  `GET /v1/page-regions` uses the same parameters, requires version and page,
  and accepts an optional artifact guard. `GET /v1/original` accepts a single
  byte range and optional version. Use that version for stable citations.
* The adapter defaults to PDF for compatibility. Request `/v1/grep.json`
  with `collection=all` or the public media ID to include transcripts or
  image descriptions. It accepts native index probes and bounded query shapes. It rebuilds requests and filters results. Arbitrary
  queries, user filters, writes and reviewer routes are unavailable. With the
  `document_search` alias the adapter resolves v1, v2 or v3 for each request.
  Refresh grep.json and restart after promotion, rollback or snapshot expiry.
* Back off on 429. The service limits each replica to four simultaneous requests
  and 30 requests per second with a burst of 60. Cloud Armor meters client IPs.

**Only configure fully public collections.** Search, direct retrieval, original
media and exhaustive traversal disclose the contents of every configured row.
Publication is a table-level decision. Do not mix private rows into these
tables or rely on per-record reader lists. Keep originals in a private bucket
and publish only reviewed, content-addressed locators. Disable CDN caching
until the takedown and invalidation procedure has been tested.

## Operations

Configure both API services with `GREPSTEIN_COLLECTIONS` (one PDF collection,
up to three additional collections), `GREPSTEIN_BUCKET` and separate read-only
`ANTFLY_API_KEY` values. Set `GREPSTEIN_PRIVATE_NETWORK=true` in Cloud Run.
This requires HTTPS with a private IPv4 address on port 443. Storage and Google
identity clients use separate transports. Platform takes `GREPSTEIN_GREP_PIPELINE`
for a physical v1, v2 or v3 deployment and optional `GREPSTEIN_CACHE_ORIGINALS=true`
for version-checked, generation-pinned originals only.

Admin verifies the signed IAP assertion against `GREPSTEIN_IAP_AUDIENCE` and
requires a signed Antfly workspace email. IAP grants the backend accessor role
to `group:engineering@antfly.io`. Check for broader inherited grants before
activation. Each correction and operation uses the signed individual email. The value `disabled` serves only 404 during
bootstrap. Provide a private journal in `GREPSTEIN_REVIEW_TABLE`, a transaction
key in `GREPSTEIN_REVIEW_API_KEY` and a separate reprocessing key in
`GREPSTEIN_OPERATOR_KEY`. Never configure `GREPSTEIN_REVIEWERS` here.
The search viewer and review queue share lazy page loading. Check the original,
full transcription and geometry before publishing. Corrections remain tied to
the source version and prior decision. The audit view pages through journal
events by key. Cloud Logging records administrative requests and outcomes.

Discovery visits four sources per batch and up to 100 units per source. Its
recovery share describes just that batch. Use the sealed publication check
for corpus-wide qualification. The selected document retry can incur OCR
charges. Deploy the Antfly server with exact_key support on all nodes before
enabling selective retries with `GREPSTEIN_EXACT_KEY=true` on admin. RC.6 lacks this option and rejects the request.
The dashboard never falls back to forced regeneration. A backfill starts paused, with an exclusive lower key, inclusive upper
key and up to 20 records per shard per advance. Check job status after an
ambiguous response before retrying. Cloud usage, daily cost and import views
require the optional scoped Cloud credential and instance binding.

The private reviewer can select v1, v2 or v3 for discovery, page inspection
and exact-key retry. A full-page suggestion and a localized crop both need
source verification before any correction. Public callers cannot select a
staged generation. Use the migration CLI with an explicit expected index
to validate or promote v3. The sealed Cloud Run jobs still target v2.

Stage producers using the existing migration command. The admin service can
invoke fixed jobs without supplying overrides. Attach creates missing indexes,
validate checks the sealed inventory and both indexes without moving the
alias, promote revalidates before switching from v1, and restore requires the
alias still target v2 and both v1 indexes be complete and queryable. Inspect execution history and current alias after a
job finishes. Submission alone does not confirm cutover.

## Local verification

```sh
(cd ../../zig && zig build grepaf -Dstrip=true)
GOWORK=off GREPSTEIN_TEST_GREPAF="$PWD/../../zig/zig-out/bin/grepaf" go test -race ./...
node --test explorer_ui_test.mjs
```

The native client test uses a loopback fixture. Production requires separate
validation of TLS, IAP, instance credentials, private routing and live bindings.

## Release operations

Provision the data origin with only `GREPSTEIN_RELEASE_BUCKET` and read
access to that private bucket. Use separate operator identities for private
exports and uploads. Never upload the spool or approval bundle as a directory.

1. Prepare a private JSON array with an entry such as
   `{"collection":"pdf","state":"state/pdf","table":"records","pipeline":"v2"}`
   per binding. Omit pipeline for the original generation. Audit from the
   operator machine with read access to the sealed inventories and artifacts.

   ```sh
   grepstein coverage --url "$API" --config audit-config.json --output coverage.json
   shasum -a 256 coverage.json
   uv run release_data.py audit coverage.json --bucket "$BUCKET" --generation "$CURRENT" --approval "$REVIEWED_SHA"
   ```

   Review aggregate counts before uploading. Use generation zero for a new
   audit or the current coverage.json generation for replacement. Public API
   routes are /v1/coverage and /v1/coverage/{collection}.

2. Export each selected binding into a fresh private directory. Resume an
   interrupted run with the same arguments. The command prints the spool path.
   Allow space for two files per record plus staged partitions and originals
   inventory. For `v3_preserved`, use the same private review table and
   read permissions as qualification. A resumed export rechecks each source
   against both frozen readings and any required decisions. Only the
   verification flag and published text leave the journal workflow. Reviewer
   identity, history and private evidence stay private. See [snapshot semantics](../../docs/design/grepstein/dataset-publication.md).

   ```sh
   grepstein export --url "$API" --state state/pdf --table records --pipeline v2 --output private/cut1
   ```

3. Prepare a private build config. Set previous to the current catalog head
   after the first release. Repeat the collection object per approved binding.

   ```json
   {"release":"2026-12-18.1","previous":null,"notes":"Describe changes and exclusions.",
    "collections":[{"collection":"pdf","spool":"private/cut1/REPLACE",
      "publication":"REPLACE_WITH_PUBLICATION_SHA256","bucket":"private-source"}]}
   ```

   ```sh
   uv run release_data.py build config.json private/builds
   ```

4. Verify the release scope, rights, redactions, pinned originals, corrections,
   aggregate counts, schema and checksums. Obtain approval for the printed
   digest of approval.json before running the separate publisher.

   ```sh
   uv run release_data.py publish private/builds/2026-12-18.1 --bucket "$BUCKET" --approval "$REVIEWED_SHA"
   ```

   Verify /v1/releases and /v1/releases/{release} on platform, then
   /releases.json, /latest.json and /releases/{release}/manifest.json on
   data. Check a range read of an original and run `shasum -a 256 -c checksums.sha256`
   from the downloaded files directory. The documents, units and corrections
   partitions use the collection and record ID as the join key.

5. For an approved withdrawal use the current releases.json generation.
   If CDN invalidation fails after the catalog update, repeat the command
   with the new generation. It skips the completed withdrawal and retries the purge.

   ```sh
   uv run release_data.py withdraw 2026-12-18.1 --bucket "$BUCKET" --generation "$CURRENT" --project "$PROJECT" --url-map "$MAP"
   ```
