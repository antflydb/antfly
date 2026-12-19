# Grepstein services

Build one image with the example Dockerfile from the Antfly root. Each service
selects one routing surface at startup. The default `explore` command retains
local development and token-based review. Never expose that mode publicly.

| Command | Host | Responsibility |
| --- | --- | --- |
| `explore --surface web` | grepstein.io | Static search, citations, original viewer and published corrections |
| `explore --surface platform --url …` | platform.grepstein.io | Public API and GrepAF adapter |
| `explore --surface admin --url …` | admin.grepstein.io | IAP-authenticated reviews and operations |
| `publication-job` | Cloud Run Jobs only | Fixed attach, validate, promote and restore operations |

## Public contract

The public UI calls the same versioned endpoints as API clients. Start with
`/docs` or `/openapi.json`. A sample native client session after activation is

```sh
curl --fail https://platform.grepstein.io/v1/grep.json -o grep.json
grepaf --table-config grep.json 'search phrase'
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
  Each collection gets an equal share of 20 results. Rankings may move between
  requests. For exhaustive PDF text traversal use GrepAF.
* `GET /v1/document?collection=…&id=…` returns public metadata. Include
  `version` and original `page` to see any published partial correction.
  `GET /v1/page-regions` uses the same parameters, requires version and page,
  and accepts an optional artifact guard. `GET /v1/original` accepts a single
  byte range and optional version. Use that version for stable citations.
* The adapter accepts the native PDF index probes and bounded query shapes on
  the logical table `pdf`. It rebuilds requests and filters results. Arbitrary
  queries, user filters, writes and reviewer routes are unavailable. With the
  `document_search` alias the adapter resolves v1 or v2 for each request.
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
for a physical v1 or v2 deployment and optional `GREPSTEIN_CACHE_ORIGINALS=true`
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
