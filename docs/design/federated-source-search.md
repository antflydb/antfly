# Federated search across indexed and live sources

**Proposal.** Let a user ask one question across sources they can access, even
when a provider must keep its own data. Build the portable search contract first.
Use Slack Real-time Search as the first live adapter. Other providers should be
able to implement it without Slack, Colony or a Cloud account.

## What the user sees

The following output and `--search` option illustrate the proposed interface.

```console
$ grepaf sources
SOURCE              PROVIDER         MODE      STATUS
engineering-drive   google-drive     indexed   searchable
aj-gmail            gmail            indexed   searchable
aj-calendar         google-calendar  indexed   searchable
engineering-slack   slack            live      connected

$ grepaf --source all --search 'Why did we change the replication protocol?'
1  Replication decision record     engineering-drive   [open document]
2  Discussion of failover latency  engineering-slack   [open thread]
```

| Property | Indexed | Live |
| --- | --- | --- |
| Where content lives | Antfly publication | Provider |
| Read authority | Current policy and valid publication | Current policy and caller's delegated grant |
| Freshness | Last successful publication | Provider view at query time |
| Ranked retrieval | Declared full-text or semantic streams | Provider capabilities |
| Provider offline | Possible while access and publication remain valid | Unavailable |
| Exhaustive grep | Exact-enabled streams within snapshot and coverage limits | Unsupported |

A future **hybrid** source could combine an indexed GitHub repository with
live discussions. Keep one source identity and separate capabilities, rights,
coverage and freshness for each part. A live grant never authorizes indexing.
Defer hybrid execution until a provider can identify overlapping items reliably.

### Exact and ranked have different promises

- Keep `grepaf --source engineering-drive 'replication'` on the existing exact
  path. Regex, substring, file listing and counts never invoke a live adapter.
  Reject an explicit live target with guidance to use `--search`. For `all`,
  report excluded live sources and the indexed scope of the result in both
  human and machine output. Never report a global negative for a mixed selection.
  If no exact source qualifies, report unsupported selection.
- `--search` requests ranked top-k with citations. Reject combinations with exact
  flags. A successful empty response means no ranked hits were returned.
  It cannot prove absence. Show which providers receive the query before enabling
  them for `all`. Require explicit opt-in to send queries to external providers.
  Send only the user's query and applicable filters to each selected provider.
  Never send one source's results to a different search provider.
- `grepaf doctor` distinguishes publication lag from missing consent, an unavailable
  capability or throttling. `connected` describes the current user's binding.
  Listing and diagnostics never run a content search.

## One catalog, two execution paths

Extend the [sources package](../../go/pkg/sources/README.md) and the shared
[management contract](../../specs/openapi/sources/management.yaml). The standalone
source service and Colony should host the same Go implementation in process.
The database keeps executing ordinary indexed queries. The client uses the same
authenticated source service contract on either deployment.

1. Advertise support for federated discovery and ranked search via
   `/capabilities`. Define a versioned catalog view keyed by stable source ID
   with alias, provider, retrieval strategy and supported operations. Keep
   retrieval strategy separate from import job mode and stream retrieval mode.
   A missing strategy on a valid legacy binding means indexed. Reject unknown
   strategies. Expose only authorized definitions and compute consent and
   capabilities per caller. Keep tokens and provider URLs out of discovery.
2. Preserve [existing catalog rows and exports](grepaf.md#portable-sources-and-cloud-delivery)
   for old clients. Project indexed bindings and live definitions into **one**
   logical listing on the service. Never put a fabricated table, publication,
   sync timestamp or empty exact stream in an old catalog. Pin the ordered set
   of source identities and revisions for discovery pagination. Bind cursors
   to the caller and scope, recheck access on each page and require rediscovery
   on incompatible changes. A discovery snapshot covers definitions only.
3. Use a proposed `POST /search` relative to the source service mount. Select
   the service through the trusted connection profile. A catalog cannot redirect
   credentials. Resolve aliases to IDs, authorize every selected source, then
   route by capability. An older server or file-only client keeps exact search
   and reports unsupported federation if requested.
4. For indexed ranking reuse [version 2 search streams](source-search-streams.md)
   and [BuildSearchQuery](../../go/pkg/sources/search_query.go). Check current
   access, publication, stream compatibility and readiness. Preserve per-source
   consistency markers. An indexed `live_read` describes database consistency
   and is independent of provider strategy. Reject snapshot-required requests
   that select a live provider before making any external calls.
5. For live ranking resolve the caller's provider binding at request time.
   No acquisition runner, staged objects, canonical documents, permission
   renewal jobs for published content or background refresh of results.

### Provider contract

Keep the [existing Slack acquisition code](../../go/pkg/sources/slack.go) and
other ingestion connectors separate. A possible Go interface in `go/pkg/sources`
uses a server-resolved binding and a bounded page per call.

```go
type LiveSearchProvider interface {
    Capabilities(ctx context.Context, binding LiveBinding) (LiveCapabilities, error)
    Search(ctx context.Context, binding LiveBinding, query LiveQuery) (LivePage, error)
}
```

| Proposed type | Contract |
| --- | --- |
| `LiveBinding` | Verified tenant, source, principal, provider account, allowed scope and invocation context. Resolve credentials through an injected adapter. |
| `LiveCapabilities` | Keyword and semantic eligibility, supported filters and item kinds, page limits and citation support for this binding. |
| `LiveQuery` | Text, typed filters, requested kinds, limit and optional request-local provider cursor. Deadline and cancellation come from the context. |
| `LivePage` | Ordered items with opaque identity, title, snippet, citation URI and optional thread context. Separate continuation, provider truncation and safe failure reasons. |

The host authenticates the caller, enforces source policy, binds the provider
account, renews credentials and enforces quotas. Standalone hosts inject their
own resolvers. Colony supplies its existing identity and provider services.
Never trust caller-supplied principals or reuse an installer's grant for other
users. A provider must honor the effective selection, including workspace,
channel and audience restrictions. Reject unsupported filters before sending
a query. Validate returned scope and citation destinations before releasing
results. Recheck authorization and binding revisions after fan-out. Discard
results from revoked or replaced bindings before ranking or generating an answer.

### Bounded ranking and errors

Start with a single response window. For example, request the best ten results
from two sources using the following proposed body.

```json
{
  "sources": ["11111111-1111-4111-8111-111111111111", "22222222-2222-4222-8222-222222222222"],
  "text": "Why did we change the replication protocol?",
  "limit": 10
}
```

- Bound selected sources, concurrent calls, time, calls per provider, candidate
  count and total decoded bytes. Reject excess fan-out before dispatch. Stop
  reading on budget exhaustion and propagate cancellation. Start with one
  Slack page. Never crawl a provider to fill a window.
- Fuse authorized lists by reciprocal rank fusion. For each item sum
  `1 / (60 + rank)` across lists, using one-based ranks and at most one
  contribution per list. Use a stable source ID and item ID to break ties.
  Collapse duplicate hits only with a verified common identity within the same
  authority boundary. Preserve citations. This avoids comparing provider scores
  or embedding retrieved snippets.
- Return ordered hits and per-source outcomes with retrieval method when known,
  observation time, consistency, truncation and retry guidance. Distinguish
  `partial` (a selected source failed) from `truncated` (a budget or provider
  cap cut off results). Display both in grepaf and any assistant response.
  Have grepaf exit nonzero for partial execution so scripts can detect it.
  If all sources fail, return an error. Never turn denial into zero matches.
- Keep provider cursors inside the request. No durable result sessions or
  cross-provider snapshot. A narrower follow-up is a new search under current
  authority. Preserve existing indexed snapshot continuations unchanged.

## Slack adapter

The [Real-time Search guide](https://docs.slack.dev/apis/web-api/real-time-search-api/)
describes user-initiated searches from connected external applications and
from Slack. Qualify an eligible AI-enabled internal app first. Confirm the
intended CLI experience and distribution with Slack before external rollout.

- For external queries require individual user OAuth and verify the workspace
  and user. Begin with `search:read.public`. Request private conversation and
  file scopes only as needed and with the required consent. For in-Slack
  requests preserve the original invocation context, including Slack Connect
  restrictions. Never widen a channel search by treating it as an external one.
- Use [assistant.search.info](https://docs.slack.dev/reference/methods/assistant.search.info/)
  to check `is_ai_search_enabled`. A natural-language question sorted by
  relevance may use semantic retrieval on eligible plans. Support keyword
  retrieval when semantic search is unavailable and label that fallback.
  Report an explicit semantic-only request as unsupported if it cannot be
  guaranteed. Eligibility alone does not prove how Slack ranked a hit.
- Use [assistant.search.context](https://docs.slack.dev/reference/methods/assistant.search.context/)
  for messages, files and channels, channel/author/date filters, optional
  surrounding context and permalinks. Defer full thread expansion to a separate
  authorized interaction. Slack allows up to 20 results per page. Each page
  consumes quota. Honor per-user and workspace limits and `Retry-After`.
  Treat `page_limit_reached` as truncated even if `next_cursor` is empty.
- An in-Slack assistant can cite the decision record and thread for the same
  question. Deliver mixed-source answers privately to the verified requester.
  Withhold the answer if a private audience cannot be established. Keep private
  titles, links, snippets and inferred facts out of channel replies and unfurls.

### Data lifetime

Adopt request-only handling for Slack results. Follow the
[Slack API terms](https://slack.com/terms-of-service/api-updated), including the
Real-time Search provisions. Keep query text, hits, context, citations, derived
answers and result metadata in bounded memory for the immediate interaction.
Discard them on completion, error, timeout or cancellation. Disable response
caching and payload capture across proxies, logs, traces, analytics, model calls
and error reporting. Never stage, index, embed, train on or enqueue Slack hits.
Only use an answer generator when the data path and retention policy permit it.
Persist connection configuration and authorized credential references separately.
Operational counters can track request rates and error classes without content.

Existing [scheduled Slack ingestion](collaboration-sources.md) is a separate
deployment decision. Require explicit authorization for any persistent indexing,
including embeddings. Never fall back to it when live search fails.

## Qualification

1. Run a fake provider against the standalone service with no Cloud account.
   Verify deterministic fusion under reversed completion order, bounded memory,
   cancellation, hard page caps, duplicate citations and partial results.
2. Run the same contract against a managed deployment. Test two principals
   with different channel membership, a revoked grant during a request, tenant
   mismatch, an unsupported filter and a rate-limited source alongside Drive.
   Check that no query reaches an unselected provider.
3. Exercise old catalogs, mixed discovery across pages and exact-only grep.
   Confirm zero live calls on the exact path. Confirm publication and snapshot
   checks still reject stale indexed reads.
4. Seed synthetic markers in queries, hits and provider errors. Check durable
   stores, caches, logs and traces after success, failure and cancellation.
   Test private replies and restricted channel contexts before an internal
   Slack trial. External rollout and persistence need separate decisions.
