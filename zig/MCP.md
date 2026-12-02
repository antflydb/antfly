# Zig MCP Support

## Current State

This repo has a reusable MCP protocol core under `zig/lib/mcp`, plus Antfly-specific HTTP adapters in
`zig/pkg/antfly/src/api/protocol_adapters.zig`.

The implementation intentionally keeps the protocol library independent of Antfly OpenAPI/generated types. Antfly tools
are registered at the product layer and delegate back through existing HTTP/API paths so auth, permission checks,
request validation, table/query behavior, backup/restore behavior, and agent behavior stay centralized.

A2A and native bounded-agent behavior are documented in `A2A.md`. This file keeps only the MCP surface and the explicit
handoff points where MCP clients should call native agents or A2A skills.

## Architecture

The Zig protocol core owns JSON-RPC framing, MCP sessions, transport behavior, tool registration, result encoding, and
protocol test helpers. It has no dependency on Antfly OpenAPI or storage types. The Antfly adapter owns authentication,
permission filtering, product tool definitions, and delegation through the same application operations used by HTTP.
Substantial structured tool inputs are derived selectively from the public OpenAPI contract; simple and dynamic tool
schemas remain in the runtime registry.

Native memory uses a separate **`/memory/v1/mcp`** server. It advertises typed
`memory_<action>` tools generated from the native memory operation contracts,
while `/mcp/v1` keeps its database and extension tool catalog. The two servers
share protocol/authentication infrastructure and have separate session stores.
Each memory call delegates to the same native memory ingress used by REST;
credential projection, live grants, private provenance, retention, cancellation
and deadlines apply there. The memory endpoint selects memory API v1, independently
of the negotiated MCP protocol revision. See [MEMORY.md](MEMORY.md).

**`/memory/v1/mcp/agent`** serves the agent profile on the same session store:
`memory_brief`, `memory_recall`, `memory_observe`, `memory_correct`,
`memory_forget`, `memory_outcome`, `memory_get` and `memory_explain`, with
purpose-oriented descriptions. Mutating agent tools accept an omitted
`idempotency_key` and derive a content-addressed key from the tool arguments,
so an identical retry replays the first receipt. Grants are unchanged.

## Implemented

- `zig/lib/mcp`
  - JSON-RPC 2.0 request/response handling.
  - Dual-era protocol. Legacy (`2025-06-18`) clients use `initialize` and sessions. Stateless (`2026-07-28`)
    requests carry `io.modelcontextprotocol/protocolVersion` and `.../clientCapabilities` in `params._meta`,
    skip session enforcement, and send matching `MCP-Protocol-Version` and `Mcp-Method` headers.
    Named calls and resource reads also send `Mcp-Name`. `server/discover`, `ping`, `resultType`, `ttlMs`/`cacheScope` cache
    hints, and the `-32020`/`-32021`/`-32022` error codes follow that revision.
  - MCP `initialize`, `notifications/initialized`, `tools/list`, and `tools/call`.
  - Skills extension (`skills.zig`): `skills/list`, `skills/get`, `resources/list`, `resources/read` and an
    empty `resources/templates/list`. Skills are served at `skill://<path>/SKILL.md` with sha256 digests and
    sizes computed from the served bytes; SKILL.md frontmatter is rendered with JSON-quoted values.
  - Tasks extension (`tasks.zig`): tools may answer with a `CreateTaskResult`; a `TaskProvider` answers
    `tasks/get`, `tasks/update` and `tasks/cancel`. Completed task results obey the tool result budget.
    Tasks and input requests are never returned to a client that did not declare them (`-32021`).
  - Multi round-trip requests: tools may return `InputRequiredResult` with form `elicitation/create`
    requests; retries carry `inputResponses` and the echoed `requestState`. `request_state.zig` seals
    state with HMAC-SHA256 bound to principal, tool, a canonical argument digest, purpose and expiry.
  - Tool registry API with `Server`, `Tool`, `ToolHandler`, and `CallToolResult`.
  - Text content, structured JSON results, and tool error results.
  - Transport-shaped streamable HTTP helpers for POST responses and GET endpoint events.
  - In-memory MCP session store interface/implementation and initialize-time `Mcp-Session-Id` response headers.
  - Session-scoped SSE event IDs and `Last-Event-ID` cursor handling for streamable HTTP GET.
  - Line-oriented stdio dispatch helper for newline-framed JSON-RPC messages.
  - Standalone tests via `zig build lib-mcp-test`.
- Antfly HTTP routes
  - `GET /mcp/v1`
  - `POST /mcp/v1`
  - `DELETE /mcp/v1`
  - `GET /memory/v1/mcp`
  - `POST /memory/v1/mcp`
  - `DELETE /memory/v1/mcp`
  - `GET|POST|DELETE /memory/v1/mcp/agent`
- Trusted-principal auth
  - Antfly can accept `X-Antfly-Trusted-Principal: <token>` from a trusted upstream proxy when
    `ANTFLY_TRUSTED_PRINCIPAL_SECRET` and `ANTFLY_TRUSTED_PRINCIPAL_ISSUER` are both configured.
  - The secret and issuer are required together; startup fails with one set and not the other. The issuer constrains
    which tokens are accepted. Issuer names are provider-owned; Antfly
    only verifies the configured trust boundary and maps the token's permissions, row filters, and metadata into the
    normal authenticated identity model.
- Antfly MCP skills
  - `/mcp/v1` serves the built-in ARD skills (`antfly-query-builder`, `antfly-retrieval` with
    `references/hierarchy.md`, `antfly-research`, `antfly-schema-design`, `antfly-extension-management`) and
    visible extension skills, through `ard_catalog.visibleSkillsAlloc` so MCP and ARD apply the same
    grants. Skill markdown lives in `pkg/antfly/src/api/ard/skills/`. Extension endpoints serve only their
    extension's skills. The memory endpoints serve `antfly-memory`.
- Antfly MCP tasks
  - `retrieval` and `research` create durable agent jobs (`research_jobs.Store`, research and retrieval
    namespaces) and return tasks to task-capable clients. `retrieval` runs synchronously otherwise;
    `research` requires tasks and points other clients at the REST job API.
  - `restore` returns a task over the replicated restore job for task-capable clients.
  - Task ids are `<kind>:<job>`. Every node resolves them; see "Durable agent jobs" below.

## Durable Agent Jobs

Research and retrieval jobs run without a live request when Antfly can rebuild the owner's authority.

- **Delegation.** A job admitted with a database user (`basic:<user>`) or an API key (`api-key:<id>`)
  stores a `Delegation`: the credential's name, the user incarnation and
  the tables the request named. No secret is stored. With auth disabled the delegation names the
  auth-disabled service principal.
- **Live identity.** Every background pass rebuilds the identity from the user manager
  (`delegatedAgentIdentity`): live permissions, row filters, metadata and roles, with the same incarnation and
  credential checks restore jobs use. A deleted, expired or revoked key, or a user deleted and recreated
  under the same name, ends the job as `failed` with `last_error: "authorization_revoked"`. The agent
  query runner rejects any table outside the admitted list, so a later grant cannot widen the job.
- **Driver.** `scheduleAgentJobsOnce` runs on the session-maintenance tick and submits due delegated jobs
  to the backend runtime lane, with at most `max_background_agent_passes_per_tenant` (2) passes per tenant
  (attributed tenant, else owner) and 8 per node. Research passes run up to 10 checkpointed phases;
  retrieval runs once. A transient failure backs off exponentially from 5 seconds to 10 minutes and fails
  the job after 24 consecutive transient failures. Passes stop when the server closes.
- **Request-driven jobs.** Jobs admitted with an upstream trusted-principal token have no delegation,
  because Antfly cannot rebuild or revoke that identity. They advance while their owner polls
  (`tasks/get`) or advances them over REST, under a snapshot of that request's identity. Polls also
  start delegated jobs early. REST-created research jobs stay client-driven.
- **Replication and leadership.** In a cluster both stores are replicated through metadata Raft job state
  under `documents/agents:research:` and `documents/agents:retrieval:`, sharing the document runs'
  per-owner quota (16 active jobs), due-time index and expiry, with no new Raft command. Document
  scheduling skips these rows. The driver runs only on the metadata leader, after both stores are
  prepared for the current leadership term; every write is a compare-and-swap fenced by that term, so a
  deposed leader cannot publish a late pass. A poll can reclaim an old-term lease immediately.
  Without a poll, the due-time index offers the job when its recorded lease expires. Followers
  answer job and task reads with the retryable metadata-not-leader response. Results above one metadata
  value are stored as up to 16 base64 chunks of 256 KiB, verified by digest.
- **Expiry.** Expired agent rows (records and result chunks) are deleted while the leader sweeps the due
  index, with the `remove_job_state_if_matches` metadata command. It removes only inactive `documents/`
  rows whose hash still matches, so owner quotas never change, and it is admitted only once every metadata
  voter advertises `job_state_delete_version` (264). Until then the leader pushes the row's next
  maintenance check out by an hour instead of writing anything else. Retired document runs use the same
  command: after retention ends their artifacts are swept every minute, and once
  the two-hour quarantine ends the collector fences earlier uploads at the artifact store. An empty
  sweep can then remove the metadata row. Backends without upload fencing retain the marker and
  continue collecting. Runs that were never claimed have no uploads to fence.
- **Standalone.** A standalone node keeps both stores locally and always drives.
- Antfly MCP elicitation
  - `drop_table`, `drop_index` and `restore` ask form-eliciting clients to type the target name. The
    sealed `requestState` (10-minute expiry) binds the confirmation to principal, tool and arguments; a
    mismatch, decline or forged state changes nothing. Clients without elicitation keep the previous
    behavior.
- Antfly MCP tools
  - `create_table`
  - `drop_table`
  - `list_tables`
  - `describe_table`
  - `create_index`
  - `drop_index`
  - `list_indexes`
  - `describe_indexes`
  - `get_document`
  - `sample_documents`
  - `query`
  - `describe_query_request`
  - `describe_mcp_capabilities`
  - `backup`
  - `restore`
  - `batch`
  - `retrieval`
  - `research`

## MCP Query Request Design

MCP is the deterministic database control and retrieval surface. It should expose exact table/index/document/query
operations, schema/capability discovery, and raw request pass-through. It should not duplicate the agentic query
planner. Natural-language query planning belongs in native `/agents/query-builder` or the A2A `query-builder` skill,
which can inspect context, propose a query plan, and then call MCP `query` with either shorthand args or a raw
`queryRequest`.

The MCP `query` tool has two modes:

1. Shorthand mode, for common agent calls. This keeps the existing MCP-friendly arguments such as `fullTextSearch`,
   `fullTextSearchField`, `semanticSearch`, `fields`, `limit`, `orderBy`, `indexes`, and `filterPrefix`.
2. Raw QueryRequest mode, for the full Antfly query contract. Callers pass `queryRequest`, which is forwarded as the
   JSON body for `POST /tables/{tableName}/query`.

Example raw QueryRequest call:

```json
{
  "tableName": "montessori_copilot_ft",
  "queryRequest": {
    "full_text_search": {
      "match": "individual freedom personality development",
      "field": "content"
    },
    "fields": ["document_title", "page", "content"],
    "limit": 5
  }
}
```

The raw `queryRequest` path is intentionally generic. It can carry the OpenAPI `QueryRequest` fields such as `query`,
`full_text_search`, `filter_query`, `exclusion_query`, `semantic_search`, `embedding_template`, `indexes`,
`embeddings`, `fields`, `hierarchy`, `limit`, `offset`, `order_by`, `search_after`, `search_before`, `distance_under`,
`distance_over`, `search_effort`, `merge_config`, `count`, `profile`, `reranker`, `aggregations`, `graph_queries`,
`expand_strategy`, `document_renderer`, `pruner`, `join`, and `foreign_sources`.

Raw mode rules:

- `tableName` remains the MCP path/table selector.
- `queryRequest` must be a JSON object.
- `queryRequest` is mutually exclusive with shorthand query arguments. The adapter does not merge the two modes because
  precedence rules would otherwise drift from the REST/OpenAPI contract.
- `queryRequest.table` is rejected on table-scoped MCP calls. Use `tableName` instead.
- The raw object is validated by the same `/tables/{tableName}/query` path as direct REST calls.

For hierarchical document retrieval, `limit` controls top-level hits; it does not limit child values expanded from a
source document. Prefer direct matches when the records selected by an index are the evidence an agent needs:

```json
{
  "tableName": "document_search_import",
  "queryRequest": {
    "semantic_search": "How does Antfly index documents?",
    "indexes": ["document_vectors"],
    "hierarchy": {
      "ancestors": {
        "source": {"fields": ["title", "url"]}
      }
    },
    "fields": ["text"],
    "limit": 5
  }
}
```

When a caller needs source groups with matching descendants attached, use the independently bounded `group_by.matches`
projection:

```json
{
  "tableName": "document_search_import",
  "queryRequest": {
    "semantic_search": "How does Antfly index documents?",
    "indexes": ["document_vectors"],
    "fields": ["title", "url"],
    "hierarchy": {
      "group_by": {
        "level": "source",
        "matches": {"limit": 3, "fields": ["text"]}
      }
    },
    "limit": 5
  }
}
```

The presence of `hierarchy` selects the canonical contract. Without `group_by` or `children`, including for `hierarchy: {}`, Antfly
returns direct index matches; `ancestors` only adds projected context and never changes result cardinality.
`group_by.level` supports `source` and `unit`; its nested `matches` retain their actual `hierarchy.level`, so the response
is not tied to chunks. Every match or ancestor projection must specify `fields`; use an empty array when only hierarchy
identity is needed. Omitting `group_by.matches.limit` defaults it to three, and the server rejects values above 100 before
executing the query. Nested matches follow the effective query order and each group carries its best match score. Unit
groups are relevance-ranked and reject `order_by`, `search_after`, and `search_before`; use `hierarchy.children` for
sequential cursor-paginated unit traversal.

For source-level groups, an explicit top-level `fields` projection is required so grouping can never implicitly hydrate a
complete source document (including its stored `_chunks` array). Use `fields: []` when only source identity is needed. A
source ancestor projection would duplicate the grouping-level document and is rejected. A unit ancestor projection may be
combined with source grouping when nested matches need intermediate unit context.

Sequential browsing is a separate source-to-unit operation and includes blank or failed-extraction units that have no
searchable match:

```json
{
  "tableName": "document_search_import",
  "queryRequest": {
    "fields": ["unit_id", "unit_type", "text", "provenance.page_number", "provenance.page_label"],
    "hierarchy": {
      "children": {
        "parent": {"level": "source", "id": "doc:a"},
        "level": "unit"
      }
    },
    "order_by": [{"field": "_hierarchy.position"}],
    "limit": 20
  }
}
```

Antfly appends `_id` as the deterministic tie-breaker. Continue with the returned two-value `_sort` array as top-level
`search_after`. The opaque hierarchy position is bound
to the complete source hierarchy revision (all unit artifacts, generations, ordered unit keys, and unit fingerprints),
so Antfly rejects a cursor after any participating artifact changes instead of mixing units from different revisions.
Traversal uses this source-revision cursor directly on both directory and Lite storage; it does not create a retained
whole-table snapshot. Pass `_sort` as `search_after` without adding `remote_snapshot`. Ordinary sorted-search pagination
continues to require the retained snapshot token returned by its first page. Authorization is checked on every traversal request.
The public API reports a changed source revision as `409` with `error: "hierarchy_cursor_stale"` and
`action: "restart_hierarchy_traversal"`. Restart the request without `search_after`; retrying the same cursor cannot succeed.

The legacy hierarchy controls remain accepted for existing callers, but they cannot be mixed with `group_by` or
`ancestors`. They are intentionally omitted from MCP discovery so new integrations see only the canonical controls.
MCP callers should not request
`_chunks.*`, which expands the stored child array and can create an oversized response. Antfly returns an actionable tool error
instead of sending a serialized tool result larger than its MCP compatibility budget. The server default is 96 KiB,
including TextContent and structuredContent; deployments with known client limits can change
`mcp.max_tool_result_bytes` in the Antfly configuration, or set it to zero to disable the guard.
Nonzero budgets must be at least 512 bytes, which leaves room for the actionable overflow result itself.

The full OpenAPI schema is not inlined into every `tools/list` response because the schema is large and references
recursive query/reranker/graph/join definitions. The `query.queryRequest` input schema stays permissive with compact
top-level field guidance. Clients that need schema help can call `describe_query_request`, which returns a compact,
structured summary with examples and pointers to:

- `specs/openapi/antfly/metadata.yaml#/components/schemas/QueryRequest`
- `specs/openapi/antfly/query.yaml#/components/schemas/Query`

## MCP Introspection Tools

The MCP tool surface includes deterministic helpers so clients can discover table shape and build precise requests
without needing to scrape broad list responses:

- `describe_table` calls the existing table status route for one table, including schema, indexes, ranges, and storage
  status when available.
- `describe_indexes` calls the existing table index listing route for one table. It is intentionally an alias-shaped
  companion to `list_indexes` for clients that distinguish list and describe workflows.
- `sample_documents` calls the existing lookup/scan route with bounded `limit` and optional `from`, `to`,
  `inclusiveFrom`, and `fields` arguments. It is for schema/content inspection, not agentic retrieval planning.
- `describe_mcp_capabilities` returns MCP transport/session capabilities, deterministic tool categories, raw
  `queryRequest` support, shorthand query args, and native-agent query-builder handoff guidance.
- `backup` and `restore` require the same `connection` as their REST request contracts; `backup` also exposes the
  optional `format` selector.
- `batch` exposes the REST request capabilities as `inserts`, `deletes`, `transforms`, and `syncLevel`. The older
  `writes` spelling remains a compatibility alias for `inserts`, but the two cannot be combined.

These tools route through the same HTTP handlers as REST calls where possible. That keeps auth, permission checks,
validation, and error behavior aligned with the product API.

## Verification

- `zig build lib-mcp-test`
- `zig build antfly-api-mcp-auth-test` (includes stateless discovery, skills, confirmations and tasks)
- `zig build antfly-raft-transport-test`
- `zig build antfly-api-auth-test`
- `zig build root-test -- --test-filter "api http server serves fielded full-text search through mcp tools"`

The API auth test bucket includes HTTP-level coverage for MCP initialize. It also covers MCP session response headers
and MCP GET event-stream endpoint framing.

The standalone protocol tests also cover parse errors, invalid params, unknown MCP tools, and oversized tool results.

## Known Gaps

- MCP now creates server-side streamable HTTP sessions, returns `Mcp-Session-Id`/`Mcp-Protocol-Version` headers on
  initialize responses, validates inbound `Mcp-Session-Id` headers for streamable HTTP requests, and closes sessions
  via `DELETE /mcp/v1`. GET streams emit event IDs and honor `Last-Event-ID`, but historical event replay is not
  implemented yet.
- MCP has a line-oriented stdio JSON-RPC dispatcher in `zig/lib/mcp`; the product CLI does not yet expose a long-running
  stdio server mode.
- Stateless (`2026-07-28`) responses are always `application/json`; per-request SSE streams and
  `subscriptions/listen` / `notifications/tasks` are not implemented, so task clients poll.
- Jobs admitted with an upstream trusted-principal token (Antfly Cloud) still advance only while polled.
  Running them unattended needs the issuer to provide a refreshable, revocable delegation.
- Agent jobs created on a node-local store before an upgrade to replicated stores are not migrated.
- Leadership handoff is covered by store-level fencing tests over a term-fenced test backend, not by the
  metadata VOPR harness.
- The Antfly adapters now live in `protocol_adapters.zig`. MCP-specific adapter code can move to a dedicated module if
  the surface grows.
- Protocol structs are intentionally minimal. Dynamic `std.json.Value` remains the extension path for evolving MCP
  fields and tool payloads.
- Simple MCP schemas are generated from Antfly MCP tool descriptors. Compact schemas for hierarchy, backup, restore,
  and batch are generated from their canonical OpenAPI components by `scripts/generate_mcp_schema_fragments.py`.
  The generator resolves local references, removes verbose API-only annotations from complete tool inputs, applies
  the MCP camelCase argument overlay, and emits self-contained JSON Schema for Zig to embed at compile time.
- The raw `queryRequest` field deliberately uses a permissive top-level schema plus the `describe_query_request`
  helper to avoid inlining the full recursive OpenAPI query schema into every MCP `tools/list` response.

## Long-Term Direction

The current shape is the right foundation: protocol cores stay reusable, while Antfly-specific tools and skills are
registered outside the libraries.

The next durability improvements should be:

1. Add `subscriptions/listen` task notifications if polling cadence becomes a cost.
2. Add MCP historical event replay if clients need more than cursor-aware stream continuation.
3. Expose the `zig/lib/mcp` stdio dispatcher through a product CLI/server mode if local agent hosts need it.
4. Broaden adapter failure mapping and tool schema stability tests.
5. Extend OpenAPI-derived compact schema fragments selectively when another MCP tool has a substantial structured
   request; keep simple scalar tools and runtime permission filtering in the Zig registry.
