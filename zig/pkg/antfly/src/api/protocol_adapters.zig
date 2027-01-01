// Copyright 2026 Antfly, Inc.
// SPDX-License-Identifier: Apache-2.0
//
// Licensed under the Apache License, Version 2.0 (the "License");
// you may not use this file except in compliance with the License.
// You may obtain a copy of the License at
//
//     http://www.apache.org/licenses/LICENSE-2.0
//
// Unless required by applicable law or agreed to in writing, software
// distributed under the License is distributed on an "AS IS" BASIS,
// WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
// See the License for the specific language governing permissions and
// limitations under the License.

const std = @import("std");
const record_reader = @import("antfly-json").records;
const ant_json = @import("antfly-json");
const routes = @import("http_routes.zig");
const http_common = @import("../raft/transport/http_common.zig");
const contextual_operations = @import("contextual_operations.zig");
const extension_domain = @import("../extensions/mod.zig");
const wasmtime_runtime = extension_domain.wasmtime_runtime;
const usermgr = @import("../usermgr/mod.zig");
const mcp = @import("antfly_mcp");
const a2a = @import("antfly_a2a");

const max_mcp_sample_documents_limit: i64 = 100;
const mcp_tool_result_too_large_text = "Antfly produced more data than this MCP client can safely consume. Reduce limit and fields, avoid _chunks.*, or return direct matches with an explicit queryRequest.hierarchy object and bounded ancestor projections.";

const McpToolKind = enum {
    create_table,
    drop_table,
    list_tables,
    describe_table,
    create_index,
    drop_index,
    list_indexes,
    describe_indexes,
    get_document,
    sample_documents,
    query,
    describe_query_request,
    describe_mcp_capabilities,
    backup,
    restore,
    batch,
    retrieval,
    research,
};

const McpToolSpec = struct {
    kind: McpToolKind,
    name: []const u8,
    description: []const u8,
    permission: McpToolPermission,
    table_argument: ?[]const u8 = null,
    wildcard_table: bool = false,
    input_schema_json: ?[]const u8 = null,
    fields: []const McpToolFieldSpec = &.{},
};

const McpToolPermission = enum {
    none,
    read,
    write,
    curator,
    admin,
};

const McpToolFieldType = enum {
    string,
    integer,
    boolean,
    array,
    object,
};

const McpToolFieldSpec = struct {
    name: []const u8,
    schema_type: McpToolFieldType,
    required: bool = false,
    description: ?[]const u8 = null,
    default_json: ?[]const u8 = null,
    items_json: ?[]const u8 = null,
    schema_json: ?[]const u8 = null,
};

const query_input_schema_json = @embedFile("generated/mcp_query_input_schema.json");
const backup_input_schema_json = @embedFile("generated/mcp_backup_input_schema.json");
const restore_input_schema_json = @embedFile("generated/mcp_restore_input_schema.json");
const batch_input_schema_json = @embedFile("generated/mcp_batch_input_schema.json");

const agent_queries_schema_json =
    \\{"type":"array","description":"Retrieval queries in QueryRequest shape. Each needs a table; add retrievers (text or semantic), fields and limit as for the query tool.","items":{"type":"object","properties":{"table":{"type":"string"}},"required":["table"]}}
;

const retrieval_input_schema_json =
    \\{"type":"object","properties":{"query":{"type":"string","description":"The user's question, verbatim."},"tableName":{"type":"string","description":"Shorthand for one full-text query against this table. Ignored when queries is set."},"limit":{"type":"integer","minimum":1,"maximum":50,"default":5,"description":"Hits for the tableName shorthand."},"queries":
++ agent_queries_schema_json ++
    \\,"steps":{"type":"object","description":"Native retrieval steps, for example generation with a generator or chain. Without a generation step the result is ranked evidence."},"max_internal_iterations":{"type":"integer","minimum":1}},"required":["query"]}
;

const research_input_schema_json =
    \\{"type":"object","properties":{"query":{"type":"string","description":"The research question."},"tableName":{"type":"string","description":"Shorthand for researching one table. Ignored when queries is set."},"queries":
++ agent_queries_schema_json ++
    \\,"generator":{"type":"object","description":"Generator for every phase. Reference credentials through connections, the secret store or the environment; inline API keys are rejected."},"chain":{"type":"array","items":{"type":"object"}},"steps":{"type":"object","description":"Per-phase generators for plan, research and write."},"budget":{"type":"object","description":"Limits on phases, queries and tokens."},"tools":{"description":"Agent tools such as web search, when the deployment enables them."},"agent_knowledge":{"description":"Background knowledge for the researcher."}},"required":["query"]}
;

const research_requires_tasks_text = "research runs as a durable MCP task. Use a client that declares the io.modelcontextprotocol/tasks extension (MCP 2026-07-28), or the REST job API: POST /db/v1/agents/research/jobs, then POST /db/v1/agents/research/jobs/{id}/advance until the job is terminal.";

const mcp_server_instructions =
    \\Antfly database tools. Load the antfly-* skills for workflows: antfly-query-builder before writing queries,
    \\antfly-retrieval for retrieval and hierarchical documents, antfly-research for long investigations. The
    \\retrieval and research tools run Antfly's native agents and return MCP tasks when the client supports them.
    \\Destructive tools ask the user to confirm when the client supports form elicitation.
;

const query_request_description_json =
    \\{
    \\  "openapi_schema": "specs/openapi/antfly/metadata.yaml#/components/schemas/QueryRequest",
    \\  "query_ast_schema": "specs/openapi/antfly/query.yaml#/components/schemas/Query",
    \\  "mcp_usage": {
    \\    "tool": "query",
    \\    "path_table_argument": "tableName",
    \\    "raw_body_argument": "queryRequest",
    \\    "rules": [
    \\      "queryRequest is forwarded as the POST /tables/{tableName}/query body; a null table member is normalized to omission because tableName owns the path-scoped table.",
    \\      "queryRequest is mutually exclusive with shorthand query arguments such as fullTextSearch, fullTextIndex, semanticSearch, fields, limit, orderBy, indexes, and filterPrefix.",
    \\      "A non-null queryRequest.table is rejected because tableName selects the table-scoped route; null is treated as absent.",
    \\      "Use describe_query_request for this compact schema instead of relying on tools/list to inline the full recursive OpenAPI schema.",
    \\      "For hierarchical documents, the presence of hierarchy selects direct matches unless group_by is present; ancestors only controls projected context.",
    \\      "Use hierarchy.group_by.field=_hierarchy.source or _hierarchy.unit with bounded group_by.matches for grouped relevance results; nested matches default to three, cannot exceed 100, and top-level limit does not bound them.",
    \\      "Read a source's units in order by filtering on _hierarchy.parent and _hierarchy.level and ordering by _hierarchy.position ascending; paginate with the returned two-value _sort/search_after cursor. hierarchy.children is the older spelling.",
    \\      "retrievers names ranked sources (text, semantic, graph_metric, traverse); fusion combines them with weights keyed by retriever name; query beside retrievers only filters.",
    \\      "Hierarchy child cursors are bound to the extraction revision and are rejected when stale.",
    \\      "Aggregations on hierarchy.group_by queries operate on the complete top-level group set; nested matches are evidence and are not aggregation rows.",
    \\      "For source groups, project source fields with top-level fields; hierarchy.ancestors.source is rejected because it would duplicate the grouping-level document.",
    \\      "Never request _chunks.* through MCP because it can expand every child stored on a matched source.",
    \\      "Structured query.geo_bbox accepts field, min_lat, min_lon, max_lat, and max_lon; min_lon greater than max_lon represents an antimeridian-wrapped box."
    \\    ]
    \\  },
    \\  "top_level_fields": ["query", "retrievers", "fusion", "rerank", "computed", "post_filter", "graph", "execution", "full_text_search", "full_text_index", "semantic_search", "embedding_template", "indexes", "filter_prefix", "filter_query", "exclusion_query", "aggregations", "embeddings", "search_effort", "fields", "hierarchy", "limit", "offset", "timeout_ms", "order_by", "search_after", "search_before", "distance_under", "distance_over", "index_distance_bounds", "merge_config", "count", "profile", "reranker", "graph_queries", "pruner", "join", "foreign_sources"],
    \\  "examples": {
    \\    "fielded_full_text": {"retrievers":{"text":{"text":{"query":{"match":{"field":"body","text":"hello"}}}}},"fields":["title","body"],"limit":5,"execution":{"timeout_ms":5000}},
    \\    "match_retrieval": {"retrievers":{"meaning":{"semantic":{"index":"document_vectors","text":"How does Antfly index documents?"}}},"hierarchy":{"ancestors":{"source":{"fields":["title","url"]}}},"fields":["text"],"limit":5},
    \\    "source_with_matches": {"retrievers":{"meaning":{"semantic":{"index":"document_vectors","text":"Antfly indexing"}}},"hierarchy":{"group_by":{"field":"_hierarchy.source","matches":{"limit":3,"fields":["text"]}}},"fields":["title","url"],"limit":5},
    \\    "unit_with_matches": {"retrievers":{"meaning":{"semantic":{"index":"document_vectors","text":"Antfly indexing"}}},"hierarchy":{"group_by":{"field":"_hierarchy.unit","matches":{"limit":3,"fields":["text"]}}},"fields":["unit_id","unit_type","provenance.page_number"],"limit":5},
    \\    "browse_units": {"fields":["unit_id","unit_type","text","provenance.page_number","provenance.page_label"],"query":{"bool":{"filter":[{"term":{"field":"_hierarchy.parent","value":"doc:a"}},{"term":{"field":"_hierarchy.level","value":"unit"}}]}},"order_by":[{"field":"_hierarchy.position"}],"limit":20},
    \\    "hybrid": {"retrievers":{"keywords":{"text":{"query":{"match":{"field":"body","text":"raft"}}}},"meaning":{"semantic":{"index":"body_embedding","text":"raft snapshot architecture"}}},"fusion":{"method":"rrf"},"fields":["title","body"],"limit":20,"execution":{"profile":true}},
    \\    "filtered": {"query":{"bool":{"must":[{"match":{"field":"body","text":"computer"}}],"filter":[{"term":{"path":"/tenant","value":"acme"}}]}},"fields":["title","url"],"limit":10},
    \\    "geo_bbox_filter": {"query":{"geo_bbox":{"field":"location","min_lat":-1,"min_lon":179.5,"max_lat":1,"max_lon":-179.5}},"limit":10}
    \\  }
    \\}
;

const mcp_capabilities_description_json =
    \\{"protocol":"mcp","protocol_version":"2025-06-18","protocol_versions":["2026-07-28","2025-06-18"],"stateless_protocol_version":"2026-07-28","transport":"streamable_http","endpoint":"/mcp/v1","sessions":{"initialize_returns_session_id":true,"delete_closes_session":true,"last_event_id_cursor_supported":true,"historical_replay":false,"stateless_requests_ignore_sessions":true},"extensions":{"io.modelcontextprotocol/skills":{"skills":"built-in antfly-* skills and visible extension skills, served as skill:// resources"},"io.modelcontextprotocol/tasks":{"tools":["retrieval","research","restore"],"driver":"jobs admitted with a database user or API key run in the background on the metadata leader under that credential's live grants, limited to the admitted tables; jobs admitted with an upstream token advance while polled"}},"elicitation":{"form":["drop_table","drop_index","restore"]},"agents":{"retrieval":"durable retrieval job; task when supported, otherwise synchronous","research":"durable research job; requires the tasks extension"},"query_builder":"Use the A2A query-builder skill for agentic natural-language query planning. MCP stays focused on deterministic database tools and raw QueryRequest execution.","tools":{"deterministic":["list_tables","describe_table","list_indexes","describe_indexes","get_document","sample_documents","query","describe_query_request"],"write":["create_table","drop_table","create_index","drop_index","batch","backup","restore"],"schema_helpers":["describe_query_request","describe_mcp_capabilities"]},"query":{"raw_query_request":true,"raw_query_request_argument":"queryRequest","shorthand_arguments":["fullTextSearch","fullTextSearchField","fullTextIndex","semanticSearch","fields","limit","orderBy","indexes","filterPrefix"],"raw_mode_exclusive":true}}
;

const mcp_tool_specs = [_]McpToolSpec{
    .{
        .kind = .create_table,
        .name = "create_table",
        .description = "Create an Antfly table",
        .permission = .admin,
        .table_argument = "tableName",
        .fields = &.{
            .{ .name = "tableName", .schema_type = .string, .required = true },
            // The runtime default is topology-aware: one for standalone and
            // three for distributed deployments.
            .{ .name = "numShards", .schema_type = .integer },
            .{ .name = "key", .schema_type = .string },
            .{ .name = "fields", .schema_type = .string, .description = "JSON object defining field types" },
        },
    },
    .{
        .kind = .drop_table,
        .name = "drop_table",
        .description = "Drop an Antfly table",
        .permission = .admin,
        .table_argument = "tableName",
        .fields = &.{.{ .name = "tableName", .schema_type = .string, .required = true }},
    },
    .{ .kind = .list_tables, .name = "list_tables", .description = "List Antfly tables", .permission = .read, .wildcard_table = true },
    .{
        .kind = .describe_table,
        .name = "describe_table",
        .description = "Describe an Antfly table, including schema, indexes, ranges, and storage status when available",
        .permission = .read,
        .table_argument = "tableName",
        .fields = &.{.{ .name = "tableName", .schema_type = .string, .required = true }},
    },
    .{
        .kind = .create_index,
        .name = "create_index",
        .description = "Create an Antfly index",
        .permission = .admin,
        .table_argument = "tableName",
        .fields = &.{
            .{ .name = "tableName", .schema_type = .string, .required = true },
            .{ .name = "indexName", .schema_type = .string, .required = true },
            .{ .name = "field", .schema_type = .string },
            .{ .name = "template", .schema_type = .string },
            .{ .name = "dimension", .schema_type = .integer },
            .{ .name = "embedder", .schema_type = .string },
            .{ .name = "summarizer", .schema_type = .string },
        },
    },
    .{
        .kind = .drop_index,
        .name = "drop_index",
        .description = "Drop an Antfly index",
        .permission = .admin,
        .table_argument = "tableName",
        .fields = &.{
            .{ .name = "tableName", .schema_type = .string, .required = true },
            .{ .name = "indexName", .schema_type = .string, .required = true },
        },
    },
    .{
        .kind = .list_indexes,
        .name = "list_indexes",
        .description = "List indexes for an Antfly table",
        .permission = .read,
        .table_argument = "tableName",
        .fields = &.{.{ .name = "tableName", .schema_type = .string, .required = true }},
    },
    .{
        .kind = .describe_indexes,
        .name = "describe_indexes",
        .description = "Describe indexes for an Antfly table",
        .permission = .read,
        .table_argument = "tableName",
        .fields = &.{.{ .name = "tableName", .schema_type = .string, .required = true }},
    },
    .{
        .kind = .get_document,
        .name = "get_document",
        .description = "Get an Antfly document by key",
        .permission = .read,
        .table_argument = "tableName",
        .fields = &.{
            .{ .name = "tableName", .schema_type = .string, .required = true },
            .{ .name = "key", .schema_type = .string, .required = true },
            .{ .name = "fields", .schema_type = .array, .items_json = "{\"type\":\"string\"}" },
        },
    },
    .{
        .kind = .sample_documents,
        .name = "sample_documents",
        .description = "Return a bounded JSON document sample from a table using the table lookup/scan route",
        .permission = .read,
        .table_argument = "tableName",
        .fields = &.{
            .{ .name = "tableName", .schema_type = .string, .required = true },
            .{ .name = "limit", .schema_type = .integer, .schema_json = "{\"type\":\"integer\",\"minimum\":1,\"maximum\":100,\"default\":5}" },
            .{ .name = "from", .schema_type = .string },
            .{ .name = "to", .schema_type = .string },
            .{ .name = "inclusiveFrom", .schema_type = .boolean, .description = "Set to true to include the from key." },
            .{ .name = "fields", .schema_type = .array, .items_json = "{\"type\":\"string\"}" },
        },
    },
    .{
        .kind = .query,
        .name = "query",
        .description = "Run an Antfly table query. For hierarchical documents, retrieve focused direct matches with explicit fields and projected ancestors; never expand _chunks.* through MCP.",
        .permission = .read,
        .table_argument = "tableName",
        .input_schema_json = query_input_schema_json,
    },
    .{
        .kind = .describe_query_request,
        .name = "describe_query_request",
        .description = "Return compact guidance for the raw Antfly QueryRequest accepted by query.queryRequest",
        .permission = .none,
    },
    .{
        .kind = .describe_mcp_capabilities,
        .name = "describe_mcp_capabilities",
        .description = "Describe Antfly MCP capabilities, deterministic tools, and A2A query-builder handoff guidance",
        .permission = .none,
    },
    .{
        .kind = .backup,
        .name = "backup",
        .description = "Backup an Antfly table",
        .permission = .admin,
        .table_argument = "tableName",
        .input_schema_json = backup_input_schema_json,
    },
    .{
        .kind = .restore,
        .name = "restore",
        .description = "Restore an Antfly table",
        .permission = .admin,
        .table_argument = "tableName",
        .input_schema_json = restore_input_schema_json,
    },
    .{
        .kind = .batch,
        .name = "batch",
        .description = "Insert, delete, or atomically transform documents in an Antfly table",
        .permission = .write,
        .table_argument = "tableName",
        .input_schema_json = batch_input_schema_json,
    },
    .{
        .kind = .retrieval,
        .name = "retrieval",
        .description = "Run Antfly's retrieval agent over one or more tables and optionally generate a cited answer. Runs as a durable MCP task when the client supports tasks; otherwise returns the result directly.",
        // Visibility only. Every table in the request is authorized when the
        // job is created and again on every query the agent runs.
        .permission = .read,
        .wildcard_table = true,
        .input_schema_json = retrieval_input_schema_json,
    },
    .{
        .kind = .research,
        .name = "research",
        .description = "Run Antfly's research agent: plan, research tables (and the web when enabled) and write a cited report. Runs as a durable MCP task and requires the MCP tasks extension; poll the task while it works.",
        .permission = .read,
        .wildcard_table = true,
        .input_schema_json = research_input_schema_json,
    },
};

const ExtensionMcpTool = struct {
    member: *const extension_domain.ExtensionMember,
    description: []u8,
    input_schema_json: []u8,
    handler: []u8,
    required_capabilities: []extension_domain.Capability = &.{},
    runtime_binding: ?ExtensionRuntimeBinding = null,

    pub fn deinit(self: ExtensionMcpTool, alloc: std.mem.Allocator) void {
        alloc.free(self.description);
        alloc.free(self.input_schema_json);
        alloc.free(self.handler);
        freeExtensionCapabilities(alloc, self.required_capabilities);
        if (self.runtime_binding) |binding| binding.deinit(alloc);
    }
};

const ExtensionRuntimeBinding = struct {
    package_name: []u8,
    package_version: []u8,
    package_digest: []u8,
    runtime_name: []u8,
    artifact: []u8,
    entrypoint: []u8,

    pub fn deinit(self: ExtensionRuntimeBinding, alloc: std.mem.Allocator) void {
        alloc.free(self.package_name);
        alloc.free(self.package_version);
        alloc.free(self.package_digest);
        alloc.free(self.runtime_name);
        alloc.free(self.artifact);
        alloc.free(self.entrypoint);
    }

    fn runtime(self: ExtensionRuntimeBinding) wasmtime_runtime.RuntimeBinding {
        return .{
            .package_name = self.package_name,
            .package_version = self.package_version,
            .package_digest = self.package_digest,
            .runtime_name = self.runtime_name,
            .artifact = self.artifact,
            .entrypoint = self.entrypoint,
        };
    }
};

pub const McpRequest = struct {
    // The synchronous transport reports which authenticated requests
    // actually executed reads. Do not classify by untrusted method headers.
    read_reply: ?*bool = null,
    method: contextual_operations.Method,
    endpoint_path: []const u8,
    context: @import("antfly_local_sources").api_operation.RequestContext = .{},
    authorization: ?[]const u8 = null,
    trusted_principal: ?[]const u8 = null,
    session_id: ?[]const u8 = null,
    last_event_id: ?[]const u8 = null,
    /// `MCP-Protocol-Version`, required on stateless (2026-07-28) POSTs.
    protocol_version: ?[]const u8 = null,
    mcp_method: ?[]const u8 = null,
    mcp_name: ?[]const u8 = null,
    body: []const u8 = "",
};

pub fn executeMcpRequest(server_ptr: anytype, request: McpRequest, authenticated_identity: anytype) !contextual_operations.OwnedResponse {
    return try executeMcpRequestFiltered(server_ptr, request, authenticated_identity, null);
}

pub fn executeExtensionMcpRequest(server_ptr: anytype, request: McpRequest, authenticated_identity: anytype, extension_name: []const u8) !contextual_operations.OwnedResponse {
    return try executeMcpRequestFiltered(server_ptr, request, authenticated_identity, extension_name);
}

fn executeMcpRequestFiltered(server_ptr: anytype, request: McpRequest, authenticated_identity: anytype, extension_name_filter: ?[]const u8) !contextual_operations.OwnedResponse {
    const Server = @TypeOf(server_ptr);
    const ToolContext = struct {
        server: Server,
        read_reply: ?*bool,
        authenticated_identity: @TypeOf(authenticated_identity),
        permissions: ?[]const usermgr.Permission,
        spec: McpToolSpec,

        fn handler(ctx: *@This()) mcp.ToolHandler {
            return .{ .ptr = ctx, .call_fn = call, .call_with_context_fn = callWithContext };
        }

        fn callWithContext(ptr: *anyopaque, alloc: std.mem.Allocator, args: std.json.Value, context: mcp.CallContext) !mcp.ToolOutcome {
            const ctx: *@This() = @ptrCast(@alignCast(ptr));
            if (ctx.spec.permission == .read) if (ctx.read_reply) |out| {
                out.* = true;
            };
            if (!mcpToolInvocationAllowed(ctx.spec, args, ctx.permissions)) {
                return .{ .complete = try mcpError(alloc, "permission denied") };
            }
            switch (ctx.spec.kind) {
                .drop_table, .drop_index, .restore => if (try confirmDestructiveTool(ctx.server, alloc, ctx.spec, args, context, ctx.authenticated_identity)) |outcome| return outcome,
                .retrieval => return try runAgentJobTool(ctx.server, alloc, .retrieval, args, context, ctx.authenticated_identity),
                .research => return try runAgentJobTool(ctx.server, alloc, .research, args, context, ctx.authenticated_identity),
                else => {},
            }
            const result = try call(ptr, alloc, args);
            if (ctx.spec.kind == .restore and context.canCreateTasks() and !result.is_error) {
                if (try restoreTaskFromView(ctx.server, alloc, result.structured)) |task| return .{ .task = task };
            }
            return .{ .complete = result };
        }

        fn call(ptr: *anyopaque, alloc: std.mem.Allocator, args: std.json.Value) !mcp.CallToolResult {
            const ctx: *@This() = @ptrCast(@alignCast(ptr));
            if (ctx.spec.permission == .read) if (ctx.read_reply) |out| {
                out.* = true;
            };
            if (!mcpToolInvocationAllowed(ctx.spec, args, ctx.permissions)) {
                return mcpError(alloc, "permission denied");
            }
            return switch (ctx.spec.kind) {
                .create_table => try ctx.createTable(alloc, args),
                .drop_table => try ctx.tableOperation(alloc, args, "tableName", .drop_table),
                .list_tables => try ctx.executeOperation(alloc, .list_tables),
                .describe_table => try ctx.tableOperation(alloc, args, "tableName", .describe_table),
                .create_index => try ctx.createIndex(alloc, args),
                .drop_index => try ctx.indexRoute(alloc, args, .DELETE, ""),
                .list_indexes => try ctx.listIndexes(alloc, args),
                .describe_indexes => try ctx.listIndexes(alloc, args),
                .get_document => try ctx.getDocument(alloc, args),
                .sample_documents => try ctx.sampleDocuments(alloc, args),
                .query => try ctx.query(alloc, args),
                .describe_query_request => try ctx.describeQueryRequest(alloc),
                .describe_mcp_capabilities => try ctx.describeMcpCapabilities(alloc),
                .backup => try ctx.backupRestore(alloc, args, "backup"),
                .restore => try ctx.backupRestore(alloc, args, "restore"),
                .batch => try ctx.batch(alloc, args),
                // Context-aware only: callWithContext handles them.
                .retrieval, .research => try mcpError(alloc, "this tool requires an MCP request context"),
            };
        }

        pub fn createTable(ctx: *@This(), alloc: std.mem.Allocator, args: std.json.Value) !mcp.CallToolResult {
            const table_name = mcpTableNameAlloc(alloc, args, "tableName") catch return mcpError(alloc, "invalid table target");
            defer alloc.free(table_name);
            var body = std.json.ObjectMap.empty;
            const default_shards: i64 = if (ctx.server.cfg.deployment_mode.isStandalone()) 1 else 3;
            try body.put(alloc, "num_shards", .{ .integer = (try jsonIntArg(alloc, args, "numShards")) orelse default_shards });
            if (jsonStringArg(args, "fields")) |fields_json| {
                if (fields_json.len != 0) {
                    const fields = ant_json.parseFromSliceLeaky(ant_json.Value, alloc, fields_json, .{}) catch return mcpError(alloc, "invalid fields JSON");
                    try body.put(alloc, "schema", fields);
                }
            }
            if (jsonStringArg(args, "key")) |key| {
                if (key.len != 0) try body.put(alloc, "key", .{ .string = key });
            }
            const body_json = try stringifyJsonValue(alloc, .{ .object = body });
            return try ctx.executeOperation(alloc, .{ .create_table = .{ .table_name = table_name, .body = body_json } });
        }

        pub fn createIndex(ctx: *@This(), alloc: std.mem.Allocator, args: std.json.Value) !mcp.CallToolResult {
            const table_name = mcpTableNameAlloc(alloc, args, "tableName") catch return mcpError(alloc, "invalid table target");
            defer alloc.free(table_name);
            const index_name = jsonStringArg(args, "indexName") orelse return mcpError(alloc, "missing indexName");
            var body = std.json.ObjectMap.empty;
            try body.put(alloc, "name", .{ .string = index_name });
            try body.put(alloc, "type", .{ .string = "embeddings" });
            if (try jsonIntArg(alloc, args, "dimension")) |dimension| try body.put(alloc, "dimension", .{ .integer = dimension });
            if (jsonStringArg(args, "field")) |field| if (field.len != 0) try body.put(alloc, "field", .{ .string = field });
            if (jsonStringArg(args, "template")) |template| if (template.len != 0) try body.put(alloc, "template", .{ .string = template });
            if (jsonStringArg(args, "embedder")) |embedder_json| {
                if (embedder_json.len != 0) try body.put(alloc, "embedder", ant_json.parseFromSliceLeaky(ant_json.Value, alloc, embedder_json, .{}) catch return mcpError(alloc, "invalid embedder JSON"));
            }
            if (jsonStringArg(args, "summarizer")) |summarizer_json| {
                if (summarizer_json.len != 0) try body.put(alloc, "summarizer", ant_json.parseFromSliceLeaky(ant_json.Value, alloc, summarizer_json, .{}) catch return mcpError(alloc, "invalid summarizer JSON"));
            }
            return try ctx.executeOperation(alloc, .{ .create_index = .{
                .table_name = table_name,
                .index_name = index_name,
                .body = try stringifyJsonValue(alloc, .{ .object = body }),
            } });
        }

        pub fn listIndexes(ctx: *@This(), alloc: std.mem.Allocator, args: std.json.Value) !mcp.CallToolResult {
            const table_name = mcpTableNameAlloc(alloc, args, "tableName") catch return mcpError(alloc, "invalid table target");
            defer alloc.free(table_name);
            const result = try ctx.executeOperation(alloc, .{ .list_indexes = .{ .table_name = table_name } });
            if (result.structured) |structured| {
                if (structured == .array) {
                    var wrapped = std.json.ObjectMap.empty;
                    try wrapped.put(alloc, "indexes", structured);
                    return try mcp.jsonToolResultAlloc(alloc, .{ .object = wrapped });
                }
            }
            return result;
        }

        fn getDocument(ctx: *@This(), alloc: std.mem.Allocator, args: std.json.Value) !mcp.CallToolResult {
            const table_name = mcpTableNameAlloc(alloc, args, "tableName") catch return mcpError(alloc, "invalid table target");
            defer alloc.free(table_name);
            const key = jsonStringArg(args, "key") orelse return mcpError(alloc, "missing key");
            var fields_csv = std.ArrayListUnmanaged(u8).empty;
            defer fields_csv.deinit(alloc);
            if (jsonValueArg(args, "fields")) |fields| {
                if (fields != .array) return mcpError(alloc, "fields must be an array");
                if (fields.array.items.len > 0) {
                    for (fields.array.items, 0..) |field, i| {
                        if (field != .string) return mcpError(alloc, "fields must contain strings");
                        if (i != 0) try fields_csv.append(alloc, ',');
                        try fields_csv.appendSlice(alloc, field.string);
                    }
                }
            }
            return try ctx.executeOperation(alloc, .{ .get_document = .{
                .table_name = table_name,
                .key = key,
                .fields = if (fields_csv.items.len > 0) fields_csv.items else null,
            } });
        }

        fn sampleDocuments(ctx: *@This(), alloc: std.mem.Allocator, args: std.json.Value) !mcp.CallToolResult {
            const table_name = mcpTableNameAlloc(alloc, args, "tableName") catch return mcpError(alloc, "invalid table target");
            defer alloc.free(table_name);
            const limit = (try jsonIntArg(alloc, args, "limit")) orelse 5;
            if (limit <= 0) return mcpError(alloc, "limit must be greater than 0");
            if (limit > max_mcp_sample_documents_limit) return mcpError(alloc, "limit exceeds maximum sample size");
            var body = std.json.ObjectMap.empty;
            try body.put(alloc, "limit", .{ .integer = limit });
            if (jsonStringArg(args, "from")) |from| if (from.len != 0) try body.put(alloc, "from", .{ .string = from });
            if (jsonStringArg(args, "to")) |to| if (to.len != 0) try body.put(alloc, "to", .{ .string = to });
            if (jsonBoolArg(args, "inclusiveFrom")) |inclusive| try body.put(alloc, "inclusive_from", .{ .bool = inclusive });
            if (jsonValueArg(args, "fields")) |fields| try body.put(alloc, "fields", fields);
            return try ctx.executeOperation(alloc, .{ .sample_documents = .{
                .table_name = table_name,
                .body = try stringifyJsonValue(alloc, .{ .object = body }),
            } });
        }

        fn indexRoute(ctx: *@This(), alloc: std.mem.Allocator, args: std.json.Value, method: http_common.Method, body: []const u8) !mcp.CallToolResult {
            const table_name = mcpTableNameAlloc(alloc, args, "tableName") catch return mcpError(alloc, "invalid table target");
            defer alloc.free(table_name);
            const index_name = jsonStringArg(args, "indexName") orelse return mcpError(alloc, "missing indexName");
            _ = body;
            if (method != .DELETE) return error.UnsupportedMethod;
            return try ctx.executeOperation(alloc, .{ .drop_index = .{ .table_name = table_name, .index_name = index_name } });
        }

        fn query(ctx: *@This(), alloc: std.mem.Allocator, args: std.json.Value) !mcp.CallToolResult {
            const table_name = mcpTableNameAlloc(alloc, args, "tableName") catch return mcpError(alloc, "invalid table target");
            defer alloc.free(table_name);
            if (jsonValueArg(args, "queryRequest")) |query_request| {
                if (query_request != .object) return mcpError(alloc, "queryRequest must be an object");
                if (hasNonRawQueryArg(args)) return mcpError(alloc, "queryRequest cannot be combined with shorthand query arguments");
                var normalized_request = query_request;
                if (query_request.object.get("table")) |table| {
                    if (table != .null) return mcpError(alloc, "queryRequest.table is not allowed; use tableName");
                    // Some generated MCP clients materialize absent optional
                    // members as null. The table-scoped HTTP contract is
                    // canonical and non-nullable, so normalize this one path
                    // selector to omission at the MCP adapter boundary.
                    _ = normalized_request.object.swapRemove("table");
                }

                return try ctx.executeOperation(alloc, .{ .query = .{
                    .table_name = table_name,
                    .body = try stringifyJsonValue(alloc, normalized_request),
                } });
            }

            var body = std.json.ObjectMap.empty;
            putFullTextSearchArg(alloc, &body, args) catch return mcpError(alloc, "invalid fullTextSearch");
            if (jsonStringArg(args, "fullTextIndex")) |index_name| {
                if (index_name.len == 0) return mcpError(alloc, "fullTextIndex must not be empty");
                if (!body.contains("full_text_search")) return mcpError(alloc, "fullTextIndex requires fullTextSearch");
                try body.put(alloc, "full_text_index", .{ .string = index_name });
            }
            if (jsonStringArg(args, "semanticSearch")) |semantic| if (semantic.len != 0) try body.put(alloc, "semantic_search", .{ .string = semantic });
            if (jsonValueArg(args, "fields")) |fields| try body.put(alloc, "fields", fields);
            if (jsonValueArg(args, "orderBy")) |order_by| try body.put(alloc, "order_by", order_by);
            if (jsonValueArg(args, "indexes")) |indexes| try body.put(alloc, "indexes", indexes);
            if (jsonStringArg(args, "filterPrefix")) |prefix| if (prefix.len != 0) try body.put(alloc, "filter_prefix", .{ .string = prefix });
            try body.put(alloc, "limit", .{ .integer = (try jsonIntArg(alloc, args, "limit")) orelse 10 });
            return try ctx.executeOperation(alloc, .{ .query = .{
                .table_name = table_name,
                .body = try stringifyJsonValue(alloc, .{ .object = body }),
            } });
        }

        fn describeQueryRequest(_: *@This(), alloc: std.mem.Allocator) !mcp.CallToolResult {
            const structured = try ant_json.parseFromSliceLeaky(ant_json.Value, alloc, query_request_description_json, .{});
            return try mcp.jsonToolResultAlloc(alloc, structured);
        }

        fn describeMcpCapabilities(_: *@This(), alloc: std.mem.Allocator) !mcp.CallToolResult {
            const structured = try ant_json.parseFromSliceLeaky(ant_json.Value, alloc, mcp_capabilities_description_json, .{});
            return try mcp.jsonToolResultAlloc(alloc, structured);
        }

        fn backupRestore(ctx: *@This(), alloc: std.mem.Allocator, args: std.json.Value, operation: []const u8) !mcp.CallToolResult {
            const table_name = mcpTableNameAlloc(alloc, args, "tableName") catch return mcpError(alloc, "invalid table target");
            defer alloc.free(table_name);
            const backup_id = jsonStringArg(args, "backupId") orelse return mcpError(alloc, "missing backupId");
            const location = jsonStringArg(args, "location") orelse return mcpError(alloc, "missing location");
            const connection = jsonStringArg(args, "connection") orelse return mcpError(alloc, "missing connection");
            var body = std.json.ObjectMap.empty;
            defer body.deinit(alloc);
            try body.put(alloc, "backup_id", .{ .string = backup_id });
            try body.put(alloc, "location", .{ .string = location });
            try body.put(alloc, "connection", .{ .string = connection });
            if (std.mem.eql(u8, operation, "backup")) {
                if (jsonStringArg(args, "format")) |format| try body.put(alloc, "format", .{ .string = format });
            } else {
                appendRestoreOptions(alloc, args, &body) catch |err| switch (err) {
                    error.InvalidManifestPin => return mcpError(alloc, "tableManifestSha256 requires a lowercase SHA-256 digest and cannot be combined with destinationPrimaryKeyPolicyId"),
                    error.InvalidDestinationPolicy => return mcpError(alloc, "invalid destinationPrimaryKeyPolicyId"),
                    error.InvalidRoutineMappings => return mcpError(alloc, "invalid routineMappings"),
                    else => return err,
                };
            }
            const body_json = try stringifyJsonValue(alloc, .{ .object = body });
            return if (std.mem.eql(u8, operation, "backup"))
                try ctx.executeOperation(alloc, .{ .backup = .{ .table_name = table_name, .body = body_json } })
            else
                try ctx.executeOperation(alloc, .{ .restore = .{ .table_name = table_name, .body = body_json } });
        }

        fn batch(ctx: *@This(), alloc: std.mem.Allocator, args: std.json.Value) !mcp.CallToolResult {
            const table_name = mcpTableNameAlloc(alloc, args, "tableName") catch return mcpError(alloc, "invalid table target");
            defer alloc.free(table_name);
            var body = std.json.ObjectMap.empty;
            const inserts = jsonValueArg(args, "inserts");
            const writes = jsonValueArg(args, "writes");
            if (inserts != null and writes != null) return mcpError(alloc, "inserts and writes cannot be combined");
            if (inserts orelse writes) |value| try body.put(alloc, "inserts", value);
            if (jsonValueArg(args, "deletes")) |deletes| try body.put(alloc, "deletes", deletes);
            if (jsonValueArg(args, "transforms")) |transforms| try body.put(alloc, "transforms", transforms);
            if (jsonStringArg(args, "syncLevel")) |sync_level| try body.put(alloc, "sync_level", .{ .string = sync_level });
            return try ctx.executeOperation(alloc, .{ .batch = .{
                .table_name = table_name,
                .body = try stringifyJsonValue(alloc, .{ .object = body }),
            } });
        }

        const TableOperationKind = enum { drop_table, describe_table };

        fn tableOperation(ctx: *@This(), alloc: std.mem.Allocator, args: std.json.Value, table_arg: []const u8, kind: TableOperationKind) !mcp.CallToolResult {
            const table_name = mcpTableNameAlloc(alloc, args, table_arg) catch return mcpError(alloc, "invalid table target");
            defer alloc.free(table_name);
            return switch (kind) {
                .drop_table => try ctx.executeOperation(alloc, .{ .drop_table = .{ .table_name = table_name } }),
                .describe_table => try ctx.executeOperation(alloc, .{ .describe_table = .{ .table_name = table_name } }),
            };
        }

        fn executeOperation(ctx: *@This(), alloc: std.mem.Allocator, operation: contextual_operations.McpApplicationOperation) !mcp.CallToolResult {
            var resp = try ctx.server.executeMcpApplicationOperation(operation, ctx.authenticated_identity);
            defer resp.deinit(ctx.server.alloc);
            return try mcpResultFromOwnedResponse(alloc, resp);
        }
    };
    const ExtensionToolContext = struct {
        server: Server,
        authenticated_identity: @TypeOf(authenticated_identity),
        permissions: ?[]const usermgr.Permission,
        installed: *const extension_domain.InstalledExtension,
        tool: *const ExtensionMcpTool,

        fn handler(ctx: *@This()) mcp.ToolHandler {
            return .{ .ptr = ctx, .call_fn = call };
        }

        fn call(ptr: *anyopaque, alloc: std.mem.Allocator, args: std.json.Value) !mcp.CallToolResult {
            const ctx: *@This() = @ptrCast(@alignCast(ptr));
            if (ctx.permissions) |permissions| {
                if (!extensionMcpToolAllowedForPermissions(ctx.installed.*, ctx.tool.*, permissions)) {
                    return mcpError(alloc, "permission denied");
                }
            }
            return try callExtensionMcpTool(alloc, ctx.server, ctx.authenticated_identity, ctx.installed, ctx.tool.*, args);
        }
    };

    var contexts: [mcp_tool_specs.len]ToolContext = undefined;
    for (&contexts, mcp_tool_specs) |*ctx, spec| {
        ctx.* = .{
            .server = server_ptr,
            .read_reply = request.read_reply,
            .authenticated_identity = authenticated_identity,
            .permissions = if (authenticated_identity) |identity| identity.permissions else null,
            .spec = spec,
        };
    }

    var snapshot_opt = try server_ptr.source.adminSnapshot();
    defer if (snapshot_opt) |*snapshot| server_ptr.source.freeAdminSnapshot(snapshot);

    var extension_tools = std.ArrayListUnmanaged(ExtensionMcpTool).empty;
    defer {
        for (extension_tools.items) |tool| tool.deinit(server_ptr.alloc);
        extension_tools.deinit(server_ptr.alloc);
    }
    if (snapshot_opt) |*snapshot| {
        if (extension_name_filter) |extension_name| {
            if (!extensionRuntimeMemberVisible(snapshot.installed_extensions, extension_name)) {
                return try contextual_operations.textAlloc(server_ptr.alloc, 404, "extension not found");
            }
        }
        for (snapshot.extension_members) |*member| {
            if (member.object_kind != .mcp_tool) continue;
            if (extension_name_filter) |extension_name| {
                if (!std.mem.eql(u8, member.extension_name, extension_name)) continue;
            }
            if (!extensionRuntimeMemberVisible(snapshot.installed_extensions, member.extension_name)) continue;
            try extension_tools.append(server_ptr.alloc, try extensionMcpToolFromMemberAlloc(server_ptr.alloc, member, snapshot));
        }
    } else if (extension_name_filter != null) {
        return try contextual_operations.textAlloc(server_ptr.alloc, 404, "extension not found");
    }
    const extension_contexts = try server_ptr.alloc.alloc(ExtensionToolContext, extension_tools.items.len);
    defer if (extension_contexts.len > 0) server_ptr.alloc.free(extension_contexts);
    for (extension_contexts, 0..) |*ctx, i| {
        const installed = findInstalledExtensionForRuntimeTool(snapshot_opt.?.installed_extensions, extension_tools.items[i].member.extension_name) orelse return try contextual_operations.textAlloc(server_ptr.alloc, 404, "extension not found");
        ctx.* = .{
            .server = server_ptr,
            .authenticated_identity = authenticated_identity,
            .permissions = if (authenticated_identity) |identity| identity.permissions else null,
            .installed = installed,
            .tool = &extension_tools.items[i],
        };
    }

    var input_schemas: [mcp_tool_specs.len][]u8 = undefined;
    var input_schema_count: usize = 0;
    defer {
        for (input_schemas[0..input_schema_count]) |schema| server_ptr.alloc.free(schema);
    }
    for (mcp_tool_specs, 0..) |spec, i| {
        input_schemas[i] = try buildMcpInputSchema(server_ptr.alloc, spec);
        input_schema_count += 1;
    }

    var skill_arena = std.heap.ArenaAllocator.init(server_ptr.alloc);
    defer skill_arena.deinit();
    const SkillCatalog = struct {
        server: Server,
        arena: std.mem.Allocator,
        snapshot: @TypeOf(snapshot_opt),
        identity: @TypeOf(authenticated_identity),
        extension: ?[]const u8,
        fn load(raw: *anyopaque, protocol: *mcp.Server) !void {
            const catalog: *@This() = @ptrCast(@alignCast(raw));
            try registerVisibleSkills(catalog.server, catalog.arena, protocol, catalog.snapshot, catalog.identity, catalog.extension);
        }
    };
    var catalog = SkillCatalog{ .server = server_ptr, .arena = skill_arena.allocator(), .snapshot = snapshot_opt, .identity = authenticated_identity, .extension = extension_name_filter };
    var task_provider = AgentTaskProvider(Server, @TypeOf(authenticated_identity)){ .server = server_ptr, .identity = authenticated_identity, .read_reply = request.read_reply };
    var protocol_server = mcp.Server{
        .implementation = .{ .name = "antfly", .version = "1.0.0" },
        .instructions = if (extension_name_filter == null) mcp_server_instructions else null,
        .session_store = server_ptr.mcp_sessions.iface(),
        .skill_loader = .{ .ptr = &catalog, .load = SkillCatalog.load },
        .task_provider = if (extension_name_filter == null) task_provider.iface() else null,
        .max_tool_result_bytes = server_ptr.cfg.mcp_max_tool_result_bytes,
        .tool_result_too_large_text = mcp_tool_result_too_large_text,
    };
    defer protocol_server.deinit(server_ptr.alloc);

    if (extension_name_filter == null) {
        for (&contexts, mcp_tool_specs, 0..) |*ctx, spec, i| {
            if (!mcpToolVisibleForIdentity(spec, authenticated_identity)) continue;
            try protocol_server.addTool(server_ptr.alloc, .{
                .name = spec.name,
                .description = spec.description,
                .input_schema_json = input_schemas[i],
                .handler = ctx.handler(),
            });
        }
    }
    for (extension_tools.items, extension_contexts) |tool, *ctx| {
        if (!extensionMcpToolVisibleForIdentity(ctx.installed, &tool, authenticated_identity)) continue;
        try protocol_server.addTool(server_ptr.alloc, .{
            .name = tool.member.object_name,
            .description = tool.description,
            .input_schema_json = tool.input_schema_json,
            .handler = ctx.handler(),
        });
    }

    return executeMcpTransport(server_ptr, &protocol_server, request);
}

/// Domain-specific discovery and sessions; transport remains shared with the
/// database and extension MCP servers. No memory tools enter their catalogs.
pub fn executeMemoryMcpRequest(server_ptr: anytype, request: McpRequest, authenticated_identity: anytype) !contextual_operations.OwnedResponse {
    return executeMemoryMcpProfileRequest(server_ptr, request, authenticated_identity, .full);
}

pub const MemoryMcpProfile = enum { full, agent };

/// Content-addressed idempotency for agent tools that omit a key: an
/// identical retry replays the first receipt; any change is a new operation.
pub fn memoryAgentIdempotencyKey(a: std.mem.Allocator, action: []const u8, space: []const u8, branch: []const u8, id: []const u8, body: std.json.Value) ![]const u8 {
    const canonical = try canonicalMemoryAgentBody(a, body, 0);
    return memoryAgentKeyEncoded(a, action, space, branch, id, try @import("antfly-json").stringifyValueAlloc(a, canonical));
}

// JSON object order is not operation identity. Normalize both the automatic
// key and the body submitted for the service's byte-exact receipt fingerprint.
fn canonicalMemoryAgentBody(a: std.mem.Allocator, body: std.json.Value, depth: usize) !std.json.Value {
    if (depth > 64) return error.InvalidMemoryRequest;
    return switch (body) {
        .object => |object| blk: {
            const keys = try a.dupe([]const u8, object.keys());
            std.mem.sortUnstable([]const u8, keys, {}, struct {
                fn less(_: void, lhs: []const u8, rhs: []const u8) bool {
                    return std.mem.lessThan(u8, lhs, rhs);
                }
            }.less);
            var out: std.json.ObjectMap = .empty;
            for (keys) |key| try out.put(a, key, try canonicalMemoryAgentBody(a, object.get(key).?, depth + 1));
            break :blk .{ .object = out };
        },
        .array => |array| blk: {
            var out = try std.array_list.Managed(std.json.Value).initCapacity(a, array.items.len);
            for (array.items) |item| out.appendAssumeCapacity(try canonicalMemoryAgentBody(a, item, depth + 1));
            break :blk .{ .array = out };
        },
        else => body,
    };
}

fn memoryAgentKeyEncoded(a: std.mem.Allocator, action: []const u8, space: []const u8, branch: []const u8, id: []const u8, encoded: []const u8) ![]const u8 {
    var hasher = std.crypto.hash.sha2.Sha256.init(.{});
    inline for (.{ action, space, branch, id }) |part| {
        var length: [8]u8 = undefined;
        std.mem.writeInt(u64, &length, part.len, .little);
        hasher.update(&length);
        hasher.update(part);
    }
    hasher.update(encoded);
    var digest: [32]u8 = undefined;
    hasher.final(&digest);
    return std.fmt.allocPrint(a, "agent:{s}", .{std.fmt.bytesToHex(digest, .lower)});
}

pub fn executeMemoryMcpProfileRequest(server_ptr: anytype, request: McpRequest, authenticated_identity: anytype, profile: MemoryMcpProfile) !contextual_operations.OwnedResponse {
    const memory_api = @import("memory.zig");
    const tools = @import("generated/mcp_memory_tools.zig").tools;
    const Context = struct {
        server: @TypeOf(server_ptr),
        identity: @TypeOf(authenticated_identity),
        request: @import("antfly_local_sources").api_operation.RequestContext,
        action: memory_api.memory.Action,
        agent: bool,

        fn call(ptr: *anyopaque, a: std.mem.Allocator, args: std.json.Value) !mcp.CallToolResult {
            const self: *@This() = @ptrCast(@alignCast(ptr));
            const Arguments = struct {
                branch: []const u8 = "",
                space: []const u8,
                database: []const u8 = "default",
                namespace: []const u8 = "public",
                id: []const u8 = "",
                body: std.json.Value = .{ .object = .empty },
                idempotency_key: []const u8 = "",
            };
            const input = record_reader.parseFromSliceLeaky(Arguments, a, try @import("antfly-json").stringifyValueAlloc(a, args), .{ .ignore_unknown_fields = false, .parse_numbers = false }) catch return mcpError(a, "invalid memory tool arguments");
            if (memory_api.memory.operations.idRequired(self.action) and input.id.len == 0) return mcpError(a, "missing memory resource id");
            const derive_key = self.agent and input.idempotency_key.len == 0 and memory_api.memory.mutates(self.action);
            const admitted_body = if (derive_key) try canonicalMemoryAgentBody(a, input.body, 0) else input.body;
            const idempotency_key = if (derive_key)
                try memoryAgentKeyEncoded(a, @tagName(self.action), input.space, input.branch, input.id, try @import("antfly-json").stringifyValueAlloc(a, admitted_body))
            else
                input.idempotency_key;
            var response = try self.server.executeMemoryService(input.space, .{
                .branch = input.branch,
                .database = input.database,
                .namespace = input.namespace,
                .action = self.action,
                .id = input.id,
                .body = admitted_body,
                .idempotency_key = idempotency_key,
            }, self.identity, self.request);
            defer response.deinit(self.server.alloc);
            return mcpResultFromOwnedResponse(a, response);
        }
    };
    var contexts: [tools.len]Context = undefined;
    var protocol_server: mcp.Server = .{
        .implementation = .{ .name = if (profile == .agent) "antfly-memory-agent" else "antfly-memory", .version = "1.0.0" },
        .session_store = server_ptr.memory_mcp_sessions.iface(),
        .max_tool_result_bytes = server_ptr.cfg.mcp_max_tool_result_bytes,
        .tool_result_too_large_text = "Memory result exceeds the MCP response budget. Reduce limit, token_budget or explanation bounds and retry.",
    };
    defer protocol_server.deinit(server_ptr.alloc);
    try registerMemorySkill(server_ptr.alloc, &protocol_server);
    inline for (tools, 0..) |tool, i| {
        const action = comptime @field(memory_api.memory.Action, tool.action);
        contexts[i] = .{ .server = server_ptr, .identity = authenticated_identity, .request = request.context, .action = action, .agent = profile == .agent };
        const permission: McpToolPermission = switch (memory_api.memory.actionGrant(action)) {
            .admin => .admin,
            .curator => .curator,
            .write => if (memory_api.memory.mutates(action)) .write else .read,
        };
        const listed = profile == .full or tool.agent;
        if (listed and mcpPermissionVisibleForIdentity(permission, authenticated_identity)) {
            const description = if (profile == .agent) tool.agent_description else tool.description;
            const input_schema_json = if (profile == .agent) tool.agent_input_schema_json else tool.input_schema_json;
            try protocol_server.addTool(server_ptr.alloc, .{ .name = tool.name, .description = description, .input_schema_json = input_schema_json, .handler = .{ .ptr = &contexts[i], .call_fn = Context.call } });
        }
    }
    return executeMcpTransport(server_ptr, &protocol_server, request);
}

fn executeMcpTransport(server_ptr: anytype, protocol_server: *mcp.Server, request: McpRequest) !contextual_operations.OwnedResponse {
    var transport = switch (request.method) {
        .get => protocol_server.handleStreamableHttpGetWithSession(
            server_ptr.alloc,
            request.endpoint_path,
            request.session_id,
            request.last_event_id,
        ) catch |err| switch (err) {
            error.InvalidLastEventId => return try contextual_operations.textAlloc(server_ptr.alloc, 400, "invalid Last-Event-ID"),
            error.McpEventIdExhausted => return try contextual_operations.textAlloc(server_ptr.alloc, 409, "MCP event sequence exhausted"),
            else => return err,
        },
        .post => protocol_server.handleStreamableHttpPostRequest(
            server_ptr.alloc,
            request.body,
            .{ .session_id = request.session_id, .protocol_version = request.protocol_version, .method = request.mcp_method, .name = request.mcp_name },
        ) catch |err| switch (err) {
            error.McpSessionCapacityExceeded => return try contextual_operations.textAlloc(server_ptr.alloc, 429, "MCP session capacity exceeded"),
            // Agent and restore jobs are replicated: followers send callers
            // to the metadata leader with the standard retryable response.
            error.NotLeader => return try server_ptr.retryableNotLeaderResponse(),
            else => return err,
        },
        .delete => try protocol_server.handleStreamableHttpDelete(server_ptr.alloc, request.session_id),
        else => return try contextual_operations.textAlloc(server_ptr.alloc, 405, "method not allowed"),
    };
    defer transport.deinit(server_ptr.alloc);
    return try contextualResponseFromMcpResult(server_ptr.alloc, transport);
}

// --- MCP skills ------------------------------------------------------------

/// Register the skills this caller may load: built-in Antfly skills and
/// visible extension skills on `/mcp/v1`, or only one extension's skills on
/// its own endpoint. The catalog applies the same rules as ARD.
fn registerVisibleSkills(
    server_ptr: anytype,
    arena: std.mem.Allocator,
    protocol_server: *mcp.Server,
    snapshot_opt: anytype,
    authenticated_identity: anytype,
    extension_name_filter: ?[]const u8,
) !void {
    const ard_catalog = @import("ard_catalog.zig");
    const options = try server_ptr.ardCatalogOptions(arena, .tenant, "", authenticated_identity);
    const extension_context = server_ptr.ardExtensionCatalogContext(snapshot_opt, authenticated_identity);
    const visible = try ard_catalog.visibleSkillsAlloc(arena, options, extension_context, extension_name_filter);
    for (visible) |skill| {
        const files = try arena.alloc(mcp.skills.SkillFile, skill.files.len);
        for (skill.files, files) |source, *file| file.* = .{ .path = source.path, .content = source.content };
        protocol_server.addSkill(server_ptr.alloc, .{
            .path = skill.path,
            .name = skill.name,
            .description = skill.description,
            .body = skill.body,
            .files = files,
        }) catch |err| switch (err) {
            error.OutOfMemory => return err,
            // One malformed extension skill must not hide the others.
            else => std.log.warn("skipping MCP skill path={s} err={s}", .{ skill.path, @errorName(err) }),
        };
    }
}

const memory_skill_body = @embedFile("mcp_skills/antfly-memory/SKILL.md");

fn registerMemorySkill(alloc: std.mem.Allocator, protocol_server: *mcp.Server) !void {
    try protocol_server.addSkill(alloc, .{
        .path = "antfly/antfly-memory",
        .name = "antfly-memory",
        .description = "Use Antfly native memory: brief, recall, observe, correct and forget evidence-backed agent memory.",
        .body = memory_skill_body,
    });
}

// --- Elicitation for destructive tools -------------------------------------

const confirm_input_key = "confirm";
const confirm_ttl_ms: u64 = 10 * std.time.ms_per_min;
const confirm_schema_json =
    \\{"type":"object","properties":{"confirm":{"type":"string","title":"Confirm name","description":"Type the exact name shown in the message."}},"required":["confirm"]}
;

/// Ask the user to confirm a destructive call by typing the target's name.
/// Returns null when the call may proceed: the client cannot elicit (legacy
/// behavior is unchanged), or the user typed the exact name on a retry that
/// carries a valid sealed `requestState` for this principal, tool and
/// arguments.
fn confirmDestructiveTool(
    server_ptr: anytype,
    alloc: std.mem.Allocator,
    spec: McpToolSpec,
    args: std.json.Value,
    context: mcp.CallContext,
    authenticated_identity: anytype,
) !?mcp.ToolOutcome {
    if (!context.canElicitForm()) {
        if (context.input_responses != null or context.request_state != null)
            return .{ .complete = try mcpError(alloc, "confirmation retry requires form elicitation") };
        return null;
    }
    const table_name = jsonStringArg(args, "tableName") orelse return null;
    const target_name = switch (spec.kind) {
        .drop_index => jsonStringArg(args, "indexName") orelse return null,
        else => table_name,
    };
    const purpose = switch (spec.kind) {
        .drop_table => "confirm-drop-table",
        .drop_index => "confirm-drop-index",
        else => "confirm-restore",
    };
    const principal: []const u8 = if (authenticated_identity) |identity| (if (identity.credential_principal.len > 0) identity.credential_principal else identity.username) else "";
    const digest = try mcp.request_state.argumentsDigest(alloc, args);
    const sealer: mcp.request_state.Sealer = .{ .key = try server_ptr.mcpRequestStateKey(server_ptr.inferenceIo()) };
    const expected: mcp.request_state.Claims = .{ .principal = principal, .tool = spec.name, .arguments = &digest, .purpose = purpose, .expires_at_ms = 0 };
    const now_ms = @import("research_jobs.zig").nowMillis();

    if (context.inputResponse(confirm_input_key)) |raw| {
        const state = context.request_state orelse return .{ .complete = try mcpError(alloc, "confirmation is missing its requestState; call the tool again") };
        sealer.open(alloc, state, expected, now_ms) catch |err| return .{ .complete = try mcpError(alloc, switch (err) {
            error.ExpiredRequestState => "confirmation expired; nothing was changed. Call the tool again.",
            else => "confirmation does not match this request; nothing was changed. Call the tool again.",
        }) };
        const response = mcp.elicitation.parseResponse(raw) orelse return .{ .complete = try mcpError(alloc, "invalid confirmation response; nothing was changed") };
        switch (response.action) {
            .decline, .cancel => return .{ .complete = try mcpError(alloc, "cancelled by the user; nothing was changed") },
            .accept => {},
        }
        const typed = mcp.elicitation.acceptedString(response, confirm_input_key) orelse "";
        if (!std.mem.eql(u8, std.mem.trim(u8, typed, " \t\r\n"), target_name)) {
            return .{ .complete = try mcpError(alloc, "the typed name did not match; nothing was changed") };
        }
        return null;
    }

    var sealed = expected;
    sealed.expires_at_ms = now_ms +| confirm_ttl_ms;
    const token = try sealer.seal(alloc, sealed);
    const message = switch (spec.kind) {
        .drop_table => try std.fmt.allocPrint(alloc, "Drop table \"{s}\" and all of its data? This cannot be undone. Type the table name to confirm.", .{table_name}),
        .drop_index => try std.fmt.allocPrint(alloc, "Drop index \"{s}\" on table \"{s}\"? Queries that use it will fail. Type the index name to confirm.", .{ target_name, table_name }),
        else => try std.fmt.allocPrint(alloc, "Restore backup \"{s}\" into table \"{s}\"? Type the table name to confirm.", .{ jsonStringArg(args, "backupId") orelse "", table_name }),
    };
    var requests = std.json.ObjectMap.empty;
    try requests.put(alloc, confirm_input_key, try mcp.elicitation.formRequest(alloc, message, confirm_schema_json));
    return .{ .input_required = .{ .input_requests = .{ .object = requests }, .request_state = token } };
}

// --- Durable agent jobs as MCP tasks ---------------------------------------

/// Build the native agent request from MCP arguments. `queries` wins over
/// the `tableName` shorthand. Returns null when the arguments are unusable.
fn agentJobBody(alloc: std.mem.Allocator, args: std.json.Value, comptime research: bool) !?std.json.Value {
    const question = jsonStringArg(args, "query") orelse return null;
    if (std.mem.trim(u8, question, " \t\r\n").len == 0) return null;
    var body = std.json.ObjectMap.empty;
    try body.put(alloc, "query", .{ .string = question });
    if (jsonValueArg(args, "queries")) |queries| {
        if (queries != .array) return null;
        try body.put(alloc, "queries", queries);
    } else if (jsonStringArg(args, "tableName")) |table| {
        var query_obj = std.json.ObjectMap.empty;
        try query_obj.put(alloc, "table", .{ .string = table });
        if (!research) {
            var full_text = std.json.ObjectMap.empty;
            try full_text.put(alloc, "query", .{ .string = question });
            try query_obj.put(alloc, "full_text_search", .{ .object = full_text });
            try query_obj.put(alloc, "limit", .{ .integer = (jsonIntArg(alloc, args, "limit") catch return null) orelse 5 });
        }
        var queries = std.json.Array.init(alloc);
        try queries.append(.{ .object = query_obj });
        try body.put(alloc, "queries", .{ .array = queries });
    } else if (!research) return null else {
        // Research may run web-only when the deployment enables web tools.
        try body.put(alloc, "queries", .{ .array = std.json.Array.init(alloc) });
    }
    const passthrough: []const []const u8 = if (research)
        &.{ "generator", "chain", "steps", "budget", "tools", "agent_knowledge" }
    else
        &.{ "steps", "max_internal_iterations" };
    for (passthrough) |field| if (jsonValueArg(args, field)) |value| try body.put(alloc, field, value);
    return .{ .object = body };
}

fn agentJobErrorText(err: anyerror) []const u8 {
    return switch (err) {
        error.InlineCredentialNotAllowed => "durable agent jobs must reference credentials through the secret store, environment or server connections",
        error.InvalidResearchState => "research_state was modified or issued by another server",
        error.Forbidden => "forbidden",
        error.TableNotFound, error.NotFound => "not found",
        error.TableTopologyProtocolUpgradeRequired => "agent job storage requires a cluster upgrade",
        error.AgentJobStateTooLarge => "agent job exceeds the storage limit",
        error.TooManyActiveJobs => "too many active agent jobs; wait for one to finish or cancel it",
        error.MissingGenerationConfig => "research requires a top-level generator or chain, or generators for plan, research and write",
        else => "invalid agent request",
    };
}

fn runAgentJobTool(
    server_ptr: anytype,
    alloc: std.mem.Allocator,
    comptime kind: std.meta.Child(@TypeOf(server_ptr)).AgentJobKind,
    args: std.json.Value,
    context: mcp.CallContext,
    authenticated_identity: anytype,
) !mcp.ToolOutcome {
    if (kind == .research and !context.canCreateTasks()) {
        if (context.era == .modern) return .{ .requires_tasks = research_requires_tasks_text };
        return .{ .complete = try mcpError(alloc, research_requires_tasks_text) };
    }
    const body = (try agentJobBody(alloc, args, kind == .research)) orelse
        return .{ .complete = try mcpError(alloc, "invalid arguments: query is required, with queries or tableName") };
    const created = server_ptr.createAgentJob(kind, alloc, body, authenticated_identity, context.canCreateTasks()) catch |err| switch (err) {
        error.OutOfMemory, error.NotLeader => return err,
        else => return .{ .complete = try mcpError(alloc, agentJobErrorText(err)) },
    };
    if (context.canCreateTasks()) {
        _ = server_ptr.kickAgentJob(kind, created, authenticated_identity) catch |err| {
            std.log.warn("agent job kick failed job={s} err={s}", .{ created.job_id, @errorName(err) });
        };
        // Task creation only returns a handle. The poll carries the result.
        return .{ .task = try agentJobTask(server_ptr, alloc, kind, created) };
    }
    // Clients without tasks get the same durable job, run to completion now.
    // A synchronous caller has no task id with which to resume or cancel.
    var completed = false;
    defer if (!completed) {
        _ = server_ptr.cancelAgentJob(kind, alloc, created.job_id, authenticated_identity) catch |err| {
            std.log.warn("agent job cancellation failed job={s} err={s}", .{ created.job_id, @errorName(err) });
        };
    };
    try server_ptr.runAgentJobPass(kind, created.job_id, authenticated_identity, 10);
    const finished = (try server_ptr.loadAgentJob(kind, alloc, created.job_id, authenticated_identity)) orelse created;
    if (!finished.terminal()) return .{ .complete = try mcpError(alloc, "the agent is busy; retry shortly") };
    completed = true;
    return .{ .complete = try agentJobToolResult(alloc, finished) };
}

fn agentJobToolResult(alloc: std.mem.Allocator, record: anytype) !mcp.CallToolResult {
    const json = @import("antfly-json");
    const result_value: ?std.json.Value = if (record.result) |raw| (if (raw.len > 2) json.parseValueLosslessLeaky(alloc, raw) catch null else null) else null;
    return switch (record.state) {
        .succeeded => if (result_value) |value| try mcp.jsonToolResultAlloc(alloc, value) else .{ .text = "completed without a result" },
        .cancelled => .{ .is_error = true, .text = "cancelled" },
        else => blk: {
            const job = try json.parseValueLosslessLeaky(alloc, try @import("research_jobs.zig").jobJson(alloc, record));
            break :blk .{
                .is_error = true,
                .text = try std.fmt.allocPrint(alloc, "agent job failed: {s}", .{record.last_error orelse "unknown error"}),
                .structured = job,
            };
        },
    };
}

fn agentJobTask(server_ptr: anytype, alloc: std.mem.Allocator, kind: anytype, record: anytype) !mcp.tasks.Task {
    const research = kind == .research;
    const status: mcp.tasks.Status = switch (record.state) {
        .queued, .running => .working,
        .succeeded, .failed => .completed,
        .cancelled => .cancelled,
    };
    const status_message: []const u8 = switch (record.state) {
        .queued, .running => if (record.last_error) |err|
            try std.fmt.allocPrint(alloc, "{s}; retrying after {s}", .{ if (research) record.phase else "retrieving", err })
        else if (research)
            try std.fmt.allocPrint(alloc, "phase: {s}", .{record.phase})
        else
            "retrieving",
        .succeeded => "completed",
        .failed => record.last_error orelse "failed",
        .cancelled => "cancelled",
    };
    const result: ?mcp.tasks.ToolResult = if (status == .completed) blk: {
        const called = try agentJobToolResult(alloc, record);
        break :blk .{ .is_error = called.is_error, .text = called.text, .structured = called.structured };
    } else null;
    return .{
        .task_id = try server_ptr.agentTaskIdAlloc(alloc, if (research) .research else .retrieval, record.job_id),
        .status = status,
        .status_message = status_message,
        .created_at_ms = record.created_at_ms,
        .last_updated_at_ms = record.updated_at_ms,
        .ttl_ms = record.expires_at_ms -| record.created_at_ms,
        .poll_interval_ms = if (research) 10_000 else 2_000,
        .result = result,
    };
}

/// Map the public RestoreJob view onto a task, or null when the view does
/// not describe a job (for example a validation error body).
fn restoreTaskFromView(server_ptr: anytype, alloc: std.mem.Allocator, view: ?std.json.Value) !?mcp.tasks.Task {
    const value = view orelse return null;
    if (value != .object) return null;
    const job_id = jsonStringObjectField(value.object, "job_id") orelse return null;
    const phase = jsonStringObjectField(value.object, "phase") orelse return null;
    const created = (jsonIntObjectField(alloc, value.object, "created_at_ms") catch null) orelse 0;
    const updated = (jsonIntObjectField(alloc, value.object, "updated_at_ms") catch null) orelse created;
    const status: mcp.tasks.Status = if (std.mem.eql(u8, phase, "succeeded") or std.mem.eql(u8, phase, "failed"))
        .completed
    else if (std.mem.eql(u8, phase, "cancelled"))
        .cancelled
    else
        .working;
    const failed = std.mem.eql(u8, phase, "failed");
    const expires = if (value.object.get("expires_at_ms")) |expiry|
        if (expiry == .null) null else try jsonIntObjectField(alloc, value.object, "expires_at_ms")
    else
        null;
    return .{
        .task_id = try server_ptr.agentTaskIdAlloc(alloc, .restore, job_id),
        .status = status,
        .status_message = if (failed) jsonStringObjectField(value.object, "error") orelse "restore failed" else try std.fmt.allocPrint(alloc, "restore {s}", .{phase}),
        .created_at_ms = @intCast(@max(created, 0)),
        .last_updated_at_ms = @intCast(@max(updated, 0)),
        .ttl_ms = if (expires) |end| @intCast(@max(end -| created, 0)) else null,
        .poll_interval_ms = 5_000,
        .result = if (status == .completed) .{
            .is_error = failed,
            .text = try stringifyJsonValue(alloc, value),
            .structured = value,
        } else null,
    };
}

/// Task lookups for one authenticated request. Every lookup is scoped to
/// the caller: another principal's task reads as unknown.
fn AgentTaskProvider(comptime Server: type, comptime Identity: type) type {
    return struct {
        server: Server,
        identity: Identity,
        read_reply: ?*bool = null,

        const ServerType = std.meta.Child(Server);

        fn iface(self: *@This()) mcp.TaskProvider {
            return .{ .ptr = self, .get_fn = get, .update_fn = update, .cancel_fn = cancel };
        }

        fn agentKind(kind: ServerType.AgentTaskKind) ?ServerType.AgentJobKind {
            return switch (kind) {
                .research => .research,
                .retrieval => .retrieval,
                .restore => null,
            };
        }

        fn get(ptr: *anyopaque, alloc: std.mem.Allocator, task_id: []const u8) !?mcp.tasks.Task {
            const self: *@This() = @ptrCast(@alignCast(ptr));
            const parsed = ServerType.parseAgentTaskId(task_id) orelse return null;
            if (agentKind(parsed.kind)) |kind| {
                if (self.read_reply) |out| out.* = true;
                const record = (try self.server.loadAgentJob(kind, alloc, parsed.job_id, self.identity)) orelse return null;
                // The poll is the owner's authenticated request: let the
                // server run the next pass under these grants.
                const kick = self.server.kickAgentJob(kind, record, self.identity) catch |err| blk: {
                    std.log.warn("agent job kick failed job={s} err={s}", .{ record.job_id, @errorName(err) });
                    break :blk .not_needed;
                };
                const current = if (kick == .ran_inline)
                    (try self.server.loadAgentJob(kind, alloc, parsed.job_id, self.identity)) orelse return null
                else
                    record;
                return try agentJobTask(self.server, alloc, kind, current);
            }
            return try self.restoreTask(alloc, parsed.job_id, false);
        }

        fn restoreTask(self: *@This(), alloc: std.mem.Allocator, raw_id: []const u8, cancel_job: bool) !?mcp.tasks.Task {
            const job_id = std.fmt.parseUnsigned(u64, raw_id, 10) catch return null;
            var response = try self.server.handlePublicRestoreJob(job_id, cancel_job, self.identity);
            defer response.deinit(self.server.alloc);
            if (response.status == 404) return null;
            if (response.status < 200 or response.status >= 300) return error.RestoreJobUnavailable;
            const view = try @import("antfly-json").parseValueLosslessLeaky(alloc, try alloc.dupe(u8, response.body));
            return try restoreTaskFromView(self.server, alloc, view);
        }

        fn update(ptr: *anyopaque, alloc: std.mem.Allocator, task_id: []const u8, _: std.json.Value) !bool {
            // Antfly tasks never ask for input; acknowledge known tasks only.
            const self: *@This() = @ptrCast(@alignCast(ptr));
            const parsed = ServerType.parseAgentTaskId(task_id) orelse return false;
            if (agentKind(parsed.kind)) |kind| return (try self.server.loadAgentJob(kind, alloc, parsed.job_id, self.identity)) != null;
            return (try self.restoreTask(alloc, parsed.job_id, false)) != null;
        }

        fn cancel(ptr: *anyopaque, alloc: std.mem.Allocator, task_id: []const u8) !bool {
            const self: *@This() = @ptrCast(@alignCast(ptr));
            const parsed = ServerType.parseAgentTaskId(task_id) orelse return false;
            if (agentKind(parsed.kind)) |kind| return (try self.server.cancelAgentJob(kind, alloc, parsed.job_id, self.identity)) != null;
            return (try self.restoreTask(alloc, parsed.job_id, true)) != null;
        }
    };
}

fn mcpToolVisibleForIdentity(spec: McpToolSpec, authenticated_identity: anytype) bool {
    if (spec.kind == .create_table or spec.kind == .restore) {
        if (authenticated_identity) |identity| {
            if (@hasField(@TypeOf(identity), "mcp_creation_discovery")) {
                if (identity.mcp_creation_discovery) return true;
            }
        }
    }
    return mcpPermissionVisibleForIdentity(spec.permission, authenticated_identity);
}

fn mcpPermissionVisibleForIdentity(permission: McpToolPermission, authenticated_identity: anytype) bool {
    const identity = authenticated_identity orelse return true;
    const required = permissionTypeForMcpTool(permission) orelse return true;
    return identityHasAnyPermission(identity.permissions, .table, required);
}

/// Discovery filtering is useful UX, but it is not an authorization boundary:
/// a client can retain an old tool schema or hand-craft tools/call. Enforce the
/// effective table permission again immediately before dispatch so denied MCP
/// calls cannot reach an extension, router, or metadata mutation path.
fn mcpTableNameAlloc(alloc: std.mem.Allocator, args: std.json.Value, argument: []const u8) ![]u8 {
    const catalog = @import("antfly_local_sources").system_catalog_domain;
    const table = jsonStringArg(args, argument) orelse return error.InvalidCatalogName;
    var target = try catalog.Target.literal(table);
    if (jsonValueArg(args, "database") != null) target.database = jsonStringArg(args, "database") orelse return error.InvalidCatalogName;
    if (jsonValueArg(args, "namespace") != null) target.namespace = jsonStringArg(args, "namespace") orelse return error.InvalidCatalogName;
    if (jsonValueArg(args, "database") == null and jsonValueArg(args, "namespace") == null) return alloc.dupe(u8, table);
    return target.resourceNameAlloc(alloc);
}

fn mcpToolInvocationAllowed(
    spec: McpToolSpec,
    args: std.json.Value,
    permissions: ?[]const usermgr.Permission,
) bool {
    const effective_permissions = permissions orelse return true;
    const required = permissionTypeForMcpTool(spec.permission) orelse return true;
    if (spec.wildcard_table) {
        return identityHasAnyPermission(effective_permissions, .table, required);
    }
    const table_argument = spec.table_argument orelse return false;
    // Malformed or missing resource identity must fail closed here. The tool
    // handler will still return its normal validation error to callers that
    // are permitted to invoke it, but an unscoped call must never cross the
    // authorization boundary.
    var buffer: [1024]u8 = undefined;
    var allocator = std.heap.FixedBufferAllocator.init(&buffer);
    const table_name = mcpTableNameAlloc(allocator.allocator(), args, table_argument) catch return false;
    return identityHasPermission(effective_permissions, .table, table_name, required);
}

fn permissionTypeForMcpTool(permission: McpToolPermission) ?usermgr.PermissionType {
    return switch (permission) {
        .none => null,
        .read => .read,
        .write => .write,
        .curator => .curator,
        .admin => .admin,
    };
}

fn extensionMcpToolVisibleForIdentity(installed: *const extension_domain.InstalledExtension, tool: *const ExtensionMcpTool, authenticated_identity: anytype) bool {
    const identity = authenticated_identity orelse return true;
    return extensionMcpToolAllowedForPermissions(installed.*, tool.*, identity.permissions);
}

fn extensionMcpToolAllowedForPermissions(
    installed: extension_domain.InstalledExtension,
    tool: ExtensionMcpTool,
    permissions: []const usermgr.Permission,
) bool {
    if (tool.required_capabilities.len == 0) {
        return extensionScopeVisibleForIdentity(installed, tool.member.*, permissions);
    }

    var checked_table_permission = false;
    for (tool.required_capabilities) |capability| {
        const permission_type = permissionTypeForExtensionCapability(capability.name) orelse continue;
        checked_table_permission = true;
        const table = tableResourceForExtensionCapability(installed, tool.member.*, capability);
        if (!identityHasPermission(permissions, .table, table, permission_type)) return false;
    }
    return checked_table_permission or extensionScopeVisibleForIdentity(installed, tool.member.*, permissions);
}

fn extensionScopeVisibleForIdentity(installed: extension_domain.InstalledExtension, member: extension_domain.ExtensionMember, permissions: []const usermgr.Permission) bool {
    if (member.scope.kind == .table) {
        return identityHasPermission(permissions, .table, member.scope.table_name, .read);
    }
    if (installed.scope.kind == .table) {
        return identityHasPermission(permissions, .table, installed.scope.table_name, .read);
    }
    return identityHasPermission(permissions, .@"*", "*", .admin);
}

fn permissionTypeForExtensionCapability(name: []const u8) ?usermgr.PermissionType {
    if (std.mem.eql(u8, name, "db:read") or std.mem.eql(u8, name, "read:table")) return .read;
    if (std.mem.eql(u8, name, "db:write") or std.mem.eql(u8, name, "write:table")) return .write;
    if (std.mem.eql(u8, name, "db:admin") or std.mem.eql(u8, name, "admin:table")) return .admin;
    return null;
}

fn tableResourceForExtensionCapability(installed: extension_domain.InstalledExtension, member: extension_domain.ExtensionMember, capability: extension_domain.Capability) []const u8 {
    if (capability.scope.len != 0 and !std.mem.eql(u8, capability.scope, installed.package_name)) return capability.scope;
    if (member.scope.kind == .table) return member.scope.table_name;
    if (installed.scope.kind == .table) return installed.scope.table_name;
    return "*";
}

fn identityHasAnyPermission(permissions: []const usermgr.Permission, resource_type: usermgr.ResourceType, permission_type: usermgr.PermissionType) bool {
    for (permissions) |permission| {
        const type_match = permission.resource_type == .@"*" or permission.resource_type == resource_type;
        if (!type_match) continue;
        if (permission.type.allows(permission_type)) return true;
    }
    return false;
}

fn identityHasPermission(
    permissions: []const usermgr.Permission,
    resource_type: usermgr.ResourceType,
    resource: []const u8,
    permission_type: usermgr.PermissionType,
) bool {
    for (permissions) |permission| {
        const type_match = permission.resource_type == .@"*" or permission.resource_type == resource_type;
        const resource_match = std.mem.eql(u8, permission.resource, "*") or std.mem.eql(u8, permission.resource, resource) or (resource_type == .table and @import("../system_catalog/routes.zig").tableResourceMatches(permission.resource, resource));
        if (!type_match or !resource_match) continue;
        if (permission.type.allows(permission_type)) return true;
    }
    return false;
}

fn extensionMcpToolFromMemberAlloc(alloc: std.mem.Allocator, member: *const extension_domain.ExtensionMember, snapshot: anytype) !ExtensionMcpTool {
    var parsed = ant_json.parseFromSlice(ant_json.Value, alloc, member.owner_metadata_json, .{}) catch null;
    defer if (parsed) |*value| value.deinit();

    var description: ?[]u8 = null;
    errdefer if (description) |value| alloc.free(value);
    var input_schema_json: ?[]u8 = null;
    errdefer if (input_schema_json) |value| alloc.free(value);
    var handler: ?[]u8 = null;
    errdefer if (handler) |value| alloc.free(value);
    var required_capabilities: []extension_domain.Capability = &.{};
    errdefer freeExtensionCapabilities(alloc, required_capabilities);

    if (parsed) |config| {
        if (config.value == .object) {
            if (jsonStringObjectField(config.value.object, "description")) |value| {
                description = try alloc.dupe(u8, value);
            }
            if (config.value.object.get("input_schema")) |schema| {
                if (schema == .object) input_schema_json = try stringifyJsonValue(alloc, schema);
            }
            if (input_schema_json == null) {
                if (jsonStringObjectField(config.value.object, "input_schema_json")) |schema_json| {
                    if (schema_json.len != 0) input_schema_json = try cloneValidMcpInputSchemaJson(alloc, schema_json);
                }
            }
            if (jsonStringObjectField(config.value.object, "handler")) |value| {
                handler = try alloc.dupe(u8, value);
            }
            if (config.value.object.get("required_capabilities")) |value| {
                required_capabilities = try parseExtensionCapabilitiesAlloc(alloc, value);
            }
        }
    }

    if (description == null) {
        description = try std.fmt.allocPrint(alloc, "Extension MCP tool {s}.{s}", .{ member.extension_name, member.object_name });
    }
    if (input_schema_json == null) {
        input_schema_json = try alloc.dupe(u8, "{\"type\":\"object\"}");
    }
    if (handler == null) {
        handler = try alloc.dupe(u8, "");
    }

    return .{
        .member = member,
        .description = description.?,
        .input_schema_json = input_schema_json.?,
        .handler = handler.?,
        .required_capabilities = required_capabilities,
        .runtime_binding = try extensionRuntimeBindingAlloc(alloc, member, handler.?, snapshot),
    };
}

fn parseExtensionCapabilitiesAlloc(alloc: std.mem.Allocator, value: std.json.Value) ![]extension_domain.Capability {
    if (value != .array) return try alloc.alloc(extension_domain.Capability, 0);
    var out = std.ArrayListUnmanaged(extension_domain.Capability).empty;
    errdefer {
        freeExtensionCapabilityValues(alloc, out.items);
        out.deinit(alloc);
    }
    for (value.array.items) |item| {
        switch (item) {
            .string => |name| {
                const owned_name = try alloc.dupe(u8, name);
                errdefer alloc.free(owned_name);
                try out.append(alloc, .{
                    .name = owned_name,
                    .scope = "",
                });
            },
            .object => |object| {
                const name = jsonStringObjectField(object, "name") orelse continue;
                const scope = jsonStringObjectField(object, "scope") orelse "";
                const owned_name = try alloc.dupe(u8, name);
                errdefer alloc.free(owned_name);
                const owned_scope = if (scope.len == 0) "" else try alloc.dupe(u8, scope);
                errdefer if (owned_scope.len > 0) alloc.free(owned_scope);
                try out.append(alloc, .{
                    .name = owned_name,
                    .scope = owned_scope,
                });
            },
            else => {},
        }
    }
    return try out.toOwnedSlice(alloc);
}

fn freeExtensionCapabilityValues(alloc: std.mem.Allocator, capabilities: []const extension_domain.Capability) void {
    for (capabilities) |capability| {
        alloc.free(capability.name);
        if (capability.scope.len > 0) alloc.free(capability.scope);
    }
}

fn freeExtensionCapabilities(alloc: std.mem.Allocator, capabilities: []const extension_domain.Capability) void {
    freeExtensionCapabilityValues(alloc, capabilities);
    if (capabilities.len > 0) alloc.free(@constCast(capabilities));
}

fn extensionRuntimeBindingAlloc(alloc: std.mem.Allocator, member: *const extension_domain.ExtensionMember, handler: []const u8, snapshot: anytype) !?ExtensionRuntimeBinding {
    const parsed = parseWasmHandler(handler) orelse return null;
    const installed = findInstalledExtension(snapshot.installed_extensions, member.extension_name) orelse return null;
    const package = findExtensionPackage(snapshot.extension_packages, installed.package_name, installed.package_version, installed.package_digest) orelse return null;
    const runtime = findWasmRuntime(package.install.runtimes, parsed.runtime_name) orelse return null;

    var package_name: ?[]u8 = null;
    errdefer if (package_name) |value| alloc.free(value);
    var package_version: ?[]u8 = null;
    errdefer if (package_version) |value| alloc.free(value);
    var package_digest: ?[]u8 = null;
    errdefer if (package_digest) |value| alloc.free(value);
    var runtime_name: ?[]u8 = null;
    errdefer if (runtime_name) |value| alloc.free(value);
    var artifact: ?[]u8 = null;
    errdefer if (artifact) |value| alloc.free(value);
    var entrypoint: ?[]u8 = null;
    errdefer if (entrypoint) |value| alloc.free(value);

    package_name = try alloc.dupe(u8, installed.package_name);
    package_version = try alloc.dupe(u8, installed.package_version);
    package_digest = try alloc.dupe(u8, installed.package_digest);
    runtime_name = try alloc.dupe(u8, parsed.runtime_name);
    artifact = try alloc.dupe(u8, runtime.artifact);
    entrypoint = try runtimeEntrypointAlloc(alloc, runtime.config_json);

    return .{
        .package_name = package_name.?,
        .package_version = package_version.?,
        .package_digest = package_digest.?,
        .runtime_name = runtime_name.?,
        .artifact = artifact.?,
        .entrypoint = entrypoint.?,
    };
}

fn runtimeEntrypointAlloc(alloc: std.mem.Allocator, config_json: []const u8) ![]u8 {
    var parsed = ant_json.parseFromSlice(ant_json.Value, alloc, config_json, .{}) catch return try alloc.dupe(u8, "call-tool");
    defer parsed.deinit();
    if (parsed.value != .object) return try alloc.dupe(u8, "call-tool");
    return try alloc.dupe(u8, jsonStringObjectField(parsed.value.object, "entrypoint") orelse "call-tool");
}

const WasmHandler = struct {
    runtime_name: []const u8,
    tool_name: []const u8,
};

fn parseWasmHandler(handler: []const u8) ?WasmHandler {
    if (!std.mem.startsWith(u8, handler, "wasm:")) return null;
    const rest = handler["wasm:".len..];
    const slash = std.mem.indexOfScalar(u8, rest, '/') orelse return null;
    if (slash == 0 or slash + 1 >= rest.len) return null;
    return .{ .runtime_name = rest[0..slash], .tool_name = rest[slash + 1 ..] };
}

fn findInstalledExtension(installed_extensions: []const extension_domain.InstalledExtension, name: []const u8) ?extension_domain.InstalledExtension {
    for (installed_extensions) |installed| {
        if (std.mem.eql(u8, installed.name, name)) return installed;
    }
    return null;
}

fn findExtensionPackage(packages: []const extension_domain.PackageManifest, name: []const u8, version: []const u8, digest: []const u8) ?extension_domain.PackageManifest {
    for (packages) |package| {
        if (std.mem.eql(u8, package.name, name) and
            std.mem.eql(u8, package.version, version) and
            std.mem.eql(u8, package.digest, digest))
        {
            return package;
        }
    }
    return null;
}

pub fn testExtensionRuntimeBindingRequiresInstalledPackageDigestMatch() !void {
    if (!@import("builtin").is_test) @compileError("test-only helper");
    const alloc = std.testing.allocator;
    const runtimes = [_]extension_domain.RuntimeDecl{.{
        .name = "memoryaf_wasm",
        .mode = .wasm,
        .artifact = "target/wasm32-wasip2/release/memoryaf_extension.wasm",
    }};
    const packages = [_]extension_domain.PackageManifest{.{
        .name = "memoryaf",
        .version = "0.0.1",
        .digest = "sha256:projected",
        .install = .{
            .scopes_supported = &.{.cluster},
            .runtimes = &runtimes,
        },
    }};
    const installed = [_]extension_domain.InstalledExtension{.{
        .name = "memories",
        .package_name = "memoryaf",
        .package_version = "0.0.1",
        .package_digest = "sha256:installed",
        .scope = .{ .kind = .cluster },
        .status = .ready,
    }};
    const snapshot = .{
        .extension_packages = packages[0..],
        .installed_extensions = installed[0..],
    };
    const member = extension_domain.ExtensionMember{
        .extension_name = "memories",
        .scope = .{ .kind = .cluster },
        .object_kind = .mcp_tool,
        .object_name = "store_memory",
    };

    try std.testing.expectEqual(@as(?ExtensionRuntimeBinding, null), try extensionRuntimeBindingAlloc(alloc, &member, "wasm:memoryaf_wasm/store_memory", snapshot));
}

test "extension runtime binding requires installed package digest to match projected package" {
    try testExtensionRuntimeBindingRequiresInstalledPackageDigestMatch();
}

pub fn testExtensionRuntimeBindingCarriesMatchedInstalledPackageDigest() !void {
    if (!@import("builtin").is_test) @compileError("test-only helper");
    const alloc = std.testing.allocator;
    const runtimes = [_]extension_domain.RuntimeDecl{.{
        .name = "memoryaf_wasm",
        .mode = .wasm,
        .artifact = "target/wasm32-wasip2/release/memoryaf_extension.wasm",
        .config_json = "{\"entrypoint\":\"run-tool\"}",
    }};
    const packages = [_]extension_domain.PackageManifest{.{
        .name = "memoryaf",
        .version = "0.0.1",
        .digest = "sha256:projected",
        .install = .{
            .scopes_supported = &.{.cluster},
            .runtimes = &runtimes,
        },
    }};
    const installed = [_]extension_domain.InstalledExtension{.{
        .name = "memories",
        .package_name = "memoryaf",
        .package_version = "0.0.1",
        .package_digest = "sha256:projected",
        .scope = .{ .kind = .cluster },
        .status = .ready,
    }};
    const snapshot = .{
        .extension_packages = packages[0..],
        .installed_extensions = installed[0..],
    };
    const member = extension_domain.ExtensionMember{
        .extension_name = "memories",
        .scope = .{ .kind = .cluster },
        .object_kind = .mcp_tool,
        .object_name = "store_memory",
    };

    const binding = (try extensionRuntimeBindingAlloc(alloc, &member, "wasm:memoryaf_wasm/store_memory", snapshot)).?;
    defer binding.deinit(alloc);

    try std.testing.expectEqualStrings("memoryaf", binding.package_name);
    try std.testing.expectEqualStrings("0.0.1", binding.package_version);
    try std.testing.expectEqualStrings("sha256:projected", binding.package_digest);
    try std.testing.expectEqualStrings("memoryaf_wasm", binding.runtime_name);
    try std.testing.expectEqualStrings("target/wasm32-wasip2/release/memoryaf_extension.wasm", binding.artifact);
    try std.testing.expectEqualStrings("run-tool", binding.entrypoint);
}

test "extension runtime binding carries matched installed package digest" {
    try testExtensionRuntimeBindingCarriesMatchedInstalledPackageDigest();
}

fn findWasmRuntime(runtimes: []const extension_domain.RuntimeDecl, name: []const u8) ?extension_domain.RuntimeDecl {
    for (runtimes) |runtime| {
        if (runtime.mode == .wasm and std.mem.eql(u8, runtime.name, name)) return runtime;
    }
    return null;
}

fn findInstalledExtensionForRuntimeTool(installed_extensions: []const extension_domain.InstalledExtension, name: []const u8) ?*const extension_domain.InstalledExtension {
    for (installed_extensions) |*installed| {
        if (std.mem.eql(u8, installed.name, name) and installed.status == .ready) return installed;
    }
    return null;
}

fn callExtensionMcpTool(alloc: std.mem.Allocator, server: anytype, authenticated_identity: anytype, installed: *const extension_domain.InstalledExtension, tool: ExtensionMcpTool, args: std.json.Value) !mcp.CallToolResult {
    if (parseWasmHandler(tool.handler)) |handler| {
        const tool_name = handler.tool_name;
        if (!std.mem.eql(u8, tool_name, tool.member.object_name)) {
            return try mcpError(alloc, "extension MCP handler does not match requested tool");
        }
        const binding = tool.runtime_binding orelse return try mcpError(alloc, "extension wasm runtime binding is unavailable");
        const request_json = try stringifyJsonValue(alloc, args);
        defer alloc.free(request_json);
        var host_context = ExtensionHostContext(@TypeOf(server), @TypeOf(authenticated_identity)){
            .server = server,
            .authenticated_identity = authenticated_identity,
            .installed = installed,
            .expected_storage_name = if (tool.member.table_name.len != 0) tool.member.table_name else null,
        };
        if (wasmtime_runtime.invokeExtensionWithOptions(alloc, binding.runtime(), tool_name, request_json, .{
            .package_store_root = server.cfg.extension_package_store_dir,
            .host_imports = .{
                .ptr = &host_context,
                .db_query = ExtensionHostContext(@TypeOf(server), @TypeOf(authenticated_identity)).dbQuery,
                .db_write = ExtensionHostContext(@TypeOf(server), @TypeOf(authenticated_identity)).dbWrite,
                .ai_embed = ExtensionHostContext(@TypeOf(server), @TypeOf(authenticated_identity)).aiEmbed,
            },
        })) |body| {
            // A guest may swallow a host error and claim the write succeeded.
            // A stale table binding must remain an error at the MCP boundary.
            if (host_context.binding_failed) {
                alloc.free(body);
                return try mcpError(alloc, "extension table binding is no longer current");
            }
            return try mcpResultFromExtensionJson(alloc, body);
        } else |err| switch (err) {
            error.WasmtimeUnavailable,
            error.WasmtimeUnsupportedArtifact,
            error.WasmtimePackageStoreUnavailable,
            error.WasmtimeArtifactNotFound,
            error.WasmtimeSymbolMissing,
            => {
                std.log.warn("extension wasm runtime unavailable package={s} version={s} runtime={s} artifact={s} err={}", .{ binding.package_name, binding.package_version, binding.runtime_name, binding.artifact, err });
                return try mcpError(alloc, "extension wasm runtime is unavailable");
            },
            else => {
                std.log.warn("extension wasm runtime invocation failed package={s} version={s} runtime={s} artifact={s} err={}", .{ binding.package_name, binding.package_version, binding.runtime_name, binding.artifact, err });
                return try mcpError(alloc, "extension wasm runtime invocation failed");
            },
        }
    }

    const message = try std.fmt.allocPrint(alloc, "extension MCP tool '{s}' is registered but has no executable handler", .{tool.member.object_name});
    defer alloc.free(message);
    return mcpError(alloc, message);
}

fn ExtensionHostContext(comptime Server: type, comptime Identity: type) type {
    return struct {
        server: Server,
        authenticated_identity: Identity,
        installed: *const extension_domain.InstalledExtension,
        expected_storage_name: ?[]const u8,
        binding_failed: bool = false,

        fn noteBindingFailure(ctx: *@This(), err: anyerror) void {
            switch (err) {
                error.ExtensionTableBindingChanged, error.ExtensionTableBindingMissing => ctx.binding_failed = true,
                else => {},
            }
        }

        fn dbQuery(ptr: ?*anyopaque, alloc: std.mem.Allocator, table: []const u8, query_json: []const u8) anyerror![]u8 {
            var zig017_return_error: ?anyerror = null;
            const ctx = hostContext(ptr);
            errdefer if (zig017_return_error) |err| ctx.noteBindingFailure(err);
            (ctx.requireCapability("db:read") catch |zig017_err| {
                zig017_return_error = zig017_err;
                return zig017_err;
            });
            const table_name = (ctx.resolveTableName(table) catch |zig017_err| {
                zig017_return_error = zig017_err;
                return zig017_err;
            });
            const body = (extensionQueryBodyAlloc(alloc, query_json) catch |zig017_err| {
                zig017_return_error = zig017_err;
                return zig017_err;
            });
            defer alloc.free(body);
            return (ctx.server.executeExtensionHostQuery(alloc, table_name, body, ctx.authenticated_identity, ctx.expected_storage_name) catch |zig017_err| {
                zig017_return_error = zig017_err;
                return zig017_err;
            });
        }

        fn dbWrite(ptr: ?*anyopaque, alloc: std.mem.Allocator, table: []const u8, writes_json: []const u8) anyerror![]u8 {
            var zig017_return_error: ?anyerror = null;
            const ctx = hostContext(ptr);
            errdefer if (zig017_return_error) |err| ctx.noteBindingFailure(err);
            (ctx.requireCapability("db:write") catch |zig017_err| {
                zig017_return_error = zig017_err;
                return zig017_err;
            });
            const table_name = (ctx.resolveTableName(table) catch |zig017_err| {
                zig017_return_error = zig017_err;
                return zig017_err;
            });
            const body = (extensionBatchBodyAlloc(alloc, writes_json) catch |zig017_err| {
                zig017_return_error = zig017_err;
                return zig017_err;
            });
            defer alloc.free(body);
            return (ctx.server.executeExtensionHostBatch(alloc, table_name, body, ctx.authenticated_identity, ctx.expected_storage_name) catch |zig017_err| {
                zig017_return_error = zig017_err;
                return zig017_err;
            });
        }

        fn aiEmbed(ptr: ?*anyopaque, alloc: std.mem.Allocator, _: []const u8, text: []const u8) anyerror![]f32 {
            const ctx = hostContext(ptr);
            try ctx.requireCapability("ai:embed");
            const out = try alloc.alloc(f32, 8);
            var hash = std.hash.Wyhash.init(0);
            hash.update(text);
            var state = hash.final();
            for (out, 0..) |*value, i| {
                state = std.hash.Wyhash.hash(state +% @as(u64, @intCast(i)), text);
                const raw: u16 = @truncate(state);
                value.* = @as(f32, @floatFromInt(raw)) / 65535.0;
            }
            return out;
        }

        fn hostContext(ptr: ?*anyopaque) *@This() {
            return @ptrCast(@alignCast(ptr.?));
        }

        fn requireCapability(ctx: *@This(), name: []const u8) !void {
            for (ctx.installed.granted_capabilities) |capability| {
                if (!std.mem.eql(u8, capability.name, name)) continue;
                if (capability.scope.len == 0 or
                    std.mem.eql(u8, capability.scope, ctx.installed.package_name) or
                    (ctx.installed.scope.kind == .table and std.mem.eql(u8, capability.scope, ctx.installed.scope.table_name)))
                {
                    return;
                }
            }
            return error.ExtensionCapabilityDenied;
        }

        fn resolveTableName(ctx: *@This(), requested: []const u8) ![]const u8 {
            if (ctx.installed.scope.kind == .table and ctx.expected_storage_name == null)
                return error.ExtensionTableBindingMissing;
            return switch (ctx.installed.scope.kind) {
                .table => ctx.installed.scope.table_name,
                .cluster => requested,
                .embedded_db => error.UnsupportedExtensionScope,
            };
        }
    };
}

fn extensionBatchBodyAlloc(alloc: std.mem.Allocator, writes_json: []const u8) ![]u8 {
    var parsed = try ant_json.parseFromSlice(ant_json.Value, alloc, writes_json, .{});
    defer parsed.deinit();
    if (parsed.value != .object) return error.InvalidExtensionWrite;
    const object = parsed.value.object;
    if (object.get("inserts") != null or object.get("deletes") != null or object.get("transforms") != null) {
        return try alloc.dupe(u8, writes_json);
    }
    const key = if (object.get("id")) |id_value| switch (id_value) {
        .string => |value| try alloc.dupe(u8, value),
        else => try extensionGeneratedKeyAlloc(alloc, writes_json),
    } else try extensionGeneratedKeyAlloc(alloc, writes_json);
    defer alloc.free(key);
    var writer: std.Io.Writer.Allocating = .init(alloc);
    errdefer writer.deinit();
    try writer.writer.writeAll("{\"inserts\":{");
    try std.json.Stringify.value(key, .{}, &writer.writer);
    try writer.writer.writeByte(':');
    try std.json.Stringify.value(parsed.value, .{}, &writer.writer);
    try writer.writer.writeAll("},\"sync_level\":\"full_index\"}");
    return try writer.toOwnedSlice();
}

fn extensionGeneratedKeyAlloc(alloc: std.mem.Allocator, bytes: []const u8) ![]u8 {
    return try std.fmt.allocPrint(alloc, "ext:{x}", .{std.hash.Wyhash.hash(0, bytes)});
}

fn extensionQueryBodyAlloc(alloc: std.mem.Allocator, query_json: []const u8) ![]u8 {
    var parsed = try ant_json.parseFromSlice(ant_json.Value, alloc, query_json, .{});
    defer parsed.deinit();
    const object = if (parsed.value == .object) parsed.value.object else return error.InvalidExtensionQuery;
    const limit = if (object.get("limit")) |value| switch (value) {
        .integer => |raw| @max(1, @min(raw, 100)),
        .float => |raw| @as(i64, @intFromFloat(@max(1, @min(raw, 100)))),
        else => 10,
    } else 10;
    var writer: std.Io.Writer.Allocating = .init(alloc);
    errdefer writer.deinit();
    try writer.writer.print("{{\"query\":{{\"match_all\":{{}}}},\"limit\":{d}}}", .{limit});
    return try writer.toOwnedSlice();
}

fn mcpResultFromExtensionJson(alloc: std.mem.Allocator, body: []u8) !mcp.CallToolResult {
    errdefer alloc.free(body);
    const parsed = try ant_json.parseFromSliceLeaky(ant_json.Value, alloc, body, .{});
    const is_error = parsed == .object and blk: {
        const ok = parsed.object.get("ok") orelse break :blk false;
        break :blk ok == .bool and !ok.bool;
    };
    return .{
        .is_error = is_error,
        .text = body,
        .structured = parsed,
    };
}

fn extensionRuntimeMemberVisible(installed_extensions: []const extension_domain.InstalledExtension, extension_name: []const u8) bool {
    for (installed_extensions) |installed| {
        if (!std.mem.eql(u8, installed.name, extension_name)) continue;
        return installed.status == .ready;
    }
    return false;
}

fn cloneValidMcpInputSchemaJson(alloc: std.mem.Allocator, schema_json: []const u8) !?[]u8 {
    var parsed = ant_json.parseFromSlice(ant_json.Value, alloc, schema_json, .{}) catch return null;
    defer parsed.deinit();
    if (parsed.value != .object) return null;
    return try alloc.dupe(u8, schema_json);
}

fn buildMcpInputSchema(alloc: std.mem.Allocator, spec: McpToolSpec) ![]u8 {
    if (spec.input_schema_json) |schema_json| {
        return (try cloneValidMcpInputSchemaJson(alloc, schema_json)) orelse error.InvalidMcpInputSchema;
    }

    var out = std.ArrayListUnmanaged(u8).empty;
    errdefer out.deinit(alloc);

    try out.appendSlice(alloc, "{\"type\":\"object\"");

    var required_count: usize = 0;
    for (spec.fields) |field| {
        if (field.required) required_count += 1;
    }
    if (required_count > 0) {
        try out.appendSlice(alloc, ",\"required\":[");
        var emitted: usize = 0;
        for (spec.fields) |field| {
            if (!field.required) continue;
            if (emitted != 0) try out.append(alloc, ',');
            try appendJsonString(alloc, &out, field.name);
            emitted += 1;
        }
        try out.append(alloc, ']');
    }

    try out.appendSlice(alloc, ",\"properties\":{");
    for (spec.fields, 0..) |field, i| {
        if (i != 0) try out.append(alloc, ',');
        try appendJsonString(alloc, &out, field.name);
        try out.append(alloc, ':');
        if (field.schema_json) |schema_json| {
            try out.appendSlice(alloc, schema_json);
            continue;
        }
        try out.appendSlice(alloc, "{\"type\":");
        try appendJsonString(alloc, &out, @tagName(field.schema_type));
        if (field.items_json) |items_json| {
            try out.appendSlice(alloc, ",\"items\":");
            try out.appendSlice(alloc, items_json);
        }
        if (field.description) |description| {
            try out.appendSlice(alloc, ",\"description\":");
            try appendJsonString(alloc, &out, description);
        }
        if (field.default_json) |default_json| {
            try out.appendSlice(alloc, ",\"default\":");
            try out.appendSlice(alloc, default_json);
        }
        try out.append(alloc, '}');
    }
    if (spec.table_argument != null) {
        if (spec.fields.len > 0) try out.append(alloc, ',');
        try out.appendSlice(alloc, "\"database\":{\"type\":\"string\",\"default\":\"default\"},\"namespace\":{\"type\":\"string\",\"default\":\"public\"}");
    }
    try out.appendSlice(alloc, "}}");
    return try out.toOwnedSlice(alloc);
}

pub fn executeA2aRequest(
    server_ptr: anytype,
    authorization: ?[]const u8,
    body: []const u8,
    query_embedding_security_scope: anytype,
    authenticated_identity: anytype,
) !contextual_operations.OwnedResponse {
    var arena_impl = std.heap.ArenaAllocator.init(server_ptr.alloc);
    defer arena_impl.deinit();
    var dispatcher = try buildA2aDispatcher(
        server_ptr,
        arena_impl.allocator(),
        authorization,
        query_embedding_security_scope,
        authenticated_identity,
    );
    if (authenticated_identity) |user| dispatcher.task_authority = try user.a2aTaskAuthority(arena_impl.allocator());
    if (isJsonRpcMethod(arena_impl.allocator(), body, "message/stream")) {
        var sink = A2aSseSink{};
        defer sink.out.deinit(server_ptr.alloc);
        try dispatcher.handleJsonRpcStream(server_ptr.alloc, body, sink.iface());
        try sink.out.appendSlice(server_ptr.alloc, "event: done\ndata: {}\n\n");
        return .{
            .content_type = "text/event-stream",
            .body = try sink.out.toOwnedSlice(server_ptr.alloc),
        };
    }
    return contextual_operations.json(try dispatcher.handleJsonRpc(server_ptr.alloc, body), false);
}

const A2aSseSink = struct {
    out: std.ArrayListUnmanaged(u8) = .empty,

    fn iface(self: *@This()) a2a.StreamSink {
        return .{ .ptr = self, .emit_fn = emit };
    }

    fn emit(ptr: *anyopaque, alloc: std.mem.Allocator, event: std.json.Value) !void {
        const self: *@This() = @ptrCast(@alignCast(ptr));
        try appendSseJsonEvent(alloc, &self.out, "message", event);
    }
};

/// Build the A2A card as an owned application result. The caller owns the
/// returned JSON with `server_ptr.alloc`.
pub fn a2aCardJsonAlloc(
    server_ptr: anytype,
    query_embedding_security_scope: anytype,
    authenticated_identity: anytype,
) ![]u8 {
    var arena_impl = std.heap.ArenaAllocator.init(server_ptr.alloc);
    defer arena_impl.deinit();
    var dispatcher = try buildA2aDispatcher(
        server_ptr,
        arena_impl.allocator(),
        null,
        query_embedding_security_scope,
        authenticated_identity,
    );
    const card = try dispatcher.agentCard(arena_impl.allocator());
    return stringifyJsonValue(server_ptr.alloc, card);
}

fn buildA2aDispatcher(
    server_ptr: anytype,
    dispatcher_alloc: std.mem.Allocator,
    authorization: ?[]const u8,
    query_embedding_security_scope: anytype,
    authenticated_identity: anytype,
) !a2a.Dispatcher {
    const Server = @TypeOf(server_ptr);
    const HandlerKind = enum { query_builder, retrieval, research };
    const HandlerContext = struct {
        server: Server,
        authorization: ?[]const u8,
        query_embedding_security_scope: @TypeOf(query_embedding_security_scope),
        authenticated_identity: @TypeOf(authenticated_identity),
        kind: HandlerKind,

        fn iface(ctx: *@This()) a2a.AgentHandler {
            return .{
                .ptr = ctx,
                .skill_id_fn = skillId,
                .skill_fn = skill,
                .execute_fn = @This().execute,
            };
        }

        fn skillId(ptr: *anyopaque) []const u8 {
            const ctx: *@This() = @ptrCast(@alignCast(ptr));
            return switch (ctx.kind) {
                .query_builder => "query-builder",
                .retrieval => "retrieval",
                .research => "research",
            };
        }

        fn skill(ptr: *anyopaque, _: std.mem.Allocator) !a2a.Skill {
            const ctx: *@This() = @ptrCast(@alignCast(ptr));
            return switch (ctx.kind) {
                .query_builder => .{ .id = "query-builder", .name = "Query Builder", .description = "Translate natural language into Antfly query requests", .tags = &.{ "antfly", "query" } },
                .retrieval => .{ .id = "retrieval", .name = "Retrieval", .description = "Run Antfly retrieval and generation workflows", .tags = &.{ "antfly", "retrieval" } },
                .research => .{ .id = "research", .name = "Research", .description = "Plan, research in parallel and write a cited report over Antfly tables and the web", .tags = &.{ "antfly", "research" } },
            };
        }

        fn execute(ptr: *anyopaque, alloc: std.mem.Allocator, request_ctx: a2a.RequestContext, queue: *a2a.EventQueue) !void {
            const ctx: *@This() = @ptrCast(@alignCast(ptr));
            return switch (ctx.kind) {
                .query_builder => try ctx.executeQueryBuilder(alloc, request_ctx, queue),
                .retrieval => try ctx.executeRetrieval(alloc, request_ctx, queue),
                .research => try ctx.executeResearch(alloc, request_ctx, queue),
            };
        }

        fn executeQueryBuilder(ctx: *@This(), alloc: std.mem.Allocator, request_ctx: a2a.RequestContext, queue: *a2a.EventQueue) !void {
            const text = try a2a.messageText(alloc, request_ctx.message);
            var body = std.json.ObjectMap.empty;
            try body.put(alloc, "intent", .{ .string = text });
            if (a2a.firstDataPart(request_ctx.message)) |data| {
                if (data == .object) {
                    if (jsonStringObjectField(data.object, "table")) |table| try body.put(alloc, "table", .{ .string = table });
                    if (data.object.get("context")) |context| try body.put(alloc, "context", context);
                }
            }
            const body_json = try stringifyJsonValue(alloc, .{ .object = body });
            var resp = try ctx.server.executeQueryBuilderAgent(body_json, ctx.authenticated_identity);
            defer resp.deinit(ctx.server.alloc);
            if (resp.status < 200 or resp.status >= 300) {
                try queue.status(alloc, request_ctx.task_id, request_ctx.context_id, "failed", resp.body);
                return;
            }
            const parsed: std.json.Value = ant_json.parseFromSliceLeaky(ant_json.Value, alloc, resp.body, .{}) catch .{ .string = resp.body };
            try queue.artifact(alloc, request_ctx.task_id, request_ctx.context_id, "query", try a2a.dataPart(alloc, parsed));
            try queue.status(alloc, request_ctx.task_id, request_ctx.context_id, "completed", "query built");
        }

        /// Research data parts may carry `queries` (or a `table`), and the
        /// research request's `generator`, `chain`, `steps`, `budget`, `tools`
        /// and `agent_knowledge`. The run is non-interactive.
        fn executeResearch(ctx: *@This(), alloc: std.mem.Allocator, request_ctx: a2a.RequestContext, queue: *a2a.EventQueue) !void {
            const text = try a2a.messageText(alloc, request_ctx.message);
            var body = std.json.ObjectMap.empty;
            try body.put(alloc, "query", .{ .string = text });
            try body.put(alloc, "stream", .{ .bool = true });
            try body.put(alloc, "interactive", .{ .bool = false });
            var queries = std.json.Array.init(alloc);
            if (a2a.firstDataPart(request_ctx.message)) |data| {
                if (data == .object) {
                    if (data.object.get("queries")) |value| {
                        if (value == .array) queries = value.array;
                    } else if (jsonStringObjectField(data.object, "table")) |table| {
                        var query_obj = std.json.ObjectMap.empty;
                        try query_obj.put(alloc, "table", .{ .string = table });
                        try queries.append(.{ .object = query_obj });
                    }
                    inline for (.{ "generator", "chain", "steps", "budget", "tools", "agent_knowledge", "research_state" }) |field| {
                        if (data.object.get(field)) |value| try body.put(alloc, field, value);
                    }
                }
            }
            try body.put(alloc, "queries", .{ .array = queries });
            const body_json = try stringifyJsonValue(alloc, .{ .object = body });
            try ctx.server.executeA2aResearch(
                alloc,
                body_json,
                request_ctx.task_id,
                request_ctx.context_id,
                queue,
                ctx.query_embedding_security_scope,
                ctx.authenticated_identity,
            );
        }

        fn executeRetrieval(ctx: *@This(), alloc: std.mem.Allocator, request_ctx: a2a.RequestContext, queue: *a2a.EventQueue) !void {
            const text = try a2a.messageText(alloc, request_ctx.message);
            var body = std.json.ObjectMap.empty;
            try body.put(alloc, "query", .{ .string = text });
            try body.put(alloc, "stream", .{ .bool = false });
            if (a2a.firstDataPart(request_ctx.message)) |data| {
                if (data == .object) {
                    if (data.object.get("queries")) |queries| {
                        try body.put(alloc, "queries", queries);
                    } else if (jsonStringObjectField(data.object, "table")) |table| {
                        var query_obj = std.json.ObjectMap.empty;
                        try query_obj.put(alloc, "table", .{ .string = table });
                        var full_text = std.json.ObjectMap.empty;
                        try full_text.put(alloc, "query", .{ .string = text });
                        try query_obj.put(alloc, "full_text_search", .{ .object = full_text });
                        try query_obj.put(alloc, "limit", .{ .integer = (try jsonIntObjectField(alloc, data.object, "limit")) orelse 5 });
                        var queries = std.json.Array.init(alloc);
                        try queries.append(.{ .object = query_obj });
                        try body.put(alloc, "queries", .{ .array = queries });
                    }
                    if (data.object.get("steps")) |steps| try body.put(alloc, "steps", steps);
                    if (try jsonIntObjectField(alloc, data.object, "max_internal_iterations")) |max_iterations| try body.put(alloc, "max_internal_iterations", .{ .integer = max_iterations });
                }
            }
            const body_json = try stringifyJsonValue(alloc, .{ .object = body });
            try ctx.server.executeA2aRetrieval(
                alloc,
                body_json,
                request_ctx.task_id,
                request_ctx.context_id,
                queue,
                ctx.query_embedding_security_scope,
                ctx.authenticated_identity,
            );
        }
    };

    var dispatcher = a2a.Dispatcher{
        .io = server_ptr.inferenceIo(),
        .name = "Antfly",
        .version = "1.0.0",
        .base_url = routes.Routes.a2a,
        .task_store = server_ptr.a2a_tasks.iface(),
    };
    const contexts = try dispatcher_alloc.alloc(HandlerContext, 3);
    contexts[0] = .{
        .server = server_ptr,
        .authorization = authorization,
        .query_embedding_security_scope = query_embedding_security_scope,
        .authenticated_identity = authenticated_identity,
        .kind = .query_builder,
    };
    contexts[1] = .{
        .server = server_ptr,
        .authorization = authorization,
        .query_embedding_security_scope = query_embedding_security_scope,
        .authenticated_identity = authenticated_identity,
        .kind = .retrieval,
    };
    contexts[2] = .{
        .server = server_ptr,
        .authorization = authorization,
        .query_embedding_security_scope = query_embedding_security_scope,
        .authenticated_identity = authenticated_identity,
        .kind = .research,
    };
    for (contexts) |*context| try dispatcher.addHandler(dispatcher_alloc, context.iface());
    return dispatcher;
}

fn contextualResponseFromMcpResult(alloc: std.mem.Allocator, result: mcp.HttpResult) !contextual_operations.OwnedResponse {
    var headers = try alloc.alloc(contextual_operations.Header, result.headers.len);
    var initialized: usize = 0;
    errdefer {
        for (headers[0..initialized]) |*header| header.deinit(alloc);
        alloc.free(headers);
    }
    for (headers, result.headers) |*out, header| {
        const name = try alloc.dupe(u8, header.name);
        const value = alloc.dupe(u8, header.value) catch |err| {
            alloc.free(name);
            return err;
        };
        out.* = .{
            .name = name,
            .value = value,
        };
        initialized += 1;
    }
    const body = try alloc.dupe(u8, result.body);
    return .{
        .status = result.status,
        .content_type = result.content_type,
        .headers = headers,
        .body = body,
    };
}

fn isJsonRpcMethod(alloc: std.mem.Allocator, body: []const u8, method_name: []const u8) bool {
    var parsed = ant_json.parseFromSlice(ant_json.Value, alloc, body, .{}) catch return false;
    defer parsed.deinit();
    const request = parsed.value;
    if (request != .object) return false;
    const method = jsonStringObjectField(request.object, "method") orelse return false;
    return std.mem.eql(u8, method, method_name);
}

fn appendSseJsonEvent(alloc: std.mem.Allocator, out: *std.ArrayListUnmanaged(u8), event_name: []const u8, value: std.json.Value) !void {
    const body = try stringifyJsonValue(alloc, value);
    defer alloc.free(body);
    try out.appendSlice(alloc, "event: ");
    try out.appendSlice(alloc, event_name);
    try out.appendSlice(alloc, "\n");
    try out.appendSlice(alloc, "data: ");
    try out.appendSlice(alloc, body);
    try out.appendSlice(alloc, "\n\n");
}

fn appendRestoreOptions(alloc: std.mem.Allocator, args: std.json.Value, body: *std.json.ObjectMap) !void {
    // Preserve the operator's selected portable manifest through the MCP
    // adapter. An invalid pin must never turn into an unpinned restore.
    if (args.object.get("tableManifestSha256")) |pin| {
        if (args.object.contains("destinationPrimaryKeyPolicyId") or pin != .string or
            pin.string.len != 64 or std.mem.indexOfNone(u8, pin.string, "0123456789abcdef") != null)
            return error.InvalidManifestPin;
        try body.put(alloc, "table_manifest_sha256", pin);
    }
    if (args.object.get("destinationPrimaryKeyPolicyId")) |policy| {
        if (policy != .string or policy.string.len != 32 or
            std.mem.indexOfNone(u8, policy.string, "0123456789abcdef") != null)
            return error.InvalidDestinationPolicy;
        try body.put(alloc, "destination_primary_key_policy_id", policy);
    }
    // Mapping entries already use the HTTP schema's snake_case field names.
    if (args.object.get("routineMappings")) |mappings| {
        if (mappings != .array) return error.InvalidRoutineMappings;
        try body.put(alloc, "routine_mappings", mappings);
    }
}

test "MCP restore forwards destination policy alternatives and rejects unbound manifest pins" {
    const t = std.testing;
    const pin = "0123456789abcdef0123456789abcdef0123456789abcdef0123456789abcdef";
    const valid = "{\"tableManifestSha256\":\"" ++ pin ++ "\"}";
    const args = try std.json.parseFromSlice(std.json.Value, t.allocator, valid, .{});
    defer args.deinit();
    var body = std.json.ObjectMap.empty;
    defer body.deinit(t.allocator);
    try appendRestoreOptions(t.allocator, args.value, &body);
    try t.expectEqualStrings(pin, body.get("table_manifest_sha256").?.string);
    try t.expectEqual(1, body.count());
    for ([_][]const u8{
        "{\"tableManifestSha256\":null}",
        "{\"tableManifestSha256\":1}",
        "{\"tableManifestSha256\":\"\"}",
        "{\"tableManifestSha256\":\"" ++ pin[1..] ++ "\"}",
        "{\"tableManifestSha256\":\"A" ++ pin[1..] ++ "\"}",
        "{\"tableManifestSha256\":\"" ++ pin ++ "0\"}",
        "{\"tableManifestSha256\":\"" ++ pin ++ "\",\"destinationPrimaryKeyPolicyId\":\"" ++ pin[0..32] ++ "\"}",
    }) |raw| {
        const invalid = try std.json.parseFromSlice(std.json.Value, t.allocator, raw, .{});
        defer invalid.deinit();
        body.clearRetainingCapacity();
        try t.expectError(error.InvalidManifestPin, appendRestoreOptions(t.allocator, invalid.value, &body));
        try t.expectEqual(0, body.count());
    }
}

test "MCP restore forwards destination policy and routine mappings without falling back on malformed options" {
    const alloc = std.testing.allocator;
    var body = std.json.ObjectMap.empty;
    defer body.deinit(alloc);
    const policy = "0123456789abcdef0123456789abcdef";
    const args = try std.json.parseFromSlice(std.json.Value, alloc,
        \\{"destinationPrimaryKeyPolicyId":"0123456789abcdef0123456789abcdef",
        \\"routineMappings":[{"source_metadata_incarnation":"0123456789abcdef0123456789abcdef","source_routine_id":"1","destination_routine_id":"2"}]}
    , .{});
    defer args.deinit();
    try appendRestoreOptions(alloc, args.value, &body);
    try std.testing.expectEqualStrings(policy, body.get("destination_primary_key_policy_id").?.string);
    const mapping = body.get("routine_mappings").?.array.items[0];
    try std.testing.expectEqualStrings("2", jsonStringArg(mapping, "destination_routine_id").?);
    for ([_][]const u8{ "{\"destinationPrimaryKeyPolicyId\":null}", "{\"destinationPrimaryKeyPolicyId\":1}", "{\"destinationPrimaryKeyPolicyId\":\"bad\"}" }) |raw| {
        const invalid = try std.json.parseFromSlice(std.json.Value, alloc, raw, .{});
        defer invalid.deinit();
        try std.testing.expectError(error.InvalidDestinationPolicy, appendRestoreOptions(alloc, invalid.value, &body));
    }
    const invalid = try std.json.parseFromSlice(std.json.Value, alloc, "{\"routineMappings\":null}", .{});
    defer invalid.deinit();
    try std.testing.expectError(error.InvalidRoutineMappings, appendRestoreOptions(alloc, invalid.value, &body));
}

fn jsonStringArg(value: std.json.Value, key: []const u8) ?[]const u8 {
    if (value != .object) return null;
    return jsonStringObjectField(value.object, key);
}

fn jsonStringObjectField(object: anytype, key: []const u8) ?[]const u8 {
    const value = object.get(key) orelse return null;
    return switch (value) {
        .string => |text| text,
        else => null,
    };
}

fn jsonIntArg(alloc: std.mem.Allocator, value: std.json.Value, key: []const u8) !?i64 {
    if (value != .object) return error.InvalidParams;
    return jsonIntObjectField(alloc, value.object, key);
}

fn jsonIntObjectField(alloc: std.mem.Allocator, object: anytype, key: []const u8) !?i64 {
    const value = object.get(key) orelse return null;
    // MCP integer arguments are counts and dimensions. Missing values may
    // default; present values must be exact, nonnegative, bounded integers.
    // Reuse the decimal contract instead of rounding/truncating through f64.
    const integer = @import("antfly_jsonschema").unsignedInteger(alloc, value, std.math.maxInt(i64)) catch |err| switch (err) {
        error.OutOfMemory => return err,
        else => return error.InvalidParams,
    };
    return @intCast(integer);
}

fn jsonBoolArg(value: std.json.Value, key: []const u8) ?bool {
    if (value != .object) return null;
    const raw = value.object.get(key) orelse return null;
    return switch (raw) {
        .bool => |flag| flag,
        else => null,
    };
}

fn jsonValueArg(value: std.json.Value, key: []const u8) ?std.json.Value {
    if (value != .object) return null;
    const raw = value.object.get(key) orelse return null;
    // MCP clients and generated SDKs commonly serialize unset optionals as
    // JSON null. Treat that exactly like omission across every tool instead
    // of making each handler grow its own compatibility exception.
    return if (raw == .null) null else raw;
}

fn hasNonRawQueryArg(args: std.json.Value) bool {
    if (args != .object) return false;
    var it = args.object.iterator();
    while (it.next()) |entry| {
        const key = entry.key_ptr.*;
        if (std.mem.eql(u8, key, "tableName") or std.mem.eql(u8, key, "database") or std.mem.eql(u8, key, "namespace") or std.mem.eql(u8, key, "queryRequest")) continue;
        // Generated SDKs commonly serialize unset optional properties as null.
        // Raw mode treats those values as absent while still rejecting an
        // actual shorthand value that could make request precedence ambiguous.
        if (entry.value_ptr.* == .null) continue;
        return true;
    }
    return false;
}

fn putFullTextSearch(
    alloc: std.mem.Allocator,
    body: *std.json.ObjectMap,
    match: []const u8,
    field: ?[]const u8,
) !void {
    var full_text_obj = std.json.ObjectMap.empty;
    if (field) |field_name| {
        if (field_name.len != 0) {
            try full_text_obj.put(alloc, "match", .{ .string = match });
            try full_text_obj.put(alloc, "field", .{ .string = field_name });
            try body.put(alloc, "full_text_search", .{ .object = full_text_obj });
            return;
        }
    }
    try full_text_obj.put(alloc, "query", .{ .string = match });
    try body.put(alloc, "full_text_search", .{ .object = full_text_obj });
}

fn putFullTextSearchArg(
    alloc: std.mem.Allocator,
    body: *std.json.ObjectMap,
    args: std.json.Value,
) !void {
    if (jsonValueArg(args, "full_text_search")) |full_text| {
        if (full_text != .null) try body.put(alloc, "full_text_search", full_text);
        return;
    }
    if (jsonValueArg(args, "fullTextSearch")) |full_text| {
        switch (full_text) {
            .string => |text| if (text.len != 0) try putFullTextSearch(alloc, body, text, jsonStringArg(args, "fullTextSearchField")),
            .object => try body.put(alloc, "full_text_search", full_text),
            .null => {},
            else => return error.InvalidParams,
        }
    }
}

fn stringifyJsonValue(alloc: std.mem.Allocator, value: std.json.Value) ![]u8 {
    return @import("antfly-json").stringifyValueAlloc(alloc, value);
}

fn appendJsonString(alloc: std.mem.Allocator, out: *std.ArrayListUnmanaged(u8), text: []const u8) !void {
    const encoded = try stringifyJsonValue(alloc, .{ .string = text });
    defer alloc.free(encoded);
    try out.appendSlice(alloc, encoded);
}

fn mcpError(alloc: std.mem.Allocator, text: []const u8) !mcp.CallToolResult {
    return .{
        .is_error = true,
        .text = try alloc.dupe(u8, text),
    };
}

fn mcpResultFromOwnedResponse(alloc: std.mem.Allocator, resp: contextual_operations.OwnedResponse) !mcp.CallToolResult {
    if (resp.status < 200 or resp.status >= 300) {
        return .{
            .is_error = true,
            .text = try alloc.dupe(u8, resp.body),
        };
    }
    var structured: ?std.json.Value = null;
    if (std.mem.indexOf(u8, resp.content_type, "json") != null and resp.body.len != 0) {
        structured = @import("antfly-json").parseValueLosslessLeaky(alloc, resp.body) catch null;
    }
    return .{
        .text = try alloc.dupe(u8, if (resp.body.len == 0) "ok" else resp.body),
        .structured = structured,
    };
}

test "native memory MCP numeric helpers accept only exact bounded integer arguments" {
    var arena = std.heap.ArenaAllocator.init(std.testing.allocator);
    defer arena.deinit();
    const a = arena.allocator();
    for ([_][]const u8{ "2.0", "2e0", "2", "9007199254740993.0", "9223372036854775807.0" }, [_]i64{ 2, 2, 2, 9007199254740993, std.math.maxInt(i64) }) |raw, expected| {
        const input = try @import("antfly-json").parseValueLosslessLeaky(a, try std.fmt.allocPrint(a, "{{\"limit\":{s}}}", .{raw}));
        try std.testing.expectEqual(expected, (try jsonIntArg(a, input, "limit")).?);
    }
    for ([_][]const u8{ "1.0000000000000001", "9223372036854775808", "1e100000", "1e-400", "-1.0", "true", "null", "\"2\"" }) |raw| {
        const input = try @import("antfly-json").parseValueLosslessLeaky(a, try std.fmt.allocPrint(a, "{{\"limit\":{s}}}", .{raw}));
        try std.testing.expectError(error.InvalidParams, jsonIntArg(a, input, "limit"));
    }
    const empty = try @import("antfly-json").parseValueLosslessLeaky(a, "{}");
    try std.testing.expectEqual(@as(?i64, null), try jsonIntArg(a, empty, "limit"));
    const raw = "{\"value\":1.0000000000000001}";
    const result = try mcpResultFromOwnedResponse(a, .{ .status = 200, .content_type = "application/json", .body = try a.dupe(u8, raw) });
    try std.testing.expectEqualStrings("1.0000000000000001", result.structured.?.object.get("value").?.number_string);
}

test "trusted principal table operations creation discovery never grants mutation authority" {
    const alloc = std.testing.allocator;
    const permissions = [_]usermgr.Permission{};
    const Identity = struct { permissions: []const usermgr.Permission, mcp_creation_discovery: bool };
    const identity: ?Identity = .{ .permissions = &permissions, .mcp_creation_discovery = true };
    const args = try std.json.parseFromSlice(std.json.Value, alloc, "{\"tableName\":\"new_table\"}", .{});
    defer args.deinit();
    for (mcp_tool_specs) |spec| {
        if (spec.kind == .create_table or spec.kind == .restore) {
            try std.testing.expect(mcpToolVisibleForIdentity(spec, identity));
            try std.testing.expect(!mcpToolInvocationAllowed(spec, args.value, &permissions));
        } else if (spec.kind == .drop_table) {
            try std.testing.expect(!mcpToolVisibleForIdentity(spec, identity));
        }
    }
}
