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
const record_json = @import("antfly-json").internal;
const TestDirectory = @import("antfly_local_sources").common_test_directory.TestDirectory;
const platform_time = @import("antfly_platform").time;
const ant_json = @import("antfly-json");
const cluster = @import("cluster.zig");
const metadata_mod = @import("../metadata/domain.zig");
const route_metadata_api = @import("../metadata/api.zig");
const metadata_transition_state = @import("../metadata/transition_state.zig");
const db_api = @import("antfly_source_root").antfly_sources.physical_db;
const db_mod = @import("antfly_local_sources").storage_db_selected_root.db;
const http_common = @import("antfly_local_sources").common_http_http_common;
const write_outcome = @import("../replication/write_outcome.zig");
const http_route_helpers = @import("http_route_helpers.zig");
const internal_batch_forwarding = @import("internal_batch_forwarding.zig");
const algebraic_partials_wire = @import("algebraic_partials_wire.zig");
const distributed_stats_mod = @import("antfly_local_sources").search_distributed_stats;
const routes = @import("http_routes.zig");
const raft_routes = @import("../raft/transport/routes.zig");
const txn_api = @import("distributed_txn.zig");
const txn_contract = @import("antfly_local_sources").api_distributed_txn_contract;
const table_writes_api = @import("antfly_local_sources").api_table_write_source;
const test_contract_helpers = @import("test_contract_helpers.zig");
const transactions_api = @import("transactions.zig");
const metadata_openapi = @import("antfly_metadata_openapi");
const query_response = @import("antfly_local_sources").api_query_response;
const backup_contract = @import("antfly_local_sources").api_backup_contract;
const internal_service_auth = @import("internal_service_auth.zig");

const transition_control_rpc_timeout_ms: u32 = 5_000;
// Activation acknowledgement performs bounded in-memory admission only. A
// slower peer is unhealthy or no longer the leader; retrying through routing
// is preferable to convoying unrelated index lifecycle work.
const index_activation_rpc_timeout_ms: u32 = 1_000;

fn parseJsonBody(comptime T: type, alloc: std.mem.Allocator, body: []const u8) !std.json.Parsed(T) {
    return try record_json.parseFromSlice(T, alloc, body, .{});
}

fn isUriUnreserved(ch: u8) bool {
    return (ch >= 'A' and ch <= 'Z') or
        (ch >= 'a' and ch <= 'z') or
        (ch >= '0' and ch <= '9') or
        ch == '-' or ch == '.' or ch == '_' or ch == '~';
}

pub fn percentEncodePathComponent(alloc: std.mem.Allocator, value: []const u8) ![]u8 {
    var out = std.ArrayListUnmanaged(u8).empty;
    errdefer out.deinit(alloc);
    for (value) |ch| {
        if (isUriUnreserved(ch)) {
            try out.append(alloc, ch);
        } else {
            var buf: [3]u8 = undefined;
            const encoded = try std.fmt.bufPrint(&buf, "%{X:0>2}", .{ch});
            try out.appendSlice(alloc, encoded);
        }
    }
    return try out.toOwnedSlice(alloc);
}

/// Raw preparation already limits retained source documents to 16 MiB.
/// The wire additionally accommodates worst-case JSON string escaping, every
/// distinct null field name (a subset of document keys), and framing.
pub const TypedLookup = struct {
    pub const max_document_bytes = 16 * 1024 * 1024;
    pub const max_response_bytes = 8 * max_document_bytes + 4096;

    pub fn requireCanonical(json: []const u8, fields: []const []const u8) !void {
        if (json.len > max_document_bytes or fields.len > json.len) return error.InvalidResponse;
        var total: usize = 0;
        for (fields, 0..) |field, i| {
            if (field.len == 0 or field.len > json.len -| total or !std.unicode.utf8ValidateSlice(field)) return error.InvalidResponse;
            total += field.len;
            if (i != 0 and std.mem.order(u8, fields[i - 1], field) != .lt) return error.InvalidResponse;
        }
    }
};

pub const LookupResponse = struct {
    status: u16 = 200,
    version: ?[]u8 = null,
    expected_content_digest: ?[32]u8 = null,
    json_null_fields: []const []const u8 = &.{},
    body: []u8,

    pub fn deinit(self: *LookupResponse, alloc: std.mem.Allocator) void {
        if (self.version) |version| alloc.free(version);
        alloc.free(self.body);
        for (self.json_null_fields) |field| alloc.free(field);
        if (self.json_null_fields.len != 0) alloc.free(self.json_null_fields);
        self.* = undefined;
    }
};

pub const ScanResponse = struct {
    body: []u8,

    pub fn deinit(self: *ScanResponse, alloc: std.mem.Allocator) void {
        alloc.free(self.body);
        self.* = undefined;
    }
};

pub const RepairCancelStateResponse = struct {
    cancel_requested: bool = false,
};

/// Semantic result of a pre-decision transaction request. Only an explicit
/// server marker enters the retryable channel; transport errors and unmarked
/// HTTP statuses cannot masquerade as proof that no mutation was proposed.
pub const TxnPreDecisionOutcome = enum {
    applied,
    not_proposed,
};

pub const QueryResponse = struct {
    owner_allocator: ?std.mem.Allocator = null,
    content_type: ?[]u8 = null,
    identity_read_generation: ?u64 = null,
    body: []u8,

    pub fn deinit(self: *QueryResponse, alloc: std.mem.Allocator) void {
        const owner = self.owner_allocator orelse alloc;
        if (self.content_type) |content_type| owner.free(content_type);
        if (self.body.len > 0) owner.free(self.body);
        self.* = undefined;
    }
};

const RuntimePreflightSummaryWire = struct {
    result_refs: []const []const u8 = &.{},
    graph_query_order: []const []const u8 = &.{},
    text_indexes: []const db_mod.TextIndexEstimate = &.{},
    embedding_indexes: []const db_mod.EmbeddingIndexEstimate = &.{},
    graph_indexes: []const db_mod.GraphIndexEstimate = &.{},
    text_query_stats: []const db_mod.TextFieldStats = &.{},
    doc_id_value_count: u32 = 0,
    filter_id_count: u32 = 0,
    exclude_id_count: u32 = 0,
    numeric_range_clause_count: u32 = 0,
    term_range_clause_count: u32 = 0,
    ip_range_clause_count: u32 = 0,
    bool_field_clause_count: u32 = 0,
    geo_filter_clause_count: u32 = 0,
    positive_id_result_upper_bound: ?u32 = null,
    structured_filter_doc_count_estimate: ?u64 = null,
    structured_filter_doc_count_lower_bound: ?u64 = null,
    structured_filter_doc_count_sample_estimate: ?u64 = null,
    structured_filter_count_exact: bool = false,
    structured_filter_count_sample_size: u32 = 0,
    structured_filter_count_budget_limit: ?u64 = null,
    text_result_upper_bound: ?u32 = null,
    text_term_doc_freq_total: u64 = 0,
    corpus_doc_count_estimate: ?u64 = null,
    selectivity_lower_bound_ratio: ?f32 = null,
    selectivity_sample_ratio: ?f32 = null,
    selectivity_upper_bound_ratio: ?f32 = null,
    result_doc_upper_bound: ?u32 = null,
    result_doc_estimate: ?u32 = null,
    shard_result_window: u32 = 0,
    shard_result_window_total: u64 = 0,
    stored_projection_doc_upper_bound_total: u64 = 0,
    effective_stored_projection_doc_estimate_total: ?u64 = null,
    effective_stored_projection_doc_upper_bound_total: u64 = 0,
    rerank_doc_upper_bound: u32 = 0,
    effective_rerank_doc_estimate: ?u32 = null,
    effective_rerank_doc_upper_bound: u32 = 0,
    aggregation_may_scan_full_results: bool = false,
    aggregation_second_pass_doc_estimate: ?u32 = null,
    aggregation_second_pass_doc_upper_bound: ?u32 = null,
    shard_count: u32 = 0,
    remote_shard_count: u32 = 0,
    dense_query_count: u32 = 0,
    vector_worker_candidate_count: u32 = 0,
    vector_worker_fallback_count: u32 = 0,
    vector_worker_filter_constraint_count: u32 = 0,
    vector_worker_requires_algebraic_filter_resolution: bool = false,
    dense_effective_k_total: u64 = 0,
    dense_search_width_total: u64 = 0,
    dense_search_width_max: u32 = 0,
    dense_epsilon_max: f32 = 0,
};

const QueryPreflightRequestWire = struct {
    query_request: std.json.Value,
    max_work: u32 = 0,
};

pub const RetrievalAgentResponse = struct {
    content_type: ?[]u8 = null,
    body: []u8,

    pub fn deinit(self: *RetrievalAgentResponse, alloc: std.mem.Allocator) void {
        if (self.content_type) |content_type| alloc.free(content_type);
        alloc.free(self.body);
        self.* = undefined;
    }
};

pub const BatchResponse = struct {
    owner_allocator: ?std.mem.Allocator = null,
    status: u16,
    body: []u8,

    pub fn deinit(self: *BatchResponse, alloc: std.mem.Allocator) void {
        if (self.body.len > 0) (self.owner_allocator orelse alloc).free(self.body);
        self.* = undefined;
    }
};

pub const TransactionResponse = struct {
    status: u16,
    body: []u8,

    pub fn deinit(self: *TransactionResponse, alloc: std.mem.Allocator) void {
        alloc.free(self.body);
        self.* = undefined;
    }
};

pub const TransactionBeginResponse = struct {
    body: []u8,

    pub fn deinit(self: *TransactionBeginResponse, alloc: std.mem.Allocator) void {
        alloc.free(self.body);
        self.* = undefined;
    }
};

pub const TransactionStageResponse = struct {
    status: u16,
    body: []u8,

    pub fn deinit(self: *TransactionStageResponse, alloc: std.mem.Allocator) void {
        alloc.free(self.body);
        self.* = undefined;
    }
};

pub const TransactionSavepointResponse = struct {
    status: u16,
    body: []u8,

    pub fn deinit(self: *TransactionSavepointResponse, alloc: std.mem.Allocator) void {
        alloc.free(self.body);
        self.* = undefined;
    }
};

pub const TableMutationOutcome = enum {
    applied,
    committed_visibility_pending,
    committed_superseded,
    committed_repair_required,
    committed_repair_unavailable,
    /// The server returned a committed 202 outcome newer than this client.
    /// Retaining that boundary prevents an unsafe automatic replay.
    committed_unknown,
};

pub const TablesResponse = struct {
    status: u16 = 200,
    outcome: TableMutationOutcome = .applied,
    body: []u8,

    pub fn deinit(self: *TablesResponse, alloc: std.mem.Allocator) void {
        alloc.free(self.body);
        self.* = undefined;
    }
};

fn tableMutationOutcome(alloc: std.mem.Allocator, status: u16, body: []const u8) !TableMutationOutcome {
    if (status == 200 or status == 204) return .applied;
    if (status != 202) return error.UnexpectedHttpStatus;
    const Wire = struct { status: []const u8 };
    var parsed = record_reader.parseFromSlice(Wire, alloc, body, .{ .ignore_unknown_fields = true }) catch
        return .committed_unknown;
    defer parsed.deinit();
    if (std.mem.eql(u8, parsed.value.status, "committed_visibility_pending"))
        return .committed_visibility_pending;
    if (std.mem.eql(u8, parsed.value.status, "committed_superseded"))
        return .committed_superseded;
    if (std.mem.eql(u8, parsed.value.status, "committed_repair_required"))
        return .committed_repair_required;
    if (std.mem.eql(u8, parsed.value.status, "committed_repair_unavailable"))
        return .committed_repair_unavailable;
    return .committed_unknown;
}

pub const LoadBalancedTablesResponse = struct {
    body: []u8,
    endpoint_index: usize,
    attempts: usize,

    pub fn deinit(self: *LoadBalancedTablesResponse, alloc: std.mem.Allocator) void {
        alloc.free(self.body);
        self.* = undefined;
    }
};

pub const EmptyResponse = struct {
    status: u16 = 204,
    outcome: TableMutationOutcome = .applied,

    pub fn deinit(_: *EmptyResponse, _: std.mem.Allocator) void {}
};

test "private index claim client requires service credentials preserves binary values and never replays conflicts" {
    const alloc = std.testing.allocator;
    const execution = @import("relational_index/owner_execution.zig");
    const Fixture = struct {
        calls: usize = 0,
        status: u16 = 200,
        failure: []const u8 = "UniqueConstraintViolation",
        fn execute(ptr: *anyopaque, a: std.mem.Allocator, request: http_common.HttpRequest) !http_common.HttpResponse {
            const self: *@This() = @ptrCast(@alignCast(ptr));
            self.calls += 1;
            try std.testing.expect(request.header(internal_service_auth.header_name) != null);
            const budget = try std.fmt.parseUnsigned(u32, request.header(execution.claim_remaining_ms_header).?, 10);
            try std.testing.expect(budget > 0 and budget <= execution.max_claim_budget_ms);
            try std.testing.expectEqual(budget, request.timeout_ms);
            try std.testing.expect(std.mem.endsWith(u8, request.uri, "/internal/v1/groups/7/tables/docs/relational-index-claims"));
            var parsed = try std.json.parseFromSlice(execution.ClaimRequest, a, request.body, .{});
            defer parsed.deinit();
            try std.testing.expectEqualStrings("key\x00\xff", parsed.value.claims[0].tuple);
            return .{ .status = self.status, .body = try a.dupe(u8, if (self.status == 200) "{\"acknowledged\":{}}" else self.failure) };
        }
    };
    var fixture: Fixture = .{};
    var client = ApiHttpClient.init(alloc, .{ .ptr = &fixture, .vtable = &.{ .execute = Fixture.execute } });
    const request: execution.ClaimRequest = .{ .table_id = 1, .group_id = 7, .id = @splat(3), .claims = &.{.{ .tuple = "key\x00\xff", .parent_table = "docs", .parent_key = "row", .schema_version = 2 }} };
    try std.testing.expectError(error.Unauthorized, client.fetchRelationalIndexClaims("http://owner", 7, "docs", request, .{}));
    try std.testing.expectEqual(@as(usize, 0), fixture.calls);
    _ = client.withInternalServiceAuth("0123456789abcdef0123456789abcdef", "test");
    var result = try client.fetchRelationalIndexClaims("http://owner", 7, "docs", request, .{});
    defer result.deinit();
    try std.testing.expect(result.value == .acknowledged);
    fixture.status = 409;
    try std.testing.expectError(error.UniqueConstraintViolation, client.fetchRelationalIndexClaims("http://owner", 7, "docs", request, .{}));
    try std.testing.expectEqual(@as(usize, 2), fixture.calls);
    fixture.status = 501;
    try std.testing.expectError(error.UnsupportedNativeIndexOwner, client.fetchRelationalIndexClaims("http://owner", 7, "docs", request, .{}));
    fixture.status = 503;
    fixture.failure = "InvalidPrivateIndexClaimReceipt";
    try std.testing.expectError(error.InvalidPrivateIndexClaimReceipt, client.fetchRelationalIndexClaims("http://owner", 7, "docs", request, .{}));
    fixture.status = 409;
    fixture.failure = "PrivateIndexOwnerJobChanged";
    try std.testing.expectError(error.PrivateIndexOwnerJobChanged, client.fetchRelationalIndexClaims("http://owner", 7, "docs", request, .{}));
    try std.testing.expectError(error.GenerationPublicationChanged, client.fetchRelationalIndexClaims("http://owner", 8, "docs", request, .{}));
    try std.testing.expectEqual(@as(usize, 5), fixture.calls);
}

test "private index control client authenticates scope bounds budgets and never retries owner effects" {
    const alloc = std.testing.allocator;
    const execution = @import("relational_index/owner_execution.zig");
    const Fixture = struct {
        calls: usize = 0,
        status: u16 = 200,
        body: []const u8 = "{\"acknowledged\":{}}",
        operation: @FieldType(execution.Request, "operation") = .fence,
        fn execute(ptr: *anyopaque, a: std.mem.Allocator, request: http_common.HttpRequest) !http_common.HttpResponse {
            const self: *@This() = @ptrCast(@alignCast(ptr));
            self.calls += 1;
            try std.testing.expect(request.header(internal_service_auth.header_name) != null);
            const budget = try std.fmt.parseUnsigned(u32, request.header(execution.control_remaining_ms_header).?, 10);
            try std.testing.expect(budget > 0 and budget <= execution.max_claim_budget_ms);
            try std.testing.expectEqual(budget, request.timeout_ms);
            try std.testing.expect(std.mem.endsWith(u8, request.uri, "/internal/v1/groups/7/tables/docs/relational-index-control"));
            var parsed = try std.json.parseFromSlice(execution.Request, a, request.body, .{ .ignore_unknown_fields = false });
            defer parsed.deinit();
            try std.testing.expectEqual(self.operation, parsed.value.operation);
            try parsed.value.validate(7);
            return .{ .status = self.status, .body = try a.dupe(u8, self.body) };
        }
    };
    var fixture: Fixture = .{};
    var client = ApiHttpClient.init(alloc, .{ .ptr = &fixture, .vtable = &.{ .execute = Fixture.execute } });
    var request: execution.Request = .{ .table_id = 1, .group_id = 7, .id = @splat(3), .operation = .fence };
    try std.testing.expectError(error.Unauthorized, client.fetchRelationalIndexControl("http://owner", 7, "docs", request, .{}));
    try std.testing.expectEqual(@as(usize, 0), fixture.calls);
    _ = client.withInternalServiceAuth("0123456789abcdef0123456789abcdef", "test");
    inline for (.{ .fence, .reserve }) |action| {
        request.operation = action;
        fixture.operation = action;
        var result = try client.fetchRelationalIndexControl("http://owner", 7, "docs", request, .{});
        defer result.deinit();
        try std.testing.expect(result.value == .acknowledged);
    }
    fixture.status = 409;
    fixture.body = "PrivateIndexOwnerJobChanged";
    try std.testing.expectError(error.PrivateIndexOwnerJobChanged, client.fetchRelationalIndexControl("http://owner", 7, "docs", request, .{}));
    fixture.status = 503;
    fixture.body = "IndexOwnerReceiptChanged";
    try std.testing.expectError(error.IndexOwnerReceiptChanged, client.fetchRelationalIndexControl("http://owner", 7, "docs", request, .{}));
    fixture.body = "InvalidPrivateIndexNativeReceipt";
    try std.testing.expectError(error.InvalidPrivateIndexNativeReceipt, client.fetchRelationalIndexControl("http://owner", 7, "docs", request, .{}));
    fixture.status = 200;
    fixture.body = "{\"acknowledged\":{},\"authority\":true}";
    try std.testing.expectError(error.InvalidPrivateIndexNativeReceipt, client.fetchRelationalIndexControl("http://owner", 7, "docs", request, .{}));
    fixture.body = "";
    try std.testing.expectError(error.InvalidPrivateIndexNativeReceipt, client.fetchRelationalIndexControl("http://owner", 7, "docs", request, .{}));
    fixture.status = 501;
    try std.testing.expectError(error.UnsupportedNativeIndexOwner, client.fetchRelationalIndexControl("http://owner", 7, "docs", request, .{}));
    try std.testing.expectError(error.GenerationPublicationChanged, client.fetchRelationalIndexControl("http://owner", 8, "docs", request, .{}));
    try std.testing.expectError(error.DeadlineExceeded, client.fetchRelationalIndexControl("http://owner", 7, "docs", request, .{ .deadline_ns = 0 }));
    try std.testing.expectEqual(@as(usize, 8), fixture.calls);
}

/// Borrowed immutable routing for one delivery attempt. Metadata/owner receivers
/// recheck authority; a cached URI is never a permission or a physical binding.
pub const RelationalIndexDeliveryTransport = struct {
    api: *ApiHttpClient,
    metadata: *@import("../metadata/http_client.zig").MetadataHttpClient,
    metadata_uri: []const u8,
    endpoints: []const Endpoint,
    pub const Endpoint = struct { group_id: u64, uri: []const u8 };

    pub fn init(api: *ApiHttpClient, metadata: *@import("../metadata/http_client.zig").MetadataHttpClient, metadata_uri: []const u8, endpoints: []const Endpoint, cohort: *const @import("antfly_local_sources").storage_db_relational_index_owner_job.private_claims.delivery.Cohort) !RelationalIndexDeliveryTransport {
        const result: RelationalIndexDeliveryTransport = .{ .api = api, .metadata = metadata, .metadata_uri = metadata_uri, .endpoints = endpoints };
        try result.validate(cohort);
        return result;
    }

    pub fn validate(self: RelationalIndexDeliveryTransport, cohort: *const @import("antfly_local_sources").storage_db_relational_index_owner_job.private_claims.delivery.Cohort) !void {
        if (self.metadata_uri.len == 0 or self.metadata_uri.len > 8192 or self.endpoints.len != cohort.targets.len) return error.InvalidGenerationPublication;
        var previous: u64 = 0;
        for (self.endpoints) |entry| {
            if (entry.group_id <= previous or entry.uri.len == 0 or entry.uri.len > 8192) return error.InvalidGenerationPublication;
            previous = entry.group_id;
        }
        for (cohort.targets) |target| _ = try self.endpoint(target.owner.group_id);
    }
    fn endpoint(self: *const RelationalIndexDeliveryTransport, group: u64) ![]const u8 {
        var lower: usize = 0;
        var upper = self.endpoints.len;
        while (lower < upper) {
            const middle = lower + (upper - lower) / 2;
            const value = self.endpoints[middle];
            if (value.group_id == group) return value.uri;
            if (value.group_id < group) lower = middle + 1 else upper = middle;
        }
        return error.PrivateIndexOwnerJobChanged;
    }
    pub fn control(self: *RelationalIndexDeliveryTransport, _: std.mem.Allocator, table: []const u8, request: @import("relational_index/owner_execution.zig").Request, context: @import("antfly_local_sources").api_operation.RequestContext) !std.json.Parsed(@import("relational_index/owner_execution.zig").ControlResponse) {
        return self.api.fetchRelationalIndexControl(try self.endpoint(request.group_id), request.group_id, table, request, context);
    }
    pub fn claims(self: *RelationalIndexDeliveryTransport, _: std.mem.Allocator, table: []const u8, request: @import("relational_index/owner_execution.zig").ClaimRequest, context: @import("antfly_local_sources").api_operation.RequestContext) !std.json.Parsed(@import("relational_index/owner_execution.zig").ClaimResponse) {
        return self.api.fetchRelationalIndexClaims(try self.endpoint(request.group_id), request.group_id, table, request, context);
    }
    pub fn systemCatalog(self: *RelationalIndexDeliveryTransport, alloc: std.mem.Allocator, input: @import("antfly_local_sources").api_operation.RequestContext, call: @import("../system_catalog/server_call.zig").Call) ![]u8 {
        const context = try input.platformDeadline();
        try context.ensureActive();
        if (!context.index_publication_authority) return error.Forbidden;
        const control_budget: backup_contract.BackupOperationControl = .{ .deadline_ns = context.deadline_ns orelse return error.InvalidGenerationPublication, .cancellation = context.cancellation };
        var cancellation = http_common.RequestCancellation{ .borrowed_context = context.cancellation.ptr, .borrowed_is_cancelled = context.cancellation.is_cancelled_fn };
        const status = switch (call) {
            .relational_index_source_accept_status => |query| try self.metadata.relationalIndexSourceAcceptanceStatus(self.metadata_uri, query, try control_budget.remainingTimeoutMs(), &cancellation),
            .relational_index_source_accept => |request| try self.metadata.acceptRelationalIndexSourceControlled(self.metadata_uri, request, try control_budget.remainingTimeoutMs(), &cancellation),
            .relational_index_source_complete => |request| try self.metadata.completeRelationalIndexSourceControlled(self.metadata_uri, request, try control_budget.remainingTimeoutMs(), &cancellation),
            else => return error.InvalidGenerationPublication,
        };
        return std.json.Stringify.valueAlloc(alloc, status, .{});
    }
};

test "relational index publication delivery transport uses typed metadata status and bounded owner routing" {
    const alloc = std.testing.allocator;
    const journal = @import("../metadata/relational_index/delivery_journal.zig");
    const Fixture = struct {
        calls: usize = 0,
        fn execute(ptr: *anyopaque, a: std.mem.Allocator, request: http_common.HttpRequest) !http_common.HttpResponse {
            const self: *@This() = @ptrCast(@alignCast(ptr));
            self.calls += 1;
            try std.testing.expect(request.header(internal_service_auth.header_name) != null);
            if (!std.mem.endsWith(u8, request.uri, "/internal/v1/system-catalog")) {
                try std.testing.expect(std.mem.endsWith(u8, request.uri, "/groups/7/tables/items/relational-index-control"));
                return .{ .status = 200, .body = try a.dupe(u8, "{\"acknowledged\":{}}") };
            }
            var call = try std.json.parseFromSlice(@import("../system_catalog/server_call.zig").Call, a, request.body, .{});
            defer call.deinit();
            try std.testing.expect(call.value == .relational_index_source_accept_status and !call.value.isMutation());
            try std.testing.expectEqual(@as(?usize, 16 * 1024), request.max_response_bytes);
            var response: http_common.HttpResponse = .{ .status = 200, .body = try std.json.Stringify.valueAlloc(a, journal.Status{ .query = call.value.relational_index_source_accept_status, .head = null }, .{}) };
            errdefer response.deinit(a);
            const headers = try a.alloc(http_common.Header, 2);
            var initialized: usize = 0;
            errdefer {
                for (headers[0..initialized]) |*header| header.deinit(a);
                a.free(headers);
            }
            const names = [_][]const u8{ "x-antfly-catalog-metadata-group", "x-antfly-catalog-metadata-incarnation" };
            const values = [_][]const u8{ "13", "11111111111111111111111111111111" };
            for (headers, names, values) |*header, name, value| {
                const owned_name = try a.dupe(u8, name);
                errdefer a.free(owned_name);
                header.* = .{ .name = owned_name, .value = try a.dupe(u8, value) };
                initialized += 1;
            }
            response.headers = headers;
            return response;
        }
    };
    var fixture: Fixture = .{};
    const executor: http_common.RequestExecutor = .{ .ptr = &fixture, .vtable = &.{ .execute = Fixture.execute } };
    var api = ApiHttpClient.init(alloc, executor);
    _ = api.withInternalServiceAuth("0123456789abcdef0123456789abcdef", "delivery");
    var metadata = @import("../metadata/http_client.zig").MetadataHttpClient.init(alloc, executor);
    _ = metadata.withInternalServiceAuth("0123456789abcdef0123456789abcdef", "delivery");
    _ = metadata.withSettingAuthority("delivery-read-secret", "delivery");
    const jobs = @import("antfly_local_sources").storage_db_relational_index_owner_job;
    var cohort = try jobs.private_claims.delivery.Cohort.init(alloc, &.{.{ .owner = .{ .plan_id = @splat(1), .plan_digest = @splat(2), .ordinal = 0, .group_id = 7, .namespace = .{ .table_id = 101, .shard_id = 7, .range_id = 7 }, .authority = .native, .fence_digest = @splat(3) }, .start = "", .end = "" }});
    defer cohort.deinit();
    var transport = try RelationalIndexDeliveryTransport.init(&api, &metadata, "http://metadata", &.{.{ .group_id = 7, .uri = "http://owner" }}, &cohort);
    try transport.validate(&cohort);
    try std.testing.expectError(error.PrivateIndexOwnerJobChanged, transport.endpoint(8));
    var producer = try @import("relational_index/delivery_producer.zig").Producer.init(alloc, &cohort, "items", .{ .table_id = 101, .group_id = 7, .id = @splat(1), .operation = .source }, .{ .deadline_ns = platform_time.monotonicNs() + 30 * std.time.ns_per_s });
    defer producer.deinit();
    _ = try producer.step(&transport, &transport);
    try std.testing.expectEqual(@as(usize, 1), fixture.calls);
    const idle = try producer.step(&transport, &transport);
    try std.testing.expect(idle == .idle);
    try std.testing.expectEqual(@as(usize, 2), fixture.calls);
}

pub const ApiHttpClient = struct {
    alloc: std.mem.Allocator,
    executor: http_common.RequestExecutor,
    internal_service: ?internal_service_auth.Config = null,
    /// Borrowed, scoped to one internal query/preflight client.
    prepared_query_routing: ?[]const u8 = null,
    include_resolved_indexes: bool = true,

    /// Scoped user authority; native owner grants are minted only after the
    /// exact outgoing body exists. Neither keys nor borrowed request state
    /// enter this client or the catalog route wire representation.
    relation_owner_route: ?route_metadata_api.CatalogRouteFence = null,
    relation_owner_purpose: @import("antfly_local_sources").common_relation_owner_authority.Purpose = .read,

    pub fn init(alloc: std.mem.Allocator, executor: http_common.RequestExecutor) ApiHttpClient {
        return .{
            .alloc = alloc,
            .executor = executor,
        };
    }

    pub fn withInternalServiceAuth(
        self: *ApiHttpClient,
        secret: ?[]const u8,
        issuer: ?[]const u8,
    ) *ApiHttpClient {
        self.internal_service = if (secret) |value|
            if (value.len > 0) .{
                .secret = value,
                .issuer = issuer orelse "antfly-node",
            } else null
        else
            null;
        return self;
    }

    /// Execute one request, attaching node authority only when the resolved
    /// request target is inside the internal API namespace. Keeping this at the
    /// shared client boundary prevents new internal RPCs from silently omitting
    /// authentication and prevents the credential from leaking to public API
    /// requests made through the same client.
    const PreparedEnvelope = struct {
        region: std.heap.ArenaAllocator,
        request: http_common.HttpRequest,
        fn deinit(self: *@This()) void {
            self.region.deinit();
            self.* = undefined;
        }
    };

    /// The final body and captured route are identical for buffered and stream
    /// transports. Envelope-owned grants/headers outlive every synchronous
    /// executor/writer callback, including fallback and error unwinding.
    fn prepareEnvelope(self: *ApiHttpClient, request: http_common.HttpRequest) !PreparedEnvelope {
        var forwarded = request;
        var region = std.heap.ArenaAllocator.init(self.alloc);
        errdefer region.deinit();
        const a = region.allocator();
        var headers: std.ArrayListUnmanaged(http_common.RequestHeader) = .empty;
        const authority = @import("antfly_local_sources").common_relation_owner_authority;

        // Body-key manifest transport shares the same captured route as its
        // path-key counterpart. Sign only after the final envelope is built.
        if (self.relation_owner_route) |fence| if (request.header(route_metadata_api.catalog_route_fence_header) == null) {
            if (!internal_service_auth.requestTargetsInternalApi(request.uri)) return error.Forbidden;
            try headers.appendSlice(a, request.headers);
            try headers.append(a, .{ .name = route_metadata_api.catalog_route_fence_header, .value = try record_json.valueAlloc(a, fence, .{}) });
            if (request.header(route_metadata_api.catalog_route_deadline_ms_header) == null) {
                const budget = @max(@as(u32, 1), @min(request.timeout_ms orelse route_metadata_api.catalog_route_default_deadline_ms, route_metadata_api.catalog_route_max_deadline_ms));
                try headers.append(a, .{ .name = route_metadata_api.catalog_route_deadline_ms_header, .value = try std.fmt.allocPrint(a, "{d}", .{budget}) });
            }
            forwarded.headers = headers.items;
        };

        if (self.relation_owner_route) |fence| if (fence.route.execution == .native_local and fence.route.execution.native_local.kind == .temporary) {
            if (!internal_service_auth.requestTargetsInternalApi(request.uri)) return error.Forbidden;
            const minter = fence.admission_relation_minter orelse return error.SqlTemporaryRelationNotOwned;
            try fence.route.execution.native_local.requireConnectionOwner(minter.owner);
            const owner_grant = try minter.mint(a, .{ .purpose = self.relation_owner_purpose, .table_id = fence.table_id, .group_id = fence.route.group_id, .descriptor_fingerprint = try fence.route.execution.native_local.fingerprint(), .body_digest = authority.bodyDigest(request.body) });
            if (headers.items.len == 0) try headers.appendSlice(a, request.headers);
            try headers.append(a, .{ .name = authority.header, .value = owner_grant });
            if (minter.command_fence_digest) |digest| {
                const command_hex = try a.dupe(u8, &std.fmt.bytesToHex(digest, .lower));
                try headers.append(a, .{ .name = authority.command_digest_header, .value = command_hex });
            }
            forwarded.headers = headers.items;
        };

        if (self.relation_owner_route) |fence| if (fence.admission_trigger_minter) |minter| {
            if (!internal_service_auth.requestTargetsInternalApi(request.uri)) return error.Forbidden;
            const trigger_authority = @import("antfly_local_sources").common_trigger_preparation_authority;
            const trigger_grant = try minter.mint(a, .{ .purpose = if (self.relation_owner_purpose == .prepare) .prepare else .batch, .table_id = fence.table_id, .group_id = fence.route.group_id, .table_fingerprint = minter.table_fingerprint, .receipts_digest = minter.receipts_digest, .body_digest = trigger_authority.bodyDigest(request.body) });
            if (headers.items.len == 0) try headers.appendSlice(a, request.headers);
            try headers.append(a, .{ .name = trigger_authority.header, .value = trigger_grant });
            if (minter.command_fence_digest) |digest| {
                const trigger_command_hex = try a.dupe(u8, &std.fmt.bytesToHex(digest, .lower));
                try headers.append(a, .{ .name = trigger_authority.command_digest_header, .value = trigger_command_hex });
            }
            forwarded.headers = headers.items;
        };
        if (self.prepared_query_routing) |value| if (internal_service_auth.requestTargetsInternalApi(request.uri)) {
            if (headers.items.len == 0) try headers.appendSlice(a, request.headers);
            try headers.append(a, .{ .name = @import("prepared_query_routing.zig").header_name, .value = value });
            forwarded.headers = headers.items;
        };
        return .{ .region = region, .request = forwarded };
    }

    pub fn executeRequest(self: *ApiHttpClient, request: http_common.HttpRequest) !http_common.HttpResponse {
        var prepared = try self.prepareEnvelope(request);
        defer prepared.deinit();
        return internal_service_auth.executeRequest(self.alloc, self.executor, prepared.request, self.internal_service);
    }

    pub fn executeRequestStream(
        self: *ApiHttpClient,
        request: http_common.HttpRequest,
        writer: http_common.StreamWriter,
    ) !?bool {
        var prepared = try self.prepareEnvelope(request);
        defer prepared.deinit();
        return internal_service_auth.executeRequestStream(self.alloc, self.executor, prepared.request, writer, self.internal_service);
    }

    /// Public generated operations live below `/db/v1`. Internal forwarding
    /// deliberately remains rooted on the listener, so callers continue to
    /// pass a node base URI rather than having to know which routing namespace
    /// an operation belongs to.
    fn joinRoute(self: *ApiHttpClient, base_uri: []const u8, path: []const u8) ![]u8 {
        if (std.mem.startsWith(u8, path, "/internal/v1/")) {
            return raft_routes.Routes.join(self.alloc, base_uri, path);
        }
        if (std.mem.eql(u8, path, "/db/v1") or std.mem.startsWith(u8, path, "/db/v1/")) {
            return raft_routes.Routes.join(self.alloc, base_uri, path);
        }
        // Accept both listener-root and already-canonical public API base
        // URIs. Benchmark and external clients commonly retain `/db/v1` in
        // their configured base; appending it again silently targets a
        // nonexistent `/db/v1/db/v1/...` route.
        if (std.mem.endsWith(u8, base_uri, "/db/v1")) {
            return raft_routes.Routes.join(self.alloc, base_uri, path);
        }
        const canonical_path = try std.fmt.allocPrint(self.alloc, "/db/v1{s}", .{path});
        defer self.alloc.free(canonical_path);
        return raft_routes.Routes.join(self.alloc, base_uri, canonical_path);
    }

    pub fn fetchClusterStatus(self: *ApiHttpClient, base_uri: []const u8) !std.json.Parsed(cluster.ClusterStatus) {
        const uri = try self.joinRoute(base_uri, routes.Routes.status);
        defer self.alloc.free(uri);
        var resp = try self.executeRequest(.{
            .method = .GET,
            .uri = uri,
        });
        defer resp.deinit(self.alloc);
        if (resp.status < 200 or resp.status >= 300) return error.UnexpectedHttpStatus;
        return try record_json.parseFromSlice(cluster.ClusterStatus, self.alloc, resp.body, .{ .allocate = .alloc_always });
    }

    pub fn fetchDataRaftBatchProtocolVersion(
        self: *ApiHttpClient,
        base_uri: []const u8,
        timeout_ms: ?u32,
        cancellation: ?*const http_common.RequestCancellation,
    ) !u16 {
        return (try self.fetchDataRaftCapabilities(base_uri, timeout_ms, cancellation)).data_raft_batch_protocol_version;
    }

    pub const DataRaftCapabilities = struct {
        data_raft_batch_protocol_version: u16 = 0,
        statement_v1: u16 = 0,
        artifact_effect_protocol: u16 = 0,
    };

    test "statement decoder capability is independent of numeric batch version" {
        const current = @import("../common/data_raft_protocol.zig").statement_decoder_version;
        for ([_][]const u8{
            "{\"data_raft_batch_protocol_version\":65535}",
            "{\"data_raft_batch_protocol_version\":82,\"statement_v1\":0}",
            "{\"data_raft_batch_protocol_version\":31,\"statement_v1\":1}",
            "{\"data_raft_batch_protocol_version\":99,\"artifact_effect_protocol\":1}",
            std.fmt.comptimePrint("{{\"data_raft_batch_protocol_version\":31,\"statement_v1\":{d}}}", .{current}),
        }, 0..) |body, i| {
            const parsed = try record_json.parseFromSlice(DataRaftCapabilities, std.testing.allocator, body, .{ .ignore_unknown_fields = true });
            defer parsed.deinit();
            try std.testing.expectEqual(if (i == 4) current else @as(u16, @intFromBool(i == 2)), parsed.value.statement_v1);
            try std.testing.expectEqual(@as(u16, @intFromBool(i == 3)), parsed.value.artifact_effect_protocol);
        }
    }

    pub fn fetchDataRaftCapabilities(
        self: *ApiHttpClient,
        base_uri: []const u8,
        timeout_ms: ?u32,
        cancellation: ?*const http_common.RequestCancellation,
    ) !DataRaftCapabilities {
        const uri = try self.joinRoute(base_uri, routes.Routes.internal_capabilities);
        defer self.alloc.free(uri);
        var resp = try self.executeRequest(.{
            .method = .GET,
            .uri = uri,
            .timeout_ms = timeout_ms,
            .cancellation = cancellation,
        });
        defer resp.deinit(self.alloc);
        if (resp.status < 200 or resp.status >= 300) return error.UnexpectedHttpStatus;
        const Parsed = DataRaftCapabilities;
        const parsed = try record_json.parseFromSlice(Parsed, self.alloc, resp.body, .{
            .ignore_unknown_fields = true,
        });
        defer parsed.deinit();
        return parsed.value;
    }

    pub fn fetchLookup(
        self: *ApiHttpClient,
        base_uri: []const u8,
        table_name: []const u8,
        key: []const u8,
        fields: ?[]const u8,
    ) !LookupResponse {
        var response = try self.fetchLookupResponse(base_uri, table_name, key, fields);
        if (response.status == 200) return response;
        response.deinit(self.alloc);
        return error.UnexpectedHttpStatus;
    }

    /// Return the public lookup response without mapping non-200 statuses.
    /// Composed deterministic histories retain the status and body as replay
    /// evidence when an acknowledged write is not visible on another node.
    pub fn fetchLookupResponse(
        self: *ApiHttpClient,
        base_uri: []const u8,
        table_name: []const u8,
        key: []const u8,
        fields: ?[]const u8,
    ) !LookupResponse {
        const encoded_table_name = try percentEncodePathComponent(self.alloc, table_name);
        defer self.alloc.free(encoded_table_name);
        const encoded_key = try percentEncodePathComponent(self.alloc, key);
        defer self.alloc.free(encoded_key);
        const encoded_fields = if (fields) |field_list|
            try percentEncodePathComponent(self.alloc, field_list)
        else
            null;
        defer if (encoded_fields) |value| self.alloc.free(value);
        const path = if (fields) |_|
            try std.fmt.allocPrint(self.alloc, "{s}{s}{s}{s}?fields={s}", .{
                routes.Routes.tables_prefix,
                encoded_table_name,
                routes.Routes.documents_marker,
                encoded_key,
                encoded_fields orelse unreachable,
            })
        else
            try std.fmt.allocPrint(self.alloc, "{s}{s}{s}{s}", .{
                routes.Routes.tables_prefix,
                encoded_table_name,
                routes.Routes.documents_marker,
                encoded_key,
            });
        defer self.alloc.free(path);
        const uri = try self.joinRoute(base_uri, path);
        defer self.alloc.free(uri);

        var resp = try self.executeRequest(.{
            .method = .GET,
            .uri = uri,
        });
        defer resp.deinit(self.alloc);
        const version = for (resp.headers) |header| {
            if (std.ascii.eqlIgnoreCase(header.name, "X-Antfly-Version")) break try self.alloc.dupe(u8, header.value);
        } else null;
        return .{
            .status = resp.status,
            .version = version,
            .body = try self.alloc.dupe(u8, resp.body),
        };
    }

    pub fn fetchGroupLookup(
        self: *ApiHttpClient,
        base_uri: []const u8,
        group_id: u64,
        table_name: []const u8,
        key: []const u8,
        fields: ?[]const u8,
    ) !LookupResponse {
        return self.fetchGroupLookupWithControl(base_uri, group_id, table_name, key, fields, "read_index", null, null);
    }

    pub fn fetchGroupLookupWithControl(
        self: *ApiHttpClient,
        base_uri: []const u8,
        group_id: u64,
        table_name: []const u8,
        key: []const u8,
        fields: ?[]const u8,
        read_consistency: []const u8,
        timeout_ms: ?u32,
        cancellation: ?*const http_common.RequestCancellation,
    ) !LookupResponse {
        return self.fetchGroupLookupWithOptions(base_uri, group_id, table_name, key, fields, read_consistency, timeout_ms, cancellation, .{});
    }

    pub const GroupLookupOptions = struct {
        max_response_bytes: ?usize = null,
        /// Process-local captured route; transported through the existing
        /// private route header and requiring receiver acknowledgement.
        privacy_original: bool = false,
        privacy_policy_version: ?[64]u8 = null,
        catalog_route_fence: ?route_metadata_api.CatalogRouteFence = null,
        relational_integrity_catalog: bool = false,
        relational_integrity_action: bool = false,
        relational_integrity_jobs_json: []const u8 = "",
        relational_activation_json: []const u8 = "",
        relational_index_status_json: []const u8 = "",
        relational_topology_json: []const u8 = "",
        group_source_query_json: []const u8 = "",
        sql_lock_query_json: []const u8 = "",
        restore_staging_scope: ?[32]u8 = null,
        restore_staging_plan_id: ?[16]u8 = null,
        credential_filter_json: []const u8 = "",
        include_primary_digest: bool = false,
        include_json_null_fields: bool = false,
        row_policy_principal_proof: []const u8 = "",
        row_policy_database: []const u8 = "",
        /// Render selected artifacts in their seed write shapes.
        artifact_view_seed: bool = false,
        /// Seed planning request (`artifact_seed_plan.zig`), sent as the body.
        seed_plan_json: []const u8 = "",
    };

    /// Compatibility entrypoint for main callers. All native authority,
    /// typed provenance and privacy controls converge on the named options.
    pub fn fetchGroupLookupWithMode(self: *ApiHttpClient, base_uri: []const u8, group_id: u64, table_name: []const u8, key: []const u8, fields: ?[]const u8, read_consistency: []const u8, timeout_ms: ?u32, cancellation: ?*const http_common.RequestCancellation, relational_integrity_catalog: bool, relational_integrity_action: bool, relational_integrity_jobs_json: []const u8, relational_activation_json: []const u8, relational_index_status_json: []const u8, relational_topology_json: []const u8, group_source_query_json: []const u8, restore_staging_scope: ?[32]u8, restore_staging_plan_id: ?[16]u8, include_primary_digest: bool, privacy_original: bool, privacy_policy_version: ?[64]u8) !LookupResponse {
        return self.fetchGroupLookupWithOptions(base_uri, group_id, table_name, key, fields, read_consistency, timeout_ms, cancellation, .{ .relational_integrity_catalog = relational_integrity_catalog, .relational_integrity_action = relational_integrity_action, .relational_integrity_jobs_json = relational_integrity_jobs_json, .relational_activation_json = relational_activation_json, .relational_index_status_json = relational_index_status_json, .relational_topology_json = relational_topology_json, .group_source_query_json = group_source_query_json, .restore_staging_scope = restore_staging_scope, .restore_staging_plan_id = restore_staging_plan_id, .include_primary_digest = include_primary_digest, .privacy_original = privacy_original, .privacy_policy_version = privacy_policy_version });
    }

    pub fn fetchGroupLookupWithOptions(self: *ApiHttpClient, base_uri: []const u8, group_id: u64, table_name: []const u8, key: []const u8, fields: ?[]const u8, read_consistency: []const u8, timeout_ms: ?u32, cancellation: ?*const http_common.RequestCancellation, options: GroupLookupOptions) !LookupResponse {
        if (options.credential_filter_json.len != 0 and !db_mod.types.supportsCredentialFilter(options)) return error.InvalidArgument;
        const privacy_original = options.privacy_original;
        const privacy_policy_version = options.privacy_policy_version;
        const relational_integrity_catalog = options.relational_integrity_catalog;
        const relational_integrity_action = options.relational_integrity_action;
        const relational_integrity_jobs_json = options.relational_integrity_jobs_json;
        const relational_activation_json = options.relational_activation_json;
        const relational_index_status_json = options.relational_index_status_json;
        const relational_topology_json = options.relational_topology_json;
        const group_source_query_json = options.group_source_query_json;
        const sql_lock_query_json = options.sql_lock_query_json;
        const restore_staging_scope = options.restore_staging_scope;
        const restore_staging_plan_id = options.restore_staging_plan_id;
        const include_primary_digest = options.include_primary_digest;
        const authority = @import("../usermgr/mod.zig").row_policy_authority;
        const document_policy = options.row_policy_principal_proof.len != 0 and !db_mod.types.supportsIntegrityReadProof(include_primary_digest, relational_integrity_jobs_json);
        if ((options.row_policy_principal_proof.len == 0) != (options.row_policy_database.len == 0) or
            options.row_policy_principal_proof.len > authority.maximum_token_bytes or
            options.row_policy_database.len > authority.maximum_name_bytes or
            (options.row_policy_principal_proof.len != 0 and !http_route_helpers.supportsRoutedRowPolicyProof(options, options.artifact_view_seed))) return error.InvalidArgument;
        for (options.row_policy_principal_proof) |byte| if (!std.ascii.isAlphanumeric(byte) and byte != ':' and byte != '.' and byte != '-' and byte != '_') return error.InvalidArgument;
        const policy_database = if (options.row_policy_principal_proof.len != 0) try percentEncodePathComponent(self.alloc, options.row_policy_database) else null;
        defer if (policy_database) |value| self.alloc.free(value);
        const policy_headers = [_]http_common.RequestHeader{
            .{ .name = authority.principal_header, .value = options.row_policy_principal_proof },
            .{ .name = authority.database_header, .value = policy_database orelse "" },
        };
        const route_header = if (options.catalog_route_fence) |fence| encoded: {
            if (fence.route.group_id != group_id) return error.IdentityNamespaceMismatch;
            break :encoded try record_json.valueAlloc(self.alloc, fence, .{});
        } else null;
        defer if (route_header) |value| self.alloc.free(value);
        var headers: [5]http_common.RequestHeader = undefined;
        var route_timeout_buffer: [16]u8 = undefined;
        var header_count: usize = 0;
        if (options.row_policy_principal_proof.len != 0) {
            @memcpy(headers[0..2], &policy_headers);
            header_count = 2;
            if (document_policy) {
                headers[header_count] = .{ .name = document_policy_header, .value = "lookup" };
                header_count += 1;
            }
        }
        if (route_header) |encoded| {
            headers[header_count] = .{ .name = route_metadata_api.catalog_route_fence_header, .value = encoded };
            header_count += 1;
            const route_budget_ms = @max(@as(u32, 1), @min(timeout_ms orelse route_metadata_api.catalog_route_default_deadline_ms, route_metadata_api.catalog_route_max_deadline_ms));
            headers[header_count] = .{ .name = route_metadata_api.catalog_route_deadline_ms_header, .value = try std.fmt.bufPrint(&route_timeout_buffer, "{d}", .{route_budget_ms}) };
            header_count += 1;
        }
        // Group lookups are also used for routed derived-artifact hydration.
        // Those storage keys are binary and contain namespace bytes and NUL
        // component terminators, so every externally represented component
        // must be encoded before it enters an HTTP request target. Fields are
        // user-controlled JSON paths and must likewise remain a single query
        // value even when they contain URI delimiters.
        const encoded_table_name = try percentEncodePathComponent(self.alloc, table_name);
        defer self.alloc.free(encoded_table_name);
        const special = options.seed_plan_json.len != 0 or sql_lock_query_json.len != 0 or group_source_query_json.len != 0 or relational_integrity_catalog or relational_integrity_action or relational_integrity_jobs_json.len != 0 or relational_activation_json.len != 0 or relational_topology_json.len != 0 or relational_index_status_json.len != 0;
        // Routing uses the actual logical key, including empty first-range
        // boundaries. Only the already-routed HTTP path needs a placeholder.
        // A seed plan addresses its documents in the body; the key only routed it.
        const key_in_body = options.seed_plan_json.len == 0 and (options.credential_filter_json.len != 0 or documentKeyNeedsBody(key) or @import("antfly_local_sources").storage_db_dag_activation_contract.isLookupControl(relational_topology_json));
        const encoded_key = try percentEncodePathComponent(self.alloc, if (key_in_body) "" else if (special and (key.len == 0 or options.seed_plan_json.len != 0)) "\x00relational_control" else key);
        defer self.alloc.free(encoded_key);
        const encoded_consistency = try percentEncodePathComponent(self.alloc, read_consistency);
        defer self.alloc.free(encoded_consistency);
        const encoded_fields = if (fields) |field_list|
            try percentEncodePathComponent(self.alloc, field_list)
        else
            null;
        defer if (encoded_fields) |value| self.alloc.free(value);
        const suffix = if (fields) |_|
            try std.fmt.allocPrint(self.alloc, "{s}{s}{s}{s}?fields={s}&read_consistency={s}", .{
                routes.Routes.tables_prefix,
                encoded_table_name,
                routes.Routes.documents_marker,
                encoded_key,
                encoded_fields orelse unreachable,
                encoded_consistency,
            })
        else
            try std.fmt.allocPrint(self.alloc, "{s}{s}{s}{s}?read_consistency={s}", .{
                routes.Routes.tables_prefix,
                encoded_table_name,
                routes.Routes.documents_marker,
                encoded_key,
                encoded_consistency,
            });
        defer self.alloc.free(suffix);
        // Keep bounded control batches out of URI/header limits. The same
        // routed read-index lookup accepts its control JSON as a POST body.
        const body_control = relational_integrity_jobs_json.len > 1024 and !key_in_body;
        if (relational_integrity_jobs_json.len > @import("antfly_local_sources").storage_db_relational_integrity_contract.max_preparation_bytes) return error.InvalidArgument;
        const jobs = if (relational_integrity_jobs_json.len != 0 and !body_control) try percentEncodePathComponent(self.alloc, relational_integrity_jobs_json) else "";
        defer if (jobs.len != 0) self.alloc.free(jobs);
        const activation = if (relational_activation_json.len != 0) try percentEncodePathComponent(self.alloc, relational_activation_json) else "";
        defer if (activation.len != 0) self.alloc.free(activation);
        const topology = if (relational_topology_json.len != 0) try percentEncodePathComponent(self.alloc, relational_topology_json) else "";
        defer if (topology.len != 0) self.alloc.free(topology);
        const scope_hex = if (restore_staging_scope) |scope| std.fmt.bytesToHex(scope, .lower) else null;
        if (restore_staging_plan_id != null and restore_staging_scope == null) return error.InvalidArgument;
        const plan_hex = if (restore_staging_plan_id) |plan| std.fmt.bytesToHex(plan, .lower) else null;
        const path = try std.fmt.allocPrint(self.alloc, "{s}{d}{s}{s}{s}{s}{s}{s}{s}{s}{s}{s}{s}{s}{s}", .{
            routes.Routes.internal_groups_prefix,                                            group_id,                                                                      suffix,
            if (relational_integrity_catalog) "&_relational_integrity_catalog=true" else "", if (relational_integrity_action) "&_relational_integrity_action=true" else "", if (jobs.len != 0) "&_relational_integrity_jobs=" else "",
            jobs,                                                                            if (activation.len != 0) "&_relational_activation=" else "",                   activation,
            if (topology.len != 0) "&_relational_topology=" else "",                         topology,                                                                      if (scope_hex != null) "&_restore_staging_scope=" else "",
            if (scope_hex) |*value| value else "",                                           if (plan_hex != null) "&_restore_staging_plan_id=" else "",                    if (plan_hex) |*value| value else "",
        });
        defer self.alloc.free(path);
        const observation_path = if (include_primary_digest) try std.fmt.allocPrint(self.alloc, "{s}&_primary_digest=true", .{path}) else null;
        defer if (observation_path) |value| self.alloc.free(value);
        const index_status = if (relational_index_status_json.len != 0) try percentEncodePathComponent(self.alloc, relational_index_status_json) else "";
        defer if (index_status.len != 0) self.alloc.free(index_status);
        const index_path = if (index_status.len != 0) try std.fmt.allocPrint(self.alloc, "{s}&_relational_index_status={s}", .{ observation_path orelse path, index_status }) else null;
        defer if (index_path) |value| self.alloc.free(value);
        const group_source = if (group_source_query_json.len != 0) try percentEncodePathComponent(self.alloc, group_source_query_json) else "";
        defer if (group_source.len != 0) self.alloc.free(group_source);
        const group_path = if (group_source.len != 0) try std.fmt.allocPrint(self.alloc, "{s}&_group_source={s}", .{ index_path orelse observation_path orelse path, group_source }) else null;
        defer if (group_path) |value| self.alloc.free(value);
        const sql_lock = if (sql_lock_query_json.len != 0) try percentEncodePathComponent(self.alloc, sql_lock_query_json) else "";
        defer if (sql_lock.len != 0) self.alloc.free(sql_lock);
        const sql_lock_path = if (sql_lock.len != 0) try std.fmt.allocPrint(self.alloc, "{s}&_sql_lock={s}", .{ group_path orelse index_path orelse observation_path orelse path, sql_lock }) else null;
        defer if (sql_lock_path) |value| self.alloc.free(value);
        const null_path = if (options.include_json_null_fields) try std.fmt.allocPrint(self.alloc, "{s}&_json_null_fields=true", .{sql_lock_path orelse group_path orelse index_path orelse observation_path orelse path}) else null;
        defer if (null_path) |value| self.alloc.free(value);
        const typed_path = null_path orelse sql_lock_path orelse group_path orelse index_path orelse observation_path orelse path;
        const privacy_path = if (privacy_original) try std.fmt.allocPrint(self.alloc, "{s}&_privacy_original=true", .{typed_path}) else null;
        defer if (privacy_path) |value| self.alloc.free(value);
        const policy_path = if (privacy_policy_version) |version| try std.fmt.allocPrint(self.alloc, "{s}&_privacy_policy_version={s}", .{ privacy_path orelse typed_path, if (std.mem.allEqual(u8, &version, 0)) "none" else &version }) else null;
        defer if (policy_path) |value| self.alloc.free(value);
        const view_path = if (options.artifact_view_seed) try std.fmt.allocPrint(self.alloc, "{s}&artifact_view=seed", .{policy_path orelse privacy_path orelse typed_path}) else null;
        defer if (view_path) |value| self.alloc.free(value);
        const plan_path = if (options.seed_plan_json.len != 0) try std.fmt.allocPrint(self.alloc, "{s}&_seed_plan=true", .{view_path orelse policy_path orelse privacy_path orelse typed_path}) else null;
        defer if (plan_path) |value| self.alloc.free(value);
        const legacy_path = plan_path orelse view_path orelse policy_path orelse privacy_path orelse typed_path;
        const body = if (key_in_body) try @import("http_routes.zig").DocumentReadRequest.encodeWithFilter(self.alloc, .lookup, key, legacy_path[(std.mem.indexOfScalar(u8, legacy_path, '?') orelse return error.InvalidArgument) + 1 ..], "", options.credential_filter_json) else null;
        defer if (body) |value| self.alloc.free(value);
        const target = if (key_in_body) try std.fmt.allocPrint(self.alloc, "{s}{d}{s}{s}/document-read", .{ routes.Routes.internal_groups_prefix, group_id, routes.Routes.tables_prefix, encoded_table_name }) else null;
        defer if (target) |value| self.alloc.free(value);
        const uri = try self.joinRoute(base_uri, target orelse legacy_path);
        defer self.alloc.free(uri);

        var resp = try self.executeRequest(.{
            .method = if (key_in_body or body_control or options.seed_plan_json.len != 0) .POST else .GET,
            .uri = uri,
            .body = body orelse if (options.seed_plan_json.len != 0) options.seed_plan_json else if (body_control) relational_integrity_jobs_json else "",
            .content_type = if (key_in_body or body_control or options.seed_plan_json.len != 0) "application/json" else null,
            .headers = headers[0..header_count],
            .timeout_ms = timeout_ms,
            .cancellation = cancellation,
            .max_response_bytes = if (options.include_json_null_fields) @min(TypedLookup.max_response_bytes, options.max_response_bytes orelse TypedLookup.max_response_bytes) else options.max_response_bytes,
        });
        defer resp.deinit(self.alloc);
        if (options.seed_plan_json.len != 0 and (resp.status == 400 or resp.status == 409)) {
            if (@import("seed_planning.zig").rejectionFromName(resp.body)) |reason| return reason;
        }
        switch (resp.status) {
            200 => try requirePrivacyAck(resp, privacy_policy_version),
            // Explicit denial is terminal. A coordinator may try another
            // replica for an unproved miss, never for a refused lookup.
            401, 403 => return error.Forbidden,
            404 => {
                if (std.mem.eql(u8, read_consistency, "read_index") and
                    std.mem.eql(u8, resp.header(route_metadata_api.catalog_route_fence_ack_header) orelse "", route_metadata_api.catalog_route_fence_ack_value) and
                    std.mem.eql(u8, resp.header(route_metadata_api.read_index_absence_header) orelse "", route_metadata_api.read_index_absence_value)) return error.AuthoritativeLookupMissing;
                return error.UnexpectedHttpStatus;
            },
            408, 504 => return error.Timeout,
            409 => return remoteGroupConflictError(resp.body),
            503 => return remoteStorageReadUnavailableError(resp.body),
            else => return error.UnexpectedHttpStatus,
        }
        if (route_header != null and !std.mem.eql(u8, resp.header(route_metadata_api.catalog_route_fence_ack_header) orelse "", route_metadata_api.catalog_route_fence_ack_value)) return error.CatalogRouteFenceUnsupported;
        if (document_policy and !std.mem.eql(u8, resp.header(document_policy_ack) orelse "", "1")) return error.InvalidResponse;
        if (options.credential_filter_json.len != 0 and !std.mem.eql(u8, resp.header("X-Antfly-Credential-Filter-Applied") orelse "", "1")) return error.InvalidResponse;
        const version = for (resp.headers) |header| {
            if (std.ascii.eqlIgnoreCase(header.name, "X-Antfly-Version")) break try self.alloc.dupe(u8, header.value);
        } else null;
        errdefer if (version) |value| self.alloc.free(value);
        var digest: ?[32]u8 = null;
        for (resp.headers) |header| if (std.ascii.eqlIgnoreCase(header.name, "X-Antfly-Primary-Digest")) {
            if (digest != null or header.value.len != 64) return error.InvalidResponse;
            var parsed: [32]u8 = undefined;
            _ = std.fmt.hexToBytes(&parsed, header.value) catch return error.InvalidResponse;
            digest = parsed;
        };
        if (include_primary_digest and digest == null) return error.InvalidResponse;
        if (options.include_json_null_fields) {
            var acknowledged = false;
            for (resp.headers) |header| if (std.ascii.eqlIgnoreCase(header.name, "X-Antfly-Typed-Nulls")) {
                if (acknowledged or !std.mem.eql(u8, header.value, "1")) return error.InvalidResponse;
                acknowledged = true;
            };
            if (!acknowledged or resp.body.len > TypedLookup.max_response_bytes) return error.InvalidResponse;
            // An old reader's ordinary document is never accepted as a typed
            // observation. The private envelope preserves exact document bytes.
            const Typed = struct { json: []const u8, json_null_fields: []const []const u8 };
            var typed = record_json.parseFromSlice(Typed, self.alloc, resp.body, .{}) catch |err| return if (err == error.OutOfMemory) err else error.InvalidResponse;
            defer typed.deinit();
            try TypedLookup.requireCanonical(typed.value.json, typed.value.json_null_fields);
            const flags = try db_mod.types.cloneJsonNullFields(self.alloc, typed.value.json_null_fields);
            errdefer {
                for (flags) |field| self.alloc.free(field);
                if (flags.len != 0) self.alloc.free(flags);
            }
            return .{ .version = version, .body = try self.alloc.dupe(u8, typed.value.json), .expected_content_digest = digest, .json_null_fields = flags };
        }
        return .{ .version = version, .body = try self.alloc.dupe(u8, resp.body), .expected_content_digest = digest };
    }

    pub fn fetchScan(
        self: *ApiHttpClient,
        base_uri: []const u8,
        table_name: []const u8,
        body: ?[]const u8,
    ) !ScanResponse {
        const path = try std.fmt.allocPrint(self.alloc, "{s}{s}{s}", .{
            routes.Routes.tables_prefix,
            table_name,
            routes.Routes.documents_suffix,
        });
        defer self.alloc.free(path);
        const uri = try self.joinRoute(base_uri, path);
        defer self.alloc.free(uri);

        var resp = try self.executeRequest(.{
            .method = .POST,
            .uri = uri,
            .content_type = if (body != null) "application/json" else null,
            .body = body orelse "",
        });
        defer resp.deinit(self.alloc);
        if (resp.status != 200) {
            std.debug.panic("fetchQuery unexpected status={} uri={s} body={s}", .{ resp.status, uri, resp.body });
        }
        return .{
            .body = try self.alloc.dupe(u8, resp.body),
        };
    }

    pub fn fetchBackupTable(
        self: *ApiHttpClient,
        base_uri: []const u8,
        table_name: []const u8,
        body: []const u8,
    ) !TablesResponse {
        return self.fetchBackupTableWithHeaders(base_uri, table_name, body, &.{}, null);
    }

    pub fn fetchBackupTableFenced(
        self: *ApiHttpClient,
        base_uri: []const u8,
        table_name: []const u8,
        body: []const u8,
        fence: backup_contract.TableBackupFence,
    ) !TablesResponse {
        var metadata_group_id_buffer: [20]u8 = undefined;
        const metadata_group_id = try std.fmt.bufPrint(&metadata_group_id_buffer, "{d}", .{fence.metadata_group_id});
        var table_id_buffer: [20]u8 = undefined;
        const table_id = try std.fmt.bufPrint(&table_id_buffer, "{d}", .{fence.table_id});
        var topology_count_buffer: [20]u8 = undefined;
        const topology_count = try std.fmt.bufPrint(&topology_count_buffer, "{d}", .{fence.topology_range_count});
        const definition_digest = std.fmt.bytesToHex(fence.definition_digest, .lower);
        const topology_digest = std.fmt.bytesToHex(fence.topology_digest, .lower);
        var writer_not_after_buffer: [20]u8 = undefined;
        const writer_not_after = try std.fmt.bufPrint(
            &writer_not_after_buffer,
            "{d}",
            .{fence.writer_not_after_unix_ns orelse return error.InvalidBackupFence},
        );
        const headers = [_]http_common.RequestHeader{
            .{ .name = backup_contract.backup_fence_metadata_group_id_header, .value = metadata_group_id },
            .{ .name = backup_contract.backup_fence_metadata_incarnation_header, .value = &fence.metadata_incarnation },
            .{ .name = backup_contract.backup_fence_table_id_header, .value = table_id },
            .{ .name = backup_contract.backup_fence_definition_header, .value = &definition_digest },
            .{ .name = backup_contract.backup_fence_topology_count_header, .value = topology_count },
            .{ .name = backup_contract.backup_fence_topology_header, .value = &topology_digest },
            .{ .name = backup_contract.backup_writer_not_after_header, .value = writer_not_after },
        };
        var delivery_tracker: http_common.RequestDeliveryTracker = .{};
        return self.fetchBackupTableWithHeaders(base_uri, table_name, body, &headers, &delivery_tracker);
    }

    pub fn fetchBackupShardFenced(
        self: *ApiHttpClient,
        base_uri: []const u8,
        group_id: u64,
        table_name: []const u8,
        body: []const u8,
        fence: backup_contract.TableBackupFence,
        control: backup_contract.BackupOperationControl,
    ) !TablesResponse {
        return self.fetchBackupShardCohort(base_uri, group_id, table_name, body, fence, control, null);
    }

    pub fn fetchBackupPinControl(self: *ApiHttpClient, base_uri: []const u8, group_id: u64, table_name: []const u8, body: []const u8, control: backup_contract.BackupOperationControl) !TablesResponse {
        try control.ensureActive();
        const encoded_name = try percentEncodePathComponent(self.alloc, table_name);
        defer self.alloc.free(encoded_name);
        const path = try std.fmt.allocPrint(self.alloc, "{s}{d}{s}{s}{s}", .{ routes.Routes.internal_groups_prefix, group_id, routes.Routes.tables_prefix, encoded_name, routes.Routes.backup_shard_suffix });
        defer self.alloc.free(path);
        const uri = try self.joinRoute(base_uri, path);
        defer self.alloc.free(uri);
        const timeout_ms = try control.remainingTimeoutMs();
        var budget_buffer: [20]u8 = undefined;
        const budget = try std.fmt.bufPrint(&budget_buffer, "{d}", .{@min(timeout_ms, backup_contract.max_backup_server_budget_ms)});
        const headers = [_]http_common.RequestHeader{
            .{ .name = backup_contract.backup_pin_control_header, .value = "v1" },
            .{ .name = backup_contract.backup_remaining_ms_header, .value = budget },
        };
        var cancellation = http_common.RequestCancellation{ .borrowed_context = control.cancellation.ptr, .borrowed_is_cancelled = control.cancellation.is_cancelled_fn };
        var response = try self.executeRequest(.{ .method = .POST, .uri = uri, .headers = &headers, .content_type = "application/json", .body = body, .timeout_ms = timeout_ms, .cancellation = &cancellation });
        defer response.deinit(self.alloc);
        return switch (response.status) {
            200 => .{ .body = try self.alloc.dupe(u8, response.body) },
            404 => error.NotFound,
            409 => backupConflict(self.alloc, response.body, error.CatalogChanged),
            408, 504 => error.Timeout,
            503 => if (std.mem.eql(u8, response.body, backup_contract.backup_pin_rebuilding))
                error.IndexRebuilding
            else if (std.mem.eql(u8, response.body, backup_contract.backup_pin_enriching))
                error.EnrichmentRetryInProgress
            else
                error.BackupRepositoryBusy,
            else => error.UnexpectedHttpStatus,
        };
    }

    pub fn fetchRestoreOwner(self: *ApiHttpClient, base_uri: []const u8, group_id: u64, table_name: []const u8, request: @import("restore_owner.zig").Request, input_context: @import("antfly_local_sources").api_operation.RequestContext) !@import("restore_owner.zig").Response {
        const context = try input_context.platformDeadline();
        try context.ensureActive();
        const encoded_name = try percentEncodePathComponent(self.alloc, table_name);
        defer self.alloc.free(encoded_name);
        const path = try std.fmt.allocPrint(self.alloc, "{s}{d}{s}{s}{s}", .{ routes.Routes.internal_groups_prefix, group_id, routes.Routes.tables_prefix, encoded_name, routes.Routes.restore_owner_suffix });
        defer self.alloc.free(path);
        const uri = try self.joinRoute(base_uri, path);
        defer self.alloc.free(uri);
        const body = try record_json.valueAlloc(self.alloc, request, .{});
        defer self.alloc.free(body);
        try @import("restore_owner_contract.zig").validateRequestSize(body.len);
        const control: backup_contract.BackupOperationControl = .{ .deadline_ns = context.deadline_ns orelse (platform_time.monotonicNs() + 30 * std.time.ns_per_s), .cancellation = context.cancellation };
        var cancellation = http_common.RequestCancellation{ .borrowed_context = context.cancellation.ptr, .borrowed_is_cancelled = context.cancellation.is_cancelled_fn };
        var response = try self.executeRequest(.{ .method = .POST, .uri = uri, .content_type = "application/json", .body = body, .timeout_ms = try control.remainingTimeoutMs(), .cancellation = &cancellation });
        defer response.deinit(self.alloc);
        switch (response.status) {
            200 => {},
            400, 409 => return error.RestoreStagingScopeChanged,
            422 => return @import("restore_source_errors.zig").decodeOwnerFailure(self.alloc, response.body),
            413 => return error.InvalidBackupRequest,
            408, 504 => return error.Timeout,
            503 => {
                const source_errors = @import("restore_source_errors.zig");
                if (std.mem.eql(u8, response.body, source_errors.owner_key_unavailable_response)) return error.NativeBackupRestoreKeyringUnavailable;
                if (std.mem.eql(u8, response.body, source_errors.owner_group_unavailable_response)) return error.GroupLeaderUnavailable;
                return error.RestoreValidationPending;
            },
            404 => return error.RestoreValidationPending,
            else => return error.UnexpectedHttpStatus,
        }
        const parsed = try record_json.parseFromSlice(@import("restore_owner.zig").Response, self.alloc, response.body, .{});
        defer parsed.deinit();
        return parsed.value;
    }

    pub fn fetchRestoreParentActivation(self: *ApiHttpClient, base_uri: []const u8, group_id: u64, table_name: []const u8, request: @import("restore_parent_activation.zig").Request, input_context: @import("antfly_local_sources").api_operation.RequestContext) !@import("restore_parent_activation.zig").Response {
        const context = try input_context.platformDeadline();
        try context.ensureActive();
        try request.validate(group_id);
        const encoded_name = try percentEncodePathComponent(self.alloc, table_name);
        defer self.alloc.free(encoded_name);
        const path = try std.fmt.allocPrint(self.alloc, "{s}{d}{s}{s}{s}", .{ routes.Routes.internal_groups_prefix, group_id, routes.Routes.tables_prefix, encoded_name, routes.Routes.restore_parent_activation_suffix });
        defer self.alloc.free(path);
        const uri = try self.joinRoute(base_uri, path);
        defer self.alloc.free(uri);
        const body = try record_json.valueAlloc(self.alloc, request, .{});
        defer self.alloc.free(body);
        if (body.len > 4096) return error.InvalidRestoreStaging;
        const control: backup_contract.BackupOperationControl = .{ .deadline_ns = context.deadline_ns orelse (platform_time.monotonicNs() + 30 * std.time.ns_per_s), .cancellation = context.cancellation };
        var cancellation = http_common.RequestCancellation{ .borrowed_context = context.cancellation.ptr, .borrowed_is_cancelled = context.cancellation.is_cancelled_fn };
        var response = try self.executeRequest(.{ .method = .POST, .uri = uri, .content_type = "application/json", .body = body, .timeout_ms = try control.remainingTimeoutMs(), .cancellation = &cancellation });
        defer response.deinit(self.alloc);
        switch (response.status) {
            200 => {},
            400, 409 => return error.RestoreStagingScopeChanged,
            408, 504 => return error.Timeout,
            404, 503 => return error.RestoreValidationPending,
            else => return error.UnexpectedHttpStatus,
        }
        const parsed = try record_json.parseFromSlice(@import("restore_parent_activation.zig").Response, self.alloc, response.body, .{});
        defer parsed.deinit();
        return parsed.value;
    }

    fn fetchFkGenerationControl(self: *ApiHttpClient, comptime Response: type, suffix: []const u8, base_uri: []const u8, group_id: u64, table_name: []const u8, request: anytype, input_context: @import("antfly_local_sources").api_operation.RequestContext) !Response {
        const context = try input_context.platformDeadline();
        try context.ensureActive();
        try request.validate(group_id);
        const encoded_name = try percentEncodePathComponent(self.alloc, table_name);
        defer self.alloc.free(encoded_name);
        const path = try std.fmt.allocPrint(self.alloc, "{s}{d}{s}{s}{s}", .{ routes.Routes.internal_groups_prefix, group_id, routes.Routes.tables_prefix, encoded_name, suffix });
        defer self.alloc.free(path);
        const uri = try self.joinRoute(base_uri, path);
        defer self.alloc.free(uri);
        const body = try record_json.valueAlloc(self.alloc, request, .{});
        defer self.alloc.free(body);
        if (body.len > 4096) return error.InvalidGenerationPublication;
        const control: backup_contract.BackupOperationControl = .{ .deadline_ns = context.deadline_ns orelse (platform_time.monotonicNs() + 30 * std.time.ns_per_s), .cancellation = context.cancellation };
        var cancellation = http_common.RequestCancellation{ .borrowed_context = context.cancellation.ptr, .borrowed_is_cancelled = context.cancellation.is_cancelled_fn };
        var response = try self.executeRequest(.{ .method = .POST, .uri = uri, .content_type = "application/json", .body = body, .timeout_ms = try control.remainingTimeoutMs(), .cancellation = &cancellation });
        defer response.deinit(self.alloc);
        if (comptime Response == @import("relational_fk_generation_publication.zig").SourceReceipt) {
            if (@import("relational_fk_generation_publication.zig").isSourceDrainingFailure(response.status, response.body)) return error.TransactionTopologyBusy;
        }
        switch (response.status) {
            200 => {},
            400, 409 => return error.GenerationAdmissionChanged,
            408, 504 => return error.Timeout,
            404, 503 => return error.GenerationAdmissionPending,
            else => return error.UnexpectedHttpStatus,
        }
        const parsed = try record_json.parseFromSlice(Response, self.alloc, response.body, .{});
        defer parsed.deinit();
        try parsed.value.validate(request);
        return parsed.value;
    }

    pub fn fetchFkGenerationParent(self: *ApiHttpClient, base_uri: []const u8, group_id: u64, table_name: []const u8, request: @import("relational_fk_generation_publication.zig").Request, context: @import("antfly_local_sources").api_operation.RequestContext) !@import("relational_fk_generation_publication.zig").Receipt {
        return self.fetchFkGenerationControl(@import("relational_fk_generation_publication.zig").Receipt, routes.Routes.fk_generation_parent_suffix, base_uri, group_id, table_name, request, context);
    }

    pub fn fetchFkGenerationSource(self: *ApiHttpClient, base_uri: []const u8, group_id: u64, table_name: []const u8, request: @import("relational_fk_generation_publication.zig").SourceRequest, context: @import("antfly_local_sources").api_operation.RequestContext) !@import("relational_fk_generation_publication.zig").SourceReceipt {
        return self.fetchFkGenerationControl(@import("relational_fk_generation_publication.zig").SourceReceipt, routes.Routes.fk_generation_source_suffix, base_uri, group_id, table_name, request, context);
    }

    /// Owned physical progress; no automatic retry or build-completion ACK.
    pub fn fetchRelationalIndexClaims(self: *ApiHttpClient, base_uri: []const u8, group_id: u64, table_name: []const u8, request: @import("relational_index/owner_execution.zig").ClaimRequest, input_context: @import("antfly_local_sources").api_operation.RequestContext) !std.json.Parsed(@import("relational_index/owner_execution.zig").ClaimResponse) {
        return self.fetchRelationalIndexOwner(true, base_uri, group_id, table_name, request, input_context);
    }

    pub fn fetchRelationalIndexControl(self: *ApiHttpClient, base_uri: []const u8, group_id: u64, table_name: []const u8, request: @import("relational_index/owner_execution.zig").Request, input_context: @import("antfly_local_sources").api_operation.RequestContext) !std.json.Parsed(@import("relational_index/owner_execution.zig").ControlResponse) {
        return self.fetchRelationalIndexOwner(false, base_uri, group_id, table_name, request, input_context);
    }

    pub const SchemaPreparationResponse = struct {
        alloc: std.mem.Allocator,
        transport: http_common.HttpResponse,
        value: @import("schema_validation/preparation.zig").Response,

        pub fn deinit(self: *@This()) void {
            self.transport.deinit(self.alloc);
            self.* = undefined;
        }
    };

    pub fn fetchSchemaValidationPreparation(self: *ApiHttpClient, base_uri: []const u8, group: u64, table: []const u8, request: @import("schema_validation/preparation.zig").Request, input: @import("antfly_local_sources").api_operation.RequestContext) !SchemaPreparationResponse {
        const preparation = @import("schema_validation/preparation.zig");
        const context = try input.platformDeadline();
        try context.ensureActive();
        try request.validate(group);
        if (self.internal_service == null) return error.Unauthorized;
        const name = try percentEncodePathComponent(self.alloc, table);
        defer self.alloc.free(name);
        const path = try std.fmt.allocPrint(self.alloc, "{s}{d}{s}{s}{s}", .{ routes.Routes.internal_groups_prefix, group, routes.Routes.tables_prefix, name, routes.Routes.schema_validation_prepare_suffix });
        defer self.alloc.free(path);
        const uri = try self.joinRoute(base_uri, path);
        defer self.alloc.free(uri);
        const body = try record_json.valueAlloc(self.alloc, request, .{});
        defer self.alloc.free(body);
        if (body.len > preparation.max_request_bytes) return error.TransactionTooLarge;
        const control: backup_contract.BackupOperationControl = .{ .deadline_ns = context.deadline_ns orelse platform_time.monotonicNs() +| preparation.max_budget_ms * std.time.ns_per_ms, .cancellation = context.cancellation };
        const remaining = @min(preparation.max_budget_ms, try control.remainingTimeoutMs());
        var buffer: [20]u8 = undefined;
        const budget = try std.fmt.bufPrint(&buffer, "{d}", .{remaining});
        var cancellation = http_common.RequestCancellation.fromToken(context.cancellation);
        var response = try self.executeRequest(.{ .method = .POST, .uri = uri, .content_type = "application/json", .body = body, .timeout_ms = remaining, .cancellation = &cancellation, .max_response_bytes = preparation.max_response_bytes, .headers = &.{.{ .name = preparation.remaining_ms_header, .value = budget }} });
        errdefer response.deinit(self.alloc);
        if (response.body.len > preparation.max_response_bytes) return error.InvalidSchemaValidationJob;
        switch (response.status) {
            200 => {},
            401, 403 => return error.Unauthorized,
            400 => return error.InvalidSchemaValidationJob,
            409 => return error.SchemaValidationJobChanged,
            413 => return error.TransactionTooLarge,
            408, 504 => return error.Timeout,
            404, 503 => return error.GenerationAdmissionPending,
            else => return error.UnexpectedHttpStatus,
        }
        const content_type = response.content_type orelse response.header("content-type") orelse return error.InvalidSchemaValidationJob;
        if (!std.ascii.eqlIgnoreCase(std.mem.trim(u8, std.mem.sliceTo(content_type, ';'), " \t"), "application/octet-stream")) return error.InvalidSchemaValidationJob;
        const value = try preparation.decode(response.body);
        try value.requireFor(group, request);
        return .{ .alloc = self.alloc, .transport = response, .value = value };
    }

    /// The caller verifies Response.requireFor against the actual captured
    /// descriptor. Transport retains the exact response bytes and allocator.
    pub fn fetchTableRetirementPreparation(self: *ApiHttpClient, base_uri: []const u8, group: u64, table: []const u8, request: @import("table_retirement_preparation.zig").Request, input: @import("antfly_local_sources").api_operation.RequestContext) ![]u8 {
        const preparation = @import("table_retirement_preparation.zig");
        const transport = @import("schema_validation/preparation.zig");
        const context = try input.platformDeadline();
        try context.ensureActive();
        try request.validate(group);
        if (table.len == 0) return error.InvalidCatalogRecord;
        if (self.internal_service == null) return error.Unauthorized;
        const name = try percentEncodePathComponent(self.alloc, table);
        defer self.alloc.free(name);
        const path = try std.fmt.allocPrint(self.alloc, "{s}{d}{s}{s}{s}", .{ routes.Routes.internal_groups_prefix, group, routes.Routes.tables_prefix, name, routes.Routes.schema_validation_prepare_suffix });
        defer self.alloc.free(path);
        const uri = try self.joinRoute(base_uri, path);
        defer self.alloc.free(uri);
        const body = try std.json.Stringify.valueAlloc(self.alloc, .{ .retirement = request }, .{});
        defer self.alloc.free(body);
        if (body.len > preparation.max_request_bytes) return error.TransactionTooLarge;
        const control: backup_contract.BackupOperationControl = .{ .deadline_ns = context.deadline_ns orelse platform_time.monotonicNs() +| transport.max_budget_ms * std.time.ns_per_ms, .cancellation = context.cancellation };
        const remaining = @min(transport.max_budget_ms, try control.remainingTimeoutMs());
        var buffer: [20]u8 = undefined;
        const budget = try std.fmt.bufPrint(&buffer, "{d}", .{remaining});
        var cancellation = http_common.RequestCancellation.fromToken(context.cancellation);
        var response = try self.executeRequest(.{ .method = .POST, .uri = uri, .content_type = "application/json", .body = body, .timeout_ms = remaining, .cancellation = &cancellation, .max_response_bytes = preparation.max_response_bytes, .headers = &.{.{ .name = transport.remaining_ms_header, .value = budget }} });
        defer response.deinit(self.alloc);
        switch (response.status) {
            200 => {},
            401, 403 => return error.Unauthorized,
            400 => return error.InvalidCatalogRecord,
            409 => return error.CatalogGenerationChanged,
            413 => return error.TransactionTooLarge,
            408, 504 => return error.Timeout,
            404, 503 => return error.GenerationAdmissionPending,
            else => return error.UnexpectedHttpStatus,
        }
        if (response.body.len == 0 or response.body.len > preparation.max_response_bytes) return error.InvalidResponse;
        const content_type = response.content_type orelse response.header("content-type") orelse return error.InvalidResponse;
        if (!std.ascii.eqlIgnoreCase(std.mem.trim(u8, std.mem.sliceTo(content_type, ';'), " \t"), "application/json")) return error.InvalidResponse;
        // A linked executor may own its response with a different allocator.
        // Transfer only compatible custody; otherwise retain one owned copy.
        const owner = response.owner_allocator orelse self.alloc;
        if (owner.ptr != self.alloc.ptr or owner.vtable != self.alloc.vtable)
            return self.alloc.dupe(u8, response.body);
        const result = response.body;
        response.body = &.{};
        return result;
    }

    fn fetchRelationalIndexOwner(self: *ApiHttpClient, comptime claims: bool, base_uri: []const u8, group_id: u64, table_name: []const u8, request: if (claims) @import("relational_index/owner_execution.zig").ClaimRequest else @import("relational_index/owner_execution.zig").Request, input_context: @import("antfly_local_sources").api_operation.RequestContext) !std.json.Parsed(if (claims) @import("relational_index/owner_execution.zig").ClaimResponse else @import("relational_index/owner_execution.zig").ControlResponse) {
        const execution = @import("relational_index/owner_execution.zig");
        const native = @import("antfly_local_sources").storage_db_relational_index_owner_control;
        const invalid_receipt = if (claims) error.InvalidPrivateIndexClaimReceipt else error.InvalidPrivateIndexNativeReceipt;
        const context = try input_context.platformDeadline();
        try context.ensureActive();
        try request.validate(group_id);
        if (self.internal_service == null) return error.Unauthorized;
        const encoded_name = try percentEncodePathComponent(self.alloc, table_name);
        defer self.alloc.free(encoded_name);
        const path = try std.fmt.allocPrint(self.alloc, "{s}{d}{s}{s}{s}", .{ routes.Routes.internal_groups_prefix, group_id, routes.Routes.tables_prefix, encoded_name, if (claims) routes.Routes.relational_index_claims_suffix else routes.Routes.relational_index_control_suffix });
        defer self.alloc.free(path);
        const uri = try self.joinRoute(base_uri, path);
        defer self.alloc.free(uri);
        const body = try record_json.valueAlloc(self.alloc, request, .{});
        defer self.alloc.free(body);
        if (body.len > (if (claims) native.max_claim_wire_bytes else execution.max_control_request_bytes)) return error.TransactionTooLarge;
        const control: backup_contract.BackupOperationControl = .{ .deadline_ns = context.deadline_ns orelse (platform_time.monotonicNs() + 30 * std.time.ns_per_s), .cancellation = context.cancellation };
        const remaining_ms = @min(execution.max_claim_budget_ms, try control.remainingTimeoutMs());
        var budget_buffer: [20]u8 = undefined;
        const budget = try std.fmt.bufPrint(&budget_buffer, "{d}", .{remaining_ms});
        var cancellation = http_common.RequestCancellation{ .borrowed_context = context.cancellation.ptr, .borrowed_is_cancelled = context.cancellation.is_cancelled_fn };
        const max_response_bytes: usize = if (claims) (if (request.closure != null) @import("../metadata/relational_index/source_delivery.zig").max_wire_bytes else 32 * 1024) else if (request.operation == .source) execution.SourceResponse.max_wire_bytes else @import("../metadata/relational_index/publication.zig").max_ack_bytes + 4096;
        var response = self.executeRequest(.{ .method = .POST, .uri = uri, .content_type = "application/json", .body = body, .timeout_ms = remaining_ms, .cancellation = &cancellation, .max_response_bytes = max_response_bytes, .headers = &.{.{ .name = if (claims) execution.claim_remaining_ms_header else execution.control_remaining_ms_header, .value = budget }} }) catch |err| switch (err) {
            error.ResponseTooLarge => return invalid_receipt,
            else => return err,
        };
        defer response.deinit(self.alloc);
        if (response.body.len > max_response_bytes) return invalid_receipt;
        if (execution.claimHttpFailure(response.status, response.body)) |err| return err;
        switch (response.status) {
            200 => {},
            401, 403 => return error.Unauthorized,
            413 => return error.TransactionTooLarge,
            501 => return error.UnsupportedNativeIndexOwner,
            409 => return error.GenerationPublicationChanged,
            400 => return error.InvalidGenerationPublication,
            408, 504 => return error.Timeout,
            404, 503 => return error.GenerationAdmissionPending,
            else => return error.UnexpectedHttpStatus,
        }
        if (response.body.len == 0) return invalid_receipt;
        var parsed = record_json.parseFromSlice(if (claims) execution.ClaimResponse else execution.ControlResponse, self.alloc, response.body, .{ .allocate = .alloc_always, .ignore_unknown_fields = false }) catch |err| return switch (err) {
            error.OutOfMemory => err,
            else => invalid_receipt,
        };
        errdefer parsed.deinit();
        try parsed.value.validate(request);
        return parsed;
    }

    pub fn fetchFkInitialChild(self: *ApiHttpClient, base_uri: []const u8, group_id: u64, table_name: []const u8, request: @import("relational_fk_generation_publication.zig").InitialChildRequest, context: @import("antfly_local_sources").api_operation.RequestContext) !@import("relational_fk_generation_publication.zig").InitialChildReceipt {
        return self.fetchFkGenerationControl(@import("relational_fk_generation_publication.zig").InitialChildReceipt, routes.Routes.fk_initial_child_suffix, base_uri, group_id, table_name, request, context);
    }

    pub fn fetchRowPolicyInstall(self: *ApiHttpClient, base_uri: []const u8, group_id: u64, table_name: []const u8, request: @import("row_policy_install.zig").Request, input_context: @import("antfly_local_sources").api_operation.RequestContext) !@import("row_policy_install.zig").Response {
        const context = try input_context.platformDeadline();
        try context.ensureActive();
        try @import("row_policy_install.zig").validate(request, group_id);
        const encoded_name = try percentEncodePathComponent(self.alloc, table_name);
        defer self.alloc.free(encoded_name);
        const path = try std.fmt.allocPrint(self.alloc, "{s}{d}{s}{s}{s}", .{ routes.Routes.internal_groups_prefix, group_id, routes.Routes.tables_prefix, encoded_name, routes.Routes.row_policy_install_suffix });
        defer self.alloc.free(path);
        const uri = try self.joinRoute(base_uri, path);
        defer self.alloc.free(uri);
        const body = try record_json.valueAlloc(self.alloc, request, .{});
        defer self.alloc.free(body);
        if (body.len > 4096) return error.InvalidRowPolicyPublication;
        const control: backup_contract.BackupOperationControl = .{ .deadline_ns = context.deadline_ns orelse (platform_time.monotonicNs() + 30 * std.time.ns_per_s), .cancellation = context.cancellation };
        var cancellation = http_common.RequestCancellation{ .borrowed_context = context.cancellation.ptr, .borrowed_is_cancelled = context.cancellation.is_cancelled_fn };
        var response = try self.executeRequest(.{ .method = .POST, .uri = uri, .content_type = "application/json", .body = body, .timeout_ms = try control.remainingTimeoutMs(), .cancellation = &cancellation });
        defer response.deinit(self.alloc);
        switch (response.status) {
            200 => {},
            400, 409 => return error.RowPolicyCatalogChanged,
            408, 504 => return error.Timeout,
            404, 503 => return error.RowPolicyInstallationPending,
            else => return error.UnexpectedHttpStatus,
        }
        const parsed = try record_json.parseFromSlice(@import("row_policy_install.zig").Response, self.alloc, response.body, .{});
        defer parsed.deinit();
        return parsed.value;
    }

    pub fn fetchBackupShardCohort(
        self: *ApiHttpClient,
        base_uri: []const u8,
        group_id: u64,
        table_name: []const u8,
        body: []const u8,
        fence: backup_contract.TableBackupFence,
        control: backup_contract.BackupOperationControl,
        cohort: ?@import("antfly_local_sources").storage_db_relational_integrity_topology_contract.Fence,
    ) !TablesResponse {
        if (cohort) |value| if (value.owner_group_id != group_id or value.namespace.table_id != fence.table_id or value.role != .backup_snapshot)
            return error.InvalidBackupFence;
        try control.ensureActive();
        const client_timeout_ms = try control.remainingTimeoutMs();
        if (client_timeout_ms <= backup_contract.backup_server_response_reserve_ms)
            return error.Timeout;
        const server_budget_ms = @min(
            backup_contract.max_backup_server_budget_ms,
            client_timeout_ms - backup_contract.backup_server_response_reserve_ms,
        );
        var metadata_group_id_buffer: [20]u8 = undefined;
        const metadata_group_id = try std.fmt.bufPrint(&metadata_group_id_buffer, "{d}", .{fence.metadata_group_id});
        var table_id_buffer: [20]u8 = undefined;
        const table_id = try std.fmt.bufPrint(&table_id_buffer, "{d}", .{fence.table_id});
        var topology_count_buffer: [20]u8 = undefined;
        const topology_count = try std.fmt.bufPrint(&topology_count_buffer, "{d}", .{fence.topology_range_count});
        const definition_digest = std.fmt.bytesToHex(fence.definition_digest, .lower);
        const topology_digest = std.fmt.bytesToHex(fence.topology_digest, .lower);
        var writer_not_after_buffer: [20]u8 = undefined;
        const writer_not_after = try std.fmt.bufPrint(
            &writer_not_after_buffer,
            "{d}",
            .{fence.writer_not_after_unix_ns orelse return error.InvalidBackupFence},
        );
        var remaining_ms_buffer: [10]u8 = undefined;
        const remaining_ms = try std.fmt.bufPrint(&remaining_ms_buffer, "{d}", .{server_budget_ms});
        const cohort_hex = if (cohort) |value| std.fmt.bytesToHex(try value.encode(), .lower) else null;
        const sealed_handle = try backup_contract.sealedHandleForGroup(control.sealed_handles, group_id);
        if (sealed_handle != null and cohort != null) return error.InvalidBackupFence;
        const sealed_json = if (sealed_handle) |value| try record_json.valueAlloc(self.alloc, value, .{}) else null;
        defer if (sealed_json) |value| self.alloc.free(value);
        const headers = [_]http_common.RequestHeader{
            .{ .name = backup_contract.backup_fence_metadata_group_id_header, .value = metadata_group_id },
            .{ .name = backup_contract.backup_fence_metadata_incarnation_header, .value = &fence.metadata_incarnation },
            .{ .name = backup_contract.backup_fence_table_id_header, .value = table_id },
            .{ .name = backup_contract.backup_fence_definition_header, .value = &definition_digest },
            .{ .name = backup_contract.backup_fence_topology_count_header, .value = topology_count },
            .{ .name = backup_contract.backup_fence_topology_header, .value = &topology_digest },
            .{ .name = backup_contract.backup_writer_not_after_header, .value = writer_not_after },
            .{ .name = backup_contract.backup_remaining_ms_header, .value = remaining_ms },
            .{ .name = if (sealed_json != null) backup_contract.backup_sealed_handle_header else backup_contract.backup_cohort_fence_header, .value = sealed_json orelse if (cohort_hex) |*value| value else "" },
        };
        const suffix = try std.fmt.allocPrint(self.alloc, "{s}{s}{s}", .{
            routes.Routes.tables_prefix,
            table_name,
            routes.Routes.backup_shard_suffix,
        });
        defer self.alloc.free(suffix);
        const path = try std.fmt.allocPrint(self.alloc, "{s}{d}{s}", .{
            routes.Routes.internal_groups_prefix,
            group_id,
            suffix,
        });
        defer self.alloc.free(path);
        const uri = try self.joinRoute(base_uri, path);
        defer self.alloc.free(uri);

        var delivery_tracker: http_common.RequestDeliveryTracker = .{};
        var cancellation = http_common.RequestCancellation{
            .borrowed_context = control.cancellation.ptr,
            .borrowed_is_cancelled = control.cancellation.is_cancelled_fn,
        };
        var resp = self.executeRequest(.{
            .method = .POST,
            .uri = uri,
            .headers = if (sealed_json != null or cohort != null) &headers else headers[0 .. headers.len - 1],
            .content_type = "application/json",
            .body = body,
            .delivery_tracker = &delivery_tracker,
            .timeout_ms = client_timeout_ms,
            .cancellation = &cancellation,
        }) catch |err| {
            const delivery = delivery_tracker.load();
            if (!write_outcome.transportFailure(delivery, err).mayResubmit()) {
                std.log.warn("backup shard outcome unknown group_id={d} delivery={s} err={s}", .{ group_id, @tagName(delivery), @errorName(err) });
                return error.BackupOutcomeAmbiguous;
            }
            return err;
        };
        defer resp.deinit(self.alloc);
        return switch (resp.status) {
            200 => .{ .body = try self.alloc.dupe(u8, resp.body) },
            404 => error.NotFound,
            409 => error.CatalogChanged,
            // The shard reports ambiguous publication as 500. A gateway
            // failure can also hide a completed write. Neither response
            // permits the coordinator to roll back another live publisher.
            408, 500, 502, 504 => blk: {
                if (resp.status == 408 or resp.status == 504) {
                    if (resp.header(backup_contract.backup_outcome_header)) |outcome| {
                        if (std.mem.eql(u8, outcome, backup_contract.backup_outcome_stopped_v1))
                            break :blk error.Timeout;
                    }
                }
                std.log.warn("backup shard outcome unknown group_id={d} status={d}", .{ group_id, resp.status });
                break :blk error.BackupOutcomeAmbiguous;
            },
            else => error.UnexpectedHttpStatus,
        };
    }

    fn fetchBackupTableWithHeaders(
        self: *ApiHttpClient,
        base_uri: []const u8,
        table_name: []const u8,
        body: []const u8,
        headers: []const http_common.RequestHeader,
        delivery_tracker: ?*http_common.RequestDeliveryTracker,
    ) !TablesResponse {
        const path = try std.fmt.allocPrint(self.alloc, "{s}{s}{s}", .{
            routes.Routes.tables_prefix,
            table_name,
            routes.Routes.backup_suffix,
        });
        defer self.alloc.free(path);
        const uri = try self.joinRoute(base_uri, path);
        defer self.alloc.free(uri);

        var resp = self.executeRequest(.{
            .method = .POST,
            .uri = uri,
            .headers = headers,
            .content_type = "application/json",
            .body = body,
            .delivery_tracker = delivery_tracker,
        }) catch |err| {
            if (delivery_tracker) |tracker| {
                const delivery = tracker.load();
                if (!write_outcome.transportFailure(delivery, err).mayResubmit())
                    return error.BackupOutcomeAmbiguous;
            }
            return err;
        };
        defer resp.deinit(self.alloc);
        if (resp.status != 201) {
            if (resp.status == 409) return backupConflict(self.alloc, resp.body, error.UnexpectedHttpStatus);
            if (resp.status == 503) return backupUnavailable(self.alloc, resp.body);
            return error.UnexpectedHttpStatus;
        }
        return .{ .body = try self.alloc.dupe(u8, resp.body) };
    }

    pub fn fetchRestoreTable(
        self: *ApiHttpClient,
        base_uri: []const u8,
        table_name: []const u8,
        body: []const u8,
    ) !TablesResponse {
        const path = try std.fmt.allocPrint(self.alloc, "{s}{s}{s}", .{
            routes.Routes.tables_prefix,
            table_name,
            routes.Routes.restore_suffix,
        });
        defer self.alloc.free(path);
        const uri = try self.joinRoute(base_uri, path);
        defer self.alloc.free(uri);

        var resp = try self.executeRequest(.{
            .method = .POST,
            .uri = uri,
            .content_type = "application/json",
            .body = body,
        });
        defer resp.deinit(self.alloc);
        if (resp.status != 202) return error.UnexpectedHttpStatus;
        return .{ .body = try self.alloc.dupe(u8, resp.body) };
    }

    pub fn fetchClusterBackup(
        self: *ApiHttpClient,
        base_uri: []const u8,
        body: []const u8,
    ) !TablesResponse {
        const uri = try self.joinRoute(base_uri, routes.Routes.backup);
        defer self.alloc.free(uri);

        var resp = try self.executeRequest(.{
            .method = .POST,
            .uri = uri,
            .content_type = "application/json",
            .body = body,
        });
        defer resp.deinit(self.alloc);
        if (resp.status == 409) return backupConflict(self.alloc, resp.body, error.UnexpectedHttpStatus);
        if (resp.status == 503) return backupUnavailable(self.alloc, resp.body);
        if (resp.status != 200) return error.UnexpectedHttpStatus;
        return .{ .body = try self.alloc.dupe(u8, resp.body) };
    }

    /// Tries each endpoint at most once, advancing only when an endpoint
    /// explicitly reports the retry-safe metadata-leader-unavailable response.
    /// Other failures are returned immediately so a POST is never replayed
    /// after an ambiguous transport or application failure.
    pub fn fetchClusterBackupFromEndpoints(
        self: *ApiHttpClient,
        base_uris: []const []const u8,
        body: []const u8,
    ) !LoadBalancedTablesResponse {
        if (base_uris.len == 0) return error.NoApiEndpoints;
        const path = routes.Routes.backup;

        for (base_uris, 0..) |base_uri, endpoint_index| {
            const uri = try self.joinRoute(base_uri, path);
            defer self.alloc.free(uri);

            var resp = try self.executeRequest(.{
                .method = .POST,
                .uri = uri,
                .content_type = "application/json",
                .body = body,
            });
            defer resp.deinit(self.alloc);
            if (resp.status == 409) return backupConflict(self.alloc, resp.body, error.UnexpectedHttpStatus);
            if (resp.status == 200) {
                return .{
                    .body = try self.alloc.dupe(u8, resp.body),
                    .endpoint_index = endpoint_index,
                    .attempts = endpoint_index + 1,
                };
            }
            if (!isRetryableMetadataLeaderResponse(resp)) {
                if (resp.status == 503) return backupUnavailable(self.alloc, resp.body);
                return error.UnexpectedHttpStatus;
            }
        }
        return error.MetadataLeaderUnavailable;
    }

    pub fn fetchClusterRestore(
        self: *ApiHttpClient,
        base_uri: []const u8,
        body: []const u8,
    ) !TablesResponse {
        const uri = try self.joinRoute(base_uri, routes.Routes.restore);
        defer self.alloc.free(uri);

        var resp = try self.executeRequest(.{
            .method = .POST,
            .uri = uri,
            .content_type = "application/json",
            .body = body,
        });
        defer resp.deinit(self.alloc);
        if (resp.status != 202) return error.UnexpectedHttpStatus;
        return .{ .body = try self.alloc.dupe(u8, resp.body) };
    }

    pub fn fetchListBackups(
        self: *ApiHttpClient,
        base_uri: []const u8,
        location: []const u8,
    ) !TablesResponse {
        const path = try std.fmt.allocPrint(self.alloc, "{s}?location={s}", .{ routes.Routes.backups, location });
        defer self.alloc.free(path);
        const uri = try self.joinRoute(base_uri, path);
        defer self.alloc.free(uri);

        var resp = try self.executeRequest(.{
            .method = .GET,
            .uri = uri,
        });
        defer resp.deinit(self.alloc);
        if (resp.status != 200) return error.UnexpectedHttpStatus;
        return .{ .body = try self.alloc.dupe(u8, resp.body) };
    }

    pub fn fetchGroupScan(
        self: *ApiHttpClient,
        base_uri: []const u8,
        group_id: u64,
        table_name: []const u8,
        body: ?[]const u8,
    ) !ScanResponse {
        return self.fetchGroupScanControlled(base_uri, group_id, table_name, body, null, null);
    }

    pub fn fetchGroupScanControlled(
        self: *ApiHttpClient,
        base_uri: []const u8,
        group_id: u64,
        table_name: []const u8,
        body: ?[]const u8,
        timeout_ms: ?u32,
        cancellation: ?*const http_common.RequestCancellation,
    ) !ScanResponse {
        const suffix = try std.fmt.allocPrint(self.alloc, "{s}{s}{s}", .{
            routes.Routes.tables_prefix,
            table_name,
            routes.Routes.documents_suffix,
        });
        defer self.alloc.free(suffix);
        const path = try std.fmt.allocPrint(self.alloc, "{s}{d}{s}", .{ routes.Routes.internal_groups_prefix, group_id, suffix });
        defer self.alloc.free(path);
        const uri = try self.joinRoute(base_uri, path);
        defer self.alloc.free(uri);

        var resp = try self.executeRequest(.{
            .method = .POST,
            .uri = uri,
            .content_type = if (body != null) "application/json" else null,
            .body = body orelse "",
            .timeout_ms = timeout_ms,
            .cancellation = cancellation,
        });
        defer resp.deinit(self.alloc);
        if (remoteGroupScanError(resp.status, resp.body)) |err| return err;
        switch (resp.status) {
            200 => try requirePrivacyAck(resp, try privacyVersionFromBody(self.alloc, body)),
            409 => return remoteGroupConflictError(resp.body),
            503 => return remoteStorageReadUnavailableError(resp.body),
            else => return error.UnexpectedHttpStatus,
        }
        return .{ .body = try self.alloc.dupe(u8, resp.body) };
    }

    pub fn fetchGroupScanStream(
        self: *ApiHttpClient,
        base_uri: []const u8,
        group_id: u64,
        table_name: []const u8,
        body: ?[]const u8,
        timeout_ms: ?u32,
        cancellation: ?*const http_common.RequestCancellation,
        downstream: http_common.StreamWriter,
    ) !?bool {
        return self.fetchGroupScanStreamWithPolicy(base_uri, group_id, table_name, body, timeout_ms, cancellation, downstream, .{});
    }

    pub fn fetchGroupScanStreamWithPolicy(
        self: *ApiHttpClient,
        base_uri: []const u8,
        group_id: u64,
        table_name: []const u8,
        body: ?[]const u8,
        timeout_ms: ?u32,
        cancellation: ?*const http_common.RequestCancellation,
        downstream: http_common.StreamWriter,
        options: db_mod.types.ScanOptions,
    ) !?bool {
        const authority = @import("../usermgr/mod.zig").row_policy_authority;
        const proof = options.row_policy_principal_proof;
        if ((proof.len == 0) != (options.row_policy_database.len == 0) or
            proof.len > authority.maximum_token_bytes or options.row_policy_database.len > authority.maximum_name_bytes) return error.InvalidArgument;
        for (proof) |byte| if (!std.ascii.isAlphanumeric(byte) and byte != ':' and byte != '.' and byte != '-' and byte != '_') return error.InvalidArgument;
        const database = if (proof.len != 0) try percentEncodePathComponent(self.alloc, options.row_policy_database) else null;
        defer if (database) |value| self.alloc.free(value);
        const policy_headers = [_]http_common.RequestHeader{
            .{ .name = authority.principal_header, .value = proof },
            .{ .name = authority.database_header, .value = database orelse "" },
            .{ .name = document_policy_header, .value = if (options.include_documents and options.include_all_fields) "all" else "scan" },
        };
        const suffix = try std.fmt.allocPrint(self.alloc, "{s}{s}{s}", .{
            routes.Routes.tables_prefix,
            table_name,
            routes.Routes.documents_suffix,
        });
        defer self.alloc.free(suffix);
        const path = try std.fmt.allocPrint(self.alloc, "{s}{d}{s}", .{ routes.Routes.internal_groups_prefix, group_id, suffix });
        defer self.alloc.free(path);
        const uri = try self.joinRoute(base_uri, path);
        defer self.alloc.free(uri);

        const StatusWriter = struct {
            alloc: std.mem.Allocator,
            downstream: http_common.StreamWriter,
            status: u16 = 0,
            protected: bool,
            privacy_version: ?[64]u8 = null,
            error_body: std.ArrayListUnmanaged(u8) = .empty,

            pub fn deinit(adapter: *@This()) void {
                adapter.error_body.deinit(adapter.alloc);
            }

            fn start(raw: *anyopaque, response_alloc: std.mem.Allocator, response: http_common.StreamingResponse) anyerror!void {
                const adapter: *@This() = @ptrCast(@alignCast(raw));
                adapter.status = response.status;
                if (response.status == 200) {
                    if (adapter.protected) {
                        for (response.headers) |header| {
                            if (std.ascii.eqlIgnoreCase(header.name, document_policy_ack) and std.mem.eql(u8, header.value, "1")) break;
                        } else return error.InvalidResponse;
                    }
                    try requirePrivacyAck(response, adapter.privacy_version);
                    try adapter.downstream.start(response_alloc, response);
                }
            }

            fn writeAll(raw: *anyopaque, bytes: []const u8) anyerror!void {
                const adapter: *@This() = @ptrCast(@alignCast(raw));
                if (adapter.status == 200) return try adapter.downstream.writeAll(bytes);
                if (adapter.error_body.items.len +| bytes.len > 64 * 1024)
                    return error.InvalidRemoteResponse;
                try adapter.error_body.appendSlice(adapter.alloc, bytes);
            }

            fn flush(raw: *anyopaque) anyerror!void {
                const adapter: *@This() = @ptrCast(@alignCast(raw));
                if (adapter.status == 200) try adapter.downstream.flush();
            }

            fn writer(adapter: *@This()) http_common.StreamWriter {
                return .{ .ptr = adapter, .vtable = &.{
                    .start = start,
                    .write_all = writeAll,
                    .flush = flush,
                } };
            }
        };
        var status_writer = StatusWriter{ .protected = proof.len != 0, .alloc = self.alloc, .downstream = downstream, .privacy_version = try privacyVersionFromBody(self.alloc, body) };
        defer status_writer.deinit();
        const handled = self.executeRequestStream(.{
            .method = .POST,
            .headers = if (proof.len != 0) &policy_headers else &.{},
            .uri = uri,
            .content_type = if (body != null) "application/json" else null,
            .body = body orelse "",
            .timeout_ms = timeout_ms,
            .cancellation = cancellation,
        }, status_writer.writer()) catch |err| {
            // A truncated denial must not fall back to another scan.
            if (status_writer.status == 401 or status_writer.status == 403) return error.Forbidden;
            return err;
        };
        if (handled != true) {
            if (status_writer.status == 401 or status_writer.status == 403) return error.Forbidden;
            // Only a capability miss before the first response callback
            // permits a buffered request. A sink may already own the prefix.
            if (status_writer.status != 0 or status_writer.error_body.items.len != 0) return error.InvalidRemoteResponse;
            return handled;
        }
        if (remoteGroupScanError(status_writer.status, status_writer.error_body.items)) |err| return err;
        switch (status_writer.status) {
            200 => return true,
            408 => return error.Canceled,
            409 => return remoteGroupConflictError(status_writer.error_body.items),
            503 => return remoteStorageReadUnavailableError(status_writer.error_body.items),
            504 => return error.DeadlineExceeded,
            else => return error.UnexpectedHttpStatus,
        }
    }

    pub fn fetchQuery(
        self: *ApiHttpClient,
        base_uri: []const u8,
        table_name: []const u8,
        body: []const u8,
    ) !QueryResponse {
        const path = try std.fmt.allocPrint(self.alloc, "{s}{s}{s}", .{
            routes.Routes.tables_prefix,
            table_name,
            routes.Routes.query_suffix,
        });
        defer self.alloc.free(path);
        const uri = try self.joinRoute(base_uri, path);
        defer self.alloc.free(uri);

        var resp = try self.executeRequest(.{
            .method = .POST,
            .uri = uri,
            .content_type = "application/json",
            .body = body,
        });
        defer resp.deinit(self.alloc);
        if (resp.status != 200) return error.UnexpectedHttpStatus;
        const response = QueryResponse{
            .owner_allocator = resp.owner_allocator orelse self.alloc,
            .content_type = resp.content_type,
            .body = resp.body,
        };
        resp.content_type = null;
        resp.body = &.{};
        return response;
    }

    /// Execute the public query route while preserving its HTTP status and
    /// error body. Higher-level callers normally use `fetchQuery`; recovery
    /// coordinators and conformance tests need the raw response to distinguish
    /// a retryable/fail-closed response from an accidentally partial success.
    pub fn fetchQueryRaw(
        self: *ApiHttpClient,
        base_uri: []const u8,
        table_name: []const u8,
        body: []const u8,
    ) !http_common.HttpResponse {
        const path = try std.fmt.allocPrint(self.alloc, "{s}{s}{s}", .{
            routes.Routes.tables_prefix,
            table_name,
            routes.Routes.query_suffix,
        });
        defer self.alloc.free(path);
        const uri = try self.joinRoute(base_uri, path);
        defer self.alloc.free(uri);

        return try self.executeRequest(.{
            .method = .POST,
            .uri = uri,
            .content_type = "application/json",
            .body = body,
        });
    }

    /// Execute the public global multi-query route. Each non-empty NDJSON
    /// line names its own table; preserving the raw response lets callers
    /// verify fail-closed status and response ordering across table owners.
    pub fn fetchGlobalMultiQueryRaw(
        self: *ApiHttpClient,
        base_uri: []const u8,
        body: []const u8,
    ) !http_common.HttpResponse {
        const uri = try self.joinRoute(base_uri, routes.Routes.query_suffix);
        defer self.alloc.free(uri);

        return try self.executeRequest(.{
            .method = .POST,
            .uri = uri,
            .content_type = "application/x-ndjson",
            .body = body,
        });
    }

    pub fn fetchRetrievalAgent(
        self: *ApiHttpClient,
        base_uri: []const u8,
        body: []const u8,
    ) !RetrievalAgentResponse {
        const uri = try self.joinRoute(base_uri, routes.Routes.agents_retrieval);
        defer self.alloc.free(uri);

        var resp = try self.executeRequest(.{
            .method = .POST,
            .uri = uri,
            .content_type = "application/json",
            .body = body,
        });
        defer resp.deinit(self.alloc);
        if (resp.status != 200) return error.UnexpectedHttpStatus;
        return .{
            .body = try self.alloc.dupe(u8, resp.body),
        };
    }

    pub fn fetchGroupQuery(
        self: *ApiHttpClient,
        base_uri: []const u8,
        group_id: u64,
        table_name: []const u8,
        body: []const u8,
    ) !QueryResponse {
        return self.fetchGroupQueryWithControl(base_uri, group_id, table_name, body, null, null);
    }

    pub fn fetchGroupQueryWithControl(
        self: *ApiHttpClient,
        base_uri: []const u8,
        group_id: u64,
        table_name: []const u8,
        body: []const u8,
        timeout_ms: ?u32,
        cancellation: ?*const http_common.RequestCancellation,
    ) !QueryResponse {
        const suffix = try std.fmt.allocPrint(self.alloc, "{s}{s}{s}", .{
            routes.Routes.tables_prefix,
            table_name,
            routes.Routes.query_suffix,
        });
        defer self.alloc.free(suffix);
        const path = try std.fmt.allocPrint(self.alloc, "{s}{d}{s}", .{ routes.Routes.internal_groups_prefix, group_id, suffix });
        defer self.alloc.free(path);
        const uri = try self.joinRoute(base_uri, path);
        defer self.alloc.free(uri);

        var resp = try self.executeRequest(.{
            .method = .POST,
            .uri = uri,
            .content_type = "application/json",
            .headers = if (self.include_resolved_indexes) &.{.{ .name = routes.resolved_indexes_header, .value = "1" }} else &.{},
            .body = body,
            .timeout_ms = timeout_ms,
            .cancellation = cancellation,
        });
        defer resp.deinit(self.alloc);
        switch (resp.status) {
            200 => try requireQueryScopeAcks(self.alloc, resp, body),
            401, 403 => return error.Forbidden,
            400 => return remotePreflightError(resp.body),
            408, 504 => return error.Timeout,
            409 => return remoteGroupConflictError(resp.body),
            422 => return remoteGroupQueryRejection(resp.body),
            503 => return remoteStorageReadUnavailableError(resp.body),
            else => return error.UnexpectedHttpStatus,
        }
        const response = QueryResponse{
            .owner_allocator = resp.owner_allocator orelse self.alloc,
            .identity_read_generation = try parseIdentityReadGenerationHeader(resp),
            .body = resp.body,
        };
        resp.body = &.{};
        return response;
    }

    pub fn fetchGroupQueryPreflight(
        self: *ApiHttpClient,
        base_uri: []const u8,
        group_id: u64,
        table_name: []const u8,
        body: []const u8,
        max_work: u32,
    ) !db_mod.RuntimePreflightSummary {
        return self.fetchGroupQueryPreflightWithControl(base_uri, group_id, table_name, body, max_work, null, null);
    }

    pub fn fetchGroupQueryPreflightWithControl(
        self: *ApiHttpClient,
        base_uri: []const u8,
        group_id: u64,
        table_name: []const u8,
        body: []const u8,
        max_work: u32,
        timeout_ms: ?u32,
        cancellation: ?*const http_common.RequestCancellation,
    ) !db_mod.RuntimePreflightSummary {
        const suffix = try std.fmt.allocPrint(self.alloc, "{s}{s}{s}", .{
            routes.Routes.tables_prefix,
            table_name,
            routes.Routes.query_preflight_suffix,
        });
        defer self.alloc.free(suffix);
        const path = try std.fmt.allocPrint(self.alloc, "{s}{d}{s}", .{ routes.Routes.internal_groups_prefix, group_id, suffix });
        defer self.alloc.free(path);
        const uri = try self.joinRoute(base_uri, path);
        defer self.alloc.free(uri);

        const preflight_body = if (max_work == 0)
            try self.alloc.dupe(u8, body)
        else blk: {
            var parsed_query_request = try ant_json.parseFromSlice(ant_json.Value, self.alloc, body, .{ .allocate = .alloc_always });
            defer parsed_query_request.deinit();
            break :blk try record_json.valueAlloc(self.alloc, QueryPreflightRequestWire{
                .query_request = parsed_query_request.value,
                .max_work = max_work,
            }, .{});
        };
        defer self.alloc.free(preflight_body);

        var resp = try self.executeRequest(.{
            .method = .POST,
            .uri = uri,
            .content_type = "application/json",
            .body = preflight_body,
            .timeout_ms = timeout_ms,
            .cancellation = cancellation,
        });
        defer resp.deinit(self.alloc);
        switch (resp.status) {
            200 => try requireQueryScopeAcks(self.alloc, resp, body),
            401, 403 => return error.Forbidden,
            408, 504 => return error.Timeout,
            400 => return remotePreflightError(resp.body),
            404 => return remotePreflightError(resp.body),
            409 => return remotePreflightError(resp.body),
            503 => return remoteStorageReadUnavailableError(resp.body),
            else => return error.UnexpectedHttpStatus,
        }

        var parsed = try record_json.parseFromSlice(RuntimePreflightSummaryWire, self.alloc, resp.body, .{ .allocate = .alloc_always });
        defer parsed.deinit();
        const result_refs = try dupeStringSlice(self.alloc, parsed.value.result_refs);
        errdefer freeStringSlice(self.alloc, result_refs);
        const graph_query_order = try dupeStringSlice(self.alloc, parsed.value.graph_query_order);
        errdefer freeStringSlice(self.alloc, graph_query_order);
        const text_indexes = try dupeTextIndexEstimates(self.alloc, parsed.value.text_indexes);
        errdefer freeTextIndexEstimates(self.alloc, text_indexes);
        const embedding_indexes = try dupeEmbeddingIndexEstimates(self.alloc, parsed.value.embedding_indexes);
        errdefer freeEmbeddingIndexEstimates(self.alloc, embedding_indexes);
        const graph_indexes = try dupeGraphIndexEstimates(self.alloc, parsed.value.graph_indexes);
        errdefer freeGraphIndexEstimates(self.alloc, graph_indexes);
        const text_query_stats = try distributed_stats_mod.cloneTextFieldStatsSlice(self.alloc, parsed.value.text_query_stats);
        errdefer distributed_stats_mod.deinitTextFieldStats(self.alloc, text_query_stats);
        var summary: db_mod.RuntimePreflightSummary = .{
            .result_refs = result_refs,
            .graph_query_order = graph_query_order,
            .text_indexes = text_indexes,
            .embedding_indexes = embedding_indexes,
            .graph_indexes = graph_indexes,
            .text_query_stats = text_query_stats,
            .doc_id_value_count = parsed.value.doc_id_value_count,
            .filter_id_count = parsed.value.filter_id_count,
            .exclude_id_count = parsed.value.exclude_id_count,
            .numeric_range_clause_count = parsed.value.numeric_range_clause_count,
            .term_range_clause_count = parsed.value.term_range_clause_count,
            .ip_range_clause_count = parsed.value.ip_range_clause_count,
            .bool_field_clause_count = parsed.value.bool_field_clause_count,
            .geo_filter_clause_count = parsed.value.geo_filter_clause_count,
            .positive_id_result_upper_bound = parsed.value.positive_id_result_upper_bound,
            .structured_filter_doc_count_estimate = parsed.value.structured_filter_doc_count_estimate,
            .structured_filter_doc_count_lower_bound = parsed.value.structured_filter_doc_count_lower_bound,
            .structured_filter_doc_count_sample_estimate = parsed.value.structured_filter_doc_count_sample_estimate,
            .structured_filter_count_exact = parsed.value.structured_filter_count_exact,
            .structured_filter_count_sample_size = parsed.value.structured_filter_count_sample_size,
            .structured_filter_count_budget_limit = parsed.value.structured_filter_count_budget_limit,
            .text_result_upper_bound = parsed.value.text_result_upper_bound,
            .text_term_doc_freq_total = parsed.value.text_term_doc_freq_total,
            .corpus_doc_count_estimate = parsed.value.corpus_doc_count_estimate,
            .selectivity_lower_bound_ratio = parsed.value.selectivity_lower_bound_ratio,
            .selectivity_sample_ratio = parsed.value.selectivity_sample_ratio,
            .selectivity_upper_bound_ratio = parsed.value.selectivity_upper_bound_ratio,
            .result_doc_upper_bound = parsed.value.result_doc_upper_bound,
            .result_doc_estimate = parsed.value.result_doc_estimate,
            .shard_result_window = parsed.value.shard_result_window,
            .shard_result_window_total = parsed.value.shard_result_window_total,
            .stored_projection_doc_upper_bound_total = parsed.value.stored_projection_doc_upper_bound_total,
            .effective_stored_projection_doc_estimate_total = parsed.value.effective_stored_projection_doc_estimate_total,
            .effective_stored_projection_doc_upper_bound_total = parsed.value.effective_stored_projection_doc_upper_bound_total,
            .rerank_doc_upper_bound = parsed.value.rerank_doc_upper_bound,
            .effective_rerank_doc_estimate = parsed.value.effective_rerank_doc_estimate,
            .effective_rerank_doc_upper_bound = parsed.value.effective_rerank_doc_upper_bound,
            .aggregation_may_scan_full_results = parsed.value.aggregation_may_scan_full_results,
            .aggregation_second_pass_doc_estimate = parsed.value.aggregation_second_pass_doc_estimate,
            .aggregation_second_pass_doc_upper_bound = parsed.value.aggregation_second_pass_doc_upper_bound,
            .shard_count = parsed.value.shard_count,
            .remote_shard_count = parsed.value.remote_shard_count,
            .dense_query_count = parsed.value.dense_query_count,
            .vector_worker_candidate_count = parsed.value.vector_worker_candidate_count,
            .vector_worker_fallback_count = parsed.value.vector_worker_fallback_count,
            .vector_worker_filter_constraint_count = parsed.value.vector_worker_filter_constraint_count,
            .vector_worker_requires_algebraic_filter_resolution = parsed.value.vector_worker_requires_algebraic_filter_resolution,
            .dense_effective_k_total = parsed.value.dense_effective_k_total,
            .dense_search_width_total = parsed.value.dense_search_width_total,
            .dense_search_width_max = parsed.value.dense_search_width_max,
            .dense_epsilon_max = parsed.value.dense_epsilon_max,
        };
        db_mod.deriveRuntimePreflightEstimates(&summary);
        return summary;
    }

    pub fn fetchGroupJoinPartition(
        self: *ApiHttpClient,
        base_uri: []const u8,
        group_id: u64,
        table_name: []const u8,
        body: []const u8,
    ) !QueryResponse {
        return self.fetchGroupJoinPartitionWithTimeout(base_uri, group_id, table_name, body, null);
    }

    pub fn fetchGroupJoinPartitionWithTimeout(
        self: *ApiHttpClient,
        base_uri: []const u8,
        group_id: u64,
        table_name: []const u8,
        body: []const u8,
        timeout_ms: ?u32,
    ) !QueryResponse {
        const suffix = try std.fmt.allocPrint(self.alloc, "{s}{s}{s}", .{
            routes.Routes.tables_prefix,
            table_name,
            routes.Routes.join_partition_suffix,
        });
        defer self.alloc.free(suffix);
        const path = try std.fmt.allocPrint(self.alloc, "{s}{d}{s}", .{ routes.Routes.internal_groups_prefix, group_id, suffix });
        defer self.alloc.free(path);
        const uri = try self.joinRoute(base_uri, path);
        defer self.alloc.free(uri);

        var resp = try self.executeRequest(.{
            .method = .POST,
            .uri = uri,
            .content_type = "application/json",
            .body = body,
            .timeout_ms = timeout_ms,
        });
        defer resp.deinit(self.alloc);
        switch (resp.status) {
            200 => {},
            401, 403 => return error.Forbidden,
            404 => return error.UnknownGroup,
            408, 504 => return error.Timeout,
            409 => return remoteGroupConflictError(resp.body),
            503 => return error.DistributedQueryUnavailable,
            else => return error.UnexpectedHttpStatus,
        }
        return .{ .body = try self.alloc.dupe(u8, resp.body) };
    }

    pub fn fetchGroupJoinRows(
        self: *ApiHttpClient,
        base_uri: []const u8,
        group_id: u64,
        table_name: []const u8,
        body: []const u8,
    ) !QueryResponse {
        return self.fetchGroupJoinRowsWithTimeout(base_uri, group_id, table_name, body, null);
    }

    pub fn fetchGroupJoinRowsWithTimeout(
        self: *ApiHttpClient,
        base_uri: []const u8,
        group_id: u64,
        table_name: []const u8,
        body: []const u8,
        timeout_ms: ?u32,
    ) !QueryResponse {
        const suffix = try std.fmt.allocPrint(self.alloc, "{s}{s}{s}", .{
            routes.Routes.tables_prefix,
            table_name,
            routes.Routes.join_rows_suffix,
        });
        defer self.alloc.free(suffix);
        const path = try std.fmt.allocPrint(self.alloc, "{s}{d}{s}", .{ routes.Routes.internal_groups_prefix, group_id, suffix });
        defer self.alloc.free(path);
        const uri = try self.joinRoute(base_uri, path);
        defer self.alloc.free(uri);

        var resp = try self.executeRequest(.{
            .method = .POST,
            .uri = uri,
            .content_type = "application/json",
            .body = body,
            .timeout_ms = timeout_ms,
        });
        defer resp.deinit(self.alloc);
        switch (resp.status) {
            200 => {},
            401, 403 => return error.Forbidden,
            404 => return error.UnknownGroup,
            408, 504 => return error.Timeout,
            409 => return remoteGroupConflictError(resp.body),
            503 => return error.DistributedQueryUnavailable,
            else => return error.UnexpectedHttpStatus,
        }
        return .{ .body = try self.alloc.dupe(u8, resp.body) };
    }

    pub fn fetchGroupJoinUnmatched(
        self: *ApiHttpClient,
        base_uri: []const u8,
        group_id: u64,
        table_name: []const u8,
        body: []const u8,
    ) !QueryResponse {
        return self.fetchGroupJoinUnmatchedWithTimeout(base_uri, group_id, table_name, body, null);
    }

    pub fn fetchGroupJoinUnmatchedWithTimeout(
        self: *ApiHttpClient,
        base_uri: []const u8,
        group_id: u64,
        table_name: []const u8,
        body: []const u8,
        timeout_ms: ?u32,
    ) !QueryResponse {
        const suffix = try std.fmt.allocPrint(self.alloc, "{s}{s}{s}", .{
            routes.Routes.tables_prefix,
            table_name,
            routes.Routes.join_unmatched_suffix,
        });
        defer self.alloc.free(suffix);
        const path = try std.fmt.allocPrint(self.alloc, "{s}{d}{s}", .{ routes.Routes.internal_groups_prefix, group_id, suffix });
        defer self.alloc.free(path);
        const uri = try self.joinRoute(base_uri, path);
        defer self.alloc.free(uri);

        var resp = try self.executeRequest(.{
            .method = .POST,
            .uri = uri,
            .content_type = "application/json",
            .body = body,
            .timeout_ms = timeout_ms,
        });
        defer resp.deinit(self.alloc);
        switch (resp.status) {
            200 => {},
            401, 403 => return error.Forbidden,
            404 => return error.UnknownGroup,
            408, 504 => return error.Timeout,
            409 => return remoteGroupConflictError(resp.body),
            503 => return error.DistributedQueryUnavailable,
            else => return error.UnexpectedHttpStatus,
        }
        return .{ .body = try self.alloc.dupe(u8, resp.body) };
    }

    pub fn fetchGroupTextStats(
        self: *ApiHttpClient,
        base_uri: []const u8,
        group_id: u64,
        table_name: []const u8,
        body: []const u8,
    ) !QueryResponse {
        return self.fetchGroupTextStatsWithControl(base_uri, group_id, table_name, body, null, null);
    }

    pub fn fetchGroupTextStatsWithControl(
        self: *ApiHttpClient,
        base_uri: []const u8,
        group_id: u64,
        table_name: []const u8,
        body: []const u8,
        timeout_ms: ?u32,
        cancellation: ?*const http_common.RequestCancellation,
    ) !QueryResponse {
        const suffix = try std.fmt.allocPrint(self.alloc, "{s}{s}{s}", .{
            routes.Routes.tables_prefix,
            table_name,
            routes.Routes.text_stats_suffix,
        });
        defer self.alloc.free(suffix);
        const path = try std.fmt.allocPrint(self.alloc, "{s}{d}{s}", .{ routes.Routes.internal_groups_prefix, group_id, suffix });
        defer self.alloc.free(path);
        const uri = try self.joinRoute(base_uri, path);
        defer self.alloc.free(uri);

        var resp = try self.executeRequest(.{
            .method = .POST,
            .uri = uri,
            .content_type = "application/json",
            .body = body,
            .timeout_ms = timeout_ms,
            .cancellation = cancellation,
        });
        defer resp.deinit(self.alloc);
        switch (resp.status) {
            200 => try requireQueryScopeAcks(self.alloc, resp, body),
            400 => return if (std.mem.eql(u8, resp.body, "invalid text stats request")) error.InvalidQueryRequest else remotePreflightError(resp.body),
            401, 403 => return error.Forbidden,
            408 => return error.Timeout,
            409 => return remoteGroupConflictError(resp.body),
            503 => return remoteStorageReadUnavailableError(resp.body),
            else => return error.UnexpectedHttpStatus,
        }
        return .{ .body = try self.alloc.dupe(u8, resp.body) };
    }

    pub fn fetchGroupAlgebraicPartials(
        self: *ApiHttpClient,
        base_uri: []const u8,
        group_id: u64,
        table_name: []const u8,
        body: []const u8,
    ) !QueryResponse {
        return self.fetchGroupAlgebraicPartialsWithControl(base_uri, group_id, table_name, body, null, null);
    }

    pub fn fetchGroupAlgebraicPartialsWithControl(
        self: *ApiHttpClient,
        base_uri: []const u8,
        group_id: u64,
        table_name: []const u8,
        body: []const u8,
        timeout_ms: ?u32,
        cancellation: ?*const http_common.RequestCancellation,
    ) !QueryResponse {
        const suffix = try std.fmt.allocPrint(self.alloc, "{s}{s}{s}", .{
            routes.Routes.tables_prefix,
            table_name,
            routes.Routes.algebraic_partials_suffix,
        });
        defer self.alloc.free(suffix);
        const path = try std.fmt.allocPrint(self.alloc, "{s}{d}{s}", .{ routes.Routes.internal_groups_prefix, group_id, suffix });
        defer self.alloc.free(path);
        const uri = try self.joinRoute(base_uri, path);
        defer self.alloc.free(uri);

        const response_headers = [_]http_common.RequestHeader{.{
            .name = algebraic_partials_wire.response_encoding_header,
            .value = algebraic_partials_wire.base64_v1,
        }};
        var resp = try self.executeRequest(.{
            .method = .POST,
            .uri = uri,
            .headers = &response_headers,
            .content_type = "application/json",
            .body = body,
            .timeout_ms = timeout_ms,
            .cancellation = cancellation,
        });
        defer resp.deinit(self.alloc);
        switch (resp.status) {
            200 => {},
            401, 403 => return error.Forbidden,
            // Older servers used this diagnostic for both unsupported and invalid partial plans.
            400 => return if (std.mem.eql(u8, resp.body, "invalid algebraic partials request")) error.UnsupportedQueryRequest else error.InvalidQueryRequest,
            // The group handler returns this exact body for a missing table.
            // A peer without the optional route returns its router-level 404.
            404 => return if (std.mem.eql(u8, resp.body, "not found")) error.TableNotFound else error.UnsupportedQueryRequest,
            405, 501 => return error.UnsupportedQueryRequest,
            422 => return if (std.mem.eql(u8, resp.body, "query candidate budget exceeded")) error.QueryCandidateBudgetExceeded else error.InvalidQueryRequest,
            408 => return if (std.mem.eql(u8, resp.body, "request canceled")) error.Canceled else error.Timeout,
            504 => return error.Timeout,
            500 => return if (std.mem.eql(u8, resp.body, "OutOfMemory")) error.OutOfMemory else error.UnexpectedHttpStatus,
            409 => return remoteGroupConflictError(resp.body),
            503 => return remoteStorageReadUnavailableError(resp.body),
            else => return error.UnexpectedHttpStatus,
        }
        return .{ .body = try self.alloc.dupe(u8, resp.body) };
    }

    pub fn fetchGroupJoinFinalize(
        self: *ApiHttpClient,
        base_uri: []const u8,
        group_id: u64,
        table_name: []const u8,
        body: []const u8,
    ) !QueryResponse {
        return self.fetchGroupJoinFinalizeWithTimeout(base_uri, group_id, table_name, body, null);
    }

    pub fn fetchGroupJoinFinalizeWithTimeout(
        self: *ApiHttpClient,
        base_uri: []const u8,
        group_id: u64,
        table_name: []const u8,
        body: []const u8,
        timeout_ms: ?u32,
    ) !QueryResponse {
        const suffix = try std.fmt.allocPrint(self.alloc, "{s}{s}{s}", .{
            routes.Routes.tables_prefix,
            table_name,
            routes.Routes.join_finalize_suffix,
        });
        defer self.alloc.free(suffix);
        const path = try std.fmt.allocPrint(self.alloc, "{s}{d}{s}", .{ routes.Routes.internal_groups_prefix, group_id, suffix });
        defer self.alloc.free(path);
        const uri = try self.joinRoute(base_uri, path);
        defer self.alloc.free(uri);

        var resp = try self.executeRequest(.{
            .method = .POST,
            .uri = uri,
            .content_type = "application/json",
            .body = body,
            .timeout_ms = timeout_ms,
        });
        defer resp.deinit(self.alloc);
        switch (resp.status) {
            200 => {},
            401, 403 => return error.Forbidden,
            404 => return error.UnknownGroup,
            408, 504 => return error.Timeout,
            409 => return remoteGroupConflictError(resp.body),
            503 => return error.DistributedQueryUnavailable,
            else => return error.UnexpectedHttpStatus,
        }
        return .{ .body = try self.alloc.dupe(u8, resp.body) };
    }

    pub fn fetchGroupJoinJobState(
        self: *ApiHttpClient,
        base_uri: []const u8,
        group_id: u64,
        table_name: []const u8,
        body: []const u8,
    ) !QueryResponse {
        const suffix = try std.fmt.allocPrint(self.alloc, "{s}{s}{s}", .{
            routes.Routes.tables_prefix,
            table_name,
            routes.Routes.join_job_state_suffix,
        });
        defer self.alloc.free(suffix);
        const path = try std.fmt.allocPrint(self.alloc, "{s}{d}{s}", .{ routes.Routes.internal_groups_prefix, group_id, suffix });
        defer self.alloc.free(path);
        const uri = try self.joinRoute(base_uri, path);
        defer self.alloc.free(uri);

        var resp = try self.executeRequest(.{
            .method = .POST,
            .uri = uri,
            .content_type = "application/json",
            .body = body,
        });
        defer resp.deinit(self.alloc);
        switch (resp.status) {
            200 => {},
            401, 403 => return error.Forbidden,
            404 => return error.NotFound,
            409 => return remoteGroupConflictError(resp.body),
            503 => return error.DistributedQueryUnavailable,
            else => return error.UnexpectedHttpStatus,
        }
        return .{ .body = try self.alloc.dupe(u8, resp.body) };
    }

    pub fn fetchGroupGraphExpand(
        self: *ApiHttpClient,
        base_uri: []const u8,
        group_id: u64,
        table_name: []const u8,
        body: []const u8,
    ) !QueryResponse {
        return self.fetchGroupGraphExpandWithControl(base_uri, group_id, table_name, body, null, null);
    }

    pub fn fetchGroupGraphExpandWithControl(
        self: *ApiHttpClient,
        base_uri: []const u8,
        group_id: u64,
        table_name: []const u8,
        body: []const u8,
        timeout_ms: ?u32,
        cancellation: ?*const http_common.RequestCancellation,
    ) !QueryResponse {
        const suffix = try std.fmt.allocPrint(self.alloc, "{s}{s}{s}", .{
            routes.Routes.tables_prefix,
            table_name,
            routes.Routes.graph_expand_suffix,
        });
        defer self.alloc.free(suffix);
        const path = try std.fmt.allocPrint(self.alloc, "{s}{d}{s}", .{ routes.Routes.internal_groups_prefix, group_id, suffix });
        defer self.alloc.free(path);
        const uri = try self.joinRoute(base_uri, path);
        defer self.alloc.free(uri);

        var resp = try self.executeRequest(.{
            .method = .POST,
            .uri = uri,
            .content_type = "application/json",
            .body = body,
            .timeout_ms = timeout_ms,
            .cancellation = cancellation,
        });
        defer resp.deinit(self.alloc);
        switch (resp.status) {
            200 => {},
            401, 403 => return error.Forbidden,
            400 => return error.InvalidGraphExpandWireRequest,
            408, 504 => return error.Timeout,
            404 => return error.UnknownGroup,
            409 => return remoteGroupConflictError(resp.body),
            503 => return remoteStorageReadUnavailableError(resp.body),
            else => return error.UnexpectedHttpStatus,
        }
        return .{ .body = try self.alloc.dupe(u8, resp.body) };
    }

    pub fn fetchGroupGraphHydrate(
        self: *ApiHttpClient,
        base_uri: []const u8,
        group_id: u64,
        table_name: []const u8,
        body: []const u8,
    ) !QueryResponse {
        return self.fetchGroupGraphHydrateWithControl(base_uri, group_id, table_name, body, null, null);
    }

    pub fn fetchGroupGraphHydrateWithControl(
        self: *ApiHttpClient,
        base_uri: []const u8,
        group_id: u64,
        table_name: []const u8,
        body: []const u8,
        timeout_ms: ?u32,
        cancellation: ?*const http_common.RequestCancellation,
    ) !QueryResponse {
        const suffix = try std.fmt.allocPrint(self.alloc, "{s}{s}{s}", .{
            routes.Routes.tables_prefix,
            table_name,
            routes.Routes.graph_hydrate_suffix,
        });
        defer self.alloc.free(suffix);
        const path = try std.fmt.allocPrint(self.alloc, "{s}{d}{s}", .{ routes.Routes.internal_groups_prefix, group_id, suffix });
        defer self.alloc.free(path);
        const uri = try self.joinRoute(base_uri, path);
        defer self.alloc.free(uri);

        var resp = try self.executeRequest(.{
            .method = .POST,
            .uri = uri,
            .content_type = "application/json",
            .body = body,
            .timeout_ms = timeout_ms,
            .cancellation = cancellation,
        });
        defer resp.deinit(self.alloc);
        switch (resp.status) {
            200 => {},
            401, 403 => return error.Forbidden,
            400 => return error.InvalidGraphHydrateWireRequest,
            408, 504 => return error.Timeout,
            404 => return error.UnknownGroup,
            409 => return remoteGroupConflictError(resp.body),
            503 => return remoteStorageReadUnavailableError(resp.body),
            else => return error.UnexpectedHttpStatus,
        }
        return .{ .body = try self.alloc.dupe(u8, resp.body) };
    }

    pub fn fetchGroupGraphEdges(
        self: *ApiHttpClient,
        base_uri: []const u8,
        group_id: u64,
        table_name: []const u8,
        body: []const u8,
    ) !QueryResponse {
        return self.fetchGroupGraphEdgesWithControl(base_uri, group_id, table_name, body, null, null);
    }

    pub fn fetchGroupGraphEdgesWithControl(
        self: *ApiHttpClient,
        base_uri: []const u8,
        group_id: u64,
        table_name: []const u8,
        body: []const u8,
        timeout_ms: ?u32,
        cancellation: ?*const http_common.RequestCancellation,
    ) !QueryResponse {
        const suffix = try std.fmt.allocPrint(self.alloc, "{s}{s}{s}", .{
            routes.Routes.tables_prefix,
            table_name,
            routes.Routes.graph_edges_suffix,
        });
        defer self.alloc.free(suffix);
        const path = try std.fmt.allocPrint(self.alloc, "{s}{d}{s}", .{ routes.Routes.internal_groups_prefix, group_id, suffix });
        defer self.alloc.free(path);
        const uri = try self.joinRoute(base_uri, path);
        defer self.alloc.free(uri);

        var resp = try self.executeRequest(.{
            .method = .POST,
            .uri = uri,
            .content_type = "application/json",
            .body = body,
            .timeout_ms = timeout_ms,
            .cancellation = cancellation,
        });
        defer resp.deinit(self.alloc);
        switch (resp.status) {
            200 => {},
            401, 403 => return error.Forbidden,
            400 => return error.InvalidGraphEdgesWireRequest,
            408, 504 => return error.Timeout,
            404 => return error.UnknownGroup,
            409 => return remoteGroupConflictError(resp.body),
            422 => return remoteGraphEdgesError(resp.body),
            503 => return remoteStorageReadUnavailableError(resp.body),
            else => return error.UnexpectedHttpStatus,
        }
        return .{ .body = try self.alloc.dupe(u8, resp.body) };
    }

    pub fn fetchGroupGraphEdgesBatchWithControl(
        self: *ApiHttpClient,
        base_uri: []const u8,
        group_id: u64,
        table_name: []const u8,
        body: []const u8,
        timeout_ms: ?u32,
        cancellation: ?*const http_common.RequestCancellation,
    ) !QueryResponse {
        const suffix = try std.fmt.allocPrint(self.alloc, "{s}{s}{s}", .{
            routes.Routes.tables_prefix,
            table_name,
            routes.Routes.graph_edges_batch_suffix,
        });
        defer self.alloc.free(suffix);
        const path = try std.fmt.allocPrint(self.alloc, "{s}{d}{s}", .{ routes.Routes.internal_groups_prefix, group_id, suffix });
        defer self.alloc.free(path);
        const uri = try self.joinRoute(base_uri, path);
        defer self.alloc.free(uri);

        var resp = try self.executeRequest(.{
            .method = .POST,
            .uri = uri,
            .content_type = "application/json",
            .body = body,
            .timeout_ms = timeout_ms,
            .cancellation = cancellation,
        });
        defer resp.deinit(self.alloc);
        switch (resp.status) {
            200 => {},
            401, 403 => return error.Forbidden,
            400 => return error.InvalidGraphEdgesWireRequest,
            408, 504 => return error.Timeout,
            404 => return error.GraphEdgesBatchUnsupported,
            409 => return remoteGroupConflictError(resp.body),
            422 => return remoteGraphEdgesError(resp.body),
            503 => return remoteStorageReadUnavailableError(resp.body),
            else => return error.UnexpectedHttpStatus,
        }
        const result: QueryResponse = .{ .body = resp.body, .owner_allocator = resp.owner_allocator orelse self.alloc };
        resp.body = &.{};
        return result;
    }

    pub fn fetchGroupGraphMetricMaintenance(
        self: *ApiHttpClient,
        base_uri: []const u8,
        group_id: u64,
        table_name: []const u8,
        body: []const u8,
    ) !QueryResponse {
        return self.fetchGroupGraphMetricMaintenanceWithCancellation(base_uri, group_id, table_name, body, null);
    }

    pub fn fetchGroupSqlMaintenanceRoutedWithCancellation(self: *ApiHttpClient, base_uri: []const u8, fence: route_metadata_api.CatalogRouteFence, group_id: u64, table_name: []const u8, body: []const u8, cancellation: ?*const http_common.RequestCancellation) !QueryResponse {
        const encoded = try record_json.valueAlloc(self.alloc, fence, .{});
        defer self.alloc.free(encoded);
        const request: @import("antfly_local_sources").api_operation.RequestContext = .{ .deadline_ns = fence.admission_deadline_ns, .deadline_io = fence.admission_deadline_io, .cancellation = fence.admission_cancellation };
        const timeout = @min(try request.remainingTimeoutMs() orelse route_metadata_api.catalog_route_default_deadline_ms, route_metadata_api.catalog_route_max_deadline_ms);
        return self.fetchGroupSqlMaintenanceControlled(base_uri, group_id, table_name, body, cancellation, encoded, timeout);
    }

    pub fn fetchGroupSqlMaintenanceWithCancellation(
        self: *ApiHttpClient,
        base_uri: []const u8,
        group_id: u64,
        table_name: []const u8,
        body: []const u8,
        cancellation: ?*const http_common.RequestCancellation,
    ) !QueryResponse {
        return self.fetchGroupSqlMaintenanceControlled(base_uri, group_id, table_name, body, cancellation, null, null);
    }

    fn fetchGroupSqlMaintenanceControlled(self: *ApiHttpClient, base_uri: []const u8, group_id: u64, table_name: []const u8, body: []const u8, cancellation: ?*const http_common.RequestCancellation, encoded_route: ?[]const u8, timeout_ms: ?u32) !QueryResponse {
        const suffix = try std.fmt.allocPrint(self.alloc, "{s}{s}{s}", .{
            routes.Routes.tables_prefix,
            table_name,
            routes.Routes.sql_maintenance_suffix,
        });
        defer self.alloc.free(suffix);
        const path = try std.fmt.allocPrint(self.alloc, "{s}{d}{s}", .{ routes.Routes.internal_groups_prefix, group_id, suffix });
        defer self.alloc.free(path);
        const uri = try self.joinRoute(base_uri, path);
        defer self.alloc.free(uri);

        var timeout_buffer: [16]u8 = undefined;
        const route_headers = if (encoded_route) |encoded| [_]http_common.RequestHeader{
            .{ .name = route_metadata_api.catalog_route_fence_header, .value = encoded },
            .{ .name = route_metadata_api.catalog_route_deadline_ms_header, .value = try std.fmt.bufPrint(&timeout_buffer, "{d}", .{timeout_ms orelse route_metadata_api.catalog_route_default_deadline_ms}) },
        } else undefined;
        var resp = try self.executeRequest(.{
            .headers = if (encoded_route != null) &route_headers else &.{},
            .timeout_ms = timeout_ms,
            .method = .POST,
            .uri = uri,
            .content_type = "application/json",
            .body = body,
            .cancellation = cancellation,
        });
        defer resp.deinit(self.alloc);
        switch (resp.status) {
            200 => {},
            400 => return error.InvalidSqlParameters,
            404 => return error.UnknownGroup,
            405 => return error.UnsupportedOperation,
            409 => return remoteGroupConflictError(resp.body),
            503 => return error.LeaderUnavailable,
            else => return error.UnexpectedHttpStatus,
        }
        return .{ .body = try self.alloc.dupe(u8, resp.body) };
    }

    pub fn fetchGroupGraphMetricMaintenanceWithCancellation(
        self: *ApiHttpClient,
        base_uri: []const u8,
        group_id: u64,
        table_name: []const u8,
        body: []const u8,
        cancellation: ?*const http_common.RequestCancellation,
    ) !QueryResponse {
        const suffix = try std.fmt.allocPrint(self.alloc, "{s}{s}{s}", .{
            routes.Routes.tables_prefix,
            table_name,
            routes.Routes.graph_metric_maintenance_suffix,
        });
        defer self.alloc.free(suffix);
        const path = try std.fmt.allocPrint(self.alloc, "{s}{d}{s}", .{ routes.Routes.internal_groups_prefix, group_id, suffix });
        defer self.alloc.free(path);
        const uri = try self.joinRoute(base_uri, path);
        defer self.alloc.free(uri);

        var resp = try self.executeRequest(.{
            .method = .POST,
            .uri = uri,
            .content_type = "application/json",
            .body = body,
            .cancellation = cancellation,
        });
        defer resp.deinit(self.alloc);
        switch (resp.status) {
            200 => {},
            400 => if (std.mem.eql(u8, resp.body, @errorName(error.InvalidGraphMetricAction)))
                return error.InvalidGraphMetricAction
            else
                return error.InvalidGraphMetricRuntimeConfig,
            404 => return error.UnknownGroup,
            405 => return error.UnsupportedOperation,
            409 => return remoteGroupConflictError(resp.body),
            503 => return error.LeaderUnavailable,
            else => return error.UnexpectedHttpStatus,
        }
        return .{ .body = try self.alloc.dupe(u8, resp.body) };
    }

    pub fn fetchGroupResolverOperation(
        self: *ApiHttpClient,
        base_uri: []const u8,
        group_id: u64,
        table_name: []const u8,
        body: []const u8,
    ) !QueryResponse {
        return self.fetchGroupResolverOperationWithCancellation(base_uri, group_id, table_name, body, null);
    }

    pub fn fetchGroupResolverOperationWithCancellation(
        self: *ApiHttpClient,
        base_uri: []const u8,
        group_id: u64,
        table_name: []const u8,
        body: []const u8,
        cancellation: ?*const http_common.RequestCancellation,
    ) !QueryResponse {
        return self.fetchGroupResolverOperationWithControl(base_uri, group_id, table_name, body, null, cancellation);
    }

    pub fn fetchGroupResolverOperationWithControl(
        self: *ApiHttpClient,
        base_uri: []const u8,
        group_id: u64,
        table_name: []const u8,
        body: []const u8,
        timeout_ms: ?u32,
        cancellation: ?*const http_common.RequestCancellation,
    ) !QueryResponse {
        const suffix = try std.fmt.allocPrint(self.alloc, "{s}{s}{s}", .{
            routes.Routes.tables_prefix,
            table_name,
            routes.Routes.resolver_operation_suffix,
        });
        defer self.alloc.free(suffix);
        const path = try std.fmt.allocPrint(self.alloc, "{s}{d}{s}", .{ routes.Routes.internal_groups_prefix, group_id, suffix });
        defer self.alloc.free(path);
        const uri = try self.joinRoute(base_uri, path);
        defer self.alloc.free(uri);

        var resp = try self.executeRequest(.{
            .method = .POST,
            .uri = uri,
            .content_type = "application/json",
            .body = body,
            .cancellation = cancellation,
            .timeout_ms = timeout_ms,
        });
        defer resp.deinit(self.alloc);
        switch (resp.status) {
            200 => {},
            400 => return error.InvalidResolverCurationRequest,
            403 => return error.Forbidden,
            404 => return error.UnknownGroup,
            405 => return error.UnsupportedOperation,
            409 => return error.ResolverCurationConflict,
            408, 504 => return error.Timeout,
            429 => return error.Busy,
            503 => return error.LeaderUnavailable,
            else => return error.UnexpectedHttpStatus,
        }
        return .{ .body = try self.alloc.dupe(u8, resp.body) };
    }

    pub fn fetchGroupVectorWorker(
        self: *ApiHttpClient,
        base_uri: []const u8,
        group_id: u64,
        table_name: []const u8,
        body: []const u8,
    ) !QueryResponse {
        return self.fetchGroupVectorWorkerWithControl(base_uri, group_id, table_name, body, null, null);
    }

    pub fn fetchGroupVectorWorkerWithControl(
        self: *ApiHttpClient,
        base_uri: []const u8,
        group_id: u64,
        table_name: []const u8,
        body: []const u8,
        timeout_ms: ?u32,
        cancellation: ?*const http_common.RequestCancellation,
    ) !QueryResponse {
        const suffix = try std.fmt.allocPrint(self.alloc, "{s}{s}{s}", .{
            routes.Routes.tables_prefix,
            table_name,
            routes.Routes.vector_worker_suffix,
        });
        defer self.alloc.free(suffix);
        const path = try std.fmt.allocPrint(self.alloc, "{s}{d}{s}", .{ routes.Routes.internal_groups_prefix, group_id, suffix });
        defer self.alloc.free(path);
        const uri = try self.joinRoute(base_uri, path);
        defer self.alloc.free(uri);

        var resp = try self.executeRequest(.{
            .method = .POST,
            .uri = uri,
            .content_type = "application/json",
            .headers = if (self.include_resolved_indexes) &.{.{ .name = routes.resolved_indexes_header, .value = "1" }} else &.{},
            .body = body,
            .timeout_ms = timeout_ms,
            .cancellation = cancellation,
        });
        defer resp.deinit(self.alloc);
        switch (resp.status) {
            200 => {},
            401, 403 => return error.Forbidden,
            408 => return error.Timeout,
            404 => return error.UnknownGroup,
            409 => return remoteGroupConflictError(resp.body),
            422 => return remoteGroupQueryRejection(resp.body),
            503 => return remoteStorageReadUnavailableError(resp.body),
            else => return error.UnexpectedHttpStatus,
        }
        return .{
            .identity_read_generation = try parseIdentityReadGenerationHeader(resp),
            .body = try self.alloc.dupe(u8, resp.body),
        };
    }

    pub fn fetchBatch(
        self: *ApiHttpClient,
        base_uri: []const u8,
        table_name: []const u8,
        body: []const u8,
    ) !BatchResponse {
        var response = try self.fetchBatchResponse(base_uri, table_name, body);
        switch (response.status) {
            201, 202 => return response,
            else => {
                const err = remotePublicBatchError(self.alloc, response.status, response.body);
                response.deinit(self.alloc);
                return err;
            },
        }
    }

    /// Return the public batch wire response without mapping non-success
    /// statuses into an error. Deterministic and integration harnesses use the
    /// status/body pair as first-class failure evidence; ordinary callers
    /// should prefer `fetchBatch` for the stable error contract.
    pub fn fetchBatchResponse(
        self: *ApiHttpClient,
        base_uri: []const u8,
        table_name: []const u8,
        body: []const u8,
    ) !BatchResponse {
        const path = try std.fmt.allocPrint(self.alloc, "{s}{s}{s}", .{
            routes.Routes.tables_prefix,
            table_name,
            routes.Routes.batch_suffix,
        });
        defer self.alloc.free(path);
        const uri = try self.joinRoute(base_uri, path);
        defer self.alloc.free(uri);

        var resp = try self.executeRequest(.{
            .method = .POST,
            .uri = uri,
            .content_type = "application/json",
            .body = body,
        });
        defer resp.deinit(self.alloc);
        return .{
            .status = resp.status,
            .body = try self.alloc.dupe(u8, resp.body),
        };
    }

    pub fn fetchTransactionCommit(
        self: *ApiHttpClient,
        base_uri: []const u8,
        body: []const u8,
    ) !TransactionResponse {
        const uri = try self.joinRoute(base_uri, routes.Routes.transactions_commit);
        defer self.alloc.free(uri);

        var resp = try self.executeRequest(.{
            .method = .POST,
            .uri = uri,
            .content_type = "application/json",
            .body = body,
        });
        defer resp.deinit(self.alloc);
        switch (resp.status) {
            200, 409 => {},
            else => return error.UnexpectedHttpStatus,
        }
        return .{
            .status = resp.status,
            .body = try self.alloc.dupe(u8, resp.body),
        };
    }

    pub fn fetchTransactionBegin(
        self: *ApiHttpClient,
        base_uri: []const u8,
        body: []const u8,
    ) !TransactionBeginResponse {
        const uri = try self.joinRoute(base_uri, routes.Routes.transactions_begin);
        defer self.alloc.free(uri);

        var resp = try self.executeRequest(.{
            .method = .POST,
            .uri = uri,
            .content_type = "application/json",
            .body = body,
        });
        defer resp.deinit(self.alloc);
        if (resp.status != 201) {
            return error.UnexpectedHttpStatus;
        }
        return .{ .body = try self.alloc.dupe(u8, resp.body) };
    }

    pub fn fetchTransactionSessions(self: *ApiHttpClient, base_uri: []const u8) !TransactionResponse {
        const uri = try self.joinRoute(base_uri, routes.Routes.transactions);
        defer self.alloc.free(uri);

        var resp = try self.executeRequest(.{
            .method = .GET,
            .uri = uri,
        });
        defer resp.deinit(self.alloc);
        switch (resp.status) {
            200, 404 => {},
            else => return error.UnexpectedHttpStatus,
        }
        return .{ .status = resp.status, .body = try self.alloc.dupe(u8, resp.body) };
    }

    pub fn fetchTransactionSessionCleanup(self: *ApiHttpClient, base_uri: []const u8, cutoff_ns: ?u64) !TransactionResponse {
        const path = if (cutoff_ns) |cutoff|
            try std.fmt.allocPrint(self.alloc, "{s}?cutoff_ns={d}", .{ routes.Routes.transactions_cleanup, cutoff })
        else
            try self.alloc.dupe(u8, routes.Routes.transactions_cleanup);
        defer self.alloc.free(path);
        const uri = try self.joinRoute(base_uri, path);
        defer self.alloc.free(uri);

        var resp = try self.executeRequest(.{
            .method = .POST,
            .uri = uri,
        });
        defer resp.deinit(self.alloc);
        switch (resp.status) {
            200, 400 => {},
            else => return error.UnexpectedHttpStatus,
        }
        return .{ .status = resp.status, .body = try self.alloc.dupe(u8, resp.body) };
    }

    pub fn fetchTransactionSessionCommit(
        self: *ApiHttpClient,
        base_uri: []const u8,
        txn_id_hex: []const u8,
        body: []const u8,
    ) !TransactionResponse {
        const path = try std.fmt.allocPrint(self.alloc, "{s}{s}{s}", .{
            routes.Routes.transactions_prefix,
            txn_id_hex,
            routes.Routes.transactions_commit_suffix,
        });
        defer self.alloc.free(path);
        const uri = try self.joinRoute(base_uri, path);
        defer self.alloc.free(uri);

        var resp = try self.executeRequest(.{
            .method = .POST,
            .uri = uri,
            .content_type = "application/json",
            .body = body,
        });
        defer resp.deinit(self.alloc);
        switch (resp.status) {
            200, 404, 409 => {},
            else => return error.UnexpectedHttpStatus,
        }
        return .{ .status = resp.status, .body = try self.alloc.dupe(u8, resp.body) };
    }

    pub fn fetchTransactionSessionInfo(
        self: *ApiHttpClient,
        base_uri: []const u8,
        txn_id_hex: []const u8,
    ) !TransactionResponse {
        const path = try std.fmt.allocPrint(self.alloc, "{s}{s}", .{
            routes.Routes.transactions_prefix,
            txn_id_hex,
        });
        defer self.alloc.free(path);
        const uri = try self.joinRoute(base_uri, path);
        defer self.alloc.free(uri);

        var resp = try self.executeRequest(.{
            .method = .GET,
            .uri = uri,
        });
        defer resp.deinit(self.alloc);
        switch (resp.status) {
            200, 400, 404 => {},
            else => return error.UnexpectedHttpStatus,
        }
        return .{ .status = resp.status, .body = try self.alloc.dupe(u8, resp.body) };
    }

    pub fn fetchTransactionSessionStage(
        self: *ApiHttpClient,
        base_uri: []const u8,
        txn_id_hex: []const u8,
        body: []const u8,
    ) !TransactionStageResponse {
        const path = try std.fmt.allocPrint(self.alloc, "{s}{s}{s}", .{
            routes.Routes.transactions_prefix,
            txn_id_hex,
            routes.Routes.transactions_stage_suffix,
        });
        defer self.alloc.free(path);
        const uri = try self.joinRoute(base_uri, path);
        defer self.alloc.free(uri);

        var resp = try self.executeRequest(.{
            .method = .POST,
            .uri = uri,
            .content_type = "application/json",
            .body = body,
        });
        defer resp.deinit(self.alloc);
        switch (resp.status) {
            200, 400, 404 => {},
            else => return error.UnexpectedHttpStatus,
        }
        return .{ .status = resp.status, .body = try self.alloc.dupe(u8, resp.body) };
    }

    pub fn fetchTransactionSessionRead(
        self: *ApiHttpClient,
        base_uri: []const u8,
        txn_id_hex: []const u8,
        body: []const u8,
    ) !TransactionStageResponse {
        return try self.fetchTransactionSessionStageWithSuffix(base_uri, txn_id_hex, routes.Routes.transactions_read_suffix, body);
    }

    pub fn fetchTransactionSessionWrite(
        self: *ApiHttpClient,
        base_uri: []const u8,
        txn_id_hex: []const u8,
        body: []const u8,
    ) !TransactionStageResponse {
        return try self.fetchTransactionSessionStageWithSuffix(base_uri, txn_id_hex, routes.Routes.transactions_write_suffix, body);
    }

    pub fn fetchTransactionSessionDelete(
        self: *ApiHttpClient,
        base_uri: []const u8,
        txn_id_hex: []const u8,
        body: []const u8,
    ) !TransactionStageResponse {
        return try self.fetchTransactionSessionStageWithSuffix(base_uri, txn_id_hex, routes.Routes.transactions_delete_suffix, body);
    }

    pub fn fetchTransactionSessionSavepoint(
        self: *ApiHttpClient,
        base_uri: []const u8,
        txn_id_hex: []const u8,
    ) !TransactionSavepointResponse {
        const path = try std.fmt.allocPrint(self.alloc, "{s}{s}{s}", .{
            routes.Routes.transactions_prefix,
            txn_id_hex,
            routes.Routes.transactions_savepoints_suffix,
        });
        defer self.alloc.free(path);
        const uri = try self.joinRoute(base_uri, path);
        defer self.alloc.free(uri);

        var resp = try self.executeRequest(.{
            .method = .POST,
            .uri = uri,
        });
        defer resp.deinit(self.alloc);
        switch (resp.status) {
            200, 404 => {},
            else => return error.UnexpectedHttpStatus,
        }
        return .{ .status = resp.status, .body = try self.alloc.dupe(u8, resp.body) };
    }

    pub fn fetchTransactionSessionRollback(
        self: *ApiHttpClient,
        base_uri: []const u8,
        txn_id_hex: []const u8,
        savepoint_id: u64,
    ) !TransactionSavepointResponse {
        const path = try std.fmt.allocPrint(self.alloc, "{s}{s}{s}/{d}{s}", .{
            routes.Routes.transactions_prefix,
            txn_id_hex,
            routes.Routes.transactions_savepoints_suffix,
            savepoint_id,
            routes.Routes.transactions_rollback_suffix,
        });
        defer self.alloc.free(path);
        const uri = try self.joinRoute(base_uri, path);
        defer self.alloc.free(uri);

        var resp = try self.executeRequest(.{
            .method = .POST,
            .uri = uri,
        });
        defer resp.deinit(self.alloc);
        switch (resp.status) {
            200, 404 => {},
            else => return error.UnexpectedHttpStatus,
        }
        return .{ .status = resp.status, .body = try self.alloc.dupe(u8, resp.body) };
    }

    pub fn fetchTransactionAbort(
        self: *ApiHttpClient,
        base_uri: []const u8,
        txn_id_hex: []const u8,
    ) !TransactionResponse {
        const path = try std.fmt.allocPrint(self.alloc, "{s}{s}{s}", .{
            routes.Routes.transactions_prefix,
            txn_id_hex,
            routes.Routes.transactions_abort_suffix,
        });
        defer self.alloc.free(path);
        const uri = try self.joinRoute(base_uri, path);
        defer self.alloc.free(uri);

        var resp = try self.executeRequest(.{
            .method = .POST,
            .uri = uri,
        });
        defer resp.deinit(self.alloc);
        switch (resp.status) {
            200, 404 => {},
            else => return error.UnexpectedHttpStatus,
        }
        return .{ .status = resp.status, .body = try self.alloc.dupe(u8, resp.body) };
    }

    fn fetchTransactionSessionStageWithSuffix(
        self: *ApiHttpClient,
        base_uri: []const u8,
        txn_id_hex: []const u8,
        suffix: []const u8,
        body: []const u8,
    ) !TransactionStageResponse {
        const path = try std.fmt.allocPrint(self.alloc, "{s}{s}{s}", .{
            routes.Routes.transactions_prefix,
            txn_id_hex,
            suffix,
        });
        defer self.alloc.free(path);
        const uri = try self.joinRoute(base_uri, path);
        defer self.alloc.free(uri);

        var resp = try self.executeRequest(.{
            .method = .POST,
            .uri = uri,
            .content_type = "application/json",
            .body = body,
        });
        defer resp.deinit(self.alloc);
        switch (resp.status) {
            200, 400, 404 => {},
            else => return error.UnexpectedHttpStatus,
        }
        return .{ .status = resp.status, .body = try self.alloc.dupe(u8, resp.body) };
    }

    pub fn fetchGroupBatch(
        self: *ApiHttpClient,
        base_uri: []const u8,
        group_id: u64,
        table_name: []const u8,
        body: []const u8,
    ) !BatchResponse {
        return self.fetchGroupBatchWithTimeout(base_uri, group_id, table_name, body, null);
    }

    pub fn fetchGroupBatchWithTimeout(
        self: *ApiHttpClient,
        base_uri: []const u8,
        group_id: u64,
        table_name: []const u8,
        body: []const u8,
        timeout_ms: ?u32,
    ) !BatchResponse {
        return self.fetchGroupBatchWithForwarding(base_uri, group_id, table_name, body, timeout_ms, null, null, null);
    }

    pub fn fetchGroupHistoryOwner(
        self: *ApiHttpClient,
        base_uri: []const u8,
        group_id: u64,
        table_name: []const u8,
        input: @import("history_owner_operations.zig").Request,
        fence: route_metadata_api.CatalogRouteFence,
        original_context: @import("antfly_local_sources").api_operation.RequestContext,
    ) !@import("history_owner_operations.zig").Reply {
        const contract = @import("history_owner_operations.zig");
        var scope = try contract.Scope.init(fence, original_context);
        const context = scope.context();
        try context.ensureActive();
        if (self.internal_service == null) return error.Unauthorized;
        try fence.validate();
        if (group_id == 0 or group_id != fence.route.group_id or table_name.len == 0 or table_name.len > 1024) return error.InvalidCatalogRouteFence;
        var namespace: [24]u8 = undefined;
        std.mem.writeInt(u64, namespace[0..8], fence.route.identity_namespace.table_id, .big);
        std.mem.writeInt(u64, namespace[8..16], fence.route.identity_namespace.shard_id, .big);
        std.mem.writeInt(u64, namespace[16..24], fence.route.identity_namespace.range_id, .big);
        try input.validate(namespace);
        const table = try percentEncodePathComponent(self.alloc, table_name);
        defer self.alloc.free(table);
        const path = try std.fmt.allocPrint(self.alloc, "{s}{d}{s}{s}{s}", .{ routes.Routes.internal_groups_prefix, group_id, routes.Routes.tables_prefix, table, routes.Routes.history_owner_suffix });
        defer self.alloc.free(path);
        const uri = try self.joinRoute(base_uri, path);
        defer self.alloc.free(uri);
        const body = try record_json.valueAlloc(self.alloc, input, .{});
        defer self.alloc.free(body);
        if (body.len > contract.max_bytes) return error.InvalidHistoryAdmission;
        const encoded_fence = try record_json.valueAlloc(self.alloc, fence, .{});
        defer self.alloc.free(encoded_fence);
        if (encoded_fence.len > 16384) return error.InvalidCatalogRouteFence;
        const timeout = @min(try context.remainingTimeoutMs() orelse route_metadata_api.catalog_route_default_deadline_ms, 5000);
        var buffer: [10]u8 = undefined;
        const budget = try std.fmt.bufPrint(&buffer, "{d}", .{timeout});
        var cancellation = http_common.RequestCancellation.fromToken(context.cancellation);
        try context.ensureActive();
        var response = self.executeRequest(.{ .method = .POST, .uri = uri, .body = body, .content_type = "application/json", .headers = &.{
            .{ .name = route_metadata_api.catalog_route_fence_header, .value = encoded_fence },
            .{ .name = route_metadata_api.catalog_route_deadline_ms_header, .value = budget },
        }, .timeout_ms = timeout, .cancellation = &cancellation, .max_response_bytes = contract.max_bytes }) catch |err| return switch (err) {
            error.OutOfMemory, error.Canceled, error.Cancelled, error.DeadlineExceeded => err,
            else => error.ReadUnavailable,
        };
        defer response.deinit(self.alloc);
        try context.ensureActive();
        if (response.body.len > contract.max_bytes or response.header(internal_batch_forwarding.outcome_header) != null) return error.InvalidRemoteResponse;
        if (response.status != 200) {
            if (response.status == 401) return error.Unauthorized;
            if (response.status == 403) return error.Forbidden;
            if (response.status == 404) return error.ChangefeedCapabilityUnsupported;
            var parsed = record_json.parseFromSlice(contract.ErrorResponse, self.alloc, response.body, .{ .ignore_unknown_fields = false, .duplicate_field_behavior = .@"error" }) catch return error.InvalidRemoteResponse;
            defer parsed.deinit();
            if (parsed.value.version != 1 or parsed.value.status() != response.status) return error.InvalidRemoteResponse;
            return switch (parsed.value.code) {
                .invalid_request => error.InvalidHistoryAdmission,
                .resynchronization_required => error.HistoryResynchronizationRequired,
                .topology_changed => error.TopologyChanged,
                .unsupported => error.ChangefeedCapabilityUnsupported,
                .unavailable => error.ReadUnavailable,
                .corrupt_publication => error.HistoryCorrupt,
                .internal_error => error.UnexpectedHttpStatus,
            };
        }
        const ack = response.header(route_metadata_api.catalog_route_fence_ack_header) orelse return error.InvalidRemoteResponse;
        if (!std.mem.eql(u8, ack, route_metadata_api.catalog_route_fence_ack_value) or response.header(internal_batch_forwarding.outcome_header) != null) return error.InvalidRemoteResponse;
        const content_type = response.header("Content-Type") orelse response.content_type orelse return error.InvalidRemoteResponse;
        if (!std.ascii.eqlIgnoreCase(content_type, "application/json")) return error.InvalidRemoteResponse;
        const result = try contract.decodeReply(self.alloc, response.body, input, fence);
        try context.ensureActive();
        return result;
    }

    pub fn fetchGroupHistoryDecision(
        self: *ApiHttpClient,
        base_uri: []const u8,
        group_id: u64,
        table_name: []const u8,
        input: @import("history_decision_operations.zig").Request,
        fence: route_metadata_api.CatalogRouteFence,
        original_context: @import("antfly_local_sources").api_operation.RequestContext,
    ) !@import("history_decision_operations.zig").Reply {
        const contract = @import("history_decision_operations.zig");
        var scope = try contract.Scope.init(fence, original_context);
        const context = scope.context();
        try context.ensureActive();
        if (self.internal_service == null) return error.Unauthorized;
        try fence.validate();
        if (group_id == 0 or group_id != fence.route.group_id or table_name.len == 0 or table_name.len > 1024) return error.InvalidCatalogRouteFence;
        var namespace: [24]u8 = undefined;
        std.mem.writeInt(u64, namespace[0..8], fence.route.identity_namespace.table_id, .big);
        std.mem.writeInt(u64, namespace[8..16], fence.route.identity_namespace.shard_id, .big);
        std.mem.writeInt(u64, namespace[16..24], fence.route.identity_namespace.range_id, .big);
        try input.validate(namespace);
        try input.validateFence(fence);
        if (input.owner.group_id != group_id) return error.InvalidHistoryAdmission;
        const table = try percentEncodePathComponent(self.alloc, table_name);
        defer self.alloc.free(table);
        const path = try std.fmt.allocPrint(self.alloc, "{s}{d}{s}{s}{s}", .{ routes.Routes.internal_groups_prefix, group_id, routes.Routes.tables_prefix, table, routes.Routes.history_decision_suffix });
        defer self.alloc.free(path);
        const uri = try self.joinRoute(base_uri, path);
        defer self.alloc.free(uri);
        const body = try record_json.valueAlloc(self.alloc, input, .{});
        defer self.alloc.free(body);
        if (body.len > contract.max_bytes) return error.InvalidHistoryAdmission;
        const encoded_fence = try record_json.valueAlloc(self.alloc, fence, .{});
        defer self.alloc.free(encoded_fence);
        if (encoded_fence.len > 16384) return error.InvalidCatalogRouteFence;
        const timeout = @min(try context.remainingTimeoutMs() orelse route_metadata_api.catalog_route_default_deadline_ms, 5000);
        var buffer: [10]u8 = undefined;
        const budget = try std.fmt.bufPrint(&buffer, "{d}", .{timeout});
        var cancellation = http_common.RequestCancellation.fromToken(context.cancellation);
        try context.ensureActive();
        var response = self.executeRequest(.{ .method = .POST, .uri = uri, .body = body, .content_type = "application/json", .headers = &.{
            .{ .name = route_metadata_api.catalog_route_fence_header, .value = encoded_fence },
            .{ .name = route_metadata_api.catalog_route_deadline_ms_header, .value = budget },
        }, .timeout_ms = timeout, .cancellation = &cancellation, .max_response_bytes = contract.max_reply_bytes }) catch |err| return switch (err) {
            error.OutOfMemory, error.Canceled, error.Cancelled, error.DeadlineExceeded => err,
            else => error.ReadUnavailable,
        };
        defer response.deinit(self.alloc);
        try context.ensureActive();
        if (response.body.len > contract.max_reply_bytes or response.header(internal_batch_forwarding.outcome_header) != null) return error.InvalidRemoteResponse;
        if (response.status != 200) {
            if (response.status == 401) return error.Unauthorized;
            if (response.status == 403) return error.Forbidden;
            if (response.status == 404) return error.ChangefeedCapabilityUnsupported;
            var parsed = record_json.parseFromSlice(contract.ErrorResponse, self.alloc, response.body, .{ .ignore_unknown_fields = false, .duplicate_field_behavior = .@"error" }) catch return error.InvalidRemoteResponse;
            defer parsed.deinit();
            if (parsed.value.version != 1 or parsed.value.status() != response.status) return error.InvalidRemoteResponse;
            return switch (parsed.value.code) {
                .invalid_request => error.InvalidHistoryAdmission,
                .resynchronization_required => error.HistoryResynchronizationRequired,
                .topology_changed => error.TopologyChanged,
                .unsupported => error.ChangefeedCapabilityUnsupported,
                .unavailable => error.ReadUnavailable,
                .corrupt_decision => error.HistoryCorrupt,
                .internal_error => error.UnexpectedHttpStatus,
            };
        }
        const ack = response.header(route_metadata_api.catalog_route_fence_ack_header) orelse return error.InvalidRemoteResponse;
        if (!std.mem.eql(u8, ack, route_metadata_api.catalog_route_fence_ack_value) or response.header(internal_batch_forwarding.outcome_header) != null) return error.InvalidRemoteResponse;
        const content_type = response.header("Content-Type") orelse response.content_type orelse return error.InvalidRemoteResponse;
        if (!std.ascii.eqlIgnoreCase(content_type, "application/json")) return error.InvalidRemoteResponse;
        var result = try contract.decodeReply(self.alloc, response.body, input);
        errdefer result.deinit();
        try context.ensureActive();
        return result;
    }

    pub fn fetchGroupHistoryPublication(
        self: *ApiHttpClient,
        base_uri: []const u8,
        group_id: u64,
        table_name: []const u8,
        input: @import("history_publication_operations.zig").Request,
        fence: route_metadata_api.CatalogRouteFence,
        original_context: @import("antfly_local_sources").api_operation.RequestContext,
    ) !@import("history_publication_operations.zig").Reply {
        const contract = @import("history_publication_operations.zig");
        var scope = try contract.Scope.init(fence, original_context);
        const context = scope.context();
        try context.ensureActive();
        if (self.internal_service == null) return error.Unauthorized;
        try fence.validate();
        if (group_id == 0 or group_id != fence.route.group_id or table_name.len == 0 or table_name.len > 1024) return error.InvalidCatalogRouteFence;
        var namespace: [24]u8 = undefined;
        std.mem.writeInt(u64, namespace[0..8], fence.route.identity_namespace.table_id, .big);
        std.mem.writeInt(u64, namespace[8..16], fence.route.identity_namespace.shard_id, .big);
        std.mem.writeInt(u64, namespace[16..24], fence.route.identity_namespace.range_id, .big);
        try input.validate(namespace);
        if (input.owner.group_id != group_id) return error.InvalidHistoryAdmission;
        const table = try percentEncodePathComponent(self.alloc, table_name);
        defer self.alloc.free(table);
        const path = try std.fmt.allocPrint(self.alloc, "{s}{d}{s}{s}{s}", .{ routes.Routes.internal_groups_prefix, group_id, routes.Routes.tables_prefix, table, routes.Routes.history_publication_suffix });
        defer self.alloc.free(path);
        const uri = try self.joinRoute(base_uri, path);
        defer self.alloc.free(uri);
        const body = try record_json.valueAlloc(self.alloc, input, .{});
        defer self.alloc.free(body);
        if (body.len > contract.max_bytes) return error.InvalidHistoryAdmission;
        const encoded_fence = try record_json.valueAlloc(self.alloc, fence, .{});
        defer self.alloc.free(encoded_fence);
        if (encoded_fence.len > 16384) return error.InvalidCatalogRouteFence;
        const timeout = @min(try context.remainingTimeoutMs() orelse route_metadata_api.catalog_route_default_deadline_ms, 5000);
        var buffer: [10]u8 = undefined;
        const budget = try std.fmt.bufPrint(&buffer, "{d}", .{timeout});
        var cancellation = http_common.RequestCancellation.fromToken(context.cancellation);
        try context.ensureActive();
        var response = self.executeRequest(.{ .method = .POST, .uri = uri, .body = body, .content_type = "application/json", .headers = &.{
            .{ .name = route_metadata_api.catalog_route_fence_header, .value = encoded_fence },
            .{ .name = route_metadata_api.catalog_route_deadline_ms_header, .value = budget },
        }, .timeout_ms = timeout, .cancellation = &cancellation, .max_response_bytes = contract.max_bytes }) catch |err| return switch (err) {
            error.OutOfMemory, error.Canceled, error.Cancelled, error.DeadlineExceeded => err,
            else => error.ReadUnavailable,
        };
        defer response.deinit(self.alloc);
        try context.ensureActive();
        if (response.body.len > contract.max_bytes or response.header(internal_batch_forwarding.outcome_header) != null) return error.InvalidRemoteResponse;
        if (response.status != 200) {
            if (response.status == 401) return error.Unauthorized;
            if (response.status == 403) return error.Forbidden;
            if (response.status == 404) return error.ChangefeedCapabilityUnsupported;
            var parsed = record_json.parseFromSlice(contract.ErrorResponse, self.alloc, response.body, .{ .ignore_unknown_fields = false, .duplicate_field_behavior = .@"error" }) catch return error.InvalidRemoteResponse;
            defer parsed.deinit();
            if (parsed.value.version != 1 or parsed.value.status() != response.status) return error.InvalidRemoteResponse;
            return switch (parsed.value.code) {
                .invalid_request => error.InvalidHistoryAdmission,
                .resynchronization_required => error.HistoryResynchronizationRequired,
                .topology_changed => error.TopologyChanged,
                .unsupported => error.ChangefeedCapabilityUnsupported,
                .unavailable => error.ReadUnavailable,
                .corrupt_publication => error.HistoryCorrupt,
                .internal_error => error.UnexpectedHttpStatus,
            };
        }
        const ack = response.header(route_metadata_api.catalog_route_fence_ack_header) orelse return error.InvalidRemoteResponse;
        if (!std.mem.eql(u8, ack, route_metadata_api.catalog_route_fence_ack_value) or response.header(internal_batch_forwarding.outcome_header) != null) return error.InvalidRemoteResponse;
        const content_type = response.header("Content-Type") orelse response.content_type orelse return error.InvalidRemoteResponse;
        if (!std.ascii.eqlIgnoreCase(content_type, "application/json")) return error.InvalidRemoteResponse;
        const result = try contract.wire.decodeCompletionPublicationObservation(self.alloc, response.body, input.binding());
        try context.ensureActive();
        return result;
    }

    pub fn fetchGroupArtifactHistory(
        self: *ApiHttpClient,
        base_uri: []const u8,
        group_id: u64,
        table_name: []const u8,
        input: @import("artifact_history_operations.zig").wire.HistoryRead,
        fence: route_metadata_api.CatalogRouteFence,
        original_context: @import("antfly_local_sources").api_operation.RequestContext,
    ) !@import("artifact_history_operations.zig").wire.HistoryObservation {
        const contract = @import("artifact_history_operations.zig");
        return self.fetchFencedHistoryJson(contract, contract.wire.HistoryObservation, routes.Routes.history_artifact_suffix, base_uri, group_id, table_name, input, fence, original_context);
    }

    pub fn fetchGroupSplitHistoryCut(
        self: *ApiHttpClient,
        base_uri: []const u8,
        group_id: u64,
        table_name: []const u8,
        input: @import("topology_history_operations.zig").Split.wire.Request,
        fence: route_metadata_api.CatalogRouteFence,
        original_context: @import("antfly_local_sources").api_operation.RequestContext,
    ) !?@import("topology_history_operations.zig").Split.wire {
        const contract = @import("topology_history_operations.zig").Split;
        return self.fetchFencedHistoryJson(contract, ?contract.wire, routes.Routes.history_split_cut_suffix, base_uri, group_id, table_name, input, fence, original_context);
    }

    pub fn fetchGroupMergeHistoryCut(
        self: *ApiHttpClient,
        base_uri: []const u8,
        group_id: u64,
        table_name: []const u8,
        input: @import("topology_history_operations.zig").Merge.wire.Request,
        fence: route_metadata_api.CatalogRouteFence,
        original_context: @import("antfly_local_sources").api_operation.RequestContext,
    ) !?@import("topology_history_operations.zig").Merge.wire {
        const contract = @import("topology_history_operations.zig").Merge;
        return self.fetchFencedHistoryJson(contract, ?contract.wire, routes.Routes.history_merge_cut_suffix, base_uri, group_id, table_name, input, fence, original_context);
    }

    fn fetchFencedHistoryJson(
        self: *ApiHttpClient,
        comptime contract: type,
        comptime Reply: type,
        comptime suffix: []const u8,
        base_uri: []const u8,
        group_id: u64,
        table_name: []const u8,
        input: anytype,
        fence: route_metadata_api.CatalogRouteFence,
        original_context: @import("antfly_local_sources").api_operation.RequestContext,
    ) !Reply {
        const history = @import("history_publication_operations.zig");
        var scope = try history.Scope.init(fence, original_context);
        const context = scope.context();
        try context.ensureActive();
        if (self.internal_service == null) return error.Unauthorized;
        try fence.validate();
        if (group_id == 0 or group_id != fence.route.group_id or table_name.len == 0 or table_name.len > 1024) return error.InvalidCatalogRouteFence;
        try contract.validate(input, fence, table_name);
        const table = try percentEncodePathComponent(self.alloc, table_name);
        defer self.alloc.free(table);
        const path = try std.fmt.allocPrint(self.alloc, "{s}{d}{s}{s}{s}", .{ routes.Routes.internal_groups_prefix, group_id, routes.Routes.tables_prefix, table, suffix });
        defer self.alloc.free(path);
        const uri = try self.joinRoute(base_uri, path);
        defer self.alloc.free(uri);
        const body = try record_json.valueAlloc(self.alloc, input, .{});
        defer self.alloc.free(body);
        if (body.len > contract.max_bytes) return error.InvalidHistoryAdmission;
        const encoded_fence = try record_json.valueAlloc(self.alloc, fence, .{});
        defer self.alloc.free(encoded_fence);
        if (encoded_fence.len > 16384) return error.InvalidCatalogRouteFence;
        const timeout = @min(try context.remainingTimeoutMs() orelse route_metadata_api.catalog_route_default_deadline_ms, 5000);
        var buffer: [10]u8 = undefined;
        const budget = try std.fmt.bufPrint(&buffer, "{d}", .{timeout});
        var cancellation = http_common.RequestCancellation.fromToken(context.cancellation);
        try context.ensureActive();
        var response = self.executeRequest(.{ .method = .POST, .uri = uri, .body = body, .content_type = "application/json", .headers = &.{
            .{ .name = route_metadata_api.catalog_route_fence_header, .value = encoded_fence },
            .{ .name = route_metadata_api.catalog_route_deadline_ms_header, .value = budget },
        }, .timeout_ms = timeout, .cancellation = &cancellation, .max_response_bytes = contract.max_bytes }) catch |err| return switch (err) {
            error.OutOfMemory, error.Canceled, error.Cancelled, error.DeadlineExceeded => err,
            else => error.ReadUnavailable,
        };
        defer response.deinit(self.alloc);
        try context.ensureActive();
        if (response.body.len > contract.max_bytes or response.header(internal_batch_forwarding.outcome_header) != null) return error.InvalidRemoteResponse;
        if (response.status != 200) {
            if (response.status == 401) return error.Unauthorized;
            if (response.status == 403) return error.Forbidden;
            if (response.status == 404) return error.ChangefeedCapabilityUnsupported;
            var parsed = record_json.parseFromSlice(history.ErrorResponse, self.alloc, response.body, .{ .ignore_unknown_fields = false, .duplicate_field_behavior = .@"error" }) catch return error.InvalidRemoteResponse;
            defer parsed.deinit();
            if (parsed.value.version != 1 or parsed.value.status() != response.status) return error.InvalidRemoteResponse;
            return switch (parsed.value.code) {
                .invalid_request => error.InvalidHistoryAdmission,
                .resynchronization_required => error.HistoryResynchronizationRequired,
                .topology_changed => error.TopologyChanged,
                .unsupported => error.ChangefeedCapabilityUnsupported,
                .unavailable => error.ReadUnavailable,
                .corrupt_publication => error.HistoryCorrupt,
                .internal_error => error.UnexpectedHttpStatus,
            };
        }
        var acknowledged = false;
        for (response.headers) |header| {
            if (!std.ascii.eqlIgnoreCase(header.name, route_metadata_api.catalog_route_fence_ack_header)) continue;
            if (acknowledged or !std.mem.eql(u8, header.value, route_metadata_api.catalog_route_fence_ack_value)) return error.InvalidRemoteResponse;
            acknowledged = true;
        }
        if (!acknowledged) return error.InvalidRemoteResponse;
        const content_type = response.header("Content-Type") orelse response.content_type orelse return error.InvalidRemoteResponse;
        if (!std.ascii.eqlIgnoreCase(content_type, "application/json")) return error.InvalidRemoteResponse;
        var decoded = record_json.parseFromSlice(Reply, self.alloc, response.body, .{}) catch |err|
            return if (err == error.OutOfMemory) err else error.InvalidRemoteResponse;
        defer decoded.deinit();
        if (comptime Reply == @import("artifact_history_operations.zig").wire.HistoryObservation) {
            try input.validateObservation(decoded.value, 1);
        } else if (decoded.value) |observed| {
            if (!input.matches(observed)) return error.InvalidRemoteResponse;
        }
        try context.ensureActive();
        return decoded.value;
    }

    pub fn fetchGroupHistoryResolution(
        self: *ApiHttpClient,
        base_uri: []const u8,
        group_id: u64,
        table_name: []const u8,
        input: @import("history_resolution_operations.zig").Request,
        fence: route_metadata_api.CatalogRouteFence,
        context: @import("antfly_local_sources").api_operation.RequestContext,
    ) !@import("history_resolution_operations.zig").wire.Reply {
        const contract = @import("history_resolution_operations.zig");
        try context.ensureActive();
        if (self.internal_service == null) return error.Unauthorized;
        try fence.validate();
        if (group_id == 0 or group_id != fence.route.group_id or table_name.len == 0 or table_name.len > 1024) return error.InvalidCatalogRouteFence;
        var namespace: [24]u8 = undefined;
        std.mem.writeInt(u64, namespace[0..8], fence.route.identity_namespace.table_id, .big);
        std.mem.writeInt(u64, namespace[8..16], fence.route.identity_namespace.shard_id, .big);
        std.mem.writeInt(u64, namespace[16..24], fence.route.identity_namespace.range_id, .big);
        try input.validate(namespace);
        const table = try percentEncodePathComponent(self.alloc, table_name);
        defer self.alloc.free(table);
        const path = try std.fmt.allocPrint(self.alloc, "{s}{d}{s}{s}{s}", .{ routes.Routes.internal_groups_prefix, group_id, routes.Routes.tables_prefix, table, routes.Routes.history_resolution_suffix });
        defer self.alloc.free(path);
        const uri = try self.joinRoute(base_uri, path);
        defer self.alloc.free(uri);
        const body = try record_json.valueAlloc(self.alloc, input, .{});
        defer self.alloc.free(body);
        if (body.len > contract.max_bytes) return error.InvalidHistoryAdmission;
        const encoded_fence = try record_json.valueAlloc(self.alloc, fence, .{});
        defer self.alloc.free(encoded_fence);
        if (encoded_fence.len > 16384) return error.InvalidCatalogRouteFence;
        const timeout = @min(try context.remainingTimeoutMs() orelse route_metadata_api.catalog_route_default_deadline_ms, 5000);
        var buffer: [10]u8 = undefined;
        const budget = try std.fmt.bufPrint(&buffer, "{d}", .{timeout});
        var cancellation = http_common.RequestCancellation.fromToken(context.cancellation);
        try context.ensureActive();
        var response = self.executeRequest(.{ .method = .POST, .uri = uri, .body = body, .content_type = "application/json", .headers = &.{
            .{ .name = route_metadata_api.catalog_route_fence_header, .value = encoded_fence },
            .{ .name = route_metadata_api.catalog_route_deadline_ms_header, .value = budget },
        }, .timeout_ms = timeout, .cancellation = &cancellation, .max_response_bytes = contract.max_bytes }) catch |err| return switch (err) {
            error.OutOfMemory, error.Canceled, error.Cancelled, error.DeadlineExceeded => err,
            else => error.ReadUnavailable,
        };
        defer response.deinit(self.alloc);
        try context.ensureActive();
        if (response.body.len > contract.max_bytes) return error.InvalidRemoteResponse;
        if (response.status != 200) {
            if (response.status == 401) return error.Unauthorized;
            if (response.status == 403) return error.Forbidden;
            var parsed = record_json.parseFromSlice(contract.ErrorResponse, self.alloc, response.body, .{ .ignore_unknown_fields = false, .duplicate_field_behavior = .@"error" }) catch return error.InvalidRemoteResponse;
            defer parsed.deinit();
            if (parsed.value.version != 1 or parsed.value.status() != response.status) return error.InvalidRemoteResponse;
            return switch (parsed.value.code) {
                .invalid_request => error.InvalidHistoryAdmission,
                .resynchronization_required => error.HistoryResynchronizationRequired,
                .topology_changed => error.TopologyChanged,
                .unsupported => error.ChangefeedCapabilityUnsupported,
                .unavailable => error.ReadUnavailable,
                .corrupt_resolution => error.HistoryCorrupt,
                .internal_error => error.UnexpectedHttpStatus,
            };
        }
        const ack = response.header(route_metadata_api.catalog_route_fence_ack_header) orelse return error.InvalidRemoteResponse;
        if (!std.mem.eql(u8, ack, route_metadata_api.catalog_route_fence_ack_value) or response.header(internal_batch_forwarding.outcome_header) != null) return error.InvalidRemoteResponse;
        const content_type = response.header("Content-Type") orelse response.content_type orelse return error.InvalidRemoteResponse;
        if (!std.ascii.eqlIgnoreCase(content_type, "application/json")) return error.InvalidRemoteResponse;
        const result = try contract.wire.decodeReply(self.alloc, response.body, input.binding());
        try context.ensureActive();
        return result;
    }

    pub fn fetchGroupHistoryGrant(
        self: *ApiHttpClient,
        base_uri: []const u8,
        group_id: u64,
        table_name: []const u8,
        input: @import("history_grant_operations.zig").Request,
        fence: route_metadata_api.CatalogRouteFence,
        context: @import("antfly_local_sources").api_operation.RequestContext,
    ) !@import("antfly_local_sources").api_local_table_writes.table_write_source.history_consumer.GrantObservation {
        const contract = @import("history_grant_operations.zig");
        try context.ensureActive();
        if (self.internal_service == null) return error.Unauthorized;
        try fence.validate();
        if (group_id == 0 or group_id != fence.route.group_id or table_name.len == 0 or table_name.len > 1024) return error.InvalidCatalogRouteFence;
        var namespace: [24]u8 = undefined;
        std.mem.writeInt(u64, namespace[0..8], fence.route.identity_namespace.table_id, .big);
        std.mem.writeInt(u64, namespace[8..16], fence.route.identity_namespace.shard_id, .big);
        std.mem.writeInt(u64, namespace[16..24], fence.route.identity_namespace.range_id, .big);
        try input.validate(namespace);
        const table = try percentEncodePathComponent(self.alloc, table_name);
        defer self.alloc.free(table);
        const path = try std.fmt.allocPrint(self.alloc, "{s}{d}{s}{s}{s}", .{ routes.Routes.internal_groups_prefix, group_id, routes.Routes.tables_prefix, table, routes.Routes.history_grant_suffix });
        defer self.alloc.free(path);
        const uri = try self.joinRoute(base_uri, path);
        defer self.alloc.free(uri);
        const body = try record_json.valueAlloc(self.alloc, input, .{});
        defer self.alloc.free(body);
        if (body.len > contract.max_bytes) return error.InvalidHistoryAdmission;
        const encoded_fence = try record_json.valueAlloc(self.alloc, fence, .{});
        defer self.alloc.free(encoded_fence);
        if (encoded_fence.len > 16384) return error.InvalidCatalogRouteFence;
        const timeout = @min(try context.remainingTimeoutMs() orelse route_metadata_api.catalog_route_default_deadline_ms, 5000);
        var buffer: [10]u8 = undefined;
        const budget = try std.fmt.bufPrint(&buffer, "{d}", .{timeout});
        var cancellation = http_common.RequestCancellation.fromToken(context.cancellation);
        try context.ensureActive();
        var response = self.executeRequest(.{ .method = .POST, .uri = uri, .body = body, .content_type = "application/json", .headers = &.{
            .{ .name = route_metadata_api.catalog_route_fence_header, .value = encoded_fence },
            .{ .name = route_metadata_api.catalog_route_deadline_ms_header, .value = budget },
        }, .timeout_ms = timeout, .cancellation = &cancellation, .max_response_bytes = contract.max_bytes }) catch |err| return switch (err) {
            error.OutOfMemory, error.Canceled, error.Cancelled, error.DeadlineExceeded => err,
            else => error.ReadUnavailable,
        };
        defer response.deinit(self.alloc);
        try context.ensureActive();
        if (response.body.len > contract.max_bytes) return error.InvalidRemoteResponse;
        if (response.status != 200) {
            if (response.status == 401) return error.Unauthorized;
            if (response.status == 403) return error.Forbidden;
            var parsed = record_json.parseFromSlice(contract.ErrorResponse, self.alloc, response.body, .{ .ignore_unknown_fields = false, .duplicate_field_behavior = .@"error" }) catch return error.InvalidRemoteResponse;
            defer parsed.deinit();
            if (parsed.value.version != 1 or parsed.value.status() != response.status) return error.InvalidRemoteResponse;
            return switch (parsed.value.code) {
                .invalid_request => error.InvalidHistoryAdmission,
                .resynchronization_required => error.HistoryResynchronizationRequired,
                .consumer_conflict => error.HistoryConsumerConflict,
                .topology_changed => error.TopologyChanged,
                .unsupported => error.ChangefeedCapabilityUnsupported,
                .unavailable => error.ReadUnavailable,
                .corrupt_observation => error.HistoryCorrupt,
                .internal_error => error.UnexpectedHttpStatus,
            };
        }
        const ack = response.header(route_metadata_api.catalog_route_fence_ack_header) orelse return error.InvalidRemoteResponse;
        if (!std.mem.eql(u8, ack, route_metadata_api.catalog_route_fence_ack_value) or response.header(internal_batch_forwarding.outcome_header) != null) return error.InvalidRemoteResponse;
        const content_type = response.header("Content-Type") orelse response.content_type orelse return error.InvalidRemoteResponse;
        if (!std.ascii.eqlIgnoreCase(content_type, "application/json")) return error.InvalidRemoteResponse;
        const result = try contract.wire.decodeReply(self.alloc, response.body, input.binding());
        try context.ensureActive();
        return result.observation;
    }

    pub fn fetchGroupHistoryPage(
        self: *ApiHttpClient,
        base_uri: []const u8,
        group_id: u64,
        table_name: []const u8,
        input: @import("history_page_operations.zig").Request,
        fence: route_metadata_api.CatalogRouteFence,
        context: @import("antfly_local_sources").api_operation.RequestContext,
    ) !@import("history_page_operations.zig").pages.Page {
        return self.fetchGroupHistoryPageFor(base_uri, group_id, table_name, input, fence, context, false);
    }

    pub fn fetchGroupHistoryBootstrapPage(
        self: *ApiHttpClient,
        base_uri: []const u8,
        group_id: u64,
        table_name: []const u8,
        input: @import("history_page_operations.zig").Bootstrap.Request,
        fence: route_metadata_api.CatalogRouteFence,
        context: @import("antfly_local_sources").api_operation.RequestContext,
    ) !@import("history_page_operations.zig").pages.BootstrapPage {
        return self.fetchGroupHistoryPageFor(base_uri, group_id, table_name, input, fence, context, true);
    }

    fn fetchGroupHistoryPageFor(self: *ApiHttpClient, base_uri: []const u8, group_id: u64, table_name: []const u8, input: anytype, fence: route_metadata_api.CatalogRouteFence, context: @import("antfly_local_sources").api_operation.RequestContext, comptime bootstrap: bool) !(if (bootstrap) @import("history_page_operations.zig").pages.BootstrapPage else @import("history_page_operations.zig").pages.Page) {
        const contract = @import("history_page_operations.zig");
        const codec = if (bootstrap) contract.Bootstrap.wire else contract.wire;
        const suffix = if (bootstrap) routes.Routes.history_bootstrap_page_suffix else routes.Routes.history_page_suffix;
        try context.ensureActive();
        if (self.internal_service == null) return error.Unauthorized;
        try fence.validate();
        if (group_id == 0 or group_id != fence.route.group_id or table_name.len == 0 or table_name.len > 1024) return error.InvalidCatalogRouteFence;
        var namespace: [24]u8 = undefined;
        std.mem.writeInt(u64, namespace[0..8], fence.route.identity_namespace.table_id, .big);
        std.mem.writeInt(u64, namespace[8..16], fence.route.identity_namespace.shard_id, .big);
        std.mem.writeInt(u64, namespace[16..24], fence.route.identity_namespace.range_id, .big);
        try input.validate(namespace);
        const table = try percentEncodePathComponent(self.alloc, table_name);
        defer self.alloc.free(table);
        const path = try std.fmt.allocPrint(self.alloc, "{s}{d}{s}{s}{s}", .{ routes.Routes.internal_groups_prefix, group_id, routes.Routes.tables_prefix, table, suffix });
        defer self.alloc.free(path);
        const uri = try self.joinRoute(base_uri, path);
        defer self.alloc.free(uri);
        const body = try record_json.valueAlloc(self.alloc, input, .{});
        defer self.alloc.free(body);
        if (body.len > (if (bootstrap) contract.max_bootstrap_request_bytes else contract.max_request_bytes)) return error.InvalidHistoryPageRequest;
        const encoded_fence = try record_json.valueAlloc(self.alloc, fence, .{});
        defer self.alloc.free(encoded_fence);
        if (encoded_fence.len > 16384) return error.InvalidCatalogRouteFence;
        const timeout = @min(try context.remainingTimeoutMs() orelse route_metadata_api.catalog_route_default_deadline_ms, 5000);
        var buffer: [10]u8 = undefined;
        const budget = try std.fmt.bufPrint(&buffer, "{d}", .{timeout});
        var cancellation = http_common.RequestCancellation.fromToken(context.cancellation);
        try context.ensureActive();
        var response = self.executeRequest(.{ .method = .POST, .uri = uri, .body = body, .content_type = "application/json", .headers = &.{
            .{ .name = route_metadata_api.catalog_route_fence_header, .value = encoded_fence },
            .{ .name = route_metadata_api.catalog_route_deadline_ms_header, .value = budget },
        }, .timeout_ms = timeout, .cancellation = &cancellation, .max_response_bytes = codec.prefixSize(input.request) + @as(usize, input.request.max_bytes) }) catch |err| return switch (err) {
            error.OutOfMemory, error.Canceled, error.Cancelled, error.DeadlineExceeded => err,
            else => error.ReadUnavailable,
        };
        defer response.deinit(self.alloc);
        try context.ensureActive();
        if (response.status != 200) {
            if (response.status == 401) return error.Unauthorized;
            if (response.status == 403) return error.Forbidden;
            if (response.body.len > contract.max_request_bytes) return error.InvalidRemoteResponse;
            var parsed = record_json.parseFromSlice(contract.ErrorResponse, self.alloc, response.body, .{ .ignore_unknown_fields = false, .duplicate_field_behavior = .@"error" }) catch return error.InvalidRemoteResponse;
            defer parsed.deinit();
            if (parsed.value.version != 1 or parsed.value.status() != response.status) return error.InvalidRemoteResponse;
            return switch (parsed.value.code) {
                .invalid_request => error.InvalidHistoryPageRequest,
                .resynchronization_required => error.HistoryResynchronizationRequired,
                .topology_changed => error.TopologyChanged,
                .page_budget_exceeded => error.HistoryTooLarge,
                .unsupported => error.ChangefeedCapabilityUnsupported,
                .unavailable => error.ReadUnavailable,
                .corrupt_page => error.HistoryCorrupt,
                .internal_error => error.UnexpectedHttpStatus,
            };
        }
        const ack = response.header(route_metadata_api.catalog_route_fence_ack_header) orelse return error.InvalidRemoteResponse;
        if (!std.mem.eql(u8, ack, route_metadata_api.catalog_route_fence_ack_value) or response.header(internal_batch_forwarding.outcome_header) != null) return error.InvalidRemoteResponse;
        const content_type = response.header("Content-Type") orelse response.content_type orelse return error.InvalidRemoteResponse;
        if (!std.ascii.eqlIgnoreCase(content_type, "application/octet-stream")) return error.InvalidRemoteResponse;
        var page = try codec.decode(self.alloc, response.body, input.request);
        errdefer page.deinit();
        try context.ensureActive();
        return page;
    }

    /// One authenticated attempt only. Any failure after entering transport is
    /// unconfirmed, including malformed success replies. Recovery retains its
    /// original receipt and is never rewritten into submission.
    const SourcePlanWire = @import("../data/source_plan_http_wire.zig");
    const CheckpointRead = @import("antfly_local_sources").storage_source_checkpoint_read;
    const ScopeRead = @import("antfly_local_sources").storage_source_scope_control;
    const ProducerRead = @import("antfly_local_sources").storage_source_producer_policy;
    const RetirementWire = @import("../data/source_retirement_http_wire.zig");
    pub fn fetchGroupSourceRetirementControl(self: *ApiHttpClient, base_uri: []const u8, group_id: u64, table_name: []const u8, input: RetirementWire.Request, fence: route_metadata_api.CatalogRouteFence, original: @import("antfly_local_sources").api_operation.RequestContext) !RetirementWire.OwnedReply {
        var scope = try @import("history_publication_operations.zig").Scope.init(fence, original);
        const context = scope.context();
        try context.ensureActive();
        if (self.internal_service == null) return error.Unauthorized;
        try input.validate();
        var owner = input.owner();
        owner.topology_epoch = fence.topology_epoch;
        try @import("source_owner_scope.zig").requireFence(owner, fence);
        if (group_id == 0 or group_id != fence.route.group_id or table_name.len == 0 or table_name.len > 1024) return error.InvalidCatalogRouteFence;
        const table = try percentEncodePathComponent(self.alloc, table_name);
        defer self.alloc.free(table);
        const path = try std.fmt.allocPrint(self.alloc, "{s}{d}{s}{s}{s}", .{ routes.Routes.internal_groups_prefix, group_id, routes.Routes.tables_prefix, table, routes.Routes.source_retirement_control_suffix });
        defer self.alloc.free(path);
        const uri = try self.joinRoute(base_uri, path);
        defer self.alloc.free(uri);
        const body = try RetirementWire.encodeRequest(self.alloc, input);
        defer self.alloc.free(body);
        const route_json = try record_json.valueAlloc(self.alloc, fence, .{});
        defer self.alloc.free(route_json);
        if (route_json.len > 16384) return error.InvalidCatalogRouteFence;
        const timeout = @min(try context.remainingTimeoutMs() orelse route_metadata_api.catalog_route_default_deadline_ms, 5000);
        var timeout_buffer: [10]u8 = undefined;
        const timeout_text = try std.fmt.bufPrint(&timeout_buffer, "{d}", .{timeout});
        var cancellation = http_common.RequestCancellation.fromToken(context.cancellation);
        try context.ensureActive();
        // Exactly one HTTP attempt. No post-dispatch failure permits replay.
        var response = self.executeRequest(.{ .method = .POST, .uri = uri, .body = body, .content_type = "application/json", .headers = &.{
            .{ .name = route_metadata_api.catalog_route_fence_header, .value = route_json },
            .{ .name = route_metadata_api.catalog_route_deadline_ms_header, .value = timeout_text },
        }, .timeout_ms = timeout, .cancellation = &cancellation, .max_response_bytes = RetirementWire.max_reply_bytes }) catch return RetirementWire.unknown(self.alloc, input);
        defer response.deinit(self.alloc);
        if (response.status != 200 or response.body.len > RetirementWire.max_reply_bytes) return RetirementWire.unknown(self.alloc, input);
        var acknowledgements: usize = 0;
        for (response.headers) |header| if (std.ascii.eqlIgnoreCase(header.name, route_metadata_api.catalog_route_fence_ack_header)) {
            acknowledgements += 1;
        };
        const ack = response.header(route_metadata_api.catalog_route_fence_ack_header);
        const content_type = response.header("Content-Type") orelse response.content_type;
        if (acknowledgements != 1 or ack == null or !std.mem.eql(u8, ack.?, route_metadata_api.catalog_route_fence_ack_value) or content_type == null or !std.ascii.eqlIgnoreCase(content_type.?, "application/json")) return RetirementWire.unknown(self.alloc, input);
        var result = RetirementWire.decodeReply(self.alloc, input, response.body) catch return RetirementWire.unknown(self.alloc, input);
        if (response.header(internal_batch_forwarding.outcome_header) != null) result.value.outcome = null;
        context.ensureActive() catch {
            result.value.outcome = null;
            return result;
        };
        return result;
    }

    const LegacyInventoryWire = @import("../data/source_legacy_inventory_http_wire.zig");
    pub fn fetchGroupLegacyInventory(self: *ApiHttpClient, base_uri: []const u8, group_id: u64, table_name: []const u8, input: LegacyInventoryWire.Request, fence: route_metadata_api.CatalogRouteFence, original: @import("antfly_local_sources").api_operation.RequestContext) !LegacyInventoryWire.Reply {
        var scope = try @import("history_publication_operations.zig").Scope.init(fence, original);
        const context = scope.context();
        try context.ensureActive();
        if (self.internal_service == null) return error.Unauthorized;
        try fence.validate();
        try input.validate();
        if (group_id == 0 or group_id != fence.route.group_id or table_name.len == 0 or table_name.len > 1024) return error.InvalidCatalogRouteFence;
        const owner = input.query.owner;
        const identity = fence.route.identity_namespace;
        const incarnation = fence.metadata_incarnation orelse return error.InvalidCatalogRouteFence;
        if (owner.group_id != group_id or owner.metadata_group_id != fence.metadata_group_id or owner.topology_epoch != fence.topology_epoch or
            !std.mem.eql(u8, &owner.metadata_incarnation, &incarnation) or
            std.mem.readInt(u64, owner.namespace[0..8], .big) != identity.table_id or
            std.mem.readInt(u64, owner.namespace[8..16], .big) != identity.shard_id or
            std.mem.readInt(u64, owner.namespace[16..24], .big) != identity.range_id) return error.InvalidCatalogRouteFence;
        const table = try percentEncodePathComponent(self.alloc, table_name);
        defer self.alloc.free(table);
        const path = try std.fmt.allocPrint(self.alloc, "{s}{d}{s}{s}{s}", .{ routes.Routes.internal_groups_prefix, group_id, routes.Routes.tables_prefix, table, routes.Routes.legacy_inventory_suffix });
        defer self.alloc.free(path);
        const uri = try self.joinRoute(base_uri, path);
        defer self.alloc.free(uri);
        const body = try LegacyInventoryWire.encodeRequest(self.alloc, input);
        defer self.alloc.free(body);
        const route_json = try record_json.valueAlloc(self.alloc, fence, .{});
        defer self.alloc.free(route_json);
        if (route_json.len > 16384) return error.InvalidCatalogRouteFence;
        const timeout = @min(try context.remainingTimeoutMs() orelse route_metadata_api.catalog_route_default_deadline_ms, 5000);
        var timeout_buffer: [10]u8 = undefined;
        const timeout_text = try std.fmt.bufPrint(&timeout_buffer, "{d}", .{timeout});
        var cancellation = http_common.RequestCancellation.fromToken(context.cancellation);
        try context.ensureActive();
        var response = self.executeRequest(.{ .method = .POST, .uri = uri, .body = body, .content_type = "application/json", .headers = &.{
            .{ .name = route_metadata_api.catalog_route_fence_header, .value = route_json },
            .{ .name = route_metadata_api.catalog_route_deadline_ms_header, .value = timeout_text },
        }, .timeout_ms = timeout, .cancellation = &cancellation, .max_response_bytes = LegacyInventoryWire.max_reply_bytes }) catch |err| return switch (err) {
            error.OutOfMemory, error.Canceled, error.Cancelled, error.DeadlineExceeded => err,
            else => error.ReadUnavailable,
        };
        defer response.deinit(self.alloc);
        try context.ensureActive();
        if (response.body.len > LegacyInventoryWire.max_reply_bytes) return error.InvalidRemoteResponse;
        if (response.status != 200) return switch (response.status) {
            401 => error.Unauthorized,
            403 => error.Forbidden,
            404, 501 => error.ChangefeedCapabilityUnsupported,
            409 => error.HistoryResynchronizationRequired,
            503 => error.ReadUnavailable,
            else => error.InvalidRemoteResponse,
        };
        var acknowledgements: usize = 0;
        for (response.headers) |header| if (std.ascii.eqlIgnoreCase(header.name, route_metadata_api.catalog_route_fence_ack_header)) {
            acknowledgements += 1;
        };
        const ack = response.header(route_metadata_api.catalog_route_fence_ack_header);
        const content_type = response.header("Content-Type") orelse response.content_type;
        if (acknowledgements != 1 or ack == null or !std.mem.eql(u8, ack.?, route_metadata_api.catalog_route_fence_ack_value) or
            content_type == null or !std.ascii.eqlIgnoreCase(content_type.?, "application/json") or response.header(internal_batch_forwarding.outcome_header) != null) return error.InvalidRemoteResponse;
        var result = try LegacyInventoryWire.decodeReply(self.alloc, input, response.body);
        errdefer result.deinit(self.alloc);
        try context.ensureActive();
        return result;
    }

    const ScopeControlWire = @import("../data/source_scope_http_wire.zig");
    const LegacyTerminalWire = @import("../data/source_legacy_terminal_http_wire.zig");
    const ProducerControlWire = @import("../data/source_producer_control_http_wire.zig");
    const SourcePlanOperation = enum { control, observe, chunk, checkpoint, scope, scope_control, producer_closure, producer_control, legacy_terminal };
    fn sourcePlanInput(comptime kind: SourcePlanOperation) type {
        return switch (kind) {
            .control => SourcePlanWire.ControlRequest,
            .scope_control => ScopeControlWire.Request,
            .producer_control => ProducerControlWire.Request,
            .legacy_terminal => LegacyTerminalWire.Request,
            .observe => SourcePlanWire.ObserveRequest,
            .scope => ScopeRead.Query,
            .producer_closure => ProducerRead.Query,
            .checkpoint => CheckpointRead.Request,
            .chunk => SourcePlanWire.ChunkRequest,
        };
    }
    fn sourcePlanResult(comptime kind: SourcePlanOperation) type {
        return switch (kind) {
            .control => SourcePlanWire.ControlReply,
            .scope_control => ScopeControlWire.Reply,
            .producer_control => ProducerControlWire.Reply,
            .legacy_terminal => LegacyTerminalWire.Reply,
            .observe => SourcePlanWire.control.Observation,
            .scope => ScopeRead.Observation,
            .producer_closure => ProducerRead.Observation,
            .checkpoint => CheckpointRead.Reply,
            .chunk => SourcePlanWire.control.Read,
        };
    }
    pub fn fetchGroupSourcePlanControl(self: *ApiHttpClient, base_uri: []const u8, group_id: u64, table: []const u8, input: SourcePlanWire.ControlRequest, fence: route_metadata_api.CatalogRouteFence, context: @import("antfly_local_sources").api_operation.RequestContext) !SourcePlanWire.ControlReply {
        return self.fetchGroupSourcePlan(base_uri, group_id, table, .control, input, fence, context);
    }
    pub fn fetchGroupSourceScopeControl(self: *ApiHttpClient, base_uri: []const u8, group_id: u64, table: []const u8, input: ScopeControlWire.Request, fence: route_metadata_api.CatalogRouteFence, context: @import("antfly_local_sources").api_operation.RequestContext) !ScopeControlWire.Reply {
        return self.fetchGroupSourcePlan(base_uri, group_id, table, .scope_control, input, fence, context);
    }
    pub fn fetchGroupLegacyTerminal(self: *ApiHttpClient, base_uri: []const u8, group_id: u64, table: []const u8, input: LegacyTerminalWire.Request, fence: route_metadata_api.CatalogRouteFence, context: @import("antfly_local_sources").api_operation.RequestContext) !LegacyTerminalWire.Reply {
        return self.fetchGroupSourcePlan(base_uri, group_id, table, .legacy_terminal, input, fence, context);
    }
    pub fn fetchGroupSourceProducerClose(self: *ApiHttpClient, base_uri: []const u8, group_id: u64, table: []const u8, input: ProducerControlWire.Request, fence: route_metadata_api.CatalogRouteFence, context: @import("antfly_local_sources").api_operation.RequestContext) !ProducerControlWire.Reply {
        return self.fetchGroupSourcePlan(base_uri, group_id, table, .producer_control, input, fence, context);
    }
    pub fn fetchGroupSourceProducerClosureObservation(self: *ApiHttpClient, base_uri: []const u8, group_id: u64, table: []const u8, input: ProducerRead.Query, fence: route_metadata_api.CatalogRouteFence, context: @import("antfly_local_sources").api_operation.RequestContext) !ProducerRead.Observation {
        return self.fetchGroupSourcePlan(base_uri, group_id, table, .producer_closure, input, fence, context);
    }
    pub fn fetchGroupSourceScopeObservation(self: *ApiHttpClient, base_uri: []const u8, group_id: u64, table: []const u8, input: ScopeRead.Query, fence: route_metadata_api.CatalogRouteFence, context: @import("antfly_local_sources").api_operation.RequestContext) !ScopeRead.Observation {
        return self.fetchGroupSourcePlan(base_uri, group_id, table, .scope, input, fence, context);
    }
    pub fn fetchGroupSourceCheckpointObservation(self: *ApiHttpClient, base_uri: []const u8, group_id: u64, table: []const u8, input: CheckpointRead.Request, fence: route_metadata_api.CatalogRouteFence, context: @import("antfly_local_sources").api_operation.RequestContext) !CheckpointRead.Reply {
        return self.fetchGroupSourcePlan(base_uri, group_id, table, .checkpoint, input, fence, context);
    }
    pub fn fetchGroupSourcePlanObservation(self: *ApiHttpClient, base_uri: []const u8, group_id: u64, table: []const u8, input: SourcePlanWire.ObserveRequest, fence: route_metadata_api.CatalogRouteFence, context: @import("antfly_local_sources").api_operation.RequestContext) !SourcePlanWire.control.Observation {
        return self.fetchGroupSourcePlan(base_uri, group_id, table, .observe, input, fence, context);
    }
    /// The caller owns the decoded binary in the returned Read.
    pub fn fetchGroupSourcePlanChunk(self: *ApiHttpClient, base_uri: []const u8, group_id: u64, table: []const u8, input: SourcePlanWire.ChunkRequest, fence: route_metadata_api.CatalogRouteFence, context: @import("antfly_local_sources").api_operation.RequestContext) !SourcePlanWire.control.Read {
        return self.fetchGroupSourcePlan(base_uri, group_id, table, .chunk, input, fence, context);
    }
    fn fetchGroupSourcePlan(self: *ApiHttpClient, base_uri: []const u8, group_id: u64, table_name: []const u8, comptime kind: SourcePlanOperation, input: sourcePlanInput(kind), fence: route_metadata_api.CatalogRouteFence, original: @import("antfly_local_sources").api_operation.RequestContext) !sourcePlanResult(kind) {
        const is_control = kind == .control or kind == .scope_control or kind == .producer_control or kind == .legacy_terminal;
        // This scope intersects both original cancellation/deadline authorities.
        var scope = try @import("history_publication_operations.zig").Scope.init(fence, original);
        const context = scope.context();
        try context.ensureActive();
        if (self.internal_service == null) return error.Unauthorized;
        try fence.validate();
        if (group_id == 0 or group_id != fence.route.group_id or table_name.len == 0 or table_name.len > 1024) return error.InvalidCatalogRouteFence;
        if (comptime kind == .control) try input.validate(self.alloc) else try input.validate();
        var owner = if (kind == .scope or kind == .producer_closure or kind == .producer_control or kind == .legacy_terminal) input.owner else if (kind == .scope_control) input.owner() else if (kind == .control) try input.routedOwner(fence.topology_epoch) else input.source_owner;
        if (comptime kind == .checkpoint) {
            owner.topology_epoch = fence.topology_epoch;
        }
        const identity = fence.route.identity_namespace;
        const incarnation = fence.metadata_incarnation orelse return error.InvalidCatalogRouteFence;
        if (owner.group_id != group_id or owner.metadata_group_id != fence.metadata_group_id or owner.topology_epoch != fence.topology_epoch or
            !std.mem.eql(u8, &owner.metadata_incarnation, &incarnation) or
            std.mem.readInt(u64, owner.namespace[0..8], .big) != identity.table_id or
            std.mem.readInt(u64, owner.namespace[8..16], .big) != identity.shard_id or
            std.mem.readInt(u64, owner.namespace[16..24], .big) != identity.range_id) return error.InvalidCatalogRouteFence;
        const digest = if (is_control) try input.digest(self.alloc) else {};
        const unknown = if (kind == .control) SourcePlanWire.ControlReply{ .request_digest = digest, .receipt = input.receipt } else if (kind == .scope_control) try ScopeControlWire.unknown(self.alloc, input) else if (kind == .producer_control) try ProducerControlWire.unknown(self.alloc, input) else if (kind == .legacy_terminal) try LegacyTerminalWire.unknown(self.alloc, input) else {};
        const table = try percentEncodePathComponent(self.alloc, table_name);
        defer self.alloc.free(table);
        const suffix = switch (kind) {
            .control => routes.Routes.source_plan_control_suffix,
            .scope_control => routes.Routes.source_scope_control_suffix,
            .producer_control => routes.Routes.source_producer_close_suffix,
            .legacy_terminal => routes.Routes.legacy_terminal_suffix,
            .observe => routes.Routes.source_plan_observe_suffix,
            .scope => routes.Routes.source_scope_observe_suffix,
            .producer_closure => routes.Routes.source_producer_closure_observe_suffix,
            .checkpoint => routes.Routes.source_checkpoint_observe_suffix,
            .chunk => routes.Routes.source_plan_chunk_suffix,
        };
        const path = try std.fmt.allocPrint(self.alloc, "{s}{d}{s}{s}{s}", .{ routes.Routes.internal_groups_prefix, group_id, routes.Routes.tables_prefix, table, suffix });
        defer self.alloc.free(path);
        const uri = try self.joinRoute(base_uri, path);
        defer self.alloc.free(uri);
        const body = try record_json.valueAlloc(self.alloc, input, .{});
        defer self.alloc.free(body);
        if (kind == .legacy_terminal and body.len > LegacyTerminalWire.max_request_bytes) return error.InvalidSourceAdmission;
        if (kind == .producer_control and body.len > ProducerControlWire.max_request_bytes) return error.InvalidSourceAdmission;
        if (kind == .scope_control and body.len > ScopeControlWire.max_request_bytes) return error.InvalidSourceAdmission;
        if (kind == .producer_closure and body.len > ProducerRead.max_query_bytes) return error.InvalidSourceAdmission;
        if (kind == .scope and body.len > ScopeRead.max_bytes) return error.InvalidSourceAdmission;
        if (kind == .checkpoint and body.len > CheckpointRead.max_request_bytes) return error.InvalidSourceAdmission;
        if (body.len > SourcePlanWire.max_bytes) return error.InvalidSourcePlanWire;
        const route_json = try record_json.valueAlloc(self.alloc, fence, .{});
        defer self.alloc.free(route_json);
        if (route_json.len > 16384) return error.InvalidCatalogRouteFence;
        const timeout = @min(try context.remainingTimeoutMs() orelse route_metadata_api.catalog_route_default_deadline_ms, 5000);
        var timeout_buffer: [10]u8 = undefined;
        const timeout_text = try std.fmt.bufPrint(&timeout_buffer, "{d}", .{timeout});
        var cancellation = http_common.RequestCancellation.fromToken(context.cancellation);
        const max_reply = if (kind == .legacy_terminal) LegacyTerminalWire.max_reply_bytes else if (kind == .producer_control) ProducerControlWire.max_reply_bytes else if (kind == .scope_control) ScopeControlWire.max_reply_bytes else if (kind == .chunk) SourcePlanWire.max_bytes else if (kind == .producer_closure) ProducerRead.max_observation_bytes else if (kind == .scope) ScopeRead.max_bytes else if (kind == .checkpoint) CheckpointRead.max_reply_bytes else SourcePlanWire.max_control_reply_bytes;
        try context.ensureActive();
        // A mutation has one transport attempt. Any post-dispatch ambiguity
        // preserves only original recovery authority; callers must not replay.
        var response = self.executeRequest(.{ .method = .POST, .uri = uri, .body = body, .content_type = "application/json", .headers = &.{
            .{ .name = route_metadata_api.catalog_route_fence_header, .value = route_json },
            .{ .name = route_metadata_api.catalog_route_deadline_ms_header, .value = timeout_text },
        }, .timeout_ms = timeout, .cancellation = &cancellation, .max_response_bytes = max_reply }) catch |err| {
            if (comptime is_control) return unknown;
            return switch (err) {
                error.OutOfMemory, error.Canceled, error.Cancelled, error.DeadlineExceeded => err,
                else => error.ReadUnavailable,
            };
        };
        defer response.deinit(self.alloc);
        if (comptime is_control) {
            if (response.status != 200 or response.body.len > max_reply) return unknown;
        } else {
            try context.ensureActive();
            if (response.body.len > max_reply) return error.InvalidRemoteResponse;
            if (response.status != 200) return switch (response.status) {
                401 => error.Unauthorized,
                403 => error.Forbidden,
                404, 501 => error.ChangefeedCapabilityUnsupported,
                409 => error.HistoryResynchronizationRequired,
                503 => error.ReadUnavailable,
                else => error.InvalidRemoteResponse,
            };
        }
        const ack = response.header(route_metadata_api.catalog_route_fence_ack_header);
        const content_type = response.header("Content-Type") orelse response.content_type;
        if (ack == null or !std.mem.eql(u8, ack.?, route_metadata_api.catalog_route_fence_ack_value) or
            content_type == null or !std.ascii.eqlIgnoreCase(content_type.?, "application/json"))
        {
            if (comptime is_control) return unknown;
            return error.InvalidRemoteResponse;
        }
        if (comptime kind == .producer_closure) {
            var route_acknowledgements: usize = 0;
            for (response.headers) |header| if (std.ascii.eqlIgnoreCase(header.name, route_metadata_api.catalog_route_fence_ack_header)) {
                route_acknowledgements += 1;
            };
            if (route_acknowledgements != 1) return error.InvalidRemoteResponse;
        }
        if (comptime is_control) {
            if (comptime kind == .scope_control or kind == .producer_control or kind == .legacy_terminal) {
                var acknowledgements: usize = 0;
                for (response.headers) |header| if (std.ascii.eqlIgnoreCase(header.name, route_metadata_api.catalog_route_fence_ack_header)) {
                    acknowledgements += 1;
                };
                if (acknowledgements != 1) return unknown;
            }
            var result = (if (comptime kind == .scope_control) ScopeControlWire.decodeReply(self.alloc, input, response.body) else if (comptime kind == .producer_control) ProducerControlWire.decodeReply(self.alloc, input, response.body) else if (comptime kind == .legacy_terminal) LegacyTerminalWire.decodeReply(self.alloc, input, response.body) else SourcePlanWire.decodeControlReply(self.alloc, input, response.body)) catch return unknown;
            if (response.header(internal_batch_forwarding.outcome_header) != null) result.outcome = null;
            context.ensureActive() catch {
                result.outcome = null;
                return result;
            };
            return result;
        } else {
            if (response.header(internal_batch_forwarding.outcome_header) != null) return error.InvalidRemoteResponse;
            const result = switch (kind) {
                .observe => try SourcePlanWire.native.decodeObservation(self.alloc, input.query, response.body),
                .scope => try ScopeRead.decodeObservation(self.alloc, response.body, input),
                .producer_closure => try ProducerRead.decodeObservation(self.alloc, response.body, input),
                .checkpoint => try CheckpointRead.decodeReply(self.alloc, input, response.body),
                .chunk => try SourcePlanWire.native.decodeChunkReply(self.alloc, input.request, response.body),
                .control, .scope_control, .producer_control, .legacy_terminal => unreachable,
            };
            errdefer if (kind == .chunk) self.alloc.free(result.bytes);
            try context.ensureActive();
            return result;
        }
    }

    pub fn fetchGroupHistoryControl(
        self: *ApiHttpClient,
        base_uri: []const u8,
        group_id: u64,
        table_name: []const u8,
        input: @import("../data/history_control_wire.zig").Request,
        fence: route_metadata_api.CatalogRouteFence,
        context: @import("antfly_local_sources").api_operation.RequestContext,
    ) !@import("../data/history_control_wire.zig").Response {
        const wire = @import("../data/history_control_wire.zig");
        try context.ensureActive();
        if (self.internal_service == null) return error.Unauthorized;
        try fence.validate();
        if (group_id == 0 or group_id != fence.route.group_id or table_name.len == 0 or table_name.len > 1024) return error.InvalidCatalogRouteFence;
        var namespace: [24]u8 = undefined;
        std.mem.writeInt(u64, namespace[0..8], fence.route.identity_namespace.table_id, .big);
        std.mem.writeInt(u64, namespace[8..16], fence.route.identity_namespace.shard_id, .big);
        std.mem.writeInt(u64, namespace[16..24], fence.route.identity_namespace.range_id, .big);
        try input.validate(namespace);
        const encoded_table = try percentEncodePathComponent(self.alloc, table_name);
        defer self.alloc.free(encoded_table);
        const path = try std.fmt.allocPrint(self.alloc, "{s}{d}{s}{s}{s}", .{ routes.Routes.internal_groups_prefix, group_id, routes.Routes.tables_prefix, encoded_table, routes.Routes.history_control_suffix });
        defer self.alloc.free(path);
        const uri = try self.joinRoute(base_uri, path);
        defer self.alloc.free(uri);
        const body = try record_json.valueAlloc(self.alloc, input, .{});
        defer self.alloc.free(body);
        if (body.len > wire.max_bytes) return error.InvalidHistoryControlWire;
        const route_json = try record_json.valueAlloc(self.alloc, fence, .{});
        defer self.alloc.free(route_json);
        if (route_json.len > 16384) return error.InvalidCatalogRouteFence;
        try context.ensureActive();
        const timeout_ms = @min(try context.remainingTimeoutMs() orelse route_metadata_api.catalog_route_default_deadline_ms, 5000);
        var timeout_buffer: [10]u8 = undefined;
        const timeout_text = try std.fmt.bufPrint(&timeout_buffer, "{d}", .{timeout_ms});
        var cancellation: http_common.RequestCancellation = .{ .borrowed_token = context.cancellation };
        const unknown: wire.Response = .{ .version = 1, .receipt = input.receipt };
        var response = self.executeRequest(.{
            .method = .POST,
            .uri = uri,
            .content_type = "application/json",
            .body = body,
            .headers = &.{
                .{ .name = route_metadata_api.catalog_route_fence_header, .value = route_json },
                .{ .name = route_metadata_api.catalog_route_deadline_ms_header, .value = timeout_text },
            },
            .timeout_ms = timeout_ms,
            .cancellation = &cancellation,
            .max_response_bytes = wire.max_bytes,
        }) catch return unknown;
        defer response.deinit(self.alloc);
        if (response.status != 200) return unknown;
        const route_ack = response.header(route_metadata_api.catalog_route_fence_ack_header) orelse return unknown;
        if (!std.mem.eql(u8, route_ack, route_metadata_api.catalog_route_fence_ack_value)) return unknown;
        var result = wire.decodeResponse(self.alloc, response.body, input) catch return unknown;
        if (response.header(internal_batch_forwarding.outcome_header) != null) {
            // Every marker, including an invalid empty value, prevents
            // confirmation; status/body cannot override transport ambiguity.
            result.outcome = null;
        }
        context.ensureActive() catch {
            result.outcome = null;
            return result;
        };
        return result;
    }

    pub fn fetchGroupBatchWithForwarding(
        self: *ApiHttpClient,
        base_uri: []const u8,
        group_id: u64,
        table_name: []const u8,
        body: []const u8,
        timeout_ms: ?u32,
        forwarding: ?internal_batch_forwarding.Context,
        cancellation: ?*const http_common.RequestCancellation,
        encoded_route_fence: ?[]const u8,
    ) !BatchResponse {
        return self.fetchGroupBatchForwarded(base_uri, group_id, table_name, body, timeout_ms, forwarding, cancellation, encoded_route_fence, null);
    }

    pub fn fetchGroupWindowedBatchKey(
        self: *ApiHttpClient,
        base_uri: []const u8,
        group: u64,
        table_name: []const u8,
        timeout_ms: u32,
        cancellation: *const http_common.RequestCancellation,
    ) !@import("antfly_local_sources").api_operation.ShardWriteIdentity {
        const Identity = @import("antfly_local_sources").api_operation.ShardWriteIdentity;
        if (self.internal_service == null) return error.Unauthorized;
        if (timeout_ms == 0) return error.DeadlineExceeded;
        const table = try percentEncodePathComponent(self.alloc, table_name);
        defer self.alloc.free(table);
        const path = try std.fmt.allocPrint(self.alloc, "{s}{d}{s}{s}{s}", .{
            routes.Routes.internal_groups_prefix, group, routes.Routes.tables_prefix, table, routes.Routes.windowed_batch_key_suffix,
        });
        defer self.alloc.free(path);
        const uri = try self.joinRoute(base_uri, path);
        defer self.alloc.free(uri);
        var remaining_buf: [10]u8 = undefined;
        const remaining = try std.fmt.bufPrint(&remaining_buf, "{d}", .{timeout_ms});
        var response = self.executeRequest(.{
            .method = .POST,
            .uri = uri,
            .headers = &.{.{ .name = internal_batch_forwarding.remaining_ms_header, .value = remaining }},
            .timeout_ms = timeout_ms,
            .cancellation = cancellation,
            .max_response_bytes = 1024,
        }) catch |err| return switch (err) {
            error.OutOfMemory, error.Canceled, error.Cancelled, error.DeadlineExceeded => err,
            else => error.ReadUnavailable,
        };
        defer response.deinit(self.alloc);
        switch (response.status) {
            200 => {},
            401 => return error.Unauthorized,
            403 => return error.Forbidden,
            // Issuance only samples a quorum prefix and creates a nonce.
            // An unavailable voter may be skipped without replaying a write.
            404, 408, 429, 500, 502, 503, 504 => return error.ReadUnavailable,
            409 => return error.TopologyChanged,
            else => return error.InvalidRemoteResponse,
        }
        const parsed = try record_json.parseFromSlice(Identity, self.alloc, response.body, .{ .duplicate_field_behavior = .@"error" });
        defer parsed.deinit();
        const identity = parsed.value;
        if (identity.group != group or identity.id == 0 or identity.windowed_incarnation == null)
            return error.InvalidRemoteResponse;
        return identity;
    }

    pub fn fetchGroupBatchForwarded(
        self: *ApiHttpClient,
        base_uri: []const u8,
        group_id: u64,
        table_name: []const u8,
        body: []const u8,
        timeout_ms: ?u32,
        forwarding: ?internal_batch_forwarding.Context,
        cancellation: ?*const http_common.RequestCancellation,
        encoded_route_fence: ?[]const u8,
        request_id: ?u128,
    ) !BatchResponse {
        return self.fetchGroupBatchWithIdentity(base_uri, group_id, table_name, body, timeout_ms, forwarding, cancellation, encoded_route_fence, if (request_id) |id| .{ .id = id } else null);
    }

    pub fn fetchGroupBatchWithIdentity(
        self: *ApiHttpClient,
        base_uri: []const u8,
        group_id: u64,
        table_name: []const u8,
        body: []const u8,
        timeout_ms: ?u32,
        forwarding: ?internal_batch_forwarding.Context,
        cancellation: ?*const http_common.RequestCancellation,
        encoded_route_fence: ?[]const u8,
        identity: ?internal_batch_forwarding.RequestIdentity,
    ) !BatchResponse {
        if (identity != null and (identity.?.id == 0 or forwarding == null or encoded_route_fence == null))
            return error.InvalidBatchRequest;
        // Route discovery and encoding can consume part of the original
        // hop budget. Neither receiver deadline may restore that time.
        const remaining_ms = if (forwarding) |hop|
            @min(hop.remaining_ms, timeout_ms orelse hop.remaining_ms)
        else
            timeout_ms orelse route_metadata_api.catalog_route_default_deadline_ms;
        if (forwarding != null and remaining_ms == 0) return error.DeadlineExceeded;
        const windowed = if (identity) |key| key.windowed_scope else null;
        if (windowed) |scope| if (scope.group != group_id) return error.WrongRequestScope;
        const suffix_route = if (windowed != null)
            routes.Routes.windowed_batch_suffix
        else if (identity != null)
            routes.Routes.identified_batch_suffix
        else if (forwarding != null)
            routes.Routes.routed_batch_suffix
        else
            routes.Routes.batch_suffix;
        // Identified transports receive literal table names. Some unkeyed
        // callers already supply a path component and must not be escaped twice.
        const encoded_table = if (identity != null) try percentEncodePathComponent(self.alloc, table_name) else null;
        defer if (encoded_table) |encoded| self.alloc.free(encoded);
        const path = try std.fmt.allocPrint(self.alloc, "{s}{d}{s}{s}{s}", .{
            routes.Routes.internal_groups_prefix, group_id, routes.Routes.tables_prefix, encoded_table orelse table_name, suffix_route,
        });
        defer self.alloc.free(path);
        const uri = try self.joinRoute(base_uri, path);
        defer self.alloc.free(uri);

        var remaining_buf: [10]u8 = undefined;
        var forwards_buf: [3]u8 = undefined;
        var route_deadline_buf: [10]u8 = undefined;
        var id_buf: [32]u8 = undefined;
        var scope_buf: [internal_batch_forwarding.WindowedScope.encoded_size]u8 = undefined;
        var previous_buf: [20]u8 = undefined;
        var request_headers: [8]http_common.RequestHeader = undefined;
        var header_count: usize = 0;
        if (forwarding) |context| {
            request_headers[header_count] = .{
                .name = internal_batch_forwarding.remaining_ms_header,
                .value = try std.fmt.bufPrint(&remaining_buf, "{d}", .{remaining_ms}),
            };
            header_count += 1;
            request_headers[header_count] = .{
                .name = internal_batch_forwarding.forwards_remaining_header,
                .value = try std.fmt.bufPrint(&forwards_buf, "{d}", .{context.forwards_remaining}),
            };
            header_count += 1;
            request_headers[header_count] = .{
                .name = internal_batch_forwarding.campaign_allowed_header,
                .value = if (context.campaign_allowed) "true" else "false",
            };
            header_count += 1;
            if (context.previous_node_id) |node| {
                request_headers[header_count] = .{
                    .name = internal_batch_forwarding.previous_node_header,
                    .value = try std.fmt.bufPrint(&previous_buf, "{d}", .{node}),
                };
                header_count += 1;
            }
        }
        if (encoded_route_fence) |encoded| {
            request_headers[header_count] = .{
                .name = route_metadata_api.catalog_route_fence_header,
                .value = encoded,
            };
            header_count += 1;
            const route_budget_ms = @min(
                remaining_ms,
                route_metadata_api.catalog_route_max_deadline_ms,
            );
            request_headers[header_count] = .{
                .name = route_metadata_api.catalog_route_deadline_ms_header,
                .value = try std.fmt.bufPrint(&route_deadline_buf, "{d}", .{@max(@as(u32, 1), route_budget_ms)}),
            };
            header_count += 1;
        }
        if (identity) |key| {
            request_headers[header_count] = .{
                .name = internal_batch_forwarding.request_id_header,
                .value = try std.fmt.bufPrint(&id_buf, "{x:0>32}", .{key.id}),
            };
            header_count += 1;
        }
        if (identity) |key| {
            if (key.submission) |submission| {
                if (key.id != submission.id or windowed != null or submission.result != null) return error.InvalidRequestIdentity;
            }
            if (windowed == null) {
                const intent = if (key.submission) |submission| submission.intent else internal_batch_forwarding.mutation.Intent.rows;
                request_headers[header_count] = .{ .name = internal_batch_forwarding.intent_header, .value = @tagName(intent) };
                header_count += 1;
            }
        }
        if (windowed) |scope| {
            scope_buf = scope.encode();
            request_headers[header_count] = .{
                .name = internal_batch_forwarding.request_scope_header,
                .value = &scope_buf,
            };
            header_count += 1;
        }
        const headers = request_headers[0..header_count];

        var delivery_tracker: http_common.RequestDeliveryTracker = .{};
        var resp = self.executeRequest(.{
            .method = .POST,
            .uri = uri,
            .headers = headers,
            .content_type = "application/json",
            .timeout_ms = timeout_ms,
            .body = body,
            .cancellation = cancellation,
            .delivery_tracker = if (forwarding != null) &delivery_tracker else null,
        }) catch |err| {
            const delivery = delivery_tracker.load();
            if (forwarding != null and !write_outcome.transportFailure(delivery, err).mayResubmit()) {
                // An executor that cannot identify its send boundary remains
                // unknown, except for a refused connection that never existed.
                // An explicit post-send phase always wins over the error name.
                // Keep transport ambiguity distinct inside the data-plane
                // router. The public API deliberately collapses both forms
                // to `RaftBatchWriteOutcomeUnknown`, but production
                // diagnostics and deterministic tests need to know whether a
                // peer explicitly reported an ambiguous proposal or whether
                // the client lost the response after crossing its send
                // boundary.
                std.log.warn("internal group batch transport lost outcome group_id={} delivery={s} timeout_ms={?} err={s}", .{
                    group_id, @tagName(delivery), timeout_ms, @errorName(err),
                });
                return error.RaftBatchWriteTransportOutcomeUnknown;
            }
            // An unclassified I/O error alone says nothing about delivery.
            // Require explicit pre-send evidence before trying another peer
            // under the same TLS and routing policy.
            if (forwarding != null and delivery == .not_sent) switch (err) {
                error.TlsAlert, error.ConcurrencyUnavailable, error.Unexpected => {
                    if (db_mod.types.write_stall_trace.enabled())
                        std.log.info("antfly_stall_point group={d} phase=batch_forward_not_sent err={s}", .{ group_id, @errorName(err) });
                    return error.LeaderUnavailable;
                },
                else => {},
            };
            return err;
        };
        defer resp.deinit(self.alloc);
        if (identity != null and (resp.status == 401 or resp.status == 403)) return error.Unauthorized;
        if (encoded_route_fence != null and resp.status >= 200 and resp.status < 300) {
            const ack = (resp.singleHeader(route_metadata_api.catalog_route_fence_ack_header) catch return error.RaftBatchWriteOutcomeUnknown) orelse
                return error.RaftBatchWriteOutcomeUnknown;
            if (!std.mem.eql(u8, ack, route_metadata_api.catalog_route_fence_ack_value))
                return error.RaftBatchWriteOutcomeUnknown;
        }
        if (resp.status != 201) {
            if (identity != null and resp.header(internal_batch_forwarding.claim_header) != null)
                return error.RaftBatchWriteOutcomeUnknown;
            const outcome = resp.singleHeader(internal_batch_forwarding.outcome_header) catch return error.RaftBatchWriteOutcomeUnknown;
            if (resp.status == 202) {
                const outcome_body = std.mem.trim(u8, resp.body, " \t\r\n");
                if ((outcome != null and std.mem.eql(u8, outcome.?, internal_batch_forwarding.outcome_committed_repair_required_v1)) or
                    std.mem.eql(u8, outcome_body, internal_batch_forwarding.committed_repair_required_body))
                    return error.EnrichmentWorkerFailed;
                if ((outcome != null and std.mem.eql(u8, outcome.?, internal_batch_forwarding.outcome_committed_visibility_pending_v1)) or
                    std.mem.eql(u8, outcome_body, internal_batch_forwarding.committed_visibility_pending_body))
                    return error.EnrichmentRetryInProgress;
            }
            if ((outcome != null and std.mem.eql(u8, outcome.?, internal_batch_forwarding.outcome_unknown_v1)) or
                std.mem.eql(u8, std.mem.trim(u8, resp.body, " \t\r\n"), "write outcome unknown"))
            {
                return error.RaftBatchWriteOutcomeUnknown;
            }
            if (identity != null and outcome == null) {
                if (resp.status == 409) {
                    if (std.mem.eql(u8, resp.body, "RequestConflict")) return error.RequestConflict;
                    if (std.mem.eql(u8, resp.body, "GraphConstraintNotReady")) return error.GraphConstraintNotReady;
                    if (windowed == null and identity.?.submission != null) {
                        inline for (.{ error.IntentConflict, error.VersionConflict }) |reason| {
                            if (std.mem.eql(u8, resp.body, @errorName(reason))) return reason;
                        }
                    }
                }
                if (resp.status == 400 and std.mem.eql(u8, resp.body, "IdentifiedBatchUnsupported")) return error.IdentifiedBatchUnsupported;
            }
            if (windowed != null and outcome == null) {
                if (resp.status == 410 and std.mem.eql(u8, resp.body, "RequestExpired")) return error.RequestExpired;
                if (resp.status == 409) {
                    inline for (.{ error.RequestFromFuture, error.WrongRequestScope }) |err| {
                        if (std.mem.eql(u8, resp.body, @errorName(err))) return err;
                    }
                }
            }
            if (resp.status == 400) {
                const invalid = std.mem.eql(u8, resp.body, internal_batch_forwarding.invalid_batch_body);
                if (invalid or std.mem.eql(u8, resp.body, @errorName(error.UnsupportedCommitRequirement))) {
                    if (outcome != null and !std.mem.eql(u8, outcome.?, internal_batch_forwarding.outcome_not_proposed_v1))
                        return error.RaftBatchWriteOutcomeUnknown;
                    return if (invalid) error.InvalidBatchRequest else error.UnsupportedCommitRequirement;
                }
            }
            // Only a matching typed rejection proves a terminal validation
            // result. An unknown-outcome header above always takes precedence;
            // an unexpected HTTP status remains an ambiguous forwarded write.
            const source_errors = @import("source_transaction_errors.zig");
            if (source_errors.decode(resp.body)) |reason| {
                if (outcome != null and !std.mem.eql(u8, outcome.?, internal_batch_forwarding.outcome_not_proposed_v1)) return error.RaftBatchWriteOutcomeUnknown;
                if (resp.status == source_errors.status(reason)) return reason;
                return error.RaftBatchWriteOutcomeUnknown;
            }
            const row_errors = @import("relational_row_errors.zig");
            if (row_errors.decode(resp.body)) |reason| {
                if (resp.status == row_errors.status(reason)) return reason;
            }
            if (resp.status == 409) {
                if (@import("relational_integrity_errors.zig").decode(resp.body)) |reason| return reason;
                if (std.mem.eql(u8, resp.body, "decision not proposed")) {
                    if (outcome != null and std.mem.eql(u8, outcome.?, internal_batch_forwarding.outcome_not_proposed_v1)) return error.DecisionNotProposed;
                    return error.RaftBatchWriteOutcomeUnknown;
                }
                if (std.mem.eql(u8, std.mem.trim(u8, resp.body, " \t\r\n"), "OnlineMergeArtifactCatalogUncoordinated")) {
                    if (forwarding != null and (outcome == null or
                        !std.mem.eql(u8, outcome.?, internal_batch_forwarding.outcome_not_proposed_v1)))
                        return error.RaftBatchWriteOutcomeUnknown;
                    return error.OnlineMergeArtifactCatalogUncoordinated;
                }
                const conflict = remoteGroupConflictError(resp.body);
                if (forwarding != null and conflict == error.UnexpectedHttpStatus) return error.RaftBatchWriteOutcomeUnknown;
                return conflict;
            }
            if (resp.status == 429 and outcome == null and std.mem.eql(u8, std.mem.trim(u8, resp.body, " \t\r\n"), "HistoryFull"))
                return error.HistoryFull;
            if (resp.status == 429 and std.mem.eql(u8, std.mem.trim(u8, resp.body, " \t\r\n"), "RetainedEffectsFull")) {
                if (forwarding == null or (outcome != null and std.mem.eql(u8, outcome.?, internal_batch_forwarding.outcome_not_proposed_v1)))
                    return error.RetainedEffectsFull;
                return error.RaftBatchWriteOutcomeUnknown;
            }
            if (resp.status == 404) return if (forwarding != null) error.RaftBatchForwardingUnsupported else error.UnknownGroup;
            if (resp.status == 503) {
                if (forwarding == null or (outcome != null and
                    std.mem.eql(u8, outcome.?, internal_batch_forwarding.outcome_not_proposed_v1)))
                {
                    // A decoder refusal must unwind the backup cohort instead
                    // of retrying leadership until its deadline expires.
                    if (forwarding != null and std.mem.eql(u8, resp.body, internal_batch_forwarding.producer_unavailable_body))
                        return error.CommitRequirementUnavailable;
                    if (forwarding != null and std.mem.eql(u8, resp.body, internal_batch_forwarding.backup_decoder_unavailable_body))
                        return error.ApplicationDecoderUnavailable;
                    if (forwarding != null and std.mem.eql(u8, std.mem.trim(u8, resp.body, " \t\r\n"), internal_batch_forwarding.admission_unavailable_body))
                        return error.StorageReadTemporarilyUnavailable;
                    return error.LeaderUnavailable;
                }
                return error.RaftBatchWriteOutcomeUnknown;
            }
            if (resp.status == 408 or resp.status == 504) {
                if (outcome != null and
                    std.mem.eql(u8, outcome.?, internal_batch_forwarding.outcome_not_proposed_v1))
                {
                    return error.LeaderUnavailable;
                }
                return error.RaftBatchWriteOutcomeUnknown;
            }
            std.log.warn("internal group batch returned unexpected status={} group_id={}", .{ resp.status, group_id });
            if (forwarding != null) return error.RaftBatchWriteOutcomeUnknown;
            return error.UnexpectedHttpStatus;
        }
        if (identity != null and resp.header(internal_batch_forwarding.outcome_header) != null)
            return error.RaftBatchWriteOutcomeUnknown;
        if (identity) |key| if (windowed == null) {
            const raw_claim = (resp.singleHeader(internal_batch_forwarding.claim_header) catch return error.RaftBatchWriteOutcomeUnknown) orelse
                return error.RaftBatchWriteOutcomeUnknown;
            const claim = std.meta.stringToEnum(internal_batch_forwarding.mutation.Claim, raw_claim) orelse return error.RaftBatchWriteOutcomeUnknown;
            if (key.submission) |submission| {
                submission.result = claim;
            } else if (claim != .ordinary_applied) return error.TopologyChanged;
        };
        const response = BatchResponse{
            .owner_allocator = resp.owner_allocator orelse self.alloc,
            .status = resp.status,
            .body = resp.body,
        };
        resp.body = &.{};
        return response;
    }

    // The key can travel in either the path or request body. Both routes
    // must distinguish a missing artifact from a failed read. Transfer the
    // owned body directly, including the executor's allocator.
    fn takeDocumentRead(self: *ApiHttpClient, response: *http_common.HttpResponse) !QueryResponse {
        switch (response.status) {
            200 => {
                const result = QueryResponse{ .owner_allocator = response.owner_allocator orelse self.alloc, .body = response.body };
                response.body = &.{};
                return result;
            },
            401, 403 => return error.Forbidden,
            404 => return error.NotFound,
            413 => return error.ResourceBudgetExceeded,
            408, 504 => return error.Timeout,
            409 => return remoteGroupConflictError(response.body),
            503 => return remoteStorageReadUnavailableError(response.body),
            else => return error.UnexpectedHttpStatus,
        }
    }

    fn fetchDocumentRead(self: *ApiHttpClient, base_uri: []const u8, group_id: u64, table_name: []const u8, op: @import("http_routes.zig").DocumentReadRequest.Operation, key: []const u8, artifact: []const u8) !QueryResponse {
        const encoded_table = try percentEncodePathComponent(self.alloc, table_name);
        defer self.alloc.free(encoded_table);
        const path = try std.fmt.allocPrint(self.alloc, "{s}{d}{s}{s}/document-read", .{ routes.Routes.internal_groups_prefix, group_id, routes.Routes.tables_prefix, encoded_table });
        defer self.alloc.free(path);
        const uri = try self.joinRoute(base_uri, path);
        defer self.alloc.free(uri);
        const body = try @import("http_routes.zig").DocumentReadRequest.encode(self.alloc, op, key, "", artifact);
        defer self.alloc.free(body);
        var resp = try self.executeRequest(.{ .method = .POST, .uri = uri, .body = body });
        defer resp.deinit(self.alloc);
        return self.takeDocumentRead(&resp);
    }

    pub fn fetchGroupDocumentArtifactManifestControlled(self: *ApiHttpClient, base_uri: []const u8, group_id: u64, table: []const u8, key: []const u8, artifact: []const u8, opts: db_mod.types.LookupOptions) !QueryResponse {
        return self.fetchManifestReadControlled(base_uri, group_id, table, .manifest, key, artifact, opts);
    }

    pub fn fetchGroupDocumentArtifactManifestsControlled(self: *ApiHttpClient, base_uri: []const u8, group_id: u64, table: []const u8, key: []const u8, opts: db_mod.types.LookupOptions) !QueryResponse {
        return self.fetchManifestReadControlled(base_uri, group_id, table, .manifests, key, "", opts);
    }

    fn fetchManifestReadControlled(self: *ApiHttpClient, base_uri: []const u8, group_id: u64, table: []const u8, op: @import("http_routes.zig").DocumentReadRequest.Operation, key: []const u8, artifact: []const u8, opts: db_mod.types.LookupOptions) !QueryResponse {
        if (opts.cancellation) |token| if (token.isCancelled()) return error.Cancelled;
        const now = opts.executionNowNs();
        const timeout: ?u32 = if (opts.execution_deadline_ns) |deadline| blk: {
            if (now >= deadline) return error.Timeout;
            break :blk @intCast(@min(@as(u64, std.math.maxInt(u32)), @max(@as(u64, 1), std.math.divCeil(u64, deadline - now, std.time.ns_per_ms) catch 1)));
        } else null;
        const encoded_table = try percentEncodePathComponent(self.alloc, table);
        defer self.alloc.free(encoded_table);
        const path = try std.fmt.allocPrint(self.alloc, "{s}{d}{s}{s}/document-read", .{ routes.Routes.internal_groups_prefix, group_id, routes.Routes.tables_prefix, encoded_table });
        defer self.alloc.free(path);
        const uri = try self.joinRoute(base_uri, path);
        defer self.alloc.free(uri);
        const body = try @import("http_routes.zig").DocumentReadRequest.encode(self.alloc, op, key, "", artifact);
        defer self.alloc.free(body);
        var cancellation = if (opts.cancellation) |token| http_common.RequestCancellation.fromToken(token) else http_common.RequestCancellation{};
        var buffer: [20]u8 = undefined;
        const budget = if (timeout) |milliseconds| try std.fmt.bufPrint(&buffer, "{d}", .{@min(milliseconds, @import("antfly_public_limits").Execution.max_timeout_ms)}) else "";
        const headers = [_]http_common.RequestHeader{
            .{ .name = @import("http_routes.zig").artifact_reprocess_status_header, .value = "1" },
            .{ .name = @import("antfly_public_limits").Execution.timeout_header, .value = budget },
        };
        const start: usize = if (op == .manifest) 0 else 1;
        const end: usize = if (timeout != null) headers.len else 1;
        var response = try self.executeRequest(.{ .method = .POST, .uri = uri, .content_type = "application/json", .body = body, .headers = headers[start..end], .timeout_ms = timeout, .cancellation = if (opts.cancellation != null) &cancellation else null });
        defer response.deinit(self.alloc);
        return self.takeDocumentRead(&response);
    }

    pub fn fetchGroupDocumentArtifactManifest(
        self: *ApiHttpClient,
        base_uri: []const u8,
        group_id: u64,
        table_name: []const u8,
        doc_key: []const u8,
        artifact_name: []const u8,
    ) !QueryResponse {
        if (documentKeyNeedsBody(doc_key)) {
            const response = try self.fetchDocumentRead(base_uri, group_id, table_name, .manifest, doc_key, artifact_name);
            return response;
        }
        const escaped_key = try percentEncodePathComponent(self.alloc, doc_key);
        defer self.alloc.free(escaped_key);
        const escaped_artifact_name = try percentEncodePathComponent(self.alloc, artifact_name);
        defer self.alloc.free(escaped_artifact_name);
        const suffix = try std.fmt.allocPrint(self.alloc, "{s}{s}{s}{s}{s}{s}", .{
            routes.Routes.tables_prefix,
            table_name,
            routes.Routes.documents_marker,
            escaped_key,
            routes.Routes.artifacts_marker,
            escaped_artifact_name,
        });
        defer self.alloc.free(suffix);
        const path = try std.fmt.allocPrint(self.alloc, "{s}{d}{s}", .{ routes.Routes.internal_groups_prefix, group_id, suffix });
        defer self.alloc.free(path);
        const uri = try self.joinRoute(base_uri, path);
        defer self.alloc.free(uri);

        var resp = try self.executeRequest(.{
            .method = .GET,
            .uri = uri,
        });
        defer resp.deinit(self.alloc);
        return self.takeDocumentRead(&resp);
    }

    pub fn fetchGroupDocumentArtifactManifests(
        self: *ApiHttpClient,
        base_uri: []const u8,
        group_id: u64,
        table_name: []const u8,
        doc_key: []const u8,
    ) !QueryResponse {
        if (documentKeyNeedsBody(doc_key)) {
            const response = try self.fetchDocumentRead(base_uri, group_id, table_name, .manifests, doc_key, "");
            return response;
        }
        const escaped_key = try percentEncodePathComponent(self.alloc, doc_key);
        defer self.alloc.free(escaped_key);
        const suffix = try std.fmt.allocPrint(self.alloc, "{s}{s}{s}{s}{s}", .{
            routes.Routes.tables_prefix,
            table_name,
            routes.Routes.documents_marker,
            escaped_key,
            routes.Routes.artifacts_suffix,
        });
        defer self.alloc.free(suffix);
        const path = try std.fmt.allocPrint(self.alloc, "{s}{d}{s}", .{ routes.Routes.internal_groups_prefix, group_id, suffix });
        defer self.alloc.free(path);
        const uri = try self.joinRoute(base_uri, path);
        defer self.alloc.free(uri);

        var resp = try self.executeRequest(.{
            .method = .GET,
            .uri = uri,
        });
        defer resp.deinit(self.alloc);
        return self.takeDocumentRead(&resp);
    }

    pub fn fetchGroupDocumentArtifactReprocess(
        self: *ApiHttpClient,
        base_uri: []const u8,
        group_id: u64,
        table_name: []const u8,
        doc_key: []const u8,
        artifact_name: []const u8,
    ) !QueryResponse {
        const escaped_key = try percentEncodePathComponent(self.alloc, doc_key);
        defer self.alloc.free(escaped_key);
        const escaped_artifact_name = try percentEncodePathComponent(self.alloc, artifact_name);
        defer self.alloc.free(escaped_artifact_name);
        const suffix = try std.fmt.allocPrint(self.alloc, "{s}{s}{s}{s}{s}{s}{s}", .{
            routes.Routes.tables_prefix,
            table_name,
            routes.Routes.documents_marker,
            escaped_key,
            routes.Routes.artifacts_marker,
            escaped_artifact_name,
            routes.Routes.reprocess_suffix,
        });
        defer self.alloc.free(suffix);
        const path = try std.fmt.allocPrint(self.alloc, "{s}{d}{s}", .{ routes.Routes.internal_groups_prefix, group_id, suffix });
        defer self.alloc.free(path);
        const uri = try self.joinRoute(base_uri, path);
        defer self.alloc.free(uri);

        return self.postArtifactReplay(uri, "{}");
    }

    pub fn fetchGroupDocumentArtifactRangeReprocess(
        self: *ApiHttpClient,
        base_uri: []const u8,
        group_id: u64,
        table_name: []const u8,
        artifact_name: []const u8,
        body: []const u8,
    ) !QueryResponse {
        const escaped_artifact_name = try percentEncodePathComponent(self.alloc, artifact_name);
        defer self.alloc.free(escaped_artifact_name);
        const suffix = try std.fmt.allocPrint(self.alloc, "{s}{s}{s}{s}{s}", .{
            routes.Routes.tables_prefix,
            table_name,
            routes.Routes.artifacts_marker,
            escaped_artifact_name,
            routes.Routes.reprocess_suffix,
        });
        defer self.alloc.free(suffix);
        const path = try std.fmt.allocPrint(self.alloc, "{s}{d}{s}", .{ routes.Routes.internal_groups_prefix, group_id, suffix });
        defer self.alloc.free(path);
        const uri = try self.joinRoute(base_uri, path);
        defer self.alloc.free(uri);

        return self.postArtifactReplay(uri, body);
    }

    fn postArtifactReplay(self: *ApiHttpClient, uri: []const u8, body: []const u8) !QueryResponse {
        var delivery: http_common.RequestDeliveryTracker = .{};
        var resp = self.executeRequest(.{
            .method = .POST,
            .uri = uri,
            .content_type = "application/json",
            .body = body,
            .delivery_tracker = &delivery,
        }) catch |err| {
            // A page can be deferred only if transport certifies that no
            // request bytes were sent. Never infer this from the error alone.
            if (delivery.load() == .not_sent and
                @import("read_operational_errors.zig").normalizeDistributedReadTransportError(err) == error.StorageReadTemporarilyUnavailable)
                return error.ArtifactPublicationPending;
            return err;
        };
        defer resp.deinit(self.alloc);
        switch (resp.status) {
            200, 202 => {
                const result = QueryResponse{ .owner_allocator = resp.owner_allocator orelse self.alloc, .body = resp.body };
                resp.body = &.{};
                return result;
            },
            404 => return error.NotFound,
            409 => return remoteGroupConflictError(resp.body),
            else => {
                const failure = remoteArtifactReprocessError(resp.status, resp.body);
                if (failure == error.UnexpectedHttpStatus) std.log.warn("unexpected artifact replay response status={d}", .{resp.status});
                return failure;
            },
        }
    }

    pub fn fetchGroupArtifactRepairIssues(
        self: *ApiHttpClient,
        base_uri: []const u8,
        group_id: u64,
        table_name: []const u8,
        body: []const u8,
    ) !QueryResponse {
        const suffix = try std.fmt.allocPrint(self.alloc, "{s}{s}{s}", .{
            routes.Routes.tables_prefix,
            table_name,
            routes.Routes.artifact_repair_suffix,
        });
        defer self.alloc.free(suffix);
        const path = try std.fmt.allocPrint(self.alloc, "{s}{d}{s}", .{ routes.Routes.internal_groups_prefix, group_id, suffix });
        defer self.alloc.free(path);
        const uri = try self.joinRoute(base_uri, path);
        defer self.alloc.free(uri);

        var resp = try self.executeRequest(.{
            .method = .POST,
            .uri = uri,
            .content_type = "application/json",
            .body = body,
        });
        defer resp.deinit(self.alloc);
        switch (resp.status) {
            200 => return .{ .body = try self.alloc.dupe(u8, resp.body) },
            404 => return error.NotFound,
            409 => return remoteGroupConflictError(resp.body),
            else => return error.UnexpectedHttpStatus,
        }
    }

    pub fn fetchGroupArtifactRepairRun(
        self: *ApiHttpClient,
        base_uri: []const u8,
        group_id: u64,
        table_name: []const u8,
        body: []const u8,
    ) !QueryResponse {
        const suffix = try std.fmt.allocPrint(self.alloc, "{s}{s}{s}", .{
            routes.Routes.tables_prefix,
            table_name,
            routes.Routes.artifact_repair_run_suffix,
        });
        defer self.alloc.free(suffix);
        const path = try std.fmt.allocPrint(self.alloc, "{s}{d}{s}", .{ routes.Routes.internal_groups_prefix, group_id, suffix });
        defer self.alloc.free(path);
        const uri = try self.joinRoute(base_uri, path);
        defer self.alloc.free(uri);

        var resp = try self.executeRequest(.{
            .method = .POST,
            .uri = uri,
            .content_type = "application/json",
            .body = body,
        });
        defer resp.deinit(self.alloc);
        switch (resp.status) {
            200, 202 => return .{ .body = try self.alloc.dupe(u8, resp.body) },
            404 => return error.NotFound,
            409 => return remoteGroupConflictError(resp.body),
            503 => if (std.mem.eql(u8, resp.body, "repair cancel unavailable")) return error.RepairCancelUnavailable else return error.UnexpectedHttpStatus,
            else => return error.UnexpectedHttpStatus,
        }
    }

    pub fn fetchTableRepairCancelRequested(
        self: *ApiHttpClient,
        base_uri: []const u8,
        table_name: []const u8,
        job_id: u64,
        attempt_id: u64,
    ) !bool {
        const escaped_table_name = try percentEncodePathComponent(self.alloc, table_name);
        defer self.alloc.free(escaped_table_name);
        const path = try std.fmt.allocPrint(self.alloc, "{s}{s}{s}{d}{s}{d}{s}", .{
            routes.Routes.internal_tables_prefix,
            escaped_table_name,
            routes.Routes.repair_jobs_marker,
            job_id,
            routes.Routes.repair_attempts_marker,
            attempt_id,
            routes.Routes.repair_cancel_state_suffix,
        });
        defer self.alloc.free(path);
        const uri = try self.joinRoute(base_uri, path);
        defer self.alloc.free(uri);

        var resp = try self.executeRequest(.{
            .method = .GET,
            .uri = uri,
        });
        defer resp.deinit(self.alloc);
        switch (resp.status) {
            200 => {
                var parsed = try parseJsonBody(RepairCancelStateResponse, self.alloc, resp.body);
                defer parsed.deinit();
                return parsed.value.cancel_requested;
            },
            404 => return true,
            else => return error.UnexpectedHttpStatus,
        }
    }

    pub fn fetchGroupDocumentArtifactChildRangePlacementUpdate(
        self: *ApiHttpClient,
        base_uri: []const u8,
        group_id: u64,
        table_name: []const u8,
        doc_key: []const u8,
        artifact_name: []const u8,
        body: []const u8,
    ) !QueryResponse {
        const escaped_key = try percentEncodePathComponent(self.alloc, doc_key);
        defer self.alloc.free(escaped_key);
        const escaped_artifact_name = try percentEncodePathComponent(self.alloc, artifact_name);
        defer self.alloc.free(escaped_artifact_name);
        const suffix = try std.fmt.allocPrint(self.alloc, "{s}{s}{s}{s}{s}{s}{s}", .{
            routes.Routes.tables_prefix,
            table_name,
            routes.Routes.documents_marker,
            escaped_key,
            routes.Routes.artifacts_marker,
            escaped_artifact_name,
            routes.Routes.placement_update_suffix,
        });
        defer self.alloc.free(suffix);
        const path = try std.fmt.allocPrint(self.alloc, "{s}{d}{s}", .{ routes.Routes.internal_groups_prefix, group_id, suffix });
        defer self.alloc.free(path);
        const uri = try self.joinRoute(base_uri, path);
        defer self.alloc.free(uri);

        var resp = try self.executeRequest(.{
            .method = .POST,
            .uri = uri,
            .content_type = "application/json",
            .body = body,
        });
        defer resp.deinit(self.alloc);
        switch (resp.status) {
            200, 202 => return .{ .body = try self.alloc.dupe(u8, resp.body) },
            404 => return error.NotFound,
            409 => return remoteGroupConflictError(resp.body),
            else => return error.UnexpectedHttpStatus,
        }
    }

    pub fn fetchGroupDocumentArtifactChildRangeBatchApply(
        self: *ApiHttpClient,
        base_uri: []const u8,
        group_id: u64,
        table_name: []const u8,
        doc_key: []const u8,
        artifact_name: []const u8,
        body: []const u8,
    ) !QueryResponse {
        const escaped_key = try percentEncodePathComponent(self.alloc, doc_key);
        defer self.alloc.free(escaped_key);
        const escaped_artifact_name = try percentEncodePathComponent(self.alloc, artifact_name);
        defer self.alloc.free(escaped_artifact_name);
        const suffix = try std.fmt.allocPrint(self.alloc, "{s}{s}{s}{s}{s}{s}{s}", .{
            routes.Routes.tables_prefix,
            table_name,
            routes.Routes.documents_marker,
            escaped_key,
            routes.Routes.artifacts_marker,
            escaped_artifact_name,
            routes.Routes.child_range_batch_suffix,
        });
        defer self.alloc.free(suffix);
        const path = try std.fmt.allocPrint(self.alloc, "{s}{d}{s}", .{ routes.Routes.internal_groups_prefix, group_id, suffix });
        defer self.alloc.free(path);
        const uri = try self.joinRoute(base_uri, path);
        defer self.alloc.free(uri);

        var resp = try self.executeRequest(.{
            .method = .POST,
            .uri = uri,
            .content_type = "application/json",
            .body = body,
        });
        defer resp.deinit(self.alloc);
        switch (resp.status) {
            200, 202 => return .{ .body = try self.alloc.dupe(u8, resp.body) },
            404 => return error.NotFound,
            409 => return remoteGroupConflictError(resp.body),
            else => return error.UnexpectedHttpStatus,
        }
    }

    pub fn fetchGroupTxnBegin(
        self: *ApiHttpClient,
        base_uri: []const u8,
        group_id: u64,
        table_name: []const u8,
        body: []const u8,
    ) !EmptyResponse {
        return try self.fetchGroupTxnBeginWithDeliveryTracking(
            base_uri,
            group_id,
            table_name,
            body,
            null,
        );
    }

    pub fn fetchGroupTxnBeginWithDeliveryTracking(
        self: *ApiHttpClient,
        base_uri: []const u8,
        group_id: u64,
        table_name: []const u8,
        body: []const u8,
        delivery_tracker: ?*http_common.RequestDeliveryTracker,
    ) !EmptyResponse {
        return switch (try self.fetchGroupTxnBeginOutcomeWithDeliveryTracking(
            base_uri,
            group_id,
            table_name,
            body,
            delivery_tracker,
            null,
            null,
        )) {
            .applied => .{},
            .not_proposed => error.GroupLeaderUnavailable,
        };
    }

    pub fn fetchGroupTxnBeginOutcomeWithDeliveryTracking(
        self: *ApiHttpClient,
        base_uri: []const u8,
        group_id: u64,
        table_name: []const u8,
        body: []const u8,
        delivery_tracker: ?*http_common.RequestDeliveryTracker,
        timeout_ms: ?u32,
        server_budget_ms: ?u32,
    ) !TxnPreDecisionOutcome {
        // Establish the strongest safe default before URI construction,
        // request signing, or any other client-local allocation can fail.
        // The executor advances this state at its actual send boundary.
        if (delivery_tracker) |tracker| tracker.markNotSent();
        const suffix = try std.fmt.allocPrint(self.alloc, "{s}{s}{s}", .{
            routes.Routes.tables_prefix,
            table_name,
            routes.Routes.txn_begin_suffix,
        });
        defer self.alloc.free(suffix);
        const path = try std.fmt.allocPrint(self.alloc, "{s}{d}{s}", .{ routes.Routes.internal_groups_prefix, group_id, suffix });
        defer self.alloc.free(path);
        const uri = try self.joinRoute(base_uri, path);
        defer self.alloc.free(uri);

        var budget_buf: [10]u8 = undefined;
        const headers: []const http_common.RequestHeader = if (server_budget_ms) |budget| blk: {
            if (budget == 0 or budget > txn_contract.max_pre_decision_server_budget_ms)
                return error.InvalidArgument;
            const value = try std.fmt.bufPrint(&budget_buf, "{d}", .{budget});
            break :blk &.{.{
                .name = txn_contract.pre_decision_remaining_ms_header,
                .value = value,
            }};
        } else &.{};
        var resp = try self.executeRequest(.{
            .method = .POST,
            .uri = uri,
            .content_type = "application/json",
            .body = body,
            .headers = headers,
            .delivery_tracker = delivery_tracker,
            .timeout_ms = timeout_ms,
        });
        defer resp.deinit(self.alloc);
        // Receiving any response proves that the request crossed the send
        // boundary, even when a custom executor does not update the tracker.
        if (delivery_tracker) |tracker| tracker.markMayHaveBeenSent();
        if (isRetainedPreDecisionPressure(resp)) return error.RetainedEffectsFull;
        if (isTxnPreDecisionNotProposedResponse(resp)) return .not_proposed;
        if (resp.status == 400 or resp.status == 409) {
            if (@import("source_transaction_errors.zig").decode(resp.body)) |reason| return reason;
        }
        if (remoteRelationalRowError(resp.status, resp.body)) |reason| return reason;
        switch (resp.status) {
            200 => return .applied,
            409 => {
                var original = txn_api.parseTxnBeginRequest(self.alloc, body) catch |err| return if (err == error.OutOfMemory) err else error.CommitDecisionUnknown;
                defer txn_api.freeTxnBeginRequest(self.alloc, &original);
                if (original.source_producer != .unlabelled) {
                    if (try txn_api.producerBeginConflictMatches(self.alloc, resp.body, original)) return error.DecisionConflict;
                    const conflict = remoteGroupConflictError(resp.body);
                    return if (conflict == error.DecisionConflict or conflict == error.UnexpectedHttpStatus) error.CommitDecisionUnknown else conflict;
                }
                return remoteGroupConflictError(resp.body);
            },
            else => return error.UnexpectedHttpStatus,
        }
    }

    pub fn fetchGroupTxnPrepare(
        self: *ApiHttpClient,
        base_uri: []const u8,
        group_id: u64,
        table_name: []const u8,
        body: []const u8,
    ) !EmptyResponse {
        return try self.fetchGroupTxnPrepareWithDeliveryTracking(
            base_uri,
            group_id,
            table_name,
            body,
            null,
        );
    }

    pub fn fetchGroupTxnPrepareWithDeliveryTracking(
        self: *ApiHttpClient,
        base_uri: []const u8,
        group_id: u64,
        table_name: []const u8,
        body: []const u8,
        delivery_tracker: ?*http_common.RequestDeliveryTracker,
    ) !EmptyResponse {
        return switch (try self.fetchGroupTxnPrepareOutcomeWithDeliveryTracking(
            base_uri,
            group_id,
            table_name,
            body,
            delivery_tracker,
            null,
            null,
        )) {
            .applied => .{},
            .not_proposed => error.GroupLeaderUnavailable,
        };
    }

    pub fn fetchGroupTxnPrepareOutcomeWithDeliveryTracking(
        self: *ApiHttpClient,
        base_uri: []const u8,
        group_id: u64,
        table_name: []const u8,
        body: []const u8,
        delivery_tracker: ?*http_common.RequestDeliveryTracker,
        timeout_ms: ?u32,
        server_budget_ms: ?u32,
    ) !TxnPreDecisionOutcome {
        // Match begin's delivery contract so callers can distinguish local
        // request construction failures from an ambiguous transmitted write.
        if (delivery_tracker) |tracker| tracker.markNotSent();
        const suffix = try std.fmt.allocPrint(self.alloc, "{s}{s}{s}", .{
            routes.Routes.tables_prefix,
            table_name,
            routes.Routes.txn_prepare_suffix,
        });
        defer self.alloc.free(suffix);
        const path = try std.fmt.allocPrint(self.alloc, "{s}{d}{s}", .{ routes.Routes.internal_groups_prefix, group_id, suffix });
        defer self.alloc.free(path);
        const uri = try self.joinRoute(base_uri, path);
        defer self.alloc.free(uri);

        var budget_buf: [10]u8 = undefined;
        const headers: []const http_common.RequestHeader = if (server_budget_ms) |budget| blk: {
            if (budget == 0 or budget > txn_contract.max_pre_decision_server_budget_ms)
                return error.InvalidArgument;
            const value = try std.fmt.bufPrint(&budget_buf, "{d}", .{budget});
            break :blk &.{.{
                .name = txn_contract.pre_decision_remaining_ms_header,
                .value = value,
            }};
        } else &.{};
        var resp = try self.executeRequest(.{
            .method = .POST,
            .uri = uri,
            .content_type = "application/json",
            .body = body,
            .headers = headers,
            .delivery_tracker = delivery_tracker,
            .timeout_ms = timeout_ms,
        });
        defer resp.deinit(self.alloc);
        if (delivery_tracker) |tracker| tracker.markMayHaveBeenSent();
        if (isRetainedPreDecisionPressure(resp)) return error.RetainedEffectsFull;
        if (isTxnPreDecisionNotProposedResponse(resp)) return .not_proposed;
        if (resp.status == 400 or resp.status == 409) {
            if (@import("source_transaction_errors.zig").decode(resp.body)) |reason| return reason;
        }
        if (remoteRelationalRowError(resp.status, resp.body)) |reason| return reason;
        if (resp.status == 503 and std.mem.eql(u8, resp.body, "storage read temporarily unavailable")) return error.StorageReadTemporarilyUnavailable;
        switch (resp.status) {
            200 => return .applied,
            409 => return remoteGroupTxnPrepareRejection(resp),
            400 => return error.InvalidBatchRequest,
            413 => return error.TransactionTooLarge,
            else => {
                // A response without an admission proof cannot authorize a
                // retry. Record its status without logging participant data.
                const Diagnostic = struct {
                    var gate: @import("antfly_local_sources").api_bounded_diagnostic_gate.Gate = .{};
                };
                if (Diagnostic.gate.admit(platform_time.monotonicNs()))
                    std.log.warn("unexpected transaction prepare response group_id={d} status={d}", .{ group_id, resp.status });
                return error.UnexpectedHttpStatus;
            },
        }
    }

    pub fn fetchGroupTxnResolve(
        self: *ApiHttpClient,
        base_uri: []const u8,
        group_id: u64,
        table_name: []const u8,
        body: []const u8,
    ) !EmptyResponse {
        return try self.fetchGroupTxnResolveWithControl(base_uri, group_id, table_name, body, null);
    }

    pub fn fetchGroupTxnResolveWithControl(
        self: *ApiHttpClient,
        base_uri: []const u8,
        group_id: u64,
        table_name: []const u8,
        body: []const u8,
        cancellation: ?*const http_common.RequestCancellation,
    ) !EmptyResponse {
        return try fetchInternalPostEmpty(self, base_uri, group_id, table_name, routes.Routes.txn_resolve_suffix, body, null, cancellation);
    }

    /// Collect an applied coordinator receipt while the underlying response
    /// is still owned. A missing receipt falls back to the ordinary probe.
    pub fn fetchGroupTxnResolveReceipt(
        self: *ApiHttpClient,
        base_uri: []const u8,
        group_id: u64,
        table_name: []const u8,
        body: []const u8,
        timeout_ms: ?u32,
        cancellation: ?*const http_common.RequestCancellation,
        out: ?*?txn_contract.DecisionReceipt,
    ) !EmptyResponse {
        return fetchInternalPostEmptyWithCapabilities(self, base_uri, group_id, table_name, routes.Routes.txn_resolve_suffix, body, timeout_ms, cancellation, false, out);
    }

    pub fn fetchGroupTxnResolveWithControlAndTimeout(
        self: *ApiHttpClient,
        base_uri: []const u8,
        group_id: u64,
        table_name: []const u8,
        body: []const u8,
        timeout_ms: u32,
        cancellation: ?*const http_common.RequestCancellation,
    ) !EmptyResponse {
        return try fetchInternalPostEmpty(self, base_uri, group_id, table_name, routes.Routes.txn_resolve_suffix, body, timeout_ms, cancellation);
    }

    pub fn fetchGroupTxnAcknowledge(
        self: *ApiHttpClient,
        base_uri: []const u8,
        group_id: u64,
        table_name: []const u8,
        body: []const u8,
        timeout_ms: ?u32,
        cancellation: ?*const http_common.RequestCancellation,
    ) !EmptyResponse {
        return fetchInternalPostEmpty(self, base_uri, group_id, table_name, routes.Routes.txn_acknowledge_suffix, body, timeout_ms, cancellation);
    }

    pub fn fetchGroupTxnAcknowledgeMany(
        self: *ApiHttpClient,
        base_uri: []const u8,
        group_id: u64,
        table_name: []const u8,
        body: []const u8,
        timeout_ms: ?u32,
        cancellation: ?*const http_common.RequestCancellation,
    ) !EmptyResponse {
        // Only a definite capability miss permits the idempotent single-ACK path.
        return fetchInternalPostEmptyWithCapabilities(self, base_uri, group_id, table_name, routes.Routes.txn_acknowledge_many_suffix, body, timeout_ms, cancellation, true, null);
    }

    pub fn fetchGroupPublicationCapture(self: *ApiHttpClient, base_uri: []const u8, group: u64, table_name: []const u8, request: @import("logical_replication_capture_worker.zig").Capture.Request, timeout_ms: u32, cancellation: ?*const http_common.RequestCancellation) !@import("logical_replication_capture_worker.zig").Receipt {
        const wire = @import("logical_replication_capture_worker.zig");
        if (try wire.ownerGroup(request) != group) return error.InvalidLogicalCaptureControl;
        return self.fetchGroupControlReceipt(wire.Receipt, base_uri, group, table_name, wire.suffix, wire.max_request_bytes, request, timeout_ms, cancellation);
    }

    pub fn fetchGroupControlReceipt(self: *ApiHttpClient, comptime Result: type, base_uri: []const u8, group: u64, table_name: []const u8, suffix: []const u8, maximum: usize, request: anytype, timeout_ms: u32, cancellation: ?*const http_common.RequestCancellation) !Result {
        const table = try percentEncodePathComponent(self.alloc, table_name);
        defer self.alloc.free(table);
        const path = try std.fmt.allocPrint(self.alloc, "{s}{d}{s}{s}{s}", .{ routes.Routes.internal_groups_prefix, group, routes.Routes.tables_prefix, table, suffix });
        defer self.alloc.free(path);
        return self.fetchInternalControlReceipt(Result, base_uri, path, maximum, request, timeout_ms, cancellation);
    }

    pub fn fetchInternalControlReceipt(self: *ApiHttpClient, comptime Result: type, base_uri: []const u8, path: []const u8, maximum: usize, request: anytype, timeout_ms: u32, cancellation: ?*const http_common.RequestCancellation) !Result {
        const wire = @import("logical_replication_capture_worker.zig");
        if (timeout_ms == 0 or timeout_ms > wire.max_budget_ms) return error.InvalidLogicalCaptureControl;
        var budget_buffer: [16]u8 = undefined;
        const budget = try std.fmt.bufPrint(&budget_buffer, "{d}", .{timeout_ms});
        const uri = try self.joinRoute(base_uri, path);
        defer self.alloc.free(uri);
        const body = try record_json.valueAlloc(self.alloc, request, .{});
        defer self.alloc.free(body);
        if (body.len > maximum) return error.ResourceRequestTooLarge;
        var response = try self.executeRequest(.{
            .method = .POST,
            .uri = uri,
            .content_type = "application/json",
            .body = body,
            .headers = &.{.{ .name = wire.budget_header, .value = budget }},
            .timeout_ms = timeout_ms,
            .cancellation = cancellation,
            .max_response_bytes = if (Result == []u8) request.max_bytes else wire.max_response_bytes,
        });
        defer response.deinit(self.alloc);
        switch (response.status) {
            200 => {},
            400 => return error.InvalidLogicalCaptureControl,
            401, 403 => return error.Forbidden,
            409 => return error.LogicalCaptureControlChanged,
            408 => return error.Canceled,
            413 => return error.ResourceRequestTooLarge,
            503 => return error.GroupLeaderUnavailable,
            504 => return error.DeadlineExceeded,
            else => return error.UnexpectedHttpStatus,
        }
        if (Result == []u8) return self.alloc.dupe(u8, response.body);
        // Signed control receipts can carry detached signature slices. Copy them into
        // the caller's request arena before releasing the HTTP response.
        if (Result == wire.Receipt or Result == wire.Proofs.CapacityReceipt or
            Result == ?wire.Proofs.OutboxReceipt or Result == ?wire.Proofs.TerminalResult or
            Result == wire.Proofs.CollectionReceipt or Result == ?@import("replication_source_apply_attestation.zig").Observation)
            return record_json.parseFromSliceLeaky(Result, self.alloc, response.body, .{ .allocate = .alloc_always });
        const parsed = try record_json.parseFromSlice(Result, self.alloc, response.body, .{});
        defer parsed.deinit();
        return parsed.value;
    }

    pub fn fetchGroupOnlineMergeIo(self: *ApiHttpClient, base_uri: []const u8, group_id: u64, table_name: []const u8, request: @import("online_merge_io.zig").contract.Request, timeout_ms: u32, cancellation: ?*const http_common.RequestCancellation) !QueryResponse {
        return self.fetchGroupOnlineMergeIoWithWork(base_uri, group_id, table_name, request, timeout_ms, cancellation, null);
    }

    pub fn fetchGroupOnlineMergeIoWithWork(self: *ApiHttpClient, base_uri: []const u8, group_id: u64, table_name: []const u8, request: @import("online_merge_io.zig").contract.Request, timeout_ms: u32, cancellation: ?*const http_common.RequestCancellation, work: ?@import("online_merge_io.zig").work_routing.Assignment) !QueryResponse {
        const wire = @import("online_merge_io.zig");
        const contract = wire.contract;
        const budget_ms = try contract.serverBudgetMs(timeout_ms);
        var budget_buffer: [16]u8 = undefined;
        const budget = try std.fmt.bufPrint(&budget_buffer, "{d}", .{budget_ms});
        try request.validate();
        if (group_id != request.ownerGroup()) return error.OnlineSourceScopeChanged;
        const table = try percentEncodePathComponent(self.alloc, table_name);
        defer self.alloc.free(table);
        const path = try std.fmt.allocPrint(self.alloc, "{s}{d}{s}{s}{s}", .{ routes.Routes.internal_groups_prefix, group_id, routes.Routes.tables_prefix, table, routes.Routes.online_merge_io_suffix });
        defer self.alloc.free(path);
        const uri = try self.joinRoute(base_uri, path);
        defer self.alloc.free(uri);
        const body = try record_json.valueAlloc(self.alloc, request, .{});
        defer self.alloc.free(body);
        if (body.len > @import("online_merge_io.zig").contract.max_request_bytes) return error.InvalidMergePage;
        var headers: [2]http_common.RequestHeader = undefined;
        headers[0] = .{ .name = contract.remaining_ms_header, .value = budget };
        const encoded = if (work) |value| try record_json.valueAlloc(self.alloc, value, .{}) else null;
        defer if (encoded) |value| self.alloc.free(value);
        if (encoded) |value| headers[1] = .{ .name = wire.work_header, .value = value };
        var resp = try self.executeRequest(.{ .method = .POST, .uri = uri, .content_type = "application/json", .body = body, .headers = headers[0..if (encoded != null) 2 else 1], .timeout_ms = timeout_ms, .cancellation = cancellation, .max_response_bytes = contract.max_response_bytes });
        defer resp.deinit(self.alloc);
        switch (resp.status) {
            200 => {},
            400 => return error.InvalidMergePage,
            401, 403 => return error.Forbidden,
            409 => return if (std.mem.eql(u8, resp.body, "online merge source pin missing")) error.OnlineSourcePinMissing else error.OnlineMergeReceiptMismatch,
            422 => return error.OnlineMergeUnavailable,
            408 => return error.Canceled,
            504 => return error.Timeout,
            503 => return error.GroupLeaderUnavailable,
            else => return error.UnexpectedHttpStatus,
        }
        return .{ .body = try self.alloc.dupe(u8, resp.body) };
    }

    pub fn submitOnlineMergeWrite(self: *ApiHttpClient, base_uri: []const u8, group: u64, table_name: []const u8, request: @import("../replication/online_merge_write.zig").Request, context: @import("antfly_local_sources").api_operation.RequestContext) !void {
        const wire = @import("../replication/online_merge_write.zig");
        const timeout_ms = (try context.remainingTimeoutMs()) orelse wire.budget.max_server_budget_ms;
        var budget_buffer: [10]u8 = undefined;
        const budget = try std.fmt.bufPrint(&budget_buffer, "{d}", .{try wire.budget.serverBudgetMs(timeout_ms)});
        const table = try percentEncodePathComponent(self.alloc, table_name);
        defer self.alloc.free(table);
        const path = try std.fmt.allocPrint(self.alloc, "{s}{d}{s}{s}{s}", .{ routes.Routes.internal_groups_prefix, group, routes.Routes.tables_prefix, table, wire.suffix });
        defer self.alloc.free(path);
        const uri = try self.joinRoute(base_uri, path);
        defer self.alloc.free(uri);
        const body = try record_json.valueAlloc(self.alloc, request, .{});
        defer self.alloc.free(body);
        if (body.len > wire.max_body_bytes) return error.InvalidOnlineMergeCommand;
        var cancellation = http_common.RequestCancellation.fromToken(context.cancellation);
        var response = try self.executeRequest(.{
            .method = .POST,
            .uri = uri,
            .content_type = "application/json",
            .body = body,
            .headers = &.{.{ .name = wire.budget.remaining_ms_header, .value = budget }},
            .timeout_ms = timeout_ms,
            .cancellation = &cancellation,
            .max_response_bytes = 1024,
        });
        defer response.deinit(self.alloc);
        return switch (response.status) {
            204 => {},
            400, 413 => error.InvalidOnlineMergeCommand,
            401, 403 => error.Forbidden,
            408 => error.Canceled,
            409 => if (request.rewrite != null) error.RestoreStagingScopeChanged else error.OnlineMergeReceiptMismatch,
            426 => error.TableTopologyProtocolUpgradeRequired,
            504 => error.Timeout,
            503 => error.GroupLeaderUnavailable,
            else => error.UnexpectedHttpStatus,
        };
    }

    pub fn fetchGroupTxnStatus(
        self: *ApiHttpClient,
        base_uri: []const u8,
        group_id: u64,
        table_name: []const u8,
        body: []const u8,
    ) !QueryResponse {
        return try self.fetchGroupTxnStatusWithTimeout(base_uri, group_id, table_name, body, null);
    }

    pub fn fetchGroupTxnStatusWithTimeout(
        self: *ApiHttpClient,
        base_uri: []const u8,
        group_id: u64,
        table_name: []const u8,
        body: []const u8,
        timeout_ms: ?u32,
    ) !QueryResponse {
        return self.fetchGroupTxnControl(base_uri, group_id, table_name, body, timeout_ms, .status);
    }

    pub const statement_participant_busy = "statement participant busy";
    const statement_install_busy = "statement install busy";
    const statement_prefix_changed = "statement prefix changed";

    /// A live signer could not certify this prefix. Use the same small
    /// deferral vocabulary locally and over the internal HTTP boundary.
    /// None of these replies is authority to select an alternate voter.
    pub fn statementInstallDeferral(cause: anyerror) ?[]const u8 {
        return switch (cause) {
            error.PrefixChanged, error.InvalidTimelinePosition => statement_prefix_changed,
            error.StorageBusy, error.RaftApplyWriterUnavailable, error.CatalogRoutingSnapshotTimeout => statement_install_busy,
            else => null,
        };
    }
    pub const statement_participant_header = "X-Antfly-Statement-Participant";

    pub fn fetchGroupStatementParticipant(
        self: *ApiHttpClient,
        base_uri: []const u8,
        group_id: u64,
        table_name: []const u8,
        body: []const u8,
        timeout_ms: u32,
        cancellation: db_mod.types.CancellationToken,
    ) !QueryResponse {
        if (self.internal_service == null) return error.Unauthorized;
        try cancellation.check();
        var control = http_common.RequestCancellation.fromToken(cancellation);
        return self.fetchGroupTxnControlWithCancellation(base_uri, group_id, table_name, body, timeout_ms, .participant, &control);
    }

    pub const statement_handoff_version = "handoff-1";
    pub const statement_clock_version = "clock-1";

    pub fn fetchGroupStatementClock(self: *ApiHttpClient, base_uri: []const u8, group_id: u64, table_name: []const u8, body: []const u8, timeout_ms: u32, cancellation: db_mod.types.CancellationToken) !QueryResponse {
        if (self.internal_service == null) return error.Unauthorized;
        try cancellation.check();
        var control = http_common.RequestCancellation.fromToken(cancellation);
        return self.fetchGroupTxnControlWithCancellation(base_uri, group_id, table_name, body, timeout_ms, .clock, &control);
    }

    pub fn submitGroupStatementHandoff(self: *ApiHttpClient, base_uri: []const u8, group_id: u64, table_name: []const u8, body: []const u8, timeout_ms: u32) !QueryResponse {
        if (self.internal_service == null) return error.Unauthorized;
        return self.fetchGroupTxnControl(base_uri, group_id, table_name, body, timeout_ms, .handoff);
    }

    pub fn fetchGroupStatementInstall(self: *ApiHttpClient, base_uri: []const u8, group_id: u64, table_name: []const u8, body: []const u8, timeout_ms: u32, cancellation: db_mod.types.CancellationToken) !QueryResponse {
        return self.fetchStatementProof(base_uri, group_id, table_name, body, timeout_ms, .install, cancellation);
    }

    pub fn fetchStatementMergePage(self: *ApiHttpClient, base_uri: []const u8, group_id: u64, table_name: []const u8, body: []const u8, timeout_ms: u32, cancellation: db_mod.types.CancellationToken) !QueryResponse {
        return self.fetchStatementProof(base_uri, group_id, table_name, body, timeout_ms, .merge_page, cancellation);
    }

    fn fetchStatementProof(self: *ApiHttpClient, base_uri: []const u8, group_id: u64, table_name: []const u8, body: []const u8, timeout_ms: u32, operation: TxnControlOperation, cancellation: db_mod.types.CancellationToken) !QueryResponse {
        if (self.internal_service == null) return error.Unauthorized;
        try cancellation.check();
        var control = http_common.RequestCancellation.fromToken(cancellation);
        var response = self.fetchGroupTxnControlWithCancellation(base_uri, group_id, table_name, body, timeout_ms, operation, &control) catch |err| {
            if (@import("antfly_local_sources").api_query_response.permissionFailure(err)) return err;
            try cancellation.check();
            return err;
        };
        errdefer response.deinit(self.alloc);
        try cancellation.check();
        return response;
    }

    const TxnControlOperation = enum { status, participant, handoff, clock, install, merge_page };

    fn fetchGroupTxnControl(
        self: *ApiHttpClient,
        base_uri: []const u8,
        group_id: u64,
        table_name: []const u8,
        body: []const u8,
        timeout_ms: ?u32,
        operation: TxnControlOperation,
    ) !QueryResponse {
        return self.fetchGroupTxnControlWithCancellation(base_uri, group_id, table_name, body, timeout_ms, operation, null);
    }

    fn fetchGroupTxnControlWithCancellation(
        self: *ApiHttpClient,
        base_uri: []const u8,
        group_id: u64,
        table_name: []const u8,
        body: []const u8,
        timeout_ms: ?u32,
        operation: TxnControlOperation,
        cancellation: ?*http_common.RequestCancellation,
    ) !QueryResponse {
        const server_budget_ms = if (timeout_ms) |value| blk: {
            if (value <= txn_contract.status_server_response_reserve_ms) return error.Timeout;
            break :blk @min(
                txn_contract.max_status_server_budget_ms,
                value - txn_contract.status_server_response_reserve_ms,
            );
        } else null;
        var timeout_buffer: [10]u8 = undefined;
        const timeout_value = if (server_budget_ms) |value|
            try std.fmt.bufPrint(&timeout_buffer, "{d}", .{value})
        else
            null;
        var status_headers: [2]http_common.RequestHeader = undefined;
        var header_count: usize = 0;
        if (timeout_value) |value| {
            status_headers[header_count] = .{ .name = txn_contract.status_remaining_ms_header, .value = value };
            header_count += 1;
        }
        const version: ?[]const u8 = switch (operation) {
            .participant => "1",
            .handoff => statement_handoff_version,
            .clock => statement_clock_version,
            .status, .install, .merge_page => null,
        };
        if (version) |value| {
            status_headers[header_count] = .{ .name = statement_participant_header, .value = value };
            header_count += 1;
        }
        const headers = status_headers[0..header_count];
        const suffix = try std.fmt.allocPrint(self.alloc, "{s}{s}{s}", .{
            routes.Routes.tables_prefix,
            table_name,
            if (operation == .install or operation == .merge_page) routes.Routes.statement_install_suffix else routes.Routes.txn_status_suffix,
        });
        defer self.alloc.free(suffix);
        const path = try std.fmt.allocPrint(self.alloc, "{s}{d}{s}", .{ routes.Routes.internal_groups_prefix, group_id, suffix });
        defer self.alloc.free(path);
        const uri = try self.joinRoute(base_uri, path);
        defer self.alloc.free(uri);

        const response_limit: ?usize = switch (operation) {
            .install => txn_contract.max_split_install_reply_bytes,
            .merge_page => txn_contract.max_merge_page_reply_bytes,
            .clock => 1024,
            else => null,
        };
        var resp = try self.executeRequest(.{
            .method = .POST,
            .uri = uri,
            .content_type = "application/json",
            .body = body,
            .headers = headers,
            .max_response_bytes = response_limit,
            .timeout_ms = timeout_ms,
            .cancellation = cancellation,
        });
        defer resp.deinit(self.alloc);
        switch (resp.status) {
            200 => {},
            201...299, 400 => return if (operation == .install or operation == .merge_page) error.InvalidInstallRequest else error.UnexpectedHttpStatus,
            401, 403 => return error.Forbidden,
            409 => return remoteGroupConflictError(resp.body),
            // A busy native owner conveys no change in leadership. Only
            // classify the exact response for the operation that issued it.
            503 => {
                if (operation == .participant and std.mem.eql(u8, resp.body, statement_participant_busy))
                    return error.ReadUnavailable;
                if (operation == .install or operation == .merge_page) {
                    if (std.mem.eql(u8, resp.body, statement_install_busy)) return error.StorageBusy;
                    if (std.mem.eql(u8, resp.body, statement_prefix_changed)) return error.PrefixChanged;
                }
                return error.GroupLeaderUnavailable;
            },
            else => return error.UnexpectedHttpStatus,
        }
        // Custom transports can ignore their response limit. Bound the
        // owned copy before handing it to the proof or clock decoder.
        if (response_limit) |limit| if (resp.body.len > limit) return error.ResponseTooLarge;
        return .{ .body = try self.alloc.dupe(u8, resp.body) };
    }

    pub fn fetchGroupShardObserveSplit(
        self: *ApiHttpClient,
        base_uri: []const u8,
        group_id: u64,
        record: metadata_transition_state.SplitTransitionRecord,
    ) !metadata_transition_state.SplitObservation {
        const body = try jsonStringifyAlloc(self.alloc, record);
        defer self.alloc.free(body);
        const response_body = try fetchInternalGroupPost(self, base_uri, group_id, routes.Routes.shard_ops_observe_split_suffix, body);
        defer self.alloc.free(response_body);
        var parsed = try record_json.parseFromSlice(metadata_transition_state.SplitObservation, self.alloc, response_body, .{ .allocate = .alloc_always });
        defer parsed.deinit();
        return parsed.value;
    }

    pub fn fetchGroupDbMedianKey(
        self: *ApiHttpClient,
        base_uri: []const u8,
        group_id: u64,
    ) !?[]u8 {
        const response_body = try fetchInternalGroupGet(self, base_uri, group_id, routes.Routes.group_db_median_key_suffix);
        defer self.alloc.free(response_body);
        const Response = struct {
            median_key: ?[]const u8 = null,
        };
        var parsed = try record_json.parseFromSlice(Response, self.alloc, response_body, .{ .allocate = .alloc_always });
        defer parsed.deinit();
        return if (parsed.value.median_key) |median_key|
            try self.alloc.dupe(u8, median_key)
        else
            null;
    }

    pub fn activateGroupIndex(
        self: *ApiHttpClient,
        base_uri: []const u8,
        target: metadata_mod.IndexActivationTarget,
    ) !metadata_mod.IndexActivationProgress {
        const body = try jsonStringifyAlloc(self.alloc, target);
        defer self.alloc.free(body);
        const response_body = try fetchInternalGroupPostWithTimeout(
            self,
            base_uri,
            target.group_id,
            routes.Routes.group_db_index_activation_suffix,
            body,
            index_activation_rpc_timeout_ms,
        );
        defer self.alloc.free(response_body);
        const parsed = try record_json.parseFromSlice(
            metadata_mod.IndexActivationProgress,
            self.alloc,
            response_body,
            .{ .ignore_unknown_fields = false },
        );
        defer parsed.deinit();
        return parsed.value;
    }

    pub fn fetchGroupShardObserveMerge(
        self: *ApiHttpClient,
        base_uri: []const u8,
        group_id: u64,
        record: metadata_transition_state.MergeTransitionRecord,
    ) !metadata_transition_state.MergeObservation {
        const body = try jsonStringifyAlloc(self.alloc, record);
        defer self.alloc.free(body);
        const response_body = try fetchInternalGroupPost(self, base_uri, group_id, routes.Routes.shard_ops_observe_merge_suffix, body);
        defer self.alloc.free(response_body);
        var parsed = try record_json.parseFromSlice(metadata_transition_state.MergeObservation, self.alloc, response_body, .{ .allocate = .alloc_always });
        defer parsed.deinit();
        return parsed.value;
    }

    pub fn fetchShardWorkOwner(self: *ApiHttpClient, base_uri: []const u8, group: u64, request: @import("../replication/shard_work_routing.zig").Request, context: @import("antfly_local_sources").api_operation.RequestContext) !@import("../replication/shard_work_routing.zig").Token {
        const wire = @import("../replication/shard_work_routing.zig");
        const path = try std.fmt.allocPrint(self.alloc, "{s}{d}{s}", .{ routes.Routes.internal_groups_prefix, group, wire.suffix });
        defer self.alloc.free(path);
        const uri = try self.joinRoute(base_uri, path);
        defer self.alloc.free(uri);
        const body = try record_json.valueAlloc(self.alloc, request, .{});
        defer self.alloc.free(body);
        var cancellation = http_common.RequestCancellation.fromToken(context.cancellation);
        const timeout = @min((try context.remainingTimeoutMs()) orelse 1500, 1500);
        var response = try self.executeRequest(.{
            .method = .POST,
            .uri = uri,
            .content_type = "application/json",
            .body = body,
            .timeout_ms = timeout,
            .cancellation = &cancellation,
            .max_response_bytes = wire.max_response_bytes,
        });
        defer response.deinit(self.alloc);
        switch (response.status) {
            200 => {},
            401, 403 => return error.Forbidden,
            404, 405, 503 => return error.GroupLeaderUnavailable,
            408, 504 => return error.Timeout,
            else => return error.UnexpectedHttpStatus,
        }
        const parsed = try record_json.parseFromSlice(wire.Token.Encoded, self.alloc, response.body, .{});
        defer parsed.deinit();
        const token = wire.Token.decode(parsed.value);
        if (token.group != group or token.node != request.node or token.generation == 0 or token.configuration == 0)
            return error.OnlineSourceScopeChanged;
        return token;
    }

    pub fn fetchSplitCutoverReadiness(
        self: *ApiHttpClient,
        base_uri: []const u8,
        group: u64,
        request: @import("../metadata/quepaxa_split_cutover.zig").Readiness,
    ) !bool {
        const wire = @import("../metadata/quepaxa_split_cutover.zig");
        const body = try jsonStringifyAlloc(self.alloc, request);
        defer self.alloc.free(body);
        const reply = try fetchInternalGroupPostWithTimeout(self, base_uri, group, wire.readiness_suffix, body, 1500);
        defer self.alloc.free(reply);
        const parsed = try std.json.parseFromSlice(bool, self.alloc, reply, .{});
        defer parsed.deinit();
        return parsed.value;
    }

    pub fn fetchSplitCutoverReceipt(
        self: *ApiHttpClient,
        base_uri: []const u8,
        request: @import("../metadata/quepaxa_split_cutover.zig").Request,
        context: @import("antfly_local_sources").api_operation.RequestContext,
    ) !@import("../metadata/quepaxa_split_cutover.zig").Observation {
        const wire = @import("../metadata/quepaxa_split_cutover.zig");
        try request.validate();
        const active = try context.platformDeadline();
        try active.ensureActive();
        const path = try std.fmt.allocPrint(self.alloc, "{s}{d}{s}", .{ routes.Routes.internal_groups_prefix, request.group(), wire.suffix });
        defer self.alloc.free(path);
        const uri = try self.joinRoute(base_uri, path);
        defer self.alloc.free(uri);
        const control: backup_contract.BackupOperationControl = .{
            .deadline_ns = @min(active.deadline_ns orelse std.math.maxInt(u64), platform_time.monotonicNs() +| 5 * std.time.ns_per_s),
            .cancellation = active.cancellation,
        };
        const body = try record_json.valueAlloc(self.alloc, request, .{});
        defer self.alloc.free(body);
        var cancellation = http_common.RequestCancellation{ .borrowed_context = active.cancellation.ptr, .borrowed_is_cancelled = active.cancellation.is_cancelled_fn };
        var response = try self.executeRequest(.{
            .method = .POST,
            .uri = uri,
            .content_type = "application/json",
            .body = body,
            .timeout_ms = try control.remainingTimeoutMs(),
            .cancellation = &cancellation,
            .max_response_bytes = wire.max_observation_bytes,
        });
        defer response.deinit(self.alloc);
        switch (response.status) {
            200 => {},
            400, 413 => return error.InvalidQuePaxaSplitCutover,
            401, 403 => return error.Forbidden,
            404, 405, 503 => return error.GroupLeaderUnavailable,
            408, 504 => return error.TimedOut,
            409 => {
                inline for (.{ error.PrefixChanged, error.TopologyChanged, error.SplitSourceProjectionNotReady, error.SplitBootstrapIncomplete }) |err| {
                    if (std.mem.eql(u8, response.body, @errorName(err))) return err;
                }
                return error.TopologyChanged;
            },
            else => return error.UnexpectedHttpStatus,
        }
        const parsed = try record_json.parseFromSlice(wire.Observation, self.alloc, response.body, .{});
        defer parsed.deinit();
        try parsed.value.cut.validate();
        if (request.expected_cut) |expected| {
            if (!std.meta.eql(expected, parsed.value.cut)) return error.PrefixChanged;
        }
        return parsed.value;
    }

    pub fn importSplitBatch(self: *ApiHttpClient, base_uri: []const u8, group: u64, body: []const u8, context: @import("antfly_local_sources").api_operation.RequestContext) !void {
        const wire = @import("../replication/split_import.zig");
        if (body.len > wire.max_request_bytes) return error.InvalidBatchRequest;
        const active = try context.platformDeadline();
        try active.ensureActive();
        const path = try std.fmt.allocPrint(self.alloc, "{s}{d}{s}", .{ routes.Routes.internal_groups_prefix, group, wire.suffix });
        defer self.alloc.free(path);
        const uri = try self.joinRoute(base_uri, path);
        defer self.alloc.free(uri);
        const control: backup_contract.BackupOperationControl = .{
            .deadline_ns = active.deadline_ns orelse (platform_time.monotonicNs() +| 5 * std.time.ns_per_s),
            .cancellation = active.cancellation,
        };
        var cancellation = http_common.RequestCancellation{ .borrowed_context = active.cancellation.ptr, .borrowed_is_cancelled = active.cancellation.is_cancelled_fn };
        var response = try self.executeRequest(.{
            .method = .POST,
            .uri = uri,
            .content_type = "application/json",
            .body = body,
            .timeout_ms = try control.remainingTimeoutMs(),
            .cancellation = &cancellation,
        });
        defer response.deinit(self.alloc);
        return switch (response.status) {
            200 => {},
            400, 413 => error.InvalidBatchRequest,
            404, 405, 503 => error.GroupLeaderUnavailable,
            408, 504 => error.Timeout,
            409 => blk: {
                inline for (.{ error.StaleSplitBootstrap, error.SplitReplicationSequenceGap, error.SplitBootstrapIncomplete, error.ConflictingSplitTransition, error.IdentityNamespaceMismatch }) |err| {
                    if (std.mem.eql(u8, response.body, @errorName(err))) break :blk err;
                }
                break :blk error.TopologyChanged;
            },
            else => error.UnexpectedHttpStatus,
        };
    }

    pub fn fetchGroupShardExecute(
        self: *ApiHttpClient,
        base_uri: []const u8,
        group_id: u64,
        action: metadata_mod.TransitionAction,
    ) !EmptyResponse {
        const body = try encodeTransitionAction(self.alloc, action);
        defer self.alloc.free(body);
        const response_body = try fetchInternalGroupPost(self, base_uri, group_id, routes.Routes.shard_ops_execute_suffix, body);
        self.alloc.free(response_body);
        return .{};
    }

    fn fetchInternalPostEmpty(
        self: *ApiHttpClient,
        base_uri: []const u8,
        group_id: u64,
        table_name: []const u8,
        suffix_name: []const u8,
        body: []const u8,
        timeout_ms: ?u32,
        cancellation: ?*const http_common.RequestCancellation,
    ) !EmptyResponse {
        return fetchInternalPostEmptyWithCapabilities(self, base_uri, group_id, table_name, suffix_name, body, timeout_ms, cancellation, false, null);
    }

    fn fetchInternalPostEmptyWithCapabilities(
        self: *ApiHttpClient,
        base_uri: []const u8,
        group_id: u64,
        table_name: []const u8,
        suffix_name: []const u8,
        body: []const u8,
        timeout_ms: ?u32,
        cancellation: ?*const http_common.RequestCancellation,
        unsupported_route: bool,
        decision: ?*?txn_contract.DecisionReceipt,
    ) !EmptyResponse {
        const suffix = try std.fmt.allocPrint(self.alloc, "{s}{s}{s}", .{
            routes.Routes.tables_prefix,
            table_name,
            suffix_name,
        });
        defer self.alloc.free(suffix);
        const path = try std.fmt.allocPrint(self.alloc, "{s}{d}{s}", .{ routes.Routes.internal_groups_prefix, group_id, suffix });
        defer self.alloc.free(path);
        const uri = try self.joinRoute(base_uri, path);
        defer self.alloc.free(uri);

        // A socket timeout alone lets the participant begin new work
        // after its caller has already started recovery. Carry the time
        // left as a duration, never a foreign monotonic timestamp.
        const resolving = std.mem.eql(u8, suffix_name, routes.Routes.txn_resolve_suffix);
        const completion = resolving or std.mem.eql(u8, suffix_name, routes.Routes.txn_acknowledge_suffix) or
            std.mem.eql(u8, suffix_name, routes.Routes.txn_acknowledge_many_suffix);
        const limits = @import("antfly_public_limits").Execution;
        var digits: [16]u8 = undefined;
        var headers: [1]http_common.RequestHeader = undefined;
        const bounded = completion and timeout_ms != null;
        if (bounded) {
            if (timeout_ms.? == 0) return error.DeadlineExceeded;
            headers[0] = .{ .name = limits.timeout_header, .value = try std.fmt.bufPrint(&digits, "{d}", .{@min(timeout_ms.?, limits.max_timeout_ms)}) };
        }
        var resp = try self.executeRequest(.{
            .method = .POST,
            .uri = uri,
            .content_type = "application/json",
            .body = body,
            .headers = if (bounded) &headers else &.{},
            .timeout_ms = timeout_ms,
            .cancellation = cancellation,
        });
        defer resp.deinit(self.alloc);
        if (completion) {
            // An uncertain dispatch takes precedence over a timeout or
            // capability miss. Never retry it through the single-ACK fallback.
            if (resp.header(internal_batch_forwarding.outcome_header)) |outcome| {
                if (std.mem.eql(u8, outcome, internal_batch_forwarding.outcome_unknown_v1)) return error.RaftBatchWriteOutcomeUnknown;
            }
            // A gateway timeout alone says nothing about participant state.
            if (resp.status == 504 and std.mem.eql(u8, resp.body, "request deadline exceeded")) return error.DeadlineExceeded;
            if (resp.status == 408 and std.mem.eql(u8, resp.body, "request canceled")) return error.Canceled;
            if (resp.status == 503 and std.mem.eql(u8, resp.body, "storage read temporarily unavailable")) return error.StorageReadTemporarilyUnavailable;
        }
        switch (resp.status) {
            200 => {
                if (decision) |out| if (txn_contract.DecisionReceipt.readResponse(self.alloc, resp.body)) |receipt| {
                    out.* = receipt;
                };
                return .{};
            },
            202 => {
                if (std.mem.eql(u8, resp.body, "committed_repair_required"))
                    return error.EnrichmentWorkerFailed;
                if (std.mem.eql(u8, resp.body, "committed_visibility_pending"))
                    return error.CommitVisibilityNotSatisfied;
                return error.UnexpectedHttpStatus;
            },
            // A denial cannot authorize voter discovery or an ACK fallback.
            // An explicit unknown write outcome above still takes precedence.
            401, 403 => return error.Forbidden,
            404 => return if (unsupported_route) error.UnsupportedOperation else error.UnknownGroup,
            405 => return error.UnsupportedOperation,
            409 => return remoteGroupTxnResolveConflictError(resp.body),
            503 => return error.GroupLeaderUnavailable,
            else => return error.UnexpectedHttpStatus,
        }
    }

    fn fetchInternalGroupPost(
        self: *ApiHttpClient,
        base_uri: []const u8,
        group_id: u64,
        suffix_name: []const u8,
        body: []const u8,
    ) ![]u8 {
        return try fetchInternalGroupPostWithTimeout(
            self,
            base_uri,
            group_id,
            suffix_name,
            body,
            transition_control_rpc_timeout_ms,
        );
    }

    fn fetchInternalGroupPostWithTimeout(
        self: *ApiHttpClient,
        base_uri: []const u8,
        group_id: u64,
        suffix_name: []const u8,
        body: []const u8,
        timeout_ms: u32,
    ) ![]u8 {
        const path = try std.fmt.allocPrint(self.alloc, "{s}{d}{s}", .{ routes.Routes.internal_groups_prefix, group_id, suffix_name });
        defer self.alloc.free(path);
        const uri = try self.joinRoute(base_uri, path);
        defer self.alloc.free(uri);

        var resp = try self.executeRequest(.{
            .method = .POST,
            .uri = uri,
            .content_type = "application/json",
            // Transition RPCs run from a persistent control loop. A peer that
            // accepts a connection but never responds must not monopolize that
            // loop indefinitely; TransitionService retries idempotent actions
            // with bounded backoff after this deadline.
            .timeout_ms = timeout_ms,
            .body = body,
        });
        defer resp.deinit(self.alloc);
        switch (resp.status) {
            200 => return try self.alloc.dupe(u8, resp.body),
            400 => return remotePreflightError(resp.body),
            404 => return error.UnknownGroup,
            405 => return error.UnsupportedOperation,
            408, 504 => return error.TimedOut,
            409 => return remoteGroupConflictError(resp.body),
            503 => {
                inline for (.{ error.TransitionOperationBusy, error.TransactionTopologyBusy, error.SplitSourceProjectionNotReady, error.SplitSourceProjectionAdvanced, error.DurableRootIncarnationUnavailable }) |retry| {
                    if (std.mem.eql(u8, resp.body, @errorName(retry))) return retry;
                }
                return error.GroupLeaderUnavailable;
            },
            else => return error.UnexpectedHttpStatus,
        }
    }

    fn fetchInternalGroupGet(
        self: *ApiHttpClient,
        base_uri: []const u8,
        group_id: u64,
        suffix_name: []const u8,
    ) ![]u8 {
        const path = try std.fmt.allocPrint(self.alloc, "{s}{d}{s}", .{ routes.Routes.internal_groups_prefix, group_id, suffix_name });
        defer self.alloc.free(path);
        const uri = try self.joinRoute(base_uri, path);
        defer self.alloc.free(uri);

        var resp = try self.executeRequest(.{
            .method = .GET,
            .uri = uri,
        });
        defer resp.deinit(self.alloc);
        switch (resp.status) {
            200 => return try self.alloc.dupe(u8, resp.body),
            404 => return error.UnknownGroup,
            405 => return error.UnsupportedOperation,
            503 => return error.GroupLeaderUnavailable,
            else => return error.UnexpectedHttpStatus,
        }
    }

    pub fn fetchTables(
        self: *ApiHttpClient,
        base_uri: []const u8,
        prefix: ?[]const u8,
    ) !TablesResponse {
        const path = if (prefix) |pfx|
            try std.fmt.allocPrint(self.alloc, "{s}?prefix={s}", .{ routes.Routes.tables, pfx })
        else
            try self.alloc.dupe(u8, routes.Routes.tables);
        defer self.alloc.free(path);
        const uri = try self.joinRoute(base_uri, path);
        defer self.alloc.free(uri);

        var resp = try self.executeRequest(.{
            .method = .GET,
            .uri = uri,
        });
        defer resp.deinit(self.alloc);
        if (resp.status != 200) return error.UnexpectedHttpStatus;
        return .{ .body = try self.alloc.dupe(u8, resp.body) };
    }

    pub fn fetchTable(
        self: *ApiHttpClient,
        base_uri: []const u8,
        table_name: []const u8,
    ) !TablesResponse {
        const path = try std.fmt.allocPrint(self.alloc, "{s}{s}", .{ routes.Routes.tables_prefix, table_name });
        defer self.alloc.free(path);
        const uri = try self.joinRoute(base_uri, path);
        defer self.alloc.free(uri);

        var resp = try self.executeRequest(.{
            .method = .GET,
            .uri = uri,
        });
        defer resp.deinit(self.alloc);
        if (resp.status != 200) return error.UnexpectedHttpStatus;
        return .{ .body = try self.alloc.dupe(u8, resp.body) };
    }

    pub fn createTable(
        self: *ApiHttpClient,
        base_uri: []const u8,
        table_name: []const u8,
        body: []const u8,
    ) !TablesResponse {
        const path = try std.fmt.allocPrint(self.alloc, "{s}{s}", .{ routes.Routes.tables_prefix, table_name });
        defer self.alloc.free(path);
        const uri = try self.joinRoute(base_uri, path);
        defer self.alloc.free(uri);

        var resp = try self.executeRequest(.{
            .method = .POST,
            .uri = uri,
            .content_type = "application/json",
            .body = body,
        });
        defer resp.deinit(self.alloc);
        const outcome = try tableMutationOutcome(self.alloc, resp.status, resp.body);
        return .{
            .status = resp.status,
            .outcome = outcome,
            .body = try self.alloc.dupe(u8, resp.body),
        };
    }

    pub fn dropTable(
        self: *ApiHttpClient,
        base_uri: []const u8,
        table_name: []const u8,
    ) !EmptyResponse {
        const path = try std.fmt.allocPrint(self.alloc, "{s}{s}", .{ routes.Routes.tables_prefix, table_name });
        defer self.alloc.free(path);
        const uri = try self.joinRoute(base_uri, path);
        defer self.alloc.free(uri);

        var resp = try self.executeRequest(.{
            .method = .DELETE,
            .uri = uri,
        });
        defer resp.deinit(self.alloc);
        return .{
            .status = resp.status,
            .outcome = try tableMutationOutcome(self.alloc, resp.status, resp.body),
        };
    }

    pub fn updateTableSchema(
        self: *ApiHttpClient,
        base_uri: []const u8,
        table_name: []const u8,
        body: []const u8,
    ) !TablesResponse {
        const path = try std.fmt.allocPrint(self.alloc, "{s}{s}/schema", .{ routes.Routes.tables_prefix, table_name });
        defer self.alloc.free(path);
        const uri = try self.joinRoute(base_uri, path);
        defer self.alloc.free(uri);

        var resp = try self.executeRequest(.{
            .method = .PUT,
            .uri = uri,
            .content_type = "application/json",
            .body = body,
        });
        defer resp.deinit(self.alloc);
        const outcome = try tableMutationOutcome(self.alloc, resp.status, resp.body);
        return .{
            .status = resp.status,
            .outcome = outcome,
            .body = try self.alloc.dupe(u8, resp.body),
        };
    }

    pub fn fetchTableIndexes(
        self: *ApiHttpClient,
        base_uri: []const u8,
        table_name: []const u8,
    ) !TablesResponse {
        const path = try std.fmt.allocPrint(self.alloc, "{s}{s}/indexes", .{ routes.Routes.tables_prefix, table_name });
        defer self.alloc.free(path);
        const uri = try self.joinRoute(base_uri, path);
        defer self.alloc.free(uri);

        var resp = try self.executeRequest(.{
            .method = .GET,
            .uri = uri,
        });
        defer resp.deinit(self.alloc);
        if (resp.status != 200) return error.UnexpectedHttpStatus;
        return .{ .body = try self.alloc.dupe(u8, resp.body) };
    }

    pub fn fetchTableIndex(
        self: *ApiHttpClient,
        base_uri: []const u8,
        table_name: []const u8,
        index_name: []const u8,
    ) !TablesResponse {
        const path = try std.fmt.allocPrint(self.alloc, "{s}{s}/indexes/{s}", .{ routes.Routes.tables_prefix, table_name, index_name });
        defer self.alloc.free(path);
        const uri = try self.joinRoute(base_uri, path);
        defer self.alloc.free(uri);

        var resp = try self.executeRequest(.{
            .method = .GET,
            .uri = uri,
        });
        defer resp.deinit(self.alloc);
        if (resp.status != 200) return error.UnexpectedHttpStatus;
        return .{ .body = try self.alloc.dupe(u8, resp.body) };
    }

    pub fn createTableIndex(
        self: *ApiHttpClient,
        base_uri: []const u8,
        table_name: []const u8,
        index_name: []const u8,
        body: []const u8,
    ) !TablesResponse {
        const path = try std.fmt.allocPrint(self.alloc, "{s}{s}/indexes/{s}", .{ routes.Routes.tables_prefix, table_name, index_name });
        defer self.alloc.free(path);
        const uri = try self.joinRoute(base_uri, path);
        defer self.alloc.free(uri);

        var resp = try self.executeRequest(.{
            .method = .POST,
            .uri = uri,
            .content_type = "application/json",
            .body = body,
        });
        defer resp.deinit(self.alloc);
        if (resp.status != 201) {
            if (resp.status == 400) {
                const failure = record_reader.parseFromSlice(struct { @"error": []const u8 = "" }, self.alloc, resp.body, .{ .ignore_unknown_fields = true }) catch null;
                if (failure) |parsed| {
                    defer parsed.deinit();
                    if (std.mem.eql(u8, parsed.value.@"error", "MODEL_RESOURCE_LIMIT")) return error.ResourceLimitExceeded;
                }
            }
            if (resp.status == 503 and std.mem.indexOf(
                u8,
                resp.body,
                "\"error\":\"index_probe_unavailable\"",
            ) != null) return error.ProbeUnavailable;
            std.debug.print("createTableIndex unexpected status={d} uri={s} body={s}\n", .{ resp.status, uri, resp.body });
            return error.UnexpectedHttpStatus;
        }
        return .{ .body = try self.alloc.dupe(u8, resp.body) };
    }

    pub fn deleteTableIndex(
        self: *ApiHttpClient,
        base_uri: []const u8,
        table_name: []const u8,
        index_name: []const u8,
    ) !TablesResponse {
        const path = try std.fmt.allocPrint(self.alloc, "{s}{s}/indexes/{s}", .{ routes.Routes.tables_prefix, table_name, index_name });
        defer self.alloc.free(path);
        const uri = try self.joinRoute(base_uri, path);
        defer self.alloc.free(uri);

        var resp = try self.executeRequest(.{
            .method = .DELETE,
            .uri = uri,
        });
        defer resp.deinit(self.alloc);
        if (resp.status != 201) return error.UnexpectedHttpStatus;
        return .{ .body = try self.alloc.dupe(u8, resp.body) };
    }
};

const EncodedTransitionAction = struct {
    kind: enum {
        prepare_split_source,
        start_split_source,
        bootstrap_split_destination,
        catch_up_split_destination,
        finalize_split_source,
        rollback_split,
        accept_merge_receiver,
        catch_up_merge_receiver,
        finalize_merge,
        rollback_merge,
    },
    transition_id: u64,
    attempt_epoch: u64 = 0,
    source_group_id: ?u64 = null,
    destination_group_id: ?u64 = null,
    donor_group_id: ?u64 = null,
    receiver_group_id: ?u64 = null,
    allow_doc_identity_reassignment: bool = false,
    split_key: ?[]const u8 = null,
    source_range_end: ?[]const u8 = null,
    table_contract: metadata_mod.TransitionTableContract,
};

fn encodeTransitionAction(alloc: std.mem.Allocator, action: metadata_mod.TransitionAction) ![]u8 {
    switch (action) {
        .none => return error.UnsupportedOperation,
        inline else => |op| {
            if (@hasField(@TypeOf(op), "allow_doc_identity_reassignment")) {
                try op.table_contract.validateForMerge(
                    op.allow_doc_identity_reassignment,
                );
            } else {
                try op.table_contract.validateForSplit();
            }
        },
    }
    const encoded: EncodedTransitionAction = switch (action) {
        .none => unreachable,
        .prepare_split_source => |op| .{
            .kind = .prepare_split_source,
            .transition_id = op.transition_id,
            .attempt_epoch = op.attempt_epoch,
            .source_group_id = op.source_group_id,
            .destination_group_id = op.destination_group_id,
            .split_key = op.split_key,
            .source_range_end = op.source_range_end,
            .table_contract = op.table_contract,
        },
        .start_split_source => |op| .{
            .kind = .start_split_source,
            .transition_id = op.transition_id,
            .attempt_epoch = op.attempt_epoch,
            .source_group_id = op.source_group_id,
            .destination_group_id = op.destination_group_id,
            .table_contract = op.table_contract,
        },
        .bootstrap_split_destination => |op| .{
            .kind = .bootstrap_split_destination,
            .transition_id = op.transition_id,
            .attempt_epoch = op.attempt_epoch,
            .source_group_id = op.source_group_id,
            .destination_group_id = op.destination_group_id,
            .table_contract = op.table_contract,
        },
        .catch_up_split_destination => |op| .{
            .kind = .catch_up_split_destination,
            .transition_id = op.transition_id,
            .attempt_epoch = op.attempt_epoch,
            .source_group_id = op.source_group_id,
            .destination_group_id = op.destination_group_id,
            .table_contract = op.table_contract,
        },
        .finalize_split_source => |op| .{
            .kind = .finalize_split_source,
            .transition_id = op.transition_id,
            .attempt_epoch = op.attempt_epoch,
            .source_group_id = op.source_group_id,
            .destination_group_id = op.destination_group_id,
            .table_contract = op.table_contract,
        },
        .rollback_split => |op| .{
            .kind = .rollback_split,
            .transition_id = op.transition_id,
            .attempt_epoch = op.attempt_epoch,
            .source_group_id = op.source_group_id,
            .destination_group_id = op.destination_group_id,
            .table_contract = op.table_contract,
        },
        .accept_merge_receiver => |op| .{
            .kind = .accept_merge_receiver,
            .transition_id = op.transition_id,
            .donor_group_id = op.donor_group_id,
            .receiver_group_id = op.receiver_group_id,
            .allow_doc_identity_reassignment = op.allow_doc_identity_reassignment,
            .table_contract = op.table_contract,
        },
        .catch_up_merge_receiver => |op| .{
            .kind = .catch_up_merge_receiver,
            .transition_id = op.transition_id,
            .donor_group_id = op.donor_group_id,
            .receiver_group_id = op.receiver_group_id,
            .allow_doc_identity_reassignment = op.allow_doc_identity_reassignment,
            .table_contract = op.table_contract,
        },
        .finalize_merge => |op| .{
            .kind = .finalize_merge,
            .transition_id = op.transition_id,
            .donor_group_id = op.donor_group_id,
            .receiver_group_id = op.receiver_group_id,
            .allow_doc_identity_reassignment = op.allow_doc_identity_reassignment,
            .table_contract = op.table_contract,
        },
        .rollback_merge => |op| .{
            .kind = .rollback_merge,
            .transition_id = op.transition_id,
            .donor_group_id = op.donor_group_id,
            .receiver_group_id = op.receiver_group_id,
            .allow_doc_identity_reassignment = op.allow_doc_identity_reassignment,
            .table_contract = op.table_contract,
        },
    };
    return try jsonStringifyAlloc(alloc, encoded);
}

fn jsonStringifyAlloc(alloc: std.mem.Allocator, value: anytype) ![]u8 {
    return try std.fmt.allocPrint(alloc, "{f}", .{std.json.fmt(value, .{})});
}

fn dupeStringSlice(alloc: std.mem.Allocator, items: []const []const u8) ![]const []const u8 {
    if (items.len == 0) return &.{};
    const out = try alloc.alloc([]const u8, items.len);
    var initialized: usize = 0;
    errdefer {
        for (out[0..initialized]) |item| alloc.free(item);
        alloc.free(out);
    }
    for (items, 0..) |item, i| {
        out[i] = try alloc.dupe(u8, item);
        initialized += 1;
    }
    return out;
}

fn freeStringSlice(alloc: std.mem.Allocator, items: []const []const u8) void {
    for (items) |item| alloc.free(item);
    if (items.len > 0) alloc.free(items);
}

fn dupeTextIndexEstimates(
    alloc: std.mem.Allocator,
    items: []const db_mod.TextIndexEstimate,
) ![]const db_mod.TextIndexEstimate {
    if (items.len == 0) return &.{};
    const out = try alloc.alloc(db_mod.TextIndexEstimate, items.len);
    var initialized: usize = 0;
    errdefer {
        for (out[0..initialized]) |*item| item.deinit(alloc);
        alloc.free(out);
    }
    for (items, 0..) |item, i| {
        out[i] = .{
            .name = try alloc.dupe(u8, item.name),
            .doc_count = item.doc_count,
            .chunk_backed = item.chunk_backed,
            .group_chunk_parents = item.group_chunk_parents,
        };
        initialized += 1;
    }
    return out;
}

fn freeTextIndexEstimates(alloc: std.mem.Allocator, items: []const db_mod.TextIndexEstimate) void {
    for (items) |*item| item.deinit(alloc);
    if (items.len > 0) alloc.free(items);
}

fn dupeEmbeddingIndexEstimates(
    alloc: std.mem.Allocator,
    items: []const db_mod.EmbeddingIndexEstimate,
) ![]const db_mod.EmbeddingIndexEstimate {
    if (items.len == 0) return &.{};
    const out = try alloc.alloc(db_mod.EmbeddingIndexEstimate, items.len);
    var initialized: usize = 0;
    errdefer {
        for (out[0..initialized]) |*item| item.deinit(alloc);
        alloc.free(out);
    }
    for (items, 0..) |item, i| {
        out[i] = .{
            .name = try alloc.dupe(u8, item.name),
            .sparse = item.sparse,
            .doc_count = item.doc_count,
            .dims = item.dims,
            .chunk_backed = item.chunk_backed,
        };
        initialized += 1;
    }
    return out;
}

fn freeEmbeddingIndexEstimates(alloc: std.mem.Allocator, items: []const db_mod.EmbeddingIndexEstimate) void {
    for (items) |*item| item.deinit(alloc);
    if (items.len > 0) alloc.free(items);
}

fn dupeGraphIndexEstimates(
    alloc: std.mem.Allocator,
    items: []const db_mod.GraphIndexEstimate,
) ![]const db_mod.GraphIndexEstimate {
    if (items.len == 0) return &.{};
    const out = try alloc.alloc(db_mod.GraphIndexEstimate, items.len);
    var initialized: usize = 0;
    errdefer {
        for (out[0..initialized]) |*item| item.deinit(alloc);
        alloc.free(out);
    }
    for (items, 0..) |item, i| {
        out[i] = .{
            .name = try alloc.dupe(u8, item.name),
            .edge_count = item.edge_count,
            .node_count = item.node_count,
        };
        initialized += 1;
    }
    return out;
}

fn freeGraphIndexEstimates(alloc: std.mem.Allocator, items: []const db_mod.GraphIndexEstimate) void {
    for (items) |*item| item.deinit(alloc);
    if (items.len > 0) alloc.free(items);
}

fn remotePreflightError(body: []const u8) anyerror {
    if (std.mem.eql(u8, body, "InvalidQueryRequest")) return error.InvalidQueryRequest;
    if (std.mem.eql(u8, body, "UnsupportedQueryRequest")) return error.UnsupportedQueryRequest;
    if (std.mem.eql(u8, body, "InvalidArgument")) return error.InvalidArgument;
    if (std.mem.eql(u8, body, "IndexNotFound")) return error.IndexNotFound;
    if (std.mem.eql(u8, body, "TableNotFound")) return error.TableNotFound;
    if (std.mem.eql(u8, body, "UnknownGroup")) return error.UnknownGroup;
    if (std.mem.eql(u8, body, "TopologyChanged")) return error.TopologyChanged;
    if (transactions_api.isTopologyChangedConflictMessage(body)) return error.TopologyChanged;
    if (isDocIdentityNamespaceMismatchConflictMessage(body)) return error.DocIdentityNamespaceMismatch;
    return error.UnexpectedHttpStatus;
}

fn isDocIdentityNamespaceMismatchConflictMessage(body: []const u8) bool {
    return std.mem.eql(u8, body, "doc identity namespace mismatch") or
        std.mem.eql(u8, body, "DocIdentityNamespaceMismatch");
}

// Both group query encodings reach the same owner operation. Preserve
// only its explicit public capability errors across the private HTTP hop.
fn remoteGroupQueryRejection(body: []const u8) anyerror {
    return @import("query_capability_errors.zig").decode(body) orelse error.UnexpectedHttpStatus;
}

// Preserve a remote seal failure across version skew and message changes.
// Older pin-control peers send a plain-text 409 for a changed catalog.
fn backupConflict(alloc: std.mem.Allocator, body: []const u8, fallback: anyerror) anyerror {
    var conflict = ant_json.parseFromSlice(
        struct { code: []const u8 },
        alloc,
        body,
        .{ .ignore_unknown_fields = true },
    ) catch return fallback;
    defer conflict.deinit();
    const code = conflict.value.code;
    if (std.mem.eql(u8, code, "backup_seal_wal_budget_exceeded")) return error.BackupSealWalBudgetExceeded;
    if (std.mem.eql(u8, code, "backup_already_exists")) return error.BackupAlreadyExists;
    if (std.mem.eql(u8, code, "table_catalog_changed")) return error.CatalogChanged;
    if (std.mem.eql(u8, code, "backup_outcome_ambiguous")) return error.BackupOutcomeAmbiguous;
    return fallback;
}

fn remoteGroupConflictError(body: []const u8) anyerror {
    if (@import("dag_errors.zig").decode(body)) |reason| return reason;
    inline for (.{ error.SqlRelationOwnerChanged, error.SqlTemporaryRelationNotOwned, error.SqlRelationRecoveryIncomplete, error.InvalidSqlRelationPersistence }) |native_error| {
        if (std.mem.eql(u8, std.mem.trim(u8, body, " \t\r\n"), @errorName(native_error))) return native_error;
    }

    if (@import("external_transaction_errors.zig").decode(body)) |reason| return reason;
    if (@import("relational_integrity_errors.zig").decode(body)) |reason| return reason;
    if (std.mem.eql(u8, body, "DocumentArtifactPublicationFailed")) return error.DocumentArtifactPublicationFailed;
    if (std.mem.eql(u8, body, "IndexGenerationMismatch")) return error.IndexGenerationMismatch;
    if (std.mem.eql(u8, body, "DecisionConflict") or std.mem.eql(u8, body, "decision conflict")) return error.DecisionConflict;
    if (transactions_api.isTopologyChangedConflictMessage(body)) return error.TopologyChanged;
    if (std.mem.eql(u8, body, "TopologyChanged") or std.mem.eql(u8, body, "topology changed")) return error.TopologyChanged;
    if (std.mem.eql(u8, body, "IdentityReadGenerationChanged") or
        std.mem.eql(u8, body, "identity read generation changed")) return error.IdentityReadGenerationChanged;
    if (std.mem.eql(u8, body, "HierarchyCursorStale") or
        std.mem.eql(u8, body, "hierarchy cursor stale")) return error.HierarchyCursorStale;
    if (isDocIdentityNamespaceMismatchConflictMessage(body)) return error.DocIdentityNamespaceMismatch;
    if (std.mem.eql(u8, body, "repair cancelled")) return error.Canceled;
    return error.UnexpectedHttpStatus;
}

fn remoteGroupScanError(status: u16, body: []const u8) ?anyerror {
    const reported = remoteRelationalRowError(status, body);
    if (status != 401 and status != 403) return reported;
    // Preserve a matching row-policy reason, never an unrelated error body.
    const reason = reported orelse return error.Forbidden;
    return if (reason == error.InvalidRemoteResponse) error.Forbidden else reason;
}

fn remoteRelationalRowError(status: u16, body: []const u8) ?anyerror {
    const errors = @import("relational_row_errors.zig");
    const reason = errors.decode(body) orelse return null;
    return if (errors.status(reason) == status) reason else error.InvalidRemoteResponse;
}

test "relational row query remote scan preserves readiness and rejects wrong HTTP classes" {
    try std.testing.expectEqual(error.RelationalIndexNotReady, remoteRelationalRowError(409, "RelationalIndexNotReady").?);
    try std.testing.expectEqual(error.PreparedGenerationChanged, remoteRelationalRowError(409, "PreparedGenerationChanged").?);
    try std.testing.expectEqual(error.RelationalRowResultTooLarge, remoteRelationalRowError(413, "RelationalRowResultTooLarge").?);
    try std.testing.expectEqual(error.InvalidRemoteResponse, remoteRelationalRowError(200, "RelationalIndexNotReady").?);
    try std.testing.expectEqual(error.RelationalExpressionDivisionByZero, remoteRelationalRowError(400, "RelationalExpressionDivisionByZero").?);
    try std.testing.expectEqual(error.GeneratedColumnRewriteRequired, remoteRelationalRowError(409, "GeneratedColumnRewriteRequired").?);
    try std.testing.expectEqual(error.InvalidRemoteResponse, remoteRelationalRowError(500, "RelationalExpressionDivisionByZero").?);
}

test "relational row query remote transaction prepare preserves scalar validation failures" {
    const Executor = struct {
        status: u16,
        body: []const u8,
        fn execute(ptr: *anyopaque, alloc: std.mem.Allocator, _: http_common.HttpRequest) anyerror!http_common.HttpResponse {
            const self: *@This() = @ptrCast(@alignCast(ptr));
            return .{ .status = self.status, .body = try alloc.dupe(u8, self.body) };
        }
    };
    var executor: Executor = .{ .status = 400, .body = "" };
    var client = ApiHttpClient.init(std.testing.allocator, .{ .ptr = &executor, .vtable = &.{ .execute = Executor.execute } });
    inline for (@typeInfo(@import("antfly_local_sources").schema_relational_expression_errors.Error).error_set.error_names.?) |field| {
        const reason = @field(@import("antfly_local_sources").schema_relational_expression_errors.Error, field);
        executor.status = @import("relational_row_errors.zig").status(reason);
        executor.body = field;
        try std.testing.expectError(reason, client.fetchGroupTxnPrepare("http://127.0.0.1:1", 7, "rows", "{}"));
    }
    inline for (@typeInfo(@import("relational_row_errors.zig").PolicyError).error_set.error_names.?) |field| {
        const reason = @field(@import("relational_row_errors.zig").PolicyError, field);
        executor.status = @import("relational_row_errors.zig").status(reason);
        executor.body = field;
        try std.testing.expectError(reason, client.fetchGroupTxnPrepare("http://127.0.0.1:1", 7, "rows", "{}"));
    }
    executor.status = 500;
    executor.body = "storage read temporarily unavailable";
    try std.testing.expectError(error.UnexpectedHttpStatus, client.fetchGroupTxnPrepare("http://127.0.0.1:1", 7, "rows", "{}"));
    executor.status = 503;
    try std.testing.expectError(error.StorageReadTemporarilyUnavailable, client.fetchGroupTxnPrepare("http://127.0.0.1:1", 7, "rows", "{}"));
    executor.status = 500;
    executor.body = "RelationalExpressionOverflow";
    try std.testing.expectError(error.InvalidRemoteResponse, client.fetchGroupTxnPrepare("http://127.0.0.1:1", 7, "rows", "{}"));
}

fn remoteGraphEdgesError(body: []const u8) anyerror {
    const message = std.mem.trim(u8, body, " \t\r\n");
    if (std.mem.eql(u8, message, "graph explored edges budget exceeded"))
        return error.GraphExploredEdgesBudgetExceeded;
    if (std.mem.eql(u8, message, "graph explored edge bytes budget exceeded"))
        return error.GraphExploredEdgeBytesBudgetExceeded;
    return error.UnexpectedHttpStatus;
}

fn remotePublicBatchError(alloc: std.mem.Allocator, status: u16, body: []const u8) anyerror {
    const message = std.mem.trim(u8, body, " \t\r\n");
    const classified = struct {
        code: []const u8,
        retryable: bool,
        status: ?[]const u8 = null,
        transaction_id: ?[]const u8 = null,
    };
    if ((status == 403 or status == 503) and message.len > 0 and message.len <= 1024 and message[0] == '{') {
        if (record_reader.parseFromSlice(classified, alloc, message, .{ .ignore_unknown_fields = true })) |parsed| {
            defer parsed.deinit();
            // An ID or a non-abort receipt conflicts with definite rejection.
            // Never turn it into an invitation to replay a stateless batch.
            if (parsed.value.transaction_id != null) return error.CommitDecisionUnknown;
            if (parsed.value.status) |state| {
                if (!std.mem.eql(u8, state, "aborted")) return error.CommitDecisionUnknown;
            }
            if (status == 403 and !parsed.value.retryable and std.mem.eql(u8, parsed.value.code, "row_policy_denied"))
                return error.TransactionPrepareAbortedRowPolicyDenied;
            if (status == 503 and parsed.value.retryable and std.mem.eql(u8, parsed.value.code, "transaction_precommit_aborted"))
                return error.TransactionPrepareAbortedUnavailable;
            if (status == 503 and parsed.value.retryable and parsed.value.status == null) {
                if (std.mem.eql(u8, parsed.value.code, "transaction_precommit_read_unavailable")) return error.PreDecisionReadUnavailable;
                if (std.mem.eql(u8, parsed.value.code, "constraint_activation_pending")) return error.ConstraintActivationPending;
            }
        } else |_| {}
    }
    switch (status) {
        403 => return error.Forbidden,
        409 => {
            // Preserve terminal constraint identity across a public HTTP hop;
            // these failures must never become generic retryable conflicts.
            if (message.len != 0 and message[0] == '{') {
                const Problem = struct { @"error": ?[]const u8 = null, code: ?[]const u8 = null };
                if (record_reader.parseFromSlice(Problem, alloc, message, .{ .ignore_unknown_fields = true })) |parsed| {
                    defer parsed.deinit();
                    // Only the original key holder can reconcile this result.
                    // A retryable flag never licenses a fresh transaction here.
                    if (std.mem.eql(u8, parsed.value.code orelse "", "transaction_outcome_unknown"))
                        return error.CommitDecisionUnknown;
                    if (parsed.value.@"error") |name| {
                        inline for (.{ error.UniqueConstraintViolation, error.ForeignKeyParentMissing, error.ForeignKeyReferenced }) |constraint| {
                            if (std.mem.eql(u8, name, @errorName(constraint))) return constraint;
                        }
                    }
                } else |_| {}
            }
            if (std.mem.eql(u8, message, "batch transaction conflicted")) return error.Conflict;
            if (std.mem.eql(u8, message, "write outcome unknown")) return error.RaftBatchWriteOutcomeUnknown;
            if (std.mem.eql(u8, message, "standby is read-only")) return error.HAReadOnlyStandby;
            if (std.mem.eql(u8, message, "promoted standby requires primary open")) {
                return error.HAPromotedStandbyRequiresPrimaryOpen;
            }
            if (std.mem.eql(u8, message, "fenced primary rejects writes")) return error.HAFencedPrimary;
            return remoteGroupConflictError(message);
        },
        503 => {
            if (std.mem.eql(u8, message, "write unavailable")) return error.CommitDecisionUnknown;
            if (std.mem.eql(u8, message, "doc identity unavailable")) return error.DocIdentityUnavailable;
            if (std.mem.eql(u8, message, "maintenance routes unavailable on query-only runtime")) {
                return error.Unavailable;
            }
            return error.UnexpectedHttpStatus;
        },
        500 => {
            if (std.mem.startsWith(u8, message, "transaction outcome is unknown")) {
                return error.CommitDecisionUnknown;
            }
            return error.UnexpectedHttpStatus;
        },
        else => return error.UnexpectedHttpStatus,
    }
}

fn remoteStorageReadUnavailableError(body: []const u8) anyerror {
    if (std.mem.eql(u8, body, "temporarily unavailable")) return error.StorageReadTemporarilyUnavailable;
    if (std.mem.eql(u8, body, "EnrichmentRetryInProgress")) return error.EnrichmentRetryInProgress;
    if (std.mem.eql(u8, body, "CapacityUnavailable")) return error.CapacityUnavailable;
    if (std.mem.eql(u8, body, "IndexRebuilding")) return error.IndexRebuilding;
    if (std.mem.eql(u8, body, "MetricNotReady")) return error.MetricNotReady;
    if (std.mem.eql(u8, body, "MetricStale")) return error.MetricStale;
    if (std.mem.eql(u8, body, "IncompletePublishedSnapshot")) return error.IncompletePublishedSnapshot;
    if (std.mem.eql(u8, body, "group leader unavailable")) return error.GroupLeaderUnavailable;
    if (std.mem.eql(u8, body, "ReadIndexTimeout")) return error.ReadIndexTimeout;
    if (std.mem.eql(u8, body, "GenerationTransitionActive")) return error.GenerationTransitionActive;
    if (std.mem.eql(u8, body, "storage read temporarily unavailable")) {
        return error.StorageReadTemporarilyUnavailable;
    }
    return error.UnexpectedHttpStatus;
}

pub const document_policy_header = "X-Antfly-Document-Policy";
pub const document_policy_ack = "X-Antfly-Document-Policy-Applied";
const privacy_ack_header = "X-Antfly-Privacy-Fence";
pub const context_audience_ack_header = "X-Antfly-Context-Audience";

pub fn contextAudienceDigest(a: std.mem.Allocator, audience: db_mod.types.RecordedContextAudience) ![64]u8 {
    const encoded = try std.json.Stringify.valueAlloc(a, audience, .{});
    defer a.free(encoded);
    var hash: [32]u8 = undefined;
    std.crypto.hash.sha2.Sha256.hash(encoded, &hash, .{});
    return std.fmt.bytesToHex(hash, .lower);
}

pub fn contextAudienceDigestFromBody(a: std.mem.Allocator, body: []const u8) !?[64]u8 {
    const field = db_mod.types.RecordedContextAudience.wire_field;
    if (std.mem.indexOf(u8, body, field) == null and std.mem.indexOfScalar(u8, body, '\\') == null) return null;
    var parsed = try ant_json.parseFromSlice(ant_json.Value, a, body, .{});
    defer parsed.deinit();
    if (parsed.value != .object) return null;
    const query = parsed.value.object.get("query_request") orelse parsed.value;
    if (query != .object) return null;
    const value = query.object.get(field) orelse return null;
    var audience = try record_reader.parseFromValue(db_mod.types.RecordedContextAudience, a, value, .{});
    defer audience.deinit();
    try audience.value.validate();
    return try contextAudienceDigest(a, audience.value);
}

fn requireQueryScopeAcks(a: std.mem.Allocator, resp: http_common.HttpResponse, body: []const u8) !void {
    try requirePrivacyAck(resp, try privacyVersionFromBody(a, body));
    const expected = (try contextAudienceDigestFromBody(a, body)) orelse return;
    const actual = resp.header(context_audience_ack_header) orelse return error.StorageReadTemporarilyUnavailable;
    if (!std.mem.eql(u8, actual, &expected)) return error.StorageReadTemporarilyUnavailable;
}

pub fn privacyVersionFromBody(a: std.mem.Allocator, body: ?[]const u8) !?[64]u8 {
    const bytes = body orelse return null;
    if (bytes.len == 0) return null;
    var parsed = try ant_json.parseFromSlice(ant_json.Value, a, bytes, .{});
    defer parsed.deinit();
    if (parsed.value != .object) return null;
    const envelope = parsed.value.object.get("query_request") orelse parsed.value;
    if (envelope != .object) return null;
    const value = parsed.value.object.get("_privacy_policy_version") orelse envelope.object.get("_privacy_policy_version") orelse return null;
    if (value != .string) return error.InvalidResponse;
    if (std.mem.eql(u8, value.string, "none")) return null;
    if (value.string.len != 64) return error.InvalidResponse;
    return value.string[0..64].*;
}

fn requirePrivacyAck(response: anytype, expected: ?[64]u8) !void {
    const version = expected orelse return;
    if (std.mem.allEqual(u8, &version, 0)) return;
    for (response.headers) |header| {
        if (std.ascii.eqlIgnoreCase(header.name, privacy_ack_header) and std.mem.eql(u8, header.value, &version)) return;
    }
    return error.StorageReadTemporarilyUnavailable;
}

fn parseIdentityReadGenerationHeader(resp: http_common.HttpResponse) !?u64 {
    const value = resp.header(query_response.QueryResponse.identity_read_generation_header) orelse return null;
    return std.fmt.parseUnsigned(u64, value, 10) catch error.InvalidRemoteResponse;
}

fn backupUnavailable(alloc: std.mem.Allocator, body: []const u8) anyerror {
    var unavailable = ant_json.parseFromSlice(
        struct { code: []const u8 },
        alloc,
        body,
        .{ .ignore_unknown_fields = true },
    ) catch return error.UnexpectedHttpStatus;
    defer unavailable.deinit();
    const code = unavailable.value.code;
    if (std.mem.eql(u8, code, "metadata_leader_unavailable")) return error.NotLeader;
    if (std.mem.eql(u8, code, "metadata_capability_unavailable")) return error.MetadataCapabilityUnavailable;
    if (std.mem.eql(u8, code, "backup_decoder_unavailable")) return error.BackupDecoderUnavailable;
    return error.UnexpectedHttpStatus;
}

fn isRetryableMetadataLeaderResponse(resp: http_common.HttpResponse) bool {
    if (resp.status != 503) return false;
    for (resp.headers) |header| {
        if (std.ascii.eqlIgnoreCase(header.name, http_common.metadata_not_leader_header) and
            std.ascii.eqlIgnoreCase(header.value, http_common.metadata_not_leader_value))
        {
            return true;
        }
    }
    return false;
}

test "backup preparation reports missing decoders without replaying the POST" {
    const Executor = struct {
        attempts: usize = 0,
        fn execute(ptr: *anyopaque, allocator: std.mem.Allocator, _: http_common.HttpRequest) !http_common.HttpResponse {
            const self: *@This() = @ptrCast(@alignCast(ptr));
            self.attempts += 1;
            return @import("http_route_helpers.zig").textResponseWithHeaders(allocator, 503, @import("backups.zig").backup_decoder_unavailable_body, &.{});
        }
    };
    var executor: Executor = .{};
    var client = ApiHttpClient.init(std.testing.allocator, .{ .ptr = &executor, .vtable = &.{ .execute = Executor.execute } });
    const endpoints = [_][]const u8{ "http://one:8080", "http://two:8080" };
    try std.testing.expectError(error.BackupDecoderUnavailable, client.fetchBackupTable(endpoints[0], "docs", "{}"));
    try std.testing.expectError(error.BackupDecoderUnavailable, client.fetchClusterBackup(endpoints[0], "{}"));
    try std.testing.expectError(error.BackupDecoderUnavailable, client.fetchClusterBackupFromEndpoints(&endpoints, "{}"));
    try std.testing.expectEqual(@as(usize, 3), executor.attempts);
}

test "routed batch caps forwarding and catalog headers by the remaining transport budget" {
    const Executor = struct {
        calls: usize = 0,
        fn execute(ptr: *anyopaque, allocator: std.mem.Allocator, req: http_common.HttpRequest) !http_common.HttpResponse {
            const self: *@This() = @ptrCast(@alignCast(ptr));
            self.calls += 1;
            try std.testing.expectEqualStrings("37", req.header(internal_batch_forwarding.remaining_ms_header).?);
            try std.testing.expectEqualStrings("37", req.header(route_metadata_api.catalog_route_deadline_ms_header).?);
            return @import("http_route_helpers.zig").textResponseWithHeaders(allocator, 201, "{}", &.{
                .{ .name = route_metadata_api.catalog_route_fence_ack_header, .value = route_metadata_api.catalog_route_fence_ack_value },
            });
        }
    };
    const alloc = std.testing.allocator;
    var executor: Executor = .{};
    var client = ApiHttpClient.init(alloc, .{ .ptr = &executor, .vtable = &.{ .execute = Executor.execute } });
    var hop: internal_batch_forwarding.Context = .{ .remaining_ms = 1000, .forwards_remaining = 1, .campaign_allowed = false };
    const uri = "http://node:8080";
    try std.testing.expectError(error.DeadlineExceeded, client.fetchGroupBatchWithForwarding(uri, 7, "docs", "{}", 0, hop, null, "{}"));
    var bounded = try client.fetchGroupBatchWithForwarding(uri, 7, "docs", "{}", 37, hop, null, "{}");
    defer bounded.deinit(alloc);
    hop.remaining_ms = 37;
    var shorter = try client.fetchGroupBatchWithForwarding(uri, 7, "docs", "{}", 1000, hop, null, "{}");
    defer shorter.deinit(alloc);
    hop.remaining_ms = 0;
    try std.testing.expectError(error.DeadlineExceeded, client.fetchGroupBatchWithForwarding(uri, 7, "docs", "{}", 1000, hop, null, "{}"));
    try std.testing.expectEqual(@as(usize, 2), executor.calls);
}

test "retained quota client preserves certified rejection and committed pending" {
    const alloc = std.testing.allocator;
    const Executor = struct {
        certified: bool = true,
        pending: bool = false,
        fn execute(ptr: *anyopaque, allocator: std.mem.Allocator, _: http_common.HttpRequest) !http_common.HttpResponse {
            const self: *@This() = @ptrCast(@alignCast(ptr));
            if (self.pending) return @import("http_route_helpers.zig").textResponseWithHeaders(allocator, 202, "committed_visibility_pending", &.{
                .{ .name = internal_batch_forwarding.outcome_header, .value = internal_batch_forwarding.outcome_committed_visibility_pending_v1 },
            });
            return @import("http_route_helpers.zig").textResponseWithHeaders(allocator, 429, "RetainedEffectsFull", if (self.certified) &.{
                .{ .name = internal_batch_forwarding.outcome_header, .value = internal_batch_forwarding.outcome_not_proposed_v1 },
                .{ .name = txn_contract.pre_decision_outcome_header, .value = txn_contract.pre_decision_not_proposed_v1 },
                .{ .name = "Retry-After", .value = "1" },
            } else &.{});
        }
    };
    var executor: Executor = .{};
    var client = ApiHttpClient.init(alloc, .{ .ptr = &executor, .vtable = &.{ .execute = Executor.execute } });
    const forwarding: internal_batch_forwarding.Context = .{ .remaining_ms = 1000, .forwards_remaining = 1, .campaign_allowed = false };
    try std.testing.expectError(error.RetainedEffectsFull, client.fetchGroupBatchWithForwarding("http://node:8080", 7, "docs", "{}", 1000, forwarding, null, null));
    try std.testing.expectError(error.RetainedEffectsFull, client.fetchGroupTxnPrepare("http://node:8080", 7, "docs", "{}"));
    try std.testing.expectError(error.RetainedEffectsFull, client.fetchGroupTxnBegin("http://node:8080", 7, "docs", "{}"));
    executor.certified = false;
    try std.testing.expectError(error.RaftBatchWriteOutcomeUnknown, client.fetchGroupBatchWithForwarding("http://node:8080", 7, "docs", "{}", 1000, forwarding, null, null));
    try std.testing.expectError(error.UnexpectedHttpStatus, client.fetchGroupTxnPrepare("http://node:8080", 7, "docs", "{}"));
    executor.pending = true;
    try std.testing.expectError(error.EnrichmentRetryInProgress, client.fetchGroupBatchWithForwarding("http://node:8080", 7, "docs", "{}", 1000, forwarding, null, null));
    try std.testing.expectError(error.CommitVisibilityNotSatisfied, client.fetchGroupTxnResolve("http://node:8080", 7, "docs", "{}"));
}

test "online merge catalog rejection requires a not-proposed receipt before cancellation" {
    const alloc = std.testing.allocator;
    const Executor = struct {
        certified: bool = false,
        fn execute(ptr: *anyopaque, allocator: std.mem.Allocator, _: http_common.HttpRequest) !http_common.HttpResponse {
            const self: *@This() = @ptrCast(@alignCast(ptr));
            return @import("http_route_helpers.zig").textResponseWithHeaders(allocator, 409, "OnlineMergeArtifactCatalogUncoordinated", if (self.certified) &.{.{
                .name = internal_batch_forwarding.outcome_header,
                .value = internal_batch_forwarding.outcome_not_proposed_v1,
            }} else &.{});
        }
    };
    var executor: Executor = .{};
    var client = ApiHttpClient.init(alloc, .{ .ptr = &executor, .vtable = &.{ .execute = Executor.execute } });
    const forwarding: internal_batch_forwarding.Context = .{ .remaining_ms = 1000, .forwards_remaining = 1, .campaign_allowed = false };
    try std.testing.expectError(error.RaftBatchWriteOutcomeUnknown, client.fetchGroupBatchWithForwarding("http://node:8080", 7, "docs", "{}", 1000, forwarding, null, null));
    executor.certified = true;
    try std.testing.expectError(error.OnlineMergeArtifactCatalogUncoordinated, client.fetchGroupBatchWithForwarding("http://node:8080", 7, "docs", "{}", 1000, forwarding, null, null));
}

test "identified forwarding escapes a literal table and requires one acknowledged claim independent of intent" {
    const alloc = std.testing.allocator;
    const hop = internal_batch_forwarding;
    const mutation = hop.mutation;
    const secret = "identified-batch-forwarding-test-secret";
    const body = "{\"deletes\":[\"x\"]}";
    const reply = "{\"deleted\":1}";
    const fence = "{\"table_id\":17}";
    const forwarding: hop.Context = .{ .remaining_ms = 1000, .forwards_remaining = 1, .campaign_allowed = false, .previous_node_id = 2 };
    const Executor = struct {
        const Mode = enum { applied, reserved, missing, malformed, duplicate, ambiguous, missing_ack, duplicate_ack, intent_conflict, version_conflict, ambiguous_conflict };
        intent: mutation.Intent,
        mode: Mode,
        calls: usize = 0,

        fn execute(ptr: *anyopaque, allocator: std.mem.Allocator, req: http_common.HttpRequest) !http_common.HttpResponse {
            const self: *@This() = @ptrCast(@alignCast(ptr));
            try std.testing.expectEqualStrings("http://node:8080/internal/v1/groups/7/tables/path%2Ftable%2520%23/batch-identified-v2", req.uri);
            try std.testing.expectEqualStrings(body, req.body);
            try internal_service_auth.verifyToken(allocator, req.header(internal_service_auth.header_name).?, .{ .secret = secret, .issuer = "identified-test" }, @intCast(@divFloor(platform_time.realtimeNs(), std.time.ns_per_s)));
            try std.testing.expectEqualDeep(forwarding, (try hop.parse(req)).?);
            try std.testing.expectEqualStrings(fence, req.header(route_metadata_api.catalog_route_fence_header).?);
            try std.testing.expectEqualStrings("0000000000000000000000000000002a", req.header(hop.request_id_header).?);
            try std.testing.expectEqualStrings(@tagName(self.intent), req.header(hop.intent_header).?);
            try std.testing.expect(req.header(hop.request_scope_header) == null);
            self.calls += 1;

            const Header = @typeInfo(@typeInfo(@TypeOf(http_route_helpers.jsonWithHeadersResponse)).@"fn".param_types[3].?).pointer.child;
            const ack: Header = .{ .name = route_metadata_api.catalog_route_fence_ack_header, .value = route_metadata_api.catalog_route_fence_ack_value };
            const applied: Header = .{ .name = hop.claim_header, .value = "ordinary_applied" };
            const reserved: Header = .{ .name = hop.claim_header, .value = "graph_reserved" };
            const conflict = self.mode == .intent_conflict or self.mode == .version_conflict or self.mode == .ambiguous_conflict;
            const status: u16 = if (conflict) 409 else 201;
            const payload = if (conflict) (if (self.mode == .intent_conflict) "IntentConflict" else "VersionConflict") else reply;
            return http_route_helpers.jsonWithHeadersResponse(allocator, status, payload, switch (self.mode) {
                .intent_conflict, .version_conflict => &.{},
                .ambiguous_conflict => &.{.{ .name = hop.outcome_header, .value = hop.outcome_unknown_v1 }},
                .applied => &.{ ack, applied },
                .reserved => &.{ ack, reserved },
                .missing => &.{ack},
                .malformed => &.{ ack, .{ .name = hop.claim_header, .value = "rows" } },
                .duplicate => &.{ ack, applied, reserved },
                .ambiguous => &.{ ack, applied, .{ .name = hop.outcome_header, .value = hop.outcome_unknown_v1 } },
                .missing_ack => &.{reserved},
                .duplicate_ack => &.{ ack, ack, reserved },
            });
        }
    };
    for ([_]mutation.Intent{ .rows, .reserve_graph }) |intent| {
        for (std.enums.values(Executor.Mode)) |mode| {
            var executor: Executor = .{ .intent = intent, .mode = mode };
            var client = ApiHttpClient.init(alloc, .{ .ptr = &executor, .vtable = &.{ .execute = Executor.execute } });
            _ = client.withInternalServiceAuth(secret, "identified-test");
            var submission: mutation.Submission = .{ .id = 42, .intent = intent };
            const result = client.fetchGroupBatchWithIdentity("http://node:8080", 7, "path/table%20#", body, 1000, forwarding, null, fence, .{ .id = submission.id, .submission = &submission });
            switch (mode) {
                .applied, .reserved => {
                    var response = try result;
                    defer response.deinit(alloc);
                    try std.testing.expectEqualStrings(reply, response.body);
                    try std.testing.expectEqual(if (mode == .applied) mutation.Claim.ordinary_applied else mutation.Claim.graph_reserved, try submission.completed());
                },
                else => {
                    const expected: anyerror = switch (mode) {
                        .intent_conflict => error.IntentConflict,
                        .version_conflict => error.VersionConflict,
                        else => error.RaftBatchWriteOutcomeUnknown,
                    };
                    try std.testing.expectError(expected, result);
                    try std.testing.expect(submission.result == null);
                },
            }
            try std.testing.expectEqual(@as(usize, 1), executor.calls);
        }
    }
}

test "unrecognized routing responses never authorize a second identified proposal" {
    const alloc = std.testing.allocator;
    const Executor = struct {
        outcome: ?[]const u8 = null,
        fn execute(ptr: *anyopaque, allocator: std.mem.Allocator, _: http_common.HttpRequest) !http_common.HttpResponse {
            const self: *@This() = @ptrCast(@alignCast(ptr));
            return @import("http_route_helpers.zig").textResponseWithHeaders(allocator, 409, "unrecognized route", if (self.outcome) |outcome| &.{.{
                .name = internal_batch_forwarding.outcome_header,
                .value = outcome,
            }} else &.{});
        }
    };
    var executor: Executor = .{};
    var client = ApiHttpClient.init(alloc, .{ .ptr = &executor, .vtable = &.{ .execute = Executor.execute } });
    const forwarding: internal_batch_forwarding.Context = .{ .remaining_ms = 1000, .forwards_remaining = 1, .campaign_allowed = false };
    const uri = "http://node:8080";
    try std.testing.expectError(error.RaftBatchWriteOutcomeUnknown, client.fetchGroupBatchForwarded(uri, 7, "docs", "{}", 1000, forwarding, null, "{}", 42));
    executor.outcome = internal_batch_forwarding.outcome_unknown_v1;
    try std.testing.expectError(error.RaftBatchWriteOutcomeUnknown, client.fetchGroupBatchForwarded(uri, 7, "docs", "{}", 1000, forwarding, null, "{}", 42));
    executor.outcome = internal_batch_forwarding.outcome_not_proposed_v1;
    try std.testing.expectError(error.RaftBatchWriteOutcomeUnknown, client.fetchGroupBatchWithForwarding(uri, 7, "docs", "{}", 1000, forwarding, null, "{}"));
    try std.testing.expectError(error.RaftBatchWriteOutcomeUnknown, client.fetchGroupBatchForwarded(uri, 7, "docs", "{}", 1000, forwarding, null, "{}", 42));
}

fn hasTxnNonAdmissionProof(resp: http_common.HttpResponse) bool {
    if (resp.header(txn_contract.prepare_conflict_header) != null) return false;
    const outcome = (resp.singleHeader(txn_contract.pre_decision_outcome_header) catch return false) orelse return false;
    return std.mem.eql(u8, outcome, txn_contract.pre_decision_not_proposed_v1);
}

fn isRetainedPreDecisionPressure(resp: http_common.HttpResponse) bool {
    if (resp.status != 429 or !std.mem.eql(u8, std.mem.trim(u8, resp.body, " \t\r\n"), "RetainedEffectsFull")) return false;
    return hasTxnNonAdmissionProof(resp);
}

fn isTxnPreDecisionNotProposedResponse(resp: http_common.HttpResponse) bool {
    if (resp.status != 404 and resp.status != 503 and resp.status != 504) return false;
    return hasTxnNonAdmissionProof(resp);
}

fn remoteGroupTxnPrepareRejection(resp: http_common.HttpResponse) anyerror {
    if (resp.header(txn_contract.pre_decision_outcome_header) != null) return error.UnexpectedHttpStatus;
    const detail = resp.singleHeader(txn_contract.prepare_conflict_header) catch return error.UnexpectedHttpStatus;
    if (detail) |value| {
        if (!std.mem.eql(u8, resp.body, txn_contract.prepare_conflict_body) or
            !std.mem.eql(u8, value, txn_contract.prepare_version_conflict_v1)) return error.UnexpectedHttpStatus;
        return error.VersionConflict;
    }
    return remoteGroupTxnPrepareConflictError(resp.body);
}

fn remoteGroupTxnPrepareConflictError(body: []const u8) anyerror {
    if (@import("dag_errors.zig").decode(body)) |err| return err;
    if (@import("external_transaction_errors.zig").decode(body)) |reason| return reason;
    if (@import("relational_integrity_errors.zig").decode(body)) |err| return err;
    if (isDocIdentityNamespaceMismatchConflictMessage(body)) return error.DocIdentityNamespaceMismatch;
    if (transactions_api.isTopologyChangedConflictMessage(body)) return error.TopologyChanged;
    if (std.mem.eql(u8, body, "TopologyChanged")) return error.TopologyChanged;
    if (std.mem.eql(u8, body, txn_contract.prepare_conflict_body)) return error.IntentConflict;
    return error.UnexpectedHttpStatus;
}

test "internal transaction prepare requires unambiguous conflict and non-admission evidence" {
    const conflict: http_common.Header = .{
        .name = @constCast(txn_contract.prepare_conflict_header),
        .value = @constCast(txn_contract.prepare_version_conflict_v1),
    };
    var headers = [_]http_common.Header{ conflict, conflict };
    var resp: http_common.HttpResponse = .{ .status = 409, .body = @constCast(txn_contract.prepare_conflict_body) };
    try std.testing.expectEqual(error.IntentConflict, remoteGroupTxnPrepareRejection(resp));
    resp.headers = headers[0..1];
    try std.testing.expectEqual(error.VersionConflict, remoteGroupTxnPrepareRejection(resp));
    resp.headers = &headers;
    try std.testing.expectEqual(error.UnexpectedHttpStatus, remoteGroupTxnPrepareRejection(resp));
    resp.headers = headers[0..1];
    resp.body = @constCast("topology changed");
    try std.testing.expectEqual(error.UnexpectedHttpStatus, remoteGroupTxnPrepareRejection(resp));
    resp.body = @constCast(txn_contract.prepare_conflict_body);
    headers[0].value = @constCast("unknown");
    try std.testing.expectEqual(error.UnexpectedHttpStatus, remoteGroupTxnPrepareRejection(resp));

    const proof: http_common.Header = .{
        .name = @constCast(txn_contract.pre_decision_outcome_header),
        .value = @constCast(txn_contract.pre_decision_not_proposed_v1),
    };
    headers = .{ proof, conflict };
    resp.headers = &headers;
    try std.testing.expectEqual(error.UnexpectedHttpStatus, remoteGroupTxnPrepareRejection(resp));
    resp.status = 503;
    try std.testing.expect(!isTxnPreDecisionNotProposedResponse(resp));
    headers = .{ proof, proof };
    resp.headers = headers[0..1];
    try std.testing.expect(isTxnPreDecisionNotProposedResponse(resp));
    resp.headers = &headers;
    try std.testing.expect(!isTxnPreDecisionNotProposedResponse(resp));
    resp.status = 429;
    resp.body = @constCast("RetainedEffectsFull");
    try std.testing.expect(!isRetainedPreDecisionPressure(resp));
    resp.headers = headers[0..1];
    try std.testing.expect(isRetainedPreDecisionPressure(resp));
}

fn remoteGroupTxnResolveConflictError(body: []const u8) anyerror {
    if (@import("external_transaction_errors.zig").decode(body)) |reason| return reason;
    if (std.mem.eql(u8, body, "decision not proposed")) return error.DecisionNotProposed;
    if (isDocIdentityNamespaceMismatchConflictMessage(body)) return error.DocIdentityNamespaceMismatch;
    if (std.mem.eql(u8, body, "topology changed") or std.mem.eql(u8, body, "TopologyChanged")) return error.TopologyChanged;
    if (std.mem.eql(u8, body, "decision conflict")) return error.DecisionConflict;
    return error.UnexpectedHttpStatus;
}

pub fn expectGroupArtifactRepairRunMapsCancelUnavailableForTest() !void {
    const RepairExecutor = struct {
        fn executor(self: *@This()) http_common.RequestExecutor {
            return .{
                .ptr = self,
                .vtable = &.{
                    .execute = execute,
                },
            };
        }

        fn execute(_: *anyopaque, alloc: std.mem.Allocator, req: http_common.HttpRequest) anyerror!http_common.HttpResponse {
            try std.testing.expectEqual(http_common.Method.POST, req.method);
            try std.testing.expect(std.mem.endsWith(u8, req.uri, "/internal/v1/groups/7/tables/docs/repair/run"));
            try std.testing.expectEqualStrings("application/json", req.content_type.?);
            try std.testing.expectEqualStrings("{\"target\":\"index\"}", req.body);
            return .{
                .status = 503,
                .body = try alloc.dupe(u8, "repair cancel unavailable"),
            };
        }
    };

    var executor = RepairExecutor{};
    var client = ApiHttpClient.init(std.testing.allocator, executor.executor());
    try std.testing.expectError(
        error.RepairCancelUnavailable,
        client.fetchGroupArtifactRepairRun("http://127.0.0.1:1", 7, "docs", "{\"target\":\"index\"}"),
    );
}

pub fn expectStatementParticipantBusyForTest() !void {
    const Busy = struct {
        body: []const u8 = ApiHttpClient.statement_participant_busy,

        fn execute(ptr: *anyopaque, alloc: std.mem.Allocator, _: http_common.HttpRequest) anyerror!http_common.HttpResponse {
            const self: *@This() = @ptrCast(@alignCast(ptr));
            return .{ .status = 503, .body = try alloc.dupe(u8, self.body) };
        }
    };
    var busy = Busy{};
    var client = ApiHttpClient.init(std.testing.allocator, .{ .ptr = &busy, .vtable = &.{ .execute = Busy.execute } });
    const uri = "http://127.0.0.1:7777";
    try std.testing.expectError(error.ReadUnavailable, client.fetchGroupTxnControl(uri, 7, "docs", "{}", 250, .participant));
    try std.testing.expectError(error.GroupLeaderUnavailable, client.fetchGroupTxnControl(uri, 7, "docs", "{}", 250, .status));
    try std.testing.expectError(error.GroupLeaderUnavailable, client.fetchGroupTxnControl(uri, 7, "docs", "{}", 250, .install));
    busy.body = ApiHttpClient.statement_install_busy;
    try std.testing.expectError(error.StorageBusy, client.fetchGroupTxnControl(uri, 7, "docs", "{}", 250, .install));
    try std.testing.expectError(error.StorageBusy, client.fetchGroupTxnControl(uri, 7, "docs", "{}", 250, .merge_page));
    try std.testing.expectError(error.GroupLeaderUnavailable, client.fetchGroupTxnControl(uri, 7, "docs", "{}", 250, .participant));
    try std.testing.expectError(error.GroupLeaderUnavailable, client.fetchGroupTxnControl(uri, 7, "docs", "{}", 250, .status));
    busy.body = ApiHttpClient.statement_prefix_changed;
    try std.testing.expectError(error.PrefixChanged, client.fetchGroupTxnControl(uri, 7, "docs", "{}", 250, .install));
    try std.testing.expectError(error.PrefixChanged, client.fetchGroupTxnControl(uri, 7, "docs", "{}", 250, .merge_page));
    try std.testing.expectError(error.GroupLeaderUnavailable, client.fetchGroupTxnControl(uri, 7, "docs", "{}", 250, .participant));
    for ([_]anyerror{ error.InvalidTimelinePosition, error.CatalogRoutingSnapshotTimeout, error.RaftApplyWriterUnavailable }) |cause| {
        busy.body = ApiHttpClient.statementInstallDeferral(cause).?;
        const expected = if (cause == error.InvalidTimelinePosition) error.PrefixChanged else error.StorageBusy;
        try std.testing.expectError(expected, client.fetchGroupTxnControl(uri, 7, "docs", "{}", 250, .install));
        try std.testing.expectError(expected, client.fetchGroupTxnControl(uri, 7, "docs", "{}", 250, .merge_page));
        try std.testing.expectEqualStrings(busy.body, ApiHttpClient.statementInstallDeferral(expected).?);
        try std.testing.expectError(error.GroupLeaderUnavailable, client.fetchGroupTxnControl(uri, 7, "docs", "{}", 250, .participant));
    }
    for ([_]anyerror{ error.GroupLeaderUnavailable, error.InvalidMergePage, error.NotLeader, error.ConnectionRefused, error.InvalidTimelineOwner }) |cause| {
        try std.testing.expect(ApiHttpClient.statementInstallDeferral(cause) == null);
    }
    busy.body = "statement participant unavailable";
    try std.testing.expectError(error.GroupLeaderUnavailable, client.fetchGroupTxnControl(uri, 7, "docs", "{}", 250, .participant));
}

// Shared control tests belong to the consumer root, even when the physical
// implementation imports these contracts to implement its own operations.
pub const consumer_tests = consumerTests();
fn consumerTests() type {
    if (!@import("builtin").is_test) return struct {};
    const test_owner_root = @import("antfly_source_root");
    if (@hasDecl(test_owner_root, "implementation_tests_only") and test_owner_root.implementation_tests_only) return struct {};
    const Suite = struct {
        test "relational backup cohort remote capture carries exact binary owner authority" {
            const topology = @import("antfly_local_sources").storage_db_relational_integrity_topology_contract;
            const expected: topology.Fence = .{
                .transition_id = std.math.maxInt(u64),
                .attempt = 7,
                .admission_epoch = 19,
                .owner_group_id = 301,
                .peer_group_id = 301,
                .role = .backup_snapshot,
                .namespace = .{ .table_id = 9, .shard_id = 301, .range_id = 301 },
                .catalog_digest = @splat(255),
            };
            const Executor = struct {
                fn execute(_: *anyopaque, alloc: std.mem.Allocator, req: http_common.HttpRequest) !http_common.HttpResponse {
                    var found = false;
                    for (req.headers) |header| if (std.ascii.eqlIgnoreCase(header.name, backup_contract.backup_cohort_fence_header)) {
                        const actual = (try backup_contract.parseBackupCohortFenceHeader(header.value)).?;
                        try std.testing.expect(expected.eql(actual));
                        found = true;
                    };
                    try std.testing.expect(found);
                    return .{ .status = 200, .content_type = try alloc.dupe(u8, "application/json"), .body = try alloc.dupe(u8, "{\"shards\":[]}") };
                }
            };
            var client = ApiHttpClient.init(std.testing.allocator, .{ .ptr = undefined, .vtable = &.{ .execute = Executor.execute } });
            const fence: backup_contract.TableBackupFence = .{
                .metadata_group_id = 1,
                .metadata_incarnation = "0123456789abcdef0123456789abcdef".*,
                .table_id = 9,
                .definition_digest = @splat(1),
                .topology_range_count = 1,
                .topology_digest = @splat(2),
                .writer_not_after_unix_ns = 123,
            };
            const control: backup_contract.BackupOperationControl = .{ .deadline_ns = platform_time.monotonicNs() + std.time.ns_per_s };
            var response = try client.fetchBackupShardCohort("http://127.0.0.1:7777", 301, "rows", "{}", fence, control, expected);
            defer response.deinit(std.testing.allocator);
            try std.testing.expectError(error.InvalidBackupFence, client.fetchBackupShardCohort("http://127.0.0.1:7777", 302, "rows", "{}", fence, control, expected));
            var encoded = std.fmt.bytesToHex(try expected.encode(), .lower);
            encoded[encoded.len - 1] = if (encoded[encoded.len - 1] == '0') '1' else '0';
            try std.testing.expectError(error.InvalidBackupFence, backup_contract.parseBackupCohortFenceHeader(&encoded));
        }

        test "api http client distinguishes invalid restore sources from retryable owners" {
            const Executor = struct {
                status: u16 = 422,
                body: []const u8 = "",
                fn execute(ptr: *anyopaque, alloc: std.mem.Allocator, req: http_common.HttpRequest) !http_common.HttpResponse {
                    const self: *@This() = @ptrCast(@alignCast(ptr));
                    try std.testing.expect(std.mem.endsWith(u8, req.uri, routes.Routes.restore_owner_suffix));
                    return .{ .status = self.status, .body = try alloc.dupe(u8, self.body) };
                }
            };
            var executor: Executor = .{};
            var client = ApiHttpClient.init(std.testing.allocator, .{ .ptr = &executor, .vtable = &.{ .execute = Executor.execute } });
            const request: @import("restore_owner.zig").Request = .{
                .action = .status,
                .scope = .{ .plan_id = @splat(1), .plan_digest = @splat(2), .source_artifact_digest = @splat(3), .source_namespace = .{ .table_id = 1, .shard_id = 11, .range_id = 11 }, .target_namespace = .{ .table_id = 2, .shard_id = 22, .range_id = 22 }, .target_schema_digest = @splat(4) },
            };
            try std.testing.expectError(error.BackupIntegrityFailure, client.fetchRestoreOwner("http://owner", 22, "docs", request, .{}));
            executor.body = "{\"protocol\":\"restore-owner-error-v1\",\"code\":\"constraint_validation_failed\"}";
            try std.testing.expectError(error.ConstraintActivationFailed, client.fetchRestoreOwner("http://owner", 22, "docs", request, .{}));
            for ([_][]const u8{ "{\"code\":\"constraint_validation_failed\"}", "{\"protocol\":\"v2\",\"code\":\"constraint_validation_failed\"}", "{\"protocol\":\"restore-owner-error-v1\",\"code\":\"OutOfMemory\"}", "restore source integrity validation failed" }) |body| {
                executor.body = body;
                try std.testing.expectError(error.BackupIntegrityFailure, client.fetchRestoreOwner("http://owner", 22, "docs", request, .{}));
            }
            executor.body = "";
            executor.status = 503;
            try std.testing.expectError(error.RestoreValidationPending, client.fetchRestoreOwner("http://owner", 22, "docs", request, .{}));
            executor.body = @import("restore_source_errors.zig").owner_key_unavailable_response;
            try std.testing.expectError(error.NativeBackupRestoreKeyringUnavailable, client.fetchRestoreOwner("http://owner", 22, "docs", request, .{}));
            executor.body = @import("restore_source_errors.zig").owner_group_unavailable_response;
            try std.testing.expectError(error.GroupLeaderUnavailable, client.fetchRestoreOwner("http://owner", 22, "docs", request, .{}));
            executor.status = 408;
            try std.testing.expectError(error.Timeout, client.fetchRestoreOwner("http://owner", 22, "docs", request, .{}));
            executor.status = 409;
            try std.testing.expectError(error.RestoreStagingScopeChanged, client.fetchRestoreOwner("http://owner", 22, "docs", request, .{}));
            executor.status = 413;
            try std.testing.expectError(error.InvalidBackupRequest, client.fetchRestoreOwner("http://owner", 22, "docs", request, .{}));
            try std.testing.expect(@import("restore_source_errors.zig").permanent(error.InvalidBackupRequest));
        }

        test "transaction status keeps client-side response reserve" {
            const CaptureExecutor = struct {
                expected_client_timeout_ms: u32,
                expected_server_budget_ms: u32,

                fn iface(self: *@This()) http_common.RequestExecutor {
                    return .{ .ptr = self, .vtable = &.{ .execute = execute } };
                }

                fn execute(ptr: *anyopaque, alloc: std.mem.Allocator, req: http_common.HttpRequest) anyerror!http_common.HttpResponse {
                    const self: *@This() = @ptrCast(@alignCast(ptr));
                    try std.testing.expectEqual(@as(?u32, self.expected_client_timeout_ms), req.timeout_ms);
                    var saw_budget = false;
                    for (req.headers) |header| {
                        if (!std.ascii.eqlIgnoreCase(header.name, txn_contract.status_remaining_ms_header)) continue;
                        var expected_buffer: [10]u8 = undefined;
                        try std.testing.expectEqualStrings(
                            try std.fmt.bufPrint(&expected_buffer, "{d}", .{self.expected_server_budget_ms}),
                            header.value,
                        );
                        saw_budget = true;
                    }
                    try std.testing.expect(saw_budget);
                    return .{ .status = 200, .body = try alloc.dupe(u8, "{}") };
                }
            };

            var capture = CaptureExecutor{
                .expected_client_timeout_ms = 250,
                .expected_server_budget_ms = 200,
            };
            var client = ApiHttpClient.init(std.testing.allocator, capture.iface());
            var response = try client.fetchGroupTxnStatusWithTimeout(
                "http://127.0.0.1:7777",
                7,
                "docs",
                "{}",
                capture.expected_client_timeout_ms,
            );
            response.deinit(std.testing.allocator);
            try std.testing.expectError(
                error.Timeout,
                client.fetchGroupTxnStatusWithTimeout(
                    "http://127.0.0.1:7777",
                    7,
                    "docs",
                    "{}",
                    txn_contract.status_server_response_reserve_ms,
                ),
            );
        }

        test "index activation client preserves progress and transport classifications" {
            const Executor = struct {
                status: u16,
                body: []const u8,

                fn iface(self: *@This()) http_common.RequestExecutor {
                    return .{ .ptr = self, .vtable = &.{ .execute = execute } };
                }

                fn execute(ptr: *anyopaque, alloc: std.mem.Allocator, req: http_common.HttpRequest) !http_common.HttpResponse {
                    const self: *@This() = @ptrCast(@alignCast(ptr));
                    try std.testing.expectEqual(http_common.Method.POST, req.method);
                    try std.testing.expectEqual(@as(?u32, index_activation_rpc_timeout_ms), req.timeout_ms);
                    try std.testing.expect(std.mem.indexOf(u8, req.uri, "7001") != null);
                    try std.testing.expect(std.mem.endsWith(u8, req.uri, routes.Routes.group_db_index_activation_suffix));
                    return .{ .status = self.status, .body = try alloc.dupe(u8, self.body) };
                }
            };

            const target = metadata_mod.IndexActivationTarget{
                .metadata_group_id = 1,
                .metadata_incarnation = "11111111111111111111111111111111".*,
                .metadata_epoch = 2,
                .table_id = 7,
                .group_id = 7001,
                .identity_namespace = .{ .table_id = 7, .shard_id = 7001, .range_id = 7001 },
                .table_name = "docs",
                .index_name = "semantic_idx",
                .indexes_json = "{}",
                .indexes_digest = @as([std.crypto.hash.sha2.Sha256.digest_length]u8, @splat(0x11)),
            };
            var executor = Executor{ .status = 200, .body = "{\"state\":\"accepted\",\"serviceable\":false,\"error_code\":null}" };
            var client = ApiHttpClient.init(std.testing.allocator, executor.iface());
            try std.testing.expectEqual(
                metadata_mod.IndexActivationProgress.State.accepted,
                (try client.activateGroupIndex("http://127.0.0.1:8080", target)).state,
            );

            executor.body = "{\"state\":\"observed\",\"serviceable\":true,\"error_code\":null}";
            const observed = try client.activateGroupIndex("http://127.0.0.1:8080", target);
            try std.testing.expectEqual(metadata_mod.IndexActivationProgress.State.observed, observed.state);
            try std.testing.expect(observed.serviceable);

            inline for (comptime std.meta.fieldNames(metadata_mod.IndexActivationProgress.FailureCode)) |reflected_name| {
                executor.body = try std.fmt.allocPrint(
                    std.testing.allocator,
                    "{{\"state\":\"action_required\",\"serviceable\":false,\"error_code\":\"{s}\"}}",
                    .{reflected_name},
                );
                defer std.testing.allocator.free(@constCast(executor.body));
                const progress = try client.activateGroupIndex("http://127.0.0.1:8080", target);
                try std.testing.expectEqual(metadata_mod.IndexActivationProgress.State.action_required, progress.state);
                try std.testing.expectEqual(@field(metadata_mod.IndexActivationProgress.FailureCode, reflected_name), progress.error_code.?);
            }

            executor = .{ .status = 400, .body = "InvalidArgument" };
            try std.testing.expectError(error.InvalidArgument, client.activateGroupIndex("http://127.0.0.1:8080", target));
            executor = .{ .status = 409, .body = "topology changed" };
            try std.testing.expectError(error.TopologyChanged, client.activateGroupIndex("http://127.0.0.1:8080", target));
            executor = .{ .status = 503, .body = "group leader unavailable" };
            try std.testing.expectError(error.GroupLeaderUnavailable, client.activateGroupIndex("http://127.0.0.1:8080", target));
            executor = .{ .status = 408, .body = "request canceled" };
            try std.testing.expectError(error.TimedOut, client.activateGroupIndex("http://127.0.0.1:8080", target));
            executor = .{ .status = 504, .body = "request deadline exceeded" };
            try std.testing.expectError(error.TimedOut, client.activateGroupIndex("http://127.0.0.1:8080", target));
        }

        test "api http client preserves public batch retry safety classifications" {
            const alloc = std.testing.allocator;
            inline for (.{ error.UniqueConstraintViolation, error.ForeignKeyParentMissing, error.ForeignKeyReferenced }) |constraint| {
                const body = try std.json.Stringify.valueAlloc(alloc, .{ .@"error" = @errorName(constraint) }, .{});
                defer alloc.free(body);
                try std.testing.expectEqual(constraint, remotePublicBatchError(alloc, 409, body));
                try std.testing.expectEqual(error.UnexpectedHttpStatus, remotePublicBatchError(alloc, 503, body));
            }
            try std.testing.expectEqual(error.CommitDecisionUnknown, remotePublicBatchError(alloc, 409, "{\"code\":\"transaction_outcome_unknown\",\"retryable\":false}"));
            try std.testing.expectEqual(error.CommitDecisionUnknown, remotePublicBatchError(alloc, 409, "{\"code\":\"transaction_outcome_unknown\",\"retryable\":true}"));
            try std.testing.expectEqual(error.UnexpectedHttpStatus, remotePublicBatchError(alloc, 409, "{\"code\":\"other\",\"retryable\":true}"));
            try std.testing.expectEqual(error.Conflict, remotePublicBatchError(alloc, 409, "batch transaction conflicted"));
            try std.testing.expectEqual(error.RaftBatchWriteOutcomeUnknown, remotePublicBatchError(alloc, 409, "write outcome unknown"));
            try std.testing.expectEqual(error.CommitDecisionUnknown, remotePublicBatchError(
                alloc,
                500,
                "transaction outcome is unknown; do not retry this stateless batch",
            ));
            try std.testing.expectEqual(error.TransactionPrepareAbortedRowPolicyDenied, remotePublicBatchError(alloc, 403, "{\"code\":\"row_policy_denied\",\"retryable\":false}"));
            try std.testing.expectEqual(error.Forbidden, remotePublicBatchError(alloc, 403, "write permission required for every table affected by this mutation"));
            try std.testing.expectEqual(error.Forbidden, remotePublicBatchError(alloc, 403, "{\"code\":\"row_policy_denied\"}"));
            try std.testing.expectEqual(error.CommitDecisionUnknown, remotePublicBatchError(alloc, 503, "write unavailable"));
            try std.testing.expectEqual(error.CommitDecisionUnknown, remotePublicBatchError(alloc, 503, "{\"code\":\"transaction_precommit_aborted\",\"status\":\"committed_pending\",\"retryable\":true}"));
            try std.testing.expectEqual(error.CommitDecisionUnknown, remotePublicBatchError(alloc, 503, "{\"code\":\"transaction_precommit_aborted\",\"status\":\"aborted\",\"transaction_id\":\"invalid\",\"retryable\":true}"));
            try std.testing.expectEqual(error.PreDecisionReadUnavailable, remotePublicBatchError(alloc, 503, "{\"code\":\"transaction_precommit_read_unavailable\",\"retryable\":true}"));
            try std.testing.expectEqual(error.ConstraintActivationPending, remotePublicBatchError(alloc, 503, "{\"code\":\"constraint_activation_pending\",\"retryable\":true}"));
            try std.testing.expectEqual(error.TransactionPrepareAbortedUnavailable, remotePublicBatchError(alloc, 503, "{\"code\":\"transaction_precommit_aborted\",\"retryable\":true}"));
            try std.testing.expectEqual(error.UnexpectedHttpStatus, remotePublicBatchError(alloc, 503, "{\"code\":\"transaction_precommit_aborted\",\"retryable\":false}"));
            try std.testing.expectEqual(error.UnexpectedHttpStatus, remotePublicBatchError(alloc, 503, "{\"code\":\"transaction_precommit_aborted\",\"retryable\":true,\"padding\":\"" ++ (z17RepeatString("x", 1024)) ++ "\"}"));
            try std.testing.expectEqual(error.HAReadOnlyStandby, remotePublicBatchError(alloc, 409, "standby is read-only"));
        }

        test "api http client preserves remote transaction decision conflicts" {
            try std.testing.expectEqual(error.DecisionConflict, remoteGroupConflictError("decision conflict"));
            try std.testing.expectEqual(error.DecisionConflict, remoteGroupConflictError("DecisionConflict"));
        }

        test "api http client preserves stale hierarchy cursor conflicts" {
            try std.testing.expectEqual(error.HierarchyCursorStale, remoteGroupConflictError("HierarchyCursorStale"));
            try std.testing.expectEqual(error.HierarchyCursorStale, remoteGroupConflictError("hierarchy cursor stale"));
            try std.testing.expectEqual(error.DocumentArtifactPublicationFailed, remoteGroupConflictError("DocumentArtifactPublicationFailed"));
        }

        test "api http client preserves remote storage read contention" {
            try std.testing.expectEqual(
                error.StorageReadTemporarilyUnavailable,
                remoteStorageReadUnavailableError("storage read temporarily unavailable"),
            );
            try std.testing.expectEqual(
                error.GroupLeaderUnavailable,
                remoteStorageReadUnavailableError("group leader unavailable"),
            );
            try std.testing.expectEqual(error.StorageReadTemporarilyUnavailable, remoteStorageReadUnavailableError("temporarily unavailable"));
            try std.testing.expectEqual(error.EnrichmentRetryInProgress, remoteStorageReadUnavailableError("EnrichmentRetryInProgress"));
            try std.testing.expectEqual(error.UnexpectedHttpStatus, remoteStorageReadUnavailableError("unrecognized failure"));
            const Stream = struct {
                status: u16,
                body: []const u8,
                interrupted: bool = false,

                fn execute(_: *anyopaque, _: std.mem.Allocator, _: http_common.HttpRequest) !http_common.HttpResponse {
                    return error.TestUnexpectedResult;
                }

                fn executeStream(raw: *anyopaque, alloc: std.mem.Allocator, _: http_common.HttpRequest, writer: http_common.StreamWriter) !bool {
                    const self: *@This() = @ptrCast(@alignCast(raw));
                    try writer.start(alloc, .{ .status = self.status });
                    if (self.interrupted) return error.ConnectionResetByPeer;
                    try writer.writeAll(self.body);
                    return true;
                }

                fn unexpectedStart(_: *anyopaque, _: std.mem.Allocator, _: http_common.StreamingResponse) !void {
                    return error.TestUnexpectedResult;
                }

                fn unexpectedWrite(_: *anyopaque, _: []const u8) !void {
                    return error.TestUnexpectedResult;
                }

                fn unexpectedFlush(_: *anyopaque) !void {
                    return error.TestUnexpectedResult;
                }
            };
            var remote = Stream{ .status = 503, .body = "group leader unavailable" };
            var client = ApiHttpClient.init(std.testing.allocator, .{ .ptr = &remote, .vtable = &.{ .execute = Stream.execute, .execute_stream = Stream.executeStream } });
            const sink = http_common.StreamWriter{ .ptr = &remote, .vtable = &.{ .start = Stream.unexpectedStart, .write_all = Stream.unexpectedWrite, .flush = Stream.unexpectedFlush } };
            try std.testing.expectError(error.GroupLeaderUnavailable, client.fetchGroupScanStream("http://owner", 7, "rows", "{}", null, null, sink));
            remote.interrupted = true;
            try std.testing.expectError(error.ConnectionResetByPeer, client.fetchGroupScanStream("http://owner", 7, "rows", "{}", null, null, sink));
            remote.status = 401;
            try std.testing.expectError(error.Forbidden, client.fetchGroupScanStream("http://owner", 7, "rows", "{}", null, null, sink));
            remote.interrupted = false;
            try std.testing.expectError(error.Forbidden, client.fetchGroupScanStream("http://owner", 7, "rows", "{}", null, null, sink));
            remote.status = 403;
            remote.body = "RelationalIndexNotReady";
            try std.testing.expectError(error.Forbidden, client.fetchGroupScanStream("http://owner", 7, "rows", "{}", null, null, sink));
            remote.body = "RowPolicyDenied";
            try std.testing.expectError(error.RowPolicyDenied, client.fetchGroupScanStream("http://owner", 7, "rows", "{}", null, null, sink));
            remote.status = 500;
            remote.body = "internal server error";
            try std.testing.expectError(error.UnexpectedHttpStatus, client.fetchGroupScanStream("http://owner", 7, "rows", "{}", null, null, sink));
            // An older peer can return an HTTP success while ignoring new
            // headers. No downstream callback may see its unconfirmed bytes.
            remote.status = 200;
            remote.body = "unconfirmed";
            try std.testing.expectError(error.InvalidResponse, client.fetchGroupScanStreamWithPolicy("http://owner", 7, "rows", "{}", null, null, sink, .{ .row_policy_principal_proof = "opaque.capability", .row_policy_database = "default" }));
            try std.testing.expectError(error.InvalidArgument, client.fetchGroupScanStreamWithPolicy("http://owner", 7, "rows", "{}", null, null, sink, .{ .row_policy_principal_proof = "opaque.capability" }));
        }

        test "api http client preserves remote graph edge budget exhaustion" {
            try std.testing.expectEqual(
                error.GraphExploredEdgesBudgetExceeded,
                remoteGraphEdgesError("graph explored edges budget exceeded\n"),
            );
            try std.testing.expectEqual(
                error.GraphExploredEdgeBytesBudgetExceeded,
                remoteGraphEdgesError("graph explored edge bytes budget exceeded\n"),
            );
            try std.testing.expectEqual(
                error.UnexpectedHttpStatus,
                remoteGraphEdgesError("invalid graph edge request"),
            );
        }

        test "api http client preserves storage read contention across group read endpoints" {
            const UnavailableExecutor = struct {
                body: []const u8 = "storage read temporarily unavailable",
                status: u16 = 503,
                fn executor(self: *@This()) http_common.RequestExecutor {
                    return .{ .ptr = self, .vtable = &.{ .execute = execute } };
                }

                fn execute(ptr: *anyopaque, alloc: std.mem.Allocator, _: http_common.HttpRequest) anyerror!http_common.HttpResponse {
                    const self: *@This() = @ptrCast(@alignCast(ptr));
                    return .{
                        .status = self.status,
                        .body = try alloc.dupe(u8, self.body),
                    };
                }
            };

            const alloc = std.testing.allocator;
            var executor = UnavailableExecutor{};
            var client = ApiHttpClient.init(alloc, executor.executor());
            const base_uri = "http://127.0.0.1:1";
            // A denial can arrive with a stale availability message from the peer.
            for ([_]u16{ 503, 401, 403 }) |status| {
                executor.status = status;
                const expected: anyerror = if (status == 503) error.StorageReadTemporarilyUnavailable else error.Forbidden;
                try std.testing.expectError(expected, client.fetchGroupLookup(base_uri, 7, "docs", "doc:a", null));
                try std.testing.expectError(expected, client.fetchGroupDocumentArtifactManifest(base_uri, 7, "docs", "doc:a", "chunks"));
                try std.testing.expectError(expected, client.fetchGroupDocumentArtifactManifests(base_uri, 7, "docs", "doc:a"));
                try std.testing.expectError(expected, client.fetchGroupScan(base_uri, 7, "docs", null));
                try std.testing.expectError(expected, client.fetchGroupQuery(base_uri, 7, "docs", "{}"));
                try std.testing.expectError(expected, client.fetchGroupQueryPreflight(base_uri, 7, "docs", "{}", 0));
                try std.testing.expectError(expected, client.fetchGroupTextStats(base_uri, 7, "docs", "{}"));
                try std.testing.expectError(expected, client.fetchGroupAlgebraicPartials(base_uri, 7, "docs", "{}"));
                try std.testing.expectError(expected, client.fetchGroupGraphExpand(base_uri, 7, "docs", "{}"));
                try std.testing.expectError(expected, client.fetchGroupGraphHydrate(base_uri, 7, "docs", "{}"));
                try std.testing.expectError(expected, client.fetchGroupGraphEdges(base_uri, 7, "docs", "{}"));
                try std.testing.expectError(expected, client.fetchGroupVectorWorker(base_uri, 7, "docs", "{}"));
                if (status == 503) continue;
                try std.testing.expectError(error.Forbidden, client.fetchGroupGraphEdgesBatchWithControl(base_uri, 7, "docs", "{}", null, null));
                try std.testing.expectError(error.Forbidden, client.fetchGroupJoinPartition(base_uri, 7, "docs", "{}"));
                try std.testing.expectError(error.Forbidden, client.fetchGroupJoinRows(base_uri, 7, "docs", "{}"));
                try std.testing.expectError(error.Forbidden, client.fetchGroupJoinUnmatched(base_uri, 7, "docs", "{}"));
                try std.testing.expectError(error.Forbidden, client.fetchGroupJoinFinalize(base_uri, 7, "docs", "{}"));
                try std.testing.expectError(error.Forbidden, client.fetchGroupJoinJobState(base_uri, 7, "docs", "{}"));
            }
            executor.body = "RowPolicyAuthenticationRequired";
            try std.testing.expectError(error.RowPolicyAuthenticationRequired, client.fetchGroupScan(base_uri, 7, "docs", null));
            executor.status = 503;
            for ([_]anyerror{ error.CapacityUnavailable, error.IndexRebuilding, error.IncompletePublishedSnapshot, error.MetricNotReady, error.MetricStale }) |failure| {
                executor.body = @errorName(failure);
                try std.testing.expectError(failure, client.fetchGroupQuery(base_uri, 7, "docs", "{}"));
                try std.testing.expectError(failure, client.fetchGroupQueryPreflight(base_uri, 7, "docs", "{}", 0));
                try std.testing.expectError(failure, client.fetchGroupVectorWorker(base_uri, 7, "docs", "{}"));
            }
            inline for (.{
                .{ 405, "method not allowed", error.UnsupportedQueryRequest },
                .{ 400, "invalid algebraic partials request", error.UnsupportedQueryRequest },
                .{ 400, "InvalidArgument", error.InvalidQueryRequest },
                .{ 422, "query candidate budget exceeded", error.QueryCandidateBudgetExceeded },
                .{ 404, "not found", error.TableNotFound },
                .{ 404, "unknown endpoint", error.UnsupportedQueryRequest },
                .{ 408, "request canceled", error.Canceled },
                .{ 504, "request deadline exceeded", error.Timeout },
                .{ 500, "OutOfMemory", error.OutOfMemory },
                .{ 500, "internal server error", error.UnexpectedHttpStatus },
            }) |case| {
                executor.status = case[0];
                executor.body = case[1];
                try std.testing.expectError(case[2], client.fetchGroupAlgebraicPartials(base_uri, 7, "docs", "{}"));
            }
            executor.body = "inspection limit exceeded";
            executor.status = 413;
            try std.testing.expectError(error.ResourceBudgetExceeded, client.fetchGroupDocumentArtifactManifest(base_uri, 7, "docs", "doc:a", "dense"));
            try std.testing.expectError(error.ResourceBudgetExceeded, client.fetchGroupDocumentArtifactManifestControlled(base_uri, 7, "docs", "doc:a", "dense", .{}));
            try std.testing.expectError(error.ResourceBudgetExceeded, client.fetchGroupDocumentArtifactManifest(base_uri, 7, "docs", "doc\x00a", "dense"));
        }

        test "api http client transfers query response buffers without copying" {
            const TransferExecutor = struct {
                body_address: usize = 0,
                content_type_address: usize = 0,

                fn executor(self: *@This()) http_common.RequestExecutor {
                    return .{ .ptr = self, .vtable = &.{ .execute = execute } };
                }

                fn execute(ptr: *anyopaque, alloc: std.mem.Allocator, _: http_common.HttpRequest) !http_common.HttpResponse {
                    const self: *@This() = @ptrCast(@alignCast(ptr));
                    const body = try alloc.dupe(u8, "{\"responses\":[]}");
                    const content_type = try alloc.dupe(u8, "application/json");
                    self.body_address = @intFromPtr(body.ptr);
                    self.content_type_address = @intFromPtr(content_type.ptr);
                    return .{
                        .status = 200,
                        .content_type = content_type,
                        .body = body,
                    };
                }
            };

            const alloc = std.testing.allocator;
            var executor = TransferExecutor{};
            var client = ApiHttpClient.init(alloc, executor.executor());
            var response = try client.fetchQuery("http://127.0.0.1:1", "docs", "{}");
            defer response.deinit(alloc);
            try std.testing.expectEqual(executor.body_address, @intFromPtr(response.body.ptr));
            try std.testing.expectEqual(
                executor.content_type_address,
                @intFromPtr(response.content_type.?.ptr),
            );
        }

        test "api http client accepts durable pending batch responses" {
            const PendingExecutor = struct {
                fn executor(self: *@This()) http_common.RequestExecutor {
                    return .{ .ptr = self, .vtable = &.{ .execute = execute } };
                }

                fn execute(_: *anyopaque, alloc: std.mem.Allocator, req: http_common.HttpRequest) anyerror!http_common.HttpResponse {
                    try std.testing.expectEqual(http_common.Method.POST, req.method);
                    try std.testing.expect(std.mem.endsWith(u8, req.uri, "/tables/docs/batch"));
                    return .{
                        .status = 202,
                        .body = try alloc.dupe(u8, "{\"status\":\"committed_pending\",\"inserted\":1,\"deleted\":0,\"transformed\":0}"),
                    };
                }
            };

            var executor = PendingExecutor{};
            var client = ApiHttpClient.init(std.testing.allocator, executor.executor());
            var response = try client.fetchBatch("http://127.0.0.1:1", "docs", "{}");
            defer response.deinit(std.testing.allocator);
            try std.testing.expectEqual(@as(u16, 202), response.status);
            try std.testing.expect(std.mem.indexOf(u8, response.body, "\"status\":\"committed_pending\"") != null);
        }

        test "api http client encodes lookup route and query components" {
            const LookupExecutor = struct {
                fn executor(self: *@This()) http_common.RequestExecutor {
                    return .{ .ptr = self, .vtable = &.{ .execute = execute } };
                }

                fn execute(_: *anyopaque, alloc: std.mem.Allocator, req: http_common.HttpRequest) anyerror!http_common.HttpResponse {
                    try std.testing.expectEqual(http_common.Method.GET, req.method);
                    try std.testing.expect(std.mem.indexOfScalar(u8, req.uri, 0) == null);
                    try std.testing.expect(std.mem.endsWith(
                        u8,
                        req.uri,
                        "/tables/docs%2Ftenant/documents/%01doc%00%00%20asset?fields=title%2Cowner%26admin",
                    ));
                    return .{
                        .status = 200,
                        .body = try alloc.dupe(u8, "{}"),
                    };
                }
            };

            var executor = LookupExecutor{};
            var client = ApiHttpClient.init(std.testing.allocator, executor.executor());
            var response = try client.fetchLookup(
                "http://127.0.0.1:1",
                "docs/tenant",
                "\x01doc\x00\x00\x20asset",
                "title,owner&admin",
            );
            defer response.deinit(std.testing.allocator);
        }

        test "remote credential-filtered lookup requires owner acknowledgement" {
            const filter = "{\"term\":{\"tenant\":\"sample\"}}";
            const Fixture = struct {
                acknowledge: bool = false,

                fn execute(ptr: *anyopaque, alloc: std.mem.Allocator, req: http_common.HttpRequest) !http_common.HttpResponse {
                    const self: *@This() = @ptrCast(@alignCast(ptr));
                    try std.testing.expectEqual(http_common.Method.POST, req.method);
                    try std.testing.expect(std.mem.endsWith(u8, req.uri, "/internal/v1/groups/7/tables/docs/document-read"));
                    const request = try std.json.parseFromSlice(@import("http_routes.zig").DocumentReadRequest, alloc, req.body, .{});
                    defer request.deinit();
                    try request.value.requireShape();
                    try std.testing.expectEqualStrings(filter, request.value.credential_filter_json.?);
                    const key = try request.value.decodeKey(alloc);
                    defer alloc.free(key);
                    try std.testing.expectEqualStrings("a", key);
                    var res: http_common.HttpResponse = .{ .status = 200, .body = try alloc.dupe(u8, "{}") };
                    if (self.acknowledge) {
                        const headers = try alloc.alloc(http_common.Header, 1);
                        headers[0] = .{ .name = try alloc.dupe(u8, "X-Antfly-Credential-Filter-Applied"), .value = try alloc.dupe(u8, "1") };
                        res.headers = headers;
                    }
                    return res;
                }
            };

            var fixture: Fixture = .{};
            const a = std.testing.allocator;
            var client = ApiHttpClient.init(a, .{ .ptr = &fixture, .vtable = &.{ .execute = Fixture.execute } });
            inline for (.{ "seed_plan_json", "relational_integrity_jobs_json", "relational_activation_json", "relational_index_status_json", "relational_topology_json", "group_source_query_json", "sql_lock_query_json" }) |field| {
                var mixed: ApiHttpClient.GroupLookupOptions = .{ .credential_filter_json = filter };
                @field(mixed, field) = "{}";
                try std.testing.expectError(error.InvalidArgument, client.fetchGroupLookupWithOptions("http://worker", 7, "docs", "a", "_chunks", "read_index", null, null, mixed));
            }
            try std.testing.expectError(error.InvalidResponse, client.fetchGroupLookupWithOptions("http://worker", 7, "docs", "a", "_chunks", "read_index", null, null, .{ .credential_filter_json = filter }));
            fixture.acknowledge = true;
            var result = try client.fetchGroupLookupWithOptions("http://worker", 7, "docs", "a", "_chunks", "read_index", null, null, .{ .credential_filter_json = filter });
            defer result.deinit(a);
            try std.testing.expectEqualStrings("{}", result.body);
        }

        test "api http client sends large DAG activation cursors in private POST bodies" {
            const padding: [5000]u8 = @splat('x');

            const control = "{\"mode\":\"dag_activation_source_page\",\"dag_source_page\":{\"after\":\"" ++ padding ++ "\"}}";
            const Executor = struct {
                fn execute(_: *anyopaque, alloc: std.mem.Allocator, req: http_common.HttpRequest) anyerror!http_common.HttpResponse {
                    try std.testing.expectEqual(http_common.Method.POST, req.method);
                    try std.testing.expect(std.mem.endsWith(u8, req.uri, "/internal/v1/groups/9/tables/docs/document-read"));
                    const request = try std.json.parseFromSlice(@import("http_routes.zig").DocumentReadRequest, alloc, req.body, .{});
                    defer request.deinit();
                    try std.testing.expectEqual(.lookup, request.value.operation);
                    try std.testing.expectEqualStrings("", request.value.key_base64);
                    var opts = try @import("http_route_helpers.zig").parseInternalLookupOptions(alloc, request.value.query);
                    defer opts.deinit(alloc);
                    try std.testing.expectEqualStrings(control, opts.opts.relational_topology_json);
                    return .{ .status = 200, .body = try alloc.dupe(u8, "{}") };
                }
            };
            var context: u8 = 0;
            const executor: http_common.RequestExecutor = .{ .ptr = &context, .vtable = &.{ .execute = Executor.execute } };
            var client = ApiHttpClient.init(std.testing.allocator, executor);
            var response = try client.fetchGroupLookupWithMode(
                "http://127.0.0.1:1",
                9,
                "docs",
                "",
                null,
                "read_index",
                null,
                null,
                false,
                false,
                "",
                "",
                "",
                control,
                "",
                null,
                null,
                false,
                false,
                null,
            );
            defer response.deinit(std.testing.allocator);
        }

        test "api http client temporal probes use bounded bodies and preserve constraint rejection" {
            const Executor = struct {
                expected: []const u8,
                fail: bool = false,
                fn execute(raw: *anyopaque, a: std.mem.Allocator, req: http_common.HttpRequest) anyerror!http_common.HttpResponse {
                    const self: *@This() = @ptrCast(@alignCast(raw));
                    try std.testing.expectEqual(http_common.Method.POST, req.method);
                    try std.testing.expect(req.uri.len < 512);
                    try std.testing.expect(std.mem.indexOf(u8, req.uri, "_relational_integrity_jobs") == null);
                    try std.testing.expectEqualStrings(self.expected, req.body);
                    return .{ .status = if (self.fail) 409 else 200, .body = try a.dupe(u8, if (self.fail) "TemporalOverlapViolation" else "{\"validated\":true}") };
                }
            };
            const input = try std.testing.allocator.alloc(u8, 8192);
            defer std.testing.allocator.free(input);
            @memset(input, ' ');
            var fixture: Executor = .{ .expected = input };
            var client = ApiHttpClient.init(std.testing.allocator, .{ .ptr = &fixture, .vtable = &.{ .execute = Executor.execute } });
            var result = try client.fetchGroupLookupWithOptions("http://node", 7, "products", "group", null, "read_index", null, null, .{ .relational_integrity_jobs_json = input });
            defer result.deinit(std.testing.allocator);
            fixture.fail = true;
            try std.testing.expectError(error.TemporalOverlapViolation, client.fetchGroupLookupWithOptions("http://node", 7, "products", "group", null, "read_index", null, null, .{ .relational_integrity_jobs_json = input }));
        }

        test "api http client preserves retryable group transaction unavailability" {
            const UnavailableExecutor = struct {
                marked_not_proposed: bool = true,

                fn executor(self: *@This()) http_common.RequestExecutor {
                    return .{ .ptr = self, .vtable = &.{ .execute = execute } };
                }

                fn execute(ptr: *anyopaque, alloc: std.mem.Allocator, req: http_common.HttpRequest) anyerror!http_common.HttpResponse {
                    const self: *@This() = @ptrCast(@alignCast(ptr));
                    const pre_decision = std.mem.endsWith(u8, req.uri, routes.Routes.txn_begin_suffix) or
                        std.mem.endsWith(u8, req.uri, routes.Routes.txn_prepare_suffix);
                    if (pre_decision and self.marked_not_proposed) {
                        return try http_route_helpers.textResponseWithHeaders(
                            alloc,
                            503,
                            "group leader unavailable",
                            &.{.{
                                .name = txn_contract.pre_decision_outcome_header,
                                .value = txn_contract.pre_decision_not_proposed_v1,
                            }},
                        );
                    }
                    return try http_route_helpers.textResponse(alloc, 503, "group leader unavailable");
                }
            };

            const UntrackedTimeoutExecutor = struct {
                calls: usize = 0,

                fn executor(self: *@This()) http_common.RequestExecutor {
                    return .{ .ptr = self, .vtable = &.{ .execute = execute } };
                }

                fn execute(ptr: *anyopaque, _: std.mem.Allocator, req: http_common.HttpRequest) anyerror!http_common.HttpResponse {
                    const self: *@This() = @ptrCast(@alignCast(ptr));
                    self.calls += 1;
                    const tracker = req.delivery_tracker orelse return error.TestExpectedDeliveryTracker;
                    try std.testing.expectEqual(http_common.RequestDeliveryTracker.State.unknown, tracker.load());
                    return error.Timeout;
                }
            };

            var executor = UnavailableExecutor{};
            var client = ApiHttpClient.init(std.testing.allocator, executor.executor());
            const base_uri = "http://127.0.0.1:1";
            try std.testing.expectError(error.GroupLeaderUnavailable, client.fetchGroupTxnBegin(base_uri, 7, "docs", "{}"));
            try std.testing.expectError(error.GroupLeaderUnavailable, client.fetchGroupTxnPrepare(base_uri, 7, "docs", "{}"));
            try std.testing.expectError(error.GroupLeaderUnavailable, client.fetchGroupTxnResolve(base_uri, 7, "docs", "{}"));
            try std.testing.expectError(error.GroupLeaderUnavailable, client.fetchGroupTxnAcknowledge(base_uri, 7, "docs", "{}", null, null));
            try std.testing.expectError(error.GroupLeaderUnavailable, client.fetchGroupTxnStatus(base_uri, 7, "docs", "{}"));

            executor.marked_not_proposed = false;
            try std.testing.expectError(error.UnexpectedHttpStatus, client.fetchGroupTxnBegin(base_uri, 7, "docs", "{}"));
            try std.testing.expectError(error.UnexpectedHttpStatus, client.fetchGroupTxnPrepare(base_uri, 7, "docs", "{}"));

            // Delivery provenance starts before client-local URI construction. An
            // allocation failure here must never be mistaken for an ambiguous send by
            // transaction coordination.
            var begin_failing = std.testing.FailingAllocator.init(std.testing.allocator, .{ .fail_index = 0 });
            var begin_setup_client = ApiHttpClient.init(begin_failing.allocator(), executor.executor());
            var begin_delivery: http_common.RequestDeliveryTracker = .{};
            try std.testing.expectError(error.OutOfMemory, begin_setup_client.fetchGroupTxnBeginOutcomeWithDeliveryTracking(
                base_uri,
                7,
                "docs",
                "{}",
                &begin_delivery,
                1_000,
                500,
            ));
            try std.testing.expectEqual(http_common.RequestDeliveryTracker.State.not_sent, begin_delivery.load());

            var prepare_failing = std.testing.FailingAllocator.init(std.testing.allocator, .{ .fail_index = 0 });
            var prepare_setup_client = ApiHttpClient.init(prepare_failing.allocator(), executor.executor());
            var prepare_delivery: http_common.RequestDeliveryTracker = .{};
            try std.testing.expectError(error.OutOfMemory, prepare_setup_client.fetchGroupTxnPrepareOutcomeWithDeliveryTracking(
                base_uri,
                7,
                "docs",
                "{}",
                &prepare_delivery,
                1_000,
                500,
            ));
            try std.testing.expectEqual(http_common.RequestDeliveryTracker.State.not_sent, prepare_delivery.load());

            // Crossing into an executor invalidates caller-side `not_sent` proof. An
            // executor that cannot identify its send boundary may leave the state
            // unknown, and transaction routing must fail closed rather than replay.
            var untracked_executor = UntrackedTimeoutExecutor{};
            var untracked_client = ApiHttpClient.init(std.testing.allocator, untracked_executor.executor());
            var untracked_delivery: http_common.RequestDeliveryTracker = .{};
            try std.testing.expectError(error.Timeout, untracked_client.fetchGroupTxnBeginOutcomeWithDeliveryTracking(
                base_uri,
                7,
                "docs",
                "{}",
                &untracked_delivery,
                1_000,
                500,
            ));
            try std.testing.expectEqual(@as(usize, 1), untracked_executor.calls);
            try std.testing.expectEqual(http_common.RequestDeliveryTracker.State.unknown, untracked_delivery.load());

            // Credential construction still occurs before the executor boundary, so
            // a signing allocation failure retains definite no-delivery provenance.
            var signing_failing = std.testing.FailingAllocator.init(std.testing.allocator, .{ .fail_index = 0 });
            var signing_delivery: http_common.RequestDeliveryTracker = .{};
            signing_delivery.markNotSent();
            try std.testing.expectError(error.OutOfMemory, internal_service_auth.executeRequest(
                signing_failing.allocator(),
                untracked_executor.executor(),
                .{
                    .method = .POST,
                    .uri = "http://127.0.0.1:1/internal/v1/groups/7/tables/docs/txn-begin",
                    .delivery_tracker = &signing_delivery,
                },
                .{
                    .secret = "0123456789abcdef0123456789abcdef",
                    .issuer = "cluster-a",
                },
            ));
            try std.testing.expectEqual(@as(usize, 1), untracked_executor.calls);
            try std.testing.expectEqual(http_common.RequestDeliveryTracker.State.not_sent, signing_delivery.load());
        }

        test "api http client maps remote repair cancel unavailable" {
            try expectGroupArtifactRepairRunMapsCancelUnavailableForTest();
        }

        test "api http client bounds transition control RPCs" {
            const TimeoutExecutor = struct {
                fn executor(self: *@This()) http_common.RequestExecutor {
                    return .{
                        .ptr = self,
                        .vtable = &.{ .execute = execute },
                    };
                }

                fn execute(_: *anyopaque, _: std.mem.Allocator, req: http_common.HttpRequest) anyerror!http_common.HttpResponse {
                    try std.testing.expectEqual(transition_control_rpc_timeout_ms, req.timeout_ms.?);
                    try std.testing.expect(std.mem.endsWith(
                        u8,
                        req.uri,
                        "/internal/v1/groups/7/shard-ops/observe-split",
                    ));
                    return error.Timeout;
                }
            };

            var executor = TimeoutExecutor{};
            var client = ApiHttpClient.init(std.testing.allocator, executor.executor());
            try std.testing.expectError(error.Timeout, client.fetchGroupShardObserveSplit(
                "http://127.0.0.1:1",
                7,
                .{
                    .transition_id = 77,
                    .attempt_epoch = 1,
                    .source_group_id = 7,
                    .destination_group_id = 8,
                },
            ));
        }

        test "api http client forwards internal query controls and maps remote timeout" {
            const TimeoutExecutor = struct {
                calls: usize = 0,

                fn executor(self: *@This()) http_common.RequestExecutor {
                    return .{
                        .ptr = self,
                        .vtable = &.{ .execute = execute },
                    };
                }

                fn execute(ptr: *anyopaque, alloc: std.mem.Allocator, req: http_common.HttpRequest) anyerror!http_common.HttpResponse {
                    const self: *@This() = @ptrCast(@alignCast(ptr));
                    self.calls += 1;
                    try std.testing.expectEqual(@as(u32, 37), req.timeout_ms.?);
                    switch (req.method) {
                        .GET => {
                            if (std.mem.indexOf(u8, req.uri, "%01doc%00%00%20asset") != null) {
                                try std.testing.expect(std.mem.indexOfScalar(u8, req.uri, 0) == null);
                                try std.testing.expect(std.mem.indexOf(u8, req.uri, "fields=title%2Cowner%26admin&read_consistency=stale") != null);
                            } else {
                                try std.testing.expect(std.mem.indexOf(u8, req.uri, "/documents/doc%3Aa?") != null);
                                try std.testing.expect(std.mem.indexOf(u8, req.uri, "fields=title&read_consistency=stale") != null);
                            }
                            try std.testing.expect(req.cancellation != null);
                        },
                        .POST => if (std.mem.indexOf(u8, req.uri, "/join-") == null) {
                            try std.testing.expect(req.cancellation != null);
                        },
                        else => return error.TestUnexpectedMethod,
                    }
                    return .{
                        // The operation layer reports server-side deadlines as 504;
                        // client-side cancellation remains the existing 408 shape.
                        .status = if (req.method == .GET) 504 else 408,
                        .body = try alloc.dupe(u8, "query timeout"),
                    };
                }
            };

            var executor = TimeoutExecutor{};
            var client = ApiHttpClient.init(std.testing.allocator, executor.executor());
            const base_uri = "http://127.0.0.1:1";
            var cancellation = http_common.RequestCancellation{};
            try std.testing.expectError(error.Timeout, client.fetchGroupLookupWithControl(base_uri, 7, "docs", "doc:a", "title", "stale", 37, &cancellation));
            try std.testing.expectError(error.Timeout, client.fetchGroupLookupWithControl(base_uri, 7, "docs", "\x01doc\x00\x00\x20asset", "title,owner&admin", "stale", 37, &cancellation));
            try std.testing.expectError(error.Timeout, client.fetchGroupQueryWithControl(base_uri, 7, "docs", "{}", 37, &cancellation));
            try std.testing.expectError(error.Timeout, client.fetchGroupQueryPreflightWithControl(base_uri, 7, "docs", "{}", 0, 37, &cancellation));
            try std.testing.expectError(error.Timeout, client.fetchGroupTextStatsWithControl(base_uri, 7, "docs", "{}", 37, &cancellation));
            try std.testing.expectError(error.Timeout, client.fetchGroupVectorWorkerWithControl(base_uri, 7, "docs", "{}", 37, &cancellation));
            try std.testing.expectError(error.Timeout, client.fetchGroupAlgebraicPartialsWithControl(base_uri, 7, "docs", "{}", 37, &cancellation));
            try std.testing.expectError(error.Timeout, client.fetchGroupJoinPartitionWithTimeout(base_uri, 7, "docs", "{}", 37));
            try std.testing.expectError(error.Timeout, client.fetchGroupJoinRowsWithTimeout(base_uri, 7, "docs", "{}", 37));
            try std.testing.expectError(error.Timeout, client.fetchGroupJoinUnmatchedWithTimeout(base_uri, 7, "docs", "{}", 37));
            try std.testing.expectError(error.Timeout, client.fetchGroupJoinFinalizeWithTimeout(base_uri, 7, "docs", "{}", 37));
            try std.testing.expectError(error.Timeout, client.fetchGroupGraphExpandWithControl(base_uri, 7, "docs", "{}", 37, &cancellation));
            try std.testing.expectError(error.Timeout, client.fetchGroupGraphHydrateWithControl(base_uri, 7, "docs", "{}", 37, &cancellation));
            try std.testing.expectError(error.Timeout, client.fetchGroupGraphEdgesWithControl(base_uri, 7, "docs", "{}", 37, &cancellation));
            try std.testing.expectEqual(@as(usize, 14), executor.calls);
        }

        test "api http client retries windowed key issuance only for unavailable voters" {
            const Voter = struct {
                status: u16,
                fn execute(ptr: *anyopaque, alloc: std.mem.Allocator, _: http_common.HttpRequest) !http_common.HttpResponse {
                    const self: *@This() = @ptrCast(@alignCast(ptr));
                    return .{ .status = self.status, .body = try alloc.dupe(u8, "{}") };
                }
            };
            var voter = Voter{ .status = 500 };
            var client = ApiHttpClient.init(std.testing.allocator, .{ .ptr = &voter, .vtable = &.{ .execute = Voter.execute } });
            _ = client.withInternalServiceAuth("0123456789abcdef0123456789abcdef", "test");
            const cancellation: http_common.RequestCancellation = .{};
            inline for (.{ .{ 404, error.ReadUnavailable }, .{ 429, error.ReadUnavailable }, .{ 500, error.ReadUnavailable }, .{ 502, error.ReadUnavailable }, .{ 503, error.ReadUnavailable }, .{ 504, error.ReadUnavailable }, .{ 401, error.Unauthorized }, .{ 403, error.Forbidden }, .{ 409, error.TopologyChanged }, .{ 400, error.InvalidRemoteResponse } }) |case| {
                voter.status = case[0];
                try std.testing.expectError(case[1], client.fetchGroupWindowedBatchKey("http://127.0.0.1:1", 7, "docs", 500, &cancellation));
            }
        }

        test "api http client preserves exact-group join unavailability and absence" {
            const StatusExecutor = struct {
                status: u16,

                fn executor(self: *@This()) http_common.RequestExecutor {
                    return .{ .ptr = self, .vtable = &.{ .execute = execute } };
                }

                fn execute(ptr: *anyopaque, alloc: std.mem.Allocator, req: http_common.HttpRequest) anyerror!http_common.HttpResponse {
                    const self: *@This() = @ptrCast(@alignCast(ptr));
                    try std.testing.expectEqual(http_common.Method.POST, req.method);
                    try std.testing.expect(std.mem.indexOf(u8, req.uri, "/join-") != null);
                    return .{
                        .status = self.status,
                        .body = try alloc.dupe(u8, if (self.status == 503) "join unavailable" else "not found"),
                    };
                }
            };

            const base_uri = "http://127.0.0.1:1";
            var executor = StatusExecutor{ .status = 503 };
            var client = ApiHttpClient.init(std.testing.allocator, executor.executor());
            try std.testing.expectError(error.DistributedQueryUnavailable, client.fetchGroupJoinPartitionWithTimeout(base_uri, 7, "docs", "{}", 37));
            try std.testing.expectError(error.DistributedQueryUnavailable, client.fetchGroupJoinRowsWithTimeout(base_uri, 7, "docs", "{}", 37));
            try std.testing.expectError(error.DistributedQueryUnavailable, client.fetchGroupJoinUnmatchedWithTimeout(base_uri, 7, "docs", "{}", 37));
            try std.testing.expectError(error.DistributedQueryUnavailable, client.fetchGroupJoinFinalizeWithTimeout(base_uri, 7, "docs", "{}", 37));
            try std.testing.expectError(error.DistributedQueryUnavailable, client.fetchGroupJoinJobState(base_uri, 7, "docs", "{}"));

            executor.status = 404;
            try std.testing.expectError(error.UnknownGroup, client.fetchGroupJoinPartitionWithTimeout(base_uri, 7, "docs", "{}", 37));
            try std.testing.expectError(error.UnknownGroup, client.fetchGroupJoinRowsWithTimeout(base_uri, 7, "docs", "{}", 37));
            try std.testing.expectError(error.UnknownGroup, client.fetchGroupJoinUnmatchedWithTimeout(base_uri, 7, "docs", "{}", 37));
            try std.testing.expectError(error.UnknownGroup, client.fetchGroupJoinFinalizeWithTimeout(base_uri, 7, "docs", "{}", 37));
            try std.testing.expectError(error.NotFound, client.fetchGroupJoinJobState(base_uri, 7, "docs", "{}"));

            for ([_]u16{ 408, 504 }) |status| {
                executor.status = status;
                try std.testing.expectError(error.Timeout, client.fetchGroupJoinPartitionWithTimeout(base_uri, 7, "docs", "{}", 37));
                try std.testing.expectError(error.Timeout, client.fetchGroupJoinRowsWithTimeout(base_uri, 7, "docs", "{}", 37));
                try std.testing.expectError(error.Timeout, client.fetchGroupJoinUnmatchedWithTimeout(base_uri, 7, "docs", "{}", 37));
                try std.testing.expectError(error.Timeout, client.fetchGroupJoinFinalizeWithTimeout(base_uri, 7, "docs", "{}", 37));
            }
        }

        test "api http client encodes table name for repair cancel callback" {
            const CancelExecutor = struct {
                fn executor(self: *@This()) http_common.RequestExecutor {
                    return .{
                        .ptr = self,
                        .vtable = &.{
                            .execute = execute,
                        },
                    };
                }

                fn execute(_: *anyopaque, alloc: std.mem.Allocator, req: http_common.HttpRequest) anyerror!http_common.HttpResponse {
                    try std.testing.expectEqual(http_common.Method.GET, req.method);
                    try std.testing.expect(std.mem.endsWith(u8, req.uri, "/internal/v1/tables/docs%20table%2Ftenant/repair/jobs/42/attempts/3/cancel-state"));
                    return .{
                        .status = 200,
                        .body = try alloc.dupe(u8, "{\"cancel_requested\":false}"),
                    };
                }
            };

            var executor = CancelExecutor{};
            var client = ApiHttpClient.init(std.testing.allocator, executor.executor());
            try std.testing.expect(!try client.fetchTableRepairCancelRequested("http://127.0.0.1:1", "docs table/tenant", 42, 3));
        }

        test "api http client preserves group doc identity conflicts" {
            const ConflictExecutor = struct {
                status: u16,
                body: []const u8,

                fn executor(self: *@This()) http_common.RequestExecutor {
                    return .{
                        .ptr = self,
                        .vtable = &.{
                            .execute = execute,
                        },
                    };
                }

                fn execute(ptr: *anyopaque, alloc: std.mem.Allocator, _: http_common.HttpRequest) anyerror!http_common.HttpResponse {
                    const self: *@This() = @ptrCast(@alignCast(ptr));
                    return .{
                        .status = self.status,
                        .body = try alloc.dupe(u8, self.body),
                    };
                }
            };

            const alloc = std.testing.allocator;
            var conflict_executor = ConflictExecutor{
                .status = 409,
                .body = "doc identity namespace mismatch",
            };
            var client = ApiHttpClient.init(alloc, conflict_executor.executor());
            const base_uri = "http://127.0.0.1:1";

            try std.testing.expectError(error.DocIdentityNamespaceMismatch, client.fetchGroupLookup(base_uri, 7, "docs", "a", null));
            try std.testing.expectError(error.DocIdentityNamespaceMismatch, client.fetchGroupQuery(base_uri, 7, "docs", "{}"));
            try std.testing.expectError(error.DocIdentityNamespaceMismatch, client.fetchGroupQueryPreflight(base_uri, 7, "docs", "{}", 0));
            try std.testing.expectError(error.DocIdentityNamespaceMismatch, client.fetchGroupVectorWorker(base_uri, 7, "docs", "{}"));
            try std.testing.expectError(error.DocIdentityNamespaceMismatch, client.fetchGroupJoinRows(base_uri, 7, "docs", "{}"));
            try std.testing.expectError(error.DocIdentityNamespaceMismatch, client.fetchGroupBatch(base_uri, 7, "docs", "{}"));
            try std.testing.expectError(error.DocIdentityNamespaceMismatch, client.fetchGroupTxnPrepare(base_uri, 7, "docs", "{}"));
            try std.testing.expectError(error.DocIdentityNamespaceMismatch, client.fetchGroupTxnResolve(base_uri, 7, "docs", "{}"));
            try std.testing.expectError(error.DocIdentityNamespaceMismatch, client.fetchGroupTxnStatus(base_uri, 7, "docs", "{}"));

            conflict_executor.body = "topology changed";
            try std.testing.expectError(error.TopologyChanged, client.fetchGroupVectorWorker(base_uri, 7, "docs", "{}"));
            try std.testing.expectError(error.TopologyChanged, client.fetchGroupBatch(base_uri, 7, "docs", "{}"));

            conflict_executor.body = "identity read generation changed";
            try std.testing.expectError(error.IdentityReadGenerationChanged, client.fetchGroupQuery(base_uri, 7, "docs", "{}"));
            try std.testing.expectError(error.IdentityReadGenerationChanged, client.fetchGroupGraphExpand(base_uri, 7, "docs", "{}"));

            conflict_executor.body = "IndexGenerationMismatch";
            try std.testing.expectError(error.IndexGenerationMismatch, client.fetchGroupGraphHydrate(base_uri, 7, "docs", "{}"));
            try std.testing.expectError(error.IndexGenerationMismatch, client.fetchGroupQuery(base_uri, 7, "docs", "{}"));

            conflict_executor.status = 503;
            conflict_executor.body = "GenerationTransitionActive";
            try std.testing.expectError(error.GenerationTransitionActive, client.fetchGroupQuery(base_uri, 7, "docs", "{}"));
            try std.testing.expectError(error.GenerationTransitionActive, client.fetchGroupGraphHydrate(base_uri, 7, "docs", "{}"));
            conflict_executor.body = "write unavailable";
            try std.testing.expectError(error.LeaderUnavailable, client.fetchGroupBatch(base_uri, 7, "docs", "{}"));

            conflict_executor.status = 409;
            conflict_executor.body = "write outcome unknown";
            try std.testing.expectError(error.RaftBatchWriteOutcomeUnknown, client.fetchGroupBatch(base_uri, 7, "docs", "{}"));
        }

        test "api http client forwards bounded raft batch routing context without allocation" {
            const ForwardingExecutor = struct {
                response_body_address: usize = 0,
                saw_service_token: bool = false,
                saw_route_fence: bool = false,
                saw_route_deadline: bool = false,

                fn executor(self: *@This()) http_common.RequestExecutor {
                    return .{
                        .ptr = self,
                        .vtable = &.{ .execute = execute },
                    };
                }

                fn execute(ptr: *anyopaque, alloc: std.mem.Allocator, req: http_common.HttpRequest) anyerror!http_common.HttpResponse {
                    const self: *@This() = @ptrCast(@alignCast(ptr));
                    try std.testing.expectEqual(@as(?u32, 500), req.timeout_ms);
                    try std.testing.expect(req.cancellation != null);
                    try std.testing.expect(std.mem.endsWith(u8, req.uri, routes.Routes.routed_batch_suffix));
                    const forwarding = (try internal_batch_forwarding.parse(req)).?;
                    try std.testing.expectEqual(@as(u32, 425), forwarding.remaining_ms);
                    try std.testing.expectEqual(@as(u8, 1), forwarding.forwards_remaining);
                    try std.testing.expect(!forwarding.campaign_allowed);
                    try std.testing.expectEqual(@as(?u64, 101), forwarding.previous_node_id);
                    for (req.headers) |header| {
                        if (std.ascii.eqlIgnoreCase(header.name, "X-Antfly-Trusted-Principal")) {
                            try std.testing.expectEqual(@as(usize, 2), std.mem.count(u8, header.value, "."));
                            self.saw_service_token = true;
                        } else if (std.ascii.eqlIgnoreCase(header.name, route_metadata_api.catalog_route_fence_header)) {
                            try std.testing.expectEqualStrings("{\"route\":true}", header.value);
                            self.saw_route_fence = true;
                        } else if (std.ascii.eqlIgnoreCase(header.name, route_metadata_api.catalog_route_deadline_ms_header)) {
                            try std.testing.expectEqualStrings("425", header.value);
                            self.saw_route_deadline = true;
                        }
                    }
                    const response_body = try alloc.dupe(u8, "{}");
                    errdefer alloc.free(response_body);
                    self.response_body_address = @intFromPtr(response_body.ptr);
                    const headers = try alloc.alloc(http_common.Header, 1);
                    errdefer alloc.free(headers);
                    const ack_name = try alloc.dupe(u8, route_metadata_api.catalog_route_fence_ack_header);
                    errdefer alloc.free(ack_name);
                    const ack_value = try alloc.dupe(u8, route_metadata_api.catalog_route_fence_ack_value);
                    errdefer alloc.free(ack_value);
                    headers[0] = .{
                        .name = ack_name,
                        .value = ack_value,
                    };
                    return .{ .status = 201, .headers = headers, .body = response_body };
                }
            };

            var executor = ForwardingExecutor{};
            var cancellation = http_common.RequestCancellation{};
            var client = ApiHttpClient.init(std.testing.allocator, executor.executor());
            _ = client.withInternalServiceAuth("cluster-secret", "cluster-a");
            var response = try client.fetchGroupBatchWithForwarding(
                "http://127.0.0.1:1",
                7,
                "docs",
                "{}",
                500,
                .{ .remaining_ms = 425, .forwards_remaining = 1, .campaign_allowed = false, .previous_node_id = 101 },
                &cancellation,
                "{\"route\":true}",
            );
            try std.testing.expectEqual(executor.response_body_address, @intFromPtr(response.body.ptr));
            try std.testing.expect(executor.saw_service_token);
            try std.testing.expect(executor.saw_route_fence);
            try std.testing.expect(executor.saw_route_deadline);
            response.deinit(std.testing.allocator);
        }

        test "internal service request signing uses the transport clock authority" {
            const alloc = std.testing.allocator;
            const config: internal_service_auth.Config = .{
                .secret = "0123456789abcdef0123456789abcdef",
                .issuer = "cluster-a",
            };
            const expected = try internal_service_auth.tokenAlloc(alloc, config, 42);
            defer alloc.free(expected);

            const Executor = struct {
                expected: []const u8,

                fn iface(self: *@This()) http_common.RequestExecutor {
                    return .{
                        .ptr = self,
                        .vtable = &.{ .execute = execute },
                        .realtime_ns_fn = realtimeNs,
                    };
                }

                fn realtimeNs(_: *anyopaque) i128 {
                    return 42 * std.time.ns_per_s;
                }

                fn execute(ptr: *anyopaque, _: std.mem.Allocator, request: http_common.HttpRequest) !http_common.HttpResponse {
                    const self: *@This() = @ptrCast(@alignCast(ptr));
                    try std.testing.expectEqualStrings(
                        self.expected,
                        request.header(internal_service_auth.header_name).?,
                    );
                    return .{ .status = 200, .body = @constCast((&[_]u8{})[0..]) };
                }
            };

            var executor = Executor{ .expected = expected };
            var client = ApiHttpClient.init(alloc, executor.iface());
            _ = client.withInternalServiceAuth(config.secret, config.issuer);
            var response = try client.executeRequest(.{
                .method = .GET,
                .uri = "http://node/internal/v1/status",
            });
            response.deinit(alloc);
        }

        test "api http client authenticates only the internal API namespace" {
            const CaptureExecutor = struct {
                expected_internal: bool = false,

                fn executor(self: *@This()) http_common.RequestExecutor {
                    return .{ .ptr = self, .vtable = &.{ .execute = execute } };
                }

                fn execute(ptr: *anyopaque, alloc: std.mem.Allocator, req: http_common.HttpRequest) anyerror!http_common.HttpResponse {
                    const self: *@This() = @ptrCast(@alignCast(ptr));
                    var service_headers: usize = 0;
                    for (req.headers) |header| {
                        if (!std.ascii.eqlIgnoreCase(header.name, internal_service_auth.header_name)) continue;
                        service_headers += 1;
                        try std.testing.expectEqual(@as(usize, 2), std.mem.count(u8, header.value, "."));
                    }
                    try std.testing.expectEqual(@as(usize, if (self.expected_internal) 1 else 0), service_headers);
                    if (std.mem.endsWith(u8, req.uri, routes.Routes.online_merge_io_suffix)) {
                        try std.testing.expectEqual(@as(?u32, 1000), req.timeout_ms);
                        try std.testing.expectEqualStrings("950", req.header(@import("online_merge_io.zig").contract.remaining_ms_header).?);
                    }
                    return .{ .status = 200, .body = try alloc.dupe(u8, "{}") };
                }
            };

            var capture = CaptureExecutor{};
            var client = ApiHttpClient.init(std.testing.allocator, capture.executor());
            _ = client.withInternalServiceAuth("cluster-secret", "cluster-a");

            capture.expected_internal = true;
            var exact = try client.executeRequest(.{ .method = .GET, .uri = "http://node:8080/internal/v1?probe=1" });
            exact.deinit(std.testing.allocator);
            const spoofed_headers = [_]http_common.RequestHeader{
                .{ .name = "x-antfly-trusted-principal", .value = "caller-controlled" },
            };
            var nested = try client.executeRequest(.{
                .method = .POST,
                .uri = "/internal/v1/groups/7/txn/prepare",
                .headers = &spoofed_headers,
            });
            nested.deinit(std.testing.allocator);

            var maintenance = try client.fetchGroupGraphMetricMaintenance("http://node:8080", 7, "docs", "{}");
            maintenance.deinit(std.testing.allocator);

            var online = try client.fetchGroupOnlineMergeIo("http://node:8080", 7, "docs", .{
                .scope = .{
                    .fence = .{ .transition_id = 1, .attempt = 1, .owner_group_id = 7, .peer_group_id = 8, .role = .merge_source, .namespace = .{ .table_id = 1, .shard_id = 7, .range_id = 7 }, .catalog_digest = @splat(1) },
                    .receiver_namespace = .{ .table_id = 1, .shard_id = 8, .range_id = 8 },
                    .consumer_epoch = 1,
                    .copy_attempt = .{ .donor_term = 1, .sequence = 1 },
                },
                .operation = .{ .status = .donor },
            }, 1000, null);
            online.deinit(std.testing.allocator);

            capture.expected_internal = false;
            var public = try client.executeRequest(.{ .method = .GET, .uri = "http://node:8080/status" });
            public.deinit(std.testing.allocator);
            var deceptive_host = try client.executeRequest(.{ .method = .GET, .uri = "http://internal.example/internal/v10/groups" });
            deceptive_host.deinit(std.testing.allocator);
            var deceptive_query = try client.executeRequest(.{ .method = .GET, .uri = "http://node:8080/status?next=/internal/v1/groups" });
            deceptive_query.deinit(std.testing.allocator);
        }

        test "api http client preserves committed visibility outcomes for forwarded raft batches" {
            const OutcomeExecutor = struct {
                body: []const u8,
                status: u16 = 202,

                fn executor(self: *@This()) http_common.RequestExecutor {
                    return .{ .ptr = self, .vtable = &.{ .execute = execute } };
                }

                fn execute(ptr: *anyopaque, alloc: std.mem.Allocator, req: http_common.HttpRequest) anyerror!http_common.HttpResponse {
                    const self: *@This() = @ptrCast(@alignCast(ptr));
                    try std.testing.expect(std.mem.endsWith(u8, req.uri, routes.Routes.routed_batch_suffix));
                    return .{ .status = self.status, .body = try alloc.dupe(u8, self.body) };
                }
            };

            var executor = OutcomeExecutor{ .body = "committed_visibility_pending" };
            var client = ApiHttpClient.init(std.testing.allocator, executor.executor());
            const forwarding: internal_batch_forwarding.Context = .{
                .remaining_ms = 425,
                .forwards_remaining = 1,
                .campaign_allowed = false,
            };
            try std.testing.expectError(error.EnrichmentRetryInProgress, client.fetchGroupBatchWithForwarding(
                "http://127.0.0.1:1",
                7,
                "docs",
                "{}",
                500,
                forwarding,
                null,
                null,
            ));
            executor.body = "committed_repair_required";
            try std.testing.expectError(error.EnrichmentWorkerFailed, client.fetchGroupBatchWithForwarding(
                "http://127.0.0.1:1",
                7,
                "docs",
                "{}",
                500,
                forwarding,
                null,
                null,
            ));
            executor.status = 400;
            executor.body = @errorName(error.UnsupportedCommitRequirement);
            try std.testing.expectError(error.UnsupportedCommitRequirement, client.fetchGroupBatchWithForwarding(
                "http://127.0.0.1:1",
                7,
                "docs",
                "{}",
                500,
                forwarding,
                null,
                null,
            ));
            executor.body = internal_batch_forwarding.invalid_batch_body;
            try std.testing.expectError(error.InvalidBatchRequest, client.fetchGroupBatchWithForwarding(
                "http://127.0.0.1:1",
                7,
                "docs",
                "{}",
                500,
                forwarding,
                null,
                null,
            ));
        }

        test "api http client rejects unsupported routed batch protocol without legacy replay" {
            const UnsupportedExecutor = struct {
                attempts: usize = 0,

                fn executor(self: *@This()) http_common.RequestExecutor {
                    return .{
                        .ptr = self,
                        .vtable = &.{ .execute = execute },
                    };
                }

                fn execute(ptr: *anyopaque, alloc: std.mem.Allocator, req: http_common.HttpRequest) anyerror!http_common.HttpResponse {
                    const self: *@This() = @ptrCast(@alignCast(ptr));
                    self.attempts += 1;
                    try std.testing.expect(std.mem.endsWith(u8, req.uri, routes.Routes.routed_batch_suffix));
                    try std.testing.expect((try internal_batch_forwarding.parse(req)) != null);
                    return .{ .status = 404, .body = try alloc.dupe(u8, "not found") };
                }
            };

            var executor = UnsupportedExecutor{};
            var client = ApiHttpClient.init(std.testing.allocator, executor.executor());
            try std.testing.expectError(error.RaftBatchForwardingUnsupported, client.fetchGroupBatchWithForwarding(
                "http://127.0.0.1:1",
                7,
                "docs",
                "{}",
                500,
                .{ .remaining_ms = 425, .forwards_remaining = 1, .campaign_allowed = false },
                null,
                null,
            ));
            try std.testing.expectEqual(@as(usize, 1), executor.attempts);
        }

        test "api http client model rotation observes manifest absence and failed reads separately" {
            const Probe = struct {
                status: u16 = 200,
                last: ?[*]u8 = null,

                fn execute(ptr: *anyopaque, _: std.mem.Allocator, _: http_common.HttpRequest) anyerror!http_common.HttpResponse {
                    const self: *@This() = @ptrCast(@alignCast(ptr));
                    const body = try std.testing.allocator.dupe(u8, "manifest");
                    self.last = body.ptr;
                    return .{ .status = self.status, .owner_allocator = std.testing.allocator, .body = body };
                }
            };
            var probe = Probe{};
            var scratch = std.heap.ArenaAllocator.init(std.testing.allocator);
            defer scratch.deinit();
            var client = ApiHttpClient.init(scratch.allocator(), .{ .ptr = &probe, .vtable = &.{ .execute = Probe.execute } });
            const url = "http://127.0.0.1:7777";
            for ([_]u16{ 404, 408, 504, 500 }) |status| {
                probe.status = status;
                const expected: anyerror = switch (status) {
                    404 => error.NotFound,
                    408, 504 => error.Timeout,
                    else => error.UnexpectedHttpStatus,
                };
                try std.testing.expectError(expected, client.fetchGroupDocumentArtifactManifest(url, 1, "docs", "one", "advice"));
                try std.testing.expectError(expected, client.fetchGroupDocumentArtifactManifestControlled(url, 1, "docs", "one", "advice", .{}));
                try std.testing.expectError(expected, client.fetchGroupDocumentArtifactManifests(url, 1, "docs", "one"));
                try std.testing.expectError(expected, client.fetchGroupDocumentArtifactManifestsControlled(url, 1, "docs", "one", .{}));
            }
            probe.status = 200;
            var response = try client.fetchGroupDocumentArtifactManifestControlled(url, 1, "docs", "one", "advice", .{});
            defer response.deinit(scratch.allocator());
            try std.testing.expect(probe.last.? == response.body.ptr);
            try std.testing.expectEqualStrings("manifest", response.body);
        }

        test "api http client model rotation defers replay only before a certified send boundary" {
            const Probe = struct {
                disposition: enum { before, after, unknown },
                fn execute(ptr: *anyopaque, _: std.mem.Allocator, req: http_common.HttpRequest) anyerror!http_common.HttpResponse {
                    const self: *@This() = @ptrCast(@alignCast(ptr));
                    const tracker = req.delivery_tracker orelse return error.TestExpectedDeliveryTracker;
                    switch (self.disposition) {
                        .before => tracker.markNotSent(),
                        .after => tracker.markMayHaveBeenSent(),
                        .unknown => {},
                    }
                    return error.ConcurrencyUnavailable;
                }
            };
            var probe = Probe{ .disposition = .before };
            var client = ApiHttpClient.init(std.testing.allocator, .{ .ptr = &probe, .vtable = &.{ .execute = Probe.execute } });
            const url = "http://127.0.0.1:7777";
            inline for (.{ .before, .after, .unknown }) |state| {
                probe.disposition = state;
                const expected = if (state == .before) error.ArtifactPublicationPending else error.ConcurrencyUnavailable;
                try std.testing.expectError(expected, client.fetchGroupDocumentArtifactRangeReprocess(url, 1, "docs", "advice", "{}"));
                try std.testing.expectError(expected, client.fetchGroupDocumentArtifactReprocess(url, 1, "docs", "one", "advice"));
            }
        }

        test "api http client requires explicit not-proposed marker and tracks delivery phase" {
            const OutcomeExecutor = struct {
                const Mode = enum {
                    unmarked_unavailable,
                    marked_not_proposed,
                    marked_decoder_unavailable,
                    unmarked_decoder_unavailable,
                    marked_producer_unavailable,
                    unmarked_producer_unavailable,
                    marked_owner_unavailable,
                    unmarked_owner_unavailable,
                    unmarked_timeout,
                    marked_timeout,
                    failure_before_send,
                    failure_after_send,
                    capacity_before_send,
                    capacity_after_send,
                    tls_before_send,
                    tls_after_send,
                    unexpected_before_send,
                    unexpected_after_send,
                    refused_after_send,
                    failure_unknown,
                };

                mode: Mode,

                fn executor(self: *@This()) http_common.RequestExecutor {
                    return .{
                        .ptr = self,
                        .vtable = &.{ .execute = execute },
                    };
                }

                fn execute(ptr: *anyopaque, alloc: std.mem.Allocator, req: http_common.HttpRequest) anyerror!http_common.HttpResponse {
                    const self: *@This() = @ptrCast(@alignCast(ptr));
                    try std.testing.expect(std.mem.endsWith(u8, req.uri, routes.Routes.routed_batch_suffix));
                    const tracker = req.delivery_tracker orelse return error.TestExpectedDeliveryTracker;
                    return switch (self.mode) {
                        .unmarked_unavailable => try http_route_helpers.textResponse(alloc, 503, "proxy unavailable"),
                        .marked_not_proposed => try http_route_helpers.textResponseWithHeaders(
                            alloc,
                            503,
                            "group leader unavailable",
                            &.{.{
                                .name = internal_batch_forwarding.outcome_header,
                                .value = internal_batch_forwarding.outcome_not_proposed_v1,
                            }},
                        ),
                        .unmarked_decoder_unavailable => try http_route_helpers.textResponse(alloc, 503, internal_batch_forwarding.backup_decoder_unavailable_body),
                        .unmarked_producer_unavailable => try http_route_helpers.textResponse(alloc, 503, internal_batch_forwarding.producer_unavailable_body),
                        .marked_owner_unavailable, .marked_decoder_unavailable, .marked_producer_unavailable => try http_route_helpers.textResponseWithHeaders(
                            alloc,
                            503,
                            switch (self.mode) {
                                .marked_owner_unavailable => internal_batch_forwarding.admission_unavailable_body,
                                .marked_producer_unavailable => internal_batch_forwarding.producer_unavailable_body,
                                else => internal_batch_forwarding.backup_decoder_unavailable_body,
                            },
                            &.{.{
                                .name = internal_batch_forwarding.outcome_header,
                                .value = internal_batch_forwarding.outcome_not_proposed_v1,
                            }},
                        ),
                        .unmarked_owner_unavailable => try http_route_helpers.textResponse(alloc, 503, internal_batch_forwarding.admission_unavailable_body),
                        .unmarked_timeout => try http_route_helpers.textResponse(alloc, 504, "request deadline exceeded"),
                        .marked_timeout => try http_route_helpers.textResponseWithHeaders(
                            alloc,
                            504,
                            "request deadline exceeded",
                            &.{.{
                                .name = internal_batch_forwarding.outcome_header,
                                .value = internal_batch_forwarding.outcome_not_proposed_v1,
                            }},
                        ),
                        .failure_before_send => {
                            tracker.markNotSent();
                            return error.OutOfMemory;
                        },
                        .failure_after_send => {
                            tracker.markMayHaveBeenSent();
                            return error.OutOfMemory;
                        },
                        .capacity_before_send => {
                            tracker.markNotSent();
                            return error.ConcurrencyUnavailable;
                        },
                        .capacity_after_send => {
                            tracker.markMayHaveBeenSent();
                            return error.ConcurrencyUnavailable;
                        },
                        .tls_before_send => {
                            tracker.markNotSent();
                            return error.TlsAlert;
                        },
                        .tls_after_send => {
                            tracker.markMayHaveBeenSent();
                            return error.TlsAlert;
                        },
                        .unexpected_before_send => {
                            tracker.markNotSent();
                            return error.Unexpected;
                        },
                        .unexpected_after_send => {
                            tracker.markMayHaveBeenSent();
                            return error.Unexpected;
                        },
                        .refused_after_send => {
                            tracker.markMayHaveBeenSent();
                            return error.ConnectionRefused;
                        },
                        .failure_unknown => return error.OutOfMemory,
                    };
                }

                fn fetch(client: *ApiHttpClient) !BatchResponse {
                    return client.fetchGroupBatchWithForwarding(
                        "http://127.0.0.1:1",
                        7,
                        "docs",
                        "{}",
                        500,
                        .{ .remaining_ms = 425, .forwards_remaining = 1, .campaign_allowed = false },
                        null,
                        null,
                    );
                }
            };

            var executor = OutcomeExecutor{ .mode = .unmarked_unavailable };
            var client = ApiHttpClient.init(std.testing.allocator, executor.executor());
            try std.testing.expectError(error.RaftBatchWriteOutcomeUnknown, OutcomeExecutor.fetch(&client));

            executor.mode = .marked_not_proposed;
            try std.testing.expectError(error.LeaderUnavailable, OutcomeExecutor.fetch(&client));

            executor.mode = .marked_producer_unavailable;
            try std.testing.expectError(error.CommitRequirementUnavailable, OutcomeExecutor.fetch(&client));
            executor.mode = .unmarked_producer_unavailable;
            try std.testing.expectError(error.RaftBatchWriteOutcomeUnknown, OutcomeExecutor.fetch(&client));

            executor.mode = .marked_decoder_unavailable;
            try std.testing.expectError(error.ApplicationDecoderUnavailable, OutcomeExecutor.fetch(&client));

            executor.mode = .unmarked_decoder_unavailable;
            try std.testing.expectError(error.RaftBatchWriteOutcomeUnknown, OutcomeExecutor.fetch(&client));

            executor.mode = .marked_owner_unavailable;
            try std.testing.expectError(error.StorageReadTemporarilyUnavailable, OutcomeExecutor.fetch(&client));

            executor.mode = .unmarked_owner_unavailable;
            try std.testing.expectError(error.RaftBatchWriteOutcomeUnknown, OutcomeExecutor.fetch(&client));

            executor.mode = .unmarked_timeout;
            try std.testing.expectError(error.RaftBatchWriteOutcomeUnknown, OutcomeExecutor.fetch(&client));

            executor.mode = .marked_timeout;
            try std.testing.expectError(error.LeaderUnavailable, OutcomeExecutor.fetch(&client));

            executor.mode = .failure_before_send;
            try std.testing.expectError(error.OutOfMemory, OutcomeExecutor.fetch(&client));

            executor.mode = .failure_after_send;
            try std.testing.expectError(error.RaftBatchWriteTransportOutcomeUnknown, OutcomeExecutor.fetch(&client));

            executor.mode = .capacity_before_send;
            try std.testing.expectError(error.LeaderUnavailable, OutcomeExecutor.fetch(&client));

            executor.mode = .capacity_after_send;
            try std.testing.expectError(error.RaftBatchWriteTransportOutcomeUnknown, OutcomeExecutor.fetch(&client));

            executor.mode = .tls_before_send;
            try std.testing.expectError(error.LeaderUnavailable, OutcomeExecutor.fetch(&client));
            executor.mode = .tls_after_send;
            try std.testing.expectError(error.RaftBatchWriteTransportOutcomeUnknown, OutcomeExecutor.fetch(&client));

            executor.mode = .unexpected_before_send;
            try std.testing.expectError(error.LeaderUnavailable, OutcomeExecutor.fetch(&client));
            executor.mode = .unexpected_after_send;
            try std.testing.expectError(error.RaftBatchWriteTransportOutcomeUnknown, OutcomeExecutor.fetch(&client));

            executor.mode = .refused_after_send;
            try std.testing.expectError(error.RaftBatchWriteTransportOutcomeUnknown, OutcomeExecutor.fetch(&client));

            executor.mode = .failure_unknown;
            try std.testing.expectError(error.RaftBatchWriteTransportOutcomeUnknown, OutcomeExecutor.fetch(&client));
        }

        test "backup clients preserve remote WAL budget failures by code" {
            const Executor = struct {
                calls: usize = 0,
                body: []const u8 = "{\"message\":\"different server wording\", \"code\":\"backup_seal_wal_budget_exceeded\"}",

                fn execute(ptr: *anyopaque, alloc: std.mem.Allocator, _: http_common.HttpRequest) !http_common.HttpResponse {
                    const self: *@This() = @ptrCast(@alignCast(ptr));
                    self.calls += 1;
                    return .{ .status = 409, .body = try alloc.dupe(u8, self.body) };
                }
            };
            var executor: Executor = .{};
            var client = ApiHttpClient.init(std.testing.allocator, .{ .ptr = &executor, .vtable = &.{ .execute = Executor.execute } });
            const uri = "http://127.0.0.1:7777";
            const control: backup_contract.BackupOperationControl = .{ .deadline_ns = std.math.maxInt(u64) };
            try std.testing.expectError(error.BackupSealWalBudgetExceeded, client.fetchBackupPinControl(uri, 1, "docs", "{}", control));
            try std.testing.expectError(error.BackupSealWalBudgetExceeded, client.fetchBackupTable(uri, "docs", "{}"));
            try std.testing.expectError(error.BackupSealWalBudgetExceeded, client.fetchClusterBackup(uri, "{}"));
            try std.testing.expectError(error.BackupSealWalBudgetExceeded, client.fetchClusterBackupFromEndpoints(&.{ uri, uri }, "{}"));
            try std.testing.expectEqual(@as(usize, 4), executor.calls);
            executor.body = "backup pin authority changed";
            try std.testing.expectError(error.CatalogChanged, client.fetchBackupPinControl(uri, 1, "docs", "{}", control));
        }

        test "fenced backup forwarding treats post-send transport failure as ambiguous" {
            const Executor = struct {
                fn iface() http_common.RequestExecutor {
                    return .{ .ptr = undefined, .vtable = &.{ .execute = execute } };
                }

                fn execute(_: *anyopaque, _: std.mem.Allocator, req: http_common.HttpRequest) anyerror!http_common.HttpResponse {
                    const tracker = req.delivery_tracker orelse return error.TestExpectedDeliveryTracker;
                    try std.testing.expectEqual(@as(usize, 7), req.headers.len);
                    try std.testing.expectEqualStrings(backup_contract.backup_fence_metadata_group_id_header, req.headers[0].name);
                    try std.testing.expectEqualStrings("3", req.headers[0].value);
                    try std.testing.expectEqualStrings(backup_contract.backup_fence_metadata_incarnation_header, req.headers[1].name);
                    try std.testing.expectEqualStrings("0123456789abcdef0123456789abcdef", req.headers[1].value);
                    try std.testing.expectEqualStrings(backup_contract.backup_fence_table_id_header, req.headers[2].name);
                    try std.testing.expectEqualStrings("7", req.headers[2].value);
                    try std.testing.expectEqualStrings(backup_contract.backup_writer_not_after_header, req.headers[6].name);
                    try std.testing.expectEqualStrings("123", req.headers[6].value);
                    tracker.markMayHaveBeenSent();
                    return error.ConnectionResetByPeer;
                }
            };

            var client = ApiHttpClient.init(std.testing.allocator, Executor.iface());
            try std.testing.expectError(error.BackupOutcomeAmbiguous, client.fetchBackupTableFenced(
                "http://127.0.0.1:7777",
                "docs",
                "{}",
                .{
                    .metadata_group_id = 3,
                    .metadata_incarnation = "0123456789abcdef0123456789abcdef".*,
                    .table_id = 7,
                    .definition_digest = @as([32]u8, @splat(0x11)),
                    .topology_range_count = 1,
                    .topology_digest = @as([32]u8, @splat(0x22)),
                    .writer_not_after_unix_ns = 123,
                },
            ));

            const Unconfirmed = struct {
                status: u16,

                fn execute(ptr: *anyopaque, _: std.mem.Allocator, _: http_common.HttpRequest) anyerror!http_common.HttpResponse {
                    const self: *@This() = @ptrCast(@alignCast(ptr));
                    return .{ .status = self.status };
                }
            };
            for ([_]u16{ 408, 500, 502, 504 }) |status| {
                var unconfirmed: Unconfirmed = .{ .status = status };
                var shard_client = ApiHttpClient.init(std.testing.allocator, .{ .ptr = &unconfirmed, .vtable = &.{ .execute = Unconfirmed.execute } });
                try std.testing.expectError(error.BackupOutcomeAmbiguous, shard_client.fetchBackupShardFenced(
                    "http://127.0.0.1:7777",
                    7001,
                    "docs",
                    "{}",
                    .{
                        .metadata_group_id = 3,
                        .metadata_incarnation = "0123456789abcdef0123456789abcdef".*,
                        .table_id = 7,
                        .definition_digest = @splat(0x11),
                        .topology_range_count = 1,
                        .topology_digest = @splat(0x22),
                        .writer_not_after_unix_ns = 123,
                    },
                    .{ .deadline_ns = platform_time.monotonicNs() + std.time.ns_per_s },
                ));
            }

            const ControlledExecutor = struct {
                fn iface() http_common.RequestExecutor {
                    return .{ .ptr = undefined, .vtable = &.{ .execute = execute } };
                }

                fn execute(_: *anyopaque, _: std.mem.Allocator, req: http_common.HttpRequest) anyerror!http_common.HttpResponse {
                    try std.testing.expect(req.timeout_ms != null and req.timeout_ms.? > 0);
                    try std.testing.expect(req.cancellation != null);
                    var saw_budget = false;
                    for (req.headers) |header| {
                        if (!std.ascii.eqlIgnoreCase(header.name, backup_contract.backup_remaining_ms_header)) continue;
                        const server_budget_ms = try std.fmt.parseUnsigned(u32, header.value, 10);
                        try std.testing.expect(server_budget_ms + backup_contract.backup_server_response_reserve_ms <= req.timeout_ms.?);
                        saw_budget = true;
                    }
                    try std.testing.expect(saw_budget);
                    req.delivery_tracker.?.markMayHaveBeenSent();
                    return error.Timeout;
                }
            };
            var controlled_client = ApiHttpClient.init(std.testing.allocator, ControlledExecutor.iface());
            try std.testing.expectError(error.BackupOutcomeAmbiguous, controlled_client.fetchBackupShardFenced(
                "http://127.0.0.1:7777",
                7001,
                "docs",
                "{}",
                .{
                    .metadata_group_id = 3,
                    .metadata_incarnation = "0123456789abcdef0123456789abcdef".*,
                    .table_id = 7,
                    .definition_digest = @as([32]u8, @splat(0x11)),
                    .topology_range_count = 1,
                    .topology_digest = @as([32]u8, @splat(0x22)),
                    .writer_not_after_unix_ns = 123,
                },
                .{ .deadline_ns = platform_time.monotonicNs() + std.time.ns_per_s },
            ));

            const StoppedExecutor = struct {
                fn iface() http_common.RequestExecutor {
                    return .{ .ptr = undefined, .vtable = &.{ .execute = execute } };
                }

                fn execute(_: *anyopaque, alloc: std.mem.Allocator, _: http_common.HttpRequest) anyerror!http_common.HttpResponse {
                    const headers = try alloc.alloc(http_common.Header, 1);
                    errdefer alloc.free(headers);
                    const name = try alloc.dupe(u8, backup_contract.backup_outcome_header);
                    errdefer alloc.free(name);
                    const value = try alloc.dupe(u8, backup_contract.backup_outcome_stopped_v1);
                    errdefer alloc.free(value);
                    headers[0] = .{
                        .name = name,
                        .value = value,
                    };
                    return .{ .status = 504, .headers = headers, .body = try alloc.dupe(u8, "backup deadline exceeded") };
                }
            };
            var stopped_client = ApiHttpClient.init(std.testing.allocator, StoppedExecutor.iface());
            try std.testing.expectError(error.Timeout, stopped_client.fetchBackupShardFenced(
                "http://127.0.0.1:7777",
                7001,
                "docs",
                "{}",
                .{
                    .metadata_group_id = 3,
                    .metadata_incarnation = "0123456789abcdef0123456789abcdef".*,
                    .table_id = 7,
                    .definition_digest = @as([32]u8, @splat(0x11)),
                    .topology_range_count = 1,
                    .topology_digest = @as([32]u8, @splat(0x22)),
                    .writer_not_after_unix_ns = 123,
                },
                .{ .deadline_ns = platform_time.monotonicNs() + std.time.ns_per_s },
            ));
        }

        test "api http client encodes merge doc identity reassignment action flag" {
            const alloc = std.testing.allocator;
            const table_contract: metadata_mod.TransitionTableContract = .{
                .table_id = 7,
                .table_name = "docs",
                .schema_json = "",
                .indexes_json = "{}",
                .source_identity = .{ .shard_id = 70, .range_id = 700 },
                .target_identity = .{ .shard_id = 71, .range_id = 701 },
            };
            const body = try encodeTransitionAction(alloc, .{ .finalize_merge = .{
                .transition_id = 8,
                .donor_group_id = 10,
                .receiver_group_id = 9,
                .allow_doc_identity_reassignment = true,
                .table_contract = table_contract,
            } });
            defer alloc.free(body);

            try std.testing.expect(std.mem.indexOf(u8, body, "\"allow_doc_identity_reassignment\":true") != null);
            try std.testing.expect(std.mem.indexOf(u8, body, "\"source_identity\":{\"shard_id\":70,\"range_id\":700}") != null);
            try std.testing.expect(std.mem.indexOf(u8, body, "\"target_identity\":{\"shard_id\":71,\"range_id\":701}") != null);
            try std.testing.expectError(
                error.InvalidTransitionTableContract,
                encodeTransitionAction(alloc, .{ .finalize_merge = .{
                    .transition_id = 8,
                    .donor_group_id = 10,
                    .receiver_group_id = 9,
                    .table_contract = table_contract,
                } }),
            );
        }

        test "api http client round-trips public status and internal capability routes" {
            const std_http_executor = @import("../raft/transport/std_http_executor.zig");
            const http_test_runtime = @import("http_test_runtime.zig");
            const http_server = @import("antfly_source_root").antfly_sources.http_server;
            const metadata_api = @import("../metadata/api.zig");

            const FakeSource = struct {
                fn iface(_: *@This()) http_server.StatusSource {
                    return .{
                        .ptr = undefined,
                        .vtable = &.{
                            .status = status,
                        },
                    };
                }

                fn status(_: *anyopaque) !metadata_api.MetadataStatus {
                    return .{
                        .metadata_group_id = 99,
                        .metrics = .{},
                        .projected_stores = 2,
                        .excluded_stores = 1,
                    };
                }
            };

            var source = FakeSource{};
            const service_secret = "http-client-capability-test-secret";
            var server = http_server.ApiHttpServer.init(std.heap.page_allocator, .{
                .internal_service_secret = service_secret,
            }, source.iface(), null, null);
            defer server.deinit();
            var listener = try http_test_runtime.Runtime.startOwned(std.heap.page_allocator, &server);
            defer listener.deinit();
            const base_uri = try listener.baseUri(std.heap.page_allocator);
            defer std.heap.page_allocator.free(base_uri);
            var executor = std_http_executor.StdHttpExecutor.init(std.heap.page_allocator, .{});
            defer executor.deinit();
            var client = ApiHttpClient.init(std.heap.page_allocator, executor.executor());
            _ = client.withInternalServiceAuth(service_secret, null);
            // Dedicated node auth must not make public endpoints require credentials.
            var status = try client.fetchClusterStatus(base_uri);
            defer status.deinit();
            try std.testing.expectEqual(cluster.ClusterHealth.degraded, status.value.health);
            // Nodes advertise the batch protocol their history apply supports.
            try std.testing.expectEqual(
                @import("../common/data_raft_protocol.zig").maximumForHistoryApply(@import("storage_source_options").control_only),
                try client.fetchDataRaftBatchProtocolVersion(base_uri, null, null),
            );
        }

        test "api http client round-trips shard median key route" {
            const std_http_executor = @import("../raft/transport/std_http_executor.zig");
            const http_test_runtime = @import("http_test_runtime.zig");
            const http_server = @import("antfly_source_root").antfly_sources.http_server;
            const metadata_api = @import("../metadata/api.zig");

            const FakeSource = struct {
                fn iface(_: *@This()) http_server.StatusSource {
                    return .{
                        .ptr = undefined,
                        .vtable = &.{
                            .status = status,
                        },
                    };
                }

                fn status(_: *anyopaque) !metadata_api.MetadataStatus {
                    return .{
                        .metadata_group_id = 99,
                        .metrics = .{},
                        .projected_stores = 1,
                    };
                }
            };

            const FakeShardDb = struct {
                fn adapter() metadata_mod.ShardDbAdapter {
                    return .{
                        .ptr = undefined,
                        .vtable = &.{
                            .fetch_median_key = fetchMedianKey,
                            .schema_index_ready = schemaIndexReady,
                        },
                    };
                }

                fn fetchMedianKey(_: *anyopaque, alloc: std.mem.Allocator, group_id: u64) !?[]u8 {
                    return switch (group_id) {
                        77 => try alloc.dupe(u8, "doc:m"),
                        88 => null,
                        else => error.UnknownGroup,
                    };
                }

                fn schemaIndexReady(_: *anyopaque, _: std.mem.Allocator, _: []const u8, group_id: u64, _: u32, _: u32) !bool {
                    return switch (group_id) {
                        77, 88 => true,
                        else => error.UnknownGroup,
                    };
                }
            };

            var source = FakeSource{};
            var server = http_server.ApiHttpServer.init(std.heap.page_allocator, .{
                .shard_db_adapter = FakeShardDb.adapter(),
                .internal_service_secret = "http-client-shard-db-test-secret",
            }, source.iface(), null, null);
            defer server.deinit();
            var listener = try http_test_runtime.Runtime.startOwned(std.heap.page_allocator, &server);
            defer listener.deinit();

            const base_uri = try listener.baseUri(std.heap.page_allocator);
            defer std.heap.page_allocator.free(base_uri);

            var executor = std_http_executor.StdHttpExecutor.init(std.heap.page_allocator, .{});
            defer executor.deinit();
            var client = ApiHttpClient.init(std.heap.page_allocator, executor.executor());
            _ = client.withInternalServiceAuth("http-client-shard-db-test-secret", null);

            const median_key = (try client.fetchGroupDbMedianKey(base_uri, 77)).?;
            defer std.heap.page_allocator.free(median_key);
            try std.testing.expectEqualStrings("doc:m", median_key);

            try std.testing.expect((try client.fetchGroupDbMedianKey(base_uri, 88)) == null);
            try std.testing.expectError(error.UnknownGroup, client.fetchGroupDbMedianKey(base_uri, 99));
        }

        test "api http client round-trips public table management routes" {
            const http_server = @import("antfly_source_root").antfly_sources.http_server;
            const std_http_executor = @import("../raft/transport/std_http_executor.zig");
            const http_test_runtime = @import("http_test_runtime.zig");
            const metadata_api = @import("../metadata/api.zig");
            const metadata_table_manager = @import("../metadata/table_manager.zig");
            const tables_api = @import("tables.zig");

            const FakeSource = struct {
                created: bool = false,
                created_table: ?@import("../metadata/table_manager.zig").TableRecord = null,
                owns_created_table: bool = false,
                indexes_json: []const u8 = "{\"full_text_index_v0\":{}}",
                range_record: @import("../metadata/table_manager.zig").RangeRecord = .{
                    .group_id = 10,
                    .table_id = 1,
                    .start_key = "",
                    .end_key = null,
                },
                empty_tables: [0]@import("../metadata/table_manager.zig").TableRecord = .{},
                empty_ranges: [0]@import("../metadata/table_manager.zig").RangeRecord = .{},
                empty_stores: [0]@import("../metadata/table_manager.zig").StoreRecord = .{},
                empty_placements: [0]@import("../raft/reconciler.zig").PlacementIntent = .{},
                empty_splits: [0]@import("../metadata/transition_state.zig").SplitTransitionRecord = .{},
                empty_merges: [0]@import("../metadata/transition_state.zig").MergeTransitionRecord = .{},

                pub fn deinit(self: *@This(), alloc: std.mem.Allocator) void {
                    if (self.owns_created_table and self.created_table != null) {
                        metadata_table_manager.freeTable(alloc, self.created_table.?);
                    }
                }

                fn tableSlice(self: *@This()) []@import("../metadata/table_manager.zig").TableRecord {
                    return @as([*]@import("../metadata/table_manager.zig").TableRecord, @ptrCast(&self.created_table.?))[0..1];
                }

                fn rangeSlice(self: *@This()) []@import("../metadata/table_manager.zig").RangeRecord {
                    return @as([*]@import("../metadata/table_manager.zig").RangeRecord, @ptrCast(&self.range_record))[0..1];
                }

                fn iface(self: *@This()) http_server.StatusSource {
                    return .{
                        .ptr = self,
                        .vtable = &.{
                            .status = status,
                            .admin_snapshot = adminSnapshot,
                            .free_admin_snapshot = freeAdminSnapshot,
                            .create_table = createTable,
                            .drop_table = dropTable,
                            .update_schema = updateSchema,
                            .mutate_schema = mutateSchema,
                            .replace_table_definition = replaceTableDefinition,
                            .drop_index = dropIndex,
                        },
                    };
                }

                fn status(_: *anyopaque) !metadata_api.MetadataStatus {
                    return .{ .metadata_group_id = 1, .metrics = .{}, .projected_stores = 1 };
                }

                fn adminSnapshot(ptr: *anyopaque) !metadata_api.AdminSnapshot {
                    const self: *@This() = @ptrCast(@alignCast(ptr));
                    return .{
                        .status = .{ .metadata_group_id = 1, .metrics = .{} },
                        .tables = if (self.created_table) |_|
                            @constCast(self.tableSlice())
                        else
                            @constCast(self.empty_tables[0..]),
                        .ranges = if (self.created)
                            @constCast(self.rangeSlice())
                        else
                            @constCast(self.empty_ranges[0..]),
                        .stores = @constCast(self.empty_stores[0..]),
                        .placement_intents = @constCast(self.empty_placements[0..]),
                        .split_transitions = @constCast(self.empty_splits[0..]),
                        .merge_transitions = @constCast(self.empty_merges[0..]),
                    };
                }

                fn freeAdminSnapshot(_: *anyopaque, _: *metadata_api.AdminSnapshot) void {}

                pub fn createTable(ptr: *anyopaque, _: std.mem.Allocator, table_name: []const u8, req: @import("tables.zig").CreateTableRequest) !void {
                    const self: *@This() = @ptrCast(@alignCast(ptr));
                    self.created = true;
                    _ = table_name;
                    _ = req;
                    self.created_table = .{
                        .table_id = 1,
                        .name = "docs",
                        .description = "docs table",
                        .schema_json = "{\"kind\":\"demo\"}",
                        .indexes_json = self.indexes_json,
                        .replication_sources_json = "[]",
                        .placement_role = "data",
                    };
                    self.owns_created_table = false;
                }

                pub fn dropTable(ptr: *anyopaque, alloc: std.mem.Allocator, _: []const u8) !void {
                    const self: *@This() = @ptrCast(@alignCast(ptr));
                    if (self.owns_created_table and self.created_table != null) {
                        metadata_table_manager.freeTable(alloc, self.created_table.?);
                    }
                    self.created = false;
                    self.created_table = null;
                    self.owns_created_table = false;
                }

                pub fn updateSchema(ptr: *anyopaque, alloc: std.mem.Allocator, _: []const u8, schema_json: []const u8) !void {
                    const self: *@This() = @ptrCast(@alignCast(ptr));
                    if (self.created_table) |*table| {
                        const updated = try tables_api.applySchemaUpdateRecord(alloc, table, schema_json);
                        if (self.owns_created_table) metadata_table_manager.freeTable(alloc, table.*);
                        table.* = updated;
                        self.indexes_json = updated.indexes_json;
                        self.owns_created_table = true;
                    }
                }

                fn mutateSchema(
                    ptr: *anyopaque,
                    alloc: std.mem.Allocator,
                    _: []const u8,
                    mode: tables_api.SchemaMutationMode,
                    body: []const u8,
                    expected_version: ?u32,
                ) !tables_api.SchemaMutationResult {
                    const self: *@This() = @ptrCast(@alignCast(ptr));
                    const current = self.created_table orelse return error.TableNotFound;
                    if (expected_version) |expected| {
                        if (try tables_api.schemaVersion(current.schema_json) != expected)
                            return error.SchemaVersionChanged;
                    }
                    const updated = try tables_api.applySchemaMutationRecord(alloc, &current, mode, body);
                    const version = try tables_api.schemaVersion(updated.schema_json);
                    const response_schema = try alloc.dupe(u8, updated.schema_json);
                    errdefer alloc.free(response_schema);
                    if (self.owns_created_table) metadata_table_manager.freeTable(alloc, current);
                    self.created_table = updated;
                    self.indexes_json = updated.indexes_json;
                    self.owns_created_table = true;
                    return .{
                        .version = version,
                        .schema_json = response_schema,
                    };
                }

                pub fn createIndex(ptr: *anyopaque, alloc: std.mem.Allocator, _: []const u8, index_name: []const u8, index_json: []const u8) !void {
                    const self: *@This() = @ptrCast(@alignCast(ptr));
                    const next = try @import("indexes.zig").addIndexToTableIndexesJson(alloc, self.indexes_json, index_name, index_json);
                    if (!std.mem.eql(u8, self.indexes_json, "{\"full_text_index_v0\":{}}")) alloc.free(self.indexes_json);
                    self.indexes_json = next;
                    if (self.created_table) |*table| table.indexes_json = self.indexes_json;
                }

                fn replaceTableDefinition(ptr: *anyopaque, expected: metadata_table_manager.TableRecord, replacement: metadata_table_manager.TableRecord) !void {
                    const self: *@This() = @ptrCast(@alignCast(ptr));
                    const current = self.created_table orelse return error.TableNotFound;
                    if (!metadata_table_manager.tableDefinitionsEqual(current, expected)) return error.TableGenerationChanged;
                    const next = try metadata_table_manager.cloneTable(std.heap.page_allocator, replacement);
                    if (self.owns_created_table) metadata_table_manager.freeTable(std.heap.page_allocator, current);
                    self.created_table = next;
                    self.indexes_json = next.indexes_json;
                    self.owns_created_table = true;
                }

                pub fn dropIndex(ptr: *anyopaque, alloc: std.mem.Allocator, _: []const u8, index_name: []const u8) !void {
                    const self: *@This() = @ptrCast(@alignCast(ptr));
                    const next = (try @import("indexes.zig").removeIndexFromTableIndexesJson(alloc, self.indexes_json, index_name)) orelse return error.IndexNotFound;
                    if (!std.mem.eql(u8, self.indexes_json, "{\"full_text_index_v0\":{}}")) alloc.free(self.indexes_json);
                    self.indexes_json = next;
                    if (self.created_table) |*table| table.indexes_json = self.indexes_json;
                }
            };

            var source = FakeSource{};
            defer source.deinit(std.heap.page_allocator);
            var server = http_server.ApiHttpServer.init(std.heap.page_allocator, .{}, source.iface(), null, null);
            defer server.deinit();
            var listener = try http_test_runtime.Runtime.startOwned(std.heap.page_allocator, &server);
            defer listener.deinit();

            const base_uri = try listener.baseUri(std.heap.page_allocator);
            defer std.heap.page_allocator.free(base_uri);

            var executor = std_http_executor.StdHttpExecutor.init(std.heap.page_allocator, .{});
            defer executor.deinit();
            var client = ApiHttpClient.init(std.heap.page_allocator, executor.executor());

            const create_body = try test_contract_helpers.encodeCreateTableRequest(std.testing.allocator, "docs table");
            defer std.testing.allocator.free(create_body);
            var created = try client.createTable(base_uri, "docs", create_body);
            defer created.deinit(std.heap.page_allocator);
            var parsed_created = try parseJsonBody(metadata_openapi.TableStatus, std.testing.allocator, created.body);
            defer parsed_created.deinit();
            try std.testing.expectEqualStrings("docs", parsed_created.value.name);
            try std.testing.expectEqualStrings("docs table", parsed_created.value.description.?);
            try std.testing.expect(parsed_created.value.indexes.map.get("full_text_index_v0") != null);

            var listed = try client.fetchTables(base_uri, null);
            defer listed.deinit(std.heap.page_allocator);
            var parsed_listed = try parseJsonBody([]metadata_openapi.TableStatus, std.testing.allocator, listed.body);
            defer parsed_listed.deinit();
            try std.testing.expectEqual(@as(usize, 1), parsed_listed.value.len);
            try std.testing.expectEqualStrings("docs", parsed_listed.value[0].name);
            try std.testing.expect(parsed_listed.value[0].indexes.map.get("full_text_index_v0") != null);

            var detail = try client.fetchTable(base_uri, "docs");
            defer detail.deinit(std.heap.page_allocator);
            var parsed_detail = try parseJsonBody(metadata_openapi.TableStatus, std.testing.allocator, detail.body);
            defer parsed_detail.deinit();
            try std.testing.expectEqualStrings("docs", parsed_detail.value.name);
            try std.testing.expect(parsed_detail.value.indexes.map.get("full_text_index_v0") != null);

            const schema_body = try test_contract_helpers.encodeSchemaUpdateRequest(std.testing.allocator);
            defer std.testing.allocator.free(schema_body);
            var updated = try client.updateTableSchema(base_uri, "docs", schema_body);
            defer updated.deinit(std.heap.page_allocator);
            var parsed_updated = try parseJsonBody(metadata_openapi.TableStatus, std.testing.allocator, updated.body);
            defer parsed_updated.deinit();
            try std.testing.expect(parsed_updated.value.schema.?.document_schemas != null);

            var indexes = try client.fetchTableIndexes(base_uri, "docs");
            defer indexes.deinit(std.heap.page_allocator);
            var parsed_indexes = try parseJsonBody([]metadata_openapi.IndexStatus, std.testing.allocator, indexes.body);
            defer parsed_indexes.deinit();
            try std.testing.expectEqual(@as(usize, 2), parsed_indexes.value.len);
            const full_text_v0 = switch (parsed_indexes.value[0].config) {
                .created_full_text_index => |config| config,
                else => return error.TestExpectedEqual,
            };
            const full_text_v1 = switch (parsed_indexes.value[1].config) {
                .created_full_text_index => |config| config,
                else => return error.TestExpectedEqual,
            };
            try std.testing.expectEqualStrings("full_text_index_v0", full_text_v0.name);
            try std.testing.expectEqualStrings("full_text", full_text_v0.type);
            try std.testing.expectEqualStrings("full_text_index_v1", full_text_v1.name);
            try std.testing.expectEqualStrings("full_text", full_text_v1.type);

            var index = try client.fetchTableIndex(base_uri, "docs", "full_text_index_v0");
            defer index.deinit(std.heap.page_allocator);
            var parsed_index = try parseJsonBody(metadata_openapi.IndexStatus, std.testing.allocator, index.body);
            defer parsed_index.deinit();
            const full_text_index = switch (parsed_index.value.config) {
                .created_full_text_index => |config| config,
                else => return error.TestExpectedEqual,
            };
            try std.testing.expectEqualStrings("full_text", full_text_index.type);

            const index_body = try test_contract_helpers.encodeCreateIndexRequest(std.testing.allocator, "embed_idx");
            defer std.testing.allocator.free(index_body);
            var created_index = try client.createTableIndex(base_uri, "docs", "embed_idx", index_body);
            defer created_index.deinit(std.heap.page_allocator);

            var index_after_create = try client.fetchTableIndex(base_uri, "docs", "embed_idx");
            defer index_after_create.deinit(std.heap.page_allocator);
            var parsed_index_after_create = try parseJsonBody(metadata_openapi.IndexStatus, std.testing.allocator, index_after_create.body);
            defer parsed_index_after_create.deinit();
            const embeddings_index = switch (parsed_index_after_create.value.config) {
                .created_embeddings_index => |config| config,
                else => return error.TestExpectedEqual,
            };
            try std.testing.expectEqualStrings("embeddings", embeddings_index.type);

            var dropped_index = try client.deleteTableIndex(base_uri, "docs", "embed_idx");
            defer dropped_index.deinit(std.heap.page_allocator);

            var dropped = try client.dropTable(base_uri, "docs");
            defer dropped.deinit(std.heap.page_allocator);
        }

        test "api http client round-trips public transaction commit route" {
            const http_server = @import("antfly_source_root").antfly_sources.http_server;
            const std_http_executor = @import("../raft/transport/std_http_executor.zig");
            const http_test_runtime = @import("http_test_runtime.zig");
            const metadata_api = @import("../metadata/api.zig");
            const raft_mod = @import("../raft/mod.zig");
            const table_reads = @import("antfly_source_root").antfly_sources.table_reads;
            const table_writes = @import("antfly_source_root").antfly_sources.table_writes;

            const alloc = std.testing.allocator;
            var path_tmp = try TestDirectory.init("antfly-api-http-client-txn");
            defer path_tmp.cleanup();
            const path = path_tmp.path();
            var io_impl = std.Io.Threaded.init(std.heap.page_allocator, .{});
            defer io_impl.deinit();
            std.Io.Dir.cwd().deleteTree(io_impl.io(), path) catch {};

            var db = try db_mod.DB.open(alloc, path, .{ .identity_namespace = .{ .table_id = 1, .shard_id = 1, .range_id = 1 }, .online_source_authority = .native });
            defer {
                db.close();
                std.Io.Dir.cwd().deleteTree(io_impl.io(), path) catch {};
            }
            try db.batch(.{
                .writes = &.{.{ .key = "doc:a", .value = "{\"title\":\"alpha\"}" }},
                .timestamp_ns = 11,
            });

            var read_source = table_reads.BoundTableReadSource.init("docs", 1, &db, raft_mod.read_gate.alreadyReadSafeBarrier());
            var write_source = table_writes.BoundTableWriteSource.init("docs", &db);

            const FakeSource = struct {
                fn iface(_: *@This()) http_server.StatusSource {
                    return .{
                        .ptr = undefined,
                        .vtable = &.{
                            .status = status,
                        },
                    };
                }

                fn status(_: *anyopaque) !metadata_api.MetadataStatus {
                    return .{ .metadata_group_id = 1, .metrics = .{}, .projected_stores = 1 };
                }
            };

            var source = FakeSource{};
            var server = http_server.ApiHttpServer.init(std.heap.page_allocator, .{}, source.iface(), read_source.source(), write_source.source());
            defer server.deinit();
            var listener = try http_test_runtime.Runtime.startOwned(std.heap.page_allocator, &server);
            defer listener.deinit();

            const base_uri = try listener.baseUri(std.heap.page_allocator);
            defer std.heap.page_allocator.free(base_uri);

            var executor = std_http_executor.StdHttpExecutor.init(std.heap.page_allocator, .{});
            defer executor.deinit();
            var client = ApiHttpClient.init(std.heap.page_allocator, executor.executor());

            const batch_body = try test_contract_helpers.normalizeBatchRequest(std.testing.allocator, "{\"inserts\":{\"doc:a\":{\"title\":\"beta\"}}}");
            defer std.testing.allocator.free(batch_body);
            const commit_body = try test_contract_helpers.encodeTransactionCommitRequest(
                std.testing.allocator,
                &.{.{ .table_name = "docs", .key = "doc:a", .version = "11" }},
                &.{.{ .table_name = "docs", .batch_json = batch_body }},
                null,
            );
            defer std.testing.allocator.free(commit_body);

            var committed = try client.fetchTransactionCommit(base_uri, commit_body);
            defer committed.deinit(std.heap.page_allocator);
            try std.testing.expectEqual(@as(u16, 200), committed.status);
            var parsed_commit = try std.json.parseFromSlice(transactions_api.CommitResponse, std.testing.allocator, committed.body, .{});
            defer parsed_commit.deinit();
            try std.testing.expectEqualStrings("committed", parsed_commit.value.status);

            const stale_body = try test_contract_helpers.encodeTransactionCommitRequest(
                std.testing.allocator,
                &.{.{ .table_name = "docs", .key = "doc:a", .version = "11" }},
                &.{.{ .table_name = "docs", .batch_json = batch_body }},
                null,
            );
            defer std.testing.allocator.free(stale_body);

            var aborted = try client.fetchTransactionCommit(base_uri, stale_body);
            defer aborted.deinit(std.heap.page_allocator);
            try std.testing.expectEqual(@as(u16, 409), aborted.status);
            var parsed_abort = try std.json.parseFromSlice(transactions_api.CommitResponse, std.testing.allocator, aborted.body, .{});
            defer parsed_abort.deinit();
            try std.testing.expectEqualStrings("aborted", parsed_abort.value.status);
            const stateless_conflict = parsed_abort.value.conflict.?;
            try std.testing.expectEqualStrings("docs", stateless_conflict.table);
            try std.testing.expectEqualStrings("doc:a", stateless_conflict.key);
            try std.testing.expectEqual(@as(?u64, 11), stateless_conflict.expected_version);
            try std.testing.expect(stateless_conflict.current_version != null);
            try std.testing.expect(stateless_conflict.current_version.? > 11);
            // The read-set preflight detects this conflict before participant prepare.
            try std.testing.expect(stateless_conflict.participant == null);
        }

        test "api http client round-trips long-lived public transaction session routes" {
            const http_server = @import("antfly_source_root").antfly_sources.http_server;
            const std_http_executor = @import("../raft/transport/std_http_executor.zig");
            const http_test_runtime = @import("http_test_runtime.zig");
            const metadata_api = @import("../metadata/api.zig");
            const table_reads = @import("antfly_source_root").antfly_sources.table_reads;
            const table_writes = @import("antfly_source_root").antfly_sources.table_writes;
            const raft_mod = @import("../raft/mod.zig");

            const alloc = std.testing.allocator;
            var path_tmp = try TestDirectory.init("antfly-api-http-client-session-txn");
            defer path_tmp.cleanup();
            const path = path_tmp.path();
            var io_impl = std.Io.Threaded.init(std.heap.page_allocator, .{});
            defer io_impl.deinit();
            std.Io.Dir.cwd().deleteTree(io_impl.io(), path) catch {};

            var db = try db_mod.DB.open(alloc, path, .{});
            defer {
                db.close();
                std.Io.Dir.cwd().deleteTree(io_impl.io(), path) catch {};
            }
            try db.batch(.{
                .writes = &.{.{ .key = "doc:a", .value = "{\"title\":\"alpha\"}" }},
                .timestamp_ns = 7,
            });

            var read_source = table_reads.BoundTableReadSource.init("docs", 1, &db, raft_mod.read_gate.alreadyReadSafeBarrier());
            var table_source = table_writes.BoundTableWriteSource.init("docs", &db);

            const FakeSource = struct {
                fn iface(_: *@This()) http_server.StatusSource {
                    return .{
                        .ptr = undefined,
                        .vtable = &.{
                            .status = status,
                        },
                    };
                }

                fn status(_: *anyopaque) !metadata_api.MetadataStatus {
                    return .{ .metadata_group_id = 1, .metrics = .{}, .projected_stores = 1 };
                }
            };

            var source = FakeSource{};
            var server = http_server.ApiHttpServer.init(alloc, .{}, source.iface(), read_source.source(), table_source.source());
            defer server.deinit();
            var listener = try http_test_runtime.Runtime.startOwned(alloc, &server);
            defer listener.deinit();

            const base_uri = try listener.baseUri(alloc);
            defer alloc.free(base_uri);

            var executor = std_http_executor.StdHttpExecutor.init(alloc, .{});
            defer executor.deinit();
            var client = ApiHttpClient.init(alloc, executor.executor());

            const begin_body = try test_contract_helpers.encodeTransactionBeginRequest(alloc, "write");
            defer alloc.free(begin_body);
            var begin = try client.fetchTransactionBegin(base_uri, begin_body);
            defer begin.deinit(alloc);
            var parsed_begin = try std.json.parseFromSlice(transactions_api.BeginResponse, alloc, begin.body, .{});
            defer parsed_begin.deinit();
            const txn_id_hex = parsed_begin.value.transaction_id;

            const read_stage_body = try test_contract_helpers.encodeTransactionStageReadRequest(alloc, "docs", "doc:a", "7");
            defer alloc.free(read_stage_body);
            var read_stage = try client.fetchTransactionSessionRead(base_uri, txn_id_hex, read_stage_body);
            defer read_stage.deinit(alloc);
            try std.testing.expectEqual(@as(u16, 200), read_stage.status);
            var parsed_read_stage = try std.json.parseFromSlice(transactions_api.StageReadResponse, alloc, read_stage.body, .{});
            defer parsed_read_stage.deinit();
            try std.testing.expectEqualStrings("staged", parsed_read_stage.value.status);
            try std.testing.expectEqualStrings("docs", parsed_read_stage.value.snapshot.table);
            try std.testing.expectEqualStrings("doc:a", parsed_read_stage.value.snapshot.key);
            try std.testing.expectEqualStrings("7", parsed_read_stage.value.snapshot.version);
            try std.testing.expectEqualStrings("alpha", parsed_read_stage.value.snapshot.document.object.get("title").?.string);

            const write_stage_body = try test_contract_helpers.encodeTransactionStageWriteRequest(alloc, "docs", "doc:a", "{\"title\":\"delta\"}");
            defer alloc.free(write_stage_body);
            var write_stage = try client.fetchTransactionSessionWrite(base_uri, txn_id_hex, write_stage_body);
            defer write_stage.deinit(alloc);
            try std.testing.expectEqual(@as(u16, 200), write_stage.status);

            var session_info = try client.fetchTransactionSessionInfo(base_uri, txn_id_hex);
            defer session_info.deinit(alloc);
            try std.testing.expectEqual(@as(u16, 200), session_info.status);
            var parsed_session_info = try std.json.parseFromSlice(transactions_api.SessionDetailsResponse, alloc, session_info.body, .{});
            defer parsed_session_info.deinit();
            try std.testing.expectEqualStrings(txn_id_hex, parsed_session_info.value.transaction_id);
            try std.testing.expectEqual(@as(usize, 1), parsed_session_info.value.staged_table_count);
            try std.testing.expectEqual(@as(usize, 1), parsed_session_info.value.staged_read_count);
            try std.testing.expectEqual(@as(usize, 1), parsed_session_info.value.staged_write_count);
            try std.testing.expectEqual(@as(usize, 1), parsed_session_info.value.read_snapshot_count);
            try std.testing.expectEqual(false, parsed_session_info.value.durable);
            try std.testing.expectEqual(@as(usize, 1), parsed_session_info.value.tables.len);
            try std.testing.expectEqual(@as(usize, 1), parsed_session_info.value.read_snapshots.len);
            try std.testing.expectEqualStrings("docs", parsed_session_info.value.read_snapshots[0].table);
            try std.testing.expectEqualStrings("doc:a", parsed_session_info.value.read_snapshots[0].key);
            try std.testing.expectEqual(@as(u64, 7), parsed_session_info.value.read_snapshots[0].version);
            try std.testing.expectEqualStrings("docs", parsed_session_info.value.tables[0].table);
            try std.testing.expectEqual(@as(usize, 1), parsed_session_info.value.tables[0].staged_read_count);
            try std.testing.expectEqual(@as(usize, 1), parsed_session_info.value.tables[0].staged_write_count);
            try std.testing.expectEqual(@as(usize, 0), parsed_session_info.value.savepoint_ids.len);

            var session_list = try client.fetchTransactionSessions(base_uri);
            defer session_list.deinit(alloc);
            try std.testing.expectEqual(@as(u16, 200), session_list.status);
            var parsed_session_list = try std.json.parseFromSlice(transactions_api.SessionListResponse, alloc, session_list.body, .{});
            defer parsed_session_list.deinit();
            try std.testing.expectEqual(@as(usize, 1), parsed_session_list.value.sessions.len);

            var savepoint = try client.fetchTransactionSessionSavepoint(base_uri, txn_id_hex);
            defer savepoint.deinit(alloc);
            try std.testing.expectEqual(@as(u16, 200), savepoint.status);
            var parsed_savepoint = try std.json.parseFromSlice(transactions_api.SavepointStatusResponse, alloc, savepoint.body, .{});
            defer parsed_savepoint.deinit();
            const savepoint_id = parsed_savepoint.value.savepoint_id;

            var session_info_with_savepoint = try client.fetchTransactionSessionInfo(base_uri, txn_id_hex);
            defer session_info_with_savepoint.deinit(alloc);
            var parsed_session_info_with_savepoint = try std.json.parseFromSlice(transactions_api.SessionDetailsResponse, alloc, session_info_with_savepoint.body, .{});
            defer parsed_session_info_with_savepoint.deinit();
            try std.testing.expectEqual(@as(usize, 1), parsed_session_info_with_savepoint.value.read_snapshots.len);
            try std.testing.expectEqual(@as(usize, 1), parsed_session_info_with_savepoint.value.savepoint_ids.len);
            try std.testing.expectEqual(savepoint_id, parsed_session_info_with_savepoint.value.savepoint_ids[0]);

            const delete_stage_committed = try test_contract_helpers.encodeTransactionStageDeleteRequest(alloc, "docs", "doc:a");
            defer alloc.free(delete_stage_committed);
            var delete_stage_committed_resp = try client.fetchTransactionSessionDelete(base_uri, txn_id_hex, delete_stage_committed);
            defer delete_stage_committed_resp.deinit(alloc);
            try std.testing.expectEqual(@as(u16, 200), delete_stage_committed_resp.status);

            var rollback = try client.fetchTransactionSessionRollback(base_uri, txn_id_hex, savepoint_id);
            defer rollback.deinit(alloc);
            try std.testing.expectEqual(@as(u16, 200), rollback.status);

            var committed = try client.fetchTransactionSessionCommit(base_uri, txn_id_hex, "");
            defer committed.deinit(alloc);
            try std.testing.expectEqual(@as(u16, 200), committed.status);
            var parsed_committed = try std.json.parseFromSlice(transactions_api.SessionCommitResponse, alloc, committed.body, .{});
            defer parsed_committed.deinit();
            try std.testing.expectEqualStrings("committed", parsed_committed.value.status);
            try std.testing.expectEqualStrings(txn_id_hex, parsed_committed.value.transaction_id);

            var commit_again = try client.fetchTransactionSessionCommit(base_uri, txn_id_hex, "");
            defer commit_again.deinit(alloc);
            try std.testing.expectEqual(@as(u16, 200), commit_again.status);
            var parsed_commit_again = try std.json.parseFromSlice(transactions_api.SessionCommitResponse, alloc, commit_again.body, .{});
            defer parsed_commit_again.deinit();
            try std.testing.expectEqualStrings("committed", parsed_commit_again.value.status);
            try std.testing.expectEqualStrings(txn_id_hex, parsed_commit_again.value.transaction_id);

            var abort_begin = try client.fetchTransactionBegin(base_uri, "{}");
            defer abort_begin.deinit(alloc);
            var parsed_abort_begin = try std.json.parseFromSlice(transactions_api.BeginResponse, alloc, abort_begin.body, .{});
            defer parsed_abort_begin.deinit();
            const abort_txn_id_hex = parsed_abort_begin.value.transaction_id;

            const delete_stage_body = try test_contract_helpers.encodeTransactionStageDeleteRequest(alloc, "docs", "doc:a");
            defer alloc.free(delete_stage_body);
            var delete_stage = try client.fetchTransactionSessionDelete(base_uri, abort_txn_id_hex, delete_stage_body);
            defer delete_stage.deinit(alloc);
            try std.testing.expectEqual(@as(u16, 200), delete_stage.status);

            var aborted = try client.fetchTransactionAbort(base_uri, abort_txn_id_hex);
            defer aborted.deinit(alloc);
            try std.testing.expectEqual(@as(u16, 200), aborted.status);

            var cleanup = try client.fetchTransactionSessionCleanup(base_uri, std.math.maxInt(u64));
            defer cleanup.deinit(alloc);
            try std.testing.expectEqual(@as(u16, 200), cleanup.status);
            var parsed_cleanup = try std.json.parseFromSlice(transactions_api.SessionCleanupResponse, alloc, cleanup.body, .{});
            defer parsed_cleanup.deinit();
            try std.testing.expectEqual(@as(usize, 1), parsed_cleanup.value.removed);
        }

        test "api http client maps group txn resolve decision conflicts" {
            const std_http_executor = @import("../raft/transport/std_http_executor.zig");
            const http_test_runtime = @import("http_test_runtime.zig");
            const http_server = @import("antfly_source_root").antfly_sources.http_server;
            const metadata_api = @import("../metadata/api.zig");

            const FakeSource = struct {
                fn iface(_: *@This()) http_server.StatusSource {
                    return .{
                        .ptr = undefined,
                        .vtable = &.{
                            .status = status,
                        },
                    };
                }

                fn status(_: *anyopaque) !metadata_api.MetadataStatus {
                    return .{ .metadata_group_id = 1, .metrics = .{}, .projected_stores = 1 };
                }
            };

            const FakeWrites = struct {
                fn source(_: *@This()) table_writes_api.TableWriteSource {
                    return .{
                        .ptr = undefined,
                        .vtable = &.{
                            .batch = batch,
                            .commit_transaction = commitTransaction,
                            .commit_transaction_with_id = commitTransactionWithId,
                            .txn_begin_group_local = beginGroup,
                            .txn_prepare_group_local = prepareGroup,
                            .txn_resolve_group_local = resolveGroup,
                            .txn_status_group_local = statusGroup,
                        },
                    };
                }

                fn batch(_: *anyopaque, _: std.mem.Allocator, _: []const u8, _: db_mod.types.BatchRequest) anyerror!?void {
                    return error.UnsupportedOperation;
                }

                pub fn commitTransaction(
                    _: *anyopaque,
                    _: std.mem.Allocator,
                    _: []const txn_api.TableCommitRequest,
                    _: db_mod.types.SyncLevel,
                ) anyerror!?txn_api.CommitOutcome {
                    return error.UnsupportedOperation;
                }

                fn commitTransactionWithId(
                    _: *anyopaque,
                    _: std.mem.Allocator,
                    _: db_mod.types.TxnId,
                    _: u64,
                    _: []const txn_api.TableCommitRequest,
                    _: db_mod.types.SyncLevel,
                ) anyerror!?txn_api.CommitOutcome {
                    return error.UnsupportedOperation;
                }

                fn beginGroup(_: *anyopaque, _: std.mem.Allocator, _: u64, _: []const u8, _: db_mod.types.TxnId, _: u64, _: u64, _: bool, _: []const []const u8) anyerror!?void {
                    return error.UnsupportedOperation;
                }

                fn prepareGroup(_: *anyopaque, _: std.mem.Allocator, _: u64, _: []const u8, _: db_mod.types.TxnId, _: u64, _: db_mod.types.TransactionIntentRequest) anyerror!?void {
                    return error.UnsupportedOperation;
                }

                fn resolveGroup(_: *anyopaque, _: std.mem.Allocator, group_id: u64, table_name: []const u8, _: db_mod.types.TxnId, _: db_mod.types.TxnStatus, _: u64, _: u64, _: db_mod.types.SyncLevel) anyerror!?void {
                    try std.testing.expectEqual(@as(u64, 7001), group_id);
                    try std.testing.expectEqualStrings("docs", table_name);
                    return error.DecisionConflict;
                }

                fn statusGroup(_: *anyopaque, _: std.mem.Allocator, _: u64, _: []const u8, _: db_mod.types.TxnId) anyerror!?db_mod.types.TxnStatus {
                    return error.UnsupportedOperation;
                }
            };

            const alloc = std.testing.allocator;
            var source = FakeSource{};
            var writes = FakeWrites{};
            var server = http_server.ApiHttpServer.init(alloc, .{
                .internal_service_secret = "http-client-txn-test-secret",
            }, source.iface(), null, writes.source());
            defer server.deinit();
            var listener = try http_test_runtime.Runtime.startOwned(alloc, &server);
            defer listener.deinit();

            const base_uri = try listener.baseUri(alloc);
            defer alloc.free(base_uri);

            var executor = std_http_executor.StdHttpExecutor.init(alloc, .{});
            defer executor.deinit();
            var client = ApiHttpClient.init(alloc, executor.executor());
            _ = client.withInternalServiceAuth("http-client-txn-test-secret", null);

            const txn_id = try txn_api.parseTxnIdHex("00112233445566778899aabbccddeeff");
            const body = try txn_api.encodeTxnResolveRequest(alloc, .{
                .txn_id = txn_id,
                .status = .committed,
                .commit_version = 10_001,
            });
            defer alloc.free(body);

            try std.testing.expectError(error.DecisionConflict, client.fetchGroupTxnResolve(base_uri, 7001, "docs", body));
        }

        test "api http client transports txn resolve cancellation and visibility reason" {
            const CompletionExecutor = struct {
                body: []const u8,
                status: u16 = 202,
                unknown: bool = false,
                expected_timeout_ms: ?u32 = null,
                expected_suffix: []const u8 = routes.Routes.txn_resolve_suffix,

                fn executor(self: *@This()) http_common.RequestExecutor {
                    return .{ .ptr = self, .vtable = &.{ .execute = execute } };
                }

                fn execute(ptr: *anyopaque, alloc: std.mem.Allocator, req: http_common.HttpRequest) anyerror!http_common.HttpResponse {
                    const self: *@This() = @ptrCast(@alignCast(ptr));
                    try std.testing.expect(std.mem.endsWith(u8, req.uri, self.expected_suffix));
                    try std.testing.expectEqual(std.mem.eql(u8, self.expected_suffix, routes.Routes.txn_resolve_suffix), req.cancellation != null);
                    try std.testing.expectEqual(self.expected_timeout_ms, req.timeout_ms);
                    const remaining = req.header(@import("antfly_public_limits").Execution.timeout_header);
                    if (self.expected_timeout_ms) |ms| {
                        const cap = @import("antfly_public_limits").Execution.max_timeout_ms;
                        try std.testing.expectEqual(@min(ms, cap), try std.fmt.parseUnsigned(u32, remaining orelse return error.TestUnexpectedResult, 10));
                    } else try std.testing.expect(remaining == null);
                    if (self.unknown) return @import("http_route_helpers.zig").textResponseWithHeaders(alloc, self.status, self.body, &.{
                        .{ .name = internal_batch_forwarding.outcome_header, .value = internal_batch_forwarding.outcome_unknown_v1 },
                    });
                    return .{ .status = self.status, .body = try alloc.dupe(u8, self.body) };
                }
            };

            const a = std.testing.allocator;
            const proof = txn_contract.DecisionReceipt{ .logical_hex = @splat('1'), .identity_hex = @splat('2') };
            const reply = try std.json.Stringify.valueAlloc(a, .{ .decision_receipt = proof }, .{});
            defer a.free(reply);
            var executor = CompletionExecutor{ .status = 200, .body = reply };
            var client = ApiHttpClient.init(a, executor.executor());
            var cancellation = http_common.RequestCancellation{};
            var receipt: ?txn_contract.DecisionReceipt = null;
            // The transport frees its response immediately, including on a
            // successful recovery via another voter.
            _ = try client.fetchGroupTxnResolveReceipt("http://127.0.0.1:1", 7, "docs", "{}", null, &cancellation, &receipt);
            try std.testing.expectEqualDeep(proof, receipt.?);
            receipt = null;
            executor.expected_timeout_ms = 100;
            executor.body = "{}";
            _ = try client.fetchGroupTxnResolveReceipt("http://127.0.0.1:1", 7, "docs", "{}", 100, &cancellation, &receipt);
            try std.testing.expect(receipt == null);
            executor.body = reply;
            executor.unknown = true;
            try std.testing.expectError(error.RaftBatchWriteOutcomeUnknown, client.fetchGroupTxnResolveReceipt("http://127.0.0.1:1", 7, "docs", "{}", 100, &cancellation, &receipt));
            try std.testing.expect(receipt == null);
            executor = .{ .body = "committed_visibility_pending" };
            try std.testing.expectError(
                error.CommitVisibilityNotSatisfied,
                client.fetchGroupTxnResolveWithControl("http://127.0.0.1:1", 7, "docs", "{}", &cancellation),
            );
            executor.body = "committed_repair_required";
            try std.testing.expectError(
                error.EnrichmentWorkerFailed,
                client.fetchGroupTxnResolveWithControl("http://127.0.0.1:1", 7, "docs", "{}", &cancellation),
            );
            try std.testing.expectError(error.DeadlineExceeded, client.fetchGroupTxnResolveWithControlAndTimeout("http://127.0.0.1:1", 7, "docs", "{}", 0, &cancellation));
            executor.expected_timeout_ms = 137;
            try std.testing.expectError(
                error.EnrichmentWorkerFailed,
                client.fetchGroupTxnResolveWithControlAndTimeout("http://127.0.0.1:1", 7, "docs", "{}", 137, &cancellation),
            );
            const uri = "http://127.0.0.1:1";
            try std.testing.expectError(error.DeadlineExceeded, client.fetchGroupTxnAcknowledge(uri, 7, "docs", "{}", 0, null));
            try std.testing.expectError(error.DeadlineExceeded, client.fetchGroupTxnAcknowledgeMany(uri, 7, "docs", "{}", 0, null));
            for ([_]struct { status: u16, body: []const u8, unknown: bool = false, failure: anyerror }{
                .{ .status = 504, .body = "request deadline exceeded", .failure = error.DeadlineExceeded },
                .{ .status = 504, .body = "transaction outcome unknown", .unknown = true, .failure = error.RaftBatchWriteOutcomeUnknown },
                .{ .status = 409, .body = "write outcome unknown", .unknown = true, .failure = error.RaftBatchWriteOutcomeUnknown },
                .{ .status = 404, .body = "not found", .unknown = true, .failure = error.RaftBatchWriteOutcomeUnknown },
                .{ .status = 504, .body = "gateway timeout", .failure = error.UnexpectedHttpStatus },
                .{ .status = 408, .body = "request canceled", .failure = error.Canceled },
                .{ .status = 503, .body = "storage read temporarily unavailable", .failure = error.StorageReadTemporarilyUnavailable },
                .{ .status = 503, .body = "group leader unavailable", .failure = error.GroupLeaderUnavailable },
                .{ .status = 409, .body = "decision conflict", .failure = error.DecisionConflict },
                .{ .status = 405, .body = "method not allowed", .failure = error.UnsupportedOperation },
                .{ .status = 500, .body = "internal server error", .failure = error.UnexpectedHttpStatus },
                .{ .status = 202, .body = "pending", .failure = error.UnexpectedHttpStatus },
            }) |case| {
                executor = .{ .status = case.status, .body = case.body, .unknown = case.unknown };
                try std.testing.expectError(case.failure, client.fetchGroupTxnResolveWithControl(uri, 7, "docs", "{}", &cancellation));
                executor.expected_timeout_ms = 137;
                executor.expected_suffix = routes.Routes.txn_acknowledge_suffix;
                try std.testing.expectError(case.failure, client.fetchGroupTxnAcknowledge(uri, 7, "docs", "{}", 137, null));
                executor.expected_suffix = routes.Routes.txn_acknowledge_many_suffix;
                try std.testing.expectError(case.failure, client.fetchGroupTxnAcknowledgeMany(uri, 7, "docs", "{}", 137, null));
            }

            // Only the newer batched route treats a bare 404 as a
            // missing peer capability. An ordinary ACK names a missing group.
            executor = .{ .status = 404, .body = "not found", .expected_suffix = routes.Routes.txn_acknowledge_suffix };
            try std.testing.expectError(error.UnknownGroup, client.fetchGroupTxnAcknowledge(uri, 7, "docs", "{}", null, null));
            executor.expected_suffix = routes.Routes.txn_acknowledge_many_suffix;
            try std.testing.expectError(error.UnsupportedOperation, client.fetchGroupTxnAcknowledgeMany(uri, 7, "docs", "{}", null, null));

            // Keep the caller's transport timeout even when the server
            // clamps its application budget to the largest supported value.
            const long = std.math.maxInt(u32);
            executor = .{ .status = 200, .body = "{}", .expected_suffix = routes.Routes.txn_acknowledge_suffix, .expected_timeout_ms = long };
            var single = try client.fetchGroupTxnAcknowledge(uri, 7, "docs", "{}", long, null);
            defer single.deinit(std.testing.allocator);
            executor.expected_suffix = routes.Routes.txn_acknowledge_many_suffix;
            var many = try client.fetchGroupTxnAcknowledgeMany(uri, 7, "docs", "{}", long, null);
            defer many.deinit(std.testing.allocator);
        }

        test "api http client preserves transaction size admission failures" {
            const Executor = struct {
                fn execute(_: *anyopaque, alloc: std.mem.Allocator, _: http_common.HttpRequest) anyerror!http_common.HttpResponse {
                    return .{ .status = 413, .body = try alloc.dupe(u8, "transaction exceeds preparation capacity") };
                }
            };
            var marker: u8 = 0;
            var client = ApiHttpClient.init(std.testing.allocator, .{ .ptr = &marker, .vtable = &.{ .execute = Executor.execute } });
            try std.testing.expectError(error.TransactionTooLarge, client.fetchGroupTxnPrepare("http://127.0.0.1:1", 7, "docs", "{}"));
        }

        test "table mutation outcomes preserve committed nonterminal success" {
            const alloc = std.testing.allocator;
            try std.testing.expectEqual(
                TableMutationOutcome.applied,
                try tableMutationOutcome(alloc, 200, "{}"),
            );
            try std.testing.expectEqual(
                TableMutationOutcome.applied,
                try tableMutationOutcome(alloc, 204, ""),
            );
            try std.testing.expectEqual(
                TableMutationOutcome.committed_visibility_pending,
                try tableMutationOutcome(alloc, 202, "{\"status\":\"committed_visibility_pending\",\"poll_after_ms\":50}"),
            );
            try std.testing.expectEqual(
                TableMutationOutcome.committed_superseded,
                try tableMutationOutcome(alloc, 202, "{\"status\":\"committed_superseded\"}"),
            );
            try std.testing.expectEqual(
                TableMutationOutcome.committed_repair_required,
                try tableMutationOutcome(alloc, 202, "{\"status\":\"committed_repair_required\"}"),
            );
            try std.testing.expectEqual(
                TableMutationOutcome.committed_repair_unavailable,
                try tableMutationOutcome(alloc, 202, "{\"status\":\"committed_repair_unavailable\"}"),
            );
            try std.testing.expectEqual(
                TableMutationOutcome.committed_unknown,
                try tableMutationOutcome(alloc, 202, "{\"status\":\"future_outcome\"}"),
            );
            try std.testing.expectEqual(
                TableMutationOutcome.committed_unknown,
                try tableMutationOutcome(alloc, 202, "not-json"),
            );
            try std.testing.expectError(
                error.UnexpectedHttpStatus,
                tableMutationOutcome(alloc, 500, "{}"),
            );
        }
    };
    return Suite;
}
comptime {
    if (@import("builtin").is_test) _ = consumer_tests;
}

fn z17RepeatString(comptime bytes: []const u8, comptime repetitions: usize) *const [bytes.len * repetitions:0]u8 {
    const result = comptime blk: {
        @setEvalBranchQuota(@intCast(@min(std.math.maxInt(u32), 100000 +| (repetitions *| 16))));
        var repeated: [bytes.len * repetitions:0]u8 = undefined;
        for (0..repetitions) |i| @memcpy(repeated[i * bytes.len ..][0..bytes.len], bytes);
        repeated[bytes.len * repetitions] = 0;
        break :blk repeated;
    };
    return &result;
}

test "api http client preserves group query capability errors" {
    const Executor = struct {
        status: u16 = 400,
        body: []const u8 = "UnsupportedQueryRequest",
        fn execute(ptr: *anyopaque, alloc: std.mem.Allocator, _: http_common.HttpRequest) anyerror!http_common.HttpResponse {
            const self: *@This() = @ptrCast(@alignCast(ptr));
            return .{ .status = self.status, .body = try alloc.dupe(u8, self.body) };
        }
    };
    var executor: Executor = .{};
    var client = ApiHttpClient.init(std.testing.allocator, .{ .ptr = &executor, .vtable = &.{ .execute = Executor.execute } });
    try std.testing.expectError(error.UnsupportedQueryRequest, client.fetchGroupQueryWithControl("http://owner", 7, "docs", "{}", null, null));
    executor.body = "unknown private failure";
    try std.testing.expectError(error.UnexpectedHttpStatus, client.fetchGroupQueryWithControl("http://owner", 7, "docs", "{}", null, null));
    executor.status = 422;
    try std.testing.expectError(error.UnexpectedHttpStatus, client.fetchGroupQueryWithControl("http://owner", 7, "docs", "{}", null, null));
    try std.testing.expectError(error.UnexpectedHttpStatus, client.fetchGroupVectorWorkerWithControl("http://owner", 7, "docs", "{}", null, null));
    executor.body = "UnsupportedHierarchyGrouping";
    try std.testing.expectError(error.UnsupportedHierarchyGrouping, client.fetchGroupQueryWithControl("http://owner", 7, "docs", "{}", null, null));
    try std.testing.expectError(error.UnsupportedHierarchyGrouping, client.fetchGroupVectorWorkerWithControl("http://owner", 7, "docs", "{}", null, null));
    executor.body = "ValueSearchLimitExceeded";
    try std.testing.expectError(error.ValueSearchLimitExceeded, client.fetchGroupQueryWithControl("http://owner", 7, "docs", "{}", null, null));
    executor.body = "ValueSearchRequiresScan";
    try std.testing.expectError(error.ValueSearchRequiresScan, client.fetchGroupQueryWithControl("http://owner", 7, "docs", "{}", null, null));
}

test "public graph metric borrowed wire edge batch endpoint capability" {
    const Fake = struct {
        calls: usize = 0,
        fn execute(ptr: *anyopaque, a: std.mem.Allocator, request: http_common.HttpRequest) !http_common.HttpResponse {
            const self: *@This() = @ptrCast(@alignCast(ptr));
            self.calls += 1;
            try std.testing.expect(std.mem.endsWith(u8, request.uri, "/internal/v1/groups/7/tables/docs/graph-edges-batch"));
            return .{ .status = 404, .body = try a.dupe(u8, "unsupported") };
        }
    };
    var fake = Fake{};
    var client = ApiHttpClient.init(std.testing.allocator, .{ .ptr = &fake, .vtable = &.{ .execute = Fake.execute } });
    try std.testing.expectError(error.GraphEdgesBatchUnsupported, client.fetchGroupGraphEdgesBatchWithControl("http://example.test", 7, "docs", "{}", null, null));
    try std.testing.expectEqual(@as(usize, 1), fake.calls);
}

test "raft batch round trips external transaction rejection identities across owner HTTP phases" {
    const errors = @import("external_transaction_errors.zig");
    inline for (@typeInfo(errors.Error).error_set.error_names.?) |name| {
        const expected = @field(errors.Error, name);
        try std.testing.expectEqual(expected, errors.classify(expected).?);
        try std.testing.expectEqual(expected, errors.decode(name).?);
        try std.testing.expectEqual(expected, remoteGroupConflictError(name));
        try std.testing.expectEqual(expected, remoteGroupTxnPrepareConflictError(name));
        try std.testing.expectEqual(expected, remoteGroupTxnResolveConflictError(name));
    }
    for ([_]anyerror{ error.GraphCycle, error.GraphConstraintCapacity, error.GraphConstraintNotReady, error.GraphConstraintOwnerChanged, error.GraphConstraintRevisionChanged }) |reason| {
        try std.testing.expectEqual(reason, remoteGroupConflictError(@errorName(reason)));
        try std.testing.expectEqual(reason, remoteGroupTxnPrepareConflictError(@errorName(reason)));
    }
    try std.testing.expect(errors.classify(error.OutOfMemory) == null);
    try std.testing.expect(errors.decode("forged outcome") == null);
}

test "SQL relation lifetime routed maintenance bounds HTTP timeout by inherited native deadline" {
    const a = std.testing.allocator;
    const Fixture = struct {
        calls: usize = 0,
        fn execute(ptr: *anyopaque, alloc: std.mem.Allocator, request: http_common.HttpRequest) !http_common.HttpResponse {
            const self: *@This() = @ptrCast(@alignCast(ptr));
            self.calls += 1;
            try std.testing.expect(request.header(internal_service_auth.header_name) != null);
            try std.testing.expect(request.header(route_metadata_api.catalog_route_fence_header) != null);
            const millis = try std.fmt.parseUnsigned(u32, request.header(route_metadata_api.catalog_route_deadline_ms_header).?, 10);
            try std.testing.expect(millis > 0 and millis <= 25);
            try std.testing.expectEqual(@as(?u32, millis), request.timeout_ms);
            try std.testing.expectEqualStrings("{}", request.body);
            return .{ .status = 200, .body = try alloc.dupe(u8, "{}") };
        }
    };
    var fixture: Fixture = .{};
    var client = ApiHttpClient.init(a, .{ .ptr = &fixture, .vtable = &.{ .execute = Fixture.execute } });
    _ = client.withInternalServiceAuth("0123456789abcdef0123456789abcdef", "maintenance-test");
    var fence: route_metadata_api.CatalogRouteFence = .{ .metadata_group_id = 1, .catalog_revision = 2, .table_id = 3, .topology_epoch = 4, .route = .{ .group_id = 5, .range_id = 6, .identity_namespace = .{ .table_id = 3, .shard_id = 5, .range_id = 6 }, .execution = .{ .native_local = .{ .kind = .unlogged, .owner_node_id = 7, .owner_store_id = 9, .generation_instance = @splat(3), .data_generation = 4 } } }, .admission_deadline_ns = platform_time.monotonicNs() + 25 * std.time.ns_per_ms };
    var response = try client.fetchGroupSqlMaintenanceRoutedWithCancellation("http://owner", fence, 5, "docs", "{}", null);
    defer response.deinit(a);
    try std.testing.expectEqual(@as(usize, 1), fixture.calls);
    fence.admission_deadline_ns = 0;
    try std.testing.expectError(error.DeadlineExceeded, client.fetchGroupSqlMaintenanceRoutedWithCancellation("http://owner", fence, 5, "docs", "{}", null));
    try std.testing.expectEqual(@as(usize, 1), fixture.calls);
}

test "SQL relation lifetime buffered and streamed envelopes bind exact owner trigger body generation and command and release on failure" {
    const a = std.testing.allocator;
    const authority = @import("antfly_local_sources").common_relation_owner_authority;
    const trigger = @import("antfly_local_sources").common_trigger_preparation_authority;
    const persistence = @import("antfly_local_sources").common_topology_records.RelationPersistence;
    const Fixture = struct {
        const secret = "owner-stream-authority-secret";
        const issuer = "stream-test";
        owner: persistence.Owner = .{ .issuer_node_id = 1, .connection_id = @splat(1), .wire_epoch = @splat(2), .execution_instance = @splat(3), .connection_generation = 4, .principal_digest = @splat(5) },
        actual: persistence.Descriptor = undefined,
        calls: usize = 0,
        minted: usize = 0,
        changed_body: bool = false,
        command: [32]u8 = @splat(7),
        purpose: authority.Purpose = .prepare,
        fn sign(raw: *anyopaque, alloc: std.mem.Allocator, owner: persistence.Owner, scope: authority.Scope) anyerror![]u8 {
            const fixture: *@This() = @ptrCast(@alignCast(raw));
            fixture.minted += 1;
            return authority.sign(alloc, secret, issuer, owner, scope, 100);
        }
        fn signTrigger(_: *anyopaque, alloc: std.mem.Allocator, scope: trigger.Scope) anyerror![]u8 {
            return trigger.sign(alloc, secret, issuer, scope, 100);
        }
        fn validate(fixture: *@This(), alloc: std.mem.Allocator, request: http_common.HttpRequest) !void {
            fixture.calls += 1;
            try std.testing.expect(request.header(internal_service_auth.header_name) != null);
            try std.testing.expectEqualStrings("prepared-read", request.header(@import("prepared_query_routing.zig").header_name).?);
            try std.testing.expectEqualStrings("unchanged", request.header("X-Ordinary").?);
            try std.testing.expectEqual(@as(?u32, 50), request.timeout_ms);
            const encoded_route = request.header(route_metadata_api.catalog_route_fence_header) orelse return error.TestMissingCapturedRoute;
            var route = try std.json.parseFromSlice(route_metadata_api.CatalogRouteFence, alloc, encoded_route, .{});
            defer route.deinit();
            try std.testing.expectEqual(@as(u64, 5), route.value.route.group_id);
            try std.testing.expect(route.value.admission_relation_minter == null);
            try std.testing.expectEqualStrings("50", request.header(route_metadata_api.catalog_route_deadline_ms_header) orelse return error.TestMissingCapturedBudget);
            const body = if (fixture.changed_body) "substituted" else request.body;
            const scope: authority.Scope = .{ .purpose = fixture.purpose, .table_id = 3, .group_id = 5, .descriptor_fingerprint = try fixture.actual.fingerprint(), .body_digest = authority.bodyDigest(body), .command_fence_digest = fixture.command };
            const owner = try authority.verify(alloc, secret, issuer, scope, fixture.actual, 101, request.header(authority.header) orelse return error.Forbidden);
            try std.testing.expect(fixture.owner.eql(owner));
            try std.testing.expectEqualStrings(&std.fmt.bytesToHex(fixture.command, .lower), request.header(authority.command_digest_header).?);
            _ = try trigger.verify(alloc, secret, issuer, .{ .purpose = if (fixture.purpose == .prepare) .prepare else .batch, .table_id = 3, .group_id = 5, .table_fingerprint = @splat(8), .receipts_digest = @splat(9), .body_digest = trigger.bodyDigest(body), .command_fence_digest = fixture.command }, 101, request.header(trigger.header) orelse return error.Forbidden);
            try std.testing.expectEqualStrings(&std.fmt.bytesToHex(fixture.command, .lower), request.header(trigger.command_digest_header).?);
        }
        fn execute(raw: *anyopaque, alloc: std.mem.Allocator, request: http_common.HttpRequest) anyerror!http_common.HttpResponse {
            const fixture: *@This() = @ptrCast(@alignCast(raw));
            try fixture.validate(alloc, request);
            return .{ .status = 200, .body = try alloc.dupe(u8, "{}") };
        }
        fn stream(raw: *anyopaque, alloc: std.mem.Allocator, request: http_common.HttpRequest, writer: http_common.StreamWriter) anyerror!bool {
            const fixture: *@This() = @ptrCast(@alignCast(raw));
            try fixture.validate(alloc, request);
            try writer.start(alloc, .{ .status = 200 });
            try writer.writeAll("streamed");
            try writer.flush();
            return true;
        }
    };
    const Sink = struct {
        started: usize = 0,
        bytes: usize = 0,
        reject: bool = false,
        fn start(raw: *anyopaque, _: std.mem.Allocator, response: http_common.StreamingResponse) anyerror!void {
            const sink: *@This() = @ptrCast(@alignCast(raw));
            try std.testing.expectEqual(@as(u16, 200), response.status);
            sink.started += 1;
        }
        fn write(raw: *anyopaque, bytes: []const u8) anyerror!void {
            const sink: *@This() = @ptrCast(@alignCast(raw));
            if (sink.reject) return error.Canceled;
            sink.bytes += bytes.len;
        }
        fn flush(_: *anyopaque) anyerror!void {}
        fn writer(sink: *@This()) http_common.StreamWriter {
            return .{ .ptr = sink, .vtable = &.{ .start = start, .write_all = write, .flush = flush } };
        }
    };
    var fixture: Fixture = .{};
    fixture.actual = .{ .kind = .temporary, .owner_node_id = 7, .owner_store_id = 9, .generation_instance = @splat(3), .data_generation = 4, .owner = fixture.owner };
    const captured: route_metadata_api.CatalogRouteFence = .{ .metadata_group_id = 1, .catalog_revision = 2, .table_id = 3, .topology_epoch = 4, .route = .{ .group_id = 5, .range_id = 6, .identity_namespace = .{ .table_id = 3, .shard_id = 5, .range_id = 6 }, .execution = .{ .native_local = fixture.actual } }, .admission_relation_minter = .{ .ptr = &fixture, .owner = fixture.owner, .command_fence_digest = fixture.command, .sign_fn = Fixture.sign }, .admission_trigger_minter = .{ .ptr = &fixture, .table_id = 3, .table_fingerprint = @splat(8), .receipts_digest = @splat(9), .command_fence_digest = fixture.command, .sign_fn = Fixture.signTrigger } };
    var client = ApiHttpClient.init(a, .{ .ptr = &fixture, .vtable = &.{ .execute = Fixture.execute, .execute_stream = Fixture.stream } });
    _ = client.withInternalServiceAuth("node-auth-key", "node-test");
    client.relation_owner_route = captured;
    client.relation_owner_purpose = .prepare;
    client.prepared_query_routing = "prepared-read";
    const request: http_common.HttpRequest = .{ .method = .POST, .uri = "http://owner/internal/v1/groups/5/tables/docs/query", .body = "{\"exact\":true}", .headers = &.{.{ .name = "X-Ordinary", .value = "unchanged" }}, .timeout_ms = 50 };
    var sink: Sink = .{};
    var response = try client.executeRequest(request);
    response.deinit(a);
    try std.testing.expectEqual(@as(?bool, true), try client.executeRequestStream(request, sink.writer()));
    try std.testing.expectEqual(@as(usize, 1), sink.started);
    try std.testing.expectEqual(@as(usize, 8), sink.bytes);
    // Hosted streaming scans use read purpose; mutation preparation uses the
    // distinct prepare purpose above. Both pass through the same envelope.
    fixture.purpose = .read;
    client.relation_owner_purpose = .read;
    try std.testing.expectEqual(@as(?bool, true), try client.executeRequestStream(request, sink.writer()));
    // Both body-key manifest arms carry the real final envelope, captured
    // route and bounded deadline. Changing an operation/key/body after mint
    // fails the same actual OwnerGrant verifier used by the receiver.
    inline for (.{ @import("http_routes.zig").DocumentReadRequest.Operation.manifest, @import("http_routes.zig").DocumentReadRequest.Operation.manifests }) |op| {
        const body = try @import("http_routes.zig").DocumentReadRequest.encode(a, op, "binary\x00key", "", if (op == .manifest) "chunks" else "");
        defer a.free(body);
        var manifest_request = request;
        manifest_request.uri = "http://owner/internal/v1/groups/5/tables/docs/document-read";
        manifest_request.body = body;
        var accepted = try client.executeRequest(manifest_request);
        accepted.deinit(a);
        fixture.changed_body = true;
        try std.testing.expectError(error.Forbidden, client.executeRequest(manifest_request));
        fixture.changed_body = false;
    }
    fixture.purpose = .prepare;
    client.relation_owner_purpose = .prepare;
    // Verification uses the actual received body/current generation, not the
    // signer's captured values. Neither mismatch may reach a stream callback.
    fixture.changed_body = true;
    try std.testing.expectError(error.Forbidden, client.executeRequest(request));
    try std.testing.expectError(error.Forbidden, client.executeRequestStream(request, sink.writer()));
    fixture.changed_body = false;
    fixture.actual.data_generation += 1;
    try std.testing.expectError(error.Forbidden, client.executeRequest(request));
    try std.testing.expectError(error.Forbidden, client.executeRequestStream(request, sink.writer()));
    fixture.actual.data_generation -= 1;
    const before = fixture.calls;
    client.relation_owner_route.?.admission_relation_minter = null;
    try std.testing.expectError(error.SqlTemporaryRelationNotOwned, client.executeRequest(request));
    try std.testing.expectError(error.SqlTemporaryRelationNotOwned, client.executeRequestStream(request, sink.writer()));
    client.relation_owner_route = captured;
    client.relation_owner_route.?.admission_relation_minter.?.owner.wire_epoch = @splat(99);
    try std.testing.expectError(error.SqlTemporaryRelationNotOwned, client.executeRequest(request));
    try std.testing.expectError(error.SqlTemporaryRelationNotOwned, client.executeRequestStream(request, sink.writer()));
    try std.testing.expectEqual(before, fixture.calls);
    client.relation_owner_route = captured;
    sink.reject = true;
    try std.testing.expectError(error.Canceled, client.executeRequestStream(request, sink.writer()));
    // testing.allocator verifies all envelope headers/tokens are released on
    // both receiver rejection and downstream writer failure.
    sink.reject = false;
    try std.testing.expectEqual(@as(?bool, true), try client.executeRequestStream(request, sink.writer()));
    // No streaming callback means a bounded fallback may be selected by the
    // caller. Its independently minted buffered request uses the same body.
    client.executor.vtable = &.{ .execute = Fixture.execute };
    try std.testing.expectEqual(@as(?bool, null), try client.executeRequestStream(request, sink.writer()));
    var fallback = try client.executeRequest(request);
    fallback.deinit(a);
    var public = request;
    public.uri = "http://owner/db/v1/query";
    const calls = fixture.calls;
    try std.testing.expectError(error.Forbidden, client.executeRequest(public));
    try std.testing.expectError(error.Forbidden, client.executeRequestStream(public, sink.writer()));
    try std.testing.expectEqual(calls, fixture.calls);
}

test "SQL relation lifetime envelope keeps ordinary public wire and stream fallback unchanged" {
    const authority = @import("antfly_local_sources").common_relation_owner_authority;
    const trigger = @import("antfly_local_sources").common_trigger_preparation_authority;
    const Spy = struct {
        calls: usize = 0,
        fn check(spy: *@This(), request: http_common.HttpRequest) !void {
            spy.calls += 1;
            try std.testing.expectEqualStrings("opaque exact body", request.body);
            try std.testing.expectEqual(@as(usize, 1), request.headers.len);
            try std.testing.expectEqualStrings("keep", request.header("X-Ordinary").?);
            try std.testing.expect(request.header(authority.header) == null);
            try std.testing.expect(request.header(trigger.header) == null);
            try std.testing.expect(request.header(internal_service_auth.header_name) == null);
            try std.testing.expect(request.header(@import("prepared_query_routing.zig").header_name) == null);
        }
        fn execute(raw: *anyopaque, _: std.mem.Allocator, request: http_common.HttpRequest) anyerror!http_common.HttpResponse {
            const spy: *@This() = @ptrCast(@alignCast(raw));
            try spy.check(request);
            return .{ .status = 200, .body = &.{} };
        }
        fn stream(raw: *anyopaque, _: std.mem.Allocator, request: http_common.HttpRequest, _: http_common.StreamWriter) anyerror!bool {
            const spy: *@This() = @ptrCast(@alignCast(raw));
            try spy.check(request);
            return false;
        }
        fn start(_: *anyopaque, _: std.mem.Allocator, _: http_common.StreamingResponse) anyerror!void {
            return error.TestUnexpectedResult;
        }
        fn write(_: *anyopaque, _: []const u8) anyerror!void {
            return error.TestUnexpectedResult;
        }
        fn flush(_: *anyopaque) anyerror!void {
            return error.TestUnexpectedResult;
        }
    };
    const a = std.testing.allocator;
    var spy: Spy = .{};
    var client = ApiHttpClient.init(a, .{ .ptr = &spy, .vtable = &.{ .execute = Spy.execute, .execute_stream = Spy.stream } });
    _ = client.withInternalServiceAuth("node-key", "node");
    client.prepared_query_routing = "internal-only";
    const request: http_common.HttpRequest = .{ .method = .POST, .uri = "http://owner/db/v1/query", .body = "opaque exact body", .headers = &.{.{ .name = "X-Ordinary", .value = "keep" }} };
    var response = try client.executeRequest(request);
    response.deinit(a);
    const writer: http_common.StreamWriter = .{ .ptr = &spy, .vtable = &.{ .start = Spy.start, .write_all = Spy.write, .flush = Spy.flush } };
    try std.testing.expectEqual(@as(?bool, false), try client.executeRequestStream(request, writer));
    try std.testing.expectEqual(@as(usize, 2), spy.calls);
}

test "SQL native lock lookup transports captured route and rejects unacknowledged reader" {
    const a = std.testing.allocator;
    const Probe = struct {
        expected: ?[]const u8 = null,
        ack: bool = true,
        expected_budget: u32 = 17,
        calls: usize = 0,
        fn execute(raw: *anyopaque, alloc: std.mem.Allocator, request: http_common.HttpRequest) !http_common.HttpResponse {
            const self: *@This() = @ptrCast(@alignCast(raw));
            self.calls += 1;
            if (self.expected) |expected| {
                try std.testing.expectEqualStrings(expected, request.header(route_metadata_api.catalog_route_fence_header) orelse return error.TestMissingCapturedRoute);
                const budget = try std.fmt.parseUnsigned(u32, request.header(route_metadata_api.catalog_route_deadline_ms_header) orelse return error.TestMissingCapturedDeadline, 10);
                try std.testing.expectEqual(self.expected_budget, budget);
            } else {
                try std.testing.expect(request.header(route_metadata_api.catalog_route_fence_header) == null);
                try std.testing.expect(request.header(route_metadata_api.catalog_route_deadline_ms_header) == null);
            }
            const headers = if (self.ack) try alloc.alloc(http_common.Header, 1) else try alloc.alloc(http_common.Header, 0);
            if (self.ack) headers[0] = .{ .name = try alloc.dupe(u8, route_metadata_api.catalog_route_fence_ack_header), .value = try alloc.dupe(u8, route_metadata_api.catalog_route_fence_ack_value) };
            return .{ .status = 200, .body = try alloc.dupe(u8, "{}"), .headers = headers };
        }
    };
    const fence: route_metadata_api.CatalogRouteFence = .{ .metadata_group_id = 1, .catalog_revision = 2, .table_id = 3, .topology_epoch = 4, .route = .{ .group_id = 72, .range_id = 272, .identity_namespace = .{ .table_id = 3, .shard_id = 172, .range_id = 272 }, .execution = .{ .native_local = .{ .kind = .unlogged, .owner_node_id = 7, .owner_store_id = 9, .generation_instance = @splat(3), .data_generation = 4 } } } };
    const encoded = try std.json.Stringify.valueAlloc(a, fence, .{});
    defer a.free(encoded);
    var probe: Probe = .{ .expected = encoded };
    var client = ApiHttpClient.init(a, .{ .ptr = &probe, .vtable = &.{ .execute = Probe.execute } });
    var response = try client.fetchGroupLookupWithOptions("http://owner", 72, "docs", "", null, "read_index", 17, null, .{ .catalog_route_fence = fence, .sql_lock_query_json = "lock-control" });
    response.deinit(a);
    for ([_]u32{ 0, std.math.maxInt(u32) }) |timeout| {
        probe.expected_budget = if (timeout == 0) 1 else route_metadata_api.catalog_route_max_deadline_ms;
        var bounded = try client.fetchGroupLookupWithOptions("http://owner", 72, "docs", "", null, "read_index", timeout, null, .{ .catalog_route_fence = fence, .sql_lock_query_json = "lock-control" });
        bounded.deinit(a);
    }
    probe.expected_budget = 17;
    probe.ack = false;
    try std.testing.expectError(error.CatalogRouteFenceUnsupported, client.fetchGroupLookupWithOptions("http://owner", 72, "docs", "", null, "read_index", 17, null, .{ .catalog_route_fence = fence, .sql_lock_query_json = "lock-control" }));
    try std.testing.expectError(error.IdentityNamespaceMismatch, client.fetchGroupLookupWithOptions("http://owner", 172, "docs", "", null, "read_index", null, null, .{ .catalog_route_fence = fence }));
    try std.testing.expectEqual(@as(usize, 4), probe.calls);
    probe.expected = null;
    var ordinary = try client.fetchGroupLookupWithOptions("http://owner", 72, "docs", "", null, "read_index", null, null, .{});
    defer ordinary.deinit(a);
}

/// Stop counting early and avoid constructing a potentially enormous escaped
/// URL. Small keys retain the legacy GET transport during rolling upgrades.
fn documentKeyNeedsBody(key: []const u8) bool {
    var bytes: usize = 0;
    for (key) |c| {
        bytes += if (std.ascii.isAlphanumeric(c) or c == '-' or c == '_' or c == '.' or c == '~') @as(usize, 1) else 3;
        if (bytes > 1024) return true;
    }
    return false;
}

fn remoteArtifactReprocessError(status: u16, body: []const u8) anyerror {
    if (status == 503 and std.mem.eql(u8, body, "artifact replay not submitted")) return error.ArtifactReplayNotSubmitted;
    if (status == 503 and std.mem.eql(u8, body, "artifact publication pending")) return error.ArtifactPublicationPending;
    return error.UnexpectedHttpStatus;
}

test "privacy reprocess transport preserves pending catalog retries without accepting unrelated failures" {
    try std.testing.expectEqual(error.ArtifactReplayNotSubmitted, remoteArtifactReprocessError(503, "artifact replay not submitted"));
    try std.testing.expectEqual(error.UnexpectedHttpStatus, remoteArtifactReprocessError(500, "artifact replay not submitted"));
    try std.testing.expectEqual(error.ArtifactPublicationPending, remoteArtifactReprocessError(503, "artifact publication pending"));
    try std.testing.expectEqual(error.UnexpectedHttpStatus, remoteArtifactReprocessError(500, "artifact publication pending"));
    try std.testing.expectEqual(error.UnexpectedHttpStatus, remoteArtifactReprocessError(503, "internal server error"));
}

test "table retirement preparation transport reuses strict private schema route without replay" {
    const a = std.testing.allocator;
    const preparation = @import("table_retirement_preparation.zig");
    const schema_preparation = @import("schema_validation/preparation.zig");
    const request: preparation.Request = .{ .lookup = .{ .group = 2188, .table = 3, .id = @splat(1) }, .expected_revision = 1, .effects = .{ .digest = @splat(2), .root_table = 3, .survivors = 0, .counters = 0, .views = 0 }, .metadata_incarnation = "11111111111111111111111111111111".*, .table_id = 3, .owner_group_id = 7, .namespace = .{ .table_id = 3, .shard_id = 72, .range_id = 172 } };
    const Fixture = struct {
        calls: usize = 0,
        mode: enum { valid, foreign_allocator, wrong_media, changed, lost_reply } = .valid,
        fn execute(raw: *anyopaque, alloc: std.mem.Allocator, value: http_common.HttpRequest) !http_common.HttpResponse {
            const self: *@This() = @ptrCast(@alignCast(raw));
            self.calls += 1;
            try std.testing.expectEqual(http_common.Method.POST, value.method);
            try std.testing.expect(std.mem.endsWith(u8, value.uri, "/groups/7/tables/items%2Fquoted/schema-validation-prepare"));
            try std.testing.expect(value.header(internal_service_auth.header_name) != null);
            const budget = try std.fmt.parseUnsigned(u32, value.header(schema_preparation.remaining_ms_header).?, 10);
            try std.testing.expect(budget > 0 and budget <= 1000);
            try std.testing.expectEqual(@as(?u32, budget), value.timeout_ms);
            try std.testing.expectEqual(@as(?usize, preparation.max_response_bytes), value.max_response_bytes);
            var parsed = try std.json.parseFromSlice(struct { retirement: preparation.Request }, alloc, value.body, .{ .ignore_unknown_fields = false });
            defer parsed.deinit();
            try std.testing.expectEqualDeep(request, parsed.value.retirement);
            // Old strict schema receivers reject this new alternative.
            try std.testing.expectError(error.UnknownField, std.json.parseFromSlice(schema_preparation.Request, alloc, value.body, .{ .ignore_unknown_fields = false }));
            if (self.mode == .lost_reply) return error.ConnectionResetByPeer;
            if (self.mode == .changed) return .{ .status = 409, .body = try alloc.dupe(u8, "changed") };
            const owner = if (self.mode == .foreign_allocator) std.heap.page_allocator else alloc;
            const media = try owner.dupe(u8, if (self.mode == .wrong_media) "text/plain" else "application/json");
            errdefer owner.free(media);
            // Opaque bytes here prove transport ownership, not native truth;
            // the consumer must call Response.requireFor on the actual result.
            return .{ .status = 200, .owner_allocator = owner, .content_type = media, .body = try owner.dupe(u8, "{}") };
        }
    };
    var fixture: Fixture = .{};
    var client = ApiHttpClient.init(a, .{ .ptr = &fixture, .vtable = &.{ .execute = Fixture.execute } });
    try std.testing.expectError(error.Unauthorized, client.fetchTableRetirementPreparation("http://owner", 7, "items/quoted", request, .{}));
    try std.testing.expectEqual(@as(usize, 0), fixture.calls);
    _ = client.withInternalServiceAuth("retirement-private-service-secret-0123456789", "retirement-test");
    const context: @import("antfly_local_sources").api_operation.RequestContext = .{ .deadline_ns = platform_time.monotonicNs() +| std.time.ns_per_s };
    for ([_]@FieldType(Fixture, "mode"){ .valid, .foreign_allocator }) |mode| {
        fixture.mode = mode;
        const bytes = try client.fetchTableRetirementPreparation("http://owner", 7, "items/quoted", request, context);
        defer a.free(bytes);
        try std.testing.expectEqualStrings("{}", bytes);
    }
    fixture.mode = .wrong_media;
    try std.testing.expectError(error.InvalidResponse, client.fetchTableRetirementPreparation("http://owner", 7, "items/quoted", request, context));
    fixture.mode = .changed;
    try std.testing.expectError(error.CatalogGenerationChanged, client.fetchTableRetirementPreparation("http://owner", 7, "items/quoted", request, context));
    fixture.mode = .lost_reply;
    const before = fixture.calls;
    try std.testing.expectError(error.ConnectionResetByPeer, client.fetchTableRetirementPreparation("http://owner", 7, "items/quoted", request, context));
    try std.testing.expectEqual(before + 1, fixture.calls);
    var foreign = request;
    foreign.owner_group_id = 72;
    try std.testing.expectError(error.InvalidCatalogRecord, client.fetchTableRetirementPreparation("http://owner", 7, "items/quoted", foreign, context));
    try std.testing.expectEqual(before + 1, fixture.calls);
}

test "history control client makes one signed bounded attempt and never replays recovery" {
    const a = std.testing.allocator;
    const wire = @import("../data/history_control_wire.zig");
    const secret = "history-client-service-secret-long-enough";
    const Fake = struct {
        const Mode = enum { success, reject, missing_ack, marker, empty_marker, invalid, lost, unavailable, wrong_receipt };
        mode: Mode = .success,
        calls: usize = 0,
        status: u16 = 503,
        expected: wire.Request,
        namespace: [24]u8,
        fn execute(ptr: *anyopaque, alloc: std.mem.Allocator, request: http_common.HttpRequest) !http_common.HttpResponse {
            const self: *@This() = @ptrCast(@alignCast(ptr));
            self.calls += 1;
            try std.testing.expectEqualStrings("http://node:8080/internal/v1/groups/17/tables/docs%2Ftenant/history/control-v1", request.uri);
            try std.testing.expectEqual(@as(?usize, wire.max_bytes), request.max_response_bytes);
            try std.testing.expect(request.timeout_ms.? > 0 and request.timeout_ms.? <= 5000);
            try std.testing.expect(request.cancellation != null);
            try std.testing.expectEqualDeep(self.expected, try wire.decodeRequest(alloc, request.body, self.namespace));
            try std.testing.expect(request.header(route_metadata_api.catalog_route_fence_header) != null);
            try internal_service_auth.verifyToken(alloc, request.header(internal_service_auth.header_name).?, .{ .secret = secret, .issuer = "history-test" }, @intCast(@divFloor(platform_time.realtimeNs(), std.time.ns_per_s)));
            if (self.mode == .lost) return error.ConnectionResetByPeer;
            if (self.mode == .unavailable) return http_route_helpers.textResponseWithHeaders(alloc, self.status, "unavailable", &.{});
            if (self.mode == .invalid) return http_route_helpers.textResponseWithHeaders(alloc, 200, "{}", &.{.{ .name = route_metadata_api.catalog_route_fence_ack_header, .value = "1" }});
            var reply: wire.Response = .{ .version = 1, .receipt = self.expected.receipt orelse .{ .term = 2, .index = 3 }, .outcome = .{ .applied = .{} } };
            if (self.mode == .reject) reply.outcome = .{ .rejected = .checkpoint_conflict };
            if (self.mode == .wrong_receipt) reply.receipt.?.index -= 1;
            const encoded = try std.json.Stringify.valueAlloc(alloc, reply, .{});
            defer alloc.free(encoded);
            return http_route_helpers.textResponseWithHeaders(alloc, 200, encoded, if (self.mode == .missing_ack) &.{} else if (self.mode == .marker or self.mode == .empty_marker) &.{
                .{ .name = route_metadata_api.catalog_route_fence_ack_header, .value = "1" },
                .{ .name = internal_batch_forwarding.outcome_header, .value = if (self.mode == .empty_marker) "" else internal_batch_forwarding.outcome_unknown_v1 },
            } else &.{.{ .name = route_metadata_api.catalog_route_fence_ack_header, .value = "1" }});
        }
    };
    const fence: route_metadata_api.CatalogRouteFence = .{ .metadata_group_id = 1, .catalog_revision = 1, .table_id = 7, .topology_epoch = 1, .route = .{ .group_id = 17, .range_id = 19, .identity_namespace = .{ .table_id = 7, .shard_id = 17, .range_id = 19 } } };
    var namespace: [24]u8 = undefined;
    std.mem.writeInt(u64, namespace[0..8], 7, .big);
    std.mem.writeInt(u64, namespace[8..16], 17, .big);
    std.mem.writeInt(u64, namespace[16..24], 19, .big);
    var input: wire.Request = .{ .version = 1, .operation = .recover, .receipt = .{ .term = std.math.maxInt(u64), .index = std.math.maxInt(u64) }, .command = .{ .collect = .{ .namespace = namespace, .authority = @splat(2) } } };
    var fake: Fake = .{ .expected = input, .namespace = namespace };
    var client = ApiHttpClient.init(a, .{ .ptr = &fake, .vtable = &.{ .execute = Fake.execute } });
    try std.testing.expectError(error.Unauthorized, client.fetchGroupHistoryControl("http://node:8080", 17, "docs/tenant", input, fence, .{}));
    _ = client.withInternalServiceAuth(secret, "history-test");
    try std.testing.expectError(error.InvalidCatalogRouteFence, client.fetchGroupHistoryControl("http://node:8080", 18, "docs/tenant", input, fence, .{}));
    try std.testing.expectError(error.DeadlineExceeded, client.fetchGroupHistoryControl("http://node:8080", 17, "docs/tenant", input, fence, .{ .deadline_ns = 0 }));
    try std.testing.expectEqual(@as(usize, 0), fake.calls);
    for ([_]Fake.Mode{ .success, .reject, .missing_ack, .marker, .empty_marker, .invalid, .lost, .unavailable, .wrong_receipt }) |mode| {
        fake.mode = mode;
        const calls = fake.calls;
        const result = try client.fetchGroupHistoryControl("http://node:8080", 17, "docs/tenant", input, fence, .{});
        try std.testing.expectEqual(calls + 1, fake.calls);
        try std.testing.expectEqualDeep(input.receipt, result.receipt);
        try std.testing.expectEqual(mode == .success or mode == .reject, result.confirmed());
        if (mode == .reject) try std.testing.expectEqual(.checkpoint_conflict, result.outcome.?.rejected);
    }
    fake.mode = .unavailable;
    for ([_]u16{ 400, 401, 403, 409, 413, 500, 501, 503 }) |status| {
        fake.status = status;
        const result = try client.fetchGroupHistoryControl("http://node:8080", 17, "docs/tenant", input, fence, .{});
        try std.testing.expectEqualDeep(input.receipt, result.receipt);
        try std.testing.expect(!result.confirmed());
    }
    input.operation = .submit;
    input.receipt = null;
    fake.expected = input;
    fake.mode = .lost;
    const lost_submit = try client.fetchGroupHistoryControl("http://node:8080", 17, "docs/tenant", input, fence, .{});
    try std.testing.expectEqual(null, lost_submit.receipt);
    try std.testing.expect(!lost_submit.confirmed());
}

test "history page client validates request binding headers errors and cancellation" {
    const a = std.testing.allocator;
    const contract = @import("history_page_operations.zig");
    const secret = "history-page-client-secret-long-enough";
    const Fake = struct {
        const Mode = enum { good, scope, checksum, missing_ack, wrong_type, resync, topology, small, unavailable, bad_error, missing_version, lost, cancelled };
        mode: Mode = .good,
        input: contract.Request,
        calls: usize = 0,
        cancelled: std.atomic.Value(bool) = .init(false),
        fn execute(ptr: *anyopaque, alloc: std.mem.Allocator, request: http_common.HttpRequest) !http_common.HttpResponse {
            const self: *@This() = @ptrCast(@alignCast(ptr));
            self.calls += 1;
            try std.testing.expectEqualStrings("http://node:8080/internal/v1/groups/17/tables/docs%2Ftenant/history/page-v1", request.uri);
            try std.testing.expectEqual(@as(?usize, contract.wire.prefix_bytes + self.input.request.max_bytes), request.max_response_bytes);
            try std.testing.expect(request.timeout_ms.? > 0 and request.timeout_ms.? <= 5000);
            try std.testing.expect(request.cancellation != null);
            try std.testing.expectEqualDeep(self.input, try contract.decode(alloc, request.body, self.input.request.reference.namespace));
            try internal_service_auth.verifyToken(alloc, request.header(internal_service_auth.header_name).?, .{ .secret = secret, .issuer = "page-test" }, @intCast(@divFloor(platform_time.realtimeNs(), std.time.ns_per_s)));
            if (self.mode == .lost) return error.ConnectionResetByPeer;
            if (self.mode == .missing_version) return http_route_helpers.textResponseWithHeaders(alloc, 409, "{\"code\":\"resynchronization_required\"}", &.{});
            const failure: ?contract.ErrorResponse = switch (self.mode) {
                .resync, .bad_error => .fromError(error.HistoryResynchronizationRequired),
                .topology => .fromError(error.TopologyChanged),
                .small => .fromError(error.HistoryTooLarge),
                .unavailable => .fromError(error.NotLeader),
                else => null,
            };
            if (failure) |value| {
                const body = try std.json.Stringify.valueAlloc(alloc, value, .{});
                defer alloc.free(body);
                return http_route_helpers.textResponseWithHeaders(alloc, if (self.mode == .bad_error) 500 else value.status(), body, &.{});
            }
            var page: contract.pages.Page = .{ .arena = .init(alloc), .next = self.input.request.after, .observed_latest = self.input.request.after.sequence, .caught_up = true };
            defer page.deinit();
            var binding = self.input.request;
            if (self.mode == .scope) binding.reference.grant += 1;
            const body = try contract.wire.encode(alloc, page, binding);
            defer alloc.free(body);
            if (self.mode == .checksum) body[body.len - 1] ^= 1;
            if (self.mode == .cancelled) self.cancelled.store(true, .release);
            return http_route_helpers.textResponseWithHeaders(alloc, 200, body, if (self.mode == .missing_ack) &.{.{ .name = "Content-Type", .value = "application/octet-stream" }} else &.{
                .{ .name = route_metadata_api.catalog_route_fence_ack_header, .value = "1" },
                .{ .name = "Content-Type", .value = if (self.mode == .wrong_type) "text/html" else "application/octet-stream" },
            });
        }
    };
    const fence: route_metadata_api.CatalogRouteFence = .{ .metadata_group_id = 1, .catalog_revision = 1, .table_id = 7, .topology_epoch = 1, .route = .{ .group_id = 17, .range_id = 19, .identity_namespace = .{ .table_id = 7, .shard_id = 17, .range_id = 19 } } };
    var namespace: [24]u8 = undefined;
    std.mem.writeInt(u64, namespace[0..8], 7, .big);
    std.mem.writeInt(u64, namespace[8..16], 17, .big);
    std.mem.writeInt(u64, namespace[16..24], 19, .big);
    const input: contract.Request = .{ .version = 1, .request = .{ .reference = .{ .namespace = namespace, .authority = @splat(1), .definition = @splat(2), .consumer = @splat(3), .epoch = 1, .grant = 1 }, .after = .{ .sequence = std.math.maxInt(u64) }, .now_seconds = 100, .max_bytes = 1 } };
    var fake: Fake = .{ .input = input };
    var client = ApiHttpClient.init(a, .{ .ptr = &fake, .vtable = &.{ .execute = Fake.execute } });
    try std.testing.expectError(error.Unauthorized, client.fetchGroupHistoryPage("http://node:8080", 17, "docs/tenant", input, fence, .{}));
    _ = client.withInternalServiceAuth(secret, "page-test");
    try std.testing.expectError(error.InvalidCatalogRouteFence, client.fetchGroupHistoryPage("http://node:8080", 18, "docs/tenant", input, fence, .{}));
    try std.testing.expectEqual(@as(usize, 0), fake.calls);
    for (std.meta.tags(Fake.Mode)) |mode| {
        fake.mode = mode;
        fake.cancelled.store(false, .release);
        const context: @import("antfly_local_sources").api_operation.RequestContext = .{ .cancellation = @import("antfly_cancellation").CancellationToken.fromAtomic(&fake.cancelled) };
        const before = fake.calls;
        const result = client.fetchGroupHistoryPage("http://node:8080", 17, "docs/tenant", input, fence, context);
        try std.testing.expectEqual(before + 1, fake.calls);
        if (mode == .good) {
            var page = try result;
            defer page.deinit();
            try std.testing.expect(page.caught_up);
            try std.testing.expectEqualDeep(input.request.after, page.next);
        } else {
            const expected: anyerror = switch (mode) {
                .scope, .checksum => error.HistoryCorrupt,
                .missing_ack, .wrong_type, .bad_error, .missing_version => error.InvalidRemoteResponse,
                .resync => error.HistoryResynchronizationRequired,
                .topology => error.TopologyChanged,
                .small => error.HistoryTooLarge,
                .unavailable, .lost => error.ReadUnavailable,
                .cancelled => error.Canceled,
                .good => unreachable,
            };
            try std.testing.expectError(expected, result);
        }
    }
}

test "history grant client preserves observations and rejects mismatched replies" {
    const a = std.testing.allocator;
    const contract = @import("history_grant_operations.zig");
    const secret = "history-grant-client-secret-long-enough";
    const Fake = struct {
        const Mode = enum { unbound, absent, retired, active, other, scope, floor, missing_ack, wrong_type, conflict, wrong_error, lost, cancelled };
        mode: Mode = .unbound,
        input: contract.Request,
        calls: usize = 0,
        cancelled: std.atomic.Value(bool) = .init(false),
        fn execute(ptr: *anyopaque, alloc: std.mem.Allocator, request: http_common.HttpRequest) !http_common.HttpResponse {
            const self: *@This() = @ptrCast(@alignCast(ptr));
            self.calls += 1;
            try std.testing.expectEqualStrings("http://node:8080/internal/v1/groups/17/tables/docs%2Ftenant/history/grant-v1", request.uri);
            try std.testing.expectEqual(@as(?usize, contract.max_bytes), request.max_response_bytes);
            try std.testing.expect(request.timeout_ms.? > 0 and request.timeout_ms.? <= 5000);
            try std.testing.expect(request.cancellation != null);
            try std.testing.expectEqualDeep(self.input, try contract.decode(alloc, request.body, self.input.identity.namespace));
            try internal_service_auth.verifyToken(alloc, request.header(internal_service_auth.header_name).?, .{ .secret = secret, .issuer = "grant-test" }, @intCast(@divFloor(platform_time.realtimeNs(), std.time.ns_per_s)));
            if (self.mode == .lost) return error.ConnectionResetByPeer;
            if (self.mode == .conflict or self.mode == .wrong_error) {
                const failure = contract.ErrorResponse.fromError(error.HistoryConsumerConflict);
                const body = try std.json.Stringify.valueAlloc(alloc, failure, .{});
                defer alloc.free(body);
                return http_route_helpers.textResponseWithHeaders(alloc, if (self.mode == .wrong_error) 500 else 409, body, &.{});
            }
            const Observation = @import("antfly_local_sources").api_local_table_writes.table_write_source.history_consumer.GrantObservation;
            const active: Observation.Active = .{ .grant = 1, .limit = 1024 * 1024, .consumer = .{ .id = self.input.identity.consumer, .epoch = 2, .start = 3, .acknowledged = 3, .expires_at_seconds = 1000, .policy_revision = self.input.identity.policy_revision } };
            const observation: Observation = switch (self.mode) {
                .absent => .{ .absent = 0 },
                .retired => .{ .retired = 1 },
                .active => .{ .active = active },
                .other => blk: {
                    var value = active;
                    value.grant = 2;
                    break :blk .{ .other_grant = value };
                },
                else => .unbound,
            };
            var binding = self.input.binding();
            if (self.mode == .scope) binding.identity.authority[0] ^= 1;
            var reply = try contract.wire.Reply.init(binding, observation);
            if (self.mode == .floor) reply.observation = .{ .retired = 0 };
            const body = try std.json.Stringify.valueAlloc(alloc, reply, .{});
            defer alloc.free(body);
            if (self.mode == .cancelled) self.cancelled.store(true, .release);
            return http_route_helpers.textResponseWithHeaders(alloc, 200, body, if (self.mode == .missing_ack) &.{.{ .name = "Content-Type", .value = "application/json" }} else &.{
                .{ .name = route_metadata_api.catalog_route_fence_ack_header, .value = "1" },
                .{ .name = "Content-Type", .value = if (self.mode == .wrong_type) "text/html" else "application/json" },
            });
        }
    };
    const fence: route_metadata_api.CatalogRouteFence = .{ .metadata_group_id = 1, .catalog_revision = 1, .table_id = 7, .topology_epoch = 1, .route = .{ .group_id = 17, .range_id = 19, .identity_namespace = .{ .table_id = 7, .shard_id = 17, .range_id = 19 } } };
    var namespace: [24]u8 = undefined;
    std.mem.writeInt(u64, namespace[0..8], 7, .big);
    std.mem.writeInt(u64, namespace[8..16], 17, .big);
    std.mem.writeInt(u64, namespace[16..24], 19, .big);
    const input: contract.Request = .{ .version = 1, .identity = .{ .namespace = namespace, .authority = @splat(1), .consumer = @splat(2), .definition = @splat(3), .sequence = 1, .policy_revision = 1 } };
    var fake: Fake = .{ .input = input };
    var client = ApiHttpClient.init(a, .{ .ptr = &fake, .vtable = &.{ .execute = Fake.execute } });
    try std.testing.expectError(error.Unauthorized, client.fetchGroupHistoryGrant("http://node:8080", 17, "docs/tenant", input, fence, .{}));
    _ = client.withInternalServiceAuth(secret, "grant-test");
    try std.testing.expectError(error.InvalidCatalogRouteFence, client.fetchGroupHistoryGrant("http://node:8080", 18, "docs/tenant", input, fence, .{}));
    try std.testing.expectEqual(@as(usize, 0), fake.calls);
    for (std.meta.tags(Fake.Mode)) |mode| {
        fake.mode = mode;
        fake.cancelled.store(false, .release);
        const context: @import("antfly_local_sources").api_operation.RequestContext = .{ .cancellation = @import("antfly_cancellation").CancellationToken.fromAtomic(&fake.cancelled) };
        const calls = fake.calls;
        const result = client.fetchGroupHistoryGrant("http://node:8080", 17, "docs/tenant", input, fence, context);
        try std.testing.expectEqual(calls + 1, fake.calls);
        switch (mode) {
            .unbound => try std.testing.expectEqual(.unbound, try result),
            .absent => try std.testing.expectEqual(@as(u64, 0), (try result).absent),
            .retired => try std.testing.expectEqual(@as(u64, 1), (try result).retired),
            .active => try std.testing.expectEqual(@as(u64, 2), (try result).active.consumer.epoch),
            .other => try std.testing.expectEqual(@as(u64, 2), (try result).other_grant.grant),
            .scope, .floor => try std.testing.expectError(error.HistoryCorrupt, result),
            .missing_ack, .wrong_type, .wrong_error => try std.testing.expectError(error.InvalidRemoteResponse, result),
            .conflict => try std.testing.expectError(error.HistoryConsumerConflict, result),
            .lost => try std.testing.expectError(error.ReadUnavailable, result),
            .cancelled => try std.testing.expectError(error.Canceled, result),
        }
    }
}

test "history resolution client preserves qualified receipts and rejects mismatched replies" {
    const a = std.testing.allocator;
    const contract = @import("history_resolution_operations.zig");
    const secret = "history-resolution-client-secret-long-enough";
    const Fake = struct {
        const Mode = enum { absent, effects, no_effect, scope, floor, missing_ack, wrong_type, conflict, wrong_error, lost, cancelled };
        mode: Mode = .absent,
        input: contract.Request,
        calls: usize = 0,
        cancelled: std.atomic.Value(bool) = .init(false),
        fn execute(ptr: *anyopaque, alloc: std.mem.Allocator, request: http_common.HttpRequest) !http_common.HttpResponse {
            const self: *@This() = @ptrCast(@alignCast(ptr));
            self.calls += 1;
            try std.testing.expectEqualStrings("http://node:8080/internal/v1/groups/17/tables/docs%2Ftenant/history/resolution-v1", request.uri);
            try std.testing.expectEqual(@as(?usize, contract.max_bytes), request.max_response_bytes);
            try std.testing.expect(request.timeout_ms.? > 0 and request.timeout_ms.? <= 5000);
            try std.testing.expect(request.cancellation != null);
            try std.testing.expectEqualDeep(self.input, try contract.decode(alloc, request.body, self.input.namespace));
            try internal_service_auth.verifyToken(alloc, request.header(internal_service_auth.header_name).?, .{ .secret = secret, .issuer = "resolution-test" }, @intCast(@divFloor(platform_time.realtimeNs(), std.time.ns_per_s)));
            if (self.mode == .lost) return error.ConnectionResetByPeer;
            if (self.mode == .conflict or self.mode == .wrong_error) {
                const failure = contract.ErrorResponse.fromError(error.TopologyChanged);
                const body = try std.json.Stringify.valueAlloc(alloc, failure, .{});
                defer alloc.free(body);
                return http_route_helpers.textResponseWithHeaders(alloc, if (self.mode == .wrong_error) 500 else 409, body, &.{});
            }
            var position: [32]u8 = @splat(0);
            std.mem.writeInt(u64, position[0..8], 2, .little);
            std.mem.writeInt(u64, position[8..16], 7, .little);
            position[31] = 1;
            const receipt: contract.wire.completion.Resolution = .{ .namespace = self.input.namespace, .owner_fence = self.input.owner_fence, .manifest_digest = self.input.manifest_digest, .commit_version = self.input.commit_version, .source_position = position, .outcome = if (self.mode == .effects) .{ .effects = .{ .sequence = 3, .frame_digest = @splat(9) } } else .{ .no_effect = @splat(8) } };
            var reply = try contract.wire.Reply.init(self.input.binding(), .{ .term = 2, .index = 10 }, if (self.mode == .absent) null else receipt);
            if (self.mode == .scope) reply.request_digest[0] ^= 1;
            if (self.mode == .floor) reply.cut.index = 1;
            const body = try std.json.Stringify.valueAlloc(alloc, reply, .{});
            defer alloc.free(body);
            if (self.mode == .cancelled) self.cancelled.store(true, .release);
            return http_route_helpers.textResponseWithHeaders(alloc, 200, body, if (self.mode == .missing_ack) &.{.{ .name = "Content-Type", .value = "application/json" }} else &.{
                .{ .name = route_metadata_api.catalog_route_fence_ack_header, .value = "1" },
                .{ .name = "Content-Type", .value = if (self.mode == .wrong_type) "text/html" else "application/json" },
            });
        }
    };
    const fence: route_metadata_api.CatalogRouteFence = .{ .metadata_group_id = 1, .catalog_revision = 1, .table_id = 7, .topology_epoch = 1, .route = .{ .group_id = 17, .range_id = 19, .identity_namespace = .{ .table_id = 7, .shard_id = 17, .range_id = 19 } } };
    var namespace: [24]u8 = undefined;
    std.mem.writeInt(u64, namespace[0..8], 7, .big);
    std.mem.writeInt(u64, namespace[8..16], 17, .big);
    std.mem.writeInt(u64, namespace[16..24], 19, .big);
    const input: contract.Request = .{ .version = 1, .authority = .raft, .namespace = namespace, .transaction_id = @splat(1), .owner_fence = @splat(2), .manifest_digest = @splat(3), .commit_version = 4, .minimum_applied_index = 5 };
    var fake: Fake = .{ .input = input };
    var client = ApiHttpClient.init(a, .{ .ptr = &fake, .vtable = &.{ .execute = Fake.execute } });
    try std.testing.expectError(error.Unauthorized, client.fetchGroupHistoryResolution("http://node:8080", 17, "docs/tenant", input, fence, .{}));
    _ = client.withInternalServiceAuth(secret, "resolution-test");
    try std.testing.expectError(error.InvalidCatalogRouteFence, client.fetchGroupHistoryResolution("http://node:8080", 18, "docs/tenant", input, fence, .{}));
    try std.testing.expectEqual(@as(usize, 0), fake.calls);
    for (std.meta.tags(Fake.Mode)) |mode| {
        fake.mode = mode;
        fake.cancelled.store(false, .release);
        const context: @import("antfly_local_sources").api_operation.RequestContext = .{ .cancellation = @import("antfly_cancellation").CancellationToken.fromAtomic(&fake.cancelled) };
        const calls = fake.calls;
        const result = client.fetchGroupHistoryResolution("http://node:8080", 17, "docs/tenant", input, fence, context);
        try std.testing.expectEqual(calls + 1, fake.calls);
        switch (mode) {
            .absent => try std.testing.expect((try result).resolution == null),
            .effects => try std.testing.expectEqual(@as(u64, 3), (try result).resolution.?.outcome.effects.sequence),
            .no_effect => try std.testing.expect(std.mem.allEqual(u8, &(try result).resolution.?.outcome.no_effect, 8)),
            .scope, .floor => try std.testing.expectError(error.HistoryCorrupt, result),
            .missing_ack, .wrong_type, .wrong_error => try std.testing.expectError(error.InvalidRemoteResponse, result),
            .conflict => try std.testing.expectError(error.TopologyChanged, result),
            .lost => try std.testing.expectError(error.ReadUnavailable, result),
            .cancelled => try std.testing.expectError(error.Canceled, result),
        }
    }
}

test "history publication client preserves qualified observations with one signed bounded attempt" {
    const a = std.testing.allocator;
    const contract = @import("history_publication_operations.zig");
    const secret = "history-publication-client-test-secret";
    const Fake = struct {
        const Mode = enum { absent, published, scope, floor, future, missing_ack, wrong_type, mutation_header, conflict, wrong_error, unsupported, lost, cancelled };
        mode: Mode = .absent,
        input: contract.Request,
        calls: usize = 0,
        cancelled: std.atomic.Value(bool) = .init(false),
        fn execute(ptr: *anyopaque, alloc: std.mem.Allocator, request: http_common.HttpRequest) !http_common.HttpResponse {
            const self: *@This() = @ptrCast(@alignCast(ptr));
            self.calls += 1;
            try std.testing.expectEqualStrings("http://node:8080/internal/v1/groups/17/tables/docs%2Ftenant/history/publication-v1", request.uri);
            try std.testing.expectEqual(@as(?usize, contract.max_bytes), request.max_response_bytes);
            try std.testing.expect(request.timeout_ms.? > 0 and request.timeout_ms.? <= 5000);
            try std.testing.expect(request.cancellation != null);
            try std.testing.expect(request.header(route_metadata_api.catalog_route_fence_header) != null);
            try std.testing.expect(request.header(route_metadata_api.catalog_route_deadline_ms_header) != null);
            try std.testing.expectEqualDeep(self.input, try contract.decode(alloc, request.body, self.input.owner.namespace));
            try internal_service_auth.verifyToken(alloc, request.header(internal_service_auth.header_name).?, .{ .secret = secret, .issuer = "publication-test" }, @intCast(@divFloor(platform_time.realtimeNs(), std.time.ns_per_s)));
            if (self.mode == .lost) return error.ConnectionResetByPeer;
            if (self.mode == .unsupported) return http_route_helpers.textResponseWithHeaders(alloc, 404, "unknown endpoint", &.{});
            if (self.mode == .conflict or self.mode == .wrong_error) {
                const body = try std.json.Stringify.valueAlloc(alloc, contract.ErrorResponse.fromError(error.TopologyChanged), .{});
                defer alloc.free(body);
                return http_route_helpers.textResponseWithHeaders(alloc, if (self.mode == .wrong_error) 500 else 409, body, &.{});
            }
            var reply = try contract.Reply.init(self.input.binding(), .{ .term = 2, .index = 10 }, if (self.mode == .absent) null else .{ .digest = @splat(9), .retained_bytes = 1024, .position = .{ .term = 2, .index = 7 } });
            if (self.mode == .scope) reply.request_digest[0] ^= 1;
            if (self.mode == .floor) reply.cut.index = 1;
            if (self.mode == .future) reply.publication.?.position.index = 11;
            const body = try std.json.Stringify.valueAlloc(alloc, reply, .{});
            defer alloc.free(body);
            if (self.mode == .cancelled) self.cancelled.store(true, .release);
            if (self.mode == .mutation_header) return http_route_helpers.textResponseWithHeaders(alloc, 200, body, &.{ .{ .name = route_metadata_api.catalog_route_fence_ack_header, .value = "1" }, .{ .name = "Content-Type", .value = "application/json" }, .{ .name = internal_batch_forwarding.outcome_header, .value = internal_batch_forwarding.outcome_not_proposed_v1 } });
            return http_route_helpers.textResponseWithHeaders(alloc, 200, body, if (self.mode == .missing_ack) &.{.{ .name = "Content-Type", .value = "application/json" }} else &.{ .{ .name = route_metadata_api.catalog_route_fence_ack_header, .value = "1" }, .{ .name = "Content-Type", .value = if (self.mode == .wrong_type) "text/html" else "application/json" } });
        }
    };
    const fence: route_metadata_api.CatalogRouteFence = .{ .metadata_group_id = 1, .catalog_revision = 1, .table_id = 7, .topology_epoch = 1, .route = .{ .group_id = 17, .range_id = 19, .identity_namespace = .{ .table_id = 7, .shard_id = 17, .range_id = 19 } } };
    var namespace: [24]u8 = undefined;
    std.mem.writeInt(u64, namespace[0..8], 7, .big);
    std.mem.writeInt(u64, namespace[8..16], 17, .big);
    std.mem.writeInt(u64, namespace[16..24], 19, .big);
    const input: contract.Request = .{ .version = 1, .owner = .{ .metadata_group_id = 1, .metadata_incarnation = "0123456789abcdef0123456789abcdef".*, .namespace = namespace, .table_binding = @splat(2), .root_generation = 0, .group_id = 17, .topology_epoch = 1 }, .transaction_id = @splat(1), .manifest_digest = @splat(3), .commit_version = 4, .minimum_applied_index = 5 };
    var fake: Fake = .{ .input = input };
    var client = ApiHttpClient.init(a, .{ .ptr = &fake, .vtable = &.{ .execute = Fake.execute } });
    try std.testing.expectError(error.Unauthorized, client.fetchGroupHistoryPublication("http://node:8080", 17, "docs/tenant", input, fence, .{}));
    _ = client.withInternalServiceAuth(secret, "publication-test");
    try std.testing.expectError(error.InvalidCatalogRouteFence, client.fetchGroupHistoryPublication("http://node:8080", 18, "docs/tenant", input, fence, .{}));
    try std.testing.expectEqual(@as(usize, 0), fake.calls);
    var expired_fence = fence;
    expired_fence.admission_deadline_ns = platform_time.monotonicNs() -| 1;
    try std.testing.expectError(error.DeadlineExceeded, client.fetchGroupHistoryPublication("http://node:8080", 17, "docs/tenant", input, expired_fence, .{}));
    try std.testing.expectEqual(@as(usize, 0), fake.calls);
    for (std.meta.tags(Fake.Mode)) |mode| {
        fake.mode = mode;
        fake.cancelled.store(false, .release);
        const context: @import("antfly_local_sources").api_operation.RequestContext = .{ .cancellation = @import("antfly_cancellation").CancellationToken.fromAtomic(&fake.cancelled) };
        const calls = fake.calls;
        const result = client.fetchGroupHistoryPublication("http://node:8080", 17, "docs/tenant", input, fence, context);
        try std.testing.expectEqual(calls + 1, fake.calls);
        switch (mode) {
            .absent => try std.testing.expect((try result).publication == null),
            .published => try std.testing.expectEqual(@as(u64, 7), (try result).publication.?.position.index),
            .scope, .floor, .future => try std.testing.expectError(error.HistoryCorrupt, result),
            .missing_ack, .wrong_type, .mutation_header, .wrong_error => try std.testing.expectError(error.InvalidRemoteResponse, result),
            .conflict => try std.testing.expectError(error.TopologyChanged, result),
            .unsupported => try std.testing.expectError(error.ChangefeedCapabilityUnsupported, result),
            .lost => try std.testing.expectError(error.ReadUnavailable, result),
            .cancelled => try std.testing.expectError(error.Canceled, result),
        }
    }
}

test "history owner client preserves qualified owners with one signed bounded attempt" {
    const a = std.testing.allocator;
    const contract = @import("history_owner_operations.zig");
    const secret = "history-owner-client-test-secret";
    const Fake = struct {
        const Mode = enum { qualified, scope, floor, owner_changed, missing_ack, wrong_type, mutation_header, conflict, wrong_error, unsupported, lost, cancelled };
        mode: Mode = .qualified,
        input: contract.Request,
        owner: @FieldType(contract.Reply, "owner"),
        calls: usize = 0,
        cancelled: std.atomic.Value(bool) = .init(false),
        fn execute(ptr: *anyopaque, alloc: std.mem.Allocator, request: http_common.HttpRequest) !http_common.HttpResponse {
            const self: *@This() = @ptrCast(@alignCast(ptr));
            self.calls += 1;
            try std.testing.expectEqualStrings("http://node:8080/internal/v1/groups/17/tables/docs%2Ftenant/history/owner-v1", request.uri);
            try std.testing.expectEqual(@as(?usize, contract.max_bytes), request.max_response_bytes);
            try std.testing.expect(request.timeout_ms.? > 0 and request.timeout_ms.? <= 5000);
            try std.testing.expect(request.cancellation != null);
            try std.testing.expect(request.header(route_metadata_api.catalog_route_fence_header) != null);
            try std.testing.expect(request.header(route_metadata_api.catalog_route_deadline_ms_header) != null);
            try std.testing.expectEqualDeep(self.input, try contract.decode(alloc, request.body, self.owner.namespace));
            try internal_service_auth.verifyToken(alloc, request.header(internal_service_auth.header_name).?, .{ .secret = secret, .issuer = "owner-test" }, @intCast(@divFloor(platform_time.realtimeNs(), std.time.ns_per_s)));
            if (self.mode == .lost) return error.ConnectionResetByPeer;
            if (self.mode == .unsupported) return http_route_helpers.textResponseWithHeaders(alloc, 404, "unknown endpoint", &.{});
            if (self.mode == .conflict or self.mode == .wrong_error) {
                const body = try std.json.Stringify.valueAlloc(alloc, contract.ErrorResponse.fromError(error.TopologyChanged), .{});
                defer alloc.free(body);
                return http_route_helpers.textResponseWithHeaders(alloc, if (self.mode == .wrong_error) 500 else 409, body, &.{});
            }
            var reply: contract.Reply = .{ .owner = self.owner, .observation = try contract.wire.Reply.init(.{ .owner = self.owner }, .{ .term = 2, .index = 10 }, 1024 * 1024) };
            if (self.mode == .scope) reply.observation.request_digest[0] ^= 1;
            if (self.mode == .floor) reply.observation.cut.index = 0;
            if (self.mode == .owner_changed) reply.owner.root_generation += 1;
            const body = try std.json.Stringify.valueAlloc(alloc, reply, .{});
            defer alloc.free(body);
            if (self.mode == .cancelled) self.cancelled.store(true, .release);
            if (self.mode == .mutation_header) return http_route_helpers.textResponseWithHeaders(alloc, 200, body, &.{ .{ .name = route_metadata_api.catalog_route_fence_ack_header, .value = "1" }, .{ .name = "Content-Type", .value = "application/json" }, .{ .name = internal_batch_forwarding.outcome_header, .value = internal_batch_forwarding.outcome_not_proposed_v1 } });
            return http_route_helpers.textResponseWithHeaders(alloc, 200, body, if (self.mode == .missing_ack) &.{.{ .name = "Content-Type", .value = "application/json" }} else &.{ .{ .name = route_metadata_api.catalog_route_fence_ack_header, .value = "1" }, .{ .name = "Content-Type", .value = if (self.mode == .wrong_type) "text/html" else "application/json" } });
        }
    };
    const fence: route_metadata_api.CatalogRouteFence = .{ .metadata_group_id = 1, .metadata_incarnation = "0123456789abcdef0123456789abcdef".*, .catalog_revision = 1, .table_id = 7, .topology_epoch = 1, .route = .{ .group_id = 17, .range_id = 19, .identity_namespace = .{ .table_id = 7, .shard_id = 17, .range_id = 19 } } };
    var namespace: [24]u8 = undefined;
    std.mem.writeInt(u64, namespace[0..8], 7, .big);
    std.mem.writeInt(u64, namespace[8..16], 17, .big);
    std.mem.writeInt(u64, namespace[16..24], 19, .big);
    const input: contract.Request = .{ .version = 1, .expected_table_binding = @splat(2) };
    var fake: Fake = .{ .input = input, .owner = .{ .metadata_group_id = 1, .metadata_incarnation = "0123456789abcdef0123456789abcdef".*, .namespace = namespace, .table_binding = @splat(2), .root_generation = 0, .group_id = 17, .topology_epoch = 1 } };
    var client = ApiHttpClient.init(a, .{ .ptr = &fake, .vtable = &.{ .execute = Fake.execute } });
    try std.testing.expectError(error.Unauthorized, client.fetchGroupHistoryOwner("http://node:8080", 17, "docs/tenant", input, fence, .{}));
    _ = client.withInternalServiceAuth(secret, "owner-test");
    try std.testing.expectError(error.InvalidCatalogRouteFence, client.fetchGroupHistoryOwner("http://node:8080", 18, "docs/tenant", input, fence, .{}));
    try std.testing.expectEqual(@as(usize, 0), fake.calls);
    var expired_fence = fence;
    expired_fence.admission_deadline_ns = platform_time.monotonicNs() -| 1;
    try std.testing.expectError(error.DeadlineExceeded, client.fetchGroupHistoryOwner("http://node:8080", 17, "docs/tenant", input, expired_fence, .{}));
    try std.testing.expectEqual(@as(usize, 0), fake.calls);
    for (std.meta.tags(Fake.Mode)) |mode| {
        fake.mode = mode;
        fake.cancelled.store(false, .release);
        const context: @import("antfly_local_sources").api_operation.RequestContext = .{ .cancellation = @import("antfly_cancellation").CancellationToken.fromAtomic(&fake.cancelled) };
        const calls = fake.calls;
        const result = client.fetchGroupHistoryOwner("http://node:8080", 17, "docs/tenant", input, fence, context);
        try std.testing.expectEqual(calls + 1, fake.calls);
        switch (mode) {
            .qualified => try std.testing.expectEqual(fake.owner, (try result).owner),
            .scope, .floor, .owner_changed => try std.testing.expectError(error.HistoryCorrupt, result),
            .missing_ack, .wrong_type, .mutation_header, .wrong_error => try std.testing.expectError(error.InvalidRemoteResponse, result),
            .conflict => try std.testing.expectError(error.TopologyChanged, result),
            .unsupported => try std.testing.expectError(error.ChangefeedCapabilityUnsupported, result),
            .lost => try std.testing.expectError(error.ReadUnavailable, result),
            .cancelled => try std.testing.expectError(error.Canceled, result),
        }
    }
}

test "history decision client preserves owned coordinator decisions with one signed bounded attempt" {
    const a = std.testing.allocator;
    const contract = @import("history_decision_operations.zig");
    const secret = "history-decision-client-test-secret";
    const Fake = struct {
        const Mode = enum { absent, committed, pending, aborted, scope, floor, owner_changed, missing_version, missing_ack, wrong_type, mutation_header, conflict, wrong_error, unsupported, oversized, lost, cancelled };
        mode: Mode = .absent,
        input: contract.Request,
        calls: usize = 0,
        cancelled: std.atomic.Value(bool) = .init(false),
        fn execute(ptr: *anyopaque, alloc: std.mem.Allocator, request: http_common.HttpRequest) !http_common.HttpResponse {
            const self: *@This() = @ptrCast(@alignCast(ptr));
            self.calls += 1;
            try std.testing.expectEqualStrings("http://node:8080/internal/v1/groups/17/tables/docs%2Ftenant/history/decision-v1", request.uri);
            try std.testing.expectEqual(@as(?usize, contract.max_reply_bytes), request.max_response_bytes);
            try std.testing.expect(request.timeout_ms.? > 0 and request.timeout_ms.? <= 5000);
            try std.testing.expect(request.cancellation != null);
            try std.testing.expect(request.header(route_metadata_api.catalog_route_fence_header) != null);
            try std.testing.expect(request.header(route_metadata_api.catalog_route_deadline_ms_header) != null);
            try std.testing.expectEqualDeep(self.input, try contract.decode(alloc, request.body, self.input.owner.namespace));
            try internal_service_auth.verifyToken(alloc, request.header(internal_service_auth.header_name).?, .{ .secret = secret, .issuer = "decision-test" }, @intCast(@divFloor(platform_time.realtimeNs(), std.time.ns_per_s)));
            if (self.mode == .lost) return error.ConnectionResetByPeer;
            if (self.mode == .unsupported) return http_route_helpers.textResponseWithHeaders(alloc, 404, "unknown endpoint", &.{});
            if (self.mode == .conflict or self.mode == .wrong_error) {
                const body = try std.json.Stringify.valueAlloc(alloc, contract.ErrorResponse.fromError(error.TopologyChanged), .{});
                defer alloc.free(body);
                return http_route_helpers.textResponseWithHeaders(alloc, if (self.mode == .wrong_error) 500 else 409, body, &.{});
            }
            var members = [_]contract.wire.completion.Participant{.{ .namespace = self.input.owner.namespace, .owner_fence = self.input.owner.digest(), .input_digest = @splat(4), .roles = 6, .locator = "original-checkpoint-owner", .routed_owner = self.input.owner }};
            const admission: contract.wire.completion.Admission = .{ .version = 3, .transaction_id = self.input.transaction_id, .admission_digest = @splat(5), .coordinator_namespace = self.input.owner.namespace, .coordinator_fence = self.input.owner.digest(), .participants = &members };
            var record: contract.wire.Record = .{ .status = .committed, .begin_timestamp = 10, .created_at_ns = 11, .commit_version = 20, .finalized_at_ns = 20, .prepared = true, .intents_resolved = true, .digest = @splat(6) };
            if (self.mode == .pending) {
                record.status = .pending;
                record.commit_version = 0;
                record.finalized_at_ns = 0;
                record.intents_resolved = false;
            }
            if (self.mode == .aborted) {
                record.status = .aborted;
                record.commit_version = 0;
                record.finalized_at_ns = 30;
            }
            var reply: contract.wire.Reply = .{ .request_digest = self.input.binding().digest(), .cut = .{ .term = 2, .index = 10 }, .decision = if (self.mode == .absent) null else .{ .record = record, .admission = .{ .admission = admission, .digest = admission.digest() } } };
            if (self.mode == .scope) reply.request_digest[0] ^= 1;
            if (self.mode == .floor) reply.cut.index = 0;
            if (self.mode == .owner_changed) members[0].routed_owner.?.root_generation += 1;
            if (self.mode == .oversized) {
                const raw = try alloc.alloc(u8, contract.max_reply_bytes + 1);
                defer alloc.free(raw);
                @memset(raw, ' ');
                return http_route_helpers.textResponseWithHeaders(alloc, 200, raw, &.{});
            }
            const full = try std.json.Stringify.valueAlloc(alloc, reply, .{});
            defer alloc.free(full);
            const missing = if (self.mode == .missing_version) try std.fmt.allocPrint(alloc, "{{{s}", .{full[(std.mem.indexOfScalar(u8, full, ',') orelse unreachable) + 1 ..]}) else null;
            defer if (missing) |raw| alloc.free(raw);
            const body = missing orelse full;
            if (self.mode == .cancelled) self.cancelled.store(true, .release);
            if (self.mode == .mutation_header) return http_route_helpers.textResponseWithHeaders(alloc, 200, body, &.{ .{ .name = route_metadata_api.catalog_route_fence_ack_header, .value = "1" }, .{ .name = "Content-Type", .value = "application/json" }, .{ .name = internal_batch_forwarding.outcome_header, .value = internal_batch_forwarding.outcome_not_proposed_v1 } });
            return http_route_helpers.textResponseWithHeaders(alloc, 200, body, if (self.mode == .missing_ack) &.{.{ .name = "Content-Type", .value = "application/json" }} else &.{ .{ .name = route_metadata_api.catalog_route_fence_ack_header, .value = "1" }, .{ .name = "Content-Type", .value = if (self.mode == .wrong_type) "text/html" else "application/json" } });
        }
    };
    const fence: route_metadata_api.CatalogRouteFence = .{ .metadata_group_id = 1, .metadata_incarnation = "0123456789abcdef0123456789abcdef".*, .catalog_revision = 1, .table_id = 7, .topology_epoch = 1, .route = .{ .group_id = 17, .range_id = 19, .identity_namespace = .{ .table_id = 7, .shard_id = 17, .range_id = 19 } } };
    var namespace: [24]u8 = undefined;
    std.mem.writeInt(u64, namespace[0..8], 7, .big);
    std.mem.writeInt(u64, namespace[8..16], 17, .big);
    std.mem.writeInt(u64, namespace[16..24], 19, .big);
    const input: contract.Request = .{ .version = 1, .owner = .{ .metadata_group_id = 1, .metadata_incarnation = "0123456789abcdef0123456789abcdef".*, .namespace = namespace, .table_binding = @splat(2), .root_generation = 0, .group_id = 17, .topology_epoch = 1 }, .transaction_id = @splat(1), .minimum_applied_index = 5 };
    var fake: Fake = .{ .input = input };
    var client = ApiHttpClient.init(a, .{ .ptr = &fake, .vtable = &.{ .execute = Fake.execute } });
    try std.testing.expectError(error.Unauthorized, client.fetchGroupHistoryDecision("http://node:8080", 17, "docs/tenant", input, fence, .{}));
    _ = client.withInternalServiceAuth(secret, "decision-test");
    try std.testing.expectError(error.InvalidCatalogRouteFence, client.fetchGroupHistoryDecision("http://node:8080", 18, "docs/tenant", input, fence, .{}));
    try std.testing.expectEqual(@as(usize, 0), fake.calls);
    var expired_fence = fence;
    expired_fence.admission_deadline_ns = platform_time.monotonicNs() -| 1;
    try std.testing.expectError(error.DeadlineExceeded, client.fetchGroupHistoryDecision("http://node:8080", 17, "docs/tenant", input, expired_fence, .{}));
    try std.testing.expectEqual(@as(usize, 0), fake.calls);
    for (std.meta.tags(Fake.Mode)) |mode| {
        fake.mode = mode;
        fake.cancelled.store(false, .release);
        const context: @import("antfly_local_sources").api_operation.RequestContext = .{ .cancellation = @import("antfly_cancellation").CancellationToken.fromAtomic(&fake.cancelled) };
        const calls = fake.calls;
        const attempt = client.fetchGroupHistoryDecision("http://node:8080", 17, "docs/tenant", input, fence, context);
        try std.testing.expectEqual(calls + 1, fake.calls);
        switch (mode) {
            .absent, .committed, .pending, .aborted => {
                var result = try attempt;
                defer result.deinit();
                if (mode == .absent) {
                    try std.testing.expect(result.value.decision == null);
                } else {
                    try std.testing.expectEqualStrings("original-checkpoint-owner", result.value.decision.?.admission.admission.participants[0].locator);
                    if (mode == .committed) try std.testing.expectEqual(@as(u64, 20), (try result.value.decision.?.committedManifest()).commit_version) else try std.testing.expectError(error.SourceOutcomeUnresolved, result.value.decision.?.committedManifest());
                }
            },
            .scope, .floor, .owner_changed, .missing_version => try std.testing.expectError(error.HistoryCorrupt, attempt),
            .missing_ack, .wrong_type, .mutation_header, .wrong_error, .oversized => try std.testing.expectError(error.InvalidRemoteResponse, attempt),
            .conflict => try std.testing.expectError(error.TopologyChanged, attempt),
            .unsupported => try std.testing.expectError(error.ChangefeedCapabilityUnsupported, attempt),
            .lost => try std.testing.expectError(error.ReadUnavailable, attempt),
            .cancelled => try std.testing.expectError(error.Canceled, attempt),
        }
    }
}

test "source plan HTTP client makes one signed attempt and preserves recovery authority" {
    const a = std.testing.allocator;
    const wire = @import("../data/source_plan_http_wire.zig");
    const secret = "source-plan-client-test-secret-long-enough";
    const Fake = struct {
        const Mode = enum { good, rejected, lost, missing_ack, wrong_type, marker, empty_marker, wrong_digest, wrong_receipt, malformed, unavailable, cancel };
        mode: Mode = .good,
        calls: usize = 0,
        cancelled: bool = false,
        expected: wire.ControlRequest,
        fn isCancelled(ptr: *const anyopaque) bool {
            return @as(*const @This(), @ptrCast(@alignCast(ptr))).cancelled;
        }
        fn execute(ptr: *anyopaque, alloc: std.mem.Allocator, request: http_common.HttpRequest) !http_common.HttpResponse {
            const self: *@This() = @ptrCast(@alignCast(ptr));
            self.calls += 1;
            try std.testing.expectEqualStrings("http://node:8080/internal/v1/groups/17/tables/docs%2Ftenant/source-plan/control-v1", request.uri);
            try std.testing.expectEqual(@as(?usize, 4096), request.max_response_bytes);
            try std.testing.expect(request.timeout_ms.? > 0 and request.timeout_ms.? <= 5000);
            try std.testing.expect(request.cancellation != null);
            var parsed = try wire.parse(wire.ControlRequest, alloc, request.body);
            defer parsed.deinit();
            try std.testing.expectEqualDeep(self.expected, parsed.value);
            try std.testing.expect(request.header(route_metadata_api.catalog_route_deadline_ms_header) != null);
            try internal_service_auth.verifyToken(alloc, request.header(internal_service_auth.header_name).?, .{ .secret = secret, .issuer = "source-plan-test" }, @intCast(@divFloor(platform_time.realtimeNs(), std.time.ns_per_s)));
            if (self.mode == .lost) return error.ConnectionResetByPeer;
            if (self.mode == .unavailable) return http_route_helpers.textResponseWithHeaders(alloc, 503, "unavailable", &.{});
            if (self.mode == .cancel) self.cancelled = true;
            var reply: wire.ControlReply = .{ .request_digest = try self.expected.digest(alloc), .receipt = self.expected.receipt orelse .{ .term = 1, .index = 2 }, .outcome = .{ .applied = .{ .present = true } } };
            if (self.mode == .rejected) reply.outcome = .{ .rejected = .pending };
            if (self.mode == .wrong_digest) reply.request_digest[0] ^= 1;
            if (self.mode == .wrong_receipt) reply.receipt.?.index += 1;
            const body = try std.json.Stringify.valueAlloc(alloc, reply, .{});
            defer alloc.free(body);
            const ResponseHeader = @typeInfo(@typeInfo(@TypeOf(http_route_helpers.textResponseWithHeaders)).@"fn".param_types[3].?).pointer.child;
            var headers: [3]ResponseHeader = undefined;
            var count: usize = 0;
            if (self.mode != .missing_ack) {
                headers[count] = .{ .name = route_metadata_api.catalog_route_fence_ack_header, .value = route_metadata_api.catalog_route_fence_ack_value };
                count += 1;
            }
            headers[count] = .{ .name = "Content-Type", .value = if (self.mode == .wrong_type) "text/plain" else "application/json" };
            count += 1;
            if (self.mode == .marker or self.mode == .empty_marker) {
                headers[count] = .{ .name = internal_batch_forwarding.outcome_header, .value = if (self.mode == .empty_marker) "" else internal_batch_forwarding.outcome_unknown_v1 };
                count += 1;
            }
            return http_route_helpers.textResponseWithHeaders(alloc, 200, if (self.mode == .malformed) "{}" else body, headers[0..count]);
        }
    };
    var fixture = try wire.test_support.Fixture.init();
    var input = try fixture.begin();
    input.operation = .recover;
    input.receipt = .{ .term = 1, .index = 2 };
    var fake: Fake = .{ .expected = input };
    var client = ApiHttpClient.init(a, .{ .ptr = &fake, .vtable = &.{ .execute = Fake.execute } });
    const fence: route_metadata_api.CatalogRouteFence = .{ .metadata_group_id = 1, .metadata_incarnation = fixture.source_owner.metadata_incarnation, .catalog_revision = 1, .table_id = 7, .topology_epoch = 1, .route = .{ .group_id = 17, .range_id = 19, .identity_namespace = .{ .table_id = 7, .shard_id = 17, .range_id = 19 } } };
    try std.testing.expectError(error.Unauthorized, client.fetchGroupSourcePlanControl("http://node:8080", 17, "docs/tenant", input, fence, .{}));
    _ = client.withInternalServiceAuth(secret, "source-plan-test");
    try std.testing.expectError(error.InvalidCatalogRouteFence, client.fetchGroupSourcePlanControl("http://node:8080", 18, "docs/tenant", input, fence, .{}));
    var expired = fence;
    expired.admission_deadline_ns = 0;
    try std.testing.expectError(error.DeadlineExceeded, client.fetchGroupSourcePlanControl("http://node:8080", 17, "docs/tenant", input, expired, .{}));
    try std.testing.expectEqual(@as(usize, 0), fake.calls);
    for (std.enums.values(Fake.Mode)) |mode| {
        fake.mode = mode;
        fake.cancelled = false;
        const before = fake.calls;
        const result = try client.fetchGroupSourcePlanControl("http://node:8080", 17, "docs/tenant", input, fence, .{ .cancellation = .{ .ptr = &fake, .is_cancelled_fn = Fake.isCancelled } });
        try std.testing.expectEqual(before + 1, fake.calls);
        try std.testing.expectEqual(input.receipt, result.receipt);
        try std.testing.expectEqual(mode == .good or mode == .rejected, result.confirmed());
    }
    fake.cancelled = false;
    fake.mode = .lost;
    input.operation = .submit;
    input.receipt = null;
    fake.expected = input;
    const unknown = try client.fetchGroupSourcePlanControl("http://node:8080", 17, "docs/tenant", input, fence, .{});
    try std.testing.expectEqual(null, unknown.receipt);
    try std.testing.expect(!unknown.confirmed());
}

test "source plan HTTP client validates observation binding and owns authenticated chunk bytes" {
    const a = std.testing.allocator;
    const wire = @import("../data/source_plan_http_wire.zig");
    const Fake = struct {
        const Mode = enum { good, wrong_binding, corrupt_chunk, marker, missing_ack, wrong_type, lost, resync };
        mode: Mode = .good,
        fixture: *const wire.test_support.Fixture,
        observation: wire.control.Observation,
        query: wire.control.Query,
        read: wire.control.ReadRequest,
        calls: usize = 0,
        fn execute(ptr: *anyopaque, alloc: std.mem.Allocator, request: http_common.HttpRequest) !http_common.HttpResponse {
            const self: *@This() = @ptrCast(@alignCast(ptr));
            self.calls += 1;
            if (self.mode == .lost) return error.ConnectionResetByPeer;
            if (self.mode == .resync) return http_route_helpers.textResponseWithHeaders(alloc, 409, "source plan operation unavailable", &.{});
            const chunk = std.mem.endsWith(u8, request.uri, "/chunk-v1");
            try std.testing.expectEqual(@as(?usize, if (chunk) wire.max_bytes else 4096), request.max_response_bytes);
            const body = if (chunk) blk: {
                var frame = self.fixture.frame;
                if (self.mode == .corrupt_chunk) frame[90] ^= 1;
                const encoded = try alloc.alloc(u8, std.base64.standard.Encoder.calcSize(frame.len));
                defer alloc.free(encoded);
                const base64 = std.base64.standard.Encoder.encode(encoded, &frame);
                var digest = self.read.digest();
                if (self.mode == .wrong_binding) digest[0] ^= 1;
                break :blk try std.json.Stringify.valueAlloc(alloc, wire.native.ChunkReply{ .version = 1, .request_digest = digest, .observation = self.observation, .chunk_base64 = base64 }, .{});
            } else blk: {
                var digest = self.query.digest();
                if (self.mode == .wrong_binding) digest[0] ^= 1;
                break :blk try std.json.Stringify.valueAlloc(alloc, wire.native.ObservationReply{ .version = 1, .query_digest = digest, .observation = self.observation }, .{});
            };
            defer alloc.free(body);
            const ResponseHeader = @typeInfo(@typeInfo(@TypeOf(http_route_helpers.textResponseWithHeaders)).@"fn".param_types[3].?).pointer.child;
            var headers: [3]ResponseHeader = undefined;
            var count: usize = 0;
            if (self.mode != .missing_ack) {
                headers[count] = .{ .name = route_metadata_api.catalog_route_fence_ack_header, .value = route_metadata_api.catalog_route_fence_ack_value };
                count += 1;
            }
            headers[count] = .{ .name = "Content-Type", .value = if (self.mode == .wrong_type) "text/plain" else "application/json" };
            count += 1;
            if (self.mode == .marker) {
                headers[count] = .{ .name = internal_batch_forwarding.outcome_header, .value = "" };
                count += 1;
            }
            return http_route_helpers.textResponseWithHeaders(alloc, 200, body, headers[0..count]);
        }
    };
    var fixture = try wire.test_support.Fixture.init();
    const observation = try fixture.sealed(a);
    const query: wire.control.Query = .{ .root = observation.root, .spec = try fixture.spec(), .minimum_applied_index = 1 };
    const read: wire.control.ReadRequest = .{ .query = query, .seal = observation.status.?.seal.?, .ordinal = 0 };
    var fake: Fake = .{ .fixture = &fixture, .observation = observation, .query = query, .read = read };
    var client = ApiHttpClient.init(a, .{ .ptr = &fake, .vtable = &.{ .execute = Fake.execute } });
    _ = client.withInternalServiceAuth("source-plan-client-test-secret-long-enough", "source-plan-test");
    const fence: route_metadata_api.CatalogRouteFence = .{ .metadata_group_id = 1, .metadata_incarnation = fixture.source_owner.metadata_incarnation, .catalog_revision = 1, .table_id = 7, .topology_epoch = 1, .route = .{ .group_id = 17, .range_id = 19, .identity_namespace = .{ .table_id = 7, .shard_id = 17, .range_id = 19 } } };
    const observe_input: wire.ObserveRequest = .{ .version = 1, .source_owner = fixture.source_owner, .query = query };
    const chunk_input: wire.ChunkRequest = .{ .version = 1, .source_owner = fixture.source_owner, .request = read };
    try std.testing.expectEqualDeep(observation, try client.fetchGroupSourcePlanObservation("http://node:8080", 17, "docs", observe_input, fence, .{}));
    const owned = try client.fetchGroupSourcePlanChunk("http://node:8080", 17, "docs", chunk_input, fence, .{});
    defer a.free(owned.bytes);
    try std.testing.expectEqualSlices(u8, &fixture.frame, owned.bytes);
    for ([_]Fake.Mode{ .wrong_binding, .corrupt_chunk, .marker, .missing_ack, .wrong_type, .lost, .resync }) |mode| {
        fake.mode = mode;
        const before = fake.calls;
        const expected = switch (mode) {
            .wrong_binding, .corrupt_chunk => error.InvalidSourcePlanWire,
            .lost => error.ReadUnavailable,
            .resync => error.HistoryResynchronizationRequired,
            else => error.InvalidRemoteResponse,
        };
        try std.testing.expectError(expected, client.fetchGroupSourcePlanChunk("http://node:8080", 17, "docs", chunk_input, fence, .{}));
        try std.testing.expectEqual(before + 1, fake.calls);
    }
    try std.testing.expectEqualSlices(u8, &fixture.frame, owned.bytes);
}

test "source scope HTTP client rejects unqualified forged expired and ambiguous read replies" {
    const a = std.testing.allocator;
    const wire = @import("antfly_local_sources").storage_source_scope_control;
    const Fake = struct {
        const Mode = enum { good, wrong_domain, future, missing_ack, wrong_type, marker, lost, too_large };
        mode: Mode = .good,
        query: wire.Query,
        calls: usize = 0,
        fn execute(ptr: *anyopaque, alloc: std.mem.Allocator, request: http_common.HttpRequest) !http_common.HttpResponse {
            const self: *@This() = @ptrCast(@alignCast(ptr));
            self.calls += 1;
            try std.testing.expect(std.mem.endsWith(u8, request.uri, "/source-scope/observe-v1"));
            try std.testing.expectEqual(@as(?usize, wire.max_bytes), request.max_response_bytes);
            if (self.mode == .lost) return error.ConnectionResetByPeer;
            var observed: wire.Observation = .{ .version = 1, .owner = self.query.owner, .domain = self.query.domain, .cut = .{ .term = 1, .index = self.query.minimum_applied_index }, .header = .{ .root = try wire.scope.Basis.fromOwner(self.query.owner) }, .record = null };
            if (self.mode == .wrong_domain) observed.domain[0] ^= 1;
            if (self.mode == .future) observed.cut.index -= 1;
            const body = if (self.mode == .too_large) try alloc.alloc(u8, wire.max_bytes + 1) else try std.json.Stringify.valueAlloc(alloc, observed, .{});
            defer alloc.free(body);
            if (self.mode == .too_large) @memset(body, ' ');
            const Header = @typeInfo(@typeInfo(@TypeOf(http_route_helpers.textResponseWithHeaders)).@"fn".param_types[3].?).pointer.child;
            var headers: [3]Header = undefined;
            var count: usize = 0;
            if (self.mode != .missing_ack) {
                headers[count] = .{ .name = route_metadata_api.catalog_route_fence_ack_header, .value = route_metadata_api.catalog_route_fence_ack_value };
                count += 1;
            }
            headers[count] = .{ .name = "Content-Type", .value = if (self.mode == .wrong_type) "text/plain" else "application/json" };
            count += 1;
            if (self.mode == .marker) {
                headers[count] = .{ .name = internal_batch_forwarding.outcome_header, .value = "" };
                count += 1;
            }
            return http_route_helpers.textResponseWithHeaders(alloc, 200, body, headers[0..count]);
        }
    };
    var namespace: [24]u8 = undefined;
    std.mem.writeInt(u64, namespace[0..8], 7, .big);
    std.mem.writeInt(u64, namespace[8..16], 17, .big);
    std.mem.writeInt(u64, namespace[16..24], 19, .big);
    const query: wire.Query = .{ .version = 1, .owner = .{ .metadata_group_id = 1, .metadata_incarnation = "11111111111111111111111111111111".*, .namespace = namespace, .table_binding = @splat(2), .root_generation = 0, .group_id = 17, .topology_epoch = 1 }, .domain = @splat(3), .minimum_applied_index = 2 };
    const fence: route_metadata_api.CatalogRouteFence = .{ .metadata_group_id = 1, .metadata_incarnation = query.owner.metadata_incarnation, .catalog_revision = 1, .table_id = 7, .topology_epoch = 1, .route = .{ .group_id = 17, .range_id = 19, .identity_namespace = .{ .table_id = 7, .shard_id = 17, .range_id = 19 } } };
    var fake: Fake = .{ .query = query };
    var client = ApiHttpClient.init(a, .{ .ptr = &fake, .vtable = &.{ .execute = Fake.execute } });
    try std.testing.expectError(error.Unauthorized, client.fetchGroupSourceScopeObservation("http://node:8080", 17, "docs", query, fence, .{}));
    try std.testing.expectEqual(@as(usize, 0), fake.calls);
    _ = client.withInternalServiceAuth("source-scope-client-test-secret-long-enough", "source-scope-test");
    const observed = try client.fetchGroupSourceScopeObservation("http://node:8080", 17, "docs", query, fence, .{});
    try std.testing.expect(observed.record == null);
    for ([_]Fake.Mode{ .wrong_domain, .future, .missing_ack, .wrong_type, .marker, .lost, .too_large }) |mode| {
        fake.mode = mode;
        const before = fake.calls;
        const expected: anyerror = switch (mode) {
            .wrong_domain, .future => error.SourceAdmissionCorrupt,
            .lost => error.ReadUnavailable,
            else => error.InvalidRemoteResponse,
        };
        try std.testing.expectError(expected, client.fetchGroupSourceScopeObservation("http://node:8080", 17, "docs", query, fence, .{}));
        try std.testing.expectEqual(before + 1, fake.calls);
    }
}

test "source producer closure HTTP client rejects unqualified forged expired and ambiguous read replies" {
    const a = std.testing.allocator;
    const wire = @import("antfly_local_sources").storage_source_producer_policy;
    const Fake = struct {
        const Mode = enum { good, wrong_owner, future, missing_ack, duplicate_ack, wrong_type, marker, lost, too_large };
        mode: Mode = .good,
        query: wire.Query,
        calls: usize = 0,
        fn execute(ptr: *anyopaque, alloc: std.mem.Allocator, request: http_common.HttpRequest) !http_common.HttpResponse {
            const self: *@This() = @ptrCast(@alignCast(ptr));
            self.calls += 1;
            try std.testing.expect(std.mem.endsWith(u8, request.uri, "/source-producers/observe-v1"));
            try std.testing.expectEqual(@as(?usize, wire.max_observation_bytes), request.max_response_bytes);
            if (self.mode == .lost) return error.ConnectionResetByPeer;
            var observed: wire.Observation = .{ .version = 1, .owner = self.query.owner, .cut = .{ .term = 1, .index = self.query.minimum_applied_index }, .closure = .{ .root = try @import("antfly_local_sources").storage_source_scope.Basis.fromOwner(self.query.owner), .first_closed_at = .{ .term = 1, .index = self.query.minimum_applied_index } } };
            if (self.mode == .wrong_owner) observed.owner.root_generation += 1;
            if (self.mode == .future) observed.cut.index -= 1;
            const body = if (self.mode == .too_large) try alloc.alloc(u8, wire.max_observation_bytes + 1) else try std.json.Stringify.valueAlloc(alloc, observed, .{});
            defer alloc.free(body);
            if (self.mode == .too_large) @memset(body, ' ');
            const Header = @typeInfo(@typeInfo(@TypeOf(http_route_helpers.textResponseWithHeaders)).@"fn".param_types[3].?).pointer.child;
            var headers: [4]Header = undefined;
            var count: usize = 0;
            if (self.mode != .missing_ack) {
                headers[count] = .{ .name = route_metadata_api.catalog_route_fence_ack_header, .value = route_metadata_api.catalog_route_fence_ack_value };
                count += 1;
            }
            if (self.mode == .duplicate_ack) {
                headers[count] = .{ .name = route_metadata_api.catalog_route_fence_ack_header, .value = route_metadata_api.catalog_route_fence_ack_value };
                count += 1;
            }
            headers[count] = .{ .name = "Content-Type", .value = if (self.mode == .wrong_type) "text/plain" else "application/json" };
            count += 1;
            if (self.mode == .marker) {
                headers[count] = .{ .name = internal_batch_forwarding.outcome_header, .value = "" };
                count += 1;
            }
            return http_route_helpers.textResponseWithHeaders(alloc, 200, body, headers[0..count]);
        }
    };
    var namespace: [24]u8 = undefined;
    std.mem.writeInt(u64, namespace[0..8], 7, .big);
    std.mem.writeInt(u64, namespace[8..16], 17, .big);
    std.mem.writeInt(u64, namespace[16..24], 19, .big);
    const query: wire.Query = .{ .version = 1, .owner = .{ .metadata_group_id = 1, .metadata_incarnation = "11111111111111111111111111111111".*, .namespace = namespace, .table_binding = @splat(2), .root_generation = 0, .group_id = 17, .topology_epoch = 1 }, .minimum_applied_index = 2 };
    const fence: route_metadata_api.CatalogRouteFence = .{ .metadata_group_id = 1, .metadata_incarnation = query.owner.metadata_incarnation, .catalog_revision = 1, .table_id = 7, .topology_epoch = 1, .route = .{ .group_id = 17, .range_id = 19, .identity_namespace = .{ .table_id = 7, .shard_id = 17, .range_id = 19 } } };
    var fake: Fake = .{ .query = query };
    var client = ApiHttpClient.init(a, .{ .ptr = &fake, .vtable = &.{ .execute = Fake.execute } });
    try std.testing.expectError(error.Unauthorized, client.fetchGroupSourceProducerClosureObservation("http://node:8080", 17, "docs", query, fence, .{}));
    try std.testing.expectEqual(@as(usize, 0), fake.calls);
    _ = client.withInternalServiceAuth("producer-closure-client-test-secret-long-enough", "producer-closure-test");
    const observed = try client.fetchGroupSourceProducerClosureObservation("http://node:8080", 17, "docs", query, fence, .{});
    try std.testing.expect(observed.closure != null);
    for ([_]Fake.Mode{ .wrong_owner, .future, .missing_ack, .duplicate_ack, .wrong_type, .marker, .lost, .too_large }) |mode| {
        fake.mode = mode;
        const before = fake.calls;
        const expected: anyerror = switch (mode) {
            .wrong_owner, .future => error.SourceAdmissionCorrupt,
            .lost => error.ReadUnavailable,
            else => error.InvalidRemoteResponse,
        };
        try std.testing.expectError(expected, client.fetchGroupSourceProducerClosureObservation("http://node:8080", 17, "docs", query, fence, .{}));
        try std.testing.expectEqual(before + 1, fake.calls);
    }
}

test "source legacy inventory HTTP client binds queries rejects forged replies and frees cancelled pages" {
    const a = std.testing.allocator;
    const wire = @import("../data/source_legacy_inventory_http_wire.zig");
    const Fake = struct {
        const Mode = enum { good, wrong_owner, wrong_nonce, future, bad_cursor, missing_ack, duplicate_ack, wrong_type, marker, lost, too_large, resync, cancel };
        mode: Mode = .good,
        query: wire.Request,
        cancelled: std.atomic.Value(bool) = .init(false),
        calls: usize = 0,
        fn execute(ptr: *anyopaque, alloc: std.mem.Allocator, request: http_common.HttpRequest) !http_common.HttpResponse {
            const self: *@This() = @ptrCast(@alignCast(ptr));
            self.calls += 1;
            try std.testing.expect(std.mem.endsWith(u8, request.uri, "/source-producers/legacy-inventory-v1"));
            try std.testing.expectEqual(@as(?usize, wire.max_reply_bytes), request.max_response_bytes);
            if (self.mode == .lost) return error.ConnectionResetByPeer;
            var observed = try wire.test_support.reply(alloc, self.query);
            defer observed.deinit(alloc);
            if (self.mode == .wrong_owner) observed.observation.owner.root_generation += 1;
            if (self.mode == .wrong_nonce) observed.request_digest[0] ^= 1;
            if (self.mode == .future) observed.observation.cut.index -= 1;
            if (self.mode == .bad_cursor) observed.observation.page.next_after = @splat(0);
            const body = if (self.mode == .too_large) try alloc.alloc(u8, wire.max_reply_bytes + 1) else try std.json.Stringify.valueAlloc(alloc, observed, .{});
            defer alloc.free(body);
            if (self.mode == .too_large) @memset(body, ' ');
            const Header = @typeInfo(@typeInfo(@TypeOf(http_route_helpers.textResponseWithHeaders)).@"fn".param_types[3].?).pointer.child;
            var headers: [4]Header = undefined;
            var count: usize = 0;
            if (self.mode != .missing_ack) {
                headers[count] = .{ .name = route_metadata_api.catalog_route_fence_ack_header, .value = route_metadata_api.catalog_route_fence_ack_value };
                count += 1;
            }
            if (self.mode == .duplicate_ack) {
                headers[count] = .{ .name = route_metadata_api.catalog_route_fence_ack_header, .value = route_metadata_api.catalog_route_fence_ack_value };
                count += 1;
            }
            headers[count] = .{ .name = "Content-Type", .value = if (self.mode == .wrong_type) "text/plain" else "application/json" };
            count += 1;
            if (self.mode == .marker) {
                headers[count] = .{ .name = internal_batch_forwarding.outcome_header, .value = "" };
                count += 1;
            }
            if (self.mode == .cancel) self.cancelled.store(true, .release);
            return http_route_helpers.textResponseWithHeaders(alloc, if (self.mode == .resync) 409 else 200, body, headers[0..count]);
        }
    };
    const query = wire.test_support.fixture();
    const fence: route_metadata_api.CatalogRouteFence = .{ .metadata_group_id = 1, .metadata_incarnation = query.query.owner.metadata_incarnation, .catalog_revision = 1, .table_id = 7, .topology_epoch = 1, .route = .{ .group_id = 17, .range_id = 19, .identity_namespace = .{ .table_id = 7, .shard_id = 17, .range_id = 19 } } };
    var fake: Fake = .{ .query = query };
    var client = ApiHttpClient.init(a, .{ .ptr = &fake, .vtable = &.{ .execute = Fake.execute } });
    try std.testing.expectError(error.Unauthorized, client.fetchGroupLegacyInventory("http://node:8080", 17, "docs", query, fence, .{}));
    try std.testing.expectEqual(@as(usize, 0), fake.calls);
    _ = client.withInternalServiceAuth("producer-closure-client-test-secret-long-enough", "producer-closure-test");
    var observed = try client.fetchGroupLegacyInventory("http://node:8080", 17, "docs", query, fence, .{});
    defer observed.deinit(a);
    try std.testing.expectEqual(@as(usize, 1), observed.observation.page.items.len);
    for ([_]Fake.Mode{ .wrong_owner, .wrong_nonce, .future, .bad_cursor, .missing_ack, .duplicate_ack, .wrong_type, .marker, .lost, .too_large, .resync, .cancel }) |mode| {
        fake.mode = mode;
        fake.cancelled.store(false, .release);
        const before = fake.calls;
        const expected: anyerror = switch (mode) {
            .wrong_owner, .wrong_nonce, .future, .bad_cursor => error.SourceAdmissionCorrupt,
            .resync => error.HistoryResynchronizationRequired,
            .cancel => error.Canceled,
            .lost => error.ReadUnavailable,
            else => error.InvalidRemoteResponse,
        };
        try std.testing.expectError(expected, client.fetchGroupLegacyInventory("http://node:8080", 17, "docs", query, fence, .{ .cancellation = @import("antfly_cancellation").CancellationToken.fromAtomic(&fake.cancelled) }));
        try std.testing.expectEqual(before + 1, fake.calls);
    }
}

test "source producer control HTTP client keeps one attempt and only qualified receipts" {
    const a = std.testing.allocator;
    const wire = @import("../data/source_producer_control_http_wire.zig");
    const Fake = struct {
        const Mode = enum { good, lost, missing_ack, duplicate_ack, forged, marker, wrong_type, oversized, denied, cancel };
        mode: Mode = .good,
        calls: usize = 0,
        request: wire.Request,
        cancelled: std.atomic.Value(bool) = .init(false),
        fn execute(ptr: *anyopaque, alloc: std.mem.Allocator, input: http_common.HttpRequest) !http_common.HttpResponse {
            const self: *@This() = @ptrCast(@alignCast(ptr));
            self.calls += 1;
            try std.testing.expect(std.mem.endsWith(u8, input.uri, "/source-producers/close-v1"));
            try std.testing.expectEqual(@as(?usize, wire.max_reply_bytes), input.max_response_bytes);
            if (self.mode == .lost) return error.ConnectionResetByPeer;
            var reply = try wire.test_support.closedReply(alloc, self.request);
            if (self.mode == .forged) reply.request_digest[0] ^= 1;
            const body = if (self.mode == .oversized) try alloc.alloc(u8, wire.max_reply_bytes + 1) else try std.json.Stringify.valueAlloc(alloc, reply, .{});
            defer alloc.free(body);
            if (self.mode == .oversized) @memset(body, ' ');
            const Header = @typeInfo(@typeInfo(@TypeOf(http_route_helpers.textResponseWithHeaders)).@"fn".param_types[3].?).pointer.child;
            var headers: [4]Header = undefined;
            var count: usize = 0;
            if (self.mode != .missing_ack) {
                headers[count] = .{ .name = route_metadata_api.catalog_route_fence_ack_header, .value = route_metadata_api.catalog_route_fence_ack_value };
                count += 1;
            }
            if (self.mode == .duplicate_ack) {
                headers[count] = .{ .name = route_metadata_api.catalog_route_fence_ack_header, .value = route_metadata_api.catalog_route_fence_ack_value };
                count += 1;
            }
            headers[count] = .{ .name = "Content-Type", .value = if (self.mode == .wrong_type) "text/plain" else "application/json" };
            count += 1;
            if (self.mode == .marker) {
                headers[count] = .{ .name = internal_batch_forwarding.outcome_header, .value = "" };
                count += 1;
            }
            if (self.mode == .cancel) self.cancelled.store(true, .release);
            return http_route_helpers.textResponseWithHeaders(alloc, if (self.mode == .denied) 503 else 200, body, headers[0..count]);
        }
    };
    const input = wire.test_support.fixture();
    const fence: route_metadata_api.CatalogRouteFence = .{ .metadata_group_id = 1, .metadata_incarnation = input.owner.metadata_incarnation, .catalog_revision = 1, .table_id = 7, .topology_epoch = 1, .route = .{ .group_id = 17, .range_id = 19, .identity_namespace = .{ .table_id = 7, .shard_id = 17, .range_id = 19 } } };
    var fake: Fake = .{ .request = input };
    var client = ApiHttpClient.init(a, .{ .ptr = &fake, .vtable = &.{ .execute = Fake.execute } });
    try std.testing.expectError(error.Unauthorized, client.fetchGroupSourceProducerClose("http://node", 17, "docs", input, fence, .{}));
    try std.testing.expectEqual(@as(usize, 0), fake.calls);
    _ = client.withInternalServiceAuth("producer-control-client-secret-long-enough", "producer-control-test");
    try std.testing.expect((try client.fetchGroupSourceProducerClose("http://node", 17, "docs", input, fence, .{})).closed());
    for ([_]Fake.Mode{ .lost, .missing_ack, .duplicate_ack, .forged, .marker, .wrong_type, .oversized, .denied, .cancel }) |mode| {
        fake.mode = mode;
        fake.cancelled.store(false, .release);
        const before = fake.calls;
        const reply = try client.fetchGroupSourceProducerClose("http://node", 17, "docs", input, fence, .{ .cancellation = @import("antfly_cancellation").CancellationToken.fromAtomic(&fake.cancelled) });
        try std.testing.expectEqual(before + 1, fake.calls);
        try std.testing.expect(reply.outcome == null);
        try std.testing.expectEqual(mode == .marker or mode == .cancel, reply.receipt != null);
    }
}

test "source legacy terminal HTTP client keeps one attempt and only qualified receipts" {
    const a = std.testing.allocator;
    const wire = @import("../data/source_legacy_terminal_http_wire.zig");
    const Fake = struct {
        const Mode = enum { good, moved_receipt, lost, missing_ack, duplicate_ack, forged, marker, wrong_type, oversized, denied, cancel };
        mode: Mode = .good,
        calls: usize = 0,
        request: wire.Request,
        cancelled: std.atomic.Value(bool) = .init(false),
        fn execute(ptr: *anyopaque, alloc: std.mem.Allocator, input: http_common.HttpRequest) !http_common.HttpResponse {
            const self: *@This() = @ptrCast(@alignCast(ptr));
            self.calls += 1;
            try std.testing.expect(std.mem.endsWith(u8, input.uri, "/source-producers/legacy-terminal-v1"));
            try std.testing.expectEqual(@as(?usize, wire.max_reply_bytes), input.max_response_bytes);
            if (self.mode == .lost) return error.ConnectionResetByPeer;
            var reply = try wire.test_support.knownReply(alloc, self.request);
            if (self.mode == .forged) reply.request_digest[0] ^= 1;
            if (self.mode == .moved_receipt) {
                reply.receipt.?.index += 1;
                reply.outcome.?.entry = reply.receipt.?;
                reply.outcome.?.cut = reply.receipt.?;
            }
            const body = if (self.mode == .oversized) try alloc.alloc(u8, wire.max_reply_bytes + 1) else try std.json.Stringify.valueAlloc(alloc, reply, .{});
            defer alloc.free(body);
            if (self.mode == .oversized) @memset(body, ' ');
            const Header = @typeInfo(@typeInfo(@TypeOf(http_route_helpers.textResponseWithHeaders)).@"fn".param_types[3].?).pointer.child;
            var headers: [4]Header = undefined;
            var count: usize = 0;
            if (self.mode != .missing_ack) {
                headers[count] = .{ .name = route_metadata_api.catalog_route_fence_ack_header, .value = route_metadata_api.catalog_route_fence_ack_value };
                count += 1;
            }
            if (self.mode == .duplicate_ack) {
                headers[count] = .{ .name = route_metadata_api.catalog_route_fence_ack_header, .value = route_metadata_api.catalog_route_fence_ack_value };
                count += 1;
            }
            headers[count] = .{ .name = "Content-Type", .value = if (self.mode == .wrong_type) "text/plain" else "application/json" };
            count += 1;
            if (self.mode == .marker) {
                headers[count] = .{ .name = internal_batch_forwarding.outcome_header, .value = "" };
                count += 1;
            }
            if (self.mode == .cancel) self.cancelled.store(true, .release);
            return http_route_helpers.textResponseWithHeaders(alloc, if (self.mode == .denied) 503 else 200, body, headers[0..count]);
        }
    };
    const input = wire.test_support.fixture();
    const fence: route_metadata_api.CatalogRouteFence = .{ .metadata_group_id = 1, .metadata_incarnation = input.owner.metadata_incarnation, .catalog_revision = 1, .table_id = 7, .topology_epoch = 1, .route = .{ .group_id = 17, .range_id = 19, .identity_namespace = .{ .table_id = 7, .shard_id = 17, .range_id = 19 } } };
    var fake: Fake = .{ .request = input };
    var client = ApiHttpClient.init(a, .{ .ptr = &fake, .vtable = &.{ .execute = Fake.execute } });
    try std.testing.expectError(error.Unauthorized, client.fetchGroupLegacyTerminal("http://node", 17, "docs", input, fence, .{}));
    try std.testing.expectEqual(@as(usize, 0), fake.calls);
    _ = client.withInternalServiceAuth("producer-control-client-secret-long-enough", "producer-control-test");
    try std.testing.expect((try client.fetchGroupLegacyTerminal("http://node", 17, "docs", input, fence, .{})).confirmed());
    for ([_]Fake.Mode{ .lost, .missing_ack, .duplicate_ack, .forged, .marker, .wrong_type, .oversized, .denied, .cancel }) |mode| {
        fake.mode = mode;
        fake.cancelled.store(false, .release);
        const before = fake.calls;
        const reply = try client.fetchGroupLegacyTerminal("http://node", 17, "docs", input, fence, .{ .cancellation = @import("antfly_cancellation").CancellationToken.fromAtomic(&fake.cancelled) });
        try std.testing.expectEqual(before + 1, fake.calls);
        try std.testing.expect(reply.outcome == null);
        try std.testing.expectEqual(mode == .marker or mode == .cancel, reply.receipt != null);
    }
    var recovery = input;
    recovery.operation = .recover;
    recovery.request_id[0] ^= 1;
    recovery.receipt = (try wire.test_support.knownReply(a, input)).receipt;
    recovery.minimum_applied_index = recovery.receipt.?.index;
    fake.request = recovery;
    for ([_]Fake.Mode{ .good, .lost, .moved_receipt, .missing_ack, .marker, .cancel }) |mode| {
        fake.mode = mode;
        fake.cancelled.store(false, .release);
        const before = fake.calls;
        const reply = try client.fetchGroupLegacyTerminal("http://node", 17, "docs", recovery, fence, .{ .cancellation = @import("antfly_cancellation").CancellationToken.fromAtomic(&fake.cancelled) });
        try std.testing.expectEqual(before + 1, fake.calls);
        try std.testing.expectEqualDeep(recovery.receipt, reply.receipt);
        try std.testing.expectEqual(mode == .good, reply.confirmed());
    }
}

test "source scope control HTTP client preserves captured authority and never retries ambiguous dispatch" {
    try @import("source_scope_control_client_test.zig").run(ApiHttpClient);
}

test "source scope retirement client preserves owned exact recovery and refuses replay" {
    try @import("source_retirement_transport_test.zig").run(ApiHttpClient);
}

test "distributed txn producer HTTP preserves native origin and coordinator roles" {
    const http_server = @import("antfly_source_root").antfly_sources.http_server;
    const http_test_runtime = @import("http_test_runtime.zig");
    const std_http_executor = @import("../raft/transport/std_http_executor.zig");
    const bound_writes = @import("antfly_local_sources").api_local_table_writes;
    const contract = @import("antfly_local_sources").api_local_transaction_contract;
    const StatusSource = struct {
        fn snapshot(_: *anyopaque) !@import("../metadata/api.zig").AdminSnapshot {
            const tables = @import("../metadata/table_manager.zig");
            return .{
                .status = .{ .metadata_group_id = 1, .metrics = .{} },
                .tables = @constCast((&[_]tables.TableRecord{.{ .table_id = 7, .name = "docs", .placement_role = "data" }})[0..]),
                .ranges = @constCast((&[_]tables.RangeRecord{.{ .table_id = 7, .group_id = 2, .range_id = 2, .start_key = "", .end_key = null }})[0..]),
                .stores = @constCast((&[_]tables.StoreRecord{})[0..]),
                .placement_intents = @constCast((&[_]@import("../raft/reconciler.zig").PlacementIntent{})[0..]),
                .split_transitions = @constCast((&[_]@import("../metadata/transition_state.zig").SplitTransitionRecord{})[0..]),
                .merge_transitions = @constCast((&[_]@import("../metadata/transition_state.zig").MergeTransitionRecord{})[0..]),
            };
        }
        fn catalog(_: *anyopaque, alloc: std.mem.Allocator, _: @import("antfly_local_sources").api_operation.RequestContext, call: @import("../system_catalog/server_call.zig").Call) ![]u8 {
            const domain = @import("antfly_local_sources").system_catalog_domain;
            if (call == .resolve) {
                try std.testing.expectEqualStrings("docs", call.resolve.table);
                return std.json.Stringify.valueAlloc(alloc, domain.ResolvedTable{ .table_id = 7, .name = "docs" }, .{});
            }
            if (call == .write_validation) {
                try std.testing.expectEqualStrings("docs", call.write_validation);
                return std.json.Stringify.valueAlloc(alloc, @import("../system_catalog/projection.zig").WriteValidation{ .schema_json = "" }, .{});
            }
            if (call != .resolve_many) return error.UnexpectedCatalogCall;
            const request = call.resolve_many;
            const tables = try alloc.alloc(?domain.ResolvedTable, request.targets.len);
            defer alloc.free(tables);
            for (request.targets, tables) |target, *table| {
                try std.testing.expectEqualStrings("docs", target.table);
                table.* = .{ .table_id = 7, .name = "docs" };
            }
            const resolved = try alloc.alloc(?[]const u8, request.storage_names.len);
            defer alloc.free(resolved);
            for (request.storage_names, resolved) |name, *logical| {
                try std.testing.expectEqualStrings("docs", name);
                logical.* = "docs";
            }
            const bindings = try alloc.alloc(?domain.ResolvedTable, if (request.include_storage_bindings) resolved.len else 0);
            defer alloc.free(bindings);
            for (bindings) |*binding| binding.* = .{ .table_id = 7, .name = "docs" };
            return std.json.Stringify.valueAlloc(alloc, domain.ResolvedMany{ .revision = 1, .tables = tables, .logical_names = resolved, .storage_tables = bindings }, .{});
        }
        fn freeSnapshot(_: *anyopaque, _: *@import("../metadata/api.zig").AdminSnapshot) void {}
        fn status(_: *anyopaque) !@import("../metadata/api.zig").MetadataStatus {
            return .{ .metadata_group_id = 1, .metrics = .{}, .projected_stores = 1 };
        }
    };
    const a = std.testing.allocator;
    var directory = try TestDirectory.init("producer-native-http");
    defer directory.cleanup();
    var db = try db_mod.DB.open(a, directory.path(), .{ .identity_namespace = .{ .table_id = 7, .shard_id = 2, .range_id = 2 }, .online_source_authority = .native, .start_index_workers = false, .start_optional_runtimes = false });
    defer db.close();
    var bound = bound_writes.BoundTableWriteSource.init("docs", &db);
    bound.owner_group_id = 2;
    const Capture = struct {
        fn transaction(ptr: *anyopaque, allocator: std.mem.Allocator, tables: []const txn_api.TableCommitRequest, sync: db_mod.types.SyncLevel, cancellation: db_mod.types.CancellationToken) !?txn_api.CommitOutcome {
            for (tables) |table| try std.testing.expectEqual(.ordinary, table.source_producer);
            return bound_writes.BoundTableWriteSource.commitTransactionWithCancellation(ptr, allocator, tables, sync, cancellation);
        }
        fn stable(ptr: *anyopaque, allocator: std.mem.Allocator, id: db_mod.types.TxnId, timestamp: u64, tables: []const txn_api.TableCommitRequest, sync: db_mod.types.SyncLevel, cancellation: db_mod.types.CancellationToken) !?txn_api.CommitOutcome {
            for (tables) |table| try std.testing.expectEqual(.ordinary, table.source_producer);
            return bound_writes.BoundTableWriteSource.commitTransactionWithIdAndCancellation(ptr, allocator, id, timestamp, tables, sync, cancellation);
        }
        fn commit(ptr: *anyopaque, allocator: std.mem.Allocator, tables: []const txn_api.TableCommitRequest, sync: db_mod.types.SyncLevel, cancellation: db_mod.types.CancellationToken) !?txn_api.CommitOutcome {
            for (tables) |table| try std.testing.expectEqual(.ordinary, table.source_producer);
            return bound_writes.BoundTableWriteSource.commitBatchWithCancellation(ptr, allocator, tables, sync, cancellation);
        }
    };
    var native_source = bound.source();
    var native_vtable = native_source.vtable.*;
    native_vtable.commit_batch_with_cancellation = Capture.commit;
    native_vtable.commit_transaction_with_cancellation = Capture.transaction;
    native_vtable.commit_transaction_with_id_with_cancellation = Capture.stable;
    native_source.vtable = &native_vtable;
    var status_context: u8 = 0;
    var server = http_server.ApiHttpServer.init(a, .{ .internal_service_secret = "producer-native-http-secret" }, .{ .ptr = &status_context, .vtable = &.{ .status = StatusSource.status, .admin_snapshot = StatusSource.snapshot, .free_admin_snapshot = StatusSource.freeSnapshot, .system_catalog = StatusSource.catalog } }, null, native_source);
    defer server.deinit();
    var listener = try http_test_runtime.Runtime.startOwned(a, &server);
    defer listener.deinit();
    const base = try listener.baseUri(a);
    defer a.free(base);
    var executor = std_http_executor.StdHttpExecutor.init(a, .{});
    defer executor.deinit();
    var client = ApiHttpClient.init(a, executor.executor());
    _ = client.withInternalServiceAuth("producer-native-http-secret", null);
    const own = try contract.participantIdForGroupScoped(a, "docs", 2, null, null);
    defer a.free(own);
    const other = try contract.participantIdForGroupScoped(a, "docs", 1, null, null);
    defer a.free(other);
    for ([_]@FieldType(db_mod.types.BatchRequest, "source_producer"){ .ordinary, .legacy_cdc }, 0..) |producer, n| {
        for ([_]bool{ true, false }, 0..) |coordinator, role| {
            const id: [16]u8 = @splat(@intCast(30 + n * 2 + role));
            const begin = try txn_api.encodeTxnBeginRequest(a, .{ .source_producer = producer, .txn_id = id, .begin_timestamp = 100, .retain_terminal = true, .participants = if (coordinator) &.{own} else &.{ other, own } });
            defer a.free(begin);
            _ = try client.fetchGroupTxnBegin(base, 2, "docs", begin);
            try std.testing.expectEqual(coordinator, try db.transactionRetainsCoordinatorAcknowledgement(id));
            const prepare = try txn_api.encodeTxnPrepareRequest(a, .{ .txn_id = id, .req = .{ .completion_ordinary_producer = producer == .ordinary, .completion_legacy_producer = producer == .legacy_cdc, .writes = &.{.{ .key = "row", .value = "{}" }} } });
            defer a.free(prepare);
            _ = try client.fetchGroupTxnPrepare(base, 2, "docs", prepare);
            const resolve = try txn_api.encodeTxnResolveRequest(a, .{ .txn_id = id, .status = .committed, .commit_version = 200 + n * 2 + role, .sync_level = .write });
            defer a.free(resolve);
            _ = try client.fetchGroupTxnResolve(base, 2, "docs", resolve);
            try std.testing.expectEqual(db_mod.types.TxnStatus.committed, try db.getTransactionStatus(id));
            try std.testing.expectError(error.DecisionConflict, client.fetchGroupTxnBegin(base, 2, "docs", begin));
            for ([_]@FieldType(db_mod.types.BatchRequest, "source_producer"){ .unlabelled, if (producer == .ordinary) .legacy_cdc else .ordinary }) |changed| {
                const reclassified = try txn_api.encodeTxnBeginRequest(a, .{ .source_producer = changed, .txn_id = id, .begin_timestamp = 100, .retain_terminal = true, .participants = if (coordinator) &.{own} else &.{ other, own } });
                defer a.free(reclassified);
                try std.testing.expectError(error.SourceTransactionIdentityConflict, client.fetchGroupTxnBegin(base, 2, "docs", reclassified));
                try std.testing.expectEqual(db_mod.types.TxnStatus.committed, try db.getTransactionStatus(id));
            }
        }
    }
    var public_batch = try client.fetchBatch(base, "docs", "{\"inserts\":{\"public-row\":{}},\"source_producer\":\"legacy_cdc\"}");
    defer public_batch.deinit(a);
    const public_row = (try db.get(a, "public-row")) orelse return error.TestExpectedProducerRow;
    defer a.free(public_row);
    var public_commit = try client.fetchTransactionCommit(base, "{\"read_set\":[],\"tables\":{\"docs\":{\"inserts\":{\"public-txn-row\":{}}}},\"sync_level\":\"write\",\"source_producer\":\"legacy_cdc\"}");
    defer public_commit.deinit(a);
    try std.testing.expectEqual(@as(u16, 200), public_commit.status);
    const public_txn_row = (try db.get(a, "public-txn-row")) orelse return error.TestExpectedProducerRow;
    defer a.free(public_txn_row);
    var unreviewed = native_source;
    unreviewed.supports_transaction_producers = false;
    server.table_writes = unreviewed;
    defer server.table_writes = native_source;
    var unavailable_batch = try client.fetchBatchResponse(base, "docs", "{\"inserts\":{\"unreviewed-row\":{}}}");
    defer unavailable_batch.deinit(a);
    try std.testing.expectEqual(@as(u16, 503), unavailable_batch.status);
    try std.testing.expect(try db.get(a, "unreviewed-row") == null);
    try std.testing.expectError(error.UnexpectedHttpStatus, client.fetchTransactionCommit(base, "{\"read_set\":[],\"tables\":{\"docs\":{\"inserts\":{\"unreviewed-txn-row\":{}}}},\"sync_level\":\"write\"}"));
    try std.testing.expect(try db.get(a, "unreviewed-txn-row") == null);
    const row = (try db.get(a, "row")) orelse return error.TestExpectedProducerRow;
    defer a.free(row);
    try std.testing.expectEqualStrings("{}", row);
}

test "distributed txn producer BEGIN conflict requires correlated provenance" {
    const Fake = struct {
        reply: []const u8,
        fn execute(ptr: *anyopaque, a: std.mem.Allocator, _: http_common.HttpRequest) !http_common.HttpResponse {
            const self: *@This() = @ptrCast(@alignCast(ptr));
            return .{ .status = 409, .body = try a.dupe(u8, self.reply) };
        }
    };
    const a = std.testing.allocator;
    const input: txn_api.TxnBeginRequest = .{ .source_producer = .ordinary, .txn_id = @splat(1), .begin_timestamp = 100, .participants = &.{"participant"} };
    const body = try txn_api.encodeTxnBeginRequest(a, input);
    defer a.free(body);
    var fake: Fake = .{ .reply = "decision conflict" };
    var client = ApiHttpClient.init(a, .{ .ptr = &fake, .vtable = &.{ .execute = Fake.execute } });
    try std.testing.expectError(error.CommitDecisionUnknown, client.fetchGroupTxnBegin("http://peer", 1, "docs", body));
    const proof = try txn_api.encodeProducerBeginConflict(a, input);
    defer a.free(proof);
    fake.reply = proof;
    try std.testing.expectError(error.DecisionConflict, client.fetchGroupTxnBegin("http://peer", 1, "docs", body));
    var changed = input;
    changed.txn_id = @splat(2);
    const wrong_id = try txn_api.encodeProducerBeginConflict(a, changed);
    defer a.free(wrong_id);
    fake.reply = wrong_id;
    try std.testing.expectError(error.CommitDecisionUnknown, client.fetchGroupTxnBegin("http://peer", 1, "docs", body));
    changed = input;
    changed.source_producer = .legacy_cdc;
    const wrong_origin = try txn_api.encodeProducerBeginConflict(a, changed);
    defer a.free(wrong_origin);
    fake.reply = wrong_origin;
    try std.testing.expectError(error.CommitDecisionUnknown, client.fetchGroupTxnBegin("http://peer", 1, "docs", body));
}
