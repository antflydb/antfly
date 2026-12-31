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

//! Local-query request and response contracts shared by routing and storage.

const std = @import("std");
const record_reader = @import("antfly-json").records;
const filter_predicate = @import("../storage/db/query/predicate.zig");
const graph_mod = @import("../graph/graph.zig");
const query_api = @import("query.zig");
const query_contract = @import("query_contract.zig");
const distributed_graph = @import("graph.zig");
const platform_time = @import("antfly_platform").time;
const distributed_stats_mod = @import("../search/distributed_stats.zig");
const db_mod = @import("../storage/db/control_root.zig");

pub const algebraic_ir = db_mod.algebraic.ir;

/// Bind private document controls after selecting a physical route, before
/// encoding either a compiled-owner call or a remote shard request.
pub fn bindDocumentAuthorityToGroup(req: db_mod.types.SearchRequest, group_id: u64) !db_mod.types.SearchRequest {
    if (req.document_authority_mode == .none) return req;
    if (group_id == 0 or (req.document_authority_group != 0 and req.document_authority_group != group_id)) return error.InvalidQueryRequest;
    var scoped = req;
    scoped.document_authority_group = group_id;
    return scoped;
}

pub fn checkQueryDeadline(req: db_mod.types.SearchRequest) !void {
    return @import("query_response.zig").checkDeadline(&req);
}

pub const algebraic_law = db_mod.algebraic.law;

pub const algebraic_planner = db_mod.algebraic.planner;

pub const TextStatsRequestMode = enum {
    query_request,
    explicit_fields,
    background_fields,
};

pub const OwnedTextStatsFieldRequest = struct {
    index_name: ?[]const u8 = null,
    field: []const u8,
    terms: [][]const u8 = &.{},

    pub fn deinit(self: *OwnedTextStatsFieldRequest, alloc: std.mem.Allocator) void {
        if (self.index_name) |index_name| alloc.free(index_name);
        alloc.free(self.field);
        for (self.terms) |term| alloc.free(term);
        if (self.terms.len > 0) alloc.free(self.terms);
        self.* = undefined;
    }
};

pub const OwnedBackgroundTextStatsFieldRequest = struct {
    aggregation_name: []const u8,
    index_name: ?[]const u8 = null,
    field: []const u8,
    terms: [][]const u8 = &.{},
    background_query: db_mod.aggregations.BackgroundQuery,

    pub fn deinit(self: *OwnedBackgroundTextStatsFieldRequest, alloc: std.mem.Allocator) void {
        alloc.free(self.aggregation_name);
        if (self.index_name) |index_name| alloc.free(index_name);
        alloc.free(self.field);
        for (self.terms) |term| alloc.free(term);
        if (self.terms.len > 0) alloc.free(self.terms);
        switch (self.background_query) {
            .match_all => {},
            .match => |query| {
                alloc.free(query.field);
                alloc.free(query.text);
            },
            .term => |query| {
                alloc.free(query.field);
                alloc.free(query.term);
            },
        }
        self.* = undefined;
    }
};

pub const TextStatsFieldRequestInput = struct {
    index_name: ?[]const u8 = null,
    field: []const u8,
    terms: []const []const u8,
};

pub const BackgroundTextStatsFieldRequestInput = struct {
    aggregation_name: []const u8,
    index_name: ?[]const u8 = null,
    field: []const u8,
    terms: []const []const u8,
    background_query: std.json.Value,
};

pub const TextStatsRequestInput = struct {
    _privacy_policy_version: ?std.json.Value = null,
    _native_cut: ?std.json.Value = null,
    _identity_read_generation: ?u64 = null,
    _resolved_doc_filter: ?std.json.Value = null,
    query_request: ?std.json.Value = null,
    fields: ?[]const TextStatsFieldRequestInput = null,
    background_fields: ?[]const BackgroundTextStatsFieldRequestInput = null,
};

pub const AlgebraicPartialsRequestInput = struct {
    _native_cut: ?std.json.Value = null,
    index_name: ?[]const u8 = null,
    _identity_read_generation: ?u64 = null,
    tensor_access_paths: ?[]const AlgebraicTensorAccessPathInput = null,
    tensor_exprs: ?[]const AlgebraicTensorExprInput = null,
    tensor_program: ?AlgebraicTensorProgramInput = null,
};

pub const AlgebraicTensorAccessPathInput = query_contract.AlgebraicTensorAccessPathEnvelopeInput;

pub const AlgebraicTensorExprInput = query_contract.AlgebraicTensorExprEnvelopeInput;

pub const AlgebraicTensorProgramInput = query_contract.AlgebraicTensorProgramEnvelopeInput;

pub const ParsedAlgebraicPartialsRequest = struct {
    index_name: ?[]u8 = null,
    identity_read_generation: ?u64 = null,
    tensor_access_paths: []OwnedAlgebraicTensorAccessPath = &.{},
    tensor_exprs: []OwnedAlgebraicTensorExpr = &.{},
    tensor_program: ?OwnedAlgebraicTensorProgram = null,

    pub fn deinit(self: *ParsedAlgebraicPartialsRequest, alloc: std.mem.Allocator) void {
        if (self.index_name) |value| alloc.free(value);
        for (self.tensor_access_paths) |*item| item.deinit(alloc);
        if (self.tensor_access_paths.len > 0) alloc.free(self.tensor_access_paths);
        for (self.tensor_exprs) |*item| item.deinit(alloc);
        if (self.tensor_exprs.len > 0) alloc.free(self.tensor_exprs);
        if (self.tensor_program) |*program| program.deinit(alloc);
        self.* = undefined;
    }
};

pub const OwnedAlgebraicTensorAccessPath = query_contract.OwnedAlgebraicTensorAccessPathEnvelope;

pub const OwnedAlgebraicTensorExpr = query_contract.OwnedAlgebraicTensorExprEnvelope;

pub const OwnedAlgebraicTensorProgram = query_contract.OwnedAlgebraicTensorProgramEnvelope;

pub const ParsedExplicitTextStatsRequest = struct {
    privacy_policy_version: ?[64]u8 = null,
    identity_read_generation: ?u64 = null,
    resolved_doc_filter: ?db_mod.doc_filter_wire.ParsedResolvedDocFilter = null,
    items: []OwnedTextStatsFieldRequest = &.{},

    pub fn deinit(self: *ParsedExplicitTextStatsRequest, alloc: std.mem.Allocator) void {
        if (self.resolved_doc_filter) |*filter| filter.deinit(alloc);
        for (self.items) |*item| item.deinit(alloc);
        if (self.items.len > 0) alloc.free(self.items);
        self.* = undefined;
    }
};

pub const ParsedBackgroundTextStatsRequest = struct {
    privacy_policy_version: ?[64]u8 = null,
    identity_read_generation: ?u64 = null,
    resolved_doc_filter: ?db_mod.doc_filter_wire.ParsedResolvedDocFilter = null,
    items: []OwnedBackgroundTextStatsFieldRequest = &.{},

    pub fn deinit(self: *ParsedBackgroundTextStatsRequest, alloc: std.mem.Allocator) void {
        if (self.resolved_doc_filter) |*filter| filter.deinit(alloc);
        for (self.items) |*item| item.deinit(alloc);
        if (self.items.len > 0) alloc.free(self.items);
        self.* = undefined;
    }
};

pub const ParsedTextStatsRequest = union(TextStatsRequestMode) {
    query_request: query_api.OwnedQueryRequest,
    explicit_fields: ParsedExplicitTextStatsRequest,
    background_fields: ParsedBackgroundTextStatsRequest,

    pub fn deinit(self: *ParsedTextStatsRequest, alloc: std.mem.Allocator) void {
        switch (self.*) {
            .query_request => |*request| request.deinit(alloc),
            .explicit_fields => |*request| request.deinit(alloc),
            .background_fields => |*request| request.deinit(alloc),
        }
        self.* = undefined;
    }
};

pub fn graphRequestBudgeted(input: anytype) !@TypeOf(input) {
    var req = input;
    if (distributed_graph.executionDeadlineFromTimeoutMs(input.timeout_ms)) |relative| {
        req.execution_deadline_ns = @min(relative, input.execution_deadline_ns orelse relative);
    }
    try @import("routing_budget.zig").RouteBudget.fromRequest(req).checkpoint();
    return req;
}

/// The frontier changes start keys, not the indexes required by this group.
/// An empty traversal still enters the same visibility and cancellation gate.
pub fn graphExpandAdmission(alloc: std.mem.Allocator, req: distributed_graph.GraphExpandRequest) !db_mod.types.SearchRequest {
    if (req.frontier.len == 0) return .{ .execution_deadline_ns = req.execution_deadline_ns, .cancellation = req.cancellation };
    return distributed_graph.frontierItemToSearchRequest(alloc, req, req.frontier[0]);
}

pub fn graphLookupOptions(req: distributed_graph.GraphEdgesRequest) db_mod.types.LookupOptions {
    return .{ .execution_deadline_ns = req.execution_deadline_ns, .cancellation = req.cancellation };
}

pub fn graphHydrateRequestHasResolvedDocFilter(req: distributed_graph.GraphHydrateRequest) bool {
    return req.resolved_doc_filter != null;
}

pub fn graphHydrateSearchRequest(req: distributed_graph.GraphHydrateRequest) db_mod.types.SearchRequest {
    return .{
        .query = .{ .match_all = {} },
        .recorded_context_audience = req.recorded_context_audience,
        .filter_query_json = req.filter_query_json,
        .exclusion_query_json = req.exclusion_query_json,
        .include_stored = req.include_stored,
        .fields = req.fields,
        .include_all_fields = req.include_all_fields,
        .resolved_doc_filter = req.resolved_doc_filter,
        .resolved_doc_filter_wire_context = req.resolved_doc_filter_wire_context,
        .identity_read_generation = req.identity_read_generation,
        .execution_deadline_ns = req.execution_deadline_ns orelse distributed_graph.executionDeadlineFromTimeoutMs(req.timeout_ms),
        .cancellation = req.cancellation,
    };
}

pub fn parseTextStatsRequest(
    alloc: std.mem.Allocator,
    table_name: []const u8,
    body: []const u8,
) !ParsedTextStatsRequest {
    var parsed = try record_reader.parseFromSlice(TextStatsRequestInput, alloc, body, .{});
    defer parsed.deinit();
    const version = if (parsed.value._privacy_policy_version) |value| try query_contract.parsePrivacyPolicyVersion(value) else null;
    if (parsed.value.query_request) |query_value| {
        if (parsed.value._resolved_doc_filter != null) return error.InvalidQueryRequest;
        const encoded_query = try std.json.Stringify.valueAlloc(alloc, query_value, .{});
        defer alloc.free(encoded_query);
        var owned = try query_api.parseQueryRequest(alloc, null, table_name, encoded_query);
        errdefer owned.deinit(alloc);
        if (version) |expected| {
            if (owned.req.privacy_policy_version) |nested| if (!std.mem.eql(u8, &expected, &nested)) return error.InvalidQueryRequest;
            owned.req.privacy_policy_version = expected;
        }
        return .{ .query_request = owned };
    }
    if (parsed.value.fields) |fields_value| {
        var resolved_doc_filter = if (parsed.value._resolved_doc_filter) |filter_value|
            try db_mod.doc_filter_wire.parseFilterEnvelopeAlloc(alloc, filter_value)
        else
            null;
        errdefer if (resolved_doc_filter) |*filter| filter.deinit(alloc);
        const identity_read_generation = try identityGenerationFromTextStatsResolvedFilter(parsed.value._identity_read_generation, if (resolved_doc_filter) |*filter| filter else null);
        const items = try alloc.alloc(OwnedTextStatsFieldRequest, fields_value.len);
        var initialized: usize = 0;
        errdefer {
            for (items[0..initialized]) |*item| item.deinit(alloc);
            if (items.len > 0) alloc.free(items);
        }
        for (fields_value, 0..) |field_value, i| {
            const terms = try alloc.alloc([]const u8, field_value.terms.len);
            var initialized_terms: usize = 0;
            errdefer {
                for (terms[0..initialized_terms]) |term| alloc.free(term);
                if (terms.len > 0) alloc.free(terms);
            }
            for (field_value.terms, 0..) |term_value, term_idx| {
                terms[term_idx] = try alloc.dupe(u8, term_value);
                initialized_terms += 1;
            }
            items[i] = .{
                .index_name = if (field_value.index_name) |index_name_value| try alloc.dupe(u8, index_name_value) else null,
                .field = try alloc.dupe(u8, field_value.field),
                .terms = terms,
            };
            initialized += 1;
        }
        return .{ .explicit_fields = .{
            .privacy_policy_version = version,
            .identity_read_generation = identity_read_generation,
            .resolved_doc_filter = resolved_doc_filter,
            .items = items,
        } };
    }
    if (parsed.value.background_fields) |fields_value| {
        var resolved_doc_filter = if (parsed.value._resolved_doc_filter) |filter_value|
            try db_mod.doc_filter_wire.parseFilterEnvelopeAlloc(alloc, filter_value)
        else
            null;
        errdefer if (resolved_doc_filter) |*filter| filter.deinit(alloc);
        const identity_read_generation = try identityGenerationFromTextStatsResolvedFilter(parsed.value._identity_read_generation, if (resolved_doc_filter) |*filter| filter else null);
        const items = try alloc.alloc(OwnedBackgroundTextStatsFieldRequest, fields_value.len);
        var initialized: usize = 0;
        errdefer {
            for (items[0..initialized]) |*item| item.deinit(alloc);
            if (items.len > 0) alloc.free(items);
        }
        for (fields_value, 0..) |field_value, i| {
            const terms = try alloc.alloc([]const u8, field_value.terms.len);
            var initialized_terms: usize = 0;
            errdefer {
                for (terms[0..initialized_terms]) |term| alloc.free(term);
                if (terms.len > 0) alloc.free(terms);
            }
            for (field_value.terms, 0..) |term_value, term_idx| {
                terms[term_idx] = try alloc.dupe(u8, term_value);
                initialized_terms += 1;
            }
            items[i] = .{
                .aggregation_name = try alloc.dupe(u8, field_value.aggregation_name),
                .index_name = if (field_value.index_name) |index_name_value| try alloc.dupe(u8, index_name_value) else null,
                .field = try alloc.dupe(u8, field_value.field),
                .terms = terms,
                .background_query = try parseBackgroundQueryRequestAlloc(alloc, field_value.background_query),
            };
            initialized += 1;
        }
        return .{ .background_fields = .{
            .privacy_policy_version = version,
            .identity_read_generation = identity_read_generation,
            .resolved_doc_filter = resolved_doc_filter,
            .items = items,
        } };
    }
    return error.InvalidQueryRequest;
}

test "local query contract text stats wire preserves privacy controls and rejects unknown metadata" {
    const a = std.testing.allocator;
    const version = "aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa";
    for ([_][]const u8{ "none", version }) |value| {
        const expected: [64]u8 = if (std.mem.eql(u8, value, "none")) @splat(0) else version.*;
        const bodies = [_][]const u8{
            "\"fields\":[{\"field\":\"body\",\"terms\":[\"alpha\"]}]",
            "\"background_fields\":[{\"aggregation_name\":\"sig\",\"field\":\"body\",\"terms\":[\"alpha\"],\"background_query\":{\"match_all\":{}}}]",
            "\"query_request\":{}",
        };
        for (bodies) |body| {
            const wire = try std.fmt.allocPrint(a, "{{\"_privacy_policy_version\":\"{s}\",{s}}}", .{ value, body });
            defer a.free(wire);
            var parsed = try parseTextStatsRequest(a, "docs", wire);
            defer parsed.deinit(a);
            const actual = switch (parsed) {
                .explicit_fields => |request| request.privacy_policy_version,
                .background_fields => |request| request.privacy_policy_version,
                .query_request => |request| request.req.privacy_policy_version,
            };
            try std.testing.expect(actual != null);
            try std.testing.expectEqualSlices(u8, &expected, &actual.?);
        }
    }
    try std.testing.expectError(error.InvalidQueryRequest, parseTextStatsRequest(a, "docs", "{\"_privacy_policy_version\":\"bad\",\"fields\":[]}"));
    try std.testing.expectError(error.UnknownField, parseTextStatsRequest(a, "docs", "{\"unexpected\":true,\"fields\":[]}"));
    const conflicting = try std.fmt.allocPrint(a, "{{\"_privacy_policy_version\":\"{s}\",\"query_request\":{{\"_privacy_policy_version\":\"none\"}}}}", .{version});
    defer a.free(conflicting);
    try std.testing.expectError(error.InvalidQueryRequest, parseTextStatsRequest(a, "docs", conflicting));
}

pub fn identityGenerationFromTextStatsResolvedFilter(
    explicit_generation: ?u64,
    resolved_doc_filter: ?*const db_mod.doc_filter_wire.ParsedResolvedDocFilter,
) !?u64 {
    const filter = resolved_doc_filter orelse return explicit_generation;
    if (explicit_generation) |generation| {
        if (generation != filter.context.identity_read_generation) return error.InvalidQueryRequest;
        return generation;
    }
    return filter.context.identity_read_generation;
}

pub fn parseAlgebraicPartialsRequest(
    alloc: std.mem.Allocator,
    body: []const u8,
) !ParsedAlgebraicPartialsRequest {
    var parsed = record_reader.parseFromSlice(AlgebraicPartialsRequestInput, alloc, body, .{}) catch |err| switch (err) {
        error.UnknownField => return error.InvalidQueryRequest,
        else => return err,
    };
    defer parsed.deinit();
    const exprs_value = parsed.value.tensor_exprs orelse &.{};
    const has_program = parsed.value.tensor_program != null;
    if (exprs_value.len == 0 and !has_program) return error.InvalidQueryRequest;
    if (has_program and exprs_value.len > 0) return error.InvalidQueryRequest;
    const paths_value = parsed.value.tensor_access_paths orelse return error.InvalidQueryRequest;
    const expected_proof_count = if (exprs_value.len > 0) exprs_value.len else paths_value.len;
    if (paths_value.len != expected_proof_count) return error.InvalidQueryRequest;
    const tensor_access_paths = blk: {
        const paths = try alloc.alloc(OwnedAlgebraicTensorAccessPath, paths_value.len);
        var paths_initialized: usize = 0;
        errdefer {
            for (paths[0..paths_initialized]) |*item| item.deinit(alloc);
            if (paths.len > 0) alloc.free(paths);
        }
        for (paths_value, 0..) |path_value, i| {
            paths[i] = try parseAlgebraicTensorAccessPathAlloc(alloc, path_value);
            paths_initialized += 1;
        }
        break :blk paths;
    };
    errdefer {
        for (tensor_access_paths) |*item| item.deinit(alloc);
        if (tensor_access_paths.len > 0) alloc.free(tensor_access_paths);
    }
    const tensor_exprs = blk: {
        const exprs = try alloc.alloc(OwnedAlgebraicTensorExpr, exprs_value.len);
        var exprs_initialized: usize = 0;
        errdefer {
            for (exprs[0..exprs_initialized]) |*item| item.deinit(alloc);
            if (exprs.len > 0) alloc.free(exprs);
        }
        for (exprs_value, 0..) |expr_value, i| {
            exprs[i] = try query_contract.parseAlgebraicTensorExprEnvelopeInputAlloc(alloc, expr_value);
            exprs_initialized += 1;
        }
        break :blk exprs;
    };
    errdefer {
        for (tensor_exprs) |*item| item.deinit(alloc);
        if (tensor_exprs.len > 0) alloc.free(tensor_exprs);
    }
    var tensor_program: ?OwnedAlgebraicTensorProgram = null;
    errdefer if (tensor_program) |*program| program.deinit(alloc);
    if (parsed.value.tensor_program) |program_value| {
        tensor_program = try query_contract.parseAlgebraicTensorProgramEnvelopeInputAlloc(alloc, program_value);
        try validateAlgebraicProgramPartialsProof(alloc, tensor_access_paths, &tensor_program.?);
    }
    return .{
        .index_name = if (parsed.value.index_name) |name| try alloc.dupe(u8, name) else null,
        .identity_read_generation = parsed.value._identity_read_generation,
        .tensor_access_paths = tensor_access_paths,
        .tensor_exprs = tensor_exprs,
        .tensor_program = tensor_program,
    };
}

pub fn parseAlgebraicTensorAccessPathAlloc(
    alloc: std.mem.Allocator,
    input: AlgebraicTensorAccessPathInput,
) !OwnedAlgebraicTensorAccessPath {
    return try query_contract.parseAlgebraicTensorAccessPathEnvelopeInputAlloc(alloc, input);
}

pub fn encodeTextStatsResponse(alloc: std.mem.Allocator, stats: []const distributed_stats_mod.TextFieldStats) ![]u8 {
    var out = std.ArrayListUnmanaged(u8).empty;
    defer out.deinit(alloc);
    try out.appendSlice(alloc, "{\"fields\":[");
    for (stats, 0..) |item, i| {
        if (i > 0) try out.append(alloc, ',');
        try out.append(alloc, '{');
        var first = true;
        try appendJsonFieldString(alloc, &out, &first, "field", item.field);
        try appendJsonFieldU32(alloc, &out, &first, "global_doc_count", item.global_doc_count);
        try appendJsonFieldU64(alloc, &out, &first, "global_total_field_len", item.global_total_field_len);
        try appendJsonFieldName(alloc, &out, &first, "term_doc_freqs");
        try out.append(alloc, '[');
        for (item.term_doc_freqs, 0..) |term, term_idx| {
            if (term_idx > 0) try out.append(alloc, ',');
            try out.append(alloc, '{');
            var term_first = true;
            try appendJsonFieldString(alloc, &out, &term_first, "term", term.term);
            try appendJsonFieldU32(alloc, &out, &term_first, "doc_freq", term.doc_freq);
            try out.append(alloc, '}');
        }
        try out.appendSlice(alloc, "]}");
    }
    try out.appendSlice(alloc, "]}");
    return try out.toOwnedSlice(alloc);
}

pub fn encodeBackgroundTextStatsResponse(
    alloc: std.mem.Allocator,
    stats: []const db_mod.aggregations.DistributedBackgroundTextStats,
) ![]u8 {
    var out = std.ArrayListUnmanaged(u8).empty;
    defer out.deinit(alloc);
    try out.appendSlice(alloc, "{\"background_fields\":[");
    for (stats, 0..) |item, i| {
        if (i > 0) try out.append(alloc, ',');
        try out.append(alloc, '{');
        var first = true;
        try appendJsonFieldString(alloc, &out, &first, "aggregation_name", item.aggregation_name);
        try appendJsonFieldString(alloc, &out, &first, "field", item.field);
        try appendJsonFieldU32(alloc, &out, &first, "background_doc_count", item.background_doc_count);
        try appendJsonFieldName(alloc, &out, &first, "term_doc_freqs");
        try out.append(alloc, '[');
        for (item.term_doc_freqs, 0..) |term, term_idx| {
            if (term_idx > 0) try out.append(alloc, ',');
            try out.append(alloc, '{');
            var term_first = true;
            try appendJsonFieldString(alloc, &out, &term_first, "term", term.term);
            try appendJsonFieldU32(alloc, &out, &term_first, "doc_freq", term.doc_freq);
            try out.append(alloc, '}');
        }
        try out.appendSlice(alloc, "]}");
    }
    try out.appendSlice(alloc, "]}");
    return try out.toOwnedSlice(alloc);
}

pub fn encodeAlgebraicPartialsResponse(
    alloc: std.mem.Allocator,
    partials: []const db_mod.algebraic.distributed.Partial,
) ![]u8 {
    var out = std.ArrayListUnmanaged(u8).empty;
    defer out.deinit(alloc);
    try out.appendSlice(alloc, "{\"partials\":[");
    for (partials, 0..) |partial, i| {
        if (i > 0) try out.append(alloc, ',');
        try out.append(alloc, '{');
        var first = true;
        try appendJsonFieldString(alloc, &out, &first, "canonical_axis", partial.canonical_axis);
        try appendJsonFieldString(alloc, &out, &first, "metric", partial.metric);
        try appendJsonFieldString(alloc, &out, &first, "law", @tagName(partial.law_id));
        const encoded_len = std.base64.standard.Encoder.calcSize(partial.value.len);
        const encoded = try alloc.alloc(u8, encoded_len);
        defer alloc.free(encoded);
        _ = std.base64.standard.Encoder.encode(encoded, partial.value);
        try appendJsonFieldString(alloc, &out, &first, "value_base64", encoded);
        try out.append(alloc, '}');
    }
    try out.appendSlice(alloc, "]}");
    return try out.toOwnedSlice(alloc);
}

pub fn parseBackgroundQueryRequestAlloc(
    alloc: std.mem.Allocator,
    value: std.json.Value,
) !db_mod.aggregations.BackgroundQuery {
    if (value == .object) {
        if (value.object.get("match_all") != null) return .{ .match_all = {} };
        if (value.object.get("match")) |match| {
            if (match == .object and match.object.count() == 1) {
                var it = match.object.iterator();
                const entry = it.next() orelse return error.InvalidQueryRequest;
                if (entry.value_ptr.* != .string) return error.InvalidQueryRequest;
                return .{ .match = .{
                    .field = try alloc.dupe(u8, entry.key_ptr.*),
                    .text = try alloc.dupe(u8, entry.value_ptr.string),
                } };
            }
        }
        if (value.object.get("term")) |term| {
            if (term == .object and term.object.count() == 1) {
                var it = term.object.iterator();
                const entry = it.next() orelse return error.InvalidQueryRequest;
                if (entry.value_ptr.* != .string) return error.InvalidQueryRequest;
                return .{ .term = .{
                    .field = try alloc.dupe(u8, entry.key_ptr.*),
                    .term = try alloc.dupe(u8, entry.value_ptr.string),
                } };
            }
        }
    }
    return error.InvalidQueryRequest;
}

pub fn parsedAlgebraicTensorExpressionsAlloc(
    alloc: std.mem.Allocator,
    items: []const OwnedAlgebraicTensorExpr,
) ![]algebraic_ir.TensorExpr {
    const exprs = try alloc.alloc(algebraic_ir.TensorExpr, items.len);
    errdefer if (exprs.len > 0) alloc.free(exprs);
    for (items, 0..) |*item, i| exprs[i] = item.asExpr();
    return exprs;
}

pub fn validateAlgebraicPartialsAccessPaths(
    alloc: std.mem.Allocator,
    access_paths: anytype,
    tensor_exprs: anytype,
) !void {
    if (access_paths.len == 0 or access_paths.len != tensor_exprs.len) return error.InvalidQueryRequest;
    for (access_paths, tensor_exprs) |access_path, tensor_expr| {
        const expr = algebraicTensorExprValue(tensor_expr);
        var plan = (try algebraic_ir.planMaterializedExpressionAlloc(alloc, expr)) orelse return error.InvalidQueryRequest;
        defer plan.deinit(alloc);
        if (!algebraicTensorAccessPathMatches(plan.access_path, access_path)) return error.InvalidQueryRequest;
    }
}

pub fn validateAlgebraicProgramPartialsProof(
    alloc: std.mem.Allocator,
    access_paths: []OwnedAlgebraicTensorAccessPath,
    program: *const OwnedAlgebraicTensorProgram,
) !void {
    const path_values = try algebraicTensorAccessPathValuesAlloc(alloc, access_paths);
    defer if (path_values.len > 0) alloc.free(path_values);
    var view = try program.asProgramAlloc(alloc);
    defer view.deinit(alloc);
    const proof = try algebraic_ir.tensorProgramProof(alloc, path_values, view.program);
    if (!proof.safe()) return error.InvalidQueryRequest;
}

pub fn algebraicTensorAccessPathListHas(paths: []const algebraic_ir.PhysicalAccessPath, expected: algebraic_ir.PhysicalAccessPath) bool {
    for (paths) |path| {
        if (algebraicTensorAccessPathMatches(expected, path)) return true;
    }
    return false;
}

pub fn algebraicTensorAccessPathValuesAlloc(
    alloc: std.mem.Allocator,
    access_paths: []OwnedAlgebraicTensorAccessPath,
) ![]algebraic_ir.PhysicalAccessPath {
    const out = try alloc.alloc(algebraic_ir.PhysicalAccessPath, access_paths.len);
    errdefer if (out.len > 0) alloc.free(out);
    for (access_paths, 0..) |path, i| out[i] = path.asAccessPath();
    return out;
}

pub fn algebraicTensorAccessPathMatches(
    expected: algebraic_ir.PhysicalAccessPath,
    actual: anytype,
) bool {
    const actual_path = algebraicTensorAccessPathValue(actual);
    return std.mem.eql(u8, expected.owner, actual_path.owner) and
        expected.layout == actual_path.layout and
        optionalDictionaryEqual(expected.dictionary, actual_path.dictionary) and
        tensorFragmentSlicesEqual(expected.fragments, actual_path.fragments) and
        tensorDimensionSlicesEqual(expected.output_dims, actual_path.output_dims) and
        lawIdSlicesEqual(expected.law_ids, actual_path.law_ids);
}

pub fn algebraicTensorAccessPathValue(actual: anytype) algebraic_ir.PhysicalAccessPath {
    if (@TypeOf(actual) == algebraic_ir.PhysicalAccessPath) return actual;
    return actual.asAccessPath();
}

pub fn optionalDictionaryEqual(
    left: ?db_mod.algebraic.lexical.DictionaryIdentity,
    right: ?db_mod.algebraic.lexical.DictionaryIdentity,
) bool {
    if (left == null and right == null) return true;
    if (left == null or right == null) return false;
    return left.?.eql(right.?);
}

pub fn algebraicTensorExprValue(actual: anytype) algebraic_ir.TensorExpr {
    if (@TypeOf(actual) == algebraic_ir.TensorExpr) return actual;
    return actual.asExpr();
}

pub fn tensorFragmentSlicesEqual(left: []const algebraic_ir.TensorFragment, right: []const algebraic_ir.TensorFragment) bool {
    if (left.len != right.len) return false;
    for (left, right) |l, r| {
        if (l != r) return false;
    }
    return true;
}

pub fn tensorDimensionSlicesEqual(left: []const algebraic_ir.Dimension, right: []const algebraic_ir.Dimension) bool {
    if (left.len != right.len) return false;
    for (left, right) |l, r| {
        if (l != r) return false;
    }
    return true;
}

pub fn lawIdSlicesEqual(left: []const algebraic_law.Id, right: []const algebraic_law.Id) bool {
    if (left.len != right.len) return false;
    for (left, right) |l, r| {
        if (l != r) return false;
    }
    return true;
}

pub const StorageKernelPreflightWireRequest = struct {
    query_json: []const u8,
    max_work: u32 = 0,
};

pub fn appendJsonFieldU64(
    alloc: std.mem.Allocator,
    out: *std.ArrayListUnmanaged(u8),
    first: *bool,
    name: []const u8,
    value: u64,
) !void {
    try appendJsonFieldName(alloc, out, first, name);
    var buf: [32]u8 = undefined;
    const rendered = try std.fmt.bufPrint(&buf, "{d}", .{value});
    try out.appendSlice(alloc, rendered);
}

pub fn appendJsonFieldName(
    alloc: std.mem.Allocator,
    out: *std.ArrayListUnmanaged(u8),
    first: *bool,
    name: []const u8,
) !void {
    if (!first.*) try out.append(alloc, ',');
    first.* = false;
    try appendJsonString(alloc, out, name);
    try out.append(alloc, ':');
}

fn binaryFilterForWire(json: []const u8, cached: ?*const filter_predicate.Parsed, has_bindings: bool) ?*const filter_predicate.Parsed {
    // Shards expand doc-filter bindings over JSON filters only.
    if (has_bindings or json.len == 0) return null;
    const parsed = cached orelse return null;
    return if (parsed.matches(json)) parsed else null;
}

fn appendFilterWireField(
    alloc: std.mem.Allocator,
    out: *std.ArrayListUnmanaged(u8),
    first: *bool,
    binary_name: []const u8,
    json_name: []const u8,
    json: []const u8,
    cached: ?*const filter_predicate.Parsed,
    has_bindings: bool,
) !void {
    if (json.len == 0) return;
    const parsed = binaryFilterForWire(json, cached, has_bindings) orelse return appendJsonFieldString(alloc, out, first, json_name, json);
    const bytes = try filter_predicate.encodeTreeAlloc(alloc, parsed.exact);
    defer alloc.free(bytes);
    const encoder = std.base64.url_safe_no_pad.Encoder;
    const text = try alloc.alloc(u8, encoder.calcSize(bytes.len));
    defer alloc.free(text);
    _ = encoder.encode(text, bytes);
    try appendJsonFieldString(alloc, out, first, binary_name, text);
}

pub fn appendJsonFieldString(
    alloc: std.mem.Allocator,
    out: *std.ArrayListUnmanaged(u8),
    first: *bool,
    name: []const u8,
    value: []const u8,
) !void {
    try appendJsonFieldName(alloc, out, first, name);
    try appendJsonString(alloc, out, value);
}

pub fn appendJsonFieldU32(
    alloc: std.mem.Allocator,
    out: *std.ArrayListUnmanaged(u8),
    first: *bool,
    name: []const u8,
    value: u32,
) !void {
    try appendJsonFieldName(alloc, out, first, name);
    try out.print(alloc, "{d}", .{value});
}

pub fn appendJsonString(alloc: std.mem.Allocator, out: *std.ArrayListUnmanaged(u8), value: []const u8) !void {
    // Large legal scan boundaries must not require a second full-size escaped
    // allocation before copying into the request body. Preserve the caller's
    // prefix on failure, while retaining ownership of any grown buffer.
    const aliases_output = value.len != 0 and out.capacity != 0 and
        @intFromPtr(value.ptr) < @intFromPtr(out.items.ptr) + out.capacity and
        @intFromPtr(out.items.ptr) < @intFromPtr(value.ptr) + value.len;
    const retained = if (aliases_output) try alloc.dupe(u8, value) else null;
    defer if (retained) |copy| alloc.free(copy);
    const prefix_len = out.items.len;
    var writer = std.Io.Writer.Allocating.fromArrayList(alloc, out);
    defer out.* = writer.toArrayList();
    errdefer writer.writer.end = prefix_len;
    writer.writer.print("{f}", .{std.json.fmt(retained orelse value, .{})}) catch return error.OutOfMemory;
}

test "local query contract JSON string append reuses wire capacity and preserves failed prefixes" {
    var bytes: [32 * 1024 + 2]u8 = undefined;
    var bounded = std.heap.FixedBufferAllocator.init(&bytes);
    var output: std.ArrayListUnmanaged(u8) = .empty;
    defer output.deinit(bounded.allocator());
    try output.ensureTotalCapacityPrecise(bounded.allocator(), bytes.len);
    const input: [32 * 1024]u8 = @splat('x');
    try appendJsonString(bounded.allocator(), &output, &input);
    try std.testing.expectEqual(bytes.len, output.items.len);
    try std.testing.expectEqualStrings(&input, output.items[1 .. output.items.len - 1]);
    try std.testing.expectEqual(@as(u8, '"'), output.items[0]);
    try std.testing.expectEqual(@as(u8, '"'), output.items[output.items.len - 1]);
    const original = output.items;
    // The final quote fits, but no additional string can fit. Failed appends
    // must restore the original logical bytes without discarding their owner.
    try std.testing.expectError(error.OutOfMemory, appendJsonString(bounded.allocator(), &output, "more"));
    try std.testing.expectEqual(original.ptr, output.items.ptr);
    try std.testing.expectEqualStrings(original, output.items);
    const a = std.testing.allocator;
    var aliased: std.ArrayListUnmanaged(u8) = .empty;
    defer aliased.deinit(a);
    try aliased.ensureTotalCapacityPrecise(a, 4);
    try aliased.appendSlice(a, "seed");
    try appendJsonString(a, &aliased, aliased.items);
    try std.testing.expectEqualStrings("seed\"seed\"", aliased.items);
    var escaped: std.ArrayListUnmanaged(u8) = .empty;
    defer escaped.deinit(a);
    for ([_][]const u8{ "", "a\"b\\c\n\r\t\x00\x1f", "β🙂" }) |text| {
        escaped.clearRetainingCapacity();
        try escaped.appendSlice(a, "[1,");
        try appendJsonString(a, &escaped, text);
        try escaped.append(a, ']');
        const parsed = try std.json.parseFromSlice(std.json.Value, a, escaped.items, .{});
        defer parsed.deinit();
        try std.testing.expectEqual(@as(i64, 1), parsed.value.array.items[0].integer);
        try std.testing.expectEqualStrings(text, parsed.value.array.items[1].string);
    }
}

pub const indexes_openapi = @import("antfly_indexes_openapi");

pub const metadata_openapi = @import("antfly_metadata_openapi");

pub const storage_schema = @import("../storage/schema.zig");

pub const dynamic_field_capability = @import("../storage/db/dynamic_field_capability.zig");

pub const graph_edge_type = @import("../graph/edge_type.zig");

pub const graph_edge_weight = @import("../graph/edge_weight.zig");

pub const graph_node_identity = @import("../graph/node_identity.zig");

pub const graph_pattern_mod = @import("../graph/pattern.zig");

pub const graph_paths = @import("../graph/paths.zig");

pub const graph_query_mod = @import("../graph/query.zig");

pub const public_limits = @import("antfly_public_limits");

pub const table_read_source = @import("../storage/db/dynamic_field_capability.zig");

pub const fusion_mod = @import("../search/fusion.zig");

pub const regex_mod = @import("../search/regex.zig");

pub const ObservedDynamicFieldCapabilitySet = table_read_source.ObservedDynamicFieldCapabilitySet;

pub const DynamicFieldObservationQuery = table_read_source.ObservationQuery;

pub const backend_current_root_generation: u64 = 0;

pub const GroupVisibleRootGenerationSource = struct {
    ptr: *anyopaque,
    visible_root_generation_for_group: *const fn (ptr: *anyopaque, group_id: u64) u64,
    reserve_root_generation_for_group: ?*const fn (ptr: *anyopaque, group_id: u64) anyerror!void = null,
    finish_root_generation_reservation: ?*const fn (ptr: *anyopaque, group_id: u64, advance: bool) void = null,

    pub const Reservation = struct {
        source: GroupVisibleRootGenerationSource,
        group_id: u64,
        active: bool = true,

        pub fn advance(self: *Reservation) void {
            if (!self.active) return;
            self.source.finish_root_generation_reservation.?(self.source.ptr, self.group_id, true);
            self.active = false;
        }

        pub fn deinit(self: *Reservation) void {
            if (!self.active) return;
            self.source.finish_root_generation_reservation.?(self.source.ptr, self.group_id, false);
            self.active = false;
        }
    };

    /// Shared LSM/HBC cache namespace for the currently visible replica root.
    /// This is advanced when local root/catalog visibility is reconciled; it is
    /// not the storage engine's physical per-write generation.
    pub fn visibleRootGenerationForGroup(self: GroupVisibleRootGenerationSource, group_id: u64) u64 {
        return self.visible_root_generation_for_group(self.ptr, group_id);
    }

    /// Reserves generation bookkeeping before a fallible publication starts.
    pub fn reserveRootGenerationForGroup(self: GroupVisibleRootGenerationSource, group_id: u64) !?Reservation {
        const reserve = self.reserve_root_generation_for_group orelse {
            if (self.finish_root_generation_reservation != null) return error.InvalidRootGenerationSource;
            return null;
        };
        if (self.finish_root_generation_reservation == null) return error.InvalidRootGenerationSource;
        try reserve(self.ptr, group_id);
        return .{ .source = self, .group_id = group_id };
    }
};

pub const AlgebraicVectorWorkerCandidate = struct {
    index_name: []const u8,
    layout: algebraic_ir.PhysicalLayout,
    query: query_contract.AlgebraicVectorWorkerQuery,
    k: u32,
};

pub fn algebraicVectorWorkerCandidateForSearchRequest(alloc: std.mem.Allocator, req: db_mod.types.SearchRequest) ?AlgebraicVectorWorkerCandidate {
    // Use the full query protocol when the compact vector envelope cannot
    // carry the caller's read view, index incarnation or scoring stage.
    // Preflight and dispatch must make the same choice.
    if (req.native_query_cut != null or req.remote_snapshot != null or
        req.index_alias_fences.len != 0 or req.graph_metric_rerank != null) return null;
    if (req.recorded_context_audience != null) return null;
    if (req.privacy_policy_version) |version| if (!std.mem.allEqual(u8, &version, 0)) return null;
    if (req.aggregations_json.len != 0 or
        req.full_text != null or
        req.filter_text != null or
        req.exclusion_text != null or
        req.full_text_queries.len != 0 or
        req.dense_queries.len != 0 or
        req.sparse_queries.len != 0 or
        req.graph_queries.len != 0 or
        req.merge_config != null or
        req.reranker != null or
        req.pruner != null or
        req.distributed_text_stats.len != 0 or
        searchRequestHasUnserializableResolvedDocFilter(req))
    {
        return null;
    }
    if (req.filter_query_json.len != 0 and !algebraicVectorWorkerFilterJsonSupported(alloc, req.filter_query_json)) return null;
    if (req.exclusion_query_json.len != 0 and !algebraicVectorWorkerFilterJsonSupported(alloc, req.exclusion_query_json)) return null;

    if (req.dense) |dense| {
        if (req.sparse != null) return null;
        if (req.query != .match_all) return null;
        const index_name = req.index_name orelse return null;
        return .{ .index_name = index_name, .layout = .dense_vector, .query = .{ .dense = dense }, .k = dense.k };
    }
    if (req.sparse) |sparse| {
        if (req.query != .match_all) return null;
        const index_name = req.index_name orelse return null;
        return .{ .index_name = index_name, .layout = .sparse_vector, .query = .{ .sparse = sparse }, .k = sparse.k };
    }

    switch (req.query) {
        .dense_knn => |dense| {
            const index_name = req.index_name orelse return null;
            return .{ .index_name = index_name, .layout = .dense_vector, .query = .{ .dense = dense }, .k = dense.k };
        },
        .sparse_knn => |sparse| {
            const index_name = req.index_name orelse return null;
            return .{ .index_name = index_name, .layout = .sparse_vector, .query = .{ .sparse = sparse }, .k = sparse.k };
        },
        else => return null,
    }
}

pub fn algebraicVectorWorkerFilterJsonSupported(alloc: std.mem.Allocator, filter_query_json: []const u8) bool {
    if (filter_query_json.len == 0) return true;
    const constraints = algebraicConstraintsForRequestAlloc(alloc, .{
        .query = .{ .match_all = {} },
        .filter_query_json = filter_query_json,
    }) catch return false;
    const owned = constraints orelse return false;
    defer freeAlgebraicConstraints(alloc, owned);
    return true;
}

pub fn annotateVectorWorkerPreflight(
    alloc: std.mem.Allocator,
    summary: *db_mod.RuntimePreflightSummary,
    req: db_mod.types.SearchRequest,
) void {
    if (!searchRequestHasSingleVectorWorkerKnn(req)) return;
    summary.vector_worker_filter_constraint_count +|= vectorWorkerFilterConstraintCount(req);
    if (req.filter_text != null or
        req.exclusion_text != null or
        req.filter_query_json.len > 0 or
        req.exclusion_query_json.len > 0)
    {
        summary.vector_worker_requires_algebraic_filter_resolution = true;
    }
    if (algebraicVectorWorkerCandidateForSearchRequest(alloc, req) != null) {
        summary.vector_worker_candidate_count +|= 1;
    } else {
        summary.vector_worker_fallback_count +|= 1;
    }
}

pub fn searchRequestHasSingleVectorWorkerKnn(req: db_mod.types.SearchRequest) bool {
    var count: u32 = 0;
    if (req.dense != null) count += 1;
    if (req.sparse != null) count += 1;
    switch (req.query) {
        .dense_knn, .sparse_knn => count += 1,
        else => {},
    }
    return count == 1;
}

pub fn vectorWorkerFilterConstraintCount(req: db_mod.types.SearchRequest) u32 {
    var count: u32 = 0;
    if (req.filter_text != null) count += 1;
    if (req.exclusion_text != null) count += 1;
    if (req.filter_query_json.len > 0) count += 1;
    if (req.exclusion_query_json.len > 0) count += 1;
    if (req.filter_ids.len > 0) count += 1;
    if (req.exclude_ids.len > 0) count += 1;
    if (req.filter_doc_ids_positive or req.filter_doc_ids.len > 0) count += 1;
    if (req.exclude_doc_ids.len > 0) count += 1;
    if (searchRequestHasResolvedDocFilter(req)) count += 1;
    return count;
}

pub fn freeObservedDynamicFieldCapabilitySets(
    alloc: std.mem.Allocator,
    sets: []ObservedDynamicFieldCapabilitySet,
) void {
    for (sets) |*set| set.deinit(alloc);
    if (sets.len > 0) alloc.free(sets);
}

pub fn mergeObservedDynamicFieldCapabilitySet(
    alloc: std.mem.Allocator,
    merged: *std.ArrayListUnmanaged(ObservedDynamicFieldCapabilitySet),
    incoming: ObservedDynamicFieldCapabilitySet,
) !void {
    for (merged.items) |*existing| {
        if (!std.mem.eql(u8, existing.index_name, incoming.index_name)) continue;
        for (incoming.field_capabilities) |capability| {
            if (try mergeObservedFieldCapabilityIntoSet(alloc, existing.field_capabilities, capability)) continue;
            const cloned = try storage_schema.cloneFieldCapabilityAlloc(alloc, capability);
            const old_len = existing.field_capabilities.len;
            const expanded = alloc.realloc(existing.field_capabilities, old_len + 1) catch |err| {
                storage_schema.freeOwnedFieldCapability(alloc, cloned);
                return err;
            };
            existing.field_capabilities = expanded;
            existing.field_capabilities[old_len] = cloned;
        }
        return;
    }

    {
        var new_set = ObservedDynamicFieldCapabilitySet{
            .index_name = try alloc.dupe(u8, incoming.index_name),
            .field_capabilities = &.{},
        };
        errdefer new_set.deinit(alloc);
        new_set.field_capabilities = try storage_schema.cloneFieldCapabilitiesAlloc(alloc, incoming.field_capabilities);
        try merged.append(alloc, new_set);
    }
}

pub fn mergeObservedFieldCapabilityIntoSet(
    alloc: std.mem.Allocator,
    capabilities: []storage_schema.FieldCapability,
    needle: storage_schema.FieldCapability,
) !bool {
    for (capabilities) |*capability| {
        if (!fieldCapabilityAggregationKeyEqual(capability.*, needle)) continue;
        try mergeObservedFieldCapability(alloc, capability, needle);
        return true;
    }
    return false;
}

pub fn fieldCapabilityAggregationKeyEqual(left: storage_schema.FieldCapability, right: storage_schema.FieldCapability) bool {
    return optionalStringsEqual(left.name, right.name) and
        optionalStringsEqual(left.field, right.field) and
        optionalStringsEqual(left.path_pattern, right.path_pattern) and
        optionalStringsEqual(left.field_pattern, right.field_pattern) and
        optionalStringsEqual(left.match_mapping_type, right.match_mapping_type) and
        optionalStringsEqual(left.emitted_name, right.emitted_name) and
        optionalStringsEqual(left.document_schema, right.document_schema) and
        left.field_type == right.field_type and
        std.mem.eql(u8, left.provenance, right.provenance) and
        optionalStringsEqual(left.analyzer, right.analyzer);
}

pub fn mergeObservedFieldCapability(
    alloc: std.mem.Allocator,
    existing: *storage_schema.FieldCapability,
    incoming: storage_schema.FieldCapability,
) !void {
    existing.searchable = existing.searchable and incoming.searchable;
    existing.filterable = existing.filterable and incoming.filterable;
    existing.aggregatable = existing.aggregatable and incoming.aggregatable;
    existing.doc_values = existing.doc_values and incoming.doc_values;
    existing.sortable = existing.sortable and incoming.sortable;
    try replaceOwnedCapabilityState(alloc, &existing.doc_value_coverage, storage_schema.conservativeDocValueCoverage(existing.doc_value_coverage, incoming.doc_value_coverage));
    try replaceOwnedCapabilityState(alloc, &existing.queryability_state, storage_schema.conservativeQueryabilityState(existing.queryability_state, incoming.queryability_state));
    try replaceOwnedCapabilityState(alloc, &existing.sort_lifecycle_state, storage_schema.conservativeSortLifecycleState(existing.sort_lifecycle_state, incoming.sort_lifecycle_state));
    if (!std.mem.eql(u8, existing.missing_null_policy, incoming.missing_null_policy)) {
        try replaceOwnedCapabilityState(alloc, &existing.missing_null_policy, "mixed");
    }
    if (!indexSortMembershipEqual(existing.index_sort, incoming.index_sort)) {
        existing.index_sort = null;
    }
}

pub fn optionalStringsEqual(left: ?[]const u8, right: ?[]const u8) bool {
    if (left == null or right == null) return left == null and right == null;
    return std.mem.eql(u8, left.?, right.?);
}

pub fn indexSortMembershipEqual(left: ?storage_schema.IndexSortMembership, right: ?storage_schema.IndexSortMembership) bool {
    if (left == null or right == null) return left == null and right == null;
    return left.?.position == right.?.position and left.?.desc == right.?.desc;
}

pub fn cloneRuntimePreflightSummary(
    alloc: std.mem.Allocator,
    summary: db_mod.RuntimePreflightSummary,
) !db_mod.RuntimePreflightSummary {
    var cloned: db_mod.RuntimePreflightSummary = .{};
    errdefer cloned.deinit(alloc);
    try mergeRuntimePreflightSummaryNoFree(alloc, &cloned, summary);
    return cloned;
}

pub fn searchRequestHasResolvedDocFilter(req: db_mod.types.SearchRequest) bool {
    if (comptime @hasField(db_mod.types.SearchRequest, "resolved_doc_filter")) {
        return req.resolved_doc_filter != null;
    }
    return false;
}

pub fn searchRequestHasUnserializableResolvedDocFilter(req: db_mod.types.SearchRequest) bool {
    return searchRequestHasResolvedDocFilter(req) and req.resolved_doc_filter_wire_context == null;
}

pub fn mergeRuntimePreflightSummaryNoFree(
    alloc: std.mem.Allocator,
    target: *db_mod.RuntimePreflightSummary,
    extra: db_mod.RuntimePreflightSummary,
) !void {
    try mergeRuntimePreflightStrings(alloc, &target.result_refs, extra.result_refs);
    try mergeRuntimePreflightStrings(alloc, &target.graph_query_order, extra.graph_query_order);
    try mergeRuntimePreflightTextEstimates(alloc, &target.text_indexes, extra.text_indexes);
    try mergeRuntimePreflightEmbeddingEstimates(alloc, &target.embedding_indexes, extra.embedding_indexes);
    try mergeRuntimePreflightGraphEstimates(alloc, &target.graph_indexes, extra.graph_indexes);
    try mergeRuntimePreflightTextQueryStats(alloc, &target.text_query_stats, extra.text_query_stats);
    target.doc_id_value_count = @max(target.doc_id_value_count, extra.doc_id_value_count);
    target.filter_id_count = @max(target.filter_id_count, extra.filter_id_count);
    target.exclude_id_count = @max(target.exclude_id_count, extra.exclude_id_count);
    target.numeric_range_clause_count = @max(target.numeric_range_clause_count, extra.numeric_range_clause_count);
    target.term_range_clause_count = @max(target.term_range_clause_count, extra.term_range_clause_count);
    target.ip_range_clause_count = @max(target.ip_range_clause_count, extra.ip_range_clause_count);
    target.bool_field_clause_count = @max(target.bool_field_clause_count, extra.bool_field_clause_count);
    target.geo_filter_clause_count = @max(target.geo_filter_clause_count, extra.geo_filter_clause_count);
    target.positive_id_result_upper_bound = if (target.positive_id_result_upper_bound) |existing|
        if (extra.positive_id_result_upper_bound) |incoming|
            @min(existing, incoming)
        else
            existing
    else
        extra.positive_id_result_upper_bound;
    const target_pre_merge_lower_bound = if (target.structured_filter_doc_count_lower_bound) |value|
        value
    else if (target.structured_filter_count_exact)
        target.structured_filter_doc_count_estimate
    else
        target.structured_filter_doc_count_estimate;
    const extra_pre_merge_lower_bound = if (extra.structured_filter_doc_count_lower_bound) |value|
        value
    else if (extra.structured_filter_count_exact)
        extra.structured_filter_doc_count_estimate
    else
        extra.structured_filter_doc_count_estimate;
    if (target.structured_filter_count_exact and extra.structured_filter_count_exact) {
        if (target.structured_filter_doc_count_estimate) |existing| {
            if (extra.structured_filter_doc_count_estimate) |incoming| {
                target.structured_filter_doc_count_estimate = existing + incoming;
                target.structured_filter_count_exact = true;
            } else {
                target.structured_filter_doc_count_estimate = null;
                target.structured_filter_count_exact = false;
            }
        } else if (extra.structured_filter_doc_count_estimate) |incoming| {
            target.structured_filter_doc_count_estimate = incoming;
            target.structured_filter_count_exact = true;
        } else {
            target.structured_filter_doc_count_estimate = null;
            target.structured_filter_count_exact = false;
        }
    } else {
        target.structured_filter_doc_count_estimate = null;
        target.structured_filter_count_exact = false;
    }
    target.structured_filter_doc_count_sample_estimate = if (target.structured_filter_doc_count_sample_estimate) |existing|
        if (extra.structured_filter_doc_count_sample_estimate) |incoming|
            existing + incoming
        else
            existing
    else
        extra.structured_filter_doc_count_sample_estimate;
    target.structured_filter_count_sample_size += extra.structured_filter_count_sample_size;
    if (target.structured_filter_count_exact) {
        target.structured_filter_doc_count_sample_estimate = null;
        target.structured_filter_count_sample_size = 0;
    }
    if (target.structured_filter_count_exact) {
        target.structured_filter_doc_count_lower_bound = null;
    } else {
        target.structured_filter_doc_count_lower_bound = if (target_pre_merge_lower_bound != null or extra_pre_merge_lower_bound != null)
            (target_pre_merge_lower_bound orelse 0) + (extra_pre_merge_lower_bound orelse 0)
        else
            null;
    }
    target.structured_filter_count_budget_limit = if (target.structured_filter_count_budget_limit) |existing|
        if (extra.structured_filter_count_budget_limit) |incoming|
            @max(existing, incoming)
        else
            existing
    else
        extra.structured_filter_count_budget_limit;
    target.shard_result_window = @max(target.shard_result_window, extra.shard_result_window);
    target.shard_result_window_total += extra.shard_result_window_total;
    target.stored_projection_doc_upper_bound_total += extra.stored_projection_doc_upper_bound_total;
    target.rerank_doc_upper_bound = @max(target.rerank_doc_upper_bound, extra.rerank_doc_upper_bound);
    target.aggregation_may_scan_full_results = target.aggregation_may_scan_full_results or extra.aggregation_may_scan_full_results;
    target.shard_count += extra.shard_count;
    target.remote_shard_count += extra.remote_shard_count;
    target.dense_query_count += extra.dense_query_count;
    target.vector_worker_candidate_count += extra.vector_worker_candidate_count;
    target.vector_worker_fallback_count += extra.vector_worker_fallback_count;
    target.vector_worker_filter_constraint_count += extra.vector_worker_filter_constraint_count;
    target.vector_worker_requires_algebraic_filter_resolution = target.vector_worker_requires_algebraic_filter_resolution or
        extra.vector_worker_requires_algebraic_filter_resolution;
    target.dense_effective_k_total += extra.dense_effective_k_total;
    target.dense_search_width_total += extra.dense_search_width_total;
    target.dense_search_width_max = @max(target.dense_search_width_max, extra.dense_search_width_max);
    target.dense_epsilon_max = @max(target.dense_epsilon_max, extra.dense_epsilon_max);
    db_mod.deriveRuntimePreflightEstimates(target);
}

pub fn mergeRuntimePreflightTextQueryStats(
    alloc: std.mem.Allocator,
    target: *[]const distributed_stats_mod.TextFieldStats,
    extra: []const distributed_stats_mod.TextFieldStats,
) !void {
    const merged = try mergeDistributedTextStats(alloc, &[_][]const distributed_stats_mod.TextFieldStats{
        target.*,
        extra,
    });
    distributed_stats_mod.deinitTextFieldStats(alloc, target.*);
    target.* = merged;
}

pub fn mergeRuntimePreflightStrings(
    alloc: std.mem.Allocator,
    target: *[]const []const u8,
    extra: []const []const u8,
) !void {
    var items = std.ArrayListUnmanaged([]const u8).empty;
    errdefer {
        for (items.items) |item| alloc.free(item);
        items.deinit(alloc);
    }
    for (target.*) |item| try appendUniqueRuntimePreflightString(alloc, &items, item);
    for (extra) |item| try appendUniqueRuntimePreflightString(alloc, &items, item);
    freeRuntimePreflightStringSlice(alloc, target.*);
    target.* = if (items.items.len == 0) &.{} else try items.toOwnedSlice(alloc);
}

pub fn appendUniqueRuntimePreflightString(
    alloc: std.mem.Allocator,
    items: *std.ArrayListUnmanaged([]const u8),
    value: []const u8,
) !void {
    for (items.items) |existing| {
        if (std.mem.eql(u8, existing, value)) return;
    }
    try items.append(alloc, try alloc.dupe(u8, value));
}

pub fn freeRuntimePreflightStringSlice(alloc: std.mem.Allocator, items: []const []const u8) void {
    for (items) |item| alloc.free(@constCast(item));
    if (items.len > 0) alloc.free(@constCast(items));
}

pub fn mergeRuntimePreflightTextEstimates(
    alloc: std.mem.Allocator,
    target: *[]const db_mod.TextIndexEstimate,
    extra: []const db_mod.TextIndexEstimate,
) !void {
    var items = std.ArrayListUnmanaged(db_mod.TextIndexEstimate).empty;
    errdefer {
        for (items.items) |*item| item.deinit(alloc);
        items.deinit(alloc);
    }

    for (target.*) |item| try items.append(alloc, .{
        .name = try alloc.dupe(u8, item.name),
        .doc_count = item.doc_count,
        .chunk_backed = item.chunk_backed,
        .group_chunk_parents = item.group_chunk_parents,
    });
    for (extra) |item| {
        for (items.items) |*existing| {
            if (!std.mem.eql(u8, existing.name, item.name)) continue;
            existing.doc_count += item.doc_count;
            existing.chunk_backed = existing.chunk_backed or item.chunk_backed;
            existing.group_chunk_parents = existing.group_chunk_parents or item.group_chunk_parents;
            break;
        } else {
            try items.append(alloc, .{
                .name = try alloc.dupe(u8, item.name),
                .doc_count = item.doc_count,
                .chunk_backed = item.chunk_backed,
                .group_chunk_parents = item.group_chunk_parents,
            });
        }
    }

    for (target.*) |*item| item.deinit(alloc);
    if (target.*.len > 0) alloc.free(@constCast(target.*));
    target.* = if (items.items.len == 0) &.{} else try items.toOwnedSlice(alloc);
}

pub fn mergeRuntimePreflightEmbeddingEstimates(
    alloc: std.mem.Allocator,
    target: *[]const db_mod.EmbeddingIndexEstimate,
    extra: []const db_mod.EmbeddingIndexEstimate,
) !void {
    var items = std.ArrayListUnmanaged(db_mod.EmbeddingIndexEstimate).empty;
    errdefer {
        for (items.items) |*item| item.deinit(alloc);
        items.deinit(alloc);
    }

    for (target.*) |item| try items.append(alloc, .{
        .name = try alloc.dupe(u8, item.name),
        .sparse = item.sparse,
        .doc_count = item.doc_count,
        .dims = item.dims,
        .chunk_backed = item.chunk_backed,
    });
    for (extra) |item| {
        for (items.items) |*existing| {
            if (!std.mem.eql(u8, existing.name, item.name) or existing.sparse != item.sparse) continue;
            existing.doc_count += item.doc_count;
            existing.chunk_backed = existing.chunk_backed or item.chunk_backed;
            if (existing.dims == 0) existing.dims = item.dims;
            break;
        } else {
            try items.append(alloc, .{
                .name = try alloc.dupe(u8, item.name),
                .sparse = item.sparse,
                .doc_count = item.doc_count,
                .dims = item.dims,
                .chunk_backed = item.chunk_backed,
            });
        }
    }

    for (target.*) |*item| item.deinit(alloc);
    if (target.*.len > 0) alloc.free(@constCast(target.*));
    target.* = if (items.items.len == 0) &.{} else try items.toOwnedSlice(alloc);
}

pub fn mergeRuntimePreflightGraphEstimates(
    alloc: std.mem.Allocator,
    target: *[]const db_mod.GraphIndexEstimate,
    extra: []const db_mod.GraphIndexEstimate,
) !void {
    var items = std.ArrayListUnmanaged(db_mod.GraphIndexEstimate).empty;
    errdefer {
        for (items.items) |*item| item.deinit(alloc);
        items.deinit(alloc);
    }

    for (target.*) |item| try items.append(alloc, .{
        .name = try alloc.dupe(u8, item.name),
        .edge_count = item.edge_count,
        .node_count = item.node_count,
    });
    for (extra) |item| {
        for (items.items) |*existing| {
            if (!std.mem.eql(u8, existing.name, item.name)) continue;
            existing.edge_count += item.edge_count;
            existing.node_count += item.node_count;
            break;
        } else {
            try items.append(alloc, .{
                .name = try alloc.dupe(u8, item.name),
                .edge_count = item.edge_count,
                .node_count = item.node_count,
            });
        }
    }

    for (target.*) |*item| item.deinit(alloc);
    if (target.*.len > 0) alloc.free(@constCast(target.*));
    target.* = if (items.items.len == 0) &.{} else try items.toOwnedSlice(alloc);
}

pub fn algebraicConstraintsForRequestAlloc(
    alloc: std.mem.Allocator,
    req: db_mod.types.SearchRequest,
) !?[]db_mod.aggregations.FixedConstraint {
    if (try temporalMaterializedConstraintsAlloc(alloc, req, null)) |constraints| return constraints;
    if (req.filter_text != null) return null;
    var out = std.ArrayListUnmanaged(db_mod.aggregations.FixedConstraint).empty;
    errdefer freeAlgebraicConstraints(alloc, out.items);

    switch (req.query) {
        .match_all => {},
        .term => |term| {
            if (!std.mem.startsWith(u8, term.field, "/")) return null;
            const value_text = db_mod.algebraic.token.canonicalTupleAlloc(alloc, &.{ "string", term.term }) catch return null;
            defer alloc.free(value_text);
            appendAlgebraicConstraint(&out, alloc, term.field, value_text) catch return null;
        },
        .match => |match| {
            if (!std.mem.startsWith(u8, match.field, "/") or match.analyzer != null or match.text.len == 0) return null;
            const value_text = db_mod.algebraic.index.pathFactStringMatchConstraintValueAlloc(alloc, match.text) catch return null;
            defer alloc.free(value_text);
            appendAlgebraicConstraint(&out, alloc, match.field, value_text) catch return null;
        },
        .fuzzy => |fuzzy| {
            if (!std.mem.startsWith(u8, fuzzy.field, "/") or fuzzy.auto_fuzzy or fuzzy.prefix_len == 0) return null;
            const prefix_len: usize = @intCast(fuzzy.prefix_len);
            if (fuzzy.term.len < prefix_len) return null;
            const value_text = db_mod.algebraic.index.pathFactStringFuzzyConstraintValueAlloc(
                alloc,
                fuzzy.term,
                fuzzy.max_edits,
                fuzzy.prefix_len,
            ) catch return null;
            defer alloc.free(value_text);
            appendAlgebraicConstraint(&out, alloc, fuzzy.field, value_text) catch return null;
        },
        .prefix => |prefix| {
            if (!std.mem.startsWith(u8, prefix.field, "/")) return null;
            const value_text = db_mod.algebraic.index.pathFactStringPrefixConstraintValueAlloc(alloc, prefix.prefix) catch return null;
            defer alloc.free(value_text);
            appendAlgebraicConstraint(&out, alloc, prefix.field, value_text) catch return null;
        },
        .wildcard => |wildcard| {
            if (!std.mem.startsWith(u8, wildcard.field, "/")) return null;
            const literal_prefix = algebraicWildcardLiteralPrefix(wildcard.pattern);
            if (literal_prefix.len == 0 and algebraicWildcardPatternHasMeta(wildcard.pattern)) return null;
            const value_text = db_mod.algebraic.index.pathFactStringWildcardConstraintValueAlloc(alloc, wildcard.pattern) catch return null;
            defer alloc.free(value_text);
            appendAlgebraicConstraint(&out, alloc, wildcard.field, value_text) catch return null;
        },
        .regexp => |regexp| {
            if (!std.mem.startsWith(u8, regexp.field, "/")) return null;
            if (algebraicRegexpLiteralPrefix(regexp.pattern).len == 0) return null;
            var compiled = regex_mod.compile(alloc, regexp.pattern) catch return null;
            defer compiled.deinit();
            const value_text = db_mod.algebraic.index.pathFactStringRegexpConstraintValueAlloc(alloc, regexp.pattern) catch return null;
            defer alloc.free(value_text);
            appendAlgebraicConstraint(&out, alloc, regexp.field, value_text) catch return null;
        },
        .bool_field => |field| {
            const value_text = algebraicConstraintBoolValueAlloc(alloc, field.field, field.value) catch return null;
            defer alloc.free(value_text);
            appendAlgebraicConstraint(&out, alloc, field.field, value_text) catch return null;
        },
        .numeric_range => |range| {
            if (!std.mem.startsWith(u8, range.field, "/")) return null;
            const value_text = db_mod.algebraic.index.pathFactNumericRangeConstraintValueAlloc(
                alloc,
                range.min,
                range.max,
                range.inclusive_min,
                range.inclusive_max,
            ) catch return null;
            defer alloc.free(value_text);
            appendAlgebraicConstraint(&out, alloc, range.field, value_text) catch return null;
        },
        .term_range => |range| {
            if (!std.mem.startsWith(u8, range.field, "/") or (range.min == null and range.max == null)) return null;
            const value_text = db_mod.algebraic.index.pathFactTermRangeConstraintValueAlloc(
                alloc,
                range.min,
                range.max,
                range.inclusive_min,
                range.inclusive_max,
            ) catch return null;
            defer alloc.free(value_text);
            appendAlgebraicConstraint(&out, alloc, range.field, value_text) catch return null;
        },
        .ip_range => |range| {
            if (!std.mem.startsWith(u8, range.field, "/") or !algebraicValidIpRange(range.cidr)) return null;
            const value_text = db_mod.algebraic.index.pathFactIpRangeConstraintValueAlloc(alloc, range.cidr) catch return null;
            defer alloc.free(value_text);
            appendAlgebraicConstraint(&out, alloc, range.field, value_text) catch return null;
        },
        .geo_bbox => |bbox| {
            if (!std.mem.startsWith(u8, bbox.field, "/") or !algebraicValidGeoBBox(bbox.min_lat, bbox.min_lon, bbox.max_lat, bbox.max_lon)) return null;
            const value_text = db_mod.algebraic.index.pathFactGeoBBoxConstraintValueAlloc(
                alloc,
                bbox.min_lat,
                bbox.min_lon,
                bbox.max_lat,
                bbox.max_lon,
            ) catch return null;
            defer alloc.free(value_text);
            appendAlgebraicConstraint(&out, alloc, bbox.field, value_text) catch return null;
        },
        .geo_distance => |distance| {
            if (!std.mem.startsWith(u8, distance.field, "/") or !algebraicValidGeoDistance(distance.lat, distance.lon, distance.radius_meters)) return null;
            const value_text = db_mod.algebraic.index.pathFactGeoDistanceConstraintValueAlloc(
                alloc,
                distance.lat,
                distance.lon,
                distance.radius_meters,
            ) catch return null;
            defer alloc.free(value_text);
            appendAlgebraicConstraint(&out, alloc, distance.field, value_text) catch return null;
        },
        .geo_shape => |shape| {
            if (!std.mem.startsWith(u8, shape.field, "/") or !algebraicGeoShapeRelationSupported(shape.relation)) return null;
            const value_text = db_mod.algebraic.index.pathFactGeoShapeConstraintValueAlloc(
                alloc,
                @tagName(shape.relation),
                shape.polygons,
            ) catch return null;
            defer alloc.free(value_text);
            appendAlgebraicConstraint(&out, alloc, shape.field, value_text) catch return null;
        },
        .date_range => |range| {
            if (!std.mem.startsWith(u8, range.field, "/")) return null;
            const start_text = if (range.start_ns) |ns| std.fmt.allocPrint(alloc, "{d}", .{ns}) catch return null else null;
            defer if (start_text) |value| alloc.free(value);
            const end_text = if (range.end_ns) |ns| std.fmt.allocPrint(alloc, "{d}", .{ns}) catch return null else null;
            defer if (end_text) |value| alloc.free(value);
            const value_text = db_mod.algebraic.index.pathFactDateRangeConstraintValueAlloc(
                alloc,
                start_text,
                end_text,
                range.inclusive_start,
                range.inclusive_end,
            ) catch return null;
            defer alloc.free(value_text);
            appendAlgebraicConstraint(&out, alloc, range.field, value_text) catch return null;
        },
        else => return null,
    }

    if (req.full_text) |text_query| {
        if (!(collectAlgebraicTextQueryConstraints(alloc, text_query, &out) catch return null)) return null;
    }

    if (req.filter_query_json.len > 0) {
        var scratch = std.heap.ArenaAllocator.init(alloc);
        defer scratch.deinit();
        const tree = filter_predicate.treeFor(scratch.allocator(), req.parsed_filter, req.filter_query_json) catch return null;
        if (!(collectAlgebraicFilterConstraints(alloc, tree, &out) catch return null)) return null;
    }

    return try out.toOwnedSlice(alloc);
}

pub fn freeAlgebraicConstraints(
    alloc: std.mem.Allocator,
    constraints: []db_mod.aggregations.FixedConstraint,
) void {
    for (constraints) |constraint| {
        alloc.free(@constCast(constraint.field));
        alloc.free(@constCast(constraint.value));
    }
    if (constraints.len > 0) alloc.free(constraints);
}

pub const AlgebraicConstraintCollectError = std.mem.Allocator.Error || error{UnsupportedQueryRequest};

pub fn collectAlgebraicTextBoolQueryConstraints(
    alloc: std.mem.Allocator,
    bool_query: db_mod.types.TextBoolQuery,
    out: *std.ArrayListUnmanaged(db_mod.aggregations.FixedConstraint),
) AlgebraicConstraintCollectError!bool {
    if (bool_query.must_not.len > 0) return false;
    if (bool_query.should.len > 0) {
        if (bool_query.must.len > 0) {
            if (bool_query.min_should != 0) return false;
        } else {
            if (bool_query.min_should != 0 and bool_query.min_should != 1) return false;
            return try collectAlgebraicTextShouldTermConstraint(alloc, bool_query.should, out);
        }
    }
    if (bool_query.min_should > 0) return false;
    for (bool_query.must) |query| {
        if (!(try collectAlgebraicTextQueryConstraints(alloc, query, out))) return false;
    }
    return true;
}

pub fn collectAlgebraicTextShouldTermConstraint(
    alloc: std.mem.Allocator,
    queries: []const db_mod.types.TextQuery,
    out: *std.ArrayListUnmanaged(db_mod.aggregations.FixedConstraint),
) AlgebraicConstraintCollectError!bool {
    if (queries.len == 0) return false;
    var field: ?[]const u8 = null;
    const typed_values = try alloc.alloc([]const u8, queries.len);
    defer alloc.free(typed_values);
    var initialized: usize = 0;
    defer {
        for (typed_values[0..initialized]) |value| alloc.free(@constCast(value));
    }

    for (queries, 0..) |query, i| {
        const term = switch (query) {
            .term => |term| term,
            else => return false,
        };
        if (!std.mem.startsWith(u8, term.field, "/")) return false;
        if (field) |existing| {
            if (!std.mem.eql(u8, existing, term.field)) return false;
        } else {
            field = term.field;
        }
        typed_values[i] = try db_mod.algebraic.token.canonicalTupleAlloc(alloc, &.{ "string", term.term });
        initialized += 1;
    }

    try appendAlgebraicTypedAnyConstraint(out, alloc, field orelse return false, typed_values);
    return true;
}

pub fn collectAlgebraicTextQueryConstraints(
    alloc: std.mem.Allocator,
    query: db_mod.types.TextQuery,
    out: *std.ArrayListUnmanaged(db_mod.aggregations.FixedConstraint),
) AlgebraicConstraintCollectError!bool {
    switch (query) {
        .match_all => return true,
        .term => |term| {
            if (!std.mem.startsWith(u8, term.field, "/")) return false;
            const value_text = try db_mod.algebraic.token.canonicalTupleAlloc(alloc, &.{ "string", term.term });
            defer alloc.free(value_text);
            try appendAlgebraicConstraint(out, alloc, term.field, value_text);
            return true;
        },
        .match => |match| {
            if (!std.mem.startsWith(u8, match.field, "/") or match.analyzer != null or match.text.len == 0) return false;
            const value_text = try db_mod.algebraic.index.pathFactStringMatchConstraintValueAlloc(alloc, match.text);
            defer alloc.free(value_text);
            try appendAlgebraicConstraint(out, alloc, match.field, value_text);
            return true;
        },
        .fuzzy => |fuzzy| {
            if (!std.mem.startsWith(u8, fuzzy.field, "/") or fuzzy.auto_fuzzy or fuzzy.prefix_len == 0) return false;
            const prefix_len: usize = @intCast(fuzzy.prefix_len);
            if (fuzzy.term.len < prefix_len) return false;
            const value_text = try db_mod.algebraic.index.pathFactStringFuzzyConstraintValueAlloc(
                alloc,
                fuzzy.term,
                fuzzy.max_edits,
                fuzzy.prefix_len,
            );
            defer alloc.free(value_text);
            try appendAlgebraicConstraint(out, alloc, fuzzy.field, value_text);
            return true;
        },
        .prefix => |prefix| {
            if (!std.mem.startsWith(u8, prefix.field, "/")) return false;
            const value_text = try db_mod.algebraic.index.pathFactStringPrefixConstraintValueAlloc(alloc, prefix.prefix);
            defer alloc.free(value_text);
            try appendAlgebraicConstraint(out, alloc, prefix.field, value_text);
            return true;
        },
        .wildcard => |wildcard| {
            if (!std.mem.startsWith(u8, wildcard.field, "/")) return false;
            const literal_prefix = algebraicWildcardLiteralPrefix(wildcard.pattern);
            if (literal_prefix.len == 0 and algebraicWildcardPatternHasMeta(wildcard.pattern)) return false;
            const value_text = try db_mod.algebraic.index.pathFactStringWildcardConstraintValueAlloc(alloc, wildcard.pattern);
            defer alloc.free(value_text);
            try appendAlgebraicConstraint(out, alloc, wildcard.field, value_text);
            return true;
        },
        .regexp => |regexp| {
            if (!std.mem.startsWith(u8, regexp.field, "/")) return false;
            if (algebraicRegexpLiteralPrefix(regexp.pattern).len == 0) return false;
            var compiled = regex_mod.compile(alloc, regexp.pattern) catch return false;
            defer compiled.deinit();
            const value_text = try db_mod.algebraic.index.pathFactStringRegexpConstraintValueAlloc(alloc, regexp.pattern);
            defer alloc.free(value_text);
            try appendAlgebraicConstraint(out, alloc, regexp.field, value_text);
            return true;
        },
        .bool_field => |field| {
            const value_text = try algebraicConstraintBoolValueAlloc(alloc, field.field, field.value);
            defer alloc.free(value_text);
            try appendAlgebraicConstraint(out, alloc, field.field, value_text);
            return true;
        },
        .numeric_range => |range| {
            if (!std.mem.startsWith(u8, range.field, "/")) return false;
            const value_text = try db_mod.algebraic.index.pathFactNumericRangeConstraintValueAlloc(
                alloc,
                range.min,
                range.max,
                range.inclusive_min,
                range.inclusive_max,
            );
            defer alloc.free(value_text);
            try appendAlgebraicConstraint(out, alloc, range.field, value_text);
            return true;
        },
        .date_range => |range| {
            if (!std.mem.startsWith(u8, range.field, "/")) return false;
            const start_text = if (range.start_ns) |ns| try std.fmt.allocPrint(alloc, "{d}", .{ns}) else null;
            defer if (start_text) |value| alloc.free(value);
            const end_text = if (range.end_ns) |ns| try std.fmt.allocPrint(alloc, "{d}", .{ns}) else null;
            defer if (end_text) |value| alloc.free(value);
            const value_text = try db_mod.algebraic.index.pathFactDateRangeConstraintValueAlloc(
                alloc,
                start_text,
                end_text,
                range.inclusive_start,
                range.inclusive_end,
            );
            defer alloc.free(value_text);
            try appendAlgebraicConstraint(out, alloc, range.field, value_text);
            return true;
        },
        .term_range => |range| {
            if (!std.mem.startsWith(u8, range.field, "/") or (range.min == null and range.max == null)) return false;
            const value_text = try db_mod.algebraic.index.pathFactTermRangeConstraintValueAlloc(
                alloc,
                range.min,
                range.max,
                range.inclusive_min,
                range.inclusive_max,
            );
            defer alloc.free(value_text);
            try appendAlgebraicConstraint(out, alloc, range.field, value_text);
            return true;
        },
        .ip_range => |range| {
            if (!std.mem.startsWith(u8, range.field, "/") or !algebraicValidIpRange(range.cidr)) return false;
            const value_text = try db_mod.algebraic.index.pathFactIpRangeConstraintValueAlloc(alloc, range.cidr);
            defer alloc.free(value_text);
            try appendAlgebraicConstraint(out, alloc, range.field, value_text);
            return true;
        },
        .geo_bbox => |bbox| {
            if (!std.mem.startsWith(u8, bbox.field, "/") or !algebraicValidGeoBBox(bbox.min_lat, bbox.min_lon, bbox.max_lat, bbox.max_lon)) return false;
            const value_text = db_mod.algebraic.index.pathFactGeoBBoxConstraintValueAlloc(
                alloc,
                bbox.min_lat,
                bbox.min_lon,
                bbox.max_lat,
                bbox.max_lon,
            ) catch return false;
            defer alloc.free(value_text);
            try appendAlgebraicConstraint(out, alloc, bbox.field, value_text);
            return true;
        },
        .geo_distance => |distance| {
            if (!std.mem.startsWith(u8, distance.field, "/") or !algebraicValidGeoDistance(distance.lat, distance.lon, distance.radius_meters)) return false;
            const value_text = db_mod.algebraic.index.pathFactGeoDistanceConstraintValueAlloc(
                alloc,
                distance.lat,
                distance.lon,
                distance.radius_meters,
            ) catch return false;
            defer alloc.free(value_text);
            try appendAlgebraicConstraint(out, alloc, distance.field, value_text);
            return true;
        },
        .geo_shape => |shape| {
            if (!std.mem.startsWith(u8, shape.field, "/") or !algebraicGeoShapeRelationSupported(shape.relation)) return false;
            const value_text = db_mod.algebraic.index.pathFactGeoShapeConstraintValueAlloc(
                alloc,
                @tagName(shape.relation),
                shape.polygons,
            ) catch return false;
            defer alloc.free(value_text);
            try appendAlgebraicConstraint(out, alloc, shape.field, value_text);
            return true;
        },
        .bool_query => |nested| return try collectAlgebraicTextBoolQueryConstraints(alloc, nested, out),
        else => return false,
    }
}

pub fn appendAlgebraicConstraint(
    out: *std.ArrayListUnmanaged(db_mod.aggregations.FixedConstraint),
    alloc: std.mem.Allocator,
    field: []const u8,
    value: []const u8,
) AlgebraicConstraintCollectError!void {
    for (out.items) |existing| {
        if (!std.mem.eql(u8, existing.field, field)) continue;
        if (std.mem.eql(u8, existing.value, value)) return;
        return error.UnsupportedQueryRequest;
    }
    try out.append(alloc, .{
        .field = try alloc.dupe(u8, field),
        .value = try alloc.dupe(u8, value),
    });
}

pub fn collectAlgebraicFilterConstraints(
    alloc: std.mem.Allocator,
    filter: std.json.Value,
    out: *std.ArrayListUnmanaged(db_mod.aggregations.FixedConstraint),
) AlgebraicConstraintCollectError!bool {
    if (filter != .object) return false;
    if (filter.object.get("match_all") != null) return true;
    if (filter.object.get("term")) |term| {
        const predicate = algebraicFilterTermPredicate(term, filter.object.get("field") orelse filter.object.get("path")) orelse return false;
        const value_text = try algebraicConstraintValueTextAlloc(alloc, predicate.field, predicate.value);
        defer alloc.free(value_text);
        try appendAlgebraicConstraint(out, alloc, predicate.field, value_text);
        return true;
    }
    if (filter.object.get("terms")) |terms| {
        if (!(try collectSingleValueTermsConstraint(alloc, terms, out))) return false;
        return true;
    }
    if (filter.object.get("match")) |match| {
        const predicate = algebraicPathMatchPredicate(match, filter.object.get("field")) orelse return false;
        if (predicate.text.len == 0) return false;
        const value_text = try db_mod.algebraic.index.pathFactStringMatchConstraintValueAlloc(alloc, predicate.text);
        defer alloc.free(value_text);
        try appendAlgebraicConstraint(out, alloc, predicate.path, value_text);
        return true;
    }
    if (filter.object.get("bool_field")) |bool_field| {
        if (bool_field != .object) return false;
        const field = bool_field.object.get("field") orelse return false;
        const value = bool_field.object.get("value") orelse return false;
        if (field != .string or value != .bool) return false;
        const value_text = try algebraicConstraintBoolValueAlloc(alloc, field.string, value.bool);
        defer alloc.free(value_text);
        try appendAlgebraicConstraint(out, alloc, field.string, value_text);
        return true;
    }
    if (filter.object.get("exists")) |exists| {
        const path = algebraicExistsPath(exists) orelse return false;
        if (!std.mem.startsWith(u8, path, "/")) return false;
        try appendAlgebraicConstraint(out, alloc, path, db_mod.algebraic.index.path_fact_exists_constraint_value);
        return true;
    }
    if (filter.object.get("prefix")) |prefix| {
        const predicate = algebraicPathPrefixPredicate(prefix, filter.object.get("field")) orelse return false;
        const value_text = try db_mod.algebraic.index.pathFactStringPrefixConstraintValueAlloc(alloc, predicate.prefix);
        defer alloc.free(value_text);
        try appendAlgebraicConstraint(out, alloc, predicate.path, value_text);
        return true;
    }
    if (filter.object.get("wildcard")) |wildcard| {
        const predicate = algebraicPathPatternPredicate(wildcard, "pattern") orelse return false;
        const literal_prefix = algebraicWildcardLiteralPrefix(predicate.text);
        if (literal_prefix.len == 0 and algebraicWildcardPatternHasMeta(predicate.text)) return false;
        const value_text = try db_mod.algebraic.index.pathFactStringWildcardConstraintValueAlloc(alloc, predicate.text);
        defer alloc.free(value_text);
        try appendAlgebraicConstraint(out, alloc, predicate.path, value_text);
        return true;
    }
    if (filter.object.get("regexp")) |regexp| {
        const predicate = algebraicPathPatternPredicate(regexp, "pattern") orelse return false;
        if (algebraicRegexpLiteralPrefix(predicate.text).len == 0) return false;
        var compiled = regex_mod.compile(alloc, predicate.text) catch return false;
        defer compiled.deinit();
        const value_text = try db_mod.algebraic.index.pathFactStringRegexpConstraintValueAlloc(alloc, predicate.text);
        defer alloc.free(value_text);
        try appendAlgebraicConstraint(out, alloc, predicate.path, value_text);
        return true;
    }
    if (filter.object.get("fuzzy")) |fuzzy| {
        const predicate = algebraicPathFuzzyPredicate(fuzzy) orelse return false;
        if (predicate.query.prefix_len == 0) return false;
        const prefix_len: usize = @intCast(predicate.query.prefix_len);
        if (predicate.query.term.len < prefix_len) return false;
        const value_text = try db_mod.algebraic.index.pathFactStringFuzzyConstraintValueAlloc(
            alloc,
            predicate.query.term,
            predicate.query.max_edits,
            predicate.query.prefix_len,
        );
        defer alloc.free(value_text);
        try appendAlgebraicConstraint(out, alloc, predicate.path, value_text);
        return true;
    }
    if (filter.object.get("numeric_range")) |range| {
        const predicate = algebraicPathNumericRangePredicate(range) orelse return false;
        const value_text = try db_mod.algebraic.index.pathFactNumericRangeConstraintValueAlloc(
            alloc,
            predicate.min,
            predicate.max,
            predicate.inclusive_min,
            predicate.inclusive_max,
        );
        defer alloc.free(value_text);
        try appendAlgebraicConstraint(out, alloc, predicate.path, value_text);
        return true;
    }
    if (filter.object.get("date_range")) |range| {
        const predicate = algebraicPathDateRangePredicate(range) orelse return false;
        const start_text = try algebraicDateBoundTextAlloc(alloc, predicate.start);
        defer if (start_text) |value| alloc.free(value);
        const end_text = try algebraicDateBoundTextAlloc(alloc, predicate.end);
        defer if (end_text) |value| alloc.free(value);
        const value_text = try db_mod.algebraic.index.pathFactDateRangeConstraintValueAlloc(
            alloc,
            start_text,
            end_text,
            predicate.inclusive_start,
            predicate.inclusive_end,
        );
        defer alloc.free(value_text);
        try appendAlgebraicConstraint(out, alloc, predicate.path, value_text);
        return true;
    }
    if (filter.object.get("ip_range")) |range| {
        const predicate = algebraicPathIpRangePredicate(range) orelse return false;
        const value_text = try db_mod.algebraic.index.pathFactIpRangeConstraintValueAlloc(alloc, predicate.cidr);
        defer alloc.free(value_text);
        try appendAlgebraicConstraint(out, alloc, predicate.path, value_text);
        return true;
    }
    if (filter.object.get("geo_bbox")) |bbox| {
        const predicate = algebraicPathGeoBBoxPredicate(bbox) orelse return false;
        const value_text = db_mod.algebraic.index.pathFactGeoBBoxConstraintValueAlloc(
            alloc,
            predicate.min_lat,
            predicate.min_lon,
            predicate.max_lat,
            predicate.max_lon,
        ) catch return false;
        defer alloc.free(value_text);
        try appendAlgebraicConstraint(out, alloc, predicate.path, value_text);
        return true;
    }
    if (filter.object.get("geo_distance")) |distance| {
        const predicate = algebraicPathGeoDistancePredicate(distance) orelse return false;
        const value_text = db_mod.algebraic.index.pathFactGeoDistanceConstraintValueAlloc(
            alloc,
            predicate.lat,
            predicate.lon,
            predicate.radius_meters,
        ) catch return false;
        defer alloc.free(value_text);
        try appendAlgebraicConstraint(out, alloc, predicate.path, value_text);
        return true;
    }
    if (filter.object.get("geo_shape")) |shape| {
        var predicate = (try algebraicPathGeoShapePredicateAlloc(alloc, shape)) orelse return false;
        defer predicate.deinit(alloc);
        const value_text = db_mod.algebraic.index.pathFactGeoShapeConstraintValueAlloc(
            alloc,
            @tagName(predicate.relation),
            predicate.polygons,
        ) catch return false;
        defer alloc.free(value_text);
        try appendAlgebraicConstraint(out, alloc, predicate.path, value_text);
        return true;
    }
    if (filter.object.get("term_range")) |range| {
        const predicate = algebraicPathTermRangePredicate(range) orelse return false;
        const value_text = try db_mod.algebraic.index.pathFactTermRangeConstraintValueAlloc(
            alloc,
            predicate.min,
            predicate.max,
            predicate.inclusive_min,
            predicate.inclusive_max,
        );
        defer alloc.free(value_text);
        try appendAlgebraicConstraint(out, alloc, predicate.path, value_text);
        return true;
    }
    if (filter.object.get("range")) |range| {
        if (algebraicPathStandardNumericRangePredicate(range)) |predicate| {
            const value_text = try db_mod.algebraic.index.pathFactNumericRangeConstraintValueAlloc(
                alloc,
                predicate.min,
                predicate.max,
                predicate.inclusive_min,
                predicate.inclusive_max,
            );
            defer alloc.free(value_text);
            try appendAlgebraicConstraint(out, alloc, predicate.path, value_text);
            return true;
        }
        if (algebraicPathStandardDateRangePredicate(range)) |predicate| {
            const start_text = try algebraicDateBoundTextAlloc(alloc, predicate.start);
            defer if (start_text) |value| alloc.free(value);
            const end_text = try algebraicDateBoundTextAlloc(alloc, predicate.end);
            defer if (end_text) |value| alloc.free(value);
            const value_text = try db_mod.algebraic.index.pathFactDateRangeConstraintValueAlloc(
                alloc,
                start_text,
                end_text,
                predicate.inclusive_start,
                predicate.inclusive_end,
            );
            defer alloc.free(value_text);
            try appendAlgebraicConstraint(out, alloc, predicate.path, value_text);
            return true;
        }
        if (algebraicPathStandardTermRangePredicate(range)) |predicate| {
            const value_text = try db_mod.algebraic.index.pathFactTermRangeConstraintValueAlloc(
                alloc,
                predicate.min,
                predicate.max,
                predicate.inclusive_min,
                predicate.inclusive_max,
            );
            defer alloc.free(value_text);
            try appendAlgebraicConstraint(out, alloc, predicate.path, value_text);
            return true;
        }
        return false;
    }
    if (filter.object.get("conjuncts")) |conjuncts| {
        if (conjuncts != .array) return false;
        for (conjuncts.array.items) |item| {
            if (!(try collectAlgebraicFilterConstraints(alloc, item, out))) return false;
        }
        return true;
    }
    if (filter.object.get("disjuncts")) |disjuncts| {
        return try collectAlgebraicFilterShouldTermConstraint(alloc, disjuncts, out);
    }
    if (filter.object.get("bool")) |bool_query| {
        if (bool_query != .object) return false;
        if (bool_query.object.get("must_not") != null) return false;
        const must = bool_query.object.get("must");
        const filter_clause = bool_query.object.get("filter");
        const should = bool_query.object.get("should");
        if (should) |clause| {
            const min_should_value = bool_query.object.get("minimum_should_match") orelse bool_query.object.get("min_should");
            if (must != null or filter_clause != null) {
                if (!algebraicBoolShouldMinIsOptional(min_should_value)) return false;
            } else {
                if (!algebraicBoolShouldMinIsOne(min_should_value)) return false;
                return try collectAlgebraicFilterShouldTermConstraint(alloc, clause, out);
            }
        }
        if (must == null and filter_clause == null) return false;
        if (must) |clause| {
            if (!(try collectAlgebraicFilterConstraintClause(alloc, clause, out))) return false;
        }
        if (filter_clause) |clause| {
            if (!(try collectAlgebraicFilterConstraintClause(alloc, clause, out))) return false;
        }
        return true;
    }
    return false;
}

pub fn collectAlgebraicFilterConstraintClause(
    alloc: std.mem.Allocator,
    clause: std.json.Value,
    out: *std.ArrayListUnmanaged(db_mod.aggregations.FixedConstraint),
) AlgebraicConstraintCollectError!bool {
    if (clause == .array) {
        if (clause.array.items.len == 0) return false;
        for (clause.array.items) |item| {
            if (!(try collectAlgebraicFilterConstraints(alloc, item, out))) return false;
        }
        return true;
    }
    return try collectAlgebraicFilterConstraints(alloc, clause, out);
}

pub fn algebraicBoolShouldMinIsOptional(value: ?std.json.Value) bool {
    const actual = value orelse return true;
    return switch (actual) {
        .integer => |number| number == 0,
        .float => |number| number == 0.0,
        .string => |text| std.mem.eql(u8, text, "0"),
        else => false,
    };
}

pub fn algebraicBoolShouldMinIsOne(value: ?std.json.Value) bool {
    const actual = value orelse return true;
    return switch (actual) {
        .integer => |number| number == 1,
        .float => |number| number == 1.0,
        .string => |text| std.mem.eql(u8, text, "1"),
        else => false,
    };
}

pub fn collectAlgebraicFilterShouldTermConstraint(
    alloc: std.mem.Allocator,
    clause: std.json.Value,
    out: *std.ArrayListUnmanaged(db_mod.aggregations.FixedConstraint),
) AlgebraicConstraintCollectError!bool {
    const items = switch (clause) {
        .array => |array| array.items,
        else => return try collectAlgebraicFilterShouldTermItemsConstraint(alloc, &.{clause}, out),
    };
    return try collectAlgebraicFilterShouldTermItemsConstraint(alloc, items, out);
}

pub fn collectAlgebraicFilterShouldTermItemsConstraint(
    alloc: std.mem.Allocator,
    items: []const std.json.Value,
    out: *std.ArrayListUnmanaged(db_mod.aggregations.FixedConstraint),
) AlgebraicConstraintCollectError!bool {
    if (items.len == 0) return false;
    var field: ?[]const u8 = null;
    const typed_values = try alloc.alloc([]const u8, items.len);
    defer alloc.free(typed_values);
    var initialized: usize = 0;
    defer {
        for (typed_values[0..initialized]) |value| alloc.free(@constCast(value));
    }

    for (items, 0..) |item, i| {
        const object = switch (item) {
            .object => |object| object,
            else => return false,
        };
        const predicate = algebraicFilterTermPredicate(object.get("term") orelse return false, object.get("field") orelse object.get("path")) orelse return false;
        if (!std.mem.startsWith(u8, predicate.field, "/")) return false;
        if (field) |existing| {
            if (!std.mem.eql(u8, existing, predicate.field)) return false;
        } else {
            field = predicate.field;
        }
        typed_values[i] = try algebraicConstraintValueTextAlloc(alloc, predicate.field, predicate.value);
        initialized += 1;
    }

    try appendAlgebraicTypedAnyConstraint(out, alloc, field orelse return false, typed_values);
    return true;
}

pub const AlgebraicFilterTermPredicate = struct {
    field: []const u8,
    value: std.json.Value,
};

pub fn algebraicFilterTermPredicate(term: std.json.Value, sibling_field_value: ?std.json.Value) ?AlgebraicFilterTermPredicate {
    if (term == .object) {
        if (term.object.get("field") orelse term.object.get("path")) |field_value| {
            const field = algebraicJsonString(field_value) orelse return null;
            const value = term.object.get("term") orelse term.object.get("value") orelse return null;
            return .{ .field = field, .value = value };
        }
        if (term.object.count() == 1) {
            var it = term.object.iterator();
            const entry = it.next() orelse return null;
            return .{ .field = entry.key_ptr.*, .value = entry.value_ptr.* };
        }
    }
    const field = algebraicJsonString(sibling_field_value orelse return null) orelse return null;
    return .{ .field = field, .value = term };
}

pub fn algebraicExistsPath(value: std.json.Value) ?[]const u8 {
    return switch (value) {
        .string => |field| field,
        .object => |object| blk: {
            const path = object.get("path") orelse object.get("field") orelse break :blk null;
            if (path != .string) break :blk null;
            break :blk path.string;
        },
        else => null,
    };
}

pub const AlgebraicPathPrefixPredicate = struct {
    path: []const u8,
    prefix: []const u8,
};

pub const AlgebraicPathTextPredicate = struct {
    path: []const u8,
    text: []const u8,
};

pub const AlgebraicFuzzyQuery = struct {
    term: []const u8,
    max_edits: u8,
    prefix_len: u8,
};

pub const AlgebraicPathFuzzyPredicate = struct {
    path: []const u8,
    query: AlgebraicFuzzyQuery,
};

pub const AlgebraicPathNumericRangePredicate = struct {
    path: []const u8,
    min: ?f64 = null,
    max: ?f64 = null,
    inclusive_min: bool = true,
    inclusive_max: bool = false,
};

pub const AlgebraicPathTermRangePredicate = struct {
    path: []const u8,
    min: ?[]const u8 = null,
    max: ?[]const u8 = null,
    inclusive_min: bool = true,
    inclusive_max: bool = false,
};

pub const AlgebraicPathDateRangePredicate = struct {
    path: []const u8,
    start: ?std.json.Value = null,
    end: ?std.json.Value = null,
    inclusive_start: bool = true,
    inclusive_end: bool = false,
};

pub const AlgebraicPathIpRangePredicate = struct {
    path: []const u8,
    cidr: []const u8,
};

pub const AlgebraicPathGeoBBoxPredicate = struct {
    path: []const u8,
    min_lat: f64,
    min_lon: f64,
    max_lat: f64,
    max_lon: f64,
};

pub const AlgebraicPathGeoDistancePredicate = struct {
    path: []const u8,
    lat: f64,
    lon: f64,
    radius_meters: f64,
};

pub const AlgebraicPathGeoShapePredicate = struct {
    path: []const u8,
    relation: db_mod.types.GeoShapeRelation,
    polygons: []const []const db_mod.types.GeoPoint,

    pub fn deinit(self: *@This(), alloc: std.mem.Allocator) void {
        for (self.polygons) |polygon| {
            if (polygon.len > 0) alloc.free(@constCast(polygon));
        }
        if (self.polygons.len > 0) alloc.free(@constCast(self.polygons));
        self.* = undefined;
    }
};

pub fn algebraicJsonString(value: std.json.Value) ?[]const u8 {
    return switch (value) {
        .string => |text| text,
        else => null,
    };
}

pub fn algebraicPathPrefixPredicate(prefix_value: std.json.Value, sibling_field_value: ?std.json.Value) ?AlgebraicPathPrefixPredicate {
    return switch (prefix_value) {
        .object => |object| blk: {
            if (object.get("path")) |path_value| {
                const path = algebraicJsonString(path_value) orelse break :blk null;
                if (!std.mem.startsWith(u8, path, "/")) break :blk null;
                const prefix = algebraicJsonString(object.get("value") orelse object.get("prefix") orelse break :blk null) orelse break :blk null;
                break :blk .{ .path = path, .prefix = prefix };
            }
            if (object.get("role") == null) {
                if (object.get("field")) |field_value| {
                    const field = algebraicJsonString(field_value) orelse break :blk null;
                    if (std.mem.startsWith(u8, field, "/")) {
                        const prefix = algebraicJsonString(object.get("value") orelse object.get("prefix") orelse break :blk null) orelse break :blk null;
                        break :blk .{ .path = field, .prefix = prefix };
                    }
                }
            }
            if (object.count() == 1) {
                var it = object.iterator();
                const entry = it.next() orelse break :blk null;
                if (!std.mem.startsWith(u8, entry.key_ptr.*, "/")) break :blk null;
                const prefix = algebraicJsonString(entry.value_ptr.*) orelse break :blk null;
                break :blk .{ .path = entry.key_ptr.*, .prefix = prefix };
            }
            break :blk null;
        },
        .string => |prefix| blk: {
            const field = algebraicJsonString(sibling_field_value orelse break :blk null) orelse break :blk null;
            break :blk if (std.mem.startsWith(u8, field, "/")) .{ .path = field, .prefix = prefix } else null;
        },
        else => null,
    };
}

pub fn algebraicPathFromPredicateObject(object: anytype) ?[]const u8 {
    if (object.get("path")) |path_value| {
        const path = algebraicJsonString(path_value) orelse return null;
        if (!std.mem.startsWith(u8, path, "/")) return null;
        return path;
    }
    return null;
}

pub fn algebraicPathPatternPredicate(value: std.json.Value, pattern_field: []const u8) ?AlgebraicPathTextPredicate {
    const object = switch (value) {
        .object => |object| object,
        else => return null,
    };
    if (algebraicPathFromPredicateObject(object)) |path| {
        const text = algebraicJsonString(object.get(pattern_field) orelse object.get("value") orelse return null) orelse return null;
        return .{ .path = path, .text = text };
    }
    if (object.get("role") == null) {
        if (object.get("field")) |field_value| {
            const field = algebraicJsonString(field_value) orelse return null;
            if (std.mem.startsWith(u8, field, "/")) {
                const text = algebraicJsonString(object.get(pattern_field) orelse object.get("value") orelse return null) orelse return null;
                return .{ .path = field, .text = text };
            }
        }
    }
    if (object.count() == 1) {
        var it = object.iterator();
        const entry = it.next() orelse return null;
        if (!std.mem.startsWith(u8, entry.key_ptr.*, "/")) return null;
        const text = algebraicJsonString(entry.value_ptr.*) orelse return null;
        return .{ .path = entry.key_ptr.*, .text = text };
    }
    return null;
}

pub fn algebraicPathMatchPredicate(value: std.json.Value, sibling_field_value: ?std.json.Value) ?AlgebraicPathTextPredicate {
    return switch (value) {
        .object => algebraicPathPatternPredicate(value, "query"),
        .string => |text| blk: {
            const field = algebraicJsonString(sibling_field_value orelse break :blk null) orelse break :blk null;
            break :blk if (std.mem.startsWith(u8, field, "/")) .{ .path = field, .text = text } else null;
        },
        else => null,
    };
}

pub fn algebraicWildcardLiteralPrefix(pattern: []const u8) []const u8 {
    for (pattern, 0..) |ch, i| {
        if (ch == '*' or ch == '?') return pattern[0..i];
    }
    return pattern;
}

pub fn algebraicWildcardPatternHasMeta(pattern: []const u8) bool {
    return std.mem.indexOfAny(u8, pattern, "*?") != null;
}

pub fn algebraicRegexpLiteralPrefix(pattern: []const u8) []const u8 {
    for (pattern, 0..) |ch, i| {
        switch (ch) {
            '.', '^', '$', '*', '+', '?', '(', ')', '[', ']', '{', '}', '|', '\\' => return pattern[0..i],
            else => {},
        }
    }
    return pattern;
}

pub fn algebraicJsonU8(value: std.json.Value) ?u8 {
    return switch (value) {
        .integer => |number| std.math.cast(u8, number),
        .float => |number| blk: {
            if (!std.math.isFinite(number) or @round(number) != number) break :blk null;
            const parsed: i64 = @intFromFloat(number);
            break :blk std.math.cast(u8, parsed);
        },
        else => null,
    };
}

pub fn algebraicParseFuzzyOptions(object: anytype, out: *AlgebraicFuzzyQuery) bool {
    if (object.get("max_edits")) |edits| {
        out.max_edits = algebraicJsonU8(edits) orelse return false;
    }
    if (object.get("prefix_length")) |prefix| {
        out.prefix_len = algebraicJsonU8(prefix) orelse return false;
    }
    if (object.get("auto_fuzzy")) |auto| {
        if (auto != .bool) return false;
        if (auto.bool) out.max_edits = if (out.term.len > 5) 2 else if (out.term.len > 2) 1 else 0;
    }
    return true;
}

pub fn algebraicParseFuzzyQuery(value: std.json.Value) ?AlgebraicFuzzyQuery {
    return switch (value) {
        .string => |text| .{ .term = text, .max_edits = 1, .prefix_len = 0 },
        .object => |object| blk: {
            var out = AlgebraicFuzzyQuery{
                .term = algebraicJsonString(object.get("query") orelse object.get("value") orelse break :blk null) orelse break :blk null,
                .max_edits = 1,
                .prefix_len = 0,
            };
            if (!algebraicParseFuzzyOptions(object, &out)) break :blk null;
            break :blk out;
        },
        else => null,
    };
}

pub fn algebraicPathFuzzyPredicate(value: std.json.Value) ?AlgebraicPathFuzzyPredicate {
    const object = switch (value) {
        .object => |object| object,
        else => return null,
    };
    if (algebraicPathFromPredicateObject(object)) |path| {
        var query = AlgebraicFuzzyQuery{
            .term = algebraicJsonString(object.get("query") orelse object.get("value") orelse return null) orelse return null,
            .max_edits = 1,
            .prefix_len = 0,
        };
        if (!algebraicParseFuzzyOptions(object, &query)) return null;
        return .{ .path = path, .query = query };
    }
    if (object.get("role") == null) {
        if (object.get("field")) |field_value| {
            const field = algebraicJsonString(field_value) orelse return null;
            if (std.mem.startsWith(u8, field, "/")) {
                var query = AlgebraicFuzzyQuery{
                    .term = algebraicJsonString(object.get("query") orelse object.get("value") orelse return null) orelse return null,
                    .max_edits = 1,
                    .prefix_len = 0,
                };
                if (!algebraicParseFuzzyOptions(object, &query)) return null;
                return .{ .path = field, .query = query };
            }
        }
    }
    if (object.count() == 1) {
        var it = object.iterator();
        const entry = it.next() orelse return null;
        if (!std.mem.startsWith(u8, entry.key_ptr.*, "/")) return null;
        const query = algebraicParseFuzzyQuery(entry.value_ptr.*) orelse return null;
        return .{ .path = entry.key_ptr.*, .query = query };
    }
    return null;
}

pub fn algebraicOptionalBool(value: ?std.json.Value) ?bool {
    const actual = value orelse return null;
    return switch (actual) {
        .bool => |flag| flag,
        .null => null,
        else => null,
    };
}

pub fn algebraicOptionalF64(value: ?std.json.Value) ?f64 {
    const actual = value orelse return null;
    return switch (actual) {
        .integer => |number| @floatFromInt(number),
        .float => |number| number,
        .null => null,
        else => null,
    };
}

pub fn algebraicOptionalString(value: ?std.json.Value) ?[]const u8 {
    const actual = value orelse return null;
    return switch (actual) {
        .string => |text| text,
        .null => null,
        else => null,
    };
}

pub fn algebraicNumericJsonValue(value: std.json.Value) bool {
    return switch (value) {
        .integer, .float => true,
        else => false,
    };
}

pub fn algebraicStringJsonValue(value: std.json.Value) bool {
    return switch (value) {
        .string => true,
        else => false,
    };
}

pub fn algebraicDateJsonValue(value: std.json.Value) bool {
    return switch (value) {
        .integer => |number| number >= 0,
        .string => |text| (algebraicParseDateTimeOptionalToNs(text) catch null) != null,
        else => false,
    };
}

pub fn algebraicDateBoundTextAlloc(alloc: std.mem.Allocator, value: ?std.json.Value) !?[]u8 {
    const actual = value orelse return null;
    return switch (actual) {
        .integer => |number| if (number >= 0) try std.fmt.allocPrint(alloc, "{d}", .{number}) else error.UnsupportedQueryRequest,
        .string => |text| if ((try algebraicParseDateTimeOptionalToNs(text)) != null) try alloc.dupe(u8, text) else error.UnsupportedQueryRequest,
        .null => null,
        else => error.UnsupportedQueryRequest,
    };
}

pub fn algebraicValidIpRange(text: []const u8) bool {
    return algebraicParseIpCidr(text) != null or algebraicParseIPv4(text) != null;
}

pub fn algebraicValidLatitude(lat: f64) bool {
    return std.math.isFinite(lat) and lat >= -90.0 and lat <= 90.0;
}

pub fn algebraicValidLongitude(lon: f64) bool {
    return std.math.isFinite(lon) and lon >= -180.0 and lon <= 180.0;
}

pub fn algebraicValidGeoBBox(min_lat: f64, min_lon: f64, max_lat: f64, max_lon: f64) bool {
    return algebraicValidLatitude(min_lat) and
        algebraicValidLatitude(max_lat) and
        algebraicValidLongitude(min_lon) and
        algebraicValidLongitude(max_lon) and
        min_lat <= max_lat;
}

pub fn algebraicValidGeoDistance(lat: f64, lon: f64, radius_meters: f64) bool {
    return algebraicValidLatitude(lat) and
        algebraicValidLongitude(lon) and
        std.math.isFinite(radius_meters) and
        radius_meters >= 0;
}

pub fn algebraicGeoShapeRelationSupported(relation: db_mod.types.GeoShapeRelation) bool {
    return switch (relation) {
        .intersects, .within => true,
        .contains => false,
    };
}

pub const AlgebraicIpCidr = struct {
    network: [4]u8,
    prefix_len: u8,
};

pub fn algebraicParseIpCidr(text: []const u8) ?AlgebraicIpCidr {
    const slash_pos = std.mem.indexOfScalar(u8, text, '/') orelse return null;
    const ip = algebraicParseIPv4(text[0..slash_pos]) orelse return null;
    const prefix_len = std.fmt.parseInt(u8, text[slash_pos + 1 ..], 10) catch return null;
    if (prefix_len > 32) return null;
    const mask = algebraicIpMask(prefix_len);
    return .{
        .network = .{ ip[0] & mask[0], ip[1] & mask[1], ip[2] & mask[2], ip[3] & mask[3] },
        .prefix_len = prefix_len,
    };
}

pub fn algebraicParseIPv4(text: []const u8) ?[4]u8 {
    var parts = std.mem.splitScalar(u8, text, '.');
    var out: [4]u8 = undefined;
    var i: usize = 0;
    while (parts.next()) |part| {
        if (i >= 4 or part.len == 0) return null;
        out[i] = std.fmt.parseInt(u8, part, 10) catch return null;
        i += 1;
    }
    if (i != 4) return null;
    return out;
}

pub fn algebraicIpMask(prefix_len: u8) [4]u8 {
    var mask = [_]u8{ 0, 0, 0, 0 };
    var remaining = prefix_len;
    for (&mask) |*byte| {
        if (remaining >= 8) {
            byte.* = 0xff;
            remaining -= 8;
        } else if (remaining > 0) {
            byte.* = @as(u8, 0xff) << @intCast(8 - remaining);
            remaining = 0;
        }
    }
    return mask;
}

pub fn algebraicParseDateTimeOptionalToNs(text: []const u8) !?u64 {
    if (try algebraicParseRfc3339ToNs(text)) |ts| return ts;
    if (text.len != 10 or text[4] != '-' or text[7] != '-') return null;
    const year = std.fmt.parseInt(i64, text[0..4], 10) catch return null;
    const month = std.fmt.parseInt(i64, text[5..7], 10) catch return null;
    const day = std.fmt.parseInt(i64, text[8..10], 10) catch return null;
    return algebraicCivilDateTimeToNs(year, month, day, 0, 0, 0, 0);
}

pub fn algebraicParseRfc3339ToNs(text: []const u8) !?u64 {
    if (text.len < 20) return null;
    if (text[4] != '-' or text[7] != '-' or text[10] != 'T' or text[13] != ':' or text[16] != ':') return null;
    const year = std.fmt.parseInt(i64, text[0..4], 10) catch return null;
    const month = std.fmt.parseInt(i64, text[5..7], 10) catch return null;
    const day = std.fmt.parseInt(i64, text[8..10], 10) catch return null;
    const hour = std.fmt.parseInt(i64, text[11..13], 10) catch return null;
    const minute = std.fmt.parseInt(i64, text[14..16], 10) catch return null;
    const second = std.fmt.parseInt(i64, text[17..19], 10) catch return null;
    var idx: usize = 19;
    var nanos: u64 = 0;
    if (idx < text.len and text[idx] == '.') {
        idx += 1;
        const frac_start = idx;
        while (idx < text.len and text[idx] >= '0' and text[idx] <= '9') : (idx += 1) {}
        const frac = text[frac_start..idx];
        if (frac.len == 0 or frac.len > 9) return null;
        var frac_ns = std.fmt.parseInt(u64, frac, 10) catch return null;
        var scale: usize = frac.len;
        while (scale < 9) : (scale += 1) frac_ns *= 10;
        nanos = frac_ns;
    }
    if (idx >= text.len or text[idx] != 'Z' or idx + 1 != text.len) return null;
    return algebraicCivilDateTimeToNs(year, month, day, hour, minute, second, nanos);
}

pub fn algebraicCivilDateTimeToNs(year: i64, month: i64, day: i64, hour: i64, minute: i64, second: i64, nanos: u64) ?u64 {
    if (month < 1 or month > 12 or day < 1 or day > 31 or hour < 0 or hour > 23 or minute < 0 or minute > 59 or second < 0 or second > 60) return null;
    const days = algebraicDaysFromCivil(year, month, day);
    if (days < 0) return null;
    const secs = days * 86_400 + hour * 3_600 + minute * 60 + second;
    if (secs < 0) return null;
    return @as(u64, @intCast(secs)) * std.time.ns_per_s + nanos;
}

pub fn algebraicDaysFromCivil(year: i64, month: i64, day: i64) i64 {
    var y = year;
    y -= if (month <= 2) 1 else 0;
    const era = @divFloor(y, 400);
    const yoe = y - era * 400;
    const mp = month + (if (month > 2) @as(i64, -3) else @as(i64, 9));
    const doy = @divFloor(153 * mp + 2, 5) + day - 1;
    const doe = yoe * 365 + @divFloor(yoe, 4) - @divFloor(yoe, 100) + doy;
    return era * 146_097 + doe - 719_468;
}

pub fn algebraicPathIpRangePredicate(value: std.json.Value) ?AlgebraicPathIpRangePredicate {
    const object = switch (value) {
        .object => |object| object,
        else => return null,
    };
    const cidr = algebraicJsonString(object.get("cidr") orelse return null) orelse return null;
    if (!algebraicValidIpRange(cidr)) return null;
    if (algebraicPathFromPredicateObject(object)) |path| {
        return .{ .path = path, .cidr = cidr };
    }
    if (object.get("role") == null) {
        if (object.get("field")) |field_value| {
            const field = algebraicJsonString(field_value) orelse return null;
            if (std.mem.startsWith(u8, field, "/")) return .{ .path = field, .cidr = cidr };
        }
    }
    return null;
}

pub fn algebraicPathGeoBBoxPredicate(value: std.json.Value) ?AlgebraicPathGeoBBoxPredicate {
    const object = switch (value) {
        .object => |object| object,
        else => return null,
    };
    if (object.get("role") != null) return null;
    const path = if (object.get("path")) |path_value|
        algebraicJsonString(path_value) orelse return null
    else if (object.get("field")) |field_value| blk: {
        const field = algebraicJsonString(field_value) orelse return null;
        if (!std.mem.startsWith(u8, field, "/")) return null;
        break :blk field;
    } else return null;
    if (!std.mem.startsWith(u8, path, "/")) return null;
    const min_lat = algebraicOptionalF64(object.get("min_lat")) orelse return null;
    const min_lon = algebraicOptionalF64(object.get("min_lon")) orelse return null;
    const max_lat = algebraicOptionalF64(object.get("max_lat")) orelse return null;
    const max_lon = algebraicOptionalF64(object.get("max_lon")) orelse return null;
    if (!algebraicValidGeoBBox(min_lat, min_lon, max_lat, max_lon)) return null;
    return .{
        .path = path,
        .min_lat = min_lat,
        .min_lon = min_lon,
        .max_lat = max_lat,
        .max_lon = max_lon,
    };
}

pub fn algebraicPathGeoDistancePredicate(value: std.json.Value) ?AlgebraicPathGeoDistancePredicate {
    const object = switch (value) {
        .object => |object| object,
        else => return null,
    };
    if (object.get("role") != null) return null;
    const path = if (object.get("path")) |path_value|
        algebraicJsonString(path_value) orelse return null
    else if (object.get("field")) |field_value| blk: {
        const field = algebraicJsonString(field_value) orelse return null;
        if (!std.mem.startsWith(u8, field, "/")) return null;
        break :blk field;
    } else return null;
    if (!std.mem.startsWith(u8, path, "/")) return null;
    const lat = algebraicOptionalF64(object.get("lat")) orelse return null;
    const lon = algebraicOptionalF64(object.get("lon")) orelse return null;
    const radius_meters = algebraicOptionalF64(object.get("radius_meters")) orelse return null;
    if (!algebraicValidGeoDistance(lat, lon, radius_meters)) return null;
    return .{
        .path = path,
        .lat = lat,
        .lon = lon,
        .radius_meters = radius_meters,
    };
}

pub fn algebraicPathGeoShapePredicateAlloc(alloc: std.mem.Allocator, value: std.json.Value) !?AlgebraicPathGeoShapePredicate {
    const object = switch (value) {
        .object => |object| object,
        else => return null,
    };
    if (object.get("role") != null) return null;
    const path = if (object.get("path")) |path_value|
        algebraicJsonString(path_value) orelse return null
    else if (object.get("field")) |field_value| blk: {
        const field = algebraicJsonString(field_value) orelse return null;
        if (!std.mem.startsWith(u8, field, "/")) return null;
        break :blk field;
    } else return null;
    if (!std.mem.startsWith(u8, path, "/")) return null;
    const relation_text = if (object.get("relation")) |relation_value|
        algebraicJsonString(relation_value) orelse return null
    else
        "intersects";
    const relation = std.meta.stringToEnum(db_mod.types.GeoShapeRelation, relation_text) orelse return null;
    if (!algebraicGeoShapeRelationSupported(relation)) return null;
    const polygons_value = object.get("polygons") orelse object.get("polygon") orelse return null;
    const polygons = try algebraicGeoShapePolygonsAlloc(alloc, polygons_value);
    errdefer {
        for (polygons) |polygon| {
            if (polygon.len > 0) alloc.free(@constCast(polygon));
        }
        if (polygons.len > 0) alloc.free(polygons);
    }
    return .{
        .path = path,
        .relation = relation,
        .polygons = polygons,
    };
}

pub fn algebraicGeoShapePolygonsAlloc(alloc: std.mem.Allocator, value: std.json.Value) ![]const []const db_mod.types.GeoPoint {
    const array = switch (value) {
        .array => |array| array,
        else => return error.UnsupportedQueryRequest,
    };
    if (array.items.len == 0) return error.UnsupportedQueryRequest;
    const first_is_point = array.items[0] == .object;
    const polygon_count: usize = if (first_is_point) 1 else array.items.len;
    var out = try alloc.alloc([]const db_mod.types.GeoPoint, polygon_count);
    var initialized: usize = 0;
    errdefer {
        for (out[0..initialized]) |polygon| {
            if (polygon.len > 0) alloc.free(@constCast(polygon));
        }
        if (out.len > 0) alloc.free(out);
    }
    if (first_is_point) {
        out[0] = try algebraicGeoShapePolygonAlloc(alloc, value);
        initialized = 1;
    } else {
        for (array.items, 0..) |item, i| {
            out[i] = try algebraicGeoShapePolygonAlloc(alloc, item);
            initialized += 1;
        }
    }
    return out;
}

pub fn algebraicGeoShapePolygonAlloc(alloc: std.mem.Allocator, value: std.json.Value) ![]const db_mod.types.GeoPoint {
    const array = switch (value) {
        .array => |array| array,
        else => return error.UnsupportedQueryRequest,
    };
    if (array.items.len < 3) return error.UnsupportedQueryRequest;
    var out = try alloc.alloc(db_mod.types.GeoPoint, array.items.len);
    errdefer if (out.len > 0) alloc.free(out);
    for (array.items, 0..) |item, i| {
        const object = switch (item) {
            .object => |object| object,
            else => return error.UnsupportedQueryRequest,
        };
        const lat = algebraicOptionalF64(object.get("lat")) orelse return error.UnsupportedQueryRequest;
        const lon = algebraicOptionalF64(object.get("lon")) orelse return error.UnsupportedQueryRequest;
        if (!algebraicValidLatitude(lat) or !algebraicValidLongitude(lon)) return error.UnsupportedQueryRequest;
        out[i] = .{ .lat = lat, .lon = lon };
    }
    return out;
}

pub fn algebraicPathNumericRangePredicate(value: std.json.Value) ?AlgebraicPathNumericRangePredicate {
    const object = switch (value) {
        .object => |object| object,
        else => return null,
    };
    const path = if (object.get("path")) |path_value|
        algebraicJsonString(path_value) orelse return null
    else if (object.get("field")) |field_value| blk: {
        const field = algebraicJsonString(field_value) orelse return null;
        if (!std.mem.startsWith(u8, field, "/")) return null;
        break :blk field;
    } else return null;
    if (!std.mem.startsWith(u8, path, "/")) return null;
    const min = algebraicOptionalF64(object.get("min"));
    const max = algebraicOptionalF64(object.get("max"));
    if (min == null and max == null) return null;
    return .{
        .path = path,
        .min = min,
        .max = max,
        .inclusive_min = algebraicOptionalBool(object.get("inclusive_min")) orelse true,
        .inclusive_max = algebraicOptionalBool(object.get("inclusive_max")) orelse false,
    };
}

pub fn algebraicPathTermRangePredicate(value: std.json.Value) ?AlgebraicPathTermRangePredicate {
    const object = switch (value) {
        .object => |object| object,
        else => return null,
    };
    if (object.get("path") != null or object.get("field") != null) {
        const path = if (object.get("path")) |path_value|
            algebraicJsonString(path_value) orelse return null
        else blk: {
            const field = algebraicJsonString(object.get("field").?) orelse return null;
            if (!std.mem.startsWith(u8, field, "/")) return null;
            break :blk field;
        };
        if (!std.mem.startsWith(u8, path, "/")) return null;
        const min = algebraicOptionalString(object.get("min"));
        const max = algebraicOptionalString(object.get("max"));
        if (min == null and max == null) return null;
        return .{
            .path = path,
            .min = min,
            .max = max,
            .inclusive_min = algebraicOptionalBool(object.get("inclusive_min")) orelse true,
            .inclusive_max = algebraicOptionalBool(object.get("inclusive_max")) orelse false,
        };
    }
    if (object.count() != 1) return null;
    var it = object.iterator();
    const entry = it.next() orelse return null;
    if (!std.mem.startsWith(u8, entry.key_ptr.*, "/")) return null;
    return algebraicTermRangeFromBounds(entry.key_ptr.*, switch (entry.value_ptr.*) {
        .object => |inner| inner,
        else => return null,
    });
}

pub fn algebraicPathDateRangePredicate(value: std.json.Value) ?AlgebraicPathDateRangePredicate {
    const object = switch (value) {
        .object => |object| object,
        else => return null,
    };
    if (object.get("path") != null or object.get("field") != null) {
        const path = if (object.get("path")) |path_value|
            algebraicJsonString(path_value) orelse return null
        else blk: {
            const field = algebraicJsonString(object.get("field").?) orelse return null;
            if (!std.mem.startsWith(u8, field, "/")) return null;
            break :blk field;
        };
        if (!std.mem.startsWith(u8, path, "/")) return null;
        const start = object.get("start_ns") orelse object.get("start");
        const end = object.get("end_ns") orelse object.get("end");
        if (start == null and end == null) return null;
        if (start) |bound| if (!algebraicDateJsonValue(bound)) return null;
        if (end) |bound| if (!algebraicDateJsonValue(bound)) return null;
        return .{
            .path = path,
            .start = start,
            .end = end,
            .inclusive_start = algebraicOptionalBool(object.get("inclusive_start")) orelse true,
            .inclusive_end = algebraicOptionalBool(object.get("inclusive_end")) orelse false,
        };
    }
    if (object.count() != 1) return null;
    var it = object.iterator();
    const entry = it.next() orelse return null;
    if (!std.mem.startsWith(u8, entry.key_ptr.*, "/")) return null;
    const range_object = switch (entry.value_ptr.*) {
        .object => |inner| inner,
        else => return null,
    };
    return algebraicDateRangeFromBounds(entry.key_ptr.*, range_object);
}

pub const AlgebraicRangeBound = struct {
    value: std.json.Value,
    inclusive: bool,
};

pub fn algebraicSetRangeBound(found: *?AlgebraicRangeBound, value: std.json.Value, inclusive: bool) ?void {
    if (found.* != null) return null;
    found.* = .{ .value = value, .inclusive = inclusive };
}

pub fn algebraicStandardRangeLowerBound(object: std.json.ObjectMap) ?AlgebraicRangeBound {
    var found: ?AlgebraicRangeBound = null;
    if (object.get("gt")) |value| algebraicSetRangeBound(&found, value, false) orelse return null;
    if (object.get("gte")) |value| algebraicSetRangeBound(&found, value, true) orelse return null;
    return found;
}

pub fn algebraicStandardRangeUpperBound(object: std.json.ObjectMap) ?AlgebraicRangeBound {
    var found: ?AlgebraicRangeBound = null;
    if (object.get("lt")) |value| algebraicSetRangeBound(&found, value, false) orelse return null;
    if (object.get("lte")) |value| algebraicSetRangeBound(&found, value, true) orelse return null;
    return found;
}

pub fn algebraicTermRangeFromBounds(path: []const u8, object: std.json.ObjectMap) ?AlgebraicPathTermRangePredicate {
    const lower = algebraicStandardRangeLowerBound(object);
    const upper = algebraicStandardRangeUpperBound(object);
    if (lower == null and upper == null) return null;
    if (lower) |bound| if (!algebraicStringJsonValue(bound.value)) return null;
    if (upper) |bound| if (!algebraicStringJsonValue(bound.value)) return null;
    return .{
        .path = path,
        .min = if (lower) |bound| algebraicOptionalString(bound.value) else null,
        .max = if (upper) |bound| algebraicOptionalString(bound.value) else null,
        .inclusive_min = if (lower) |bound| bound.inclusive else true,
        .inclusive_max = if (upper) |bound| bound.inclusive else false,
    };
}

pub fn algebraicDateRangeFromBounds(path: []const u8, object: std.json.ObjectMap) ?AlgebraicPathDateRangePredicate {
    const lower = algebraicStandardRangeLowerBound(object);
    const upper = algebraicStandardRangeUpperBound(object);
    if (lower == null and upper == null) return null;
    if (lower) |bound| if (!algebraicDateJsonValue(bound.value)) return null;
    if (upper) |bound| if (!algebraicDateJsonValue(bound.value)) return null;
    return .{
        .path = path,
        .start = if (lower) |bound| bound.value else null,
        .end = if (upper) |bound| bound.value else null,
        .inclusive_start = if (lower) |bound| bound.inclusive else true,
        .inclusive_end = if (upper) |bound| bound.inclusive else false,
    };
}

pub fn algebraicPathStandardNumericRangePredicate(value: std.json.Value) ?AlgebraicPathNumericRangePredicate {
    const object = switch (value) {
        .object => |object| object,
        else => return null,
    };
    if (object.get("field") != null or object.get("path") != null) {
        const path = if (object.get("path")) |path_value|
            algebraicJsonString(path_value) orelse return null
        else blk: {
            const field = algebraicJsonString(object.get("field").?) orelse return null;
            if (!std.mem.startsWith(u8, field, "/")) return null;
            break :blk field;
        };
        if (!std.mem.startsWith(u8, path, "/")) return null;
        const lower = algebraicStandardRangeLowerBound(object);
        const upper = algebraicStandardRangeUpperBound(object);
        if (lower == null and upper == null) return null;
        if (lower) |bound| if (!algebraicNumericJsonValue(bound.value)) return null;
        if (upper) |bound| if (!algebraicNumericJsonValue(bound.value)) return null;
        return .{
            .path = path,
            .min = if (lower) |bound| algebraicOptionalF64(bound.value) else null,
            .max = if (upper) |bound| algebraicOptionalF64(bound.value) else null,
            .inclusive_min = if (lower) |bound| bound.inclusive else true,
            .inclusive_max = if (upper) |bound| bound.inclusive else false,
        };
    }
    if (object.count() != 1) return null;
    var it = object.iterator();
    const entry = it.next() orelse return null;
    if (!std.mem.startsWith(u8, entry.key_ptr.*, "/")) return null;
    const range_object = switch (entry.value_ptr.*) {
        .object => |inner| inner,
        else => return null,
    };
    const lower = algebraicStandardRangeLowerBound(range_object);
    const upper = algebraicStandardRangeUpperBound(range_object);
    if (lower == null and upper == null) return null;
    if (lower) |bound| if (!algebraicNumericJsonValue(bound.value)) return null;
    if (upper) |bound| if (!algebraicNumericJsonValue(bound.value)) return null;
    return .{
        .path = entry.key_ptr.*,
        .min = if (lower) |bound| algebraicOptionalF64(bound.value) else null,
        .max = if (upper) |bound| algebraicOptionalF64(bound.value) else null,
        .inclusive_min = if (lower) |bound| bound.inclusive else true,
        .inclusive_max = if (upper) |bound| bound.inclusive else false,
    };
}

pub fn algebraicPathStandardDateRangePredicate(value: std.json.Value) ?AlgebraicPathDateRangePredicate {
    const object = switch (value) {
        .object => |object| object,
        else => return null,
    };
    if (object.get("field") != null or object.get("path") != null) {
        const path = if (object.get("path")) |path_value|
            algebraicJsonString(path_value) orelse return null
        else blk: {
            const field = algebraicJsonString(object.get("field").?) orelse return null;
            if (!std.mem.startsWith(u8, field, "/")) return null;
            break :blk field;
        };
        if (!std.mem.startsWith(u8, path, "/")) return null;
        return algebraicDateRangeFromBounds(path, object);
    }
    if (object.count() != 1) return null;
    var it = object.iterator();
    const entry = it.next() orelse return null;
    if (!std.mem.startsWith(u8, entry.key_ptr.*, "/")) return null;
    const range_object = switch (entry.value_ptr.*) {
        .object => |inner| inner,
        else => return null,
    };
    return algebraicDateRangeFromBounds(entry.key_ptr.*, range_object);
}

pub fn algebraicPathStandardTermRangePredicate(value: std.json.Value) ?AlgebraicPathTermRangePredicate {
    const object = switch (value) {
        .object => |object| object,
        else => return null,
    };
    if (object.get("field") != null or object.get("path") != null) {
        const path = if (object.get("path")) |path_value|
            algebraicJsonString(path_value) orelse return null
        else blk: {
            const field = algebraicJsonString(object.get("field").?) orelse return null;
            if (!std.mem.startsWith(u8, field, "/")) return null;
            break :blk field;
        };
        if (!std.mem.startsWith(u8, path, "/")) return null;
        return algebraicTermRangeFromBounds(path, object);
    }
    if (object.count() != 1) return null;
    var it = object.iterator();
    const entry = it.next() orelse return null;
    if (!std.mem.startsWith(u8, entry.key_ptr.*, "/")) return null;
    const range_object = switch (entry.value_ptr.*) {
        .object => |inner| inner,
        else => return null,
    };
    return algebraicTermRangeFromBounds(entry.key_ptr.*, range_object);
}

pub fn collectSingleValueTermsConstraint(
    alloc: std.mem.Allocator,
    terms: std.json.Value,
    out: *std.ArrayListUnmanaged(db_mod.aggregations.FixedConstraint),
) AlgebraicConstraintCollectError!bool {
    if (terms != .object) return false;
    if (terms.object.count() == 1) {
        var it = terms.object.iterator();
        const entry = it.next() orelse return false;
        return try collectTermsValuesConstraint(alloc, entry.key_ptr.*, entry.value_ptr.*, out);
    }
    const field = terms.object.get("path") orelse terms.object.get("field") orelse return false;
    const values = terms.object.get("values") orelse terms.object.get("terms") orelse return false;
    if (field != .string) return false;
    return try collectTermsValuesConstraint(alloc, field.string, values, out);
}

pub fn collectTermsValuesConstraint(
    alloc: std.mem.Allocator,
    field: []const u8,
    values: std.json.Value,
    out: *std.ArrayListUnmanaged(db_mod.aggregations.FixedConstraint),
) AlgebraicConstraintCollectError!bool {
    if (values != .array or values.array.items.len == 0) return false;
    if (!std.mem.startsWith(u8, field, "/")) {
        if (values.array.items.len != 1) return false;
        const value_text = try algebraicConstraintValueTextAlloc(alloc, field, values.array.items[0]);
        defer alloc.free(value_text);
        try appendAlgebraicConstraint(out, alloc, field, value_text);
        return true;
    }
    if (values.array.items.len == 1) {
        const value_text = try algebraicConstraintValueTextAlloc(alloc, field, values.array.items[0]);
        defer alloc.free(value_text);
        try appendAlgebraicConstraint(out, alloc, field, value_text);
        return true;
    }
    const typed_values = try alloc.alloc([]const u8, values.array.items.len);
    defer alloc.free(typed_values);
    var initialized: usize = 0;
    defer {
        for (typed_values[0..initialized]) |value| alloc.free(@constCast(value));
    }
    for (values.array.items, 0..) |item, i| {
        typed_values[i] = try algebraicConstraintValueTextAlloc(alloc, field, item);
        initialized += 1;
    }
    try appendAlgebraicTypedAnyConstraint(out, alloc, field, typed_values);
    return true;
}

pub fn appendAlgebraicTypedAnyConstraint(
    out: *std.ArrayListUnmanaged(db_mod.aggregations.FixedConstraint),
    alloc: std.mem.Allocator,
    field: []const u8,
    typed_values: []const []const u8,
) AlgebraicConstraintCollectError!void {
    if (typed_values.len == 0) return error.UnsupportedQueryRequest;
    if (typed_values.len == 1) {
        try appendAlgebraicConstraint(out, alloc, field, typed_values[0]);
        return;
    }
    const any_value = db_mod.algebraic.index.pathFactAnyConstraintValueAlloc(alloc, typed_values) catch return error.UnsupportedQueryRequest;
    defer alloc.free(any_value);
    try appendAlgebraicConstraint(out, alloc, field, any_value);
}

pub fn algebraicConstraintValueTextAlloc(alloc: std.mem.Allocator, field: []const u8, value: std.json.Value) AlgebraicConstraintCollectError![]u8 {
    const raw = switch (value) {
        .string => |text| try alloc.dupe(u8, text),
        .integer => |number| try std.fmt.allocPrint(alloc, "{d}", .{number}),
        .float => |number| try std.fmt.allocPrint(alloc, "{d}", .{number}),
        .bool => |flag| try alloc.dupe(u8, if (flag) "true" else "false"),
        .null => if (std.mem.startsWith(u8, field, "/")) try alloc.dupe(u8, "") else return error.UnsupportedQueryRequest,
        else => return error.UnsupportedQueryRequest,
    };
    errdefer alloc.free(raw);
    if (!std.mem.startsWith(u8, field, "/")) return raw;
    const kind = switch (value) {
        .string => "string",
        .integer, .float => "number",
        .bool => "bool",
        .null => "null",
        else => unreachable,
    };
    const typed = try db_mod.algebraic.token.canonicalTupleAlloc(alloc, &.{ kind, raw });
    alloc.free(raw);
    return typed;
}

pub fn algebraicConstraintBoolValueAlloc(alloc: std.mem.Allocator, field: []const u8, value: bool) AlgebraicConstraintCollectError![]u8 {
    const raw = if (value) "true" else "false";
    if (!std.mem.startsWith(u8, field, "/")) return try alloc.dupe(u8, raw);
    return try db_mod.algebraic.token.canonicalTupleAlloc(alloc, &.{ "bool", raw });
}

pub fn mergeDistributedTextStats(
    alloc: std.mem.Allocator,
    groups: []const []const distributed_stats_mod.TextFieldStats,
) ![]const distributed_stats_mod.TextFieldStats {
    return mergeDistributedTextStatsForRequest(alloc, groups, null);
}

pub fn mergeDistributedTextStatsForRequest(
    alloc: std.mem.Allocator,
    groups: []const []const distributed_stats_mod.TextFieldStats,
    req: ?*const db_mod.types.SearchRequest,
) ![]const distributed_stats_mod.TextFieldStats {
    if (req) |request| try checkQueryDeadline(request.*);
    var fields = std.StringHashMapUnmanaged(struct {
        doc_count: u32 = 0,
        total_field_len: u64 = 0,
        terms: std.StringHashMapUnmanaged(u32) = .{},
    }){};
    defer {
        var it = fields.iterator();
        while (it.next()) |entry| {
            // Map keys borrow the shard inputs until the owned output is
            // constructed. Only the result outlives this call.
            entry.value_ptr.terms.deinit(alloc);
        }
        fields.deinit(alloc);
    }

    for (groups) |items| {
        for (items) |item| {
            if (req) |request| try checkQueryDeadline(request.*);
            const gop = try fields.getOrPut(alloc, item.field);
            if (!gop.found_existing) gop.value_ptr.* = .{};
            gop.value_ptr.doc_count +|= item.global_doc_count;
            gop.value_ptr.total_field_len +|= item.global_total_field_len;
            for (item.term_doc_freqs, 0..) |term, i| {
                if (i % 64 == 0) if (req) |request| try checkQueryDeadline(request.*);
                const term_gop = try gop.value_ptr.terms.getOrPut(alloc, term.term);
                if (!term_gop.found_existing) term_gop.value_ptr.* = 0;
                term_gop.value_ptr.* +|= term.doc_freq;
            }
        }
    }

    const out = try alloc.alloc(distributed_stats_mod.TextFieldStats, fields.count());
    var initialized: usize = 0;
    errdefer {
        for (out[0..initialized]) |*item| item.deinit(alloc);
        if (out.len > 0) alloc.free(out);
    }
    var it = fields.iterator();
    while (it.next()) |entry| {
        if (req) |request| try checkQueryDeadline(request.*);
        const term_doc_freqs = try alloc.alloc(distributed_stats_mod.TermDocFreq, entry.value_ptr.terms.count());
        var initialized_terms: usize = 0;
        errdefer {
            for (term_doc_freqs[0..initialized_terms]) |*item| item.deinit(alloc);
            if (term_doc_freqs.len > 0) alloc.free(term_doc_freqs);
        }
        var term_it = entry.value_ptr.terms.iterator();
        while (term_it.next()) |term_entry| {
            if (initialized_terms % 64 == 0) if (req) |request| try checkQueryDeadline(request.*);
            term_doc_freqs[initialized_terms] = .{
                .term = try alloc.dupe(u8, term_entry.key_ptr.*),
                .doc_freq = term_entry.value_ptr.*,
            };
            initialized_terms += 1;
        }
        out[initialized] = .{
            .field = try alloc.dupe(u8, entry.key_ptr.*),
            .global_doc_count = entry.value_ptr.doc_count,
            .global_total_field_len = entry.value_ptr.total_field_len,
            .term_doc_freqs = term_doc_freqs,
        };
        initialized += 1;
    }
    if (req) |request| try checkQueryDeadline(request.*);
    return out;
}

pub const RemoteDocumentArtifactManifest = struct {
    const ChildRange = struct {
        range_id: []const u8 = "",
        range_kind: []const u8 = "",
        artifact_name: []const u8 = "",
        split_boundary: []const u8 = "",
        placement: []const u8 = "",
        owner_group_id: ?u64 = null,
        placement_generation: ?u64 = null,
        route_status: ?[]const u8 = null,
        split_eligible: ?bool = null,
        start_key: []const u8 = "",
        end_key_exclusive: []const u8 = "",
        last_key: []const u8 = "",
        child_count: usize = 0,
        text_bytes: ?usize = null,
    };

    document_id: []const u8,
    artifact_name: []const u8,
    artifact_id: []const u8,
    manifest_version: u64 = 0,
    generation: u64 = 0,
    source_url: []const u8 = "",
    source_fingerprint: []const u8 = "",
    content_type: []const u8 = "",
    route_type: []const u8 = "",
    unsupported_reason: ?[]const u8 = null,
    unit_count: usize = 0,
    chunk_count: usize = 0,
    quality_counts: ?db_mod.types.QualitySummary = null,
    ocr_attempted_count: usize = 0,
    ocr_selected_count: usize = 0,
    ocr_retained_embedded_count: usize = 0,
    ocr_failed_count: usize = 0,
    ocr_failed_page_numbers: []const i64 = &.{},
    ocr_failed_pages_truncated: bool = false,
    child_ranges: []const ChildRange = &.{},
    child_range_count: usize = 0,
    merge_status: []const u8 = "",
    merge_from_generation: u64 = 0,
    merge_to_generation: u64 = 0,
    merge_operation_granularity: []const u8 = "",
    merge_operation_count: usize = 0,
    last_error_code: ?[]const u8 = null,
    last_error_message: ?[]const u8 = null,
    reprocess: ?db_mod.types.DocumentArtifactReprocessStatus = null,
    manifest_json: []const u8,
    state_json: ?[]const u8 = null,
};

pub const RemoteDocumentArtifactManifests = struct {
    document_id: []const u8,
    artifacts: []const RemoteDocumentArtifactManifest,
};

pub fn remoteDocumentArtifactChildRangesAlloc(alloc: std.mem.Allocator, remote: []const RemoteDocumentArtifactManifest.ChildRange) ![]db_mod.types.DocumentArtifactChildRange {
    const child_ranges = try alloc.alloc(db_mod.types.DocumentArtifactChildRange, remote.len);
    var initialized_child_ranges: usize = 0;
    errdefer {
        for (child_ranges[0..initialized_child_ranges]) |*child_range| child_range.deinit(alloc);
        if (child_ranges.len > 0) alloc.free(child_ranges);
    }
    for (remote, child_ranges) |remote_range, *out| {
        out.* = .{
            .range_id = try alloc.dupe(u8, remote_range.range_id),
            .range_kind = try alloc.dupe(u8, remote_range.range_kind),
            .artifact_name = try alloc.dupe(u8, remote_range.artifact_name),
            .split_boundary = try alloc.dupe(u8, remote_range.split_boundary),
            .placement = try alloc.dupe(u8, remote_range.placement),
            .owner_group_id = remote_range.owner_group_id,
            .placement_generation = remote_range.placement_generation,
            .route_status = if (remote_range.route_status) |value| try alloc.dupe(u8, value) else null,
            .split_eligible = remote_range.split_eligible,
            .start_key = try alloc.dupe(u8, remote_range.start_key),
            .end_key_exclusive = try alloc.dupe(u8, remote_range.end_key_exclusive),
            .last_key = try alloc.dupe(u8, remote_range.last_key),
            .child_count = remote_range.child_count,
            .text_bytes = remote_range.text_bytes,
        };
        initialized_child_ranges += 1;
    }
    return child_ranges;
}

pub fn remoteDocumentArtifactManifestAlloc(alloc: std.mem.Allocator, remote: RemoteDocumentArtifactManifest) !db_mod.types.DocumentArtifactManifest {
    const child_ranges = try remoteDocumentArtifactChildRangesAlloc(alloc, remote.child_ranges);
    errdefer {
        for (child_ranges) |*child_range| child_range.deinit(alloc);
        if (child_ranges.len > 0) alloc.free(child_ranges);
    }

    const document_id = try alloc.dupe(u8, remote.document_id);
    errdefer alloc.free(document_id);
    const artifact_name = try alloc.dupe(u8, remote.artifact_name);
    errdefer alloc.free(artifact_name);
    const artifact_id = try alloc.dupe(u8, remote.artifact_id);
    errdefer alloc.free(artifact_id);
    const manifest_json = try alloc.dupe(u8, remote.manifest_json);
    errdefer alloc.free(manifest_json);
    const state_json = if (remote.state_json) |value| try alloc.dupe(u8, value) else null;
    errdefer if (state_json) |value| alloc.free(value);
    const source_url: []u8 = if (remote.source_url.len > 0) try alloc.dupe(u8, remote.source_url) else @constCast("");
    errdefer if (source_url.len > 0) alloc.free(source_url);
    const source_fingerprint: []u8 = if (remote.source_fingerprint.len > 0) try alloc.dupe(u8, remote.source_fingerprint) else @constCast("");
    errdefer if (source_fingerprint.len > 0) alloc.free(source_fingerprint);
    const content_type: []u8 = if (remote.content_type.len > 0) try alloc.dupe(u8, remote.content_type) else @constCast("");
    errdefer if (content_type.len > 0) alloc.free(content_type);
    const route_type: []u8 = if (remote.route_type.len > 0) try alloc.dupe(u8, remote.route_type) else @constCast("");
    errdefer if (route_type.len > 0) alloc.free(route_type);
    const unsupported_reason = if (remote.unsupported_reason) |value| try alloc.dupe(u8, value) else null;
    errdefer if (unsupported_reason) |value| alloc.free(value);
    const merge_status: []u8 = if (remote.merge_status.len > 0) try alloc.dupe(u8, remote.merge_status) else @constCast("");
    errdefer if (merge_status.len > 0) alloc.free(merge_status);
    const merge_operation_granularity: []u8 = if (remote.merge_operation_granularity.len > 0) try alloc.dupe(u8, remote.merge_operation_granularity) else @constCast("");
    errdefer if (merge_operation_granularity.len > 0) alloc.free(merge_operation_granularity);
    const last_error_code = if (remote.last_error_code) |value| try alloc.dupe(u8, value) else null;
    errdefer if (last_error_code) |value| alloc.free(value);
    const last_error_message = if (remote.last_error_message) |value| try alloc.dupe(u8, value) else null;
    errdefer if (last_error_message) |value| alloc.free(value);
    const ocr_failed_page_numbers: []i64 = if (remote.ocr_failed_page_numbers.len > 0)
        try alloc.dupe(i64, remote.ocr_failed_page_numbers)
    else
        @constCast(&.{});
    errdefer if (ocr_failed_page_numbers.len > 0) alloc.free(ocr_failed_page_numbers);

    return .{
        .document_id = document_id,
        .artifact_name = artifact_name,
        .artifact_id = artifact_id,
        .manifest_json = manifest_json,
        .state_json = state_json,
        .manifest_version = remote.manifest_version,
        .generation = remote.generation,
        .source_url = source_url,
        .source_fingerprint = source_fingerprint,
        .content_type = content_type,
        .route_type = route_type,
        .unsupported_reason = unsupported_reason,
        .unit_count = remote.unit_count,
        .chunk_count = remote.chunk_count,
        .quality_counts = remote.quality_counts,
        .ocr_attempted_count = remote.ocr_attempted_count,
        .ocr_selected_count = remote.ocr_selected_count,
        .ocr_retained_embedded_count = remote.ocr_retained_embedded_count,
        .ocr_failed_count = remote.ocr_failed_count,
        .ocr_failed_page_numbers = ocr_failed_page_numbers,
        .ocr_failed_pages_truncated = remote.ocr_failed_pages_truncated,
        .child_ranges = child_ranges,
        .child_range_count = if (remote.child_range_count > 0) remote.child_range_count else child_ranges.len,
        .merge_status = merge_status,
        .merge_from_generation = remote.merge_from_generation,
        .merge_to_generation = remote.merge_to_generation,
        .merge_operation_granularity = merge_operation_granularity,
        .merge_operation_count = remote.merge_operation_count,
        .last_error_code = last_error_code,
        .last_error_message = last_error_message,
        .reprocess = remote.reprocess,
    };
}

pub fn parseStorageKernelDocumentArtifactManifestResponse(alloc: std.mem.Allocator, body: []const u8) !db_mod.types.DocumentArtifactManifest {
    var parsed = try record_reader.parseFromSlice(RemoteDocumentArtifactManifest, alloc, body, .{});
    defer parsed.deinit();

    return try remoteDocumentArtifactManifestAlloc(alloc, parsed.value);
}

pub fn parseStorageKernelDocumentArtifactManifestsResponse(alloc: std.mem.Allocator, body: []const u8) !db_mod.types.DocumentArtifactManifestList {
    var parsed = try record_reader.parseFromSlice(RemoteDocumentArtifactManifests, alloc, body, .{});
    defer parsed.deinit();

    var artifacts = try alloc.alloc(db_mod.types.DocumentArtifactManifest, parsed.value.artifacts.len);
    errdefer alloc.free(artifacts);
    var initialized: usize = 0;
    errdefer {
        for (artifacts[0..initialized]) |*artifact| artifact.deinit(alloc);
    }
    for (parsed.value.artifacts, artifacts) |remote, *out| {
        out.* = try remoteDocumentArtifactManifestAlloc(alloc, remote);
        initialized += 1;
    }

    return .{
        .document_id = try alloc.dupe(u8, parsed.value.document_id),
        .artifacts = artifacts,
    };
}

pub fn hasPrincipalScopedValueVerification(req: db_mod.types.SearchRequest) bool {
    return req.value_search_execution.allow_scan and req.authorization_filter_query_json.len != 0 and
        (req.order_by.len != 0 or req.search_after.len != 0 or req.search_before.len != 0);
}

pub fn encodeQueryRequest(alloc: std.mem.Allocator, req: db_mod.types.SearchRequest) ![]u8 {
    return try encodeQueryRequestWithOptions(alloc, req, false, false);
}

pub fn encodeQueryRequestWithOptions(
    alloc: std.mem.Allocator,
    req: db_mod.types.SearchRequest,
    include_aggregations: bool,
    preserve_projection: bool,
) ![]u8 {
    return encodeOwnerQuery(alloc, req, include_aggregations, preserve_projection, false);
}

/// A graph owner must check access to intermediate vertices before the
/// coordinator can finish constructing the user's filter.
pub fn encodeRankedGraphRequest(a: std.mem.Allocator, req: db_mod.types.SearchRequest) ![]u8 {
    return encodeOwnerQuery(a, req, true, true, true);
}

fn encodeOwnerQuery(
    alloc: std.mem.Allocator,
    req: db_mod.types.SearchRequest,
    include_aggregations: bool,
    preserve_projection: bool,
    graph_authority: bool,
) ![]u8 {
    // Native key visibility and tie ordering are caller-owned callbacks.
    // A remote owner cannot reconstruct either from a JSON request.
    if (req.native_key_predicate != null or req.native_text_tie_rank != null or
        searchRequestHasUnserializableResolvedDocFilter(req)) return error.UnsupportedQueryRequest;
    if (req.dense != null and req.dense_queries.len > 0) return error.UnsupportedQueryRequest;
    if (req.sparse != null and req.sparse_queries.len > 0) return error.UnsupportedQueryRequest;
    // Cross-table authorization is a request-local callback and has no trusted
    // generic JSON representation. Supported graph requests execute through
    // the coordinator; unsupported authenticated modes are rejected during
    // routing. Keep this last-line guard so a future route cannot proxy them
    // without their target-table authorization policy.
    if (req.graph_queries.len > 0 and req.graph_table_read_authorizer != null)
        return error.UnsupportedQueryRequest;
    var out = std.ArrayListUnmanaged(u8).empty;
    defer out.deinit(alloc);
    try out.append(alloc, '{');
    var first = true;
    const has_named_embeddings = req.dense_queries.len > 0 or req.sparse_queries.len > 0;

    if (include_aggregations and req.aggregations_json.len != 0) {
        try appendJsonFieldName(alloc, &out, &first, "aggregations");
        try out.appendSlice(alloc, req.aggregations_json);
    }

    // This envelope describes worker retrieval, not the coordinator's final
    // projection. Deferred projection needs the complete stored document for
    // coordinator-owned expressions/rerankers even after their stages have
    // been removed from the shard request. Omitting fields is the established
    // all-fields wire representation and also works with older workers.
    // Canonical hierarchy requests require an explicit projection at both
    // ingress and storage. Their parser reconstructs deferred projection from
    // these fields, so retain them rather than emitting an invalid envelope.
    const conditional_delivery = @import("field_projection.zig").storageEligible(req) or @import("field_projection.zig").hydrationEligible(req);
    if (conditional_delivery) {
        var arena = std.heap.ArenaAllocator.init(alloc);
        defer arena.deinit();
        const a = arena.allocator();
        const projection = try record_reader.parseFromSliceLeaky(@import("field_projection.zig").Request, a, req.field_projection_json, .{});
        const selected = try @import("field_projection.zig").selection(a, projection);
        if (selected.object.count() != 0) {
            try appendJsonFieldName(alloc, &out, &first, "select");
            try out.appendSlice(alloc, try std.json.Stringify.valueAlloc(a, selected, .{}));
            try appendJsonFieldName(alloc, &out, &first, "params");
            try out.appendSlice(alloc, try std.json.Stringify.valueAlloc(a, projection.params, .{}));
        }
        if (!req.include_all_fields) {
            var plan = try @import("field_projection.zig").decode(a, req.field_projection_json);
            defer plan.deinit();
            var required: std.ArrayList([]const u8) = .empty;
            try required.appendSlice(a, req.fields);
            var it = plan.required_fields.keyIterator();
            while (it.next()) |field| {
                if (std.mem.eql(u8, field.*, "_id")) continue;
                const exists = for (required.items) |prior| {
                    if (std.mem.eql(u8, prior, field.*)) break true;
                } else false;
                if (!exists) try required.append(a, field.*);
            }
            try appendJsonFieldNames(alloc, &out, &first, "fields", required.items);
        }
        try appendJsonFieldName(alloc, &out, &first, "_projection_source_fields");
        try out.appendSlice(alloc, try std.json.Stringify.valueAlloc(a, .{ .fields = req.fields, .include_all = req.include_all_fields }, .{}));
    }
    const requires_hierarchy_fields = req.hierarchy_children != null or
        req.hierarchy_omit_implicit_source_ancestor_document or req.hierarchy_grouped_matches or req.hierarchy_group_level == .unit;
    if (!conditional_delivery and !req.include_all_fields and (preserve_projection or requires_hierarchy_fields or !(req.include_stored and req.defer_stored_projection))) {
        try appendJsonFieldNames(alloc, &out, &first, "fields", req.fields);
    }
    if (req.highlight) |highlight| {
        try appendJsonFieldName(alloc, &out, &first, "highlight");
        const encoded = try std.json.Stringify.valueAlloc(alloc, .{
            .fields = highlight.fields,
            .fragment_size = highlight.fragment_size,
            .max_fragments = highlight.max_fragments,
        }, .{});
        defer alloc.free(encoded);
        try out.appendSlice(alloc, encoded);
    }
    if (req.hierarchy_children != null or
        req.hierarchy_omit_implicit_source_ancestor_document or
        req.hierarchy_grouped_matches or
        req.hierarchy_group_level == .unit or
        req.hierarchy_include_source or
        req.hierarchy_include_unit)
    {
        try appendQueryHierarchyField(alloc, &out, &first, req);
    }
    if (!std.meta.eql(req.value_search_execution, @import("../search/value_query.zig").Policy{})) {
        try appendJsonFieldName(alloc, &out, &first, "execution");
        const policy_json = try std.json.Stringify.valueAlloc(alloc, .{ .value_verification = req.value_search_execution }, .{});
        defer alloc.free(policy_json);
        try out.appendSlice(alloc, policy_json);
    }
    if (req.limit != 10) {
        try appendJsonFieldU32(alloc, &out, &first, "limit", req.limit);
    }
    if (req.offset != 0) {
        try appendJsonFieldU32(alloc, &out, &first, "offset", req.offset);
    }
    if (req.order_by.len > 0) try appendQueryOrderByField(alloc, &out, &first, req.order_by);
    if (req.search_after.len > 0) try appendQueryCursorField(alloc, &out, &first, "search_after", req.search_after);
    if (req.search_before.len > 0) try appendQueryCursorField(alloc, &out, &first, "search_before", req.search_before);
    if (req.privacy_policy_version) |version| try appendJsonFieldString(alloc, &out, &first, "_privacy_policy_version", if (std.mem.allEqual(u8, &version, 0)) "none" else &version);
    if (req.document_authority_mode != .none) {
        try appendJsonFieldName(alloc, &out, &first, "_document_authority");
        const encoded = try std.json.Stringify.valueAlloc(alloc, .{ .mode = req.document_authority_mode, .group = req.document_authority_group, .defer_stored_projection = req.defer_stored_projection }, .{});
        defer alloc.free(encoded);
        try out.appendSlice(alloc, encoded);
    }
    if (req.index_alias_fences.len != 0) {
        try appendJsonFieldName(alloc, &out, &first, "_index_alias_fences");
        const encoded = try std.json.Stringify.valueAlloc(alloc, req.index_alias_fences, .{});
        defer alloc.free(encoded);
        try out.appendSlice(alloc, encoded);
    }
    if (req.recorded_context_audience) |audience| {
        try audience.validate();
        try appendJsonFieldName(alloc, &out, &first, db_mod.types.RecordedContextAudience.wire_field);
        const encoded = try std.json.Stringify.valueAlloc(alloc, audience, .{});
        defer alloc.free(encoded);
        try out.appendSlice(alloc, encoded);
    }
    if (req.native_query_cut) |cut| {
        try appendJsonFieldName(alloc, &out, &first, "_native_cut");
        const encoded = try std.json.Stringify.valueAlloc(alloc, cut.forDeadline(req.execution_deadline_ns), .{});
        defer alloc.free(encoded);
        try out.appendSlice(alloc, encoded);
    }
    if (req.remote_snapshot) |snapshot| try appendJsonFieldString(alloc, &out, &first, "remote_snapshot", snapshot);
    if (req.read_mode) |mode| {
        try appendJsonFieldName(alloc, &out, &first, "consistency");
        try out.append(alloc, '{');
        var inner = true;
        try appendJsonFieldString(alloc, &out, &inner, "mode", @tagName(mode));
        if (req.minimum_revision_token) |token| {
            try appendJsonFieldString(alloc, &out, &inner, "minimum_revision_token", token);
        } else if (req.minimum_revision) |minimum| {
            try appendJsonFieldU64(alloc, &out, &inner, "minimum_revision", minimum);
        } else if (req.hasDistributedFloor()) return error.InvalidQueryRequest;
        try out.append(alloc, '}');
    }
    if (req.response_live_read) try appendJsonFieldBool(alloc, &out, &first, "_response_live_read", true);
    if (req.count_only) {
        try appendJsonFieldBool(alloc, &out, &first, "count", true);
    }
    if (req.profile) {
        try appendJsonFieldBool(alloc, &out, &first, "profile", true);
    }
    if (req.search_effort) |value| {
        try appendJsonFieldF32(alloc, &out, &first, "search_effort", value);
    }
    if (req.index_name) |index_name| {
        // The public `indexes` selector does not reconstruct the legacy
        // singleton binding for every query family. Carry the exact resolved
        // identity separately; a hybrid query's primary text index may differ.
        try appendJsonFieldString(alloc, &out, &first, "_index_name", index_name);
        if (!has_named_embeddings and (req.full_text != null or req.dense != null or req.sparse != null)) {
            const index_names = [_][]const u8{index_name};
            try appendJsonFieldNames(alloc, &out, &first, "indexes", &index_names);
        }
    }
    if (req.doc_value_aggregations_json.len != 0) {
        try appendJsonFieldName(alloc, &out, &first, "_doc_value_aggregations");
        try out.appendSlice(alloc, req.doc_value_aggregations_json);
    }
    if (req.primary_text_index_name orelse if (req.full_text != null or req.filter_text != null or req.exclusion_text != null)
        req.index_name
    else
        null) |index_name|
    {
        try appendJsonFieldString(alloc, &out, &first, "_primary_text_index_name", index_name);
    }
    if (req.filter_prefix.len > 0) {
        try appendJsonFieldString(alloc, &out, &first, "filter_prefix", req.filter_prefix);
    }
    if (req.distance_over) |value| {
        try appendJsonFieldF32(alloc, &out, &first, "distance_over", value);
    }
    if (req.distance_under) |value| {
        try appendJsonFieldF32(alloc, &out, &first, "distance_under", value);
    }
    if (req.merge_config) |merge_config| {
        try appendMergeConfigField(alloc, &out, &first, merge_config);
    }
    if (req.pruner) |pruner| {
        try appendPrunerField(alloc, &out, &first, pruner);
    }
    if (req.distributed_text_stats.len > 0) {
        try appendDistributedTextStatsField(alloc, &out, &first, req.distributed_text_stats);
    }
    if (req.identity_read_generation) |generation| {
        try appendJsonFieldU64(alloc, &out, &first, "_identity_read_generation", generation);
    }
    if (req.hierarchy_parent_admitted) try appendJsonFieldBool(alloc, &out, &first, "_hierarchy_parent_admitted", true);
    if (req.hierarchy_children != null or req.defer_hierarchy_child_hydration) {
        try appendJsonFieldBool(alloc, &out, &first, "_defer_hierarchy_child_hydration", true);
    }
    if (req.resolved_doc_filter != null) {
        try db_mod.doc_filter_wire.appendSearchRequestFieldAlloc(alloc, &out, &first, req);
    }
    const native_doc_id_constraints = query_contract.nativeDocIdConstraintEnvelopeFromSearchRequest(req);
    if (native_doc_id_constraints.hasConstraints()) {
        try appendNativeDocIdConstraintsField(alloc, &out, &first, native_doc_id_constraints);
    }
    if (req.doc_filter_bindings.len > 0) {
        try appendDocFilterBindingsField(alloc, &out, &first, req.doc_filter_bindings);
    }
    if (req.fusion_union) try appendJsonFieldBool(alloc, &out, &first, "_fusion_union", true);
    if (!req.rerank_order.isDefault()) {
        const order = try req.rerank_order.writeAlloc(alloc);
        defer alloc.free(order);
        try appendJsonFieldString(alloc, &out, &first, "_rerank_order", order);
    }
    // Filters travel in their binary parsed form when the request carries
    // one for its current string, so shards never re-tokenize them.
    try appendFilterWireField(alloc, &out, &first, "_filter_predicate", "_filter_query_json", req.filter_query_json, req.parsed_filter, req.doc_filter_bindings.len > 0);
    // Exact paging can verify a principal's stored predicate on the owner.
    // Carry the policy separately so it can be evaluated before user filters.
    if ((graph_authority and req.authorization_filter_query_json.len != 0) or hasPrincipalScopedValueVerification(req)) {
        try appendJsonFieldString(alloc, &out, &first, "_authorization_filter_query_json", req.authorization_filter_query_json);
    }
    try appendFilterWireField(alloc, &out, &first, "_exclusion_predicate", "_exclusion_query_json", req.exclusion_query_json, req.parsed_exclusion, req.doc_filter_bindings.len > 0);
    if (req.require_algebraic_filter_resolution) {
        try appendJsonFieldBool(alloc, &out, &first, "_require_algebraic_filter_resolution", true);
    }
    if (req.filter_text) |filter_text| {
        try appendTextQueryField(alloc, &out, &first, "filter_query", filter_text);
    }
    if (req.exclusion_text) |exclusion_text| {
        try appendTextQueryField(alloc, &out, &first, "exclusion_query", exclusion_text);
    }
    if (req.graph_queries.len > 0) {
        try appendGraphQueriesField(
            alloc,
            &out,
            &first,
            req.graph_queries,
            req.graph_query_transport,
        );
    }
    if (req.graph_metric_queries.len > 0) {
        try appendGraphMetricQueryField(alloc, &out, &first, req.graph_metric_queries);
    }
    if (req.graph_metric_rerank) |rerank| {
        try appendGraphMetricRerankField(alloc, &out, &first, rerank);
    }
    var singleton_dense: [1]db_mod.types.NamedDenseQuery = undefined;
    const dense_queries = if (req.dense) |query| blk: {
        const index_name = req.index_name orelse return error.UnsupportedQueryRequest;
        singleton_dense[0] = .{ .name = index_name, .index_name = index_name, .query = query };
        break :blk singleton_dense[0..];
    } else req.dense_queries;
    var singleton_sparse: [1]db_mod.types.NamedSparseQuery = undefined;
    const sparse_queries = if (req.sparse) |query| blk: {
        const index_name = req.index_name orelse return error.UnsupportedQueryRequest;
        singleton_sparse[0] = .{ .name = index_name, .index_name = index_name, .query = query };
        break :blk singleton_sparse[0..];
    } else req.sparse_queries;
    if (dense_queries.len > 0 or sparse_queries.len > 0) {
        try appendEmbeddingsField(alloc, &out, &first, dense_queries, sparse_queries);
        try appendEmbeddingLimits(alloc, &out, &first, dense_queries, sparse_queries, req.limit);
        try appendIndexDistanceBounds(alloc, &out, &first, dense_queries);
    }
    if (req.graph_retrievers_json.len > 0) {
        try appendJsonFieldName(alloc, &out, &first, "_graph_retrievers");
        try out.appendSlice(alloc, req.graph_retrievers_json);
    }
    if (req.list_filters.len > 0) {
        try appendJsonFieldName(alloc, &out, &first, "_list_filters");
        try out.append(alloc, '{');
        for (req.list_filters, 0..) |filter, i| {
            if (i > 0) try out.append(alloc, ',');
            try appendJsonString(alloc, &out, filter.list);
            try out.append(alloc, ':');
            try out.appendSlice(alloc, filter.filter_query_json);
        }
        try out.append(alloc, '}');
    }
    if (req.hierarchy_children != null) {
        // Child traversal is an ordered hierarchy scan rather than a relevance
        // query. Keeping the query clause out of the internal wire request also
        // lets the public parser reject accidental mixed-mode requests.
    } else if (req.full_text_queries.len > 1 or
        (req.full_text_queries.len == 1 and !std.mem.eql(u8, req.full_text_queries[0].name, "$full_text_results")))
    {
        // Several named text lists (from `retrievers`) keep their names, which
        // fusion weights and graph references depend on.
        if (req.full_text != null) return error.UnsupportedQueryRequest;
        try appendJsonFieldName(alloc, &out, &first, "_full_text_queries");
        try out.append(alloc, '[');
        for (req.full_text_queries, 0..) |named, i| {
            if (i > 0) try out.append(alloc, ',');
            try out.appendSlice(alloc, "{\"name\":");
            try appendJsonString(alloc, &out, named.name);
            if (named.index_name.len > 0) {
                try out.appendSlice(alloc, ",\"index\":");
                try appendJsonString(alloc, &out, named.index_name);
            }
            try out.appendSlice(alloc, ",\"query\":");
            try appendTextQueryValue(alloc, &out, named.query);
            try out.append(alloc, '}');
        }
        try out.append(alloc, ']');
    } else if (req.full_text_queries.len > 0) {
        // The public selector is intentionally singular. Preserve its stable
        // result name while forwarding coordinator requests to data shards.
        if (req.full_text != null) return error.UnsupportedQueryRequest;
        try appendJsonFieldString(
            alloc,
            &out,
            &first,
            "full_text_index",
            req.full_text_queries[0].index_name,
        );
        try appendTextQueryField(
            alloc,
            &out,
            &first,
            "full_text_search",
            req.full_text_queries[0].query,
        );
    } else if (req.full_text) |full_text| {
        try appendTextQueryField(alloc, &out, &first, "full_text_search", full_text);
    } else if (req.document_authority_mode == .lookup and req.query == .match_all) {
        // Exact-ID primary hydration has no scoring relation. Encoding its
        // implicit match-all as full_text_search would normalize into an
        // explicit text query, which the primary-only lookup gate rejects.
    } else if (req.graph_metric_queries.len != 0 and req.graph_queries.len == 0 and
        req.graph_retrievers.len == 0 and req.query == .match_all)
    {
        // Metric-only requests read the published graph. Synthesizing a
        // scoring relation here makes the owner request a ranked text cut.
        // Explicit text (including match_all) is encoded by the cases above.
    } else if ((dense_queries.len > 0 or sparse_queries.len > 0) and req.query == .match_all) {
        // The storage request defaults to match-all, but a vector-only query
        // has no text retrieval component. Serializing that default would make
        // the owner parse it as an explicit full-text search and fuse arbitrary
        // document-order hits into the ranked page.
    } else {
        try appendQueryField(alloc, &out, &first, req.query, req.limit);
    }

    try out.append(alloc, '}');
    return try out.toOwnedSlice(alloc);
}

test "owner wire preserves the absence of text for a graph metric" {
    const a = std.testing.allocator;
    var req = db_mod.types.SearchRequest{
        .graph_metric_queries = &.{.{ .name = "rank", .query = .{ .index_name = "edges", .metric_name = "rank" } }},
        .query = .match_all,
        .limit = 0,
    };
    for ([_]bool{ false, true }) |explicit| {
        if (explicit) req.full_text = .{ .match_all = {} };
        const wire = try encodeStorageKernelQueryRequest(a, req);
        defer a.free(wire);
        const parsed = try std.json.parseFromSlice(std.json.Value, a, wire, .{});
        defer parsed.deinit();
        try std.testing.expectEqual(explicit, parsed.value.object.contains("full_text_search"));
        try std.testing.expect(std.mem.indexOf(u8, wire, "\"rank\"") != null);
    }
}

pub fn encodeStorageKernelQueryRequest(alloc: std.mem.Allocator, req: db_mod.types.SearchRequest) ![]u8 {
    return try encodeStorageKernelQueryRequestForExecution(alloc, req, false);
}

pub fn encodeStorageKernelQueryRequestForExecution(alloc: std.mem.Allocator, req: db_mod.types.SearchRequest, raw_search_result: bool) ![]u8 {
    // Complete physical queries also own aggregation. Raw shard calls retain
    // these search semantics and defer finalization through execution options.
    // A complete physical query also encodes the final public response. Its
    // projection cannot be omitted as it is for coordinator-owned retrieval.
    return try encodeQueryRequestWithOptions(alloc, req, true, !raw_search_result);
}

pub const StorageKernelLookupWireRequest = struct {
    privacy_policy_version: ?[64]u8 = null,
    privacy_original: bool = false,
    key: []const u8,
    cypher_prepare: bool = false,
    row_policy_principal_proof: []const u8 = "",
    row_policy_database: []const u8 = "",
    row_policy_receipt: ?struct {
        generation: u64,
        phase: @import("../system_catalog/policies.zig").Publication.Phase,
    } = null,
    fields: []const []const u8 = &.{},
    include_all_fields: bool = true,
    credential_filter_json: []const u8 = "",
    include_primary_digest: bool = false,
    include_json_null_fields: bool = false,
    restore_staging_scope: ?[32]u8 = null,
    restore_staging_plan_id: ?[16]u8 = null,
    relational_integrity_catalog: bool = false,
    relational_integrity_action: bool = false,
    relational_integrity_jobs_json: []const u8 = "",
    relational_activation_json: []const u8 = "",
    relational_index_status_json: []const u8 = "",
    group_source_query_json: []const u8 = "",
    sql_lock_query_json: []const u8 = "",
    relational_topology_json: []const u8 = "",
    /// Artifact seed view and planning (#1791). Written only when set, so
    /// ordinary lookups keep their exact wire bytes.
    artifact_view: db_mod.types.ArtifactView = .descriptive,
    seed_plan_json: []const u8 = "",

    pub fn options(self: StorageKernelLookupWireRequest) db_mod.types.LookupOptions {
        return .{
            .cypher_prepare = self.cypher_prepare,
            .privacy_policy_version = self.privacy_policy_version,
            .privacy_original = self.privacy_original,
            .row_policy_principal_proof = self.row_policy_principal_proof,
            .row_policy_database = self.row_policy_database,
            .row_policy_receipt = if (self.row_policy_receipt) |receipt| .{ .generation = receipt.generation, .phase = receipt.phase } else null,
            .fields = self.fields,
            .include_all_fields = self.include_all_fields,
            .credential_filter_json = self.credential_filter_json,
            .include_primary_digest = self.include_primary_digest,
            .include_json_null_fields = self.include_json_null_fields,
            .restore_staging_scope = self.restore_staging_scope,
            .restore_staging_plan_id = self.restore_staging_plan_id,
            .relational_integrity_catalog = self.relational_integrity_catalog,
            .relational_integrity_action = self.relational_integrity_action,
            .relational_integrity_jobs_json = self.relational_integrity_jobs_json,
            .relational_activation_json = self.relational_activation_json,
            .relational_index_status_json = self.relational_index_status_json,
            .group_source_query_json = self.group_source_query_json,
            .sql_lock_query_json = self.sql_lock_query_json,
            .relational_topology_json = self.relational_topology_json,
            .artifact_view = self.artifact_view,
            .seed_plan_json = self.seed_plan_json,
        };
    }

    pub fn jsonStringify(self: StorageKernelLookupWireRequest, stream: anytype) @TypeOf(stream.*).Error!void {
        try stream.beginObject();
        inline for (comptime std.meta.fieldNames(StorageKernelLookupWireRequest)) |reflected_name| {
            if (comptime std.mem.eql(u8, reflected_name, "credential_filter_json") or std.mem.eql(u8, reflected_name, "include_json_null_fields") or std.mem.eql(u8, reflected_name, "artifact_view") or std.mem.eql(u8, reflected_name, "seed_plan_json")) continue;
            try stream.objectField(reflected_name);
            if (comptime std.mem.eql(u8, reflected_name, "key") or std.mem.eql(u8, reflected_name, "restore_staging_scope") or std.mem.eql(u8, reflected_name, "restore_staging_plan_id")) {
                try @import("../storage/db/relational/integrity/json.zig").write(@field(self, reflected_name), stream);
            } else try stream.write(@field(self, reflected_name));
        }
        if (self.credential_filter_json.len != 0) {
            try stream.objectField("credential_filter_json");
            try stream.write(self.credential_filter_json);
        }
        if (self.include_json_null_fields) {
            try stream.objectField("include_json_null_fields");
            try stream.write(true);
        }
        if (self.artifact_view != .descriptive) {
            try stream.objectField("artifact_view");
            try stream.write(self.artifact_view);
        }
        if (self.seed_plan_json.len != 0) {
            try stream.objectField("seed_plan_json");
            try stream.write(self.seed_plan_json);
        }
        try stream.endObject();
    }
};

pub fn integrityLookupMode(opts: db_mod.types.LookupOptions) bool {
    return (opts.sql_lock_query_json.len != 0 or opts.group_source_query_json.len != 0) or opts.row_policy_receipt != null or opts.relational_integrity_catalog or opts.relational_integrity_action or opts.relational_integrity_jobs_json.len != 0 or opts.relational_index_status_json.len != 0 or opts.relational_activation_json.len != 0 or opts.relational_topology_json.len != 0;
}

test "compiled lookup wire preserves binary scope and every integrity control" {
    const alloc = std.testing.allocator;
    const scope: [32]u8 = @splat(0xff);
    const options: db_mod.types.LookupOptions = .{
        .fields = &.{"id"},
        .include_all_fields = false,
        .credential_filter_json = "{\"term\":{\"tenant\":\"sample\"}}",
        .include_primary_digest = true,
        .include_json_null_fields = true,
        .restore_staging_scope = scope,
        .restore_staging_plan_id = @splat(0xfe),
        .relational_integrity_catalog = true,
        .relational_integrity_action = true,
        .relational_integrity_jobs_json = "{\"kind\":\"references\"}",
        .relational_activation_json = "{\"mode\":\"status\"}",
        .relational_index_status_json = "{\"name\":\"by_id\",\"schema_version\":2}",
        .relational_topology_json = "{\"mode\":\"identity\"}",
        .fk_generation_source_control = true,
        .fk_generation_source_read_index_certified = true,
        .generation_handoff_install_read_index_certified = true,
        .row_policy_receipt = .{ .generation = 9, .phase = .pending_install },
        .execution_deadline_ns = 1234,
    };
    const encoded = try encodeStorageKernelLookupRequest(alloc, "\xff\x00\x80", options);
    defer alloc.free(encoded);
    try std.testing.expect(std.mem.indexOf(u8, encoded, "fk_generation_source_control") == null);
    try std.testing.expect(std.mem.indexOf(u8, encoded, "fk_generation_source_read_index_certified") == null);
    try std.testing.expect(std.mem.indexOf(u8, encoded, "generation_handoff_install_read_index_certified") == null);
    var decoded = try std.json.parseFromSlice(StorageKernelLookupWireRequest, alloc, encoded, .{});
    defer decoded.deinit();
    try std.testing.expectEqualStrings("\xff\x00\x80", decoded.value.key);
    const actual = decoded.value.options();
    try std.testing.expectEqualStrings(options.credential_filter_json, actual.credential_filter_json);
    try std.testing.expectEqualSlices(u8, &scope, &actual.restore_staging_scope.?);
    try std.testing.expectEqual(options.restore_staging_plan_id, actual.restore_staging_plan_id);
    try std.testing.expect(actual.include_primary_digest and actual.include_json_null_fields and !actual.include_all_fields);
    try std.testing.expect(actual.relational_integrity_catalog and actual.relational_integrity_action);
    try std.testing.expectEqualStrings(options.relational_integrity_jobs_json, actual.relational_integrity_jobs_json);
    try std.testing.expectEqualStrings(options.relational_activation_json, actual.relational_activation_json);
    try std.testing.expectEqualStrings(options.relational_index_status_json, actual.relational_index_status_json);
    try std.testing.expectEqualStrings(options.relational_topology_json, actual.relational_topology_json);
    try std.testing.expectEqual(@as(u64, 9), actual.row_policy_receipt.?.generation);
    try std.testing.expectEqual(@as(@import("../system_catalog/policies.zig").Publication.Phase, .pending_install), actual.row_policy_receipt.?.phase);
    try std.testing.expectEqualStrings("id", actual.fields[0]);
    try std.testing.expect(actual.execution_deadline_ns == null and actual.execution_io == null and actual.cancellation == null);
}

pub fn encodeStorageKernelLookupRequest(
    alloc: std.mem.Allocator,
    key: []const u8,
    opts: db_mod.types.LookupOptions,
) ![]u8 {
    return try std.json.Stringify.valueAlloc(alloc, StorageKernelLookupWireRequest{
        .privacy_policy_version = opts.privacy_policy_version,
        .privacy_original = opts.privacy_original,
        .key = key,
        .cypher_prepare = opts.cypher_prepare,
        .row_policy_principal_proof = opts.row_policy_principal_proof,
        .row_policy_database = opts.row_policy_database,
        .row_policy_receipt = if (opts.row_policy_receipt) |receipt| .{ .generation = receipt.generation, .phase = receipt.phase } else null,
        .fields = opts.fields,
        .include_all_fields = opts.include_all_fields,
        .credential_filter_json = opts.credential_filter_json,
        .include_primary_digest = opts.include_primary_digest,
        .include_json_null_fields = opts.include_json_null_fields,
        .restore_staging_scope = opts.restore_staging_scope,
        .restore_staging_plan_id = opts.restore_staging_plan_id,
        .relational_integrity_catalog = opts.relational_integrity_catalog,
        .relational_integrity_action = opts.relational_integrity_action,
        .relational_integrity_jobs_json = opts.relational_integrity_jobs_json,
        .relational_activation_json = opts.relational_activation_json,
        .relational_index_status_json = opts.relational_index_status_json,
        .group_source_query_json = opts.group_source_query_json,
        .sql_lock_query_json = opts.sql_lock_query_json,
        .relational_topology_json = opts.relational_topology_json,
        .artifact_view = opts.artifact_view,
        .seed_plan_json = opts.seed_plan_json,
    }, .{});
}

/// Private opt-in result inside the existing opaque owner bytes. The strict
/// request decoder rejects this selector on older providers; ordinary result
/// bytes and the fixed VersionedOwnedBytes ABI remain unchanged.
pub const StorageKernelTypedLookup = struct {
    const Wire = struct { kind: enum { typed_primary_lookup_v1 }, json: []const u8, json_null_fields: []const []const u8 };
    pub const max_document_bytes = 16 * 1024 * 1024;
    pub const max_bytes = 8 * max_document_bytes + 4096;

    fn requireMetadata(json: []const u8, fields: []const []const u8) !void {
        if (json.len > max_document_bytes or fields.len > json.len) return error.InvalidResponse;
        var total: usize = 0;
        for (fields, 0..) |field, i| {
            if (field.len == 0 or field.len > json.len -| total or !std.unicode.utf8ValidateSlice(field)) return error.InvalidResponse;
            total += field.len;
            if (i != 0 and std.mem.order(u8, fields[i - 1], field) != .lt) return error.InvalidResponse;
        }
    }

    pub fn encode(a: std.mem.Allocator, result: db_mod.types.LookupResult) ![]u8 {
        if (result.json.len > max_document_bytes) return error.InvalidResponse;
        const fields = try a.dupe([]const u8, result.json_null_fields);
        defer a.free(fields);
        @import("../storage/sort_strings.zig").sort(fields);
        try requireMetadata(result.json, fields);
        const encoded = try std.json.Stringify.valueAlloc(a, Wire{ .kind = .typed_primary_lookup_v1, .json = result.json, .json_null_fields = fields }, .{});
        errdefer a.free(encoded);
        if (encoded.len > max_bytes) return error.InvalidResponse;
        return encoded;
    }

    pub fn decode(a: std.mem.Allocator, bytes: []const u8) !db_mod.types.LookupResult {
        if (bytes.len > max_bytes) return error.InvalidResponse;
        var parsed = record_reader.parseFromSlice(Wire, a, bytes, .{}) catch |err| return if (err == error.OutOfMemory) err else error.InvalidResponse;
        defer parsed.deinit();
        try requireMetadata(parsed.value.json, parsed.value.json_null_fields);
        const flags = try db_mod.types.cloneJsonNullFields(a, parsed.value.json_null_fields);
        errdefer {
            for (flags) |field| a.free(field);
            if (flags.len != 0) a.free(flags);
        }
        return .{ .json = try a.dupe(u8, parsed.value.json), .json_null_fields = flags };
    }
};
test "compiled lookup wire preserves private Cypher admission without exposing a row" {
    const alloc = std.testing.allocator;
    const encoded = try encodeStorageKernelLookupRequest(alloc, "", .{ .cypher_prepare = true });
    defer alloc.free(encoded);
    var parsed = try std.json.parseFromSlice(StorageKernelLookupWireRequest, alloc, encoded, .{});
    defer parsed.deinit();
    try std.testing.expect(parsed.value.options().cypher_prepare);
    try std.testing.expectEqualStrings("", parsed.value.key);
    try std.testing.expect(parsed.value.options().row_policy_principal_proof.len == 0);
}

pub const StorageKernelDocumentArtifactManifestWireRequest = struct {
    doc_key: []const u8,
    artifact_name: []const u8,
};

pub const StorageKernelDocumentArtifactManifestsWireRequest = struct {
    doc_key: []const u8,
};

pub fn encodeStorageKernelDocumentArtifactManifestRequest(
    alloc: std.mem.Allocator,
    doc_key: []const u8,
    artifact_name: []const u8,
) ![]u8 {
    return try std.json.Stringify.valueAlloc(alloc, StorageKernelDocumentArtifactManifestWireRequest{
        .doc_key = doc_key,
        .artifact_name = artifact_name,
    }, .{});
}

pub fn encodeStorageKernelDocumentArtifactManifestsRequest(
    alloc: std.mem.Allocator,
    doc_key: []const u8,
) ![]u8 {
    return try std.json.Stringify.valueAlloc(alloc, StorageKernelDocumentArtifactManifestsWireRequest{
        .doc_key = doc_key,
    }, .{});
}

pub fn encodeStorageKernelDocumentArtifactManifestResponse(
    alloc: std.mem.Allocator,
    manifest: db_mod.types.DocumentArtifactManifest,
) ![]u8 {
    return try std.json.Stringify.valueAlloc(alloc, manifest, .{});
}

pub fn encodeStorageKernelDocumentArtifactManifestsResponse(
    alloc: std.mem.Allocator,
    manifests: db_mod.types.DocumentArtifactManifestList,
) ![]u8 {
    return try std.json.Stringify.valueAlloc(alloc, manifests, .{});
}

pub const StorageKernelScanWireRequest = struct {
    privacy_policy_version: ?[64]u8 = null,
    privacy_original: bool = false,
    privacy_status: bool = false,
    resume_from_key: bool = false,
    from_key: []const u8 = "",
    to_key: []const u8 = "",
    inclusive_from: bool = false,
    exclusive_to: bool = false,
    include_documents: bool = false,
    limit: u32 = 0,
    fields: []const []const u8 = &.{},
    include_all_fields: bool = true,
    filter_query_json: []const u8 = "",
    include_content_hashes: bool = false,
    relational_query_json: []const u8 = "",
    row_policy_principal_proof: []const u8 = "",
    row_policy_database: []const u8 = "",
    relational_query: ?db_mod.types.RelationalRowQuery = null,

    pub fn options(self: StorageKernelScanWireRequest) db_mod.types.ScanOptions {
        return .{
            .privacy_policy_version = self.privacy_policy_version,
            .privacy_original = self.privacy_original,
            .privacy_status = self.privacy_status,
            .resume_from_key = self.resume_from_key,
            .inclusive_from = self.inclusive_from,
            .exclusive_to = self.exclusive_to,
            .include_documents = self.include_documents,
            .limit = self.limit,
            .fields = self.fields,
            .include_all_fields = self.include_all_fields,
            .filter_query_json = self.filter_query_json,
            .include_content_hashes = self.include_content_hashes,
            .relational_query_json = self.relational_query_json,
            .row_policy_principal_proof = self.row_policy_principal_proof,
            .row_policy_database = self.row_policy_database,
            .relational_query = self.relational_query,
        };
    }

    pub fn jsonStringify(self: StorageKernelScanWireRequest, stream: anytype) @TypeOf(stream.*).Error!void {
        try stream.beginObject();
        inline for (comptime std.meta.fieldNames(StorageKernelScanWireRequest)) |reflected_name| {
            try stream.objectField(reflected_name);
            if (comptime std.mem.eql(u8, reflected_name, "from_key") or std.mem.eql(u8, reflected_name, "to_key")) {
                try @import("../storage/db/relational/integrity/json.zig").write(@field(self, reflected_name), stream);
            } else try stream.write(@field(self, reflected_name));
        }
        try stream.endObject();
    }
};

pub fn encodeStorageKernelScanRequest(
    alloc: std.mem.Allocator,
    from_key: []const u8,
    to_key: []const u8,
    opts: db_mod.types.ScanOptions,
) ![]u8 {
    return try std.json.Stringify.valueAlloc(alloc, StorageKernelScanWireRequest{
        .privacy_policy_version = opts.privacy_policy_version,
        .privacy_original = opts.privacy_original,
        .privacy_status = opts.privacy_status,
        .resume_from_key = opts.resume_from_key,
        .from_key = from_key,
        .to_key = to_key,
        .inclusive_from = opts.inclusive_from,
        .exclusive_to = opts.exclusive_to,
        .include_documents = opts.include_documents,
        .limit = opts.limit,
        .fields = opts.fields,
        .include_all_fields = opts.include_all_fields,
        .filter_query_json = opts.filter_query_json,
        .include_content_hashes = opts.include_content_hashes,
        .relational_query_json = opts.relational_query_json,
        .row_policy_principal_proof = opts.row_policy_principal_proof,
        .row_policy_database = opts.row_policy_database,
        .relational_query = opts.relational_query,
    }, .{});
}

pub fn encodeStorageKernelScanNdjson(
    alloc: std.mem.Allocator,
    result: db_mod.types.ScanResult,
    include_documents: bool,
) ![]u8 {
    var out = std.ArrayListUnmanaged(u8).empty;
    defer out.deinit(alloc);
    for (result.hashes, 0..) |entry, i| {
        const json = if (include_documents) result.documents[i].json else null;
        if (entry.relational_schema_version) |version| {
            try appendRelationalScanLine(alloc, &out, .{ .id = entry.id, .hash = entry.hash, .document_json = json, .content_hash = entry.content_hash, .relational_schema_version = version, .relational_cursor = entry.relational_cursor, .json_null_fields = entry.json_null_fields }, version);
        } else try appendScanLine(alloc, &out, entry.id, json, entry.content_hash);
    }
    return try out.toOwnedSlice(alloc);
}

test "compiled typed scan preserves filter projection and versioned row envelope" {
    const alloc = std.testing.allocator;
    const query = "{\"schema_version\":7,\"fields\":[\"count\"]}";
    const filter = "{\"term\":\"tenant-a\"}";
    const encoded = try encodeStorageKernelScanRequest(alloc, "\x80", "\xff", .{ .relational_query_json = query, .filter_query_json = filter, .include_documents = true, .include_all_fields = false, .fields = &.{"count"}, .limit = 12 });
    defer alloc.free(encoded);
    var decoded = try std.json.parseFromSlice(StorageKernelScanWireRequest, alloc, encoded, .{});
    defer decoded.deinit();
    try std.testing.expectEqualStrings("\x80", decoded.value.from_key);
    try std.testing.expectEqualStrings("\xff", decoded.value.to_key);
    try std.testing.expectEqualStrings(query, decoded.value.options().relational_query_json);
    try std.testing.expectEqualStrings(filter, decoded.value.options().filter_query_json);
    try std.testing.expectEqualStrings("count", decoded.value.options().fields[0]);
    try std.testing.expect(!decoded.value.options().include_all_fields);
    const row = "{\"count\":9007199254740993}";
    var hashes = [_]db_mod.types.ScanHash{.{ .id = @constCast("doc:a"), .hash = 9007199254740993, .relational_schema_version = 7 }};
    var documents = [_]db_mod.types.ScanDocument{.{ .id = @constCast("doc:a"), .json = @constCast(row) }};
    const buffered = try encodeStorageKernelScanNdjson(alloc, .{ .hashes = &hashes, .documents = &documents }, true);
    defer alloc.free(buffered);
    var streamed: std.ArrayListUnmanaged(u8) = .empty;
    defer streamed.deinit(alloc);
    try appendRelationalScanLine(alloc, &streamed, .{ .id = "doc:a", .hash = hashes[0].hash, .document_json = row, .relational_schema_version = 7 }, 7);
    try std.testing.expectEqualStrings(buffered, streamed.items);
    try std.testing.expectEqualStrings("{\"_id\":\"doc:a\",\"version\":\"9007199254740993\",\"schema_version\":7,\"row\":{\"count\":9007199254740993}}\n", buffered);
}

pub const StorageKernelDynamicFieldObservationWireRequest = struct {
    index_name: ?[]const u8 = null,
    fields: []const []const u8 = &.{},
    coverage_read_mode: dynamic_field_capability.CoverageReadMode = .cached_only,
};

pub fn encodeStorageKernelDynamicFieldObservationRequest(
    alloc: std.mem.Allocator,
    observation: DynamicFieldObservationQuery,
) ![]u8 {
    return try std.json.Stringify.valueAlloc(alloc, StorageKernelDynamicFieldObservationWireRequest{
        .index_name = observation.index_name,
        .fields = observation.fields,
        .coverage_read_mode = observation.coverage_read_mode,
    }, .{});
}

pub fn encodeStorageKernelPreflightRequest(
    alloc: std.mem.Allocator,
    req: db_mod.types.SearchRequest,
    max_work: u32,
) ![]u8 {
    const query_json = try encodeQueryRequest(alloc, req);
    defer alloc.free(query_json);
    return try std.json.Stringify.valueAlloc(alloc, StorageKernelPreflightWireRequest{
        .query_json = query_json,
        .max_work = max_work,
    }, .{});
}

pub fn parseStorageKernelPreflightSummary(
    alloc: std.mem.Allocator,
    response_json: []const u8,
) !db_mod.RuntimePreflightSummary {
    var parsed = try record_reader.parseFromSlice(
        db_mod.RuntimePreflightSummary,
        alloc,
        response_json,
        .{ .allocate = .alloc_always },
    );
    defer parsed.deinit();
    return try cloneRuntimePreflightSummary(alloc, parsed.value);
}

pub fn appendGraphQueriesField(
    alloc: std.mem.Allocator,
    out: *std.ArrayListUnmanaged(u8),
    first: *bool,
    graph_queries: []const db_mod.types.NamedGraphQuery,
    graph_query_transport: ?db_mod.types.GraphQueryTransport,
) !void {
    if (graph_queries.len == 0) return;
    const transport = graph_query_transport orelse return error.UnsupportedQueryRequest;
    if (!transport.matchesOperations(graph_queries) or
        transport.operations_json.len < 2 or
        transport.operations_json[0] != '{' or
        transport.operations_json[transport.operations_json.len - 1] != '}')
        return error.UnsupportedQueryRequest;
    try appendJsonFieldName(alloc, out, first, "graph_queries");
    try out.appendSlice(alloc, transport.operations_json);
}

pub fn appendQueryHierarchyField(
    alloc: std.mem.Allocator,
    out: *std.ArrayListUnmanaged(u8),
    first: *bool,
    req: db_mod.types.SearchRequest,
) !void {
    try appendJsonFieldName(alloc, out, first, "hierarchy");
    try out.append(alloc, '{');
    if (req.hierarchy_children) |children| {
        try out.appendSlice(alloc, "\"children\":{\"parent\":{\"level\":\"source\",");
        if (children.parent_ids.len != 0) {
            try out.appendSlice(alloc, "\"ids\":");
            const ids_json = try std.json.Stringify.valueAlloc(alloc, children.parent_ids, .{});
            defer alloc.free(ids_json);
            try out.appendSlice(alloc, ids_json);
        } else {
            try out.appendSlice(alloc, "\"id\":");
            try appendJsonString(alloc, out, children.parent_id);
        }
        if (children.artifact_name) |name| {
            try out.appendSlice(alloc, "},\"level\":\"member\",\"artifact\":");
            try appendJsonString(alloc, out, name);
            if (children.literal_hint) |hint| {
                try out.appendSlice(alloc, ",\"literal_hint\":");
                const encoded = try std.json.Stringify.valueAlloc(alloc, hint, .{});
                defer alloc.free(encoded);
                try out.appendSlice(alloc, encoded);
            }
            try out.append(alloc, '}');
        } else if (children.unit_artifact_name) |name| {
            try out.appendSlice(alloc, "},\"level\":\"unit\",\"artifact\":");
            try appendJsonString(alloc, out, name);
            try out.append(alloc, '}');
        } else try out.appendSlice(alloc, "},\"level\":\"unit\"}");
    } else {
        // `group_by` is its own opt-in control (grouped matches, or explicit
        // unit-level grouping); `ancestors` (hydrating a chunk hit's source/
        // unit document, independent of any grouping) is a second, separate
        // opt-in. Only emit each clause when the caller actually asked for
        // it - unconditionally writing `group_by` here previously forced a
        // stray `"group_by":{"level":"source"}` onto every ancestors-only
        // request once this function started being called for that case
        // too, which flips the reparsed request's return_mode from member to
        // parent on the internal wire hop (issue #930).
        const needs_group_by = req.hierarchy_omit_implicit_source_ancestor_document or req.hierarchy_grouped_matches or req.hierarchy_group_level == .unit;
        var wrote_group_by = false;
        if (needs_group_by) {
            try out.appendSlice(alloc, "\"group_by\":{\"level\":");
            try appendJsonString(alloc, out, @tagName(req.hierarchy_group_level));
            if (req.hierarchy_grouped_matches) {
                try out.appendSlice(alloc, ",\"matches\":{");
                try out.appendSlice(alloc, "\"limit\":");
                try out.print(alloc, "{d}", .{req.max_chunks_per_parent});
                try out.appendSlice(alloc, ",\"fields\":");
                try appendJsonStringArray(alloc, out, req.hierarchy_match_fields);
                try out.append(alloc, '}');
            }
            try out.append(alloc, '}');
            wrote_group_by = true;
        }
        if (req.hierarchy_include_source or req.hierarchy_include_unit) {
            if (wrote_group_by) try out.append(alloc, ',');
            try out.appendSlice(alloc, "\"ancestors\":{");
            var first_ancestor = true;
            if (req.hierarchy_include_source) {
                try out.appendSlice(alloc, "\"source\":{\"fields\":");
                try appendJsonStringArray(alloc, out, req.hierarchy_source_fields);
                try out.append(alloc, '}');
                first_ancestor = false;
            }
            if (req.hierarchy_include_unit) {
                if (!first_ancestor) try out.append(alloc, ',');
                try out.appendSlice(alloc, "\"unit\":{\"fields\":");
                try appendJsonStringArray(alloc, out, req.hierarchy_unit_fields);
                try out.append(alloc, '}');
            }
            try out.append(alloc, '}');
        }
    }
    try out.append(alloc, '}');
}

pub fn appendQueryOrderByField(
    alloc: std.mem.Allocator,
    out: *std.ArrayListUnmanaged(u8),
    first: *bool,
    order_by: []const db_mod.types.SortField,
) !void {
    try appendJsonFieldName(alloc, out, first, "order_by");
    try out.append(alloc, '[');
    for (order_by, 0..) |field, i| {
        if (i > 0) try out.append(alloc, ',');
        try out.appendSlice(alloc, "{\"field\":");
        try appendJsonString(alloc, out, field.field);
        if (field.desc) try out.appendSlice(alloc, ",\"desc\":true");
        try out.append(alloc, '}');
    }
    try out.append(alloc, ']');
}

pub fn appendQueryCursorField(
    alloc: std.mem.Allocator,
    out: *std.ArrayListUnmanaged(u8),
    first: *bool,
    name: []const u8,
    values: []const std.json.Value,
) !void {
    try appendJsonFieldName(alloc, out, first, name);
    try out.append(alloc, '[');
    for (values, 0..) |value, i| {
        if (i > 0) try out.append(alloc, ',');
        const encoded = try std.json.Stringify.valueAlloc(alloc, value, .{});
        defer alloc.free(encoded);
        try out.appendSlice(alloc, encoded);
    }
    try out.append(alloc, ']');
}

pub fn appendDocFilterBindingsField(
    alloc: std.mem.Allocator,
    out: *std.ArrayListUnmanaged(u8),
    first: *bool,
    bindings: []const db_mod.types.NamedDocFilterBinding,
) !void {
    if (bindings.len == 0) return;

    var seen = std.StringHashMap(void).init(alloc);
    defer seen.deinit();
    const binding_count = std.math.cast(u32, bindings.len) orelse {
        return error.InvalidQueryRequest;
    };
    try seen.ensureTotalCapacity(binding_count);

    try appendJsonFieldName(alloc, out, first, "with");
    try out.append(alloc, '{');
    for (bindings, 0..) |binding, index| {
        if (binding.name.len == 0 or binding.filter_query_json.len == 0) {
            return error.InvalidQueryRequest;
        }
        const normalized_filter = std.mem.trim(
            u8,
            binding.filter_query_json,
            &std.ascii.whitespace,
        );
        if (normalized_filter.len < 2 or
            normalized_filter[0] != '{' or
            normalized_filter[normalized_filter.len - 1] != '}' or
            !(try std.json.validate(alloc, normalized_filter)))
        {
            return error.InvalidQueryRequest;
        }
        const entry = try seen.getOrPut(binding.name);
        if (entry.found_existing) return error.InvalidQueryRequest;

        if (index > 0) try out.append(alloc, ',');
        try appendJsonString(alloc, out, binding.name);
        try out.append(alloc, ':');
        try out.appendSlice(alloc, normalized_filter);
    }
    try out.append(alloc, '}');
}

pub fn appendNativeDocIdConstraintsField(
    alloc: std.mem.Allocator,
    out: *std.ArrayListUnmanaged(u8),
    first: *bool,
    constraints: query_contract.NativeDocIdConstraintEnvelope,
) !void {
    const encoded = try query_contract.encodeNativeDocIdConstraintEnvelopeAlloc(alloc, constraints);
    defer alloc.free(encoded);
    try appendJsonFieldName(alloc, out, first, "native_doc_id_constraints");
    try out.appendSlice(alloc, encoded);
}

pub fn appendDistributedTextStatsField(
    alloc: std.mem.Allocator,
    out: *std.ArrayListUnmanaged(u8),
    first: *bool,
    items: []const distributed_stats_mod.TextFieldStats,
) !void {
    try appendJsonFieldName(alloc, out, first, "_distributed_text_stats");
    try out.append(alloc, '[');
    for (items, 0..) |item, i| {
        if (i > 0) try out.append(alloc, ',');
        try out.append(alloc, '{');
        var field_first = true;
        try appendJsonFieldString(alloc, out, &field_first, "field", item.field);
        try appendJsonFieldU32(alloc, out, &field_first, "global_doc_count", item.global_doc_count);
        try appendJsonFieldU64(alloc, out, &field_first, "global_total_field_len", item.global_total_field_len);
        try appendJsonFieldName(alloc, out, &field_first, "term_doc_freqs");
        try out.append(alloc, '[');
        for (item.term_doc_freqs, 0..) |term, term_idx| {
            if (term_idx > 0) try out.append(alloc, ',');
            try out.append(alloc, '{');
            var term_first = true;
            try appendJsonFieldString(alloc, out, &term_first, "term", term.term);
            try appendJsonFieldU32(alloc, out, &term_first, "doc_freq", term.doc_freq);
            try out.append(alloc, '}');
        }
        try out.appendSlice(alloc, "]}");
    }
    try out.append(alloc, ']');
}

pub fn appendMergeConfigField(
    alloc: std.mem.Allocator,
    out: *std.ArrayListUnmanaged(u8),
    first: *bool,
    merge_config: db_mod.types.MergeConfig,
) !void {
    try appendJsonFieldName(alloc, out, first, "merge_config");
    try out.append(alloc, '{');
    var merge_first = true;
    try appendJsonFieldString(alloc, out, &merge_first, "strategy", switch (merge_config.strategy) {
        .rrf => "rrf",
        .rsf => "rsf",
    });
    if (merge_config.rank_constant != 60.0) {
        try appendJsonFieldF64(alloc, out, &merge_first, "rank_constant", merge_config.rank_constant);
    }
    if (merge_config.window_size != 0) {
        try appendJsonFieldU32(alloc, out, &merge_first, "window_size", merge_config.window_size);
    }
    if (merge_config.weights.len > 0) {
        try appendJsonFieldName(alloc, out, &merge_first, "weights");
        try out.append(alloc, '{');
        for (merge_config.weights, 0..) |weight, i| {
            if (i > 0) try out.append(alloc, ',');
            try appendJsonString(alloc, out, weight.name);
            try out.append(alloc, ':');
            var weight_buf: [32]u8 = undefined;
            const rendered = try std.fmt.bufPrint(&weight_buf, "{d}", .{weight.weight});
            try out.appendSlice(alloc, rendered);
        }
        try out.append(alloc, '}');
    }
    try out.append(alloc, '}');
}

pub fn appendPrunerField(
    alloc: std.mem.Allocator,
    out: *std.ArrayListUnmanaged(u8),
    first: *bool,
    pruner: @import("../search/fusion.zig").Pruner,
) !void {
    try appendJsonFieldName(alloc, out, first, "pruner");
    try out.append(alloc, '{');
    var pruner_first = true;
    if (pruner.min_score_ratio > 0) {
        try appendJsonFieldF64(alloc, out, &pruner_first, "min_score_ratio", pruner.min_score_ratio);
    }
    if (pruner.max_score_gap_percent > 0) {
        try appendJsonFieldF64(alloc, out, &pruner_first, "max_score_gap_percent", pruner.max_score_gap_percent);
    }
    if (pruner.min_absolute_score > 0) {
        try appendJsonFieldF64(alloc, out, &pruner_first, "min_absolute_score", pruner.min_absolute_score);
    }
    if (pruner.require_multi_index) {
        try appendJsonFieldBool(alloc, out, &pruner_first, "require_multi_index", true);
    }
    if (pruner.std_dev_threshold > 0) {
        try appendJsonFieldF64(alloc, out, &pruner_first, "std_dev_threshold", pruner.std_dev_threshold);
    }
    try out.append(alloc, '}');
}

// The generated request decoder rejects unknown fields on older workers.
// Emit the extension only when needed so unbounded requests stay compatible.
fn appendIndexDistanceBounds(
    alloc: std.mem.Allocator,
    out: *std.ArrayListUnmanaged(u8),
    first: *bool,
    queries: []const db_mod.types.NamedDenseQuery,
) !void {
    var first_index = true;
    for (queries) |named| {
        const q = named.query;
        if (q.min_distance == null and q.max_distance == null) continue;
        if (first_index) {
            try appendJsonFieldName(alloc, out, first, "index_distance_bounds");
            try out.append(alloc, '{');
        }
        try appendJsonFieldName(alloc, out, &first_index, named.index_name);
        try out.append(alloc, '{');
        var first_bound = true;
        if (q.min_distance) |v| try appendJsonFieldF32(alloc, out, &first_bound, "min_distance", v);
        if (q.max_distance) |v| try appendJsonFieldF32(alloc, out, &first_bound, "max_distance", v);
        try out.append(alloc, '}');
    }
    if (!first_index) try out.append(alloc, '}');
}

/// Candidate budgets belong to each named vector query, independently of the
/// response limit. Public dense arrays cannot carry k, so keep these in the
/// internal envelope rather than flattening them into one ABI scalar.
fn appendEmbeddingLimits(
    alloc: std.mem.Allocator,
    out: *std.ArrayListUnmanaged(u8),
    first: *bool,
    dense_queries: []const db_mod.types.NamedDenseQuery,
    sparse_queries: []const db_mod.types.NamedSparseQuery,
    default_k: u32,
) !void {
    var overrides: usize = 0;
    inline for (.{ dense_queries, sparse_queries }) |queries| {
        for (queries) |named| {
            if (named.query.k != default_k) overrides += 1;
        }
    }
    // Ordinary queries use the result limit already; avoid adding an internal
    // extension (and its parsing work) when the public envelope is lossless.
    if (overrides == 0) return;
    try appendJsonFieldName(alloc, out, first, "_embedding_limits");
    try out.append(alloc, '{');
    var first_limit = true;
    inline for (.{ dense_queries, sparse_queries }) |queries| {
        for (queries) |named| {
            if (named.query.k != default_k)
                try appendJsonFieldU32(alloc, out, &first_limit, named.index_name, named.query.k);
        }
    }
    try out.append(alloc, '}');
}

pub fn appendEmbeddingsField(
    alloc: std.mem.Allocator,
    out: *std.ArrayListUnmanaged(u8),
    first: *bool,
    dense_queries: []const db_mod.types.NamedDenseQuery,
    sparse_queries: []const db_mod.types.NamedSparseQuery,
) !void {
    try appendJsonFieldName(alloc, out, first, "embeddings");
    try out.append(alloc, '{');
    var entry_index: usize = 0;
    for (dense_queries) |dense_query| {
        if (entry_index > 0) try out.append(alloc, ',');
        try appendJsonString(alloc, out, dense_query.index_name);
        try out.appendSlice(alloc, ":[");
        for (dense_query.query.vector, 0..) |value, lane| {
            if (lane > 0) try out.append(alloc, ',');
            try out.print(alloc, "{d}", .{value});
        }
        try out.append(alloc, ']');
        entry_index += 1;
    }
    for (sparse_queries) |sparse_query| {
        if (entry_index > 0) try out.append(alloc, ',');
        try appendJsonString(alloc, out, sparse_query.index_name);
        try out.appendSlice(alloc, ":{\"indices\":[");
        for (sparse_query.query.indices, 0..) |value, lane| {
            if (lane > 0) try out.append(alloc, ',');
            try out.print(alloc, "{d}", .{value});
        }
        try out.appendSlice(alloc, "],\"values\":[");
        for (sparse_query.query.values, 0..) |value, lane| {
            if (lane > 0) try out.append(alloc, ',');
            try out.print(alloc, "{d}", .{value});
        }
        try out.appendSlice(alloc, "]}");
        entry_index += 1;
    }
    try out.append(alloc, '}');
}

pub fn appendQueryField(
    alloc: std.mem.Allocator,
    out: *std.ArrayListUnmanaged(u8),
    first: *bool,
    query: db_mod.types.Query,
    default_k: u32,
) !void {
    try appendJsonFieldName(alloc, out, first, "full_text_search");
    switch (query) {
        .dense_knn => |dense| {
            try out.appendSlice(alloc, "{\"dense_knn\":{\"vector\":[");
            for (dense.vector, 0..) |value, i| {
                if (i > 0) try out.append(alloc, ',');
                try out.print(alloc, "{d}", .{value});
            }
            try out.appendSlice(alloc, "],\"k\":");
            try out.print(alloc, "{d}", .{if (dense.k == 0) default_k else dense.k});
            try out.appendSlice(alloc, "}}");
        },
        .sparse_knn => |sparse| {
            try out.appendSlice(alloc, "{\"sparse_knn\":{\"indices\":[");
            for (sparse.indices, 0..) |value, i| {
                if (i > 0) try out.append(alloc, ',');
                try out.print(alloc, "{d}", .{value});
            }
            try out.appendSlice(alloc, "],\"values\":[");
            for (sparse.values, 0..) |value, i| {
                if (i > 0) try out.append(alloc, ',');
                try out.print(alloc, "{d}", .{value});
            }
            try out.appendSlice(alloc, "],\"k\":");
            try out.print(alloc, "{d}", .{if (sparse.k == 0) default_k else sparse.k});
            try out.appendSlice(alloc, "}}");
        },
        .graph => return error.UnsupportedQueryRequest,
        else => try appendTextQueryValue(
            alloc,
            out,
            try borrowedTextQueryFromQuery(query),
        ),
    }
}

pub fn borrowedTextQueryFromQuery(
    query: db_mod.types.Query,
) !db_mod.types.TextQuery {
    return switch (query) {
        .match_none => .{ .match_none = {} },
        .match_all => .{ .match_all = {} },
        .phrase => |value| .{ .phrase = .{
            .field = value.field,
            .terms = value.terms,
            .max_edits = value.max_edits,
            .auto_fuzzy = value.auto_fuzzy,
            .boost = value.boost,
        } },
        .multi_phrase => |value| .{ .multi_phrase = .{
            .field = value.field,
            .terms = value.terms,
            .max_edits = value.max_edits,
            .auto_fuzzy = value.auto_fuzzy,
            .boost = value.boost,
        } },
        .term => |value| .{ .term = .{
            .field = value.field,
            .term = value.term,
            .boost = value.boost,
        } },
        .match => |value| .{ .match = .{
            .field = value.field,
            .text = value.text,
            .analyzer = value.analyzer,
            .boost = value.boost,
        } },
        .match_phrase => |value| .{ .match_phrase = .{
            .field = value.field,
            .text = value.text,
            .analyzer = value.analyzer,
            .max_edits = value.max_edits,
            .auto_fuzzy = value.auto_fuzzy,
            .boost = value.boost,
        } },
        .fuzzy => |value| .{ .fuzzy = .{
            .field = value.field,
            .term = value.term,
            .max_edits = value.max_edits,
            .prefix_len = value.prefix_len,
            .auto_fuzzy = value.auto_fuzzy,
            .boost = value.boost,
        } },
        .numeric_range => |value| .{ .numeric_range = .{
            .field = value.field,
            .min = value.min,
            .max = value.max,
            .inclusive_min = value.inclusive_min,
            .inclusive_max = value.inclusive_max,
            .boost = value.boost,
        } },
        .date_range => |value| .{ .date_range = .{
            .field = value.field,
            .start_ns = value.start_ns,
            .end_ns = value.end_ns,
            .inclusive_start = value.inclusive_start,
            .inclusive_end = value.inclusive_end,
            .boost = value.boost,
        } },
        .doc_id => |value| .{ .doc_id = .{
            .ids = value.ids,
            .boost = value.boost,
        } },
        .bool_field => |value| .{ .bool_field = .{
            .field = value.field,
            .value = value.value,
            .boost = value.boost,
        } },
        .geo_distance => |value| .{ .geo_distance = .{
            .field = value.field,
            .lon = value.lon,
            .lat = value.lat,
            .radius_meters = value.radius_meters,
            .boost = value.boost,
        } },
        .geo_bbox => |value| .{ .geo_bbox = .{
            .field = value.field,
            .min_lat = value.min_lat,
            .min_lon = value.min_lon,
            .max_lat = value.max_lat,
            .max_lon = value.max_lon,
            .boost = value.boost,
        } },
        .prefix => |value| .{ .prefix = .{
            .field = value.field,
            .prefix = value.prefix,
            .boost = value.boost,
        } },
        .wildcard => |value| .{ .wildcard = .{
            .field = value.field,
            .pattern = value.pattern,
            .boost = value.boost,
        } },
        .regexp => |value| .{ .regexp = .{
            .field = value.field,
            .pattern = value.pattern,
            .boost = value.boost,
        } },
        .term_range => |value| .{ .term_range = .{
            .field = value.field,
            .min = value.min,
            .max = value.max,
            .inclusive_min = value.inclusive_min,
            .inclusive_max = value.inclusive_max,
            .boost = value.boost,
        } },
        .ip_range => |value| .{ .ip_range = .{
            .field = value.field,
            .cidr = value.cidr,
            .boost = value.boost,
        } },
        .geo_shape => |value| .{ .geo_shape = .{
            .field = value.field,
            .relation = value.relation,
            .polygons = value.polygons,
            .boost = value.boost,
        } },
        .dense_knn, .sparse_knn, .graph => error.UnsupportedQueryRequest,
    };
}

pub fn appendTextQueryField(
    alloc: std.mem.Allocator,
    out: *std.ArrayListUnmanaged(u8),
    first: *bool,
    name: []const u8,
    query: db_mod.types.TextQuery,
) !void {
    try appendJsonFieldName(alloc, out, first, name);
    try appendTextQueryValue(alloc, out, query);
}

pub fn appendTextQueryValue(
    alloc: std.mem.Allocator,
    out: *std.ArrayListUnmanaged(u8),
    query: db_mod.types.TextQuery,
) !void {
    switch (query) {
        .match_all => try out.appendSlice(alloc, "{\"match_all\":{}}"),
        .value => |v| {
            try out.appendSlice(alloc, "{");
            try appendJsonString(alloc, out, @tagName(v.kind));
            try out.appendSlice(alloc, ":");
            try appendJsonString(alloc, out, v.text);
            try out.appendSlice(alloc, ",\"field\":");
            try appendJsonString(alloc, out, v.field);
            try out.appendSlice(alloc, if (v.case_sensitive) ",\"case_sensitive\":true" else ",\"case_sensitive\":false");
            try appendTextQueryBoost(alloc, out, v.boost);
            try out.appendSlice(alloc, "}");
        },
        .autocomplete => |v| {
            try out.appendSlice(alloc, "{\"autocomplete\":");
            try appendJsonString(alloc, out, v.text);
            try out.appendSlice(alloc, ",\"field\":");
            try appendJsonString(alloc, out, v.field);
            try appendTextQueryBoost(alloc, out, v.boost);
            try out.appendSlice(alloc, "}");
        },
        .match_none => try out.appendSlice(alloc, "{\"match_none\":{}}"),
        .phrase => |phrase| try appendPhraseTextQueryValue(alloc, out, phrase),
        .multi_phrase => |phrase| try appendMultiPhraseTextQueryValue(alloc, out, phrase),
        .term => |term| {
            try out.appendSlice(alloc, "{\"term\":");
            try appendJsonString(alloc, out, term.term);
            try out.appendSlice(alloc, ",\"field\":");
            try appendJsonString(alloc, out, term.field);
            try appendTextQueryBoost(alloc, out, term.boost);
            try out.append(alloc, '}');
        },
        .match => |match| {
            try out.appendSlice(alloc, "{\"match\":");
            try appendJsonString(alloc, out, match.text);
            try out.appendSlice(alloc, ",\"field\":");
            try appendJsonString(alloc, out, match.field);
            if (match.analyzer) |analyzer| {
                try out.appendSlice(alloc, ",\"analyzer\":");
                try appendJsonString(alloc, out, analyzer);
            }
            try appendTextQueryBoost(alloc, out, match.boost);
            try out.append(alloc, '}');
        },
        .multi_match_bool_prefix => |multi_match| {
            if (!std.math.isFinite(multi_match.boost)) {
                return error.InvalidQueryRequest;
            }
            try out.appendSlice(alloc, "{\"multi_match\":{\"query\":");
            try appendJsonString(alloc, out, multi_match.query);
            try out.appendSlice(alloc, ",\"type\":\"bool_prefix\",\"fields\":[");
            for (multi_match.fields, 0..) |field, i| {
                if (i > 0) try out.append(alloc, ',');
                if (!std.math.isFinite(field.boost) or field.boost <= 0) {
                    return error.InvalidQueryRequest;
                }
                if (field.boost == 1.0) {
                    try appendJsonString(alloc, out, field.field);
                } else {
                    const boosted_field = try std.fmt.allocPrint(alloc, "{s}^{d}", .{ field.field, field.boost });
                    defer alloc.free(boosted_field);
                    try appendJsonString(alloc, out, boosted_field);
                }
            }
            try out.append(alloc, ']');
            try appendTextQueryBoost(alloc, out, multi_match.boost);
            try out.appendSlice(alloc, "}}");
        },
        .match_phrase => |phrase| {
            try out.appendSlice(alloc, "{\"match_phrase\":");
            try appendJsonString(alloc, out, phrase.text);
            try out.appendSlice(alloc, ",\"field\":");
            try appendJsonString(alloc, out, phrase.field);
            if (phrase.analyzer) |analyzer| {
                try out.appendSlice(alloc, ",\"analyzer\":");
                try appendJsonString(alloc, out, analyzer);
            }
            if (phrase.auto_fuzzy) {
                try out.appendSlice(alloc, ",\"fuzziness\":\"auto\"");
            } else if (phrase.max_edits > 0) {
                try out.appendSlice(alloc, ",\"fuzziness\":");
                try out.print(alloc, "{d}", .{phrase.max_edits});
            }
            try appendTextQueryBoost(alloc, out, phrase.boost);
            try out.append(alloc, '}');
        },
        .fuzzy => |fuzzy| {
            try out.appendSlice(alloc, "{\"term\":");
            try appendJsonString(alloc, out, fuzzy.term);
            try out.appendSlice(alloc, ",\"field\":");
            try appendJsonString(alloc, out, fuzzy.field);
            if (fuzzy.prefix_len > 0) {
                try out.appendSlice(alloc, ",\"prefix_length\":");
                try out.print(alloc, "{d}", .{fuzzy.prefix_len});
            }
            if (fuzzy.auto_fuzzy) {
                try out.appendSlice(alloc, ",\"fuzziness\":\"auto\"");
            } else {
                try out.appendSlice(alloc, ",\"fuzziness\":");
                try out.print(alloc, "{d}", .{fuzzy.max_edits});
            }
            try appendTextQueryBoost(alloc, out, fuzzy.boost);
            try out.append(alloc, '}');
        },
        .prefix => |prefix| {
            try out.appendSlice(alloc, "{\"prefix\":");
            try appendJsonString(alloc, out, prefix.prefix);
            try out.appendSlice(alloc, ",\"field\":");
            try appendJsonString(alloc, out, prefix.field);
            try appendTextQueryBoost(alloc, out, prefix.boost);
            try out.append(alloc, '}');
        },
        .wildcard => |wildcard| {
            try out.appendSlice(alloc, "{\"wildcard\":");
            try appendJsonString(alloc, out, wildcard.pattern);
            try out.appendSlice(alloc, ",\"field\":");
            try appendJsonString(alloc, out, wildcard.field);
            try appendTextQueryBoost(alloc, out, wildcard.boost);
            try out.append(alloc, '}');
        },
        .regexp => |regexp| {
            try out.appendSlice(alloc, "{\"regexp\":");
            try appendJsonString(alloc, out, regexp.pattern);
            try out.appendSlice(alloc, ",\"field\":");
            try appendJsonString(alloc, out, regexp.field);
            try appendTextQueryBoost(alloc, out, regexp.boost);
            try out.append(alloc, '}');
        },
        .numeric_range => |range_query| {
            try out.append(alloc, '{');
            var first = true;
            if (range_query.min) |min| {
                try appendJsonFieldName(alloc, out, &first, "min");
                try out.print(alloc, "{d}", .{min});
            }
            if (range_query.max) |max| {
                try appendJsonFieldName(alloc, out, &first, "max");
                try out.print(alloc, "{d}", .{max});
            }
            try appendJsonFieldString(alloc, out, &first, "field", range_query.field);
            if (!range_query.inclusive_min) try appendJsonFieldBool(alloc, out, &first, "inclusive_min", false);
            if (range_query.inclusive_max) try appendJsonFieldBool(alloc, out, &first, "inclusive_max", true);
            try appendOptionalTextQueryBoostField(alloc, out, &first, range_query.boost);
            try out.append(alloc, '}');
        },
        .date_range => |range_query| {
            try out.append(alloc, '{');
            var first = true;
            if (range_query.start_ns) |start_ns| {
                const text = try formatRfc3339Ns(alloc, start_ns);
                defer alloc.free(text);
                try appendJsonFieldString(alloc, out, &first, "start", text);
            }
            if (range_query.end_ns) |end_ns| {
                const text = try formatRfc3339Ns(alloc, end_ns);
                defer alloc.free(text);
                try appendJsonFieldString(alloc, out, &first, "end", text);
            }
            try appendJsonFieldString(alloc, out, &first, "field", range_query.field);
            if (!range_query.inclusive_start) try appendJsonFieldBool(alloc, out, &first, "inclusive_start", false);
            if (range_query.inclusive_end) try appendJsonFieldBool(alloc, out, &first, "inclusive_end", true);
            try appendOptionalTextQueryBoostField(alloc, out, &first, range_query.boost);
            try out.append(alloc, '}');
        },
        .term_range => |range_query| {
            try out.append(alloc, '{');
            var first = true;
            if (range_query.min) |min| try appendJsonFieldString(alloc, out, &first, "min", min);
            if (range_query.max) |max| try appendJsonFieldString(alloc, out, &first, "max", max);
            try appendJsonFieldString(alloc, out, &first, "field", range_query.field);
            if (!range_query.inclusive_min) try appendJsonFieldBool(alloc, out, &first, "inclusive_min", false);
            if (range_query.inclusive_max) try appendJsonFieldBool(alloc, out, &first, "inclusive_max", true);
            try appendOptionalTextQueryBoostField(alloc, out, &first, range_query.boost);
            try out.append(alloc, '}');
        },
        .doc_id => |doc_id| {
            try out.appendSlice(alloc, "{\"ids\":[");
            for (doc_id.ids, 0..) |id, i| {
                if (i > 0) try out.append(alloc, ',');
                try appendJsonString(alloc, out, id);
            }
            try out.append(alloc, ']');
            try appendTextQueryBoost(alloc, out, doc_id.boost);
            try out.append(alloc, '}');
        },
        .bool_field => |bool_field| {
            try out.appendSlice(alloc, "{\"bool\":");
            try out.appendSlice(alloc, if (bool_field.value) "true" else "false");
            try out.appendSlice(alloc, ",\"field\":");
            try appendJsonString(alloc, out, bool_field.field);
            try appendTextQueryBoost(alloc, out, bool_field.boost);
            try out.append(alloc, '}');
        },
        .bool_query => |bool_query| {
            if (bool_query.query_string) |source| {
                try out.appendSlice(alloc, "{\"query\":");
                try appendJsonString(alloc, out, source.text);
                try appendTextQueryBoost(alloc, out, source.boost);
                try out.append(alloc, '}');
                return;
            }
            try out.append(alloc, '{');
            var first = true;
            if (bool_query.must.len > 0) {
                try appendJsonFieldName(alloc, out, &first, "must");
                try out.appendSlice(alloc, "{\"conjuncts\":[");
                for (bool_query.must, 0..) |item, i| {
                    if (i > 0) try out.append(alloc, ',');
                    try appendTextQueryValue(alloc, out, item);
                }
                try out.appendSlice(alloc, "]}");
            }
            if (bool_query.should.len > 0) {
                try appendJsonFieldName(alloc, out, &first, "should");
                try out.appendSlice(alloc, "{\"disjuncts\":[");
                for (bool_query.should, 0..) |item, i| {
                    if (i > 0) try out.append(alloc, ',');
                    try appendTextQueryValue(alloc, out, item);
                }
                try out.append(alloc, ']');
                if (bool_query.min_should > 0 or bool_query.pure_should_optional) {
                    try out.appendSlice(alloc, ",\"min\":");
                    try out.print(alloc, "{d}", .{bool_query.min_should});
                }
                try out.append(alloc, '}');
            }
            if (bool_query.must_not.len > 0) {
                try appendJsonFieldName(alloc, out, &first, "must_not");
                try out.appendSlice(alloc, "{\"disjuncts\":[");
                for (bool_query.must_not, 0..) |item, i| {
                    if (i > 0) try out.append(alloc, ',');
                    try appendTextQueryValue(alloc, out, item);
                }
                try out.appendSlice(alloc, "]}");
            }
            try appendOptionalTextQueryBoostField(alloc, out, &first, bool_query.boost);
            try out.append(alloc, '}');
        },
        .geo_distance => |distance| try appendGeoDistanceTextQueryValue(alloc, out, distance),
        .geo_bbox => |bbox| try appendGeoBBoxTextQueryValue(alloc, out, bbox),
        .ip_range => |range| try appendIpRangeTextQueryValue(alloc, out, range),
        .geo_shape => |shape| try appendGeoShapeTextQueryValue(alloc, out, shape),
    }
}

pub fn appendPhraseTextQueryValue(
    alloc: std.mem.Allocator,
    out: *std.ArrayListUnmanaged(u8),
    phrase: anytype,
) !void {
    if (phrase.field.len == 0 or phrase.terms.len == 0 or phrase.max_edits > 2) {
        return error.InvalidQueryRequest;
    }
    try out.appendSlice(alloc, "{\"terms\":[");
    for (phrase.terms, 0..) |term, index| {
        if (term.len == 0) return error.InvalidQueryRequest;
        if (index > 0) try out.append(alloc, ',');
        try appendJsonString(alloc, out, term);
    }
    try out.appendSlice(alloc, "],\"field\":");
    try appendJsonString(alloc, out, phrase.field);
    if (phrase.auto_fuzzy) {
        try out.appendSlice(alloc, ",\"fuzziness\":\"auto\"");
    } else if (phrase.max_edits > 0) {
        try out.appendSlice(alloc, ",\"fuzziness\":");
        try out.print(alloc, "{d}", .{phrase.max_edits});
    }
    try appendTextQueryBoost(alloc, out, phrase.boost);
    try out.append(alloc, '}');
}

pub fn appendMultiPhraseTextQueryValue(
    alloc: std.mem.Allocator,
    out: *std.ArrayListUnmanaged(u8),
    phrase: anytype,
) !void {
    if (phrase.field.len == 0 or phrase.terms.len == 0 or phrase.max_edits > 2) {
        return error.InvalidQueryRequest;
    }
    try out.appendSlice(alloc, "{\"terms\":[");
    for (phrase.terms, 0..) |alternatives, position| {
        if (alternatives.len == 0) return error.InvalidQueryRequest;
        if (position > 0) try out.append(alloc, ',');
        try out.append(alloc, '[');
        for (alternatives, 0..) |term, alternative| {
            if (term.len == 0) return error.InvalidQueryRequest;
            if (alternative > 0) try out.append(alloc, ',');
            try appendJsonString(alloc, out, term);
        }
        try out.append(alloc, ']');
    }
    try out.appendSlice(alloc, "],\"field\":");
    try appendJsonString(alloc, out, phrase.field);
    if (phrase.auto_fuzzy) {
        try out.appendSlice(alloc, ",\"fuzziness\":\"auto\"");
    } else if (phrase.max_edits > 0) {
        try out.appendSlice(alloc, ",\"fuzziness\":");
        try out.print(alloc, "{d}", .{phrase.max_edits});
    }
    try appendTextQueryBoost(alloc, out, phrase.boost);
    try out.append(alloc, '}');
}

pub fn appendGeoDistanceTextQueryValue(
    alloc: std.mem.Allocator,
    out: *std.ArrayListUnmanaged(u8),
    distance: anytype,
) !void {
    if (distance.field.len == 0 or
        !std.math.isFinite(distance.lon) or distance.lon < -180 or distance.lon > 180 or
        !std.math.isFinite(distance.lat) or distance.lat < -90 or distance.lat > 90 or
        !std.math.isFinite(distance.radius_meters) or distance.radius_meters < 0)
    {
        return error.InvalidQueryRequest;
    }
    try out.appendSlice(alloc, "{\"location\":[");
    try out.print(alloc, "{d},{d}", .{ distance.lon, distance.lat });
    try out.appendSlice(alloc, "],\"distance\":\"");
    try out.print(alloc, "{d}m\",\"field\":", .{distance.radius_meters});
    try appendJsonString(alloc, out, distance.field);
    try appendTextQueryBoost(alloc, out, distance.boost);
    try out.append(alloc, '}');
}

pub fn appendGeoBBoxTextQueryValue(
    alloc: std.mem.Allocator,
    out: *std.ArrayListUnmanaged(u8),
    bbox: anytype,
) !void {
    if (bbox.field.len == 0 or
        !std.math.isFinite(bbox.min_lat) or bbox.min_lat < -90 or bbox.min_lat > 90 or
        !std.math.isFinite(bbox.max_lat) or bbox.max_lat < -90 or bbox.max_lat > 90 or
        bbox.min_lat > bbox.max_lat or
        !std.math.isFinite(bbox.min_lon) or bbox.min_lon < -180 or bbox.min_lon > 180 or
        !std.math.isFinite(bbox.max_lon) or bbox.max_lon < -180 or bbox.max_lon > 180)
    {
        return error.InvalidQueryRequest;
    }
    try out.appendSlice(alloc, "{\"field\":");
    try appendJsonString(alloc, out, bbox.field);
    try out.print(
        alloc,
        ",\"min_lat\":{d},\"min_lon\":{d},\"max_lat\":{d},\"max_lon\":{d}",
        .{ bbox.min_lat, bbox.min_lon, bbox.max_lat, bbox.max_lon },
    );
    try appendTextQueryBoost(alloc, out, bbox.boost);
    try out.append(alloc, '}');
}

pub fn appendIpRangeTextQueryValue(
    alloc: std.mem.Allocator,
    out: *std.ArrayListUnmanaged(u8),
    range: anytype,
) !void {
    if (range.field.len == 0 or !algebraicValidIpRange(range.cidr)) {
        return error.InvalidQueryRequest;
    }
    try out.appendSlice(alloc, "{\"cidr\":");
    try appendJsonString(alloc, out, range.cidr);
    try out.appendSlice(alloc, ",\"field\":");
    try appendJsonString(alloc, out, range.field);
    try appendTextQueryBoost(alloc, out, range.boost);
    try out.append(alloc, '}');
}

pub fn appendGeoShapeTextQueryValue(
    alloc: std.mem.Allocator,
    out: *std.ArrayListUnmanaged(u8),
    shape: anytype,
) !void {
    if (shape.field.len == 0 or shape.polygons.len == 0) {
        return error.InvalidQueryRequest;
    }
    try out.appendSlice(
        alloc,
        "{\"geometry\":{\"shape\":{\"type\":\"MultiPolygon\",\"coordinates\":[",
    );
    for (shape.polygons, 0..) |polygon, polygon_index| {
        if (polygon.len < 3) return error.InvalidQueryRequest;
        if (polygon_index > 0) try out.append(alloc, ',');
        try out.appendSlice(alloc, "[[");
        for (polygon, 0..) |point, point_index| {
            if (!std.math.isFinite(point.lat) or point.lat < -90 or point.lat > 90 or
                !std.math.isFinite(point.lon) or point.lon < -180 or point.lon > 180)
            {
                return error.InvalidQueryRequest;
            }
            if (point_index > 0) try out.append(alloc, ',');
            try out.print(alloc, "[{d},{d}]", .{ point.lon, point.lat });
        }
        const first = polygon[0];
        const last = polygon[polygon.len - 1];
        if (first.lat != last.lat or first.lon != last.lon) {
            try out.print(alloc, ",[{d},{d}]", .{ first.lon, first.lat });
        }
        try out.appendSlice(alloc, "]]");
    }
    try out.appendSlice(alloc, "]},\"relation\":");
    try appendJsonString(alloc, out, switch (shape.relation) {
        .intersects => "intersects",
        .within => "within",
        .contains => "contains",
    });
    try out.appendSlice(alloc, "},\"field\":");
    try appendJsonString(alloc, out, shape.field);
    try appendTextQueryBoost(alloc, out, shape.boost);
    try out.append(alloc, '}');
}

pub fn appendTextQueryBoost(
    alloc: std.mem.Allocator,
    out: *std.ArrayListUnmanaged(u8),
    boost: f32,
) !void {
    if (!std.math.isFinite(boost)) return error.InvalidQueryRequest;
    if (boost == 1.0) return;
    try out.appendSlice(alloc, ",\"boost\":");
    try out.print(alloc, "{d}", .{boost});
}

pub fn appendOptionalTextQueryBoostField(
    alloc: std.mem.Allocator,
    out: *std.ArrayListUnmanaged(u8),
    first: *bool,
    boost: f32,
) !void {
    if (!std.math.isFinite(boost)) return error.InvalidQueryRequest;
    if (boost != 1.0) try appendJsonFieldF32(alloc, out, first, "boost", boost);
}

pub fn parseRemoteSearchResult(alloc: std.mem.Allocator, body: []const u8) !db_mod.types.SearchResult {
    return parseRemoteSearchResultInner(alloc, body) catch |err| switch (err) {
        error.OutOfMemory => error.OutOfMemory,
        else => error.InvalidRemoteResponse,
    };
}

// Metadata stays in an envelope arena; one hit's temporary values are retired
// before reading the next. Source objects are validated and copied as raw JSON,
// without constructing their values or serializing them a second time.
fn expectScanner(scanner: *std.json.Scanner, token: std.json.TokenType) !void {
    if (try scanner.peekNextTokenType() != token) return error.UnexpectedToken;
    _ = try scanner.next();
}
fn rawObjectSource(alloc: std.mem.Allocator, workspace: *@import("antfly-json").ValueScanner, scanner: *std.json.Scanner, options: std.json.ParseOptions) !?[]u8 {
    const raw = (try rawObjectSourceRange(workspace, scanner, options, null)) orelse return null;
    return try alloc.dupe(u8, raw);
}
fn rawObjectSourceRange(workspace: *@import("antfly-json").ValueScanner, scanner: *std.json.Scanner, options: std.json.ParseOptions, observer: ?@import("antfly-json").MemberObserver) !?[]const u8 {
    var start = scanner.*.cursor;
    while (start < scanner.*.input.len and (std.ascii.isWhitespace(scanner.*.input[start]) or scanner.*.input[start] == ':')) : (start += 1) {}
    if (try scanner.*.peekNextTokenType() == .null) {
        _ = try scanner.*.next();
        return null;
    }
    if (try scanner.peekNextTokenType() != .object_begin) return error.UnexpectedToken;
    try workspace.scan(scanner, options.max_value_len orelse scanner.input.len, observer);
    return scanner.input[start..scanner.cursor];
}

const RemoteSearchParser = struct {
    authority_group: ?u64 = null,
    // Borrow ranges until capability metadata has been checked. Old providers
    // may put arbitrary user documents in _source; never interpret them early.
    pending_sources: std.ArrayListUnmanaged(?db_mod.types.document_authority.Pending) = .empty,
    source_workspace: @import("antfly-json").ValueScanner,
    alloc: std.mem.Allocator,
    scanner: std.json.Scanner,
    metadata: std.heap.ArenaAllocator,
    scratch: std.heap.ArenaAllocator,
    options: std.json.ParseOptions,
    hits: std.ArrayListUnmanaged(db_mod.types.SearchHit) = .empty,
    rows_seen: bool = false,
    graph_results: ?[]db_mod.types.GraphSearchResult = null,
    fn deinit(self: *@This()) void {
        self.pending_sources.deinit(self.alloc);
        self.source_workspace.deinit();
        if (self.graph_results) |results| {
            for (results) |*result| result.deinit(self.alloc);
            self.alloc.free(results);
        }
        for (self.hits.items) |*hit| hit.deinit(self.alloc);
        self.hits.deinit(self.alloc);
        self.scanner.deinit();
        self.scratch.deinit();
        self.metadata.deinit();
    }
    fn expect(self: *@This(), token: std.json.TokenType) !void {
        if (try self.scanner.peekNextTokenType() != token) return error.UnexpectedToken;
        _ = try self.scanner.next();
    }
    fn read(self: *@This(), comptime T: type, alloc: std.mem.Allocator) !T {
        return record_reader.innerParse(T, alloc, &self.scanner, self.options);
    }
    fn key(self: *@This(), alloc: std.mem.Allocator) !?[]const u8 {
        if (try self.scanner.peekNextTokenType() == .object_end) {
            _ = try self.scanner.next();
            return null;
        }
        return try self.read([]const u8, alloc);
    }
    fn index(comptime T: type, name: []const u8, seen: *u64) !usize {
        inline for (@typeInfo(T).@"struct".field_names, 0..) |field, i| if (std.mem.eql(u8, name, field)) {
            const bit = @as(u64, 1) << i;
            if (seen.* & bit != 0) return error.DuplicateField;
            seen.* |= bit;
            return i;
        };
        return error.UnknownField;
    }
    fn member(self: *@This(), comptime T: type, target: *T, i: usize, alloc: std.mem.Allocator) !void {
        inline for (@typeInfo(T).@"struct".field_names, @typeInfo(T).@"struct".field_types, 0..) |field, Field, at| if (i == at) {
            @field(target.*, field) = try self.read(Field, alloc);
            return;
        };
        unreachable;
    }
    fn required(comptime T: type, field: []const u8, seen: u64) bool {
        inline for (@typeInfo(T).@"struct".field_names, 0..) |name, i| if (std.mem.eql(u8, field, name)) return seen & (@as(u64, 1) << i) != 0;
        unreachable;
    }
    fn source(self: *@This()) !?[]u8 {
        return rawObjectSource(self.alloc, &self.source_workspace, &self.scanner, self.options);
    }
    fn row(self: *@This()) !db_mod.types.SearchHit {
        if (!self.scratch.reset(.{ .retain_with_limit = 256 * 1024 })) _ = self.scratch.reset(.free_all);
        const a = self.scratch.allocator();
        try self.expect(.object_begin);
        var wire: metadata_openapi.QueryHit = .{ ._id = "", ._score = 0 };
        var stored: ?[]u8 = null;
        var computed: ?[]u8 = null;
        errdefer if (computed) |value| self.alloc.free(value);
        var pending: ?db_mod.types.document_authority.Pending = null;
        errdefer if (stored) |value| self.alloc.free(value);
        var seen: u64 = 0;
        while (try self.key(a)) |name| {
            const i = try index(metadata_openapi.QueryHit, name, &seen);
            if (std.mem.eql(u8, name, "_source")) {
                if (self.authority_group != null) {
                    var captured: db_mod.types.document_authority.Pending = .{};
                    if (try rawObjectSourceRange(&self.source_workspace, &self.scanner, self.options, .{ .ctx = &captured, .member_fn = db_mod.types.document_authority.Pending.observe }) != null) pending = captured;
                } else stored = try self.source();
            } else if (std.mem.eql(u8, name, "_computed")) {
                // Retain validated lexical spans directly, including exact
                // numbers and escaped payloads, just like stored source.
                computed = try self.source();
                if (computed) |value| _ = try @import("antfly-json").RawObject.init(value);
            } else try self.member(metadata_openapi.QueryHit, &wire, i, a);
        }
        if (!required(metadata_openapi.QueryHit, "_id", seen) or !required(metadata_openapi.QueryHit, "_score", seen)) return error.MissingField;
        var hit: db_mod.types.SearchHit = .{ .id = try self.alloc.dupe(u8, wire._id) };
        errdefer hit.deinit(self.alloc);
        hit.score = wire._score;
        hit.score_details = try parseRemoteGraphMetricRerankScoreDetails(self.alloc, wire._score_details);
        hit.distance = wire._distance;
        hit.index_scores = try parseRemoteIndexScoresAlloc(self.alloc, wire._index_scores);
        hit.sort_values = try db_mod.types.cloneJsonValues(self.alloc, wire._sort orelse &.{});
        hit.ancestor_source_data = try remoteHierarchyAncestorDocumentAlloc(self.alloc, wire.hierarchy, .source);
        hit.ancestor_unit_data = try remoteHierarchyAncestorDocumentAlloc(self.alloc, wire.hierarchy, .unit);
        hit.unit_metadata_json = try remoteUnitMetadataAlloc(self.alloc, wire.hierarchy);
        hit.artifact_ref = try parseRemoteHierarchyArtifactRefAlloc(self.alloc, wire.hierarchy);
        hit.chunk_hits = try parseRemoteHierarchyMatchesAlloc(self.alloc, wire.hierarchy);
        hit.highlights = try parseRemoteHighlightsAlloc(self.alloc, wire._highlights);
        if (self.authority_group != null) try self.pending_sources.append(self.alloc, pending);
        hit.stored_data = stored;
        stored = null;
        hit.computed_json = computed;
        hit.computed_receipt = null;
        computed = null;
        return hit;
    }
    fn rows(self: *@This()) !void {
        if (try self.scanner.peekNextTokenType() == .null) {
            _ = try self.scanner.next();
            return;
        }
        try self.expect(.array_begin);
        self.rows_seen = true;
        while (try self.scanner.peekNextTokenType() != .array_end) {
            try self.hits.ensureUnusedCapacity(self.alloc, 1);
            self.hits.appendAssumeCapacity(try self.row());
        }
        try self.expect(.array_end);
    }
    fn hitEnvelope(self: *@This()) !?metadata_openapi.QueryHits {
        if (try self.scanner.peekNextTokenType() == .null) {
            _ = try self.scanner.next();
            return null;
        }
        try self.expect(.object_begin);
        var wire: metadata_openapi.QueryHits = .{};
        var seen: u64 = 0;
        const a = self.metadata.allocator();
        while (try self.key(a)) |name| {
            const i = try index(metadata_openapi.QueryHits, name, &seen);
            if (std.mem.eql(u8, name, "hits")) try self.rows() else try self.member(metadata_openapi.QueryHits, &wire, i, a);
        }
        return wire;
    }
    fn response(self: *@This()) !metadata_openapi.QueryResult {
        try self.expect(.object_begin);
        var wire: metadata_openapi.QueryResult = .{ .took = 0, .status = 0 };
        var seen: u64 = 0;
        const a = self.metadata.allocator();
        while (try self.key(a)) |name| {
            const i = try index(metadata_openapi.QueryResult, name, &seen);
            if (std.mem.eql(u8, name, "hits")) wire.hits = try self.hitEnvelope() else if (std.mem.eql(u8, name, "graph_results")) {
                if (try self.scanner.peekNextTokenType() == .null) {
                    _ = try self.scanner.next();
                } else {
                    var start = self.scanner.cursor;
                    while (start < self.scanner.input.len and (std.ascii.isWhitespace(self.scanner.input[start]) or self.scanner.input[start] == ':')) : (start += 1) {}
                    try self.scanner.skipValue();
                    self.graph_results = try parseRemoteGraphResultsStreaming(self.alloc, self.scratch.child_allocator, self.scanner.input[start..self.scanner.cursor]);
                }
            } else try self.member(metadata_openapi.QueryResult, &wire, i, a);
        }
        if (!required(metadata_openapi.QueryResult, "took", seen) or !required(metadata_openapi.QueryResult, "status", seen)) return error.MissingField;
        return wire;
    }
    fn root(self: *@This()) !metadata_openapi.QueryResult {
        try self.expect(.object_begin);
        var result: ?metadata_openapi.QueryResult = null;
        var seen: u64 = 0;
        const a = self.metadata.allocator();
        while (try self.key(a)) |name| {
            _ = try index(metadata_openapi.QueryResponses, name, &seen);
            if (try self.scanner.peekNextTokenType() == .null) {
                _ = try self.scanner.next();
                continue;
            }
            try self.expect(.array_begin);
            if (try self.scanner.peekNextTokenType() != .array_end) result = try self.response();
            while (try self.scanner.peekNextTokenType() != .array_end) {
                // Preserve validation of later entries; the single-shard
                // contract still consumes only the first response.
                _ = try self.read(metadata_openapi.QueryResult, a);
            }
            try self.expect(.array_end);
        }
        try self.expect(.end_of_document);
        return result orelse error.InvalidQueryRequest;
    }
};

pub fn parseRemoteSearchResultInner(alloc: std.mem.Allocator, body: []const u8) !db_mod.types.SearchResult {
    return parseRemoteSearchResultInnerWithScratch(alloc, alloc, body);
}

pub fn parseRemoteSearchResultWithScratch(alloc: std.mem.Allocator, scratch: std.mem.Allocator, body: []const u8) !db_mod.types.SearchResult {
    return parseRemoteSearchResultInnerWithScratch(alloc, scratch, body) catch |err| return if (err == error.OutOfMemory) err else error.InvalidRemoteResponse;
}

fn parseRemoteSearchResultInnerWithScratch(alloc: std.mem.Allocator, scratch: std.mem.Allocator, body: []const u8) !db_mod.types.SearchResult {
    return parseRemoteSearchResultOwned(alloc, scratch, body, null, null, null);
}

/// Private authenticated transport: decode the proof from wire and copy only
/// the document range into its final owner, never an intermediate envelope.
pub fn parseRemoteSearchResultWithAuthority(alloc: std.mem.Allocator, scratch: std.mem.Allocator, body: []const u8, group: u64, document_allocator: ?std.mem.Allocator) !db_mod.types.SearchResult {
    return parseRemoteSearchResultOwned(alloc, scratch, body, group, document_allocator, null) catch |err| return if (err == error.OutOfMemory) err else error.InvalidRemoteResponse;
}
/// A retained shard must prove its pinned cut in the scored response.
/// Keep the ordinary remote decoder permissive for older peers.
pub fn parsePinnedSearchResult(a: std.mem.Allocator, body: []const u8, revision: u64, target: u64) !db_mod.types.SearchResult {
    return parseRemoteSearchResultOwned(a, a, body, null, null, .{ .revision = revision, .target = target }) catch |err| return if (err == error.OutOfMemory) err else error.InvalidRemoteResponse;
}

fn parseRemoteSearchResultOwned(alloc: std.mem.Allocator, scratch: std.mem.Allocator, body: []const u8, authority_group: ?u64, document_allocator: ?std.mem.Allocator, pinned: ?struct { revision: u64, target: u64 }) !db_mod.types.SearchResult {
    var parser: RemoteSearchParser = .{
        .authority_group = authority_group,
        .source_workspace = .init(@import("antfly_platform").allocator.reclaimingScratch(scratch)),
        .alloc = alloc,
        .scanner = std.json.Scanner.initCompleteInput(scratch, body),
        .metadata = std.heap.ArenaAllocator.init(scratch),
        .scratch = std.heap.ArenaAllocator.init(scratch),
        .options = .{ .allocate = .alloc_if_needed, .max_value_len = body.len },
    };
    defer parser.deinit();
    const response = try parser.root();
    const envelope = response.hits orelse return error.InvalidQueryRequest;
    const total = envelope.total orelse return error.InvalidQueryRequest;
    if (!parser.rows_seen) return error.InvalidQueryRequest;
    const hits = try parser.hits.toOwnedSlice(alloc);
    errdefer {
        for (hits) |*hit| hit.deinit(alloc);
        alloc.free(hits);
    }
    const total_hits = try query_contract.queryHitsTotalValueToU32(total);
    const relation = try query_contract.parseTotalHitsRelation(total.relation);
    const graphs = parser.graph_results;
    parser.graph_results = null;
    var result = try finishRemoteSearchResult(alloc, response, hits, total_hits, relation, graphs);
    // The outer errdefer owns the hit metadata until return.
    errdefer {
        result.hits = &.{};
        result.deinit();
    }
    if (pinned) |expected| {
        const revision = expected.revision;
        const observed = response.consistency orelse return error.InvalidRemoteResponse;
        const freshness = response.freshness orelse return error.InvalidRemoteResponse;
        if (response.status != 200 or response.@"error" != null or response.shard_reads != null or
            !std.mem.eql(u8, observed.mode, "published") or observed.read_revision != revision or
            expected.target < revision or freshness.target_revision != expected.target or freshness.caught_up != (revision == expected.target)) return error.InvalidRemoteResponse;
        result.read_revision = observed.read_revision;
        result.target_revision = freshness.target_revision;
        if (observed.config) |config| result.read_projection = try std.json.Stringify.valueAlloc(alloc, config, .{});
    }
    if (authority_group) |group| {
        if (result.document_authority_version != 1) return result;
        const body_allocator = document_allocator orelse alloc;
        // Hit metadata remains covered by the outer errdefer; bodies can have
        // a different owner and need their own rollback before it executes.
        errdefer for (hits) |*hit| {
            if (hit.stored_data) |bytes| body_allocator.free(bytes);
            hit.stored_data = null;
        };
        for (hits, parser.pending_sources.items) |*hit, source| {
            const authority_envelope = (try (source orelse return error.InvalidRemoteResponse).finish(scratch)) orelse return error.InvalidRemoteResponse;
            if (authority_envelope.authority.group != group) return error.InvalidRemoteResponse;
            const proof = try alloc.create(db_mod.types.document_authority.Authority);
            proof.* = authority_envelope.authority;
            hit.document_authority = proof;
            if (authority_envelope.document) |raw| hit.stored_data = try body_allocator.dupe(u8, raw);
        }
        result.stored_data_allocator = document_allocator;
    }
    return result;
}

fn finishRemoteSearchResult(alloc: std.mem.Allocator, response: metadata_openapi.QueryResult, hits: []db_mod.types.SearchHit, total_hits: u32, total_hits_relation: db_mod.types.TotalHitsRelation, streamed_graphs: ?[]db_mod.types.GraphSearchResult) !db_mod.types.SearchResult {
    const graph_results: []db_mod.types.GraphSearchResult = if (streamed_graphs) |graphs| graphs else if (response.graph_results) |graph_results_value|
        try parseRemoteGraphResults(alloc, graph_results_value)
    else
        @constCast((&[_]db_mod.types.GraphSearchResult{})[0..]);
    errdefer {
        for (graph_results) |*graph_result| graph_result.deinit(alloc);
        if (graph_results.len > 0) alloc.free(graph_results);
    }
    const graph_metric_results: []db_mod.types.GraphMetricResult = if (response.graph_metric_results) |graph_metric_results_value|
        try parseRemoteGraphMetricResults(alloc, graph_metric_results_value)
    else
        @constCast((&[_]db_mod.types.GraphMetricResult{})[0..]);
    errdefer {
        for (graph_metric_results) |*metric_result| metric_result.deinit(alloc);
        if (graph_metric_results.len > 0) alloc.free(graph_metric_results);
    }
    var graph_metric_rerank_status = try parseRemoteGraphMetricRerankStatus(alloc, response.profile);
    errdefer if (graph_metric_rerank_status) |*status| status.deinit(alloc);

    var result: db_mod.types.SearchResult = .{
        .alloc = alloc,
        .hits = hits,
        .total_hits = total_hits,
        .total_hits_relation = total_hits_relation,
        .graph_results = graph_results,
        .graph_metric_results = graph_metric_results,
        .graph_metric_rerank_status = graph_metric_rerank_status,
    };
    if (response.aggregations) |complete|
        result.owner_aggregations_json = try std.json.Stringify.valueAlloc(alloc, complete, .{});
    errdefer if (result.owner_aggregations_json) |json| alloc.free(json);
    errdefer if (result.value_search_profile_json) |json| alloc.free(json);
    if (response.profile) |profile| {
        if (profile != .object) return error.InvalidRemoteResponse;
        if (profile.object.get("_retained_capture")) |value| {
            const Capture = @typeInfo(@FieldType(db_mod.types.SearchResult, "retained_capture")).optional.child;
            var parsed = record_reader.parseFromValue(Capture, alloc, value, .{}) catch |err| switch (err) {
                error.OutOfMemory => return err,
                else => return error.InvalidRemoteResponse,
            };
            defer parsed.deinit();
            result.retained_capture = parsed.value;
        }
        if (profile.object.get("document_authority_version")) |version| {
            if (version != .integer or version.integer != 1) return error.InvalidRemoteResponse;
            result.document_authority_version = 1;
        }
        if (profile.object.get("value_verification")) |value| {
            result.value_search_profile_json = try std.json.Stringify.valueAlloc(alloc, value, .{});
        }
        if (profile.object.get("sort")) |value| {
            if (value != .null) {
                var sort = try record_reader.parseFromValue(metadata_openapi.SortProfile, alloc, value, .{ .ignore_unknown_fields = true });
                defer sort.deinit();
                try result.setOwnedSortProfile(try remoteSortProfile(sort.value));
            }
        }
    }
    return result;
}

/// Restore the public diagnostics that the provider actually returned. All
/// strings are cloned by SearchResult before the response arena is released.
fn remoteSortProfile(wire: metadata_openapi.SortProfile) !db_mod.types.SortProfile {
    var profile: db_mod.types.SortProfile = .{};
    inline for (@typeInfo(db_mod.types.SortProfile).@"struct".field_names, @typeInfo(db_mod.types.SortProfile).@"struct".field_types) |reflected_name, field_type| {
        if (@hasField(metadata_openapi.SortProfile, reflected_name)) {
            if (@field(wire, reflected_name)) |value| {
                if (field_type == []const u8) {
                    @field(profile, reflected_name) = if (@typeInfo(@TypeOf(value)) == .@"enum") @tagName(value) else value;
                } else if (field_type == db_mod.types.SortProfileField) {
                    if (value.len > profile.sort_rejection_field.bytes.len) return error.InvalidRemoteResponse;
                    @field(profile, reflected_name) = .init(value);
                } else if (@typeInfo(field_type) == .int) {
                    @field(profile, reflected_name) = std.math.cast(field_type, value) orelse return error.InvalidRemoteResponse;
                } else {
                    @field(profile, reflected_name) = value;
                }
            }
        }
    }
    return profile;
}

test "retained page contributions survive owner transport without enabling public profiling" {
    const a = std.testing.allocator;
    const result: db_mod.types.SearchResult = .{
        .alloc = a,
        .hits = &.{},
        .total_hits = 0,
        .retained_capture = .{ .generation = @splat(10), .window = .{
            .since = @splat(0),
            .upper = @splat(199),
            .lineage = @splat(11),
            .incarnation = @splat(9),
            .close_position = 3,
            .applied_position = 4,
        } },
    };
    var response = try query_api.encodeQueryResponses(a, "docs", .{}, .{}, result);
    defer response.deinit(a);
    var parsed = try parseRemoteSearchResult(a, response.json);
    defer parsed.deinit();
    try std.testing.expectEqualDeep(result.retained_capture, parsed.retained_capture);
    parsed.retained_capture = null;
    var page = try query_api.encodeQueryResponses(a, "docs", .{}, .{}, parsed);
    defer page.deinit(a);
    try std.testing.expect(std.mem.indexOf(u8, page.json, "_retained_capture") == null);
}

pub fn parseStorageKernelSearchResult(alloc: std.mem.Allocator, body: []const u8) !db_mod.types.SearchResult {
    return try parseRemoteSearchResult(alloc, body);
}

/// Decode private sources only for an admitted internal request. Both HTTP
/// workers and compiled storage owners serialize the same authority envelope.
pub fn restoreDocumentAuthority(alloc: std.mem.Allocator, scratch: std.mem.Allocator, group_id: u64, mode: db_mod.types.document_authority.Mode, result: *db_mod.types.SearchResult) !void {
    if (mode == .none or mode == .lookup) return;
    if (result.document_authority_version != 1) return error.StorageReadTemporarilyUnavailable;
    for (result.hits) |*hit| {
        if (hit.document_authority != null) return error.InvalidRemoteResponse;
        const bytes = hit.stored_data orelse return error.InvalidRemoteResponse;
        const envelope = (try db_mod.types.document_authority.parse(scratch, bytes)) orelse return error.InvalidRemoteResponse;
        if (envelope.authority.group != group_id or (mode == .hydrate and envelope.document == null)) return error.InvalidRemoteResponse;
        const proof = try alloc.create(db_mod.types.document_authority.Authority);
        proof.* = envelope.authority;
        errdefer alloc.destroy(proof);
        const document = if (envelope.document) |raw| try alloc.dupe(u8, raw) else null;
        alloc.free(bytes);
        hit.stored_data = document;
        hit.document_authority = proof;
    }
}

pub fn parseRemoteHierarchyMatchesAlloc(
    alloc: std.mem.Allocator,
    hierarchy: ?metadata_openapi.QueryHitHierarchy,
) ![]db_mod.types.ChunkHit {
    const value = hierarchy orelse return &.{};
    const matches = value.matches orelse return &.{};
    const out = try alloc.alloc(db_mod.types.ChunkHit, matches.len);
    var initialized: usize = 0;
    errdefer {
        for (out[0..initialized]) |*hit| hit.deinit(alloc);
        alloc.free(out);
    }
    for (matches, 0..) |match, i| {
        var hit: db_mod.types.ChunkHit = .{ .id = try alloc.dupe(u8, match._id) };
        errdefer hit.deinit(alloc);
        hit.highlights = try parseRemoteHighlightsAlloc(alloc, match._highlights);
        hit.score = match._score;
        hit.distance = match._distance;
        hit.stored_data = if (match._source) |source| try std.fmt.allocPrint(alloc, "{f}", .{std.json.fmt(source, .{})}) else null;
        hit.ancestor_source_data = try remoteHierarchyAncestorDocumentAlloc(alloc, match.hierarchy, .source);
        hit.ancestor_unit_data = try remoteHierarchyAncestorDocumentAlloc(alloc, match.hierarchy, .unit);
        hit.unit_metadata_json = try remoteUnitMetadataAlloc(alloc, match.hierarchy);
        hit.artifact_ref = try parseRemoteHierarchyArtifactRefAlloc(alloc, match.hierarchy);
        out[i] = hit;
        initialized += 1;
    }
    return out;
}

// The passage source and the ancestor document have independent masks.
// Retain only the additional public metadata, once, even when the selected
// passage no longer contains the underlying provenance or producer fields.
fn remoteUnitMetadataAlloc(alloc: std.mem.Allocator, hierarchy: anytype) ![]const u8 {
    const ancestors = (hierarchy orelse return "").ancestors orelse return "";
    var unit = ancestors.unit orelse return "";
    if (unit.key == null and unit.artifact_name == null and unit.source_field == null and unit.provenance == .absent) return "";
    unit.id = null;
    unit.document = null;
    return std.json.Stringify.valueAlloc(alloc, unit, .{});
}

pub const RemoteHierarchyAncestorLevel = enum { source, unit };

pub fn remoteHierarchyAncestorDocumentAlloc(
    alloc: std.mem.Allocator,
    hierarchy: anytype,
    comptime level: RemoteHierarchyAncestorLevel,
) !?[]u8 {
    const ancestors = (hierarchy orelse return null).ancestors orelse return null;
    const ancestor = switch (level) {
        .source => ancestors.source,
        .unit => ancestors.unit orelse return null,
    };
    const document = ancestor.document orelse return null;
    return try std.fmt.allocPrint(alloc, "{f}", .{std.json.fmt(document, .{})});
}

pub fn parseRemoteHierarchyArtifactRefAlloc(
    alloc: std.mem.Allocator,
    hierarchy: anytype,
) !?db_mod.types.ArtifactRef {
    const context = hierarchy orelse return null;
    const artifact = context.artifact orelse return null;
    const document_id = context.parent_doc_key orelse return error.InvalidQueryRequest;
    const kind = try parseRemoteArtifactKind(artifact.kind);
    const chunk_id = if (artifact.chunk_id) |value| std.math.cast(u32, value) orelse return error.InvalidQueryRequest else null;
    const owned_document_id = try alloc.dupe(u8, document_id);
    errdefer alloc.free(owned_document_id);
    const owned_name = try alloc.dupe(u8, artifact.name);
    errdefer alloc.free(owned_name);
    const owned_unit_id = if (artifact.unit_id) |unit_id| try alloc.dupe(u8, unit_id) else null;
    errdefer if (owned_unit_id) |unit_id| alloc.free(unit_id);
    var source = if (artifact.source) |source| try parseRemoteArtifactSourceRefAlloc(alloc, source) else null;
    errdefer if (source) |*value| value.deinit(alloc);
    const revision = if (artifact.revision) |value| try alloc.dupe(u8, value) else null;
    errdefer if (revision) |value| alloc.free(value);
    const derivation_revision = if (artifact.derivation_revision) |value| try alloc.dupe(u8, value) else null;
    errdefer if (derivation_revision) |value| alloc.free(value);
    return db_mod.types.ArtifactRef{
        .revision = revision,
        .derivation_revision = derivation_revision,
        .document_id = owned_document_id,
        .name = owned_name,
        .kind = kind,
        .chunk_id = chunk_id,
        .unit_id = owned_unit_id,
        .source = source,
    };
}

pub fn parseRemoteArtifactSourceRefAlloc(
    alloc: std.mem.Allocator,
    source: metadata_openapi.HierarchyArtifactSource,
) !db_mod.types.ArtifactSourceRef {
    const kind = try parseRemoteArtifactKind(source.kind);
    const chunk_id = if (source.chunk_id) |value| std.math.cast(u32, value) orelse return error.InvalidQueryRequest else null;
    const owned_name = try alloc.dupe(u8, source.name);
    errdefer alloc.free(owned_name);
    const owned_unit_id = if (source.unit_id) |unit_id| try alloc.dupe(u8, unit_id) else null;
    errdefer if (owned_unit_id) |unit_id| alloc.free(unit_id);
    return .{
        .name = owned_name,
        .kind = kind,
        .chunk_id = chunk_id,
        .unit_id = owned_unit_id,
    };
}

pub fn parseRemoteArtifactKind(value: []const u8) !db_mod.types.ArtifactKind {
    if (std.mem.eql(u8, value, "chunk")) return .chunk;
    if (std.mem.eql(u8, value, "asset")) return .asset;
    if (std.mem.eql(u8, value, "embedding")) return .embedding;
    return error.InvalidQueryRequest;
}

fn parseRemoteHighlightsAlloc(
    alloc: std.mem.Allocator,
    maybe_value: ?std.json.ArrayHashMap([]const metadata_openapi.HighlightFragment),
) ![]db_mod.types.HighlightedField {
    const value = maybe_value orelse return &.{};
    if (value.map.count() == 0) return &.{};

    var out = std.ArrayListUnmanaged(db_mod.types.HighlightedField).empty;
    errdefer {
        for (out.items) |*item| db_mod.types.freeHighlightedField(alloc, item);
        out.deinit(alloc);
    }
    var it = value.map.iterator();
    while (it.next()) |entry| {
        const field = try alloc.dupe(u8, entry.key_ptr.*);
        errdefer alloc.free(field);
        var fragments = std.ArrayListUnmanaged(db_mod.types.HighlightFragment).empty;
        errdefer {
            for (fragments.items) |*fragment| db_mod.types.freeHighlightFragment(alloc, fragment);
            fragments.deinit(alloc);
        }
        for (entry.value_ptr.*) |fragment| {
            if (fragment.offset < 0) return error.InvalidQueryRequest;
            const text = try alloc.dupe(u8, fragment.text);
            errdefer alloc.free(text);
            const spans = try alloc.alloc(db_mod.types.HighlightSpan, fragment.spans.len);
            errdefer alloc.free(spans);
            for (fragment.spans, spans) |span, *dst| {
                if (span.start < 0 or span.end < span.start or span.end > @as(i64, @intCast(fragment.text.len))) return error.InvalidQueryRequest;
                dst.* = .{ .start = @intCast(span.start), .end = @intCast(span.end) };
            }
            try fragments.append(alloc, .{
                .text = text,
                .offset = std.math.cast(u32, fragment.offset) orelse return error.InvalidQueryRequest,
                .item = if (fragment.item) |index| (std.math.cast(u32, index) orelse return error.InvalidQueryRequest) else null,
                .spans = spans,
            });
        }
        // Keep fragments owned by their cleanup until the destination can accept them.
        try out.ensureUnusedCapacity(alloc, 1);
        out.appendAssumeCapacity(.{ .field = field, .fragments = try fragments.toOwnedSlice(alloc) });
    }
    return try out.toOwnedSlice(alloc);
}

pub fn parseRemoteIndexScoresAlloc(
    alloc: std.mem.Allocator,
    maybe_value: ?std.json.ArrayHashMap(f64),
) ![]fusion_mod.IndexScore {
    const value = maybe_value orelse return &.{};
    const object = value.map;
    if (object.count() == 0) return &.{};

    var scores = try alloc.alloc(fusion_mod.IndexScore, object.count());
    var initialized: usize = 0;
    errdefer {
        for (scores[0..initialized]) |score| alloc.free(score.index_name);
        alloc.free(scores);
    }

    var it = object.iterator();
    while (it.next()) |entry| {
        scores[initialized] = .{
            .index_name = try alloc.dupe(u8, entry.key_ptr.*),
            .score = entry.value_ptr.*,
        };
        initialized += 1;
    }

    if (initialized == 0) {
        alloc.free(scores);
        return &.{};
    }
    if (initialized == scores.len) return scores;
    const trimmed = try alloc.realloc(scores, initialized);
    return trimmed;
}

// Scan the envelope once for field spans. Payload arrays are then decoded
// one item at a time, preserving strict discriminator/field validation and
// bounding temporary typed values independently of final result size.
fn remoteValueSpan(scanner: *std.json.Scanner) ![]const u8 {
    var start = scanner.cursor;
    while (start < scanner.input.len and (std.ascii.isWhitespace(scanner.input[start]) or scanner.input[start] == ':')) : (start += 1) {}
    try scanner.skipValue();
    return scanner.input[start..scanner.cursor];
}
fn parseRemoteGraphResultsStreaming(alloc: std.mem.Allocator, scratch: std.mem.Allocator, body: []const u8) ![]db_mod.types.GraphSearchResult {
    var arena = std.heap.ArenaAllocator.init(scratch);
    defer arena.deinit();
    var scanner = std.json.Scanner.initCompleteInput(scratch, body);
    defer scanner.deinit();
    const options: std.json.ParseOptions = .{ .allocate = .alloc_if_needed, .max_value_len = body.len };
    if (try scanner.next() != .object_begin) return error.InvalidRemoteResponse;
    var seen = std.StringHashMapUnmanaged(void).empty;
    defer seen.deinit(arena.allocator());
    var results = std.ArrayListUnmanaged(db_mod.types.GraphSearchResult).empty;
    errdefer {
        for (results.items) |*result| result.deinit(alloc);
        results.deinit(alloc);
    }
    while (try scanner.peekNextTokenType() != .object_end) {
        if (results.items.len >= graph_query_mod.max_named_queries) return error.InvalidRemoteResponse;
        const name = try std.json.innerParse([]const u8, arena.allocator(), &scanner, options);
        if (!graph_query_mod.isValidQueryName(name)) return error.InvalidRemoteResponse;
        if ((try seen.getOrPut(arena.allocator(), name)).found_existing) return error.DuplicateField;
        try results.ensureUnusedCapacity(alloc, 1);
        results.appendAssumeCapacity(try parseRemoteGraphResultStreaming(alloc, scratch, name, try remoteValueSpan(&scanner)));
    }
    _ = try scanner.next();
    if (try scanner.next() != .end_of_document) return error.InvalidRemoteResponse;
    return results.toOwnedSlice(alloc);
}
fn parseRemoteGraphNodeStreaming(alloc: std.mem.Allocator, scratch: *std.heap.ArenaAllocator, workspace: *@import("antfly-json").ValueScanner, scanner: *std.json.Scanner, options: std.json.ParseOptions) !struct { node: indexes_openapi.GraphResultNode, document: ?[]u8 } {
    try expectScanner(scanner, .object_begin);
    var wire: indexes_openapi.GraphResultNode = .{ .key = "", .depth = 0 };
    var document: ?[]u8 = null;
    errdefer if (document) |bytes| alloc.free(bytes);
    var seen: u64 = 0;
    while (try scanner.peekNextTokenType() != .object_end) {
        const name = try std.json.innerParse([]const u8, scratch.allocator(), scanner, options);
        const index = try RemoteSearchParser.index(indexes_openapi.GraphResultNode, name, &seen);
        if (std.mem.eql(u8, name, "document")) {
            document = try rawObjectSource(alloc, workspace, scanner, options);
        } else {
            inline for (@typeInfo(indexes_openapi.GraphResultNode).@"struct".field_names, @typeInfo(indexes_openapi.GraphResultNode).@"struct".field_types, 0..) |field, Field, i| {
                if (i == index) @field(wire, field) = try record_reader.innerParse(Field, scratch.allocator(), scanner, options);
            }
        }
    }
    _ = try scanner.next();
    if (!RemoteSearchParser.required(indexes_openapi.GraphResultNode, "key", seen) or !RemoteSearchParser.required(indexes_openapi.GraphResultNode, "depth", seen)) return error.MissingField;
    return .{ .node = wire, .document = document };
}
fn parseRemoteGraphResultStreaming(alloc: std.mem.Allocator, scratch: std.mem.Allocator, name: []const u8, body: []const u8) !db_mod.types.GraphSearchResult {
    var envelope_arena = std.heap.ArenaAllocator.init(scratch);
    defer envelope_arena.deinit();
    const a = envelope_arena.allocator();
    var scanner = std.json.Scanner.initCompleteInput(scratch, body);
    defer scanner.deinit();
    if (try scanner.next() != .object_begin) return error.InvalidRemoteResponse;
    const fields = .{ "kind", "nodes", "paths", "rows", "aggregates", "metric_status", "stats", "computed" };
    var spans: [fields.len]?[]const u8 = @splat(null);
    const options: std.json.ParseOptions = .{ .allocate = .alloc_if_needed, .max_value_len = body.len };
    while (try scanner.peekNextTokenType() != .object_end) {
        const key = try std.json.innerParse([]const u8, a, &scanner, options);
        const index = inline for (fields, 0..) |field, i| {
            if (std.mem.eql(u8, field, key)) break i;
        } else return error.UnknownField;
        if (spans[index] != null) return error.DuplicateField;
        spans[index] = try remoteValueSpan(&scanner);
    }
    _ = try scanner.next();
    if (try scanner.next() != .end_of_document) return error.InvalidRemoteResponse;
    const Kind = enum { nodes, paths, bindings, aggregates };
    const kind = try record_reader.parseFromSliceLeaky(Kind, a, spans[0] orelse return error.MissingField, .{});
    const payload_index: usize = switch (kind) {
        .nodes => 1,
        .paths => 2,
        .bindings => 3,
        .aggregates => 4,
    };
    const payload = spans[payload_index] orelse return error.MissingField;
    inline for (fields, 0..) |_, i| if (spans[i] != null and i != 0 and i != payload_index and i != 6 and !(kind == .nodes and i == 5) and !(kind == .bindings and i == 7)) return error.UnknownField;
    const stats_span = spans[6] orelse return error.MissingField;
    const stats = if (kind == .nodes or kind == .bindings) try record_reader.parseFromSliceLeaky(indexes_openapi.GraphResultStats, a, stats_span, .{}) else exact: {
        const value = try record_reader.parseFromSliceLeaky(indexes_openapi.GraphExactResultStats, a, stats_span, .{});
        break :exact indexes_openapi.GraphResultStats{ .returned_items = value.returned_items, .truncated = false };
    };
    if (spans[7]) |computed| {
        var values_scanner = std.json.Scanner.initCompleteInput(scratch, computed);
        defer values_scanner.deinit();
        var value_arena = std.heap.ArenaAllocator.init(scratch);
        defer value_arena.deinit();
        if (try values_scanner.peekNextTokenType() == .null) {
            _ = try values_scanner.next();
        } else {
            try expectScanner(&values_scanner, .array_begin);
            while (try values_scanner.peekNextTokenType() != .array_end) {
                if (!value_arena.reset(.{ .retain_with_limit = 256 * 1024 })) _ = value_arena.reset(.free_all);
                _ = try record_reader.innerParse(std.json.ArrayHashMap(std.json.Value), value_arena.allocator(), &values_scanner, options);
            }
            _ = try values_scanner.next();
        }
        if (try values_scanner.next() != .end_of_document) return error.InvalidRemoteResponse;
    }
    var result: db_mod.types.GraphSearchResult = .{ .name = try alloc.dupe(u8, name), .hits = &.{}, .total_hits = 0 };
    errdefer result.deinit(alloc);
    result.truncated = stats.truncated;
    if (spans[5]) |status| result.metric_status = try parseRemoteGraphMetricStatusMap(alloc, try record_reader.parseFromSliceLeaky(?std.json.ArrayHashMap(indexes_openapi.GraphMetricStatus), a, status, .{}));
    if (kind == .aggregates) {
        const value = try record_reader.parseFromSliceLeaky(std.json.ArrayHashMap(indexes_openapi.GraphAggregateValue), a, payload, .{});
        if (value.map.count() == 0 or value.map.count() > graph_pattern_mod.max_count_aggregates) return error.InvalidRemoteResponse;
        result.aggregates = try parseRemoteGraphAggregates(alloc, value);
        if (!remoteGraphReturnedItemsMatch(stats.returned_items, result.aggregates.len)) return error.InvalidRemoteResponse;
        return result;
    }
    var rows = std.json.Scanner.initCompleteInput(scratch, payload);
    defer rows.deinit();
    if (try rows.next() != .array_begin) return error.UnexpectedToken;
    var row_arena = std.heap.ArenaAllocator.init(scratch);
    defer row_arena.deinit();
    var source_workspace: @import("antfly-json").ValueScanner = .init(@import("antfly_platform").allocator.reclaimingScratch(scratch));
    defer source_workspace.deinit();
    const node_count = if (kind == .nodes) try @import("graph_expand_decode.zig").countObjectRows(payload, 20) else 0;
    if (node_count > public_limits.max_graph_result_items) return error.InvalidRemoteResponse;
    var builder = @import("graph_expand_decode.zig").NodeBuilder{ .a = alloc, .total_rows = node_count };
    if (kind == .nodes) try builder.nodes.ensureTotalCapacityPrecise(alloc, node_count);
    defer builder.deinit();
    var nodes = std.ArrayListUnmanaged(graph_query_mod.GraphResultNode).empty;
    defer nodes.deinit(alloc);
    errdefer for (nodes.items) |*node| node.deinit(alloc);
    var hits = std.ArrayListUnmanaged(db_mod.types.SearchHit).empty;
    defer hits.deinit(alloc);
    errdefer for (hits.items) |*hit| hit.deinit(alloc);
    var paths = std.ArrayListUnmanaged(graph_paths.Path).empty;
    defer paths.deinit(alloc);
    errdefer for (paths.items) |path| graph_paths.freePath(alloc, path);
    var matches = std.ArrayListUnmanaged(db_mod.types.GraphPatternMatch).empty;
    defer matches.deinit(alloc);
    errdefer for (matches.items) |*match| match.deinit(alloc);
    var count: usize = 0;
    while (try rows.peekNextTokenType() != .array_end) {
        if (count >= public_limits.max_graph_result_items) return error.InvalidRemoteResponse;
        if (!row_arena.reset(.{ .retain_with_limit = 256 * 1024 })) _ = row_arena.reset(.free_all);
        const ra = row_arena.allocator();
        switch (kind) {
            .nodes => {
                var parsed_wire = try parseRemoteGraphNodeStreaming(alloc, &row_arena, &source_workspace, &rows, options);
                defer if (parsed_wire.document) |bytes| alloc.free(bytes);
                const wire = parsed_wire.node;
                var node = try parseRemoteGraphNodeWithKey(ra, wire.key, wire);
                defer node.deinit(ra);
                try builder.append(node);
                if (parsed_wire.document) |document| {
                    try hits.ensureUnusedCapacity(alloc, 1);
                    const id = try alloc.dupe(u8, wire.key);
                    errdefer alloc.free(id);
                    const table = if (wire.table) |value| try alloc.dupe(u8, value) else null;
                    hits.appendAssumeCapacity(.{ .id = id, .source_table = table, .stored_data = document });
                    parsed_wire.document = null;
                }
            },
            .paths => {
                const wire = try record_reader.innerParse(indexes_openapi.GraphPathResult, ra, &rows, options);
                var parsed = try parseRemoteGraphPathResultNodes(alloc, &.{wire});
                defer parsed.deinit(alloc);
                try nodes.appendSlice(alloc, parsed.nodes);
                alloc.free(parsed.nodes);
                parsed.nodes = &.{};
                try hits.appendSlice(alloc, parsed.hits);
                alloc.free(parsed.hits);
                parsed.hits = &.{};
                const values = try parseRemoteCanonicalGraphPathResults(alloc, &.{wire});
                errdefer {
                    for (values) |path| graph_paths.freePath(alloc, path);
                    alloc.free(values);
                }
                try paths.appendSlice(alloc, values);
                alloc.free(values);
            },
            .bindings => {
                const wire = try record_reader.innerParse(indexes_openapi.GraphResultRow, ra, &rows, options);
                var parsed = try parseRemoteGraphRows(alloc, &.{wire});
                defer parsed.deinit(alloc);
                try matches.appendSlice(alloc, parsed.matches);
                alloc.free(parsed.matches);
                parsed.matches = &.{};
                try hits.appendSlice(alloc, parsed.hits);
                alloc.free(parsed.hits);
                parsed.hits = &.{};
            },
            .aggregates => unreachable,
        }
        count += 1;
    }
    _ = try rows.next();
    if (try rows.next() != .end_of_document or !remoteGraphReturnedItemsMatch(stats.returned_items, count)) return error.InvalidRemoteResponse;
    if (kind == .nodes) {
        const owned = try builder.finish();
        result.nodes = owned.nodes;
        result.metric_columns = owned.metrics.columns;
        result.metric_values_slab = owned.metrics.values;
        result.metric_value_names = owned.metrics.names;
    } else result.nodes = try nodes.toOwnedSlice(alloc);
    result.paths = try paths.toOwnedSlice(alloc);
    result.matches = try matches.toOwnedSlice(alloc);
    result.hits = try hits.toOwnedSlice(alloc);
    result.total_hits = @intCast(count);
    return result;
}

pub fn parseRemoteGraphResults(
    alloc: std.mem.Allocator,
    value: std.json.ArrayHashMap(indexes_openapi.GraphResult),
) ![]db_mod.types.GraphSearchResult {
    if (value.map.count() > graph_query_mod.max_named_queries)
        return error.InvalidRemoteResponse;
    const results = try alloc.alloc(db_mod.types.GraphSearchResult, value.map.count());
    var initialized: usize = 0;
    errdefer {
        for (results[0..initialized]) |*graph_result| graph_result.deinit(alloc);
        alloc.free(results);
    }

    var it = value.map.iterator();
    while (it.next()) |entry| {
        const result_value = entry.value_ptr.*;
        // Inter-node responses are always canonical, even when the coordinator
        // is serving a legacy stateful client. Compatibility conversion occurs
        // once at public egress and never widens the trusted shard protocol.
        if (!graph_query_mod.isValidQueryName(entry.key_ptr.*))
            return error.InvalidRemoteResponse;
        const ResultView = struct {
            canonical_nodes: ?[]const indexes_openapi.GraphResultNode = null,
            canonical_path_results: ?[]const indexes_openapi.GraphPathResult = null,
            rows: ?[]const indexes_openapi.GraphResultRow = null,
            aggregates: ?std.json.ArrayHashMap(indexes_openapi.GraphAggregateValue) = null,
            metric_status: ?std.json.ArrayHashMap(indexes_openapi.GraphMetricStatus) = null,
            truncated: bool = false,
        };
        const view: ResultView = switch (result_value) {
            .graph_nodes_result => |result| blk: {
                if (result.nodes.len > public_limits.max_graph_result_items)
                    return error.InvalidRemoteResponse;
                if (!remoteGraphReturnedItemsMatch(result.stats.returned_items, result.nodes.len))
                    return error.InvalidRemoteResponse;
                break :blk .{
                    .canonical_nodes = result.nodes,
                    .metric_status = result.metric_status,
                    .truncated = result.stats.truncated,
                };
            },
            .graph_paths_result => |result| blk: {
                if (result.paths.len > public_limits.max_graph_result_items or
                    !remoteGraphReturnedItemsMatch(result.stats.returned_items, result.paths.len))
                    return error.InvalidRemoteResponse;
                break :blk .{ .canonical_path_results = result.paths };
            },
            .graph_bindings_result => |result| blk: {
                if (result.rows.len > public_limits.max_graph_result_items or
                    !remoteGraphReturnedItemsMatch(result.stats.returned_items, result.rows.len))
                    return error.InvalidRemoteResponse;
                break :blk .{
                    .rows = result.rows,
                    .truncated = result.stats.truncated,
                };
            },
            .graph_aggregates_result => |result| blk: {
                if (result.aggregates.map.count() == 0 or
                    result.aggregates.map.count() > graph_pattern_mod.max_count_aggregates or
                    !remoteGraphReturnedItemsMatch(result.stats.returned_items, result.aggregates.map.count()))
                    return error.InvalidRemoteResponse;
                break :blk .{
                    .aggregates = result.aggregates,
                    .truncated = false,
                };
            },
        };
        var parsed_nodes = if (view.canonical_nodes) |nodes_value|
            try parseRemoteGraphNodes(alloc, nodes_value)
        else if (view.canonical_path_results) |path_results|
            try parseRemoteGraphPathResultNodes(alloc, path_results)
        else
            ParsedRemoteGraphNodes{};
        errdefer parsed_nodes.deinit(alloc);
        var parsed_matches = if (view.rows) |rows_value|
            try parseRemoteGraphRows(alloc, rows_value)
        else
            ParsedRemoteGraphMatches{};
        errdefer parsed_matches.deinit(alloc);
        const paths: []graph_paths.Path = if (view.canonical_path_results) |path_results|
            try parseRemoteCanonicalGraphPathResults(alloc, path_results)
        else
            @constCast((&[_]graph_paths.Path{})[0..]);
        errdefer {
            for (paths) |path| graph_paths.freePath(alloc, path);
            if (paths.len > 0) alloc.free(paths);
        }
        const aggregates = if (view.aggregates) |aggregates_value|
            try parseRemoteGraphAggregates(alloc, aggregates_value)
        else
            @constCast((&[_]db_mod.types.GraphAggregateResult{})[0..]);
        errdefer {
            for (aggregates) |*aggregate| aggregate.deinit(alloc);
            if (aggregates.len > 0) alloc.free(aggregates);
        }
        const metric_status = try parseRemoteGraphMetricStatusMap(alloc, view.metric_status);
        errdefer db_mod.types.freeGraphMetricStatuses(alloc, metric_status);

        const joined_hits = try concatGraphResultHits(alloc, parsed_nodes.hits, parsed_matches.hits);
        errdefer {
            for (joined_hits) |*hit| hit.deinit(alloc);
            if (joined_hits.len > 0) alloc.free(joined_hits);
        }
        for (parsed_nodes.hits) |*hit| hit.deinit(alloc);
        if (parsed_nodes.hits.len > 0) alloc.free(parsed_nodes.hits);
        parsed_nodes.hits = &.{};
        for (parsed_matches.hits) |*hit| hit.deinit(alloc);
        if (parsed_matches.hits.len > 0) alloc.free(parsed_matches.hits);
        parsed_matches.hits = &.{};

        results[initialized] = .{
            .name = try alloc.dupe(u8, entry.key_ptr.*),
            .nodes = parsed_nodes.nodes,
            .metric_columns = parsed_nodes.metric_columns,
            .paths = paths,
            .matches = parsed_matches.matches,
            .aggregates = aggregates,
            .hits = joined_hits,
            .total_hits = @intCast(@max(parsed_nodes.nodes.len, @max(paths.len, parsed_matches.matches.len))),
            .metric_status = metric_status,
            .truncated = view.truncated,
        };
        initialized += 1;
    }

    return results;
}

pub fn remoteGraphReturnedItemsMatch(value: anytype, actual: usize) bool {
    const parsed = std.math.cast(usize, value) orelse return false;
    return parsed == actual;
}

pub fn parseRemoteGraphAggregates(
    alloc: std.mem.Allocator,
    value: std.json.ArrayHashMap(indexes_openapi.GraphAggregateValue),
) ![]db_mod.types.GraphAggregateResult {
    const aggregates = try alloc.alloc(db_mod.types.GraphAggregateResult, value.map.count());
    var initialized: usize = 0;
    errdefer {
        for (aggregates[0..initialized]) |*aggregate| aggregate.deinit(alloc);
        alloc.free(aggregates);
    }
    var it = value.map.iterator();
    while (it.next()) |entry| {
        if (!graph_query_mod.isValidIdentifier(entry.key_ptr.*) or !entry.value_ptr.exact)
            return error.InvalidRemoteResponse;
        const parsed_value = std.fmt.parseInt(u128, entry.value_ptr.value, 10) catch return error.InvalidRemoteResponse;
        aggregates[initialized] = .{
            .name = try alloc.dupe(u8, entry.key_ptr.*),
            .value = parsed_value,
            .exact = entry.value_ptr.exact,
        };
        initialized += 1;
    }
    return aggregates;
}

pub const ParsedRemoteGraphNodes = struct {
    nodes: []graph_query_mod.GraphResultNode = &.{},
    hits: []db_mod.types.SearchHit = &.{},
    metric_columns: ?*graph_query_mod.GraphMetricColumns = null,

    pub fn deinit(self: ParsedRemoteGraphNodes, alloc: std.mem.Allocator) void {
        for (self.nodes) |*node| node.deinit(alloc);
        if (self.nodes.len > 0) alloc.free(self.nodes);
        if (self.metric_columns) |owner| owner.deinit(alloc);
        for (self.hits) |*hit| hit.deinit(alloc);
        if (self.hits.len > 0) alloc.free(self.hits);
    }
};

pub const ParsedRemoteGraphMatches = struct {
    matches: []db_mod.types.GraphPatternMatch = &.{},
    hits: []db_mod.types.SearchHit = &.{},

    pub fn deinit(self: ParsedRemoteGraphMatches, alloc: std.mem.Allocator) void {
        for (self.matches) |*match| match.deinit(alloc);
        if (self.matches.len > 0) alloc.free(self.matches);
        for (self.hits) |*hit| hit.deinit(alloc);
        if (self.hits.len > 0) alloc.free(self.hits);
    }
};

// A wire node may omit metrics entirely or use a different dictionary. Keep
// that compatibility path, but decode uniform projections directly into their
// final column owner without per-node values or duplicated names.
fn parseRemoteUniformMetricColumns(alloc: std.mem.Allocator, nodes: []const indexes_openapi.GraphResultNode) !?*graph_query_mod.GraphMetricColumns {
    if (nodes.len == 0) return null;
    const first = nodes[0].metrics orelse return null;
    const width = first.map.count();
    if (width == 0) return null;
    if (width > graph_query_mod.graph_metric_projection_limit) return error.InvalidRemoteResponse;
    for (nodes) |node| {
        const metrics = node.metrics orelse return null;
        if (metrics.map.count() != width) return null;
        for (first.map.keys()) |name| if (!metrics.map.contains(name)) return null;
    }
    const owner = try alloc.create(graph_query_mod.GraphMetricColumns);
    errdefer alloc.destroy(owner);
    const names = try alloc.alloc([]u8, width);
    var initialized: usize = 0;
    errdefer {
        for (names[0..initialized]) |name| alloc.free(name);
        alloc.free(names);
    }
    const scores = try alloc.alloc(f64, try std.math.mul(usize, width, nodes.len));
    errdefer alloc.free(scores);
    for (first.map.keys(), names, 0..) |name, *owned, column| {
        if (!graph_query_mod.isValidIdentifier(name)) return error.InvalidRemoteResponse;
        owned.* = try alloc.dupe(u8, name);
        initialized += 1;
        for (nodes, 0..) |node, row| {
            const score: f64 = switch (node.metrics.?.map.get(name).?) {
                .null => std.math.nan(f64),
                .integer => |value| @floatFromInt(value),
                .float => |value| blk: {
                    if (!std.math.isFinite(value)) return error.InvalidRemoteResponse;
                    break :blk value;
                },
                else => return error.InvalidRemoteResponse,
            };
            scores[column * nodes.len + row] = score;
        }
    }
    owner.* = .{ .names = names, .scores = scores, .rows = nodes.len };
    return owner;
}

pub fn parseRemoteGraphNodes(
    alloc: std.mem.Allocator,
    value: []const indexes_openapi.GraphResultNode,
) !ParsedRemoteGraphNodes {
    if (value.len > public_limits.max_graph_result_items)
        return error.InvalidRemoteResponse;
    const metric_columns = try parseRemoteUniformMetricColumns(alloc, value);
    errdefer if (metric_columns) |owner| owner.deinit(alloc);
    const nodes = try alloc.alloc(graph_query_mod.GraphResultNode, value.len);
    var initialized: usize = 0;
    errdefer {
        for (nodes[0..initialized]) |*node| node.deinit(alloc);
        alloc.free(nodes);
    }
    var hits = std.ArrayListUnmanaged(db_mod.types.SearchHit).empty;
    errdefer {
        for (hits.items) |*hit| hit.deinit(alloc);
        hits.deinit(alloc);
    }

    for (value, 0..) |item, i| {
        var payload = item;
        if (metric_columns != null) payload.metrics = null;
        nodes[i] = try parseRemoteGraphNodeWithKey(alloc, item.key, payload);
        nodes[i].metric_columns = metric_columns;
        nodes[i].metric_row = @intCast(i);
        initialized += 1;
        if (item.document) |document| {
            try appendRemoteGraphDocumentHit(alloc, &hits, item.key, item.table, document);
        }
    }
    return .{
        .nodes = nodes,
        .metric_columns = metric_columns,
        .hits = try hits.toOwnedSlice(alloc),
    };
}

pub fn parseRemoteGraphPathResultNodes(
    alloc: std.mem.Allocator,
    value: []const indexes_openapi.GraphPathResult,
) !ParsedRemoteGraphNodes {
    const nodes = try alloc.alloc(graph_query_mod.GraphResultNode, value.len);
    var initialized: usize = 0;
    errdefer {
        for (nodes[0..initialized]) |*node| node.deinit(alloc);
        if (nodes.len > 0) alloc.free(nodes);
    }
    var hits = std.ArrayListUnmanaged(db_mod.types.SearchHit).empty;
    errdefer {
        for (hits.items) |*hit| hit.deinit(alloc);
        hits.deinit(alloc);
    }
    for (value, 0..) |item, i| {
        if (item.path.nodes.len == 0) return error.InvalidRemoteResponse;
        const terminal = item.path.nodes[item.path.nodes.len - 1];
        nodes[i] = try parseRemoteGraphNodeWithKey(alloc, terminal.key, .{
            .key = terminal.key,
            .table = terminal.table,
            .depth = item.path.length,
            .document = item.document,
        });
        initialized += 1;
        if (item.document) |document|
            try appendRemoteGraphDocumentHit(alloc, &hits, terminal.key, terminal.table, document);
    }
    return .{ .nodes = nodes, .hits = try hits.toOwnedSlice(alloc) };
}

pub const OwnedRemoteGraphNodePath = struct {
    nodes: [][]const u8,
    tables: ?[]const ?[]const u8,

    pub fn deinit(self: OwnedRemoteGraphNodePath, alloc: std.mem.Allocator) void {
        freeRemoteGraphNodePath(alloc, self.nodes);
        if (self.tables) |tables| {
            for (tables) |table| if (table) |value| alloc.free(value);
            if (tables.len > 0) alloc.free(tables);
        }
    }
};

pub fn cloneRemoteCanonicalGraphNodePath(
    alloc: std.mem.Allocator,
    value: []const indexes_openapi.GraphPathEndpoint,
) !OwnedRemoteGraphNodePath {
    const nodes = try alloc.alloc([]const u8, value.len);
    var initialized_nodes: usize = 0;
    errdefer {
        for (nodes[0..initialized_nodes]) |node| alloc.free(node);
        if (nodes.len > 0) alloc.free(nodes);
    }
    const tables = try alloc.alloc(?[]const u8, value.len);
    @memset(tables, null);
    var initialized_tables: usize = 0;
    errdefer {
        for (tables[0..initialized_tables]) |table| if (table) |item| alloc.free(item);
        if (tables.len > 0) alloc.free(tables);
    }
    var has_qualified_identity = false;
    for (value, 0..) |endpoint, i| {
        nodes[i] = try alloc.dupe(u8, endpoint.key);
        initialized_nodes += 1;
        tables[i] = if (endpoint.table) |table| blk: {
            has_qualified_identity = true;
            break :blk try alloc.dupe(u8, table);
        } else null;
        initialized_tables += 1;
    }
    if (!has_qualified_identity) {
        if (tables.len > 0) alloc.free(tables);
        return .{ .nodes = nodes, .tables = null };
    }
    return .{ .nodes = nodes, .tables = tables };
}

pub fn parseRemoteGraphNodeWithKey(
    alloc: std.mem.Allocator,
    key: []const u8,
    item: indexes_openapi.GraphResultNode,
) !graph_query_mod.GraphResultNode {
    try validateRemoteCanonicalGraphIdentity(key, item.table);
    const depth = std.math.cast(u32, item.depth) orelse return error.InvalidRemoteResponse;
    if (depth > graph_pattern_mod.max_pattern_hops) return error.InvalidRemoteResponse;
    const distance: f64 = @floatFromInt(depth);
    if (item.path) |path| {
        try validateRemoteCanonicalGraphPathNodes(path);
        if (depth != path.len - 1 or !graphPathEndpointEql(path[path.len - 1], .{
            .key = key,
            .table = item.table,
        })) return error.InvalidRemoteResponse;
    }
    const owned_key = try alloc.dupe(u8, key);
    errdefer alloc.free(owned_key);
    const owned_table = if (item.table) |table| try alloc.dupe(u8, table) else null;
    errdefer if (owned_table) |table| alloc.free(table);
    const owned_path = if (item.path) |value| try cloneRemoteCanonicalGraphNodePath(alloc, value) else null;
    errdefer if (owned_path) |value| value.deinit(alloc);
    const path_edges = if (item.path_edges) |value| blk: {
        const path = item.path orelse return error.InvalidRemoteResponse;
        try validateRemoteCanonicalGraphPathEdges(path, value);
        break :blk try cloneRemoteCanonicalGraphNodePathEdges(alloc, value);
    } else null;
    errdefer if (path_edges) |value| freeRemoteGraphNodePathEdges(alloc, value);
    const provenance = if (item.provenance) |value| try cloneRemoteGraphNodePath(alloc, value) else null;
    errdefer if (provenance) |value| freeRemoteGraphNodePath(alloc, value);
    const metrics = try parseRemoteGraphMetricValues(alloc, item.metrics);
    errdefer {
        for (metrics) |*metric| metric.deinit(alloc);
        if (metrics.len > 0) alloc.free(metrics);
    }
    return .{
        .key = owned_key,
        .table = owned_table,
        .depth = depth,
        .distance = distance,
        .path = if (owned_path) |value| value.nodes else null,
        .path_tables = if (owned_path) |value| value.tables else null,
        .path_edges = path_edges,
        .provenance = provenance,
        .metrics = metrics,
    };
}

pub fn remoteGraphDocumentHit(
    alloc: std.mem.Allocator,
    key: []const u8,
    table: ?[]const u8,
    document: std.json.ArrayHashMap(std.json.Value),
) !db_mod.types.SearchHit {
    const id = try alloc.dupe(u8, key);
    errdefer alloc.free(id);
    const source_table = if (table) |value| try alloc.dupe(u8, value) else null;
    errdefer if (source_table) |value| alloc.free(value);
    const stored_data = try std.fmt.allocPrint(alloc, "{f}", .{std.json.fmt(document, .{})});
    errdefer alloc.free(stored_data);
    return .{ .id = id, .source_table = source_table, .score = null, .stored_data = stored_data };
}

pub fn appendRemoteGraphDocumentHit(
    alloc: std.mem.Allocator,
    hits: *std.ArrayListUnmanaged(db_mod.types.SearchHit),
    key: []const u8,
    table: ?[]const u8,
    document: std.json.ArrayHashMap(std.json.Value),
) !void {
    var hit = try remoteGraphDocumentHit(alloc, key, table, document);
    errdefer hit.deinit(alloc);
    try hits.append(alloc, hit);
}

pub fn appendRemoteGraphBinding(
    alloc: std.mem.Allocator,
    bindings: *std.ArrayListUnmanaged(db_mod.types.GraphPatternBinding),
    alias: []const u8,
    node_value: indexes_openapi.GraphBindingNode,
) !void {
    try bindings.ensureUnusedCapacity(alloc, 1);
    const owned_alias = try alloc.dupe(u8, alias);
    errdefer alloc.free(owned_alias);
    try validateRemoteCanonicalGraphIdentity(node_value.key, node_value.table);
    const owned_key = try alloc.dupe(u8, node_value.key);
    errdefer alloc.free(owned_key);
    const owned_table = if (node_value.table) |table| try alloc.dupe(u8, table) else null;
    errdefer if (owned_table) |table| alloc.free(table);
    const node = graph_query_mod.GraphResultNode{
        .key = owned_key,
        .table = owned_table,
        .depth = 0,
        .distance = 0,
    };
    bindings.appendAssumeCapacity(.{ .alias = owned_alias, .node = node });
}

pub fn parseRemoteGraphRows(
    alloc: std.mem.Allocator,
    value: []const indexes_openapi.GraphResultRow,
) !ParsedRemoteGraphMatches {
    if (value.len > public_limits.max_graph_result_items)
        return error.InvalidRemoteResponse;
    const matches = try alloc.alloc(db_mod.types.GraphPatternMatch, value.len);
    var initialized_matches: usize = 0;
    errdefer {
        for (matches[0..initialized_matches]) |*match| match.deinit(alloc);
        if (matches.len > 0) alloc.free(matches);
    }
    var hits = std.ArrayListUnmanaged(db_mod.types.SearchHit).empty;
    errdefer {
        for (hits.items) |*hit| hit.deinit(alloc);
        hits.deinit(alloc);
    }
    for (value, 0..) |row, i| {
        if (row.map.count() > graph_pattern_mod.max_conjunctive_nodes)
            return error.InvalidRemoteResponse;
        var bindings = std.ArrayListUnmanaged(db_mod.types.GraphPatternBinding).empty;
        errdefer {
            for (bindings.items) |*binding| binding.deinit(alloc);
            bindings.deinit(alloc);
        }
        var null_aliases = std.ArrayListUnmanaged([]u8).empty;
        errdefer {
            for (null_aliases.items) |alias| alloc.free(alias);
            null_aliases.deinit(alloc);
        }
        var it = row.map.iterator();
        while (it.next()) |entry| {
            if (!graph_query_mod.isValidIdentifier(entry.key_ptr.*))
                return error.InvalidRemoteResponse;
            const node_value = entry.value_ptr.* orelse {
                const alias = try alloc.dupe(u8, entry.key_ptr.*);
                errdefer alloc.free(alias);
                try null_aliases.append(alloc, alias);
                continue;
            };
            try appendRemoteGraphBinding(alloc, &bindings, entry.key_ptr.*, node_value);
            if (node_value.document) |document| {
                try appendRemoteGraphDocumentHit(alloc, &hits, node_value.key, node_value.table, document);
            }
        }
        const owned_bindings = try bindings.toOwnedSlice(alloc);
        errdefer {
            for (owned_bindings) |*binding| binding.deinit(alloc);
            if (owned_bindings.len > 0) alloc.free(owned_bindings);
        }
        const owned_null_aliases = try null_aliases.toOwnedSlice(alloc);
        errdefer {
            for (owned_null_aliases) |alias| alloc.free(alias);
            if (owned_null_aliases.len > 0) alloc.free(owned_null_aliases);
        }
        matches[i] = .{
            .bindings = owned_bindings,
            .path = &.{},
            .null_aliases = owned_null_aliases,
        };
        initialized_matches += 1;
    }
    return .{ .matches = matches, .hits = try hits.toOwnedSlice(alloc) };
}

pub fn concatGraphResultHits(
    alloc: std.mem.Allocator,
    left: []db_mod.types.SearchHit,
    right: []db_mod.types.SearchHit,
) ![]db_mod.types.SearchHit {
    const out = try alloc.alloc(db_mod.types.SearchHit, left.len + right.len);
    var initialized: usize = 0;
    errdefer {
        for (out[0..initialized]) |*hit| hit.deinit(alloc);
        if (out.len > 0) alloc.free(out);
    }
    for (left) |hit| {
        out[initialized] = try hit.clone(alloc);
        initialized += 1;
    }
    for (right) |hit| {
        out[initialized] = try hit.clone(alloc);
        initialized += 1;
    }
    return out;
}

pub fn cloneRemoteGraphNodePath(alloc: std.mem.Allocator, value: []const []const u8) ![][]const u8 {
    const out = try alloc.alloc([]const u8, value.len);
    var initialized: usize = 0;
    errdefer {
        for (out[0..initialized]) |item| alloc.free(item);
        alloc.free(out);
    }
    for (value, 0..) |item, i| {
        out[i] = try alloc.dupe(u8, item);
        initialized += 1;
    }
    return out;
}

pub fn freeRemoteGraphNodePath(alloc: std.mem.Allocator, value: []const []const u8) void {
    for (value) |item| alloc.free(item);
    if (value.len > 0) alloc.free(value);
}

pub fn cloneRemoteCanonicalGraphNodePathEdges(
    alloc: std.mem.Allocator,
    value: []const indexes_openapi.GraphPathEdge,
) ![]graph_query_mod.PathEdgeInfo {
    const edges = try alloc.alloc(graph_query_mod.PathEdgeInfo, value.len);
    var initialized: usize = 0;
    errdefer freeRemoteGraphNodePathEdgeItems(alloc, edges, initialized);
    for (value, 0..) |item, i| {
        const source_key = if (item.direction == .out) item.from.key else item.to.key;
        const target_key = if (item.direction == .out) item.to.key else item.from.key;
        const source = try alloc.dupe(u8, source_key);
        errdefer alloc.free(source);
        const target = try alloc.dupe(u8, target_key);
        errdefer alloc.free(target);
        const edge_type = try alloc.dupe(u8, item.type);
        errdefer alloc.free(edge_type);
        const edge_id = if (item.edge_id) |id| try alloc.dupe(u8, id) else "";
        errdefer if (edge_id.len > 0) alloc.free(edge_id);
        const owner_document = if (item.owner_document) |owner| try alloc.dupe(u8, owner) else "";
        errdefer if (owner_document.len > 0) alloc.free(owner_document);
        const metadata = if (item.metadata) |metadata| try std.json.Stringify.valueAlloc(alloc, metadata, .{}) else "";
        errdefer if (metadata.len > 0) alloc.free(metadata);
        edges[i] = .{
            .source = source,
            .target = target,
            .edge_type = edge_type,
            .weight = item.weight,
            .edge_id = edge_id,
            .owner_document = owner_document,
            .metadata = metadata,
            .traversal_direction = switch (item.direction) {
                .out => .out,
                .in => .in,
            },
        };
        initialized += 1;
    }
    return edges;
}

pub fn freeRemoteGraphNodePathEdgeItems(
    alloc: std.mem.Allocator,
    edges: []const graph_query_mod.PathEdgeInfo,
    initialized: usize,
) void {
    for (edges[0..initialized]) |edge| {
        alloc.free(edge.source);
        alloc.free(edge.target);
        alloc.free(edge.edge_type);
        if (edge.edge_id.len > 0) alloc.free(edge.edge_id);
        if (edge.owner_document.len > 0) alloc.free(edge.owner_document);
        if (edge.metadata.len > 0) alloc.free(edge.metadata);
    }
    if (edges.len > 0) alloc.free(edges);
}

pub fn freeRemoteGraphNodePathEdges(alloc: std.mem.Allocator, edges: []const graph_query_mod.PathEdgeInfo) void {
    freeRemoteGraphNodePathEdgeItems(alloc, edges, edges.len);
}

pub fn parseRemoteCanonicalGraphPathResults(
    alloc: std.mem.Allocator,
    value: []const indexes_openapi.GraphPathResult,
) ![]graph_paths.Path {
    const paths = try alloc.alloc(graph_paths.Path, value.len);
    var initialized: usize = 0;
    errdefer {
        for (paths[0..initialized]) |path| graph_paths.freePath(alloc, path);
        if (paths.len > 0) alloc.free(paths);
    }
    for (value, 0..) |item, i| {
        paths[i] = try parseRemoteCanonicalGraphPath(alloc, item.path);
        initialized += 1;
    }
    return paths;
}

pub fn parseRemoteCanonicalGraphPath(
    alloc: std.mem.Allocator,
    item: indexes_openapi.GraphPath,
) !graph_paths.Path {
    if (item.length < 0 or item.length > graph_pattern_mod.max_pattern_hops or
        @as(u64, @intCast(item.length)) != item.edges.len)
        return error.InvalidRemoteResponse;
    try validateRemoteCanonicalGraphPathScores(item);
    const nodes = try alloc.alloc([]const u8, item.nodes.len);
    var initialized_nodes: usize = 0;
    errdefer {
        for (nodes[0..initialized_nodes]) |node| alloc.free(node);
        alloc.free(nodes);
    }
    const has_qualified_node = for (item.nodes) |node| {
        if (node.table != null) break true;
    } else false;
    const node_tables: []?[]const u8 = if (has_qualified_node)
        try alloc.alloc(?[]const u8, item.nodes.len)
    else
        @constCast((&[_]?[]const u8{})[0..]);
    if (node_tables.len > 0) @memset(node_tables, null);
    var initialized_tables: usize = 0;
    errdefer {
        for (node_tables[0..initialized_tables]) |table| if (table) |value| alloc.free(value);
        if (node_tables.len > 0) alloc.free(node_tables);
    }
    for (item.nodes, 0..) |node, i| {
        nodes[i] = try alloc.dupe(u8, node.key);
        initialized_nodes += 1;
        if (has_qualified_node) {
            node_tables[i] = if (node.table) |table| try alloc.dupe(u8, table) else null;
            initialized_tables += 1;
        }
    }
    try validateRemoteCanonicalGraphPathEdges(item.nodes, item.edges);
    const edges = try parseRemoteCanonicalPathEdges(alloc, item.edges);
    errdefer {
        for (edges) |edge| {
            alloc.free(edge.source);
            alloc.free(edge.target);
            alloc.free(edge.edge_type);
            if (edge.edge_id.len > 0) alloc.free(edge.edge_id);
            if (edge.owner_document.len > 0) alloc.free(edge.owner_document);
            if (edge.metadata.len > 0) alloc.free(edge.metadata);
        }
        alloc.free(edges);
    }
    return .{
        .nodes = nodes,
        .node_tables = node_tables,
        .edges = edges,
        .total_weight = item.weight_sum,
        .length = std.math.cast(u32, item.length) orelse return error.InvalidRemoteResponse,
    };
}

pub fn validateRemoteCanonicalGraphPathScores(item: indexes_openapi.GraphPath) !void {
    if (!std.math.isFinite(item.weight_sum) or !std.math.isFinite(item.objective_value))
        return error.InvalidRemoteResponse;
    var sum: f64 = 0;
    var product: f64 = 1;
    for (item.edges) |edge| {
        graph_edge_weight.validateStored(edge.weight) catch return error.InvalidRemoteResponse;
        switch (item.objective) {
            .min_hops => {},
            .min_weight_sum => _ = graph_paths.pathEdgeCost(.min_weight, edge.weight) catch
                return error.InvalidRemoteResponse,
            .max_weight_product => _ = graph_paths.pathEdgeCost(.max_weight, edge.weight) catch
                return error.InvalidRemoteResponse,
        }
        sum += edge.weight;
        if (!std.math.isFinite(sum)) return error.InvalidRemoteResponse;
        if (item.objective == .max_weight_product) {
            product *= edge.weight;
            if (!std.math.isFinite(product)) return error.InvalidRemoteResponse;
        }
    }
    if (!graphPathScoreEql(item.weight_sum, sum)) return error.InvalidRemoteResponse;
    const objective: f64 = switch (item.objective) {
        .min_hops => @floatFromInt(item.edges.len),
        .min_weight_sum => sum,
        .max_weight_product => product,
    };
    if (!std.math.isFinite(objective) or !graphPathScoreEql(item.objective_value, objective))
        return error.InvalidRemoteResponse;
}

pub fn graphPathScoreEql(left: f64, right: f64) bool {
    if (!std.math.isFinite(left) or !std.math.isFinite(right)) return false;
    const scale = @max(@as(f64, 1), @max(@abs(left), @abs(right)));
    return @abs(left - right) <= 1e-12 * scale;
}

pub fn parseRemoteCanonicalPathEdges(
    alloc: std.mem.Allocator,
    value: []const indexes_openapi.GraphPathEdge,
) ![]graph_paths.PathEdge {
    const edges = try alloc.alloc(graph_paths.PathEdge, value.len);
    var initialized: usize = 0;
    errdefer {
        for (edges[0..initialized]) |edge| {
            alloc.free(edge.source);
            alloc.free(edge.target);
            alloc.free(edge.edge_type);
            if (edge.edge_id.len > 0) alloc.free(edge.edge_id);
            if (edge.owner_document.len > 0) alloc.free(edge.owner_document);
            if (edge.metadata.len > 0) alloc.free(edge.metadata);
        }
        if (edges.len > 0) alloc.free(edges);
    }
    for (value, 0..) |item, i| {
        const source_key = if (item.direction == .out) item.from.key else item.to.key;
        const target_key = if (item.direction == .out) item.to.key else item.from.key;
        const source = try alloc.dupe(u8, source_key);
        errdefer alloc.free(source);
        const target = try alloc.dupe(u8, target_key);
        errdefer alloc.free(target);
        const edge_type = try alloc.dupe(u8, item.type);
        errdefer alloc.free(edge_type);
        const edge_id = if (item.edge_id) |id| try alloc.dupe(u8, id) else "";
        errdefer if (edge_id.len > 0) alloc.free(edge_id);
        const owner_document = if (item.owner_document) |owner| try alloc.dupe(u8, owner) else "";
        errdefer if (owner_document.len > 0) alloc.free(owner_document);
        const metadata = if (item.metadata) |metadata| try std.json.Stringify.valueAlloc(alloc, metadata, .{}) else "";
        errdefer if (metadata.len > 0) alloc.free(metadata);
        edges[i] = .{
            .source = source,
            .target = target,
            .edge_type = edge_type,
            .weight = item.weight,
            .edge_id = edge_id,
            .owner_document = owner_document,
            .metadata = metadata,
            .traversal_direction = switch (item.direction) {
                .out => .out,
                .in => .in,
            },
        };
        initialized += 1;
    }
    return edges;
}

pub fn validateRemoteCanonicalGraphPathEdges(
    nodes: []const indexes_openapi.GraphPathEndpoint,
    edges: []const indexes_openapi.GraphPathEdge,
) !void {
    try validateRemoteCanonicalGraphPathNodes(nodes);
    if (edges.len != nodes.len - 1) return error.InvalidRemoteResponse;
    for (edges, 0..) |edge, i| {
        graph_edge_type.validateStored(edge.type) catch return error.InvalidRemoteResponse;
        graph_edge_weight.validateStored(edge.weight) catch return error.InvalidRemoteResponse;
        try validateRemoteCanonicalGraphIdentity(edge.from.key, edge.from.table);
        try validateRemoteCanonicalGraphIdentity(edge.to.key, edge.to.table);
        if (!graphPathEndpointEql(edge.from, nodes[i]) or
            !graphPathEndpointEql(edge.to, nodes[i + 1]))
            return error.InvalidRemoteResponse;
    }
}

pub fn validateRemoteCanonicalGraphPathNodes(
    nodes: []const indexes_openapi.GraphPathEndpoint,
) !void {
    if (nodes.len == 0 or nodes.len > graph_pattern_mod.max_pattern_hops + 1)
        return error.InvalidRemoteResponse;
    for (nodes) |node| try validateRemoteCanonicalGraphIdentity(node.key, node.table);
}

pub fn validateRemoteCanonicalGraphIdentity(key: []const u8, table: ?[]const u8) !void {
    if (key.len == 0) return error.InvalidRemoteResponse;
    if (table) |value| if (value.len == 0) return error.InvalidRemoteResponse;
}

pub fn graphPathEndpointEql(
    left: indexes_openapi.GraphPathEndpoint,
    right: indexes_openapi.GraphPathEndpoint,
) bool {
    return graph_node_identity.equal(
        .{ .table = left.table, .key = left.key },
        .{ .table = right.table, .key = right.key },
    );
}

pub fn appendJsonFieldF32(
    alloc: std.mem.Allocator,
    out: *std.ArrayListUnmanaged(u8),
    first: *bool,
    name: []const u8,
    value: f32,
) !void {
    try appendJsonFieldName(alloc, out, first, name);
    try out.print(alloc, "{d}", .{value});
}

pub fn appendJsonFieldF64(
    alloc: std.mem.Allocator,
    out: *std.ArrayListUnmanaged(u8),
    first: *bool,
    name: []const u8,
    value: f64,
) !void {
    try appendJsonFieldName(alloc, out, first, name);
    try out.print(alloc, "{d}", .{value});
}

pub fn appendJsonFieldBool(
    alloc: std.mem.Allocator,
    out: *std.ArrayListUnmanaged(u8),
    first: *bool,
    name: []const u8,
    value: bool,
) !void {
    try appendJsonFieldName(alloc, out, first, name);
    try out.appendSlice(alloc, if (value) "true" else "false");
}

pub fn appendJsonFieldNames(
    alloc: std.mem.Allocator,
    out: *std.ArrayListUnmanaged(u8),
    first: *bool,
    name: []const u8,
    fields: []const []const u8,
) !void {
    try appendJsonFieldName(alloc, out, first, name);
    try out.append(alloc, '[');
    for (fields, 0..) |field, i| {
        if (i > 0) try out.append(alloc, ',');
        try appendJsonString(alloc, out, field);
    }
    try out.append(alloc, ']');
}

pub fn appendJsonStringArray(
    alloc: std.mem.Allocator,
    out: *std.ArrayListUnmanaged(u8),
    values: []const []const u8,
) !void {
    try out.append(alloc, '[');
    for (values, 0..) |value, i| {
        if (i > 0) try out.append(alloc, ',');
        try appendJsonString(alloc, out, value);
    }
    try out.append(alloc, ']');
}

pub fn appendRelationalScanLine(alloc: std.mem.Allocator, out: *std.ArrayListUnmanaged(u8), entry: db_mod.types.ScanVisitEntry, schema_version: u32) !void {
    const projected = entry.document_json orelse "{}";
    if (out.items.len +| projected.len +| entry.id.len > 16 * 1024 * 1024) return error.RelationalRowsOutputBudgetExceeded;
    const header = try std.fmt.allocPrint(alloc, "{{\"_id\":{f},\"version\":\"{d}\",\"schema_version\":{d},\"row\":", .{ std.json.fmt(entry.id, .{}), entry.hash, schema_version });
    defer alloc.free(header);
    const cursor_bytes = if (entry.relational_cursor) |cursor| cursor.len +| 12 else @as(usize, 0);
    const null_fields = if (entry.json_null_fields.len != 0) try std.json.Stringify.valueAlloc(alloc, entry.json_null_fields, .{}) else null;
    defer if (null_fields) |bytes| alloc.free(bytes);
    const null_bytes = if (null_fields) |bytes| bytes.len +| 20 else @as(usize, 0);
    if (header.len +| projected.len +| cursor_bytes +| null_bytes +| 2 > (16 * 1024 * 1024) -| out.items.len) return error.RelationalRowsOutputBudgetExceeded;
    try out.appendSlice(alloc, header);
    try out.appendSlice(alloc, projected);
    if (null_fields) |bytes| {
        try out.appendSlice(alloc, ",\"json_null_fields\":");
        try out.appendSlice(alloc, bytes);
    }
    if (entry.relational_cursor) |cursor| {
        try out.appendSlice(alloc, ",\"cursor\":");
        try appendJsonString(alloc, out, cursor);
    }
    try out.appendSlice(alloc, "}\n");
}

pub fn appendScanLine(
    alloc: std.mem.Allocator,
    out: *std.ArrayListUnmanaged(u8),
    key: []const u8,
    projected_json: ?[]const u8,
    content_hash: ?db_mod.types.DocumentContentHash,
) !void {
    const escaped_key = try std.fmt.allocPrint(alloc, "{f}", .{std.json.fmt(key, .{})});
    defer alloc.free(escaped_key);

    try out.appendSlice(alloc, "{\"_id\":");
    try out.appendSlice(alloc, escaped_key);
    if (content_hash) |digest| {
        const encoded = std.fmt.bytesToHex(digest, .lower);
        try out.appendSlice(alloc, ",\"_content_hash\":\"");
        try out.appendSlice(alloc, &encoded);
        try out.append(alloc, '\"');
    }
    if (projected_json) |json| {
        try appendScanProjectedFields(alloc, out, json);
    } else {
        try out.append(alloc, '}');
    }
    try out.append(alloc, '\n');
}

pub fn appendScanProjectedFields(
    alloc: std.mem.Allocator,
    out: *std.ArrayListUnmanaged(u8),
    projected_json: []const u8,
) !void {
    if (projected_json.len < 2 or projected_json[0] != '{' or projected_json[projected_json.len - 1] != '}') return error.InvalidProjectedDocumentJson;
    if (projected_json.len == 2) {
        try out.append(alloc, '}');
        return;
    }

    if (std.mem.indexOf(u8, projected_json, "\"_id\"") == null) {
        try out.append(alloc, ',');
        try out.appendSlice(alloc, projected_json[1..]);
        return;
    }

    var parsed = std.json.parseFromSlice(std.json.Value, alloc, projected_json, .{}) catch return error.InvalidProjectedDocumentJson;
    defer parsed.deinit();
    if (parsed.value != .object) return error.InvalidProjectedDocumentJson;

    var it = parsed.value.object.iterator();
    while (it.next()) |entry| {
        if (std.mem.eql(u8, entry.key_ptr.*, "_id")) continue;
        try out.append(alloc, ',');
        try appendJsonString(alloc, out, entry.key_ptr.*);
        try out.append(alloc, ':');
        const encoded_value = try std.json.Stringify.valueAlloc(alloc, entry.value_ptr.*, .{});
        defer alloc.free(encoded_value);
        try out.appendSlice(alloc, encoded_value);
    }
    try out.append(alloc, '}');
}

pub const CivilDate = struct {
    year: i64,
    month: i64,
    day: i64,
};

pub fn formatRfc3339Ns(alloc: std.mem.Allocator, value_ns: i128) ![]u8 {
    const text = try @import("../datetime.zig").formatDateTimeSignedNsAlloc(alloc, value_ns);
    if (@mod(value_ns, std.time.ns_per_s) != 0) return text;
    defer alloc.free(text);
    return try std.fmt.allocPrint(alloc, "{s}Z", .{text[0..19]});
}

pub fn civilFromDays(days_since_epoch: i64) CivilDate {
    const z = days_since_epoch + 719_468;
    const era = @divFloor(if (z >= 0) z else z - 146_096, 146_097);
    const doe = z - era * 146_097;
    const yoe = @divFloor(doe - @divFloor(doe, 1_460) + @divFloor(doe, 36_524) - @divFloor(doe, 146_096), 365);
    const y = yoe + era * 400;
    const doy = doe - (365 * yoe + @divFloor(yoe, 4) - @divFloor(yoe, 100));
    const mp = @divFloor(5 * doy + 2, 153);
    const day = doy - @divFloor(153 * mp + 2, 5) + 1;
    const month = mp + (if (mp < 10) @as(i64, 3) else @as(i64, -9));
    const year = y + (if (month <= 2) @as(i64, 1) else @as(i64, 0));
    return .{ .year = year, .month = month, .day = day };
}

pub fn parseRemoteGraphMetricValues(
    alloc: std.mem.Allocator,
    maybe_metrics: ?std.json.ArrayHashMap(std.json.Value),
) ![]graph_query_mod.GraphMetricValue {
    const values = maybe_metrics orelse return &.{};
    if (values.map.count() > graph_query_mod.graph_metric_projection_limit)
        return error.InvalidRemoteResponse;
    const metrics = try alloc.alloc(graph_query_mod.GraphMetricValue, values.map.count());
    var initialized: usize = 0;
    errdefer {
        for (metrics[0..initialized]) |*metric| metric.deinit(alloc);
        if (metrics.len > 0) alloc.free(metrics);
    }
    var it = values.map.iterator();
    while (it.next()) |entry| {
        if (!graph_query_mod.isValidIdentifier(entry.key_ptr.*))
            return error.InvalidRemoteResponse;
        const score: ?f64 = switch (entry.value_ptr.*) {
            .null => null,
            .integer => |value| @floatFromInt(value),
            .float => |value| value,
            else => return error.InvalidRemoteResponse,
        };
        if (score) |value| if (!std.math.isFinite(value))
            return error.InvalidRemoteResponse;
        metrics[initialized] = .{
            .name = try alloc.dupe(u8, entry.key_ptr.*),
            .score = score,
        };
        initialized += 1;
    }
    return metrics;
}

pub fn parseRemoteGraphMetricStatusMap(
    alloc: std.mem.Allocator,
    value: ?std.json.ArrayHashMap(indexes_openapi.GraphMetricStatus),
) ![]db_mod.types.GraphMetricStatus {
    const statuses = value orelse return &.{};
    const out = try alloc.alloc(db_mod.types.GraphMetricStatus, statuses.map.count());
    var initialized: usize = 0;
    errdefer {
        for (out[0..initialized]) |*status| status.deinit(alloc);
        if (out.len > 0) alloc.free(out);
    }
    var it = statuses.map.iterator();
    while (it.next()) |entry| {
        if (entry.key_ptr.*.len == 0) return error.InvalidQueryResponse;
        out[initialized] = try parseRemoteGraphMetricStatusValue(alloc, entry.key_ptr.*, entry.value_ptr.*);
        initialized += 1;
    }
    return out;
}

pub fn parseRemoteGraphMetricStatusValue(
    alloc: std.mem.Allocator,
    metric_name: []const u8,
    status: indexes_openapi.GraphMetricStatus,
) !db_mod.types.GraphMetricStatus {
    if (metric_name.len == 0 or
        !std.math.isFinite(status.progress) or status.progress < 0 or status.progress > 1 or
        !std.math.isFinite(status.delta))
    {
        return error.InvalidQueryResponse;
    }
    const name = try alloc.dupe(u8, metric_name);
    errdefer alloc.free(name);
    var edge_filter = try parseRemoteGraphMetricEdgeFilterStatus(alloc, status.edge_filter);
    errdefer edge_filter.deinit(alloc);
    const build_worker_id = if (status.build_worker_id) |worker_id| try alloc.dupe(u8, worker_id) else "";
    errdefer if (build_worker_id.len > 0) alloc.free(build_worker_id);
    const build_cursor = if (status.build_cursor) |cursor| try alloc.dupe(u8, cursor) else "";
    errdefer if (build_cursor.len > 0) alloc.free(build_cursor);
    const build_pages = try parseRemoteGraphMetricBuildPages(alloc, status.build_pages);
    errdefer {
        for (build_pages) |*page| page.deinit(alloc);
        if (build_pages.len > 0) alloc.free(build_pages);
    }
    const last_error = if (status.last_error) |message| try alloc.dupe(u8, message) else "";
    errdefer if (last_error.len > 0) alloc.free(last_error);
    const recent_events = try parseRemoteGraphMetricEvents(alloc, status.recent_events);
    errdefer if (recent_events.len > 0) alloc.free(recent_events);

    return .{
        .name = name,
        .state = graphMetricStateFromName(status.state) orelse return error.InvalidQueryResponse,
        .phase = graphMetricPhaseFromName(status.phase) orelse return error.InvalidQueryResponse,
        .edge_filter = edge_filter,
        .metadata_version = try remoteOptionalU32(status.metadata_version),
        .config_fingerprint = try remoteOptionalConfigFingerprint(status.config_fingerprint),
        .maintenance_paused = status.maintenance_paused orelse false,
        .build_queued = status.build_queued,
        .published_generation = try remoteU64(status.published_generation),
        .edge_generation = try remoteU64(status.edge_generation),
        .target_edge_generation = try remoteU64(status.target_edge_generation),
        .queued_generation = try remoteOptionalU64(status.queued_generation),
        .building_generation = try remoteOptionalU64(status.building_generation),
        .build_job_id = try remoteOptionalU64(status.build_job_id),
        .build_started_at_ms = try remoteOptionalU64(status.build_started_at_ms),
        .build_iteration = try remoteOptionalU32(status.build_iteration),
        .build_lease_expires_at_ms = try remoteOptionalU64(status.build_lease_expires_at_ms),
        .build_worker_id = build_worker_id,
        .build_cursor = build_cursor,
        .build_completed_units = try remoteOptionalU64(status.build_completed_units),
        .build_total_units = try remoteOptionalU64(status.build_total_units),
        .build_pages = build_pages,
        .build_pages_truncated = status.build_pages_truncated orelse false,
        .retry_count = try remoteOptionalU64(status.retry_count),
        .last_error = last_error,
        .progress = status.progress,
        .converged = status.converged,
        .iterations_completed = try remoteU32(status.iterations_completed),
        .delta = status.delta,
        .computed_at_ms = try remoteU64(status.computed_at_ms),
        .last_event = try parseRemoteGraphMetricEvent(status.last_event),
        .recent_events = recent_events,
    };
}

pub fn parseRemoteGraphMetricEvent(
    maybe_event: ?indexes_openapi.GraphMetricEvent,
) !?graph_mod.GraphIndex.GraphMetricEvent {
    const event = maybe_event orelse return null;
    return try parseRemoteGraphMetricEventValue(event);
}

pub fn parseRemoteGraphMetricEventValue(
    event: indexes_openapi.GraphMetricEvent,
) !graph_mod.GraphIndex.GraphMetricEvent {
    return .{
        .sequence = try remoteU64(event.sequence),
        .kind = graphMetricEventKindFromName(event.kind) orelse return error.InvalidQueryResponse,
        .at_ms = try remoteU64(event.at_ms),
        .target_edge_generation = try remoteU64(event.target_edge_generation),
        .published_generation = try remoteU64(event.published_generation),
        .score_count = try remoteU64(event.score_count),
    };
}

pub fn remoteU64(value: i64) !u64 {
    if (value < 0) return error.InvalidQueryResponse;
    return @intCast(value);
}

pub fn graphMetricEventKindFromName(name: []const u8) ?graph_mod.GraphIndex.GraphMetricEventKind {
    if (std.mem.eql(u8, name, "publish")) return .publish;
    if (std.mem.eql(u8, name, "delete")) return .delete;
    if (std.mem.eql(u8, name, "pause")) return .pause;
    if (std.mem.eql(u8, name, "resume")) return .@"resume";
    if (std.mem.eql(u8, name, "failed")) return .failed;
    return null;
}

pub fn remoteU32(value: i64) !u32 {
    if (value < 0 or value > std.math.maxInt(u32)) return error.InvalidQueryResponse;
    return @intCast(value);
}

pub fn remoteOptionalU64(value: ?i64) !u64 {
    return remoteU64(value orelse 0);
}

pub fn remoteOptionalU32(value: ?i64) !u32 {
    return remoteU32(value orelse 0);
}

pub fn remoteOptionalConfigFingerprint(value: ?[]const u8) !u64 {
    const encoded = value orelse return 0;
    if (encoded.len != 16) return error.InvalidQueryResponse;
    for (encoded) |char| {
        if (!std.ascii.isDigit(char) and !(char >= 'a' and char <= 'f')) return error.InvalidQueryResponse;
    }
    return std.fmt.parseInt(u64, encoded, 16) catch error.InvalidQueryResponse;
}

pub fn graphMetricPhaseFromName(name: []const u8) ?graph_mod.GraphIndex.GraphMetricBuildPhase {
    inline for (@typeInfo(graph_mod.GraphIndex.GraphMetricBuildPhase).@"enum".field_names, @typeInfo(graph_mod.GraphIndex.GraphMetricBuildPhase).@"enum".field_values) |reflected_name, field_value| {
        if (std.mem.eql(u8, name, reflected_name)) return @fromBackingInt(field_value);
    }
    return null;
}

pub fn graphMetricStateFromName(name: []const u8) ?graph_mod.GraphIndex.GraphMetricState {
    if (std.mem.eql(u8, name, "disabled")) return .disabled;
    if (std.mem.eql(u8, name, "not_ready")) return .not_ready;
    if (std.mem.eql(u8, name, "fresh")) return .fresh;
    if (std.mem.eql(u8, name, "stale")) return .stale;
    if (std.mem.eql(u8, name, "building")) return .building;
    if (std.mem.eql(u8, name, "failed")) return .failed;
    return null;
}

pub fn parseRemoteGraphMetricEvents(
    alloc: std.mem.Allocator,
    maybe_events: ?[]const indexes_openapi.GraphMetricEvent,
) ![]graph_mod.GraphIndex.GraphMetricEvent {
    const events = maybe_events orelse return &.{};
    const out = try alloc.alloc(graph_mod.GraphIndex.GraphMetricEvent, events.len);
    errdefer alloc.free(out);
    for (events, 0..) |event, i| out[i] = try parseRemoteGraphMetricEventValue(event);
    return out;
}

pub fn parseRemoteGraphMetricBuildPages(
    alloc: std.mem.Allocator,
    maybe_pages: ?[]const indexes_openapi.GraphMetricBuildPageStatus,
) ![]db_mod.types.GraphMetricBuildPageStatus {
    const pages = maybe_pages orelse return &.{};
    const out = try alloc.alloc(db_mod.types.GraphMetricBuildPageStatus, pages.len);
    var initialized: usize = 0;
    errdefer {
        for (out[0..initialized]) |*page| page.deinit(alloc);
        if (out.len > 0) alloc.free(out);
    }
    for (pages, 0..) |page, i| {
        const worker_id = if (page.worker_id) |value| try alloc.dupe(u8, value) else "";
        errdefer if (worker_id.len > 0) alloc.free(worker_id);
        const cursor = if (page.cursor) |value| try alloc.dupe(u8, value) else "";
        errdefer if (cursor.len > 0) alloc.free(cursor);
        const last_error = if (page.last_error) |value| try alloc.dupe(u8, value) else "";
        errdefer if (last_error.len > 0) alloc.free(last_error);
        out[i] = .{
            .phase = graphMetricPhaseFromName(page.phase) orelse return error.InvalidQueryResponse,
            .iteration = try remoteU32(page.iteration),
            .page_id = try remoteU64(page.page_id),
            .state = graphMetricBuildPageStateFromName(page.state) orelse return error.InvalidQueryResponse,
            .range_kind = graphMetricBuildPageRangeKindFromName(page.range_kind) orelse return error.InvalidQueryResponse,
            .worker_id = worker_id,
            .lease_expires_at_ms = try remoteOptionalU64(page.lease_expires_at_ms),
            .attempt = try remoteOptionalU64(page.attempt),
            .cursor = cursor,
            .completed_units = try remoteOptionalU64(page.completed_units),
            .total_units = try remoteOptionalU64(page.total_units),
            .last_error = last_error,
        };
        initialized += 1;
    }
    return out;
}

pub fn graphMetricBuildPageRangeKindFromName(name: []const u8) ?graph_mod.GraphIndex.GraphMetricBuildPageRangeKind {
    inline for (@typeInfo(graph_mod.GraphIndex.GraphMetricBuildPageRangeKind).@"enum".field_names, @typeInfo(graph_mod.GraphIndex.GraphMetricBuildPageRangeKind).@"enum".field_values) |reflected_name, field_value| {
        if (std.mem.eql(u8, name, reflected_name)) return @fromBackingInt(field_value);
    }
    return null;
}

pub fn graphMetricBuildPageStateFromName(name: []const u8) ?graph_mod.GraphIndex.GraphMetricBuildPageState {
    inline for (@typeInfo(graph_mod.GraphIndex.GraphMetricBuildPageState).@"enum".field_names, @typeInfo(graph_mod.GraphIndex.GraphMetricBuildPageState).@"enum".field_values) |reflected_name, field_value| {
        if (std.mem.eql(u8, name, reflected_name)) return @fromBackingInt(field_value);
    }
    return null;
}

pub fn parseRemoteGraphMetricEdgeFilterStatus(
    alloc: std.mem.Allocator,
    maybe_filter: ?indexes_openapi.GraphMetricEdgeFilterStatus,
) !graph_mod.GraphMetricEdgeFilter {
    const filter = maybe_filter orelse return .{};
    if (std.mem.eql(u8, filter.mode, "all")) {
        if (filter.types != null and filter.types.?.len > 0) return error.InvalidQueryResponse;
        return .{};
    }
    if (!std.mem.eql(u8, filter.mode, "types")) return error.InvalidQueryResponse;
    const raw_types = filter.types orelse return error.InvalidQueryResponse;
    if (raw_types.len == 0) return error.InvalidQueryResponse;
    const types = try alloc.alloc([]const u8, raw_types.len);
    var initialized: usize = 0;
    errdefer {
        for (types[0..initialized]) |edge_type| alloc.free(edge_type);
        alloc.free(types);
    }
    for (raw_types, 0..) |edge_type, i| {
        if (edge_type.len == 0) return error.InvalidQueryResponse;
        types[i] = try alloc.dupe(u8, edge_type);
        initialized += 1;
    }
    return .{ .mode = .types, .types = types };
}

pub fn parseRemoteGraphMetricRerankStatus(
    alloc: std.mem.Allocator,
    maybe_profile: ?std.json.Value,
) !?db_mod.types.GraphMetricStatus {
    const profile = maybe_profile orelse return null;
    if (profile != .object) return error.InvalidQueryResponse;
    const graph_metrics_value = profile.object.get("graph_metrics") orelse return null;
    // `graph_metrics` is optional in the public profile contract. The typed
    // encoder currently preserves absent optional fields as JSON null, so a
    // profiled non-metric shard response must be treated exactly like an
    // omitted field rather than poisoning the whole fan-in response.
    if (graph_metrics_value == .null) return null;
    if (graph_metrics_value != .array) return error.InvalidQueryResponse;

    var result: ?db_mod.types.GraphMetricStatus = null;
    errdefer if (result) |*status| status.deinit(alloc);
    for (graph_metrics_value.array.items) |item| {
        if (item != .object) return error.InvalidQueryResponse;
        const source_value = item.object.get("source") orelse return error.InvalidQueryResponse;
        if (source_value != .string) return error.InvalidQueryResponse;
        if (!std.mem.eql(u8, source_value.string, "graph_metric_rerank")) continue;
        if (result != null) return error.InvalidQueryResponse;

        const metric_name_value = item.object.get("metric_name") orelse return error.InvalidQueryResponse;
        if (metric_name_value != .string or metric_name_value.string.len == 0) return error.InvalidQueryResponse;
        const status_value = item.object.get("status") orelse return error.InvalidQueryResponse;
        const encoded = try std.json.Stringify.valueAlloc(alloc, status_value, .{});
        defer alloc.free(encoded);
        var parsed = try record_reader.parseFromSlice(indexes_openapi.GraphMetricStatus, alloc, encoded, .{});
        defer parsed.deinit();
        result = try parseRemoteGraphMetricStatusValue(alloc, metric_name_value.string, parsed.value);
    }
    return result;
}

pub fn parseRemoteGraphMetricResults(
    alloc: std.mem.Allocator,
    value: std.json.ArrayHashMap(indexes_openapi.GraphMetricResult),
) ![]db_mod.types.GraphMetricResult {
    const results = try alloc.alloc(db_mod.types.GraphMetricResult, value.map.count());
    var initialized: usize = 0;
    errdefer {
        for (results[0..initialized]) |*metric_result| metric_result.deinit(alloc);
        alloc.free(results);
    }

    var it = value.map.iterator();
    while (it.next()) |entry| {
        const result_value = entry.value_ptr.*;
        if (entry.key_ptr.*.len == 0 or result_value.index_name.len == 0 or result_value.metric.len == 0) {
            return error.InvalidQueryResponse;
        }
        const scores = try alloc.alloc(db_mod.types.GraphMetricScore, result_value.scores.len);
        var initialized_scores: usize = 0;
        errdefer {
            for (scores[0..initialized_scores]) |*score| score.deinit(alloc);
            alloc.free(scores);
        }
        for (result_value.scores, 0..) |score, i| {
            if (score.node.len == 0 or !std.math.isFinite(score.score)) return error.InvalidQueryResponse;
            scores[i] = .{
                .node = try alloc.dupe(u8, score.node),
                .score = score.score,
            };
            initialized_scores += 1;
        }
        const name = try alloc.dupe(u8, entry.key_ptr.*);
        errdefer alloc.free(name);
        const index_name = try alloc.dupe(u8, result_value.index_name);
        errdefer alloc.free(index_name);
        const metric_name = try alloc.dupe(u8, result_value.metric);
        errdefer alloc.free(metric_name);
        var status = try parseRemoteGraphMetricStatusValue(alloc, result_value.metric, result_value.status);
        errdefer status.deinit(alloc);
        results[initialized] = .{
            .name = name,
            .index_name = index_name,
            .metric_name = metric_name,
            .scores = scores,
            .status = status,
        };
        initialized += 1;
    }

    return results;
}

pub fn parseRemoteGraphMetricRerankScoreDetails(
    alloc: std.mem.Allocator,
    maybe_details: ?metadata_openapi.QueryScoreDetails,
) !?db_mod.types.GraphMetricRerankScoreDetails {
    const details = (maybe_details orelse return null).graph_metric_rerank orelse return null;
    const metric_score = details.metric_score.valueOrNull();
    if (!std.math.isFinite(details.base_score) or
        !std.math.isFinite(details.base_weight) or
        (metric_score != null and !std.math.isFinite(metric_score.?)) or
        !std.math.isFinite(details.metric_score_used) or
        !std.math.isFinite(details.metric_weight) or
        !std.math.isFinite(details.final_score) or
        details.published_generation < 0)
    {
        return error.InvalidQueryResponse;
    }
    const index_name = try alloc.dupe(u8, details.index_name);
    errdefer alloc.free(index_name);
    const metric_name = try alloc.dupe(u8, details.metric_name);
    errdefer alloc.free(metric_name);
    return .{
        .index_name = index_name,
        .metric_name = metric_name,
        .base_score = details.base_score,
        .base_weight = details.base_weight,
        .metric_score = metric_score,
        .metric_score_used = details.metric_score_used,
        .metric_weight = details.metric_weight,
        .missing_score_used = details.missing_score_used,
        .final_score = details.final_score,
        .published_generation = @intCast(details.published_generation),
    };
}

pub fn appendGraphMetricRerankField(
    alloc: std.mem.Allocator,
    out: *std.ArrayListUnmanaged(u8),
    first: *bool,
    rerank: db_mod.types.GraphMetricRerank,
) !void {
    try appendJsonFieldName(alloc, out, first, "graph_metric_rerank");
    try out.append(alloc, '{');
    var rerank_first = true;
    try appendJsonFieldString(alloc, out, &rerank_first, "index", rerank.index_name);
    try appendJsonFieldString(alloc, out, &rerank_first, "metric", rerank.metric_name);
    if (rerank.candidate_count) |candidate_count| {
        try appendJsonFieldU32(alloc, out, &rerank_first, "candidate_count", candidate_count);
    }
    try appendJsonFieldF64(alloc, out, &rerank_first, "base_weight", rerank.base_weight);
    try appendJsonFieldF64(alloc, out, &rerank_first, "weight", rerank.weight);
    try appendJsonFieldF64(alloc, out, &rerank_first, "missing_score", rerank.missing_score);
    try appendJsonFieldString(alloc, out, &rerank_first, "metric_freshness", switch (rerank.freshness) {
        .published => "published",
        .fresh => "fresh",
    });
    try appendGraphMetricPersonalizationFields(alloc, out, &rerank_first, rerank.seed_nodes, rerank.damping);
    try out.append(alloc, '}');
}

pub fn appendGraphMetricPersonalizationFields(
    alloc: std.mem.Allocator,
    out: *std.ArrayListUnmanaged(u8),
    first: *bool,
    seed_nodes: []const []const u8,
    damping: ?f64,
) !void {
    if (seed_nodes.len != 0) {
        try appendJsonFieldName(alloc, out, first, "seed_nodes");
        try out.append(alloc, '[');
        for (seed_nodes, 0..) |seed, i| {
            if (i > 0) try out.append(alloc, ',');
            try appendJsonString(alloc, out, seed);
        }
        try out.append(alloc, ']');
    }
    if (damping) |value| {
        try appendJsonFieldF64(alloc, out, first, "damping", value);
    }
}

pub fn appendGraphMetricQueryField(
    alloc: std.mem.Allocator,
    out: *std.ArrayListUnmanaged(u8),
    first: *bool,
    queries: []const db_mod.types.NamedGraphMetricQuery,
) !void {
    if (queries.len > 1) {
        // The public contract remains the ergonomic singular graph_metric
        // request. Internal fan-out needs a lossless envelope for coupled
        // metrics such as HITS authority/hub, so encode the bounded admitted
        // list explicitly instead of dropping one member.
        try appendJsonFieldName(alloc, out, first, "_graph_metric_queries");
        try out.append(alloc, '[');
        for (queries, 0..) |named, i| {
            if (i > 0) try out.append(alloc, ',');
            try out.append(alloc, '{');
            var metric_first = true;
            try appendJsonFieldString(alloc, out, &metric_first, "name", named.name);
            try appendJsonFieldString(alloc, out, &metric_first, "index", named.query.index_name);
            try appendJsonFieldString(alloc, out, &metric_first, "metric", named.query.metric_name);
            try appendJsonFieldU32(alloc, out, &metric_first, "top_k", named.query.top_k);
            try appendJsonFieldString(alloc, out, &metric_first, "metric_freshness", switch (named.query.freshness) {
                .published => "published",
                .fresh => "fresh",
            });
            try appendGraphMetricPersonalizationFields(alloc, out, &metric_first, named.query.seed_nodes, named.query.damping);
            try out.append(alloc, '}');
        }
        try out.append(alloc, ']');
        return;
    }
    const named = queries[0];

    try appendJsonFieldName(alloc, out, first, "graph_metric");
    try out.append(alloc, '{');
    var metric_first = true;
    try appendJsonFieldString(alloc, out, &metric_first, "name", named.name);
    try appendJsonFieldString(alloc, out, &metric_first, "index", named.query.index_name);
    try appendJsonFieldString(alloc, out, &metric_first, "metric", named.query.metric_name);
    try appendJsonFieldU32(alloc, out, &metric_first, "top_k", named.query.top_k);
    try appendJsonFieldString(alloc, out, &metric_first, "metric_freshness", switch (named.query.freshness) {
        .published => "published",
        .fresh => "fresh",
    });
    try appendGraphMetricPersonalizationFields(alloc, out, &metric_first, named.query.seed_nodes, named.query.damping);
    try out.append(alloc, '}');
}

pub fn replaceOwnedCapabilityState(alloc: std.mem.Allocator, state: *[]const u8, replacement: []const u8) !void {
    if (std.mem.eql(u8, state.*, replacement)) return;
    // Conservative-state helpers return borrowed strings. Preserve the owned
    // aggregate's contract, including when allocation fails or aliases input.
    const owned = try alloc.dupe(u8, replacement);
    alloc.free(state.*);
    state.* = owned;
}

test "local query contract principal-scoped verification policy survives private shard query encoding" {
    const alloc = std.testing.allocator;
    const policy =
        \\{"term":{"path":"/tenant","value":"allowed"}}
    ;
    const filter =
        \\{"conjuncts":[{"value":{"kind":"equals","field":"/source_id","text":"drive"}},{"term":{"path":"/tenant","value":"allowed"}}]}
    ;
    const req: db_mod.types.SearchRequest = .{
        .authorization_filter_query_json = policy,
        .filter_query_json = filter,
        .order_by = &.{.{ .field = "_id" }},
        .value_search_execution = .{ .allow_scan = true, .max_documents = 4, .max_bytes = 4096 },
    };
    const encoded = try encodeQueryRequest(alloc, req);
    defer alloc.free(encoded);
    var remote = try query_contract.parseQueryRequest(alloc, null, "docs", encoded);
    defer remote.deinit(alloc);
    try std.testing.expectEqualStrings(policy, remote.req.authorization_filter_query_json);
    try std.testing.expectEqualDeep(req.value_search_execution, remote.req.value_search_execution);
    try std.testing.expectError(error.InvalidQueryRequest, query_contract.parsePublicQueryRequest(alloc, null, "docs", encoded));
    try std.testing.expectError(error.InvalidQueryRequest, query_contract.parsePublicQueryRequest(alloc, null, "docs",
        \\{"\u005fauthorization_filter_query_json":"{}"}
    ));
}

test "ancestors-only hierarchy survives the internal wire re-encode without a stray group_by (issue #930)" {
    const alloc = std.testing.allocator;
    // Every public query - even one served entirely by a single local
    // shard - is parsed once from the caller's JSON and then re-encoded via
    // encodeQueryRequestWithOptions into an internal wire request that
    // gets parsed a second time for execution. A request that only uses
    // hierarchy.ancestors (no group_by/children) must survive that hop.
    const body =
        \\{
        \\  "full_text_search": {"match": "needle", "field": "content"},
        \\  "hierarchy": {"ancestors": {"source": {"fields": ["title", "url"]}}}
        \\}
    ;
    var first = try query_contract.parseQueryRequest(alloc, null, "docs", body);
    defer first.deinit(alloc);
    try std.testing.expectEqual(db_mod.types.ReturnMode.member, first.req.return_mode);
    try std.testing.expect(first.req.hierarchy_include_source);
    try std.testing.expect(!first.req.hierarchy_include_unit);
    try std.testing.expect(!first.req.hierarchy_source_include_all_fields);
    try std.testing.expectEqual(@as(usize, 2), first.req.hierarchy_source_fields.len);
    try std.testing.expectEqualStrings("title", first.req.hierarchy_source_fields[0]);
    try std.testing.expectEqualStrings("url", first.req.hierarchy_source_fields[1]);

    const encoded = try encodeQueryRequest(alloc, first.req);
    defer alloc.free(encoded);
    // Two distinct mistakes both corrupt this hop: omitting "hierarchy"
    // entirely (drops hierarchy_include_source, so ancestors.source never
    // hydrates) and unconditionally writing "group_by" once this control is
    // forwarded at all (flips the reparsed request's return_mode from member
    // to parent).
    try std.testing.expect(std.mem.indexOf(u8, encoded, "\"ancestors\"") != null);
    try std.testing.expect(std.mem.indexOf(u8, encoded, "\"group_by\"") == null);

    var second = try query_contract.parseQueryRequest(alloc, null, "docs", encoded);
    defer second.deinit(alloc);
    try std.testing.expectEqual(db_mod.types.ReturnMode.member, second.req.return_mode);
    try std.testing.expect(second.req.hierarchy_include_source);
    try std.testing.expect(!second.req.hierarchy_include_unit);
    try std.testing.expect(!second.req.hierarchy_source_include_all_fields);
    try std.testing.expectEqual(@as(usize, 2), second.req.hierarchy_source_fields.len);
    try std.testing.expectEqualStrings("title", second.req.hierarchy_source_fields[0]);
    try std.testing.expectEqualStrings("url", second.req.hierarchy_source_fields[1]);
}

test "remote graph metric ingress packs reordered dictionaries and preserves heterogeneous presence" {
    const a = std.testing.allocator;
    const wire = "[{\"key\":\"a\",\"depth\":0,\"metrics\":{\"rank\":3.5,\"missing\":null}},{\"key\":\"b\",\"depth\":0,\"metrics\":{\"missing\":null,\"rank\":7}}]";
    const parsed = try std.json.parseFromSlice([]indexes_openapi.GraphResultNode, a, wire, .{});
    defer parsed.deinit();
    const Runner = struct {
        fn run(alloc: std.mem.Allocator, source: []const indexes_openapi.GraphResultNode) !void {
            var result = try parseRemoteGraphNodes(alloc, source);
            defer result.deinit(alloc);
            try std.testing.expect(result.metric_columns != null);
            try std.testing.expectEqual(@as(usize, 0), result.nodes[0].metrics.len);
            try std.testing.expectEqual(@as(?f64, 3.5), result.nodes[0].metricAt(0).score);
            try std.testing.expectEqual(@as(?f64, 7), result.nodes[1].metricAt(0).score);
            try std.testing.expectEqual(@as(?f64, null), result.nodes[1].metricAt(1).score);
        }
    };
    try Runner.run(a, parsed.value);
    try std.testing.checkAllAllocationFailures(a, Runner.run, .{parsed.value});
    var heterogeneous = parsed.value[1];
    heterogeneous.metrics = null;
    var result = try parseRemoteGraphNodes(a, &.{ parsed.value[0], heterogeneous });
    defer result.deinit(a);
    try std.testing.expect(result.metric_columns == null);
    try std.testing.expectEqual(@as(usize, 2), result.nodes[0].metricCount());
    try std.testing.expectEqual(@as(usize, 0), result.nodes[1].metricCount());
    var invalid = parsed.value[0];
    var map: std.json.ArrayHashMap(std.json.Value) = .{};
    defer map.deinit(a);
    try map.map.put(a, "rank", .{ .float = std.math.inf(f64) });
    invalid.metrics = map;
    try std.testing.expectError(error.InvalidRemoteResponse, parseRemoteGraphNodes(a, &.{invalid}));
}

test "remote graph metric ingress allocation measurement" {
    const a = std.testing.allocator;
    const n = public_limits.max_graph_result_items;
    var metrics: std.json.ArrayHashMap(std.json.Value) = .{};
    defer metrics.deinit(a);
    try metrics.map.put(a, "rank", .{ .float = 1 });
    try metrics.map.put(a, "degree", .{ .float = 2 });
    try metrics.map.put(a, "hub", .{ .float = 3 });
    try metrics.map.put(a, "missing", .null);
    const source = try a.alloc(indexes_openapi.GraphResultNode, n);
    defer a.free(source);
    for (source) |*node| node.* = .{ .key = "00000001", .depth = 0, .metrics = metrics };
    for (0..2) |mode| {
        var counter = @import("../storage/lite/test_allocator.zig").BudgetAllocator{ .backing = a };
        const alloc = counter.allocator();
        var parsed: ParsedRemoteGraphNodes = if (mode == 1) try parseRemoteGraphNodes(alloc, source) else legacy: {
            const nodes = try alloc.alloc(graph_query_mod.GraphResultNode, n);
            var initialized: usize = 0;
            errdefer {
                for (nodes[0..initialized]) |*node| node.deinit(alloc);
                alloc.free(nodes);
            }
            for (source, nodes) |node, *out| {
                out.* = try parseRemoteGraphNodeWithKey(alloc, node.key, node);
                initialized += 1;
            }
            break :legacy .{ .nodes = nodes };
        };
        try std.testing.expectEqual(@as(usize, 4), parsed.nodes[n - 1].metricCount());
        try std.testing.expectEqual(@as(?f64, null), parsed.nodes[n - 1].metricAt(3).score);
        std.debug.print("REMOTE_INGRESS mode={d} nodes={d} peak_bytes={d} allocations={d} retained_bytes={d}\n", .{ mode, n, counter.peak, counter.alloc_calls, counter.live });
        parsed.deinit(alloc);
        try std.testing.expectEqual(@as(usize, 0), counter.live);
    }
}

test "public graph metric borrowed wire streamed search sources preserve validation and ownership" {
    const a = std.testing.allocator;
    const body =
        \\{"responses":[{"took":1,"status":200,"hits":{"hits":[{"_source":{"n":1e2,"text":"a\\b","nested":[{"k":"v"}]},"_score":2,"_id":"a"},{"_id":"b","_score":1,"_source":null}],"total":{"value":2,"relation":"exact"}}}]}
    ;
    var result = try parseRemoteSearchResult(a, body);
    defer result.deinit();
    try std.testing.expectEqual(@as(usize, 2), result.hits.len);
    try std.testing.expect(result.hits[1].stored_data == null);
    var source = try std.json.parseFromSlice(std.json.Value, a, result.hits[0].stored_data.?, .{});
    defer source.deinit();
    try std.testing.expectEqualStrings("a\\b", source.value.object.get("text").?.string);
    const Run = struct {
        fn run(alloc: std.mem.Allocator, wire: []const u8) !void {
            var owned = try parseRemoteSearchResult(alloc, wire);
            defer owned.deinit();
        }
    };
    try @import("antfly_platform").allocator.checkAllAllocationFailures(a, Run.run, .{body});
    for ([_][]const u8{
        "{\"x\":1,\"x\":2}", "{\"nested\":[{\"a\":1,\"\\u0061\":2}]}", "[]", "{\"a\":[1,]}",
    }) |invalid| {
        const wire = try std.fmt.allocPrint(a, "{{\"responses\":[{{\"took\":1,\"status\":200,\"hits\":{{\"total\":{{\"value\":1,\"relation\":\"exact\"}},\"hits\":[{{\"_id\":\"a\",\"_score\":1,\"_source\":{s}}}]}}}}]}}", .{invalid});
        defer a.free(wire);
        try std.testing.expectError(error.InvalidRemoteResponse, parseRemoteSearchResult(a, wire));
    }
    // Returned source bodies are owned independently of the response buffer.
    const mutable = try a.dupe(u8, body);
    var owned = try parseRemoteSearchResult(a, mutable);
    defer owned.deinit();
    @memset(mutable, 'x');
    a.free(mutable);
    try std.testing.expect(std.mem.startsWith(u8, owned.hits[0].stored_data.?, "{\"n\":1e2"));
}

test "public graph metric borrowed wire streamed search allocation and CPU measurement" {
    const a = std.testing.allocator;
    var wire: std.Io.Writer.Allocating = .init(a);
    defer wire.deinit();
    try wire.writer.writeAll("{\"responses\":[{\"took\":1,\"status\":200,\"hits\":{\"total\":{\"value\":64,\"relation\":\"exact\"},\"hits\":[");
    for (0..64) |row| {
        if (row != 0) try wire.writer.writeByte(',');
        try wire.writer.print("{{\"_id\":\"doc{d}\",\"_score\":1,\"_source\":{{\"v\":[", .{row});
        for (0..2048) |value| {
            if (value != 0) try wire.writer.writeByte(',');
            try wire.writer.print("{d}", .{value});
        }
        try wire.writer.writeAll("]}}");
    }
    try wire.writer.writeAll("]}}]}");
    const Before = struct {
        fn decode(alloc: std.mem.Allocator, body: []const u8) !db_mod.types.SearchResult {
            var parsed = try std.json.parseFromSlice(metadata_openapi.QueryResponses, alloc, body, .{});
            defer parsed.deinit();
            const values = parsed.value.responses.?[0].hits.?.hits.?;
            const hits = try alloc.alloc(db_mod.types.SearchHit, values.len);
            var initialized: usize = 0;
            errdefer {
                for (hits[0..initialized]) |*hit| hit.deinit(alloc);
                alloc.free(hits);
            }
            for (values, hits) |value, *hit| {
                hit.* = .{ .id = try alloc.dupe(u8, value._id), .score = value._score };
                initialized += 1;
                hit.stored_data = try std.json.Stringify.valueAlloc(alloc, value._source.?, .{});
            }
            return .{ .alloc = alloc, .hits = hits, .total_hits = @intCast(values.len) };
        }
    };
    const Counter = @import("../storage/lite/test_allocator.zig").BudgetAllocator;
    var peaks: [2]usize = @splat(0);
    var calls: [2]usize = @splat(0);
    var times: [2][7]u64 = undefined;
    for (0..7) |pair| for (0..2) |turn| {
        const mode = (pair + turn) % 2;
        var measured: Counter = .{ .backing = a };
        const started = platform_time.monotonicNs();
        var result = if (mode == 0) try Before.decode(measured.allocator(), wire.written()) else try parseRemoteSearchResult(measured.allocator(), wire.written());
        times[mode][pair] = platform_time.monotonicNs() - started;
        try std.testing.expectEqual(@as(usize, 64), result.hits.len);
        try std.testing.expect(std.mem.startsWith(u8, result.hits[0].stored_data.?, "{\"v\":[0,1,2"));
        peaks[mode] = measured.peak;
        calls[mode] = measured.alloc_calls;
        result.deinit();
        try std.testing.expectEqual(@as(usize, 0), measured.live);
    };
    for (&times) |*series| std.sort.pdq(u64, series, {}, std.sort.asc(u64));
    try std.testing.expect(peaks[1] < peaks[0]);
    try std.testing.expect(calls[1] < calls[0]);
    std.debug.print("STREAMED_SEARCH rows=64 values_per_source=2048 wire_bytes={d} before_peak={d} after_peak={d} before_allocations={d} after_allocations={d} before_median_ns={d} after_median_ns={d}\n", .{ wire.written().len, peaks[0], peaks[1], calls[0], calls[1], times[0][3], times[1][3] });
}

test "public graph metric borrowed wire graph streaming preserves shapes and allocation cleanup" {
    const Fixture = struct {
        const body = "{\"responses\":[{\"took\":0,\"status\":200,\"hits\":{\"total\":{\"value\":0,\"relation\":\"exact\"},\"hits\":[]},\"graph_results\":{\"walk\":{\"stats\":{\"returned_items\":2,\"truncated\":false},\"nodes\":[{\"key\":\"a\",\"depth\":0,\"metrics\":{\"rank\":1,\"missing\":null},\"document\":{\"n\":1e2}},{\"key\":\"b\",\"depth\":1,\"metrics\":{\"rank\":2,\"missing\":null}}],\"kind\":\"nodes\"},\"counted\":{\"kind\":\"aggregates\",\"aggregates\":{\"count\":{\"value\":\"2\",\"exact\":true}},\"stats\":{\"returned_items\":1}}}}]}";
        fn run(alloc: std.mem.Allocator) !void {
            var result = try parseRemoteSearchResultWithScratch(alloc, alloc, body);
            defer result.deinit();
            try std.testing.expectEqual(@as(usize, 2), result.graph_results.len);
            const graph = result.graph_results[0];
            try std.testing.expectEqual(@as(usize, 2), graph.nodes.len);
            try std.testing.expect(graph.metric_columns != null);
            try std.testing.expectEqual(@as(?f64, 2), graph.nodes[1].metricAt(0).score);
            try std.testing.expect(graph.nodes[1].metricAt(1).score == null);
            try std.testing.expectEqualStrings("{\"n\":1e2}", graph.hits[0].stored_data.?);
            try std.testing.expectEqual(@as(u128, 2), result.graph_results[1].aggregates[0].value);
        }
    };
    try Fixture.run(std.testing.allocator);
    try @import("antfly_platform").allocator.checkAllAllocationFailures(std.testing.allocator, Fixture.run, .{});
}

test "public graph metric borrowed wire graph streaming handles every shape and rejects malformed envelopes" {
    const Fixture = struct {
        const body = "{\"p\":{\"kind\":\"paths\",\"paths\":[{\"path\":{\"nodes\":[{\"key\":\"a\"}],\"edges\":[],\"objective\":\"min_hops\",\"weight_sum\":0,\"objective_value\":0,\"length\":0},\"document\":{\"n\":1}}],\"stats\":{\"returned_items\":1}},\"b\":{\"kind\":\"bindings\",\"rows\":[{\"n\":{\"key\":\"b\",\"document\":{\"n\":2}},\"missing\":null}],\"computed\":[{\"x\":3}],\"stats\":{\"returned_items\":1,\"truncated\":true}},\"n\":{\"kind\":\"nodes\",\"nodes\":[{\"key\":\"a\",\"depth\":0,\"metrics\":{\"rank\":1}},{\"key\":\"b\",\"depth\":1}],\"stats\":{\"returned_items\":2,\"truncated\":false}}}";
        fn run(a: std.mem.Allocator) !void {
            const results = try parseRemoteGraphResultsStreaming(a, a, body);
            defer {
                for (results) |*result| result.deinit(a);
                a.free(results);
            }
            try std.testing.expectEqual(@as(usize, 3), results.len);
            try std.testing.expectEqual(@as(usize, 1), results[0].paths.len);
            try std.testing.expectEqual(@as(usize, 1), results[0].hits.len);
            try std.testing.expectEqual(@as(usize, 1), results[1].matches.len);
            try std.testing.expect(results[1].truncated);
            try std.testing.expectEqualStrings("missing", results[1].matches[0].null_aliases[0]);
            try std.testing.expect(results[2].metric_columns == null);
            try std.testing.expectEqual(@as(?f64, 1), results[2].nodes[0].metricAt(0).score);
            try std.testing.expectEqual(@as(usize, 0), results[2].nodes[1].metricCount());
        }
    };
    try Fixture.run(std.testing.allocator);
    try @import("antfly_platform").allocator.checkAllAllocationFailures(std.testing.allocator, Fixture.run, .{});
    for ([_][]const u8{
        "{\"n\":{\"kind\":\"nodes\",\"nodes\":[],\"stats\":{\"returned_items\":1,\"truncated\":false}}}",
        "{\"n\":{\"kind\":\"nodes\",\"nodes\":[],\"paths\":[],\"stats\":{\"returned_items\":0,\"truncated\":false}}}",
        "{\"n\":{\"kind\":\"nodes\",\"kind\":\"nodes\",\"nodes\":[],\"stats\":{\"returned_items\":0,\"truncated\":false}}}",
        "{\"n\":{\"kind\":\"aggregates\",\"aggregates\":{},\"stats\":{\"returned_items\":0}}}",
        "{\"n\":{\"kind\":\"nodes\",\"nodes\":[{\"key\":\"a\",\"depth\":0,\"document\":{\"x\":1,\"x\":2}}],\"stats\":{\"returned_items\":1,\"truncated\":false}}}",
    }) |invalid| {
        const result = parseRemoteGraphResultsStreaming(std.testing.allocator, std.testing.allocator, invalid);
        if (result) |values| {
            for (values) |*value| value.deinit(std.testing.allocator);
            std.testing.allocator.free(values);
            return error.TestExpectedError;
        } else |_| {}
    }
}

test "public graph metric borrowed wire graph streaming allocation measurement" {
    const a = std.testing.allocator;
    var wire: std.Io.Writer.Allocating = .init(a);
    defer wire.deinit();
    try wire.writer.writeAll("{\"walk\":{\"kind\":\"nodes\",\"stats\":{\"returned_items\":1000,\"truncated\":false},\"nodes\":[");
    for (0..1000) |i| {
        if (i != 0) try wire.writer.writeByte(',');
        try wire.writer.print("{{\"key\":\"n{d:0>6}\",\"depth\":0,\"metrics\":{{\"rank\":1,\"degree\":2,\"hub\":3,\"missing\":null}}}}", .{i});
    }
    try wire.writer.writeAll("]}}");
    var peaks: [2]usize = undefined;
    var calls: [2]usize = undefined;
    for (0..2) |mode| {
        var counter: @import("../storage/lite/test_allocator.zig").BudgetAllocator = .{ .backing = a };
        const alloc = counter.allocator();
        const results = if (mode == 0) old: {
            var parsed = try std.json.parseFromSlice(std.json.ArrayHashMap(indexes_openapi.GraphResult), alloc, wire.written(), .{});
            defer parsed.deinit();
            break :old try parseRemoteGraphResults(alloc, parsed.value);
        } else try parseRemoteGraphResultsStreaming(alloc, alloc, wire.written());
        try std.testing.expectEqual(@as(usize, 1000), results[0].nodes.len);
        try std.testing.expectEqual(@as(?f64, null), results[0].nodes[999].metricAt(3).score);
        peaks[mode] = counter.peak;
        calls[mode] = counter.alloc_calls;
        for (results) |*result| result.deinit(alloc);
        alloc.free(results);
        try std.testing.expectEqual(@as(usize, 0), counter.live);
    }
    try std.testing.expect(peaks[1] < peaks[0]);
    std.debug.print("STREAMED_GRAPH nodes=1000 width=4 wire_bytes={d} before_peak={d} after_peak={d} before_allocations={d} after_allocations={d}\n", .{ wire.written().len, peaks[0], peaks[1], calls[0], calls[1] });
}

test "public graph metric borrowed wire scratch allocator reclaims nested arenas and preserves accounting wrappers" {
    const a = std.testing.allocator;
    var quota = std.testing.FailingAllocator.init(a, .{});
    var outer = std.heap.ArenaAllocator.init(quota.allocator());
    defer outer.deinit();
    var inner = std.heap.ArenaAllocator.init(outer.allocator());
    defer inner.deinit();
    const scratch = @import("antfly_platform").allocator.reclaimingScratch(inner.allocator());
    try std.testing.expect(scratch.ptr == quota.allocator().ptr and scratch.vtable == quota.allocator().vtable);
    const retained = try inner.allocator().dupe(u8, "retained");
    const temporary = try scratch.alloc(u8, 512 * 1024);
    const before = quota.freed_bytes;
    scratch.free(temporary);
    try std.testing.expectEqual(before + temporary.len, quota.freed_bytes);
    try std.testing.expectEqualStrings("retained", retained);
}

test "public graph metric borrowed wire authority decoder copies only final document and retires scratch" {
    const Case = struct {
        fn run(a: std.mem.Allocator) !void {
            const proof: db_mod.types.document_authority.Authority = .{ .group = 7, .version = 9, .digest = @splat(3) };
            const envelope = try db_mod.types.document_authority.encode(a, proof, "{\"n\":1e2,\"text\":\"hello\"}");
            defer a.free(envelope);
            const wire = try std.fmt.allocPrint(a, "{{\"responses\":[{{\"took\":0,\"status\":200,\"hits\":{{\"total\":{{\"value\":1,\"relation\":\"exact\"}},\"hits\":[{{\"_id\":\"doc\",\"_score\":1,\"_source\":{s}}}]}},\"profile\":{{\"document_authority_version\":1}}}}]}}", .{envelope});
            defer a.free(wire);
            var scratch = std.heap.ArenaAllocator.init(a);
            var live = true;
            defer if (live) scratch.deinit();
            var result = try parseRemoteSearchResultWithAuthority(scratch.allocator(), scratch.allocator(), wire, 7, a);
            // Metadata is still in scratch; extract the final body, then retire
            // every parser/result metadata allocation before using it.
            const document = result.hits[0].stored_data.?;
            defer a.free(document);
            try std.testing.expect(result.hits[0].document_authority.?.eql(proof));
            result.hits[0].stored_data = null;
            result.deinit();
            scratch.deinit();
            live = false;
            try std.testing.expectEqualStrings("{\"n\":1e2,\"text\":\"hello\"}", document);
        }
    };
    try Case.run(std.testing.allocator);
    try @import("antfly_platform").allocator.checkAllAllocationFailures(std.testing.allocator, Case.run, .{});
}

test "public graph metric borrowed wire source scan bounds sibling scratch" {
    const a = std.testing.allocator;
    const Counter = @import("../storage/lite/test_allocator.zig").BudgetAllocator;
    for (0..2) |shape| {
        var body: std.Io.Writer.Allocating = .init(a);
        defer body.deinit();
        try body.writer.writeAll("{\"responses\":[{\"took\":0,\"status\":200,\"hits\":{\"total\":{\"value\":1,\"relation\":\"exact\"},\"hits\":[{\"_id\":\"x\",\"_score\":1,\"_source\":{\"items\":[");
        const count: usize = if (shape == 0) 50000 else 100;
        for (0..count) |i| {
            if (i != 0) try body.writer.writeByte(',');
            if (shape == 0) {
                try body.writer.writeAll("{\"\\u0061\":1,\"\\u0062\":2,\"\\u0063\":3}");
            } else {
                try body.writer.writeByte('{');
                for (0..1000) |j| {
                    if (j != 0) try body.writer.writeByte(',');
                    try body.writer.print("\"k{d}\":1", .{j});
                }
                try body.writer.writeByte('}');
            }
        }
        try body.writer.writeAll("]}}]}}]}");
        var counter: Counter = .{ .backing = a, .limit = 192 * 1024 };
        var result = try parseRemoteSearchResultWithScratch(a, counter.allocator(), body.written());
        defer result.deinit();
        try std.testing.expectEqual(@as(usize, 0), counter.live);
        try std.testing.expectEqual(@as(usize, 1), result.hits.len);
        try std.testing.expect(std.mem.startsWith(u8, result.hits[0].stored_data.?, "{\"items\":["));
        std.debug.print("SOURCE_SCAN shape={d} bytes={d} scratch_peak={d} scratch_allocations={d}\n", .{ shape, body.written().len, counter.peak, counter.alloc_calls });
    }
}

test "public graph metric borrowed wire source scan captures proofs after capability validation" {
    const Case = struct {
        fn run(a: std.mem.Allocator) !void {
            const authority = db_mod.types.document_authority;
            const proof: authority.Authority = .{ .group = 7, .version = 9, .digest = @splat(3) };
            const source = "{\"escaped\":\"a\\nb\",\"n\":1e2,\"items\":[{},[]]}";
            const envelope = try authority.encode(a, proof, source);
            defer a.free(envelope);
            for (0..2) |order| {
                const profile = "\"profile\":{\"document_authority_version\":1},";
                const wire = try std.fmt.allocPrint(a, "{{\"responses\":[{{{s}\"took\":0,\"hits\":{{\"total\":{{\"value\":1,\"relation\":\"exact\"}},\"hits\":[{{\"_id\":\"doc\",\"_score\":1,\"_source\":{s}}}]}},{s}\"status\":200}}]}}", .{ if (order == 0) profile else "", envelope, if (order == 1) profile else "" });
                defer a.free(wire);
                var result = try parseRemoteSearchResultWithAuthority(a, a, wire, 7, null);
                defer result.deinit();
                try std.testing.expectEqualStrings(source, result.hits[0].stored_data.?);
                try std.testing.expect(result.hits[0].document_authority.?.eql(proof));
            }
            // Marker-like user fields from old providers are never interpreted.
            const legacy = "{\"responses\":[{\"took\":0,\"status\":200,\"hits\":{\"total\":{\"value\":1,\"relation\":\"exact\"},\"hits\":[{\"_id\":\"x\",\"_score\":1,\"_source\":{\"__antfly_document_authority_v1\":\"user data\",\"document\":[]}}]}}]}";
            var result = try parseRemoteSearchResultWithAuthority(a, a, legacy, 7, null);
            defer result.deinit();
            try std.testing.expectEqual(@as(u32, 0), result.document_authority_version);
            try std.testing.expect(result.hits[0].document_authority == null);
        }
    };
    try Case.run(std.testing.allocator);
    try @import("antfly_platform").allocator.checkAllAllocationFailures(std.testing.allocator, Case.run, .{});
}

test "public graph metric borrowed wire source scan rejects invalid authority envelopes" {
    const a = std.testing.allocator;
    const proof = "{\"group\":7,\"version\":9,\"sha256\":\"0303030303030303030303030303030303030303030303030303030303030303\"}";
    const valid = "\"__antfly_document_authority_v1\":" ++ proof;
    const invalid = [_][]const u8{
        "null",
        "{}",
        "{\"__antfly_document_authority_v1\":null}",
        "{\"__antfly_document_authority_v1\":{}}",
        "{\"__antfly_document_authority_v1\":{\"group\":0,\"version\":9,\"sha256\":\"invalid\"}}",
        "{" ++ valid ++ ",\"document\":null}",
        "{" ++ valid ++ ",\"document\":[]}",
        "{" ++ valid ++ ",\"extra\":0}",
        "{" ++ valid ++ "," ++ valid ++ "}",
        "{" ++ valid ++ ",\"document\":{},\"\\u0064ocument\":{}}",
        "{" ++ valid ++ ",\"document\":{\"x\":0,\"\\u0078\":1}}",
    };
    for (invalid) |source| {
        const wire = try std.fmt.allocPrint(a, "{{\"responses\":[{{\"took\":0,\"status\":200,\"hits\":{{\"total\":{{\"value\":1,\"relation\":\"exact\"}},\"hits\":[{{\"_id\":\"doc\",\"_score\":1,\"_source\":{s}}}]}},\"profile\":{{\"document_authority_version\":1}}}}]}}", .{source});
        defer a.free(wire);
        try std.testing.expectError(error.InvalidRemoteResponse, parseRemoteSearchResultWithAuthority(a, a, wire, 7, null));
    }
}

test "api query contract worker computed spans preserve numbers and reject malformed objects" {
    const a = std.testing.allocator;
    const prefix = "{\"responses\":[{\"hits\":{\"total\":{\"value\":1,\"relation\":\"exact\"},\"hits\":[{\"_id\":\"a\",\"_score\":1,\"_computed\":";
    const suffix = "}]},\"status\":200,\"table\":\"docs\",\"took\":0}]}";
    const body = prefix ++ "{\"integer\":9007199254740993,\"decimal\":1e0,\"text\":\"\\u03bb\\n\"}" ++ suffix;
    var result = try parseRemoteSearchResult(a, body);
    defer result.deinit();
    try std.testing.expectEqualStrings("{\"integer\":9007199254740993,\"decimal\":1e0,\"text\":\"\\u03bb\\n\"}", result.hits[0].computed_json.?);
    try std.testing.expectError(error.InvalidRemoteResponse, parseRemoteSearchResult(a, prefix ++ "[]" ++ suffix));
    try std.testing.expectError(error.InvalidRemoteResponse, parseRemoteSearchResult(a, prefix ++ "{\"x\":1,\"x\":2}" ++ suffix));
    try std.testing.expectError(error.InvalidRemoteResponse, parseRemoteSearchResult(a, prefix ++ "{\"x\":NaN}" ++ suffix));
}

// A complete primary reduction has no relevance lists. The same cohort
// owns its rows and the ordinary global reducer consumes the pinned bodies.
pub fn primaryReduction(req: db_mod.types.SearchRequest) bool {
    return req.aggregations_json.len != 0 and (req.count_only or req.limit == 0) and
        req.index_name == null and req.primary_text_index_name == null and
        (req.return_mode == .parent or req.return_mode == .member) and !req.hierarchy_grouped_matches and req.hierarchy_group_level != .unit and
        req.highlight == null and supportsPrimaryRowFilters(req) and
        (req.full_text == null or req.full_text.? == .match_all) and req.full_text_queries.len == 0 and
        req.query == .match_all and req.dense == null and req.dense_queries.len == 0 and
        req.sparse == null and req.sparse_queries.len == 0 and req.graph_queries.len == 0 and
        req.distributed_text_stats.len == 0 and req.offset == 0;
}

/// A ranked owner can answer bound graph membership directly from the
/// primary transaction. Its physical key order supplies the ID tiebreaker.
pub fn statementPrimaryComponent(req: db_mod.types.SearchRequest) ?usize {
    if (req.full_text_queries.len <= 1) return 0;
    const primary = req.primary_text_index_name orelse return null;
    if (primary.len == 0) return null;
    for (req.full_text_queries, 0..) |list, i|
        if (std.mem.eql(u8, list.index_name, primary)) return i;
    return null;
}

pub fn hasBackgroundAnchor(req: db_mod.types.SearchRequest) bool {
    return statementPrimaryComponent(req) != null;
}

/// Lists that score the same primary can share a document predicate
/// reader. A dense list joins that population only after capture proves
/// its revision and identity generation match the text reader's cut.
pub fn sharesPrimaryForTextFilters(req: db_mod.types.SearchRequest) bool {
    if (req.doc_filter_bindings.len != 0 or req.aggregations_json.len != 0) return false;
    // One unnamed text partner is already the selected reader.
    if (req.full_text_queries.len == 0) return req.full_text != null and req.dense_queries.len != 0;
    const primary = req.primary_text_index_name orelse return false;
    if (primary.len == 0) return false;
    if (req.index_name) |name| if (!std.mem.eql(u8, name, primary)) return false;
    for (req.full_text_queries) |list| {
        if (!std.mem.eql(u8, list.index_name, primary)) return false;
    }
    return true;
}

test "local query contract shares the predicate reader only for lists on the same bound primary" {
    const first = db_mod.types.NamedFullTextQuery{ .name = "first", .index_name = "main", .query = .match_all };
    var second = first;
    second.name = "second";
    var req: db_mod.types.SearchRequest = .{
        .primary_text_index_name = "main",
        .full_text_queries = &.{ first, second },
        .list_filters = &.{.{ .list = "first", .filter_query_json = "{}" }},
    };
    try std.testing.expect(sharesPrimaryForTextFilters(req));
    try std.testing.expect(!hasUniqueHybridPrimary(req));
    req.dense_queries = &.{.{ .name = "vec", .index_name = "vec", .query = .{ .vector = &.{ 1, 0 }, .k = 1 } }};
    try std.testing.expect(sharesPrimaryForTextFilters(req));
    var single = req;
    single.full_text_queries = &.{};
    try std.testing.expect(!sharesPrimaryForTextFilters(single));
    single.full_text = .{ .match = .{ .field = "body", .text = "alpha" } };
    try std.testing.expect(sharesPrimaryForTextFilters(single));
    req.aggregations_json = "{}";
    try std.testing.expect(!sharesPrimaryForTextFilters(req));
    req.aggregations_json = "";
    req.index_name = "different";
    try std.testing.expect(!sharesPrimaryForTextFilters(req));
    req.index_name = "main";
    second.index_name = "different";
    req.full_text_queries = &.{ first, second };
    try std.testing.expect(!sharesPrimaryForTextFilters(req));
    try std.testing.expect(hasUniqueHybridPrimary(req));
    req.primary_text_index_name = null;
    try std.testing.expect(!sharesPrimaryForTextFilters(req));
}

pub fn hasUniqueHybridPrimary(req: db_mod.types.SearchRequest) bool {
    const primary = statementPrimaryComponent(req) orelse return false;
    const lists = req.full_text_queries;
    if (lists.len < 2) return false;
    for (lists[primary + 1 ..]) |list| {
        if (std.mem.eql(u8, list.index_name, lists[primary].index_name)) return false;
    }
    if (req.index_name) |name| {
        if (name.len != 0 and !std.mem.eql(u8, name, lists[0].index_name) and
            !std.mem.eql(u8, name, lists[primary].index_name)) return false;
    }
    return true;
}

/// Ordinary owners execute the complete predicate already bound by the
/// coordinator. A graph reservation instead needs the independent grant
/// while resolving reachability. Never drop a grant that is not present
/// in the ordinary predicate, including on a route with no wire hop.
pub fn validateInlineAuthority(a: std.mem.Allocator, req: db_mod.types.SearchRequest) !void {
    if (req.authorization_filter_query_json.len == 0) return;
    const user_filter = try filter_predicate.stripInjectedPolicyAlloc(a, req.filter_query_json, req.authorization_filter_query_json) orelse
        return error.Forbidden;
    if (user_filter.len != 0) a.free(user_filter);
}

/// One text owner can produce an exact ordered prefix from its pinned
/// postings. Cursors belong to a retained cover, and composed rankings
/// must impose their own order after fusion.
pub fn statementOrderedText(req: db_mod.types.SearchRequest) bool {
    return req.order_by.len != 0 and req.limit != 0 and !req.count_only and
        req.search_after.len == 0 and req.search_before.len == 0 and
        req.native_query_cut == null and req.remote_snapshot == null and req.read_mode != .snapshot and
        req.aggregations_json.len == 0 and req.relation_aggregations_json.len == 0 and
        (req.return_mode == .parent or req.return_mode == .member) and !req.hierarchy_grouped_matches and
        req.hierarchy_group_level != .unit and req.hierarchy_children == null and
        req.dense == null and req.dense_queries.len == 0 and req.sparse == null and req.sparse_queries.len == 0 and
        req.graph_queries.len == 0 and req.graph_retrievers.len == 0 and req.graph_metric_queries.len == 0 and
        req.graph_metric_rerank == null and req.full_text_queries.len <= 1 and
        (@import("../storage/db/query/control_contract.zig").hasStatementText(req) or
            (req.query == .match_all and req.index_name != null));
}

pub const statementSortNeedsSchema = @import("../storage/db/query/search_exec.zig").requestNeedsNativeSortValues;

pub fn primaryMembershipPage(req: db_mod.types.SearchRequest) bool {
    return req.limit != 0 and !req.count_only and primaryStatementRows(req);
}

/// Counts and ID-ordered pages use the same predicate, visibility and primary
/// owner range. Only a page can supply keys for a join or graph binding.
pub fn primaryStatementRows(req: db_mod.types.SearchRequest) bool {
    if (req.order_by.len != 0 and (req.order_by.len != 1 or req.order_by[0].desc or
        !std.mem.eql(u8, req.order_by[0].field, "_id"))) return false;
    if (req.search_after.len != 0 and
        (req.order_by.len != 1 or req.offset != 0 or req.limit == 0 or req.count_only or req.include_stored or
            req.search_after.len != 1 or req.search_after[0] != .string)) return false;
    return req.aggregations_json.len == 0 and req.relation_aggregations_json.len == 0 and
        req.search_before.len == 0 and req.index_name == null and req.primary_text_index_name == null and
        (req.return_mode == .parent or req.return_mode == .member) and !req.hierarchy_grouped_matches and req.hierarchy_group_level != .unit and req.hierarchy_children == null and
        req.highlight == null and supportsPrimaryRowFilters(req) and req.query == .match_all and
        (req.full_text == null or req.full_text.? == .match_all) and req.full_text_queries.len == 0 and
        req.dense == null and req.dense_queries.len == 0 and req.sparse == null and req.sparse_queries.len == 0 and
        req.graph_queries.len == 0 and req.graph_retrievers.len == 0 and req.distributed_text_stats.len == 0 and
        req.doc_filter_bindings.len == 0 and req.list_filters.len == 0;
}

test "local query contract recognizes an ID ordered graph-only statement across the retained wire" {
    const a = std.testing.allocator;
    var parsed = try query_contract.parsePublicQueryRequest(a, null, "docs",
        \\{"fields":[],"limit":10,"order_by":[{"field":"_id"}],"query":{"bool":{"filter":[{"reachable":{"index":"cites","start":{"keys":["a"]}}}]}}}
    );
    defer parsed.deinit(a);
    try std.testing.expect(primaryMembershipPage(parsed.req));
    var modes = parsed.req;
    modes.return_mode = .member;
    try std.testing.expect(primaryMembershipPage(modes));
    modes.return_mode = .unit;
    try std.testing.expect(!primaryMembershipPage(modes));
    var reservation = parsed.req;
    reservation.filter_query_json = "{\"match_none\":{}}";
    reservation.parsed_filter = null;
    const wire = try encodeQueryRequest(a, reservation);
    defer a.free(wire);
    var remote = try query_contract.parseQueryRequest(a, null, "docs", wire);
    defer remote.deinit(a);
    try std.testing.expect(primaryMembershipPage(remote.req));
    try std.testing.expect(!remote.req.include_stored);
    try std.testing.expectEqualStrings("_id", remote.req.order_by[0].field);
    var next = remote.req;
    next.search_after = &.{.{ .string = "row-4096" }};
    try std.testing.expect(primaryMembershipPage(next));
    const after = try encodeQueryRequest(a, next);
    defer a.free(after);
    var page = try query_contract.parseQueryRequest(a, null, "docs", after);
    defer page.deinit(a);
    try std.testing.expect(primaryMembershipPage(page.req));
    try std.testing.expectEqualStrings("row-4096", page.req.search_after[0].string);
    next.search_after = &.{.{ .integer = 1 }};
    try std.testing.expect(!primaryMembershipPage(next));
    next.search_after = page.req.search_after;
    next.order_by = &.{};
    try std.testing.expect(!primaryMembershipPage(next));
    reservation.order_by = &.{.{ .field = "_id", .desc = true }};
    try std.testing.expect(!primaryMembershipPage(reservation));
    reservation.order_by = &.{};
    reservation.full_text = .{ .match = .{ .field = "body", .text = "hello" } };
    try std.testing.expect(!primaryMembershipPage(reservation));
}

pub fn supportsPrimaryRowFilters(req: db_mod.types.SearchRequest) bool {
    if (req.filter_text) |text| if (!query_contract.statementRowPredicate(text)) return false;
    if (req.exclusion_text) |text| if (!query_contract.statementRowPredicate(text)) return false;
    return true;
}

/// A range can be eliminated from the document predicate only when every output
/// uses that exact range and both boundaries are complete materialized buckets.
/// Only a root histogram can supply the hit total directly. Grouped-only
/// reductions prove the same predicate on an independent count layout.
pub fn temporalStatementConstraints(a: std.mem.Allocator, req: db_mod.types.SearchRequest) !?[]db_mod.aggregations.FixedConstraint {
    return temporalStatementConstraintsWithRequests(a, req, null);
}

/// Capture already owns the decoded request for execution. Use that very
/// same slice to establish coverage, including the filtered-range proof.
pub fn temporalStatementConstraintsWithRequests(
    a: std.mem.Allocator,
    req: db_mod.types.SearchRequest,
    parsed: ?[]const db_mod.aggregations.SearchAggregationRequest,
) !?[]db_mod.aggregations.FixedConstraint {
    if (req.limit != 0 or req.offset != 0 or !canConsiderAlgebraicAggregations(req) or req.aggregations_json.len == 0) return null;
    // Buckets describe the complete owner range. Even a fully proved time
    // predicate cannot substitute for a separate per-document authority cut.
    if (req.authorization_filter_query_json.len != 0 or req.document_authority_mode != .none or
        req.list_filters.len != 0 or req.doc_filter_bindings.len != 0 or req.hierarchy_children != null) return null;
    const requests = parsed orelse try query_contract.parseAggregationRequestsJson(a, req.aggregations_json);
    defer if (parsed == null) query_contract.freeAggregationRequests(a, requests);
    if (requests.len == 0) return null;
    for (requests) |request| {
        const h = db_mod.aggregations.temporalHistogram(request) orelse return null;
        if (h.min_doc_count > 1 or h.size != 0 or h.from != 0 or
            h.algebraic_join != null or h.aggregations.len != 0) return null;
    }
    // An unfiltered histogram can omit documents without timestamps.
    // An empty plan requires independent pinned primary counts on every owner.
    if (req.query == .match_all and req.filter_text == null and req.filter_query_json.len == 0) {
        for (requests) |h| if (!std.mem.eql(u8, h.type, "date_histogram") or
            h.date_bounds_start.len != 0 or h.date_bounds_end.len != 0 or h.bucket_origin.len != 0) return null;
        return &.{};
    }
    return temporalMaterializedConstraintsAlloc(a, req, requests);
}

fn temporalMaterializedConstraintsAlloc(
    a: std.mem.Allocator,
    req: db_mod.types.SearchRequest,
    parsed: ?[]const db_mod.aggregations.SearchAggregationRequest,
) !?[]db_mod.aggregations.FixedConstraint {
    if (req.query != .match_all or (if (req.full_text) |text| text != .match_all else false) or req.aggregations_json.len == 0) return null;
    const requests = parsed orelse (query_contract.parseAggregationRequestsJson(a, req.aggregations_json) catch |err| switch (err) {
        error.OutOfMemory => return error.OutOfMemory,
        else => return null,
    });
    defer if (parsed == null) query_contract.freeAggregationRequests(a, requests);
    if (requests.len == 0) return null;
    var field: []const u8 = "";
    var range: ?db_mod.algebraic.ir.TimeRange = null;
    for (requests) |request| {
        const hist = db_mod.aggregations.temporalHistogram(request) orelse return null;
        if (hist.bucket_origin.len != 0) return null;
        const dt = @import("../datetime.zig");
        const source_range = try temporalSourceRangeAlloc(a, req, hist.field) orelse return null;
        const first = source_range.start_ns;
        const last = source_range.end_ns;
        if (first >= last) return null;
        // Presentation bounds are optional, but when supplied must describe
        // the same source extent. Disabling gap filling never changes proof.
        if (hist.date_bounds_start.len > 0 and ((dt.parseRfc3339ToSignedNs(hist.date_bounds_start) orelse return null) != first or (dt.parseRfc3339ToSignedNs(hist.date_bounds_end) orelse return null) != last)) return null;
        const agg = @import("../search/aggregation.zig");
        const interval = agg.parseDateInterval(hist.calendar_interval, hist.fixed_interval, "") catch return null;
        if ((agg.truncateSignedToInterval(first, interval) catch return null) != first or (agg.truncateSignedToInterval(last, interval) catch return null) != last) return null;
        if (range) |prior| {
            if (!std.mem.eql(u8, field, hist.field) or prior.start_ns != first or prior.end_ns != last) return null;
        } else {
            field = hist.field;
            range = .{ .start_ns = first, .end_ns = last };
        }
    }
    var constraints = std.ArrayListUnmanaged(db_mod.aggregations.FixedConstraint).empty;
    defer {
        for (constraints.items) |c| {
            a.free(c.field);
            a.free(c.value);
        }
        constraints.deinit(a);
    }
    var found = false;
    if (req.filter_text) |text| {
        if (!try collectTemporalTextPredicate(a, text, field, range.?, &found, &constraints)) return null;
    }
    if (req.filter_query_json.len > 0) {
        var scratch = std.heap.ArenaAllocator.init(a);
        defer scratch.deinit();
        const tree = filter_predicate.treeFor(scratch.allocator(), req.parsed_filter, req.filter_query_json) catch return null;
        if (!try collectTemporalMaterializedPredicate(a, tree, field, range.?, &found, &constraints)) return null;
    }
    if (!found) return null;
    try constraints.append(a, .{ .field = try a.dupe(u8, field), .value = try a.dupe(u8, ""), .time_range = range });
    return try constraints.toOwnedSlice(a);
}

fn temporalSourceRangeAlloc(a: std.mem.Allocator, req: db_mod.types.SearchRequest, field: []const u8) !?db_mod.algebraic.ir.TimeRange {
    if (req.filter_text) |text| if (try temporalSourceTextRange(a, text, field)) |range| return range;
    if (req.filter_query_json.len == 0) return null;
    var scratch = std.heap.ArenaAllocator.init(a);
    defer scratch.deinit();
    const tree = filter_predicate.treeFor(scratch.allocator(), req.parsed_filter, req.filter_query_json) catch return null;
    return temporalSourceJsonRange(scratch.allocator(), tree, field);
}

fn temporalSourceTextRange(a: std.mem.Allocator, query: db_mod.types.TextQuery, field: []const u8) std.mem.Allocator.Error!?db_mod.algebraic.ir.TimeRange {
    switch (query) {
        .date_range => |range| {
            if (!try temporalFieldMatchesPath(a, range.field, field) or range.start_ns == null or range.end_ns == null or !range.inclusive_start or range.inclusive_end) return null;
            return .{ .start_ns = range.start_ns.?, .end_ns = range.end_ns.? };
        },
        .bool_query => |clauses| {
            if (!temporalTextFilterCanConsider(query)) return null;
            for (clauses.must) |child| if (try temporalSourceTextRange(a, child, field)) |range| return range;
            return null;
        },
        else => return null,
    }
}

fn temporalPredicateMatchesField(a: std.mem.Allocator, predicate: std.json.Value, field: []const u8) std.mem.Allocator.Error!bool {
    // A dotted aggregation path and a literal pointer segment containing
    // dots select different values. Use the same proof as scalar pushdown.
    if (predicate.object.get("field") != null and predicate.object.get("path") != null) return false;
    const raw = predicate.object.get("field") orelse predicate.object.get("path") orelse return false;
    if (raw != .string) return false;
    return temporalFieldMatchesPath(a, raw.string, field);
}

// Typed filters also become path predicates for exact evaluation. Normalize
// their paths on both range discovery and the final all-conjuncts proof.
fn temporalFieldMatchesPath(a: std.mem.Allocator, raw: []const u8, field: []const u8) std.mem.Allocator.Error!bool {
    const path = filter_predicate.nativeFilterFieldAlloc(a, raw) catch |err| switch (err) {
        error.InvalidArgument => return false,
        error.OutOfMemory => return error.OutOfMemory,
    };
    defer if (raw[0] == '/') a.free(path);
    return std.mem.eql(u8, path, field);
}

fn temporalSourceJsonRange(a: std.mem.Allocator, value: std.json.Value, field: []const u8) std.mem.Allocator.Error!?db_mod.algebraic.ir.TimeRange {
    if (value != .object) return null;
    if (value.object.get("conjuncts")) |children| {
        if (children != .array) return null;
        for (children.array.items) |child| if (try temporalSourceJsonRange(a, child, field)) |range| return range;
    }
    if (value.object.get("bool")) |clauses| {
        if (clauses != .object) return null;
        inline for (.{ "must", "filter" }) |key| if (clauses.object.get(key)) |children| {
            if (children != .array) return null;
            for (children.array.items) |child| if (try temporalSourceJsonRange(a, child, field)) |range| return range;
        };
    }
    const predicate = value.object.get("date_range") orelse value.object.get("range") orelse return null;
    if (predicate != .object) return null;
    if (!try temporalPredicateMatchesField(a, predicate, field)) return null;
    const first = predicate.object.get("start_ns") orelse predicate.object.get("start") orelse predicate.object.get("gte") orelse return null;
    const last = predicate.object.get("end_ns") orelse predicate.object.get("end") orelse predicate.object.get("lt") orelse return null;
    const dt = @import("../datetime.zig");
    return .{
        .start_ns = (if (first == .string) dt.parseRfc3339ToSignedNs(first.string) else dt.rangeNanoseconds(first)) orelse return null,
        .end_ns = (if (last == .string) dt.parseRfc3339ToSignedNs(last.string) else dt.rangeNanoseconds(last)) orelse return null,
    };
}

fn collectTemporalMaterializedPredicate(a: std.mem.Allocator, value: std.json.Value, field: []const u8, range: db_mod.algebraic.ir.TimeRange, found: *bool, out: *std.ArrayListUnmanaged(db_mod.aggregations.FixedConstraint)) anyerror!bool {
    if (value != .object) return false;
    if (value.object.get("conjuncts")) |children| {
        if (value.object.count() != 1 or children != .array) return false;
        for (children.array.items) |child| if (!try collectTemporalMaterializedPredicate(a, child, field, range, found, out)) return false;
        return true;
    }
    if (value.object.get("bool")) |clauses| {
        if (value.object.count() != 1 or clauses != .object) return false;
        var it = clauses.object.iterator();
        while (it.next()) |entry| {
            if ((!std.mem.eql(u8, entry.key_ptr.*, "must") and !std.mem.eql(u8, entry.key_ptr.*, "filter")) or entry.value_ptr.* != .array) return false;
            for (entry.value_ptr.array.items) |child| if (!try collectTemporalMaterializedPredicate(a, child, field, range, found, out)) return false;
        }
        return true;
    }
    if (value.object.get("date_range")) |predicate| {
        if (value.object.count() != 1 or predicate != .object) return false;
        if (!try temporalPredicateMatchesField(a, predicate, field)) return false;
        const first = predicate.object.get("start_ns") orelse predicate.object.get("start") orelse return false;
        const last = predicate.object.get("end_ns") orelse predicate.object.get("end") orelse return false;
        if (predicate.object.get("inclusive_start")) |flag| if (flag != .bool or !flag.bool) return false;
        if (predicate.object.get("inclusive_end")) |flag| if (flag != .bool or flag.bool) return false;
        const dt = @import("../datetime.zig");
        const first_ns = if (first == .string) dt.parseRfc3339ToSignedNs(first.string) else dt.rangeNanoseconds(first);
        const last_ns = if (last == .string) dt.parseRfc3339ToSignedNs(last.string) else dt.rangeNanoseconds(last);
        if ((first_ns orelse return false) != range.start_ns or (last_ns orelse return false) != range.end_ns) return false;
        found.* = true;
        return true;
    }
    if (value.object.get("range")) |predicate| {
        if (value.object.count() != 1 or predicate != .object or predicate.object.count() != 3) return false;
        if (!try temporalPredicateMatchesField(a, predicate, field)) return false;
        const first = predicate.object.get("gte") orelse return false;
        const last = predicate.object.get("lt") orelse return false;
        if (first != .string or last != .string) return false;
        const dt = @import("../datetime.zig");
        if ((dt.parseRfc3339ToSignedNs(first.string) orelse return false) != range.start_ns or (dt.parseRfc3339ToSignedNs(last.string) orelse return false) != range.end_ns) return false;
        found.* = true;
        return true;
    }
    return try collectAlgebraicFilterConstraints(a, value, out);
}

/// A TTL table can use materialized counts only if the actual source predicate
/// excludes every document that can expire before the execution deadline.
pub fn temporalRangeVisibleThroughDeadline(req: db_mod.types.SearchRequest, constraints: []const db_mod.aggregations.FixedConstraint, ttl_field: []const u8, duration_ns: u64, wall_ns: u64, monotonic_ns: u64) bool {
    if (duration_ns == 0) return true;
    const deadline = req.execution_deadline_ns orelse return false;
    const horizon = @as(i128, wall_ns) + (deadline -| monotonic_ns) - @as(i128, duration_ns);
    for (constraints) |constraint| if (constraint.time_range) |range| {
        if (std.mem.eql(u8, constraint.field, ttl_field) and range.start_ns >= horizon) return true;
    };
    return false;
}

pub fn temporalTextFilterCanConsider(query: db_mod.types.TextQuery) bool {
    return switch (query) {
        .date_range => true,
        .value => |value| value.kind == .equals and value.case_sensitive,
        .bool_query => |clauses| blk: {
            if (clauses.should.len != 0 or clauses.must_not.len != 0 or clauses.min_should != 0 or clauses.must.len == 0) break :blk false;
            for (clauses.must) |child| if (!temporalTextFilterCanConsider(child)) break :blk false;
            break :blk true;
        },
        else => false,
    };
}

fn collectTemporalTextPredicate(a: std.mem.Allocator, query: db_mod.types.TextQuery, field: []const u8, range: db_mod.algebraic.ir.TimeRange, found: *bool, out: *std.ArrayListUnmanaged(db_mod.aggregations.FixedConstraint)) anyerror!bool {
    switch (query) {
        .date_range => {
            const actual = try temporalSourceTextRange(a, query, field) orelse return false;
            if (actual.start_ns != range.start_ns or actual.end_ns != range.end_ns) return false;
            found.* = true;
            return true;
        },
        .value => |value| {
            if (value.kind != .equals or !value.case_sensitive) return false;
            try appendAlgebraicConstraint(out, a, value.field, value.text);
            return true;
        },
        .bool_query => |clauses| {
            if (!temporalTextFilterCanConsider(query)) return false;
            for (clauses.must) |child| if (!try collectTemporalTextPredicate(a, child, field, range, found, out)) return false;
            return true;
        },
        else => return false,
    }
}

/// Private coarse protocol: planners and physical index handles stay at the
/// storage owner. Shards export complete algebraic states, never local top-N.
pub const TemporalShard = struct {
    /// Distinct pending keys evaluated against this owner's pinned base.
    /// An advisory count only, never evidence of completeness or authority.
    pending_keys: ?u32 = null,
    primary_total: ?u64 = null,
    /// Number of primary rows satisfying a filtered, grouped-only statement.
    /// Absent proof always requires an exact read on the same pinned readers.
    matched_total: ?u64 = null,
    signature: []const u8,
    partials: [][]const db_mod.algebraic.distributed.Partial,
};
pub const TemporalWire = struct {
    temporal_query: []const u8,
    table_name: []const u8,
    shards_json: ?[]const u8 = null,
    /// Portable remaining budget; monotonic clock epochs differ between nodes.
    /// Kept outside the query so it is present even without a native read cut.
    timeout_ms: ?u32 = null,

    pub fn executionDeadline(self: @This(), started_ns: u64, parsed: ?u64, transport: ?u64) ?u64 {
        var deadline = parsed;
        const relative: ?u64 = if (self.timeout_ms) |ms| started_ns +| @as(u64, ms) *| std.time.ns_per_ms else null;
        for ([_]?u64{ relative, transport }) |candidate| if (candidate) |limit| {
            deadline = if (deadline) |existing| @min(existing, limit) else limit;
        };
        return deadline;
    }
};

test "time series owner budgets are portable and never extend an admitted deadline" {
    const wire: TemporalWire = .{ .temporal_query = "{}", .table_name = "readings", .timeout_ms = 5 };
    try std.testing.expectEqual(@as(?u64, 105_000_000), wire.executionDeadline(100_000_000, null, null));
    try std.testing.expectEqual(@as(?u64, 15_000_000), wire.executionDeadline(10_000_000, null, null));
    try std.testing.expectEqual(@as(?u64, 101_000_000), wire.executionDeadline(100_000_000, null, 101_000_000));
    try std.testing.expectEqual(@as(?u64, 102_000_000), wire.executionDeadline(100_000_000, 102_000_000, 103_000_000));
    const expired: TemporalWire = .{ .temporal_query = "{}", .table_name = "readings", .timeout_ms = 0 };
    try std.testing.expectEqual(@as(?u64, 100_000_000), expired.executionDeadline(100_000_000, null, null));
    const unbounded: TemporalWire = .{ .temporal_query = "{}", .table_name = "readings" };
    try std.testing.expect(unbounded.executionDeadline(100_000_000, null, null) == null);
}
pub const temporal_max_cells: usize = 1_000_000;
pub const temporal_max_bytes: usize = 64 * 1024 * 1024;

test "time series TTL visibility must hold through the entire deadline" {
    const constraints = [_]db_mod.aggregations.FixedConstraint{.{ .field = "ts", .value = "", .time_range = .{ .start_ns = 950, .end_ns = 1000 } }};
    const req: db_mod.types.SearchRequest = .{ .execution_deadline_ns = 150 };
    try std.testing.expect(temporalRangeVisibleThroughDeadline(req, &constraints, "ts", 100, 1000, 100));
    try std.testing.expect(!temporalRangeVisibleThroughDeadline(.{ .execution_deadline_ns = 151 }, &constraints, "ts", 100, 1000, 100));
    try std.testing.expect(!temporalRangeVisibleThroughDeadline(req, &constraints, "other", 100, 1000, 100));
    try std.testing.expect(!temporalRangeVisibleThroughDeadline(.{}, &constraints, "ts", 100, 1000, 100));
    try std.testing.expect(temporalRangeVisibleThroughDeadline(.{}, &.{}, "", 0, 1000, 100));
}

pub fn canConsiderAlgebraicAggregations(req: db_mod.types.SearchRequest) bool {
    return (if (req.full_text) |query| query == .match_all else true) and
        (if (req.filter_text) |query| temporalTextFilterCanConsider(query) else true) and
        req.exclusion_text == null and
        req.exclusion_query_json.len == 0 and
        req.full_text_queries.len == 0 and
        req.dense == null and
        req.sparse == null and
        req.dense_queries.len == 0 and
        req.sparse_queries.len == 0 and
        req.graph_queries.len == 0 and
        req.merge_config == null and
        req.reranker == null and
        req.pruner == null and
        req.filter_prefix.len == 0 and
        req.filter_ids.len == 0 and
        req.exclude_ids.len == 0 and
        req.filter_doc_ids.len == 0 and
        !req.filter_doc_ids_positive and
        req.exclude_doc_ids.len == 0 and
        !searchRequestHasResolvedDocFilter(req) and
        req.distance_over == null and
        req.distance_under == null;
}

pub const TemporalDecline = enum {
    scan_unsupported_temporal_shape,
    scan_unproven_temporal_predicate,
    scan_missing_temporal_index,
    scan_temporal_index_not_ready,
    scan_stale_temporal_index,
    scan_temporal_ttl_visibility,
    scan_temporal_materialization_declined,
    scan_temporal_schema_changed,
    scan_temporal_owner_unavailable,
    scan_temporal_budget,
};

/// Coordinator admission is separate from the exact scan's source budget.
/// Exhaustion declines an accelerator; it is never a query failure by itself.
pub const TemporalTransferBudget = struct {
    remaining_bytes: usize = temporal_max_bytes,
    remaining_cells: usize = temporal_max_cells,
    pub fn acceptBytes(self: *@This(), count: usize) bool {
        if (count > self.remaining_bytes) return false;
        self.remaining_bytes -= count;
        return true;
    }
    pub fn acceptCells(self: *@This(), count: usize) bool {
        if (count > self.remaining_cells) return false;
        self.remaining_cells -= count;
        return true;
    }
};

test "time series distributed transfer declines before exceeding shared budgets" {
    var budget = TemporalTransferBudget{ .remaining_bytes = 9, .remaining_cells = 3 };
    try std.testing.expect(budget.acceptBytes(5));
    try std.testing.expect(!budget.acceptBytes(5));
    try std.testing.expectEqual(@as(usize, 4), budget.remaining_bytes);
    try std.testing.expect(budget.acceptCells(2));
    try std.testing.expect(!budget.acceptCells(2));
    try std.testing.expect(budget.acceptCells(1));
}
