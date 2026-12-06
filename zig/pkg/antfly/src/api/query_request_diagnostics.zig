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
const contextual_operations = @import("contextual_operations.zig");
const graph = @import("graph_request_diagnostics.zig");
const query_contract = @import("antfly_local_sources").api_query_contract;
const reranking = @import("antfly_reranking");

/// Owns structured diagnostics produced while executing one public query.
/// Storage lives on the request stack so reused worker threads and nested
/// internal queries cannot leak details between requests.
pub const Context = struct {
    validation: query_contract.ValidationDiagnosticStorage = .{},
    graph: graph.Context = .{},
    reranker_candidate_limit: reranking.CandidateLimitDiagnosticStorage = .{},
};

/// Binds request-owned diagnostic storage for synchronous query execution.
/// Bindings are stackable and restore the caller when an internal query exits.
pub const Scope = struct {
    validation: query_contract.ValidationDiagnosticBinding,
    graph: graph.Scope,
    reranker_candidate_limit: reranking.CandidateLimitDiagnosticBinding,

    pub fn init(context: *Context) Scope {
        return .{
            .validation = query_contract.bindValidationDiagnostic(&context.validation),
            .graph = graph.Scope.init(&context.graph),
            .reranker_candidate_limit = reranking.bindCandidateLimitDiagnostic(&context.reranker_candidate_limit),
        };
    }

    pub fn deinit(self: Scope) void {
        self.reranker_candidate_limit.deinit();
        self.graph.deinit();
        self.validation.deinit();
    }
};

pub fn reset() void {
    query_contract.resetValidationDiagnostic();
    graph.reset();
    reranking.resetCandidateLimitDiagnostic();
}

/// A single response body for standalone, multi-query and serverless routes.
/// Only literal field paths and messages leave request-owned storage.
fn takeValidationErrorBody(alloc: std.mem.Allocator, table_name: []const u8) !?[]u8 {
    const diagnostic = query_contract.takeValidationDiagnostic() orelse return null;
    std.log.warn("public query validation failed table={s} pointer={s} reason={s}", .{ table_name, diagnostic.pointer, diagnostic.message });
    return try std.json.Stringify.valueAlloc(alloc, .{
        .@"error" = "invalid_query_request",
        .message = diagnostic.message,
        .pointer = diagnostic.pointer,
        .retryable = false,
    }, .{});
}

/// Catalog binding and generated envelopes can reject a query before canonical
/// parsing runs. Recover its canonical field diagnostic only on that error path;
/// successful queries incur no extra parse or allocation.
pub fn validationErrorBodyForRequest(alloc: std.mem.Allocator, table_name: []const u8, body: []const u8) !?[]u8 {
    if (try takeValidationErrorBody(alloc, table_name)) |error_body| return error_body;
    return recoverValidationErrorBody(alloc, table_name, body);
}

/// The global envelope can fail before the target table is known or a query
/// diagnostic scope exists. Diagnose only this body (one line for NDJSON).
pub fn invalidGlobalQueryResponse(alloc: std.mem.Allocator, body: []const u8) !contextual_operations.OwnedResponse {
    if (try recoverValidationErrorBody(alloc, "", body)) |error_body|
        return contextual_operations.jsonWithStatus(400, error_body, false);
    return contextual_operations.textAlloc(alloc, 400, "invalid query request");
}

fn recoverValidationErrorBody(alloc: std.mem.Allocator, table_name: []const u8, body: []const u8) !?[]u8 {
    var context: Context = .{};
    const scope = Scope.init(&context);
    defer scope.deinit();
    var parsed = query_contract.parseQueryRequest(alloc, null, table_name, body) catch |err| {
        if (err == error.OutOfMemory) return err;
        return takeValidationErrorBody(alloc, table_name);
    };
    defer parsed.deinit(alloc);
    return null;
}

test "hierarchy validation body survives rejection before canonical dispatch" {
    const alloc = std.testing.allocator;
    const body = (try validationErrorBodyForRequest(alloc, "docs",
        \\{"fields":[],"hierarchy":{"group_by":{"level":"source","matches":{}}}}
    )).?;
    defer alloc.free(body);
    var parsed = try std.json.parseFromSlice(std.json.Value, alloc, body, .{});
    defer parsed.deinit();
    try std.testing.expectEqualStrings("/hierarchy/group_by/matches/fields", parsed.value.object.get("pointer").?.string);
    try std.testing.expect((try validationErrorBodyForRequest(alloc, "docs", "{\"bad\":true}")) == null);

    // A rejected global envelope owns its diagnostic even with another query bound.
    var outer: Context = .{};
    const scope = Scope.init(&outer);
    defer scope.deinit();
    outer.validation.diagnostic = .{ .pointer = "/order_by", .message = "outer query" };
    var global = try invalidGlobalQueryResponse(alloc,
        \\{"table":"docs","hierarchy":{"group_by":{"level":"source","matches":{"fields":[]}}}}
    );
    defer global.deinit(alloc);
    try std.testing.expectEqual(@as(u16, 400), global.status);
    try std.testing.expectEqualStrings("application/json", global.content_type);
    var detail = try std.json.parseFromSlice(std.json.Value, alloc, global.body, .{});
    defer detail.deinit();
    try std.testing.expectEqualStrings("/fields", detail.value.object.get("pointer").?.string);
    try std.testing.expectEqualStrings("/order_by", query_contract.takeValidationDiagnostic().?.pointer);
}

test "nested query scopes restore their caller reranker diagnostic" {
    var outer: Context = .{};
    const outer_scope = Scope.init(&outer);
    defer outer_scope.deinit();
    outer.reranker_candidate_limit.diagnostic = .{ .provider = .cohere, .maximum = 1000 };

    var inner: Context = .{};
    const inner_scope = Scope.init(&inner);
    inner.reranker_candidate_limit.diagnostic = .{ .provider = .vertex, .maximum = 200 };
    try std.testing.expectEqual(reranking.Provider.vertex, reranking.takeCandidateLimitDiagnostic().?.provider);
    inner_scope.deinit();

    try std.testing.expectEqual(reranking.Provider.cohere, reranking.takeCandidateLimitDiagnostic().?.provider);
}
