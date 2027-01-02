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

//! Thin first-party HTTP adapter. Policy and persistent state are native and
//! shared with embedded memory; no memory extension or second policy engine.
const std = @import("std");
const local = @import("antfly_local_sources");
pub const memory = local.memory_service;
pub const engine = local.memory_engine;
pub const Route = struct { join: bool = false, delete_space: bool = false, action: memory.Action, space: []const u8, id: []const u8 = "" };

pub fn route(method: []const u8, path: []const u8) !Route {
    const prefix = "/memory/v1/spaces/";
    if (!std.mem.startsWith(u8, path, prefix)) return error.MemoryRouteNotFound;
    const tail = path[prefix.len..];
    var parts = std.mem.splitScalar(u8, tail, '/');
    const space = parts.next() orelse return error.MemoryRouteNotFound;
    if (space.len == 0) return error.MemoryRouteNotFound;
    if (std.mem.eql(u8, method, "DELETE")) {
        if (parts.next() != null) return error.MethodNotAllowed;
        return .{ .space = space, .action = .configure, .delete_space = true };
    }
    const resource = parts.next() orelse return .{ .space = space, .action = if (std.mem.eql(u8, method, "GET")) .inspect else if (std.mem.eql(u8, method, "PATCH")) .configure else if (std.mem.eql(u8, method, "PUT")) .create else return error.MethodNotAllowed };
    const id = parts.next();
    if (std.mem.eql(u8, resource, "join") and id == null and std.mem.eql(u8, method, "POST")) return .{ .space = space, .action = .list, .join = true };
    if (std.mem.eql(u8, resource, "memories")) {
        if (id == null and !std.mem.eql(u8, method, "GET")) return error.MethodNotAllowed;
        if (id == null) return .{ .space = space, .action = .list };
        if (parts.next()) |suffix| {
            if (parts.next() != null) return error.MemoryRouteNotFound;
            if (std.mem.eql(u8, suffix, "usage") and std.mem.eql(u8, method, "GET")) return .{ .space = space, .id = id.?, .action = .usage };
            if (std.mem.eql(u8, suffix, "explain") and std.mem.eql(u8, method, "POST")) return .{ .space = space, .id = id.?, .action = .explain };
            if (std.mem.eql(u8, suffix, "supersession-candidates") and std.mem.eql(u8, method, "POST")) return .{ .space = space, .id = id.?, .action = .supersession_candidates };
            if (!std.mem.eql(u8, suffix, "history") or !std.mem.eql(u8, method, "GET")) return error.MemoryRouteNotFound;
            return .{ .space = space, .id = id.?, .action = .history };
        }
        if (!std.mem.eql(u8, method, "GET")) return error.MethodNotAllowed;
        return .{ .space = space, .id = id.?, .action = .get };
    }
    if (std.mem.eql(u8, resource, "episodes")) {
        if (parts.next() != null or !std.mem.eql(u8, method, "GET")) return error.MemoryRouteNotFound;
        return .{ .space = space, .id = id orelse "", .action = if (id == null) .episodes else .episode };
    }
    if (std.mem.eql(u8, resource, "evaluation-datasets")) {
        if (id) |dataset_id| {
            if (parts.next()) |suffix| {
                if (parts.next() != null or !std.mem.eql(u8, suffix, "cases") or !std.mem.eql(u8, method, "GET")) return error.MemoryRouteNotFound;
                return .{ .space = space, .id = dataset_id, .action = .evaluation_cases };
            }
            if (!std.mem.eql(u8, method, "GET")) return error.MethodNotAllowed;
            return .{ .space = space, .id = dataset_id, .action = .evaluation_dataset };
        }
        if (!std.mem.eql(u8, method, "POST")) return error.MethodNotAllowed;
        return .{ .space = space, .action = .put_evaluation_dataset };
    }
    if (std.mem.eql(u8, resource, "evaluations")) {
        if (id) |run_id| {
            if (parts.next()) |suffix| {
                if (parts.next() != null) return error.MemoryRouteNotFound;
                if (std.mem.eql(u8, suffix, "results") and std.mem.eql(u8, method, "GET")) return .{ .space = space, .id = run_id, .action = .evaluation_results };
                if (std.mem.eql(u8, suffix, "tasks") and (std.mem.eql(u8, method, "GET") or std.mem.eql(u8, method, "POST"))) return .{ .space = space, .id = run_id, .action = .evaluation_tasks };
                if (std.mem.eql(u8, suffix, "verdicts") and std.mem.eql(u8, method, "POST")) return .{ .space = space, .id = run_id, .action = .evaluation_verdict };
                return error.MemoryRouteNotFound;
            }
            if (!std.mem.eql(u8, method, "GET")) return error.MethodNotAllowed;
            return .{ .space = space, .id = run_id, .action = .evaluation_run };
        }
        if (!std.mem.eql(u8, method, "POST")) return error.MethodNotAllowed;
        return .{ .space = space, .action = .start_evaluation };
    }
    if (std.mem.eql(u8, resource, "supersession-proposals")) {
        if (id) |proposal_id| {
            if (parts.next()) |suffix| {
                if (parts.next() != null or !std.mem.eql(u8, suffix, "verdict") or !std.mem.eql(u8, method, "POST")) return error.MemoryRouteNotFound;
                return .{ .space = space, .id = proposal_id, .action = .review_supersession };
            }
            if (!std.mem.eql(u8, method, "GET")) return error.MethodNotAllowed;
            return .{ .space = space, .id = proposal_id, .action = .supersession_proposal };
        }
        return .{ .space = space, .action = if (std.mem.eql(u8, method, "GET")) .supersession_proposals else if (std.mem.eql(u8, method, "POST")) .propose_supersession else return error.MethodNotAllowed };
    }
    if (std.mem.eql(u8, resource, "relationship-proposals")) {
        if (id) |proposal_id| {
            if (parts.next()) |suffix| {
                if (parts.next() != null or !std.mem.eql(u8, suffix, "verdict") or !std.mem.eql(u8, method, "POST")) return error.MemoryRouteNotFound;
                return .{ .space = space, .id = proposal_id, .action = .review_relationship };
            }
            if (!std.mem.eql(u8, method, "GET")) return error.MethodNotAllowed;
            return .{ .space = space, .id = proposal_id, .action = .relationship_proposal };
        }
        if (!std.mem.eql(u8, method, "POST")) return error.MethodNotAllowed;
        return .{ .space = space, .action = .propose_relationship };
    }
    if (std.mem.eql(u8, resource, "entity-proposals")) {
        if (id) |proposal_id| {
            if (parts.next()) |suffix| {
                if (parts.next() != null or !std.mem.eql(u8, suffix, "verdict") or !std.mem.eql(u8, method, "POST")) return error.MemoryRouteNotFound;
                return .{ .space = space, .id = proposal_id, .action = .review_entity };
            }
            if (!std.mem.eql(u8, method, "GET")) return error.MethodNotAllowed;
            return .{ .space = space, .id = proposal_id, .action = .entity_proposal };
        }
        return .{ .space = space, .action = if (std.mem.eql(u8, method, "GET")) .entity_proposals else if (std.mem.eql(u8, method, "POST")) .propose_entity else return error.MethodNotAllowed };
    }
    if (std.mem.eql(u8, resource, "entities") and id != null) {
        if (parts.next()) |suffix| {
            if (parts.next() != null) return error.MemoryRouteNotFound;
            if (std.mem.eql(u8, suffix, "view") and std.mem.eql(u8, method, "POST")) return .{ .space = space, .id = id.?, .action = .entity_view };
            if (std.mem.eql(u8, suffix, "candidates") and std.mem.eql(u8, method, "POST")) return .{ .space = space, .id = id.?, .action = .entity_candidates };
            return error.MemoryRouteNotFound;
        }
        if (!std.mem.eql(u8, method, "GET")) return error.MethodNotAllowed;
        return .{ .space = space, .id = id.?, .action = .resolve_entity };
    }
    if (std.mem.eql(u8, resource, "operations")) {
        if (id == null or parts.next() != null) return error.MemoryRouteNotFound;
        return .{ .space = space, .id = id.?, .action = if (std.mem.eql(u8, method, "GET")) .operation else if (std.mem.eql(u8, method, "POST")) .advance else return error.MethodNotAllowed };
    }
    if (std.mem.eql(u8, resource, "configurations") and id != null and parts.next() == null and std.mem.eql(u8, method, "GET")) return .{ .space = space, .action = .configuration, .id = id.? };
    if (std.mem.eql(u8, resource, "evidence") and id != null and parts.next() == null and std.mem.eql(u8, method, "GET")) return .{ .space = space, .action = .evidence, .id = id.? };
    if (std.mem.eql(u8, resource, "lineage") and id == null) return .{ .space = space, .action = if (std.mem.eql(u8, method, "GET")) .lineage else return error.MethodNotAllowed };
    if (id == null and std.mem.eql(u8, method, "POST")) {
        inline for (.{ .{ "forks", memory.Action.fork_lineage }, .{ "checkpoints", memory.Action.checkpoint_lineage }, .{ "reverts", memory.Action.revert_lineage } }) |entry| if (std.mem.eql(u8, resource, entry[0])) return .{ .space = space, .action = entry[1] };
    }
    if (std.mem.eql(u8, resource, "changes") and id == null and (std.mem.eql(u8, method, "GET") or std.mem.eql(u8, method, "POST"))) return .{ .space = space, .action = .changes };
    if (id != null) return error.MemoryRouteNotFound;
    if (std.mem.eql(u8, resource, "entity-corrections") and std.mem.eql(u8, method, "POST")) return .{ .space = space, .action = .curate_entity };
    if (std.mem.eql(u8, resource, "entities") and std.mem.eql(u8, method, "GET")) return .{ .space = space, .action = .entities };
    if (std.mem.eql(u8, resource, "brief")) return .{ .space = space, .action = if (std.mem.eql(u8, method, "GET") or std.mem.eql(u8, method, "POST")) .brief else return error.MethodNotAllowed };
    if (!std.mem.eql(u8, method, "POST")) return error.MethodNotAllowed;
    inline for (.{ .{ "explain", memory.Action.explain }, .{ "embeddings", memory.Action.stage_embeddings }, .{ "observations", memory.Action.observe }, .{ "assertions", memory.Action.assertions }, .{ "recall", memory.Action.recall }, .{ "corrections", memory.Action.correct }, .{ "forget", memory.Action.forget }, .{ "outcomes", memory.Action.outcome }, .{ "maintenance", memory.Action.advance }, .{ "consolidation", memory.Action.consolidate }, .{ "pins", memory.Action.pin }, .{ "accesses", memory.Action.access }, .{ "consolidation-proposals", memory.Action.prepare_consolidation }, .{ "derivations", memory.Action.derive } }) |entry| {
        if (std.mem.eql(u8, resource, entry[0])) return .{ .space = space, .action = entry[1] };
    }
    return error.MemoryRouteNotFound;
}

/// Describes a request-body JSON error without echoing request content.
/// Returns null for errors that are not JSON shape or syntax failures.
pub fn jsonErrorDescription(err: anyerror) ?[]const u8 {
    return switch (err) {
        error.SyntaxError => "syntax error",
        error.UnexpectedEndOfInput => "request body ended unexpectedly",
        error.UnexpectedToken => "a field has the wrong type",
        error.MissingField => "a required field is missing",
        error.UnknownField => "unknown field",
        error.DuplicateField => "a field appears more than once",
        error.InvalidEnumTag => "a field has an unsupported value",
        error.InvalidNumber, error.Overflow, error.InvalidCharacter => "invalid number",
        error.LengthMismatch => "an array has the wrong length",
        else => null,
    };
}

/// Human-readable `error` text for a MemoryError response; `code` keeps the
/// stable error name.
pub fn errorMessage(err: anyerror) []const u8 {
    return switch (err) {
        // Number errors can come from non-JSON code paths; only name them
        // when they are unambiguous JSON shape failures.
        error.Overflow, error.InvalidCharacter, error.InvalidNumber => @errorName(err),
        else => if (jsonErrorDescription(err)) |description| description else @errorName(err),
    };
}

pub fn status(err: anyerror) u16 {
    return switch (err) {
        error.MemoryNotFound, error.MemoryEntitySuppressed, error.MemorySpaceNotFound, error.MemoryRouteNotFound, error.TableNotFound => 404,
        error.Unauthorized => 401,
        error.MemorySourceAccessDenied, error.Forbidden, error.MemoryVisibilityConflict, error.MemoryRowPolicyUnsupported => 403,
        error.MethodNotAllowed => 405,
        error.MetadataMutationOutcomeUnknown, error.MemoryRevisionConflict, error.MemorySpaceBindingChanged, error.MemoryCursorStale, error.MemorySpaceExists, error.MemoryIdempotencyConflict, error.MemoryEvidenceConflict, error.MemoryAssertionConflict, error.MemoryOutcomeConflict, error.MemoryProducerConflict, error.MemoryEntityConflict, error.MemoryConfigurationTransition, error.MemoryForgotten, error.MemoryConfigurationChanged, error.MemoryResourceChanged, error.ResolverCurationConflict => 409,
        error.MemoryInputTooLarge, error.MemoryWorkLimit, error.ResolverCurationLimitExceeded => 413,
        error.MemoryModelRequired, error.MemoryCapabilityUnavailable, error.MemoryExecutionIdentityRequired, error.MemoryModelRevisionUnavailable, error.MemoryModelRevisionMismatch, error.MemoryEmbeddingDimensionsRequired, error.MemoryEmbeddingDimensionsUnsupported => 422,
        error.MemoryRetryNotReady, error.MemoryRetryExhausted, error.MemoryOverloaded => 429,
        error.MemoryCommitPending, error.CatalogOccupancyNotReady, error.MetadataMutationNotApplied, error.NotLeader, error.Unavailable, error.StorageUnavailable, error.GroupLeaderUnavailable, error.StorageBusy, error.StorageReadTemporarilyUnavailable, error.ReadUnavailable, error.ConcurrencyUnavailable => 503,
        error.Canceled => 408,
        error.Timeout, error.DeadlineExceeded => 504,
        error.OutOfMemory, error.MemoryCorruptState => 500,
        else => 400,
    };
}

test "memory route exposes brief, consolidation and pins" {
    try std.testing.expectEqual(memory.Action.brief, (try route("GET", "/memory/v1/spaces/team/brief")).action);
    try std.testing.expectEqual(memory.Action.brief, (try route("POST", "/memory/v1/spaces/team/brief")).action);
    try std.testing.expectError(error.MethodNotAllowed, route("DELETE", "/memory/v1/spaces/team/brief"));
    try std.testing.expectEqual(memory.Action.consolidate, (try route("POST", "/memory/v1/spaces/team/consolidation")).action);
    try std.testing.expectEqual(memory.Action.pin, (try route("POST", "/memory/v1/spaces/team/pins")).action);
    try std.testing.expectError(error.MethodNotAllowed, route("GET", "/memory/v1/spaces/team/pins"));
    try std.testing.expectEqual(memory.Action.create, (try route("PUT", "/memory/v1/spaces/team")).action);
}

test "memory route separates native operations and rejects unknown paths" {
    try std.testing.expectEqual(memory.Action.observe, (try route("POST", "/memory/v1/spaces/team/observations")).action);
    try std.testing.expectEqual(memory.Action.history, (try route("GET", "/memory/v1/spaces/team/memories/a/history")).action);
    try std.testing.expectError(error.MemoryRouteNotFound, route("POST", "/memory/v1/spaces/team/recall/extra"));
}

pub const Request = struct {
    delete_space: bool = false,
    branch: []const u8 = "",
    database: []const u8 = "default",
    namespace: []const u8 = "public",
    action: memory.Action,
    id: []const u8 = "",
    body: std.json.Value = .{ .object = .empty },
    idempotency_key: []const u8 = "",
};

test "native memory routes expose access usage and reviewed consolidation" {
    try std.testing.expectEqual(memory.Action.access, (try route("POST", "/memory/v1/spaces/team/accesses")).action);
    const usage = try route("GET", "/memory/v1/spaces/team/memories/a/usage");
    try std.testing.expectEqual(memory.Action.usage, usage.action);
    try std.testing.expectEqualStrings("a", usage.id);
    try std.testing.expectEqual(memory.Action.prepare_consolidation, (try route("POST", "/memory/v1/spaces/team/consolidation-proposals")).action);
    try std.testing.expectEqual(memory.Action.derive, (try route("POST", "/memory/v1/spaces/team/derivations")).action);
    try std.testing.expectError(error.MethodNotAllowed, route("GET", "/memory/v1/spaces/team/accesses"));
}

pub const Join = struct {
    table: []const u8,
    query: std.json.Value,
    graph: ?[]const u8 = null,
    claims: memory.types.Recall = .{},
};

fn member(value: std.json.Value, name: []const u8) !std.json.Value {
    if (value != .object) return error.InvalidMemoryRequest;
    return value.object.get(name) orelse error.InvalidMemoryRequest;
}

/// Inner join two already authorized pages. Keep each input once, even when
/// several documents or paths refer to the same claim.
pub fn joinPages(a: std.mem.Allocator, claims: []const u8, result: []const u8, graph: ?[]const u8) ![]u8 {
    const page = try std.json.parseFromSliceLeaky(std.json.Value, a, claims, .{ .parse_numbers = false });
    const envelope = try std.json.parseFromSliceLeaky(std.json.Value, a, result, .{ .parse_numbers = false });
    if (envelope != .object) return error.InvalidMemoryRequest;
    const query = if (envelope.object.get("responses")) |responses| blk: {
        if (responses != .array or responses.array.items.len != 1) return error.InvalidMemoryRequest;
        break :blk responses.array.items[0];
    } else envelope;
    const rows = if (graph) |op| try member(try member(try member(query, "graph_results"), op), "nodes") else try member(try member(query, "hits"), "hits");
    const items = try member(page, "items");
    if (rows != .array or items != .array) return error.InvalidMemoryRequest;
    var subjects: std.StringHashMapUnmanaged(std.ArrayList(usize)) = .empty;
    for (items.array.items, 0..) |item, i| {
        const subject = try member(try member(item, "assertion"), "subject");
        if (subject != .string) return error.InvalidMemoryRequest;
        const entry = try subjects.getOrPut(a, subject.string);
        if (!entry.found_existing) entry.value_ptr.* = .empty;
        try entry.value_ptr.append(a, i);
    }
    const Match = struct { row: usize, claim: usize };
    var matches: std.ArrayList(Match) = .empty;
    var matched_table: ?[]const u8 = null;
    for (rows.array.items, 0..) |row, index| {
        const id = try member(row, if (graph == null) "_id" else "key");
        if (id != .string) return error.InvalidMemoryRequest;
        const indices = subjects.get(id.string) orelse continue;
        if (graph != null) {
            const table = switch (row.object.get("table") orelse .null) {
                .null => "",
                .string => |value| value,
                else => return error.InvalidMemoryRequest,
            };
            if (matched_table) |prior| {
                if (!std.mem.eql(u8, prior, table)) return error.InvalidMemoryRequest;
            } else matched_table = table;
        }
        if (indices.items.len > 4096 - matches.items.len) return error.MemoryWorkLimit;
        for (indices.items) |i| try matches.append(a, .{ .row = index, .claim = i });
    }
    return std.json.Stringify.valueAlloc(a, .{ .claims = page, .result = query, .matches = matches.items }, .{});
}

test "native memory joins keep parallel graph paths and multiple visible claims" {
    var arena = std.heap.ArenaAllocator.init(std.testing.allocator);
    defer arena.deinit();
    const result = try joinPages(arena.allocator(),
        \\{"items":[{"assertion":{"subject":"a"}},{"assertion":{"subject":"a"}}]}
    ,
        \\{"responses":[{"graph_results":{"links":{"nodes":[{"key":"a","revision":900719925474099312345},{"key":"b"},{"key":"a"}]}}}]}
    , "links");
    const parsed = try std.json.parseFromSliceLeaky(std.json.Value, arena.allocator(), result, .{});
    try std.testing.expectEqual(4, parsed.object.get("matches").?.array.items.len);
    try std.testing.expect(std.mem.indexOf(u8, result, "900719925474099312345") != null);
}

test "native memory graph join rejects ambiguous table namespaces" {
    var arena = std.heap.ArenaAllocator.init(std.testing.allocator);
    defer arena.deinit();
    try std.testing.expectError(error.InvalidMemoryRequest, joinPages(arena.allocator(),
        \\{"items":[{"assertion":{"subject":"a"}}]}
    ,
        \\{"graph_results":{"links":{"nodes":[{"key":"a","table":"entities"},{"key":"a","table":"documents"}]}}}
    , "links"));
}

const AssertionFailure = struct {
    code: []const u8,
    @"error": []const u8,
    retryable: bool = false,
    assertion_index: usize,
    path: []const u8,
    conflicting_id: ?[]const u8 = null,
    allowed_values: ?[]const []const u8 = null,
};

// Only expose the submitted ID on an authorized conflict. Never serialize claim values.
pub fn assertionFailure(a: std.mem.Allocator, body: std.json.Value, err: anyerror, index: ?usize) !?AssertionFailure {
    if (body != .object) return null;
    const items = body.object.get("assertions") orelse return null;
    if (items != .array) return null;
    for (items.array.items, 0..) |item, n| {
        if (item != .object) continue;
        if (err == error.MemoryAssertionConflict and index == n) {
            const id = item.object.get("id") orelse return null;
            if (id != .string) return null;
            return .{ .code = @errorName(err), .@"error" = "assertion ID already has different content", .assertion_index = n, .path = try std.fmt.allocPrint(a, "/assertions/{d}/id", .{n}), .conflicting_id = id.string };
        }
        for (item.object.keys(), item.object.values()) |key, value| {
            if (err == error.UnknownField and std.meta.stringToEnum(std.meta.FieldEnum(memory.types.Assertion), key) == null) {
                const escaped = try std.mem.replaceOwned(u8, a, try std.mem.replaceOwned(u8, a, key, "~", "~0"), "/", "~1");
                return .{ .code = @errorName(err), .@"error" = "unknown assertion field", .assertion_index = n, .path = try std.fmt.allocPrint(a, "/assertions/{d}/{s}", .{ n, escaped }) };
            }
            if (err == error.InvalidEnumTag and std.mem.eql(u8, key, "kind") and value == .string and std.meta.stringToEnum(memory.types.Kind, value.string) == null)
                return .{ .code = @errorName(err), .@"error" = "unsupported assertion kind", .assertion_index = n, .path = try std.fmt.allocPrint(a, "/assertions/{d}/kind", .{n}), .allowed_values = std.meta.fieldNames(memory.types.Kind) };
        }
    }
    return null;
}
