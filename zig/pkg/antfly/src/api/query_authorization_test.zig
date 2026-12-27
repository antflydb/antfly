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
const types = @import("antfly_local_sources").storage_db_types;

fn authorize(_: ?*const anyopaque, _: std.mem.Allocator, _: []const u8) !types.GraphTableReadAuthorization {
    return .{ .allowed = true };
}

fn projection(ctx: ?*const anyopaque, _: []const u8, fields: []const []const u8) !types.RecordedContextAudience {
    const revoked: *const bool = @ptrCast(ctx.?);
    if (revoked.* or fields.len != 1 or !std.mem.eql(u8, fields[0], "body")) return error.Forbidden;
    return audience;
}

const audience = types.RecordedContextAudience{ .artifacts = &.{"brief"}, .allowed_source_ids = &.{"t:9"} };

pub fn request(revoked: *const bool) types.SearchRequest {
    return .{
        .graph_table_read_authorizer = .{ .ctx = revoked, .authorize_table = authorize, .authorize_projection = projection },
        .recorded_context_audience = audience,
        .index_alias_fences = &.{.{ .name = "edges", .incarnation = 8 }},
        .prepared_read_table_id = 13,
        .privacy_policy_version = @splat(5),
        .identity_read_generation = 42,
        .graph_owning_table = "table:13",
        .graph_ttl_now_ns = 11,
        .execution_deadline_ns = 123,
        .remote_snapshot = "snapshot",
        .authorization_filter_query_json =
        \\{"doc_id":["visible","other"]}
        ,
        .filter_query_json =
        \\{"doc_id":["visible"]}
        ,
        .fields = &.{"body"},
        .full_text = .match_all,
        .graph_metric_rerank = .{ .index_name = "edges", .metric_name = "pagerank" },
    };
}

/// Independent expectations so omitting a control from the shared constructor
/// fails each consumer's test, even when the query result would be empty.
pub fn expectInherited(parent: types.SearchRequest, child: types.SearchRequest, revoked: *bool, predicate: []const u8) !void {
    inline for (.{
        "index_alias_fences",              "identity_read_generation", "prepared_read_table_id",
        "graph_owning_table",              "graph_ttl_now_ns",         "recorded_context_audience",
        "privacy_policy_version",          "remote_snapshot",          "execution_deadline_ns",
        "authorization_filter_query_json",
    }) |name| try std.testing.expectEqualDeep(@field(parent, name), @field(child, name));
    try std.testing.expectEqualStrings(predicate, child.filter_query_json);
    const auth = child.graph_table_read_authorizer orelse return error.MissingAuthorizer;
    _ = try auth.authorizeProjection("target", &.{"body"});
    try std.testing.expectError(error.Forbidden, auth.authorizeProjection("target", &.{"secret"}));
    revoked.* = true;
    defer revoked.* = false;
    try std.testing.expectError(error.Forbidden, auth.authorizeProjection("target", &.{"body"}));
}
