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

//! Extension `policy` objects: a policy for one hook, shipped by an
//! extension. The object's `config_json` is
//!
//!     {"hook": "agent.stop_check", "mode": "shadow", "source": "...",
//!      "agent": "research"}
//!
//! `mode` defaults to `shadow`; `agent` is optional. An extension installed
//! at cluster scope ships a cluster policy, or an agent policy when `agent`
//! is given; one installed at table scope ships a policy for that table.
//! Install validates the hook, scope and mode and runs the checker against
//! the built-in rules; every node then installs the policy with extension
//! origin, so operator policies at the same scope take precedence.
const std = @import("std");
const policy = @import("antfly_local_sources").policy;
const hooks = policy.hooks;
const registry = policy.registry;
const agent_usage = @import("../api/agent_usage.zig");

pub const max_source_bytes = 16 * 1024;

pub const Config = struct {
    hook: []const u8,
    mode: []const u8 = "shadow",
    source: []const u8,
    agent: ?[]const u8 = null,
};

/// The extension's install scope, as `ExtensionScope` holds it.
pub const InstallScope = enum { cluster, table, embedded_db };

pub const Resolved = struct {
    id: hooks.Id,
    mode: registry.Mode,
    scope: registry.Scope,
    source: []const u8,
};

pub const Error = error{ InvalidExtensionPolicy, OutOfMemory };

/// Parses and resolves a policy object. Strings are allocated in `arena`
/// or borrowed from the arguments.
pub fn resolve(
    arena: std.mem.Allocator,
    extension_name: []const u8,
    install_scope: InstallScope,
    table_name: []const u8,
    config_json: []const u8,
) Error!Resolved {
    const config = std.json.parseFromSliceLeaky(Config, arena, config_json, .{ .ignore_unknown_fields = true, .allocate = .alloc_always }) catch |err| switch (err) {
        error.OutOfMemory => return error.OutOfMemory,
        else => return error.InvalidExtensionPolicy,
    };
    const id = hooks.byName(config.hook) orelse return error.InvalidExtensionPolicy;
    const mode = std.meta.stringToEnum(registry.Mode, config.mode) orelse return error.InvalidExtensionPolicy;
    if (config.source.len == 0 or config.source.len > max_source_bytes) return error.InvalidExtensionPolicy;
    var scope: registry.Scope = .{ .origin = .extension, .extension = extension_name };
    switch (install_scope) {
        .cluster => if (config.agent) |agent| {
            scope.kind = .agent;
            scope.name = agent;
        },
        .table => {
            if (config.agent != null) return error.InvalidExtensionPolicy;
            scope.kind = .table;
            scope.name = table_name;
        },
        .embedded_db => return error.InvalidExtensionPolicy,
    }
    if (scope.problem(id) != null) return error.InvalidExtensionPolicy;
    if (scope.kind == .agent and std.meta.stringToEnum(agent_usage.Agent, scope.name) == null) return error.InvalidExtensionPolicy;
    // Only an operator makes a storage hook decide: an extension's active
    // policies are limited to hooks the gate may promote on its own.
    const def = hooks.definition(id);
    if (mode == .active and (def.shadow_only or !def.automatic_promotion)) return error.InvalidExtensionPolicy;
    return .{ .id = id, .mode = mode, .scope = scope, .source = config.source };
}

/// The hook a policy object names, for reporting; "" when unreadable.
pub fn hookName(arena: std.mem.Allocator, config_json: []const u8) []const u8 {
    const Partial = struct { hook: []const u8 = "" };
    const parsed = std.json.parseFromSliceLeaky(Partial, arena, config_json, .{ .ignore_unknown_fields = true, .allocate = .alloc_always }) catch return "";
    return parsed.hook;
}

/// Resolves a policy object and proves it against the hook's built-in
/// rules. Project rules are checked again when each node installs it.
pub fn validate(
    gpa: std.mem.Allocator,
    extension_name: []const u8,
    install_scope: InstallScope,
    table_name: []const u8,
    config_json: []const u8,
) Error!void {
    var arena_impl = std.heap.ArenaAllocator.init(gpa);
    defer arena_impl.deinit();
    const resolved = try resolve(arena_impl.allocator(), extension_name, install_scope, table_name, config_json);
    var reg = registry.Registry.init(gpa) catch |err| switch (err) {
        error.OutOfMemory => return error.OutOfMemory,
        // A catalog default that does not compile is a build defect.
        else => return error.InvalidExtensionPolicy,
    };
    defer reg.deinit();
    var report: registry.Report = .{};
    var program = (try reg.compileChecked(gpa, resolved.id, resolved.source, &report)) orelse return error.InvalidExtensionPolicy;
    program.deinit(gpa);
}

test "extension policy objects resolve to extension-origin scopes" {
    var arena_impl = std.heap.ArenaAllocator.init(std.testing.allocator);
    defer arena_impl.deinit();
    const arena = arena_impl.allocator();
    const stop = "{\"hook\":\"agent.stop_check\",\"source\":\"if s.searches > 0 and s.round >= 3 and s.new_hits == 0 then stop else proceed\"";

    const cluster = try resolve(arena, "tuning", .cluster, "", stop ++ "}");
    try std.testing.expectEqual(hooks.Id.agent_stop_check, cluster.id);
    try std.testing.expectEqual(registry.Mode.shadow, cluster.mode);
    try std.testing.expectEqual(registry.ScopeKind.cluster, cluster.scope.kind);
    try std.testing.expectEqual(registry.Origin.extension, cluster.scope.origin);
    try std.testing.expectEqualStrings("tuning", cluster.scope.extension);

    const agent = try resolve(arena, "tuning", .cluster, "", stop ++ ",\"mode\":\"active\",\"agent\":\"research\"}");
    try std.testing.expectEqual(registry.ScopeKind.agent, agent.scope.kind);
    try std.testing.expectEqualStrings("research", agent.scope.name);
    try std.testing.expectEqual(registry.Mode.active, agent.mode);

    // agent.stop_check takes no table policies; storage.split_shard does.
    try std.testing.expectError(error.InvalidExtensionPolicy, resolve(arena, "tuning", .table, "docs", stop ++ "}"));
    const split = "{\"hook\":\"storage.split_shard\",\"source\":\"if s.size_pct > 90 and s.shards_left > 0 then split else keep\"}";
    const table = try resolve(arena, "tuning", .table, "docs", split);
    try std.testing.expectEqualStrings("docs", table.scope.name);
    // Storage hooks are shadow only.
    try std.testing.expectError(error.InvalidExtensionPolicy, resolve(arena, "tuning", .table, "docs", "{\"hook\":\"storage.split_shard\",\"mode\":\"active\",\"source\":\"keep\"}"));
    try std.testing.expectError(error.InvalidExtensionPolicy, resolve(arena, "tuning", .cluster, "", "{\"hook\":\"nope\",\"source\":\"1\"}"));
    try std.testing.expectError(error.InvalidExtensionPolicy, resolve(arena, "tuning", .cluster, "", "{\"hook\":\"agent.stop_check\"}"));
    try std.testing.expectError(error.InvalidExtensionPolicy, resolve(arena, "tuning", .embedded_db, "", stop ++ "}"));
    try std.testing.expectError(error.InvalidExtensionPolicy, resolve(arena, "tuning", .cluster, "", stop ++ ",\"agent\":\"ghost\"}"));
    try std.testing.expectEqualStrings("agent.stop_check", hookName(arena, stop ++ "}"));

    try validate(std.testing.allocator, "tuning", .cluster, "", stop ++ "}");
    // Stopping on round 0 breaks the built-in search_first rule.
    try std.testing.expectError(error.InvalidExtensionPolicy, validate(std.testing.allocator, "tuning", .cluster, "", "{\"hook\":\"agent.stop_check\",\"source\":\"stop\"}"));
}
