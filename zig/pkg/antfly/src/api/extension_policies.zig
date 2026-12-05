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

//! Installs the policies extensions ship (`policy` members of the
//! replicated extension catalog) into this process's registry with
//! extension origin, and removes them when the extension is dropped or
//! updated. Every node derives them from its own catalog view, so nothing is
//! written here: the catalog is the replicated state.
//!
//! A sync whose inputs (the policy members and every hook's project rules)
//! did not change since the last one does nothing, so a policy the checker
//! refuses is not retried every tick; it is retried when the rules or the
//! extension change.
const std = @import("std");
const extension_domain = @import("../extensions/mod.zig");
const policy_member = extension_domain.policy_member;
const agent_policy = @import("agent_policy.zig");
const policy = @import("antfly_local_sources").policy;
const hooks = policy.hooks;
const Registry = agent_policy.Registry;
const Scope = policy.registry.Scope;

const log = std.log.scoped(.extension_policies);

pub const Syncer = struct {
    lock: std.atomic.Mutex = .unlocked,
    last: ?[32]u8 = null,
    /// Refusals in the last sync that changed anything.
    refused: usize = 0,

    /// Makes the registry's extension policies match `members`.
    pub fn sync(self: *Syncer, reg: *Registry, members: []const extension_domain.ExtensionMember) void {
        if (!self.lock.tryLock()) return;
        defer self.lock.unlock();
        var arena_impl = std.heap.ArenaAllocator.init(std.heap.page_allocator);
        defer arena_impl.deinit();
        const arena = arena_impl.allocator();
        const digest = inputsDigest(arena, reg, members) catch return;
        if (self.last) |d| if (std.mem.eql(u8, &d, &digest)) return;
        self.refused = apply(arena, reg, members) catch return;
        self.last = digest;
    }
};

pub var shared: Syncer = .{};

const sync_interval_ns: u64 = 5 * std.time.ns_per_s;
var last_sync_ns: std.atomic.Value(u64) = .init(0);

/// Rate limit for callers on a maintenance tick.
pub fn due(now_ns: u64) bool {
    const previous = last_sync_ns.load(.acquire);
    if (previous != 0 and now_ns -| previous < sync_interval_ns) return false;
    return last_sync_ns.cmpxchgStrong(previous, now_ns, .acq_rel, .acquire) == null;
}

fn installScope(scope: extension_domain.ExtensionScope) policy_member.InstallScope {
    return switch (scope.kind) {
        .cluster => .cluster,
        .table => .table,
        .embedded_db => .embedded_db,
    };
}

fn memberTable(member: extension_domain.ExtensionMember) []const u8 {
    return if (member.scope.kind == .table) member.scope.table_name else "";
}

fn inputsDigest(arena: std.mem.Allocator, reg: *Registry, members: []const extension_domain.ExtensionMember) ![32]u8 {
    var h = std.crypto.hash.sha2.Sha256.init(.{});
    for (members) |m| {
        if (m.object_kind != .policy) continue;
        for ([_][]const u8{ m.extension_name, @tagName(m.scope.kind), memberTable(m), m.object_name, m.owner_metadata_json }) |part| {
            h.update(part);
            h.update(&.{0});
        }
    }
    h.update(&.{1});
    for (std.enums.values(hooks.Id)) |id| {
        const info = try reg.info(arena, id);
        for (info.rule_names, info.rule_sources) |n, s| {
            h.update(n);
            h.update(&.{0});
            h.update(s);
            h.update(&.{0});
        }
        h.update(&.{1});
        // A replicated rules change uninstalls extension policies; their
        // absence must trigger a reinstall even with the same rules.
        for (try reg.scopedInfo(arena, id)) |entry| if (entry.scope.origin == .extension) {
            for ([_]?policy.registry.PolicyInfo{ entry.active, entry.shadow }) |p| {
                h.update(if (p) |x| x.source else "-");
                h.update(&.{0});
            }
        };
    }
    var out: [32]u8 = undefined;
    h.final(&out);
    return out;
}

const Wanted = struct {
    id: hooks.Id,
    mode: policy.registry.Mode,
    scope: Scope,
    name: []const u8,
    object: []const u8 = "",
    source: []const u8,
};

fn sameScope(a: Scope, b: Scope) bool {
    return a.kind == b.kind and a.origin == b.origin and std.mem.eql(u8, a.name, b.name) and std.mem.eql(u8, a.extension, b.extension);
}

/// Returns how many policies were refused, and publishes why for the hook
/// listing.
fn apply(arena: std.mem.Allocator, reg: *Registry, members: []const extension_domain.ExtensionMember) !usize {
    var wanted: std.ArrayList(Wanted) = .empty;
    var refusals: std.ArrayList(agent_policy.Refusals.Refusal) = .empty;
    defer agent_policy.extension_refusals.set(refusals.items);
    for (members) |m| {
        if (m.object_kind != .policy) continue;
        const r = policy_member.resolve(arena, m.extension_name, installScope(m.scope), memberTable(m), m.owner_metadata_json) catch |err| switch (err) {
            error.OutOfMemory => return err,
            error.InvalidExtensionPolicy => {
                log.warn("extension {s} policy {s} does not resolve", .{ m.extension_name, m.object_name });
                try refusals.append(arena, .{
                    .hook = policy_member.hookName(arena, m.owner_metadata_json),
                    .extension = m.extension_name,
                    .policy = m.object_name,
                    .message = "the policy object does not resolve: check its hook, mode, agent and the extension's scope",
                });
                continue;
            },
        };
        try wanted.append(arena, .{ .id = r.id, .mode = r.mode, .scope = r.scope, .name = try std.fmt.allocPrint(arena, "{s}/{s}", .{ m.extension_name, m.object_name }), .object = m.object_name, .source = r.source });
    }
    for (std.enums.values(hooks.Id)) |id| {
        // Remove what is no longer wanted or changed.
        for (try reg.scopedInfo(arena, id)) |entry| {
            if (entry.scope.origin != .extension) continue;
            inline for (.{ .active, .shadow }) |mode| if (@field(entry, @tagName(mode))) |have| {
                var keep = false;
                for (wanted.items) |w| if (w.id == id and w.mode == mode and sameScope(w.scope, entry.scope) and
                    std.mem.eql(u8, w.name, have.name) and std.mem.eql(u8, w.source, have.source))
                {
                    keep = true;
                };
                if (!keep) _ = reg.uninstallIn(entry.scope, id, mode);
            };
        }
    }
    for (wanted.items) |w| {
        var present = false;
        for (try reg.scopedInfo(arena, w.id)) |entry| if (sameScope(entry.scope, w.scope)) {
            const have = if (w.mode == .active) entry.active else entry.shadow;
            if (have) |p| present = std.mem.eql(u8, p.name, w.name) and std.mem.eql(u8, p.source, w.source);
        };
        if (present) continue;
        const report = try reg.installIn(w.scope, w.id, w.mode, w.name, w.source);
        if (!report.ok()) {
            log.warn("extension policy {s} for {s} was refused: {s}", .{ w.name, hooks.definition(w.id).name, report.message() });
            try refusals.append(arena, .{
                .hook = hooks.definition(w.id).name,
                .extension = w.scope.extension,
                .policy = w.object,
                .message = try arena.dupe(u8, report.message()),
            });
        }
    }
    return refusals.items.len;
}

test "extension policies install with extension origin and leave with their extension" {
    var reg = try Registry.init(std.testing.allocator);
    defer reg.deinit();
    var syncer: Syncer = .{};
    const research = "{\"hook\":\"agent.stop_check\",\"mode\":\"active\",\"agent\":\"research\",\"source\":\"if s.searches > 0 and s.round >= 3 and s.new_hits == 0 then stop else proceed\"}";
    const split = "{\"hook\":\"storage.split_shard\",\"source\":\"if s.size_pct > 90 and s.shards_left > 0 then split else keep\"}";
    const members = [_]extension_domain.ExtensionMember{
        .{ .extension_name = "tuning", .scope = .{ .kind = .cluster }, .object_kind = .policy, .object_name = "stall", .owner_metadata_json = research },
        .{ .extension_name = "sharding", .scope = .{ .kind = .table, .table_name = "docs" }, .object_kind = .policy, .object_name = "split", .table_name = "docs", .owner_metadata_json = split },
        .{ .extension_name = "tuning", .scope = .{ .kind = .cluster }, .object_kind = .skill, .object_name = "ignored" },
    };
    syncer.sync(&reg, &members);
    try std.testing.expectEqual(@as(usize, 0), syncer.refused);

    var arena_impl = std.heap.ArenaAllocator.init(std.testing.allocator);
    defer arena_impl.deinit();
    const arena = arena_impl.allocator();
    const stop = try reg.scopedInfo(arena, .agent_stop_check);
    try std.testing.expectEqual(@as(usize, 1), stop.len);
    try std.testing.expectEqual(policy.registry.Origin.extension, stop[0].scope.origin);
    try std.testing.expectEqualStrings("tuning", stop[0].scope.extension);
    try std.testing.expectEqualStrings("research", stop[0].scope.name);
    try std.testing.expectEqualStrings("tuning/stall", stop[0].active.?.name);
    try std.testing.expectEqualStrings("docs", (try reg.scopedInfo(arena, .storage_split_shard))[0].scope.name);

    // The extension policy decides for research runs; an operator policy
    // for the same agent takes precedence.
    const T = hooks.StopCheck.T;
    const in = T.encode(.{ .round = 3, .rounds_left = 2, .searches = 2, .hits = 5, .new_hits = 0, .spend_room_pct = 100 });
    const ctx: policy.registry.Context = .{ .agents = &.{"research"} };
    try std.testing.expectEqual(hooks.StopAction.stop, T.decode(reg.decideIn(.agent_stop_check, &in, null, ctx).value));
    try std.testing.expect((try reg.installIn(.{ .kind = .agent, .name = "research" }, .agent_stop_check, .active, "patient", "if s.searches > 0 and s.round >= 9 and s.new_hits == 0 then stop else proceed")).ok());
    try std.testing.expectEqual(hooks.StopAction.proceed, T.decode(reg.decideIn(.agent_stop_check, &in, null, ctx).value));

    // Unchanged inputs: nothing to do. Dropping the extension removes its
    // policies and leaves the operator's.
    syncer.sync(&reg, &members);
    syncer.sync(&reg, members[1..]);
    const after = try reg.scopedInfo(arena, .agent_stop_check);
    try std.testing.expectEqual(@as(usize, 1), after.len);
    try std.testing.expectEqual(policy.registry.Origin.operator, after[0].scope.origin);

    // A project rule the extension policy breaks refuses it, without
    // retrying until something changes.
    try std.testing.expect((try reg.setRules(.storage_split_shard, &.{.{ .name = "late", .source = "s.size_pct < 95 => out == keep" }})).status == .rule_conflict);
    _ = reg.uninstallIn(.{ .kind = .table, .name = "docs", .origin = .extension, .extension = "sharding" }, .storage_split_shard, .shadow);
    try std.testing.expect((try reg.setRules(.storage_split_shard, &.{.{ .name = "late", .source = "s.size_pct < 95 => out == keep" }})).ok());
    syncer.sync(&reg, members[1..]);
    try std.testing.expectEqual(@as(usize, 1), syncer.refused);
    try std.testing.expectEqual(@as(usize, 0), (try reg.scopedInfo(arena, .storage_split_shard)).len);
    // The listing says which extension policy was refused and why.
    const refused = try agent_policy.extension_refusals.forHook(arena, "storage.split_shard");
    try std.testing.expectEqual(@as(usize, 1), refused.len);
    try std.testing.expectEqualStrings("sharding", refused[0].extension);
    try std.testing.expectEqualStrings("split", refused[0].policy);
    try std.testing.expect(std.mem.indexOf(u8, refused[0].message, "late") != null);

    // An unknown agent never resolves.
    const stranger = [_]extension_domain.ExtensionMember{.{ .extension_name = "tuning", .scope = .{ .kind = .cluster }, .object_kind = .policy, .object_name = "who", .owner_metadata_json = "{\"hook\":\"agent.stop_check\",\"agent\":\"ghost\",\"source\":\"proceed\"}" }};
    syncer.sync(&reg, &stranger);
    try std.testing.expectEqual(@as(usize, 1), (try agent_policy.extension_refusals.forHook(arena, "agent.stop_check")).len);
    agent_policy.extension_refusals.set(&.{});
}
