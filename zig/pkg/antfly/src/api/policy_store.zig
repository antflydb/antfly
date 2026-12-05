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

//! Cluster-wide replication of installed policies.
//!
//! Each hook's installed policies and project rules are one row,
//! `policies/<hook id>`, in the metadata job-state keyspace, which Raft
//! replicates. Only the metadata leader writes: a mutation first brings the
//! local registry up to the committed row, applies the change through the
//! registry (so the checker runs exactly as for a local install), and then
//! compare-and-swaps the resulting row in the current leadership term. Every
//! metadata node applies committed rows to its own registry (`sync`), so
//! policies survive restarts and reach every node that serves agents.
//!
//! The row also holds the hook's operator-installed table and agent
//! policies (`scoped`), since the job-state scan only walks the schedule
//! index and cannot list per-scope rows. Extension policies are not stored
//! here: every node derives them from the replicated extension catalog.
//!
//! Applying a row re-runs the checker. A row written for an older hook
//! definition that no longer proves is not installed; the hook reports a
//! replication error until an operator replaces or removes the policy.
const std = @import("std");
const job_state = @import("../metadata/job_state.zig");
const agent_policy = @import("agent_policy.zig");
const platform_sync = @import("antfly_platform").sync;
const platform_time = @import("antfly_platform").time;
const policy = @import("antfly_local_sources").policy;
const hooks = agent_policy.hooks;
const Registry = agent_policy.Registry;

pub const key_prefix = hooks.replication_key_prefix;
pub const record_version: u32 = 1;

pub const Record = struct {
    v: u32 = record_version,
    hook_version: u32 = 1,
    active: ?Installed = null,
    shadow: ?Installed = null,
    rules: []const Rule = &.{},
    scoped: []const Scoped = &.{},

    /// `canary_pct` is set only for a shadow policy running a canary, so
    /// rows without one read the same on nodes that predate canaries.
    pub const Installed = struct { name: []const u8, source: []const u8, canary_pct: ?u8 = null };
    pub const Rule = struct { name: []const u8, source: []const u8 };
    /// An operator policy at table or agent scope.
    pub const Scoped = struct {
        kind: ScopedKind,
        name: []const u8,
        active: ?Installed = null,
        shadow: ?Installed = null,
    };
    pub const ScopedKind = enum { table, agent };
};

/// Bound on table and agent installations in one hook's row.
pub const max_scoped_per_hook = 256;

pub fn scopeOf(s: Record.Scoped) policy.registry.Scope {
    return .{ .kind = switch (s.kind) {
        .table => .table,
        .agent => .agent,
    }, .name = s.name };
}

pub const Row = hooks.ReplicatedRow;

pub const Mutation = enum {
    /// Not replicated: the change applies to this node only.
    local,
    /// Ready: the registry matches the committed row; make the change.
    ready,
    /// Another node leads metadata; retry there.
    not_leader,
};

pub const Commit = enum { committed, local, conflict };

pub const keyFor = hooks.replicationKey;
pub const idForKey = hooks.idForReplicationKey;

const message_cap = 240;

pub const Store = struct {
    /// Serializes mutations from prepare through commit; Raft waits happen
    /// under it, so it yields instead of spinning.
    mutation_lock: std.atomic.Mutex = .unlocked,
    /// Guards `applied` and the replication errors.
    state_lock: std.atomic.Mutex = .unlocked,
    persistence: ?job_state.Persistence = null,
    term: std.atomic.Value(u64) = .init(0),
    /// Set on nodes without a metadata replica that receive the rows from
    /// the metadata leader (`policy_evidence`): their mutations go to the
    /// leader instead of changing only this node.
    remote: std.atomic.Value(bool) = .init(false),
    applied: [hooks.count]?[32]u8 = @splat(null),
    /// Bumped whenever a row may have changed; the leader's cached copy of
    /// the committed rows (`committedRows`) is rebuilt when it moves.
    generation: std.atomic.Value(u64) = .init(1),
    rows_lock: std.atomic.Mutex = .unlocked,
    rows_cache: ?RowsCache = null,
    error_buf: [hooks.count][message_cap]u8 = undefined,
    error_len: [hooks.count]u8 = @splat(0),

    /// Frees the cached rows; for stores that are not the process global.
    pub fn deinit(self: *Store) void {
        if (self.rows_cache) |*c| c.arena.deinit();
        self.rows_cache = null;
    }

    pub fn attach(self: *Store, persistence: job_state.Persistence) void {
        if (!persistence.valid()) return;
        self.persistence = persistence;
    }

    /// Called when this node becomes the metadata leader in `term`.
    pub fn setLeadership(self: *Store, term: u64) void {
        self.term.store(term, .release);
        self.invalidate();
    }

    fn invalidate(self: *Store) void {
        _ = self.generation.fetchAdd(1, .acq_rel);
    }

    pub fn replicated(self: *const Store) bool {
        return self.persistence != null;
    }

    /// The last error applying a replicated row for `id`, if any.
    pub fn replicationError(self: *Store, arena: std.mem.Allocator, id: hooks.Id) !?[]const u8 {
        self.lockState();
        defer self.state_lock.unlock();
        const i = @backingInt(id);
        if (self.error_len[i] == 0) return null;
        return try arena.dupe(u8, self.error_buf[i][0..self.error_len[i]]);
    }

    fn lockState(self: *Store) void {
        while (!self.state_lock.tryLock()) std.atomic.spinLoopHint();
    }

    fn setError(self: *Store, id: hooks.Id, comptime fmt: []const u8, args: anytype) void {
        self.lockState();
        defer self.state_lock.unlock();
        const i = @backingInt(id);
        const s: []const u8 = std.fmt.bufPrint(&self.error_buf[i], fmt, args) catch &self.error_buf[i];
        self.error_len[i] = @intCast(s.len);
    }

    fn clearError(self: *Store, id: hooks.Id) void {
        self.lockState();
        defer self.state_lock.unlock();
        self.error_len[@backingInt(id)] = 0;
    }

    /// Applies committed rows to the local registry. Rows already applied
    /// are skipped; unknown keys are ignored.
    pub fn sync(self: *Store, reg: *Registry, rows: []const Row) void {
        for (rows) |row| {
            const id = idForKey(row.key) orelse continue;
            const digest = job_state.digest(row.value);
            self.lockState();
            const same = if (self.applied[@backingInt(id)]) |d| std.mem.eql(u8, &d, &digest) else false;
            self.state_lock.unlock();
            if (same) continue;
            self.applyRow(reg, id, row.value);
        }
    }

    fn applyRow(self: *Store, reg: *Registry, id: hooks.Id, value: []const u8) void {
        var arena_impl = std.heap.ArenaAllocator.init(std.heap.page_allocator);
        defer arena_impl.deinit();
        var rejection: Rejection = .{};
        applyRecordBytes(arena_impl.allocator(), reg, id, value, &rejection) catch |err| switch (err) {
            error.InvalidPolicyRecord => rejection.set("replicated row does not decode", .{}),
            error.OutOfMemory => {
                // Leave `applied` unset so the next sync retries.
                self.setError(id, "out of memory applying the replicated row", .{});
                return;
            },
        };
        if (rejection.message()) |msg| self.setError(id, "{s}", .{msg}) else self.clearError(id);
        self.lockState();
        self.applied[@backingInt(id)] = job_state.digest(value);
        self.state_lock.unlock();
        self.invalidate();
    }

    /// Applies every committed row, read through the leader. Called when this
    /// node becomes the metadata leader, which covers restarts.
    pub fn loadAll(self: *Store, reg: *Registry) !void {
        const persistence = self.persistence orelse return;
        var arena_impl = std.heap.ArenaAllocator.init(std.heap.page_allocator);
        defer arena_impl.deinit();
        for (std.enums.values(hooks.Id)) |id| {
            var key_buf: [64]u8 = undefined;
            const key = keyFor(&key_buf, id);
            const value = (try persistence.get(arena_impl.allocator(), key)) orelse continue;
            self.sync(reg, &.{.{ .key = key, .value = value }});
        }
    }

    /// Takes the mutation lock and brings the registry up to the committed
    /// row. Every `ready` must be followed by `commit` or `abort`.
    pub fn prepare(self: *Store, reg: *Registry, arena: std.mem.Allocator, id: hooks.Id) !Mutation {
        const persistence = self.persistence orelse return if (self.remote.load(.acquire)) .not_leader else .local;
        if (self.term.load(.acquire) == 0) return .not_leader;
        platform_sync.lockYielding(&self.mutation_lock);
        errdefer self.mutation_lock.unlock();
        var key_buf: [64]u8 = undefined;
        const current = persistence.get(arena, keyFor(&key_buf, id)) catch |err| switch (err) {
            error.NotLeader => {
                self.mutation_lock.unlock();
                return .not_leader;
            },
            else => return err,
        };
        if (current) |bytes| self.applyRow(reg, id, bytes) else try resetHook(reg, id);
        return .ready;
    }

    /// The committed rows and their digest, read through the leader;
    /// `error.NotLeader` on a follower. Rows are read once per change, not
    /// per caller: nodes without a replica ask every few seconds. `rows` is
    /// null when the caller already holds `held_digest`. Copies into `arena`.
    pub fn committedRows(self: *Store, arena: std.mem.Allocator, held_digest: ?[]const u8) !Committed {
        const persistence = self.persistence orelse return error.NotLeader;
        const now_ns = platform_time.monotonicNs();
        platform_sync.lockYielding(&self.rows_lock);
        defer self.rows_lock.unlock();
        const generation = self.generation.load(.acquire);
        const fresh = if (self.rows_cache) |c| c.generation == generation and now_ns -| c.at_ns < rows_cache_max_ns else false;
        if (!fresh) {
            var cache: RowsCache = .{ .generation = generation, .at_ns = now_ns, .arena = .init(std.heap.page_allocator) };
            errdefer cache.arena.deinit();
            const a = cache.arena.allocator();
            var rows: std.ArrayList(Row) = .empty;
            var h = std.crypto.hash.sha2.Sha256.init(.{});
            for (std.enums.values(hooks.Id)) |id| {
                var key_buf: [64]u8 = undefined;
                const key = keyFor(&key_buf, id);
                const value = (try persistence.get(a, key)) orelse continue;
                try rows.append(a, .{ .key = try a.dupe(u8, key), .value = value });
                h.update(key);
                h.update(&.{0});
                h.update(value);
                h.update(&.{0});
            }
            var full: [32]u8 = undefined;
            h.final(&full);
            cache.digest = std.fmt.bytesToHex(full[0..8].*, .lower);
            cache.rows = rows.items;
            if (self.rows_cache) |*old| old.arena.deinit();
            self.rows_cache = cache;
        }
        const cache = &self.rows_cache.?;
        var out: Committed = .{ .digest = cache.digest };
        if (held_digest) |held| if (std.mem.eql(u8, held, &cache.digest)) return out;
        const rows = try arena.alloc(Row, cache.rows.len);
        for (cache.rows, rows) |row, *copy| copy.* = .{ .key = try arena.dupe(u8, row.key), .value = try arena.dupe(u8, row.value) };
        out.rows = rows;
        return out;
    }

    pub const Committed = struct {
        digest: [16]u8,
        rows: ?[]const Row = null,
    };

    const RowsCache = struct {
        generation: u64,
        at_ns: u64,
        arena: std.heap.ArenaAllocator,
        rows: []const Row = &.{},
        digest: [16]u8 = undefined,
    };

    /// A cached copy is reread at least this often, in case a row changed
    /// without passing through this node's store.
    const rows_cache_max_ns: u64 = 30 * std.time.ns_per_s;

    pub fn abort(self: *Store) void {
        self.mutation_lock.unlock();
    }

    /// Writes the registry's state for `id` if the committed row is still
    /// the one `prepare` applied. On conflict or failure the registry is
    /// brought back to the committed row.
    pub fn commit(self: *Store, reg: *Registry, arena: std.mem.Allocator, id: hooks.Id) !Commit {
        defer self.mutation_lock.unlock();
        const persistence = self.persistence orelse return .local;
        var key_buf: [64]u8 = undefined;
        const key = keyFor(&key_buf, id);
        const value = try encode(arena, reg, id);
        self.lockState();
        const expected = self.applied[@backingInt(id)];
        self.state_lock.unlock();
        const ok = persistence.compareExchange(key, if (expected) |*d| d else null, value, self.term.load(.acquire)) catch |err| {
            self.revert(reg, arena, id);
            return err;
        };
        if (!ok) {
            self.revert(reg, arena, id);
            return .conflict;
        }
        self.lockState();
        self.applied[@backingInt(id)] = job_state.digest(value);
        self.state_lock.unlock();
        self.clearError(id);
        self.invalidate();
        return .committed;
    }

    fn revert(self: *Store, reg: *Registry, arena: std.mem.Allocator, id: hooks.Id) void {
        self.invalidate();
        self.lockState();
        self.applied[@backingInt(id)] = null;
        self.state_lock.unlock();
        var key_buf: [64]u8 = undefined;
        const persistence = self.persistence orelse return;
        const current = persistence.get(arena, keyFor(&key_buf, id)) catch return;
        if (current) |bytes| self.applyRow(reg, id, bytes) else resetHook(reg, id) catch {};
    }
};

pub var shared: Store = .{};

/// The row for the registry's current state of `id`.
pub fn encode(arena: std.mem.Allocator, reg: *Registry, id: hooks.Id) ![]u8 {
    const info = try reg.info(arena, id);
    const rules = try arena.alloc(Record.Rule, info.rule_names.len);
    for (info.rule_names, info.rule_sources, rules) |n, s, *r| r.* = .{ .name = n, .source = s };
    var scoped: std.ArrayList(Record.Scoped) = .empty;
    for (try reg.scopedInfo(arena, id)) |entry| {
        if (entry.scope.origin != .operator) continue;
        const kind: Record.ScopedKind = switch (entry.scope.kind) {
            .table => .table,
            .agent => .agent,
            .cluster => continue,
        };
        try scoped.append(arena, .{
            .kind = kind,
            .name = entry.scope.name,
            .active = installedOf(entry.active),
            .shadow = installedOf(entry.shadow),
        });
    }
    const record: Record = .{
        .hook_version = hooks.definition(id).version,
        .active = installedOf(info.active),
        .shadow = installedOf(info.shadow),
        .rules = rules,
        .scoped = scoped.items,
    };
    return std.json.Stringify.valueAlloc(arena, record, .{ .emit_null_optional_fields = false });
}

fn installedOf(info: ?policy.registry.PolicyInfo) ?Record.Installed {
    const p = info orelse return null;
    return .{ .name = p.name, .source = p.source, .canary_pct = if (p.canary_pct > 0) p.canary_pct else null };
}

fn optionsOf(p: Record.Installed) policy.registry.InstallOptions {
    return .{ .canary_pct = p.canary_pct orelse 0 };
}

/// Number of operator table and agent installations of `id`.
pub fn scopedCount(arena: std.mem.Allocator, reg: *Registry, id: hooks.Id) !usize {
    var n: usize = 0;
    for (try reg.scopedInfo(arena, id)) |entry| {
        if (entry.scope.origin == .operator) n += 1;
    }
    return n;
}

fn resetHook(reg: *Registry, id: hooks.Id) !void {
    var arena_impl = std.heap.ArenaAllocator.init(std.heap.page_allocator);
    defer arena_impl.deinit();
    _ = reg.uninstall(id, .active);
    _ = reg.uninstall(id, .shadow);
    for (try reg.scopedInfo(arena_impl.allocator(), id)) |entry| {
        if (entry.scope.origin != .operator) continue;
        _ = reg.uninstallIn(entry.scope, id, .active);
        _ = reg.uninstallIn(entry.scope, id, .shadow);
    }
    _ = try reg.setRules(id, &.{});
}

fn findScoped(record: Record, scope: policy.registry.Scope) ?Record.Scoped {
    for (record.scoped) |entry| {
        const s = scopeOf(entry);
        if (s.kind == scope.kind and std.mem.eql(u8, s.name, scope.name)) return entry;
    }
    return null;
}

/// The first reason a replicated row could not be applied in full.
const Rejection = struct {
    buf: [message_cap]u8 = undefined,
    len: usize = 0,

    fn set(r: *Rejection, comptime fmt: []const u8, args: anytype) void {
        if (r.len != 0) return;
        const written: []const u8 = std.fmt.bufPrint(&r.buf, fmt, args) catch &r.buf;
        r.len = written.len;
    }
    fn message(r: *const Rejection) ?[]const u8 {
        return if (r.len == 0) null else r.buf[0..r.len];
    }
};

fn samePolicy(a: ?Record.Installed, b: ?policy.registry.PolicyInfo) bool {
    if (a == null and b == null) return true;
    const x = a orelse return false;
    const y = b orelse return false;
    return std.mem.eql(u8, x.name, y.name) and std.mem.eql(u8, x.source, y.source) and (x.canary_pct orelse 0) == y.canary_pct;
}

fn sameRules(a: []const Record.Rule, names: []const []const u8, sources: []const []const u8) bool {
    if (a.len != names.len) return false;
    for (a, names, sources) |r, n, s| if (!std.mem.eql(u8, r.name, n) or !std.mem.eql(u8, r.source, s)) return false;
    return true;
}

/// Makes the registry match a row, changing only what differs so counters
/// of unchanged policies keep their evidence. Anything the checker refuses
/// is left uninstalled and reported through `rejection`.
fn applyRecordBytes(arena: std.mem.Allocator, reg: *Registry, id: hooks.Id, value: []const u8, rejection: *Rejection) error{ OutOfMemory, InvalidPolicyRecord }!void {
    const record = std.json.parseFromSliceLeaky(Record, arena, value, .{ .ignore_unknown_fields = true, .allocate = .alloc_always }) catch |err| switch (err) {
        error.OutOfMemory => return error.OutOfMemory,
        else => return error.InvalidPolicyRecord,
    };
    if (record.v != record_version) return error.InvalidPolicyRecord;
    const def = hooks.definition(id);
    if (record.scoped.len > max_scoped_per_hook) return error.InvalidPolicyRecord;
    const info = try reg.info(arena, id);
    const rules_same = sameRules(record.rules, info.rule_names, info.rule_sources);
    // Remove what changes first, so new rules are checked against what stays.
    if (!rules_same or !samePolicy(record.active, info.active)) _ = reg.uninstall(id, .active);
    if (!rules_same or !samePolicy(record.shadow, info.shadow)) _ = reg.uninstall(id, .shadow);
    for (try reg.scopedInfo(arena, id)) |entry| {
        if (entry.scope.origin == .extension) {
            // New rules are checked against extension policies too; the
            // extension sync reinstalls them under the new rules.
            if (!rules_same) {
                _ = reg.uninstallIn(entry.scope, id, .active);
                _ = reg.uninstallIn(entry.scope, id, .shadow);
            }
            continue;
        }
        const wanted = findScoped(record, entry.scope);
        const want_active = if (wanted) |w| w.active else null;
        const want_shadow = if (wanted) |w| w.shadow else null;
        if (!rules_same or !samePolicy(want_active, entry.active)) _ = reg.uninstallIn(entry.scope, id, .active);
        if (!rules_same or !samePolicy(want_shadow, entry.shadow)) _ = reg.uninstallIn(entry.scope, id, .shadow);
    }
    if (!rules_same) {
        const defs = try arena.alloc(policy.runtime.RuleDef, record.rules.len);
        for (record.rules, defs) |r, *d| d.* = .{ .name = r.name, .source = r.source };
        const report = try reg.setRules(id, defs);
        if (!report.ok()) {
            rejection.set("replicated project rules were refused: {s}", .{report.message()});
            _ = try reg.setRules(id, &.{});
        }
    }
    const after = try reg.info(arena, id);
    inline for (.{ .active, .shadow }) |mode| {
        const wanted = @field(record, @tagName(mode));
        if (wanted) |p| if (!samePolicy(p, @field(after, @tagName(mode)))) {
            const report = try reg.installWith(.cluster, id, mode, p.name, p.source, optionsOf(p));
            if (!report.ok()) rejection.set("replicated {s} policy {s} no longer proves against {s} v{d}: {s}", .{ @tagName(mode), p.name, def.name, def.version, report.message() });
        };
    }
    const present = try reg.scopedInfo(arena, id);
    for (record.scoped) |entry| {
        const scope = scopeOf(entry);
        var have_active: ?policy.registry.PolicyInfo = null;
        var have_shadow: ?policy.registry.PolicyInfo = null;
        for (present) |p| if (p.scope.origin == .operator and p.scope.kind == scope.kind and std.mem.eql(u8, p.scope.name, scope.name)) {
            have_active = p.active;
            have_shadow = p.shadow;
        };
        inline for (.{ .active, .shadow }) |mode| {
            const wanted = @field(entry, @tagName(mode));
            const have = if (mode == .active) have_active else have_shadow;
            if (wanted) |p| if (!samePolicy(p, have)) {
                const report = try reg.installWith(scope, id, mode, p.name, p.source, optionsOf(p));
                if (!report.ok()) rejection.set("replicated {s} {s} policy {s} for {s} was refused: {s}", .{ @tagName(entry.kind), @tagName(mode), p.name, entry.name, report.message() });
            };
        }
    }
    // A row from another hook version was rechecked above like any other;
    // `hook_version` only explains a refusal.
}

// ---------------------------------------------------------------- tests

const testing = std.testing;

/// An in-memory job-state backend with the leader-only CAS semantics.
const FakeMetadata = struct {
    rows: std.StringHashMapUnmanaged([]u8) = .empty,
    leader: bool = true,
    cas_calls: usize = 0,
    gets: usize = 0,

    fn deinit(self: *FakeMetadata) void {
        var it = self.rows.iterator();
        while (it.next()) |e| {
            testing.allocator.free(e.key_ptr.*);
            testing.allocator.free(e.value_ptr.*);
        }
        self.rows.deinit(testing.allocator);
    }

    fn get(raw: *anyopaque, a: std.mem.Allocator, key: []const u8) anyerror!?[]u8 {
        const self: *FakeMetadata = @ptrCast(@alignCast(raw));
        self.gets += 1;
        if (!self.leader) return error.NotLeader;
        return if (self.rows.get(key)) |v| try a.dupe(u8, v) else null;
    }
    fn scan(_: *anyopaque, a: std.mem.Allocator, _: ?[]const u8) anyerror![]u8 {
        return a.dupe(u8, "{\"rows\":[]}");
    }
    fn cas(raw: *anyopaque, key: []const u8, expected: ?[]const u8, value: []const u8, _: u64) anyerror!bool {
        const self: *FakeMetadata = @ptrCast(@alignCast(raw));
        self.cas_calls += 1;
        if (!self.leader) return error.NotLeader;
        const current = self.rows.get(key);
        if (current) |bytes| {
            const d = job_state.digest(bytes);
            if (expected == null or !std.mem.eql(u8, &d, expected.?)) return false;
        } else if (expected != null) return false;
        const gop = try self.rows.getOrPut(testing.allocator, key);
        if (gop.found_existing) testing.allocator.free(gop.value_ptr.*) else gop.key_ptr.* = try testing.allocator.dupe(u8, key);
        gop.value_ptr.* = try testing.allocator.dupe(u8, value);
        return true;
    }
    fn persistence(self: *FakeMetadata) job_state.Persistence {
        return job_state.Persistence.fromLocal(self, .{ .get = get, .scan = scan, .cas = cas });
    }
    fn rowList(self: *FakeMetadata, a: std.mem.Allocator) ![]const Row {
        var out: std.ArrayList(Row) = .empty;
        var it = self.rows.iterator();
        while (it.next()) |e| try out.append(a, .{ .key = e.key_ptr.*, .value = e.value_ptr.* });
        return out.items;
    }
};

test "policy store commits leader mutations and replays them into another registry" {
    var arena_impl = std.heap.ArenaAllocator.init(testing.allocator);
    defer arena_impl.deinit();
    const arena = arena_impl.allocator();
    var meta: FakeMetadata = .{};
    defer meta.deinit();

    var leader_reg = try Registry.init(testing.allocator);
    defer leader_reg.deinit();
    var leader: Store = .{};
    leader.attach(meta.persistence());

    // No leadership term yet: refuse rather than write locally.
    try testing.expectEqual(Mutation.not_leader, try leader.prepare(&leader_reg, arena, .agent_stop_check));
    leader.setLeadership(7);

    try testing.expectEqual(Mutation.ready, try leader.prepare(&leader_reg, arena, .agent_stop_check));
    try testing.expect((try leader_reg.setRules(.agent_stop_check, &.{.{ .name = "min_rounds", .source = "s.round < 2 => out == proceed" }})).ok());
    try testing.expectEqual(Commit.committed, try leader.commit(&leader_reg, arena, .agent_stop_check));

    try testing.expectEqual(Mutation.ready, try leader.prepare(&leader_reg, arena, .agent_stop_check));
    try testing.expect((try leader_reg.install(.agent_stop_check, .active, "stall", "if s.searches > 0 and s.round >= 2 and s.new_hits == 0 then stop else proceed")).ok());
    try testing.expectEqual(Commit.committed, try leader.commit(&leader_reg, arena, .agent_stop_check));

    try testing.expectEqual(Mutation.ready, try leader.prepare(&leader_reg, arena, .storage_split_shard));
    try testing.expect((try leader_reg.install(.storage_split_shard, .shadow, "late", "if s.size_pct > 200 and s.shards_left > 0 then split else keep")).ok());
    try testing.expectEqual(Commit.committed, try leader.commit(&leader_reg, arena, .storage_split_shard));

    // A follower (or this node after a restart) applies the committed rows.
    var follower_reg = try Registry.init(testing.allocator);
    defer follower_reg.deinit();
    var follower: Store = .{};
    follower.sync(&follower_reg, try meta.rowList(arena));
    const stop = try follower_reg.info(arena, .agent_stop_check);
    try testing.expectEqualStrings("stall", stop.active.?.name);
    try testing.expectEqualStrings("min_rounds", stop.rule_names[0]);
    try testing.expectEqualStrings("late", (try follower_reg.info(arena, .storage_split_shard)).shadow.?.name);
    try testing.expect((try follower.replicationError(arena, .agent_stop_check)) == null);

    // Re-syncing the same rows changes nothing, so shadow evidence survives.
    const T = hooks.SplitShard.T;
    const in = T.encode(.{ .size_pct = 150, .shards = 1, .shards_left = 3, .kdocs = 0 });
    follower_reg.observe(.storage_split_shard, &in);
    follower.sync(&follower_reg, try meta.rowList(arena));
    try testing.expectEqual(@as(u64, 1), follower_reg.hook(.storage_split_shard).counters.snapshot().shadow_disagreements);

    // Removal replicates too.
    try testing.expectEqual(Mutation.ready, try leader.prepare(&leader_reg, arena, .agent_stop_check));
    _ = leader_reg.uninstall(.agent_stop_check, .active);
    try testing.expectEqual(Commit.committed, try leader.commit(&leader_reg, arena, .agent_stop_check));
    follower.sync(&follower_reg, try meta.rowList(arena));
    try testing.expect((try follower_reg.info(arena, .agent_stop_check)).active == null);
}

test "policy store reverts a lost race and reports rows that no longer prove" {
    var arena_impl = std.heap.ArenaAllocator.init(testing.allocator);
    defer arena_impl.deinit();
    const arena = arena_impl.allocator();
    var meta: FakeMetadata = .{};
    defer meta.deinit();
    var reg = try Registry.init(testing.allocator);
    defer reg.deinit();
    var store: Store = .{};
    store.attach(meta.persistence());
    store.setLeadership(3);

    // Another leader commits between prepare and commit: the CAS fails and
    // the local registry goes back to the committed row.
    try testing.expectEqual(Mutation.ready, try store.prepare(&reg, arena, .agent_tool_output));
    var key_buf: [64]u8 = undefined;
    _ = try FakeMetadata.cas(&meta, keyFor(&key_buf, .agent_tool_output), null, "{\"v\":1,\"hook_version\":1,\"active\":{\"name\":\"other\",\"source\":\"if s.context_used_pct > 0 then 40 else 100\"}}", 3);
    try testing.expect((try reg.install(.agent_tool_output, .active, "mine", "if s.context_used_pct > 50 then 60 else 100")).ok());
    try testing.expectEqual(Commit.conflict, try store.commit(&reg, arena, .agent_tool_output));
    try testing.expectEqualStrings("other", (try reg.info(arena, .agent_tool_output)).active.?.name);

    // A row the checker now refuses (here it breaks a built-in rule, as an
    // older hook definition's policy might) is not installed and is reported.
    var other = try Registry.init(testing.allocator);
    defer other.deinit();
    var follower: Store = .{};
    follower.sync(&other, &.{.{ .key = "policies/agent_stop_check", .value = "{\"v\":1,\"hook_version\":0,\"active\":{\"name\":\"eager\",\"source\":\"stop\"}}" }});
    try testing.expect((try other.info(arena, .agent_stop_check)).active == null);
    const msg = (try follower.replicationError(arena, .agent_stop_check)).?;
    try testing.expect(std.mem.indexOf(u8, msg, "no longer proves") != null);
    follower.sync(&other, &.{.{ .key = "policies/agent_model_tier", .value = "not json" }});
    try testing.expectEqualStrings("replicated row does not decode", (try follower.replicationError(arena, .agent_model_tier)).?);

    // A follower's prepare reports the leader is elsewhere.
    meta.leader = false;
    try testing.expectEqual(Mutation.not_leader, try store.prepare(&reg, arena, .agent_tool_output));
}

test "policy store replicates table and agent policies and leaves extension policies alone" {
    var arena_impl = std.heap.ArenaAllocator.init(testing.allocator);
    defer arena_impl.deinit();
    const arena = arena_impl.allocator();
    var meta: FakeMetadata = .{};
    defer meta.deinit();
    var leader_reg = try Registry.init(testing.allocator);
    defer leader_reg.deinit();
    var leader: Store = .{};
    leader.attach(meta.persistence());
    leader.setLeadership(2);

    const id = hooks.Id.agent_compaction_target;
    const research: policy.registry.Scope = .{ .kind = .agent, .name = "research" };
    const docs: policy.registry.Scope = .{ .kind = .table, .name = "docs" };
    try testing.expectEqual(Mutation.ready, try leader.prepare(&leader_reg, arena, id));
    try testing.expect((try leader_reg.installIn(research, id, .active, "r", "if s.utilization_pct >= 90 and s.messages_since_compaction >= 2 then 60 else 100")).ok());
    try testing.expect((try leader_reg.installWith(research, id, .shadow, "r2", "if s.utilization_pct >= 85 and s.messages_since_compaction >= 2 then 60 else 100", .{ .canary_pct = 20 })).ok());
    try testing.expectEqual(Commit.committed, try leader.commit(&leader_reg, arena, id));
    try testing.expectEqual(Mutation.ready, try leader.prepare(&leader_reg, arena, .storage_split_shard));
    try testing.expect((try leader_reg.installIn(docs, .storage_split_shard, .shadow, "late", "if s.size_pct > 200 and s.shards_left > 0 then split else keep")).ok());
    try testing.expectEqual(Commit.committed, try leader.commit(&leader_reg, arena, .storage_split_shard));

    var follower_reg = try Registry.init(testing.allocator);
    defer follower_reg.deinit();
    // An extension policy on the follower survives replication.
    const ext: policy.registry.Scope = .{ .origin = .extension, .extension = "tuning" };
    try testing.expect((try follower_reg.installIn(ext, id, .active, "ext", "if s.utilization_pct >= 95 and s.messages_since_compaction >= 2 then 70 else 100")).ok());
    var follower: Store = .{};
    follower.sync(&follower_reg, try meta.rowList(arena));
    const listed = try follower_reg.scopedInfo(arena, id);
    try testing.expectEqual(@as(usize, 2), listed.len);
    try testing.expectEqualStrings("research", listed[0].scope.name);
    try testing.expectEqualStrings("r", listed[0].active.?.name);
    try testing.expectEqualStrings("r2", listed[0].shadow.?.name);
    // The canary share replicates with the shadow policy.
    try testing.expectEqual(@as(u8, 20), listed[0].shadow.?.canary_pct);
    try testing.expectEqual(@as(u8, 0), listed[0].active.?.canary_pct);
    try testing.expectEqual(policy.registry.Origin.extension, listed[1].scope.origin);
    try testing.expectEqualStrings("late", (try follower_reg.scopedInfo(arena, .storage_split_shard))[0].shadow.?.name);
    try testing.expect((try follower.replicationError(arena, id)) == null);

    // Removing the agent policy on the leader removes it on the follower.
    try testing.expectEqual(Mutation.ready, try leader.prepare(&leader_reg, arena, id));
    _ = leader_reg.uninstallIn(research, id, .active);
    _ = leader_reg.uninstallIn(research, id, .shadow);
    try testing.expectEqual(Commit.committed, try leader.commit(&leader_reg, arena, id));
    follower.sync(&follower_reg, try meta.rowList(arena));
    const after = try follower_reg.scopedInfo(arena, id);
    try testing.expectEqual(@as(usize, 1), after.len);
    try testing.expectEqual(policy.registry.Origin.extension, after[0].scope.origin);
}

test "policy store serves committed rows to nodes without a replica, which refuse local changes" {
    var arena_impl = std.heap.ArenaAllocator.init(testing.allocator);
    defer arena_impl.deinit();
    const arena = arena_impl.allocator();
    var meta: FakeMetadata = .{};
    defer meta.deinit();

    var leader_reg = try Registry.init(testing.allocator);
    defer leader_reg.deinit();
    var leader: Store = .{};
    defer leader.deinit();
    leader.attach(meta.persistence());
    leader.setLeadership(3);
    try testing.expectEqual(Mutation.ready, try leader.prepare(&leader_reg, arena, .storage_split_shard));
    try testing.expect((try leader_reg.install(.storage_split_shard, .shadow, "late", "if s.size_pct > 200 and s.shards_left > 0 then split else keep")).ok());
    try testing.expectEqual(Commit.committed, try leader.commit(&leader_reg, arena, .storage_split_shard));

    // A data-only node has no replica: without the remote flag it keeps the
    // standalone behavior, with it every change goes to the leader.
    var data_reg = try Registry.init(testing.allocator);
    defer data_reg.deinit();
    var data: Store = .{};
    try testing.expectError(error.NotLeader, data.committedRows(arena, null));
    try testing.expectEqual(Mutation.local, try data.prepare(&data_reg, arena, .agent_stop_check));
    data.remote.store(true, .release);
    try testing.expectEqual(Mutation.not_leader, try data.prepare(&data_reg, arena, .agent_stop_check));

    // The exchange reply carries the leader's committed rows.
    const committed = try leader.committedRows(arena, null);
    data.sync(&data_reg, committed.rows.?);
    try testing.expectEqualStrings("late", (try data_reg.info(arena, .storage_split_shard)).shadow.?.name);

    // A node holding the current rows gets only the digest, without the
    // leader reading them again.
    const reads = meta.gets;
    const again = try leader.committedRows(arena, &committed.digest);
    try testing.expect(again.rows == null);
    try testing.expectEqualStrings(&committed.digest, &again.digest);
    try testing.expectEqual(reads, meta.gets);
    // A change moves the digest.
    try testing.expectEqual(Mutation.ready, try leader.prepare(&leader_reg, arena, .storage_split_shard));
    _ = leader_reg.uninstall(.storage_split_shard, .shadow);
    try testing.expectEqual(Commit.committed, try leader.commit(&leader_reg, arena, .storage_split_shard));
    const changed = try leader.committedRows(arena, &committed.digest);
    try testing.expect(changed.rows != null);
    try testing.expect(!std.mem.eql(u8, &committed.digest, &changed.digest));
    data.sync(&data_reg, changed.rows.?);
    try testing.expect((try data_reg.info(arena, .storage_split_shard)).shadow == null);
}
