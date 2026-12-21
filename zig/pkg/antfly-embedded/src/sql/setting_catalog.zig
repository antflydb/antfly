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

//! Catalog-owned SQL settings. The native owner loads one authorized catalog
//! snapshot; a statement copies it with its session overlay before binding.
//! Policy settings never enter a client-writable overlay. Callers must carry
//! the resulting View to every local or remote evaluator of that statement.
const std = @import("std");

const durable = @import("../system_catalog/settings.zig");
pub const Kind = durable.Kind;
pub const Value = durable.Value;
pub const Identity = durable.Identity;
pub const Scope = durable.Scope;
pub const Definition = durable.Definition;
pub const RawSnapshot = durable.Snapshot;

/// Implementations must read definition identities, defaults, and the catalog
/// epoch at one durable visibility cut, after authenticating the exact scope.
/// load returns all borrowed or allocated slices in the supplied allocator's
/// lifetime. The View owns that allocator and releases it on deinit().
/// Publication is a separate administrator-only metadata Raft operation;
/// SQL binding never receives that capability.
pub const Owner = struct {
    ptr: *anyopaque,
    load: *const fn (*anyopaque, std.mem.Allocator, Scope) anyerror!RawSnapshot,
    /// Defaults captured at connection startup, separate from mutable SET
    /// overlays. RESET returns here, not to a later ALTER ROLE publication.
    /// null is an unpinned request; an empty slice is a real login which
    /// predated every currently registered setting.
    baseline: ?[]const OverlayEntry = null,
    /// Derived by authenticated ingress. Durable session owners retain their
    /// own credential/database identity when constructing a setting request.
    role_principal: ?[]const u8 = null,

    pub fn scopeFor(self: Owner, principal: []const u8, database: []const u8) Scope {
        return .{ .principal = principal, .database = database, .role_principal = self.role_principal };
    }
};

pub const OverlayEntry = struct { identity: Identity, value: Value };

const sync_levels = @import("../common/sync_level.zig");
pub const native_sync_identity = durable.native_sync_identity;
pub const native_sync_name = durable.native_sync_name;
const native_sync_definition: Definition = .{ .identity = native_sync_identity, .name = native_sync_name, .kind = .string, .session_writable = true, .default = .{ .string = "write" } };

pub fn normalizeDefinedValue(definition: Definition, value: Value) !Value {
    try validateValue(definition.kind, value);
    if (definition.identity.id == native_sync_identity.id) {
        if (!std.meta.eql(definition.identity, native_sync_identity) or value != .string) return error.InvalidSettingValue;
        inline for (std.enums.values(sync_levels.SyncLevel)) |level| {
            const name = sync_levels.publicSyncLevelText(level);
            if (std.ascii.eqlIgnoreCase(value.string, name)) return .{ .string = name };
        }
        return error.InvalidSettingValue;
    }
    return value;
}

/// Reads a native control without a metadata RPC or per-row allocation. SQL
/// mutations retain a write-durability floor even when SET displays propose.
pub fn mutationSyncLevel(overlay: []const OverlayEntry) !sync_levels.SyncLevel {
    var result: sync_levels.SyncLevel = .write;
    var seen = false;
    for (overlay) |entry| if (entry.identity.id == native_sync_identity.id) {
        if (seen or !std.meta.eql(entry.identity, native_sync_identity) or entry.value != .string) return error.InvalidSettingOverlay;
        seen = true;
        result = sync_levels.parsePublicSyncLevelText(entry.value.string) orelse return error.InvalidSettingValue;
    };
    return if (result == .propose) .write else result;
}

test "SQL role defaults keep existing login baselines and RESET while future logins observe publication" {
    const Fake = struct {
        definition: Definition = .{ .identity = .{ .id = 7, .generation = 1 }, .name = "app.mode", .kind = .string, .session_writable = true, .default = .{ .string = "base" }, .role_default = .{ .string = "old" } },
        epoch: u64 = 1,
        fn load(ptr: *anyopaque, _: std.mem.Allocator, scope: Scope) !RawSnapshot {
            const self: *@This() = @ptrCast(@alignCast(ptr));
            return .{ .scope = scope, .epoch = self.epoch, .definitions = @as(*const [1]Definition, @ptrCast(&self.definition)) };
        }
    };
    const Check = struct {
        fn run(a: std.mem.Allocator) !void {
            var fake: Fake = .{};
            const scope: Scope = .{ .principal = "alice", .database = "main" };
            var owner: Owner = .{ .ptr = &fake, .load = Fake.load };
            var old_login = try Baseline.init(a, try Fake.load(&fake, a, scope));
            defer old_login.deinit();
            fake.definition.role_default = .{ .string = "next" };
            fake.epoch += 1;
            var new_login = try Baseline.init(a, try Fake.load(&fake, a, scope));
            defer new_login.deinit();
            owner.baseline = old_login.entries;
            var state = OverlayState.init(a);
            defer state.deinit();
            var old_view = try View.capture(a, owner, scope, state.values());
            defer old_view.deinit();
            try std.testing.expectEqualStrings("old", (try old_view.resolve("app.mode")).value.string);
            try state.set(owner, scope, "app.mode", "explicit", false);
            var explicit = try View.capture(a, owner, scope, state.values());
            defer explicit.deinit();
            try std.testing.expectEqualStrings("explicit", (try explicit.resolve("app.mode")).value.string);
            try state.reset(owner, scope, "app.mode");
            var reset = try View.capture(a, owner, scope, state.values());
            defer reset.deinit();
            try std.testing.expectEqualStrings("old", (try reset.resolve("app.mode")).value.string);
            owner.baseline = new_login.entries;
            var future = try View.capture(a, owner, scope, &.{});
            defer future.deinit();
            try std.testing.expectEqualStrings("next", (try future.resolve("app.mode")).value.string);
            owner.baseline = &.{};
            var predates_definition = try View.capture(a, owner, scope, &.{});
            defer predates_definition.deinit();
            try std.testing.expectEqualStrings("base", (try predates_definition.resolve("app.mode")).value.string);
            owner.baseline = null;
            var unpinned = try View.capture(a, owner, scope, &.{});
            defer unpinned.deinit();
            try std.testing.expectEqualStrings("next", (try unpinned.resolve("app.mode")).value.string);
            owner.baseline = new_login.entries;
            fake.definition.identity.generation += 1;
            if (View.capture(a, owner, scope, &.{})) |unexpected| {
                var owned = unexpected;
                owned.deinit();
                return error.ExpectedChangedSettingIdentity;
            } else |err| {
                if (err == error.OutOfMemory) return err;
                try std.testing.expectEqual(error.SettingCatalogChanged, err);
            }
        }
    };
    try Check.run(std.testing.allocator);
    try std.testing.checkAllAllocationFailures(std.testing.allocator, Check.run, .{});
}

/// Owned login-time defaults. Explicit session SET entries are separate so
/// RESET/RESET ALL can reveal this same snapshot after ALTER ROLE commits.
pub const Baseline = struct {
    arena: std.heap.ArenaAllocator,
    entries: []const OverlayEntry,

    pub fn init(backing: std.mem.Allocator, raw: RawSnapshot) !Baseline {
        if (raw.definitions.len > 1024 or raw.epoch == 0) return error.InvalidSettingCatalogSnapshot;
        var arena = std.heap.ArenaAllocator.init(backing);
        errdefer arena.deinit();
        const a = arena.allocator();
        const entries = try a.alloc(OverlayEntry, raw.definitions.len);
        var ids: std.AutoHashMapUnmanaged(u64, void) = .empty;
        var names: std.StringHashMapUnmanaged(void) = .empty;
        for (raw.definitions, entries) |definition, *entry| {
            if (definition.identity.id == native_sync_identity.id or std.ascii.eqlIgnoreCase(definition.name, native_sync_name)) return error.InvalidSettingCatalogSnapshot;
            try validateDefinition(definition);
            const folded = try std.ascii.allocLowerString(a, definition.name);
            if (ids.contains(definition.identity.id) or names.contains(folded)) return error.InvalidSettingCatalogSnapshot;
            try ids.put(a, definition.identity.id, {});
            try names.put(a, folded, {});
            entry.* = .{ .identity = definition.identity, .value = try copyValue(a, definition.role_default orelse definition.database_default orelse definition.default) };
        }
        return .{ .arena = arena, .entries = entries };
    }

    pub fn deinit(self: *Baseline) void {
        self.arena.deinit();
        self.* = undefined;
    }
};

const Entries = struct {
    items: std.ArrayList(OverlayEntry) = .empty,

    const PreparedPut = struct {
        index: ?usize,
        value: Value,

        pub fn deinit(self: *PreparedPut, alloc: std.mem.Allocator) void {
            if (self.value == .string) alloc.free(self.value.string);
        }
    };

    pub fn deinit(self: *Entries, alloc: std.mem.Allocator) void {
        for (self.items.items) |entry| if (entry.value == .string) alloc.free(entry.value.string);
        self.items.deinit(alloc);
        self.* = .{};
    }

    fn clone(self: Entries, alloc: std.mem.Allocator) !Entries {
        var result: Entries = .{};
        errdefer result.deinit(alloc);
        for (self.items.items) |entry| try result.put(alloc, entry);
        return result;
    }

    fn put(self: *Entries, alloc: std.mem.Allocator, entry: OverlayEntry) !void {
        var prepared = try self.preparePut(alloc, entry);
        errdefer prepared.deinit(alloc);
        self.applyPut(alloc, entry.identity, &prepared);
    }

    /// Reserve all memory before changing either transactional overlay. A
    /// transaction's active and commit-time values must advance together.
    fn preparePut(self: *Entries, alloc: std.mem.Allocator, entry: OverlayEntry) !PreparedPut {
        var index: ?usize = null;
        for (self.items.items, 0..) |old, i| if (old.identity.id == entry.identity.id) {
            index = i;
            break;
        };
        if (index == null) {
            if (self.items.items.len >= 1024) return error.SettingLimitExceeded;
            try self.items.ensureUnusedCapacity(alloc, 1);
        }
        return .{ .index = index, .value = try copyValue(alloc, entry.value) };
    }

    fn applyPut(self: *Entries, alloc: std.mem.Allocator, identity: Identity, prepared: *PreparedPut) void {
        const entry: OverlayEntry = .{ .identity = identity, .value = prepared.value };
        if (prepared.index) |index| {
            if (self.items.items[index].value == .string) alloc.free(self.items.items[index].value.string);
            self.items.items[index] = entry;
        } else self.items.appendAssumeCapacity(entry);
        prepared.* = undefined;
    }

    fn remove(self: *Entries, alloc: std.mem.Allocator, id: u64) void {
        for (self.items.items, 0..) |entry, i| if (entry.identity.id == id) {
            if (entry.value == .string) alloc.free(entry.value.string);
            _ = self.items.swapRemove(i);
            return;
        };
    }
};

/// Connection-owned overlay. The catalog remains authoritative: every write
/// reloads and validates the current definition identity and writable policy.
/// Savepoint snapshots are deep-owned and can be restored without retaining
/// a statement allocator or an old catalog view.
pub const OverlayState = struct {
    alloc: std.mem.Allocator,
    session: Entries = .{},
    active: Entries = .{},
    committed: Entries = .{},
    before: Entries = .{},
    in_transaction: bool = false,

    pub const Savepoint = struct {
        active: Entries,
        committed: Entries,
        pub fn deinit(self: *Savepoint, alloc: std.mem.Allocator) void {
            self.active.deinit(alloc);
            self.committed.deinit(alloc);
        }
    };

    pub fn init(alloc: std.mem.Allocator) OverlayState {
        return .{ .alloc = alloc };
    }
    pub fn deinit(self: *OverlayState) void {
        self.session.deinit(self.alloc);
        self.active.deinit(self.alloc);
        self.committed.deinit(self.alloc);
        self.before.deinit(self.alloc);
    }
    pub fn values(self: *const OverlayState) []const OverlayEntry {
        return if (self.in_transaction) self.active.items.items else self.session.items.items;
    }
    pub fn begin(self: *OverlayState) !void {
        if (self.in_transaction) return error.ActiveSqlTransaction;
        var before = try self.session.clone(self.alloc);
        errdefer before.deinit(self.alloc);
        var active = try self.session.clone(self.alloc);
        errdefer active.deinit(self.alloc);
        const committed = try self.session.clone(self.alloc);
        self.before = before;
        self.active = active;
        self.committed = committed;
        self.in_transaction = true;
    }
    pub fn finish(self: *OverlayState, commit: bool) void {
        if (!self.in_transaction) return;
        self.session.deinit(self.alloc);
        self.session = if (commit) self.committed else self.before;
        if (commit) self.before.deinit(self.alloc) else self.committed.deinit(self.alloc);
        self.active.deinit(self.alloc);
        self.before = .{};
        self.committed = .{};
        self.in_transaction = false;
    }
    pub fn savepoint(self: *const OverlayState) !Savepoint {
        if (!self.in_transaction) return error.NoActiveSqlTransaction;
        var active = try self.active.clone(self.alloc);
        errdefer active.deinit(self.alloc);
        return .{ .active = active, .committed = try self.committed.clone(self.alloc) };
    }
    pub fn rollbackTo(self: *OverlayState, point: Savepoint) !void {
        if (!self.in_transaction) return error.NoActiveSqlTransaction;
        var active = try point.active.clone(self.alloc);
        errdefer active.deinit(self.alloc);
        const committed = try point.committed.clone(self.alloc);
        self.active.deinit(self.alloc);
        self.committed.deinit(self.alloc);
        self.active = active;
        self.committed = committed;
    }
    pub fn resetAll(self: *OverlayState) void {
        if (self.in_transaction) {
            self.active.deinit(self.alloc);
            self.committed.deinit(self.alloc);
        } else self.session.deinit(self.alloc);
    }
    pub fn set(self: *OverlayState, owner: Owner, scope: Scope, name: []const u8, raw: []const u8, local: bool) !void {
        var view = try View.capture(self.alloc, owner, scope, self.values());
        defer view.deinit();
        const definition = try view.writable(name);
        const value = try normalizeDefinedValue(definition, try parseValue(definition.kind, raw));
        if (local and !self.in_transaction) return;
        const entry: OverlayEntry = .{ .identity = definition.identity, .value = value };
        if (self.in_transaction) {
            var active = try self.active.preparePut(self.alloc, entry);
            errdefer active.deinit(self.alloc);
            if (local) {
                self.active.applyPut(self.alloc, entry.identity, &active);
            } else {
                var committed = try self.committed.preparePut(self.alloc, entry);
                errdefer committed.deinit(self.alloc);
                self.active.applyPut(self.alloc, entry.identity, &active);
                self.committed.applyPut(self.alloc, entry.identity, &committed);
            }
        } else try self.session.put(self.alloc, entry);
    }
    pub fn reset(self: *OverlayState, owner: Owner, scope: Scope, name: []const u8) !void {
        var view = try View.capture(self.alloc, owner, scope, self.values());
        defer view.deinit();
        const definition = try view.writable(name);
        if (self.in_transaction) {
            self.active.remove(self.alloc, definition.identity.id);
            self.committed.remove(self.alloc, definition.identity.id);
        } else self.session.remove(self.alloc, definition.identity.id);
    }

    pub fn resetLocal(self: *OverlayState, owner: Owner, scope: Scope, name: []const u8) !void {
        var view = try View.capture(self.alloc, owner, scope, self.values());
        defer view.deinit();
        const definition = try view.writable(name);
        if (!self.in_transaction) return;
        self.active.remove(self.alloc, definition.identity.id);
    }
};

pub const parseValue = durable.parseValue;

/// Deep-owned immutable input to binding and evaluation. Keep one View alive
/// through all bound programs and remote read requests for the statement.
pub const PgColumnInfo = struct {
    relation: u32,
    ordinal: u16,
    namespace: []const u8,
    table: []const u8,
    column: []const u8,
    sequence: ?[]const u8,
    description: ?[]const u8,
};

pub fn quotePgIdentifier(a: std.mem.Allocator, name: []const u8) ![]const u8 {
    const token = @import("sql_parser").token;
    const bare = name.len > 0 and (std.ascii.isLower(name[0]) or name[0] == '_') and for (name) |c| {
        if (!std.ascii.isLower(c) and !std.ascii.isDigit(c) and c != '_') break false;
    } else true;
    if (bare and (if (token.keywordFromIdentifier(name)) |k| token.keywordClass(k) == .unreserved else true)) return name;
    const escaped = try std.mem.replaceOwned(u8, a, name, "\"", "\"\"");
    defer a.free(escaped);
    return std.fmt.allocPrint(a, "\"{s}\"", .{escaped});
}

pub const View = struct {
    arena: std.heap.ArenaAllocator,
    scope: Scope,
    /// SQL expression identity is not the credential-scoped settings/session
    /// owner (API keys retain their own durable session identity).
    sql_user: ?[]const u8 = null,
    /// Set exclusively from a verified storage proof. Never a SET value.
    policy_tenant: ?[]const u8 = null,
    epoch: u64,
    definitions: []const Definition,
    values: []const Value,
    by_id: std.AutoHashMapUnmanaged(u64, usize),
    by_name: std.StringHashMapUnmanaged(usize),
    namespace_usage: std.StringHashMapUnmanaged(void) = .empty,
    column_comments: std.AutoHashMapUnmanaged(u64, []const u8) = .empty,
    sequence_columns: std.AutoHashMapUnmanaged(u32, std.StringHashMapUnmanaged(?[]const u8)) = .empty,
    known_relations: std.StringHashMapUnmanaged(u32) = .empty,
    schema_search_path: ?[]const []const u8 = null,
    snapshot_lsn: ?u64 = null,
    transaction_xid: ?u64 = null,

    pub fn pinPolicyTenant(self: *View, tenant: ?[]const u8) !void {
        self.policy_tenant = if (tenant) |value| try self.arena.allocator().dupe(u8, value) else null;
    }

    pub fn pinSqlUser(self: *View, name: ?[]const u8) !void {
        self.sql_user = if (name) |value| try self.arena.allocator().dupe(u8, value) else null;
    }

    pub fn capture(backing: std.mem.Allocator, owner: Owner, scope: Scope, overlay: []const OverlayEntry) !View {
        var arena = std.heap.ArenaAllocator.init(backing);
        errdefer arena.deinit();
        const alloc = arena.allocator();
        const raw = try owner.load(owner.ptr, alloc, scope);
        if (raw.definitions.len > 1024) return error.SettingLimitExceeded;
        if (!raw.scope.matchesRequest(scope) or raw.epoch == 0)
            return error.InvalidSettingCatalogSnapshot;
        if (overlay.len > 1024) return error.SettingLimitExceeded;
        // Append the immutable control while building the owned view. A
        // separate augmented raw array would copy the entire catalog twice.
        const count = raw.definitions.len + 1;
        const definitions = try alloc.alloc(Definition, count);
        const values = try alloc.alloc(Value, count);
        var by_id: std.AutoHashMapUnmanaged(u64, usize) = .empty;
        var by_name: std.StringHashMapUnmanaged(usize) = .empty;
        try by_id.ensureTotalCapacity(alloc, @intCast(count));
        try by_name.ensureTotalCapacity(alloc, @intCast(count));
        for (0..count) |i| {
            const source = if (i == raw.definitions.len) native_sync_definition else raw.definitions[i];
            if (i != raw.definitions.len and (source.identity.id == native_sync_identity.id or std.ascii.eqlIgnoreCase(source.name, native_sync_name))) return error.InvalidSettingCatalogSnapshot;
            try validateDefinition(source);
            const folded_name = try std.ascii.allocLowerString(alloc, source.name);
            if (by_id.contains(source.identity.id) or by_name.contains(folded_name)) return error.InvalidSettingCatalogSnapshot;
            by_id.putAssumeCapacity(source.identity.id, i);
            by_name.putAssumeCapacity(folded_name, i);
            definitions[i] = source;
            definitions[i].name = try alloc.dupe(u8, source.name);
            definitions[i].default = try copyValue(alloc, source.default);
            definitions[i].database_default = if (source.database_default) |v| try copyValue(alloc, v) else null;
            definitions[i].role_default = if (source.role_default) |v| try copyValue(alloc, v) else null;
            // Defaults published after a pinned login are not live overlays.
            // A newly registered setting uses its declared base until SET.
            const effective = if (owner.baseline != null) source.default else source.role_default orelse source.database_default orelse source.default;
            values[i] = try copyValue(alloc, effective);
        }
        if (owner.baseline) |baseline| {
            if (baseline.len > 1024) return error.SettingLimitExceeded;
            const seen_baseline = try alloc.alloc(bool, definitions.len);
            @memset(seen_baseline, false);
            for (baseline) |entry| {
                const index = by_id.get(entry.identity.id) orelse return error.SettingCatalogChanged;
                if (seen_baseline[index]) return error.InvalidSettingOverlay;
                seen_baseline[index] = true;
                if (!std.meta.eql(definitions[index].identity, entry.identity)) return error.SettingCatalogChanged;
                const value = try normalizeDefinedValue(definitions[index], entry.value);
                values[index] = try copyValue(alloc, value);
            }
        }
        const seen_overlay = try alloc.alloc(bool, definitions.len);
        @memset(seen_overlay, false);
        for (overlay) |entry| {
            const index = by_id.get(entry.identity.id) orelse return error.SettingCatalogChanged;
            if (seen_overlay[index]) return error.InvalidSettingOverlay;
            seen_overlay[index] = true;
            const def = definitions[index];
            if (def.identity.generation != entry.identity.generation) return error.SettingCatalogChanged;
            if (!def.session_writable or def.policy_sensitive) return error.SettingWriteForbidden;
            const value = try normalizeDefinedValue(def, entry.value);
            values[index] = try copyValue(alloc, value);
        }
        const owned_scope: Scope = .{
            .principal = try alloc.dupe(u8, scope.principal),
            .database = try alloc.dupe(u8, scope.database),
            .role_principal = if (scope.role_principal) |role| try alloc.dupe(u8, role) else null,
        };
        return .{ .arena = arena, .scope = owned_scope, .epoch = raw.epoch, .definitions = definitions, .values = values, .by_id = by_id, .by_name = by_name };
    }

    pub fn capturePgCatalog(self: *View, namespaces: []const []const u8, columns: []const PgColumnInfo) !void {
        const a = self.arena.allocator();
        for (namespaces) |name| try self.namespace_usage.put(a, try a.dupe(u8, name), {});
        for (columns) |column| {
            if (column.description) |description| try self.column_comments.put(a, (@as(u64, column.relation) << 32) | column.ordinal, try a.dupe(u8, description));
            const relation = try self.sequence_columns.getOrPut(a, column.relation);
            if (!relation.found_existing) {
                relation.value_ptr.* = .empty;
                const qualified = try std.fmt.allocPrint(a, "{s}.{s}", .{ try quotePgIdentifier(a, column.namespace), try quotePgIdentifier(a, column.table) });
                try self.known_relations.put(a, qualified, column.relation);
            }
            const sequence = if (column.sequence) |name| try a.dupe(u8, name) else null;
            try relation.value_ptr.put(a, try a.dupe(u8, column.column), sequence);
        }
    }

    pub fn serialSequence(self: View, a: std.mem.Allocator, relation: []const u8, column: []const u8) !?[]const u8 {
        // The qualified output of quote_ident is the normal catalog join path.
        if (self.known_relations.get(relation)) |oid| return self.sequence_columns.get(oid).?.get(column) orelse error.UnknownColumn;
        const lexer = @import("sql_parser").lexer;
        var tokens = try lexer.tokenizeAlloc(a, relation);
        defer lexer.freeTokens(a, &tokens);
        const parts = tokens.items;
        if ((parts.len != 1 and parts.len != 3) or parts[0].kind != .identifier or
            (parts.len == 3 and (parts[1].kind != .dot or parts[2].kind != .identifier))) return error.InvalidSqlParameters;
        const last = parts[parts.len - 1];
        const table = if (last.owned) last.text else try std.ascii.allocLowerString(a, last.text);
        const namespaces = if (parts.len == 3) &[_][]const u8{if (parts[0].owned) parts[0].text else try std.ascii.allocLowerString(a, parts[0].text)} else self.schema_search_path orelse return error.SettingCatalogUnavailable;
        for (namespaces) |namespace| {
            const name = try std.fmt.allocPrint(a, "{s}.{s}", .{ try quotePgIdentifier(a, namespace), try quotePgIdentifier(a, table) });
            if (self.known_relations.get(name)) |oid| return self.sequence_columns.get(oid).?.get(column) orelse error.UnknownColumn;
        }
        return error.TableNotFound;
    }

    pub fn setSchemaSearchPath(self: *View, names: []const []const u8) !void {
        const alloc = self.arena.allocator();
        const owned = try alloc.alloc([]const u8, names.len);
        for (owned, names) |*out, name| out.* = try alloc.dupe(u8, name);
        self.schema_search_path = owned;
    }

    pub fn deinit(self: *View) void {
        self.arena.deinit();
        self.* = undefined;
    }

    pub fn resolve(self: View, name: []const u8) !struct { identity: Identity, value: Value } {
        const index = self.nameIndex(name) orelse return error.UnknownSetting;
        return .{ .identity = self.definitions[index].identity, .value = self.values[index] };
    }

    pub fn writable(self: View, name: []const u8) !Definition {
        const declaration = try self.definition(name);
        if (!declaration.session_writable or declaration.policy_sensitive) return error.SettingWriteForbidden;
        return declaration;
    }

    pub fn definition(self: View, name: []const u8) !Definition {
        const index = self.nameIndex(name) orelse return error.UnknownSetting;
        return self.definitions[index];
    }

    /// Prepared plans retain identity and generation; execution supplies the
    /// newly captured value only if the definition is still the same one.
    pub fn resolveDependency(self: View, identity: Identity) !Value {
        const index = self.by_id.get(identity.id) orelse return error.SettingCatalogChanged;
        if (self.definitions[index].identity.generation != identity.generation) return error.SettingCatalogChanged;
        return self.values[index];
    }

    /// Scratch-arena rendering for SQL current_setting. Text values remain
    /// borrowed; numeric representations belong to the supplied allocator.
    pub fn renderDependencyLeaky(self: View, a: std.mem.Allocator, identity: Identity) ![]const u8 {
        const value = try self.resolveDependency(identity);
        const index = self.by_id.get(identity.id) orelse return error.SettingCatalogChanged;
        return switch (value) {
            .string => |bytes| bytes,
            .boolean => |boolean| if (boolean) "true" else "false",
            .integer => |number| blk: {
                if (std.ascii.eqlIgnoreCase(self.definitions[index].name, "statement_timeout")) {
                    if (number < 0 or number > std.math.maxInt(i32)) return error.InvalidSettingValue;
                    if (number == 0) break :blk "0";
                    const Unit = struct { milliseconds: i64, suffix: []const u8 };
                    for ([_]Unit{
                        .{ .milliseconds = 86_400_000, .suffix = "d" },
                        .{ .milliseconds = 3_600_000, .suffix = "h" },
                        .{ .milliseconds = 60_000, .suffix = "min" },
                        .{ .milliseconds = 1_000, .suffix = "s" },
                        .{ .milliseconds = 1, .suffix = "ms" },
                    }) |unit| if (@rem(number, unit.milliseconds) == 0) break :blk try std.fmt.allocPrint(a, "{d}{s}", .{ @divTrunc(number, unit.milliseconds), unit.suffix });
                    unreachable;
                }
                break :blk try std.fmt.allocPrint(a, "{d}", .{number});
            },
        };
    }

    fn nameIndex(self: View, name: []const u8) ?usize {
        if (name.len == 0 or name.len > 128) return null;
        var folded: [128]u8 = undefined;
        for (name, 0..) |ch, i| folded[i] = std.ascii.toLower(ch);
        return self.by_name.get(folded[0..name.len]);
    }
};

fn validateDefinition(definition: Definition) !void {
    if (definition.role_overrides.len != 0) return error.InvalidSettingCatalogSnapshot;
    if (definition.identity.id == 0 or definition.identity.generation == 0 or
        definition.name.len == 0 or definition.name.len > 128 or
        (definition.policy_sensitive and definition.session_writable))
        return error.InvalidSettingCatalogSnapshot;
    for (definition.name) |ch| if (!std.ascii.isAlphanumeric(ch) and ch != '_' and ch != '.') return error.InvalidSettingCatalogSnapshot;
    try validateValue(definition.kind, definition.default);
    if (definition.database_default) |v| try validateValue(definition.kind, v);
    if (definition.role_default) |v| try validateValue(definition.kind, v);
}

fn validateValue(kind: Kind, value: Value) !void {
    if (std.meta.activeTag(value) != kind) return error.InvalidSettingValue;
    if (value == .string) {
        if (value.string.len > 4096 or !std.unicode.utf8ValidateSlice(value.string)) return error.InvalidSettingValue;
    }
}

fn copyValue(alloc: std.mem.Allocator, value: Value) !Value {
    return switch (value) {
        .boolean => |v| .{ .boolean = v },
        .integer => |v| .{ .integer = v },
        .string => |v| .{ .string = try alloc.dupe(u8, v) },
    };
}

test "setting view owns scope allocations made after snapshot capture" {
    const Fixture = struct {
        fn load(_: *anyopaque, _: std.mem.Allocator, scope: Scope) !RawSnapshot {
            return .{ .scope = scope, .epoch = 1, .definitions = &.{} };
        }
    };
    var marker: u8 = 0;
    const principal = try std.testing.allocator.alloc(u8, 8192);
    defer std.testing.allocator.free(principal);
    @memset(principal, 'a');
    const database = try std.testing.allocator.alloc(u8, 8192);
    defer std.testing.allocator.free(database);
    @memset(database, 'b');
    var view = try View.capture(std.testing.allocator, .{ .ptr = &marker, .load = Fixture.load }, .{ .principal = principal, .database = database }, &.{});
    defer view.deinit();
    try std.testing.expectEqualStrings(principal, view.scope.principal);
    try std.testing.expectEqualStrings(database, view.scope.database);
}

test "setting view pins defaults and values while rejecting client policy escalation" {
    const Fake = struct {
        definitions: []const Definition,
        epoch: u64 = 7,
        fn load(ptr: *anyopaque, _: std.mem.Allocator, scope: Scope) !RawSnapshot {
            const self: *@This() = @ptrCast(@alignCast(ptr));
            return .{ .scope = scope, .epoch = self.epoch, .definitions = self.definitions };
        }
        fn owner(self: *@This()) Owner {
            return .{ .ptr = self, .load = load };
        }
    };
    var tenant = [_]u8{ 'a', 'l', 'p', 'h', 'a' };
    var fake: Fake = .{ .definitions = &.{
        .{ .identity = .{ .id = 1, .generation = 3 }, .name = "app.tenant", .kind = .string, .policy_sensitive = true, .default = .{ .string = "none" }, .database_default = .{ .string = "db" }, .role_default = .{ .string = &tenant } },
        .{ .identity = .{ .id = 2, .generation = 1 }, .name = "app.color", .kind = .string, .session_writable = true, .default = .{ .string = "blue" } },
    } };
    const scope: Scope = .{ .principal = "alice", .database = "main" };
    var view = try View.capture(std.testing.allocator, fake.owner(), scope, &.{.{ .identity = .{ .id = 2, .generation = 1 }, .value = .{ .string = "green" } }});
    defer view.deinit();
    tenant[0] = 'x';
    try std.testing.expectEqualStrings("alpha", (try view.resolve("app.tenant")).value.string);
    try std.testing.expectEqualStrings("green", (try view.resolve("APP.COLOR")).value.string);
    try std.testing.expectError(error.SettingWriteForbidden, View.capture(std.testing.allocator, fake.owner(), scope, &.{.{ .identity = .{ .id = 1, .generation = 3 }, .value = .{ .string = "other" } }}));
    try std.testing.expectError(error.SettingCatalogChanged, view.resolveDependency(.{ .id = 2, .generation = 2 }));
    try std.testing.expectError(error.SettingCatalogChanged, View.capture(std.testing.allocator, fake.owner(), scope, &.{.{ .identity = .{ .id = 2, .generation = 2 }, .value = .{ .string = "green" } }}));
    fake.epoch = 8;
    try std.testing.expectEqual(@as(u64, 7), view.epoch);
}

test "setting view rejects malformed owner snapshots and duplicate overlays" {
    const Fake = struct {
        raw: RawSnapshot,
        fn load(ptr: *anyopaque, _: std.mem.Allocator, _: Scope) !RawSnapshot {
            return (@as(*@This(), @ptrCast(@alignCast(ptr)))).raw;
        }
        fn owner(self: *@This()) Owner {
            return .{ .ptr = self, .load = load };
        }
    };
    const scope: Scope = .{ .principal = "alice", .database = "main" };
    const definition: Definition = .{ .identity = .{ .id = 1, .generation = 1 }, .name = "app.note", .kind = .string, .session_writable = true, .default = .{ .string = "" } };
    var fake: Fake = .{ .raw = .{ .scope = scope, .epoch = 1, .definitions = &.{definition} } };
    const entry: OverlayEntry = .{ .identity = definition.identity, .value = .{ .string = "ok" } };
    try std.testing.expectError(error.InvalidSettingOverlay, View.capture(std.testing.allocator, fake.owner(), scope, &.{ entry, entry }));
    fake.raw.scope.principal = "mallory";
    try std.testing.expectError(error.InvalidSettingCatalogSnapshot, View.capture(std.testing.allocator, fake.owner(), scope, &.{}));
    fake.raw.scope = scope;
    fake.raw.definitions = &.{ definition, definition };
    try std.testing.expectError(error.InvalidSettingCatalogSnapshot, View.capture(std.testing.allocator, fake.owner(), scope, &.{}));
}

test "typed setting overlays roll back local and savepoint changes and fence generations" {
    const Fixture = struct {
        generation: u64 = 1,
        fn load(ptr: *anyopaque, alloc: std.mem.Allocator, scope: Scope) !RawSnapshot {
            const self: *@This() = @ptrCast(@alignCast(ptr));
            const definitions = try alloc.alloc(Definition, 3);
            definitions[0] = .{ .identity = .{ .id = 1, .generation = self.generation }, .name = "app.limit", .kind = .integer, .session_writable = true, .default = .{ .integer = 3 } };
            definitions[1] = .{ .identity = .{ .id = 2, .generation = 1 }, .name = "app.enabled", .kind = .boolean, .session_writable = true, .default = .{ .boolean = false } };
            definitions[2] = .{ .identity = .{ .id = 3, .generation = 1 }, .name = "app.tenant", .kind = .string, .policy_sensitive = true, .default = .{ .string = "owner" } };
            return .{ .scope = scope, .epoch = self.generation, .definitions = definitions };
        }
    };
    var fixture: Fixture = .{};
    const scope: Scope = .{ .principal = "alice", .database = "main" };
    const owner: Owner = .{ .ptr = &fixture, .load = Fixture.load };
    var state = OverlayState.init(std.testing.allocator);
    defer state.deinit();
    try state.set(owner, scope, "app.limit", "5", false);
    try std.testing.expectEqual(@as(i64, 5), state.values()[0].value.integer);
    try state.begin();
    try state.set(owner, scope, "app.limit", "7", true);
    var point = try state.savepoint();
    defer point.deinit(std.testing.allocator);
    try state.set(owner, scope, "app.limit", "9", false);
    try state.rollbackTo(point);
    try std.testing.expectEqual(@as(i64, 7), state.values()[0].value.integer);
    state.finish(true);
    try std.testing.expectEqual(@as(i64, 5), state.values()[0].value.integer);
    try state.begin();
    try state.set(owner, scope, "app.enabled", "on", false);
    state.finish(false);
    try std.testing.expectEqual(@as(usize, 1), state.values().len);
    try std.testing.expectError(error.SettingWriteForbidden, state.set(owner, scope, "app.tenant", "other", false));
    try std.testing.expectError(error.InvalidSettingValue, state.set(owner, scope, "app.limit", "invalid", false));
    fixture.generation = 2;
    try std.testing.expectError(error.SettingCatalogChanged, state.set(owner, scope, "app.limit", "6", false));
    state.resetAll();
    var view = try View.capture(std.testing.allocator, owner, scope, state.values());
    defer view.deinit();
    try std.testing.expectEqual(@as(i64, 3), (try view.resolve("app.limit")).value.integer);
    try state.set(owner, scope, "app.limit", "8", false);
    // A new pgwire connection starts with the durable catalog defaults, not
    // another connection's process-local overlay. It cannot resume SET LOCAL.
    var reconnected = OverlayState.init(std.testing.allocator);
    defer reconnected.deinit();
    var after_reconnect = try View.capture(std.testing.allocator, owner, scope, reconnected.values());
    defer after_reconnect.deinit();
    try std.testing.expectEqual(@as(i64, 3), (try after_reconnect.resolve("app.limit")).value.integer);
    try std.testing.expectEqual(@as(i64, 8), state.values()[0].value.integer);
}

test "SET LOCAL DEFAULT restores catalog value only until transaction end" {
    const Fixture = struct {
        const definition: Definition = .{ .identity = .{ .id = 1, .generation = 1 }, .name = "app.limit", .kind = .integer, .session_writable = true, .default = .{ .integer = 3 } };
        fn load(_: *anyopaque, _: std.mem.Allocator, scope: Scope) !RawSnapshot {
            return .{ .scope = scope, .epoch = 1, .definitions = &.{definition} };
        }
    };
    var marker: u8 = 0;
    const owner: Owner = .{ .ptr = &marker, .load = Fixture.load };
    const scope: Scope = .{ .principal = "alice", .database = "main" };
    var state = OverlayState.init(std.testing.allocator);
    defer state.deinit();
    try state.set(owner, scope, "app.limit", "5", false);
    try state.resetLocal(owner, scope, "app.limit");
    try state.begin();
    var point = try state.savepoint();
    defer point.deinit(std.testing.allocator);
    try state.resetLocal(owner, scope, "app.limit");
    var during = try View.capture(std.testing.allocator, owner, scope, state.values());
    defer during.deinit();
    try std.testing.expectEqual(@as(i64, 3), (try during.resolve("app.limit")).value.integer);
    try state.rollbackTo(point);
    try std.testing.expectEqual(@as(i64, 5), state.values()[0].value.integer);
    try state.resetLocal(owner, scope, "app.limit");
    state.finish(true);
    try std.testing.expectEqual(@as(i64, 5), state.values()[0].value.integer);
}

test "transactional setting updates stay atomic under allocation failure" {
    const Case = struct {
        const scope: Scope = .{ .principal = "alice", .database = "main" };
        const definition: Definition = .{
            .identity = .{ .id = 1, .generation = 1 },
            .name = "app.note",
            .kind = .string,
            .session_writable = true,
            .default = .{ .string = "" },
        };

        fn load(_: *anyopaque, _: std.mem.Allocator, input_scope: Scope) !RawSnapshot {
            return .{ .scope = input_scope, .epoch = 1, .definitions = &.{definition} };
        }

        fn run(alloc: std.mem.Allocator) !void {
            var marker: u8 = 0;
            const owner: Owner = .{ .ptr = &marker, .load = load };
            var state = OverlayState.init(alloc);
            defer state.deinit();
            try state.set(owner, scope, "app.note", "before", false);
            try state.begin();
            state.set(owner, scope, "app.note", "after", false) catch |err| {
                try std.testing.expectEqualStrings("before", state.active.items.items[0].value.string);
                try std.testing.expectEqualStrings("before", state.committed.items.items[0].value.string);
                return err;
            };
            try std.testing.expectEqualStrings("after", state.active.items.items[0].value.string);
            try std.testing.expectEqualStrings("after", state.committed.items.items[0].value.string);
        }
    };
    try std.testing.checkAllAllocationFailures(std.testing.allocator, Case.run, .{});
}

test "SQL current_setting evaluates from one authorized pinned view" {
    const catalog = @import("catalog.zig");
    const compiler = @import("compiler.zig");
    const describe = @import("describe.zig");
    const runtime = @import("runtime.zig");
    const Fake = struct {
        definition: Definition,
        unavailable: bool = false,
        fn load(ptr: *anyopaque, _: std.mem.Allocator, scope: Scope) !RawSnapshot {
            const self: *@This() = @ptrCast(@alignCast(ptr));
            if (self.unavailable) return error.SettingCatalogUnavailable;
            return .{ .scope = scope, .epoch = 11, .definitions = @as([*]const Definition, @ptrCast(&self.definition))[0..1] };
        }
        fn checkpoint(_: *anyopaque) !void {}
        fn resolve(_: *anyopaque, _: std.mem.Allocator, name: @import("ast.zig").Name, _: catalog.Action) !catalog.Table {
            return .{ .id = if (std.mem.eql(u8, name.table, "a")) 1 else 2, .physical_name = name.table, .schema_version = 1, .columns = &.{.{ .name = "id", .path = "id", .type = .integer, .nullable = false }} };
        }
    };
    var native: Fake = .{ .definition = .{ .identity = .{ .id = 9, .generation = 4 }, .name = "app.tenant", .kind = .string, .policy_sensitive = true, .default = .{ .string = "denied" }, .role_default = .{ .string = "alice-tenant" } } };
    const owner: Owner = .{ .ptr = &native, .load = Fake.load };
    var view = try View.capture(std.testing.allocator, owner, .{ .principal = "alice", .database = "main" }, &.{});
    defer view.deinit();
    var compiled = try compiler.compile(std.testing.allocator, "SELECT current_setting('app.tenant')", .{});
    defer compiled.deinit();
    const plain: catalog.Backend = .{ .ptr = &native, .vtable = &.{ .resolve = Fake.resolve, .scan = undefined, .mutate = undefined, .checkpoint = Fake.checkpoint } };
    try std.testing.expectError(error.SettingCatalogUnavailable, runtime.execute(std.testing.allocator, plain, &compiled, &.{}, .{}));
    var with_capture = plain;
    with_capture.setting_capture = .{ .owner = owner, .scope = .{ .principal = "alice", .database = "main" } };
    var description = try describe.describe(std.testing.allocator, with_capture, &compiled, &.{});
    defer description.deinit();
    try std.testing.expectEqualStrings("alice-tenant", (try description.binding.scalars.projections[0].?.evaluate(std.testing.allocator, &.{}, &.{}, .{})).value.string);
    var result = try runtime.execute(std.testing.allocator, with_capture, &compiled, &.{}, .{});
    defer result.deinit();
    try std.testing.expectEqualStrings("alice-tenant", result.output.rows[0][0].string);
    with_capture.setting_capture.?.namespace_usage = &.{"app"};
    with_capture.setting_capture.?.schema_search_path = &.{"app"};
    with_capture.setting_capture.?.pg_columns = &.{ .{ .relation = 17001, .ordinal = 1, .namespace = "app", .table = "Mixed.Table", .column = "id", .sequence = "app.sequence_1", .description = "key" }, .{ .relation = 17001, .ordinal = 2, .namespace = "app", .table = "Mixed.Table", .column = "other", .sequence = null, .description = null } };
    var metadata = try compiler.compile(std.testing.allocator,
        \\SELECT has_schema_privilege('app', 'USAGE'), has_schema_privilege('hidden', 'usage'),
        \\       pg_catalog.col_description(17001, 1), col_description(17001, 2),
        \\       pg_get_serial_sequence('app.' || quote_ident('Mixed.Table'), 'id'),
        \\       pg_get_serial_sequence('"Mixed.Table"', 'other')
    , .{});
    defer metadata.deinit();
    try std.testing.expect(metadata.uses_pg_column_info and metadata.uses_namespace_usage);
    var projected = try runtime.execute(std.testing.allocator, with_capture, &metadata, &.{}, .{});
    defer projected.deinit();
    const fields = projected.output.rows[0];
    try std.testing.expect(fields[0].bool and !fields[1].bool);
    try std.testing.expectEqualStrings("key", fields[2].string);
    try std.testing.expect(fields[3] == .null);
    try std.testing.expectEqualStrings("app.sequence_1", fields[4].string);
    try std.testing.expect(fields[5] == .null);
    var wal = try compiler.compile(std.testing.allocator, "SELECT CASE pg_is_in_recovery() WHEN 't' THEN pg_last_wal_receive_lsn() ELSE pg_catalog.pg_current_wal_lsn() END, pg_last_wal_receive_lsn() IS NULL", .{});
    defer wal.deinit();
    try std.testing.expect(wal.uses_snapshot_lsn);
    try std.testing.expectError(error.SqlSnapshotLsnUnavailable, runtime.execute(std.testing.allocator, with_capture, &wal, &.{}, .{}));
    with_capture.setting_capture.?.snapshot_lsn = 0x1_00000002;
    var wal_result = try runtime.execute(std.testing.allocator, with_capture, &wal, &.{}, .{});
    defer wal_result.deinit();
    try std.testing.expectEqualStrings("1/2", wal_result.output.rows[0][0].string);
    try std.testing.expect(wal_result.output.rows[0][1].bool);
    with_capture.setting_capture.?.snapshot_lsn = null;

    var xid = try compiler.compile(std.testing.allocator, "SELECT CASE pg_is_in_recovery() WHEN 't' THEN '0'::xid8 ELSE pg_current_xact_id() END, '18446744073709551615'::pg_catalog.xid8", .{});
    defer xid.deinit();
    try std.testing.expect(xid.uses_transaction_xid);
    try std.testing.expectError(error.NoActiveSqlTransaction, runtime.execute(std.testing.allocator, with_capture, &xid, &.{}, .{}));
    with_capture.setting_capture.?.transaction_xid = 9007199254740993;
    var xid_result = try runtime.execute(std.testing.allocator, with_capture, &xid, &.{}, .{});
    defer xid_result.deinit();
    try std.testing.expectEqualStrings("9007199254740993", xid_result.output.rows[0][0].string);
    try std.testing.expectEqualStrings("18446744073709551615", xid_result.output.rows[0][1].string);
    try std.testing.expectError(error.SqlNumericOutOfRange, compiler.compile(std.testing.allocator, "SELECT '18446744073709551616'::xid8", .{}));
    with_capture.setting_capture.?.transaction_xid = null;

    var schemas = try compiler.compile(std.testing.allocator, "SELECT (current_schemas(false))[1], (pg_catalog.current_schemas(true))[1], (current_schemas(true))[3], current_schemas(NULL) IS NULL", .{});
    defer schemas.deinit();
    try std.testing.expect(schemas.uses_current_schemas and schemas.uses_current_setting);
    with_capture.setting_capture.?.schema_search_path = &.{ "app", "public" };
    var schema_result = try runtime.execute(std.testing.allocator, with_capture, &schemas, &.{}, .{});
    defer schema_result.deinit();
    const cells = schema_result.output.rows[0];
    try std.testing.expectEqualStrings("app", cells[0].string);
    try std.testing.expectEqualStrings("pg_catalog", cells[1].string);
    try std.testing.expectEqualStrings("public", cells[2].string);
    try std.testing.expect(cells[3].bool);
    with_capture.setting_capture.?.schema_search_path = &.{ "app", "pg_catalog" };
    var explicit_result = try runtime.execute(std.testing.allocator, with_capture, &schemas, &.{}, .{});
    defer explicit_result.deinit();
    try std.testing.expectEqualStrings("app", explicit_result.output.rows[0][1].string);
    try std.testing.expect(explicit_result.output.rows[0][2] == .null);
    try std.testing.expectEqualStrings("pg_catalog", cells[1].string);

    var joined = try compiler.compile(std.testing.allocator, "SELECT a.id FROM a JOIN b ON a.id = b.id AND current_setting('app.tenant') = 'alice-tenant'", .{});
    defer joined.deinit();
    try std.testing.expectError(error.SettingCatalogUnavailable, describe.describe(std.testing.allocator, plain, &joined, &.{}));
    var joined_description = try describe.describe(std.testing.allocator, with_capture, &joined, &.{});
    defer joined_description.deinit();
    try std.testing.expect(joined_description.binding.relation != null);
    with_capture.setting_capture.?.overlay = &.{.{ .identity = native.definition.identity, .value = .{ .string = "other" } }};
    try std.testing.expectError(error.SettingWriteForbidden, runtime.execute(std.testing.allocator, with_capture, &compiled, &.{}, .{}));
    with_capture.setting_capture.?.overlay = &.{};
    with_capture.settings_view = &view;
    native.unavailable = true;
    try std.testing.expectError(error.SettingCatalogUnavailable, runtime.execute(std.testing.allocator, with_capture, &compiled, &.{}, .{}));
    try std.testing.expectError(error.SettingCatalogUnavailable, describe.describe(std.testing.allocator, with_capture, &compiled, &.{}));
    native.unavailable = false;
    with_capture.settings_view = null;
    native.definition.role_default = .{ .string = "changed" };
    try std.testing.expectEqualStrings("alice-tenant", result.output.rows[0][0].string);

    const scalar = @import("scalar.zig");
    var expression = try compiler.compileScalar(std.testing.allocator, "current_setting('app.tenant')", .{});
    defer expression.deinit();
    var program = try scalar.bindExpectedWithSettings(std.testing.allocator, expression.expression, &.{}, &.{}, null, .{}, &view);
    defer program.deinit();
    native.definition.identity.generation = 5;
    var newer = try View.capture(std.testing.allocator, owner, .{ .principal = "alice", .database = "main" }, &.{});
    defer newer.deinit();
    program.settings = &newer;
    try std.testing.expectError(error.SettingCatalogChanged, program.evaluate(std.testing.allocator, &.{}, &.{}, .{}));

    var dynamic = try compiler.compileScalar(std.testing.allocator, "current_setting($1)", .{});
    defer dynamic.deinit();
    try std.testing.expectError(error.UnsupportedSqlShape, scalar.bindExpectedWithSettings(std.testing.allocator, dynamic.expression, &.{}, &.{.string}, null, .{}, &view));
}

test "SQL native sync control shares overlays savepoints and immutable definition authority" {
    const Fixture = struct {
        scope: Scope = .{ .principal = "alice", .database = "main" },
        definitions: []const Definition = &.{},
        fn load(ptr: *anyopaque, _: std.mem.Allocator, scope: Scope) !RawSnapshot {
            const self: *@This() = @ptrCast(@alignCast(ptr));
            return .{ .scope = scope, .epoch = 1, .definitions = self.definitions };
        }
        fn expectCode(expected: anyerror, result: anytype) !void {
            if (result) |_| return error.TestExpectedError else |err| {
                if (err == error.OutOfMemory) return err;
                try std.testing.expectEqual(expected, err);
            }
        }
        fn run(a: std.mem.Allocator) !void {
            var fixture: @This() = .{};
            const owner: Owner = .{ .ptr = &fixture, .load = load };
            var state = OverlayState.init(a);
            defer state.deinit();
            var base = try View.capture(a, owner, fixture.scope, &.{});
            defer base.deinit();
            try std.testing.expectEqualStrings("write", (try base.resolve("ANTFLY.SYNC_LEVEL")).value.string);
            for (std.enums.values(sync_levels.SyncLevel)) |level| {
                const name = sync_levels.publicSyncLevelText(level);
                try state.set(owner, fixture.scope, native_sync_name, name, false);
                try std.testing.expectEqual(if (level == .propose) .write else level, try mutationSyncLevel(state.values()));
            }
            try state.set(owner, fixture.scope, native_sync_name, "FuLl_InDeX", false);
            for ([_][]const u8{ "aknn", "", "remote_write", "full-index", " write" }) |invalid| {
                try expectCode(error.InvalidSettingValue, state.set(owner, fixture.scope, native_sync_name, invalid, false));
                try std.testing.expectEqual(.full_index, try mutationSyncLevel(state.values()));
            }
            try state.set(owner, fixture.scope, native_sync_name, "propose", true);
            try std.testing.expectEqual(.full_index, try mutationSyncLevel(state.values()));
            try state.begin();
            try state.set(owner, fixture.scope, native_sync_name, "full_text", false);
            var point = try state.savepoint();
            defer point.deinit(a);
            try state.set(owner, fixture.scope, native_sync_name, "propose", true);
            try std.testing.expectEqual(.write, try mutationSyncLevel(state.values()));
            try state.rollbackTo(point);
            try std.testing.expectEqual(.full_text, try mutationSyncLevel(state.values()));
            try state.set(owner, fixture.scope, native_sync_name, "enrichments", true);
            state.finish(true);
            try std.testing.expectEqual(.full_text, try mutationSyncLevel(state.values()));
            try state.begin();
            try state.set(owner, fixture.scope, native_sync_name, "write", false);
            state.finish(false);
            try std.testing.expectEqual(.full_text, try mutationSyncLevel(state.values()));
            try state.reset(owner, fixture.scope, native_sync_name);
            try std.testing.expectEqual(.write, try mutationSyncLevel(state.values()));
            var forged = native_sync_definition;
            forged.identity.id -= 1;
            fixture.definitions = &.{forged};
            try expectCode(error.InvalidSettingCatalogSnapshot, View.capture(a, owner, fixture.scope, &.{}));
            forged = native_sync_definition;
            forged.name = "app.forged";
            fixture.definitions = &.{forged};
            try expectCode(error.InvalidSettingCatalogSnapshot, View.capture(a, owner, fixture.scope, &.{}));
            try expectCode(error.InvalidSettingOverlay, mutationSyncLevel(&.{.{ .identity = .{ .id = native_sync_identity.id, .generation = 2 }, .value = .{ .string = "write" } }}));
            try expectCode(error.InvalidSettingOverlay, mutationSyncLevel(&.{ .{ .identity = native_sync_identity, .value = .{ .string = "write" } }, .{ .identity = native_sync_identity, .value = .{ .string = "full_index" } } }));
        }
    };
    try Fixture.run(std.testing.allocator);
    try @import("antfly_platform").allocator.checkAllAllocationFailures(std.testing.allocator, Fixture.run, .{});
}

test "SQL database defaults owned views retain managed role authority and reject substituted snapshots" {
    const Fake = struct {
        substitute: bool = false,
        fn load(ptr: *anyopaque, _: std.mem.Allocator, scope: Scope) !RawSnapshot {
            const self: *@This() = @ptrCast(@alignCast(ptr));
            var returned = scope;
            if (self.substitute) returned.role_principal = "mallory";
            return .{ .scope = returned, .epoch = 3, .definitions = &.{} };
        }
    };
    var fake: Fake = .{};
    var name = "alice".*;
    const owner: Owner = .{ .ptr = &fake, .load = Fake.load, .role_principal = &name };
    const scope = owner.scopeFor("api-key:first", "main");
    try std.testing.expectEqualStrings("api-key:first", scope.principal);
    try std.testing.expectEqualStrings("alice", scope.role_principal.?);
    var view = try View.capture(std.testing.allocator, owner, scope, &.{});
    defer view.deinit();
    name[0] = 'x';
    try std.testing.expectEqualStrings("alice", view.scope.role_principal.?);
    try std.testing.expectEqualStrings("api-key:first", view.scope.principal);
    fake.substitute = true;
    try std.testing.expectError(error.InvalidSettingCatalogSnapshot, View.capture(std.testing.allocator, owner, scope, &.{}));
}
