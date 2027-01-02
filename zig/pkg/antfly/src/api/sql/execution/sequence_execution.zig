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

//! Sequence effects use the native catalog allocator and exact receipt
//! observation. Scalar callbacks only describe demands; all I/O is owned here.
const std = @import("std");
const record_reader = @import("antfly-json").records;
const local = @import("antfly_local_sources");
const effects = local.sql_sequence_effects;
const session = local.sql_sequence_session;
const domain = local.system_catalog_domain;
const sequences = @import("../../../system_catalog/sequence_catalog.zig");
const execution = @import("execution.zig");
const http = @import("antfly_source_root").antfly_sources.http_server;
const A = std.mem.Allocator;
const Live = struct { reference: effects.Reference, group: u64, definition: sequences.sequence.Definition, counter: sequences.sequence.State };

fn snapshot(root: *execution.Adapter, a: A, request: sequences.SnapshotRequest) !sequences.Snapshot {
    try root.context.ensureActive();
    if (!root.server.source.supports(.sql_sequences)) return error.SequenceProviderUnavailable;
    var context = root.context;
    context.setting_admin = true;
    const bytes = try root.server.source.systemCatalog(a, context, .{ .sql_sequence_snapshot = request });
    defer a.free(bytes);
    const result = try record_reader.parseFromSliceLeaky(sequences.Snapshot, a, bytes, .{ .allocate = .alloc_always });
    try result.validate(request);
    return result;
}
fn liveFrom(cut: sequences.Snapshot, entry: sequences.Snapshot.Entry) !Live {
    if (entry.value == .other) return error.SqlWrongObjectType;
    if (entry.value != .sequence) return error.SequenceNotFound;
    if (cut.metadata_group_id == 0) return error.InvalidSqlBackendResponse;
    return .{
        .reference = .{ .identity = .{ .incarnation = cut.incarnation, .id = entry.value.sequence.id }, .namespace_id = entry.namespace_id.?, .target = entry.target },
        .group = cut.metadata_group_id,
        .definition = try entry.value.sequence.definition(),
        .counter = entry.counter orelse return error.InvalidSqlBackendResponse,
    };
}
fn byIdentity(root: *execution.Adapter, a: A, identity: session.Identity) !Live {
    const request: sequences.SnapshotRequest = .{ .targets = &.{.{ .database = root.database, .namespace = root.namespace, .table = "_sequence_identity" }}, .sequence_ids = &.{identity.id}, .incarnation = identity.incarnation, .include_counters = true };
    const cut = try snapshot(root, a, request);
    return liveFrom(cut, cut.entries[0]);
}
fn capture(root: *execution.Adapter, a: A, name: []const u8, prepared: bool) !effects.Reference {
    const parsed = try local.sql_object_name.parse(a, name);
    const path = root.ddl_search_path;
    const unqualified = parsed.database == null and parsed.namespace == null and path != null;
    const count: usize = if (unqualified) path.?.len else 1;
    var targets: [@import("../../../pgwire/search_path.zig").Path.max_namespaces]domain.Target = undefined;
    var used: usize = 0;
    for (0..count) |ordinal| {
        const target: domain.Target = .{ .database = parsed.database orelse root.database, .namespace = if (unqualified) path.?.entries[ordinal].slice() else parsed.namespace orelse root.namespace, .table = parsed.table };
        try target.validate();
        if (!try @import("../catalog/catalog_auth.zig").namespaceUsage(root.identity.*, a, target)) continue;
        targets[used] = target;
        used += 1;
    }
    if (used == 0) return error.SequenceNotFound;
    var reference: ?effects.Reference = null;
    if (prepared) if (root.prepared_bindings) |bindings| {
        for (targets[0..used]) |target| {
            for (bindings) |binding| {
                if (binding.kind != .sequence or !std.mem.eql(u8, binding.database, target.database) or !std.mem.eql(u8, binding.namespace, target.namespace) or !std.mem.eql(u8, binding.name, target.table)) continue;
                reference = (try byIdentity(root, a, .{ .incarnation = binding.sequence_incarnation orelse return error.InvalidSqlBackendResponse, .id = binding.id })).reference;
                break;
            }
            if (reference != null) break;
        }
        if (reference == null) return error.CatalogGenerationChanged;
    };
    if (reference == null) {
        const cut = try snapshot(root, a, .{ .targets = targets[0..used] });
        for (cut.entries) |entry| {
            if (entry.value == .missing_database) return error.DatabaseNotFound;
            if (entry.value == .missing_namespace or entry.value == .absent) continue;
            if (entry.value != .sequence) return error.SqlWrongObjectType;
            reference = .{ .identity = .{ .incarnation = cut.incarnation, .id = entry.value.sequence.id }, .namespace_id = entry.namespace_id.?, .target = entry.target };
            break;
        }
    }
    const result = reference orelse return error.SequenceNotFound;
    if (root.collect_prepared_bindings) |bindings| try bindings.append(a, .{
        .kind = .sequence,
        .sequence_incarnation = result.identity.incarnation,
        .database = result.target.database,
        .namespace = result.target.namespace,
        .name = result.target.table,
        .physical_name = "",
        .id = result.identity.id,
        .schema_version = 0,
        .revision = 0,
    });
    return result;
}
pub fn bind(raw: *anyopaque, a: A, name: []const u8) !effects.Reference {
    return capture(@ptrCast(@alignCast(raw)), a, name, true);
}

// A sequence may be referenced by more than one default. Its counter is
// shared, but authority belongs to the exact destination attribute. Never
// select an implicit table privilege using only the sequence identity.
const ColumnKey = struct {
    identity: session.Identity,
    table_id: u64,
    column_id: u64,
    namespace_id: u64,
    generation: local.system_catalog_column_sequences.Generation,
};

// Only the grant projection survives preparation-owner teardown. Retaining a
// full table would keep row/schema/planner state alive just to check rights.
const ColumnAuthority = struct {
    id: u64,
    schema_version: u32,
    physical_name: []const u8,
    scope: local.sql_catalog.Table.Scope,
    access: local.system_catalog_privileges.Access,
    native_rights: u16,
    required: u16,

    fn table(self: @This()) local.sql_catalog.Table {
        return .{ .id = self.id, .schema_version = self.schema_version, .physical_name = self.physical_name, .columns = &.{}, .scope = self.scope, .sql_access = self.access, .sql_native_rights = self.native_rights, .sql_required_privileges = self.required };
    }
};

pub const Owner = struct {
    root: *execution.Adapter,
    arena: std.heap.ArenaAllocator,
    state: *session.State,
    state_allocator: A,
    temporary: session.State = .{},
    pooled: ?@import("sequence_cache.zig").Lease = null,
    connection_generation: ?u64 = null,
    connection_sequence_epoch: ?u64 = null,
    transaction: ?[16]u8 = null,
    read_only: bool = false,
    flushed: bool = false,
    live: std.AutoHashMapUnmanaged(session.Identity, Live) = .empty,
    names: std.StringHashMapUnmanaged(session.Identity) = .empty,
    columns: std.AutoHashMapUnmanaged(ColumnKey, struct {
        scope: local.system_catalog_column_sequences.Scope,
        name: []const u8,
        owner: sequences.sequence.OwnedBy,
        table: domain.Target,
        implicit: bool,
        // A compact statement-owned SQL grant cut; never a schema/plan cache.
        sql_authority: ?ColumnAuthority = null,
    }) = .empty,

    pub fn create(root: *execution.Adapter) !*Owner {
        const a = root.server.alloc;
        const self = try a.create(Owner);
        self.* = .{ .root = root, .arena = std.heap.ArenaAllocator.init(a), .state = undefined, .state_allocator = a };
        self.state = &self.temporary;
        errdefer {
            self.arena.deinit();
            a.destroy(self);
        }
        const principal = http.transactionPrincipal(root.identity.*);
        const node = root.server.localSessionNodeId();
        const effect_transaction = root.effectTransaction();
        var state: ?@import("../../transactions.zig").SessionRegistry.SqlState = null;
        defer if (state) |*value| value.deinit(a);
        if (root.session_id) |encoded| {
            const id = try @import("../../distributed_txn.zig").parseTxnIdHex(encoded);
            if (effect_transaction == null or !std.meta.eql(effect_transaction.?, id)) return error.SqlTransactionNotActive;
            self.transaction = id;
        }
        if (effect_transaction) |id| {
            state = (try root.server.txn_sessions.getSqlState(a, id)) orelse return error.SqlTransactionNotActive;
            if (state.?.owner_node_id != node) return error.SessionLeaseLost;
            if (!std.meta.eql(state.?.connection_id, root.connection_id)) return error.SqlConnectionNotFound;
            self.read_only = state.?.metadata.mode == .read_only;
        }
        if (root.sequence_state) |borrowed| {
            self.state = borrowed.state;
            self.state_allocator = borrowed.allocator;
        } else if (root.connection_id) |id| {
            const store = root.server.txn_sessions.durable orelse return error.SequenceProviderUnavailable;
            var connection = try @import("../session/connections.zig").loadWithCommand(store, a, id, principal orelse "", node, @import("antfly_platform").time.realtimeNs() / std.time.ns_per_ms, root.context.sql_command_fence);
            defer connection.deinit();
            if (!std.meta.eql(connection.value.active_txn, effect_transaction)) return error.SqlConnectionBusy;
            self.transaction = connection.value.active_txn;
            self.connection_generation = connection.value.generation;
            self.connection_sequence_epoch = connection.value.sequence_epoch;
            if (root.connection_generation) |expected| if (expected != connection.value.generation) return error.SqlConnectionNotFound;
            self.pooled = try root.server.sql_sequence_sessions.borrow(a, root.server.sharedApiIo() orelse return error.SequenceProviderUnavailable, .{ .kind = .connection, .id = id }, principal orelse "", connection.value.sequence_epoch, node, connection.value.sequence_state);
            self.state = self.pooled.?.state();
        } else if (self.transaction) |id| {
            self.pooled = try root.server.sql_sequence_sessions.borrow(a, root.server.sharedApiIo() orelse return error.SequenceProviderUnavailable, .{ .kind = .transaction, .id = std.fmt.bytesToHex(id, .lower) }, principal orelse "", state.?.sequence_epoch, node, state.?.sequence_state);
            self.state = self.pooled.?.state();
        }
        return self;
    }
    pub fn deinit(self: *Owner) void {
        const a = self.root.server.alloc;
        if (self.pooled) |lease| lease.release(self.root.server.sharedApiIo().?);
        self.temporary.deinit(a);
        self.arena.deinit();
        a.destroy(self);
    }
    fn current(self: *Owner, identity: session.Identity) !*Live {
        if (self.live.getPtr(identity)) |entry| return entry;
        if (self.live.count() == session.max_sequences) return error.SqlProgramLimitExceeded;
        const a = self.arena.allocator();
        const value = try byIdentity(self.root, a, identity);
        const slot = try self.live.getOrPut(a, identity);
        slot.value_ptr.* = value;
        return slot.value_ptr;
    }
    fn authorize(self: *Owner, a: A, value: Live, mutating: bool) !void {
        return self.authorizeSequence(a, value, mutating, true);
    }
    fn authorizeSequence(self: *Owner, a: A, value: Live, mutating: bool, resolve_namespace: bool) !void {
        const resource = try value.reference.target.resourceNameAlloc(a);
        defer a.free(resource);
        const identity = self.root.identity.*;
        if (self.root.server.cfg.auth_enabled and identity == null) return error.Forbidden;
        if (resolve_namespace and !try @import("../catalog/catalog_auth.zig").namespaceUsage(identity, a, value.reference.target)) return error.Forbidden;
        if (!try http.tablePermissionCurrentlyAllowed(identity, resource, if (mutating) .write else .read)) return error.Forbidden;
        if (mutating and self.read_only) return error.SqlReadOnlyTransaction;
    }
    fn authorizeColumn(self: *Owner, a: A, key: ColumnKey, live: Live) !void {
        if (!std.meta.eql(key.identity, live.reference.identity)) return error.CatalogGenerationChanged;
        const proof = self.columns.get(key) orelse return error.CatalogGenerationChanged;
        if (!proof.implicit or proof.scope.table_id != key.table_id or proof.owner.table_id != key.table_id or proof.owner.column_id != key.column_id) return error.CatalogGenerationChanged;
        if (!live.definition.internal_identity or !std.meta.eql(live.definition.owned_by, @as(?sequences.sequence.OwnedBy, proof.owner))) return error.CatalogGenerationChanged;
        if (proof.sql_authority) |authority| {
            try @import("authorization_runtime.zig").authorize(self.root, a, authority.table());
        } else {
            const principal = self.root.identity.*;
            if (self.root.server.cfg.auth_enabled and principal == null) return error.Forbidden;
            if (!try @import("../catalog/catalog_auth.zig").namespaceUsage(principal, a, proof.table)) return error.Forbidden;
            const resource = try proof.table.resourceNameAlloc(a);
            defer a.free(resource);
            if (!try http.tablePermissionCurrentlyAllowed(principal, resource, .write)) return error.Forbidden;
        }
        if (self.read_only) return error.SqlReadOnlyTransaction;
    }
    fn authorizeUse(self: *Owner, a: A, live: Live, mutating: bool, column: ?ColumnKey) !void {
        const key = column orelse return self.authorize(a, live, mutating);
        if (!std.meta.eql(key.identity, live.reference.identity)) return error.CatalogGenerationChanged;
        const proof = self.columns.get(key) orelse return error.CatalogGenerationChanged;
        if (proof.scope.table_id != key.table_id or proof.owner.table_id != key.table_id or proof.owner.column_id != key.column_id or proof.implicit != (key.generation != .serial)) return error.CatalogGenerationChanged;
        if (proof.implicit) return self.authorizeColumn(a, key, live);
        if (live.definition.internal_identity and std.meta.eql(live.definition.owned_by, @as(?sequences.sequence.OwnedBy, proof.owner))) return error.CatalogGenerationChanged;
        // A native column proof supplies an already-bound regclass identity.
        // Namespace name resolution belongs to definition binding; PostgreSQL
        // still checks the current sequence privilege for every ordinary use.
        return self.authorizeSequence(a, live, mutating, false);
    }

    fn allocate(self: *Owner, live: *Live, operation: sequences.journal.Operation, column: ?ColumnKey) !sequences.journal.Receipt {
        var scratch = std.heap.ArenaAllocator.init(self.root.server.alloc);
        defer scratch.deinit();
        const a = scratch.allocator();
        var context = self.root.context;
        context.setting_admin = true;
        const io = self.root.server.sharedApiIo() orelse return error.SequenceProviderUnavailable;
        for (0..32) |_| {
            try context.ensureActive();
            var nonce: [16]u8 = undefined;
            try io.randomSecure(&nonce);
            const request: sequences.CounterRequest = .{ .target = live.reference.target, .namespace_id = live.reference.namespace_id, .sequence_id = live.reference.identity.id, .incarnation = live.reference.identity.incarnation, .request = .{ .expected = live.counter, .request_id = nonce, .operation = operation, .command_fence = if (context.sql_command_fence) |fence| fence.* else null } };
            const key: sequences.journal.Key = .{ .group = live.group, .sequence_id = live.reference.identity.id };
            _ = try sequences.journal.prepare(key, live.definition, live.counter, request.request, null);
            const bytes = self.root.server.source.systemCatalog(a, context, .{ .sql_sequence_counter_mutate = request }) catch null;
            var receipt: ?sequences.journal.Receipt = null;
            if (bytes) |encoded| {
                const outcome = record_reader.parseFromSliceLeaky(sequences.CounterOutcome, a, encoded, .{}) catch return error.SqlSequenceOutcomeUnknown;
                receipt = outcome.result() catch |err| switch (err) {
                    error.SequenceCounterChanged, error.SequenceCatalogChanged => {
                        var fresh = try byIdentity(self.root, a, live.reference.identity);
                        try self.authorizeUse(a, fresh, true, column);
                        const current_target = live.reference.target;
                        if (std.mem.eql(u8, fresh.reference.target.database, current_target.database) and std.mem.eql(u8, fresh.reference.target.namespace, current_target.namespace) and std.mem.eql(u8, fresh.reference.target.table, current_target.table)) fresh.reference.target = current_target else {
                            const retained = self.arena.allocator();
                            fresh.reference.target.database = try retained.dupe(u8, fresh.reference.target.database);
                            fresh.reference.target.namespace = try retained.dupe(u8, fresh.reference.target.namespace);
                            fresh.reference.target.table = try retained.dupe(u8, fresh.reference.target.table);
                        }
                        live.* = fresh;
                        _ = scratch.reset(.retain_capacity);
                        continue;
                    },
                    else => return err,
                };
            } else {
                // Observe the exact original request. An absent, evicted or
                // no-longer-current result is unknown, never a fresh retry.
                const recovered = self.root.server.source.systemCatalog(a, context, .{ .sql_sequence_counter_outcome = request }) catch return error.SqlSequenceOutcomeUnknown;
                const outcome = (record_reader.parseFromSliceLeaky(?sequences.CounterOutcome, a, recovered, .{}) catch return error.SqlSequenceOutcomeUnknown) orelse return error.SqlSequenceOutcomeUnknown;
                receipt = outcome.result() catch return error.SqlSequenceOutcomeUnknown;
            }
            _ = sequences.journal.prepare(key, live.definition, receipt.?.state, request.request, receipt) catch return error.SqlSequenceOutcomeUnknown;
            live.counter = receipt.?.state;
            return receipt.?;
        }
        return error.SqlSequenceContention;
    }
    fn dynamic(self: *Owner, name: []const u8) !session.Identity {
        if (self.names.get(name)) |identity| return identity;
        if (self.names.count() == session.max_sequences) return error.SqlProgramLimitExceeded;
        var scratch = std.heap.ArenaAllocator.init(self.root.server.alloc);
        defer scratch.deinit();
        const reference = try capture(self.root, scratch.allocator(), name, false);
        const retained = self.arena.allocator();
        try self.names.put(retained, try retained.dupe(u8, name), reference.identity);
        return reference.identity;
    }
    pub fn invoke(self: *Owner, a: A, function: effects.Function, reference: ?effects.Reference, args: []const local.sql_scalar.Datum) !i64 {
        return self.invokeWithAuthority(a, function, reference, args, null);
    }
    fn invokeWithAuthority(self: *Owner, a: A, function: effects.Function, reference: ?effects.Reference, args: []const local.sql_scalar.Datum, column: ?ColumnKey) !i64 {
        if (column != null and function != .nextval) return error.InvalidSqlProgram;
        self.flushed = false;
        try self.root.context.ensureActive();
        const identity = if (function == .lastval) (try self.state.lastValue()).identity else if (reference) |bound| bound.identity else try self.dynamic(args[0].value.string);
        const live = self.current(identity) catch |err| {
            if (function == .lastval and err == error.SequenceNotFound) return error.SqlSequenceValueNotDefined;
            return err;
        };
        try self.authorizeUse(a, live.*, function == .nextval or function == .setval, column);
        if (function == .currval or function == .lastval) return self.state.current(identity);
        const slot = try self.state.prepare(self.state_allocator, identity);
        switch (function) {
            .nextval => {
                if (try slot.take(live.definition.generation)) |value| {
                    self.state.publishNext(identity, value);
                    return value;
                }
                const receipt = try self.allocate(live, .reserve, column);
                try slot.install(receipt.lease orelse return error.SqlSequenceOutcomeUnknown);
                const value = (try slot.take(live.definition.generation)) orelse return error.SqlSequenceOutcomeUnknown;
                self.state.publishNext(identity, value);
                return value;
            },
            .setval => {
                const value = args[1].value.integer;
                const called = if (args.len == 2) true else args[2].value.bool;
                _ = try self.allocate(live, .{ .set = .{ .value = value, .called = called } }, null);
                self.state.publishSet(identity, value, called);
                return value;
            },
            else => unreachable,
        }
    }
    pub fn flush(self: *Owner) !void {
        if (self.flushed) return;
        const root = self.root;
        const a = root.server.alloc;
        // The transport owns publication of borrowed sequence state. Such an
        // owner never captured a connection generation or sequence epoch, even
        // when pgwire also supplied the logical connection ID. Treat clean
        // and dirty borrowed state consistently before checking owned fences.
        if (root.sequence_state != null) {
            self.state.dirty = false;
            self.flushed = true;
            return;
        }
        if (!self.state.dirty) {
            if (root.connection_id) |id| {
                const store = root.server.txn_sessions.durable orelse return error.SequenceProviderUnavailable;
                var observed = try @import("../session/connections.zig").loadWithCommand(store, a, id, http.transactionPrincipal(root.identity.*) orelse "", root.server.localSessionNodeId(), @import("antfly_platform").time.realtimeNs() / std.time.ns_per_ms, root.context.sql_command_fence);
                defer observed.deinit();
                if (observed.value.generation != self.connection_generation.? or observed.value.sequence_epoch != self.connection_sequence_epoch.? or !std.meta.eql(observed.value.active_txn, self.transaction)) return error.SqlConnectionChanged;
            }
            self.flushed = true;
            return;
        }
        if (root.connection_id == null and self.transaction == null) {
            self.state.dirty = false;
            self.flushed = true;
            return;
        }
        var snapshot_value = try self.state.snapshot(a);
        defer snapshot_value.deinit(a);
        if (root.connection_id) |id| {
            const store = root.server.txn_sessions.durable orelse return error.SequenceProviderUnavailable;
            _ = try @import("../session/connections.zig").mutateWithCommand(store, .{ .sequence_state = .{ .id = id, .generation = self.connection_generation.?, .sequence_epoch = self.connection_sequence_epoch.?, .active_txn = self.transaction, .value = snapshot_value } }, http.transactionPrincipal(root.identity.*) orelse "", root.server.localSessionNodeId(), @import("antfly_platform").time.realtimeNs() / std.time.ns_per_ms, root.context.sql_command_fence);
        } else if (self.transaction) |id| {
            try root.server.txn_sessions.setSqlSequenceState(a, id, http.transactionPrincipal(root.identity.*), root.server.localSessionNodeId(), snapshot_value, false);
        }
        self.state.dirty = false;
        self.flushed = true;
    }
};

pub fn invoke(raw: *anyopaque, a: A, function: effects.Function, reference: ?effects.Reference, args: []const local.sql_scalar.Datum) !i64 {
    const root: *execution.Adapter = @ptrCast(@alignCast(raw));
    if (root.sequence_owner == null) root.sequence_owner = try Owner.create(root);
    return root.sequence_owner.?.invoke(a, function, reference, args);
}
pub fn allocateColumn(raw: *anyopaque, a: A, scope: local.system_catalog_column_sequences.Scope, column: []const u8, binding: local.system_catalog_column_sequences.Binding) !i64 {
    return allocateColumnWithTable(@ptrCast(@alignCast(raw)), a, scope, column, binding, null);
}

/// SQL preparation already owns the table's effective grant cut. Carry that
/// cut into implicit identity allocation instead of requiring an additional
/// native table grant. Explicit/SERIAL effects keep ordinary sequence rights.
pub fn allocateTableColumn(root: *execution.Adapter, a: A, table: local.sql_catalog.Table, column: []const u8, binding: local.system_catalog_column_sequences.Binding) !i64 {
    const authority: ?local.sql_catalog.Table = if (binding.generation != .serial and table.sql_access != null) table else null;
    return allocateColumnWithTable(root, a, .{ .table_id = table.id, .schema_version = table.schema_version, .storage_name = table.physical_name }, column, binding, authority);
}

fn retainColumnAuthority(root: *execution.Adapter, a: A, input: local.sql_catalog.Table) !ColumnAuthority {
    const auth = @import("authorization_runtime.zig");
    const needed = auth.required(input);
    const grants = local.system_catalog_privileges.Access;
    if (input.read_authority != null or input.sql_access == null or needed & (grants.bit(.insert) | grants.bit(.update)) == 0) return error.Forbidden;
    try auth.authorize(root, a, input);
    const scope = input.scope orelse return error.InvalidSqlBackendResponse;
    return .{
        .id = input.id,
        .schema_version = input.schema_version,
        .physical_name = try a.dupe(u8, input.physical_name),
        .scope = .{ .database = try a.dupe(u8, scope.database), .namespace = try a.dupe(u8, scope.namespace), .name = try a.dupe(u8, scope.name), .revision = scope.revision },
        .access = input.sql_access.?,
        .native_rights = input.sql_native_rights,
        .required = needed,
    };
}

fn allocateColumnWithTable(root: *execution.Adapter, a: A, scope: local.system_catalog_column_sequences.Scope, column: []const u8, binding: local.system_catalog_column_sequences.Binding, table_authority: ?local.sql_catalog.Table) !i64 {
    try binding.validate();
    if (scope.table_id != binding.owner.table_id) return error.CatalogGenerationChanged;
    if (root.sequence_owner == null) root.sequence_owner = try Owner.create(root);
    const owner = root.sequence_owner.?;
    const identity: session.Identity = .{ .incarnation = binding.incarnation, .id = binding.sequence_id };
    // The key covers every semantic fingerprint field. Verify the native
    // fingerprint on a miss; hits need no cryptographic hash per row.
    const key: ColumnKey = .{ .identity = identity, .table_id = binding.owner.table_id, .column_id = binding.owner.column_id, .namespace_id = binding.namespace_id, .generation = binding.generation };
    if (owner.columns.getPtr(key)) |proof| {
        if (proof.scope.table_id != scope.table_id or proof.scope.schema_version != scope.schema_version or
            !std.mem.eql(u8, proof.scope.storage_name, scope.storage_name) or !std.mem.eql(u8, proof.name, column) or
            !std.meta.eql(proof.owner, binding.owner) or proof.implicit != (binding.generation != .serial)) return error.CatalogGenerationChanged;
        if (proof.sql_authority == null) {
            if (table_authority) |table| proof.sql_authority = try retainColumnAuthority(root, owner.arena.allocator(), table);
        }
    } else {
        if (owner.columns.count() == session.max_sequences) return error.SqlProgramLimitExceeded;
        const retained = owner.arena.allocator();
        const cut = try snapshot(root, retained, .{
            .targets = &.{binding.target},
            .sequence_ids = &.{binding.sequence_id},
            .incarnation = binding.incarnation,
            .include_counters = true,
            .column_default = .{ .scope = scope, .column = column },
        });
        const attribute = cut.owner orelse return error.CatalogGenerationChanged;
        try attribute.requireDefaultBinding(binding);
        const live = try liveFrom(cut, cut.entries[0]);
        if (binding.generation != .serial) {
            if (!live.definition.internal_identity or !std.meta.eql(live.definition.owned_by, @as(?sequences.sequence.OwnedBy, attribute.column)) or attribute.namespace_id != binding.namespace_id) return error.CatalogGenerationChanged;
        } else if (live.definition.internal_identity and std.meta.eql(live.definition.owned_by, @as(?sequences.sequence.OwnedBy, attribute.column))) return error.CatalogGenerationChanged;
        if (live.reference.namespace_id != binding.namespace_id) return error.CatalogGenerationChanged;
        try owner.live.put(retained, identity, live);
        var pinned = scope;
        pinned.storage_name = try retained.dupe(u8, scope.storage_name);
        var table = live.reference.target;
        table.table = attribute.table_name orelse return error.InvalidSqlBackendResponse;
        try owner.columns.put(retained, key, .{
            .scope = pinned,
            .name = try retained.dupe(u8, column),
            .owner = binding.owner,
            .table = table,
            .implicit = binding.generation != .serial,
            .sql_authority = if (table_authority) |table_| try retainColumnAuthority(root, retained, table_) else null,
        });
    }
    return owner.invokeWithAuthority(a, .nextval, .{ .identity = identity, .namespace_id = binding.namespace_id, .target = binding.target }, &.{}, key);
}

pub fn flush(raw: *anyopaque) !void {
    const root: *execution.Adapter = @ptrCast(@alignCast(raw));
    if (root.sequence_owner) |owner| owner.flush() catch return error.SqlSequenceOutcomeUnknown;
}

test "SQL sequence allocator borrowed state never claims connection publication" {
    const a = std.testing.allocator;
    const Poison = struct {
        fn status(_: *anyopaque) !@import("../../../metadata/api.zig").MetadataStatus {
            return error.TestUnexpectedAuthorityAccess;
        }
    };
    var server = http.ApiHttpServer.init(a, .{}, .{ .ptr = undefined, .vtable = &.{ .status = Poison.status } }, null, null);
    defer server.deinit();
    var identity: ?http.AuthenticatedIdentity = null;
    for ([_]bool{ false, true }) |dirty| {
        var state: session.State = .{ .dirty = dirty };
        defer state.deinit(a);
        var root: execution.Adapter = .{
            .server = &server,
            .identity = &identity,
            .context = .{},
            .connection_id = @splat('a'),
            .sequence_state = .{ .state = &state, .allocator = a },
        };
        const owner = try Owner.create(&root);
        defer owner.deinit();
        try std.testing.expect(owner.connection_generation == null and owner.connection_sequence_epoch == null);
        try owner.flush();
        try owner.flush();
        try std.testing.expect(owner.flushed and !state.dirty);
    }
}

test "SQL sequence allocator observes the exact lost acknowledgement without replay or forged leases" {
    const Probe = struct {
        mode: enum { applied, rejected, missing, forged },
        definition: sequences.sequence.Definition,
        counter: sequences.sequence.State,
        receipt: ?sequences.journal.Receipt = null,
        admissions: usize = 0,
        observations: usize = 0,
        fn status(_: *anyopaque) !@import("../../../metadata/api.zig").MetadataStatus {
            return error.UnexpectedCall;
        }
        fn call(raw: *anyopaque, a: A, context: local.api_operation.RequestContext, input: @import("../../../system_catalog/server_call.zig").Call) ![]u8 {
            const self: *@This() = @ptrCast(@alignCast(raw));
            return switch (input) {
                .sql_sequence_counter_mutate => |request| blk: {
                    try std.testing.expectEqualDeep(if (context.sql_command_fence) |fence| @as(?local.storage_pessimistic_lock_authority.CommandFence, fence.*) else null, request.request.command_fence);
                    self.admissions += 1;
                    const decision = try sequences.journal.prepare(.{ .group = 7, .sequence_id = 9 }, self.definition, self.counter, request.request, null);
                    self.receipt = decision.apply;
                    self.counter = decision.apply.state;
                    break :blk error.InjectedLostAcknowledgement;
                },
                .sql_sequence_counter_outcome => |request| blk: {
                    try std.testing.expectEqualDeep(if (context.sql_command_fence) |fence| @as(?local.storage_pessimistic_lock_authority.CommandFence, fence.*) else null, request.request.command_fence);
                    self.observations += 1;
                    try std.testing.expectEqualDeep(self.receipt.?, (try sequences.journal.prepare(.{ .group = 7, .sequence_id = 9 }, self.definition, self.counter, request.request, self.receipt)).replay);
                    var outcome: ?sequences.CounterOutcome = switch (self.mode) {
                        .applied, .forged => .{ .success = self.receipt.? },
                        .rejected => .{ .rejected = .SequenceCounterChanged },
                        .missing => null,
                    };
                    if (self.mode == .forged) outcome.?.success.lease.?.first -= 1;
                    break :blk std.json.Stringify.valueAlloc(a, outcome, .{});
                },
                else => error.UnexpectedCall,
            };
        }
    };
    const a = std.testing.allocator;
    const fence: local.storage_pessimistic_lock_authority.CommandFence = .{ .backend = .{ .incarnation = @splat(1), .id = @splat(2), .fence = 1 }, .command = .{ .sequence = 1, .nonce = @splat(3), .executor = @splat(4) }, .principal = @splat(5), .database = 1, .standalone = false };
    inline for (.{ .applied, .rejected, .missing, .forged }) |mode| {
        for ([_]bool{ false, true }) |scoped| {
            const definition = try sequences.sequence.Definition.prepare(null, .{ .cache = 4 });
            var probe: Probe = .{ .mode = mode, .definition = definition, .counter = try sequences.sequence.State.init(definition) };
            var api: http.ApiHttpServer = undefined;
            api.alloc = a;
            api.cfg = .{ .imported_runtime_io = .{ .api = std.testing.io } };
            api.source = .{ .ptr = &probe, .vtable = &.{ .status = Probe.status, .system_catalog = Probe.call, .supports_sql_sequences = true } };
            var identity: ?http.AuthenticatedIdentity = null;
            var root: execution.Adapter = .{ .server = &api, .identity = &identity, .context = .{ .sql_command_fence = if (scoped) &fence else null } };
            var state: session.State = .{};
            defer state.deinit(a);
            var owner: Owner = .{ .root = &root, .arena = std.heap.ArenaAllocator.init(a), .state = &state, .state_allocator = a };
            defer owner.arena.deinit();
            var live: Live = .{ .reference = .{ .identity = .{ .incarnation = @splat(1), .id = 9 }, .namespace_id = 2, .target = .{ .table = "numbers" } }, .group = 7, .definition = definition, .counter = probe.counter };
            if (mode == .applied) {
                const receipt = try owner.allocate(&live, .reserve, null);
                try std.testing.expectEqual(@as(i64, 1), try receipt.lease.?.value(0));
            } else try std.testing.expectError(error.SqlSequenceOutcomeUnknown, owner.allocate(&live, .reserve, null));
            try std.testing.expectEqual(@as(usize, 1), probe.admissions);
            try std.testing.expectEqual(@as(usize, 1), probe.observations);
            try std.testing.expectEqual(@as(i64, 4), probe.counter.last_value);
        }
    }
}

test "SQL sequence allocator implicit authority is bound to its exact destination attribute" {
    const a = std.testing.allocator;
    var server = http.ApiHttpServer.init(a, .{}, .{ .ptr = undefined, .vtable = &.{ .status = struct {
        fn status(_: *anyopaque) !@import("../../../metadata/api.zig").MetadataStatus {
            return error.UnexpectedCall;
        }
    }.status } }, null, null);
    defer server.deinit();
    var actor: ?http.AuthenticatedIdentity = null;
    var root: execution.Adapter = .{ .server = &server, .identity = &actor, .context = .{} };
    var state: session.State = .{};
    defer state.deinit(a);
    var owner: Owner = .{ .root = &root, .arena = std.heap.ArenaAllocator.init(a), .state = &state, .state_allocator = a };
    defer owner.arena.deinit();
    const key: ColumnKey = .{ .identity = .{ .incarnation = @splat(1), .id = 11 }, .table_id = 7, .column_id = 3, .namespace_id = 2, .generation = .always };
    var definition = try sequences.sequence.Definition.prepare(null, .{ .owned_by = .{ .column = .{ .table_id = 7, .column_id = 3 } } });
    definition.internal_identity = true;
    const live: Live = .{ .reference = .{ .identity = key.identity, .namespace_id = 2, .target = .{ .table = "id_seq" } }, .group = 1, .definition = definition, .counter = try sequences.sequence.State.init(definition) };
    try owner.columns.put(owner.arena.allocator(), key, .{ .scope = .{ .table_id = 7, .storage_name = "table:7", .schema_version = 1 }, .name = "id", .owner = .{ .table_id = 7, .column_id = 3 }, .table = .{ .table = "destination" }, .implicit = true });
    try owner.authorizeColumn(a, key, live);
    owner.read_only = true;
    try std.testing.expectError(error.SqlReadOnlyTransaction, owner.authorizeColumn(a, key, live));
    owner.read_only = false;
    var wrong = key;
    wrong.table_id = 8;
    try std.testing.expectError(error.CatalogGenerationChanged, owner.authorizeColumn(a, wrong, live));
    wrong = key;
    wrong.column_id = 4;
    try std.testing.expectError(error.CatalogGenerationChanged, owner.authorizeColumn(a, wrong, live));
    wrong = key;
    wrong.namespace_id += 1;
    try std.testing.expectError(error.CatalogGenerationChanged, owner.authorizeColumn(a, wrong, live));
    wrong = key;
    wrong.generation = .by_default;
    try std.testing.expectError(error.CatalogGenerationChanged, owner.authorizeColumn(a, wrong, live));
    var replaced = live;
    replaced.reference.identity.incarnation = @splat(2);
    try std.testing.expectError(error.CatalogGenerationChanged, owner.authorizeColumn(a, key, replaced));
    replaced = live;
    replaced.definition.internal_identity = false;
    try std.testing.expectError(error.CatalogGenerationChanged, owner.authorizeColumn(a, key, replaced));
    replaced = live;
    replaced.definition.owned_by = .{ .table_id = 8, .column_id = 3 };
    try std.testing.expectError(error.CatalogGenerationChanged, owner.authorizeColumn(a, key, replaced));
}

test "SQL sequence allocator default proofs bind persisted generation modes and destination identities" {
    const binding: local.system_catalog_column_sequences.Binding = .{ .generation = .always, .incarnation = @splat(1), .sequence_id = 11, .namespace_id = 2, .owner = .{ .table_id = 7, .column_id = 3 }, .target = .{ .table = "counter" } };
    const attested: sequences.Snapshot.Owner = .{ .namespace_id = 2, .column = binding.owner, .table_name = "destination", .default_binding_fingerprint = binding.fingerprint() };
    try attested.requireDefaultBinding(binding);
    // SERIAL must never borrow implicit identity privileges; ALWAYS and BY
    // DEFAULT also remain distinct even though both have implicit privileges.
    for ([_]local.system_catalog_column_sequences.Generation{ .serial, .by_default }) |generation| {
        var forged = binding;
        forged.generation = generation;
        try std.testing.expectError(error.CatalogGenerationChanged, attested.requireDefaultBinding(forged));
    }
    inline for (.{ "sequence_id", "namespace_id" }) |field| {
        var forged = binding;
        @field(forged, field) += 1;
        try std.testing.expectError(error.CatalogGenerationChanged, attested.requireDefaultBinding(forged));
    }
    var forged = binding;
    forged.owner.column_id += 1;
    try std.testing.expectError(error.CatalogGenerationChanged, attested.requireDefaultBinding(forged));
    forged = binding;
    forged.incarnation = @splat(2);
    try std.testing.expectError(error.CatalogGenerationChanged, attested.requireDefaultBinding(forged));
    var unattested = attested;
    unattested.default_binding_fingerprint = null;
    try std.testing.expectError(error.InvalidSqlBackendResponse, unattested.requireDefaultBinding(binding));
    // Early-bound references follow immutable IDs through ordinary renames.
    var renamed = binding;
    renamed.target.table = "renamed";
    try attested.requireDefaultBinding(renamed);
    const bytes = try std.json.Stringify.valueAlloc(std.testing.allocator, attested, .{});
    defer std.testing.allocator.free(bytes);
    var decoded = try std.json.parseFromSlice(sequences.Snapshot.Owner, std.testing.allocator, bytes, .{});
    defer decoded.deinit();
    try decoded.value.requireDefaultBinding(binding);
}
