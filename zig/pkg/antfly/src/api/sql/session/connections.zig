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

//! Durable idle HTTP SQL connections. The native store transaction is the
//! linearization point for connection generation, overlay and prepared-plan
//! retirement. Transaction IDs remain owned by SessionRegistry, not by this
//! directory.
const std = @import("std");
const record_reader = @import("antfly-json").records;
const transactions = @import("../../transactions.zig");
const record = @import("connection_record.zig");
const prepared = @import("prepared.zig");
const erased = @import("antfly_local_sources").storage_backend_erased;
const RequestAdmission = @import("antfly_local_sources").common_request_admission.RequestAdmission;
const settings = @import("antfly_local_sources").sql_setting_catalog;

const RoutingContext = @import("antfly_local_sources").api_operation.RequestContext;
const directory_key = "\x00sql-connection-directory-v1";
pub const max_connections = 128;
pub const max_overlay_entries = record.max_overlay_entries;
const Entry = struct { id: [32]u8, expires_at_ms: u64 };
const Directory = struct { entries: []const Entry = &.{} };

pub const Owned = std.json.Parsed(record.Record);

/// Describe and pull-based reads have no executing command ticket. Only the
/// TEMP owner already enrolled by this socket may supply their private schema.
/// Observe its journal entry and the live connection on the same read cut.
pub const WireTemporaryRead = struct {
    const producer = @import("command_producer.zig");
    const Owner = producer.TemporaryOwner;

    id: [32]u8,
    principal: []const u8,
    node: u64,
    instance: [16]u8,
    database: []const u8,
    now_ms: u64,

    pub fn capture(self: WireTemporaryRead, store: *transactions.DurableSessionStore, a: std.mem.Allocator, context: @import("antfly_local_sources").api_operation.RequestContext) !?Owner {
        try context.ensureActive();
        return switch (store.backend) {
            .docstore => |backend| blk: {
                var txn = try backend.beginReadTxn();
                defer txn.abort();
                break :blk try self.captureTxn(a, &txn);
            },
            .runtime => |backend| blk: {
                var attempt: usize = 0;
                while (true) : (attempt += 1) {
                    const logical = try record.key(&self.id);
                    var txn = try store.beginRoutingReadForKeys(backend, context, &.{ &producer.sourceKey(self.id), &logical });
                    defer txn.abort();
                    break :blk self.captureTxn(a, &txn) catch |err| {
                        if (transactions.DurableSessionStore.retrySessionCompare(err, attempt)) continue;
                        return err;
                    };
                }
            },
        };
    }

    fn captureTxn(self: WireTemporaryRead, a: std.mem.Allocator, txn: anytype) !?Owner {
        var command = (try producer.readTxn(a, txn, self.id)) orelse return null;
        defer command.deinit();
        const retained = command.value.temporary_owner orelse return null;
        // FINISH can still be in the outbox after a completed statement.
        if (command.value.recovery or command.value.registration.lease.expires_at_ms <= self.now_ms or
            (command.value.phase != .idle and command.value.phase != .finishing)) return error.SqlConnectionBusy;
        var live = try loadTxn(txn, a, self.id, self.principal, self.node, self.now_ms);
        defer live.deinit();
        const connection = live.value;
        if (connection.state == .beginning or connection.state == .uncertain) return error.SqlConnectionBusy;
        if (connection.durable_http or !std.mem.eql(u8, connection.database, self.database) or
            !std.meta.eql(connection.wire_epoch, @as(?[16]u8, self.instance))) return error.SqlTemporaryRelationNotOwned;
        const owner = try @import("../catalog/relation_lifetimes.zig").ownerFromConnection(connection, self.instance, self.node);
        if (!retained.eql(owner)) return error.SqlTemporaryRelationNotOwned;
        return owner;
    }
};

pub fn load(store: *transactions.DurableSessionStore, alloc: std.mem.Allocator, id: [32]u8, principal: []const u8, owner_node_id: u64, now_ms: u64) !Owned {
    return loadWithCommand(store, alloc, id, principal, owner_node_id, now_ms, null);
}
/// An executing command can outlive the connection's idle-resource TTL. Only
/// its exact, unexpired source fence permits that bypass, in the same read view.
pub fn loadWithCommand(store: *transactions.DurableSessionStore, alloc: std.mem.Allocator, id: [32]u8, principal: []const u8, owner_node_id: u64, now_ms: u64, fence: ?*const @import("../../../system_catalog/command_fence.zig").Fence) !Owned {
    return loadControlled(store, alloc, id, principal, owner_node_id, now_ms, fence, .{});
}

pub fn loadControlled(store: *transactions.DurableSessionStore, alloc: std.mem.Allocator, id: [32]u8, principal: []const u8, owner_node_id: u64, now_ms: u64, fence: ?*const @import("../../../system_catalog/command_fence.zig").Fence, context: RoutingContext) !Owned {
    return loadChecked(store, alloc, id, principal, owner_node_id, now_ms, if (fence) |ticket| .{ .fence = ticket } else .idle, context);
}

const Frame = @import("advisory_execution.zig").Frame;
const Registration = @import("../../../system_catalog/lock_authority.zig").scopes.Registration;
const CommandCheck = union(enum) {
    idle,
    fence: *const @import("../../../system_catalog/command_fence.zig").Fence,
    executing: struct { frame: *const Frame, registration: *Registration },
};

pub const ExecutingConnection = struct {
    connection: Owned,
    registration: Registration,
};

/// PID enrollment needs the command's actor, executor and lease as well
/// as the connection generation. Read both from one session snapshot.
pub fn loadExecuting(frame: *const Frame, alloc: std.mem.Allocator, owner_node_id: u64, now_ms: u64, context: RoutingContext) !ExecutingConnection {
    var registration: Registration = undefined;
    const owned = try loadChecked(frame.source, alloc, frame.connection, frame.principal, owner_node_id, now_ms, .{
        .executing = .{ .frame = frame, .registration = &registration },
    }, context);
    return .{ .connection = owned, .registration = registration };
}

fn loadChecked(store: *transactions.DurableSessionStore, alloc: std.mem.Allocator, id: [32]u8, principal: []const u8, owner_node_id: u64, now_ms: u64, check: CommandCheck, context: RoutingContext) !Owned {
    try context.ensureActive();
    return switch (store.backend) {
        .docstore => |backend| blk: {
            var txn = try backend.beginReadTxn();
            defer txn.abort();
            break :blk try loadCommandTxn(&txn, alloc, id, principal, owner_node_id, now_ms, check);
        },
        .runtime => |backend| blk: {
            // A command can borrow the connection past its idle TTL only
            // with its own live fence on the same cut. Fetch both together.
            const connection_key = try record.key(&id);
            const source_key = @import("command_producer.zig").sourceKey(id);
            const keys: []const []const u8 = if (check != .idle) &.{ &connection_key, &source_key } else &.{&connection_key};
            var attempt: usize = 0;
            while (true) : (attempt += 1) {
                var txn = try store.beginRoutingReadForKeys(backend, context, keys);
                defer txn.abort();
                break :blk loadCommandTxn(&txn, alloc, id, principal, owner_node_id, now_ms, check) catch |err| {
                    if (transactions.DurableSessionStore.retrySessionCompare(err, attempt)) continue;
                    return err;
                };
            }
        },
    };
}

/// Repair only outcomes that the durable transaction registry can prove. A
/// beginning ID has never escaped in an HTTP response. Retire an existing
/// unexecuted session and its beginning fence in one transaction. An uncertain commit remains fenced until a terminal
/// decision is visible; a missing record is never interpreted as an abort.
pub fn loadReconciled(store: *transactions.DurableSessionStore, registry: *transactions.SessionRegistry, alloc: std.mem.Allocator, id: [32]u8, principal: []const u8, owner_node_id: u64, now_ms: u64) !Owned {
    return loadReconciledWithAdmission(store, registry, alloc, id, principal, owner_node_id, now_ms, null, .reconcile);
}

pub fn loadReconciledWithAdmission(
    store: *transactions.DurableSessionStore,
    registry: *transactions.SessionRegistry,
    alloc: std.mem.Allocator,
    id: [32]u8,
    principal: []const u8,
    owner_node_id: u64,
    now_ms: u64,
    admission: ?*RequestAdmission,
    mode: enum { reconcile, idle_only },
) !Owned {
    var owned = try load(store, alloc, id, principal, owner_node_id, now_ms);
    errdefer owned.deinit();
    if (owned.value.state == .idle) return owned;
    if (mode == .idle_only) return error.SqlSessionExecutionBudgetUnsupported;
    var lease: ?RequestAdmission.Lease = null;
    defer if (lease) |*held| held.release();
    if (admission) |capacity| {
        const lifecycle = store.probeConnectionLifecycle(owned.value.active_txn orelse return owned) catch |err| switch (err) {
            error.Unsupported => null,
            else => return err,
        };
        if (lifecycle) |state| {
            if (!std.meta.eql(state.connection_id, @as(?[32]u8, id))) return error.InvalidSqlConnection;
            if (owned.value.state != .beginning and !state.terminal) return owned;
        }
        lease = capacity.tryAcquireLease() orelse return error.SqlWriteCapacityUnavailable;
    }
    if (!try reconcile(store, registry, owned.value, now_ms, null)) return owned;
    const result = try load(store, alloc, id, principal, owner_node_id, now_ms);
    owned.deinit();
    return result;
}

fn reconcile(store: *transactions.DurableSessionStore, registry: *transactions.SessionRegistry, connection: record.Record, authority_ms: u64, expiry_cutoff_ms: ?u64) !bool {
    const id = connection.id;
    const owner_node_id = connection.owner_node_id;
    const principal = connection.principal;
    if (expiry_cutoff_ms) |cutoff| if (connection.expires_at_ms > cutoff) return false;
    const txn_id = connection.active_txn orelse return false;
    const state = connection.state;
    if (state == .idle) return false;
    const session = try store.connectionLifecycle(txn_id);
    if (session) |value| {
        if (!std.meta.eql(value.connection_id, @as(?[32]u8, id))) return error.InvalidSqlConnection;
    }
    if (state == .beginning) {
        if (session) |value| {
            if ((expiry_cutoff_ms == null and value.version.owner != owner_node_id) or value.version.executing or value.terminal) return error.SqlConnectionBusy;
            registry.rollbackConnectionBeforeExecution(txn_id, id, value.version, if (expiry_cutoff_ms) |cutoff| .{ .expired = .{ .state = .beginning, .cutoff_ms = cutoff } } else .beginning) catch |err| switch (err) {
                error.SessionLeaseLost, error.SqlTransactionOutcomeUnknown => return false,
                else => return err,
            };
        } else {
            _ = mutateReconciled(store, .{ .abort_begin = .{ .id = id, .txn_id = txn_id } }, principal, owner_node_id, authority_ms) catch |err| switch (err) {
                error.SqlConnectionBusy => return false,
                else => return err,
            };
        }
    } else if (session) |value| {
        if (!value.terminal) {
            const cutoff = expiry_cutoff_ms orelse return false;
            if ((state != .active and state != .uncertain) or value.version.executing) return false;
            registry.rollbackConnectionBeforeExecution(txn_id, id, value.version, .{ .expired = .{ .state = state, .cutoff_ms = cutoff } }) catch |err| switch (err) {
                error.SessionLeaseLost, error.SqlTransactionOutcomeUnknown => return false,
                else => return err,
            };
        } else {
            _ = mutateReconciled(store, .{ .terminal = .{ .id = id, .txn_id = txn_id } }, principal, owner_node_id, authority_ms) catch |err| switch (err) {
                error.SqlConnectionBusy => return false,
                else => return err,
            };
            registry.evictDetachedSqlSession(txn_id);
        }
    } else return false;
    return true;
}

/// Admission-time bounded GC. The directory is capped at 128 entries, and
/// only expired non-idle entries need an authoritative transaction lookup.
/// `0` is an internal expiry-bypass cut: it never authorizes a public use of
/// the connection, and every mutation still matches principal, owner and ID.
pub fn reconcileExpired(
    store: *transactions.DurableSessionStore,
    registry: *transactions.SessionRegistry,
    alloc: std.mem.Allocator,
    now_ms: u64,
) !void {
    const entries = switch (store.backend) {
        .docstore => |backend| blk: {
            var txn = try backend.beginReadTxn();
            defer txn.abort();
            break :blk try copyDirectoryTxn(&txn, alloc);
        },
        .runtime => |backend| blk: {
            var txn = try backend.beginRead();
            defer txn.abort();
            break :blk try copyDirectoryTxn(&txn, alloc);
        },
    };
    defer alloc.free(entries);
    var expired: usize = 0;
    for (entries) |entry| {
        if (entry.expires_at_ms > now_ms) continue;
        entries[expired] = entry;
        expired += 1;
    }
    if (expired == 0) return;
    const batch = @min(expired, 8);
    for (0..batch) |_| {
        // Advance only as far as we inspect. Errors or early successes must
        // not skip the same unvisited suffix of a batch every sweep.
        const offset = registry.connection_sweep_offset.fetchAdd(1, .monotonic) % expired;
        const entry = entries[offset];
        const observed: ?Owned = switch (store.backend) {
            .docstore => |backend| blk: {
                var txn = try backend.beginReadTxn();
                defer txn.abort();
                break :blk record.loadTxn(&txn, alloc, &entry.id) catch |err| switch (err) {
                    error.SqlConnectionNotFound => null,
                    else => return err,
                };
            },
            .runtime => |backend| blk: {
                var txn = try backend.beginRead();
                defer txn.abort();
                break :blk record.loadTxn(&txn, alloc, &entry.id) catch |err| switch (err) {
                    error.SqlConnectionNotFound => null,
                    else => return err,
                };
            },
        };
        var prior = observed orelse {
            _ = mutate(store, .{ .expire = .{ .id = entry.id, .cutoff_ms = now_ms } }, "", 0, 0) catch |err| switch (err) {
                error.SqlConnectionBusy, error.SqlConnectionChanged, error.SqlConnectionNotFound => continue,
                else => return err,
            };
            return;
        };
        defer prior.deinit();
        if (prior.value.expires_at_ms > now_ms) continue;
        if (prior.value.state != .idle) {
            const changed = reconcile(store, registry, prior.value, 0, now_ms) catch |err| switch (err) {
                error.SqlConnectionBusy, error.SqlConnectionChanged, error.SqlConnectionNotFound => continue,
                else => return err,
            };
            if (!changed) continue;
        }
        _ = mutate(store, .{ .expire = .{ .id = entry.id, .cutoff_ms = now_ms } }, prior.value.principal, prior.value.owner_node_id, 0) catch |err| switch (err) {
            error.SqlConnectionBusy, error.SqlConnectionChanged, error.SqlConnectionNotFound => continue,
            else => return err,
        };
        return; // One free slot is sufficient for this admission.

    }
}

fn copyDirectoryTxn(txn: anytype, alloc: std.mem.Allocator) ![]Entry {
    const raw = txn.get(directory_key) catch |err| switch (err) {
        error.NotFound => return alloc.alloc(Entry, 0),
        else => return err,
    };
    if (raw.len > 64 << 10) return error.InvalidSqlConnection;
    var parsed = try record_reader.parseFromSlice(Directory, alloc, raw, .{ .allocate = .alloc_always });
    defer parsed.deinit();
    if (parsed.value.entries.len > max_connections) return error.InvalidSqlConnection;
    return alloc.dupe(Entry, parsed.value.entries);
}

fn loadTxn(txn: anytype, alloc: std.mem.Allocator, id: [32]u8, principal: []const u8, owner_node_id: u64, now_ms: u64) !Owned {
    var value = try record.loadTxn(txn, alloc, &id);
    errdefer value.deinit();
    try value.value.requireOwner(&id, principal, owner_node_id, now_ms);
    return value;
}

fn loadCommandTxn(txn: anytype, alloc: std.mem.Allocator, id: [32]u8, principal: []const u8, owner_node_id: u64, now_ms: u64, check: CommandCheck) !Owned {
    const commands = @import("command_producer.zig");
    var owned = try loadTxn(txn, alloc, id, principal, owner_node_id, if (check == .idle) now_ms else 0);
    errdefer owned.deinit();
    switch (check) {
        .idle => {},
        .fence => |ticket| try commands.requireCommandTxn(alloc, txn, id, ticket, now_ms),
        .executing => |claim| {
            var source = (try commands.readTxn(alloc, txn, id)) orelse return error.SqlConnectionNotFound;
            defer source.deinit();
            try claim.frame.validateExecuting(source.value, now_ms);
            claim.registration.* = source.value.registration;
        },
    }
    return owned;
}

pub const Action = union(enum) {
    wire_keepalive: struct { id: [32]u8, epoch: [16]u8, ttl_ms: u64 },
    notification_identity: struct { id: [32]u8, generation: u64, sender_pid: i32 },
    create: record.Record,
    discard: [32]u8,
    discard_scoped: struct { id: [32]u8, expected_revision: u64, plan: @import("command_producer.zig").ControlPlan },
    close: [32]u8,
    expire: struct { id: [32]u8, cutoff_ms: u64 },
    begin: struct { id: [32]u8, expected_revision: u64, txn_id: [16]u8 },
    abort_begin: struct { id: [32]u8, txn_id: [16]u8 },
    bind: struct { id: [32]u8, txn_id: [16]u8 },
    uncertain: struct { id: [32]u8, guard: transactions.Mutation },
    terminal: struct { id: [32]u8, txn_id: [16]u8 },
    search_path: struct { id: [32]u8, expected_revision: u64, value: ?@import("../../../pgwire/search_path.zig").Path },
    overlay: struct { id: [32]u8, expected_revision: u64, entries: []const settings.OverlayEntry, reset_search_path: bool = false },
    discard_sequences: [32]u8,
    sequence_state: struct { id: [32]u8, generation: u64, sequence_epoch: u64, active_txn: ?[16]u8, value: @import("antfly_local_sources").sql_sequence_session.Snapshot },
};

/// A shorter configured session lifetime must also bound the pgwire
/// connection that pins its transaction. Preserve the native upper bound.
pub fn wireTtlMs(session_ttl_ns: ?u64) u64 {
    const ns = session_ttl_ns orelse return record.ttl_ms;
    return std.math.clamp(ns / std.time.ns_per_ms, 1, record.ttl_ms);
}

/// Only the current authenticated socket can renew this process-bound record.
/// The native source still owns its independent lease and retirement protocol.
pub fn keepWireAlive(store: *transactions.DurableSessionStore, a: std.mem.Allocator, id: [32]u8, principal: []const u8, node: u64, epoch: [16]u8, now: u64, session_ttl_ns: ?u64) !void {
    return keepWireAliveControlled(store, a, id, principal, node, epoch, now, session_ttl_ns, .{});
}

pub fn keepWireAliveControlled(store: *transactions.DurableSessionStore, a: std.mem.Allocator, id: [32]u8, principal: []const u8, node: u64, epoch: [16]u8, now: u64, session_ttl_ns: ?u64, context: RoutingContext) !void {
    var connection = try loadControlled(store, a, id, principal, node, 0, null, context);
    defer connection.deinit();
    if (connection.value.wire_epoch == null or !std.mem.eql(u8, &connection.value.wire_epoch.?, &epoch)) return error.SqlConnectionChanged;
    const ttl_ms = wireTtlMs(session_ttl_ns);
    if (connection.value.expires_at_ms -| now > ttl_ms / 2) return;
    _ = try mutateControlled(store, .{ .wire_keepalive = .{ .id = id, .epoch = epoch, .ttl_ms = ttl_ms } }, principal, node, now, context);
}

pub fn create(store: *transactions.DurableSessionStore, registry: *transactions.SessionRegistry, value: record.Record, now_ms: u64) !void {
    return createControlled(store, registry, value, now_ms, .{});
}

pub fn createControlled(store: *transactions.DurableSessionStore, registry: *transactions.SessionRegistry, value: record.Record, now_ms: u64, context: RoutingContext) !void {
    const action: Action = .{ .create = value };
    _ = mutateControlled(store, action, value.principal, value.owner_node_id, now_ms, context) catch |err| {
        if (err != error.SqlWriteCapacityUnavailable) return err;
        try context.ensureActive();
        try reconcileExpired(store, registry, store.alloc, now_ms);
        _ = try mutateControlled(store, action, value.principal, value.owner_node_id, now_ms, context);
        return;
    };
}

/// A fresh socket may lose the response to the initial enrollment compare.
/// Recover only its exact idle record, owner and directory entry from a
/// single authoritative cut. A failed read can be reopened under the
/// original deadline. Later commands have separate receipts.
pub fn createWire(store: *transactions.DurableSessionStore, value: record.Record, now_ms: u64, context: RoutingContext) !void {
    if (value.wire_epoch == null or value.durable_http or value.notification_pid != null or value.notification_listen_seen) return error.InvalidSqlConnection;
    try context.ensureActive();
    _ = mutateControlled(store, .{ .create = value }, value.principal, value.owner_node_id, now_ms, context) catch |err| {
        if (err != error.SessionWriteOutcomeUnknown) return err;
        if (!confirmedWireMutation(store, value, context, .create)) return err;
        return;
    };
}

const WireMutation = union(enum) { create, bind: i32 };

// A leadership change can interrupt both a compare reply and the first
// receipt read. Retry only an unavailable observation. A missing, divergent
// or expired record leaves the original outcome unknown.
fn confirmedWireMutation(store: *transactions.DurableSessionStore, prior: record.Record, context: RoutingContext, mutation: WireMutation) bool {
    const backend = switch (store.backend) {
        .docstore => return false,
        .runtime => |runtime| runtime,
    };
    return observeWireReceipt(context, wireMutationAtCut, .{ store, backend, prior, context, mutation });
}

/// A probe must be read-only. Reopen the entire proof after a transient
/// read error. A completed observation, including absence, is definitive
/// for this attempt and never grants permission to replay the mutation.
pub fn observeWireReceipt(context: RoutingContext, comptime probe: anytype, args: anytype) bool {
    const attempts = 8;
    for (0..attempts) |attempt| {
        context.ensureActive() catch return false;
        const exact = @call(.auto, probe, args) catch |err| {
            if (attempt + 1 == attempts or !@import("command_producer.zig").retryHandoffRead(err)) return false;
            continue;
        };
        context.ensureActive() catch return false;
        return exact;
    }
    return false;
}

fn wireMutationAtCut(store: *transactions.DurableSessionStore, backend: *erased.Store, prior: record.Record, context: RoutingContext, mutation: WireMutation) !bool {
    const id = prior.id;
    const ownership = try @import("../execution/resource_routing.zig").ownershipKey(.connection, &id);
    var txn = try store.beginRoutingReadForKeys(backend, context, &.{
        &@import("command_producer.zig").sourceKey(id), &(try record.key(&id)), &ownership, directory_key,
    });
    defer txn.abort();
    const exact = try switch (mutation) {
        .create => confirmWireCreation(&txn, store.alloc, prior),
        .bind => |pid| confirmWireNotification(&txn, store.alloc, prior, pid, context.sql_command_fence orelse return false),
    };
    return exact and @import("antfly_platform").time.realtimeNs() / std.time.ns_per_ms < prior.expires_at_ms;
}

fn confirmWireCreation(txn: anytype, a: std.mem.Allocator, expected: record.Record) !bool {
    try @import("command_producer.zig").requireUnusedTxn(a, txn, expected.id);
    return confirmWireRecord(txn, a, expected);
}

/// Publish the PID under the startup command's fence. A recovered compare
/// still requires the caller to check the current native PID reservation.
pub fn bindWireNotification(store: *transactions.DurableSessionStore, prior: record.Record, sender_pid: i32, now_ms: u64, context: RoutingContext) !bool {
    const fence = context.sql_command_fence orelse return error.SqlConnectionBusy;
    if (!std.meta.eql(prior.wire_epoch, @as(?[16]u8, fence.command.executor)) or prior.durable_http or prior.notification_pid != null or prior.notification_listen_seen or
        prior.state != .idle or prior.generation != 1 or prior.revision != 1 or sender_pid <= 0) return error.InvalidSqlConnection;
    try context.ensureActive();
    const action: Action = .{ .notification_identity = .{ .id = prior.id, .generation = prior.generation, .sender_pid = sender_pid } };
    _ = mutateMode(store, action, prior.principal, prior.owner_node_id, now_ms, .{ .fence = fence, .context = context }) catch |err| {
        if (err != error.SessionWriteOutcomeUnknown) return err;
        if (!confirmedWireMutation(store, prior, context, .{ .bind = sender_pid })) return err;
        return true;
    };
    return false;
}

fn confirmWireNotification(txn: anytype, a: std.mem.Allocator, prior: record.Record, sender_pid: i32, fence: *const @import("../../../system_catalog/command_fence.zig").Fence) !bool {
    var expected = prior;
    expected.notification_pid = sender_pid;
    if (!try confirmWireRecord(txn, a, expected)) return false;
    const now = @import("antfly_platform").time.realtimeNs() / std.time.ns_per_ms;
    if (now >= prior.expires_at_ms) return false;
    try @import("command_producer.zig").requireCommandTxn(a, txn, prior.id, fence, now);
    return true;
}

fn confirmWireRecord(txn: anytype, a: std.mem.Allocator, expected: record.Record) !bool {
    const routing = @import("../execution/resource_routing.zig");
    if ((try routing.recordedOwner(txn, .connection, &expected.id) orelse return false) != expected.owner_node_id) return false;
    // Compare the same encoding written by record.putTxn. This includes
    // principal instance, boot epoch, login settings and any future fields.
    const canonical = try std.json.Stringify.valueAlloc(a, expected, .{});
    defer a.free(canonical);
    defer std.crypto.secureZero(u8, canonical);
    const stored = try txn.get(&(try record.key(&expected.id)));
    if (!std.mem.eql(u8, stored, canonical)) return false;
    const raw = try txn.get(directory_key);
    if (raw.len > 64 << 10) return false;
    const directory = try record_reader.parseFromSlice(Directory, a, raw, .{});
    defer directory.deinit();
    if (directory.value.entries.len > max_connections) return false;
    var found = false;
    for (directory.value.entries) |entry| {
        if (!std.mem.eql(u8, &entry.id, &expected.id)) continue;
        if (found or entry.expires_at_ms != expected.expires_at_ms) return false;
        found = true;
    }
    return found;
}

pub fn mutate(store: *transactions.DurableSessionStore, action: Action, principal: []const u8, owner_node_id: u64, now_ms: u64) !usize {
    return mutateControlled(store, action, principal, owner_node_id, now_ms, .{});
}

pub fn mutateControlled(store: *transactions.DurableSessionStore, action: Action, principal: []const u8, owner_node_id: u64, now_ms: u64, context: RoutingContext) !usize {
    return mutateMode(store, action, principal, owner_node_id, now_ms, .{ .context = context }) catch |err| {
        // CREATE checks absence and claims a fresh server-generated ID. A
        // refused compare exhausted the retry budget before execution. A
        // lost acknowledgement is reported separately and must stay unknown.
        if (action == .create and err == error.SessionLeaseLost) return error.SqlCommandAdmissionUnavailable;
        return err;
    };
}
pub fn mutateWithCommand(store: *transactions.DurableSessionStore, action: Action, principal: []const u8, owner_node_id: u64, now_ms: u64, fence: ?*const @import("../../../system_catalog/command_fence.zig").Fence) !usize {
    return mutateCommandControlled(store, action, principal, owner_node_id, now_ms, fence, .{});
}

pub fn mutateCommandControlled(store: *transactions.DurableSessionStore, action: Action, principal: []const u8, owner_node_id: u64, now_ms: u64, fence: ?*const @import("../../../system_catalog/command_fence.zig").Fence, context: RoutingContext) !usize {
    return mutateMode(store, action, principal, owner_node_id, now_ms, .{ .fence = fence, .context = context });
}
fn mutateReconciled(store: *transactions.DurableSessionStore, action: Action, principal: []const u8, owner_node_id: u64, now_ms: u64) !usize {
    if (action != .abort_begin and action != .terminal) return error.InvalidSqlConnection;
    return mutateMode(store, action, principal, owner_node_id, now_ms, .{ .reconciliation = true });
}

/// Connection edits and command journal writes share this gate. Poll the
/// same request budget while queued and after winning a contested lock.
pub fn lockMutation(store: *transactions.DurableSessionStore, context: RoutingContext) !*std.atomic.Mutex {
    const mutation = store.mutationMutex();
    while (!mutation.tryLock()) {
        try context.ensureActive();
        @import("antfly_platform").time.yieldBriefly();
    }
    errdefer mutation.unlock();
    try context.ensureActive();
    return mutation;
}

/// Stateless HTTP statements also allocate and retire connections. Collect
/// their shared directory and the per-connection fences in one quorum read.
/// Opening a writer does not stage changes or assume these keys are present.
fn beginConnectionEdit(store: *transactions.DurableSessionStore, backend: *erased.Store, action: Action, context: RoutingContext) !erased.WriteTxn {
    const id = switch (action) {
        .create => |value| value.id,
        .close => |value| value,
        .expire => |value| value.id,
        .wire_keepalive => |value| value.id,
        .notification_identity => |value| value.id,
        .begin => |value| value.id,
        .bind => |value| value.id,
        else => return store.beginRoutingWrite(backend, context),
    };
    const commands = @import("command_producer.zig");
    const routing = @import("../execution/resource_routing.zig");
    const connection = try record.key(&id);
    const owner = try routing.ownershipKey(.connection, &id);
    const source = commands.sourceKey(id);
    if (action == .notification_identity or action == .begin or action == .bind)
        return store.beginRoutingWriteForKeys(backend, context, &.{ &connection, &source });
    const common = [_][]const u8{ directory_key, &connection, &source };
    if (action == .wire_keepalive) return store.beginRoutingWriteForKeys(backend, context, &common);
    const with_owner = common ++ [_][]const u8{&owner};
    if (action == .create) return store.beginRoutingWriteForKeys(backend, context, &with_owner);
    const work = commands.workKey(id);
    const retiring = with_owner ++ [_][]const u8{ &work, prepared.key };
    return store.beginRoutingWriteForKeys(backend, context, &retiring);
}

const EditOptions = struct {
    fence: ?*const @import("../../../system_catalog/command_fence.zig").Fence = null,
    reconciliation: bool = false,
    context: RoutingContext = .{},
};

// BEGIN and BIND preserve a fresh, server-generated transaction ID.
// The connection bytes cover its state, owner, wire epoch and revision.
// Check the issuing command in the same read as those bytes. In particular,
// an idle record after detach cannot serve as a receipt for a terminal edit.
fn attachmentAtCut(
    store: *transactions.DurableSessionStore,
    backend: *erased.Store,
    id: [32]u8,
    expected: []const u8,
    context: RoutingContext,
    fence: ?*const @import("../../../system_catalog/command_fence.zig").Fence,
) !bool {
    const commands = @import("command_producer.zig");
    const key = try record.key(&id);
    var read = try store.beginRoutingReadForKeys(backend, context, &.{ &key, &commands.sourceKey(id) });
    defer read.abort();
    if (!std.mem.eql(u8, try read.get(&key), expected)) return false;
    try commands.requireCommandTxn(store.alloc, &read, id, fence, @import("antfly_platform").time.realtimeNs() / std.time.ns_per_ms);
    return true;
}

fn mutateMode(store: *transactions.DurableSessionStore, action: Action, principal: []const u8, owner_node_id: u64, now_ms: u64, options: EditOptions) !usize {
    const context = try options.context.platformDeadline();
    const fence = options.fence;
    const reconciliation = options.reconciliation;
    const mutation = try lockMutation(store, context);
    defer mutation.unlock();
    if (store.fail_writes_for_test) return error.InjectedSessionStoreFailure;
    return switch (store.backend) {
        .docstore => |backend| blk: {
            var txn = try backend.beginWriteTxn();
            errdefer txn.abort();
            const result = try mutateTxn(store, &txn, store.alloc, action, principal, owner_node_id, now_ms, fence, reconciliation);
            try context.ensureActive();
            try txn.commit();
            break :blk result;
        },
        .runtime => |backend| blk: {
            var attempt: usize = 0;
            while (true) : (attempt += 1) {
                // A different gateway can edit the directory without
                // touching this connection. Only a definite rejection
                // permits rebuilding the edit with the same ID and guards.
                const guarded = switch (action) {
                    .create, .close, .expire, .wire_keepalive, .begin, .bind, .terminal => true,
                    .notification_identity => fence != null,
                    else => false,
                };
                var txn = if (reconciliation) try backend.beginWrite() else beginConnectionEdit(store, backend, action, context) catch |err| {
                    if (guarded and transactions.DurableSessionStore.retrySessionCompare(err, attempt)) continue;
                    return err;
                };
                var owns_writer = true;
                errdefer if (owns_writer) txn.abort();
                // Keep the reservation and ticket fixed. Recheck the live
                // source lease if a refused edit crossed its expiry.
                const checked_at = if (fence != null and attempt != 0)
                    @max(now_ms, @import("antfly_platform").time.realtimeNs() / std.time.ns_per_ms)
                else
                    now_ms;
                const result = mutateTxn(store, &txn, store.alloc, action, principal, owner_node_id, checked_at, fence, reconciliation) catch |err| {
                    if (transactions.DurableSessionStore.retryRejectedSessionEdit(&txn, guarded, attempt, err)) continue;
                    return err;
                };
                try context.ensureActive();
                const applied = transactions.DurableSessionStore.commitSessionCompare(&txn, guarded, attempt) catch |err| {
                    if (err != error.SessionWriteOutcomeUnknown) return err;
                    const id = switch (action) {
                        .begin => |beginning| beginning.id,
                        .bind => |binding| binding.id,
                        else => return err,
                    };
                    // The failed writer still owns its staged record and
                    // the write gate. Retain just the expected bytes before
                    // opening a fresh read under the original deadline.
                    const key = record.key(&id) catch return err;
                    const staged = txn.get(&key) catch return err;
                    const expected = store.alloc.dupe(u8, staged) catch return err;
                    defer store.alloc.free(expected);
                    txn.abort();
                    owns_writer = false;
                    if (!observeWireReceipt(context, attachmentAtCut, .{ store, backend, id, expected, context, fence })) return err;
                    break :blk result;
                };
                if (applied) break :blk result;
            }
        },
    };
}

fn removeDirectoryEntry(txn: anytype, alloc: std.mem.Allocator, id: [32]u8, cutoff: ?u64) !void {
    const raw = try txn.get(directory_key);
    var directory = try record_reader.parseFromSlice(Directory, alloc, raw, .{ .allocate = .alloc_always });
    defer directory.deinit();
    if (directory.value.entries.len > max_connections) return error.InvalidSqlConnection;
    var retained: [max_connections]Entry = undefined;
    var count: usize = 0;
    var found = false;
    for (directory.value.entries) |entry| {
        if (std.mem.eql(u8, &entry.id, &id)) {
            if (cutoff) |ms| if (entry.expires_at_ms > ms) return error.SqlConnectionChanged;
            found = true;
            continue;
        }
        retained[count] = entry;
        count += 1;
    }
    if (!found) {
        if (cutoff != null) return;
        return error.InvalidSqlConnection;
    }
    const encoded = try std.json.Stringify.valueAlloc(alloc, Directory{ .entries = retained[0..count] }, .{});
    defer alloc.free(encoded);
    try txn.put(directory_key, encoded);
}

fn mutateTxn(store: *transactions.DurableSessionStore, txn: anytype, alloc: std.mem.Allocator, action: Action, principal: []const u8, owner_node_id: u64, now_ms: u64, fence: ?*const @import("../../../system_catalog/command_fence.zig").Fence, reconciliation: bool) !usize {
    if (action == .create) {
        const value = action.create;
        try value.validate();
        try @import("command_producer.zig").requireUnusedTxn(alloc, txn, value.id);
        if (value.state != .idle or value.generation != 1 or value.revision != 1 or value.active_txn != null or value.overlay.len != 0 or value.lookup_path != null or
            value.sequence_epoch != 1 or value.sequence_state.values.len != 0 or value.sequence_state.last != null or
            value.owner_node_id != owner_node_id or !std.mem.eql(u8, value.principal, principal) or
            value.expires_at_ms <= now_ms or value.expires_at_ms - now_ms > record.ttl_ms)
            return error.InvalidSqlConnection;
        var existing = record.loadTxn(txn, alloc, &value.id) catch |err| switch (err) {
            error.SqlConnectionNotFound => null,
            else => return err,
        };
        if (existing) |*prior| {
            prior.deinit();
            return error.SqlConnectionAlreadyExists;
        }
        const raw = txn.get(directory_key) catch |err| switch (err) {
            error.NotFound => "{}",
            else => return err,
        };
        if (raw.len > 64 << 10) return error.SqlProgramLimitExceeded;
        var directory = try record_reader.parseFromSlice(Directory, alloc, raw, .{ .allocate = .alloc_always });
        defer directory.deinit();
        if (directory.value.entries.len > max_connections) return error.InvalidSqlConnection;
        const prior = directory.value.entries;
        for (prior) |entry| if (std.mem.eql(u8, &entry.id, &value.id)) return error.SqlConnectionAlreadyExists;
        if (prior.len == max_connections) return error.SqlWriteCapacityUnavailable;
        var entries: [max_connections]Entry = undefined;
        @memcpy(entries[0..prior.len], prior);
        var count = prior.len;
        entries[count] = .{ .id = value.id, .expires_at_ms = value.expires_at_ms };
        count += 1;
        const encoded = try std.json.Stringify.valueAlloc(alloc, Directory{ .entries = entries[0..count] }, .{});
        defer alloc.free(encoded);
        try txn.put(directory_key, encoded);
        try record.putTxn(txn, alloc, value);
        try @import("../execution/resource_routing.zig").putOwnership(txn, .connection, &value.id, value.owner_node_id);
        return 0;
    }
    const id: [32]u8 = switch (action) {
        .create => unreachable,
        .notification_identity => |value| value.id,
        .wire_keepalive => |value| value.id,
        .discard, .close => |value| value,
        .discard_scoped => |value| value.id,
        .expire => |value| value.id,
        .begin => |value| value.id,
        .abort_begin => |value| value.id,
        .bind => |value| value.id,
        .uncertain => |value| value.id,
        .terminal => |value| value.id,
        .overlay => |value| value.id,
        .search_path => |value| value.id,
        .discard_sequences => |value| value,
        .sequence_state => |value| value.id,
    };
    var owned = loadTxn(txn, alloc, id, principal, owner_node_id, if (fence != null or action == .wire_keepalive or action == .expire) 0 else now_ms) catch |err| {
        if (err != error.SqlConnectionNotFound or action != .expire) return err;
        // A missing legacy record may still occupy a directory slot. Confirm
        // absence separately because requireOwner also masks principal mismatch.
        const key = try record.key(&id);
        _ = txn.get(&key) catch |get_err| {
            if (get_err != error.NotFound) return get_err;
            try removeDirectoryEntry(txn, alloc, id, action.expire.cutoff_ms);
            return 0;
        };
        return err;
    };
    defer owned.deinit();
    var next = owned.value;
    if (action == .wire_keepalive) {
        const epoch = action.wire_keepalive.epoch;
        if (next.wire_epoch == null or !std.mem.eql(u8, &next.wire_epoch.?, &epoch)) return error.SqlConnectionChanged;
        var source = try @import("command_producer.zig").readTxn(alloc, txn, id);
        defer if (source) |*value| value.deinit();
        if (source) |value| if (!std.mem.eql(u8, value.value.principal, principal) or value.value.registration.lease.node != owner_node_id or !std.mem.eql(u8, &value.value.registration.connection, &id) or !std.mem.eql(u8, &value.value.instance, &epoch) or value.value.recovery or value.value.phase == .fencing or value.value.phase == .closing or value.value.phase == .retired or value.value.registration.lease.expires_at_ms <= now_ms) return error.SqlConnectionNotFound;
        const ttl_ms = action.wire_keepalive.ttl_ms;
        if (ttl_ms == 0 or ttl_ms > record.ttl_ms) return error.InvalidSqlConnection;
        if (next.expires_at_ms -| now_ms > ttl_ms / 2) return 0;
        next.expires_at_ms = now_ms +| ttl_ms;
        const raw = try txn.get(directory_key);
        var directory = try record_reader.parseFromSlice(Directory, alloc, raw, .{ .allocate = .alloc_always });
        defer directory.deinit();
        if (directory.value.entries.len > max_connections) return error.InvalidSqlConnection;
        const entries = try alloc.dupe(Entry, directory.value.entries);
        defer alloc.free(entries);
        var found = false;
        for (entries) |*entry| if (std.mem.eql(u8, &entry.id, &id)) {
            entry.expires_at_ms = next.expires_at_ms;
            found = true;
            break;
        };
        if (!found) return error.InvalidSqlConnection;
        const encoded = try std.json.Stringify.valueAlloc(alloc, Directory{ .entries = entries }, .{});
        defer alloc.free(encoded);
        try txn.put(directory_key, encoded);
        try record.putTxn(txn, alloc, next);
        return 0;
    }
    const can_reconcile = reconciliation and try @import("command_producer.zig").reconciliationReadyTxn(alloc, txn, id);
    if (!can_reconcile and ((action != .close and action != .expire) or fence != null)) try @import("command_producer.zig").requireCommandTxn(alloc, txn, id, fence, now_ms);
    return switch (action) {
        .create, .wire_keepalive => unreachable,
        .notification_identity => |value| blk: {
            if (fence == null or next.generation != value.generation or value.sender_pid <= 0) return error.SqlConnectionChanged;
            if (next.notification_pid) |pid| {
                if (pid != value.sender_pid) return error.SqlConnectionChanged;
            } else {
                // This once-only descriptor does not change settings or the
                // SQL lifecycle revision captured by the enclosing command.
                next.notification_pid = value.sender_pid;
                try record.putTxn(txn, alloc, next);
            }
            break :blk 0;
        },
        .discard_sequences => blk: {
            if (next.state == .beginning or next.state == .uncertain) return error.SqlConnectionBusy;
            if (next.sequence_epoch == std.math.maxInt(u64) or next.revision == std.math.maxInt(u64)) return error.SqlProgramLimitExceeded;
            next.sequence_epoch += 1;
            next.revision += 1;
            next.sequence_state = .{};
            try record.putTxn(txn, alloc, next);
            break :blk 0;
        },
        .sequence_state => |update| blk: {
            if (next.sequence_epoch != update.sequence_epoch) return error.SqlConnectionChanged;
            if (next.generation != update.generation or !std.meta.eql(next.active_txn, update.active_txn) or next.state == .beginning) return error.SqlConnectionBusy;
            try update.value.validate();
            next.sequence_state = update.value;
            next.revision = std.math.add(u64, next.revision, 1) catch return error.SqlProgramLimitExceeded;
            try record.putTxn(txn, alloc, next);
            break :blk 0;
        },
        .discard, .discard_scoped, .close, .expire => blk: {
            if (action == .expire and next.expires_at_ms > action.expire.cutoff_ms) return error.SqlConnectionChanged;
            if (action == .discard_scoped) {
                if (fence == null or next.revision != action.discard_scoped.expected_revision) return error.SqlConnectionChanged;
                try @import("command_producer.zig").stageDiscardTxn(alloc, txn, action.discard_scoped.plan, id);
                if (store.fail_connection_publication_for_test == .source) return error.InjectedSessionStoreFailure;
            } else if (!try @import("command_producer.zig").retirementReadyTxn(alloc, txn, id)) return error.SqlConnectionBusy;
            if (next.state != .idle) return error.SqlConnectionBusy;
            const removed = try prepared.discardConnectionTxn(txn, alloc, id);
            if (action == .discard_scoped and store.fail_connection_publication_for_test == .resources) return error.InjectedSessionStoreFailure;
            if (action != .close and action != .expire) {
                if (next.generation == std.math.maxInt(u64)) return error.SqlProgramLimitExceeded;
                if (next.revision == std.math.maxInt(u64)) return error.SqlProgramLimitExceeded;
                next.generation += 1;
                next.revision += 1;
                next.overlay = &.{};
                next.lookup_path = null;
                if (next.sequence_epoch == std.math.maxInt(u64)) return error.SqlProgramLimitExceeded;
                next.sequence_epoch += 1;
                next.sequence_state = .{};
                try record.putTxn(txn, alloc, next);
                if (action == .discard_scoped and store.fail_connection_publication_for_test == .connection) return error.InjectedSessionStoreFailure;
            } else {
                const connection_key = try record.key(&id);
                try @import("command_producer.zig").forgetRetiredTxn(alloc, txn, id);
                try txn.delete(&connection_key);
                try @import("../execution/resource_routing.zig").deleteOwnership(txn, .connection, &id);
                try removeDirectoryEntry(txn, alloc, id, if (action == .expire) action.expire.cutoff_ms else null);
            }
            break :blk removed;
        },
        .begin => |beginning| blk: {
            // The statement overlay was captured before this transaction.
            // A concurrent SET, RESET or DISCARD must invalidate that view.
            if (next.state != .idle) return error.SqlConnectionBusy;
            if (next.revision != beginning.expected_revision) return error.SqlConnectionChanged;
            next.state = .beginning;
            next.active_txn = beginning.txn_id;
            try record.putTxn(txn, alloc, next);
            break :blk 0;
        },
        .abort_begin => |binding| blk: {
            if (next.state != .beginning or !std.mem.eql(u8, &next.active_txn.?, &binding.txn_id)) return error.SqlConnectionBusy;
            if (try store.loadSessionTxn(txn, binding.txn_id)) |present| {
                var session = present;
                defer session.deinit(store.alloc);
                return error.SqlConnectionBusy;
            }
            next.state = .idle;
            next.active_txn = null;
            try record.putTxn(txn, alloc, next);
            break :blk 0;
        },
        .bind => |binding| blk: {
            if (next.state != .beginning or !std.mem.eql(u8, &next.active_txn.?, &binding.txn_id)) return error.SqlConnectionBusy;
            next.state = .active;
            try record.putTxn(txn, alloc, next);
            break :blk 0;
        },
        .uncertain => |binding| blk: {
            if (next.state != .active or !std.mem.eql(u8, &next.active_txn.?, &binding.guard.id)) return error.SqlConnectionBusy;
            if (binding.guard.owner != owner_node_id) return error.SessionLeaseLost;
            try binding.guard.checkLeaseTxn(alloc, txn);
            next.state = .uncertain;
            try record.putTxn(txn, alloc, next);
            break :blk 0;
        },
        .terminal => |binding| blk: {
            const already_detached = next.state == .idle and next.active_txn == null;
            if (!already_detached and ((next.state != .active and next.state != .uncertain) or
                !std.mem.eql(u8, &next.active_txn.?, &binding.txn_id))) return error.SqlConnectionBusy;
            var session = (try store.loadSessionTxn(txn, binding.txn_id)) orelse return error.SqlTransactionOutcomeUnknown;
            defer session.deinit(store.alloc);
            // Recovery can transfer the session lease while the connection retains its owner.
            if (session.connection_id == null or !std.mem.eql(u8, &session.connection_id.?, &id) or
                !std.mem.eql(u8, session.principal orelse "", principal))
                return error.SqlTransactionOutcomeUnknown;
            if (session.terminal_commit == null and !session.external_preparation_prepared and !session.terminal_abort) return error.SqlTransactionOutcomeUnknown;
            if (session.terminal_commit != null and session.terminal_abort) return error.InvalidTransactionSessionRecord;
            // A lost detach reply may arrive after another idle setting update.
            // Only this exact retained terminal session proves the no-op; never
            // restore its old overlay or advance the connection revision again.
            if (already_detached) break :blk 0;
            next.state = .idle;
            next.active_txn = null;
            if (next.revision == std.math.maxInt(u64)) return error.SqlProgramLimitExceeded;
            next.revision += 1;
            if (session.terminal_commit != null or session.external_preparation_prepared) {
                next.overlay = session.setting_committed.items;
                next.lookup_path = (session.sql orelse return error.InvalidTransactionSessionRecord).search_path_committed;
                if (session.terminal_commit != null) for (session.sql.?.notifications.commands.items) |command| {
                    if (command == .listen) next.notification_listen_seen = true;
                };
            }
            try record.putTxn(txn, alloc, next);
            try store.compactDetachedSqlSessionTxn(txn, session);
            break :blk 0;
        },
        .search_path => |change| blk: {
            if (next.state != .idle or next.revision != change.expected_revision) return error.SqlConnectionChanged;
            if (change.value) |path| try path.validate();
            next.lookup_path = change.value;
            next.revision = std.math.add(u64, next.revision, 1) catch return error.SqlProgramLimitExceeded;
            try record.putTxn(txn, alloc, next);
            break :blk 0;
        },
        .overlay => |change| blk: {
            if (next.state != .idle or next.revision != change.expected_revision or change.entries.len > record.max_overlay_entries)
                return error.SqlConnectionChanged;
            if (next.revision == std.math.maxInt(u64)) return error.SqlProgramLimitExceeded;
            next.overlay = change.entries;
            if (change.reset_search_path) next.lookup_path = null;
            next.revision += 1;
            try record.putTxn(txn, alloc, next);
            break :blk 0;
        },
    };
}

test "HTTP connection DISCARD fences only its prepared resources and active owner" {
    const alloc = std.testing.allocator;
    var backend = @import("antfly_local_sources").storage_mem_backend.Backend.init(alloc, .{});
    defer backend.close();
    var native = try backend.runtimeStore(alloc, .{ .name = "sql-connection-test" });
    defer native.deinit();
    var store = transactions.DurableSessionStore.initRuntime(alloc, &native);
    const alice: [32]u8 = @splat('a');
    const other: [32]u8 = @splat('b');
    const alice_plan: [32]u8 = @splat('1');
    const other_plan: [32]u8 = @splat('2');
    _ = try mutate(&store, .{ .create = .{ .id = alice, .principal = "alice", .owner_node_id = 7, .expires_at_ms = 1000, .database = "main", .namespace = "public" } }, "alice", 7, 1);
    _ = try mutate(&store, .{ .create = .{ .id = other, .principal = "alice", .owner_node_id = 7, .expires_at_ms = 1000, .database = "main", .namespace = "public" } }, "alice", 7, 1);
    try prepared.create(&store, .{ .id = alice_plan, .principal = "alice", .owner_node_id = 7, .expires_at_ms = 900, .database = "main", .namespace = "public", .statement = "SELECT 1", .connection_id = alice, .connection_generation = 1, .parameter_types = &.{}, .bindings = &.{} }, 1);
    try prepared.create(&store, .{ .id = other_plan, .principal = "alice", .owner_node_id = 7, .expires_at_ms = 900, .database = "main", .namespace = "public", .statement = "SELECT 2", .connection_id = other, .connection_generation = 1, .parameter_types = &.{}, .bindings = &.{} }, 1);
    try std.testing.expectError(error.SqlConnectionNotFound, load(&store, alloc, alice, "bob", 7, 2));
    var admitted = try prepared.loadForConnection(&store, alloc, &alice_plan, "alice", 7, 2, alice);
    defer admitted.deinit();
    _ = try mutate(&store, .{ .overlay = .{ .id = alice, .expected_revision = 1, .entries = &.{} } }, "alice", 7, 2);
    try std.testing.expectError(error.SqlConnectionChanged, mutate(&store, .{ .begin = .{ .id = alice, .expected_revision = 1, .txn_id = @splat(3) } }, "alice", 7, 2));
    _ = try mutate(&store, .{ .begin = .{ .id = alice, .expected_revision = 2, .txn_id = @splat(3) } }, "alice", 7, 2);
    try std.testing.expectError(error.SqlConnectionBusy, mutate(&store, .{ .abort_begin = .{ .id = alice, .txn_id = @splat(4) } }, "alice", 7, 2));
    try std.testing.expectError(error.SqlConnectionBusy, mutate(&store, .{ .discard = alice }, "alice", 7, 2));
    _ = try mutate(&store, .{ .bind = .{ .id = alice, .txn_id = @splat(3) } }, "alice", 7, 2);
    const attached_plan: [32]u8 = @splat('3');
    const attached_hex = std.fmt.bytesToHex(@as([16]u8, @splat(3)), .lower);
    try prepared.create(&store, .{ .id = attached_plan, .principal = "alice", .owner_node_id = 7, .expires_at_ms = 900, .database = "main", .namespace = "public", .statement = "SELECT 3", .session_id = attached_hex, .connection_id = alice, .connection_generation = 1, .parameter_types = &.{}, .bindings = &.{} }, 2);
    var attached = try prepared.loadForConnection(&store, alloc, &attached_plan, "alice", 7, 2, alice);
    defer attached.deinit();
    try attached.value.verifyExecutionSession(&attached_hex);
    try std.testing.expectError(error.SqlTransactionNotActive, attached.value.verifyExecutionSession(null));
    try std.testing.expectError(error.SqlConnectionBusy, mutate(&store, .{ .discard = alice }, "alice", 7, 2));
    _ = try mutate(&store, .{ .uncertain = .{ .id = alice, .guard = .{ .id = @splat(3), .owner = 7, .tenure = null } } }, "alice", 7, 2);
    try std.testing.expectError(error.SqlConnectionBusy, mutate(&store, .{ .discard = alice }, "alice", 7, 2));
    var aborted_session: transactions.Session = .{
        .txn_id = @splat(3),
        .owner_node_id = 7,
        .principal = try alloc.dupe(u8, "alice"),
        .connection_id = alice,
        .begin_timestamp = 1,
        .last_touched_timestamp = 1,
        .sync_level = .propose,
        .commit_body_digest = @splat(4),
        .commit_execution_started = true,
        .terminal_abort = true,
        .sql = .{ .database = try alloc.dupe(u8, "main"), .namespace = try alloc.dupe(u8, "public"), .isolation = .read_committed, .mode = .read_write },
    };
    defer aborted_session.deinit(alloc);
    try store.saveForTest(aborted_session, null);
    _ = try mutate(&store, .{ .terminal = .{ .id = alice, .txn_id = @splat(3) } }, "alice", 7, 2);
    try std.testing.expectEqual(@as(usize, 2), try mutate(&store, .{ .discard = alice }, "alice", 7, 2));
    try std.testing.expectError(error.SqlPreparedNotFound, prepared.loadForConnection(&store, alloc, &alice_plan, "alice", 7, 2, alice));
    var retained = try prepared.loadForConnection(&store, alloc, &other_plan, "alice", 7, 2, other);
    defer retained.deinit();
    try std.testing.expectEqualStrings("SELECT 1", admitted.value.statement);
    var reset = try load(&store, alloc, alice, "alice", 7, 2);
    defer reset.deinit();
    try std.testing.expectEqual(@as(u64, 2), reset.value.generation);
    try std.testing.expectEqual(record.State.idle, reset.value.state);
}

test "HTTP connection recovers a durable pre-response BEGIN fence without an escaped transaction" {
    const alloc = std.testing.allocator;
    var backend = @import("antfly_local_sources").storage_mem_backend.Backend.init(alloc, .{});
    defer backend.close();
    var native = try backend.runtimeStore(alloc, .{ .name = "sql-connection-begin-recovery-test" });
    defer native.deinit();
    var store = transactions.DurableSessionStore.initRuntime(alloc, &native);
    var registry = transactions.SessionRegistry.init(&store);
    defer registry.deinit(alloc);
    const id: [32]u8 = @splat('c');
    const txn_id: [16]u8 = @splat(9);
    _ = try mutate(&store, .{ .create = .{ .id = id, .principal = "alice", .owner_node_id = 7, .expires_at_ms = 1000, .database = "main", .namespace = "public" } }, "alice", 7, 1);
    _ = try mutate(&store, .{ .begin = .{ .id = id, .expected_revision = 1, .txn_id = txn_id } }, "alice", 7, 2);
    var fenced = try load(&store, alloc, id, "alice", 7, 2);
    defer fenced.deinit();
    try std.testing.expectEqual(record.State.beginning, fenced.value.state);
    try std.testing.expectError(error.SqlConnectionBusy, mutate(&store, .{ .discard = id }, "alice", 7, 2));
    _ = try registry.beginForPrincipalWithSettingsAndId(alloc, .{ .sql = .{ .database = "main", .namespace = "public", .isolation = .read_committed, .mode = .read_write } }, 7, "alice", &.{}, id, txn_id);
    try std.testing.expectError(error.SqlSessionExecutionBudgetUnsupported, loadReconciledWithAdmission(&store, &registry, alloc, id, "alice", 7, 2, null, .idle_only));
    {
        var pending = try load(&store, alloc, id, "alice", 7, 2);
        defer pending.deinit();
        try std.testing.expectEqual(record.State.beginning, pending.value.state);
        try std.testing.expect(try registry.hasSession(alloc, txn_id));
    }
    var recovered = try loadReconciledWithAdmission(&store, &registry, std.heap.page_allocator, id, "alice", 7, 2, null, .reconcile);
    defer recovered.deinit();
    try std.testing.expectEqual(record.State.idle, recovered.value.state);
    try std.testing.expect(recovered.value.active_txn == null);
    try std.testing.expectEqual(@as(usize, 0), try mutate(&store, .{ .discard = id }, "alice", 7, 2));

    try std.testing.expectError(error.SqlConnectionChanged, registry.beginForPrincipalWithSettingsAndId(alloc, .{ .sql = .{ .database = "main", .namespace = "public", .isolation = .read_committed, .mode = .read_write } }, 7, "alice", &.{}, id, txn_id));
    try std.testing.expect((try registry.getSqlState(alloc, txn_id)) == null);

    // Expired non-idle roots must not occupy the bounded directory forever.
    const replacement: [32]u8 = @splat('d');
    var current = try load(&store, alloc, id, "alice", 7, 2);
    defer current.deinit();
    _ = try mutate(&store, .{ .begin = .{ .id = id, .expected_revision = current.value.revision, .txn_id = txn_id } }, "alice", 7, 2);
    _ = try registry.beginForPrincipalWithSettingsAndId(alloc, .{ .sql = .{ .database = "main", .namespace = "public", .isolation = .read_committed, .mode = .read_write } }, 7, "alice", &.{}, id, txn_id);
    try std.testing.expectError(error.SqlConnectionBusy, mutate(&store, .{ .abort_begin = .{ .id = id, .txn_id = txn_id } }, "alice", 7, 2));
    try reconcileExpired(&store, &registry, alloc, 1001);
    try std.testing.expect((try registry.getSqlState(alloc, txn_id)) == null);
    _ = try mutate(&store, .{ .create = .{ .id = replacement, .principal = "alice", .owner_node_id = 7, .expires_at_ms = 2000, .database = "main", .namespace = "public" } }, "alice", 7, 1001);
    try std.testing.expectError(error.SqlConnectionNotFound, load(&store, alloc, id, "alice", 7, 2));
}

test "HTTP connection recovers an expired slot only on capacity pressure" {
    const a = std.testing.allocator;
    var backend = @import("antfly_local_sources").storage_mem_backend.Backend.init(a, .{});
    defer backend.close();
    var native = try backend.runtimeStore(a, .{ .name = "sql-connection-pressure" });
    defer native.deinit();
    var store = transactions.DurableSessionStore.initRuntime(a, &native);
    var registry = transactions.SessionRegistry.init(&store);
    defer registry.deinit(a);
    var value: record.Record = .{ .id = @splat('0'), .principal = "alice", .owner_node_id = 7, .expires_at_ms = 2, .database = "main", .namespace = "public" };
    try create(&store, &registry, value, 1);
    const expired_id = value.id;
    const txn_id = transactions.newSessionTxnId(7);
    _ = try mutate(&store, .{ .begin = .{ .id = value.id, .expected_revision = 1, .txn_id = txn_id } }, "alice", 7, 1);
    _ = try registry.beginForPrincipalWithSettingsAndId(a, .{ .sql = .{ .database = "main", .namespace = "public", .isolation = .read_committed, .mode = .read_write } }, 7, "alice", &.{}, value.id, txn_id);
    value.expires_at_ms = 100;
    for (1..max_connections) |index| {
        value.id = std.fmt.bytesToHex(std.mem.toBytes(@as(u128, index)), .lower);
        try create(&store, &registry, value, 3);
    }
    try std.testing.expect((try store.connectionLifecycle(txn_id)) != null);
    value.id = @splat('f');
    try create(&store, &registry, value, 3);
    try std.testing.expect((try store.connectionLifecycle(txn_id)) == null);
    try std.testing.expectError(error.SqlConnectionNotFound, load(&store, a, expired_id, "alice", 7, 1));
}

test "HTTP connection keeps a referenced durable transaction through session GC" {
    const alloc = std.testing.allocator;
    var backend = @import("antfly_local_sources").storage_mem_backend.Backend.init(alloc, .{});
    defer backend.close();
    var native = try backend.runtimeStore(alloc, .{ .name = "sql-connection-gc-test" });
    defer native.deinit();
    var store = transactions.DurableSessionStore.initRuntime(alloc, &native);
    const leases = transactions.SessionLeaseStore.initFromDurable(&store);
    var registry = transactions.SessionRegistry.initWithLeaseTtl(&store, leases, 60 * std.time.ns_per_s);
    registry.durable_scope = .cluster_shared;
    defer registry.deinit(alloc);
    const id: [32]u8 = @splat('e');
    const txn_id = transactions.newSessionTxnId(7);
    _ = try mutate(&store, .{ .create = .{ .id = id, .principal = "alice", .owner_node_id = 7, .expires_at_ms = 1000, .database = "main", .namespace = "public" } }, "alice", 7, 1);
    _ = try mutate(&store, .{ .begin = .{ .id = id, .expected_revision = 1, .txn_id = txn_id } }, "alice", 7, 2);
    const begun = try registry.beginForPrincipalWithSettingsAndId(alloc, .{ .sql = .{ .database = "main", .namespace = "public", .isolation = .read_committed, .mode = .read_write } }, 7, "alice", &.{}, id, txn_id);
    _ = try mutate(&store, .{ .bind = .{ .id = id, .txn_id = txn_id } }, "alice", 7, 2);
    const original = try registry.mutation(alloc, txn_id, 7);
    const status = (try registry.getStatus(alloc, txn_id)).?;
    _ = try registry.renewOwnedLeases(alloc, 7, status.lease_expires_at + std.time.ns_per_ms);
    try std.testing.expectError(error.SessionLeaseLost, registry.retireBeforeExecution(alloc, original, begun.version, true));
    try std.testing.expectError(error.SessionLeaseLost, registry.retireBeforeExecution(alloc, original, begun.version, false));
    try std.testing.expectError(error.SessionLeaseLost, mutate(&store, .{ .uncertain = .{ .id = id, .guard = original } }, "alice", 7, 2));
    store.fail_writes_for_test = true;
    try std.testing.expectError(error.InjectedSessionStoreFailure, registry.rollbackConnectionBeforeExecution(txn_id, id, begun.version, .active));
    store.fail_writes_for_test = false;
    var still_active = try load(&store, alloc, id, "alice", 7, 2);
    try std.testing.expectEqual(record.State.active, still_active.value.state);
    still_active.deinit();
    _ = try registry.cleanupExpired(alloc, std.math.maxInt(u64));
    var direct_route_details = (try registry.getDetails(alloc, txn_id)) orelse return error.TestExpectedEqual;
    try std.testing.expectEqual(id, direct_route_details.connection_id.?);
    direct_route_details.deinit(alloc);
    var retained = (try registry.getSqlState(alloc, txn_id)) orelse return error.TestExpectedEqual;
    retained.deinit(alloc);
    try std.testing.expectError(error.SqlTransactionOutcomeUnknown, registry.rollbackConnectionBeforeExecution(txn_id, id, begun.version, .beginning));
    try reconcileExpired(&store, &registry, alloc, 999);
    var unexpired = try load(&store, alloc, id, "alice", 7, 999);
    try std.testing.expectEqual(record.State.active, unexpired.value.state);
    unexpired.deinit();
    // Reconcile from a second registry while a foreground stage holds a clone
    // of the retiring session and its own local stripe.
    const Race = struct {
        store: *transactions.DurableSessionStore,
        registry: *transactions.SessionRegistry,
        fn expire(ptr: *anyopaque, a: std.mem.Allocator, _: ?*const transactions.OwnedTransactionCommitRequest, _: *transactions.OwnedTransactionCommitRequest, _: *const transactions.OwnedTransactionCommitRequest) !void {
            const self: *@This() = @ptrCast(@alignCast(ptr));
            try reconcileExpired(self.store, self.registry, a, 1000);
        }
    };
    var sweeper = transactions.SessionRegistry.initWithLeaseTtl(&store, leases, 60 * std.time.ns_per_s);
    sweeper.durable_scope = .cluster_shared;
    defer sweeper.deinit(alloc);
    var race = Race{ .store = &store, .registry = &sweeper };
    try std.testing.expectError(error.SessionLeaseLost, registry.stageValidated(alloc, try registry.mutation(alloc, txn_id, 7), &.{}, .{ .ptr = &race, .validate = Race.expire }));
    try std.testing.expectEqual(@as(usize, 0), try registry.renewOwnedLeases(alloc, 7, std.math.maxInt(u64)));
    try std.testing.expect((try leases.load(alloc, txn_id)) == null);
    try std.testing.expectError(error.SqlTransactionNotActive, registry.cloneSqlStaged(alloc, txn_id));
    try std.testing.expectError(error.SqlConnectionNotFound, load(&store, alloc, id, "alice", 7, 2));
    try std.testing.expect((try registry.getSqlState(alloc, txn_id)) == null);
}

test "HTTP connection reconciles expired uncertain attempts that never started execution" {
    const alloc = std.testing.allocator;
    var backend = @import("antfly_local_sources").storage_mem_backend.Backend.init(alloc, .{});
    defer backend.close();
    var native = try backend.runtimeStore(alloc, .{ .name = "sql-connection-uncertain-test" });
    defer native.deinit();
    var store = transactions.DurableSessionStore.initRuntime(alloc, &native);
    var registry = transactions.SessionRegistry.initWithLeaseTtl(&store, transactions.SessionLeaseStore.initFromDurable(&store), 60 * std.time.ns_per_s);
    registry.max_sessions = 1;
    defer registry.deinit(alloc);

    try reconcileExpired(&store, &registry, alloc, 1);
    var transaction_ids: [2][16]u8 = undefined;
    for ([_]bool{ false, true }, [_]u8{ 'a', 'b' }, &transaction_ids) |request_persisted, digit, *saved_id| {
        const id: [32]u8 = @splat(digit);
        const txn_id = transactions.newSessionTxnId(7);
        saved_id.* = txn_id;
        registry.durable_scope = if (request_persisted) .cluster_shared else .node_local;
        _ = try mutate(&store, .{ .create = .{ .id = id, .principal = "alice", .owner_node_id = 7, .expires_at_ms = 1000, .database = "main", .namespace = "public" } }, "alice", 7, 1);
        _ = try mutate(&store, .{ .begin = .{ .id = id, .expected_revision = 1, .txn_id = txn_id } }, "alice", 7, 2);
        _ = try registry.beginForPrincipalWithSettingsAndId(alloc, .{ .prepared_completion_only = request_persisted, .sql = .{ .database = "main", .namespace = "public", .isolation = .read_committed, .mode = .read_write } }, 7, "alice", &.{}, id, txn_id);
        _ = try mutate(&store, .{ .bind = .{ .id = id, .txn_id = txn_id } }, "alice", 7, 2);
        const guard = try registry.mutation(alloc, txn_id, 7);
        if (request_persisted) {
            var session = (try store.load(txn_id)).?;
            defer session.deinit(alloc);
            session.commit_body_digest = @splat(4);
            try store.saveForTest(session, null);
        }
        const reference: [16]u8 = @splat(digit);
        if (request_persisted) {
            try std.testing.expectError(error.CompletionUnavailable, store.pinCompletion(txn_id, reference));
            _ = try store.changeCompletionReference(txn_id, reference, false, null, .prepare);
        }
        if (request_persisted) _ = try mutate(&store, .{ .uncertain = .{ .id = id, .guard = guard } }, "alice", 7, 2);
        try reconcileExpired(&store, &registry, alloc, 999);
        var pending = try load(&store, alloc, id, "alice", 7, 999);
        defer pending.deinit();
        try std.testing.expectEqual(if (request_persisted) record.State.uncertain else .active, pending.value.state);
        try reconcileExpired(&store, &registry, alloc, 1000);
        try std.testing.expectError(error.SqlConnectionNotFound, load(&store, alloc, id, "alice", 7, 2));
        const disposition = (try registry.getStatusForPrincipal(alloc, txn_id, "alice")).?;
        try std.testing.expectEqual(transactions.SessionDisposition.aborted, disposition.disposition);
        try std.testing.expectEqual(@as(u64, 0), disposition.lease_expires_at);
        try std.testing.expect((try registry.getStatusForPrincipal(alloc, txn_id, "bob")) == null);
        try std.testing.expect((try store.load(txn_id)) == null);
        if (!request_persisted) try store.pinCompletion(txn_id, reference);
        try std.testing.expect(try store.completionReferenceSettled(txn_id, reference));
    }
    try std.testing.expectEqual(@as(usize, 2), try registry.cleanupExpiredSqlAbortReceipts(alloc, std.math.maxInt(u64)));
    for (transaction_ids, [_]u8{ 'c', 'd' }) |id, digit| {
        try std.testing.expect((try registry.getStatusForPrincipal(alloc, id, "alice")) == null);
        const delayed_reference: [16]u8 = @splat(digit);
        if (digit == 'c') {
            try store.pinCompletion(id, delayed_reference);
            try std.testing.expect(try store.completionReferenceSettled(id, delayed_reference));
        } else {
            try std.testing.expectError(error.SqlTransactionOutcomeUnknown, store.pinCompletion(id, delayed_reference));
            try std.testing.expect(!try store.completionSettled(id));
            try std.testing.expect(try store.completionReferenceSettled(id, @splat('b')));
        }
    }
}

test "HTTP connection reconciles a durable aborted coordinator decision" {
    const alloc = std.testing.allocator;
    var backend = @import("antfly_local_sources").storage_mem_backend.Backend.init(alloc, .{});
    defer backend.close();
    var native = try backend.runtimeStore(alloc, .{ .name = "sql-connection-abort-recovery-test" });
    defer native.deinit();
    var store = transactions.DurableSessionStore.initRuntime(alloc, &native);
    var registry = transactions.SessionRegistry.init(&store);
    defer registry.deinit(alloc);
    const id: [32]u8 = @splat('f');
    const txn_id = transactions.newSessionTxnId(7);
    _ = try mutate(&store, .{ .create = .{ .id = id, .principal = "alice", .owner_node_id = 7, .expires_at_ms = 1000, .database = "main", .namespace = "public" } }, "alice", 7, 1);
    _ = try mutate(&store, .{ .begin = .{ .id = id, .expected_revision = 1, .txn_id = txn_id } }, "alice", 7, 2);
    _ = try mutate(&store, .{ .bind = .{ .id = id, .txn_id = txn_id } }, "alice", 7, 2);
    var session: transactions.Session = .{
        .txn_id = txn_id,
        .owner_node_id = 7,
        .principal = try alloc.dupe(u8, "alice"),
        .connection_id = id,
        .begin_timestamp = 1,
        .last_touched_timestamp = 1,
        .sync_level = .propose,
        .commit_body_digest = @splat(4),
        .commit_execution_started = true,
        .sql = .{ .database = try alloc.dupe(u8, "main"), .namespace = try alloc.dupe(u8, "public"), .isolation = .read_committed, .mode = .read_write },
    };
    defer session.deinit(alloc);
    try store.saveForTest(session, null);
    registry.durable_scope = .cluster_shared;
    try std.testing.expect(try registry.adopt(alloc, txn_id, 7));
    var recovery = transactions.SessionRegistry.init(&store);
    defer recovery.deinit(alloc);
    recovery.durable_scope = .cluster_shared;
    try std.testing.expect(try recovery.adopt(alloc, txn_id, 8));
    try reconcileExpired(&store, &registry, alloc, 1001);
    var executing = try load(&store, alloc, id, "alice", 7, 2);
    try std.testing.expectEqual(record.State.active, executing.value.state);
    executing.deinit();
    _ = (try recovery.recordTerminalAbort(alloc, txn_id)) orelse return error.TestExpectedEqual;
    var proved = (try registry.getSqlState(alloc, txn_id)) orelse return error.TestExpectedEqual;
    try std.testing.expect(proved.terminal_abort);
    proved.deinit(alloc);
    var cold_reader = transactions.SessionRegistry.init(&store);
    defer cold_reader.deinit(alloc);
    var cold_details = (try cold_reader.getDetails(alloc, txn_id)) orelse return error.TestExpectedEqual;
    defer cold_details.deinit(alloc);
    try std.testing.expectEqual(transactions.SessionDisposition.aborted, cold_details.status.disposition);
    const status = try transactions.buildSessionStatusResponse(alloc, cold_details.status);
    defer alloc.free(status.transaction_id);
    try std.testing.expectEqualStrings("aborted", status.disposition);
    var response_arena = std.heap.ArenaAllocator.init(alloc);
    defer response_arena.deinit();
    const response_alloc = response_arena.allocator();
    const details_response = try transactions.buildSessionDetailsResponse(response_alloc, cold_details);
    const details_json = try std.json.Stringify.valueAlloc(response_alloc, details_response, .{});
    const metadata_openapi = @import("antfly_metadata_openapi");
    const generated_details = try std.json.parseFromSlice(metadata_openapi.TransactionSessionDetailsResponse, response_alloc, details_json, .{});
    try std.testing.expectEqualStrings("aborted", generated_details.value.disposition);
    const status_json = try std.json.Stringify.valueAlloc(response_alloc, status, .{});
    const generated_status = try std.json.parseFromSlice(metadata_openapi.TransactionSessionStatus, response_alloc, status_json, .{});
    try std.testing.expectEqualStrings("aborted", generated_status.value.disposition);
    var admission = RequestAdmission.init(1);
    {
        var held = admission.tryAcquireLease().?;
        defer held.release();
        try std.testing.expectError(error.SqlWriteCapacityUnavailable, loadReconciledWithAdmission(&store, &registry, alloc, id, "alice", 7, 2, &admission, .reconcile));
    }
    var reconciled = try loadReconciledWithAdmission(&store, &registry, alloc, id, "alice", 7, 2, &admission, .reconcile);
    defer reconciled.deinit();
    try std.testing.expectEqual(record.State.idle, reconciled.value.state);
    _ = try registry.cleanupExpired(alloc, std.math.maxInt(u64));
    try std.testing.expect((try registry.getSqlState(alloc, txn_id)) == null);
}

test "HTTP connection publishes only committed nonlocal settings on terminal proof" {
    const alloc = std.testing.allocator;
    var backend = @import("antfly_local_sources").storage_mem_backend.Backend.init(alloc, .{});
    defer backend.close();
    var native = try backend.runtimeStore(alloc, .{ .name = "sql-connection-settings-test" });
    defer native.deinit();
    var store = transactions.DurableSessionStore.initRuntime(alloc, &native);
    const id: [32]u8 = @splat('d');
    const txn_id = transactions.newSessionTxnId(7);
    _ = try mutate(&store, .{ .create = .{ .id = id, .principal = "alice", .owner_node_id = 7, .expires_at_ms = 1000, .database = "main", .namespace = "public" } }, "alice", 7, 1);
    _ = try mutate(&store, .{ .begin = .{ .id = id, .expected_revision = 1, .txn_id = txn_id } }, "alice", 7, 2);
    _ = try mutate(&store, .{ .bind = .{ .id = id, .txn_id = txn_id } }, "alice", 7, 2);
    var session: transactions.Session = .{
        .txn_id = txn_id,
        .owner_node_id = 7,
        .principal = try alloc.dupe(u8, "alice"),
        .connection_id = id,
        .begin_timestamp = 1,
        .last_touched_timestamp = 1,
        .sync_level = .propose,
        .commit_body_digest = @splat(4),
        .commit_execution_started = true,
        .sql = .{ .database = try alloc.dupe(u8, "main"), .namespace = try alloc.dupe(u8, "public"), .isolation = .read_committed, .mode = .read_write },
    };
    defer session.deinit(alloc);
    try session.setting_committed.append(alloc, .{ .identity = .{ .id = 17, .generation = 1 }, .value = .{ .integer = 5 } });
    try session.setting_active.append(alloc, .{ .identity = .{ .id = 17, .generation = 1 }, .value = .{ .integer = 9 } });
    try store.saveForTest(session, null);
    try std.testing.expectError(error.SqlTransactionOutcomeUnknown, mutate(&store, .{ .terminal = .{ .id = id, .txn_id = txn_id } }, "alice", 7, 2));
    var still_active = try load(&store, alloc, id, "alice", 7, 2);
    try std.testing.expectEqual(record.State.active, still_active.value.state);
    still_active.deinit();
    session.terminal_commit = .{ .status = .committed };
    try store.saveForTest(session, null);
    _ = try mutate(&store, .{ .terminal = .{ .id = id, .txn_id = txn_id } }, "alice", 7, 2);
    var committed = try load(&store, alloc, id, "alice", 7, 2);
    defer committed.deinit();
    try std.testing.expectEqual(record.State.idle, committed.value.state);
    try std.testing.expectEqual(@as(usize, 1), committed.value.overlay.len);
    try std.testing.expectEqual(@as(i64, 5), committed.value.overlay[0].value.integer);
}

test "HTTP sequence sessions persist issued values and fence discarded cache epochs without invalidating plans" {
    const alloc = std.testing.allocator;
    var backend = @import("antfly_local_sources").storage_mem_backend.Backend.init(alloc, .{});
    defer backend.close();
    var native = try backend.runtimeStore(alloc, .{ .name = "sql-sequence-session" });
    defer native.deinit();
    var store = transactions.DurableSessionStore.initRuntime(alloc, &native);
    const id: [32]u8 = @splat('a');
    _ = try mutate(&store, .{ .create = .{ .id = id, .principal = "alice", .owner_node_id = 7, .expires_at_ms = 1000, .database = "main", .namespace = "public" } }, "alice", 7, 1);
    const Identity = @import("antfly_local_sources").sql_sequence_session.Identity;
    const sequence_id: Identity = .{ .incarnation = @splat(2), .id = 9 };
    const values: @import("antfly_local_sources").sql_sequence_session.Snapshot = .{ .values = &.{.{ .identity = sequence_id, .value = 42 }}, .last = sequence_id };
    const update: Action = .{ .sequence_state = .{ .id = id, .generation = 1, .sequence_epoch = 1, .active_txn = null, .value = values } };
    _ = try mutate(&store, update, "alice", 7, 2);
    var prior = try load(&store, alloc, id, "alice", 7, 2);
    try std.testing.expectEqualDeep(values, prior.value.sequence_state);
    prior.deinit();
    store.fail_writes_for_test = true;
    try std.testing.expectError(error.InjectedSessionStoreFailure, mutate(&store, .{ .discard_sequences = id }, "alice", 7, 2));
    store.fail_writes_for_test = false;
    _ = try mutate(&store, .{ .discard_sequences = id }, "alice", 7, 2);
    try std.testing.expectError(error.SqlConnectionChanged, mutate(&store, update, "alice", 7, 2));
    var current = try load(&store, alloc, id, "alice", 7, 2);
    defer current.deinit();
    try std.testing.expectEqual(@as(u64, 1), current.value.generation);
    try std.testing.expectEqual(@as(u64, 2), current.value.sequence_epoch);
    try std.testing.expectEqual(@as(usize, 0), current.value.sequence_state.values.len);
    try std.testing.expect(current.value.sequence_state.last == null);
    try std.testing.expectError(error.SqlConnectionNotFound, mutate(&store, .{ .discard_sequences = id }, "bob", 7, 2));
}

test "HTTP connection directory preserves concurrent creates and closes" {
    const alloc = std.testing.allocator;
    var backend = @import("antfly_local_sources").storage_mem_backend.Backend.init(alloc, .{});
    defer backend.close();
    var native = try backend.runtimeStore(alloc, .{ .name = "sql-connection-race-test" });
    defer native.deinit();
    var store = transactions.DurableSessionStore.initRuntime(alloc, &native);
    const Worker = struct {
        fn run(shared: *transactions.DurableSessionStore, id: [32]u8, closing: bool, failure: *?anyerror) void {
            const action: Action = if (closing) .{ .close = id } else .{ .create = .{
                .id = id,
                .principal = "alice",
                .owner_node_id = 7,
                .expires_at_ms = 1000,
                .database = "main",
                .namespace = "public",
            } };
            _ = mutate(shared, action, "alice", 7, 1) catch |err| {
                failure.* = err;
                return;
            };
        }
    };
    var ids: [16][32]u8 = undefined;
    for (&ids, 0..) |*id, index| _ = try std.fmt.bufPrint(id, "{x:0>32}", .{index + 1});
    for (0..8) |_| {
        for ([_]bool{ false, true }) |closing| {
            var failures: [16]?anyerror = @splat(null);
            var group: std.Io.Group = .init;
            defer group.cancel(std.testing.io);
            for (ids, 0..) |id, index| try group.concurrent(std.testing.io, Worker.run, .{ &store, id, closing, &failures[index] });
            try group.await(std.testing.io);
            for (failures) |failure| if (failure) |err| return err;
            var txn = try native.beginRead();
            defer txn.abort();
            const entries = try copyDirectoryTxn(&txn, alloc);
            defer alloc.free(entries);
            try std.testing.expectEqual(@as(usize, if (closing) 0 else ids.len), entries.len);
            if (!closing) for (ids) |id| {
                var connection = try load(&store, alloc, id, "alice", 7, 1);
                connection.deinit();
            };
        }
    }
}

test "HTTP connection keeps pgwire TEMP reads bound to the live socket and enrolled generation" {
    const a = std.testing.allocator;
    var arena = std.heap.ArenaAllocator.init(a);
    defer arena.deinit();
    const scratch = arena.allocator();
    const authority = @import("../../../system_catalog/lock_authority.zig");
    const producer = @import("command_producer.zig");
    const Fixture = struct {
        id: [32]u8,
        command: []const u8,
        connection: []const u8,

        pub fn get(self: *const @This(), key: []const u8) anyerror![]const u8 {
            if (!std.mem.endsWith(u8, key, &self.id)) return error.NotFound;
            return if (std.mem.startsWith(u8, key, record.prefix)) self.connection else self.command;
        }
    };
    const connection: record.Record = .{ .id = @splat('a'), .wire_epoch = @splat(1), .principal = "alice", .owner_node_id = 0, .expires_at_ms = 1000, .database = "main", .namespace = "public" };
    const owner = try @import("../catalog/relation_lifetimes.zig").ownerFromConnection(connection, @splat(1), 0);
    var command: producer.Record = .{
        .principal = "alice",
        .instance = @splat(1),
        .actor = .{ .session_user = .bootstrap, .credential = "" },
        .registration = .{ .connection = connection.id, .nonce = @splat(2), .standalone = true, .lease = .{ .backend = .{ .incarnation = @splat(3), .id = @splat(4), .fence = 1 }, .node = 0, .database = 1, .principal = try authority.principalDigest(a, .bootstrap), .expires_at_ms = 900 } },
        .phase = .idle,
        .temporary_owner = owner,
    };
    var txn: Fixture = .{ .id = connection.id, .command = try std.json.Stringify.valueAlloc(scratch, command, .{}), .connection = try std.json.Stringify.valueAlloc(scratch, connection, .{}) };
    const current: WireTemporaryRead = .{ .id = connection.id, .principal = "alice", .node = 0, .instance = @splat(1), .database = "main", .now_ms = 100 };
    try std.testing.expect((try current.captureTxn(a, &txn)).?.eql(owner));

    var other = current;
    other.id = @splat('b');
    try std.testing.expect(try other.captureTxn(a, &txn) == null);
    other = current;
    other.principal = "mallory";
    try std.testing.expectError(error.SqlConnectionNotFound, other.captureTxn(a, &txn));
    other = current;
    other.database = "foreign";
    try std.testing.expectError(error.SqlTemporaryRelationNotOwned, other.captureTxn(a, &txn));
    other = current;
    other.instance = @splat(2);
    try std.testing.expectError(error.SqlTemporaryRelationNotOwned, other.captureTxn(a, &txn));
    other = current;
    other.now_ms = 900;
    try std.testing.expectError(error.SqlConnectionBusy, other.captureTxn(a, &txn));

    command.recovery = true;
    txn.command = try std.json.Stringify.valueAlloc(scratch, command, .{});
    try std.testing.expectError(error.SqlConnectionBusy, current.captureTxn(a, &txn));
    command.recovery = false;
    txn.command = try std.json.Stringify.valueAlloc(scratch, command, .{});
    var successor = connection;
    successor.generation += 1;
    txn.connection = try std.json.Stringify.valueAlloc(scratch, successor, .{});
    try std.testing.expectError(error.SqlTemporaryRelationNotOwned, current.captureTxn(a, &txn));
    command.temporary_owner = null;
    command.temporary_retirement = .{ .owner = owner };
    txn.command = try std.json.Stringify.valueAlloc(scratch, command, .{});
    try std.testing.expect(try current.captureTxn(a, &txn) == null);
}

test "pgwire notifications renew only the live socket epoch without changing SQL lifecycle revisions" {
    const a = std.testing.allocator;
    var backend = @import("antfly_local_sources").storage_mem_backend.Backend.init(a, .{});
    defer backend.close();
    var native = try backend.runtimeStore(a, .{ .name = "wire-notification-liveness" });
    defer native.deinit();
    var store = transactions.DurableSessionStore.initRuntime(a, &native);
    const id: [32]u8 = @splat('a');
    const epoch: [16]u8 = @splat(7);
    _ = try mutate(&store, .{ .create = .{ .id = id, .principal = "alice", .owner_node_id = 7, .expires_at_ms = record.ttl_ms, .wire_epoch = epoch, .database = "main", .namespace = "public" } }, "alice", 7, 0);
    try std.testing.expectError(error.SqlConnectionChanged, keepWireAlive(&store, a, id, "alice", 7, @splat(8), record.ttl_ms / 2, null));
    try keepWireAlive(&store, a, id, "alice", 7, epoch, record.ttl_ms / 2, null);
    var current = try load(&store, a, id, "alice", 7, record.ttl_ms + 1);
    defer current.deinit();
    try std.testing.expectEqual(record.ttl_ms + record.ttl_ms / 2, current.value.expires_at_ms);
    try std.testing.expectEqual(@as(u64, 1), current.value.revision);
    try std.testing.expectEqual(@as(u64, 1), current.value.generation);
    try keepWireAlive(&store, a, id, "alice", 7, epoch, current.value.expires_at_ms + 1, std.time.ns_per_min);
    var renewed = try load(&store, a, id, "alice", 7, current.value.expires_at_ms + 2);
    defer renewed.deinit();
    try std.testing.expectEqual(current.value.expires_at_ms + 1 + std.time.ms_per_min, renewed.value.expires_at_ms);
    try std.testing.expectEqual(record.ttl_ms, wireTtlMs(2 * std.time.ns_per_hour));
    try std.testing.expectError(error.SqlConnectionNotFound, keepWireAlive(&store, a, id, "bob", 7, epoch, record.ttl_ms, null));
}

test "HTTP connection publishes terminal detachment once across lost replies and cold replay without releasing a successor" {
    const a = std.testing.allocator;
    const Native = @import("antfly_local_sources").storage_docstore.DocStore;
    const Helper = struct {
        fn bytes(native: *Native, alloc: std.mem.Allocator, id: [32]u8) ![]u8 {
            var read = try native.beginReadTxn();
            defer read.abort();
            return alloc.dupe(u8, try read.get(&try record.key(&id)));
        }
    };
    var tmp = std.testing.tmpDir(.{});
    defer tmp.cleanup();
    for ([_]bool{ true, false }) |aborted| {
        const path = try std.fmt.allocPrintSentinel(a, ".zig-cache/tmp/{s}/terminal-detach-{any}", .{ tmp.sub_path, aborted }, 0);
        defer a.free(path);
        var primary = try Native.open(a, path.ptr, .{});
        var live = true;
        defer if (live) primary.close();
        var store = transactions.DurableSessionStore.init(a, &primary);
        defer store.deinitVolatilePayloads();
        const connection: [32]u8 = @splat('a');
        const id: [16]u8 = @splat(31);
        const terminal: Action = .{ .terminal = .{ .id = connection, .txn_id = id } };
        _ = try mutate(&store, .{ .create = .{ .id = connection, .principal = "alice", .owner_node_id = 7, .expires_at_ms = 1000, .database = "main", .namespace = "public" } }, "alice", 7, 1);
        const initial = [_]settings.OverlayEntry{.{ .identity = .{ .id = 17, .generation = 1 }, .value = .{ .integer = 10 } }};
        _ = try mutate(&store, .{ .overlay = .{ .id = connection, .expected_revision = 1, .entries = &initial } }, "alice", 7, 2);
        _ = try mutate(&store, .{ .begin = .{ .id = connection, .expected_revision = 2, .txn_id = id } }, "alice", 7, 2);
        _ = try mutate(&store, .{ .bind = .{ .id = connection, .txn_id = id } }, "alice", 7, 2);
        var session: transactions.Session = .{
            .txn_id = id,
            .owner_node_id = 7,
            .principal = try a.dupe(u8, "alice"),
            .connection_id = connection,
            .begin_timestamp = 1,
            .last_touched_timestamp = 1,
            .sync_level = .propose,
            .commit_body_digest = @splat(4),
            .commit_execution_started = true,
            .sql = .{ .database = try a.dupe(u8, "main"), .namespace = try a.dupe(u8, "public"), .isolation = .read_committed, .mode = .read_write },
        };
        defer session.deinit(a);
        try session.setting_committed.append(a, .{ .identity = .{ .id = 17, .generation = 1 }, .value = .{ .integer = 5 } });
        try store.saveForTest(session, null);
        try std.testing.expectError(error.SqlTransactionOutcomeUnknown, mutate(&store, terminal, "alice", 7, 2));
        {
            var registry = transactions.SessionRegistry.init(&store);
            defer registry.deinit(a);
            if (aborted) _ = (try registry.recordTerminalAbort(a, id)).? else _ = (try registry.recordTerminalCommit(a, id, .committed, null, null)).?;
        }
        const active_bytes = try Helper.bytes(&primary, a, connection);
        defer a.free(active_bytes);
        // Real native writer rollback after staging a valid detach must leave
        // both attachment and overlay untouched; no completion is fabricated.
        {
            var writer = try primary.beginWriteTxn();
            defer writer.abort();
            _ = try mutateTxn(&store, &writer, a, terminal, "alice", 7, 2, null, false);
            var staged = try record.loadTxn(&writer, a, &connection);
            defer staged.deinit();
            try std.testing.expectEqual(record.State.idle, staged.value.state);
        }
        const after_abort = try Helper.bytes(&primary, a, connection);
        defer a.free(after_abort);
        try std.testing.expectEqualStrings(active_bytes, after_abort);
        store.fail_writes_for_test = true;
        try std.testing.expectError(error.InjectedSessionStoreFailure, mutate(&store, terminal, "alice", 7, 2));
        store.fail_writes_for_test = false;
        _ = try mutate(&store, terminal, "alice", 7, 2); // Accept; lose its reply.
        var detached = try load(&store, a, connection, "alice", 7, 2);
        try std.testing.expectEqual(record.State.idle, detached.value.state);
        try std.testing.expectEqual(@as(i64, if (aborted) 10 else 5), detached.value.overlay[0].value.integer);
        const revision = detached.value.revision;
        detached.deinit();
        const newer = [_]settings.OverlayEntry{.{ .identity = .{ .id = 17, .generation = 1 }, .value = .{ .integer = 99 } }};
        _ = try mutate(&store, .{ .overlay = .{ .id = connection, .expected_revision = revision, .entries = &newer } }, "alice", 7, 2);
        const idle_bytes = try Helper.bytes(&primary, a, connection);
        defer a.free(idle_bytes);
        _ = try mutate(&store, terminal, "alice", 7, 2);
        const warm = try Helper.bytes(&primary, a, connection);
        defer a.free(warm);
        try std.testing.expectEqualStrings(idle_bytes, warm);
        store.deinitVolatilePayloads();
        primary.close();
        live = false;
        primary = try Native.open(a, path.ptr, .{});
        live = true;
        store = transactions.DurableSessionStore.init(a, &primary);
        _ = try mutate(&store, terminal, "alice", 7, 2);
        const cold = try Helper.bytes(&primary, a, connection);
        defer a.free(cold);
        try std.testing.expectEqualStrings(idle_bytes, cold);
        const other_connection: [32]u8 = @splat('b');
        _ = try mutate(&store, .{ .create = .{ .id = other_connection, .principal = "alice", .owner_node_id = 7, .expires_at_ms = 1000, .database = "main", .namespace = "public" } }, "alice", 7, 2);
        // Even a genuine terminal session cannot detach another connection.
        try std.testing.expectError(error.SqlTransactionOutcomeUnknown, mutate(&store, .{ .terminal = .{ .id = other_connection, .txn_id = id } }, "alice", 7, 2));
        try std.testing.expectError(error.SqlConnectionNotFound, mutate(&store, terminal, "bob", 7, 2));
        try std.testing.expectError(error.SqlConnectionWrongOwner, mutate(&store, terminal, "alice", 8, 2));
        try std.testing.expectError(error.SqlTransactionOutcomeUnknown, mutate(&store, .{ .terminal = .{ .id = connection, .txn_id = @splat(99) } }, "alice", 7, 2));
        var idle = try load(&store, a, connection, "alice", 7, 2);
        const successor: [16]u8 = @splat(32);
        const begin: Action = .{ .begin = .{ .id = connection, .expected_revision = idle.value.revision, .txn_id = successor } };
        idle.deinit();
        _ = try mutate(&store, begin, "alice", 7, 2);
        _ = try mutate(&store, .{ .bind = .{ .id = connection, .txn_id = successor } }, "alice", 7, 2);
        const successor_bytes = try Helper.bytes(&primary, a, connection);
        defer a.free(successor_bytes);
        try std.testing.expectError(error.SqlConnectionBusy, mutate(&store, terminal, "alice", 7, 2));
        const unchanged = try Helper.bytes(&primary, a, connection);
        defer a.free(unchanged);
        try std.testing.expectEqualStrings(successor_bytes, unchanged);
    }
}

const ConnectionCompareHost = struct {
    const local = @import("antfly_local_sources");
    const records = @import("../../../metadata/transaction_session_record.zig");
    physical: *local.storage_backend_erased.Store,
    competitor: ?*local.storage_backend_erased.Store = null,
    directory_race: ?struct { peer: *transactions.DurableSessionStore, action: Action } = null,
    cancel_on_rejection: ?*std.atomic.Value(bool) = null,
    reject_next: usize = 0,
    refuse_next: ?anyerror = null,
    rejected: usize = 0,
    proposals: usize = 0,
    lose_reply: bool = false,
    lose_before_apply: bool = false,
    confirmation_fault: ?struct { err: anyerror, remaining: usize, armed: bool = false } = null,
    reads: usize = 0,
    read_deadline: ?u64 = null,
    proposal_deadline: ?u64 = null,
    fn read(ptr: *anyopaque, _: std.mem.Allocator, context: local.api_operation.RequestContext) !local.storage_backend_erased.ReadTxn {
        const self: *@This() = @ptrCast(@alignCast(ptr));
        self.reads += 1;
        self.read_deadline = context.deadline_ns;
        if (self.confirmation_fault) |*fault| {
            if (fault.armed and fault.remaining != 0) {
                fault.remaining -= 1;
                return fault.err;
            }
        }
        return self.physical.beginRead();
    }
    fn term(_: *anyopaque, _: local.api_operation.RequestContext) !?u64 {
        return 1;
    }
    fn propose(ptr: *anyopaque, bytes: []const u8, _: u64, submitted: *bool, context: local.api_operation.RequestContext) !bool {
        const self: *@This() = @ptrCast(@alignCast(ptr));
        self.proposals += 1;
        self.proposal_deadline = context.deadline_ns;
        if (self.refuse_next) |err| {
            self.refuse_next = null;
            return err;
        }
        if (self.reject_next > 0) {
            self.reject_next -= 1;
            if (self.cancel_on_rejection) |signal| signal.store(true, .release);
            return false;
        }
        submitted.* = true;
        if (self.lose_before_apply) return error.TestLostReply;
        if (self.directory_race) |race| {
            self.directory_race = null;
            _ = try mutate(race.peer, race.action, "bob", 8, 1);
        }
        if (self.competitor) |other| {
            self.competitor = null;
            var seed = try other.beginWrite();
            errdefer seed.abort();
            try seed.put(records.count_key, &(@as([8]u8, @splat(0))));
            try seed.commit();
        }
        const applied = blk: {
            var txn = try self.physical.beginWrite();
            errdefer txn.abort();
            const ok = try records.apply(&txn, std.testing.allocator, 7, bytes);
            try txn.commit();
            break :blk ok;
        };
        if (!applied) self.rejected += 1;
        if (self.lose_reply) {
            if (self.confirmation_fault) |*fault| fault.armed = true;
            return error.TestLostReply;
        }
        return applied;
    }
};

test "HTTP connection pgwire notification identity recovers only the exact PID and active command" {
    const local = @import("antfly_local_sources");
    const commands = @import("command_producer.zig");
    const locks = @import("../../../system_catalog/lock_authority.zig");
    const a = std.testing.allocator;
    var backend = local.storage_mem_backend.Backend.init(a, .{});
    defer backend.close();
    var physical = try backend.runtimeStore(a, .{ .name = "wire-notification" });
    defer physical.deinit();
    var host: ConnectionCompareHost = .{ .physical = &physical };
    var replicated: @import("../../../metadata/transaction_session_store.zig").Store = .{
        .host = .{ .ptr = &host, .controlled_read = ConnectionCompareHost.read, .term = ConnectionCompareHost.term, .propose = ConnectionCompareHost.propose },
        .group = 7,
    };
    var logical = replicated.runtime(a);
    defer logical.deinit();
    var store = transactions.DurableSessionStore.initRuntime(a, &logical);
    store.routing_access = .{ .ptr = &replicated, .vtable = &.{ .read = @TypeOf(replicated).readControlled, .write = @TypeOf(replicated).writeControlled } };
    const now = @import("antfly_platform").time.realtimeNs() / std.time.ns_per_ms;
    const instance: [16]u8 = @splat(2);
    const value: record.Record = .{
        .id = @import("../execution/resource_routing.zig").encode(7, @splat(1)),
        .principal = "reader",
        .principal_instance = @as([16]u8, @splat(1)),
        .wire_epoch = instance,
        .owner_node_id = 7,
        .expires_at_ms = now + record.ttl_ms,
        .database = "main",
        .namespace = "public",
    };
    try createWire(&store, value, now, .{});
    const registration: locks.scopes.Registration = .{
        .connection = value.id,
        .group = 7,
        .nonce = @splat(2),
        .standalone = false,
        .lease = .{ .backend = .{ .incarnation = @splat(3), .id = @splat(4), .fence = 1 }, .node = 7, .database = 1, .principal = try locks.principalDigest(a, .bootstrap), .expires_at_ms = now + commands.execution_lease_ms },
    };
    const Native = struct {
        snapshot: locks.Snapshot,
        fn read(ptr: *anyopaque, alloc: std.mem.Allocator, input: @import("../../../system_catalog/server_call.zig").Call) ![]u8 {
            if (input != .sql_lock_read) return error.UnexpectedCall;
            const self: *@This() = @ptrCast(@alignCast(ptr));
            return std.json.Stringify.valueAlloc(alloc, self.snapshot, .{});
        }
    };
    var native: Native = .{ .snapshot = .{ .group = 7, .incarnation = registration.lease.backend.incarnation, .standalone = false, .head = 0, .scope = .{ .registration = registration }, .owner = .{ .lease = registration.lease }, .next_work = null } };
    var canceled: std.atomic.Value(bool) = .init(false);
    const admission: RoutingContext = .{ .deadline_ns = std.math.maxInt(u64), .cancellation = .fromAtomic(&canceled) };
    const port: commands.Port = .{ .ptr = &native, .call = Native.read, .journal_context = &admission };
    try commands.createControlled(&store, value.principal, registration, .{ .session_user = .bootstrap, .credential = "" }, instance, 0, @splat(5), now, 0, admission);
    try std.testing.expectEqual(admission.deadline_ns, host.proposal_deadline);
    var registering = (try commands.load(&store, a, value.id)).?;
    defer registering.deinit();
    try commands.advance(&store, a, value.principal, registering.value, instance, now, @splat(6), port);
    var idle = (try commands.load(&store, a, value.id)).?;
    defer idle.deinit();
    // A proved compare rejection normally retries. If the socket was
    // canceled, the original request must not claim the next ticket.
    const before_begin = host.proposals;
    host.reject_next = 1;
    host.cancel_on_rejection = &canceled;
    try std.testing.expectError(error.Canceled, commands.beginObserved(&store, a, value.principal, idle.value, instance, .{ .sequence = 1, .executor = instance, .nonce = @splat(21) }, @splat(22), @splat(23), now, port));
    try std.testing.expectEqual(before_begin + 1, host.proposals);
    try std.testing.expectEqual(admission.deadline_ns, host.proposal_deadline);
    host.cancel_on_rejection = null;
    canceled.store(false, .release);
    const ticket = try commands.beginObserved(&store, a, value.principal, idle.value, instance, .{ .sequence = 1, .executor = instance, .nonce = @splat(7) }, @splat(8), @splat(9), now, port);
    try std.testing.expectEqual(admission.deadline_ns, host.proposal_deadline);
    native.snapshot.scope.?.command = ticket.command;
    var beginning = (try commands.load(&store, a, value.id)).?;
    defer beginning.deinit();
    try commands.advance(&store, a, value.principal, beginning.value, instance, now, @splat(10), port);
    var ready = (try commands.load(&store, a, value.id)).?;
    defer ready.deinit();
    const fence = try commands.takeForDelivery(&store, value.principal, ready.value, instance, ticket, null, now, admission);
    try std.testing.expectEqual(admission.deadline_ns, host.proposal_deadline);
    var context = admission;
    context.sql_command_fence = &fence;
    host.read_deadline = null;
    var active = try loadControlled(&store, a, value.id, value.principal, 7, now, &fence, context);
    defer active.deinit();
    try std.testing.expectEqual(context.deadline_ns, host.read_deadline);

    const frame: @import("advisory_execution.zig").Frame = .{
        .connection = value.id,
        .source = &store,
        .principal = value.principal,
        .actor = .{ .session_user = .bootstrap, .credential = "" },
        .fence = fence,
        .instance = instance,
    };
    const before_load = host.reads;
    var bound = try loadExecuting(&frame, a, 7, now, context);
    defer bound.connection.deinit();
    try std.testing.expectEqualDeep(registration, bound.registration);
    try std.testing.expectEqualDeep(value, bound.connection.value);
    try std.testing.expectEqual(before_load + 1, host.reads);
    try std.testing.expectEqual(context.deadline_ns, host.read_deadline);
    var changed_actor = frame;
    changed_actor.actor.credential = "different";
    try std.testing.expectError(error.SqlConnectionChanged, loadExecuting(&changed_actor, a, 7, now, context));
    var changed_instance = frame;
    changed_instance.instance[0] ^= 1;
    try std.testing.expectError(error.SqlConnectionBusy, loadExecuting(&changed_instance, a, 7, now, context));
    var changed_ticket = frame;
    changed_ticket.fence.command.nonce[0] ^= 1;
    try std.testing.expectError(error.SqlConnectionChanged, loadExecuting(&changed_ticket, a, 7, now, context));
    try std.testing.expectError(error.SqlConnectionBusy, loadExecuting(&frame, a, 7, registration.lease.expires_at_ms, context));
    try std.testing.expectEqual(before_load + 5, host.reads);

    const before = host.proposals;
    host.lose_before_apply = true;
    try std.testing.expectError(error.SessionWriteOutcomeUnknown, bindWireNotification(&store, value, 41, now, context));
    try std.testing.expectEqual(before + 1, host.proposals);
    host.lose_before_apply = false;
    // A definite comparison rejection permits another attempt with the
    // same ticket. Its lost reply must be reconciled without a third edit.
    host.reject_next = 1;
    host.lose_reply = true;
    host.confirmation_fault = .{ .err = error.ReadIndexTimeout, .remaining = 2 };
    try std.testing.expect(try bindWireNotification(&store, value, 42, now, context));
    try std.testing.expectEqual(0, host.confirmation_fault.?.remaining);
    try std.testing.expectEqual(before + 3, host.proposals);
    try std.testing.expectEqual(context.deadline_ns, host.read_deadline);
    var other = fence;
    other.command.nonce = @splat(12);
    {
        var txn = try logical.beginRead();
        defer txn.abort();
        try std.testing.expect(try confirmWireNotification(&txn, a, value, 42, &fence));
        try std.testing.expect(!try confirmWireNotification(&txn, a, value, 41, &fence));
        var changed = value;
        changed.principal_instance = @as([16]u8, @splat(11));
        try std.testing.expect(!try confirmWireNotification(&txn, a, changed, 42, &fence));
        try std.testing.expectError(error.SqlConnectionBusy, confirmWireNotification(&txn, a, value, 42, &other));
    }
    var verified = try loadControlled(&store, a, value.id, value.principal, 7, now, &fence, context);
    defer verified.deinit();
    try std.testing.expectEqual(@as(?i32, 42), verified.value.notification_pid);
    try std.testing.expectError(error.SqlConnectionBusy, loadControlled(&store, a, value.id, value.principal, 7, now, &other, context));
    try std.testing.expectError(error.DeadlineExceeded, loadControlled(&store, a, value.id, value.principal, 7, now, &fence, .{ .deadline_ns = 0 }));
    try std.testing.expectEqual(context.deadline_ns, host.read_deadline);

    // A missing BEGIN acknowledgement may be resolved only under the
    // still-executing ticket. Reopening a failed read must keep its budget.
    const before_attachment = host.proposals;
    const begin: Action = .{ .begin = .{ .id = value.id, .expected_revision = verified.value.revision, .txn_id = transactions.newSessionTxnId(7) } };
    host.confirmation_fault = .{ .err = error.ReadIndexTimeout, .remaining = 2 };
    _ = try mutateCommandControlled(&store, begin, value.principal, 7, now, &fence, context);
    try std.testing.expectEqual(0, host.confirmation_fault.?.remaining);
    try std.testing.expectEqual(before_attachment + 1, host.proposals);
    try std.testing.expectEqual(context.deadline_ns, host.read_deadline);
    var attached = try logical.beginRead();
    defer attached.abort();
    const expected = try attached.get(&(try record.key(&value.id)));
    try std.testing.expect(try attachmentAtCut(&store, &logical, value.id, expected, context, &fence));
    try std.testing.expectError(error.SqlConnectionBusy, attachmentAtCut(&store, &logical, value.id, expected, context, &other));
    try std.testing.expect(!try attachmentAtCut(&store, &logical, value.id, "different", context, &fence));
    try std.testing.expectEqual(before_attachment + 1, host.proposals);
}

test "HTTP connection recovers only an exact committed pgwire startup after a lost reply" {
    const local = @import("antfly_local_sources");
    const routing = @import("../execution/resource_routing.zig");
    const a = std.testing.allocator;
    var backend = local.storage_mem_backend.Backend.init(a, .{});
    defer backend.close();
    var physical = try backend.runtimeStore(a, .{ .name = "wire-enrollment" });
    defer physical.deinit();
    var host: ConnectionCompareHost = .{ .physical = &physical, .lose_reply = true };
    var replicated: @import("../../../metadata/transaction_session_store.zig").Store = .{
        .host = .{ .ptr = &host, .controlled_read = ConnectionCompareHost.read, .term = ConnectionCompareHost.term, .propose = ConnectionCompareHost.propose },
        .group = 7,
    };
    var logical = replicated.runtime(a);
    defer logical.deinit();
    var store = transactions.DurableSessionStore.initRuntime(a, &logical);
    store.routing_access = .{ .ptr = &replicated, .vtable = &.{ .read = @TypeOf(replicated).readControlled, .write = @TypeOf(replicated).writeControlled } };
    const now = @import("antfly_platform").time.realtimeNs() / std.time.ns_per_ms;
    const value: record.Record = .{
        .id = routing.encode(7, @splat(1)),
        .principal = "reader",
        .principal_instance = @as([16]u8, @splat(1)),
        .wire_epoch = @as([16]u8, @splat(2)),
        .owner_node_id = 7,
        .expires_at_ms = now + record.ttl_ms,
        .database = "main",
        .namespace = "public",
    };
    const context: RoutingContext = .{ .deadline_ns = std.math.maxInt(u64) };
    host.confirmation_fault = .{ .err = error.QuorumUnavailable, .remaining = 2 };
    try createWire(&store, value, now, context);
    try std.testing.expectEqual(0, host.confirmation_fault.?.remaining);
    try std.testing.expectEqual(@as(usize, 1), host.proposals);
    try std.testing.expectEqual(context.deadline_ns, host.read_deadline);
    {
        // The replicated store prefixes physical keys with the metadata
        // group. Exercise the same logical view used by recovery.
        var txn = try logical.beginRead();
        defer txn.abort();
        try std.testing.expect(try confirmWireCreation(&txn, a, value));
        for (0..6) |i| {
            var changed = value;
            switch (i) {
                0 => changed.principal_instance = @as([16]u8, @splat(3)),
                1 => changed.wire_epoch = @as([16]u8, @splat(3)),
                2 => changed.database = "other",
                3 => changed.expires_at_ms += 1,
                4 => changed.revision += 1,
                5 => changed.notification_pid = 23,
                else => unreachable,
            }
            try std.testing.expect(!try confirmWireCreation(&txn, a, changed));
        }
    }
    var absent = value;
    absent.id = routing.encode(7, @splat(4));
    host.lose_before_apply = true;
    try std.testing.expectError(error.SessionWriteOutcomeUnknown, createWire(&store, absent, now, context));
    try std.testing.expectEqual(@as(usize, 2), host.proposals);
    try std.testing.expectError(error.DeadlineExceeded, createWire(&store, absent, now, .{ .deadline_ns = 0 }));
    try std.testing.expectEqual(@as(usize, 2), host.proposals);
    // A rejected directory compare can be retried. If the next attempt
    // loses its reply, only a matching record can complete that startup.
    // Neither result permits a third submission, even with budget left.
    for ([_]bool{ false, true }, 0..) |applied, i| {
        var raced = value;
        raced.id = routing.encode(7, @splat(@intCast(5 + i)));
        host.reject_next = 1;
        host.lose_before_apply = !applied;
        const before = host.proposals;
        if (applied) {
            try createWire(&store, raced, now, context);
        } else {
            try std.testing.expectError(error.SessionWriteOutcomeUnknown, createWire(&store, raced, now, context));
        }
        try std.testing.expectEqual(before + 2, host.proposals);
        try std.testing.expectEqual(context.deadline_ns, host.read_deadline);
    }
    // An exhausted or non-transient probe preserves uncertainty. Neither
    // situation permits another compare, even when the write took effect.
    for ([_]anyerror{ error.NotLeader, error.Canceled, error.CorruptRecord }, 0..) |err, i| {
        var pending = value;
        pending.id = routing.encode(7, @splat(@intCast(7 + i)));
        host.confirmation_fault = .{ .err = err, .remaining = 12 };
        defer host.confirmation_fault = null;
        const before = host.proposals;
        try std.testing.expectError(error.SessionWriteOutcomeUnknown, createWire(&store, pending, now, context));
        try std.testing.expectEqual(before + 1, host.proposals);
        try std.testing.expectEqual(@as(usize, if (err == error.NotLeader) 4 else 11), host.confirmation_fault.?.remaining);
        try std.testing.expectEqual(context.deadline_ns, host.read_deadline);
    }
    {
        const held = store.mutationMutex();
        try std.testing.expect(held.tryLock());
        defer held.unlock();
        try std.testing.expectError(error.DeadlineExceeded, lockMutation(&store, .{ .deadline_ns = 0 }));
    }
    {
        var txn = try logical.beginWrite();
        defer txn.abort();
        try std.testing.expect(try confirmWireCreation(&txn, a, value));
        try routing.deleteOwnership(&txn, .connection, &value.id);
        try std.testing.expect(!try confirmWireCreation(&txn, a, value));
        try routing.putOwnership(&txn, .connection, &value.id, 8);
        try std.testing.expect(!try confirmWireCreation(&txn, a, value));
    }
    {
        var txn = try logical.beginWrite();
        defer txn.abort();
        try std.testing.expect(try confirmWireCreation(&txn, a, value));
        try txn.put(directory_key, "{}");
        try std.testing.expect(!try confirmWireCreation(&txn, a, value));
    }
    host.lose_before_apply = false;
    host.lose_reply = false;
    const before_renewal = host.proposals;
    try keepWireAliveControlled(&store, a, value.id, value.principal, 7, value.wire_epoch.?, now + record.ttl_ms / 2, null, context);
    try std.testing.expectEqual(before_renewal + 1, host.proposals);
    try std.testing.expectEqual(context.deadline_ns, host.read_deadline);
    try std.testing.expectEqual(context.deadline_ns, host.proposal_deadline);
}

test "HTTP connection recovers BEGIN count contention without replaying lost replies" {
    const local = @import("antfly_local_sources");
    const Host = ConnectionCompareHost;
    const a = std.testing.allocator;
    var backend = local.storage_mem_backend.Backend.init(a, .{});
    defer backend.close();
    var physical = try backend.runtimeStore(a, .{ .name = "begin-contention" });
    defer physical.deinit();
    var host: Host = .{ .physical = &physical };
    var replicated: @import("../../../metadata/transaction_session_store.zig").Store = .{
        .host = .{ .ptr = &host, .controlled_read = Host.read, .term = Host.term, .propose = Host.propose },
        .group = 7,
    };
    var logical = replicated.runtime(a);
    defer logical.deinit();
    var store = transactions.DurableSessionStore.initRuntime(a, &logical);
    var registry = transactions.SessionRegistry.initWithOptions(&store, transactions.SessionLeaseStore.initFromDurable(&store), 30 * std.time.ns_per_s, null, 8, null);
    defer registry.deinit(a);
    const id: [32]u8 = @splat('d');
    const txn_id = transactions.newSessionTxnId(7);
    _ = try mutate(&store, .{ .create = .{ .id = id, .principal = "alice", .owner_node_id = 7, .expires_at_ms = 1000, .database = "main", .namespace = "public" } }, "alice", 7, 1);
    _ = try mutate(&store, .{ .begin = .{ .id = id, .expected_revision = 1, .txn_id = txn_id } }, "alice", 7, 2);
    // A second gateway serializes its own writes independently while
    // proposing against the same physical metadata group.
    var peer: @TypeOf(replicated) = .{ .host = replicated.host, .group = replicated.group };
    var remote = peer.runtime(a);
    defer remote.deinit();
    host.competitor = &remote;
    // The first proposal cannot start, the next loses a comparison with
    // the competitor. Both refusals must preserve the original BEGIN ID.
    host.refuse_next = error.QuorumUnavailable;
    _ = try registry.beginForPrincipalWithSettingsAndId(a, .{ .sql = .{ .database = "main", .namespace = "public", .isolation = .read_committed, .mode = .read_write } }, 7, "alice", &.{}, id, txn_id);
    try std.testing.expectEqual(@as(usize, 1), host.rejected);
    {
        // Completion re-reads the durable decision through the same routing
        // boundary. Retain its absolute deadline across the remote lookup.
        store.routing_access = .{ .ptr = &replicated, .vtable = &.{ .read = @TypeOf(replicated).readControlled, .write = @TypeOf(replicated).writeControlled } };
        defer store.routing_access = null;
        const deadline = std.math.maxInt(u64);
        var observed = (try store.loadIntoControlled(a, txn_id, .{ .deadline_ns = deadline })).?;
        defer observed.deinit(a);
        try std.testing.expectEqual(txn_id, observed.txn_id);
        try std.testing.expectEqual(@as(?u64, deadline), host.read_deadline);
        try std.testing.expectError(error.DeadlineExceeded, store.loadIntoControlled(a, txn_id, .{ .deadline_ns = 0 }));
        try std.testing.expectEqual(@as(?u64, deadline), host.read_deadline);
    }
    const before = host.proposals;
    host.lose_reply = true;
    // The bind committed, but the quorum cannot confirm it within the
    // observation budget. Retain the unknown outcome without redelivery.
    host.confirmation_fault = .{ .err = error.ReadIndexTimeout, .remaining = 8 };
    try std.testing.expectError(error.SessionWriteOutcomeUnknown, mutate(&store, .{ .bind = .{ .id = id, .txn_id = txn_id } }, "alice", 7, 3));
    try std.testing.expectEqual(0, host.confirmation_fault.?.remaining);
    host.confirmation_fault = null;
    try std.testing.expectEqual(before + 1, host.proposals);
    var current = try load(&store, a, id, "alice", 7, 4);
    defer current.deinit();
    try std.testing.expectEqual(record.State.active, current.value.state);
    try std.testing.expectEqual(txn_id, current.value.active_txn.?);

    host.lose_reply = false;
    const guard = try registry.mutation(a, txn_id, 7);
    const staged = host.proposals;
    host.refuse_next = error.NotLeader;
    host.reject_next = 1;
    _ = (try registry.stageValidated(a, guard, &.{ .tables = &.{} }, null)).?;
    try std.testing.expectEqual(staged + 3, host.proposals);

    // A rejected compare is definitive. A lost reply from that same
    // persistence path may have published the edit and must stop immediately.
    const published = host.proposals;
    host.lose_reply = true;
    try std.testing.expectError(error.SessionWriteOutcomeUnknown, registry.stageValidated(a, guard, &.{ .tables = &.{} }, null));
    try std.testing.expectEqual(published + 1, host.proposals);

    // An unrelated count publication can also reject the atomic rollback
    // and detach. Its retry must retain the original transaction and tenure.
    host.lose_reply = false;
    const rollback_id: [32]u8 = @splat('e');
    const rollback_txn = transactions.newSessionTxnId(7);
    _ = try mutate(&store, .{ .create = .{ .id = rollback_id, .principal = "alice", .owner_node_id = 7, .expires_at_ms = 1000, .database = "main", .namespace = "public" } }, "alice", 7, 1);
    _ = try mutate(&store, .{ .begin = .{ .id = rollback_id, .expected_revision = 1, .txn_id = rollback_txn } }, "alice", 7, 2);
    const begun = try registry.beginForPrincipalWithSettingsAndId(a, .{ .sql = .{ .database = "main", .namespace = "public", .isolation = .read_committed, .mode = .read_write } }, 7, "alice", &.{}, rollback_id, rollback_txn);
    _ = try mutate(&store, .{ .bind = .{ .id = rollback_id, .txn_id = rollback_txn } }, "alice", 7, 3);
    const owner = try registry.mutation(a, rollback_txn, 7);
    const before_rejections = host.proposals;
    host.reject_next = 5;
    try std.testing.expectError(error.SessionLeaseLost, registry.retireBeforeExecution(a, owner, begun.version, false));
    try std.testing.expectEqual(before_rejections + 4, host.proposals);
    const prior = host.proposals;
    try std.testing.expect(try registry.retireBeforeExecution(a, owner, begun.version, false));
    try std.testing.expectEqual(prior + 2, host.proposals);
    var detached = try load(&store, a, rollback_id, "alice", 7, 4);
    defer detached.deinit();
    try std.testing.expectEqual(record.State.idle, detached.value.state);
    try std.testing.expect(detached.value.active_txn == null);

    // Retiring an older completion can race allocation for the next
    // statement. Only a confirmed allocation consumes the reservation.
    const encoded_id = std.fmt.bytesToHex(txn_id, .lower);
    try store.reserveRegistrations(1);
    const allocating = host.proposals;
    host.reject_next = 1;
    const reference = try store.createLocalPreparedRegistration(@splat(3), .{ .transaction_id = &encoded_id }, txn_id);
    try std.testing.expectEqual(allocating + 2, host.proposals);
    try std.testing.expectEqual(@as(usize, 0), store.reserved_registrations.load(.monotonic));
    var registration = (try store.loadRegistration(a, reference)).?;
    defer registration.deinit();
    try std.testing.expect(registration.value.execution_admitted);
    try store.reserveRegistrations(1);
    defer store.releaseRegistrations(1);
    host.lose_reply = true;
    const allocating_lost = host.proposals;
    try std.testing.expectError(error.SessionWriteOutcomeUnknown, store.createLocalPreparedRegistration(@splat(4), .{ .transaction_id = &encoded_id }, txn_id));
    try std.testing.expectEqual(allocating_lost + 1, host.proposals);

    // A stateless statement registers an ephemeral connection. Two
    // independent gateways can open or retire different connections
    // between the directory read and its compare.
    host.lose_reply = false;
    var peer_store = transactions.DurableSessionStore.initRuntime(a, &remote);
    const first: record.Record = .{ .id = @splat('f'), .principal = "alice", .owner_node_id = 7, .expires_at_ms = 1000, .database = "main", .namespace = "public" };
    const second: record.Record = .{ .id = @splat('b'), .principal = "bob", .owner_node_id = 8, .expires_at_ms = 1000, .database = "main", .namespace = "public" };
    const before_directory = host.rejected;
    host.directory_race = .{ .peer = &peer_store, .action = .{ .create = second } };
    try create(&store, &registry, first, 1);
    try std.testing.expectEqual(before_directory + 1, host.rejected);
    try std.testing.expectError(error.SqlConnectionAlreadyExists, create(&store, &registry, first, 1));
    host.directory_race = .{ .peer = &peer_store, .action = .{ .close = second.id } };
    _ = try mutate(&store, .{ .close = first.id }, "alice", 7, 2);
    try std.testing.expectEqual(before_directory + 2, host.rejected);
    try std.testing.expectError(error.SqlConnectionNotFound, load(&store, a, first.id, "alice", 7, 3));
    try std.testing.expectError(error.SqlConnectionNotFound, load(&store, a, second.id, "bob", 8, 3));

    const before_cancel = host.proposals;
    var canceled = std.atomic.Value(bool).init(false);
    host.cancel_on_rejection = &canceled;
    host.reject_next = 1;
    try std.testing.expectError(error.Canceled, createControlled(&store, &registry, first, 4, .{ .cancellation = .fromAtomic(&canceled) }));
    host.cancel_on_rejection = null;
    try std.testing.expectEqual(before_cancel + 1, host.proposals);
    try std.testing.expectError(error.DeadlineExceeded, createControlled(&store, &registry, first, 4, .{ .deadline_ns = 0 }));
    try std.testing.expectEqual(before_cancel + 1, host.proposals);
    host.reject_next = 4;
    try std.testing.expectError(error.SqlCommandAdmissionUnavailable, create(&store, &registry, first, 4));
    try std.testing.expectEqual(before_cancel + 5, host.proposals);
    try std.testing.expectError(error.SqlConnectionNotFound, load(&store, a, first.id, "alice", 7, 4));

    // A lost reply leaves the original identity observable. Never retry
    // this as a fresh connection or report a duplicate in its place.
    host.lose_reply = true;
    const lost_create = host.proposals;
    try std.testing.expectError(error.SessionWriteOutcomeUnknown, create(&store, &registry, first, 4));
    try std.testing.expectEqual(lost_create + 1, host.proposals);
    var observed = try load(&store, a, first.id, "alice", 7, 5);
    defer observed.deinit();
    try std.testing.expectEqual(first.id, observed.value.id);
}
