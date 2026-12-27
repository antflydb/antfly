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

//! The metadata store provides linearizable reads and a Raft compare-and-set
//! on observed keys. Standalone uses the same interface over a private LSM.
//! Never select a node-local store on a distributed issuer.
const std = @import("std");
const catalog = @import("../usermgr/identity_state.zig");
const Store = @import("antfly_local_sources").storage_backend_erased.Store;
const oauth = @import("oauth.zig");
const A = std.mem.Allocator;
const S = []const u8;
pub const Config = catalog.Config;
const ledger = @import("../usermgr/identity_credentials.zig");

pub fn validate(v: oauth.Verifier, config: ?Config) !void {
    if (v.config.managed_directory) |directory| {
        const cfg = (config orelse return error.InvalidConfig).lookup(directory) orelse return error.InvalidConfig;
        if (v.config.managed_subject == .external and !catalog.eq(cfg.issuer, v.config.issuer)) return error.InvalidConfig;
    }
    for (v.others) |other| try validate(other, config);
}

pub const Binding = struct {
    alloc: A,
    store: *Store,
    dir: catalog.Directory,
    uid: [32]u8,
    revision: u64,
    admitted: u64,
    runtime: *catalog.DirectoryRuntime,
    io: std.Io,
    pub fn current(self: Binding) bool {
        var arena = std.heap.ArenaAllocator.init(self.alloc);
        defer arena.deinit();
        var txn = self.store.beginRead() catch return false;
        defer txn.abort();
        const state = catalog.Catalog(@TypeOf(txn)).init(arena.allocator(), &txn, self.dir) catch return false;
        if (state.meta.revision == self.admitted) return true;
        return self.runtime.current(self.io, state, self.uid, self.revision) catch false;
    }
};
fn open(server: anytype) !*Store {
    // Standby replication does not cover this private system namespace.
    if (server.hotStandbyMutationPolicy().failover_safe_mutations_only) return error.Unavailable;
    if (!server.cfg.auth_enabled or server.cfg.user_manager == null or server.tenantProfile() != null) return error.Forbidden;
    if (server.cfg.deployment_mode != .standalone and server.txn_sessions.durable_scope != .cluster_shared) return error.Unavailable;
    const durable = server.txn_sessions.durable orelse return error.Unavailable;
    const store = switch (durable.backend) {
        .runtime => |s| s,
        else => return error.Unavailable,
    };
    return store;
}

pub fn bind(server: anytype, a: A, verifier: *const oauth.Verifier, verified: *oauth.Identity, now: i64) !?Binding {
    const c = verifier.config;
    const directory = c.managed_directory orelse return null;
    const config = server.cfg.identity_config orelse return error.Missing;
    const cfg = config.lookup(directory) orelse return error.Unauthorized;
    if (!catalog.eq(verified.directory, directory)) return error.Unauthorized;
    const store = try open(server);
    var txn = try store.beginRead();
    defer txn.abort();
    const state = try catalog.Catalog(@TypeOf(txn)).init(a, &txn, cfg);
    const external = c.managed_subject == .external;
    const r = try config.resolutions.resolve(false, server.embedding_provider_runtime.io, state, if (external) .{ .issuer = c.issuer, .subject = verified.subject } else null, if (external) null else verified.subject, now);
    if (!catalog.eq(r.credential_generation, verified.generation)) return error.Unauthorized;
    if (!catalog.eq(r.authorization_revision, verified.revision)) return error.StaleAuthorization;
    // Only current rosters and permitted native role IDs select privileges.
    // The portable issuer can additionally contribute manual and SSO grants.
    verified.roles = try verifier.role_index.resolve(a, r.group_external_ids, r.roles, verified.groups, true);
    verified.username = try std.fmt.allocPrint(a, "oauth:{s}:{s}", .{ directory, r.user.id });
    verified.expires = @min(verified.expires, r.deadline);
    verified.metadata = if (oauth.contains(c.attributes, "attr_region") and r.user.region.len > 0) try catalog.encode(a, .{ .attr_region = r.user.region }) else "{}";
    if (!catalog.id(r.user.id)) return error.Corrupt;
    return .{ .alloc = server.alloc, .store = store, .dir = cfg, .runtime = config.runtimeFor(directory), .io = server.embedding_provider_runtime.io, .admitted = state.meta.revision, .uid = r.user.id[0..32].*, .revision = try std.fmt.parseInt(u64, r.authorization_revision, 10) };
}

fn parseDate(s: S) ?i64 {
    const ns = @import("antfly_local_sources").datetime.parseRfc3339ToSignedNs(s) orelse return null;
    return std.math.cast(i64, @divFloor(ns, std.time.ns_per_s));
}
fn number(s: ?S, default: usize) !usize {
    return std.fmt.parseInt(usize, s orelse return default, 10) catch return error.Invalid;
}

pub const Action = enum { resolve, provision, maintenance, resources, credentials, update_credentials };
fn nowSeconds() i64 {
    return @intCast(@import("antfly_platform").time.realtimeNs() / std.time.ns_per_s);
}
pub fn handle(server: anytype, a: A, ctx: anytype, action: Action) !S {
    const credentials = action == .credentials or action == .update_credentials;
    const config = server.cfg.identity_config orelse return error.Missing;
    const cfg = config.lookup(ctx.param("directory") orelse "") orelse return error.Forbidden;
    const writer = try cfg.authenticate(ctx.header("Authorization") orelse "", nowSeconds());
    const store = try open(server);
    if (credentials) try writer.require("identity.credentials");
    if (action == .resolve) try writer.require("identity.resolve");
    if (action == .resources) try writer.require("identity.read");
    if (action == .maintenance) try writer.require("identity.provision");
    const raw = (try ctx.body()) orelse "";
    if (raw.len > 512 * 1024) return error.TooLarge;
    if (action == .credentials or action == .resolve or action == .resources) {
        var txn = try store.beginRead();
        defer txn.abort();
        const now = nowSeconds();
        try writer.requireCurrent(now);
        if (credentials) return ledger.read(a, &txn, cfg, (try ctx.queryDecoded("key")) orelse return error.Invalid, now);
        const state = try catalog.Catalog(@TypeOf(txn)).init(a, &txn, cfg);
        if (action == .resolve) {
            const who = try catalog.decode(@import("../usermgr/identity_catalog.zig").ExternalIdentity, a, raw);
            if (who.subject.len == 0 or who.issuer.len == 0) return error.Invalid;
            return config.resolutions.resolve(true, server.embedding_provider_runtime.io, state, who, null, now);
        }
        const kind = ctx.param("kind") orelse return error.Invalid;
        if ((ctx.query("field") == null) != (ctx.query("value") == null)) return error.Invalid;
        return state.list(writer, .{
            .omit_members = catalog.eq(ctx.query("members") orelse "", "false"),
            .kind = if (catalog.eq(kind, "users")) .users else if (catalog.eq(kind, "groups")) .groups else return error.Invalid,
            .limit = try number(ctx.query("limit"), 100),
            .offset = try number(ctx.query("offset"), 0),
            .after = ctx.query("after") orelse "",
            .revision = ctx.query("revision") orelse "",
            .resource_id = ctx.query("id") orelse "",
            .field = ctx.query("field") orelse "",
            .value = (try ctx.queryDecoded("value")) orelse "",
        });
    }
    // Local LSM batches publish atomically but lack Raft's read-set CAS.
    // Acquire before opening the snapshot and hold through commit or abort.
    // Guarded refreshes read the account in the same snapshot as the
    // credential write. Take locks in credential then catalog order.
    const request = if (credentials) try catalog.decode(ledger.Request, a, raw) else ledger.Request{};
    if (request.account != null) try writer.require("identity.resolve");
    const runtime = config.runtimeFor(cfg.directory);
    const mutex = if (credentials) &runtime.credential_writer else &runtime.catalog_writer;
    // Every catalog mutation advances a shared sequence. Also queue writers
    // at the metadata leader to avoid proposing mutually conflicting batches.
    const serialize = !credentials or server.cfg.deployment_mode == .standalone;
    const io = server.embedding_provider_runtime.io;
    if (serialize) mutex.lockUncancelable(io);
    defer if (serialize) mutex.unlock(io);
    const guard_lock = request.account != null and server.cfg.deployment_mode == .standalone;
    if (guard_lock) runtime.catalog_writer.lockUncancelable(io);
    defer if (guard_lock) runtime.catalog_writer.unlock(io);
    if (action == .provision) {
        var plan: ?catalog.RosterPlan = null;
        return provision(a, store, cfg, writer, raw, &plan) catch |err| {
            // A large read set can exceed the budget at encoding time.
            // TransactionTooLarge is definitive and always pre-proposal.
            if ((err != error.NeedsPreparation and err != error.TransactionTooLarge) or plan == null) return err;
            try prepareRoster(server.alloc, store, cfg, writer, &plan.?);
            return provision(a, store, cfg, writer, raw, &plan);
        };
    }
    var txn = try store.beginWrite();
    var committed = false;
    defer if (!committed) txn.abort();
    // A standalone writer may have waited for another credential write
    // and a long roster publication. Evaluate leases at the snapshot.
    const now = nowSeconds();
    try writer.requireCurrent(now);
    const result = if (credentials)
        try ledger.updateRequest(a, &txn, cfg, request, now)
    else blk: {
        var state = try catalog.Catalog(@TypeOf(txn)).init(a, &txn, cfg);
        break :blk try state.collect();
    };
    if (!result.changed) return result.body;
    try commit(&txn, action, writer);
    committed = true;
    return result.body;
}

// The plan owns its strings in the request arena. Abort every tentative
// group/index write before preparing reverse links in separate snapshots.
fn provision(a: A, store: *Store, cfg: catalog.Directory, writer: catalog.Writer, raw: S, plan: *?catalog.RosterPlan) !S {
    var txn = try store.beginWrite();
    var committed = false;
    defer if (!committed) txn.abort();
    var state = try catalog.Catalog(@TypeOf(txn)).init(a, &txn, cfg);
    if (plan.*) |*p| {
        try state.checkPlan(p.*);
        state.prepared = p;
    }
    errdefer if (state.prepared == null) {
        plan.* = state.plan;
    };
    const result = try state.apply(writer, raw, nowSeconds(), parseDate);
    if (!result.changed) return result.body;
    try commit(&txn, .provision, writer);
    committed = true;
    return result.body;
}

fn prepareRoster(alloc: A, store: *Store, cfg: catalog.Directory, writer: catalog.Writer, plan: *catalog.RosterPlan) !void {
    while (plan.position < plan.edits.len) {
        var arena = std.heap.ArenaAllocator.init(alloc);
        defer arena.deinit();
        var batch = try store.beginWrite();
        errdefer batch.abort();
        var state = try catalog.Catalog(@TypeOf(batch)).init(arena.allocator(), &batch, cfg);
        try writer.requireCurrent(nowSeconds());
        try state.prepareBatch(plan);
        try commit(&batch, .provision, writer);
    }
}

fn commit(txn: anytype, action: Action, writer: catalog.Writer) !void {
    try writer.requireCurrent(nowSeconds());
    txn.commit() catch |err| return switch (err) {
        error.SessionLeaseLost => if (action == .provision) error.CatalogContention else error.Conflict,
        else => err,
    };
}
