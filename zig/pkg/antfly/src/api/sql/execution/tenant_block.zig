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

//! Connection-owned observations for an explicit tenant SQL transaction.
//! The native SQL session owns the uncommitted rows and the durable decision.
//! Only the final, coalesced images enter the document stream.
const std = @import("std");
const local = @import("antfly_local_sources");
const http = @import("../../http_server.zig");
const Adapter = @import("execution.zig").Adapter;
const docs = @import("tenant_documents.zig");
const grants = @import("tenant_grant.zig");
const scope = @import("../../../usermgr/mod.zig").row_policy_authority.tenant_scope;
const A = std.mem.Allocator;
const S = []const u8;
const Request = local.api_distributed_txn_contract.TableCommitRequest;
const Target = struct {
    name: S,
    physical: S,
    id: u64,
    version: u64,
    digest: ?[32]u8,
};

pub const Block = struct {
    arena: std.heap.ArenaAllocator,
    policies: Adapter.TenantPolicies,
    targets: std.ArrayList(Target) = .empty,
    statements: usize = 0,
    rows: usize = 0,
    failed: bool = false,

    pub fn create() !*Block {
        const self = try std.heap.page_allocator.create(Block);
        self.arena = std.heap.ArenaAllocator.init(std.heap.page_allocator);
        self.policies = .{ .allocator = self.arena.allocator() };
        self.targets = .empty;
        self.statements = 0;
        self.rows = 0;
        self.failed = false;
        return self;
    }
    pub fn destroy(self: *Block) void {
        self.arena.deinit();
        std.heap.page_allocator.destroy(self);
    }

    pub fn validate(self: *Block, root: *Adapter, a: A) !void {
        if (self.failed) return error.Forbidden;
        var prior = self.policies;
        prior.allocator = a;
        try prior.validate(root);
    }

    pub fn absorb(self: *Block, current: *Adapter.TenantPolicies) !void {
        var it = current.cuts.iterator();
        while (it.next()) |item| {
            if (self.policies.cuts.count() >= 4096 and !self.policies.cuts.contains(item.key_ptr.*)) return error.SqlProgramLimitExceeded;
            try self.policies.record(item.key_ptr.*, item.value_ptr.*);
        }
    }

    pub fn checkAccess(x: docs.Access) !void {
        if (!x.entry.sql_transactions or !x.grant.sql_transactions or !x.entry.tenant_keys or x.filter != null or
            (!x.entry.native_sql_writes and !x.entry.sql_set_writes) or
            !try http.tablePermissionCurrentlyAllowed(x.caller, (x.table.scope orelse return error.Forbidden).name, .write)) return error.Forbidden;
    }

    pub fn track(self: *Block, x: docs.Access, stream: ?docs.Stream) !void {
        try checkAccess(x);
        const limits = x.server.tenantProfile().?.transaction_limits;
        if (self.statements >= limits.statements) return error.SqlProgramLimitExceeded;
        self.statements += 1;
        const name = x.table.scope.?.name;
        const version = if (stream) |s| s.version else 0;
        const digest = if (stream) |s| s.digest else null;
        for (self.targets.items) |item| {
            if (item.id != x.table.id) continue;
            if (!std.mem.eql(u8, item.name, name) or !std.mem.eql(u8, item.physical, x.table.physical_name) or
                version != item.version or !std.meta.eql(digest, item.digest)) return error.VersionConflict;
            return;
        }
        if (self.targets.items.len >= limits.tables) return error.SqlProgramLimitExceeded;
        const a = self.arena.allocator();
        try self.targets.append(a, .{ .name = try a.dupe(u8, name), .physical = try a.dupe(u8, x.table.physical_name), .id = x.table.id, .version = version, .digest = digest });
    }
};

/// Transient commit binding. No request pointer is saved in the block.
pub const Commit = struct {
    block: *Block,
    root: *Adapter,
    grant: grants.Cut,
    bound: []docs.Access = &.{},

    pub fn bind(self: *Commit, a: A) !void {
        const root = self.root;
        const identity = root.identity.* orelse return error.Forbidden;
        const tenant = try scope.selected(a, identity.metadata_json) orelse return error.Forbidden;
        const bounds = try scope.Range.init(a, tenant, null);
        self.bound = try a.alloc(docs.Access, self.block.targets.items.len);
        for (self.block.targets.items, self.bound) |target, *x| {
            if (!try http.tablePermissionCurrentlyAllowed(root.identity.*, target.name, .read)) return error.Forbidden;
            x.* = try docs.bindAccess(a, root, .{ .op = .update, .table = target.name }, self.grant, tenant, bounds, target.name);
            try Block.checkAccess(x.*);
            if (x.table.id != target.id or !std.mem.eql(u8, x.table.physical_name, target.physical)) return error.Forbidden;
        }
        // Catalog projection can replace the permission slice on the identity.
        for (self.bound) |*x| x.caller = root.identity.*.?;
        try self.block.absorb(root.tenant_policies.?);
        try self.block.validate(root, a);
    }

    /// The overlay folds edits into one final image. For an UPDATE of a
    /// just-inserted row the original unique absence witness is still in
    /// force. Its durable operation is INSERT, with SELECT required even
    /// when the original insert had no RETURNING clause.
    pub fn finalImages(a: A, tables: []const Request) ![]const Request {
        var result: ?[]Request = null;
        for (tables, 0..) |table, i| {
            var guards: ?[]docs.Predicate = null;
            for (table.predicates, 0..) |predicate, j| {
                if (!predicate.unique_absence or !predicate.row_policy_requirement.isUpdate()) continue;
                if (predicate.expected_version != 0 or predicate.expected_content_digest != null) return error.VersionConflict;
                if (guards == null) guards = try a.dupe(docs.Predicate, table.predicates);
                guards.?[j].row_policy_requirement = .insert_select;
            }
            if (guards) |updated| {
                if (result == null) result = try a.dupe(Request, tables);
                result.?[i].predicates = updated;
            }
        }
        return result orelse tables;
    }

    pub fn seal(self: *Commit, a: A, tables: []const Request) ![]const Request {
        const root = self.root;
        const cuts = root.tenant_policies.?;
        var control: docs.Control = .{};
        try control.guards.append(a, .{ .key = self.grant.grant_key, .expected_version = self.grant.version, .expected_content_digest = self.grant.grant_digest orelse return error.Forbidden });
        const name = try grants.controlTable(a, root.server, root.context, root.server.tenantProfile().?.grants_table_id orelse return error.Forbidden);
        var seen: std.AutoHashMapUnmanaged(u64, void) = .empty;
        var total: usize = 0;
        for (tables) |table| {
            if (table.transforms.len != 0 or table.graph_writes.len != 0 or table.graph_deletes.len != 0 or std.mem.eql(u8, table.table_name, name)) return error.Forbidden;
            if (table.writes.len == 0 and table.deletes.len == 0) continue;
            const index = for (self.bound, 0..) |x, i| {
                if (std.mem.eql(u8, table.table_name, x.table.physical_name)) break i;
            } else return error.Forbidden;
            const x = self.bound[index];
            if ((try seen.getOrPut(a, x.table.id)).found_existing or table.row_policy_principal_proof.len == 0) return error.Forbidden;
            total += table.writes.len + table.deletes.len;
            if (total > docs.sql_mutation_limit) return error.SqlProgramLimitExceeded;
            var batch = docs.Batch{ .deletes = table.deletes };
            for (table.deletes) |key| try x.key(key);
            for (table.writes) |item| {
                try x.key(item.key);
                const row = try std.json.parseFromSliceLeaky(std.json.Value, a, item.value, .{ .parse_numbers = false });
                if (row != .object) return error.Forbidden;
                const owner = row.object.get(x.entry.tenant_column) orelse return error.Forbidden;
                if (owner != .string or !std.mem.eql(u8, x.tenant, owner.string)) return error.Forbidden;
                try batch.inserts.object.put(a, item.key, row);
            }
            if (!x.entry.native_sql_writes) {
                const stream = try docs.Stream.open(x);
                const before = self.block.targets.items[index];
                if (stream.version != before.version or !std.meta.eql(stream.digest, before.digest)) return error.VersionConflict;
                try @import("tenant_replica.zig").admit(x, stream, &control);
                // Preserve the executor's normalized writes and integrity
                // witnesses. Only the private log and index updates are new.
                _ = try docs.prepareParticipant(x, cuts, .{ .op = .transaction, .table = before.name }, batch, table.predicates, stream, &.{}, &control);
            }
        }
        try self.block.validate(root, a);
        try self.grant.recheck(try grants.capture(a, root.server, root.identity.*.?, root.context));
        if (total == 0) return tables;
        const result = try a.alloc(Request, tables.len + 1);
        @memcpy(result[0..tables.len], tables);
        for (result[0..tables.len]) |*part| {
            if (part.writes.len == 0 and part.deletes.len == 0) continue;
            for (self.bound) |x| {
                if (!std.mem.eql(u8, part.table_name, x.table.physical_name)) continue;
                const cut = cuts.cuts.get(x.table.id) orelse return error.Forbidden;
                if (cut.writer_version == 1) {
                    part.row_policy_principal_proof = try x.server.rowPolicyWriteProofForPurpose(a, x.context, x.table.id, x.table.physical_name, "default", x.table.schema_version, .tenant_sql_v1) orelse return error.Forbidden;
                }
                break;
            }
        }
        // The private participant is part of this same SQL transaction.
        // Match its origin before sealing so routing and recovery see one
        // producer even when the control table contains only predicates.
        result[tables.len] = .{
            .source_producer = try local.api_distributed_txn_contract.transactionProducer(tables),
            .table_name = name,
            .writes = control.writes.items,
            .deletes = control.deletes,
            .predicates = control.guards.items,
        };
        return result;
    }
};
