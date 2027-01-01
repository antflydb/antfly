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

//! Operator-approved publication identities. Names are reusable, table IDs
//! and immutable serving generations are the authorization boundary.
const std = @import("std");
const stable_sort = @import("stable_sort.zig");
const Allocator = std.mem.Allocator;

pub const Profile = struct {
    pub const placement_types = @import("tenant_placement.zig");
    pub fn concurrency(self: Profile, tenant: []const u8) u16 {
        return self.placement.forTenant(tenant).limits.concurrency orelse self.max_concurrent_requests;
    }

    pub fn clusterQuota(self: Profile, tenant: []const u8) ?Quota {
        var quota = self.cluster_quota orelse return null;
        const limits = self.placement.forTenant(tenant).limits;
        if (limits.cluster_concurrency) |n| quota.concurrent = @min(quota.concurrent, n);
        if (limits.requests_per_minute) |n| quota.requests_per_minute = if (quota.requests_per_minute == 0) n else @min(quota.requests_per_minute, n);
        return quota;
    }

    pub fn tenantKeys(self: Profile, table: u64) bool {
        // This is a range classification only. The private grants table
        // remains ineligible for application access through lookup().
        if (self.placement.tenant_index_ranges and table == self.grants_table_id) return true;
        if (std.mem.indexOfScalar(u64, self.placement.staging_table_ids, table) != null) return true;
        return (self.lookup(table) catch return false).tenant_keys;
    }

    /// Borrow one immutable policy while planning a catalog cut. Prefix
    /// ranges select by key. Whole-table owners (including those with
    /// no reserved nodes) never inherit a different tenant's prefix.
    pub const PlacementIndex = struct {
        const Coverage = union(enum) { prefix, whole: []const u64 };
        plan: placement_types.Plan = .{},
        tables: std.AutoHashMapUnmanaged(u64, Coverage) = .empty,

        pub fn init(a: Allocator, profile: ?Profile) !PlacementIndex {
            const p = profile orelse return .{};
            var index = PlacementIndex{ .plan = try placement_types.Plan.init(a, p.placement) };
            errdefer index.deinit(a);
            if (index.plan.reserved.count() == 0 and index.plan.spans.len == 0) return index;
            if (p.placement.tenant_index_ranges) try index.tables.put(a, p.grants_table_id orelse return error.InvalidConfig, .prefix);
            for (p.placement.staging_table_ids) |id| try index.tables.put(a, id, .prefix);
            for (p.tables) |entry| {
                if (entry.placementTenant()) |tenant| {
                    try index.tables.put(a, entry.table_id, .{ .whole = p.placement.forTenant(tenant).node_ids });
                } else if (entry.tenant_keys) try index.tables.put(a, entry.table_id, .prefix);
            }
            return index;
        }

        pub fn deinit(self: *PlacementIndex, a: Allocator) void {
            self.tables.deinit(a);
            self.plan.deinit(a);
        }

        pub fn usesTenantSpans(self: *const PlacementIndex, id: u64) bool {
            const coverage = self.tables.get(id) orelse return false;
            return coverage == .prefix;
        }

        pub fn pool(self: *const PlacementIndex, id: u64, from: []const u8, to: []const u8) []const u64 {
            return switch (self.tables.get(id) orelse return &.{}) {
                .whole => |nodes| nodes,
                .prefix => self.plan.pool(from, to),
            };
        }
    };

    placement: placement_types.Policy = .{},
    max_concurrent_requests: u16 = 8,
    /// Per-request admission, independent of grants and table capabilities.
    transaction_limits: TransactionLimits = .{},

    /// Optional node-local upstream authorization service. Only this
    /// operator-owned configuration selects where the node may connect.
    external_acl: ?ExternalACL = null,
    /// Optional per-tenant limits shared by all API servers through the
    /// private grants table. The local admission gate remains in front.
    cluster_quota: ?Quota = null,
    /// A private, replicated default.public.tenant_grants table. Its ID is
    /// pinned independently of classifications and cannot be tenant-readable.
    grants_table_id: ?u64 = null,
    /// An independent issuer can rotate this after restoring a cold image.
    /// Zero preserves deployments that have never enrolled an epoch.
    grant_epoch: u64 = 0,
    /// Stateless MCP tools require a matching live credential grant.
    tenant_tools: bool = false,
    pgwire_reads: bool = false,
    /// Reuse guarded SQL set mutations for autocommit DML.
    pgwire_writes: bool = false,
    /// Explicit READ WRITE blocks also need table and credential opt-in.
    pgwire_transactions: bool = false,
    /// Require a signed table ID and a per-credential write grant.
    gateway_sql_writes: bool = false,
    /// Permit credential-bound read-only blocks and buffered SELECT cursors.
    pgwire_sessions: bool = false,
    tables: []const Table,

    // Preserve the inventory order. A serving clone has one packed array of
    // table ordinals, sorted by ID and then (in a separate suffix) by binding.
    // At most two u16s per table, with no per-request allocations.
    directory: Directory = .{},

    const max_inventory_tables = 4096;

    const Directory = struct {
        tables: []const Table = &.{},
        ordinals: []const u16 = &.{},

        pub fn jsonParse(_: Allocator, _: anytype, _: std.json.ParseOptions) !Directory {
            return error.UnknownField;
        }
        pub fn jsonParseFromValue(_: Allocator, _: std.json.Value, _: std.json.ParseOptions) !Directory {
            return error.UnknownField;
        }

        fn init(a: Allocator, tables: []const Table) !Directory {
            if (tables.len <= 8) return .{};
            var count: usize = 0;
            for (tables) |t| {
                if (t.partition != null and t.replica_source != null) count += 1;
            }
            const indices = try a.alloc(u16, tables.len + count);
            var next = tables.len;
            for (tables, 0..) |t, i| {
                indices[i] = @intCast(i);
                if (t.partition != null and t.replica_source != null) {
                    indices[next] = @intCast(i);
                    next += 1;
                }
            }
            stable_sort.sort(u16, indices[0..tables.len], tables, lessID);
            stable_sort.sort(u16, indices[tables.len..], tables, lessPartition);
            return .{ .tables = tables, .ordinals = indices };
        }

        fn matches(self: Directory, tables: []const Table) bool {
            return self.ordinals.len != 0 and tables.ptr == self.tables.ptr and tables.len == self.tables.len;
        }

        fn lessID(tables: []const Table, i: u16, j: u16) bool {
            return tables[i].table_id < tables[j].table_id;
        }
        fn lessPartition(tables: []const Table, i: u16, j: u16) bool {
            return partitionOrder(tables[i].replica_source.?, tables[i].partition.?.tenant_id, &tables[j]) == .lt;
        }
        fn partitionOrder(root: u64, tenant: []const u8, t: *const Table) std.math.Order {
            const order = std.math.order(root, t.replica_source.?);
            return if (order == .eq) std.mem.order(u8, tenant, t.partition.?.tenant_id) else order;
        }

        fn find(self: Directory, id: u64, tenant: ?[]const u8) ?*const Table {
            var rest = if (tenant == null) self.ordinals[0..self.tables.len] else self.ordinals[self.tables.len..];
            while (rest.len != 0) {
                const mid = rest.len / 2;
                const item = &self.tables[rest[mid]];
                const order = if (tenant) |name| partitionOrder(id, name, item) else std.math.order(id, item.table_id);
                switch (order) {
                    .eq => return item,
                    .lt => rest = rest[0..mid],
                    .gt => rest = rest[mid + 1 ..],
                }
            }
            return null;
        }
    };

    pub fn jsonStringify(self: Profile, writer: anytype) !void {
        try writer.beginObject();
        const fields = @typeInfo(Profile).@"struct";
        inline for (fields.field_names, fields.field_types) |name, T| {
            if (comptime std.mem.eql(u8, name, "directory")) continue;
            const value = @field(self, name);
            if (@typeInfo(T) != .optional or writer.options.emit_null_optional_fields or value != null) {
                try writer.objectField(name);
                try writer.write(value);
            }
        }
        try writer.endObject();
    }

    pub const TransactionLimits = struct {
        statements: u16 = 128,
        tables: u16 = 8,

        pub const max_statements = 4096;
        pub const max_tables = 64;

        fn validate(self: TransactionLimits) !void {
            if (self.statements == 0 or self.statements > max_statements or self.tables == 0 or self.tables > max_tables)
                return error.InvalidConfig;
        }
    };

    pub const ExternalACL = struct {
        authority_id: u32,
        port: u16,
        encrypted: bool = false,
        timeout_ms: u32 = 2000,
    };

    pub const Quota = struct {
        concurrent: u16,
        requests_per_minute: u32 = 0,
        lease_ms: u32 = 60000,

        pub const Nonce = [16]u8;
        const Slot = struct { nonce: Nonce, until_ms: u64 };
        pub const Ledger = struct {
            minute: u64,
            requests: u32,
            slots: []const Slot,

            // Only an absent row starts empty. Missing fields in a stored
            // ledger must never erase another ingress's reservations.
            pub const empty: Ledger = .{ .minute = 0, .requests = 0, .slots = &.{} };

            /// Only for a *known committed* single-key change whose reply
            /// missed the visibility barrier. Other slots can change in the
            /// meantime, but this reservation must have the intended state.
            pub fn confirm(self: Ledger, prior_version: u64, version: u64, nonce: Nonce, now: u64, acquiring: bool) !void {
                if (version <= prior_version or self.slots.len > 256) return error.TenantQuotaUnavailable;
                var found = false;
                for (self.slots) |slot| {
                    if (!std.mem.eql(u8, &slot.nonce, &nonce)) continue;
                    if (found or slot.until_ms <= now) return error.TenantQuotaUnavailable;
                    found = true;
                }
                if (found != acquiring) return error.TenantQuotaUnavailable;
            }
        };

        /// Compute a new snapshot in the transaction attempt arena. Only a
        /// committed change can admit work or free a slot.
        pub fn advance(quota: Quota, a: Allocator, prior: Ledger, nonce: Nonce, now: u64, acquiring: bool) !Ledger {
            if (prior.slots.len > 256) return error.TenantQuotaUnavailable;
            var slots: std.ArrayList(Slot) = .empty;
            var owned = false;
            for (prior.slots) |slot| {
                if (slot.until_ms <= now) continue;
                if (std.mem.eql(u8, &slot.nonce, &nonce)) {
                    if (acquiring or owned) return error.TenantQuotaUnavailable;
                    owned = true;
                } else try slots.append(a, slot);
            }
            const minute = @max(prior.minute, now / 60000);
            var count = if (minute == prior.minute) prior.requests else 0;
            if (acquiring) {
                if (slots.items.len >= quota.concurrent or (quota.requests_per_minute != 0 and count >= quota.requests_per_minute))
                    return error.TenantOverloaded;
                try slots.append(a, .{ .nonce = nonce, .until_ms = now +| quota.lease_ms });
                count +|= 1;
            } else if (!owned) return error.TenantQuotaUnavailable;
            return .{ .minute = minute, .requests = count, .slots = slots.items };
        }
    };

    pub const Table = struct {
        table_id: u64,
        // Exactly one classification is required. A tenant table must pin
        // both components of a publication that the operator has verified.
        shared_reference: bool = false,
        policy_generation: ?u64 = null,
        catalog_epoch: ?u64 = null,
        tenant_keys: bool = false,
        /// Stable single-tenant binding for a complete protected relation.
        /// Replica placement may change independently of this identity.
        exclusive_tenant: ?[]const u8 = null,
        tenant_column: []const u8 = "tenant_id",
        /// Accept successors only after verifying their mandatory boundary.
        follow_policy: bool = false,
        document_api: bool = false,
        document_writes: bool = false,
        sql_writes: bool = false,
        sql_transactions: bool = false,
        sql_set_writes: bool = false,
        server_jobs: bool = false,
        /// SQL-only RLS tables with native keys and no document dispatcher.
        native_sql_writes: bool = false,
        /// Mixed reads, scoped inserts and verified per-tenant prefix activation.
        online_rekey: bool = false,
        /// Explicit compatibility mode for old tables where an occupied
        /// key can be observable through a uniqueness conflict.
        allow_global_conflicts: bool = false,
        export_rows: bool = false,
        raw_changes: bool = false,
        wasm_jobs: bool = false,
        restore_rows: bool = false,
        native_jobs: bool = false,
        replica_source: ?u64 = null,
        /// Opt the logical source into durable routing. A missing physical
        /// partition may never cause a sealed source to serve stale data.
        partitioned: bool = false,
        partition: ?placement_types.Partition = null,
        /// A local credential selected by the operator for this source/destination pair.
        replica_principal: ?[]const u8 = null,
        durable_changes: bool = false,
        search_index: bool = false,
        /// Opt into the checkpointed, partitioned posting format after all
        /// serving nodes understand the extended change stream head.
        adaptive_search: bool = false,
        native_text_index: ?[]const u8 = null,
        native_vector_index: ?[]const u8 = null,
        /// Only the fixed, grant-bound retrieval projection can read this
        /// relation. Ordinary SQL must never expose another audience's rows.
        audience_scoped: bool = false,

        /// Whole relations and physical partitions reserve every range,
        /// including auxiliary keys outside any tenant document prefix.
        pub fn placementTenant(self: Table) ?[]const u8 {
            if (self.partition) |part| return part.tenant_id;
            return self.exclusive_tenant;
        }

        pub fn requireServing(self: Table, generation: ?u64, epoch: ?u64) !void {
            if (self.follow_policy) {
                if ((generation orelse 0) < (self.policy_generation orelse return error.Forbidden) or
                    (epoch orelse 0) < (self.catalog_epoch orelse return error.Forbidden)) return error.Forbidden;
                return;
            }
            if (self.policy_generation != generation or self.catalog_epoch != epoch)
                return error.Forbidden;
        }
    };

    pub fn validate(self: Profile) !void {
        try self.transaction_limits.validate();
        const staging = self.placement.staging_table_ids;
        if (staging.len +| self.tables.len > max_inventory_tables) return error.InvalidConfig;
        for (staging, 0..) |id, i| {
            if (id == 0 or id == self.grants_table_id or std.mem.indexOfScalar(u64, staging[0..i], id) != null) return error.InvalidConfig;
            for (self.tables) |entry| if (entry.table_id == id) return error.InvalidConfig;
        }
        if (self.placement.tenant_index_ranges and self.grants_table_id == null) return error.InvalidConfig;
        try self.placement.validate(self.placement.tenant_index_ranges or staging.len != 0 or for (self.tables) |t| {
            if (t.tenant_keys or t.exclusive_tenant != null) break true;
        } else false);
        const foreground = if (self.placement.transfers) |b| b.foreground_slots else 0;
        if (foreground >= self.max_concurrent_requests or (self.placement.shared_slots != null and foreground >= self.placement.shared_slots.?)) return error.InvalidConfig;
        for (self.placement.overrides) |r| {
            if (foreground >= (r.limits.concurrency orelse self.max_concurrent_requests)) return error.InvalidConfig;
            if (r.consensus_groups == .partition) {
                for (self.tables) |t| {
                    const part = t.partition orelse continue;
                    if (std.mem.eql(u8, part.tenant_id, r.tenant_id)) break;
                } else return error.InvalidConfig;
            }
            if (r.limits.reserved_slots != 0 and (self.placement.shared_slots == null or
                r.limits.reserved_slots > (r.limits.concurrency orelse self.max_concurrent_requests))) return error.InvalidConfig;
        }
        if (self.pgwire_transactions and (!self.pgwire_sessions or !self.pgwire_writes)) return error.InvalidConfig;
        if ((self.pgwire_sessions or self.pgwire_writes) and !self.pgwire_reads) return error.InvalidConfig;
        if ((self.tenant_tools or self.pgwire_reads or self.gateway_sql_writes or self.grant_epoch != 0) and self.grants_table_id == null) return error.InvalidConfig;
        if (self.max_concurrent_requests == 0 or self.grants_table_id == 0) return error.InvalidConfig;
        if (self.external_acl) |acl| {
            if (self.grants_table_id == null or acl.authority_id == 0 or acl.port == 0 or acl.timeout_ms == 0 or acl.timeout_ms > 30000)
                return error.InvalidConfig;
        }
        if (self.cluster_quota) |quota| {
            if (self.grants_table_id == null or quota.concurrent == 0 or quota.concurrent > 256 or quota.lease_ms < 1000 or quota.lease_ms > 300000)
                return error.InvalidConfig;
        } else {
            for (self.placement.overrides) |r| {
                if (r.limits.cluster_concurrency != null or r.limits.requests_per_minute != null) return error.InvalidConfig;
            }
        }
        if (self.placement.automatic_slots > 4096 or self.placement.migration_interval_ms < 1000) return error.InvalidConfig;
        var automatic: usize = 0;
        for (self.tables, 0..) |entry, i| {
            if (entry.table_id == 0 or entry.table_id == self.grants_table_id) return error.InvalidConfig;
            if (entry.exclusive_tenant) |tenant| {
                if (entry.shared_reference or entry.partitioned or entry.replica_source != null or
                    tenant.len == 0 or tenant.len > 256 or !std.unicode.utf8ValidateSlice(tenant) or
                    std.mem.indexOfScalar(u8, tenant, 0) != null) return error.InvalidConfig;
                for (self.placement.overrides) |r| {
                    if (std.mem.eql(u8, r.tenant_id, tenant) and (r.consensus_groups == .partition or
                        (r.node_ids.len > 0 and r.node_ids.len < 3))) return error.InvalidConfig;
                }
            }
            if (entry.tenant_column.len == 0 or entry.tenant_column.len > 63) return error.InvalidConfig;
            for (entry.tenant_column, 0..) |c, j| if (c != '_' and !std.ascii.isLower(c) and !(j > 0 and std.ascii.isDigit(c))) return error.InvalidConfig;
            if (entry.shared_reference and (entry.follow_policy or entry.document_api)) return error.InvalidConfig;
            if (entry.document_api and (!entry.tenant_keys or entry.audience_scoped)) return error.InvalidConfig;
            if (entry.sql_transactions and (if (entry.native_sql_writes) !entry.tenant_keys else (!entry.sql_writes or !entry.durable_changes or entry.replica_source != null))) return error.InvalidConfig;
            if (entry.sql_set_writes and !entry.sql_writes) return error.InvalidConfig;
            if (entry.native_sql_writes and (self.grants_table_id == null or entry.document_api or entry.shared_reference or entry.audience_scoped)) return error.InvalidConfig;
            if (entry.online_rekey and (!entry.native_sql_writes or entry.tenant_keys or entry.sql_transactions or entry.allow_global_conflicts or entry.exclusive_tenant != null)) return error.InvalidConfig;
            if (entry.allow_global_conflicts and (!entry.native_sql_writes or entry.tenant_keys)) return error.InvalidConfig;
            if (entry.native_sql_writes and !entry.tenant_keys and !entry.online_rekey and !entry.allow_global_conflicts) return error.InvalidConfig;
            if (entry.export_rows and !entry.document_writes) return error.InvalidConfig;
            if (entry.raw_changes and !entry.durable_changes) return error.InvalidConfig;
            if (entry.restore_rows and (!entry.durable_changes or entry.replica_source != null)) return error.InvalidConfig;
            if (entry.native_jobs and !entry.document_writes) return error.InvalidConfig;
            if (entry.wasm_jobs and !entry.server_jobs) return error.InvalidConfig;
            if (entry.server_jobs and !entry.durable_changes) return error.InvalidConfig;
            if (entry.replica_principal) |principal| {
                if (entry.replica_source == null or principal.len > 256 or std.mem.indexOfScalar(u8, principal, 0) != null) return error.InvalidConfig;
                if (!((std.mem.startsWith(u8, principal, "basic:") and principal.len > 6) or (std.mem.startsWith(u8, principal, "api-key:") and principal.len > 8))) return error.InvalidConfig;
            }
            if (entry.partitioned and (!entry.durable_changes or entry.replica_source != null or entry.sql_transactions or entry.restore_rows)) return error.InvalidConfig;
            if (entry.partition) |partition| {
                try partition.validate();
                if (partition.isolate) {
                    // Validation also runs on raw (unsorted) user input.
                    for (self.placement.overrides) |r| {
                        if (r.consensus_groups == .partition and r.node_ids.len >= 3 and std.mem.eql(u8, r.tenant_id, partition.tenant_id)) break;
                    } else return error.InvalidConfig;
                }
                if (entry.replica_source == null or partition.pooled != (entry.replica_principal == null) or entry.sql_transactions) return error.InvalidConfig;
                if (partition.mode == .catalog and self.placement.transfers == null) return error.InvalidConfig;
                if (partition.mode == .automatic or partition.mode == .catalog) {
                    if (!entry.server_jobs) return error.InvalidConfig;
                    automatic += 1;
                    if (automatic > self.placement.automatic_slots) return error.InvalidConfig;
                }
                for (self.tables[0..i]) |other| if (other.partition) |prior| {
                    if (std.mem.eql(u8, prior.name, partition.name) or
                        (entry.replica_source == other.replica_source and std.mem.eql(u8, prior.tenant_id, partition.tenant_id))) return error.InvalidConfig;
                };
            }
            if (entry.replica_source) |source| {
                const origin = self.lookup(source) catch return error.InvalidConfig;
                if (origin.exclusive_tenant != null) return error.InvalidConfig;
                if (origin.partitioned != (entry.partition != null)) return error.InvalidConfig;
                if (source == entry.table_id or !entry.durable_changes or !origin.durable_changes or origin.replica_source != null or
                    !std.mem.eql(u8, entry.tenant_column, origin.tenant_column)) return error.InvalidConfig;
            }
            if ((entry.sql_writes or entry.durable_changes or entry.search_index) and !entry.document_writes) return error.InvalidConfig;
            if (entry.adaptive_search and !entry.search_index) return error.InvalidConfig;
            inline for (.{ entry.native_text_index, entry.native_vector_index }) |name| {
                if (name) |index| if (!entry.adaptive_search or index.len == 0 or index.len > 256 or
                    std.mem.indexOfScalar(u8, index, 0) != null) return error.InvalidConfig;
            }
            if (entry.document_writes and (!entry.document_api or self.grants_table_id == null)) return error.InvalidConfig;
            if (entry.audience_scoped and (entry.shared_reference or self.grants_table_id == null)) return error.InvalidConfig;
            for (self.tables[0..i]) |other| if (other.table_id == entry.table_id) return error.InvalidConfig;
            if (entry.shared_reference) {
                if (entry.tenant_keys or entry.policy_generation != null or entry.catalog_epoch != null) return error.InvalidConfig;
            } else if ((entry.policy_generation orelse 0) == 0 or (entry.catalog_epoch orelse 0) == 0) return error.InvalidConfig;
        }
    }

    pub fn cloneTables(self: *Profile, a: Allocator) !void {
        if (self.tables.len > max_inventory_tables) return error.InvalidConfig;
        const owned = try a.dupe(Table, self.tables);
        errdefer a.free(owned);
        var copied: usize = 0;
        errdefer freeStrings(owned[0..copied], a);
        for (owned) |*item| {
            if (item.partition) |*partition| {
                partition.name = try a.dupe(u8, partition.name);
                errdefer a.free(partition.name);
                partition.tenant_id = try a.dupe(u8, partition.tenant_id);
            }
            errdefer if (item.partition) |partition| {
                a.free(partition.name);
                a.free(partition.tenant_id);
            };
            item.tenant_column = try a.dupe(u8, item.tenant_column);
            errdefer a.free(item.tenant_column);
            if (item.exclusive_tenant) |tenant| item.exclusive_tenant = try a.dupe(u8, tenant);
            errdefer if (item.exclusive_tenant) |tenant| a.free(tenant);
            if (item.replica_principal) |principal| item.replica_principal = try a.dupe(u8, principal);
            errdefer if (item.replica_principal) |principal| a.free(principal);
            if (item.native_text_index) |index| item.native_text_index = try a.dupe(u8, index);
            errdefer if (item.native_text_index) |index| a.free(index);
            if (item.native_vector_index) |index| item.native_vector_index = try a.dupe(u8, index);
            copied += 1;
        }
        const directory = try Directory.init(a, owned);
        errdefer a.free(directory.ordinals);
        self.placement = try self.placement.clone(a);
        self.tables = owned;
        self.directory = directory;
    }

    fn freeStrings(tables: []const Table, a: Allocator) void {
        for (tables) |item| {
            if (item.partition) |partition| {
                a.free(partition.name);
                a.free(partition.tenant_id);
            }
            a.free(item.tenant_column);
            if (item.exclusive_tenant) |tenant| a.free(tenant);
            if (item.replica_principal) |principal| a.free(principal);
            if (item.native_text_index) |index| a.free(index);
            if (item.native_vector_index) |index| a.free(index);
        }
    }
    pub fn freeTables(self: Profile, a: Allocator) void {
        self.placement.deinit(a);
        a.free(self.directory.ordinals);
        freeStrings(self.tables, a);
        a.free(self.tables);
    }

    /// Keep an entire tenant together when an automatic range split can
    /// move the cut to the first byte of its prefix. A range already inside
    /// a large tenant still has to split at the storage-selected median.
    pub fn splitKey(self: Profile, id: u64, lower: []const u8, median: []const u8) []const u8 {
        if (!self.tenantKeys(id) or !std.mem.startsWith(u8, median, "t/")) return median;
        const end = std.mem.indexOfScalarPos(u8, median, 2, '/') orelse return median;
        if (end + 1 >= median.len or end == 2) return median;
        const prefix = median[0 .. end + 1];
        if (!std.mem.lessThan(u8, lower, prefix)) return median;
        const encoded = median[2..end];
        const codec = std.base64.url_safe_no_pad;
        var raw: [256]u8 = undefined;
        const n = codec.Decoder.calcSizeForSlice(encoded) catch return median;
        if (n == 0 or n > raw.len) return median;
        codec.Decoder.decode(raw[0..n], encoded) catch return median;
        if (!std.unicode.utf8ValidateSlice(raw[0..n]) or std.mem.indexOfScalar(u8, raw[0..n], 0) != null) return median;
        var check: [344]u8 = undefined;
        if (!std.mem.eql(u8, codec.Encoder.encode(&check, raw[0..n]), encoded)) return median;
        return prefix;
    }

    pub fn lookup(self: Profile, id: u64) !Table {
        if (self.directory.matches(self.tables)) {
            const entry = self.directory.find(id, null) orelse return error.Forbidden;
            return entry.*;
        }
        for (self.tables) |*entry| if (entry.table_id == id) return entry.*;
        return error.Forbidden;
    }

    pub fn partitionFor(self: Profile, root: u64, tenant: []const u8) ?Table {
        if (self.directory.matches(self.tables)) {
            if (self.directory.find(root, tenant)) |entry| return entry.*;
            // Validated pools have the empty tenant ID.
            const fallback = self.directory.find(root, "") orelse return null;
            return if (fallback.partition.?.pooled) fallback.* else null;
        }
        var pool: ?*const Table = null;
        for (self.tables) |*entry| if (entry.replica_source == root) {
            if (entry.partition) |p| {
                if (std.mem.eql(u8, p.tenant_id, tenant)) return entry.*;
                if (p.pooled) pool = entry;
            }
        };
        return if (pool) |t| t.* else null;
    }
};

/// Track only in-flight tenants. The slot is held across all statement work,
/// including forwarding, publication checks, and error paths.
pub const Admission = struct {
    const Counts = struct { total: u16 = 0, shared: u16 = 0 };
    mutex: std.Io.Mutex = .init,
    active: std.AutoHashMapUnmanaged([32]u8, Counts) = .empty,
    shared_active: usize = 0,

    pub const Lease = struct {
        owner: *Admission,
        key: [32]u8,
        units: u16,
        pub fn release(self: Lease) void {
            self.owner.mutex.lockUncancelable(std.Options.debug_io);
            defer self.owner.mutex.unlock(std.Options.debug_io);
            const count = self.owner.active.getPtr(self.key).?;
            // Slots within a tenant are interchangeable. Return borrowed
            // capacity first, independent of request completion order.
            const returned = @min(count.shared, self.units);
            self.owner.shared_active -= returned;
            count.shared -= returned;
            count.total -= self.units;
            if (count.total == 0) _ = self.owner.active.remove(self.key);
        }
    };

    pub fn acquire(self: *Admission, a: Allocator, tenant: []const u8, limit: u16) !Lease {
        return self.admit(a, tenant, limit, null, 0, 1);
    }

    pub fn acquireRequest(self: *Admission, a: Allocator, tenant: []const u8, profile: Profile) !Lease {
        const limits = profile.placement.forTenant(tenant).limits;
        return self.admit(a, tenant, limits.concurrency orelse profile.max_concurrent_requests, profile.placement.shared_slots, limits.reserved_slots, 1);
    }

    /// Apply the reservation inside the same admission critical section as
    /// foreground requests. Count all in-flight work against the lower cap.
    pub fn acquireMaintenance(self: *Admission, a: Allocator, tenant: []const u8, profile: Profile) !Lease {
        const limits = profile.placement.forTenant(tenant).limits;
        const floor = if (profile.placement.transfers) |b| b.foreground_slots else 0;
        const pool = if (profile.placement.shared_slots) |n| n -| floor else null;
        return self.admit(a, tenant, (limits.concurrency orelse profile.max_concurrent_requests) -| floor, pool, limits.reserved_slots, 1);
    }

    pub fn acquireUnits(self: *Admission, a: Allocator, tenant: []const u8, limit: ?u16, shared: ?u32, units: u16) !Lease {
        return self.admit(a, tenant, limit orelse std.math.maxInt(u16), shared, 0, units);
    }

    fn admit(self: *Admission, a: Allocator, tenant: []const u8, limit: u16, shared: ?u32, reserved: u16, units: u16) !Lease {
        if (tenant.len == 0 or limit == 0 or units == 0) return error.Forbidden;
        var key: [32]u8 = undefined;
        std.crypto.hash.Blake3.hash(tenant, &key, .{});
        self.mutex.lockUncancelable(std.Options.debug_io);
        defer self.mutex.unlock(std.Options.debug_io);
        // Check capacity before inserting. A stream of rejected, previously
        // unseen tenant IDs must not grow the live request map.
        const existing = self.active.getPtr(key);
        const current: Counts = if (existing) |counts| counts.* else .{};
        if (units > limit -| current.total) return error.TenantOverloaded;
        const borrow = units -| (reserved -| current.total);
        if (borrow > @as(usize, shared orelse std.math.maxInt(u32)) -| self.shared_active) return error.TenantOverloaded;
        const slot = existing orelse blk: {
            const entry = try self.active.getOrPut(a, key);
            entry.value_ptr.* = .{};
            break :blk entry.value_ptr;
        };
        slot.total += units;
        slot.shared += borrow;
        self.shared_active += borrow;
        return .{ .owner = self, .key = key, .units = units };
    }

    pub fn deinit(self: *Admission, a: Allocator) void {
        std.debug.assert(self.active.count() == 0 and self.shared_active == 0);
        self.active.deinit(a);
    }
};

test "protected SQL families bind one tenant and index ranges keep grants private" {
    var owner = [_]u8{'a'};
    const base = Profile.Table{ .table_id = 7, .policy_generation = 1, .catalog_epoch = 1, .exclusive_tenant = &owner };
    var profile = Profile{
        .tables = &.{base},
        .grants_table_id = 5,
        .placement = .{ .tenant_index_ranges = true, .overrides = &.{.{ .tenant_id = "a", .consensus_groups = .dedicated, .node_ids = &.{ 4, 5, 6 } }} },
    };
    try profile.validate();
    var copy = profile;
    try copy.cloneTables(std.testing.allocator);
    defer copy.freeTables(std.testing.allocator);
    owner[0] = 'b';
    try std.testing.expectEqualStrings("a", (try copy.lookup(7)).exclusive_tenant.?);
    try std.testing.expect(copy.tenantKeys(5));
    try std.testing.expectError(error.Forbidden, copy.lookup(5));
    profile.grants_table_id = null;
    try std.testing.expectError(error.InvalidConfig, profile.validate());
    profile.grants_table_id = 5;
    owner[0] = 0;
    try std.testing.expectError(error.InvalidConfig, profile.validate());
}

test "profile refuses ambiguous, missing, stale and deactivated table generations" {
    const boundary: Profile.Table = .{ .table_id = 1, .policy_generation = 4, .catalog_epoch = 9 };
    const shared: Profile.Table = .{ .table_id = 2, .shared_reference = true };
    const profile: Profile = .{ .tables = &.{ boundary, shared } };
    try profile.validate();
    try std.testing.expectError(error.Forbidden, profile.lookup(3));
    try (try profile.lookup(1)).requireServing(4, 9);
    try std.testing.expectError(error.Forbidden, boundary.requireServing(null, null));
    try std.testing.expectError(error.Forbidden, boundary.requireServing(5, 9));
    try std.testing.expectError(error.Forbidden, boundary.requireServing(4, 10));
    try std.testing.expectError(error.Forbidden, shared.requireServing(4, 9));
    try std.testing.expectError(error.InvalidConfig, (Profile{ .tables = &.{ shared, shared } }).validate());
    try std.testing.expectError(error.InvalidConfig, (Profile{ .tables = &.{.{ .table_id = 1 }} }).validate());
    try std.testing.expectError(error.InvalidConfig, (Profile{ .tables = &.{.{ .table_id = 2, .shared_reference = true, .tenant_keys = true }} }).validate());
}

test "maintenance leaves tenant and aggregate headroom for foreground work" {
    const a = std.testing.allocator;
    var gate: Admission = .{};
    defer gate.deinit(a);
    var p: Profile = .{ .tables = &.{}, .max_concurrent_requests = 2, .placement = .{ .shared_slots = 2, .transfers = .{ .foreground_slots = 1 } } };
    try p.validate();
    const first = try gate.acquireMaintenance(a, "a", p);
    defer first.release();
    try std.testing.expectError(error.TenantOverloaded, gate.acquireMaintenance(a, "a", p));
    try std.testing.expectError(error.TenantOverloaded, gate.acquireMaintenance(a, "b", p));
    const read = try gate.acquireRequest(a, "a", p);
    defer read.release();
    p.placement.transfers.?.foreground_slots = 2;
    try std.testing.expectError(error.InvalidConfig, p.validate());
}

test "weighted document requests release their exact charge and never enqueue" {
    const a = std.testing.allocator;
    var gate: Admission = .{};
    defer gate.deinit(a);
    const large = try gate.acquireUnits(a, "a", 6, 8, 5);
    try std.testing.expectError(error.TenantOverloaded, gate.acquireUnits(a, "a", 6, 8, 2));
    try std.testing.expectError(error.TenantOverloaded, gate.acquireUnits(a, "b", null, 8, 4));
    try std.testing.expectEqual(1, gate.active.count());
    const small = try gate.acquireUnits(a, "a", 6, 8, 1);
    large.release();
    const b = try gate.acquireUnits(a, "b", null, 8, 7);
    small.release();
    b.release();
}

test "reserved tenant slots survive shared saturation and return borrowed slots first" {
    const a = std.testing.allocator;
    const profile: Profile = .{ .tables = &.{}, .placement = .{ .shared_slots = 1, .overrides = &.{.{ .tenant_id = "a", .limits = .{ .reserved_slots = 1 } }} } };
    try profile.validate();
    var gate: Admission = .{};
    defer gate.deinit(a);
    const other = try gate.acquireRequest(a, "b", profile);
    const first = try gate.acquireRequest(a, "a", profile);
    try std.testing.expectError(error.TenantOverloaded, gate.acquireRequest(a, "new", profile));
    try std.testing.expectEqual(2, gate.active.count());
    other.release();
    const next = try gate.acquireRequest(a, "a", profile);
    defer next.release();
    first.release();
    const available = try gate.acquireRequest(a, "c", profile);
    available.release();
}

test "a saturated tenant cannot consume another tenant's concurrency budget" {
    var admission: Admission = .{};
    const a = std.testing.allocator;
    defer admission.deinit(a);
    const first = try admission.acquire(a, "busy", 1);
    try std.testing.expectError(error.TenantOverloaded, admission.acquire(a, "busy", 1));
    const second = try admission.acquire(a, "quiet", 1);
    defer second.release();
    first.release();
    const retry = try admission.acquire(a, "busy", 1);
    defer retry.release();
}

test "automatic splits prefer whole tenant boundaries and preserve hot-tenant progress" {
    const profile: Profile = .{ .tables = &.{.{ .table_id = 17, .tenant_keys = true, .policy_generation = 2, .catalog_epoch = 10 }} };
    const mid = "t/YmV0YQ/eA";
    try std.testing.expectEqualStrings("t/YmV0YQ/", profile.splitKey(17, "t/YWxwaGE/", mid));
    try std.testing.expectEqualStrings(mid, profile.splitKey(17, "t/YmV0YQ/", mid));
    try std.testing.expectEqualStrings(mid, profile.splitKey(18, "", mid));
    for ([_][]const u8{ "t//a", "t/!!/a", "t/YQ", "t/YQ/", "t/AA/d", "legacy" }) |bad| try std.testing.expectEqualStrings(bad, profile.splitKey(17, "", bad));
    try std.testing.expectError(error.InvalidConfig, (Profile{ .tables = profile.tables, .grants_table_id = 17 }).validate());
    try std.testing.expectError(error.InvalidConfig, (Profile{ .tables = &.{.{ .table_id = 17, .audience_scoped = true, .policy_generation = 2, .catalog_epoch = 10 }} }).validate());
}

test "placement index distinguishes whole tables from staging, grants and shared keys" {
    const a = std.testing.allocator;
    const nodes = [_]u64{ 2, 3, 4 };
    const profile: Profile = .{
        .tables = &.{
            .{ .table_id = 9, .tenant_keys = true, .exclusive_tenant = "b" },
            .{ .table_id = 6, .tenant_keys = true },
            .{ .table_id = 7, .exclusive_tenant = "a" },
            .{ .table_id = 8, .partition = .{ .tenant_id = "a", .name = "dedicated", .mode = .dedicated } },
        },
        .grants_table_id = 10,
        .placement = .{
            .tenant_index_ranges = true,
            .staging_table_ids = &.{5},
            .overrides = &.{.{ .tenant_id = "a", .consensus_groups = .dedicated, .node_ids = &nodes }},
        },
    };
    var index = try Profile.PlacementIndex.init(a, profile);
    defer index.deinit(a);
    for ([_]u64{ 5, 6, 10 }) |id| {
        try std.testing.expect(index.usesTenantSpans(id));
        try std.testing.expectEqualSlices(u64, &nodes, index.pool(id, "t/YQ/", "t/YQ0"));
        try std.testing.expectEqual(0, index.pool(id, "", "").len);
    }
    for ([_]u64{ 7, 8 }) |id| {
        try std.testing.expect(!index.usesTenantSpans(id));
        try std.testing.expectEqualSlices(u64, &nodes, index.pool(id, "", ""));
    }
    for ([_]u64{ 9, 11 }) |id| {
        try std.testing.expect(!index.usesTenantSpans(id));
        try std.testing.expectEqual(0, index.pool(id, "t/YQ/", "t/YQ0").len);
    }
}

test "cluster quota requires a private ledger and bounded leases" {
    var profile: Profile = .{ .tables = &.{}, .cluster_quota = .{ .concurrent = 1 } };
    try std.testing.expectError(error.InvalidConfig, profile.validate());
    profile.grants_table_id = 17;
    try profile.validate();
    for ([_]Profile.Quota{
        .{ .concurrent = 0 },                  .{ .concurrent = 257 },
        .{ .concurrent = 1, .lease_ms = 999 }, .{ .concurrent = 1, .lease_ms = 300001 },
    }) |invalid| {
        profile.cluster_quota = invalid;
        try std.testing.expectError(error.InvalidConfig, profile.validate());
    }
}

test "cluster quota preserves charges through release and clock rollback, and expires abandoned slots" {
    var arena = std.heap.ArenaAllocator.init(std.testing.allocator);
    defer arena.deinit();
    const a = arena.allocator();
    const quota: Profile.Quota = .{ .concurrent = 1, .requests_per_minute = 2, .lease_ms = 1000 };
    const x: Profile.Quota.Nonce = @splat(1);
    const y: Profile.Quota.Nonce = @splat(2);
    try std.testing.expectError(error.MissingField, std.json.parseFromSliceLeaky(Profile.Quota.Ledger, a, "{}", .{}));
    const first = try quota.advance(a, .empty, x, 60000, true);
    try std.testing.expectError(error.TenantOverloaded, quota.advance(a, first, y, 60999, true));
    try std.testing.expectError(error.TenantQuotaUnavailable, quota.advance(a, first, x, 61000, false));
    const second = try quota.advance(a, first, y, 61000, true);
    try std.testing.expectError(error.TenantQuotaUnavailable, quota.advance(a, second, x, 61001, false));
    const released = try quota.advance(a, second, y, 61002, false);
    try std.testing.expectEqual(0, released.slots.len);
    try second.confirm(1, 2, y, 61001, true);
    try released.confirm(2, 3, y, 61002, false);
    try std.testing.expectError(error.TenantQuotaUnavailable, second.confirm(2, 2, y, 61001, true));
    try std.testing.expectError(error.TenantQuotaUnavailable, second.confirm(1, 2, y, 62000, true));
    try std.testing.expectError(error.TenantQuotaUnavailable, second.confirm(1, 2, x, 61001, true));
    try std.testing.expectError(error.TenantQuotaUnavailable, second.confirm(1, 2, y, 61001, false));
    try std.testing.expectError(error.TenantQuotaUnavailable, released.confirm(2, 0, y, 61002, false));
    for ([_]u64{ 59999, 61003, 119999 }) |now| {
        try std.testing.expectError(error.TenantOverloaded, quota.advance(a, released, x, now, true));
    }
    const next = try quota.advance(a, released, x, 120000, true);
    try std.testing.expectEqual(1, next.requests);
    try std.testing.expectEqual(2, next.minute);
}

test "external authority requires both a pinned grant table and a bounded local endpoint" {
    var p: Profile = .{ .tables = &.{}, .grants_table_id = 45, .external_acl = .{ .authority_id = 7, .port = 9070 } };
    try p.validate();
    p.grants_table_id = null;
    try std.testing.expectError(error.InvalidConfig, p.validate());
    p.grants_table_id = 45;
    for ([_]Profile.ExternalACL{
        .{ .authority_id = 0, .port = 9070 },
        .{ .authority_id = 7, .port = 0 },
        .{ .authority_id = 7, .port = 9070, .timeout_ms = 0 },
        .{ .authority_id = 7, .port = 9070, .timeout_ms = 30001 },
    }) |bad| {
        p.external_acl = bad;
        try std.testing.expectError(error.InvalidConfig, p.validate());
    }
}

test "following validated publications still pins the floor and isolates document capabilities" {
    var tables = [_]Profile.Table{.{ .table_id = 9, .policy_generation = 4, .catalog_epoch = 8, .tenant_column = "org_id", .follow_policy = true, .document_api = true, .tenant_keys = true }};
    var profile: Profile = .{ .tables = &tables };
    try profile.validate();
    try tables[0].requireServing(5, 9);
    try std.testing.expectError(error.Forbidden, tables[0].requireServing(3, 9));
    try std.testing.expectError(error.Forbidden, tables[0].requireServing(5, 7));
    try std.testing.expectError(error.Forbidden, tables[0].requireServing(null, null));
    tables[0].search_index = true;
    try std.testing.expectError(error.InvalidConfig, profile.validate());
    tables[0].search_index = false;
    tables[0].durable_changes = true;
    try std.testing.expectError(error.InvalidConfig, profile.validate());
    tables[0].durable_changes = false;
    tables[0].sql_writes = true;
    try std.testing.expectError(error.InvalidConfig, profile.validate());
    tables[0].document_writes = true;
    try std.testing.expectError(error.InvalidConfig, profile.validate());
    profile.grants_table_id = 11;
    try profile.validate();
    tables[0].adaptive_search = true;
    try std.testing.expectError(error.InvalidConfig, profile.validate());
    tables[0].search_index = true;
    try profile.validate();
    tables[0].search_index = false;
    tables[0].adaptive_search = false;
    var copy = profile;
    try copy.cloneTables(std.testing.allocator);
    defer copy.freeTables(std.testing.allocator);
    tables[0].tenant_column = "a OR b";
    try std.testing.expectError(error.InvalidConfig, profile.validate());
    try std.testing.expectEqualStrings("org_id", copy.tables[0].tenant_column);
    tables[0].tenant_column = "org_id";
    tables[0].audience_scoped = true;
    try std.testing.expectError(error.InvalidConfig, profile.validate());
}

test "replica delegation is exact, owned and restricted to managed targets" {
    const from: Profile.Table = .{ .table_id = 7, .policy_generation = 4, .catalog_epoch = 8, .document_api = true, .document_writes = true, .durable_changes = true, .tenant_keys = true };
    var tables = [_]Profile.Table{ from, from };
    const target = &tables[1];
    target.table_id = 8;
    target.server_jobs = true;
    target.replica_principal = "basic:writer";
    var profile: Profile = .{ .tables = &tables, .grants_table_id = 11 };
    try std.testing.expectError(error.InvalidConfig, profile.validate());
    target.replica_source = 7;
    try profile.validate();
    var copy = profile;
    try copy.cloneTables(std.testing.allocator);
    defer copy.freeTables(std.testing.allocator);
    try std.testing.expectEqualStrings("basic:writer", copy.tables[1].replica_principal.?);
    try std.testing.expect(copy.tables[1].replica_principal.?.ptr != target.replica_principal.?.ptr);
    for ([_][]const u8{ "basic:", "api-key:", "trusted:writer", "basic:w\x00" }) |bad| {
        target.replica_principal = bad;
        try std.testing.expectError(error.InvalidConfig, profile.validate());
    }
    target.replica_principal = "api-key:key";
    try profile.validate();
    target.durable_changes = false;
    try std.testing.expectError(error.InvalidConfig, profile.validate());
}

test "native SQL, snapshot, log and executable job capabilities are independent and opt in" {
    var tables = [_]Profile.Table{.{ .table_id = 9, .policy_generation = 4, .catalog_epoch = 8 }};
    var profile: Profile = .{ .tables = &tables };
    const entry = &tables[0];
    entry.native_sql_writes = true;
    try std.testing.expectError(error.InvalidConfig, profile.validate());
    profile.grants_table_id = 11;
    try std.testing.expectError(error.InvalidConfig, profile.validate());
    entry.online_rekey = true;
    try profile.validate();
    entry.tenant_keys = true;
    try std.testing.expectError(error.InvalidConfig, profile.validate());
    entry.tenant_keys = false;
    entry.allow_global_conflicts = true;
    try std.testing.expectError(error.InvalidConfig, profile.validate());
    entry.online_rekey = false;
    try profile.validate();
    entry.tenant_keys = true;
    try std.testing.expectError(error.InvalidConfig, profile.validate());
    entry.allow_global_conflicts = false;
    try profile.validate();
    profile.pgwire_writes = true;
    try std.testing.expectError(error.InvalidConfig, profile.validate());
    profile.pgwire_sessions = true;
    try std.testing.expectError(error.InvalidConfig, profile.validate());
    profile.pgwire_reads = true;
    try profile.validate();
    entry.document_api = true;
    try std.testing.expectError(error.InvalidConfig, profile.validate());
    entry.native_sql_writes = false;
    entry.export_rows = true;
    try std.testing.expectError(error.InvalidConfig, profile.validate());
    entry.native_jobs = true;
    try std.testing.expectError(error.InvalidConfig, profile.validate());
    entry.document_writes = true;
    try profile.validate();
    entry.restore_rows = true;
    try std.testing.expectError(error.InvalidConfig, profile.validate());
    entry.restore_rows = false;
    entry.sql_transactions = true;
    try std.testing.expectError(error.InvalidConfig, profile.validate());
    entry.sql_writes = true;
    try std.testing.expectError(error.InvalidConfig, profile.validate());
    entry.sql_transactions = false;
    entry.raw_changes = true;
    try std.testing.expectError(error.InvalidConfig, profile.validate());
    entry.durable_changes = true;
    entry.sql_transactions = true;
    entry.restore_rows = true;
    try profile.validate();
    entry.wasm_jobs = true;
    try std.testing.expectError(error.InvalidConfig, profile.validate());
    entry.server_jobs = true;
    try profile.validate();
}

test "tenant transaction admission preserves defaults and bounds custom fanout" {
    var profile = Profile{ .tables = &.{} };
    try profile.validate();
    try std.testing.expectEqual(@as(u16, 128), profile.transaction_limits.statements);
    try std.testing.expectEqual(@as(u16, 8), profile.transaction_limits.tables);
    profile.transaction_limits = .{ .statements = 4096, .tables = 64 };
    try profile.validate();
    for ([_]Profile.TransactionLimits{ .{ .statements = 0 }, .{ .tables = 0 }, .{ .statements = 4097 }, .{ .tables = 65 } }) |bad| {
        profile.transaction_limits = bad;
        try std.testing.expectError(error.InvalidConfig, profile.validate());
    }
}

test "physical partitions require a unique source, a worker and bounded capacity" {
    var root = Profile.Table{ .table_id = 1, .policy_generation = 1, .catalog_epoch = 1, .tenant_keys = true, .document_api = true, .document_writes = true, .durable_changes = true, .partitioned = true };
    var child = root;
    child.table_id = 2;
    child.partitioned = false;
    child.replica_source = 1;
    child.partition = .{ .tenant_id = "a", .name = "private_docs", .mode = .automatic };
    child.server_jobs = true;
    var tables = [_]Profile.Table{ root, child, child };
    var profile = Profile{ .grants_table_id = 5, .tables = tables[0..2] };
    try std.testing.expectError(error.InvalidConfig, profile.validate());
    tables[1].replica_principal = "basic:copier";
    try std.testing.expectError(error.InvalidConfig, profile.validate());
    profile.placement.automatic_slots = 1;
    try profile.validate();
    profile.placement.overrides = &.{.{ .tenant_id = "a", .consensus_groups = .partition, .node_ids = &.{ 3, 4 } }};
    try std.testing.expectError(error.InvalidConfig, profile.validate());
    profile.placement.overrides = &.{};
    tables[1].partition.?.isolate = true;
    try std.testing.expectError(error.InvalidConfig, profile.validate());
    profile.placement.overrides = &.{.{ .tenant_id = "a", .consensus_groups = .partition, .node_ids = &.{ 3, 4, 5 } }};
    try profile.validate();
    tables[2] = tables[1];
    tables[2].table_id = 3;
    tables[2].partition.?.name = "second";
    profile.tables = &tables;
    profile.placement.automatic_slots = 2;
    try std.testing.expectError(error.InvalidConfig, profile.validate());
    profile.tables = tables[0..2];
    root.partitioned = false;
    tables[0] = root;
    try std.testing.expectError(error.InvalidConfig, profile.validate());
}

test "serving directory preserves inventory order, pool fallback and profile wire format" {
    const root = Profile.Table{ .table_id = 101, .policy_generation = 1, .catalog_epoch = 1, .tenant_keys = true, .document_api = true, .document_writes = true, .durable_changes = true, .partitioned = true };
    var copy = root;
    copy.table_id = 99;
    copy.partitioned = false;
    copy.replica_source = root.table_id;
    copy.server_jobs = true;
    copy.partition = .{ .tenant_id = "", .name = "pool", .pooled = true, .mode = .catalog };
    var tables: [10]Profile.Table = undefined;
    tables[0] = copy;
    tables[1] = root;
    copy.replica_principal = "basic:copy";
    for (tables[2..], [_][]const u8{ "z", "aa", "b", "x", "y", "d", "f", "a" }, 2..) |*item, tenant, i| {
        copy.table_id = i;
        copy.partition = .{ .name = tenant, .tenant_id = tenant, .mode = .dedicated };
        item.* = copy;
    }
    const source = Profile{ .tables = &tables, .grants_table_id = 100, .placement = .{ .automatic_slots = 1, .transfers = .{} } };
    try source.validate();
    const Runner = struct {
        fn clone(a: Allocator, profile: Profile) !void {
            var copy_profile = profile;
            try copy_profile.cloneTables(a);
            defer copy_profile.freeTables(a);
            try std.testing.expectEqual(19, copy_profile.directory.ordinals.len);
            for (profile.tables, copy_profile.tables) |raw, item| {
                try std.testing.expectEqual(raw.table_id, item.table_id);
                try std.testing.expectEqualDeep(raw, try copy_profile.lookup(raw.table_id));
                if (raw.partition) |p| try std.testing.expectEqualDeep(raw, copy_profile.partitionFor(101, p.tenant_id).?);
            }
            try std.testing.expectEqual(99, copy_profile.partitionFor(101, "missing").?.table_id);
            try std.testing.expect(copy_profile.partitionFor(99, "a") == null);
            try std.testing.expectError(error.Forbidden, copy_profile.lookup(100));
            try std.testing.expectError(error.Forbidden, copy_profile.lookup(1));
        }
    };
    const a = std.testing.allocator;
    try std.testing.checkAllAllocationFailures(a, Runner.clone, .{source});
    var served = source;
    try served.cloneTables(a);
    defer served.freeTables(a);
    for ([_]bool{ false, true }) |emit| {
        const wire = try std.json.Stringify.valueAlloc(a, served, .{ .emit_null_optional_fields = emit });
        defer a.free(wire);
        try std.testing.expect(std.mem.indexOf(u8, wire, "\"directory\"") == null);
        try std.testing.expectEqual(emit, std.mem.indexOf(u8, wire, "\"external_acl\":null") != null);
        var raw = try std.json.parseFromSlice(Profile, a, wire, .{});
        defer raw.deinit();
        try raw.value.validate();
        try std.testing.expectEqualDeep(source, raw.value);
    }
    const forbidden = "{\"directory\":{},\"tables\":[]}";
    try std.testing.expectError(error.UnknownField, std.json.parseFromSlice(Profile, a, forbidden, .{}));
    var object = try std.json.parseFromSlice(std.json.Value, a, forbidden, .{});
    defer object.deinit();
    try std.testing.expectError(error.UnknownField, std.json.parseFromValue(Profile, a, object.value, .{}));
}

test "serving directory resolves the last table at maximum inventory size" {
    var arena = std.heap.ArenaAllocator.init(std.testing.allocator);
    defer arena.deinit();
    const a = arena.allocator();
    const input = try a.alloc(Profile.Table, 4096);
    for (input, 0..) |*t, i| t.* = .{ .table_id = input.len - i, .shared_reference = true };
    var served = Profile{ .tables = input };
    try served.validate();
    try served.cloneTables(a);
    defer served.freeTables(a);
    try std.testing.expectEqual(input.len, served.directory.ordinals.len);
    for (input) |*t| try std.testing.expectEqual(t.table_id, (try served.lookup(t.table_id)).table_id);
    try std.testing.expectError(error.Forbidden, served.lookup(4097));
    try std.testing.expect(served.partitionFor(1, "a") == null);
    var subset = served;
    subset.tables = subset.tables[1..];
    try std.testing.expectError(error.Forbidden, subset.lookup(4096));
}

test "tenant placement copies every owned field and preserves existing execution ceilings" {
    const Runner = struct {
        fn run(a: Allocator) !void {
            var profile = Profile{
                .tables = &.{.{ .table_id = 1, .native_vector_index = "dense", .native_text_index = "words", .replica_principal = "reader", .partition = .{ .tenant_id = "a", .name = "copy", .mode = .dedicated } }},
                .placement = .{ .staging_table_ids = &.{55}, .revision = "aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa", .overrides = &.{
                    .{ .tenant_id = "z", .limits = .{ .concurrency = 2 } },
                    .{ .tenant_id = "a", .consensus_groups = .dedicated, .node_ids = &.{ 1, 2, 3 } },
                } },
            };
            try profile.cloneTables(a);
            defer profile.freeTables(a);
            try std.testing.expectEqual(2, profile.concurrency("z"));
            try std.testing.expectEqual(8, profile.concurrency("x"));
            try std.testing.expect(profile.tenantKeys(55));
            try std.testing.expectError(error.Forbidden, profile.lookup(55));
            var plan = try Profile.placement_types.Plan.init(a, profile.placement);
            defer plan.deinit(a);
            try std.testing.expectEqualSlices(u64, &.{ 1, 2, 3 }, plan.pool("t/YQ/", "t/YQ0"));
        }
    };
    try std.testing.checkAllAllocationFailures(std.testing.allocator, Runner.run, .{});
    var defaults: struct { scan_rows: usize, spill_bytes: u64, retained_bytes: usize } = .{ .scan_rows = 100, .spill_bytes = 13, .retained_bytes = 80 };
    const limits: Profile.placement_types.Limits = .{ .memory_bytes = 200, .scan_rows = 15, .spill_bytes = 0 };
    limits.tighten(&defaults);
    try std.testing.expectEqual(80, defaults.retained_bytes);
    try std.testing.expectEqual(15, defaults.scan_rows);
    try std.testing.expectEqual(0, defaults.spill_bytes);
    for ([_]Profile.placement_types.Limits{ .{ .candidates = 0 }, .{ .evidence_rows = 65537 }, .{ .memory_bytes = 0 }, .{ .timeout_ms = 0 } }) |bad| {
        const placement: Profile.placement_types.Policy = .{ .overrides = &.{.{ .tenant_id = "a", .limits = bad }} };
        try std.testing.expectError(error.InvalidConfig, placement.validate(true));
    }
    const conflicting: Profile.placement_types.Policy = .{ .overrides = &.{
        .{ .tenant_id = "x", .consensus_groups = .dedicated, .node_ids = &.{1} },
        .{ .tenant_id = "y", .consensus_groups = .dedicated, .node_ids = &.{1} },
    } };
    try std.testing.expectError(error.InvalidConfig, conflicting.validate(true));
    var quotas = Profile{ .grants_table_id = 1, .tables = &.{}, .placement = .{ .overrides = &.{.{ .tenant_id = "a", .limits = .{ .cluster_concurrency = 4, .requests_per_minute = 25 } }} } };
    try std.testing.expectError(error.InvalidConfig, quotas.validate());
    quotas.cluster_quota = .{ .concurrent = 8 };
    try quotas.validate();
    try std.testing.expectEqual(4, quotas.clusterQuota("a").?.concurrent);
    try std.testing.expectEqual(25, quotas.clusterQuota("a").?.requests_per_minute);
    try std.testing.expectEqual(8, quotas.clusterQuota("b").?.concurrent);
    quotas.cluster_quota = .{ .concurrent = 2, .requests_per_minute = 10 };
    try std.testing.expectEqual(quotas.cluster_quota.?, quotas.clusterQuota("a").?);
    quotas.tables = &.{.{ .table_id = 2, .shared_reference = true }};
    for ([_][]const u64{ &.{0}, &.{1}, &.{2}, &.{ 3, 3 } }) |invalid| {
        quotas.placement.staging_table_ids = invalid;
        try std.testing.expectError(error.InvalidConfig, quotas.validate());
    }
    quotas.placement.staging_table_ids = &.{3};
    try quotas.validate();
}
