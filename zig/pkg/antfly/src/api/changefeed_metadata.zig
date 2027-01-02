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

//! Internal metadata authority for feed owners. This is not a public state
//! inspection API: raw records contain private root positions and policy data.
//! Only a trusted internal maintenance principal may invoke this capability.
//! Public authorization and ownership checks precede creation of that context.
const std = @import("std");
const record_reader = @import("antfly-json").records;
const control = @import("../metadata/changefeed_control.zig");
const local = @import("antfly_local_sources");
const Context = local.api_operation.RequestContext;
const A = std.mem.Allocator;
pub const path = "/internal/v1/catalog/changefeed-state-v1";
pub const max_wire_bytes = control.max_state_bytes * 6 + 4096;
pub const max_scan_wire_bytes = 16 * 1024;
pub const Action = enum { read, authority, mutate, scan_maintenance };
pub const ScanRequest = struct {
    now: u64,
    after: ?control.Id = null,
    pressure: bool = false,

    pub fn jsonStringify(self: ScanRequest, jw: anytype) !void {
        try jw.beginObject();
        try jw.objectField("now");
        try jw.write(self.now);
        try jw.objectField("after");
        try jw.write(self.after);
        if (self.pressure) {
            try jw.objectField("pressure");
            try jw.write(true);
        }
        try jw.endObject();
    }
};
pub const ScanReply = struct {
    request: ScanRequest,
    ids: []const control.Id,
    next: ?control.Id,

    fn validate(self: ScanReply, expected: ScanRequest) !void {
        if (!std.meta.eql(self.request, expected) or self.ids.len > control.MaintenanceScan.limit)
            return error.ChangefeedCorrupt;
        var previous = expected.after;
        for (self.ids) |id| {
            if (std.mem.allEqual(u8, &id, 0)) return error.ChangefeedCorrupt;
            if (previous) |prior| if (std.mem.order(u8, &prior, &id) != .lt) return error.ChangefeedCorrupt;
            previous = id;
        }
        if (self.next) |next| {
            if (std.mem.allEqual(u8, &next, 0)) return error.ChangefeedCorrupt;
            if (expected.after) |after| if (std.mem.order(u8, &after, &next) != .lt) return error.ChangefeedCorrupt;
            if (previous) |prior| if (std.mem.order(u8, &prior, &next) == .gt) return error.ChangefeedCorrupt;
        }
    }
};
pub const Request = struct {
    version: u16 = 1,
    action: Action,
    metadata_group_id: u64,
    metadata_incarnation: [32]u8,
    id: ?control.Id = null,
    write: ?[]const u8 = null,
    scan: ?ScanRequest = null,
    pub fn validate(self: Request) !void {
        if (self.version != 1 or self.metadata_group_id == 0 or std.mem.allEqual(u8, &self.metadata_incarnation, 0)) return error.InvalidChangefeed;
        if ((self.action == .scan_maintenance) != (self.scan != null)) return error.InvalidChangefeed;
        switch (self.action) {
            .read => if (self.id == null or self.write != null) return error.InvalidChangefeed,
            .authority => if (self.id != null or self.write != null) return error.InvalidChangefeed,
            .mutate => if (self.id != null or self.write == null or self.write.?.len == 0 or self.write.?.len > control.max_state_bytes) return error.InvalidChangefeed,
            .scan_maintenance => if (self.id != null or self.write != null or self.scan.?.now == 0) return error.InvalidChangefeed,
        }
    }
};
pub const Reply = struct {
    version: u16 = 1,
    action: Action,
    metadata_group_id: u64,
    metadata_incarnation: [32]u8,
    id: ?control.Id = null,
    state: ?[]const u8 = null,
    authority: ?control.Stamp = null,
    scan: ?ScanReply = null,
    pub fn jsonStringify(self: Reply, jw: anytype) !void {
        try jw.beginObject();
        inline for (comptime std.meta.fieldNames(Reply)) |field| {
            if (!std.mem.eql(u8, field, "scan") or self.scan != null) {
                try jw.objectField(field);
                try jw.write(@field(self, field));
            }
        }
        try jw.endObject();
    }

    pub fn validate(self: Reply, a: A, request: Request) !void {
        try request.validate();
        if (self.version != 1 or self.action != request.action or self.metadata_group_id != request.metadata_group_id or !std.mem.eql(u8, &self.metadata_incarnation, &request.metadata_incarnation)) return error.ChangefeedCorrupt;
        if ((self.action == .scan_maintenance) != (self.scan != null)) return error.ChangefeedCorrupt;
        switch (self.action) {
            .read => {
                if (self.id == null or !std.mem.eql(u8, &self.id.?, &request.id.?) or self.state == null or self.authority != null) return error.ChangefeedCorrupt;
                var parsed = try control.parse(a, self.state.?);
                defer parsed.deinit();
                if (parsed.value.phase != .empty and !std.mem.eql(u8, &parsed.value.id, &request.id.?)) return error.ChangefeedCorrupt;
            },
            .authority => {
                if (self.id != null or self.state != null) return error.ChangefeedCorrupt;
                if (self.authority) |stamp| if (stamp.sequence == 0 or std.mem.allEqual(u8, &stamp.incarnation, 0)) return error.ChangefeedCorrupt;
            },
            .mutate => if (self.id != null or self.state != null or self.authority != null) return error.ChangefeedCorrupt,
            .scan_maintenance => {
                if (self.id != null or self.state != null or self.authority != null) return error.ChangefeedCorrupt;
                try self.scan.?.validate(request.scan.?);
            },
        }
    }
};
pub fn parseRequest(a: A, bytes: []const u8) !std.json.Parsed(Request) {
    if (bytes.len == 0 or bytes.len > max_wire_bytes) return error.InvalidChangefeed;
    var parsed = try record_reader.parseFromSlice(Request, a, bytes, .{ .allocate = .alloc_always });
    errdefer parsed.deinit();
    try parsed.value.validate();
    return parsed;
}
pub const Port = struct {
    ptr: *anyopaque,
    read_fn: *const fn (*anyopaque, A, control.Id, Context) anyerror![]u8,
    mutate_fn: *const fn (*anyopaque, A, control.Write, Context) anyerror!void,
    authority_fn: *const fn (*anyopaque, A, Context) anyerror!?control.Stamp,
    boundary_dispatch: Boundary.Dispatch = Boundary.local_dispatch,
    pub const VTable = struct { read: @FieldType(Port, "read_fn"), mutate: @FieldType(Port, "mutate_fn"), authority: @FieldType(Port, "authority_fn") };
    const Boundary = local.runtime_callback_abi.Boundary(VTable);
    fn authorize(context: Context) !void {
        try context.ensureActive();
        const principal = context.principal orelse return error.Forbidden;
        if (principal.kind != .internal or !std.mem.eql(u8, principal.subject, "changefeed-maintenance")) return error.Forbidden;
    }
    pub fn read(self: Port, a: A, id: control.Id, context: Context) ![]u8 {
        try authorize(context);
        const bytes = try Boundary.call("read", self.boundary_dispatch, self.read_fn, .{ self.ptr, a, id, context });
        errdefer a.free(bytes);
        try context.ensureActive();
        var parsed = try control.parse(a, bytes);
        defer parsed.deinit();
        if (parsed.value.phase != .empty and !std.mem.eql(u8, &parsed.value.id, &id)) return error.ChangefeedCorrupt;
        return bytes;
    }
    pub fn mutate(self: Port, a: A, write: control.Write, context: Context) !void {
        try authorize(context);
        try write.validate();
        try Boundary.call("mutate", self.boundary_dispatch, self.mutate_fn, .{ self.ptr, a, write, context });
        // Cancellation after a successful callback cannot certify non-commit.
        context.ensureActive() catch return error.MetadataMutationOutcomeUnknown;
    }
    // The retained spool owners accept the same state contract as a local
    // metadata service. The port preserves its principal and outcome checks.
    pub const readChangefeedState = read;
    pub const mutateChangefeedState = mutate;

    /// Complete an authorized slot seal, or recover its exact start after an
    /// ambiguous write. The caller supplies the qualified cut and allocation.
    pub fn sealSlot(self: Port, a: A, write: control.Write, now: u64, context: Context) !control.SlotStart {
        try write.validate();
        if (write.mutation != .seal or write.mutation.seal.slot == null or now == 0) return error.InvalidChangefeed;
        self.mutate(a, write, context) catch |err| {
            if (err != error.MetadataMutationOutcomeUnknown) return err;
        };
        // The seal may have committed. Any failure to construct the exact
        // acknowledgement must retain the inspect-before-retry outcome.
        return self.readSlotStart(a, write, now, context) catch return error.MetadataMutationOutcomeUnknown;
    }

    /// Read-only recovery for the original authorized seal, including after
    /// reconnect. No mutation is issued on this path.
    pub fn readSlotStart(self: Port, a: A, original: control.Write, now: u64, context: Context) !control.SlotStart {
        try original.validate();
        if (original.mutation != .seal or original.mutation.seal.slot == null or now == 0) return error.InvalidChangefeed;
        const bytes = try self.read(a, original.id, context);
        defer a.free(bytes);
        var observed = try control.parse(a, bytes);
        defer observed.deinit();
        return control.recoverSlotStart(observed.value, original, now);
    }

    /// Apply the authorized drop once. An uncertain response is resolved by
    /// observing the same slot's durable closing or deleted state. A strictly
    /// newer live revision can instead prove non-commit to the slot owner.
    pub fn dropSlot(self: Port, a: A, write: control.Write, context: Context) !void {
        try write.validate();
        if (write.mutation != .slot or write.mutation.slot != .drop) return error.InvalidChangefeed;
        const drop = write.mutation.slot.drop;
        if (!std.mem.eql(u8, &write.id, &control.pg_slot.feedId(drop.database, drop.name))) return error.InvalidChangefeed;
        self.mutate(a, write, context) catch |err| {
            if (err != error.MetadataMutationOutcomeUnknown and err != error.ChangefeedConflict) return err;
            const bytes = self.read(a, write.id, context) catch return err;
            defer a.free(bytes);
            var observed = control.parse(a, bytes) catch return err;
            defer observed.deinit();
            const state = observed.value;
            const definition = state.definition orelse return err;
            const slot = state.slot orelse return err;
            if (state.revision < write.expected_revision or state.epoch != write.expected_epoch or
                !std.mem.eql(u8, &state.authority, &write.authority) or
                !std.mem.eql(u8, &definition.owner, &write.owner) or
                !std.mem.eql(u8, &definition.authorization, &write.authorization) or
                !std.mem.eql(u8, &slot.database, &drop.database) or
                !std.mem.eql(u8, slot.name, drop.name)) return err;
            if (state.phase == .closing or state.phase == .deleted) return;
            // Write.apply requires an exact revision. Closing is irreversible
            // within an epoch, so a later live revision means another change
            // won and even a delayed copy of this drop can no longer apply.
            const superseded = state.revision > write.expected_revision and
                (state.phase == .streaming or state.phase == .bootstrap or state.phase == .reset_required);
            // Even at the original revision, an active session blocks this
            // write permanently: the lease check uses the captured drop time,
            // not the clock when the proposal eventually reaches apply.
            if ((state.phase == .streaming or state.phase == .bootstrap) and
                slot.session != null and drop.now >= slot.observed_at and drop.now < slot.session_expires_at) return error.ReplicationSlotActive;
            if (superseded) return error.ReplicationSlotRevisionAdvanced;
            return err;
        };
    }

    pub fn authority(self: Port, a: A, context: Context) !?control.Stamp {
        try authorize(context);
        const result = try Boundary.call("authority", self.boundary_dispatch, self.authority_fn, .{ self.ptr, a, context });
        try context.ensureActive();
        if (result) |stamp| if (stamp.sequence == 0 or std.mem.allEqual(u8, &stamp.incarnation, 0)) return error.ChangefeedCorrupt;
        return result;
    }
    pub fn fromService(svc: anytype) Port {
        const Service = @typeInfo(@TypeOf(svc)).pointer.child;
        const Adapter = struct {
            fn cast(raw: *anyopaque) *Service {
                return @ptrCast(@alignCast(raw));
            }
            fn read(raw: *anyopaque, a: A, id: control.Id, context: Context) ![]u8 {
                try authorize(context);
                return control.readOnService(cast(raw), a, id, context);
            }
            fn mutate(raw: *anyopaque, a: A, write: control.Write, context: Context) !void {
                try authorize(context);
                return control.mutateOnService(cast(raw), a, write, context);
            }
            fn authority(raw: *anyopaque, a: A, context: Context) !?control.Stamp {
                try authorize(context);
                const self = cast(raw);
                try self.ensureLinearizableReadWithContext(context);
                const store = self.projectedStore() orelse return error.MissingMetadataStore;
                return store.getChangefeedAuthority(a, self.metadata_group_id);
            }
        };
        return .{ .ptr = svc, .read_fn = Adapter.read, .mutate_fn = Adapter.mutate, .authority_fn = Adapter.authority };
    }
};
/// Metadata HTTP serves this alongside the existing state port. Keeping the
/// scanner local to that server preserves the runtime callback layout.
pub const ScanPort = struct {
    ptr: *anyopaque,
    scan_fn: *const fn (*anyopaque, A, ScanRequest, Context) anyerror!control.MaintenanceScan,

    pub fn scan(self: ScanPort, a: A, input: ScanRequest, context: Context) !control.MaintenanceScan {
        try Port.authorize(context);
        if (input.now == 0) return error.InvalidChangefeed;
        const result = try self.scan_fn(self.ptr, a, input, context);
        try context.ensureActive();
        if (result.count > control.MaintenanceScan.limit) return error.ChangefeedCorrupt;
        try (ScanReply{ .request = input, .ids = result.items(), .next = result.next }).validate(input);
        return result;
    }

    pub fn fromService(svc: anytype) ScanPort {
        const Service = @typeInfo(@TypeOf(svc)).pointer.child;
        const Adapter = struct {
            fn scan(raw: *anyopaque, a: A, input: ScanRequest, context: Context) !control.MaintenanceScan {
                const self: *Service = @ptrCast(@alignCast(raw));
                try self.ensureLinearizableReadWithContext(context);
                const store = self.projectedStore() orelse return error.MissingMetadataStore;
                return store.scanChangefeedCandidates(a, self.metadata_group_id, input.now, input.after, input.pressure);
            }
        };
        return .{ .ptr = svc, .scan_fn = Adapter.scan };
    }
};

/// Request-scoped facade accepted by the shared feed/root/spool owners. No
/// synthetic proposal receipt or local projection is manufactured for a port.
pub const Client = struct {
    port: Port,
    pub fn readChangefeedState(self: *Client, a: A, id: control.Id, request: Context) ![]u8 {
        return self.port.read(a, id, request);
    }
    pub fn mutateChangefeedState(self: *Client, a: A, write: control.Write, request: Context) !void {
        return self.port.mutate(a, write, request);
    }
};

pub const test_support = if (@import("builtin").is_test) struct {
    const fixture = @import("../pg_spool_cleanup_test.zig");
    const Store = @import("../metadata/storage/apply_store.zig").ApplyStore;
    const Table = @import("../metadata/domain.zig").TableRecord;
    const group = local.common_group_ids.main_metadata_group_id;
    pub fn contracts() !void {
        const a = std.testing.allocator;
        var tmp = std.testing.tmpDir(.{});
        defer tmp.cleanup();
        const store_path = try std.fmt.allocPrint(a, ".zig-cache/tmp/{s}/feed-metadata-port", .{tmp.sub_path});
        defer a.free(store_path);
        var store = try Store.init(a, .{ .root_dir = store_path });
        defer store.deinit();
        var svc: fixture.Service = .{ .store = &store, .id = @splat(4) };
        const port = Port.fromService(&svc);
        const authorized: Context = .{ .principal = .{ .kind = .internal, .subject = "changefeed-maintenance" } };
        try std.testing.expectError(error.Forbidden, port.read(a, svc.id, .{}));
        try std.testing.expectError(error.Forbidden, port.authority(a, .{ .principal = .{ .kind = .user, .subject = "changefeed-maintenance" } }));
        try std.testing.expectEqual(@as(u64, 0), svc.proposals);
        try std.testing.expect((try port.authority(a, authorized)) == null);
        const table: Table = .{ .table_id = 7, .name = "docs", .schema_json = "{}" };
        try store.applyStandaloneCommand(group, .{ .upsert_table = table });
        var client: Client = .{ .port = port };
        const write: control.Write = .{ .id = svc.id, .authority = @splat(9), .owner = @splat(1), .authorization = @splat(2), .expected_revision = 0, .expected_epoch = 0, .mutation = .{ .create = .{ .id = svc.id, .definition = .{ .owner = @splat(1), .authorization = @splat(2), .tables = &.{.{ .table_id = 7, .binding = control.tableBinding(table), .policy_revision = 1, .contract = .native_document }} }, .now = 100, .expires_at = 1000 } } };
        svc.lose_ack = true;
        try std.testing.expectError(error.MetadataMutationOutcomeUnknown, control.mutateOnService(&client, a, write, authorized));
        svc.lose_ack = false;
        store.deinit();
        store = try Store.init(a, .{ .root_dir = store_path });
        const bytes = try control.readOnService(&client, a, svc.id, authorized);
        defer a.free(bytes);
        var parsed = try control.parse(a, bytes);
        defer parsed.deinit();
        try std.testing.expectEqual(@as(u64, 1), parsed.value.revision);
        const authority = (try port.authority(a, authorized)).?;
        try std.testing.expectEqual(@as(u64, 1), authority.sequence);
        try std.testing.expectEqual(write.authority, authority.incarnation);
        // A stale retry cannot manufacture a second creation or receipt.
        try std.testing.expectError(error.ChangefeedConflict, control.mutateOnService(&client, a, write, authorized));
        try std.testing.expectEqual(@as(u64, 1), svc.proposals);
        try std.testing.expectError(error.DeadlineExceeded, port.read(a, svc.id, .{ .principal = authorized.principal, .deadline_ns = 1 }));
        try slotSealRecovery(authorized);
        // Physical cache allocations vary between reads. Exercise the port's
        // owned response and parser cleanup against a deterministic callback.
        const Fixed = struct {
            bytes: []const u8,
            fn read(raw: *anyopaque, allocator: A, _: control.Id, _: Context) ![]u8 {
                const self: *@This() = @ptrCast(@alignCast(raw));
                return allocator.dupe(u8, self.bytes);
            }
        };
        var fixed: Fixed = .{ .bytes = bytes };
        const fixed_port: Port = .{ .ptr = &fixed, .read_fn = Fixed.read, .mutate_fn = undefined, .authority_fn = undefined };
        // JSON arena growth may fall back after a failed resize, so allocation
        // counts are not stable. Fail the two mandatory initial allocations:
        // the response copy and the parser's first allocation.
        for (0..2) |fail_index| {
            var failing = std.testing.FailingAllocator.init(a, .{ .fail_index = fail_index });
            try std.testing.expectError(error.OutOfMemory, readAllocations(failing.allocator(), fixed_port, svc.id, authorized));
            try std.testing.expectEqual(failing.allocated_bytes, failing.freed_bytes);
        }
    }
    fn slotSealRecovery(context: Context) !void {
        const a = std.testing.allocator;
        var arena = std.heap.ArenaAllocator.init(a);
        defer arena.deinit();
        const scratch = arena.allocator();
        const configuration: control.pg_slot.Configuration = .{ .database = @splat(8), .name = "slot", .consistent_lsn = 8192, .binding = .{ .publications = &.{"rows"}, .projection = @splat(7) } };
        const id = control.pg_slot.feedId(configuration.database, configuration.name);
        const definition: control.Definition = .{
            .owner = @splat(1),
            .authorization = @splat(2),
            .projection = .rows,
            .tables = &.{.{ .table_id = 7, .binding = @splat(3), .policy_revision = 1, .contract = .native_relational }},
        };
        const namespace: control.Namespace = [8]u8{ 0, 0, 0, 0, 0, 0, 0, 7 } ++ @as([16]u8, @splat(1));
        const stamp: control.Stamp = .{ .incarnation = @splat(9), .sequence = 1 };
        var state = try (control.Mutation{ .create = .{ .id = id, .definition = definition, .now = 100, .expires_at = 1000 } }).apply(scratch, .{}, stamp);
        state = try (control.Mutation{ .plan_roots = &.{.{ .namespace = namespace, .ownership_epoch = 1 }} }).apply(scratch, state, .{ .incarnation = stamp.incarnation, .sequence = 2 });
        state = try (control.Mutation{ .enroll = .{ .namespace = namespace, .ownership_epoch = 1, .grant_sequence = state.roots[0].grant_sequence, .consumer_epoch = 1, .start = 10 } }).apply(scratch, state, .{ .incarnation = stamp.incarnation, .sequence = 3 });
        const write: control.Write = .{ .id = id, .authority = stamp.incarnation, .owner = definition.owner, .authorization = definition.authorization, .expected_revision = state.revision, .expected_epoch = state.epoch, .mutation = .{ .seal = .{ .cut = @splat(7), .slot = configuration } } };
        const sealed = try write.apply(scratch, state, 4);
        try std.testing.expectEqual(configuration.binding.?.identity(), sealed.slot.?.binding.?.identity());
        var different = write;
        different.mutation.seal.slot.?.binding.?.projection = @splat(8);
        try std.testing.expectError(error.ChangefeedConflict, control.recoverSlotStart(sealed, different, 100));
        const Fake = struct {
            state: control.State,
            sealed: control.State,
            commit: bool = true,
            refreshed: ?control.Write = null,
            refreshes: usize = 0,
            reject: bool = false,
            acknowledge: bool = false,
            read_unavailable: bool = false,
            continuous_maintenance: bool = false,
            mutations: usize = 0,

            fn read(raw: *anyopaque, allocator: A, _: control.Id, _: Context) anyerror![]u8 {
                const self: *@This() = @ptrCast(@alignCast(raw));
                if (self.read_unavailable) return error.ReadUnavailable;
                return control.encode(allocator, self.state);
            }
            fn refresh(raw: *anyopaque, _: A, request: @import("../pgwire/backend.zig").Request) anyerror!control.Write {
                const self: *@This() = @ptrCast(@alignCast(raw));
                try request.check();
                self.refreshes += 1;
                self.reject = false;
                self.commit = true;
                return self.refreshed orelse error.TestUnexpectedResult;
            }

            fn mutate(raw: *anyopaque, _: A, _: control.Write, _: Context) anyerror!void {
                const self: *@This() = @ptrCast(@alignCast(raw));
                self.mutations += 1;
                if (self.continuous_maintenance) {
                    self.state.revision += 1;
                    self.state.authority_sequence += 1;
                    self.refreshed.?.expected_revision = self.state.revision;
                    return error.MetadataMutationOutcomeUnknown;
                }
                if (self.reject) return error.ChangefeedConflict;
                if (self.commit) self.state = self.sealed;
                if (self.acknowledge) return;
                return error.MetadataMutationOutcomeUnknown;
            }
        };
        var fake: Fake = .{ .state = state, .sealed = sealed, .commit = false };
        const port: Port = .{ .ptr = &fake, .read_fn = Fake.read, .mutate_fn = Fake.mutate, .authority_fn = undefined };
        try std.testing.expectError(error.MetadataMutationOutcomeUnknown, port.sealSlot(a, write, 101, context));
        try std.testing.expectEqual(@as(usize, 1), fake.mutations);
        fake.commit = true;
        const commands = @import("sql/transport/pgwire.zig").SlotCommands;
        const created = try commands.create(port, scratch, .{ .slot = configuration.name, .snapshot = .nothing }, write, 101, context);
        try std.testing.expectEqualStrings("CREATE_REPLICATION_SLOT", created.command_tag);
        try std.testing.expectEqualStrings("0/2000", created.rows[0][1].string);
        try std.testing.expect(created.rows[0][2] == .null);
        try std.testing.expect(created.mutation_outcome == .committed);
        try std.testing.expectEqual(@as(usize, 2), fake.mutations);
        const original_start = try port.readSlotStart(a, write, 101, context);
        try std.testing.expectEqual(configuration.consistent_lsn, original_start.consistent_lsn);
        try std.testing.expectEqual(sealed.latest_cursor, original_start.cursor);
        try std.testing.expectEqual(@as(usize, 2), fake.mutations);
        fake.acknowledge = true;
        fake.read_unavailable = true;
        try std.testing.expectError(error.MetadataMutationOutcomeUnknown, port.sealSlot(a, write, 101, context));
        try std.testing.expectEqual(@as(usize, 3), fake.mutations);
        fake.acknowledge = false;
        fake.read_unavailable = false;
        var drop = write;
        drop.expected_revision = sealed.revision;
        drop.mutation = .{ .slot = .{ .drop = .{ .database = configuration.database, .name = configuration.name, .now = 102 } } };
        fake.state = try (control.Mutation{ .slot = .{ .acquire = .{ .actor = @splat(4), .expected = 0, .now = 101, .expires = 150 } } }).apply(scratch, sealed, .{ .incarnation = stamp.incarnation, .sequence = 5 });
        fake.reject = true;
        try std.testing.expectError(error.ReplicationSlotActive, port.dropSlot(a, drop, context));
        var wrong_owner = drop;
        wrong_owner.owner[0] ^= 1;
        try std.testing.expectError(error.ChangefeedConflict, port.dropSlot(a, wrong_owner, context));
        fake.reject = false;
        fake.state = sealed;
        fake.sealed = try drop.apply(scratch, sealed, 5);
        fake.commit = false;
        try std.testing.expectError(error.MetadataMutationOutcomeUnknown, port.dropSlot(a, drop, context));
        try std.testing.expectEqual(@as(usize, 6), fake.mutations);
        fake.commit = true;
        const dropped = try commands.drop(port, a, .{ .drop_slot = .{ .slot = configuration.name, .wait = false } }, drop, context);
        try std.testing.expectEqualStrings("DROP_REPLICATION_SLOT", dropped.command_tag);
        try std.testing.expect(dropped.mutation_outcome == .committed);
        try std.testing.expectEqual(@as(usize, 7), fake.mutations);
        try std.testing.expectEqual(control.Phase.closing, fake.state.phase);
        var stale = drop;
        stale.expected_epoch += 1;
        try std.testing.expectError(error.MetadataMutationOutcomeUnknown, port.dropSlot(a, stale, context));
        const active = try (control.Mutation{ .slot = .{ .acquire = .{ .actor = @splat(4), .expected = 0, .now = 101, .expires = 150 } } }).apply(scratch, sealed, .{ .incarnation = stamp.incarnation, .sequence = 5 });
        fake.state = active;
        var refreshed = drop;
        refreshed.expected_revision = active.revision;
        refreshed.mutation.slot.drop.now = 150;
        fake.sealed = try refreshed.apply(scratch, active, 6);
        fake.refreshed = refreshed;
        fake.reject = true;
        var cancellation = std.atomic.Value(bool).init(false);
        const request: @import("../pgwire/backend.zig").Request = .{
            .statement = "DROP_REPLICATION_SLOT slot WAIT",
            .limit = 1,
            .io = std.testing.io,
            .deadline = .{ .clock = .awake, .raw = .{ .nanoseconds = std.math.maxInt(i96) } },
            .cancel_requested = &cancellation,
        };
        const refresh_port: commands.DropRefresh = .{ .ptr = &fake, .read = Fake.refresh };
        const waited = try commands.dropWait(port, a, .{ .drop_slot = .{ .slot = configuration.name, .wait = true } }, drop, request, context, refresh_port);
        try std.testing.expect(waited.mutation_outcome == .committed);
        try std.testing.expectEqual(@as(usize, 1), fake.refreshes);

        // A reader releases the session after DROP read the slot. The remote
        // mutation response is ambiguous, but this later *live* revision proves
        // the old conditional write can no longer apply. No WAIT is needed.
        const released = try (control.Mutation{ .slot = .{ .release = .{ .session = active.slot.?.session.?, .now = 102 } } }).apply(scratch, active, .{ .incarnation = stamp.incarnation, .sequence = 6 });
        var latest = drop;
        latest.expected_revision = released.revision;
        const no_wait: @import("../pgwire/replication_commands.zig").Command = .{ .drop_slot = .{ .slot = configuration.name, .wait = false } };
        fake.state = released;
        fake.sealed = try latest.apply(scratch, released, 7);
        fake.refreshed = latest;
        fake.commit = false;
        const before = fake.mutations;
        const raced = try commands.dropWait(port, a, no_wait, drop, request, context, refresh_port);
        try std.testing.expect(raced.mutation_outcome == .committed);
        try std.testing.expectEqual(before + 2, fake.mutations);
        try std.testing.expectEqual(@as(usize, 2), fake.refreshes);

        // No proof of non-commit, no replay. A stale or recreated slot
        // returned by reauthorization must not receive the second write.
        fake.state = released;
        fake.commit = false;
        try std.testing.expectError(error.MetadataMutationOutcomeUnknown, commands.dropWait(port, a, no_wait, latest, request, context, refresh_port));
        fake.read_unavailable = true;
        try std.testing.expectError(error.MetadataMutationOutcomeUnknown, commands.dropWait(port, a, no_wait, drop, request, context, refresh_port));
        fake.read_unavailable = false;
        try std.testing.expectEqual(@as(usize, 2), fake.refreshes);
        var recreated = latest;
        recreated.expected_epoch += 1;
        for ([_]control.Write{ drop, recreated }) |invalid| {
            fake.refreshed = invalid;
            fake.commit = false;
            try std.testing.expectError(error.ChangefeedConflict, commands.dropWait(port, a, no_wait, drop, request, context, refresh_port));
        }
        try std.testing.expectEqual(before + 6, fake.mutations);
        try std.testing.expectEqual(@as(usize, 4), fake.refreshes);

        // An active reader must still gate DROP without WAIT. Continuous
        // maintenance must not spin indefinitely under an unbounded request.
        fake.state = active;
        fake.commit = false;
        try std.testing.expectError(error.ReplicationSlotActive, commands.dropWait(port, a, no_wait, drop, request, context, refresh_port));
        var same_revision = drop;
        same_revision.expected_revision = active.revision;
        try std.testing.expectError(error.ChangefeedConflict, same_revision.apply(scratch, active, 6));
        try std.testing.expectError(error.ReplicationSlotActive, commands.dropWait(port, a, no_wait, same_revision, request, context, refresh_port));
        fake.state = released;
        fake.refreshed = latest;
        fake.continuous_maintenance = true;
        try std.testing.expectError(error.ChangefeedConflict, commands.dropWait(port, a, no_wait, latest, request, context, refresh_port));
        try std.testing.expectEqual(before + 12, fake.mutations);
        try std.testing.expectEqual(@as(usize, 7), fake.refreshes);
        cancellation.store(true, .release);
        try std.testing.expectError(error.QueryCanceled, commands.dropWait(port, a, .{ .drop_slot = .{ .slot = configuration.name, .wait = true } }, drop, request, context, refresh_port));
    }

    fn readAllocations(a: A, port: Port, id: control.Id, context: Context) !void {
        const bytes = try port.read(a, id, context);
        defer a.free(bytes);
    }
} else struct {};
