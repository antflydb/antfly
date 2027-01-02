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

//! Typed administrative caller for the existing system-catalog mutation.
//! The metadata owner checks live reports and signatures. These checks bind
//! its authenticated response to one request, including its particular slot.
const std = @import("std");
const record_reader = @import("antfly-json").records;
const A = std.mem.Allocator;
const Context = @import("antfly_local_sources").api_operation.RequestContext;
const Call = @import("../system_catalog/server_call.zig").Call;
const change = @import("managed_checkpoint_change.zig");
const archive = @import("managed_successor_archive.zig");
const policy = @import("managed_checkpoint_policy.zig");
const cohort = @import("managed_replica_cohort.zig");
const successor = @import("managed_checkpoint_successor.zig");

pub const Command = change.Command;
pub const Progress = change.Progress;

fn startReference(a: A, start: change.Start) !change.Reference {
    const range = start.next.scope.range;
    try start.requireScope(range.metadata_group_id, range.group_id);
    try start.next.validate(a);
    // Hash the same canonical voter bytes as the owner without keeping a
    // second copy of the potentially large roster alongside the command.
    var buf: [4096]u8 = undefined;
    var discard = std.Io.Writer.Discarding.init(&.{});
    var hash = std.Io.Writer.Hashed(std.crypto.hash.Blake3).initHasher(&discard.writer, cohort.durableHasher(), &buf);
    try std.json.Stringify.value(start.next, .{}, &hash.writer);
    try hash.writer.flush();
    if (discard.fullCount() > cohort.max_bytes) return error.CatalogCommandTooLarge;
    var next: [32]u8 = undefined;
    hash.hasher.final(&next);
    return .{
        .data_group = range.group_id,
        .operation = try successor.operationFor(start.predecessor, start.authorized_revision, start.sealed, start.generation, next),
    };
}

pub fn requireDecision(ref: change.Reference, decision: successor.Decision) !void {
    _ = try decision.encode();
    const operation = try successor.operationFor(decision.predecessor, decision.authorized_revision, decision.sealed, decision.membership.generation, decision.cut.cohort);
    if (decision.cut.data_group != ref.data_group or !std.meta.eql(operation, ref.operation))
        return error.CheckpointActivationChanged;
}

fn expectedReference(a: A, command: *const Command) !change.Reference {
    const ref = command.reference() orelse return startReference(a, command.start);
    try ref.validate();
    switch (command.*) {
        .start => unreachable,
        .inspect => |query| if (query.slot) |slot| {
            if (query.collected) return error.InvalidCheckpointActivation;
            try slot.validate(cohort.max_replicas);
        },
        .install => |*input| {
            const plan = input.candidate.offer.plan;
            const placement = input.candidate.placement;
            if (plan.group.group_id != ref.data_group or plan.cohort_digest == null or
                plan.replica_id == 0 or plan.replica_id > cohort.max_replicas or plan.replica_id != placement.replica_id or
                !std.meta.eql(plan.group, placement.group) or !std.meta.eql(plan.identity, placement.identity) or
                std.mem.allEqual(u8, &input.candidate.wrapping_sha256, 0)) return error.InvalidCheckpointActivation;
        },
        .collect => |*input| {
            const manifest = input.ballot.converted_manifest;
            if (manifest.len == 0 or manifest.len > change.max_manifest) return error.InvalidCheckpointActivation;
            var digest: [32]u8 = undefined;
            std.crypto.hash.sha2.Sha256.hash(manifest, &digest, .{});
            if (!std.meta.eql(digest, input.ballot.decision.target.converted.manifest_sha256))
                return error.CheckpointActivationChanged;
            try requireDecision(ref, input.ballot.decision);
        },
        .approve => |*input| {
            _ = try input.cut.encode();
            if (input.node == 0 or input.cut.data_group != ref.data_group) return error.InvalidCheckpointActivation;
        },
        .publish => |*input| try requireDecision(ref, input.decision),
    }
    return ref;
}

fn requireObserved(progress: Progress, ref: change.Reference, command: *const Command, digest: [32]u8) !void {
    if (!progress.observed or !std.meta.eql(progress.ref, ref) or
        !std.meta.eql(progress.command_sha256 orelse return error.InvalidResponse, digest) or
        progress.installed > cohort.max_replicas or progress.approvals > progress.installed) return error.InvalidResponse;
    if (progress.decision) |decision| try requireDecision(ref, decision);
    if ((command.* == .inspect) != (progress.live != null)) return error.InvalidResponse;
    if ((command.* == .inspect and command.inspect.collected) != (progress.collected_sha256 != null)) return error.InvalidResponse;
    if (command.* != .inspect and progress.receipt != null) return error.InvalidResponse;
    if (command.* != .publish and progress.archive_page != null) return error.InvalidResponse;
    if (command.* != .publish and (progress.published != null or progress.checksum != null or progress.approvals != 0))
        return error.InvalidResponse;
    switch (command.*) {
        .inspect => |query| {
            try progress.live.?.validate();
            if (query.collected) {
                if (query.slot != null or progress.receipt != null or progress.decision == null or
                    progress.live.?.catalog_revision < progress.decision.?.cut.catalog_revision or
                    progress.installed != progress.live.?.count or std.mem.allEqual(u8, &progress.collected_sha256.?, 0))
                    return error.InvalidResponse;
                return;
            }
            if (progress.installed != 0) return error.InvalidResponse;
            if (query.slot) |slot| {
                try slot.validate(progress.live.?.count);
                const receipt = progress.receipt orelse return error.InvalidResponse;
                const file = receipt.recipient;
                if (!std.meta.eql(slot, receipt.slot) or (slot.part == .approval and progress.decision == null) or
                    file.slot != slot.index or file.node == 0 or file.root_generation == 0 or
                    std.mem.allEqual(u8, &file.file_id, 0) or std.mem.allEqual(u8, &file.installed_digest, 0) or
                    std.mem.allEqual(u8, &file.wrapping_sha256, 0) or std.mem.allEqual(u8, &receipt.evidence_sha256, 0))
                    return error.InvalidResponse;
            } else if (progress.decision != null or progress.receipt != null) return error.InvalidResponse;
        },
        .start => if (progress.decision != null or progress.installed != 0) return error.InvalidResponse,
        .install => |*input| {
            if (progress.installed != 0) return error.InvalidResponse;
            // A refreshed file may still have the previously collected
            // ballot. It must belong to this exact operation and cohort.
            if (progress.decision) |decision| {
                if (!std.meta.eql(decision.cut.cohort, input.candidate.offer.plan.cohort_digest.?)) return error.InvalidResponse;
            }
        },
        .collect => |*input| {
            if (progress.installed < 2) return error.InvalidResponse;
            try input.ballot.decision.requireRetry(progress.decision orelse return error.InvalidResponse);
        },
        .approve => |*input| {
            const decision = progress.decision orelse return error.InvalidResponse;
            if (progress.installed != 0 or !std.meta.eql(input.cut, decision.cut)) return error.InvalidResponse;
        },
        .publish => |*input| {
            const decision = progress.decision orelse return error.InvalidResponse;
            try input.decision.requireRetry(decision);
            const published = progress.published orelse return error.InvalidResponse;
            _ = try published.encode();
            const checksum = progress.checksum orelse return error.InvalidResponse;
            if (input.observed_archive) |expected| try expected.require(published, checksum);
            const selector = if (input.observed_archive) |pin| pin.inventory else null;
            if (selector) |selected| {
                const page = &(progress.archive_page orelse return error.InvalidResponse);
                try page.require(selected);
                if (page.published.revision == published.revision) {
                    if (!std.meta.eql(page.published, published) or !std.meta.eql(page.checksum, checksum) or
                        !std.meta.eql(page.predecessor, decision.predecessor) or !std.meta.eql(page.source, decision.sealed) or
                        !std.meta.eql(page.converted, decision.target.converted)) return error.InvalidResponse;
                } else if (page.published.revision > published.revision or !std.meta.eql(page.published.scope, published.scope))
                    return error.InvalidResponse;
            } else if (progress.archive_page != null) return error.InvalidResponse;
            if (progress.installed < 2 or progress.approvals != progress.installed or std.mem.allEqual(u8, &checksum, 0) or
                published.revision <= decision.predecessor.revision or published.revision <= decision.cut.catalog_revision or
                !std.meta.eql(published.scope, decision.predecessor.scope) or !std.meta.eql(published.cohort, decision.cut.cohort))
                return error.InvalidResponse;
        },
    }
}

/// A retry goes through the same linearizable preflight as the first call.
/// Completed publication can be observed only through its verified archive.
/// No new seals, terms, reporters or signatures are generated on uncertainty.
pub fn submit(source: anytype, a: A, context: Context, command: *const Command) !Progress {
    return submitPinned(source, a, context, command, null);
}

/// Collect only the descriptors, never the ciphertexts or private keys. The
/// metadata owner verifies each selected archive against the live terminal,
/// including the signed cuts, both rosters and the policy-specific origin.
/// A partial list must never be released as retirement evidence.
pub const ArchiveDependencies = struct {
    pages: []const archive.ManifestPage,

    pub fn deinit(self: ArchiveDependencies, a: A) void {
        a.free(self.pages);
    }

    pub fn jsonStringify(self: ArchiveDependencies, writer: anytype) !void {
        try writer.beginArray();
        for (self.pages) |*page| try page.writeDependencies(writer);
        try writer.endArray();
    }

    pub fn collect(source: anytype, a: A, context: Context, terminal: *const Progress) !ArchiveDependencies {
        if (!context.setting_admin) return error.Forbidden;
        try context.ensureActive();
        const decision = terminal.decision orelse return error.IncompleteCheckpointActivation;
        const published = terminal.published orelse return error.IncompleteCheckpointActivation;
        const checksum = terminal.checksum orelse return error.IncompleteCheckpointActivation;
        var request: Command = .{ .publish = .{
            .ref = terminal.ref,
            .decision = decision,
            .observed_archive = .{ .revision = published.revision, .checksum = checksum },
        } };
        // A publication acknowledgment has the same decision and receipt
        // but a different request digest. Require the pinned cold read.
        const pinned = try std.json.Stringify.valueAlloc(a, request, .{});
        defer a.free(pinned);
        try requireObserved(terminal.*, terminal.ref, &request, Progress.commandDigest(pinned));
        var pages: std.ArrayList(archive.ManifestPage) = .empty;
        errdefer pages.deinit(a);
        var selected: policy.Handoff = .{ .published = published, .checksum = checksum };
        while (true) {
            request.publish.observed_archive.?.inventory = selected;
            const progress = try submit(source, a, context, &request);
            if (progress.installed != terminal.installed or progress.approvals != terminal.approvals or
                !std.meta.eql(progress.published, terminal.published)) return error.CheckpointActivationChanged;
            const page = progress.archive_page orelse return error.IncompleteCheckpointActivation;
            if (pages.items.len > 0 and (!std.meta.eql(pages.items[0].origin, page.origin) or
                !std.meta.eql(pages.items[0].binding, page.binding))) return error.CheckpointActivationChanged;
            try pages.append(a, page);
            // requireObserved checked this exact selector and enforced a
            // strictly smaller revision or the authenticated genesis.
            selected = page.previous() orelse break;
        }
        try context.ensureActive();
        return .{ .pages = try pages.toOwnedSlice(a) };
    }
};

/// Resolve an ambiguous voter write only through its authenticated catalog
/// slot. The inspection has its own command digest. Its evidence must name the
/// original signed bytes, including the exact countersignature.
/// No new owner action, signature, deadline or reporter is admitted here.
pub fn observeOwnerWrite(
    source: anytype,
    a: A,
    context: Context,
    command: *const Command,
    live: change.Observation,
    recipients: []const successor.Recipient,
) !Progress {
    if (!context.setting_admin) return error.Forbidden;
    try context.ensureActive();
    const ref = command.reference() orelse return error.InvalidCheckpointActivation;
    const expected = switch (command.*) {
        .install => |*file| file.candidate.recipient(),
        .approve => |*vote| blk: {
            if (recipients.len != live.count) return error.InvalidCheckpointActivation;
            var selected: ?successor.Recipient = null;
            for (recipients, 1..) |recipient, slot| {
                if (recipient.slot != slot) return error.InvalidCheckpointActivation;
                if (recipient.node != vote.node) continue;
                if (selected != null) return error.InvalidCheckpointActivation;
                selected = recipient;
            }
            break :blk selected orelse return error.InvalidCheckpointActivation;
        },
        else => return error.InvalidCheckpointActivation,
    };
    if (expected.slot == 0 or expected.slot > live.count) return error.InvalidCheckpointActivation;
    const slot: change.Slot = .{
        .part = if (command.* == .install) .file else .approval,
        .index = @intCast(expected.slot),
    };
    const read = try submit(source, a, context, &.{ .inspect = .{ .ref = ref, .slot = slot } });
    try context.ensureActive();
    const receipt = read.receipt orelse return error.InvalidResponse;
    if (!std.meta.eql(read.live.?, live) or !std.meta.eql(receipt.recipient, expected))
        return error.CheckpointActivationChanged;
    const encoded = try std.json.Stringify.valueAlloc(a, command.*, .{});
    defer a.free(encoded);
    const digest = Progress.commandDigest(encoded);
    if (!std.meta.eql(receipt.evidence_sha256, digest)) return error.CheckpointActivationChanged;
    const result: Progress = .{ .ref = ref, .observed = true, .decision = read.decision, .command_sha256 = digest };
    try requireObserved(result, ref, command, digest);
    return result;
}

/// The public administrative port coordinates voters. Installations and
/// signatures arrive independently from the authenticated data services.
/// Compare the journal bytes with the exact encoding about to be sent to
/// metadata, before a lost reply could leave the operation ambiguous.
pub fn submitOperator(source: anytype, a: A, context: Context, body: []const u8, dispatched: *bool) !Progress {
    dispatched.* = false;
    if (!context.setting_admin) return error.Forbidden;
    try context.ensureActive();
    var arena = std.heap.ArenaAllocator.init(a);
    defer arena.deinit();
    const command = try change.decode(arena.allocator(), body);
    switch (command) {
        .start, .inspect, .collect, .publish => {},
        .install, .approve => return error.Forbidden,
    }
    const Request = struct {
        original: []const u8,
        fn requireSame(ptr: *anyopaque, _: change.Reference, _: [32]u8, encoded: []const u8) !void {
            const self: *const @This() = @ptrCast(@alignCast(ptr));
            if (!std.mem.eql(u8, self.original, encoded)) return error.InvalidCheckpointActivation;
        }
    };
    var request: Request = .{ .original = body };
    return submitPinned(source, a, context, &command, .{ .ptr = &request, .dispatched = dispatched, .pin = Request.requireSame });
}

/// Confirm a durable intent for the exact immutable bytes before the first
/// attempt. Both submissions share the same pin, deadline and credentials.
pub const Intent = struct {
    ptr: *anyopaque,
    dispatched: *bool,
    /// Borrow exactly the command payload, before any credentials or
    /// transport metadata are attached. The caller owns these bytes.
    pin: *const fn (*anyopaque, change.Reference, [32]u8, []const u8) anyerror!void,
};

pub fn submitPinned(source: anytype, a: A, context: Context, command: *const Command, intent: ?Intent) !Progress {
    if (!context.setting_admin) return error.Forbidden;
    try context.ensureActive();
    const ref = try expectedReference(a, command);
    const encoded = try std.json.Stringify.valueAlloc(a, command.*, .{});
    defer a.free(encoded);
    if (encoded.len > change.max_command_bytes) return error.CatalogCommandTooLarge;
    const request: Call = .{ .change_managed_checkpoint = encoded };
    const digest = Progress.commandDigest(encoded);
    try context.ensureActive();
    if (intent) |binding| {
        try binding.pin(binding.ptr, ref, digest, encoded);
        try context.ensureActive();
        binding.dispatched.* = true;
    }
    const raw = source.systemCatalog(a, context, request) catch |err| switch (@as(anyerror, err)) {
        error.NotLeader => retry: {
            // A voter status probe reads the current, authenticated roster.
            // Repeat just the inspection once across a catalog election. Never
            // reopen an owner action or take over a pinned operator command.
            if (intent != null or command.* != .inspect) return err;
            try context.ensureActive();
            break :retry try source.systemCatalog(a, context, request);
        },
        error.MetadataMutationNotApplied => retry: {
            // A superseded proposal can lose its slot while voter reports
            // catch up. Repeat only this exact owner control, once, under
            // the original deadline. Reopening the owner action could mint
            // different installation evidence or a fresh signature.
            if (intent != null) return err;
            switch (command.*) {
                .inspect, .install, .approve => {},
                // A pinned archive query can only read a terminal record.
                // A real publication still belongs to the operator journal.
                .publish => |*input| if (input.observed_archive == null) return err,
                .start, .collect => return err,
            }
            try context.ensureActive();
            break :retry try source.systemCatalog(a, context, request);
        },
        error.MetadataMutationOutcomeUnknown => retry: {
            // A later cancellation or rejection cannot resolve an earlier
            // ambiguous write. Never refresh the deadline or widen the grant.
            context.ensureActive() catch return error.MetadataMutationOutcomeUnknown;
            break :retry source.systemCatalog(a, context, request) catch return error.MetadataMutationOutcomeUnknown;
        },
        else => return err,
    };
    defer a.free(raw);
    if (raw.len == 0 or raw.len > Progress.max_wire_bytes) return error.MetadataMutationOutcomeUnknown;
    const parsed = record_reader.parseFromSlice(Progress, a, raw, .{ .duplicate_field_behavior = .@"error" }) catch
        return error.MetadataMutationOutcomeUnknown;
    defer parsed.deinit();
    requireObserved(parsed.value, ref, command, digest) catch return error.MetadataMutationOutcomeUnknown;
    return parsed.value;
}

pub const testing = if (@import("builtin").is_test) struct {
    const t = std.testing;
    const Mock = struct {
        expected: []const u8,
        progress: Progress,
        calls: usize = 0,
        expected_deadline: ?u64 = null,
        first_error: ?anyerror = null,
        second_error: ?anyerror = null,
        cancel: ?*std.atomic.Value(bool) = null,
        reply: ?[]const u8 = null,

        fn status(_: *anyopaque) !@import("api.zig").MetadataStatus {
            return error.UnsupportedOperation;
        }

        fn catalog(ptr: *anyopaque, a: A, context: Context, input: Call) ![]u8 {
            const self: *@This() = @ptrCast(@alignCast(ptr));
            return self.systemCatalog(a, context, input);
        }

        pub fn systemCatalog(self: *@This(), a: A, context: Context, input: Call) anyerror![]u8 {
            self.calls += 1;
            if (self.expected_deadline != null) try t.expectEqual(self.expected_deadline, context.deadline_ns);
            try t.expect(context.setting_admin and input.requiresAdministrativeGrant() and input.isMutation());
            try t.expectEqual(.change_managed_checkpoint, std.meta.activeTag(input));
            const bytes = input.change_managed_checkpoint;
            try t.expectEqualSlices(u8, self.expected, bytes);
            if (self.calls == 1) {
                if (self.cancel) |flag| flag.store(true, .release);
                if (self.first_error) |err| return err;
            } else if (self.second_error) |err| return err;
            if (self.reply) |raw| return a.dupe(u8, raw);
            return std.json.Stringify.valueAlloc(a, self.progress.bindObserved(bytes), .{});
        }
    };

    fn checkInspectionHandoff(comptime Source: type, ref: change.Reference) !void {
        const a = t.allocator;
        const inspect: Command = .{ .inspect = .{ .ref = ref } };
        const bytes = try std.json.Stringify.valueAlloc(a, inspect, .{});
        defer a.free(bytes);
        var live: change.Observation = .{ .count = 3, .catalog_revision = 45 };
        live.reporters[0..3].* = .{ 11, 12, 13 };
        const context: Context = .{ .setting_admin = true, .deadline_ns = std.math.maxInt(u64) - 1 };
        var mock: Mock = .{
            .expected = bytes,
            .expected_deadline = context.deadline_ns,
            .progress = .{ .ref = ref, .observed = true, .live = live },
            .first_error = error.NotLeader,
        };
        const source: Source = .{ .ptr = &mock, .vtable = &.{ .status = Mock.status, .system_catalog = Mock.catalog } };
        try t.expectEqual(mock.progress.bindObserved(bytes), try source.changeManagedCheckpoint(a, context, &inspect));
        try t.expectEqual(2, mock.calls);
        for ([_]anyerror{ error.NotLeader, error.Forbidden, error.CheckpointActivationChanged, error.MetadataMutationOutcomeUnknown }) |failure| {
            mock.calls = 0;
            mock.second_error = failure;
            try t.expectError(failure, source.changeManagedCheckpoint(a, context, &inspect));
            try t.expectEqual(2, mock.calls);
        }
        mock.calls = 0;
        mock.second_error = null;
        mock.progress.ref.operation[0] ^= 1;
        try t.expectError(error.MetadataMutationOutcomeUnknown, source.changeManagedCheckpoint(a, context, &inspect));
        try t.expectEqual(2, mock.calls);
        mock.progress.ref = ref;

        var dispatched = false;
        mock.calls = 0;
        try t.expectError(error.NotLeader, submitOperator(source, a, context, bytes, &dispatched));
        try t.expect(dispatched);
        try t.expectEqual(1, mock.calls);

        var cancel = std.atomic.Value(bool).init(false);
        var bounded = context;
        bounded.cancellation = .fromAtomic(&cancel);
        mock.calls = 0;
        mock.cancel = &cancel;
        try t.expectError(error.Canceled, source.changeManagedCheckpoint(a, bounded, &inspect));
        try t.expectEqual(1, mock.calls);
    }

    /// Use the same source vtable and admin checks as a data-server caller.
    pub fn checkControl(comptime Source: type) !void {
        const a = t.allocator;
        const context: Context = .{ .setting_admin = true };
        const decision: successor.Decision = .{
            .predecessor = .{ .scope = .{ .metadata_incarnation = "11111111111111111111111111111111".*, .data_group = 37 }, .revision = 40, .cohort = @splat(1) },
            .authorized_revision = 41,
            .sealed = .{ .cut = .{ .group = 37, .term = 2, .index = 3, .donor = 8, .cohort = @splat(1) }, .manifest_sha256 = @splat(2) },
            .membership = .{ .generation = 4, .joint_term = 3, .joint_index = 4, .exit_term = 3, .exit_index = 5 },
            .target = .{
                .converted = .{ .cut = .{ .group = 37, .term = 4, .index = 6, .donor = 8, .cohort = @splat(3) }, .manifest_sha256 = @splat(4) },
                .recipients_sha256 = @splat(5),
            },
            .cut = .{ .metadata_incarnation = "11111111111111111111111111111111".*, .data_group = 37, .catalog_revision = 45, .leader_term = 4, .leader = 8, .cohort = @splat(3), .nonce = @splat(6) },
        };
        const ref: change.Reference = .{ .data_group = 37, .operation = try successor.operationFor(decision.predecessor, 41, decision.sealed, 4, decision.cut.cohort) };
        try checkInspectionHandoff(Source, ref);
        const publish: Command = .{ .publish = .{ .ref = ref, .decision = decision } };
        const good: Progress = .{
            .ref = ref,
            .observed = true,
            .installed = 3,
            .approvals = 3,
            .decision = decision,
            .published = .{ .scope = decision.predecessor.scope, .revision = 46, .cohort = decision.cut.cohort },
            .checksum = @as([32]u8, @splat(7)),
        };
        const expected = try std.json.Stringify.valueAlloc(a, publish, .{});
        defer a.free(expected);
        var mock: Mock = .{ .expected = expected, .progress = good, .first_error = error.MetadataMutationOutcomeUnknown };
        const source: Source = .{ .ptr = &mock, .vtable = &.{ .status = Mock.status, .system_catalog = Mock.catalog } };
        try t.expectError(error.Forbidden, source.changeManagedCheckpoint(a, .{}, &publish));
        try t.expectEqual(0, mock.calls);
        const observed = try source.changeManagedCheckpoint(a, context, &publish);
        try t.expectEqual(good.bindObserved(expected), observed);
        try t.expectEqual(2, mock.calls);

        var dispatched = true;
        mock.calls = 0;
        try t.expectError(error.Forbidden, submitOperator(source, a, .{}, expected, &dispatched));
        try t.expect(!dispatched);
        const noncanonical = try std.mem.concat(a, u8, &.{ expected, "\n" });
        defer a.free(noncanonical);
        try t.expectError(error.InvalidCheckpointActivation, submitOperator(source, a, context, noncanonical, &dispatched));
        try t.expect(!dispatched);
        try t.expectEqual(0, mock.calls);
        try t.expectEqual(observed, try submitOperator(source, a, context, expected, &dispatched));
        try t.expect(dispatched);
        try t.expectEqual(2, mock.calls);

        mock.calls = 0;
        mock.second_error = error.CheckpointActivationChanged;
        try t.expectError(error.MetadataMutationOutcomeUnknown, source.changeManagedCheckpoint(a, context, &publish));
        try t.expectEqual(2, mock.calls);
        mock.calls = 0;
        mock.first_error = error.CheckpointActivationChanged;
        try t.expectError(error.CheckpointActivationChanged, source.changeManagedCheckpoint(a, context, &publish));
        try t.expectEqual(1, mock.calls);
        mock.calls = 0;
        mock.first_error = error.MetadataMutationNotApplied;
        try t.expectError(error.MetadataMutationNotApplied, submitOperator(source, a, context, expected, &dispatched));
        try t.expect(dispatched);
        try t.expectEqual(1, mock.calls);
        mock.calls = 0;
        try t.expectError(error.MetadataMutationNotApplied, submit(&mock, a, context, &publish));
        try t.expectEqual(1, mock.calls);
        mock.calls = 0;
        mock.first_error = error.NotLeader;
        try t.expectError(error.NotLeader, source.changeManagedCheckpoint(a, context, &publish));
        try t.expectEqual(1, mock.calls);
        var lookup = publish;
        lookup.publish.observed_archive = .{ .revision = good.published.?.revision, .checksum = good.checksum.? };
        const pinned = try std.json.Stringify.valueAlloc(a, lookup, .{});
        defer a.free(pinned);
        mock = .{ .expected = pinned, .progress = good, .first_error = error.MetadataMutationNotApplied };
        try t.expectEqual(good.bindObserved(pinned), try submit(&mock, a, context, &lookup));
        try t.expectEqual(2, mock.calls);

        mock.calls = 0;
        mock.first_error = error.NotLeader;
        try t.expectError(error.NotLeader, submit(&mock, a, context, &lookup));
        try t.expectEqual(1, mock.calls);

        // Never treat an unpinned publication receipt or a reader that
        // returned only the live status as complete archive inventory.
        const terminal = good.bindObserved(pinned);
        lookup.publish.observed_archive.?.inventory = .{ .published = good.published.?, .checksum = good.checksum.? };
        const page_query = try std.json.Stringify.valueAlloc(a, lookup, .{});
        defer a.free(page_query);
        mock = .{ .expected = page_query, .progress = good };
        try t.expectError(error.Forbidden, ArchiveDependencies.collect(&mock, a, .{}, &terminal));
        try t.expectError(error.InvalidResponse, ArchiveDependencies.collect(&mock, a, context, &observed));
        try t.expectEqual(0, mock.calls);
        try t.expectError(error.MetadataMutationOutcomeUnknown, ArchiveDependencies.collect(&mock, a, context, &terminal));
        try t.expectEqual(1, mock.calls);

        var cancel = std.atomic.Value(bool).init(false);
        var bounded = context;
        bounded.cancellation = .fromAtomic(&cancel);
        mock = .{ .expected = expected, .progress = good, .first_error = error.MetadataMutationOutcomeUnknown, .cancel = &cancel };
        try t.expectError(error.MetadataMutationOutcomeUnknown, source.changeManagedCheckpoint(a, bounded, &publish));
        try t.expectError(error.Canceled, source.changeManagedCheckpoint(a, bounded, &publish));
        try t.expectEqual(1, mock.calls);

        // A valid transport acknowledgment alone cannot authorize activation.
        const Bad = enum { unobserved, operation, decision, cohort, index, missing_checksum, count, unbound, oversized, truncated };
        for (std.meta.tags(Bad)) |bad| {
            mock = .{ .expected = expected, .progress = good };
            const raw: ?[]u8 = switch (bad) {
                .unbound => try std.json.Stringify.valueAlloc(a, good, .{}),
                .oversized => padded: {
                    const bytes = try a.alloc(u8, Progress.max_wire_bytes + 1);
                    const response = try std.json.Stringify.valueAlloc(a, good.bindObserved(expected), .{});
                    defer a.free(response);
                    @memcpy(bytes[0..response.len], response);
                    @memset(bytes[response.len..], ' ');
                    break :padded bytes;
                },
                .truncated => try a.dupe(u8, "{"),
                else => null,
            };
            defer if (raw) |bytes| a.free(bytes);
            switch (bad) {
                .unobserved => mock.progress.observed = false,
                .operation => mock.progress.ref.operation[0] ^= 1,
                .decision => mock.progress.decision.?.cut.nonce[0] ^= 1,
                .cohort => mock.progress.published.?.cohort[0] ^= 1,
                .index => mock.progress.published.?.revision = decision.cut.catalog_revision,
                .missing_checksum => mock.progress.checksum = null,
                .count => mock.progress.approvals -= 1,
                .unbound, .oversized, .truncated => mock.reply = raw,
            }
            try t.expectError(error.MetadataMutationOutcomeUnknown, source.changeManagedCheckpoint(a, context, &publish));
            try t.expectEqual(1, mock.calls);
        }
    }

    /// Exercise real signed slot data. Two votes on the same ballot have
    /// identical progress apart from the command digest.
    pub fn checkPhases(a: A, commit: @import("managed_successor_archive.zig").Commit) !void {
        const current = commit.current;
        const ref: change.Reference = .{
            .data_group = current.predecessor.scope.data_group,
            .operation = (try current.replacement().prepare(a)).operation,
        };
        const commands = [_]Command{
            .{ .start = .{
                .predecessor = current.predecessor,
                .authorized_revision = current.authorized_revision,
                .generation = current.membership.generation,
                .sealed = current.sealed,
                .source_manifest = commit.source_manifest,
                .next = current.successor,
            } },
            .{ .install = .{ .ref = ref, .candidate = commit.installations[0] } },
            .{ .collect = .{ .ref = ref, .ballot = .{ .decision = commit.decision, .converted_manifest = commit.converted_manifest } } },
            .{ .approve = .{ .ref = ref, .cut = commit.decision.cut, .node = current.voters[0].node, .proof = commit.approvals[0] } },
        };
        const context: Context = .{ .setting_admin = true };
        for (&commands) |*command| {
            const expected = try std.json.Stringify.valueAlloc(a, command.*, .{});
            defer a.free(expected);
            const progress: Progress = .{
                .ref = ref,
                .observed = true,
                .installed = if (command.* == .collect) @intCast(current.voters.len) else 0,
                .decision = if (command.* == .start or command.* == .install) null else commit.decision,
            };
            var mock: Mock = .{ .expected = expected, .progress = progress, .first_error = error.MetadataMutationOutcomeUnknown };
            try t.expectEqual(progress.bindObserved(expected), try submit(&mock, a, context, command));
            try t.expectEqual(2, mock.calls);
            mock.calls = 0;
            mock.first_error = error.NotLeader;
            try t.expectError(error.NotLeader, submit(&mock, a, context, command));
            try t.expectEqual(1, mock.calls);
            mock.calls = 0;
            mock.first_error = error.MetadataMutationOutcomeUnknown;
            var dispatched = false;
            if (command.* == .install or command.* == .approve) {
                try t.expectError(error.Forbidden, submitOperator(&mock, a, context, expected, &dispatched));
                try t.expect(!dispatched);
                try t.expectEqual(0, mock.calls);

                var superseded: Mock = .{ .expected = expected, .progress = progress, .first_error = error.MetadataMutationNotApplied };
                try t.expectEqual(progress.bindObserved(expected), try submit(&superseded, a, context, command));
                try t.expectEqual(2, superseded.calls);
                for ([_]anyerror{ error.MetadataMutationNotApplied, error.MetadataMutationOutcomeUnknown, error.CheckpointActivationChanged }) |failure| {
                    superseded.calls = 0;
                    superseded.second_error = failure;
                    try t.expectError(failure, submit(&superseded, a, context, command));
                    try t.expectEqual(2, superseded.calls);
                }
                // A second, definitely rejected attempt cannot disprove
                // application of an uncertain first attempt.
                superseded.calls = 0;
                superseded.first_error = error.MetadataMutationOutcomeUnknown;
                superseded.second_error = error.MetadataMutationNotApplied;
                try t.expectError(error.MetadataMutationOutcomeUnknown, submit(&superseded, a, context, command));
                try t.expectEqual(2, superseded.calls);
                var cancel = std.atomic.Value(bool).init(false);
                var bounded = context;
                bounded.cancellation = .fromAtomic(&cancel);
                superseded.calls = 0;
                superseded.first_error = error.MetadataMutationNotApplied;
                superseded.cancel = &cancel;
                try t.expectError(error.Canceled, submit(&superseded, a, bounded, command));
                try t.expectEqual(1, superseded.calls);

                // A post-commit disconnect is resolved by an inspection,
                // never by generating another proof. Only the original
                // receipt can advance the operator's durable cursor.
                var live: change.Observation = .{ .count = @intCast(current.voters.len), .catalog_revision = current.catalog_revision };
                const recipients = try a.alloc(successor.Recipient, current.voters.len);
                defer a.free(recipients);
                for (current.voters, 0..) |voter, i| {
                    live.reporters[i] = voter.reporter;
                    recipients[i] = commit.installations[i].recipient();
                }
                const slot: change.Slot = .{ .part = if (command.* == .approve) .approval else .file, .index = 1 };
                const inspect: Command = .{ .inspect = .{ .ref = ref, .slot = slot } };
                const query = try std.json.Stringify.valueAlloc(a, inspect, .{});
                defer a.free(query);
                var inspection: Mock = .{ .expected = query, .progress = .{
                    .ref = ref,
                    .observed = true,
                    .live = live,
                    .receipt = .{ .slot = slot, .recipient = recipients[0], .evidence_sha256 = Progress.commandDigest(expected) },
                    .decision = progress.decision,
                } };
                inspection.first_error = error.MetadataMutationNotApplied;
                try t.expectEqual(progress.bindObserved(expected), try observeOwnerWrite(&inspection, a, context, command, live, recipients));
                try t.expectEqual(2, inspection.calls);
                inspection.calls = 0;
                inspection.first_error = null;
                try t.expectEqual(progress.bindObserved(expected), try observeOwnerWrite(&inspection, a, context, command, live, recipients));
                try t.expectEqual(1, inspection.calls);
                inspection.progress.receipt.?.evidence_sha256 = Progress.commandDigest(query);
                try t.expectError(error.CheckpointActivationChanged, observeOwnerWrite(&inspection, a, context, command, live, recipients));
                inspection.progress.receipt.?.evidence_sha256 = Progress.commandDigest(expected);
                inspection.progress.receipt.?.recipient.wrapping_sha256[0] ^= 1;
                try t.expectError(error.CheckpointActivationChanged, observeOwnerWrite(&inspection, a, context, command, live, recipients));
                inspection.progress.receipt.?.recipient = recipients[0];
                inspection.progress.live.?.catalog_revision += 1;
                try t.expectError(error.CheckpointActivationChanged, observeOwnerWrite(&inspection, a, context, command, live, recipients));
                try t.expectError(error.Forbidden, observeOwnerWrite(&inspection, a, .{}, command, live, recipients));
                try t.expectEqual(4, inspection.calls);
            } else {
                try t.expectEqual(progress.bindObserved(expected), try submitOperator(&mock, a, context, expected, &dispatched));
                try t.expect(dispatched);
                try t.expectEqual(2, mock.calls);
            }
            if (command.* == .approve) {
                const receipt = try std.json.Stringify.valueAlloc(a, progress.bindObserved(expected), .{});
                defer a.free(receipt);
                const other: Command = .{ .approve = .{ .ref = ref, .cut = commit.decision.cut, .node = current.voters[1].node, .proof = commit.approvals[1] } };
                const other_bytes = try std.json.Stringify.valueAlloc(a, other, .{});
                defer a.free(other_bytes);
                mock = .{ .expected = other_bytes, .progress = progress, .reply = receipt };
                try t.expectError(error.MetadataMutationOutcomeUnknown, submit(&mock, a, context, &other));
                try t.expectEqual(1, mock.calls);
            }
        }
    }
} else struct {};
