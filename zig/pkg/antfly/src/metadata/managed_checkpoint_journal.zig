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

//! Durable checkpoint administration on an operator-owned managed LSM.
//! This is independent of both the serving replica and the control group.
//! A cursor write must never advance the metadata cut it is administering.
const std = @import("std");
const plan = @import("managed_checkpoint_plan.zig");
const client = @import("managed_checkpoint_client.zig");
const change = @import("managed_checkpoint_change.zig");
const local = @import("antfly_local_sources");
const Context = local.api_operation.RequestContext;
const Managed = local.common_directory_key.Managed;
const lsm = local.storage_lsm_backend;
const A = std.mem.Allocator;

pub const Mode = union(enum) {
    /// Explicit first enrollment. Never overwrites an existing operation.
    create,
    /// Last independently observed Preview.generation, at least one.
    /// A newer durable record is possible after a lost acknowledgement.
    recover: u64,
};

const namespace = "system/managed-checkpoint-plans/v1";
const outbox = namespace ++ "/pending";

/// One authenticated operator turn. The store, controller inputs and
/// request context must outlive it. Prepare a single file or approval using
/// controller.current and the exact slot in preview. On a pending command,
/// call turn.retry to resume from the protected outbox.
pub const Turn = struct {
    store: *Store,
    alloc: A,
    context: Context,
    preview: plan.Preview,
    controller: plan.Controller,
    inspected: bool = false,

    pub fn deinit(self: *Turn) void {
        if (self.inspected) self.alloc.free(self.controller.current.voters);
        self.* = undefined;
    }

    pub fn advance(self: *const Turn, source: anytype, step: plan.Step) !plan.Result {
        return self.controller.advanceAt(source, self.alloc, self.context, self.store.journal(), self.preview, step);
    }

    pub fn retry(self: *const Turn, source: anytype) !plan.Result {
        return self.store.retryAt(source, self.alloc, self.context, self.preview);
    }
};

pub const Store = struct {
    alloc: A,
    io: std.Io,
    owner: []u8,
    handle: lsm.BackendHandle,
    binding: plan.Binding,
    auth_key: [32]u8,
    mutex: std.Io.Mutex = .init,
    minimum: u64,
    uncertain: bool = false,

    /// Supply the operator directory's stable owner and its existing key
    /// provider. The I/O runtime and provider must outlive this store.
    /// A recover mount cannot create a directory, envelope or missing row.
    pub fn open(a: A, context: Context, path: []const u8, keys: Managed, controller: *const plan.Controller, mode: Mode) !*Store {
        return openBinding(a, context, path, keys, controller.binding(), mode);
    }

    /// Authenticate an existing cursor against an independently retained
    /// binding and minimum generation. Opening never dispatches a command.
    pub fn reopen(a: A, context: Context, path: []const u8, keys: Managed, binding: plan.Binding, minimum: u64) !*Store {
        return openBinding(a, context, path, keys, binding, .{ .recover = minimum });
    }

    /// A terminal restart may only have the independent operation identity,
    /// voter count and high water mark. Replay only a previously pinned
    /// command or verify the exact archive receipt. This mount cannot create
    /// a reservation, install a recipient, collect a vote or retire a key.
    pub fn recoverPublication(source: anytype, a: A, context: Context, path: []const u8, keys: Managed, binding: plan.Binding, minimum: u64) !plan.Result {
        const self = try reopen(a, context, path, keys, binding, minimum);
        defer self.close();
        return binding.recoverPublication(source, a, context, self.journal());
    }

    /// Reopen against independently retained operator inventory. The caller
    /// supplies no voter keys, signatures, manifests or proposed mutations.
    pub fn retryPending(source: anytype, a: A, context: Context, path: []const u8, keys: Managed, binding: plan.Binding, minimum: u64) !plan.Result {
        const self = try reopen(a, context, path, keys, binding, minimum);
        defer self.close();
        return self.retry(source, a, context);
    }

    /// One immutable command, using the ordinary client's bounded retry.
    /// Release the transaction and operator lock before decoding or calling
    /// the owner. A concurrent confirmation invalidates the dispatch CAS.
    pub fn retry(self: *Store, source: anytype, a: A, context: Context) !plan.Result {
        return self.retryAt(source, a, context, null);
    }

    /// A caller that already observed the cursor must not dispatch a
    /// different outbox entry if another operator advances the journal.
    pub fn retryObserved(self: *Store, source: anytype, a: A, context: Context, expected: plan.Preview) !plan.Result {
        return self.retryAt(source, a, context, expected);
    }

    fn retryAt(self: *Store, source: anytype, a: A, context: Context, expected: ?plan.Preview) !plan.Result {
        return self.recoverAt(source, a, context, expected, null);
    }

    const Supersession = struct { controller: *const plan.Controller, ballot: change.Ballot };

    /// Unlike binding-only recovery, an election requires the current
    /// authenticated roster and a higher-term ballot for the exact target.
    pub fn supersede(self: *Store, source: anytype, a: A, context: Context, expected: plan.Preview, controller: *const plan.Controller, ballot: change.Ballot) !plan.Result {
        if (!std.meta.eql(controller.binding(), self.binding)) return error.CheckpointActivationChanged;
        return self.recoverAt(source, a, context, expected, .{ .controller = controller, .ballot = ballot });
    }

    fn recoverAt(self: *Store, source: anytype, a: A, context: Context, expected: ?plan.Preview, replacement: ?Supersession) !plan.Result {
        if (!context.setting_admin) return error.Forbidden;
        try context.ensureActive();
        const row, const encoded = blk: {
            self.mutex.lockUncancelable(self.io);
            defer self.mutex.unlock(self.io);
            if (self.uncertain) return error.MetadataMutationOutcomeUnknown;
            var txn = try self.handle.backend.beginRead();
            defer txn.abort();
            const entry = (try self.current(&txn)) orelse return error.IncompleteCheckpointActivation;
            if (expected) |cut| if (!std.meta.eql(entry.status, cut)) return error.CheckpointActivationChanged;
            const payload = entry.command orelse return error.IncompleteCheckpointActivation;
            break :blk .{ entry.row, try a.dupe(u8, payload) };
        };
        var arena = std.heap.ArenaAllocator.init(a);
        defer arena.deinit();
        const input = blk: {
            defer a.free(encoded);
            try context.ensureActive();
            // The shared command decoder owns all slices. Release the copy
            // before serializing and comparing the canonical command again.
            break :blk try change.decode(arena.allocator(), encoded);
        };
        if (replacement) |next| return next.controller.supersede(source, a, context, self.journal(), &row, &input, next.ballot);
        return self.binding.retry(source, a, context, self.journal(), &row, &input);
    }

    fn openBinding(a: A, context: Context, path: []const u8, keys: Managed, binding: plan.Binding, mode: Mode) !*Store {
        if (!context.setting_admin) return error.Forbidden;
        try context.ensureActive();
        try binding.ref.validate();
        if (binding.voters < 2) return error.IncompleteCheckpointActivation;
        try local.common_secret_contract.validateName(keys.owner);
        if (path.len == 0 or std.mem.indexOfScalar(u8, path, 0) != null or
            (mode == .recover and mode.recover == 0)) return error.InvalidArgument;
        const self = try a.create(Store);
        errdefer a.destroy(self);
        const owner = try a.dupe(u8, keys.owner);
        errdefer a.free(owner);
        var managed = keys;
        managed.owner = owner;
        managed.required_wal_cipher = .aes256_gcm;
        self.* = .{
            .alloc = a,
            .io = keys.io,
            .owner = owner,
            .handle = try lsm.BackendHandle.open(a, path, .{
                .directory_key = managed,
                .backend = .{ .durability = .full, .create_if_missing = mode == .create },
                .wal_enabled = true,
                .wal_sync_on_commit = true,
            }),
            .binding = binding,
            .auth_key = undefined,
            .minimum = switch (mode) {
                .create => 0,
                .recover => |floor| floor,
            },
        };
        errdefer self.handle.close();
        const backend = self.handle.backend;
        const scope = backend.options.wal_protection orelse return error.LsmDirectoryKeyRequired;
        if (!backend.commitProvidesDurability() or !scope.managed or scope.runs == null or
            scope.required_write_suite != .aes256_gcm or scope.write_suite != .aes256_gcm)
            return error.LsmProtectionModeMismatch;
        // Rewrapping the directory envelope preserves this store-bound key.
        // The cursor and its one public command share this protected WAL.
        // Caller credentials and signing material never enter either row.
        self.auth_key = scope.controlTag("antfly/managed-checkpoint-plan/cursor-key/v1", &self.binding.ref.operation);
        errdefer std.crypto.secureZero(u8, &self.auth_key);
        try context.ensureActive();
        switch (mode) {
            .create => try self.enroll(context),
            .recover => _ = try binding.preview(self.journal()),
        }
        return self;
    }

    /// Inspect an active reservation through the same authenticated control
    /// client as the learner. The owner can refresh reporter incarnations and
    /// the catalog revision, never the operation, roster, keys or sealed cut.
    /// The terminal archive replaces the reservation on publication, so a
    /// pinned retry or terminal verification must bypass live inspection.
    pub fn begin(self: *Store, source: anytype, a: A, context: Context, controller: *const plan.Controller) !Turn {
        if (!context.setting_admin) return error.Forbidden;
        try context.ensureActive();
        if (!std.meta.eql(self.binding, controller.binding())) return error.CheckpointActivationChanged;
        const before = try controller.preview(self.journal());
        var turn: Turn = .{ .store = self, .alloc = a, .context = context, .preview = before, .controller = controller.* };
        if (before.phase == .start or before.phase == .verify or before.paused or before.pending_command != null) return turn;
        const progress = try client.submit(source, a, context, &.{ .inspect = .{ .ref = before.ref } });
        try context.ensureActive();
        const live = progress.live orelse return error.InvalidResponse;
        const observed = try live.refresh(a, controller.current.replacement());
        errdefer a.free(observed.voters);
        if (!std.meta.eql(before, try controller.preview(self.journal()))) return error.CheckpointActivationChanged;
        turn.controller.current.voters = observed.voters;
        turn.controller.current.catalog_revision = observed.catalog_revision;
        turn.inspected = true;
        return turn;
    }

    pub fn close(self: *Store) void {
        self.handle.close();
        self.release();
    }

    fn release(self: *Store) void {
        std.crypto.secureZero(u8, &self.auth_key);
        self.alloc.free(self.owner);
        self.alloc.destroy(self);
    }

    pub fn journal(self: *Store) plan.Journal {
        return .{ .ptr = self, .key = &self.auth_key, .read = read, .replace = replace };
    }

    /// The command slice borrows the transaction. Copy the fixed cursor
    /// before making the next read, which may invalidate earlier slices.
    const Stored = struct { row: plan.Record, status: plan.Preview, command: ?[]const u8 };

    fn requireCommand(encoded: []const u8, digest: [32]u8) !void {
        if (encoded.len == 0 or encoded.len > change.max_command_bytes or
            !std.meta.eql(change.Progress.commandDigest(encoded), digest)) return error.InvalidCheckpointActivation;
    }

    fn current(self: *Store, txn: anytype) !?Stored {
        const op = &self.binding.ref.operation;
        const bytes = txn.get(.{ .name = namespace }, op) catch |err| switch (err) {
            error.NotFound => null,
            else => return err,
        };
        const row: ?plan.Record = if (bytes) |value| blk: {
            if (value.len != @sizeOf(plan.Record)) return error.InvalidCheckpointActivation;
            break :blk value[0..@sizeOf(plan.Record)].*;
        } else null;
        if (row == null and self.minimum != 0) return error.IncompleteCheckpointActivation;
        const command = txn.get(.{ .name = outbox }, op) catch |err| switch (err) {
            error.NotFound => null,
            else => return err,
        };
        const record = row orelse {
            if (command != null) return error.InvalidCheckpointActivation;
            return null;
        };
        const status = try self.binding.inspect(self.journal(), &record);
        if (status.generation < self.minimum) return error.CheckpointActivationChanged;
        if (status.pending_command) |digest| {
            try requireCommand(command orelse return error.InvalidCheckpointActivation, digest);
        } else if (command != null) return error.InvalidCheckpointActivation;
        self.minimum = status.generation;
        return .{ .row = record, .status = status, .command = command };
    }

    fn read(raw: *anyopaque) !?plan.Record {
        const self: *Store = @ptrCast(@alignCast(raw));
        self.mutex.lockUncancelable(self.io);
        defer self.mutex.unlock(self.io);
        if (self.uncertain) return error.MetadataMutationOutcomeUnknown;
        var txn = try self.handle.backend.beginRead();
        defer txn.abort();
        const entry = (try self.current(&txn)) orelse return null;
        return entry.row;
    }

    fn enroll(self: *Store, context: Context) !void {
        const initial = try self.binding.initial(self.journal());
        var txn = try self.handle.backend.beginWrite();
        errdefer txn.abort();
        if (try self.current(&txn) != null) return error.CheckpointActivationChanged;
        try context.ensureActive();
        try self.commit(&txn, &initial, 1);
    }

    /// The native writer lease excludes other mounts. Hold the mutex over
    /// the entire read/compare/commit for workers sharing this handle.
    fn replace(raw: *anyopaque, expected: ?plan.Record, next: plan.Record, encoded: ?[]const u8) !void {
        const self: *Store = @ptrCast(@alignCast(raw));
        self.mutex.lockUncancelable(self.io);
        defer self.mutex.unlock(self.io);
        if (self.uncertain) return error.MetadataMutationOutcomeUnknown;
        const prior = expected orelse return error.CheckpointActivationChanged;
        var txn = try self.handle.backend.beginWrite();
        errdefer txn.abort();
        const actual = (try self.current(&txn)) orelse return error.IncompleteCheckpointActivation;
        if (!std.mem.eql(u8, &actual.row, &prior)) return error.CheckpointActivationChanged;
        const status = try self.binding.inspect(self.journal(), &next);
        if (self.minimum == std.math.maxInt(u64) or status.generation != self.minimum + 1)
            return error.CheckpointActivationChanged;
        const op = &self.binding.ref.operation;
        if (status.pending_command) |digest| {
            const payload = encoded orelse return error.InvalidCheckpointActivation;
            try requireCommand(payload, digest);
            if (actual.command) |previous| {
                // A retry may advance the generation but cannot replace the
                // prepared request. Avoid appending another full manifest.
                if (!std.mem.eql(u8, payload, previous)) return error.CheckpointActivationChanged;
            } else try txn.put(.{ .name = outbox }, op, payload);
        } else {
            if (encoded != null) return error.InvalidCheckpointActivation;
            if (actual.command != null) try txn.delete(.{ .name = outbox }, op);
        }
        try self.commit(&txn, &next, status.generation);
    }

    /// Once invoked, finish recording even when request cancellation races
    /// the receipt. No caller can dispatch from an uncertain local commit.
    fn commit(self: *Store, txn: anytype, next: *const plan.Record, generation: u64) !void {
        try txn.put(.{ .name = namespace }, &self.binding.ref.operation, next);
        txn.commit() catch {
            self.uncertain = true;
            return error.MetadataMutationOutcomeUnknown;
        };
        self.minimum = generation;
    }
};

pub const testing = if (@import("builtin").is_test) struct {
    const t = std.testing;

    // The same durable CAS executes before a test drops its response.
    const Interceptor = struct {
        inner: plan.Journal,
        cancel: ?*std.atomic.Value(bool) = null,
        lose_at: ?usize = null,
        writes: usize = 0,

        fn journal(self: *@This()) plan.Journal {
            return .{ .ptr = self, .key = self.inner.key, .read = read, .replace = replace };
        }

        fn read(raw: *anyopaque) !?plan.Record {
            const self: *@This() = @ptrCast(@alignCast(raw));
            return self.inner.read(self.inner.ptr);
        }

        fn replace(raw: *anyopaque, previous: ?plan.Record, next: plan.Record, encoded: ?[]const u8) !void {
            const self: *@This() = @ptrCast(@alignCast(raw));
            try self.inner.replace(self.inner.ptr, previous, next, encoded);
            self.writes += 1;
            if (self.cancel) |flag| flag.store(true, .release);
            if (self.lose_at == self.writes) return error.MetadataMutationOutcomeUnknown;
        }
    };

    fn crash(store: *Store) void {
        // Drop the mounted writer without flushing the mutable table.
        store.handle.abandonAfterCrash();
        store.release();
    }

    fn readCommand(a: A, store: *Store) ![]u8 {
        var txn = try store.handle.backend.beginRead();
        defer txn.abort();
        return a.dupe(u8, try txn.get(.{ .name = outbox }, &store.binding.ref.operation));
    }

    fn changeCommand(store: *Store, value: ?[]const u8) !void {
        var txn = try store.handle.backend.beginWrite();
        errdefer txn.abort();
        const op = &store.binding.ref.operation;
        if (value) |bytes| try txn.put(.{ .name = outbox }, op, bytes) else try txn.delete(.{ .name = outbox }, op);
        try txn.commit();
    }

    fn requireEncrypted(a: A, path: []const u8, journal: plan.Journal, record: *const plan.Record, payload: ?[]const u8) !void {
        const root = try std.Io.Dir.cwd().openDir(t.io, path, .{ .iterate = true, .follow_symlinks = false });
        defer root.close(t.io);
        var walker = try root.walk(a);
        defer walker.deinit();
        var count: usize = 0;
        while (try walker.next(t.io)) |entry| {
            if (entry.kind != .file) continue;
            const bytes = try root.readFileAlloc(t.io, entry.path, a, .limited(16 * 1024 * 1024));
            defer a.free(bytes);
            try t.expect(std.mem.indexOf(u8, bytes, journal.key) == null);
            try t.expect(std.mem.indexOf(u8, bytes, record[0..16]) == null);
            if (payload) |body| try t.expect(std.mem.indexOf(u8, bytes, body[0..@min(64, body.len)]) == null);
            count += 1;
        }
        try t.expect(count != 0);
    }

    /// Real signed installations, the existing fixture's provider and a
    /// native encrypted WAL. No extra key files or test signing assumptions.
    pub fn exercise(a: A, base: anytype, commit: @import("managed_successor_archive.zig").Commit, provider: local.common_secret_record.KeyProvider) !void {
        const io = t.io;
        var tmp = t.tmpDir(.{});
        defer tmp.cleanup();
        var arena = std.heap.ArenaAllocator.init(a);
        defer arena.deinit();
        const scratch = arena.allocator();
        const root = try tmp.dir.realPathFileAlloc(io, ".", scratch);
        const path = try std.fs.path.join(scratch, &.{ root, "operator" });
        const keys: Managed = .{ .io = io, .owner = "operator/checkpoint-fixture", .provider = provider };
        const controller = try plan.Controller.init(a, commit.current);
        const binding = controller.binding();
        const context: Context = .{ .setting_admin = true };
        var owner: plan.testing.Owner(@TypeOf(base)) = .{
            .a = scratch,
            .base = base,
            .current = commit.current,
            .revision = commit.published.revision,
        };
        var flag = std.atomic.Value(bool).init(true);
        var bounded = context;
        bounded.cancellation = .fromAtomic(&flag);
        try t.expectError(error.Forbidden, Store.open(a, .{}, path, keys, &controller, .create));
        try t.expectError(error.Canceled, Store.open(a, bounded, path, keys, &controller, .create));
        try t.expectError(error.FileNotFound, tmp.dir.statFile(io, "operator", .{}));
        const start: plan.Step = .{ .start = commit.source_manifest };
        var floor: u64 = 0;
        var original: plan.Record = undefined;
        {
            const store = try Store.open(a, context, path, keys, &controller, .create);
            defer crash(store);
            const journal = store.journal();
            const first = try controller.preview(journal);
            try t.expectEqual(1, first.generation);
            try t.expectEqual(plan.Phase.start, first.phase);
            original = (try journal.read(journal.ptr)).?;
            try t.expectError(error.LsmRootWriterAlreadyOpen, Store.open(a, context, path, keys, &controller, .{ .recover = 1 }));

            const paused = try controller.advance(&owner, a, context, journal, .pause);
            try t.expect(paused.next.paused and paused.next.generation == 2);
            const second = (try journal.read(journal.ptr)).?;
            try t.expectError(error.CheckpointActivationChanged, journal.replace(journal.ptr, original, second, null));
            try t.expectError(error.CheckpointActivationChanged, journal.replace(journal.ptr, second, original, null));
            var corrupt = second;
            corrupt[corrupt.len - 1] ^= 1;
            try t.expectError(error.InvalidCheckpointActivation, journal.replace(journal.ptr, second, corrupt, null));
            try t.expectEqual(second, (try journal.read(journal.ptr)).?);
            _ = try controller.advance(&owner, a, context, journal, .@"resume");

            // Cancellation after a durable pin but before sending must
            // release just that unsubmitted pin. Crash before the next turn.
            flag.store(false, .release);
            var interrupt = Interceptor{ .inner = journal, .cancel = &flag };
            try t.expectError(error.Canceled, controller.advance(&owner, a, bounded, interrupt.journal(), start));
            const after = try controller.preview(journal);
            try t.expect(after.pending_command == null and !after.paused);
            try t.expectEqual(0, owner.calls);
            floor = after.generation;
            try requireEncrypted(a, path, journal, &original, null);
            try t.expectError(error.IncompleteCheckpointActivation, store.retry(&owner, a, context));
            try t.expectError(error.NotFound, readCommand(a, store));

            // A torn encrypted WAL record leaves the prior generation
            // intact. Nothing can be sent from this uncertain handle.
            const wal = local.storage_lsm_backend_wal;
            wal.test_append_fault = .{ .bytes = 8, .crash = true };
            defer wal.test_append_fault = null;
            try t.expectError(error.MetadataMutationOutcomeUnknown, controller.advance(&owner, a, context, journal, start));
            try t.expect(wal.test_append_fault == null);
            try t.expectError(error.MetadataMutationOutcomeUnknown, controller.preview(journal));
            try t.expectEqual(0, owner.calls);
        }

        var wrong = keys;
        wrong.owner = "operator/unrelated-fixture";
        try t.expectError(error.CorruptInput, Store.open(a, context, path, wrong, &controller, .{ .recover = floor }));
        try t.expectError(error.CheckpointActivationChanged, Store.open(a, context, path, keys, &controller, .create));
        try t.expectError(error.CheckpointActivationChanged, Store.open(a, context, path, keys, &controller, .{ .recover = floor + 1 }));
        var other = controller;
        other.ref.operation[0] ^= 1;
        try t.expectError(error.IncompleteCheckpointActivation, Store.open(a, context, path, keys, &other, .{ .recover = 1 }));
        {
            const store = try Store.open(a, context, path, keys, &controller, .{ .recover = floor });
            defer crash(store);
            const journal = store.journal();
            const after = try controller.preview(journal);
            try t.expect(after.generation == floor and after.pending_command == null);
            try t.expectError(error.NotFound, readCommand(a, store));
            owner.lose = 2;
            try t.expectError(error.MetadataMutationOutcomeUnknown, controller.advance(&owner, a, context, journal, start));
            try t.expectEqual(2, owner.calls);
        }

        var signed_command: [32]u8 = undefined;
        var stale = controller;
        const voters = try scratch.dupe(@import("../raft/transport/managed_checkpoint_activation.zig").Voter, commit.current.voters);
        voters[0].reporter = if (voters[0].reporter == 1) 2 else 1;
        stale.current.voters = voters;
        stale.current.catalog_revision = stale.current.authorized_revision;

        // The operation-bound cursor must survive a new wrapping envelope.
        try lsm.Backend.rewrapClosedDirectoryKey(a, path, keys, keys.provider);
        {
            const store = try Store.open(a, context, path, keys, &controller, .{ .recover = floor });
            defer crash(store);
            const journal = store.journal();
            const pending = try controller.preview(journal);
            try t.expect(pending.generation > floor and pending.pending_command != null);
            try t.expectError(error.MetadataMutationOutcomeUnknown, controller.advance(&owner, a, context, journal, .pause));
            const prior_calls = owner.calls;
            try t.expectError(error.Forbidden, store.retry(&owner, a, .{}));
            try t.expectError(error.Canceled, store.retry(&owner, a, bounded));
            // A valid cursor alone cannot authorize a missing or substituted
            // command. Even a valid encrypted storage write must match its pin.
            const saved = try readCommand(a, store);
            defer a.free(saved);
            try t.expectEqual(pending.pending_command.?, change.Progress.commandDigest(saved));
            try requireEncrypted(a, path, journal, &original, saved);
            try changeCommand(store, "{}");
            try t.expectError(error.InvalidCheckpointActivation, store.retry(&owner, a, context));
            try changeCommand(store, null);
            try t.expectError(error.InvalidCheckpointActivation, store.retry(&owner, a, context));
            try changeCommand(store, saved);
            try t.expectError(error.MetadataMutationOutcomeUnknown, binding.recoverPublication(&owner, a, context, journal));
            try t.expectError(error.Forbidden, store.begin(&owner, a, .{}, &controller));
            try t.expectError(error.Canceled, store.begin(&owner, a, bounded, &controller));
            try t.expectError(error.CheckpointActivationChanged, store.begin(&owner, a, context, &other));
            {
                var turn = try store.begin(&owner, a, context, &controller);
                defer turn.deinit();
                try t.expect(!turn.inspected and turn.preview.pending_command != null);
                try t.expectEqual(prior_calls, owner.calls);
                const restarted = try turn.retry(&owner);
                try t.expectEqual(turn.preview.pending_command, restarted.confirmed.?.command_sha256);
                try t.expectError(error.CheckpointActivationChanged, turn.retry(&owner));
                try t.expectError(error.NotFound, readCommand(a, store));
            }

            // The mounted registration has moved since the operator took
            // its snapshot. Only authenticated live reporters can authorize
            // the prepared recipient. A concurrent pause invalidates a turn
            // even if a subsequent resume selects the identical slot.
            {
                var turn = try store.begin(&owner, a, context, &stale);
                defer turn.deinit();
                try t.expect(turn.inspected);
                try t.expectEqualDeep(commit.current.voters, turn.controller.current.voters);
                try t.expectEqual(commit.current.catalog_revision, turn.controller.current.catalog_revision);
                _ = try turn.advance(&owner, .pause);
                var paused = try store.begin(&owner, a, context, &controller);
                defer paused.deinit();
                try t.expect(!paused.inspected and paused.preview.paused);
                _ = try paused.advance(&owner, .@"resume");
                const paused_calls = owner.calls;
                try t.expectError(error.CheckpointActivationChanged, turn.advance(&owner, .{ .install = &commit.installations[0] }));
                try t.expectEqual(paused_calls, owner.calls);
            }
            for (commit.installations, 1..) |*candidate, slot| {
                var turn = try store.begin(&owner, a, context, &stale);
                defer turn.deinit();
                try t.expect(turn.inspected and turn.preview.slot.? == slot);
                const step: plan.Step = .{ .install = candidate };
                if (slot != 1) {
                    _ = try turn.advance(&owner, step);
                    continue;
                }
                owner.lose = 2;
                try t.expectError(error.MetadataMutationOutcomeUnknown, turn.advance(&owner, step));
                const pin = (try binding.preview(journal)).pending_command.?;
                const result = try store.retry(&owner, a, context);
                try t.expectEqual(pin, result.confirmed.?.command_sha256.?);
                try t.expect(result.next.pending_command == null and result.next.slot.? == 2);
            }
            {
                var turn = try store.begin(&owner, a, context, &stale);
                defer turn.deinit();
                owner.lose = 2;
                try t.expectError(error.MetadataMutationOutcomeUnknown, turn.advance(&owner, .{ .collect = .{
                    .decision = commit.decision,
                    .converted_manifest = commit.converted_manifest,
                } }));
                const result = try store.retry(&owner, a, context);
                try t.expectEqual(commit.decision, result.confirmed.?.decision.?);
                try t.expect(result.next.phase == .approve and result.next.slot.? == 1);
            }
            // Lose both responses after a real signed approval commits.
            // A changed reporter must not release or replace that signature.
            var approval = try store.begin(&owner, a, context, &stale);
            defer approval.deinit();
            owner.lose = 2;
            try t.expectError(error.MetadataMutationOutcomeUnknown, approval.advance(&owner, .{ .approve = &commit.approvals[0] }));
            const uncertain = try binding.preview(journal);
            floor = uncertain.generation;
            signed_command = uncertain.pending_command.?;
            owner.current.voters = voters;
            defer owner.current.voters = commit.current.voters;
            try t.expectError(error.MetadataMutationOutcomeUnknown, store.retry(&owner, a, context));
            try t.expectEqual(signed_command, (try binding.preview(journal)).pending_command.?);
        }
        const recovered = try Store.retryPending(&owner, a, context, path, keys, binding, floor);
        try t.expectEqual(signed_command, recovered.confirmed.?.command_sha256.?);
        try t.expect(recovered.next.phase == .approve and recovered.next.slot.? == 2);
        floor = recovered.next.generation;
        {
            const store = try Store.open(a, context, path, keys, &controller, .{ .recover = floor });
            defer crash(store);
            const journal = store.journal();
            try t.expectError(error.NotFound, readCommand(a, store));
            try t.expectError(error.IncompleteCheckpointActivation, store.retry(&owner, a, context));
            for (commit.approvals[1..]) |*proof| {
                var turn = try store.begin(&owner, a, context, &stale);
                defer turn.deinit();
                _ = try turn.advance(&owner, .{ .approve = proof });
            }

            // A ready ballot alone cannot be sent on cold recovery. A
            // reporter restart invalidates fresh publication before pinning.
            const calls = owner.calls;
            try t.expectError(error.IncompleteCheckpointActivation, binding.recoverPublication(&owner, a, context, journal));
            try t.expectEqual(calls, owner.calls);
            {
                owner.current.voters = voters;
                defer owner.current.voters = commit.current.voters;
                var turn = try store.begin(&owner, a, context, &controller);
                defer turn.deinit();
                try t.expectError(error.CheckpointActivationChanged, turn.advance(&owner, .publish));
                try t.expectEqual(calls + 1, owner.calls);
                try t.expect((try controller.preview(journal)).pending_command == null);
            }
            var publish = try store.begin(&owner, a, context, &controller);
            defer publish.deinit();
            floor = publish.preview.generation;
            owner.lose = 2;
            try t.expectError(error.MetadataMutationOutcomeUnknown, publish.advance(&owner, .publish));
            try t.expectEqual(1, owner.publications);
        }

        // Crash after remote commit. The successor is authoritative now:
        // no predecessor roster, live reports or signing keys are supplied.
        var wrong_count = binding;
        wrong_count.voters = if (binding.voters == 2) 3 else 2;
        const terminal_calls = owner.calls;
        try t.expectError(error.CheckpointActivationChanged, Store.recoverPublication(&owner, a, context, path, keys, wrong_count, floor));
        try t.expectEqual(terminal_calls, owner.calls);
        owner.lose = 2;
        try t.expectError(error.MetadataMutationOutcomeUnknown, Store.recoverPublication(&owner, a, context, path, keys, binding, floor));
        try t.expectEqual(terminal_calls + 2, owner.calls);
        {
            const store = try Store.openBinding(a, context, path, keys, binding, .{ .recover = floor });
            defer crash(store);
            const journal = store.journal();
            const pending = try binding.preview(journal);
            try t.expect(pending.phase == .publish and pending.pending_command != null);
            floor = pending.generation;
            // The final receipt commits locally but the CAS reply is lost.
            var lost = Interceptor{ .inner = journal, .lose_at = 2 };
            try t.expectError(error.MetadataMutationOutcomeUnknown, binding.recoverPublication(&owner, a, context, lost.journal()));
            try t.expectEqual(1, owner.publications);
        }
        const archived = try Store.recoverPublication(&owner, a, context, path, keys, binding, floor);
        try t.expectEqual(commit.published, archived.confirmed.?.published.?);
        try t.expect(archived.next.phase == .verify and archived.next.generation == floor + 2);
        floor = archived.next.generation;
        {
            const store = try Store.openBinding(a, context, path, keys, binding, .{ .recover = floor });
            defer store.close();
            const journal = store.journal();
            owner.hide_terminal = true;
            try t.expectError(error.CheckpointActivationChanged, binding.recoverPublication(&owner, a, context, journal));
            try t.expectEqual(1, owner.publications);
            try t.expectEqual(floor, (try binding.preview(journal)).generation);
            try changeCommand(store, "{}");
            try t.expectError(error.InvalidCheckpointActivation, binding.preview(journal));
            try changeCommand(store, null);
            // Simulate an authentic old backup restored over this operation.
            // Neither this handle nor cold recovery may move below the floor.
            var txn = try store.handle.backend.beginWrite();
            errdefer txn.abort();
            try txn.put(.{ .name = namespace }, &controller.ref.operation, &original);
            try txn.commit();
            try t.expectError(error.CheckpointActivationChanged, controller.preview(journal));
        }
        try t.expectError(error.CheckpointActivationChanged, Store.open(a, context, path, keys, &controller, .{ .recover = floor }));
    }
} else struct {};
