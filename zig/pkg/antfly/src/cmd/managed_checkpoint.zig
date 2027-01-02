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

//! One administrative turn per invocation. The encrypted journal retains
//! the canonical pending command, never API credentials or voter secrets.
//! Only the data owners install files and sign the membership decision.
const std = @import("std");
const record_reader = @import("antfly-json").records;
const local = @import("antfly_local_sources");
const Context = local.api_operation.RequestContext;
const plan = @import("../metadata/managed_checkpoint_plan.zig");
const journal = @import("../metadata/managed_checkpoint_journal.zig");
const change = @import("../metadata/managed_checkpoint_change.zig");
const ArchiveDependencies = @import("../metadata/managed_checkpoint_client.zig").ArchiveDependencies;
const successor = @import("../metadata/managed_checkpoint_successor.zig");
const cohort = @import("../metadata/managed_replica_cohort.zig");
const Source = @import("managed_checkpoint_http.zig").Source;
const A = std.mem.Allocator;
const LocalBudget = local.common_backup_files.LocalBudget;
const default_deadline_ms: u64 = 30_000;

// Both the journal and HTTP transport borrow this turn's original clock.
// Reading input, loading keys and a retry all consume the same budget.
fn commandContext(budget: *const LocalBudget) !Context {
    const end = budget.deadline_ns orelse return error.InvalidArguments;
    return .{
        .cancellation = budget.token(),
        .deadline_ns = std.math.cast(u64, end) orelse return error.InvalidArguments,
        .deadline_io = @import("antfly_runtime_abi").io_abi.Borrow.init(&budget.io),
    };
}

const usage =
    \\Usage: antfly storage managed-checkpoint <action> --input <json-file>
    \\  --journal <directory> --keyring <file> --owner <stable-owner> [--url https://host[:port]] [--deadline-ms N]
    \\Or: antfly storage managed-checkpoint owner --input <json-file> --url https://host[:port] [--deadline-ms N]
    \\The deadline covers one invocation including input, journal and HTTP work. Default 30000 ms.
    \\Owner sends one local action with ANTFLY_API_KEY. Verify state before retrying.
    \\
    \\Local actions are enroll, preview, pause, resume and refresh.
    \\Remote actions are start, confirm_slot, collect, publish, verify, retry and supersede.
    \\Remote actions require --url and ANTFLY_API_KEY. HTTPS requires hybrid TLS.
    \\ANTFLY_TLS_CA_FILE may name an absolute CA bundle.
    \\
    \\Enroll once with {"current": ...} from trusted metadata. Retain the returned
    \\binding and highest generation independently of the operator directory.
    \\Subsequent input is {"current": ..., "generation": N}. Start additionally
    \\requires "source_manifest" (encrypted byte array). Collect requires "ballot"
    \\with "decision" and "converted_manifest". Refresh current after membership
    \\changes. Confirm each installed file and approval with confirm_slot.
    \\Preview, retry and verify also accept {"binding": ..., "generation": N}.
    \\Preview after an unknown outcome. Retry only the pending command at the
    \\reported generation. Verify only observes a committed archive.
    \\After an election, supersede a pinned collect or publish with the new
    \\leader's current and ballot at the exact journal generation. Confirm all
    \\installed slots again, collect the new ballot and obtain fresh approvals.
    \\A successful publication or verification does not authorize key retirement.
    \\Keep verify's archive_dependencies for every retained source and converted
    \\manifest. Offline preview supplies the operator journal envelope only.
    \\Keep the journal directory and its reported key dependency in recovery inventory.
    \\Quiesce the operator, run preview and pass --checkpoint-journal <directory>
    \\<stable-owner> <preview.json> to scripts/collect_raft_snapshot_inventory.py.
    \\
;

const Action = enum {
    enroll,
    preview,
    start,
    confirm_slot,
    collect,
    publish,
    verify,
    pause,
    @"resume",
    refresh,
    retry,
    supersede,

    fn remote(self: Action) bool {
        return switch (self) {
            .enroll, .preview, .pause, .@"resume", .refresh => false,
            .start, .confirm_slot, .collect, .publish, .verify, .retry, .supersede => true,
        };
    }

    fn acceptsBinding(self: Action) bool {
        return self == .preview or self == .retry or self == .verify;
    }
};

const Options = struct {
    action: Action,
    input: []const u8 = "",
    journal_path: []const u8 = "",
    keyring: []const u8 = "",
    owner: []const u8 = "",
    origin: ?[]const u8 = null,
    deadline_ms: ?u64 = null,

    fn parse(name: []const u8, args: anytype) !Options {
        var opts: Options = .{ .action = std.meta.stringToEnum(Action, name) orelse return error.InvalidArguments };
        while (args.next()) |flag| {
            const value = args.next() orelse return error.InvalidArguments;
            if (value.len == 0 or std.mem.startsWith(u8, value, "--")) return error.InvalidArguments;
            if (std.mem.eql(u8, flag, "--input") and opts.input.len == 0)
                opts.input = value
            else if (std.mem.eql(u8, flag, "--journal") and opts.journal_path.len == 0)
                opts.journal_path = value
            else if (std.mem.eql(u8, flag, "--keyring") and opts.keyring.len == 0)
                opts.keyring = value
            else if (std.mem.eql(u8, flag, "--owner") and opts.owner.len == 0)
                opts.owner = value
            else if (std.mem.eql(u8, flag, "--url") and opts.origin == null)
                opts.origin = value
            else if (std.mem.eql(u8, flag, "--deadline-ms") and opts.deadline_ms == null)
                opts.deadline_ms = try LocalBudget.parseMillis(value)
            else
                return error.InvalidArguments;
        }
        if (opts.input.len == 0 or opts.journal_path.len == 0 or opts.keyring.len == 0 or opts.owner.len == 0 or
            opts.action.remote() != (opts.origin != null)) return error.InvalidArguments;
        return opts;
    }
};

/// Limit the two signed rosters, the public verifier arrays, one encrypted
/// manifest and fixed-size cuts. Budget four characters per binary byte.
const input_limit = 2 * cohort.max_bytes + 4 * cohort.max_replicas *
    @sizeOf(local.storage_db_root_signing_identity.PqPublicKey) + 4 * change.max_manifest + 256 * 1024;

const Input = struct {
    current: ?successor.Current = null,
    binding: ?plan.Binding = null,
    generation: ?u64 = null,
    source_manifest: ?[]const u8 = null,
    ballot: ?change.Ballot = null,

    fn validate(self: *const Input, action: Action) !void {
        if ((self.current == null) == (self.binding == null) or
            (self.binding != null and !action.acceptsBinding()) or
            (self.generation == null) != (action == .enroll) or self.generation == 0 or
            (self.source_manifest != null) != (action == .start) or
            (self.ballot != null) != (action == .collect or action == .supersede)) return error.InvalidArguments;
        if (self.source_manifest) |bytes| {
            if (bytes.len == 0 or bytes.len > change.max_manifest) return error.InvalidCheckpointActivation;
        }
        if (self.ballot) |ballot| {
            if (ballot.converted_manifest.len == 0 or ballot.converted_manifest.len > change.max_manifest)
                return error.InvalidCheckpointActivation;
        }
    }
};

const Report = struct {
    binding: ?plan.Binding = null,
    journal: ?local.common_directory_key.Inventory = null,
    generation: ?u64 = null,
    next: ?plan.Preview = null,
    confirmed: ?change.Progress = null,
    archive_dependencies: ?ArchiveDependencies = null,
    failure: ?[]const u8 = null,

    fn deinit(self: *Report, a: A) void {
        if (self.journal) |*directory| directory.deinit(a);
        if (self.archive_dependencies) |entries| entries.deinit(a);
        self.* = .{};
    }

    fn record(self: *Report, next: plan.Preview) void {
        self.next = next;
        self.generation = next.generation;
    }

    fn write(self: *const Report, io: std.Io) !void {
        var buffer: [2048]u8 = undefined;
        var out = std.Io.File.stdout().writer(io, &buffer);
        try std.json.Stringify.value(self.*, .{}, &out.interface);
        try out.interface.writeByte('\n');
        try out.interface.flush();
    }
};

const OwnerOptions = struct {
    input: []const u8 = "",
    origin: []const u8 = "",
    deadline_ms: ?u64 = null,

    fn parse(args: anytype) !OwnerOptions {
        var opts: OwnerOptions = .{};
        while (args.next()) |flag| {
            const value = args.next() orelse return error.InvalidArguments;
            if (value.len == 0 or std.mem.startsWith(u8, value, "--")) return error.InvalidArguments;
            if (std.mem.eql(u8, flag, "--input") and opts.input.len == 0)
                opts.input = value
            else if (std.mem.eql(u8, flag, "--url") and opts.origin.len == 0)
                opts.origin = value
            else if (std.mem.eql(u8, flag, "--deadline-ms") and opts.deadline_ms == null)
                opts.deadline_ms = try LocalBudget.parseMillis(value)
            else
                return error.InvalidArguments;
        }
        if (opts.input.len == 0 or opts.origin.len == 0) return error.InvalidArguments;
        return opts;
    }
};

fn runOwner(init: std.process.Init, args: *std.process.Args.Iterator) !void {
    const opts = try OwnerOptions.parse(args);
    const budget = try LocalBudget.init(init.io, opts.deadline_ms orelse default_deadline_ms);
    const context = try commandContext(&budget);
    const rpc = @import("managed_checkpoint_http.zig");
    const a = init.gpa;
    try budget.check();
    const raw = try local.cmd_cli_io.readFileAlloc(init.io, a, opts.input, rpc.owner_limit + 1);
    defer a.free(raw);
    const reply = try rpc.owner(a, init.io, context, opts.origin, init.environ_map.get("ANTFLY_API_KEY"), raw);
    defer a.free(reply);
    var buffer: [4096]u8 = undefined;
    var out = std.Io.File.stdout().writer(init.io, &buffer);
    try out.interface.writeAll(reply);
    try out.interface.writeByte('\n');
    try out.interface.flush();
}

pub fn run(init: std.process.Init, args: *std.process.Args.Iterator) !void {
    const name = args.next() orelse "";
    if (std.mem.eql(u8, name, "--help") or std.mem.eql(u8, name, "-h")) {
        std.debug.print("{s}", .{usage});
        return;
    }
    if (std.mem.eql(u8, name, "owner")) {
        runOwner(init, args) catch |err| {
            const message = switch (@as(anyerror, err)) {
                error.InvalidArguments, error.InvalidCheckpointOwnerRequest => "invalid checkpoint owner input",
                error.CheckpointOwnerRequestNotSent => "checkpoint owner request stopped before dispatch",
                error.Forbidden => "checkpoint owner access denied",
                error.InvalidCheckpointOrigin, error.InvalidAntflyTlsKeyExchange => "checkpoint owner requires a hybrid HTTPS origin",
                error.InvalidApiKey, error.MissingApiKey => "checkpoint owner requires ANTFLY_API_KEY",
                else => "checkpoint owner action failed. Verify owner state before retrying",
            };
            std.debug.print("{s}\n", .{message});
            return error.CliDiagnosticReported;
        };
        return;
    }
    var report: Report = .{};
    defer report.deinit(init.gpa);
    execute(init, name, args, &report) catch |err| {
        // Report the authenticated pending state when available. Never print
        // raw server errors, credentials, manifests or candidate materials.
        report.failure = @errorName(err);
        try report.write(init.io);
        return error.CliDiagnosticReported;
    };
    try report.write(init.io);
}

fn execute(init: std.process.Init, name: []const u8, args: *std.process.Args.Iterator, report: *Report) !void {
    const options = try Options.parse(name, args);
    const budget = try LocalBudget.init(init.io, options.deadline_ms orelse default_deadline_ms);
    var context = try commandContext(&budget);
    const a = init.gpa;
    try budget.check();
    const raw = try local.cmd_cli_io.readFileAlloc(init.io, a, options.input, input_limit);
    defer a.free(raw);
    try budget.check();
    const parsed = try record_reader.parseFromSlice(Input, a, raw, .{ .duplicate_field_behavior = .@"error" });
    defer parsed.deinit();
    const input = &parsed.value;
    try input.validate(options.action);
    try budget.check();
    var ring: local.common_secret_keyring.Keyring = .{ .alloc = a, .io = init.io, .path = options.keyring };
    try ring.validate();
    try budget.check();
    const keys: local.common_directory_key.Managed = .{ .io = init.io, .owner = options.owner, .provider = ring.provider() };
    var source = try Source.init(a, init.io, options.origin, init.environ_map.get("ANTFLY_API_KEY"));
    defer source.deinit(a);
    // Local authorization here covers only use of the operator's own
    // keyring. The server independently checks the request credential.
    context.setting_admin = true;
    try drive(a, context, &source, options, input, keys, report);
}

fn drive(a: A, context: Context, source: anytype, options: Options, input: *const Input, keys: local.common_directory_key.Managed, report: *Report) !void {
    try context.ensureActive();
    const controller = if (input.current) |current| try plan.Controller.init(a, current) else null;
    const binding = if (controller) |*active| active.binding() else input.binding.?;
    const store = if (options.action == .enroll)
        try journal.Store.open(a, context, options.journal_path, keys, &controller.?, .create)
    else
        try journal.Store.reopen(a, context, options.journal_path, keys, binding, input.generation.?);
    defer store.close();
    report.journal = try store.handle.backend.directoryKeyInventory(a);
    report.binding = binding;
    const result = advance(a, context, source, options.action, input, store, if (controller) |*active| active else null) catch |err| {
        if (binding.preview(store.journal())) |latest| report.record(latest) else |_| {}
        return err;
    };
    report.record(result.next);
    if (options.action == .verify) {
        const confirmed = result.confirmed orelse return error.IncompleteCheckpointActivation;
        const entries = try ArchiveDependencies.collect(source, a, context, &confirmed);
        errdefer entries.deinit(a);
        if (!std.meta.eql(result.next, try binding.preview(store.journal()))) return error.CheckpointActivationChanged;
        report.archive_dependencies = entries;
    }
    report.confirmed = result.confirmed;
}

fn advance(a: A, context: Context, source: anytype, action: Action, input: *const Input, store: *journal.Store, controller: ?*const plan.Controller) !plan.Result {
    const binding = if (controller) |active| active.binding() else input.binding.?;
    const before = try binding.preview(store.journal());
    // A lower independently retained generation is valid for observation
    // after reply loss. A new action must target the exact observed cursor.
    if (action == .enroll or action == .preview) return .{ .next = before };
    if (action == .retry) {
        if (input.generation.? != before.generation) return error.CheckpointActivationChanged;
        if (before.pending_command == null) return error.IncompleteCheckpointActivation;
        switch (before.phase) {
            .start, .collect, .publish => return store.retryObserved(source, a, context, before),
            .install, .approve, .verify => return error.InvalidCheckpointActivation,
        }
    }
    if (action == .supersede) {
        if (before.pending_command == null or (before.phase != .collect and before.phase != .publish))
            return error.IncompleteCheckpointActivation;
        if (input.generation.? != before.generation) return error.CheckpointActivationChanged;
        return store.supersede(source, a, context, before, controller orelse return error.InvalidArguments, input.ballot.?);
    }
    if (before.pending_command != null) return error.MetadataMutationOutcomeUnknown;
    if (action == .verify) {
        if (before.phase != .verify) return error.IncompleteCheckpointActivation;
        return binding.recoverPublication(source, a, context, store.journal());
    }
    if (input.generation.? != before.generation) return error.CheckpointActivationChanged;
    const active = controller orelse return error.InvalidArguments;
    const step: plan.Step = switch (action) {
        .pause => .pause,
        .@"resume" => .@"resume",
        .refresh => .refresh,
        .start => .{ .start = input.source_manifest.? },
        .confirm_slot => .confirm_slot,
        .collect => .{ .collect = input.ballot.? },
        .publish => .publish,
        .enroll, .preview, .retry, .verify, .supersede => unreachable,
    };
    if (!action.remote()) return active.advanceAt(source, a, context, store.journal(), before, step);
    var turn = try store.begin(source, a, context, active);
    defer turn.deinit();
    if (!std.meta.eql(turn.preview, before)) return error.CheckpointActivationChanged;
    return turn.advance(source, step);
}

test "managed checkpoint activation operator budgets input and rejects cancellation before journal mutation" {
    const t = std.testing;
    const Clock = struct {
        threadlocal var elapsed_ms: u64 = 0;
        threadlocal var stopped: bool = false;

        fn now(_: ?*anyopaque, clock: std.Io.Clock) std.Io.Timestamp {
            if (clock != .awake) return clock.now(t.io);
            return .{ .nanoseconds = @as(i96, elapsed_ms) * std.time.ns_per_ms };
        }

        fn check(_: ?*anyopaque) std.Io.Cancelable!void {
            if (stopped) return error.Canceled;
        }
    };
    var io = t.io;
    var vtable = io.vtable.*;
    vtable.now = Clock.now;
    vtable.checkCancel = Clock.check;
    io.vtable = &vtable;
    Clock.elapsed_ms = 0;
    Clock.stopped = false;
    const budget = try LocalBudget.init(io, default_deadline_ms);
    // Time spent loading the request must not be added back during setup.
    Clock.elapsed_ms = 5000;
    var context = try commandContext(&budget);
    try t.expect(!context.setting_admin);
    const remaining = (try context.remainingTimeoutMs()).?;
    try t.expect(remaining > 0 and remaining <= default_deadline_ms - Clock.elapsed_ms);
    context.setting_admin = true;
    var tmp = t.tmpDir(.{});
    defer tmp.cleanup();
    const path = try std.fmt.allocPrint(t.allocator, ".zig-cache/tmp/{s}/journal", .{tmp.sub_path});
    defer t.allocator.free(path);
    const options: Options = .{ .action = .preview, .journal_path = path };
    const input: Input = .{ .binding = .{ .ref = .{ .data_group = 37, .operation = @splat(3) }, .voters = 3 }, .generation = 1 };
    var ring: local.common_secret_keyring.Keyring = .{ .alloc = t.allocator, .io = io, .path = "unavailable" };
    const keys: local.common_directory_key.Managed = .{ .io = io, .owner = "test-owner", .provider = ring.provider() };
    var source: Source = .{};
    var report: Report = .{};
    defer report.deinit(t.allocator);
    Clock.stopped = true;
    try t.expectError(error.Canceled, drive(t.allocator, context, &source, options, &input, keys, &report));
    Clock.stopped = false;
    Clock.elapsed_ms = default_deadline_ms;
    try t.expect(context.isCancellationRequested());
    try t.expectError(error.DeadlineExceeded, drive(t.allocator, context, &source, options, &input, keys, &report));
    try t.expect(report.journal == null and report.generation == null);
    try t.expectError(error.FileNotFound, tmp.dir.statFile(t.io, "journal", .{}));
}

test "managed checkpoint activation operator accepts only typed administrative actions and independent recovery pins" {
    const t = std.testing;
    std.mem.doNotOptimizeAway(&run);
    const Args = struct {
        values: []const []const u8,

        fn next(self: *@This()) ?[]const u8 {
            if (self.values.len == 0) return null;
            defer self.values = self.values[1..];
            return self.values[0];
        }
    };
    const flags = [_][]const u8{ "--input", "operation.json", "--journal", "operator", "--keyring", "keys", "--owner", "owner" };
    const remote = flags ++ [_][]const u8{ "--url", "https://db" };
    for ([_][]const u8{ "install", "approve", "sign", "command" }) |name| {
        var args: Args = .{ .values = &remote };
        try t.expectError(error.InvalidArguments, Options.parse(name, &args));
    }
    var owner_args: Args = .{ .values = &.{ "--url", "https://db", "--input", "owner.json", "--deadline-ms", "50" } };
    const owner_options = try OwnerOptions.parse(&owner_args);
    try t.expectEqual(@as(u64, 50), owner_options.deadline_ms.?);
    try t.expectEqualStrings("owner.json", owner_options.input);
    try t.expectEqualStrings("https://db", owner_options.origin);
    var journal_args: Args = .{ .values = &remote };
    try t.expectError(error.InvalidArguments, OwnerOptions.parse(&journal_args));
    var no_origin: Args = .{ .values = &.{ "--input", "owner.json" } };
    try t.expectError(error.InvalidArguments, OwnerOptions.parse(&no_origin));
    var duplicate_origin: Args = .{ .values = &.{ "--input", "owner.json", "--url", "https://one", "--url", "https://two" } };
    try t.expectError(error.InvalidArguments, OwnerOptions.parse(&duplicate_origin));
    var duplicate_deadline: Args = .{ .values = &.{ "--url", "https://db", "--input", "owner.json", "--deadline-ms", "50", "--deadline-ms", "20" } };
    try t.expectError(error.InvalidArguments, OwnerOptions.parse(&duplicate_deadline));
    var limited: Args = .{ .values = &(remote ++ [_][]const u8{ "--deadline-ms", "250" }) };
    try t.expectEqual(@as(u64, 250), (try Options.parse("verify", &limited)).deadline_ms.?);
    var invalid_deadline: Args = .{ .values = &(flags ++ [_][]const u8{ "--deadline-ms", "0" }) };
    try t.expectError(error.InvalidArguments, Options.parse("preview", &invalid_deadline));
    var stray: Args = .{ .values = &(remote ++ [_][]const u8{ "--token", "denied" }) };
    try t.expectError(error.InvalidArguments, Options.parse("retry", &stray));
    var duplicate: Args = .{ .values = &(remote ++ [_][]const u8{ "--owner", "other" }) };
    try t.expectError(error.InvalidArguments, Options.parse("publish", &duplicate));
    var missing: Args = .{ .values = &flags };
    try t.expectError(error.InvalidArguments, Options.parse("verify", &missing));
    var valid: Args = .{ .values = &remote };
    try t.expectEqual(.confirm_slot, (try Options.parse("confirm_slot", &valid)).action);
    var election: Args = .{ .values = &remote };
    try t.expectEqual(.supersede, (try Options.parse("supersede", &election)).action);
    var cold: Input = .{ .binding = .{ .ref = .{ .data_group = 37, .operation = @splat(3) }, .voters = 3 }, .generation = 1 };
    try cold.validate(.preview);
    try cold.validate(.retry);
    try cold.validate(.verify);
    try t.expectError(error.InvalidArguments, cold.validate(.publish));
    try t.expectError(error.InvalidArguments, cold.validate(.supersede));
    cold.source_manifest = "unexpected";
    try t.expectError(error.InvalidArguments, cold.validate(.retry));
    cold.source_manifest = null;
    cold.generation = 0;
    try t.expectError(error.InvalidArguments, cold.validate(.verify));
}

/// Exercised with the real paired rosters, installations, approvals and
/// key provider built by the managed successor file fixture.
pub const testing = if (@import("builtin").is_test) struct {
    const t = std.testing;

    fn invoke(a: A, source: anytype, keys: local.common_directory_key.Managed, path: []const u8, action: Action, input: Input, report: *Report) !void {
        report.deinit(a);
        const json = try std.json.Stringify.valueAlloc(a, input, .{});
        defer a.free(json);
        try t.expect(json.len <= input_limit);
        const parsed = try record_reader.parseFromSlice(Input, a, json, .{ .duplicate_field_behavior = .@"error" });
        defer parsed.deinit();
        try parsed.value.validate(action);
        try drive(a, .{ .setting_admin = true }, source, .{ .action = action, .journal_path = path }, &parsed.value, keys, report);
    }

    // The CI storage contract has the ordinary directory verifiers. The
    // packaged binary additionally performs a second, independent preview.
    fn auditJournal(path: []const u8, owner: []const u8, keyring: []const u8, report: *const Report, verified: *const Report) !void {
        try t.expect(report.archive_dependencies == null);
        try t.expectEqual(report.next, verified.next);
        try t.expectEqual(@as(usize, 1), verified.archive_dependencies.?.pages.len);
        const online = try std.json.Stringify.valueAlloc(t.allocator, verified.*, .{});
        defer t.allocator.free(online);
        const parsed = try std.json.parseFromSlice(std.json.Value, t.allocator, online, .{});
        defer parsed.deinit();
        const row = parsed.value.object.get("archive_dependencies").?.array.items[0].object;
        try t.expect(row.get("previous_checksum").? == .null);
        for ([_][]const u8{ "source", "converted" }, [_][]const u8{ "k", "k-next" }, [_][]const u8{ "/group-37/index-1/term-8/donor-1", "/group-37/index-6/term-9/donor-2" }) |part, id, suffix| {
            const key = row.get(part).?.object.get("key_dependency").?.object;
            try t.expectEqualStrings("raft_manifest", key.get("role").?.string);
            try t.expectEqualStrings("antfly/data-raft/cohort-checkpoint/v1", key.get("scope").?.string);
            try t.expect(std.mem.endsWith(u8, key.get("member").?.string, suffix));
            try t.expectEqual(@as(i64, 1), key.get("revision").?.integer);
            try t.expectEqualStrings(id, key.get("key_reference").?.string);
            try t.expect(key.get("key_version").? == .null);
            try t.expectEqualStrings("aes256-gcm", key.get("cipher").?.string);
            try t.expectEqualStrings("cold_reopen_and_read", key.get("recovery").?.string);
        }
        const env = @import("antfly_platform").env;
        const packaged = env.getenvSlice("ANTFLY_RETAINED_TEST_CLI");
        const cli = packaged orelse env.getenvSlice("ANTFLY_STORAGE_CONTRACT_BIN") orelse return;
        const python = env.getenvSlice("ANTFLY_RETAINED_TEST_PYTHON") orelse "python3";
        const script = "scripts/test_checkpoint_journal_retention.py";
        const driver: []const u8 = if (std.Io.Dir.cwd().statFile(t.io, script, .{})) |_| script else |err| switch (err) {
            error.FileNotFound => "../" ++ script,
            else => return err,
        };
        const receipt = try std.json.Stringify.valueAlloc(t.allocator, report.*, .{});
        defer t.allocator.free(receipt);
        const result = try std.process.run(t.allocator, t.io, .{
            .argv = &.{ python, "-E", "-B", driver, cli, path, owner, keyring, receipt, if (packaged != null) "packaged" else "contract", online },
            .timeout = .{ .duration = .{ .raw = .fromSeconds(120), .clock = .awake } },
        });
        defer t.allocator.free(result.stdout);
        defer t.allocator.free(result.stderr);
        if (result.term != .exited or result.term.exited != 0)
            std.debug.print("checkpoint journal retirement failed: {s}\n", .{result.stderr});
        try t.expect(result.term == .exited and result.term.exited == 0);
        try t.expectEqualStrings("verified stopped checkpoint journal", std.mem.trimEnd(u8, result.stdout, "\r\n"));
    }

    const Election = enum { collect, publish, published };

    fn exerciseElection(a: A, base: anytype, commit: @import("../metadata/managed_successor_archive.zig").Commit, keys: local.common_directory_key.Managed, path: []const u8, election: Election) !void {
        var arena = std.heap.ArenaAllocator.init(a);
        defer arena.deinit();
        const context: Context = .{ .setting_admin = true };
        var owner: plan.testing.Owner(@TypeOf(base)) = .{
            .a = arena.allocator(),
            .base = base,
            .current = commit.current,
            .revision = commit.published.revision,
        };
        const controller = try plan.Controller.init(a, commit.current);
        const prior: change.Ballot = .{ .decision = commit.decision, .converted_manifest = commit.converted_manifest };
        const pinned = blk: {
            const store = try journal.Store.open(a, context, path, keys, &controller, .create);
            defer store.close();
            const log = store.journal();
            _ = try controller.advance(&owner, a, context, log, .{ .start = commit.source_manifest });
            for (commit.installations) |*candidate|
                _ = try controller.advance(&owner, a, context, log, .{ .install = candidate });
            if (election != .collect) {
                _ = try controller.advance(&owner, a, context, log, .{ .collect = prior });
                for (commit.approvals) |*proof|
                    _ = try controller.advance(&owner, a, context, log, .{ .approve = proof });
            }
            const step: plan.Step = if (election == .collect) .{ .collect = prior } else .publish;
            owner.before_apply = error.CheckpointActivationChanged;
            try t.expectError(error.CheckpointActivationChanged, controller.advance(&owner, a, context, log, step));
            try t.expect((try controller.preview(log)).pending_command == null);
            owner.before_apply = if (election == .published) null else error.CheckpointLeaderUnavailable;
            if (election == .published) owner.lose = 2;
            try t.expectError(error.MetadataMutationOutcomeUnknown, controller.advance(&owner, a, context, log, step));
            owner.before_apply = null;
            break :blk try controller.preview(log);
        };
        const digest = pinned.pending_command.?;
        var out: Report = .{};
        defer out.deinit(a);
        var input: Input = .{ .current = commit.current, .generation = pinned.generation, .ballot = prior };
        const calls = owner.calls;
        try t.expectError(error.CheckpointActivationChanged, invoke(a, &owner, keys, path, .supersede, input, &out));
        const elected = try successor.plan(a, commit.current, commit.current.voters[1].node, commit.decision.cut.leader_term + 1);
        input.ballot.?.decision = elected;
        input.generation = pinned.generation - 1;
        try t.expectError(error.CheckpointActivationChanged, invoke(a, &owner, keys, path, .supersede, input, &out));
        try t.expectEqual(calls, owner.calls);
        try t.expectEqual(digest, out.next.?.pending_command.?);
        input.generation = out.generation;
        if (election == .published) {
            // The old publication won the metadata race. Only its exact
            // archive may answer. The new ballot cannot consume the pin.
            try t.expectError(error.CheckpointActivationChanged, invoke(a, &owner, keys, path, .supersede, input, &out));
            try t.expectEqual(digest, out.next.?.pending_command.?);
            try invoke(a, &owner, keys, path, .retry, .{ .generation = out.generation, .binding = controller.binding() }, &out);
            try t.expectEqual(commit.published, out.confirmed.?.published.?);
            try t.expectEqual(1, owner.publications);
            return;
        }
        // The new ballot won, but its acknowledgments and subsequent
        // observations were lost or stale. Keep the original outbox.
        owner.lose = 2;
        try t.expectError(error.MetadataMutationOutcomeUnknown, invoke(a, &owner, keys, path, .supersede, input, &out));
        try t.expectEqual(digest, out.next.?.pending_command.?);
        try t.expectError(error.MetadataMutationOutcomeUnknown, invoke(a, &owner, keys, path, .retry, .{ .generation = out.generation, .binding = controller.binding() }, &out));
        try t.expectEqual(digest, out.next.?.pending_command.?);
        input.generation = out.generation;
        owner.collection_reply = .wrong_digest;
        try t.expectError(error.CheckpointActivationChanged, invoke(a, &owner, keys, path, .supersede, input, &out));
        try t.expectEqual(digest, out.next.?.pending_command.?);
        input.generation = out.generation;
        owner.collection_reply = .stale_revision;
        try t.expectError(error.MetadataMutationOutcomeUnknown, invoke(a, &owner, keys, path, .supersede, input, &out));
        try t.expectEqual(digest, out.next.?.pending_command.?);
        owner.collection_reply = .valid;
        input.generation = out.generation;
        try invoke(a, &owner, keys, path, .supersede, input, &out);
        try t.expect(out.next.?.phase == .install and out.next.?.slot.? == 1);
        try t.expect(out.next.?.pending_command == null and out.confirmed.?.published == null);
        try t.expectEqual(elected, out.confirmed.?.decision.?);
        const resumed = try journal.Store.reopen(a, context, path, keys, controller.binding(), out.generation.?);
        defer resumed.close();
        const resumed_log = resumed.journal();
        for (commit.installations) |*candidate| {
            const slot = try controller.advance(&owner, a, context, resumed_log, .confirm_slot);
            try t.expectEqual(candidate.recipient(), slot.confirmed.?.receipt.?.recipient);
        }
        _ = try controller.advance(&owner, a, context, resumed_log, .{ .collect = input.ballot.? });
        try t.expectError(error.SignatureVerificationFailed, controller.advance(&owner, a, context, resumed_log, .{ .approve = &commit.approvals[0] }));
        try t.expect((try controller.preview(resumed_log)).phase == .approve);
        try t.expectEqual(0, owner.publications);
    }

    pub fn exercise(a: A, base: anytype, commit: @import("../metadata/managed_successor_archive.zig").Commit) !void {
        const client = @import("../metadata/managed_checkpoint_client.zig");
        var tmp = t.tmpDir(.{});
        defer tmp.cleanup();
        var arena = std.heap.ArenaAllocator.init(a);
        defer arena.deinit();
        const scratch = arena.allocator();
        const root = try tmp.dir.realPathFileAlloc(t.io, ".", scratch);
        const path = try std.fs.path.join(scratch, &.{ root, "operator-cli" });
        // The operator and voter stores have separate key lifetimes.
        try tmp.dir.writeFile(t.io, .{ .sub_path = "before.json", .data =
            \\{"active":"journal-before","keys":[{"id":"journal-before","key":"aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa"}]}
        });
        const before_path = try tmp.dir.realPathFileAlloc(t.io, "before.json", scratch);
        var before: local.common_secret_keyring.Keyring = .{ .alloc = a, .io = t.io, .path = before_path };
        const keys: local.common_directory_key.Managed = .{
            .io = t.io,
            .owner = "operator/checkpoint-cli",
            .provider = before.provider(),
            .required_wal_cipher = .aes256_gcm,
        };
        for (std.enums.values(Election)) |election| {
            const directory = try std.fs.path.join(scratch, &.{ root, @tagName(election) });
            try exerciseElection(a, base, commit, keys, directory, election);
        }
        const context: Context = .{ .setting_admin = true };
        var owner: plan.testing.Owner(@TypeOf(base)) = .{
            .a = scratch,
            .base = base,
            .current = commit.current,
            .revision = commit.published.revision,
        };
        var out: Report = .{};
        defer out.deinit(a);
        var input: Input = .{ .current = commit.current };
        try invoke(a, &owner, keys, path, .enroll, input, &out);
        const binding = out.binding.?;
        try t.expectEqual(1, out.generation.?);
        const envelope_path = try std.fs.path.join(scratch, &.{ path, local.common_directory_key.basename });
        const envelope = try std.Io.Dir.cwd().readFileAlloc(t.io, envelope_path, scratch, .limited(local.common_directory_key.max_envelope_bytes));
        const retained = try local.common_directory_key.verifyRetainedEnvelopeJson(scratch, keys, envelope);
        try t.expectEqualStrings(retained, try std.json.Stringify.valueAlloc(scratch, out.journal.?, .{}));
        try t.expectEqualStrings(keys.owner, out.journal.?.dependency.identity.key);
        input.generation = out.generation;
        try invoke(a, &owner, keys, path, .pause, input, &out);
        try t.expect(out.next.?.paused);
        try t.expectEqualStrings(retained, try std.json.Stringify.valueAlloc(scratch, out.journal.?, .{}));
        try t.expectError(error.CheckpointActivationChanged, invoke(a, &owner, keys, path, .@"resume", input, &out));
        input.generation = out.generation;
        try invoke(a, &owner, keys, path, .@"resume", input, &out);
        try t.expectEqual(0, owner.calls);
        input.generation = out.generation;
        input.source_manifest = commit.source_manifest;
        owner.lose = 4;
        try t.expectError(error.MetadataMutationOutcomeUnknown, invoke(a, &owner, keys, path, .start, input, &out));
        const pending = out.next.?.pending_command.?;
        var cold: Input = .{ .binding = binding, .generation = input.generation };
        try invoke(a, &owner, keys, path, .preview, cold, &out);
        try t.expectEqual(pending, out.next.?.pending_command.?);
        try t.expectError(error.MetadataMutationOutcomeUnknown, invoke(a, &owner, keys, path, .verify, cold, &out));
        try t.expectEqual(2, owner.calls);
        // The old high-water mark can inspect the journal but cannot
        // authorize dispatch. A second lost reply must leave the exact
        // command pinned at its new generation across a cold reopen.
        try t.expectError(error.CheckpointActivationChanged, invoke(a, &owner, keys, path, .retry, cold, &out));
        try t.expectEqual(2, owner.calls);
        cold.generation = out.generation;
        try t.expectError(error.MetadataMutationOutcomeUnknown, invoke(a, &owner, keys, path, .retry, cold, &out));
        try t.expectEqual(4, owner.calls);
        try t.expectEqual(cold.generation.? + 1, out.generation.?);
        try t.expectEqual(pending, out.next.?.pending_command.?);
        try invoke(a, &owner, keys, path, .preview, cold, &out);
        try t.expectEqual(pending, out.next.?.pending_command.?);
        cold.generation = out.generation;
        try invoke(a, &owner, keys, path, .retry, cold, &out);
        try t.expectEqual(pending, out.confirmed.?.command_sha256.?);
        input.source_manifest = null;
        input.generation = out.generation;
        try invoke(a, &owner, keys, path, .refresh, input, &out);

        // Only the simulated data owners submit signed material. Operator
        // invocations consume the committed receipts across real cold opens.
        for (commit.installations) |*candidate| {
            _ = try client.submit(&owner, a, context, &.{ .install = .{ .ref = binding.ref, .candidate = candidate.* } });
            input.generation = out.generation;
            try invoke(a, &owner, keys, path, .confirm_slot, input, &out);
            try t.expectEqual(candidate.recipient(), out.confirmed.?.receipt.?.recipient);
        }
        input.generation = out.generation;
        input.ballot = .{ .decision = commit.decision, .converted_manifest = commit.converted_manifest };
        try invoke(a, &owner, keys, path, .collect, input, &out);
        input.ballot = null;
        for (commit.approvals, commit.current.voters) |*proof, voter| {
            _ = try client.submit(&owner, a, context, &.{ .approve = .{
                .ref = binding.ref,
                .cut = commit.decision.cut,
                .node = voter.node,
                .proof = proof.*,
            } });
            input.generation = out.generation;
            try invoke(a, &owner, keys, path, .confirm_slot, input, &out);
            try t.expectEqual(voter.node, out.confirmed.?.receipt.?.recipient.node);
        }
        input.generation = out.generation;
        cold.generation = out.generation;
        try t.expectError(error.IncompleteCheckpointActivation, invoke(a, &owner, keys, path, .verify, cold, &out));
        try t.expectEqual(0, owner.publications);
        try invoke(a, &owner, keys, path, .publish, input, &out);
        const checksum = out.confirmed.?.checksum.?;
        cold.generation = out.generation;
        var verified: Report = .{};
        defer verified.deinit(a);
        try invoke(a, &owner, keys, path, .verify, cold, &verified);
        try t.expectEqual(1, owner.publications);
        try t.expectEqual(commit.published, verified.confirmed.?.published.?);
        try t.expectEqual(checksum, verified.confirmed.?.checksum.?);

        // Both audits run with all journal handles closed. The same
        // independently retained cursor must recover with just the new key.
        const published = verified.next.?;
        cold.generation = published.generation;
        try invoke(a, &owner, keys, path, .preview, cold, &out);
        try t.expectEqual(published, out.next.?);
        try t.expectEqualStrings("journal-before", out.journal.?.dependency.key_id);
        try auditJournal(path, keys.owner, before_path, &out, &verified);
        const store_id = out.journal.?.store_id;
        try tmp.dir.writeFile(t.io, .{ .sub_path = "after.json", .data =
            \\{"active":"journal-after","keys":[{"id":"journal-after","key":"bbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbb"}]}
        });
        const after_path = try tmp.dir.realPathFileAlloc(t.io, "after.json", scratch);
        var after: local.common_secret_keyring.Keyring = .{ .alloc = a, .io = t.io, .path = after_path };
        try local.storage_lsm_backend.Backend.rewrapClosedDirectoryKeyTo(a, path, keys, after.provider(), "journal-after");
        try t.expectError(error.Unavailable, local.common_backup_files.verifyDirectoryKey(a, t.io, envelope_path, keys.owner, before_path));
        var replacement = keys;
        replacement.provider = after.provider();
        try invoke(a, &owner, replacement, path, .preview, cold, &out);
        try t.expectEqual(published, out.next.?);
        try t.expectEqual(store_id, out.journal.?.store_id);
        try t.expectEqualStrings("journal-after", out.journal.?.dependency.key_id);
        try invoke(a, &owner, replacement, path, .verify, cold, &verified);
        try auditJournal(path, keys.owner, after_path, &out, &verified);
    }
} else struct {};
