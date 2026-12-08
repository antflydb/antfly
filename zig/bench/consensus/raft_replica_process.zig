// SPDX-License-Identifier: Apache-2.0

//! A fixed-placement shard running Antfly's durable Raft host and progress
//! driver. The benchmark controls process lifetime and submits local writes.
const std = @import("std");
const antfly = @import("antfly");
const engine = @import("raft_engine");
const raft = antfly.raft;
const group = 162;
const members = [_]u64{ 11, 12, 13 };
const a = std.heap.c_allocator;
const document = @import("document_process.zig");
const row_protocol = antfly.data.quepaxa_table.row_protocol;

fn noDocumentFault(_: *anyopaque, _: document.Cut) !void {}

fn descriptor(ptr: *anyopaque, record: raft.ReplicaRecord) !engine.runtime.ReplicaDescriptor {
    const fallback: *engine.core.MemoryStorage = @ptrCast(@alignCast(ptr));
    return .{
        .group = .{
            .group_id = record.group_id,
            .local_node_id = record.local_node_id,
            .raft_config = antfly.data.runtime.dataRaftConfig(record.group_id, record.local_node_id, &members),
            .storage = fallback.storage(),
        },
        .initial_voters = &members,
        .bootstrap = .persisted,
    };
}

const Node = struct {
    io: std.Io,
    host: *raft.ManagedHttpHost,
    store: *antfly.data.ApplyStore,
    documents: ?*document.Documents = null,
    mutex: std.Io.Mutex = .init,
    changed: std.Io.Condition = .init,

    fn advance(self: *@This(), tick: bool) !void {
        try self.mutex.lock(self.io);
        defer self.mutex.unlock(self.io);
        defer self.changed.broadcast(self.io);
        if (tick) {
            _ = try self.host.runRoundBounded(64, 64, 64);
        } else {
            _ = try self.host.runProgressRoundBounded(64, 64);
        }
    }
    fn timed(ptr: *anyopaque) !void {
        const self: *@This() = @ptrCast(@alignCast(ptr));
        try self.advance(true);
    }
    fn ready(ptr: *anyopaque) !void {
        const self: *@This() = @ptrCast(@alignCast(ptr));
        try self.advance(false);
    }
    fn acquire(ptr: *anyopaque, wake: raft.ProgressWake) !void {
        const self: *@This() = @ptrCast(@alignCast(ptr));
        try self.host.http_host.host.registerProgressWake(.{ .ptr = wake.ptr, .notify_fn = wake.notify_fn });
    }
    fn release(ptr: *anyopaque) void {
        const self: *@This() = @ptrCast(@alignCast(ptr));
        self.host.http_host.host.releaseProgressWake();
    }
    fn applied(self: *@This()) !u64 {
        return if (try self.store.latestBatch(group)) |batch| batch.commit_index else 0;
    }
    // The control loop holds mutex on entry. A progress wake reacquires it
    // before observing the original leader term, WAL and projection together.
    pub fn write(self: *@This(), comptime guarantee: antfly.common.replicated_write.Guarantee, command_bytes: antfly.common.replicated_write.Command) !antfly.common.replicated_write.Receipt(guarantee) {
        if (guarantee == .result) return error.ApplicationResultsUnavailable;
        const host = self.host.http_host.host;
        const status = host.raftStatus(group) orelse return error.UnknownGroup;
        const term = status.hard.current_term;
        const receipt = try host.proposeAccepted(group, command_bytes.bytes);
        if (guarantee == .accepted) return receipt;
        const index = receipt.accepted_index;
        const deadline = (std.Io.Timeout{ .duration = .{ .clock = .awake, .raw = .fromSeconds(20) } }).toDeadline(self.io);
        while (true) {
            if (!host.isLocalLeader(group) or host.raftStatus(group).?.hard.current_term != term) return error.NotLeader;
            const state = self.host.owned_wal_replica_provider.?.stateForGroup(group) orelse return error.UnknownGroup;
            if (guarantee == .committed) {
                if (try state.confirmsCommit(index, term))
                    return .{ .committed_index = index };
            } else if (try self.applied() >= index) return .{ .applied_index = index };
            try self.changed.waitTimeout(self.io, &self.mutex, deadline);
        }
    }
    pub fn writeNativeBatch(self: *@This(), table: []const u8, body: []const u8) !void {
        const documents = self.documents orelse return error.MissingTableMount;
        if (!std.mem.eql(u8, table, documents.table)) return error.InvalidCommand;
        try self.mutex.lock(self.io);
        defer self.mutex.unlock(self.io);
        var parsed = try document.parseBatch(body);
        defer parsed.deinit(a);
        var req = antfly.db.types.fromPublicMutation(parsed.req);
        if (req.sync_level != .write) return error.UnsupportedTableCommand;
        req.source_producer = .ordinary;
        if (try self.store.raftBatchProtocolVersionForRequest(group) != row_protocol) {
            const barrier = try std.json.Stringify.valueAlloc(a, .{ .table = table, .protocol_barrier = row_protocol, .batch = null }, .{});
            defer a.free(barrier);
            _ = try self.write(.applied, .{ .request_id = 0, .bytes = barrier });
        }
        const timestamp: u64 = @intCast(@max(1, std.Io.Clock.real.now(self.io).nanoseconds));
        var proposal = try antfly.data.runtime.DataServer.raftBatchRequestForActiveProtocol(req, row_protocol, timestamp);
        proposal.document_version_scheme = req.admittedDocumentVersionScheme(true);
        const encoded = try antfly.data.runtime.DataServer.encodeAdmittedTableBatch(a, table, proposal, row_protocol, timestamp, null);
        defer a.free(encoded);
        _ = try self.write(.applied, .{ .request_id = 0, .bytes = encoded });
    }

    fn command(self: *@This(), line: []const u8, input: *std.Io.Reader, out: *std.Io.Writer) !void {
        var args = std.mem.tokenizeScalar(u8, line, ' ');
        const operation = args.next() orelse "";
        if (std.mem.eql(u8, operation, "batch-stream")) {
            const table = args.next() orelse return error.MissingTable;
            const clients = try std.fmt.parseInt(usize, args.next() orelse return error.InvalidCommand, 10);
            const count = try std.fmt.parseInt(usize, args.next() orelse return error.InvalidCommand, 10);
            return document.runBatchStream(self.io, self, table, clients, count, input, out);
        }
        if (std.mem.eql(u8, operation, "batch")) {
            const table = args.next() orelse return error.MissingTable;
            try self.writeNativeBatch(table, args.rest());
            return out.writeAll("ok\n");
        }
        try self.mutex.lock(self.io);
        defer self.mutex.unlock(self.io);
        const host = self.host.http_host.host;
        if (std.mem.eql(u8, line, "campaign")) {
            try host.campaignGroup(group);
            return out.writeAll("ok\n");
        }
        if (std.mem.eql(u8, line, "leader")) {
            return out.print("{d}\n", .{if (host.raftStatus(group)) |s| s.soft.leader_id orelse 0 else @as(u64, 0)});
        }
        if (std.mem.eql(u8, line, "inspect")) {
            const rows = try self.store.groupState(a, group);
            defer {
                for (rows) |row| {
                    a.free(row.key);
                    a.free(row.value);
                }
                a.free(rows);
            }
            try std.json.Stringify.value(.{ .cursor = try self.applied(), .rows = rows }, .{}, out);
            return out.writeByte('\n');
        }
        if (std.mem.eql(u8, operation, "export")) {
            const bytes = try self.store.snapshotBuilder().buildSnapshot(a, group);
            defer a.free(bytes);
            try std.Io.Dir.cwd().writeFile(self.io, .{ .sub_path = args.rest(), .data = bytes });
            const index = try self.applied();
            const state = self.host.owned_wal_replica_provider.?.stateForGroup(group).?;
            return out.print("{d} {d}\n", .{ index, try state.storage().term(index) });
        }
        if (std.mem.eql(u8, operation, "native-row")) {
            const documents = self.documents orelse return error.MissingTableMount;
            const key = args.next() orelse return error.InvalidCommand;
            const row = (try documents.rowByKey(key)) orelse return out.writeAll("null\n");
            defer a.free(row);
            return out.print("{s}\n", .{row});
        }
        const is_write = std.mem.eql(u8, operation, "write");
        const is_commit = std.mem.eql(u8, operation, "commit");
        const is_proposal = std.mem.eql(u8, operation, "propose");
        const is_result = std.mem.eql(u8, operation, "result");
        if (!is_write and !is_commit and !is_proposal and !is_result) return error.InvalidCommand;
        const id = try std.fmt.parseInt(u128, args.next() orelse return error.InvalidCommand, 10);
        if (is_write or is_result) _ = try std.fmt.parseInt(usize, args.next() orelse return error.InvalidCommand, 10);
        const command_bytes: antfly.common.replicated_write.Command = .{ .request_id = id, .bytes = args.rest() };
        const writer = antfly.common.replicated_write.GroupWriter.bind(self);
        const index = if (is_write)
            (try writer.write(.applied, command_bytes)).applied_index
        else if (is_commit)
            (try writer.write(.committed, command_bytes)).committed_index
        else if (is_proposal)
            (try writer.write(.accepted, command_bytes)).accepted_index
        else
            try (try writer.write(.result, command_bytes)).requireSuccess();
        return out.print("ok {d}\n", .{index});
    }
};

pub fn main(init: std.process.Init) !void {
    var args = std.process.Args.Iterator.init(init.minimal.args);
    _ = args.skip();
    const voter = try std.fmt.parseInt(usize, args.next() orelse return error.MissingVoter, 10);
    if (voter >= members.len) return error.InvalidVoter;
    const node_id = members[voter];
    const mode = args.next() orelse return error.MissingMode;
    const port = try std.fmt.parseInt(u16, args.next() orelse return error.MissingPort, 10);
    const root = args.next() orelse return error.MissingRoot;
    if (try std.fmt.parseInt(u64, args.next() orelse return error.MissingGroup, 10) != group) return error.InvalidGroup;
    const catalog = try std.fmt.allocPrint(a, "{s}/catalog", .{root});
    defer a.free(catalog);
    const projection = try std.fmt.allocPrint(a, "{s}/shard", .{root});
    defer a.free(projection);
    const native = std.mem.eql(u8, mode, "table-create") or std.mem.eql(u8, mode, "table-recover");
    var store = try antfly.data.ApplyStore.init(a, .{ .root_dir = projection, .native_source_delegate = native });
    defer store.deinit();
    if (std.mem.eql(u8, mode, "seal") or std.mem.eql(u8, mode, "prepare")) {
        const package = try @import("handoff_fixture.zig").read(init.io, a, args.next() orelse return error.MissingPackage);
        defer package.deinit();
        if (package.value.plan.group != group) return error.WrongGroup;
        const key = raft.storage.quepaxa_handoff.voterKey(try @import("handoff_fixture.zig").rootKey(init.environ_map), group, node_id);
        var held = try raft.storage.WalReplicaState.prepareQuePaxaHandoff(a, root, node_id, package.value.plan, key, &store);
        defer held.deinit();
        var stop_after_seal = false;
        if (std.mem.eql(u8, mode, "prepare")) {
            try std.Io.File.stdout().writeStreamingAll(init.io, "prepared\n");
            var buf: [64]u8 = undefined;
            var input = std.Io.File.stdin().readerStreaming(init.io, &buf);
            const action = try input.interface.takeDelimiter('\n') orelse return;
            if (std.mem.eql(u8, action, "abort")) return;
            stop_after_seal = std.mem.eql(u8, action, "seal-wait");
            if (!stop_after_seal and !std.mem.eql(u8, action, "seal")) return error.InvalidCommand;
        }
        const receipt = try held.seal();
        if (stop_after_seal) {
            try std.Io.File.stdout().writeStreamingAll(init.io, "cut seal\n");
            var stop: std.Io.Event = .unset;
            stop.waitUncancelable(init.io);
        }
        const json = try std.json.Stringify.valueAlloc(a, receipt, .{});
        defer a.free(json);
        return std.Io.File.stdout().writeStreamingAll(init.io, json);
    }
    if (!native and !std.mem.eql(u8, mode, "create") and !std.mem.eql(u8, mode, "recover")) return error.InvalidMode;
    var documents: document.Documents = undefined;
    if (native) try documents.init(root, group, true, &store, &store, noDocumentFault);
    defer if (native) documents.deinit();
    var fallback = engine.core.MemoryStorage.init(a);
    defer fallback.deinit();
    // The managed data runtime supplies the outbound I/O lanes which enable
    // asynchronous Raft transport. Without them a stopped peer blocks Ready.
    var runtime = try @import("local").storage_background_runtime.BackendRuntimeHandle.init(a, .{});
    defer runtime.deinit();
    var host = try raft.ManagedHttpHost.init(a, .{
        .http = .{
            .host = .{ .local_node_id = node_id, .runtime = antfly.data.runtime.dataRaftRuntimeConfig(), .replica_root_dir = root, .replica_catalog_path = catalog, .replica_state_backend = .wal },
            .listener = raft.httpListenerConfig("127.0.0.1", port),
            .transport = .{ .snapshot = .{ .root_dir = root } },
        },
    }, .{
        .http = .{ .backend_runtime = runtime.ptr(), .host = .{ .io = init.io, .descriptor_factory = .{ .ptr = &fallback, .vtable = &.{ .build_descriptor = descriptor } }, .runtime_hooks = .{ .state_machine = if (native) documents.machine() else null } } },
        .data_snapshot_builder = store.snapshotBuilder(),
    });
    defer host.deinit();
    if (host.http_host.transport_stack.driver.workers.len == 0) return error.MissingAsyncRaftTransport;
    try host.start();
    defer host.stop();
    const base = try host.baseUri(a);
    defer a.free(base);
    var in_buf: [8192]u8 = undefined;
    var out_buf: [8192]u8 = undefined;
    var input = std.Io.File.stdin().readerStreaming(init.io, &in_buf);
    var output = std.Io.File.stdout().writerStreaming(init.io, &out_buf);
    const out = &output.interface;
    try out.print("ready {s}\n", .{base});
    try out.flush();
    var endpoints = std.mem.tokenizeScalar(u8, try input.interface.takeDelimiter('\n') orelse return error.MissingRoutes, ' ');
    _ = try host.http_host.host.ensureReplica(.{ .group_id = group, .replica_id = node_id, .local_node_id = node_id });
    if (host.owned_wal_replica_provider.?.stateForGroup(group) == null) return error.MissingDurableReplica;
    for (members) |member| {
        const addr = endpoints.next() orelse return error.MissingRoutes;
        if (member != node_id) _ = try host.http_host.upsertResolvedPeerEndpoints(group, member, &.{.{ .protocol = .http, .address = addr, .metadata = "" }});
    }
    if (endpoints.next() != null) return error.InvalidRoutes;
    var node = Node{ .io = init.io, .host = &host, .store = &store, .documents = if (native) &documents else null };
    var driver = raft.ManagedProgressDriver.init(init.io, .{ .ptr = &node, .run_once = Node.timed, .run_progress_once = Node.ready, .acquire_owner = Node.acquire, .release_owner = Node.release }, raft.RuntimeCadence.default_raft_tick_ms * std.time.ns_per_ms);
    try driver.start();
    defer driver.deinit();
    try out.writeAll("configured\n");
    try out.flush();
    while (try input.interface.takeDelimiter('\n')) |line| {
        try driver.checkFailure();
        node.command(line, &input.interface, out) catch |err| try out.print("error {s}\n", .{@errorName(err)});
        try out.flush();
    }
}
