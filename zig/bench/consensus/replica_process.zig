// SPDX-License-Identifier: Apache-2.0

//! Crash-test child. Peer traffic uses Antfly HTTP. Only its parent process
//! can issue client requests and arm the deterministic SIGKILL boundaries.
const std = @import("std");
const antfly = @import("antfly");
const qp = @import("quepaxa");
const transport = antfly.raft.transport;
const doc = @import("document_process.zig");
const sm = antfly.raft.state_machine;
const members = [3]u64{ 11, 12, 13 };
const successor = [3]u64{ 21, 22, 23 };
const a = std.heap.c_allocator;

const Mode = enum {
    create,
    recover,
    @"ordered-create",
    @"ordered-recover",
    join,
    @"successor-recover",
    @"document-create",
    @"document-recover",
    @"document-join",
    @"document-join-retained",
    @"document-successor-recover",

    fn documents(self: Mode) bool {
        return switch (self) {
            .@"document-create", .@"document-recover", .@"document-join", .@"document-join-retained", .@"document-successor-recover" => true,
            else => false,
        };
    }
};

const Cut = enum(u8) { none, vote, decision, projection, document, retry_document, applied, inherited, activation };
const Fault = struct {
    io: std.Io,
    armed: std.atomic.Value(Cut) = .init(.none),
    stopped: std.Io.Event = .unset,

    fn documentBoundary(ptr: *anyopaque, cut: doc.Cut) !void {
        const self: *Fault = @ptrCast(@alignCast(ptr));
        if (cut == .document and self.armed.cmpxchgStrong(.retry_document, .none, .acq_rel, .acquire) == null)
            return error.RaftApplyWriterUnavailable;
        try self.visit(switch (cut) {
            .projection => .projection,
            .document => .document,
        });
    }

    fn visit(self: *Fault, point: Cut) !void {
        if (point == .none or self.armed.load(.acquire) != point) return;
        try std.Io.File.stdout().writeStreamingAll(self.io, switch (point) {
            .vote => "cut vote\n",
            .decision => "cut decision\n",
            .projection => "cut projection\n",
            .document => "cut document\n",
            .applied => "cut applied\n",
            .inherited => "cut inherited\n",
            .activation => "cut activation\n",
            .none, .retry_document => unreachable,
        });
        self.stopped.waitUncancelable(self.io);
    }
};

// Delegate all file operations to the real WAL. For the two selected QPX1
// recorder and QPD1 decision frames, stop after fsync and before returning
// control to the protocol. ReplicaLog serializes this wrapper with the WAL.
const CrashWal = struct {
    inner: antfly.wal.WAL,
    fault: *Fault,
    pending: Cut = .none,

    pub fn appendAt(self: *CrashWal, lsn: u64, data: []const u8) !u64 {
        return self.inner.appendAt(lsn, data);
    }
    pub fn append(self: *CrashWal, data: []const u8) !u64 {
        const lsn = try self.inner.append(data);
        self.pending = if (std.mem.startsWith(u8, data, "QPH1")) .inherited else if (std.mem.eql(u8, data, "QPA1")) .activation else if (std.mem.startsWith(u8, data, "QPD1")) .decision else if (data.len > 5 and std.mem.startsWith(u8, data, "QPX1") and data[5] == 2) .vote else .none;
        return lsn;
    }
    pub fn sync(self: *CrashWal, force: bool) !void {
        try self.inner.sync(force);
        try self.fault.visit(self.pending);
        self.pending = .none;
    }
    pub fn lastLsn(self: *CrashWal) u64 {
        return self.inner.lastLsn();
    }
    pub fn readAt(self: *CrashWal, allocator: std.mem.Allocator, lsn: u64) !?antfly.wal.WalEntry {
        return self.inner.readAt(allocator, lsn);
    }
};

const Log = qp.ReplicaLog(3, CrashWal);
const Peer = transport.QuePaxaPeer(Log);
const Sink = struct {
    machine: sm.QuePaxaApply,
    checkpoint: ?*sm.QuePaxaCheckpointedApply = null,
    fault: *Fault,
    calls: usize = 0,

    pub fn appliedIndex(self: *Sink, id: u64) !u64 {
        if (self.checkpoint) |cp| return cp.appliedIndex(id);
        return self.machine.appliedIndex(id);
    }
    pub fn checkResult(self: *Sink, id: u64, index: u64, value: u256, hash: [32]u8) !void {
        const checkpoint = self.checkpoint orelse return error.ApplicationResultsUnavailable;
        try checkpoint.checkResult(id, index, value, hash);
    }

    pub fn applyEntry(self: *Sink, entry: Log.Entry) !void {
        if (self.checkpoint) |cp| try cp.applyEntry(entry) else try self.machine.applyEntry(entry);
        self.calls += 1;
        try self.fault.visit(.applied);
    }
};

fn cursor(raw: *anyopaque, id: u64) !u64 {
    const store: *antfly.data.RaftApplyStore = @ptrCast(@alignCast(raw));
    return if (try store.latestBatch(id)) |batch| batch.commit_index else 0;
}

const Control = struct {
    documents: ?*doc.Documents = null,
    peer: *Peer,
    sink: *Sink,
    store: *antfly.data.RaftApplyStore,
    rng: std.Random.DefaultPrng,

    const DocumentRead = struct {
        documents: *doc.Documents,
        control: *Control,
        index: u64 = 0,
        raw: u64 = 0,
        value: ?[]u8 = null,

        pub fn open(self: *@This(), index: u64) !void {
            self.index = index;
            self.raw = try cursor(self.control.store, self.control.peer.log.config.group);
            self.value = try self.documents.row();
        }
    };

    fn command(self: *Control, line: []const u8, out: *std.Io.Writer) !void {
        var args = std.mem.tokenizeScalar(u8, line, ' ');
        const op = args.next() orelse return error.MissingCommand;
        const group = self.peer.log.config.group;
        if (std.mem.eql(u8, op, "txn")) {
            const Capture = struct {
                documents: *doc.Documents,
                id: [16]u8,
                json: ?[]u8 = null,
                pub fn open(ctx: *@This(), _: u64) !void {
                    ctx.json = try ctx.documents.transaction(ctx.id);
                }
            };
            var capture = Capture{ .documents = self.documents orelse return error.MissingDocuments, .id = undefined };
            if (args.rest().len != 32) return error.InvalidTransactionId;
            _ = try std.fmt.hexToBytes(&capture.id, args.rest());
            defer if (capture.json) |bytes| a.free(bytes);
            _ = try self.peer.readSnapshot(self.sink, self.rng.random(), 128, 128, &capture);
            return out.print("{s}\n", .{capture.json.?});
        }
        if (std.mem.eql(u8, op, "arm")) {
            const point = std.meta.stringToEnum(Cut, args.rest()) orelse return error.UnknownCut;
            self.sink.fault.armed.store(point, .release);
            return out.writeAll("armed\n");
        }
        if (std.mem.eql(u8, op, "write") or std.mem.eql(u8, op, "commit")) {
            const id = try std.fmt.parseInt(u128, args.next() orelse return error.MissingRequest, 10);
            const budget = if (std.mem.eql(u8, op, "write")) try std.fmt.parseInt(usize, args.next() orelse return error.MissingBudget, 10) else 0;
            const bytes = args.rest();
            const index = if (std.mem.eql(u8, op, "commit"))
                try self.peer.submit(id, bytes, self.rng.random(), 128)
            else if (self.documents != null)
                try self.peer.submitResult(id, bytes, self.rng.random(), 128, self.sink, budget)
            else
                try self.peer.submitApplied(id, bytes, self.rng.random(), 128, self.sink, budget);
            return out.print("ok {d}\n", .{index});
        }
        if (std.mem.eql(u8, op, "seal")) {
            const cut = try self.peer.reconfigure(&successor, self.rng.random(), 128);
            return out.print("ok {d}\n", .{cut});
        }
        const read = std.mem.eql(u8, op, "read");
        if (!read and !std.mem.eql(u8, op, "inspect")) return error.UnknownCommand;
        if (self.documents) |documents| {
            var capture = DocumentRead{ .documents = documents, .control = self };
            defer if (capture.value) |bytes| a.free(bytes);
            if (read) {
                _ = try self.peer.readSnapshot(self.sink, self.rng.random(), 128, 128, &capture);
            } else try capture.open(try self.sink.appliedIndex(group));
            const state = .{ .cursor = capture.index, .raw = capture.raw, .document = capture.value, .applications = self.sink.calls };
            try std.json.Stringify.value(state, .{}, out);
            return out.writeByte('\n');
        }
        if (read) _ = try self.peer.readBarrier(self.sink, self.rng.random(), 128, 128);
        const rows = try self.store.groupState(a, group);
        defer {
            for (rows) |row| {
                a.free(row.key);
                a.free(row.value);
            }
            a.free(rows);
        }
        const state = .{ .cursor = try self.sink.appliedIndex(group), .applications = self.sink.calls, .rows = rows };
        try std.json.Stringify.value(state, .{}, out);
        try out.writeByte('\n');
    }
};

pub fn main(init: std.process.Init) !void {
    var args = std.process.Args.Iterator.init(init.minimal.args);
    _ = args.skip();
    const node = try std.fmt.parseInt(usize, args.next() orelse return error.MissingNode, 10);
    if (node >= members.len) return error.UnknownVoter;
    const mode = std.meta.stringToEnum(Mode, args.next() orelse return error.MissingMode) orelse return error.InvalidMode;
    const port = try std.fmt.parseInt(u16, args.next() orelse return error.MissingPort, 10);
    const root = args.next() orelse return error.MissingRoot;
    const group = try std.fmt.parseInt(u64, args.next() orelse return error.MissingGroup, 10);
    const wal_path = try std.fmt.allocPrintSentinel(a, "{s}/wal", .{root}, 0);
    defer a.free(wal_path);
    const apply_path = try std.fmt.allocPrint(a, "{s}/shard", .{root});
    defer a.free(apply_path);
    var fault = Fault{ .io = init.io };
    var wal = CrashWal{ .inner = try antfly.wal.WAL.open(wal_path.ptr, .{ .backend = .lsm }), .fault = &fault };
    defer wal.inner.close();
    var http: transport.StdHttpExecutor = undefined;
    try http.initInPlaceFallible(a, .{ .request_timeout_ms = 2000 });
    defer http.deinit();
    const documents_enabled = mode.documents();
    const join = mode == .join or mode == .@"document-join" or mode == .@"document-join-retained";
    const installed = mode == .@"successor-recover" or mode == .@"document-successor-recover";
    const voters = if (join or installed) successor else members;
    const cfg: Log.Config = .{ .node = voters[node], .group = group, .epoch = if (join or installed) 2 else 1, .members = voters, .application = if (documents_enabled) 0x444f435332 else 0, .ordered_membership = mode != .create and mode != .recover };
    var log = if (join) blk: {
        const donor = try std.fmt.parseInt(u64, args.next() orelse return error.MissingDonor, 10);
        const uri = args.next() orelse return error.MissingDonor;
        const boundary = std.meta.stringToEnum(Cut, args.next() orelse return error.UnknownCut) orelse return error.UnknownCut;
        fault.armed.store(boundary, .release);
        const parent: Log.Config = .{ .node = donor, .group = group, .epoch = 1, .members = members, .application = cfg.application, .ordered_membership = true };
        var transfer: Peer.HandoffClient = .{ .group = group, .epoch = 1, .donor = donor, .receiver = cfg.node, .key = parent.handoffKey(@splat(71), cfg.node), .endpoint = uri, .transport = http.executor(), .max_bytes = 1 << 20, .timeout_ms = 2000 };
        break :blk try Log.installSuccessor(a, &wal, &transfer, cfg.node, successor);
    } else if (installed) try Log.recoverInstalled(a, &wal, cfg) else switch (mode) {
        .create, .@"ordered-create", .@"document-create" => try Log.create(a, &wal, cfg),
        else => try Log.recover(a, &wal, cfg),
    };
    defer log.deinit();
    var store = try antfly.data.RaftApplyStore.init(a, .{ .root_dir = apply_path, .native_source_delegate = documents_enabled });
    defer store.deinit();
    var machine = sm.DataStateMachine{ .alloc = a, .applied_sink = sm.noopAppliedIndexSink(), .snapshot_builder = store.snapshotBuilder() };
    var sink = Sink{ .machine = .{ .machine = machine.stateMachine(), .cursor_ctx = &store, .read_cursor = cursor }, .fault = &fault };
    var documents: doc.Documents = undefined;
    var checkpoint: sm.QuePaxaCheckpointedApply = undefined;
    var app_dir: std.Io.Dir = undefined;
    if (documents_enabled) {
        app_dir = try std.Io.Dir.cwd().openDir(init.io, root, .{});
        errdefer app_dir.close(init.io);
        try documents.init(root, group, &store, &fault, Fault.documentBoundary);
        errdefer documents.deinit();
        machine.delegate = documents.machine();
        checkpoint = try sm.QuePaxaCheckpointedApply.openWithResults(init.io, app_dir, &log, machine.stateMachine(), if (mode == .@"document-create" or mode == .@"document-join") .create else .recover, documents.outcomes.observer());
        sink.checkpoint = &checkpoint;
    }
    defer if (documents_enabled) {
        checkpoint.deinit();
        documents.deinit();
        app_dir.close(init.io);
    };
    var peer = Peer{
        .io = init.io,
        .alloc = a,
        .log = &log,
        .transport = http.executor(),
        .config = .{ .key = @splat(71), .endpoints = @splat(""), .max_frame_bytes = 1 << 20, .request_timeout_ms = 2000 },
    };
    var router = transport.QuePaxaRouter(qp.wire){ .alloc = a, .io = init.io };
    defer router.deinit();
    try router.mount(&peer);
    var listener = transport.StdHttpListener.init(a, .{ .bind_port = port }, router.executor());
    defer listener.deinit();
    try listener.start();
    const base = try listener.baseUri(a);
    defer a.free(base);
    var in_buf: [8192]u8 = undefined;
    var out_buf: [8192]u8 = undefined;
    var input = std.Io.File.stdin().readerStreaming(init.io, &in_buf);
    var output = std.Io.File.stdout().writerStreaming(init.io, &out_buf);
    const out = &output.interface;
    try out.print("ready {s}\n", .{base});
    try out.flush();
    const setup = try input.interface.takeDelimiter('\n') orelse return error.MissingEndpoints;
    var endpoints = std.mem.tokenizeScalar(u8, setup, ' ');
    var urls: [3][]u8 = undefined;
    var count: usize = 0;
    defer for (urls[0..count]) |uri| a.free(uri);
    for (&urls) |*uri| {
        const addr = endpoints.next() orelse return error.MissingEndpoints;
        uri.* = try std.mem.concat(a, u8, &.{ addr, transport.Routes.quepaxa_peer });
        count += 1;
    }
    if (endpoints.next() != null) return error.InvalidEndpoints;
    for (urls, 0..) |uri, i| peer.config.endpoints[i] = uri;
    var seed: u64 = undefined;
    try init.io.randomSecure(std.mem.asBytes(&seed));
    var control = Control{ .documents = if (documents_enabled) &documents else null, .peer = &peer, .sink = &sink, .store = &store, .rng = .init(seed) };
    try out.writeAll("configured\n");
    try out.flush();
    while (try input.interface.takeDelimiter('\n')) |line| {
        control.command(line, out) catch |err| try out.print("error {s}\n", .{@errorName(err)});
        try out.flush();
    }
}
