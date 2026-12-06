// SPDX-License-Identifier: Apache-2.0

//! Crash-test child. Peer traffic uses Antfly HTTP. Only its parent process
//! can issue client requests and arm the deterministic SIGKILL boundaries.
const std = @import("std");
const antfly = @import("antfly");
const qp = @import("quepaxa");
const transport = antfly.raft.transport;
const sm = antfly.raft.state_machine;
const group = 162;
const members = [3]u64{ 11, 12, 13 };
const successor = [3]u64{ 21, 22, 23 };
const a = std.heap.c_allocator;

const Cut = enum(u8) { none, vote, decision, applied, inherited, activation };
const Fault = struct {
    io: std.Io,
    armed: std.atomic.Value(Cut) = .init(.none),
    stopped: std.Io.Event = .unset,

    fn visit(self: *Fault, point: Cut) !void {
        if (point == .none or self.armed.load(.acquire) != point) return;
        try std.Io.File.stdout().writeStreamingAll(self.io, switch (point) {
            .vote => "cut vote\n",
            .decision => "cut decision\n",
            .applied => "cut applied\n",
            .inherited => "cut inherited\n",
            .activation => "cut activation\n",
            .none => unreachable,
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
    fault: *Fault,
    calls: usize = 0,

    pub fn appliedIndex(self: *Sink, id: u64) !u64 {
        return self.machine.appliedIndex(id);
    }
    pub fn applyEntry(self: *Sink, entry: Log.Entry) !void {
        try self.machine.applyEntry(entry);
        self.calls += 1;
        try self.fault.visit(.applied);
    }
};

fn cursor(raw: *anyopaque, id: u64) !u64 {
    const store: *antfly.data.RaftApplyStore = @ptrCast(@alignCast(raw));
    return if (try store.latestBatch(id)) |batch| batch.commit_index else 0;
}

const Control = struct {
    peer: *Peer,
    sink: *Sink,
    store: *antfly.data.RaftApplyStore,
    rng: std.Random.DefaultPrng,

    fn command(self: *Control, line: []const u8, out: *std.Io.Writer) !void {
        var args = std.mem.tokenizeScalar(u8, line, ' ');
        const op = args.next() orelse return error.MissingCommand;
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
            else
                try self.peer.submitApplied(id, bytes, self.rng.random(), 128, self.sink, budget);
            return out.print("ok {d}\n", .{index});
        }
        if (std.mem.eql(u8, op, "seal")) {
            const cut = try self.peer.reconfigure(&successor, self.rng.random(), 128);
            return out.print("ok {d}\n", .{cut});
        }
        if (std.mem.eql(u8, op, "read")) {
            _ = try self.peer.readBarrier(self.sink, self.rng.random(), 128, 128);
        } else if (!std.mem.eql(u8, op, "inspect")) return error.UnknownCommand;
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
    const mode = args.next() orelse return error.MissingMode;
    const port = try std.fmt.parseInt(u16, args.next() orelse return error.MissingPort, 10);
    const root = args.next() orelse return error.MissingRoot;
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
    const join = std.mem.eql(u8, mode, "join");
    const installed = std.mem.eql(u8, mode, "successor-recover");
    const voters = if (join or installed) successor else members;
    const cfg: Log.Config = .{ .node = voters[node], .group = group, .epoch = if (join or installed) 2 else 1, .members = voters, .ordered_membership = join or installed or std.mem.startsWith(u8, mode, "ordered-") };
    var log = if (join) blk: {
        const donor = try std.fmt.parseInt(u64, args.next() orelse return error.MissingDonor, 10);
        const uri = args.next() orelse return error.MissingDonor;
        const boundary = std.meta.stringToEnum(Cut, args.next() orelse return error.UnknownCut) orelse return error.UnknownCut;
        fault.armed.store(boundary, .release);
        const parent: Log.Config = .{ .node = donor, .group = group, .epoch = 1, .members = members, .ordered_membership = true };
        var transfer: Peer.HandoffClient = .{ .group = group, .epoch = 1, .donor = donor, .receiver = cfg.node, .key = parent.handoffKey(@splat(71), cfg.node), .endpoint = uri, .transport = http.executor(), .max_bytes = 1 << 20, .timeout_ms = 2000 };
        break :blk try Log.installSuccessor(a, &wal, &transfer, cfg.node, successor);
    } else if (installed) try Log.recoverInstalled(a, &wal, cfg) else if (std.mem.eql(u8, mode, "create") or std.mem.eql(u8, mode, "ordered-create")) try Log.create(a, &wal, cfg) else if (std.mem.eql(u8, mode, "recover") or std.mem.eql(u8, mode, "ordered-recover")) try Log.recover(a, &wal, cfg) else return error.InvalidMode;
    defer log.deinit();
    var store = try antfly.data.RaftApplyStore.init(a, .{ .root_dir = apply_path });
    defer store.deinit();
    var machine = sm.DataStateMachine{ .alloc = a, .applied_sink = sm.noopAppliedIndexSink(), .snapshot_builder = store.snapshotBuilder() };
    var sink = Sink{ .machine = .{ .machine = machine.stateMachine(), .cursor_ctx = &store, .read_cursor = cursor }, .fault = &fault };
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
    var control = Control{ .peer = &peer, .sink = &sink, .store = &store, .rng = .init(seed) };
    try out.writeAll("configured\n");
    try out.flush();
    while (try input.interface.takeDelimiter('\n')) |line| {
        control.command(line, out) catch |err| try out.print("error {s}\n", .{@errorName(err)});
        try out.flush();
    }
}
