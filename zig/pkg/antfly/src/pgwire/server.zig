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

const std = @import("std");
const protocol = @import("protocol.zig");
const backend = @import("backend.zig");
const deadlines = @import("deadlines.zig");
const Pool = @import("transaction_pool.zig").Pool;
const completion_wire = @import("completion.zig");
const Shared = @import("budget.zig").Shared;
const Budget = @import("budget.zig").Budget;

const linux_host = @import("builtin").os.tag == .linux;
const LinuxPolicy = @import("antfly_local_sources").system_catalog_domain.selinux_linux.LinuxPolicy;

/// The caller owns the policy and signing key until the server has drained.
/// Linux abstract Unix sockets disappear when the listener closes.
pub const SelinuxEndpoint = struct {
    address: std.Io.net.UnixAddress,
    policy: *LinuxPolicy,
    key: *const std.crypto.sign.mldsa.MLDSA87.KeyPair,
};

pub const Config = struct {
    io: std.Io,
    backend: backend.Backend,
    bind_host: []const u8 = "127.0.0.1",
    bind_port: u16 = 5432,
    selinux_endpoint: ?SelinuxEndpoint = null,
    max_connections: u16 = 32,
    max_transactions: u16 = 8,
    max_transaction_waiters: u16 = 32,
    transaction_wait_timeout_ms: u32 = 5000,
    max_session_bytes: u32 = 256 << 20,
    max_retained_bytes: u32 = 128 << 20,
    limits: protocol.Limits = .{},
    // There is no built-in TLS termination yet. A remote bind must explicitly
    // acknowledge that TLS/authenticated private-network protection is supplied
    // by the deployment; never silently send passwords over a public socket.
    allow_insecure_non_loopback: bool = false,
};

pub const Server = struct {
    state: ?*State,

    pub fn address(self: Server) std.Io.net.IpAddress {
        return self.state.?.listener.socket.address;
    }

    pub const Stats = struct {
        max_connections: u16,
        connected: u32,
        capacity: u16,
        in_use: u16,
        open_transactions: u16,
        max_waiters: u16,
        principal_waiter_limit: u16 = 0,
        waiting: u16,
        rejected: u64,
        principal_rejected: u64 = 0,
        session_bytes: u64 = 0,
        session_limit_bytes: u64 = 0,
        retained_bytes: u64 = 0,
        retained_limit_bytes: u64 = 0,
        transaction_waits_total: u64 = 0,
        transaction_wait_nanoseconds_total: u64 = 0,
        expired_startup_total: u64 = 0,
        expired_execution_total: u64 = 0,
        expired_idle_total: u64 = 0,
        expired_idle_transaction_total: u64 = 0,
        timed_out: u64,

        pub fn writePrometheus(self: Stats, writer: *std.Io.Writer) !void {
            const append = @import("antfly_local_sources").common_prometheus.appendPromMetric;
            try append(writer, "antfly_pgwire_connection_limit", "gauge", "Maximum authenticated connections on this listener", self.max_connections);
            try append(writer, "antfly_pgwire_connected_clients", "gauge", "Authenticated clients on this listener", self.connected);
            try append(writer, "antfly_pgwire_transaction_capacity", "gauge", "Concurrent SQL transaction slots on this listener", self.capacity);
            try append(writer, "antfly_pgwire_transaction_slots_in_use", "gauge", "Slots held by explicit transactions or implicit query cycles", self.in_use);
            try append(writer, "antfly_pgwire_open_transactions", "gauge", "Open explicit transactions including idle and failed transactions", self.open_transactions);
            try append(writer, "antfly_pgwire_transaction_queue_capacity", "gauge", "Maximum clients waiting for a listener transaction slot", self.max_waiters);
            try append(writer, "antfly_pgwire_transaction_principal_queue_capacity", "gauge", "Maximum queued clients sharing one authenticated principal", self.principal_waiter_limit);
            try append(writer, "antfly_pgwire_transaction_waiters", "gauge", "Clients queued for a listener transaction slot", self.waiting);
            try append(writer, "antfly_pgwire_transaction_rejections_total", "counter", "Requests rejected by transaction queue admission", self.rejected);
            try append(writer, "antfly_pgwire_transaction_principal_rejections_total", "counter", "Requests rejected by the per-principal wait queue limit", self.principal_rejected);
            try append(writer, "antfly_pgwire_session_bytes", "gauge", "Charged session heap, session structures and socket buffer bytes", self.session_bytes);
            try append(writer, "antfly_pgwire_session_limit_bytes", "gauge", "Maximum session bytes including reserved cleanup capacity", self.session_limit_bytes);
            try append(writer, "antfly_pgwire_retained_bytes", "gauge", "Charged prepared statement, portal and cursor bytes", self.retained_bytes);
            try append(writer, "antfly_pgwire_retained_limit_bytes", "gauge", "Maximum retained state bytes", self.retained_limit_bytes);
            try append(writer, "antfly_pgwire_transaction_waits_total", "counter", "Completed transaction queue waits", self.transaction_waits_total);
            try append(writer, "antfly_pgwire_transaction_wait_nanoseconds_total", "counter", "Total residence time of completed transaction queue waits", self.transaction_wait_nanoseconds_total);
            try append(writer, "antfly_pgwire_expired_startup_total", "counter", "Connections that exceeded the startup watchdog", self.expired_startup_total);
            try append(writer, "antfly_pgwire_expired_execution_total", "counter", "Connections that exceeded the execution watchdog", self.expired_execution_total);
            try append(writer, "antfly_pgwire_expired_idle_total", "counter", "Connections that exceeded the idle watchdog", self.expired_idle_total);
            try append(writer, "antfly_pgwire_expired_idle_transaction_total", "counter", "Connections that exceeded the idle transaction watchdog", self.expired_idle_transaction_total);
            try append(writer, "antfly_pgwire_transaction_wait_timeouts_total", "counter", "Requests that exceeded the transaction wait deadline", self.timed_out);
        }
    };

    pub fn stats(self: Server) Stats {
        const state = self.state.?;
        const io = state.config.io;
        state.mutex.lockUncancelable(io);
        defer state.mutex.unlock(io);
        state.pool.mutex.lockUncancelable(io);
        defer state.pool.mutex.unlock(io);
        return .{
            .max_connections = state.config.max_connections,
            .connected = state.sessions.count(),
            .capacity = state.pool.capacity,
            .in_use = state.pool.used,
            .open_transactions = state.pool.open_transactions,
            .max_waiters = state.pool.max_waiters,
            .principal_waiter_limit = state.pool.max_waiters_per_principal orelse state.pool.max_waiters,
            .waiting = state.pool.waiting,
            .rejected = state.pool.rejected,
            .principal_rejected = state.pool.principal_rejected,
            .session_bytes = state.memory.used.load(.monotonic) - state.reserved_control + state.memory.control_used.load(.monotonic),
            .session_limit_bytes = state.config.max_session_bytes,
            .retained_bytes = state.retained.used.load(.monotonic),
            .retained_limit_bytes = state.retained.limit,
            .transaction_waits_total = state.pool.waits,
            .transaction_wait_nanoseconds_total = state.pool.wait_ns,
            .expired_startup_total = state.deadlines.expiries.getPtr(.startup).load(.monotonic),
            .expired_execution_total = state.deadlines.expiries.getPtr(.execution).load(.monotonic),
            .expired_idle_total = state.deadlines.expiries.getPtr(.idle).load(.monotonic),
            .expired_idle_transaction_total = state.deadlines.expiries.getPtr(.idle_transaction).load(.monotonic),
            .timed_out = state.pool.timed_out,
        };
    }

    /// Called by the lifecycle owner while native execution is still available.
    /// The regular deinit path joins any owners left when the deadline expires.
    pub fn drain(self: *Server, grace_ms: u64) void {
        const state = self.state orelse return;
        const io = state.config.io;
        const deadline = std.Io.Clock.Timestamp.now(io, .awake).addDuration(.{ .clock = .awake, .raw = .fromMilliseconds(@intCast(grace_ms)) });
        state.stopAccept();
        state.mutex.lockUncancelable(io);
        state.pool.beginDrain(io);
        var sessions = state.sessions.valueIterator();
        while (sessions.next()) |session| session.*.requestDrain();
        state.draining = true;
        // The cleanup reserve lives through receipt delivery. A half-finished
        // login has no reserve and cannot delay a planned shutdown.
        const has_sessions = state.reserved_control != 0;
        state.mutex.unlock(io);
        if (has_sessions) state.empty.waitTimeout(io, .{ .deadline = deadline }) catch {};
    }

    pub fn deinit(self: *Server) void {
        const state = self.state orelse return;
        self.state = null;
        // Structured cancellation joins accept, the timer and every connection
        // before freeing callbacks, sockets or registry entries. No detached
        // thread, timed leak, or shared-state use-after-free during shutdown.
        state.stopAccept();
        state.tasks.cancel(state.config.io);
        std.debug.assert(state.active.load(.acquire) == 0);
        std.debug.assert(state.cancel_probes.load(.acquire) == 0);
        std.debug.assert(state.sessions.count() == 0);
        std.debug.assert(state.memory.used.load(.monotonic) == 0 and state.memory.control_used.load(.monotonic) == 0);
        std.debug.assert(state.retained.used.load(.monotonic) == 0);
        state.sessions.deinit(state.alloc);
        state.alloc.destroy(state);
    }
};

const io_buffer_bytes = 8192;
const fixed_session_bytes = @sizeOf(protocol.Session) + 2 * io_buffer_bytes;

const State = struct {
    alloc: std.mem.Allocator,
    config: Config,
    listener: std.Io.net.Server,
    pool: Pool,
    memory: Shared,
    retained: Shared,
    control_bytes: usize,
    reserved_control: usize = 0,
    cancel_probes: std.atomic.Value(u32) = .init(0),
    idle_cleanup: std.Io.Semaphore,
    deadlines: deadlines.Queue = .{},
    tasks: std.Io.Group = .init,
    accept: std.Io.Group = .init,
    accepting: bool = true,
    draining: bool = false,
    empty: std.Io.Event = .unset,
    active: std.atomic.Value(u32) = .init(0),
    mutex: std.Io.Mutex = .init,
    sessions: std.AutoHashMapUnmanaged(i32, *protocol.Session) = .empty,

    fn stopAccept(self: *State) void {
        if (!self.accepting) return;
        self.accept.cancel(self.config.io);
        self.listener.deinit(self.config.io);
        self.accepting = false;
    }

    fn acceptLoop(self: *State) void {
        const io = self.config.io;
        while (true) {
            const stream = self.listener.accept(io) catch |err| switch (err) {
                error.Canceled, error.SocketNotListening => return,
                // A peer disappearing during accept or temporary descriptor/
                // socket pressure must not permanently kill the listener.
                else => {
                    io.sleep(.fromMilliseconds(100), .awake) catch return;
                    continue;
                },
            };
            // A few short-lived handshake slots remain available for separate
            // CancelRequest connections when all authenticated slots are busy.
            if (self.active.fetchAdd(1, .acq_rel) >= @as(u32, self.config.max_connections) + 4) {
                _ = self.active.fetchSub(1, .release);
                stream.close(io);
                continue;
            }
            if (self.memory.reserve(fixed_session_bytes)) {
                self.tasks.concurrent(io, serveConnection, .{ self, stream }) catch {
                    self.memory.release(fixed_session_bytes);
                    _ = self.active.fetchSub(1, .release);
                    stream.close(io);
                };
            } else if (self.cancel_probes.fetchAdd(1, .acq_rel) < 4) {
                self.tasks.concurrent(io, serveCancelProbe, .{ self, stream }) catch {
                    _ = self.cancel_probes.fetchSub(1, .release);
                    _ = self.active.fetchSub(1, .release);
                    stream.close(io);
                };
            } else {
                _ = self.cancel_probes.fetchSub(1, .release);
                _ = self.active.fetchSub(1, .release);
                stream.close(io);
            }
        }
    }

    fn register(raw: *anyopaque, session: *protocol.Session) !void {
        const self: *State = @ptrCast(@alignCast(raw));
        try self.mutex.lock(self.config.io);
        defer self.mutex.unlock(self.config.io);
        if (self.draining) return error.AdminShutdown;
        if (self.sessions.count() >= self.config.max_connections) return error.TooManyConnections;
        // Every admitted client must be able to make progress on cleanup,
        // even when a large configured connection limit is sparsely occupied.
        if (!self.memory.reserve(self.control_bytes)) return error.OutOfMemory;
        errdefer self.memory.release(self.control_bytes);
        const pid = try self.availablePid();
        var secret_bytes: [4]u8 = undefined;
        try self.config.io.randomSecure(&secret_bytes);
        try self.sessions.put(self.alloc, pid, session);
        self.reserved_control += self.control_bytes;
        session.connection_budget.?.control_limit = self.control_bytes;
        session.backend_pid = pid;
        session.cancel_key = std.mem.readInt(i32, &secret_bytes, .big);
    }
    fn availablePid(self: *State) !i32 {
        for (0..128) |_| {
            var bytes: [4]u8 = undefined;
            try self.config.io.randomSecure(&bytes);
            const pid: i32 = @intCast(1 + std.mem.readInt(u32, &bytes, .big) % std.math.maxInt(i32));
            if (!self.sessions.contains(pid)) return pid;
        }
        return error.TooManyConnections;
    }
    fn rekey(raw: *anyopaque, session: *protocol.Session) !void {
        const self: *State = @ptrCast(@alignCast(raw));
        try self.mutex.lock(self.config.io);
        defer self.mutex.unlock(self.config.io);
        if (self.sessions.get(session.backend_pid) != session) return error.ProtocolViolation;
        const next = try self.availablePid();
        try self.sessions.put(self.alloc, next, session);
        _ = self.sessions.remove(session.backend_pid);
        session.backend_pid = next;
    }

    fn unregister(raw: *anyopaque, session: *protocol.Session) void {
        if (session.backend_pid == 0) return;
        const self: *State = @ptrCast(@alignCast(raw));
        self.mutex.lockUncancelable(self.config.io);
        defer self.mutex.unlock(self.config.io);
        _ = self.sessions.remove(session.backend_pid);
        session.backend_pid = 0;
    }

    fn cancel(raw: *anyopaque, pid: i32, secret: i32) void {
        const self: *State = @ptrCast(@alignCast(raw));
        self.mutex.lock(self.config.io) catch return;
        defer self.mutex.unlock(self.config.io);
        const session = self.sessions.get(pid) orelse return;
        if (session.cancel_key != secret) return;
        if (session.executing.load(.acquire)) {
            session.cancel_requested.store(true, .release);
            self.pool.interrupt(self.config.io, &session.slot);
        }
    }
};

pub fn start(alloc: std.mem.Allocator, config: Config) !Server {
    const control_bytes = @min(64 << 10, config.limits.connection_bytes / 8);
    if (config.max_session_bytes <= fixed_session_bytes + control_bytes or config.max_retained_bytes == 0 or config.max_connections == 0 or config.max_transactions == 0 or config.transaction_wait_timeout_ms == 0 or config.limits.frame_bytes < 8 or
        config.limits.frame_bytes > std.math.maxInt(i32) or
        config.limits.parameters > std.math.maxInt(i16) or config.limits.columns > std.math.maxInt(i16) or
        config.limits.connection_bytes < config.limits.frame_bytes or
        config.limits.startup_timeout_ms == 0 or config.limits.idle_timeout_ms == 0 or config.limits.idle_transaction_timeout_ms == 0 or
        config.limits.statement_timeout_ms == 0 or config.limits.result_rows == 0)
        return error.InvalidPgwireConfig;
    const self = try alloc.create(State);
    errdefer alloc.destroy(self);
    const listener = if (config.selinux_endpoint) |endpoint| unix: {
        if (comptime !linux_host) return error.SelinuxUnavailable;
        if (endpoint.address.path.len < 2 or !endpoint.address.isAbstract()) return error.InvalidPgwireConfig;
        _ = try endpoint.policy.currentPolicy();
        break :unix try endpoint.address.listen(config.io, .{});
    } else tcp: {
        const address = try std.Io.net.IpAddress.resolve(config.io, config.bind_host, config.bind_port);
        if (!config.allow_insecure_non_loopback and !isLoopback(address)) return error.PgwireRequiresProtectedTransport;
        break :tcp try address.listen(config.io, .{ .reuse_address = true });
    };
    const capacity = @min(config.max_connections, config.max_transactions);
    self.* = .{
        .alloc = alloc,
        .config = config,
        .listener = listener,
        .memory = .{ .limit = config.max_session_bytes },
        .retained = .{ .limit = @min(config.max_retained_bytes, config.max_session_bytes) },
        .control_bytes = control_bytes,
        .pool = .{
            .capacity = capacity,
            .max_waiters = config.max_transaction_waiters,
            // Bound the scan under the admission mutex to 32 waiters.
            .max_waiters_per_principal = switch (config.max_transaction_waiters) {
                8...32 => config.max_transaction_waiters - 2,
                else => null,
            },
            .wait_timeout_ms = config.transaction_wait_timeout_ms,
        },
        .idle_cleanup = .{ .permits = capacity },
    };
    errdefer self.listener.deinit(config.io);
    try self.tasks.concurrent(config.io, deadlines.Queue.run, .{ &self.deadlines, config.io });
    errdefer self.tasks.cancel(config.io);
    try self.accept.concurrent(config.io, State.acceptLoop, .{self});
    return .{ .state = self };
}

fn isLoopback(address: std.Io.net.IpAddress) bool {
    return switch (address) {
        .ip4 => |ip| ip.bytes[0] == 127,
        .ip6 => |ip| std.mem.eql(u8, &ip.bytes, &std.Io.net.Ip6Address.loopback(0).bytes),
    };
}

// At memory saturation, up to four small startup readers can still route a
// CancelRequest. They cannot authenticate, allocate frame bodies or run SQL.
fn serveCancelProbe(state: *State, stream: std.Io.net.Stream) void {
    const io = state.config.io;
    defer _ = state.active.fetchSub(1, .release);
    defer _ = state.cancel_probes.fetchSub(1, .release);
    defer stream.close(io);
    var timer = deadlines.Timer{ .queue = &state.deadlines };
    const now: i64 = @intCast(std.Io.Clock.awake.now(io).nanoseconds);
    timer.arm(io, now +| @as(i64, state.config.limits.startup_timeout_ms) * std.time.ns_per_ms, .startup);
    defer timer.remove(io);
    var task = io.concurrent(readCancelProbe, .{ state, stream, &timer.finished }) catch return;
    defer _ = task.cancel(io) catch {};
    timer.finished.wait(io) catch {};
}

fn readCancelProbe(state: *State, stream: std.Io.net.Stream, done: *std.Io.Event) !void {
    const io = state.config.io;
    defer done.set(io);
    var input: [64]u8 = undefined;
    var output: [128]u8 = undefined;
    var reader = stream.reader(io, &input);
    var writer = stream.writer(io, &output);
    const limit = state.config.limits.frame_bytes;
    switch (try protocol.readStartupHeader(&reader.interface, &writer.interface, limit)) {
        .cancel => |cancel| State.cancel(state, cancel.pid, cancel.key),
        .login => |length| {
            try reader.interface.discardAll(length);
            try protocol.writeErrorResponse(&writer.interface, limit, "53200", "pgwire listener memory exhausted");
            try writer.interface.flush();
        },
    }
}

fn serveConnection(state: *State, stream: std.Io.net.Stream) void {
    const io = state.config.io;
    defer _ = state.active.fetchSub(1, .release);
    defer stream.close(io);
    defer state.memory.release(fixed_session_bytes);
    var budget = Budget{ .child = state.alloc, .limit = state.config.limits.connection_bytes, .shared = &state.memory };
    defer if (budget.control_limit != 0) {
        state.mutex.lockUncancelable(io);
        defer state.mutex.unlock(io);
        std.debug.assert(budget.used == 0 and budget.control_used == 0);
        state.reserved_control -= budget.control_limit;
        state.memory.release(budget.control_limit);
        if (state.draining and state.reserved_control == 0) state.empty.set(io);
    };
    var retained = Budget{ .child = budget.allocator(), .limit = state.retained.limit, .shared = &state.retained };
    var read_buffer: [io_buffer_bytes]u8 = undefined;
    var write_buffer: [io_buffer_bytes]u8 = undefined;
    var reader = stream.reader(io, &read_buffer);
    var writer = stream.writer(io, &write_buffer);
    var selinux_connection: ?LinuxPolicy.Connection = if (comptime linux_host) if (state.config.selinux_endpoint) |endpoint| .{
        .policy = endpoint.policy,
        .socket = stream.socket.handle,
        .key = endpoint.key,
    } else null else null;
    var timer = deadlines.Timer{ .queue = &state.deadlines };
    var session = protocol.Session{
        .stream = stream,
        .timer = &timer,
        .retained_allocator = retained.allocator(),
        .connection_budget = &budget,
        .alloc = budget.allocator(),
        .io = io,
        .source = state.config.backend,
        .pool = &state.pool,
        .selinux_ingress = if (selinux_connection) |*connection| connection.ingress() else null,
        .reader = &reader.interface,
        .writer = &writer.interface,
        .limits = state.config.limits,
        .hooks = .{ .context = state, .register = State.register, .rekey = State.rekey, .unregister = State.unregister, .cancel = State.cancel },
    };
    // A gateway must never infer completion from EOF, timeout or cancellation.
    // Emit the private receipt only after structured cancellation has joined
    // every execution owner and teardown has released transaction/portal state.
    defer {
        budget.control.store(true, .release);
        const renewable = if (session.identity) |identity| identity.renewable else false;
        var completion: @import("completion.zig").Completion = .{};
        session.completion_destination = &completion;
        // Disconnecting a previously active SQL session can issue durable
        // catalog writes even between transactions. Bound that work when a
        // whole application pool closes together. Slot owners already count
        // against transaction capacity and must be able to roll back promptly.
        {
            const idle_cleanup = session.identity != null and !session.slot.held;
            if (idle_cleanup) state.idle_cleanup.waitUncancelable(io);
            defer if (idle_cleanup) state.idle_cleanup.post(io);
            session.deinit();
        }
        defer completion.deinit(session.alloc);
        if (renewable and session.source.vtable.completion_safe != null) {
            // The receipt already owns its data. Stream it under the delivery
            // watchdog even when the listener has no remaining heap credit.
            deliverCompletion(io, &writer.interface, completion.receipt()) catch {};
        }
    }

    session.armDeadline(session.limits.startup_timeout_ms, .startup);
    defer timer.remove(io);
    var protocol_done = std.atomic.Value(bool).init(false);
    var protocol_task = io.concurrent(runProtocol, .{ &session, &timer.finished, &protocol_done }) catch return;
    defer {
        if (!protocol_done.load(.acquire)) {
            // A backend can consume task cancellation and return a SQL error.
            // Interrupt the transport too, so another read or write cannot
            // strand a timed-out connection or a listener that is stopping.
            timer.finished.set(io);
            session.cancel_requested.store(true, .release);
            const protection = io.swapCancelProtection(.blocked);
            stream.shutdown(io, .both) catch {};
            _ = io.swapCancelProtection(protection);
        }
        protocol_task.cancel(io);
    }
    timer.finished.wait(io) catch return;
}

fn runProtocol(session: *protocol.Session, finished: *std.Io.Event, done: *std.atomic.Value(bool)) void {
    defer finished.set(session.io);
    defer done.store(true, .release);
    session.run() catch {};
}

fn writeCompletion(io: std.Io, writer: *std.Io.Writer, receipt: completion_wire.Receipt, done: *std.Io.Event) !void {
    defer done.set(io);
    var size = std.Io.Writer.Discarding.init(&.{});
    try std.json.Stringify.value(receipt, .{}, &size.writer);
    const length = std.math.cast(u32, size.fullCount()) orelse return error.ReceiptTooLarge;
    const frame_length = try std.math.add(u32, length, 4);
    try writer.writeByte('y');
    try writer.writeInt(u32, frame_length, .big);
    try std.json.Stringify.value(receipt, .{}, writer);
    try writer.flush();
}

fn deliverCompletion(io: std.Io, writer: *std.Io.Writer, receipt: completion_wire.Receipt) !void {
    const deadline = std.Io.Clock.Timestamp.now(io, .awake).addDuration(.{ .clock = .awake, .raw = .fromSeconds(5) });
    var done: std.Io.Event = .unset;
    var write = try io.concurrent(writeCompletion, .{ io, writer, receipt, &done });
    defer _ = write.cancel(io) catch {};
    while (!done.isSet()) {
        done.waitTimeout(io, .{ .deadline = deadline }) catch |err| switch (err) {
            error.Canceled => return err,
            error.Timeout => if (std.Io.Clock.awake.now(io).nanoseconds >= deadline.raw.nanoseconds) return err,
        };
    }
    try write.await(io);
}

test "pgwire completion delivery needs only one worker and fails promptly at capacity" {
    var threaded = std.Io.Threaded.init(std.testing.allocator, .{ .concurrent_limit = .limited(1) });
    defer threaded.deinit();
    const io = threaded.io();
    const ddl = try std.testing.allocator.alloc(u8, 70 << 10);
    defer std.testing.allocator.free(ddl);
    @memset(ddl, '"'); // Escaping doubles the payload, beyond a full cleanup reserve.
    const storage = try std.testing.allocator.alloc(u8, 2 * ddl.len + 512);
    defer std.testing.allocator.free(storage);
    var writer = std.Io.Writer.fixed(storage);
    const receipt = completion_wire.Receipt{ .outcomes = &.{.{ .ddl_receipt_json = ddl }} };
    try deliverCompletion(io, &writer, receipt);
    const expected = try std.json.Stringify.valueAlloc(std.testing.allocator, receipt, .{});
    defer std.testing.allocator.free(expected);
    var frame = std.Io.Reader.fixed(writer.buffered());
    try std.testing.expectEqual(@as(u8, 'y'), try frame.takeByte());
    try std.testing.expectEqual(expected.len + 4, try frame.takeInt(u32, .big));
    try std.testing.expectEqualSlices(u8, expected, try frame.take(expected.len));

    var hold: std.Io.Event = .unset;
    var worker = try io.concurrent(std.Io.Event.wait, .{ &hold, io });
    defer _ = worker.cancel(io) catch {};
    try std.testing.expectError(error.ConcurrencyUnavailable, deliverCompletion(io, &writer, receipt));
}

test "pgwire remote plaintext binding fails closed" {
    try std.testing.expect(isLoopback(.{ .ip4 = .loopback(5432) }));
    try std.testing.expect(isLoopback(.{ .ip6 = .loopback(5432) }));
    try std.testing.expect(!isLoopback(.{ .ip4 = .{ .bytes = .{ 0, 0, 0, 0 }, .port = 5432 } }));
    try std.testing.expectError(error.PgwireRequiresProtectedTransport, start(std.testing.allocator, .{
        .io = std.testing.io,
        .backend = undefined,
        .bind_host = "0.0.0.0",
        .bind_port = 0,
    }));
}

test "pgwire listener owner joins idle accept and releases its bound port" {
    var listener = try start(std.testing.allocator, .{
        .io = std.testing.io,
        .backend = undefined,
        .bind_port = 0,
    });
    const address = listener.address();
    listener.deinit();
    listener.deinit();
    var rebound = try address.listen(std.testing.io, .{ .reuse_address = true });
    rebound.deinit(std.testing.io);
}
