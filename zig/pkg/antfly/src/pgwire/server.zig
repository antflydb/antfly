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
const Pool = @import("transaction_pool.zig").Pool;
const Budget = @import("budget.zig").Budget;

const linux_host = @import("builtin").os.tag == .linux;
const LinuxPolicy = @import("antfly_local_sources").system_catalog_domain.selinux_linux.LinuxPolicy;

/// The caller owns the policy and signing key until the server has drained.
/// Linux abstract Unix sockets disappear when the listener closes.
pub const SelinuxEndpoint = struct {
    address: std.Io.net.UnixAddress,
    policy: *LinuxPolicy,
    key: *const std.crypto.sign.Ed25519.KeyPair,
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
        waiting: u16,
        rejected: u64,
        timed_out: u64,

        pub fn writePrometheus(self: Stats, writer: *std.Io.Writer) !void {
            const append = @import("antfly_local_sources").common_prometheus.appendPromMetric;
            try append(writer, "antfly_pgwire_connection_limit", "gauge", "Maximum authenticated connections on this listener", self.max_connections);
            try append(writer, "antfly_pgwire_connected_clients", "gauge", "Authenticated clients on this listener", self.connected);
            try append(writer, "antfly_pgwire_transaction_capacity", "gauge", "Concurrent SQL transaction slots on this listener", self.capacity);
            try append(writer, "antfly_pgwire_transaction_slots_in_use", "gauge", "Slots held by explicit transactions or implicit query cycles", self.in_use);
            try append(writer, "antfly_pgwire_open_transactions", "gauge", "Open explicit transactions including idle and failed transactions", self.open_transactions);
            try append(writer, "antfly_pgwire_transaction_queue_capacity", "gauge", "Maximum clients waiting for a listener transaction slot", self.max_waiters);
            try append(writer, "antfly_pgwire_transaction_waiters", "gauge", "Clients queued for a listener transaction slot", self.waiting);
            try append(writer, "antfly_pgwire_transaction_rejections_total", "counter", "Requests rejected by the full transaction queue", self.rejected);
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
            .waiting = state.pool.waiting,
            .rejected = state.pool.rejected,
            .timed_out = state.pool.timed_out,
        };
    }

    pub fn deinit(self: *Server) void {
        const state = self.state orelse return;
        self.state = null;
        // Structured cancellation joins accept, watchdogs and every connection
        // before freeing callbacks, sockets or registry entries. No detached
        // thread, timed leak, or shared-state use-after-free during shutdown.
        state.tasks.cancel(state.config.io);
        state.listener.deinit(state.config.io);
        std.debug.assert(state.active.load(.acquire) == 0);
        std.debug.assert(state.sessions.count() == 0);
        state.sessions.deinit(state.alloc);
        state.alloc.destroy(state);
    }
};

const State = struct {
    alloc: std.mem.Allocator,
    config: Config,
    listener: std.Io.net.Server,
    pool: Pool,
    tasks: std.Io.Group = .init,
    active: std.atomic.Value(u32) = .init(0),
    mutex: std.Io.Mutex = .init,
    sessions: std.AutoHashMapUnmanaged(i32, *protocol.Session) = .empty,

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
            self.tasks.concurrent(io, serveConnection, .{ self, stream }) catch {
                _ = self.active.fetchSub(1, .release);
                stream.close(io);
            };
        }
    }

    fn register(raw: *anyopaque, session: *protocol.Session) !void {
        const self: *State = @ptrCast(@alignCast(raw));
        try self.mutex.lock(self.config.io);
        defer self.mutex.unlock(self.config.io);
        if (self.sessions.count() >= self.config.max_connections) return error.TooManyConnections;
        const pid = try self.availablePid();
        var secret_bytes: [4]u8 = undefined;
        try self.config.io.randomSecure(&secret_bytes);
        try self.sessions.put(self.alloc, pid, session);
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
    if (config.max_connections == 0 or config.max_transactions == 0 or config.transaction_wait_timeout_ms == 0 or config.limits.frame_bytes < 8 or
        config.limits.frame_bytes > std.math.maxInt(i32) or
        config.limits.parameters > std.math.maxInt(i16) or config.limits.columns > std.math.maxInt(i16) or
        config.limits.connection_bytes < config.limits.frame_bytes or
        config.limits.startup_timeout_ms == 0 or config.limits.idle_timeout_ms == 0 or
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
    self.* = .{ .alloc = alloc, .config = config, .listener = listener, .pool = .{
        .capacity = @min(config.max_connections, config.max_transactions),
        .max_waiters = config.max_transaction_waiters,
        .wait_timeout_ms = config.transaction_wait_timeout_ms,
    } };
    errdefer self.listener.deinit(config.io);
    try self.tasks.concurrent(config.io, State.acceptLoop, .{self});
    return .{ .state = self };
}

fn isLoopback(address: std.Io.net.IpAddress) bool {
    return switch (address) {
        .ip4 => |ip| ip.bytes[0] == 127,
        .ip6 => |ip| std.mem.eql(u8, &ip.bytes, &std.Io.net.Ip6Address.loopback(0).bytes),
    };
}

fn serveConnection(state: *State, stream: std.Io.net.Stream) void {
    const io = state.config.io;
    defer _ = state.active.fetchSub(1, .release);
    defer stream.close(io);
    var budget = Budget{ .child = state.alloc, .limit = state.config.limits.connection_bytes };
    var read_buffer: [8192]u8 = undefined;
    var write_buffer: [8192]u8 = undefined;
    var reader = stream.reader(io, &read_buffer);
    var writer = stream.writer(io, &write_buffer);
    var selinux_connection: ?LinuxPolicy.Connection = if (comptime linux_host) if (state.config.selinux_endpoint) |endpoint| .{
        .policy = endpoint.policy,
        .socket = stream.socket.handle,
        .key = endpoint.key,
    } else null else null;
    var session = protocol.Session{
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
        const renewable = if (session.identity) |identity| identity.renewable else false;
        var completion: @import("completion.zig").Completion = .{};
        session.completion_destination = &completion;
        session.deinit();
        defer completion.deinit(session.alloc);
        if (renewable and session.source.vtable.completion_safe != null) {
            const encoded = completion.encode(state.alloc) catch null;
            if (encoded) |bytes| {
                defer state.alloc.free(bytes);
                // Completion delivery has its own watchdog after execution
                // ownership has joined; a stalled reader cannot pin a slot.
                const Send = struct {
                    fn send(w: *std.Io.Writer, payload: []const u8) !void {
                        try w.writeByte('y');
                        try w.writeInt(u32, @intCast(payload.len + 4), .big);
                        try w.writeAll(payload);
                        try w.flush();
                    }
                    fn timeout(clock: std.Io) std.Io.Cancelable!void {
                        try clock.sleep(.fromSeconds(5), .awake);
                    }
                };
                const Delivered = union(enum) { write: anyerror!void, timeout: std.Io.Cancelable!void };
                var deliveries: [2]Delivered = undefined;
                var delivery = std.Io.Select(Delivered).init(io, &deliveries);
                defer delivery.cancelDiscard();
                delivery.concurrent(.write, Send.send, .{ &writer.interface, bytes }) catch {};
                delivery.concurrent(.timeout, Send.timeout, .{io}) catch {};
                _ = delivery.await() catch {};
            }
        }
    }

    session.setDeadline(session.limits.startup_timeout_ms);
    const Outcome = union(enum) { session: anyerror!void, deadline: std.Io.Cancelable!void };
    var outcomes: [2]Outcome = undefined;
    var select = std.Io.Select(Outcome).init(io, &outcomes);
    defer {
        // Also wake request-owned native checkpoints. A storage mutation job
        // may deliberately join uncancelably after durable admission instead
        // of abandoning its response/identity memory when a socket closes.
        session.cancel_requested.store(true, .release);
        select.cancelDiscard();
    }
    select.concurrent(.session, protocol.Session.run, .{&session}) catch return;
    select.concurrent(.deadline, watchDeadline, .{&session}) catch return;
    const outcome = select.await() catch return;
    switch (outcome) {
        .session => |result| result catch {},
        // Closing a timed-out connection communicates an uncertain outcome for
        // in-flight mutations; never fabricate a retry-safe backend error.
        .deadline => {},
    }
}

fn watchDeadline(session: *protocol.Session) std.Io.Cancelable!void {
    while (true) {
        // Reset before loading: a concurrent deadline update is either included
        // in this load or leaves the event set. A newly shortened statement
        // deadline must wake a watchdog waiting on the former idle deadline.
        session.deadline_changed.reset();
        const raw = session.deadline_ns.load(.acquire);
        const deadline = std.Io.Clock.Timestamp{ .clock = .awake, .raw = .{ .nanoseconds = raw } };
        session.deadline_changed.waitTimeout(session.io, .{ .deadline = deadline }) catch |err| switch (err) {
            error.Canceled => return error.Canceled,
            error.Timeout => {},
        };
        if (session.deadline_ns.load(.acquire) <= std.Io.Clock.awake.now(session.io).nanoseconds) return;
    }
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

test "pgwire shortening an idle deadline wakes its owner IO watchdog" {
    const io = std.testing.io;
    var session = protocol.Session{
        .alloc = std.testing.allocator,
        .io = io,
        .source = undefined,
        .reader = undefined,
        .writer = undefined,
    };
    session.setDeadline(60_000);
    const Outcome = union(enum) { watchdog: std.Io.Cancelable!void, guard: std.Io.Cancelable!void };
    var outcomes: [2]Outcome = undefined;
    var select = std.Io.Select(Outcome).init(io, &outcomes);
    defer select.cancelDiscard();
    try select.concurrent(.watchdog, watchDeadline, .{&session});
    // Observe that the watcher consumed the old deadline notification before
    // shortening it; otherwise the test could pass by starting after the update.
    var retries: usize = 0;
    while (session.deadline_changed.isSet() and retries < 3000) : (retries += 1)
        try io.sleep(.fromMilliseconds(1), .awake);
    try std.testing.expect(!session.deadline_changed.isSet());
    session.setDeadline(1);
    const guard = struct {
        fn wait(clock_io: std.Io) std.Io.Cancelable!void {
            try clock_io.sleep(.fromSeconds(10), .awake);
        }
    };
    try select.concurrent(.guard, guard.wait, .{io});
    const result = try select.await();
    try std.testing.expect(result == .watchdog);
    try result.watchdog;
}
