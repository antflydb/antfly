//! Cross-Platform Socket Abstraction for httpx.zig
//!
//! Pure-Zig networking via std.Io (no libc dependency):
//!
//! - TCP client and server socket operations via std.Io.net
//! - UDP datagram sockets
//! - Backend-neutral logical read and write timeouts
//! - Optional native socket tuning
//! - Io.Reader/Io.Writer adapters for TLS integration

const std = @import("std");
const posix = std.posix;
const Io = std.Io;
const net = Io.net;
const Allocator = std.mem.Allocator;
const builtin = @import("builtin");
const common = @import("../util/common.zig");

const is_windows = builtin.os.tag == .windows;

const WindowsSocket = if (is_windows) struct {
    extern "ws2_32" fn setsockopt(
        socket: net.Socket.Handle,
        level: c_int,
        option_name: c_int,
        option_value: [*]const u8,
        option_len: c_int,
    ) callconv(.winapi) c_int;
    extern "ws2_32" fn WSAGetLastError() callconv(.winapi) c_int;
} else struct {};

/// Network address type (std.Io.net.IpAddress).
pub const Address = net.IpAddress;

/// Optional policy applied to every resolved address immediately before
/// connecting. The borrowed context lets callers enforce deployment-specific
/// network policy (for example configured NAT64 prefixes) without global state.
pub const AddressFilter = struct {
    context: ?*const anyopaque = null,
    acceptsFn: *const fn (?*const anyopaque, Address) bool,

    pub fn accepts(self: AddressFilter, address: Address) bool {
        return self.acceptsFn(self.context, address);
    }
};

const HostName = net.HostName;

/// Resolves a host string to an address, trying IP literal parsing first
/// and falling back to DNS lookup.
pub fn resolveAddress(io: Io, host: []const u8, port: u16) !Address {
    return resolveAddressFiltered(io, host, port, null);
}

/// Resolves a host and returns the first address accepted by `filter`.
/// Literal and DNS results pass through the same policy so callers can pin
/// SSRF checks to the address that is actually connected.
pub fn resolveAddressFiltered(io: Io, host: []const u8, port: u16, filter: ?AddressFilter) !Address {
    if (Address.resolve(io, host, port)) |addr| {
        if (filter) |policy| {
            if (!policy.accepts(addr)) return error.AddressRejected;
        }
        return addr;
    } else |_| {}

    const host_name = try HostName.init(host);
    var canonical_name_buffer: [HostName.max_len]u8 = undefined;
    var lookup_buffer: [32]HostName.LookupResult = undefined;
    var lookup_queue: Io.Queue(HostName.LookupResult) = .init(&lookup_buffer);
    try HostName.lookup(host_name, io, &lookup_queue, .{
        .port = port,
        .canonical_name_buffer = &canonical_name_buffer,
    });
    var saw_address = false;
    while (true) {
        const result = lookup_queue.getOne(io) catch |err| switch (err) {
            error.Closed => break,
            else => return err,
        };
        switch (result) {
            .address => |address| {
                saw_address = true;
                if (filter) |policy| {
                    if (!policy.accepts(address)) continue;
                }
                return address;
            },
            .canonical_name => {},
        }
    }
    if (saw_address) return error.AddressRejected;
    return error.UnknownHostName;
}

test "resolveAddressFiltered applies policy to literal and DNS results" {
    const Policy = struct {
        fn rejectLoopback(_: ?*const anyopaque, address: Address) bool {
            return switch (address) {
                .ip4 => |ip4| ip4.bytes[0] != 127,
                .ip6 => true,
            };
        }

        fn rejectAll(_: ?*const anyopaque, _: Address) bool {
            return false;
        }
    };

    try std.testing.expectError(
        error.AddressRejected,
        resolveAddressFiltered(std.testing.io, "127.0.0.1", 80, .{ .acceptsFn = Policy.rejectLoopback }),
    );
    const accepted = try resolveAddressFiltered(std.testing.io, "8.8.8.8", 53, .{ .acceptsFn = Policy.rejectLoopback });
    try std.testing.expectEqual(@as(u8, 8), accepted.ip4.bytes[0]);
    try std.testing.expectError(
        error.AddressRejected,
        resolveAddressFiltered(std.testing.io, "localhost", 80, .{ .acceptsFn = Policy.rejectAll }),
    );
}

fn firstNonEmptyBuffer(bufs: [][]u8) ?struct { index: usize, buf: []u8 } {
    for (bufs, 0..) |buf, i| {
        if (buf.len != 0) return .{ .index = i, .buf = buf };
    }
    return null;
}

fn readVecOnce(reader: *Io.Reader, buf: []u8) Io.Reader.Error!usize {
    var iov = [_][]u8{buf};
    return reader.readVec(&iov);
}

fn readAtLeastOne(reader: *Io.Reader, buf: []u8) Io.Reader.Error!usize {
    while (true) {
        const n = try readVecOnce(reader, buf);
        if (n != 0) return n;
    }
}

/// True only for handles owned by Zig's host-network Threaded backend. This
/// identity check keeps raw socket options away from deterministic/custom Io
/// implementations whose handles are virtual rather than OS descriptors.
fn isThreadedNetworkIo(io: Io) bool {
    if (comptime builtin.os.tag == .wasi or builtin.os.tag == .freestanding) return false;
    return io.vtable.netListenIp == Io.Threaded.global_single_threaded.io().vtable.netListenIp;
}

/// TCP socket abstraction backed by std.Io.net.
pub const Socket = struct {
    handle: net.Socket.Handle,
    io: Io,
    recv_timeout_ms: ?u64 = null,
    send_timeout_ms: ?u64 = null,
    native_timeouts: bool = false,
    request_deadline_ms: ?i64 = null,
    request_cancel_cb: ?*const fn (context: ?*anyopaque) bool = null,
    request_cancel_ctx: ?*anyopaque = null,

    const Self = @This();

    pub const AcceptResult = struct {
        socket: Socket,
        addr: Address,
    };

    /// Connects to the given address and returns a connected TCP socket.
    pub fn connect(addr: Address, io: Io) !Self {
        // A cancelled POSIX connect may complete before EINTR is observed.
        // Threaded retries connect and treats the legitimate ISCONN completion
        // as a programmer panic. Poll a nonblocking native connect instead;
        // custom/virtual backends keep their own network and cancellation ABI.
        if (comptime !is_windows and builtin.os.tag != .wasi and builtin.os.tag != .freestanding) {
            if (isThreadedNetworkIo(io) and io.vtable.netConnectIp == Io.Threaded.global_single_threaded.io().vtable.netConnectIp) return connectPosix(addr, io);
        }
        const stream = try addr.connect(io, .{ .mode = .stream });
        return .{
            .handle = stream.socket.handle,
            .io = io,
            .native_timeouts = isThreadedNetworkIo(io),
        };
    }

    /// Resolves a host and tries each concrete address in resolver order.
    ///
    /// This intentionally does not use `HostName.connect`: Zig 0.16 can race
    /// cancellation of the losing happy-eyeballs task against completion of
    /// its nested DNS future. Resolving first also preserves IPv6-to-IPv4
    /// fallback when only one family is listening.
    pub const HostConnectResult = struct {
        socket: Socket,
        address: Address,
    };

    pub fn connectHostResolved(host: []const u8, port: u16, io: Io) !HostConnectResult {
        if (Address.resolve(io, host, port)) |addr| {
            return .{ .socket = try connect(addr, io), .address = addr };
        } else |_| {}

        const host_name = try HostName.init(host);
        var canonical_name_buffer: [HostName.max_len]u8 = undefined;
        var lookup_buffer: [32]HostName.LookupResult = undefined;
        var lookup_queue: Io.Queue(HostName.LookupResult) = .init(&lookup_buffer);
        try HostName.lookup(host_name, io, &lookup_queue, .{
            .port = port,
            .canonical_name_buffer = &canonical_name_buffer,
        });

        var last_connect_error: ?anyerror = null;
        while (true) {
            const result = lookup_queue.getOne(io) catch |err| switch (err) {
                error.Closed => break,
                else => return err,
            };
            switch (result) {
                .address => |address| {
                    const socket = connect(address, io) catch |err| {
                        last_connect_error = err;
                        continue;
                    };
                    return .{ .socket = socket, .address = address };
                },
                .canonical_name => {},
            }
        }
        if (last_connect_error) |err| return err;
        return error.UnknownHostName;
    }

    pub fn connectHost(host: []const u8, port: u16, io: Io) !Self {
        return (try connectHostResolved(host, port, io)).socket;
    }

    /// Creates a socket from a raw handle (e.g. from accept).
    pub fn fromHandle(handle: net.Socket.Handle, io: Io) Self {
        return .{
            .handle = handle,
            .io = io,
            .native_timeouts = isThreadedNetworkIo(io),
        };
    }

    /// Closes the socket.
    pub fn close(self: *Self) void {
        const socket: net.Socket = .{ .handle = self.handle, .address = undefined };
        self.io.vtable.netClose(self.io.userdata, (&socket)[0..1]);
    }

    /// Shuts down reads and writes without releasing the handle. This is used
    /// to wake a blocking connection fiber before its owner performs close.
    pub fn shutdown(self: *Self) void {
        self.io.vtable.netShutdown(self.io.userdata, self.handle, .both) catch {};
    }

    /// Wake an abandoned HTTP/1 request without first sending an orderly FIN.
    /// Its owner still closes the descriptor after the request task unwinds;
    /// zero linger makes that close a reset the peer can observe as cancellation.
    pub fn abortRequest(self: *Self) void {
        // Cleanup must still wake the owner when its parent task is cancelled.
        const protection = self.io.swapCancelProtection(.blocked);
        defer _ = self.io.swapCancelProtection(protection);
        if (isThreadedNetworkIo(self.io)) {
            const Linger = if (is_windows) std.os.windows.ws2_32.linger else posix.linger;
            const linger = Linger{ .onoff = 1, .linger = 0 };
            setSocketOption(self.handle, posix.SOL.SOCKET, posix.SO.LINGER, std.mem.asBytes(&linger)) catch {
                self.shutdown();
                return;
            };
            self.io.vtable.netShutdown(self.io.userdata, self.handle, .recv) catch {};
        } else {
            // Custom Io handles are not necessarily native descriptors.
            self.shutdown();
        }
    }

    /// Half-closes the write side while keeping the read side available for a
    /// response. The operation stays on the supplied std.Io backend so virtual
    /// transports can preserve stream ordering between queued bytes and FIN.
    pub fn shutdownWrite(self: *Self) !void {
        try self.io.vtable.netShutdown(self.io.userdata, self.handle, .send);
    }

    /// Sends data, returning the number of bytes written.
    pub fn send(self: *Self, data: []const u8) !usize {
        const operation_deadline_ms = self.socketOperationDeadline(.send);
        while (true) {
            try self.checkRequestCancellation();
            const wait = try self.operationWait(operation_deadline_ms);
            // Abortive cancellation shuts down reads without sending FIN.
            // A blocked native send must also wake to observe cancellation;
            // unlike reads, writes can safely retry after a polling timeout.
            const poll_cancellation = self.native_timeouts and !is_windows and self.request_cancel_cb != null;
            const timeout_ms = if (poll_cancellation)
                @min(wait.timeout_ms orelse 25, 25)
            else
                wait.timeout_ms;
            const sent = self.netWriteWithTimeout(data, timeout_ms) catch |err| {
                if (err == error.Canceled) self.io.recancel();
                try self.checkRequestCancellation();
                if (err == error.Timeout or err == error.WouldBlock) {
                    try self.checkRequestDeadline();
                    if (poll_cancellation) {
                        _ = try self.operationWait(operation_deadline_ms);
                        continue;
                    }
                    return error.Timeout;
                }
                return error.SendFailed;
            };
            try self.checkRequestDeadline();
            return sent;
        }
    }

    /// Zig 0.16's Threaded.netWrite treats EAGAIN as an internal errno bug,
    /// but a blocking socket with SO_SNDTIMEO legitimately returns EAGAIN
    /// under backpressure. httpx installs that timeout to enforce request
    /// deadlines and cancellation polling, so POSIX writes must translate the
    /// kernel result here instead of crossing the std.Io adapter.
    fn sendPosixOnce(fd: net.Socket.Handle, data: []const u8) !usize {
        if (data.len == 0) return 0;
        var iov = posix.iovec_const{
            .base = data.ptr,
            .len = data.len,
        };
        var msg: posix.msghdr_const = .{
            .name = null,
            .namelen = 0,
            .iov = @ptrCast(&iov),
            .iovlen = 1,
            .control = null,
            .controllen = 0,
            .flags = 0,
        };
        while (true) {
            const rc = posix.system.sendmsg(fd, &msg, posix.MSG.NOSIGNAL);
            switch (posix.errno(rc)) {
                .SUCCESS => return @intCast(rc),
                .INTR => continue,
                .AGAIN => return error.WouldBlock,
                .CONNRESET => return error.ConnectionResetByPeer,
                .PIPE, .NOTCONN => return error.SocketUnconnected,
                .NOBUFS, .NOMEM => return error.SystemResources,
                else => |err| return posix.unexpectedErrno(err),
            }
        }
    }

    /// Sends all data, blocking until complete.
    pub fn sendAll(self: *Self, data: []const u8) !void {
        var sent: usize = 0;
        while (sent < data.len) {
            sent += try self.send(data[sent..]);
        }
    }

    /// Alias for sendAll — provides the `writeAll` interface expected by
    /// duck-typed writers (e.g. H2Connection).
    pub fn writeAll(self: *Self, data: []const u8) !void {
        return self.sendAll(data);
    }

    /// Receives data into the buffer, returning bytes received (0 = EOF).
    pub fn recv(self: *Self, buffer: []u8) !usize {
        if (buffer.len == 0) return 0;
        const operation_deadline_ms = self.socketOperationDeadline(.recv);
        while (true) {
            try self.checkRequestCancellation();
            const wait = try self.operationWait(operation_deadline_ms);
            const received = self.netReadWithTimeout(buffer, wait.timeout_ms) catch |err| {
                if (err == error.Canceled) self.io.recancel();
                try self.checkRequestCancellation();
                if (err == error.Timeout or err == error.WouldBlock) {
                    try self.checkRequestDeadline();
                    return error.Timeout;
                }
                return error.RecvFailed;
            };
            try self.checkRequestDeadline();
            return received;
        }
    }

    pub fn setRequestDeadline(self: *Self, deadline_ms: ?i64) void {
        self.request_deadline_ms = deadline_ms;
    }

    pub fn setRequestCancellation(
        self: *Self,
        callback: ?*const fn (context: ?*anyopaque) bool,
        context: ?*anyopaque,
    ) void {
        self.request_cancel_cb = callback;
        self.request_cancel_ctx = context;
    }

    const DeadlineOperation = enum { recv, send };

    const OperationWait = struct {
        timeout_ms: ?u64,
    };

    fn socketOperationDeadline(self: *Self, operation: DeadlineOperation) ?i64 {
        const socket_timeout_ms = switch (operation) {
            .recv => self.recv_timeout_ms,
            .send => self.send_timeout_ms,
        };
        const timeout_ms = socket_timeout_ms orelse return null;
        const now_ms = common.milliTimestamp(self.io);
        const deadline = @as(i128, now_ms) + @as(i128, timeout_ms);
        return @intCast(@min(deadline, std.math.maxInt(i64)));
    }

    fn operationWait(self: *Self, socket_deadline_ms: ?i64) !OperationWait {
        const now_ms = common.milliTimestamp(self.io);
        var terminal_timeout_ms: ?u64 = null;
        const deadlines = [_]?i64{ socket_deadline_ms, self.request_deadline_ms };
        for (deadlines) |maybe_deadline| {
            const deadline_ms = maybe_deadline orelse continue;
            if (now_ms >= deadline_ms) return error.Timeout;
            const remaining_ms: u64 = @intCast(deadline_ms - now_ms);
            terminal_timeout_ms = if (terminal_timeout_ms) |current|
                @min(current, remaining_ms)
            else
                remaining_ms;
        }

        // Request cancellation is owned by the client's outer watchdog. It
        // cancels the request task and shuts down its published socket, which
        // wakes a blocking operation. Racing a second polling timer against a
        // socket read is unsafe: the read can consume bytes just before the
        // timer wins, after which discarding the losing future loses stream
        // data. Keep only actual socket/request deadlines here.
        return .{ .timeout_ms = if (terminal_timeout_ms) |timeout| @max(timeout, 1) else null };
    }

    fn netRead(self: *Self, buffer: []u8) net.Stream.Reader.Error!usize {
        var bufs = [_][]u8{buffer};
        return (try (try self.io.operate(.{ .net_read = .{ .socket_handle = self.handle, .data = &bufs } })).net_read).data_len;
    }

    fn netWrite(self: *Self, data: []const u8) net.Stream.Writer.Error!usize {
        return try (try self.io.operate(.{ .net_write = .{ .socket_handle = self.handle, .data = &.{data} } })).net_write;
    }

    fn netReadTask(self: *Self, buffer: []u8, result: *net.Stream.Reader.Error!usize) void {
        result.* = self.netRead(buffer);
    }

    fn netWriteTask(self: *Self, data: []const u8, result: *net.Stream.Writer.Error!usize) void {
        result.* = self.netWrite(data);
    }

    fn timeoutTask(io: Io, timeout_ms: u64) Io.Cancelable!void {
        return Io.Timeout.sleep(.{ .duration = .{
            .raw = .fromMilliseconds(@intCast(timeout_ms)),
            .clock = .awake,
        } }, io);
    }

    /// `netReadWithTimeout`/`netWriteWithTimeout` race a timeout timer
    /// against the real operation via `Io.Select`, each spawned as its own
    /// concurrent sub-task. Either sub-task can be canceled independently of
    /// this fiber's own cancellation -- for example a harness-level
    /// cancel-everything teardown sweep that reaches every live task
    /// directly, not just the ones a particular caller is awaiting. Such a
    /// sub-task's own `error.Canceled` must not be forwarded as this fiber's:
    /// the caller (`recv`/`send`) treats a `error.Canceled` result as proof
    /// that *its own* cancellation was observed and calls `io.recancel()`,
    /// which is only valid after a cancellation this fiber's own
    /// `checkCancel` actually acknowledged.
    ///
    /// `io.checkCancel()` is the authoritative source for that: it returns
    /// `error.Canceled` only when this fiber has its own pending
    /// cancellation (and acknowledges it, matching what `recancel()`
    /// expects), or returns normally otherwise. Call it instead of assuming
    /// every sub-task `error.Canceled` means the same thing, so a genuine
    /// cancellation of the calling fiber (which may coincide with, but is
    /// not implied by, a sub-task's own) still propagates correctly.
    fn resolveSubtaskCancel(io: Io) Io.Cancelable!void {
        return io.checkCancel();
    }

    fn netReadWithTimeout(self: *Self, buffer: []u8, timeout_ms: ?u64) !usize {
        if (self.native_timeouts and !is_windows) {
            if (timeout_ms) |timeout| try self.setNativeTimeout(posix.SO.RCVTIMEO, timeout);
            return posix.read(self.handle, buffer) catch |err| switch (err) {
                error.WouldBlock => error.Timeout,
                else => err,
            };
        }
        const timeout = timeout_ms orelse return self.netRead(buffer);
        const Outcome = union(enum) {
            operation: void,
            timer: Io.Cancelable!void,
        };
        var operation_result: net.Stream.Reader.Error!usize = undefined;
        var outcomes: [2]Outcome = undefined;
        var select = Io.Select(Outcome).init(self.io, &outcomes);
        try select.concurrent(.timer, timeoutTask, .{ self.io, timeout });
        select.concurrent(.operation, netReadTask, .{ self, buffer, &operation_result }) catch |err| {
            select.cancelDiscard();
            return err;
        };
        const outcome = select.await() catch |err| {
            select.cancelDiscard();
            return err;
        };
        select.cancelDiscard();
        return switch (outcome) {
            // `operation_result` is the *read sub-task's own* outcome, not
            // necessarily the calling fiber's. See `resolveSubtaskCancel`.
            .operation => operation_result catch |err| switch (err) {
                error.Canceled => blk: {
                    resolveSubtaskCancel(self.io) catch |confirmed| break :blk confirmed;
                    break :blk error.Timeout;
                },
                else => err,
            },
            .timer => |result| blk: {
                // `result` is the *timer sub-task's own* outcome, not
                // necessarily the calling fiber's. See `resolveSubtaskCancel`.
                result catch {
                    resolveSubtaskCancel(self.io) catch |confirmed| break :blk confirmed;
                };
                break :blk error.Timeout;
            },
        };
    }

    fn netWriteWithTimeout(self: *Self, data: []const u8, timeout_ms: ?u64) !usize {
        if (self.native_timeouts and !is_windows) {
            if (timeout_ms) |timeout| try self.setNativeTimeout(posix.SO.SNDTIMEO, timeout);
            return sendPosixOnce(self.handle, data);
        }
        const timeout = timeout_ms orelse return self.netWrite(data);
        const Outcome = union(enum) {
            operation: void,
            timer: Io.Cancelable!void,
        };
        var operation_result: net.Stream.Writer.Error!usize = undefined;
        var outcomes: [2]Outcome = undefined;
        var select = Io.Select(Outcome).init(self.io, &outcomes);
        try select.concurrent(.timer, timeoutTask, .{ self.io, timeout });
        select.concurrent(.operation, netWriteTask, .{ self, data, &operation_result }) catch |err| {
            select.cancelDiscard();
            return err;
        };
        const outcome = select.await() catch |err| {
            select.cancelDiscard();
            return err;
        };
        select.cancelDiscard();
        return switch (outcome) {
            // See the matching comment in `netReadWithTimeout`: this is the
            // write sub-task's own outcome, not necessarily the calling
            // fiber's. See `resolveSubtaskCancel`.
            .operation => operation_result catch |err| switch (err) {
                error.Canceled => blk: {
                    resolveSubtaskCancel(self.io) catch |confirmed| break :blk confirmed;
                    break :blk error.Timeout;
                },
                else => err,
            },
            .timer => |result| blk: {
                // See the matching comment in `netReadWithTimeout`: this is
                // the timer sub-task's own outcome, not necessarily the
                // calling fiber's. See `resolveSubtaskCancel`.
                result catch {
                    resolveSubtaskCancel(self.io) catch |confirmed| break :blk confirmed;
                };
                break :blk error.Timeout;
            },
        };
    }

    fn checkRequestDeadline(self: *Self) !void {
        const deadline_ms = self.request_deadline_ms orelse return;
        if (common.milliTimestamp(self.io) >= deadline_ms) return error.Timeout;
    }

    fn checkRequestCancellation(self: *Self) !void {
        const callback = self.request_cancel_cb orelse return;
        if (callback(self.request_cancel_ctx)) return error.Canceled;
    }

    /// Enables or disables TCP_NODELAY (Nagle's algorithm).
    pub fn setNoDelay(self: *Self, enable: bool) !void {
        const value: u32 = if (enable) 1 else 0;
        try setSocketOption(self.handle, posix.IPPROTO.TCP, posix.TCP.NODELAY, std.mem.asBytes(&value));
    }

    /// Sets the receive timeout in milliseconds.
    pub fn setRecvTimeout(self: *Self, ms: u64) !void {
        if (self.native_timeouts) return self.setNativeTimeout(posix.SO.RCVTIMEO, ms);
        self.recv_timeout_ms = if (ms == 0) null else ms;
    }

    /// Sets the send timeout in milliseconds.
    pub fn setSendTimeout(self: *Self, ms: u64) !void {
        if (self.native_timeouts) try self.setNativeTimeout(posix.SO.SNDTIMEO, ms);
        self.send_timeout_ms = if (ms == 0) null else ms;
    }

    /// Select native socket timeout options only when the owner has proven the
    /// handle belongs to the host backend. Reads and writes still use std.Io;
    /// virtual handles retain the logical Select-based timeout path.
    pub fn enableNativeTimeouts(self: *Self) void {
        self.native_timeouts = true;
        self.recv_timeout_ms = null;
        self.send_timeout_ms = null;
    }

    fn setNativeTimeout(self: *Self, opt: u32, ms: u64) !void {
        if (is_windows) {
            const value_ms: u32 = @intCast(@min(ms, @as(u64, std.math.maxInt(u32))));
            try setSocketOption(self.handle, posix.SOL.SOCKET, opt, std.mem.asBytes(&value_ms));
        } else {
            const tv = posix.timeval{
                .sec = @intCast(ms / 1000),
                .usec = @intCast((ms % 1000) * 1000),
            };
            setSocketOption(self.handle, posix.SOL.SOCKET, opt, std.mem.asBytes(&tv)) catch |err| {
                // Darwin rejects even a valid timeout with EINVAL once TCP is
                // defunct after a peer reset. Preserve genuine option errors
                // on connected sockets and invalid descriptor diagnostics.
                if (comptime builtin.os.tag.isDarwin()) {
                    if (err == error.InvalidSocketOption) {
                        var peer: PosixAddress = undefined;
                        var length: posix.socklen_t = @sizeOf(PosixAddress);
                        switch (posix.errno(posix.system.getpeername(self.handle, &peer.any, &length))) {
                            .INVAL, .NOTCONN => return error.ConnectionResetByPeer,
                            else => {},
                        }
                    }
                }
                return err;
            };
        }
    }

    fn setSocketOption(fd: net.Socket.Handle, level: i32, optname: u32, opt: []const u8) !void {
        if (is_windows) {
            if (WindowsSocket.setsockopt(fd, level, @intCast(optname), opt.ptr, @intCast(opt.len)) == 0) return;
            return switch (WindowsSocket.WSAGetLastError()) {
                10013 => error.PermissionDenied, // WSAEACCES
                10022, 10038 => error.InvalidSocketOption, // WSAEINVAL / WSAENOTSOCK
                10042 => error.InvalidProtocolOption, // WSAENOPROTOOPT
                10055 => error.SystemResources, // WSAENOBUFS
                else => error.InvalidSocketOption,
            };
        }
        switch (posix.errno(posix.system.setsockopt(fd, level, optname, opt.ptr, @intCast(opt.len)))) {
            .SUCCESS => {},
            .BADF, .NOTSOCK, .INVAL, .FAULT => return error.InvalidSocketOption,
            .DOM => return error.TimeoutTooBig,
            .ISCONN => return error.AlreadyConnected,
            .NOPROTOOPT => return error.InvalidProtocolOption,
            .NOMEM, .NOBUFS => return error.SystemResources,
            .PERM => return error.PermissionDenied,
            .NODEV => return error.NoDevice,
            .OPNOTSUPP => return error.OperationUnsupported,
            else => |err| return posix.unexpectedErrno(err),
        }
    }

    /// Enables or disables keep-alive probes.
    pub fn setKeepAlive(self: *Self, enable: bool) !void {
        const value: u32 = if (enable) 1 else 0;
        try setSocketOption(self.handle, posix.SOL.SOCKET, posix.SO.KEEPALIVE, std.mem.asBytes(&value));
    }

    /// Returns a reader interface for the socket.
    pub fn reader(self: *Self) SocketReader {
        return .{ .socket = self };
    }

    /// Returns a writer interface for the socket.
    pub fn writer(self: *Self) SocketWriter {
        return .{ .socket = self };
    }

    pub const SocketReader = struct {
        socket: *Socket,

        pub fn read(self: SocketReader, buffer: []u8) !usize {
            return self.socket.recv(buffer);
        }
    };

    pub const SocketWriter = struct {
        socket: *Socket,

        pub fn writeAll(self: SocketWriter, data: []const u8) !void {
            var sent: usize = 0;
            while (sent < data.len) {
                sent += try self.socket.send(data[sent..]);
            }
        }

        pub fn print(self: SocketWriter, comptime fmt: []const u8, args: anytype) !void {
            // 64 KB stack buffer handles all realistic HTTP header/status lines.
            // If the formatted output somehow exceeds this, bufPrint returns
            // NoSpaceLeft and we propagate it rather than silently truncating.
            var buf: [65536]u8 = undefined;
            const slice = try std.fmt.bufPrint(&buf, fmt, args);
            try self.writeAll(slice);
        }
    };
};

/// Shared Io.Reader VTable helpers for custom reader adapters.
/// These generic implementations call through the vtable's `readVec` and
/// can be reused by any adapter that only needs to provide `readVec`.
pub const IoReaderHelpers = struct {
    pub fn stream(r: *Io.Reader, w: *Io.Writer, limit: Io.Limit) Io.Reader.StreamError!usize {
        var total: usize = 0;
        const max_limit = limit.toInt() orelse std.math.maxInt(usize);

        while (total < max_limit) {
            const max_to_read = @min(r.buffer.len, max_limit - total);
            var iov = [_][]u8{r.buffer[0..max_to_read]};
            const n = r.vtable.readVec(r, &iov) catch |err| switch (err) {
                error.EndOfStream => break,
                else => return err,
            };
            if (n == 0) break;

            try w.writeAll(r.buffer[0..n]);
            total += n;
        }

        return total;
    }

    pub fn discard(r: *Io.Reader, limit: Io.Limit) error{ EndOfStream, ReadFailed }!usize {
        var total: usize = 0;
        const max_limit = limit.toInt() orelse std.math.maxInt(usize);

        while (total < max_limit) {
            const max_to_read = @min(r.buffer.len, max_limit - total);
            var iov = [_][]u8{r.buffer[0..max_to_read]};
            const n = r.vtable.readVec(r, &iov) catch |err| switch (err) {
                error.EndOfStream => break,
                else => return err,
            };
            if (n == 0) break;
            total += n;
        }

        return total;
    }

    pub fn rebase(r: *Io.Reader, capacity: usize) Io.Reader.RebaseError!void {
        try std.Io.Reader.defaultRebase(r, capacity);
    }

    /// Builds a standard Io.Reader.VTable using the shared helpers and a
    /// custom readVec implementation. Avoids repeating the same four-field
    /// literal in every Io.Reader adapter.
    pub fn makeVTable(comptime readVecFn: *const fn (*Io.Reader, [][]u8) Io.Reader.Error!usize) Io.Reader.VTable {
        return .{
            .stream = stream,
            .discard = discard,
            .readVec = readVecFn,
            .rebase = rebase,
        };
    }
};

/// Adapter that exposes a `std.Io.Reader` backed by a connected `Socket`.
///
/// This is primarily used to integrate with `std.crypto.tls.Client`.
pub const SocketIoReader = struct {
    socket: *Socket,
    reader_iface: Io.Reader,
    last_read_error: ?anyerror = null,

    pub fn init(socket: *Socket, buffer: []u8) SocketIoReader {
        return .{
            .socket = socket,
            .reader_iface = .{
                .vtable = &vtable,
                .buffer = buffer,
                .seek = 0,
                .end = 0,
            },
        };
    }

    fn parent(r: *Io.Reader) *SocketIoReader {
        return @fieldParentPtr("reader_iface", r);
    }

    fn readVec(r: *Io.Reader, bufs: [][]u8) Io.Reader.Error!usize {
        const p = parent(r);
        var iovecs_buffer: [8][]u8 = undefined;
        const dest_n, const data_size = try r.writableVector(&iovecs_buffer, bufs);
        const dest = iovecs_buffer[0..dest_n];
        if (dest.len == 0 or dest[0].len == 0) return 0;
        // Route TLS transport reads through Socket.recv so absolute request
        // deadlines and per-request kernel timeout resets apply consistently.
        p.last_read_error = null;
        const n = p.socket.recv(dest[0]) catch |err| {
            p.last_read_error = err;
            return error.ReadFailed;
        };
        if (n == 0) return error.EndOfStream;
        if (n > data_size) {
            r.end += n - data_size;
            return data_size;
        }
        return n;
    }

    const vtable = IoReaderHelpers.makeVTable(readVec);
};

/// Adapter that exposes a `std.Io.Reader` backed by a `[]const u8` slice.
///
/// Used to feed in-memory data (e.g. compressed bytes) to APIs that require
/// an `Io.Reader`, such as `std.compress.flate.Decompress`.
pub const SliceIoReader = struct {
    data: []const u8,
    pos: usize = 0,
    reader_iface: Io.Reader,

    pub fn init(data: []const u8, buffer: []u8) SliceIoReader {
        return .{
            .data = data,
            .reader_iface = .{
                .vtable = &vtable,
                .buffer = buffer,
                .seek = 0,
                .end = 0,
            },
        };
    }

    fn parent(r: *Io.Reader) *SliceIoReader {
        return @fieldParentPtr("reader_iface", r);
    }

    fn readVec(r: *Io.Reader, bufs: [][]u8) Io.Reader.Error!usize {
        const p = parent(r);
        const entry = firstNonEmptyBuffer(bufs) orelse return 0;
        const buf = entry.buf;
        const remaining = p.data[p.pos..];
        if (remaining.len == 0) return error.EndOfStream;
        const n = @min(buf.len, remaining.len);
        @memcpy(buf[0..n], remaining[0..n]);
        p.pos += n;
        return n;
    }

    const vtable = IoReaderHelpers.makeVTable(readVec);
};

/// Adapter that exposes a `std.Io.Writer` backed by a connected `Socket`.
///
/// This is primarily used to integrate with `std.crypto.tls.Client`.
pub const SocketIoWriter = struct {
    socket: *Socket,
    writer_iface: Io.Writer,

    pub fn init(socket: *Socket, buffer: []u8) SocketIoWriter {
        return .{
            .socket = socket,
            .writer_iface = .{
                .vtable = &vtable,
                .buffer = buffer,
                .end = 0,
            },
        };
    }

    fn parent(w: *Io.Writer) *SocketIoWriter {
        return @fieldParentPtr("writer_iface", w);
    }

    fn drain(w: *Io.Writer, bufs: []const []const u8, splat: usize) Io.Writer.Error!usize {
        const p = parent(w);
        if (bufs.len == 0) {
            const buffered = w.buffered();
            if (buffered.len == 0) return 0;
            p.socket.sendAll(buffered) catch return error.WriteFailed;
            return w.consumeAll();
        }
        const n = (p.socket.io.operate(.{ .net_write = .{
            .socket_handle = p.socket.handle,
            .header = w.buffered(),
            .data = bufs,
            .splat = splat,
        } }) catch |err| {
            if (err == error.Canceled) p.socket.io.recancel();
            return error.WriteFailed;
        }).net_write catch return error.WriteFailed;
        return w.consume(n);
    }

    fn sendFile(w: *Io.Writer, file_reader: *Io.File.Reader, limit: Io.Limit) Io.Writer.FileError!usize {
        const p = parent(w);

        var total: usize = 0;
        const max_limit = limit.toInt() orelse std.math.maxInt(usize);
        while (total < max_limit) {
            const remaining = max_limit - total;
            const chunk_len = @min(w.buffer.len, remaining);
            if (chunk_len == 0) break;

            const n_read = file_reader.file.readStreaming(file_reader.io, &.{w.buffer[0..chunk_len]}) catch return error.ReadFailed;
            if (n_read == 0) break;

            p.socket.sendAll(w.buffer[0..n_read]) catch return error.WriteFailed;
            total += n_read;
        }

        return total;
    }

    fn flush(w: *Io.Writer) Io.Writer.Error!void {
        const p = parent(w);
        while (w.end != 0) {
            const buffered = w.buffered();
            p.socket.sendAll(buffered) catch return error.WriteFailed;
            _ = w.consumeAll();
        }
    }

    fn rebase(w: *Io.Writer, preserve: usize, capacity: usize) Io.Writer.Error!void {
        if (w.buffer.len - w.end >= capacity) return;

        const preserved_len = @min(preserve, w.end);
        const to_flush = w.end - preserved_len;
        if (to_flush > 0) {
            const p = parent(w);
            p.socket.sendAll(w.buffer[0..to_flush]) catch return error.WriteFailed;
        }
        if (preserved_len > 0 and to_flush > 0) {
            @memmove(w.buffer[0..preserved_len], w.buffer[to_flush..][0..preserved_len]);
        }
        w.end = preserved_len;
        if (w.buffer.len - w.end < capacity) return error.WriteFailed;
    }

    const vtable: Io.Writer.VTable = .{
        .drain = drain,
        .sendFile = sendFile,
        .flush = flush,
        .rebase = rebase,
    };
};

/// Adapter that first serves bytes from a prefix slice, then delegates to an
/// inner `Io.Reader`. Used to drain leftover header-parse bytes before
/// switching to the network stream for the body.
pub const PrefixedReader = struct {
    prefix: []const u8,
    prefix_pos: usize = 0,
    inner: *Io.Reader,
    reader_iface: Io.Reader,

    pub fn init(prefix: []const u8, inner: *Io.Reader, buffer: []u8) PrefixedReader {
        return .{
            .prefix = prefix,
            .inner = inner,
            .reader_iface = .{
                .vtable = &vtable,
                .buffer = buffer,
                .seek = 0,
                .end = 0,
            },
        };
    }

    fn parent(r: *Io.Reader) *PrefixedReader {
        return @fieldParentPtr("reader_iface", r);
    }

    fn readVec(r: *Io.Reader, bufs: [][]u8) Io.Reader.Error!usize {
        const p = parent(r);
        var iovecs_buffer: [8][]u8 = undefined;
        const dest_n, const data_size = try r.writableVector(&iovecs_buffer, bufs);
        const dest = iovecs_buffer[0..dest_n];
        const entry = firstNonEmptyBuffer(dest) orelse return 0;

        const remaining = p.prefix[p.prefix_pos..];
        const n = if (remaining.len > 0) blk: {
            const prefix_n = @min(entry.buf.len, remaining.len);
            @memcpy(entry.buf[0..prefix_n], remaining[0..prefix_n]);
            p.prefix_pos += prefix_n;
            break :blk prefix_n;
        } else try readVecOnce(p.inner, entry.buf);

        if (n > data_size) {
            r.end += n - data_size;
            return data_size;
        }
        return n;
    }

    const vtable = IoReaderHelpers.makeVTable(readVec);
};

/// Adapter that wraps an `Io.Reader` and limits reads to exactly `limit` bytes.
///
/// Used to enforce Content-Length boundaries when streaming HTTP response bodies.
/// After `limit` bytes have been delivered, further reads return `EndOfStream`.
pub const ContentLengthReader = struct {
    inner: *Io.Reader,
    remaining: usize,
    // Io.Reader exposes only ReadFailed/EndOfStream. Preserve the actual
    // transport failure for callers that must decide whether replay is safe.
    read_error: ?anyerror = null,
    reader_iface: Io.Reader,

    pub fn init(inner: *Io.Reader, limit: usize, buffer: []u8) ContentLengthReader {
        return .{
            .inner = inner,
            .remaining = limit,
            .reader_iface = .{
                .vtable = &vtable,
                .buffer = buffer,
                .seek = 0,
                .end = 0,
            },
        };
    }

    fn parent(r: *Io.Reader) *ContentLengthReader {
        return @fieldParentPtr("reader_iface", r);
    }

    pub fn checkReadError(self: *const ContentLengthReader) !void {
        if (self.read_error) |err| return err;
    }

    fn readVec(r: *Io.Reader, bufs: [][]u8) Io.Reader.Error!usize {
        const p = parent(r);
        if (p.remaining == 0) return error.EndOfStream;
        const entry = firstNonEmptyBuffer(bufs) orelse return 0;

        // Clamp the caller's buffer to our remaining byte budget.
        const orig_buf = bufs[entry.index];
        const clamped_len = @min(orig_buf.len, p.remaining);
        bufs[entry.index] = orig_buf[0..clamped_len];
        defer bufs[entry.index] = orig_buf; // restore original slice for caller

        const n = readVecOnce(p.inner, bufs[entry.index]) catch |err| {
            p.read_error = if (err == error.EndOfStream) error.UnexpectedEof else err;
            return error.ReadFailed;
        };
        p.remaining -= n;
        return n;
    }

    const vtable = IoReaderHelpers.makeVTable(readVec);
};

/// Adapter that wraps an `Io.Reader` and decodes HTTP chunked transfer encoding.
///
/// Reads chunk-size lines, delivers chunk data, consumes inter-chunk CRLFs,
/// and returns `EndOfStream` after the terminal `0\r\n\r\n` chunk.
///
/// Uses an internal read-ahead buffer to reduce per-byte syscalls when
/// parsing chunk-size lines and inter-chunk delimiters.
pub const ChunkedBodyReader = struct {
    inner: *Io.Reader,
    read_error: ?anyerror = null,
    chunk_remaining: usize = 0,
    state: ChunkState = .chunk_size,
    line_buf: [32]u8 = undefined,
    line_len: usize = 0,
    // Read-ahead buffer for reducing syscalls during chunk-size parsing.
    ahead_buf: [512]u8 = undefined,
    ahead_start: usize = 0,
    ahead_end: usize = 0,
    reader_iface: Io.Reader,

    const ChunkState = enum {
        chunk_size,
        chunk_data,
        chunk_crlf,
        trailer,
        done,
    };

    pub fn init(inner: *Io.Reader, buffer: []u8) ChunkedBodyReader {
        return .{
            .inner = inner,
            .reader_iface = .{
                .vtable = &vtable,
                .buffer = buffer,
                .seek = 0,
                .end = 0,
            },
        };
    }

    fn parent(r: *Io.Reader) *ChunkedBodyReader {
        return @fieldParentPtr("reader_iface", r);
    }

    /// Reads a single byte, consuming from the read-ahead buffer first,
    /// then falling back to a bulk read from the inner reader.
    fn readOneByte(p: *ChunkedBodyReader) Io.Reader.Error!u8 {
        if (p.ahead_start < p.ahead_end) {
            const b = p.ahead_buf[p.ahead_start];
            p.ahead_start += 1;
            return b;
        }
        // Refill the read-ahead buffer in bulk.
        try p.fillAhead();
        if (p.ahead_start >= p.ahead_end) return error.EndOfStream;
        const b = p.ahead_buf[p.ahead_start];
        p.ahead_start += 1;
        return b;
    }

    /// Fills the read-ahead buffer from the inner reader.
    /// Compacts remaining bytes to the front first.
    fn fillAhead(p: *ChunkedBodyReader) Io.Reader.Error!void {
        // Compact: move unconsumed bytes to front.
        const remaining = p.ahead_end - p.ahead_start;
        if (remaining > 0 and p.ahead_start > 0) {
            std.mem.copyForwards(u8, p.ahead_buf[0..remaining], p.ahead_buf[p.ahead_start..p.ahead_end]);
        }
        p.ahead_start = 0;
        p.ahead_end = remaining;

        if (p.ahead_end >= p.ahead_buf.len) return; // buffer full
        const n = readAtLeastOne(p.inner, p.ahead_buf[p.ahead_end..]) catch |err| return err;
        if (n == 0) return error.EndOfStream;
        p.ahead_end += n;
    }

    /// Returns the number of buffered bytes available in the read-ahead buffer.
    fn aheadAvailable(p: *ChunkedBodyReader) usize {
        return p.ahead_end - p.ahead_start;
    }

    pub fn checkReadError(self: *const ChunkedBodyReader) !void {
        if (self.read_error) |err| return err;
    }

    fn readVec(r: *Io.Reader, bufs: [][]u8) Io.Reader.Error!usize {
        const p = parent(r);
        return readVecInner(r, bufs) catch |err| {
            if (err == error.EndOfStream and p.state == .done) return error.EndOfStream;
            p.read_error = if (err == error.EndOfStream) error.UnexpectedEof else err;
            return error.ReadFailed;
        };
    }

    fn readVecInner(r: *Io.Reader, bufs: [][]u8) !usize {
        const p = parent(r);
        var iovecs_buffer: [8][]u8 = undefined;
        const dest_n, const data_size = try r.writableVector(&iovecs_buffer, bufs);
        const dest = iovecs_buffer[0..dest_n];
        const entry = firstNonEmptyBuffer(dest) orelse return 0;

        while (true) {
            switch (p.state) {
                .done => return error.EndOfStream,

                .chunk_size => {
                    // Read into read-ahead buffer and scan for newline.
                    while (true) {
                        // Scan buffered data for newline.
                        const buffered = p.ahead_buf[p.ahead_start..p.ahead_end];
                        if (std.mem.indexOfScalar(u8, buffered, '\n')) |nl_pos| {
                            // Accumulate line content (excluding \r and \n) into line_buf.
                            for (buffered[0..nl_pos]) |byte| {
                                if (byte == '\r') continue;
                                if (p.line_len >= p.line_buf.len) return error.InvalidResponse;
                                p.line_buf[p.line_len] = byte;
                                p.line_len += 1;
                            }
                            p.ahead_start += nl_pos + 1; // consume through newline
                            break;
                        }
                        // No newline yet — accumulate all buffered bytes into line_buf.
                        for (buffered) |byte| {
                            if (byte == '\r') continue;
                            if (p.line_len >= p.line_buf.len) return error.InvalidResponse;
                            p.line_buf[p.line_len] = byte;
                            p.line_len += 1;
                        }
                        p.ahead_start = p.ahead_end; // consume all

                        // Read more data in bulk.
                        try p.fillAhead();
                    }

                    // Parse hex chunk size (ignore extensions after ';').
                    const line = p.line_buf[0..p.line_len];
                    p.line_len = 0;
                    const hex_end = std.mem.indexOfScalar(u8, line, ';') orelse line.len;
                    const hex = std.mem.trim(u8, line[0..hex_end], " \t");
                    p.chunk_remaining = std.fmt.parseInt(usize, hex, 16) catch return error.InvalidResponse;

                    if (p.chunk_remaining == 0) {
                        // Terminal chunk. Consume trailer lines until empty line.
                        p.state = .trailer;
                        continue;
                    }
                    p.state = .chunk_data;
                    continue;
                },

                .chunk_data => {
                    // First drain any read-ahead bytes that belong to this chunk.
                    const ahead_avail = p.aheadAvailable();
                    if (ahead_avail > 0) {
                        const orig_buf = dest[entry.index];
                        const n = @min(@min(orig_buf.len, p.chunk_remaining), ahead_avail);
                        @memcpy(orig_buf[0..n], p.ahead_buf[p.ahead_start..][0..n]);
                        p.ahead_start += n;
                        p.chunk_remaining -= n;
                        if (p.chunk_remaining == 0) {
                            p.state = .chunk_crlf;
                        }
                        if (n > data_size) {
                            r.end += n - data_size;
                            return data_size;
                        }
                        return n;
                    }

                    // Read-ahead empty — read directly from inner reader.
                    const orig_buf = dest[entry.index];
                    const clamped_len = @min(orig_buf.len, p.chunk_remaining);
                    dest[entry.index] = orig_buf[0..clamped_len];
                    defer dest[entry.index] = orig_buf;

                    const n = readVecOnce(p.inner, dest[entry.index]) catch |err| return err;
                    p.chunk_remaining -= n;
                    if (p.chunk_remaining == 0) {
                        p.state = .chunk_crlf;
                    }
                    if (n > data_size) {
                        r.end += n - data_size;
                        return data_size;
                    }
                    return n;
                },

                .chunk_crlf => {
                    // Consume the \r\n after chunk data.
                    const b1 = p.readOneByte() catch |err| return err;
                    if (b1 == '\r') {
                        const b2 = p.readOneByte() catch |err| return err;
                        if (b2 != '\n') return error.InvalidResponse;
                    } else if (b1 != '\n') {
                        return error.InvalidResponse;
                    }
                    p.state = .chunk_size;
                    continue;
                },

                .trailer => {
                    // Read trailer lines until we see an empty line (\r\n or \n).
                    var saw_content = false;
                    while (true) {
                        const byte = p.readOneByte() catch |err| return err;
                        if (byte == '\n') {
                            if (!saw_content) {
                                p.state = .done;
                                return error.EndOfStream;
                            }
                            saw_content = false;
                            continue;
                        }
                        if (byte != '\r') saw_content = true;
                    }
                },
            }
        }
    }

    const vtable = IoReaderHelpers.makeVTable(readVec);
};

/// TCP listener for accepting incoming connections.
pub const TcpListener = struct {
    server: net.Server,
    io: Io,

    const Self = @This();

    pub const ListenOptions = struct {
        kernel_backlog: u31 = net.default_kernel_backlog,
        /// Allow rebinding after a prior listener has closed without allowing
        /// two live listeners to share the same address.
        reuse_address: bool = false,
        /// Explicitly allow multiple live listeners to bind the same address.
        /// This is intentionally separate from reuse_address and defaults off.
        reuse_port: bool = false,
    };

    /// Creates and binds a TCP listener to the address.
    pub fn init(addr: Address, io: Io) !Self {
        return initWithOptions(addr, io, .{ .reuse_address = true });
    }

    /// Creates and binds with explicit options.
    pub fn initWithOptions(addr: Address, io: Io, options: ListenOptions) !Self {
        const server = try listenWithOptions(addr, io, options);
        return .{ .server = server, .io = io };
    }

    /// Closes the listener.
    pub fn deinit(self: *Self) void {
        self.server.deinit(self.io);
    }

    /// Interrupts a concurrent accept without closing the underlying handle.
    /// Call this before `deinit` when another thread may be blocked in accept.
    pub fn shutdown(self: *Self) void {
        var socket = Socket.fromHandle(self.server.socket.handle, self.io);
        socket.shutdown();
    }

    /// Accepts an incoming connection.
    pub fn accept(self: *Self) !Socket.AcceptResult {
        const stream = try self.server.accept(self.io);
        var socket = Socket.fromHandle(stream.socket.handle, self.io);
        // Small streamed responses should not wait for another packet or a
        // delayed acknowledgement. Only the native accept backend owns OS
        // descriptors; custom Io transports can return virtual handles.
        if (isThreadedNetworkIo(self.io) and
            self.io.vtable.netAccept == Io.Threaded.global_single_threaded.io().vtable.netAccept)
        {
            socket.setNoDelay(true) catch {};
        }
        return .{
            .socket = socket,
            .addr = stream.socket.address,
        };
    }

    /// Returns the local address the listener is bound to.
    pub fn getLocalAddress(self: *Self) Address {
        return self.server.socket.address;
    }
};

fn listenWithOptions(addr: Address, io: Io, options: TcpListener.ListenOptions) !net.Server {
    // Custom std.Io backends must retain ownership of listener creation so
    // deterministic transports can model bind, accept, shutdown, descriptor
    // pressure, and packet delivery. Zig 0.16's *threaded POSIX* backend maps
    // `reuse_address` to both SO_REUSEADDR and SO_REUSEPORT, but HTTPX promises
    // restart-only reuse unless callers explicitly opt into shared live
    // listeners. Use the native seam only for that host backend.
    if (isThreadedNetworkIo(io) and (options.reuse_address or options.reuse_port)) {
        if (comptime is_windows or builtin.os.tag == .wasi or builtin.os.tag == .freestanding)
            if (options.reuse_port) return error.OptionUnsupported else return try addr.listen(io, .{
                .kernel_backlog = options.kernel_backlog,
                .reuse_address = false,
            });
        return try listenPosix(addr, io, options);
    }
    if (options.reuse_port) return error.OptionUnsupported;
    return try addr.listen(io, .{
        .kernel_backlog = options.kernel_backlog,
        .reuse_address = options.reuse_address,
    });
}

const PosixAddress = extern union {
    any: posix.sockaddr,
    in: posix.sockaddr.in,
    in6: posix.sockaddr.in6,
};

fn addressToPosix(address: Address, storage: *PosixAddress) posix.socklen_t {
    return switch (address) {
        .ip4 => |ip4| {
            storage.in = .{
                .port = std.mem.nativeToBig(u16, ip4.port),
                .addr = std.mem.bytesToValue(u32, &ip4.bytes),
            };
            return @sizeOf(posix.sockaddr.in);
        },
        .ip6 => |ip6| {
            storage.in6 = .{
                .port = std.mem.nativeToBig(u16, ip6.port),
                .flowinfo = ip6.flow,
                .addr = ip6.bytes,
                .scope_id = ip6.interface.index,
            };
            return @sizeOf(posix.sockaddr.in6);
        },
    };
}

fn addressFromPosix(storage: *const PosixAddress) Address {
    return switch (storage.any.family) {
        posix.AF.INET => .{ .ip4 = .{
            .port = std.mem.bigToNative(u16, storage.in.port),
            .bytes = std.mem.toBytes(storage.in.addr),
        } },
        posix.AF.INET6 => .{ .ip6 = .{
            .port = std.mem.bigToNative(u16, storage.in6.port),
            .bytes = storage.in6.addr,
            .flow = storage.in6.flowinfo,
            .interface = .{ .index = storage.in6.scope_id },
        } },
        else => unreachable,
    };
}

fn connectResult(err: posix.E) !void {
    return switch (err) {
        .SUCCESS, .ISCONN => {},
        .ADDRNOTAVAIL => error.AddressUnavailable,
        .AFNOSUPPORT => error.AddressFamilyUnsupported,
        .CONNREFUSED => error.ConnectionRefused,
        .CONNRESET, .CONNABORTED => error.ConnectionResetByPeer,
        .HOSTUNREACH => error.HostUnreachable,
        .NETUNREACH => error.NetworkUnreachable,
        .TIMEDOUT => error.Timeout,
        .ACCES, .PERM => error.AccessDenied,
        .NETDOWN => error.NetworkDown,
        .AGAIN => error.WouldBlock,
        else => posix.unexpectedErrno(err),
    };
}
fn socketFlags(fd: posix.socket_t, command: c_int, argument: usize, io: Io) !usize {
    while (true) {
        try io.checkCancel();
        const rc = posix.system.fcntl(fd, command, argument);
        switch (posix.errno(rc)) {
            .SUCCESS => return @intCast(rc),
            .INTR => continue,
            else => |err| return posix.unexpectedErrno(err),
        }
    }
}
const NativeConnectPoller = struct {
    fn poll(_: @This(), descriptors: []posix.pollfd, timeout_ms: i32) !usize {
        const rc = posix.system.poll(descriptors.ptr, @intCast(descriptors.len), timeout_ms);
        return switch (posix.errno(rc)) {
            .SUCCESS => @intCast(rc),
            .INTR => error.SignalInterrupt,
            .FAULT, .INVAL => unreachable,
            .NOMEM => error.SystemResources,
            else => |err| posix.unexpectedErrno(err),
        };
    }
};

fn waitForConnectReady(io: Io, fd: posix.socket_t, poller: anytype) !void {
    var descriptors = [_]posix.pollfd{.{ .fd = fd, .events = posix.POLL.OUT, .revents = 0 }};
    while (true) {
        try io.checkCancel();
        // A raw wait is bounded because it does not register a Threaded syscall
        // cancellation region. Readiness wakes it immediately; a timer-only
        // sleep would impose its full interval even on a completed connection.
        const ready = poller.poll(&descriptors, 10) catch |err| switch (err) {
            error.SignalInterrupt => continue,
            else => return err,
        };
        try io.checkCancel();
        if (ready != 0) return;
    }
}

fn connectPosix(addr: Address, io: Io) !Socket {
    return connectWithLocalBackoff(addr, io, connectPosixOnce);
}

// A local source port can be temporarily unavailable under connection
// churn. Retry only the dial, before handing a socket to any HTTP writer.
// Each failed attempt closes its descriptor before the cancellable sleep.
// Keep the caller's original connect watchdog across all attempts.
fn connectWithLocalBackoff(addr: anytype, io: anytype, comptime dial: anytype) !Socket {
    const delays_ms = [_]u32{ 2, 8, 32, 128 };
    var attempt: usize = 0;
    while (true) : (attempt += 1) {
        return dial(addr, io) catch |err| {
            if (err != error.AddressUnavailable or attempt == delays_ms.len) return err;
            try io.sleep(.fromMilliseconds(delays_ms[attempt]), .awake);
            continue;
        };
    }
}

fn connectPosixOnce(addr: Address, io: Io) !Socket {
    try io.checkCancel();
    const family: posix.sa_family_t = switch (addr) {
        .ip4 => posix.AF.INET,
        .ip6 => posix.AF.INET6,
    };
    const flags = posix.SOCK.STREAM | if (Io.Threaded.socket_flags_unsupported) 0 else posix.SOCK.CLOEXEC;
    const fd: posix.socket_t = while (true) {
        try io.checkCancel();
        const rc = posix.system.socket(family, flags, @backingInt(net.Protocol.tcp));
        switch (posix.errno(rc)) {
            .SUCCESS => break @intCast(rc),
            .INTR => continue,
            .AFNOSUPPORT => return error.AddressFamilyUnsupported,
            .MFILE => return error.ProcessFdQuotaExceeded,
            .NFILE => return error.SystemFdQuotaExceeded,
            .NOBUFS, .NOMEM => return error.SystemResources,
            else => |err| return posix.unexpectedErrno(err),
        }
    };
    var owned: net.Socket = .{ .handle = fd, .address = addr };
    errdefer owned.close(io);
    if (Io.Threaded.socket_flags_unsupported) _ = try socketFlags(fd, posix.F.SETFD, posix.FD_CLOEXEC, io);
    const original = try socketFlags(fd, posix.F.GETFL, 0, io);
    const nonblocking: u32 = @bitCast(posix.O{ .NONBLOCK = true });
    _ = try socketFlags(fd, posix.F.SETFL, original | nonblocking, io);
    var storage: PosixAddress = undefined;
    const len = addressToPosix(addr, &storage);
    var connected = false;
    while (true) {
        try io.checkCancel();
        const err = posix.errno(posix.system.connect(fd, &storage.any, len));
        switch (err) {
            .SUCCESS, .ISCONN => {
                connected = true;
                break;
            },
            .INTR => continue,
            .INPROGRESS, .ALREADY => break,
            else => {
                try connectResult(err);
                break;
            },
        }
    }
    if (!connected) {
        try waitForConnectReady(io, fd, NativeConnectPoller{});
        var completion: c_int = 0;
        var completion_len: posix.socklen_t = @sizeOf(c_int);
        while (true) {
            const err = posix.errno(posix.system.getsockopt(fd, posix.SOL.SOCKET, posix.SO.ERROR, @ptrCast(&completion), &completion_len));
            switch (err) {
                .SUCCESS => break,
                .INTR => try io.checkCancel(),
                else => return error.InvalidSocketOption,
            }
        }
        try connectResult(@fromBackingInt(@intCast(completion)));
    }
    try io.checkCancel();
    _ = try socketFlags(fd, posix.F.SETFL, original, io);
    return .{ .handle = fd, .io = io, .native_timeouts = true };
}

test "TCP dial backs off only for unavailable local addresses and respects cancellation" {
    const Fixture = struct {
        calls: usize = 0,
        waits: usize = 0,
        cancel: bool = false,
        fn dial(failures: usize, self: *@This()) !Socket {
            self.calls += 1;
            if (self.calls <= failures) return error.AddressUnavailable;
            return error.ConnectionRefused;
        }
        fn sleep(self: *@This(), _: Io.Duration, _: Io.Clock) !void {
            self.waits += 1;
            if (self.cancel) return error.Canceled;
        }
    };
    var fixture = Fixture{};
    try std.testing.expectError(error.ConnectionRefused, connectWithLocalBackoff(1, &fixture, Fixture.dial));
    try std.testing.expectEqual(@as(usize, 2), fixture.calls);
    try std.testing.expectEqual(@as(usize, 1), fixture.waits);
    fixture = .{ .cancel = true };
    try std.testing.expectError(error.Canceled, connectWithLocalBackoff(10, &fixture, Fixture.dial));
    try std.testing.expectEqual(@as(usize, 1), fixture.calls);
    fixture = .{};
    try std.testing.expectError(error.AddressUnavailable, connectWithLocalBackoff(10, &fixture, Fixture.dial));
    try std.testing.expectEqual(@as(usize, 5), fixture.calls);
    try std.testing.expectEqual(@as(usize, 4), fixture.waits);
}

test "TCP connect readiness waits preserve cancellation without timer-only delays" {
    if (comptime is_windows or builtin.os.tag == .wasi or builtin.os.tag == .freestanding) return error.SkipZigTest;
    const Fixture = struct {
        const Outcome = enum { interrupted, timed_out, ready, cancel_interrupted, cancel_ready, resource_failure };
        outcomes: []const Outcome,
        position: usize = 0,
        cancelled: bool = false,

        fn poll(self: *@This(), descriptors: []posix.pollfd, timeout_ms: i32) !usize {
            try std.testing.expectEqual(@as(usize, 1), descriptors.len);
            try std.testing.expectEqual(posix.POLL.OUT, descriptors[0].events);
            // Prevent busy polling and retain the bounded cancellation quantum.
            try std.testing.expect(timeout_ms > 0 and timeout_ms <= 10);
            if (self.position == self.outcomes.len) return error.TestUnexpectedResult;
            const outcome = self.outcomes[self.position];
            self.position += 1;
            return switch (outcome) {
                .interrupted => error.SignalInterrupt,
                .timed_out => 0,
                .ready => 1,
                .cancel_interrupted => blk: {
                    self.cancelled = true;
                    break :blk error.SignalInterrupt;
                },
                .cancel_ready => blk: {
                    self.cancelled = true;
                    break :blk 1;
                },
                .resource_failure => error.SystemResources,
            };
        }

        fn checkCancel(raw: ?*anyopaque) Io.Cancelable!void {
            const self: *@This() = @ptrCast(@alignCast(raw.?));
            if (self.cancelled) return error.Canceled;
        }

        fn sleep(_: ?*anyopaque, _: Io.Timeout) Io.Cancelable!void {
            @panic("connect completion must wait for readiness rather than a timer");
        }
    };
    const cases = [_]struct { outcomes: []const Fixture.Outcome, expected: ?anyerror = null }{
        .{ .outcomes = &.{ .interrupted, .timed_out, .ready } },
        .{ .outcomes = &.{.cancel_interrupted}, .expected = error.Canceled },
        .{ .outcomes = &.{.cancel_ready}, .expected = error.Canceled },
        .{ .outcomes = &.{.resource_failure}, .expected = error.SystemResources },
    };
    for (cases) |case| {
        var fixture: Fixture = .{ .outcomes = case.outcomes };
        var vtable = std.testing.io.vtable.*;
        vtable.checkCancel = Fixture.checkCancel;
        vtable.sleep = Fixture.sleep;
        const io: Io = .{ .userdata = &fixture, .vtable = &vtable };
        const result = waitForConnectReady(io, 0, &fixture);
        if (case.expected) |err| try std.testing.expectError(err, result) else try result;
        try std.testing.expectEqual(case.outcomes.len, fixture.position);
    }
}

test "TCP connect completion accepts a connection completed during interruption" {
    if (comptime is_windows or builtin.os.tag == .wasi or builtin.os.tag == .freestanding) return error.SkipZigTest;
    try connectResult(.ISCONN);
    try std.testing.expectError(error.ConnectionRefused, connectResult(.CONNREFUSED));
}

fn listenPosix(addr: Address, io: Io, options: TcpListener.ListenOptions) !net.Server {
    const family: posix.sa_family_t = switch (addr) {
        .ip4 => posix.AF.INET,
        .ip6 => posix.AF.INET6,
    };
    const socket_flags = posix.SOCK.STREAM |
        if (Io.Threaded.socket_flags_unsupported) 0 else posix.SOCK.CLOEXEC;
    const socket_fd: posix.socket_t = socket: while (true) {
        const rc = posix.system.socket(family, socket_flags, @backingInt(net.Protocol.tcp));
        switch (posix.errno(rc)) {
            .SUCCESS => break :socket @intCast(rc),
            .INTR => continue,
            .AFNOSUPPORT => return error.AddressFamilyUnsupported,
            .INVAL => return error.ProtocolUnsupportedBySystem,
            .MFILE => return error.ProcessFdQuotaExceeded,
            .NFILE => return error.SystemFdQuotaExceeded,
            .NOBUFS, .NOMEM => return error.SystemResources,
            .PROTONOSUPPORT => return error.ProtocolUnsupportedByAddressFamily,
            .PROTOTYPE => return error.SocketModeUnsupported,
            else => |err| return posix.unexpectedErrno(err),
        }
    };
    var owned_socket = net.Socket{ .handle = socket_fd, .address = addr };
    errdefer owned_socket.close(io);

    if (Io.Threaded.socket_flags_unsupported) {
        while (true) switch (posix.errno(posix.system.fcntl(
            socket_fd,
            posix.F.SETFD,
            @as(usize, posix.FD_CLOEXEC),
        ))) {
            .SUCCESS => break,
            .INTR => continue,
            else => |err| return posix.unexpectedErrno(err),
        };
    }

    const enabled: c_int = 1;
    if (options.reuse_address)
        try posix.setsockopt(socket_fd, posix.SOL.SOCKET, posix.SO.REUSEADDR, std.mem.asBytes(&enabled));
    if (options.reuse_port) {
        if (comptime !@hasDecl(posix.SO, "REUSEPORT")) return error.OptionUnsupported;
        try posix.setsockopt(socket_fd, posix.SOL.SOCKET, posix.SO.REUSEPORT, std.mem.asBytes(&enabled));
    }

    var storage: PosixAddress = undefined;
    const address_len = addressToPosix(addr, &storage);
    while (true) switch (posix.errno(posix.system.bind(socket_fd, &storage.any, address_len))) {
        .SUCCESS => break,
        .INTR => continue,
        .ADDRINUSE => return error.AddressInUse,
        .AFNOSUPPORT => return error.AddressFamilyUnsupported,
        .ADDRNOTAVAIL => return error.AddressUnavailable,
        .NOMEM => return error.SystemResources,
        else => |err| return posix.unexpectedErrno(err),
    };
    while (true) switch (posix.errno(posix.system.listen(socket_fd, options.kernel_backlog))) {
        .SUCCESS => break,
        .INTR => continue,
        .ADDRINUSE => return error.AddressInUse,
        .NOBUFS => return error.SystemResources,
        else => |err| return posix.unexpectedErrno(err),
    };

    var bound_storage: PosixAddress = undefined;
    var bound_len: posix.socklen_t = @sizeOf(PosixAddress);
    while (true) switch (posix.errno(posix.system.getsockname(socket_fd, &bound_storage.any, &bound_len))) {
        .SUCCESS => break,
        .INTR => continue,
        .NOBUFS => return error.SystemResources,
        else => |err| return posix.unexpectedErrno(err),
    };
    owned_socket.address = addressFromPosix(&bound_storage);
    return .{
        .socket = owned_socket,
        .options = if (net.Server.AcceptOptions != void) .{
            .mode = .stream,
            .protocol = .tcp,
        },
    };
}

/// UDP datagram socket abstraction backed by std.Io.net.
pub const UdpSocket = struct {
    socket: net.Socket,
    io: Io,

    const Self = @This();

    /// Creates a UDP socket bound to the given address.
    pub fn bind(addr: Address, io: Io) !Self {
        const socket = try addr.bind(io, .{ .mode = .dgram });
        return .{ .socket = socket, .io = io };
    }

    /// Closes the socket.
    pub fn close(self: *Self) void {
        self.socket.close(self.io);
    }

    /// Sends a datagram to a specific address.
    /// UDP sends are all-or-nothing; returns data.len on success.
    pub fn sendTo(self: *Self, dest: Address, data: []const u8) !usize {
        self.socket.send(self.io, &dest, data) catch return error.SendFailed;
        return data.len;
    }

    /// Receives a datagram and returns the source address.
    pub fn recvFrom(self: *Self, buffer: []u8) !struct { n: usize, addr: Address } {
        const msg = self.socket.receive(self.io, buffer) catch return error.RecvFailed;
        return .{ .n = msg.data.len, .addr = msg.from };
    }
};

const BufferOnlyReader = struct {
    remaining: []const u8,
    chunk_size: usize,
    reader_iface: Io.Reader,

    fn init(data: []const u8, chunk_size: usize, buffer: []u8) BufferOnlyReader {
        return .{
            .remaining = data,
            .chunk_size = chunk_size,
            .reader_iface = .{
                .vtable = &vtable,
                .buffer = buffer,
                .seek = 0,
                .end = 0,
            },
        };
    }

    fn parent(r: *Io.Reader) *BufferOnlyReader {
        return @fieldParentPtr("reader_iface", r);
    }

    fn readVec(r: *Io.Reader, _: [][]u8) Io.Reader.Error!usize {
        const p = parent(r);
        if (p.remaining.len == 0) return error.EndOfStream;
        const available = r.buffer.len - r.end;
        if (available == 0) return 0;

        const n = @min(@min(available, p.remaining.len), p.chunk_size);
        @memcpy(r.buffer[r.end..][0..n], p.remaining[0..n]);
        r.end += n;
        p.remaining = p.remaining[n..];
        return 0;
    }

    const vtable = IoReaderHelpers.makeVTable(readVec);
};

test "Socket connect and close" {
    const io = std.testing.io;

    // Listen on a random port
    const listen_addr = Address{ .ip4 = .{ .bytes = .{ 127, 0, 0, 1 }, .port = 0 } };
    var listener = try TcpListener.init(listen_addr, io);
    defer listener.deinit();

    const bound_addr = listener.getLocalAddress();
    try std.testing.expect(bound_addr.getPort() != 0);

    // Connect
    var socket = try Socket.connect(bound_addr, io);
    defer socket.close();
}

test "TcpListener accept" {
    const io = std.testing.io;

    const listen_addr = Address{ .ip4 = .{ .bytes = .{ 127, 0, 0, 1 }, .port = 0 } };
    var listener = try TcpListener.init(listen_addr, io);
    defer listener.deinit();

    const bound_addr = listener.getLocalAddress();

    // Connect client
    var client = try Socket.connect(bound_addr, io);
    defer client.close();

    // Accept server side
    var result = try listener.accept();
    defer result.socket.close();
    if (comptime !is_windows and builtin.os.tag != .wasi and builtin.os.tag != .freestanding) {
        var value: c_int = 0;
        var size: posix.socklen_t = @sizeOf(c_int);
        try std.testing.expectEqual(posix.E.SUCCESS, posix.errno(posix.system.getsockopt(result.socket.handle, posix.IPPROTO.TCP, posix.TCP.NODELAY, @ptrCast(&value), &size)));
        // Boolean socket options are enabled by any nonzero result. Darwin
        // returns its internal flag value rather than normalizing it to one.
        try std.testing.expect(value != 0);
    }
}

test "Socket.writer writeAll and print over TCP" {
    const io = std.testing.io;
    const allocator = std.testing.allocator;

    const listen_addr = Address{ .ip4 = .{ .bytes = .{ 127, 0, 0, 1 }, .port = 0 } };
    var listener = try TcpListener.init(listen_addr, io);
    defer listener.deinit();
    const bound_addr = listener.getLocalAddress();

    // Client writes using SocketWriter.
    var client = try Socket.connect(bound_addr, io);
    defer client.close();

    const w = client.writer();
    try w.writeAll("GET / HTTP/1.1\r\n");
    try w.print("Host: {s}\r\n", .{"localhost"});
    try w.writeAll("\r\n");

    // Server reads and verifies.
    var result = try listener.accept();
    defer result.socket.close();

    var buf: [256]u8 = undefined;
    var total: usize = 0;
    while (total < "GET / HTTP/1.1\r\nHost: localhost\r\n\r\n".len) {
        const n = try result.socket.recv(buf[total..]);
        if (n == 0) break;
        total += n;
    }
    try std.testing.expectEqualStrings("GET / HTTP/1.1\r\nHost: localhost\r\n\r\n", buf[0..total]);

    // Also verify Request.serialize works through SocketWriter.
    const Request = @import("../core/request.zig").Request;
    var req = try Request.init(allocator, .GET, "/test");
    defer req.deinit();
    try req.headers.set("Host", "example.com");

    var client2 = try Socket.connect(bound_addr, io);
    defer client2.close();
    const w2 = client2.writer();
    try req.serialize(w2);

    var result2 = try listener.accept();
    defer result2.socket.close();

    var buf2: [512]u8 = undefined;
    var total2: usize = 0;
    const expected_prefix = "GET /test";
    while (total2 < expected_prefix.len) {
        const n = try result2.socket.recv(buf2[total2..]);
        if (n == 0) break;
        total2 += n;
    }
    // Verify the request line was serialized correctly.
    try std.testing.expect(std.mem.startsWith(u8, buf2[0..total2], expected_prefix));
}

test "UdpSocket send/recv localhost" {
    const io = std.testing.io;

    const bind_addr = Address{ .ip4 = .{ .bytes = .{ 127, 0, 0, 1 }, .port = 0 } };
    var recv_sock = try UdpSocket.bind(bind_addr, io);
    defer recv_sock.close();

    const recv_addr = recv_sock.socket.address;

    var send_sock = try UdpSocket.bind(bind_addr, io);
    defer send_sock.close();

    const msg = "ping";
    _ = try send_sock.sendTo(recv_addr, msg);

    var buf: [32]u8 = undefined;
    const got = try recv_sock.recvFrom(&buf);
    try std.testing.expectEqualStrings(msg, buf[0..got.n]);
}

test "SocketIoWriter flush sends buffered bytes" {
    const io = std.testing.io;
    const listen_addr = Address{ .ip4 = .{ .bytes = .{ 127, 0, 0, 1 }, .port = 0 } };
    var listener = try TcpListener.init(listen_addr, io);
    defer listener.deinit();
    const bound_addr = listener.getLocalAddress();

    var client = try Socket.connect(bound_addr, io);
    defer client.close();

    var write_buf: [64]u8 = undefined;
    var writer = SocketIoWriter.init(&client, &write_buf);
    try writer.writer_iface.writeAll("hello");
    try writer.writer_iface.flush();

    var result = try listener.accept();
    defer result.socket.close();

    var recv_buf: [16]u8 = undefined;
    const got = try result.socket.recv(&recv_buf);
    try std.testing.expectEqualStrings("hello", recv_buf[0..got]);
}

test "Socket recv timeout returns error.Timeout" {
    if (is_windows) return;

    const io = std.testing.io;
    const listen_addr = Address{ .ip4 = .{ .bytes = .{ 127, 0, 0, 1 }, .port = 0 } };
    var listener = try TcpListener.init(listen_addr, io);
    defer listener.deinit();
    const bound_addr = listener.getLocalAddress();

    var client = try Socket.connect(bound_addr, io);
    defer client.close();

    var accepted = try listener.accept();
    defer accepted.socket.close();

    // Host Threaded sockets use the kernel deadline rather than consuming two
    // executor tasks to race every read against a sleeping timer. Besides
    // avoiding per-operation scheduling overhead, this keeps a saturated
    // async lane from running the timer eagerly before the read is submitted.
    try std.testing.expect(client.native_timeouts);
    try std.testing.expect(accepted.socket.native_timeouts);
    try accepted.socket.setRecvTimeout(50);

    var recv_buf: [8]u8 = undefined;
    try std.testing.expectError(error.Timeout, accepted.socket.recv(&recv_buf));
}

test "Socket cancellation polling preserves the configured receive timeout" {
    if (is_windows) return;

    const io = std.testing.io;
    const listen_addr = Address{ .ip4 = .{ .bytes = .{ 127, 0, 0, 1 }, .port = 0 } };
    var listener = try TcpListener.init(listen_addr, io);
    defer listener.deinit();
    const DelayedSender = struct {
        fn run(task_io: Io, target: *TcpListener) anyerror!void {
            var accepted = try target.accept();
            defer accepted.socket.close();
            try task_io.sleep(Io.Duration.fromMilliseconds(60), .awake);
            try accepted.socket.sendAll("ready");
        }
    };
    var sender = try io.concurrent(DelayedSender.run, .{ io, &listener });
    errdefer _ = sender.cancel(io) catch {};

    var client = try Socket.connect(listener.getLocalAddress(), io);
    defer client.close();
    try client.setRecvTimeout(500);
    client.setRequestCancellation(struct {
        fn requested(_: ?*anyopaque) bool {
            return false;
        }
    }.requested, null);

    var recv_buf: [8]u8 = undefined;
    const received = try client.recv(&recv_buf);
    try std.testing.expectEqualStrings("ready", recv_buf[0..received]);
    try sender.await(io);
}

test "Socket abort interrupts a backpressured native send" {
    if (is_windows) return error.SkipZigTest;
    const io = std.testing.io;
    var listener = try TcpListener.init(.{ .ip4 = .{ .bytes = .{ 127, 0, 0, 1 }, .port = 0 } }, io);
    defer listener.deinit();
    var sender = try Socket.connect(listener.getLocalAddress(), io);
    defer sender.close();
    var accepted = try listener.accept();
    defer accepted.socket.close();
    const send_buffer: u32 = 4096;
    try Socket.setSocketOption(sender.handle, posix.SOL.SOCKET, posix.SO.SNDBUF, std.mem.asBytes(&send_buffer));
    try sender.setSendTimeout(5);
    var payload: [64 * 1024]u8 = @splat(0xa5);
    for (0..1024) |_| {
        _ = sender.send(&payload) catch |err| {
            try std.testing.expectEqual(error.Timeout, err);
            break;
        };
    } else return error.TestUnexpectedResult;
    try sender.setSendTimeout(0);
    var cancelled = std.atomic.Value(bool).init(false);
    var done = std.atomic.Value(bool).init(false);
    sender.setRequestCancellation(struct {
        fn check(raw: ?*anyopaque) bool {
            const signal: *std.atomic.Value(bool) = @ptrCast(@alignCast(raw.?));
            return signal.load(.acquire);
        }
    }.check, &cancelled);
    var writer = try io.concurrent(struct {
        fn run(socket: *Socket, data: []const u8, completed: *std.atomic.Value(bool)) anyerror!void {
            defer completed.store(true, .release);
            while (true) try socket.sendAll(data);
        }
    }.run, .{ &sender, &payload, &done });
    defer {
        sender.shutdown();
        writer.cancel(io) catch {};
    }
    try io.sleep(.fromMilliseconds(100), .awake);
    cancelled.store(true, .release);
    sender.abortRequest();
    for (0..250) |_| {
        if (done.load(.acquire)) break;
        try io.sleep(.fromMilliseconds(1), .awake);
    }
    const prompt = done.load(.acquire);
    // Bound failure cleanup even if cancellation cannot wake a native send.
    sender.shutdown();
    try std.testing.expectError(error.Canceled, writer.await(io));
    try std.testing.expect(prompt);
}

test "Socket send timeout reports backpressure without panicking" {
    if (is_windows) return;

    const io = std.testing.io;
    const listen_addr = Address{ .ip4 = .{ .bytes = .{ 127, 0, 0, 1 }, .port = 0 } };
    var listener = try TcpListener.init(listen_addr, io);
    defer listener.deinit();
    var sender = try Socket.connect(listener.getLocalAddress(), io);
    defer sender.close();
    var accepted = try listener.accept();
    defer accepted.socket.close();

    const send_buffer: u32 = 4096;
    try Socket.setSocketOption(sender.handle, posix.SOL.SOCKET, posix.SO.SNDBUF, std.mem.asBytes(&send_buffer));
    try sender.setSendTimeout(5);
    // Cancellation polling must retain the configured native write deadline.
    sender.setRequestCancellation(struct {
        fn check(_: ?*anyopaque) bool {
            return false;
        }
    }.check, null);

    var payload: [64 * 1024]u8 = @splat(0xa5);
    var attempts: usize = 0;
    while (attempts < 1024) : (attempts += 1) {
        _ = sender.send(&payload) catch |err| {
            try std.testing.expectEqual(error.Timeout, err);
            return;
        };
    }
    return error.TestUnexpectedResult;
}

test "SliceIoReader skips leading empty buffers" {
    const data = "hello";
    var read_buf: [32]u8 = undefined;
    var reader = SliceIoReader.init(data, &read_buf);

    var empty: [0]u8 = .{};
    var out: [8]u8 = undefined;
    var iov = [_][]u8{ empty[0..], out[0..] };
    const got = try reader.reader_iface.readVec(&iov);
    try std.testing.expectEqual(@as(usize, data.len), got);
    try std.testing.expectEqualStrings(data, out[0..got]);
}

test "PrefixedReader skips leading empty buffers" {
    var inner_buf: [32]u8 = undefined;
    var inner = SliceIoReader.init("world", &inner_buf);
    var prefixed_buf: [32]u8 = undefined;
    var prefixed = PrefixedReader.init("hello", &inner.reader_iface, &prefixed_buf);

    var empty: [0]u8 = .{};
    var out: [8]u8 = undefined;
    var iov = [_][]u8{ empty[0..], out[0..] };
    const got = try prefixed.reader_iface.readVec(&iov);
    try std.testing.expectEqual(@as(usize, 5), got);
    try std.testing.expectEqualStrings("hello", out[0..got]);
}

test "ContentLengthReader skips leading empty buffers" {
    var inner_buf: [32]u8 = undefined;
    var inner = SliceIoReader.init("abcdef", &inner_buf);
    var cl_buf: [32]u8 = undefined;
    var limited = ContentLengthReader.init(&inner.reader_iface, 3, &cl_buf);

    var empty: [0]u8 = .{};
    var out: [8]u8 = undefined;
    var iov = [_][]u8{ empty[0..], out[0..] };
    const got = try limited.reader_iface.readVec(&iov);
    try std.testing.expectEqual(@as(usize, 3), got);
    try std.testing.expectEqualStrings("abc", out[0..got]);
}

test "ContentLengthReader handles inner reader that buffers before producing bytes" {
    var inner_buf: [16]u8 = undefined;
    var inner = BufferOnlyReader.init("abcdef", 2, &inner_buf);
    var cl_buf: [16]u8 = undefined;
    var limited = ContentLengthReader.init(&inner.reader_iface, 4, &cl_buf);

    var out: [8]u8 = undefined;
    const got = try limited.reader_iface.readSliceShort(out[0..4]);
    try std.testing.expectEqual(@as(usize, 4), got);
    try std.testing.expectEqualStrings("abcd", out[0..got]);
}

test "ContentLengthReader reports premature EOF as ReadFailed" {
    var inner_buf: [16]u8 = undefined;
    var inner = SliceIoReader.init("abc", &inner_buf);
    var cl_buf: [16]u8 = undefined;
    var limited = ContentLengthReader.init(&inner.reader_iface, 4, &cl_buf);

    var out: [8]u8 = undefined;
    try std.testing.expectError(error.ReadFailed, limited.reader_iface.readSliceShort(out[0..4]));
    try std.testing.expectError(error.UnexpectedEof, limited.checkReadError());
}

test "ChunkedBodyReader skips leading empty buffers" {
    var inner_buf: [64]u8 = undefined;
    var inner = SliceIoReader.init("5\r\nhello\r\n0\r\n\r\n", &inner_buf);
    var chunked_buf: [64]u8 = undefined;
    var chunked = ChunkedBodyReader.init(&inner.reader_iface, &chunked_buf);

    var empty: [0]u8 = .{};
    var out: [8]u8 = undefined;
    var iov = [_][]u8{ empty[0..], out[0..] };
    const got = try chunked.reader_iface.readVec(&iov);
    try std.testing.expectEqual(@as(usize, 5), got);
    try std.testing.expectEqualStrings("hello", out[0..got]);
}

test "ChunkedBodyReader handles inner reader that buffers before producing bytes" {
    var inner_buf: [64]u8 = undefined;
    var inner = BufferOnlyReader.init("5\r\nhello\r\n0\r\n\r\n", 3, &inner_buf);
    var chunked_buf: [64]u8 = undefined;
    var chunked = ChunkedBodyReader.init(&inner.reader_iface, &chunked_buf);

    var out: [8]u8 = undefined;
    const got = try chunked.reader_iface.readSliceShort(out[0..5]);
    try std.testing.expectEqual(@as(usize, 5), got);
    try std.testing.expectEqualStrings("hello", out[0..got]);
}

const TimedFallbackTest = struct {
    fn pair(io: Io) ![2]Socket {
        var handles: [2]posix.fd_t = undefined;
        const rc = posix.system.socketpair(posix.AF.UNIX, posix.SOCK.STREAM | posix.SOCK.CLOEXEC, 0, &handles);
        if (posix.errno(rc) != .SUCCESS) return error.FixtureSocketPair;
        return .{ Socket.fromHandle(handles[0], io), Socket.fromHandle(handles[1], io) };
    }

    fn elapsed(io: Io, start: Io.Timestamp) i64 {
        return @intCast(@divTrunc(start.durationTo(Io.Timestamp.now(io, .awake)).toNanoseconds(), std.time.ns_per_ms));
    }

    fn healthy(comptime write: bool) !void {
        var lane = Io.Threaded.init(std.testing.allocator, .{ .async_limit = .nothing, .concurrent_limit = .limited(4) });
        defer lane.deinit();
        const io = lane.io();
        var sockets = try pair(io);
        defer for (&sockets) |*socket| socket.close();
        sockets[0].native_timeouts = false;
        try sockets[0].setRecvTimeout(250);
        try sockets[0].setSendTimeout(250);
        if (!write) try sockets[1].sendAll("r");
        var byte: [1]u8 = undefined;
        const start = Io.Timestamp.now(io, .awake);
        const count = if (write) try sockets[0].send("w") else try sockets[0].recv(&byte);
        const ms = elapsed(io, start);
        std.debug.print("HEALTHY direction={s} elapsed_ms={d} timeout_ms=250 count={d}\n", .{ if (write) "write" else "read", ms, count });
        try std.testing.expectEqual(@as(usize, 1), count);
        if (write) {
            try std.testing.expectEqual(@as(usize, 1), try sockets[1].recv(&byte));
            try std.testing.expectEqual(@as(u8, 'w'), byte[0]);
        } else try std.testing.expectEqual(@as(u8, 'r'), byte[0]);
        try std.testing.expect(ms < 125);
    }

    fn fill(handle: posix.fd_t) !void {
        var data: [65536]u8 = @splat(0x61);
        var iov: posix.iovec_const = .{ .base = &data, .len = data.len };
        var message: posix.msghdr_const = .{ .name = null, .namelen = 0, .iov = @ptrCast(&iov), .iovlen = 1, .control = null, .controllen = 0, .flags = 0 };
        for (0..1024) |_| {
            const rc = posix.system.sendmsg(handle, &message, posix.MSG.DONTWAIT | posix.MSG.NOSIGNAL);
            switch (posix.errno(rc)) {
                .SUCCESS, .INTR => {},
                .AGAIN => return,
                else => return error.FixtureBackpressure,
            }
        }
        return error.FixtureBufferDidNotFill;
    }

    fn stalled(comptime write: bool) !void {
        var lane = Io.Threaded.init(std.testing.allocator, .{ .async_limit = .nothing, .concurrent_limit = .limited(4) });
        defer lane.deinit();
        const io = lane.io();
        var sockets = try pair(io);
        defer for (&sockets) |*socket| socket.close();
        sockets[0].native_timeouts = false;
        try sockets[0].setRecvTimeout(250);
        try sockets[0].setSendTimeout(250);
        if (write) try fill(sockets[0].handle);
        var byte: [1]u8 = undefined;
        std.debug.print("STALLED_WAIT direction={s}\n", .{if (write) "write" else "read"});
        const start = Io.Timestamp.now(io, .awake);
        if (write) try std.testing.expectError(error.Timeout, sockets[0].send("x")) else try std.testing.expectError(error.Timeout, sockets[0].recv(&byte));
        const ms = elapsed(io, start);
        std.debug.print("STALLED_TIMEOUT direction={s} elapsed_ms={d}\n", .{ if (write) "write" else "read", ms });
        try std.testing.expect(ms >= 125 and ms < 750);
    }

    fn denied(comptime write: bool, limit: usize) !void {
        var lane = Io.Threaded.init(std.testing.allocator, .{ .async_limit = .nothing, .concurrent_limit = .limited(limit) });
        defer lane.deinit();
        const io = lane.io();
        var sockets = try pair(io);
        defer for (&sockets) |*socket| socket.close();
        sockets[0].native_timeouts = false;
        try sockets[0].setRecvTimeout(250);
        try sockets[0].setSendTimeout(250);
        if (!write) try sockets[1].sendAll("r");
        var byte: [1]u8 = undefined;
        std.debug.print("RESIDUAL_RED admission direction={s} limit={d}\n", .{ if (write) "write" else "read", limit });
        const start = Io.Timestamp.now(io, .awake);
        if (write) try std.testing.expectError(error.SendFailed, sockets[0].send("w")) else try std.testing.expectError(error.RecvFailed, sockets[0].recv(&byte));
        const ms = elapsed(io, start);
        std.debug.print("ADMISSION_DENIED direction={s} limit={d} elapsed_ms={d}\n", .{ if (write) "write" else "read", limit, ms });
        try std.testing.expect(ms < 125);
        if (write) {
            try sockets[1].setRecvTimeout(25);
            try std.testing.expectError(error.Timeout, sockets[1].recv(&byte));
        } else {
            sockets[0].native_timeouts = true;
            try std.testing.expectEqual(@as(usize, 1), try sockets[0].recv(&byte));
            try std.testing.expectEqual(@as(u8, 'r'), byte[0]);
        }
    }
};

test "timed fallback healthy read never runs timer eagerly" {
    if (builtin.os.tag != .linux) return error.SkipZigTest;
    try TimedFallbackTest.healthy(false);
}
test "timed fallback healthy write never runs timer eagerly" {
    if (builtin.os.tag != .linux) return error.SkipZigTest;
    try TimedFallbackTest.healthy(true);
}
test "timed fallback stalled read remains bounded at zero async allowance" {
    if (builtin.os.tag != .linux) return error.SkipZigTest;
    try TimedFallbackTest.stalled(false);
}
test "timed fallback stalled write remains bounded at zero async allowance" {
    if (builtin.os.tag != .linux) return error.SkipZigTest;
    try TimedFallbackTest.stalled(true);
}
test "timed fallback denied read preserves bytes" {
    if (builtin.os.tag != .linux) return error.SkipZigTest;
    try TimedFallbackTest.denied(false, 0);
    try TimedFallbackTest.denied(false, 1);
}
test "timed fallback denied write sends no bytes" {
    if (builtin.os.tag != .linux) return error.SkipZigTest;
    try TimedFallbackTest.denied(true, 0);
    try TimedFallbackTest.denied(true, 1);
}

test "ChunkedBodyReader preserves truncation versus invalid framing at every phase" {
    const Case = struct { wire: []const u8, expected: anyerror };
    for ([_]Case{
        .{ .wire = "", .expected = error.UnexpectedEof },
        .{ .wire = "5\r", .expected = error.UnexpectedEof },
        .{ .wire = "5\r\nhel", .expected = error.UnexpectedEof },
        .{ .wire = "5\r\nhello\r", .expected = error.UnexpectedEof },
        .{ .wire = "5\r\nhello\r\n", .expected = error.UnexpectedEof },
        .{ .wire = "0\r\nTrailer: value\r\n", .expected = error.UnexpectedEof },
        .{ .wire = "z\r\n", .expected = error.InvalidResponse },
        .{ .wire = "1\r\nx!", .expected = error.InvalidResponse },
    }) |case| {
        var inner = Io.Reader.fixed(case.wire);
        var buffer: [32]u8 = undefined;
        var chunked = ChunkedBodyReader.init(&inner, &buffer);
        var output: [32]u8 = undefined;
        try std.testing.expectError(error.ReadFailed, chunked.reader_iface.readSliceShort(&output));
        try std.testing.expectError(case.expected, chunked.checkReadError());
    }
    var inner = Io.Reader.fixed("5\r\nhello\r\n0\r\nTrailer: value\r\n\r\n");
    var buffer: [32]u8 = undefined;
    var chunked = ChunkedBodyReader.init(&inner, &buffer);
    var output: [32]u8 = undefined;
    const n = try chunked.reader_iface.readSliceShort(&output);
    try std.testing.expectEqualStrings("hello", output[0..n]);
    try chunked.checkReadError();
}
