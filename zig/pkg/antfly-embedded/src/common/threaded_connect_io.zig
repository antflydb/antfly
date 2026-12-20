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

//
// Unless required by applicable law or agreed to in writing, software distributed
// under the License is distributed on an "AS IS" BASIS, WITHOUT WARRANTIES OR
// CONDITIONS OF ANY KIND, either express or implied. See the License for the
// specific language governing permissions and limitations under the License.

const std = @import("std");
const builtin = @import("builtin");

const native_os = builtin.os.tag;
const posix = std.posix;

// Every compilation unit owns its Zig error table. Construct the outbound
// vtable in the calling unit rather than retaining the table of the archive
// that allocated Threaded. Runtime data can be shared; raw error-returning
// function pointers cannot be shared without a boundary adapter.
const local_network_vtable: std.Io.VTable = blk: {
    var table = std.Io.Threaded.global_single_threaded.io().vtable.*;
    table.netConnectIp = netConnectIp;
    break :blk table;
};

pub fn networkVTable() *const std.Io.VTable {
    return &local_network_vtable;
}

/// Allocation-free outbound view in the caller's error domain. The Threaded
/// owner must outlive every borrower and its submitted operations.
pub fn io(threaded: *std.Io.Threaded) std.Io {
    return .{ .userdata = threaded, .vtable = networkVTable() };
}

/// Mutable, same-archive override for transports that retain their complete
/// client and callback implementation locally (including fault injection).
/// Shared BackendRuntime lanes use `io`, never this retained table.
pub fn createVTable(alloc: std.mem.Allocator, _: *std.Io.Threaded) !*std.Io.VTable {
    const table = try alloc.create(std.Io.VTable);
    table.* = local_network_vtable;
    return table;
}

pub fn ioWithOwnedVTable(threaded: *std.Io.Threaded, table: *const std.Io.VTable) std.Io {
    return .{ .userdata = threaded, .vtable = table };
}

const ConnectDisposition = enum {
    connected,
    pending,
};

fn classifyConnectErrno(err: posix.E) ?ConnectDisposition {
    return switch (err) {
        .SUCCESS, .ISCONN => .connected,
        .AGAIN, .INPROGRESS, .ALREADY => .pending,
        else => null,
    };
}

fn netConnectIp(
    userdata: ?*anyopaque,
    address: *const std.Io.net.IpAddress,
    options: std.Io.net.IpAddress.ConnectOptions,
) std.Io.net.IpAddress.ConnectError!std.Io.net.Socket {
    const threaded: *std.Io.Threaded = @ptrCast(@alignCast(userdata));
    const original_io = threaded.io();
    if (native_os == .windows or native_os == .wasi) {
        return original_io.vtable.netConnectIp(original_io.userdata, address, options);
    }
    return connectWithLocalBackoff(original_io, address, options, netConnectIpPosix);
}

// Match HTTPX's bounded local port backoff for the std.http transport.
// Only retry opening a socket. No request bytes have been sent, and the
// failed descriptor has been closed before sleeping. Share one deadline.
fn connectWithLocalBackoff(
    io_impl: std.Io,
    address: *const std.Io.net.IpAddress,
    options: std.Io.net.IpAddress.ConnectOptions,
    comptime dial: anytype,
) std.Io.net.IpAddress.ConnectError!std.Io.net.Socket {
    const deadline = options.timeout.toTimestamp(io_impl);
    const delays_ms = [_]u32{ 2, 8, 32, 128 };
    var attempt: usize = 0;
    while (true) : (attempt += 1) {
        try io_impl.checkCancel();
        if (attempt != 0) _ = try boundedPollTimeout(io_impl, deadline);
        return dial(io_impl, address, options, deadline) catch |err| {
            if (err != error.AddressUnavailable or attempt == delays_ms.len) return err;
            if (deadline) |end| {
                if (end.durationFromNow(io_impl).raw.toMilliseconds() <= delays_ms[attempt]) return err;
            }
            try io_impl.sleep(.fromMilliseconds(delays_ms[attempt]), .awake);
            continue;
        };
    }
}

fn netConnectIpPosix(
    original_io: std.Io,
    address: *const std.Io.net.IpAddress,
    options: std.Io.net.IpAddress.ConnectOptions,
    deadline: ?std.Io.Clock.Timestamp,
) std.Io.net.IpAddress.ConnectError!std.Io.net.Socket {
    const family = std.Io.Threaded.posixAddressFamily(address);
    const mode, const protocol = std.Io.Threaded.posixSocketModeProtocol(
        family,
        options.mode,
        options.protocol,
    ) catch |err| return err;

    const socket_fd = try openSocket(original_io, family, mode, protocol);
    var open = true;
    errdefer if (open) {
        const socket: std.Io.net.Socket = .{ .handle = socket_fd, .address = undefined };
        original_io.vtable.netClose(original_io.userdata, (&socket)[0..1]);
    };

    try setDescriptorFlag(original_io, socket_fd, posix.F.SETFD, posix.FD_CLOEXEC);
    try setNonBlocking(original_io, socket_fd, true);

    var storage: std.Io.Threaded.PosixAddress = undefined;
    var addr_len = std.Io.Threaded.addressToPosix(address, &storage);
    while (true) {
        try original_io.vtable.checkCancel(original_io.userdata);
        const connect_errno = posix.errno(posix.system.connect(
            socket_fd,
            &storage.any,
            addr_len,
        ));
        if (classifyConnectErrno(connect_errno)) |disposition| switch (disposition) {
            .connected => break,
            .pending => {
                try waitForConnect(original_io, socket_fd, deadline);
                break;
            },
        } else if (connect_errno == .INTR) {
            continue;
        } else {
            try connectError(connect_errno);
            unreachable;
        }
    }

    // Threaded's readers and writers expect blocking descriptors and provide
    // cancellation around their own syscalls.
    try setNonBlocking(original_io, socket_fd, false);
    try getSocketName(original_io, socket_fd, &storage, &addr_len);
    open = false;
    return .{
        .handle = socket_fd,
        .address = std.Io.Threaded.addressFromPosix(&storage),
    };
}

fn openSocket(
    original_io: std.Io,
    family: posix.sa_family_t,
    mode: u32,
    protocol: u32,
) std.Io.net.IpAddress.ConnectError!posix.socket_t {
    while (true) {
        try original_io.vtable.checkCancel(original_io.userdata);
        const rc = posix.system.socket(family, mode, protocol);
        switch (posix.errno(rc)) {
            .SUCCESS => return @intCast(rc),
            .INTR => continue,
            .AFNOSUPPORT => return error.AddressFamilyUnsupported,
            .INVAL => return error.ProtocolUnsupportedBySystem,
            .MFILE => return error.ProcessFdQuotaExceeded,
            .NFILE => return error.SystemFdQuotaExceeded,
            .NOBUFS, .NOMEM => return error.SystemResources,
            .PROTONOSUPPORT => return error.ProtocolUnsupportedByAddressFamily,
            .PROTOTYPE => return error.SocketModeUnsupported,
            else => return error.Unexpected,
        }
    }
}

fn setDescriptorFlag(
    original_io: std.Io,
    fd: posix.fd_t,
    command: @TypeOf(posix.F.SETFD),
    flag: usize,
) std.Io.net.IpAddress.ConnectError!void {
    while (true) {
        try original_io.vtable.checkCancel(original_io.userdata);
        switch (posix.errno(posix.system.fcntl(fd, command, flag))) {
            .SUCCESS => return,
            .INTR => continue,
            else => return error.Unexpected,
        }
    }
}

fn setNonBlocking(
    original_io: std.Io,
    fd: posix.fd_t,
    enabled: bool,
) std.Io.net.IpAddress.ConnectError!void {
    var flags: usize = while (true) {
        try original_io.vtable.checkCancel(original_io.userdata);
        const rc = posix.system.fcntl(fd, posix.F.GETFL, @as(usize, 0));
        switch (posix.errno(rc)) {
            .SUCCESS => break @intCast(rc),
            .INTR => continue,
            else => return error.Unexpected,
        }
    };
    const nonblocking_flag = @as(usize, 1 << @bitOffsetOf(posix.O, "NONBLOCK"));
    if (enabled) {
        flags |= nonblocking_flag;
    } else {
        flags &= ~nonblocking_flag;
    }
    return setDescriptorFlag(original_io, fd, posix.F.SETFL, flags);
}

fn waitForConnect(
    original_io: std.Io,
    fd: posix.fd_t,
    deadline: ?std.Io.Clock.Timestamp,
) std.Io.net.IpAddress.ConnectError!void {
    var poll_fds = [_]posix.pollfd{.{
        .fd = fd,
        .events = posix.POLL.OUT,
        .revents = 0,
    }};
    while (true) {
        try original_io.vtable.checkCancel(original_io.userdata);
        const timeout_ms = try boundedPollTimeout(original_io, deadline);
        poll_fds[0].revents = 0;
        if (try posix.poll(&poll_fds, timeout_ms) == 0) continue;
        if (poll_fds[0].revents & posix.POLL.NVAL != 0) return error.Unexpected;
        return connectError(try socketPendingError(original_io, fd));
    }
}

fn socketPendingError(
    original_io: std.Io,
    fd: posix.fd_t,
) std.Io.net.IpAddress.ConnectError!posix.E {
    while (true) {
        try original_io.vtable.checkCancel(original_io.userdata);
        var socket_error: c_int = 0;
        var value_len: posix.socklen_t = @sizeOf(c_int);
        const rc = std.c.getsockopt(
            fd,
            posix.SOL.SOCKET,
            posix.SO.ERROR,
            @ptrCast(&socket_error),
            &value_len,
        );
        switch (posix.errno(rc)) {
            .SUCCESS => {
                if (value_len != @sizeOf(c_int) or socket_error < 0) return error.Unexpected;
                return @fromBackingInt(@intCast(socket_error));
            },
            .INTR => continue,
            else => return error.Unexpected,
        }
    }
}

fn connectError(err: posix.E) std.Io.net.IpAddress.ConnectError!void {
    return switch (err) {
        .SUCCESS, .ISCONN => {},
        .ADDRNOTAVAIL => error.AddressUnavailable,
        .AFNOSUPPORT => error.AddressFamilyUnsupported,
        .CONNREFUSED => error.ConnectionRefused,
        .CONNRESET => error.ConnectionResetByPeer,
        .HOSTUNREACH => error.HostUnreachable,
        .NETUNREACH => error.NetworkUnreachable,
        .TIMEDOUT => error.Timeout,
        .ACCES => error.AccessDenied,
        .NETDOWN => error.NetworkDown,
        else => error.Unexpected,
    };
}

fn boundedPollTimeout(
    original_io: std.Io,
    deadline: ?std.Io.Clock.Timestamp,
) std.Io.net.IpAddress.ConnectError!i32 {
    const cancellation_poll_ms: i64 = 25;
    const value = if (deadline) |timestamp| blk: {
        const remaining_ms = timestamp.durationFromNow(original_io).raw.toMilliseconds();
        if (remaining_ms <= 0) return error.Timeout;
        break :blk @min(remaining_ms, cancellation_poll_ms);
    } else cancellation_poll_ms;
    return @intCast(@max(value, 1));
}

fn getSocketName(
    original_io: std.Io,
    fd: posix.fd_t,
    storage: *std.Io.Threaded.PosixAddress,
    addr_len: *posix.socklen_t,
) std.Io.net.IpAddress.ConnectError!void {
    while (true) {
        try original_io.vtable.checkCancel(original_io.userdata);
        switch (posix.errno(posix.system.getsockname(fd, &storage.any, addr_len))) {
            .SUCCESS => return,
            .INTR => continue,
            .NOBUFS => return error.SystemResources,
            else => return error.Unexpected,
        }
    }
}

test "threaded connector accepts already-connected completion" {
    try std.testing.expectEqual(
        ConnectDisposition.connected,
        classifyConnectErrno(.ISCONN).?,
    );
    try std.testing.expectEqual(
        ConnectDisposition.pending,
        classifyConnectErrno(.INPROGRESS).?,
    );
    try std.testing.expect(classifyConnectErrno(.CONNREFUSED) == null);
    try connectError(.SUCCESS);
    try std.testing.expectError(error.ConnectionRefused, connectError(.CONNREFUSED));
}

test "threaded connector retries only transient local address failure before sending" {
    const Fixture = struct {
        threadlocal var attempts: usize = 0;
        fn dial(_: std.Io, _: *const std.Io.net.IpAddress, _: std.Io.net.IpAddress.ConnectOptions, _: ?std.Io.Clock.Timestamp) std.Io.net.IpAddress.ConnectError!std.Io.net.Socket {
            attempts += 1;
            return if (attempts == 1) error.AddressUnavailable else error.ConnectionRefused;
        }
    };
    var address: std.Io.net.IpAddress = undefined;
    Fixture.attempts = 0;
    try std.testing.expectError(error.ConnectionRefused, connectWithLocalBackoff(std.testing.io, &address, .{ .mode = .stream }, Fixture.dial));
    try std.testing.expectEqual(@as(usize, 2), Fixture.attempts);
    Fixture.attempts = 0;
    try std.testing.expectError(error.AddressUnavailable, connectWithLocalBackoff(std.testing.io, &address, .{ .mode = .stream, .timeout = .{ .duration = .{ .raw = .fromMilliseconds(1), .clock = .awake } } }, Fixture.dial));
    try std.testing.expectEqual(@as(usize, 1), Fixture.attempts);
}
