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

//! Outbound connector shared by native network lanes and executor borrows.
//! A connect interrupted by cancellation can complete before the retry.
//! Treat ISCONN as completion and check cancellation during bounded waits.
const std = @import("std");
const native_os = @import("builtin").os.tag;
const posix = std.posix;

pub const ConnectDisposition = enum {
    connected,
    pending,
};

pub fn classifyConnectErrno(err: posix.E) ?ConnectDisposition {
    return switch (err) {
        .SUCCESS, .ISCONN => .connected,
        .INPROGRESS, .ALREADY => .pending,
        else => null,
    };
}

pub fn netConnectIp(
    userdata: ?*anyopaque,
    address: *const std.Io.net.IpAddress,
    options: std.Io.net.IpAddress.ConnectOptions,
) std.Io.net.IpAddress.ConnectError!std.Io.net.Socket {
    if (!std.options.networking or native_os == .freestanding) return error.NetworkDown;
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
pub fn connectWithLocalBackoff(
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
    const socket: std.Io.net.Socket = .{ .handle = socket_fd, .address = undefined };
    errdefer socket.close(original_io);

    const nonblocking = @as(usize, 1 << @bitOffsetOf(posix.O, "NONBLOCK"));
    if (std.Io.Threaded.socket_flags_unsupported)
        _ = try descriptorFlags(original_io, socket_fd, posix.F.SETFD, posix.FD_CLOEXEC);
    const flags = try descriptorFlags(original_io, socket_fd, posix.F.GETFL, 0);
    if (std.Io.Threaded.socket_flags_unsupported)
        _ = try descriptorFlags(original_io, socket_fd, posix.F.SETFL, flags | nonblocking);

    var storage: std.Io.Threaded.PosixAddress = undefined;
    var addr_len = std.Io.Threaded.addressToPosix(address, &storage);
    while (true) {
        try original_io.checkCancel();
        if (deadline != null) _ = try boundedPollTimeout(original_io, deadline);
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
    _ = try descriptorFlags(original_io, socket_fd, posix.F.SETFL, flags & ~nonblocking);
    try getSocketName(original_io, socket_fd, &storage, &addr_len);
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
    // Set close-on-exec atomically wherever supported. The descriptor must
    // not leak to a process spawned concurrently with this connect.
    const flags = mode | if (std.Io.Threaded.socket_flags_unsupported) 0 else posix.SOCK.CLOEXEC | posix.SOCK.NONBLOCK;
    while (true) {
        try original_io.checkCancel();
        const rc = posix.system.socket(family, flags, protocol);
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

fn descriptorFlags(
    original_io: std.Io,
    fd: posix.fd_t,
    command: @TypeOf(posix.F.SETFD),
    flags: usize,
) std.Io.net.IpAddress.ConnectError!usize {
    while (true) {
        try original_io.checkCancel();
        const rc = posix.system.fcntl(fd, command, flags);
        switch (posix.errno(rc)) {
            .SUCCESS => return @intCast(rc),
            .INTR => continue,
            else => return error.Unexpected,
        }
    }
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
        try original_io.checkCancel();
        const timeout_ms = try boundedPollTimeout(original_io, deadline);
        poll_fds[0].revents = 0;
        // std.posix.poll retries EINTR with the original timeout. Recheck
        // cancellation and the remaining deadline on every interruption.
        const rc = posix.system.poll(&poll_fds, 1, timeout_ms);
        switch (posix.errno(rc)) {
            .SUCCESS => if (rc == 0) continue,
            .INTR => continue,
            .NOMEM => return error.SystemResources,
            else => return error.Unexpected,
        }
        if (poll_fds[0].revents & posix.POLL.NVAL != 0) return error.Unexpected;
        return connectError(try socketPendingError(original_io, fd));
    }
}

fn socketPendingError(
    original_io: std.Io,
    fd: posix.fd_t,
) std.Io.net.IpAddress.ConnectError!posix.E {
    while (true) {
        try original_io.checkCancel();
        var socket_error: c_int = 0;
        var value_len: posix.socklen_t = @sizeOf(c_int);
        const rc = posix.system.getsockopt(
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

pub fn connectError(err: posix.E) std.Io.net.IpAddress.ConnectError!void {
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
        .AGAIN => error.WouldBlock,
        .NETDOWN => error.NetworkDown,
        else => error.Unexpected,
    };
}

fn boundedPollTimeout(
    original_io: std.Io,
    deadline: ?std.Io.Clock.Timestamp,
) std.Io.net.IpAddress.ConnectError!i32 {
    const cancellation_poll_ms = 25;
    const timestamp = deadline orelse return cancellation_poll_ms;
    const ns = timestamp.durationFromNow(original_io).raw.toNanoseconds();
    if (ns <= 0) return error.Timeout;
    // A positive fraction of a millisecond still permits a readiness check.
    return @intCast(@min(cancellation_poll_ms, 1 + @divTrunc(ns - 1, std.time.ns_per_ms)));
}

fn getSocketName(
    original_io: std.Io,
    fd: posix.fd_t,
    storage: *std.Io.Threaded.PosixAddress,
    addr_len: *posix.socklen_t,
) std.Io.net.IpAddress.ConnectError!void {
    while (true) {
        try original_io.checkCancel();
        switch (posix.errno(posix.system.getsockname(fd, &storage.any, addr_len))) {
            .SUCCESS => return,
            .INTR => continue,
            .NOBUFS => return error.SystemResources,
            else => return error.Unexpected,
        }
    }
}
