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
const connector = @import("antfly_runtime_abi").threaded_connect;

// Every compilation unit owns its Zig error table. Construct the outbound
// vtable in the calling unit rather than retaining the table of the archive
// that allocated Threaded. Runtime data can be shared; raw error-returning
// function pointers cannot be shared without a boundary adapter.
const local_network_vtable: std.Io.VTable = blk: {
    var table = std.Io.Threaded.global_single_threaded.io().vtable.*;
    table.netConnectIp = connector.netConnectIp;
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

test "threaded connector accepts already-connected completion" {
    try std.testing.expectEqual(
        connector.ConnectDisposition.connected,
        connector.classifyConnectErrno(.ISCONN).?,
    );
    try std.testing.expectEqual(
        connector.ConnectDisposition.pending,
        connector.classifyConnectErrno(.INPROGRESS).?,
    );
    try std.testing.expect(connector.classifyConnectErrno(.CONNREFUSED) == null);
    try connector.connectError(.SUCCESS);
    try std.testing.expectError(error.ConnectionRefused, connector.connectError(.CONNREFUSED));
    try std.testing.expectError(error.ConnectionResetByPeer, connector.connectError(.CONNABORTED));
    try std.testing.expectError(error.AccessDenied, connector.connectError(.PERM));
    try std.testing.expect(connector.classifyConnectErrno(.AGAIN) == null);
    try std.testing.expectError(error.WouldBlock, connector.connectError(.AGAIN));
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
    try std.testing.expectError(error.ConnectionRefused, connector.connectWithLocalBackoff(std.testing.io, &address, .{ .mode = .stream }, Fixture.dial));
    try std.testing.expectEqual(@as(usize, 2), Fixture.attempts);
    Fixture.attempts = 0;
    try std.testing.expectError(error.AddressUnavailable, connector.connectWithLocalBackoff(std.testing.io, &address, .{ .mode = .stream, .timeout = .{ .duration = .{ .raw = .fromMilliseconds(1), .clock = .awake } } }, Fixture.dial));
    try std.testing.expectEqual(@as(usize, 1), Fixture.attempts);
}
