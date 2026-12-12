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

//! Open the persistent QuePaxa consensus journal through the storage owner.
const std = @import("std");
const wal = @import("../storage/wal_runtime.zig");

pub fn open(path: [*:0]const u8, config: anytype, pending: bool) !wal.WAL {
    const keyring_path = (try keyringPath("ANTFLY_QUEPAXA_WAL_KEYRING")) orelse
        return wal.WAL.open(path, wal.WalOptions{ .backend = .lsm });
    var buffer: [192]u8 = undefined;
    return wal.WAL.open(path, wal.WalOptions{
        .backend = .lsm,
        .directory_keyring = .{
            .owner = try directoryOwner(&buffer, "quepaxa-wal", config),
            .keyring_path = keyring_path,
            .create_if_missing = pending,
        },
    });
}

pub fn keyringPath(variable: [:0]const u8) !?[]const u8 {
    const path = @import("antfly_platform").env.getenvSlice(variable) orelse return null;
    if (path.len == 0) return error.InvalidConfiguration;
    return path;
}

pub fn directoryOwner(buffer: []u8, comptime purpose: []const u8, config: anytype) ![]const u8 {
    const incarnation = config.incarnation orelse return error.InvalidReplicaEnrollment;
    const scope = std.fmt.bytesToHex(incarnation, .lower);
    return std.fmt.bufPrint(buffer, purpose ++ "/{s}/{d}/{d}/{d}/{d}", .{
        &scope, config.application, config.group, config.epoch, config.node,
    });
}
