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
    const keyring_path = @import("antfly_platform").env.getenvSlice("ANTFLY_QUEPAXA_WAL_KEYRING") orelse
        return wal.WAL.open(path, wal.WalOptions{ .backend = .lsm });
    if (keyring_path.len == 0) return error.InvalidConfiguration;
    const incarnation = config.incarnation orelse return error.InvalidReplicaEnrollment;
    const scope = std.fmt.bytesToHex(incarnation, .lower);
    var buffer: [192]u8 = undefined;
    const owner = try std.fmt.bufPrint(&buffer, "quepaxa-wal/{s}/{d}/{d}/{d}/{d}", .{
        &scope, config.application, config.group, config.epoch, config.node,
    });
    return wal.WAL.open(path, wal.WalOptions{
        .backend = .lsm,
        .directory_keyring = .{
            .owner = owner,
            .keyring_path = keyring_path,
            .create_if_missing = pending,
        },
    });
}
