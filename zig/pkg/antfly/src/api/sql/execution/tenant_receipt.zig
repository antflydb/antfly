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

//! Private idempotency record, shared by the coordinator and replay model.
const std = @import("std");
const Hash = std.crypto.hash.sha2.Sha256;
const S = []const u8;
pub const Receipt = struct {
    digest: [32]u8,
    rows: usize,

    pub fn init(request: S, scopes: []const S, rows: usize) Receipt {
        var hash = Hash.init(.{});
        hash.update("antfly/tenant-transaction/v1");
        field(&hash, request);
        for (scopes) |scope| field(&hash, scope);
        return .{ .digest = hash.finalResult(), .rows = rows };
    }
    fn field(hash: *Hash, value: S) void {
        var buf: [8]u8 = undefined;
        std.mem.writeInt(u64, &buf, value.len, .big);
        hash.update(&buf);
        hash.update(value);
    }
    pub fn validate(self: Receipt, requested: Receipt) error{VersionConflict}!void {
        if (self.rows != requested.rows or !std.meta.eql(self.digest, requested.digest)) return error.VersionConflict;
    }
};
