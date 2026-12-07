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

//! Authenticated internal data-node transport for a managed point read.
const std = @import("std");
const local = @import("antfly_local_sources");
const birth = @import("../metadata/managed_table_birth.zig");
const Context = local.api_operation.RequestContext;
const Binding = local.common_config.primary_key_policy.SnapshotBinding;
const maximum_token_bytes = local.storage_lite_protected_documents.principal_authority.maximum_token_bytes;

pub const read_path = @import("../internal/routes.zig").managed_point_read;
pub const max_request_bytes = 32 * 1024;
pub const max_response_bytes = 512 * 1024;

pub const Request = struct {
    lookup: birth.PointRouteRequest,
    expected: Binding,
    grant: []u8,
    minimum_index: u64 = 0,
    decrypt: bool = false,

    fn validate(self: Request) !void {
        try self.lookup.target.validate();
        if (self.grant.len == 0 or self.grant.len > maximum_token_bytes) return error.Forbidden;
        self.expected.validate() catch return error.InvalidCatalogMutation;
        if (!local.common_group_ids.isDataGroupId(self.expected.group_id)) return error.InvalidCatalogMutation;
        var key: [birth.PointRouteRequest.max_key_bytes]u8 = undefined;
        _ = try self.lookup.key(&key);
    }
};

pub const Port = struct {
    ptr: *anyopaque,
    read_fn: *const fn (*anyopaque, std.mem.Allocator, Request, Context) anyerror!?[]u8,
};

pub fn execute(port: ?Port, a: std.mem.Allocator, body: []const u8, context: Context) !?[]u8 {
    if (body.len == 0 or body.len > max_request_bytes) return error.InvalidCatalogMutation;
    var request = std.json.parseFromSlice(Request, a, body, .{ .allocate = .alloc_always }) catch |err| switch (err) {
        error.OutOfMemory => return error.OutOfMemory,
        else => return error.InvalidCatalogMutation,
    };
    defer request.deinit();
    defer std.crypto.secureZero(u8, request.value.grant);
    try request.value.validate();
    try context.ensureActive();
    const read = port orelse return error.ReadUnavailable;
    return read.read_fn(read.ptr, a, request.value, context);
}

const magic = "AFMREAD1";
const header_len = magic.len + 8;
const missing = std.math.maxInt(u32);

pub const Row = struct {
    json: []const u8,
    private_value: ?[]const u8,

    pub fn encode(self: Row, a: std.mem.Allocator) ![]u8 {
        const private = self.private_value orelse "";
        if (self.json.len == 0 or self.json.len > max_response_bytes - header_len or
            private.len > max_response_bytes - header_len - self.json.len) return error.InvalidManagedReadResult;
        const output = try a.alloc(u8, header_len + self.json.len + private.len);
        @memcpy(output[0..magic.len], magic);
        std.mem.writeInt(u32, output[magic.len..][0..4], @intCast(self.json.len), .big);
        std.mem.writeInt(u32, output[magic.len..][4..8], if (self.private_value != null) @intCast(private.len) else missing, .big);
        @memcpy(output[header_len..][0..self.json.len], self.json);
        @memcpy(output[header_len + self.json.len ..], private);
        return output;
    }

    pub fn decode(bytes: []const u8) !Row {
        if (bytes.len < header_len or bytes.len > max_response_bytes or !std.mem.startsWith(u8, bytes, magic))
            return error.InvalidManagedReadResult;
        const json_len = std.mem.readInt(u32, bytes[magic.len..][0..4], .big);
        const private_len = std.mem.readInt(u32, bytes[magic.len..][4..8], .big);
        const body = bytes[header_len..];
        if (json_len == 0 or json_len > body.len or body.len - json_len != (if (private_len == missing) @as(u32, 0) else private_len))
            return error.InvalidManagedReadResult;
        return .{
            .json = body[0..json_len],
            .private_value = if (private_len == missing) null else body[json_len..],
        };
    }
};
