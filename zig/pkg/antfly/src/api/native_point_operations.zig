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
const birth = @import("../metadata/native_primary_birth.zig");
const operation = @import("antfly_local_sources").api_operation;

pub const timeout_ms: u32 = 1_000;
pub const max_request_bytes = 8 * 1024;
pub const max_response_bytes = 16 * 1024 * 1024;
pub const version_header = "X-Antfly-Version";
pub const read_path = @import("../internal/routes.zig").native_primary_point_read;

pub const Request = struct {
    lookup: birth.PointRouteRequest,
    expected: birth.PointRoute.Binding,
    minimum_index: u64 = 0,
};

pub const Row = struct {
    json: []u8,
    version: u64,
};

pub const Port = struct {
    ptr: *anyopaque,
    read: *const fn (*anyopaque, std.mem.Allocator, Request, operation.RequestContext) anyerror!?Row,
};

pub const write_path = @import("../internal/routes.zig").native_primary_point_write;
pub const max_write_request_bytes = 8 * 1024 * 1024;

pub const WriteRequest = struct {
    lookup: birth.PointRouteRequest,
    expected: birth.PointRoute.Binding,
    writes: []const Put = &.{},
    deletes: []const []const u8 = &.{},

    pub const Put = struct {
        key: []const u8,
        json: []const u8,
    };
};

pub const WriteReceipt = struct {
    term: u64,
    index: u64,
};

pub const WritePort = struct {
    ptr: *anyopaque,
    write: *const fn (*anyopaque, std.mem.Allocator, WriteRequest, operation.RequestContext) anyerror!WriteReceipt,
};
