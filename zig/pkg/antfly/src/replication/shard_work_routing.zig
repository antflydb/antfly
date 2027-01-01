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

//! Internal discovery of a committed work assignment on a placed QuePaxa shard.
const operation = @import("antfly_local_sources").api_operation;
pub const Token = @import("../data/quepaxa_work.zig").Token;

pub const suffix = "/quepaxa/work-owner";
pub const max_request_bytes = 1024;
pub const max_response_bytes = 1024;

pub const Request = struct {
    metadata_group: u64,
    metadata_incarnation: [32]u8,
    table_id: u64,
    node: u64,
    placement_version: u64,
    retained_merge: ?u64 = null,
    minimum_decoder_version: ?u16 = null,

    pub fn jsonStringify(self: Request, writer: anytype) !void {
        try @import("../metadata/initial_placement.zig").writePlacementJson(self, writer, &.{ "retained_merge", "minimum_decoder_version" });
    }
};

pub const Assignment = struct {
    placement: Request,
    token: Token.Encoded,
};

pub const Port = struct {
    ptr: *anyopaque,
    resolve_fn: @FieldType(VTable, "resolve"),
    boundary_dispatch: Boundary.Dispatch = Boundary.local_dispatch,

    const VTable = struct {
        resolve: *const fn (*anyopaque, u64, Request, operation.RequestContext) anyerror!Token.Encoded,
    };
    const Boundary = @import("antfly_local_sources").runtime_callback_abi.Boundary(VTable);

    pub fn resolve(self: Port, group: u64, request: Request, context: operation.RequestContext) !Token.Encoded {
        return Boundary.call("resolve", self.boundary_dispatch, self.resolve_fn, .{ self.ptr, group, request, context });
    }
};
