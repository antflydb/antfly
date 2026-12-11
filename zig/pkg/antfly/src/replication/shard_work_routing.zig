// Copyright 2026 Antfly, Inc.
// SPDX-License-Identifier: Apache-2.0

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

    pub fn jsonStringify(self: Request, writer: anytype) !void {
        try @import("../metadata/initial_placement.zig").writePlacementJson(self, writer, &.{"retained_merge"});
    }
};

pub const Assignment = struct {
    placement: Request,
    token: Token.Encoded,
};

pub const Port = struct {
    ptr: *anyopaque,
    resolve: *const fn (*anyopaque, u64, Request, operation.RequestContext) anyerror!Token.Encoded,
};
