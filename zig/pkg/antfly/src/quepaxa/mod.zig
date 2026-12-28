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

//! Antfly host adapters for the QuePaxa library.
const std = @import("std");
pub const PeerListener = @import("httpx_runtime.zig").Runtime;
pub const peer_route = @import("router.zig").peer_route;
const transport = @import("../common/http/mod.zig");

/// Replica startup must unwind its WAL and projection if transport setup fails.
pub fn initPeerExecutor(executor: *transport.StdHttpExecutor, alloc: std.mem.Allocator, frame_limit: usize) !void {
    try executor.initInPlaceFallible(alloc, try @import("../replication/transport/mod.zig").peerHttpExecutorConfig(.{
        .resolve_before_connect = true,
        .keep_alive = true,
        .reuse_resolved_connections = true,
        .concurrent_resolved_pool = true,
        .max_response_bytes = frame_limit,
    }));
}

pub const Peer = @import("peer.zig").Peer;
pub const Router = @import("router.zig").Router;
pub const Follower = @import("follower.zig").Follower;
pub const Genesis = @import("genesis.zig").Genesis;
pub const Apply = @import("apply.zig").QuePaxaApply;
pub const CheckpointedApply = @import("checkpoint.zig").CheckpointedApply;

pub const testing = struct {
    pub const SelectorFault = @import("selector_fault.zig");
};
