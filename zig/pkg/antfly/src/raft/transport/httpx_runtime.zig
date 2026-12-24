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

const transport = @import("../../replication/transport/mod.zig");
const Routes = @import("routes.zig").Routes;
pub const AbsoluteExecutor = transport.AbsoluteExecutor;

/// This shared endpoint also hosts the QuePaxa peer router on data nodes.
pub const Runtime = transport.Listener(struct {
    pub const posts = [_][]const u8{ Routes.quepaxa_peer, Routes.raft_batch, Routes.snapshot_upload ++ "/:snapshot_id" };
    pub const gets = [_][]const u8{ Routes.health, Routes.capabilities, Routes.snapshot_fetch ++ "/:snapshot_id" };
    pub const headers = [_][]const u8{
        "x-antfly-raft-group-id",
        "x-antfly-raft-from-node-id",
        "x-antfly-raft-to-node-id",
        "x-antfly-raft-term",
    };
});
