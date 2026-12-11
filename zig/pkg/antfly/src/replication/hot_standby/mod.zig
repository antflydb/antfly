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

//! Shared hot-standby replication and deployment fencing.
pub const primary = @import("primary.zig");
pub const standby = @import("standby.zig");
pub const fencing = @import("fencing.zig");
pub const promotion = @import("promotion.zig");
pub const rejoin = @import("rejoin.zig");
pub const session = @import("session.zig");
pub const read_gate = @import("read_gate.zig");
pub const write_gate = @import("write_gate.zig");
pub const replication_api = @import("replication_api.zig");
pub const replay_floor = @import("replay_floor.zig");
pub const durability_policy = @import("durability_policy.zig");
pub const sync_wait = @import("sync_wait.zig");
pub const commit_gate = @import("commit_gate.zig");
