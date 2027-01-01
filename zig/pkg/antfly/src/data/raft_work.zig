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

//! Node-local Raft publication authority. A fresh election or a remount
//! invalidates work, even if the same node owns the group again.
const std = @import("std");
const read = @import("antfly_local_sources").storage_read_consistency;
const Encoded = @import("kernel_owner_abi").ArtifactWorkToken;

pub const LocalWork = struct {
    term: u64,
    replica_epoch: u64,

    pub fn fromProof(proof: read.ReadSafetyBarrier.FrozenProof) !LocalWork {
        if (proof.quepaxa != null or proof.term == 0) return error.NotLeader;
        return .{ .term = proof.term, .replica_epoch = proof.local_mount orelse return error.NotLeader };
    }

    pub fn requireCurrent(self: LocalWork, current: ?LocalWork) !void {
        const active = current orelse return error.GroupLeaderUnavailable;
        if (!std.meta.eql(self, active)) return error.GroupLeaderUnavailable;
    }

    pub fn encode(group_id: u64, authority: LocalWork) Encoded {
        // The kernel only borrows these bytes and returns them to this host.
        var token: Encoded = @splat(0);
        token[0..8].* = "RAFTWORK".*;
        std.mem.writeInt(u64, token[8..16], group_id, .big);
        std.mem.writeInt(u64, token[16..24], authority.term, .big);
        std.mem.writeInt(u64, token[24..32], authority.replica_epoch, .big);
        return token;
    }

    pub fn decode(group_id: u64, token: Encoded) !LocalWork {
        const authority: LocalWork = .{
            .term = std.mem.readInt(u64, token[16..24], .big),
            .replica_epoch = std.mem.readInt(u64, token[24..32], .big),
        };
        if (group_id == 0 or authority.term == 0 or authority.replica_epoch == 0 or
            !std.mem.eql(u8, &encode(group_id, authority), &token)) return error.NotLeader;
        return authority;
    }
};
