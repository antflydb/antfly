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

//! Immutable decision by the source metadata group for an empty agent namespace.
const std = @import("std");
const identity = @import("antfly_local_sources").metadata_incarnation;

pub const Grant = struct {
    metadata_group: u64,
    metadata_incarnation: identity.MetadataClusterIncarnation,
    agent_group: u64,
    agent_incarnation: identity.MetadataClusterIncarnation,

    // The physical row is included in job-state snapshots. Ordinary job keys
    // cannot contain '!', so a pre-upgrade CAS cannot create or replace it.
    pub const key = "!agent-placement-v1";
    pub const size = 80;

    fn validate(self: Grant) !void {
        if (self.metadata_group == 0 or self.agent_group == 0 or
            !identity.isValid(self.metadata_incarnation) or !identity.isValid(self.agent_incarnation))
            return error.InvalidAgentPlacement;
    }

    pub fn encode(self: Grant) ![size]u8 {
        try self.validate();
        var bytes: [size]u8 = undefined;
        std.mem.writeInt(u64, bytes[0..8], self.metadata_group, .big);
        bytes[8..40].* = self.metadata_incarnation;
        std.mem.writeInt(u64, bytes[40..48], self.agent_group, .big);
        bytes[48..80].* = self.agent_incarnation;
        return bytes;
    }

    pub fn decode(bytes: []const u8) !Grant {
        if (bytes.len != size) return error.InvalidAgentPlacement;
        const self: Grant = .{
            .metadata_group = std.mem.readInt(u64, bytes[0..8], .big),
            .metadata_incarnation = bytes[8..40].*,
            .agent_group = std.mem.readInt(u64, bytes[40..48], .big),
            .agent_incarnation = bytes[48..80].*,
        };
        try self.validate();
        return self;
    }
};
