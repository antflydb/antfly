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

//! Durable owner generations are the original committed assignment indexes.
const std = @import("std");

pub const catalog_key = "quepaxa/catalog-owner-v1";

pub const Owner = struct {
    node: u64,
    generation: u64,
    previous: u64,

    pub fn encode(self: Owner) [24]u8 {
        var bytes: [24]u8 = undefined;
        std.mem.writeInt(u64, bytes[0..8], self.node, .big);
        std.mem.writeInt(u64, bytes[8..16], self.generation, .big);
        std.mem.writeInt(u64, bytes[16..24], self.previous, .big);
        return bytes;
    }

    pub fn decodePersisted(bytes: []const u8) !Owner {
        if (bytes.len != 24) return error.InvalidJobOwner;
        const holder: Owner = .{
            .node = std.mem.readInt(u64, bytes[0..8], .big),
            .generation = std.mem.readInt(u64, bytes[8..16], .big),
            .previous = std.mem.readInt(u64, bytes[16..24], .big),
        };
        if (holder.node == 0 or holder.generation <= holder.previous) return error.InvalidJobOwner;
        return holder;
    }

    pub fn decode(bytes: []const u8, prefix: u64, cfg: anytype) !Owner {
        const holder = try decodePersisted(bytes);
        if (holder.generation > prefix or
            (holder.isCurrent(cfg) and std.mem.indexOfScalar(u64, &cfg.members, holder.node) == null)) return error.InvalidJobOwner;
        return holder;
    }

    pub fn isCurrent(self: Owner, cfg: anytype) bool {
        const parent = cfg.parent orelse return true;
        return self.generation > parent.index;
    }
};
