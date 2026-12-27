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

//! The role tags are part of the persisted API workflow owner identity.
const std = @import("std");
const local = @import("antfly_local_sources");

pub const Role = enum {
    join,
    artifact_reprocess,
    document,
    research,
    retrieval,
    repair,
    restore,

    /// Stable across relocation. Each role gets its own envelope and data
    /// key even when two stores share the same provider and session root.
    pub fn owner(role: Role, session_owner: []const u8) [64]u8 {
        var hash = std.crypto.hash.sha2.Sha256.init(.{});
        hash.update("antfly/api-workflow/v1/");
        hash.update(@tagName(role));
        hash.update("/");
        hash.update(session_owner);
        return std.fmt.bytesToHex(hash.finalResult(), .lower);
    }
};

pub fn encrypt(a: std.mem.Allocator, io: std.Io, path: []const u8, session_owner: []const u8, role: Role, keyring: []const u8) ![]u8 {
    try local.common_secret_contract.validateName(session_owner);
    const absolute = try std.Io.Dir.cwd().realPathFileAlloc(io, path, a);
    defer a.free(absolute);
    const binding = role.owner(session_owner);
    return @import("session_directory.zig").enrollStopped(a, io, absolute, &binding, keyring, &.{null});
}
