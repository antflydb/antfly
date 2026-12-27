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

//! Model selection can change an adapter's model, never its input space
//! or the configured connection used to deliver requests.
const std = @import("std");

pub fn validName(id: []const u8) bool {
    if (id.len > 256 or std.mem.indexOf(u8, id, "..") != null) return false;
    var parts = std.mem.splitScalar(u8, id, '/');
    while (parts.next()) |part| {
        if (part.len == 0 or std.mem.eql(u8, part, ".")) return false;
        for (part) |c| if (!std.ascii.isAlphanumeric(c) and std.mem.indexOfScalar(u8, "._-@:", c) == null) return false;
    }
    return true;
}

pub fn sameConnection(current: []const u8, next: []const u8) bool {
    const prefix = "connections/";
    const sep = "/models/";
    if (!std.mem.startsWith(u8, current, prefix)) return !std.mem.startsWith(u8, next, prefix);
    // A connection is exactly one segment. Its name can itself be
    // "models", and the model that follows can contain more slashes.
    const rest = current[prefix.len..];
    const end = std.mem.indexOfScalar(u8, rest, '/') orelse return false;
    if (end == 0 or !std.mem.startsWith(u8, rest[end..], sep)) return false;
    const start = prefix.len + end + sep.len;
    return current.len > start and next.len > start and std.mem.startsWith(u8, next, current[0..start]);
}

/// Ignore null optionals emitted by typed clients. An embedding-based
/// decision can name a remote model directly without an embedder field.
pub fn compatible(adapter: std.json.Value) bool {
    if (adapter != .object) return false;
    inline for (.{ "embedder", "cascade", "embedding_options", "model_identity" }) |key| {
        if (adapter.object.get(key)) |value| if (value != .null) return false;
    }
    if (adapter.object.get("decision_method")) |method| {
        if (method != .string or (!std.mem.eql(u8, method.string, "typed") and !std.mem.eql(u8, method.string, "generated"))) return false;
    }
    return true;
}
