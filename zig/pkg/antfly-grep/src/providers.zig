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

//! Destination profiles for the common Decisions contract. Jev routing belongs
//! in the Antfly inference gateway, not in client-specific wire adapters.
const std = @import("std");
pub const Provider = struct { id: []const u8, label: []const u8, endpoint: []const u8, model: ?[]const u8 = null, protocol: enum { antfly, decisions, local } };
pub const catalog = [_]Provider{
    .{ .id = "antfly", .label = "Antfly", .endpoint = "http://127.0.0.1:8080/ai/v1/decisions", .protocol = .antfly },
    .{ .id = "openai", .label = "OpenAI", .endpoint = "https://api.openai.com/v1/decisions", .model = "gpt-6-luna", .protocol = .decisions },
    .{ .id = "local", .label = "Local inference", .endpoint = "", .protocol = .local },
    .{ .id = "custom", .label = "Custom Decisions endpoint", .endpoint = "", .protocol = .decisions },
};
pub fn decisionEndpoint(allocator: std.mem.Allocator, endpoint: []const u8) ![]const u8 {
    const uri = try validatedUri(endpoint);
    const path = std.mem.trimEnd(u8, uri.path.percent_encoded, "/");
    const base = std.mem.trimEnd(u8, endpoint, "/");
    if (std.mem.endsWith(u8, path, "/decisions") or std.mem.endsWith(u8, path, "/decide")) return base;
    return std.fmt.allocPrint(allocator, "{s}/decisions", .{base});
}

test "decision endpoint accepts both spellings" {
    for ([_][]const u8{ "https://example.org/ai/v1/decisions", "https://example.org/ai/v1/decide" }) |endpoint| {
        try std.testing.expectEqualStrings(endpoint, try decisionEndpoint(std.testing.allocator, endpoint));
    }
}

test "decision endpoint distinguishes host names from paths" {
    const a = std.testing.allocator;
    for ([_][2][]const u8{
        .{ "https://decide", "https://decide/decisions" },
        .{ "https://decisions/", "https://decisions/decisions" },
        .{ "https://decide/api/", "https://decide/api/decisions" },
    }) |case| {
        const endpoint = try decisionEndpoint(a, case[0]);
        defer a.free(endpoint);
        try std.testing.expectEqualStrings(case[1], endpoint);
    }
    try std.testing.expectEqualStrings("https://decide/api/decide", try decisionEndpoint(a, "https://decide/api/decide/"));
    try std.testing.expectError(error.InvalidProviderEndpoint, decisionEndpoint(a, "https://example.org/decide?secret=value"));
}

pub fn get(id: []const u8) ?Provider {
    for (catalog) |provider| if (std.mem.eql(u8, id, provider.id)) return provider;
    return null;
}
pub fn removed(id: []const u8) bool {
    for ([_][]const u8{ "typesafe", "vercel", "openrouter", "opencode" }) |old| if (std.mem.eql(u8, id, old)) return true;
    return false;
}
pub fn validateCustom(endpoint: []const u8) !void {
    _ = try validatedUri(endpoint);
}

fn validatedUri(endpoint: []const u8) !std.Uri {
    const uri = std.Uri.parse(endpoint) catch return error.InvalidProviderEndpoint;
    if (uri.user != null or uri.password != null or uri.query != null or uri.fragment != null or uri.host == null) return error.InvalidProviderEndpoint;
    const host = uri.host.?.percent_encoded;
    const local = std.ascii.eqlIgnoreCase(host, "localhost") or std.mem.eql(u8, host, "127.0.0.1") or std.mem.eql(u8, host, "[::1]");
    if (!std.ascii.eqlIgnoreCase(uri.scheme, "https") and !(std.ascii.eqlIgnoreCase(uri.scheme, "http") and local)) return error.InvalidProviderEndpoint;
    return uri;
}
