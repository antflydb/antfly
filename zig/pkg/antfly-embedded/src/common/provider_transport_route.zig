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

const std = @import("std");
const builtin = @import("builtin");
const Route = @import("httpx").EquivalentRoute;

// Read the node operator's assertion once. Stable storage also keeps pooled
// transports independent of the lifetime of an embedding entry or reload.
const State = enum(u8) { unread, invalid, ready };
var state = std.atomic.Value(State).init(.unread);
var mutex: std.atomic.Mutex = .unlocked;
var storage: [4096]u8 = undefined;
var route: ?Route = null;

pub fn configured() !?Route {
    if (comptime !builtin.link_libc or builtin.os.tag == .wasi or builtin.os.tag == .freestanding) return null;
    switch (state.load(.acquire)) {
        .ready => return route,
        .invalid => return error.InvalidEquivalentRoute,
        .unread => {},
    }
    while (!mutex.tryLock()) std.atomic.spinLoopHint();
    defer mutex.unlock();
    if (state.load(.monotonic) == .unread) {
        errdefer state.store(.invalid, .release);
        if (std.c.getenv("ANTFLY_PROVIDER_EQUIVALENT_ROUTE")) |raw| {
            const value = std.mem.span(raw);
            if (value.len > storage.len) return error.InvalidEquivalentRoute;
            @memcpy(storage[0..value.len], value);
            var fields = std.mem.tokenizeAny(u8, storage[0..value.len], " \t");
            const logical = fields.next() orelse return error.InvalidEquivalentRoute;
            const transport = fields.next() orelse return error.InvalidEquivalentRoute;
            if (fields.next() != null) return error.InvalidEquivalentRoute;
            route = try Route.init(logical, transport);
        }
        state.store(.ready, .release);
    }
    if (state.load(.monotonic) == .invalid) return error.InvalidEquivalentRoute;
    return route;
}

// Antfly adapters append /ai/v1 to a bare origin. Keep deployment prefixes
// exact, since adapters need not normalize an arbitrary path the same way.
fn selectsTransport(endpoint: []const u8, transport: []const u8) bool {
    const base = std.mem.trimEnd(u8, endpoint, "/");
    if (std.mem.eql(u8, base, transport)) return true;
    if (!std.mem.startsWith(u8, base, "https://") or std.mem.indexOfScalarPos(u8, base, "https://".len, '/') != null) return false;
    return std.mem.startsWith(u8, transport, base) and std.mem.eql(u8, transport[base.len..], "/ai/v1");
}

/// Admission may pin an omitted URL only when every supported default source
/// agrees with the operator's physical deployment. Stay conservative on a
/// linked or environment override; replicas never consult this during replay.
pub fn managedDefault(endpoint: ?[]const u8, linked: bool) !?Route {
    if (linked) return null;
    const default = endpoint orelse return null;
    const binding = (try configured()) orelse return null;
    if (!selectsTransport(default, binding.transport)) return null;
    if (comptime builtin.link_libc and builtin.os.tag != .wasi and builtin.os.tag != .freestanding) {
        if (std.c.getenv("ANTFLY_INFERENCE_URL")) |raw| {
            const value = std.mem.span(raw);
            if (value.len != 0 and !selectsTransport(value, binding.transport)) return null;
        }
    }
    return binding;
}

test "provider clients share the same operator route over their lifetimes" {
    const first = try configured();
    const next = try configured();
    if (first) |binding| {
        try std.testing.expectEqualStrings(binding.logical, next.?.logical);
        try std.testing.expectEqualStrings(binding.transport, next.?.transport);
    } else try std.testing.expect(next == null);
}

test "only an equivalent managed default can replace an omitted API base" {
    try std.testing.expect(selectsTransport("https://private.test/", "https://private.test/ai/v1"));
    try std.testing.expect(!selectsTransport("https://private.test", "https://private.test/other/ai/v1"));
    try std.testing.expect(!selectsTransport("https://private.test/tenant", "https://private.test/tenant/ai/v1"));
}
