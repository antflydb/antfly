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

//! Access tokens shared by short-lived credential sources in one process.

const std = @import("std");
const builtin = @import("builtin");
const platform = @import("antfly_platform");
const httpx = @import("httpx");

const Allocator = std.mem.Allocator;

/// Token issuers have a separate trust boundary from object endpoints.
/// A CA path is borrowed for the lifetime of the token source.
pub const TransportPolicy = struct {
    minimum: httpx.tls.KeyExchangePolicy = .hybrid_on_tls,
    ca_file: ?[]const u8 = null,

    pub fn forIssuer(self: TransportPolicy, comptime provider: []const u8) !httpx.ClientConfig {
        return self.resolve(platform.env.getenvSlice("ANTFLY_" ++ provider ++ "_AUTH_TLS_KEY_EXCHANGE"), platform.env.getenvSlice("ANTFLY_" ++ provider ++ "_AUTH_TLS_CA_FILE"));
    }

    fn resolve(self: TransportPolicy, minimum: ?[]const u8, ca_file: ?[]const u8) !httpx.ClientConfig {
        const Policy = httpx.tls.KeyExchangePolicy;
        const required = if (minimum) |value| std.meta.stringToEnum(Policy, value) orelse return error.TlsKeyExchangePolicyMismatch else Policy.hybrid_on_tls;
        const bundle = self.ca_file orelse ca_file;
        if (bundle) |path| if (!std.fs.path.isAbsolute(path)) return error.InvalidCaFilePath;
        const floor = if (bundle != null) Policy.require_hybrid else Policy.hybrid_on_tls;
        return .{
            .tls_key_exchange = @fromBackingInt(@max(@backingInt(floor), @backingInt(self.minimum), @backingInt(required))),
            .tls_ca_file = bundle,
            .redirect_policy = .noFollow(),
            .cookies_enabled = false,
        };
    }
};

pub fn freeSensitive(alloc: Allocator, bytes: []u8) void {
    std.crypto.secureZero(u8, bytes);
    alloc.free(bytes);
}

pub const AccessToken = struct {
    value: []u8,
    expires_at_s: u64,

    pub fn deinit(self: *AccessToken, alloc: Allocator) void {
        freeSensitive(alloc, self.value);
        self.* = undefined;
    }
};

/// One identity's token and refresh ownership.
pub const TokenSlot = struct {
    alloc: Allocator,
    mutex: std.atomic.Mutex = .unlocked,
    cached: ?AccessToken = null,
    refreshing: bool = false,

    pub fn lock(self: *TokenSlot) void {
        while (!self.mutex.tryLock()) platform.time.yieldNow();
    }

    pub fn clear(self: *TokenSlot) void {
        if (self.cached) |*token| token.deinit(self.alloc);
        self.cached = null;
    }
};

/// Tokens keyed by a digest of the whole identity, so short-lived clients (one
/// per fetched document) do not each request a token. Idle slots are kept until
/// another identity needs the space.
pub const SharedTokens = struct {
    pub const Key = [std.crypto.hash.sha2.Sha256.digest_length]u8;
    const Entry = struct {
        key: Key = undefined,
        used: bool = false,
        references: usize = 0,
        slot: TokenSlot = .{ .alloc = shared_allocator },
    };

    mutex: std.atomic.Mutex = .unlocked,
    entries: [64]Entry = @splat(.{}),

    fn lock(self: *SharedTokens) void {
        while (!self.mutex.tryLock()) platform.time.yieldNow();
    }

    /// Never reuse a token obtained through a weaker exchange. A private
    /// bundle can change in place, so cache that token only on its source.
    pub fn acquireForIssuer(self: *SharedTokens, provider: []const u8, identity: Key, config: httpx.ClientConfig) ?*TokenSlot {
        if (config.tls_ca_file != null) return null;
        var digest = std.crypto.hash.sha2.Sha256.init(.{});
        updateField(&digest, "antfly/issuer-token/v1");
        updateField(&digest, provider);
        updateField(&digest, @tagName(config.tls_key_exchange));
        digest.update(&identity);
        return self.acquire(digest.finalResult());
    }

    /// Null when every slot belongs to a live source.
    pub fn acquire(self: *SharedTokens, key: Key) ?*TokenSlot {
        self.lock();
        defer self.mutex.unlock();
        var free: ?*Entry = null;
        for (&self.entries) |*entry| {
            if (entry.used and std.mem.eql(u8, &entry.key, &key)) {
                entry.references += 1;
                return &entry.slot;
            }
            if (entry.references != 0) continue;
            if (free == null or expiry(entry) < expiry(free.?)) free = entry;
        }
        const entry = free orelse return null;
        entry.slot.clear();
        entry.key = key;
        entry.used = true;
        entry.references = 1;
        return &entry.slot;
    }

    pub fn release(self: *SharedTokens, slot: *TokenSlot) void {
        const entry: *Entry = @fieldParentPtr("slot", slot);
        self.lock();
        defer self.mutex.unlock();
        entry.references -= 1;
    }

    fn expiry(entry: *const Entry) u64 {
        return if (entry.slot.cached) |token| token.expires_at_s else 0;
    }

    /// Free every token. Only for a table that no source uses.
    pub fn deinit(self: *SharedTokens) void {
        for (&self.entries) |*entry| entry.slot.clear();
        self.* = undefined;
    }
};

const shared_allocator = if (builtin.single_threaded) std.heap.page_allocator else std.heap.smp_allocator;
pub var process: SharedTokens = .{};

/// Length-prefixed, so adjacent fields cannot run together.
pub fn updateField(hasher: *std.crypto.hash.sha2.Sha256, value: []const u8) void {
    var length: [8]u8 = undefined;
    std.mem.writeInt(u64, &length, value.len, .little);
    hasher.update(&length);
    hasher.update(value);
}

test "full token tables evict only idle identities" {
    var table: SharedTokens = .{};
    defer table.deinit();
    var key: SharedTokens.Key = @splat(0);
    const first = table.acquire(key).?;
    first.cached = .{ .value = try first.alloc.dupe(u8, "token"), .expires_at_s = 100 };
    for (1..table.entries.len) |index| {
        key[0] = @intCast(index);
        try std.testing.expect(table.acquire(key).? != first);
    }
    key[0] = 200;
    try std.testing.expect(table.acquire(key) == null);
    table.release(first);
    const reused = table.acquire(key).?;
    try std.testing.expect(reused == first and reused.cached == null);
}

test "issuer policy separates cached tokens and private trust roots" {
    const policy: TransportPolicy = .{};
    const defaults = try policy.resolve("compatible", null);
    try std.testing.expectEqual(httpx.tls.KeyExchangePolicy.hybrid_on_tls, defaults.tls_key_exchange);
    const strict = try policy.resolve("require_mlkem1024_mldsa87", null);
    try std.testing.expectEqual(httpx.tls.KeyExchangePolicy.require_mlkem1024_mldsa87, strict.tls_key_exchange);
    const private = try policy.resolve(null, "/run/issuer.pem");
    try std.testing.expect(private.tls_key_exchange.requiresTls());
    try std.testing.expectError(error.InvalidCaFilePath, policy.resolve(null, "relative.pem"));
    try std.testing.expectError(error.TlsKeyExchangePolicyMismatch, policy.resolve("unknown", null));
    var table: SharedTokens = .{};
    defer table.deinit();
    const identity: SharedTokens.Key = @splat(1);
    const first = table.acquireForIssuer("google", identity, defaults).?;
    defer table.release(first);
    const second = table.acquireForIssuer("google", identity, strict).?;
    defer table.release(second);
    const same = table.acquireForIssuer("google", identity, strict).?;
    defer table.release(same);
    const other = table.acquireForIssuer("azure", identity, strict).?;
    defer table.release(other);
    try std.testing.expect(first != second and same == second and other != second);
    try std.testing.expect(table.acquireForIssuer("google", identity, private) == null);
}
