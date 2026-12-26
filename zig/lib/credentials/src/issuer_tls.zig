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
const httpx = @import("httpx");
const platform = @import("antfly_platform");

/// Token issuers have a separate trust boundary from object endpoints.
/// A CA path is borrowed for the lifetime of the token source.
pub const TransportPolicy = struct {
    /// Raises the issuer's own floor; it cannot lower it.
    minimum: httpx.tls.KeyExchangePolicy = .compatible,
    ca_file: ?[]const u8 = null,

    pub fn forIssuer(self: TransportPolicy, comptime provider: []const u8) !httpx.ClientConfig {
        // Microsoft Entra ID has no hybrid key exchange, so the common floor would
        // refuse every Azure login. A stricter setting still applies.
        const floor: httpx.tls.KeyExchangePolicy = if (comptime std.mem.eql(u8, provider, "AZURE")) .prefer_hybrid else .hybrid_on_tls;
        return self.resolveWithFloor(floor, platform.env.getenvSlice("ANTFLY_" ++ provider ++ "_AUTH_TLS_KEY_EXCHANGE"), platform.env.getenvSlice("ANTFLY_" ++ provider ++ "_AUTH_TLS_CA_FILE"));
    }

    pub fn resolve(self: TransportPolicy, minimum: ?[]const u8, ca_file: ?[]const u8) !httpx.ClientConfig {
        return self.resolveWithFloor(.hybrid_on_tls, minimum, ca_file);
    }

    fn resolveWithFloor(self: TransportPolicy, public_floor: httpx.tls.KeyExchangePolicy, minimum: ?[]const u8, ca_file: ?[]const u8) !httpx.ClientConfig {
        const Policy = httpx.tls.KeyExchangePolicy;
        const required = if (minimum) |value| std.meta.stringToEnum(Policy, value) orelse return error.TlsKeyExchangePolicyMismatch else Policy.compatible;
        const bundle = self.ca_file orelse ca_file;
        if (bundle) |path| if (!std.fs.path.isAbsolute(path)) return error.InvalidCaFilePath;
        const floor = if (bundle != null) Policy.require_hybrid else public_floor;
        return .{
            .tls_key_exchange = @fromBackingInt(@max(@backingInt(floor), @backingInt(self.minimum), @backingInt(required))),
            .tls_ca_file = bundle,
            .redirect_policy = .noFollow(),
            .cookies_enabled = false,
        };
    }
};

pub fn freeSensitive(alloc: std.mem.Allocator, bytes: []u8) void {
    std.crypto.secureZero(u8, bytes);
    alloc.free(bytes);
}

test "only the Azure issuer falls back to classical key exchange" {
    const Policy = httpx.tls.KeyExchangePolicy;
    const policy: TransportPolicy = .{};
    // A weaker setting is raised to the floor and a stricter one is kept.
    for ([_]?[]const u8{ null, "compatible" }) |setting| {
        try std.testing.expectEqual(Policy.prefer_hybrid, (try policy.resolveWithFloor(.prefer_hybrid, setting, null)).tls_key_exchange);
        try std.testing.expectEqual(Policy.hybrid_on_tls, (try policy.resolve(setting, null)).tls_key_exchange);
    }
    try std.testing.expectEqual(Policy.require_hybrid, (try policy.resolveWithFloor(.prefer_hybrid, "require_hybrid", null)).tls_key_exchange);
    try std.testing.expectEqual(Policy.require_hybrid, (try policy.resolveWithFloor(.prefer_hybrid, null, "/ca.pem")).tls_key_exchange);
    if (platform.env.getenvSlice("ANTFLY_AZURE_AUTH_TLS_KEY_EXCHANGE") == null and platform.env.getenvSlice("ANTFLY_AZURE_AUTH_TLS_CA_FILE") == null)
        try std.testing.expectEqual(Policy.prefer_hybrid, (try policy.forIssuer("AZURE")).tls_key_exchange);
    if (platform.env.getenvSlice("ANTFLY_GOOGLE_AUTH_TLS_KEY_EXCHANGE") == null and platform.env.getenvSlice("ANTFLY_GOOGLE_AUTH_TLS_CA_FILE") == null)
        try std.testing.expectEqual(Policy.hybrid_on_tls, (try policy.forIssuer("GOOGLE")).tls_key_exchange);
}
