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
    minimum: httpx.tls.KeyExchangePolicy = .hybrid_on_tls,
    ca_file: ?[]const u8 = null,

    pub fn forIssuer(self: TransportPolicy, comptime provider: []const u8) !httpx.ClientConfig {
        return self.resolve(platform.env.getenvSlice("ANTFLY_" ++ provider ++ "_AUTH_TLS_KEY_EXCHANGE"), platform.env.getenvSlice("ANTFLY_" ++ provider ++ "_AUTH_TLS_CA_FILE"));
    }

    pub fn resolve(self: TransportPolicy, minimum: ?[]const u8, ca_file: ?[]const u8) !httpx.ClientConfig {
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

pub fn freeSensitive(alloc: std.mem.Allocator, bytes: []u8) void {
    std.crypto.secureZero(u8, bytes);
    alloc.free(bytes);
}

test "token issuers keep the hybrid floor for every provider" {
    const Policy = httpx.tls.KeyExchangePolicy;
    const policy: TransportPolicy = .{};
    for ([_]?[]const u8{ null, "compatible", "prefer_hybrid" }) |setting| {
        try std.testing.expectEqual(Policy.hybrid_on_tls, (try policy.resolve(setting, null)).tls_key_exchange);
    }
    try std.testing.expectEqual(Policy.require_hybrid, (try policy.resolve(null, "/ca.pem")).tls_key_exchange);
    inline for (.{ "AZURE", "GOOGLE", "AWS" }) |provider| {
        if (platform.env.getenvSlice("ANTFLY_" ++ provider ++ "_AUTH_TLS_KEY_EXCHANGE") == null and platform.env.getenvSlice("ANTFLY_" ++ provider ++ "_AUTH_TLS_CA_FILE") == null)
            try std.testing.expectEqual(Policy.hybrid_on_tls, (try policy.forIssuer(provider)).tls_key_exchange);
    }
}
