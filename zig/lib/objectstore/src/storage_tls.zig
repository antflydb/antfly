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
const env = @import("antfly_platform").env;
const KeyExchangePolicy = httpx.tls.KeyExchangePolicy;

/// Apply the provider minimum before creating a connection pool. All
/// configured data endpoints must satisfy it, including separate uploads.
pub fn forEndpoints(comptime provider: []const u8, configured: ?httpx.ClientConfig, endpoints: []const []const u8) !httpx.ClientConfig {
    var all_https = true;
    for (endpoints) |url| {
        if (!std.ascii.startsWithIgnoreCase(url, "https://")) all_https = false;
    }
    return configure(configured orelse .{}, all_https, env.getenvSlice("ANTFLY_" ++ provider ++ "_TLS_KEY_EXCHANGE"), env.getenvSlice("ANTFLY_" ++ provider ++ "_TLS_CA_FILE"));
}

pub fn configure(configured: httpx.ClientConfig, use_ssl: bool, minimum: ?[]const u8, ca_file: ?[]const u8) !httpx.ClientConfig {
    var result = configured;
    result.tls_key_exchange = try applyMinimum(configured.tls_key_exchange, minimum);
    result.tls_ca_file = configured.tls_ca_file orelse ca_file;
    if (result.tls_ca_file) |path| {
        if (!std.fs.path.isAbsolute(path)) return error.InvalidCaFilePath;
    }
    if (result.tls_key_exchange.requiresTls() or result.tls_ca_file != null) {
        if (!use_ssl) return error.StorageTlsRequired;
        if (!result.verify_ssl) return error.StorageCertificateVerificationRequired;
    }
    return result;
}

fn applyMinimum(configured: KeyExchangePolicy, env_value: ?[]const u8) !KeyExchangePolicy {
    const value = env_value orelse return configured;
    const minimum = std.meta.stringToEnum(KeyExchangePolicy, value) orelse return error.InvalidStorageTlsKeyExchange;
    return @fromBackingInt(@max(@backingInt(minimum), @backingInt(configured)));
}

test "storage TLS uses the stronger policy and requires verified endpoints for private roots" {
    const strongest: httpx.ClientConfig = .{ .tls_key_exchange = .require_mlkem1024_mldsa87 };
    const client = try configure(strongest, true, "require_hybrid", null);
    try std.testing.expectEqual(KeyExchangePolicy.require_mlkem1024_mldsa87, client.tls_key_exchange);
    try std.testing.expectError(error.StorageTlsRequired, configure(.{}, false, "require_hybrid", null));
    try std.testing.expectError(error.StorageCertificateVerificationRequired, configure(.{ .verify_ssl = false }, true, null, "/ca.pem"));
    try std.testing.expectError(error.InvalidStorageTlsKeyExchange, configure(.{}, true, "unknown", null));
}
