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

//! Common TLS policy for replica RPCs. Keep the existing environment
//! variable names for operators configuring mixed deployments.
const std = @import("std");
const transport = @import("../../common/http/std_http_executor.zig");

/// The long-lived executor belongs to the replica host. Its bounded pool
/// leases a connection per concurrent RPC and discards interrupted leases.
/// A new connection still resolves the address and authenticates the peer.
/// The caller owns retry and replay decisions.
pub fn initPeerExecutor(executor: *transport.StdHttpExecutor, alloc: std.mem.Allocator, frame_limit: ?usize) !void {
    try executor.initInPlaceFallible(alloc, try peerHttpExecutorConfig(.{
        .resolve_before_connect = true,
        .keep_alive = true,
        .reuse_resolved_connections = true,
        .concurrent_resolved_pool = true,
        .max_response_bytes = frame_limit orelse (transport.StdHttpExecutorConfig{}).max_response_bytes,
    }));
}

/// Translate a resolved peer policy to the lane-bound client used by
/// distributed reads, routed maintenance and admitted SQL forwarding.
/// Request limits belong to the caller. Never copy retries or timeouts
/// from a consensus round into an already admitted application operation.
pub fn forwardingConfig(peer: transport.StdHttpExecutorConfig) @import("../../common/http/io_http_executor.zig").IoHttpExecutorConfig {
    return .{
        .connect_timeout_ms = peer.connect_timeout_ms,
        .tls_key_exchange = peer.tls_key_exchange,
        .https_profile = peer.https_profile,
        .tls_ca_file = peer.tls_ca_file,
        .cache_resolved_addresses = peer.cache_resolved_addresses,
        .keep_alive = true,
    };
}

pub fn peerHttpExecutorConfig(configured: transport.StdHttpExecutorConfig) !transport.StdHttpExecutorConfig {
    const env = @import("antfly_platform").env;
    return configurePeerTls(configured, env.getenvSlice("ANTFLY_RAFT_TLS_KEY_EXCHANGE"), env.getenvSlice("ANTFLY_RAFT_TLS_CA_FILE"));
}

pub fn configurePeerTls(configured: transport.StdHttpExecutorConfig, setting: ?[]const u8, ca_file: ?[]const u8) !transport.StdHttpExecutorConfig {
    var result = configured;
    if (setting) |raw| {
        const Policy = @FieldType(transport.StdHttpExecutorConfig, "tls_key_exchange");
        // A catalog may use HTTP between metadata voters while storage
        // advertises only strict HTTPS endpoints. Keep scheme admission
        // separate so this setting can never relax a TLS-only host.
        const minimum = if (std.mem.eql(u8, raw, "mlkem1024_mldsa87_on_tls")) blk: {
            result.https_profile = .mlkem1024_mldsa87;
            break :blk Policy.hybrid_on_tls;
        } else std.meta.stringToEnum(Policy, raw) orelse return error.InvalidRaftTlsKeyExchange;
        result.tls_key_exchange = @fromBackingInt(@max(@backingInt(configured.tls_key_exchange), @backingInt(minimum)));
    }
    result.tls_ca_file = configured.tls_ca_file orelse ca_file;
    if (result.tls_ca_file) |path| {
        if (!std.fs.path.isAbsolute(path)) return error.InvalidCaFilePath;
    }
    return result;
}
