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

//! Consult an operator-owned authorization service on the same host.
//! Each answer is bound to one fresh request and one upstream revision.
const std = @import("std");
const record_reader = @import("antfly-json").records;
const local = @import("antfly_local_sources");
const platform = @import("antfly_platform");
const Server = @import("antfly_source_root").antfly_sources.http_server.ApiHttpServer;
const Client = @import("../../../common/http/io_http_executor.zig").IoHttpExecutor;
const Context = local.api_operation.RequestContext;
const Config = local.common_config.TenantProfile.ExternalACL;
const Mac = std.crypto.auth.hmac.sha2.HmacSha256;
const Gcm = std.crypto.aead.aes_gcm.Aes256Gcm;
const overhead = Gcm.nonce_length + Gcm.tag_length;

fn encryptionKey(secret: S) ![32]u8 {
    const raw = platform.env.getenv("ANTFLY_TENANT_ACL_ENCRYPTION_KEY") orelse return error.Forbidden;
    if (raw.len != 64 or std.mem.eql(u8, raw, secret)) return error.Forbidden;
    var key: [32]u8 = undefined;
    _ = std.fmt.hexToBytes(&key, raw) catch return error.Forbidden;
    if (std.mem.eql(u8, &key, secret)) return error.Forbidden;
    return key;
}

// Go's NewGCMWithRandomNonce encodes nonce || ciphertext || tag.
// Authenticate the wire bytes with the existing request-bound MAC too.
fn seal(a: A, io: std.Io, key: [32]u8, body: S) !S {
    const out = try a.alloc(u8, body.len + overhead);
    const nonce = out[0..Gcm.nonce_length];
    try io.randomSecure(nonce);
    const end = Gcm.nonce_length + body.len;
    Gcm.encrypt(out[Gcm.nonce_length..end], out[end..][0..Gcm.tag_length], body, "antfly/tenant-acl/v2/request", nonce.*, key);
    return out;
}
fn open(a: A, key: [32]u8, body: S) !S {
    if (body.len < overhead) return error.Forbidden;
    const out = try a.alloc(u8, body.len - overhead);
    const end = body.len - Gcm.tag_length;
    Gcm.decrypt(out, body[Gcm.nonce_length..end], body[end..][0..Gcm.tag_length].*, "antfly/tenant-acl/v2/response", body[0..Gcm.nonce_length].*, key) catch return error.Forbidden;
    return out;
}
const A = std.mem.Allocator;
const S = []const u8;

const Item = struct {
    evidence_id: S,
    source_id: S,
    record_key: S,
    revision: S,
    local_id: S,
    acquisition_id: S,
    publication: S,
};
const Scope = struct {
    authority_id: u32,
    tenant_id: S,
    audience_id: S,
    principal: S,
    collection: S,
    digest: S,
};

pub const Check = struct {
    config: Config,
    scope: Scope,
    items: std.ArrayList(Item) = .empty,
    revision: u64 = 0,
    allowed: []bool = &.{},

    pub fn init(server: *Server, id: u32, tenant: S, audience: S, principal: S, collection: S, digest: S) !Check {
        const config = server.tenantProfile().?.external_acl orelse return error.Forbidden;
        if (config.authority_id != id or id == 0) return error.Forbidden;
        return .{ .config = config, .scope = .{ .authority_id = id, .tenant_id = tenant, .audience_id = audience, .principal = principal, .collection = collection, .digest = digest } };
    }

    pub fn add(self: *Check, a: A, id: S, owner: anytype) !void {
        try self.items.append(a, .{
            .evidence_id = try a.dupe(u8, id),
            .source_id = try a.dupe(u8, owner.source_id),
            .record_key = try a.dupe(u8, owner.record_key),
            .revision = try a.dupe(u8, owner.revision),
            .local_id = try a.dupe(u8, owner.local_id),
            .acquisition_id = try a.dupe(u8, owner.acquisition_id),
            .publication = try a.dupe(u8, owner.publication),
        });
    }

    pub fn capture(self: *Check, a: A, scratch: A, server: *Server, ctx: Context) ![]const bool {
        self.allowed = try a.alloc(bool, self.items.items.len);
        try self.verify(scratch, server, ctx, false);
        return self.allowed;
    }

    pub fn verify(self: *Check, scratch: A, server: *Server, ctx: Context, release: bool) !void {
        const secret = platform.env.getenv("ANTFLY_TENANT_ACL_SECRET") orelse return error.Forbidden;
        if (secret.len < 32) return error.Forbidden;
        const key = if (self.config.encrypted) try encryptionKey(secret) else null;
        const io = server.sharedApiIo() orelse return error.Forbidden;
        const ms = self.config.timeout_ms;
        var transport = Client.init(scratch, io, .{
            .connect_timeout_ms = ms,
            .read_timeout_ms = ms,
            .write_timeout_ms = ms,
            .max_response_bytes = 8192,
        });
        defer transport.deinit();
        const client = transport.executor();
        var pos: usize = 0;
        while (pos < self.items.items.len) {
            try ctx.ensureActive();
            const end = @min(self.items.items.len, pos + 256);
            var region = std.heap.ArenaAllocator.init(scratch);
            defer region.deinit();
            const tmp = region.allocator();
            var random: [16]u8 = undefined;
            try io.randomSecure(&random);
            const nonce = std.fmt.bytesToHex(random, .lower);
            const body = try std.json.Stringify.valueAlloc(tmp, .{
                .scope = self.scope,
                .nonce = @as(S, &nonce),
                .issued_at = @as(i64, @intCast(@divFloor(server.internalAuthRealtimeNs(), std.time.ns_per_s))),
                .items = self.items.items[pos..end],
            }, .{});
            if (body.len > 1 << 20) return error.SqlProgramLimitExceeded;
            var sig: [32]u8 = undefined;
            const wire = if (key) |k| try seal(tmp, io, k, body) else body;
            Mac.create(&sig, wire, secret);
            const header = std.fmt.bytesToHex(sig, .lower);
            const cancel = local.common_http_http_common.RequestCancellation.fromToken(ctx.cancellation);
            var response = client.execute(tmp, .{
                .method = .POST,
                .uri = try std.fmt.allocPrint(tmp, "http://127.0.0.1:{d}/{s}/authorize", .{ self.config.port, if (key != null) "v2" else "v1" }),
                .headers = &.{.{ .name = "X-Antfly-ACL-MAC", .value = &header }},
                .content_type = if (key != null) "application/octet-stream" else "application/json",
                .body = wire,
                .cancellation = &cancel,
                .timeout_ms = @min(try ctx.remainingTimeoutMs() orelse ms, ms),
                .max_response_bytes = 8192,
            }) catch {
                try ctx.ensureActive();
                return error.Forbidden;
            };
            defer response.deinit(tmp);
            try ctx.ensureActive();
            if (response.status != 200) return error.Forbidden;
            const raw = response.header("X-Antfly-ACL-MAC") orelse return error.Forbidden;
            if (raw.len != 64) return error.Forbidden;
            var actual: [32]u8 = undefined;
            _ = std.fmt.hexToBytes(&actual, raw) catch return error.Forbidden;
            var mac = Mac.init(secret);
            mac.update(&sig);
            mac.update(response.body);
            var expected: [32]u8 = undefined;
            mac.final(&expected);
            if (!std.crypto.timing_safe.eql([32]u8, actual, expected)) return error.Forbidden;
            const plaintext = if (key) |k| try open(tmp, k, response.body) else response.body;
            const decision = record_reader.parseFromSliceLeaky(struct { revision: u64, allow: []const bool }, tmp, plaintext, .{}) catch return error.Forbidden;
            if (decision.revision == 0 or decision.allow.len != end - pos) return error.Forbidden;
            if (self.revision == 0 and !release) self.revision = decision.revision;
            if (decision.revision != self.revision) return error.Forbidden;
            if (release) {
                if (!std.mem.eql(bool, self.allowed[pos..end], decision.allow)) return error.Forbidden;
            } else @memcpy(self.allowed[pos..end], decision.allow);
            pos = end;
        }
    }
};
