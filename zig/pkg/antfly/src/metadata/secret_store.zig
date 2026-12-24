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

//! Encrypted, scope-CAS metadata persistence. Key providers run only in
//! preparation/read paths. Deterministic apply uses ciphertext framing alone.
const std = @import("std");
const collection = @import("../common/secret_collection.zig");
const contract = @import("antfly_local_sources").common_secret_contract;
const service_mod = @import("service.zig");
const time = @import("antfly_platform").time;

const record = @import("antfly_local_sources").common_secret_record;
const auth = @import("../api/internal_service_auth.zig");

pub const publication_path = "/internal/v1/secrets:publish";
const max_proof_bytes = record.header_bytes + 2 * contract.max_identity_bytes + record.max_wrapped_key_bytes + 256;
pub const max_forward_bytes = 4 + max_proof_bytes + max_command_bytes;

pub const Store = collection.Store(Backend);
pub const max_command_bytes = collection.max_bytes + 8;

pub const Publication = struct { expected_revision: u64, scope: []const u8, bytes: []const u8 };

pub fn decodePublication(alloc: std.mem.Allocator, command: []const u8) !Publication {
    if (command.len < 28 or command.len > max_command_bytes) return error.CorruptInput;
    const bytes = command[8..];
    const scope = try collection.storedScope(bytes);
    var view = try collection.decode(alloc, scope, bytes);
    defer view.deinit(alloc);
    const expected = std.mem.readInt(u64, command[0..8], .little);
    if (expected == std.math.maxInt(u64) or view.revision != expected + 1) return error.CorruptInput;
    return .{ .expected_revision = expected, .scope = scope, .bytes = bytes };
}

pub fn encodePublication(alloc: std.mem.Allocator, expected_revision: u64, bytes: []const u8) ![]u8 {
    if (bytes.len > collection.max_bytes) return error.InvalidArgument;
    const out = try alloc.alloc(u8, 8 + bytes.len);
    errdefer alloc.free(out);
    std.mem.writeInt(u64, out[0..8], expected_revision, .little);
    @memcpy(out[8..], bytes);
    _ = try decodePublication(alloc, out);
    return out;
}

pub fn prefixForGroup(buf: []u8, group_id: u64) ![]const u8 {
    return std.fmt.bufPrint(buf, "\x00\x00__metadata__:native_secrets_v1:{d}:", .{group_id});
}

pub fn keyForScope(buf: []u8, group_id: u64, scope: []const u8) ![]const u8 {
    try contract.validateName(scope);
    const prefix = try prefixForGroup(buf, group_id);
    const digest = collection.scopeDigest(scope);
    if (buf.len - prefix.len < digest.len) return error.NoSpaceLeft;
    @memcpy(buf[prefix.len..][0..digest.len], &digest);
    return buf[0 .. prefix.len + digest.len];
}

// A later revision may already have overwritten this publication. Only
// different bytes at the proposed revision prove the CAS lost.
fn publicationVisible(a: std.mem.Allocator, scope: []const u8, applied: ?[]const u8, bytes: []const u8, revision: u64) !bool {
    if (applied) |b| if (std.mem.eql(u8, b, bytes)) return true;
    var observed = collection.decode(a, scope, applied) catch return error.OutcomeUnknown;
    defer observed.deinit(a);
    if (observed.revision == revision) return error.Conflict;
    if (observed.revision > revision) return error.OutcomeUnknown;
    return false;
}

/// Each catalog voter can propose the encrypted scope CAS itself. Bind it
/// to the cut at which the writer checked the previous revision.
pub fn QuePaxaStore(comptime Group: type) type {
    return collection.Store(struct {
        group: *Group,

        pub fn read(self: *@This(), a: std.mem.Allocator, scope: []const u8) !collection.Snapshot {
            _ = try self.group.readBarrier();
            return .{ .bytes = try self.group.store.getSecretCollection(a, self.group.peer.log.config.group, scope) };
        }

        pub fn publish(self: *@This(), a: std.mem.Allocator, scope: []const u8, previous: collection.Snapshot, bytes: []const u8) !void {
            var before = try collection.decode(a, scope, previous.bytes);
            defer before.deinit(a);
            const encoded = try encodePublication(a, before.revision, bytes);
            defer a.free(encoded);
            const cut = try self.group.readCut();
            const current = try self.group.store.getSecretCollection(a, cut.group, scope);
            defer if (current) |b| a.free(b);
            var view = try collection.decode(a, scope, current);
            defer view.deinit(a);
            if (view.revision != before.revision) return error.Conflict;
            self.group.publishSecretAfter(cut, encoded) catch |err| switch (err) {
                error.PrefixChanged => return error.Conflict,
                else => return error.OutcomeUnknown,
            };
            const applied = self.group.store.getSecretCollection(a, cut.group, scope) catch return error.OutcomeUnknown;
            defer if (applied) |b| a.free(b);
            if (!try publicationVisible(a, scope, applied, bytes, before.revision + 1)) return error.OutcomeUnknown;
        }
    });
}

pub const Backend = struct {
    service: *service_mod.MetadataHttpService,

    // Production metadata peers share a key provider. A data-node service
    // identity alone cannot authorize a collection replacement or deletion.
    forwarding: ?struct { io: std.Io, keys: record.KeyProvider, scope: []const u8 } = null,

    fn proofIdentity(scope: []const u8, revision: u64, buffer: *[104]u8) !record.Identity {
        return .{ .scope = try std.fmt.bufPrint(buffer, "antfly-metadata-publication-v1:{s}", .{collection.scopeDigest(scope)}), .key = "command-digest", .revision = revision };
    }

    fn commandDigest(self: *Backend, encoded: []const u8) ![32]u8 {
        const incarnation = (try self.service.metadataIncarnation()) orelse return error.Unavailable;
        var hash = std.crypto.hash.sha2.Sha256.init(.{});
        hash.update("antfly-metadata-secret-command-v1");
        hash.update(&incarnation);
        hash.update(encoded);
        return hash.finalResult();
    }

    fn submit(self: *Backend, a: std.mem.Allocator, scope: []const u8, revision: u64, encoded: []const u8) !void {
        const forwarding = self.forwarding orelse return self.service.proposeTransitionCommand(.{ .publish_secret_collection = encoded });
        const route = try self.service.resolveTableMutationRoute();
        switch (route) {
            .local => _ = try self.service.proposeTransitionCommandWithReceipt(.{ .publish_secret_collection = encoded }),
            .forward => |peer| {
                const base = peer.orchestration_url orelse return error.Unavailable;
                const uri = try std.fmt.allocPrint(a, "{s}{s}", .{ std.mem.trimEnd(u8, base, "/"), publication_path });
                defer a.free(uri);
                var id: [104]u8 = undefined;
                // Bind this bounded, single-use CAS authorization to the native
                // keyring, the current cluster incarnation, and the exact bytes.
                var grant: [40]u8 = undefined;
                std.mem.writeInt(u64, grant[0..8], time.realtimeNs() / std.time.ns_per_s, .little);
                grant[8..].* = try self.commandDigest(encoded);
                const proof = try record.seal(a, forwarding.io, forwarding.keys, try proofIdentity(scope, revision, &id), &grant);
                defer a.free(proof);
                if (proof.len > max_proof_bytes) return error.InvalidArgument;
                const body = try a.alloc(u8, 4 + proof.len + encoded.len);
                defer a.free(body);
                std.mem.writeInt(u32, body[0..4], @intCast(proof.len), .little);
                @memcpy(body[4..][0..proof.len], proof);
                @memcpy(body[4 + proof.len ..], encoded);
                const signing: ?auth.Config = if (self.service.internal_service_secret) |secret| .{ .secret = secret, .issuer = self.service.internal_service_issuer orelse return error.Unavailable } else null;
                var response = try auth.executeRequest(a, self.service.raft.host.http_host.request_executor, .{ .method = .POST, .uri = uri, .body = body, .content_type = "application/octet-stream", .timeout_ms = 5000 }, signing);
                defer response.deinit(a);
                if (response.status != 204) return error.Unavailable;
            },
        }
    }

    pub fn acceptForwarded(self: *Backend, a: std.mem.Allocator, body: []const u8) !void {
        const forwarding = self.forwarding orelse return error.Unavailable;
        if (body.len < 4 or body.len > max_forward_bytes) return error.InvalidArgument;
        const size: usize = std.mem.readInt(u32, body[0..4], .little);
        if (size > max_proof_bytes or size > body.len - 4) return error.InvalidArgument;
        const encoded = body[4 + size ..];
        if (encoded.len < 8 or encoded.len > max_command_bytes) return error.InvalidArgument;
        const revision = std.math.add(u64, std.mem.readInt(u64, encoded[0..8], .little), 1) catch return error.InvalidArgument;
        var id: [104]u8 = undefined;
        var proof = record.open(a, forwarding.keys, try proofIdentity(forwarding.scope, revision, &id), body[4..][0..size]) catch return error.Unauthorized;
        defer proof.deinit(a);
        if (proof.bytes.len != 40) return error.Unauthorized;
        const issued = std.mem.readInt(u64, proof.bytes[0..8], .little);
        const now = time.realtimeNs() / std.time.ns_per_s;
        if (issued > now +| 30 or now > issued +| 60 or !std.mem.eql(u8, proof.bytes[8..], &try self.commandDigest(encoded))) return error.Unauthorized;
        const publication = try decodePublication(a, encoded);
        if (!std.mem.eql(u8, forwarding.scope, publication.scope)) return error.Unauthorized;
        // Revalidate leadership and decoder readiness through local append. The
        // caller confirms application by observing the identical encrypted CAS.
        _ = try self.service.proposeTransitionCommandWithReceipt(.{ .publish_secret_collection = encoded });
    }

    pub fn read(self: *Backend, alloc: std.mem.Allocator, scope: []const u8) !collection.Snapshot {
        try self.service.ensureLinearizableRead();
        const store = self.service.projectedStore() orelse return error.Unavailable;
        return .{ .bytes = try store.getSecretCollection(alloc, self.service.metadata_group_id, scope) };
    }

    pub fn publish(self: *Backend, alloc: std.mem.Allocator, scope: []const u8, previous: collection.Snapshot, bytes: []const u8) !void {
        var before = try collection.decode(alloc, scope, previous.bytes);
        defer before.deinit(alloc);
        const encoded = try encodePublication(alloc, before.revision, bytes);
        defer alloc.free(encoded);
        self.service.lockCatalogMutation();
        defer self.service.unlockCatalogMutation();
        try self.service.ensureLinearizableRead();
        const store = self.service.projectedStore() orelse return error.Unavailable;
        const current = try store.getSecretCollection(alloc, self.service.metadata_group_id, scope);
        defer if (current) |b| alloc.free(b);
        var view = try collection.decode(alloc, scope, current);
        defer view.deinit(alloc);
        if (view.revision != before.revision) return error.Conflict;
        self.submit(alloc, scope, before.revision + 1, encoded) catch return error.OutcomeUnknown;
        const deadline = time.monotonicNs() +| 5 * std.time.ns_per_s;
        while (time.monotonicNs() < deadline) {
            self.service.ensureLinearizableReadWithContext(.{ .deadline_ns = deadline }) catch return error.OutcomeUnknown;
            const applied = store.getSecretCollection(alloc, self.service.metadata_group_id, scope) catch return error.OutcomeUnknown;
            defer if (applied) |b| alloc.free(b);
            if (try publicationVisible(alloc, scope, applied, bytes, before.revision + 1)) return;
            time.sleepNs(std.time.ns_per_ms);
        }
        return error.OutcomeUnknown;
    }
};
