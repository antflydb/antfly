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

//! Short-lived authorization to read one encrypted immutable checkpoint.
//! Mint only after checking both store-root signatures and current authority.
//! Check the current scope on every request and retain the signed recovery
//! receipt separately to authorize selecting the hydrated checkpoint.
const std = @import("std");
const Hmac = std.crypto.auth.hmac.sha2.HmacSha384;
const base64 = std.base64.url_safe_no_pad;
const format_version: u8 = 1;
const prefix_size = 9;
const token_size = prefix_size + Hmac.mac_length;
pub const Header = [base64.Encoder.calcSize(token_size)]u8;

pub const Scope = struct {
    metadata_incarnation: [32]u8,
    data_group: u64,
    policy_revision: u64,
    leader_term: u64,
    cohort: [32]u8,
    /// Ordinary transfers use a live catalog and membership binding in
    /// place of an activated cohort. Distinguish them in both MAC and proof.
    ordinary_route: ?[32]u8 = null,
    donor: Root,
    recipient: Root,
    generation: [32]u8,
    key_scope: [16]u8,

    pub const Root = struct {
        node: u64,
        store: u64,
        physical_root: u128,
        key_id: [32]u8,

        fn update(self: Root, h: anytype) void {
            updateNumber(h, u64, self.node);
            updateNumber(h, u64, self.store);
            updateNumber(h, u128, self.physical_root);
            h.update(&self.key_id);
        }
    };

    pub fn digest(self: Scope) [48]u8 {
        var hash = std.crypto.hash.sha2.Sha384.init(.{});
        hash.update("antfly/raft/checkpoint-read-scope/v1");
        self.update(&hash);
        return hash.finalResult();
    }

    fn update(self: Scope, h: anytype) void {
        if (self.ordinary_route) |binding| {
            h.update("antfly/raft/ordinary-snapshot/v1");
            h.update(&binding);
        }
        h.update(&self.metadata_incarnation);
        updateNumber(h, u64, self.data_group);
        updateNumber(h, u64, self.policy_revision);
        updateNumber(h, u64, self.leader_term);
        h.update(&self.cohort);
        self.donor.update(h);
        self.recipient.update(h);
        h.update(&self.generation);
        h.update(&self.key_scope);
    }
};

fn updateNumber(h: anytype, comptime T: type, value: T) void {
    var encoded: [@sizeOf(T)]u8 = undefined;
    std.mem.writeInt(T, &encoded, value, .big);
    h.update(&encoded);
}

/// Donor-process state. The key is independent of the storage wrapping
/// keys and every other authorization protocol.
pub const Issuer = struct {
    key: [32]u8,

    pub fn init(io: std.Io) !Issuer {
        var issuer: Issuer = undefined;
        try io.randomSecure(&issuer.key);
        return issuer;
    }

    pub fn deinit(self: *Issuer) void {
        std.crypto.secureZero(u8, &self.key);
    }

    fn tag(self: *const Issuer, prefix: *const [prefix_size]u8, scope: Scope) [Hmac.mac_length]u8 {
        var h = Hmac.init(&self.key);
        defer std.crypto.secureZero(u8, std.mem.asBytes(&h));
        h.update("antfly/raft/checkpoint-read-capability/v1");
        h.update(prefix);
        scope.update(&h);
        var result: [Hmac.mac_length]u8 = undefined;
        h.final(&result);
        return result;
    }

    /// Times are donor-local monotonic ticks. The caller selects the
    /// lifetime when processing the authenticated grant negotiation.
    pub fn issue(self: *const Issuer, scope: Scope, now: u64, duration: u64) !Header {
        if (duration == 0) return error.InvalidCheckpointCapability;
        const expiry = std.math.add(u64, now, duration) catch return error.InvalidCheckpointCapability;
        var bytes: [token_size]u8 = undefined;
        bytes[0] = format_version;
        std.mem.writeInt(u64, bytes[1..prefix_size], expiry, .big);
        bytes[prefix_size..].* = self.tag(bytes[0..prefix_size], scope);
        return encode(&bytes);
    }

    pub fn verify(self: *const Issuer, header: []const u8, scope: Scope, now: u64) !void {
        if (header.len != @sizeOf(Header)) return error.InvalidCheckpointCapability;
        var bytes: [token_size]u8 = undefined;
        base64.Decoder.decode(&bytes, header) catch return error.InvalidCheckpointCapability;
        if (bytes[0] != format_version) return error.InvalidCheckpointCapability;
        const tag_bytes = self.tag(bytes[0..prefix_size], scope);
        if (!std.crypto.timing_safe.eql([Hmac.mac_length]u8, tag_bytes, bytes[prefix_size..].*))
            return error.InvalidCheckpointCapability;
        if (now >= std.mem.readInt(u64, bytes[1..prefix_size], .big)) return error.ExpiredCheckpointCapability;
    }
};

fn encode(bytes: *const [token_size]u8) Header {
    var header: Header = undefined;
    _ = base64.Encoder.encode(&header, bytes);
    return header;
}

test "managed checkpoint read capability binds the live transfer and expires" {
    const t = std.testing;
    var issuer: Issuer = .{ .key = @splat(1) };
    defer issuer.deinit();
    const restarted: Issuer = .{ .key = @splat(2) };
    const scope: Scope = .{
        .metadata_incarnation = "0123456789abcdef0123456789abcdef".*,
        .data_group = 3,
        .policy_revision = 8,
        .leader_term = 15,
        .cohort = @splat(21),
        .donor = .{ .node = 2, .store = 11, .physical_root = 16, .key_id = @splat(31) },
        .recipient = .{ .node = 4, .store = 14, .physical_root = 19, .key_id = @splat(41) },
        .generation = @splat(51),
        .key_scope = @splat(61),
    };
    const header = try issuer.issue(scope, 7, 4);
    try t.expectEqual(@as(usize, 76), header.len);
    try issuer.verify(&header, scope, 10);
    try t.expectError(error.ExpiredCheckpointCapability, issuer.verify(&header, scope, 11));
    try t.expectError(error.InvalidCheckpointCapability, restarted.verify(&header, scope, 10));
    try t.expectError(error.InvalidCheckpointCapability, issuer.verify(header[0..75], scope, 10));
    try t.expectError(error.InvalidCheckpointCapability, issuer.issue(scope, std.math.maxInt(u64), 1));
    try t.expectError(error.InvalidCheckpointCapability, issuer.issue(scope, 7, 0));

    var changed = scope;
    changed.recipient.physical_root += 1;
    try t.expectError(error.InvalidCheckpointCapability, issuer.verify(&header, changed, 10));
    changed = scope;
    changed.donor.key_id[0] ^= 1;
    try t.expectError(error.InvalidCheckpointCapability, issuer.verify(&header, changed, 10));
    changed = scope;
    changed.policy_revision += 1;
    try t.expectError(error.InvalidCheckpointCapability, issuer.verify(&header, changed, 10));
    changed = scope;
    changed.leader_term += 1;
    try t.expectError(error.InvalidCheckpointCapability, issuer.verify(&header, changed, 10));
    changed = scope;
    changed.generation[0] ^= 1;
    try t.expectError(error.InvalidCheckpointCapability, issuer.verify(&header, changed, 10));
    changed = scope;
    changed.key_scope[0] ^= 1;
    try t.expectError(error.InvalidCheckpointCapability, issuer.verify(&header, changed, 10));
}
