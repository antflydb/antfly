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

//! FileStore owns one verified projection. Access and replacement are
//! serialized by its existing lock. No slice borrows the reloadable file.
const std = @import("std");
const record_reader = @import("antfly-json").records;
const Sha256 = std.crypto.hash.sha2.Sha256;
pub const key = "antfly.trusted_principal.destinations";

const Grant = struct {
    subject: []const u8,
    expires: i64,
    tables: []const []const u8,
};
const Policy = struct {
    issuer: []const u8,
    tenant: []const u8,
    issued: i64,
    expires: i64,
    excluded: []const []const u8,
    grants: []const Grant,
};

pub const Cache = struct {
    generation: u64 = 0,
    signer: [32]u8 = undefined,
    parsed: ?std.json.Parsed(Policy) = null,
    grants: std.StringHashMapUnmanaged(Grant) = .empty,
    excluded: std.StringHashMapUnmanaged(void) = .empty,

    pub fn deinit(self: *Cache) void {
        if (self.parsed) |parsed| parsed.deinit();
        self.* = .{};
    }

    pub fn allowed(self: *Cache, alloc: std.mem.Allocator, generation: u64, raw: []const u8, secret: []const u8, issuer: []const u8, principal: []const u8, destinations: []const []const u8, now: i64) !bool {
        if (secret.len < 32 or raw.len <= 65 or raw.len > 512 * 1024 or raw[64] != '.') return false;
        var signer: [32]u8 = undefined;
        Sha256.hash(secret, &signer, .{});
        if (self.parsed == null or generation != self.generation or !std.mem.eql(u8, &self.signer, &signer)) {
            self.deinit();
            const body = raw[65..];
            var h = std.crypto.auth.hmac.sha2.HmacSha256.init(secret);
            h.update("antfly.destination-policy.v1\x00");
            h.update(body);
            var digest: [32]u8 = undefined;
            h.final(&digest);
            const expected = std.fmt.bytesToHex(digest, .lower);
            if (!std.crypto.timing_safe.eql([64]u8, expected, raw[0..64].*)) return false;
            self.parsed = try record_reader.parseFromSlice(Policy, alloc, body, .{ .allocate = .alloc_always });
            errdefer self.deinit();
            const arena = self.parsed.?.arena.allocator();
            for (self.parsed.?.value.grants) |grant| {
                const entry = try self.grants.getOrPut(arena, grant.subject);
                if (entry.found_existing) return error.InvalidDestinationPolicy;
                entry.value_ptr.* = grant;
            }
            for (self.parsed.?.value.excluded) |table| try self.excluded.put(arena, table, {});
            self.generation = generation;
            self.signer = signer;
        }
        const policy = self.parsed.?.value;
        if (!std.mem.eql(u8, policy.issuer, issuer) or policy.issued > now or policy.expires <= now or
            policy.expires -| policy.issued > 600) return false;
        var parts = std.mem.splitScalar(u8, principal, ':');
        if (!std.mem.eql(u8, parts.next() orelse return false, "external") or
            !std.mem.eql(u8, parts.next() orelse return false, issuer) or
            !std.mem.eql(u8, parts.next() orelse return false, policy.tenant)) return false;
        const subject = parts.rest();
        if (subject.len == 0 or policy.tenant.len == 0) return false;
        const grant = self.grants.get(subject) orelse return false;
        if (grant.expires <= now) return false;
        for (destinations) |table| {
            if (self.excluded.contains(table)) return false;
            for (grant.tables) |name| {
                if (std.mem.eql(u8, name, "*") or std.mem.eql(u8, name, table)) break;
            } else return false;
        }
        return true;
    }
};
