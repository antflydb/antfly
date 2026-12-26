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

//! Native identity catalog v1. Value and transition contract for a protected
//! metadata transaction. No table adapter, storage or route registration.
const std = @import("std");

pub const Id = [16]u8;
pub const Revision = u64;
pub const ExternalIdentity = struct {
    issuer: []const u8,
    subject: []const u8,

    pub fn eql(a: ExternalIdentity, b: ExternalIdentity) bool {
        return std.mem.eql(u8, a.issuer, b.issuer) and std.mem.eql(u8, a.subject, b.subject);
    }
};

/// The authenticated writer determines the scope. Replacing one scope must
/// preserve other directories, mappings and manual assignments. The enclosing
/// revision covers group membership and role policy as well as direct grants.
pub const Source = struct {
    kind: enum { manual, scim, sso },
    authority: Id,

    pub fn eql(a: Source, b: Source) bool {
        return a.kind == b.kind and std.mem.eql(u8, &a.authority, &b.authority);
    }
};

pub const Mapping = struct {
    directory: Id,
    identity: ExternalIdentity,
    user: Id,

    pub fn checkBinding(self: Mapping, directory: Id, identity: ExternalIdentity, user: Id) !void {
        if (identity.issuer.len == 0 or identity.subject.len == 0 or
            !std.mem.eql(u8, &self.directory, &directory) or !self.identity.eql(identity) or
            !std.mem.eql(u8, &self.user, &user)) return error.IdentityConflict;
    }
};

pub const Membership = struct {
    group: Id,
    user: Id,
    source: Source,

    /// Run on a staged snapshot before appending the writer's replacement
    /// roster. Protect independent grants even when group IDs overlap.
    pub fn removeRoster(edges: []Membership, group: Id, writer: Source) []Membership {
        var retained: usize = 0;
        for (edges) |edge| {
            if (std.mem.eql(u8, &edge.group, &group) and edge.source.eql(writer)) continue;
            edges[retained] = edge;
            retained += 1;
        }
        return edges[0..retained];
    }
};
pub const RoleGrant = struct {
    grantee: enum { user, group },
    id: Id,
    role: Id,
    source: Source,
    expires_at: ?i64 = null,

    /// Evaluate an individual contribution at the same catalog revision as
    /// the memberships. Any live contribution can supply the role.
    pub fn applies(self: RoleGrant, user: Id, memberships: []const Membership, now: i64) bool {
        if (self.expires_at) |end| if (now >= end) return false;
        if (self.grantee == .user) return std.mem.eql(u8, &self.id, &user);
        for (memberships) |m| {
            if (std.mem.eql(u8, &m.user, &user) and std.mem.eql(u8, &m.group, &self.id)) return true;
        }
        return false;
    }
};

/// A mutation is planned on a copy. Commit the new revision, edges, generation
/// and audit event atomically. A stale writer must reload before trying again.
pub const Account = struct {
    id: Id,
    active: bool,
    credential_generation: u64,
    authorization_revision: Revision,

    pub const Change = enum { deactivate, activate, revoke_credentials, policy };

    pub fn changed(self: Account, expected: Revision, change: Change) !Account {
        if (expected != self.authorization_revision) return error.StaleRevision;
        var next = self;
        switch (change) {
            .deactivate => {
                if (!self.active) return self;
                next.active = false;
            },
            .activate => {
                if (self.active) return self;
                next.active = true;
            },
            .policy, .revoke_credentials => {},
        }
        if (change == .deactivate or change == .revoke_credentials)
            next.credential_generation = try std.math.add(u64, self.credential_generation, 1);
        next.authorization_revision = try std.math.add(u64, self.authorization_revision, 1);
        return next;
    }
};

/// Managed sessions require a fresh authoritative account at every admission
/// boundary. Signed external tokens without a catalog binding retain their
/// independent expiry and local policy checks.
pub const Session = struct {
    principal: Id,
    credential: Id,
    credential_generation: u64,
    authorization_revision: Revision,
    expires_at: ?i64,

    pub fn validate(self: Session, current: ?Account, credential: Id, now: i64) !void {
        const account = current orelse return error.Unauthorized;
        if (!account.active or !std.mem.eql(u8, &self.principal, &account.id) or
            !std.mem.eql(u8, &self.credential, &credential) or
            self.credential_generation != account.credential_generation or
            self.authorization_revision != account.authorization_revision) return error.Unauthorized;
        if (self.expires_at) |end| if (now >= end) return error.Unauthorized;
    }
};

test "issuer and subject are an opaque pair" {
    const a: ExternalIdentity = .{ .issuer = "one", .subject = "Id" };
    const binding: Mapping = .{ .directory = @splat(8), .identity = a, .user = @splat(1) };
    try binding.checkBinding(binding.directory, a, binding.user);
    try std.testing.expectError(error.IdentityConflict, binding.checkBinding(binding.directory, a, @splat(2)));
    try std.testing.expectError(error.IdentityConflict, binding.checkBinding(@splat(9), a, binding.user));
    try std.testing.expect(!a.eql(.{ .issuer = "two", .subject = "Id" }));
    try std.testing.expect(!a.eql(.{ .issuer = "one", .subject = "id" }));
}

test "managed sessions cannot inherit grants or survive reactivation" {
    const account: Account = .{ .id = @splat(1), .active = true, .credential_generation = 2, .authorization_revision = 7 };
    const session: Session = .{ .principal = account.id, .credential = @splat(3), .credential_generation = 2, .authorization_revision = 7, .expires_at = 100 };
    try session.validate(account, session.credential, 99);
    try std.testing.expectError(error.Unauthorized, session.validate(null, session.credential, 99));
    try std.testing.expectError(error.Unauthorized, session.validate(account, @splat(4), 99));
    try std.testing.expectError(error.Unauthorized, session.validate(account, session.credential, 100));
    try std.testing.expectError(error.Unauthorized, session.validate(try account.changed(7, .policy), session.credential, 99));
    const inactive = try account.changed(7, .deactivate);
    try std.testing.expectError(error.StaleRevision, inactive.changed(7, .activate));
    const active = try inactive.changed(8, .activate);
    try std.testing.expectEqual(3, active.credential_generation);
    var old = session;
    old.authorization_revision = active.authorization_revision;
    try std.testing.expectError(error.Unauthorized, old.validate(active, session.credential, 99));
    var exhausted = active;
    exhausted.credential_generation = std.math.maxInt(u64);
    try std.testing.expectError(error.Overflow, exhausted.changed(9, .revoke_credentials));
}

test "independent assignment sources cannot erase each other" {
    const scim: Source = .{ .kind = .scim, .authority = @splat(1) };
    const manual: Source = .{ .kind = .manual, .authority = @splat(1) };
    const sso: Source = .{ .kind = .sso, .authority = @splat(2) };
    const user: Id = @splat(3);
    const grant: RoleGrant = .{ .grantee = .group, .id = @splat(4), .role = @splat(5), .source = manual };
    var edges = [_]Membership{
        .{ .group = grant.id, .user = user, .source = scim },
        .{ .group = grant.id, .user = user, .source = manual },
        .{ .group = grant.id, .user = user, .source = sso },
        .{ .group = @splat(8), .user = user, .source = scim },
    };
    const retained = Membership.removeRoster(&edges, grant.id, scim);
    try std.testing.expectEqual(3, retained.len);
    try std.testing.expect(grant.applies(user, retained, 1));
    try std.testing.expect(!grant.applies(@splat(6), retained, 1));
    const after_manual = Membership.removeRoster(retained, grant.id, manual);
    try std.testing.expect(grant.applies(user, after_manual, 1));
    const other = Membership.removeRoster(after_manual, grant.id, sso);
    try std.testing.expectEqual(1, other.len);
    try std.testing.expect(!grant.applies(user, other, 1));
    try std.testing.expect(!grant.applies(user, &.{}, 1));
    var short = grant;
    short.expires_at = 1;
    try std.testing.expect(!short.applies(user, &.{.{ .group = grant.id, .user = user, .source = manual }}, 1));
}
