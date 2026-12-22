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

//! Physical replica directory identities. Keep consensus-specific identities
//! distinct while sharing enrollment and read-only policy across WAL clients.
const std = @import("std");

pub const OwnerBuffer = [192]u8;
pub const Access = enum { provision, recover, retained };

/// A transfer key is scoped to one deployment, independent of which
/// consensus engine produced the checkpoint or is reopening its history.
pub fn transferScope(encoded: []const u8) ![16]u8 {
    var scope: [16]u8 = undefined;
    if (encoded.len != scope.len * 2) return error.InvalidConfiguration;
    _ = std.fmt.hexToBytes(&scope, encoded) catch return error.InvalidConfiguration;
    if (std.mem.allEqual(u8, &scope, 0)) return error.InvalidConfiguration;
    return scope;
}

pub const Raft = struct {
    root_incarnation: u128,
    group: u64,
    node: u64,

    const prefix = "antfly/data-raft/wal/v1/";

    pub fn encode(self: Raft, buffer: []u8) ![]const u8 {
        if (self.root_incarnation == 0 or self.group == 0 or self.node == 0) return error.InvalidReplicaEnrollment;
        var root: [16]u8 = undefined;
        std.mem.writeInt(u128, &root, self.root_incarnation, .little);
        return std.fmt.bufPrint(buffer, prefix ++ "{s}/{d}/{d}", .{
            &std.fmt.bytesToHex(root, .lower), self.group, self.node,
        });
    }

    /// Transfer inspection and rewrap accept exactly the identity that a
    /// provider could have emitted. Opaque historical labels remain read-only.
    pub fn parse(owner: []const u8) !Raft {
        if (!std.mem.startsWith(u8, owner, prefix)) return error.InvalidSnapshot;
        var parts = std.mem.splitScalar(u8, owner[prefix.len..], '/');
        const root = parts.first();
        if (root.len != 32) return error.InvalidSnapshot;
        var bytes: [16]u8 = undefined;
        _ = std.fmt.hexToBytes(&bytes, root) catch return error.InvalidSnapshot;
        const value: Raft = .{
            .root_incarnation = std.mem.readInt(u128, &bytes, .little),
            .group = std.fmt.parseUnsigned(u64, parts.next() orelse return error.InvalidSnapshot, 10) catch return error.InvalidSnapshot,
            .node = std.fmt.parseUnsigned(u64, parts.next() orelse return error.InvalidSnapshot, 10) catch return error.InvalidSnapshot,
        };
        var buffer: OwnerBuffer = undefined;
        const canonical = value.encode(&buffer) catch return error.InvalidSnapshot;
        if (!std.mem.eql(u8, canonical, owner)) return error.InvalidSnapshot;
        return value;
    }
};

pub const QuePaxa = struct {
    incarnation: [32]u8,
    application: u64,
    group: u64,
    epoch: u64,
    node: u64,

    pub const Role = enum { wal, history, metadata };

    pub fn fromConfig(config: anytype) !QuePaxa {
        return .{
            .incarnation = config.incarnation orelse return error.InvalidReplicaEnrollment,
            .application = config.application,
            .group = config.group,
            .epoch = config.epoch,
            .node = config.node,
        };
    }

    pub fn encode(self: QuePaxa, buffer: []u8, role: Role) ![]const u8 {
        // Application zero is a valid opaque, ordered QuePaxa log.
        if (self.group == 0 or self.epoch == 0 or self.node == 0) return error.InvalidReplicaEnrollment;
        const prefix: []const u8 = switch (role) {
            .wal => "quepaxa-wal",
            .history => "quepaxa-history-archive",
            .metadata => "quepaxa-metadata",
        };
        return std.fmt.bufPrint(buffer, "{s}/{s}/{d}/{d}/{d}/{d}", .{
            prefix, &std.fmt.bytesToHex(self.incarnation, .lower), self.application, self.group, self.epoch, self.node,
        });
    }
};

pub const Journal = union(enum) {
    raft: Raft,
    quepaxa: QuePaxa,
    history: QuePaxa,

    fn validateOptions(options: anytype, keyring: []const u8, access: Access) !void {
        if (keyring.len == 0 or options.no_sync or options.resolvedBackend() != .lsm or
            (options.read_only and access != .retained)) return error.InvalidConfiguration;
        if (@hasField(@TypeOf(options.*), "lsm_options") and
            (options.lsm_options.directory_key != null or options.lsm_options.wal_protection != null))
            return error.InvalidConfiguration;
    }

    /// Policy-bound replicas may enter with an opaque owner and an existing
    /// binding. Require the same durability and key-source rules as bind()
    /// before creating a writer lease or any snapshot directories.
    pub fn validateBoundWriter(options: anytype) !void {
        const keys = options.directory_keyring orelse return error.InvalidConfiguration;
        if (keys.owner.len == 0) return error.InvalidReplicaEnrollment;
        try validateOptions(options, keys.keyring_path, if (keys.create_if_missing) .provision else .recover);
    }

    /// The caller retains the owner buffer until open returns. Both the
    /// native and opaque WAL implementations copy key options at open.
    pub fn bind(self: Journal, options: anytype, buffer: *OwnerBuffer, keyring: []const u8, access: Access) !void {
        if (options.directory_keyring != null) return error.InvalidConfiguration;
        try validateOptions(options, keyring, access);
        const owner = switch (self) {
            .raft => |identity| try identity.encode(buffer),
            .quepaxa => |identity| try identity.encode(buffer, .wal),
            .history => |identity| try identity.encode(buffer, .history),
        };
        options.read_only = access == .retained;
        options.directory_keyring = .{ .owner = owner, .keyring_path = keyring, .create_if_missing = access == .provision };
    }
};

test "replica protection canonical Raft owner binds snapshot and WAL to little-endian incarnation" {
    const identity: Raft = .{ .root_incarnation = 0x01ab, .group = 42, .node = 3 };
    const prefix = "antfly/data-raft/wal/v1/ab010000000000000000000000000000/";
    var buffer: OwnerBuffer = undefined;
    try std.testing.expectEqualStrings(prefix ++ "42/3", try identity.encode(&buffer));
    try std.testing.expectEqual(identity, try Raft.parse(prefix ++ "42/3"));
    for ([_][]const u8{ prefix ++ "42/03", prefix ++ "0/3", prefix ++ "42/3/4", prefix ++ "42/0", "antfly/data-raft/wal/v1/AB010000000000000000000000000000/42/3", "antfly/data-raft/wal/v1/00000000000000000000000000000000/42/3" }) |bad|
        try std.testing.expectError(error.InvalidSnapshot, Raft.parse(bad));
}

test "replica protection shared WAL admission distinguishes recovery and retained history" {
    const Options = struct {
        directory_keyring: ?struct { owner: []const u8, keyring_path: []const u8, create_if_missing: bool } = null,
        no_sync: bool = false,
        read_only: bool = false,
        fn resolvedBackend(_: @This()) enum { lsm } {
            return .lsm;
        }
    };
    const qp = try QuePaxa.fromConfig(.{ .incarnation = @as(?[32]u8, @splat(0xab)), .group = 42, .node = 3, .epoch = 1, .application = 8 });
    const suffix = "/" ++ "abababababababababababababababababababababababababababababababab" ++ "/8/42/1/3";
    var buffer: OwnerBuffer = undefined;
    try std.testing.expectEqualStrings("quepaxa-metadata" ++ suffix, try qp.encode(&buffer, .metadata));
    for ([_]Journal{ .{ .raft = .{ .root_incarnation = 1, .group = 42, .node = 3 } }, .{ .quepaxa = qp }, .{ .history = qp } }, [_][]const u8{ "antfly/data-raft/wal/v1/01000000000000000000000000000000/42/3", "quepaxa-wal" ++ suffix, "quepaxa-history-archive" ++ suffix }) |journal, expected| {
        for ([_]Access{ .provision, .recover, .retained }) |mode| {
            var options = Options{};
            try journal.bind(&options, &buffer, "keys", mode);
            try std.testing.expectEqualStrings(expected, options.directory_keyring.?.owner);
            try std.testing.expectEqual(mode == .provision, options.directory_keyring.?.create_if_missing);
            try std.testing.expectEqual(mode == .retained, options.read_only);
            if (mode == .retained) {
                try std.testing.expectError(error.InvalidConfiguration, Journal.validateBoundWriter(&options));
            } else {
                try Journal.validateBoundWriter(&options);
            }
            try std.testing.expectError(error.InvalidConfiguration, journal.bind(&options, &buffer, "other", mode));
        }
        const NativeOptions = struct {
            directory_keyring: @TypeOf((Options{}).directory_keyring) = null,
            no_sync: bool = false,
            read_only: bool = false,
            lsm_options: struct { directory_key: ?u8 = null, wal_protection: ?u8 = null } = .{},
            fn resolvedBackend(_: @This()) enum { lsm } {
                return .lsm;
            }
        };
        var native = NativeOptions{};
        native.lsm_options.directory_key = 1;
        try std.testing.expectError(error.InvalidConfiguration, journal.bind(&native, &buffer, "keys", .retained));
        native.lsm_options = .{ .wal_protection = 1 };
        try std.testing.expectError(error.InvalidConfiguration, journal.bind(&native, &buffer, "keys", .retained));
        try std.testing.expect(native.directory_keyring == null and !native.read_only);
        native.lsm_options = .{};
        try journal.bind(&native, &buffer, "keys", .retained);
        try std.testing.expect(native.read_only and !native.directory_keyring.?.create_if_missing);
        try std.testing.expectEqualStrings(expected, native.directory_keyring.?.owner);

        var invalid = Options{ .no_sync = true };
        try std.testing.expectError(error.InvalidConfiguration, journal.bind(&invalid, &buffer, "keys", .provision));
        try std.testing.expect(invalid.directory_keyring == null);
    }
}

test "replica protection requires an explicit nonzero deployment scope for checkpoint recovery" {
    const scope = try transferScope("0123456789abcdef0123456789abcdef");
    try std.testing.expectEqualStrings("0123456789abcdef0123456789abcdef", &std.fmt.bytesToHex(scope, .lower));
    try std.testing.expectError(error.InvalidConfiguration, transferScope("00000000000000000000000000000000"));
    try std.testing.expectError(error.InvalidConfiguration, transferScope("0123456789abcdef"));
    try std.testing.expectError(error.InvalidConfiguration, transferScope("0123456789abcdef0123456789abcdeg"));
}
