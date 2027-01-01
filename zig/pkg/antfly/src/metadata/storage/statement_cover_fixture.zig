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

//! Test-only catalog apply and recovery adapter for paged statement proofs.
//! The ordered catalog prefix is independent of every data range's cut.
const std = @import("std");
const t = std.testing;
const a = t.allocator;
const catalog = @import("apply_store.zig");
const application = @import("../../replication/application.zig");
const qp = @import("quepaxa");
const Snapshot = @import("../quepaxa_snapshot.zig").Snapshot;

pub const Backend = enum { raft, quepaxa };

pub fn protectedStore(arena: std.mem.Allocator, dir: std.Io.Dir, comptime name: []const u8) !catalog.ApplyStoreConfig {
    if (!@import("builtin").is_test) @compileError("statement fixture stores are test-only");
    var key: [32]u8 = undefined;
    defer std.crypto.secureZero(u8, &key);
    try t.io.randomSecure(&key);
    var buf: [160]u8 = undefined;
    defer std.crypto.secureZero(u8, &buf);
    const encoded = try std.fmt.bufPrint(&buf,
        \\{{"active":"a","keys":[{{"id":"a","key":"{x}"}}]}}
    , .{&key});
    try dir.writeFile(t.io, .{ .sub_path = name ++ ".json", .data = encoded, .flags = .{ .exclusive = true, .permissions = .fromMode(0o600) } });
    return .{
        .root_dir = try std.fs.path.join(arena, &.{ try dir.realPathFileAlloc(t.io, ".", arena), name }),
        .directory_keyring = .{
            .owner = "test/statement/" ++ name,
            .keyring_path = try dir.realPathFileAlloc(t.io, name ++ ".json", arena),
            .create_if_missing = true,
        },
    };
}

pub fn reopen(config: catalog.ApplyStoreConfig) !catalog.ApplyStore {
    var existing = config;
    existing.directory_keyring.?.create_if_missing = false;
    return catalog.ApplyStore.init(a, existing);
}

pub const Log = struct {
    backend: Backend,
    group: u64,
    index: u64 = 0,
    prefix: [32]u8 = @splat(0),
    check_predecessor: bool = false,

    const epoch = 1;

    pub fn start(self: *Log, store: *catalog.ApplyStore, incarnation: [32]u8) !void {
        if (self.backend == .quepaxa) try store.enrollQuePaxaGroup(self.group);
        try self.append(store, .{ .initialize_metadata_incarnation = incarnation });
    }

    pub fn append(self: *Log, store: *catalog.ApplyStore, command: catalog.TransitionCommand) !void {
        const frame = try catalog.encodeTransitionCommand(a, command);
        defer a.free(frame);
        try t.expect(frame.len <= 4 * 1024 * 1024);
        const index = self.index + 1;
        const batch = try application.encodeSingleCommand(a, epoch, index, frame);
        defer a.free(batch);
        switch (self.backend) {
            .raft => {
                var result = try store.applyCommittedBatch(self.group, index, batch);
                defer result.deinit();
                if (result.failure) |err| return err;
            },
            .quepaxa => {
                // Slot one uses the catalog's reserved activation request.
                const request: u128 = if (index == 1) 0 else index;
                const next = qp.membership.extend(self.prefix, epoch, qp.commandDigest(request, frame));
                if (self.check_predecessor) {
                    var other = self.prefix;
                    other[0] ^= 1;
                    try t.expectError(error.WrongApplicationHistory, store.applyQuePaxaEntry(self.group, index, batch, other, next));
                    try self.verify(store);
                }
                try store.applyQuePaxaEntry(self.group, index, batch, self.prefix, next);
                if (self.check_predecessor) {
                    try store.applyQuePaxaEntry(self.group, index, batch, self.prefix, next);
                    self.check_predecessor = false;
                }
                self.prefix = next;
            },
        }
        self.index = index;
        try self.verify(store);
    }

    pub fn verify(self: *const Log, store: *catalog.ApplyStore) !void {
        const cut = try store.latestCheckpoint(self.group) orelse return error.MissingMetadataSnapshot;
        try t.expectEqual(self.index, cut.commit_index);
        switch (self.backend) {
            .raft => try t.expect(cut.quepaxa_prefix == null),
            .quepaxa => try t.expectEqual(self.prefix, cut.quepaxa_prefix orelse return error.WrongApplicationHistory),
        }
    }

    pub fn checkpoint(self: *const Log, store: *catalog.ApplyStore) ![]u8 {
        try self.verify(store);
        const pin = try store.snapshotBuilder().prepareSnapshot(self.group, self.index) orelse return error.MissingMetadataSnapshot;
        defer pin.deinit();
        return switch (try pin.materialize(a)) {
            .bytes => |bytes| bytes,
            .artifact => |artifact| blk: {
                defer artifact.deinit();
                break :blk try artifact.readAll(a);
            },
        };
    }

    /// Install into an independently keyed directory. Repeat only after
    /// closing the store so receipt checks cannot rely on in-memory state.
    pub fn recover(self: *Log, config: catalog.ApplyStoreConfig, payload: []u8) !catalog.ApplyStore {
        var peer_key: [32]u8 = @splat(0);
        defer std.crypto.secureZero(u8, &peer_key);
        const image = switch (self.backend) {
            .raft => payload,
            .quepaxa => blk: {
                t.io.randomSecure(&peer_key) catch |err| {
                    a.free(payload);
                    return err;
                };
                break :blk try Snapshot.sealOwned(a, payload, self.group, self.index, self.prefix, peer_key);
            },
        };
        defer a.free(image);
        {
            var recipient = try catalog.ApplyStore.init(a, config);
            defer recipient.deinit();
            if (self.backend == .quepaxa) try recipient.enrollQuePaxaGroup(self.group);
            try self.install(&recipient, image, peer_key, false);
        }
        var cold = try reopen(config);
        errdefer cold.deinit();
        try self.verify(&cold);
        try self.install(&cold, image, peer_key, true);
        self.check_predecessor = self.backend == .quepaxa;
        return cold;
    }

    fn install(self: *const Log, store: *catalog.ApplyStore, image: []const u8, peer_key: [32]u8, retry: bool) !void {
        switch (self.backend) {
            .raft => try t.expect(try store.snapshotBuilder().installSnapshot(a, self.group, self.index, image)),
            .quepaxa => {
                const cut = try Snapshot.open(image, self.group, peer_key);
                if (cut.index != self.index or !std.meta.eql(cut.prefix, self.prefix)) return error.WrongApplicationHistory;
                const prior = if (retry) self.prefix else null;
                try store.installQuePaxaSnapshot(a, self.group, cut.index, cut.payload, prior, cut.prefix);
                if (retry) {
                    var changed = cut.prefix;
                    changed[0] ^= 1;
                    try t.expectError(error.InvalidMetadataSnapshot, store.installQuePaxaSnapshot(a, self.group, cut.index, cut.payload, prior, changed));
                }
            },
        }
        try self.verify(store);
    }
};
