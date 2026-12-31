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

// SPDX-License-Identifier: Apache-2.0
//! Admission for a Raft shard carrying a sealed QuePaxa receipt set.
const std = @import("std");
const qp = @import("quepaxa");
const write_contract = @import("../common/replicated_write.zig");
const request_identity = @import("../replication/request_identity.zig");
const outcome_codec = @import("../replication/return_outcome.zig");
const returned = @import("../raft/return_admission.zig");

pub const encodeOutcome = outcome_codec.encode;

pub fn application(store: anytype) returned.Application {
    return projectionApplication(store, .raw);
}

pub fn nativeApplication(store: anytype) returned.Application {
    return projectionApplication(store, .native);
}

fn projectionApplication(store: anytype, comptime format: returned.Format) returned.Application {
    const Store = std.meta.Child(@TypeOf(store));
    const Adapter = struct {
        fn verify(ptr: *anyopaque, group: u64, cut: u64, plan: [32]u8, applied: u64, expected_receipts: ?[32]u8) !void {
            const projection: *Store = @ptrCast(@alignCast(ptr));
            return switch (format) {
                .raw => projection.verifyRaftReturn(group, cut, plan, applied),
                .native => projection.verifyNativeRaftReturn(group, cut, plan, applied, expected_receipts),
            };
        }

        fn verifyCheckpoint(ptr: *anyopaque, group: u64, cut: u64, plan: [32]u8, index: u64, term: u64, size: u64, manifest: []const u8, input: *std.Io.Reader, expected_receipts: [32]u8) !void {
            const projection: *Store = @ptrCast(@alignCast(ptr));
            try projection.verifyNativeReturnCheckpoint(group, cut, plan, index, term, size, manifest, input, expected_receipts);
        }

        fn verifyStaged(ptr: *anyopaque, group: u64, cut: u64, term: u64, digest: [32]u8, image: @import("../replication/return_image.zig").Image, expected_receipts: [32]u8) !void {
            const projection: *Store = @ptrCast(@alignCast(ptr));
            try projection.verifyStagedNativeReturn(group, cut, term, digest, image, expected_receipts);
        }

        fn lookup(ptr: *anyopaque, alloc: std.mem.Allocator, group: u64, plan: [32]u8, request_id: u128, invocation: returned.Invocation) !?returned.ReturnedRequest {
            const projection: *Store = @ptrCast(@alignCast(ptr));
            const receipt = (try projection.raftReturnReceiptMatching(alloc, group, plan, request_id, switch (invocation) {
                .admitted => |bytes| blk: {
                    if (try request_identity.RaftRequest.decode(bytes)) |request| {
                        if (request.id != request_id) return error.InvalidRequestIdentity;
                        break :blk .{ .logical = request.fingerprint };
                    }
                    if (format == .native and @import("statement_entry.zig").looksLikeEntry(bytes)) {
                        if (try request_identity.Statement.decode(bytes)) |statement| {
                            if (statement.id != request_id) return error.InvalidRequestIdentity;
                            break :blk .{ .logical = statement.fingerprint };
                        }
                    }
                    // Raw commands may carry an older digest-only prefix.
                    break :blk .{ .encoded = qp.commandDigest(request_id, bytes) };
                },
                .history => .history,
            })) orelse return null;
            defer receipt.deinit(alloc);
            return .{
                .fingerprint = receipt.fingerprint,
                .outcome = .{ .applied_index = receipt.index, .rejection = try outcome_codec.decode(receipt.outcome()) },
            };
        }
    };
    return .{
        .format = format,
        .protected_native = format == .native and @hasField(Store, "snapshot_transfer_configured") and store.snapshot_transfer_configured,
        .ptr = store,
        .vtable = &.{
            .verify = Adapter.verify,
            .verify_checkpoint = if (format == .native and @hasDecl(Store, "verifyNativeReturnCheckpoint")) Adapter.verifyCheckpoint else null,
            .verify_staged = if (format == .native and @hasDecl(Store, "verifyStagedNativeReturn")) Adapter.verifyStaged else null,
            .lookup = Adapter.lookup,
        },
    };
}

/// Borrow the guarded projection and the ordinary writer for the same mounted
/// group. Only requests already executed by QuePaxa are deduplicated here.
pub fn Writer(comptime Store: type) type {
    return struct {
        alloc: std.mem.Allocator,
        store: *Store,
        group: u64,
        plan: [32]u8,
        next: write_contract.GroupWriter,

        pub fn write(self: *@This(), comptime guarantee: write_contract.Guarantee, command: write_contract.Command) !write_contract.Receipt(guarantee) {
            const value = qp.commandDigest(command.request_id, command.bytes);
            const original = (try self.store.raftReturnReceipt(self.alloc, self.group, self.plan, command.request_id, value)) orelse
                return self.next.write(guarantee, command);
            defer original.deinit(self.alloc);
            return switch (guarantee) {
                .accepted => .{ .accepted_index = original.index },
                .committed => .{ .committed_index = original.index },
                .applied => .{ .applied_index = original.index },
                .result => .{ .applied_index = original.index, .rejection = try outcome_codec.decode(original.outcome()) },
            };
        }
    };
}
