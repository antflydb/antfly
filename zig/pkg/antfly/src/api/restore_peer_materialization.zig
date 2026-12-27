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

//! Certified peer artifact ingestion into the existing shared restore source
//! generation. The caller holds that generation's exclusive lease. One turn
//! receives one bounded chunk, verifies one bounded certificate slice, or
//! imports one bounded logical page. A partial archive is never a decoder.
const std = @import("std");
const contract = @import("restore_owner_contract.zig");
const staging = @import("antfly_local_sources").storage_db_restore_staging_contract;
const transfer = @import("antfly_local_sources").storage_db_source_artifact_transfer;
const native = @import("antfly_local_sources").storage_db_native_backup;
const fs = @import("antfly_runtime_fs").fs_paths;
const Cancellation = @import("antfly_cancellation").CancellationToken;
pub const Result = struct { complete: bool, next_offset: u64 };

const Receipt = struct {
    scope: [32]u8,
    certificate: [32]u8,
    total: u64,
    next: u64 = 0,

    fn encode(self: Receipt) [120]u8 {
        var bytes: [120]u8 = @splat(0);
        bytes[0..4].* = "RPA1".*;
        bytes[8..40].* = self.scope;
        bytes[40..72].* = self.certificate;
        std.mem.writeInt(u64, bytes[72..80], self.total, .little);
        std.mem.writeInt(u64, bytes[80..88], self.next, .little);
        bytes[88..120].* = transfer.checksum(bytes[0..88]);
        return bytes;
    }
    fn decode(bytes: []const u8, expected: Receipt) !Receipt {
        if (bytes.len != 120 or !std.mem.eql(u8, bytes[0..4], "RPA1") or !std.mem.allEqual(u8, bytes[4..8], 0) or
            !std.mem.eql(u8, bytes[88..120], &transfer.checksum(bytes[0..88]))) return error.InvalidRestoreSourceCheckpoint;
        const result: Receipt = .{ .scope = bytes[8..40].*, .certificate = bytes[40..72].*, .total = std.mem.readInt(u64, bytes[72..80], .little), .next = std.mem.readInt(u64, bytes[80..88], .little) };
        if (!std.mem.eql(u8, &result.scope, &expected.scope) or !std.mem.eql(u8, &result.certificate, &expected.certificate) or result.total != expected.total) return error.RestoreStagingScopeChanged;
        if (result.next > result.total or (result.next != result.total and result.next % transfer.max_chunk_bytes != 0)) return error.InvalidRestoreSourceCheckpoint;
        return result;
    }
};

fn save(alloc: std.mem.Allocator, io: std.Io, root: []const u8, receipt: Receipt) !void {
    const path = try std.fmt.allocPrint(alloc, "{s}/peer.progress", .{root});
    defer alloc.free(path);
    const next = try std.fmt.allocPrint(alloc, "{s}/peer.progress.next", .{root});
    defer alloc.free(next);
    _ = try native.writeFileDurable(io, next, &receipt.encode());
    try std.Io.Dir.rename(.cwd(), next, .cwd(), path, io);
    try fs.syncDirPortable(io, root);
}

pub fn step(alloc: std.mem.Allocator, io: std.Io, source: contract.Source, scope: staging.Scope, owner_range: @import("antfly_local_sources").storage_docstore.ByteRange, root: []const u8, chunk: ?transfer.ReadResponse, protection: ?@import("antfly_local_sources").common_directory_key.Managed, cancellation: Cancellation, byte_budget: usize) !Result {
    try cancellation.check();
    const descriptor = source.peer_descriptor orelse return error.RestoreSourceProofMissing;
    try contract.validatePeerSource(source, scope, descriptor);
    if (byte_budget < 64 * 1024 or byte_budget > @import("restore_materialization.zig").chunk_bytes or
        !std.mem.eql(u8, &try source.artifact.digest(alloc), &scope.source_descriptor_digest)) return error.RestoreSourceProofMissing;
    try fs.createDirPathPortable(io, root);
    const receipt_path = try std.fmt.allocPrint(alloc, "{s}/peer.progress", .{root});
    defer alloc.free(receipt_path);
    const raw = native.readFileAlloc(alloc, io, receipt_path, 121) catch |err| switch (err) {
        error.FileNotFound => null,
        else => return err,
    };
    defer if (raw) |bytes| alloc.free(bytes);
    var receipt: Receipt = .{ .scope = scope.digest(), .certificate = try descriptor.certificate.digest(), .total = descriptor.total_bytes };
    if (raw) |bytes| receipt = try Receipt.decode(bytes, receipt);
    var artifact = try @import("restore_spool.zig").Spool.open(alloc, io, root, receipt.total, protection);
    defer artifact.deinit();
    const size = (try artifact.file.stat(io)).size;
    if (size < try artifact.physicalSize(receipt.next) or size > try artifact.physicalSize(receipt.total)) return error.InvalidRestoreSourceCheckpoint;
    const reader = artifact.reader();
    if (chunk) |incoming| {
        const count = std.base64.standard.Decoder.calcSizeForSlice(incoming.data_base64) catch return error.SourceSnapshotCorrupt;
        if (incoming.offset >= receipt.total or incoming.offset % transfer.max_chunk_bytes != 0 or count != @min(transfer.max_chunk_bytes, receipt.total - incoming.offset) or count > byte_budget) return error.InvalidSourceSnapshot;
        if (incoming.offset > receipt.next) return error.SourceSnapshotIncomplete;
        const data = try alloc.alloc(u8, count);
        defer {
            if (artifact.cipher != null) std.crypto.secureZero(u8, data);
            alloc.free(data);
        }
        std.base64.standard.Decoder.decode(data, incoming.data_base64) catch return error.SourceSnapshotCorrupt;
        if (!std.mem.eql(u8, &transfer.checksum(data), &incoming.digest)) return error.SourceSnapshotCorrupt;
        if (incoming.offset < receipt.next) {
            const prior = try alloc.alloc(u8, count);
            defer {
                if (artifact.cipher != null) std.crypto.secureZero(u8, prior);
                alloc.free(prior);
            }
            if (try reader.readAt(prior, incoming.offset) != prior.len or !std.mem.eql(u8, prior, data)) return error.SourceSnapshotCorrupt;
        } else {
            _ = try artifact.append(incoming.offset, data, &.{});
            receipt.next += count;
            // A failed previous receipt may leave an unacknowledged suffix.
            // Never preallocate the claimed artifact length.
            try artifact.file.setLength(io, try artifact.physicalSize(receipt.next));
            try artifact.file.sync(io);
            try cancellation.check();
            try save(alloc, io, root, receipt);
        }
        return .{ .complete = false, .next_offset = receipt.next };
    }
    if (receipt.next != receipt.total) return .{ .complete = false, .next_offset = receipt.next };
    if (size != try artifact.physicalSize(receipt.total)) return error.InvalidRestoreSourceCheckpoint;
    const verified = try @import("antfly_local_sources").storage_portable_source_verifier.stepReader(alloc, &reader, root, scope.digest(), descriptor.certificate, cancellation, .{ .bytes = @min(byte_budget, transfer.max_chunk_bytes) }, if (artifact.cipher) |*cipher| cipher else null);
    if (!verified.complete) return .{ .complete = false, .next_offset = receipt.next };
    return .{ .complete = try @import("restore_materialization.zig").stepPortableDecoder(alloc, io, reader, source.artifact, scope, owner_range, root, protection, cancellation), .next_offset = receipt.next };
}
