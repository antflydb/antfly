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

const std = @import("std");
const record_reader = @import("antfly-json").records;
const snapshot_files = @import("../storage/snapshot_files.zig");
const birth = @import("../metadata/native_primary_birth.zig");
const http = @import("../raft/transport/http_common.zig");
const auth = @import("internal_service_auth.zig");
const time = @import("antfly_platform").time;
const local = @import("antfly_local_sources");
const Context = local.api_operation.RequestContext;
const codec = local.storage_encrypted_backup;
const Sha256 = std.crypto.hash.sha2.Sha256;

pub const path = @import("../internal/routes.zig").native_primary_backup;
pub const content_type = "application/octet-stream";
pub const receipt_header = "X-Antfly-Native-Backup-Receipt";
pub const max_request_bytes = 4096;
pub const max_receipt_bytes = 4096;
pub const max_timeout_ms = local.api_backup_contract.max_backup_server_budget_ms;

pub const Request = struct {
    route: birth.BackupRouteRequest,
    backup_id: []const u8,
    minimum_index: u64 = 0,
    timeout_ms: u32,

    pub fn validate(self: Request) !void {
        try self.route.validate();
        try local.api_local_backups.validateBackupId(self.backup_id);
        if (self.timeout_ms == 0 or self.timeout_ms > max_timeout_ms) return error.InvalidBackupRequest;
    }
};

/// An unpublished node-local archive. The handler borrows this scratch
/// generation through stream completion or disconnect.
pub const Capture = struct {
    alloc: std.mem.Allocator,
    io: std.Io,
    directory: []const u8,
    file: std.Io.File,
    receipt: birth.BackupReceipt,
    read_owner: *const fn (Capture, []u8, u64) ?usize,
    close_owner: *const fn (Capture) void,

    /// Filesystem operations and their error sets belong to the image that
    /// opened the file. The linked API receives only bytes and a result.
    pub fn open(alloc: std.mem.Allocator, io: std.Io, directory: []const u8, artifact_path: []const u8, receipt: birth.BackupReceipt) !Capture {
        const file = try std.Io.Dir.openFileAbsolute(io, artifact_path, .{ .follow_symlinks = false });
        errdefer file.close(io);
        const stat = try file.stat(io);
        if (stat.kind != .file or stat.size != receipt.artifact_size_bytes) return error.BackupIntegrityFailure;
        return .{ .alloc = alloc, .io = io, .directory = directory, .file = file, .receipt = receipt, .read_owner = readOwned, .close_owner = closeOwned };
    }

    pub fn read(self: Capture, bytes: []u8, offset: u64) !void {
        const size = self.read_owner(self, bytes, offset) orelse return error.BackupTransferFailed;
        if (size != bytes.len) return error.BackupIntegrityFailure;
    }

    pub fn deinit(self: Capture) void {
        self.close_owner(self);
    }

    fn readOwned(self: Capture, bytes: []u8, offset: u64) ?usize {
        return self.file.readPositionalAll(self.io, bytes, offset) catch null;
    }

    fn closeOwned(self: Capture) void {
        self.file.close(self.io);
        removeScratch(self.io, self.directory);
        self.alloc.free(self.directory);
    }
};

pub fn createScratch(alloc: std.mem.Allocator, io: std.Io, replica_root: []const u8) ![]u8 {
    const root = try std.Io.Dir.cwd().realPathFileAlloc(io, replica_root, alloc);
    defer alloc.free(root);
    var nonce: [16]u8 = undefined;
    try io.randomSecure(&nonce);
    const dir = try std.fmt.allocPrint(alloc, "{s}/.native-backup-{s}", .{ root, std.fmt.bytesToHex(nonce, .lower) });
    errdefer alloc.free(dir);
    try std.Io.Dir.createDirAbsolute(io, dir, @fromBackingInt(@intCast(0o700)));
    return dir;
}

pub fn removeScratch(io: std.Io, directory: []const u8) void {
    snapshot_files.discardScratch(io, directory);
}

pub const Port = local.runtime_callback_abi.RequestPort(Request, local.api_operation.RequestContext, Capture);

/// Read only the bounded AFE prefix of a staged shard. Its exact bytes
/// travel under the receipt's ciphertext digest. Recovery must independently
/// verify the frames and wrapper before treating this claim as a dependency.
pub fn readShardClaim(a: std.mem.Allocator, io: std.Io, file: std.Io.File) !codec.TransferClaim {
    var prefix: [1024]u8 = undefined;
    var reader = file.reader(io, &prefix);
    return codec.TransferClaim.read(a, &reader.interface) catch |err| switch (err) {
        error.OutOfMemory => return err,
        error.ReadFailed => return reader.err orelse err,
        else => return error.BackupIntegrityFailure,
    };
}

pub fn validateReceipt(request: Request, receipt: birth.BackupReceipt) !void {
    var attempt: [32]u8 = undefined;
    Sha256.hash(request.backup_id, &attempt, .{});
    try receipt.validate(request.route.expected, attempt, request.minimum_index);
}

pub const Client = struct {
    executor: http.RequestExecutor,
    secret: []const u8,
    issuer: []const u8,

    /// The caller owns a fresh uncommitted sink. Publish it only after this
    /// returns the size- and digest-verified receipt.
    pub fn fetch(self: Client, a: std.mem.Allocator, endpoint: []const u8, request: Request, max_bytes: usize, sink: *std.Io.Writer, required_cipher: codec.Cipher, context: Context) !birth.BackupReceipt {
        try request.validate();
        try context.ensureActive();
        if (!@import("../metadata/managed_replica_cohort.zig").Candidate.validUrl(endpoint) or max_bytes == 0)
            return error.InvalidBackupRequest;
        var wire = request;
        wire.timeout_ms = @min(wire.timeout_ms, (try context.remainingTimeoutMs()) orelse wire.timeout_ms);
        const body = try std.json.Stringify.valueAlloc(a, wire, .{});
        defer a.free(body);
        if (body.len > max_request_bytes) return error.InvalidBackupRequest;
        const uri = try std.fmt.allocPrint(a, "{s}{s}", .{ std.mem.trimEnd(u8, endpoint, "/"), path });
        defer a.free(uri);
        const now = self.executor.realtimeNs() orelse time.realtimeNs();
        const token = try auth.tokenAlloc(a, .{ .secret = self.secret, .issuer = self.issuer }, @intCast(@divFloor(now, std.time.ns_per_s)));
        defer {
            std.crypto.secureZero(u8, token);
            a.free(token);
        }
        const cancellation = http.RequestCancellation.fromToken(context.deadlineCancellation());
        var receiver: Receiver = .{ .request = wire, .context = context, .sink = sink, .max_bytes = max_bytes, .required_cipher = required_cipher };
        const streamed = self.executor.executeStream(a, .{
            .method = .POST,
            .uri = uri,
            .content_type = "application/json",
            .headers = &.{.{ .name = auth.header_name, .value = token }},
            .body = body,
            .timeout_ms = wire.timeout_ms,
            .max_response_bytes = max_bytes,
            .cancellation = &cancellation,
        }, .{ .ptr = &receiver, .vtable = &.{ .start = Receiver.start, .write_all = Receiver.write, .flush = Receiver.flush } });
        if (receiver.mismatched_cipher) return error.BackupWriteCipherPolicyMismatch;
        const consumed = streamed catch |err| {
            try context.ensureActive();
            return err;
        };
        if (consumed != true) return error.UnsupportedOperation;
        const receipt = receiver.receipt orelse return error.BackupIntegrityFailure;
        if (receiver.bytes != receipt.artifact_size_bytes or !std.mem.eql(u8, &receiver.hasher.finalResult(), &receipt.artifact_sha256))
            return error.BackupIntegrityFailure;
        try context.ensureActive();
        try sink.flush();
        return receipt;
    }
};

test "native backup transfer checks a split cipher prefix before accepting the body" {
    var archive: [codec.cipher_prefix_bytes + 4]u8 = undefined;
    @memcpy(archive[0..codec.magic.len], codec.magic);
    @memcpy(archive[codec.cipher_prefix_bytes..], "body");
    for ([_]u16{ 1, @backingInt(codec.Cipher.aes256_gcm), std.math.maxInt(u16) }) |version| {
        std.mem.writeInt(u16, archive[codec.magic.len..][0..2], version, .little);
        var output: std.Io.Writer.Allocating = .init(std.testing.allocator);
        defer output.deinit();
        var receipt: birth.BackupReceipt = undefined;
        receipt.artifact_size_bytes = archive.len;
        var receiver: Receiver = .{
            .request = undefined,
            .context = .{},
            .sink = &output.writer,
            .max_bytes = archive.len,
            .required_cipher = .aes256_gcm,
            .receipt = receipt,
        };
        const split = codec.cipher_prefix_bytes - 1;
        try Receiver.write(&receiver, archive[0..split]);
        if (version == @backingInt(codec.Cipher.aes256_gcm)) {
            try Receiver.write(&receiver, archive[split..]);
            try std.testing.expectEqualSlices(u8, &archive, output.written());
            var expected: [32]u8 = undefined;
            Sha256.hash(&archive, &expected, .{});
            try std.testing.expectEqual(expected, receiver.hasher.finalResult());
        } else {
            try std.testing.expectError(error.BackupIntegrityFailure, Receiver.write(&receiver, archive[split..]));
            try std.testing.expect(!receiver.mismatched_cipher);
            try std.testing.expectEqualSlices(u8, archive[0..split], output.written());
        }
    }
}

const Receiver = struct {
    request: Request,
    context: Context,
    sink: *std.Io.Writer,
    max_bytes: usize,
    required_cipher: codec.Cipher,
    cipher_prefix: [codec.cipher_prefix_bytes]u8 = undefined,
    mismatched_cipher: bool = false,
    receipt: ?birth.BackupReceipt = null,
    bytes: u64 = 0,
    hasher: Sha256 = .init(.{}),

    fn start(ptr: *anyopaque, a: std.mem.Allocator, response: http.StreamingResponse) anyerror!void {
        const self: *Receiver = @ptrCast(@alignCast(ptr));
        if (self.receipt != null) return error.BackupIntegrityFailure;
        switch (response.status) {
            200 => {},
            401, 403 => return error.Forbidden,
            404 => return error.UnsupportedOperation,
            409 => return error.CatalogGenerationChanged,
            503 => return error.ReadUnavailable,
            504 => return error.DeadlineExceeded,
            else => return error.RemoteUnavailable,
        }
        if (!std.mem.eql(u8, response.content_type orelse "", content_type)) return error.BackupIntegrityFailure;
        var encoded: ?[]const u8 = null;
        for (response.headers) |header| {
            if (!std.ascii.eqlIgnoreCase(header.name, receipt_header)) continue;
            if (encoded != null or header.value.len > max_receipt_bytes) return error.BackupIntegrityFailure;
            encoded = header.value;
        }
        const parsed = try record_reader.parseFromSlice(birth.BackupReceipt, a, encoded orelse return error.BackupIntegrityFailure, .{});
        defer parsed.deinit();
        try validateReceipt(self.request, parsed.value);
        if (parsed.value.artifact_size_bytes > self.max_bytes) return error.BackupExpansionLimitExceeded;
        if (parsed.value.artifact_size_bytes < self.cipher_prefix.len) return error.BackupIntegrityFailure;
        self.receipt = parsed.value;
    }

    fn write(ptr: *anyopaque, bytes: []const u8) anyerror!void {
        const self: *Receiver = @ptrCast(@alignCast(ptr));
        try self.context.ensureActive();
        const receipt = self.receipt orelse return error.BackupIntegrityFailure;
        if (bytes.len > receipt.artifact_size_bytes - self.bytes) return error.BackupIntegrityFailure;
        if (self.bytes < self.cipher_prefix.len) {
            const offset: usize = @intCast(self.bytes);
            const len = @min(bytes.len, self.cipher_prefix.len - offset);
            @memcpy(self.cipher_prefix[offset..][0..len], bytes[0..len]);
            if (offset + len == self.cipher_prefix.len) {
                const suite = codec.declaredCipher(&self.cipher_prefix) catch return error.BackupIntegrityFailure;
                if (suite != self.required_cipher) {
                    self.mismatched_cipher = true;
                    return error.BackupWriteCipherPolicyMismatch;
                }
            }
        }
        try self.sink.writeAll(bytes);
        self.hasher.update(bytes);
        self.bytes += bytes.len;
    }

    fn flush(_: *anyopaque) anyerror!void {}
};
