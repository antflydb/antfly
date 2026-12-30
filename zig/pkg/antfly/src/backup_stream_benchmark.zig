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
const codec = @import("antfly_local_sources").storage_encrypted_backup;
const Keyring = @import("antfly_local_sources").common_secret_keyring.Keyring;

// A real key epoch spans 4096 full frames. Exercise the boundary and a
// partial tail with bounded memory, independently of the inference runtime.
const block_size = 256 * 1024;
const length = 4097 * block_size + 71;

fn now() i96 {
    return std.Io.Timestamp.now(std.testing.io, .awake).nanoseconds;
}

fn trial(dir: std.Io.Dir, ring: *Keyring, replacement: *Keyring, wrong: *Keyring, encrypted: bool, rekey: bool, block: []u8, scratch: []u8, workspace: []u8) !void {
    const io = std.testing.io;
    var fba = std.heap.FixedBufferAllocator.init(workspace);
    const a = fba.allocator();
    const file = try dir.createFile(io, "trial", .{ .read = true });
    defer file.close(io);
    const start = now();
    var output = file.writer(io, scratch);
    {
        var sealer = if (encrypted) try codec.Sealer.init(a, io, ring.provider(), "", &output.interface) else null;
        defer if (sealer) |*s| s.deinit(a);
        const writer = if (sealer) |*s| &s.interface else &output.interface;
        var offset: usize = 0;
        while (offset < length) {
            const count = @min(length - offset, block.len);
            std.mem.writeInt(u64, block[0..8], offset, .little);
            try writer.writeAll(block[0..count]);
            offset += count;
        }
        if (sealer) |*s| try s.finish();
        try output.interface.flush();
        try file.sync(io);
    }
    const written = now();
    const size = (try file.stat(io)).size;
    if (!encrypted) try std.testing.expectEqual(length, size);

    fba.reset();
    var input = file.reader(io, scratch);
    const read_start = now();
    {
        var opener = if (encrypted) try codec.Opener.init(a, ring.provider(), &input.interface, length) else null;
        defer if (opener) |*o| o.deinit(a);
        var offset: usize = 0;
        const plain = try a.alloc(u8, block.len);
        while (offset < length) {
            const count = @min(length - offset, block.len);
            const bytes = if (opener) |*o| try o.nextFrame() orelse return error.TruncatedBackup else blk: {
                try input.interface.readSliceAll(plain[0..count]);
                break :blk plain[0..count];
            };
            std.mem.writeInt(u64, block[0..8], offset, .little);
            if (!std.mem.eql(u8, block[0..count], bytes)) return error.WrongBackupContents;
            offset += count;
        }
        if (opener) |*o| try std.testing.expect(try o.nextFrame() == null);
    }
    const end = now();
    std.debug.print("archive encrypted={} logical_bytes={} physical_bytes={} write_sync_ns={} read_check_ns={}\n", .{ encrypted, length, size, written - start, end - read_start });
    if (!encrypted) return;

    // The sparse pass must fit a frame, group metadata and the local
    // envelope, without reserving a second frame for positional reads.
    const expected = blk: {
        var sparse = std.heap.FixedBufferAllocator.init(workspace[0 .. 768 * 1024]);
        const scan_start = now();
        var indexed = try codec.IndexedFile.init(sparse.allocator(), io, file, ring.provider(), size, length);
        defer indexed.deinit();
        const scanned = now();
        try std.testing.expectEqual(length, indexed.size);
        const restored = workspace[1024 * 1024 ..][0..block_size];
        var index: usize = std.math.divCeil(usize, length, block_size) catch unreachable;
        while (index != 0) {
            index -= 1;
            const offset = index * block_size;
            const n = try indexed.readAt(restored, offset);
            try std.testing.expectEqual(@min(length - offset, block_size), n);
            std.mem.writeInt(u64, block[0..8], offset, .little);
            if (!std.mem.eql(u8, block[0..n], restored[0..n])) return error.WrongBackupContents;
        }
        try indexed.checkUnchanged();
        std.debug.print("sparse groups={} allocator_end={} scan_ns={} reverse_check_ns={}\n", .{ indexed.groups.items.len, sparse.end_index, scanned - scan_start, now() - scanned });
        break :blk indexed.sha256.?;
    };

    // Each trial starts from the original, with independent source and
    // replacement keyrings. Count sync time but exclude recovery checks.
    const rotated = try dir.createFile(io, "rotated", .{ .read = true });
    defer dir.deleteFile(io, "rotated") catch {};
    defer rotated.close(io);
    var source = file.reader(io, scratch);
    var target = rotated.writer(io, workspace[1024 * 1024 ..][0 .. 64 * 1024]);
    var rotation = std.heap.FixedBufferAllocator.init(workspace[0 .. 320 * 1024]);
    const rotate_start = now();
    const synced = durable: {
        var issued = if (rekey)
            try codec.rekey(rotation.allocator(), io, ring.provider(), replacement.provider(), &source.interface, &target.interface, length)
        else
            try codec.rewrap(rotation.allocator(), io, ring.provider(), replacement.provider(), &source.interface, &target.interface, length);
        defer issued.deinit();
        try target.interface.flush();
        try rotated.sync(io);
        break :durable now();
    };
    const rotated_size = (try rotated.stat(io)).size;
    var check = std.heap.FixedBufferAllocator.init(workspace[0 .. 768 * 1024]);
    try std.testing.expectError(error.Unavailable, codec.IndexedFile.init(check.allocator(), io, rotated, ring.provider(), rotated_size, length));
    check.reset();
    try std.testing.expectError(error.CorruptInput, codec.IndexedFile.init(check.allocator(), io, rotated, wrong.provider(), rotated_size, length));
    check.reset();
    var recovered = try codec.IndexedFile.init(check.allocator(), io, rotated, replacement.provider(), rotated_size, length);
    defer recovered.deinit();
    try std.testing.expectEqual(length, recovered.size);
    try std.testing.expectEqualSlices(u8, &expected, &recovered.sha256.?);
    std.debug.print("rotation={s} physical_bytes={} rotate_sync_ns={} recover_check_ns={}\n", .{ if (rekey) "rekey" else "rewrap", rotated_size, synced - rotate_start, now() - synced });
}

test "backup stream epoch benchmark" {
    const io = std.testing.io;
    const a = std.testing.allocator;
    var tmp = std.testing.tmpDir(.{});
    defer tmp.cleanup();
    try tmp.dir.writeFile(io, .{ .sub_path = "ring", .data =
        \\{"active":"local","keys":[{"id":"local","key":"aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa","cipher":"aes256-gcm"}]}
    });
    const path = try tmp.dir.realPathFileAlloc(io, "ring", a);
    defer a.free(path);
    var ring: Keyring = .{ .alloc = a, .io = io, .path = path };
    try tmp.dir.writeFile(io, .{ .sub_path = "next", .data =
        \\{"active":"other","keys":[{"id":"other","key":"bbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbb","cipher":"aes256-gcm"}]}
    });
    const next_path = try tmp.dir.realPathFileAlloc(io, "next", a);
    defer a.free(next_path);
    var replacement: Keyring = .{ .alloc = a, .io = io, .path = next_path };
    try tmp.dir.writeFile(io, .{ .sub_path = "wrong", .data =
        \\{"active":"other","keys":[{"id":"other","key":"aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa","cipher":"aes256-gcm"}]}
    });
    const wrong_path = try tmp.dir.realPathFileAlloc(io, "wrong", a);
    defer a.free(wrong_path);
    var wrong: Keyring = .{ .alloc = a, .io = io, .path = wrong_path };
    const block = try a.alloc(u8, block_size);
    defer a.free(block);
    try io.randomSecure(block);
    const scratch = try a.alloc(u8, 64 * 1024);
    defer a.free(scratch);
    const workspace = try a.alloc(u8, 2 * 1024 * 1024);
    defer a.free(workspace);
    for ([_]bool{ false, true, true, false }, 0..) |encrypted, i| {
        try trial(tmp.dir, &ring, &replacement, &wrong, encrypted, i == 2, block, scratch, workspace);
    }
}
