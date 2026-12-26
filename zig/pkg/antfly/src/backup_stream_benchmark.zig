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

fn trial(dir: std.Io.Dir, ring: *Keyring, encrypted: bool, block: []u8, scratch: []u8, workspace: []u8) !void {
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
    }
    try output.interface.flush();
    try file.sync(io);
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
    const block = try a.alloc(u8, block_size);
    defer a.free(block);
    try io.randomSecure(block);
    const scratch = try a.alloc(u8, 64 * 1024);
    defer a.free(scratch);
    const workspace = try a.alloc(u8, 2 * 1024 * 1024);
    defer a.free(workspace);
    for ([_]bool{ false, true, true, false }) |encrypted| {
        try trial(tmp.dir, &ring, encrypted, block, scratch, workspace);
    }
}
