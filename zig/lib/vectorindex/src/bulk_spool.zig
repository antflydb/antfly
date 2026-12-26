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

//! Private scratch format for offline HBC construction. Each partition is
//! consumed sequentially. Consumed parents are removed before descending
//! into their children.
const std = @import("std");
const Files = @import("antfly_platform").scratch.Files;
const identity = @import("bulk_identity.zig");
const Crc32 = @import("antfly_hash").Crc32;

pub const Spool = struct {
    files: Files,
    io: std.Io,
    dims: usize,
    next_file: u64 = 0,
    /// Only a bounded subtree is admitted here. Compact descendants point
    /// into these immutable checked bytes, never a corpus-sized random gather.
    canonical: ?[]const u8 = null,
    compact_rows: u64 = 0,
    written_bytes: u64 = 0,
    read_bytes: u64 = 0,

    pub const Partition = struct {
        name: [16]u8,
        count: usize = 0,
        metadata_bytes: usize = 0,
        sample_count: usize = 0,
        indirect: bool = false,
        identities_verified: bool = false,
        identity_read_bytes: u64 = 0,
        identity_written_bytes: u64 = 0,
        identity_merge_inputs: u8 = 0,
    };

    pub fn init(a: std.mem.Allocator, dir: std.Io.Dir, io: std.Io, dims: usize) Spool {
        return .{ .files = .{ .a = a, .dir = dir, .io = io }, .io = io, .dims = dims };
    }

    pub fn deinit(self: *Spool) void {
        self.files.deinit();
    }

    pub fn create(self: *Spool, buffer: []u8) !Output {
        const name = std.fmt.bytesToHex(std.mem.asBytes(&self.next_file), .lower);
        self.next_file = try std.math.add(u64, self.next_file, 1);
        return .{ .partition = .{ .name = name }, .writer = try self.files.create(&name, buffer), .dims = self.dims, .owner = self };
    }

    pub const Input = struct {
        file: ?Files.Reader = null,
        memory: std.Io.Reader = .fixed(&.{}),

        fn readSliceAll(self: *Input, bytes: []u8) !void {
            if (self.file) |*file| {
                file.readSliceAll(bytes) catch |err| return if (err == error.AuthenticationFailed) error.CorruptBulkSpool else err;
            } else try self.memory.readSliceAll(bytes);
        }

        fn takeInt(self: *Input, comptime T: type, comptime endian: std.builtin.Endian) !T {
            var bytes: [@sizeOf(T)]u8 = undefined;
            try self.readSliceAll(&bytes);
            return std.mem.readInt(T, &bytes, endian);
        }

        pub fn close(self: *Input) void {
            if (self.file) |*file| file.close();
        }
    };

    /// The only full partition beneath an active canonical region is that
    /// region itself. Route and sample its retained bytes instead of issuing
    /// another file scan. Descendants still read their compact ordinal files.
    pub fn openInput(self: *Spool, partition: Partition, buffer: []u8) !Input {
        if (!partition.indirect) if (self.canonical) |bytes| return .{ .memory = .fixed(bytes) };
        const bytes = if (partition.indirect)
            std.math.mul(u64, partition.count, 12) catch return error.InvalidBulkSpoolCount
        else
            std.math.add(u64, std.math.mul(u64, partition.count, self.dims * 4 + 14) catch return error.InvalidBulkSpoolCount, partition.metadata_bytes) catch return error.InvalidBulkSpoolCount;
        self.read_bytes = std.math.add(u64, self.read_bytes, bytes) catch return error.InvalidBulkSpoolCount;
        return .{ .file = try self.files.open(&partition.name, buffer) };
    }

    pub fn readRow(self: *const Spool, partition: Partition, reader: *Input, key: []u8, vector: []f32, physical_offset: u64) !Row {
        if (!partition.indirect) {
            var row = try read(reader, key, vector);
            row.offset = physical_offset;
            return row;
        }
        var encoded: [8]u8 = undefined;
        try reader.readSliceAll(&encoded);
        if (try reader.takeInt(u32, .little) != Crc32.hash(&encoded)) return error.CorruptBulkSpool;
        const offset = std.mem.readInt(u64, &encoded, .little);
        const canonical = self.canonical orelse return error.CorruptBulkSpool;
        if (offset >= canonical.len) return error.CorruptBulkSpool;
        var source: std.Io.Reader = .fixed(canonical[@intCast(offset)..]);
        var row = try read(&source, key, vector);
        row.offset = offset;
        return row;
    }

    /// Legacy/unverified spools get one sequential census before any index
    /// writes. Normal lake producers collect it while writing the root.
    pub fn verifyIdentities(self: *Spool, a: std.mem.Allocator, partition: Partition, options: identity.Options) !void {
        const census = try identity.Census.create(a, self.files.dir, self.io, options);
        defer census.deinit();
        const buffer = try a.alloc(u8, 64 * 1024);
        defer a.free(buffer);
        const key = try a.alloc(u8, std.math.maxInt(u16));
        defer a.free(key);
        defer std.crypto.secureZero(u8, key);
        const vector = try a.alloc(f32, self.dims);
        defer a.free(vector);
        defer std.crypto.secureZero(u8, std.mem.sliceAsBytes(vector));
        var input = try self.openInput(partition, buffer);
        defer input.close();
        for (0..partition.count) |i| {
            if (i % 256 == 0) if (options.check) |callback| try callback(options.context.?);
            const row = try self.readRow(partition, &input, key, vector, 0);
            try census.append(row.id);
        }
        try census.finish(partition.count);
    }

    pub fn remove(self: *Spool, partition: Partition) void {
        self.files.remove(&partition.name);
        self.files.remove(&sampleName(partition));
    }

    pub fn openSample(self: *const Spool, partition: Partition, buffer: []u8) !Input {
        return .{ .file = try self.files.open(&sampleName(partition), buffer) };
    }

    pub fn canonicalBytes(self: *const Spool, a: std.mem.Allocator, partition: Partition, size: usize) ![]u8 {
        if (try self.files.fileSize(&partition.name) != size) return error.InvalidBulkSpoolCount;
        return self.files.readFileRangeAlloc(a, &partition.name, 0, size);
    }
};

fn sampleName(partition: Spool.Partition) [23]u8 {
    return partition.name ++ ".sample".*;
}

const Sample = struct {
    arena: std.heap.ArenaAllocator,
    ids: []u64,
    vectors: []f32,
    random: std.Random.DefaultPrng,

    fn deinit(self: *Sample) void {
        std.crypto.secureZero(u8, std.mem.sliceAsBytes(self.ids));
        std.crypto.secureZero(u8, std.mem.sliceAsBytes(self.vectors));
        self.arena.deinit();
    }
};

pub const Output = struct {
    sample: ?Sample = null,
    partition: Spool.Partition,
    writer: Files.Writer,
    dims: usize,
    owner: *Spool,
    identity_census: ?*identity.Census = null,

    pub fn enableIdentityCensus(self: *Output, a: std.mem.Allocator, options: identity.Options) !void {
        if (self.partition.count != 0 or self.identity_census != null) return error.InvalidBulkBuildConfig;
        self.identity_census = try identity.Census.create(a, self.owner.files.dir, self.owner.io, options);
    }

    /// At most one bounded reservoir per open child, released on finish.
    pub fn enableSample(self: *Output, allocator: std.mem.Allocator, rows: usize, bytes: usize, seed: u64) !void {
        if (self.partition.count != 0 or self.sample != null) return error.InvalidBulkBuildConfig;
        const count = @min(rows, bytes / (self.dims * @sizeOf(f32)));
        if (count == 0) return;
        var arena = std.heap.ArenaAllocator.init(allocator);
        errdefer arena.deinit();
        const ids = try arena.allocator().alloc(u64, count);
        const vectors = try arena.allocator().alloc(f32, count * self.dims);
        self.sample = .{ .arena = arena, .ids = ids, .vectors = vectors, .random = .init(seed) };
    }

    pub fn append(self: *Output, id: u64, key: []const u8, vector: []const f32) !void {
        return self.appendLocated(id, key, vector, 0);
    }
    pub fn appendLocated(self: *Output, id: u64, key: []const u8, vector: []const f32, offset: u64) !void {
        if (vector.len != self.dims) return error.InvalidDimensions;
        for (vector) |value| {
            if (!std.math.isFinite(value)) return error.InvalidBulkSpoolVector;
        }
        const len = std.math.cast(u16, key.len) orelse return error.BulkSpoolKeyTooLong;
        if (self.partition.indirect) {
            var encoded: [8]u8 = undefined;
            std.mem.writeInt(u64, &encoded, offset, .little);
            try self.writer.interface.writeAll(&encoded);
            try self.writer.interface.writeInt(u32, Crc32.hash(&encoded), .little);
            self.owner.written_bytes += 12;
            self.owner.compact_rows += 1;
        } else {
            var header: [10]u8 = undefined;
            std.mem.writeInt(u64, header[0..8], id, .little);
            std.mem.writeInt(u16, header[8..10], len, .little);
            var checksum = Crc32.init();
            checksum.update(&header);
            checksum.update(key);
            checksum.update(std.mem.sliceAsBytes(vector));
            try self.writer.interface.writeAll(&header);
            try self.writer.interface.writeAll(key);
            try self.writer.interface.writeAll(std.mem.sliceAsBytes(vector));
            try self.writer.interface.writeInt(u32, checksum.final(), .little);
            self.owner.written_bytes += 14 + key.len + vector.len * @sizeOf(f32);
        }
        if (self.sample) |*sample| {
            const row = self.partition.count;
            const slot = if (row < sample.ids.len) row else sample.random.random().uintLessThan(usize, row + 1);
            if (slot < sample.ids.len) {
                sample.ids[slot] = id;
                @memcpy(sample.vectors[slot * self.dims ..][0..self.dims], vector);
            }
        }
        if (self.identity_census) |census| try census.append(id);
        self.partition.count += 1;
        self.partition.metadata_bytes += key.len;
    }

    pub fn finish(self: *Output) !Spool.Partition {
        try self.writer.finish();
        if (self.identity_census) |census| {
            try census.finish(self.partition.count);
            self.partition.identity_read_bytes = census.read_bytes;
            self.partition.identity_written_bytes = census.written_bytes;
            self.partition.identity_merge_inputs = census.max_merge_inputs;
            census.deinit();
            self.identity_census = null;
            self.partition.identities_verified = true;
        }
        if (self.sample) |*sample| {
            var buffer: [64 * 1024]u8 = undefined;
            var writer = try self.owner.files.create(&sampleName(self.partition), &buffer);
            defer writer.close();
            const count = @min(self.partition.count, sample.ids.len);
            for (sample.ids[0..count], 0..) |id, row| {
                var header: [8]u8 = undefined;
                std.mem.writeInt(u64, &header, id, .little);
                const bytes = std.mem.sliceAsBytes(sample.vectors[row * self.dims ..][0..self.dims]);
                var checksum = Crc32.init();
                checksum.update(&header);
                checksum.update(bytes);
                try writer.interface.writeAll(&header);
                try writer.interface.writeAll(bytes);
                try writer.interface.writeInt(u32, checksum.final(), .little);
            }
            try writer.finish();
            self.partition.sample_count = count;
            sample.deinit();
            self.sample = null;
        }
        self.writer.close();
        return self.partition;
    }

    pub fn abort(self: *Output) void {
        self.writer.close();
        if (self.identity_census) |census| census.deinit();
        self.identity_census = null;
        if (self.sample) |*sample| sample.deinit();
        self.sample = null;
        self.owner.remove(self.partition);
    }
};

pub const Row = struct {
    id: u64,
    key: []const u8,
    offset: u64 = 0,
};

pub fn read(reader: anytype, key: []u8, vector: []f32) !Row {
    var header: [10]u8 = undefined;
    try reader.readSliceAll(&header);
    const id = std.mem.readInt(u64, header[0..8], .little);
    const len = std.mem.readInt(u16, header[8..10], .little);
    if (len > key.len) return error.BulkSpoolKeyTooLong;
    // A later vector frame or checksum may fail after returning the key.
    errdefer std.crypto.secureZero(u8, key[0..len]);
    try reader.readSliceAll(key[0..len]);
    errdefer std.crypto.secureZero(u8, std.mem.sliceAsBytes(vector));
    try reader.readSliceAll(std.mem.sliceAsBytes(vector));
    var checksum = Crc32.init();
    checksum.update(&header);
    checksum.update(key[0..len]);
    checksum.update(std.mem.sliceAsBytes(vector));
    if (try reader.takeInt(u32, .little) != checksum.final()) return error.CorruptBulkSpool;
    return .{ .id = id, .key = key[0..len] };
}

pub fn readSample(reader: *Spool.Input, vector: []f32) !u64 {
    var header: [8]u8 = undefined;
    try reader.readSliceAll(&header);
    errdefer std.crypto.secureZero(u8, std.mem.sliceAsBytes(vector));
    try reader.readSliceAll(std.mem.sliceAsBytes(vector));
    var checksum = Crc32.init();
    checksum.update(&header);
    checksum.update(std.mem.sliceAsBytes(vector));
    if (try reader.takeInt(u32, .little) != checksum.final()) return error.CorruptBulkSpool;
    return std.mem.readInt(u64, &header, .little);
}

test "spooled bulk row failure erases key and vector after a damaged checksum" {
    var data: [10 + 3 + 4 + 4]u8 = @splat(42);
    std.mem.writeInt(u16, data[8..10], 3, .little);
    const checksum = Crc32.hash(data[0..17]);
    std.mem.writeInt(u32, data[17..21], checksum ^ 1, .little);
    var input: Spool.Input = .{ .memory = .fixed(&data) };
    var key: [4]u8 = @splat(9);
    var vector: [1]f32 = undefined;
    try std.testing.expectError(error.CorruptBulkSpool, read(&input, &key, &vector));
    try std.testing.expectEqualSlices(u8, &.{ 0, 0, 0, 9 }, &key);
    try std.testing.expectEqual(@as(f32, 0), vector[0]);
    input = .{ .memory = .fixed(data[0..12]) };
    try std.testing.expectError(error.EndOfStream, readSample(&input, &vector));
    try std.testing.expectEqual(@as(f32, 0), vector[0]);
}

test "spooled bulk partitions and samples seal ranges and reject replay across attempts" {
    const a = std.testing.allocator;
    const io = std.testing.io;
    var tmp = std.testing.tmpDir(.{ .iterate = true });
    defer tmp.cleanup();
    const key = "private-vector-document-5fb1";
    const vector = [_]f32{ 3.12345, -1.562, 6.95509, 2.5321 };
    var previous: ?[]u8 = null;
    defer if (previous) |bytes| a.free(bytes);
    for (0..2) |attempt| {
        var spool = Spool.init(a, tmp.dir, io, vector.len);
        defer spool.deinit();
        var buffer: [128]u8 = undefined;
        var output = try spool.create(&buffer);
        const partition = blk: {
            errdefer output.abort();
            try output.enableSample(a, 8, 1024, 1);
            for (0..19) |i| try output.append(i + 1, key, &vector);
            try std.testing.expectError(error.FileNotFound, spool.files.fileSize(&output.partition.name));
            break :blk try output.finish();
        };
        const raw = try tmp.dir.readFileAlloc(io, &partition.name, a, .limited(2048));
        defer a.free(raw);
        try std.testing.expect(std.mem.indexOf(u8, raw, key) == null);
        const sample_name = sampleName(partition);
        const sample = try tmp.dir.readFileAlloc(io, &sample_name, a, .limited(1024));
        defer a.free(sample);
        try std.testing.expect(std.mem.indexOf(u8, sample, std.mem.sliceAsBytes(&vector)) == null);
        const size = 19 * (key.len + 14 + @sizeOf(@TypeOf(vector)));
        const all = try spool.canonicalBytes(a, partition, size);
        defer a.free(all);
        const slice = try spool.files.readFileRangeAlloc(a, &partition.name, 109, 372);
        defer a.free(slice);
        try std.testing.expectEqualSlices(u8, all[109..][0..372], slice);
        var actual: [vector.len]f32 = undefined;
        {
            var input = try spool.openInput(partition, &buffer);
            defer input.close();
            var name: [key.len]u8 = undefined;
            for (0..19) |i| {
                const row = try spool.readRow(partition, &input, &name, &actual, 0);
                try std.testing.expectEqual(i + 1, row.id);
                try std.testing.expectEqualStrings(key, row.key);
                try std.testing.expectEqualSlices(f32, &vector, &actual);
            }
        }
        var sample_buffer: [64 * 1024]u8 = undefined;
        {
            var input = try spool.openSample(partition, &sample_buffer);
            defer input.close();
            _ = try readSample(&input, &actual);
            try std.testing.expectEqualSlices(f32, &vector, &actual);
        }
        if (attempt == 0) {
            previous = try a.dupe(u8, raw);
            try tmp.dir.writeFile(io, .{ .sub_path = &sample_name, .data = sample[0 .. sample.len - 1] });
            try std.testing.expectError(error.AuthenticationFailed, spool.openSample(partition, &sample_buffer));
        } else {
            try std.testing.expect(!std.mem.eql(u8, previous.?, raw));
            try tmp.dir.writeFile(io, .{ .sub_path = &partition.name, .data = previous.? });
            try std.testing.expectError(error.AuthenticationFailed, spool.canonicalBytes(a, partition, size));
        }
    }
    var iterator = tmp.dir.iterate();
    try std.testing.expect(try iterator.next(io) == null);
}
