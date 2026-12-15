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

//! Random-access scratch for one index builder. Only the running builder
//! holds the ephemeral key. Completed blocks can be patched and re-sealed.
const std = @import("std");
const scratch = @import("antfly_platform").scratch;

pub const block_size = 64 * 1024;
pub const Spool = scratch.BlockSpool(block_size);
pub const wireLength = Spool.wireLength;

/// Leave room for the four-way 64 KiB read cache under a 96 KiB limit.
pub const RunFile = scratch.BufferedFile(8 * 1024);
pub const TemporaryRun = scratch.TemporaryFile(RunFile.page_size);
pub const TemporaryArtifact = scratch.TemporaryFile(block_size);
/// Atomic artifacts transfer their state to a reader with the same geometry.
pub const ArtifactFile = scratch.BufferedFile(block_size);

test "encrypted full text scratch rejects replay after truncation and regrowth" {
    const wire_size = wireLength(RunFile.page_size);
    const a = std.testing.allocator;
    const io = std.testing.io;
    var tmp = std.testing.tmpDir(.{});
    defer tmp.cleanup();
    const file = try tmp.dir.createFile(io, "run", .{ .read = true });
    defer file.close(io);
    const run = try RunFile.create(a, io);
    defer run.destroy(a);

    const bytes = try a.alloc(u8, 3 * RunFile.page_size);
    defer a.free(bytes);
    @memset(bytes, 'x');
    try run.append(file, io, 0, bytes);
    try std.testing.expectEqual(0, run.spool.state.rewrites.capacity);
    try std.testing.expectEqual(3 * (RunFile.page_size + 16), (try file.stat(io)).size);
    const previous = try a.alloc(u8, wire_size);
    defer a.free(previous);
    try std.testing.expectEqual(previous.len, try file.readPositionalAll(io, previous, 2 * wire_size));

    var sample: [64]u8 = undefined;
    try std.testing.expectEqual(sample.len, try file.readPositionalAll(io, &sample, 0));
    try std.testing.expect(!std.mem.eql(u8, &sample, previous[0..sample.len]));

    // The partial second block moves into the tail. Both the second and
    // third offsets are reused when the compacted run grows again.
    const retained = RunFile.page_size + 37;
    try run.truncate(file, io, bytes.len, retained);
    @memset(bytes[retained .. 2 * RunFile.page_size], 'y');
    try run.append(file, io, retained, bytes[retained..]);
    // The third page has identical plaintext at the same offset. It must
    // use a different nonce after compaction recycled its physical space.
    try std.testing.expectEqual(sample.len, try file.readPositionalAll(io, &sample, 2 * wire_size));
    try std.testing.expect(!std.mem.eql(u8, &sample, previous[0..sample.len]));
    const out = try a.alloc(u8, bytes.len);
    defer a.free(out);
    try run.read(file, io, bytes.len, 0, out);
    try std.testing.expectEqualSlices(u8, bytes, out);
    // Reading the first block evicts the cached third block.
    try run.read(file, io, bytes.len, 0, out[0..1]);
    try file.writePositionalAll(io, previous, 2 * wire_size);
    try std.testing.expectError(error.AuthenticationFailed, run.read(file, io, bytes.len, 2 * RunFile.page_size, out[0..1]));
}
