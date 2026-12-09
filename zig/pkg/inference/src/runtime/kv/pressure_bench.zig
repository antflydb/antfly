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

//! Run from zig/ with zig test -O ReleaseFast pkg/inference/src/runtime/kv/pressure_bench.zig --test-filter "KV pressure".
const std = @import("std");
const KvPool = @import("pool.zig").KvPool;

test "KV pressure: return cold CPU backing while preserving pinned blocks" {
    const io = std.testing.io;
    const a = std.heap.smp_allocator;
    for ([_]bool{ false, true }) |trim| {
        var pool = KvPool.init(.{ .backend = .native, .dtype = .f32, .num_kv_heads = 8, .head_dim = 128, .page_size_tokens = 16 });
        defer pool.deinit(a);
        const pinned = try pool.acquire(a);
        pool.storageMut(pinned).?.k_data[0] = 123;
        var ids: [127]u32 = undefined;
        for (&ids) |*id| id.* = try pool.acquire(a);
        var first_ns: [12]i96 = undefined;
        var cycle_ns: [12]i96 = undefined;
        var retained: usize = 0;
        var peak_payload: usize = 0;
        for (&first_ns, &cycle_ns) |*first, *cycle| {
            for (ids) |id| try pool.release(a, id);
            const start = std.Io.Clock.awake.now(io);
            if (trim) for (pool.free_list.items) |id| {
                const entry = pool.storageMut(id).?;
                try std.testing.expectEqual(@as(u32, 0), entry.meta.refcount);
                entry.deinit(a);
                entry.k_data = &.{};
                entry.v_data = &.{};
            };
            retained = 0;
            for (pool.blocks.items) |entry| retained += entry.k_data.len + entry.v_data.len;
            const begin = std.Io.Clock.awake.now(io);
            for (&ids, 0..) |*id, i| {
                const free_id = pool.free_list.items[pool.free_list.items.len - 1];
                const entry = pool.storageMut(free_id).?;
                if (entry.k_data.len == 0) {
                    const k = try a.alignedAlloc(u8, .@"4", pool.bytesPerKeyBlock());
                    errdefer a.free(k);
                    const v = try a.alignedAlloc(u8, .@"4", pool.bytesPerValueBlock());
                    entry.k_data = k;
                    entry.v_data = v;
                }
                id.* = try pool.acquire(a);
                if (i == 0) first.* = begin.durationTo(std.Io.Clock.awake.now(io)).nanoseconds;
            }
            cycle.* = start.durationTo(std.Io.Clock.awake.now(io)).nanoseconds;
            var live_payload: usize = 0;
            for (pool.blocks.items) |entry| live_payload += entry.k_data.len + entry.v_data.len;
            peak_payload = @max(peak_payload, live_payload);
            try std.testing.expectEqual(@as(u8, 123), pool.storageMut(pinned).?.k_data[0]);
        }
        std.mem.sort(i96, &first_ns, {}, std.sort.asc(i96));
        std.mem.sort(i96, &cycle_ns, {}, std.sort.asc(i96));
        std.debug.print("KV trim={} retained_KV_bytes={} peak_KV_bytes={} median_first_ns={} median_cycle_us={}\n", .{ trim, retained, peak_payload, @divTrunc(first_ns[5] + first_ns[6], 2), @divTrunc(cycle_ns[5] + cycle_ns[6], 2000) });
    }
}
