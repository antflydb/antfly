#!/usr/bin/env bash
# Copyright 2026 Antfly, Inc.
# SPDX-License-Identifier: Apache-2.0
#
# Licensed under the Apache License, Version 2.0 (the "License");
# you may not use this file except in compliance with the License.
# You may obtain a copy of the License at
#
#     http://www.apache.org/licenses/LICENSE-2.0
#
# Unless required by applicable law or agreed to in writing, software
# distributed under the License is distributed on an "AS IS" BASIS,
# WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
# See the License for the specific language governing permissions and
# limitations under the License.

# Build a common HBC-only driver on a clean copy of the requested revision.
set -euo pipefail
cd "$(git rev-parse --show-toplevel)"
rev=$(git rev-parse --verify "${1:?usage: run_hbc_quick.sh REV [INSERTS] [MODE] [local|bypass] [memory|mapped|cold] [SAMPLES]}^{commit}")
size=${2:-4096}
mode=${3:-mixed}
policy=${4:-local}
source_mode=${5:-memory}
samples=${6:-64}
target=${HBC_BUILD_TARGET:-native}
dims=${HBC_QUICK_DIMS:-128}
case "$dims" in 128|1536) ;; *) exit 2;; esac
case "$target" in native|aarch64-linux-musl|x86_64-linux-musl) ;; *) exit 2;; esac
case "$source_mode" in
  memory|mapped) ;;
  cold) [[ "$policy" == bypass && "$(uname -s)" == Linux && -n "${ANTFLY_BENCH_DENSE_IO_DEVICE:-}" ]] || { echo "cold requires Linux, bypass and ANTFLY_BENCH_DENSE_IO_DEVICE" >&2; exit 2; } ;;
  *) exit 2;;
esac
case "$policy" in local|bypass) ;; *) exit 2;; esac
case "$mode" in mixed|ingest|search) ;; *) exit 2;; esac
work=$(mktemp -d "${TMPDIR:-/tmp}/hbc-quick.XXXXXXXX")
trap 'rm -rf -- "$work"' EXIT
opt=${OPTIMIZE:-Debug}
device=zig/pkg/antfly-embedded/src/storage/benchmark_device_io.zig
driver=$(cat "$0" zig/tools/bench_hbc_quick.zig "$device" | shasum -a 256 | cut -d" " -f1)
cache="$PWD/zig/zig-out/quick/$rev-$driver-$(zig version)-$(uname -sm | tr " " _)-$target-$opt-$dims"
echo "revision=$rev zig=$(zig version) optimize=$opt driver=$driver mode=$mode suffix=$size cache=$policy source=$source_mode samples=$samples target=$target dims=$dims"
run_or_export() {
  if [[ "$target" != native ]]; then
    echo "binary=$cache"
    return
  fi
  "$cache" "$work/index" "$size" "$mode" "$policy" "$source_mode" "$samples"
}
if test -x "$cache"; then
  run_or_export
  exit
fi
mkdir -p "$(dirname "$cache")"
git archive "$rev" zig | tar -x -C "$work"
cp zig/tools/bench_hbc_quick.zig "$work/zig/tools/"
# Keep counters identical across revisions without replacing engine code.
cp "$device" "$work/zig/pkg/antfly-embedded/src/storage/quick_device_io.zig"
build_cache="$PWD/zig/.zig-cache"
cd "$work/zig"
# Reuse the isolated module graph even on branches predating the benchmark.
python3 - <<'PY'
from pathlib import Path
p=Path("pkg/antfly/build/benches.zig")
s=p.read_text()
assert s.count("tools/bench_hbc_publication.zig")==1
p.write_text(s.replace("tools/bench_hbc_publication.zig","tools/bench_hbc_quick.zig"))
# Exercise the native writer's existing test budget in this disposable
# archive only. No production executable accepts this override.
io=Path("pkg/antfly-embedded/src/storage/lsm_backend/storage_io.zig")
adapter=io.parent.parent/"hbc_adapter.zig"
# Older release branches retain the checkpoint descriptor only in tests.
# Capture it alongside the opened segments in this benchmark executable too.
# Reading the writer's current checkpoint twice would hide a stale generation.
source = adapter.read_text()
if "peer_checkpoint:" not in source:
    state = "    retained_segments: []posting_segment_store_mod.RetainedSegment,"
    opened = ".retained_segments = opened.segments,"
    if source.count(state) != 1 or source.count(opened) != 1:
        raise RuntimeError("cannot identify the pinned HBC checkpoint")
    source = source.replace(state, state + "\n    peer_checkpoint: ?vectorindex_posting_wal.Checkpoint = null,")
    adapter.write_text(source.replace(opened, ".peer_checkpoint = opened.store.checkpoint,\n            " + opened))
if io.exists() and "pub fn capEdgeBudgetForTest" in io.read_text():
    guard='if (!builtin.is_test) @compileError("test-only edge pressure");'
    source=io.read_text()
    assert source.count(guard)==1
    io.write_text(source.replace(guard, ""))
    marker="var writer = StreamingPostingWriter.init(build_alloc, staged_writer.output(), self.resource_manager);"
    source=adapter.read_text()
    assert source.count(marker)==1
    adapter.write_text(source.replace(marker, marker + """
        if (self.kind == .delta and std.c.getenv("ANTFLY_BENCH_HBC_SCALED_EDGES") != null) {
            writer.sink.capEdgeBudgetForTest(1024 * 1024);
            std.debug.print("quick_edge_limit bytes=1048576\\n", .{});
        }"""))
    # Insert cgroup sampling only into the disposable standalone build.
    # Older revisions without the stage boundaries can run other profiles.
    source=adapter.read_text()
    marks=("stage_started_ns","overlay_finished_ns","topology_finished_ns","scans_finished_ns","directory_finished_ns")
    if all(source.count(f"const {mark} = nowNs();")==1 for mark in marks):
        for mark,phase in zip(marks,("begin","overlay","topology","scans","directory")):
            needle=f"const {mark} = nowNs();"
            source=source.replace(needle,needle+f'\n        try quickWorkerSample(covered_source_sequence, "{phase}");')
        adapter.write_text(source)
PY
echo "pub const quick_dims = $dims;" >>pkg/antfly-embedded/src/storage/hbc_adapter.zig
cat >>pkg/antfly-embedded/src/storage/hbc_adapter.zig <<'ZIG'

// Force several owner handoffs on the small recovery fixture. This
// declaration exists only in the standalone benchmark's disposable tree.
pub fn quickCheckpointInterruption() u8 {
    const mode = std.c.getenv("ANTFLY_BENCH_HBC_INTERRUPT") orelse return 0;
    return switch (mode[0]) {
        '1' => 1, // Drop the suffix as the original planner did.
        '2' => 2, // Keep the suffix while yielding admission.
        else => 0,
    };
}

pub fn quickWalWaveLimit() usize {
    return if (std.c.getenv("ANTFLY_BENCH_HBC_SHORT_WAVES") != null) 256 else 65536;
}
pub const QuickDeviceIo = @import("quick_device_io.zig");
// Configured before any worker is started. Each sample covers the whole
// cgroup, including any concurrent search. Never attribute it to a thread.
pub var quick_worker_io: ?std.Io = null;
fn quickWorkerSample(sequence: u64, comptime phase: []const u8) !void {
    const io = quick_worker_io orelse return;
    const sample = (try QuickDeviceIo.Device.sampleWithIo(io)) orelse return error.MissingDevice;
    std.debug.print("quick_worker sequence={} phase={s} reads={} bytes={} writes={} written={}\n", .{sequence,phase,sample.reads,sample.bytes,sample.writes.?,sample.written.?});
}

pub const QuickResources = resource_manager_mod.ResourceManager;
pub fn quickProcessAllocator() std.mem.Allocator {
    return platform.allocator.processAllocator(platform.allocator.concurrentFallback());
}
// Only used on the private, disposable index after all readers have joined.
pub fn quickEvictCheckpoint(idx: *HBCIndex, io: std.Io, depth: usize) !void {
    if (comptime builtin.os.tag != .linux) return error.RequiresLinux;
    const gen = idx.retainCurrentExperimentalPostingReadGeneration() orelse return error.NoGeneration;
    defer gen.release();
    const root = experimentalPostingRootState(gen) orelse return error.NoGeneration;
    const store = &idx.experimental_posting_write_store.?;
    const checkpoint = root.peer_checkpoint orelse return error.WrongCheckpointBoundary;
    const current = store.checkpoint orelse return error.WrongCheckpointBoundary;
    if (depth == 0 or checkpoint.segmentCount() != depth or current.segmentCount() != depth or
        root.retained_segments.len != depth) return error.WrongCheckpointBoundary;
    for (root.retained_segments, 0..) |segment, i| {
        if (!std.meta.eql(checkpoint.segment(i), current.segment(i))) return error.WrongCheckpointBoundary;
        const path = try posting_segment_store_mod.checkpointSegmentPathAlloc(idx.alloc, store.root_dir, checkpoint.segment(i).generation);
        defer idx.alloc.free(path);
        const file = try std.Io.Dir.cwd().openFile(io, path, .{});
        defer file.close(io);
        const map = segment.mappedBytes() orelse return error.MissingMappedBase;
        try file.sync(io);
        const pages = try QuickDeviceIo.evictSyncedFixtureIo(idx.alloc, io, file, map);
        std.debug.print("quick_evicted segment={} pages={} bytes={}\n", .{ i, pages, map.len });
    }
}
// Replay just the singleton charge lookups in admission order. Both
// implementations use the same winning rows and the same immutable root.
pub fn quickScanCharges(idx: *HBCIndex, io: std.Io, depth: usize) !void {
    if (comptime builtin.os.tag != .linux) return error.RequiresLinux;
    const gen = idx.retainCurrentExperimentalPostingReadGeneration() orelse return error.NoGeneration;
    defer gen.release();
    const root = experimentalPostingRootState(gen) orelse return error.NoGeneration;
    // The quick driver is also compiled against unmodified base revisions.
    if (comptime !@hasField(ExperimentalPostingReadState.DeltaScanBlock, "scan_bytes")) return error.UnsupportedChargeProfile;
    if (root.delta_scan_blocks.count() == 0) return error.NoDeltaScans;
    std.debug.print("quick_charge_selection production=true\n", .{});
    var signature: ?u64 = null;
    for ([_]bool{false,true,true,false}) |cached| {
        try quickEvictCheckpoint(idx, io, depth);
        const initial = (try QuickDeviceIo.Device.sampleWithIo(io)) orelse return error.MissingDevice;
        const start = nowNs();
        var hash = std.hash.Wyhash.init(0);
        var ids = root.leaf_scan_bytes.keyIterator();
        var rows: usize = 0;
        while (ids.next()) |id| {
            const block = (try root.deltaScanBlockIfCurrent(id.*)) orelse continue;
            // Measure actual query selection, including owner resolution
            // and the generation-bound handle. Never substitute a direct
            // field read when the production selector is unavailable.
            const bytes = if (cached) admission: {
                var probe: vectorindex_search_types.FlatCentroidProbe = .{ .posting_id = id.*, .distance = 0, .error_bound = 0 };
                var lease: HBCIndex.SearchAdmissionLease = .{};
                const values = vectorindex_quantized_directory.ScanBytes{
                    .filtered = try HBCIndex.selectedLeafScanBytes(gen, &probe, true, &lease),
                    .unfiltered = try HBCIndex.selectedLeafScanBytes(gen, &probe, false, &lease),
                };
                const handle = probe.native_scan_handle orelse return error.MissingHandle;
                if (lease.fallback_scan_leaves != 0 or handle.entry_index != 0 or
                    handle.generation != @as(*const anyopaque, gen) or
                    handle.directory != @as(*anyopaque, &block.directory)) return error.InvalidHandle;
                break :admission values;
            } else vectorindex_quantized_directory.ScanBytes{
                .filtered = block.directory.scanBytes(id.*,true) orelse return error.NoCharge,
                .unfiltered = block.directory.scanBytes(id.*,false) orelse return error.NoCharge,
            };
            const pair = [_]u64{id.*,bytes.filtered,bytes.unfiltered};
            hash.update(std.mem.asBytes(&pair));
            rows += 1;
        }
        const elapsed = nowNs() -| start;
        const stats = try ((try QuickDeviceIo.Device.sampleWithIo(io)) orelse return error.MissingDevice).difference(initial);
        const digest = hash.final();
        if (rows != root.delta_scan_blocks.count() or (signature != null and signature.? != digest)) return error.ChangedCharges;
        if (!cached and stats.reads == 0) return error.NoPhysicalReads;
        signature = digest;
        std.debug.print("quick_charges retained={} rows={} elapsed_ns={} reads={} bytes={} digest={x}\n", .{cached,rows,elapsed,stats.reads,stats.bytes,digest});
    }
}
pub fn quickStart(idx: *HBCIndex, full: bool) !void {
    if (!try idx.startExperimentalPostingCheckpointBuild(&idx.experimental_posting_write_store.?, if (full) .full else .delta)) return error.NotStarted;
}
pub fn quickWait(idx: *HBCIndex) !struct { queued_ns: u64, completed_ns: u64 } {
    const job = idx.experimental_posting_checkpoint_build.?;
    job.awaitCompletion();
    if (job.build_error) |err| return err;
    const result = job.result orelse return error.NoOutput;
    if (@hasField(@TypeOf(job.pacing), "pause") and std.c.getenv("ANTFLY_BENCH_HBC_WRITE_PRESSURE") != null) {
        const pause = job.pacing.pause;
        std.debug.print("quick_pressure kind={s} write_ns={} query_ns={} read_queue_ns={} short_slices={}\n", .{ @tagName(job.kind), pause.write_ns, pause.query_ns, pause.read_queue_ns, pause.short_write_slices });
    }
    std.debug.print("quick_build wal={} bytes={} readers_ns={} append_ns={}\n", .{ job.flattened_wal_bytes, result.segment_len, job.readers_stage_ns, job.delta_append_ns });
    return .{ .queued_ns = job.queued_ns, .completed_ns = job.completed_ns };
}
ZIG
set -- bench-hbc-publication -j3 -Doptimize="$opt"
if [[ "$target" != native ]]; then set -- "$@" "-Dtarget=$target"; fi
zig build --cache-dir "$build_cache" "$@"
cp zig-out/bin/bench_hbc_publication "$cache.$$"
mv "$cache.$$" "$cache"
run_or_export
