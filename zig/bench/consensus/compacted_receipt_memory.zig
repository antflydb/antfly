// SPDX-License-Identifier: Apache-2.0

//! Measure the live heap of a recovered voter separately from its WAL.
const std = @import("std");
const quepaxa = @import("quepaxa");
const Wal = quepaxa.testing.MemoryWal;
const Log = quepaxa.ReplicaLog(3, Wal);

fn fingerprint(bytes: []const u8) !?Log.RequestFingerprint {
    var hash: Log.RequestFingerprint = undefined;
    std.crypto.hash.Blake3.hash(bytes, &hash, .{});
    return hash;
}

pub fn main(init: std.process.Init) !void {
    try measure(init.gpa, .fingerprinted);
    try measure(init.gpa, .exact_only);
    try measure(init.gpa, .slot_bound);
    try measureWindowed(init.gpa);
    const args = try init.minimal.args.toSlice(init.arena.allocator());
    if (args.len == 2 and std.mem.eql(u8, args[1], "--churn")) return measureExpiry(init.gpa);
    if (args.len != 1) return error.InvalidArguments;
}

fn measureWindowed(a: std.mem.Allocator) !void {
    const count = 65_536;
    const config: Log.Config = .{
        .node = 1,
        .group = 7,
        .epoch = 1,
        .members = .{ 1, 2, 3 },
        .ordered_membership = true,
        .incarnation = @splat(18),
    };
    const bytes = "windowed update";
    var wal: Wal = .{ .allocator = a };
    defer wal.deinit();
    {
        var source = try Log.create(a, &wal, config);
        defer source.deinit();
        for (1..count + 1) |index| {
            const request = Log.windowedRequest(0, index);
            try source.catchUp(2, try source.slot(index), Log.windowedDigest(request, bytes), request, bytes);
        }
    }
    var meter = std.testing.FailingAllocator.init(a, .{});
    var voter = try Log.recover(meter.allocator(), &wal, config);
    defer voter.deinit();
    const retained_bytes = meter.allocated_bytes - meter.freed_bytes;
    const before = wal.reads;
    for (1..count + 1) |index| {
        const request = Log.windowedRequest(0, index);
        const receipt = (try voter.committedWindowedRequest(request)) orelse return error.ReceiptMismatch;
        if (receipt.index != index or receipt.value != Log.windowedDigest(request, bytes))
            return error.ReceiptMismatch;
    }
    const reads = wal.reads - before;
    if (reads != 0) return error.WindowedRetryReadWal;
    std.debug.print("mode=live_windowed receipts={d} retained_voter_bytes={d} retry_wal_reads={d}\n", .{ count, retained_bytes, reads });
}

const Mode = enum { fingerprinted, exact_only, slot_bound };

fn measure(a: std.mem.Allocator, comptime mode: Mode) !void {
    const count = 65_536;
    const config: Log.Config = .{ .node = 1, .group = 4, .epoch = 1, .members = .{ 1, 2, 3 }, .ordered_membership = true };
    const identities = try a.alloc(struct { value: u256, fingerprint: Log.RequestFingerprint }, count);
    defer a.free(identities);
    var compacted: Wal = .{ .allocator = a };
    defer compacted.deinit();
    const checkpoint: Log.Compaction, const cut: quepaxa.membership.Anchor = blk: {
        var wal: Wal = .{ .allocator = a };
        defer wal.deinit();
        var source = try Log.create(a, &wal, config);
        defer source.deinit();
        for (identities, 1..) |*identity, index| {
            var command: [8]u8 = undefined;
            std.mem.writeInt(u64, &command, index, .little);
            const request = if (mode == .slot_bound) Log.slotBoundRequest(index, index) else index;
            const value = if (mode == .slot_bound) Log.slotBoundDigest(request, &command) else Log.digest(request, &command);
            identity.* = .{ .value = value, .fingerprint = (try fingerprint(&command)).? };
            try source.catchUp(2, try source.slot(index), value, request, &command);
        }
        const checkpoint: Log.Compaction = .{
            .snapshot = .{ .index = count, .hash = try source.prefixHash(count) },
            .key = @splat(18),
            .fingerprint = if (mode == .fingerprinted) fingerprint else null,
        };
        break :blk .{ checkpoint, try source.writeCompactedVoter(a, &compacted, checkpoint) };
    };

    var meter = std.testing.FailingAllocator.init(a, .{});
    const measured = meter.allocator();
    var voter = try Log.recoverCompactedVoter(measured, &compacted, config, cut, checkpoint);
    defer voter.deinit();
    try voter.confirmCompactedApplication(checkpoint.snapshot);
    const retained_bytes = meter.allocated_bytes - meter.freed_bytes;
    const indexed = voter.indexedRequestCount();
    if (indexed != @as(usize, if (mode == .slot_bound) 0 else count)) return error.RequestIndexMismatch;
    var frame_bytes: usize = 0;
    for (compacted.rows.items) |frame| frame_bytes += frame.len;
    const before = compacted.reads;
    // The voter keeps the boundary payload. Measure the archived prefix.
    for (identities[0 .. count - 1], 1..) |identity, index| {
        if (mode == .slot_bound) {
            const request = Log.slotBoundRequest(index, index);
            if (try voter.committedRequest(request) != null) return error.UnexpectedRequestReceipt;
            if (!try voter.matchesCommittedSlotBound(index, identity.value)) return error.ReceiptMismatch;
            var command: [8]u8 = undefined;
            std.mem.writeInt(u64, &command, index, .little);
            const position = (try voter.executedCommand(index, &command)) orelse return error.MissingDecision;
            if (position.value != identity.value) return error.ReceiptMismatch;
            if (try voter.matchesCommittedSlotBound(index, Log.slotBoundDigest(Log.slotBoundRequest(index, index + 1), &command)))
                return error.WrongNonceAccepted;
            command[0] ^= 1;
            if (try voter.executedCommand(index, &command) != null) return error.WrongCommandAccepted;
            continue;
        }
        if ((try voter.receipt(index, identity.value)) != index) return error.ReceiptMismatch;
        if (try voter.committedRequest(@as(u128, 1) << 64 | index) != null) return error.UnexpectedRequestReceipt;
        if (voter.receipt(index, identity.value ^ 1)) |_| {
            return error.RequestConflictNotDetected;
        } else |err| {
            if (err != error.RequestConflict) return err;
        }
        if (mode == .fingerprinted) {
            const recovered = (try voter.requestFingerprint(measured, identity.value, fingerprint)) orelse return error.MissingFingerprint;
            if (!std.mem.eql(u8, &recovered, &identity.fingerprint)) return error.FingerprintMismatch;
        }
    }
    const reads = compacted.reads - before;
    if (reads != 0) return error.ArchivedRetryReadWal;
    std.debug.print("mode={s} compacted_receipts={d} retained_voter_bytes={d} retry_wal_reads={d} indexed_requests={d} wal_frame_bytes={d}\n", .{
        @tagName(mode), count - 1, retained_bytes, reads, indexed, frame_bytes,
    });
}

// Exercise real eviction rather than advancing the snapshot index in a
// fixture. Issue immediately before each decision to keep the live set full.
fn measureExpiry(a: std.mem.Allocator) !void {
    const window = Log.retry_window_slots;
    const count = 2 * window;
    const config: Log.Config = .{
        .node = 1,
        .group = 7,
        .epoch = 1,
        .members = .{ 1, 2, 3 },
        .ordered_membership = true,
        .incarnation = @splat(18),
    };
    const bytes = "windowed update";
    var compacted: Wal = .{ .allocator = a };
    defer compacted.deinit();
    const checkpoint: Log.Compaction, const cut: quepaxa.membership.Anchor = blk: {
        var wal: Wal = .{ .allocator = a };
        defer wal.deinit();
        var source = try Log.create(a, &wal, config);
        defer source.deinit();
        for (1..count + 1) |index| {
            const request = Log.windowedRequest(index - 1, index);
            try source.catchUp(2, try source.slot(index), Log.windowedDigest(request, bytes), request, bytes);
            if (source.windowed_requests.count() > window) return error.UnboundedRetryIndex;
        }
        const checkpoint: Log.Compaction = .{
            .snapshot = .{ .index = count, .hash = try source.prefixHash(count) },
            .key = @splat(18),
        };
        break :blk .{ checkpoint, try source.writeCompactedVoter(a, &compacted, checkpoint) };
    };
    var meter = std.testing.FailingAllocator.init(a, .{});
    var voter = try Log.recoverCompactedVoter(meter.allocator(), &compacted, config, cut, checkpoint);
    defer voter.deinit();
    try voter.confirmCompactedApplication(checkpoint.snapshot);
    if (voter.windowed_requests.count() > window) return error.UnboundedRetryIndex;
    const before = compacted.reads;
    for (1..count + 1) |index| {
        const request = Log.windowedRequest(index - 1, index);
        if (index <= count - window + 1) {
            if (voter.committedWindowedRequest(request)) |_| return error.ExpiredRequestAccepted else |err| {
                if (err != error.RequestExpired) return err;
            }
        } else {
            const receipt = (try voter.committedWindowedRequest(request)) orelse return error.ReceiptMismatch;
            if (receipt.index != index or receipt.value != Log.windowedDigest(request, bytes)) return error.ReceiptMismatch;
        }
    }
    if (compacted.reads != before) return error.WindowedRetryReadWal;
    std.debug.print("mode=window_churn decisions={d} expired={d} retained_ids={d} retained_voter_bytes={d} retry_wal_reads=0\n", .{
        count, count - window + 1, voter.windowed_requests.count(), meter.allocated_bytes - meter.freed_bytes,
    });
}
