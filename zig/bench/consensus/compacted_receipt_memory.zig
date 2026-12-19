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
    try measure(init.gpa, true);
    try measure(init.gpa, false);
    try measureWindowed(init.gpa);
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

fn measure(a: std.mem.Allocator, record_fingerprints: bool) !void {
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
            identity.* = .{ .value = Log.digest(index, &command), .fingerprint = (try fingerprint(&command)).? };
            try source.catchUp(2, try source.slot(index), identity.value, index, &command);
        }
        const checkpoint: Log.Compaction = .{
            .snapshot = .{ .index = count, .hash = try source.prefixHash(count) },
            .key = @splat(18),
            .fingerprint = if (record_fingerprints) fingerprint else null,
        };
        break :blk .{ checkpoint, try source.writeCompactedVoter(a, &compacted, checkpoint) };
    };

    var meter = std.testing.FailingAllocator.init(a, .{});
    const measured = meter.allocator();
    var voter = try Log.recoverCompactedVoter(measured, &compacted, config, cut, checkpoint);
    defer voter.deinit();
    try voter.confirmCompactedApplication(checkpoint.snapshot);
    const retained_bytes = meter.allocated_bytes - meter.freed_bytes;
    const before = compacted.reads;
    // The voter keeps the boundary payload. Measure the archived prefix.
    for (identities[0 .. count - 1], 1..) |identity, index| {
        if ((try voter.receipt(index, identity.value)) != index) return error.ReceiptMismatch;
        if (try voter.committedRequest(@as(u128, 1) << 64 | index) != null) return error.UnexpectedRequestReceipt;
        if (voter.receipt(index, identity.value ^ 1)) |_| {
            return error.RequestConflictNotDetected;
        } else |err| {
            if (err != error.RequestConflict) return err;
        }
        if (record_fingerprints) {
            const recovered = (try voter.requestFingerprint(measured, identity.value, fingerprint)) orelse return error.MissingFingerprint;
            if (!std.mem.eql(u8, &recovered, &identity.fingerprint)) return error.FingerprintMismatch;
        }
    }
    const reads = compacted.reads - before;
    if (reads != 0) return error.ArchivedRetryReadWal;
    const mode = if (record_fingerprints) "fingerprinted" else "exact_only";
    std.debug.print("mode={s} compacted_receipts={d} retained_voter_bytes={d} retry_wal_reads={d}\n", .{ mode, count - 1, retained_bytes, reads });
}
