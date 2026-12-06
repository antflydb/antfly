// SPDX-License-Identifier: Apache-2.0

const std = @import("std");
const antfly = @import("antfly");
const sm = antfly.raft.state_machine;
const Cluster = @import("http_cluster.zig").Cluster;
const a = std.testing.allocator;
const MetadataStore = antfly.metadata.storage.raft_apply_store.RaftApplyStore;

fn metadataApplied(ctx: *anyopaque, id: u64) !u64 {
    const store: *MetadataStore = @ptrCast(@alignCast(ctx));
    return if (try store.latestCheckpoint(id)) |checkpoint| checkpoint.commit_index else 0;
}

// Match the document worker's persisted outer job and inner run record.
// The billing principal stays fixed while successive attempts hold the lease.
fn jobRow(alloc: std.mem.Allocator, attempt: u8, revision: u64, result_id: ?[]const u8) ![]u8 {
    const runs = antfly.readers.document_runs;
    const terminal = result_id != null;
    const run: runs.Record = .{
        .run_id = "quepaxa-owner",
        .owner = "alice",
        .identity = .{ .request = @splat(1), .sources = @splat(2), .definition = @splat(3), .models = @splat(4), .runtime = @splat(5) },
        .inputs = &.{},
        .limits = .{},
        .attempt = attempt,
        .revision = revision,
        .nonce = @splat(attempt),
        .state = if (terminal) .succeeded else .running,
        .lease_until_ms = if (terminal) 0 else @as(u64, attempt) * 100,
        .result = if (result_id) |value| .{ .id = value, .bytes = value.len, .sha256 = antfly.metadata.job_state.digest(value) } else null,
    };
    const request = try std.json.Stringify.valueAlloc(alloc, run, .{ .emit_null_optional_fields = false });
    defer alloc.free(request);
    const outer: antfly.public_api.research_jobs.Record = .{
        .job_id = run.run_id,
        .owner = run.owner,
        .request = request,
        .state = if (terminal) .succeeded else .running,
        .phase = "document",
        .attempt = run.attempt,
        .advances = run.revision,
        .lease_until_ms = run.lease_until_ms,
        .created_at_ms = 1,
        .updated_at_ms = revision,
        .expires_at_ms = 0,
    };
    return std.json.Stringify.valueAlloc(alloc, outer, .{});
}

test "QuePaxa HTTP metadata job handoff fences delayed publications through reopen" {
    const id = 41;
    var cluster: Cluster = undefined;
    try cluster.init(id);
    defer cluster.deinit();
    var rng = std.Random.DefaultPrng.init(331);
    const key = "documents/quepaxa-owner";
    var arena = std.heap.ArenaAllocator.init(a);
    defer arena.deinit();
    const first = try jobRow(arena.allocator(), 1, 2, null);
    const second = try jobRow(arena.allocator(), 2, 3, null);
    const third = try jobRow(arena.allocator(), 3, 4, null);
    const stale = try jobRow(arena.allocator(), 1, 3, "stale-result");
    const done = try jobRow(arena.allocator(), 3, 5, "current-result");
    const digest = antfly.metadata.job_state.digest;
    const Case = struct { expected: []const u8, write: []const u8, observed: []const u8 };
    const cases = [_]Case{
        .{ .expected = "", .write = first, .observed = first },
        .{ .expected = &digest(first), .write = second, .observed = second },
        .{ .expected = &digest(first), .write = stale, .observed = second },
        .{ .expected = &digest(second), .write = third, .observed = third },
        .{ .expected = &digest(first), .write = stale, .observed = third },
        .{ .expected = &digest(third), .write = done, .observed = done },
        .{ .expected = &digest(first), .write = stale, .observed = done },
    };
    for (cases, 0..) |case, i| {
        const command = try antfly.metadata.encodeTransitionCommand(a, .{ .compare_and_set_job_state = .{ .key = key, .expected_hash = case.expected, .value = case.write } });
        defer a.free(command);
        const index: u64 = i + 1;
        const proposer = if (i == 0) &cluster.peers[0] else &cluster.peers[1];
        try std.testing.expectEqual(index, try proposer.submit(index, command, rng.random(), 64));
        if (i == 0) cluster.stop(0);
    }
    // The backup recovered the unannounced first slot. Let the other survivor
    // learn the whole prefix backwards before applying either metadata store.
    for (0..cases.len) |i| try cluster.peers[1].announce(2, cases.len - i);
    for (1..3) |i| {
        const root = try std.fmt.allocPrint(a, ".zig-cache/tmp/{s}/metadata-{d}", .{ cluster.dir.sub_path, i });
        defer a.free(root);
        cluster.stop(i);
        for (0..3) |pass| {
            if (pass == 1) try cluster.recover(i);
            var store = try MetadataStore.init(a, .{ .root_dir = root });
            defer store.deinit();
            var machine = sm.MetadataStateMachine{ .alloc = a, .applied_sink = sm.noopAppliedIndexSink(), .snapshot_builder = store.snapshotBuilder() };
            var sink = sm.QuePaxaApply{ .machine = machine.stateMachine(), .cursor_ctx = &store, .read_cursor = metadataApplied };
            const start: usize = switch (pass) {
                0 => 0,
                1 => 2,
                else => cases.len,
            };
            const end: usize = if (pass == 0) 2 else cases.len;
            try std.testing.expectEqual(@as(u64, start), try sink.appliedIndex(id));
            for (cases[start..end], start + 1..) |case, cursor| {
                try std.testing.expect(try cluster.peers[i].applyOne(&sink));
                try std.testing.expectEqual(@as(u64, cursor), try sink.appliedIndex(id));
                const current = try store.getJobState(a, id, key) orelse return error.MissingJobState;
                defer a.free(current);
                try std.testing.expectEqualStrings(case.observed, current);
            }
            if (pass != 0) {
                try std.testing.expect(!try cluster.peers[i].applyOne(&sink));
                const final = try store.getJobState(a, id, key) orelse return error.MissingJobState;
                defer a.free(final);
                try std.testing.expectEqualStrings(done, final);
            }
        }
    }
}
