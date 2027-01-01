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

//! Algebraic logical-work estimates, never predicted time or execution caps.
const std = @import("std");
pub const Estimate = struct {
    rows: ?u64 = null,
    rows_upper: ?u64 = null,
    source_bytes: ?u64 = null,
    local_work_units: ?u64 = null,
    basis: []const u8 = "unknown",
};
pub const model = .{
    .version = @as(u32, 1),
    .unit = "logical tuple visits/comparisons; not milliseconds or currency",
    .scope = "logical plan; execution may select a different physical join strategy",
    .calibrated_time_model = false,
    .source = "metadata-only provider; no cursor capture, row pulls or data sampling",
    .snapshot = "planning metadata may be stale; no execution snapshot is claimed",
    .formulas = "scan=N; hash input=N+M; nested-loop comparisons=N*M; order=N*ceil(log2(max(2,N))); unary input=N",
    .excludes = "provider/inference latency, remote I/O, compression, cache state, tuple width and unknown output selectivity",
};
pub fn source(rows: ?u64, source_bytes: ?u64, filtered: bool, point: bool) Estimate {
    return .{ .rows = if (filtered) null else rows, .rows_upper = if (point) 1 else null, .source_bytes = source_bytes, .local_work_units = rows, .basis = if (point) "identity point bound; source cardinality may be unknown" else if (rows != null) "captured source estimate; not an exact count" else "source statistics unavailable" };
}
pub fn unary(kind: []const u8, child: Estimate) Estimate {
    var result: Estimate = .{ .rows_upper = child.rows_upper, .local_work_units = child.rows, .basis = "input cardinality; output selectivity unknown" };
    if (std.mem.eql(u8, kind, "Order")) {
        result.rows = child.rows;
        if (child.rows) |n| result.local_work_units = std.math.mul(u64, n, std.math.log2_int_ceil(u64, @max(2, n))) catch null;
    }
    if (std.mem.eql(u8, kind, "Aggregate")) result.rows_upper = null;
    return result;
}
pub fn join(left: Estimate, right: Estimate, hash: bool) Estimate {
    return .{ .local_work_units = if (left.rows != null and right.rows != null) (if (hash) std.math.add(u64, left.rows.?, right.rows.?) catch null else std.math.mul(u64, left.rows.?, right.rows.?) catch null) else null, .basis = if (hash) "hash input visits only; output multiplicity and key skew unknown" else "Cartesian comparison bound; predicate selectivity unknown" };
}
test "cost model keeps unknowns unknown and exposes transparent algebra" {
    const known = source(100, 4000, false, false);
    try std.testing.expectEqual(@as(?u64, 700), unary("Order", known).local_work_units);
    try std.testing.expectEqual(@as(?u64, 200), join(known, known, true).local_work_units);
    try std.testing.expectEqual(@as(?u64, 10000), join(known, known, false).local_work_units);
    try std.testing.expect(join(known, .{}, true).local_work_units == null);
    try std.testing.expect(source(100, null, true, false).rows == null);
    try std.testing.expectEqual(@as(?u64, 1), source(null, null, false, true).rows_upper);
}

/// Read cost belongs to a single alias after demand analysis. The table
/// grant is shared across aliases and can be wider. This descriptor has no
/// key material, literals or statistics about protected values.
pub const Protection = struct {
    managed: bool = false,
    private_cells: u64 = 0,
    frame_bytes: u64 = 0,

    pub fn fromTable(table: anytype) Protection {
        return .{
            .managed = table.managed_relational != null,
            .private_cells = table.managed_private_projections.len,
            .frame_bytes = table.managed_frame_bytes,
        };
    }

    pub fn framing(self: Protection) u64 {
        return self.private_cells *| self.frame_bytes;
    }

    /// One copy for the decrypted input and one authenticated frame coexist
    /// during materialization. Do not substitute encrypted column statistics
    /// for the plaintext width. Keep width a planner estimate only.
    pub fn transientBytes(self: Protection, private_bytes: u64) u64 {
        return self.framing() +| private_bytes *| 2;
    }
};

/// Cost of the active spill implementation. Its tag directory is in memory
/// while row framing and ciphertext pass through the scratch file.
pub const ProtectedSpill = struct {
    frame: u64,
    page: u64,
    metadata: u64,

    pub fn overhead(self: ProtectedSpill, rows: u64, bytes: u64) u64 {
        const frames = rows *| self.frame;
        const file = bytes +| frames;
        const pages = file / self.page + @as(u64, @intFromBool(file % self.page != 0));
        return frames +| pages *| self.metadata;
    }

    pub fn roundTrip(self: ProtectedSpill, rows: u64, bytes: u64) u64 {
        return (bytes +| self.overhead(rows, bytes)) *| 2;
    }
};

pub const BuildInput = struct {
    rows: ?u64,
    upper: ?u64,
    payload: ?u64,
    protection: Protection,

    fn cost(self: BuildInput, grant: u64, scratch: ?ProtectedSpill) ?u64 {
        const count = self.rows orelse return null;
        const resident = (self.payload orelse return null) +| count *| 32;
        if (resident <= grant or scratch == null) return resident;
        return resident +| scratch.?.roundTrip(count, resident);
    }

    /// Only hard bounds imply a singleton. Selective estimates inform cost
    /// but never authorize omitting a probe, filter or unmatched outer row.
    pub fn preferLeft(left: BuildInput, right: BuildInput, grant: u64, scratch: ?ProtectedSpill) ?bool {
        if (!left.protection.managed and !right.protection.managed) return null;
        const lmax = left.upper orelse std.math.maxInt(u64);
        const rmax = right.upper orelse std.math.maxInt(u64);
        if (lmax != rmax and @min(lmax, rmax) <= 1) return lmax < rmax;
        if (left.cost(grant, scratch)) |lc| {
            if (right.cost(grant, scratch)) |rc| {
                if (lc != rc) return lc < rc;
            } else if (left.upper != null and lc <= grant) return true;
        } else if (right.cost(grant, scratch)) |rc| {
            if (right.upper != null and rc <= grant) return false;
        }
        // A missing estimate is not a zero. Minimize retained private values
        // if reliable costs do not distinguish the inputs.
        if (left.protection.private_cells != right.protection.private_cells)
            return left.protection.private_cells < right.protection.private_cells;
        return null;
    }
};

test "SQL managed hash join weighs physical bounds, private frames and authenticated spill" {
    const t = std.testing;
    const spill: ProtectedSpill = .{ .frame = 25, .page = 4096, .metadata = 24 };
    const protected: Protection = .{ .managed = true, .private_cells = 2, .frame_bytes = 48 };
    try t.expectEqual(224, protected.transientBytes(64));
    try t.expectEqual(25 + 24, spill.overhead(1, 4096 - 25));
    try t.expectEqual(25 + 48, spill.overhead(1, 4096 - 24));
    try t.expectEqual(std.math.maxInt(u64), spill.roundTrip(std.math.maxInt(u64), 4096));
    const private: BuildInput = .{ .rows = 1, .upper = 1, .payload = 512, .protection = protected };
    const public: BuildInput = .{ .rows = null, .upper = null, .payload = null, .protection = .{} };
    try t.expect(BuildInput.preferLeft(private, public, 1024, spill).?);
    try t.expect(!BuildInput.preferLeft(public, private, 1024, spill).?);
    var unbounded = private;
    unbounded.upper = null;
    try t.expect(!BuildInput.preferLeft(unbounded, public, 1024, spill).?);
    var narrow = public;
    narrow.rows = 10;
    narrow.payload = 100;
    try t.expect(!BuildInput.preferLeft(unbounded, narrow, 1024, spill).?);
    // One side contains more individual records to frame despite a smaller
    // resident size. Under a tight grant the protected spill reverses cost.
    try t.expect(BuildInput.preferLeft(unbounded, narrow, 128, spill).?);
}
