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
const builtin = @import("builtin");
const platform = @import("antfly_platform");
const planner = @import("planner.zig");
const kv_pool = @import("../kv/pool.zig");
const storage_runtime = @import("../kv/storage_runtime.zig");
const gpt_mod = @import("../../models/gpt.zig");

pub const generation_kv_page_size_tokens: u16 = 16;
pub const generation_default_prefill_chunk_tokens: usize = 256;
pub const generation_max_speculative_k: u32 = 16;
pub const generation_max_speculative_rows: usize = @as(usize, generation_max_speculative_k) + 1;

const macos = if (builtin.os.tag == .macos) struct {
    pub const kern_return_t = c_int;
    pub const integer_t = c_int;
    pub const natural_t = c_uint;
    pub const mach_msg_type_number_t = natural_t;
    pub const mach_port_t = c_uint;
    pub const host_t = mach_port_t;
    pub const host_flavor_t = integer_t;
    pub const vm_size_t = usize;
    pub const host_info64_t = [*]integer_t;

    pub const KERN_SUCCESS: kern_return_t = 0;
    pub const HOST_VM_INFO64: host_flavor_t = 4;

    // Avoid @cImport("mach/mach.h") here because Zig 0.16-dev can mis-translate
    // some generated Mach bindings on macOS. The probe only needs this narrow ABI.
    pub const vm_statistics64_data_t = extern struct {
        free_count: natural_t,
        active_count: natural_t,
        inactive_count: natural_t,
        wire_count: natural_t,
        zero_fill_count: u64,
        reactivations: u64,
        pageins: u64,
        pageouts: u64,
        faults: u64,
        cow_faults: u64,
        lookups: u64,
        hits: u64,
        purges: u64,
        purgeable_count: natural_t,
        speculative_count: natural_t,
        decompressions: u64,
        compressions: u64,
        swapins: u64,
        swapouts: u64,
        compressor_page_count: natural_t,
        throttled_count: natural_t,
        external_page_count: natural_t,
        internal_page_count: natural_t,
        total_uncompressed_pages_in_compressor: u64,
    };

    pub const HOST_VM_INFO64_COUNT: mach_msg_type_number_t =
        @as(mach_msg_type_number_t, @intCast(@sizeOf(vm_statistics64_data_t) / @sizeOf(integer_t)));

    pub extern fn sysctlbyname(
        name: [*:0]const u8,
        oldp: ?*anyopaque,
        oldlenp: *usize,
        newp: ?*anyopaque,
        newlen: usize,
    ) c_int;
    pub extern fn mach_host_self() mach_port_t;
    pub extern fn host_page_size(host: host_t, out_page_size: *vm_size_t) kern_return_t;
    pub extern fn host_statistics64(
        host: host_t,
        flavor: host_flavor_t,
        host_info_out: host_info64_t,
        host_info_out_cnt: *mach_msg_type_number_t,
    ) kern_return_t;
    pub extern fn memorystatus_get_level(level: *u32) c_int;
} else struct {};

pub const ResidencyTier = planner.ResidencyTier;
pub const BackendClass = planner.BackendClass;

pub const Limits = struct {
    host_limit_bytes: usize = 0,
    backend_limit_bytes: usize = 0,
    combined_limit_bytes: usize = 0,
    kv_limit_bytes: usize = 0,
    scratch_limit_bytes: usize = 0,
};

/// Apply selective operator overrides while preserving a coherent physical
/// memory envelope. Host and backend limits are the two components of the
/// combined limit, so changing either component without also changing the
/// aggregate must derive a new aggregate from the effective component limits.
/// An explicit combined override remains authoritative and may intentionally
/// impose a tighter shared cap.
pub fn applyLimitOverrides(defaults: Limits, overrides: Limits) Limits {
    var limits = defaults;
    const physical_component_overridden =
        overrides.host_limit_bytes != 0 or overrides.backend_limit_bytes != 0;

    if (overrides.host_limit_bytes != 0) limits.host_limit_bytes = overrides.host_limit_bytes;
    if (overrides.backend_limit_bytes != 0) limits.backend_limit_bytes = overrides.backend_limit_bytes;
    if (overrides.combined_limit_bytes != 0) {
        limits.combined_limit_bytes = overrides.combined_limit_bytes;
    } else if (physical_component_overridden) {
        limits.combined_limit_bytes = limits.host_limit_bytes +| limits.backend_limit_bytes;
    }
    if (overrides.kv_limit_bytes != 0) limits.kv_limit_bytes = overrides.kv_limit_bytes;
    if (overrides.scratch_limit_bytes != 0) limits.scratch_limit_bytes = overrides.scratch_limit_bytes;
    return limits;
}

pub const bytes_per_mib: usize = 1024 * 1024;

/// CLI-facing memory limit overrides expressed in whole mebibytes. Zero means
/// that the corresponding limit is not overridden, preserving the established
/// command-line behavior while keeping the unit conversion checked and
/// centralized.
pub const BudgetOverridesMib = struct {
    host: usize = 0,
    backend: usize = 0,
    combined: usize = 0,
    kv: usize = 0,
    scratch: usize = 0,

    /// Convert the selectively populated override fields to their byte form.
    /// The returned `Limits` is an override set: zero fields remain omitted.
    pub fn toByteLimits(self: @This()) !Limits {
        return .{
            .host_limit_bytes = try mibToBytes(self.host),
            .backend_limit_bytes = try mibToBytes(self.backend),
            .combined_limit_bytes = try mibToBytes(self.combined),
            .kv_limit_bytes = try mibToBytes(self.kv),
            .scratch_limit_bytes = try mibToBytes(self.scratch),
        };
    }

    /// Apply explicit overrides after backend defaults and model-specific
    /// widening have been resolved.
    pub fn apply(self: @This(), defaults: Limits) !Limits {
        return applyLimitOverrides(defaults, try self.toByteLimits());
    }
};

fn mibToBytes(value: usize) !usize {
    return std.math.mul(usize, value, bytes_per_mib);
}

test "budget MiB overrides convert every memory domain exactly" {
    const overrides = try (BudgetOverridesMib{
        .host = 2,
        .backend = 3,
        .combined = 4,
        .kv = 5,
        .scratch = 6,
    }).toByteLimits();
    try std.testing.expectEqual(@as(usize, 2 * bytes_per_mib), overrides.host_limit_bytes);
    try std.testing.expectEqual(@as(usize, 3 * bytes_per_mib), overrides.backend_limit_bytes);
    try std.testing.expectEqual(@as(usize, 4 * bytes_per_mib), overrides.combined_limit_bytes);
    try std.testing.expectEqual(@as(usize, 5 * bytes_per_mib), overrides.kv_limit_bytes);
    try std.testing.expectEqual(@as(usize, 6 * bytes_per_mib), overrides.scratch_limit_bytes);
}

test "budget MiB overrides apply selectively and keep physical limits coherent" {
    const defaults = Limits{
        .host_limit_bytes = 10,
        .backend_limit_bytes = 20,
        .combined_limit_bytes = 30,
        .kv_limit_bytes = 40,
        .scratch_limit_bytes = 50,
    };
    const applied = try (BudgetOverridesMib{
        .host = 2,
        .kv = 3,
    }).apply(defaults);
    try std.testing.expectEqual(@as(usize, 2 * bytes_per_mib), applied.host_limit_bytes);
    try std.testing.expectEqual(@as(usize, 20), applied.backend_limit_bytes);
    try std.testing.expectEqual(@as(usize, 2 * bytes_per_mib + 20), applied.combined_limit_bytes);
    try std.testing.expectEqual(@as(usize, 3 * bytes_per_mib), applied.kv_limit_bytes);
    try std.testing.expectEqual(@as(usize, 50), applied.scratch_limit_bytes);
    try std.testing.expectEqual(defaults, try (BudgetOverridesMib{}).apply(defaults));
}

test "explicit combined budget remains authoritative over component overrides" {
    const applied = applyLimitOverrides(.{
        .host_limit_bytes = 100,
        .backend_limit_bytes = 200,
        .combined_limit_bytes = 300,
    }, .{
        .host_limit_bytes = 400,
        .combined_limit_bytes = 250,
    });
    try std.testing.expectEqual(@as(usize, 400), applied.host_limit_bytes);
    try std.testing.expectEqual(@as(usize, 200), applied.backend_limit_bytes);
    try std.testing.expectEqual(@as(usize, 250), applied.combined_limit_bytes);
}

test "derived combined budget saturates instead of wrapping" {
    const applied = applyLimitOverrides(.{
        .host_limit_bytes = 1,
        .backend_limit_bytes = std.math.maxInt(usize),
        .combined_limit_bytes = 1,
    }, .{ .host_limit_bytes = 2 });
    try std.testing.expectEqual(std.math.maxInt(usize), applied.combined_limit_bytes);
}

test "budget MiB overrides accept the representable boundary and reject overflow" {
    const max_mib = std.math.maxInt(usize) / bytes_per_mib;
    const boundary = try (BudgetOverridesMib{ .host = max_mib }).toByteLimits();
    try std.testing.expectEqual(max_mib * bytes_per_mib, boundary.host_limit_bytes);

    const overflowing = max_mib + 1;
    try std.testing.expectError(error.Overflow, (BudgetOverridesMib{ .host = overflowing }).toByteLimits());
    try std.testing.expectError(error.Overflow, (BudgetOverridesMib{ .backend = overflowing }).toByteLimits());
    try std.testing.expectError(error.Overflow, (BudgetOverridesMib{ .combined = overflowing }).toByteLimits());
    try std.testing.expectError(error.Overflow, (BudgetOverridesMib{ .kv = overflowing }).toByteLimits());
    try std.testing.expectError(error.Overflow, (BudgetOverridesMib{ .scratch = overflowing }).toByteLimits());
}

pub fn maxCompositeLimits(a: Limits, b: Limits) Limits {
    return .{
        .host_limit_bytes = @max(a.host_limit_bytes, b.host_limit_bytes),
        .backend_limit_bytes = @max(a.backend_limit_bytes, b.backend_limit_bytes),
        .combined_limit_bytes = @max(a.combined_limit_bytes, b.combined_limit_bytes),
        .kv_limit_bytes = @max(a.kv_limit_bytes, b.kv_limit_bytes),
        .scratch_limit_bytes = @max(a.scratch_limit_bytes, b.scratch_limit_bytes),
    };
}

/// Stable node-wide limits for physical memory domains shared by otherwise
/// independent CPU/GPU workload policies. On discrete-GPU systems only host
/// RAM is shared; Metal allocations also consume the unified system-memory
/// domain.
pub const SharedAdmissionLimits = struct {
    host_limit_bytes: usize = 0,
    unified_limit_bytes: usize = 0,
    /// Explicit invocation quotas span host/device allocations even when the
    /// physical pools and automatic workload policies are independent.
    kv_limit_bytes: usize = 0,
    scratch_limit_bytes: usize = 0,
};

pub const SystemMemoryInfo = struct {
    total_bytes: usize,
    available_bytes: ?usize = null,
    /// Describes how conservative `available_bytes` is. Linux MemAvailable
    /// already incorporates reclaimable caches and kernel reserves. The Mach
    /// page counters available to a daemon omit compressed/reclaimable memory,
    /// so applying the full node headroom to that snapshot double-reserves a
    /// large portion of RAM and can reject every positive admission while
    /// macOS still reports normal memory pressure.
    availability_basis: AvailabilityBasis = .mem_available,
    /// When an operator-owned process envelope is the tighter live constraint,
    /// it already bounds the complete cgroup or process working set.
    /// Preserve only the emergency reserve inside that bounded view instead
    /// of applying dynamic host headroom a second time.
    live_admission_policy: LiveAdmissionPolicy = .dynamic_pressure,
    /// This process's own physical footprint when the sample was taken, where
    /// the probe measures it (macOS). It separates the memory other
    /// processes occupy, which counts toward the node headroom kept for them,
    /// from what this process already holds. Null keeps the full node
    /// headroom on every sample.
    process_footprint_bytes: ?usize = null,
};

pub const AvailabilityBasis = enum {
    mem_available,
    macos_memory_pressure,
    macos_reclaimable_pages,
};

pub const LiveAdmissionPolicy = enum {
    dynamic_pressure,
    explicit_process_envelope,
};

/// Provenance is policy, not telemetry: only an operator-owned envelope may
/// replace the dynamic pressure reserve with the fixed emergency reserve.
/// Automatically detected host/cgroup limits remain dynamic even when their
/// resolved byte value is forwarded by a composing runtime. Preserve their
/// exact source for diagnostics and future source-specific policy.
pub const ProcessMemoryLimitProvenance = enum {
    automatic,
    explicit,
    cgroup_v2,
    cgroup_v1,
    host,
    unavailable,
};

pub const ReservationKind = enum {
    weight,
    kv,
    scratch,
};

pub const Reservation = struct {
    kind: ReservationKind,
    tier: ResidencyTier,
    bytes: usize,
};

pub const DenialLimit = enum {
    host_total,
    backend_total,
    combined_total,
    kv_total,
    scratch_total,
    workspace_kv,
    workspace_scratch,
    shared_cache_host,
    shared_cache_backend,
};

pub const Denial = struct {
    reservation: Reservation,
    limit: DenialLimit,
    current_bytes: usize,
    requested_total_bytes: usize,
    limit_bytes: usize,
    host_total_bytes: usize,
    backend_total_bytes: usize,
    kv_total_bytes: usize,
    scratch_total_bytes: usize,
};

pub const Estimate = struct {
    prompt_tokens: usize,
    retained_tokens: usize,
    kv_bytes: usize,
    kv_tier: ResidencyTier,
    scratch_bytes: usize,
    scratch_tier: ResidencyTier,
    /// Independently retained host metadata, even for a backend-resident run.
    /// This is additive to the original KV and execution scratch estimates.
    host_metadata_bytes: usize = 0,
    /// Full-prompt host input planes retained independently of chunk scratch.
    host_input_bytes: usize = 0,
};

pub const EstimateError = error{
    InvalidModelConfig,
    ResourceLimitExceeded,
};

pub const RunBudget = struct {
    limits: Limits,
    host_weight_bytes: usize = 0,
    backend_weight_bytes: usize = 0,
    host_kv_bytes: usize = 0,
    backend_kv_bytes: usize = 0,
    host_scratch_bytes: usize = 0,
    backend_scratch_bytes: usize = 0,
    denials: u64 = 0,
    last_denial: ?Denial = null,
    peak_host_total_bytes: usize = 0,
    peak_backend_total_bytes: usize = 0,

    pub fn init(limits: Limits) RunBudget {
        return .{ .limits = limits };
    }

    pub fn currentAmounts(self: *const RunBudget) AdmissionAmounts {
        return .{
            .host_weight_bytes = self.host_weight_bytes,
            .backend_weight_bytes = self.backend_weight_bytes,
            .host_kv_bytes = self.host_kv_bytes,
            .backend_kv_bytes = self.backend_kv_bytes,
            .host_scratch_bytes = self.host_scratch_bytes,
            .backend_scratch_bytes = self.backend_scratch_bytes,
        };
    }

    pub fn reserveEstimate(self: *RunBudget, estimate: Estimate) !void {
        const host_extra = std.math.add(usize, estimate.host_metadata_bytes, estimate.host_input_bytes) catch return error.ResourceLimitExceeded;
        try self.tryReserve(.{ .kind = .kv, .tier = estimate.kv_tier, .bytes = estimate.kv_bytes });
        errdefer self.release(.{ .kind = .kv, .tier = estimate.kv_tier, .bytes = estimate.kv_bytes });
        try self.tryReserve(.{ .kind = .scratch, .tier = estimate.scratch_tier, .bytes = estimate.scratch_bytes });
        errdefer self.release(.{ .kind = .scratch, .tier = estimate.scratch_tier, .bytes = estimate.scratch_bytes });
        try self.tryReserve(.{ .kind = .scratch, .tier = .host, .bytes = host_extra });
    }

    /// Roll back a previously successful reserveEstimate call. Batch admission
    /// uses this when the process-wide controller rejects an otherwise valid
    /// per-run reservation, so one rejected request cannot consume the local
    /// budget of later requests in the same batch.
    pub fn releaseEstimate(self: *RunBudget, estimate: Estimate) void {
        self.release(.{ .kind = .scratch, .tier = .host, .bytes = estimate.host_input_bytes });
        self.release(.{ .kind = .scratch, .tier = .host, .bytes = estimate.host_metadata_bytes });
        self.release(.{ .kind = .scratch, .tier = estimate.scratch_tier, .bytes = estimate.scratch_bytes });
        self.release(.{ .kind = .kv, .tier = estimate.kv_tier, .bytes = estimate.kv_bytes });
    }

    pub fn tryReserveWeight(self: *RunBudget, tier: ResidencyTier, bytes: usize) !Reservation {
        const reservation = Reservation{
            .kind = .weight,
            .tier = tier,
            .bytes = bytes,
        };
        try self.tryReserve(reservation);
        return reservation;
    }

    pub fn release(self: *RunBudget, reservation: Reservation) void {
        if (reservation.bytes == 0 or reservation.tier == .disk) return;
        switch (reservation.kind) {
            .weight => switch (reservation.tier) {
                .disk => {},
                .host => self.host_weight_bytes -|= reservation.bytes,
                .backend => self.backend_weight_bytes -|= reservation.bytes,
            },
            .kv => switch (reservation.tier) {
                .disk => {},
                .host => self.host_kv_bytes -|= reservation.bytes,
                .backend => self.backend_kv_bytes -|= reservation.bytes,
            },
            .scratch => switch (reservation.tier) {
                .disk => {},
                .host => self.host_scratch_bytes -|= reservation.bytes,
                .backend => self.backend_scratch_bytes -|= reservation.bytes,
            },
        }
    }

    pub fn hostTotalBytes(self: *const RunBudget) usize {
        return addSaturating(addSaturating(self.host_weight_bytes, self.host_kv_bytes), self.host_scratch_bytes);
    }

    pub fn backendTotalBytes(self: *const RunBudget) usize {
        return addSaturating(addSaturating(self.backend_weight_bytes, self.backend_kv_bytes), self.backend_scratch_bytes);
    }

    pub fn kvTotalBytes(self: *const RunBudget) usize {
        return addSaturating(self.host_kv_bytes, self.backend_kv_bytes);
    }

    pub fn scratchTotalBytes(self: *const RunBudget) usize {
        return addSaturating(self.host_scratch_bytes, self.backend_scratch_bytes);
    }

    pub fn noteSharedCacheDenial(
        self: *RunBudget,
        tier: ResidencyTier,
        bytes: usize,
        current_bytes: usize,
        limit_bytes: usize,
    ) void {
        if (tier == .disk) return;
        self.recordDenial(
            switch (tier) {
                .disk => unreachable,
                .host => .shared_cache_host,
                .backend => .shared_cache_backend,
            },
            .{ .kind = .weight, .tier = tier, .bytes = bytes },
            current_bytes,
            addSaturating(current_bytes, bytes),
            limit_bytes,
        );
    }

    pub fn hasLastDenial(self: *const RunBudget) bool {
        return self.last_denial != null;
    }

    pub fn lastDenialString(self: *const RunBudget, buf: []u8) ![]const u8 {
        const denial = self.last_denial orelse {
            return std.fmt.bufPrint(buf, "memory budget exceeded", .{});
        };
        return std.fmt.bufPrint(
            buf,
            "memory budget exceeded: limit={s} reservation={s}/{s} current={d} request={d} next={d} limit={d} totals(host={d} backend={d} kv={d} scratch={d})",
            .{
                @tagName(denial.limit),
                @tagName(denial.reservation.kind),
                @tagName(denial.reservation.tier),
                denial.current_bytes,
                denial.reservation.bytes,
                denial.requested_total_bytes,
                denial.limit_bytes,
                denial.host_total_bytes,
                denial.backend_total_bytes,
                denial.kv_total_bytes,
                denial.scratch_total_bytes,
            },
        );
    }

    fn tryReserve(self: *RunBudget, reservation: Reservation) !void {
        if (reservation.bytes == 0 or reservation.tier == .disk) return;

        const current_host = self.hostTotalBytes();
        const current_backend = self.backendTotalBytes();
        const current_kv = self.kvTotalBytes();
        const current_scratch = self.scratchTotalBytes();
        const next_host = switch (reservation.tier) {
            .host => std.math.add(usize, current_host, reservation.bytes) catch {
                self.recordDenial(.host_total, reservation, current_host, std.math.maxInt(usize), self.limits.host_limit_bytes);
                return error.MemoryBudgetExceeded;
            },
            else => current_host,
        };
        const next_backend = switch (reservation.tier) {
            .backend => std.math.add(usize, current_backend, reservation.bytes) catch {
                self.recordDenial(.backend_total, reservation, current_backend, std.math.maxInt(usize), self.limits.backend_limit_bytes);
                return error.MemoryBudgetExceeded;
            },
            else => current_backend,
        };
        const next_kv = switch (reservation.kind) {
            .kv => std.math.add(usize, current_kv, reservation.bytes) catch {
                self.recordDenial(.kv_total, reservation, current_kv, std.math.maxInt(usize), self.limits.kv_limit_bytes);
                return error.MemoryBudgetExceeded;
            },
            else => current_kv,
        };
        const next_scratch = switch (reservation.kind) {
            .scratch => std.math.add(usize, current_scratch, reservation.bytes) catch {
                self.recordDenial(.scratch_total, reservation, current_scratch, std.math.maxInt(usize), self.limits.scratch_limit_bytes);
                return error.MemoryBudgetExceeded;
            },
            else => current_scratch,
        };
        const next_combined = std.math.add(usize, next_host, next_backend) catch {
            self.recordDenial(
                .combined_total,
                reservation,
                addSaturating(current_host, current_backend),
                std.math.maxInt(usize),
                self.limits.combined_limit_bytes,
            );
            return error.MemoryBudgetExceeded;
        };

        if (self.limits.host_limit_bytes != 0 and next_host > self.limits.host_limit_bytes) {
            self.recordDenial(.host_total, reservation, self.hostTotalBytes(), next_host, self.limits.host_limit_bytes);
            return error.MemoryBudgetExceeded;
        }
        if (self.limits.backend_limit_bytes != 0 and next_backend > self.limits.backend_limit_bytes) {
            self.recordDenial(.backend_total, reservation, self.backendTotalBytes(), next_backend, self.limits.backend_limit_bytes);
            return error.MemoryBudgetExceeded;
        }
        if (self.limits.combined_limit_bytes != 0 and next_combined > self.limits.combined_limit_bytes) {
            self.recordDenial(.combined_total, reservation, addSaturating(self.hostTotalBytes(), self.backendTotalBytes()), next_combined, self.limits.combined_limit_bytes);
            return error.MemoryBudgetExceeded;
        }
        if (self.limits.kv_limit_bytes != 0 and next_kv > self.limits.kv_limit_bytes) {
            self.recordDenial(.kv_total, reservation, self.kvTotalBytes(), next_kv, self.limits.kv_limit_bytes);
            return error.MemoryBudgetExceeded;
        }
        if (self.limits.scratch_limit_bytes != 0 and next_scratch > self.limits.scratch_limit_bytes) {
            self.recordDenial(.scratch_total, reservation, self.scratchTotalBytes(), next_scratch, self.limits.scratch_limit_bytes);
            return error.MemoryBudgetExceeded;
        }

        switch (reservation.kind) {
            .weight => switch (reservation.tier) {
                .disk => {},
                .host => self.host_weight_bytes += reservation.bytes,
                .backend => self.backend_weight_bytes += reservation.bytes,
            },
            .kv => switch (reservation.tier) {
                .disk => {},
                .host => self.host_kv_bytes += reservation.bytes,
                .backend => self.backend_kv_bytes += reservation.bytes,
            },
            .scratch => switch (reservation.tier) {
                .disk => {},
                .host => self.host_scratch_bytes += reservation.bytes,
                .backend => self.backend_scratch_bytes += reservation.bytes,
            },
        }

        self.peak_host_total_bytes = @max(self.peak_host_total_bytes, self.hostTotalBytes());
        self.peak_backend_total_bytes = @max(self.peak_backend_total_bytes, self.backendTotalBytes());
    }

    fn recordDenial(
        self: *RunBudget,
        limit: DenialLimit,
        reservation: Reservation,
        current_bytes: usize,
        requested_total_bytes: usize,
        limit_bytes: usize,
    ) void {
        self.denials +|= 1;
        self.last_denial = .{
            .reservation = reservation,
            .limit = limit,
            .current_bytes = current_bytes,
            .requested_total_bytes = requested_total_bytes,
            .limit_bytes = limit_bytes,
            .host_total_bytes = self.hostTotalBytes(),
            .backend_total_bytes = self.backendTotalBytes(),
            .kv_total_bytes = self.kvTotalBytes(),
            .scratch_total_bytes = self.scratchTotalBytes(),
        };
    }
};

/// Process-wide resource admission. `RunBudget` protects one execution; this
/// controller accounts for resident models and concurrent executions together.
pub const AdmissionAmounts = struct {
    host_weight_bytes: usize = 0,
    backend_weight_bytes: usize = 0,
    host_kv_bytes: usize = 0,
    backend_kv_bytes: usize = 0,
    host_scratch_bytes: usize = 0,
    backend_scratch_bytes: usize = 0,

    pub fn hostTotalBytes(self: @This()) usize {
        return addSaturating(addSaturating(self.host_weight_bytes, self.host_kv_bytes), self.host_scratch_bytes);
    }

    pub fn backendTotalBytes(self: @This()) usize {
        return addSaturating(addSaturating(self.backend_weight_bytes, self.backend_kv_bytes), self.backend_scratch_bytes);
    }

    pub fn kvTotalBytes(self: @This()) usize {
        return addSaturating(self.host_kv_bytes, self.backend_kv_bytes);
    }

    pub fn scratchTotalBytes(self: @This()) usize {
        return addSaturating(self.host_scratch_bytes, self.backend_scratch_bytes);
    }

    pub fn fromEstimate(estimate: Estimate) !@This() {
        var amounts: @This() = .{};
        switch (estimate.kv_tier) {
            .disk => {},
            .host => amounts.host_kv_bytes = estimate.kv_bytes,
            .backend => amounts.backend_kv_bytes = estimate.kv_bytes,
        }
        switch (estimate.scratch_tier) {
            .disk => {},
            .host => amounts.host_scratch_bytes = estimate.scratch_bytes,
            .backend => amounts.backend_scratch_bytes = estimate.scratch_bytes,
        }
        amounts.host_scratch_bytes = std.math.add(usize, amounts.host_scratch_bytes, estimate.host_metadata_bytes) catch return error.ResourceLimitExceeded;
        amounts.host_scratch_bytes = std.math.add(usize, amounts.host_scratch_bytes, estimate.host_input_bytes) catch return error.ResourceLimitExceeded;
        return amounts;
    }

    pub fn merge(self: @This(), other: @This()) !@This() {
        return addAdmissionAmounts(self, other) orelse error.ResourceLimitExceeded;
    }

    fn hostTotalBytesChecked(self: @This()) !usize {
        return std.math.add(
            usize,
            try std.math.add(usize, self.host_weight_bytes, self.host_kv_bytes),
            self.host_scratch_bytes,
        );
    }

    fn backendTotalBytesChecked(self: @This()) !usize {
        return std.math.add(
            usize,
            try std.math.add(usize, self.backend_weight_bytes, self.backend_kv_bytes),
            self.backend_scratch_bytes,
        );
    }

    fn kvTotalBytesChecked(self: @This()) !usize {
        return std.math.add(usize, self.host_kv_bytes, self.backend_kv_bytes);
    }

    fn scratchTotalBytesChecked(self: @This()) !usize {
        return std.math.add(usize, self.host_scratch_bytes, self.backend_scratch_bytes);
    }

    pub const LimitExceeded = struct {
        limit: enum { host, backend, combined, scratch, kv },
        requested_bytes: usize,
        limit_bytes: usize,
    };

    /// Return the first constraint that prevents this request fitting alone.
    /// Keep validation and operator diagnostics on the same checked arithmetic.
    pub fn firstLimitExceeded(self: @This(), limits: Limits) !?LimitExceeded {
        const host = try self.hostTotalBytesChecked();
        const device = try self.backendTotalBytesChecked();
        const combined = try std.math.add(usize, host, device);
        const scratch = try self.scratchTotalBytesChecked();
        const kv = try self.kvTotalBytesChecked();
        inline for (.{
            .{ .host, host, limits.host_limit_bytes },
            .{ .backend, device, limits.backend_limit_bytes },
            .{ .combined, combined, limits.combined_limit_bytes },
            .{ .scratch, scratch, limits.scratch_limit_bytes },
            .{ .kv, kv, limits.kv_limit_bytes },
        }) |entry| {
            if (entry[2] != 0 and entry[1] > entry[2]) return .{
                .limit = entry[0],
                .requested_bytes = entry[1],
                .limit_bytes = entry[2],
            };
        }
        return null;
    }

    pub fn fitsLimits(self: @This(), limits: Limits) !bool {
        return (try self.firstLimitExceeded(limits)) == null;
    }
};

test "admission amounts identify the blocking budget even when scratch fits" {
    const amounts = AdmissionAmounts{ .host_scratch_bytes = 40, .backend_scratch_bytes = 50, .backend_kv_bytes = 10 };
    const cases = [_]struct { limits: Limits, expected: AdmissionAmounts.LimitExceeded }{
        .{ .limits = .{ .host_limit_bytes = 39 }, .expected = .{ .limit = .host, .requested_bytes = 40, .limit_bytes = 39 } },
        .{ .limits = .{ .backend_limit_bytes = 59 }, .expected = .{ .limit = .backend, .requested_bytes = 60, .limit_bytes = 59 } },
        .{ .limits = .{ .combined_limit_bytes = 99, .scratch_limit_bytes = 100 }, .expected = .{ .limit = .combined, .requested_bytes = 100, .limit_bytes = 99 } },
        .{ .limits = .{ .scratch_limit_bytes = 89 }, .expected = .{ .limit = .scratch, .requested_bytes = 90, .limit_bytes = 89 } },
        .{ .limits = .{ .kv_limit_bytes = 9 }, .expected = .{ .limit = .kv, .requested_bytes = 10, .limit_bytes = 9 } },
    };
    for (cases) |case| {
        try std.testing.expectEqual(case.expected, (try amounts.firstLimitExceeded(case.limits)).?);
        try std.testing.expect(!try amounts.fitsLimits(case.limits));
    }
    try std.testing.expect(try amounts.fitsLimits(.{}));
    try std.testing.expect(try amounts.fitsLimits(.{ .host_limit_bytes = 40, .backend_limit_bytes = 60, .combined_limit_bytes = 100, .scratch_limit_bytes = 90, .kv_limit_bytes = 10 }));
    const overflow = AdmissionAmounts{ .host_scratch_bytes = std.math.maxInt(usize), .backend_scratch_bytes = 1 };
    try std.testing.expectError(error.Overflow, overflow.firstLimitExceeded(.{}));
}

/// Optional process-owner bridge for coordinating inference admission with a
/// broader resource manager. The inference runtime remains independent of the
/// owner implementation; leases mirror every acquire, retain, and release.
pub const AdmissionResourceError = error{
    ResourceLimitExceeded,
    ResourceTemporarilyUnavailable,
};

pub const AdmissionResourceBudget = struct {
    context: *anyopaque,
    /// Optional capability-context lifetime. Shared owners must provide both
    /// hooks so an admission controller can safely outlive its publisher.
    retain_context: ?*const fn (*anyopaque) bool = null,
    release_context: ?*const fn (*anyopaque) void = null,
    try_reserve: *const fn (*anyopaque, AdmissionAmounts) AdmissionResourceError!usize,
    retain: *const fn (*anyopaque, usize, AdmissionAmounts) AdmissionResourceError!void,
    release: *const fn (*anyopaque, usize) void,

    pub fn hasValidLifetimeHooks(self: @This()) bool {
        return (self.retain_context == null) == (self.release_context == null);
    }

    pub fn retainContext(self: @This()) bool {
        if (!self.hasValidLifetimeHooks()) return false;
        return if (self.retain_context) |retain| retain(self.context) else true;
    }

    pub fn releaseContext(self: @This()) void {
        if (self.release_context) |release| release(self.context);
    }
};

/// Already admitted model resources, retaining their original CPU/GPU domain.
/// This is a feasibility description, never a second reservation.
pub const Residency = struct {
    by_backend: [backend_class_count]AdmissionAmounts = emptyAdmissionAmountsByBackend(),

    pub fn fromAmounts(backend: BackendClass, amounts: AdmissionAmounts) Residency {
        var result = Residency{};
        result.by_backend[backendClassIndex(backend)] = amounts;
        return result;
    }

    pub fn fromLease(lease: AdmissionLease) Residency {
        return .{ .by_backend = lease.amounts_by_backend };
    }

    pub fn merge(self: Residency, other: Residency) !Residency {
        var result = self;
        for (&result.by_backend, other.by_backend) |*amounts, addition|
            amounts.* = try amounts.merge(addition);
        return result;
    }

    pub fn total(self: Residency) !AdmissionAmounts {
        return self.by_backend[0].merge(self.by_backend[1]);
    }
};

/// Model-owned publication of its live lease set. Readers copy two small
/// counters under an accounting lock; they never scan models, allocate, or
/// acquire the optional-session gate. The model outlives all borrowing sessions.
pub const ResidencySource = struct {
    mutex: std.atomic.Mutex = .unlocked,
    value: Residency = .{},

    pub fn snapshot(self: *ResidencySource) Residency {
        spinLockAdmission(&self.mutex);
        defer self.mutex.unlock();
        return self.value;
    }

    pub fn replace(self: *ResidencySource, value: Residency) void {
        spinLockAdmission(&self.mutex);
        defer self.mutex.unlock();
        self.value = value;
    }
};

/// Request- or load-flight-owned failure details. Concurrent preparation may
/// report through the same sink, but no pointer is retained by a model/lease.
pub const AdmissionFailure = struct {
    mutex: std.atomic.Mutex = .unlocked,
    value: ?AdmissionAmounts.LimitExceeded = null,
    contention: ?Contention = null,

    pub const Contention = struct {
        pressure: AdmissionPressure,
        requested: AdmissionAmounts,
        limits: Limits,
    };

    pub fn recordContention(self: *AdmissionFailure, value: ?Contention) void {
        spinLockAdmission(&self.mutex);
        defer self.mutex.unlock();
        self.contention = value;
    }

    pub fn contentionSnapshot(self: *AdmissionFailure) ?Contention {
        spinLockAdmission(&self.mutex);
        defer self.mutex.unlock();
        return self.contention;
    }

    /// Retry boundaries redirect attempts here. Success discards speculative
    /// failures; only the operation's terminal error updates its parent sink.
    /// Do not move a capture after borrowing sink().
    pub const Capture = struct {
        parent: ?*AdmissionFailure,
        failure: AdmissionFailure = .{},

        pub fn init(parent: ?*AdmissionFailure) Capture {
            return .{ .parent = parent };
        }

        pub fn sink(self: *Capture) ?*AdmissionFailure {
            return if (self.parent != null) &self.failure else null;
        }

        pub fn publish(self: *Capture, err: anyerror) void {
            if (self.parent) |parent| {
                switch (err) {
                    error.ResourceLimitExceeded => parent.record(self.failure.snapshot()),
                    error.ResourceTemporarilyUnavailable => parent.recordContention(self.failure.contentionSnapshot()),
                    else => {},
                }
            }
        }
    };

    pub fn record(self: *AdmissionFailure, value: ?AdmissionAmounts.LimitExceeded) void {
        spinLockAdmission(&self.mutex);
        defer self.mutex.unlock();
        self.value = value;
    }

    pub fn snapshot(self: *AdmissionFailure) ?AdmissionAmounts.LimitExceeded {
        spinLockAdmission(&self.mutex);
        defer self.mutex.unlock();
        return self.value;
    }
};

/// Ordered starts may temporarily stop new rolling work while active
/// requests finish. Continuation and cleanup reservations remain eligible.
pub const DeviceStart = union(enum) {
    ordinary,
    refill,
    ordered: ?*const DeviceWaiter,
};

pub const DeviceWaiter = struct {
    next: ?*DeviceWaiter = null,
    queued: bool = false,
    wait_deadline_ns: u64 = 0,
};

pub const AdmissionRequest = struct {
    /// Only embedding sessions with automatic scratch budgets opt in.
    /// Shared, physical and intrinsic per-request limits always apply.
    isolate_from_bulk_scratch: bool = false,
    device_start: DeviceStart = .ordinary,
    backend_class: BackendClass,
    limits: Limits,
    amounts: AdmissionAmounts,
    /// Already admitted residency required by this operation. Used only for
    /// intrinsic feasibility, never charged again. Callers must own its leases.
    required_residency: Residency = .{},
    /// Backend bytes of `amounts` that this process already holds and the
    /// run reuses (`RetainedRunWorkspace`). The host's availability sample
    /// already counts them, so the live-memory check does not reserve them
    /// again. Every policy limit still charges `amounts` in full.
    resident_live_bytes: usize = 0,
    /// Optional request-local diagnostic; never retained by the controller.
    limit_exceeded: ?*?AdmissionAmounts.LimitExceeded = null,
    failure: ?*AdmissionFailure = null,
};

fn publishAdmissionFailure(requests: []const AdmissionRequest, err: anyerror, failure: ?AdmissionAmounts.LimitExceeded) void {
    if (err != error.ResourceLimitExceeded) return;
    for (requests) |request| {
        if (request.failure) |sink| sink.record(failure);
    }
}

pub const SingleRequestFloor = struct {
    scratch_bytes: usize,
    domain_scratch_limit_bytes: usize,
    shared_scratch_limit_bytes: usize,
    denial: ?AdmissionAmounts.LimitExceeded,
};

// Shared by reservation and cumulative request validation, so neither path
// can omit required residency or confuse an impossible plan with contention.
const AdmissionPlan = struct {
    amounts_by_backend: [backend_class_count]AdmissionAmounts = emptyAdmissionAmountsByBackend(),
    required: Residency = .{},
    limits_by_backend: [backend_class_count]Limits = .{ .{}, .{} },
    active_backends: [backend_class_count]bool = .{ false, false },
    amounts: AdmissionAmounts = .{},
    /// Backend bytes of `amounts` the process already holds; see
    /// `AdmissionRequest.resident_live_bytes`.
    resident_live_bytes: usize = 0,

    fn init(requests: []const AdmissionRequest) !AdmissionPlan {
        var plan = AdmissionPlan{};
        for (requests) |request| if (request.limit_exceeded) |out| {
            out.* = null;
        };
        for (requests) |request| {
            const index = backendClassIndex(request.backend_class);
            plan.required = plan.required.merge(request.required_residency) catch return error.ResourceLimitExceeded;
            plan.required.by_backend[index] = plan.required.by_backend[index].merge(request.amounts) catch return error.ResourceLimitExceeded;
            plan.amounts_by_backend[index] = plan.amounts_by_backend[index].merge(request.amounts) catch return error.ResourceLimitExceeded;
            plan.limits_by_backend[index] = if (plan.active_backends[index]) intersectAdmissionLimits(plan.limits_by_backend[index], request.limits) else request.limits;
            plan.active_backends[index] = true;
            plan.amounts = plan.amounts.merge(request.amounts) catch return error.ResourceLimitExceeded;
            // A request cannot be credited more than its own backend demand.
            plan.resident_live_bytes +|= @min(request.resident_live_bytes, request.amounts.backendTotalBytesChecked() catch return error.ResourceLimitExceeded);
        }
        return plan;
    }

    fn validate(self: *const AdmissionPlan, controller: *AdmissionController, requests: []const AdmissionRequest, shared: SharedAdmissionLimits, failure: *?AdmissionAmounts.LimitExceeded) !void {
        try self.validateDomains(controller, requests, shared, failure);
        try self.validateShared(requests, shared, failure);
    }

    fn validateDomains(self: *const AdmissionPlan, controller: *AdmissionController, requests: []const AdmissionRequest, shared: ?SharedAdmissionLimits, failure: *?AdmissionAmounts.LimitExceeded) !void {
        for (0..backend_class_count) |index| {
            if (!self.active_backends[index]) continue;
            if (self.required.by_backend[index].firstLimitExceeded(self.limits_by_backend[index]) catch return error.ResourceLimitExceeded) |exceeded| {
                const detail = try self.domainFailureDetail(shared orelse controller.sharedLimitsSnapshot(), exceeded);
                failure.* = detail;
                for (requests) |request| {
                    if (backendClassIndex(request.backend_class) == index) {
                        if (request.limit_exceeded) |out| out.* = detail;
                    }
                }
                return error.ResourceLimitExceeded;
            }
        }
    }

    // One operator cap can apply both to a backend and to the whole process.
    // Report all required residency for that cap even when the backend alone
    // already exceeds it. A separately configured backend cap keeps its scope.
    fn domainFailureDetail(self: *const AdmissionPlan, shared: SharedAdmissionLimits, domain: AdmissionAmounts.LimitExceeded) !AdmissionAmounts.LimitExceeded {
        if (domain.limit == .backend) return domain;
        const single: Limits = switch (domain.limit) {
            .host => .{ .host_limit_bytes = shared.host_limit_bytes },
            .combined => .{ .combined_limit_bytes = shared.unified_limit_bytes },
            .scratch => .{ .scratch_limit_bytes = shared.scratch_limit_bytes },
            .kv => .{ .kv_limit_bytes = shared.kv_limit_bytes },
            .backend => unreachable,
        };
        const total = self.required.total() catch return error.ResourceLimitExceeded;
        if (total.firstLimitExceeded(single) catch return error.ResourceLimitExceeded) |aggregate| {
            if (aggregate.limit_bytes == domain.limit_bytes) return aggregate;
        }
        return domain;
    }

    fn validateShared(self: *const AdmissionPlan, requests: []const AdmissionRequest, shared: SharedAdmissionLimits, failure: *?AdmissionAmounts.LimitExceeded) !void {
        const required = self.required.total() catch return error.ResourceLimitExceeded;
        if (required.firstLimitExceeded(.{
            .host_limit_bytes = shared.host_limit_bytes,
            .combined_limit_bytes = shared.unified_limit_bytes,
            .kv_limit_bytes = shared.kv_limit_bytes,
            .scratch_limit_bytes = shared.scratch_limit_bytes,
        }) catch return error.ResourceLimitExceeded) |exceeded| {
            failure.* = exceeded;
            for (requests) |request| {
                if (request.limit_exceeded) |out| out.* = exceeded;
            }
            return error.ResourceLimitExceeded;
        }
    }
};

/// A bounded sub-ledger for KV/scratch already charged by a model's resident
/// lease. Borrowers still acquire the process-wide lease for unreserved bytes
/// and to enforce the effective operator caps against total residency.
pub const ReservedGenerationWorkspace = struct {
    floor: Limits,
    capacity: AdmissionAmounts,
    borrowed: AdmissionController = .{},

    pub fn widenLimits(self: *const @This(), defaults: Limits) Limits {
        var limits = maxCompositeLimits(defaults, self.floor);
        // Host request work remains separately charged. Construction staging
        // is absent from this floor; allow the serving host and device domains.
        limits.combined_limit_bytes = @max(limits.combined_limit_bytes, limits.host_limit_bytes +| limits.backend_limit_bytes);
        return limits;
    }

    pub fn coveredAmounts(amounts: AdmissionAmounts) AdmissionAmounts {
        return .{ .backend_kv_bytes = amounts.backend_kv_bytes, .backend_scratch_bytes = amounts.backend_scratch_bytes };
    }

    /// Unlike a process limit, a zero workspace capacity supplies zero credit.
    pub fn capacityExceeded(self: *const @This(), covered: AdmissionAmounts) ?AdmissionAmounts.LimitExceeded {
        if (covered.backend_kv_bytes > self.capacity.backend_kv_bytes)
            return .{ .limit = .kv, .requested_bytes = covered.backend_kv_bytes, .limit_bytes = self.capacity.backend_kv_bytes };
        if (covered.backend_scratch_bytes > self.capacity.backend_scratch_bytes)
            return .{ .limit = .scratch, .requested_bytes = covered.backend_scratch_bytes, .limit_bytes = self.capacity.backend_scratch_bytes };
        return null;
    }

    pub fn acquire(self: *@This(), amounts: *AdmissionAmounts) !AdmissionLease {
        const covered = coveredAmounts(amounts.*);
        if (self.capacityExceeded(covered) != null) return error.ResourceLimitExceeded;
        const lease = try self.borrowed.tryAcquire(.gpu, .{
            .kv_limit_bytes = self.capacity.backend_kv_bytes,
            .scratch_limit_bytes = self.capacity.backend_scratch_bytes,
        }, covered, false);
        amounts.backend_kv_bytes = 0;
        amounts.backend_scratch_bytes = 0;
        return lease;
    }
};

/// Device KV and scratch that a backend keeps allocated after a run and hands
/// to the next run on the same session. The process already holds those
/// bytes, so the host's availability sample already counts them, and a run
/// that reuses them must not reserve them from that sample a second time.
///
/// The backend measures what it holds when a run ends, while it still
/// excludes other device work on the session, and publishes it here. Credit
/// goes to one run at a time, and only for demand the held buffers have
/// already served: a larger run allocates its buffers before the old ones
/// are released, so it is charged in full. A run that ends without a
/// measurement leaves nothing known, and the next run is charged in full.
pub const RetainedRunWorkspace = struct {
    pub const Bytes = struct {
        kv_bytes: usize = 0,
        scratch_bytes: usize = 0,

        fn of(amounts: AdmissionAmounts) Bytes {
            return .{ .kv_bytes = amounts.backend_kv_bytes, .scratch_bytes = amounts.backend_scratch_bytes };
        }
    };

    /// Reads what the backend holds now. Called only by `publish`, whose
    /// caller excludes the session's device work.
    pub const Probe = struct {
        context: *anyopaque,
        /// Null when the backend cannot be read now.
        measure: *const fn (*anyopaque) ?Bytes,
    };

    /// One admitted run's membership; returned to `leave` or `cancel`.
    pub const Entry = struct {
        /// For `AdmissionRequest.resident_live_bytes`.
        resident_live_bytes: usize,
        publications: u64,
    };

    probe: ?Probe = null,
    mutex: std.atomic.Mutex = .unlocked,
    /// The last measurement.
    resident: Bytes = .{},
    /// The largest admitted demand the resident buffers have served.
    served: Bytes = .{},
    active: usize = 0,
    /// Demand of the one run in flight; null while runs overlap.
    solo_demand: ?Bytes = null,
    publications: u64 = 0,

    /// Join before admission. The credit is nonzero only when no other run
    /// of this session is admitted, so two runs never share one buffer's credit.
    pub fn enter(self: *RetainedRunWorkspace, amounts: AdmissionAmounts) Entry {
        const demand = Bytes.of(amounts);
        spinLockAdmission(&self.mutex);
        defer self.mutex.unlock();
        const credit = if (self.active == 0) self.creditLocked(demand) else 0;
        self.solo_demand = if (self.active == 0) demand else null;
        self.active += 1;
        return .{ .resident_live_bytes = credit, .publications = self.publications };
    }

    /// The admission was refused: nothing ran, so what is known still holds.
    pub fn cancel(self: *RetainedRunWorkspace) void {
        spinLockAdmission(&self.mutex);
        defer self.mutex.unlock();
        self.active -= 1;
        if (self.active == 0) self.solo_demand = null;
    }

    /// The admitted run is over. A run that no measurement followed may have
    /// released or replaced buffers unseen.
    pub fn leave(self: *RetainedRunWorkspace, entry: Entry) void {
        spinLockAdmission(&self.mutex);
        defer self.mutex.unlock();
        self.active -= 1;
        if (self.active == 0) self.solo_demand = null;
        if (self.publications == entry.publications) {
            self.resident = .{};
            self.served = .{};
        }
    }

    /// Measure and record what the backend holds. The caller holds the lock
    /// that excludes this session's device work.
    pub fn publish(self: *RetainedRunWorkspace) void {
        const probe = self.probe orelse return;
        self.record(probe.measure(probe.context) orelse return);
    }

    pub fn record(self: *RetainedRunWorkspace, measured: Bytes) void {
        spinLockAdmission(&self.mutex);
        defer self.mutex.unlock();
        // Smaller than before means buffers were released: what they served
        // says nothing about the ones that remain.
        if (measured.kv_bytes < self.resident.kv_bytes) self.served.kv_bytes = 0;
        if (measured.scratch_bytes < self.resident.scratch_bytes) self.served.scratch_bytes = 0;
        if (self.active == 1) if (self.solo_demand) |demand| {
            self.served.kv_bytes = @max(self.served.kv_bytes, demand.kv_bytes);
            self.served.scratch_bytes = @max(self.served.scratch_bytes, demand.scratch_bytes);
        };
        self.resident = measured;
        self.publications +%= 1;
    }

    fn creditLocked(self: *const RetainedRunWorkspace, demand: Bytes) usize {
        const kv = if (demand.kv_bytes <= self.served.kv_bytes) @min(demand.kv_bytes, self.resident.kv_bytes) else 0;
        const scratch = if (demand.scratch_bytes <= self.served.scratch_bytes) @min(demand.scratch_bytes, self.resident.scratch_bytes) else 0;
        return kv +| scratch;
    }
};

test "live admission does not take reused device buffers from the host again" {
    // Backend bytes are host memory only where the device shares it.
    if (builtin.os.tag != .macos) return error.SkipZigTest;
    var controller = AdmissionController{};
    defer controller.deinit();
    var workspace = RetainedRunWorkspace{};
    const run = AdmissionAmounts{ .backend_kv_bytes = mib(2500), .backend_scratch_bytes = mib(200) };
    const held = RetainedRunWorkspace.Bytes{ .kv_bytes = mib(2400), .scratch_bytes = mib(190) };
    const Host = struct {
        // A 36 GiB host keeps 9 GiB back from each sample.
        fn available(target: *AdmissionController, bytes: usize) void {
            target.configureLiveMemoryForTesting(.{ .total_bytes = gib(36), .available_bytes = bytes, .availability_basis = .macos_memory_pressure });
        }
        fn acquire(target: *AdmissionController, amounts: AdmissionAmounts, resident: usize, pressure: *?AdmissionPressure) !AdmissionLease {
            return target.tryAcquireRequestsWithPressure(&.{.{ .backend_class = .gpu, .limits = .{}, .amounts = amounts, .resident_live_bytes = resident }}, true, pressure);
        }
    };
    var pressure: ?AdmissionPressure = null;

    // The first run finds nothing resident and takes all of its bytes.
    Host.available(&controller, gib(14));
    const first = workspace.enter(run);
    try std.testing.expectEqual(@as(usize, 0), first.resident_live_bytes);
    var first_lease = try Host.acquire(&controller, run, first.resident_live_bytes, &pressure);
    try std.testing.expectEqual(mib(2700), first_lease.live_reserved_bytes);
    workspace.record(held);
    first_lease.release();
    workspace.leave(first);

    // The backend keeps the buffers, so the host now reports that much less.
    Host.available(&controller, gib(14) - mib(2590));
    try std.testing.expectError(error.ResourceTemporarilyUnavailable, Host.acquire(&controller, run, 0, &pressure));
    try std.testing.expectEqual(AdmissionPressure.live_host, pressure.?);
    const second = workspace.enter(run);
    try std.testing.expectEqual(mib(2590), second.resident_live_bytes);
    var second_lease = try Host.acquire(&controller, run, second.resident_live_bytes, &pressure);
    try std.testing.expectEqual(mib(110), second_lease.live_reserved_bytes);
    // Policy limits still see the whole run.
    try std.testing.expectEqual(mib(2700), controller.snapshot().backendTotalBytes());

    // One run at a time reuses them; a refused admission changes nothing.
    const overlapping = workspace.enter(run);
    try std.testing.expectEqual(@as(usize, 0), overlapping.resident_live_bytes);
    try std.testing.expectError(error.ResourceTemporarilyUnavailable, Host.acquire(&controller, run, overlapping.resident_live_bytes, &pressure));
    workspace.cancel();
    workspace.record(held);
    second_lease.release();
    workspace.leave(second);

    // A run larger than any the planes have served allocates new ones while
    // the old are still held, so it is charged for them and refused.
    const larger = AdmissionAmounts{ .backend_kv_bytes = mib(3000), .backend_scratch_bytes = mib(200) };
    const third = workspace.enter(larger);
    try std.testing.expectEqual(mib(190), third.resident_live_bytes);
    try std.testing.expectError(error.ResourceTemporarilyUnavailable, Host.acquire(&controller, larger, third.resident_live_bytes, &pressure));
    try std.testing.expectEqual(AdmissionPressure.live_host, pressure.?);
    workspace.cancel();

    // A smaller run fits in what is held.
    const smaller = AdmissionAmounts{ .backend_kv_bytes = mib(300), .backend_scratch_bytes = mib(64) };
    const fourth = workspace.enter(smaller);
    try std.testing.expectEqual(mib(364), fourth.resident_live_bytes);
    workspace.cancel();
}

test "retained run workspace credit follows what the backend measured" {
    var workspace = RetainedRunWorkspace{};
    const run = AdmissionAmounts{ .backend_kv_bytes = 100, .backend_scratch_bytes = 20, .host_scratch_bytes = 7 };

    // The estimate is an upper bound: credit stops at what is resident.
    const first = workspace.enter(run);
    workspace.record(.{ .kv_bytes = 90, .scratch_bytes = 30 });
    workspace.leave(first);
    const second = workspace.enter(run);
    try std.testing.expectEqual(@as(usize, 110), second.resident_live_bytes);

    // A run that no measurement followed may have released buffers unseen.
    workspace.leave(second);
    const third = workspace.enter(run);
    try std.testing.expectEqual(@as(usize, 0), third.resident_live_bytes);

    // Runs that overlap do not say which of them the buffers served.
    const fourth = workspace.enter(run);
    workspace.record(.{ .kv_bytes = 180, .scratch_bytes = 30 });
    workspace.leave(third);
    workspace.record(.{ .kv_bytes = 180, .scratch_bytes = 30 });
    workspace.leave(fourth);
    const fifth = workspace.enter(run);
    try std.testing.expectEqual(@as(usize, 0), fifth.resident_live_bytes);
    workspace.record(.{ .kv_bytes = 180, .scratch_bytes = 30 });
    workspace.leave(fifth);
    const sixth = workspace.enter(run);
    try std.testing.expectEqual(@as(usize, 120), sixth.resident_live_bytes);

    // Released planes take their history with them.
    workspace.record(.{ .kv_bytes = 40, .scratch_bytes = 30 });
    workspace.leave(sixth);
    const seventh = workspace.enter(.{ .backend_kv_bytes = 200, .backend_scratch_bytes = 20 });
    try std.testing.expectEqual(@as(usize, 20), seventh.resident_live_bytes);
    workspace.cancel();
    try std.testing.expectEqual(@as(usize, 0), workspace.active);
}

/// The exact transient constraint that rejected an admission. Callers that can
/// reclaim resident resources use this to choose a victim that can actually
/// relieve the failed budget instead of evicting by coarse byte-category
/// overlap. Permanent `ResourceLimitExceeded` failures never report pressure.
pub const AdmissionPressure = union(enum) {
    device_queue,
    shared_host,
    shared_unified,
    shared_kv,
    shared_scratch,
    domain_host: BackendClass,
    domain_backend: BackendClass,
    domain_combined: BackendClass,
    domain_kv: BackendClass,
    domain_scratch: BackendClass,
    external_budget,
    live_host,
};

const backend_class_count = 2;

fn backendClassIndex(backend_class: BackendClass) usize {
    return @backingInt(backend_class);
}

fn emptyAdmissionAmountsByBackend() [backend_class_count]AdmissionAmounts {
    return .{ .{}, .{} };
}

/// Optional owner reference for leases that can survive their publisher.
/// Released only after the controller and external budget finish releasing.
pub const LeaseLifetime = struct {
    context: *anyopaque,
    release: *const fn (*anyopaque) void,
};

/// A partitioned lease retains the exact external budget which issued its
/// opaque token. Logical members shrink that one reservation; the last member
/// releases it exactly once. Provider and controller lifetimes are distinct:
/// retaining the provider does not authorize an escaped controller pointer.
const SharedExternalAdmission = struct {
    allocator: std.mem.Allocator,
    controller: *AdmissionController,
    budget: AdmissionResourceBudget,
    token: usize,
    amounts: AdmissionAmounts,
    references: usize = 1,
    mutex: std.atomic.Mutex = .unlocked,
    /// One inline callback owns a metadata/provider lifetime pin even if the
    /// final logical member releases reentrantly. No worker/queue/allocation.
    callback_active: bool = false,
    pending_refund: bool = false,

    fn create(requested_allocator: std.mem.Allocator, controller: *AdmissionController, token: usize, amounts: AdmissionAmounts) !*@This() {
        const allocator = controller.metadata_allocator orelse requested_allocator;
        const owner = try allocator.create(@This());
        errdefer allocator.destroy(owner);
        // A nonempty original reservation prevents reconfiguration between
        // this snapshot and registration of the shared-token exclusion.
        spinLockAdmission(&controller.mutex);
        const budget = controller.resource_budget orelse {
            controller.mutex.unlock();
            return error.InvalidAdmissionLeasePartition;
        };
        controller.mutex.unlock();
        if (!budget.retainContext()) return error.ResourceOwnerShuttingDown;
        errdefer budget.releaseContext();
        spinLockAdmission(&controller.mutex);
        const count = std.math.add(usize, controller.shared_external_owners, 1) catch {
            controller.mutex.unlock();
            return error.ResourceLimitExceeded;
        };
        controller.shared_external_owners = count;
        controller.mutex.unlock();
        owner.* = .{ .allocator = allocator, .controller = controller, .budget = budget, .token = token, .amounts = amounts };
        return owner;
    }

    fn dropPreparedReference(self: *@This()) void {
        spinLockAdmission(&self.mutex);
        std.debug.assert(self.references > 1);
        self.references -= 1;
        self.mutex.unlock();
    }

    /// The original lease still owns its unchanged external token. Discard
    /// unpublished split metadata WITHOUT reducing or releasing that token.
    fn destroyUnpublished(self: *@This()) void {
        std.debug.assert(self.references == 2 and !self.callback_active);
        const controller = self.controller;
        const budget = self.budget;
        const allocator = self.allocator;
        spinLockAdmission(&controller.mutex);
        std.debug.assert(controller.shared_external_owners != 0);
        controller.shared_external_owners -= 1;
        controller.mutex.unlock();
        allocator.destroy(self);
        budget.releaseContext();
    }

    fn addReference(self: *@This()) !void {
        spinLockAdmission(&self.mutex);
        defer self.mutex.unlock();
        if (self.references == 0) return error.InvalidAdmissionLeasePartition;
        self.references = std.math.add(usize, self.references, 1) catch return error.ResourceLimitExceeded;
    }

    /// A member is exclusively borrowed by its caller. Other members may
    /// release from the callback; those monotonic refunds never mutate this
    /// member's reduction until the supplier has actually accepted it.
    fn reduce(self: *@This(), released: AdmissionAmounts) !void {
        spinLockAdmission(&self.mutex);
        const remaining = subtractAdmissionAmounts(self.amounts, released) orelse {
            self.mutex.unlock();
            return error.InvalidAdmissionLeaseReduction;
        };
        if (self.callback_active) {
            self.mutex.unlock();
            return error.ResourceTemporarilyUnavailable;
        }
        std.debug.assert(self.references != 0);
        self.callback_active = true; // in-flight owner/provider lifetime pin
        self.pending_refund = false;
        const budget = self.budget;
        const token = self.token;
        self.mutex.unlock();

        const result = budget.retain(budget.context, token, remaining);

        spinLockAdmission(&self.mutex);
        if (result) |_| {
            // Only releases of OTHER members can have changed the aggregate.
            // This member's exclusive borrow still owns every released byte.
            std.debug.assert(self.references != 0);
            self.amounts = subtractAdmissionAmounts(self.amounts, released) orelse
                @panic("partition member changed during its exclusive reduction");
        } else |_| {}
        const drain = self.pending_refund;
        if (!drain) self.callback_active = false;
        self.mutex.unlock();
        if (drain) self.drainRefundsOutsideMutex();
        // No self access after draining: the in-flight pin may have performed
        // the last token release. Preserve the ORIGINAL fallible outcome.
        return result;
    }

    fn releaseMember(self: *@This(), amounts: AdmissionAmounts) void {
        spinLockAdmission(&self.mutex);
        std.debug.assert(self.references > 0);
        self.amounts = subtractAdmissionAmounts(self.amounts, amounts) orelse
            @panic("partitioned admission released unowned amounts");
        self.references -= 1;
        if (self.callback_active) {
            // Aggregate refunds are monotonic. A zero-byte member only needs
            // work if it is the final reference; no redundant shrink loop.
            if (self.references == 0 or !std.meta.eql(amounts, AdmissionAmounts{})) self.pending_refund = true;
            self.mutex.unlock();
            return;
        }
        self.callback_active = true; // exact one draining callback lifetime pin
        self.pending_refund = false;
        self.mutex.unlock();
        self.drainRefundsOutsideMutex();
    }

    /// Serialize supplier calls while leaving metadata unlocked. Reentrant
    /// member releases only coalesce a lower target; they never wait for this
    /// callback. Fallible reductions instead report busy without mutation.
    fn drainRefundsOutsideMutex(self: *@This()) void {
        while (true) {
            spinLockAdmission(&self.mutex);
            std.debug.assert(self.callback_active);
            if (self.references == 0) {
                std.debug.assert(std.meta.eql(self.amounts, AdmissionAmounts{}));
                self.mutex.unlock();
                self.releaseLastOutsideMutex();
                return;
            }
            const remaining = self.amounts;
            const budget = self.budget;
            const token = self.token;
            self.pending_refund = false;
            self.mutex.unlock();
            // Infallible release preserves the old refusal semantics: supplier
            // may retain a larger reservation until a later shrink/final free.
            budget.retain(budget.context, token, remaining) catch {};
            spinLockAdmission(&self.mutex);
            if (self.pending_refund) {
                self.mutex.unlock();
                continue;
            }
            self.callback_active = false;
            self.mutex.unlock();
            return;
        }
    }

    fn releaseLastOutsideMutex(self: *@This()) void {
        const controller = self.controller;
        const budget = self.budget;
        const token = self.token;
        const allocator = self.allocator;
        // Keep controller/provider exclusion THROUGH the exact final release
        // callback, including when zero-byte members outlive physical storage.
        budget.release(budget.context, token);
        const previous_receipts = controller.external_receipts.fetchSub(1, .acq_rel);
        std.debug.assert(previous_receipts != 0);
        spinLockAdmission(&self.mutex);
        std.debug.assert(self.references == 0 and self.callback_active);
        self.callback_active = false;
        self.mutex.unlock();
        spinLockAdmission(&controller.mutex);
        std.debug.assert(controller.shared_external_owners > 0);
        controller.shared_external_owners -= 1;
        controller.mutex.unlock();
        allocator.destroy(self);
        budget.releaseContext();
    }
};

pub const AdmissionLease = struct {
    lifetime: ?LeaseLifetime = null,
    controller: ?*AdmissionController,
    amounts: AdmissionAmounts,
    amounts_by_backend: [backend_class_count]AdmissionAmounts,
    retain_backend_class: ?BackendClass,
    /// Opaque exactly-once ownership token returned by the external process
    /// manager. Byte totals are never reconstructed for release.
    external_lease: ?usize = null,
    shared_external: ?*SharedExternalAdmission = null,
    /// Bytes committed against the current live-memory pressure epoch. This is
    /// deliberately separate from policy accounting: the kernel/cgroup probe
    /// reflects physical pressure, while AdmissionAmounts tracks ownership.
    live_reserved_bytes: usize,
    /// Residency deducted from this epoch after materialization. Return only
    /// this owned credit when it shrinks/frees; later kernel epochs must not
    /// receive credit for memory they may already have observed as free.
    live_settled_bytes: usize = 0,
    live_settled_epoch: u64 = 0,

    /// Borrow an indivisible execution lease until the caller leaves its
    /// execution scope. No bytes leave the physical or shared ledgers.
    pub fn scopeBulkScratch(self: *const AdmissionLease) BulkScratchScope {
        const controller = self.controller.?;
        const index = backendClassIndex(self.retain_backend_class.?);
        const bytes = self.amounts_by_backend[index].scratchTotalBytes();
        spinLockAdmission(&controller.mutex);
        defer controller.mutex.unlock();
        controller.bulk_scratch[index] += bytes;
        std.debug.assert(controller.bulk_scratch[index] <= controller.admitted_by_backend[index].scratchTotalBytes());
        return .{ .controller = controller, .index = index, .bytes = bytes };
    }

    pub const BulkScratchScope = struct {
        controller: *AdmissionController,
        index: usize,
        bytes: usize,

        pub fn end(self: @This()) void {
            spinLockAdmission(&self.controller.mutex);
            defer self.controller.mutex.unlock();
            self.controller.bulk_scratch[self.index] -= self.bytes;
        }
    };

    /// Exclusively borrows the source until commit/abort. Preparation can
    /// allocate shared-token metadata but changes no owned amounts or quota.
    /// Several DIFFERENT lease members can prepare before an atomic commit.
    pub const PreparedPartition = struct {
        source: *AdmissionLease,
        child: AdmissionLease,
        remaining: AdmissionAmounts,
        domain_remaining: AdmissionAmounts,
        original_amounts: AdmissionAmounts,
        original_external: ?usize,
        original_shared: ?*SharedExternalAdmission,
        index: usize,
        created_shared: bool,
        held: bool = true,

        pub fn commit(self: *PreparedPartition) AdmissionLease {
            std.debug.assert(self.held);
            std.debug.assert(self.source.controller == self.child.controller);
            std.debug.assert(std.meta.eql(self.source.amounts, self.original_amounts));
            std.debug.assert(self.source.external_lease == self.original_external and self.source.shared_external == self.original_shared);
            self.source.amounts = self.remaining;
            self.source.amounts_by_backend[self.index] = self.domain_remaining;
            self.source.live_reserved_bytes -= self.child.live_reserved_bytes;
            self.source.live_settled_bytes -= self.child.live_settled_bytes;
            self.source.external_lease = null;
            self.source.shared_external = self.child.shared_external;
            self.held = false;
            return self.child;
        }
        pub fn abort(self: *PreparedPartition) void {
            if (!self.held) return;
            self.held = false;
            if (self.child.shared_external) |owner| {
                if (self.created_shared) owner.destroyUnpublished() else owner.dropPreparedReference();
            }
        }
    };

    pub fn preparePartition(self: *AdmissionLease, allocator: std.mem.Allocator, amounts: AdmissionAmounts) !PreparedPartition {
        const controller = self.controller orelse return error.AdmissionLeaseReleased;
        const backend = self.retain_backend_class orelse return error.InvalidAdmissionLeasePartition;
        if (self.lifetime != null or std.meta.eql(amounts, AdmissionAmounts{})) return error.InvalidAdmissionLeasePartition;
        const remaining = subtractAdmissionAmounts(self.amounts, amounts) orelse return error.InvalidAdmissionLeasePartition;
        const index = backendClassIndex(backend);
        const domain_remaining = subtractAdmissionAmounts(self.amounts_by_backend[index], amounts) orelse return error.InvalidAdmissionLeasePartition;
        if (!std.meta.eql(self.amounts_by_backend[index], self.amounts)) return error.InvalidAdmissionLeasePartition;
        const live_bytes = liveHostBytes(amounts) catch return error.InvalidAdmissionLeasePartition;
        const pending = @min(self.live_reserved_bytes, live_bytes);
        const settled = @min(self.live_settled_bytes, live_bytes - pending);
        var shared = self.shared_external;
        var created_shared = false;
        if (shared) |owner| {
            try owner.addReference();
        } else if (self.external_lease) |token| {
            shared = try SharedExternalAdmission.create(allocator, controller, token, self.amounts);
            shared.?.references = 2; // original member + prepared child
            created_shared = true;
        }
        var domains = emptyAdmissionAmountsByBackend();
        domains[index] = amounts;
        return .{
            .source = self,
            .child = .{ .controller = controller, .amounts = amounts, .amounts_by_backend = domains, .retain_backend_class = backend, .live_reserved_bytes = pending, .live_settled_bytes = settled, .live_settled_epoch = self.live_settled_epoch, .shared_external = shared },
            .remaining = remaining,
            .domain_remaining = domain_remaining,
            .original_amounts = self.amounts,
            .original_external = self.external_lease,
            .original_shared = self.shared_external,
            .index = index,
            .created_shared = created_shared,
        };
    }

    /// Transfer an owned subset without another reservation or refund/reacquire
    /// gap. All fallible work precedes ownership mutation; direct callers retain
    /// the original API while transactions can prepare multiple members first.
    pub fn partition(self: *AdmissionLease, allocator: std.mem.Allocator, amounts: AdmissionAmounts) !AdmissionLease {
        var prepared = try self.preparePartition(allocator, amounts);
        return prepared.commit();
    }

    /// Host-residency splits use the same transactional receipt owner as native buffers.
    pub fn split(self: *AdmissionLease, part: AdmissionAmounts) !AdmissionLease {
        return self.splitWithAllocator(std.heap.smp_allocator, part);
    }

    fn splitWithAllocator(self: *AdmissionLease, allocator: std.mem.Allocator, part: AdmissionAmounts) !AdmissionLease {
        if (self.lifetime != null or std.meta.eql(part, AdmissionAmounts{}) or
            subtractAdmissionAmounts(self.amounts, part) == null)
            return error.InvalidAdmissionLeaseReduction;
        const host_bytes = try liveHostBytes(part);
        if (self.live_reserved_bytes != 0 and host_bytes > self.live_reserved_bytes)
            return error.InvalidAdmissionLeaseReduction;
        return self.partition(allocator, part);
    }

    pub fn hasExternalReceipt(self: *const AdmissionLease) bool {
        return self.external_lease != null or self.shared_external != null;
    }

    /// Shared partitions remain one external receipt. Consumers that require
    /// independent receipts must not mistake a split token for unowned credit.
    pub fn sharesExternalReceipt(self: *const AdmissionLease, other: *const AdmissionLease) bool {
        if (self.controller == null or self.controller != other.controller) return false;
        const token = self.externalToken() orelse return false;
        return other.externalToken() == token;
    }

    fn externalToken(self: *const AdmissionLease) ?usize {
        if (self.external_lease) |token| return token;
        // A live partition owns a reference, so its receipt cannot retire
        // concurrently with this query. A lease itself has a single owner.
        return if (self.shared_external) |group| group.token else null;
    }

    /// Reduce a peak reservation to the bytes that remain resident after a
    /// construction/import phase. This never acquires new capacity, so the
    /// transition cannot fail because of concurrent admissions.
    pub fn retain(self: *AdmissionLease, retained: AdmissionAmounts) !void {
        const controller = self.controller orelse return error.AdmissionLeaseReleased;
        const backend_class = self.retain_backend_class orelse
            return error.InvalidAdmissionLeaseReduction;
        const released = subtractAdmissionAmounts(self.amounts, retained) orelse
            return error.InvalidAdmissionLeaseReduction;
        const retained_live_bytes = liveHostBytes(retained) catch
            return error.InvalidAdmissionLeaseReduction;
        if (self.shared_external) |owner|
            try owner.reduce(released)
        else
            try controller.retainExternalLease(self.external_lease, retained);
        const wake: AdmissionController.LiveWake = if (std.meta.eql(released, AdmissionAmounts{})) .immediate else .with_policy_refund;
        if (self.live_reserved_bytes != 0) {
            // A lease admitted with resident credit reserved fewer live bytes
            // than its amounts; it can settle at most what it reserved.
            const settled = @min(retained_live_bytes, self.live_reserved_bytes);
            self.live_settled_epoch = controller.settleLiveReservation(self.live_reserved_bytes, settled, wake);
            self.live_settled_bytes = settled;
        } else if (retained_live_bytes < self.live_settled_bytes) {
            controller.refundLiveCapacity(0, self.live_settled_epoch, self.live_settled_bytes - retained_live_bytes, wake);
            self.live_settled_bytes = retained_live_bytes;
        }
        controller.releaseSingle(backend_class, released);
        self.amounts = retained;
        self.amounts_by_backend[backendClassIndex(backend_class)] = retained;
        self.live_reserved_bytes = 0;
    }

    pub fn release(self: *AdmissionLease) void {
        const controller = self.controller orelse return;
        // Detach the complete caller handle before any arbitrary provider
        // callback. Reentrant release is now idempotent, and a context finalizer
        // cannot leave us writing into its already-destroyed lease storage.
        const owned = self.*;
        self.* = .{
            .controller = null,
            .amounts = .{},
            .amounts_by_backend = emptyAdmissionAmountsByBackend(),
            .retain_backend_class = null,
            .live_reserved_bytes = 0,
        };
        controller.refundLiveCapacity(owned.live_reserved_bytes, owned.live_settled_epoch, owned.live_settled_bytes, if (std.meta.eql(owned.amounts, AdmissionAmounts{})) .immediate else .with_policy_refund);
        if (owned.shared_external) |owner| {
            owner.releaseMember(owned.amounts);
            controller.releaseLocal(owned.amounts_by_backend, owned.amounts);
        } else controller.release(owned.amounts_by_backend, owned.amounts, owned.external_lease);
        if (owned.lifetime) |owner| owner.release(owner.context);
    }
};

/// Unmaterialized host headroom shared by a sequence of small allocations.
/// Policy accounting is separate: only actual allocations consume policy bytes.
pub const LiveReservation = struct {
    controller: *AdmissionController,
    remaining: usize,
    tracked: bool,

    pub const Residency = struct {
        controller: ?*AdmissionController = null,
        epoch: u64 = 0,
        bytes: usize = 0,

        pub fn release(self: *@This()) void {
            if (self.controller) |controller| controller.releaseSettledResidency(self.epoch, self.bytes);
            self.* = .{};
        }
    };

    /// Call only after physical allocation, without a fallible step between
    /// allocation and transfer. Remaining credit stays pending in this epoch.
    pub fn materialize(self: *@This(), bytes: usize) LiveReservation.Residency {
        std.debug.assert(bytes <= self.remaining);
        self.remaining -= bytes;
        if (!self.tracked) return .{};
        return .{ .controller = self.controller, .epoch = self.controller.settleLiveReservation(bytes, bytes, .immediate), .bytes = bytes };
    }

    pub fn release(self: *@This()) void {
        if (self.tracked) self.controller.releaseLiveReservation(self.remaining);
        self.remaining = 0;
    }
};

pub const AdmissionController = struct {
    /// Optional stable allocator for controller-owned shared-token metadata.
    /// Initialize before publication and keep immutable for this controller's
    /// complete lifetime. Raw controllers preserve requested allocation.
    metadata_allocator: ?std.mem.Allocator = null,
    mutex: std.atomic.Mutex = .unlocked,
    capacity_epoch: std.atomic.Value(u32) = .init(0),
    capacity_waiters: std.atomic.Value(u32) = .init(0),
    capacity_wait_list: std.DoublyLinkedList = .{},

    device_queue_head: ?*DeviceWaiter = null,
    device_queue_tail: ?*DeviceWaiter = null,
    device_queue_len: usize = 0,

    /// All callers spend the same OS sample. A pressure-limited epoch may
    /// take a fresh sample, carrying its entire outstanding pending balance.
    live_mutex: std.atomic.Mutex = .unlocked,
    live_capacity_bytes: usize = 0,
    live_pending_bytes: usize = 0,
    live_settled_bytes: usize = 0,
    live_epoch: u64 = 0,
    live_refresh_after_ns: ?u64 = null,
    live_sample_denied: bool = false,
    /// Suppress a warning storm while repeated requests are denied by the
    /// same live-memory pressure condition. A successful new epoch clears it.
    live_denial_reported: bool = false,
    /// Aggregate accounting is retained for observability and for the optional
    /// process-owner resource budget. Host memory is enforced against the
    /// shared physical domain, while workload/device policy is enforced against
    /// the matching backend bucket below.
    admitted: AdmissionAmounts = .{},
    bulk_scratch: [backend_class_count]usize = @splat(0),
    admitted_by_backend: [backend_class_count]AdmissionAmounts =
        emptyAdmissionAmountsByBackend(),
    shared_limits: SharedAdmissionLimits = .{},
    /// Optional hard envelope for the whole process/container. Unlike the
    /// inference-owned ledgers, the live check charges current container usage,
    /// including sibling processes and allocations outside inference.
    process_memory_limit_bytes: usize = 0,
    process_memory_limit_provenance: ProcessMemoryLimitProvenance = .automatic,
    resource_budget: ?AdmissionResourceBudget = null,
    // A zero-byte member may still own an opaque partitioned token. Keep its
    // producer installed until the final exactly-once release callback.
    shared_external_owners: usize = 0,
    local_resource_pins: usize = 0,

    /// A zero-byte lease still owns its external receipt. Track receipt
    /// lifetimes independently of bytes so capability replacement cannot route
    /// a pending release to a different budget, including across split owners.
    external_receipts: std.atomic.Value(usize) = .init(0),
    /// Opt-in fault injection for live server regression tests. Production
    /// callers leave this at zero, so normal admission behavior is unchanged.
    forced_run_denials_for_testing: std.atomic.Value(usize) = .init(0),
    /// Tests that exercise policy rather than host pressure replace the OS
    /// sample with a fixed one; production reads the live probe.
    live_memory_for_testing: if (builtin.is_test) ?SystemMemoryInfo else void = if (builtin.is_test) null else {},

    const CapacityWaiter = struct {
        link: std.DoublyLinkedList.Node = .{},
        io: std.Io,

        fn from(link: *std.DoublyLinkedList.Node) *@This() {
            return @fieldParentPtr("link", link);
        }

        fn sameDomain(self: *const @This(), io: std.Io) bool {
            return self.io.vtable == io.vtable and self.io.userdata == io.userdata;
        }
    };

    pub fn deinit(self: *AdmissionController) void {
        self.configureResourceBudget(null) catch
            @panic("admission controller deinitialized with active resource leases");
    }

    pub fn configureLiveMemoryForTesting(self: *AdmissionController, info: SystemMemoryInfo) void {
        comptime std.debug.assert(builtin.is_test);
        spinLockAdmission(&self.live_mutex);
        defer self.live_mutex.unlock();
        self.live_memory_for_testing = info;
        self.endLiveEpoch();
    }

    pub fn configureForcedRunDenialsForTesting(
        self: *AdmissionController,
        count: usize,
    ) void {
        self.forced_run_denials_for_testing.store(count, .release);
    }

    pub fn consumeForcedRunDenialForTesting(
        self: *AdmissionController,
    ) bool {
        var remaining = self.forced_run_denials_for_testing.load(.acquire);
        while (remaining > 0) {
            remaining = self.forced_run_denials_for_testing.cmpxchgWeak(
                remaining,
                remaining - 1,
                .acq_rel,
                .acquire,
            ) orelse return true;
        }
        return false;
    }

    pub fn configureSharedLimits(
        self: *AdmissionController,
        shared_limits: SharedAdmissionLimits,
    ) void {
        spinLockAdmission(&self.mutex);
        defer self.mutex.unlock();
        std.debug.assert(std.meta.eql(self.admitted, AdmissionAmounts{}));
        self.shared_limits = shared_limits;
    }

    /// Device discovery can happen after CPU/tokenizer leases already exist.
    /// Enabling/tightening a physical shared cap preserves all outstanding
    /// ownership and makes subsequent admission account for those leases.
    pub fn tightenUnifiedLimit(self: *AdmissionController, bytes: usize) void {
        if (bytes == 0) return;
        spinLockAdmission(&self.mutex);
        defer self.mutex.unlock();
        self.shared_limits.unified_limit_bytes = if (self.shared_limits.unified_limit_bytes == 0)
            bytes
        else
            @min(self.shared_limits.unified_limit_bytes, bytes);
    }

    pub fn tightenInvocationQuotas(self: *AdmissionController, limits: Limits) void {
        spinLockAdmission(&self.mutex);
        defer self.mutex.unlock();
        self.shared_limits.kv_limit_bytes = intersectAdmissionLimit(self.shared_limits.kv_limit_bytes, limits.kv_limit_bytes);
        self.shared_limits.scratch_limit_bytes = intersectAdmissionLimit(self.shared_limits.scratch_limit_bytes, limits.scratch_limit_bytes);
    }

    pub fn configureProcessMemoryLimit(
        self: *AdmissionController,
        limit_bytes: usize,
        provenance: ProcessMemoryLimitProvenance,
    ) void {
        spinLockAdmission(&self.mutex);
        defer self.mutex.unlock();
        std.debug.assert(std.meta.eql(self.admitted, AdmissionAmounts{}));
        spinLockAdmission(&self.live_mutex);
        defer self.live_mutex.unlock();
        if (self.process_memory_limit_bytes == limit_bytes and self.process_memory_limit_provenance == provenance) return;
        self.process_memory_limit_bytes = limit_bytes;
        self.process_memory_limit_provenance = provenance;
        if (self.live_pending_bytes == 0) {
            self.endLiveEpoch();
        } else {
            // A direct physical reservation can predate its policy lease. Its
            // pending bytes survive, but the old envelope must not fund another.
            self.live_capacity_bytes = 0;
            self.live_refresh_after_ns = 0;
        }
    }

    /// Re-sample the authoritative live-memory signal without acquiring a new
    /// logical reservation. Long-running mmap-backed inference can grow the
    /// cgroup working set through page faults after its last allocator-visible
    /// admission point; backends use this probe to shed clean pages before the
    /// kubelet's eviction threshold is reached.
    pub fn isLiveHostUnderPressure(self: *AdmissionController) bool {
        const info = currentSystemMemoryInfoForLimit(
            self.process_memory_limit_bytes,
            self.process_memory_limit_provenance,
        ) orelse return false;
        checkLiveHostMemoryWithInfo(info, 1) catch return true;
        return false;
    }

    /// A numerical lane may perform optional local ledger reservations only
    /// while this pin excludes installing a re-entrant external supplier.
    pub const LocalResourcePin = struct {
        controller: *AdmissionController,
        pub fn release(self: LocalResourcePin) void {
            spinLockAdmission(&self.controller.mutex);
            defer self.controller.mutex.unlock();
            std.debug.assert(self.controller.local_resource_pins > 0);
            self.controller.local_resource_pins -= 1;
        }
    };

    pub fn tryPinLocalResources(self: *AdmissionController) ?LocalResourcePin {
        if (!self.mutex.tryLock()) return null;
        defer self.mutex.unlock();
        if (self.resource_budget != null or self.local_resource_pins == std.math.maxInt(usize)) return null;
        self.local_resource_pins += 1;
        return .{ .controller = self };
    }

    pub fn configureResourceBudget(
        self: *AdmissionController,
        resource_budget: ?AdmissionResourceBudget,
    ) !void {
        if (resource_budget) |budget| {
            if (!budget.hasValidLifetimeHooks())
                return error.InvalidResourceBudgetLifetime;
            if (!budget.retainContext())
                return error.ResourceOwnerShuttingDown;
        }
        errdefer if (resource_budget) |budget| budget.releaseContext();
        spinLockAdmission(&self.mutex);
        if (!std.meta.eql(self.admitted, AdmissionAmounts{}) or self.shared_external_owners != 0 or self.local_resource_pins != 0 or self.external_receipts.load(.acquire) != 0) {
            self.mutex.unlock();
            return error.ResourceBudgetInUse;
        }
        const previous = self.resource_budget;
        self.resource_budget = resource_budget;
        self.mutex.unlock();
        if (previous) |budget| budget.releaseContext();
    }

    pub fn enqueueDeviceStart(self: *AdmissionController, waiter: *DeviceWaiter) !void {
        spinLockAdmission(&self.mutex);
        defer self.mutex.unlock();
        if (self.device_queue_len == 128) return error.ResourceTemporarilyUnavailable;
        self.pushDeviceWaiterLocked(waiter);
    }

    /// An admitted continuation holds memory. It can stop new refills when
    /// there is no waiter, but it must not wait behind work that needs it to
    /// release its existing reservation.
    pub fn tryProtectDeviceContinuation(self: *AdmissionController, waiter: *DeviceWaiter) bool {
        spinLockAdmission(&self.mutex);
        defer self.mutex.unlock();
        if (self.device_queue_head != null) return false;
        self.pushDeviceWaiterLocked(waiter);
        return true;
    }

    fn pushDeviceWaiterLocked(self: *AdmissionController, waiter: *DeviceWaiter) void {
        std.debug.assert(!waiter.queued and waiter.next == null);
        if (self.device_queue_tail) |tail| tail.next = waiter else self.device_queue_head = waiter;
        self.device_queue_tail = waiter;
        self.device_queue_len += 1;
        waiter.queued = true;
    }

    pub fn dequeueDeviceStart(self: *AdmissionController, waiter: *DeviceWaiter) void {
        spinLockAdmission(&self.mutex);
        if (!waiter.queued) {
            self.mutex.unlock();
            return;
        }
        var previous: ?*DeviceWaiter = null;
        var current = self.device_queue_head;
        while (current) |item| : (current = item.next) {
            if (item == waiter) break;
            previous = item;
        }
        std.debug.assert(current == waiter);
        const changed_head = previous == null;
        if (previous) |item| item.next = waiter.next else self.device_queue_head = waiter.next;
        if (self.device_queue_tail == waiter) self.device_queue_tail = previous;
        self.device_queue_len -= 1;
        waiter.* = .{};
        self.mutex.unlock();
        if (changed_head) self.signalCapacityChange();
    }

    pub fn queuedDeviceStarts(self: *AdmissionController) usize {
        spinLockAdmission(&self.mutex);
        defer self.mutex.unlock();
        return self.device_queue_len;
    }

    pub fn tryAcquire(
        self: *AdmissionController,
        backend_class: BackendClass,
        limits: Limits,
        amounts: AdmissionAmounts,
        check_live_memory: bool,
    ) !AdmissionLease {
        var ignored_pressure: ?AdmissionPressure = null;
        return self.tryAcquireWithPressure(
            backend_class,
            limits,
            amounts,
            check_live_memory,
            &ignored_pressure,
        );
    }

    pub fn tryAcquireWithPressure(
        self: *AdmissionController,
        backend_class: BackendClass,
        limits: Limits,
        amounts: AdmissionAmounts,
        check_live_memory: bool,
        pressure: *?AdmissionPressure,
    ) !AdmissionLease {
        return self.tryAcquireRequestsWithPressure(
            &.{.{
                .backend_class = backend_class,
                .limits = limits,
                .amounts = amounts,
            }},
            check_live_memory,
            pressure,
        );
    }

    /// Atomically acquire one or more CPU/GPU resource domains. Requests in the
    /// same domain are merged under the strictest non-zero limit, while requests
    /// in different domains retain separate limits plus invocation-wide quotas.
    /// Aggregate bytes continue
    /// to be reserved once against the process-owner resource budget.
    pub fn tryAcquireRequests(
        self: *AdmissionController,
        requests: []const AdmissionRequest,
        check_live_memory: bool,
    ) !AdmissionLease {
        var ignored_pressure: ?AdmissionPressure = null;
        return self.tryAcquireRequestsWithPressure(
            requests,
            check_live_memory,
            &ignored_pressure,
        );
    }

    pub fn inspectSingleRequest(self: *AdmissionController, request: AdmissionRequest) !SingleRequestFloor {
        const requests = [_]AdmissionRequest{request};
        const plan = try AdmissionPlan.init(&requests);
        const required = try plan.required.total();
        const shared = self.sharedLimitsSnapshot();
        var denial: ?AdmissionAmounts.LimitExceeded = null;
        plan.validate(self, &requests, shared, &denial) catch |err| {
            if (denial == null) return err;
        };
        return .{ .scratch_bytes = required.scratchTotalBytes(), .domain_scratch_limit_bytes = request.limits.scratch_limit_bytes, .shared_scratch_limit_bytes = shared.scratch_limit_bytes, .denial = denial };
    }

    /// Check an operation's entire owned working set without charging it again.
    /// No live-memory probe or occupancy check belongs in intrinsic feasibility.
    pub fn validateRequests(self: *AdmissionController, requests: []const AdmissionRequest) !void {
        var failure: ?AdmissionAmounts.LimitExceeded = null;
        return self.validateRequestPlan(requests, &failure) catch |err| {
            publishAdmissionFailure(requests, err, failure);
            return err;
        };
    }

    fn validateRequestPlan(self: *AdmissionController, requests: []const AdmissionRequest, failure: *?AdmissionAmounts.LimitExceeded) !void {
        const plan = try AdmissionPlan.init(requests);
        try plan.validate(self, requests, self.sharedLimitsSnapshot(), failure);
    }

    pub fn tryAcquireRequestsWithPressure(
        self: *AdmissionController,
        requests: []const AdmissionRequest,
        check_live_memory: bool,
        pressure: *?AdmissionPressure,
    ) !AdmissionLease {
        var failure: ?AdmissionAmounts.LimitExceeded = null;
        return self.acquireRequestPlan(requests, check_live_memory, pressure, &failure) catch |err| {
            publishAdmissionFailure(requests, err, failure);
            if (err == error.ResourceTemporarilyUnavailable) if (pressure.*) |cause| {
                for (requests) |request| {
                    if (request.failure) |sink| sink.recordContention(.{
                        .pressure = cause,
                        .requested = request.amounts,
                        .limits = request.limits,
                    });
                }
            };
            return err;
        };
    }

    fn acquireRequestPlan(
        self: *AdmissionController,
        requests: []const AdmissionRequest,
        check_live_memory: bool,
        pressure: *?AdmissionPressure,
        failure: *?AdmissionAmounts.LimitExceeded,
    ) !AdmissionLease {
        pressure.* = null;
        const plan = try AdmissionPlan.init(requests);
        try plan.validateDomains(self, requests, null, failure);
        // A mixed plan must honor the strictest caller. GLiNER can raise
        // its own automatic floor above an embedding session's whole
        // scratch allowance. Count peer embeddings against that allowance
        // while retaining the full physical charge for every workload.
        const isolate_bulk = for (requests) |request| {
            if (!request.isolate_from_bulk_scratch) break false;
        } else true;
        const amounts_by_backend = plan.amounts_by_backend;
        const limits_by_backend = plan.limits_by_backend;
        const active_backends = plan.active_backends;
        const amounts = plan.amounts;

        const request_host = amounts.hostTotalBytesChecked() catch return error.ResourceLimitExceeded;
        const request_backend = amounts.backendTotalBytesChecked() catch return error.ResourceLimitExceeded;
        const request_kv = amounts.kvTotalBytesChecked() catch return error.ResourceLimitExceeded;
        const request_scratch = amounts.scratchTotalBytesChecked() catch return error.ResourceLimitExceeded;
        const request_combined = std.math.add(usize, request_host, request_backend) catch
            return error.ResourceLimitExceeded;

        var external_budget: ?AdmissionResourceBudget = null;
        // Publish a provisional reservation while holding only the in-memory
        // accounting lock. The potentially blocking OS/cgroup probe runs after
        // unlock; concurrent requests see the provisional bytes and therefore
        // cannot all pass stable limits before memory.current catches up.
        {
            spinLockAdmission(&self.mutex);
            defer self.mutex.unlock();

            // Shared limits can tighten concurrently; inspect them only under
            // the accounting lock, before testing aggregate occupancy.
            try plan.validateShared(requests, self.shared_limits, failure);
            if (self.device_queue_head) |head| for (requests) |request| {
                if (request.backend_class != .gpu) continue;
                const allowed = switch (request.device_start) {
                    .ordinary => true,
                    .refill => false,
                    .ordered => |waiter| waiter == head,
                };
                if (!allowed) {
                    pressure.* = .device_queue;
                    return error.ResourceTemporarilyUnavailable;
                }
            };

            const next = addAdmissionAmounts(self.admitted, amounts) orelse
                return error.ResourceLimitExceeded;
            const next_global_host = next.hostTotalBytesChecked() catch
                return error.ResourceLimitExceeded;
            const next_global_backend = next.backendTotalBytesChecked() catch
                return error.ResourceLimitExceeded;
            _ = std.math.add(usize, next_global_host, next_global_backend) catch
                return error.ResourceLimitExceeded;
            const next_shared_kv = next.kvTotalBytesChecked() catch return error.ResourceLimitExceeded;
            const next_shared_scratch = next.scratchTotalBytesChecked() catch return error.ResourceLimitExceeded;
            try checkAdmissionLimitWithPressure(request_kv, next_shared_kv, self.shared_limits.kv_limit_bytes, .shared_kv, pressure);
            try checkAdmissionLimitWithPressure(request_scratch, next_shared_scratch, self.shared_limits.scratch_limit_bytes, .shared_scratch, pressure);

            // CPU work and CUDA staging/cache allocations consume the same host
            // RAM. Enforce that physical domain before backend-local policies so
            // provisional cross-backend reservations cannot race past it.
            try checkAdmissionLimitWithPressure(
                request_host,
                next_global_host,
                self.shared_limits.host_limit_bytes,
                .shared_host,
                pressure,
            );
            if (self.shared_limits.unified_limit_bytes != 0) {
                try checkAdmissionLimitWithPressure(
                    request_combined,
                    std.math.add(
                        usize,
                        next_global_host,
                        next_global_backend,
                    ) catch return error.ResourceLimitExceeded,
                    self.shared_limits.unified_limit_bytes,
                    .shared_unified,
                    pressure,
                );
            }

            var next_by_backend = self.admitted_by_backend;
            for (0..backend_class_count) |index| {
                if (!active_backends[index]) continue;
                const request = amounts_by_backend[index];
                const limits = limits_by_backend[index];
                const domain_next = addAdmissionAmounts(next_by_backend[index], request) orelse
                    return error.ResourceLimitExceeded;
                const domain_request_host = request.hostTotalBytesChecked() catch
                    return error.ResourceLimitExceeded;
                const domain_request_backend = request.backendTotalBytesChecked() catch
                    return error.ResourceLimitExceeded;
                const domain_request_combined = std.math.add(
                    usize,
                    domain_request_host,
                    domain_request_backend,
                ) catch return error.ResourceLimitExceeded;
                const domain_request_kv = request.kvTotalBytesChecked() catch
                    return error.ResourceLimitExceeded;
                const domain_request_scratch = request.scratchTotalBytesChecked() catch
                    return error.ResourceLimitExceeded;
                const next_host = domain_next.hostTotalBytesChecked() catch
                    return error.ResourceLimitExceeded;
                const next_backend = domain_next.backendTotalBytesChecked() catch
                    return error.ResourceLimitExceeded;
                const next_combined = std.math.add(usize, next_host, next_backend) catch
                    return error.ResourceLimitExceeded;
                const next_kv = domain_next.kvTotalBytesChecked() catch
                    return error.ResourceLimitExceeded;
                const next_scratch = domain_next.scratchTotalBytesChecked() catch
                    return error.ResourceLimitExceeded;

                const backend_class: BackendClass = @fromBackingInt(@intCast(index));
                try checkAdmissionLimitWithPressure(
                    domain_request_host,
                    next_host,
                    limits.host_limit_bytes,
                    .{ .domain_host = backend_class },
                    pressure,
                );
                try checkAdmissionLimitWithPressure(
                    domain_request_backend,
                    next_backend,
                    limits.backend_limit_bytes,
                    .{ .domain_backend = backend_class },
                    pressure,
                );
                try checkAdmissionLimitWithPressure(
                    domain_request_combined,
                    next_combined,
                    limits.combined_limit_bytes,
                    .{ .domain_combined = backend_class },
                    pressure,
                );
                try checkAdmissionLimitWithPressure(
                    domain_request_kv,
                    next_kv,
                    limits.kv_limit_bytes,
                    .{ .domain_kv = backend_class },
                    pressure,
                );
                try checkAdmissionLimitWithPressure(
                    domain_request_scratch,
                    if (isolate_bulk) next_scratch - self.bulk_scratch[index] else next_scratch,
                    limits.scratch_limit_bytes,
                    .{ .domain_scratch = backend_class },
                    pressure,
                );
                next_by_backend[index] = domain_next;
            }
            external_budget = self.resource_budget;
            if (external_budget != null) {
                if (self.external_receipts.load(.monotonic) == std.math.maxInt(usize)) return error.ResourceLimitExceeded;
                _ = self.external_receipts.fetchAdd(1, .release);
            }
            self.admitted = next;
            self.admitted_by_backend = next_by_backend;
        }

        var external_lease: ?usize = null;
        if (external_budget) |resource_budget| {
            const token = resource_budget.try_reserve(resource_budget.context, amounts) catch |err| {
                if (err == error.ResourceTemporarilyUnavailable)
                    pressure.* = .external_budget;
                _ = self.external_receipts.fetchSub(1, .acq_rel);
                self.releaseLocal(amounts_by_backend, amounts);
                return err;
            };
            if (token == 0) {
                _ = self.external_receipts.fetchSub(1, .acq_rel);
                self.releaseLocal(amounts_by_backend, amounts);
                return error.ResourceLimitExceeded;
            }
            external_lease = token;
        }

        var live_reserved_bytes: usize = 0;
        if (check_live_memory) {
            // Metal allocations consume unified system memory. CUDA allocations are
            // accounted against the backend budget and must not also be charged to
            // Linux MemAvailable, or a valid device-resident model is rejected merely
            // because its VRAM footprint exceeds free host RAM.
            const live_host_incremental = liveHostBytesBeyondResident(amounts, plan.resident_live_bytes) catch {
                self.release(amounts_by_backend, amounts, external_lease);
                return error.ResourceLimitExceeded;
            };
            live_reserved_bytes = self.tryReserveLiveCapacity(live_host_incremental) catch |err| {
                if (err == error.ResourceTemporarilyUnavailable)
                    pressure.* = .live_host;
                self.release(amounts_by_backend, amounts, external_lease);
                return err;
            };
        }
        var retain_backend_class: ?BackendClass = null;
        for (active_backends, 0..) |active, index| {
            if (!active) continue;
            if (retain_backend_class != null) {
                retain_backend_class = null;
                break;
            }
            retain_backend_class = @fromBackingInt(@intCast(index));
        }
        return .{
            .controller = self,
            .amounts = amounts,
            .amounts_by_backend = amounts_by_backend,
            .retain_backend_class = retain_backend_class,
            .external_lease = external_lease,
            .live_reserved_bytes = live_reserved_bytes,
        };
    }

    pub fn sharedLimitsSnapshot(self: *AdmissionController) SharedAdmissionLimits {
        spinLockAdmission(&self.mutex);
        defer self.mutex.unlock();
        return self.shared_limits;
    }

    pub fn snapshot(self: *AdmissionController) AdmissionAmounts {
        spinLockAdmission(&self.mutex);
        defer self.mutex.unlock();
        return self.admitted;
    }

    pub fn snapshotBackend(
        self: *AdmissionController,
        backend_class: BackendClass,
    ) AdmissionAmounts {
        spinLockAdmission(&self.mutex);
        defer self.mutex.unlock();
        return self.admitted_by_backend[backendClassIndex(backend_class)];
    }

    fn releaseSingle(
        self: *AdmissionController,
        backend_class: BackendClass,
        amounts: AdmissionAmounts,
    ) void {
        var amounts_by_backend = emptyAdmissionAmountsByBackend();
        amounts_by_backend[backendClassIndex(backend_class)] = amounts;
        self.releaseLocal(amounts_by_backend, amounts);
    }

    fn release(
        self: *AdmissionController,
        amounts_by_backend: [backend_class_count]AdmissionAmounts,
        amounts: AdmissionAmounts,
        external_lease: ?usize,
    ) void {
        if (external_lease) |token| self.releaseExternalLease(token);
        self.releaseLocal(amounts_by_backend, amounts);
    }

    fn releaseExternalLease(self: *AdmissionController, token: usize) void {
        // Keep local counters published until the external receipt is consumed.
        // They exclude reconfiguration/detachment of its capability context.
        const resource_budget = self.resource_budget orelse @panic("external admission lease lost its resource budget");
        resource_budget.release(resource_budget.context, token);
        const previous = self.external_receipts.fetchSub(1, .acq_rel);
        std.debug.assert(previous != 0);
    }

    fn retainExternalLease(
        self: *AdmissionController,
        external_lease: ?usize,
        retained: AdmissionAmounts,
    ) AdmissionResourceError!void {
        const token = external_lease orelse return;
        const resource_budget = self.resource_budget orelse
            return error.ResourceLimitExceeded;
        try resource_budget.retain(resource_budget.context, token, retained);
    }

    /// Observe before attempting admission. A refund between the attempt and
    /// the wait leaves a different epoch, so the waiter will not sleep on it.
    pub fn capacityEpoch(self: *const AdmissionController) u32 {
        return self.capacity_epoch.load(.seq_cst);
    }

    /// A known refill cannot fit its own bytes even before adding any shared
    /// peaks. Return an epoch from the same snapshot so a racing refund wakes
    /// the waiter. Fairness and permanent-limit decisions require a real attempt.
    pub fn blockedUnifiedRefillEpoch(self: *AdmissionController, requested: usize) ?u32 {
        spinLockAdmission(&self.mutex);
        defer self.mutex.unlock();
        const limit = self.shared_limits.unified_limit_bytes;
        if (self.device_queue_head != null or requested == 0 or requested > limit) return null;
        const held = self.admitted.hostTotalBytes() +| self.admitted.backendTotalBytes();
        return if (held > limit - requested) self.capacityEpoch() else null;
    }

    /// A live denial remains actionable until a pending refund or the next
    /// permitted OS probe. Check the sample and the wait epoch together so
    /// the caller can skip the ordinary local rollback notification.
    pub fn blockedLiveRefillEpoch(self: *AdmissionController, bytes: usize) ?u32 {
        spinLockAdmission(&self.live_mutex);
        defer self.live_mutex.unlock();
        return self.blockedLiveRefillEpochAt(bytes, platform.time.monotonicNs());
    }

    fn blockedLiveRefillEpochAt(self: *const AdmissionController, bytes: usize, now: u64) ?u32 {
        if (bytes <= self.spendableLiveBytes()) return null;
        const next = self.live_refresh_after_ns orelse return null;
        return if (now < next) self.capacityEpoch() else null;
    }

    pub fn waitForCapacityChange(
        self: *AdmissionController,
        io: std.Io,
        observed: u32,
        max_wait_ns: u64,
    ) std.Io.Cancelable!void {
        if (self.capacityEpoch() != observed or max_wait_ns == 0) return;
        var waiter = CapacityWaiter{ .io = io };
        spinLockAdmission(&self.mutex);
        // Keep each I/O domain contiguous so one wake broadcasts to its waiters.
        var next = self.capacity_wait_list.first;
        while (next) |node| : (next = node.next) {
            if (CapacityWaiter.from(node).sameDomain(io)) break;
        }
        if (next) |node| self.capacity_wait_list.insertBefore(node, &waiter.link) else self.capacity_wait_list.prepend(&waiter.link);
        _ = self.capacity_waiters.fetchAdd(1, .seq_cst);
        self.mutex.unlock();
        defer {
            spinLockAdmission(&self.mutex);
            self.capacity_wait_list.remove(&waiter.link);
            _ = self.capacity_waiters.fetchSub(1, .seq_cst);
            self.mutex.unlock();
        }
        if (self.capacityEpoch() != observed) return;
        try io.futexWaitTimeout(u32, &self.capacity_epoch.raw, observed, .{
            .duration = .{ .raw = .fromNanoseconds(@intCast(max_wait_ns)), .clock = .awake },
        });
    }

    fn releaseLocal(
        self: *AdmissionController,
        amounts_by_backend: [backend_class_count]AdmissionAmounts,
        amounts: AdmissionAmounts,
    ) void {
        spinLockAdmission(&self.mutex);
        subtractAdmissionAmountsInPlace(&self.admitted, amounts);
        for (0..backend_class_count) |index|
            subtractAdmissionAmountsInPlace(
                &self.admitted_by_backend[index],
                amounts_by_backend[index],
            );
        self.mutex.unlock();
        if (!std.meta.eql(amounts, AdmissionAmounts{})) self.signalCapacityChange();
    }

    fn signalCapacityChange(self: *AdmissionController) void {
        _ = self.capacity_epoch.fetchAdd(1, .seq_cst);
        if (self.capacity_waiters.load(.seq_cst) == 0) return;
        spinLockAdmission(&self.mutex);
        defer self.mutex.unlock();
        const last = CapacityWaiter.from(self.capacity_wait_list.last orelse return);
        var next = self.capacity_wait_list.first;
        while (next) |node| {
            const waiter = CapacityWaiter.from(node);
            waiter.io.futexWake(u32, &self.capacity_epoch.raw, std.math.maxInt(u32));
            // A server normally has one I/O domain, regardless of queue depth.
            if (last.sameDomain(waiter.io)) break;
            next = node.next;
            while (next) |n| : (next = n.next) {
                if (!CapacityWaiter.from(n).sameDomain(waiter.io)) break;
            }
        }
    }

    /// Reserve physical capacity once, then materialize it in bounded pieces.
    pub fn reserveLiveCapacity(self: *AdmissionController, bytes: usize) !LiveReservation {
        return .{ .controller = self, .remaining = bytes, .tracked = try self.tryReserveLiveCapacity(bytes) != 0 };
    }

    fn tryReserveLiveCapacity(
        self: *AdmissionController,
        incremental_bytes: usize,
    ) !usize {
        if (incremental_bytes == 0) return 0;
        spinLockAdmission(&self.live_mutex);
        defer self.live_mutex.unlock();

        var info: ?SystemMemoryInfo = null;
        const epoch = self.live_epoch;
        const reserved = self.tryReserveLiveCapacityLocked(incremental_bytes, LiveProbe{}, &info) catch |err| {
            if (err == error.ResourceTemporarilyUnavailable and !self.live_denial_reported) {
                if (info) |memory_info| {
                    const available = memory_info.available_bytes orelse 0;
                    const reserve = liveHostAdmissionReserve(memory_info);
                    const process_memory = platform.process_memory.pressureSnapshot();
                    std.log.warn(
                        "inference live-memory admission denied requested_bytes={d} pending_bytes={d} available_bytes={d} reserve_bytes={d} capacity_bytes={d} basis={s} policy={s} process_rss_bytes={d} process_anonymous_bytes={d} process_private_dirty_bytes={d}",
                        .{
                            incremental_bytes,
                            self.live_pending_bytes,
                            available,
                            reserve,
                            available -| reserve,
                            @tagName(memory_info.availability_basis),
                            @tagName(memory_info.live_admission_policy),
                            process_memory.resident_bytes,
                            process_memory.anonymous_bytes,
                            process_memory.private_dirty_bytes,
                        },
                    );
                } else {
                    std.log.warn(
                        "inference live-memory admission denied requested_bytes={d} pending_bytes={d} capacity_bytes={d} basis=shared_epoch",
                        .{ incremental_bytes, self.live_pending_bytes, self.pendingCapacity() },
                    );
                }
                self.live_denial_reported = true;
            }
            return err;
        };
        if (epoch != self.live_epoch) self.live_denial_reported = false;
        return reserved;
    }

    const live_refresh_interval_ns = 250 * std.time.ns_per_ms;
    const LiveProbe = struct {
        fn now(_: @This()) u64 {
            return platform.time.monotonicNs();
        }

        fn read(_: @This(), controller: *const AdmissionController) ?SystemMemoryInfo {
            if (comptime builtin.is_test) if (controller.live_memory_for_testing) |info| return info;
            return currentSystemMemoryInfoForLimit(controller.process_memory_limit_bytes, controller.process_memory_limit_provenance);
        }
    };

    const TestLiveProbe = struct {
        at: u64,
        info: ?SystemMemoryInfo,
        reads: usize = 0,

        fn now(self: *const @This()) u64 {
            return self.at;
        }

        fn read(self: *@This(), _: *const AdmissionController) ?SystemMemoryInfo {
            self.reads += 1;
            return self.info;
        }
    };

    fn tryReserveLiveCapacityWithInfo(
        self: *AdmissionController,
        incremental_bytes: usize,
        info: SystemMemoryInfo,
    ) !usize {
        if (incremental_bytes == 0) return 0;
        spinLockAdmission(&self.live_mutex);
        defer self.live_mutex.unlock();
        // Older deterministic fixtures hold a fixed sample through settlement.
        var probe = TestLiveProbe{ .at = std.math.maxInt(u64) - live_refresh_interval_ns, .info = info };
        var observed: ?SystemMemoryInfo = null;
        return self.tryReserveLiveCapacityLocked(incremental_bytes, &probe, &observed);
    }

    fn pendingCapacity(self: *const AdmissionController) usize {
        return self.live_capacity_bytes -| self.live_settled_bytes;
    }

    fn spendableLiveBytes(self: *const AdmissionController) usize {
        return self.pendingCapacity() -| self.live_pending_bytes;
    }

    fn tryReserveLiveCapacityLocked(self: *AdmissionController, bytes: usize, probe: anytype, observed: *?SystemMemoryInfo) !usize {
        std.debug.assert(bytes > 0);
        if (self.live_pending_bytes != 0 and bytes <= self.spendableLiveBytes()) {
            self.live_pending_bytes += bytes;
            return bytes;
        }
        const now = probe.now();
        const had_sample = self.live_refresh_after_ns != null;
        if (self.live_refresh_after_ns) |next| {
            if (now < next) {
                // A cold denial keeps its sampled limit for the cooldown too.
                // A smaller request may still fit that same unused balance.
                if (self.live_pending_bytes == 0 and bytes <= self.pendingCapacity()) {
                    self.live_pending_bytes = bytes;
                    return bytes;
                }
                self.live_sample_denied = true;
                return error.ResourceTemporarilyUnavailable;
            }
        } else if (self.live_pending_bytes != 0) return error.ResourceTemporarilyUnavailable;

        self.live_refresh_after_ns = now +| live_refresh_interval_ns;
        observed.* = probe.read(self);
        const available = if (observed.*) |info| info.available_bytes else null;
        if (available == null) {
            // Keep an existing sample authoritative when the OS probe fails.
            if (had_sample) {
                self.live_sample_denied = true;
                return error.ResourceTemporarilyUnavailable;
            }
            self.live_refresh_after_ns = null;
            return 0;
        }
        self.live_epoch = std.math.add(u64, self.live_epoch, 1) catch return error.ResourceTemporarilyUnavailable;
        self.live_capacity_bytes = available.? -| liveHostAdmissionReserve(observed.*.?);
        // Materialized memory is reflected in the new OS sample. Its old
        // release receipts cannot refund it again. All pending bytes still
        // count, even if some have already been touched by their owners.
        self.live_settled_bytes = 0;
        self.live_sample_denied = bytes > self.spendableLiveBytes();
        if (self.live_sample_denied) return error.ResourceTemporarilyUnavailable;
        self.live_pending_bytes += bytes;
        return bytes;
    }

    fn endLiveEpoch(self: *AdmissionController) void {
        self.live_capacity_bytes = 0;
        self.live_settled_bytes = 0;
        self.live_refresh_after_ns = null;
        self.live_sample_denied = false;
    }

    const LiveWake = enum { immediate, with_policy_refund };

    /// Construction/import peaks are no longer pending once the session is
    /// live. Preserve the capacity consumed by resident physical memory until
    /// the next sample of actual kernel headroom.
    fn settleLiveReservation(
        self: *AdmissionController,
        reserved_bytes: usize,
        retained_bytes: usize,
        wake: LiveWake,
    ) u64 {
        if (reserved_bytes == 0) return 0;
        std.debug.assert(retained_bytes <= reserved_bytes);
        spinLockAdmission(&self.live_mutex);
        const previous = self.spendableLiveBytes();
        std.debug.assert(reserved_bytes <= self.live_pending_bytes);
        self.live_pending_bytes -= reserved_bytes;
        self.live_settled_bytes += retained_bytes;
        const epoch = self.live_epoch;
        self.unlockAfterLiveRefund(previous, wake);
        return epoch;
    }

    fn releaseSettledResidency(self: *AdmissionController, epoch: u64, bytes: usize) void {
        self.refundLiveCapacity(0, epoch, bytes, .immediate);
    }

    fn releaseLiveReservation(self: *AdmissionController, bytes: usize) void {
        self.refundLiveCapacity(bytes, 0, 0, .immediate);
    }

    fn refundLiveCapacity(self: *AdmissionController, pending: usize, epoch: u64, settled: usize, wake: LiveWake) void {
        if (pending == 0 and settled == 0) return;
        spinLockAdmission(&self.live_mutex);
        const current = if (self.live_epoch == epoch and
            (self.live_pending_bytes != 0 or self.live_sample_denied)) settled else 0;
        if (pending == 0 and current == 0) {
            self.live_mutex.unlock();
            return;
        }
        const previous = self.spendableLiveBytes();
        std.debug.assert(pending <= self.live_pending_bytes and current <= self.live_settled_bytes);
        self.live_pending_bytes -= pending;
        self.live_settled_bytes -= current;
        self.unlockAfterLiveRefund(previous, wake);
    }

    fn unlockAfterLiveRefund(self: *AdmissionController, previous: usize, wake: LiveWake) void {
        // A compound denial can roll back its own final pending prefix. Keep
        // the sample so the full request cannot repeatedly spend and return
        // that prefix before another peer releases bytes or the OS is sampled.
        const drained = self.live_pending_bytes == 0 and !self.live_sample_denied;
        if (drained) self.endLiveEpoch();
        const notify = wake == .immediate and (drained or self.spendableLiveBytes() > previous);
        self.live_mutex.unlock();
        if (notify) self.signalCapacityChange();
    }
};

fn spinLockAdmission(mutex: *std.atomic.Mutex) void {
    platform.sync.lockYielding(mutex);
}

fn addAdmissionAmounts(a: AdmissionAmounts, b: AdmissionAmounts) ?AdmissionAmounts {
    return .{
        .host_weight_bytes = std.math.add(usize, a.host_weight_bytes, b.host_weight_bytes) catch return null,
        .backend_weight_bytes = std.math.add(usize, a.backend_weight_bytes, b.backend_weight_bytes) catch return null,
        .host_kv_bytes = std.math.add(usize, a.host_kv_bytes, b.host_kv_bytes) catch return null,
        .backend_kv_bytes = std.math.add(usize, a.backend_kv_bytes, b.backend_kv_bytes) catch return null,
        .host_scratch_bytes = std.math.add(usize, a.host_scratch_bytes, b.host_scratch_bytes) catch return null,
        .backend_scratch_bytes = std.math.add(usize, a.backend_scratch_bytes, b.backend_scratch_bytes) catch return null,
    };
}

fn intersectAdmissionLimit(a: usize, b: usize) usize {
    if (a == 0) return b;
    if (b == 0) return a;
    return @min(a, b);
}

pub fn intersectAdmissionLimits(a: Limits, b: Limits) Limits {
    return .{
        .host_limit_bytes = intersectAdmissionLimit(a.host_limit_bytes, b.host_limit_bytes),
        .backend_limit_bytes = intersectAdmissionLimit(a.backend_limit_bytes, b.backend_limit_bytes),
        .combined_limit_bytes = intersectAdmissionLimit(a.combined_limit_bytes, b.combined_limit_bytes),
        .kv_limit_bytes = intersectAdmissionLimit(a.kv_limit_bytes, b.kv_limit_bytes),
        .scratch_limit_bytes = intersectAdmissionLimit(a.scratch_limit_bytes, b.scratch_limit_bytes),
    };
}

fn subtractAdmissionAmountsInPlace(
    total: *AdmissionAmounts,
    amounts: AdmissionAmounts,
) void {
    total.host_weight_bytes -|= amounts.host_weight_bytes;
    total.backend_weight_bytes -|= amounts.backend_weight_bytes;
    total.host_kv_bytes -|= amounts.host_kv_bytes;
    total.backend_kv_bytes -|= amounts.backend_kv_bytes;
    total.host_scratch_bytes -|= amounts.host_scratch_bytes;
    total.backend_scratch_bytes -|= amounts.backend_scratch_bytes;
}

fn subtractAdmissionAmounts(
    total: AdmissionAmounts,
    retained: AdmissionAmounts,
) ?AdmissionAmounts {
    if (retained.host_weight_bytes > total.host_weight_bytes or
        retained.backend_weight_bytes > total.backend_weight_bytes or
        retained.host_kv_bytes > total.host_kv_bytes or
        retained.backend_kv_bytes > total.backend_kv_bytes or
        retained.host_scratch_bytes > total.host_scratch_bytes or
        retained.backend_scratch_bytes > total.backend_scratch_bytes)
    {
        return null;
    }
    return .{
        .host_weight_bytes = total.host_weight_bytes - retained.host_weight_bytes,
        .backend_weight_bytes = total.backend_weight_bytes - retained.backend_weight_bytes,
        .host_kv_bytes = total.host_kv_bytes - retained.host_kv_bytes,
        .backend_kv_bytes = total.backend_kv_bytes - retained.backend_kv_bytes,
        .host_scratch_bytes = total.host_scratch_bytes - retained.host_scratch_bytes,
        .backend_scratch_bytes = total.backend_scratch_bytes - retained.backend_scratch_bytes,
    };
}

fn addSaturating(a: usize, b: usize) usize {
    return std.math.add(usize, a, b) catch std.math.maxInt(usize);
}

fn checkAdmissionLimit(request: usize, next: usize, limit: usize) !void {
    if (limit == 0 or next <= limit) return;
    if (request > limit) return error.ResourceLimitExceeded;
    return error.ResourceTemporarilyUnavailable;
}

fn checkAdmissionLimitWithPressure(
    request: usize,
    next: usize,
    limit: usize,
    rejected_pressure: AdmissionPressure,
    pressure: *?AdmissionPressure,
) !void {
    checkAdmissionLimit(request, next, limit) catch |err| {
        if (err == error.ResourceTemporarilyUnavailable)
            pressure.* = rejected_pressure;
        return err;
    };
}

pub fn liveHostBytes(amounts: AdmissionAmounts) !usize {
    const host = try amounts.hostTotalBytesChecked();
    if (builtin.os.tag != .macos) return host;
    return std.math.add(
        usize,
        host,
        try amounts.backendTotalBytesChecked(),
    );
}

/// The live bytes an admission still has to take from the host: backend bytes
/// the process already holds are in the availability sample, not ahead of it.
fn liveHostBytesBeyondResident(amounts: AdmissionAmounts, resident_backend_bytes: usize) !usize {
    const host = try amounts.hostTotalBytesChecked();
    if (builtin.os.tag != .macos) return host;
    return std.math.add(
        usize,
        host,
        (try amounts.backendTotalBytesChecked()) -| resident_backend_bytes,
    );
}

/// Preserve the release default on large hosts while guaranteeing that a
/// container or smaller machine can use at least half of its effective memory.
/// A fixed multi-GiB floor cannot be applied after cgroup constraints: when the
/// effective total is below that floor, every positive admission is impossible.
fn liveHostMemoryHeadroom(total_bytes: usize) usize {
    const preferred = clampBytes(@max(total_bytes / 4, gib(6)), gib(4), gib(24));
    return @min(preferred, total_bytes / 2);
}

/// macOS pressure availability and the raw-page fallback both need a bounded
/// small-load grace window below the stable node headroom. Keeping the window
/// proportional to the machine while capped prevents a large model from
/// consuming most of the remaining reclaimable capacity merely because the
/// system-wide residency limit has room.
fn macosLiveAdmissionGrace(total_bytes: usize) usize {
    return clampBytes(total_bytes / 32, mib(256), gib(2));
}

/// Determine how much of the current availability sample must remain unused.
///
/// Linux MemAvailable is an allocation-availability estimate. With automatic
/// host/cgroup sizing, preserve half of current availability, with a 512 MiB
/// emergency floor and the stable node headroom as a ceiling. An explicit
/// process envelope already charges the complete cgroup/process usage and
/// expresses the operator's process headroom; inside that envelope preserve a
/// fixed 512 MiB emergency reserve rather than dynamically reserving the
/// bounded remainder a second time. macOS supplies a system pressure
/// percentage, with raw Mach page queues as a conservative fallback, and uses
/// a smaller bounded grace window because its availability sample omits some
/// reclaimable memory. When the macOS sample carries this process's footprint,
/// the node headroom is the share of memory kept for the system and other
/// processes: what they already occupy counts toward it, and the sample keeps
/// back only its unused part (at least the grace window). Without the
/// footprint every sample keeps the full node headroom back, which on a
/// 36 GiB Mac refused a 21 GB load with 24 to 30 GB available.
fn liveHostAdmissionReserve(info: SystemMemoryInfo) usize {
    const available = info.available_bytes orelse return 0;
    if (info.live_admission_policy == .explicit_process_envelope)
        return @min(available, mib(512));
    const node_headroom = liveHostMemoryHeadroom(info.total_bytes);
    return switch (info.availability_basis) {
        .mem_available => @min(
            node_headroom,
            @min(available, @max(mib(512), available / 2)),
        ),
        .macos_memory_pressure, .macos_reclaimable_pages => blk: {
            const kept = if (info.process_footprint_bytes) |own| kept: {
                const others = info.total_bytes -| available -| own;
                break :kept @max(node_headroom -| others, macosLiveAdmissionGrace(info.total_bytes));
            } else node_headroom;
            const normal_capacity = available -| kept;
            const emergency_reserve = @min(
                available,
                @max(mib(512), available / 4),
            );
            const grace_capacity = @min(
                macosLiveAdmissionGrace(info.total_bytes),
                available -| emergency_reserve,
            );
            const capacity = @max(normal_capacity, grace_capacity);
            break :blk available -| capacity;
        },
    };
}

/// The bytes one more live admission may take from this availability sample:
/// what `checkLiveHostMemoryWithInfo` admits, for callers that choose between
/// envelopes before they ask. Null when the host reports no availability.
pub fn liveHostAdmissionCapacity(info: SystemMemoryInfo) ?usize {
    const available = info.available_bytes orelse return null;
    return available -| liveHostAdmissionReserve(info);
}

fn checkLiveHostMemoryWithInfo(info: SystemMemoryInfo, incremental_bytes: usize) !void {
    const available = info.available_bytes orelse return;
    const reserve = liveHostAdmissionReserve(info);
    const required = std.math.add(usize, incremental_bytes, reserve) catch
        return error.ResourceLimitExceeded;
    if (available < required) return error.ResourceTemporarilyUnavailable;
}

pub fn defaultLimitsForBackend(backend: BackendClass) Limits {
    return defaultLimitsForBackendWithProcessLimit(backend, 0);
}

/// Automatic workload scratch caps must accommodate the admitted model's
/// execution envelope. Physical host/backend/combined limits remain unchanged;
/// an explicit operator scratch cap remains authoritative.
pub fn withAutomaticScratchFloor(limits: Limits, explicit_scratch_limit: usize, host_scratch: usize, backend_scratch: usize) !Limits {
    var result = limits;
    if (explicit_scratch_limit == 0) {
        const required = std.math.add(usize, host_scratch, backend_scratch) catch return error.MemoryBudgetExceeded;
        result.scratch_limit_bytes = @max(result.scratch_limit_bytes, required);
    }
    return result;
}

test "live admission capacity is exactly what the live check admits" {
    // A 36 GiB Mac at 69 and 70 percent of memory free: the node headroom
    // leaves just under and just over a 16 GiB envelope.
    const total: usize = 38_654_705_664;
    const tight: SystemMemoryInfo = .{ .total_bytes = total, .available_bytes = 26_671_746_908, .availability_basis = .macos_memory_pressure };
    const roomy: SystemMemoryInfo = .{ .total_bytes = total, .available_bytes = total / 100 * 70, .availability_basis = .macos_memory_pressure };
    try std.testing.expectEqual(@as(usize, 17_008_070_492), liveHostAdmissionCapacity(tight).?);
    try std.testing.expectError(error.ResourceTemporarilyUnavailable, checkLiveHostMemoryWithInfo(tight, gib(16)));
    try checkLiveHostMemoryWithInfo(tight, liveHostAdmissionCapacity(tight).?);
    try std.testing.expect(liveHostAdmissionCapacity(roomy).? >= gib(16));
    try checkLiveHostMemoryWithInfo(roomy, gib(16));
    try std.testing.expect(liveHostAdmissionCapacity(.{ .total_bytes = total }) == null);
}

test "model scratch floors preserve explicit caps and physical memory envelopes" {
    const limits: Limits = .{ .host_limit_bytes = 8192, .backend_limit_bytes = 8192, .combined_limit_bytes = 12288, .scratch_limit_bytes = 1024 };
    const automatic = try withAutomaticScratchFloor(limits, 0, 512, 4096);
    try std.testing.expectEqual(@as(usize, 4608), automatic.scratch_limit_bytes);
    try std.testing.expectEqual(limits.host_limit_bytes, automatic.host_limit_bytes);
    try std.testing.expectEqual(limits.backend_limit_bytes, automatic.backend_limit_bytes);
    try std.testing.expectEqual(limits.combined_limit_bytes, automatic.combined_limit_bytes);
    try std.testing.expectEqual(limits, try withAutomaticScratchFloor(limits, 1024, 512, 4096));
    var budget = RunBudget.init(try withAutomaticScratchFloor(limits, 0, 16384, 0));
    try std.testing.expectError(error.MemoryBudgetExceeded, budget.reserveEstimate(.{ .prompt_tokens = 0, .retained_tokens = 0, .kv_bytes = 0, .kv_tier = .host, .scratch_bytes = 16384, .scratch_tier = .host }));
}

pub fn defaultLimitsForBackendWithProcessLimit(
    backend: BackendClass,
    process_memory_limit_bytes: usize,
) Limits {
    if (stableSystemMemoryInfoForLimit(process_memory_limit_bytes)) |info| {
        // Admission policy is stable for the lifetime of a machine configuration.
        // Current pressure is checked separately immediately before allocation.
        return deriveLimitsForBackend(backend, .{
            .total_bytes = info.total_bytes,
            .available_bytes = info.total_bytes,
        });
    }
    return staticLimitsForBackend(backend);
}

/// Discrete device capacity is not host RAM. Keep a finite driver/context
/// reserve and leave host page cache/staging inside the process envelope.
pub fn limitsForDiscreteDevice(host: Limits, device_bytes: usize, process_limit: usize) Limits {
    if (device_bytes == 0) return host;
    return discreteDeviceLimitsForCapacity(defaultSharedAdmissionLimitsWithProcessLimit(process_limit).host_limit_bytes, device_bytes);
}

fn discreteDeviceLimitsForCapacity(physical_host: usize, device_bytes: usize) Limits {
    const reserve = @min(@max(device_bytes / 10, mib(512)), device_bytes / 2);
    const device_limit = device_bytes -| @min(reserve, device_bytes);
    return .{
        .host_limit_bytes = physical_host,
        .backend_limit_bytes = device_limit,
        .combined_limit_bytes = physical_host +| device_limit,
        .kv_limit_bytes = @min(gib(3), device_limit / 4),
        .scratch_limit_bytes = @min(gib(2), device_limit / 8),
    };
}

/// Model tuning floors and operator overrides cannot create physical memory.
/// Apply this after either kind of workload-policy adjustment.
pub fn clampDiscreteDeviceLimits(limits: Limits, device_bytes: usize, process_limit: usize) Limits {
    if (device_bytes == 0) return limits;
    return clampDiscreteDeviceLimitsForCapacity(limits, limitsForDiscreteDevice(limits, device_bytes, process_limit));
}

fn clampDiscreteDeviceLimitsForCapacity(limits: Limits, physical: Limits) Limits {
    var out = limits;
    out.host_limit_bytes = intersectAdmissionLimit(out.host_limit_bytes, physical.host_limit_bytes);
    out.backend_limit_bytes = intersectAdmissionLimit(out.backend_limit_bytes, physical.backend_limit_bytes);
    out.combined_limit_bytes = intersectAdmissionLimit(out.combined_limit_bytes, out.host_limit_bytes +| out.backend_limit_bytes);
    // KV and scratch account for both host and device allocations. Physical
    // residency is bounded independently above; a small VRAM policy must not
    // turn an admitted host staging buffer into a permanent size failure.
    out.kv_limit_bytes = intersectAdmissionLimit(out.kv_limit_bytes, out.combined_limit_bytes);
    out.scratch_limit_bytes = intersectAdmissionLimit(out.scratch_limit_bytes, out.combined_limit_bytes);
    return out;
}

/// Keep operator provenance distinct from a nonzero automatically derived
/// process limit. Explicit envelopes already express operator headroom; bound
/// them by the real host/cgroup capacity and one finite emergency reserve.
pub fn clampDiscreteDeviceLimitsWithProcessPolicy(limits: Limits, device_bytes: usize, process_limit: usize, provenance: ProcessMemoryLimitProvenance) Limits {
    if (provenance != .explicit) return clampDiscreteDeviceLimits(limits, device_bytes, process_limit);
    if (device_bytes == 0) return limits;
    const physical = discreteDeviceLimitsForCapacity(defaultSharedAdmissionLimitsWithProcessPolicy(process_limit, provenance).host_limit_bytes, device_bytes);
    return clampDiscreteDeviceLimitsForCapacity(limits, physical);
}

/// Integrated CUDA and unified-memory accelerators share one physical pool.
pub fn clampUnifiedDeviceLimits(limits: Limits, shared_bytes: usize) Limits {
    var out = limits;
    out.host_limit_bytes = intersectAdmissionLimit(out.host_limit_bytes, shared_bytes);
    out.backend_limit_bytes = intersectAdmissionLimit(out.backend_limit_bytes, shared_bytes);
    out.combined_limit_bytes = intersectAdmissionLimit(out.combined_limit_bytes, shared_bytes);
    out.kv_limit_bytes = intersectAdmissionLimit(out.kv_limit_bytes, out.combined_limit_bytes);
    out.scratch_limit_bytes = intersectAdmissionLimit(out.scratch_limit_bytes, out.combined_limit_bytes);
    return out;
}

/// On an integrated device (a GB10) the KV planes of a long context share the
/// one pool with the weights, as on Apple silicon: the derived KV cap follows
/// the pool, a quarter of the combined limit, and never loosens past it.
/// Transient request state follows the same rule as Metal's scratch cap: a
/// category cap of a quarter of the pool, not a reservation; the combined
/// ledger and the live checks still bound the sum. Operator overrides apply
/// after this and stay final.
pub fn unifiedPoolLimits(limits: Limits) Limits {
    var out = limits;
    out.kv_limit_bytes = @min(@max(out.kv_limit_bytes, out.combined_limit_bytes / 4), out.combined_limit_bytes);
    out.scratch_limit_bytes = @min(@max(out.scratch_limit_bytes, out.combined_limit_bytes / 4), out.combined_limit_bytes);
    return out;
}

test "the KV cap of an integrated CUDA device follows the pool" {
    // A GB10: 128 GB of one pool, about 98 GiB admitted after headroom.
    const discrete = discreteDeviceLimitsForCapacity(gib(98), gib(121));
    try std.testing.expectEqual(gib(3), discrete.kv_limit_bytes);
    const unified = unifiedPoolLimits(clampUnifiedDeviceLimits(discrete, gib(98)));
    try std.testing.expectEqual(gib(98) / 4, unified.kv_limit_bytes);
    // Inkling 2 Mini's planes at 132,632 prompt tokens (4,525,293,568 bytes)
    // fit where the 3 GiB ceiling refused them.
    try std.testing.expect(4_525_293_568 < unified.kv_limit_bytes);
    // A small pool keeps the larger derived cap and never exceeds the pool.
    const small = unifiedPoolLimits(.{ .combined_limit_bytes = gib(2), .kv_limit_bytes = mib(768) });
    try std.testing.expectEqual(mib(768), small.kv_limit_bytes);
    const tiny = unifiedPoolLimits(.{ .combined_limit_bytes = mib(512), .kv_limit_bytes = gib(3) });
    try std.testing.expectEqual(mib(512), tiny.kv_limit_bytes);
}

test "the scratch cap of an integrated CUDA device follows the pool" {
    const discrete = discreteDeviceLimitsForCapacity(gib(98), gib(121));
    try std.testing.expectEqual(gib(2), discrete.scratch_limit_bytes);
    const unified = unifiedPoolLimits(clampUnifiedDeviceLimits(discrete, gib(98)));
    try std.testing.expectEqual(gib(98) / 4, unified.scratch_limit_bytes);
    // DiffusionGemma's resident request at 3,480 prompt tokens asked for
    // 5.9 GB of scratch against the 2 GiB discrete ceiling.
    try std.testing.expect(@as(usize, 5_900_000_000) < unified.scratch_limit_bytes);
    const small = unifiedPoolLimits(.{ .combined_limit_bytes = gib(2), .scratch_limit_bytes = mib(768) });
    try std.testing.expectEqual(mib(768), small.scratch_limit_bytes);
    const tiny = unifiedPoolLimits(.{ .combined_limit_bytes = mib(512), .scratch_limit_bytes = gib(2) });
    try std.testing.expectEqual(mib(512), tiny.scratch_limit_bytes);
}

test "discrete device budgets retain a shared envelope for integrated CUDA" {
    const discrete = discreteDeviceLimitsForCapacity(gib(14), gib(24));
    const unified = clampUnifiedDeviceLimits(discrete, gib(14));
    try std.testing.expectEqual(gib(14), unified.combined_limit_bytes);
    try std.testing.expect(unified.backend_limit_bytes <= gib(14));
    try std.testing.expectEqual(discrete.host_limit_bytes, unified.host_limit_bytes);
    try std.testing.expect(discrete.combined_limit_bytes > unified.combined_limit_bytes);
    try std.testing.expect(discreteDeviceLimitsForCapacity(gib(1), 1).backend_limit_bytes > 0);
}

test "discrete device budgets use VRAM independently of host allocation" {
    const small = discreteDeviceLimitsForCapacity(gib(14), gib(24));
    const large = discreteDeviceLimitsForCapacity(gib(28), gib(24));
    try std.testing.expectEqual(small.backend_limit_bytes, large.backend_limit_bytes);
    try std.testing.expect(small.backend_limit_bytes > 20_426_896_206);
    try std.testing.expect(small.backend_limit_bytes < gib(24));
    try std.testing.expect(small.host_limit_bytes < large.host_limit_bytes);
    const clamped = clampDiscreteDeviceLimits(.{ .host_limit_bytes = gib(100), .backend_limit_bytes = gib(100), .combined_limit_bytes = gib(200), .kv_limit_bytes = gib(100), .scratch_limit_bytes = gib(100) }, gib(24), gib(14));
    try std.testing.expectEqual(defaultSharedAdmissionLimitsWithProcessLimit(gib(14)).host_limit_bytes, clamped.host_limit_bytes);
    try std.testing.expectEqual(small.backend_limit_bytes, clamped.backend_limit_bytes);
    const tighter = applyLimitOverrides(small, .{ .backend_limit_bytes = gib(4) });
    try std.testing.expectEqual(gib(4), clampDiscreteDeviceLimits(tighter, gib(24), gib(14)).backend_limit_bytes);
}

/// Derive one stable physical-memory policy for the process. Backend-local
/// defaults intentionally remain more conservative workload caps; this shared
/// cap represents all memory available after the node's safety headroom and
/// therefore also accommodates explicitly widened large-model floors.
pub fn defaultSharedAdmissionLimits() SharedAdmissionLimits {
    return defaultSharedAdmissionLimitsWithProcessLimit(0);
}

pub fn defaultSharedAdmissionLimitsWithProcessLimit(
    process_memory_limit_bytes: usize,
) SharedAdmissionLimits {
    const defaults = if (stableSystemMemoryInfoForLimit(process_memory_limit_bytes)) |info| blk: {
        const safe_pool = info.total_bytes -|
            @min(info.total_bytes, liveHostMemoryHeadroom(info.total_bytes));
        break :blk SharedAdmissionLimits{
            .host_limit_bytes = safe_pool,
            .unified_limit_bytes = if (builtin.os.tag == .macos) safe_pool else 0,
        };
    } else blk: {
        const cpu = staticLimitsForBackend(.cpu);
        const gpu = staticLimitsForBackend(.gpu);
        break :blk SharedAdmissionLimits{
            .host_limit_bytes = @max(cpu.host_limit_bytes, gpu.host_limit_bytes),
            .unified_limit_bytes = if (builtin.os.tag == .macos)
                @max(cpu.combined_limit_bytes, gpu.combined_limit_bytes)
            else
                0,
        };
    };
    return defaults;
}

fn sharedAdmissionLimitsForMemory(detected: ?SystemMemoryInfo, process_limit: usize, provenance: ProcessMemoryLimitProvenance) ?SharedAdmissionLimits {
    const physical = detected orelse return null;
    const info = stableMemoryInfoForLimit(physical, process_limit) orelse return null;
    const reserve = if (provenance == .explicit and process_limit != 0)
        @min(mib(512), info.total_bytes / 2)
    else
        @min(info.total_bytes, liveHostMemoryHeadroom(info.total_bytes));
    const safe_pool = info.total_bytes - reserve;
    return .{ .host_limit_bytes = safe_pool, .unified_limit_bytes = if (builtin.os.tag == .macos) safe_pool else 0 };
}

pub fn defaultSharedAdmissionLimitsWithProcessPolicy(process_limit: usize, provenance: ProcessMemoryLimitProvenance) SharedAdmissionLimits {
    if (provenance != .explicit or process_limit == 0) return defaultSharedAdmissionLimitsWithProcessLimit(process_limit);
    return sharedAdmissionLimitsForMemory(currentSystemMemoryInfo(), process_limit, provenance) orelse defaultSharedAdmissionLimitsWithProcessLimit(process_limit);
}

pub fn sharedAdmissionLimitsWithOverridesAndProcessPolicy(overrides: Limits, process_limit: usize, provenance: ProcessMemoryLimitProvenance) SharedAdmissionLimits {
    if (provenance != .explicit) return sharedAdmissionLimitsWithOverridesAndProcessLimit(overrides, process_limit);
    const physical = defaultSharedAdmissionLimitsWithProcessPolicy(process_limit, provenance);
    var limits = physical;
    if (overrides.host_limit_bytes > 0) limits.host_limit_bytes = @min(overrides.host_limit_bytes, physical.host_limit_bytes);
    if (builtin.os.tag == .macos and overrides.combined_limit_bytes > 0) limits.unified_limit_bytes = @min(overrides.combined_limit_bytes, physical.host_limit_bytes);
    return limits;
}

test "explicit process sizing applies one emergency reserve and preserves hard capacity and automatic sizing" {
    const detected = SystemMemoryInfo{ .total_bytes = gib(128), .available_bytes = gib(128), .availability_basis = .mem_available };
    try std.testing.expectEqual(@as(?SharedAdmissionLimits, null), sharedAdmissionLimitsForMemory(null, gib(12), .explicit));
    try std.testing.expectEqual(gib(6), sharedAdmissionLimitsForMemory(detected, gib(12), .automatic).?.host_limit_bytes);
    try std.testing.expectEqual(gib(12) - mib(512), sharedAdmissionLimitsForMemory(detected, gib(12), .explicit).?.host_limit_bytes);
    const cgroup = SystemMemoryInfo{ .total_bytes = gib(4), .available_bytes = gib(4), .availability_basis = .mem_available };
    try std.testing.expectEqual(gib(4) - mib(512), sharedAdmissionLimitsForMemory(cgroup, gib(12), .explicit).?.host_limit_bytes);
    try std.testing.expectEqual(mib(128), sharedAdmissionLimitsForMemory(cgroup, mib(256), .explicit).?.host_limit_bytes);
    const huge = SystemMemoryInfo{ .total_bytes = std.math.maxInt(usize), .available_bytes = std.math.maxInt(usize), .availability_basis = .mem_available };
    try std.testing.expectEqual(std.math.maxInt(usize) - mib(512), sharedAdmissionLimitsForMemory(huge, std.math.maxInt(usize), .explicit).?.host_limit_bytes);
}

/// Node overrides are global policy for shared physical domains, while the
/// remaining fields continue to constrain each CPU/GPU workload bucket.
pub fn sharedAdmissionLimitsWithOverrides(overrides: Limits) SharedAdmissionLimits {
    return sharedAdmissionLimitsWithOverridesAndProcessLimit(overrides, 0);
}

pub fn sharedAdmissionLimitsWithOverridesAndProcessLimit(
    overrides: Limits,
    process_memory_limit_bytes: usize,
) SharedAdmissionLimits {
    var limits = defaultSharedAdmissionLimitsWithProcessLimit(process_memory_limit_bytes);
    if (overrides.host_limit_bytes > 0)
        limits.host_limit_bytes = overrides.host_limit_bytes;
    if (builtin.os.tag == .macos and overrides.combined_limit_bytes > 0)
        limits.unified_limit_bytes = overrides.combined_limit_bytes;
    return limits;
}

fn staticLimitsForBackend(backend: BackendClass) Limits {
    return switch (backend) {
        .cpu => .{
            .host_limit_bytes = 2 * 1024 * 1024 * 1024,
            .backend_limit_bytes = 0,
            .combined_limit_bytes = 2 * 1024 * 1024 * 1024,
            .kv_limit_bytes = 768 * 1024 * 1024,
            .scratch_limit_bytes = 256 * 1024 * 1024,
        },
        .gpu => .{
            .host_limit_bytes = 2 * 1024 * 1024 * 1024,
            .backend_limit_bytes = 6 * 1024 * 1024 * 1024,
            .combined_limit_bytes = 8 * 1024 * 1024 * 1024,
            .kv_limit_bytes = 1024 * 1024 * 1024,
            .scratch_limit_bytes = 512 * 1024 * 1024,
        },
    };
}

pub fn currentSystemMemoryInfo() ?SystemMemoryInfo {
    return switch (builtin.os.tag) {
        .macos => probeSystemMemoryInfoMacos(),
        .linux => probeSystemMemoryInfoLinuxSample().info,
        else => null,
    };
}

/// Apply a resolved process/container envelope to the live memory view. Linux
/// charges process envelopes against leaf-cgroup working set; a forwarded host
/// RAM size is not another envelope on top of MemAvailable.
pub fn currentSystemMemoryInfoForLimit(
    limit_bytes: usize,
    provenance: ProcessMemoryLimitProvenance,
) ?SystemMemoryInfo {
    return switch (builtin.os.tag) {
        .linux => blk: {
            const sample = probeSystemMemoryInfoLinuxSample();
            break :blk applyLinuxProcessMemoryLimit(sample, limit_bytes, provenance);
        },
        .macos => blk: {
            const detected = probeSystemMemoryInfoMacos();
            if (limit_bytes == 0) break :blk detected;
            break :blk applyOptionalProcessMemoryLimitWithProcessSnapshot(
                detected,
                limit_bytes,
                provenance,
                platform.process_memory.pressureSnapshot(),
            );
        },
        else => applyOptionalProcessMemoryLimit(null, limit_bytes, null, provenance),
    };
}

fn applyLinuxProcessMemoryLimit(
    sample: LinuxSystemMemorySample,
    limit_bytes: usize,
    provenance: ProcessMemoryLimitProvenance,
) ?SystemMemoryInfo {
    // The physical sample already combines host MemAvailable with every finite
    // cgroup ancestor's remaining capacity. Subtracting leaf working set from a
    // forwarded host RAM size adds a fictitious envelope: active file cache in
    // an unlimited session cgroup is charged despite MemAvailable accounting
    // for reclaimability. Preserve dynamic pressure reserves on the physical
    // sample. A smaller/mismatched forwarded value remains conservative, and
    // explicit/cgroup envelopes retain their existing usage accounting.
    const forwarded_host_total = provenance == .host and sample.info != null and
        limit_bytes >= sample.info.?.total_bytes;
    return applyOptionalProcessMemoryLimit(
        sample.info,
        limit_bytes,
        if (forwarded_host_total) null else sample.cgroup.leaf_working_set_bytes,
        provenance,
    );
}

fn processWorkingSetBytesFromSnapshot(stats: platform.process_memory.Stats) ?usize {
    if (!stats.available) return null;
    const working_set = platform.process_memory.pressureWorkingSetBytes(stats);
    // A wider platform counter must fail closed rather than wrap into apparent
    // free capacity on a narrower target.
    return std.math.cast(usize, working_set) orelse std.math.maxInt(usize);
}

fn applyOptionalProcessMemoryLimitWithProcessSnapshot(
    detected: ?SystemMemoryInfo,
    limit_bytes: usize,
    provenance: ProcessMemoryLimitProvenance,
    process_snapshot: platform.process_memory.Stats,
) ?SystemMemoryInfo {
    return applyOptionalProcessMemoryLimit(
        detected,
        limit_bytes,
        processWorkingSetBytesFromSnapshot(process_snapshot),
        provenance,
    );
}

fn applyOptionalProcessMemoryLimit(
    detected: ?SystemMemoryInfo,
    limit_bytes: usize,
    leaf_usage_bytes: ?usize,
    provenance: ProcessMemoryLimitProvenance,
) ?SystemMemoryInfo {
    if (limit_bytes == 0) return detected;
    return applyProcessMemoryLimit(detected orelse .{
        .total_bytes = limit_bytes,
        .available_bytes = limit_bytes,
        .availability_basis = .mem_available,
    }, limit_bytes, leaf_usage_bytes, provenance);
}

fn applyProcessMemoryLimit(
    detected: SystemMemoryInfo,
    limit_bytes: usize,
    leaf_usage_bytes: ?usize,
    provenance: ProcessMemoryLimitProvenance,
) SystemMemoryInfo {
    const effective_limit = @min(detected.total_bytes, limit_bytes);
    const explicit_envelope_applies =
        provenance == .explicit and
        limit_bytes <= detected.total_bytes;
    const detected_available = detected.available_bytes orelse detected.total_bytes;
    var available = @min(detected_available, effective_limit);
    var live_admission_policy = LiveAdmissionPolicy.dynamic_pressure;
    if (leaf_usage_bytes) |current| {
        const envelope_available = effective_limit -| @min(current, effective_limit);
        available = @min(available, envelope_available);
        // An explicit envelope changes only the reserve applied to capacity it
        // actually constrains. If node or finite-cgroup availability is lower,
        // retain dynamic pressure protection rather than letting operator
        // configuration weaken a tighter physical signal.
        if (explicit_envelope_applies and envelope_available <= detected_available)
            live_admission_policy = .explicit_process_envelope;
    } else if (explicit_envelope_applies) {
        // An explicit process envelope is a hard bound on total live usage,
        // not a pool of independently free bytes. If its usage signal is
        // unavailable, admitting against `effective_limit` would fail open and
        // could allocate the whole envelope again. Report zero transient
        // capacity until the next probe succeeds. Callers classify this as
        // retryable pressure, preserving both the hard bound and service
        // recovery after a transient procfs/cgroup/platform failure.
        available = 0;
        live_admission_policy = .explicit_process_envelope;
    }
    return .{
        .total_bytes = effective_limit,
        .available_bytes = available,
        .availability_basis = detected.availability_basis,
        .live_admission_policy = live_admission_policy,
    };
}

fn stableSystemMemoryInfoForLimit(limit_bytes: usize) ?SystemMemoryInfo {
    return stableMemoryInfoForLimit(currentSystemMemoryInfo(), limit_bytes);
}

fn stableMemoryInfoForLimit(detected: ?SystemMemoryInfo, limit_bytes: usize) ?SystemMemoryInfo {
    if (limit_bytes == 0) return detected;
    const baseline = detected orelse SystemMemoryInfo{
        .total_bytes = limit_bytes,
        .available_bytes = limit_bytes,
        .availability_basis = .mem_available,
    };
    const effective_limit = @min(baseline.total_bytes, limit_bytes);
    return .{
        .total_bytes = effective_limit,
        .available_bytes = effective_limit,
        .availability_basis = baseline.availability_basis,
        // Stable limits describe sizing capacity, not the source of a live
        // process envelope. Live admission receives provenance explicitly and
        // must never reconstruct operator intent from numeric equality.
        .live_admission_policy = .dynamic_pressure,
    };
}

fn deriveLimitsForBackend(backend: BackendClass, info: SystemMemoryInfo) Limits {
    const total = info.total_bytes;
    const available = info.available_bytes orelse total;
    const reserve_headroom = liveHostMemoryHeadroom(total);
    const safe_pool = available -| @min(available, reserve_headroom);

    return switch (backend) {
        .cpu => blk: {
            // Never let minimum tuning floors exceed the memory left after
            // headroom. The live pressure check sees only materialized bytes;
            // this stable cap also protects concurrent reservations that have
            // not reached memory.current/MemAvailable yet.
            const host_limit = safe_pool;
            break :blk .{
                .host_limit_bytes = host_limit,
                .backend_limit_bytes = 0,
                .combined_limit_bytes = host_limit,
                .kv_limit_bytes = @min(
                    clampBytes(safe_pool / 6, mib(512), gib(2)),
                    host_limit,
                ),
                .scratch_limit_bytes = @min(
                    // CPU media inference can need several GiB of transient
                    // encoder/decoder memory. Scale with the safe process pool
                    // instead of imposing a model-independent 1 GiB ceiling.
                    // This is a category cap, not an upfront reservation; the
                    // host/combined ledger and live checks still bound the sum.
                    @max(safe_pool / 4, mib(256)),
                    host_limit,
                ),
            };
        },
        .gpu => blk: {
            const combined = if (builtin.os.tag == .macos) safe_pool else clampBytes(safe_pool / 2, gib(6), gib(12));
            // Unified-memory model weights and lazy media encoders share the
            // physical host pool. A staging fraction sized for discrete GPUs
            // artificially caps that working set even when RAM is available.
            const host_limit = if (builtin.os.tag == .macos) safe_pool else @min(
                clampBytes(combined / 4, gib(1), gib(3)),
                safe_pool,
            );
            break :blk .{
                .host_limit_bytes = host_limit,
                .backend_limit_bytes = if (builtin.os.tag == .macos) safe_pool else @min(
                    clampBytes((combined * 3) / 4, gib(4), gib(9)),
                    combined,
                ),
                .combined_limit_bytes = combined,
                // On unified memory the planes of a long context share the
                // one pool with the weights, so the cap follows the pool; a
                // discrete device keeps its fixed ceiling.
                .kv_limit_bytes = @min(
                    if (builtin.os.tag == .macos) @max(combined / 4, mib(768)) else clampBytes(combined / 4, mib(768), gib(3)),
                    combined,
                ),
                // The same holds for transient encoder and decoder state: a
                // page at the vision row cap, a text group at an embedder's
                // token limit and a body window at an extractor's word limit
                // each need more than 2 GiB of it. This is a category cap, not
                // an upfront reservation; the combined ledger and the live
                // checks still bound the sum.
                .scratch_limit_bytes = @min(
                    if (builtin.os.tag == .macos) @max(combined / 4, mib(384)) else clampBytes(combined / 8, mib(384), gib(2)),
                    combined,
                ),
            };
        },
    };
}

fn probeSystemMemoryInfoMacos() ?SystemMemoryInfo {
    if (builtin.os.tag != .macos) return null;

    var total_raw: u64 = 0;
    var total_len: usize = @sizeOf(u64);
    if (macos.sysctlbyname("hw.memsize", @ptrCast(&total_raw), &total_len, null, 0) != 0 or total_raw == 0) return null;

    var page_size: macos.vm_size_t = 0;
    if (macos.host_page_size(macos.mach_host_self(), &page_size) != macos.KERN_SUCCESS or page_size == 0) {
        return .{ .total_bytes = @intCast(total_raw), .available_bytes = null };
    }

    var vm_stats: macos.vm_statistics64_data_t = undefined;
    var count: macos.mach_msg_type_number_t = macos.HOST_VM_INFO64_COUNT;
    if (macos.host_statistics64(
        macos.mach_host_self(),
        macos.HOST_VM_INFO64,
        @ptrCast(&vm_stats),
        &count,
    ) != macos.KERN_SUCCESS) {
        return .{ .total_bytes = @intCast(total_raw), .available_bytes = null };
    }

    const reclaimable_pages = macosReclaimablePageCount(
        vm_stats.free_count,
        vm_stats.inactive_count,
        vm_stats.speculative_count,
    );
    const reclaimable_bytes = reclaimable_pages * @as(u64, @intCast(page_size));
    var pressure_level: u32 = 0;
    const pressure_available_bytes = if (macos.memorystatus_get_level(&pressure_level) == 0)
        macosMemoryPressureAvailableBytes(total_raw, pressure_level)
    else
        null;
    return .{
        .total_bytes = @intCast(total_raw),
        // `memorystatus_get_level` is the same system-wide free percentage
        // reported by memory_pressure(1). Unlike the raw Mach page queues, it
        // accounts for reclaimable file cache and therefore remains meaningful
        // on warm macOS hosts. Keep the page-queue estimate as a fallback.
        .available_bytes = @intCast(@min(pressure_available_bytes orelse reclaimable_bytes, total_raw)),
        .availability_basis = if (pressure_available_bytes != null)
            .macos_memory_pressure
        else
            .macos_reclaimable_pages,
        .process_footprint_bytes = blk: {
            const footprint = platform.process_memory.pressureSnapshot().footprint_bytes;
            break :blk if (footprint == 0) null else @intCast(footprint);
        },
    };
}

fn macosMemoryPressureAvailableBytes(total_bytes: u64, free_percent: u32) ?u64 {
    if (free_percent > 100) return null;
    return @intCast((@as(u128, total_bytes) * free_percent) / 100);
}

/// Mach reports speculative pages as a subset of `free_count`; adding
/// `speculative_count` again can overstate availability by multiple GiB.
fn macosReclaimablePageCount(
    free_count: u32,
    inactive_count: u32,
    speculative_count: u32,
) u64 {
    _ = speculative_count;
    return @as(u64, free_count) + @as(u64, inactive_count);
}

const LinuxMemInfoFields = struct {
    total_kib: u64 = 0,
    available_kib: ?u64 = null,
    free_kib: u64 = 0,
    buffers_kib: u64 = 0,
    cached_kib: u64 = 0,
    reclaimable_kib: u64 = 0,
    shmem_kib: u64 = 0,
};

const CgroupMemoryInfo = struct {
    limit_bytes: ?usize = null,
    current_bytes: ?usize = null,
    available_bytes: ?usize = null,
    /// Raw current usage at the process leaf, retained for diagnostics and
    /// hierarchy tests even when memory.max is unlimited.
    leaf_current_bytes: ?usize = null,
    /// Leaf working set (`current - inactive_file`), retained even when
    /// memory.max is unlimited so an explicit process envelope can be enforced
    /// against the same usage signal the kubelet uses to rank pod eviction.
    leaf_working_set_bytes: ?usize = null,
};

const LinuxSystemMemorySample = struct {
    info: ?SystemMemoryInfo = null,
    cgroup: CgroupMemoryInfo = .{},
};

const CgroupVersion = enum {
    v1,
    v2,
};

const CgroupHierarchyProbe = struct {
    info: CgroupMemoryInfo = .{},
    /// True when the initially addressed process directory contained at least
    /// one memory controller file. A finite ancestor alone is insufficient:
    /// with a subtree bind mount it can be the mount root reached through an
    /// incorrectly untrimmed host-side process path.
    leaf_present: bool = false,
};

const CgroupPaths = struct {
    v2: ?[]const u8 = null,
    v1_memory: ?[]const u8 = null,
};

const CgroupMount = struct {
    root_storage: [std.fs.max_path_bytes]u8 = undefined,
    root_len: usize = 0,
    mount_point_storage: [std.fs.max_path_bytes]u8 = undefined,
    mount_point_len: usize = 0,

    fn root(self: *const CgroupMount) []const u8 {
        return self.root_storage[0..self.root_len];
    }

    fn mountPoint(self: *const CgroupMount) []const u8 {
        return self.mount_point_storage[0..self.mount_point_len];
    }

    fn valid(self: *const CgroupMount) bool {
        return self.root_len > 0 and self.mount_point_len > 0;
    }
};

const CgroupMounts = struct {
    v2: CgroupMount = .{},
    v1_memory: CgroupMount = .{},
};

fn readSmallLinuxFile(path: []const u8, buffer: []u8) ?[]const u8 {
    if (builtin.os.tag != .linux or buffer.len == 0) return null;
    const fd = std.posix.openat(
        std.posix.AT.FDCWD,
        path,
        .{ .ACCMODE = .RDONLY, .CLOEXEC = true },
        0,
    ) catch return null;
    defer _ = std.posix.system.close(fd);

    var used: usize = 0;
    while (used < buffer.len) {
        const count = std.posix.read(fd, buffer[used..]) catch return null;
        if (count == 0) break;
        used += count;
    }
    if (used == 0) return null;
    return buffer[0..used];
}

fn parseLinuxMemInfo(bytes: []const u8) ?SystemMemoryInfo {
    var fields = LinuxMemInfoFields{};
    var lines = std.mem.splitScalar(u8, bytes, '\n');
    while (lines.next()) |line| {
        const colon = std.mem.indexOfScalar(u8, line, ':') orelse continue;
        const key = line[0..colon];
        var values = std.mem.tokenizeAny(u8, line[colon + 1 ..], " \t");
        const raw = values.next() orelse continue;
        const value = std.fmt.parseUnsigned(u64, raw, 10) catch continue;
        if (std.mem.eql(u8, key, "MemTotal")) {
            fields.total_kib = value;
        } else if (std.mem.eql(u8, key, "MemAvailable")) {
            fields.available_kib = value;
        } else if (std.mem.eql(u8, key, "MemFree")) {
            fields.free_kib = value;
        } else if (std.mem.eql(u8, key, "Buffers")) {
            fields.buffers_kib = value;
        } else if (std.mem.eql(u8, key, "Cached")) {
            fields.cached_kib = value;
        } else if (std.mem.eql(u8, key, "SReclaimable")) {
            fields.reclaimable_kib = value;
        } else if (std.mem.eql(u8, key, "Shmem")) {
            fields.shmem_kib = value;
        }
    }
    if (fields.total_kib == 0) return null;

    const available_kib = fields.available_kib orelse blk: {
        var fallback = std.math.add(u64, fields.free_kib, fields.buffers_kib) catch
            std.math.maxInt(u64);
        fallback = std.math.add(u64, fallback, fields.cached_kib) catch
            std.math.maxInt(u64);
        fallback = std.math.add(u64, fallback, fields.reclaimable_kib) catch
            std.math.maxInt(u64);
        break :blk fallback -| fields.shmem_kib;
    };
    const total_bytes_u64 = std.math.mul(u64, fields.total_kib, 1024) catch return null;
    const available_bytes_u64 = std.math.mul(u64, available_kib, 1024) catch
        std.math.maxInt(u64);
    return .{
        .total_bytes = std.math.cast(usize, total_bytes_u64) orelse return null,
        .available_bytes = std.math.cast(
            usize,
            @min(available_bytes_u64, total_bytes_u64),
        ),
    };
}

fn controllerListContains(controllers: []const u8, expected: []const u8) bool {
    var it = std.mem.splitScalar(u8, controllers, ',');
    while (it.next()) |controller| {
        if (std.mem.eql(u8, controller, expected)) return true;
    }
    return false;
}

fn isSafeAbsoluteCgroupPath(path: []const u8) bool {
    if (path.len == 0 or path[0] != '/' or
        std.mem.indexOfScalar(u8, path, 0) != null)
    {
        return false;
    }
    var components = std.mem.splitScalar(u8, path, '/');
    while (components.next()) |component| {
        if (std.mem.eql(u8, component, ".") or
            std.mem.eql(u8, component, ".."))
        {
            return false;
        }
    }
    return true;
}

fn parseCgroupPaths(bytes: []const u8) CgroupPaths {
    var result = CgroupPaths{};
    var lines = std.mem.splitScalar(u8, bytes, '\n');
    while (lines.next()) |line| {
        const first = std.mem.indexOfScalar(u8, line, ':') orelse continue;
        const second = std.mem.indexOfScalarPos(u8, line, first + 1, ':') orelse continue;
        const hierarchy = line[0..first];
        const controllers = line[first + 1 .. second];
        const path = line[second + 1 ..];
        if (!isSafeAbsoluteCgroupPath(path)) continue;
        if (std.mem.eql(u8, hierarchy, "0") and controllers.len == 0) {
            result.v2 = path;
        } else if (controllerListContains(controllers, "memory")) {
            result.v1_memory = path;
        }
    }
    return result;
}

fn readLinuxUnsignedFile(path: []const u8) ?usize {
    var buffer: [128]u8 = undefined;
    const bytes = readSmallLinuxFile(path, &buffer) orelse return null;
    const raw = std.mem.trim(u8, bytes, " \t\r\n");
    if (raw.len == 0 or std.mem.eql(u8, raw, "max")) return null;
    return std.fmt.parseUnsigned(usize, raw, 10) catch null;
}

fn parseCgroupInactiveFileBytes(
    bytes: []const u8,
    version: CgroupVersion,
) ?usize {
    var inactive_file: ?usize = null;
    var total_inactive_file: ?usize = null;
    var lines = std.mem.splitScalar(u8, bytes, '\n');
    while (lines.next()) |line| {
        var fields = std.mem.tokenizeAny(u8, line, " \t");
        const key = fields.next() orelse continue;
        const raw = fields.next() orelse continue;
        const value = std.fmt.parseUnsigned(usize, raw, 10) catch continue;
        if (std.mem.eql(u8, key, "inactive_file")) {
            inactive_file = value;
        } else if (std.mem.eql(u8, key, "total_inactive_file")) {
            total_inactive_file = value;
        }
    }
    return switch (version) {
        .v1 => total_inactive_file orelse inactive_file,
        .v2 => inactive_file,
    };
}

fn readCgroupInactiveFileBytes(
    path: []const u8,
    version: CgroupVersion,
) ?usize {
    var buffer: [8192]u8 = undefined;
    const bytes = readSmallLinuxFile(path, &buffer) orelse return null;
    return parseCgroupInactiveFileBytes(bytes, version);
}

fn cgroupWorkingSetBytes(current_bytes: usize, inactive_file_bytes: ?usize) usize {
    return current_bytes - @min(inactive_file_bytes orelse 0, current_bytes);
}

fn decodeMountInfoPath(destination: []u8, encoded: []const u8) ?usize {
    if (encoded.len == 0 or encoded[0] != '/') return null;
    var source_index: usize = 0;
    var destination_index: usize = 0;
    while (source_index < encoded.len) {
        if (destination_index == destination.len) return null;
        if (encoded[source_index] == '\\' and source_index + 3 < encoded.len) {
            const a = encoded[source_index + 1];
            const b = encoded[source_index + 2];
            const c = encoded[source_index + 3];
            if (a >= '0' and a <= '7' and
                b >= '0' and b <= '7' and
                c >= '0' and c <= '7')
            {
                const decoded_value =
                    @as(u16, a - '0') * 64 +
                    @as(u16, b - '0') * 8 +
                    @as(u16, c - '0');
                if (decoded_value > std.math.maxInt(u8)) return null;
                destination[destination_index] = @intCast(decoded_value);
                source_index += 4;
                destination_index += 1;
                continue;
            }
        }
        destination[destination_index] = encoded[source_index];
        source_index += 1;
        destination_index += 1;
    }
    const decoded = destination[0..destination_index];
    var components = std.mem.splitScalar(u8, decoded, '/');
    while (components.next()) |component| {
        if (std.mem.eql(u8, component, "..")) return null;
    }
    return destination_index;
}

fn parseCgroupMountInfoLine(line: []const u8, mounts: *CgroupMounts) void {
    const separator = std.mem.indexOf(u8, line, " - ") orelse return;
    var before = std.mem.tokenizeScalar(u8, line[0..separator], ' ');
    _ = before.next() orelse return;
    _ = before.next() orelse return;
    _ = before.next() orelse return;
    const encoded_root = before.next() orelse return;
    const encoded_mount_point = before.next() orelse return;

    var after = std.mem.tokenizeScalar(u8, line[separator + 3 ..], ' ');
    const filesystem_type = after.next() orelse return;
    _ = after.next() orelse return;
    const super_options = after.next() orelse "";
    const is_v2 = std.mem.eql(u8, filesystem_type, "cgroup2");
    const is_v1_memory = std.mem.eql(u8, filesystem_type, "cgroup") and
        controllerListContains(super_options, "memory");
    if (!is_v2 and !is_v1_memory) return;

    const mount = if (is_v2) &mounts.v2 else &mounts.v1_memory;
    const root_len = decodeMountInfoPath(&mount.root_storage, encoded_root) orelse return;
    const mount_point_len = decodeMountInfoPath(
        &mount.mount_point_storage,
        encoded_mount_point,
    ) orelse return;
    mount.root_len = root_len;
    mount.mount_point_len = mount_point_len;
}

fn mergeCgroupMemoryInfo(
    result: *CgroupMemoryInfo,
    candidate: CgroupMemoryInfo,
) void {
    if (candidate.leaf_current_bytes) |current| {
        result.leaf_current_bytes = current;
        // Keep the raw and reclaimability-adjusted views from the same
        // authoritative mount candidate. A candidate with an unreadable stat
        // file must not inherit a stale working set from a different mount.
        result.leaf_working_set_bytes = candidate.leaf_working_set_bytes;
    }
    if (candidate.limit_bytes) |limit| {
        if (result.limit_bytes == null or limit < result.limit_bytes.?) {
            result.limit_bytes = limit;
            result.current_bytes = candidate.current_bytes;
        }
    }
    if (candidate.available_bytes) |available| {
        result.available_bytes = if (result.available_bytes) |existing|
            @min(existing, available)
        else
            available;
    }
}

fn mergeAuthoritativeCgroupProbe(
    result: *CgroupMemoryInfo,
    probe: CgroupHierarchyProbe,
) void {
    if (!probe.leaf_present) return;
    mergeCgroupMemoryInfo(result, probe.info);
}

fn probeCgroupMountInfoLine(
    line: []const u8,
    paths: CgroupPaths,
    result: *CgroupMemoryInfo,
) void {
    // Parse one entry in isolation so every visible bind/controller mount is
    // considered. Keeping only the last cgroup mount can select an unrelated
    // subtree when containers expose multiple views of the hierarchy.
    var mounts = CgroupMounts{};
    parseCgroupMountInfoLine(line, &mounts);
    if (paths.v2) |path| {
        if (mounts.v2.valid()) {
            const probe = readCgroupHierarchy(
                mounts.v2.mountPoint(),
                mounts.v2.root(),
                path,
                "memory.max",
                "memory.current",
                .v2,
            );
            mergeAuthoritativeCgroupProbe(result, probe);
        }
    }
    if (paths.v1_memory) |path| {
        if (mounts.v1_memory.valid()) {
            const probe = readCgroupHierarchy(
                mounts.v1_memory.mountPoint(),
                mounts.v1_memory.root(),
                path,
                "memory.limit_in_bytes",
                "memory.usage_in_bytes",
                .v1,
            );
            mergeAuthoritativeCgroupProbe(result, probe);
        }
    }
}

fn probeCgroupMountHierarchyLinux(paths: CgroupPaths) CgroupMemoryInfo {
    var result = CgroupMemoryInfo{};
    if (builtin.os.tag != .linux) return result;
    const fd = std.posix.openat(
        std.posix.AT.FDCWD,
        "/proc/self/mountinfo",
        .{ .ACCMODE = .RDONLY, .CLOEXEC = true },
        0,
    ) catch return result;
    defer _ = std.posix.system.close(fd);

    var read_buffer: [4096]u8 = undefined;
    var line_buffer: [8192]u8 = undefined;
    var line_len: usize = 0;
    var discard_line = false;
    while (true) {
        const count = std.posix.read(fd, read_buffer[0..]) catch return result;
        if (count == 0) break;
        for (read_buffer[0..count]) |byte| {
            if (byte == '\n') {
                if (!discard_line and line_len > 0)
                    probeCgroupMountInfoLine(line_buffer[0..line_len], paths, &result);
                line_len = 0;
                discard_line = false;
                continue;
            }
            if (discard_line) continue;
            if (line_len == line_buffer.len) {
                line_len = 0;
                discard_line = true;
                continue;
            }
            line_buffer[line_len] = byte;
            line_len += 1;
        }
    }
    if (!discard_line and line_len > 0)
        probeCgroupMountInfoLine(line_buffer[0..line_len], paths, &result);
    return result;
}

fn cgroupPathRelativeToMount(
    process_path: []const u8,
    mount_root: []const u8,
) ?[]const u8 {
    if (process_path.len == 0 or process_path[0] != '/' or
        mount_root.len == 0 or mount_root[0] != '/')
    {
        return null;
    }
    // In a cgroup namespace the process path is commonly "/" even when
    // mountinfo reports the host-side subtree as the mount root.
    if (std.mem.eql(u8, process_path, "/")) return process_path;
    if (std.mem.eql(u8, mount_root, "/")) return process_path;
    if (std.mem.eql(u8, process_path, mount_root)) return "/";
    if (std.mem.startsWith(u8, process_path, mount_root) and
        process_path.len > mount_root.len and
        process_path[mount_root.len] == '/')
    {
        return process_path[mount_root.len..];
    }
    // Namespace-relative cgroup paths do not necessarily share the host-side
    // mount root prefix. Treat them as relative to the visible mount.
    return process_path;
}

fn cgroupDirectoryPath(
    buffer: []u8,
    mount_point: []const u8,
    relative: []const u8,
) ?[]u8 {
    if (mount_point.len == 0 or mount_point[0] != '/' or
        relative.len == 0 or relative[0] != '/')
    {
        return null;
    }
    if (std.mem.eql(u8, mount_point, "/")) {
        return std.fmt.bufPrint(buffer, "{s}", .{relative}) catch null;
    }
    const trimmed_mount = std.mem.trimEnd(u8, mount_point, "/");
    return if (std.mem.eql(u8, relative, "/"))
        std.fmt.bufPrint(buffer, "{s}", .{trimmed_mount}) catch null
    else
        std.fmt.bufPrint(buffer, "{s}{s}", .{ trimmed_mount, relative }) catch null;
}

fn accumulateCgroupLevel(
    result: *CgroupMemoryInfo,
    limit: ?usize,
    current: ?usize,
    inactive_file_bytes: ?usize,
) void {
    const finite_limit = limit orelse return;
    // cgroup v1 uses a near-max integer as its unlimited sentinel.
    if (finite_limit >= std.math.maxInt(usize) / 2) return;
    if (result.limit_bytes == null or finite_limit < result.limit_bytes.?) {
        result.limit_bytes = finite_limit;
        result.current_bytes = current;
    }
    if (current) |usage| {
        const bounded_usage = @min(usage, finite_limit);
        // memory.current and memory.usage_in_bytes include file-backed cache.
        // The kernel can reclaim inactive file pages under cgroup pressure, so
        // treating all of them as permanently resident makes a build-heavy
        // container appear full even after the compiler exits. Use the same
        // conservative working-set convention as container monitoring: only
        // inactive_file is reclaimable, and never more than current usage.
        const reclaimable = @min(
            inactive_file_bytes orelse 0,
            bounded_usage,
        );
        const available = finite_limit -| (bounded_usage - reclaimable);
        result.available_bytes = if (result.available_bytes) |existing|
            @min(existing, available)
        else
            available;
    }
}

fn readCgroupHierarchy(
    mount_point: []const u8,
    mount_root: []const u8,
    process_path: []const u8,
    limit_filename: []const u8,
    current_filename: []const u8,
    version: CgroupVersion,
) CgroupHierarchyProbe {
    const relative = cgroupPathRelativeToMount(process_path, mount_root) orelse return .{};
    var directory_buffer: [std.fs.max_path_bytes]u8 = undefined;
    var directory = cgroupDirectoryPath(
        &directory_buffer,
        mount_point,
        relative,
    ) orelse return .{};
    const leaf_directory_len = directory.len;
    const hierarchy_root_len = if (std.mem.eql(u8, mount_point, "/"))
        @as(usize, 1)
    else
        std.mem.trimEnd(u8, mount_point, "/").len;

    var result = CgroupHierarchyProbe{};
    var limit_path_buffer: [std.fs.max_path_bytes]u8 = undefined;
    var current_path_buffer: [std.fs.max_path_bytes]u8 = undefined;
    var stat_path_buffer: [std.fs.max_path_bytes]u8 = undefined;
    while (directory.len >= hierarchy_root_len) {
        const limit_path = std.fmt.bufPrint(
            &limit_path_buffer,
            "{s}/{s}",
            .{ directory, limit_filename },
        ) catch break;
        const current_path = std.fmt.bufPrint(
            &current_path_buffer,
            "{s}/{s}",
            .{ directory, current_filename },
        ) catch break;
        const stat_path = std.fmt.bufPrint(
            &stat_path_buffer,
            "{s}/memory.stat",
            .{directory},
        ) catch break;
        const limit = readLinuxUnsignedFile(limit_path);
        const current = readLinuxUnsignedFile(current_path);
        const inactive_file_bytes = readCgroupInactiveFileBytes(
            stat_path,
            version,
        );
        if (directory.len == leaf_directory_len) {
            result.leaf_present = limit != null or current != null;
            result.info.leaf_current_bytes = current;
            if (current) |usage|
                result.info.leaf_working_set_bytes = cgroupWorkingSetBytes(
                    usage,
                    inactive_file_bytes,
                );
        }
        accumulateCgroupLevel(
            &result.info,
            limit,
            current,
            inactive_file_bytes,
        );
        if (directory.len == hierarchy_root_len) break;
        const parent = std.fs.path.dirname(directory) orelse break;
        if (parent.len < hierarchy_root_len) break;
        directory = directory_buffer[0..parent.len];
    }
    return result;
}

fn canonicalCgroupProbeIsAuthoritative(probe: CgroupHierarchyProbe) bool {
    // A readable controller file proves that the canonical process directory
    // exists. The hierarchy walk has already inspected every ancestor up to
    // the mount root, so absence of a finite limit is itself authoritative and
    // must not trigger a serialized /proc/self/mountinfo scan per admission.
    return probe.leaf_present;
}

fn probeCgroupMemoryInfoLinux() CgroupMemoryInfo {
    var cgroup_buffer: [4096]u8 = undefined;
    const cgroup_bytes = readSmallLinuxFile("/proc/self/cgroup", &cgroup_buffer) orelse
        return .{};
    const paths = parseCgroupPaths(cgroup_bytes);
    if (paths.v2) |path| {
        const probe = readCgroupHierarchy(
            "/sys/fs/cgroup",
            "/",
            path,
            "memory.max",
            "memory.current",
            .v2,
        );
        if (canonicalCgroupProbeIsAuthoritative(probe)) return probe.info;
    }
    if (paths.v1_memory) |path| {
        const probe = readCgroupHierarchy(
            "/sys/fs/cgroup/memory",
            "/",
            path,
            "memory.limit_in_bytes",
            "memory.usage_in_bytes",
            .v1,
        );
        if (canonicalCgroupProbeIsAuthoritative(probe)) return probe.info;
    }

    // Canonical mounts cover the common path without parsing mountinfo. When
    // they are not authoritative, inspect every visible controller mount and
    // accept only candidates whose addressed process leaf actually exists.
    return probeCgroupMountHierarchyLinux(paths);
}

fn applyCgroupMemoryInfo(
    host: SystemMemoryInfo,
    cgroup: CgroupMemoryInfo,
) SystemMemoryInfo {
    const raw_limit = cgroup.limit_bytes orelse return host;
    // Cgroup v1 represents "unlimited" with a very large numeric sentinel.
    // Ignore any limit above host RAM; applying memory.current to that sentinel
    // would incorrectly subtract process usage from MemAvailable a second time.
    if (raw_limit > host.total_bytes) return host;
    const limit = raw_limit;
    var available = host.available_bytes;
    const hierarchy_available = cgroup.available_bytes orelse if (cgroup.current_bytes) |current|
        limit -| @min(current, limit)
    else
        null;
    if (hierarchy_available) |cgroup_available| {
        available = if (available) |host_available|
            @min(host_available, cgroup_available)
        else
            cgroup_available;
    }
    return .{
        .total_bytes = limit,
        .available_bytes = if (available) |value| @min(value, limit) else null,
        .availability_basis = host.availability_basis,
        .live_admission_policy = host.live_admission_policy,
    };
}

fn probeSystemMemoryInfoLinuxSample() LinuxSystemMemorySample {
    if (builtin.os.tag != .linux) return .{};
    const cgroup = probeCgroupMemoryInfoLinux();
    var meminfo_buffer: [8192]u8 = undefined;
    const bytes = readSmallLinuxFile("/proc/meminfo", &meminfo_buffer) orelse
        return .{ .cgroup = cgroup };
    const host = parseLinuxMemInfo(bytes) orelse return .{ .cgroup = cgroup };
    return .{
        .info = applyCgroupMemoryInfo(host, cgroup),
        .cgroup = cgroup,
    };
}

fn mib(value: usize) usize {
    return value * 1024 * 1024;
}

fn gib(value: usize) usize {
    return value * 1024 * 1024 * 1024;
}

fn clampBytes(value: usize, min_value: usize, max_value: usize) usize {
    return @min(@max(value, min_value), max_value);
}

fn saturatingAdd(a: usize, b: usize) usize {
    return std.math.add(usize, a, b) catch std.math.maxInt(usize);
}

fn pageAlignTokens(tokens: usize) usize {
    const nonzero = @max(tokens, 1);
    const remainder = nonzero % 16;
    if (remainder == 0) return nonzero;
    return std.math.add(usize, nonzero, 16 - remainder) catch std.math.maxInt(usize);
}

fn geometricTokenCapacity(tokens: usize) usize {
    const aligned = pageAlignTokens(tokens);
    return pageAlignTokens(saturatingAdd(aligned, aligned / 2 + aligned % 2));
}

fn geometricTokenCapacityChecked(tokens: usize) !usize {
    const aligned = try alignForwardChecked(@max(tokens, 1), 16);
    const growth = try std.math.add(usize, aligned / 2, aligned % 2);
    return alignForwardChecked(try std.math.add(usize, aligned, growth), 16);
}

/// Rows a sliding layer's ring keeps past its window for writes ahead of
/// the committed tokens: a speculative round verifies up to
/// `generation_max_speculative_rows` rows past them, and a pipelined round
/// in flight behind a round that kept fewer than predicted writes up to as
/// many again (its rows land past the committed tokens, so they must not
/// reach a ring slot a live row still holds).
pub const generation_inflight_rows: usize = 2 * generation_max_speculative_rows;

pub fn generationMaxInflightTokens(prefill_chunk_size: usize) usize {
    return @max(@max(prefill_chunk_size, 1), generation_inflight_rows);
}

pub const GenerationKvCapacityPolicy = enum {
    full_history,
    split_swa_ring,
};

fn recurrentStateProduct(values: []const usize) EstimateError!usize {
    return checkedProduct(values) catch error.ResourceLimitExceeded;
}

/// Persistent CUDA recurrent histories are page-owned, not shared decoder
/// workspace. Serial generation and reader cohorts use this same envelope.
pub fn gptRecurrentBackendStateBytes(backend: kv_pool.BackendKind, config: gpt_mod.Config) EstimateError!usize {
    if (backend != .cuda or !config.recurrent_device_only_state or !config.isQwen35()) return 0;
    const key_dim = try recurrentStateProduct(&.{ config.qwen35_linear_num_key_heads, config.qwen35_linear_key_head_dim });
    const value_dim = try recurrentStateProduct(&.{ config.qwen35_linear_num_value_heads, config.qwen35_linear_value_head_dim });
    const conv_dim = std.math.add(usize, try recurrentStateProduct(&.{ key_dim, 2 }), value_dim) catch return error.ResourceLimitExceeded;
    const conv = try recurrentStateProduct(&.{ conv_dim, config.qwen35_linear_conv_kernel_dim, @sizeOf(f32) });
    const recurrent = try recurrentStateProduct(&.{ config.qwen35_linear_num_value_heads, config.qwen35_linear_key_head_dim, config.qwen35_linear_value_head_dim, @sizeOf(f32) });
    const side_weights = std.math.add(usize, try recurrentStateProduct(&.{ config.qwen35_linear_num_value_heads, 2 }), value_dim) catch return error.ResourceLimitExceeded;
    const per_layer = std.math.add(usize, try recurrentStateProduct(&.{ conv, 3 }), std.math.add(usize, recurrent, try recurrentStateProduct(&.{ side_weights, @sizeOf(f32) })) catch return error.ResourceLimitExceeded) catch return error.ResourceLimitExceeded;
    var total: usize = 0;
    for (0..config.num_hidden_layers) |layer| if (config.layerUsesQwen35LinearAttention(layer)) {
        total = std.math.add(usize, total, per_layer) catch return error.ResourceLimitExceeded;
    };
    return total;
}

pub fn estimateGptGeneration(
    backend: kv_pool.BackendKind,
    kv_dtype: kv_pool.KvDType,
    config: gpt_mod.Config,
    prompt_tokens: usize,
    max_tokens: usize,
    prefill_chunk_size: usize,
) EstimateError!Estimate {
    return estimateGptGenerationForKvPolicy(
        backend,
        kv_dtype,
        config,
        prompt_tokens,
        max_tokens,
        prefill_chunk_size,
        .full_history,
    );
}

pub fn estimateGptGenerationForKvPolicy(
    backend: kv_pool.BackendKind,
    kv_dtype: kv_pool.KvDType,
    config: gpt_mod.Config,
    prompt_tokens: usize,
    max_tokens: usize,
    prefill_chunk_size: usize,
    kv_capacity_policy: GenerationKvCapacityPolicy,
) EstimateError!Estimate {
    return estimateGptGenerationWithVerification(backend, kv_dtype, config, prompt_tokens, max_tokens, prefill_chunk_size, kv_capacity_policy, .{});
}

pub const VerificationWorkspace = struct {
    /// Pending token plus the longest draft eligible for a single forward.
    rows: usize = 1,
    host_bytes: usize = 0,
};

fn estimateGptGenerationWithVerification(
    backend: kv_pool.BackendKind,
    kv_dtype: kv_pool.KvDType,
    config: gpt_mod.Config,
    prompt_tokens: usize,
    max_tokens: usize,
    prefill_chunk_size: usize,
    kv_capacity_policy: GenerationKvCapacityPolicy,
    verification: VerificationWorkspace,
) EstimateError!Estimate {
    if (config.num_hidden_layers == 0 or
        config.hidden_size == 0 or
        config.num_attention_heads == 0 or
        config.vocab_size == 0)
    {
        return error.InvalidModelConfig;
    }
    const total_tokens = std.math.add(usize, prompt_tokens, max_tokens) catch
        return error.ResourceLimitExceeded;
    const retained_tokens = if (config.kvPoolSlidingWindowSize(false)) |window|
        @min(total_tokens, @as(usize, @intCast(window)))
    else
        total_tokens;
    const page_aligned_tokens = alignForwardChecked(@max(retained_tokens, 1), 16) catch
        return error.ResourceLimitExceeded;
    const metal_capacity_tokens = geometricTokenCapacityChecked(total_tokens) catch
        return error.ResourceLimitExceeded;
    const split_gemma_kv = kv_capacity_policy == .split_swa_ring and
        backend == .metal and
        config.supportsSplitSwaGlobalKvRing();
    // KvPoolConfig has one row geometry for every packed layer. Budget that
    // exact model-wide geometry even when individual layers expose narrower
    // local-attention heads.
    const pool_kv_heads = config.maxKvHeads();
    const pool_head_dim = try estimateMaxHeadDim(config);
    if (pool_kv_heads == 0 or pool_head_dim == 0) return error.InvalidModelConfig;
    const kv_pair_bytes = kv_dtype.bytesForTokenPairChecked(pool_kv_heads, pool_head_dim) catch
        return error.ResourceLimitExceeded;
    // CUDA device rows have each layer's own width, a global layer is
    // reserved once at the request's page-aligned length, and a sliding layer
    // keeps the rows `deviceWindowStoreTokens` gives.
    const window_cuda_kv = kv_capacity_policy == .split_swa_ring and
        backend == .cuda and kv_dtype == .f16 and
        config.supportsSplitSwaGlobalKvRing();
    var kv_bytes: usize = 0;
    for (0..@as(usize, @intCast(config.num_hidden_layers))) |layer| {
        if (config.layerSharesKv(layer)) continue;
        if (config.usesCompactQwen35Kv() and config.layerUsesQwen35LinearAttention(layer)) continue;
        if (window_cuda_kv) {
            const layer_pair_bytes = kv_dtype.bytesForTokenPairChecked(config.effectiveKVHeadsForLayer(layer), config.effectiveHeadDimForLayer(layer)) catch
                return error.ResourceLimitExceeded;
            // The storage decides by the request's own last token, at most
            // a page below this aligned length: budget the history a page
            // past the boundary so the estimate is never the smaller.
            const layer_tokens = if (config.layerUsesSlidingAttention(layer) and
                !(storage_runtime.deviceWindowKeepsHistory(config.sliding_window, page_aligned_tokens -| generation_kv_page_size_tokens) catch
                    return error.ResourceLimitExceeded))
                storage_runtime.deviceWindowStoreTokens(config.sliding_window, generationMaxInflightTokens(prefill_chunk_size), page_aligned_tokens) catch
                    return error.ResourceLimitExceeded
            else
                page_aligned_tokens;
            kv_bytes = std.math.add(usize, kv_bytes, std.math.mul(usize, layer_tokens, layer_pair_bytes) catch return error.ResourceLimitExceeded) catch
                return error.ResourceLimitExceeded;
            continue;
        }
        var layer_capacity_tokens = if (backend == .metal) metal_capacity_tokens else page_aligned_tokens;
        var layer_pair_bytes = kv_pair_bytes;
        // The split route's slots are sized a layer at a time: each holds its
        // own heads and head width, a local layer the ring and a global one
        // the history. The F16 planes of a global layer are sized once for
        // the count the request is known to reach.
        if (split_gemma_kv) {
            layer_pair_bytes = kv_dtype.bytesForTokenPairChecked(config.effectiveKVHeadsForLayer(layer), config.effectiveHeadDimForLayer(layer)) catch
                return error.ResourceLimitExceeded;
            if (kv_dtype == .f16 and !config.layerUsesSlidingAttention(layer))
                layer_capacity_tokens = storage_runtime.sizedOnceKvTokenCapacity(prompt_tokens, max_tokens, generation_kv_page_size_tokens) catch
                    return error.ResourceLimitExceeded;
        }
        if (split_gemma_kv and config.layerUsesSlidingAttention(layer)) {
            const ring_pages = storage_runtime.swaRingPageCount(
                generation_kv_page_size_tokens,
                config.sliding_window,
                generationMaxInflightTokens(prefill_chunk_size),
                true,
            ) catch return error.ResourceLimitExceeded;
            const ring_tokens = std.math.mul(usize, ring_pages, generation_kv_page_size_tokens) catch
                return error.ResourceLimitExceeded;
            layer_capacity_tokens = ring_tokens;
        }
        const layer_bytes = std.math.mul(usize, layer_capacity_tokens, layer_pair_bytes) catch
            return error.ResourceLimitExceeded;
        kv_bytes = std.math.add(usize, kv_bytes, layer_bytes) catch
            return error.ResourceLimitExceeded;
    }

    // Chunk downshifts only shrink prefill. Verification still runs at its full width.
    const prefill_rows = @min(@max(prompt_tokens, 1), @max(prefill_chunk_size, 1));
    const scratch_rows = @max(prefill_rows, verification.rows);
    const hidden = @as(usize, @intCast(config.hidden_size));
    const heads = @as(usize, @intCast(config.num_attention_heads));
    const head_dim = @as(usize, try estimateMaxHeadDim(config));
    const vocab = @as(usize, @intCast(config.vocab_size));
    const attention_width = std.math.mul(usize, heads, head_dim) catch
        return error.ResourceLimitExceeded;
    const hidden_scratch = checkedProduct(&.{ scratch_rows, hidden, 8, @sizeOf(f32) }) catch
        return error.ResourceLimitExceeded;
    const attn_scratch = checkedProduct(&.{ scratch_rows, @max(attention_width, hidden), 4, @sizeOf(f32) }) catch
        return error.ResourceLimitExceeded;
    const logits_scratch = checkedProduct(&.{ vocab, @max(1, verification.rows), @sizeOf(f32) }) catch
        return error.ResourceLimitExceeded;
    const activation_scratch = std.math.add(usize, hidden_scratch, attn_scratch) catch
        return error.ResourceLimitExceeded;
    const base_scratch_bytes = std.math.add(usize, activation_scratch, logits_scratch) catch
        return error.ResourceLimitExceeded;
    // CUDA Gemma4 prefill enqueues layer temporaries asynchronously. Until the
    // allocator exposes an admission-grade physical high-water, budget one
    // maximum FFN activation per layer: a measured 2051-row E2B prefill
    // otherwise underestimates scratch by roughly 2 GiB and forces a device
    // synchronization to drain deferred frees. This envelope is deliberately
    // CUDA/Gemma/PLE-specific so it does not undo the independently qualified
    // Metal chunk policy.
    const cuda_deferred_activation_scratch = if (backend == .cuda and
        config.family == .gemma and config.hasPle())
    blk: {
        var max_intermediate: usize = 0;
        for (0..@as(usize, @intCast(config.num_hidden_layers))) |layer| {
            max_intermediate = @max(
                max_intermediate,
                @as(usize, @intCast(config.intermediateSize(layer))),
            );
        }
        break :blk checkedProduct(&.{
            scratch_rows,
            max_intermediate,
            @as(usize, @intCast(config.num_hidden_layers)),
            @sizeOf(f32),
        }) catch return error.ResourceLimitExceeded;
    } else 0;
    const scratch_bytes = std.math.add(
        usize,
        base_scratch_bytes,
        std.math.add(
            usize,
            std.math.add(usize, cuda_deferred_activation_scratch, try gptRecurrentBackendStateBytes(backend, config)) catch return error.ResourceLimitExceeded,
            if (backend == .native) @import("../../execution/recurrent_state_admission.zig").NativeHostState.requiredBytes(config) catch return error.ResourceLimitExceeded else 0,
        ) catch return error.ResourceLimitExceeded,
    ) catch return error.ResourceLimitExceeded;

    const replay_capacity = if (kv_dtype == .f16 or kv_dtype == .polar4 or kv_dtype == .turbo3)
        platform.env.getenvUsize("ANTFLY_INFERENCE_CUDA_CAPTURE_FORCE_KV_CAPACITY") orelse 0
    else
        0;
    const view_metadata_bytes = @import("../kv/view_metadata.zig").hostBytes(@max(total_tokens, replay_capacity), generation_kv_page_size_tokens, false) catch return error.ResourceLimitExceeded;
    // Both canonical KV owners retain their prepared deltas until the paired
    // table/total/view publication completes. Their real temporary ID spills
    // coexist with the state-owned view history and each other. A full prompt
    // can now use the same transaction, so bound the larger of a prompt
    // publication and one generated burst; they never prepare simultaneously.
    const owner_spill_bytes = @import("../kv/writable_blocks.zig").spillHostBytes(total_tokens, @max(prompt_tokens, max_tokens), replay_capacity, generation_kv_page_size_tokens, false) catch return error.ResourceLimitExceeded;
    const paired_spill_bytes = std.math.mul(usize, 2, owner_spill_bytes) catch return error.ResourceLimitExceeded;
    const kv_metadata = std.math.add(usize, view_metadata_bytes, paired_spill_bytes) catch return error.ResourceLimitExceeded;
    // A declined CUDA reduction exports the full logits while the tensor is live.
    const exported_logits = if (backend == .cuda and verification.rows > 1) logits_scratch else 0;
    const verification_host = std.math.add(usize, verification.host_bytes, exported_logits) catch return error.ResourceLimitExceeded;
    const host_metadata_bytes = std.math.add(usize, kv_metadata, verification_host) catch return error.ResourceLimitExceeded;

    return .{
        .host_metadata_bytes = host_metadata_bytes,
        .prompt_tokens = prompt_tokens,
        .retained_tokens = retained_tokens,
        .kv_bytes = kv_bytes,
        .kv_tier = switch (backend) {
            .native => .host,
            .metal, .cuda => .backend,
        },
        .scratch_bytes = scratch_bytes,
        .scratch_tier = switch (backend) {
            .native => .host,
            .metal, .cuda => .backend,
        },
    };
}

pub const GptGenerationBudgetComponent = struct {
    verification: VerificationWorkspace = .{},
    backend: kv_pool.BackendKind,
    kv_dtype: kv_pool.KvDType,
    config: gpt_mod.Config,
    kv_capacity_policy: GenerationKvCapacityPolicy = .full_history,
    /// Per-session credit already charged to the resident model lease. These
    /// bounds constrain chunk selection independently of the process envelope.
    /// Null means ordinary admission; zero capacity provides no workspace.
    workspace_capacity: ?AdmissionAmounts = null,
    /// Host graph preparation for a managed executable owns page geometry,
    /// while the executable's own admission owns the actual KV storage.
    backend_owns_kv: bool = false,
    /// A persisted prefill executable has one exact prompt shape; reducing
    /// chunk rows would select a different executable, not a smaller workspace.
    fixed_prefill_shape: bool = false,
    /// Full-prompt F32 embedding planes live independently of bounded layer
    /// activations. Callers describe preparation's real retained/staging peak.
    prompt_input_copies: u8 = 0,
    host_prompt_input_copies: u8 = 0,

    /// Automatic allowances beside model residency, never upfront reservations.
    /// Operator overrides and physical/process checks remain authoritative.
    pub fn fullWindowBudgetFloor(self: @This(), context_tokens: usize, chunk_rows: usize, backend_residency_bytes: usize, auxiliary: Limits) !Limits {
        if (context_tokens < 2 or context_tokens > self.config.max_position_embeddings) return error.InvalidModelConfig;
        const footprint = try self.estimate(context_tokens - 1, 1, chunk_rows);
        const host = try std.math.add(usize, footprint.host_input_bytes, footprint.host_metadata_bytes);
        const backend = try std.math.add(usize, backend_residency_bytes, try std.math.add(usize, footprint.kv_bytes, footprint.scratch_bytes));
        return .{
            .host_limit_bytes = try std.math.add(usize, auxiliary.host_limit_bytes, host),
            .backend_limit_bytes = try std.math.add(usize, auxiliary.backend_limit_bytes, backend),
            .combined_limit_bytes = try std.math.add(usize, auxiliary.combined_limit_bytes, try std.math.add(usize, host, backend)),
            .kv_limit_bytes = @max(auxiliary.kv_limit_bytes, footprint.kv_bytes),
            .scratch_limit_bytes = try std.math.add(usize, auxiliary.scratch_limit_bytes, try std.math.add(usize, host, footprint.scratch_bytes)),
        };
    }

    pub fn estimate(self: @This(), prompt_tokens: usize, max_tokens: usize, chunk: usize) !Estimate {
        var result = try estimateGptGenerationWithVerification(self.backend, self.kv_dtype, self.config, prompt_tokens, max_tokens, chunk, self.kv_capacity_policy, self.verification);
        if (self.backend == .native and self.backend_owns_kv) result.kv_bytes = 0;
        if (self.prompt_input_copies != 0 or self.host_prompt_input_copies != 0) {
            const input_bytes = checkedProduct(&.{ prompt_tokens, self.config.hidden_size, @sizeOf(f32) }) catch return error.ResourceLimitExceeded;
            const resident_inputs = std.math.mul(usize, input_bytes, self.prompt_input_copies) catch return error.ResourceLimitExceeded;
            result.scratch_bytes = std.math.add(usize, result.scratch_bytes, resident_inputs) catch return error.ResourceLimitExceeded;
            result.host_input_bytes = std.math.mul(usize, input_bytes, self.host_prompt_input_copies) catch return error.ResourceLimitExceeded;
        }
        return result;
    }

    fn reserveEstimate(self: @This(), budget: *RunBudget, estimated: Estimate) !void {
        if (self.workspace_capacity) |capacity| {
            if (estimated.kv_tier == .backend and estimated.kv_bytes > capacity.backend_kv_bytes) {
                budget.recordDenial(.workspace_kv, .{ .kind = .kv, .tier = .backend, .bytes = estimated.kv_bytes }, 0, estimated.kv_bytes, capacity.backend_kv_bytes);
                return error.MemoryBudgetExceeded;
            }
            if (estimated.scratch_tier == .backend and estimated.scratch_bytes > capacity.backend_scratch_bytes) {
                budget.recordDenial(.workspace_scratch, .{ .kind = .scratch, .tier = .backend, .bytes = estimated.scratch_bytes }, 0, estimated.scratch_bytes, capacity.backend_scratch_bytes);
                return error.MemoryBudgetExceeded;
            }
        }
        try budget.reserveEstimate(estimated);
    }
};

pub const GptGenerationPrefillAdmission = struct {
    max_chunk_rows: usize,
    max_scratch_bytes: usize,
};

/// Reserves target and optional draft generation memory at the largest chunk
/// that fits. Failed attempts are isolated, so only the selected geometry is
/// committed to the caller's budget.
pub fn reserveGptGenerationAtLargestChunk(
    budget: *RunBudget,
    components: []const GptGenerationBudgetComponent,
    prompt_tokens: usize,
    max_tokens: usize,
    chunk_ceiling: usize,
) !usize {
    return (try reserveGptGenerationPrefill(
        budget,
        components,
        prompt_tokens,
        max_tokens,
        chunk_ceiling,
    )).max_chunk_rows;
}

/// Reserve generation resources and return the complete metadata needed to
/// fingerprint an immutable prefill plan. `max_scratch_bytes` is the request's
/// incremental scratch reservation, excluding reservations already present on
/// the supplied run budget.
pub fn reserveGptGenerationPrefill(
    budget: *RunBudget,
    components: []const GptGenerationBudgetComponent,
    prompt_tokens: usize,
    max_tokens: usize,
    chunk_ceiling: usize,
) !GptGenerationPrefillAdmission {
    const scratch_before = budget.scratchTotalBytes();
    var fixed_shape = false;
    for (components) |component| fixed_shape = fixed_shape or component.fixed_prefill_shape;
    var chunk = if (fixed_shape) @max(prompt_tokens, 1) else @max(chunk_ceiling, 1);
    while (true) {
        var trial = budget.*;
        var failed = false;
        for (components) |component| {
            component.reserveEstimate(&trial, try component.estimate(prompt_tokens, max_tokens, chunk)) catch |err| {
                if (err != error.MemoryBudgetExceeded) return err;
                failed = true;
                break;
            };
        }
        if (!failed) {
            const selected_scratch = trial.scratchTotalBytes() -| scratch_before;
            budget.* = trial;
            return .{
                .max_chunk_rows = chunk,
                .max_scratch_bytes = selected_scratch,
            };
        }
        if (chunk <= 32 or fixed_shape) {
            const denial_count = trial.denials;
            const last_denial = trial.last_denial;
            budget.denials = denial_count;
            budget.last_denial = last_denial;
            return error.MemoryBudgetExceeded;
        }
        const power_of_two_ceiling = std.math.ceilPowerOfTwo(usize, chunk) catch chunk;
        chunk = @max(power_of_two_ceiling / 2, 32);
    }
}

fn alignForwardChecked(value: usize, alignment: usize) !usize {
    std.debug.assert(std.math.isPowerOfTwo(alignment));
    return (try std.math.add(usize, value, alignment - 1)) & ~(alignment - 1);
}

fn estimateMaxHeadDim(config: gpt_mod.Config) EstimateError!u32 {
    if (config.family != .deepseek_v4) return config.maxHeadDim();

    const base_head_dim = if (config.attention_head_dim > 0)
        config.attention_head_dim
    else
        config.hidden_size / config.num_attention_heads;
    const kv_lora: usize = if (config.deepseek_v4_kv_lora_rank > 0)
        config.deepseek_v4_kv_lora_rank
    else if (base_head_dim > config.deepseek_v4_qk_rope_head_dim)
        base_head_dim - config.deepseek_v4_qk_rope_head_dim
    else
        0;
    const width = std.math.add(usize, kv_lora, config.deepseek_v4_qk_rope_head_dim) catch
        return error.ResourceLimitExceeded;
    if (width > 0) {
        return std.math.cast(u32, width) orelse error.ResourceLimitExceeded;
    }
    const fallback = std.math.mul(
        usize,
        @as(usize, config.effectiveKVHeads()),
        @as(usize, base_head_dim),
    ) catch return error.ResourceLimitExceeded;
    return std.math.cast(u32, fallback) orelse error.ResourceLimitExceeded;
}

fn checkedProduct(values: []const usize) !usize {
    var result: usize = 1;
    for (values) |value| result = try std.math.mul(usize, result, value);
    return result;
}

test "linux meminfo parser uses MemAvailable and converts KiB" {
    const info = parseLinuxMemInfo(
        \\MemTotal:       16777216 kB
        \\MemFree:         1048576 kB
        \\MemAvailable:    4194304 kB
        \\Buffers:          131072 kB
        \\Cached:          2097152 kB
        \\
    ) orelse return error.TestExpectedEqual;
    try std.testing.expectEqual(gib(16), info.total_bytes);
    try std.testing.expectEqual(@as(?usize, gib(4)), info.available_bytes);
}

test "linux meminfo parser has a conservative legacy availability fallback" {
    const info = parseLinuxMemInfo(
        \\MemTotal:        8388608 kB
        \\MemFree:          524288 kB
        \\Buffers:          131072 kB
        \\Cached:          1048576 kB
        \\SReclaimable:     262144 kB
        \\Shmem:            131072 kB
        \\
    ) orelse return error.TestExpectedEqual;
    try std.testing.expectEqual(gib(8), info.total_bytes);
    try std.testing.expectEqual(@as(?usize, 1792 * 1024 * 1024), info.available_bytes);
}

test "cgroup memory stat parser uses hierarchical inactive file cache" {
    const stat =
        \\anon 1048576
        \\file 8388608
        \\inactive_file 4194304
        \\total_inactive_file 6291456
        \\
    ;
    try std.testing.expectEqual(
        @as(?usize, 4194304),
        parseCgroupInactiveFileBytes(stat, .v2),
    );
    try std.testing.expectEqual(
        @as(?usize, 6291456),
        parseCgroupInactiveFileBytes(stat, .v1),
    );
    try std.testing.expectEqual(
        @as(?usize, 4194304),
        parseCgroupInactiveFileBytes("inactive_file 4194304\n", .v1),
    );
}

test "cgroup paths and limits constrain host memory" {
    const paths = parseCgroupPaths(
        \\0::/system.slice/antfly.service
        \\7:cpu,cpuacct:/system.slice/antfly.service
        \\6:memory:/production/antfly
        \\
    );
    try std.testing.expectEqualStrings("/system.slice/antfly.service", paths.v2.?);
    try std.testing.expectEqualStrings("/production/antfly", paths.v1_memory.?);
    const dotted = parseCgroupPaths(
        \\0::/system.slice/worker..scope
        \\
    );
    try std.testing.expectEqualStrings("/system.slice/worker..scope", dotted.v2.?);
    try std.testing.expect(parseCgroupPaths("0::/safe/../escape\n").v2 == null);

    const effective = applyCgroupMemoryInfo(
        .{ .total_bytes = gib(64), .available_bytes = gib(32) },
        .{ .limit_bytes = gib(16), .current_bytes = gib(12) },
    );
    try std.testing.expectEqual(gib(16), effective.total_bytes);
    try std.testing.expectEqual(@as(?usize, gib(4)), effective.available_bytes);

    const v1_unlimited = applyCgroupMemoryInfo(
        .{ .total_bytes = gib(64), .available_bytes = gib(32) },
        .{ .limit_bytes = std.math.maxInt(usize) - 4095, .current_bytes = gib(12) },
    );
    try std.testing.expectEqual(gib(64), v1_unlimited.total_bytes);
    try std.testing.expectEqual(@as(?usize, gib(32)), v1_unlimited.available_bytes);
}

test "cgroup mountinfo resolves controller roots and escaped mount paths" {
    var mounts = CgroupMounts{};
    parseCgroupMountInfoLine(
        "36 29 0:32 /kubepods.slice /run/antfly\\040cg rw,nosuid,nodev - cgroup2 cgroup rw",
        &mounts,
    );
    parseCgroupMountInfoLine(
        "44 29 0:40 /production /run/cgroup/memory rw - cgroup memory rw,memory",
        &mounts,
    );

    try std.testing.expect(mounts.v2.valid());
    try std.testing.expectEqualStrings("/kubepods.slice", mounts.v2.root());
    try std.testing.expectEqualStrings("/run/antfly cg", mounts.v2.mountPoint());
    try std.testing.expect(mounts.v1_memory.valid());
    try std.testing.expectEqualStrings("/production", mounts.v1_memory.root());
    try std.testing.expectEqualStrings("/run/cgroup/memory", mounts.v1_memory.mountPoint());
    try std.testing.expectEqualStrings(
        "/pod-a/container-b",
        cgroupPathRelativeToMount(
            "/kubepods.slice/pod-a/container-b",
            mounts.v2.root(),
        ).?,
    );
    try std.testing.expectEqualStrings(
        "/",
        cgroupPathRelativeToMount("/", mounts.v2.root()).?,
    );
    var path_buffer: [std.fs.max_path_bytes]u8 = undefined;
    try std.testing.expectEqualStrings(
        "/run/antfly cg/pod-a/container-b",
        cgroupDirectoryPath(
            &path_buffer,
            mounts.v2.mountPoint(),
            "/pod-a/container-b",
        ).?,
    );
}

test "canonical cgroup probe rejects ancestor-only subtree matches" {
    try std.testing.expect(!canonicalCgroupProbeIsAuthoritative(.{
        .info = .{ .limit_bytes = gib(8), .current_bytes = gib(6) },
        .leaf_present = false,
    }));
    try std.testing.expect(canonicalCgroupProbeIsAuthoritative(.{
        .info = .{ .limit_bytes = gib(2), .current_bytes = gib(1) },
        .leaf_present = true,
    }));
    try std.testing.expect(canonicalCgroupProbeIsAuthoritative(.{
        .info = .{},
        .leaf_present = true,
    }));
}

test "cgroup mount candidates ignore ancestor-only probes" {
    var result = CgroupMemoryInfo{};
    const ancestor_only = CgroupHierarchyProbe{
        .info = .{
            .limit_bytes = gib(8),
            .current_bytes = gib(6),
            .available_bytes = gib(2),
        },
        .leaf_present = false,
    };
    mergeAuthoritativeCgroupProbe(&result, ancestor_only);
    try std.testing.expectEqual(@as(?usize, null), result.limit_bytes);
    try std.testing.expectEqual(@as(?usize, null), result.available_bytes);

    mergeCgroupMemoryInfo(&result, .{
        .limit_bytes = gib(2),
        .current_bytes = gib(1),
        .available_bytes = gib(1),
    });
    mergeCgroupMemoryInfo(&result, .{
        .limit_bytes = gib(4),
        .current_bytes = gib(1),
        .available_bytes = gib(3),
    });
    try std.testing.expectEqual(@as(?usize, gib(2)), result.limit_bytes);
    try std.testing.expectEqual(@as(?usize, gib(1)), result.available_bytes);
}

test "cgroup hierarchy uses finite parent limit beneath unlimited leaf" {
    var hierarchy = CgroupMemoryInfo{};
    // A v2 "max" leaf is represented as null and must not stop the ancestor walk.
    accumulateCgroupLevel(&hierarchy, null, gib(3), null);
    accumulateCgroupLevel(&hierarchy, gib(8), gib(6), null);
    accumulateCgroupLevel(&hierarchy, gib(16), gib(10), null);

    try std.testing.expectEqual(@as(?usize, gib(8)), hierarchy.limit_bytes);
    try std.testing.expectEqual(@as(?usize, gib(2)), hierarchy.available_bytes);
    const effective = applyCgroupMemoryInfo(
        .{ .total_bytes = gib(64), .available_bytes = gib(32) },
        hierarchy,
    );
    try std.testing.expectEqual(gib(8), effective.total_bytes);
    try std.testing.expectEqual(@as(?usize, gib(2)), effective.available_bytes);
}

test "cgroup availability includes only reclaimable inactive file cache" {
    var hierarchy = CgroupMemoryInfo{};
    accumulateCgroupLevel(
        &hierarchy,
        gib(64),
        gib(47),
        gib(30),
    );
    try std.testing.expectEqual(@as(?usize, gib(47)), hierarchy.available_bytes);

    const effective = applyCgroupMemoryInfo(
        .{ .total_bytes = gib(128), .available_bytes = gib(80) },
        hierarchy,
    );
    try std.testing.expectEqual(gib(64), effective.total_bytes);
    try std.testing.expectEqual(@as(?usize, gib(47)), effective.available_bytes);

    var saturated = CgroupMemoryInfo{};
    accumulateCgroupLevel(&saturated, gib(8), gib(7), gib(12));
    try std.testing.expectEqual(@as(?usize, gib(8)), saturated.available_bytes);
}

test "live memory headroom scales down for constrained containers" {
    try std.testing.expectEqual(gib(1), liveHostMemoryHeadroom(gib(2)));
    try std.testing.expectEqual(gib(2), liveHostMemoryHeadroom(gib(4)));
    try std.testing.expectEqual(gib(3), liveHostMemoryHeadroom(gib(6)));
    try std.testing.expectEqual(gib(4), liveHostMemoryHeadroom(gib(8)));
    try std.testing.expectEqual(gib(6), liveHostMemoryHeadroom(gib(12)));
    try std.testing.expectEqual(gib(24), liveHostMemoryHeadroom(gib(128)));

    try checkLiveHostMemoryWithInfo(
        .{ .total_bytes = gib(2), .available_bytes = gib(2) },
        mib(128),
    );
    try checkLiveHostMemoryWithInfo(
        .{ .total_bytes = gib(2), .available_bytes = gib(1) },
        mib(128),
    );
}

test "Linux forwarded host total preserves physical availability with reclaimable file cache" {
    // 32K standalone baseline completed, but preparation's 4,160,749,568-byte
    // request was rejected against a fictitious 2.46 GB session-cgroup budget.
    // The contemporaneous physical sample still had 8.52 GB available.
    const sample: LinuxSystemMemorySample = .{
        .info = .{ .total_bytes = 16_779_538_432, .available_bytes = 8_515_379_200 },
        .cgroup = .{ .leaf_working_set_bytes = 11_865_763_840 },
    };
    const live = applyLinuxProcessMemoryLimit(sample, 16_779_538_432, .host).?;
    try std.testing.expectEqual(sample.info.?.available_bytes, live.available_bytes);
    try std.testing.expectEqual(LiveAdmissionPolicy.dynamic_pressure, live.live_admission_policy);
    try std.testing.expectEqual(@as(usize, 4_257_689_600), liveHostAdmissionReserve(live));
    try checkLiveHostMemoryWithInfo(live, 4_160_749_568);
    try std.testing.expectError(error.ResourceTemporarilyUnavailable, checkLiveHostMemoryWithInfo(live, 4_257_689_601));
}

test "Linux forwarded host total cannot bypass finite cgroup or host pressure" {
    const host: SystemMemoryInfo = .{ .total_bytes = gib(16), .available_bytes = gib(10) };
    const cgroup: CgroupMemoryInfo = .{
        .limit_bytes = gib(8),
        .available_bytes = gib(2),
        .leaf_working_set_bytes = gib(1),
    };
    // A tighter ancestor can appear after the outer runtime resolves host RAM.
    const bounded = applyLinuxProcessMemoryLimit(.{ .info = applyCgroupMemoryInfo(host, cgroup), .cgroup = cgroup }, gib(16), .host).?;
    try std.testing.expectEqual(gib(8), bounded.total_bytes);
    try std.testing.expectEqual(@as(?usize, gib(2)), bounded.available_bytes);
    try std.testing.expectEqual(LiveAdmissionPolicy.dynamic_pressure, bounded.live_admission_policy);
    try std.testing.expectError(error.ResourceTemporarilyUnavailable, checkLiveHostMemoryWithInfo(bounded, gib(1) + 1));
    const pressure = applyLinuxProcessMemoryLimit(.{
        .info = .{ .total_bytes = gib(16), .available_bytes = mib(512) },
        .cgroup = .{ .leaf_working_set_bytes = gib(1) },
    }, gib(16), .host).?;
    try std.testing.expectError(error.ResourceTemporarilyUnavailable, checkLiveHostMemoryWithInfo(pressure, 1));
}

test "Linux process envelopes retain usage accounting and require host evidence to bypass it" {
    const sample: LinuxSystemMemorySample = .{
        .info = .{ .total_bytes = gib(16), .available_bytes = gib(10) },
        .cgroup = .{ .leaf_working_set_bytes = gib(12) },
    };
    for ([_]ProcessMemoryLimitProvenance{ .explicit, .cgroup_v1, .cgroup_v2, .automatic }) |provenance| {
        const live = applyLinuxProcessMemoryLimit(sample, gib(16), provenance).?;
        try std.testing.expectEqual(@as(?usize, gib(4)), live.available_bytes);
        try std.testing.expectEqual(if (provenance == .explicit) LiveAdmissionPolicy.explicit_process_envelope else LiveAdmissionPolicy.dynamic_pressure, live.live_admission_policy);
    }
    const smaller = applyLinuxProcessMemoryLimit(sample, gib(14), .host).?;
    try std.testing.expectEqual(@as(?usize, gib(2)), smaller.available_bytes);
    const missing = applyLinuxProcessMemoryLimit(.{ .cgroup = sample.cgroup }, gib(16), .host).?;
    try std.testing.expectEqual(@as(?usize, gib(4)), missing.available_bytes);
}

test "explicit process envelope charges leaf cgroup working set" {
    const info = applyProcessMemoryLimit(
        .{
            .total_bytes = gib(64),
            .available_bytes = gib(40),
            .availability_basis = .mem_available,
        },
        gib(14),
        gib(3),
        .explicit,
    );
    try std.testing.expectEqual(gib(14), info.total_bytes);
    try std.testing.expectEqual(@as(?usize, gib(11)), info.available_bytes);
    try std.testing.expectEqual(
        LiveAdmissionPolicy.explicit_process_envelope,
        info.live_admission_policy,
    );

    const saturated = applyProcessMemoryLimit(info, gib(14), gib(20), .explicit);
    try std.testing.expectEqual(@as(?usize, 0), saturated.available_bytes);

    const clamped = applyProcessMemoryLimit(
        .{ .total_bytes = gib(8), .available_bytes = gib(6) },
        gib(14),
        gib(2),
        .explicit,
    );
    try std.testing.expectEqual(gib(8), clamped.total_bytes);
    try std.testing.expectEqual(@as(?usize, gib(6)), clamped.available_bytes);
    try std.testing.expectEqual(
        LiveAdmissionPolicy.dynamic_pressure,
        clamped.live_admission_policy,
    );

    const host_pressure = applyProcessMemoryLimit(
        .{
            .total_bytes = gib(64),
            .available_bytes = gib(2),
            .availability_basis = .mem_available,
        },
        gib(14),
        gib(3),
        .explicit,
    );
    try std.testing.expectEqual(@as(?usize, gib(2)), host_pressure.available_bytes);
    try std.testing.expectEqual(
        LiveAdmissionPolicy.dynamic_pressure,
        host_pressure.live_admission_policy,
    );
    try std.testing.expectEqual(gib(1), liveHostAdmissionReserve(host_pressure));
}

test "process snapshot charges explicit envelope without cgroup usage" {
    const detected = SystemMemoryInfo{
        .total_bytes = gib(64),
        .available_bytes = gib(40),
        .availability_basis = .macos_memory_pressure,
    };
    // Keep every platform's preferred pressure field equal so this test covers
    // the snapshot-to-envelope wiring independent of the test host OS.
    const snapshot = platform.process_memory.Stats{
        .available = true,
        .resident_bytes = gib(3),
        .anonymous_bytes = gib(3),
        .private_dirty_bytes = gib(3),
        .footprint_bytes = gib(3),
    };
    const live = applyOptionalProcessMemoryLimitWithProcessSnapshot(
        detected,
        gib(14),
        .explicit,
        snapshot,
    ).?;
    try std.testing.expectEqual(gib(14), live.total_bytes);
    try std.testing.expectEqual(@as(?usize, gib(11)), live.available_bytes);
    try std.testing.expectEqual(
        LiveAdmissionPolicy.explicit_process_envelope,
        live.live_admission_policy,
    );
    try std.testing.expectEqual(mib(512), liveHostAdmissionReserve(live));

    const unavailable = applyOptionalProcessMemoryLimitWithProcessSnapshot(
        detected,
        gib(14),
        .explicit,
        .{},
    ).?;
    try std.testing.expectEqual(@as(?usize, 0), unavailable.available_bytes);
    try std.testing.expectEqual(
        LiveAdmissionPolicy.explicit_process_envelope,
        unavailable.live_admission_policy,
    );
    try std.testing.expectError(
        error.ResourceTemporarilyUnavailable,
        checkLiveHostMemoryWithInfo(unavailable, 1),
    );
}

test "process envelope provenance preserves automatic cgroup pressure policy" {
    const detected = SystemMemoryInfo{
        .total_bytes = gib(8),
        .available_bytes = gib(4),
        .availability_basis = .mem_available,
    };

    const automatic_cgroup = applyProcessMemoryLimit(detected, gib(8), gib(4), .cgroup_v2);
    try std.testing.expectEqual(gib(4), automatic_cgroup.available_bytes.?);
    try std.testing.expectEqual(
        LiveAdmissionPolicy.dynamic_pressure,
        automatic_cgroup.live_admission_policy,
    );
    try std.testing.expectEqual(gib(2), liveHostAdmissionReserve(automatic_cgroup));

    const explicit = applyProcessMemoryLimit(detected, gib(8), gib(4), .explicit);
    try std.testing.expectEqual(
        LiveAdmissionPolicy.explicit_process_envelope,
        explicit.live_admission_policy,
    );
    try std.testing.expectEqual(mib(512), liveHostAdmissionReserve(explicit));

    // The outer resolver carries the cgroup source and its concrete effective
    // limit when a larger explicit value was clamped by memory.max.
    const clamped = applyProcessMemoryLimit(detected, gib(8), gib(4), .cgroup_v2);
    try std.testing.expectEqual(gib(8), clamped.total_bytes);
    try std.testing.expectEqual(
        LiveAdmissionPolicy.dynamic_pressure,
        clamped.live_admission_policy,
    );
    try std.testing.expectEqual(gib(2), liveHostAdmissionReserve(clamped));
}

test "explicit Linux envelope does not double reserve bounded availability" {
    // Reproduce the full-E2E runner after earlier models were evicted. The
    // 13,000 MiB process envelope has 4,253 MiB left after charging the leaf
    // working set. Gemma's measured 3,387 MiB construction peak fits
    // while retaining the 512 MiB emergency reserve; reserving half of the
    // already-bounded availability incorrectly rejected it.
    const info = applyProcessMemoryLimit(
        .{
            .total_bytes = 67_428_634_624,
            .available_bytes = 17_917_997_056,
            .availability_basis = .mem_available,
        },
        mib(13_000),
        9_171_787_776,
        .explicit,
    );
    try std.testing.expectEqual(@as(?usize, 4_459_700_224), info.available_bytes);
    try std.testing.expectEqual(mib(512), liveHostAdmissionReserve(info));
    try checkLiveHostMemoryWithInfo(info, 3_551_851_480);
    var controller = AdmissionController{};
    const load_reservation = try controller.tryReserveLiveCapacityWithInfo(3_551_851_480, info);
    try std.testing.expectEqual(@as(usize, 4_459_700_224 - mib(512)), controller.live_capacity_bytes);
    controller.releaseLiveReservation(load_reservation);
    try std.testing.expectError(
        error.ResourceTemporarilyUnavailable,
        checkLiveHostMemoryWithInfo(info, 4_459_700_224 - mib(512) + 1),
    );

    // The same run later observed 399 MiB free inside its old 13,000 MiB
    // envelope after Gemma became resident, causing a 9 MiB run allocation to
    // fail closed. The calibrated 14,000 MiB process envelope leaves 1,399 MiB
    // at that exact working set, so request-local scratch fits without
    // weakening the emergency reserve.
    const post_load = applyProcessMemoryLimit(
        .{
            .total_bytes = 67_428_634_624,
            .available_bytes = 17_917_997_056,
            .availability_basis = .mem_available,
        },
        mib(14_000),
        13_212_901_376,
        .explicit,
    );
    try std.testing.expectEqual(@as(?usize, 1_467_162_624), post_load.available_bytes);
    try std.testing.expectEqual(mib(512), liveHostAdmissionReserve(post_load));
    try checkLiveHostMemoryWithInfo(post_load, 9_699_328);
    const run_reservation = try controller.tryReserveLiveCapacityWithInfo(9_699_328, post_load);
    controller.releaseLiveReservation(run_reservation);
}

test "cgroup working set excludes only bounded inactive file pages" {
    try std.testing.expectEqual(gib(7), cgroupWorkingSetBytes(gib(12), gib(5)));
    try std.testing.expectEqual(@as(usize, 0), cgroupWorkingSetBytes(gib(2), gib(3)));
    try std.testing.expectEqual(gib(2), cgroupWorkingSetBytes(gib(2), null));
}

test "cgroup probe merge keeps raw and working-set samples coherent" {
    var merged = CgroupMemoryInfo{
        .leaf_current_bytes = gib(12),
        .leaf_working_set_bytes = gib(7),
    };
    mergeCgroupMemoryInfo(&merged, .{ .leaf_current_bytes = gib(9) });
    try std.testing.expectEqual(@as(?usize, gib(9)), merged.leaf_current_bytes);
    try std.testing.expectEqual(@as(?usize, null), merged.leaf_working_set_bytes);
}

test "explicit process envelope remains authoritative without a host probe" {
    const live = applyOptionalProcessMemoryLimit(null, gib(14), gib(3), .explicit).?;
    try std.testing.expectEqual(gib(14), live.total_bytes);
    try std.testing.expectEqual(@as(?usize, gib(11)), live.available_bytes);
    try std.testing.expectEqual(
        LiveAdmissionPolicy.explicit_process_envelope,
        live.live_admission_policy,
    );

    const unmeasured = applyOptionalProcessMemoryLimit(null, gib(14), null, .explicit).?;
    try std.testing.expectEqual(@as(?usize, 0), unmeasured.available_bytes);
    try std.testing.expectEqual(
        LiveAdmissionPolicy.explicit_process_envelope,
        unmeasured.live_admission_policy,
    );

    const stable = stableMemoryInfoForLimit(null, gib(14)).?;
    try std.testing.expectEqual(gib(14), stable.total_bytes);
    try std.testing.expectEqual(@as(?usize, gib(14)), stable.available_bytes);
    try std.testing.expect(stableMemoryInfoForLimit(null, 0) == null);
}

test "Linux live admission admits the CI model under shared-host pressure" {
    // Reproduce the failing runner sample exactly: the old live gate retained
    // the full 15.7 GiB node headroom a second time, leaving only 1.0 GiB for a
    // 3.96 GiB model despite 16.7 GiB being available.
    const info = SystemMemoryInfo{
        .total_bytes = 67_428_634_624,
        .available_bytes = 17_917_997_056,
        .availability_basis = .mem_available,
    };

    try std.testing.expectEqual(@as(usize, 8_958_998_528), liveHostAdmissionReserve(info));
    try checkLiveHostMemoryWithInfo(info, 4_248_561_560);
    try std.testing.expectError(
        error.ResourceTemporarilyUnavailable,
        checkLiveHostMemoryWithInfo(info, 8_958_998_529),
    );

    const later_request = SystemMemoryInfo{
        .total_bytes = info.total_bytes,
        // Reproduce the same runner after the model is resident. The prior
        // policy reserved this entire sample and rejected even 3.4 MiB of
        // request scratch despite 5.4 GiB remaining available.
        .available_bytes = 5_775_224_832,
        .availability_basis = .mem_available,
    };
    try std.testing.expectEqual(@as(usize, 2_887_612_416), liveHostAdmissionReserve(later_request));
    try checkLiveHostMemoryWithInfo(later_request, 3_358_720);

    const emergency_pressure = SystemMemoryInfo{
        .total_bytes = info.total_bytes,
        .available_bytes = mib(512),
        .availability_basis = .mem_available,
    };
    try std.testing.expectEqual(mib(512), liveHostAdmissionReserve(emergency_pressure));
    try std.testing.expectError(
        error.ResourceTemporarilyUnavailable,
        checkLiveHostMemoryWithInfo(emergency_pressure, 1),
    );
}

test "macOS live admission does not double reserve stable node headroom" {
    const info = SystemMemoryInfo{
        .total_bytes = gib(36),
        // Raw free (which includes speculative) + inactive pages observed on a
        // healthy host.
        // The full stable node headroom is 9 GiB, but macOS still reported
        // normal pressure because compressed memory remained reclaimable.
        .available_bytes = mib(8480),
        .availability_basis = .macos_reclaimable_pages,
    };

    try std.testing.expectEqual(mib(7328), liveHostAdmissionReserve(info));
    try checkLiveHostMemoryWithInfo(info, mib(256));

    var controller = AdmissionController{};
    _ = try controller.tryReserveLiveCapacityWithInfo(mib(256), info);
    try std.testing.expectEqual(mib(1152), controller.live_capacity_bytes);
    controller.releaseLiveReservation(mib(256));
}

test "macOS live admission counts memory other processes occupy toward the node headroom" {
    // A 36 GiB Mac with 24 GB available before a 21 GB load: others occupy
    // more than the 9 GiB node headroom, so only the grace window stays back.
    const total = gib(36);
    const before_load: SystemMemoryInfo = .{ .total_bytes = total, .available_bytes = 24_000_000_000, .availability_basis = .macos_memory_pressure, .process_footprint_bytes = mib(300) };
    try std.testing.expectEqual(macosLiveAdmissionGrace(total), liveHostAdmissionReserve(before_load));
    try checkLiveHostMemoryWithInfo(before_load, 21_000_000_000);
    // Without the footprint the full headroom stays back and the load is refused.
    var unmeasured = before_load;
    unmeasured.process_footprint_bytes = null;
    try std.testing.expectError(error.ResourceTemporarilyUnavailable, checkLiveHostMemoryWithInfo(unmeasured, 21_000_000_000));
    // Others occupying 4 GiB leave 5 GiB of the headroom unused: that stays back.
    const quiet: SystemMemoryInfo = .{ .total_bytes = total, .available_bytes = gib(31), .availability_basis = .macos_memory_pressure, .process_footprint_bytes = gib(1) };
    try std.testing.expectEqual(gib(5), liveHostAdmissionReserve(quiet));
    // This process holding most of the memory does not count as others: the
    // headroom the others have not used stays back.
    const loaded: SystemMemoryInfo = .{ .total_bytes = total, .available_bytes = gib(8), .availability_basis = .macos_memory_pressure, .process_footprint_bytes = gib(22) };
    try std.testing.expectEqual(gib(3), liveHostAdmissionReserve(loaded));
    // Scarcity keeps the emergency reserve.
    const scarce: SystemMemoryInfo = .{ .total_bytes = total, .available_bytes = mib(640), .availability_basis = .macos_reclaimable_pages, .process_footprint_bytes = gib(20) };
    try std.testing.expectEqual(mib(512), liveHostAdmissionReserve(scarce));
}

test "macOS live admission bounds grace capacity for large loads" {
    const info = SystemMemoryInfo{
        .total_bytes = gib(36),
        .available_bytes = mib(8480),
        .availability_basis = .macos_reclaimable_pages,
    };

    try checkLiveHostMemoryWithInfo(info, mib(1152));
    try std.testing.expectError(
        error.ResourceTemporarilyUnavailable,
        checkLiveHostMemoryWithInfo(info, mib(1153)),
    );
}

test "macOS reclaimable pages do not double count speculative pages" {
    try std.testing.expectEqual(
        @as(u64, 300),
        macosReclaimablePageCount(100, 200, 50),
    );
}

test "macOS memory pressure availability includes reclaimable cache" {
    try std.testing.expectEqual(
        @as(?u64, 12 * 1024 * 1024 * 1024),
        macosMemoryPressureAvailableBytes(24 * 1024 * 1024 * 1024, 50),
    );
    try std.testing.expectEqual(
        @as(?u64, null),
        macosMemoryPressureAvailableBytes(24 * 1024 * 1024 * 1024, 101),
    );
}

test "macOS system memory probe reports bounded availability" {
    if (builtin.os.tag != .macos) return error.SkipZigTest;
    const info = probeSystemMemoryInfoMacos() orelse return error.TestUnexpectedResult;
    const available = info.available_bytes orelse return error.TestUnexpectedResult;
    try std.testing.expectEqual(AvailabilityBasis.macos_memory_pressure, info.availability_basis);
    try std.testing.expect(available <= info.total_bytes);
}

test "macOS live admission preserves an emergency reserve under scarcity" {
    const info = SystemMemoryInfo{
        .total_bytes = gib(36),
        .available_bytes = mib(640),
        .availability_basis = .macos_reclaimable_pages,
    };

    try std.testing.expectEqual(mib(512), liveHostAdmissionReserve(info));
    try checkLiveHostMemoryWithInfo(info, mib(128));
    try std.testing.expectError(
        error.ResourceTemporarilyUnavailable,
        checkLiveHostMemoryWithInfo(info, mib(129)),
    );
}

test "derived host limits stay within constrained container safe pool" {
    const cpu = deriveLimitsForBackend(.cpu, .{
        .total_bytes = gib(2),
        .available_bytes = gib(2),
    });
    try std.testing.expectEqual(gib(1), cpu.host_limit_bytes);
    try std.testing.expectEqual(cpu.host_limit_bytes, cpu.combined_limit_bytes);
    try std.testing.expect(cpu.kv_limit_bytes <= cpu.host_limit_bytes);
    try std.testing.expect(cpu.scratch_limit_bytes <= cpu.host_limit_bytes);
    var controller = AdmissionController{};
    var first = try controller.tryAcquire(
        .cpu,
        cpu,
        .{ .host_weight_bytes = mib(600) },
        false,
    );
    defer first.release();
    try std.testing.expectError(
        error.ResourceTemporarilyUnavailable,
        controller.tryAcquire(
            .cpu,
            cpu,
            .{ .host_weight_bytes = mib(600) },
            false,
        ),
    );

    const gpu = deriveLimitsForBackend(.gpu, .{
        .total_bytes = gib(2),
        .available_bytes = gib(2),
    });
    try std.testing.expect(gpu.host_limit_bytes <= gib(1));
}

test "shared admission accounts for concurrent leases and releases capacity" {
    var controller = AdmissionController{};
    const limits = Limits{
        .host_limit_bytes = 100,
        .combined_limit_bytes = 100,
        .kv_limit_bytes = 100,
        .scratch_limit_bytes = 100,
    };
    var first = try controller.tryAcquire(.cpu, limits, .{ .host_weight_bytes = 60 }, false);
    defer first.release();
    try std.testing.expectError(
        error.ResourceTemporarilyUnavailable,
        controller.tryAcquire(.cpu, limits, .{ .host_kv_bytes = 50 }, false),
    );
    first.release();
    var second = try controller.tryAcquire(.cpu, limits, .{ .host_kv_bytes = 50 }, false);
    defer second.release();
    try std.testing.expectEqual(@as(usize, 50), controller.snapshot().hostTotalBytes());
}

test "admission reports the exact transient pressure domain" {
    var controller = AdmissionController{};
    var scratch_lease = try controller.tryAcquire(
        .cpu,
        .{ .scratch_limit_bytes = 100 },
        .{ .host_scratch_bytes = 70 },
        false,
    );
    defer scratch_lease.release();

    var pressure: ?AdmissionPressure = null;
    try std.testing.expectError(
        error.ResourceTemporarilyUnavailable,
        controller.tryAcquireWithPressure(
            .cpu,
            .{ .scratch_limit_bytes = 100 },
            .{ .host_scratch_bytes = 40 },
            false,
            &pressure,
        ),
    );
    switch (pressure orelse return error.TestExpectedAdmissionPressure) {
        .domain_scratch => |backend_class| try std.testing.expectEqual(BackendClass.cpu, backend_class),
        else => return error.TestUnexpectedAdmissionPressure,
    }

    scratch_lease.release();
    var backend_lease = try controller.tryAcquire(
        .gpu,
        .{ .backend_limit_bytes = 100 },
        .{ .backend_weight_bytes = 70 },
        false,
    );
    defer backend_lease.release();
    try std.testing.expectError(
        error.ResourceTemporarilyUnavailable,
        controller.tryAcquireWithPressure(
            .gpu,
            .{ .backend_limit_bytes = 100 },
            .{ .backend_weight_bytes = 40 },
            false,
            &pressure,
        ),
    );
    switch (pressure orelse return error.TestExpectedAdmissionPressure) {
        .domain_backend => |backend_class| try std.testing.expectEqual(BackendClass.gpu, backend_class),
        else => return error.TestUnexpectedAdmissionPressure,
    }
}

test "cpu and gpu admission enforce independent policy domains" {
    var controller = AdmissionController{};
    controller.configureSharedLimits(.{ .host_limit_bytes = 100 });
    var gpu_lease = try controller.tryAcquire(
        .gpu,
        .{
            .backend_limit_bytes = 1000,
            .combined_limit_bytes = 1000,
            .kv_limit_bytes = 1000,
        },
        .{ .backend_kv_bytes = 800 },
        false,
    );
    defer gpu_lease.release();

    // A discrete-GPU reservation is still visible in the aggregate snapshot,
    // but it must not consume the CPU policy's much smaller combined/KV caps.
    var cpu_lease = try controller.tryAcquire(
        .cpu,
        .{
            .host_limit_bytes = 100,
            .combined_limit_bytes = 100,
            .kv_limit_bytes = 100,
        },
        .{ .host_kv_bytes = 40 },
        false,
    );
    defer cpu_lease.release();

    try std.testing.expectEqual(@as(usize, 840), controller.snapshot().kvTotalBytes());
    try std.testing.expectEqual(
        @as(usize, 40),
        controller.snapshotBackend(.cpu).kvTotalBytes(),
    );
    try std.testing.expectEqual(
        @as(usize, 800),
        controller.snapshotBackend(.gpu).kvTotalBytes(),
    );
    try std.testing.expectError(
        error.ResourceTemporarilyUnavailable,
        controller.tryAcquire(
            .cpu,
            .{
                .host_limit_bytes = 100,
                .combined_limit_bytes = 100,
                .kv_limit_bytes = 100,
            },
            .{ .host_kv_bytes = 70 },
            false,
        ),
    );
}

test "cpu and gpu admission share one physical host-memory domain" {
    var controller = AdmissionController{};
    controller.configureSharedLimits(.{ .host_limit_bytes = 100 });
    const limits = Limits{
        .host_limit_bytes = 100,
        .combined_limit_bytes = 100,
    };

    var cpu_lease = try controller.tryAcquire(
        .cpu,
        limits,
        .{ .host_weight_bytes = 60 },
        false,
    );
    defer cpu_lease.release();

    try std.testing.expectError(
        error.ResourceTemporarilyUnavailable,
        controller.tryAcquire(
            .gpu,
            limits,
            .{ .host_scratch_bytes = 50 },
            false,
        ),
    );
    try std.testing.expectEqual(@as(usize, 60), controller.snapshot().hostTotalBytes());
    try std.testing.expectEqual(
        AdmissionAmounts{},
        controller.snapshotBackend(.gpu),
    );

    // Device-local CUDA bytes remain independent and do not consume the shared
    // host cap or the CPU workload policy.
    var gpu_lease = try controller.tryAcquire(
        .gpu,
        .{
            .host_limit_bytes = 100,
            .backend_limit_bytes = 1000,
            .combined_limit_bytes = 1000,
        },
        .{ .backend_weight_bytes = 800 },
        false,
    );
    defer gpu_lease.release();
    try std.testing.expectEqual(@as(usize, 60), controller.snapshot().hostTotalBytes());
    try std.testing.expectEqual(@as(usize, 800), controller.snapshot().backendTotalBytes());
}

test "live memory admissions share one sampled capacity epoch" {
    var controller = AdmissionController{};
    const info = SystemMemoryInfo{
        .total_bytes = gib(64),
        .available_bytes = gib(20),
    };

    _ = try controller.tryReserveLiveCapacityWithInfo(gib(7), info);
    try std.testing.expectError(
        error.ResourceTemporarilyUnavailable,
        controller.tryReserveLiveCapacityWithInfo(gib(4), info),
    );
    try std.testing.expectEqual(gib(7), controller.live_pending_bytes);
    try std.testing.expectEqual(gib(10), controller.live_capacity_bytes);

    controller.releaseLiveReservation(gib(7));
    _ = try controller.tryReserveLiveCapacityWithInfo(gib(2), info);
    controller.releaseLiveReservation(gib(2));
    try std.testing.expectEqual(@as(usize, 0), controller.live_pending_bytes);
    try std.testing.expectEqual(gib(10), controller.spendableLiveBytes());
}

test "live memory admissions refresh stale headroom while charging every outstanding page" {
    var ctl = AdmissionController{};
    defer ctl.deinit();
    const pending = 96_475_640;
    const requested = 1_163_698_176;
    const initial = 1_206_911_872;
    var probe = AdmissionController.TestLiveProbe{
        .at = 1,
        .info = .{ .total_bytes = gib(2), .available_bytes = initial + mib(512), .live_admission_policy = .explicit_process_envelope },
    };
    var sampled: ?SystemMemoryInfo = null;
    _ = try ctl.tryReserveLiveCapacityLocked(pending, &probe, &sampled);
    const first_epoch = ctl.live_epoch;
    try std.testing.expectError(error.ResourceTemporarilyUnavailable, ctl.tryReserveLiveCapacityLocked(requested, &probe, &sampled));
    try std.testing.expectEqual(@as(usize, 1), probe.reads);
    try std.testing.expectEqual(ctl.capacityEpoch(), ctl.blockedLiveRefillEpochAt(requested, probe.at).?);
    probe.at += AdmissionController.live_refresh_interval_ns;
    try std.testing.expect(ctl.blockedLiveRefillEpochAt(requested, probe.at) == null);
    // The new sample fits either request individually but misses the joint
    // physical commitment by a byte. No caller can spend those bytes twice.
    probe.info.?.available_bytes = mib(512) + pending + requested - 1;
    try std.testing.expectError(error.ResourceTemporarilyUnavailable, ctl.tryReserveLiveCapacityLocked(requested, &probe, &sampled));
    try std.testing.expectEqual(pending, ctl.live_pending_bytes);
    try std.testing.expect(ctl.live_epoch != first_epoch);
    probe.info.?.available_bytes = mib(512) + pending + requested;
    try std.testing.expectError(error.ResourceTemporarilyUnavailable, ctl.tryReserveLiveCapacityLocked(requested, &probe, &sampled));
    try std.testing.expectEqual(@as(usize, 2), probe.reads);
    probe.at += AdmissionController.live_refresh_interval_ns;
    _ = try ctl.tryReserveLiveCapacityLocked(requested, &probe, &sampled);
    try std.testing.expectEqual(pending + requested, ctl.live_pending_bytes);
    try std.testing.expectError(error.ResourceTemporarilyUnavailable, ctl.tryReserveLiveCapacityLocked(1, &probe, &sampled));
    const before = ctl.capacityEpoch();
    ctl.releaseLiveReservation(requested);
    try std.testing.expect(ctl.capacityEpoch() != before);
    try std.testing.expect(ctl.blockedLiveRefillEpochAt(requested, probe.at) == null);
    _ = try ctl.tryReserveLiveCapacityLocked(requested, &probe, &sampled);
    try std.testing.expectEqual(@as(usize, 3), probe.reads);
    // Fixed policy precedes the live check even with ample sampled capacity.
    try std.testing.expectError(error.ResourceLimitExceeded, ctl.tryAcquire(.cpu, .{ .host_limit_bytes = 8 }, .{ .host_scratch_bytes = 9 }, true));
    try std.testing.expectEqualDeep(AdmissionAmounts{}, ctl.snapshot());
    ctl.releaseLiveReservation(pending + requested);
}

test "live memory admissions cannot refund an earlier OS sample or overspend a falling sample" {
    var ctl = AdmissionController{};
    defer ctl.deinit();
    var probe = AdmissionController.TestLiveProbe{
        .at = 0,
        .info = .{ .total_bytes = gib(2), .available_bytes = mib(512) + 600, .live_admission_policy = .explicit_process_envelope },
    };
    var sampled: ?SystemMemoryInfo = null;
    _ = try ctl.tryReserveLiveCapacityLocked(300, &probe, &sampled);
    const old = ctl.settleLiveReservation(100, 80, .immediate);
    probe.at += AdmissionController.live_refresh_interval_ns;
    probe.info.?.available_bytes = mib(512) + 50;
    try std.testing.expectError(error.ResourceTemporarilyUnavailable, ctl.tryReserveLiveCapacityLocked(400, &probe, &sampled));
    try std.testing.expectEqual(@as(usize, 200), ctl.live_pending_bytes);
    ctl.releaseSettledResidency(old, 80);
    const current = ctl.settleLiveReservation(180, 170, .immediate);
    try std.testing.expect(current != old);
    const before = ctl.capacityEpoch();
    ctl.releaseSettledResidency(current, 120);
    try std.testing.expectEqual(before, ctl.capacityEpoch());
    try std.testing.expectError(error.ResourceTemporarilyUnavailable, ctl.tryReserveLiveCapacityLocked(1, &probe, &sampled));
    ctl.releaseSettledResidency(current, 30);
    try std.testing.expect(ctl.capacityEpoch() != before);
    _ = try ctl.tryReserveLiveCapacityLocked(10, &probe, &sampled);
    try std.testing.expectError(error.ResourceTemporarilyUnavailable, ctl.tryReserveLiveCapacityLocked(1, &probe, &sampled));
    ctl.releaseSettledResidency(current, 20);
    ctl.releaseLiveReservation(30);
}

test "live memory admissions throttle empty pressure epochs and preserve a failed probe" {
    var ctl = AdmissionController{};
    defer ctl.deinit();
    var probe = AdmissionController.TestLiveProbe{
        .at = 20,
        .info = .{ .total_bytes = gib(2), .available_bytes = mib(512) + 11, .live_admission_policy = .explicit_process_envelope },
    };
    var sampled: ?SystemMemoryInfo = null;
    try std.testing.expectError(error.ResourceTemporarilyUnavailable, ctl.tryReserveLiveCapacityLocked(12, &probe, &sampled));
    try std.testing.expectEqual(@as(usize, 0), ctl.live_pending_bytes);
    try std.testing.expect(ctl.blockedLiveRefillEpochAt(12, probe.at) != null);
    try std.testing.expect(ctl.blockedLiveRefillEpochAt(11, probe.at) == null);
    probe.at += AdmissionController.live_refresh_interval_ns;
    probe.info = null;
    try std.testing.expectError(error.ResourceTemporarilyUnavailable, ctl.tryReserveLiveCapacityLocked(12, &probe, &sampled));
    try std.testing.expectEqual(@as(usize, 2), probe.reads);
    try std.testing.expect(ctl.blockedLiveRefillEpochAt(12, probe.at) != null);
    _ = try ctl.tryReserveLiveCapacityLocked(11, &probe, &sampled);
    try std.testing.expectEqual(@as(usize, 2), probe.reads);
    ctl.configureProcessMemoryLimit(mib(512), .explicit);
    try std.testing.expect(ctl.blockedLiveRefillEpochAt(1, probe.at) == null);
    probe.info = .{ .total_bytes = mib(512), .available_bytes = 0, .live_admission_policy = .explicit_process_envelope };
    try std.testing.expectError(error.ResourceTemporarilyUnavailable, ctl.tryReserveLiveCapacityLocked(1, &probe, &sampled));
    try std.testing.expectEqual(@as(usize, 3), probe.reads);
    ctl.releaseLiveReservation(11);
    try std.testing.expect(ctl.blockedLiveRefillEpochAt(12, probe.at) != null);
    try std.testing.expect(ctl.blockedLiveRefillEpochAt(12, probe.at + AdmissionController.live_refresh_interval_ns) == null);
}

test "live memory admissions keep a denied compound prefix cooldown and coalesce policy refunds" {
    var ctl = AdmissionController{};
    defer ctl.deinit();
    var probe = AdmissionController.TestLiveProbe{
        .at = 0,
        .info = .{ .total_bytes = gib(2), .available_bytes = mib(512) + 100, .live_admission_policy = .explicit_process_envelope },
    };
    var sampled: ?SystemMemoryInfo = null;
    var prefix = try ctl.tryAcquire(.cpu, .{}, .{ .host_scratch_bytes = 40 }, false);
    defer prefix.release();
    prefix.live_reserved_bytes = try ctl.tryReserveLiveCapacityLocked(40, &probe, &sampled);
    try std.testing.expectError(error.ResourceTemporarilyUnavailable, ctl.tryReserveLiveCapacityLocked(70, &probe, &sampled));
    const first = ctl.capacityEpoch();
    prefix.release();
    try std.testing.expectEqual(first +% 1, ctl.capacityEpoch());
    try std.testing.expectEqual(ctl.capacityEpoch(), ctl.blockedLiveRefillEpochAt(110, probe.at).?);
    try std.testing.expect(ctl.blockedLiveRefillEpochAt(100, probe.at) == null);
    try std.testing.expectEqual(@as(usize, 0), ctl.live_pending_bytes);
    var owner = try ctl.tryAcquire(.cpu, .{}, .{ .host_scratch_bytes = 80 }, false);
    defer owner.release();
    owner.live_reserved_bytes = try ctl.tryReserveLiveCapacityLocked(80, &probe, &sampled);
    try owner.retain(.{ .host_scratch_bytes = 35 });
    try std.testing.expectEqual(first +% 2, ctl.capacityEpoch());
    try std.testing.expectEqual(@as(usize, 65), ctl.spendableLiveBytes());
    owner.release();
    try std.testing.expectEqual(first +% 3, ctl.capacityEpoch());
    try std.testing.expectEqual(@as(usize, 100), ctl.spendableLiveBytes());
    try std.testing.expectEqual(@as(usize, 1), probe.reads);
}

test "settled live residency remains committed during pressure epoch" {
    var controller = AdmissionController{};
    const info = SystemMemoryInfo{
        .total_bytes = gib(64),
        .available_bytes = gib(20),
    };

    _ = try controller.tryReserveLiveCapacityWithInfo(gib(3), info);
    _ = try controller.tryReserveLiveCapacityWithInfo(gib(1), info);
    _ = controller.settleLiveReservation(gib(3), gib(2), .immediate);

    try std.testing.expectEqual(gib(1), controller.live_pending_bytes);
    try std.testing.expectEqual(gib(8), controller.pendingCapacity());
    try std.testing.expectError(
        error.ResourceTemporarilyUnavailable,
        controller.tryReserveLiveCapacityWithInfo(gib(8), info),
    );

    controller.releaseLiveReservation(gib(1));
    try std.testing.expectEqual(@as(usize, 0), controller.live_pending_bytes);
    try std.testing.expectEqual(gib(8), controller.spendableLiveBytes());
}

test "unified device discovery preserves existing leases and never loosens capacity" {
    var controller = AdmissionController{};
    controller.configureSharedLimits(.{ .host_limit_bytes = 1000 });
    var gpu = try controller.tryAcquire(.gpu, .{ .backend_limit_bytes = 100, .combined_limit_bytes = 100 }, .{ .backend_weight_bytes = 60 }, false);
    defer gpu.release();
    controller.tightenUnifiedLimit(80);
    controller.tightenUnifiedLimit(200);
    try std.testing.expectError(error.ResourceTemporarilyUnavailable, controller.tryAcquire(.cpu, .{ .host_limit_bytes = 100, .combined_limit_bytes = 100 }, .{ .host_weight_bytes = 21 }, false));
    var cpu = try controller.tryAcquire(.cpu, .{ .host_limit_bytes = 100, .combined_limit_bytes = 100 }, .{ .host_weight_bytes = 20 }, false);
    defer cpu.release();
}

test "unified device and CPU bytes share one system-memory domain" {
    var controller = AdmissionController{};
    controller.configureSharedLimits(.{
        .host_limit_bytes = 1000,
        .unified_limit_bytes = 100,
    });
    var metal_lease = try controller.tryAcquire(
        .gpu,
        .{
            .backend_limit_bytes = 100,
            .combined_limit_bytes = 100,
        },
        .{ .backend_weight_bytes = 60 },
        false,
    );
    defer metal_lease.release();

    try std.testing.expectError(
        error.ResourceTemporarilyUnavailable,
        controller.tryAcquire(
            .cpu,
            .{
                .host_limit_bytes = 100,
                .combined_limit_bytes = 100,
            },
            .{ .host_weight_bytes = 50 },
            false,
        ),
    );
    try std.testing.expectEqual(@as(usize, 60), controller.snapshot().backendTotalBytes());
    try std.testing.expectEqual(
        AdmissionAmounts{},
        controller.snapshotBackend(.cpu),
    );
}

test "coincident domain and shared caps report the whole operation even below the domain floor" {
    if (@bitSizeOf(usize) < 64) return error.SkipZigTest;
    // Dense 4B PAGE residency is split between its Metal request and CPU
    // tokenizer. Raising the combined limit to the first reported minimum
    // must not reveal another part of the same operation.
    const device: usize = 14_262_240_676;
    const tokenizer: usize = 216_670_646;
    const total = device + tokenizer;
    var controller = AdmissionController{};
    var failure = AdmissionFailure{};
    var detail: ?AdmissionAmounts.LimitExceeded = null;
    var request = AdmissionRequest{
        .backend_class = .gpu,
        .limits = .{},
        .amounts = .{ .backend_scratch_bytes = device },
        .required_residency = .fromAmounts(.cpu, .{ .host_weight_bytes = tokenizer }),
        .failure = &failure,
        .limit_exceeded = &detail,
    };
    for ([_]usize{ device - 1, device, total - 1 }) |cap| {
        request.limits.combined_limit_bytes = cap;
        controller.configureSharedLimits(.{ .unified_limit_bytes = cap });
        const expected = AdmissionAmounts.LimitExceeded{ .limit = .combined, .requested_bytes = total, .limit_bytes = cap };
        try std.testing.expectError(error.ResourceLimitExceeded, controller.validateRequests(&.{request}));
        try std.testing.expectEqual(expected, detail.?);
        try std.testing.expectEqual(expected, failure.snapshot().?);
        try std.testing.expectError(error.ResourceLimitExceeded, controller.tryAcquireRequests(&.{request}, false));
        try std.testing.expectEqual(expected, detail.?);
        try std.testing.expectEqual(AdmissionAmounts{}, controller.snapshot());
    }
    controller.configureSharedLimits(.{ .unified_limit_bytes = total });
    request.limits.combined_limit_bytes = device - 1;
    try std.testing.expectError(error.ResourceLimitExceeded, controller.validateRequests(&.{request}));
    try std.testing.expectEqual(device, detail.?.requested_bytes);
    request.limits.combined_limit_bytes = total;
    try controller.validateRequests(&.{request});
    var exact = try controller.tryAcquireRequests(&.{request}, false);
    defer exact.release();
}

test "shared category diagnostics retain separately limited backend bytes" {
    var controller = AdmissionController{};
    controller.configureSharedLimits(.{ .host_limit_bytes = 10, .scratch_limit_bytes = 10, .kv_limit_bytes = 10 });
    var detail: ?AdmissionAmounts.LimitExceeded = null;
    for ([_]struct { limits: Limits, amounts: AdmissionAmounts, pinned: AdmissionAmounts, expected: usize }{
        .{ .limits = .{ .host_limit_bytes = 10 }, .amounts = .{ .host_weight_bytes = 11 }, .pinned = .{ .host_weight_bytes = 3 }, .expected = 14 },
        .{ .limits = .{ .scratch_limit_bytes = 10 }, .amounts = .{ .backend_scratch_bytes = 11 }, .pinned = .{ .host_scratch_bytes = 4 }, .expected = 15 },
        .{ .limits = .{ .kv_limit_bytes = 10 }, .amounts = .{ .backend_kv_bytes = 11 }, .pinned = .{ .host_kv_bytes = 5 }, .expected = 16 },
        .{ .limits = .{ .backend_limit_bytes = 10 }, .amounts = .{ .backend_weight_bytes = 11 }, .pinned = .{ .host_weight_bytes = 10 }, .expected = 11 },
    }) |case| {
        try std.testing.expectError(error.ResourceLimitExceeded, controller.validateRequests(&.{.{
            .backend_class = .gpu,
            .amounts = case.amounts,
            .limits = case.limits,
            .required_residency = .fromAmounts(.cpu, case.pinned),
            .limit_exceeded = &detail,
        }}));
        try std.testing.expectEqual(case.expected, detail.?.requested_bytes);
    }
}

test "multi-domain admission is atomic and uses each domain limits" {
    var controller = AdmissionController{};
    try std.testing.expectError(
        error.ResourceLimitExceeded,
        controller.tryAcquireRequests(
            &.{
                .{
                    .backend_class = .cpu,
                    .limits = .{ .combined_limit_bytes = 100 },
                    .amounts = .{ .host_kv_bytes = 60 },
                },
                .{
                    .backend_class = .gpu,
                    .limits = .{ .combined_limit_bytes = 100 },
                    .amounts = .{ .backend_kv_bytes = 101 },
                },
            },
            false,
        ),
    );
    try std.testing.expectEqual(AdmissionAmounts{}, controller.snapshot());
    try std.testing.expectEqual(AdmissionAmounts{}, controller.snapshotBackend(.cpu));
    try std.testing.expectEqual(AdmissionAmounts{}, controller.snapshotBackend(.gpu));
}

test "admission lease releases transient construction bytes while retaining residency" {
    var controller = AdmissionController{};
    var lease = try controller.tryAcquire(
        .gpu,
        .{
            .host_limit_bytes = 200,
            .backend_limit_bytes = 200,
            .combined_limit_bytes = 400,
        },
        .{
            .host_weight_bytes = 120,
            .backend_weight_bytes = 180,
        },
        false,
    );
    defer lease.release();
    try lease.retain(.{ .backend_weight_bytes = 180 });

    const retained = controller.snapshot();
    try std.testing.expectEqual(@as(usize, 0), retained.host_weight_bytes);
    try std.testing.expectEqual(@as(usize, 180), retained.backend_weight_bytes);
    try std.testing.expectError(
        error.InvalidAdmissionLeaseReduction,
        lease.retain(.{ .backend_weight_bytes = 181 }),
    );
}

test "admission resource budget mirrors acquire retain and release" {
    const Recorder = struct {
        current: AdmissionAmounts = .{},
        references: usize = 1,
        controller: ?*AdmissionController = null,
        reconfiguration_blocked_during_release: bool = false,

        fn retainContext(context: *anyopaque) bool {
            const self: *@This() = @ptrCast(@alignCast(context));
            self.references += 1;
            return true;
        }

        fn releaseContext(context: *anyopaque) void {
            const self: *@This() = @ptrCast(@alignCast(context));
            std.debug.assert(self.references > 1);
            self.references -= 1;
        }

        fn reserve(context: *anyopaque, amounts: AdmissionAmounts) AdmissionResourceError!usize {
            const self: *@This() = @ptrCast(@alignCast(context));
            self.current = try self.current.merge(amounts);
            return 1;
        }

        fn retain(context: *anyopaque, lease: usize, retained: AdmissionAmounts) AdmissionResourceError!void {
            const self: *@This() = @ptrCast(@alignCast(context));
            if (lease != 1) return error.ResourceLimitExceeded;
            self.current = retained;
        }

        fn release(context: *anyopaque, lease: usize) void {
            const self: *@This() = @ptrCast(@alignCast(context));
            std.debug.assert(lease == 1);
            if (self.controller) |controller| {
                controller.configureResourceBudget(null) catch |err| {
                    self.reconfiguration_blocked_during_release =
                        err == error.ResourceBudgetInUse;
                    self.current = .{};
                    return;
                };
                self.reconfiguration_blocked_during_release = false;
            }
            self.current = .{};
        }
    };

    var recorder = Recorder{};
    var controller = AdmissionController{};
    recorder.controller = &controller;
    try controller.configureResourceBudget(.{
        .context = &recorder,
        .retain_context = Recorder.retainContext,
        .release_context = Recorder.releaseContext,
        .try_reserve = Recorder.reserve,
        .retain = Recorder.retain,
        .release = Recorder.release,
    });
    try std.testing.expectEqual(@as(usize, 2), recorder.references);
    var lease = try controller.tryAcquire(.cpu, .{}, .{
        .host_weight_bytes = 64,
        .host_scratch_bytes = 32,
    }, false);
    try std.testing.expectEqual(@as(usize, 64), recorder.current.host_weight_bytes);
    try std.testing.expectEqual(@as(usize, 32), recorder.current.host_scratch_bytes);
    try std.testing.expectError(
        error.ResourceBudgetInUse,
        controller.configureResourceBudget(null),
    );
    try std.testing.expectEqual(@as(usize, 2), recorder.references);

    try lease.retain(.{ .host_weight_bytes = 64 });
    try std.testing.expectEqual(@as(usize, 0), recorder.current.host_scratch_bytes);
    lease.release();
    try std.testing.expect(recorder.reconfiguration_blocked_during_release);
    try std.testing.expectEqual(@as(usize, 2), recorder.references);
    try std.testing.expectEqual(AdmissionAmounts{}, recorder.current);
    controller.deinit();
    try std.testing.expectEqual(@as(usize, 1), recorder.references);
}

test "estimate reservations can be rolled back transactionally" {
    var budget = RunBudget.init(.{
        .host_limit_bytes = 100,
        .combined_limit_bytes = 100,
        .kv_limit_bytes = 100,
        .scratch_limit_bytes = 100,
    });
    const estimate = Estimate{
        .prompt_tokens = 1,
        .retained_tokens = 1,
        .kv_bytes = 60,
        .kv_tier = .host,
        .scratch_bytes = 30,
        .scratch_tier = .host,
    };
    try budget.reserveEstimate(estimate);
    try std.testing.expectEqual(@as(usize, 90), budget.hostTotalBytes());
    budget.releaseEstimate(estimate);
    try std.testing.expectEqual(@as(usize, 0), budget.hostTotalBytes());
    try std.testing.expectEqual(@as(usize, 0), budget.kvTotalBytes());
    try std.testing.expectEqual(@as(usize, 0), budget.scratchTotalBytes());

    const next_estimate = Estimate{
        .prompt_tokens = 1,
        .retained_tokens = 1,
        .kv_bytes = 70,
        .kv_tier = .host,
        .scratch_bytes = 30,
        .scratch_tier = .host,
    };
    try budget.reserveEstimate(next_estimate);
    try std.testing.expectEqual(@as(usize, 100), budget.hostTotalBytes());
    budget.releaseEstimate(next_estimate);
    try std.testing.expectEqual(@as(usize, 0), budget.hostTotalBytes());
}

test "single admission larger than policy is a resource limit" {
    var controller = AdmissionController{};
    try std.testing.expectError(
        error.ResourceLimitExceeded,
        controller.tryAcquire(.cpu, .{ .host_limit_bytes = 100 }, .{ .host_weight_bytes = 101 }, false),
    );
}

test "run budget enforces kv and scratch separately from host total" {
    var budget = RunBudget.init(.{
        .host_limit_bytes = 100,
        .backend_limit_bytes = 80,
        .combined_limit_bytes = 140,
        .kv_limit_bytes = 40,
        .scratch_limit_bytes = 20,
    });

    try budget.reserveEstimate(.{
        .prompt_tokens = 4,
        .retained_tokens = 8,
        .kv_bytes = 30,
        .kv_tier = .host,
        .scratch_bytes = 10,
        .scratch_tier = .host,
    });
    try std.testing.expectEqual(@as(usize, 40), budget.hostTotalBytes());
    try std.testing.expectError(error.MemoryBudgetExceeded, budget.tryReserveWeight(.host, 70));
    try std.testing.expect(budget.hasLastDenial());
    try std.testing.expectEqual(DenialLimit.host_total, budget.last_denial.?.limit);
    const reservation = try budget.tryReserveWeight(.host, 20);
    try std.testing.expectEqual(@as(usize, 60), budget.hostTotalBytes());
    budget.release(reservation);
    try std.testing.expectEqual(@as(usize, 40), budget.hostTotalBytes());
}

test "run budget formats denial details" {
    var budget = RunBudget.init(.{
        .host_limit_bytes = 64,
        .backend_limit_bytes = 0,
        .combined_limit_bytes = 64,
        .kv_limit_bytes = 0,
        .scratch_limit_bytes = 0,
    });
    try std.testing.expectError(error.MemoryBudgetExceeded, budget.tryReserveWeight(.host, 80));

    var buf: [256]u8 = undefined;
    const msg = try budget.lastDenialString(&buf);
    try std.testing.expect(std.mem.indexOf(u8, msg, "host_total") != null);
    try std.testing.expect(std.mem.indexOf(u8, msg, "weight/host") != null);
}

test "run budget enforces combined host and backend total" {
    var budget = RunBudget.init(.{
        .host_limit_bytes = 0,
        .backend_limit_bytes = 0,
        .combined_limit_bytes = 100,
        .kv_limit_bytes = 0,
        .scratch_limit_bytes = 0,
    });

    _ = try budget.tryReserveWeight(.host, 60);
    try std.testing.expectError(error.MemoryBudgetExceeded, budget.tryReserveWeight(.backend, 50));
    try std.testing.expectEqual(DenialLimit.combined_total, budget.last_denial.?.limit);
}

test "gpt generation estimate accounts for sliding window and page alignment" {
    const cfg = gpt_mod.Config{
        .hidden_size = 4096,
        .num_hidden_layers = 32,
        .num_attention_heads = 32,
        .num_key_value_heads = 8,
        .attention_head_dim = 128,
        .vocab_size = 32000,
        .sliding_window = 4096,
        .position_encoding = .rope,
    };

    const estimate = try estimateGptGeneration(.metal, .f16, cfg, 100, 10, 64);
    try std.testing.expectEqual(@as(usize, 110), estimate.retained_tokens);
    try std.testing.expectEqual(@as(usize, 176), estimate.kv_bytes / (32 * 8 * 128 * 2 * 2));
    try std.testing.expectEqual(ResidencyTier.backend, estimate.kv_tier);
    try std.testing.expect(estimate.scratch_bytes > 0);

    // int8: bytesForTokenRow(8, 128) = 1024 + 8*4 = 1056
    const est_int8 = try estimateGptGeneration(.metal, .int8, cfg, 100, 10, 64);
    try std.testing.expectEqual(@as(usize, 176 * 32 * 1056 * 2), est_int8.kv_bytes);

    // int4: bytesForTokenRow(8, 128) = ceil(1024/32)*18 = 32*18 = 576
    const est_int4 = try estimateGptGeneration(.metal, .int4, cfg, 100, 10, 64);
    try std.testing.expectEqual(@as(usize, 176 * 32 * 576 * 2), est_int4.kv_bytes);
}

test "generation token alignment saturates instead of wrapping below the request" {
    try std.testing.expectEqual(@as(usize, 16), pageAlignTokens(1));
    try std.testing.expectEqual(@as(usize, 32), pageAlignTokens(17));
    try std.testing.expectEqual(std.math.maxInt(usize), pageAlignTokens(std.math.maxInt(usize)));
    try std.testing.expectEqual(std.math.maxInt(usize), geometricTokenCapacity(std.math.maxInt(usize)));
}

test "generation ring estimate covers two speculative verification spans in flight" {
    try std.testing.expectEqual(@as(usize, 34), generationMaxInflightTokens(1));
    try std.testing.expectEqual(@as(usize, 34), generationMaxInflightTokens(16));
    try std.testing.expectEqual(@as(usize, 128), generationMaxInflightTokens(128));
}

test "gpt generation estimate keeps mixed Gemma global history" {
    const cfg = gpt_mod.Config{
        .family = .gemma,
        .hidden_size = 2560,
        .num_hidden_layers = 42,
        .num_attention_heads = 8,
        .num_key_value_heads = 2,
        .attention_head_dim = 256,
        .global_head_dim = 512,
        .vocab_size = 262144,
        .sliding_window = 512,
        .sliding_window_pattern = 6,
        .num_kv_shared_layers = 18,
        .ple_hidden_size = 2560,
        .position_encoding = .rope,
    };

    const estimate = try estimateGptGeneration(.metal, .f16, cfg, 2000, 100, 512);
    try std.testing.expectEqual(@as(usize, 2100), estimate.retained_tokens);
    // The packed pool uses the maximum 2 x 512 row geometry for all 24 donor
    // layers and budgets geometric Metal growth. Shared tail layers do not
    // own KV storage.
    try std.testing.expectEqual(@as(usize, 311_427_072), estimate.kv_bytes);
    try std.testing.expectEqual(@as(usize, 76_546_048), estimate.scratch_bytes);

    const ring_estimate = try estimateGptGenerationForKvPolicy(
        .metal,
        .f16,
        cfg,
        2000,
        100,
        512,
        .split_swa_ring,
    );
    // Four global donor layers hold 2 x 512 rows in planes sized once for
    // the 2,100 known tokens (2,144 with the two pages of slack). The other
    // 20 donor layers hold 2 x 256 rows in the 1,040-token ring.
    try std.testing.expectEqual(@as(usize, 4 * 2_144 * 4_096 + 20 * 1_040 * 2_048), ring_estimate.kv_bytes);
    try std.testing.expect(ring_estimate.kv_bytes < estimate.kv_bytes);

    const long_full = try estimateGptGeneration(.metal, .f16, cfg, 65_536, 300, 256);
    const long_ring = try estimateGptGenerationForKvPolicy(
        .metal,
        .f16,
        cfg,
        65_536,
        300,
        256,
        .split_swa_ring,
    );
    try std.testing.expect(long_full.kv_bytes > gib(3));
    try std.testing.expect(long_ring.kv_bytes < gib(3));
}

test "gpt generation estimate covers a sliding ring larger than global growth" {
    const cfg = gpt_mod.Config{
        .family = .gemma,
        .hidden_size = 2560,
        .num_hidden_layers = 2,
        .num_attention_heads = 8,
        .num_key_value_heads = 2,
        .attention_head_dim = 256,
        .global_head_dim = 512,
        .vocab_size = 1,
        .sliding_window = 512,
        .sliding_window_pattern = 2,
        .ple_hidden_size = 2560,
        .position_encoding = .rope,
    };

    const estimate = try estimateGptGenerationForKvPolicy(
        .metal,
        .f16,
        cfg,
        16,
        1,
        16,
        .split_swa_ring,
    );
    // Local ring: 34 pages = 544 tokens of 2 x 256 rows. Global: the known
    // tokens plus generationMaxInflightTokens' 34-row margin (two verify spans
    // in flight) take 72 rows of 2 x 512 with the slack.
    try std.testing.expectEqual(@as(usize, 544 * 2_048 + 72 * 4_096), estimate.kv_bytes);
}

test "a routed-expert Gemma request at its context limit is charged a layer at a time" {
    const cfg = gpt_mod.Config{
        .family = .gemma,
        .gemma4_channel_protocol = true,
        .hidden_size = 2816,
        .num_hidden_layers = 30,
        .num_attention_heads = 16,
        .num_key_value_heads = 8,
        .num_global_key_value_heads = 2,
        .attention_head_dim = 256,
        .global_head_dim = 512,
        .vocab_size = 262_144,
        .sliding_window = 1024,
        .sliding_window_pattern = 6,
        .max_position_embeddings = 262_144,
        .position_encoding = .rope,
    };
    try std.testing.expect(cfg.supportsSplitSwaGlobalKvRing());
    const ring = try estimateGptGenerationForKvPolicy(.metal, .f16, cfg, 262_080, 64, 896, .split_swa_ring);
    // Five global layers of 2 x 512 rows over the history and its two pages
    // of slack; 25 local layers of 8 x 256 rows in a 121-page ring (the
    // 1,024-token window and one 896-row chunk in flight).
    try std.testing.expectEqual(@as(usize, 5 * 262_176 * 4_096 + 25 * 1_936 * 8_192), ring.kv_bytes);
    // Charged at the widest pair for every layer with growth by halves, the
    // same request is 30 x 393,216 x 16,384 bytes and 4,300 tokens pass 3 GiB.
    const full = try estimateGptGenerationForKvPolicy(.metal, .f16, cfg, 262_080, 64, 896, .full_history);
    try std.testing.expectEqual(@as(usize, 30 * 393_216 * 16_384), full.kv_bytes);
    const refused = try estimateGptGenerationForKvPolicy(.metal, .f16, cfg, 4_300, 64, 896, .full_history);
    try std.testing.expect(refused.kv_bytes > gib(3));
    const served = try estimateGptGenerationForKvPolicy(.metal, .f16, cfg, 4_300, 64, 896, .split_swa_ring);
    try std.testing.expectEqual(@as(usize, 5 * 4_400 * 4_096 + 25 * 1_936 * 8_192), served.kv_bytes);
    // A format whose planes are not sized once keeps growth by halves.
    const int4 = try estimateGptGenerationForKvPolicy(.metal, .int4, cfg, 4_300, 64, 896, .split_swa_ring);
    const f16_grown = try estimateGptGenerationForKvPolicy(.metal, .f16, cfg, 4_300, 4_000, 896, .split_swa_ring);
    try std.testing.expect(int4.kv_bytes != 0 and f16_grown.kv_bytes > served.kv_bytes);
    // CUDA has no ring: a request this short keeps every row it writes, each
    // layer at its own geometry at the request's page-aligned length (4,364
    // tokens are 4,368 rows), and full history is the pool's widest row.
    const cuda_ring = try estimateGptGenerationForKvPolicy(.cuda, .f16, cfg, 4_300, 64, 896, .split_swa_ring);
    const cuda_full = try estimateGptGenerationForKvPolicy(.cuda, .f16, cfg, 4_300, 64, 896, .full_history);
    try std.testing.expectEqual(@as(usize, 5 * 4_368 * 4_096 + 25 * 4_368 * 8_192), cuda_ring.kv_bytes);
    try std.testing.expectEqual(@as(usize, 30 * 4_368 * 16_384), cuda_full.kv_bytes);
}

test "the KV cap on unified memory follows the pool" {
    const small = deriveLimitsForBackend(.gpu, .{ .total_bytes = gib(8), .available_bytes = gib(8) });
    const host = deriveLimitsForBackend(.gpu, .{ .total_bytes = gib(36), .available_bytes = gib(36) });
    const large = deriveLimitsForBackend(.gpu, .{ .total_bytes = gib(128), .available_bytes = gib(128) });
    if (builtin.os.tag == .macos) {
        try std.testing.expectEqual(gib(1), small.kv_limit_bytes);
        try std.testing.expectEqual(gib(27) / 4, host.kv_limit_bytes);
        try std.testing.expectEqual(gib(104) / 4, large.kv_limit_bytes);
        // 262,144 tokens of the routed-expert layout fit beside the 512 MiB a
        // loaded model already holds.
        try std.testing.expect(@as(usize, 5 * 262_176 * 4_096 + 25 * 1_936 * 8_192) + mib(512) < host.kv_limit_bytes);
    } else {
        try std.testing.expectEqual(gib(3), host.kv_limit_bytes);
        try std.testing.expectEqual(gib(3), large.kv_limit_bytes);
    }
    try std.testing.expect(small.kv_limit_bytes <= small.combined_limit_bytes);
}

test "the scratch cap on unified memory follows the pool" {
    const small = deriveLimitsForBackend(.gpu, .{ .total_bytes = gib(8), .available_bytes = gib(8) });
    const host = deriveLimitsForBackend(.gpu, .{ .total_bytes = gib(36), .available_bytes = gib(36) });
    const large = deriveLimitsForBackend(.gpu, .{ .total_bytes = gib(128), .available_bytes = gib(128) });
    if (builtin.os.tag == .macos) {
        try std.testing.expectEqual(small.combined_limit_bytes / 4, small.scratch_limit_bytes);
        try std.testing.expectEqual(gib(27) / 4, host.scratch_limit_bytes);
        try std.testing.expectEqual(gib(104) / 4, large.scratch_limit_bytes);
        // A page at the 4,096 vision row cap asked for 2,263,277,044 bytes
        // and an extraction window of 4,096 body words for more than the
        // 2,424,000,000 its predecessor still held.
        try std.testing.expect(@as(usize, 2_263_277_044) < host.scratch_limit_bytes);
        try std.testing.expect(@as(usize, 2 * 2_424_000_000) < host.scratch_limit_bytes);
    } else {
        // Elsewhere the combined limit tops out at 12 GiB and scratch keeps
        // an eighth of it.
        try std.testing.expectEqual(gib(12) / 8, host.scratch_limit_bytes);
        try std.testing.expectEqual(gib(12) / 8, large.scratch_limit_bytes);
    }
    try std.testing.expect(small.scratch_limit_bytes >= mib(384));
    try std.testing.expect(small.scratch_limit_bytes <= small.combined_limit_bytes);
}

test "a CUDA window estimate budgets each layer's own rows and fits a 262,144-token request in 8 GiB" {
    const cfg = gpt_mod.Config{
        .family = .gemma,
        .gemma4_channel_protocol = true,
        .hidden_size = 2816,
        .num_hidden_layers = 30,
        .num_attention_heads = 16,
        .num_key_value_heads = 8,
        .num_global_key_value_heads = 2,
        .attention_head_dim = 256,
        .global_head_dim = 512,
        .vocab_size = 1,
        .sliding_window = 1024,
        .sliding_window_pattern = 6,
        .position_encoding = .rope,
    };
    // Full history at the packed pool's widest row: 30 x 16,384 B a token.
    const full = try estimateGptGenerationForKvPolicy(.cuda, .f16, cfg, 262_080, 64, 2048, .full_history);
    try std.testing.expectEqual(@as(usize, 30 * 16_384 * 262_144), full.kv_bytes);
    try std.testing.expect(full.kv_bytes > gib(8));
    // Five global layers of 2 x 512 for the whole request, and 25 sliding
    // layers of 8 x 256 for a 1,024-token window, one 2,048-row write and
    // 1,024 rows of decode headroom.
    const windowed = try estimateGptGenerationForKvPolicy(.cuda, .f16, cfg, 262_080, 64, 2048, .split_swa_ring);
    try std.testing.expectEqual(@as(usize, 5 * 4096 * 262_144 + 25 * 8192 * (1040 + 2048 + 1024)), windowed.kv_bytes);
    try std.testing.expect(windowed.kv_bytes < gib(8));
    // A request shorter than the store keeps every row it writes.
    const short = try estimateGptGenerationForKvPolicy(.cuda, .f16, cfg, 31, 64, 2048, .split_swa_ring);
    try std.testing.expectEqual(@as(usize, (5 * 4096 + 25 * 8192) * 96), short.kv_bytes);
    // The policy is CUDA's F16 device layout only.
    const int8 = try estimateGptGenerationForKvPolicy(.cuda, .int8, cfg, 262_080, 64, 2048, .split_swa_ring);
    const int8_full = try estimateGptGenerationForKvPolicy(.cuda, .int8, cfg, 262_080, 64, 2048, .full_history);
    try std.testing.expectEqual(int8_full.kv_bytes, int8.kv_bytes);
}

test "generation budget downshifts target and draft together" {
    const cfg = gpt_mod.Config{
        .hidden_size = 8,
        .num_hidden_layers = 1,
        .num_attention_heads = 1,
        .num_key_value_heads = 1,
        .attention_head_dim = 8,
        .vocab_size = 1,
        .position_encoding = .rope,
    };
    const components = [_]GptGenerationBudgetComponent{
        .{ .backend = .metal, .kv_dtype = .f16, .config = cfg },
        .{ .backend = .metal, .kv_dtype = .f16, .config = cfg },
    };
    // Keep the original operator cap. The independent host view/history and
    // both full-prompt prepared-owner spill envelopes also occupy scratch.
    var budget = RunBudget.init(.{ .scratch_limit_bytes = 50_000 });
    const rejected_component = try estimateGptGeneration(.metal, .f16, cfg, 200, 1, 64);
    const rejected_scratch = try std.math.add(usize, rejected_component.scratch_bytes, rejected_component.host_metadata_bytes);
    try std.testing.expect(try std.math.mul(usize, 2, rejected_scratch) > budget.limits.scratch_limit_bytes);

    const selected = try reserveGptGenerationAtLargestChunk(
        &budget,
        &components,
        200,
        1,
        200,
    );
    try std.testing.expectEqual(@as(usize, 32), selected);
    const selected_component = try estimateGptGeneration(.metal, .f16, cfg, 200, 1, 32);
    const selected_total = try std.math.add(usize, selected_component.scratch_bytes, selected_component.host_metadata_bytes);
    try std.testing.expectEqual(try std.math.mul(usize, 2, selected_total), budget.scratchTotalBytes());
}

test "cuda Gemma4 prefill rejects unsafe 2051 row physical envelope" {
    const cfg = gpt_mod.Config{
        .family = .gemma,
        .hidden_size = 1536,
        .num_hidden_layers = 35,
        .num_attention_heads = 8,
        .num_key_value_heads = 1,
        .attention_head_dim = 256,
        .global_head_dim = 512,
        .intermediate_size = 6144,
        .shared_layer_intermediate_size = 12288,
        .num_kv_shared_layers = 20,
        .vocab_size = 262144,
        .sliding_window = 512,
        .sliding_window_pattern = 5,
        .ple_hidden_size = 256,
        .position_encoding = .rope,
    };
    const unsafe = try estimateGptGeneration(.cuda, .f16, cfg, 2051, 300, 2051);
    try std.testing.expect(unsafe.scratch_bytes > 2 * 1024 * 1024 * 1024);

    const components = [_]GptGenerationBudgetComponent{
        .{ .backend = .cuda, .kv_dtype = .f16, .config = cfg },
    };
    var budget = RunBudget.init(.{ .scratch_limit_bytes = 2 * 1024 * 1024 * 1024 });
    const admission = try reserveGptGenerationPrefill(
        &budget,
        &components,
        2051,
        300,
        2051,
    );
    try std.testing.expect(admission.max_chunk_rows < 2051);
    try std.testing.expect(admission.max_scratch_bytes <= 2 * 1024 * 1024 * 1024);
    try std.testing.expectEqual(admission.max_scratch_bytes, budget.scratchTotalBytes());
}

test "cuda E4B explicit 4096 prefill backs off to the admitted scratch budget" {
    const cfg = gpt_mod.Config{
        .family = .gemma,
        .hidden_size = 2560,
        .num_hidden_layers = 42,
        .num_attention_heads = 8,
        .num_key_value_heads = 2,
        .attention_head_dim = 256,
        .global_head_dim = 512,
        .intermediate_size = 10240,
        .vocab_size = 262144,
        .sliding_window = 512,
        .sliding_window_pattern = 6,
        .ple_hidden_size = 256,
        .position_encoding = .rope,
    };
    const components = [_]GptGenerationBudgetComponent{
        .{ .backend = .cuda, .kv_dtype = .f16, .config = cfg },
    };
    for ([_]usize{ 8192, 32768 }) |prompt_tokens| {
        var roomy = RunBudget.init(.{ .scratch_limit_bytes = 8 * 1024 * 1024 * 1024 });
        const admitted = try reserveGptGenerationPrefill(&roomy, &components, prompt_tokens, 256, 4096);
        try std.testing.expectEqual(@as(usize, 4096), admitted.max_chunk_rows);
        try std.testing.expectEqual(admitted.max_scratch_bytes, roomy.scratchTotalBytes());

        var bounded = RunBudget.init(.{ .scratch_limit_bytes = 6 * 1024 * 1024 * 1024 });
        const reduced = try reserveGptGenerationPrefill(&bounded, &components, prompt_tokens, 256, 4096);
        try std.testing.expectEqual(@as(usize, 2048), reduced.max_chunk_rows);
        try std.testing.expect(reduced.max_scratch_bytes <= 6 * 1024 * 1024 * 1024);
        try std.testing.expectEqual(reduced.max_scratch_bytes, bounded.scratchTotalBytes());
        try std.testing.expectEqual(roomy.kvTotalBytes(), bounded.kvTotalBytes());
    }
}

test "cuda Gemma4 measured 512 ceiling returns plan scratch metadata" {
    const cfg = gpt_mod.Config{
        .family = .gemma,
        .hidden_size = 1536,
        .num_hidden_layers = 35,
        .num_attention_heads = 8,
        .num_key_value_heads = 1,
        .attention_head_dim = 256,
        .global_head_dim = 512,
        .intermediate_size = 6144,
        .shared_layer_intermediate_size = 12288,
        .num_kv_shared_layers = 20,
        .vocab_size = 262144,
        .sliding_window = 512,
        .sliding_window_pattern = 5,
        .ple_hidden_size = 256,
        .position_encoding = .rope,
    };
    const components = [_]GptGenerationBudgetComponent{
        .{ .backend = .cuda, .kv_dtype = .f16, .config = cfg },
    };
    var budget = RunBudget.init(.{ .scratch_limit_bytes = 2 * 1024 * 1024 * 1024 });
    const admission = try reserveGptGenerationPrefill(&budget, &components, 2051, 300, 512);
    try std.testing.expectEqual(@as(usize, 512), admission.max_chunk_rows);
    try std.testing.expect(admission.max_scratch_bytes > 0);
    try std.testing.expectEqual(admission.max_scratch_bytes, budget.scratchTotalBytes());
}

test "generation budget respects each workspace and stricter operator caps" {
    const cfg = gpt_mod.Config{
        .hidden_size = 8,
        .num_hidden_layers = 1,
        .num_attention_heads = 1,
        .attention_head_dim = 8,
        .vocab_size = 1,
    };
    const small = try estimateGptGeneration(.cuda, .f16, cfg, 512, 1, 64);
    var components = [_]GptGenerationBudgetComponent{
        .{ .backend = .cuda, .kv_dtype = .f16, .config = cfg, .workspace_capacity = .{ .backend_kv_bytes = small.kv_bytes, .backend_scratch_bytes = small.scratch_bytes * 8 } },
        .{ .backend = .cuda, .kv_dtype = .f16, .config = cfg, .workspace_capacity = .{ .backend_kv_bytes = small.kv_bytes, .backend_scratch_bytes = small.scratch_bytes } },
    };
    // The larger target allowance must not hide the draft's smaller workspace.
    var budget = RunBudget.init(.{});
    try std.testing.expectEqual(@as(usize, 64), try reserveGptGenerationAtLargestChunk(&budget, &components, 512, 1, 512));
    const small_total = try std.math.add(usize, small.scratch_bytes, small.host_metadata_bytes);
    try std.testing.expectEqual(try std.math.mul(usize, 2, small_total), budget.scratchTotalBytes());
    // Explicit request caps still constrain the sum of both components.
    const minimum = try estimateGptGeneration(.cuda, .f16, cfg, 512, 1, 32);
    const minimum_total = try std.math.add(usize, minimum.scratch_bytes, minimum.host_metadata_bytes);
    budget = RunBudget.init(.{ .scratch_limit_bytes = try std.math.mul(usize, 2, minimum_total) });
    try std.testing.expectEqual(@as(usize, 32), try reserveGptGenerationAtLargestChunk(&budget, &components, 512, 1, 512));
    // Zero credit is a hard bound, unlike zero in the process-wide Limits.
    components[1].workspace_capacity.?.backend_scratch_bytes = 0;
    budget = RunBudget.init(.{});
    try std.testing.expectError(error.MemoryBudgetExceeded, reserveGptGenerationAtLargestChunk(&budget, &components, 512, 1, 512));
    try std.testing.expectEqual(@as(usize, 0), budget.kvTotalBytes());
    try std.testing.expectEqual(@as(usize, 0), budget.scratchTotalBytes());
    try std.testing.expectEqual(DenialLimit.workspace_scratch, budget.last_denial.?.limit);
    components[1].workspace_capacity.?.backend_scratch_bytes = small.scratch_bytes;
    components[1].workspace_capacity.?.backend_kv_bytes = small.kv_bytes - 1;
    budget = RunBudget.init(.{});
    try std.testing.expectError(error.MemoryBudgetExceeded, reserveGptGenerationAtLargestChunk(&budget, &components, 512, 1, 512));
    try std.testing.expectEqual(DenialLimit.workspace_kv, budget.last_denial.?.limit);
    try std.testing.expectEqual(@as(usize, 0), budget.kvTotalBytes());
    try std.testing.expectEqual(@as(usize, 0), budget.scratchTotalBytes());
}

test "generation budget rolls back all components when the minimum chunk fails" {
    const cfg = gpt_mod.Config{
        .hidden_size = 8,
        .num_hidden_layers = 1,
        .num_attention_heads = 1,
        .attention_head_dim = 8,
        .vocab_size = 1,
    };
    const components = [_]GptGenerationBudgetComponent{
        .{ .backend = .native, .kv_dtype = .f16, .config = cfg },
        .{ .backend = .native, .kv_dtype = .f16, .config = cfg },
    };
    const one_component = try estimateGptGeneration(.native, .f16, cfg, 200, 1, 32);
    const one_component_scratch = try std.math.add(usize, one_component.scratch_bytes, one_component.host_metadata_bytes);
    var budget = RunBudget.init(.{ .scratch_limit_bytes = one_component_scratch + 1 });

    try std.testing.expectError(
        error.MemoryBudgetExceeded,
        reserveGptGenerationAtLargestChunk(&budget, &components, 200, 1, 2048),
    );
    try std.testing.expectEqual(@as(usize, 0), budget.kvTotalBytes());
    try std.testing.expectEqual(@as(usize, 0), budget.scratchTotalBytes());
    try std.testing.expect(budget.hasLastDenial());
}

test "gpt generation estimate rejects malformed and overflowing inputs" {
    var cfg = gpt_mod.Config{
        .hidden_size = 4096,
        .num_hidden_layers = 32,
        .num_attention_heads = 32,
        .num_key_value_heads = 8,
        .attention_head_dim = 128,
        .vocab_size = 32000,
    };
    try std.testing.expectError(
        error.ResourceLimitExceeded,
        estimateGptGeneration(.native, .f16, cfg, std.math.maxInt(usize), 1, 256),
    );

    cfg.num_attention_heads = 0;
    try std.testing.expectError(
        error.InvalidModelConfig,
        estimateGptGeneration(.native, .f16, cfg, 1, 1, 256),
    );

    cfg.num_attention_heads = 32;
    cfg.family = .deepseek_v4;
    cfg.deepseek_v4_kv_lora_rank = std.math.maxInt(u32);
    cfg.deepseek_v4_qk_rope_head_dim = std.math.maxInt(u32);
    try std.testing.expectError(
        error.ResourceLimitExceeded,
        estimateGptGeneration(.native, .f16, cfg, 1, 1, 256),
    );
}

test "admission rejects aggregate total overflow" {
    var controller = AdmissionController{};
    try std.testing.expectError(
        error.ResourceLimitExceeded,
        controller.tryAcquire(
            .cpu,
            .{},
            .{ .host_weight_bytes = std.math.maxInt(usize), .host_kv_bytes = 1 },
            false,
        ),
    );
}

test "admission rejects aggregate overflow across backend domains" {
    var controller = AdmissionController{};
    var cpu_lease = try controller.tryAcquire(
        .cpu,
        .{},
        .{ .host_weight_bytes = std.math.maxInt(usize) },
        false,
    );
    defer cpu_lease.release();

    try std.testing.expectError(
        error.ResourceLimitExceeded,
        controller.tryAcquire(
            .gpu,
            .{},
            .{ .host_kv_bytes = 1 },
            false,
        ),
    );
    try std.testing.expectEqual(
        std.math.maxInt(usize),
        controller.snapshot().host_weight_bytes,
    );
    try std.testing.expectEqual(@as(usize, 0), controller.snapshot().host_kv_bytes);
}

test "combined target and draft estimates are admitted atomically" {
    const target = try AdmissionAmounts.fromEstimate(.{
        .prompt_tokens = 8,
        .retained_tokens = 16,
        .kv_bytes = 40,
        .kv_tier = .host,
        .scratch_bytes = 10,
        .scratch_tier = .host,
    });
    const draft = try AdmissionAmounts.fromEstimate(.{
        .prompt_tokens = 8,
        .retained_tokens = 16,
        .kv_bytes = 30,
        .kv_tier = .backend,
        .scratch_bytes = 20,
        .scratch_tier = .backend,
    });
    const combined = try target.merge(draft);
    try std.testing.expectEqual(@as(usize, 50), combined.hostTotalBytes());
    try std.testing.expectEqual(@as(usize, 50), combined.backendTotalBytes());

    var controller = AdmissionController{};
    try std.testing.expectError(
        error.ResourceLimitExceeded,
        controller.tryAcquire(.cpu, .{ .combined_limit_bytes = 90 }, combined, false),
    );
    try std.testing.expectEqual(@as(usize, 0), controller.snapshot().hostTotalBytes());
}

test "run budget rejects accounting overflow even without configured limits" {
    var budget = RunBudget.init(.{});
    _ = try budget.tryReserveWeight(.host, std.math.maxInt(usize));
    try std.testing.expectError(error.MemoryBudgetExceeded, budget.tryReserveWeight(.host, 1));
    try std.testing.expectEqual(DenialLimit.host_total, budget.last_denial.?.limit);
    try std.testing.expectEqual(std.math.maxInt(usize), budget.hostTotalBytes());
}

test "derive gpu limits keeps combined cap sane" {
    const limits = deriveLimitsForBackend(.gpu, .{
        .total_bytes = gib(64),
        .available_bytes = gib(40),
    });
    try std.testing.expect(limits.combined_limit_bytes >= gib(6));
    const upper_bound = if (builtin.os.tag == .macos) gib(40) - liveHostMemoryHeadroom(gib(64)) else gib(12);
    try std.testing.expect(limits.combined_limit_bytes <= upper_bound);
    try std.testing.expect(limits.backend_limit_bytes <= limits.combined_limit_bytes);
}

test "embeddinggemma2 live retained admission returns freed residency within its pressure epoch" {
    var controller = AdmissionController{};
    defer controller.deinit();
    const info = SystemMemoryInfo{ .total_bytes = gib(64), .available_bytes = gib(20) };
    const pending = try controller.tryReserveLiveCapacityWithInfo(mib(1), info);
    defer controller.releaseLiveReservation(pending);
    const capacity = controller.live_capacity_bytes;
    for (0..100) |_| {
        var lease = try controller.tryAcquire(.cpu, .{}, .{ .host_scratch_bytes = mib(128) }, false);
        defer lease.release();
        lease.live_reserved_bytes = try controller.tryReserveLiveCapacityWithInfo(mib(128), info);
        try lease.retain(.{ .host_scratch_bytes = mib(64) });
        try std.testing.expectEqual(capacity - mib(64), controller.pendingCapacity());
        try lease.retain(.{ .host_scratch_bytes = mib(32) });
        try std.testing.expectEqual(capacity - mib(32), controller.pendingCapacity());
        lease.release();
        try std.testing.expectEqual(capacity, controller.live_capacity_bytes);
        try std.testing.expectEqual(pending, controller.live_pending_bytes);
    }
}

test "embeddinggemma2 live retained admission cannot credit a later kernel sample" {
    var controller = AdmissionController{};
    defer controller.deinit();
    const info = SystemMemoryInfo{ .total_bytes = gib(64), .available_bytes = gib(20) };
    const pending = try controller.tryReserveLiveCapacityWithInfo(mib(1), info);
    var lease = try controller.tryAcquire(.cpu, .{}, .{ .host_scratch_bytes = mib(128) }, false);
    defer lease.release();
    lease.live_reserved_bytes = try controller.tryReserveLiveCapacityWithInfo(mib(128), info);
    try lease.retain(.{ .host_scratch_bytes = mib(64) });
    const old_epoch = controller.live_epoch;
    controller.releaseLiveReservation(pending);
    const next = try controller.tryReserveLiveCapacityWithInfo(mib(1), info);
    defer controller.releaseLiveReservation(next);
    try std.testing.expect(controller.live_epoch != old_epoch);
    const capacity = controller.live_capacity_bytes;
    lease.release();
    try std.testing.expectEqual(capacity, controller.live_capacity_bytes);
}

test "physical memory clamping bounds unspecified unlimited domains" {
    const limits = clampDiscreteDeviceLimits(.{}, gib(24), gib(16));
    try std.testing.expect(limits.backend_limit_bytes > 0 and limits.backend_limit_bytes < gib(24));
    try std.testing.expect(limits.host_limit_bytes > 0);
    try std.testing.expect(limits.combined_limit_bytes > 0);
    var controller = AdmissionController{};
    try std.testing.expectError(error.ResourceLimitExceeded, controller.tryAcquire(.gpu, limits, .{ .backend_weight_bytes = gib(25) }, false));
    const unified = clampUnifiedDeviceLimits(.{}, gib(16));
    try std.testing.expectEqual(gib(16), unified.combined_limit_bytes);
    const tighter = clampDiscreteDeviceLimits(.{ .backend_limit_bytes = gib(4) }, gib(24), gib(16));
    try std.testing.expectEqual(gib(4), tighter.backend_limit_bytes);
}

test "LightOnOCR3 automatic CUDA recurrent state has serial admission and rollback" {
    var cfg = try gpt_mod.parseConfig(std.testing.allocator, @embedFile("../../models/testdata/lightonocr3/config-4b.json"));
    const host_state = try estimateGptGeneration(.cuda, .f16, cfg, 128, 64, 128);
    cfg.recurrent_device_only_state = true;
    const device_state = try estimateGptGeneration(.cuda, .f16, cfg, 128, 64, 128);
    const retained = try gptRecurrentBackendStateBytes(.cuda, cfg);
    try std.testing.expect(retained > 0);
    try std.testing.expectEqual(host_state.scratch_bytes + retained, device_state.scratch_bytes);
    try std.testing.expectEqual(@as(usize, 0), try gptRecurrentBackendStateBytes(.native, cfg));
    const host_scratch = try std.math.add(usize, host_state.scratch_bytes, host_state.host_metadata_bytes);
    var budget = RunBudget.init(.{ .scratch_limit_bytes = host_scratch });
    try std.testing.expectError(error.MemoryBudgetExceeded, budget.reserveEstimate(device_state));
    try std.testing.expectEqual(@as(usize, 0), budget.backend_kv_bytes);
    try std.testing.expectEqual(@as(usize, 0), budget.backend_scratch_bytes);
    budget.limits.scratch_limit_bytes = try std.math.add(usize, device_state.scratch_bytes, device_state.host_metadata_bytes);
    try budget.reserveEstimate(device_state);
    budget.releaseEstimate(device_state);
    try std.testing.expectEqual(@as(usize, 0), budget.backend_kv_bytes);
    try std.testing.expectEqual(@as(usize, 0), budget.backend_scratch_bytes);
}

test "LightOnOCR3 physical CUDA clamping preserves host scratch and KV within combined limits" {
    const requested = Limits{ .host_limit_bytes = mib(64), .backend_limit_bytes = mib(16), .combined_limit_bytes = mib(80), .kv_limit_bytes = mib(64), .scratch_limit_bytes = mib(64) };
    const discrete = clampDiscreteDeviceLimits(requested, gib(24), gib(2));
    const unified = clampUnifiedDeviceLimits(discrete, mib(80));
    for ([_]Limits{ discrete, unified }) |limits| {
        try std.testing.expectEqual(mib(64), limits.scratch_limit_bytes);
        try std.testing.expectEqual(mib(64), limits.kv_limit_bytes);
        var controller = AdmissionController{};
        defer controller.deinit();
        var scratch = try controller.tryAcquire(.gpu, limits, .{ .host_scratch_bytes = mib(48), .backend_scratch_bytes = mib(8) }, false);
        scratch.release();
        var kv = try controller.tryAcquire(.gpu, limits, .{ .host_kv_bytes = mib(48), .backend_kv_bytes = mib(8) }, false);
        kv.release();
        try std.testing.expectError(error.ResourceLimitExceeded, controller.tryAcquire(.gpu, limits, .{ .backend_scratch_bytes = mib(17) }, false));
        try std.testing.expectEqualDeep(AdmissionAmounts{}, controller.snapshot());
    }
    const tighter = clampUnifiedDeviceLimits(discrete, mib(40));
    try std.testing.expectEqual(mib(40), tighter.scratch_limit_bytes);
    try std.testing.expectEqual(mib(40), tighter.kv_limit_bytes);
    var controller = AdmissionController{};
    defer controller.deinit();
    try std.testing.expectError(error.ResourceLimitExceeded, controller.tryAcquire(.gpu, tighter, .{ .host_scratch_bytes = mib(33), .backend_scratch_bytes = mib(8) }, false));
    var explicit = requested;
    explicit.scratch_limit_bytes = mib(32);
    try std.testing.expectEqual(mib(32), clampDiscreteDeviceLimits(explicit, gib(24), gib(2)).scratch_limit_bytes);
}

const PartitionBudgetRecorder = struct {
    current: AdmissionAmounts = .{},
    references: usize = 1,
    reserves: usize = 0,
    releases: usize = 0,
    reject_context: bool = false,
    reject_retain: bool = false,
    controller: ?*AdmissionController = null,
    reconfiguration_blocked: bool = false,

    fn capability(self: *@This()) AdmissionResourceBudget {
        return .{ .context = self, .retain_context = retainContext, .release_context = releaseContext, .try_reserve = reserve, .retain = retain, .release = release };
    }
    fn retainContext(raw: *anyopaque) bool {
        const self: *@This() = @ptrCast(@alignCast(raw));
        if (self.reject_context) return false;
        self.references += 1;
        return true;
    }
    fn releaseContext(raw: *anyopaque) void {
        const self: *@This() = @ptrCast(@alignCast(raw));
        std.debug.assert(self.references > 1);
        self.references -= 1;
    }
    fn reserve(raw: *anyopaque, amounts: AdmissionAmounts) AdmissionResourceError!usize {
        const self: *@This() = @ptrCast(@alignCast(raw));
        if (self.reserves != 0) return error.ResourceLimitExceeded;
        self.reserves += 1;
        self.current = amounts;
        return 0x1166;
    }
    fn retain(raw: *anyopaque, token: usize, amounts: AdmissionAmounts) AdmissionResourceError!void {
        const self: *@This() = @ptrCast(@alignCast(raw));
        if (token != 0x1166) return error.ResourceLimitExceeded;
        if (self.reject_retain) return error.ResourceTemporarilyUnavailable;
        _ = subtractAdmissionAmounts(self.current, amounts) orelse return error.ResourceLimitExceeded;
        self.current = amounts;
    }
    fn release(raw: *anyopaque, token: usize) void {
        const self: *@This() = @ptrCast(@alignCast(raw));
        std.debug.assert(token == 0x1166);
        self.releases += 1;
        std.debug.assert(self.releases == 1);
        if (self.controller) |controller| {
            controller.configureResourceBudget(null) catch |err| {
                self.reconfiguration_blocked = err == error.ResourceBudgetInUse;
            };
        }
        self.current = .{};
    }
};

test "admission partition transfers ownership without another reservation or capacity gap" {
    const a = std.testing.allocator;
    var controller = AdmissionController{};
    defer controller.deinit();
    var source = try controller.tryAcquire(.gpu, .{ .combined_limit_bytes = 96 }, .{ .host_scratch_bytes = 32, .backend_scratch_bytes = 64 }, false);
    defer source.release();
    const original = controller.snapshot();
    var child = try source.partition(a, .{ .host_scratch_bytes = 16, .backend_scratch_bytes = 32 });
    defer child.release();
    try std.testing.expectEqualDeep(original, controller.snapshot());
    try std.testing.expectEqualDeep(AdmissionAmounts{ .host_scratch_bytes = 16, .backend_scratch_bytes = 32 }, source.amounts);
    try std.testing.expectError(error.InvalidAdmissionLeasePartition, source.partition(a, .{ .backend_scratch_bytes = 33 }));
    try std.testing.expectError(error.InvalidAdmissionLeasePartition, source.partition(a, .{}));
    try child.retain(.{ .backend_scratch_bytes = 24 });
    source.release();
    try std.testing.expectEqualDeep(AdmissionAmounts{ .backend_scratch_bytes = 24 }, controller.snapshot());
    child.release();
    try std.testing.expectEqualDeep(AdmissionAmounts{}, controller.snapshot());
}

test "admission partition retains one exact external token through nested splits and zero-byte members" {
    const a = std.testing.allocator;
    var recorder = PartitionBudgetRecorder{};
    var controller = AdmissionController{};
    defer controller.deinit();
    recorder.controller = &controller;
    try controller.configureResourceBudget(recorder.capability());
    var source = try controller.tryAcquire(.gpu, .{}, .{ .host_scratch_bytes = 128, .backend_scratch_bytes = 256 }, false);
    defer source.release();
    var child = try source.partition(a, .{ .host_scratch_bytes = 16, .backend_scratch_bytes = 64 });
    defer child.release();
    var nested = try child.partition(a, .{ .host_scratch_bytes = 8, .backend_scratch_bytes = 32 });
    defer nested.release();
    try std.testing.expectEqual(@as(usize, 1), recorder.reserves);
    try std.testing.expectEqual(@as(usize, 3), recorder.references);
    try std.testing.expectEqualDeep(AdmissionAmounts{ .host_scratch_bytes = 128, .backend_scratch_bytes = 256 }, controller.snapshot());
    try std.testing.expectEqualDeep(controller.snapshot(), recorder.current);
    try source.retain(.{ .host_scratch_bytes = 32, .backend_scratch_bytes = 128 });
    const before = controller.snapshot();
    recorder.reject_retain = true;
    try std.testing.expectError(error.ResourceTemporarilyUnavailable, nested.retain(.{ .backend_scratch_bytes = 16 }));
    try std.testing.expectEqualDeep(AdmissionAmounts{ .host_scratch_bytes = 8, .backend_scratch_bytes = 32 }, nested.amounts);
    try std.testing.expectEqualDeep(before, controller.snapshot());
    try std.testing.expectEqualDeep(before, recorder.current);
    recorder.reject_retain = false;
    source.release();
    try std.testing.expectEqualDeep(AdmissionAmounts{ .host_scratch_bytes = 16, .backend_scratch_bytes = 64 }, controller.snapshot());
    try child.retain(.{});
    try nested.retain(.{});
    try std.testing.expectEqualDeep(AdmissionAmounts{}, controller.snapshot());
    try std.testing.expectEqualDeep(AdmissionAmounts{}, recorder.current);
    try std.testing.expectEqual(@as(usize, 0), recorder.releases);
    try std.testing.expectError(error.ResourceBudgetInUse, controller.configureResourceBudget(null));
    child.release();
    try std.testing.expectEqual(@as(usize, 0), recorder.releases);
    nested.release();
    try std.testing.expectEqual(@as(usize, 1), recorder.releases);
    try std.testing.expect(recorder.reconfiguration_blocked);
    try controller.configureResourceBudget(null);
    try std.testing.expectEqual(@as(usize, 1), recorder.references);
}

test "admission partition allocation and producer lifetime failures leave the original token intact" {
    const a = std.testing.allocator;
    var recorder = PartitionBudgetRecorder{};
    var controller = AdmissionController{};
    defer controller.deinit();
    try controller.configureResourceBudget(recorder.capability());
    var source = try controller.tryAcquire(.cpu, .{}, .{ .host_scratch_bytes = 128 }, false);
    defer source.release();
    const original = source;
    var failing = std.testing.FailingAllocator.init(a, .{ .fail_index = 0 });
    try std.testing.expectError(error.OutOfMemory, source.partition(failing.allocator(), .{ .host_scratch_bytes = 64 }));
    try std.testing.expectEqualDeep(original, source);
    recorder.reject_context = true;
    try std.testing.expectError(error.ResourceOwnerShuttingDown, source.partition(a, .{ .host_scratch_bytes = 64 }));
    try std.testing.expectEqualDeep(original, source);
    try std.testing.expectEqual(@as(usize, 2), recorder.references);
    recorder.reject_context = false;
    var child = try source.partition(a, .{ .host_scratch_bytes = 64 });
    defer child.release();
    recorder.reject_retain = true;
    // An infallible child release conservatively keeps the old external peak
    // when its provider refuses a shrink; final release still consumes it once.
    child.release();
    try std.testing.expectEqual(@as(usize, 128), recorder.current.host_scratch_bytes);
    try std.testing.expectEqual(@as(usize, 64), controller.snapshot().host_scratch_bytes);
    source.release();
    try std.testing.expectEqual(@as(usize, 1), recorder.releases);
    try std.testing.expectEqualDeep(AdmissionAmounts{}, controller.snapshot());
}

test "admission partition splits pending and settled live-memory ownership exactly" {
    const a = std.testing.allocator;
    var controller = AdmissionController{};
    defer controller.deinit();
    var source = try controller.tryAcquire(.cpu, .{}, .{ .host_scratch_bytes = 128 }, false);
    defer source.release();
    // Deterministic sampled epoch; no platform/cgroup probe participates.
    controller.live_capacity_bytes = 1024;
    controller.live_pending_bytes = 128;
    controller.live_epoch = 17;
    source.live_reserved_bytes = 128;
    var child = try source.partition(a, .{ .host_scratch_bytes = 32 });
    defer child.release();
    try std.testing.expectEqual(@as(usize, 96), source.live_reserved_bytes);
    try std.testing.expectEqual(@as(usize, 32), child.live_reserved_bytes);
    try std.testing.expectEqual(@as(usize, 128), controller.live_pending_bytes);
    try source.retain(.{ .host_scratch_bytes = 64 });
    try std.testing.expectEqual(@as(usize, 32), controller.live_pending_bytes);
    try std.testing.expectEqual(@as(usize, 64), source.live_settled_bytes);
    var resident = try source.partition(a, .{ .host_scratch_bytes = 16 });
    defer resident.release();
    try std.testing.expectEqual(@as(usize, 16), resident.live_settled_bytes);
    try std.testing.expectEqual(@as(u64, 17), resident.live_settled_epoch);
    try std.testing.expectEqual(@as(usize, 48), source.live_settled_bytes);
    const capacity = controller.pendingCapacity();
    resident.release();
    try std.testing.expectEqual(capacity + 16, controller.pendingCapacity());
    source.release();
    child.release();
    try std.testing.expectEqual(@as(usize, 0), controller.live_pending_bytes);
    try std.testing.expectEqual(@as(usize, 0), controller.live_capacity_bytes);
    try std.testing.expectEqualDeep(AdmissionAmounts{}, controller.snapshot());
}

test "admission partition external promotion unwinds every allocation failure" {
    const Case = struct {
        fn run(a: std.mem.Allocator) !void {
            var recorder = PartitionBudgetRecorder{};
            var controller = AdmissionController{};
            defer {
                controller.deinit();
                std.debug.assert(recorder.references == 1 and recorder.releases == 1);
            }
            try controller.configureResourceBudget(recorder.capability());
            var source = try controller.tryAcquire(.cpu, .{}, .{ .host_scratch_bytes = 128 }, false);
            defer source.release();
            var child = try source.partition(a, .{ .host_scratch_bytes = 64 });
            defer child.release();
            var nested = try child.partition(a, .{ .host_scratch_bytes = 32 });
            defer nested.release();
            try source.retain(.{ .host_scratch_bytes = 32 });
            try child.retain(.{ .host_scratch_bytes = 16 });
            try std.testing.expectEqual(@as(usize, 1), recorder.reserves);
            try std.testing.expectEqual(@as(usize, 80), controller.snapshot().host_scratch_bytes);
        }
    };
    try platform.allocator.checkAllAllocationFailures(std.testing.allocator, Case.run, .{});
}

test "external partition metadata uses stable controller allocator and raw controllers preserve requested OOM" {
    const a = std.testing.allocator;
    for ([_]bool{ false, true }) |stable_owner| {
        var recorder = PartitionBudgetRecorder{};
        var controller = AdmissionController{ .metadata_allocator = if (stable_owner) a else null };
        defer controller.deinit();
        try controller.configureResourceBudget(recorder.capability());
        var source = try controller.tryAcquire(.cpu, .{}, .{ .host_scratch_bytes = 32 }, false);
        defer source.release();
        var failing = std.testing.FailingAllocator.init(a, .{ .fail_index = 0 });
        if (stable_owner) {
            var child = try source.partition(failing.allocator(), .{ .host_scratch_bytes = 16 });
            defer child.release();
            try std.testing.expectEqual(@as(usize, 0), failing.allocations);
            try std.testing.expect(!failing.has_induced_failure);
            const owner = child.shared_external.?;
            try std.testing.expect(owner.allocator.ptr == a.ptr and owner.allocator.vtable == a.vtable);
            source.release();
            child.release();
            try std.testing.expectEqual(@as(usize, 1), recorder.releases);
        } else {
            try std.testing.expectError(error.OutOfMemory, source.partition(failing.allocator(), .{ .host_scratch_bytes = 16 }));
            try std.testing.expect(failing.has_induced_failure);
            try std.testing.expectEqual(AdmissionAmounts{ .host_scratch_bytes = 32 }, source.amounts);
            try std.testing.expect(source.shared_external == null and source.external_lease != null);
            source.release();
            try std.testing.expectEqual(@as(usize, 1), recorder.releases);
        }
        try std.testing.expectEqual(AdmissionAmounts{}, controller.snapshot());
    }
}

test "admission prepared partition abort preserves exact external token and original amounts" {
    var controller = AdmissionController{};
    defer controller.deinit();
    var budget = PartitionBudgetRecorder{};
    try controller.configureResourceBudget(budget.capability());
    var original = try controller.tryAcquire(.gpu, .{}, .{ .backend_kv_bytes = 96 }, false);
    defer original.release();
    const before = controller.snapshot();
    var pending = try original.preparePartition(std.testing.allocator, .{ .backend_kv_bytes = 32 });
    try std.testing.expectEqual(@as(usize, 96), original.amounts.backend_kv_bytes);
    try std.testing.expect(original.external_lease != null and original.shared_external == null);
    try std.testing.expectEqual(@as(usize, 1), controller.shared_external_owners);
    pending.abort();
    try std.testing.expectEqual(@as(usize, 0), controller.shared_external_owners);
    try std.testing.expectEqual(before.backend_kv_bytes, controller.snapshot().backend_kv_bytes);
    try std.testing.expectEqual(@as(usize, 1), budget.reserves);
    try std.testing.expectEqual(@as(usize, 0), budget.releases);
    try std.testing.expectEqual(@as(usize, 2), budget.references); // controller + fixture
    var child = try original.partition(std.testing.allocator, .{ .backend_kv_bytes = 32 });
    defer child.release();
    var second = try original.preparePartition(std.testing.allocator, .{ .backend_kv_bytes = 16 });
    second.abort();
    try std.testing.expectEqual(@as(usize, 64), original.amounts.backend_kv_bytes);
    try std.testing.expectEqual(@as(usize, 96), budget.current.backend_kv_bytes);
    try std.testing.expectEqual(@as(usize, 1), budget.reserves);
}

test "permanent admission limits win over unrelated host contention" {
    var controller = AdmissionController{ .shared_limits = .{ .host_limit_bytes = 100 } };
    var held = try controller.tryAcquire(.cpu, .{}, .{ .host_weight_bytes = 80 }, false);
    defer held.release();
    const cases = [_]AdmissionRequest{
        .{ .backend_class = .cpu, .limits = .{ .scratch_limit_bytes = 20 }, .amounts = .{ .host_scratch_bytes = 30 } },
        .{ .backend_class = .cpu, .limits = .{ .kv_limit_bytes = 20 }, .amounts = .{ .host_kv_bytes = 30 } },
        .{ .backend_class = .gpu, .limits = .{ .backend_limit_bytes = 20 }, .amounts = .{ .host_scratch_bytes = 30, .backend_scratch_bytes = 30 } },
        .{ .backend_class = .gpu, .limits = .{ .combined_limit_bytes = 40 }, .amounts = .{ .host_scratch_bytes = 30, .backend_scratch_bytes = 30 } },
    };
    for (cases) |request| {
        var pressure: ?AdmissionPressure = null;
        try std.testing.expectError(error.ResourceLimitExceeded, controller.tryAcquireRequestsWithPressure(&.{request}, false, &pressure));
        try std.testing.expect(pressure == null);
        try std.testing.expectEqual(@as(usize, 80), controller.snapshot().hostTotalBytes());
    }
    // The first component would contend, but another component cannot fit
    // even alone. Atomic multi-domain requests must report that permanent
    // cause without reserving either component.
    try std.testing.expectError(error.ResourceLimitExceeded, controller.tryAcquireRequests(&.{
        .{ .backend_class = .cpu, .limits = .{}, .amounts = .{ .host_scratch_bytes = 30 } },
        .{ .backend_class = .gpu, .limits = .{ .backend_limit_bytes = 20 }, .amounts = .{ .backend_scratch_bytes = 30 } },
    }, false));
    try std.testing.expectEqual(@as(usize, 80), controller.snapshot().hostTotalBytes());
    // A feasible request still reports temporary contention and recovers.
    try std.testing.expectError(error.ResourceTemporarilyUnavailable, controller.tryAcquire(.cpu, .{}, .{ .host_scratch_bytes = 30 }, false));
    held.release();
    var recovered = try controller.tryAcquire(.cpu, .{}, .{ .host_scratch_bytes = 30 }, false);
    recovered.release();
    try std.testing.expectEqual(@as(usize, 0), controller.snapshot().hostTotalBytes());
}

const ReentrantPartitionBudgetProbe = struct {
    base: PartitionBudgetRecorder = .{},
    owner: ?*SharedExternalAdmission = null,
    release_first: ?*AdmissionLease = null,
    release_second: ?*AdmissionLease = null,
    busy_member: ?*AdmissionLease = null,
    armed: bool = false,
    fail_armed: bool = false,
    lock_violation: bool = false,
    busy_seen: bool = false,
    busy_atomic: bool = true,
    retain_calls: usize = 0,
    release_observed_inside_retain: bool = false,
    pause: bool = false,
    paused_once: bool = false,
    entered: std.atomic.Value(bool) = .init(false),
    proceed: std.atomic.Value(bool) = .init(false),

    fn capability(self: *@This()) AdmissionResourceBudget {
        return .{ .context = self, .retain_context = retainContext, .release_context = releaseContext, .try_reserve = reserve, .retain = retain, .release = release };
    }
    fn retainContext(raw: *anyopaque) bool {
        const self: *@This() = @ptrCast(@alignCast(raw));
        return PartitionBudgetRecorder.retainContext(&self.base);
    }
    fn releaseContext(raw: *anyopaque) void {
        const self: *@This() = @ptrCast(@alignCast(raw));
        PartitionBudgetRecorder.releaseContext(&self.base);
    }
    fn reserve(raw: *anyopaque, amounts: AdmissionAmounts) AdmissionResourceError!usize {
        const self: *@This() = @ptrCast(@alignCast(raw));
        return PartitionBudgetRecorder.reserve(&self.base, amounts);
    }
    fn checkUnlocked(self: *@This()) bool {
        if (self.owner) |owner| {
            if (owner.mutex.tryLock()) owner.mutex.unlock() else {
                self.lock_violation = true;
                return false; // old implementation fails without a test hang
            }
        }
        if (self.base.controller) |controller| {
            if (controller.mutex.tryLock()) controller.mutex.unlock() else {
                self.lock_violation = true;
                return false;
            }
        }
        return true;
    }
    fn retain(raw: *anyopaque, token: usize, amounts: AdmissionAmounts) AdmissionResourceError!void {
        const self: *@This() = @ptrCast(@alignCast(raw));
        if (!self.checkUnlocked()) return error.ResourceTemporarilyUnavailable;
        self.retain_calls += 1;
        if (self.pause and !self.paused_once) {
            self.paused_once = true;
            self.entered.store(true, .release);
            while (!self.proceed.load(.acquire)) std.atomic.spinLoopHint();
        }
        if (self.armed) {
            self.armed = false;
            if (self.busy_member) |member| {
                const before = member.amounts;
                member.retain(.{}) catch |err| {
                    self.busy_seen = err == error.ResourceTemporarilyUnavailable;
                };
                self.busy_atomic = std.meta.eql(before, member.amounts);
            }
            if (self.release_first) |member| member.release();
            if (self.release_second) |member| member.release();
            self.release_observed_inside_retain = self.base.releases != 0;
            if (self.fail_armed) {
                self.fail_armed = false;
                return error.ResourceTemporarilyUnavailable;
            }
        }
        return PartitionBudgetRecorder.retain(&self.base, token, amounts);
    }
    fn release(raw: *anyopaque, token: usize) void {
        const self: *@This() = @ptrCast(@alignCast(raw));
        _ = self.checkUnlocked();
        PartitionBudgetRecorder.release(&self.base, token);
        self.owner = null; // metadata may die before provider context unpin
    }
};

fn reentrantSharedReductionCase(fail: bool, refuse_drain: bool) !void {
    const a = std.testing.allocator;
    var failing = std.testing.FailingAllocator.init(a, .{});
    var probe: ReentrantPartitionBudgetProbe = .{};
    var controller: AdmissionController = .{ .metadata_allocator = failing.allocator() };
    defer controller.deinit();
    probe.base.controller = &controller;
    try controller.configureResourceBudget(probe.capability());
    var source = try controller.tryAcquire(.gpu, .{}, .{ .backend_scratch_bytes = 80 }, false);
    defer source.release();
    var child = try source.partition(a, .{ .backend_scratch_bytes = 20 });
    defer child.release();
    var sibling = try source.partition(a, .{ .backend_scratch_bytes = 20 });
    defer sibling.release();
    probe.owner = source.shared_external.?;
    probe.release_first = &child;
    probe.busy_member = &sibling;
    probe.fail_armed = fail;
    probe.base.reject_retain = refuse_drain;
    probe.armed = true;
    failing.fail_index = failing.alloc_index;
    failing.resize_fail_index = failing.resize_index;
    if (fail) {
        try std.testing.expectError(error.ResourceTemporarilyUnavailable, source.retain(.{ .backend_scratch_bytes = 20 }));
    } else try source.retain(.{ .backend_scratch_bytes = 20 });
    try std.testing.expect(probe.busy_seen and probe.busy_atomic);
    try std.testing.expect(!probe.lock_violation);
    try std.testing.expect(child.controller == null);
    try std.testing.expectEqual(@as(usize, if (fail) 40 else 20), source.amounts.backend_scratch_bytes);
    try std.testing.expectEqual(@as(usize, 20), sibling.amounts.backend_scratch_bytes);
    const expected: usize = if (fail) 60 else 40;
    try std.testing.expectEqual(expected, controller.snapshot().backend_scratch_bytes);
    try std.testing.expectEqual(if (refuse_drain) @as(usize, 80) else expected, probe.base.current.backend_scratch_bytes);
    try std.testing.expectEqual(@as(usize, 2), probe.retain_calls); // initial+coalesced
    try std.testing.expectEqual(@as(usize, 0), probe.base.releases);
    source.release();
    sibling.release();
    try std.testing.expectEqual(@as(usize, 1), probe.base.reserves);
    try std.testing.expectEqual(@as(usize, 1), probe.base.releases);
    try std.testing.expect(probe.base.reconfiguration_blocked);
    try std.testing.expectEqualDeep(AdmissionAmounts{}, controller.snapshot());
    try std.testing.expect(!failing.has_induced_failure);
    try controller.configureResourceBudget(null);
    try std.testing.expectEqual(@as(usize, 1), probe.base.references);
}

test "shared external callbacks reenter another partition without mutex or failure atomicity violations" {
    try reentrantSharedReductionCase(false, false);
    try reentrantSharedReductionCase(true, false);
    try reentrantSharedReductionCase(true, true);
}

test "shared external final zero members remain pinned through reentrant callback and release same token once" {
    const a = std.testing.allocator;
    var probe: ReentrantPartitionBudgetProbe = .{};
    var controller: AdmissionController = .{};
    defer controller.deinit();
    probe.base.controller = &controller;
    try controller.configureResourceBudget(probe.capability());
    var source = try controller.tryAcquire(.gpu, .{}, .{ .backend_scratch_bytes = 80 }, false);
    defer source.release();
    var child = try source.partition(a, .{ .backend_scratch_bytes = 20 });
    defer child.release();
    var sibling = try source.partition(a, .{ .backend_scratch_bytes = 20 });
    defer sibling.release();
    probe.owner = source.shared_external.?;
    try source.retain(.{});
    try child.retain(.{});
    try sibling.retain(.{});
    try std.testing.expectEqualDeep(AdmissionAmounts{}, controller.snapshot());
    probe.release_first = &child;
    probe.release_second = &sibling;
    probe.armed = true;
    source.release();
    try std.testing.expect(!probe.release_observed_inside_retain);
    try std.testing.expect(!probe.lock_violation);
    try std.testing.expectEqual(@as(usize, 1), probe.base.reserves);
    try std.testing.expectEqual(@as(usize, 1), probe.base.releases);
    try std.testing.expect(probe.base.reconfiguration_blocked); // count-only exclusion
    try std.testing.expectEqual(@as(usize, 2), probe.base.references); // provider pin now dropped
    try controller.configureResourceBudget(null);
    try std.testing.expectEqual(@as(usize, 1), probe.base.references);
}

test "shared external callback pin survives other threads releasing every remaining member" {
    if (builtin.single_threaded) return error.SkipZigTest;
    const a = std.testing.allocator;
    var probe: ReentrantPartitionBudgetProbe = .{};
    var controller: AdmissionController = .{};
    defer controller.deinit();
    probe.base.controller = &controller;
    try controller.configureResourceBudget(probe.capability());
    var source = try controller.tryAcquire(.gpu, .{}, .{ .backend_scratch_bytes = 80 }, false);
    defer source.release();
    var child = try source.partition(a, .{ .backend_scratch_bytes = 20 });
    defer child.release();
    var sibling = try source.partition(a, .{ .backend_scratch_bytes = 20 });
    defer sibling.release();
    probe.owner = source.shared_external.?;
    probe.pause = true;
    const Worker = struct {
        fn run(lease: *AdmissionLease) void {
            lease.release();
        }
    };
    const worker = try std.Thread.spawn(.{}, Worker.run, .{&source});
    var joined = false;
    defer if (!joined) {
        probe.proceed.store(true, .release);
        worker.join();
    };
    const deadline = platform.time.monotonicNs() + 5 * std.time.ns_per_s;
    while (!probe.entered.load(.acquire) and platform.time.monotonicNs() < deadline) std.atomic.spinLoopHint();
    try std.testing.expect(probe.entered.load(.acquire));
    child.release();
    sibling.release();
    try std.testing.expectEqual(@as(usize, 0), probe.base.releases);
    try std.testing.expectEqual(@as(usize, 3), probe.base.references);
    try std.testing.expectEqual(@as(usize, 1), controller.shared_external_owners);
    probe.proceed.store(true, .release);
    worker.join();
    joined = true;
    try std.testing.expectEqual(@as(usize, 1), probe.base.reserves);
    try std.testing.expectEqual(@as(usize, 1), probe.base.releases);
    try std.testing.expect(!probe.lock_violation);
    try std.testing.expectEqualDeep(AdmissionAmounts{}, controller.snapshot());
    try controller.configureResourceBudget(null);
    try std.testing.expectEqual(@as(usize, 1), probe.base.references);
}

test "shared external callback can release its already detached caller handle idempotently" {
    const a = std.testing.allocator;
    var probe: ReentrantPartitionBudgetProbe = .{};
    var controller: AdmissionController = .{};
    defer controller.deinit();
    probe.base.controller = &controller;
    try controller.configureResourceBudget(probe.capability());
    var source = try controller.tryAcquire(.gpu, .{}, .{ .backend_scratch_bytes = 80 }, false);
    defer source.release();
    var child = try source.partition(a, .{ .backend_scratch_bytes = 20 });
    defer child.release();
    probe.owner = source.shared_external.?;
    probe.release_first = &source;
    probe.release_second = &child;
    probe.armed = true;
    source.release();
    try std.testing.expect(source.controller == null and source.shared_external == null);
    try std.testing.expectEqualDeep(AdmissionAmounts{}, source.amounts);
    try std.testing.expect(child.controller == null);
    try std.testing.expect(!probe.lock_violation);
    try std.testing.expect(!probe.release_observed_inside_retain);
    try std.testing.expectEqual(@as(usize, 1), probe.base.reserves);
    try std.testing.expectEqual(@as(usize, 1), probe.base.releases);
    try std.testing.expectEqualDeep(AdmissionAmounts{}, controller.snapshot());
    try controller.configureResourceBudget(null);
    try std.testing.expectEqual(@as(usize, 1), probe.base.references);
}

test "Native generation independently declares recurrent host state without borrowing KV or original scratch floor" {
    const cfg = gpt_mod.Config{ .family = .qwen3_5, .hidden_size = 4, .num_hidden_layers = 5, .num_attention_heads = 1, .num_key_value_heads = 1, .intermediate_size = 8, .vocab_size = 16, .qwen35_has_linear_attention = true, .qwen35_full_attention_interval = 4, .qwen35_linear_num_key_heads = 1, .qwen35_linear_num_value_heads = 1, .qwen35_linear_key_head_dim = 2, .qwen35_linear_value_head_dim = 2, .qwen35_linear_conv_kernel_dim = 4 };
    var ordinary = cfg;
    ordinary.qwen35_has_linear_attention = false;
    const base = try estimateGptGeneration(.native, .f32, ordinary, 4, 2, 4);
    const owned = try estimateGptGeneration(.native, .f32, cfg, 4, 2, 4);
    const state_bytes = try @import("../../execution/recurrent_state_admission.zig").NativeHostState.requiredBytes(cfg);
    try std.testing.expectEqual(base.kv_bytes, owned.kv_bytes);
    try std.testing.expectEqual(base.scratch_bytes + state_bytes, owned.scratch_bytes);
    try std.testing.expectEqual(base.host_metadata_bytes, owned.host_metadata_bytes);
    const complete_scratch = try std.math.add(usize, owned.scratch_bytes, owned.host_metadata_bytes);
    var below = RunBudget.init(.{ .scratch_limit_bytes = complete_scratch - 1 });
    try std.testing.expectError(error.MemoryBudgetExceeded, below.reserveEstimate(owned));
    var exact = RunBudget.init(.{ .scratch_limit_bytes = complete_scratch });
    try exact.reserveEstimate(owned);
}

test "Native generation header-only Qwen cache remains an exact independent primary component" {
    const cfg = gpt_mod.Config{ .family = .qwen3_5, .hidden_size = 4, .num_hidden_layers = 5, .num_attention_heads = 1, .num_key_value_heads = 1, .intermediate_size = 8, .vocab_size = 16, .qwen35_has_linear_attention = true, .qwen35_full_attention_interval = 1, .qwen35_linear_num_key_heads = 1, .qwen35_linear_num_value_heads = 1, .qwen35_linear_key_head_dim = 2, .qwen35_linear_value_head_dim = 2, .qwen35_linear_conv_kernel_dim = 4 };
    var no_cache = cfg;
    no_cache.qwen35_has_linear_attention = false;
    const base = try estimateGptGeneration(.native, .f32, no_cache, 4, 1, 4);
    const actual = try estimateGptGeneration(.native, .f32, cfg, 4, 1, 4);
    const required = try @import("../../execution/recurrent_state_admission.zig").NativeHostState.requiredBytes(cfg);
    try std.testing.expect(required > 0);
    try std.testing.expectEqual(base.kv_bytes, actual.kv_bytes);
    try std.testing.expectEqual(base.scratch_bytes + required, actual.scratch_bytes);
    try std.testing.expectEqual(base.host_metadata_bytes, actual.host_metadata_bytes);
    const complete_scratch = try std.math.add(usize, actual.scratch_bytes, actual.host_metadata_bytes);
    var below = RunBudget.init(.{ .scratch_limit_bytes = complete_scratch - 1 });
    try std.testing.expectError(error.MemoryBudgetExceeded, below.reserveEstimate(actual));
    var exact = RunBudget.init(.{ .scratch_limit_bytes = complete_scratch });
    try exact.reserveEstimate(actual);
}

test "generation host metadata remains independent checked host scratch across budget and controller amounts" {
    const estimate = Estimate{ .prompt_tokens = 1, .retained_tokens = 2, .kv_bytes = 40, .kv_tier = .backend, .scratch_bytes = 50, .scratch_tier = .backend, .host_metadata_bytes = 10 };
    const amounts = try AdmissionAmounts.fromEstimate(estimate);
    try std.testing.expectEqualDeep(AdmissionAmounts{ .backend_kv_bytes = 40, .backend_scratch_bytes = 50, .host_scratch_bytes = 10 }, amounts);
    var below = RunBudget.init(.{ .host_limit_bytes = 9 });
    try std.testing.expectError(error.MemoryBudgetExceeded, below.reserveEstimate(estimate));
    try std.testing.expectEqual(@as(usize, 0), below.hostTotalBytes());
    try std.testing.expectEqual(@as(usize, 0), below.backendTotalBytes());
    var exact = RunBudget.init(.{ .host_limit_bytes = 10, .backend_limit_bytes = 90, .combined_limit_bytes = 100 });
    try exact.reserveEstimate(estimate);
    try std.testing.expectEqual(@as(usize, 10), exact.host_scratch_bytes);
    try std.testing.expectEqual(@as(usize, 50), exact.backend_scratch_bytes);
    try std.testing.expectEqual(@as(usize, 40), exact.backend_kv_bytes);
    exact.releaseEstimate(estimate);
    try std.testing.expectEqual(@as(usize, 0), exact.hostTotalBytes());
    try std.testing.expectEqual(@as(usize, 0), exact.backendTotalBytes());
    var native = estimate;
    native.scratch_tier = .host;
    try std.testing.expectEqual(@as(usize, 60), (try AdmissionAmounts.fromEstimate(native)).host_scratch_bytes);
    native.scratch_bytes = std.math.maxInt(usize);
    try std.testing.expectError(error.ResourceLimitExceeded, AdmissionAmounts.fromEstimate(native));
}

test "generation host metadata adds both simultaneous prepared KV spill owners to state view history" {
    const cfg = gpt_mod.Config{ .hidden_size = 4, .num_hidden_layers = 1, .num_attention_heads = 1, .num_key_value_heads = 1, .intermediate_size = 8, .vocab_size = 16 };
    const estimate = try estimateGptGeneration(.native, .f32, cfg, 24000, 1, 1);
    const view_bytes = try @import("../kv/view_metadata.zig").hostBytes(24001, generation_kv_page_size_tokens, false);
    const generated_spills = try @import("../kv/writable_blocks.zig").spillHostBytes(24001, 1, 0, generation_kv_page_size_tokens, false);
    const owner_spills = try @import("../kv/writable_blocks.zig").spillHostBytes(24001, 24000, 0, generation_kv_page_size_tokens, false);
    // One generated token cannot spill the acquired-ID inline array. The
    // independently large front-retirement array must still be declared.
    try std.testing.expectEqual(@as(usize, (1501 + 1) * @sizeOf(@import("../kv/block.zig").KvBlockId)), generated_spills);
    // A full 24000-row prefill also spills its acquired-page IDs. Prompt and
    // generated phases are sequential; one maximum bound covers both owners.
    try std.testing.expectEqual(@as(usize, (1501 + 1502) * @sizeOf(@import("../kv/block.zig").KvBlockId)), owner_spills);
    try std.testing.expectEqual(try std.math.add(usize, view_bytes, try std.math.mul(usize, 2, owner_spills)), estimate.host_metadata_bytes);
    try std.testing.expect(estimate.host_metadata_bytes > view_bytes);
    var below = RunBudget.init(.{ .host_limit_bytes = estimate.host_metadata_bytes - 1 });
    var host_only = estimate;
    host_only.kv_bytes = 0;
    host_only.scratch_bytes = 0;
    try std.testing.expectError(error.MemoryBudgetExceeded, below.reserveEstimate(host_only));
    try std.testing.expectEqual(@as(usize, 0), below.hostTotalBytes());
    var exact = RunBudget.init(.{ .host_limit_bytes = estimate.host_metadata_bytes });
    try exact.reserveEstimate(host_only);
    exact.releaseEstimate(host_only);
    try std.testing.expectEqual(@as(usize, 0), exact.hostTotalBytes());
}

test "shared invocation quotas aggregate CPU and GPU KV and scratch atomically" {
    inline for (.{ true, false }) |kv| {
        var controller = AdmissionController{};
        controller.tightenInvocationQuotas(if (kv) .{ .kv_limit_bytes = 8 } else .{ .scratch_limit_bytes = 8 });
        // A later, wider consumer cannot relax the invocation's policy.
        controller.tightenInvocationQuotas(.{ .kv_limit_bytes = 80, .scratch_limit_bytes = 80 });
        const cpu = if (kv) AdmissionAmounts{ .host_kv_bytes = 6 } else AdmissionAmounts{ .host_scratch_bytes = 6 };
        const gpu = if (kv) AdmissionAmounts{ .backend_kv_bytes = 6 } else AdmissionAmounts{ .backend_scratch_bytes = 6 };
        var first = try controller.tryAcquire(.cpu, .{}, cpu, false);
        defer first.release();
        var pressure: ?AdmissionPressure = null;
        try std.testing.expectError(error.ResourceTemporarilyUnavailable, controller.tryAcquireWithPressure(.gpu, .{}, gpu, false, &pressure));
        try std.testing.expectEqualDeep(cpu, controller.snapshot());
        try std.testing.expectEqual(if (kv) AdmissionPressure.shared_kv else AdmissionPressure.shared_scratch, pressure.?);
        first.release();
        var second = try controller.tryAcquire(.gpu, .{}, gpu, false);
        second.release();
        try std.testing.expectEqualDeep(AdmissionAmounts{}, controller.snapshot());
        try std.testing.expectError(error.ResourceLimitExceeded, controller.tryAcquireRequests(&.{
            .{ .backend_class = .cpu, .limits = .{}, .amounts = cpu },
            .{ .backend_class = .gpu, .limits = .{}, .amounts = gpu },
        }, false));
        try std.testing.expectEqualDeep(AdmissionAmounts{}, controller.snapshot());
    }
}

test "generation budget preserves managed prefill shape and external KV ownership" {
    const cfg = gpt_mod.Config{ .hidden_size = 8, .num_hidden_layers = 1, .num_attention_heads = 1, .num_key_value_heads = 1, .attention_head_dim = 8, .vocab_size = 1, .position_encoding = .rope };
    const component = GptGenerationBudgetComponent{ .backend = .native, .kv_dtype = .f32, .config = cfg, .backend_owns_kv = true, .fixed_prefill_shape = true };
    const expected = try component.estimate(200, 8, 200);
    try std.testing.expectEqual(@as(usize, 0), expected.kv_bytes);
    const expected_scratch = try std.math.add(usize, expected.scratch_bytes, expected.host_metadata_bytes);
    try std.testing.expect(expected.host_metadata_bytes > 0);
    var roomy = RunBudget.init(.{ .scratch_limit_bytes = expected_scratch });
    const admitted = try reserveGptGenerationPrefill(&roomy, &.{component}, 200, 8, 32);
    try std.testing.expectEqual(@as(usize, 200), admitted.max_chunk_rows);
    try std.testing.expectEqual(expected_scratch, admitted.max_scratch_bytes);
    try std.testing.expectEqual(expected_scratch, roomy.scratchTotalBytes());
    var tight = RunBudget.init(.{ .scratch_limit_bytes = expected_scratch - 1 });
    try std.testing.expectError(error.MemoryBudgetExceeded, reserveGptGenerationPrefill(&tight, &.{component}, 200, 8, 32));
    try std.testing.expectEqual(@as(usize, 0), tight.scratchTotalBytes());
}

test "managed PJRT metadata residency cannot refund a newer pressure epoch" {
    var controller = AdmissionController{};
    defer controller.deinit();
    const info = SystemMemoryInfo{ .total_bytes = gib(64), .available_bytes = gib(20) };
    const anchor = try controller.tryReserveLiveCapacityWithInfo(mib(1), info);
    var reservation = try controller.reserveLiveCapacity(64 * 1024);
    var first = reservation.materialize(1024);
    var second = reservation.materialize(1024);
    first.release();
    reservation.release();
    try std.testing.expectEqual(anchor, controller.live_pending_bytes);
    const epoch = controller.live_epoch;
    controller.releaseLiveReservation(anchor);
    const next = try controller.tryReserveLiveCapacityWithInfo(mib(1), info);
    defer controller.releaseLiveReservation(next);
    try std.testing.expect(controller.live_epoch != epoch);
    const capacity = controller.live_capacity_bytes;
    second.release();
    second.release();
    try std.testing.expectEqual(capacity, controller.live_capacity_bytes);
    // An unavailable physical probe preserves the controller's existing
    // fail-open contract without manufacturing pending reservations to refund.
    var untracked = LiveReservation{ .controller = &controller, .remaining = 1024, .tracked = false };
    var resident = untracked.materialize(512);
    untracked.release();
    resident.release();
    try std.testing.expectEqual(next, controller.live_pending_bytes);
    try std.testing.expectEqual(capacity, controller.live_capacity_bytes);
}

test "required model residency distinguishes impossible media loads from contention" {
    var controller = AdmissionController{};
    const limits = Limits{ .host_limit_bytes = 100, .combined_limit_bytes = 200 };
    var model = try controller.tryAcquire(.gpu, limits, .{ .host_weight_bytes = 90 }, false);
    defer model.release();
    var exceeded: ?AdmissionAmounts.LimitExceeded = null;
    const request = AdmissionRequest{ .backend_class = .gpu, .limits = limits, .amounts = .{ .host_weight_bytes = 20 }, .required_residency = .fromLease(model), .limit_exceeded = &exceeded };
    try std.testing.expectError(error.ResourceLimitExceeded, controller.tryAcquireRequests(&.{request}, false));
    try std.testing.expectEqual(AdmissionAmounts.LimitExceeded{ .limit = .host, .requested_bytes = 110, .limit_bytes = 100 }, exceeded.?);
    // The same occupancy is temporary if the resident model is unrelated.
    try std.testing.expectError(error.ResourceTemporarilyUnavailable, controller.tryAcquire(.gpu, limits, request.amounts, false));
    var fitting = request;
    fitting.amounts.host_weight_bytes = 10;
    var encoder = try controller.tryAcquireRequests(&.{fitting}, false);
    defer encoder.release();
    try std.testing.expectEqual(@as(?AdmissionAmounts.LimitExceeded, null), exceeded);
    try std.testing.expectEqual(@as(usize, 100), controller.snapshot().hostTotalBytes());
}

test "unified memory default admits Gemma weights and media encoder in the shared pool" {
    if (builtin.os.tag != .macos) return error.SkipZigTest;
    const limits = deriveLimitsForBackend(.gpu, .{ .total_bytes = gib(36), .available_bytes = gib(36) });
    const safe_pool = gib(36) - liveHostMemoryHeadroom(gib(36));
    try std.testing.expectEqual(safe_pool, limits.host_limit_bytes);
    try std.testing.expectEqual(safe_pool, limits.combined_limit_bytes);
    var controller = AdmissionController{};
    controller.configureSharedLimits(.{ .host_limit_bytes = safe_pool, .unified_limit_bytes = safe_pool });
    var weights = try controller.tryAcquire(.gpu, limits, .{ .host_weight_bytes = 5315805258 }, false);
    defer weights.release();
    var encoder = try controller.tryAcquireRequests(&.{.{ .backend_class = .gpu, .limits = limits, .amounts = .{ .host_weight_bytes = 991552256 }, .required_residency = .fromLease(weights) }}, false);
    defer encoder.release();
    const capped = applyLimitOverrides(limits, .{ .host_limit_bytes = 5423376736 });
    try std.testing.expectError(error.ResourceLimitExceeded, controller.tryAcquireRequests(&.{.{ .backend_class = .gpu, .limits = capped, .amounts = .{ .host_weight_bytes = 991552256 }, .required_residency = .fromLease(weights) }}, false));
}

test "required residency admission preserves CPU and GPU policy domains" {
    var controller = AdmissionController{};
    controller.configureSharedLimits(.{ .host_limit_bytes = 150 });
    var weights = try controller.tryAcquire(.gpu, .{ .host_limit_bytes = 60 }, .{ .host_weight_bytes = 40 }, false);
    defer weights.release();
    var tokenizer = try controller.tryAcquire(.cpu, .{ .host_limit_bytes = 100 }, .{ .host_weight_bytes = 70 }, false);
    defer tokenizer.release();
    const required = try Residency.fromLease(weights).merge(.fromLease(tokenizer));
    var request = try controller.tryAcquireRequests(&.{.{ .backend_class = .gpu, .limits = .{ .host_limit_bytes = 60 }, .amounts = .{ .host_scratch_bytes = 20 }, .required_residency = required }}, false);
    defer request.release();
    try std.testing.expectEqual(@as(usize, 60), controller.snapshotBackend(.gpu).hostTotalBytes());
    try std.testing.expectEqual(@as(usize, 70), controller.snapshotBackend(.cpu).hostTotalBytes());
}

test "model residency admission publication stays coherent across concurrent updates" {
    if (builtin.single_threaded or builtin.os.tag == .freestanding) return error.SkipZigTest;
    const Writer = struct {
        fn run(source: *ResidencySource) void {
            for (1..10001) |i| source.replace(.{ .by_backend = .{ .{ .host_weight_bytes = i }, .{ .backend_weight_bytes = i * 2 } } });
        }
    };
    var source = ResidencySource{};
    var writer = try std.testing.io.concurrent(Writer.run, .{&source});
    defer writer.await(std.testing.io);
    for (0..10000) |_| {
        const value = source.snapshot();
        try std.testing.expectEqual(value.by_backend[0].host_weight_bytes * 2, value.by_backend[1].backend_weight_bytes);
    }
}

test "request admission failure sinks preserve concurrent isolation" {
    if (builtin.single_threaded or builtin.os.tag == .freestanding) return error.SkipZigTest;
    const Probe = struct {
        controller: *AdmissionController,
        failure: *AdmissionFailure,
        bytes: usize,
        fn run(self: @This()) !void {
            for (0..1000) |_| {
                try std.testing.expectError(error.ResourceLimitExceeded, self.controller.tryAcquireRequests(&.{.{
                    .backend_class = .cpu,
                    .limits = .{ .host_limit_bytes = 100 },
                    .amounts = .{ .host_scratch_bytes = self.bytes },
                    .failure = self.failure,
                }}, false));
                try std.testing.expectEqual(self.bytes, self.failure.snapshot().?.requested_bytes);
            }
        }
    };
    var controller = AdmissionController{};
    var first = AdmissionFailure{};
    var second = AdmissionFailure{};
    var one = try std.testing.io.concurrent(Probe.run, .{Probe{ .controller = &controller, .failure = &first, .bytes = 110 }});
    var two = try std.testing.io.concurrent(Probe.run, .{Probe{ .controller = &controller, .failure = &second, .bytes = 120 }});
    try one.await(std.testing.io);
    try two.await(std.testing.io);
    try std.testing.expectEqual(@as(usize, 0), controller.snapshot().hostTotalBytes());
}

test "CPU scratch scales with the safe pool while total reservations remain bounded" {
    for ([_]usize{ mib(128), gib(2), gib(8), gib(32), gib(128) }) |total| {
        const limits = deriveLimitsForBackend(.cpu, .{ .total_bytes = total, .available_bytes = total });
        try std.testing.expect(limits.scratch_limit_bytes <= limits.host_limit_bytes);
        if (total >= gib(32)) try std.testing.expect(limits.scratch_limit_bytes >= gib(4));
        var controller = AdmissionController{};
        var scratch = try controller.tryAcquire(.cpu, limits, .{ .host_scratch_bytes = limits.scratch_limit_bytes }, false);
        defer scratch.release();
        if (limits.host_limit_bytes == 0) continue;
        try std.testing.expectError(error.ResourceTemporarilyUnavailable, controller.tryAcquire(.cpu, limits, .{ .host_weight_bytes = limits.host_limit_bytes }, false));
    }
}

const PartitionBudgetFixture = struct {
    current: AdmissionAmounts = .{},
    reserves: usize = 0,
    releases: usize = 0,
    fail_retain: bool = false,
    controller: *AdmissionController,
    blocked_reconfiguration: bool = false,

    fn reserve(context: *anyopaque, amounts: AdmissionAmounts) AdmissionResourceError!usize {
        const self: *@This() = @ptrCast(@alignCast(context));
        self.reserves += 1;
        std.debug.assert(std.meta.eql(self.current, AdmissionAmounts{}));
        self.current = amounts;
        return 17;
    }
    fn retain(context: *anyopaque, token: usize, amounts: AdmissionAmounts) AdmissionResourceError!void {
        const self: *@This() = @ptrCast(@alignCast(context));
        std.debug.assert(token == 17);
        if (self.fail_retain) return error.ResourceTemporarilyUnavailable;
        _ = subtractAdmissionAmounts(self.current, amounts) orelse return error.ResourceLimitExceeded;
        self.current = amounts;
    }
    fn release(context: *anyopaque, token: usize) void {
        const self: *@This() = @ptrCast(@alignCast(context));
        std.debug.assert(token == 17);
        self.releases += 1;
        self.controller.configureResourceBudget(null) catch |err| {
            self.blocked_reconfiguration = err == error.ResourceBudgetInUse;
        };
        self.current = .{};
    }
    fn budget(self: *@This()) AdmissionResourceBudget {
        return .{ .context = self, .try_reserve = reserve, .retain = retain, .release = release };
    }
};

test "Gemma4 CUDA host PLE partitions conserve pending and settled live-memory credits" {
    var controller = AdmissionController{};
    var model = try controller.tryAcquire(.gpu, .{}, .{ .host_weight_bytes = 100 }, false);
    defer model.release();
    // A deterministic pressure epoch, including another owner's 20-byte
    // reservation, keeps returned residency credit observable through release.
    controller.live_capacity_bytes = 1000;
    controller.live_pending_bytes = 120;
    controller.live_epoch = 7;
    model.live_reserved_bytes = 100;
    var host = try model.split(.{ .host_weight_bytes = 40 });
    defer host.release();
    try std.testing.expectEqual(@as(usize, 60), model.live_reserved_bytes);
    try std.testing.expectEqual(@as(usize, 40), host.live_reserved_bytes);
    try std.testing.expectEqual(@as(usize, 120), controller.live_pending_bytes);
    try host.retain(.{ .host_weight_bytes = 30 });
    var fragment = try host.split(.{ .host_weight_bytes = 10 });
    defer fragment.release();
    try std.testing.expectEqual(@as(usize, 20), host.live_settled_bytes);
    try std.testing.expectEqual(@as(usize, 10), fragment.live_settled_bytes);
    model.release();
    try std.testing.expectEqual(@as(usize, 20), controller.live_pending_bytes);
    fragment.release();
    host.release();
    try std.testing.expectEqual(@as(usize, 1000), controller.live_capacity_bytes);
    controller.releaseLiveReservation(20);
    try std.testing.expectEqual(@as(usize, 0), controller.live_pending_bytes);
    try std.testing.expectEqual(AdmissionAmounts{}, controller.snapshot());
}

test "local resource pin excludes a reentrant supplier without holding the admission mutex" {
    var controller: AdmissionController = .{};
    defer controller.deinit();
    var supplier = PartitionBudgetFixture{ .controller = &controller };
    {
        const pin = controller.tryPinLocalResources() orelse return error.TestUnexpectedResult;
        defer pin.release();
        try std.testing.expectError(error.ResourceBudgetInUse, controller.configureResourceBudget(supplier.budget()));
        var lease = try controller.tryAcquire(.gpu, .{}, .{ .backend_scratch_bytes = 256 }, false);
        defer lease.release();
        try std.testing.expectEqual(@as(usize, 256), controller.snapshot().backend_scratch_bytes);
        try std.testing.expect(!lease.hasExternalReceipt());
    }
    try controller.configureResourceBudget(supplier.budget());
    try std.testing.expect(controller.tryPinLocalResources() == null);
    try std.testing.expectEqual(@as(usize, 0), supplier.reserves);
    try std.testing.expectEqual(AdmissionAmounts{}, controller.snapshot());
}

test "Gemma4 CUDA host PLE external partitions share one receipt through nested splits and zero retention" {
    var controller = AdmissionController{};
    var fixture = PartitionBudgetFixture{ .controller = &controller };
    try controller.configureResourceBudget(fixture.budget());
    defer controller.deinit();
    var model = try controller.tryAcquire(.gpu, .{}, .{ .host_weight_bytes = 100, .backend_weight_bytes = 80 }, false);
    defer model.release();
    const borrowed_before_split = model;
    var host = try model.splitWithAllocator(std.testing.allocator, .{ .host_weight_bytes = 40 });
    defer host.release();
    try std.testing.expect(model.hasExternalReceipt() and host.hasExternalReceipt());
    try std.testing.expect(model.sharesExternalReceipt(&host));
    try std.testing.expect(host.sharesExternalReceipt(&borrowed_before_split));
    var fragment = try model.splitWithAllocator(std.testing.allocator, .{ .host_weight_bytes = 20 });
    defer fragment.release();
    try std.testing.expectEqual(@as(usize, 1), fixture.reserves);
    try host.retain(.{ .host_weight_bytes = 30 });
    try model.retain(.{ .host_weight_bytes = 20, .backend_weight_bytes = 60 });
    try std.testing.expectEqual(controller.snapshot(), fixture.current);
    fragment.release();
    host.release();
    try std.testing.expectEqual(model.amounts, fixture.current);
    try model.retain(.{});
    try std.testing.expectEqual(@as(usize, 0), fixture.releases);
    // Zero bytes do not end the receipt's lifetime. Its final owner must
    // consume it before resource-budget replacement becomes legal.
    try std.testing.expectError(error.ResourceBudgetInUse, controller.configureResourceBudget(null));
    model.release();
    try std.testing.expect(fixture.blocked_reconfiguration);
    try controller.configureResourceBudget(null);
    try std.testing.expectEqual(@as(usize, 1), fixture.releases);
    try std.testing.expectEqual(AdmissionAmounts{}, controller.snapshot());
}

test "Gemma4 CUDA host PLE partition failures preserve receipts and conservatively retire reductions" {
    var controller = AdmissionController{};
    var fixture = PartitionBudgetFixture{ .controller = &controller };
    try controller.configureResourceBudget(fixture.budget());
    defer controller.deinit();
    var model = try controller.tryAcquire(.gpu, .{}, .{ .host_weight_bytes = 100 }, false);
    defer model.release();
    var failing = std.testing.FailingAllocator.init(std.testing.allocator, .{ .fail_index = 0 });
    try std.testing.expectError(error.OutOfMemory, model.splitWithAllocator(failing.allocator(), .{ .host_weight_bytes = 40 }));
    try std.testing.expectEqual(@as(?usize, 17), model.external_lease);
    try std.testing.expect(model.shared_external == null);
    try std.testing.expectError(error.InvalidAdmissionLeaseReduction, model.split(.{ .host_weight_bytes = 101 }));
    try std.testing.expectError(error.InvalidAdmissionLeaseReduction, model.split(.{}));
    var host = try model.splitWithAllocator(std.testing.allocator, .{ .host_weight_bytes = 40 });
    defer host.release();
    fixture.fail_retain = true;
    try std.testing.expectError(error.ResourceTemporarilyUnavailable, host.retain(.{ .host_weight_bytes = 30 }));
    try std.testing.expectEqual(@as(usize, 40), host.amounts.host_weight_bytes);
    try std.testing.expectEqual(@as(usize, 100), fixture.current.host_weight_bytes);
    model.release(); // Failed external reduction must not lose its receipt.
    try std.testing.expectEqual(@as(usize, 40), controller.snapshot().host_weight_bytes);
    try std.testing.expectEqual(@as(usize, 100), fixture.current.host_weight_bytes);
    fixture.fail_retain = false;
    try host.retain(host.amounts);
    try std.testing.expectEqual(host.amounts, fixture.current);
    host.release();
    try std.testing.expectEqual(@as(usize, 1), fixture.reserves);
    try std.testing.expectEqual(@as(usize, 1), fixture.releases);
    try std.testing.expectEqual(AdmissionAmounts{}, controller.snapshot());
}

test "Gemma4 CUDA host PLE partition owners can retain and release concurrently" {
    const Worker = struct {
        fn run(lease: *AdmissionLease) void {
            while (true) {
                lease.retain(.{ .host_weight_bytes = 10 }) catch |err| {
                    if (err == error.ResourceTemporarilyUnavailable) {
                        std.atomic.spinLoopHint();
                        continue;
                    }
                    @panic("partition retain failed");
                };
                break;
            }
            lease.release();
        }
    };
    var controller = AdmissionController{};
    var fixture = PartitionBudgetFixture{ .controller = &controller };
    try controller.configureResourceBudget(fixture.budget());
    defer controller.deinit();
    var model = try controller.tryAcquire(.gpu, .{}, .{ .host_weight_bytes = 100 }, false);
    defer model.release();
    var host = try model.splitWithAllocator(std.testing.allocator, .{ .host_weight_bytes = 40 });
    defer host.release();
    const first = try std.Thread.spawn(.{}, Worker.run, .{&model});
    const second = std.Thread.spawn(.{}, Worker.run, .{&host}) catch |err| {
        first.join();
        return err;
    };
    second.join();
    first.join();
    try std.testing.expectEqual(@as(usize, 1), fixture.releases);
    try std.testing.expectEqual(AdmissionAmounts{}, controller.snapshot());
}

test "prepared prompt input planes remain admitted when layer chunks shrink" {
    const config = gpt_mod.Config{ .hidden_size = 8, .num_hidden_layers = 1, .num_attention_heads = 1, .num_key_value_heads = 1, .attention_head_dim = 8, .intermediate_size = 16, .vocab_size = 8, .max_position_embeddings = 131072 };
    const ordinary = GptGenerationBudgetComponent{ .backend = .cuda, .kv_dtype = .f16, .config = config };
    var prepared = ordinary;
    prepared.prompt_input_copies = 2;
    prepared.host_prompt_input_copies = 1;
    const base = try ordinary.estimate(65536, 32, 32);
    const complete = try prepared.estimate(65536, 32, 32);
    const minimum = try prepared.estimate(65536, 32, 1);
    const input_bytes: usize = 65536 * 8 * 4;
    try std.testing.expectEqual(input_bytes, complete.host_input_bytes);
    try std.testing.expectEqual(input_bytes, minimum.host_input_bytes);
    try std.testing.expectEqual(base.scratch_bytes + 2 * input_bytes, complete.scratch_bytes);
    const amounts = try AdmissionAmounts.fromEstimate(complete);
    try std.testing.expectEqual(base.host_metadata_bytes + input_bytes, amounts.host_scratch_bytes);
    // Halving layer scratch cannot waive a retained full-prompt input plane.
    var denied = RunBudget.init(.{ .host_limit_bytes = amounts.host_scratch_bytes - 1 });
    try std.testing.expectError(error.MemoryBudgetExceeded, reserveGptGenerationAtLargestChunk(&denied, &.{prepared}, 65536, 32, 8192));
    try std.testing.expectEqual(@as(usize, 0), denied.hostTotalBytes());
    try std.testing.expectEqual(@as(usize, 0), denied.backendTotalBytes());
    var exact = RunBudget.init(.{ .host_limit_bytes = amounts.host_scratch_bytes, .backend_limit_bytes = amounts.backendTotalBytes() });
    try exact.reserveEstimate(complete);
    exact.releaseEstimate(complete);
    try std.testing.expectEqual(@as(usize, 0), exact.hostTotalBytes());
    try std.testing.expectEqual(@as(usize, 0), exact.backendTotalBytes());
    var overflow = complete;
    overflow.host_input_bytes = std.math.maxInt(usize);
    try std.testing.expectError(error.ResourceLimitExceeded, exact.reserveEstimate(overflow));
    try std.testing.expectError(error.ResourceLimitExceeded, AdmissionAmounts.fromEstimate(overflow));
    try std.testing.expectEqual(@as(usize, 0), exact.backendTotalBytes());
}

test "shared full window allowance admits Metal residency and preserves explicit caps" {
    const config = gpt_mod.Config{ .hidden_size = 8, .num_hidden_layers = 2, .num_attention_heads = 1, .num_key_value_heads = 1, .attention_head_dim = 8, .intermediate_size = 16, .vocab_size = 8, .max_position_embeddings = 4096 };
    const component = GptGenerationBudgetComponent{ .backend = .metal, .kv_dtype = .f16, .config = config, .prompt_input_copies = 2, .host_prompt_input_copies = 1 };
    const residency = 8 * 1024 * 1024;
    const floor = try component.fullWindowBudgetFloor(4096, 512, residency, .{});
    const request = try component.estimate(4064, 32, 512);
    var budget = RunBudget.init(floor);
    try budget.tryReserve(.{ .kind = .weight, .tier = .backend, .bytes = residency });
    try budget.reserveEstimate(request);
    budget.releaseEstimate(request);
    try std.testing.expectEqual(residency, budget.backendTotalBytes());
    budget.release(.{ .kind = .weight, .tier = .backend, .bytes = residency });
    try std.testing.expectEqual(@as(usize, 0), budget.hostTotalBytes());
    try std.testing.expectEqual(@as(usize, 0), budget.backendTotalBytes());
    var capped = RunBudget.init(applyLimitOverrides(floor, .{ .kv_limit_bytes = request.kv_bytes - 1 }));
    try std.testing.expectError(error.MemoryBudgetExceeded, capped.reserveEstimate(request));
    try std.testing.expectEqual(@as(usize, 0), capped.backendTotalBytes());
    try std.testing.expectError(error.InvalidModelConfig, component.fullWindowBudgetFloor(4097, 512, residency, .{}));
    try std.testing.expectError(error.Overflow, component.fullWindowBudgetFloor(4096, 512, std.math.maxInt(usize), .{}));
}

test "capacity waiter observes a released admission lease" {
    var controller = AdmissionController{};
    const limits = Limits{ .kv_limit_bytes = 32 };
    var owner = try controller.tryAcquire(.gpu, limits, .{ .backend_kv_bytes = 32 }, false);
    defer owner.release();
    const observed = controller.capacityEpoch();
    try std.testing.expectError(error.ResourceTemporarilyUnavailable, controller.tryAcquire(.gpu, limits, .{ .backend_kv_bytes = 1 }, false));
    try std.testing.expectEqual(observed, controller.capacityEpoch());
    owner.release();
    try std.testing.expect(controller.capacityEpoch() != observed);
    // The release that occurred before registration still makes the wait
    // complete immediately, and the registered waiter count stays balanced.
    try controller.waitForCapacityChange(std.testing.io, observed, std.time.ns_per_s);
    try std.testing.expectEqual(@as(u32, 0), controller.capacity_waiters.load(.acquire));
    var next = try controller.tryAcquire(.gpu, limits, .{ .backend_kv_bytes = 32 }, false);
    next.release();
}

test "capacity refunds broadcast once through each registered I/O domain" {
    const Domain = struct {
        controller: *AdmissionController,
        table: *const std.Io.VTable,
        nested: ?*@This() = null,
        waits: usize = 0,
        wakes: usize = 0,

        fn io(self: *@This()) std.Io {
            return .{ .userdata = self, .vtable = self.table };
        }

        fn wait(raw: ?*anyopaque, _: *const u32, observed: u32, _: std.Io.Timeout) std.Io.Cancelable!void {
            const self: *@This() = @ptrCast(@alignCast(raw.?));
            self.waits += 1;
            if (self.nested) |next| {
                self.nested = null;
                return self.controller.waitForCapacityChange(next.io(), observed, 1);
            }
            self.controller.signalCapacityChange();
        }

        fn wake(raw: ?*anyopaque, _: *const u32, _: u32) void {
            const self: *@This() = @ptrCast(@alignCast(raw.?));
            self.wakes += 1;
        }
    };
    var controller = AdmissionController{};
    defer controller.deinit();
    var table = std.testing.io.vtable.*;
    table.futexWait = Domain.wait;
    table.futexWake = Domain.wake;
    var a = Domain{ .controller = &controller, .table = &table };
    var b = Domain{ .controller = &controller, .table = &table, .nested = &a };
    a.nested = &b;
    const observed = controller.capacityEpoch();
    try controller.waitForCapacityChange(a.io(), observed, 1);
    try std.testing.expectEqual(2, a.waits);
    try std.testing.expectEqual(1, b.waits);
    try std.testing.expectEqual(1, a.wakes);
    try std.testing.expectEqual(1, b.wakes);
    try std.testing.expectEqual(observed +% 1, controller.capacityEpoch());
    try std.testing.expect(controller.capacity_wait_list.first == null);
}

test "device admission drains refills and serves ordered starts without blocking continuation" {
    var controller = AdmissionController{};
    const limits = Limits{ .backend_limit_bytes = 100 };
    const refill = AdmissionRequest{ .backend_class = .gpu, .limits = limits, .amounts = .{ .backend_scratch_bytes = 35 }, .device_start = .refill };
    var reader = try controller.tryAcquireRequests(&.{refill}, false);
    defer reader.release();
    var older: DeviceWaiter = .{};
    var younger: DeviceWaiter = .{};
    var admitted_continuation: DeviceWaiter = .{};
    try controller.enqueueDeviceStart(&older);
    defer controller.dequeueDeviceStart(&older);
    try controller.enqueueDeviceStart(&younger);
    defer controller.dequeueDeviceStart(&younger);
    try std.testing.expect(!controller.tryProtectDeviceContinuation(&admitted_continuation));
    try std.testing.expect(!admitted_continuation.queued);
    var first = refill;
    first.amounts.backend_scratch_bytes = 70;
    first.device_start = .{ .ordered = &older };
    var second = first;
    second.device_start = .{ .ordered = &younger };
    try std.testing.expectError(error.ResourceTemporarilyUnavailable, controller.tryAcquireRequests(&.{first}, false));
    try std.testing.expectError(error.ResourceTemporarilyUnavailable, controller.tryAcquireRequests(&.{refill}, false));
    try std.testing.expectError(error.ResourceTemporarilyUnavailable, controller.tryAcquireRequests(&.{second}, false));
    var continuation = try controller.tryAcquire(.gpu, limits, .{ .backend_scratch_bytes = 10 }, false);
    continuation.release();
    reader.release();
    var audio = try controller.tryAcquireRequests(&.{first}, false);
    audio.release();
    const before = controller.capacityEpoch();
    controller.dequeueDeviceStart(&older);
    try std.testing.expect(before != controller.capacityEpoch());
    var next_audio = try controller.tryAcquireRequests(&.{second}, false);
    next_audio.release();
    controller.dequeueDeviceStart(&younger);
    try std.testing.expectEqual(@as(usize, 0), controller.queuedDeviceStarts());
    try std.testing.expect(controller.tryProtectDeviceContinuation(&admitted_continuation));
    defer controller.dequeueDeviceStart(&admitted_continuation);
    try std.testing.expectError(error.ResourceTemporarilyUnavailable, controller.tryAcquireRequests(&.{refill}, false));
    controller.dequeueDeviceStart(&admitted_continuation);
    var refilled = try controller.tryAcquireRequests(&.{refill}, false);
    refilled.release();
}

test "read admission preflight includes required residency and leaves occupancy unchanged" {
    var controller: AdmissionController = .{};
    const request = AdmissionRequest{
        .backend_class = .gpu,
        .amounts = .{ .backend_scratch_bytes = 8 },
        .required_residency = .fromAmounts(.cpu, .{ .host_scratch_bytes = 3 }),
        .limits = .{ .scratch_limit_bytes = 10 },
    };
    controller.configureSharedLimits(.{ .scratch_limit_bytes = 10 });
    const refused = try controller.inspectSingleRequest(request);
    try std.testing.expectEqual(@as(usize, 11), refused.scratch_bytes);
    try std.testing.expectEqual(@as(usize, 10), refused.denial.?.limit_bytes);
    try std.testing.expectEqual(@as(usize, 11), refused.denial.?.requested_bytes);
    try std.testing.expectError(error.ResourceLimitExceeded, controller.validateRequests(&.{request}));
    controller.configureSharedLimits(.{ .scratch_limit_bytes = 11 });
    const accepted = try controller.inspectSingleRequest(request);
    try std.testing.expect(accepted.denial == null);
    try controller.validateRequests(&.{request});
    try std.testing.expectEqual(AdmissionAmounts{}, controller.snapshot());
}

test "automatic embedding admission isolates bulk scratch without bypassing shared or peer limits" {
    var controller: AdmissionController = .{};
    const limits: Limits = .{ .scratch_limit_bytes = gib(2), .combined_limit_bytes = gib(8) };
    var extraction = try controller.tryAcquire(.gpu, .{ .scratch_limit_bytes = gib(3) }, .{ .backend_scratch_bytes = gib(3) }, false);
    defer extraction.release();
    const query: AdmissionRequest = .{ .backend_class = .gpu, .limits = limits, .amounts = .{ .host_scratch_bytes = 65536 }, .isolate_from_bulk_scratch = true };
    {
        const scope = extraction.scopeBulkScratch();
        defer scope.end();
        var lease = try controller.tryAcquireRequests(&.{query}, false);
        defer lease.release();
        try std.testing.expectEqual(gib(3) + 65536, controller.snapshot().scratchTotalBytes());
        try std.testing.expectError(error.ResourceTemporarilyUnavailable, controller.tryAcquire(.gpu, limits, query.amounts, false));
        var peer = query;
        peer.amounts = .{ .backend_scratch_bytes = gib(2) };
        try std.testing.expectError(error.ResourceTemporarilyUnavailable, controller.tryAcquireRequests(&.{peer}, false));
        peer.amounts.backend_scratch_bytes += 1;
        try std.testing.expectError(error.ResourceLimitExceeded, controller.tryAcquireRequests(&.{peer}, false));
        controller.tightenInvocationQuotas(.{ .scratch_limit_bytes = gib(3) + 65536 });
        try std.testing.expectError(error.ResourceTemporarilyUnavailable, controller.tryAcquireRequests(&.{query}, false));
    }
    try std.testing.expectError(error.ResourceTemporarilyUnavailable, controller.tryAcquireRequests(&.{query}, false));
    extraction.release();
    var after = try controller.tryAcquireRequests(&.{query}, false);
    defer after.release();
}
